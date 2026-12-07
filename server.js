// Murmur chat server
// Serves /public, runs stranger matching, rooms, friends and direct messages over WebSocket,
// and proxies GIPHY search so the API key stays on the server.
// Live chat state is in memory (run ONE instance). Friend lists are saved to DATA_DIR/friends.json.
const http = require("http");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const PUBLIC = path.join(__dirname, "public");
const TRUST_PROXY = process.env.TRUST_PROXY !== "0";
const SALT = process.env.IP_SALT || crypto.randomBytes(16).toString("hex");
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, "data");
const REPORT_FILE = process.env.REPORT_FILE || path.join(DATA_DIR, "reports.log");
const FRIENDS_FILE = path.join(DATA_DIR, "friends.json");
const GIPHY_KEY = process.env.GIPHY_API_KEY || "";
const GIPHY_RATING = process.env.GIPHY_RATING || "pg-13";
const IMAGES_ON = process.env.IMAGES !== "off";
const VIDEO_ON = process.env.VIDEO !== "off";
// Video calls are peer-to-peer (WebRTC). STUN finds a direct route; TURN relays when there is none.
const ICE = [{ urls: ["stun:stun.l.google.com:19302", "stun:stun1.l.google.com:19302"] }];
if (process.env.TURN_URLS) ICE.push({ urls: process.env.TURN_URLS.split(",").map(u => u.trim()).filter(Boolean),
  username: process.env.TURN_USERNAME || "", credential: process.env.TURN_CREDENTIAL || "" });
// With VIDEO_RELAY_ONLY=1 (and TURN set), video always goes through TURN, so strangers never see each other's IP address.
const RELAY_ONLY = process.env.VIDEO_RELAY_ONLY === "1" && !!process.env.TURN_URLS;
const FEATURES = () => ({ gifs: !!GIPHY_KEY, images: IMAGES_ON, video: VIDEO_ON, ice: ICE, relayOnly: RELAY_ONLY });

const MAX_LEN = 500;                    // characters per text message
const MAX_IMAGE = 1400000;              // characters of a data: URL (about 1 MB of image)
const RATE_N = 5, RATE_MS = 5000;       // 5 messages per 5 seconds
const IMG_N = 3, IMG_MS = 30000;        // 3 images per 30 seconds
const MAX_CONN_PER_IP = 8;
const MAX_FRIENDS = 200;
const BAN_REPORTS = 3, BAN_WINDOW = 24 * 3600e3, BAN_LENGTH = 24 * 3600e3;
const ROOM_HISTORY = 30;

const ROOMS = ["music", "late-night", "gaming", "relationships", "random"];
const ADJ = ["Midnight","Silent","Cosmic","Velvet","Neon","Wandering","Sleepy","Electric","Lunar","Quiet","Paper","Stray"];
const NOUN = ["Fox","Soul","Stranger","Owl","Comet","Echo","Moth","Tide","Lantern","Raven","Static","Drifter"];
const pick = a => a[Math.floor(Math.random() * a.length)];
const newName = () => pick(ADJ) + pick(NOUN);

fs.mkdirSync(DATA_DIR, { recursive: true });

/* ---------- friends store (persisted) ---------- */
// { "<userId>": { "<friendId>": { "name": "MidnightFox", "since": 1700000000000 } } }
let friendsDb = {};
try { friendsDb = JSON.parse(fs.readFileSync(FRIENDS_FILE, "utf8")); } catch { friendsDb = {}; }
let saveTimer = null;
function saveFriends() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    const tmp = FRIENDS_FILE + ".tmp";
    fs.writeFile(tmp, JSON.stringify(friendsDb), err => { if (!err) fs.rename(tmp, FRIENDS_FILE, () => {}); });
  }, 500);
}
const friendsOf = uid => friendsDb[uid] || {};
const areFriends = (a, b) => !!(friendsDb[a] && friendsDb[a][b]);

/* ---------- GIPHY proxy ---------- */
const gifCache = new Map();            // query -> { at, items }
const gifHits = new Map();             // ipHash -> [timestamps]
async function giphy(q) {
  const key = q.toLowerCase();
  const hit = gifCache.get(key);
  if (hit && Date.now() - hit.at < 15 * 60e3) return hit.items;
  const url = q
    ? `https://api.giphy.com/v1/gifs/search?api_key=${GIPHY_KEY}&q=${encodeURIComponent(q)}&limit=24&rating=${GIPHY_RATING}`
    : `https://api.giphy.com/v1/gifs/trending?api_key=${GIPHY_KEY}&limit=24&rating=${GIPHY_RATING}`;
  const r = await fetch(url);
  if (!r.ok) throw new Error("giphy " + r.status);
  const j = await r.json();
  const items = (j.data || []).filter(g => /^[A-Za-z0-9]+$/.test(g.id)).map(g => ({
    id: g.id,
    preview: (g.images && g.images.fixed_width_small && g.images.fixed_width_small.url) || `https://media.giphy.com/media/${g.id}/100w.gif`
  })).filter(g => /^https:\/\/media\d*\.giphy\.com\//.test(g.preview));
  gifCache.set(key, { at: Date.now(), items });
  if (gifCache.size > 500) gifCache.delete(gifCache.keys().next().value);
  return items;
}

/* ---------- http ---------- */
const MIME = { ".html":"text/html; charset=utf-8", ".js":"text/javascript", ".css":"text/css", ".svg":"image/svg+xml",
  ".png":"image/png", ".ico":"image/x-icon", ".json":"application/json", ".txt":"text/plain", ".webmanifest":"application/manifest+json" };
const clientIp = req => (TRUST_PROXY && req.headers["x-forwarded-for"] ? String(req.headers["x-forwarded-for"]).split(",")[0].trim() : req.socket.remoteAddress) || "?";
const hashIp = ip => crypto.createHash("sha256").update(SALT + ip).digest("hex").slice(0, 16);

const server = http.createServer(async (req, res) => {
  const urlPath = req.url.split("?")[0];
  if (urlPath === "/healthz") { res.writeHead(200); return res.end("ok"); }

  if (urlPath === "/api/gifs") {
    const json = (code, o) => { res.writeHead(code, { "Content-Type": "application/json", "Cache-Control": "no-store" }); res.end(JSON.stringify(o)); };
    if (!GIPHY_KEY) return json(503, { error: "GIFs are not set up" });
    const ip = hashIp(clientIp(req)), now = Date.now();
    const hits = (gifHits.get(ip) || []).filter(t => now - t < 60e3);
    if (hits.length >= 20) return json(429, { error: "Too many GIF searches. Wait a minute." });
    hits.push(now); gifHits.set(ip, hits);
    const q = (new URL(req.url, "http://x").searchParams.get("q") || "").trim().slice(0, 50);
    try { return json(200, { items: await giphy(q) }); }
    catch { return json(502, { error: "GIF search is unavailable right now" }); }
  }

  let p = decodeURIComponent(urlPath);
  if (p === "/") p = "/index.html";
  const file = path.normalize(path.join(PUBLIC, p));
  if (!file.startsWith(PUBLIC)) { res.writeHead(403); return res.end(); }
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404, { "Content-Type": "text/plain" }); return res.end("Not found"); }
    res.writeHead(200, {
      "Content-Type": MIME[path.extname(file)] || "application/octet-stream",
      "X-Content-Type-Options": "nosniff", "X-Frame-Options": "DENY", "Referrer-Policy": "no-referrer",
      "Cache-Control": "no-cache"
    });
    res.end(data);
  });
});

/* ---------- chat state ---------- */
const wss = new WebSocketServer({ server, path: "/ws", maxPayload: MAX_IMAGE + 4096 });
const clients = new Set();
const byUser = new Map();               // userId -> Set(clients)
let waiting = [];
const blocks = new Map();               // ipHash or userId -> Set(ipHash/userId)
const reports = new Map();              // ipHash -> [{by, at}]
const bans = new Map();                 // ipHash -> until
const rooms = new Map(ROOMS.map(r => [r, { members: new Set(), history: [] }]));

const send = (c, o) => { if (c.ws.readyState === 1) c.ws.send(JSON.stringify(o)); };
const sendUser = (uid, o) => { const s = byUser.get(uid); if (s) for (const c of s) send(c, o); return !!(s && s.size); };
const online = uid => !!(byUser.get(uid) && byUser.get(uid).size);
const clean = s => String(s == null ? "" : s).replace(/[\u0000-\u001f\u007f]/g, " ").trim().slice(0, MAX_LEN);
function addBlock(a, b) { if (!blocks.has(a)) blocks.set(a, new Set()); blocks.get(a).add(b); }
function isBlocked(a, b) {
  const has = (x, y) => blocks.get(x) && blocks.get(x).has(y);
  return has(a.ip, b.ip) || has(b.ip, a.ip) || (a.uid && b.uid && (has(a.uid, b.uid) || has(b.uid, a.uid)));
}
function broadcastCounts() {
  const rc = {}; for (const [k, v] of rooms) rc[k] = v.members.size;
  const m = { t: "online", n: clients.size, rooms: rc };
  for (const c of clients) send(c, m);
}
function limited(c) {
  const now = Date.now(); c.stamps = c.stamps.filter(t => now - t < RATE_MS);
  if (c.stamps.length >= RATE_N) { send(c, { t: "slow" }); return true; }
  c.stamps.push(now); return false;
}
// Turns an incoming message into a safe payload, or null if it is invalid or rate limited.
function payload(c, m) {
  const kind = m.kind || "text";
  if (kind === "text") { const text = clean(m.text); return text && !limited(c) ? { kind, text } : null; }
  if (kind === "gif") {
    if (!GIPHY_KEY || typeof m.gif !== "string" || !/^[A-Za-z0-9]{1,40}$/.test(m.gif)) return null;
    return limited(c) ? null : { kind, gif: m.gif };
  }
  if (kind === "image") {
    if (!IMAGES_ON || typeof m.data !== "string" || m.data.length > MAX_IMAGE ||
        !/^data:image\/(jpeg|webp|png);base64,[A-Za-z0-9+/=]+$/.test(m.data)) return null;
    const now = Date.now(); c.imgStamps = c.imgStamps.filter(t => now - t < IMG_MS);
    if (c.imgStamps.length >= IMG_N) { send(c, { t: "slow", what: "image" }); return null; }
    if (limited(c)) return null;
    c.imgStamps.push(now); return { kind, data: m.data };
  }
  return null;
}
const logText = (from, p) => ({ from, text: p.kind === "text" ? p.text : p.kind === "gif" ? "[gif " + p.gif + "]" : "[image]" });

/* ---------- stranger chat ---------- */
function unpair(c, why) {
  waiting = waiting.filter(w => w !== c);
  const p = c.partner; if (!p) return;
  c.partner = p.partner = null; c.log = p.log = null; c.friendAsk = p.friendAsk = false;
  send(p, { t: "ended", why });
}
function findMatch(c) {
  let best = null, bestScore = -1;
  for (const w of waiting) {
    if (w === c || w.mode !== c.mode || isBlocked(c, w)) continue;
    const score = w.interests.filter(i => c.interests.includes(i)).length;
    if (score > bestScore) { best = w; bestScore = score; }
  }
  if (!best) { waiting.push(c); return send(c, { t: "waiting" }); }
  waiting = waiting.filter(w => w !== best);
  c.partner = best; best.partner = c; c.log = best.log = []; c.rtcCount = best.rtcCount = 0;
  const already = c.uid && best.uid && areFriends(c.uid, best.uid);
  const video = c.mode === "video";
  // The person who just arrived starts the video call; the one who was waiting answers.
  send(c, { t: "matched", name: best.name, interests: best.interests, friends: already, video, initiator: video });
  send(best, { t: "matched", name: c.name, interests: c.interests, friends: already, video, initiator: false });
}
function leaveRoom(c) { if (c.room) { rooms.get(c.room).members.delete(c); c.room = null; } }

/* ---------- friends ---------- */
function friendList(uid) {
  return Object.entries(friendsOf(uid)).map(([id, f]) => ({ id, name: f.name, online: online(id) }));
}
function makeFriends(a, b) {
  const now = Date.now();
  if (Object.keys(friendsOf(a.uid)).length >= MAX_FRIENDS || Object.keys(friendsOf(b.uid)).length >= MAX_FRIENDS) {
    send(a, { t: "error", msg: "One of you has reached the friend limit." }); send(b, { t: "error", msg: "One of you has reached the friend limit." }); return;
  }
  (friendsDb[a.uid] = friendsDb[a.uid] || {})[b.uid] = { name: b.name, since: now };
  (friendsDb[b.uid] = friendsDb[b.uid] || {})[a.uid] = { name: a.name, since: now };
  saveFriends();
  sendUser(a.uid, { t: "friend_added", friend: { id: b.uid, name: b.name, online: true } });
  sendUser(b.uid, { t: "friend_added", friend: { id: a.uid, name: a.name, online: true } });
}
function unfriend(a, b) {
  if (friendsDb[a]) delete friendsDb[a][b];
  if (friendsDb[b]) delete friendsDb[b][a];
  saveFriends();
  sendUser(b, { t: "unfriended", id: a });
  sendUser(a, { t: "unfriended", id: b });
}
function presence(uid, isOnline) {
  for (const fid of Object.keys(friendsOf(uid))) sendUser(fid, { t: "presence", id: uid, online: isOnline });
}

/* ---------- reports ---------- */
function recordReport(c, targetIp, targetName, reason, messages) {
  const now = Date.now();
  const list = (reports.get(targetIp) || []).filter(r => now - r.at < BAN_WINDOW && r.by !== c.ip);
  list.push({ by: c.ip, at: now }); reports.set(targetIp, list);
  fs.appendFile(REPORT_FILE, JSON.stringify({ at: new Date(now).toISOString(), reason: clean(reason).slice(0, 40),
    reporter: c.ip, reported: targetIp, reportedName: targetName, messages: (messages || []).slice(-20) }) + "\n", () => {});
  if (list.length >= BAN_REPORTS) {
    bans.set(targetIp, now + BAN_LENGTH);
    for (const o of clients) if (o.ip === targetIp) { send(o, { t: "banned" }); o.ws.close(); }
  }
}

/* ---------- connections ---------- */
wss.on("connection", (ws, req) => {
  const ip = hashIp(clientIp(req));
  const c = { ws, ip, uid: null, name: newName(), interests: [], mode: "text", rtcCount: 0, partner: null, room: null,
    stamps: [], imgStamps: [], log: null, friendAsk: false, dmLog: new Map(), alive: true };
  if ((bans.get(ip) || 0) > Date.now()) { send(c, { t: "banned" }); return ws.close(); }
  let n = 0; for (const o of clients) if (o.ip === ip) n++;
  if (n >= MAX_CONN_PER_IP) { send(c, { t: "error", msg: "Too many open tabs from your network." }); return ws.close(); }
  clients.add(c);
  send(c, { t: "hello", name: c.name, features: FEATURES() });
  broadcastCounts();

  ws.on("pong", () => { c.alive = true; });
  ws.on("message", data => {
    let m; try { m = JSON.parse(data); } catch { return; }
    if (!m || typeof m.t !== "string") return;
    switch (m.t) {
      // The browser keeps a secret device token; its hash is the user id that friend lists are stored under.
      case "auth": {
        if (c.uid) return;
        let token = typeof m.token === "string" && /^[a-f0-9]{64}$/.test(m.token) ? m.token : crypto.randomBytes(32).toString("hex");
        c.uid = crypto.createHash("sha256").update(token).digest("hex").slice(0, 24);
        const first = !online(c.uid);
        if (!byUser.has(c.uid)) byUser.set(c.uid, new Set());
        byUser.get(c.uid).add(c);
        send(c, { t: "auth_ok", token, friends: friendList(c.uid) });
        if (first) presence(c.uid, true);
        break;
      }
      case "find":
        if (m.age !== true) return send(c, { t: "error", msg: "You must confirm you are 18 or older." });
        unpair(c, "skipped");
        c.mode = m.mode === "video" && VIDEO_ON ? "video" : "text";
        c.interests = Array.isArray(m.interests) ? m.interests.slice(0, 12).map(x => clean(x).slice(0, 30)).filter(Boolean) : [];
        findMatch(c); break;
      case "leave": unpair(c, "left"); break;
      case "msg": {
        if (!c.partner) return;
        const p = payload(c, m); if (!p) return;
        c.log.push(logText(c.name, p)); if (c.log.length > 40) c.log.shift();
        send(c.partner, { t: "msg", ...p }); break;
      }
      case "typing": if (c.partner) send(c.partner, { t: "typing" }); break;
      // Video call setup (offer, answer, network candidates), passed straight to the partner.
      case "rtc": {
        const p = c.partner;
        if (!p || c.mode !== "video" || p.mode !== "video" || !m.data || typeof m.data !== "object") return;
        if (++c.rtcCount > 300 || JSON.stringify(m.data).length > 30000) return;
        send(p, { t: "rtc", data: m.data }); break;
      }
      case "report": {
        const p = c.partner; if (!p) return;
        addBlock(c.ip, p.ip); if (c.uid && p.uid) { addBlock(c.uid, p.uid); if (areFriends(c.uid, p.uid)) unfriend(c.uid, p.uid); }
        const log = c.log; unpair(c, "left");
        recordReport(c, p.ip, p.name, m.reason, log); break;
      }
      case "rename": if (!c.partner) { c.name = newName(); send(c, { t: "hello", name: c.name, features: FEATURES() }); } break;

      case "friend_req": {
        const p = c.partner;
        if (!p || !c.uid || !p.uid || c.uid === p.uid || areFriends(c.uid, p.uid)) return;
        if (p.friendAsk) { c.friendAsk = p.friendAsk = false; makeFriends(c, p); }
        else if (!c.friendAsk) { c.friendAsk = true; send(p, { t: "friend_req" }); }
        break;
      }
      case "friends": if (c.uid) send(c, { t: "friends", list: friendList(c.uid) }); break;
      case "unfriend": if (c.uid && typeof m.id === "string" && areFriends(c.uid, m.id)) unfriend(c.uid, m.id); break;
      case "dm": {
        if (!c.uid || typeof m.to !== "string" || !areFriends(c.uid, m.to)) return;
        if (!online(m.to)) return send(c, { t: "dm_fail", to: m.to });
        const p = payload(c, m); if (!p) return;
        const log = c.dmLog.get(m.to) || []; log.push(logText("me", p)); if (log.length > 40) log.shift(); c.dmLog.set(m.to, log);
        sendUser(m.to, { t: "dm", from: c.uid, ...p });
        for (const o of byUser.get(c.uid)) if (o !== c) send(o, { t: "dm_echo", to: m.to, ...p });
        break;
      }
      case "dm_report": {
        if (!c.uid || typeof m.id !== "string" || !areFriends(c.uid, m.id)) return;
        const target = [...(byUser.get(m.id) || [])][0];
        const name = friendsOf(c.uid)[m.id].name;
        addBlock(c.uid, m.id); unfriend(c.uid, m.id);
        if (target) { addBlock(c.ip, target.ip); recordReport(c, target.ip, name, m.reason, c.dmLog.get(m.id)); }
        break;
      }

      case "join": {
        if (!rooms.has(m.room)) return;
        leaveRoom(c); c.room = m.room; const r = rooms.get(m.room); r.members.add(c);
        send(c, { t: "room", room: m.room, history: r.history }); broadcastCounts(); break;
      }
      case "leave_room": leaveRoom(c); broadcastCounts(); break;
      case "room_msg": {
        if (!c.room) return;
        const p = payload(c, m); if (!p || p.kind === "image") return;   // rooms allow text and GIFs only
        const r = rooms.get(c.room), item = { name: c.name, ...p };
        r.history.push(item); if (r.history.length > ROOM_HISTORY) r.history.shift();
        for (const o of r.members) if (o !== c) send(o, { t: "room_msg", room: c.room, ...item });
        break;
      }
    }
  });
  ws.on("close", () => {
    unpair(c, "left"); leaveRoom(c); clients.delete(c);
    if (c.uid && byUser.has(c.uid)) {
      byUser.get(c.uid).delete(c);
      if (!byUser.get(c.uid).size) { byUser.delete(c.uid); presence(c.uid, false); }
    }
    broadcastCounts();
  });
  ws.on("error", () => {});
});

setInterval(() => {
  for (const c of clients) { if (!c.alive) { c.ws.terminate(); continue; } c.alive = false; c.ws.ping(); }
}, 30000);

server.listen(PORT, () => console.log("Murmur running on http://localhost:" + PORT + (GIPHY_KEY ? " (GIFs on)" : " (GIFs off: set GIPHY_API_KEY)")));
