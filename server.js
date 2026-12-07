// Murmur chat server: serves /public and runs matching, rooms, rate limits and reports over WebSocket.
// State is kept in memory, so run a single process. See README.md.
const http = require("http");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const PUBLIC = path.join(__dirname, "public");
const TRUST_PROXY = process.env.TRUST_PROXY !== "0";            // set TRUST_PROXY=0 if NOT behind a proxy
const SALT = process.env.IP_SALT || crypto.randomBytes(16).toString("hex");
const REPORT_FILE = process.env.REPORT_FILE || path.join(__dirname, "reports.log");

const MAX_LEN = 500;            // characters per message
const RATE_N = 5, RATE_MS = 5000;   // 5 messages per 5 seconds
const MAX_CONN_PER_IP = 8;
const BAN_REPORTS = 3;          // distinct reporters within BAN_WINDOW => temporary ban
const BAN_WINDOW = 24 * 3600e3;
const BAN_LENGTH = 24 * 3600e3;
const ROOM_HISTORY = 30;

const ROOMS = ["music", "late-night", "gaming", "relationships", "random"];
const ADJ = ["Midnight","Silent","Cosmic","Velvet","Neon","Wandering","Sleepy","Electric","Lunar","Quiet","Paper","Stray"];
const NOUN = ["Fox","Soul","Stranger","Owl","Comet","Echo","Moth","Tide","Lantern","Raven","Static","Drifter"];
const pick = a => a[Math.floor(Math.random() * a.length)];
const newName = () => pick(ADJ) + pick(NOUN);

/* ---------- static files ---------- */
const MIME = { ".html":"text/html; charset=utf-8", ".js":"text/javascript", ".css":"text/css", ".svg":"image/svg+xml",
  ".png":"image/png", ".ico":"image/x-icon", ".json":"application/json", ".txt":"text/plain", ".webmanifest":"application/manifest+json" };
const server = http.createServer((req, res) => {
  if (req.url === "/healthz") { res.writeHead(200); return res.end("ok"); }
  let p = decodeURIComponent(req.url.split("?")[0]);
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
const wss = new WebSocketServer({ server, path: "/ws", maxPayload: 4096 });
const clients = new Set();
let waiting = [];                       // clients looking for a stranger
const blocks = new Map();               // ipHash -> Set(ipHash) never match again
const reports = new Map();              // ipHash -> [{by, at}]
const bans = new Map();                 // ipHash -> until (ms)
const rooms = new Map(ROOMS.map(r => [r, { members: new Set(), history: [] }]));

const hashIp = ip => crypto.createHash("sha256").update(SALT + ip).digest("hex").slice(0, 16);
const send = (c, o) => { if (c.ws.readyState === 1) c.ws.send(JSON.stringify(o)); };
const clean = s => String(s == null ? "" : s).replace(/[\u0000-\u001f\u007f]/g, " ").trim().slice(0, MAX_LEN);
const blocked = (a, b) => (blocks.get(a.ip) && blocks.get(a.ip).has(b.ip)) || (blocks.get(b.ip) && blocks.get(b.ip).has(a.ip));
function counts() {
  const rc = {}; for (const [k, v] of rooms) rc[k] = v.members.size;
  return { t: "online", n: clients.size, rooms: rc };
}
function broadcastCounts() { const m = counts(); for (const c of clients) send(c, m); }
function limited(c) {
  const now = Date.now(); c.stamps = c.stamps.filter(t => now - t < RATE_MS);
  if (c.stamps.length >= RATE_N) { send(c, { t: "slow" }); return true; }
  c.stamps.push(now); return false;
}
function unpair(c, why) {
  waiting = waiting.filter(w => w !== c);
  const p = c.partner; if (!p) return;
  c.partner = p.partner = null; c.log = p.log = null;
  send(p, { t: "ended", why });
}
function findMatch(c) {
  let best = null, bestScore = -1;
  for (const w of waiting) {
    if (w === c || blocked(c, w)) continue;
    const score = w.interests.filter(i => c.interests.includes(i)).length;
    if (score > bestScore) { best = w; bestScore = score; }
  }
  if (!best) { waiting.push(c); return send(c, { t: "waiting" }); }
  waiting = waiting.filter(w => w !== best);
  c.partner = best; best.partner = c; c.log = best.log = [];
  send(c, { t: "matched", name: best.name, interests: best.interests });
  send(best, { t: "matched", name: c.name, interests: c.interests });
}
function leaveRoom(c) {
  if (!c.room) return; rooms.get(c.room).members.delete(c); c.room = null;
}
function report(c, reason) {
  const p = c.partner; if (!p) return;
  if (!blocks.has(c.ip)) blocks.set(c.ip, new Set());
  blocks.get(c.ip).add(p.ip);
  const now = Date.now();
  const list = (reports.get(p.ip) || []).filter(r => now - r.at < BAN_WINDOW && r.by !== c.ip);
  list.push({ by: c.ip, at: now }); reports.set(p.ip, list);
  const entry = { at: new Date(now).toISOString(), reason: clean(reason).slice(0, 40), reporter: c.ip, reported: p.ip,
    reportedName: p.name, messages: (c.log || []).slice(-20) };
  fs.appendFile(REPORT_FILE, JSON.stringify(entry) + "\n", () => {});
  const banned = list.length >= BAN_REPORTS;
  unpair(c, "left");
  if (banned) { bans.set(p.ip, now + BAN_LENGTH); send(p, { t: "banned" }); p.ws.close(); }
}

wss.on("connection", (ws, req) => {
  const raw = (TRUST_PROXY && req.headers["x-forwarded-for"] ? String(req.headers["x-forwarded-for"]).split(",")[0].trim() : req.socket.remoteAddress) || "?";
  const ip = hashIp(raw);
  const c = { ws, ip, name: newName(), interests: [], partner: null, room: null, stamps: [], log: null, alive: true };
  if ((bans.get(ip) || 0) > Date.now()) { send(c, { t: "banned" }); return ws.close(); }
  let n = 0; for (const o of clients) if (o.ip === ip) n++;
  if (n >= MAX_CONN_PER_IP) { send(c, { t: "error", msg: "Too many open tabs from your network." }); return ws.close(); }
  clients.add(c);
  send(c, { t: "hello", name: c.name });
  broadcastCounts();

  ws.on("pong", () => { c.alive = true; });
  ws.on("message", data => {
    let m; try { m = JSON.parse(data); } catch { return; }
    if (!m || typeof m.t !== "string") return;
    switch (m.t) {
      case "find":
        if (m.age !== true) return send(c, { t: "error", msg: "You must confirm you are 18 or older." });
        unpair(c, "skipped");
        c.interests = Array.isArray(m.interests) ? m.interests.slice(0, 12).map(x => clean(x).slice(0, 30)).filter(Boolean) : [];
        findMatch(c); break;
      case "leave": unpair(c, "left"); break;
      case "msg": {
        const text = clean(m.text); if (!text || !c.partner || limited(c)) return;
        c.log.push({ from: c.name, text }); if (c.log.length > 40) c.log.shift();
        send(c.partner, { t: "msg", text }); break;
      }
      case "typing": if (c.partner) send(c.partner, { t: "typing" }); break;
      case "report": report(c, m.reason); break;
      case "rename": if (!c.partner) { c.name = newName(); send(c, { t: "hello", name: c.name }); } break;
      case "join": {
        if (!rooms.has(m.room)) return;
        leaveRoom(c); c.room = m.room; const r = rooms.get(m.room); r.members.add(c);
        send(c, { t: "room", room: m.room, history: r.history }); broadcastCounts(); break;
      }
      case "leave_room": leaveRoom(c); broadcastCounts(); break;
      case "room_msg": {
        const text = clean(m.text); if (!text || !c.room || limited(c)) return;
        const r = rooms.get(c.room), item = { name: c.name, text };
        r.history.push(item); if (r.history.length > ROOM_HISTORY) r.history.shift();
        for (const o of r.members) if (o !== c) send(o, { t: "room_msg", room: c.room, ...item });
        break;
      }
    }
  });
  ws.on("close", () => { unpair(c, "left"); leaveRoom(c); clients.delete(c); broadcastCounts(); });
  ws.on("error", () => {});
});

// drop dead connections
setInterval(() => {
  for (const c of clients) { if (!c.alive) { c.ws.terminate(); continue; } c.alive = false; c.ws.ping(); }
}, 30000);

server.listen(PORT, () => console.log("Murmur running on http://localhost:" + PORT));
