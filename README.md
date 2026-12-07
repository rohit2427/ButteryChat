# Murmur

Anonymous 1-to-1 stranger chat with interest matching and topic rooms.
"Murmur" is a placeholder name: to rename, find and replace `Murmur` in `public/index.html` and `server.js`.

## What is in here

| File | Purpose |
|---|---|
| `public/index.html` | The whole website: homepage, chat, rooms, safety centre (HTML, CSS and JS in one file) |
| `server.js` | Node.js server: serves the site and runs the chat over WebSocket (`/ws`) |
| `package.json` | One dependency: `ws` |

The server handles matching (prefers people with shared interests), skip/next, typing indicator,
rooms, the online count, rate limiting (5 messages per 5 seconds, 500 characters),
report and block, and a 24-hour ban after 3 different people report the same user.
Reports are appended to `reports.log` with the last 20 messages of that chat.

## Run it on your computer

1. Install Node.js 18 or newer from nodejs.org.
2. In this folder run:

       npm install
       npm start

3. Open http://localhost:3000 in two browser windows, press "Start chatting" in both, and they match with each other.

## Deploy, option A: a managed Node host (easiest)

A plain static host (GitHub Pages, shared cPanel hosting) will NOT work: the chat needs a
running Node process with WebSocket support. Use any platform that runs Node apps and
supports WebSockets, for example Render or Railway. Check their current plans and prices.

1. Create a GitHub repository and push this folder to it.
2. On the host, create a new "Web Service" from that repository.
   - Build command: `npm install`
   - Start command: `npm start`
   - Instances: exactly 1 (see "Limits" below)
3. Wait for the deploy and open the URL the host gives you to test.
4. Buy your domain from any registrar.
5. In the host's dashboard choose "Add custom domain" and enter your domain.
   It shows you DNS records (usually a CNAME for `www` and an A/ALIAS record for the root).
6. Add those records in your registrar's DNS settings. HTTPS is issued automatically
   once DNS has propagated (minutes to a few hours).

## Deploy, option B: your own VPS (Ubuntu)

    # on the server
    curl -fsSL https://deb.nodesource.com/setup_20.x | sudo -E bash -
    sudo apt install -y nodejs nginx
    sudo npm install -g pm2
    git clone <your repo> murmur && cd murmur && npm install
    IP_SALT=$(openssl rand -hex 16) pm2 start server.js --name murmur
    pm2 save && pm2 startup

Point your domain's A record at the server IP, then create `/etc/nginx/sites-available/murmur`:

    server {
      server_name yourdomain.com www.yourdomain.com;
      location / {
        proxy_pass http://127.0.0.1:3000;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $remote_addr;
        proxy_read_timeout 300s;
      }
    }

    sudo ln -s /etc/nginx/sites-available/murmur /etc/nginx/sites-enabled/
    sudo nginx -t && sudo systemctl reload nginx
    sudo apt install -y certbot python3-certbot-nginx
    sudo certbot --nginx -d yourdomain.com -d www.yourdomain.com

## Settings (environment variables)

| Variable | Default | Meaning |
|---|---|---|
| `PORT` | 3000 | Port to listen on (managed hosts set this for you) |
| `IP_SALT` | random at start | Secret used to hash IP addresses. Set a fixed value so blocks survive restarts |
| `TRUST_PROXY` | on | Reads the visitor IP from `X-Forwarded-For`. Set to `0` only if the server is directly exposed with no proxy in front |
| `REPORT_FILE` | `reports.log` | Where reports are written. On managed hosts the disk may reset on every deploy, so attach a persistent disk or send reports elsewhere |

## Limits to know before launch

- All state (who is waiting, who is paired, blocks, bans) is in memory in one process. A restart
  ends every chat and clears blocks and bans. Running 2 or more instances would split users into separate
  pools; scaling past one server needs Redis or similar.
- One server of this kind comfortably holds a few thousand simultaneous connections.
- Moderation is report-driven. Someone has to read `reports.log`. There is no automatic
  content filter and no admin dashboard yet.
- The 18+ check is a self-declared checkbox.
- Bans and blocks are by hashed IP address, so they can be evaded and can affect people sharing a network.
- The Safety centre text describes what this code does. Update it if you change the behaviour,
  and add a real privacy policy, terms and a contact address before going public.
  Chat platforms carry legal obligations that differ by country, so get that checked.
