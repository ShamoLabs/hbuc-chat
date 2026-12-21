# HBUC Chat: live version

Real anonymous 1-on-1 chat: matching, text and emoji, reports, admin dashboard, archive search, analytics.

## Run on your computer
    npm install
    ADMIN_PASSWORD="a-long-password-here" node server.js
User site: http://localhost:3000   Admin: http://localhost:3000/admin

## Put it live (any one option)
**A. Render / Railway / Fly.io:** upload this folder to GitHub, create a Web Service, build command `npm install`, start command `npm start`.
Set `ADMIN_PASSWORD` (10+ characters) and optionally `RETENTION_DAYS` (default 180).
Attach a persistent disk for the `data/` folder, otherwise chats and cases vanish on every restart.
**B. A VPS (Singapore or Mumbai is best for Bangladesh):** install Node 18+, copy the folder, run `pm2 start server.js`, and put Caddy or Nginx in front for HTTPS and WebSockets.
Point your domain at it. Cloudflare in front is recommended (free HTTPS, attack protection).

## Rules you must follow
1. **Run exactly ONE instance.** The waiting queue and live chats are held in memory.
2. **HTTPS only.** Never open the admin page over plain http.
3. **Back up `data/` daily** (messages.ndjson, sessions.ndjson, cases.json, bans.json, audit.ndjson).
4. Keep `ADMIN_PASSWORD` secret. Restrict `/admin` more with Cloudflare Access or an IP allowlist if you can.
5. Messages older than RETENTION_DAYS are removed when the server starts, so restart at least weekly.

## What is inside
- `server.js`: matching, relay, 15 messages per 10 s limit, 30 s reconnect grace, reports and cases, device-token bans (never IP), shadow-ban, hash-chained audit log, admin API.
- `public/index.html`: student site. `public/admin.html`: admin dashboard.
- Admin: Overview, Cases (reply, warn, shadow, 24h, 7d, permanent), Search (word or sentence, exact phrase, date range, transcript, IP view needs a reason), Analytics, Audit log.

## Not built yet
Image, voice and file sending, GIF search, Cloudflare Turnstile, per-admin accounts and roles (one shared admin password), legal-request module, export/import, field-level IP encryption, web push.

## Before you launch
- The server **stores chat text and IP addresses**. Your Terms must say so. The site shows two short lines; have a Bangladesh lawyer review them.
- The 18+ rule is only a promise in the Terms. Confirm with HBUC that no student is under 18.
- Get written permission from HBUC to use its name.
- Strangers can send anything. Check the Cases tab daily and keep moderators on at night.
