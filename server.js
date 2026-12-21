"use strict";
/* HBUC Chat server: Express + Socket.IO (live delivery) + Supabase Postgres (permanent storage).
   Runs on Render. Live state (queue, who is online) is in memory; every chat, message,
   photo, voice note, case and audit entry is saved to Supabase. */
const express = require("express"), http = require("http"), crypto = require("crypto"), path = require("path");
const { Server } = require("socket.io");

function build(sb, env) {
  env = env || process.env;
  const SEC = env.JWT_SECRET || "";
  if (SEC.length < 16) throw new Error("JWT_SECRET is missing (use 16+ random characters)");

  /* ---------- helpers ---------- */
  const NOW = () => Date.now(), rid = n => crypto.randomBytes(n).toString("hex");
  const ID = /^[-\w]{10,40}$/;
  const GIFRE = /^https:\/\/media\d*\.giphy\.com\/media\/[\w\/.-]+\.(gif|webp)(\?[\w=&.%-]*)?$/;
  const BD = 216e5; // Bangladesh is UTC+6
  const day = t => new Date((t || NOW()) + BD).toISOString().slice(0, 10);
  const dayStart = () => Math.floor((NOW() + BD) / 864e5) * 864e5 - BD;
  const E = (s, m, x) => ({ s, m, x });
  const hits = new Map();
  function limit(k, n, ms) { const t = NOW(), a = (hits.get(k) || []).filter(x => t - x < ms); if (a.length >= n) return false; a.push(t); hits.set(k, a); if (hits.size > 5000) hits.clear(); return true; }
  const ok = async p => { const r = await p; if (r.error) { const e = new Error(r.error.message || "database error"); e.code = r.error.code; throw e; } return r; };
  async function pages(mk, max) { const out = []; for (let f = 0; f < (max || 5000); f += 1000) { const r = await ok(mk(f, f + 999)); const d = r.data || []; out.push(...d); if (d.length < 1000) break; } return out; }
  const cnt = async (tbl, fn) => { let q = sb.from(tbl).select("*", { count: "exact", head: true }); if (fn) q = fn(q); return (await ok(q)).count || 0; };
  const locks = new Map();
  function withLock(k, fn) { const prev = locks.get(k) || Promise.resolve(); const run = prev.catch(() => {}).then(fn); const tail = run.catch(() => {}); locks.set(k, tail); tail.then(() => { if (locks.get(k) === tail) locks.delete(k); }); return run; }
  const ipOf = req => String(req.headers["cf-connecting-ip"] || req.headers["true-client-ip"] || String(req.headers["x-forwarded-for"] || "").split(",")[0].trim() || (req.socket && req.socket.remoteAddress) || "").slice(0, 60);

  /* ---------- signed tokens (device token for students, session token for admin) ---------- */
  const sign = o => { const p = Buffer.from(JSON.stringify(o)).toString("base64url"); return p + "." + crypto.createHmac("sha256", SEC).update(p).digest("base64url"); };
  function verify(t) {
    const [p, s] = String(t || "").split("."); if (!p || !s) return null;
    const e = crypto.createHmac("sha256", SEC).update(p).digest("base64url");
    if (e.length !== s.length || !crypto.timingSafeEqual(Buffer.from(e), Buffer.from(s))) return null;
    try { const o = JSON.parse(Buffer.from(p, "base64url")); return !o.exp || o.exp > NOW() ? o : null; } catch (e) { return null; }
  }
  const bearer = req => String(req.headers.authorization || "").slice(7);
  const uidOf = req => { const o = verify(bearer(req)); if (!o || o.k !== "u") throw E(401, "Sign in first"); return o.uid; };
  const A = req => { const o = verify(bearer(req)); if (!o || o.k !== "a") throw E(401, "auth"); };

  /* ---------- database helpers ---------- */
  const getSession = async cid => (await ok(sb.from("sessions").select("*").eq("cid", cid).maybeSingle())).data;
  const getMsg = async (cid, id) => (await ok(sb.from("messages").select("*").eq("cid", cid).eq("id", id).maybeSingle())).data;
  const getBan = async uid => (await ok(sb.from("bans").select("*").eq("uid", uid).maybeSingle())).data;
  const audit = (a, d) => ok(sb.from("audit").insert({ t: NOW(), a, d: String(d || "").slice(0, 300) })).catch(e => console.error("audit", e.message));
  const pub = s => ({ cid: s.cid, a: s.a, b: s.b, t: +s.t, n: s.n || 0, last: s.last ? +s.last : undefined, end: s.end_t ? +s.end_t : undefined, why: s.why || undefined, by: s.ended_by || undefined });
  async function sessionsOfUser(uid, lim) {
    const [x, y] = await Promise.all(["a", "b"].map(c => ok(sb.from("sessions").select("*").eq(c, uid).order("t", { ascending: false }).limit(lim || 100)).then(r => r.data || [])));
    return [...x, ...y].sort((p, q) => q.t - p.t).slice(0, lim || 100);
  }
  const listSessions = async (f, t, l, status) => {
    let q = sb.from("sessions").select("*").gte("t", f).lte("t", t);
    if (status === "live") q = q.is("end_t", null); else if (status === "ended") q = q.not("end_t", "is", null);
    return (await ok(q.order("t", { ascending: false }).limit(Math.min(l, 1000)))).data || [];
  };

  /* ---------- live state (memory) ---------- */
  const queue = new Map();   // uid -> {t,s,ip}
  const live = new Map();    // cid -> {a,b,t,n,seen:{}}
  const chatsOf = new Map(); // uid -> Set(cid)
  const socks = new Map();   // uid -> Set(socket)
  const pending = new Map(); // uid -> cid (matched while waiting)
  const link = (u, c) => { if (!chatsOf.has(u)) chatsOf.set(u, new Set()); chatsOf.get(u).add(c); };
  const unlink = (u, c) => { const s = chatsOf.get(u); if (s) { s.delete(c); if (!s.size) chatsOf.delete(u); } };
  const other = (c, u) => c.a === u ? c.b : c.a;

  const app = express(), server = http.createServer(app);
  const io = new Server(server, { maxHttpBufferSize: 1e5, pingInterval: 20000, pingTimeout: 20000 });
  const sendTo = (uid, ev, data, ack) => { const s = socks.get(uid); if (s) s.forEach(k => k.emit(ev, data, ack)); };
  const both = (c, ev, fn) => [c.a, c.b].forEach(u => sendTo(u, ev, typeof fn === "function" ? fn(u) : fn));

  /* what a student is allowed to see of a message (partner ids are hidden) */
  function view(m, uid) {
    const v = { id: m.id, cid: m.cid, u: m.u === uid ? uid : "p", t: +m.t, k: m.k };
    if (m.c) v.c = m.c; if (m.r) v.r = m.r; if (m.e) v.e = +m.e;
    if (m.d) v.d = 1; else if (m.x != null) v.x = m.x;
    const re = {}; for (const [u, e] of Object.entries(m.re || {})) if (e) re[u === uid ? uid : "p"] = e;
    if (Object.keys(re).length) v.re = re;
    return v;
  }
  const byView = (by, uid) => !by ? undefined : by === uid ? uid : by === "system" ? "system" : "p";

  async function endChat(cid, uid, why) {
    const c = live.get(cid); if (!c) return; live.delete(cid); unlink(c.a, cid); unlink(c.b, cid); pending.delete(c.a); pending.delete(c.b);
    const n = NOW();
    try { await ok(sb.from("sessions").update({ end_t: n, ended_by: uid, why }).eq("cid", cid)); } catch (e) { console.error("endChat", e.message); }
    both(c, "meta", u => ({ cid, status: "ended", by: byView(uid, u) }));
  }
  async function chatFor(uid, cid) {
    if (!ID.test(cid || "")) throw E(400, "Bad chat");
    const c = live.get(cid); if (c && (c.a === uid || c.b === uid)) return c;
    const s = await getSession(cid); if (s && (s.a === uid || s.b === uid)) throw E(409, "This chat has ended");
    throw E(403, "No such chat");
  }

  /* ---------- sockets ---------- */
  io.use((s, next) => { const o = verify(s.handshake.auth && s.handshake.auth.token); if (!o || o.k !== "u") return next(new Error("auth")); s.uid = o.uid; next(); });
  const presence = (uid, on) => (chatsOf.get(uid) || new Set()).forEach(cid => { const c = live.get(cid); if (c) sendTo(other(c, uid), "presence", { cid, on }); });
  io.on("connection", sock => {
    const uid = sock.uid; let set = socks.get(uid);
    if (!set) { set = new Set(); socks.set(uid, set); } set.add(sock); if (set.size === 1) presence(uid, true);
    sock.on("watch", async d => {
      try {
        const cid = d && d.cid; if (!ID.test(cid || "")) return;
        let c = live.get(cid), s = null; if (!c) { s = await getSession(cid); if (!s) return; }
        const a = c ? c.a : s.a, b = c ? c.b : s.b; if (a !== uid && b !== uid) return;
        const p = a === uid ? b : a;
        sock.emit("meta", { cid, status: c ? "live" : "ended", by: c ? undefined : byView(s.ended_by, uid) });
        const rows = (await ok(sb.from("messages").select("*").eq("cid", cid).order("t", { ascending: false }).limit(300))).data || [];
        rows.reverse().forEach(m => sock.emit("msg", { cid, m: view(m, uid) }));
        if (c) { sock.emit("presence", { cid, on: socks.has(p) }); if (c.seen[p]) sock.emit("seen", { cid, t: c.seen[p] }); }
      } catch (e) { console.error("watch", e.message); }
    });
    sock.on("typing", d => { const c = d && live.get(d.cid); if (c && (c.a === uid || c.b === uid) && limit("ty" + uid, 8, 1e4)) sendTo(other(c, uid), "typing", { cid: d.cid }); });
    sock.on("seen", d => { const c = d && live.get(d.cid); const t = d && +d.t; if (c && (c.a === uid || c.b === uid) && t > 0) { c.seen[uid] = t; sendTo(other(c, uid), "seen", { cid: d.cid, t }); } });
    sock.on("disconnect", () => { set.delete(sock); if (!set.size) { socks.delete(uid); queue.delete(uid); presence(uid, false); } });
  });

  /* ---------- web routes ---------- */
  app.set("trust proxy", true);
  app.use((req, res, next) => { res.set({ "X-Content-Type-Options": "nosniff", "Referrer-Policy": "no-referrer", "X-Frame-Options": "DENY" }); next(); });
  app.use("/api", (req, res, next) => { res.set("Cache-Control", "no-store"); next(); }, express.json({ limit: "2mb" }));
  const R = {};
  for (const m of ["get", "post"]) R[m] = (p, fn) => app[m]("/api/" + p, async (req, res) => {
    try {
      const out = await fn(req, res);
      if (out !== undefined && !res.writableEnded) res.json(out);
    } catch (e) {
      const s = (e && e.s) || 500; if (s === 500) console.error(e);
      res.status(s).json({ error: (e && e.m) || "Server error", ...((e && e.x) || {}) });
    }
  });
  const body = req => (req.body && typeof req.body === "object" ? req.body : {});

  const TABLES = ["sessions", "messages", "media", "bans", "cases", "audit"];
  async function dbCheck() { for (const t of TABLES) await ok(sb.from(t).select("*").limit(1)); }
  R.get("health", async req => {
    if (!req.query.db) return { ok: 1 };
    try { await dbCheck(); return { ok: 1, db: "ok" }; } catch (e) { return { ok: 1, db: "ERROR", message: String(e.message || e).slice(0, 200) }; }
  });
  R.post("session", req => {
    const o = verify(body(req).token); const uid = o && o.k === "u" && ID.test(o.uid) ? o.uid : rid(12);
    return { uid, token: sign({ k: "u", uid }) };
  });
  R.get("online", () => ({ n: socks.size }));

  /* matching */
  R.post("match", async req => {
    const uid = uidOf(req); if (!limit("m" + uid, 20, 6e4)) throw E(429, "Slow down");
    const ban = await getBan(uid), now = NOW();
    if (ban && ban.type !== "SHADOW" && (!ban.until || ban.until > now)) throw E(403, "banned", { banned: true, until: ban.until || null });
    const sh = !!(ban && ban.type === "SHADOW");
    const pc = pending.get(uid); if (pc && live.has(pc)) return { cid: pc }; pending.delete(uid);
    for (const c of [...(chatsOf.get(uid) || [])]) { const lc = live.get(c); if (lc && now - lc.t < 2e4) return { cid: c }; await endChat(c, uid, "rematch"); }
    for (const [u, v] of queue) if (now - v.t > 4e4 || !socks.has(u)) queue.delete(u);
    let partner = null, pv = null;
    for (const [u, v] of [...queue.entries()].sort((a, b) => a[1].t - b[1].t)) if (u !== uid && v.s === sh) { partner = u; pv = v; break; }
    const ip = ipOf(req);
    if (!partner) { queue.set(uid, { t: now, s: sh, ip }); return { queued: true }; }
    queue.delete(partner); queue.delete(uid);
    const cid = rid(12), row = { cid, a: uid, b: partner, t: now, n: 0, ip_a: ip, ip_b: pv.ip || "", geo_a: "", geo_b: "" };
    try { await ok(sb.from("sessions").insert(row)); } catch (e) { queue.set(partner, pv); throw e; }
    live.set(cid, { a: uid, b: partner, t: now, n: 0, seen: {} }); link(uid, cid); link(partner, cid); pending.set(partner, cid);
    sendTo(partner, "match", { cid }, () => { if (pending.get(partner) === cid) pending.delete(partner); });
    [["a", ip], ["b", pv.ip]].forEach(([w, i]) => geo(i).then(g => g && ok(sb.from("sessions").update({ ["geo_" + w]: g }).eq("cid", cid))).catch(() => {}));
    return { cid };
  });
  R.post("cancel", req => { const uid = uidOf(req); queue.delete(uid); pending.delete(uid); return { ok: 1 }; });
  R.post("leave", async req => {
    const uid = uidOf(req), b = body(req); queue.delete(uid); pending.delete(uid);
    if (ID.test(b.cid || "")) { const c = live.get(b.cid); if (c && (c.a === uid || c.b === uid)) await endChat(b.cid, uid, String(b.why || "left").slice(0, 12)); }
    return { ok: 1 };
  });

  /* messages */
  function sniff(d, k) {
    const m = /^data:(image\/(?:jpeg|png|webp|gif)|audio\/(?:webm|ogg|mp4|mpeg|x-m4a|aac))(?:;codecs=[\w.]+)?;base64,/.exec(d); if (!m) return false;
    if ((k === "image") !== m[1].startsWith("image/")) return false;
    const b = Buffer.from(d.slice(m[0].length, m[0].length + 24), "base64"), a = b.toString("latin1");
    if (k === "image") return (b[0] === 0xFF && b[1] === 0xD8) || a.slice(1, 4) === "PNG" || a.slice(0, 4) === "GIF8" || (a.slice(0, 4) === "RIFF" && a.slice(8, 12) === "WEBP");
    return (b[0] === 0x1A && b[1] === 0x45) || a.slice(0, 4) === "OggS" || a.slice(4, 8) === "ftyp" || (b[0] === 0xFF && (b[1] & 0xE0) === 0xE0) || a.slice(0, 3) === "ID3";
  }
  R.post("send", async req => {
    const uid = uidOf(req), b = body(req), c = await chatFor(uid, b.cid);
    if (!limit("s" + uid, 20, 1e4)) throw E(429, "Slow down a little");
    const k = b.k || "text", now = NOW(), id = rid(8); let x = null, d = null;
    if (k === "text") { x = String(b.x || "").slice(0, 2000); if (!x.trim()) throw E(400, "Empty"); }
    else if (k === "sticker") { x = String(b.x || "").slice(0, 8); if (!x) throw E(400, "Bad sticker"); }
    else if (k === "gif") { x = String(b.x || ""); if (!GIFRE.test(x) || x.length > 400) throw E(400, "Bad GIF"); }
    else if (k === "image" || k === "voice") { d = String(b.d || ""); if (d.length > (k === "image" ? 9e5 : 12e5)) throw E(413, "File is too big"); if (!sniff(d, k)) throw E(415, "Unsupported file"); if (!limit("f" + uid, 1, 3000)) throw E(429, "Slow down a little"); }
    else throw E(400, "Bad type");
    const row = { id, cid: b.cid, u: uid, t: now, k, c: String(b.c || "").slice(0, 20), x, r: typeof b.reply === "string" && ID.test(b.reply) ? b.reply : null, e: null, d: false, unsent: null, re: {}, edits: [], sx: k === "text" ? x : null };
    c.n++;
    try {
      await Promise.all([ok(sb.from("messages").insert(row)), d ? ok(sb.from("media").insert({ id, cid: b.cid, k, data: d, u: uid, t: now })) : null, ok(sb.from("sessions").update({ n: c.n, last: now }).eq("cid", b.cid))]);
    } catch (e) { c.n--; throw e; }
    both(c, "msg", u => ({ cid: b.cid, m: view(row, u) }));
    return { id, m: view(row, uid) };
  });
  async function mutate(req, fn) {
    const uid = uidOf(req), b = body(req), c = await chatFor(uid, b.cid);
    if (!ID.test(b.mid || "")) throw E(400, "Bad message");
    return withLock(b.cid + b.mid, async () => {
      const g = await getMsg(b.cid, b.mid); if (!g) throw E(404, "Message not found");
      const patch = fn(g, uid, b); const row = { ...g, ...patch };
      await ok(sb.from("messages").update(patch).eq("cid", b.cid).eq("id", b.mid));
      both(c, "msg", u => ({ cid: b.cid, m: view(row, u) }));
      return { ok: 1, m: view(row, uid) };
    });
  }
  R.post("edit", req => mutate(req, (g, uid, b) => {
    if (g.u !== uid || g.k !== "text" || g.d || NOW() - g.t > 9e5) throw E(403, "You can edit text messages for 15 minutes");
    const x = String(b.x || "").slice(0, 2000); if (!x.trim()) throw E(400, "Empty");
    const n = NOW(); return { x, e: n, edits: [...(g.edits || []), { t: n, x: g.x }], sx: x + "\n" + (g.sx || g.x || "") };
  }));
  R.post("unsend", req => mutate(req, (g, uid) => { if (g.u !== uid || g.d) throw E(403, "Cannot unsend"); return { d: true, unsent: NOW() }; }));
  R.post("react", req => mutate(req, (g, uid, b) => {
    if (g.d) throw E(403, "Message was unsent"); const re = { ...(g.re || {}) }, e = b.emoji ? String(b.emoji).slice(0, 8) : null;
    if (e) re[uid] = e; else delete re[uid]; return { re };
  }));
  R.get("media", async req => {
    const uid = uidOf(req), cid = String(req.query.cid || ""), id = String(req.query.id || "");
    if (!ID.test(cid) || !ID.test(id)) throw E(400, "bad");
    const s = await getSession(cid); if (!s || (s.a !== uid && s.b !== uid)) throw E(403, "No such chat");
    const m = await getMsg(cid, id); if (!m || m.d || !["image", "voice"].includes(m.k)) throw E(404, "gone");
    const r = await ok(sb.from("media").select("data").eq("id", id).maybeSingle()); if (!r.data) throw E(404, "gone");
    return { d: r.data.data };
  });

  /* reports and cases */
  let caseSeq = 1000;
  R.post("report", async req => {
    const uid = uidOf(req), b = body(req); if (!ID.test(b.cid || "")) throw E(403, "No such chat");
    const s = await getSession(b.cid); if (!s || (s.a !== uid && s.b !== uid)) throw E(403, "No such chat");
    if (!limit("r" + uid, 6, 36e5)) throw E(429, "Too many reports");
    const reason = ["spam", "bot", "abuse", "unsafe", "help"].includes(b.reason) ? b.reason : "other", sub = s.a === uid ? s.b : s.a;
    let c, code;
    for (let i = 0; i < 4; i++) {
      code = "HB-" + rid(3).toUpperCase();
      c = { id: "C-" + (++caseSeq), code, reason, cid: b.cid, reporter: uid, subject: sub, priority: ["abuse", "unsafe", "help"].includes(reason) ? "High" : reason === "spam" ? "Medium" : "Low", status: "Open", t: NOW(), thread: [] };
      try { await ok(sb.from("cases").insert(c)); break; } catch (e) { if (i === 3) throw e; }
    }
    await endChat(b.cid, uid, "report"); return { code };
  });
  const caseByCode = async code => (await ok(sb.from("cases").select("*").eq("code", String(code || "").toUpperCase().slice(0, 12)).maybeSingle())).data;
  R.get("case", async req => { if (!limit("c" + ipOf(req), 20, 6e4)) throw E(429, "Slow down"); const c = await caseByCode(req.query.code); if (!c) throw E(404, "Not found"); return { status: c.status, thread: c.thread || [] }; });
  R.post("case-msg", async req => {
    if (!limit("cm" + ipOf(req), 6, 36e5)) throw E(429, "Slow down"); const b = body(req), t = String(b.text || "").slice(0, 1000), c = await caseByCode(b.code);
    if (!c || !t.trim()) throw E(400, "Bad");
    await withLock("case" + c.id, async () => { const f = (await ok(sb.from("cases").select("thread").eq("id", c.id).maybeSingle())).data; await ok(sb.from("cases").update({ thread: [...(f.thread || []), { from: "user", t: NOW(), text: t }] }).eq("id", c.id)); });
    return { ok: 1 };
  });

  R.get("gif", async req => {
    const K = env.GIPHY_KEY; if (!K) return { off: true, items: [] }; if (!limit("g" + ipOf(req), 40, 6e4)) throw E(429, "Slow down");
    const t = String(req.query.q || "").trim().slice(0, 60), u = new URL("https://api.giphy.com/v1/gifs/" + (t ? "search" : "trending"));
    u.search = new URLSearchParams({ api_key: K, limit: 24, rating: env.GIPHY_RATING || "pg-13", ...(t ? { q: t } : {}) });
    try { const d = await (await fetch(u, { signal: AbortSignal.timeout(5e3) })).json(); return { items: (d.data || []).map(g => ({ p: g.images.fixed_height_small.url, u: g.images.fixed_height.url })).filter(g => GIFRE.test(g.u) && GIFRE.test(g.p)) }; } catch (e) { return { items: [] }; }
  });

  /* approximate location from IP (best effort, cached, never blocks chatting) */
  const geoCache = new Map();
  async function geo(ip) {
    if (!ip || env.GEO_LOOKUP === "off") return ""; if (geoCache.has(ip)) return geoCache.get(ip); let g = "";
    try { if (!/^(10\.|127\.|192\.168\.|::1|::ffff:127)/.test(ip)) { const j = await (await fetch("https://ipwho.is/" + encodeURIComponent(ip) + "?fields=success,city,country", { signal: AbortSignal.timeout(3e3) })).json(); if (j.success) g = [j.city, j.country].filter(Boolean).join(", "); } } catch (e) {}
    if (geoCache.size > 2000) geoCache.clear(); geoCache.set(ip, g); return g;
  }

  /* ---------- admin ---------- */
  async function chatData(cid) {
    const s = await getSession(cid);
    const rows = await pages((f, t) => sb.from("messages").select("*").eq("cid", cid).order("t", { ascending: true }).range(f, t), 5000);
    return { cid, meta: s ? pub(s) : {}, status: s ? (s.end_t ? "ended" : "live") : undefined,
      msgs: rows.map(m => ({ id: m.id, u: m.u, t: +m.t, k: m.k, x: m.x == null ? undefined : m.x, e: m.e ? +m.e : undefined, unsent: m.unsent ? +m.unsent : undefined, edits: m.edits && m.edits.length ? m.edits : undefined })) };
  }
  async function chatsData(cids) { const out = []; for (let i = 0; i < cids.length; i += 8) out.push(...await Promise.all(cids.slice(i, i + 8).map(chatData))); return out; }
  const tz = t => new Date(t + BD).toISOString().replace("T", " ").slice(0, 16);
  const who = (c, u) => u === c.meta.a ? "A" : "B";
  const desc = m => m.unsent && m.k === "text" ? `${m.x} [unsent]` : m.k === "text" ? m.x + (m.e ? " [edited]" : "") : m.k === "sticker" ? "[sticker] " + m.x : m.k === "gif" ? "[gif]" : m.k === "image" ? "[photo]" + (m.unsent ? " [unsent]" : "") : "[voice note]" + (m.unsent ? " [unsent]" : "");
  function format(list, fmt) {
    if (fmt === "json") return [JSON.stringify(list, null, 1), "application/json", "json"];
    if (fmt === "csv") { const q = s => '"' + String(s == null ? "" : s).replace(/"/g, '""') + '"'; return [["chat,time_bd,sender,device,type,text,edited,unsent"].concat(list.flatMap(c => c.msgs.map(m => [c.cid, tz(m.t), who(c, m.u), m.u.slice(0, 8), m.k, q(m.k === "text" || m.k === "sticker" || m.k === "gif" ? m.x : ""), m.e ? 1 : 0, m.unsent ? 1 : 0].join(",")))).join("\n"), "text/csv", "csv"]; }
    return [list.map(c => `=== Chat ${c.cid} · ${tz(c.meta.t || 0)} (BD time) · A=${(c.meta.a || "").slice(0, 8)} B=${(c.meta.b || "").slice(0, 8)} ===\n` + c.msgs.map(m => `[${tz(m.t)}] ${who(c, m.u)}: ${desc(m)}`).join("\n")).join("\n\n"), "text/plain", "txt"];
  }
  const range = q => [+q.from || 0, +q.to || NOW() + 864e5];

  R.post("admin/login", async (req) => {
    const pw = String(env.ADMIN_PASSWORD || "").trim(); if (pw.length < 10) throw E(500, "ADMIN_PASSWORD must be 10+ characters"); const ip = ipOf(req);
    if (!limit("al" + ip, 8, 9e5)) throw E(429, "Too many attempts");
    const a = Buffer.from(String(body(req).password || "").trim()), p = Buffer.from(pw);
    if (a.length !== p.length || !crypto.timingSafeEqual(a, p)) { await audit("Login failed", ip); throw E(401, "Wrong password"); }
    await audit("Login", ip); return { token: sign({ k: "a", exp: NOW() + 432e5 }) };
  });
  R.get("admin/overview", async req => { A(req); const ds = dayStart(); const [open, msgsToday, chatsToday] = await Promise.all([cnt("cases", q => q.neq("status", "Closed")), cnt("messages", q => q.gte("t", ds)), cnt("sessions", q => q.gte("t", ds))]); return { online: socks.size, queue: queue.size, active: live.size, open, msgsToday, chatsToday }; });
  R.get("admin/chats", async req => { A(req); const [f, t] = range(req.query); return (await listSessions(f, t, +req.query.limit || 300, req.query.status)).map(pub); });
  R.get("admin/chat", async req => { A(req); const cid = String(req.query.cid || ""); if (!ID.test(cid)) throw E(400, "bad"); await audit("Transcript view", cid); return chatData(cid); });
  R.get("admin/media", async req => {
    A(req); const c = String(req.query.cid || ""), i = String(req.query.id || ""); if (!ID.test(c) || !ID.test(i)) throw E(400, "bad");
    const v = (await ok(sb.from("media").select("data,k").eq("id", i).eq("cid", c).maybeSingle())).data; if (!v) throw E(404, "gone"); return { d: v.data, k: v.k };
  });
  R.get("admin/search", async req => {
    A(req); const s = String(req.query.q || "").trim().toLowerCase(); if (!s) return []; const ex = req.query.exact === "1", words = ex ? [s] : s.split(/\s+/).slice(0, 8);
    await audit("Archive search", s + (ex ? " (exact)" : "")); const [f, t] = range(req.query);
    let q = sb.from("messages").select("cid,t,x,sx").eq("k", "text").gte("t", f).lte("t", t);
    for (const w of words) q = q.ilike("sx", "%" + w.replace(/[\\%_]/g, "\\$&") + "%");
    const rows = (await ok(q.order("t", { ascending: false }).limit(1000))).data || [], by = new Map();
    for (const m of rows) { const e = by.get(m.cid) || { cid: m.cid, t: +m.t, hits: 0, sample: [] }; e.hits++; if (e.sample.length < 3) { const cur = String(m.x || ""); const old = cur.toLowerCase().includes(words[0]) ? null : String(m.sx || "").split("\n").find(l => l.toLowerCase().includes(words[0])); e.sample.push((old ? "(before edit) " + old : cur).slice(0, 140)); } by.set(m.cid, e); }
    const out = [...by.values()]; const ss = out.length ? (await ok(sb.from("sessions").select("cid,t").gte("t", 0).in("cid", out.map(o => o.cid).slice(0, 200)))).data || [] : [];
    const st = new Map(ss.map(x => [x.cid, +x.t])); out.forEach(o => { if (st.has(o.cid)) o.t = st.get(o.cid); }); return out.sort((a, b) => b.t - a.t);
  });
  R.get("admin/user", async req => {
    A(req); const uid = String(req.query.uid || ""); if (!ID.test(uid)) throw E(400, "bad"); await audit("User history", uid.slice(0, 8));
    const ss = await sessionsOfUser(uid, 100); return { uid, chats: ss.map(pub), full: req.query.full === "1" ? await chatsData(ss.map(s => s.cid)) : undefined };
  });
  R.get("admin/export", async (req, res) => {
    A(req); const q = req.query, fmt = ["txt", "csv", "json"].includes(q.fmt) ? q.fmt : "txt"; let list;
    if (q.cid) { if (!ID.test(String(q.cid))) throw E(400, "bad"); list = [await chatData(String(q.cid))]; }
    else if (q.uid) { if (!ID.test(String(q.uid))) throw E(400, "bad"); list = await chatsData((await sessionsOfUser(String(q.uid), 200)).map(s => s.cid)); }
    else { const [f, t] = range(q); list = await chatsData((await listSessions(f, t, +q.limit || 500)).map(s => s.cid)); }
    await audit("Export", `${fmt} · ${list.length} chats`); const [out, type, ext] = format(list, fmt);
    res.set({ "Content-Type": type + "; charset=utf-8", "Content-Disposition": `attachment; filename="hbuc-chat-export.${ext}"` }); res.status(200).send(out);
  });
  R.post("admin/ip", async req => {
    A(req); const b = body(req), why = String(b.reason || "").trim(); if (why.length < 5 || !ID.test(b.cid || "")) throw E(400, "Reason required");
    const s = await getSession(b.cid); if (!s) throw E(404, "none"); await audit("IP view", b.cid + " | " + why); return { A: [s.ip_a, s.geo_a], B: [s.ip_b, s.geo_b] };
  });
  R.get("admin/cases", async req => { A(req); return ((await ok(sb.from("cases").select("*").order("t", { ascending: false }).limit(500))).data || []).map(c => ({ ...c, reporter: undefined, thread: c.thread || [] })); });
  R.post("admin/case", async req => {
    A(req); const b = body(req), c = (await ok(sb.from("cases").select("*").eq("id", String(b.id || "")).maybeSingle())).data; if (!c) throw E(404, "none");
    const d = NOW(), S = { shadow: ["SHADOW", 0], temp24: ["TEMP", 864e5], temp7: ["TEMP", 6048e5], perm: ["PERMANENT", 0] }, a = b.action, up = {};
    if (S[a]) {
      await ok(sb.from("bans").upsert({ uid: c.subject, type: S[a][0], until: S[a][1] ? d + S[a][1] : 0, t: d })); up.status = "Closed";
      if (a !== "shadow") { queue.delete(c.subject); for (const cid of [...(chatsOf.get(c.subject) || [])]) await endChat(cid, "system", "banned"); }
    } else if (a === "dismiss" || a === "warn") up.status = "Closed"; else if (a === "review") up.status = "In review";
    if (a === "reply" && b.text) up.thread = [...(c.thread || []), { from: "admin", t: d, text: String(b.text).slice(0, 1000) }];
    if (Object.keys(up).length) await ok(sb.from("cases").update(up).eq("id", c.id));
    await audit("Case " + c.id, a + " (device token, never IP)"); return { ok: 1 };
  });
  R.get("admin/audit", async req => { A(req); return (await ok(sb.from("audit").select("t,a,d").order("t", { ascending: false }).limit(200))).data || []; });
  const STOP = new Set("the and you for are but not what with this that have from your can just how why who will was all any".split(" "));
  R.get("admin/analytics", async req => {
    A(req); const since = NOW() - 14 * 864e5;
    const ss = await pages((f, t) => sb.from("sessions").select("cid,a,b,t,n,end_t").gte("t", since).order("t", { ascending: false }).range(f, t), 5000);
    const days = [...Array(14)].map((_, i) => day(NOW() - (13 - i) * 864e5)), sd = Object.fromEntries(days.map(d => [d, 0])), md = { ...sd }, hr = Array(24).fill(0), dev = {};
    let dur = 0, dn = 0, msgs = 0, short = 0;
    for (const s of ss) { const d = day(+s.t); if (d in sd) { sd[d]++; md[d] += s.n || 0; } hr[new Date(+s.t + BD).getUTCHours()]++; [s.a, s.b].forEach(u => dev[u] = (dev[u] || 0) + 1); msgs += s.n || 0; if (s.end_t) { dn++; dur += s.end_t - s.t; if (s.end_t - s.t < 3e4) short++; } }
    const w = {}; (await pages((f, t) => sb.from("messages").select("x").eq("k", "text").gte("t", since).order("t", { ascending: false }).range(f, t), 3000)).forEach(m => (String(m.x || "").toLowerCase().match(/[\p{L}\p{N}]{3,}/gu) || []).forEach(x => { if (!STOP.has(x)) w[x] = (w[x] || 0) + 1; }));
    const rc = {}; ((await ok(sb.from("cases").select("reason"))).data || []).forEach(c => rc[c.reason] = (rc[c.reason] || 0) + 1);
    const [tS, tM, tC, tI, tV] = await Promise.all([cnt("sessions"), cnt("messages"), cnt("cases"), cnt("messages", q => q.eq("k", "image")), cnt("messages", q => q.eq("k", "voice"))]), devs = Object.keys(dev);
    return { days, sessions: days.map(d => sd[d]), messages: days.map(d => md[d]), hours: hr, totals: { sessions: tS, messages: tM, devices: devs.length, cases: tC },
      avgSec: dn ? Math.round(dur / dn / 1e3) : 0, avgMsgs: ss.length ? +(msgs / ss.length).toFixed(1) : 0, shortPct: dn ? Math.round(100 * short / dn) : 0, reportPct: tS ? +(100 * tC / tS).toFixed(1) : 0,
      returningPct: devs.length ? Math.round(100 * devs.filter(x => dev[x] > 1).length / devs.length) : 0, topWords: Object.entries(w).sort((a, b) => b[1] - a[1]).slice(0, 15), reasons: rc, media: { image: tI, voice: tV, gif: 0 } };
  });

  /* ---------- pages ---------- */
  const pub_ = path.join(__dirname, "public");
  app.get("/admin", (req, res) => res.sendFile(path.join(pub_, "admin.html")));
  app.get("/privacy", (req, res) => res.sendFile(path.join(pub_, "privacy.html")));
  app.use(express.static(pub_));
  app.use((err, req, res, next) => res.status(err.status || 500).json({ error: "Bad request" }));

  /* ---------- background jobs ---------- */
  async function sweep() {
    await ok(sb.from("sessions").select("cid").limit(1)); // tiny query so a free Supabase project is never idle
    for (const [cid, c] of [...live]) if (NOW() - c.t > 216e5) await endChat(cid, "system", "timeout");
    const days = +env.RETENTION_DAYS || 0; if (!days) return;
    const old = (await ok(sb.from("sessions").select("cid").lt("t", NOW() - days * 864e5).limit(200))).data || [];
    if (!old.length) return; const keep = new Set(((await ok(sb.from("cases").select("cid"))).data || []).map(c => c.cid));
    const del = old.map(o => o.cid).filter(c => !keep.has(c) && !live.has(c)); if (del.length) await ok(sb.from("sessions").delete().in("cid", del));
  }
  async function restore() {
    const rows = (await ok(sb.from("sessions").select("*").is("end_t", null))).data || [];
    for (const s of rows) { if (NOW() - s.t > 216e5) { await ok(sb.from("sessions").update({ end_t: NOW(), ended_by: "system", why: "timeout" }).eq("cid", s.cid)); continue; } live.set(s.cid, { a: s.a, b: s.b, t: +s.t, n: s.n || 0, seen: {} }); link(s.a, s.cid); link(s.b, s.cid); }
    caseSeq = 1000 + await cnt("cases");
  }
  const timers = [];
  function start() { timers.push(setInterval(() => sweep().catch(e => console.error("sweep", e.message)), 6e5)); timers.forEach(t => t.unref && t.unref()); return dbCheck().then(() => console.log("Database OK: all 6 tables found")).catch(e => console.error("DATABASE PROBLEM: " + e.message + "  -> check SUPABASE_URL, SUPABASE_SERVICE_KEY and that schema.sql was run")).then(() => restore()).then(() => sweep()).catch(e => console.error("startup", e.message)); }
  function stop() { timers.forEach(clearInterval); io.close(); server.close(); }
  return { app, server, io, start, stop, state: { live, queue, socks } };
}

module.exports = build;

if (require.main === module) {
  const { createClient } = require("@supabase/supabase-js");
  const need = ["SUPABASE_URL", "SUPABASE_SERVICE_KEY", "JWT_SECRET", "ADMIN_PASSWORD"].filter(k => !process.env[k]);
  if (need.length) { console.error("Missing environment variables: " + need.join(", ")); process.exit(1); }
  const sb = createClient(process.env.SUPABASE_URL, process.env.SUPABASE_SERVICE_KEY, { auth: { persistSession: false, autoRefreshToken: false } });
  const s = build(sb);
  s.start().then(() => s.server.listen(+process.env.PORT || 3000, () => console.log("HBUC Chat listening on " + (process.env.PORT || 3000))));
}
