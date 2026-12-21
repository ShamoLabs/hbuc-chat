// Tiny in-memory stand-in for the parts of supabase-js the server uses (tests only).
module.exports = function fake() {
  const T = { sessions: [], messages: [], media: [], bans: [], cases: [], audit: [] }, PK = { sessions: "cid", messages: "id", media: "id", bans: "uid", cases: "id" };
  const cl = x => x === undefined ? x : JSON.parse(JSON.stringify(x));
  return { _T: T, from(name) {
    let op = "select", payload, opts = {}, f = [], ord = null, lim = null, rng = null, single = null;
    const nz = v => v === undefined ? null : v, q = {
      select(c, o) { if (op === "select") opts = o || {}; return q; }, insert(p) { op = "insert"; payload = p; return q; }, upsert(p) { op = "upsert"; payload = p; return q; },
      update(p) { op = "update"; payload = p; return q; }, delete() { op = "delete"; return q; },
      eq: (c, v) => (f.push(r => nz(r[c]) === v), q), neq: (c, v) => (f.push(r => nz(r[c]) !== v), q), gte: (c, v) => (f.push(r => r[c] >= v), q), lte: (c, v) => (f.push(r => r[c] <= v), q),
      lt: (c, v) => (f.push(r => r[c] < v), q), is: (c, v) => (f.push(r => nz(r[c]) === v), q), not: (c, o, v) => (f.push(r => nz(r[c]) !== v), q),
      in: (c, a) => (f.push(r => a.includes(r[c])), q), ilike: (c, p) => { const re = new RegExp("^" + p.replace(/\\(.)/g, "\u0001$1").replace(/[.*+?^${}()|[\]]/g, "\\$&").replace(/%/g, ".*").replace(/_/g, ".").replace(/\u0001(.)/g, (m, ch) => ch.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")) + "$", "is"); f.push(r => r[c] != null && re.test(String(r[c]))); return q; },
      order(c, o) { ord = [c, !(o && o.ascending === false)]; return q; }, limit(n) { lim = n; return q; }, range(a, b) { rng = [a, b]; return q; },
      maybeSingle() { single = "maybe"; return q; }, single() { single = "one"; return q; },
      then(res, rej) { try { res(run()); } catch (e) { rej(e); } }
    };
    function run() {
      const rows = T[name], match = r => f.every(g => g(r));
      if (op === "insert" || op === "upsert") {
        for (const p of [].concat(payload)) {
          const row = cl(p), pk = PK[name], i = pk ? rows.findIndex(r => r[pk] === row[pk]) : -1;
          if (i >= 0) { if (op === "insert") return { data: null, error: { message: "duplicate key", code: "23505" } }; rows[i] = { ...rows[i], ...row }; continue; }
          if (name === "cases" && rows.some(r => r.code === row.code)) return { data: null, error: { message: "duplicate code", code: "23505" } };
          if (name === "messages" && !T.sessions.some(s => s.cid === row.cid)) return { data: null, error: { message: "fk violation" } };
          rows.push(row);
        } return { data: null, error: null };
      }
      if (op === "update") { rows.filter(match).forEach(r => Object.assign(r, cl(payload))); return { data: null, error: null }; }
      if (op === "delete") { T[name] = rows.filter(r => !match(r)); if (name === "sessions") { const ids = new Set(T.sessions.map(s => s.cid)); T.messages = T.messages.filter(m => ids.has(m.cid)); T.media = T.media.filter(m => ids.has(m.cid)); } return { data: null, error: null }; }
      let out = rows.filter(match); const count = out.length;
      if (ord) out = [...out].sort((a, b) => (a[ord[0]] > b[ord[0]] ? 1 : a[ord[0]] < b[ord[0]] ? -1 : 0) * (ord[1] ? 1 : -1));
      if (rng) out = out.slice(rng[0], rng[1] + 1); if (lim != null) out = out.slice(0, lim);
      if (opts.head) return { data: null, count, error: null };
      out = out.map(cl); if (single) return { data: out[0] || null, error: null };
      return { data: out, count, error: null };
    }
    return q;
  } };
};
