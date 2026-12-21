-- HBUC Chat: Supabase database. Paste this whole file into Supabase > SQL Editor > New query > Run.
create extension if not exists pg_trgm;

create table if not exists sessions (
  cid text primary key,
  a text not null, b text not null,
  t bigint not null,                 -- start time (ms)
  n int not null default 0,          -- message count
  last bigint,
  end_t bigint, ended_by text, why text,
  ip_a text default '', ip_b text default '', geo_a text default '', geo_b text default ''
);
create index if not exists sessions_t on sessions (t desc);
create index if not exists sessions_a on sessions (a);
create index if not exists sessions_b on sessions (b);
create index if not exists sessions_live on sessions (cid) where end_t is null;

create table if not exists messages (
  id text primary key,
  cid text not null references sessions(cid) on delete cascade,
  u text not null, t bigint not null, k text not null,
  x text, c text, r text, e bigint,
  sx text,                           -- search text: current text plus every earlier edited version
  d boolean not null default false,  -- unsent (students see "unsent", admins still see the original)
  unsent bigint,
  re jsonb not null default '{}'::jsonb,
  edits jsonb not null default '[]'::jsonb
);
create index if not exists messages_cid_t on messages (cid, t);
create index if not exists messages_t on messages (t);
create index if not exists messages_sx_trgm on messages using gin (sx gin_trgm_ops);

create table if not exists media (
  id text primary key,
  cid text references sessions(cid) on delete cascade,
  k text, data text not null, u text, t bigint
);
create index if not exists media_cid on media (cid);

create table if not exists bans (uid text primary key, type text, until bigint default 0, t bigint);

create table if not exists cases (
  id text primary key, code text unique not null,
  reason text, cid text, reporter text, subject text,
  priority text, status text default 'Open', t bigint,
  thread jsonb not null default '[]'::jsonb
);

create table if not exists audit (id bigserial primary key, t bigint, a text, d text);
create index if not exists audit_t on audit (t desc);

-- Lock every table. Only the server (service_role key) can read or write. The public anon key gets nothing.
alter table sessions enable row level security;
alter table messages enable row level security;
alter table media    enable row level security;
alter table bans     enable row level security;
alter table cases    enable row level security;
alter table audit    enable row level security;
