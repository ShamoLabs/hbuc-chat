# HBUC Chat v3: setup guide (GitHub + Render + Supabase)

Everything permanent (chats, photos, voice notes, cases, bans, audit log) is saved in **Supabase**.
Render only runs the program. Render's own disk is wiped on every restart, so nothing is stored there.

## What is in this folder
- `server.js` the chat server (Express + Socket.IO), `package.json`, `render.yaml`
- `schema.sql` creates the Supabase tables
- `public/index.html` student site, `public/admin.html` admin panel (at `/admin`), `public/privacy.html` (at `/privacy`)
- `test/` automatic tests (`npm test`), not needed on Render

## Step 1: Supabase (10 minutes)
1. Go to supabase.com, sign in, **New project**. Name `hbuc-chat`, pick a strong database password, region **Southeast Asia (Singapore)**, plan **Free**.
2. Wait until the project is ready. Open **SQL Editor > New query**, paste the full content of `schema.sql`, click **Run**. It should say "Success".
3. Open **Project Settings > API** (or **API Keys**). Copy two things:
   - **Project URL** (looks like `https://abcd.supabase.co`)
   - the **service_role** secret key (long text starting with `eyJ`). If you only see the new "secret" key (`sb_secret_...`), use that one.
4. The service_role / secret key is a master key. Only paste it into Render. Never put it in GitHub or in any file in `public/`.

## Step 2: GitHub
1. In https://github.com/ShamoLabs/hbuc-chat delete the old files (`server.js`, `data/`, old `public/` files, `vercel.json`, `api/`, `database.rules.json`, `firebase-config.js` if they are there).
2. **Add file > Upload files**, drag in everything from this folder (the files, not the zip itself, and not `node_modules`). Click **Commit changes**.
3. Check that `server.js` and `package.json` are at the top level of the repo, not inside a sub-folder.

## Step 3: Render
1. Open your Render web service > **Settings**. Set **Build Command** `npm install` and **Start Command** `npm start`. Region Singapore is best.
2. **Environment** tab, add:

| Name | Value |
|---|---|
| `SUPABASE_URL` | Project URL from Step 1.3 |
| `SUPABASE_SERVICE_KEY` | service_role key from Step 1.3 |
| `ADMIN_PASSWORD` | long passphrase, 12+ characters |
| `JWT_SECRET` | any long random text, 16+ characters. Do not change it later, or every student gets a new device ID |
| `GIPHY_KEY` | optional, free key from developers.giphy.com, makes GIF search work |
| `RETENTION_DAYS` | `0` keeps everything forever. For example `180` deletes chats older than 180 days (chats attached to a report are kept) |

3. **Manual Deploy > Deploy latest commit.** When the log says `HBUC Chat listening`, open your Render URL.

## Step 4: Keep it awake (important on the free plan)
Render Free puts the service to sleep after 15 minutes without visitors. The first student then waits about 30 to 60 seconds, and anyone waiting in the queue is lost.
Fix: make a free monitor at uptimerobot.com (HTTP monitor, every 5 minutes) for `https://YOUR-SITE.onrender.com/api/health`. This also keeps the Supabase project from pausing. Check Render's current free-plan hours; one always-on service normally fits.

## Step 5: Test with two phones
1. Open the site on phone A and B, tap **I agree**. They should match within seconds.
2. Send text, photo, voice, reaction; try reply, edit, unsend, and the emoji panel. Ticks turn blue when read.
3. Open `/admin`, sign in. Go to **All chats**, set a date range, open a chat, export. Open **Device history** for one device to see all its conversations together.
4. Report from a phone. A case appears under **Cases**. Ban buttons work on the device, not the IP.
5. In Supabase **Table Editor** you should see rows in `sessions` and `messages`. That is your permanent data.

## Good to know
- **Free limits:** Supabase Free has 500 MB database space. Text is tiny; photos and voice notes are the big part (about 100 to 600 KB each). If space runs low, set `RETENTION_DAYS`, or upgrade Supabase.
- **Restarts:** when Render restarts or redeploys, people currently waiting in the queue must tap Start again. Chats in progress are restored and keep working.
- **Search** covers the current text and every earlier edited version of a message. Unsent messages stay visible to admins.
- **IP and location:** the IP comes from Render's proxy headers. Test it once: open `/admin`, open your own test chat, use **View IP** and check that it shows your real public IP. City and country come from a free lookup (ipwho.is) and are approximate. Set `GEO_LOOKUP=off` to disable the lookup.
- **Admin password** gives access to every chat. Use a strong passphrase and do not share it. All admin views, searches, exports and IP views are written to the audit log.
- Clearing browser data gives a student a new device ID, so device bans are a speed bump, not a wall. That is the trade-off of having no login.

## Before you launch publicly
- Have a Bangladesh lawyer read `/privacy` and the Terms.
- Confirm with HBUC that no student is under 18, and get permission to use the college name.
- Keep moderators on at night. There is no automatic content filter.
- `npm test` runs 50 checks on a fake Supabase, including two full browser sessions chatting through the real server. It has not been run against your real Supabase project, so do the Step 5 test first.
