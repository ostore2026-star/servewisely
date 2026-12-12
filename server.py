#!/usr/bin/env python3
"""ServeWisely WhatsApp server v2 — multi-business + admin panel.

One server serves many restaurants/cafés/hotels. Each business has its own
WhatsApp phone_number_id, menu, hours, manager number and AI personality.
Guest message -> routed by phone_number_id -> AI reply as that business ->
Service Rescue Radar alert to that business's manager when risk is high.
Admin panel at /admin manages everything from one dashboard.

Environment (Render -> Environment; never commit real values):
  WHATSAPP_TOKEN   Meta access token
  GROQ_API_KEY     Groq key for the AI model
  VERIFY_TOKEN     Webhook verify token entered in Meta (default servewisely-test)
  ADMIN_PASSWORD   Admin panel password (default servewisely-admin — CHANGE IT)
  PHONE_NUMBER_ID  Demo/first business phone number ID (seed)
  MANAGER_NUMBER   Demo/first business manager number (seed)
  PORT             Provided by Render

Run: python3 server.py   (Python stdlib only, no dependencies)
Webhook URL for Meta: https://<your-host>/webhook
Admin panel:          https://<your-host>/admin

Note: SQLite file servewisely.db lives beside this file. On Render free tier
the disk is ephemeral — data resets on redeploy/restart. Fine for demo/pilot;
move to a persistent disk or hosted Postgres for production customers.
"""
import json
import os
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

WHATSAPP_TOKEN = os.environ.get("WHATSAPP_TOKEN", "")
GROQ_API_KEY = os.environ.get("GROQ_API_KEY", "")
VERIFY_TOKEN = os.environ.get("VERIFY_TOKEN", "servewisely-test")
ADMIN_PASSWORD = os.environ.get("ADMIN_PASSWORD", "servewisely-admin")
SEED_PHONE_NUMBER_ID = os.environ.get("PHONE_NUMBER_ID", "")
SEED_MANAGER_NUMBER = os.environ.get("MANAGER_NUMBER", "971562324669")
PORT = int(os.environ.get("PORT", "8080"))
DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "servewisely.db")

USE_SURROGATE = os.environ.get("USE_SURROGATE") == "1"
if USE_SURROGATE:
    import sys
    sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
    from dynamic_credentials import add_surrogate_to_request

_db_lock = threading.Lock()


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with _db_lock, db() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS businesses (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                type TEXT DEFAULT 'restaurant',
                phone_number_id TEXT UNIQUE,
                manager_number TEXT DEFAULT '',
                menu TEXT DEFAULT '',
                hours TEXT DEFAULT '',
                location TEXT DEFAULT '',
                policies TEXT DEFAULT '',
                tone TEXT DEFAULT 'warm and friendly',
                ai_enabled INTEGER DEFAULT 1,
                created_at TEXT
            );
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                business_id INTEGER,
                guest_number TEXT,
                role TEXT,
                text TEXT,
                risk INTEGER,
                issue TEXT,
                created_at TEXT
            );
            CREATE TABLE IF NOT EXISTS paused_guests (
                business_id INTEGER,
                guest_number TEXT,
                paused_until REAL,
                PRIMARY KEY (business_id, guest_number)
            );
            """
        )
        count = conn.execute("SELECT COUNT(*) c FROM businesses").fetchone()["c"]
        if count == 0:
            conn.execute(
                """INSERT INTO businesses
                   (name,type,phone_number_id,manager_number,menu,hours,location,policies,tone,ai_enabled,created_at)
                   VALUES (?,?,?,?,?,?,?,?,?,1,?)""",
                (
                    "Demo Restaurant",
                    "restaurant",
                    SEED_PHONE_NUMBER_ID or "demo-phone-id",
                    SEED_MANAGER_NUMBER,
                    "Biryani AED 45, Butter Chicken AED 52, Grilled Platter AED 89, "
                    "Fresh Juice AED 18, Kunafa AED 28",
                    "11am-11pm daily",
                    "Al Barsha, Dubai",
                    "Delivery AED 10, free above AED 100. Table booking by WhatsApp.",
                    "warm and friendly",
                    now_iso(),
                ),
            )
            print("SEEDED demo business", flush=True)
    print("DB READY", DB_PATH, flush=True)


def get_business_by_phone(phone_number_id):
    with _db_lock, db() as conn:
        row = None
        if phone_number_id:
            row = conn.execute(
                "SELECT * FROM businesses WHERE phone_number_id=?", (str(phone_number_id),)
            ).fetchone()
        if row is None:
            row = conn.execute("SELECT * FROM businesses ORDER BY id LIMIT 1").fetchone()
        return dict(row) if row else None


def store_message(business_id, guest, role, text, risk=None, issue=None):
    with _db_lock, db() as conn:
        conn.execute(
            "INSERT INTO messages (business_id,guest_number,role,text,risk,issue,created_at) VALUES (?,?,?,?,?,?,?)",
            (business_id, guest, role, text, risk, issue, now_iso()),
        )


def history_for(business_id, guest, limit=12):
    with _db_lock, db() as conn:
        rows = conn.execute(
            """SELECT role,text FROM messages WHERE business_id=? AND guest_number=?
               AND role IN ('user','assistant') ORDER BY id DESC LIMIT ?""",
            (business_id, guest, limit),
        ).fetchall()
    return [{"role": r["role"], "content": r["text"]} for r in reversed(rows)]


def is_paused(business_id, guest):
    with _db_lock, db() as conn:
        row = conn.execute(
            "SELECT paused_until FROM paused_guests WHERE business_id=? AND guest_number=?",
            (business_id, guest),
        ).fetchone()
    return bool(row and row["paused_until"] > time.time())


def build_system_prompt(biz):
    return f"""You are ServeWisely AI, the WhatsApp assistant of {biz['name']}, a {biz['type']} in Dubai.
Reply like a real staff member: short, natural, in English, tone: {biz['tone']}.
Understand the whole message. Complaint: apologise first, ask which dish/item, offer to fix,
never ask about booking. Angry/abusive: calm apology, manager informed, never repeat
profanity. Booking: collect guests, day, time, name step by step.
Menu/services: {biz['menu']}
Hours: {biz['hours']}. Location: {biz['location']}.
Policies/offers: {biz['policies']}
Only use the information above; if you don't know, say staff will confirm shortly.
Keep replies under 60 words. One question at a time.
Respond ONLY with JSON:
{{"reply": "...", "risk": 0-100, "issue": "guest's exact issue or 'No issue'",
 "alert_manager": true/false}}
Risk: happy/booking 5-20, question 10-30, mild complaint 40-60,
strong complaint 65-85, angry/review threat 85-98."""


def ai_reply(biz, guest, text):
    msgs = [{"role": "system", "content": build_system_prompt(biz)}]
    msgs += history_for(biz["id"], guest)
    msgs.append({"role": "user", "content": text})
    body = {
        "model": "openai/gpt-oss-120b",
        "messages": msgs,
        "temperature": 0.7,
        "max_tokens": 350,
        "response_format": {"type": "json_object"},
    }
    req = urllib.request.Request(
        "https://api.groq.com/openai/v1/chat/completions",
        data=json.dumps(body).encode(),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {GROQ_API_KEY}",
            "User-Agent": "ServeWisely/2.0",
        },
        method="POST",
    )
    if USE_SURROGATE:
        add_surrogate_to_request(req, "custom.groq", allowed_hosts=["api.groq.com"])
    with urllib.request.urlopen(req, timeout=60) as resp:
        data = json.loads(resp.read())
    return json.loads(data["choices"][0]["message"]["content"])


def send_whatsapp(phone_number_id, to, text):
    body = {
        "messaging_product": "whatsapp",
        "to": to,
        "type": "text",
        "text": {"body": text},
    }
    req = urllib.request.Request(
        f"https://graph.facebook.com/v21.0/{phone_number_id}/messages",
        data=json.dumps(body).encode(),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {WHATSAPP_TOKEN}",
            "User-Agent": "ServeWisely/2.0",
        },
        method="POST",
    )
    if USE_SURROGATE:
        add_surrogate_to_request(req, "custom.whatsapp", allowed_hosts=["graph.facebook.com"])
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read() or b"{}")


def handle_guest_message(phone_number_id, guest, text):
    biz = get_business_by_phone(phone_number_id)
    if not biz:
        print("NO BUSINESS for phone_number_id", phone_number_id, flush=True)
        return
    print(f"MSG biz={biz['name']} (id={biz['id']}) guest=+{guest}: {text[:120]}", flush=True)
    store_message(biz["id"], guest, "user", text)
    if not biz["ai_enabled"]:
        print("AI DISABLED for", biz["name"], "- stored only", flush=True)
        return
    if is_paused(biz["id"], guest):
        print("AI PAUSED for guest", guest, "at", biz["name"], "- stored only", flush=True)
        return
    try:
        result = ai_reply(biz, guest, text)
        reply = result.get("reply", "Thank you for your message.")
        risk = int(result.get("risk", 0) or 0)
        issue = result.get("issue", "No issue")
        print("AI RESULT", biz["name"], result, flush=True)
        store_message(biz["id"], guest, "assistant", reply, risk, issue)
        send_whatsapp(biz["phone_number_id"], guest, reply)
        print("REPLY SENT", biz["name"], "to", guest, flush=True)
        if (result.get("alert_manager") or risk >= 60) and biz["manager_number"]:
            alert = (
                f"⚠️ ServeWisely Radar Alert — {biz['name']}\n"
                f"Bad-review risk: {risk}%\n"
                f"Guest issue: {issue}\n"
                f"Guest said: \"{text}\"\n"
                f"Guest number: +{guest}\n"
                f"AI already replied. Please follow up now."
            )
            send_whatsapp(biz["phone_number_id"], biz["manager_number"], alert)
            print("MANAGER ALERT SENT", biz["name"], "to", biz["manager_number"], flush=True)
    except urllib.error.HTTPError as exc:
        print("HTTP ERROR:", exc.code, exc.read().decode(errors="replace")[:800], flush=True)
    except Exception as exc:
        print("ERROR:", repr(exc), flush=True)


# ---------------------------------------------------------------- admin API

BIZ_FIELDS = ["name", "type", "phone_number_id", "manager_number", "menu",
              "hours", "location", "policies", "tone", "ai_enabled"]


def admin_stats():
    today = datetime.now(timezone.utc).date().isoformat()
    with _db_lock, db() as conn:
        businesses = conn.execute("SELECT COUNT(*) c FROM businesses").fetchone()["c"]
        msgs = conn.execute(
            "SELECT COUNT(*) c FROM messages WHERE role='user' AND created_at LIKE ?",
            (today + "%",)).fetchone()["c"]
        alerts = conn.execute(
            "SELECT COUNT(*) c FROM messages WHERE risk>=60 AND created_at LIKE ?",
            (today + "%",)).fetchone()["c"]
        avg = conn.execute(
            "SELECT AVG(risk) a FROM messages WHERE risk IS NOT NULL AND created_at LIKE ?",
            (today + "%",)).fetchone()["a"]
    return {"businesses": businesses, "messages_today": msgs,
            "alerts_today": alerts, "avg_risk": round(avg or 0)}


def admin_conversations():
    with _db_lock, db() as conn:
        rows = conn.execute(
            """SELECT m.business_id, b.name AS business_name, m.guest_number,
                      COUNT(*) AS msg_count, MAX(m.id) AS last_id,
                      MAX(m.risk) AS max_risk
               FROM messages m LEFT JOIN businesses b ON b.id=m.business_id
               GROUP BY m.business_id, m.guest_number
               ORDER BY last_id DESC LIMIT 100""").fetchall()
        out = []
        for r in rows:
            last = conn.execute("SELECT text,created_at FROM messages WHERE id=?",
                                (r["last_id"],)).fetchone()
            paused = conn.execute(
                "SELECT paused_until FROM paused_guests WHERE business_id=? AND guest_number=?",
                (r["business_id"], r["guest_number"])).fetchone()
            out.append({
                "business_id": r["business_id"], "business_name": r["business_name"],
                "guest_number": r["guest_number"], "msg_count": r["msg_count"],
                "max_risk": r["max_risk"], "last_text": last["text"] if last else "",
                "last_at": last["created_at"] if last else "",
                "paused": bool(paused and paused["paused_until"] > time.time()),
            })
    return out


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        print("HTTP", fmt % args, flush=True)

    # helpers -------------------------------------------------------------
    def send_bytes(self, code, data, ctype="text/plain; charset=utf-8"):
        if isinstance(data, str):
            data = data.encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def send_json(self, code, obj):
        self.send_bytes(code, json.dumps(obj), "application/json")

    def read_json(self):
        length = int(self.headers.get("Content-Length", 0) or 0)
        raw = self.rfile.read(length) if length else b"{}"
        try:
            return json.loads(raw or b"{}")
        except Exception:
            return {}

    def authed(self):
        return self.headers.get("X-Admin-Password", "") == ADMIN_PASSWORD

    # GET -----------------------------------------------------------------
    def do_HEAD(self):
        self.send_bytes(200, "ServeWisely OK")

    def do_GET(self):
        parsed = urlparse(self.path)
        path, q = parsed.path, parse_qs(parsed.query)
        if path == "/":
            return self.send_bytes(200, "ServeWisely server OK. Admin: /admin")
        if path == "/webhook":
            if (q.get("hub.mode", [""])[0] == "subscribe"
                    and q.get("hub.verify_token", [""])[0] == VERIFY_TOKEN):
                return self.send_bytes(200, q.get("hub.challenge", [""])[0])
            return self.send_bytes(403, "Forbidden")
        if path == "/admin":
            return self.send_bytes(200, ADMIN_HTML, "text/html; charset=utf-8")
        if path.startswith("/admin/api/"):
            if not self.authed():
                return self.send_json(401, {"error": "unauthorized"})
            return self.admin_get(path, q)
        return self.send_bytes(404, "Not found")

    def admin_get(self, path, q):
        if path == "/admin/api/stats":
            return self.send_json(200, admin_stats())
        if path == "/admin/api/businesses":
            with _db_lock, db() as conn:
                rows = conn.execute("SELECT * FROM businesses ORDER BY id").fetchall()
            return self.send_json(200, [dict(r) for r in rows])
        if path == "/admin/api/conversations":
            return self.send_json(200, admin_conversations())
        if path == "/admin/api/thread":
            bid, guest = q.get("business_id", [""])[0], q.get("guest", [""])[0]
            with _db_lock, db() as conn:
                rows = conn.execute(
                    """SELECT * FROM messages WHERE business_id=? AND guest_number=?
                       ORDER BY id""", (bid, guest)).fetchall()
            return self.send_json(200, [dict(r) for r in rows])
        if path == "/admin/api/alerts":
            with _db_lock, db() as conn:
                rows = conn.execute(
                    """SELECT m.*, b.name AS business_name FROM messages m
                       LEFT JOIN businesses b ON b.id=m.business_id
                       WHERE m.risk>=60 ORDER BY m.id DESC LIMIT 100""").fetchall()
            return self.send_json(200, [dict(r) for r in rows])
        return self.send_json(404, {"error": "not found"})

    # POST / PUT / DELETE --------------------------------------------------
    def do_POST(self):
        path = urlparse(self.path).path
        if path == "/webhook":
            payload = self.read_json()
            print("WEBHOOK RECEIVED", json.dumps(payload)[:500], flush=True)
            self.send_bytes(200, "EVENT_RECEIVED")
            try:
                for entry in payload.get("entry", []):
                    for change in entry.get("changes", []):
                        value = change.get("value", {})
                        phone_id = value.get("metadata", {}).get("phone_number_id", "")
                        for msg in value.get("messages", []):
                            guest = msg.get("from", "")
                            text = (msg.get("text") or {}).get("body", "")
                            if guest and text:
                                handle_guest_message(phone_id, guest, text)
            except Exception as exc:
                print("WEBHOOK ERROR:", repr(exc), flush=True)
            return
        if path.startswith("/admin/api/"):
            if not self.authed():
                return self.send_json(401, {"error": "unauthorized"})
            return self.admin_post(path, self.read_json())
        return self.send_bytes(404, "Not found")

    def admin_post(self, path, data):
        try:
            if path == "/admin/api/businesses":
                vals = [data.get(f, "") for f in BIZ_FIELDS]
                vals[BIZ_FIELDS.index("ai_enabled")] = 1 if data.get("ai_enabled", True) else 0
                with _db_lock, db() as conn:
                    cur = conn.execute(
                        f"INSERT INTO businesses ({','.join(BIZ_FIELDS)},created_at) "
                        f"VALUES ({','.join('?' * len(BIZ_FIELDS))},?)",
                        (*vals, now_iso()))
                    bid = cur.lastrowid
                return self.send_json(200, {"ok": True, "id": bid})
            if path == "/admin/api/businesses/update":
                bid = data.get("id")
                sets = ",".join(f"{f}=?" for f in BIZ_FIELDS)
                vals = [data.get(f, "") for f in BIZ_FIELDS]
                vals[BIZ_FIELDS.index("ai_enabled")] = 1 if data.get("ai_enabled", True) else 0
                with _db_lock, db() as conn:
                    conn.execute(f"UPDATE businesses SET {sets} WHERE id=?", (*vals, bid))
                return self.send_json(200, {"ok": True})
            if path == "/admin/api/businesses/delete":
                with _db_lock, db() as conn:
                    conn.execute("DELETE FROM businesses WHERE id=?", (data.get("id"),))
                return self.send_json(200, {"ok": True})
            if path == "/admin/api/reply":
                bid, guest, text = data.get("business_id"), data.get("guest", ""), data.get("text", "")
                with _db_lock, db() as conn:
                    biz = conn.execute("SELECT * FROM businesses WHERE id=?", (bid,)).fetchone()
                if not biz:
                    return self.send_json(404, {"error": "business not found"})
                biz = dict(biz)
                send_whatsapp(biz["phone_number_id"], guest, text)
                store_message(bid, guest, "manual", text)
                print("MANUAL REPLY", biz["name"], "to", guest, flush=True)
                return self.send_json(200, {"ok": True})
            if path == "/admin/api/pause":
                bid, guest = data.get("business_id"), data.get("guest", "")
                hours = float(data.get("hours", 24))
                with _db_lock, db() as conn:
                    conn.execute(
                        "INSERT OR REPLACE INTO paused_guests VALUES (?,?,?)",
                        (bid, guest, time.time() + hours * 3600))
                return self.send_json(200, {"ok": True, "paused": True})
            if path == "/admin/api/resume":
                with _db_lock, db() as conn:
                    conn.execute(
                        "DELETE FROM paused_guests WHERE business_id=? AND guest_number=?",
                        (data.get("business_id"), data.get("guest", "")))
                return self.send_json(200, {"ok": True, "paused": False})
        except urllib.error.HTTPError as exc:
            body = exc.read().decode(errors="replace")[:500]
            print("ADMIN HTTP ERROR:", exc.code, body, flush=True)
            return self.send_json(502, {"error": f"WhatsApp API {exc.code}", "detail": body})
        except Exception as exc:
            print("ADMIN ERROR:", repr(exc), flush=True)
            return self.send_json(500, {"error": str(exc)})
        return self.send_json(404, {"error": "not found"})


ADMIN_HTML = r"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>ServeWisely Admin</title>
<style>
*{box-sizing:border-box}body{margin:0;font-family:-apple-system,Segoe UI,Roboto,Arial,sans-serif;background:#0f172a;color:#e2e8f0}
header{background:#111827;padding:16px 20px;display:flex;justify-content:space-between;align-items:center;border-bottom:1px solid #1f2937}
h1{font-size:20px;margin:0}h1 span{color:#22c55e}
main{max-width:1100px;margin:0 auto;padding:20px}
.card{background:#1e293b;border:1px solid #334155;border-radius:12px;padding:16px;margin-bottom:16px}
.stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px}
.stat{background:#1e293b;border:1px solid #334155;border-radius:12px;padding:16px;text-align:center}
.stat b{font-size:28px;display:block;color:#22c55e}.stat small{color:#94a3b8}
.tabs{display:flex;gap:8px;margin:16px 0;flex-wrap:wrap}
button{background:#22c55e;color:#052e16;border:0;border-radius:8px;padding:9px 14px;font-weight:600;cursor:pointer}
button.ghost{background:#334155;color:#e2e8f0}button.danger{background:#ef4444;color:#fff}
button.active{background:#16a34a;color:#fff}
input,select,textarea{width:100%;padding:9px;border-radius:8px;border:1px solid #475569;background:#0f172a;color:#e2e8f0;margin:4px 0 10px}
label{font-size:13px;color:#94a3b8}.grid{display:grid;grid-template-columns:1fr 1fr;gap:12px}
@media(max-width:700px){.grid{grid-template-columns:1fr}}
table{width:100%;border-collapse:collapse}td,th{padding:8px;border-bottom:1px solid #334155;text-align:left;font-size:14px}
.badge{background:#14532d;color:#86efac;border-radius:99px;padding:2px 9px;font-size:12px}
.badge.off{background:#450a0a;color:#fca5a5}.badge.risk{background:#7f1d1d;color:#fecaca}
.msg{max-width:75%;padding:9px 12px;border-radius:12px;margin:6px 0;white-space:pre-wrap}
.msg.user{background:#334155}.msg.assistant{background:#14532d;margin-left:auto}
.msg.manual{background:#1d4ed8;margin-left:auto}.msg small{display:block;color:#cbd5e1;font-size:11px;margin-top:4px}
.warn{background:#713f12;color:#fde68a;padding:10px 14px;border-radius:8px;margin-bottom:14px}
.row{display:flex;gap:8px;flex-wrap:wrap;align-items:center}.hidden{display:none}
#login{max-width:380px;margin:60px auto}
a{color:#4ade80}
</style></head><body>
<header><h1>Serve<span>Wisely</span> Admin</h1><button class="ghost" onclick="logout()">Logout</button></header>
<main>
<div id="login" class="card">
  <h2>Login</h2>
  <div class="warn">Default password is <b>servewisely-admin</b>. Change it by setting ADMIN_PASSWORD in Render Environment.</div>
  <label>Admin password</label><input id="pw" type="password">
  <button onclick="login()">Login</button><p id="loginErr" style="color:#f87171"></p>
</div>
<div id="app" class="hidden">
  <div class="stats" id="stats"></div>
  <div class="tabs">
    <button id="tab-businesses" onclick="show('businesses')">Businesses</button>
    <button id="tab-conversations" onclick="show('conversations')">Conversations</button>
    <button id="tab-alerts" onclick="show('alerts')">Radar Alerts</button>
    <button class="ghost" onclick="loadAll()">Refresh</button>
  </div>

  <section id="view-businesses">
    <div class="card"><h3 id="formTitle">Add business</h3>
      <input type="hidden" id="f_id">
      <div class="grid">
        <div><label>Business name</label><input id="f_name"></div>
        <div><label>Type</label><select id="f_type"><option>restaurant</option><option>cafe</option><option>hotel</option></select></div>
        <div><label>WhatsApp Phone Number ID</label><input id="f_phone_number_id"></div>
        <div><label>Manager WhatsApp number (digits, e.g. 9715...)</label><input id="f_manager_number"></div>
        <div><label>Hours</label><input id="f_hours" placeholder="11am-11pm daily"></div>
        <div><label>Location</label><input id="f_location"></div>
        <div><label>Tone</label><input id="f_tone" placeholder="warm and friendly"></div>
        <div><label>AI enabled</label><select id="f_ai_enabled"><option value="1">On</option><option value="0">Off</option></select></div>
      </div>
      <label>Menu / services with prices</label><textarea id="f_menu" rows="3"></textarea>
      <label>Policies / offers</label><textarea id="f_policies" rows="2"></textarea>
      <div class="row"><button onclick="saveBusiness()">Save business</button>
      <button class="ghost" onclick="clearForm()">Clear</button></div>
    </div>
    <div class="card"><h3>Businesses</h3><div id="bizList"></div></div>
  </section>

  <section id="view-conversations" class="hidden">
    <div class="card"><h3>Guest conversations</h3><div id="convList"></div></div>
    <div class="card hidden" id="threadCard">
      <h3 id="threadTitle"></h3><div id="thread"></div>
      <label>Manual reply (sends from business number)</label>
      <textarea id="manualText" rows="2"></textarea>
      <div class="row">
        <button onclick="manualReply()">Send manual reply</button>
        <button class="ghost" id="pauseBtn" onclick="togglePause()">Pause AI 24h</button>
      </div><p id="threadMsg"></p>
    </div>
  </section>

  <section id="view-alerts" class="hidden">
    <div class="card"><h3>Service Rescue Radar alerts (risk 60+)</h3><div id="alertList"></div></div>
  </section>
</div>
</main>
<script>
let PW=localStorage.getItem('sw_pw')||'', businesses=[], current=null;
const $=id=>document.getElementById(id);
const esc=s=>String(s??'').replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
async function api(path,opts={}){
  const r=await fetch(path,{...opts,headers:{'Content-Type':'application/json','X-Admin-Password':PW}});
  if(r.status===401) throw new Error('unauthorized');
  return r.json();
}
async function login(){
  PW=$('pw').value;
  try{await api('/admin/api/stats');localStorage.setItem('sw_pw',PW);enter();}
  catch(e){$('loginErr').textContent='Wrong password.';}
}
function logout(){localStorage.removeItem('sw_pw');location.reload();}
function enter(){$('login').classList.add('hidden');$('app').classList.remove('hidden');loadAll();}
function show(v){
  ['businesses','conversations','alerts'].forEach(x=>{
    $('view-'+x).classList.toggle('hidden',x!==v);
    $('tab-'+x).classList.toggle('active',x===v);});
}
async function loadAll(){
  const s=await api('/admin/api/stats');
  $('stats').innerHTML=[['Businesses',s.businesses],['Messages today',s.messages_today],
    ['Radar alerts today',s.alerts_today],['Avg risk today',s.avg_risk+'%']]
    .map(x=>`<div class="stat"><b>${x[1]}</b><small>${x[0]}</small></div>`).join('');
  businesses=await api('/admin/api/businesses');
  $('bizList').innerHTML='<table><tr><th>Name</th><th>Type</th><th>Phone ID</th><th>Manager</th><th>AI</th><th></th></tr>'+
    businesses.map(b=>`<tr><td>${esc(b.name)}</td><td>${esc(b.type)}</td><td>${esc(b.phone_number_id)}</td>
    <td>+${esc(b.manager_number)}</td><td><span class="badge ${b.ai_enabled?'':'off'}">${b.ai_enabled?'On':'Off'}</span></td>
    <td><button class="ghost" onclick="editBiz(${b.id})">Edit</button>
    <button class="danger" onclick="delBiz(${b.id})">Delete</button></td></tr>`).join('')+'</table>';
  const convs=await api('/admin/api/conversations');
  $('convList').innerHTML=convs.length?'<table><tr><th>Business</th><th>Guest</th><th>Last message</th><th>Msgs</th><th>Max risk</th><th>AI</th><th></th></tr>'+
    convs.map(c=>`<tr><td>${esc(c.business_name)}</td><td>+${esc(c.guest_number)}</td>
    <td>${esc(c.last_text).slice(0,60)}</td><td>${c.msg_count}</td>
    <td>${c.max_risk>=60?`<span class="badge risk">${c.max_risk}%</span>`:(c.max_risk??'-')}</td>
    <td>${c.paused?'<span class="badge off">Paused</span>':'<span class="badge">On</span>'}</td>
    <td><button class="ghost" onclick="openThread(${c.business_id},'${c.guest_number}',${c.paused})">Open</button></td></tr>`).join('')+'</table>'
    :'<p>No conversations yet.</p>';
  const alerts=await api('/admin/api/alerts');
  $('alertList').innerHTML=alerts.length?'<table><tr><th>When</th><th>Business</th><th>Guest</th><th>Risk</th><th>Issue</th><th>AI reply</th></tr>'+
    alerts.map(a=>`<tr><td>${esc(a.created_at).slice(0,16).replace('T',' ')}</td><td>${esc(a.business_name)}</td>
    <td>+${esc(a.guest_number)}</td><td><span class="badge risk">${a.risk}%</span></td>
    <td>${esc(a.issue)}</td><td>${esc(a.text).slice(0,80)}</td></tr>`).join('')+'</table>'
    :'<p>No alerts yet. Good service!</p>';
}
function formData(){
  const d={};['name','type','phone_number_id','manager_number','menu','hours','location','policies','tone']
    .forEach(f=>d[f]=$('f_'+f).value);
  d.ai_enabled=$('f_ai_enabled').value==='1'; return d;
}
async function saveBusiness(){
  const id=$('f_id').value, d=formData();
  if(id){d.id=+id; await api('/admin/api/businesses/update',{method:'POST',body:JSON.stringify(d)});}
  else await api('/admin/api/businesses',{method:'POST',body:JSON.stringify(d)});
  clearForm(); loadAll();
}
function editBiz(id){
  const b=businesses.find(x=>x.id===id); if(!b)return;
  $('f_id').value=b.id;$('formTitle').textContent='Edit: '+b.name;
  ['name','type','phone_number_id','manager_number','menu','hours','location','policies','tone']
    .forEach(f=>$('f_'+f).value=b[f]??'');
  $('f_ai_enabled').value=b.ai_enabled?'1':'0'; window.scrollTo(0,0);
}
async function delBiz(id){
  if(!confirm('Delete this business?'))return;
  await api('/admin/api/businesses/delete',{method:'POST',body:JSON.stringify({id})}); loadAll();
}
function clearForm(){$('f_id').value='';$('formTitle').textContent='Add business';
  document.querySelectorAll('#view-businesses input,#view-businesses textarea').forEach(i=>i.value='');}
async function openThread(bid,guest,paused){
  current={bid,guest,paused};
  $('threadCard').classList.remove('hidden');
  $('threadTitle').textContent='Guest +'+guest;
  $('pauseBtn').textContent=paused?'Resume AI':'Pause AI 24h';
  const rows=await api(`/admin/api/thread?business_id=${bid}&guest=${guest}`);
  $('thread').innerHTML=rows.map(m=>`<div class="msg ${m.role}">${esc(m.text)}
    <small>${m.role}${m.risk!=null?' · risk '+m.risk+'%':''} · ${esc(m.created_at).slice(0,16).replace('T',' ')}</small></div>`).join('');
}
async function manualReply(){
  const text=$('manualText').value.trim(); if(!text||!current)return;
  const r=await api('/admin/api/reply',{method:'POST',
    body:JSON.stringify({business_id:current.bid,guest:current.guest,text})});
  $('threadMsg').textContent=r.ok?'Sent.':('Error: '+(r.error||'failed'));
  if(r.ok){$('manualText').value='';openThread(current.bid,current.guest,current.paused);}
}
async function togglePause(){
  if(!current)return;
  const path=current.paused?'/admin/api/resume':'/admin/api/pause';
  await api(path,{method:'POST',body:JSON.stringify({business_id:current.bid,guest:current.guest,hours:24})});
  loadAll(); openThread(current.bid,current.guest,!current.paused);
}
if(PW){api('/admin/api/stats').then(enter).catch(()=>{});}
show('businesses');
</script></body></html>"""


if __name__ == "__main__":
    init_db()
    print(f"ServeWisely v2 on port {PORT} — webhook /webhook, admin /admin", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
