#!/usr/bin/env python3
"""ServeWisely WhatsApp server v7 — real-time portal, notifications, — super admin + business owner portals.

One server serves many restaurants/cafés/hotels. Each business has its own
WhatsApp phone_number_id, menu, hours, manager number and AI personality.
Guest message -> routed by phone_number_id -> AI reply as that business ->
Service Rescue Radar alert to that business's manager when risk is high.
Super admin at /admin manages all businesses and generates owner logins.
Each business owner logs in at /portal and sees only their own business.

Environment (Render -> Environment; never commit real values):
  WHATSAPP_TOKEN   Meta access token
  GROQ_API_KEY     Groq key for the AI model
  VERIFY_TOKEN     Webhook verify token entered in Meta (default servewisely-test)
  ADMIN_PASSWORD   Admin panel password (default servewisely-admin — CHANGE IT)
  SESSION_SECRET   Optional secret for signed login sessions (survive redeploy)
  PHONE_NUMBER_ID  Demo/first business phone number ID (seed)
  MANAGER_NUMBER   Demo/first business manager number (seed)
  PORT             Provided by Render

Run: python3 server.py   (Python stdlib only, no dependencies)
Webhook URL for Meta: https://<your-host>/webhook
Super admin:          https://<your-host>/admin
Business portal:      https://<your-host>/portal

Note: SQLite file servewisely.db lives beside this file. On Render free tier
the disk is ephemeral — data resets on redeploy/restart. Fine for demo/pilot;
move to a persistent disk or hosted Postgres for production customers.
"""
import base64
import hashlib
import hmac
import json
import os
import queue
import re
import secrets
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

WHATSAPP_TOKEN = os.environ.get("WHATSAPP_TOKEN", "")
GROQ_API_KEY = os.environ.get("GROQ_API_KEY", "")
VERIFY_TOKEN = os.environ.get("VERIFY_TOKEN", "servewisely-test")
ADMIN_PASSWORD = os.environ.get("ADMIN_PASSWORD", "servewisely-admin")
SESSION_SECRET = os.environ.get("SESSION_SECRET", "") or ("servewisely-session:" + ADMIN_PASSWORD)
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

# ------------------------------------------------------------ real-time SSE
_subscribers = []  # [{q, role, business_id}]
_sub_lock = threading.Lock()
_event_seq = [0]

def publish(event_type, business_id, data=None):
    """Push a real-time event to matching dashboard subscribers. Never blocks."""
    with _sub_lock:
        _event_seq[0] += 1
        evt = {"id": _event_seq[0], "type": event_type, "business_id": business_id,
               "ts": now_iso(), "data": data or {}}
        dead = []
        for sub in _subscribers:
            if sub["role"] == "admin" or sub["business_id"] == business_id:
                try:
                    sub["q"].put_nowait(evt)
                except queue.Full:
                    dead.append(sub)
        for sub in dead:
            _subscribers.remove(sub)
    return evt

def subscriber_count():
    with _sub_lock:
        return len(_subscribers)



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
            CREATE TABLE IF NOT EXISTS business_users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                business_id INTEGER NOT NULL,
                username TEXT UNIQUE NOT NULL,
                password_hash TEXT NOT NULL,
                is_active INTEGER DEFAULT 1,
                last_login TEXT,
                created_at TEXT
            );
            CREATE TABLE IF NOT EXISTS sessions (
                token TEXT PRIMARY KEY,
                role TEXT NOT NULL,
                business_id INTEGER,
                username TEXT,
                expires_at REAL
            );
            CREATE TABLE IF NOT EXISTS guest_reads (
                business_id INTEGER, guest_number TEXT, reader TEXT, last_read_at TEXT,
                PRIMARY KEY (business_id, guest_number, reader)
            );
            CREATE TABLE IF NOT EXISTS guest_notes (
                business_id INTEGER, guest_number TEXT, name TEXT DEFAULT '',
                tags TEXT DEFAULT '', notes TEXT DEFAULT '', vip INTEGER DEFAULT 0,
                updated_at TEXT, PRIMARY KEY (business_id, guest_number)
            );
            CREATE TABLE IF NOT EXISTS paused_guests (
                business_id INTEGER,
                guest_number TEXT,
                paused_until REAL,
                PRIMARY KEY (business_id, guest_number)
            );
            """
        )
        # safe migrations
        cols=[r[1] for r in conn.execute("PRAGMA table_info(messages)").fetchall()]
        if "resolved" not in cols:
            conn.execute("ALTER TABLE messages ADD COLUMN resolved INTEGER DEFAULT 0")
        bcols=[r[1] for r in conn.execute("PRAGMA table_info(businesses)").fetchall()]
        if "quick_replies" not in bcols:
            conn.execute("ALTER TABLE businesses ADD COLUMN quick_replies TEXT DEFAULT ''")
        if "resolved_at" not in cols:
            conn.execute("ALTER TABLE messages ADD COLUMN resolved_at TEXT")
        if "manual_mode" not in cols:
            conn.execute("ALTER TABLE messages ADD COLUMN manual_mode INTEGER DEFAULT 0")
        for _col,_ddl in [("status","TEXT DEFAULT 'received'"),("wa_message_id","TEXT"),
                          ("error_code","TEXT"),("error_message","TEXT")]:
            if _col not in cols:
                conn.execute(f"ALTER TABLE messages ADD COLUMN {_col} {_ddl}")
        conn.execute("UPDATE messages SET status='received' WHERE status IS NULL AND role='user'")
        conn.execute("UPDATE messages SET status='sent' WHERE status IS NULL AND role!='user'")
        ucols=[r[1] for r in conn.execute("PRAGMA table_info(business_users)").fetchall()]
        if "token_version" not in ucols:
            conn.execute("ALTER TABLE business_users ADD COLUMN token_version INTEGER DEFAULT 1")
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


def store_message(business_id, guest, role, text, risk=None, issue=None, manual_mode=0, status=None):
    with _db_lock, db() as conn:
        cur = conn.execute(
            "INSERT INTO messages (business_id,guest_number,role,text,risk,issue,created_at,manual_mode,status) VALUES (?,?,?,?,?,?,?,?,?)",
            (business_id, guest, role, text, risk, issue, now_iso(), 1 if manual_mode else 0,
             status or ("received" if role == "user" else "sending")),
        )
        return cur.lastrowid


def update_message_risk(message_id, risk, issue):
    with _db_lock, db() as conn:
        conn.execute("UPDATE messages SET risk=?, issue=? WHERE id=?",
                     (risk, issue, message_id))


# Keyword fallback so Radar works even if the AI analysis call fails.
_RISK_RULES = [
    (95, "Guest threatening a bad review / very angry",
     ["bad review", "1 star", "one star", "negative review", "review dunga", "review doonga",
      "complaint karunga", "consumer court", "police", "lawyer", "fraud", "scam", "cheat",
      "dhoka", "loot", "chor", "worst", "terrible", "horrible", "disgusting", "pathetic",
      "shame", "never come again", "never again", "kabhi nahi aaunga", "bakwas", "ghatiya"]),
    (85, "Guest very angry / abusive tone",
     ["angry", "furious", "gussa", "ghussa", "naraz", "pareshan", "tang aa", "fed up",
      "unacceptable", "ridiculous", "stupid", "idiot", "useless", "bewakoof", "pagal",
      "kharab", "bura", "very bad", "bohat bura", "bahut bura", "zaleel"]),
    (78, "Guest asking for refund / money issue",
     ["refund", "money back", "paisa wapas", "paise wapas", "chargeback", "overcharged",
      "wrong bill", "bill galat", "zyada paisa", "extra charge"]),
    (72, "Food quality complaint",
     ["cold food", "thanda", "thandi", "stale", "basi", "raw", "kacha", "undercooked",
      "overcooked", "burnt", "jala hua", "taste bad", "taste nahi", "mazaa nahi", "maza nahi",
      "not tasty", "bad taste", "hair in", "baal", "insect", "keeda", "food poisoning",
      "pet kharab", "vomit", "ulti", "sick", "bimar"]),
    (70, "Wrong / missing order",
     ["wrong order", "galat order", "missing item", "item missing", "nahi aya", "nahi aaya",
      "didn't receive", "did not receive", "not received", "order nahi", "bhool gaye"]),
    (68, "Slow service / long wait",
     ["waiting", "waited", "intezaar", "intizar", "late delivery", "delivery late", "bohat dair",
      "bahut der", "dair ho", "der ho", "slow service", "service slow", "1 hour", "one hour",
      "2 hours", "ghanta", "abhi tak nahi"]),
    (68, "Staff behaviour complaint",
     ["rude", "badtameez", "bad behaviour", "bad behavior", "staff rude", "waiter rude",
      "ignore", "ignored", "sun nahi", "jawab nahi", "no response", "reply nahi"]),
    (65, "Cleanliness complaint",
     ["dirty", "ganda", "gandi", "unclean", "smell", "badboo", "cockroach", "makhi", "flies"]),
    (62, "Price complaint",
     ["too expensive", "very expensive", "bohat mehenga", "bahut mehenga", "mehenga hai",
      "overpriced", "price high", "loot macha"]),
    (58, "Guest disappointed / unhappy",
     ["disappointed", "disappointing", "unhappy", "not happy", "khush nahi", "acha nahi",
      "accha nahi", "not good", "poor service", "poor quality", "complaint", "shikayat",
      "problem", "masla", "issue hai", "galti"]),
]

def keyword_risk(text):
    """Fallback Radar scoring. Returns (risk, issue, alert_manager)."""
    t = " " + (text or "").lower() + " "
    best_risk, best_issue = 12, "No issue"
    for risk, issue, words in _RISK_RULES:
        if any(w in t for w in words) and risk > best_risk:
            best_risk, best_issue = risk, issue
    # Arabic-script complaint words
    if any(w in text for w in ["سيء", "تأخير", "بارد", "شكوى", "غاضب", "وسخ", "خطأ", "استرداد"]):
        if best_risk < 70:
            best_risk, best_issue = 70, "Guest complaint (Arabic)"
    return best_risk, best_issue, best_risk >= 60


def guest_profile(business_id, guest):
    with _db_lock, db() as conn:
        note = conn.execute("SELECT * FROM guest_notes WHERE business_id=? AND guest_number=?",
                            (business_id, guest)).fetchone()
        agg = conn.execute(
            """SELECT COUNT(*) total, MIN(created_at) first_seen, MAX(created_at) last_seen,
               AVG(risk) avg_risk, MAX(risk) max_risk FROM messages
               WHERE business_id=? AND guest_number=?""", (business_id, guest)).fetchone()
        last_issue = conn.execute(
            """SELECT issue FROM messages WHERE business_id=? AND guest_number=?
               AND issue IS NOT NULL AND issue!='No issue' ORDER BY id DESC LIMIT 1""",
            (business_id, guest)).fetchone()
    d = dict(note) if note else {"business_id": business_id, "guest_number": guest,
                                  "name": "", "tags": "", "notes": "", "vip": 0}
    d.update({"total_messages": agg["total"], "first_seen": agg["first_seen"],
              "last_seen": agg["last_seen"],
              "avg_risk": round(agg["avg_risk"] or 0), "max_risk": agg["max_risk"],
              "last_issue": last_issue["issue"] if last_issue else None})
    return d


def unread_counts(business_id=None, reader="portal"):
    cond = "m.role='user'"
    params = [reader]
    if business_id:
        cond += " AND m.business_id=?"
        params.append(business_id)
    with _db_lock, db() as conn:
        rows = conn.execute(
            f"""SELECT m.business_id, m.guest_number, COUNT(*) unread FROM messages m
                LEFT JOIN guest_reads r ON r.business_id=m.business_id
                  AND r.guest_number=m.guest_number AND r.reader=?
                WHERE {cond} AND (r.last_read_at IS NULL OR m.created_at>r.last_read_at)
                GROUP BY m.business_id, m.guest_number""", params).fetchall()
    per = {(r["business_id"], r["guest_number"]): r["unread"] for r in rows}
    return per, sum(per.values())


def mark_read(business_id, guest, reader):
    with _db_lock, db() as conn:
        conn.execute("INSERT OR REPLACE INTO guest_reads VALUES (?,?,?,?)",
                     (business_id, guest, reader, now_iso()))


def search_messages(q, business_id=None, limit=50):
    like = f"%{q}%"
    cond = "(m.text LIKE ? OR m.guest_number LIKE ? OR COALESCE(m.issue,'') LIKE ?)"
    params = [like, like, like]
    if business_id:
        cond += " AND m.business_id=?"
        params.append(business_id)
    with _db_lock, db() as conn:
        rows = conn.execute(
            f"""SELECT m.*, b.name AS business_name FROM messages m
                LEFT JOIN businesses b ON b.id=m.business_id
                WHERE {cond} ORDER BY m.id DESC LIMIT ?""",
            (*params, limit)).fetchall()
    return [dict(r) for r in rows]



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
            "User-Agent": "ServeWisely/4.0",
        },
        method="POST",
    )
    if USE_SURROGATE:
        add_surrogate_to_request(req, "custom.groq", allowed_hosts=["api.groq.com"])
    with urllib.request.urlopen(req, timeout=20) as resp:
        data = json.loads(resp.read())
    return json.loads(data["choices"][0]["message"]["content"])


class WhatsAppError(Exception):
    def __init__(self, message, code=None, http_status=None, detail=""):
        super().__init__(message)
        self.code = str(code) if code is not None else None
        self.http_status = http_status
        self.detail = detail
    @property
    def is_auth(self):
        return self.http_status in (401, 403) or self.code in ("190", "102", "463", "467")


def _digits(number):
    return re.sub(r"\D", "", str(number or ""))


def _graph_request(method, path, body=None, timeout=15):
    req = urllib.request.Request(
        f"https://graph.facebook.com/v21.0/{path}",
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json",
                 "Authorization": f"Bearer {WHATSAPP_TOKEN}",
                 "User-Agent": "ServeWisely/7.0"},
        method=method)
    if USE_SURROGATE:
        add_surrogate_to_request(req, "custom.whatsapp", allowed_hosts=["graph.facebook.com"])
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode(errors="replace")
        print(f"WHATSAPP GRAPH ERROR http={exc.code} path={path} body={raw[:1000]}", flush=True)
        code, message = None, f"WhatsApp API error (HTTP {exc.code})"
        try:
            err = json.loads(raw).get("error", {})
            code = err.get("code")
            message = err.get("message") or message
            sub = (err.get("error_data") or {}).get("details")
            if sub:
                message = f"{message}: {sub}"
        except Exception:
            if raw:
                message = raw[:300]
        raise WhatsAppError(message, code=code, http_status=exc.code, detail=raw[:1000])
    except Exception as exc:
        print("WHATSAPP NETWORK ERROR:", repr(exc), flush=True)
        raise WhatsAppError(f"Could not reach WhatsApp: {exc}")


def send_whatsapp(phone_number_id, to, text):
    """Meta Cloud API v21.0 text message. Recipient must be digits only.
    Returns Graph response; raises WhatsAppError with parsed code/message."""
    to = _digits(to)
    if not phone_number_id:
        raise WhatsAppError("No WhatsApp phone_number_id configured for this business")
    if not to:
        raise WhatsAppError("Recipient number is empty")
    if not WHATSAPP_TOKEN and not USE_SURROGATE:
        raise WhatsAppError("WHATSAPP_TOKEN is not set in Render Environment", code="190", http_status=401)
    body = {"messaging_product": "whatsapp", "recipient_type": "individual",
            "to": to, "type": "text", "text": {"preview_url": False, "body": text}}
    return _graph_request("POST", f"{phone_number_id}/messages", body)


# ---------------------------------------------------------- token health
_token_health = {"status": "unknown", "checked_at": 0, "error_code": None,
                 "error_message": "", "phone_number_id": ""}
_token_health_lock = threading.Lock()

TOKEN_FIX_STEPS = ("Generate a fresh token in Meta (WhatsApp > Step 1. Try it out > "
                   "Generate token), update WHATSAPP_TOKEN in Render Environment, "
                   "then redeploy. Temporary Meta tokens expire after 24 hours.")

def _record_token_result(ok, phone_number_id="", error=None):
    with _token_health_lock:
        _token_health.update({
            "status": "ok" if ok else "invalid",
            "checked_at": time.time(), "phone_number_id": str(phone_number_id or ""),
            "error_code": getattr(error, "code", None),
            "error_message": str(error) if error else ""})
        return dict(_token_health)

def token_health(phone_number_id=None, force=False):
    """Cached lightweight Graph check; never spams Meta."""
    with _token_health_lock:
        cached = dict(_token_health)
    if not force and cached["checked_at"] and time.time() - cached["checked_at"] < 300:
        cached["fix_steps"] = TOKEN_FIX_STEPS if cached["status"] == "invalid" else ""
        return cached
    pid = phone_number_id or SEED_PHONE_NUMBER_ID
    if not pid:
        with _db_lock, db() as conn:
            row = conn.execute("SELECT phone_number_id FROM businesses ORDER BY id LIMIT 1").fetchone()
            pid = row["phone_number_id"] if row else ""
    if not WHATSAPP_TOKEN and not USE_SURROGATE:
        result = _record_token_result(False, pid, WhatsAppError(
            "WHATSAPP_TOKEN is not set in Render Environment", code="190", http_status=401))
    elif not pid or str(pid).startswith("demo"):
        result = {"status": "unknown", "checked_at": time.time(), "error_code": None,
                  "error_message": "No real phone_number_id configured yet", "phone_number_id": str(pid or "")}
    else:
        try:
            _graph_request("GET", f"{pid}?fields=display_phone_number,verified_name", timeout=10)
            result = _record_token_result(True, pid)
        except WhatsAppError as exc:
            result = _record_token_result(False, pid, exc)
    result["fix_steps"] = TOKEN_FIX_STEPS if result["status"] == "invalid" else ""
    return result


def update_delivery(message_id, status, wa_message_id=None, error=None):
    with _db_lock, db() as conn:
        conn.execute(
            "UPDATE messages SET status=?, wa_message_id=COALESCE(?,wa_message_id), "
            "error_code=?, error_message=? WHERE id=?",
            (status, wa_message_id, getattr(error, "code", None),
             str(error)[:500] if error else None, message_id))


def deliver_outgoing(biz, guest, message_id, text, kind="reply"):
    """Attempt WhatsApp delivery for an already-stored outgoing message.
    Updates status/wamid/error, publishes delivery_update, returns result dict.
    Never raises: failure is data the dashboard must show, not a silent log."""
    update_delivery(message_id, "sending")
    publish("delivery_update", biz["id"], {"guest": guest, "message_id": message_id,
            "status": "sending", "kind": kind, "business_name": biz["name"]})
    try:
        resp = send_whatsapp(biz["phone_number_id"], guest, text)
        wamid = ((resp.get("messages") or [{}])[0]).get("id")
        update_delivery(message_id, "sent", wa_message_id=wamid)
        _record_token_result(True, biz["phone_number_id"])
        print(f"WHATSAPP SENT kind={kind} biz={biz['name']} to={_digits(guest)} wamid={wamid}", flush=True)
        publish("delivery_update", biz["id"], {"guest": guest, "message_id": message_id,
                "status": "sent", "wa_message_id": wamid, "kind": kind,
                "business_name": biz["name"]})
        return {"ok": True, "status": "sent", "wa_message_id": wamid, "message_id": message_id}
    except WhatsAppError as exc:
        update_delivery(message_id, "failed", error=exc)
        if exc.is_auth:
            _record_token_result(False, biz["phone_number_id"], exc)
            publish("token_health", biz["id"], {"status": "invalid",
                    "error_code": exc.code, "error_message": str(exc),
                    "fix_steps": TOKEN_FIX_STEPS, "business_name": biz["name"]})
        print(f"WHATSAPP SEND FAILED kind={kind} biz={biz['name']} to={_digits(guest)} "
              f"code={exc.code} http={exc.http_status} error={exc}", flush=True)
        publish("delivery_update", biz["id"], {"guest": guest, "message_id": message_id,
                "status": "failed", "error_code": exc.code, "error_message": str(exc),
                "kind": kind, "business_name": biz["name"]})
        return {"ok": False, "status": "failed", "error_code": exc.code,
                "error": str(exc), "message_id": message_id}


def prepare_guest_message(phone_number_id, guest, text):
    """Store + publish synchronously in arrival order (rapid messages can
    never be stored out of order by racing webhook threads)."""
    biz = get_business_by_phone(phone_number_id)
    if not biz:
        print("NO BUSINESS for phone_number_id", phone_number_id, flush=True)
        return None
    paused = is_paused(biz["id"], guest)
    manual_mode = paused or not biz["ai_enabled"]
    print(f"MSG biz={biz['name']} (id={biz['id']}) guest=+{guest} "
          f"manual_mode={manual_mode}: {text[:120]}", flush=True)
    mid = store_message(biz["id"], guest, "user", text, manual_mode=manual_mode)
    # Publish immediately, before any AI analysis, so dashboards never wait.
    publish("guest_message", biz["id"], {"guest": guest, "text": text, "message_id": mid,
            "business_name": biz["name"], "role": "user", "manual_mode": manual_mode,
            "paused": paused, "ai_enabled": bool(biz["ai_enabled"])})
    if manual_mode:
        # Radar still monitors in manual mode; only the auto-reply is suppressed.
        publish("radar_analyzing", biz["id"], {"guest": guest, "message_id": mid,
                "business_name": biz["name"], "manual_mode": True})
    else:
        publish("ai_typing", biz["id"], {"guest": guest, "business_name": biz["name"]})
    return {"biz": biz, "guest": guest, "text": text, "mid": mid,
            "paused": paused, "manual_mode": manual_mode}


def process_guest_analysis(ctx):
    biz, guest, text, mid = ctx["biz"], ctx["guest"], ctx["text"], ctx["mid"]
    manual_mode = ctx["manual_mode"]

    # ALWAYS analyze risk/issue, even when paused or AI is off.
    reply, risk, issue, alert_manager, analysis_ok = "", 0, "No issue", False, False
    try:
        result = ai_reply(biz, guest, text)
        reply = result.get("reply", "Thank you for your message.")
        risk = max(0, min(100, int(result.get("risk", 0) or 0)))
        issue = result.get("issue", "No issue") or "No issue"
        alert_manager = bool(result.get("alert_manager"))
        analysis_ok = True
        print("AI RESULT", biz["name"], result, flush=True)
    except urllib.error.HTTPError as exc:
        print("AI HTTP ERROR:", exc.code, exc.read().decode(errors="replace")[:500], flush=True)
    except Exception as exc:
        print("AI ERROR:", repr(exc), flush=True)
    if not analysis_ok:
        risk, issue, alert_manager = keyword_risk(text)
        print(f"RADAR FALLBACK keyword scoring risk={risk} issue={issue}", flush=True)
        publish("ai_error", biz["id"], {"guest": guest, "business_name": biz["name"],
                "message_id": mid, "risk": risk, "issue": issue, "fallback": True})

    # Risk lives on the guest message itself: one row = one alert, no double count,
    # and it works identically in AI mode and manual mode.
    update_message_risk(mid, risk, issue)
    publish("risk_update", biz["id"], {"guest": guest, "message_id": mid, "risk": risk,
            "issue": issue, "business_name": biz["name"], "manual_mode": manual_mode})

    amid = None
    if not manual_mode and analysis_ok and reply:
        amid = store_message(biz["id"], guest, "assistant", reply, status="sending")
        publish("ai_reply", biz["id"], {"guest": guest, "text": reply, "message_id": amid,
                "risk": risk, "issue": issue, "business_name": biz["name"],
                "role": "assistant", "status": "sending"})
        deliver_outgoing(biz, guest, amid, reply, kind="ai_reply")
    elif manual_mode:
        print("MANUAL MODE (paused/AI off) - Radar analyzed, no auto-reply. "
              f"risk={risk} issue={issue}", flush=True)

    if alert_manager or risk >= 60:
        publish("radar_alert", biz["id"], {"guest": guest, "text": text, "reply": reply if not manual_mode else "",
                "message_id": mid, "risk": risk, "issue": issue,
                "severity": "critical" if risk >= 85 else "high",
                "business_name": biz["name"], "manual_mode": manual_mode})
        if biz["manager_number"]:
            mode_line = ("AI is paused/manual mode — Radar caught this, please reply to the guest yourself now."
                         if manual_mode else "AI already replied. Please follow up now.")
            alert = (
                f"⚠️ ServeWisely Radar Alert — {biz['name']}\n"
                f"Bad-review risk: {risk}%\n"
                f"Guest issue: {issue}\n"
                f"Guest said: \"{text}\"\n"
                f"Guest number: +{guest}\n"
                f"{mode_line}"
            )
            alert_mid = store_message(biz["id"], _digits(biz["manager_number"]),
                                      "alert", alert, status="sending")
            result = deliver_outgoing(biz, biz["manager_number"], alert_mid, alert,
                                      kind="manager_alert")
            if not result["ok"]:
                publish("manager_alert_failed", biz["id"], {"guest": guest,
                        "message_id": alert_mid, "error_code": result.get("error_code"),
                        "error_message": result.get("error"), "business_name": biz["name"]})
            print("MANAGER ALERT", result["status"], biz["name"], "to",
                  biz["manager_number"], "manual_mode=", manual_mode, flush=True)


def handle_guest_message(phone_number_id, guest, text):
    ctx = prepare_guest_message(phone_number_id, guest, text)
    if ctx:
        process_guest_analysis(ctx)


# ---------------------------------------------------------------- auth

_login_fails = {}  # (username, ip) -> [timestamps]
_login_lock = threading.Lock()


def hash_password(password, salt=None):
    salt = salt or secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode(), bytes.fromhex(salt), 200_000)
    return f"pbkdf2${salt}${dk.hex()}"


def check_password(password, stored):
    try:
        _, salt, _ = stored.split("$", 2)
        return hmac.compare_digest(hash_password(password, salt), stored)
    except Exception:
        return False


def gen_password():
    words = ["Falcon", "Pearl", "Sahara", "Marina", "Cedar", "Oasis", "Amber", "Dune",
             "Harbor", "Jasmine", "Quartz", "Saffron", "Willow", "Copper", "Lotus", "Summit"]
    return f"{secrets.choice(words)}-{secrets.choice(words)}-{secrets.randbelow(90)+10}"


def slugify(name):
    slug = re.sub(r"[^a-z0-9]+", "-", (name or "business").lower()).strip("-")
    return slug or "business"


def _b64e(raw):
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")

def _b64d(text):
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))

def _sign(payload_b64):
    return _b64e(hmac.new(SESSION_SECRET.encode(), payload_b64.encode(),
                          hashlib.sha256).digest())

def create_session(role, business_id=None, username=""):
    """Stateless signed session: survives redeploy/DB reset on free tier.
    Business sessions embed token_version so password reset/change/disable
    (which bump it) invalidate old tokens immediately."""
    ver = 1
    if role == "business":
        with _db_lock, db() as conn:
            row = conn.execute(
                "SELECT token_version FROM business_users WHERE username=? AND business_id=?",
                (username, business_id)).fetchone()
            ver = (row["token_version"] if row and row["token_version"] else 1)
    payload = {"role": role, "business_id": business_id, "username": username,
               "exp": time.time() + 7 * 24 * 3600, "ver": ver,
               "jti": secrets.token_hex(8)}
    body = _b64e(json.dumps(payload, separators=(",", ":")).encode())
    return f"v7.{body}.{_sign(body)}"


def get_session(token):
    if not token:
        return None
    if token.startswith("v7."):
        try:
            _, body, sig = token.split(".", 2)
            if not hmac.compare_digest(sig, _sign(body)):
                return None
            sess = json.loads(_b64d(body))
            if sess.get("exp", 0) < time.time():
                return None
            if sess.get("role") == "business":
                with _db_lock, db() as conn:
                    user = conn.execute(
                        "SELECT is_active, token_version FROM business_users "
                        "WHERE username=? AND business_id=?",
                        (sess.get("username"), sess.get("business_id"))).fetchone()
                if not user or not user["is_active"]:
                    return None
                if int(sess.get("ver") or 1) != int(user["token_version"] or 1):
                    return None
            elif sess.get("role") != "admin":
                return None
            sess["expires_at"] = sess["exp"]
            return sess
        except Exception:
            return None
    # Legacy DB session fallback (pre-v7 tokens)
    with _db_lock, db() as conn:
        row = conn.execute("SELECT * FROM sessions WHERE token=?", (token,)).fetchone()
        if not row or row["expires_at"] < time.time():
            if row:
                conn.execute("DELETE FROM sessions WHERE token=?", (token,))
            return None
        sess = dict(row)
        if sess["role"] == "business":
            user = conn.execute(
                "SELECT is_active FROM business_users WHERE username=? AND business_id=?",
                (sess["username"], sess["business_id"])).fetchone()
            if not user or not user["is_active"]:
                conn.execute("DELETE FROM sessions WHERE token=?", (token,))
                return None
    return sess


def login_rate_limited(username, ip):
    now = time.time()
    with _login_lock:
        fails = [t for t in _login_fails.get((username, ip), []) if now - t < 600]
        _login_fails[(username, ip)] = fails
        return len(fails) >= 10


def record_login_fail(username, ip):
    with _login_lock:
        _login_fails.setdefault((username, ip), []).append(time.time())


def clear_login_fails(username, ip):
    with _login_lock:
        _login_fails.pop((username, ip), None)


def business_login_info(conn, business_id):
    row = conn.execute(
        "SELECT username,is_active,last_login,created_at FROM business_users WHERE business_id=? ORDER BY id LIMIT 1",
        (business_id,)).fetchone()
    return dict(row) if row else None


# ---------------------------------------------------------------- admin API

BIZ_FIELDS = ["name", "type", "phone_number_id", "manager_number", "menu",
              "hours", "location", "policies", "tone", "ai_enabled", "quick_replies"]


def admin_stats(business_id=None):
    today = datetime.now(timezone.utc).date().isoformat()
    yesterday = (datetime.now(timezone.utc).date().toordinal() - 1)
    from datetime import date as _date
    yday = _date.fromordinal(yesterday).isoformat()
    bf = " AND business_id=?" if business_id else ""
    bp = (business_id,) if business_id else ()
    with _db_lock, db() as conn:
        if business_id:
            businesses = 1
            ai_on = conn.execute("SELECT COUNT(*) c FROM businesses WHERE ai_enabled=1 AND id=?", (business_id,)).fetchone()["c"]
        else:
            businesses = conn.execute("SELECT COUNT(*) c FROM businesses").fetchone()["c"]
            ai_on = conn.execute("SELECT COUNT(*) c FROM businesses WHERE ai_enabled=1").fetchone()["c"]
        def count(sql, params):
            return conn.execute(sql, params).fetchone()["c"]
        msgs = count(f"SELECT COUNT(*) c FROM messages WHERE role='user' AND created_at LIKE ?{bf}", (today+"%",)+bp)
        msgs_y = count(f"SELECT COUNT(*) c FROM messages WHERE role='user' AND created_at LIKE ?{bf}", (yday+"%",)+bp)
        alerts = count(f"SELECT COUNT(*) c FROM messages WHERE risk>=60 AND created_at LIKE ?{bf}", (today+"%",)+bp)
        alerts_y = count(f"SELECT COUNT(*) c FROM messages WHERE risk>=60 AND created_at LIKE ?{bf}", (yday+"%",)+bp)
        ai_replies = count(f"SELECT COUNT(*) c FROM messages WHERE role='assistant' AND created_at LIKE ?{bf}", (today+"%",)+bp)
        manual = count(f"SELECT COUNT(*) c FROM messages WHERE role='manual' AND created_at LIKE ?{bf}", (today+"%",)+bp)
        unresolved = count(f"SELECT COUNT(*) c FROM messages WHERE risk>=60 AND COALESCE(resolved,0)=0{bf}", bp)
        avg = conn.execute(f"SELECT AVG(risk) a FROM messages WHERE risk IS NOT NULL AND created_at LIKE ?{bf}", (today+"%",)+bp).fetchone()["a"]
        if business_id:
            paused = conn.execute("SELECT COUNT(*) c FROM paused_guests WHERE paused_until>? AND business_id=?", (time.time(), business_id)).fetchone()["c"]
        else:
            paused = conn.execute("SELECT COUNT(*) c FROM paused_guests WHERE paused_until>?", (time.time(),)).fetchone()["c"]
        # risk distribution (today, assistant-scored)
        dist = {"low":0,"medium":0,"high":0,"critical":0}
        for r in conn.execute(f"SELECT risk FROM messages WHERE risk IS NOT NULL AND created_at LIKE ?{bf}", (today+"%",)+bp).fetchall():
            rk=r["risk"] or 0
            dist["low" if rk<40 else "medium" if rk<60 else "high" if rk<85 else "critical"]+=1
        by_biz=[]
        for r in conn.execute("""SELECT b.id,b.name,b.type,b.ai_enabled,
            (SELECT COUNT(*) FROM messages m WHERE m.business_id=b.id AND m.role='user' AND m.created_at LIKE ?) msgs,
            (SELECT COUNT(*) FROM messages m WHERE m.business_id=b.id AND m.risk>=60 AND m.created_at LIKE ?) alerts
            FROM businesses b WHERE (? IS NULL OR b.id=?) ORDER BY msgs DESC""",(today+"%",today+"%",business_id,business_id)).fetchall():
            by_biz.append(dict(r))
        recent_alerts=[dict(r) for r in conn.execute(
            f"""SELECT m.*, b.name AS business_name FROM messages m LEFT JOIN businesses b ON b.id=m.business_id
                WHERE m.risk>=60{bf.replace('business_id','m.business_id')} ORDER BY m.id DESC LIMIT 5""", bp).fetchall()]
    return {"businesses":businesses,"ai_on":ai_on,"messages_today":msgs,"messages_yesterday":msgs_y,
            "alerts_today":alerts,"alerts_yesterday":alerts_y,"ai_replies_today":ai_replies,
            "manual_today":manual,"unresolved_alerts":unresolved,"avg_risk":round(avg or 0),
            "paused_guests":paused,"risk_distribution":dist,"by_business":by_biz,
            "recent_alerts":recent_alerts,
            "env":{"WHATSAPP_TOKEN":bool(WHATSAPP_TOKEN),"GROQ_API_KEY":bool(GROQ_API_KEY),
                   "VERIFY_TOKEN":bool(VERIFY_TOKEN),"ADMIN_PASSWORD":ADMIN_PASSWORD!="servewisely-admin",
                   "PHONE_NUMBER_ID":bool(SEED_PHONE_NUMBER_ID),"MANAGER_NUMBER":bool(SEED_MANAGER_NUMBER)}}


def admin_conversations(business_id=None, reader='admin'):
    bf=("WHERE m.role!='alert' AND m.business_id=?" if business_id else "WHERE m.role!='alert'")
    bp=(business_id,) if business_id else ()
    with _db_lock, db() as conn:
        rows = conn.execute(
            f"""SELECT m.business_id, b.name AS business_name, m.guest_number,
                      COUNT(*) AS msg_count, MAX(m.id) AS last_id, MAX(m.risk) AS max_risk
               FROM messages m LEFT JOIN businesses b ON b.id=m.business_id {bf}
               GROUP BY m.business_id, m.guest_number ORDER BY last_id DESC LIMIT 200""", bp).fetchall()
        out=[]
        for r in rows:
            last=conn.execute("SELECT text,role,created_at,risk,issue FROM messages WHERE id=?",(r["last_id"],)).fetchone()
            latest_risk=conn.execute("""SELECT risk,issue FROM messages WHERE business_id=? AND guest_number=? AND risk IS NOT NULL ORDER BY id DESC LIMIT 1""",(r["business_id"],r["guest_number"])).fetchone()
            paused=conn.execute("SELECT paused_until FROM paused_guests WHERE business_id=? AND guest_number=?",(r["business_id"],r["guest_number"])).fetchone()
            note=conn.execute("SELECT name,tags,vip FROM guest_notes WHERE business_id=? AND guest_number=?",(r["business_id"],r["guest_number"])).fetchone()
            rd=conn.execute("SELECT last_read_at FROM guest_reads WHERE business_id=? AND guest_number=? AND reader=?",(r["business_id"],r["guest_number"],reader)).fetchone()
            unread=conn.execute("SELECT COUNT(*) c FROM messages WHERE business_id=? AND guest_number=? AND role='user' AND (? IS NULL OR created_at>?)",(r["business_id"],r["guest_number"],rd["last_read_at"] if rd else None,rd["last_read_at"] if rd else None)).fetchone()["c"]
            out.append({"business_id":r["business_id"],"business_name":r["business_name"],
                "guest_name":note["name"] if note else "","tags":note["tags"] if note else "",
                "vip":bool(note["vip"]) if note else False,"unread":unread,
                "guest_number":r["guest_number"],"msg_count":r["msg_count"],"max_risk":r["max_risk"],
                "latest_risk":latest_risk["risk"] if latest_risk else None,
                "latest_issue":latest_risk["issue"] if latest_risk else None,
                "last_text":last["text"] if last else "","last_role":last["role"] if last else "",
                "last_at":last["created_at"] if last else "",
                "needs_attention": bool(last and last["role"]=="user"),
                "paused":bool(paused and paused["paused_until"]>time.time())})
    return out


def admin_alerts(business_id=None, include_resolved=True):
    cond="m.risk>=60"; params=[]
    if business_id: cond+=" AND m.business_id=?"; params.append(business_id)
    if not include_resolved: cond+=" AND COALESCE(m.resolved,0)=0"
    with _db_lock, db() as conn:
        rows=conn.execute(f"""SELECT m.*, b.name AS business_name FROM messages m
            LEFT JOIN businesses b ON b.id=m.business_id WHERE {cond}
            ORDER BY m.risk DESC, m.id DESC LIMIT 200""",params).fetchall()
        out=[]
        for r in rows:
            d=dict(r)
            if d.get("role")=="user":
                d["guest_words"]=d["text"]
            else:
                guest_msg=conn.execute("""SELECT text FROM messages WHERE business_id=? AND guest_number=? AND role='user' AND id<? ORDER BY id DESC LIMIT 1""",(d["business_id"],d["guest_number"],d["id"])).fetchone()
                d["guest_words"]=guest_msg["text"] if guest_msg else ""
            d["severity"]="critical" if (d["risk"] or 0)>=85 else "high"
            out.append(d)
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

    def bearer(self):
        auth = self.headers.get("Authorization", "")
        return auth[7:].strip() if auth.startswith("Bearer ") else ""

    def session(self):
        return get_session(self.bearer())

    def authed(self):
        if self.headers.get("X-Admin-Password", "") == ADMIN_PASSWORD:
            return True
        sess = self.session()
        return bool(sess and sess["role"] == "admin")

    def portal_session(self):
        sess = self.session()
        return sess if sess and sess["role"] == "business" else None

    def client_ip(self):
        return (self.headers.get("X-Forwarded-For", "").split(",")[0].strip()
                or self.client_address[0])

    # GET -----------------------------------------------------------------
    def do_HEAD(self):
        self.send_bytes(200, "ServeWisely OK")

    def do_GET(self):
        parsed = urlparse(self.path)
        path, q = parsed.path, parse_qs(parsed.query)
        if path == "/":
            return self.send_bytes(200, "ServeWisely server OK. Admin: /admin  Portal: /portal")
        if path == "/login":
            self.send_response(302)
            self.send_header("Location", "/portal")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if path == "/webhook":
            if (q.get("hub.mode", [""])[0] == "subscribe"
                    and q.get("hub.verify_token", [""])[0] == VERIFY_TOKEN):
                return self.send_bytes(200, q.get("hub.challenge", [""])[0])
            return self.send_bytes(403, "Forbidden")
        if path == "/admin":
            return self.send_bytes(200, ADMIN_HTML, "text/html; charset=utf-8")
        if path == "/portal":
            return self.send_bytes(200, PORTAL_HTML, "text/html; charset=utf-8")
        if path == "/api/events":
            return self.serve_events(q)
        if path.startswith("/portal/api/"):
            sess = self.portal_session()
            if not sess:
                return self.send_json(401, {"error": "unauthorized"})
            return self.portal_get(path, q, sess)
        if path.startswith("/admin/api/"):
            if not self.authed():
                return self.send_json(401, {"error": "unauthorized"})
            return self.admin_get(path, q)
        return self.send_bytes(404, "Not found")

    def serve_events(self, q):
        token = q.get("token", [""])[0] or self.bearer()
        sess = get_session(token)
        if not sess:
            return self.send_json(401, {"error": "unauthorized"})
        sub = {"q": queue.Queue(maxsize=200), "role": sess["role"],
               "business_id": sess.get("business_id")}
        with _sub_lock:
            if len(_subscribers) >= 200:
                return self.send_json(503, {"error": "too many live connections"})
            _subscribers.append(sub)
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache, no-transform")
            self.send_header("Connection", "keep-alive")
            self.send_header("X-Accel-Buffering", "no")
            self.end_headers()
            self.wfile.write(b":" + b" " * 2048 + b"\n\n")  # defeat proxy buffering
            self.wfile.write(b"retry: 3000\n")
            self.wfile.write(b"event: connected\ndata: " +
                             json.dumps({"role": sess["role"],
                                         "business_id": sess.get("business_id")}).encode() + b"\n\n")
            self.wfile.flush()
            while True:
                try:
                    evt = sub["q"].get(timeout=15)
                    payload = ("id: %s\nevent: %s\ndata: %s\n\n" % (
                        evt["id"], evt["type"], json.dumps(evt))).encode()
                except queue.Empty:
                    payload = b": heartbeat\n\n"
                self.wfile.write(payload)
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            with _sub_lock:
                if sub in _subscribers:
                    _subscribers.remove(sub)

    def admin_get(self, path, q):
        bid = q.get("business_id", [""])[0]
        bid = int(bid) if bid.isdigit() else None
        if path == "/admin/api/stats":
            return self.send_json(200, admin_stats(bid))
        if path == "/admin/api/settings":
            st = admin_stats()
            return self.send_json(200, {"env": st["env"], "verify_token_hint": (VERIFY_TOKEN[:4] + "…" if VERIFY_TOKEN else ""),
                                        "webhook_path": "/webhook", "version": "7.0",
                                        "token_health": token_health()})
        if path == "/admin/api/export":
            kind = q.get("kind", ["businesses"])[0]
            fmt = q.get("format", ["json"])[0]
            with _db_lock, db() as conn:
                if kind == "conversations":
                    rows = [dict(r) for r in conn.execute(
                        "SELECT m.*, b.name AS business_name FROM messages m LEFT JOIN businesses b ON b.id=m.business_id ORDER BY m.id").fetchall()]
                else:
                    rows = [dict(r) for r in conn.execute("SELECT * FROM businesses ORDER BY id").fetchall()]
            if fmt == "csv" and rows:
                import csv, io
                buf = io.StringIO(); w = csv.DictWriter(buf, fieldnames=list(rows[0].keys())); w.writeheader(); w.writerows(rows)
                return self.send_bytes(200, buf.getvalue(), "text/csv; charset=utf-8")
            return self.send_json(200, rows)
        if path == "/admin/api/businesses":
            with _db_lock, db() as conn:
                rows = conn.execute("SELECT * FROM businesses ORDER BY id").fetchall()
                out = []
                for r in rows:
                    d = dict(r)
                    d["login"] = business_login_info(conn, d["id"])
                    out.append(d)
            return self.send_json(200, out)
        if path == "/admin/api/conversations":
            return self.send_json(200, admin_conversations(bid, "admin"))
        if path == "/admin/api/unread":
            per, total = unread_counts(bid, "admin")
            return self.send_json(200, {"total": total,
                "per_guest": {f"{k[0]}:{k[1]}": v for k, v in per.items()}})
        if path == "/admin/api/search":
            return self.send_json(200, search_messages(q.get("q", [""])[0], bid))
        if path == "/admin/api/guest":
            return self.send_json(200, guest_profile(int(q.get("business_id", ["0"])[0] or 0),
                                                      q.get("guest", [""])[0]))
        if path == "/admin/api/thread/export":
            bid2, guest = q.get("business_id", [""])[0], q.get("guest", [""])[0]
            with _db_lock, db() as conn:
                rows = [dict(r) for r in conn.execute(
                    "SELECT * FROM messages WHERE business_id=? AND guest_number=? ORDER BY id",
                    (bid2, guest)).fetchall()]
            if q.get("format", ["txt"])[0] == "json":
                return self.send_json(200, rows)
            txt = "\n".join(f"[{r['created_at']}] {r['role']}: {r['text']}" for r in rows)
            return self.send_bytes(200, txt, "text/plain; charset=utf-8")
        if path == "/admin/api/token-health":
            return self.send_json(200, token_health(q.get("phone_number_id", [""])[0] or None,
                                                    force=q.get("force", [""])[0] == "1"))
        if path == "/admin/api/thread":
            bid, guest = q.get("business_id", [""])[0], q.get("guest", [""])[0]
            since = q.get("since_id", ["0"])[0]
            since = int(since) if str(since).isdigit() else 0
            with _db_lock, db() as conn:
                rows = conn.execute(
                    """SELECT * FROM messages WHERE business_id=? AND guest_number=? AND id>?
                       ORDER BY id""", (bid, guest, since)).fetchall()
            return self.send_json(200, [dict(r) for r in rows])
        if path == "/admin/api/alerts":
            return self.send_json(200, admin_alerts(bid))
        return self.send_json(404, {"error": "not found"})

    # POST / PUT / DELETE --------------------------------------------------
    def do_POST(self):
        path = urlparse(self.path).path
        if path == "/webhook":
            payload = self.read_json()
            print("WEBHOOK RECEIVED", json.dumps(payload)[:500], flush=True)
            contexts = []
            try:
                for entry in payload.get("entry", []):
                    for change in entry.get("changes", []):
                        value = change.get("value", {})
                        phone_id = value.get("metadata", {}).get("phone_number_id", "")
                        for msg in value.get("messages", []):
                            guest = msg.get("from", "")
                            text = (msg.get("text") or {}).get("body", "")
                            if guest and text:
                                ctx = prepare_guest_message(phone_id, guest, text)
                                if ctx:
                                    contexts.append(ctx)
            except Exception as exc:
                print("WEBHOOK ERROR:", repr(exc), flush=True)
            self.send_bytes(200, "EVENT_RECEIVED")
            for ctx in contexts:
                threading.Thread(target=process_guest_analysis, args=(ctx,),
                                 daemon=True).start()
            return
        if path == "/admin/api/login":
            data = self.read_json()
            ip = self.client_ip()
            if login_rate_limited("admin", ip):
                return self.send_json(429, {"error": "Too many failed attempts. Try again in 10 minutes."})
            if data.get("password", "") == ADMIN_PASSWORD:
                clear_login_fails("admin", ip)
                print("ADMIN LOGIN", flush=True)
                return self.send_json(200, {"ok": True, "token": create_session("admin", None, "admin")})
            record_login_fail("admin", ip)
            return self.send_json(401, {"error": "Wrong password"})
        if path == "/portal/api/login":
            return self.portal_login(self.read_json())
        if path in ("/admin/api/logout", "/portal/api/logout"):
            token = self.bearer()
            if token:
                with _db_lock, db() as conn:
                    conn.execute("DELETE FROM sessions WHERE token=?", (token,))
            return self.send_json(200, {"ok": True})
        if path.startswith("/portal/api/"):
            sess = self.portal_session()
            if not sess:
                return self.send_json(401, {"error": "unauthorized"})
            return self.portal_post(path, self.read_json(), sess)
        if path.startswith("/admin/api/"):
            if not self.authed():
                return self.send_json(401, {"error": "unauthorized"})
            return self.admin_post(path, self.read_json())
        return self.send_bytes(404, "Not found")

    def admin_post(self, path, data):
        try:
            if path == "/admin/api/retry":
                with _db_lock, db() as conn:
                    msg = conn.execute("SELECT * FROM messages WHERE id=?", (data.get("message_id"),)).fetchone()
                    biz = conn.execute("SELECT * FROM businesses WHERE id=?",
                                       (msg["business_id"],)).fetchone() if msg else None
                if not msg or msg["role"] not in ("assistant", "manual", "alert") or not biz:
                    return self.send_json(404, {"error": "message not found or not retryable"})
                return self.send_json(200, deliver_outgoing(dict(biz), msg["guest_number"],
                                      msg["id"], msg["text"], kind="retry"))
            if path == "/admin/api/mark-read":
                mark_read(data.get("business_id"), data.get("guest", ""), "admin")
                return self.send_json(200, {"ok": True})
            if path == "/admin/api/guest/update":
                bid, guest = data.get("business_id"), data.get("guest", "")
                with _db_lock, db() as conn:
                    conn.execute(
                        """INSERT INTO guest_notes VALUES (?,?,?,?,?,?,?)
                           ON CONFLICT(business_id,guest_number) DO UPDATE SET
                           name=excluded.name,tags=excluded.tags,notes=excluded.notes,
                           vip=excluded.vip,updated_at=excluded.updated_at""",
                        (bid, guest, str(data.get("name",""))[:80], str(data.get("tags",""))[:200],
                         str(data.get("notes",""))[:2000], 1 if data.get("vip") else 0, now_iso()))
                publish("guest_updated", bid, {"guest": guest})
                return self.send_json(200, {"ok": True, "profile": guest_profile(bid, guest)})
            if path == "/admin/api/businesses":
                vals = [data.get(f, "") for f in BIZ_FIELDS]
                vals[BIZ_FIELDS.index("ai_enabled")] = 1 if data.get("ai_enabled", True) else 0
                with _db_lock, db() as conn:
                    cur = conn.execute(
                        f"INSERT INTO businesses ({','.join(BIZ_FIELDS)},created_at) VALUES ({','.join('?' * len(BIZ_FIELDS))},?)",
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
                    conn.execute("DELETE FROM sessions WHERE business_id=?", (data.get("id"),))
                    conn.execute("DELETE FROM business_users WHERE business_id=?", (data.get("id"),))
                    conn.execute("DELETE FROM businesses WHERE id=?", (data.get("id"),))
                return self.send_json(200, {"ok": True})
            if path == "/admin/api/businesses/duplicate":
                with _db_lock, db() as conn:
                    src = conn.execute("SELECT * FROM businesses WHERE id=?", (data.get("id"),)).fetchone()
                    if not src:
                        return self.send_json(404, {"error": "business not found"})
                    src = dict(src)
                    vals = []
                    for f in BIZ_FIELDS:
                        if f == "name":
                            vals.append(src[f] + " (copy)")
                        elif f == "phone_number_id":
                            vals.append((src[f] or "phone") + "-copy-" + str(int(time.time())))
                        else:
                            vals.append(src[f])
                    cur = conn.execute(
                        f"INSERT INTO businesses ({','.join(BIZ_FIELDS)},created_at) VALUES ({','.join('?' * len(BIZ_FIELDS))},?)",
                        (*vals, now_iso()))
                    nid = cur.lastrowid
                return self.send_json(200, {"ok": True, "id": nid})
            if path == "/admin/api/businesses/toggle":
                with _db_lock, db() as conn:
                    conn.execute("UPDATE businesses SET ai_enabled=? WHERE id=?",
                                 (1 if data.get("ai_enabled") else 0, data.get("id")))
                publish("business_updated", data.get("id"), {"ai_enabled": bool(data.get("ai_enabled"))})
                return self.send_json(200, {"ok": True})
            if path in ("/admin/api/businesses/login/generate", "/admin/api/businesses/login/reset"):
                bid = data.get("business_id") or data.get("id")
                with _db_lock, db() as conn:
                    biz = conn.execute("SELECT * FROM businesses WHERE id=?", (bid,)).fetchone()
                    if not biz:
                        return self.send_json(404, {"error": "business not found"})
                    biz = dict(biz)
                    existing = conn.execute(
                        "SELECT * FROM business_users WHERE business_id=? ORDER BY id LIMIT 1", (bid,)).fetchone()
                    password = (data.get("password") or "").strip() or gen_password()
                    if len(password) < 8:
                        return self.send_json(400, {"error": "Password must be at least 8 characters"})
                    if existing and path.endswith("/reset") and not data.get("username"):
                        username = existing["username"]
                        conn.execute("UPDATE business_users SET password_hash=?, is_active=1, token_version=COALESCE(token_version,1)+1 WHERE id=?",
                                     (hash_password(password), existing["id"]))
                        conn.execute("DELETE FROM sessions WHERE business_id=? AND role='business'", (bid,))
                    else:
                        username = (data.get("username") or "").strip().lower()
                        if not username:
                            base = slugify(biz["name"])
                            username = base
                            n = 2
                            while conn.execute("SELECT 1 FROM business_users WHERE username=? AND business_id!=?",
                                               (username, bid)).fetchone():
                                username = f"{base}-{n}"; n += 1
                        if not re.fullmatch(r"[a-z0-9][a-z0-9._-]{2,39}", username):
                            return self.send_json(400, {"error": "Username: 3-40 chars, letters/numbers/._- only"})
                        clash = conn.execute("SELECT business_id FROM business_users WHERE username=?", (username,)).fetchone()
                        if clash and clash["business_id"] != bid:
                            return self.send_json(409, {"error": "That username is already taken"})
                        if existing:
                            conn.execute("UPDATE business_users SET username=?, password_hash=?, is_active=1, token_version=COALESCE(token_version,1)+1 WHERE id=?",
                                         (username, hash_password(password), existing["id"]))
                        else:
                            conn.execute(
                                "INSERT INTO business_users (business_id,username,password_hash,is_active,created_at) VALUES (?,?,?,1,?)",
                                (bid, username, hash_password(password), now_iso()))
                        conn.execute("DELETE FROM sessions WHERE business_id=? AND role='business'", (bid,))
                print(f"LOGIN GENERATED business={biz['name']} username={username}", flush=True)
                return self.send_json(200, {"ok": True, "business_id": bid, "business_name": biz["name"],
                                            "username": username, "password": password,
                                            "portal_path": "/portal"})
            if path == "/admin/api/businesses/login/toggle":
                bid = data.get("business_id") or data.get("id")
                active = 1 if data.get("is_active") else 0
                with _db_lock, db() as conn:
                    cur = conn.execute("UPDATE business_users SET is_active=?, token_version=COALESCE(token_version,1)+1 WHERE business_id=?", (active, bid))
                    if cur.rowcount == 0:
                        return self.send_json(404, {"error": "No login account for this business yet"})
                    if not active:
                        conn.execute("DELETE FROM sessions WHERE business_id=? AND role='business'", (bid,))
                    info = business_login_info(conn, bid)
                print(f"LOGIN {'ENABLED' if active else 'DISABLED'} business_id={bid} username={info['username'] if info else ''}", flush=True)
                return self.send_json(200, {"ok": True, "login": info})
            if path == "/admin/api/alerts/resolve":
                with _db_lock, db() as conn:
                    conn.execute("UPDATE messages SET resolved=?, resolved_at=? WHERE id=?",
                                 (0 if data.get("undo") else 1, now_iso(), data.get("id")))
                publish("alert_resolved", None, {"id": data.get("id"), "undo": bool(data.get("undo"))})
                return self.send_json(200, {"ok": True})
            if path == "/admin/api/reply":
                bid, guest, text = data.get("business_id"), data.get("guest", ""), data.get("text", "")
                with _db_lock, db() as conn:
                    biz = conn.execute("SELECT * FROM businesses WHERE id=?", (bid,)).fetchone()
                if not biz:
                    return self.send_json(404, {"error": "business not found"})
                biz = dict(biz)
                mid = store_message(bid, guest, "manual", text, status="sending")
                publish("manual_reply", bid, {"guest": guest, "text": text, "message_id": mid,
                        "business_name": biz["name"], "role": "manual", "by": "admin",
                        "status": "sending"})
                result = deliver_outgoing(biz, guest, mid, text, kind="manual_reply")
                print("MANUAL REPLY", result["status"], biz["name"], "to", guest, flush=True)
                return self.send_json(200, result)
            if path == "/admin/api/pause":
                bid, guest = data.get("business_id"), data.get("guest", "")
                hours = float(data.get("hours", 24))
                with _db_lock, db() as conn:
                    conn.execute(
                        "INSERT OR REPLACE INTO paused_guests VALUES (?,?,?)",
                        (bid, guest, time.time() + hours * 3600))
                publish("pause_changed", bid, {"guest": guest if 'guest' in dir() else data.get("guest",""), "paused": True})
                return self.send_json(200, {"ok": True, "paused": True})
            if path == "/admin/api/resume":
                with _db_lock, db() as conn:
                    conn.execute(
                        "DELETE FROM paused_guests WHERE business_id=? AND guest_number=?",
                        (data.get("business_id"), data.get("guest", "")))
                publish("pause_changed", data.get("business_id"), {"guest": data.get("guest",""), "paused": False})
                return self.send_json(200, {"ok": True, "paused": False})
        except urllib.error.HTTPError as exc:
            body = exc.read().decode(errors="replace")[:500]
            print("ADMIN HTTP ERROR:", exc.code, body, flush=True)
            return self.send_json(502, {"error": f"WhatsApp API {exc.code}", "detail": body})
        except Exception as exc:
            print("ADMIN ERROR:", repr(exc), flush=True)
            return self.send_json(500, {"error": str(exc)})
        return self.send_json(404, {"error": "not found"})



    # portal ---------------------------------------------------------------
    def portal_login(self, data):
        username = (data.get("username") or "").strip().lower()
        password = data.get("password") or ""
        ip = self.client_ip()
        if login_rate_limited(username, ip):
            return self.send_json(429, {"error": "Too many failed attempts. Try again in 10 minutes."})
        with _db_lock, db() as conn:
            user = conn.execute("SELECT * FROM business_users WHERE username=?", (username,)).fetchone()
            biz = None
            if user:
                biz = conn.execute("SELECT id,name,type FROM businesses WHERE id=?",
                                   (user["business_id"],)).fetchone()
        if not user or not check_password(password, user["password_hash"]):
            record_login_fail(username, ip)
            return self.send_json(401, {"error": "Wrong username or password"})
        if not user["is_active"]:
            return self.send_json(403, {"error": "This login is disabled. Please contact ServeWisely."})
        clear_login_fails(username, ip)
        with _db_lock, db() as conn:
            conn.execute("UPDATE business_users SET last_login=? WHERE id=?", (now_iso(), user["id"]))
        print(f"PORTAL LOGIN username={username} business_id={user['business_id']}", flush=True)
        return self.send_json(200, {"ok": True,
                                    "token": create_session("business", user["business_id"], username),
                                    "username": username,
                                    "business": dict(biz) if biz else None})

    def portal_get(self, path, q, sess):
        bid = sess["business_id"]
        if path == "/portal/api/me":
            with _db_lock, db() as conn:
                biz = conn.execute("SELECT * FROM businesses WHERE id=?", (bid,)).fetchone()
            if not biz:
                return self.send_json(404, {"error": "business not found"})
            d = dict(biz)
            d.pop("phone_number_id", None)
            return self.send_json(200, {"username": sess["username"], "business": d})
        if path == "/portal/api/stats":
            return self.send_json(200, admin_stats(bid))
        if path == "/portal/api/conversations":
            return self.send_json(200, admin_conversations(bid, "portal"))
        if path == "/portal/api/unread":
            per, total = unread_counts(bid, "portal")
            return self.send_json(200, {"total": total,
                "per_guest": {k[1]: v for k, v in per.items()}})
        if path == "/portal/api/search":
            return self.send_json(200, search_messages(q.get("q", [""])[0], bid))
        if path == "/portal/api/guest":
            return self.send_json(200, guest_profile(bid, q.get("guest", [""])[0]))
        if path == "/portal/api/thread/export":
            guest = q.get("guest", [""])[0]
            with _db_lock, db() as conn:
                rows = [dict(r) for r in conn.execute(
                    "SELECT * FROM messages WHERE business_id=? AND guest_number=? ORDER BY id",
                    (bid, guest)).fetchall()]
            if q.get("format", ["txt"])[0] == "json":
                return self.send_json(200, rows)
            txt = "\n".join(f"[{r['created_at']}] {r['role']}: {r['text']}" for r in rows)
            return self.send_bytes(200, txt, "text/plain; charset=utf-8")
        if path == "/portal/api/token-health":
            with _db_lock, db() as conn:
                biz = conn.execute("SELECT phone_number_id FROM businesses WHERE id=?", (bid,)).fetchone()
            return self.send_json(200, token_health(biz["phone_number_id"] if biz else None))
        if path == "/portal/api/thread":
            guest = q.get("guest", [""])[0]
            since = q.get("since_id", ["0"])[0]
            since = int(since) if str(since).isdigit() else 0
            with _db_lock, db() as conn:
                rows = conn.execute(
                    "SELECT * FROM messages WHERE business_id=? AND guest_number=? AND id>? ORDER BY id",
                    (bid, guest, since)).fetchall()
            return self.send_json(200, [dict(r) for r in rows])
        if path == "/portal/api/alerts":
            return self.send_json(200, admin_alerts(bid))
        if path == "/portal/api/profile":
            with _db_lock, db() as conn:
                biz = conn.execute("SELECT * FROM businesses WHERE id=?", (bid,)).fetchone()
            if not biz:
                return self.send_json(404, {"error": "business not found"})
            d = dict(biz)
            d.pop("phone_number_id", None)
            return self.send_json(200, d)
        return self.send_json(404, {"error": "not found"})

    def portal_post(self, path, data, sess):
        bid = sess["business_id"]  # always from session, never from client
        try:
            if path == "/portal/api/retry":
                with _db_lock, db() as conn:
                    msg = conn.execute("SELECT * FROM messages WHERE id=? AND business_id=?",
                                       (data.get("message_id"), bid)).fetchone()
                    biz = conn.execute("SELECT * FROM businesses WHERE id=?", (bid,)).fetchone()
                if not msg or msg["role"] not in ("assistant", "manual", "alert") or not biz:
                    return self.send_json(404, {"error": "message not found or not retryable"})
                return self.send_json(200, deliver_outgoing(dict(biz), msg["guest_number"],
                                      msg["id"], msg["text"], kind="retry"))
            if path == "/portal/api/mark-read":
                mark_read(bid, data.get("guest", ""), "portal")
                return self.send_json(200, {"ok": True})
            if path == "/portal/api/guest/update":
                guest = data.get("guest", "")
                with _db_lock, db() as conn:
                    conn.execute(
                        """INSERT INTO guest_notes VALUES (?,?,?,?,?,?,?)
                           ON CONFLICT(business_id,guest_number) DO UPDATE SET
                           name=excluded.name,tags=excluded.tags,notes=excluded.notes,
                           vip=excluded.vip,updated_at=excluded.updated_at""",
                        (bid, guest, str(data.get("name",""))[:80], str(data.get("tags",""))[:200],
                         str(data.get("notes",""))[:2000], 1 if data.get("vip") else 0, now_iso()))
                publish("guest_updated", bid, {"guest": guest})
                return self.send_json(200, {"ok": True, "profile": guest_profile(bid, guest)})
            if path == "/portal/api/reply":
                guest, text = data.get("guest", ""), (data.get("text") or "").strip()
                if not guest or not text:
                    return self.send_json(400, {"error": "guest and text required"})
                with _db_lock, db() as conn:
                    biz = conn.execute("SELECT * FROM businesses WHERE id=?", (bid,)).fetchone()
                biz = dict(biz)
                mid = store_message(bid, guest, "manual", text, status="sending")
                publish("manual_reply", bid, {"guest": guest, "text": text, "message_id": mid,
                        "business_name": biz["name"], "role": "manual", "by": "portal",
                        "status": "sending"})
                result = deliver_outgoing(biz, guest, mid, text, kind="manual_reply")
                print("PORTAL MANUAL REPLY", result["status"], biz["name"], "to", guest, flush=True)
                return self.send_json(200, result)
            if path == "/portal/api/pause":
                hours = float(data.get("hours", 24))
                with _db_lock, db() as conn:
                    conn.execute("INSERT OR REPLACE INTO paused_guests VALUES (?,?,?)",
                                 (bid, data.get("guest", ""), time.time() + hours * 3600))
                publish("pause_changed", bid, {"guest": guest if 'guest' in dir() else data.get("guest",""), "paused": True})
                return self.send_json(200, {"ok": True, "paused": True})
            if path == "/portal/api/resume":
                with _db_lock, db() as conn:
                    conn.execute("DELETE FROM paused_guests WHERE business_id=? AND guest_number=?",
                                 (bid, data.get("guest", "")))
                publish("pause_changed", bid, {"guest": data.get("guest",""), "paused": False})
                return self.send_json(200, {"ok": True, "paused": False})
            if path == "/portal/api/alerts/resolve":
                with _db_lock, db() as conn:
                    cur = conn.execute(
                        "UPDATE messages SET resolved=?, resolved_at=? WHERE id=? AND business_id=?",
                        (0 if data.get("undo") else 1, now_iso(), data.get("id"), bid))
                    if cur.rowcount == 0:
                        return self.send_json(404, {"error": "alert not found"})
                publish("alert_resolved", bid, {"id": data.get("id"), "undo": bool(data.get("undo"))})
                return self.send_json(200, {"ok": True})
            if path == "/portal/api/profile/update":
                safe = ["name", "type", "manager_number", "menu", "hours",
                        "location", "policies", "tone", "ai_enabled", "quick_replies"]
                # phone_number_id intentionally not editable here
                sets, vals = [], []
                for f in safe:
                    if f in data:
                        sets.append(f"{f}=?")
                        vals.append((1 if data[f] else 0) if f == "ai_enabled" else str(data[f]).strip())
                if not sets:
                    return self.send_json(400, {"error": "nothing to update"})
                if "name" in data and not str(data["name"]).strip():
                    return self.send_json(400, {"error": "Business name is required"})
                with _db_lock, db() as conn:
                    conn.execute(f"UPDATE businesses SET {','.join(sets)} WHERE id=?", (*vals, bid))
                publish("business_updated", bid, {"by": "portal"})
                return self.send_json(200, {"ok": True})
            if path == "/portal/api/change-password":
                current = data.get("current_password") or ""
                new = data.get("new_password") or ""
                if len(new) < 8:
                    return self.send_json(400, {"error": "New password must be at least 8 characters"})
                with _db_lock, db() as conn:
                    user = conn.execute("SELECT * FROM business_users WHERE username=? AND business_id=?",
                                        (sess["username"], bid)).fetchone()
                    if not user or not check_password(current, user["password_hash"]):
                        return self.send_json(401, {"error": "Current password is wrong"})
                    conn.execute("UPDATE business_users SET password_hash=?, "
                                 "token_version=COALESCE(token_version,1)+1 WHERE id=?",
                                 (hash_password(new), user["id"]))
                print(f"PORTAL PASSWORD CHANGED username={sess['username']}", flush=True)
                return self.send_json(200, {"ok": True,
                    "token": create_session("business", bid, sess["username"])})
        except urllib.error.HTTPError as exc:
            body = exc.read().decode(errors="replace")[:500]
            print("PORTAL HTTP ERROR:", exc.code, body, flush=True)
            return self.send_json(502, {"error": f"WhatsApp API {exc.code}", "detail": body})
        except Exception as exc:
            print("PORTAL ERROR:", repr(exc), flush=True)
            return self.send_json(500, {"error": str(exc)})
        return self.send_json(404, {"error": "not found"})


ADMIN_HTML = r"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>ServeWisely Admin — Service Rescue Radar</title>
<style>
:root{--bg:#0b1220;--panel:#111a2e;--panel2:#16223c;--line:#223254;--text:#e8eefc;--muted:#93a4c4;--teal:#14d3a2;--green:#22c55e;--red:#f0524f;--amber:#f5a623;--blue:#3b82f6;--radius:14px}
*{box-sizing:border-box}html,body{margin:0;height:100%}
body{font-family:Inter,-apple-system,"Segoe UI",Roboto,Arial,sans-serif;background:radial-gradient(1000px 500px at 80% -10%,#123a34 0,transparent 60%),var(--bg);color:var(--text);font-size:15px}
a{color:var(--teal)}button{font:inherit;cursor:pointer}
:focus-visible{outline:2px solid var(--teal);outline-offset:2px;border-radius:6px}
.hidden{display:none!important}
/* layout */
#shell{display:flex;min-height:100vh}
aside{width:232px;flex:0 0 232px;background:rgba(13,20,38,.92);border-right:1px solid var(--line);padding:20px 14px;display:flex;flex-direction:column;gap:6px;position:sticky;top:0;height:100vh}
.logo{font-size:21px;font-weight:800;letter-spacing:-.02em;padding:2px 8px 4px}
.logo span{color:var(--teal)}
.logo small{display:block;font-size:11px;font-weight:600;color:var(--muted);letter-spacing:.08em;text-transform:uppercase;margin-top:2px}
nav button{display:flex;align-items:center;gap:10px;width:100%;text-align:left;background:none;border:0;color:var(--muted);padding:11px 12px;border-radius:10px;font-weight:600}
nav button:hover{background:var(--panel2);color:var(--text)}
nav button.active{background:linear-gradient(90deg,rgba(20,211,162,.18),rgba(20,211,162,.05));color:#fff;box-shadow:inset 3px 0 0 var(--teal)}
nav .count{margin-left:auto;background:var(--red);color:#fff;font-size:11px;font-weight:800;border-radius:99px;padding:1px 7px}
.side-foot{margin-top:auto;font-size:12px;color:var(--muted);padding:10px 8px;border-top:1px solid var(--line)}
.dot{display:inline-block;width:9px;height:9px;border-radius:50%;background:var(--green);box-shadow:0 0 0 4px rgba(34,197,94,.18);margin-right:7px;vertical-align:middle}
main{flex:1;min-width:0;padding:22px 26px 60px;max-width:1280px;margin:0 auto;width:100%}
.topbar{display:flex;gap:12px;align-items:center;flex-wrap:wrap;margin-bottom:20px}
.topbar h1{font-size:24px;margin:0;letter-spacing:-.02em}
.topbar .sub{color:var(--muted);font-size:13px;width:100%}
.search{flex:1;min-width:180px;max-width:380px;margin-left:auto}
input,select,textarea{width:100%;padding:10px 12px;border-radius:10px;border:1px solid var(--line);background:#0d1628;color:var(--text);font:inherit}
input::placeholder,textarea::placeholder{color:#5f7196}
label{font-size:12.5px;font-weight:600;color:var(--muted);display:block;margin:0 0 5px}
.btn{background:linear-gradient(180deg,#1ce0ac,#0fb98c);color:#04241b;border:0;border-radius:10px;padding:10px 16px;font-weight:800}
.btn:hover{filter:brightness(1.07)}
.btn.ghost{background:var(--panel2);color:var(--text);border:1px solid var(--line);font-weight:700}
.btn.danger{background:#3a1620;color:#ff9a97;border:1px solid #6b2430;font-weight:700}
.btn.sm{padding:6px 11px;font-size:13px;border-radius:8px}
.card{background:linear-gradient(180deg,var(--panel2),var(--panel));border:1px solid var(--line);border-radius:var(--radius);padding:18px;margin-bottom:16px;box-shadow:0 10px 30px rgba(0,0,0,.25)}
.card h3{margin:0 0 12px;font-size:16px}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(165px,1fr));gap:14px;margin-bottom:16px}
.kpi{background:linear-gradient(180deg,var(--panel2),var(--panel));border:1px solid var(--line);border-radius:var(--radius);padding:16px}
.kpi .label{color:var(--muted);font-size:12px;font-weight:700;text-transform:uppercase;letter-spacing:.06em}
.kpi .value{font-size:32px;font-weight:850;letter-spacing:-.03em;margin:6px 0 2px}
.kpi .delta{font-size:12.5px;color:var(--muted)}
.up{color:var(--green);font-weight:700}.down{color:var(--red);font-weight:700}
.cols{display:grid;grid-template-columns:1fr 1fr;gap:16px}
@media(max-width:900px){.cols{grid-template-columns:1fr}}
.bar-row{display:grid;grid-template-columns:110px 1fr 42px;gap:10px;align-items:center;margin:9px 0;font-size:13px}
.bar{height:10px;background:#0d1628;border-radius:99px;overflow:hidden}
.bar i{display:block;height:100%;border-radius:99px;background:var(--teal);transition:width .5s}
.badge{display:inline-flex;align-items:center;gap:5px;border-radius:99px;padding:2px 10px;font-size:12px;font-weight:700;background:#123a2e;color:#5eead4}
.badge.off{background:#3a1620;color:#ff9a97}.badge.amber{background:#3d2c0d;color:#fbbf24}
.badge.red{background:#4a1719;color:#fca5a5}.badge.grey{background:#1e2c47;color:var(--muted)}
.badge.blue{background:#172f57;color:#93c5fd}
table{width:100%;border-collapse:collapse}td,th{padding:10px 8px;border-bottom:1px solid var(--line);text-align:left;font-size:14px;vertical-align:middle}
th{color:var(--muted);font-size:12px;text-transform:uppercase;letter-spacing:.05em}
tr:last-child td{border-bottom:0}
.row{display:flex;gap:9px;flex-wrap:wrap;align-items:center}
.grid2{display:grid;grid-template-columns:1fr 1fr;gap:14px}
@media(max-width:700px){.grid2{grid-template-columns:1fr}}
.empty{text-align:center;color:var(--muted);padding:34px 16px}
.empty .big{font-size:34px;margin-bottom:8px}
.skel{height:16px;border-radius:8px;background:linear-gradient(90deg,#16223c,#1e2c47,#16223c);background-size:200% 100%;animation:sh 1.2s infinite;margin:10px 0}
@keyframes sh{to{background-position:-200% 0}}
/* toggle */
.switch{position:relative;width:44px;height:24px;flex:0 0 44px}
.switch input{opacity:0;width:100%;height:100%;position:absolute;margin:0;cursor:pointer;z-index:2}
.switch i{position:absolute;inset:0;background:#33456b;border-radius:99px;transition:.2s}
.switch i:after{content:"";position:absolute;width:18px;height:18px;border-radius:50%;background:#fff;top:3px;left:3px;transition:.2s}
.switch input:checked+i{background:var(--green)}
.switch input:checked+i:after{left:23px}
.progress{height:7px;background:#0d1628;border-radius:99px;overflow:hidden;min-width:80px}
.progress i{display:block;height:100%;background:var(--teal)}
/* conversations */
.chat-layout{display:grid;grid-template-columns:340px 1fr;gap:16px;align-items:start}
@media(max-width:900px){.chat-layout{grid-template-columns:1fr}}
.guest{display:flex;gap:11px;padding:12px;border-radius:12px;cursor:pointer;border:1px solid transparent}
.guest:hover{background:var(--panel2)}
.guest.sel{background:var(--panel2);border-color:var(--teal)}
.avatar{width:42px;height:42px;flex:0 0 42px;border-radius:50%;background:linear-gradient(135deg,#0fb98c,#2563eb);display:flex;align-items:center;justify-content:center;font-weight:800;color:#fff;position:relative}
.avatar .unread{position:absolute;top:-2px;right:-2px;width:12px;height:12px;border-radius:50%;background:var(--amber);border:2px solid var(--panel)}
.guest .meta{min-width:0;flex:1}
.guest .name{font-weight:750;display:flex;gap:7px;align-items:center;flex-wrap:wrap}
.guest .last{color:var(--muted);font-size:13px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.guest .when{color:var(--muted);font-size:11.5px;white-space:nowrap}
.thread{background:#0a1424 url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='60' height='60'%3E%3Ccircle cx='6' cy='6' r='1.4' fill='%2316233f'/%3E%3C/svg%3E");border-radius:12px;padding:16px;min-height:300px;max-height:52vh;overflow:auto}
.bubble{max-width:76%;padding:9px 13px;border-radius:14px;margin:7px 0;white-space:pre-wrap;line-height:1.45;clear:both}
.bubble.user{background:#223254;border-bottom-left-radius:4px;float:left}
.bubble.assistant{background:#0d4a38;border-bottom-right-radius:4px;float:right}
.bubble.manual{background:#1d4ed8;border-bottom-right-radius:4px;float:right}
.bubble small{display:block;color:rgba(255,255,255,.65);font-size:11px;margin-top:5px;text-align:right}
.quick{display:flex;gap:7px;flex-wrap:wrap;margin:10px 0}
.chip{background:var(--panel2);border:1px solid var(--line);color:var(--text);border-radius:99px;padding:6px 12px;font-size:13px;font-weight:600}
.chip:hover{border-color:var(--teal)}
/* alerts */
.alert-card{border:1px solid var(--line);border-left:5px solid var(--amber);border-radius:12px;padding:15px;margin-bottom:12px;background:var(--panel)}
.alert-card.critical{border-left-color:var(--red)}
.alert-card.resolved{opacity:.55}
.alert-card blockquote{margin:9px 0;padding:10px 13px;background:#0d1628;border-radius:9px;color:#dbe7ff;font-style:italic}
/* modal + toast */
.overlay{position:fixed;inset:0;background:rgba(4,8,18,.72);display:flex;align-items:flex-start;justify-content:center;padding:28px 14px;z-index:50;overflow:auto}
.modal{background:var(--panel);border:1px solid var(--line);border-radius:18px;max-width:760px;width:100%;padding:24px;box-shadow:0 30px 80px rgba(0,0,0,.5)}
.modal h2{margin:0 0 4px}.modal .section{margin-top:20px}
.modal .section h4{margin:0 0 12px;color:var(--teal);font-size:13px;text-transform:uppercase;letter-spacing:.07em}
#toasts{position:fixed;bottom:20px;right:20px;z-index:99;display:flex;flex-direction:column;gap:9px}
.toast{background:#0d2b22;border:1px solid #14532d;color:#bbf7d0;padding:12px 16px;border-radius:11px;font-weight:650;box-shadow:0 14px 40px rgba(0,0,0,.45);animation:in .25s}
.toast.err{background:#3a1620;border-color:#6b2430;color:#fecaca}
@keyframes in{from{transform:translateY(8px);opacity:0}}
/* login */
#loginWrap{min-height:100vh;display:flex;align-items:center;justify-content:center;padding:20px}
.login-card{max-width:410px;width:100%;background:linear-gradient(180deg,var(--panel2),var(--panel));border:1px solid var(--line);border-radius:20px;padding:32px;box-shadow:0 30px 80px rgba(0,0,0,.5)}
.warn{background:#3d2c0d;color:#fde68a;padding:11px 14px;border-radius:10px;font-size:13.5px;margin:14px 0}
.env-row{display:flex;justify-content:space-between;align-items:center;padding:11px 0;border-bottom:1px solid var(--line)}
code{background:#0d1628;border:1px solid var(--line);border-radius:7px;padding:2px 8px;font-size:13px;word-break:break-all}
@media(max-width:820px){
  aside{position:fixed;left:0;right:0;bottom:0;top:auto;width:auto;height:auto;flex-direction:row;padding:8px;z-index:40;border-right:0;border-top:1px solid var(--line)}
  .logo,.side-foot{display:none}
  nav{display:flex;width:100%;justify-content:space-around}
  nav button{flex-direction:column;gap:2px;font-size:11px;padding:8px 6px;width:auto}
  nav .count{position:absolute;margin:0}
  main{padding:18px 14px 96px}.search{margin-left:0;max-width:none}
  .bubble{max-width:88%}
}
</style></head><body>

<div id="loginWrap">
  <div class="login-card">
    <div class="logo" style="padding:0">Serve<span>Wisely</span><small>Service Rescue Radar · Admin</small></div>
    <div class="warn">Default password is <b>servewisely-admin</b>. Set <b>ADMIN_PASSWORD</b> in Render Environment to change it.</div>
    <label for="pw">Admin password</label>
    <input id="pw" type="password" autocomplete="current-password" onkeydown="if(event.key==='Enter')login()">
    <p id="loginErr" style="color:#f87171;min-height:20px"></p>
    <button class="btn" style="width:100%" onclick="login()">Open dashboard</button>
  </div>
</div>

<div id="shell" class="hidden">
  <aside>
    <div class="logo">Serve<span>Wisely</span><small>Service Rescue Radar</small></div>
    <nav id="nav" aria-label="Admin">
      <button data-view="overview" onclick="show('overview')">▦ Overview</button>
      <button data-view="businesses" onclick="show('businesses')">▤ Businesses</button>
      <button data-view="conversations" onclick="show('conversations')">💬 Conversations</button>
      <button data-view="alerts" onclick="show('alerts')">◎ Radar Alerts <span class="count hidden" id="alertCount"></span></button>
      <button data-view="settings" onclick="show('settings')">⚙ Settings</button>
    </nav>
    <div class="side-foot"><span class="dot"></span><span id="liveStatus">Live · real-time</span>
      <div style="margin-top:10px"><button class="btn ghost sm" onclick="logout()">Logout</button></div>
    </div>
  </aside>

  <main>
    <div class="topbar">
      <div><h1 id="pageTitle">Overview</h1><div class="sub" id="pageSub">Your AI guest assistant at a glance</div></div>
      <div class="search"><input id="globalSearch" type="search" placeholder="Search guests, businesses, issues…" aria-label="Search" oninput="onSearch()"></div>
      <select id="bizFilter" style="width:auto" aria-label="Filter by business" onchange="loadAll()"><option value="">All businesses</option></select>
      <button class="btn ghost" onclick="loadAll(true)">↻ Refresh</button>
    </div>

    <section id="view-overview"></section>

    <section id="view-businesses" class="hidden">
      <div class="row" style="margin-bottom:14px">
        <select id="typeFilter" style="width:auto" onchange="renderBusinesses()"><option value="">All types</option><option>restaurant</option><option>cafe</option><option>hotel</option></select>
        <button class="btn" style="margin-left:auto" onclick="openBizModal()">＋ Add business</button>
      </div>
      <div id="bizList"></div>
    </section>

    <section id="view-conversations" class="hidden">
      <div class="row" style="margin-bottom:14px">
        <select id="riskFilter" style="width:auto" onchange="renderConversations()">
          <option value="">All risk levels</option><option value="high">High risk (60+)</option>
          <option value="attention">Needs attention</option><option value="paused">AI paused</option>
        </select>
      </div>
      <div class="chat-layout">
        <div class="card" style="padding:10px"><div id="convList"></div></div>
        <div class="card" id="threadCard">
          <div class="empty" id="threadEmpty"><div class="big">💬</div>Select a guest conversation to view the thread, reply manually, or pause the AI.</div>
          <div id="threadWrap" class="hidden">
            <div class="row" style="justify-content:space-between">
              <div><b id="threadTitle"></b><div id="guestInfo" style="color:var(--muted);font-size:13px;margin-top:3px"></div></div>
              <span class="row"><button class="btn ghost sm" onclick="rtToggleDetails()" title="Guest details">ℹ Details</button><button class="btn ghost sm" id="pauseBtn" onclick="togglePause()"></button></span>
            </div>
            <div class="thread" id="thread" style="margin-top:14px"></div>
            <div class="quick">
              <button class="chip" onclick="quickReply('apology')">🙏 Apology</button>
              <button class="chip" onclick="quickReply('booking')">✅ Booking confirmed</button>
              <button class="chip" onclick="quickReply('thanks')">💚 Thank you</button>
              <button class="chip" onclick="quickReply('manager')">👤 Manager will call</button>
            </div>
            <label for="manualText">Manual reply — sends from the business WhatsApp number</label>
            <textarea id="manualText" rows="2" placeholder="Type your reply…" onkeydown="if(event.key==='Enter'&&!event.shiftKey){event.preventDefault();manualReply();}"></textarea>
            <div class="row" style="margin-top:10px"><button class="btn" onclick="manualReply()">Send reply</button>
            <span style="color:var(--muted);font-size:12.5px">Enter to send · Shift+Enter for new line</span></div>
          </div>
        </div>
      </div>
    </section>

    <section id="view-alerts" class="hidden">
      <div class="row" style="margin-bottom:14px">
        <select id="alertFilter" style="width:auto" onchange="renderAlerts()">
          <option value="">All alerts</option><option value="critical">Critical (85+)</option>
          <option value="high">High (60–84)</option><option value="open">Open only</option><option value="resolved">Resolved</option>
        </select>
      </div>
      <div id="alertList"></div>
    </section>

    <section id="view-settings" class="hidden"></section>
  </main>
</div>

<div id="modalRoot"></div>
<div id="toasts" aria-live="polite"></div>

<script>
let PW=localStorage.getItem('sw_pw')||'', ADMIN_TOKEN=localStorage.getItem('sw_admin_token')||'', businesses=[], convs=[], alerts=[], stats=null, current=null, view='overview', searchQ='';
const $=id=>document.getElementById(id);
const esc=s=>String(s??'').replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
const TITLES={overview:['Overview','Your AI guest assistant at a glance'],businesses:['Businesses','Every restaurant, café and hotel ServeWisely serves'],conversations:['Conversations','WhatsApp guest chats — AI, manual replies and takeover'],alerts:['Radar Alerts','Unhappy guests caught before the 1-star review'],settings:['Settings','Connection, security and data']};
function toast(msg,err){const t=document.createElement('div');t.className='toast'+(err?' err':'');t.textContent=msg;$('toasts').appendChild(t);setTimeout(()=>t.remove(),3600);}
let _sessionExpiredShown=false;
function sessionExpired(){
  if(_sessionExpiredShown)return;_sessionExpiredShown=true;
  if(window.RT&&RT.es)RT.es.close();
  if(window.RT&&RT.poll)clearInterval(RT.poll);
  PW='';ADMIN_TOKEN='';localStorage.removeItem('sw_pw');localStorage.removeItem('sw_admin_token');
  $('shell').classList.add('hidden');$('loginWrap').classList.remove('hidden');
  $('loginErr').textContent='Session expired, please log in again.';
}
async function api(path,opts={}){
  const r=await fetch(path,{...opts,headers:{'Content-Type':'application/json','X-Admin-Password':PW,
    'Authorization':'Bearer '+ADMIN_TOKEN,...(opts.headers||{})}});
  if(r.status===401){sessionExpired();throw new Error('Session expired, please log in again');}
  const data=await r.json().catch(()=>({}));
  if(!r.ok)throw new Error(data.error||('HTTP '+r.status));
  return data;
}
function fmtTime(iso){
  if(!iso)return'';
  const d=new Date(iso),now=new Date(),mins=Math.round((now-d)/60000);
  if(mins<1)return'just now';if(mins<60)return mins+'m ago';
  if(mins<1440)return Math.round(mins/60)+'h ago';
  return d.toLocaleDateString(undefined,{day:'numeric',month:'short'})+' '+d.toLocaleTimeString(undefined,{hour:'numeric',minute:'2-digit'});
}
function riskBadge(r){
  if(r==null)return'<span class="badge grey">no score</span>';
  const cls=r>=85?'red':r>=60?'amber':'';
  return `<span class="badge ${cls}">${r}% risk</span>`;
}
async function login(){
  PW=$('pw').value;
  try{const r=await fetch('/admin/api/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({password:PW})});
    const d=await r.json().catch(()=>({}));if(!r.ok)throw new Error('bad');
    ADMIN_TOKEN=d.token;localStorage.setItem('sw_admin_token',ADMIN_TOKEN);
    localStorage.setItem('sw_pw',PW);_sessionExpiredShown=false;enter();}
  catch(e){$('loginErr').textContent='Wrong password. Try again.';}
}
function logout(){if(window.RT&&RT.es)RT.es.close();localStorage.removeItem('sw_pw');localStorage.removeItem('sw_admin_token');location.reload();}
function enter(){$('loginWrap').classList.add('hidden');$('shell').classList.remove('hidden');show('overview');loadAll();}
function show(v){
  view=v;
  Object.keys(TITLES).forEach(x=>{
    $('view-'+x).classList.toggle('hidden',x!==v);
    document.querySelector(`nav button[data-view="${x}"]`).classList.toggle('active',x===v);
  });
  $('pageTitle').textContent=TITLES[v][0];$('pageSub').textContent=TITLES[v][1];
}
function onSearch(){searchQ=$('globalSearch').value.trim().toLowerCase();renderBusinesses();renderConversations();renderAlerts();}
function bizParam(){const v=$('bizFilter').value;return v?`?business_id=${v}`:'';}
async function loadAll(manual){
  try{
    const bp=bizParam();
    [stats,businesses,convs,alerts]=await Promise.all([
      api('/admin/api/stats'+bp),api('/admin/api/businesses'),
      api('/admin/api/conversations'+bp),api('/admin/api/alerts'+bp)]);
    const sel=$('bizFilter'),cur=sel.value;
    sel.innerHTML='<option value="">All businesses</option>'+businesses.map(b=>`<option value="${b.id}">${esc(b.name)}</option>`).join('');
    sel.value=cur;
    const open=alerts.filter(a=>!a.resolved).length;
    $('alertCount').textContent=open;$('alertCount').classList.toggle('hidden',!open);
    $('liveStatus').textContent='Live · updated '+new Date().toLocaleTimeString(undefined,{hour:'numeric',minute:'2-digit'});
    renderOverview();renderBusinesses();renderConversations();renderAlerts();renderSettings();
    if(manual)toast('Dashboard refreshed');
  }catch(e){if(e.message==='unauthorized'){logout();}else toast('Could not load: '+e.message,true);}
}
function delta(today,yday,invert){
  if(!yday)return'<span class="delta">vs yesterday —</span>';
  const diff=today-yday,good=invert?diff<=0:diff>=0;
  return `<span class="${diff===0?'delta':good?'up':'down'}">${diff>0?'▲':diff<0?'▼':'■'} ${Math.abs(diff)} vs yesterday</span>`;
}
function renderOverview(){
  if(!stats)return;
  const d=stats.risk_distribution,total=Math.max(1,d.low+d.medium+d.high+d.critical);
  const distRows=[['Low 0–39',d.low,'#22c55e'],['Medium 40–59',d.medium,'#f5a623'],['High 60–84',d.high,'#fb923c'],['Critical 85+',d.critical,'#f0524f']]
    .map(([l,v,c])=>`<div class="bar-row"><span>${l}</span><div class="bar"><i style="width:${Math.round(v/total*100)}%;background:${c}"></i></div><b>${v}</b></div>`).join('');
  const maxMsgs=Math.max(1,...stats.by_business.map(b=>b.msgs));
  const bizRows=stats.by_business.length?stats.by_business.map(b=>
    `<div class="bar-row"><span>${esc(b.name)}</span><div class="bar"><i style="width:${Math.round(b.msgs/maxMsgs*100)}%"></i></div><b>${b.msgs}</b></div>`).join('')
    :'<div class="empty">No businesses yet.</div>';
  const recent=stats.recent_alerts.length?stats.recent_alerts.map(a=>
    `<div class="row" style="justify-content:space-between;padding:9px 0;border-bottom:1px solid var(--line)">
      <span>${riskBadge(a.risk)} <b>${esc(a.business_name||'')}</b> · ${esc(a.issue||'')}</span>
      <span style="color:var(--muted);font-size:12.5px">${fmtTime(a.created_at)}</span></div>`).join('')
    :'<div class="empty"><div class="big">◎</div>No Radar alerts. Guests are happy.</div>';
  const recentConvs=convs.slice(0,5).map(c=>
    `<div class="guest" onclick="show('conversations');openThread(${c.business_id},'${c.guest_number}')">
      <div class="avatar">${esc((c.business_name||'?')[0])}${c.needs_attention?'<span class="unread"></span>':''}</div>
      <div class="meta"><div class="name">+${esc(c.guest_number)} ${riskBadge(c.latest_risk)}</div>
      <div class="last">${esc(c.business_name||'')} · ${esc(c.last_text)}</div></div>
      <span class="when">${fmtTime(c.last_at)}</span></div>`).join('')
    ||'<div class="empty">No conversations yet. Message your WhatsApp number to test.</div>';
  $('view-overview').innerHTML=`
  <div class="kpis">
    <div class="kpi"><div class="label">Businesses</div><div class="value">${stats.businesses}</div><div class="delta">${stats.ai_on} with AI on</div></div>
    <div class="kpi"><div class="label">Guest messages today</div><div class="value">${stats.messages_today}</div>${delta(stats.messages_today,stats.messages_yesterday)}</div>
    <div class="kpi"><div class="label">AI replies today</div><div class="value">${stats.ai_replies_today}</div><div class="delta">${stats.manual_today} manual replies</div></div>
    <div class="kpi"><div class="label">Radar alerts today</div><div class="value" style="color:${stats.alerts_today?'#fbbf24':'inherit'}">${stats.alerts_today}</div>${delta(stats.alerts_today,stats.alerts_yesterday,true)}</div>
    <div class="kpi"><div class="label">Open alerts</div><div class="value" style="color:${stats.unresolved_alerts?'#f87171':'inherit'}">${stats.unresolved_alerts}</div><div class="delta">waiting for follow-up</div></div>
    <div class="kpi"><div class="label">Avg bad-review risk</div><div class="value">${stats.avg_risk}%</div><div class="delta">${stats.paused_guests} guest(s) AI-paused</div></div>
  </div>
  <div class="cols">
    <div class="card"><h3>Risk distribution today</h3>${distRows}</div>
    <div class="card"><h3>Messages by business today</h3>${bizRows}</div>
  </div>
  <div class="cols">
    <div class="card"><h3>Latest Radar alerts</h3>${recent}
      <div style="margin-top:12px"><button class="btn ghost sm" onclick="show('alerts')">View all alerts</button></div></div>
    <div class="card"><h3>Recent conversations</h3>${recentConvs}</div>
  </div>
  <div class="card"><h3>System health</h3>
    <div class="env-row"><span><span class="dot"></span>Server</span><span class="badge">Online</span></div>
    <div class="env-row"><span>Webhook URL for Meta</span><code>${location.origin}/webhook</code></div>
    <div class="env-row"><span>WhatsApp token</span>${stats.env.WHATSAPP_TOKEN?'<span class="badge">Set</span>':'<span class="badge off">Missing</span>'}</div>
    <div class="env-row"><span>AI engine (Groq)</span>${stats.env.GROQ_API_KEY?'<span class="badge">Connected</span>':'<span class="badge off">Missing key</span>'}</div>
  </div>`;
}
function completeness(b){
  const checks=[b.menu,b.hours,b.manager_number,b.location,b.policies,b.phone_number_id];
  return Math.round(checks.filter(x=>String(x||'').trim()).length/checks.length*100);
}
function renderBusinesses(){
  const type=$('typeFilter')?$('typeFilter').value:'';
  let list=businesses.filter(b=>(!type||b.type===type)&&(!searchQ||(b.name+' '+b.type+' '+b.location).toLowerCase().includes(searchQ)));
  if(!list.length){$('bizList').innerHTML='<div class="card empty"><div class="big">▤</div>No businesses match. Add your first restaurant, café or hotel.</div>';return;}
  $('bizList').innerHTML='<div class="card" style="overflow:auto"><table><tr><th>Business</th><th>Type</th><th>WhatsApp</th><th>Manager alerts</th><th>Profile</th><th>AI</th><th>Owner login</th><th></th></tr>'+
   list.map(b=>{const c=completeness(b);return `<tr>
    <td><b>${esc(b.name)}</b><div style="color:var(--muted);font-size:12.5px">${esc(b.location||'')} ${esc(b.hours?'· '+b.hours:'')}</div></td>
    <td><span class="badge blue">${esc(b.type)}</span></td>
    <td><code>${esc(b.phone_number_id||'—')}</code></td>
    <td>${b.manager_number?'+'+esc(b.manager_number):'<span class="badge amber">not set</span>'}</td>
    <td><div class="progress"><i style="width:${c}%"></i></div><small style="color:var(--muted)">${c}% complete</small></td>
    <td><label class="switch" title="AI on/off"><input type="checkbox" ${b.ai_enabled?'checked':''} onchange="toggleBiz(${b.id},this.checked)"><i></i></label></td>
    <td>${loginCell(b)}</td>
    <td><div class="row"><button class="btn ghost sm" onclick="openBizModal(${b.id})">Edit</button>
    <button class="btn ghost sm" onclick="duplicateBiz(${b.id})">Duplicate</button>
    <button class="btn danger sm" onclick="delBiz(${b.id})">Delete</button></div></td></tr>`;}).join('')+'</table></div>';
}

function loginCell(b){
  const l=b.login;
  if(!l)return `<span class="badge amber">no login yet</span>
    <div class="row" style="margin-top:6px"><button class="btn sm" onclick="genLogin(${b.id},false)">Generate login</button>
    <button class="btn ghost sm" onclick="customLogin(${b.id})">Custom…</button></div>`;
  return `<b>${esc(l.username)}</b> ${l.is_active?'<span class="badge">active</span>':'<span class="badge off">disabled</span>'}
    <div style="color:var(--muted);font-size:12.5px">Last login: ${l.last_login?fmtTime(l.last_login):'never'}</div>
    <div class="row" style="margin-top:6px">
    <button class="btn ghost sm" onclick="genLogin(${b.id},true)">Reset password</button>
    <button class="btn ghost sm" onclick="customLogin(${b.id})">Custom…</button>
    <button class="btn ${l.is_active?'danger':'ghost'} sm" onclick="toggleLogin(${b.id},${l.is_active?0:1})">${l.is_active?'Disable':'Enable'}</button></div>`;
}
function showCreds(d){
  const url=location.origin+'/portal';
  $('modalRoot').innerHTML=`<div class="overlay"><div class="modal" role="dialog" aria-modal="true" style="max-width:480px">
    <h2>Owner login for ${esc(d.business_name)}</h2>
    <p style="color:#fbbf24"><b>Copy these now — the password is shown only once and cannot be seen again.</b></p>
    <label>Portal URL</label><div class="row"><input readonly id="credUrl" value="${esc(url)}">
      <button class="btn ghost sm" onclick="copyVal('credUrl')">Copy</button></div>
    <label style="margin-top:12px">Username</label><div class="row"><input readonly id="credUser" value="${esc(d.username)}">
      <button class="btn ghost sm" onclick="copyVal('credUser')">Copy</button></div>
    <label style="margin-top:12px">Password</label><div class="row"><input readonly id="credPass" value="${esc(d.password)}">
      <button class="btn ghost sm" onclick="copyVal('credPass')">Copy</button></div>
    <p style="color:var(--muted)">Share these with the business owner. They log in at the portal URL and see only their own business.</p>
    <div class="row" style="justify-content:flex-end;margin-top:16px">
      <button class="btn" onclick="closeModal()">Done — I copied them</button></div>
  </div></div>`;
}
function copyVal(id){const el=$(id);el.select();
  if(navigator.clipboard)navigator.clipboard.writeText(el.value);
  else document.execCommand('copy');toast('Copied');}
async function genLogin(id,reset){
  if(reset&&!await confirmDialog('Reset owner password?','The owner\'s current password will stop working immediately. A new password will be shown once.','Reset password'))return;
  try{const d=await api('/admin/api/businesses/login/'+(reset?'reset':'generate'),
    {method:'POST',body:JSON.stringify({business_id:id})});
    showCreds(d);loadAll();}
  catch(e){toast(e.message,true);}
}
function customLogin(id){
  const b=businesses.find(x=>x.id===id);
  $('modalRoot').innerHTML=`<div class="overlay"><div class="modal" role="dialog" aria-modal="true" style="max-width:440px">
    <h2>Custom owner login</h2><p style="color:var(--muted)">${esc(b?b.name:'')} — leave blank to auto-generate.</p>
    <label>Username (optional)</label><input id="cl_user" value="${esc(b&&b.login?b.login.username:'')}" placeholder="e.g. karachi-darbar">
    <label style="margin-top:12px">Password (optional, min 8 chars)</label><input id="cl_pass" placeholder="Leave blank to auto-generate">
    <div class="row" style="justify-content:flex-end;margin-top:18px">
      <button class="btn ghost" onclick="closeModal()">Cancel</button>
      <button class="btn" onclick="saveCustomLogin(${id})">Save login</button></div>
  </div></div>`;
}
async function saveCustomLogin(id){
  const body={business_id:id,username:$('cl_user').value.trim(),password:$('cl_pass').value.trim()};
  try{const d=await api('/admin/api/businesses/login/generate',{method:'POST',body:JSON.stringify(body)});
    showCreds(d);loadAll();}
  catch(e){toast(e.message,true);}
}
async function toggleLogin(id,active){
  try{await api('/admin/api/businesses/login/toggle',{method:'POST',body:JSON.stringify({business_id:id,is_active:!!active})});
    toast(active?'Owner login enabled':'Owner login disabled');loadAll();}
  catch(e){toast(e.message,true);}
}
async function toggleBiz(id,on){
  try{await api('/admin/api/businesses/toggle',{method:'POST',body:JSON.stringify({id,ai_enabled:on})});
  toast(on?'AI turned on':'AI turned off');loadAll();}catch(e){toast(e.message,true);}
}
async function duplicateBiz(id){
  try{await api('/admin/api/businesses/duplicate',{method:'POST',body:JSON.stringify({id})});
  toast('Business duplicated — edit its WhatsApp Phone Number ID');loadAll();}catch(e){toast(e.message,true);}
}
function confirmDialog(title,body,actionLabel){
  return new Promise(res=>{
    $('modalRoot').innerHTML=`<div class="overlay"><div class="modal" role="dialog" aria-modal="true" style="max-width:440px">
      <h2>${esc(title)}</h2><p style="color:var(--muted)">${esc(body)}</p>
      <div class="row" style="justify-content:flex-end;margin-top:18px">
      <button class="btn ghost" id="cfNo">Cancel</button><button class="btn danger" id="cfYes">${esc(actionLabel)}</button></div></div></div>`;
    $('cfNo').onclick=()=>{$('modalRoot').innerHTML='';res(false);};
    $('cfYes').onclick=()=>{$('modalRoot').innerHTML='';res(true);};
  });
}
async function delBiz(id){
  const b=businesses.find(x=>x.id===id);
  if(!await confirmDialog('Delete business?',`“${b?b.name:''}” and its AI profile will be removed. Guest message history stays in the database.`,'Delete'))return;
  try{await api('/admin/api/businesses/delete',{method:'POST',body:JSON.stringify({id})});toast('Business deleted');loadAll();}
  catch(e){toast(e.message,true);}
}
function openBizModal(id){
  const b=id?businesses.find(x=>x.id===id):{type:'restaurant',tone:'warm and friendly',ai_enabled:1};
  $('modalRoot').innerHTML=`<div class="overlay"><div class="modal" role="dialog" aria-modal="true">
    <div class="row" style="justify-content:space-between"><h2>${id?'Edit':'Add'} business</h2>
    <button class="btn ghost sm" onclick="closeModal()">✕ Close</button></div>
    <p style="color:var(--muted);margin:0">The AI replies as this business, using exactly this profile.</p>
    <input type="hidden" id="f_id" value="${id||''}">
    <div class="section"><h4>Basic</h4><div class="grid2">
      <div><label>Business name *</label><input id="f_name" value="${esc(b.name||'')}" placeholder="e.g. Karachi Darbar"></div>
      <div><label>Type</label><select id="f_type">${['restaurant','cafe','hotel'].map(t=>`<option ${b.type===t?'selected':''}>${t}</option>`).join('')}</select></div>
      <div><label>Location</label><input id="f_location" value="${esc(b.location||'')}" placeholder="Al Barsha, Dubai"></div>
      <div><label>Hours</label><input id="f_hours" value="${esc(b.hours||'')}" placeholder="11am–11pm daily"></div>
    </div></div>
    <div class="section"><h4>WhatsApp</h4><div class="grid2">
      <div><label>Phone Number ID (from Meta)</label><input id="f_phone_number_id" value="${esc(b.phone_number_id||'')}"></div>
      <div><label>Manager number for Radar alerts</label><input id="f_manager_number" value="${esc(b.manager_number||'')}" placeholder="9715…"></div>
    </div></div>
    <div class="section"><h4>Menu &amp; policies</h4>
      <label>Menu / services with prices</label><textarea id="f_menu" rows="3" placeholder="Biryani AED 45, Butter Chicken AED 52…">${esc(b.menu||'')}</textarea>
      <label style="margin-top:10px">Policies / offers</label><textarea id="f_policies" rows="2" placeholder="Delivery AED 10, free above AED 100…">${esc(b.policies||'')}</textarea>
      <label style="margin-top:10px">Custom quick replies (one per line)</label><textarea id="f_quick_replies" rows="2" placeholder="Your table is ready!">${esc(b.quick_replies||'')}</textarea>
    </div>
    <div class="section"><h4>AI tone</h4><div class="grid2">
      <div><label>Tone of voice</label><input id="f_tone" value="${esc(b.tone||'warm and friendly')}"></div>
      <div><label>AI enabled</label><select id="f_ai_enabled"><option value="1" ${b.ai_enabled?'selected':''}>On</option><option value="0" ${b.ai_enabled?'':'selected'}>Off</option></select></div>
    </div></div>
    <div class="row" style="justify-content:flex-end;margin-top:22px">
      <button class="btn ghost" onclick="closeModal()">Cancel</button>
      <button class="btn" onclick="saveBusiness()">Save business</button></div>
  </div></div>`;
  $('f_name').focus();
}
function closeModal(){$('modalRoot').innerHTML='';}
async function saveBusiness(){
  const d={};['name','type','phone_number_id','manager_number','menu','hours','location','policies','tone','quick_replies']
    .forEach(f=>d[f]=$('f_'+f).value.trim());
  if(!d.name){toast('Business name is required',true);return;}
  d.ai_enabled=$('f_ai_enabled').value==='1';
  const id=$('f_id').value;
  try{
    if(id){d.id=+id;await api('/admin/api/businesses/update',{method:'POST',body:JSON.stringify(d)});}
    else await api('/admin/api/businesses',{method:'POST',body:JSON.stringify(d)});
    closeModal();toast('Business saved');loadAll();
  }catch(e){toast('Save failed: '+e.message,true);}
}
function renderConversations(){
  const rf=$('riskFilter')?$('riskFilter').value:'';
  let list=convs.filter(c=>{
    if(searchQ&&!(c.guest_number+' '+(c.business_name||'')+' '+c.last_text+' '+(c.latest_issue||'')).toLowerCase().includes(searchQ))return false;
    if(rf==='high'&&(c.max_risk||0)<60)return false;
    if(rf==='attention'&&!c.needs_attention)return false;
    if(rf==='paused'&&!c.paused)return false;
    return true;});
  const _html=list.length?list.map(c=>`
    <div class="guest ${current&&current.bid===c.business_id&&current.guest===c.guest_number?'sel':''}" tabindex="0"
      onclick="openThread(${c.business_id},'${c.guest_number}')" onkeydown="if(event.key==='Enter')openThread(${c.business_id},'${c.guest_number}')">
      <div class="avatar">${esc((c.business_name||'?')[0].toUpperCase())}${c.needs_attention?'<span class="unread"></span>':''}</div>
      <div class="meta"><div class="name">${c.vip?'⭐ ':''}${c.guest_name?esc(c.guest_name)+' · ':''}+${esc(c.guest_number)} ${riskBadge(c.latest_risk)} ${c.unread?`<span class="badge red">${c.unread} new</span>`:''} ${c.paused?'<span class="badge off">AI paused</span>':''}</div>
      <div class="last">${window.RT&&RT.typingFor===c.guest_number?'<span class="typingDots"><i></i><i></i><i></i></span>AI typing…':esc(c.business_name||'')+' · '+(c.last_role==='user'?'':c.last_role==='manual'?'You: ':'AI: ')+esc(c.last_text)}</div></div>
      <span class="when">${fmtTime(c.last_at)}</span></div>`).join('')
    :'<div class="empty"><div class="big">💬</div>No conversations match.</div>';
  const _el=$('convList');if(!_el||_el.dataset.sig===_html)return;
  const _st=_el.scrollTop,_pst=_el.parentElement?_el.parentElement.scrollTop:0;
  _el.dataset.sig=_html;_el.innerHTML=_html;
  _el.scrollTop=_st;if(_el.parentElement)_el.parentElement.scrollTop=_pst;
}
async function openThread(bid,guest){
  const c=convs.find(x=>x.business_id===bid&&x.guest_number===guest)||{};
  const sameGuest=current&&current.bid===bid&&current.guest===guest;
  current={bid,guest,paused:!!c.paused};
  const seq=rtBeginThread(bid,guest);
  RT.manualNote=!!c.paused;
  $('threadEmpty').classList.add('hidden');$('threadWrap').classList.remove('hidden');
  $('threadTitle').textContent='Guest +'+guest;
  $('guestInfo').innerHTML=`${esc(c.business_name||'')} · ${c.msg_count||0} messages · latest ${riskBadge(c.latest_risk)} ${c.latest_issue?'· issue: '+esc(c.latest_issue):''}`;
  $('pauseBtn').textContent=current.paused?'▶ Resume AI':'⏸ Pause AI 24h';
  renderConversations();
  rtRenderThread(); /* show anything already known instantly, never blank-wipe */
  try{
    const rows=await api(`/admin/api/thread?business_id=${bid}&guest=${encodeURIComponent(guest)}`);
    rtMergeRows(bid,guest,rows,seq); /* merge; stale response ignored */
  }catch(e){toast('Could not load thread: '+e.message,true);}
}
const QUICK={apology:"We're very sorry about this experience. Thank you for telling us — our manager is looking into it right now and we will make it right.",
booking:"✅ Your booking is confirmed. We look forward to welcoming you. If anything changes, just message us here.",
thanks:"Thank you so much for visiting us! We hope to see you again soon. 💚",
manager:"Our manager will personally call you shortly to resolve this. Thank you for your patience."};
function quickReply(k){$('manualText').value=QUICK[k];$('manualText').focus();}
let _sendingManual=false;
async function manualReply(retryText,retryTempId){
  if(!current)return;
  const box=$('manualText');
  const text=(retryText!=null?retryText:box.value).trim();
  if(!text)return;
  if(retryText==null){if(_sendingManual&&box.value.trim()===text)return;box.value='';box.focus();}
  _sendingManual=true;
  const {bid,guest}=current;
  const ok=await rtOptimisticSend(bid,guest,text,
    t=>api('/admin/api/reply',{method:'POST',body:JSON.stringify({business_id:bid,guest,text:t})}),
    retryTempId);
  _sendingManual=false;
  if(ok){toast('Manual reply sent');window.rtAdapter.softRefresh();}
}
async function togglePause(){
  if(!current)return;
  try{
    await api(current.paused?'/admin/api/resume':'/admin/api/pause',
      {method:'POST',body:JSON.stringify({business_id:current.bid,guest:current.guest,hours:24})});
    current.paused=!current.paused;
    $('pauseBtn').textContent=current.paused?'▶ Resume AI':'⏸ Pause AI 24h';
    rtPauseNote(current.paused);
    toast(current.paused?'AI paused 24h — Radar still monitoring':'AI resumed for this guest');
    window.rtAdapter.softRefresh();
  }catch(e){toast(e.message,true);}
}
function renderAlerts(){
  const f=$('alertFilter')?$('alertFilter').value:'';
  let list=alerts.filter(a=>{
    if(searchQ&&!((a.business_name||'')+' '+a.guest_number+' '+(a.issue||'')+' '+(a.guest_words||'')).toLowerCase().includes(searchQ))return false;
    if(f==='critical'&&a.severity!=='critical')return false;
    if(f==='high'&&a.severity!=='high')return false;
    if(f==='open'&&a.resolved)return false;
    if(f==='resolved'&&!a.resolved)return false;
    return true;});
  $('alertList').innerHTML=list.length?list.map(a=>`
    <div class="alert-card ${a.severity} ${a.resolved?'resolved':''}">
      <div class="row" style="justify-content:space-between">
        <span>${riskBadge(a.risk)} <span class="badge ${a.severity==='critical'?'red':'amber'}">${a.severity.toUpperCase()}</span>
        <b>${esc(a.business_name||'')}</b> · guest +${esc(a.guest_number)}</span>
        <span style="color:var(--muted);font-size:12.5px">${fmtTime(a.created_at)}${a.resolved?' · resolved':''}</span></div>
      <div style="margin-top:8px"><b>Issue:</b> ${esc(a.issue||'Not specified')}</div>
      ${a.guest_words?`<blockquote>“${esc(a.guest_words)}”</blockquote>`:''}
      ${a.manual_mode?'<div><span class="badge off">⏸ Manual mode — Radar caught this</span></div>':''}
      <div style="color:var(--muted)"><b>${a.role==='user'?'Guest message':'AI replied'}:</b> ${esc(a.text)}</div>
      <div class="row" style="margin-top:12px">
        <button class="btn ghost sm" onclick="show('conversations');openThread(${a.business_id},'${a.guest_number}')">Open conversation</button>
        <button class="btn ${a.resolved?'ghost':'sm'} sm" onclick="resolveAlert(${a.id},${a.resolved?1:0})">${a.resolved?'↩ Reopen':'✓ Mark resolved'}</button>
      </div></div>`).join('')
    :'<div class="card empty"><div class="big">◎</div>No Radar alerts match. Service is under control.</div>';
}
async function resolveAlert(id,undo){
  try{await api('/admin/api/alerts/resolve',{method:'POST',body:JSON.stringify({id,undo:!!undo})});
  toast(undo?'Alert reopened':'Alert marked resolved');loadAll();}catch(e){toast(e.message,true);}
}
function renderSettings(){
  if(!stats)return;
  const env=stats.env;
  const envRow=(label,set,note)=>`<div class="env-row"><span><b>${label}</b><div style="color:var(--muted);font-size:12.5px">${note}</div></span>
    ${set?'<span class="badge">Set</span>':'<span class="badge off">Missing</span>'}</div>`;
  $('view-settings').innerHTML=`
  <div class="cols">
    <div class="card"><h3>Connection</h3>
      <div class="env-row"><span>Webhook URL (paste in Meta)</span><code>${location.origin}/webhook</code></div>
      <div class="env-row"><span>Admin panel</span><code>${location.origin}/admin</code></div>
      <div class="env-row"><span>Verify token</span><span style="color:var(--muted)">set in Meta + Render (VERIFY_TOKEN)</span></div>
      <div id="settingsTokenHealth"><div class="env-row"><span>WhatsApp token health</span><span class="badge grey">Checking…</span></div></div>
      <p style="color:var(--muted)">In Meta app → WhatsApp → Configuration, subscribe the <b>messages</b> field to this webhook.</p>
    </div>
    <div class="card"><h3>Real-time sync diagnostics</h3><div id="rtDiag">Loading…</div></div>
    <div class="card"><h3>Environment checklist</h3>
      ${envRow('WHATSAPP_TOKEN',env.WHATSAPP_TOKEN,'Meta access token — secret, never shown here')}
      ${envRow('GROQ_API_KEY',env.GROQ_API_KEY,'AI engine key — secret, never shown here')}
      ${envRow('ADMIN_PASSWORD',env.ADMIN_PASSWORD,'Custom admin password set in Render')}
      ${envRow('VERIFY_TOKEN',env.VERIFY_TOKEN,'Webhook verification token')}
      ${envRow('PHONE_NUMBER_ID',env.PHONE_NUMBER_ID,'Seed/demo business number ID')}
    </div>
  </div>
  <div class="cols">
    <div class="card"><h3>Export data</h3>
      <p style="color:var(--muted)">Download your business profiles and guest conversations for backup or reporting.</p>
      <div class="row">
        <button class="btn ghost" onclick="downloadExport('businesses','json')">Businesses JSON</button>
        <button class="btn ghost" onclick="downloadExport('businesses','csv')">Businesses CSV</button>
        <button class="btn ghost" onclick="downloadExport('conversations','json')">Conversations JSON</button>
        <button class="btn ghost" onclick="downloadExport('conversations','csv')">Conversations CSV</button>
      </div></div>
    <div class="card"><h3>Security &amp; danger zone</h3>
      <p style="color:var(--muted)">Admin password is controlled by the <code>ADMIN_PASSWORD</code> environment variable in Render — change it there and redeploy. Never share WhatsApp or Groq keys in chat.</p>
      <p style="color:var(--muted)">On Render free tier, the database resets on redeploy/restart. Before onboarding paying customers, move to persistent storage so profiles and history are permanent.</p>
    </div>
  </div>`;
  api('/admin/api/settings').then(d=>{const h=d.token_health||{};const el=$('settingsTokenHealth');if(!el)return;
    el.innerHTML='<div class="env-row"><span><b>WhatsApp token health</b><div style="color:var(--muted);font-size:12.5px">'+
      (h.status==='invalid'?esc(h.error_message||'Token invalid')+' — '+esc(h.fix_steps||''):
       h.status==='ok'?'Meta accepted the token':'Not checked yet')+'</div></span>'+
      (h.status==='ok'?'<span class="badge">Valid</span>':h.status==='invalid'?'<span class="badge off">Expired / invalid</span>':'<span class="badge grey">Unknown</span>')+'</div>';
    if(window.rtTokenBanner)rtTokenBanner(h);}).catch(()=>{});
  if(window.rtRenderDiag)rtRenderDiag();
}
async function downloadExport(kind,fmt){
  try{
    const r=await fetch(`/admin/api/export?kind=${kind}&format=${fmt}`,{headers:{'X-Admin-Password':PW}});
    if(!r.ok)throw new Error('HTTP '+r.status);
    const blob=await r.blob(),a=document.createElement('a');
    a.href=URL.createObjectURL(blob);a.download=`servewisely-${kind}.${fmt}`;a.click();
    URL.revokeObjectURL(a.href);toast('Export downloaded');
  }catch(e){toast('Export failed: '+e.message,true);}
}
document.addEventListener('keydown',e=>{if(e.key==='Escape')closeModal();});
setInterval(()=>{
  if($('shell').classList.contains('hidden'))return;
  const tag=document.activeElement&&document.activeElement.tagName;
  if(tag==='INPUT'||tag==='TEXTAREA'||tag==='SELECT')return;
  if(window.RT&&RT.connected)return;
  if(!$('modalRoot').innerHTML)loadAll();
},30000);
if(PW){api('/admin/api/stats').then(enter).catch(()=>{});}

/* ===== ServeWisely v5 real-time engine (SSE + notifications) ===== */
const RT={es:null,connected:false,retry:1000,poll:null,sound:localStorage.getItem('sw_sound')!=='0',
  audio:null,baseTitle:document.title,seen:new Set(),typing:false,analyzing:false,manualNote:false,
  refreshSeq:0,lastSync:null,lastEvent:null,lastPoll:null,lastError:'',inited:false,typingFor:null,typingTimer:null,analyzingTimer:null,mode:'connecting',unreadFrom:null,renderSig:'',lastMergeChanged:false,lastListSig:'',lastListRender:0,lastBadgeN:null,diagAt:0,thread:{key:null,msgs:new Map(),seq:0}};
function rtEl(id){return document.getElementById(id);}
function rtControls(){
  if(rtEl('rtBar'))return;
  const bar=document.createElement('span');bar.id='rtBar';bar.style.cssText='display:inline-flex;gap:8px;align-items:center;margin-left:8px';
  bar.innerHTML='<span id="rtLive" class="badge grey" title="Real-time connection">● Connecting…</span>'+
   '<span id="rtSync" style="color:var(--muted,#93a4c4);font-size:12px"></span>'+
   '<span id="rtWarn" style="color:#f87171;font-size:12px;font-weight:700"></span>'+
   '<button class="btn ghost sm" id="rtRefresh" title="Refresh now">↻</button>'+
   '<button class="btn ghost sm" id="rtBell" title="Enable browser notifications">🔔 Notify</button>'+
   '<button class="btn ghost sm" id="rtSound" title="Toggle sound alerts">'+(RT.sound?'🔊':'🔇')+'</button>';
  rtInjectLayout();
  const main=document.querySelector('main');
  if(main&&!rtEl('tokenBanner')){const b=document.createElement('div');b.id='tokenBanner';
    b.className='hidden';b.style.cssText='background:#4a1719;border:1px solid #f0524f;color:#fecaca;'+
    'padding:14px 16px;border-radius:13px;margin:0 0 16px;line-height:1.55';
    main.insertBefore(b,main.children[1]||null);}
  const host=document.querySelector('.topbar');if(host)host.appendChild(bar);
  else document.body.appendChild(bar);
  rtEl('rtRefresh').onclick=()=>{rtPollThread(true);window.rtAdapter.softRefresh();toast('Refreshed');};
  rtEl('rtBell').onclick=rtAskNotify;
  rtEl('rtSound').onclick=()=>{RT.sound=!RT.sound;localStorage.setItem('sw_sound',RT.sound?'1':'0');
    rtEl('rtSound').textContent=RT.sound?'🔊':'🔇';if(RT.sound)rtBeep(false);};
  if('Notification' in window&&Notification.permission==='granted')rtEl('rtBell').textContent='🔔 On';
  document.addEventListener('keydown',e=>{
    if(e.key==='/'&&!/INPUT|TEXTAREA|SELECT/.test(document.activeElement.tagName)){
      e.preventDefault();const s=rtEl(window.rtAdapter.searchId);if(s)s.focus();}
    if(e.key==='Escape'){const m=rtEl('modalRoot');if(m)m.innerHTML='';rtHideSearch();}
  });
  const si=rtEl(window.rtAdapter.searchId);
  if(si){let deb;si.addEventListener('input',()=>{clearTimeout(deb);
    deb=setTimeout(()=>rtSearch(si.value.trim()),350);});}
}

function rtInjectLayout(){
  if(rtEl('rtLayoutCss'))return;
  const st=document.createElement('style');st.id='rtLayoutCss';st.textContent=`
  main{max-width:1560px!important}
  .chat-layout,.chatwrap{display:grid!important;grid-template-columns:320px minmax(0,1fr) 302px!important;
    gap:14px!important;align-items:stretch!important;height:calc(100dvh - 205px);min-height:540px}
  .chat-layout.no-details,.chatwrap.no-details{grid-template-columns:320px minmax(0,1fr)!important}
  .chat-layout>.card,.chatwrap>.card{height:100%;overflow:auto;margin:0!important}
  #threadCard{display:flex;flex-direction:column;overflow:hidden;padding:0!important}
  #threadCard>.row:first-child,#threadWrap>.row:first-child{padding:14px 18px;border-bottom:1px solid var(--line);
    background:rgba(17,26,46,.96);position:sticky;top:0;z-index:3}
  #threadWrap{display:flex;flex-direction:column;height:100%;min-height:0}
  .thread{flex:1;min-height:0!important;max-height:none!important;overflow:auto;padding:20px 22px!important;
    border-radius:0!important;scroll-behavior:smooth}
  .bubble{max-width:min(72%,720px);font-size:15.5px;padding:11px 15px;
    box-shadow:0 4px 16px rgba(0,0,0,.22);position:relative}
  @keyframes bubbleIn{from{opacity:0;transform:translateY(7px) scale(.98)}}
  .bubble.rt-new{animation:bubbleIn .22s ease}
  .typingDots{display:inline-flex;gap:4px;vertical-align:middle;margin-right:7px}
  .typingDots i{width:7px;height:7px;border-radius:50%;background:var(--teal,#14d3a2);animation:tdot 1.1s infinite}
  .typingDots i:nth-child(2){animation-delay:.18s}.typingDots i:nth-child(3){animation-delay:.36s}
  @keyframes tdot{0%,60%,100%{transform:translateY(0);opacity:.45}30%{transform:translateY(-4px);opacity:1}}
  .bubble .copyBtn{opacity:0;background:none;border:0;color:inherit;cursor:pointer;padding:0 0 0 7px}
  .bubble:hover .copyBtn{opacity:.75}
  .date-sep,.unread-sep{clear:both;text-align:center;margin:16px auto 10px;width:max-content;max-width:90%;
    background:#1e2c47;color:#c7d5f2;border-radius:99px;padding:4px 13px;font-size:12px;font-weight:700}
  .unread-sep{background:#4a1719;color:#fecaca}
  .quick{padding:8px 16px 0;margin:0!important}
  #threadCard textarea{margin:0 16px;width:calc(100% - 32px)}
  #threadCard .row:has(>textarea){padding:10px 16px 6px;background:rgba(17,26,46,.97);
    border-top:1px solid var(--line);position:sticky;bottom:0;z-index:3}
  #threadCard .row:has(>textarea) textarea{margin:0;width:auto}
  #guestDetailsCard{padding:18px}
  #guestDetailsCard .grid2{grid-template-columns:1fr}
  #scrollBottomBtn{position:absolute;right:18px;bottom:118px;z-index:5;border-radius:99px;
    box-shadow:0 12px 30px rgba(0,0,0,.45)}
  @media(max-width:1180px){
    .chat-layout,.chatwrap{grid-template-columns:290px minmax(0,1fr)!important}
    #guestDetailsCard{position:fixed;top:0;right:0;bottom:0;width:min(360px,92vw);height:100dvh!important;
      z-index:80;transform:translateX(105%);transition:transform .25s;border-radius:0}
    #guestDetailsCard.open{transform:none;box-shadow:-24px 0 60px rgba(0,0,0,.55)}}
  @media(max-width:820px){
    .chat-layout,.chatwrap{grid-template-columns:1fr!important;height:auto;min-height:0}
    .chat-layout>.card:first-child,.chatwrap>.card:first-child{max-height:30dvh}
    #threadCard{height:calc(100dvh - 235px);min-height:460px}
    .bubble{max-width:88%}.thread{padding:16px 13px!important}}`;
  document.head.appendChild(st);
}
function rtTokenBanner(h){
  const b=rtEl('tokenBanner');if(!b)return;
  if(h&&h.status==='invalid'){
    b.innerHTML='<b>⚠ WhatsApp token expired / invalid</b> — AI replies are NOT reaching guests on WhatsApp.'+
      (h.error_message?'<div style="opacity:.9;margin-top:4px">'+esc(h.error_message)+
      (h.error_code?' (code '+esc(h.error_code)+')':'')+'</div>':'')+
      '<div style="margin-top:6px">'+esc(h.fix_steps||'Generate a fresh token in Meta, update WHATSAPP_TOKEN in Render Environment, then redeploy. Temporary Meta tokens expire after 24 hours.')+'</div>';
    b.classList.remove('hidden');
  }else b.classList.add('hidden');
}
async function rtCheckToken(){
  try{const h=await api(window.rtAdapter.apiBase+'/token-health');rtTokenBanner(h);return h;}
  catch(_){return null;}
}
function rtMarkSync(){
  RT.lastSync=new Date();RT.lastError='';const el=rtEl('rtSync');
  const txt='synced '+RT.lastSync.toLocaleTimeString([],{hour:'numeric',minute:'2-digit',second:'2-digit'});
  if(el&&el.textContent!==txt)el.textContent=txt; /* text-only update, no layout blink */
  const w=rtEl('rtWarn');if(w&&w.textContent)w.textContent='';
  if(Date.now()-RT.diagAt>10000)rtRenderDiag();
}
function rtSyncWarn(msg){
  RT.lastError=msg;console.error('[ServeWisely RT]',msg);
  const w=rtEl('rtWarn');if(w)w.textContent='⚠ '+msg;
  rtRenderDiag();
}
function rtDiagHtml(){
  const t=d=>d?d.toLocaleTimeString([],{hour:'numeric',minute:'2-digit',second:'2-digit'}):'never';
  const sess=(window.rtAdapter&&window.rtAdapter.token())?'valid (signed in)':'missing — log in again';
  return '<div class="env-row"><span>Connection mode</span><b>'+(RT.connected?'● Live (SSE)':'● Polling (2.5s)')+'</b></div>'+
   '<div class="env-row"><span>Last live event</span><span>'+t(RT.lastEvent)+'</span></div>'+
   '<div class="env-row"><span>Last poll / sync</span><span>'+t(RT.lastPoll||RT.lastSync)+'</span></div>'+
   '<div class="env-row"><span>Session</span><span>'+sess+'</span></div>'+
   '<div class="env-row"><span>WhatsApp token</span><span id="rtDiagToken">checking…</span></div>'+
   (RT.lastError?'<div class="env-row"><span style="color:#f87171">Last sync error</span><span style="color:#f87171">'+esc(RT.lastError)+'</span></div>':'')+
   '<button class="btn ghost sm" onclick="rtPollThread(true);window.rtAdapter.softRefresh();rtCheckToken();toast(\'Sync check sent\')">↻ Run sync check</button>';
}
function rtRenderDiag(){
  const el=rtEl('rtDiag');if(!el)return;
  RT.diagAt=Date.now();
  const html=rtDiagHtml();
  if(el.dataset.sig===html)return; /* unchanged diagnostics: no redraw */
  el.dataset.sig=html;
  el.innerHTML=html;
  const tk=rtEl('rtDiagToken');
  if(tk)rtCheckToken().then(h=>{const e2=rtEl('rtDiagToken');if(e2)e2.textContent=
    !h?'unknown':h.status==='ok'?'Valid ✓':h.status==='invalid'?'Expired / invalid ⚠':'Not checked yet';});
}
async function rtPollThread(force){
  const a=window.rtAdapter;if(!a||!a.currentKey)return;
  if(document.hidden&&!force)return;
  const [bid,guest]=a.currentKey();if(!guest)return;
  const ids=[...RT.thread.msgs.keys()].filter(x=>typeof x==='number');
  const since=ids.length?Math.max(0,Math.max(...ids)-8):0;
  try{
    const rows=await api(a.apiBase+'/thread?guest='+encodeURIComponent(guest)+
      '&since_id='+since+(a.isAdmin?'&business_id='+bid:''));
    RT.lastPoll=new Date();
    if(rtMergeRows(bid,guest,rows,null))rtMarkSync();
    else rtSyncWarn('sync merge mismatch — reopen the chat');
  }catch(e){RT.lastPoll=new Date();rtSyncWarn('sync failed: '+(e.message||e));}
}

function rtSetStatus(on){
  if(RT.connected===on&&RT.mode===(on?'live':'polling')&&rtEl('rtLive'))return;
  RT.connected=on;RT.mode=on?'live':'polling';const el=rtEl('rtLive');if(!el)return;
  el.textContent=on?'● Live (SSE)':'● Polling (3s)';el.className='badge '+(on?'':'amber');
  el.title=on?'Real-time stream connected; polling backup also on':'Live stream reconnecting; polling every 3 seconds';
  const ls=rtEl('liveStatus');if(ls)ls.textContent=on?'Live · real-time connected':'Polling backup · reconnecting…';
}
function rtConnect(){
  const tok=window.rtAdapter.token();if(!tok)return;
  if(RT.es)RT.es.close();
  const es=new EventSource('/api/events?token='+encodeURIComponent(tok));RT.es=es;
  es.addEventListener('connected',()=>{RT.retry=1000;rtSetStatus(true);rtMarkSync();rtPollThread(true);});
  ['guest_message','ai_typing','ai_reply','ai_error','radar_alert','manual_reply',
   'pause_changed','alert_resolved','business_updated','guest_updated','risk_update','radar_analyzing',
   'delivery_update','token_health','manager_alert_failed'].forEach(t=>
    es.addEventListener(t,e=>{try{rtHandle(JSON.parse(e.data));}catch(err){console.error('[ServeWisely RT] event error',t,err);}}));
  es.onerror=()=>{rtSetStatus(false);es.close();rtStartPoll();rtCheckToken();
    setTimeout(()=>{if(window.rtAdapter.token())rtConnect();},RT.retry);
    RT.retry=Math.min(RT.retry*2,15000);};
}
function rtStartPoll(){
  /* Always-on polling backup: even if SSE silently dies behind a proxy,
     the open thread syncs every 3s and lists/unread every 5s. */
  if(RT.poll)return;
  let tick=0;
  RT.poll=setInterval(()=>{if(document.hidden)return;tick++;
    rtPollThread();if(tick%2===0)window.rtAdapter.softRefresh();},2500);
}
function rtStopPoll(){/* polling is a permanent safety net in v7 */}
function rtInit(){
  if(RT.inited){rtConnect();rtStartPoll();rtPollThread(true);return;}
  RT.inited=true;
  rtControls();rtConnect();rtStartPoll();rtCheckToken();
  window.rtAdapter.updateBadges();
  document.addEventListener('visibilitychange',()=>{if(!document.hidden){rtPollThread(true);
    window.rtAdapter.softRefresh();}});
  window.addEventListener('focus',()=>rtPollThread(true));
  window.addEventListener('online',()=>{rtConnect();rtPollThread(true);});}
function rtAskNotify(){
  if(!('Notification' in window)){toast('Browser notifications not supported here',true);return;}
  Notification.requestPermission().then(p=>{
    rtEl('rtBell').textContent=p==='granted'?'🔔 On':'🔔 Notify';
    toast(p==='granted'?'Notifications enabled 🔔':'Notifications not allowed — check browser site settings',p!=='granted');
    if(p==='granted')rtNotify('ServeWisely','You will now get guest message and Radar alerts here.',null);
  });
}
function rtNotify(title,body,openFn){
  if(!('Notification' in window)||Notification.permission!=='granted')return;
  try{const n=new Notification(title,{body,tag:'servewisely-'+title});
    n.onclick=()=>{window.focus();if(openFn)openFn();n.close();};}catch(_){}
}
function rtBeep(urgent){
  if(!RT.sound)return;
  try{RT.audio=RT.audio||new(window.AudioContext||window.webkitAudioContext)();
    const ctx=RT.audio;if(ctx.state==='suspended')ctx.resume();
    const notes=urgent?[880,880,1174]:[784,1046];
    notes.forEach((f,i)=>{const o=ctx.createOscillator(),g=ctx.createGain();
      o.frequency.value=f;o.type='sine';g.gain.setValueAtTime(.12,ctx.currentTime+i*.16);
      g.gain.exponentialRampToValueAtTime(.001,ctx.currentTime+i*.16+.22);
      o.connect(g).connect(ctx.destination);o.start(ctx.currentTime+i*.16);
      o.stop(ctx.currentTime+i*.16+.24);});
  }catch(_){}
}
function rtToast(title,body,openFn,urgent){
  let wrap=rtEl('rtToasts');
  if(!wrap){wrap=document.createElement('div');wrap.id='rtToasts';
    wrap.style.cssText='position:fixed;top:18px;right:18px;z-index:200;display:flex;flex-direction:column;gap:10px;max-width:min(360px,92vw)';
    document.body.appendChild(wrap);}
  const t=document.createElement('div');
  t.style.cssText='background:'+(urgent?'#4a1719':'#0d2b22')+';border:1px solid '+(urgent?'#f0524f':'#14d3a2')+
    ';color:#fff;padding:13px 15px;border-radius:13px;cursor:pointer;box-shadow:0 16px 44px rgba(0,0,0,.5);animation:in .25s';
  t.innerHTML='<b>'+esc(title)+'</b><div style="opacity:.88;font-size:13.5px;margin-top:3px">'+esc(body)+'</div>';
  t.onclick=()=>{t.remove();if(openFn)openFn();};
  wrap.appendChild(t);setTimeout(()=>t.remove(),urgent?12000:7000);
}
function rtTitleBadge(n){
  if(RT.lastBadgeN===n)return;RT.lastBadgeN=n;
  document.title=(n>0?'('+n+') ':'')+RT.baseTitle;
  try{const c=document.createElement('canvas');c.width=c.height=64;const x=c.getContext('2d');
    x.fillStyle='#0fb98c';x.beginPath();x.arc(32,32,30,0,7);x.fill();
    x.fillStyle='#04241b';x.font='bold 34px Arial';x.textAlign='center';x.textBaseline='middle';
    x.fillText(n>0?String(Math.min(n,99)):'S',32,34);
    let l=document.querySelector('link[rel=icon]');if(!l){l=document.createElement('link');l.rel='icon';document.head.appendChild(l);}
    l.href=c.toDataURL();}catch(_){}
}
function rtNearBottom(th){return th.scrollHeight-th.scrollTop-th.clientHeight<140;}
/* --- v6 thread state: single source of truth, merge-only, never wipe --- */
function rtNormBid(bid){
  if(bid==null||bid===''){const a=window.rtAdapter;
    if(a&&a.ownBid){const own=a.ownBid();if(own!=null)return +own;}
    return null;}
  return +bid;
}
function rtKey(bid,guest){const b=rtNormBid(bid);return (b==null?'portal':b)+':'+guest;}
function rtBeginThread(bid,guest){
  const k=rtKey(bid,guest);
  if(RT.thread.key!==k){RT.thread.key=k;RT.thread.msgs.clear();RT.typing=false;RT.analyzing=false;RT.renderSig='';}
  return ++RT.thread.seq;
}
function rtSortedMsgs(){
  return [...RT.thread.msgs.values()].sort((a,b)=>{
    const ai=typeof a.id==='number'?a.id:1e15+(a._ts||0);
    const bi=typeof b.id==='number'?b.id:1e15+(b._ts||0);
    return ai-bi;});
}
const RT_MSG_FIELDS=['role','text','status','_status','risk','issue','error_code','error_message','created_at','manual_mode','wa_message_id'];
function rtMsgChanged(prev,msg){
  if(!prev||!Object.keys(prev).length)return true;
  return RT_MSG_FIELDS.some(f=>msg[f]!==undefined&&prev[f]!==msg[f]);
}
function rtUpsertMsg(bid,guest,msg){
  bid=rtNormBid(bid);
  if(RT.thread.key!==rtKey(bid,guest)){
    console.error('[ServeWisely RT] upsert key mismatch',RT.thread.key,rtKey(bid,guest));return false;}
  const id=msg.id!=null?msg.id:msg.message_id;
  if(id==null)return false;
  const prev=RT.thread.msgs.get(id);
  const changed=rtMsgChanged(prev,msg);
  RT.thread.msgs.set(id,{...(prev||{}),...msg,id});
  RT.lastMergeChanged=changed;
  if(changed)rtRenderThread(); /* identical re-delivery: zero DOM work, no blink */
  return true;
}
function rtMergeRows(bid,guest,rows,seq){
  /* Stale fetch guard: a response from an older open/fetch must never
     overwrite messages that arrived via SSE in the meantime. Merge only. */
  if(seq!=null&&seq!==RT.thread.seq)return false;
  bid=rtNormBid(bid);
  if(RT.thread.key!==rtKey(bid,guest)){
    console.error('[ServeWisely RT] merge key mismatch',RT.thread.key,rtKey(bid,guest));return false;}
  let changed=false;
  (rows||[]).forEach(m=>{if(m&&m.id!=null){
    const prev=RT.thread.msgs.get(m.id);
    if(rtMsgChanged(prev,m))changed=true;
    RT.thread.msgs.set(m.id,{...(prev||{}),...m});}});
  RT.lastMergeChanged=changed;
  if(changed)rtRenderThread(); /* poll with nothing new: no re-render, no blink */
  return true;
}
function rtBubbleMeta(m){
  const who=m.role==='user'?'Guest':m.role==='manual'?'You (manual)':'ServeWisely AI';
  let meta=who+(m.risk!=null?' · '+m.risk+'% risk':'')+(m.issue&&m.issue!=='No issue'?' · '+m.issue:'')+
    ' · '+(m.created_at?fmtTime(m.created_at):'just now');
  const st=m._status||m.status;
  if(m.role!=='user'){
    if(st==='sending')meta+=' · Sending…';
    else if(st==='failed')meta+=' · ⚠ Failed'+(m.error_message?' — '+m.error_message:'')+
      (m.error_code?' (code '+m.error_code+')':'');
    else if(st==='sent')meta+=' · ✓✓ Sent';
    else meta+=' · status unknown';
  }
  return meta;
}
function rtMsgSig(m){
  return [m.id,m.role,m.text,m._status||m.status||'',m.risk??'',m.issue||'',
    m.error_code||'',m.error_message||'',m.created_at||''].join('|');
}
function rtThreadSig(msgs){
  return RT.thread.key+'#'+msgs.map(rtMsgSig).join('~')+
    '#t'+(RT.typing?1:0)+'a'+(RT.analyzing?1:0)+'m'+(RT.manualNote?1:0)+
    'u'+(RT.unreadFrom??'');
}
function rtBubbleInner(m){
  const st=m._status||m.status;
  const retry=st==='failed'
    ?' <button class="btn ghost sm" style="padding:2px 10px;margin-left:6px" onclick="rtRetrySend(\''+esc(String(m.id))+'\')">↻ Retry</button>':'';
  return esc(m.text)+'<small>'+esc(rtBubbleMeta(m))+
    '<button class="copyBtn" title="Copy message" onclick="navigator.clipboard&&navigator.clipboard.writeText(this.parentElement.parentElement.childNodes[0].textContent);toast(\'Copied\')">⧉</button>'+
    retry+'</small>';
}
function rtDayLabel(m){
  if(!m.created_at)return'';
  const day=new Date(m.created_at).toDateString();
  return day===new Date().toDateString()?'Today':new Date(m.created_at)
    .toLocaleDateString(undefined,{weekday:'short',day:'numeric',month:'short'});
}
function rtTailNode(th,id,make){
  let n=rtEl(id);
  if(!n){n=make();n.id=id;}
  return n;
}
function rtRenderThread(){
  const th=rtEl('thread');if(!th)return false;
  const msgs=rtSortedMsgs();
  const sig=rtThreadSig(msgs);
  /* Nothing changed since last paint: perfectly still, no blink. */
  if(sig===RT.renderSig&&th.dataset.rtKey===String(RT.thread.key))return false;
  const near=rtNearBottom(th)||!th.querySelector('.bubble');
  const sameThread=th.dataset.rtKey===String(RT.thread.key)&&th.dataset.rtBuilt==='1';
  let appended=false,changed=false;
  if(!sameThread){
    /* First paint for this guest: build once, history gets NO entrance animation. */
    let lastDay='';
    th.innerHTML=msgs.length?msgs.map(m=>{
      let pre='';
      const day=m.created_at?new Date(m.created_at).toDateString():'';
      if(day&&day!==lastDay){lastDay=day;
        pre+='<div class="date-sep" data-sep="day-'+esc(day)+'">'+esc(rtDayLabel(m))+'</div>';}
      if(RT.unreadFrom!=null&&m.id===RT.unreadFrom)
        pre+='<div class="unread-sep" data-sep="unread">New messages</div>';
      return pre+'<div class="bubble '+esc(m.role)+'" data-mid="'+esc(String(m.id))+
        '" data-sig="'+esc(rtMsgSig(m))+'">'+rtBubbleInner(m)+'</div>';
    }).join(''):'<div class="empty" data-rt-empty>No messages yet.</div>';
    th.dataset.rtKey=String(RT.thread.key);
    th.dataset.rtBuilt='1';
    changed=true;appended=true;
  }else{
    /* Incremental: append only new bubbles, patch only changed meta in place. */
    const empty=th.querySelector('[data-rt-empty]');if(empty&&msgs.length)empty.remove();
    const existing=new Map();
    th.querySelectorAll('.bubble[data-mid]').forEach(el=>existing.set(el.dataset.mid,el));
    const wanted=new Set(msgs.map(m=>String(m.id)));
    existing.forEach((el,mid)=>{if(!wanted.has(mid)){el.remove();changed=true;}});
    const tail=th.querySelector('#rtManualNote,#rtAnalyzing,#rtTyping,#rtClear');
    let prevDay='';
    msgs.forEach((m,i)=>{
      const mid=String(m.id),msig=rtMsgSig(m);
      const day=m.created_at?new Date(m.created_at).toDateString():'';
      let el=existing.get(mid);
      if(!el){
        el=document.createElement('div');
        el.className='bubble '+m.role+' rt-new'; /* animation once, only for new */
        el.dataset.mid=mid;el.dataset.sig=msig;
        el.innerHTML=rtBubbleInner(m);
        el.addEventListener('animationend',()=>el.classList.remove('rt-new'),{once:true});
        /* insert in sorted position, before tail markers */
        let ref=tail;
        for(let j=i+1;j<msgs.length;j++){
          const nxt=existing.get(String(msgs[j].id));
          if(nxt){ref=nxt;break;}
        }
        if(day&&day!==prevDay&&!th.querySelector('[data-sep="day-'+CSS.escape(day)+'"]')){
          const sep=document.createElement('div');sep.className='date-sep';
          sep.dataset.sep='day-'+day;sep.textContent=rtDayLabel(m);
          th.insertBefore(sep,ref);
        }
        if(RT.unreadFrom!=null&&m.id===RT.unreadFrom&&!th.querySelector('[data-sep="unread"]')){
          const sep=document.createElement('div');sep.className='unread-sep';
          sep.dataset.sep='unread';sep.textContent='New messages';
          th.insertBefore(sep,ref);
        }
        th.insertBefore(el,ref);
        existing.set(mid,el);
        appended=true;changed=true;
      }else if(el.dataset.sig!==msig){
        el.dataset.sig=msig;
        el.className='bubble '+m.role; /* status/meta patch in place, no animation */
        el.innerHTML=rtBubbleInner(m);
        changed=true;
      }
      if(day)prevDay=day;
    });
    if(!msgs.length&&!th.querySelector('[data-rt-empty]')){
      const e=document.createElement('div');e.className='empty';e.dataset.rtEmpty='1';
      e.textContent='No messages yet.';th.insertBefore(e,tail);changed=true;
    }
  }
  /* Tail markers: create once, keep node (CSS typing animation never restarts). */
  const wantTail=[];
  if(RT.manualNote)wantTail.push(rtTailNode(th,'rtManualNote',()=>{
    const n=document.createElement('div');
    n.style.cssText='clear:both;text-align:center;color:var(--muted,#93a4c4);font-size:12.5px;padding:8px 0';
    n.textContent='⏸ AI paused — Radar still monitoring this guest';return n;}));
  if(RT.analyzing)wantTail.push(rtTailNode(th,'rtAnalyzing',()=>{
    const n=document.createElement('div');
    n.style.cssText='clear:both;color:var(--muted,#93a4c4);font-size:12.5px;padding:4px 0';
    n.innerHTML='<i>◎ Radar analyzing…</i>';return n;}));
  if(RT.typing)wantTail.push(rtTailNode(th,'rtTyping',()=>{
    const t=document.createElement('div');t.className='bubble assistant';
    t.innerHTML='<span class="typingDots"><i></i><i></i><i></i></span><i>ServeWisely AI is replying…</i>';
    return t;}));
  wantTail.push(rtTailNode(th,'rtClear',()=>{
    const c=document.createElement('div');c.style.clear='both';return c;}));
  ['rtManualNote','rtAnalyzing','rtTyping'].forEach(id=>{
    const n=rtEl(id);
    if(n&&!wantTail.includes(n)){n.remove();changed=true;}
  });
  wantTail.forEach(n=>{
    if(n.parentElement!==th){th.appendChild(n);changed=true;}
    else if(th.lastElementChild!==n&&n.id==='rtClear'){th.appendChild(n);}
  });
  RT.renderSig=sig;
  let btn=rtEl('scrollBottomBtn');
  if(!btn){btn=document.createElement('button');btn.id='scrollBottomBtn';
    btn.className='btn ghost sm hidden';btn.textContent='↓ New messages';
    btn.onclick=()=>{th.scrollTop=th.scrollHeight;RT.unreadFrom=null;RT.renderSig='';
      btn.classList.add('hidden');};
    const card=rtEl('threadCard');if(card){card.style.position='relative';card.appendChild(btn);}}
  if(appended){
    if(near){th.scrollTop=th.scrollHeight;btn.classList.add('hidden');}
    else btn.classList.remove('hidden');
  }
  return changed;
}
function rtAppendBubble(role,text,meta,mid){
  /* Back-compat shim: route through thread state so redraws keep it. */
  const a=window.rtAdapter;
  if(mid!=null&&a.currentKey){
    const [bid,guest]=a.currentKey();
    return rtUpsertMsg(bid,guest,{id:mid,role,text});
  }
  return false;
}
function rtTyping(show,guest){
  const was=RT.typing,wasFor=RT.typingFor;
  RT.typing=!!show;RT.typingFor=show?(guest||RT.typingFor):null;
  clearTimeout(RT.typingTimer);
  if(show)RT.typingTimer=setTimeout(()=>{RT.typing=false;RT.typingFor=null;rtRenderThread();
    if(window.rtAdapter&&window.rtAdapter.onTyping)window.rtAdapter.onTyping(null,false);},30000);
  if(was!==RT.typing||wasFor!==RT.typingFor){
    rtRenderThread();
    if(window.rtAdapter&&window.rtAdapter.onTyping)window.rtAdapter.onTyping(RT.typingFor,!!show);
  }
}
function rtAnalyzing(show){
  const was=RT.analyzing;
  RT.analyzing=!!show;clearTimeout(RT.analyzingTimer);
  if(show)RT.analyzingTimer=setTimeout(()=>{RT.analyzing=false;rtRenderThread();},30000);
  if(was!==RT.analyzing)rtRenderThread();
}
function rtPauseNote(paused){if(RT.manualNote===!!paused)return;RT.manualNote=!!paused;rtRenderThread();}
async function rtOptimisticSend(bid,guest,text,sendFn,tempId){
  const tid=tempId||('tmp-'+Date.now()+'-'+Math.random().toString(36).slice(2,8));
  rtUpsertMsg(bid,guest,{id:tid,role:'manual',text,_status:'sending',_ts:Date.now()});
  try{
    const res=await sendFn(text);
    RT.thread.msgs.delete(tid);
    if(res&&res.message_id!=null){
      rtUpsertMsg(bid,guest,{id:res.message_id,role:'manual',text,
        status:res.status||'sent',_status:res.status||'sent',
        error_code:res.error_code,error_message:res.error});
      if(res.status==='failed'){toast('WhatsApp delivery failed: '+(res.error||'unknown error'),true);
        rtCheckToken();return false;}
    }else rtRenderThread();
    return true;
  }catch(e){
    const m=RT.thread.msgs.get(tid);
    if(m){m._status='failed';RT.thread.msgs.set(tid,m);rtRenderThread();}
    toast('Send failed: '+e.message+' — tap Retry on the message',true);
    return false;
  }
}
async function rtRetrySend(tempId){
  const m=RT.thread.msgs.get(isNaN(+tempId)?tempId:+tempId)||RT.thread.msgs.get(tempId);
  if(!m||(m._status||m.status)==='sending')return;
  const a=window.rtAdapter;if(!a)return;
  if(typeof m.id==='number'){
    m._status='sending';m.status='sending';rtRenderThread();
    try{const res=await api(a.apiBase+'/retry',{method:'POST',
        body:JSON.stringify({message_id:m.id})});
      const [bid,guest]=a.currentKey();
      rtUpsertMsg(bid,guest,{id:m.id,status:res.status,_status:res.status,
        error_code:res.error_code,error_message:res.error});
      toast(res.status==='sent'?'Message sent on WhatsApp ✓✓':'Delivery failed: '+(res.error||''),res.status!=='sent');
      if(res.status!=='sent')rtCheckToken();
    }catch(e){m._status='failed';m.status='failed';m.error_message=e.message;rtRenderThread();
      toast('Retry failed: '+e.message,true);}
    return;
  }
  if(!a.retrySend)return;
  m._status='sending';rtRenderThread();
  a.retrySend(m.text,tempId);
}
async function rtHandle(evt){
  const a=window.rtAdapter,d=evt.data||{},guest=d.guest;
  const bid=rtNormBid(evt.business_id);
  RT.lastEvent=new Date();rtRenderDiag();
  const open=guest&&a.isOpen(bid,guest);
  const openFn=guest?()=>a.openGuest(bid,guest):null;
  if(evt.type==='guest_message'){
    if(open){const th=rtEl('thread');
      if(th&&!rtNearBottom(th)&&RT.unreadFrom==null)RT.unreadFrom=d.message_id;
      rtUpsertMsg(bid,guest,{id:d.message_id,role:'user',text:d.text,status:'received',
        manual_mode:d.manual_mode});a.markRead(bid,guest);rtMarkSync();
      if(d.manual_mode)RT.manualNote=true;}
    else{rtToast('💬 New guest message'+(d.business_name?' · '+d.business_name:''),'+'+guest+': '+d.text,openFn,false);
      rtNotify('New guest message','+'+guest+': '+d.text,openFn);rtBeep(false);}
  }
  if(evt.type==='ai_typing')rtTyping(true,guest);
  if(evt.type==='radar_analyzing'&&open){RT.manualNote=true;rtAnalyzing(true);}
  if(evt.type==='risk_update'){
    rtAnalyzing(false);
    if(open){rtUpsertMsg(bid,guest,{id:d.message_id,risk:d.risk,issue:d.issue});
      if(a.onRisk)a.onRisk(d.risk,d.issue);}
  }
  if(evt.type==='ai_error'){rtTyping(false);rtAnalyzing(false);}
  if(evt.type==='ai_reply'){rtTyping(false);rtAnalyzing(false);
    if(open)rtUpsertMsg(bid,guest,{id:d.message_id,role:'assistant',text:d.text,
      risk:d.risk,issue:d.issue,status:d.status||'sending',_status:d.status||'sending'});}
  if(evt.type==='delivery_update'){
    if(open)rtUpsertMsg(bid,guest,{id:d.message_id,status:d.status,_status:d.status,
      wa_message_id:d.wa_message_id,error_code:d.error_code,error_message:d.error_message});
    if(d.status==='failed'){toast('⚠ WhatsApp delivery failed'+(d.kind==='manager_alert'?' (manager alert)':'')+
      ': '+(d.error_message||'unknown error'),true);rtCheckToken();}
    if(d.status==='sent')rtTokenBanner({status:'ok'});
    rtMarkSync();
  }
  if(evt.type==='token_health')rtTokenBanner(d);
  if(evt.type==='manager_alert_failed')
    toast('⚠ Manager Radar alert could not be delivered: '+(d.error_message||''),true);
  if(evt.type==='manual_reply'&&open){
    /* Dedupe optimistic temp bubble with same text (own send echo). */
    for(const [id,m] of RT.thread.msgs)
      if(typeof id==='string'&&m.role==='manual'&&m.text===d.text&&m._status!=='failed')
        RT.thread.msgs.delete(id);
    rtUpsertMsg(bid,guest,{id:d.message_id,role:'manual',text:d.text,status:d.status||'sending',_status:d.status||'sending'});
  }
  if(evt.type==='radar_alert'){
    rtAnalyzing(false);
    const urgent=(d.risk||0)>=85;
    rtToast((urgent?'🚨 Critical Radar alert ':'⚠️ Radar alert ')+d.risk+'% risk'+(d.manual_mode?' · manual mode':''),
      (d.issue||'Guest unhappy')+' — +'+guest+': “'+d.text+'”',openFn,urgent);
    rtNotify('Radar alert '+d.risk+'% risk',(d.issue||'')+' +'+guest+': '+d.text,openFn);
    rtBeep(urgent);
  }
  if(evt.type==='pause_changed'&&open){a.onPause(d.paused);rtPauseNote(d.paused);}
  a.softRefresh();
  a.updateBadges();
}
function rtHideSearch(){const el=rtEl('rtSearchResults');if(el)el.remove();}
async function rtSearch(q){
  rtHideSearch();if(!q||q.length<2)return;
  try{const rows=await api(window.rtAdapter.apiBase+'/search?q='+encodeURIComponent(q));
    if(!rows.length)return;
    const box=document.createElement('div');box.id='rtSearchResults';
    box.style.cssText='position:fixed;top:76px;right:22px;z-index:150;width:min(430px,94vw);max-height:60vh;overflow:auto;background:var(--panel,#111a2e);border:1px solid var(--line,#223254);border-radius:14px;padding:10px;box-shadow:0 24px 60px rgba(0,0,0,.55)';
    box.innerHTML='<b style="padding:4px 8px;display:block">Message search</b>'+rows.slice(0,20).map(r=>
      '<div class="guest" data-bid="'+r.business_id+'" data-guest="'+esc(r.guest_number)+'">'+
      '<div class="meta"><div class="name">+'+esc(r.guest_number)+(r.business_name?' · '+esc(r.business_name):'')+'</div>'+
      '<div class="last">'+esc(r.role)+': '+esc(r.text)+'</div></div>'+
      '<span class="when">'+fmtTime(r.created_at)+'</span></div>').join('');
    document.body.appendChild(box);
    box.querySelectorAll('.guest').forEach(el=>el.onclick=()=>{
      rtHideSearch();window.rtAdapter.openGuest(+el.dataset.bid,el.dataset.guest);});
  }catch(_){}
}
function rtToggleDetails(){
  const card=rtEl('guestDetailsCard');if(!card)return;
  if(window.innerWidth<=1180)card.classList.toggle('open');
  else{const layout=card.closest('.chat-layout,.chatwrap');
    const hide=!card.classList.contains('hidden');
    card.classList.toggle('hidden',hide);
    if(layout)layout.classList.toggle('no-details',hide);}
}
async function rtGuestPanel(bid,guest){
  const host=rtEl('threadCard');if(!host)return;
  rtInjectLayout();
  const layout=host.closest('.chat-layout,.chatwrap');
  let panel=rtEl('guestDetailsCard');
  if(!panel){panel=document.createElement('div');panel.id='guestDetailsCard';
    panel.className='card';panel.innerHTML='<div id="rtGuestPanel"></div>';
    if(layout)layout.appendChild(panel);else host.appendChild(panel);}
  else if(layout&&panel.parentElement!==layout)layout.appendChild(panel);
  if(layout)layout.classList.remove('no-details');
  panel=rtEl('rtGuestPanel');
  bid=rtNormBid(bid);const panelKey=rtKey(bid,guest);
  if(RT.panelKey===panelKey&&panel.innerHTML)return;
  RT.panelKey=panelKey;
  try{const g=await api(window.rtAdapter.apiBase+'/guest?guest='+encodeURIComponent(guest)+
      (window.rtAdapter.isAdmin?'&business_id='+bid:''));
    panel.innerHTML='<div class="row" style="justify-content:space-between"><b>Guest details</b>'+
     '<button class="btn ghost sm" onclick="rtToggleDetails()">✕</button></div>'+
     '<div style="font-size:17px;font-weight:800;margin-top:8px">'+esc(g.name||('Guest +'+guest))+' '+(g.vip?'⭐ VIP':'')+'</div>'+
     '<div style="color:var(--muted,#93a4c4)">+'+esc(guest)+'</div>'+
     '<div style="color:var(--muted,#93a4c4);font-size:13px;margin:6px 0">'+
     g.total_messages+' messages · first seen '+(g.first_seen?fmtTime(g.first_seen):'—')+
     ' · avg risk '+g.avg_risk+'% · max '+(g.max_risk??'—')+'%'+
     (g.last_issue?' · last issue: '+esc(g.last_issue):'')+'</div>'+
     '<div class="row"><a class="btn ghost sm" target="_blank" rel="noopener" href="https://wa.me/'+esc(guest)+'">Open in WhatsApp</a>'+
     '<button class="btn ghost sm" onclick="navigator.clipboard&&navigator.clipboard.writeText(\'+'+esc(guest)+'\');toast(\'Number copied\')">Copy number</button>'+
     '<button class="btn ghost sm" id="rtExport">⬇ Export chat</button></div>'+
     '<div class="grid2" style="margin-top:12px"><div><label>Guest name</label><input id="gp_name" value="'+esc(g.name||'')+'"></div>'+
     '<div><label>Tags (comma separated)</label><input id="gp_tags" value="'+esc(g.tags||'')+'" placeholder="regular, allergy: nuts"></div></div>'+
     '<label style="margin-top:10px">Notes</label><textarea id="gp_notes" rows="2">'+esc(g.notes||'')+'</textarea>'+
     '<label style="display:flex;gap:8px;align-items:center;margin-top:10px"><input type="checkbox" id="gp_vip" style="width:auto" '+(g.vip?'checked':'')+'> ⭐ VIP guest</label>'+
     '<button class="btn sm" id="gp_save" style="margin-top:8px">Save guest profile</button>';
    rtEl('gp_save').onclick=async()=>{
      await api(window.rtAdapter.apiBase+'/guest/update',{method:'POST',body:JSON.stringify(
        {business_id:bid,guest,name:rtEl('gp_name').value,tags:rtEl('gp_tags').value,
         notes:rtEl('gp_notes').value,vip:rtEl('gp_vip').checked})});
      toast('Guest profile saved');window.rtAdapter.softRefresh();};
    rtEl('rtExport').onclick=async()=>{
      const r=await fetch(window.rtAdapter.apiBase+'/thread/export?guest='+encodeURIComponent(guest)+
        (window.rtAdapter.isAdmin?'&business_id='+bid:''),
        {headers:window.rtAdapter.authHeaders()});
      const blob=await r.blob();const a=document.createElement('a');
      a.href=URL.createObjectURL(blob);a.download='servewisely-chat-'+guest+'.txt';a.click();};
  }catch(e){panel.innerHTML='<span style="color:var(--muted)">Guest profile unavailable</span>';}
}


window.rtAdapter={isAdmin:true,by:'admin',apiBase:'/admin/api',searchId:'globalSearch',ownBid:()=>null,
 token:()=>ADMIN_TOKEN,
 authHeaders:()=>({'X-Admin-Password':PW,'Authorization':'Bearer '+ADMIN_TOKEN}),
 isOpen:(bid,guest)=>!!(current&&current.bid===bid&&current.guest===guest&&view==='conversations'),
 currentKey:()=>current?[current.bid,current.guest]:[null,null],
 retrySend:(text,tempId)=>manualReply(text,tempId),
 onTyping:()=>{if(view==='conversations')renderConversations();},
 onRisk:(risk,issue)=>{const c=convs.find(x=>current&&x.business_id===current.bid&&x.guest_number===current.guest);
   if(c){c.latest_risk=risk;c.latest_issue=issue;renderConversations();}},
 openGuest:(bid,guest)=>{show('conversations');openThread(bid,guest);},
 markRead:async(bid,guest)=>{try{await api('/admin/api/mark-read',{method:'POST',body:JSON.stringify({business_id:bid,guest})});
   const c=convs.find(x=>x.business_id===bid&&x.guest_number===guest);if(c)c.unread=0;
   renderConversations();window.rtAdapter.updateBadges();}catch(_){}},
 onPause:p=>{if(current)current.paused=p;const b=$('pauseBtn');if(b)b.textContent=p?'▶ Resume AI':'⏸ Pause AI 24h';},
 updateBadges:()=>{const n=convs.reduce((a,c)=>a+(c.unread||0),0);rtTitleBadge(n);
   let el=$('convCount');if(!el){const btn=document.querySelector('nav button[data-view="conversations"]');
     if(btn){el=document.createElement('span');el.id='convCount';el.className='count hidden';btn.appendChild(el);}}
   if(el){el.textContent=n;el.classList.toggle('hidden',!n);}},
 softRefresh:async()=>{const seq=++RT.refreshSeq;try{const bp=bizParam();
   const fresh=await Promise.all([api('/admin/api/stats'+bp),
     api('/admin/api/businesses'),api('/admin/api/conversations'+bp),api('/admin/api/alerts'+bp)]);
   if(seq!==RT.refreshSeq)return; /* stale list response: ignore */
   [stats,businesses,convs,alerts]=fresh;
   const ac=$('alertCount');if(ac){const t=String(stats.unresolved_alerts);
     if(ac.textContent!==t)ac.textContent=t;
     ac.classList.toggle('hidden',!stats.unresolved_alerts);}
   const _sig=JSON.stringify(fresh)+'|'+view+'|'+searchQ;
   if(_sig===RT.lastListSig&&Date.now()-RT.lastListRender<60000)return;
   RT.lastListSig=_sig;RT.lastListRender=Date.now();
   if(view==='overview')renderOverview();
   else if(view==='businesses'&&!$('modalRoot').innerHTML)renderBusinesses();
   else if(view==='conversations')renderConversations();
   else if(view==='alerts')renderAlerts();
  }catch(_){}}};
const _enter=enter;
enter=async function(){_enter();
  if(!ADMIN_TOKEN&&PW){try{const r=await fetch('/admin/api/login',{method:'POST',
    headers:{'Content-Type':'application/json'},body:JSON.stringify({password:PW})});
    const d=await r.json().catch(()=>({}));if(d.token){ADMIN_TOKEN=d.token;
      localStorage.setItem('sw_admin_token',ADMIN_TOKEN);}}catch(_){}}
  rtInit();};
const _openThread=openThread;
openThread=async function(bid,guest){await _openThread(bid,guest);
  window.rtAdapter.markRead(bid,guest);rtGuestPanel(bid,guest);};

</script></body></html>
"""


PORTAL_HTML = r"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>ServeWisely Portal — Business Dashboard</title>
<style>
:root{--bg:#0b1220;--panel:#111a2e;--panel2:#16223c;--line:#223254;--text:#e8eefc;--muted:#93a4c4;--teal:#14d3a2;--green:#22c55e;--red:#f0524f;--amber:#f5a623;--blue:#3b82f6;--radius:14px}
*{box-sizing:border-box}html,body{margin:0;height:100%}
body{font-family:Inter,-apple-system,"Segoe UI",Roboto,Arial,sans-serif;background:radial-gradient(1000px 500px at 80% -10%,#123a34 0,transparent 60%),var(--bg);color:var(--text);font-size:15px}
button{font:inherit;cursor:pointer}:focus-visible{outline:2px solid var(--teal);outline-offset:2px;border-radius:6px}
.hidden{display:none!important}
#shell{display:flex;min-height:100vh}
aside{width:232px;flex:0 0 232px;background:rgba(13,20,38,.92);border-right:1px solid var(--line);padding:20px 14px;display:flex;flex-direction:column;gap:6px;position:sticky;top:0;height:100vh}
.logo{font-size:21px;font-weight:800;padding:2px 8px 4px}.logo span{color:var(--teal)}
.logo small{display:block;font-size:11px;font-weight:600;color:var(--muted);letter-spacing:.08em;text-transform:uppercase;margin-top:2px}
.bizhead{padding:12px;border:1px solid var(--line);border-radius:12px;background:var(--panel2);margin:8px 0}
.bizhead b{font-size:16px}.bizhead div{color:var(--muted);font-size:12.5px;margin-top:2px}
nav button{display:flex;align-items:center;gap:10px;width:100%;text-align:left;background:none;border:0;color:var(--muted);padding:11px 12px;border-radius:10px;font-weight:600}
nav button:hover{background:var(--panel2);color:var(--text)}
nav button.active{background:linear-gradient(90deg,rgba(20,211,162,.18),rgba(20,211,162,.05));color:#fff;box-shadow:inset 3px 0 0 var(--teal)}
nav .count{margin-left:auto;background:var(--red);color:#fff;font-size:11px;font-weight:800;border-radius:99px;padding:1px 7px}
.side-foot{margin-top:auto;font-size:12px;color:var(--muted);padding:10px 8px;border-top:1px solid var(--line)}
.dot{display:inline-block;width:9px;height:9px;border-radius:50%;background:var(--green);box-shadow:0 0 0 4px rgba(34,197,94,.18);margin-right:7px}
main{flex:1;min-width:0;padding:22px 26px 60px;max-width:1180px;margin:0 auto;width:100%}
.topbar{display:flex;gap:12px;align-items:center;flex-wrap:wrap;margin-bottom:20px}
.topbar h1{font-size:24px;margin:0}.topbar .sub{color:var(--muted);font-size:13px;width:100%}
.search{flex:1;min-width:180px;max-width:360px;margin-left:auto}
input,select,textarea{width:100%;padding:10px 12px;border-radius:10px;border:1px solid var(--line);background:#0d1628;color:var(--text);font:inherit}
label{font-size:12.5px;font-weight:600;color:var(--muted);display:block;margin:0 0 5px}
.btn{background:linear-gradient(180deg,#1ce0ac,#0fb98c);color:#04241b;border:0;border-radius:10px;padding:10px 16px;font-weight:800}
.btn.ghost{background:var(--panel2);color:var(--text);border:1px solid var(--line);font-weight:700}
.btn.danger{background:#3a1620;color:#ff9a97;border:1px solid #6b2430;font-weight:700}
.btn.sm{padding:6px 11px;font-size:13px;border-radius:8px}
.card{background:linear-gradient(180deg,var(--panel2),var(--panel));border:1px solid var(--line);border-radius:var(--radius);padding:18px;margin-bottom:16px;box-shadow:0 10px 30px rgba(0,0,0,.25)}
.card h3{margin:0 0 12px;font-size:16px}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(165px,1fr));gap:14px;margin-bottom:16px}
.kpi{background:linear-gradient(180deg,var(--panel2),var(--panel));border:1px solid var(--line);border-radius:var(--radius);padding:16px}
.kpi .label{color:var(--muted);font-size:12px;font-weight:700;text-transform:uppercase;letter-spacing:.06em}
.kpi .value{font-size:32px;font-weight:850;margin:6px 0 2px}.kpi .delta{font-size:12.5px;color:var(--muted)}
.cols{display:grid;grid-template-columns:1fr 1fr;gap:16px}@media(max-width:900px){.cols{grid-template-columns:1fr}}
.bar-row{display:grid;grid-template-columns:110px 1fr 42px;gap:10px;align-items:center;margin:9px 0;font-size:13px}
.bar{height:10px;background:#0d1628;border-radius:99px;overflow:hidden}.bar i{display:block;height:100%;border-radius:99px;background:var(--teal)}
.badge{display:inline-flex;border-radius:99px;padding:2px 10px;font-size:12px;font-weight:700;background:#123a2e;color:#5eead4}
.badge.off{background:#3a1620;color:#ff9a97}.badge.amber{background:#3d2c0d;color:#fbbf24}
.badge.red{background:#4a1719;color:#fca5a5}.badge.grey{background:#1e2c47;color:var(--muted)}.badge.blue{background:#172f57;color:#93c5fd}
.row{display:flex;gap:9px;flex-wrap:wrap;align-items:center}
.grid2{display:grid;grid-template-columns:1fr 1fr;gap:14px}@media(max-width:700px){.grid2{grid-template-columns:1fr}}
.empty{text-align:center;color:var(--muted);padding:34px 16px}.empty .big{font-size:34px;margin-bottom:8px}
.chatwrap{display:grid;grid-template-columns:340px 1fr;gap:16px;align-items:start}
@media(max-width:900px){.chatwrap{grid-template-columns:1fr}}
.guest{display:flex;gap:11px;padding:12px;border-radius:12px;cursor:pointer;border:1px solid transparent}
.guest:hover{background:var(--panel2)}.guest.sel{background:var(--panel2);border-color:var(--line)}
.avatar{width:42px;height:42px;flex:0 0 42px;border-radius:50%;background:linear-gradient(135deg,#0fb98c,#2563eb);display:flex;align-items:center;justify-content:center;font-weight:800;position:relative}
.unread{position:absolute;top:-2px;right:-2px;width:12px;height:12px;border-radius:50%;background:var(--red);border:2px solid var(--panel)}
.guest .meta{flex:1;min-width:0}.guest .name{font-weight:700}
.guest .last{color:var(--muted);font-size:13px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.when{color:var(--muted);font-size:11.5px;white-space:nowrap}
.thread{display:flex;flex-direction:column;gap:8px;max-height:52vh;overflow:auto;padding:6px 2px}
.bubble{max-width:78%;padding:10px 13px;border-radius:16px;line-height:1.45;white-space:pre-wrap;word-break:break-word}
.bubble small{display:block;color:var(--muted);font-size:11px;margin-top:5px}
.bubble.user{background:#1e2c47;align-self:flex-start;border-bottom-left-radius:5px}
.bubble.assistant{background:#0c3a2f;align-self:flex-end;border-bottom-right-radius:5px}
.bubble.manual{background:#173a63;align-self:flex-end;border-bottom-right-radius:5px}
.quick{display:flex;gap:8px;flex-wrap:wrap;margin:10px 0}
.quick button{background:var(--panel2);border:1px solid var(--line);color:var(--text);border-radius:99px;padding:6px 12px;font-size:13px}
.alert-card{border-left:4px solid var(--amber)}.alert-card.critical{border-left-color:var(--red)}
.quote{background:#0d1628;border:1px solid var(--line);border-radius:10px;padding:10px 12px;margin:8px 0;color:#cbd8f5}
#login{max-width:420px;margin:9vh auto;padding:0 18px}
#toast{position:fixed;bottom:22px;left:50%;transform:translateX(-50%);background:#0c3a2f;color:#d1fae5;border:1px solid #14634f;padding:12px 18px;border-radius:12px;font-weight:700;box-shadow:0 16px 40px rgba(0,0,0,.45);z-index:60;max-width:92vw;text-align:center}
#toast.err{background:#4a1719;color:#fecaca;border-color:#7f1d1d}
@media(max-width:820px){aside{position:fixed;left:0;right:0;bottom:0;top:auto;width:auto;height:auto;flex-direction:row;align-items:center;padding:8px;z-index:40;border-right:0;border-top:1px solid var(--line)}
aside .logo,aside .bizhead,.side-foot{display:none}nav{display:flex;flex:1}nav button{justify-content:center;padding:10px 4px;font-size:12px}
main{padding:18px 14px 92px}}
</style></head><body>

<div id="login">
  <div class="logo" style="text-align:center;font-size:30px">Serve<span>Wisely</span>
    <small>Business Owner Portal</small></div>
  <div class="card" style="margin-top:22px">
    <h3>Welcome back</h3>
    <p style="color:var(--muted);margin-top:0">Log in to see your guests, Radar alerts and AI replies. You only see your own business.</p>
    <label>Username</label><input id="li_user" autocomplete="username" placeholder="Your username">
    <label style="margin-top:12px">Password</label>
    <input id="li_pass" type="password" autocomplete="current-password" placeholder="Your password"
      onkeydown="if(event.key==='Enter')doLogin()">
    <button class="btn" style="width:100%;margin-top:18px" onclick="doLogin()">Log in</button>
    <p id="li_err" style="color:#fca5a5;min-height:20px"></p>
    <p style="color:var(--muted);font-size:13px">No login yet? Ask ServeWisely to generate your owner account.</p>
  </div>
</div>

<div id="shell" class="hidden">
  <aside>
    <div class="logo">Serve<span>Wisely</span><small>Owner Portal</small></div>
    <div class="bizhead"><b id="bizName">My Business</b><div id="bizMeta"></div></div>
    <nav id="nav">
      <button data-page="overview" class="active" onclick="show('overview')">◈ Overview</button>
      <button data-page="inbox" onclick="show('inbox')">💬 Inbox <span class="count hidden" id="navAttention"></span></button>
      <button data-page="alerts" onclick="show('alerts')">⚠ Radar Alerts <span class="count hidden" id="navAlerts"></span></button>
      <button data-page="profile" onclick="show('profile')">▤ My Business</button>
      <button data-page="password" onclick="show('password')">🔑 Password</button>
    </nav>
    <div class="side-foot"><span class="dot"></span>AI assistant online<br>
      <span id="whoami"></span><br><br>
      <button class="btn ghost sm" onclick="logout()">Log out</button></div>
  </aside>
  <main>
    <div class="topbar"><h1 id="pageTitle">Overview</h1>
      <div class="search"><input id="search" placeholder="Search guests, messages, issues…"
        oninput="searchQ=this.value.toLowerCase();renderPage()"></div>
      <div class="sub" id="pageSub"></div></div>
    <div id="page"></div>
  </main>
</div>
<div id="toast" class="hidden"></div>

<script>
const $=id=>document.getElementById(id);
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
let TOKEN=localStorage.getItem('sw_portal_token')||'';
let page='overview',searchQ='',stats=null,convs=[],alerts=[],profile=null,current=null,threadRows=[],MY_BID=null;
const TITLES={overview:['Overview','Your business at a glance — today'],
 inbox:['Inbox','Guest WhatsApp chats. AI replies first; jump in any time.'],
 alerts:['Radar Alerts','Unhappy guests caught before the bad review.'],
 profile:['My Business Profile','This is what your AI knows. Keep it updated.'],
 password:['Change Password','Keep your portal secure.']};
function toast(msg,err){const t=$('toast');t.textContent=msg;t.className=err?'err':'';
  clearTimeout(t._h);t._h=setTimeout(()=>t.classList.add('hidden'),3400);}
let _sessionExpiredShown=false;
function sessionExpired(){
  if(_sessionExpiredShown)return;_sessionExpiredShown=true;
  if(window.RT&&RT.es)RT.es.close();
  if(window.RT&&RT.poll)clearInterval(RT.poll);
  TOKEN='';localStorage.removeItem('sw_portal_token');
  $('shell').classList.add('hidden');$('login').classList.remove('hidden');
  const e=$('li_err');if(e)e.textContent='Session expired, please log in again.';
}
async function api(path,opts={}){
  const r=await fetch(path,{...opts,headers:{'Content-Type':'application/json',
    'Authorization':'Bearer '+TOKEN,...(opts.headers||{})}});
  if(r.status===401&&TOKEN){sessionExpired();throw new Error('Session expired, please log in again');}
  const d=await r.json().catch(()=>({}));
  if(!r.ok)throw new Error(d.error||('HTTP '+r.status));
  return d;
}
function fmtTime(iso){if(!iso)return'';const d=new Date(iso),now=new Date();
  const mins=Math.round((now-d)/60000);
  if(mins<1)return'now';if(mins<60)return mins+'m ago';
  if(mins<1440)return Math.round(mins/60)+'h ago';
  return d.toLocaleDateString(undefined,{day:'numeric',month:'short'})+' '+
    d.toLocaleTimeString(undefined,{hour:'numeric',minute:'2-digit'});}
function riskBadge(r){if(r==null)return'';
  const cls=r>=85?'red':r>=60?'amber':r>=40?'blue':'';
  return `<span class="badge ${cls}">${r}% risk</span>`;}
async function doLogin(){
  $('li_err').textContent='';
  try{
    const r=await fetch('/portal/api/login',{method:'POST',
      headers:{'Content-Type':'application/json'},
      body:JSON.stringify({username:$('li_user').value.trim(),password:$('li_pass').value})});
    const d=await r.json().catch(()=>({}));
    if(!r.ok)throw new Error(d.error||'Login failed');
    TOKEN=d.token;localStorage.setItem('sw_portal_token',TOKEN);_sessionExpiredShown=false;
    await enter();
  }catch(e){$('li_err').textContent=e.message;}
}
async function enter(){
  const me=await api('/portal/api/me');
  profile=me.business;MY_BID=profile?profile.id:null;
  $('bizName').textContent=profile.name;
  $('bizMeta').textContent=(profile.type||'')+(profile.location?' · '+profile.location:'');
  $('whoami').textContent='Logged in as '+me.username;
  $('login').classList.add('hidden');$('shell').classList.remove('hidden');
  await loadAll();
}
function logout(silent){
  if(TOKEN)fetch('/portal/api/logout',{method:'POST',
    headers:{'Authorization':'Bearer '+TOKEN}}).catch(()=>{});
  TOKEN='';localStorage.removeItem('sw_portal_token');
  $('shell').classList.add('hidden');$('login').classList.remove('hidden');
  if(!silent)toast('Logged out');
}
async function loadAll(){
  try{
    [stats,convs,alerts,profile]=await Promise.all([
      api('/portal/api/stats'),api('/portal/api/conversations'),
      api('/portal/api/alerts'),api('/portal/api/profile')]);
    if(profile&&profile.id!=null)MY_BID=profile.id;
    $('bizName').textContent=profile.name;
    $('bizMeta').textContent=(profile.type||'')+(profile.location?' · '+profile.location:'');
    const att=convs.filter(c=>c.needs_attention).length;
    $('navAttention').textContent=att;$('navAttention').classList.toggle('hidden',!att);
    $('navAlerts').textContent=stats.unresolved_alerts;
    $('navAlerts').classList.toggle('hidden',!stats.unresolved_alerts);
    renderPage();
  }catch(e){if(TOKEN)toast(e.message,true);}
}
function show(p){page=p;searchQ='';$('search').value='';
  document.querySelectorAll('#nav button').forEach(b=>b.classList.toggle('active',b.dataset.page===p));
  renderPage();}
function renderPage(){
  $('pageTitle').textContent=TITLES[page][0];$('pageSub').textContent=TITLES[page][1];
  ({overview:renderOverview,inbox:renderInbox,alerts:renderAlerts,
    profile:renderProfile,password:renderPassword}[page])();
}
function renderOverview(){
  if(!stats)return;
  const d=stats.risk_distribution,total=Math.max(1,d.low+d.medium+d.high+d.critical);
  const bar=(label,n,color)=>`<div class="bar-row"><span>${label}</span>
    <div class="bar"><i style="width:${n/total*100}%;background:${color}"></i></div><b>${n}</b></div>`;
  const recent=alerts.filter(a=>!a.resolved).slice(0,5).map(a=>`
    <div class="row" style="justify-content:space-between;padding:9px 0;border-bottom:1px solid var(--line)">
      <span>${riskBadge(a.risk)} <b>${esc(a.issue||'Guest unhappy')}</b>
      <div style="color:var(--muted);font-size:13px">+${esc(a.guest_number)} · ${fmtTime(a.created_at)}</div></span>
      <button class="btn ghost sm" onclick="openGuest('${a.guest_number}')">Open chat</button></div>`).join('')
    ||'<div class="empty">No open alerts. Guests are happy 🎉</div>';
  const recentConvs=convs.slice(0,5).map(c=>`
    <div class="guest" onclick="openGuest('${c.guest_number}')">
      <div class="avatar">${esc(c.guest_number.slice(-2))}${c.needs_attention?'<span class="unread"></span>':''}</div>
      <div class="meta"><div class="name">+${esc(c.guest_number)} ${riskBadge(c.latest_risk)}</div>
      <div class="last">${esc(c.last_text)}</div></div><span class="when">${fmtTime(c.last_at)}</span></div>`).join('')
    ||'<div class="empty">No guest chats yet.</div>';
  $('page').innerHTML=`
  <div class="kpis">
    <div class="kpi"><div class="label">Guest messages today</div><div class="value">${stats.messages_today}</div>
      <div class="delta">yesterday: ${stats.messages_yesterday}</div></div>
    <div class="kpi"><div class="label">AI replies today</div><div class="value">${stats.ai_replies_today}</div>
      <div class="delta">${stats.manual_today} manual replies by you</div></div>
    <div class="kpi"><div class="label">Radar alerts today</div>
      <div class="value" style="color:${stats.alerts_today?'#fbbf24':'inherit'}">${stats.alerts_today}</div>
      <div class="delta">yesterday: ${stats.alerts_yesterday}</div></div>
    <div class="kpi"><div class="label">Open alerts</div>
      <div class="value" style="color:${stats.unresolved_alerts?'#f87171':'inherit'}">${stats.unresolved_alerts}</div>
      <div class="delta">waiting for follow-up</div></div>
    <div class="kpi"><div class="label">Avg bad-review risk</div><div class="value">${stats.avg_risk}%</div>
      <div class="delta">${stats.paused_guests} guest(s) AI-paused</div></div>
    <div class="kpi"><div class="label">AI assistant</div>
      <div class="value" style="font-size:24px;padding-top:6px">${profile&&profile.ai_enabled?'🟢 On':'🔴 Off'}</div>
      <div class="delta">${profile&&profile.ai_enabled?'Replying to guests automatically':'Guests are not getting AI replies'}</div></div>
  </div>
  <div class="cols">
    <div class="card"><h3>Guest risk today</h3>
      ${bar('Happy / low',d.low,'var(--green)')}${bar('Medium',d.medium,'var(--blue)')}
      ${bar('High',d.high,'var(--amber)')}${bar('Critical',d.critical,'var(--red)')}</div>
    <div class="card"><h3>How Radar protects you</h3>
      <p style="color:var(--muted);line-height:1.6;margin:0">When a guest sounds unhappy, AI apologises instantly
      and alerts your manager on WhatsApp with the exact issue — before it becomes a 1-star review.
      Open alerts above need your follow-up.</p></div>
  </div>
  <div class="cols">
    <div class="card"><h3>Open Radar alerts</h3>${recent}
      <div style="margin-top:12px"><button class="btn ghost sm" onclick="show('alerts')">View all alerts</button></div></div>
    <div class="card"><h3>Recent guest chats</h3>${recentConvs}
      <div style="margin-top:12px"><button class="btn ghost sm" onclick="show('inbox')">Open inbox</button></div></div>
  </div>`;
}
function renderInbox(){
  $('page').innerHTML=`<div class="chatwrap">
    <div class="card" style="padding:10px"><div class="row" style="padding:6px 6px 10px">
      <b>Guests</b><span class="badge grey">${convs.length}</span>
      <select id="riskFilter" style="width:auto;margin-left:auto" onchange="renderConvList()">
        <option value="">All chats</option><option value="attention">Needs reply</option>
        <option value="high">High risk</option><option value="paused">AI paused</option></select></div>
      <div id="convList"></div></div>
    <div class="card" id="threadCard"><div class="empty"><div class="big">💬</div>
      Select a guest chat to read and reply.</div></div></div>`;
  renderConvList();
  if(current)drawThread();
}
function renderConvList(){
  const rf=$('riskFilter')?$('riskFilter').value:'';
  const list=convs.filter(c=>{
    if(searchQ&&!(c.guest_number+' '+c.last_text+' '+(c.latest_issue||'')).toLowerCase().includes(searchQ))return false;
    if(rf==='high'&&(c.max_risk||0)<60)return false;
    if(rf==='attention'&&!c.needs_attention)return false;
    if(rf==='paused'&&!c.paused)return false;
    return true;});
  const _html=list.length?list.map(c=>`
    <div class="guest ${current&&current.guest===c.guest_number?'sel':''}" tabindex="0"
      onclick="openGuest('${c.guest_number}')" onkeydown="if(event.key==='Enter')openGuest('${c.guest_number}')">
      <div class="avatar">${esc(c.guest_number.slice(-2))}${c.needs_attention?'<span class="unread"></span>':''}</div>
      <div class="meta"><div class="name">${c.vip?'⭐ ':''}${c.guest_name?esc(c.guest_name)+' · ':''}+${esc(c.guest_number)} ${riskBadge(c.latest_risk)}
        ${c.unread?`<span class="badge red">${c.unread} new</span>`:''}
        ${c.paused?'<span class="badge off">AI paused</span>':''}</div>
      <div class="last">${window.RT&&RT.typingFor===c.guest_number?'<span class="typingDots"><i></i><i></i><i></i></span>AI typing…':(c.last_role==='user'?'':c.last_role==='manual'?'You: ':'AI: ')+esc(c.last_text)}</div></div>
      <span class="when">${fmtTime(c.last_at)}</span></div>`).join('')
    :'<div class="empty"><div class="big">💬</div>No guest chats match.</div>';
  const _el=$('convList');if(!_el||_el.dataset.sig===_html)return;
  const _st=_el.scrollTop,_pst=_el.parentElement?_el.parentElement.scrollTop:0;
  _el.dataset.sig=_html;_el.innerHTML=_html;
  _el.scrollTop=_st;if(_el.parentElement)_el.parentElement.scrollTop=_pst;
}
async function openGuest(guest){
  const c=convs.find(x=>x.guest_number===guest)||{};
  current={bid:MY_BID,guest,paused:!!c.paused,risk:c.latest_risk,issue:c.latest_issue,count:c.msg_count};
  const seq=rtBeginThread(MY_BID,guest);
  RT.manualNote=!!c.paused;
  if(page!=='inbox'){page='inbox';
    document.querySelectorAll('#nav button').forEach(b=>b.classList.toggle('active',b.dataset.page==='inbox'));
    renderPage();}
  drawThread();renderConvList();
  try{
    const rows=await api('/portal/api/thread?guest='+encodeURIComponent(guest));
    if(rtMergeRows(MY_BID,guest,rows,seq)){threadRows=rtSortedMsgs();drawThread();}
  }catch(e){toast('Could not load chat: '+e.message,true);}
}
function drawThread(){
  if(!current)return;
  const card=$('threadCard');if(!card)return;
  /* Same guest already open: update header + bubbles ONLY.
     Never rebuild the card — that wiped SSE bubbles, draft text and focus. */
  if(card.dataset.guest===current.guest&&$('replyText')&&$('thread')){
    const rb=$('thRisk');if(rb)rb.innerHTML=riskBadge(current.risk);
    const pb=$('thPaused');if(pb)pb.innerHTML=current.paused?'<span class="badge off">AI paused</span>':'<span class="badge">AI active</span>';
    const cnt=$('thCount');if(cnt)cnt.textContent=(current.count||RT.thread.msgs.size)+' messages'+(current.issue?' · Latest issue: '+current.issue:'');
    const btn=$('pauseBtnP');if(btn){btn.textContent=current.paused?'Resume AI':'Pause AI & take over';
      btn.className='btn '+(current.paused?'':'danger')+' sm';}
    rtRenderThread();
    return;
  }
  card.dataset.guest=current.guest;
  card.innerHTML=`
    <div class="row" style="justify-content:space-between">
      <div><b style="font-size:17px">+${esc(current.guest)}</b> <span id="thRisk">${riskBadge(current.risk)}</span>
        <span id="thPaused">${current.paused?'<span class="badge off">AI paused</span>':'<span class="badge">AI active</span>'}</span>
        <div id="thCount" style="color:var(--muted);font-size:13px">${current.count||RT.thread.msgs.size} messages${current.issue?' · Latest issue: '+esc(current.issue):''}</div></div>
      <span class="row"><button class="btn ghost sm" onclick="rtToggleDetails()" title="Guest details">ℹ Details</button>
      <button id="pauseBtnP" class="btn ${current.paused?'':'danger'} sm" onclick="togglePause()">
        ${current.paused?'Resume AI':'Pause AI & take over'}</button></span></div>
    <div class="thread" id="thread"></div>
    <div class="quick">
      <button onclick="quickReply('We are very sorry for the inconvenience. Our manager will make this right for you today.')">🙏 Apology</button>
      <button onclick="quickReply('Your booking is confirmed. We look forward to welcoming you!')">✅ Booking confirmed</button>
      <button onclick="quickReply('Thank you for visiting us. We hope to see you again soon!')">💚 Thank you</button>
      <button onclick="quickReply('Our manager will call you shortly to resolve this.')">📞 Manager will call</button>
    </div>
    <div class="row" style="align-items:flex-end">
      <textarea id="replyText" rows="2" style="flex:1" placeholder="Reply as ${esc(profile?profile.name:'your business')} on WhatsApp…"
        onkeydown="if(event.key==='Enter'&&!event.shiftKey){event.preventDefault();sendReply();}"></textarea>
      <button class="btn" onclick="sendReply()">Send</button></div>
    <p style="color:var(--muted);font-size:12.5px">Enter to send · Shift+Enter for new line.
    Manual replies send from your business WhatsApp number. Radar keeps monitoring even when AI is paused.</p>`;
  rtRenderThread();
}
function quickReply(t){$('replyText').value=t;$('replyText').focus();}
let _sendingReply=false;
async function sendReply(retryText,retryTempId){
  if(!current)return;
  const box=$('replyText');
  const text=(retryText!=null?retryText:(box?box.value:'')).trim();
  if(!text)return;
  if(retryText==null){if(_sendingReply&&box.value.trim()===text)return;
    box.value='';box.focus();}
  _sendingReply=true;
  const guest=current.guest;
  const ok=await rtOptimisticSend(MY_BID,guest,text,
    t=>api('/portal/api/reply',{method:'POST',body:JSON.stringify({guest,text:t})}),
    retryTempId);
  _sendingReply=false;
  if(ok){toast('Reply sent on WhatsApp');window.rtAdapter.softRefresh();}
}
async function togglePause(){
  if(!current)return;
  try{await api(current.paused?'/portal/api/resume':'/portal/api/pause',
    {method:'POST',body:JSON.stringify({guest:current.guest,hours:24})});
    current.paused=!current.paused;
    rtPauseNote(current.paused);
    drawThread(); /* header-only update, thread/draft preserved */
    toast(current.paused?'AI paused — Radar still monitoring this guest':'AI resumed for this guest');
    window.rtAdapter.softRefresh();
  }catch(e){toast(e.message,true);}
}
function renderAlerts(){
  let list=alerts.filter(a=>!searchQ||
    (a.guest_number+' '+(a.issue||'')+' '+(a.guest_words||'')).toLowerCase().includes(searchQ));
  $('page').innerHTML=list.length?list.map(a=>`
    <div class="card alert-card ${a.severity}" style="${a.resolved?'opacity:.62':''}">
      <div class="row" style="justify-content:space-between">
        <span>${riskBadge(a.risk)} <span class="badge ${a.severity==='critical'?'red':'amber'}">${a.severity}</span>
        <b>${esc(a.issue||'Guest unhappy')}</b>
        ${a.resolved?'<span class="badge">resolved</span>':'<span class="badge amber">open</span>'}</span>
        <span class="when">${fmtTime(a.created_at)}</span></div>
      <div style="color:var(--muted);margin-top:6px">Guest +${esc(a.guest_number)}</div>
      ${a.guest_words?`<div class="quote">“${esc(a.guest_words)}”</div>`:''}
      ${a.manual_mode?'<div><span class="badge off">⏸ Manual mode — Radar caught this</span></div>':''}
      <div style="color:var(--muted)"><b style="color:var(--text)">${a.role==='user'?'Guest message':'AI replied'}:</b> ${esc(a.text)}</div>
      <div class="row" style="margin-top:12px">
        <button class="btn ghost sm" onclick="openGuest('${a.guest_number}')">Open chat</button>
        <button class="btn ${a.resolved?'ghost':'sm'} sm" onclick="resolveAlert(${a.id},${a.resolved?1:0})">
          ${a.resolved?'Reopen':'Mark resolved'}</button></div>
    </div>`).join('')
    :'<div class="card empty"><div class="big">🛡️</div>No Radar alerts. Your guests are happy.</div>';
}
async function resolveAlert(id,undo){
  try{await api('/portal/api/alerts/resolve',{method:'POST',
    body:JSON.stringify({id,undo:!!undo})});
    toast(undo?'Alert reopened':'Alert resolved — guest rescued 💚');loadAll();}
  catch(e){toast(e.message,true);}
}
function renderProfile(){
  const b=profile||{};
  $('page').innerHTML=`<div class="card">
    <h3>Your business profile</h3>
    <p style="color:var(--muted);margin-top:0">Your AI assistant answers guests using exactly this information.
    Update menu prices, hours and offers here any time.</p>
    <div class="grid2">
      <div><label>Business name *</label><input id="p_name" value="${esc(b.name||'')}"></div>
      <div><label>Type</label><select id="p_type">${['restaurant','cafe','hotel'].map(t=>
        `<option ${b.type===t?'selected':''}>${t}</option>`).join('')}</select></div>
      <div><label>Location</label><input id="p_location" value="${esc(b.location||'')}"></div>
      <div><label>Hours</label><input id="p_hours" value="${esc(b.hours||'')}"></div>
      <div><label>Manager number for Radar alerts</label><input id="p_manager_number" value="${esc(b.manager_number||'')}" placeholder="9715…"></div>
      <div><label>AI tone of voice</label><input id="p_tone" value="${esc(b.tone||'warm and friendly')}"></div>
      <div><label>AI assistant</label><select id="p_ai_enabled">
        <option value="1" ${b.ai_enabled?'selected':''}>On — auto-reply to guests</option>
        <option value="0" ${b.ai_enabled?'':'selected'}>Off — manual only</option></select></div>
    </div>
    <label style="margin-top:14px">Menu / services with prices</label>
    <textarea id="p_menu" rows="4">${esc(b.menu||'')}</textarea>
    <label style="margin-top:12px">Policies / offers</label>
    <textarea id="p_policies" rows="3">${esc(b.policies||'')}</textarea>
    <label style="margin-top:12px">My quick replies (one per line — shown as buttons in Inbox)</label>
    <textarea id="p_quick_replies" rows="3" placeholder="Your table is ready!\nDelivery is on the way.">${esc(b.quick_replies||'')}</textarea>
    <div class="row" style="justify-content:flex-end;margin-top:18px">
      <button class="btn" onclick="saveProfile()">Save profile</button></div>
    <p style="color:var(--muted);font-size:13px">Your WhatsApp number connection is managed by ServeWisely and cannot be changed here.</p>
  </div>
  <div class="card"><h3>Real-time sync diagnostics</h3><div id="rtDiag">Loading…</div>
    <p style="color:var(--muted);font-size:13px">If guest messages ever stop appearing live, screenshot this card and share it with ServeWisely support.</p></div>`;
  if(window.rtRenderDiag)rtRenderDiag();
}
async function saveProfile(){
  const d={};['name','type','location','hours','manager_number','tone','menu','policies','quick_replies']
    .forEach(f=>d[f]=$('p_'+f).value.trim());
  if(!d.name){toast('Business name is required',true);return;}
  d.ai_enabled=$('p_ai_enabled').value==='1';
  try{await api('/portal/api/profile/update',{method:'POST',body:JSON.stringify(d)});
    toast('Profile saved — AI updated');loadAll();}
  catch(e){toast('Save failed: '+e.message,true);}
}
function renderPassword(){
  $('page').innerHTML=`<div class="card" style="max-width:520px">
    <h3>Change your password</h3>
    <label>Current password</label><input id="cp_cur" type="password" autocomplete="current-password">
    <label style="margin-top:12px">New password (min 8 characters)</label>
    <input id="cp_new" type="password" autocomplete="new-password">
    <label style="margin-top:12px">Confirm new password</label>
    <input id="cp_new2" type="password" autocomplete="new-password">
    <button class="btn" style="margin-top:18px" onclick="changePassword()">Change password</button>
  </div>`;
}
async function changePassword(){
  if($('cp_new').value!==$('cp_new2').value){toast('New passwords do not match',true);return;}
  try{const d=await api('/portal/api/change-password',{method:'POST',body:JSON.stringify({
      current_password:$('cp_cur').value,new_password:$('cp_new').value})});
    if(d.token){TOKEN=d.token;localStorage.setItem('sw_portal_token',TOKEN);
      if(window.RT)rtConnect();}
    toast('Password changed');show('overview');}
  catch(e){toast(e.message,true);}
}
setInterval(()=>{if(!TOKEN||$('shell').classList.contains('hidden'))return;
  const tag=document.activeElement&&document.activeElement.tagName;
  if(tag==='INPUT'||tag==='TEXTAREA'||tag==='SELECT')return;
  if(window.RT&&RT.connected)return;
  loadAll();},30000);
if(TOKEN){enter().catch(()=>{TOKEN='';localStorage.removeItem('sw_portal_token');});}

/* ===== ServeWisely v5 real-time engine (SSE + notifications) ===== */
const RT={es:null,connected:false,retry:1000,poll:null,sound:localStorage.getItem('sw_sound')!=='0',
  audio:null,baseTitle:document.title,seen:new Set(),typing:false,analyzing:false,manualNote:false,
  refreshSeq:0,lastSync:null,lastEvent:null,lastPoll:null,lastError:'',inited:false,typingFor:null,typingTimer:null,analyzingTimer:null,mode:'connecting',unreadFrom:null,renderSig:'',lastMergeChanged:false,lastListSig:'',lastListRender:0,lastBadgeN:null,diagAt:0,thread:{key:null,msgs:new Map(),seq:0}};
function rtEl(id){return document.getElementById(id);}
function rtControls(){
  if(rtEl('rtBar'))return;
  const bar=document.createElement('span');bar.id='rtBar';bar.style.cssText='display:inline-flex;gap:8px;align-items:center;margin-left:8px';
  bar.innerHTML='<span id="rtLive" class="badge grey" title="Real-time connection">● Connecting…</span>'+
   '<span id="rtSync" style="color:var(--muted,#93a4c4);font-size:12px"></span>'+
   '<span id="rtWarn" style="color:#f87171;font-size:12px;font-weight:700"></span>'+
   '<button class="btn ghost sm" id="rtRefresh" title="Refresh now">↻</button>'+
   '<button class="btn ghost sm" id="rtBell" title="Enable browser notifications">🔔 Notify</button>'+
   '<button class="btn ghost sm" id="rtSound" title="Toggle sound alerts">'+(RT.sound?'🔊':'🔇')+'</button>';
  rtInjectLayout();
  const main=document.querySelector('main');
  if(main&&!rtEl('tokenBanner')){const b=document.createElement('div');b.id='tokenBanner';
    b.className='hidden';b.style.cssText='background:#4a1719;border:1px solid #f0524f;color:#fecaca;'+
    'padding:14px 16px;border-radius:13px;margin:0 0 16px;line-height:1.55';
    main.insertBefore(b,main.children[1]||null);}
  const host=document.querySelector('.topbar');if(host)host.appendChild(bar);
  else document.body.appendChild(bar);
  rtEl('rtRefresh').onclick=()=>{rtPollThread(true);window.rtAdapter.softRefresh();toast('Refreshed');};
  rtEl('rtBell').onclick=rtAskNotify;
  rtEl('rtSound').onclick=()=>{RT.sound=!RT.sound;localStorage.setItem('sw_sound',RT.sound?'1':'0');
    rtEl('rtSound').textContent=RT.sound?'🔊':'🔇';if(RT.sound)rtBeep(false);};
  if('Notification' in window&&Notification.permission==='granted')rtEl('rtBell').textContent='🔔 On';
  document.addEventListener('keydown',e=>{
    if(e.key==='/'&&!/INPUT|TEXTAREA|SELECT/.test(document.activeElement.tagName)){
      e.preventDefault();const s=rtEl(window.rtAdapter.searchId);if(s)s.focus();}
    if(e.key==='Escape'){const m=rtEl('modalRoot');if(m)m.innerHTML='';rtHideSearch();}
  });
  const si=rtEl(window.rtAdapter.searchId);
  if(si){let deb;si.addEventListener('input',()=>{clearTimeout(deb);
    deb=setTimeout(()=>rtSearch(si.value.trim()),350);});}
}

function rtInjectLayout(){
  if(rtEl('rtLayoutCss'))return;
  const st=document.createElement('style');st.id='rtLayoutCss';st.textContent=`
  main{max-width:1560px!important}
  .chat-layout,.chatwrap{display:grid!important;grid-template-columns:320px minmax(0,1fr) 302px!important;
    gap:14px!important;align-items:stretch!important;height:calc(100dvh - 205px);min-height:540px}
  .chat-layout.no-details,.chatwrap.no-details{grid-template-columns:320px minmax(0,1fr)!important}
  .chat-layout>.card,.chatwrap>.card{height:100%;overflow:auto;margin:0!important}
  #threadCard{display:flex;flex-direction:column;overflow:hidden;padding:0!important}
  #threadCard>.row:first-child,#threadWrap>.row:first-child{padding:14px 18px;border-bottom:1px solid var(--line);
    background:rgba(17,26,46,.96);position:sticky;top:0;z-index:3}
  #threadWrap{display:flex;flex-direction:column;height:100%;min-height:0}
  .thread{flex:1;min-height:0!important;max-height:none!important;overflow:auto;padding:20px 22px!important;
    border-radius:0!important;scroll-behavior:smooth}
  .bubble{max-width:min(72%,720px);font-size:15.5px;padding:11px 15px;
    box-shadow:0 4px 16px rgba(0,0,0,.22);position:relative}
  @keyframes bubbleIn{from{opacity:0;transform:translateY(7px) scale(.98)}}
  .bubble.rt-new{animation:bubbleIn .22s ease}
  .typingDots{display:inline-flex;gap:4px;vertical-align:middle;margin-right:7px}
  .typingDots i{width:7px;height:7px;border-radius:50%;background:var(--teal,#14d3a2);animation:tdot 1.1s infinite}
  .typingDots i:nth-child(2){animation-delay:.18s}.typingDots i:nth-child(3){animation-delay:.36s}
  @keyframes tdot{0%,60%,100%{transform:translateY(0);opacity:.45}30%{transform:translateY(-4px);opacity:1}}
  .bubble .copyBtn{opacity:0;background:none;border:0;color:inherit;cursor:pointer;padding:0 0 0 7px}
  .bubble:hover .copyBtn{opacity:.75}
  .date-sep,.unread-sep{clear:both;text-align:center;margin:16px auto 10px;width:max-content;max-width:90%;
    background:#1e2c47;color:#c7d5f2;border-radius:99px;padding:4px 13px;font-size:12px;font-weight:700}
  .unread-sep{background:#4a1719;color:#fecaca}
  .quick{padding:8px 16px 0;margin:0!important}
  #threadCard textarea{margin:0 16px;width:calc(100% - 32px)}
  #threadCard .row:has(>textarea){padding:10px 16px 6px;background:rgba(17,26,46,.97);
    border-top:1px solid var(--line);position:sticky;bottom:0;z-index:3}
  #threadCard .row:has(>textarea) textarea{margin:0;width:auto}
  #guestDetailsCard{padding:18px}
  #guestDetailsCard .grid2{grid-template-columns:1fr}
  #scrollBottomBtn{position:absolute;right:18px;bottom:118px;z-index:5;border-radius:99px;
    box-shadow:0 12px 30px rgba(0,0,0,.45)}
  @media(max-width:1180px){
    .chat-layout,.chatwrap{grid-template-columns:290px minmax(0,1fr)!important}
    #guestDetailsCard{position:fixed;top:0;right:0;bottom:0;width:min(360px,92vw);height:100dvh!important;
      z-index:80;transform:translateX(105%);transition:transform .25s;border-radius:0}
    #guestDetailsCard.open{transform:none;box-shadow:-24px 0 60px rgba(0,0,0,.55)}}
  @media(max-width:820px){
    .chat-layout,.chatwrap{grid-template-columns:1fr!important;height:auto;min-height:0}
    .chat-layout>.card:first-child,.chatwrap>.card:first-child{max-height:30dvh}
    #threadCard{height:calc(100dvh - 235px);min-height:460px}
    .bubble{max-width:88%}.thread{padding:16px 13px!important}}`;
  document.head.appendChild(st);
}
function rtTokenBanner(h){
  const b=rtEl('tokenBanner');if(!b)return;
  if(h&&h.status==='invalid'){
    b.innerHTML='<b>⚠ WhatsApp token expired / invalid</b> — AI replies are NOT reaching guests on WhatsApp.'+
      (h.error_message?'<div style="opacity:.9;margin-top:4px">'+esc(h.error_message)+
      (h.error_code?' (code '+esc(h.error_code)+')':'')+'</div>':'')+
      '<div style="margin-top:6px">'+esc(h.fix_steps||'Generate a fresh token in Meta, update WHATSAPP_TOKEN in Render Environment, then redeploy. Temporary Meta tokens expire after 24 hours.')+'</div>';
    b.classList.remove('hidden');
  }else b.classList.add('hidden');
}
async function rtCheckToken(){
  try{const h=await api(window.rtAdapter.apiBase+'/token-health');rtTokenBanner(h);return h;}
  catch(_){return null;}
}
function rtMarkSync(){
  RT.lastSync=new Date();RT.lastError='';const el=rtEl('rtSync');
  const txt='synced '+RT.lastSync.toLocaleTimeString([],{hour:'numeric',minute:'2-digit',second:'2-digit'});
  if(el&&el.textContent!==txt)el.textContent=txt; /* text-only update, no layout blink */
  const w=rtEl('rtWarn');if(w&&w.textContent)w.textContent='';
  if(Date.now()-RT.diagAt>10000)rtRenderDiag();
}
function rtSyncWarn(msg){
  RT.lastError=msg;console.error('[ServeWisely RT]',msg);
  const w=rtEl('rtWarn');if(w)w.textContent='⚠ '+msg;
  rtRenderDiag();
}
function rtDiagHtml(){
  const t=d=>d?d.toLocaleTimeString([],{hour:'numeric',minute:'2-digit',second:'2-digit'}):'never';
  const sess=(window.rtAdapter&&window.rtAdapter.token())?'valid (signed in)':'missing — log in again';
  return '<div class="env-row"><span>Connection mode</span><b>'+(RT.connected?'● Live (SSE)':'● Polling (2.5s)')+'</b></div>'+
   '<div class="env-row"><span>Last live event</span><span>'+t(RT.lastEvent)+'</span></div>'+
   '<div class="env-row"><span>Last poll / sync</span><span>'+t(RT.lastPoll||RT.lastSync)+'</span></div>'+
   '<div class="env-row"><span>Session</span><span>'+sess+'</span></div>'+
   '<div class="env-row"><span>WhatsApp token</span><span id="rtDiagToken">checking…</span></div>'+
   (RT.lastError?'<div class="env-row"><span style="color:#f87171">Last sync error</span><span style="color:#f87171">'+esc(RT.lastError)+'</span></div>':'')+
   '<button class="btn ghost sm" onclick="rtPollThread(true);window.rtAdapter.softRefresh();rtCheckToken();toast(\'Sync check sent\')">↻ Run sync check</button>';
}
function rtRenderDiag(){
  const el=rtEl('rtDiag');if(!el)return;
  RT.diagAt=Date.now();
  const html=rtDiagHtml();
  if(el.dataset.sig===html)return; /* unchanged diagnostics: no redraw */
  el.dataset.sig=html;
  el.innerHTML=html;
  const tk=rtEl('rtDiagToken');
  if(tk)rtCheckToken().then(h=>{const e2=rtEl('rtDiagToken');if(e2)e2.textContent=
    !h?'unknown':h.status==='ok'?'Valid ✓':h.status==='invalid'?'Expired / invalid ⚠':'Not checked yet';});
}
async function rtPollThread(force){
  const a=window.rtAdapter;if(!a||!a.currentKey)return;
  if(document.hidden&&!force)return;
  const [bid,guest]=a.currentKey();if(!guest)return;
  const ids=[...RT.thread.msgs.keys()].filter(x=>typeof x==='number');
  const since=ids.length?Math.max(0,Math.max(...ids)-8):0;
  try{
    const rows=await api(a.apiBase+'/thread?guest='+encodeURIComponent(guest)+
      '&since_id='+since+(a.isAdmin?'&business_id='+bid:''));
    RT.lastPoll=new Date();
    if(rtMergeRows(bid,guest,rows,null))rtMarkSync();
    else rtSyncWarn('sync merge mismatch — reopen the chat');
  }catch(e){RT.lastPoll=new Date();rtSyncWarn('sync failed: '+(e.message||e));}
}

function rtSetStatus(on){
  if(RT.connected===on&&RT.mode===(on?'live':'polling')&&rtEl('rtLive'))return;
  RT.connected=on;RT.mode=on?'live':'polling';const el=rtEl('rtLive');if(!el)return;
  el.textContent=on?'● Live (SSE)':'● Polling (3s)';el.className='badge '+(on?'':'amber');
  el.title=on?'Real-time stream connected; polling backup also on':'Live stream reconnecting; polling every 3 seconds';
  const ls=rtEl('liveStatus');if(ls)ls.textContent=on?'Live · real-time connected':'Polling backup · reconnecting…';
}
function rtConnect(){
  const tok=window.rtAdapter.token();if(!tok)return;
  if(RT.es)RT.es.close();
  const es=new EventSource('/api/events?token='+encodeURIComponent(tok));RT.es=es;
  es.addEventListener('connected',()=>{RT.retry=1000;rtSetStatus(true);rtMarkSync();rtPollThread(true);});
  ['guest_message','ai_typing','ai_reply','ai_error','radar_alert','manual_reply',
   'pause_changed','alert_resolved','business_updated','guest_updated','risk_update','radar_analyzing',
   'delivery_update','token_health','manager_alert_failed'].forEach(t=>
    es.addEventListener(t,e=>{try{rtHandle(JSON.parse(e.data));}catch(err){console.error('[ServeWisely RT] event error',t,err);}}));
  es.onerror=()=>{rtSetStatus(false);es.close();rtStartPoll();rtCheckToken();
    setTimeout(()=>{if(window.rtAdapter.token())rtConnect();},RT.retry);
    RT.retry=Math.min(RT.retry*2,15000);};
}
function rtStartPoll(){
  /* Always-on polling backup: even if SSE silently dies behind a proxy,
     the open thread syncs every 3s and lists/unread every 5s. */
  if(RT.poll)return;
  let tick=0;
  RT.poll=setInterval(()=>{if(document.hidden)return;tick++;
    rtPollThread();if(tick%2===0)window.rtAdapter.softRefresh();},2500);
}
function rtStopPoll(){/* polling is a permanent safety net in v7 */}
function rtInit(){
  if(RT.inited){rtConnect();rtStartPoll();rtPollThread(true);return;}
  RT.inited=true;
  rtControls();rtConnect();rtStartPoll();rtCheckToken();
  window.rtAdapter.updateBadges();
  document.addEventListener('visibilitychange',()=>{if(!document.hidden){rtPollThread(true);
    window.rtAdapter.softRefresh();}});
  window.addEventListener('focus',()=>rtPollThread(true));
  window.addEventListener('online',()=>{rtConnect();rtPollThread(true);});}
function rtAskNotify(){
  if(!('Notification' in window)){toast('Browser notifications not supported here',true);return;}
  Notification.requestPermission().then(p=>{
    rtEl('rtBell').textContent=p==='granted'?'🔔 On':'🔔 Notify';
    toast(p==='granted'?'Notifications enabled 🔔':'Notifications not allowed — check browser site settings',p!=='granted');
    if(p==='granted')rtNotify('ServeWisely','You will now get guest message and Radar alerts here.',null);
  });
}
function rtNotify(title,body,openFn){
  if(!('Notification' in window)||Notification.permission!=='granted')return;
  try{const n=new Notification(title,{body,tag:'servewisely-'+title});
    n.onclick=()=>{window.focus();if(openFn)openFn();n.close();};}catch(_){}
}
function rtBeep(urgent){
  if(!RT.sound)return;
  try{RT.audio=RT.audio||new(window.AudioContext||window.webkitAudioContext)();
    const ctx=RT.audio;if(ctx.state==='suspended')ctx.resume();
    const notes=urgent?[880,880,1174]:[784,1046];
    notes.forEach((f,i)=>{const o=ctx.createOscillator(),g=ctx.createGain();
      o.frequency.value=f;o.type='sine';g.gain.setValueAtTime(.12,ctx.currentTime+i*.16);
      g.gain.exponentialRampToValueAtTime(.001,ctx.currentTime+i*.16+.22);
      o.connect(g).connect(ctx.destination);o.start(ctx.currentTime+i*.16);
      o.stop(ctx.currentTime+i*.16+.24);});
  }catch(_){}
}
function rtToast(title,body,openFn,urgent){
  let wrap=rtEl('rtToasts');
  if(!wrap){wrap=document.createElement('div');wrap.id='rtToasts';
    wrap.style.cssText='position:fixed;top:18px;right:18px;z-index:200;display:flex;flex-direction:column;gap:10px;max-width:min(360px,92vw)';
    document.body.appendChild(wrap);}
  const t=document.createElement('div');
  t.style.cssText='background:'+(urgent?'#4a1719':'#0d2b22')+';border:1px solid '+(urgent?'#f0524f':'#14d3a2')+
    ';color:#fff;padding:13px 15px;border-radius:13px;cursor:pointer;box-shadow:0 16px 44px rgba(0,0,0,.5);animation:in .25s';
  t.innerHTML='<b>'+esc(title)+'</b><div style="opacity:.88;font-size:13.5px;margin-top:3px">'+esc(body)+'</div>';
  t.onclick=()=>{t.remove();if(openFn)openFn();};
  wrap.appendChild(t);setTimeout(()=>t.remove(),urgent?12000:7000);
}
function rtTitleBadge(n){
  if(RT.lastBadgeN===n)return;RT.lastBadgeN=n;
  document.title=(n>0?'('+n+') ':'')+RT.baseTitle;
  try{const c=document.createElement('canvas');c.width=c.height=64;const x=c.getContext('2d');
    x.fillStyle='#0fb98c';x.beginPath();x.arc(32,32,30,0,7);x.fill();
    x.fillStyle='#04241b';x.font='bold 34px Arial';x.textAlign='center';x.textBaseline='middle';
    x.fillText(n>0?String(Math.min(n,99)):'S',32,34);
    let l=document.querySelector('link[rel=icon]');if(!l){l=document.createElement('link');l.rel='icon';document.head.appendChild(l);}
    l.href=c.toDataURL();}catch(_){}
}
function rtNearBottom(th){return th.scrollHeight-th.scrollTop-th.clientHeight<140;}
/* --- v6 thread state: single source of truth, merge-only, never wipe --- */
function rtNormBid(bid){
  if(bid==null||bid===''){const a=window.rtAdapter;
    if(a&&a.ownBid){const own=a.ownBid();if(own!=null)return +own;}
    return null;}
  return +bid;
}
function rtKey(bid,guest){const b=rtNormBid(bid);return (b==null?'portal':b)+':'+guest;}
function rtBeginThread(bid,guest){
  const k=rtKey(bid,guest);
  if(RT.thread.key!==k){RT.thread.key=k;RT.thread.msgs.clear();RT.typing=false;RT.analyzing=false;RT.renderSig='';}
  return ++RT.thread.seq;
}
function rtSortedMsgs(){
  return [...RT.thread.msgs.values()].sort((a,b)=>{
    const ai=typeof a.id==='number'?a.id:1e15+(a._ts||0);
    const bi=typeof b.id==='number'?b.id:1e15+(b._ts||0);
    return ai-bi;});
}
const RT_MSG_FIELDS=['role','text','status','_status','risk','issue','error_code','error_message','created_at','manual_mode','wa_message_id'];
function rtMsgChanged(prev,msg){
  if(!prev||!Object.keys(prev).length)return true;
  return RT_MSG_FIELDS.some(f=>msg[f]!==undefined&&prev[f]!==msg[f]);
}
function rtUpsertMsg(bid,guest,msg){
  bid=rtNormBid(bid);
  if(RT.thread.key!==rtKey(bid,guest)){
    console.error('[ServeWisely RT] upsert key mismatch',RT.thread.key,rtKey(bid,guest));return false;}
  const id=msg.id!=null?msg.id:msg.message_id;
  if(id==null)return false;
  const prev=RT.thread.msgs.get(id);
  const changed=rtMsgChanged(prev,msg);
  RT.thread.msgs.set(id,{...(prev||{}),...msg,id});
  RT.lastMergeChanged=changed;
  if(changed)rtRenderThread(); /* identical re-delivery: zero DOM work, no blink */
  return true;
}
function rtMergeRows(bid,guest,rows,seq){
  /* Stale fetch guard: a response from an older open/fetch must never
     overwrite messages that arrived via SSE in the meantime. Merge only. */
  if(seq!=null&&seq!==RT.thread.seq)return false;
  bid=rtNormBid(bid);
  if(RT.thread.key!==rtKey(bid,guest)){
    console.error('[ServeWisely RT] merge key mismatch',RT.thread.key,rtKey(bid,guest));return false;}
  let changed=false;
  (rows||[]).forEach(m=>{if(m&&m.id!=null){
    const prev=RT.thread.msgs.get(m.id);
    if(rtMsgChanged(prev,m))changed=true;
    RT.thread.msgs.set(m.id,{...(prev||{}),...m});}});
  RT.lastMergeChanged=changed;
  if(changed)rtRenderThread(); /* poll with nothing new: no re-render, no blink */
  return true;
}
function rtBubbleMeta(m){
  const who=m.role==='user'?'Guest':m.role==='manual'?'You (manual)':'ServeWisely AI';
  let meta=who+(m.risk!=null?' · '+m.risk+'% risk':'')+(m.issue&&m.issue!=='No issue'?' · '+m.issue:'')+
    ' · '+(m.created_at?fmtTime(m.created_at):'just now');
  const st=m._status||m.status;
  if(m.role!=='user'){
    if(st==='sending')meta+=' · Sending…';
    else if(st==='failed')meta+=' · ⚠ Failed'+(m.error_message?' — '+m.error_message:'')+
      (m.error_code?' (code '+m.error_code+')':'');
    else if(st==='sent')meta+=' · ✓✓ Sent';
    else meta+=' · status unknown';
  }
  return meta;
}
function rtMsgSig(m){
  return [m.id,m.role,m.text,m._status||m.status||'',m.risk??'',m.issue||'',
    m.error_code||'',m.error_message||'',m.created_at||''].join('|');
}
function rtThreadSig(msgs){
  return RT.thread.key+'#'+msgs.map(rtMsgSig).join('~')+
    '#t'+(RT.typing?1:0)+'a'+(RT.analyzing?1:0)+'m'+(RT.manualNote?1:0)+
    'u'+(RT.unreadFrom??'');
}
function rtBubbleInner(m){
  const st=m._status||m.status;
  const retry=st==='failed'
    ?' <button class="btn ghost sm" style="padding:2px 10px;margin-left:6px" onclick="rtRetrySend(\''+esc(String(m.id))+'\')">↻ Retry</button>':'';
  return esc(m.text)+'<small>'+esc(rtBubbleMeta(m))+
    '<button class="copyBtn" title="Copy message" onclick="navigator.clipboard&&navigator.clipboard.writeText(this.parentElement.parentElement.childNodes[0].textContent);toast(\'Copied\')">⧉</button>'+
    retry+'</small>';
}
function rtDayLabel(m){
  if(!m.created_at)return'';
  const day=new Date(m.created_at).toDateString();
  return day===new Date().toDateString()?'Today':new Date(m.created_at)
    .toLocaleDateString(undefined,{weekday:'short',day:'numeric',month:'short'});
}
function rtTailNode(th,id,make){
  let n=rtEl(id);
  if(!n){n=make();n.id=id;}
  return n;
}
function rtRenderThread(){
  const th=rtEl('thread');if(!th)return false;
  const msgs=rtSortedMsgs();
  const sig=rtThreadSig(msgs);
  /* Nothing changed since last paint: perfectly still, no blink. */
  if(sig===RT.renderSig&&th.dataset.rtKey===String(RT.thread.key))return false;
  const near=rtNearBottom(th)||!th.querySelector('.bubble');
  const sameThread=th.dataset.rtKey===String(RT.thread.key)&&th.dataset.rtBuilt==='1';
  let appended=false,changed=false;
  if(!sameThread){
    /* First paint for this guest: build once, history gets NO entrance animation. */
    let lastDay='';
    th.innerHTML=msgs.length?msgs.map(m=>{
      let pre='';
      const day=m.created_at?new Date(m.created_at).toDateString():'';
      if(day&&day!==lastDay){lastDay=day;
        pre+='<div class="date-sep" data-sep="day-'+esc(day)+'">'+esc(rtDayLabel(m))+'</div>';}
      if(RT.unreadFrom!=null&&m.id===RT.unreadFrom)
        pre+='<div class="unread-sep" data-sep="unread">New messages</div>';
      return pre+'<div class="bubble '+esc(m.role)+'" data-mid="'+esc(String(m.id))+
        '" data-sig="'+esc(rtMsgSig(m))+'">'+rtBubbleInner(m)+'</div>';
    }).join(''):'<div class="empty" data-rt-empty>No messages yet.</div>';
    th.dataset.rtKey=String(RT.thread.key);
    th.dataset.rtBuilt='1';
    changed=true;appended=true;
  }else{
    /* Incremental: append only new bubbles, patch only changed meta in place. */
    const empty=th.querySelector('[data-rt-empty]');if(empty&&msgs.length)empty.remove();
    const existing=new Map();
    th.querySelectorAll('.bubble[data-mid]').forEach(el=>existing.set(el.dataset.mid,el));
    const wanted=new Set(msgs.map(m=>String(m.id)));
    existing.forEach((el,mid)=>{if(!wanted.has(mid)){el.remove();changed=true;}});
    const tail=th.querySelector('#rtManualNote,#rtAnalyzing,#rtTyping,#rtClear');
    let prevDay='';
    msgs.forEach((m,i)=>{
      const mid=String(m.id),msig=rtMsgSig(m);
      const day=m.created_at?new Date(m.created_at).toDateString():'';
      let el=existing.get(mid);
      if(!el){
        el=document.createElement('div');
        el.className='bubble '+m.role+' rt-new'; /* animation once, only for new */
        el.dataset.mid=mid;el.dataset.sig=msig;
        el.innerHTML=rtBubbleInner(m);
        el.addEventListener('animationend',()=>el.classList.remove('rt-new'),{once:true});
        /* insert in sorted position, before tail markers */
        let ref=tail;
        for(let j=i+1;j<msgs.length;j++){
          const nxt=existing.get(String(msgs[j].id));
          if(nxt){ref=nxt;break;}
        }
        if(day&&day!==prevDay&&!th.querySelector('[data-sep="day-'+CSS.escape(day)+'"]')){
          const sep=document.createElement('div');sep.className='date-sep';
          sep.dataset.sep='day-'+day;sep.textContent=rtDayLabel(m);
          th.insertBefore(sep,ref);
        }
        if(RT.unreadFrom!=null&&m.id===RT.unreadFrom&&!th.querySelector('[data-sep="unread"]')){
          const sep=document.createElement('div');sep.className='unread-sep';
          sep.dataset.sep='unread';sep.textContent='New messages';
          th.insertBefore(sep,ref);
        }
        th.insertBefore(el,ref);
        existing.set(mid,el);
        appended=true;changed=true;
      }else if(el.dataset.sig!==msig){
        el.dataset.sig=msig;
        el.className='bubble '+m.role; /* status/meta patch in place, no animation */
        el.innerHTML=rtBubbleInner(m);
        changed=true;
      }
      if(day)prevDay=day;
    });
    if(!msgs.length&&!th.querySelector('[data-rt-empty]')){
      const e=document.createElement('div');e.className='empty';e.dataset.rtEmpty='1';
      e.textContent='No messages yet.';th.insertBefore(e,tail);changed=true;
    }
  }
  /* Tail markers: create once, keep node (CSS typing animation never restarts). */
  const wantTail=[];
  if(RT.manualNote)wantTail.push(rtTailNode(th,'rtManualNote',()=>{
    const n=document.createElement('div');
    n.style.cssText='clear:both;text-align:center;color:var(--muted,#93a4c4);font-size:12.5px;padding:8px 0';
    n.textContent='⏸ AI paused — Radar still monitoring this guest';return n;}));
  if(RT.analyzing)wantTail.push(rtTailNode(th,'rtAnalyzing',()=>{
    const n=document.createElement('div');
    n.style.cssText='clear:both;color:var(--muted,#93a4c4);font-size:12.5px;padding:4px 0';
    n.innerHTML='<i>◎ Radar analyzing…</i>';return n;}));
  if(RT.typing)wantTail.push(rtTailNode(th,'rtTyping',()=>{
    const t=document.createElement('div');t.className='bubble assistant';
    t.innerHTML='<span class="typingDots"><i></i><i></i><i></i></span><i>ServeWisely AI is replying…</i>';
    return t;}));
  wantTail.push(rtTailNode(th,'rtClear',()=>{
    const c=document.createElement('div');c.style.clear='both';return c;}));
  ['rtManualNote','rtAnalyzing','rtTyping'].forEach(id=>{
    const n=rtEl(id);
    if(n&&!wantTail.includes(n)){n.remove();changed=true;}
  });
  wantTail.forEach(n=>{
    if(n.parentElement!==th){th.appendChild(n);changed=true;}
    else if(th.lastElementChild!==n&&n.id==='rtClear'){th.appendChild(n);}
  });
  RT.renderSig=sig;
  let btn=rtEl('scrollBottomBtn');
  if(!btn){btn=document.createElement('button');btn.id='scrollBottomBtn';
    btn.className='btn ghost sm hidden';btn.textContent='↓ New messages';
    btn.onclick=()=>{th.scrollTop=th.scrollHeight;RT.unreadFrom=null;RT.renderSig='';
      btn.classList.add('hidden');};
    const card=rtEl('threadCard');if(card){card.style.position='relative';card.appendChild(btn);}}
  if(appended){
    if(near){th.scrollTop=th.scrollHeight;btn.classList.add('hidden');}
    else btn.classList.remove('hidden');
  }
  return changed;
}
function rtAppendBubble(role,text,meta,mid){
  /* Back-compat shim: route through thread state so redraws keep it. */
  const a=window.rtAdapter;
  if(mid!=null&&a.currentKey){
    const [bid,guest]=a.currentKey();
    return rtUpsertMsg(bid,guest,{id:mid,role,text});
  }
  return false;
}
function rtTyping(show,guest){
  const was=RT.typing,wasFor=RT.typingFor;
  RT.typing=!!show;RT.typingFor=show?(guest||RT.typingFor):null;
  clearTimeout(RT.typingTimer);
  if(show)RT.typingTimer=setTimeout(()=>{RT.typing=false;RT.typingFor=null;rtRenderThread();
    if(window.rtAdapter&&window.rtAdapter.onTyping)window.rtAdapter.onTyping(null,false);},30000);
  if(was!==RT.typing||wasFor!==RT.typingFor){
    rtRenderThread();
    if(window.rtAdapter&&window.rtAdapter.onTyping)window.rtAdapter.onTyping(RT.typingFor,!!show);
  }
}
function rtAnalyzing(show){
  const was=RT.analyzing;
  RT.analyzing=!!show;clearTimeout(RT.analyzingTimer);
  if(show)RT.analyzingTimer=setTimeout(()=>{RT.analyzing=false;rtRenderThread();},30000);
  if(was!==RT.analyzing)rtRenderThread();
}
function rtPauseNote(paused){if(RT.manualNote===!!paused)return;RT.manualNote=!!paused;rtRenderThread();}
async function rtOptimisticSend(bid,guest,text,sendFn,tempId){
  const tid=tempId||('tmp-'+Date.now()+'-'+Math.random().toString(36).slice(2,8));
  rtUpsertMsg(bid,guest,{id:tid,role:'manual',text,_status:'sending',_ts:Date.now()});
  try{
    const res=await sendFn(text);
    RT.thread.msgs.delete(tid);
    if(res&&res.message_id!=null){
      rtUpsertMsg(bid,guest,{id:res.message_id,role:'manual',text,
        status:res.status||'sent',_status:res.status||'sent',
        error_code:res.error_code,error_message:res.error});
      if(res.status==='failed'){toast('WhatsApp delivery failed: '+(res.error||'unknown error'),true);
        rtCheckToken();return false;}
    }else rtRenderThread();
    return true;
  }catch(e){
    const m=RT.thread.msgs.get(tid);
    if(m){m._status='failed';RT.thread.msgs.set(tid,m);rtRenderThread();}
    toast('Send failed: '+e.message+' — tap Retry on the message',true);
    return false;
  }
}
async function rtRetrySend(tempId){
  const m=RT.thread.msgs.get(isNaN(+tempId)?tempId:+tempId)||RT.thread.msgs.get(tempId);
  if(!m||(m._status||m.status)==='sending')return;
  const a=window.rtAdapter;if(!a)return;
  if(typeof m.id==='number'){
    m._status='sending';m.status='sending';rtRenderThread();
    try{const res=await api(a.apiBase+'/retry',{method:'POST',
        body:JSON.stringify({message_id:m.id})});
      const [bid,guest]=a.currentKey();
      rtUpsertMsg(bid,guest,{id:m.id,status:res.status,_status:res.status,
        error_code:res.error_code,error_message:res.error});
      toast(res.status==='sent'?'Message sent on WhatsApp ✓✓':'Delivery failed: '+(res.error||''),res.status!=='sent');
      if(res.status!=='sent')rtCheckToken();
    }catch(e){m._status='failed';m.status='failed';m.error_message=e.message;rtRenderThread();
      toast('Retry failed: '+e.message,true);}
    return;
  }
  if(!a.retrySend)return;
  m._status='sending';rtRenderThread();
  a.retrySend(m.text,tempId);
}
async function rtHandle(evt){
  const a=window.rtAdapter,d=evt.data||{},guest=d.guest;
  const bid=rtNormBid(evt.business_id);
  RT.lastEvent=new Date();rtRenderDiag();
  const open=guest&&a.isOpen(bid,guest);
  const openFn=guest?()=>a.openGuest(bid,guest):null;
  if(evt.type==='guest_message'){
    if(open){const th=rtEl('thread');
      if(th&&!rtNearBottom(th)&&RT.unreadFrom==null)RT.unreadFrom=d.message_id;
      rtUpsertMsg(bid,guest,{id:d.message_id,role:'user',text:d.text,status:'received',
        manual_mode:d.manual_mode});a.markRead(bid,guest);rtMarkSync();
      if(d.manual_mode)RT.manualNote=true;}
    else{rtToast('💬 New guest message'+(d.business_name?' · '+d.business_name:''),'+'+guest+': '+d.text,openFn,false);
      rtNotify('New guest message','+'+guest+': '+d.text,openFn);rtBeep(false);}
  }
  if(evt.type==='ai_typing')rtTyping(true,guest);
  if(evt.type==='radar_analyzing'&&open){RT.manualNote=true;rtAnalyzing(true);}
  if(evt.type==='risk_update'){
    rtAnalyzing(false);
    if(open){rtUpsertMsg(bid,guest,{id:d.message_id,risk:d.risk,issue:d.issue});
      if(a.onRisk)a.onRisk(d.risk,d.issue);}
  }
  if(evt.type==='ai_error'){rtTyping(false);rtAnalyzing(false);}
  if(evt.type==='ai_reply'){rtTyping(false);rtAnalyzing(false);
    if(open)rtUpsertMsg(bid,guest,{id:d.message_id,role:'assistant',text:d.text,
      risk:d.risk,issue:d.issue,status:d.status||'sending',_status:d.status||'sending'});}
  if(evt.type==='delivery_update'){
    if(open)rtUpsertMsg(bid,guest,{id:d.message_id,status:d.status,_status:d.status,
      wa_message_id:d.wa_message_id,error_code:d.error_code,error_message:d.error_message});
    if(d.status==='failed'){toast('⚠ WhatsApp delivery failed'+(d.kind==='manager_alert'?' (manager alert)':'')+
      ': '+(d.error_message||'unknown error'),true);rtCheckToken();}
    if(d.status==='sent')rtTokenBanner({status:'ok'});
    rtMarkSync();
  }
  if(evt.type==='token_health')rtTokenBanner(d);
  if(evt.type==='manager_alert_failed')
    toast('⚠ Manager Radar alert could not be delivered: '+(d.error_message||''),true);
  if(evt.type==='manual_reply'&&open){
    /* Dedupe optimistic temp bubble with same text (own send echo). */
    for(const [id,m] of RT.thread.msgs)
      if(typeof id==='string'&&m.role==='manual'&&m.text===d.text&&m._status!=='failed')
        RT.thread.msgs.delete(id);
    rtUpsertMsg(bid,guest,{id:d.message_id,role:'manual',text:d.text,status:d.status||'sending',_status:d.status||'sending'});
  }
  if(evt.type==='radar_alert'){
    rtAnalyzing(false);
    const urgent=(d.risk||0)>=85;
    rtToast((urgent?'🚨 Critical Radar alert ':'⚠️ Radar alert ')+d.risk+'% risk'+(d.manual_mode?' · manual mode':''),
      (d.issue||'Guest unhappy')+' — +'+guest+': “'+d.text+'”',openFn,urgent);
    rtNotify('Radar alert '+d.risk+'% risk',(d.issue||'')+' +'+guest+': '+d.text,openFn);
    rtBeep(urgent);
  }
  if(evt.type==='pause_changed'&&open){a.onPause(d.paused);rtPauseNote(d.paused);}
  a.softRefresh();
  a.updateBadges();
}
function rtHideSearch(){const el=rtEl('rtSearchResults');if(el)el.remove();}
async function rtSearch(q){
  rtHideSearch();if(!q||q.length<2)return;
  try{const rows=await api(window.rtAdapter.apiBase+'/search?q='+encodeURIComponent(q));
    if(!rows.length)return;
    const box=document.createElement('div');box.id='rtSearchResults';
    box.style.cssText='position:fixed;top:76px;right:22px;z-index:150;width:min(430px,94vw);max-height:60vh;overflow:auto;background:var(--panel,#111a2e);border:1px solid var(--line,#223254);border-radius:14px;padding:10px;box-shadow:0 24px 60px rgba(0,0,0,.55)';
    box.innerHTML='<b style="padding:4px 8px;display:block">Message search</b>'+rows.slice(0,20).map(r=>
      '<div class="guest" data-bid="'+r.business_id+'" data-guest="'+esc(r.guest_number)+'">'+
      '<div class="meta"><div class="name">+'+esc(r.guest_number)+(r.business_name?' · '+esc(r.business_name):'')+'</div>'+
      '<div class="last">'+esc(r.role)+': '+esc(r.text)+'</div></div>'+
      '<span class="when">'+fmtTime(r.created_at)+'</span></div>').join('');
    document.body.appendChild(box);
    box.querySelectorAll('.guest').forEach(el=>el.onclick=()=>{
      rtHideSearch();window.rtAdapter.openGuest(+el.dataset.bid,el.dataset.guest);});
  }catch(_){}
}
function rtToggleDetails(){
  const card=rtEl('guestDetailsCard');if(!card)return;
  if(window.innerWidth<=1180)card.classList.toggle('open');
  else{const layout=card.closest('.chat-layout,.chatwrap');
    const hide=!card.classList.contains('hidden');
    card.classList.toggle('hidden',hide);
    if(layout)layout.classList.toggle('no-details',hide);}
}
async function rtGuestPanel(bid,guest){
  const host=rtEl('threadCard');if(!host)return;
  rtInjectLayout();
  const layout=host.closest('.chat-layout,.chatwrap');
  let panel=rtEl('guestDetailsCard');
  if(!panel){panel=document.createElement('div');panel.id='guestDetailsCard';
    panel.className='card';panel.innerHTML='<div id="rtGuestPanel"></div>';
    if(layout)layout.appendChild(panel);else host.appendChild(panel);}
  else if(layout&&panel.parentElement!==layout)layout.appendChild(panel);
  if(layout)layout.classList.remove('no-details');
  panel=rtEl('rtGuestPanel');
  bid=rtNormBid(bid);const panelKey=rtKey(bid,guest);
  if(RT.panelKey===panelKey&&panel.innerHTML)return;
  RT.panelKey=panelKey;
  try{const g=await api(window.rtAdapter.apiBase+'/guest?guest='+encodeURIComponent(guest)+
      (window.rtAdapter.isAdmin?'&business_id='+bid:''));
    panel.innerHTML='<div class="row" style="justify-content:space-between"><b>Guest details</b>'+
     '<button class="btn ghost sm" onclick="rtToggleDetails()">✕</button></div>'+
     '<div style="font-size:17px;font-weight:800;margin-top:8px">'+esc(g.name||('Guest +'+guest))+' '+(g.vip?'⭐ VIP':'')+'</div>'+
     '<div style="color:var(--muted,#93a4c4)">+'+esc(guest)+'</div>'+
     '<div style="color:var(--muted,#93a4c4);font-size:13px;margin:6px 0">'+
     g.total_messages+' messages · first seen '+(g.first_seen?fmtTime(g.first_seen):'—')+
     ' · avg risk '+g.avg_risk+'% · max '+(g.max_risk??'—')+'%'+
     (g.last_issue?' · last issue: '+esc(g.last_issue):'')+'</div>'+
     '<div class="row"><a class="btn ghost sm" target="_blank" rel="noopener" href="https://wa.me/'+esc(guest)+'">Open in WhatsApp</a>'+
     '<button class="btn ghost sm" onclick="navigator.clipboard&&navigator.clipboard.writeText(\'+'+esc(guest)+'\');toast(\'Number copied\')">Copy number</button>'+
     '<button class="btn ghost sm" id="rtExport">⬇ Export chat</button></div>'+
     '<div class="grid2" style="margin-top:12px"><div><label>Guest name</label><input id="gp_name" value="'+esc(g.name||'')+'"></div>'+
     '<div><label>Tags (comma separated)</label><input id="gp_tags" value="'+esc(g.tags||'')+'" placeholder="regular, allergy: nuts"></div></div>'+
     '<label style="margin-top:10px">Notes</label><textarea id="gp_notes" rows="2">'+esc(g.notes||'')+'</textarea>'+
     '<label style="display:flex;gap:8px;align-items:center;margin-top:10px"><input type="checkbox" id="gp_vip" style="width:auto" '+(g.vip?'checked':'')+'> ⭐ VIP guest</label>'+
     '<button class="btn sm" id="gp_save" style="margin-top:8px">Save guest profile</button>';
    rtEl('gp_save').onclick=async()=>{
      await api(window.rtAdapter.apiBase+'/guest/update',{method:'POST',body:JSON.stringify(
        {business_id:bid,guest,name:rtEl('gp_name').value,tags:rtEl('gp_tags').value,
         notes:rtEl('gp_notes').value,vip:rtEl('gp_vip').checked})});
      toast('Guest profile saved');window.rtAdapter.softRefresh();};
    rtEl('rtExport').onclick=async()=>{
      const r=await fetch(window.rtAdapter.apiBase+'/thread/export?guest='+encodeURIComponent(guest)+
        (window.rtAdapter.isAdmin?'&business_id='+bid:''),
        {headers:window.rtAdapter.authHeaders()});
      const blob=await r.blob();const a=document.createElement('a');
      a.href=URL.createObjectURL(blob);a.download='servewisely-chat-'+guest+'.txt';a.click();};
  }catch(e){panel.innerHTML='<span style="color:var(--muted)">Guest profile unavailable</span>';}
}


window.rtAdapter={isAdmin:false,by:'portal',apiBase:'/portal/api',searchId:'search',ownBid:()=>MY_BID,
 token:()=>TOKEN,
 authHeaders:()=>({'Authorization':'Bearer '+TOKEN}),
 isOpen:(bid,guest)=>!!(current&&current.guest===guest&&page==='inbox'&&(bid==null||+bid===+MY_BID)),
 currentKey:()=>[MY_BID,current?current.guest:null],
 retrySend:(text,tempId)=>sendReply(text,tempId),
 onTyping:()=>{if(page==='inbox'&&$('convList'))renderConvList();},
 onRisk:(risk,issue)=>{if(current){current.risk=risk;current.issue=issue;drawThread();}
   const c=convs.find(x=>current&&x.guest_number===current.guest);
   if(c){c.latest_risk=risk;c.latest_issue=issue;if($('convList'))renderConvList();}},
 openGuest:(bid,guest)=>openGuest(guest),
 markRead:async(bid,guest)=>{try{await api('/portal/api/mark-read',{method:'POST',body:JSON.stringify({guest})});
   const c=convs.find(x=>x.guest_number===guest);if(c)c.unread=0;
   if($('convList'))renderConvList();window.rtAdapter.updateBadges();}catch(_){}},
 onPause:p=>{if(current){current.paused=p;drawThread();}},
 updateBadges:()=>{const n=convs.reduce((a,c)=>a+(c.unread||0),0);rtTitleBadge(n);
   const el=$('navAttention');if(el){el.textContent=n;el.classList.toggle('hidden',!n);}},
 softRefresh:async()=>{const seq=++RT.refreshSeq;try{
   const fresh=await Promise.all([api('/portal/api/stats'),
     api('/portal/api/conversations'),api('/portal/api/alerts'),api('/portal/api/profile')]);
   if(seq!==RT.refreshSeq)return;
   [stats,convs,alerts,profile]=fresh;if(profile&&profile.id!=null)MY_BID=profile.id;
   const _na=$('navAlerts'),_t=String(stats.unresolved_alerts);
   if(_na.textContent!==_t)_na.textContent=_t;
   _na.classList.toggle('hidden',!stats.unresolved_alerts);
   const _sig=JSON.stringify(fresh)+'|'+page+'|'+searchQ;
   if(_sig===RT.lastListSig&&Date.now()-RT.lastListRender<60000)return;
   RT.lastListSig=_sig;RT.lastListRender=Date.now();
   if(page==='overview'||page==='alerts')renderPage();
   else if(page==='inbox'&&$('convList'))renderConvList();
  }catch(_){}}};
const _enter=enter;
enter=async function(){await _enter();rtInit();};
const _logout=logout;
logout=function(silent){if(window.RT&&RT.es)RT.es.close();_logout(silent);};
const _openGuest=openGuest;
openGuest=async function(guest){await _openGuest(guest);
  window.rtAdapter.markRead(MY_BID,guest);};
const _drawThread=drawThread;
drawThread=function(){_drawThread();if(!current)return;
  const q=document.querySelector('#threadCard .quick');
  if(q&&profile&&profile.quick_replies&&!q.dataset.customAdded){q.dataset.customAdded='1';
    profile.quick_replies.split('\n').map(x=>x.trim()).filter(Boolean).forEach(t=>{
      const b=document.createElement('button');b.textContent='⚡ '+t.slice(0,42);
      b.onclick=()=>quickReply(t);q.appendChild(b);});}
  rtGuestPanel(MY_BID,current.guest);};

</script></body></html>
"""

if __name__ == "__main__":
    init_db()
    print(f"ServeWisely v9 no-blink real-time on port {PORT} — webhook /webhook, admin /admin, portal /portal", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
