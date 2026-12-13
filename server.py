#!/usr/bin/env python3
"""ServeWisely WhatsApp server v26 — real-time portal, notifications, — super admin + business owner portals.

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

Run: python3 server.py   (stdlib + imageio-ffmpeg for voice-note transcoding)
Webhook URL for Meta: https://<your-host>/webhook
Super admin:          https://<your-host>/admin
Business portal:      https://<your-host>/portal

Note: SQLite file servewisely.db lives beside this file. On Render free tier
the disk is ephemeral — data resets on redeploy/restart. Fine for demo/pilot;
move to a persistent disk or hosted Postgres for production customers.
"""
import base64
import csv
import gzip
import io
import hashlib
import hmac
import json
import os
import queue
import re
import secrets
import shutil
import sqlite3
import subprocess
import tempfile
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
GRAPH_BASE = os.environ.get("GRAPH_BASE", "https://graph.facebook.com/v21.0").rstrip("/")
GROQ_BASE = os.environ.get("GROQ_BASE", "https://api.groq.com/openai/v1").rstrip("/")
PORT = int(os.environ.get("PORT", "8080"))
DB_PATH = os.environ.get("DB_PATH") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "servewisely.db")

USE_SURROGATE = os.environ.get("USE_SURROGATE") == "1"
if USE_SURROGATE:
    import sys
    sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
    from dynamic_credentials import add_surrogate_to_request

_db_lock = threading.RLock()  # re-entrant: billing helpers nest inside locked sections

# ------------------------------------------------------------ real-time SSE
_subscribers = []  # [{q, role, business_id}]
_sub_lock = threading.Lock()
_event_seq = [0]
_req_times = []  # recent API response ms for diagnostics

def publish(event_type, business_id, data=None, audience=None):
    """Push a real-time event to matching dashboard subscribers. Never blocks.
    audience='admin' -> admins only; 'business' -> that business's portal
    only (v37 notifications must not leak across audiences)."""
    with _sub_lock:
        _event_seq[0] += 1
        evt = {"id": _event_seq[0], "type": event_type, "business_id": business_id,
               "ts": now_iso(), "data": data or {}}
        dead = []
        for sub in _subscribers:
            if audience == "admin":
                match = sub["role"] == "admin"
            elif audience == "business":
                match = sub["role"] != "admin" and sub["business_id"] == business_id
            else:
                match = sub["role"] == "admin" or sub["business_id"] == business_id
            if match:
                try:
                    sub["q"].put_nowait(evt)
                except queue.Full:
                    dead.append(sub)
        for sub in dead:
            _subscribers.remove(sub)
    return evt

def biz_identity(business_id):
    """Public identity subset broadcast on rename/profile change (v32)."""
    try:
        with _db_lock, db() as conn:
            row = conn.execute("SELECT * FROM businesses WHERE id=?", (business_id,)).fetchone()
        if not row:
            return {}
        d = dict(row)
        return {"business": {k: d.get(k) for k in
                ("id","name","type","location","logo","brand_color","ai_enabled",
                 "owner_name","owner_avatar","owner_title")}}
    except Exception:
        return {}

def subscriber_count():
    with _sub_lock:
        return len(_subscribers)



def now_iso():
    return datetime.now(timezone.utc).isoformat()


def db():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    # WAL + relaxed sync: much faster concurrent reads/writes on Render disk.
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA cache_size=-8000")
    conn.execute("PRAGMA temp_store=MEMORY")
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
            CREATE TABLE IF NOT EXISTS customers (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                business_id INTEGER NOT NULL,
                phone TEXT NOT NULL,
                name TEXT DEFAULT '', email TEXT DEFAULT '',
                tags TEXT DEFAULT '', notes TEXT DEFAULT '',
                vip INTEGER DEFAULT 0, source TEXT DEFAULT 'whatsapp',
                first_seen TEXT, last_seen TEXT,
                total_messages INTEGER DEFAULT 0,
                last_risk INTEGER, max_risk INTEGER,
                opt_in TEXT DEFAULT 'unknown',
                created_at TEXT, updated_at TEXT,
                UNIQUE(business_id, phone)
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
        if "logo" not in bcols:
            conn.execute("ALTER TABLE businesses ADD COLUMN logo TEXT DEFAULT ''")
        if "brand_color" not in bcols:
            conn.execute("ALTER TABLE businesses ADD COLUMN brand_color TEXT DEFAULT '#14d3a2'")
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
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS team_members (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                business_id INTEGER NOT NULL, name TEXT NOT NULL,
                username TEXT UNIQUE NOT NULL, password_hash TEXT NOT NULL,
                role TEXT DEFAULT 'agent', permissions TEXT DEFAULT '[]',
                is_active INTEGER DEFAULT 1, last_login TEXT, last_active REAL,
                avatar_color TEXT DEFAULT '#38bdf8', created_at TEXT,
                token_version INTEGER DEFAULT 1);
            CREATE TABLE IF NOT EXISTS chat_assignments (
                business_id INTEGER NOT NULL, guest_number TEXT NOT NULL,
                assigned_key TEXT, assigned_name TEXT DEFAULT '',
                assigned_by TEXT DEFAULT '', assigned_at TEXT,
                status TEXT DEFAULT 'open', priority TEXT DEFAULT 'normal',
                labels TEXT DEFAULT '', updated_at TEXT,
                PRIMARY KEY (business_id, guest_number));
            CREATE TABLE IF NOT EXISTS chat_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                business_id INTEGER, guest_number TEXT,
                actor_type TEXT, actor_id INTEGER, actor_name TEXT,
                event_type TEXT, detail TEXT, created_at TEXT);
        """)
        for _col,_ddl in [("author_type","TEXT"),("author_id","INTEGER"),
                          ("author_name","TEXT"),("author_key","TEXT")]:
            if _col not in cols:
                conn.execute(f"ALTER TABLE messages ADD COLUMN {_col} {_ddl}")
        for _col,_ddl in [("wa_inbound_id","TEXT"),("msg_type","TEXT DEFAULT 'text'"),
                          ("media_id","TEXT")]:
            if _col not in cols:
                conn.execute(f"ALTER TABLE messages ADD COLUMN {_col} {_ddl}")
        conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_msg_wa_inbound "
                     "ON messages(wa_inbound_id) WHERE wa_inbound_id IS NOT NULL")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_msg_thread "
                     "ON messages(business_id,guest_number,id)")
        for _idx in (
            "CREATE INDEX IF NOT EXISTS idx_msg_biz_id ON messages(business_id,id)",
            "CREATE INDEX IF NOT EXISTS idx_msg_risk ON messages(business_id,risk,id)",
            "CREATE INDEX IF NOT EXISTS idx_msg_created ON messages(created_at,business_id)",
            "CREATE INDEX IF NOT EXISTS idx_msg_wa ON messages(wa_message_id)",
            "CREATE INDEX IF NOT EXISTS idx_cust_biz_phone ON customers(business_id,phone)",
            "CREATE INDEX IF NOT EXISTS idx_assign_biz ON chat_assignments(business_id,assigned_key,status,priority)",
            "CREATE INDEX IF NOT EXISTS idx_events_thread ON chat_events(business_id,guest_number,id)",
            "CREATE INDEX IF NOT EXISTS idx_team_biz ON team_members(business_id,is_active)",
        ):
            conn.execute(_idx)
        conn.execute("CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT)")
        acols=[r[1] for r in conn.execute("PRAGMA table_info(chat_assignments)").fetchall()]
        for _col in ("pinned","archived"):
            if _col not in acols:
                conn.execute(f"ALTER TABLE chat_assignments ADD COLUMN {_col} INTEGER DEFAULT 0")
        if "auto_assign" not in bcols:
            conn.execute("ALTER TABLE businesses ADD COLUMN auto_assign TEXT DEFAULT 'off'")
        if "auto_pause_on_human_reply" not in bcols:
            conn.execute("ALTER TABLE businesses ADD COLUMN auto_pause_on_human_reply INTEGER DEFAULT 1")
        mcols=[r[1] for r in conn.execute("PRAGMA table_info(messages)").fetchall()]
        for _col,_ddl in [("media_file_id","INTEGER"),("media_mime","TEXT"),
                          ("media_filename","TEXT"),("media_size","INTEGER"),
                          ("media_caption","TEXT")]:
            if _col not in mcols:
                conn.execute(f"ALTER TABLE messages ADD COLUMN {_col} {_ddl}")
        conn.execute("""CREATE TABLE IF NOT EXISTS media_files (
            id INTEGER PRIMARY KEY AUTOINCREMENT, business_id INTEGER NOT NULL,
            guest_number TEXT, message_id INTEGER, wa_media_id TEXT,
            mime TEXT, filename TEXT, size INTEGER, data BLOB,
            direction TEXT DEFAULT 'in', created_at TEXT)""")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_media_msg ON media_files(message_id)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_media_wa ON media_files(wa_media_id)")
        ucols=[r[1] for r in conn.execute("PRAGMA table_info(business_users)").fetchall()]
        if "token_version" not in ucols:
            conn.execute("ALTER TABLE business_users ADD COLUMN token_version INTEGER DEFAULT 1")
        # v23 profiles/avatars (WhatsApp API gives profile NAME only, never DP photo)
        for _tbl,_cols in (
            ("team_members",[("avatar","TEXT DEFAULT ''"),("title","TEXT DEFAULT ''"),
                             ("phone","TEXT DEFAULT ''"),("email","TEXT DEFAULT ''"),
                             ("bio","TEXT DEFAULT ''")]),
            ("customers",[("avatar","TEXT DEFAULT ''"),("wa_name","TEXT DEFAULT ''")]),
            ("businesses",[("owner_name","TEXT DEFAULT ''"),("owner_avatar","TEXT DEFAULT ''"),
                           ("owner_title","TEXT DEFAULT ''"),("owner_phone","TEXT DEFAULT ''"),
                           ("owner_email","TEXT DEFAULT ''")])):
            _have=[r[1] for r in conn.execute(f"PRAGMA table_info({_tbl})").fetchall()]
            for _col,_ddl in _cols:
                if _col not in _have:
                    conn.execute(f"ALTER TABLE {_tbl} ADD COLUMN {_col} {_ddl}")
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
        billing_init(conn)
        _backfill_customers(conn)
    print("DB READY", DB_PATH, flush=True)


# ------------------------------------------------------------ customers CRM
def normalize_phone(raw):
    """Normalize to international digits. UAE local 05x -> 9715x.
    Returns '' if invalid (needs country code, 7-15 digits)."""
    d = re.sub(r"\D", "", str(raw or ""))
    if d.startswith("00"):
        d = d[2:]
    if re.fullmatch(r"05\d{8}", d):
        d = "971" + d[1:]
    elif re.fullmatch(r"5\d{8}", d):
        d = "971" + d
    if not (7 <= len(d) <= 15) or d.startswith("0"):
        return ""
    return d

def norm_guest(raw):
    """Canonical guest key everywhere: international digits only.
    +971 58..., 97158..., 058... all map to the same thread/customer."""
    return normalize_phone(raw) or re.sub(r"\D", "", str(raw or ""))

def kv_set(k, v):
    with _db_lock, db() as conn:
        conn.execute("INSERT OR REPLACE INTO kv VALUES (?,?)", (k, str(v)))

def kv_get(k, default=""):
    with _db_lock, db() as conn:
        r = conn.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
    return r["v"] if r else default

def validate_logo(value):
    """Returns (ok, error). Logo stored as data URL, max ~200KB."""
    v = str(value or "")
    if not v:
        return True, ""
    m = re.match(r"^data:image/(png|jpeg|jpg|webp|gif);base64,([A-Za-z0-9+/=\s]+)$", v)
    if not m:
        return False, "Logo must be a PNG, JPG, WEBP or GIF image"
    if len(v) > 280_000:
        return False, "Logo is too large (max about 200KB after resize)"
    try:
        base64.b64decode(m.group(2), validate=True)
    except Exception:
        return False, "Logo image data is invalid"
    return True, ""

def validate_avatar(value):
    """Avatar photo as small data URL (client resizes to ~160px JPEG).
    Cap ~48k chars ≈ 36KB so lists stay fast. Empty = initials fallback."""
    v = str(value or "")
    if not v:
        return True, ""
    m = re.match(r"^data:image/(png|jpeg|jpg|webp|gif);base64,([A-Za-z0-9+/=\s]+)$", v)
    if not m:
        return False, "Profile photo must be a PNG, JPG, WEBP or GIF image"
    if len(v) > 48000:
        return False, "Profile photo is too large after resize (max about 36KB)"
    try:
        base64.b64decode(m.group(2), validate=True)
    except Exception:
        return False, "Profile photo data is invalid"
    return True, ""

def clean_profile_fields(data, prefix=""):
    """Extract optional profile fields; returns (fields_dict, error)."""
    out = {}
    for f, cap in (("title",60),("phone",30),("email",120),("bio",300)):
        key = prefix + f
        if key in data:
            out[f] = str(data.get(key) or "").strip()[:cap]
    if out.get("email") and not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", out["email"]):
        return None, "Email address looks invalid"
    akey = prefix + "avatar"
    if akey in data:
        ok, err = validate_avatar(data.get(akey, ""))
        if not ok:
            return None, err
        out["avatar"] = str(data.get(akey) or "")
    return out, ""

def validate_color(value):
    v = str(value or "").strip()
    return v if re.fullmatch(r"#[0-9a-fA-F]{6}", v) else "#14d3a2"

def _sync_guest_note(conn, business_id, phone, name, tags, notes, vip):
    conn.execute(
        """INSERT INTO guest_notes VALUES (?,?,?,?,?,?,?)
           ON CONFLICT(business_id,guest_number) DO UPDATE SET
           name=excluded.name,tags=excluded.tags,notes=excluded.notes,
           vip=excluded.vip,updated_at=excluded.updated_at""",
        (business_id, phone, name or "", tags or "", notes or "",
         1 if vip else 0, now_iso()))

def _customer_row(conn, business_id, phone):
    return conn.execute("SELECT * FROM customers WHERE business_id=? AND phone=?",
                        (business_id, phone)).fetchone()

def upsert_customer(business_id, phone_raw, name="", email="", tags="", notes="",
                    vip=None, opt_in=None, source="whatsapp",
                    count_message=False, risk=None, conn=None, wa_name=""):
    """Create or update a customer; returns (customer_dict, created_bool).
    Empty fields never overwrite saved data. Keeps guest_notes in sync."""
    phone = normalize_phone(phone_raw) or re.sub(r"\D", "", str(phone_raw or ""))
    if not business_id or not phone:
        return None, False
    own = conn is None
    if own:
        ctx = _db_lock; ctx.acquire()
        conn = db()
    try:
        row = _customer_row(conn, business_id, phone)
        now = now_iso()
        created = row is None
        if created:
            note = conn.execute("SELECT * FROM guest_notes WHERE business_id=? AND guest_number=?",
                                (business_id, phone)).fetchone()
            conn.execute(
                """INSERT INTO customers (business_id,phone,name,email,tags,notes,vip,source,
                   first_seen,last_seen,total_messages,last_risk,max_risk,opt_in,created_at,updated_at,wa_name)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (business_id, phone, (name or (note["name"] if note else "") or wa_name)[:80],
                 (email or "")[:120], (tags or (note["tags"] if note else ""))[:300],
                 (notes or (note["notes"] if note else ""))[:3000],
                 1 if (vip if vip is not None else (note["vip"] if note else 0)) else 0,
                 source or "whatsapp", now, now, 1 if count_message else 0,
                 risk, risk, opt_in or "unknown", now, now, (wa_name or "")[:80]))
        else:
            sets, vals = ["last_seen=?", "updated_at=?"], [now, now]
            for field, val, cap in (("name", name, 80), ("email", email, 120),
                                    ("tags", tags, 300), ("notes", notes, 3000)):
                if val:
                    sets.append(f"{field}=?"); vals.append(str(val)[:cap])
            if wa_name:
                # WhatsApp profile name: always refresh wa_name; only fill
                # display name when staff haven't saved one (never overwrite).
                sets.append("wa_name=?"); vals.append(str(wa_name)[:80])
                if not (row["name"] or "").strip() and not name:
                    sets.append("name=?"); vals.append(str(wa_name)[:80])
            if vip is not None:
                sets.append("vip=?"); vals.append(1 if vip else 0)
            if opt_in:
                sets.append("opt_in=?"); vals.append(opt_in)
            if count_message:
                sets.append("total_messages=COALESCE(total_messages,0)+1")
            if risk is not None:
                sets.append("last_risk=?"); vals.append(risk)
                sets.append("max_risk=MAX(COALESCE(max_risk,0),?)"); vals.append(risk)
            conn.execute(f"UPDATE customers SET {','.join(sets)} WHERE id=?",
                         (*vals, row["id"]))
        row = _customer_row(conn, business_id, phone)
        _sync_guest_note(conn, business_id, phone, row["name"], row["tags"],
                         row["notes"], row["vip"])
        if own:
            conn.commit()
        return dict(row), created
    finally:
        if own:
            conn.close(); _db_lock.release()

def _backfill_customers(conn):
    """Build customer list from existing chats + guest notes (idempotent)."""
    try:
        pairs = conn.execute(
            """SELECT business_id, guest_number, COUNT(*) c, MIN(created_at) f,
               MAX(created_at) l, MAX(risk) mr FROM messages
               WHERE role!='alert' AND guest_number!='' GROUP BY business_id, guest_number"""
        ).fetchall()
        for r in pairs:
            if _customer_row(conn, r["business_id"], r["guest_number"]):
                continue
            note = conn.execute("SELECT * FROM guest_notes WHERE business_id=? AND guest_number=?",
                                (r["business_id"], r["guest_number"])).fetchone()
            last_risk = conn.execute(
                """SELECT risk FROM messages WHERE business_id=? AND guest_number=?
                   AND risk IS NOT NULL ORDER BY id DESC LIMIT 1""",
                (r["business_id"], r["guest_number"])).fetchone()
            now = now_iso()
            conn.execute(
                """INSERT OR IGNORE INTO customers (business_id,phone,name,tags,notes,vip,source,
                   first_seen,last_seen,total_messages,last_risk,max_risk,opt_in,created_at,updated_at)
                   VALUES (?,?,?,?,?,?,'whatsapp',?,?,?,?,?,'unknown',?,?)""",
                (r["business_id"], r["guest_number"],
                 note["name"] if note else "", note["tags"] if note else "",
                 note["notes"] if note else "", note["vip"] if note else 0,
                 r["f"], r["l"], r["c"],
                 last_risk["risk"] if last_risk else None, r["mr"], now, now))
        for n in conn.execute("SELECT * FROM guest_notes").fetchall():
            if not _customer_row(conn, n["business_id"], n["guest_number"]):
                now = now_iso()
                conn.execute(
                    """INSERT OR IGNORE INTO customers (business_id,phone,name,tags,notes,vip,source,
                       first_seen,last_seen,total_messages,opt_in,created_at,updated_at)
                       VALUES (?,?,?,?,?,?,'manual',?,?,0,'unknown',?,?)""",
                    (n["business_id"], n["guest_number"], n["name"], n["tags"],
                     n["notes"], n["vip"], now, now, now, now))
    except Exception as exc:
        print("CUSTOMER BACKFILL ERROR:", repr(exc), flush=True)

def customer_view(conn, row):
    d = dict(row)
    agg = conn.execute(
        """SELECT COUNT(*) total, AVG(risk) avg_risk, MAX(risk) max_risk,
           MIN(created_at) first_seen, MAX(created_at) last_seen FROM messages
           WHERE business_id=? AND guest_number=? AND role!='alert'""",
        (d["business_id"], d["phone"])).fetchone()
    last_user = conn.execute(
        """SELECT MAX(created_at) t FROM messages WHERE business_id=? AND guest_number=?
           AND role='user'""", (d["business_id"], d["phone"])).fetchone()
    last_issue = conn.execute(
        """SELECT issue FROM messages WHERE business_id=? AND guest_number=?
           AND issue IS NOT NULL AND issue!='No issue' ORDER BY id DESC LIMIT 1""",
        (d["business_id"], d["phone"])).fetchone()
    biz = conn.execute("SELECT name FROM businesses WHERE id=?", (d["business_id"],)).fetchone()
    d["business_name"] = biz["name"] if biz else ""
    d["msg_count"] = agg["total"]
    d["avg_risk"] = round(agg["avg_risk"] or 0)
    if agg["max_risk"] is not None:
        d["max_risk"] = agg["max_risk"]
    d["last_issue"] = last_issue["issue"] if last_issue else None
    d["last_guest_at"] = last_user["t"]
    within = False
    if last_user["t"]:
        try:
            within = (datetime.now(timezone.utc) -
                      datetime.fromisoformat(last_user["t"])) < timedelta(hours=24)
        except Exception:
            within = False
    d["within_24h"] = within
    d["vip"] = bool(d["vip"])
    return d

def list_customers(business_id=None, q="", tag="", vip=None, opt_in="",
                   recent=False, high_risk=False, sort="recent"):
    with _db_lock, db() as conn:
        if business_id:
            rows = conn.execute("SELECT * FROM customers WHERE business_id=?",
                                (business_id,)).fetchall()
        else:
            rows = conn.execute("SELECT * FROM customers").fetchall()
        out = [customer_view(conn, r) for r in rows]
    q = (q or "").lower()
    week_ago = (datetime.now(timezone.utc) - timedelta(days=7)).isoformat()
    def keep(c):
        if q and q not in (c["phone"] + " " + (c["name"] or "") + " " +
                           (c["email"] or "") + " " + (c["tags"] or "") + " " +
                           (c["business_name"] or "")).lower():
            return False
        if tag and tag.lower() not in [t.strip().lower() for t in (c["tags"] or "").split(",")]:
            return False
        if vip is not None and c["vip"] != vip:
            return False
        if opt_in and c["opt_in"] != opt_in:
            return False
        if recent and (c["created_at"] or "") < week_ago:
            return False
        if high_risk and (c["max_risk"] or 0) < 60:
            return False
        return True
    out = [c for c in out if keep(c)]
    if sort == "name":
        out.sort(key=lambda c: (c["name"] or c["phone"]).lower())
    elif sort == "risk":
        out.sort(key=lambda c: -(c["max_risk"] or 0))
    elif sort == "messages":
        out.sort(key=lambda c: -c["msg_count"])
    else:
        out.sort(key=lambda c: c["last_seen"] or "", reverse=True)
    return out

def customer_stats(business_id=None):
    custs = list_customers(business_id)
    week_ago = (datetime.now(timezone.utc) - timedelta(days=7)).isoformat()
    tags = {}
    for c in custs:
        for t in (c["tags"] or "").split(","):
            t = t.strip()
            if t:
                tags[t] = tags.get(t, 0) + 1
    return {"customers_total": len(custs),
            "customers_new_week": sum(1 for c in custs if (c["created_at"] or "") >= week_ago),
            "customers_vip": sum(1 for c in custs if c["vip"]),
            "customers_opted_in": sum(1 for c in custs if c["opt_in"] == "yes"),
            "top_tags": sorted(({"tag": k, "count": v} for k, v in tags.items()),
                               key=lambda x: -x["count"])[:8],
            "recent_customers": custs[:5]}

def import_customers(business_id, rows):
    created = updated = skipped = 0
    errors = []
    for i, r in enumerate(rows[:5000]):
        phone = normalize_phone(r.get("phone") or r.get("mobile") or
                                r.get("whatsapp") or r.get("number") or "")
        if not phone:
            skipped += 1
            if len(errors) < 20:
                errors.append({"row": i + 2, "error": "Invalid phone (use country code, e.g. 9715…)"})
            continue
        vip_raw = str(r.get("vip") or "").strip().lower()
        opt_raw = str(r.get("opt_in") or r.get("opt-in") or "").strip().lower()
        _cust, was_created = upsert_customer(
            business_id, phone, name=str(r.get("name") or "")[:80],
            wa_name=str(r.get("wa_name") or "")[:80],
            email=str(r.get("email") or "")[:120], tags=str(r.get("tags") or "")[:300],
            notes=str(r.get("notes") or "")[:3000],
            vip=(vip_raw in ("1", "yes", "true", "vip")) if vip_raw else None,
            opt_in=opt_raw if opt_raw in ("yes", "no", "unknown") else None,
            source="import")
        if r.get("avatar"):
            ok, _err = validate_avatar(r.get("avatar"))
            if ok and _cust:
                with _db_lock, db() as conn:
                    conn.execute("UPDATE customers SET avatar=? WHERE id=?",
                                 (str(r["avatar"]), _cust["id"]))
        if was_created:
            created += 1
        else:
            updated += 1
    return {"created": created, "updated": updated, "skipped": skipped, "errors": errors}

def customers_csv(custs):
    buf = io.StringIO()
    fields = ["name", "wa_name", "phone", "email", "tags", "notes", "vip", "opt_in", "source",
              "business_name", "first_seen", "last_seen", "total_messages", "max_risk"]
    w = csv.DictWriter(buf, fieldnames=fields, extrasaction="ignore")
    w.writeheader()
    for c in custs:
        row = dict(c)
        row["vip"] = "yes" if c["vip"] else "no"
        row["total_messages"] = c["msg_count"]
        w.writerow(row)
    return buf.getvalue()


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


def store_message(business_id, guest, role, text, risk=None, issue=None, manual_mode=0, status=None, author=None, wa_inbound_id=None, msg_type="text", media_id=None, media_file_id=None, media_mime=None, media_filename=None, media_size=None, media_caption=None):
    author = author or {}
    guest = norm_guest(guest)
    with _db_lock, db() as conn:
        cur = conn.execute(
            "INSERT INTO messages (business_id,guest_number,role,text,risk,issue,created_at,manual_mode,status,author_type,author_id,author_name,author_key,wa_inbound_id,msg_type,media_id,media_file_id,media_mime,media_filename,media_size,media_caption) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (business_id, guest, role, text, risk, issue, now_iso(), 1 if manual_mode else 0,
             status or ("received" if role == "user" else "sending"),
             author.get("type"), author.get("id"), author.get("name"), author.get("key"),
             wa_inbound_id, msg_type or "text", media_id, media_file_id,
             media_mime, media_filename, media_size, media_caption),
        )
        return cur.lastrowid

def message_row(message_id):
    with _db_lock, db() as conn:
        r = conn.execute("SELECT * FROM messages WHERE id=?", (message_id,)).fetchone()
    return dict(r) if r else None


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
    guest = norm_guest(guest)
    with _db_lock, db() as conn:
        cust = _customer_row(conn, business_id, guest)
        note = conn.execute("SELECT * FROM guest_notes WHERE business_id=? AND guest_number=?",
                            (business_id, guest)).fetchone()
        if cust:
            note = {"name": cust["name"], "tags": cust["tags"],
                    "notes": cust["notes"], "vip": cust["vip"]}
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
    if cust:
        d.update({"customer_id": cust["id"], "email": cust["email"],
                  "opt_in": cust["opt_in"], "source": cust["source"],
                  "avatar": cust["avatar"] if "avatar" in cust.keys() else "",
                  "wa_name": cust["wa_name"] if "wa_name" in cust.keys() else ""})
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
    guest = norm_guest(guest)
    with _db_lock, db() as conn:
        conn.execute("INSERT OR REPLACE INTO guest_reads VALUES (?,?,?,?)",
                     (business_id, guest, reader, now_iso()))


def _like_escape(q):
    return q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")

def search_messages(q, business_id=None, limit=50):
    """Grouped global search: guests/customers, messages, issues/alerts.
    Root-cause fix: old search only scanned message text, so searching a
    guest NAME or tag found nothing and results looked broken."""
    q = (q or "").strip()
    empty = {"guests": [], "customers": [], "messages": [], "issues": [], "alerts": [], "query": q}
    if len(q) < 2:
        return empty
    like = f"%{_like_escape(q)}%"
    digits = re.sub(r"\D", "", q)
    dlike = f"%{digits}%" if digits else like
    bf = " AND m.business_id=?" if business_id else ""
    bp = (business_id,) if business_id else ()
    cbf = " AND c.business_id=?" if business_id else ""
    with _db_lock, db() as conn:
        msgs = [dict(r) for r in conn.execute(
            f"""SELECT m.*, b.name AS business_name, c.name AS guest_name, c.avatar AS guest_avatar, c.wa_name AS guest_wa_name, c.vip AS guest_vip
                FROM messages m LEFT JOIN businesses b ON b.id=m.business_id
                LEFT JOIN customers c ON c.business_id=m.business_id AND c.phone=m.guest_number
                WHERE m.role!='alert' AND (m.text LIKE ? ESCAPE '\\'
                  OR m.guest_number LIKE ? OR COALESCE(m.issue,'') LIKE ? ESCAPE '\\'
                  OR COALESCE(c.name,'') LIKE ? ESCAPE '\\'
                  OR COALESCE(c.tags,'') LIKE ? ESCAPE '\\'){bf}
                ORDER BY m.id DESC LIMIT ?""",
            (like, dlike, like, like, like, *bp, limit)).fetchall()]
        custs = [dict(r) for r in conn.execute(
            f"""SELECT c.*, b.name AS business_name FROM customers c
                LEFT JOIN businesses b ON b.id=c.business_id
                WHERE (c.name LIKE ? ESCAPE '\\' OR c.phone LIKE ?
                  OR c.email LIKE ? ESCAPE '\\' OR c.tags LIKE ? ESCAPE '\\'
                  OR c.notes LIKE ? ESCAPE '\\' OR COALESCE(c.wa_name,'') LIKE ? ESCAPE '\\'){cbf}
                ORDER BY c.last_seen DESC LIMIT 30""",
            (like, dlike, like, like, like, like, *bp)).fetchall()]
        issues = [dict(r) for r in conn.execute(
            f"""SELECT m.*, b.name AS business_name, c.name AS guest_name, c.avatar AS guest_avatar, c.wa_name AS guest_wa_name, c.vip AS guest_vip
                FROM messages m LEFT JOIN businesses b ON b.id=m.business_id
                LEFT JOIN customers c ON c.business_id=m.business_id AND c.phone=m.guest_number
                WHERE m.role='user' AND COALESCE(m.issue,'')!=''
                  AND m.issue!='No issue'
                  AND (m.issue LIKE ? ESCAPE '\\' OR m.text LIKE ? ESCAPE '\\'){bf}
                ORDER BY m.risk DESC, m.id DESC LIMIT 30""",
            (like, like, *bp)).fetchall()]
    # strip any blob-ish fields defensively
    for group in (msgs, custs, issues):
        for r in group:
            r.pop("data", None)
    guests = []
    seen = set()
    for c in custs:
        key = (c["business_id"], c["phone"])
        if key in seen: continue
        seen.add(key)
        guests.append({"business_id": c["business_id"], "guest_number": c["phone"],
                       "guest_name": c.get("name") or "", "business_name": c.get("business_name"),
                       "tags": c.get("tags") or "", "vip": c.get("vip"),
                       "avatar": c.get("avatar") or "", "wa_name": c.get("wa_name") or "",
                       "last_risk": c.get("last_risk"), "last_seen": c.get("last_seen")})
    for m in msgs:
        key = (m["business_id"], m["guest_number"])
        if key in seen: continue
        seen.add(key)
        guests.append({"business_id": m["business_id"], "guest_number": m["guest_number"],
                       "guest_name": m.get("guest_name") or "",
                       "business_name": m.get("business_name"), "tags": "",
                       "avatar": m.get("guest_avatar") or "",
                       "wa_name": m.get("guest_wa_name") or "", "vip": m.get("guest_vip"),
                       "last_risk": m.get("risk"), "last_seen": m.get("created_at")})
    return {"guests": guests[:30], "customers": custs, "messages": msgs,
            "issues": issues, "alerts": issues, "query": q}



def history_for(business_id, guest, limit=12):
    guest = norm_guest(guest)
    with _db_lock, db() as conn:
        rows = conn.execute(
            """SELECT role,text FROM messages WHERE business_id=? AND guest_number=?
               AND role IN ('user','assistant') ORDER BY id DESC LIMIT ?""",
            (business_id, guest, limit),
        ).fetchall()
    return [{"role": r["role"], "content": r["text"]} for r in reversed(rows)]


def is_paused(business_id, guest):
    guest = norm_guest(guest)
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
        f"{GROQ_BASE}/chat/completions",
        data=json.dumps(body).encode(),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {GROQ_API_KEY}",
            "User-Agent": "ServeWisely/4.0",
        },
        method="POST",
    )
    if USE_SURROGATE:
        add_surrogate_to_request(req, "custom.groq", allowed_hosts=[urlparse(GROQ_BASE).hostname or "api.groq.com"])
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
        f"{GRAPH_BASE}/{path}",
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json",
                 "Authorization": f"Bearer {WHATSAPP_TOKEN}",
                 "User-Agent": "ServeWisely/7.0"},
        method=method)
    if USE_SURROGATE:
        add_surrogate_to_request(req, "custom.whatsapp", allowed_hosts=[urlparse(GRAPH_BASE).hostname or "graph.facebook.com"])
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


def send_whatsapp_template(phone_number_id, to, template="hello_world", language="en_US"):
    to = _digits(to)
    if not phone_number_id:
        raise WhatsAppError("No WhatsApp phone_number_id configured for this business")
    if not to:
        raise WhatsAppError("Recipient number is empty")
    if not WHATSAPP_TOKEN and not USE_SURROGATE:
        raise WhatsAppError("WHATSAPP_TOKEN is not set in Render Environment", code="190", http_status=401)
    body = {"messaging_product": "whatsapp", "recipient_type": "individual", "to": to,
            "type": "template",
            "template": {"name": template or "hello_world",
                         "language": {"code": language or "en_US"}}}
    return _graph_request("POST", f"{phone_number_id}/messages", body)

def deliver_template(biz, guest, template="hello_world", language="en_US", actor=None):
    _gate = feature_gate(biz["id"], "templates") or read_only_gate(biz["id"], "send templates")
    if _gate:
        return {"ok": False, "status": "failed", "error": _gate[1]["error"],
                "code": _gate[1].get("code"), "feature": "templates"}
    text = f"Template: {template or 'hello_world'}"
    mid = store_message(biz["id"], guest, "manual", text, status="sending", author=actor)
    paused_now = maybe_auto_pause(biz, guest, actor) if actor else False
    publish("manual_reply", biz["id"], {"guest": guest, "text": text, "message_id": mid,
            "business_name": biz["name"], "role": "manual", "status": "sending",
            "template": template})
    try:
        resp = send_whatsapp_template(biz["phone_number_id"], guest, template, language)
        wamid = ((resp.get("messages") or [{}])[0]).get("id")
        update_delivery(mid, "sent", wa_message_id=wamid)
        _record_token_result(True, biz["phone_number_id"])
        publish("delivery_update", biz["id"], {"guest": guest, "message_id": mid,
                "status": "sent", "wa_message_id": wamid, "kind": "template",
                "business_name": biz["name"]})
        return {"ok": True, "status": "sent", "message_id": mid, "wa_message_id": wamid, "paused": paused_now or is_paused(biz["id"], guest)}
    except WhatsAppError as exc:
        update_delivery(mid, "failed", error=exc)
        if exc.is_auth:
            _record_token_result(False, biz["phone_number_id"], exc)
            publish("token_health", biz["id"], {"status": "invalid",
                    "error_code": exc.code, "error_message": str(exc),
                    "fix_steps": TOKEN_FIX_STEPS, "business_name": biz["name"]})
        publish("delivery_update", biz["id"], {"guest": guest, "message_id": mid,
                "status": "failed", "error_code": exc.code, "error_message": str(exc),
                "kind": "template", "business_name": biz["name"]})
        return {"ok": False, "status": "failed", "message_id": mid,
                "error_code": exc.code, "error": str(exc), "paused": paused_now or is_paused(biz["id"], guest)}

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


_STATUS_RANK = {"sending": 0, "failed": 0, "sent": 1, "delivered": 2, "read": 3}
def handle_status_webhook(phone_number_id, st):
    """Meta delivery receipts: sent -> delivered -> read ticks.
    Never downgrade (read stays read), never create a message."""
    wamid = st.get("id")
    status = (st.get("status") or "").lower()
    if not wamid or status not in _STATUS_RANK:
        return
    biz = get_business_by_phone(phone_number_id)
    with _db_lock, db() as conn:
        row = conn.execute("SELECT * FROM messages WHERE wa_message_id=?",
                           (wamid,)).fetchone()
        if not row:
            print(f"STATUS for unknown wamid={wamid} status={status}", flush=True)
            return
        cur = row["status"] or "sent"
        if status != "failed" and _STATUS_RANK.get(status, 0) < _STATUS_RANK.get(cur, 0):
            return
        err = None
        errs = st.get("errors") or []
        if status == "failed" and errs:
            err = errs[0]
        conn.execute("UPDATE messages SET status=?, error_code=?, error_message=? WHERE id=?",
                     (status,
                      str(err.get("code")) if err else row["error_code"],
                      (err.get("title") or err.get("message")) if err else row["error_message"],
                      row["id"]))
        guest, mid, bid = row["guest_number"], row["id"], row["business_id"]
    publish("delivery_update", bid, {"guest": guest, "message_id": mid,
            "status": status, "wa_message_id": wamid, "kind": "status_webhook",
            "business_name": biz["name"] if biz else ""})
    print(f"DELIVERY STATUS msg={mid} guest=+{guest} -> {status}", flush=True)

def extract_guest_message(msg):
    """Every WhatsApp message type becomes a visible inbox bubble.
    Returns (text, msg_type, media_id)."""
    mtype = msg.get("type") or "text"
    if mtype == "text":
        return (msg.get("text") or {}).get("body", ""), "text", None
    if mtype in ("image", "video", "document"):
        m = msg.get(mtype) or {}
        icon = {"image": "🖼️ Photo", "video": "🎬 Video", "document": "📄 Document"}[mtype]
        cap = (m.get("caption") or "").strip()
        name = (m.get("filename") or "").strip()
        label = icon + (f": {name}" if name else "") + (f" — {cap}" if cap else "")
        return label, mtype, m.get("id")
    if mtype in ("audio", "voice"):
        return "🎤 Voice note", mtype, (msg.get(mtype) or {}).get("id")
    if mtype == "sticker":
        return "🌟 Sticker", mtype, (msg.get("sticker") or {}).get("id")
    if mtype == "location":
        loc = msg.get("location") or {}
        label = "📍 Location"
        if loc.get("name"): label += f": {loc['name']}"
        if loc.get("address"): label += f" — {loc['address']}"
        if loc.get("latitude") is not None:
            label += f" ({loc.get('latitude')}, {loc.get('longitude')})"
        return label, mtype, None
    if mtype == "contacts":
        names = [((c.get("name") or {}).get("formatted_name") or "Contact")
                 for c in (msg.get("contacts") or [])]
        return "👤 Shared contact: " + ", ".join(names or ["Contact"]), mtype, None
    if mtype == "button":
        return (msg.get("button") or {}).get("text") or "🔘 Button reply", mtype, None
    if mtype == "interactive":
        inter = msg.get("interactive") or {}
        reply = inter.get("button_reply") or inter.get("list_reply") or {}
        return reply.get("title") or reply.get("id") or "🔘 Interactive reply", mtype, None
    if mtype == "reaction":
        r = msg.get("reaction") or {}
        return f"Reacted {r.get('emoji') or '❤️'} to a message", mtype, None
    if mtype == "order":
        return "🛒 WhatsApp order received", mtype, None
    if mtype == "system":
        return "ℹ️ " + ((msg.get("system") or {}).get("body") or "System message"), mtype, None
    return f"💬 {mtype} message", mtype, None

def prepare_guest_message(phone_number_id, guest, text, wa_inbound_id=None,
                          msg_type="text", media_id=None, guest_name=""):
    """Store + publish synchronously in arrival order. Dedupe by wamid:
    Meta retries the same webhook - it must never create a second bubble,
    a second AI reply, or inflate customer counts."""
    guest = norm_guest(guest)
    biz = get_business_by_phone(phone_number_id)
    if not biz:
        print("NO BUSINESS for phone_number_id", phone_number_id, flush=True)
        return None
    if wa_inbound_id:
        with _db_lock, db() as conn:
            dup = conn.execute("SELECT id FROM messages WHERE wa_inbound_id=?",
                               (wa_inbound_id,)).fetchone()
        if dup:
            print(f"DUPLICATE WEBHOOK ignored wamid={wa_inbound_id} msg={dup['id']}", flush=True)
            return None
    paused = is_paused(biz["id"], guest)
    _bill_blocked = billing_ai_blocked(biz["id"])
    manual_mode = paused or not biz["ai_enabled"] or _bill_blocked
    print(f"MSG biz={biz['name']} (id={biz['id']}) guest=+{guest} type={msg_type} "
          f"manual_mode={manual_mode}: {text[:120]}", flush=True)
    cust, cust_created = upsert_customer(biz["id"], guest, name="",
                                         source="whatsapp", count_message=True,
                                         wa_name=guest_name or "")
    if cust_created:
        publish("customer_created", biz["id"], {"guest": guest, "customer": cust,
                "business_name": biz["name"]})
    maybe_auto_assign(biz["id"], guest)
    # A new guest message reopens an archived chat.
    with _db_lock, db() as conn:
        conn.execute("UPDATE chat_assignments SET archived=0 WHERE business_id=? "
                     "AND guest_number=? AND COALESCE(archived,0)=1", (biz["id"], guest))
    try:
        mid = store_message(biz["id"], guest, "user", text, manual_mode=manual_mode,
                            wa_inbound_id=wa_inbound_id, msg_type=msg_type,
                            media_id=media_id)
    except Exception as exc:  # unique wamid race = duplicate delivery
        print("STORE GUEST MSG duplicate/failed:", repr(exc), flush=True)
        return None
    row = message_row(mid) or {}
    publish("guest_message", biz["id"], {"guest": guest, "text": text, "message_id": mid,
            "business_name": biz["name"], "role": "user", "manual_mode": manual_mode,
            "paused": paused, "ai_enabled": bool(biz["ai_enabled"]),
            "created_at": row.get("created_at"), "msg_type": msg_type,
            "status": "received", "message": row})
    if manual_mode:
        publish("radar_analyzing", biz["id"], {"guest": guest, "message_id": mid,
                "business_name": biz["name"], "manual_mode": True})
    else:
        publish("ai_typing", biz["id"], {"guest": guest, "business_name": biz["name"]})
    return {"biz": biz, "guest": guest, "text": text, "mid": mid,
            "paused": paused, "manual_mode": manual_mode, "msg_type": msg_type}

def process_guest_analysis(ctx):
    biz, guest, text, mid = ctx["biz"], ctx["guest"], ctx["text"], ctx["mid"]
    manual_mode = ctx["manual_mode"]
    _ent = entitlements_for_business(biz["id"])
    _radar_on = bool(_ent["features"].get("radar_alerts"))
    _ai_on = bool(_ent["features"].get("ai_replies"))

    # Analyze risk/issue when AI or Radar is entitled (even paused).
    # With neither feature, keyword-score only for the record: no AI
    # reply, no Radar alert, no manager WhatsApp.
    reply, risk, issue, alert_manager, analysis_ok = "", 0, "No issue", False, False
    if not _ai_on and not _radar_on:
        risk, issue, alert_manager = keyword_risk(text)
        update_message_risk(mid, risk, issue)
        upsert_customer(biz["id"], guest, source="whatsapp", risk=risk)
        publish("risk_update", biz["id"], {"guest": guest, "message_id": mid,
                "risk": risk, "issue": issue, "business_name": biz["name"],
                "manual_mode": True, "entitlements_locked": True})
        print(f"ENTITLEMENTS LOCKED biz={biz['name']} status={_ent['status']} "
              f"plan={_ent['plan_name']} - no AI reply, no Radar alert", flush=True)
        return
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
    upsert_customer(biz["id"], guest, source="whatsapp", risk=risk)
    publish("risk_update", biz["id"], {"guest": guest, "message_id": mid, "risk": risk,
            "issue": issue, "business_name": biz["name"], "manual_mode": manual_mode})

    amid = None
    if not manual_mode and analysis_ok and reply:
        amid = store_message(biz["id"], guest, "assistant", reply, status="sending")
        _row = message_row(amid) or {}
        publish("ai_reply", biz["id"], {"guest": guest, "text": reply, "message_id": amid,
                "risk": risk, "issue": issue, "business_name": biz["name"],
                "role": "assistant", "status": "sending",
                "created_at": _row.get("created_at"), "message": _row})
        deliver_outgoing(biz, guest, amid, reply, kind="ai_reply")
    elif manual_mode:
        print("MANUAL MODE (paused/AI off) - Radar analyzed, no auto-reply. "
              f"risk={risk} issue={issue}", flush=True)

    if _radar_on and (alert_manager or risk >= 60):
        notify_admin(biz["id"], "radar_alert",
                     f"Radar alert {risk}% risk · {biz['name']}",
                     f"{issue} — guest +{guest}: \u201c{text[:140]}\u201d",
                     link_page="alerts",
                     link_params={"business_id": biz["id"], "guest": guest},
                     entity_type="message", entity_id=mid,
                     dedupe_key=f"radar:{mid}", category="radar")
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


_guest_locks = {}
_guest_locks_guard = threading.Lock()
def _guest_lock(business_id, guest):
    key = (business_id, norm_guest(guest))
    with _guest_locks_guard:
        return _guest_locks.setdefault(key, threading.Lock())

def process_guest_analysis_serial(ctx):
    """Serialize analysis per guest so rapid messages get AI replies in
    arrival order, never crossed."""
    with _guest_lock(ctx["biz"]["id"], ctx["guest"]):
        process_guest_analysis(ctx)

def handle_guest_message(phone_number_id, guest, text, **kw):
    ctx = prepare_guest_message(phone_number_id, guest, text, **kw)
    if ctx:
        process_guest_analysis_serial(ctx)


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

def create_session(role, business_id=None, username="", member_id=None):
    """Stateless signed session: survives redeploy/DB reset on free tier.
    Business sessions embed token_version so password reset/change/disable
    (which bump it) invalidate old tokens immediately."""
    ver = 1
    if role == "business":
        with _db_lock, db() as conn:
            if member_id:
                row = conn.execute(
                    "SELECT token_version FROM team_members WHERE id=? AND business_id=?",
                    (member_id, business_id)).fetchone()
            else:
                row = conn.execute(
                    "SELECT token_version FROM business_users WHERE username=? AND business_id=?",
                    (username, business_id)).fetchone()
            ver = (row["token_version"] if row and row["token_version"] else 1)
    payload = {"role": role, "business_id": business_id, "username": username,
               "member_id": member_id,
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
                    if sess.get("member_id"):
                        user = conn.execute(
                            "SELECT is_active, token_version FROM team_members "
                            "WHERE id=? AND business_id=?",
                            (sess.get("member_id"), sess.get("business_id"))).fetchone()
                    else:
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
              "hours", "location", "policies", "tone", "ai_enabled", "quick_replies",
              "logo", "brand_color", "auto_pause_on_human_reply"]


def thread_payload(business_id, guest, since=0, before=0, limit=200):
    """Authoritative thread window. Excludes manager-alert rows (they belong
    to the manager's phone, not this guest's chat). Latest `limit` messages
    in correct order; since_id = incremental; before = older-page cursor."""
    guest = norm_guest(guest)
    limit = max(1, min(int(limit or 200), 500))
    with _db_lock, db() as conn:
        base = ("FROM messages WHERE business_id=? AND guest_number=? "
                "AND role!='alert'")
        total = conn.execute(f"SELECT COUNT(*) c {base}", (business_id, guest)).fetchone()["c"]
        last = conn.execute(f"SELECT MAX(id) m {base}", (business_id, guest)).fetchone()["m"]
        last_guest = conn.execute(
            f"SELECT MAX(created_at) m {base} AND role='user'",
            (business_id, guest)).fetchone()["m"]
        if since:
            rows = conn.execute(
                f"SELECT * {base} AND id>? ORDER BY id LIMIT ?",
                (business_id, guest, since, limit)).fetchall()
        elif before:
            rows = list(reversed(conn.execute(
                f"SELECT * {base} AND id<? ORDER BY id DESC LIMIT ?",
                (business_id, guest, before, limit)).fetchall()))
        else:
            rows = list(reversed(conn.execute(
                f"SELECT * {base} ORDER BY id DESC LIMIT ?",
                (business_id, guest, limit)).fetchall()))
        msgs = [dict(r) for r in rows]
        events = [dict(r) for r in conn.execute(
            "SELECT * FROM chat_events WHERE business_id=? AND guest_number=? "
            "AND event_type!='replied' "
            "ORDER BY id DESC LIMIT 200", (business_id, guest)).fetchall()][::-1]
        events = _coalesce_events(events)
    payload = {"messages": msgs, "events": events,
            "meta": {"server_count": total, "last_message_id": last,
                     "oldest_id": msgs[0]["id"] if msgs else None,
                     "window_count": len(msgs), "last_guest_at": last_guest,
                     "guest": guest, "business_id": business_id,
                     "paused": is_paused(business_id, guest)}}
    if not since and not before:
        # v29: one payload for instant chat paint — assignment, members
        # and guest profile ride along instead of 2 extra fetches.
        try:
            cm = chat_meta(business_id, guest)
            payload["assignment"] = cm["assignment"]
            payload["members"] = cm["members"]
            payload["events"] = cm["events"]  # actor-avatar enriched
        except Exception:
            pass
        try:
            payload["guest_profile"] = guest_profile(business_id, guest)
        except Exception:
            pass
    return payload

def sync_health(business_id=None):
    with _db_lock, db() as conn:
        cond = " WHERE business_id=?" if business_id else ""
        params = (business_id,) if business_id else ()
        total = conn.execute(f"SELECT COUNT(*) c FROM messages{cond}", params).fetchone()["c"]
        last = conn.execute(f"SELECT MAX(id) m FROM messages{cond}", params).fetchone()["m"]
    times = sorted(_req_times[-100:])
    avg_ms = round(sum(times)/len(times),1) if times else None
    p95_ms = round(times[int(len(times)*0.95)-1],1) if len(times)>=20 else None
    return {"server_messages": total, "last_message_id": last,
            "last_webhook_at": kv_get("last_webhook_at"),
            "live_subscribers": subscriber_count(), "version": APP_VERSION,
            "voice_converter": bool(find_ffmpeg()),
            "perf": {"avg_response_ms": avg_ms, "p95_response_ms": p95_ms,
                     "samples": len(times)}}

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
        agg = conn.execute(f"""SELECT
            SUM(role='user' AND created_at LIKE ?) msgs,
            SUM(role='user' AND created_at LIKE ?) msgs_y,
            SUM(risk>=60 AND created_at LIKE ?) alerts,
            SUM(risk>=60 AND created_at LIKE ?) alerts_y,
            SUM(role='assistant' AND created_at LIKE ?) ai_replies,
            SUM(role='manual' AND created_at LIKE ?) manual,
            SUM(risk>=60 AND COALESCE(resolved,0)=0) unresolved,
            AVG(CASE WHEN risk IS NOT NULL AND created_at LIKE ? THEN risk END) avg_risk,
            SUM(risk IS NOT NULL AND risk<40 AND created_at LIKE ?) d_low,
            SUM(risk>=40 AND risk<60 AND created_at LIKE ?) d_med,
            SUM(risk>=60 AND risk<85 AND created_at LIKE ?) d_high,
            SUM(risk>=85 AND created_at LIKE ?) d_crit
            FROM messages WHERE 1=1{bf}""",
            (today+"%",yday+"%",today+"%",yday+"%",today+"%",today+"%",today+"%",
             today+"%",today+"%",today+"%",today+"%")+bp).fetchone()
        msgs,msgs_y,alerts,alerts_y = agg["msgs"] or 0,agg["msgs_y"] or 0,agg["alerts"] or 0,agg["alerts_y"] or 0
        ai_replies,manual,unresolved,avg = agg["ai_replies"] or 0,agg["manual"] or 0,agg["unresolved"] or 0,agg["avg_risk"]
        if business_id:
            paused = conn.execute("SELECT COUNT(*) c FROM paused_guests WHERE paused_until>? AND business_id=?", (time.time(), business_id)).fetchone()["c"]
        else:
            paused = conn.execute("SELECT COUNT(*) c FROM paused_guests WHERE paused_until>?", (time.time(),)).fetchone()["c"]
        dist = {"low":agg["d_low"] or 0,"medium":agg["d_med"] or 0,
                "high":agg["d_high"] or 0,"critical":agg["d_crit"] or 0}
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
            "recent_alerts":recent_alerts, **customer_stats(business_id),
            "env":{"WHATSAPP_TOKEN":bool(WHATSAPP_TOKEN),"GROQ_API_KEY":bool(GROQ_API_KEY),
                   "VERIFY_TOKEN":bool(VERIFY_TOKEN),"ADMIN_PASSWORD":ADMIN_PASSWORD!="servewisely-admin",
                   "PHONE_NUMBER_ID":bool(SEED_PHONE_NUMBER_ID),"MANAGER_NUMBER":bool(SEED_MANAGER_NUMBER)}}


def _coerce_risk(v):
    """Risk may be stored as int, '75', '75%' or NULL in old rows."""
    if v is None or v == "":
        return None
    try:
        return int(round(float(str(v).strip().rstrip("%"))))
    except Exception:
        return None

def admin_conversations(business_id=None, reader='admin'):
    """Conversation list in 2 queries total (was 1 + 8 per guest).
    Filter semantics exposed to UI:
      needs_reply: latest non-note message is from guest (awaiting AI/manual)
      high_risk:   latest scored risk > 60 (strictly above 60%)
      ai_paused:   guest paused OR business AI switched off
    """
    bf = "AND m.business_id=?" if business_id else ""
    bp = (business_id,) if business_id else ()
    now = time.time()
    with _db_lock, db() as conn:
        rows = conn.execute(f"""
            WITH agg AS (
              SELECT business_id, guest_number, COUNT(*) msg_count,
                     MAX(id) last_id, MAX(risk) max_risk
              FROM messages WHERE role IN ('user','assistant','manual') {bf.replace('m.','')}
              GROUP BY business_id, guest_number ORDER BY last_id DESC LIMIT 300)
            SELECT a.*, b.name business_name, b.ai_enabled,
              lm.text last_text, lm.role last_role, lm.created_at last_at,
              lm.status last_status,
              lr.risk latest_risk, lr.issue latest_issue,
              pg.paused_until, COALESCE(NULLIF(gn.name,''),cu.name) guest_name,
              COALESCE(NULLIF(gn.tags,''),cu.tags) tags, COALESCE(gn.vip,cu.vip) vip,
              cu.avatar guest_avatar, cu.wa_name guest_wa_name,
              tm.avatar assigned_avatar, tm.title assigned_title,
              tm.avatar_color assigned_color, tm.last_active assigned_last_active,
              b.owner_name, b.owner_avatar, b.owner_title,
              ca.assigned_key, ca.assigned_name, ca.status chat_status,
              ca.priority, ca.labels, ca.pinned, ca.archived,
              la.author_name last_actor_name, la.author_key last_actor_key,
              (SELECT COUNT(*) FROM messages u WHERE u.business_id=a.business_id
                 AND u.guest_number=a.guest_number AND u.role='user'
                 AND (gr.last_read_at IS NULL OR u.created_at>gr.last_read_at)) unread
            FROM agg a
            LEFT JOIN businesses b ON b.id=a.business_id
            LEFT JOIN messages lm ON lm.id=a.last_id
            LEFT JOIN messages lr ON lr.id=(SELECT id FROM messages
              WHERE business_id=a.business_id AND guest_number=a.guest_number
              AND role IN ('user','assistant','manual')
              AND risk IS NOT NULL ORDER BY id DESC LIMIT 1)
            LEFT JOIN paused_guests pg ON pg.business_id=a.business_id AND pg.guest_number=a.guest_number
            LEFT JOIN guest_notes gn ON gn.business_id=a.business_id AND gn.guest_number=a.guest_number
            LEFT JOIN guest_reads gr ON gr.business_id=a.business_id AND gr.guest_number=a.guest_number AND gr.reader=?
            LEFT JOIN chat_assignments ca ON ca.business_id=a.business_id AND ca.guest_number=a.guest_number
            LEFT JOIN customers cu ON cu.business_id=a.business_id AND cu.phone=a.guest_number
            LEFT JOIN team_members tm ON ca.assigned_key='member:'||tm.id AND tm.business_id=a.business_id
            LEFT JOIN messages la ON la.id=(SELECT id FROM messages
              WHERE business_id=a.business_id AND guest_number=a.guest_number
              AND role IN ('manual','note') ORDER BY id DESC LIMIT 1)
            ORDER BY COALESCE(ca.pinned,0) DESC, a.last_id DESC""",
            bp + (reader,)).fetchall()
        out=[]
        for r in rows:
            d=dict(r); d.pop("paused_until",None); out.append(d)
        for d,r in zip(out,rows):
            pu=r["paused_until"]
            d["paused"]=bool(pu and pu>now)
            d["ai_off"]=not bool(d.get("ai_enabled",1))
            d["ai_paused"]=bool(d["paused"] or d["ai_off"])
            d["needs_reply"]=bool(d.get("last_role")=="user")
            d["needs_attention"]=d["needs_reply"]
            d["high_risk"]=bool((_coerce_risk(d.get("latest_risk")) or 0)>60)
            d["risk"]=d.get("latest_risk")
            d["pinned"]=bool(d.get("pinned")); d["archived"]=bool(d.get("archived"))
            d["vip"]=bool(d.get("vip")); d["guest_name"]=d.get("guest_name") or ""
            d["tags"]=d.get("tags") or ""; d["assigned_name"]=d.get("assigned_name") or ""
            d["chat_status"]=d.get("chat_status") or "open"
            d["status"]=d["chat_status"]
            d["assignee_key"]=d.get("assigned_key") or ""
            d["priority"]=d.get("priority") or "normal"; d["labels"]=d.get("labels") or ""
            d["last_actor_name"]=d.get("last_actor_name") or ""
            d["last_actor_key"]=d.get("last_actor_key") or ""
            d["guest_avatar"]=d.get("guest_avatar") or ""
            d["guest_wa_name"]=d.get("guest_wa_name") or ""
            if (d.get("assigned_key") or "").startswith("owner:"):
                d["assigned_avatar"]=d.get("owner_avatar") or ""
                d["assigned_title"]=d.get("owner_title") or "Owner"
                d["assigned_name"]=d.get("assigned_name") or d.get("owner_name") or ""
                d["assigned_color"]="#14d3a2"; d["assigned_online"]=False
            else:
                d["assigned_avatar"]=d.get("assigned_avatar") or ""
                d["assigned_title"]=d.get("assigned_title") or ""
                d["assigned_color"]=d.get("assigned_color") or "#38bdf8"
                _la=d.pop("assigned_last_active",None)
                d["assigned_online"]=bool(_la and now-float(_la)<120)
            for _k in ("owner_name","owner_avatar","owner_title"):
                d.pop(_k,None)
        # v28: variant-number maps — paused/assignment/customer rows stored
        # under +971..., 971... or 058... must still match the canonical chat
        _vcond = " WHERE business_id=?" if business_id else ""
        _vmaps = {"paused": {}, "assign": {}, "cust": {}}
        for _r in conn.execute(
                f"SELECT business_id,guest_number,paused_until FROM paused_guests{_vcond}", bp):
            _k = (_r["business_id"], norm_guest(_r["guest_number"]))
            _vmaps["paused"][_k] = max(_vmaps["paused"].get(_k, 0), _r["paused_until"] or 0)
        for _r in conn.execute(
                f"SELECT * FROM chat_assignments{_vcond}", bp):
            _k = (_r["business_id"], norm_guest(_r["guest_number"]))
            if _k not in _vmaps["assign"] or _r["guest_number"] == _k[1]:
                _vmaps["assign"][_k] = dict(_r)
        for _r in conn.execute(
                f"SELECT business_id,phone,name,tags,vip,avatar,wa_name FROM customers{_vcond}", bp):
            _k = (_r["business_id"], norm_guest(_r["phone"]))
            if _k not in _vmaps["cust"] or _r["phone"] == _k[1]:
                _vmaps["cust"][_k] = dict(_r)
        seen={(c["business_id"],c["guest_number"]) for c in out}
        cust_rows=conn.execute(
            """SELECT c.*, b.name business_name, b.ai_enabled,
                 ca.assigned_key, ca.assigned_name, ca.status chat_status,
                 ca.priority, ca.labels, ca.pinned, ca.archived,
                 pg.paused_until
               FROM customers c LEFT JOIN businesses b ON b.id=c.business_id
               LEFT JOIN chat_assignments ca ON ca.business_id=c.business_id AND ca.guest_number=c.phone
               LEFT JOIN paused_guests pg ON pg.business_id=c.business_id AND pg.guest_number=c.phone"""
            + (" WHERE c.business_id=?" if business_id else ""),
            bp).fetchall()
        for c in cust_rows:
            if (c["business_id"],c["phone"]) in seen: continue
            pu=c["paused_until"]; paused=bool(pu and pu>now)
            ai_off=not bool(c["ai_enabled"] if c["ai_enabled"] is not None else 1)
            out.append({"business_id":c["business_id"],"business_name":c["business_name"],
                "guest_name":c["name"],"tags":c["tags"],"vip":bool(c["vip"]),"unread":0,
                "guest_number":c["phone"],"msg_count":0,"last_id":0,
                "guest_avatar":(c["avatar"] if "avatar" in c.keys() else "") or "",
                "guest_wa_name":(c["wa_name"] if "wa_name" in c.keys() else "") or "",
                "assigned_avatar":"","assigned_title":"","assigned_color":"#38bdf8",
                "assigned_online":False,
                "max_risk":c["max_risk"],"latest_risk":c["last_risk"],"latest_issue":None,
                "last_text":"New customer — start the conversation","last_role":"",
                "last_at":c["created_at"] or "","needs_attention":False,"needs_reply":False,
                "high_risk":bool((_coerce_risk(c["last_risk"]) or 0)>60),"risk":_coerce_risk(c["last_risk"]),
                "paused":paused,"ai_off":ai_off,"ai_paused":bool(paused or ai_off),
                "is_new_customer":True,
                "assigned_key":c["assigned_key"],"assigned_name":c["assigned_name"] or "",
                "chat_status":c["chat_status"] or "open","status":c["chat_status"] or "open",
                "assignee_key":c["assigned_key"] or "",
                "priority":c["priority"] or "normal",
                "labels":c["labels"] or "","pinned":bool(c["pinned"]),
                "archived":bool(c["archived"]),"last_actor_name":"","last_actor_key":"",
                "last_status":None})
    # v28: canonicalize + merge duplicate guest rows stored under number
    # variants; coerce risk/status/priority/assignee/pinned/archived so
    # filter fields are explicit and trustworthy for every chat.
    _risk = _coerce_risk
    def _bool(v):
        if isinstance(v, str):
            return v.strip().lower() in ("1", "true", "yes", "y")
        return bool(v)
    merged = {}
    for d in out:
        canon = norm_guest(d.get("guest_number")) or str(d.get("guest_number") or "")
        d["guest_number"] = canon
        key = (d.get("business_id"), canon)
        pu = _vmaps["paused"].get(key, 0)
        if pu and pu > now:
            d["paused"] = True
        asg = _vmaps["assign"].get(key)
        if asg and not d.get("assigned_key"):
            d["assigned_key"] = asg.get("assigned_key") or ""
            d["assigned_name"] = d.get("assigned_name") or asg.get("assigned_name") or ""
            if (asg.get("status") or "open") != "open":
                d["chat_status"] = asg.get("status")
            if (asg.get("priority") or "normal") != "normal":
                d["priority"] = asg.get("priority")
            d["pinned"] = _bool(d.get("pinned")) or _bool(asg.get("pinned"))
            d["archived"] = _bool(d.get("archived")) or _bool(asg.get("archived"))
            d["labels"] = d.get("labels") or asg.get("labels") or ""
        cu = _vmaps["cust"].get(key)
        if cu:
            d["guest_name"] = d.get("guest_name") or cu.get("name") or ""
            d["guest_avatar"] = d.get("guest_avatar") or cu.get("avatar") or ""
            d["guest_wa_name"] = d.get("guest_wa_name") or cu.get("wa_name") or ""
            d["tags"] = d.get("tags") or cu.get("tags") or ""
            d["vip"] = _bool(d.get("vip")) or _bool(cu.get("vip"))
        for _rk in ("latest_risk", "risk", "max_risk"):
            d[_rk] = _risk(d.get(_rk))
        if d["risk"] is None:
            d["risk"] = d["latest_risk"]
        st = str(d.get("chat_status") or d.get("status") or "open").strip().lower()
        d["chat_status"] = d["status"] = st if st in ("open", "pending", "resolved") else "open"
        pr = str(d.get("priority") or "normal").strip().lower()
        d["priority"] = pr if pr in ("urgent", "high", "normal", "low") else "normal"
        ak = str(d.get("assigned_key") or "").strip()
        if ak.lower() == "owner":
            ak = "owner:0"
        d["assigned_key"] = d["assignee_key"] = ak
        d["pinned"] = _bool(d.get("pinned"))
        d["archived"] = _bool(d.get("archived"))
        d["paused"] = _bool(d.get("paused"))
        d["ai_off"] = _bool(d.get("ai_off"))
        d["ai_paused"] = bool(d["paused"] or d["ai_off"])
        d["needs_reply"] = bool(d.get("last_role") == "user")
        d["needs_attention"] = d["needs_reply"]
        d["high_risk"] = bool(d["risk"] is not None and d["risk"] > 60)
        prev = merged.get(key)
        if prev is None:
            merged[key] = d
        else:
            base, other = (d, prev) if (d.get("last_id") or 0) >= (prev.get("last_id") or 0) else (prev, d)
            base["msg_count"] = (base.get("msg_count") or 0) + (other.get("msg_count") or 0)
            base["unread"] = (base.get("unread") or 0) + (other.get("unread") or 0)
            base["pinned"] = bool(base["pinned"] or other["pinned"])
            base["archived"] = bool(base["archived"] and other["archived"]) \
                if (base.get("msg_count") and other.get("msg_count")) else bool(base["archived"] or other["archived"])
            base["paused"] = bool(base["paused"] or other["paused"])
            base["ai_paused"] = bool(base["paused"] or base["ai_off"])
            for _f in ("guest_name", "guest_avatar", "guest_wa_name", "tags",
                       "assigned_key", "assignee_key", "assigned_name", "labels"):
                if not base.get(_f) and other.get(_f):
                    base[_f] = other[_f]
            if base.get("risk") is None:
                base["risk"] = base["latest_risk"] = other.get("risk")
                base["high_risk"] = bool(base["risk"] is not None and base["risk"] > 60)
            merged[key] = base
    out = list(merged.values())
    out.sort(key=lambda c:(0 if c.get("pinned") else 1, -(c.get("last_id") or 0)))
    return out

# ------------------------------------------------------------ v28 server-side filtering
FILTER_DEFAULTS = {"quick": "all", "view": "active", "status": "all",
                   "priority": "all", "assignee": "all", "search": ""}

def sanitize_filters(q):
    """q: parse_qs dict or plain dict. Returns validated filter dict."""
    def one(k):
        v = q.get(k, "")
        if isinstance(v, (list, tuple)):
            v = v[0] if v else ""
        return str(v or "").strip()
    f = dict(FILTER_DEFAULTS)
    if one("quick").lower() in ("all", "needs", "high", "paused"):
        f["quick"] = one("quick").lower()
    if one("view").lower() in ("active", "pinned", "archived", "all"):
        f["view"] = one("view").lower()
    if one("status").lower() in ("all", "open", "pending", "resolved"):
        f["status"] = one("status").lower()
    if one("priority").lower() in ("all", "urgent", "high", "normal", "low"):
        f["priority"] = one("priority").lower()
    a = one("assignee")
    if a.lower() in ("all", "any", "anyone", ""):
        f["assignee"] = "all"
    elif a.lower() in ("mine", "unassigned"):
        f["assignee"] = a.lower()
    elif re.fullmatch(r"(owner|member):\d+|admin", a):
        f["assignee"] = a
    f["search"] = one("search")[:120]
    return f

def _is_mine(c, actor):
    key = c.get("assigned_key") or ""
    if not key or not actor:
        return False
    if key == actor.get("key"):
        return True
    if actor.get("type") == "owner":
        return (key.startswith("owner:") or key == "owner"
                or key == (actor.get("username") or "\0"))
    if actor.get("type") == "admin":
        return key == "admin"
    return False

def conv_matches(c, f, actor=None):
    """Single authoritative filter predicate (v27 strict semantics)."""
    if f["view"] == "active" and c.get("archived"):
        return False
    if f["view"] == "pinned" and (not c.get("pinned") or c.get("archived")):
        return False
    if f["view"] == "archived" and not c.get("archived"):
        return False
    if f["quick"] == "needs" and not c.get("needs_reply"):
        return False
    if f["quick"] == "high" and not c.get("high_risk"):
        return False
    if f["quick"] == "paused" and not c.get("ai_paused"):
        return False
    if f["status"] != "all" and (c.get("status") or "open") != f["status"]:
        return False
    if f["priority"] != "all" and (c.get("priority") or "normal") != f["priority"]:
        return False
    if f["assignee"] == "mine" and not _is_mine(c, actor):
        return False
    if f["assignee"] == "unassigned" and (c.get("assigned_key") or ""):
        return False
    if f["assignee"] not in ("all", "mine", "unassigned"):
        key = c.get("assigned_key") or ""
        if key != f["assignee"] and not (
                f["assignee"].startswith("owner:") and
                (key.startswith("owner:") or
                 (key and ":" not in key and key != "admin"))):
            return False
    q = (f.get("search") or "").strip().lower()
    if q:
        hay = " ".join(str(c.get(k) or "") for k in (
            "guest_number", "guest_name", "guest_wa_name", "business_name",
            "last_text", "latest_issue", "tags", "assigned_name",
            "status", "priority", "labels")).lower()
        hay += " +" + str(c.get("guest_number") or "")
        if not all(w in hay for w in q.split()):
            return False
    return True

def filtered_conversations(business_id, reader, q, actor=None):
    """Server-side authoritative filtering: returns ONLY matching chats,
    pure quick-chip counts, total, and the applied filter echo."""
    rows = admin_conversations(business_id, reader)
    f = sanitize_filters(q)
    counts = {}
    for quick in ("all", "needs", "high", "paused"):
        pure = dict(FILTER_DEFAULTS, quick=quick)
        counts[quick] = sum(1 for c in rows if conv_matches(c, pure, actor))
    matched = [c for c in rows if conv_matches(c, f, actor)]
    return {"conversations": matched, "counts": counts,
            "total": len(rows), "returned": len(matched),
            "filters": f, "version": APP_VERSION,
            "ai_off": any(c.get("ai_off") for c in rows)}

def _filter_requested(q):
    return any(k in q for k in
               ("filtered", "quick", "view", "status", "priority",
                "assignee", "search"))

def admin_alerts(business_id=None, include_resolved=True):
    cond="m.risk>=60"; params=[]
    if business_id: cond+=" AND m.business_id=?"; params.append(business_id)
    if not include_resolved: cond+=" AND COALESCE(m.resolved,0)=0"
    with _db_lock, db() as conn:
        rows=conn.execute(f"""SELECT m.*, b.name AS business_name,
            cu.name AS guest_name, cu.avatar AS guest_avatar,
            cu.wa_name AS guest_wa_name, cu.vip AS guest_vip
            FROM messages m
            LEFT JOIN businesses b ON b.id=m.business_id
            LEFT JOIN customers cu ON cu.business_id=m.business_id AND cu.phone=m.guest_number
            WHERE {cond}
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



# ------------------------------------------------------------ customer APIs
def _cust_filters(q):
    return dict(q=q.get("q", [""])[0], tag=q.get("tag", [""])[0],
                vip=(True if q.get("vip", [""])[0] == "1" else
                     False if q.get("vip", [""])[0] == "0" else None),
                opt_in=q.get("opt_in", [""])[0],
                recent=q.get("recent", [""])[0] == "1",
                high_risk=q.get("high_risk", [""])[0] == "1",
                sort=q.get("sort", ["recent"])[0])

def customer_detail(business_id, customer_id=None, phone=None):
    with _db_lock, db() as conn:
        if customer_id:
            row = conn.execute("SELECT * FROM customers WHERE id=? AND business_id=?",
                               (customer_id, business_id)).fetchone()
        else:
            row = _customer_row(conn, business_id, normalize_phone(phone) or phone or "")
        if not row:
            return None
        d = customer_view(conn, row)
        d["timeline"] = [dict(r) for r in conn.execute(
            """SELECT id,role,text,risk,issue,status,created_at FROM messages
               WHERE business_id=? AND guest_number=? AND role!='alert'
               ORDER BY id DESC LIMIT 30""", (business_id, d["phone"])).fetchall()]
        d["alerts"] = [dict(r) for r in conn.execute(
            """SELECT id,text,risk,issue,resolved,created_at FROM messages
               WHERE business_id=? AND guest_number=? AND risk>=60
               ORDER BY id DESC LIMIT 20""", (business_id, d["phone"])).fetchall()]
        return d

def customer_post(business_id, path, data, actor=None):
    """Shared portal/admin customer mutations. business_id already scoped
    by caller (portal: session; admin: chosen business). Returns (code, obj)."""
    if not business_id:
        return 400, {"error": "Choose a business first"}
    with _db_lock, db() as conn:
        biz_row = conn.execute("SELECT * FROM businesses WHERE id=?", (business_id,)).fetchone()
    if not biz_row:
        return 404, {"error": "business not found"}
    biz = dict(biz_row)
    if path.endswith("/customers/create") or path.endswith("/customers/update"):
        phone = normalize_phone(data.get("phone") or data.get("guest") or "")
        if not phone:
            return 400, {"error": "Enter a valid WhatsApp number with country code, e.g. 9715… (UAE numbers starting 05… also work)"}
        email = str(data.get("email") or "").strip()
        if email and not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", email):
            return 400, {"error": "Email address looks invalid"}
        if path.endswith("/create"):
            with _db_lock, db() as conn:
                exists = _customer_row(conn, business_id, phone)
            if exists:
                return 409, {"error": f"Customer +{phone} already exists in your list",
                             "customer": customer_detail(business_id, phone=phone)}
        if "avatar" in data:
            ok, err = validate_avatar(data.get("avatar", ""))
            if not ok:
                return 400, {"error": err}
        cust, created = upsert_customer(
            business_id, phone, name=str(data.get("name") or "")[:80], email=email[:120],
            tags=str(data.get("tags") or "")[:300], notes=str(data.get("notes") or "")[:3000],
            vip=bool(data.get("vip")) if "vip" in data else None,
            opt_in=data.get("opt_in") if data.get("opt_in") in ("yes", "no", "unknown") else None,
            source=data.get("source") or "manual")
        if "avatar" in data:
            with _db_lock, db() as conn:
                conn.execute("UPDATE customers SET avatar=? WHERE id=?",
                             (str(data.get("avatar") or ""), cust["id"]))
        # explicit clears on update
        if path.endswith("/update"):
            with _db_lock, db() as conn:
                conn.execute(
                    "UPDATE customers SET name=?,email=?,tags=?,notes=? WHERE id=?",
                    (str(data.get("name") or "")[:80], email[:120],
                     str(data.get("tags") or "")[:300],
                     str(data.get("notes") or "")[:3000], cust["id"]))
                _sync_guest_note(conn, business_id, phone, str(data.get("name") or "")[:80],
                                 str(data.get("tags") or "")[:300],
                                 str(data.get("notes") or "")[:3000], cust["vip"])
        publish("customer_updated", business_id, {"guest": phone, "created": created})
        return 200, {"ok": True, "created": created,
                     "customer": customer_detail(business_id, phone=phone)}
    if path.endswith("/customers/delete"):
        with _db_lock, db() as conn:
            cur = conn.execute("DELETE FROM customers WHERE id=? AND business_id=?",
                               (data.get("id"), business_id))
            if cur.rowcount == 0:
                return 404, {"error": "customer not found"}
        publish("customer_updated", business_id, {"deleted": data.get("id")})
        return 200, {"ok": True}
    if path.endswith("/customers/import"):
        rows = data.get("rows") or []
        if not isinstance(rows, list) or not rows:
            return 400, {"error": "No rows to import"}
        if len(rows) > 5000:
            return 400, {"error": "Import limit is 5,000 customers at a time"}
        result = import_customers(business_id, rows)
        publish("customer_updated", business_id, {"import": result})
        return 200, {"ok": True, **result}
    if path.endswith("/start-chat"):
        phone = normalize_phone(data.get("phone") or data.get("guest") or "")
        if not phone:
            return 400, {"error": "Enter a valid WhatsApp number with country code, e.g. 9715…"}
        cust, created = upsert_customer(business_id, phone,
                                        name=str(data.get("name") or "")[:80],
                                        source="manual")
        detail = customer_detail(business_id, phone=phone)
        publish("customer_updated", business_id, {"guest": phone, "created": created})
        return 200, {"ok": True, "created": created, "customer": detail,
                     "guest": phone, "within_24h": detail["within_24h"],
                     "has_history": detail["msg_count"] > 0}
    if path.endswith("/template-send"):
        phone = normalize_phone(data.get("phone") or data.get("guest") or "")
        if not phone:
            return 400, {"error": "Enter a valid WhatsApp number with country code, e.g. 9715…"}
        upsert_customer(business_id, phone, name=str(data.get("name") or "")[:80],
                        source="manual")
        result = deliver_template(biz, phone,
                                  str(data.get("template") or "hello_world")[:80],
                                  str(data.get("language") or "en_US")[:20],
                                  actor=actor)
        return 200, {"ok": result["ok"], **result, "guest": phone}
    return 404, {"error": "not found"}


# ------------------------------------------------------------ team & assignment (v12)
# Model: business_users row = Owner (all permissions). team_members rows =
# staff logins for one business with granular permissions JSON.
# Assignee key: "owner:<business_user_id>" | "member:<team_member_id>" | "admin".
ALL_PERMISSIONS = ["inbox.view","inbox.reply","inbox.assign","inbox.pause_ai",
    "customers.view","customers.edit","customers.import","customers.export",
    "customers.delete","alerts.view","alerts.resolve","profile.view",
    "profile.edit","team.view","team.manage","stats.view","settings.view","billing.view"]
PERMISSION_LABELS = {
    "inbox.view":"View inbox chats","inbox.reply":"Reply to guests",
    "inbox.assign":"Assign chats","inbox.pause_ai":"Pause / resume AI",
    "customers.view":"View customers","customers.edit":"Add / edit customers",
    "customers.import":"Import customers","customers.export":"Export customers",
    "customers.delete":"Delete customers","alerts.view":"View Radar alerts",
    "alerts.resolve":"Resolve Radar alerts","profile.view":"View business profile",
    "profile.edit":"Edit business profile","team.view":"View team members",
    "team.manage":"Add / manage team members","stats.view":"View overview & stats",
    "settings.view":"View settings","billing.view":"View billing & plan"}
ROLE_PRESETS = {
    "owner": ALL_PERMISSIONS,
    "manager": [p for p in ALL_PERMISSIONS if p not in ("customers.delete","billing.view")],
    "agent": ["inbox.view","inbox.reply","inbox.assign","customers.view",
              "customers.edit","alerts.view","alerts.resolve","stats.view","profile.view"],
    "viewer": ["inbox.view","customers.view","alerts.view","stats.view","profile.view"],
    "custom": ["inbox.view"]}
AVATAR_COLORS = ["#14d3a2","#38bdf8","#f59e0b","#f472b6","#a78bfa","#34d399","#fb7185","#60a5fa"]

def clean_permissions(perms, role=None):
    if perms is None and role in ROLE_PRESETS:
        return list(ROLE_PRESETS[role])
    if isinstance(perms, str):
        try: perms = json.loads(perms)
        except Exception: perms = []
    return [p for p in ALL_PERMISSIONS if p in (perms or [])]

def member_view(row, assigned_count=0):
    d = dict(row); d.pop("password_hash", None)
    d["permissions"] = clean_permissions(d.get("permissions"))
    d["is_active"] = bool(d.get("is_active"))
    d["assigned_chats"] = assigned_count
    d["online"] = bool(d.get("last_active") and time.time() - float(d["last_active"]) < 120)
    for _f in ("avatar","title","phone","email","bio"):
        d[_f] = d.get(_f) or ""
    d["initials"] = "".join(w[0] for w in (d.get("name") or d.get("username") or "?").split()[:2]).upper()
    d["assignee_key"] = f"member:{d['id']}"
    return d

def list_team(business_id):
    with _db_lock, db() as conn:
        owner = conn.execute("SELECT * FROM business_users WHERE business_id=? ORDER BY id LIMIT 1",
                             (business_id,)).fetchone()
        rows = conn.execute("SELECT * FROM team_members WHERE business_id=? ORDER BY id",
                            (business_id,)).fetchall()
        counts = {r["assigned_key"]: r["c"] for r in conn.execute(
            "SELECT assigned_key, COUNT(*) c FROM chat_assignments WHERE business_id=? "
            "AND assigned_key IS NOT NULL AND COALESCE(status,'open')!='resolved' "
            "GROUP BY assigned_key", (business_id,)).fetchall()}
        activity = [dict(r) for r in conn.execute(
            "SELECT * FROM chat_events WHERE business_id=? ORDER BY id DESC LIMIT 30",
            (business_id,)).fetchall()]
        biz_row = conn.execute("SELECT * FROM businesses WHERE id=?",
                               (business_id,)).fetchone()
    members = []
    bizd = dict(biz_row) if biz_row else {}
    if owner:
        _oname = bizd.get("owner_name") or owner["username"]
        members.append({"id": owner["id"], "business_id": business_id,
            "name": _oname, "username": owner["username"], "role": "owner",
            "permissions": list(ALL_PERMISSIONS), "is_active": bool(owner["is_active"]),
            "last_login": owner["last_login"], "last_active": None, "online": False,
            "avatar": bizd.get("owner_avatar") or "",
            "title": bizd.get("owner_title") or "Owner",
            "phone": bizd.get("owner_phone") or "",
            "email": bizd.get("owner_email") or "", "bio": "",
            "avatar_color": "#14d3a2",
            "initials": "".join(w[0] for w in _oname.split()[:2]).upper() or "?",
            "assigned_chats": counts.get(f"owner:{owner['id']}", 0),
            "assignee_key": f"owner:{owner['id']}", "is_owner": True})
    if not owner and (bizd.get("owner_name") or bizd.get("owner_avatar")):
        # Owner profile set before login generated: still show the card.
        _oname = bizd.get("owner_name") or "Owner"
        members.append({"id": 0, "business_id": business_id, "name": _oname,
            "username": "(login not generated yet)", "role": "owner",
            "permissions": list(ALL_PERMISSIONS), "is_active": True,
            "last_login": None, "last_active": None, "online": False,
            "avatar": bizd.get("owner_avatar") or "",
            "title": bizd.get("owner_title") or "Owner",
            "phone": bizd.get("owner_phone") or "",
            "email": bizd.get("owner_email") or "", "bio": "",
            "avatar_color": "#14d3a2", "login_pending": True,
            "initials": "".join(w[0] for w in _oname.split()[:2]).upper() or "?",
            "assigned_chats": 0, "assignee_key": "owner:0", "is_owner": True})
    members += [member_view(r, counts.get(f"member:{r['id']}", 0)) for r in rows]
    _by_key = {m["assignee_key"]: m for m in members}
    for a in activity:
        _k = (f"{a.get('actor_type')}:{a.get('actor_id')}"
              if a.get("actor_type") in ("member","owner") and a.get("actor_id") else "")
        _m = _by_key.get(_k)
        a["actor_key"] = _k
        a["actor_avatar"] = _m.get("avatar","") if _m else ""
        a["actor_title"] = _m.get("title","") if _m else ""
        a["actor_color"] = _m.get("avatar_color","#38bdf8") if _m else "#64748b"
    return {"members": members, "permissions": ALL_PERMISSIONS,
            "permission_labels": PERMISSION_LABELS, "role_presets": ROLE_PRESETS,
            "activity": activity}

def actor_from_session(sess):
    """Resolve portal session to actor with live permissions (never trust
    permission snapshot alone; token_version + DB row checked in get_session)."""
    if not sess: return None
    if sess.get("role") == "admin":
        return {"type":"admin","id":None,"key":"admin","name":"ServeWisely Admin",
                "username":"admin","role":"admin","business_id":None,
                "permissions":list(ALL_PERMISSIONS)}
    bid, username = sess.get("business_id"), sess.get("username")
    with _db_lock, db() as conn:
        if sess.get("member_id"):
            m = conn.execute("SELECT * FROM team_members WHERE id=? AND business_id=?",
                             (sess["member_id"], bid)).fetchone()
            if not m or not m["is_active"]: return None
            md = dict(m)
            return {"type":"member","id":m["id"],"key":f"member:{m['id']}",
                    "name":m["name"],"username":m["username"],"role":m["role"],
                    "business_id":bid,"permissions":clean_permissions(m["permissions"]),
                    "avatar_color":m["avatar_color"],"avatar":md.get("avatar") or "",
                    "title":md.get("title") or "","phone":md.get("phone") or "",
                    "email":md.get("email") or "","bio":md.get("bio") or ""}
        u = conn.execute("SELECT * FROM business_users WHERE username=? AND business_id=?",
                         (username, bid)).fetchone()
        if not u or not u["is_active"]: return None
        bz = conn.execute("SELECT * FROM businesses WHERE id=?", (bid,)).fetchone()
        bd = dict(bz) if bz else {}
        return {"type":"owner","id":u["id"],"key":f"owner:{u['id']}",
                "name":bd.get("owner_name") or u["username"],
                "username":u["username"],"role":"owner",
                "business_id":bid,"permissions":list(ALL_PERMISSIONS),
                "avatar_color":"#14d3a2","avatar":bd.get("owner_avatar") or "",
                "title":bd.get("owner_title") or "Owner",
                "phone":bd.get("owner_phone") or "",
                "email":bd.get("owner_email") or "","bio":""}

def has_perm(actor, perm):
    return bool(actor and perm in actor.get("permissions", []))

def touch_member_active(sess):
    try:
        if sess and sess.get("member_id"):
            with _db_lock, db() as conn:
                conn.execute("UPDATE team_members SET last_active=? WHERE id=?",
                             (time.time(), sess["member_id"]))
    except Exception:
        pass

def record_chat_event(business_id, guest, actor, event_type, detail=""):
    guest = norm_guest(guest)
    actor = actor or {"type":"system","id":None,"name":"System","key":"system"}
    with _db_lock, db() as conn:
        cur = conn.execute(
            "INSERT INTO chat_events (business_id,guest_number,actor_type,actor_id,"
            "actor_name,event_type,detail,created_at) VALUES (?,?,?,?,?,?,?,?)",
            (business_id, guest, actor.get("type"), actor.get("id"),
             actor.get("name",""), event_type, detail, now_iso()))
        eid = cur.lastrowid
    publish("chat_event", business_id, {"guest":guest,"event_id":eid,
        "event_type":event_type,"actor_name":actor.get("name",""),
        "actor_key":actor.get("key"),"detail":detail})
    return eid

def assignment_view(conn, business_id, guest):
    guest = norm_guest(guest)
    row = conn.execute("SELECT * FROM chat_assignments WHERE business_id=? AND guest_number=?",
                       (business_id, guest)).fetchone()
    if not row:
        return {"business_id":business_id,"guest_number":guest,"assigned_key":None,
                "assigned_name":"","assigned_avatar":"","assigned_title":"",
                "assigned_color":"#38bdf8","assigned_online":False,
                "status":"open","priority":"normal","labels":"",
                "pinned":0,"archived":0}
    d = dict(row)
    d.update({"assigned_avatar":"","assigned_title":"",
              "assigned_color":"#38bdf8","assigned_online":False})
    key = d.get("assigned_key") or ""
    if key.startswith("member:"):
        m = conn.execute("SELECT * FROM team_members WHERE id=? AND business_id=?",
                         (key.split(":")[1], business_id)).fetchone()
        if m:
            md = dict(m)
            d["assigned_name"] = m["name"]
            d["assigned_avatar"] = md.get("avatar") or ""
            d["assigned_title"] = md.get("title") or ""
            d["assigned_color"] = m["avatar_color"] or "#38bdf8"
            d["assigned_online"] = bool(m["last_active"] and
                                        time.time() - float(m["last_active"]) < 120)
    elif key.startswith("owner:"):
        bz = conn.execute("SELECT * FROM businesses WHERE id=?", (business_id,)).fetchone()
        bd = dict(bz) if bz else {}
        d["assigned_name"] = bd.get("owner_name") or d.get("assigned_name") or "Owner"
        d["assigned_avatar"] = bd.get("owner_avatar") or ""
        d["assigned_title"] = bd.get("owner_title") or "Owner"
        d["assigned_color"] = "#14d3a2"
    return d

def set_assignment(business_id, guest, assigned_key, actor, status=None,
                   priority=None, labels=None, event=True):
    # resolve assignee name
    name = ""
    if assigned_key:
        with _db_lock, db() as conn:
            if assigned_key.startswith("member:"):
                m = conn.execute("SELECT name FROM team_members WHERE id=? AND business_id=?",
                                 (assigned_key.split(":")[1], business_id)).fetchone()
                if not m: return None, "Team member not found"
                name = m["name"]
            elif assigned_key.startswith("owner:"):
                u = conn.execute("SELECT username FROM business_users WHERE id=? AND business_id=?",
                                 (assigned_key.split(":")[1], business_id)).fetchone()
                if not u: return None, "Owner account not found"
                bz = conn.execute("SELECT owner_name FROM businesses WHERE id=?",
                                  (business_id,)).fetchone()
                name = (bz["owner_name"] if bz and bz["owner_name"] else u["username"])
            elif assigned_key == "admin":
                name = "ServeWisely Admin"
            else:
                return None, "Invalid assignee"
    with _db_lock, db() as conn:
        cur = assignment_view(conn, business_id, guest)
        _prev_key = cur.get("assigned_key") or None
        new_status = status or cur.get("status") or "open"
        new_priority = priority or cur.get("priority") or "normal"
        new_labels = labels if labels is not None else cur.get("labels") or ""
        conn.execute(
            "INSERT INTO chat_assignments (business_id,guest_number,assigned_key,"
            "assigned_name,assigned_by,assigned_at,status,priority,labels,updated_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT(business_id,guest_number) DO UPDATE SET "
            "assigned_key=excluded.assigned_key,assigned_name=excluded.assigned_name,"
            "assigned_by=excluded.assigned_by,assigned_at=excluded.assigned_at,"
            "status=excluded.status,priority=excluded.priority,labels=excluded.labels,"
            "updated_at=excluded.updated_at",
            (business_id, guest, assigned_key or None, name,
             (actor or {}).get("name",""), now_iso(), new_status, new_priority,
             new_labels, now_iso()))
        view = assignment_view(conn, business_id, guest)
    if event and (assigned_key or None) != _prev_key:
        if assigned_key:
            record_chat_event(business_id, guest, actor, "assigned",
                              f"Assigned to {name} by {(actor or {}).get('name','')}")
        else:
            record_chat_event(business_id, guest, actor, "unassigned",
                              f"Unassigned by {(actor or {}).get('name','')}")
    publish("assignment_changed", business_id, {"guest":guest,"assignment":view})
    return view, None

def maybe_auto_assign(business_id, guest):
    """On first guest message, apply business auto-assign rule.
    NOTE: never call set_assignment while holding _db_lock (deadlock)."""
    try:
        pick_key = None
        with _db_lock, db() as conn:
            biz = conn.execute("SELECT auto_assign FROM businesses WHERE id=?",
                               (business_id,)).fetchone()
            existing = conn.execute("SELECT assigned_key FROM chat_assignments "
                "WHERE business_id=? AND guest_number=?", (business_id, guest)).fetchone()
            if existing and existing["assigned_key"]:
                return
            mode = (biz["auto_assign"] if biz else "off") or "off"
            if mode == "owner":
                u = conn.execute("SELECT id FROM business_users WHERE business_id=? ORDER BY id LIMIT 1",
                                 (business_id,)).fetchone()
                if u: pick_key = f"owner:{u['id']}"
            elif mode == "round_robin":
                members = conn.execute(
                    "SELECT id,name FROM team_members WHERE business_id=? AND is_active=1 "
                    "AND permissions LIKE '%inbox.view%' ORDER BY id", (business_id,)).fetchall()
                if members:
                    counts = {r["assigned_key"]: r["c"] for r in conn.execute(
                        "SELECT assigned_key,COUNT(*) c FROM chat_assignments WHERE business_id=? "
                        "AND COALESCE(status,'open')!='resolved' GROUP BY assigned_key",
                        (business_id,)).fetchall()}
                    pick = min(members, key=lambda m: counts.get(f"member:{m['id']}", 0))
                    pick_key = f"member:{pick['id']}"
        if pick_key:
            set_assignment(business_id, guest, pick_key,
                           {"type":"system","name":"Auto-assign","key":"system"})
    except Exception as exc:
        print("AUTO ASSIGN ERROR:", repr(exc), flush=True)

def _coalesce_events(events):
    """v21: collapse consecutive identical system pills (same type +
    detail) so the thread isn't cluttered; full audit remains in
    chat_events / team activity feed."""
    out = []
    for ev in events:
        if out and out[-1].get("event_type") == ev.get("event_type") \
                and out[-1].get("detail") == ev.get("detail"):
            continue
        out.append(ev)
    return out

def chat_meta(business_id, guest):
    guest = norm_guest(guest)
    with _db_lock, db() as conn:
        assignment = assignment_view(conn, business_id, guest)
        events = [dict(r) for r in conn.execute(
            "SELECT * FROM chat_events WHERE business_id=? AND guest_number=? "
            "AND event_type!='replied' ORDER BY id",
            (business_id, guest)).fetchall()]
        events = _coalesce_events(events)
    team = list_team(business_id)
    _by_key = {m["assignee_key"]: m for m in team["members"]}
    for ev in events:
        _k = (f"{ev.get('actor_type')}:{ev.get('actor_id')}"
              if ev.get("actor_type") in ("member","owner") and ev.get("actor_id") else "")
        _m = _by_key.get(_k)
        ev["actor_key"] = _k
        ev["actor_avatar"] = _m.get("avatar","") if _m else ""
        ev["actor_title"] = _m.get("title","") if _m else ""
        ev["actor_color"] = _m.get("avatar_color","#38bdf8") if _m else "#64748b"
    return {"assignment": assignment, "events": events,
            "members": team["members"]}

def team_post(business_id, path, data, actor):
    """Team CRUD shared by portal (team.manage) and admin. Returns (code,obj)."""
    if not business_id:
        return 400, {"error":"Choose a business first"}
    if path.endswith("/team/create"):
        _gate = feature_gate(business_id, "team_members")
        if _gate:
            return _gate
        _ent = entitlements_for_business(business_id)
        _seats = _ent["limits"]["team_seats"]
        if _ent["limits"]["team_seats_used"] >= _seats:
            return 403, {"error": (f"Team seat limit reached: your {_ent['plan_name']} "
                                   f"plan includes {_ent['limits']['team_seats_label']} "
                                   f"active team member(s). Upgrade in Billing to add more."),
                         "code": "team_seat_limit", "feature": "team_members",
                         "entitlements": _ent}
        name = str(data.get("name") or "").strip()[:80]
        if not name:
            return 400, {"error":"Member name is required"}
        role = data.get("role") if data.get("role") in ROLE_PRESETS else "agent"
        perms = clean_permissions(data.get("permissions"), role)
        username = str(data.get("username") or "").strip().lower()
        with _db_lock, db() as conn:
            if not username:
                base = slugify(name); username = base; n = 2
                while (conn.execute("SELECT 1 FROM team_members WHERE username=?", (username,)).fetchone()
                       or conn.execute("SELECT 1 FROM business_users WHERE username=?", (username,)).fetchone()):
                    username = f"{base}-{n}"; n += 1
            if not re.fullmatch(r"[a-z0-9][a-z0-9._-]{2,39}", username):
                return 400, {"error":"Username: 3-40 chars, letters/numbers/._- only"}
            if (conn.execute("SELECT 1 FROM team_members WHERE username=?", (username,)).fetchone()
                    or conn.execute("SELECT 1 FROM business_users WHERE username=?", (username,)).fetchone()):
                return 409, {"error":"That username is already taken"}
            password = str(data.get("password") or "") or gen_password()
            if len(password) < 8:
                return 400, {"error":"Password must be at least 8 characters"}
            color = data.get("avatar_color") if data.get("avatar_color") in AVATAR_COLORS else AVATAR_COLORS[secrets.randbelow(len(AVATAR_COLORS))]
            prof, perr = clean_profile_fields(data)
            if perr: return 400, {"error": perr}
            cur = conn.execute(
                "INSERT INTO team_members (business_id,name,username,password_hash,role,"
                "permissions,is_active,avatar_color,created_at,token_version,"
                "avatar,title,phone,email,bio) "
                "VALUES (?,?,?,?,?,?,1,?,?,1,?,?,?,?,?)",
                (business_id, name, username, hash_password(password), role,
                 json.dumps(perms), color, now_iso(),
                 prof.get("avatar",""), prof.get("title",""), prof.get("phone",""),
                 prof.get("email",""), prof.get("bio","")))
            mid = cur.lastrowid
        invalidate_entitlements(business_id)
        print(f"TEAM MEMBER CREATED business_id={business_id} username={username} role={role} by={(actor or {}).get('name')}", flush=True)
        return 200, {"ok":True,"id":mid,"username":username,"password":password,
                     "name":name,"role":role,"permissions":perms,"portal_path":"/portal"}
    if path.endswith("/team/update"):
        mid = data.get("id")
        with _db_lock, db() as conn:
            m = conn.execute("SELECT * FROM team_members WHERE id=? AND business_id=?",
                             (mid, business_id)).fetchone()
            if not m: return 404, {"error":"member not found"}
            role = data.get("role") if data.get("role") in ROLE_PRESETS else m["role"]
            perms = clean_permissions(data.get("permissions"), role) \
                if "permissions" in data or "role" in data else clean_permissions(m["permissions"])
            name = str(data.get("name") or m["name"]).strip()[:80] or m["name"]
            prof, perr = clean_profile_fields(data)
            if perr: return 400, {"error": perr}
            sets = ["name=?","role=?","permissions=?"]
            vals = [name, role, json.dumps(perms)]
            for f in ("avatar","title","phone","email","bio"):
                if f in prof:
                    sets.append(f"{f}=?"); vals.append(prof[f])
            if data.get("avatar_color") in AVATAR_COLORS:
                sets.append("avatar_color=?"); vals.append(data["avatar_color"])
            conn.execute(f"UPDATE team_members SET {','.join(sets)} WHERE id=?",
                         (*vals, mid))
        print(f"TEAM MEMBER UPDATED business_id={business_id} member_id={mid} role={role}", flush=True)
        return 200, {"ok":True,"team":list_team(business_id)}
    if path.endswith("/team/reset-password"):
        mid = data.get("id")
        password = str(data.get("password") or "") or gen_password()
        if len(password) < 8:
            return 400, {"error":"Password must be at least 8 characters"}
        with _db_lock, db() as conn:
            m = conn.execute("SELECT * FROM team_members WHERE id=? AND business_id=?",
                             (mid, business_id)).fetchone()
            if not m: return 404, {"error":"member not found"}
            conn.execute("UPDATE team_members SET password_hash=?,is_active=1,"
                         "token_version=COALESCE(token_version,1)+1 WHERE id=?",
                         (hash_password(password), mid))
        return 200, {"ok":True,"username":m["username"],"password":password,"portal_path":"/portal"}
    if path.endswith("/team/toggle"):
        mid = data.get("id"); active = 1 if data.get("is_active") else 0
        if active:
            _gate = feature_gate(business_id, "team_members")
            if _gate:
                return _gate
            _ent = entitlements_for_business(business_id)
            with _db_lock, db() as conn:
                _m = conn.execute("SELECT is_active FROM team_members WHERE id=? AND business_id=?",
                                  (mid, business_id)).fetchone()
            if _m and not _m["is_active"] and \
                    _ent["limits"]["team_seats_used"] >= _ent["limits"]["team_seats"]:
                return 403, {"error": (f"Team seat limit reached: your {_ent['plan_name']} "
                                       f"plan includes {_ent['limits']['team_seats_label']} "
                                       f"active team member(s). Upgrade in Billing."),
                             "code": "team_seat_limit", "feature": "team_members",
                             "entitlements": _ent}
        with _db_lock, db() as conn:
            cur = conn.execute("UPDATE team_members SET is_active=?,"
                "token_version=COALESCE(token_version,1)+1 WHERE id=? AND business_id=?",
                (active, mid, business_id))
            if not cur.rowcount: return 404, {"error":"member not found"}
        invalidate_entitlements(business_id)
        return 200, {"ok":True,"team":list_team(business_id)}
    if path.endswith("/team/delete"):
        mid = data.get("id")
        with _db_lock, db() as conn:
            cur = conn.execute("DELETE FROM team_members WHERE id=? AND business_id=?",
                               (mid, business_id))
            if not cur.rowcount: return 404, {"error":"member not found"}
            conn.execute("UPDATE chat_assignments SET assigned_key=NULL,assigned_name='' "
                         "WHERE business_id=? AND assigned_key=?", (business_id, f"member:{mid}"))
        invalidate_entitlements(business_id)
        return 200, {"ok":True,"team":list_team(business_id)}
    if path.endswith("/team/owner-profile"):
        prof, perr = clean_profile_fields(data, prefix="owner_")
        if perr: return 400, {"error": perr}
        sets, vals = [], []
        if "owner_name" in data:
            sets.append("owner_name=?")
            vals.append(str(data.get("owner_name") or "").strip()[:80])
        for f in ("avatar","title","phone","email"):
            if f in prof:
                sets.append(f"owner_{f}=?"); vals.append(prof[f])
        if not sets: return 400, {"error": "nothing to update"}
        with _db_lock, db() as conn:
            conn.execute(f"UPDATE businesses SET {','.join(sets)} WHERE id=?",
                         (*vals, business_id))
        publish("business_updated", business_id, {"owner_profile": True})
        return 200, {"ok": True, "team": list_team(business_id)}
    if path.endswith("/team/auto-assign"):
        mode = data.get("auto_assign")
        if mode not in ("off","round_robin","owner"):
            return 400, {"error":"auto_assign must be off, round_robin or owner"}
        with _db_lock, db() as conn:
            conn.execute("UPDATE businesses SET auto_assign=? WHERE id=?", (mode, business_id))
        publish("business_updated", business_id, {"auto_assign":mode})
        return 200, {"ok":True,"auto_assign":mode}
    return 404, {"error":"not found"}

def chat_action(business_id, path, data, actor):
    """Assignment/join/status/priority/note actions. Returns (code,obj)."""
    guest = norm_guest(data.get("guest") or "")
    if not guest:
        return 400, {"error":"guest required"}
    if path.endswith("/chat/assign"):
        if not has_perm(actor, "inbox.assign"):
            # members may assign to themselves if they can reply
            if not (has_perm(actor,"inbox.reply") and data.get("assigned_key")==actor.get("key")):
                return 403, {"error":"You do not have permission to assign chats (inbox.assign)"}
        view, err = set_assignment(business_id, guest, data.get("assigned_key") or None, actor)
        if err: return 400, {"error":err}
        return 200, {"ok":True,"assignment":view,"meta":chat_meta(business_id, guest)}
    if path.endswith("/chat/join"):
        record_chat_event(business_id, guest, actor, "joined",
                          f"{actor.get('name','')} joined the chat")
        if data.get("assign_to_me"):
            if has_perm(actor,"inbox.assign") or has_perm(actor,"inbox.reply"):
                set_assignment(business_id, guest, actor.get("key"), actor)
        publish("member_joined", business_id, {"guest":guest,"actor_name":actor.get("name"),
                "actor_key":actor.get("key")})
        return 200, {"ok":True,"meta":chat_meta(business_id, guest)}
    if path.endswith("/chat/status"):
        status = data.get("status"); priority = data.get("priority")
        if status and status not in ("open","pending","resolved"):
            return 400, {"error":"status must be open, pending or resolved"}
        if priority and priority not in ("low","normal","high","urgent"):
            return 400, {"error":"priority must be low, normal, high or urgent"}
        with _db_lock, db() as conn:
            cur = assignment_view(conn, business_id, guest)
        view, err = set_assignment(business_id, guest, cur.get("assigned_key"), actor,
                                   status=status, priority=priority,
                                   labels=data.get("labels"), event=False)
        if err: return 400, {"error":err}
        if status and status != (cur.get("status") or "open"):
            record_chat_event(business_id, guest, actor, "status_changed",
                ("✅ Marked resolved by " if status=="resolved" else f"Status → {status} by ")
                + actor.get("name",""))
        if priority and priority != (cur.get("priority") or "normal"):
            record_chat_event(business_id, guest, actor, "priority_changed",
                              f"Priority → {priority} by {actor.get('name','')}")
        publish("assignment_changed", business_id, {"guest":guest,"assignment":view})
        return 200, {"ok":True,"assignment":view,"meta":chat_meta(business_id, guest)}
    if path.endswith("/chat/pin") or path.endswith("/chat/archive"):
        field = "pinned" if path.endswith("/chat/pin") else "archived"
        value = 1 if data.get("value", True) else 0
        with _db_lock, db() as conn:
            conn.execute(
                "INSERT INTO chat_assignments (business_id,guest_number,status,priority,updated_at) "
                "VALUES (?,?, 'open','normal',?) ON CONFLICT(business_id,guest_number) DO NOTHING",
                (business_id, guest, now_iso()))
            conn.execute(f"UPDATE chat_assignments SET {field}=?, updated_at=? "
                         "WHERE business_id=? AND guest_number=?",
                         (value, now_iso(), business_id, guest))
            view = assignment_view(conn, business_id, guest)
        publish("assignment_changed", business_id, {"guest": guest, "assignment": view})
        return 200, {"ok": True, "assignment": view}
    if path.endswith("/chat/note"):
        text = str(data.get("text") or "").strip()
        if not text: return 400, {"error":"note text required"}
        mid = store_message(business_id, guest, "note", text, status="internal",
                            author=actor)
        record_chat_event(business_id, guest, actor, "note",
                          f"Internal note by {actor.get('name','')}")
        publish("chat_event", business_id, {"guest":guest,"event_type":"note",
                "actor_name":actor.get("name"),"message_id":mid,"text":text,"role":"note"})
        return 200, {"ok":True,"message_id":mid}
    return 404, {"error":"not found"}

def portal_perm_for(path, method="GET"):
    """Map portal API path to required permission (None = any logged-in)."""
    rules = [
        ("/portal/api/stats","stats.view"), ("/portal/api/conversations","inbox.view"),
        ("/portal/api/unread","inbox.view"), ("/portal/api/search","inbox.view"),
        ("/portal/api/guest/update","customers.edit"), ("/portal/api/guest","inbox.view"),
        ("/portal/api/thread/export","inbox.view"), ("/portal/api/thread","inbox.view"),
        ("/portal/api/chat/meta","inbox.view"), ("/portal/api/chat/assign","inbox.assign"),
        ("/portal/api/chat/join","inbox.view"), ("/portal/api/chat/status","inbox.assign"),
        ("/portal/api/chat/note","inbox.view"), ("/portal/api/chat/pin","inbox.view"),
        ("/portal/api/chat/archive","inbox.view"), ("/portal/api/sync-health","inbox.view"),
        ("/portal/api/reply","inbox.reply"), ("/portal/api/retry","inbox.reply"),
        ("/portal/api/attachment","inbox.reply"), ("/portal/api/media","inbox.view"),
        ("/portal/api/start-chat","inbox.reply"), ("/portal/api/template-send","inbox.reply"),
        ("/portal/api/pause","inbox.pause_ai"), ("/portal/api/resume","inbox.pause_ai"),
        ("/portal/api/mark-read","inbox.view"),
        ("/portal/api/alerts/resolve","alerts.resolve"), ("/portal/api/alerts","alerts.view"),
        ("/portal/api/customers/export","customers.export"),
        ("/portal/api/customers/import","customers.import"),
        ("/portal/api/customers/delete","customers.delete"),
        ("/portal/api/customers/create","customers.edit"),
        ("/portal/api/customers/update","customers.edit"),
        ("/portal/api/customers/detail","customers.view"),
        ("/portal/api/customers","customers.view"),
        ("/portal/api/profile/update","profile.edit"), ("/portal/api/profile","profile.view"),
        ("/portal/api/team","team.view"),  # mutations checked separately (team.manage)
        ("/portal/api/token-health","settings.view"), ("/portal/api/billing","billing.view"),
    ]
    for prefix, perm in rules:
        if path == prefix or path.startswith(prefix + "/"):
            if prefix == "/portal/api/team" and method == "POST":
                return "team.manage"
            return perm
    return None



# ------------------------------------------------------------ v17 pause + media
def set_pause(business_id, guest, paused, actor=None, reason=""):
    """Single authoritative pause/resume path. Normalizes guest (root cause
    of button/state mismatch: pause stored un-normalized number while
    is_paused() looked up normalized). Publishes live state to all viewers."""
    guest = norm_guest(guest)
    actor = actor or {"type":"system","id":None,"name":"System","key":"system"}
    was = is_paused(business_id, guest)
    with _db_lock, db() as conn:
        if paused:
            conn.execute("INSERT OR REPLACE INTO paused_guests VALUES (?,?,?)",
                         (business_id, guest, time.time() + 24*3600))
        else:
            conn.execute("DELETE FROM paused_guests WHERE business_id=? AND guest_number=?",
                         (business_id, guest))
    if was != bool(paused):
        detail = reason or (f"⏸ AI paused — {actor.get('name','')} took over" if paused
                            else f"▶ AI resumed by {actor.get('name','')}")
        record_chat_event(business_id, guest, actor,
                          "ai_paused" if paused else "ai_resumed", detail)
    publish("pause_changed", business_id,
            {"guest": guest, "paused": bool(paused),
             "actor_name": actor.get("name",""), "reason": reason})
    return bool(paused)

def maybe_auto_pause(biz, guest, actor):
    """Human reply = takeover. Default ON per business; Radar still monitors.
    Internal notes never call this."""
    if not actor:
        return is_paused(biz["id"], guest)
    if not biz.get("auto_pause_on_human_reply", 1):
        return is_paused(biz["id"], guest)
    if is_paused(biz["id"], guest):
        return True
    return set_pause(biz["id"], guest, True, actor,
                     f"⏸ AI paused — {actor.get('name','Team')} took over")

MEDIA_LIMITS = {  # WhatsApp Cloud API limits (server cap for documents lower)
    "image": (5*1024*1024, {"image/jpeg","image/png","image/webp"}),
    "audio": (16*1024*1024, {"audio/ogg","audio/mpeg","audio/mp4","audio/aac","audio/amr","audio/x-m4a",
                             "audio/webm","audio/wav","audio/x-wav","audio/wave","audio/opus"}),
    "video": (16*1024*1024, {"video/mp4","video/3gpp"}),
    "document": (25*1024*1024, {"application/pdf","application/msword",
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "application/vnd.ms-excel",
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "application/vnd.ms-powerpoint",
        "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        "text/plain","text/csv"}),
    "sticker": (500*1024, {"image/webp"}),
}
def media_kind(mime, filename=""):
    mime = (mime or "").split(";")[0].strip().lower()
    for kind, (_lim, mimes) in MEDIA_LIMITS.items():
        if mime in mimes:
            return kind
    ext = (filename or "").rsplit(".",1)[-1].lower() if "." in (filename or "") else ""
    return {"jpg":"image","jpeg":"image","png":"image","webp":"image",
            "mp3":"audio","ogg":"audio","m4a":"audio","aac":"audio",
            "webm":"audio","wav":"audio","opus":"audio","amr":"audio",
            "mp4":"video","3gp":"video","pdf":"document","doc":"document",
            "docx":"document","xls":"document","xlsx":"document",
            "txt":"document","csv":"document"}.get(ext)

def validate_media(mime, filename, size):
    # v25: WebM/WAV/etc. voice recordings are accepted and transcoded to
    # OGG/Opus server-side (see prepare_audio_for_whatsapp) — no dead end.
    kind = media_kind(mime, filename)
    if not kind:
        return None, (f"File type not supported by WhatsApp ({mime or filename}). "
                      "Use JPG/PNG/WebP image, PDF/Word/Excel/text document, "
                      "audio (MP3/OGG/M4A/WebM/WAV) or MP4 video.")
    limit, _ = MEDIA_LIMITS[kind]
    if size <= 0:
        return None, "File is empty"
    if size > limit:
        return None, f"{kind.capitalize()} too large for WhatsApp: {size/1048576:.1f}MB (max {limit//1048576}MB)"
    return kind, ""

def _graph_raw(method, url, data=None, headers=None, timeout=30):
    req = urllib.request.Request(url, data=data, method=method, headers={
        "Authorization": f"Bearer {WHATSAPP_TOKEN}",
        "User-Agent": "ServeWisely/17.0", **(headers or {})})
    if USE_SURROGATE:
        add_surrogate_to_request(req, "custom.whatsapp",
            allowed_hosts=[urlparse(GRAPH_BASE).hostname or "graph.facebook.com"])
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.read(), resp.headers.get("Content-Type","")
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode(errors="replace")
        code, message = None, f"WhatsApp API error (HTTP {exc.code})"
        try:
            err = json.loads(raw).get("error", {})
            code, message = err.get("code"), err.get("message") or message
        except Exception:
            if raw: message = raw[:300]
        raise WhatsAppError(message, code=code, http_status=exc.code, detail=raw[:1000])
    except WhatsAppError:
        raise
    except Exception as exc:
        raise WhatsAppError(f"Could not reach WhatsApp: {exc}")


# ------------------------------------------------------------ v25 voice transcode
# Chrome/Edge MediaRecorder produces WebM/Opus, which WhatsApp Cloud API
# rejects. v25 transcodes voice notes (and non-accepted audio) to
# audio/ogg;codecs=opus with ffmpeg from the imageio-ffmpeg pip package
# (requirements.txt), falling back to a system ffmpeg, then to sending an
# already-accepted format as audio or anything else as a labelled document
# instead of failing silently.
WA_AUDIO_OK = {"audio/ogg", "audio/mpeg", "audio/mp4", "audio/aac",
               "audio/amr", "audio/x-m4a"}
_ffmpeg_cache = [None, False]  # [path, probed]

def find_ffmpeg():
    if _ffmpeg_cache[1]:
        return _ffmpeg_cache[0]
    _ffmpeg_cache[1] = True
    cand = os.environ.get("FFMPEG_PATH", "")
    if cand and os.path.isfile(cand):
        _ffmpeg_cache[0] = cand
        return cand
    try:
        import imageio_ffmpeg
        exe = imageio_ffmpeg.get_ffmpeg_exe()
        if exe and os.path.isfile(exe):
            _ffmpeg_cache[0] = exe
            return exe
    except Exception as exc:
        print("imageio-ffmpeg unavailable:", repr(exc), flush=True)
    _ffmpeg_cache[0] = shutil.which("ffmpeg")
    return _ffmpeg_cache[0]

def transcode_to_ogg_opus(data, filename="voice-note"):
    """Audio bytes (webm/mp4/m4a/mp3/wav/ogg/...) -> OGG/Opus bytes.
    Raises WhatsAppError with the real reason on failure."""
    exe = find_ffmpeg()
    if not exe:
        raise WhatsAppError(
            "Voice-note converter (ffmpeg) is not available on the server — "
            "check requirements.txt is deployed (imageio-ffmpeg)")
    ext = re.sub(r"[^a-z0-9]", "", (filename or "").rsplit(".", 1)[-1].lower())[:8] or "bin"
    tmpdir = tempfile.mkdtemp(prefix="sw-voice-")
    try:
        src = os.path.join(tmpdir, f"in.{ext}")
        dst = os.path.join(tmpdir, "out.ogg")
        with open(src, "wb") as fh:
            fh.write(data)
        cmd = [exe, "-hide_banner", "-loglevel", "error", "-y", "-i", src,
               "-vn", "-c:a", "libopus", "-b:a", "32k", "-ar", "16000",
               "-ac", "1", "-application", "voip", dst]
        try:
            proc = subprocess.run(cmd, capture_output=True, timeout=90)
        except subprocess.TimeoutExpired:
            raise WhatsAppError("Voice-note conversion timed out — record a shorter note")
        if proc.returncode != 0 or not os.path.isfile(dst) or os.path.getsize(dst) == 0:
            tail = (proc.stderr or b"").decode(errors="replace").strip()[-300:]
            raise WhatsAppError(
                "Could not convert this voice recording to WhatsApp format"
                + (f": {tail}" if tail else ""))
        with open(dst, "rb") as fh:
            out = fh.read()
        if not out.startswith(b"OggS"):
            raise WhatsAppError("Voice-note conversion produced an invalid file")
        if len(out) > 16 * 1024 * 1024:
            raise WhatsAppError("Voice note too large for WhatsApp after conversion (max 16MB)")
        return out
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)

def prepare_audio_for_whatsapp(data, mime, filename, voice=False):
    """Return dict(kind,data,mime,filename,voice,transcoded,fallback).
    Voice notes always become OGG/Opus (true WhatsApp voice note) unless
    already OGG/Opus. Non-voice audio already accepted by WhatsApp is sent
    untouched. If ffmpeg is unavailable: accepted format -> audio, else
    labelled document fallback (guest still receives the recording)."""
    base = (mime or "").split(";")[0].strip().lower()
    already_opus = base == "audio/ogg" and "opus" in (mime or "").lower()
    if already_opus:
        return {"kind": "audio", "data": data, "mime": "audio/ogg;codecs=opus",
                "filename": filename, "voice": bool(voice),
                "transcoded": False, "fallback": ""}
    if not voice and base in WA_AUDIO_OK:
        return {"kind": "audio", "data": data, "mime": mime,
                "filename": filename, "voice": False,
                "transcoded": False, "fallback": ""}
    if find_ffmpeg():
        out = transcode_to_ogg_opus(data, filename)
        stem = re.sub(r"\.[A-Za-z0-9]+$", "", filename or "voice-note") or "voice-note"
        return {"kind": "audio", "data": out, "mime": "audio/ogg;codecs=opus",
                "filename": stem + ".ogg", "voice": bool(voice),
                "transcoded": True, "fallback": ""}
    if base in WA_AUDIO_OK:
        return {"kind": "audio", "data": data, "mime": mime,
                "filename": filename, "voice": False, "transcoded": False,
                "fallback": "sent as audio file (converter unavailable)"}
    return {"kind": "document", "data": data, "mime": base or "application/octet-stream",
            "filename": filename or "voice-note.webm", "voice": False,
            "transcoded": False,
            "fallback": "sent as document (converter unavailable)"}

def upload_whatsapp_media(phone_number_id, data, mime, filename):
    if not WHATSAPP_TOKEN and not USE_SURROGATE:
        raise WhatsAppError("WHATSAPP_TOKEN is not set in Render Environment", code="190", http_status=401)
    boundary = "----ServeWisely" + secrets.token_hex(12)
    safe_name = re.sub(r"[^A-Za-z0-9._-]", "_", filename or "attachment")[:120]
    parts = []
    for name, value in (("messaging_product","whatsapp"),("type",mime)):
        parts.append(f"--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n".encode())
    parts.append((f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; "
                  f"filename=\"{safe_name}\"\r\nContent-Type: {mime}\r\n\r\n").encode())
    body = b"".join(parts) + data + f"\r\n--{boundary}--\r\n".encode()
    raw, _ = _graph_raw("POST", f"{GRAPH_BASE}/{phone_number_id}/media", data=body,
                        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
                        timeout=60)
    out = json.loads(raw or b"{}")
    if not out.get("id"):
        raise WhatsAppError("WhatsApp media upload did not return a media id")
    return out["id"]

def send_whatsapp_media(phone_number_id, to, kind, media_id, caption="", filename="", voice=False):
    media = {"id": media_id}
    if kind == "audio" and voice:
        media["voice"] = True  # true WhatsApp voice-note rendering (OGG/Opus)
    if caption and kind in ("image","video","document"):
        media["caption"] = caption[:1024]
    if kind == "document" and filename:
        media["filename"] = re.sub(r"[^A-Za-z0-9._-]", "_", filename)[:120]
    body = {"messaging_product":"whatsapp","recipient_type":"individual",
            "to":_digits(to),"type":kind,kind:media}
    return _graph_request("POST", f"{phone_number_id}/messages", body, timeout=30)

def store_media_file(business_id, guest, message_id, data, mime, filename,
                     wa_media_id=None, direction="in"):
    with _db_lock, db() as conn:
        cur = conn.execute(
            "INSERT INTO media_files (business_id,guest_number,message_id,wa_media_id,"
            "mime,filename,size,data,direction,created_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (business_id, norm_guest(guest), message_id, wa_media_id, mime,
             re.sub(r"[^A-Za-z0-9._-]", "_", filename or "attachment")[:160],
             len(data), data, direction, now_iso()))
        fid = cur.lastrowid
        if message_id:
            conn.execute("UPDATE messages SET media_file_id=?,media_mime=?,"
                         "media_filename=?,media_size=? WHERE id=?",
                         (fid, mime, filename, len(data), message_id))
    return fid

def deliver_media_message(biz, guest, message_id, kind, data, mime, filename, caption="", voice=False):
    """Upload + send an already-stored outgoing media message. Never raises.
    v25: audio is prepared (transcoded to OGG/Opus for voice notes) here so
    first send and Retry share the exact same pipeline."""
    update_delivery(message_id, "sending")
    publish("delivery_update", biz["id"], {"guest":guest,"message_id":message_id,
            "status":"sending","kind":"attachment","business_name":biz["name"]})
    prep = {"transcoded": False, "fallback": ""}
    try:
        if kind == "audio":
            prep = prepare_audio_for_whatsapp(data, mime, filename, voice=voice)
            kind, data, mime, filename = (prep["kind"], prep["data"],
                                          prep["mime"], prep["filename"])
            if prep["kind"] == "document" and not caption:
                caption = "🎤 Voice note (audio file)"
        wa_media_id = upload_whatsapp_media(biz["phone_number_id"], data, mime, filename)
        with _db_lock, db() as conn:
            conn.execute("UPDATE messages SET media_id=? WHERE id=?", (wa_media_id, message_id))
            conn.execute("UPDATE media_files SET wa_media_id=? WHERE message_id=?",
                         (wa_media_id, message_id))
        resp = send_whatsapp_media(biz["phone_number_id"], guest, kind, wa_media_id,
                                   caption=caption, filename=filename,
                                   voice=bool(prep.get("voice")))
        wamid = ((resp.get("messages") or [{}])[0]).get("id")
        update_delivery(message_id, "sent", wa_message_id=wamid)
        _record_token_result(True, biz["phone_number_id"])
        publish("delivery_update", biz["id"], {"guest":guest,"message_id":message_id,
                "status":"sent","wa_message_id":wamid,"kind":"attachment",
                "business_name":biz["name"]})
        return {"ok":True,"status":"sent","message_id":message_id,"wa_message_id":wamid,
                "transcoded":bool(prep.get("transcoded")),"fallback":prep.get("fallback","")}
    except Exception as _raw_exc:
        # Never surface a generic "unexpected error": wrap with real reason.
        exc = _raw_exc if isinstance(_raw_exc, WhatsAppError) else WhatsAppError(
            f"{type(_raw_exc).__name__}: {_raw_exc}")
        print(f"MEDIA DELIVERY FAILED msg={message_id}: {exc!r}", flush=True)
        update_delivery(message_id, "failed", error=exc)
        if exc.is_auth:
            _record_token_result(False, biz["phone_number_id"], exc)
            publish("token_health", biz["id"], {"status":"invalid","error_code":exc.code,
                    "error_message":str(exc),"fix_steps":TOKEN_FIX_STEPS,
                    "business_name":biz["name"]})
        publish("delivery_update", biz["id"], {"guest":guest,"message_id":message_id,
                "status":"failed","error_code":exc.code,"error_message":str(exc),
                "kind":"attachment","business_name":biz["name"]})
        return {"ok":False,"status":"failed","message_id":message_id,
                "error_code":exc.code,"error":str(exc)}

def send_attachment(biz, guest, actor, data):
    """JSON base64 attachment from portal/admin. Returns (code,obj).
    v35: plan-gated (voice_notes for audio/voice, attachments otherwise)
    and blocked while the subscription is read-only."""
    _mime0 = str(data.get("mime") or "").lower()
    _feat = "voice_notes" if (data.get("voice") or _mime0.startswith("audio/")) else "attachments"
    _gate = feature_gate(biz["id"], _feat) or read_only_gate(biz["id"], "send attachments")
    if _gate:
        return _gate
    guest = norm_guest(guest)
    filename = str(data.get("filename") or "attachment")[:160]
    _mime_raw = str(data.get("mime") or "application/octet-stream").strip().lower()
    mime = _mime_raw.split(";")[0].strip()
    # WhatsApp renders a true voice note only for audio/ogg;codecs=opus —
    # keep the codec parameter for upload instead of stripping it.
    if mime == "audio/ogg" and "opus" in _mime_raw:
        mime = "audio/ogg;codecs=opus"
    caption = str(data.get("caption") or "").strip()[:1024]
    b64 = data.get("data_base64") or ""
    if "," in b64[:80] and b64.startswith("data:"):
        b64 = b64.split(",",1)[1]
    try:
        raw = base64.b64decode(b64, validate=True)
    except Exception:
        return 400, {"error":"Attachment data is invalid — please choose the file again"}
    kind, err = validate_media(mime, filename, len(raw))
    if err:
        return 400, {"error":err}
    upsert_customer(biz["id"], guest, source="manual")
    icon = {"image":"🖼️ Photo","video":"🎬 Video","audio":"🎤 Audio",
            "document":"📄 Document","sticker":"🌟 Sticker"}[kind]
    if kind == "audio" and data.get("voice"):
        try:
            _dur = max(0, int(float(data.get("duration_sec") or 0)))
        except Exception:
            _dur = 0
        icon = "🎤 Voice note" + (f" ({_dur//60}:{_dur%60:02d})" if _dur else "")
        caption = ""  # WhatsApp audio has no caption
    text = icon + (f": {filename}" if kind=="document" else "") + (f" — {caption}" if caption else "")
    mid = store_message(biz["id"], guest, "manual", text, status="sending",
                        author=actor, msg_type=kind, media_mime=mime,
                        media_filename=filename, media_size=len(raw),
                        media_caption=caption)
    fid = store_media_file(biz["id"], guest, mid, raw, mime, filename, direction="out")
    record_chat_event(biz["id"], guest, actor, "replied",
                      f"{actor.get('name','Team')} sent an attachment")
    paused = maybe_auto_pause(biz, guest, actor)
    row = message_row(mid) or {}
    publish("manual_reply", biz["id"], {"guest":guest,"text":text,"message_id":mid,
            "business_name":biz["name"],"role":"manual","author_name":actor.get("name"),
            "author_key":actor.get("key"),"status":"sending","msg_type":kind,
            "media_file_id":fid,"media_mime":mime,"media_filename":filename,
            "media_caption":caption,"message":row})
    result = deliver_media_message(biz, guest, mid, kind, raw, mime, filename, caption,
                                   voice=bool(kind == "audio" and data.get("voice")))
    result.update({"paused":paused,"media_file_id":fid,"msg_type":kind})
    return 200, result

def download_inbound_media(biz, guest, message_id, wa_media_id, msg_type):
    """Guest media: Graph media id -> temporary URL -> binary -> stored blob.
    Failure leaves placeholder + media_error event; thread poll can retry."""
    if not wa_media_id:
        return
    try:
        meta = _graph_request("GET", str(wa_media_id), timeout=20)
        url, mime = meta.get("url"), meta.get("mime_type") or "application/octet-stream"
        if not url:
            raise WhatsAppError("WhatsApp did not return a media download URL")
        raw, ctype = _graph_raw("GET", url, timeout=60)
        if len(raw) > 25*1024*1024:
            raise WhatsAppError("Guest attachment larger than 25MB server cap")
        mime = (mime or ctype or "application/octet-stream").split(";")[0]
        ext = {"image/jpeg":"jpg","image/png":"png","image/webp":"webp",
               "audio/ogg":"ogg","audio/mpeg":"mp3","video/mp4":"mp4",
               "application/pdf":"pdf"}.get(mime, "bin")
        row = message_row(message_id) or {}
        filename = row.get("media_filename") or f"guest-{msg_type}-{message_id}.{ext}"
        fid = store_media_file(biz["id"], guest, message_id, raw, mime, filename,
                               wa_media_id=wa_media_id, direction="in")
        publish("media_ready", biz["id"], {"guest":guest,"message_id":message_id,
                "media_file_id":fid,"media_mime":mime,"media_filename":filename,
                "msg_type":msg_type,"business_name":biz["name"]})
        print(f"MEDIA DOWNLOADED msg={message_id} type={msg_type} bytes={len(raw)}", flush=True)
    except Exception as exc:
        print(f"MEDIA DOWNLOAD FAILED msg={message_id}: {exc}", flush=True)
        publish("media_error", biz["id"], {"guest":guest,"message_id":message_id,
                "error_message":str(exc),"business_name":biz["name"]})

def retry_message(biz, msg):
    """Retry text or media outgoing message from stored data. v25: stored
    original audio goes through the same transcode/send pipeline as first
    send; failures return the real reason, never a generic error."""
    _gate = read_only_gate(biz["id"], "resend messages")
    if _gate:
        return {"ok": False, "status": "failed", "message_id": msg.get("id"),
                "error": _gate[1]["error"], "code": _gate[1].get("code")}
    if msg.get("media_file_id") or msg.get("msg_type") in (
            "image", "video", "audio", "voice", "document", "sticker"):
        _feat = "voice_notes" if msg.get("msg_type") in ("audio", "voice") else "attachments"
        _gate = feature_gate(biz["id"], _feat)
        if _gate:
            return {"ok": False, "status": "failed", "message_id": msg.get("id"),
                    "error": _gate[1]["error"], "code": _gate[1].get("code"),
                    "feature": _feat}
    try:
        if msg.get("media_file_id"):
            with _db_lock, db() as conn:
                f = conn.execute("SELECT * FROM media_files WHERE id=? AND business_id=?",
                                 (msg["media_file_id"], biz["id"])).fetchone()
            if f and f["data"]:
                kind = msg.get("msg_type") or media_kind(f["mime"], f["filename"]) or "document"
                if kind == "voice":
                    kind = "audio"
                is_voice = kind == "audio" and str(msg.get("text") or "").startswith("🎤 Voice note")
                return deliver_media_message(biz, msg["guest_number"], msg["id"], kind,
                                             bytes(f["data"]), f["mime"], f["filename"],
                                             msg.get("media_caption") or "",
                                             voice=is_voice)
            raise WhatsAppError("Stored attachment data is missing — please attach/send it again")
        return deliver_outgoing(biz, msg["guest_number"], msg["id"], msg["text"], kind="retry")
    except Exception as exc:
        err = exc if isinstance(exc, WhatsAppError) else WhatsAppError(
            f"{type(exc).__name__}: {exc}")
        print(f"RETRY FAILED msg={msg.get('id')}: {err!r}", flush=True)
        try:
            update_delivery(msg["id"], "failed", error=err)
            publish("delivery_update", biz["id"],
                    {"guest": msg.get("guest_number"), "message_id": msg.get("id"),
                     "status": "failed", "error_code": err.code,
                     "error_message": str(err), "kind": "retry",
                     "business_name": biz.get("name")})
        except Exception:
            pass
        return {"ok": False, "status": "failed", "message_id": msg.get("id"),
                "error_code": err.code, "error": str(err)}


APP_VERSION = "37.0"


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"  # keep-alive: fewer TLS/TCP handshakes
    def handle_one_request(self):
        self._t0 = time.perf_counter()
        super().handle_one_request()
        try:
            _req_times.append((time.perf_counter()-self._t0)*1000)
            del _req_times[:-200]
        except Exception:
            pass
    def log_message(self, fmt, *args):
        print("HTTP", fmt % args, flush=True)

    # helpers -------------------------------------------------------------
    def send_bytes(self, code, data, ctype="text/plain; charset=utf-8"):
        if isinstance(data, str):
            data = data.encode()
        # ETag for dashboard HTML: instant 304 on repeat loads, new deploy = new hash
        if ctype.startswith("text/html") and code == 200:
            etag = '"' + hashlib.sha256(data).hexdigest()[:20] + '"'
            if self.headers.get("If-None-Match") == etag:
                self.send_response(304)
                self.send_header("ETag", etag)
                self.send_header("Cache-Control", "no-store, no-cache, must-revalidate")
                self.send_header("X-ServeWisely-Version", APP_VERSION)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self._etag = etag
        gz = (len(data) > 1024 and "gzip" in self.headers.get("Accept-Encoding","")
              and not ctype.startswith("text/event-stream"))
        if gz:
            data = gzip.compress(data, compresslevel=6)
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        if gz:
            self.send_header("Content-Encoding", "gzip")
            self.send_header("Vary", "Accept-Encoding")
        if getattr(self, "_etag", None):
            self.send_header("ETag", self._etag)
            self.send_header("Cache-Control", "no-store, no-cache, must-revalidate")
            self.send_header("X-ServeWisely-Version", APP_VERSION)
            self._etag = None
        if ctype.startswith("application/json"):
            self.send_header("Cache-Control", "no-store")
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
        if path == "/manifest.webmanifest":
            return self.send_json(200, {
                "name": "ServeWisely", "short_name": "ServeWisely",
                "start_url": "/portal", "scope": "/", "display": "standalone",
                "background_color": "#0b1220", "theme_color": "#0b1220",
                "icons": []})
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

    def serve_media(self, q, scoped_business_id):
        """Authenticated, business-scoped media download. No public URLs."""
        fid = q.get("id", [""])[0]
        mid = q.get("message_id", [""])[0]
        with _db_lock, db() as conn:
            if fid.isdigit():
                row = conn.execute("SELECT * FROM media_files WHERE id=?", (int(fid),)).fetchone()
            elif mid.isdigit():
                row = conn.execute("SELECT * FROM media_files WHERE message_id=? ORDER BY id DESC",
                                   (int(mid),)).fetchone()
            else:
                row = None
        if not row or not row["data"]:
            return self.send_json(404, {"error": "attachment not found or not downloaded yet"})
        if scoped_business_id and row["business_id"] != scoped_business_id:
            return self.send_json(403, {"error": "attachment belongs to another business"})
        data = bytes(row["data"])
        mime = row["mime"] or "application/octet-stream"
        inline = mime.startswith(("image/","audio/","video/")) or mime == "application/pdf"
        self.send_response(200)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "private, max-age=3600")
        self.send_header("Content-Disposition",
                         f"{'inline' if inline else 'attachment'}; filename=\"{row['filename'] or 'attachment'}\"")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def admin_get(self, path, q):
        bid = q.get("business_id", [""])[0]
        bid = int(bid) if bid.isdigit() else None
        if path == "/admin/api/stats":
            return self.send_json(200, admin_stats(bid))
        if path == "/admin/api/settings":
            st = admin_stats()
            return self.send_json(200, {"env": st["env"], "verify_token_hint": (VERIFY_TOKEN[:4] + "…" if VERIFY_TOKEN else ""),
                                        "webhook_path": "/webhook", "version": APP_VERSION,
                                        "token_health": token_health()})
        if path == "/admin/api/export":
            kind = q.get("kind", ["businesses"])[0]
            fmt = q.get("format", ["json"])[0]
            with _db_lock, db() as conn:
                if kind == "customers":
                    rows = list_customers(bid)
                elif kind == "conversations":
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
                    d["team_count"] = conn.execute("SELECT COUNT(*) c FROM team_members WHERE business_id=?",(d["id"],)).fetchone()["c"]
                    _sub = current_sub_row(conn, d["id"])
                    d["subscription"] = sub_view(conn, _sub) if _sub else None
                    out.append(d)
            return self.send_json(200, out)
        if path == "/admin/api/conversations":
            if _filter_requested(q):
                return self.send_json(200, filtered_conversations(
                    bid, "admin", q,
                    {"type": "admin", "key": "admin", "username": "admin"}))
            return self.send_json(200, admin_conversations(bid, "admin"))
        if path == "/admin/api/unread":
            per, total = unread_counts(bid, "admin")
            return self.send_json(200, {"total": total,
                "per_guest": {f"{k[0]}:{k[1]}": v for k, v in per.items()}})
        if path == "/admin/api/search":
            return self.send_json(200, search_messages(q.get("q", [""])[0], bid))
        if path == "/admin/api/media":
            return self.serve_media(q, None)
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
            bid2, guest = q.get("business_id", [""])[0], q.get("guest", [""])[0]
            since = q.get("since_id", ["0"])[0]
            since = int(since) if str(since).isdigit() else 0
            before = q.get("before_id", ["0"])[0]
            before = int(before) if str(before).isdigit() else 0
            payload = thread_payload(int(bid2) if str(bid2).isdigit() else bid2,
                                     guest, since=since, before=before,
                                     limit=q.get("limit", ["200"])[0])
            if q.get("format", [""])[0] == "v2":
                return self.send_json(200, payload)
            return self.send_json(200, payload["messages"])
        if path == "/admin/api/sync-health":
            return self.send_json(200, sync_health(bid))
        if path == "/admin/api/alerts":
            return self.send_json(200, admin_alerts(bid))
        if path == "/admin/api/team":
            if not bid: return self.send_json(400, {"error":"Choose a business first"})
            return self.send_json(200, list_team(bid))
        if path == "/admin/api/chat/meta":
            if not bid: return self.send_json(400, {"error":"Choose a business first"})
            return self.send_json(200, chat_meta(bid, q.get("guest",[""])[0]))
        if path == "/admin/api/customers":
            return self.send_json(200, {"customers": list_customers(bid, **_cust_filters(q)),
                                        "stats": customer_stats(bid)})
        if path == "/admin/api/customers/detail":
            bid2 = bid
            if not bid2:
                return self.send_json(400, {"error": "Choose a business first"})
            d = customer_detail(bid2, q.get("id", [None])[0], q.get("phone", [""])[0])
            return self.send_json(200 if d else 404, d or {"error": "customer not found"})
        if path == "/admin/api/customers/export":
            custs = list_customers(bid, **_cust_filters(q))
            if q.get("format", ["csv"])[0] == "json":
                return self.send_json(200, custs)
            return self.send_bytes(200, customers_csv(custs), "text/csv; charset=utf-8")
        if path == "/admin/api/entitlements":
            if not bid:
                return self.send_json(400, {"error": "Choose a business first"})
            return self.send_json(200, entitlements_for_business(bid))
        if path == "/admin/api/billing":
            billing_daily_check()
            return self.send_json(200, admin_billing())
        if path == "/admin/api/billing/export":
            return self.send_bytes(200, billing_export_csv(), "text/csv; charset=utf-8")
        if path == "/admin/api/billing/invoice":
            inv = billing_invoice(None, q.get("id", [""])[0])
            return self.send_json(200 if inv else 404, inv or {"error": "invoice not found"})
        if path == "/admin/api/billing/daily-check":
            return self.send_json(200, billing_daily_check())
        if path == "/admin/api/notifications":
            return self.send_json(200, notifications_list(
                "admin", None, "admin", True, q.get("limit", ["50"])[0]))
        return self.send_json(404, {"error": "not found"})

    # POST / PUT / DELETE --------------------------------------------------
    def do_POST(self):
        path = urlparse(self.path).path
        if path == "/webhook":
            payload = self.read_json()
            print("WEBHOOK RECEIVED", json.dumps(payload)[:500], flush=True)
            contexts = []
            try:
                kv_set("last_webhook_at", now_iso())
                for entry in payload.get("entry", []):
                    for change in entry.get("changes", []):
                        value = change.get("value", {})
                        phone_id = value.get("metadata", {}).get("phone_number_id", "")
                        names = {}
                        for c in value.get("contacts", []) or []:
                            wa = norm_guest(c.get("wa_id", ""))
                            nm = ((c.get("profile") or {}).get("name") or "").strip()
                            if wa and nm:
                                names[wa] = nm
                        for msg in value.get("messages", []) or []:
                            guest = norm_guest(msg.get("from", ""))
                            if not guest:
                                continue
                            text, mtype, media_id = extract_guest_message(msg)
                            if not text:
                                continue
                            # Reactions/system notes are stored for sync but
                            # should not trigger an AI reply loop.
                            ctx = prepare_guest_message(
                                phone_id, guest, text,
                                wa_inbound_id=msg.get("id"),
                                msg_type=mtype, media_id=media_id,
                                guest_name=names.get(guest, ""))
                            if ctx and media_id and mtype in ("image","video","audio","voice","document","sticker") and has_feature(ctx["biz"]["id"], "voice_notes" if mtype in ("audio","voice") else "attachments"):
                                _m = msg.get(mtype) or {}
                                with _db_lock, db() as _conn:
                                    _conn.execute(
                                        "UPDATE messages SET media_caption=?,media_filename=?,media_mime=? WHERE id=?",
                                        ((_m.get("caption") or "")[:1024],
                                         (_m.get("filename") or "")[:160],
                                         _m.get("mime_type"), ctx["mid"]))
                                threading.Thread(
                                    target=download_inbound_media,
                                    args=(ctx["biz"], guest, ctx["mid"], media_id, mtype),
                                    daemon=True).start()
                            if ctx and mtype not in ("reaction", "system"):
                                contexts.append(ctx)
                            elif ctx:
                                # still score/store; suppress auto-reply
                                ctx["manual_mode"] = True
                                contexts.append(ctx)
                        for st in value.get("statuses", []) or []:
                            handle_status_webhook(phone_id, st)
            except Exception as exc:
                print("WEBHOOK ERROR:", repr(exc), flush=True)
            self.send_bytes(200, "EVENT_RECEIVED")
            for ctx in contexts:
                threading.Thread(target=process_guest_analysis_serial, args=(ctx,),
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
            _actor = {"type":"admin","id":None,"key":"admin","name":"ServeWisely Admin",
                      "username":"admin","role":"admin","permissions":list(ALL_PERMISSIONS)}
            if path.startswith("/admin/api/notifications/"):
                code, obj = notifications_post("admin", None, "admin", True,
                                               path, data)
                return self.send_json(code, obj)
            if path.startswith("/admin/api/billing/"):
                code, obj = billing_admin_post(path, data)
                return self.send_json(code, obj)
            if path.startswith("/admin/api/team/"):
                bid = data.get("business_id") or data.get("id_business")
                code, obj = team_post(int(bid) if str(bid).isdigit() else None, path, data, _actor)
                return self.send_json(code, obj)
            if path.startswith("/admin/api/chat/"):
                bid = data.get("business_id")
                code, obj = chat_action(int(bid) if str(bid).isdigit() else None, path, data, _actor)
                return self.send_json(code, obj)
            if path.startswith("/admin/api/customers/") or path in (
                    "/admin/api/start-chat", "/admin/api/template-send"):
                bid = data.get("business_id") or data.get("id_business")
                code, obj = customer_post(int(bid) if str(bid).isdigit() else None, path, data, actor=_actor)
                return self.send_json(code, obj)
            if path == "/admin/api/attachment":
                bid = data.get("business_id")
                with _db_lock, db() as conn:
                    biz = conn.execute("SELECT * FROM businesses WHERE id=?", (bid,)).fetchone()
                if not biz:
                    return self.send_json(404, {"error": "business not found"})
                code, obj = send_attachment(dict(biz), data.get("guest",""), _actor, data)
                return self.send_json(code, obj)
            if path == "/admin/api/retry":
                with _db_lock, db() as conn:
                    msg = conn.execute("SELECT * FROM messages WHERE id=?", (data.get("message_id"),)).fetchone()
                    biz = conn.execute("SELECT * FROM businesses WHERE id=?",
                                       (msg["business_id"],)).fetchone() if msg else None
                if not msg or msg["role"] not in ("assistant", "manual", "alert") or not biz:
                    return self.send_json(404, {"error": "message not found or not retryable"})
                return self.send_json(200, retry_message(dict(biz), dict(msg)))
            if path == "/admin/api/mark-read":
                mark_read(data.get("business_id"), data.get("guest", ""), "admin")
                return self.send_json(200, {"ok": True})
            if path == "/admin/api/guest/update":
                bid, guest = data.get("business_id"), data.get("guest", "")
                if "avatar" in data:
                    ok, err = validate_avatar(data.get("avatar", ""))
                    if not ok:
                        return self.send_json(400, {"error": err})
                _gc, _ = upsert_customer(bid, guest, name=str(data.get("name",""))[:80],
                                tags=str(data.get("tags",""))[:300],
                                notes=str(data.get("notes",""))[:3000],
                                vip=bool(data.get("vip")), source="manual")
                if "avatar" in data and _gc:
                    with _db_lock, db() as conn:
                        conn.execute("UPDATE customers SET avatar=? WHERE id=?",
                                     (str(data.get("avatar") or ""), _gc["id"]))
                publish("guest_updated", bid, {"guest": guest})
                return self.send_json(200, {"ok": True, "profile": guest_profile(bid, guest)})
            if path == "/admin/api/businesses":
                ok, err = validate_logo(data.get("logo", ""))
                if not ok:
                    return self.send_json(400, {"error": err})
                data["brand_color"] = validate_color(data.get("brand_color"))
                vals = [data.get(f, "") for f in BIZ_FIELDS]
                vals[BIZ_FIELDS.index("ai_enabled")] = 1 if data.get("ai_enabled", True) else 0
                vals[BIZ_FIELDS.index("auto_pause_on_human_reply")] = 1 if data.get("auto_pause_on_human_reply", True) else 0
                with _db_lock, db() as conn:
                    cur = conn.execute(
                        f"INSERT INTO businesses ({','.join(BIZ_FIELDS)},created_at) VALUES ({','.join('?' * len(BIZ_FIELDS))},?)",
                        (*vals, now_iso()))
                    bid = cur.lastrowid
                publish("profile_changed", bid, dict(biz_identity(bid), by="admin"))
                notify_admin(bid, "business_created", "New business created",
                             f"{data.get('name') or 'A business'} was added to ServeWisely.",
                             link_page="businesses",
                             link_params={"business_id": bid},
                             entity_type="business", entity_id=bid,
                             dedupe_key=f"business:{bid}:created",
                             category="system")
                return self.send_json(200, {"ok": True, "id": bid,
                                            "profile": biz_identity(bid).get("business")})
            if path == "/admin/api/businesses/update":
                ok, err = validate_logo(data.get("logo", ""))
                if not ok:
                    return self.send_json(400, {"error": err})
                data["brand_color"] = validate_color(data.get("brand_color"))
                bid = data.get("id")
                sets = ",".join(f"{f}=?" for f in BIZ_FIELDS)
                vals = [data.get(f, "") for f in BIZ_FIELDS]
                vals[BIZ_FIELDS.index("ai_enabled")] = 1 if data.get("ai_enabled", True) else 0
                vals[BIZ_FIELDS.index("auto_pause_on_human_reply")] = 1 if data.get("auto_pause_on_human_reply", True) else 0
                with _db_lock, db() as conn:
                    conn.execute(f"UPDATE businesses SET {sets} WHERE id=?", (*vals, bid))
                ident = biz_identity(bid)
                publish("profile_changed", bid, dict(ident, by="admin"))
                publish("business_updated", bid, dict(ident, by="admin"))
                return self.send_json(200, {"ok": True, "profile": ident.get("business")})
            if path == "/admin/api/businesses/delete":
                with _db_lock, db() as conn:
                    conn.execute("DELETE FROM sessions WHERE business_id=?", (data.get("id"),))
                    conn.execute("DELETE FROM business_users WHERE business_id=?", (data.get("id"),))
                    conn.execute("DELETE FROM customers WHERE business_id=?", (data.get("id"),))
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
                notify_admin(nid, "business_created", "Business duplicated",
                             f"{src['name']} (copy) was created.",
                             link_page="businesses",
                             link_params={"business_id": nid},
                             entity_type="business", entity_id=nid,
                             dedupe_key=f"business:{nid}:created",
                             category="system")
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
                bid, guest, text = data.get("business_id"), norm_guest(data.get("guest", "")), data.get("text", "")
                _gate = read_only_gate(bid, "send messages") if bid else None
                if _gate:
                    return self.send_json(_gate[0], _gate[1])
                with _db_lock, db() as conn:
                    biz = conn.execute("SELECT * FROM businesses WHERE id=?", (bid,)).fetchone()
                if not biz:
                    return self.send_json(404, {"error": "business not found"})
                biz = dict(biz)
                upsert_customer(bid, guest, source="manual")
                mid = store_message(bid, guest, "manual", text, status="sending", author=_actor)
                record_chat_event(bid, guest, _actor, "replied", f"{_actor['name']} replied")
                _paused = maybe_auto_pause(biz, guest, _actor)
                publish("manual_reply", bid, {"guest": guest, "text": text, "message_id": mid,
                        "business_name": biz["name"], "role": "manual", "by": "admin",
                        "author_name": _actor["name"], "author_key": "admin",
                        "status": "sending"})
                result = deliver_outgoing(biz, guest, mid, text, kind="manual_reply")
                result["paused"] = _paused
                print("MANUAL REPLY", result["status"], biz["name"], "to", guest, flush=True)
                return self.send_json(200, result)
            if path in ("/admin/api/pause", "/admin/api/resume"):
                bid = data.get("business_id")
                paused = set_pause(bid, data.get("guest",""),
                                   path.endswith("/pause"), _actor)
                return self.send_json(200, {"ok": True, "paused": paused,
                                            "guest": norm_guest(data.get("guest",""))})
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
        member = None
        with _db_lock, db() as conn:
            user = conn.execute("SELECT * FROM business_users WHERE username=?", (username,)).fetchone()
            if not user:
                member = conn.execute("SELECT * FROM team_members WHERE username=?", (username,)).fetchone()
            acct = user or member
            biz = None
            if acct:
                biz = conn.execute("SELECT id,name,type FROM businesses WHERE id=?",
                                   (acct["business_id"],)).fetchone()
        if not acct or not check_password(password, acct["password_hash"]):
            record_login_fail(username, ip)
            return self.send_json(401, {"error": "Wrong username or password"})
        if not acct["is_active"]:
            return self.send_json(403, {"error": "This login is disabled. Please contact your business owner."})
        clear_login_fails(username, ip)
        with _db_lock, db() as conn:
            if member:
                conn.execute("UPDATE team_members SET last_login=?,last_active=? WHERE id=?",
                             (now_iso(), time.time(), member["id"]))
            else:
                conn.execute("UPDATE business_users SET last_login=? WHERE id=?", (now_iso(), user["id"]))
        print(f"PORTAL LOGIN username={username} business_id={acct['business_id']} member={bool(member)}", flush=True)
        token = create_session("business", acct["business_id"], username,
                               member_id=member["id"] if member else None)
        sess = get_session(token)
        return self.send_json(200, {"ok": True, "token": token,
                                    "username": username,
                                    "actor": actor_from_session(sess),
                                    "business": dict(biz) if biz else None})

    def portal_get(self, path, q, sess):
        bid = sess["business_id"]
        actor = actor_from_session(sess)
        if not actor:
            return self.send_json(401, {"error": "unauthorized"})
        touch_member_active(sess)
        perm = portal_perm_for(path, "GET")
        if perm and not has_perm(actor, perm):
            return self.send_json(403, {"error": f"You do not have permission: {PERMISSION_LABELS.get(perm,perm)} ({perm})"})
        _feat = portal_feature_for(path, "GET")
        if _feat:
            _gate = feature_gate(bid, _feat)
            if _gate:
                return self.send_json(_gate[0], _gate[1])
        if path == "/portal/api/media" and not (
                has_feature(bid, "attachments") or has_feature(bid, "voice_notes")):
            _gate = feature_gate(bid, "attachments")
            return self.send_json(_gate[0], _gate[1])
        if path == "/portal/api/entitlements":
            return self.send_json(200, entitlements_for_business(bid))
        if path == "/portal/api/me":
            with _db_lock, db() as conn:
                biz = conn.execute("SELECT * FROM businesses WHERE id=?", (bid,)).fetchone()
            if not biz:
                return self.send_json(404, {"error": "business not found"})
            d = dict(biz)
            d.pop("phone_number_id", None)
            return self.send_json(200, {"username": sess["username"], "business": d,
                                        "actor": actor, "permissions": actor["permissions"],
                                        "permission_labels": PERMISSION_LABELS,
                                        "role_presets": ROLE_PRESETS,
                                        "entitlements": entitlements_for_business(bid)})
        if path == "/portal/api/stats":
            _stats = admin_stats(bid)
            if not has_feature(bid, "analytics_overview"):
                # Basic Overview stays; advanced analytics are plan-gated.
                _stats = dict(_stats)
                _stats["risk_distribution"] = {"low": 0, "medium": 0, "high": 0, "critical": 0}
                _stats["by_business"] = []
                _stats["avg_risk"] = 0
                _stats["analytics_locked"] = True
            return self.send_json(200, _stats)
        if path == "/portal/api/conversations":
            if _filter_requested(q):
                return self.send_json(200, filtered_conversations(
                    bid, "portal", q, actor))
            return self.send_json(200, admin_conversations(bid, "portal"))
        if path == "/portal/api/unread":
            per, total = unread_counts(bid, "portal")
            return self.send_json(200, {"total": total,
                "per_guest": {k[1]: v for k, v in per.items()}})
        if path == "/portal/api/search":
            return self.send_json(200, search_messages(q.get("q", [""])[0], bid))
        if path == "/portal/api/media":
            return self.serve_media(q, bid)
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
            before = q.get("before_id", ["0"])[0]
            before = int(before) if str(before).isdigit() else 0
            payload = thread_payload(bid, guest, since=since, before=before,
                                     limit=q.get("limit", ["200"])[0])
            if q.get("format", [""])[0] == "v2":
                return self.send_json(200, payload)
            return self.send_json(200, payload["messages"])
        if path == "/portal/api/sync-health":
            return self.send_json(200, sync_health(bid))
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
        if path == "/portal/api/team":
            return self.send_json(200, list_team(bid))
        if path == "/portal/api/chat/meta":
            return self.send_json(200, chat_meta(bid, q.get("guest",[""])[0]))
        if path == "/portal/api/customers":
            return self.send_json(200, {"customers": list_customers(bid, **_cust_filters(q)),
                                        "stats": customer_stats(bid)})
        if path == "/portal/api/customers/detail":
            d = customer_detail(bid, q.get("id", [None])[0], q.get("phone", [""])[0])
            return self.send_json(200 if d else 404, d or {"error": "customer not found"})
        if path == "/portal/api/customers/export":
            custs = list_customers(bid, **_cust_filters(q))
            if q.get("format", ["csv"])[0] == "json":
                return self.send_json(200, custs)
            return self.send_bytes(200, customers_csv(custs), "text/csv; charset=utf-8")
        if path == "/portal/api/billing":
            return self.send_json(200, billing_for_business(bid))
        if path == "/portal/api/notifications":
            return self.send_json(200, notifications_list(
                "business", bid, actor["key"],
                has_perm(actor, "billing.view"), q.get("limit", ["50"])[0]))
        if path == "/portal/api/billing/invoice":
            inv = billing_invoice(bid, q.get("id", [""])[0])
            if inv == "forbidden":
                return self.send_json(403, {"error": "invoice belongs to another business"})
            return self.send_json(200 if inv else 404, inv or {"error": "invoice not found"})
        return self.send_json(404, {"error": "not found"})

    def portal_post(self, path, data, sess):
        bid = sess["business_id"]  # always from session, never from client
        actor = actor_from_session(sess)
        if not actor:
            return self.send_json(401, {"error": "unauthorized"})
        touch_member_active(sess)
        perm = portal_perm_for(path, "POST")
        # chat/assign has self-assign exception inside chat_action
        if perm and path != "/portal/api/chat/assign" and not has_perm(actor, perm):
            return self.send_json(403, {"error": f"You do not have permission: {PERMISSION_LABELS.get(perm,perm)} ({perm})"})
        _feat = portal_feature_for(path, "POST", data)
        if _feat:
            _gate = feature_gate(bid, _feat)
            if _gate:
                return self.send_json(_gate[0], _gate[1])
        if path in ("/portal/api/reply", "/portal/api/retry",
                    "/portal/api/template-send", "/portal/api/attachment"):
            _gate = read_only_gate(bid, "send messages")
            if _gate:
                return self.send_json(_gate[0], _gate[1])
        try:
            if path.startswith("/portal/api/notifications/"):
                code, obj = notifications_post(
                    "business", bid, actor["key"],
                    has_perm(actor, "billing.view"), path, data)
                return self.send_json(code, obj)
            if path.startswith("/portal/api/billing/"):
                code, obj = billing_portal_post(bid, path, data, actor)
                return self.send_json(code, obj)
            if path.startswith("/portal/api/team/"):
                code, obj = team_post(bid, path, data, actor)
                return self.send_json(code, obj)
            if path.startswith("/portal/api/chat/"):
                code, obj = chat_action(bid, path, data, actor)
                return self.send_json(code, obj)
            if path.startswith("/portal/api/customers/") or path in (
                    "/portal/api/start-chat", "/portal/api/template-send"):
                code, obj = customer_post(bid, path, data, actor=actor)
                return self.send_json(code, obj)
            if path == "/portal/api/attachment":
                with _db_lock, db() as conn:
                    biz = conn.execute("SELECT * FROM businesses WHERE id=?", (bid,)).fetchone()
                if not biz:
                    return self.send_json(404, {"error": "business not found"})
                code, obj = send_attachment(dict(biz), data.get("guest",""), actor, data)
                return self.send_json(code, obj)
            if path == "/portal/api/retry":
                with _db_lock, db() as conn:
                    msg = conn.execute("SELECT * FROM messages WHERE id=? AND business_id=?",
                                       (data.get("message_id"), bid)).fetchone()
                    biz = conn.execute("SELECT * FROM businesses WHERE id=?", (bid,)).fetchone()
                if not msg or msg["role"] not in ("assistant", "manual", "alert") or not biz:
                    return self.send_json(404, {"error": "message not found or not retryable"})
                return self.send_json(200, retry_message(dict(biz), dict(msg)))
            if path == "/portal/api/mark-read":
                mark_read(bid, data.get("guest", ""), "portal")
                return self.send_json(200, {"ok": True})
            if path == "/portal/api/guest/update":
                guest = data.get("guest", "")
                if "avatar" in data:
                    ok, err = validate_avatar(data.get("avatar", ""))
                    if not ok:
                        return self.send_json(400, {"error": err})
                _gc, _ = upsert_customer(bid, guest, name=str(data.get("name",""))[:80],
                                tags=str(data.get("tags",""))[:300],
                                notes=str(data.get("notes",""))[:3000],
                                vip=bool(data.get("vip")), source="manual")
                if "avatar" in data and _gc:
                    with _db_lock, db() as conn:
                        conn.execute("UPDATE customers SET avatar=? WHERE id=?",
                                     (str(data.get("avatar") or ""), _gc["id"]))
                publish("guest_updated", bid, {"guest": guest})
                return self.send_json(200, {"ok": True, "profile": guest_profile(bid, guest)})
            if path == "/portal/api/reply":
                guest, text = norm_guest(data.get("guest", "")), (data.get("text") or "").strip()
                if not guest or not text:
                    return self.send_json(400, {"error": "guest and text required"})
                with _db_lock, db() as conn:
                    biz = conn.execute("SELECT * FROM businesses WHERE id=?", (bid,)).fetchone()
                biz = dict(biz)
                upsert_customer(bid, guest, source="manual")
                mid = store_message(bid, guest, "manual", text, status="sending", author=actor)
                record_chat_event(bid, guest, actor, "replied", f"{actor['name']} replied")
                _paused = maybe_auto_pause(biz, guest, actor)
                publish("manual_reply", bid, {"guest": guest, "text": text, "message_id": mid,
                        "business_name": biz["name"], "role": "manual", "by": "portal",
                        "author_name": actor["name"], "author_key": actor["key"],
                        "status": "sending"})
                result = deliver_outgoing(biz, guest, mid, text, kind="manual_reply")
                result["paused"] = _paused
                print("PORTAL MANUAL REPLY", result["status"], biz["name"], "to", guest, flush=True)
                return self.send_json(200, result)
            if path in ("/portal/api/pause", "/portal/api/resume"):
                paused = set_pause(bid, data.get("guest",""),
                                   path.endswith("/pause"), actor)
                return self.send_json(200, {"ok": True, "paused": paused,
                                            "guest": norm_guest(data.get("guest",""))})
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
                        "location", "policies", "tone", "ai_enabled", "quick_replies",
                        "logo", "brand_color", "auto_pause_on_human_reply",
                        "owner_name", "owner_avatar", "owner_title",
                        "owner_phone", "owner_email"]
                if "logo" in data:
                    ok, err = validate_logo(data.get("logo", ""))
                    if not ok:
                        return self.send_json(400, {"error": err})
                if "brand_color" in data:
                    data["brand_color"] = validate_color(data.get("brand_color"))
                if "owner_avatar" in data:
                    ok, err = validate_avatar(data.get("owner_avatar", ""))
                    if not ok:
                        return self.send_json(400, {"error": err})
                # phone_number_id intentionally not editable here
                sets, vals = [], []
                for f in safe:
                    if f in data:
                        sets.append(f"{f}=?")
                        vals.append((1 if data[f] else 0) if f in ("ai_enabled","auto_pause_on_human_reply") else str(data[f]).strip())
                if not sets:
                    return self.send_json(400, {"error": "nothing to update"})
                if "name" in data and not str(data["name"]).strip():
                    return self.send_json(400, {"error": "Business name is required"})
                with _db_lock, db() as conn:
                    conn.execute(f"UPDATE businesses SET {','.join(sets)} WHERE id=?", (*vals, bid))
                ident = biz_identity(bid)
                publish("profile_changed", bid, dict(ident, by="portal"))
                publish("business_updated", bid, dict(ident, by="portal"))
                return self.send_json(200, {"ok": True, "profile": ident.get("business")})
            if path == "/portal/api/my-profile":
                # Own profile only. Role/permissions/username in payload are
                # ignored — a member can never escalate via this endpoint.
                prof, perr = clean_profile_fields(data)
                if perr:
                    return self.send_json(400, {"error": perr})
                name = str(data.get("name") or "").strip()[:80]
                if sess.get("member_id"):
                    sets, vals = [], []
                    if name:
                        sets.append("name=?"); vals.append(name)
                    for f in ("avatar","title","phone","email","bio"):
                        if f in prof:
                            sets.append(f"{f}=?"); vals.append(prof[f])
                    if not sets:
                        return self.send_json(400, {"error": "nothing to update"})
                    with _db_lock, db() as conn:
                        conn.execute(f"UPDATE team_members SET {','.join(sets)} "
                                     "WHERE id=? AND business_id=?",
                                     (*vals, sess["member_id"], bid))
                else:
                    sets, vals = [], []
                    if name:
                        sets.append("owner_name=?"); vals.append(name)
                    for f in ("avatar","title","phone","email"):
                        if f in prof:
                            sets.append(f"owner_{f}=?"); vals.append(prof[f])
                    if not sets:
                        return self.send_json(400, {"error": "nothing to update"})
                    with _db_lock, db() as conn:
                        conn.execute(f"UPDATE businesses SET {','.join(sets)} WHERE id=?",
                                     (*vals, bid))
                publish("profile_changed", bid, dict(biz_identity(bid), my_profile=True))
                return self.send_json(200, {"ok": True,
                                            "actor": actor_from_session(sess)})
            if path == "/portal/api/change-password":
                current = data.get("current_password") or ""
                new = data.get("new_password") or ""
                if len(new) < 8:
                    return self.send_json(400, {"error": "New password must be at least 8 characters"})
                table = "team_members" if sess.get("member_id") else "business_users"
                with _db_lock, db() as conn:
                    if sess.get("member_id"):
                        user = conn.execute("SELECT * FROM team_members WHERE id=? AND business_id=?",
                                            (sess["member_id"], bid)).fetchone()
                    else:
                        user = conn.execute("SELECT * FROM business_users WHERE username=? AND business_id=?",
                                            (sess["username"], bid)).fetchone()
                    if not user or not check_password(current, user["password_hash"]):
                        return self.send_json(401, {"error": "Current password is wrong"})
                    conn.execute(f"UPDATE {table} SET password_hash=?, "
                                 "token_version=COALESCE(token_version,1)+1 WHERE id=?",
                                 (hash_password(new), user["id"]))
                print(f"PORTAL PASSWORD CHANGED username={sess['username']}", flush=True)
                return self.send_json(200, {"ok": True,
                    "token": create_session("business", bid, sess["username"],
                                            member_id=sess.get("member_id"))})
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
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="theme-color" content="#0b1220">
<meta name="mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
<link rel="manifest" href="/manifest.webmanifest">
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

/* v36 no-flash boot */
body.sw-booting #loginWrap,body.sw-booting #login,body.sw-booting #shell{display:none!important}
#swSplash{position:fixed;inset:0;z-index:200;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:14px;background:radial-gradient(1000px 500px at 80% -10%,#123a34 0,transparent 60%),#0b1220;color:#e8eefc;font-family:Inter,-apple-system,"Segoe UI",Roboto,Arial,sans-serif}
#swSplash .sw-splash-logo{font-size:34px;font-weight:850;letter-spacing:-.02em}
#swSplash .sw-splash-logo span{color:#14d3a2}
#swSplash .sw-splash-sub{color:#93a4c4;font-size:12px;font-weight:700;letter-spacing:.09em;text-transform:uppercase}
#swSplash .sw-spin{width:34px;height:34px;border-radius:50%;border:3px solid #223254;border-top-color:#14d3a2;animation:swspin .8s linear infinite}
@keyframes swspin{to{transform:rotate(360deg)}}
.kpi{min-height:104px}.card{min-height:56px}
.sw-skel{border-radius:12px;background:linear-gradient(90deg,#16223c,#1e2c47,#16223c);background-size:200% 100%;animation:sh 1.2s infinite;min-height:88px;margin:0 0 14px}
</style></head><body class="sw-booting">

<div id="swSplash" role="status" aria-label="Loading ServeWisely"><div class="sw-splash-logo">Serve<span>Wisely</span></div><div class="sw-spin"></div><div class="sw-splash-sub">Admin · Loading…</div></div>
<div id="loginWrap" class="hidden">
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
      <button data-view="customers" onclick="show('customers')">👥 Customers</button>
      <button data-view="alerts" onclick="show('alerts')">◎ Radar Alerts <span class="count hidden" id="alertCount"></span></button>
      <button data-view="settings" onclick="show('settings')">⚙ Settings</button>
    </nav>
    <div class="side-foot" id="swSideFoot">
      <div class="sw-foot-status"><span class="dot"></span><span id="liveStatus">Live · real-time</span></div>
      <div class="sw-foot-role" id="whoami">Super admin · ServeWisely</div>
      <button class="btn ghost sm sw-foot-logout" onclick="logout()">Log out</button>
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
        <button class="btn" style="margin-left:auto" onclick="crmNewChat()">＋ New chat</button>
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
        <div class="card" id="guestDetailsCard"><div id="assignSlot"></div><div id="rtGuestPanel">
          <div class="empty">Select a guest chat — assignment and guest details will appear here.</div></div></div>
      </div>
    </section>

    <section id="view-customers" class="hidden"></section>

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
const TITLES={overview:['Overview','Your AI guest assistant at a glance'],businesses:['Businesses','Every restaurant, café and hotel ServeWisely serves'],conversations:['Conversations','WhatsApp guest chats — AI, manual replies and takeover'],customers:['Customers','Your guest list — auto-added from WhatsApp, import/export, segments'],alerts:['Radar Alerts','Unhappy guests caught before the 1-star review'],settings:['Settings','Connection, security and data'],team:['Team','Members, permissions & chat assignment']};

function setHtml(el,html){
  if(!el)return false;
  const sig=html.replace(/data-time="[^"]*">[^<]*/g,'data-time="">');
  if(el.dataset.htmlSig===sig)return false; /* unchanged: zero DOM writes */
  const st=el.scrollTop,sl=el.scrollLeft;
  el.dataset.htmlSig=sig;el.innerHTML=html;
  el.scrollTop=st;el.scrollLeft=sl;
  return true;
}
function toast(msg,err){const t=document.createElement('div');t.className='toast'+(err?' err':'');t.textContent=msg;$('toasts').appendChild(t);setTimeout(()=>t.remove(),3600);}
let _sessionExpiredShown=false;
function sessionExpired(){
  if(_sessionExpiredShown)return;_sessionExpiredShown=true;
  if(window.RT&&RT.es)RT.es.close();
  if(window.RT&&RT.poll)clearInterval(RT.poll);
  PW='';ADMIN_TOKEN='';try{sessionStorage.removeItem('sw_admin_alive');}catch(_){}
  localStorage.removeItem('sw_pw');localStorage.removeItem('sw_admin_token');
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
    localStorage.setItem('sw_pw',PW);_sessionExpiredShown=false;
    window.__swManualLogin=true;enter();}
  catch(e){$('loginErr').textContent='Wrong password. Try again.';}
}
function logout(){if(window.RT&&RT.es)RT.es.close();
  try{sessionStorage.removeItem('sw_admin_alive');}catch(_){}
  localStorage.removeItem('sw_pw');localStorage.removeItem('sw_admin_token');location.reload();}
function enter(){$('loginWrap').classList.add('hidden');$('shell').classList.remove('hidden');
  /* v35 landing: explicit login -> Overview. Closing tab/browser and
     coming back (new tab session, no sessionStorage alive flag) ->
     Overview. Refreshing the same tab (alive flag present) -> stay
     on the page you were on. */
  current=null;window._restoredGuest=false;
  var _alive=false;try{_alive=sessionStorage.getItem('sw_admin_alive')==='1';
    sessionStorage.setItem('sw_admin_alive','1');}catch(_){}
  var _target='overview';
  if(!window.__swManualLogin&&_alive){
    var _saved=null;try{_saved=localStorage.getItem('sw_admin_view');}catch(_){}
    if(_saved&&(_saved==='billing'||TITLES[_saved]))_target=_saved;
  }
  window.__swManualLogin=false;
  window.__swLanding=_target;
  /* v24: never restore a persisted search/legacy risk filter on login —
     it hid guest chats invisibly (empty search box, Guests 1, no chats) */
  searchQ='';try{localStorage.removeItem('sw_admin_search');
    localStorage.removeItem('sw_admin_riskFilter');}catch(_){}
  const _gs=$('globalSearch');if(_gs)_gs.value='';
  const _rf0=$('riskFilter');if(_rf0)_rf0.value='';
  ['alertFilter','typeFilter'].forEach(id=>{const el=$(id),val=localStorage.getItem('sw_admin_'+id);
    if(el&&val!=null)el.value=val;});
  if(!stats&&_target==='overview')setHtml($('view-overview'),
    '<div class="card empty"><div class="big">▦</div>Loading overview…</div>');
  show(_target);loadAll();}
function show(v){
  if(!TITLES[v])v='overview';
  view=v;window._navSeq=(window._navSeq||0)+1;
  try{localStorage.setItem('sw_admin_view',v);}catch(_){}
  Object.keys(TITLES).forEach(x=>{
    const sec=$('view-'+x);if(sec)sec.classList.toggle('hidden',x!==v);
    const btn=document.querySelector(`nav button[data-view="${x}"]`);
    if(btn)btn.classList.toggle('active',x===v);
  });
  $('pageTitle').textContent=TITLES[v][0];$('pageSub').textContent=TITLES[v][1];
  if(v==='team'){if(window.__swTeam)window.__swTeam.loadTeam();}
  else if(stats)({overview:renderOverview,businesses:renderBusinesses,conversations:renderConversations,
    customers:renderCustomers,alerts:renderAlerts,settings:renderSettings}[v]||(()=>{}))();
  else if(v==='customers')renderCustomers();
  if(v==='conversations'&&current&&window.rtGuestPanel)rtGuestPanel(current.bid,current.guest);
}
function onSearch(){searchQ=$('globalSearch').value.trim().toLowerCase();renderBusinesses();renderConversations();renderAlerts();}
function bizParam(){const v=$('bizFilter').value;return v?`?business_id=${v}`:'';}
async function loadAll(manual){
  try{
    const bp=bizParam();
    [stats,businesses,convs,alerts]=await Promise.all([
      api('/admin/api/stats'+bp),api('/admin/api/businesses'),
      api('/admin/api/conversations'+bp),api('/admin/api/alerts'+bp)]);
    try{RT.lastPoll=new Date();rtMarkSync();}catch(_){} /* v20 pill truth from first load */
    const sel=$('bizFilter'),cur=sel.value;
    if(setHtml(sel,'<option value="">All businesses</option>'+businesses.map(b=>`<option value="${b.id}">${esc(b.name)}</option>`).join('')))
      sel.value=cur||localStorage.getItem('sw_admin_bizFilter')||'';
    const open=alerts.filter(a=>!a.resolved).length;
    $('alertCount').textContent=open;$('alertCount').classList.toggle('hidden',!open);
    $('liveStatus').textContent='Live · updated '+new Date().toLocaleTimeString(undefined,{hour:'numeric',minute:'2-digit'});
    const _sig=JSON.stringify([stats,businesses,convs,alerts]);
    if(_sig!==window._loadSig||manual){window._loadSig=_sig;
      ({overview:renderOverview,businesses:renderBusinesses,conversations:renderConversations,
        customers:renderCustomers,alerts:renderAlerts,settings:renderSettings}[view]||renderOverview)();
      if(view==='conversations'&&current)rtGuestPanel(current.bid,current.guest);
    }
    if(!window._restoredGuest){window._restoredGuest=true;
      try{const g=JSON.parse(localStorage.getItem('sw_admin_guest')||'null');
        if(g&&convs.some(c=>c.business_id===g.bid&&c.guest_number===g.guest)&&view==='conversations')
          openThread(g.bid,g.guest);}catch(_){}}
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
      <span style="color:var(--muted);font-size:12.5px" data-time="${a.created_at}">${fmtTime(a.created_at)}</span></div>`).join('')
    :'<div class="empty"><div class="big">◎</div>No Radar alerts. Guests are happy.</div>';
  const recentConvs=convs.slice(0,5).map(c=>
    `<div class="guest" onclick="show('conversations');openThread(${c.business_id},'${c.guest_number}')">
      <div class="avatar">${esc((c.business_name||'?')[0])}${c.needs_attention?'<span class="unread"></span>':''}</div>
      <div class="meta"><div class="name">+${esc(c.guest_number)} ${riskBadge(c.latest_risk)}</div>
      <div class="last">${esc(c.business_name||'')} · ${esc(String(c.last_text||'').replace(/^\[Template sent: (.+)\]$/,'Template: $1'))}</div></div>
      <span class="when" data-time="${c.last_at}">${fmtTime(c.last_at)}</span></div>`).join('')
    ||'<div class="empty">No conversations yet. Message your WhatsApp number to test.</div>';
  setHtml($('view-overview'),`
  <div class="kpis">
    <div class="kpi"><div class="label">Businesses</div><div class="value">${stats.businesses}</div><div class="delta">${stats.ai_on} with AI on</div></div>
    <div class="kpi"><div class="label">Guest messages today</div><div class="value">${stats.messages_today}</div>${delta(stats.messages_today,stats.messages_yesterday)}</div>
    <div class="kpi"><div class="label">AI replies today</div><div class="value">${stats.ai_replies_today}</div><div class="delta">${stats.manual_today} manual replies</div></div>
    <div class="kpi"><div class="label">Customers</div><div class="value">${stats.customers_total||0}</div><div class="delta">${stats.customers_new_week||0} new this week · ${stats.customers_vip||0} VIP</div></div>
    <div class="kpi"><div class="label">Customers</div><div class="value">${stats.customers_total||0}</div>
      <div class="delta">${stats.customers_new_week||0} new this week · ${stats.customers_vip||0} VIP · ${stats.customers_opted_in||0} opted in</div></div>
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
  </div>`);
}
function completeness(b){
  const checks=[b.menu,b.hours,b.manager_number,b.location,b.policies,b.phone_number_id,b.logo];
  return Math.round(checks.filter(x=>String(x||'').trim()).length/checks.length*100);
}
function renderBusinesses(){
  const type=$('typeFilter')?$('typeFilter').value:'';
  let list=businesses.filter(b=>(!type||b.type===type)&&(!searchQ||(b.name+' '+b.type+' '+b.location).toLowerCase().includes(searchQ)));
  if(!list.length){setHtml($('bizList'),'<div class="card empty"><div class="big">▤</div>No businesses match. Add your first restaurant, café or hotel.</div>');return;}
  setHtml($('bizList'),'<div class="card" style="overflow:auto"><table><tr><th>Business</th><th>Type</th><th>WhatsApp</th><th>Manager alerts</th><th>Profile</th><th>AI</th><th>Owner login</th><th></th></tr>'+
   list.map(b=>{const c=completeness(b);return `<tr>
    <td>${crmBizAvatar(b)}<b>${esc(b.name)}</b><div style="color:var(--muted);font-size:12.5px">${esc(b.location||'')} ${esc(b.hours?'· '+b.hours:'')}</div></td>
    <td><span class="badge blue">${esc(b.type)}</span></td>
    <td><code>${esc(b.phone_number_id||'—')}</code></td>
    <td>${b.manager_number?'+'+esc(b.manager_number):'<span class="badge amber">not set</span>'}</td>
    <td><div class="progress"><i style="width:${c}%"></i></div><small style="color:var(--muted)">${c}% complete</small></td>
    <td><label class="switch" title="AI on/off"><input type="checkbox" ${b.ai_enabled?'checked':''} onchange="toggleBiz(${b.id},this.checked)"><i></i></label></td>
    <td>${loginCell(b)}</td>
    <td><div class="row"><button class="btn ghost sm" onclick="openBizModal(${b.id})">Edit</button>
    <button class="btn ghost sm" onclick="duplicateBiz(${b.id})">Duplicate</button>
    <button class="btn danger sm" onclick="delBiz(${b.id})">Delete</button></div></td></tr>`;}).join('')+'</table></div>');
}

function loginCell(b){
  const l=b.login;
  if(!l)return `<span class="badge amber">no login yet</span>
    <div class="row" style="margin-top:6px"><button class="btn sm" onclick="genLogin(${b.id},false)">Generate login</button>
    <button class="btn ghost sm" onclick="customLogin(${b.id})">Custom…</button></div>`;
  return `<b>${esc(l.username)}</b> ${l.is_active?'<span class="badge">active</span>':'<span class="badge off">disabled</span>'}
    <div style="color:var(--muted);font-size:12.5px">Last login: ${l.last_login?`<span data-time="${l.last_login}">${fmtTime(l.last_login)}</span>`:'never'}</div>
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
  d.logo=$('f_logo')?$('f_logo').value:''; d.brand_color=$('f_brand_color')?$('f_brand_color').value:'#14d3a2';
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
  /* v26: render ALL chats; the one deterministic filter engine
     (__swFilters.match) owns visibility incl. search text */
  let list=convs;
  const _html=list.length?list.map(c=>`
    <div class="guest ${current&&current.bid===c.business_id&&current.guest===c.guest_number?'sel':''}" tabindex="0" data-bid="${c.business_id}" data-guest="${c.guest_number}"
      onclick="openThread(${c.business_id},'${c.guest_number}')" onkeydown="if(event.key==='Enter')openThread(${c.business_id},'${c.guest_number}')">
      <div class="avatar">${esc((c.business_name||'?')[0].toUpperCase())}${c.needs_attention?'<span class="unread"></span>':''}</div>
      <div class="meta"><div class="name">${c.vip?'⭐ ':''}${c.guest_name?esc(c.guest_name)+' · ':''}+${esc(c.guest_number)} ${riskBadge(c.latest_risk)} ${c.unread?`<span class="badge red">${c.unread} new</span>`:''} ${c.paused?'<span class="badge off">AI paused</span>':''}</div>
      <div class="last">${window.RT&&RT.typingFor===c.guest_number?'<span class="typingDots"><i></i><i></i><i></i></span>AI typing…':esc(c.business_name||'')+' · '+(c.last_role==='user'?'':c.last_role==='manual'?'You: ':'AI: ')+esc(String(c.last_text||'').replace(/^\[Template sent: (.+)\]$/,'Template: $1'))}</div></div>
      <span class="when" data-time="${c.last_at}">${fmtTime(c.last_at)}</span></div>`).join('')
    :(convs.length?'<div class="empty"><div class="big">💬</div>No chats available for these filters.<br><button class="btn ghost sm" style="margin-top:10px" onclick="var b=document.getElementById(\'v16Clear\');if(b)b.click();">Clear filters</button></div>'
      :'<div class="empty"><div class="big">💬</div>No guest chats yet — when a guest messages your WhatsApp number, the chat will appear here live.</div>');
  const _el=$('convList');if(!_el)return;
  const _sig=_html.replace(/data-time="[^"]*">[^<]*/g,'data-time="">');
  if(_el.dataset.sig===_sig)return; /* only relative-time text changed: clock updates it in place */
  const _st=_el.scrollTop,_pst=_el.parentElement?_el.parentElement.scrollTop:0;
  _el.dataset.sig=_sig;_el.innerHTML=_html;
  _el.scrollTop=_st;if(_el.parentElement)_el.parentElement.scrollTop=_pst;
}
async function openThread(bid,guest){
  const c=convs.find(x=>x.business_id===bid&&x.guest_number===guest)||{};
  const sameGuest=current&&current.bid===bid&&current.guest===guest;
  current={bid,guest,paused:!!c.paused};
  try{localStorage.setItem('sw_admin_guest',JSON.stringify({bid,guest}));}catch(_){}
  const seq=rtBeginThread(bid,guest);
  RT.manualNote=!!c.paused;
  $('threadEmpty').classList.add('hidden');$('threadWrap').classList.remove('hidden');
  $('threadTitle').textContent='Guest +'+guest;
  $('guestInfo').innerHTML=`${esc(c.business_name||'')} · ${c.msg_count||0} messages · latest ${riskBadge(c.latest_risk)} ${c.latest_issue?'· issue: '+esc(c.latest_issue):''}`;
  $('pauseBtn').textContent=current.paused?'▶ Resume AI':'⏸ Pause AI 24h';
  renderConversations();
  const _box=$('manualText');
  if(_box&&!_box.value)_box.value=localStorage.getItem('sw_admin_draft')||'';
  rtRenderThread(); /* show anything already known instantly, never blank-wipe */
  try{
    const d=await api(`/admin/api/thread?format=v2&limit=200&business_id=${bid}&guest=${encodeURIComponent(guest)}`);
    if(rtMergeRows(bid,guest,(d&&d.messages)||d||[],seq)&&d&&d.events)rtMergeEvents(bid,guest,d.events);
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
  if(retryText==null){if(_sendingManual&&box.value.trim()===text)return;box.value='';try{box.focus({preventScroll:true});}catch(_){box.focus();}
    try{localStorage.removeItem('sw_admin_draft');}catch(_){}}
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
  setHtml($('alertList'),list.length?list.map(a=>`
    <div class="alert-card ${a.severity} ${a.resolved?'resolved':''}">
      <div class="row" style="justify-content:space-between">
        <span>${riskBadge(a.risk)} <span class="badge ${a.severity==='critical'?'red':'amber'}">${a.severity.toUpperCase()}</span>
        <b>${esc(a.business_name||'')}</b> · guest +${esc(a.guest_number)}</span>
        <span style="color:var(--muted);font-size:12.5px"><span data-time="${a.created_at}">${fmtTime(a.created_at)}</span>${a.resolved?' · resolved':''}</span></div>
      <div style="margin-top:8px"><b>Issue:</b> ${esc(a.issue||'Not specified')}</div>
      ${a.guest_words?`<blockquote>“${esc(a.guest_words)}”</blockquote>`:''}
      ${a.manual_mode?'<div><span class="badge off">⏸ Manual mode — Radar caught this</span></div>':''}
      <div style="color:var(--muted)"><b>${a.role==='user'?'Guest message':'AI replied'}:</b> ${esc(a.text)}</div>
      <div class="row" style="margin-top:12px">
        <button class="btn ghost sm" onclick="show('conversations');openThread(${a.business_id},'${a.guest_number}')">Open conversation</button>
        <button class="btn ${a.resolved?'ghost':'sm'} sm" onclick="resolveAlert(${a.id},${a.resolved?1:0})">${a.resolved?'↩ Reopen':'✓ Mark resolved'}</button>
      </div></div>`).join('')
    :'<div class="card empty"><div class="big">◎</div>No Radar alerts match. Service is under control.</div>');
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
  setHtml($('view-settings'),`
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
  </div>`);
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
setInterval(()=>{ /* safety net only: signature-guarded soft refresh, never full reload */
  if($('shell').classList.contains('hidden'))return;
  if(window.rtAdapter&&window.rtAdapter.softRefresh)window.rtAdapter.softRefresh();
},30000);
if(PW){api('/admin/api/stats').then(enter).catch(()=>{});}

/* ===== ServeWisely v5 real-time engine (SSE + notifications) ===== */
const RT={es:null,connected:false,retry:1000,poll:null,sound:localStorage.getItem('sw_sound')!=='0',
  audio:null,baseTitle:document.title,seen:new Set(),typing:false,analyzing:false,manualNote:false,
  refreshSeq:0,lastSync:null,lastEvent:null,lastPoll:null,lastError:'',inited:false,typingFor:null,typingTimer:null,analyzingTimer:null,mode:'connecting',unreadFrom:null,renderSig:'',lastMergeChanged:false,lastListSig:'',lastListRender:0,lastBadgeN:null,diagAt:0,detailsOpen:localStorage.getItem('sw_details_open')!=='0',panelDrafts:{},panelKey:null,threadScrollTop:null,threadNearBottom:true,firstPaintScroll:false,pinBottomUntil:0,paintedKey:null,clockTimer:null,stateWatch:false,thread:{key:null,msgs:new Map(),seq:0}};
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
    gap:14px!important;align-items:stretch!important;height:calc(100dvh - 182px);min-height:540px}
  .chat-layout.no-details,.chatwrap.no-details{grid-template-columns:320px minmax(0,1fr)!important}
  .chat-layout,.chatwrap{transition:grid-template-columns .25s ease}
  #guestDetailsCard{transition:opacity .25s ease,transform .25s ease}
  .chat-layout>.card,.chatwrap>.card{height:100%;overflow:auto;margin:0!important}
  #threadCard{display:flex;flex-direction:column;overflow:hidden;padding:0!important}
  #threadCard>.row:first-child,#threadWrap>.row:first-child{padding:9px 16px;border-bottom:1px solid var(--line);
    background:rgba(17,26,46,.96);position:sticky;top:0;z-index:3}
  #threadWrap{display:flex;flex-direction:column;height:100%;min-height:0}
  .thread{flex:1;min-height:0!important;max-height:none!important;overflow:auto;padding:14px 18px!important;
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
  .quick{padding:6px 16px 0;margin:0!important;flex-wrap:nowrap!important;overflow-x:auto;scrollbar-width:none} .quick::-webkit-scrollbar{display:none} .quick button{white-space:nowrap;flex:0 0 auto}
  #threadCard textarea{margin:0 16px;width:calc(100% - 32px);max-height:96px}
  #threadCard .row:has(>textarea){padding:8px 16px 6px;background:rgba(17,26,46,.97);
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
    const _bh='<b>⚠ WhatsApp token expired / invalid</b> — AI replies are NOT reaching guests on WhatsApp.'+
      (h.error_message?'<div style="opacity:.9;margin-top:4px">'+esc(h.error_message)+
      (h.error_code?' (code '+esc(h.error_code)+')':'')+'</div>':'')+
      '<div style="margin-top:6px">'+esc(h.fix_steps||'Generate a fresh token in Meta, update WHATSAPP_TOKEN in Render Environment, then redeploy. Temporary Meta tokens expire after 24 hours.')+'</div>';
    if(b.dataset.sig!==_bh){b.dataset.sig=_bh;b.innerHTML=_bh;}
    b.classList.remove('hidden');
  }else{b.dataset.sig='';b.classList.add('hidden');}
  if(false){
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
  RT.lastSync=new Date();RT.lastPollOk=Date.now();RT.lastError='';const el=rtEl('rtSync');
  const txt='synced '+RT.lastSync.toLocaleTimeString([],{hour:'numeric',minute:'2-digit',second:'2-digit'});
  if(el&&el.textContent!==txt)el.textContent=txt; /* text-only update, no layout blink */
  const w=rtEl('rtWarn');if(w&&w.textContent)w.textContent='';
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
  try{
    /* Authoritative reconciliation: fetch the latest window + events and
       merge by id. If SSE missed anything, this catches it within 2.5s.
       Merge-only: never wipes, never blinks when unchanged. */
    const d=await api(a.apiBase+'/thread?format=v2&limit=200&guest='+
      encodeURIComponent(guest)+(a.isAdmin?'&business_id='+bid:''));
    RT.lastPoll=new Date();
    const rows=(d&&d.messages)||d||[];
    const ok=rtMergeRows(bid,guest,rows,null);
    if(d&&d.events)rtMergeEvents(bid,guest,d.events);
    if(d&&d.meta){RT.syncMeta=d.meta;
      const clientCount=[...RT.thread.msgs.keys()]
        .filter(x=>typeof x==='number'&&x>=(d.meta.oldest_id||0)).length;
      RT.syncInfo={server:d.meta.server_count,window:d.meta.window_count,
        client:clientCount,lastId:d.meta.last_message_id,
        lastGuestAt:d.meta.last_guest_at,at:new Date().toISOString()};
      if(clientCount<d.meta.window_count){
        /* mismatch: one full refetch merge (already have window; force render) */
        RT.renderSig='';rtRenderThread();
      }
    }
    if(ok)rtMarkSync();else rtSyncWarn('sync merge mismatch — reopen the chat');
  }catch(e){RT.lastPoll=new Date();rtSyncWarn('sync failed: '+(e.message||e));}
}
function rtMergeEvents(bid,guest,events){
  (events||[]).forEach(ev=>{
    if(ev.event_type==='replied')return; /* v21 pill spam: bubble tag covers it */
    const id='ev'+ev.id;
    if(RT.thread.key!==rtKey(bid,guest))return;
    const prev=RT.thread.msgs.get(id);
    const row={id,role:'event',text:ev.detail||ev.event_type,detail:ev.detail,
      event_type:ev.event_type,author_name:ev.actor_name,created_at:ev.created_at};
    if(!prev||prev.text!==row.text){RT.thread.msgs.set(id,{...(prev||{}),...row});
      RT.lastMergeChanged=true;rtRenderThread();}
  });
}

function rtSetStatus(on){
  RT.connected=on;RT.mode=on?'live':'polling';
  if(on)RT.sseDownAt=null;else if(!RT.sseDownAt)RT.sseDownAt=Date.now();
  if(window.__swPillEval){window.__swPillEval();return;}
  const el=rtEl('rtLive');if(!el)return;
  el.textContent=on?'● Live (SSE)':'● Live (polling)';el.className='badge '+(on?'':'amber');
  el.title=on?'Real-time stream connected; polling backup also on':'Live stream reconnecting in background; polling keeps messages live';
  const ls=rtEl('liveStatus');if(ls)ls.textContent=on?'Live · real-time connected':'Live · polling backup';
}
function rtConnect(){
  const tok=window.rtAdapter.token();if(!tok)return;
  if(RT.es)RT.es.close();
  const es=new EventSource('/api/events?token='+encodeURIComponent(tok));RT.es=es;
  es.addEventListener('connected',()=>{RT.retry=1000;rtSetStatus(true);rtMarkSync();rtPollThread(true);});
  ['guest_message','ai_typing','ai_reply','ai_error','radar_alert','manual_reply',
   'pause_changed','alert_resolved','business_updated','guest_updated','risk_update','radar_analyzing',
   'delivery_update','token_health','manager_alert_failed','assignment_changed','member_joined','chat_event'].forEach(t=>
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
    rtPollThread();window.rtAdapter.softRefresh();},2500); /* v20: list sync every 2.5s, signature-guarded */
}
function rtStopPoll(){/* polling is a permanent safety net in v7 */}
function rtStartClock(){
  if(RT.clockTimer)return;
  RT.clockTimer=setInterval(()=>{
    document.querySelectorAll('[data-time]').forEach(el=>{
      const t=fmtTime(el.dataset.time);
      if(el.textContent!==t)el.textContent=t; /* text only, no layout/scroll impact */
    });
  },30000);
}
function rtInit(){
  if(RT.inited){rtConnect();rtStartPoll();rtPollThread(true);return;}
  RT.inited=true;rtStartClock();rtApplyDetails();
  if(!RT.stateWatch){RT.stateWatch=true;
    const saveUi=e=>{const el=e.target;if(!el||!el.id)return;
      const by=window.rtAdapter.by||'portal';
      const map={manualText:'sw_admin_draft',replyText:'sw_portal_draft',
        globalSearch:'sw_admin_search',search:'sw_portal_search'};
      try{
        if(map[el.id])localStorage.setItem(map[el.id],el.value);
        else if(['riskFilter','alertFilter','typeFilter','bizFilter'].includes(el.id))
          localStorage.setItem('sw_'+by+'_'+el.id,el.value);
        else if(el.id.startsWith('gp_'))rtSavePanelDraft();
      }catch(_){}};
    document.addEventListener('input',saveUi);
    document.addEventListener('change',saveUi);
  }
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
  if(RT.thread.key!==k){RT.thread.key=k;RT.thread.msgs.clear();RT.typing=false;RT.analyzing=false;
    RT.renderSig='';RT.threadScrollTop=null;RT.threadNearBottom=true;RT.firstPaintScroll=true;}
  return ++RT.thread.seq;
}
function rtSortKey(m){
  /* v30 stable ordering: a live bubble's client stamp (_ts, set when
     it first appears) anchors its position forever — the later poll
     adding server created_at must not move it. Previously confirmed
     manual/AI/guest SSE bubbles had NO timestamp, sorted as ~id*1000,
     appeared ABOVE system pills, then jumped down on poll merge. */
  const t=m._ts||(m.created_at?new Date(m.created_at).getTime():0);
  if(typeof m.id==='number')return [t||Date.now(),m.id];
  if(typeof m.id==='string'&&m.id.startsWith('ev'))return [t,parseInt(m.id.slice(2))||0];
  return [t||Date.now(),1e15+(m._ts||0)];
}
function rtSortedMsgs(){
  return [...RT.thread.msgs.values()].sort((a,b)=>{
    const ka=rtSortKey(a),kb=rtSortKey(b);
    if(typeof a.id==='number'&&typeof b.id==='number')return a.id-b.id;
    return ka[0]-kb[0]||ka[1]-kb[1];});
}
function rtCleanMsg(msg){const o={};Object.keys(msg||{}).forEach(k=>{
  if(msg[k]!==undefined)o[k]=msg[k];});return o;}
const RT_MSG_FIELDS=['role','text','status','_status','risk','issue','error_code','error_message','created_at','manual_mode','wa_message_id','author_name','author_key','msg_type','detail','event_type'];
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
  const clean=rtCleanMsg(msg);
  /* v30: stamp live bubbles lacking a server timestamp so they sort
     at the bottom immediately and never jump when poll merges. */
  if(!clean.created_at&&!clean._ts&&!(prev&&(prev.created_at||prev._ts)))
    clean._ts=Date.now()+((RT._ord=((RT._ord||0)+1)%1000))/1000;
  RT.thread.msgs.set(id,{...(prev||{}),...clean,id});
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
    RT.thread.msgs.set(m.id,{...(prev||{}),...rtCleanMsg(m)});}});
  RT.lastMergeChanged=changed;
  if(changed)rtRenderThread(); /* poll with nothing new: no re-render, no blink */
  return true;
}
function rtTicks(st){
  if(st==='sending')return '◷ Sending…';
  if(st==='sent')return '✓ Sent';
  if(st==='delivered')return '✓✓ Delivered';
  if(st==='read')return '✓✓ Read';
  if(st==='failed')return '⚠ Failed';
  if(st==='internal')return '🔒 Internal';
  return '';
}
function rtBubbleMeta(m){
  if(m.role==='event')return m.text||'';
  const who=m.role==='user'?'Guest':m.role==='note'?('📝 '+(m.author_name||'Team')+' · internal note')
    :m.role==='manual'?('↩️ '+(m.author_name||'You')+' replied'):'🤖 ServeWisely AI';
  let meta=who+(m.risk!=null&&m.role==='user'?' · '+m.risk+'% risk':'')+
    (m.issue&&m.issue!=='No issue'&&m.role==='user'?' · '+m.issue:'');
  const st=m._status||m.status;
  if(m.role!=='user'&&m.role!=='note'){
    const t=rtTicks(st);if(t)meta+=' · '+t;
    if(st==='failed')meta+=(m.error_message?' — '+m.error_message:'')+
      (m.error_code?' (code '+m.error_code+')':'');
  }
  return meta;
}
function rtMsgSig(m){
  return [m.id,m.role,m.text,m._status||m.status||'',m.risk??'',m.issue||'',
    m.error_code||'',m.error_message||'',m.created_at||'',m.author_name||'',m.msg_type||''].join('|');
}
function rtThreadSig(msgs){
  return RT.thread.key+'#'+msgs.map(rtMsgSig).join('~')+
    '#t'+(RT.typing?1:0)+'a'+(RT.analyzing?1:0)+'m'+(RT.manualNote?1:0)+
    'u'+(RT.unreadFrom??'');
}
function rtBubbleInner(m){
  if(m.role==='event')return '<span class="sys-pill">'+esc(m.text||'')+'</span>';
  const st=m._status||m.status;
  const retry=st==='failed'
    ?' <button class="btn ghost sm" style="padding:2px 10px;margin-left:6px" onclick="rtRetrySend(\''+esc(String(m.id))+'\')">↻ Retry</button>':'';
  return esc(m.text)+'<small>'+esc(rtBubbleMeta(m))+' · '+(m.created_at?
    '<span data-time="'+esc(m.created_at)+'">'+esc(fmtTime(m.created_at))+'</span>':'just now')+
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
  const near=RT.threadNearBottom||rtNearBottom(th);
  const sameThread=th.dataset.rtKey===String(RT.thread.key)&&th.dataset.rtBuilt==='1';
  let appended=false,appendedOwn=false,changed=false;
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
      return pre+'<div class="bubble '+esc(m.role)+((m.risk||0)>=85?' risk-critical':(m.risk||0)>=60?' risk-high':'')+(((m._status||m.status)==='read')?' is-read':'')+'" data-mid="'+esc(String(m.id))+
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
        el.className='bubble '+m.role+((m.risk||0)>=85?' risk-critical':(m.risk||0)>=60?' risk-high':'')+(((m._status||m.status)==='read')?' is-read':'')+' rt-new';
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
        appended=true;if(m.role==='manual')appendedOwn=true;changed=true;
      }else if(el.dataset.sig!==msig){
        el.dataset.sig=msig;
        el.className='bubble '+m.role+((m.risk||0)>=85?' risk-critical':(m.risk||0)>=60?' risk-high':'')+(((m._status||m.status)==='read')?' is-read':'');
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
  /* Reorder guard: if DOM order != sorted order (e.g. a bubble was first
     painted from SSE before its timestamp arrived), move nodes to match.
     No-op when already correct, so idle screen never moves. */
  if(sameThread){
    const domIds=[...th.querySelectorAll('.bubble[data-mid]')].map(e=>e.dataset.mid);
    const wantIds=msgs.map(m=>String(m.id));
    if(domIds.join(',')!==wantIds.join(',')){
      const tailEl=th.querySelector('#rtManualNote,#rtAnalyzing,#rtTyping,#rtClear');
      msgs.forEach(m=>{const el=th.querySelector('.bubble[data-mid="'+CSS.escape(String(m.id))+'"]');
        if(el)th.insertBefore(el,tailEl);});
      changed=true;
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
    btn.onclick=()=>{th.scrollTop=th.scrollHeight;RT.threadScrollTop=th.scrollTop;RT.threadNearBottom=true;RT.unreadFrom=null;RT.renderSig='';
      btn.classList.add('hidden');};
    const card=rtEl('threadCard');if(card){card.style.position='relative';card.appendChild(btn);}}
  /* Auto-scroll ONLY: first opening a thread, own sent message, or a
     genuinely new message while already near the bottom. Never on
     poll/refresh/timer/focus/resize. Otherwise restore saved position. */
  const _pin=Date.now()<(RT.pinBottomUntil||0);
  if(!sameThread&&(RT.firstPaintScroll||RT.paintedKey!==String(RT.thread.key))){
    th.scrollTop=th.scrollHeight;RT.firstPaintScroll=false;
    RT.threadScrollTop=th.scrollTop;RT.threadNearBottom=true;
    btn.classList.add('hidden');
  }else if(_pin||(appended&&(appendedOwn||near))){
    th.scrollTop=th.scrollHeight;RT.threadScrollTop=th.scrollTop;
    RT.threadNearBottom=true;btn.classList.add('hidden');
    requestAnimationFrame(()=>{th.scrollTop=th.scrollHeight;
      RT.threadScrollTop=th.scrollTop;RT.threadNearBottom=true;});
  }else{
    if(appended&&!near)btn.classList.remove('hidden');
    if(RT.threadScrollTop!=null&&Math.abs(th.scrollTop-RT.threadScrollTop)>2)
      th.scrollTop=RT.threadScrollTop;
  }
  RT.paintedKey=String(RT.thread.key);
  if(!th.dataset.rtScrollWatch){th.dataset.rtScrollWatch='1';
    th.addEventListener('scroll',()=>{
      RT.threadScrollTop=th.scrollTop;
      RT.threadNearBottom=rtNearBottom(th);
    },{passive:true});}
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
  RT.pinBottomUntil=Date.now()+8000;RT.threadNearBottom=true;
  rtUpsertMsg(bid,guest,{id:tid,role:'manual',text,_status:'sending',_ts:Date.now()});
  const _th=rtEl('thread');if(_th)requestAnimationFrame(()=>{_th.scrollTop=_th.scrollHeight;});
  const tempTs=(RT.thread.msgs.get(tid)||{})._ts||Date.now();
  try{
    const res=await sendFn(text);
    if(res&&res.message_id!=null){
      /* v30: confirmed bubble inherits the optimistic stamp and
         replaces it in the same synchronous step — same position,
         no up-then-down jump. */
      rtUpsertMsg(bid,guest,{id:res.message_id,role:'manual',text,_ts:tempTs,
        status:res.status||'sent',_status:res.status||'sent',
        error_code:res.error_code,error_message:res.error});
      RT.thread.msgs.delete(tid);rtRenderThread();
      if(res.status==='failed'){toast('WhatsApp delivery failed: '+(res.error||'unknown error'),true);
        rtCheckToken();return false;}
    }else{RT.thread.msgs.delete(tid);rtRenderThread();}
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
  RT.lastEvent=new Date();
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
    /* Dedupe optimistic temp bubble with same text (own send echo).
       v30: confirmed echo inherits the temp stamp — same position. */
    let echoTs=0;
    for(const [id,m] of RT.thread.msgs)
      if(typeof id==='string'&&m.role==='manual'&&m.text===d.text&&m._status!=='failed'){
        echoTs=m._ts||echoTs;RT.thread.msgs.delete(id);}
    rtUpsertMsg(bid,guest,{id:d.message_id,role:'manual',text:d.text,
      _ts:echoTs||undefined,status:d.status||'sending',_status:d.status||'sending'});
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
      '<span class="when" data-time="'+esc(r.created_at||'')+'">'+fmtTime(r.created_at)+'</span></div>').join('');
    document.body.appendChild(box);
    box.querySelectorAll('.guest').forEach(el=>el.onclick=()=>{
      rtHideSearch();window.rtAdapter.openGuest(+el.dataset.bid,el.dataset.guest);});
  }catch(_){}
}
function rtSetClass(el,cls,on){
  if(!el)return;
  if(el.classList.contains(cls)!==!!on)el.classList.toggle(cls,!!on);
}
function rtApplyDetails(){
  const card=rtEl('guestDetailsCard');if(!card)return;
  const layout=card.closest('.chat-layout,.chatwrap');
  if(window.innerWidth<=1180){
    rtSetClass(card,'hidden',false);
    rtSetClass(card,'open',RT.detailsOpen);
    rtSetClass(layout,'no-details',true);
  }else{
    rtSetClass(card,'open',false);
    rtSetClass(card,'hidden',!RT.detailsOpen);
    rtSetClass(layout,'no-details',!RT.detailsOpen);
  }
}
function rtToggleDetails(){
  RT.detailsOpen=!RT.detailsOpen;
  try{localStorage.setItem('sw_details_open',RT.detailsOpen?'1':'0');}catch(_){}
  rtApplyDetails();
}
function rtSavePanelDraft(){
  const name=rtEl('gp_name');if(!name||!RT.panelKey)return;
  RT.panelDrafts[RT.panelKey]={name:name.value,
    tags:rtEl('gp_tags')?rtEl('gp_tags').value:'',
    notes:rtEl('gp_notes')?rtEl('gp_notes').value:'',
    vip:rtEl('gp_vip')?rtEl('gp_vip').checked:false};
  try{localStorage.setItem('sw_gp_draft',JSON.stringify(
    {key:RT.panelKey,draft:RT.panelDrafts[RT.panelKey]}));}catch(_){}
}
function rtRestorePanelDraft(){
  let d=RT.panelDrafts[RT.panelKey];
  if(!d){try{const saved=JSON.parse(localStorage.getItem('sw_gp_draft')||'null');
    if(saved&&saved.key===RT.panelKey)d=saved.draft;}catch(_){}}
  if(!d)return;
  if(rtEl('gp_name'))rtEl('gp_name').value=d.name;
  if(rtEl('gp_tags'))rtEl('gp_tags').value=d.tags;
  if(rtEl('gp_notes'))rtEl('gp_notes').value=d.notes;
  if(rtEl('gp_vip'))rtEl('gp_vip').checked=!!d.vip;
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
  rtApplyDetails(); /* saved open/closed state survives every refresh */
  panel=rtEl('rtGuestPanel');
  bid=rtNormBid(bid);const panelKey=rtKey(bid,guest);
  if(RT.panelKey===panelKey&&panel.querySelector('#gp_save')){rtApplyDetails();return;}
  /* v21: same-guest rebuild deferred while typing/open dropdown in panel */
  if(RT.panelKey===panelKey&&window.__swInteractBusy&&__swInteractBusy(panel))return;
  rtSavePanelDraft();
  RT.panelKey=panelKey;
  try{const g=await api(window.rtAdapter.apiBase+'/guest?guest='+encodeURIComponent(guest)+
      (window.rtAdapter.isAdmin?'&business_id='+bid:''));
    panel.innerHTML='<div class="row" style="justify-content:space-between"><b>Guest details</b>'+
     '<button class="btn ghost sm" onclick="rtToggleDetails()">✕</button></div>'+
     '<div style="font-size:17px;font-weight:800;margin-top:8px">'+esc(g.name||('Guest +'+guest))+' '+(g.vip?'⭐ VIP':'')+'</div>'+
     '<div style="color:var(--muted,#93a4c4)">+'+esc(guest)+'</div>'+
     '<div style="color:var(--muted,#93a4c4);font-size:13px;margin:6px 0">'+
     g.total_messages+' messages · first seen '+(g.first_seen?'<span data-time="'+esc(g.first_seen)+'">'+fmtTime(g.first_seen)+'</span>':'—')+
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
      delete RT.panelDrafts[panelKey];
      toast('Guest profile saved');window.rtAdapter.softRefresh();};
    rtRestorePanelDraft();rtApplyDetails();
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
   if(el){if(el.textContent!==String(n))el.textContent=n;el.classList.toggle('hidden',!n);}},
 softRefresh:async()=>{const seq=++RT.refreshSeq;try{const bp=bizParam();
   const fresh=await Promise.all([api('/admin/api/stats'+bp),
     api('/admin/api/businesses'),api('/admin/api/conversations'+bp),api('/admin/api/alerts'+bp)]);
   if(seq!==RT.refreshSeq)return; /* stale list response: ignore */
   RT.lastPoll=new Date();rtMarkSync(); /* list sync OK: pill truth even with no chat open */
   [stats,businesses,convs,alerts]=fresh;
   const ac=$('alertCount');if(ac){const t=String(stats.unresolved_alerts);
     if(ac.textContent!==t)ac.textContent=t;
     ac.classList.toggle('hidden',!stats.unresolved_alerts);}
   const _sig=JSON.stringify(fresh)+'|'+view+'|'+searchQ;
   if(_sig===RT.lastListSig)return; /* unchanged data: zero DOM writes, forever */
   RT.lastListSig=_sig;RT.lastListRender=Date.now();
   if(view==='overview')renderOverview();
   else if(view==='businesses'&&!$('modalRoot').innerHTML)renderBusinesses();
   else if(view==='conversations')renderConversations();
   else if(view==='alerts')renderAlerts();
  }catch(e){RT.lastError='list sync failed: '+(e&&e.message||e);}}};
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



/* ===== ServeWisely v11 Customers CRM + logo + new chat ===== */
const CRM_ADMIN = !!document.querySelector('nav button[data-view]');
const CRM_API = CRM_ADMIN ? '/admin/api' : '/portal/api';
let CRM = {list:[], stats:null, q:'', tag:'', filter:'', sort:'recent', bid:'',
  importRows:[], importErrors:[], detail:null, built:false};
try{ const _cf=JSON.parse(localStorage.getItem(CRM_ADMIN?'sw_admin_crm':'sw_portal_crm')||'{}');
  CRM.q=_cf.q||''; CRM.tag=_cf.tag||''; CRM.filter=_cf.filter||''; CRM.sort=_cf.sort||'recent'; }catch(_){}
function crmSaveState(){ try{localStorage.setItem(CRM_ADMIN?'sw_admin_crm':'sw_portal_crm',
  JSON.stringify({q:CRM.q,tag:CRM.tag,filter:CRM.filter,sort:CRM.sort}));}catch(_){} }
function crmBizId(){
  if(!CRM_ADMIN) return (typeof MY_BID!=='undefined'&&MY_BID)||(profile&&profile.id)||null;
  const sel=document.getElementById('crmBiz'); if(sel&&sel.value) return +sel.value;
  const f=document.getElementById('bizFilter'); if(f&&f.value) return +f.value;
  return (typeof businesses!=='undefined'&&businesses[0])?businesses[0].id:null;
}
function crmInitials(name,phone){ const n=(name||'').trim();
  if(n) return n.split(/\s+/).slice(0,2).map(w=>w[0].toUpperCase()).join('');
  return (phone||'??').slice(-2); }
function crmAvatar(c,size){ size=size||42;
  return `<div class="avatar" style="width:${size}px;height:${size}px;flex:0 0 ${size}px">${esc(crmInitials(c.name,c.phone))}</div>`; }
function crmBizAvatar(b,size){ size=size||38;
  if(b&&b.logo) return `<img src="${b.logo}" alt="" style="width:${size}px;height:${size}px;border-radius:10px;object-fit:cover;vertical-align:middle;margin-right:9px;border:1px solid var(--line)">`;
  const col=(b&&b.brand_color)||'#14d3a2';
  return `<span style="display:inline-flex;width:${size}px;height:${size}px;border-radius:10px;background:${esc(col)};color:#04241b;font-weight:850;align-items:center;justify-content:center;vertical-align:middle;margin-right:9px">${esc(crmInitials(b&&b.name,''))}</span>`; }
function crmOptBadge(c){ return c.opt_in==='yes'?'<span class="badge">opted in</span>':
  c.opt_in==='no'?'<span class="badge off">opted out</span>':'<span class="badge grey">opt-in unknown</span>'; }
function crmTagsHtml(c){ return (c.tags||'').split(',').map(t=>t.trim()).filter(Boolean)
  .map(t=>`<button class="chip" style="padding:2px 9px;font-size:12px" onclick="crmSetTag('${esc(t).replace(/'/g,"\\'")}')">${esc(t)}</button>`).join(' '); }
function crmSetTag(t){ CRM.tag=t; crmSaveState(); const el=document.getElementById('crmTag'); if(el)el.value=t; crmLoad(); }
function crmQuery(){ const p=new URLSearchParams();
  if(CRM_ADMIN&&crmBizId())p.set('business_id',crmBizId());
  if(CRM.q)p.set('q',CRM.q); if(CRM.tag)p.set('tag',CRM.tag);
  if(CRM.filter==='vip')p.set('vip','1'); if(CRM.filter==='opted')p.set('opt_in','yes');
  if(CRM.filter==='recent')p.set('recent','1'); if(CRM.filter==='high')p.set('high_risk','1');
  p.set('sort',CRM.sort); return p.toString(); }
async function crmLoad(){
  const listEl=document.getElementById('crmList'); if(!listEl)return;
  const _seq=window._navSeq||0;
  try{
    const d=await api(CRM_API+'/customers?'+crmQuery());
    /* Stale response after navigating away must not paint over new page */
    if((window._navSeq||0)!==_seq||!document.getElementById('crmList'))return;
    CRM.list=d.customers||[]; CRM.stats=d.stats||null;
    crmRenderStats(); crmRenderList();
  }catch(e){ if(listEl&&!CRM.list.length)
    listEl.innerHTML='<div class="card empty"><div class="big">👥</div>Could not load customers: '+esc(e.message)+'</div>'; }
}
function crmRenderStats(){ const el=document.getElementById('crmStats'); if(!el||!CRM.stats)return;
  const s=CRM.stats;
  const html=`<div class="kpis" style="margin-bottom:14px">
    <div class="kpi"><div class="label">Total customers</div><div class="value">${s.customers_total}</div><div class="delta">saved in your list</div></div>
    <div class="kpi"><div class="label">New this week</div><div class="value">${s.customers_new_week}</div><div class="delta">auto-added from WhatsApp</div></div>
    <div class="kpi"><div class="label">VIP customers</div><div class="value">${s.customers_vip}</div><div class="delta">your best guests ⭐</div></div>
    <div class="kpi"><div class="label">Opted in</div><div class="value">${s.customers_opted_in}</div><div class="delta">agreed to offers/messages</div></div></div>
    ${s.top_tags&&s.top_tags.length?`<div class="row" style="margin-bottom:12px"><span style="color:var(--muted);font-weight:700">Top tags:</span>${s.top_tags.map(t=>`<button class="chip" onclick="crmSetTag('${esc(t.tag).replace(/'/g,"\\'")}')">${esc(t.tag)} · ${t.count}</button>`).join('')}</div>`:''}`;
  if(typeof setHtml==='function')setHtml(el,html); else if(el.innerHTML!==html)el.innerHTML=html;
}
function crmRenderList(){ const el=document.getElementById('crmList'); if(!el)return;
  let html;
  if(!CRM.list.length){
    html=`<div class="card empty"><div class="big">👥</div><b>No customers yet</b>
      <p>When a guest messages your WhatsApp number, they are added here automatically.<br>
      You can also add customers manually or import a CSV list.</p>
      <div class="row" style="justify-content:center"><button class="btn" onclick="crmAddCustomer()">＋ Add customer</button>
      <button class="btn ghost" onclick="crmImportOpen()">⬆ Import CSV</button></div></div>`;
  } else {
    html=`<div class="card crm-table-card"><table class="crm-table"><thead><tr>
      <th>Customer</th><th>Contact</th><th>Tags</th><th>Chats</th><th>Risk</th><th>Last seen</th><th></th></tr></thead><tbody>`+
      CRM.list.map(c=>`<tr>
        <td data-label="Customer"><div class="row" style="flex-wrap:nowrap">${crmAvatar(c)}
          <div style="min-width:0"><b>${c.vip?'⭐ ':''}${esc(c.name||'Guest')}</b>
          <div style="color:var(--muted);font-size:12.5px">+${esc(c.phone)}${CRM_ADMIN&&c.business_name?' · '+esc(c.business_name):''}</div></div></div></td>
        <td data-label="Contact">${c.email?esc(c.email)+'<br>':''}${crmOptBadge(c)}
          <div style="color:var(--muted);font-size:12px">via ${esc(c.source||'whatsapp')}</div></td>
        <td data-label="Tags">${crmTagsHtml(c)||'<span style="color:var(--muted)">—</span>'}</td>
        <td data-label="Chats"><b>${c.msg_count}</b> messages</td>
        <td data-label="Risk">${typeof riskBadge==='function'?riskBadge(c.max_risk):''}</td>
        <td data-label="Last seen"><span data-time="${c.last_seen||''}">${fmtTime(c.last_seen)}</span></td>
        <td><div class="row"><button class="btn sm" onclick="crmOpenChat(${c.business_id},'${c.phone}')">💬 Chat</button>
          <button class="btn ghost sm" onclick="crmDetail(${c.business_id},${c.id})">View</button></div></td>
      </tr>`).join('')+'</tbody></table></div>';
  }
  if(typeof setHtml==='function')setHtml(el,html);
  else if(el.innerHTML!==html)el.innerHTML=html;
  const cnt=document.getElementById('crmCount');
  if(cnt)cnt.textContent=CRM.list.length+' customer'+(CRM.list.length===1?'':'s');
}
function renderCustomers(){
  const host=CRM_ADMIN?document.getElementById('view-customers'):document.getElementById('page');
  if(!host)return;
  if(!host.dataset.crmBuilt||!document.getElementById('crmList')||!host.contains(document.getElementById('crmList'))){
    host.dataset.crmBuilt='1';
    host.innerHTML=`
    <div id="crmStats"></div>
    <div class="card" style="padding:14px">
      <div class="row">
        ${CRM_ADMIN?`<select id="crmBiz" style="width:auto" aria-label="Business" onchange="crmLoad()"></select>`:''}
        <input id="crmSearch" type="search" style="flex:1;min-width:170px" placeholder="Search name, number, email, tag…" aria-label="Search customers" value="${esc(CRM.q)}">
        <input id="crmTag" style="width:150px" placeholder="Tag filter" aria-label="Filter by tag" value="${esc(CRM.tag)}">
        <select id="crmFilter" style="width:auto" aria-label="Filter customers">
          <option value="">All customers</option><option value="vip">⭐ VIP only</option>
          <option value="opted">Opted in</option><option value="recent">New this week</option>
          <option value="high">High risk (60+)</option></select>
        <select id="crmSort" style="width:auto" aria-label="Sort customers">
          <option value="recent">Recently seen</option><option value="name">Name A–Z</option>
          <option value="messages">Most messages</option><option value="risk">Highest risk</option></select>
      </div>
      <div class="row" style="margin-top:12px">
        <b id="crmCount"></b><span style="color:var(--muted);font-size:13px">New WhatsApp guests are added automatically.</span>
        <span style="margin-left:auto" class="row">
          <button class="btn" onclick="crmAddCustomer()">＋ Add customer</button>
          <button class="btn ghost" onclick="crmImportOpen()">⬆ Import CSV</button>
          <button class="btn ghost" onclick="crmExport('csv')">⬇ Export CSV</button>
          <button class="btn ghost" onclick="crmExport('json')">⬇ Export JSON</button>
          <button class="btn ghost" onclick="crmSampleCsv()">Sample CSV</button>
        </span>
      </div>
      <p style="color:var(--muted);font-size:13px;margin:12px 0 0">💡 <b>Segments:</b> filter by tag or opt-in, then Export — that exports only the filtered segment.
      For offers/broadcasts, message only opted-in customers using an approved WhatsApp template.</p>
    </div>
    <div id="crmList"><div class="card empty">Loading customers…</div></div>`;
    let deb;
    document.getElementById('crmSearch').addEventListener('input',e=>{
      clearTimeout(deb); deb=setTimeout(()=>{CRM.q=e.target.value.trim();crmSaveState();crmLoad();},300);});
    document.getElementById('crmTag').addEventListener('input',e=>{
      clearTimeout(deb); deb=setTimeout(()=>{CRM.tag=e.target.value.trim();crmSaveState();crmLoad();},300);});
    const f=document.getElementById('crmFilter'); f.value=CRM.filter;
    f.onchange=()=>{CRM.filter=f.value;crmSaveState();crmLoad();};
    const so=document.getElementById('crmSort'); so.value=CRM.sort;
    so.onchange=()=>{CRM.sort=so.value;crmSaveState();crmLoad();};
  }
  if(CRM_ADMIN){
    const sel=document.getElementById('crmBiz');
    if(sel&&typeof businesses!=='undefined'){
      const cur=sel.value||document.getElementById('bizFilter').value||'';
      const opts=businesses.map(b=>`<option value="${b.id}">${esc(b.name)}</option>`).join('');
      if(sel.innerHTML!==opts){sel.innerHTML=opts; sel.value=cur||(businesses[0]?businesses[0].id:'');}
    }
  }
  crmLoad();
}
function crmModal(html){ let root=document.getElementById('modalRoot');
  if(!root){root=document.createElement('div');root.id='modalRoot';document.body.appendChild(root);}
  root.innerHTML=`<div class="overlay" onclick="if(event.target===this)crmCloseModal()">
    <div class="modal" role="dialog" aria-modal="true">${html}</div></div>`;
  const first=root.querySelector('input,select,textarea,button'); if(first)first.focus();
}
function crmCloseModal(){ const r=document.getElementById('modalRoot'); if(r)r.innerHTML=''; }
document.addEventListener('keydown',e=>{ if(e.key==='Escape'){crmCloseModal();crmCloseDrawer();} });
function crmCustomerForm(c){
  c=c||{};
  return `<div class="grid2">
    <div><label>WhatsApp number *</label><input id="cu_phone" value="${esc(c.phone||'')}" placeholder="9715… or 05… (UAE)" ${c.id?'readonly':''}>
      <small style="color:var(--muted)">Include country code. UAE local 05… numbers are converted automatically.</small></div>
    <div><label>Name</label><input id="cu_name" value="${esc(c.name||'')}" placeholder="Customer name"></div>
    <div><label>Email</label><input id="cu_email" type="email" value="${esc(c.email||'')}" placeholder="name@email.com"></div>
    <div><label>Tags (comma separated)</label><input id="cu_tags" value="${esc(c.tags||'')}" placeholder="regular, vip-table, allergy: nuts"></div>
    <div><label>Opt-in for offers</label><select id="cu_opt">
      <option value="unknown" ${c.opt_in==='unknown'||!c.opt_in?'selected':''}>Unknown</option>
      <option value="yes" ${c.opt_in==='yes'?'selected':''}>Yes — agreed</option>
      <option value="no" ${c.opt_in==='no'?'selected':''}>No — do not market</option></select></div>
    <div><label>VIP guest</label><select id="cu_vip"><option value="0" ${c.vip?'':'selected'}>No</option>
      <option value="1" ${c.vip?'selected':''}>⭐ Yes</option></select></div>
  </div>
  <label style="margin-top:12px">Notes</label><textarea id="cu_notes" rows="3" placeholder="Preferences, allergies, occasions…">${esc(c.notes||'')}</textarea>`;
}
function crmFormData(){ return {business_id:crmBizId(),
  phone:document.getElementById('cu_phone').value.trim(),
  name:document.getElementById('cu_name').value.trim(),
  email:document.getElementById('cu_email').value.trim(),
  tags:document.getElementById('cu_tags').value.trim(),
  notes:document.getElementById('cu_notes').value.trim(),
  opt_in:document.getElementById('cu_opt').value,
  vip:document.getElementById('cu_vip').value==='1'}; }
function crmAddCustomer(){
  if(CRM_ADMIN&&!crmBizId()){toast('Add a business first',true);return;}
  crmModal(`<h2>＋ Add customer</h2><p style="color:var(--muted)">Save a guest to your customer list. You can start a WhatsApp chat with them right away.</p>
    ${crmCustomerForm()}
    <div class="row" style="justify-content:flex-end;margin-top:18px">
      <button class="btn ghost" onclick="crmCloseModal()">Cancel</button>
      <button class="btn ghost" onclick="crmSaveCustomer(true)">Save &amp; start chat</button>
      <button class="btn" onclick="crmSaveCustomer(false)">Save customer</button></div>`);
}
async function crmSaveCustomer(startChat){
  const d=crmFormData();
  try{
    const r=await api(CRM_API+'/customers/create',{method:'POST',body:JSON.stringify(d)});
    crmCloseModal(); toast('Customer saved 👥'); crmLoad();
    if(startChat)crmOpenChat(r.customer.business_id,r.customer.phone);
  }catch(e){
    if(e.message&&e.message.includes('already exists'))toast(e.message+' — open them from the list.',true);
    else toast(e.message,true);
  }
}
async function crmDetail(bid,id){
  try{
    const q=CRM_ADMIN?`?business_id=${bid}&id=${id}`:`?id=${id}`;
    const c=await api(CRM_API+'/customers/detail'+q);
    CRM.detail=c;
    let drawer=document.getElementById('crmDrawer');
    if(!drawer){drawer=document.createElement('div');drawer.id='crmDrawer';document.body.appendChild(drawer);}
    drawer.innerHTML=`<div class="crm-drawer-bg" onclick="crmCloseDrawer()"></div>
    <aside class="crm-drawer" role="dialog" aria-label="Customer details">
      <div class="row" style="justify-content:space-between">
        <div class="row" style="flex-wrap:nowrap">${crmAvatar(c,52)}
          <div><b style="font-size:19px">${c.vip?'⭐ ':''}${esc(c.name||'Guest')}</b>
          <div style="color:var(--muted)">+${esc(c.phone)}${CRM_ADMIN&&c.business_name?' · '+esc(c.business_name):''}</div></div></div>
        <button class="btn ghost sm" onclick="crmCloseDrawer()" aria-label="Close">✕</button></div>
      <div class="row" style="margin:14px 0">
        <button class="btn" onclick="crmCloseDrawer();crmOpenChat(${c.business_id},'${c.phone}')">💬 Open chat</button>
        <button class="btn ghost" onclick="crmNewChat('${c.phone}')">＋ New chat / template</button>
        <button class="btn ghost" onclick="navigator.clipboard&&navigator.clipboard.writeText('+${c.phone}');toast('Number copied')">Copy number</button>
        <a class="btn ghost" style="text-decoration:none" target="_blank" rel="noopener" href="https://wa.me/${c.phone}">Open in WhatsApp</a>
      </div>
      <div class="kpis" style="grid-template-columns:repeat(3,1fr)">
        <div class="kpi"><div class="label">Messages</div><div class="value" style="font-size:24px">${c.msg_count}</div></div>
        <div class="kpi"><div class="label">Avg risk</div><div class="value" style="font-size:24px">${c.avg_risk}%</div></div>
        <div class="kpi"><div class="label">Max risk</div><div class="value" style="font-size:24px">${c.max_risk??'—'}${c.max_risk!=null?'%':''}</div></div>
      </div>
      <p style="color:var(--muted);font-size:13.5px">First seen ${fmtTime(c.first_seen)} · Last seen ${fmtTime(c.last_seen)} ·
        Source ${esc(c.source||'whatsapp')} · ${c.within_24h?'🟢 Inside 24h reply window':'🟡 Outside 24h window — use a template to restart'}
        ${c.last_issue?'<br>Latest issue: <b style="color:var(--text)">'+esc(c.last_issue)+'</b>':''}</p>
      <h3 style="margin:18px 0 10px">Edit customer</h3>
      ${crmCustomerForm(c)}
      <div class="row" style="justify-content:space-between;margin-top:16px">
        <button class="btn danger" onclick="crmDeleteCustomer(${c.business_id},${c.id})">Delete customer</button>
        <button class="btn" onclick="crmUpdateCustomer()">Save changes</button></div>
      <p style="color:var(--muted);font-size:12.5px">Deleting removes the CRM record only — chat history stays in your inbox.</p>
      <h3 style="margin:20px 0 10px">Recent timeline</h3>
      ${(c.timeline||[]).length?c.timeline.map(m=>`<div style="padding:9px 0;border-bottom:1px solid var(--line)">
        <span class="badge ${m.role==='user'?'blue':m.role==='manual'?'amber':''}">${m.role==='user'?'Guest':m.role==='manual'?'You':'AI'}</span>
        ${m.risk!=null?riskBadge(m.risk):''} <span style="color:var(--muted);font-size:12px">${fmtTime(m.created_at)}</span>
        <div style="margin-top:4px">${esc(m.text)}</div></div>`).join('')
        :'<div class="empty">No messages yet. Start the first chat above.</div>'}
    </aside>`;
    requestAnimationFrame(()=>drawer.classList.add('open'));
  }catch(e){toast(e.message,true);}
}
function crmCloseDrawer(){ const d=document.getElementById('crmDrawer');
  if(d){d.classList.remove('open'); setTimeout(()=>{if(!d.classList.contains('open'))d.innerHTML='';},260);} }
async function crmUpdateCustomer(){
  const d=crmFormData(); if(CRM.detail)d.business_id=CRM.detail.business_id;
  try{await api(CRM_API+'/customers/update',{method:'POST',body:JSON.stringify(d)});
    toast('Customer updated'); crmLoad(); crmCloseDrawer();
    if(typeof loadAll==='function')loadAll();
  }catch(e){toast(e.message,true);}
}
async function crmDeleteCustomer(bid,id){
  if(!confirm('Delete this customer from your list? Chat history will stay in the inbox.'))return;
  try{await api(CRM_API+'/customers/delete',{method:'POST',
      body:JSON.stringify({business_id:bid,id})});
    toast('Customer deleted'); crmCloseDrawer(); crmLoad();
  }catch(e){toast(e.message,true);}
}
function crmParseCsv(text){
  const rows=[]; let row=[],cur='',inQ=false;
  for(let i=0;i<text.length;i++){ const ch=text[i],nx=text[i+1];
    if(inQ){ if(ch==='"'&&nx==='"'){cur+='"';i++;} else if(ch==='"')inQ=false; else cur+=ch; }
    else if(ch==='"')inQ=true;
    else if(ch===','){row.push(cur);cur='';}
    else if(ch==='\n'||ch==='\r'){ if(ch==='\r'&&nx==='\n')i++;
      row.push(cur);cur=''; if(row.some(x=>x.trim()))rows.push(row); row=[]; }
    else cur+=ch;
  }
  row.push(cur); if(row.some(x=>x.trim()))rows.push(row);
  if(rows.length<2)return{rows:[],errors:['CSV needs a header row plus at least one customer']};
  const head=rows[0].map(h=>h.trim().toLowerCase().replace(/\s+/g,'_'));
  const alias={mobile:'phone',whatsapp:'phone',number:'phone',phone_number:'phone',
    customer_name:'name',full_name:'name','opt-in':'opt_in',optin:'opt_in'};
  const keys=head.map(h=>alias[h]||h);
  if(!keys.includes('phone'))return{rows:[],errors:['No phone column found. Use headers: name, phone, email, tags, notes']};
  const out=[],errors=[],seen=new Set();
  rows.slice(1,5001).forEach((r,idx)=>{
    const o={}; keys.forEach((k,i)=>o[k]=(r[i]||'').trim());
    const digits=(o.phone||'').replace(/\D/g,'');
    if(!digits){errors.push('Row '+(idx+2)+': missing phone');return;}
    if(seen.has(digits))errors.push('Row '+(idx+2)+': duplicate phone in file (will update, not duplicate)');
    seen.add(digits); out.push(o);
  });
  return{rows:out,errors};
}
function crmImportOpen(){
  if(CRM_ADMIN&&!crmBizId()){toast('Add a business first',true);return;}
  CRM.importRows=[];CRM.importErrors=[];
  crmModal(`<h2>⬆ Import customers</h2>
    <p style="color:var(--muted)">Upload a CSV with columns <code>name, phone, email, tags, notes, vip, opt_in</code>.
    Phone must include country code (UAE 05… also works). Existing numbers are updated, never duplicated. Max 5,000 rows.</p>
    <div class="row"><button class="btn ghost" onclick="crmSampleCsv()">⬇ Download sample CSV</button></div>
    <label style="margin-top:16px">Choose CSV file</label>
    <input id="crmCsvFile" type="file" accept=".csv,text/csv">
    <div id="crmImportPreview" style="margin-top:14px"></div>
    <div class="row" style="justify-content:flex-end;margin-top:18px">
      <button class="btn ghost" onclick="crmCloseModal()">Cancel</button>
      <button class="btn" id="crmImportBtn" disabled onclick="crmImportConfirm()">Import customers</button></div>`);
  document.getElementById('crmCsvFile').addEventListener('change',async e=>{
    const f=e.target.files[0]; if(!f)return;
    if(f.size>5*1024*1024){toast('CSV file is too large (max 5MB)',true);return;}
    const parsed=crmParseCsv(await f.text());
    CRM.importRows=parsed.rows; CRM.importErrors=parsed.errors;
    const prev=document.getElementById('crmImportPreview');
    prev.innerHTML=(parsed.errors.length?`<div class="warn" style="background:#3d2c0d;color:#fde68a;padding:11px 14px;border-radius:10px">
      ${parsed.errors.slice(0,8).map(esc).join('<br>')}${parsed.errors.length>8?'<br>…and more':''}</div>`:'')+
      (parsed.rows.length?`<p><b>${parsed.rows.length} customers ready to import.</b> Preview:</p>
      <div style="overflow:auto;max-height:240px"><table><tr><th>Name</th><th>Phone</th><th>Email</th><th>Tags</th></tr>
      ${parsed.rows.slice(0,20).map(r=>`<tr><td>${esc(r.name||'')}</td><td>+${esc((r.phone||'').replace(/\D/g,''))}</td>
        <td>${esc(r.email||'')}</td><td>${esc(r.tags||'')}</td></tr>`).join('')}</table></div>`:'');
    document.getElementById('crmImportBtn').disabled=!parsed.rows.length;
  });
}
async function crmImportConfirm(){
  const btn=document.getElementById('crmImportBtn'); btn.disabled=true; btn.textContent='Importing…';
  try{
    const r=await api(CRM_API+'/customers/import',{method:'POST',
      body:JSON.stringify({business_id:crmBizId(),rows:CRM.importRows})});
    crmCloseModal();
    toast(`Import done: ${r.created} new, ${r.updated} updated, ${r.skipped} skipped`);
    crmLoad();
  }catch(e){toast(e.message,true);btn.disabled=false;btn.textContent='Import customers';}
}
function crmDownload(name,content,type){
  const a=document.createElement('a');
  a.href=URL.createObjectURL(new Blob([content],{type})); a.download=name; a.click();
  setTimeout(()=>URL.revokeObjectURL(a.href),2000);
}
function crmSampleCsv(){
  crmDownload('servewisely-customers-sample.csv',
    'name,phone,email,tags,notes,vip,opt_in\nAhmed Khan,971501234567,ahmed@email.com,"regular, family table",Likes window seat,yes,yes\nSara Ali,971559876543,,"new guest",First visit,no,unknown\n',
    'text/csv');
}
async function crmExport(fmt){
  try{
    const headers=CRM_ADMIN?{'X-Admin-Password':(typeof PW!=='undefined'?PW:''),
      'Authorization':'Bearer '+(typeof ADMIN_TOKEN!=='undefined'?ADMIN_TOKEN:'')}
      :{'Authorization':'Bearer '+(typeof TOKEN!=='undefined'?TOKEN:'')};
    const r=await fetch(CRM_API+'/customers/export?format='+fmt+'&'+crmQuery(),{headers});
    if(!r.ok)throw new Error('Export failed (HTTP '+r.status+')');
    const blob=await r.blob();
    const a=document.createElement('a'); a.href=URL.createObjectURL(blob);
    a.download='servewisely-customers.'+fmt; a.click();
    setTimeout(()=>URL.revokeObjectURL(a.href),2000);
    toast('Customers exported ('+fmt.toUpperCase()+') — current filter/segment only');
  }catch(e){toast(e.message,true);}
}
function crmEnsureConv(bid,phone,name){
  if(typeof convs==='undefined')return;
  if(!convs.some(c=>c.business_id===bid&&c.guest_number===phone)){
    const biz=CRM_ADMIN&&typeof businesses!=='undefined'?businesses.find(b=>b.id===bid):null;
    convs.unshift({business_id:bid,business_name:biz?biz.name:(profile?profile.name:''),
      guest_number:phone,guest_name:name||'',last_text:'New customer — start the conversation',
      last_role:'',last_at:new Date().toISOString(),msg_count:0,latest_risk:null,
      max_risk:null,latest_issue:null,needs_attention:false,paused:false,unread:0,vip:false});
  }
}
function crmOpenChat(bid,phone){
  crmEnsureConv(bid,phone);
  if(CRM_ADMIN){ show('conversations'); openThread(bid,phone); }
  else { if(typeof page!=='undefined'&&page!=='inbox')show('inbox'); openGuest(phone); }
}
async function crmNewChat(prefillPhone){
  if(CRM_ADMIN&&!crmBizId()){toast('Add a business first',true);return;}
  let custs=CRM.list;
  if(!custs.length){ try{const d=await api(CRM_API+'/customers?'+crmQuery());custs=d.customers||[];}catch(_){} }
  crmModal(`<h2>＋ Start new chat</h2>
    <p style="color:var(--muted)">Pick an existing customer or enter a new WhatsApp number. New numbers are saved to your customer list automatically.</p>
    ${CRM_ADMIN?`<label>Business</label><select id="nc_biz">${(typeof businesses!=='undefined'?businesses:[]).map(b=>
      `<option value="${b.id}" ${b.id===crmBizId()?'selected':''}>${esc(b.name)}</option>`).join('')}</select>`:''}
    <label style="margin-top:12px">Existing customer</label>
    <input id="nc_search" list="nc_list" placeholder="Search name or number…" autocomplete="off">
    <datalist id="nc_list">${custs.map(c=>`<option value="${esc(c.phone)}">${esc(c.name||'Guest')} · +${esc(c.phone)}</option>`).join('')}</datalist>
    <div class="grid2" style="margin-top:12px">
      <div><label>WhatsApp number *</label><input id="nc_phone" value="${esc(prefillPhone||'')}" placeholder="9715… or 05… (UAE)"></div>
      <div><label>Name (optional)</label><input id="nc_name" placeholder="Customer name"></div>
    </div>
    <div id="nc_window" style="margin-top:14px"></div>
    <div class="row" style="justify-content:flex-end;margin-top:18px">
      <button class="btn ghost" onclick="crmCloseModal()">Cancel</button>
      <button class="btn" onclick="crmStartChat()">Start chat</button></div>`);
  const search=document.getElementById('nc_search');
  search.addEventListener('input',()=>{
    const v=search.value.trim();
    const c=custs.find(x=>x.phone===v||(x.name||'').toLowerCase()===v.toLowerCase());
    if(c){document.getElementById('nc_phone').value=c.phone;
      document.getElementById('nc_name').value=c.name||'';}
  });
  if(prefillPhone)document.getElementById('nc_phone').focus();
}
async function crmStartChat(){
  const bid=CRM_ADMIN?+(document.getElementById('nc_biz')||{}).value||crmBizId():crmBizId();
  const phone=document.getElementById('nc_phone').value.trim();
  const name=document.getElementById('nc_name').value.trim();
  if(!phone){toast('Enter the WhatsApp number',true);return;}
  try{
    const r=await api(CRM_API+'/start-chat',{method:'POST',
      body:JSON.stringify({business_id:bid,phone,name})});
    if(r.within_24h){
      crmCloseModal(); toast(r.created?'Customer saved — chat opened':'Chat opened');
      crmOpenChat(bid,r.guest);
    }else{
      document.getElementById('nc_window').innerHTML=`
      <div style="background:#3d2c0d;color:#fde68a;padding:13px 15px;border-radius:11px;line-height:1.55">
        <b>🟡 Outside the 24-hour window.</b> This guest has not messaged you in the last 24 hours
        ${r.has_history?'':' (or ever)'}, so WhatsApp may reject a normal free-text message.
        Send an approved <b>template message</b> first — when they reply, normal chat opens for 24 hours.</div>
      <div class="grid2" style="margin-top:12px">
        <div><label>Template name</label><input id="nc_template" value="hello_world"></div>
        <div><label>Language code</label><input id="nc_lang" value="en_US"></div>
      </div>
      <div class="row" style="margin-top:14px;justify-content:flex-end">
        <button class="btn ghost" onclick="crmCloseModal();crmOpenChat(${bid},'${r.guest}')">Open chat anyway</button>
        <button class="btn" onclick="crmSendTemplate(${bid},'${r.guest}')">Send template message</button></div>`;
      toast('Customer saved — template recommended');
    }
    crmLoad();
  }catch(e){toast(e.message,true);}
}
async function crmSendTemplate(bid,phone){
  const template=document.getElementById('nc_template').value.trim()||'hello_world';
  const language=document.getElementById('nc_lang').value.trim()||'en_US';
  try{
    const r=await api(CRM_API+'/template-send',{method:'POST',
      body:JSON.stringify({business_id:bid,phone,template,language})});
    crmCloseModal(); crmOpenChat(bid,phone);
    toast(r.ok?'Template sent on WhatsApp ✓':'Template failed: '+(r.error||'unknown'),!r.ok);
  }catch(e){toast(e.message,true);}
}
/* ---- logo + brand color ---- */
function crmLogoField(currentLogo,currentColor){
  return `<div class="row" style="align-items:flex-start">
    <div id="logoPreview">${currentLogo?`<img src="${currentLogo}" alt="Business logo" style="width:76px;height:76px;border-radius:16px;object-fit:cover;border:1px solid var(--line)">`
      :'<div style="width:76px;height:76px;border-radius:16px;background:var(--panel2);border:1px dashed var(--line);display:flex;align-items:center;justify-content:center;font-size:28px">🏪</div>'}</div>
    <div style="flex:1;min-width:220px">
      <label>Business logo</label>
      <input id="logoFile" type="file" accept="image/png,image/jpeg,image/webp,image/gif">
      <small style="color:var(--muted)">PNG/JPG/WEBP/GIF. We resize it automatically to 256px. Shown in your portal and business list.</small>
      <div class="row" style="margin-top:8px"><button type="button" class="btn ghost sm" onclick="crmRemoveLogo()">Remove logo</button></div>
      <input type="hidden" id="f_logo" value="">
      <label style="margin-top:12px">Brand color</label>
      <div class="row"><input id="f_brand_color" type="color" value="${esc(currentColor||'#14d3a2')}" style="width:64px;height:42px;padding:4px">
      <span style="color:var(--muted);font-size:13px">Accent color for your portal</span></div>
    </div></div>`;
}
function crmWireLogo(existing){
  const hidden=document.getElementById('f_logo'); if(hidden)hidden.value=existing||'';
  const file=document.getElementById('logoFile'); if(!file)return;
  file.addEventListener('change',()=>{
    const f=file.files[0]; if(!f)return;
    if(!/^image\/(png|jpeg|webp|gif)$/.test(f.type)){toast('Please choose a PNG, JPG, WEBP or GIF image',true);return;}
    if(f.size>8*1024*1024){toast('Image is too large (max 8MB before resize)',true);return;}
    const img=new Image();
    img.onload=()=>{
      const scale=Math.min(1,256/Math.max(img.width,img.height));
      const canvas=document.createElement('canvas');
      canvas.width=Math.max(1,Math.round(img.width*scale));
      canvas.height=Math.max(1,Math.round(img.height*scale));
      canvas.getContext('2d').drawImage(img,0,0,canvas.width,canvas.height);
      let url=canvas.toDataURL('image/png');
      if(url.length>270000)url=canvas.toDataURL('image/jpeg',0.85);
      if(url.length>270000){toast('Logo is still too large — try a simpler/smaller image',true);return;}
      document.getElementById('f_logo').value=url;
      document.getElementById('logoPreview').innerHTML=
        `<img src="${url}" alt="Business logo" style="width:76px;height:76px;border-radius:16px;object-fit:cover;border:1px solid var(--line)">`;
      toast('Logo ready — remember to save');
      URL.revokeObjectURL(img.src);
    };
    img.onerror=()=>toast('Could not read that image',true);
    img.src=URL.createObjectURL(f);
  });
}
function crmRemoveLogo(){
  const h=document.getElementById('f_logo'); if(h)h.value='';
  const p=document.getElementById('logoPreview');
  if(p)p.innerHTML='<div style="width:76px;height:76px;border-radius:16px;background:var(--panel2);border:1px dashed var(--line);display:flex;align-items:center;justify-content:center;font-size:28px">🏪</div>';
  toast('Logo will be removed when you save');
}
function crmApplyBrand(){
  if(CRM_ADMIN)return;
  const b=(typeof profile!=='undefined'&&profile)||null; if(!b)return;
  if(b.brand_color)document.documentElement.style.setProperty('--teal',b.brand_color);
  const head=document.querySelector('.bizhead');
  if(head){
    /* v34: initials/logo always derive from CURRENT business name —
       rename (GrandPa Chef Restaurant -> GC) and logo add/remove
       repaint live instead of keeping the seed initials (DR) forever. */
    let wrap=head.querySelector('.crm-biz-logo');
    if(!wrap){wrap=document.createElement('div');wrap.className='crm-biz-logo';
      wrap.style.cssText='margin-bottom:9px';head.insertBefore(wrap,head.firstChild);}
    const _sig=(b.logo||'')+'|'+(b.name||'')+'|'+(b.brand_color||'');
    if(wrap.dataset.brandSig!==_sig){wrap.dataset.brandSig=_sig;
      wrap.innerHTML=b.logo?`<img src="${b.logo}" alt="" style="width:54px;height:54px;border-radius:14px;object-fit:cover;border:1px solid var(--line)">`
        :crmBizAvatar(b,54);}
  }
}
/* ---- inject CSS ---- */
(function(){
  if(document.getElementById('crmCss'))return;
  const st=document.createElement('style'); st.id='crmCss'; st.textContent=`
  .crm-table-card{overflow:auto;padding:6px 14px}
  .crm-table{width:100%;border-collapse:collapse;min-width:760px}
  .crm-table td,.crm-table th{padding:11px 8px;border-bottom:1px solid var(--line);text-align:left;vertical-align:middle}
  .crm-table th{color:var(--muted);font-size:12px;text-transform:uppercase;letter-spacing:.05em}
  .crm-table tr:last-child td{border-bottom:0}
  .overlay{position:fixed;inset:0;background:rgba(4,8,18,.72);display:flex;align-items:flex-start;justify-content:center;padding:28px 14px;z-index:90;overflow:auto}
  .modal{background:var(--panel);border:1px solid var(--line);border-radius:18px;max-width:760px;width:100%;padding:24px;box-shadow:0 30px 80px rgba(0,0,0,.5)}
  .modal h2{margin:0 0 6px}
  #crmDrawer{position:fixed;inset:0;z-index:95;pointer-events:none}
  #crmDrawer .crm-drawer-bg{position:absolute;inset:0;background:rgba(4,8,18,.6);opacity:0;transition:opacity .25s}
  #crmDrawer .crm-drawer{position:absolute;top:0;right:0;bottom:0;width:min(560px,100vw);overflow:auto;
    background:var(--panel);border-left:1px solid var(--line);padding:22px;transform:translateX(105%);
    transition:transform .25s ease;box-shadow:-24px 0 60px rgba(0,0,0,.55)}
  #crmDrawer.open{pointer-events:auto}
  #crmDrawer.open .crm-drawer-bg{opacity:1}
  #crmDrawer.open .crm-drawer{transform:none}
  @media(max-width:820px){
    .crm-table{min-width:0} .crm-table thead{display:none}
    .crm-table,.crm-table tbody,.crm-table tr,.crm-table td{display:block;width:100%}
    .crm-table tr{border:1px solid var(--line);border-radius:13px;padding:10px 12px;margin:12px 0;background:var(--panel2)}
    .crm-table td{border:0;padding:6px 2px}
    .crm-table td:before{content:attr(data-label);display:block;color:var(--muted);
      font-size:11px;font-weight:750;text-transform:uppercase;letter-spacing:.05em;margin-bottom:3px}
    .crm-table td:first-child:before{display:none}
    #crmDrawer .crm-drawer{width:100vw;padding:18px 15px 90px}
    nav button{font-size:11px!important}
  }`;
  document.head.appendChild(st);
})();

/* ---- overview customer card ---- */
(function(){
  if(typeof renderOverview!=='function')return;
  const _ro=renderOverview;
  renderOverview=function(){ _ro();
    if(typeof stats==='undefined'||!stats||!stats.recent_customers)return;
    const host=CRM_ADMIN?document.getElementById('view-overview'):document.getElementById('page');
    if(!host)return;
    let card=document.getElementById('crmOverviewCard');
    if(!card){card=document.createElement('div');card.id='crmOverviewCard';card.className='card';host.appendChild(card);}
    const html='<h3>👥 Customers</h3><div class="row" style="margin-bottom:10px">'+
      '<span class="badge">'+(stats.customers_total||0)+' total</span>'+
      '<span class="badge blue">'+(stats.customers_new_week||0)+' new this week</span>'+
      '<span class="badge amber">⭐ '+(stats.customers_vip||0)+' VIP</span>'+
      '<span class="badge grey">'+(stats.customers_opted_in||0)+' opted in</span>'+
      ((stats.top_tags||[]).map(t=>'<button class="chip" onclick="crmSetTag(\''+esc(t.tag).replace(/'/g,"\\'")+'\');'+(CRM_ADMIN?"show('customers')":"show('customers')")+'">'+esc(t.tag)+' · '+t.count+'</button>').join(''))+
      '<button class="btn ghost sm" style="margin-left:auto" onclick="show(\'customers\')">Open customers</button></div>'+
      (stats.recent_customers.length?stats.recent_customers.map(c=>
        '<div class="guest" onclick="crmOpenChat('+c.business_id+',\''+c.phone+'\')">'+crmAvatar(c)+
        '<div class="meta"><div class="name">'+(c.vip?'⭐ ':'')+esc(c.name||'Guest')+' · +'+esc(c.phone)+'</div>'+
        '<div class="last">'+c.msg_count+' messages · last seen '+fmtTime(c.last_seen)+'</div></div></div>').join('')
        :'<div class="empty">No customers yet — new WhatsApp guests appear here automatically.</div>');
    if(card.dataset.sig!==html){card.dataset.sig=html;card.innerHTML=html;}
  };
})();

/* ---- hook profile/business forms + brand ---- */
(function(){
  if(!CRM_ADMIN&&typeof renderProfile==='function'){
    const _rp=renderProfile;
    renderProfile=function(){ _rp();
      const host=document.getElementById('page'); if(!host||document.getElementById('logoCard'))return;
      const b=(typeof profile!=='undefined'&&profile)||{};
      const card=document.createElement('div'); card.className='card'; card.id='logoCard';
      card.innerHTML=`<h3>Business logo &amp; brand</h3>
        <p style="color:var(--muted);margin-top:0">Your logo appears in this portal. Profile completeness includes your logo.</p>
        ${crmLogoField(b.logo,b.brand_color)}
        <div class="row" style="justify-content:flex-end;margin-top:16px">
          <button class="btn" onclick="crmSaveLogo()">Save logo &amp; color</button></div>`;
      host.insertBefore(card,host.children[1]||null);
      crmWireLogo(b.logo||'');
    };
    window.crmSaveLogo=async function(){
      try{
        await api('/portal/api/profile/update',{method:'POST',body:JSON.stringify({
          logo:document.getElementById('f_logo').value,
          brand_color:document.getElementById('f_brand_color').value})});
        toast('Logo & brand saved 🎨');
        const host=document.getElementById('page'); if(host)delete host.dataset.crmBuilt;
        if(typeof loadAll==='function')await loadAll();
        const old=document.querySelector('.crm-biz-logo'); if(old)old.remove();
        crmApplyBrand();
      }catch(e){toast(e.message,true);}
    };
    if(typeof loadAll==='function'){const _la=loadAll;
      loadAll=async function(){await _la();crmApplyBrand();};}
  }
  if(CRM_ADMIN&&typeof openBizModal==='function'){
    const _ob=openBizModal;
    openBizModal=function(id){ _ob(id);
      const b=id&&typeof businesses!=='undefined'?businesses.find(x=>x.id===id):{};
      const modal=document.querySelector('#modalRoot .modal'); if(!modal)return;
      const sec=document.createElement('div'); sec.className='section';
      sec.innerHTML='<h4>Logo &amp; brand</h4>'+crmLogoField(b&&b.logo,b&&b.brand_color);
      const actions=modal.querySelector('.row:last-child');
      modal.insertBefore(sec,actions);
      crmWireLogo((b&&b.logo)||'');
    };
  }
})();

</script></body></html>
"""


PORTAL_HTML = r"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="theme-color" content="#0b1220">
<meta name="mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
<link rel="manifest" href="/manifest.webmanifest">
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

/* v36 no-flash boot */
body.sw-booting #loginWrap,body.sw-booting #login,body.sw-booting #shell{display:none!important}
#swSplash{position:fixed;inset:0;z-index:200;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:14px;background:radial-gradient(1000px 500px at 80% -10%,#123a34 0,transparent 60%),#0b1220;color:#e8eefc;font-family:Inter,-apple-system,"Segoe UI",Roboto,Arial,sans-serif}
#swSplash .sw-splash-logo{font-size:34px;font-weight:850;letter-spacing:-.02em}
#swSplash .sw-splash-logo span{color:#14d3a2}
#swSplash .sw-splash-sub{color:#93a4c4;font-size:12px;font-weight:700;letter-spacing:.09em;text-transform:uppercase}
#swSplash .sw-spin{width:34px;height:34px;border-radius:50%;border:3px solid #223254;border-top-color:#14d3a2;animation:swspin .8s linear infinite}
@keyframes swspin{to{transform:rotate(360deg)}}
.kpi{min-height:104px}.card{min-height:56px}
.sw-skel{border-radius:12px;background:linear-gradient(90deg,#16223c,#1e2c47,#16223c);background-size:200% 100%;animation:sh 1.2s infinite;min-height:88px;margin:0 0 14px}
</style></head><body class="sw-booting">

<div id="swSplash" role="status" aria-label="Loading ServeWisely"><div class="sw-splash-logo">Serve<span>Wisely</span></div><div class="sw-spin"></div><div class="sw-splash-sub">Owner Portal · Loading…</div></div>
<div id="login" class="hidden">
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
      <button data-page="customers" onclick="show('customers')">👥 Customers</button>
      <button data-page="alerts" onclick="show('alerts')">⚠ Radar Alerts <span class="count hidden" id="navAlerts"></span></button>
      <button data-page="profile" onclick="show('profile')">▤ My Business</button>
      <button data-page="password" onclick="show('password')">🔑 Password</button>
    </nav>
    <div class="side-foot" id="swSideFoot">
      <div class="sw-foot-status"><span class="dot"></span><span>AI assistant online</span></div>
      <div class="sw-foot-role" id="whoami">Owner account · ServeWisely</div>
      <button class="btn ghost sm sw-foot-logout" onclick="logout()">Log out</button></div>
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
 customers:['Customers','Your guest list — auto-added from WhatsApp. Import, export and segments.'],
 alerts:['Radar Alerts','Unhappy guests caught before the bad review.'],
 profile:['My Business Profile','This is what your AI knows. Keep it updated.'],
 password:['Change Password','Keep your portal secure.'],team:['Team','Members, permissions & chat assignment']};

function setHtml(el,html){
  if(!el)return false;
  const sig=html.replace(/data-time="[^"]*">[^<]*/g,'data-time="">');
  if(el.dataset.htmlSig===sig)return false; /* unchanged: zero DOM writes */
  const st=el.scrollTop,sl=el.scrollLeft;
  el.dataset.htmlSig=sig;el.innerHTML=html;
  el.scrollTop=st;el.scrollLeft=sl;
  return true;
}
function toast(msg,err){const t=$('toast');t.textContent=msg;t.className=err?'err':'';
  clearTimeout(t._h);t._h=setTimeout(()=>t.classList.add('hidden'),3400);}
let _sessionExpiredShown=false;
function sessionExpired(){
  if(_sessionExpiredShown)return;_sessionExpiredShown=true;
  if(window.RT&&RT.es)RT.es.close();
  if(window.RT&&RT.poll)clearInterval(RT.poll);
  try{sessionStorage.removeItem('sw_portal_alive');}catch(_){}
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
    window.__swManualLogin=true;
    await enter();
  }catch(e){$('li_err').textContent=e.message;}
}
async function enter(){
  const me=await api('/portal/api/me');
  profile=me.business;MY_BID=profile?profile.id:null;
  $('bizName').textContent=profile.name;
  $('bizMeta').textContent=(profile.type||'')+(profile.location?' · '+profile.location:'');
  $('whoami').textContent=(me.actor&&me.actor.name&&me.actor.name!==me.username)
    ? me.actor.name+' · '+(me.actor.role==='owner'?'Owner':me.actor.role)
    : ((me.actor&&me.actor.role==='owner')?'Owner account · ServeWisely':'Team account · ServeWisely');
  $('login').classList.add('hidden');$('shell').classList.remove('hidden');
  /* v35 landing: explicit login -> Overview. New tab session
     (closed tab/browser, came back) -> Overview. Refresh same tab
     (sessionStorage alive flag) -> stay on current page. Inbox
     keep-alive and selection-reset behaviour unchanged. */
  var _alive=false;try{_alive=sessionStorage.getItem('sw_portal_alive')==='1';
    sessionStorage.setItem('sw_portal_alive','1');}catch(_){}
  var _target='overview';
  if(!window.__swManualLogin&&_alive){
    var _saved=null;try{_saved=localStorage.getItem('sw_portal_page');}catch(_){}
    if(_saved&&(_saved==='billing'||TITLES[_saved]))_target=_saved;
  }
  window.__swManualLogin=false;
  window.__swLanding=_target;
  page=_target;current=null;window._restoredGuest=false;
  try{localStorage.setItem('sw_portal_page',_target);}catch(_){}
  document.querySelectorAll('#nav button').forEach(b=>b.classList.toggle('active',b.dataset.page===_target));
  var _t=TITLES[_target]||['Billing & Plan','Your subscription, renewal date, payments and invoices'];
  $('pageTitle').textContent=_t[0];$('pageSub').textContent=_t[1];
  if(_target==='overview'&&stats&&profile)renderOverview();
  else if(_target!=='billing')setHtml($('page'),
    '<div class="card empty"><div class="big">◈</div>Loading…</div>');
  /* v24: never restore persisted search on login (invisible filter bug) */
  searchQ='';try{localStorage.removeItem('sw_portal_search');
    localStorage.removeItem('sw_portal_riskFilter');}catch(_){}
  const _se=$('search');if(_se)_se.value='';
  await loadAll();
  if(_target!=='overview')show(_target);
}
function logout(silent){
  try{sessionStorage.removeItem('sw_portal_alive');}catch(_){}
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
    try{RT.lastPoll=new Date();rtMarkSync();}catch(_){} /* v20 pill truth from first load */
    if(profile&&profile.id!=null)MY_BID=profile.id;
    $('bizName').textContent=profile.name;
    $('bizMeta').textContent=(profile.type||'')+(profile.location?' · '+profile.location:'');
    const att=convs.filter(c=>c.needs_attention).length;
    $('navAttention').textContent=att;$('navAttention').classList.toggle('hidden',!att);
    $('navAlerts').textContent=stats.unresolved_alerts;
    $('navAlerts').classList.toggle('hidden',!stats.unresolved_alerts);
    const _sig=JSON.stringify([stats,convs,alerts,profile]);
    if(_sig!==window._loadSig){window._loadSig=_sig;renderPage();}
    if(!window._restoredGuest){window._restoredGuest=true;
      const g=localStorage.getItem('sw_portal_guest');
      if(g&&page==='inbox'&&convs.some(c=>c.guest_number===g))openGuest(g);}
  }catch(e){if(TOKEN)toast(e.message,true);}
}
function show(p){
  if(!TITLES[p])p='overview';
  page=p;window._navSeq=(window._navSeq||0)+1;
  try{localStorage.setItem('sw_portal_page',p);}catch(_){}
  document.querySelectorAll('#nav button').forEach(b=>b.classList.toggle('active',b.dataset.page===p));
  /* Navigation must ALWAYS paint the target page: clear the shared
     container signature so a previous page can never block this one. */
  const host=$('page');if(host){delete host.dataset.htmlSig;
    if(p!=='customers')delete host.dataset.crmBuilt;}
  renderPage();}
function renderTeamPage(){
  const host=$('page');if(!host)return;
  if(!document.getElementById('teamPage'))host.innerHTML='<div id="teamPage"></div>';
  if(window.__swTeam)window.__swTeam.loadTeam();
  else host.innerHTML='<div class="card empty">Loading team…</div>';
}
function renderPage(){
  if(!TITLES[page])page='overview';
  $('pageTitle').textContent=TITLES[page][0];$('pageSub').textContent=TITLES[page][1];
  ({overview:renderOverview,inbox:renderInbox,customers:renderCustomers,alerts:renderAlerts,
    profile:renderProfile,password:renderPassword,team:renderTeamPage}[page]||renderOverview)();
}
function renderOverview(){
  if(!stats)return;
  const d=stats.risk_distribution,total=Math.max(1,d.low+d.medium+d.high+d.critical);
  const bar=(label,n,color)=>`<div class="bar-row"><span>${label}</span>
    <div class="bar"><i style="width:${n/total*100}%;background:${color}"></i></div><b>${n}</b></div>`;
  const recent=alerts.filter(a=>!a.resolved).slice(0,5).map(a=>`
    <div class="row" style="justify-content:space-between;padding:9px 0;border-bottom:1px solid var(--line)">
      <span>${riskBadge(a.risk)} <b>${esc(a.issue||'Guest unhappy')}</b>
      <div style="color:var(--muted);font-size:13px">+${esc(a.guest_number)} · <span data-time="${a.created_at}">${fmtTime(a.created_at)}</span></div></span>
      <button class="btn ghost sm" onclick="openGuest('${a.guest_number}')">Open chat</button></div>`).join('')
    ||'<div class="empty">No open alerts. Guests are happy 🎉</div>';
  const recentConvs=convs.slice(0,5).map(c=>`
    <div class="guest" onclick="openGuest('${c.guest_number}')">
      <div class="avatar">${esc(c.guest_number.slice(-2))}${c.needs_attention?'<span class="unread"></span>':''}</div>
      <div class="meta"><div class="name">+${esc(c.guest_number)} ${riskBadge(c.latest_risk)}</div>
      <div class="last">${esc(String(c.last_text||'').replace(/^\[Template sent: (.+)\]$/,'Template: $1'))}</div></div><span class="when" data-time="${c.last_at}">${fmtTime(c.last_at)}</span></div>`).join('')
    ||'<div class="empty">No guest chats yet.</div>';
  setHtml($('page'),`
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
  </div>`);
}
function renderInbox(){
  /* Inbox already built: update in place only. Rebuilding wiped the
     injected filter bars, the open thread and scroll position. */
  if($('convList')&&$('threadCard')){
    const gc=$('guestCount');if(gc)gc.textContent=convs.length;
    renderConvList();if(current)drawThread();return;
  }
  setHtml($('page'),`<div class="chatwrap">
    <div class="card" style="padding:10px"><div class="row" style="padding:6px 6px 10px">
      <b>Guests</b><span class="badge grey" id="guestCount">${convs.length}</span>
      <button class="btn sm" style="margin-left:auto" onclick="crmNewChat()">＋ New chat</button></div>
      <div id="convList"></div></div>
    <div class="card" id="threadCard"><div class="empty"><div class="big">💬</div>
      Select a guest chat to read and reply.</div></div>
    <div class="card" id="guestDetailsCard"><div id="assignSlot"></div><div id="rtGuestPanel">
      <div class="empty">Select a guest chat — assignment and guest details will appear here.</div></div></div></div>`);
  renderConvList();
  if(current)drawThread();
}
function renderConvList(){
  /* v26: render ALL chats; the one deterministic filter engine
     (__swFilters.match) owns visibility incl. search text */
  const list=convs;
  const _html=list.length?list.map(c=>`
    <div class="guest ${current&&current.guest===c.guest_number?'sel':''}" tabindex="0" data-bid="${c.business_id||''}" data-guest="${c.guest_number}"
      onclick="openGuest('${c.guest_number}')" onkeydown="if(event.key==='Enter')openGuest('${c.guest_number}')">
      <div class="avatar">${esc(c.guest_number.slice(-2))}${c.needs_attention?'<span class="unread"></span>':''}</div>
      <div class="meta"><div class="name">${c.vip?'⭐ ':''}${c.guest_name?esc(c.guest_name)+' · ':''}+${esc(c.guest_number)} ${riskBadge(c.latest_risk)}
        ${c.unread?`<span class="badge red">${c.unread} new</span>`:''}
        ${c.paused?'<span class="badge off">AI paused</span>':''}</div>
      <div class="last">${window.RT&&RT.typingFor===c.guest_number?'<span class="typingDots"><i></i><i></i><i></i></span>AI typing…':(c.last_role==='user'?'':c.last_role==='manual'?'You: ':'AI: ')+esc(String(c.last_text||'').replace(/^\[Template sent: (.+)\]$/,'Template: $1'))}</div></div>
      <span class="when" data-time="${c.last_at}">${fmtTime(c.last_at)}</span></div>`).join('')
    :(convs.length?'<div class="empty"><div class="big">💬</div>No chats available for these filters.<br><button class="btn ghost sm" style="margin-top:10px" onclick="var b=document.getElementById(\'v16Clear\');if(b)b.click();">Clear filters</button></div>'
      :'<div class="empty"><div class="big">💬</div>No guest chats yet — when a guest messages your WhatsApp number, the chat will appear here live.</div>');
  const _el=$('convList');if(!_el)return;
  const _sig=_html.replace(/data-time="[^"]*">[^<]*/g,'data-time="">');
  if(_el.dataset.sig===_sig)return; /* only relative-time text changed: clock updates it in place */
  const _st=_el.scrollTop,_pst=_el.parentElement?_el.parentElement.scrollTop:0;
  _el.dataset.sig=_sig;_el.innerHTML=_html;
  _el.scrollTop=_st;if(_el.parentElement)_el.parentElement.scrollTop=_pst;
}
async function openGuest(guest){
  const c=convs.find(x=>x.guest_number===guest)||{};
  current={bid:MY_BID,guest,paused:!!c.paused,risk:c.latest_risk,issue:c.latest_issue,count:c.msg_count};
  try{localStorage.setItem('sw_portal_guest',guest);}catch(_){}
  const seq=rtBeginThread(MY_BID,guest);
  RT.manualNote=!!c.paused;
  if(page!=='inbox'){page='inbox';
    document.querySelectorAll('#nav button').forEach(b=>b.classList.toggle('active',b.dataset.page==='inbox'));
    renderPage();}
  drawThread();renderConvList();
  try{
    const d=await api('/portal/api/thread?format=v2&limit=200&guest='+encodeURIComponent(guest));
    if(rtMergeRows(MY_BID,guest,(d&&d.messages)||d||[],seq)){if(d&&d.events)rtMergeEvents(MY_BID,guest,d.events);threadRows=rtSortedMsgs();drawThread();}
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
    const _rb=$('replyText');
    if(_rb&&!_rb.value)_rb.value=localStorage.getItem('sw_portal_draft')||'';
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
  const _nb=$('replyText');
  if(_nb&&!_nb.value)_nb.value=localStorage.getItem('sw_portal_draft')||'';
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
    box.value='';try{box.focus({preventScroll:true});}catch(_){box.focus();}try{localStorage.removeItem('sw_portal_draft');}catch(_){}}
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
  setHtml($('page'),list.length?list.map(a=>`
    <div class="card alert-card ${a.severity}" style="${a.resolved?'opacity:.62':''}">
      <div class="row" style="justify-content:space-between">
        <span>${riskBadge(a.risk)} <span class="badge ${a.severity==='critical'?'red':'amber'}">${a.severity}</span>
        <b>${esc(a.issue||'Guest unhappy')}</b>
        ${a.resolved?'<span class="badge">resolved</span>':'<span class="badge amber">open</span>'}</span>
        <span class="when" data-time="${a.created_at}">${fmtTime(a.created_at)}</span></div>
      <div style="color:var(--muted);margin-top:6px">Guest +${esc(a.guest_number)}</div>
      ${a.guest_words?`<div class="quote">“${esc(a.guest_words)}”</div>`:''}
      ${a.manual_mode?'<div><span class="badge off">⏸ Manual mode — Radar caught this</span></div>':''}
      <div style="color:var(--muted)"><b style="color:var(--text)">${a.role==='user'?'Guest message':'AI replied'}:</b> ${esc(a.text)}</div>
      <div class="row" style="margin-top:12px">
        <button class="btn ghost sm" onclick="openGuest('${a.guest_number}')">Open chat</button>
        <button class="btn ${a.resolved?'ghost':'sm'} sm" onclick="resolveAlert(${a.id},${a.resolved?1:0})">
          ${a.resolved?'Reopen':'Mark resolved'}</button></div>
    </div>`).join('')
    :'<div class="card empty"><div class="big">🛡️</div>No Radar alerts. Your guests are happy.</div>');
}
async function resolveAlert(id,undo){
  try{await api('/portal/api/alerts/resolve',{method:'POST',
    body:JSON.stringify({id,undo:!!undo})});
    toast(undo?'Alert reopened':'Alert resolved — guest rescued 💚');loadAll();}
  catch(e){toast(e.message,true);}
}
function renderProfile(){
  const b=profile||{};
  setHtml($('page'),`<div class="card">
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
    <p style="color:var(--muted);font-size:13px">If guest messages ever stop appearing live, screenshot this card and share it with ServeWisely support.</p></div>`);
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
  setHtml($('page'),`<div class="card" style="max-width:520px">
    <h3>Change your password</h3>
    <label>Current password</label><input id="cp_cur" type="password" autocomplete="current-password">
    <label style="margin-top:12px">New password (min 8 characters)</label>
    <input id="cp_new" type="password" autocomplete="new-password">
    <label style="margin-top:12px">Confirm new password</label>
    <input id="cp_new2" type="password" autocomplete="new-password">
    <button class="btn" style="margin-top:18px" onclick="changePassword()">Change password</button>
  </div>`);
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
setInterval(()=>{ /* safety net only: signature-guarded soft refresh, never full reload */
  if(!TOKEN||$('shell').classList.contains('hidden'))return;
  if(window.rtAdapter&&window.rtAdapter.softRefresh)window.rtAdapter.softRefresh();
},30000);
if(TOKEN){enter().catch(()=>{TOKEN='';localStorage.removeItem('sw_portal_token');});}

/* ===== ServeWisely v5 real-time engine (SSE + notifications) ===== */
const RT={es:null,connected:false,retry:1000,poll:null,sound:localStorage.getItem('sw_sound')!=='0',
  audio:null,baseTitle:document.title,seen:new Set(),typing:false,analyzing:false,manualNote:false,
  refreshSeq:0,lastSync:null,lastEvent:null,lastPoll:null,lastError:'',inited:false,typingFor:null,typingTimer:null,analyzingTimer:null,mode:'connecting',unreadFrom:null,renderSig:'',lastMergeChanged:false,lastListSig:'',lastListRender:0,lastBadgeN:null,diagAt:0,detailsOpen:localStorage.getItem('sw_details_open')!=='0',panelDrafts:{},panelKey:null,threadScrollTop:null,threadNearBottom:true,firstPaintScroll:false,pinBottomUntil:0,paintedKey:null,clockTimer:null,stateWatch:false,thread:{key:null,msgs:new Map(),seq:0}};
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
    gap:14px!important;align-items:stretch!important;height:calc(100dvh - 182px);min-height:540px}
  .chat-layout.no-details,.chatwrap.no-details{grid-template-columns:320px minmax(0,1fr)!important}
  .chat-layout,.chatwrap{transition:grid-template-columns .25s ease}
  #guestDetailsCard{transition:opacity .25s ease,transform .25s ease}
  .chat-layout>.card,.chatwrap>.card{height:100%;overflow:auto;margin:0!important}
  #threadCard{display:flex;flex-direction:column;overflow:hidden;padding:0!important}
  #threadCard>.row:first-child,#threadWrap>.row:first-child{padding:9px 16px;border-bottom:1px solid var(--line);
    background:rgba(17,26,46,.96);position:sticky;top:0;z-index:3}
  #threadWrap{display:flex;flex-direction:column;height:100%;min-height:0}
  .thread{flex:1;min-height:0!important;max-height:none!important;overflow:auto;padding:14px 18px!important;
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
  .quick{padding:6px 16px 0;margin:0!important;flex-wrap:nowrap!important;overflow-x:auto;scrollbar-width:none} .quick::-webkit-scrollbar{display:none} .quick button{white-space:nowrap;flex:0 0 auto}
  #threadCard textarea{margin:0 16px;width:calc(100% - 32px);max-height:96px}
  #threadCard .row:has(>textarea){padding:8px 16px 6px;background:rgba(17,26,46,.97);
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
    const _bh='<b>⚠ WhatsApp token expired / invalid</b> — AI replies are NOT reaching guests on WhatsApp.'+
      (h.error_message?'<div style="opacity:.9;margin-top:4px">'+esc(h.error_message)+
      (h.error_code?' (code '+esc(h.error_code)+')':'')+'</div>':'')+
      '<div style="margin-top:6px">'+esc(h.fix_steps||'Generate a fresh token in Meta, update WHATSAPP_TOKEN in Render Environment, then redeploy. Temporary Meta tokens expire after 24 hours.')+'</div>';
    if(b.dataset.sig!==_bh){b.dataset.sig=_bh;b.innerHTML=_bh;}
    b.classList.remove('hidden');
  }else{b.dataset.sig='';b.classList.add('hidden');}
  if(false){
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
  RT.lastSync=new Date();RT.lastPollOk=Date.now();RT.lastError='';const el=rtEl('rtSync');
  const txt='synced '+RT.lastSync.toLocaleTimeString([],{hour:'numeric',minute:'2-digit',second:'2-digit'});
  if(el&&el.textContent!==txt)el.textContent=txt; /* text-only update, no layout blink */
  const w=rtEl('rtWarn');if(w&&w.textContent)w.textContent='';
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
  try{
    /* Authoritative reconciliation: fetch the latest window + events and
       merge by id. If SSE missed anything, this catches it within 2.5s.
       Merge-only: never wipes, never blinks when unchanged. */
    const d=await api(a.apiBase+'/thread?format=v2&limit=200&guest='+
      encodeURIComponent(guest)+(a.isAdmin?'&business_id='+bid:''));
    RT.lastPoll=new Date();
    const rows=(d&&d.messages)||d||[];
    const ok=rtMergeRows(bid,guest,rows,null);
    if(d&&d.events)rtMergeEvents(bid,guest,d.events);
    if(d&&d.meta){RT.syncMeta=d.meta;
      const clientCount=[...RT.thread.msgs.keys()]
        .filter(x=>typeof x==='number'&&x>=(d.meta.oldest_id||0)).length;
      RT.syncInfo={server:d.meta.server_count,window:d.meta.window_count,
        client:clientCount,lastId:d.meta.last_message_id,
        lastGuestAt:d.meta.last_guest_at,at:new Date().toISOString()};
      if(clientCount<d.meta.window_count){
        /* mismatch: one full refetch merge (already have window; force render) */
        RT.renderSig='';rtRenderThread();
      }
    }
    if(ok)rtMarkSync();else rtSyncWarn('sync merge mismatch — reopen the chat');
  }catch(e){RT.lastPoll=new Date();rtSyncWarn('sync failed: '+(e.message||e));}
}
function rtMergeEvents(bid,guest,events){
  (events||[]).forEach(ev=>{
    if(ev.event_type==='replied')return; /* v21 pill spam: bubble tag covers it */
    const id='ev'+ev.id;
    if(RT.thread.key!==rtKey(bid,guest))return;
    const prev=RT.thread.msgs.get(id);
    const row={id,role:'event',text:ev.detail||ev.event_type,detail:ev.detail,
      event_type:ev.event_type,author_name:ev.actor_name,created_at:ev.created_at};
    if(!prev||prev.text!==row.text){RT.thread.msgs.set(id,{...(prev||{}),...row});
      RT.lastMergeChanged=true;rtRenderThread();}
  });
}

function rtSetStatus(on){
  RT.connected=on;RT.mode=on?'live':'polling';
  if(on)RT.sseDownAt=null;else if(!RT.sseDownAt)RT.sseDownAt=Date.now();
  if(window.__swPillEval){window.__swPillEval();return;}
  const el=rtEl('rtLive');if(!el)return;
  el.textContent=on?'● Live (SSE)':'● Live (polling)';el.className='badge '+(on?'':'amber');
  el.title=on?'Real-time stream connected; polling backup also on':'Live stream reconnecting in background; polling keeps messages live';
  const ls=rtEl('liveStatus');if(ls)ls.textContent=on?'Live · real-time connected':'Live · polling backup';
}
function rtConnect(){
  const tok=window.rtAdapter.token();if(!tok)return;
  if(RT.es)RT.es.close();
  const es=new EventSource('/api/events?token='+encodeURIComponent(tok));RT.es=es;
  es.addEventListener('connected',()=>{RT.retry=1000;rtSetStatus(true);rtMarkSync();rtPollThread(true);});
  ['guest_message','ai_typing','ai_reply','ai_error','radar_alert','manual_reply',
   'pause_changed','alert_resolved','business_updated','guest_updated','risk_update','radar_analyzing',
   'delivery_update','token_health','manager_alert_failed','assignment_changed','member_joined','chat_event'].forEach(t=>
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
    rtPollThread();window.rtAdapter.softRefresh();},2500); /* v20: list sync every 2.5s, signature-guarded */
}
function rtStopPoll(){/* polling is a permanent safety net in v7 */}
function rtStartClock(){
  if(RT.clockTimer)return;
  RT.clockTimer=setInterval(()=>{
    document.querySelectorAll('[data-time]').forEach(el=>{
      const t=fmtTime(el.dataset.time);
      if(el.textContent!==t)el.textContent=t; /* text only, no layout/scroll impact */
    });
  },30000);
}
function rtInit(){
  if(RT.inited){rtConnect();rtStartPoll();rtPollThread(true);return;}
  RT.inited=true;rtStartClock();rtApplyDetails();
  if(!RT.stateWatch){RT.stateWatch=true;
    const saveUi=e=>{const el=e.target;if(!el||!el.id)return;
      const by=window.rtAdapter.by||'portal';
      const map={manualText:'sw_admin_draft',replyText:'sw_portal_draft',
        globalSearch:'sw_admin_search',search:'sw_portal_search'};
      try{
        if(map[el.id])localStorage.setItem(map[el.id],el.value);
        else if(['riskFilter','alertFilter','typeFilter','bizFilter'].includes(el.id))
          localStorage.setItem('sw_'+by+'_'+el.id,el.value);
        else if(el.id.startsWith('gp_'))rtSavePanelDraft();
      }catch(_){}};
    document.addEventListener('input',saveUi);
    document.addEventListener('change',saveUi);
  }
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
  if(RT.thread.key!==k){RT.thread.key=k;RT.thread.msgs.clear();RT.typing=false;RT.analyzing=false;
    RT.renderSig='';RT.threadScrollTop=null;RT.threadNearBottom=true;RT.firstPaintScroll=true;}
  return ++RT.thread.seq;
}
function rtSortKey(m){
  /* v30 stable ordering: a live bubble's client stamp (_ts, set when
     it first appears) anchors its position forever — the later poll
     adding server created_at must not move it. Previously confirmed
     manual/AI/guest SSE bubbles had NO timestamp, sorted as ~id*1000,
     appeared ABOVE system pills, then jumped down on poll merge. */
  const t=m._ts||(m.created_at?new Date(m.created_at).getTime():0);
  if(typeof m.id==='number')return [t||Date.now(),m.id];
  if(typeof m.id==='string'&&m.id.startsWith('ev'))return [t,parseInt(m.id.slice(2))||0];
  return [t||Date.now(),1e15+(m._ts||0)];
}
function rtSortedMsgs(){
  return [...RT.thread.msgs.values()].sort((a,b)=>{
    const ka=rtSortKey(a),kb=rtSortKey(b);
    if(typeof a.id==='number'&&typeof b.id==='number')return a.id-b.id;
    return ka[0]-kb[0]||ka[1]-kb[1];});
}
function rtCleanMsg(msg){const o={};Object.keys(msg||{}).forEach(k=>{
  if(msg[k]!==undefined)o[k]=msg[k];});return o;}
const RT_MSG_FIELDS=['role','text','status','_status','risk','issue','error_code','error_message','created_at','manual_mode','wa_message_id','author_name','author_key','msg_type','detail','event_type'];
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
  const clean=rtCleanMsg(msg);
  /* v30: stamp live bubbles lacking a server timestamp so they sort
     at the bottom immediately and never jump when poll merges. */
  if(!clean.created_at&&!clean._ts&&!(prev&&(prev.created_at||prev._ts)))
    clean._ts=Date.now()+((RT._ord=((RT._ord||0)+1)%1000))/1000;
  RT.thread.msgs.set(id,{...(prev||{}),...clean,id});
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
    RT.thread.msgs.set(m.id,{...(prev||{}),...rtCleanMsg(m)});}});
  RT.lastMergeChanged=changed;
  if(changed)rtRenderThread(); /* poll with nothing new: no re-render, no blink */
  return true;
}
function rtTicks(st){
  if(st==='sending')return '◷ Sending…';
  if(st==='sent')return '✓ Sent';
  if(st==='delivered')return '✓✓ Delivered';
  if(st==='read')return '✓✓ Read';
  if(st==='failed')return '⚠ Failed';
  if(st==='internal')return '🔒 Internal';
  return '';
}
function rtBubbleMeta(m){
  if(m.role==='event')return m.text||'';
  const who=m.role==='user'?'Guest':m.role==='note'?('📝 '+(m.author_name||'Team')+' · internal note')
    :m.role==='manual'?('↩️ '+(m.author_name||'You')+' replied'):'🤖 ServeWisely AI';
  let meta=who+(m.risk!=null&&m.role==='user'?' · '+m.risk+'% risk':'')+
    (m.issue&&m.issue!=='No issue'&&m.role==='user'?' · '+m.issue:'');
  const st=m._status||m.status;
  if(m.role!=='user'&&m.role!=='note'){
    const t=rtTicks(st);if(t)meta+=' · '+t;
    if(st==='failed')meta+=(m.error_message?' — '+m.error_message:'')+
      (m.error_code?' (code '+m.error_code+')':'');
  }
  return meta;
}
function rtMsgSig(m){
  return [m.id,m.role,m.text,m._status||m.status||'',m.risk??'',m.issue||'',
    m.error_code||'',m.error_message||'',m.created_at||'',m.author_name||'',m.msg_type||''].join('|');
}
function rtThreadSig(msgs){
  return RT.thread.key+'#'+msgs.map(rtMsgSig).join('~')+
    '#t'+(RT.typing?1:0)+'a'+(RT.analyzing?1:0)+'m'+(RT.manualNote?1:0)+
    'u'+(RT.unreadFrom??'');
}
function rtBubbleInner(m){
  if(m.role==='event')return '<span class="sys-pill">'+esc(m.text||'')+'</span>';
  const st=m._status||m.status;
  const retry=st==='failed'
    ?' <button class="btn ghost sm" style="padding:2px 10px;margin-left:6px" onclick="rtRetrySend(\''+esc(String(m.id))+'\')">↻ Retry</button>':'';
  return esc(m.text)+'<small>'+esc(rtBubbleMeta(m))+' · '+(m.created_at?
    '<span data-time="'+esc(m.created_at)+'">'+esc(fmtTime(m.created_at))+'</span>':'just now')+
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
  const near=RT.threadNearBottom||rtNearBottom(th);
  const sameThread=th.dataset.rtKey===String(RT.thread.key)&&th.dataset.rtBuilt==='1';
  let appended=false,appendedOwn=false,changed=false;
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
      return pre+'<div class="bubble '+esc(m.role)+((m.risk||0)>=85?' risk-critical':(m.risk||0)>=60?' risk-high':'')+(((m._status||m.status)==='read')?' is-read':'')+'" data-mid="'+esc(String(m.id))+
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
        el.className='bubble '+m.role+((m.risk||0)>=85?' risk-critical':(m.risk||0)>=60?' risk-high':'')+(((m._status||m.status)==='read')?' is-read':'')+' rt-new';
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
        appended=true;if(m.role==='manual')appendedOwn=true;changed=true;
      }else if(el.dataset.sig!==msig){
        el.dataset.sig=msig;
        el.className='bubble '+m.role+((m.risk||0)>=85?' risk-critical':(m.risk||0)>=60?' risk-high':'')+(((m._status||m.status)==='read')?' is-read':'');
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
  /* Reorder guard: if DOM order != sorted order (e.g. a bubble was first
     painted from SSE before its timestamp arrived), move nodes to match.
     No-op when already correct, so idle screen never moves. */
  if(sameThread){
    const domIds=[...th.querySelectorAll('.bubble[data-mid]')].map(e=>e.dataset.mid);
    const wantIds=msgs.map(m=>String(m.id));
    if(domIds.join(',')!==wantIds.join(',')){
      const tailEl=th.querySelector('#rtManualNote,#rtAnalyzing,#rtTyping,#rtClear');
      msgs.forEach(m=>{const el=th.querySelector('.bubble[data-mid="'+CSS.escape(String(m.id))+'"]');
        if(el)th.insertBefore(el,tailEl);});
      changed=true;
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
    btn.onclick=()=>{th.scrollTop=th.scrollHeight;RT.threadScrollTop=th.scrollTop;RT.threadNearBottom=true;RT.unreadFrom=null;RT.renderSig='';
      btn.classList.add('hidden');};
    const card=rtEl('threadCard');if(card){card.style.position='relative';card.appendChild(btn);}}
  /* Auto-scroll ONLY: first opening a thread, own sent message, or a
     genuinely new message while already near the bottom. Never on
     poll/refresh/timer/focus/resize. Otherwise restore saved position. */
  const _pin=Date.now()<(RT.pinBottomUntil||0);
  if(!sameThread&&(RT.firstPaintScroll||RT.paintedKey!==String(RT.thread.key))){
    th.scrollTop=th.scrollHeight;RT.firstPaintScroll=false;
    RT.threadScrollTop=th.scrollTop;RT.threadNearBottom=true;
    btn.classList.add('hidden');
  }else if(_pin||(appended&&(appendedOwn||near))){
    th.scrollTop=th.scrollHeight;RT.threadScrollTop=th.scrollTop;
    RT.threadNearBottom=true;btn.classList.add('hidden');
    requestAnimationFrame(()=>{th.scrollTop=th.scrollHeight;
      RT.threadScrollTop=th.scrollTop;RT.threadNearBottom=true;});
  }else{
    if(appended&&!near)btn.classList.remove('hidden');
    if(RT.threadScrollTop!=null&&Math.abs(th.scrollTop-RT.threadScrollTop)>2)
      th.scrollTop=RT.threadScrollTop;
  }
  RT.paintedKey=String(RT.thread.key);
  if(!th.dataset.rtScrollWatch){th.dataset.rtScrollWatch='1';
    th.addEventListener('scroll',()=>{
      RT.threadScrollTop=th.scrollTop;
      RT.threadNearBottom=rtNearBottom(th);
    },{passive:true});}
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
  RT.pinBottomUntil=Date.now()+8000;RT.threadNearBottom=true;
  rtUpsertMsg(bid,guest,{id:tid,role:'manual',text,_status:'sending',_ts:Date.now()});
  const _th=rtEl('thread');if(_th)requestAnimationFrame(()=>{_th.scrollTop=_th.scrollHeight;});
  const tempTs=(RT.thread.msgs.get(tid)||{})._ts||Date.now();
  try{
    const res=await sendFn(text);
    if(res&&res.message_id!=null){
      /* v30: confirmed bubble inherits the optimistic stamp and
         replaces it in the same synchronous step — same position,
         no up-then-down jump. */
      rtUpsertMsg(bid,guest,{id:res.message_id,role:'manual',text,_ts:tempTs,
        status:res.status||'sent',_status:res.status||'sent',
        error_code:res.error_code,error_message:res.error});
      RT.thread.msgs.delete(tid);rtRenderThread();
      if(res.status==='failed'){toast('WhatsApp delivery failed: '+(res.error||'unknown error'),true);
        rtCheckToken();return false;}
    }else{RT.thread.msgs.delete(tid);rtRenderThread();}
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
  RT.lastEvent=new Date();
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
    /* Dedupe optimistic temp bubble with same text (own send echo).
       v30: confirmed echo inherits the temp stamp — same position. */
    let echoTs=0;
    for(const [id,m] of RT.thread.msgs)
      if(typeof id==='string'&&m.role==='manual'&&m.text===d.text&&m._status!=='failed'){
        echoTs=m._ts||echoTs;RT.thread.msgs.delete(id);}
    rtUpsertMsg(bid,guest,{id:d.message_id,role:'manual',text:d.text,
      _ts:echoTs||undefined,status:d.status||'sending',_status:d.status||'sending'});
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
      '<span class="when" data-time="'+esc(r.created_at||'')+'">'+fmtTime(r.created_at)+'</span></div>').join('');
    document.body.appendChild(box);
    box.querySelectorAll('.guest').forEach(el=>el.onclick=()=>{
      rtHideSearch();window.rtAdapter.openGuest(+el.dataset.bid,el.dataset.guest);});
  }catch(_){}
}
function rtSetClass(el,cls,on){
  if(!el)return;
  if(el.classList.contains(cls)!==!!on)el.classList.toggle(cls,!!on);
}
function rtApplyDetails(){
  const card=rtEl('guestDetailsCard');if(!card)return;
  const layout=card.closest('.chat-layout,.chatwrap');
  if(window.innerWidth<=1180){
    rtSetClass(card,'hidden',false);
    rtSetClass(card,'open',RT.detailsOpen);
    rtSetClass(layout,'no-details',true);
  }else{
    rtSetClass(card,'open',false);
    rtSetClass(card,'hidden',!RT.detailsOpen);
    rtSetClass(layout,'no-details',!RT.detailsOpen);
  }
}
function rtToggleDetails(){
  RT.detailsOpen=!RT.detailsOpen;
  try{localStorage.setItem('sw_details_open',RT.detailsOpen?'1':'0');}catch(_){}
  rtApplyDetails();
}
function rtSavePanelDraft(){
  const name=rtEl('gp_name');if(!name||!RT.panelKey)return;
  RT.panelDrafts[RT.panelKey]={name:name.value,
    tags:rtEl('gp_tags')?rtEl('gp_tags').value:'',
    notes:rtEl('gp_notes')?rtEl('gp_notes').value:'',
    vip:rtEl('gp_vip')?rtEl('gp_vip').checked:false};
  try{localStorage.setItem('sw_gp_draft',JSON.stringify(
    {key:RT.panelKey,draft:RT.panelDrafts[RT.panelKey]}));}catch(_){}
}
function rtRestorePanelDraft(){
  let d=RT.panelDrafts[RT.panelKey];
  if(!d){try{const saved=JSON.parse(localStorage.getItem('sw_gp_draft')||'null');
    if(saved&&saved.key===RT.panelKey)d=saved.draft;}catch(_){}}
  if(!d)return;
  if(rtEl('gp_name'))rtEl('gp_name').value=d.name;
  if(rtEl('gp_tags'))rtEl('gp_tags').value=d.tags;
  if(rtEl('gp_notes'))rtEl('gp_notes').value=d.notes;
  if(rtEl('gp_vip'))rtEl('gp_vip').checked=!!d.vip;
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
  rtApplyDetails(); /* saved open/closed state survives every refresh */
  panel=rtEl('rtGuestPanel');
  bid=rtNormBid(bid);const panelKey=rtKey(bid,guest);
  if(RT.panelKey===panelKey&&panel.querySelector('#gp_save')){rtApplyDetails();return;}
  /* v21: same-guest rebuild deferred while typing/open dropdown in panel */
  if(RT.panelKey===panelKey&&window.__swInteractBusy&&__swInteractBusy(panel))return;
  rtSavePanelDraft();
  RT.panelKey=panelKey;
  try{const g=await api(window.rtAdapter.apiBase+'/guest?guest='+encodeURIComponent(guest)+
      (window.rtAdapter.isAdmin?'&business_id='+bid:''));
    panel.innerHTML='<div class="row" style="justify-content:space-between"><b>Guest details</b>'+
     '<button class="btn ghost sm" onclick="rtToggleDetails()">✕</button></div>'+
     '<div style="font-size:17px;font-weight:800;margin-top:8px">'+esc(g.name||('Guest +'+guest))+' '+(g.vip?'⭐ VIP':'')+'</div>'+
     '<div style="color:var(--muted,#93a4c4)">+'+esc(guest)+'</div>'+
     '<div style="color:var(--muted,#93a4c4);font-size:13px;margin:6px 0">'+
     g.total_messages+' messages · first seen '+(g.first_seen?'<span data-time="'+esc(g.first_seen)+'">'+fmtTime(g.first_seen)+'</span>':'—')+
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
      delete RT.panelDrafts[panelKey];
      toast('Guest profile saved');window.rtAdapter.softRefresh();};
    rtRestorePanelDraft();rtApplyDetails();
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
   const el=$('navAttention');if(el){if(el.textContent!==String(n))el.textContent=n;el.classList.toggle('hidden',!n);}},
 softRefresh:async()=>{const seq=++RT.refreshSeq;try{
   const fresh=await Promise.all([api('/portal/api/stats'),
     api('/portal/api/conversations'),api('/portal/api/alerts'),api('/portal/api/profile')]);
   if(seq!==RT.refreshSeq)return;
   RT.lastPoll=new Date();rtMarkSync(); /* list sync OK: pill truth even with no chat open */
   [stats,convs,alerts,profile]=fresh;if(profile&&profile.id!=null)MY_BID=profile.id;
   const _na=$('navAlerts'),_t=String(stats.unresolved_alerts);
   if(_na.textContent!==_t)_na.textContent=_t;
   _na.classList.toggle('hidden',!stats.unresolved_alerts);
   const _sig=JSON.stringify(fresh)+'|'+page+'|'+searchQ;
   if(_sig===RT.lastListSig)return; /* unchanged data: zero DOM writes, forever */
   RT.lastListSig=_sig;RT.lastListRender=Date.now();
   if(page==='overview'||page==='alerts')renderPage();
   else if(page==='inbox'&&$('convList'))renderConvList();
  }catch(e){RT.lastError='list sync failed: '+(e&&e.message||e);}}};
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



/* ===== ServeWisely v11 Customers CRM + logo + new chat ===== */
const CRM_ADMIN = !!document.querySelector('nav button[data-view]');
const CRM_API = CRM_ADMIN ? '/admin/api' : '/portal/api';
let CRM = {list:[], stats:null, q:'', tag:'', filter:'', sort:'recent', bid:'',
  importRows:[], importErrors:[], detail:null, built:false};
try{ const _cf=JSON.parse(localStorage.getItem(CRM_ADMIN?'sw_admin_crm':'sw_portal_crm')||'{}');
  CRM.q=_cf.q||''; CRM.tag=_cf.tag||''; CRM.filter=_cf.filter||''; CRM.sort=_cf.sort||'recent'; }catch(_){}
function crmSaveState(){ try{localStorage.setItem(CRM_ADMIN?'sw_admin_crm':'sw_portal_crm',
  JSON.stringify({q:CRM.q,tag:CRM.tag,filter:CRM.filter,sort:CRM.sort}));}catch(_){} }
function crmBizId(){
  if(!CRM_ADMIN) return (typeof MY_BID!=='undefined'&&MY_BID)||(profile&&profile.id)||null;
  const sel=document.getElementById('crmBiz'); if(sel&&sel.value) return +sel.value;
  const f=document.getElementById('bizFilter'); if(f&&f.value) return +f.value;
  return (typeof businesses!=='undefined'&&businesses[0])?businesses[0].id:null;
}
function crmInitials(name,phone){ const n=(name||'').trim();
  if(n) return n.split(/\s+/).slice(0,2).map(w=>w[0].toUpperCase()).join('');
  return (phone||'??').slice(-2); }
function crmAvatar(c,size){ size=size||42;
  return `<div class="avatar" style="width:${size}px;height:${size}px;flex:0 0 ${size}px">${esc(crmInitials(c.name,c.phone))}</div>`; }
function crmBizAvatar(b,size){ size=size||38;
  if(b&&b.logo) return `<img src="${b.logo}" alt="" style="width:${size}px;height:${size}px;border-radius:10px;object-fit:cover;vertical-align:middle;margin-right:9px;border:1px solid var(--line)">`;
  const col=(b&&b.brand_color)||'#14d3a2';
  return `<span style="display:inline-flex;width:${size}px;height:${size}px;border-radius:10px;background:${esc(col)};color:#04241b;font-weight:850;align-items:center;justify-content:center;vertical-align:middle;margin-right:9px">${esc(crmInitials(b&&b.name,''))}</span>`; }
function crmOptBadge(c){ return c.opt_in==='yes'?'<span class="badge">opted in</span>':
  c.opt_in==='no'?'<span class="badge off">opted out</span>':'<span class="badge grey">opt-in unknown</span>'; }
function crmTagsHtml(c){ return (c.tags||'').split(',').map(t=>t.trim()).filter(Boolean)
  .map(t=>`<button class="chip" style="padding:2px 9px;font-size:12px" onclick="crmSetTag('${esc(t).replace(/'/g,"\\'")}')">${esc(t)}</button>`).join(' '); }
function crmSetTag(t){ CRM.tag=t; crmSaveState(); const el=document.getElementById('crmTag'); if(el)el.value=t; crmLoad(); }
function crmQuery(){ const p=new URLSearchParams();
  if(CRM_ADMIN&&crmBizId())p.set('business_id',crmBizId());
  if(CRM.q)p.set('q',CRM.q); if(CRM.tag)p.set('tag',CRM.tag);
  if(CRM.filter==='vip')p.set('vip','1'); if(CRM.filter==='opted')p.set('opt_in','yes');
  if(CRM.filter==='recent')p.set('recent','1'); if(CRM.filter==='high')p.set('high_risk','1');
  p.set('sort',CRM.sort); return p.toString(); }
async function crmLoad(){
  const listEl=document.getElementById('crmList'); if(!listEl)return;
  const _seq=window._navSeq||0;
  try{
    const d=await api(CRM_API+'/customers?'+crmQuery());
    /* Stale response after navigating away must not paint over new page */
    if((window._navSeq||0)!==_seq||!document.getElementById('crmList'))return;
    CRM.list=d.customers||[]; CRM.stats=d.stats||null;
    crmRenderStats(); crmRenderList();
  }catch(e){ if(listEl&&!CRM.list.length)
    listEl.innerHTML='<div class="card empty"><div class="big">👥</div>Could not load customers: '+esc(e.message)+'</div>'; }
}
function crmRenderStats(){ const el=document.getElementById('crmStats'); if(!el||!CRM.stats)return;
  const s=CRM.stats;
  const html=`<div class="kpis" style="margin-bottom:14px">
    <div class="kpi"><div class="label">Total customers</div><div class="value">${s.customers_total}</div><div class="delta">saved in your list</div></div>
    <div class="kpi"><div class="label">New this week</div><div class="value">${s.customers_new_week}</div><div class="delta">auto-added from WhatsApp</div></div>
    <div class="kpi"><div class="label">VIP customers</div><div class="value">${s.customers_vip}</div><div class="delta">your best guests ⭐</div></div>
    <div class="kpi"><div class="label">Opted in</div><div class="value">${s.customers_opted_in}</div><div class="delta">agreed to offers/messages</div></div></div>
    ${s.top_tags&&s.top_tags.length?`<div class="row" style="margin-bottom:12px"><span style="color:var(--muted);font-weight:700">Top tags:</span>${s.top_tags.map(t=>`<button class="chip" onclick="crmSetTag('${esc(t.tag).replace(/'/g,"\\'")}')">${esc(t.tag)} · ${t.count}</button>`).join('')}</div>`:''}`;
  if(typeof setHtml==='function')setHtml(el,html); else if(el.innerHTML!==html)el.innerHTML=html;
}
function crmRenderList(){ const el=document.getElementById('crmList'); if(!el)return;
  let html;
  if(!CRM.list.length){
    html=`<div class="card empty"><div class="big">👥</div><b>No customers yet</b>
      <p>When a guest messages your WhatsApp number, they are added here automatically.<br>
      You can also add customers manually or import a CSV list.</p>
      <div class="row" style="justify-content:center"><button class="btn" onclick="crmAddCustomer()">＋ Add customer</button>
      <button class="btn ghost" onclick="crmImportOpen()">⬆ Import CSV</button></div></div>`;
  } else {
    html=`<div class="card crm-table-card"><table class="crm-table"><thead><tr>
      <th>Customer</th><th>Contact</th><th>Tags</th><th>Chats</th><th>Risk</th><th>Last seen</th><th></th></tr></thead><tbody>`+
      CRM.list.map(c=>`<tr>
        <td data-label="Customer"><div class="row" style="flex-wrap:nowrap">${crmAvatar(c)}
          <div style="min-width:0"><b>${c.vip?'⭐ ':''}${esc(c.name||'Guest')}</b>
          <div style="color:var(--muted);font-size:12.5px">+${esc(c.phone)}${CRM_ADMIN&&c.business_name?' · '+esc(c.business_name):''}</div></div></div></td>
        <td data-label="Contact">${c.email?esc(c.email)+'<br>':''}${crmOptBadge(c)}
          <div style="color:var(--muted);font-size:12px">via ${esc(c.source||'whatsapp')}</div></td>
        <td data-label="Tags">${crmTagsHtml(c)||'<span style="color:var(--muted)">—</span>'}</td>
        <td data-label="Chats"><b>${c.msg_count}</b> messages</td>
        <td data-label="Risk">${typeof riskBadge==='function'?riskBadge(c.max_risk):''}</td>
        <td data-label="Last seen"><span data-time="${c.last_seen||''}">${fmtTime(c.last_seen)}</span></td>
        <td><div class="row"><button class="btn sm" onclick="crmOpenChat(${c.business_id},'${c.phone}')">💬 Chat</button>
          <button class="btn ghost sm" onclick="crmDetail(${c.business_id},${c.id})">View</button></div></td>
      </tr>`).join('')+'</tbody></table></div>';
  }
  if(typeof setHtml==='function')setHtml(el,html);
  else if(el.innerHTML!==html)el.innerHTML=html;
  const cnt=document.getElementById('crmCount');
  if(cnt)cnt.textContent=CRM.list.length+' customer'+(CRM.list.length===1?'':'s');
}
function renderCustomers(){
  const host=CRM_ADMIN?document.getElementById('view-customers'):document.getElementById('page');
  if(!host)return;
  if(!host.dataset.crmBuilt||!document.getElementById('crmList')||!host.contains(document.getElementById('crmList'))){
    host.dataset.crmBuilt='1';
    host.innerHTML=`
    <div id="crmStats"></div>
    <div class="card" style="padding:14px">
      <div class="row">
        ${CRM_ADMIN?`<select id="crmBiz" style="width:auto" aria-label="Business" onchange="crmLoad()"></select>`:''}
        <input id="crmSearch" type="search" style="flex:1;min-width:170px" placeholder="Search name, number, email, tag…" aria-label="Search customers" value="${esc(CRM.q)}">
        <input id="crmTag" style="width:150px" placeholder="Tag filter" aria-label="Filter by tag" value="${esc(CRM.tag)}">
        <select id="crmFilter" style="width:auto" aria-label="Filter customers">
          <option value="">All customers</option><option value="vip">⭐ VIP only</option>
          <option value="opted">Opted in</option><option value="recent">New this week</option>
          <option value="high">High risk (60+)</option></select>
        <select id="crmSort" style="width:auto" aria-label="Sort customers">
          <option value="recent">Recently seen</option><option value="name">Name A–Z</option>
          <option value="messages">Most messages</option><option value="risk">Highest risk</option></select>
      </div>
      <div class="row" style="margin-top:12px">
        <b id="crmCount"></b><span style="color:var(--muted);font-size:13px">New WhatsApp guests are added automatically.</span>
        <span style="margin-left:auto" class="row">
          <button class="btn" onclick="crmAddCustomer()">＋ Add customer</button>
          <button class="btn ghost" onclick="crmImportOpen()">⬆ Import CSV</button>
          <button class="btn ghost" onclick="crmExport('csv')">⬇ Export CSV</button>
          <button class="btn ghost" onclick="crmExport('json')">⬇ Export JSON</button>
          <button class="btn ghost" onclick="crmSampleCsv()">Sample CSV</button>
        </span>
      </div>
      <p style="color:var(--muted);font-size:13px;margin:12px 0 0">💡 <b>Segments:</b> filter by tag or opt-in, then Export — that exports only the filtered segment.
      For offers/broadcasts, message only opted-in customers using an approved WhatsApp template.</p>
    </div>
    <div id="crmList"><div class="card empty">Loading customers…</div></div>`;
    let deb;
    document.getElementById('crmSearch').addEventListener('input',e=>{
      clearTimeout(deb); deb=setTimeout(()=>{CRM.q=e.target.value.trim();crmSaveState();crmLoad();},300);});
    document.getElementById('crmTag').addEventListener('input',e=>{
      clearTimeout(deb); deb=setTimeout(()=>{CRM.tag=e.target.value.trim();crmSaveState();crmLoad();},300);});
    const f=document.getElementById('crmFilter'); f.value=CRM.filter;
    f.onchange=()=>{CRM.filter=f.value;crmSaveState();crmLoad();};
    const so=document.getElementById('crmSort'); so.value=CRM.sort;
    so.onchange=()=>{CRM.sort=so.value;crmSaveState();crmLoad();};
  }
  if(CRM_ADMIN){
    const sel=document.getElementById('crmBiz');
    if(sel&&typeof businesses!=='undefined'){
      const cur=sel.value||document.getElementById('bizFilter').value||'';
      const opts=businesses.map(b=>`<option value="${b.id}">${esc(b.name)}</option>`).join('');
      if(sel.innerHTML!==opts){sel.innerHTML=opts; sel.value=cur||(businesses[0]?businesses[0].id:'');}
    }
  }
  crmLoad();
}
function crmModal(html){ let root=document.getElementById('modalRoot');
  if(!root){root=document.createElement('div');root.id='modalRoot';document.body.appendChild(root);}
  root.innerHTML=`<div class="overlay" onclick="if(event.target===this)crmCloseModal()">
    <div class="modal" role="dialog" aria-modal="true">${html}</div></div>`;
  const first=root.querySelector('input,select,textarea,button'); if(first)first.focus();
}
function crmCloseModal(){ const r=document.getElementById('modalRoot'); if(r)r.innerHTML=''; }
document.addEventListener('keydown',e=>{ if(e.key==='Escape'){crmCloseModal();crmCloseDrawer();} });
function crmCustomerForm(c){
  c=c||{};
  return `<div class="grid2">
    <div><label>WhatsApp number *</label><input id="cu_phone" value="${esc(c.phone||'')}" placeholder="9715… or 05… (UAE)" ${c.id?'readonly':''}>
      <small style="color:var(--muted)">Include country code. UAE local 05… numbers are converted automatically.</small></div>
    <div><label>Name</label><input id="cu_name" value="${esc(c.name||'')}" placeholder="Customer name"></div>
    <div><label>Email</label><input id="cu_email" type="email" value="${esc(c.email||'')}" placeholder="name@email.com"></div>
    <div><label>Tags (comma separated)</label><input id="cu_tags" value="${esc(c.tags||'')}" placeholder="regular, vip-table, allergy: nuts"></div>
    <div><label>Opt-in for offers</label><select id="cu_opt">
      <option value="unknown" ${c.opt_in==='unknown'||!c.opt_in?'selected':''}>Unknown</option>
      <option value="yes" ${c.opt_in==='yes'?'selected':''}>Yes — agreed</option>
      <option value="no" ${c.opt_in==='no'?'selected':''}>No — do not market</option></select></div>
    <div><label>VIP guest</label><select id="cu_vip"><option value="0" ${c.vip?'':'selected'}>No</option>
      <option value="1" ${c.vip?'selected':''}>⭐ Yes</option></select></div>
  </div>
  <label style="margin-top:12px">Notes</label><textarea id="cu_notes" rows="3" placeholder="Preferences, allergies, occasions…">${esc(c.notes||'')}</textarea>`;
}
function crmFormData(){ return {business_id:crmBizId(),
  phone:document.getElementById('cu_phone').value.trim(),
  name:document.getElementById('cu_name').value.trim(),
  email:document.getElementById('cu_email').value.trim(),
  tags:document.getElementById('cu_tags').value.trim(),
  notes:document.getElementById('cu_notes').value.trim(),
  opt_in:document.getElementById('cu_opt').value,
  vip:document.getElementById('cu_vip').value==='1'}; }
function crmAddCustomer(){
  if(CRM_ADMIN&&!crmBizId()){toast('Add a business first',true);return;}
  crmModal(`<h2>＋ Add customer</h2><p style="color:var(--muted)">Save a guest to your customer list. You can start a WhatsApp chat with them right away.</p>
    ${crmCustomerForm()}
    <div class="row" style="justify-content:flex-end;margin-top:18px">
      <button class="btn ghost" onclick="crmCloseModal()">Cancel</button>
      <button class="btn ghost" onclick="crmSaveCustomer(true)">Save &amp; start chat</button>
      <button class="btn" onclick="crmSaveCustomer(false)">Save customer</button></div>`);
}
async function crmSaveCustomer(startChat){
  const d=crmFormData();
  try{
    const r=await api(CRM_API+'/customers/create',{method:'POST',body:JSON.stringify(d)});
    crmCloseModal(); toast('Customer saved 👥'); crmLoad();
    if(startChat)crmOpenChat(r.customer.business_id,r.customer.phone);
  }catch(e){
    if(e.message&&e.message.includes('already exists'))toast(e.message+' — open them from the list.',true);
    else toast(e.message,true);
  }
}
async function crmDetail(bid,id){
  try{
    const q=CRM_ADMIN?`?business_id=${bid}&id=${id}`:`?id=${id}`;
    const c=await api(CRM_API+'/customers/detail'+q);
    CRM.detail=c;
    let drawer=document.getElementById('crmDrawer');
    if(!drawer){drawer=document.createElement('div');drawer.id='crmDrawer';document.body.appendChild(drawer);}
    drawer.innerHTML=`<div class="crm-drawer-bg" onclick="crmCloseDrawer()"></div>
    <aside class="crm-drawer" role="dialog" aria-label="Customer details">
      <div class="row" style="justify-content:space-between">
        <div class="row" style="flex-wrap:nowrap">${crmAvatar(c,52)}
          <div><b style="font-size:19px">${c.vip?'⭐ ':''}${esc(c.name||'Guest')}</b>
          <div style="color:var(--muted)">+${esc(c.phone)}${CRM_ADMIN&&c.business_name?' · '+esc(c.business_name):''}</div></div></div>
        <button class="btn ghost sm" onclick="crmCloseDrawer()" aria-label="Close">✕</button></div>
      <div class="row" style="margin:14px 0">
        <button class="btn" onclick="crmCloseDrawer();crmOpenChat(${c.business_id},'${c.phone}')">💬 Open chat</button>
        <button class="btn ghost" onclick="crmNewChat('${c.phone}')">＋ New chat / template</button>
        <button class="btn ghost" onclick="navigator.clipboard&&navigator.clipboard.writeText('+${c.phone}');toast('Number copied')">Copy number</button>
        <a class="btn ghost" style="text-decoration:none" target="_blank" rel="noopener" href="https://wa.me/${c.phone}">Open in WhatsApp</a>
      </div>
      <div class="kpis" style="grid-template-columns:repeat(3,1fr)">
        <div class="kpi"><div class="label">Messages</div><div class="value" style="font-size:24px">${c.msg_count}</div></div>
        <div class="kpi"><div class="label">Avg risk</div><div class="value" style="font-size:24px">${c.avg_risk}%</div></div>
        <div class="kpi"><div class="label">Max risk</div><div class="value" style="font-size:24px">${c.max_risk??'—'}${c.max_risk!=null?'%':''}</div></div>
      </div>
      <p style="color:var(--muted);font-size:13.5px">First seen ${fmtTime(c.first_seen)} · Last seen ${fmtTime(c.last_seen)} ·
        Source ${esc(c.source||'whatsapp')} · ${c.within_24h?'🟢 Inside 24h reply window':'🟡 Outside 24h window — use a template to restart'}
        ${c.last_issue?'<br>Latest issue: <b style="color:var(--text)">'+esc(c.last_issue)+'</b>':''}</p>
      <h3 style="margin:18px 0 10px">Edit customer</h3>
      ${crmCustomerForm(c)}
      <div class="row" style="justify-content:space-between;margin-top:16px">
        <button class="btn danger" onclick="crmDeleteCustomer(${c.business_id},${c.id})">Delete customer</button>
        <button class="btn" onclick="crmUpdateCustomer()">Save changes</button></div>
      <p style="color:var(--muted);font-size:12.5px">Deleting removes the CRM record only — chat history stays in your inbox.</p>
      <h3 style="margin:20px 0 10px">Recent timeline</h3>
      ${(c.timeline||[]).length?c.timeline.map(m=>`<div style="padding:9px 0;border-bottom:1px solid var(--line)">
        <span class="badge ${m.role==='user'?'blue':m.role==='manual'?'amber':''}">${m.role==='user'?'Guest':m.role==='manual'?'You':'AI'}</span>
        ${m.risk!=null?riskBadge(m.risk):''} <span style="color:var(--muted);font-size:12px">${fmtTime(m.created_at)}</span>
        <div style="margin-top:4px">${esc(m.text)}</div></div>`).join('')
        :'<div class="empty">No messages yet. Start the first chat above.</div>'}
    </aside>`;
    requestAnimationFrame(()=>drawer.classList.add('open'));
  }catch(e){toast(e.message,true);}
}
function crmCloseDrawer(){ const d=document.getElementById('crmDrawer');
  if(d){d.classList.remove('open'); setTimeout(()=>{if(!d.classList.contains('open'))d.innerHTML='';},260);} }
async function crmUpdateCustomer(){
  const d=crmFormData(); if(CRM.detail)d.business_id=CRM.detail.business_id;
  try{await api(CRM_API+'/customers/update',{method:'POST',body:JSON.stringify(d)});
    toast('Customer updated'); crmLoad(); crmCloseDrawer();
    if(typeof loadAll==='function')loadAll();
  }catch(e){toast(e.message,true);}
}
async function crmDeleteCustomer(bid,id){
  if(!confirm('Delete this customer from your list? Chat history will stay in the inbox.'))return;
  try{await api(CRM_API+'/customers/delete',{method:'POST',
      body:JSON.stringify({business_id:bid,id})});
    toast('Customer deleted'); crmCloseDrawer(); crmLoad();
  }catch(e){toast(e.message,true);}
}
function crmParseCsv(text){
  const rows=[]; let row=[],cur='',inQ=false;
  for(let i=0;i<text.length;i++){ const ch=text[i],nx=text[i+1];
    if(inQ){ if(ch==='"'&&nx==='"'){cur+='"';i++;} else if(ch==='"')inQ=false; else cur+=ch; }
    else if(ch==='"')inQ=true;
    else if(ch===','){row.push(cur);cur='';}
    else if(ch==='\n'||ch==='\r'){ if(ch==='\r'&&nx==='\n')i++;
      row.push(cur);cur=''; if(row.some(x=>x.trim()))rows.push(row); row=[]; }
    else cur+=ch;
  }
  row.push(cur); if(row.some(x=>x.trim()))rows.push(row);
  if(rows.length<2)return{rows:[],errors:['CSV needs a header row plus at least one customer']};
  const head=rows[0].map(h=>h.trim().toLowerCase().replace(/\s+/g,'_'));
  const alias={mobile:'phone',whatsapp:'phone',number:'phone',phone_number:'phone',
    customer_name:'name',full_name:'name','opt-in':'opt_in',optin:'opt_in'};
  const keys=head.map(h=>alias[h]||h);
  if(!keys.includes('phone'))return{rows:[],errors:['No phone column found. Use headers: name, phone, email, tags, notes']};
  const out=[],errors=[],seen=new Set();
  rows.slice(1,5001).forEach((r,idx)=>{
    const o={}; keys.forEach((k,i)=>o[k]=(r[i]||'').trim());
    const digits=(o.phone||'').replace(/\D/g,'');
    if(!digits){errors.push('Row '+(idx+2)+': missing phone');return;}
    if(seen.has(digits))errors.push('Row '+(idx+2)+': duplicate phone in file (will update, not duplicate)');
    seen.add(digits); out.push(o);
  });
  return{rows:out,errors};
}
function crmImportOpen(){
  if(CRM_ADMIN&&!crmBizId()){toast('Add a business first',true);return;}
  CRM.importRows=[];CRM.importErrors=[];
  crmModal(`<h2>⬆ Import customers</h2>
    <p style="color:var(--muted)">Upload a CSV with columns <code>name, phone, email, tags, notes, vip, opt_in</code>.
    Phone must include country code (UAE 05… also works). Existing numbers are updated, never duplicated. Max 5,000 rows.</p>
    <div class="row"><button class="btn ghost" onclick="crmSampleCsv()">⬇ Download sample CSV</button></div>
    <label style="margin-top:16px">Choose CSV file</label>
    <input id="crmCsvFile" type="file" accept=".csv,text/csv">
    <div id="crmImportPreview" style="margin-top:14px"></div>
    <div class="row" style="justify-content:flex-end;margin-top:18px">
      <button class="btn ghost" onclick="crmCloseModal()">Cancel</button>
      <button class="btn" id="crmImportBtn" disabled onclick="crmImportConfirm()">Import customers</button></div>`);
  document.getElementById('crmCsvFile').addEventListener('change',async e=>{
    const f=e.target.files[0]; if(!f)return;
    if(f.size>5*1024*1024){toast('CSV file is too large (max 5MB)',true);return;}
    const parsed=crmParseCsv(await f.text());
    CRM.importRows=parsed.rows; CRM.importErrors=parsed.errors;
    const prev=document.getElementById('crmImportPreview');
    prev.innerHTML=(parsed.errors.length?`<div class="warn" style="background:#3d2c0d;color:#fde68a;padding:11px 14px;border-radius:10px">
      ${parsed.errors.slice(0,8).map(esc).join('<br>')}${parsed.errors.length>8?'<br>…and more':''}</div>`:'')+
      (parsed.rows.length?`<p><b>${parsed.rows.length} customers ready to import.</b> Preview:</p>
      <div style="overflow:auto;max-height:240px"><table><tr><th>Name</th><th>Phone</th><th>Email</th><th>Tags</th></tr>
      ${parsed.rows.slice(0,20).map(r=>`<tr><td>${esc(r.name||'')}</td><td>+${esc((r.phone||'').replace(/\D/g,''))}</td>
        <td>${esc(r.email||'')}</td><td>${esc(r.tags||'')}</td></tr>`).join('')}</table></div>`:'');
    document.getElementById('crmImportBtn').disabled=!parsed.rows.length;
  });
}
async function crmImportConfirm(){
  const btn=document.getElementById('crmImportBtn'); btn.disabled=true; btn.textContent='Importing…';
  try{
    const r=await api(CRM_API+'/customers/import',{method:'POST',
      body:JSON.stringify({business_id:crmBizId(),rows:CRM.importRows})});
    crmCloseModal();
    toast(`Import done: ${r.created} new, ${r.updated} updated, ${r.skipped} skipped`);
    crmLoad();
  }catch(e){toast(e.message,true);btn.disabled=false;btn.textContent='Import customers';}
}
function crmDownload(name,content,type){
  const a=document.createElement('a');
  a.href=URL.createObjectURL(new Blob([content],{type})); a.download=name; a.click();
  setTimeout(()=>URL.revokeObjectURL(a.href),2000);
}
function crmSampleCsv(){
  crmDownload('servewisely-customers-sample.csv',
    'name,phone,email,tags,notes,vip,opt_in\nAhmed Khan,971501234567,ahmed@email.com,"regular, family table",Likes window seat,yes,yes\nSara Ali,971559876543,,"new guest",First visit,no,unknown\n',
    'text/csv');
}
async function crmExport(fmt){
  try{
    const headers=CRM_ADMIN?{'X-Admin-Password':(typeof PW!=='undefined'?PW:''),
      'Authorization':'Bearer '+(typeof ADMIN_TOKEN!=='undefined'?ADMIN_TOKEN:'')}
      :{'Authorization':'Bearer '+(typeof TOKEN!=='undefined'?TOKEN:'')};
    const r=await fetch(CRM_API+'/customers/export?format='+fmt+'&'+crmQuery(),{headers});
    if(!r.ok)throw new Error('Export failed (HTTP '+r.status+')');
    const blob=await r.blob();
    const a=document.createElement('a'); a.href=URL.createObjectURL(blob);
    a.download='servewisely-customers.'+fmt; a.click();
    setTimeout(()=>URL.revokeObjectURL(a.href),2000);
    toast('Customers exported ('+fmt.toUpperCase()+') — current filter/segment only');
  }catch(e){toast(e.message,true);}
}
function crmEnsureConv(bid,phone,name){
  if(typeof convs==='undefined')return;
  if(!convs.some(c=>c.business_id===bid&&c.guest_number===phone)){
    const biz=CRM_ADMIN&&typeof businesses!=='undefined'?businesses.find(b=>b.id===bid):null;
    convs.unshift({business_id:bid,business_name:biz?biz.name:(profile?profile.name:''),
      guest_number:phone,guest_name:name||'',last_text:'New customer — start the conversation',
      last_role:'',last_at:new Date().toISOString(),msg_count:0,latest_risk:null,
      max_risk:null,latest_issue:null,needs_attention:false,paused:false,unread:0,vip:false});
  }
}
function crmOpenChat(bid,phone){
  crmEnsureConv(bid,phone);
  if(CRM_ADMIN){ show('conversations'); openThread(bid,phone); }
  else { if(typeof page!=='undefined'&&page!=='inbox')show('inbox'); openGuest(phone); }
}
async function crmNewChat(prefillPhone){
  if(CRM_ADMIN&&!crmBizId()){toast('Add a business first',true);return;}
  let custs=CRM.list;
  if(!custs.length){ try{const d=await api(CRM_API+'/customers?'+crmQuery());custs=d.customers||[];}catch(_){} }
  crmModal(`<h2>＋ Start new chat</h2>
    <p style="color:var(--muted)">Pick an existing customer or enter a new WhatsApp number. New numbers are saved to your customer list automatically.</p>
    ${CRM_ADMIN?`<label>Business</label><select id="nc_biz">${(typeof businesses!=='undefined'?businesses:[]).map(b=>
      `<option value="${b.id}" ${b.id===crmBizId()?'selected':''}>${esc(b.name)}</option>`).join('')}</select>`:''}
    <label style="margin-top:12px">Existing customer</label>
    <input id="nc_search" list="nc_list" placeholder="Search name or number…" autocomplete="off">
    <datalist id="nc_list">${custs.map(c=>`<option value="${esc(c.phone)}">${esc(c.name||'Guest')} · +${esc(c.phone)}</option>`).join('')}</datalist>
    <div class="grid2" style="margin-top:12px">
      <div><label>WhatsApp number *</label><input id="nc_phone" value="${esc(prefillPhone||'')}" placeholder="9715… or 05… (UAE)"></div>
      <div><label>Name (optional)</label><input id="nc_name" placeholder="Customer name"></div>
    </div>
    <div id="nc_window" style="margin-top:14px"></div>
    <div class="row" style="justify-content:flex-end;margin-top:18px">
      <button class="btn ghost" onclick="crmCloseModal()">Cancel</button>
      <button class="btn" onclick="crmStartChat()">Start chat</button></div>`);
  const search=document.getElementById('nc_search');
  search.addEventListener('input',()=>{
    const v=search.value.trim();
    const c=custs.find(x=>x.phone===v||(x.name||'').toLowerCase()===v.toLowerCase());
    if(c){document.getElementById('nc_phone').value=c.phone;
      document.getElementById('nc_name').value=c.name||'';}
  });
  if(prefillPhone)document.getElementById('nc_phone').focus();
}
async function crmStartChat(){
  const bid=CRM_ADMIN?+(document.getElementById('nc_biz')||{}).value||crmBizId():crmBizId();
  const phone=document.getElementById('nc_phone').value.trim();
  const name=document.getElementById('nc_name').value.trim();
  if(!phone){toast('Enter the WhatsApp number',true);return;}
  try{
    const r=await api(CRM_API+'/start-chat',{method:'POST',
      body:JSON.stringify({business_id:bid,phone,name})});
    if(r.within_24h){
      crmCloseModal(); toast(r.created?'Customer saved — chat opened':'Chat opened');
      crmOpenChat(bid,r.guest);
    }else{
      document.getElementById('nc_window').innerHTML=`
      <div style="background:#3d2c0d;color:#fde68a;padding:13px 15px;border-radius:11px;line-height:1.55">
        <b>🟡 Outside the 24-hour window.</b> This guest has not messaged you in the last 24 hours
        ${r.has_history?'':' (or ever)'}, so WhatsApp may reject a normal free-text message.
        Send an approved <b>template message</b> first — when they reply, normal chat opens for 24 hours.</div>
      <div class="grid2" style="margin-top:12px">
        <div><label>Template name</label><input id="nc_template" value="hello_world"></div>
        <div><label>Language code</label><input id="nc_lang" value="en_US"></div>
      </div>
      <div class="row" style="margin-top:14px;justify-content:flex-end">
        <button class="btn ghost" onclick="crmCloseModal();crmOpenChat(${bid},'${r.guest}')">Open chat anyway</button>
        <button class="btn" onclick="crmSendTemplate(${bid},'${r.guest}')">Send template message</button></div>`;
      toast('Customer saved — template recommended');
    }
    crmLoad();
  }catch(e){toast(e.message,true);}
}
async function crmSendTemplate(bid,phone){
  const template=document.getElementById('nc_template').value.trim()||'hello_world';
  const language=document.getElementById('nc_lang').value.trim()||'en_US';
  try{
    const r=await api(CRM_API+'/template-send',{method:'POST',
      body:JSON.stringify({business_id:bid,phone,template,language})});
    crmCloseModal(); crmOpenChat(bid,phone);
    toast(r.ok?'Template sent on WhatsApp ✓':'Template failed: '+(r.error||'unknown'),!r.ok);
  }catch(e){toast(e.message,true);}
}
/* ---- logo + brand color ---- */
function crmLogoField(currentLogo,currentColor){
  return `<div class="row" style="align-items:flex-start">
    <div id="logoPreview">${currentLogo?`<img src="${currentLogo}" alt="Business logo" style="width:76px;height:76px;border-radius:16px;object-fit:cover;border:1px solid var(--line)">`
      :'<div style="width:76px;height:76px;border-radius:16px;background:var(--panel2);border:1px dashed var(--line);display:flex;align-items:center;justify-content:center;font-size:28px">🏪</div>'}</div>
    <div style="flex:1;min-width:220px">
      <label>Business logo</label>
      <input id="logoFile" type="file" accept="image/png,image/jpeg,image/webp,image/gif">
      <small style="color:var(--muted)">PNG/JPG/WEBP/GIF. We resize it automatically to 256px. Shown in your portal and business list.</small>
      <div class="row" style="margin-top:8px"><button type="button" class="btn ghost sm" onclick="crmRemoveLogo()">Remove logo</button></div>
      <input type="hidden" id="f_logo" value="">
      <label style="margin-top:12px">Brand color</label>
      <div class="row"><input id="f_brand_color" type="color" value="${esc(currentColor||'#14d3a2')}" style="width:64px;height:42px;padding:4px">
      <span style="color:var(--muted);font-size:13px">Accent color for your portal</span></div>
    </div></div>`;
}
function crmWireLogo(existing){
  const hidden=document.getElementById('f_logo'); if(hidden)hidden.value=existing||'';
  const file=document.getElementById('logoFile'); if(!file)return;
  file.addEventListener('change',()=>{
    const f=file.files[0]; if(!f)return;
    if(!/^image\/(png|jpeg|webp|gif)$/.test(f.type)){toast('Please choose a PNG, JPG, WEBP or GIF image',true);return;}
    if(f.size>8*1024*1024){toast('Image is too large (max 8MB before resize)',true);return;}
    const img=new Image();
    img.onload=()=>{
      const scale=Math.min(1,256/Math.max(img.width,img.height));
      const canvas=document.createElement('canvas');
      canvas.width=Math.max(1,Math.round(img.width*scale));
      canvas.height=Math.max(1,Math.round(img.height*scale));
      canvas.getContext('2d').drawImage(img,0,0,canvas.width,canvas.height);
      let url=canvas.toDataURL('image/png');
      if(url.length>270000)url=canvas.toDataURL('image/jpeg',0.85);
      if(url.length>270000){toast('Logo is still too large — try a simpler/smaller image',true);return;}
      document.getElementById('f_logo').value=url;
      document.getElementById('logoPreview').innerHTML=
        `<img src="${url}" alt="Business logo" style="width:76px;height:76px;border-radius:16px;object-fit:cover;border:1px solid var(--line)">`;
      toast('Logo ready — remember to save');
      URL.revokeObjectURL(img.src);
    };
    img.onerror=()=>toast('Could not read that image',true);
    img.src=URL.createObjectURL(f);
  });
}
function crmRemoveLogo(){
  const h=document.getElementById('f_logo'); if(h)h.value='';
  const p=document.getElementById('logoPreview');
  if(p)p.innerHTML='<div style="width:76px;height:76px;border-radius:16px;background:var(--panel2);border:1px dashed var(--line);display:flex;align-items:center;justify-content:center;font-size:28px">🏪</div>';
  toast('Logo will be removed when you save');
}
function crmApplyBrand(){
  if(CRM_ADMIN)return;
  const b=(typeof profile!=='undefined'&&profile)||null; if(!b)return;
  if(b.brand_color)document.documentElement.style.setProperty('--teal',b.brand_color);
  const head=document.querySelector('.bizhead');
  if(head){
    /* v34: initials/logo always derive from CURRENT business name —
       rename (GrandPa Chef Restaurant -> GC) and logo add/remove
       repaint live instead of keeping the seed initials (DR) forever. */
    let wrap=head.querySelector('.crm-biz-logo');
    if(!wrap){wrap=document.createElement('div');wrap.className='crm-biz-logo';
      wrap.style.cssText='margin-bottom:9px';head.insertBefore(wrap,head.firstChild);}
    const _sig=(b.logo||'')+'|'+(b.name||'')+'|'+(b.brand_color||'');
    if(wrap.dataset.brandSig!==_sig){wrap.dataset.brandSig=_sig;
      wrap.innerHTML=b.logo?`<img src="${b.logo}" alt="" style="width:54px;height:54px;border-radius:14px;object-fit:cover;border:1px solid var(--line)">`
        :crmBizAvatar(b,54);}
  }
}
/* ---- inject CSS ---- */
(function(){
  if(document.getElementById('crmCss'))return;
  const st=document.createElement('style'); st.id='crmCss'; st.textContent=`
  .crm-table-card{overflow:auto;padding:6px 14px}
  .crm-table{width:100%;border-collapse:collapse;min-width:760px}
  .crm-table td,.crm-table th{padding:11px 8px;border-bottom:1px solid var(--line);text-align:left;vertical-align:middle}
  .crm-table th{color:var(--muted);font-size:12px;text-transform:uppercase;letter-spacing:.05em}
  .crm-table tr:last-child td{border-bottom:0}
  .overlay{position:fixed;inset:0;background:rgba(4,8,18,.72);display:flex;align-items:flex-start;justify-content:center;padding:28px 14px;z-index:90;overflow:auto}
  .modal{background:var(--panel);border:1px solid var(--line);border-radius:18px;max-width:760px;width:100%;padding:24px;box-shadow:0 30px 80px rgba(0,0,0,.5)}
  .modal h2{margin:0 0 6px}
  #crmDrawer{position:fixed;inset:0;z-index:95;pointer-events:none}
  #crmDrawer .crm-drawer-bg{position:absolute;inset:0;background:rgba(4,8,18,.6);opacity:0;transition:opacity .25s}
  #crmDrawer .crm-drawer{position:absolute;top:0;right:0;bottom:0;width:min(560px,100vw);overflow:auto;
    background:var(--panel);border-left:1px solid var(--line);padding:22px;transform:translateX(105%);
    transition:transform .25s ease;box-shadow:-24px 0 60px rgba(0,0,0,.55)}
  #crmDrawer.open{pointer-events:auto}
  #crmDrawer.open .crm-drawer-bg{opacity:1}
  #crmDrawer.open .crm-drawer{transform:none}
  @media(max-width:820px){
    .crm-table{min-width:0} .crm-table thead{display:none}
    .crm-table,.crm-table tbody,.crm-table tr,.crm-table td{display:block;width:100%}
    .crm-table tr{border:1px solid var(--line);border-radius:13px;padding:10px 12px;margin:12px 0;background:var(--panel2)}
    .crm-table td{border:0;padding:6px 2px}
    .crm-table td:before{content:attr(data-label);display:block;color:var(--muted);
      font-size:11px;font-weight:750;text-transform:uppercase;letter-spacing:.05em;margin-bottom:3px}
    .crm-table td:first-child:before{display:none}
    #crmDrawer .crm-drawer{width:100vw;padding:18px 15px 90px}
    nav button{font-size:11px!important}
  }`;
  document.head.appendChild(st);
})();

/* ---- overview customer card ---- */
(function(){
  if(typeof renderOverview!=='function')return;
  const _ro=renderOverview;
  renderOverview=function(){ _ro();
    if(typeof stats==='undefined'||!stats||!stats.recent_customers)return;
    const host=CRM_ADMIN?document.getElementById('view-overview'):document.getElementById('page');
    if(!host)return;
    let card=document.getElementById('crmOverviewCard');
    if(!card){card=document.createElement('div');card.id='crmOverviewCard';card.className='card';host.appendChild(card);}
    const html='<h3>👥 Customers</h3><div class="row" style="margin-bottom:10px">'+
      '<span class="badge">'+(stats.customers_total||0)+' total</span>'+
      '<span class="badge blue">'+(stats.customers_new_week||0)+' new this week</span>'+
      '<span class="badge amber">⭐ '+(stats.customers_vip||0)+' VIP</span>'+
      '<span class="badge grey">'+(stats.customers_opted_in||0)+' opted in</span>'+
      ((stats.top_tags||[]).map(t=>'<button class="chip" onclick="crmSetTag(\''+esc(t.tag).replace(/'/g,"\\'")+'\');'+(CRM_ADMIN?"show('customers')":"show('customers')")+'">'+esc(t.tag)+' · '+t.count+'</button>').join(''))+
      '<button class="btn ghost sm" style="margin-left:auto" onclick="show(\'customers\')">Open customers</button></div>'+
      (stats.recent_customers.length?stats.recent_customers.map(c=>
        '<div class="guest" onclick="crmOpenChat('+c.business_id+',\''+c.phone+'\')">'+crmAvatar(c)+
        '<div class="meta"><div class="name">'+(c.vip?'⭐ ':'')+esc(c.name||'Guest')+' · +'+esc(c.phone)+'</div>'+
        '<div class="last">'+c.msg_count+' messages · last seen '+fmtTime(c.last_seen)+'</div></div></div>').join('')
        :'<div class="empty">No customers yet — new WhatsApp guests appear here automatically.</div>');
    if(card.dataset.sig!==html){card.dataset.sig=html;card.innerHTML=html;}
  };
})();

/* ---- hook profile/business forms + brand ---- */
(function(){
  if(!CRM_ADMIN&&typeof renderProfile==='function'){
    const _rp=renderProfile;
    renderProfile=function(){ _rp();
      const host=document.getElementById('page'); if(!host||document.getElementById('logoCard'))return;
      const b=(typeof profile!=='undefined'&&profile)||{};
      const card=document.createElement('div'); card.className='card'; card.id='logoCard';
      card.innerHTML=`<h3>Business logo &amp; brand</h3>
        <p style="color:var(--muted);margin-top:0">Your logo appears in this portal. Profile completeness includes your logo.</p>
        ${crmLogoField(b.logo,b.brand_color)}
        <div class="row" style="justify-content:flex-end;margin-top:16px">
          <button class="btn" onclick="crmSaveLogo()">Save logo &amp; color</button></div>`;
      host.insertBefore(card,host.children[1]||null);
      crmWireLogo(b.logo||'');
    };
    window.crmSaveLogo=async function(){
      try{
        await api('/portal/api/profile/update',{method:'POST',body:JSON.stringify({
          logo:document.getElementById('f_logo').value,
          brand_color:document.getElementById('f_brand_color').value})});
        toast('Logo & brand saved 🎨');
        const host=document.getElementById('page'); if(host)delete host.dataset.crmBuilt;
        if(typeof loadAll==='function')await loadAll();
        const old=document.querySelector('.crm-biz-logo'); if(old)old.remove();
        crmApplyBrand();
      }catch(e){toast(e.message,true);}
    };
    if(typeof loadAll==='function'){const _la=loadAll;
      loadAll=async function(){await _la();crmApplyBrand();};}
  }
  if(CRM_ADMIN&&typeof openBizModal==='function'){
    const _ob=openBizModal;
    openBizModal=function(id){ _ob(id);
      const b=id&&typeof businesses!=='undefined'?businesses.find(x=>x.id===id):{};
      const modal=document.querySelector('#modalRoot .modal'); if(!modal)return;
      const sec=document.createElement('div'); sec.className='section';
      sec.innerHTML='<h4>Logo &amp; brand</h4>'+crmLogoField(b&&b.logo,b&&b.brand_color);
      const actions=modal.querySelector('.row:last-child');
      modal.insertBefore(sec,actions);
      crmWireLogo((b&&b.logo)||'');
    };
  }
})();

</script></body></html>
"""


TEAM_OVERLAY = r"""<script>
/* ===== ServeWisely v12: Team, permissions, chat assignment ===== */
(function(){
"use strict";
const IS_ADMIN=!!document.querySelector('nav button[data-view]');
const BASE=IS_ADMIN?'/admin/api':'/portal/api';
const $=id=>document.getElementById(id);
const esc=s=>String(s==null?'':s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
let ME=null, TEAM=null, META=null, META_SIG='', ASSIGN_FILTER=localStorage.getItem('sw_assign_filter')||'all';
let INIT_TOKEN=null, BIZ_ID=null;
function token(){return localStorage.getItem(IS_ADMIN?'sw_admin_token':'sw_portal_token')||'';}
async function api(path,opts){
  opts=opts||{};opts.headers=Object.assign({'Content-Type':'application/json',
    'Authorization':'Bearer '+token()},opts.headers||{});
  if(IS_ADMIN&&localStorage.getItem('sw_pw'))opts.headers['X-Admin-Password']=localStorage.getItem('sw_pw');
  const r=await fetch(BASE+path,opts);let d={};try{d=await r.json();}catch(_){}
  if(!r.ok)throw new Error(d.error||('Error '+r.status));
  return d;
}
function toast2(m,bad){if(window.toast)toast(m,bad);else alert(m);}
function perms(){return ME&&ME.actor?ME.actor.permissions:(IS_ADMIN?null:[]);}
function can(p){const ps=perms();return !ps||ps.includes(p);}
function bizQS(){return IS_ADMIN&&BIZ_ID?('?business_id='+BIZ_ID):'';}
function bizBody(o){o=o||{};if(IS_ADMIN&&BIZ_ID)o.business_id=BIZ_ID;return o;}

/* ---------- styles ---------- */
const st=document.createElement('style');st.textContent=`
.bubble.event{align-self:center!important;background:rgba(56,189,248,.13)!important;
 border:1px solid rgba(56,189,248,.35);color:#bae6fd!important;font-size:12.5px;
 padding:6px 14px!important;border-radius:99px!important;max-width:92%;text-align:center}
.bubble.event small{display:inline;margin-left:8px;opacity:.75}
.bubble.note{align-self:flex-end;background:rgba(245,158,11,.16)!important;
 border:1px dashed rgba(245,158,11,.6);color:#fde68a!important}
.assign-bar{display:flex;flex-direction:column;gap:9px;padding:14px;margin:0 0 16px;
 border:1px solid rgba(56,189,248,.35);border-radius:14px;
 background:linear-gradient(160deg,rgba(56,189,248,.10),rgba(20,211,162,.05));font-size:13px}
.assign-bar h4{margin:0;font-size:14px}
.assign-bar select,.assign-bar input{width:100%;background:var(--panel2);color:var(--text);
 border:1px solid var(--line);border-radius:9px;padding:8px 9px;font:inherit;font-size:13px}
.assign-bar label{display:flex;flex-direction:column;gap:4px;color:var(--muted,#93a4c4);
 font-size:12px;font-weight:700}
.assign-grid{display:grid;grid-template-columns:1fr 1fr;gap:8px}
.assign-actions{display:grid;grid-template-columns:1fr 1fr;gap:8px}
.assign-actions .btn{width:100%;justify-content:center}
#assignHeadBtn{white-space:nowrap}
.ava{display:inline-flex;align-items:center;justify-content:center;width:22px;height:22px;
 border-radius:50%;color:#06281e;font-size:10px;font-weight:800;vertical-align:-6px;margin-right:5px}
.ava .dot{position:absolute}
.tagchip{display:inline-block;background:rgba(56,189,248,.15);border:1px solid rgba(56,189,248,.4);
 color:#bae6fd;border-radius:99px;padding:1px 8px;font-size:11px;font-weight:700;margin:2px 2px 0 0}
.tagchip.pri-urgent{background:rgba(239,68,68,.2);border-color:#ef4444;color:#fecaca}
.tagchip.pri-high{background:rgba(245,158,11,.2);border-color:#f59e0b;color:#fde68a}
.tagchip.resolved{background:rgba(20,211,162,.15);border-color:#14d3a2;color:#a7f3d0}
.perm-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(230px,1fr));gap:6px;margin:8px 0}
.perm-grid label{display:flex;gap:8px;align-items:center;background:var(--panel2);
 border:1px solid var(--line);border-radius:9px;padding:8px 10px;font-size:13px;cursor:pointer}
.team-card{background:var(--panel);border:1px solid var(--line);border-radius:14px;padding:16px;margin:0 0 12px}
.online-dot{display:inline-block;width:9px;height:9px;border-radius:50%;background:#22c55e;margin-right:5px}
.offline-dot{display:inline-block;width:9px;height:9px;border-radius:50%;background:#64748b;margin-right:5px}
@media(max-width:820px){.assign-bar{padding:12px}}`;
document.head.appendChild(st);

/* ---------- permission-aware nav (portal) ---------- */
const NAV_PERM={overview:'stats.view',inbox:'inbox.view',customers:'customers.view',
  alerts:'alerts.view',profile:'profile.view',password:null,team:'team.view'};
function applyNavPerms(){
  if(IS_ADMIN)return;
  let first=null;
  document.querySelectorAll('#nav button[data-page]').forEach(b=>{
    const p=NAV_PERM[b.dataset.page];
    const ok=!p||can(p);
    b.style.display=ok?'':'none';
    if(ok&&!first)first=b.dataset.page;
  });
  const cur=document.querySelector('#nav button.active');
  if(cur&&cur.style.display==='none'&&first&&window.show)show(first);
  const who=$('whoami');
  if(who&&ME&&ME.actor&&!who.dataset.teamDone){
    who.dataset.teamDone='1';
    who.textContent=(ME.actor.name&&ME.actor.name!==ME.actor.username)
      ? ME.actor.name+' · '+(ME.actor.role==='owner'?'Owner':ME.actor.role)
      : ((ME.actor.role==='owner')?'Owner account · ServeWisely':'Team account · ServeWisely');
  }
}

/* ---------- Team page ---------- */
function permCheckboxes(selected){
  const labels=(TEAM&&TEAM.permission_labels)||(ME&&ME.permission_labels)||{};
  return '<div class="perm-grid">'+Object.keys(labels).map(p=>
    '<label><input type="checkbox" class="perm-cb" value="'+p+'"'+
    (selected.includes(p)?' checked':'')+'> '+esc(labels[p])+
    ' <span style="opacity:.55;font-size:11px">'+p+'</span></label>').join('')+'</div>';
}
function readPerms(root){
  return [...root.querySelectorAll('.perm-cb:checked')].map(c=>c.value);
}
function memberCard(m){
  const labels=(TEAM&&TEAM.permission_labels)||{};
  const canList=m.permissions.map(p=>labels[p]||p);
  const cantList=Object.keys(labels).filter(p=>!m.permissions.includes(p))
    .map(p=>labels[p]||p);
  return '<div class="team-card" data-member="'+m.id+'">'+
   '<div style="display:flex;flex-wrap:wrap;gap:10px;align-items:center">'+
   '<span class="ava" style="background:'+esc(m.avatar_color||'#38bdf8')+';width:38px;height:38px;font-size:14px">'+esc(m.initials||'?')+'</span>'+
   '<div style="flex:1;min-width:180px"><b>'+esc(m.name)+'</b> '+
   (m.is_owner?'<span class="tagchip resolved">👑 Owner</span>':'<span class="tagchip">'+esc(m.role)+'</span>')+
   (m.is_active?'':' <span class="tagchip pri-urgent">Disabled</span>')+
   '<div style="opacity:.75;font-size:13px"><span class="'+(m.online?'online-dot':'offline-dot')+'"></span>@'+
   esc(m.username)+' · '+(m.online?'Online now':'Last login: '+esc(m.last_login||'never'))+
   ' · 📌 '+m.assigned_chats+' assigned chat(s)</div></div>'+
   (!m.is_owner&&can('team.manage')?
     '<button class="btn ghost sm" data-act="edit">✏️ Permissions</button>'+
     '<button class="btn ghost sm" data-act="reset">🔑 Reset password</button>'+
     '<button class="btn ghost sm" data-act="toggle">'+(m.is_active?'Disable':'Enable')+'</button>'+
     '<button class="btn ghost sm" data-act="delete">🗑 Delete</button>':'')+
   '</div>'+
   '<div style="margin-top:10px;font-size:13px"><b style="color:#6ee7b7">✅ Can access:</b> '+
   esc(canList.join(', ')||'Nothing')+'</div>'+
   '<div style="margin-top:4px;font-size:13px"><b style="color:#fca5a5">🚫 Cannot access:</b> '+
   esc(cantList.join(', ')||'Nothing — full access')+'</div>'+
   '<div class="member-edit hidden" style="margin-top:12px"></div></div>';
}
async function loadTeam(){
  const host=$('teamPage');if(!host)return;
  const _seq=window._navSeq||0;
  try{
    TEAM=await api('/team'+bizQS());
    if((window._navSeq||0)!==_seq||!document.getElementById('teamPage'))return;
  }catch(e){host.innerHTML='<div class="card"><b>Team</b><p>'+esc(e.message)+'</p>'+
    (IS_ADMIN?'<p>Select a business in the filter first, then open Team.</p>':'')+'</div>';return;}
  const presets=TEAM.role_presets||{};
  host.innerHTML=
   '<div class="card" style="margin-bottom:14px"><h3 style="margin:0 0 4px">👥 Team Members</h3>'+
   '<p style="opacity:.8;margin:0">Add staff, choose exactly what each person can and cannot access. '+
   'They log in at <b>/portal</b> with their own username & password.</p>'+
   '<div style="margin-top:12px;display:flex;gap:10px;flex-wrap:wrap;align-items:center">'+
   '<label>Auto-assign new chats: <select id="autoAssignSel">'+
   ['off','round_robin','owner'].map(m=>'<option value="'+m+'">'+
     ({off:'Off — manual assign',round_robin:'Round-robin to active agents',
       owner:'Assign to owner'})[m]+'</option>').join('')+'</select></label>'+
   '<span style="opacity:.7;font-size:13px">New guest chats are assigned automatically by this rule.</span></div></div>'+
   (can('team.manage')?
   '<div class="card" style="margin-bottom:14px"><h4 style="margin:0 0 10px">➕ Add team member</h4>'+
   '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:10px">'+
   '<input id="tm_name" placeholder="Full name (e.g. Ahmed Khan)">'+
   '<input id="tm_user" placeholder="Username (blank = auto)">'+
   '<select id="tm_role">'+Object.keys(presets).filter(r=>r!=='owner')
     .map(r=>'<option value="'+r+'">'+r[0].toUpperCase()+r.slice(1)+'</option>').join('')+'</select></div>'+
   '<div id="tm_perms">'+permCheckboxes(presets.agent||[])+'</div>'+
   '<button class="btn" id="tm_add">Add member & generate password</button>'+
   '<div id="tm_creds" style="margin-top:10px"></div></div>':'')+
   TEAM.members.map(memberCard).join('')+
   '<div class="card"><h4 style="margin:0 0 8px">🕘 Recent team activity</h4>'+
   ((TEAM.activity||[]).length?TEAM.activity.map(a=>
     '<div style="padding:6px 0;border-bottom:1px solid var(--line);font-size:13px">'+
     esc(a.detail||a.event_type)+' <span style="opacity:.6">· +'+esc(a.guest_number||'')+
     ' · '+esc(a.created_at||'')+'</span></div>').join('')
     :'<p style="opacity:.7">No assignment activity yet.</p>')+'</div>';
  const sel=$('autoAssignSel');
  if(sel){sel.value=(ME&&ME.business&&ME.business.auto_assign)||'off';
    sel.onchange=async()=>{try{await api('/team/auto-assign',{method:'POST',
      body:JSON.stringify(bizBody({auto_assign:sel.value}))});
      toast2('Auto-assign: '+sel.value);}catch(e){toast2(e.message,true);}};}
  const roleSel=$('tm_role');
  if(roleSel)roleSel.onchange=()=>{$('tm_perms').innerHTML=
    permCheckboxes((TEAM.role_presets||{})[roleSel.value]||[]);};
  const addBtn=$('tm_add');
  if(addBtn)addBtn.onclick=async()=>{
    try{
      const d=await api('/team/create',{method:'POST',body:JSON.stringify(bizBody({
        name:$('tm_name').value,username:$('tm_user').value,role:roleSel.value,
        permissions:readPerms($('tm_perms'))}))});
      $('tm_creds').innerHTML='<div class="card" style="border-color:#14d3a2">'+
        '<b>✅ Member created — share these once (password not shown again):</b><br>'+
        'Portal: <b>'+location.origin+'/portal</b><br>Username: <b>'+esc(d.username)+
        '</b><br>Password: <b>'+esc(d.password)+'</b> '+
        '<button class="btn ghost sm" onclick="navigator.clipboard&&navigator.clipboard.writeText(\''+
        esc(d.username)+' / '+esc(d.password)+'\');toast(\'Copied\')">Copy</button></div>';
      toast2('Team member added: '+d.name);
      setTimeout(loadTeam,4000);
    }catch(e){toast2(e.message,true);}
  };
  host.querySelectorAll('[data-member]').forEach(card=>{
    const id=+card.dataset.member;
    const m=TEAM.members.find(x=>x.id===id&&!x.is_owner);
    if(!m)return;
    card.querySelectorAll('button[data-act]').forEach(btn=>{
      btn.onclick=async()=>{
        const act=btn.dataset.act;
        try{
          if(act==='edit'){
            const box=card.querySelector('.member-edit');
            box.classList.toggle('hidden');
            if(!box.innerHTML){
              box.innerHTML='<label>Role <select class="me-role">'+
                Object.keys(TEAM.role_presets).filter(r=>r!=='owner').map(r=>
                '<option value="'+r+'"'+(m.role===r?' selected':'')+'>'+r+'</option>').join('')+
                '</select></label><div class="me-perms">'+permCheckboxes(m.permissions)+'</div>'+
                '<button class="btn sm me-save">Save permissions</button>';
              box.querySelector('.me-role').onchange=e=>{
                box.querySelector('.me-perms').innerHTML=
                  permCheckboxes(TEAM.role_presets[e.target.value]||[]);};
              box.querySelector('.me-save').onclick=async()=>{
                await api('/team/update',{method:'POST',body:JSON.stringify(bizBody({
                  id,name:m.name,role:box.querySelector('.me-role').value,
                  permissions:readPerms(box)}))});
                toast2('Permissions saved for '+m.name);loadTeam();};
            }
          }else if(act==='reset'){
            if(!confirm('Reset password for '+m.name+'? Their current login stops working.'))return;
            const d=await api('/team/reset-password',{method:'POST',
              body:JSON.stringify(bizBody({id}))});
            alert('New password for '+d.username+' (shown once):\n\n'+d.password+
              '\n\nPortal: '+location.origin+'/portal');
          }else if(act==='toggle'){
            await api('/team/toggle',{method:'POST',body:JSON.stringify(
              bizBody({id,is_active:!m.is_active}))});
            toast2(m.name+(m.is_active?' disabled':' enabled'));loadTeam();
          }else if(act==='delete'){
            if(!confirm('Delete team member '+m.name+'? Their assigned chats become unassigned.'))return;
            await api('/team/delete',{method:'POST',body:JSON.stringify(bizBody({id}))});
            toast2('Member deleted');loadTeam();
          }
        }catch(e){toast2(e.message,true);}
      };
    });
  });
}
function ensureTeamNav(){
  if(IS_ADMIN){
    const nav=document.querySelector('nav');
    if(nav&&!nav.querySelector('[data-view="team"]')){
      const b=document.createElement('button');b.dataset.view='team';
      b.textContent='👥 Team';
      b.onclick=()=>{const sel=$('bizFilter');BIZ_ID=sel&&sel.value?+sel.value:BIZ_ID;
        if(window.show)show('team');};
      const settings=nav.querySelector('[data-view="settings"]');
      nav.insertBefore(b,settings||null);
      const main=document.querySelector('main')||document.body;
      const sec=document.createElement('section');sec.id='view-team';
      sec.className='hidden';sec.innerHTML='<div id="teamPage"></div>';
      main.appendChild(sec);
    }
  }else{
    const nav=$('nav');
    if(nav&&!nav.querySelector('[data-page="team"]')){
      const b=document.createElement('button');b.dataset.page='team';
      b.textContent='👥 Team';
      b.onclick=()=>{if(window.show)show('team');};
      const pw=nav.querySelector('[data-page="password"]');
      nav.insertBefore(b,pw||null);
    }
  }
}

/* ---------- Inbox assignment bar + event pills ---------- */
function openGuest(){
  /* v20: selection is authoritative — no chat selected means NO
     assignment card, even if a stale guest sits in localStorage. */
  try{if(typeof current!=='undefined'){
    if(!current||!current.guest)return null;
    if(IS_ADMIN&&current.bid)BIZ_ID=current.bid;
    return current.guest;}}catch(_){}
  if(IS_ADMIN){try{const g=JSON.parse(localStorage.getItem('sw_admin_guest')||'null');
    if(g&&g.guest){BIZ_ID=g.bid||BIZ_ID;return g.guest;}}catch(_){}}
  else{const g=localStorage.getItem('sw_portal_guest');if(g)return g;}
  const head=document.querySelector('#threadCard');
  const m=head&&head.textContent.match(/\+?(\d{9,15})/);
  return m?m[1]:null;
}
function memberOptions(selected){
  const members=(META&&META.members)||(TEAM&&TEAM.members)||[];
  return '<option value="">— Unassigned —</option>'+members.map(m=>
    '<option value="'+esc(m.assignee_key)+'"'+(m.assignee_key===selected?' selected':'')+'>'+
    (m.online?'🟢 ':'⚪ ')+esc(m.name)+' ('+esc(m.role)+')</option>').join('');
}

function ensureAssignHost(){
  /* Assignment controls live in the RIGHT details column so the center
     chat column keeps maximum height for messages. */
  const card=$('threadCard');if(!card)return null;
  const layout=card.closest('.chat-layout,.chatwrap');
  let panel=$('guestDetailsCard');
  if(!panel){
    panel=document.createElement('div');panel.id='guestDetailsCard';
    panel.className='card';panel.innerHTML='<div id="rtGuestPanel"></div>';
    if(layout)layout.appendChild(panel);else return null;
    if(window.rtApplyDetails)rtApplyDetails();
  }else if(layout&&panel.parentElement!==layout)layout.appendChild(panel);
  return panel;
}
function openAssignPanel(){
  const panel=ensureAssignHost();if(!panel)return;
  let closed=localStorage.getItem('sw_details_open')==='0';
  try{closed=!RT.detailsOpen;}catch(_){}
  if(closed&&window.rtToggleDetails)rtToggleDetails();
  setTimeout(()=>{const bar=$('assignBar');
    if(bar)bar.scrollIntoView({behavior:'smooth',block:'start'});},80);
}
function ensureAssignHeadBtn(a){
  const card=$('threadCard');if(!card)return;
  let btn=$('assignHeadBtn');
  if(!btn){
    btn=document.createElement('button');btn.id='assignHeadBtn';
    btn.className='btn ghost sm';btn.title='Chat assignment';
    btn.onclick=openAssignPanel;
    const detailsBtn=card.querySelector('button[onclick*="rtToggleDetails"]');
    if(detailsBtn&&detailsBtn.parentElement)
      detailsBtn.parentElement.insertBefore(btn,detailsBtn);
    else{const head=card.querySelector('.row');if(head)head.appendChild(btn);}
  }
  /* v30: render the chip ONCE in its final form (avatar/initials +
     first name) and never touch it again unless the assignee actually
     changes. Previously this set '📌 D' every refreshMeta tick while
     the v23 decorator rewrote it to avatar+'demo-restaurant', so the
     tag morphed/flickered between the two forms forever. */
  const name=a&&a.assigned_name?a.assigned_name:'';
  const sig=(a&&a.assigned_key||'')+'|'+name+'|'+
    ((a&&a.assigned_avatar)?a.assigned_avatar.length:0)+'|'+
    ((a&&a.assigned_online)?1:0);
  btn.title=name?('Assigned to '+name+' — open assignment'):'Unassigned — open assignment';
  if(btn.dataset.assignSig===sig)return;
  btn.dataset.assignSig=sig;btn.dataset.sw23assign=sig;
  if(!name){btn.textContent='📌 Unassigned';return;}
  const initials=name.split(/\s+/).map(w=>w[0]).slice(0,2).join('').toUpperCase();
  const ava=(a&&a.assigned_avatar)
    ?'<span class="sw-ava" style="width:20px;height:20px;font-size:9px"><img src="'+esc(a.assigned_avatar)+'" alt=""></span>'
    :'<span class="sw-ava" style="width:20px;height:20px;font-size:9px;background:'+
      esc((a&&a.assigned_color)||'#0ea5a4')+'">'+esc(initials)+
      ((a&&a.assigned_online)?'<span class="sw-dot on"></span>':'')+'</span>';
  btn.innerHTML=ava+'<span>'+esc(name.split(/\s+/)[0])+'</span>';
}
async function refreshMeta(force){
  const guest=openGuest();const card=$('threadCard');
  if(!guest||!card)return;
  /* v21: never rebuild the assignment card while a dropdown is open or
     the user is typing in the right column — replacing/moving a
     <select> node closes its native dropdown instantly. Deferred
     updates flush on change/blur (see __swInteract) and on the next
     2.5s tick, since META_SIG is left unchanged here. */
  if(window.__swInteractBusy&&__swInteractBusy($('guestDetailsCard')))return;
  if(IS_ADMIN&&!BIZ_ID){const sel=$('bizFilter');if(sel&&sel.value)BIZ_ID=+sel.value;}
  let meta;
  try{meta=await api('/chat/meta?guest='+encodeURIComponent(guest)+
      (IS_ADMIN&&BIZ_ID?'&business_id='+BIZ_ID:''));}
  catch(_){return;}
  META=meta;
  /* v21: event count excluded — a new pill must not rebuild the
     assignment selects. Only assignment/members changes rebuild. */
  const sig=JSON.stringify([guest,meta.assignment,
    (meta.members||[]).map(m=>m.assignee_key+m.online).join(',')]);
  /* event pills into thread state (merge-only, signature-guarded) */
  if(window.RT&&RT.thread&&RT.thread.msgs){
    let changed=false;
    meta.events.forEach(ev=>{
      /* v21: 'replied' pills spam the thread; the bubble already
         carries the ↩️ author tag. Audit stays in activity feed. */
      if(ev.event_type==='replied')return;
      const id='ev'+ev.id;
      if(!RT.thread.msgs.has(id)){
        const icons={assigned:'📌',unassigned:'📌',joined:'👤',replied:'↩️',
          status_changed:'✅',priority_changed:'🚩',ai_paused:'⏸',ai_resumed:'▶️',note:'📝'};
        RT.thread.msgs.set(id,{id,role:'event',created_at:ev.created_at,
          _ts:new Date(ev.created_at).getTime(),
          text:(icons[ev.event_type]||'•')+' '+(ev.detail||ev.event_type)});
        changed=true;
      }
    });
    if(changed&&window.rtRenderThread)rtRenderThread();
  }
  if(sig===META_SIG&&!force&&$('assignBar')){
    const host0=ensureAssignHost();const bar0=$('assignBar');
    if(host0&&bar0&&bar0.parentElement!==host0)host0.insertBefore(bar0,host0.firstChild);
    ensureAssignHeadBtn(meta.assignment||{});
    if(!$('assignFilterBar'))decorateConvList();return;}
  META_SIG=sig;
  let bar=$('assignBar');
  const host=ensureAssignHost();
  if(!bar){bar=document.createElement('div');bar.id='assignBar';bar.className='assign-bar';}
  if(host&&bar.parentElement!==host)host.insertBefore(bar,host.firstChild);
  else if(!host&&bar.parentElement!==card)card.appendChild(bar);
  const a=meta.assignment||{};
  const meKey=ME&&ME.actor?ME.actor.key:(IS_ADMIN?'admin':null);
  ensureAssignHeadBtn(a);
  const _act=document.activeElement;
  const _actId=_act&&bar.contains(_act)?_act.id:null;
  const _actVal=_actId?_act.value:null;
  bar.innerHTML=
    '<h4>📌 Chat assignment</h4>'+
    '<div><b>Assigned:</b> '+(a.assigned_name?esc(a.assigned_name):'<i>Unassigned</i>')+
    (a.status==='resolved'?' <span class="tagchip resolved">✅ Resolved</span>':'')+
    ((a.priority==='urgent'||a.priority==='high')?
      ' <span class="tagchip pri-'+a.priority+'">'+a.priority.toUpperCase()+'</span>':'')+'</div>'+
    (can('inbox.assign')?'<label>Assign to<select id="assignSel" title="Assign chat">'+memberOptions(a.assigned_key)+'</select></label>':'')+
    '<div class="assign-grid">'+
    '<label>Status<select id="chatStatus">'+['open','pending','resolved'].map(s=>
      '<option value="'+s+'"'+(a.status===s?' selected':'')+'>'+s+'</option>').join('')+'</select></label>'+
    '<label>Priority<select id="chatPriority">'+['low','normal','high','urgent'].map(s=>
      '<option value="'+s+'"'+(a.priority===s?' selected':'')+'>'+s+'</option>').join('')+'</select></label></div>'+
    '<div class="assign-actions">'+
    '<button class="btn ghost sm" id="joinBtn">👤 Join chat</button>'+
    '<button class="btn ghost sm" id="noteBtn">📝 Internal note</button></div>';
  if(_actId){const _n=$(_actId);if(_n){if(_actVal!=null&&_n.value!==_actVal)_n.value=_actVal;
    try{_n.focus({preventScroll:true});}catch(_){}}}
  const sel=$('assignSel');
  if(sel)sel.onchange=async()=>{try{
      await api('/chat/assign',{method:'POST',body:JSON.stringify(
        bizBody({guest,assigned_key:sel.value||null}))});
      toast2(sel.value?'Chat assigned':'Chat unassigned');META_SIG='';refreshMeta(true);
    }catch(e){toast2(e.message,true);}};
  const join=$('joinBtn');
  if(join)join.onclick=async()=>{
    const assignMe=!a.assigned_key||confirm('Join this chat and assign it to you?');
    try{await api('/chat/join',{method:'POST',body:JSON.stringify(
        bizBody({guest,assign_to_me:assignMe}))});
      toast2('You joined the chat 👤');META_SIG='';refreshMeta(true);
    }catch(e){toast2(e.message,true);}};
  const statusSel=$('chatStatus'),priSel=$('chatPriority');
  /* v25: send ONLY the field that changed — sending both logged a
     phantom "Priority -> normal" pill on a status-only change */
  const sendField=async(field,value)=>{try{
      const body={guest};body[field]=value;
      await api('/chat/status',{method:'POST',body:JSON.stringify(bizBody(body))});
      META_SIG='';refreshMeta(true);
    }catch(e){toast2(e.message,true);}};
  if(statusSel)statusSel.onchange=()=>sendField('status',statusSel.value);
  if(priSel)priSel.onchange=()=>sendField('priority',priSel.value);
  const noteBtn=$('noteBtn');
  if(noteBtn)noteBtn.onclick=async()=>{
    const text=prompt('Internal note (only your team sees this, guest does NOT):');
    if(!text)return;
    try{await api('/chat/note',{method:'POST',body:JSON.stringify(bizBody({guest,text}))});
      toast2('Internal note added 📝');META_SIG='';refreshMeta(true);
      if(window.rtPollThread)rtPollThread(true);
    }catch(e){toast2(e.message,true);}};
  decorateConvList();
}
async function decorateConvList(){
  const list=$('convList');if(!list)return;
  let convs=[];
  try{convs=await api('/conversations'+bizQS());}catch(_){return;}
  if(!Array.isArray(convs))return;
  const byGuest={};convs.forEach(c=>{byGuest[c.guest_number]=c;});
  const meKey=ME&&ME.actor?ME.actor.key:(IS_ADMIN?'admin':null);
  /* v20: legacy assign filter bar retired — unified v16 filters own
     Mine/Unassigned/Status. Remove any leftover node. */
  const fb=$('assignFilterBar');if(fb)fb.remove();
  list.querySelectorAll(':scope > *').forEach(item=>{
    const m=item.textContent.match(/\+?(\d{9,15})/);if(!m)return;
    const c=byGuest[m[1]];if(!c)return;
    /* v20: visibility owned by unified filters only; tags only here. */
    const sig=(c.assigned_key||'')+c.chat_status+c.priority+(c.last_actor_name||'');
    let tag=item.querySelector('.assign-tag');
    if(!tag){tag=document.createElement('div');tag.className='assign-tag';
      tag.style.cssText='margin-top:4px';item.appendChild(tag);}
    if(tag.dataset.sig!==sig){
      tag.dataset.sig=sig;
      tag.innerHTML=(c.assigned_name?
          '<span class="tagchip">'+(c.assigned_avatar
            ?'<span class="sw-ava" style="width:18px;height:18px;font-size:8px"><img src="'+esc(c.assigned_avatar)+'" alt=""></span>'
            :'<span class="sw-ava" style="width:18px;height:18px;font-size:8px;background:'+
              esc(c.assigned_color||'#0ea5a4')+'">'+
              esc(c.assigned_name.split(/\s+/).map(w=>w[0]).slice(0,2).join('').toUpperCase())+'</span>')+
            ' '+esc(c.assigned_name)+'</span>':
          '<span class="tagchip" style="opacity:.65">Unassigned</span>')+
        (c.chat_status==='resolved'?'<span class="tagchip resolved">✅ Resolved</span>':'')+
        ((c.priority==='urgent'||c.priority==='high')?
          '<span class="tagchip pri-'+c.priority+'">'+c.priority+'</span>':'')+
        (c.last_actor_name?'<span class="tagchip">↩️ '+esc(c.last_actor_name)+'</span>':'');
    }
  });
}

/* ---------- init ---------- */
async function init(){
  const tok=token();if(!tok||tok===INIT_TOKEN)return;
  const shell=$('shell');
  if(shell&&shell.classList.contains('hidden'))return;
  INIT_TOKEN=tok;
  ensureTeamNav();
  if(!IS_ADMIN){
    try{ME=await api('/me');window.__swMe=ME;}catch(_){ME=null;window.__swMe=null;}
    applyNavPerms();
  }else{
    const sel=$('bizFilter');if(sel&&sel.value)BIZ_ID=+sel.value;
  }
  refreshMeta(true);
}
setInterval(()=>{init();
  if(token()&&token()===INIT_TOKEN){refreshMeta(false);
    /* Filter bar must exist whenever inbox list exists, even before
       any chat is opened or after inbox DOM rebuilds. */
    if($('convList'))decorateConvList();}
},2500);
document.addEventListener('click',()=>setTimeout(()=>refreshMeta(false),350));
window.__swTeam={loadTeam,refreshMeta,decorateConvList};
})();
</script>
"""

# ------------------------------------------------------------ v13 sync + UX overlay
V13_OVERLAY = r"""
<style>
.thread{background:radial-gradient(600px 300px at 20% 0%,rgba(20,211,162,.07),transparent 60%),radial-gradient(500px 260px at 90% 100%,rgba(56,189,248,.06),transparent 60%)}
.bubble{border-radius:16px!important;box-shadow:0 2px 10px rgba(0,0,0,.18);line-height:1.45;max-width:76%}
.bubble.user{border-bottom-left-radius:5px!important}
.bubble.assistant,.bubble.manual{border-bottom-right-radius:5px!important}
.bubble.risk-high{outline:1.5px solid rgba(245,158,11,.65)}
.bubble.risk-critical{outline:1.5px solid rgba(239,68,68,.8)}
.bubble.is-read small{color:#7dd3fc!important}
.bubble.event{background:transparent!important;box-shadow:none!important;float:none!important;clear:both;text-align:center;max-width:100%!important;margin:8px auto!important;padding:0!important}
.sys-pill{display:inline-block;background:rgba(148,163,184,.16);border:1px solid rgba(148,163,184,.25);color:var(--muted,#93a4c4);font-size:12px;padding:4px 12px;border-radius:999px}
.bubble.note{background:rgba(250,204,21,.12)!important;border:1px dashed rgba(250,204,21,.5)}
.date-sep{position:sticky;top:6px;z-index:3;width:fit-content;margin:10px auto;padding:3px 12px;border-radius:999px;background:rgba(15,23,42,.85);border:1px solid var(--line,#223254);font-size:12px;color:var(--muted,#93a4c4)}
mark.rt-hit{background:#facc15;color:#111;border-radius:3px;padding:0 1px}
.v13-bar{display:flex;gap:6px;flex-wrap:nowrap;overflow-x:auto;scrollbar-width:none;align-items:center;margin:5px 0;padding:0 2px}.v13-bar::-webkit-scrollbar{display:none}.v13-bar>*{flex:0 0 auto}.v13-bar input{flex:1 1 140px}
.v13-bar .chip{cursor:pointer}
.v13-bar .chip.on{background:var(--accent,#14d3a2);color:#04241b;font-weight:800}
#v13Emoji{position:absolute;bottom:64px;left:10px;z-index:60;background:var(--panel,#111a2e);border:1px solid var(--line,#223254);border-radius:14px;padding:10px;box-shadow:0 24px 60px rgba(0,0,0,.55);max-width:320px}
#v13Emoji button{font-size:20px;background:none;border:0;cursor:pointer;padding:4px;border-radius:8px}
#v13Emoji button:hover{background:rgba(148,163,184,.2)}
@media(max-width:820px){.bubble{max-width:88%}}
</style>
<script>
(function(){
"use strict";
var IS_ADMIN=!!document.querySelector('nav button[data-view]');
var API=IS_ADMIN?'/admin/api':'/portal/api';
var filter=localStorage.getItem('sw_v13_filter')||'active';
function $(id){return document.getElementById(id);}
function token(){return localStorage.getItem(IS_ADMIN?'sw_admin_token':'sw_portal_token')||'';}
function api(path,opts){opts=opts||{};opts.headers=Object.assign({'Content-Type':'application/json','Authorization':'Bearer '+token()},opts.headers||{});
  return fetch(path,opts).then(function(r){return r.json().catch(function(){return{};}).then(function(d){if(!r.ok)throw new Error(d.error||('HTTP '+r.status));return d;});});}
function openGuestNum(){
  try{ if(typeof current!=='undefined'){
    if(!current||!current.guest)return null;
    return{guest:current.guest,bid:current.bid};} }catch(_){}
  return null;}
function convOf(guest){try{return (typeof convs!=='undefined'?convs:[]).find(function(c){return c.guest_number===guest;})||{};}catch(_){return{};}}
function decorateComposer(){
  var box=$(IS_ADMIN?'manualText':'replyText'); if(!box||box.dataset.v13)return;
  box.dataset.v13='1';
  var wrap=box.parentElement; if(wrap)wrap.style.position='relative';
  var bar=document.createElement('div');bar.className='v13-bar';bar.id='v13ComposerBar';
  /* v21: emoji lives beside the real 📎 attachment button by the
     composer; no duplicate "coming soon" media icon up here. */
  bar.innerHTML='<input id="v13ThreadSearch" placeholder="🔎 Search in this chat…" style="flex:1;min-width:140px;padding:7px 10px;border-radius:10px">'+
    '<span id="v13Count" style="color:var(--muted,#93a4c4);font-size:12px"></span>'+
    '<span id="v13Window" style="font-size:12px"></span>'+
    '<button type="button" class="btn ghost sm" id="v13Pin" title="Pin chat">📌 Pin</button>'+
    '<button type="button" class="btn ghost sm" id="v13Archive" title="Archive chat">🗄️ Archive</button>';
  if(wrap&&wrap.parentElement)wrap.parentElement.insertBefore(bar,wrap);
  var count=$('v13Count');
  function upd(){var t=''+box.value.length+' / 4096';if(count&&count.textContent!==t)count.textContent=t;}
  box.addEventListener('input',upd);upd();
  var eb=$('v13EmojiBtn');
  if(eb)eb.onclick=function(){
    var old=$('v13Emoji'); if(old){old.remove();return;}
    var d=document.createElement('div');d.id='v13Emoji';
    d.innerHTML=['😊','😂','🙏','❤️','👍','🎉','⭐','🍽️','☕','🎂','✅','⏰','📍','💚','🔥','👋','😋','🥘','🍔','🍕'].map(function(e){
      return '<button type="button">'+e+'</button>';}).join('');
    (wrap||document.body).appendChild(d);
    d.querySelectorAll('button').forEach(function(b){b.onclick=function(){
      box.value+=b.textContent;box.focus();upd();d.remove();};});
  };
  var search=$('v13ThreadSearch');
  if(search)search.addEventListener('input',function(){
    var q=search.value.trim().toLowerCase();
    document.querySelectorAll('#thread .bubble[data-mid]').forEach(function(el){
      el.querySelectorAll('mark.rt-hit').forEach(function(m){m.replaceWith(m.textContent);});
      if(!q){el.style.opacity='';return;}
      var hit=el.textContent.toLowerCase().includes(q);
      el.style.opacity=hit?'':'0.35';
      if(hit){var node=el.childNodes[0];
        if(node&&node.nodeType===3){var i=node.textContent.toLowerCase().indexOf(q);
          if(i>=0){var r=document.createRange();r.setStart(node,i);r.setEnd(node,i+q.length);
            var mk=document.createElement('mark');mk.className='rt-hit';
            try{r.surroundContents(mk);}catch(_){}}}}
    });
  });
  function chatToggle(kind){
    var g=openGuestNum(); if(!g||!g.guest)return;
    var c=convOf(g.guest); var cur=kind==='pin'?!!c.pinned:!!c.archived;
    var body={guest:g.guest,value:!cur}; if(IS_ADMIN)body.business_id=g.bid||c.business_id;
    api(API+'/chat/'+kind,{method:'POST',body:JSON.stringify(body)}).then(function(r){
      var a=(r&&r.assignment)||{};
      c[kind==='pin'?'pinned':'archived']=!!a[kind==='pin'?'pinned':'archived'];
      lastListSig='';decorateList(true);
      if(window.__swFilters)window.__swFilters.refresh(true);
      if(window.toast)toast(!cur?(kind==='pin'?'Chat pinned 📌':'Chat archived 🗄️'):(kind==='pin'?'Chat unpinned':'Chat unarchived'));
    }).catch(function(e){if(window.toast)toast(e.message,true);});
  }
  var pin=$('v13Pin'),arc=$('v13Archive');
  if(pin)pin.onclick=function(){chatToggle('pin');};
  if(arc)arc.onclick=function(){chatToggle('archive');};
}
function tickWindow(){
  var el=$('v13Window'); if(!el)return;
  var meta=window.RT&&RT.syncMeta; var txt='';
  if(meta&&meta.last_guest_at){
    var exp=new Date(meta.last_guest_at).getTime()+24*3600*1000;
    var left=exp-Date.now();
    if(left>0){var h=Math.floor(left/3600000),m=Math.floor(left%3600000/60000);
      txt='🟢 24h window: '+h+'h '+m+'m left';}
    else txt='🔴 24h window closed — use a template';
  }
  if(el.textContent!==txt)el.textContent=txt;
  var g=openGuestNum(); var pin=$('v13Pin'),arc=$('v13Archive');
  if(g&&g.guest){var c=convOf(g.guest);
    if(pin){var pt=c.pinned?'📌 Unpin':'📌 Pin';if(pin.textContent!==pt)pin.textContent=pt;}
    if(arc){var at=c.archived?'🗄️ Unarchive':'🗄️ Archive';if(arc.textContent!==at)arc.textContent=at;}}
}
var lastListSig='';
function decorateList(force){
  var list=$('convList'); if(!list)return;
  var items=[].slice.call(list.querySelectorAll('.guest'));
  var sig=filter+'|'+items.map(function(e){return e.textContent.slice(0,60);}).join('~');
  if(!force&&sig===lastListSig)return; lastListSig=sig;
  /* v20: legacy Active/Pinned/Archived/All chips retired — the unified
     filter bar's View dropdown owns pin/archive filtering. */
  var legacy=$('v13Filters');if(legacy)legacy.remove();
  items.forEach(function(el){
    var m=el.textContent.match(/\+?(\d{9,15})/); if(!m)return;
    var c=convOf(m[1]);
    /* v20: visibility owned by unified filters only. */
    var _chip=el.querySelector('.pin-chip');
    if(c.pinned&&!_chip){
      var s=document.createElement('span');s.className='pin-chip';s.textContent=' 📌';
      var name=el.querySelector('.name')||el; name.appendChild(s);}
    else if(!c.pinned&&_chip){_chip.remove();} /* unpin must remove the icon */
  });
}
setInterval(function(){decorateComposer();decorateList(false);tickWindow();},1000);
document.addEventListener('keydown',function(e){
  if(e.key==='?'&&e.shiftKey&&!/INPUT|TEXTAREA/.test(document.activeElement.tagName)){
    if(window.toast)toast('Shortcuts: Enter send · Shift+Enter new line · / search · Esc close');}
});
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", TEAM_OVERLAY + V13_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", TEAM_OVERLAY + V13_OVERLAY + "</body>")


# ------------------------------------------------------------ v26 deterministic filter engine (was v16)
# One match() owns visibility, counts, hidden-box and summary chips.
V16_OVERLAY = r"""
<style>
#v16Filters{margin:0 0 10px;padding:10px;border:1px solid var(--line,#223254);border-radius:14px;background:rgba(20,211,162,.04)}
#v16Filters .row1{display:flex;gap:6px;flex-wrap:wrap;margin-bottom:8px}
#v16Filters .row2{display:flex;gap:6px;flex-wrap:wrap;align-items:center}
#v16Filters select{width:auto;padding:6px 8px;border-radius:9px;font-size:13px}
#v16Filters .chip{cursor:pointer}
#v16Filters .chip.on{background:var(--accent,#14d3a2);color:#04241b;font-weight:800}
#v16Filters .cnt{opacity:.75;font-size:11px;margin-left:3px}
#v16Empty{padding:22px 14px;text-align:center;color:var(--muted,#93a4c4);border:1px dashed var(--amber,#f59e0b);border-radius:14px;margin:10px 0}
#v16Filters .row2 select{flex:1 1 118px;min-width:0;max-width:100%}
#v16Filters .chip{flex:0 1 auto}
@media(max-width:560px){#v16Filters{padding:8px}#v16Filters .row2 select{flex:1 1 44%}}
#v16More{width:100%;margin-top:8px}
.pin-chip{font-size:13px}
</style>
<script>
(function(){
"use strict";
/* v27: strict filter semantics (Usama spec). Quick chip click resets
   dropdowns+search (pure filter); dropdown change resets quick chip
   to All (dropdowns may combine). Chip counts = pure click result.
   v26: ONE deterministic filter engine. match() below is the single
   source of truth for list visibility, chip counts, the hidden/empty
   box and the active-filter summary chips. Core renders ALL chats;
   this engine alone decides which items show. */
var IS_ADMIN=!!document.querySelector('nav button[data-view]');
var DEFAULTS={view:'active',quick:'all',status:'all',priority:'all',assignee:'all'};
var VALID={view:['active','pinned','archived','all'],
  quick:['all','needs','high','paused'],
  status:['all','open','pending','resolved'],
  priority:['all','urgent','high','normal','low'],
  assignee:['all','mine','unassigned']};
var F=Object.assign({},DEFAULTS);
try{Object.assign(F,JSON.parse(localStorage.getItem('sw_v16_filters')||'{}'));}catch(_){}
var expanded=false,lastSig='';
function $(id){return document.getElementById(id);}
function esc(s){return String(s==null?'':s).replace(/[&<>"]/g,function(c){
  return{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c];});}
function sanitize(){
  Object.keys(VALID).forEach(function(k){
    if(VALID[k].indexOf(F[k])<0)F[k]=DEFAULTS[k];});
  return F;
}
sanitize();
function save(){try{localStorage.setItem('sw_v16_filters',JSON.stringify(F));}catch(_){}}
function allConvs(){try{return (typeof convs!=='undefined'&&Array.isArray(convs))?convs:[];}catch(_){return[];}}
function meActor(){try{if(window.__swMe&&__swMe.actor)return __swMe.actor;}catch(_){}
  try{return (typeof ME!=='undefined'&&ME&&ME.actor)?ME.actor:null;}catch(_){return null;}}
function meKey(){var a=meActor();return a?a.key:(IS_ADMIN?'admin':null);}
/* ---- filter definitions (also shown as UI tooltips) ---- */
var DEFINITIONS={
  all:'All active chats — resets every filter',
  needs:'Last message is from the guest — no AI or team reply yet',
  high:'Only chats with latest risk above 60% (61%+)',
  paused:'AI paused for this guest, or business AI switched off',
  active:'Not archived',pinned:'Pinned chats (not archived)',
  archived:'Archived chats only',allviews:'Active + archived chats',
  mine:'Assigned to me',unassigned:'Nobody assigned yet'};
function needsReply(c){
  if(typeof c.needs_reply==='boolean')return c.needs_reply;
  if(typeof c.needs_attention==='boolean')return c.needs_attention;
  return c.last_role==='user';}
function highRisk(c){
  if(typeof c.high_risk==='boolean'&&c.risk==null&&c.latest_risk==null)
    return c.high_risk;
  var r=(c.risk!=null?c.risk:(c.latest_risk!=null?c.latest_risk:c.max_risk));
  return r!=null&&Number(r)>60;}
function aiPaused(c){return !!(c.ai_paused||c.paused||c.ai_off);}
function isMine(c){
  if(!c.assigned_key)return false;
  if(c.assigned_key===meKey())return true;
  var a=meActor();
  /* owner identity: any owner:* assignment is the owner's */
  if(a&&a.type==='owner'&&String(c.assigned_key).indexOf('owner:')===0)return true;
  return false;}
function searchText(){
  var q='';
  try{q=(typeof searchQ!=='undefined'&&searchQ)?String(searchQ):'';}catch(_){}
  if(!q){var inp=$(IS_ADMIN?'globalSearch':'search');
    if(inp&&inp.value)q=inp.value;}
  return q.trim().toLowerCase();}
function searchMatch(c,q){
  if(!q)return true;
  var hay=[c.guest_number,'+'+c.guest_number,c.guest_name,c.guest_wa_name,
    c.business_name,c.last_text,c.latest_issue,c.tags,c.assigned_name,
    c.chat_status,c.priority].join(' ').toLowerCase();
  return q.split(/\s+/).every(function(w){return hay.indexOf(w)>=0;});}
/* match(c) / match(c,'quick') ignore one dimension (for faceted counts)
   / match(c,{quick:'needs'}) test a hypothetical state. */
function match(c,ignore){
  sanitize();
  var f=F,pure=false;
  if(ignore&&typeof ignore==='object'){pure=!!ignore.__pure;
    f=Object.assign({},F,ignore);delete f.__pure;ignore=null;}
  if(ignore!=='view'){
    if(f.view==='active'&&c.archived)return false;
    if(f.view==='pinned'&&(!c.pinned||c.archived))return false;
    if(f.view==='archived'&&!c.archived)return false;}
  if(ignore!=='quick'){
    if(f.quick==='needs'&&!needsReply(c))return false;
    if(f.quick==='high'&&!highRisk(c))return false;
    if(f.quick==='paused'&&!aiPaused(c))return false;}
  if(ignore!=='status'&&f.status!=='all'&&(c.status||c.chat_status||'open')!==f.status)return false;
  if(ignore!=='priority'&&f.priority!=='all'&&(c.priority||'normal')!==f.priority)return false;
  if(ignore!=='assignee'){
    if(f.assignee==='mine'&&!isMine(c))return false;
    if(f.assignee==='unassigned'&&c.assigned_key)return false;}
  if(!pure&&ignore!=='search'&&!searchMatch(c,searchText()))return false;
  return true;}
function visible(){
  if(window.__swV28&&__swV28.visibleConvs)return __swV28.visibleConvs();
  return allConvs().filter(function(c){return match(c);});}
/* Pure counts (v27): chip count = chats that WILL show when clicked,
   because clicking resets dropdowns+search to defaults. */
function counts(){
  if(window.__swV28&&__swV28.counts)return __swV28.counts();
  var out={};
  ['all','needs','high','paused'].forEach(function(q){
    var pure=Object.assign({},DEFAULTS,{quick:q,__pure:true});
    out[q]=allConvs().filter(function(c){return match(c,pure);}).length;});
  return out;}
var LABELS={view:{pinned:'View: 📌 Pinned',archived:'View: 🗄️ Archived',all:'View: All views'},
  quick:{needs:'↩️ Needs reply',high:'🔴 High risk >60%',paused:'⏸ AI paused'},
  status:{open:'Status: Open',pending:'Status: Pending',resolved:'Status: Resolved'},
  priority:{urgent:'Priority: 🔴 Urgent',high:'Priority: 🟠 High',
    normal:'Priority: Normal',low:'Priority: Low'},
  assignee:{mine:'📌 Mine',unassigned:'Unassigned'}};
function activeFilters(){
  sanitize();var out=[];
  ['view','quick','status','priority','assignee'].forEach(function(k){
    if(F[k]!==DEFAULTS[k])out.push({key:k,value:F[k],
      label:(LABELS[k]&&LABELS[k][F[k]])||(k+': '+F[k])});});
  var q=searchText();
  if(q)out.push({key:'search',value:q,label:'Search: "'+q+'"'});
  return out;}
function clearSearch(){
  try{searchQ='';}catch(_){}
  ['search','globalSearch'].forEach(function(id){
    var el=$(id);if(el&&el.value)el.value='';});
  try{['sw_portal_search','sw_admin_search'].forEach(function(k){
    localStorage.removeItem(k);});}catch(_){}}
function reset(){
  Object.keys(DEFAULTS).forEach(function(k){F[k]=DEFAULTS[k];});
  expanded=false;clearSearch();save();refresh(true);}
function removeFilter(key){
  if(key==='search')clearSearch();
  else if(DEFAULTS.hasOwnProperty(key))F[key]=DEFAULTS[key];
  expanded=false;save();refresh(true);}
function buildBar(list){
  if($('v16Filters'))return;
  var bar=document.createElement('div');bar.id='v16Filters';
  bar.innerHTML=
   '<div class="row1" role="group" aria-label="Quick filters">'+
   [['all','All'],['needs','↩️ Needs reply'],['high','🔴 High risk >60%'],['paused','⏸ AI paused']]
     .map(function(x){return '<button type="button" class="chip" data-q="'+x[0]+
       '" title="'+esc(DEFINITIONS[x[0]])+'">'+x[1]+
       '<span class="cnt" data-cnt="'+x[0]+'"></span></button>';}).join('')+'</div>'+
   '<div class="row2">'+
   '<select id="v16View" aria-label="View" title="Active = only non-archived · Pinned · Archived · All views. Changing a dropdown resets the quick chip to All; dropdowns combine with each other.">'+
     '<option value="active">Active</option>'+
     '<option value="pinned">📌 Pinned</option><option value="archived">🗄️ Archived</option>'+
     '<option value="all">All views</option></select>'+
   '<select id="v16Status" aria-label="Status" title="Only chats with this status. Changing a dropdown resets the quick chip to All."><option value="all">Any status</option>'+
     '<option value="open">Open</option><option value="pending">Pending</option>'+
     '<option value="resolved">Resolved</option></select>'+
   '<select id="v16Priority" aria-label="Priority" title="Only chats with this priority. Changing a dropdown resets the quick chip to All."><option value="all">Any priority</option>'+
     '<option value="urgent">🔴 Urgent</option><option value="high">🟠 High</option>'+
     '<option value="normal">Normal</option><option value="low">Low</option></select>'+
   '<select id="v16Assignee" aria-label="Assignee" title="Mine = only chats assigned to me · Unassigned = nobody assigned. Changing a dropdown resets the quick chip to All.">'+
     '<option value="all">Anyone</option>'+
     '<option value="mine">📌 Mine</option><option value="unassigned">Unassigned</option></select>'+
   '<button type="button" class="btn ghost sm" id="v16Clear" title="Reset every filter">Clear filters</button>'+
   '<span id="v16Active" style="font-size:12px;color:var(--muted,#93a4c4)"></span></div>';
  list.parentElement.insertBefore(bar,list);
  bar.querySelectorAll('[data-q]').forEach(function(b){b.onclick=function(){
    if(b.dataset.q==='all'){reset();return;}
    /* v27 pure quick filter: reset dropdowns + search first */
    Object.keys(DEFAULTS).forEach(function(k){F[k]=DEFAULTS[k];});
    F.quick=b.dataset.q;expanded=false;clearSearch();save();refresh(true);};});
  [['v16View','view'],['v16Status','status'],['v16Priority','priority'],['v16Assignee','assignee']]
   .forEach(function(pair){var el=$(pair[0]);el.value=F[pair[1]];
     el.onchange=function(){F[pair[1]]=el.value;F.quick='all';expanded=false;save();refresh(true);};});
  $('v16Clear').onclick=function(){reset();};
}
function syncControls(){
  var bar=$('v16Filters');if(!bar)return;
  /* v21: don't touch filter selects while one is open/focused */
  if(window.__swInteractBusy&&__swInteractBusy(bar))return;
  sanitize();
  bar.querySelectorAll('[data-q]').forEach(function(b){
    b.classList.toggle('on',b.dataset.q===F.quick);});
  [['v16View',F.view],['v16Status',F.status],['v16Priority',F.priority],['v16Assignee',F.assignee]]
   .forEach(function(pair){var el=$(pair[0]);if(el&&el.value!==pair[1])el.value=pair[1];});
  var cnt=counts();
  bar.querySelectorAll('[data-cnt]').forEach(function(el){
    var t='('+cnt[el.dataset.cnt]+')';if(el.textContent!==t)el.textContent=t;});
  var act=activeFilters();
  var a=$('v16Active');
  var txt=act.length?('Filtering: '+act.map(function(x){return x.label;}).join(' · ')):'';
  if(a&&a.textContent!==txt)a.textContent=txt;
  paintSummary(act);
  var note=$('v27AiOffNote');
  var aiOff=allConvs().some(function(c){return c.ai_off;});
  if(aiOff&&!note){note=document.createElement('div');note.id='v27AiOffNote';
    note.style.cssText='font-size:12px;color:#fcd34d;margin-top:6px';
    note.textContent='⚠️ Business AI is switched off — every chat counts as AI paused.';
    bar.appendChild(note);}
  else if(!aiOff&&note)note.remove();
}
/* active-filter summary chips: visible even when Filters collapsed */
var lastSummarySig='';
function paintSummary(act){
  var bar=$('v16Filters');if(!bar)return;
  act=act||activeFilters();
  var sig=act.map(function(a){return a.key+'='+a.label;}).join('|');
  var host=$('v24Summary');
  if(!host){host=document.createElement('div');host.id='v24Summary';
    var row1=bar.querySelector('.row1');
    if(row1&&row1.nextSibling)bar.insertBefore(host,row1.nextSibling);
    else bar.appendChild(host);
    lastSummarySig='';}
  if(sig!==lastSummarySig){
    lastSummarySig=sig;
    host.innerHTML=act.length?
      '<span style="font-size:12px;color:var(--muted,#93a4c4);align-self:center">Active filters:</span>'+
      act.map(function(a){
        return '<span class="v24chip">'+esc(a.label)+
          '<button type="button" data-v26rm="'+a.key+'" title="Remove this filter" '+
          'aria-label="Remove filter '+esc(a.label)+'">×</button></span>';}).join('')+
      '<button type="button" class="btn ghost sm" data-v26clear="1">Show all chats</button>'
      :'';
    host.querySelectorAll('[data-v26rm]').forEach(function(b){
      b.onclick=function(){removeFilter(b.dataset.v26rm);};});
    var cb=host.querySelector('[data-v26clear]');
    if(cb)cb.onclick=function(){reset();};
  }
  var t=$('swFilterToggle');
  if(t){var want='⚙ Filters'+(act.length?' ('+act.length+' active)':'');
    if(t.textContent!==want)t.textContent=want;}
}
function convForItem(el){
  var guest=el.dataset?el.dataset.guest:null;
  var bid=el.dataset&&el.dataset.bid?+el.dataset.bid:null;
  if(!guest){
    var m=(el.getAttribute('onclick')||'')
      .match(/open(?:Thread|Guest)\((?:(\d+),)?'(\d+)'\)/);
    if(m){guest=m[2];bid=m[1]?+m[1]:null;}}
  if(!guest)return null;
  return allConvs().find(function(c){
    return String(c.guest_number)===String(guest)&&
      (bid==null||Number(c.business_id)===bid);})||null;}
function expectedShown(){
  if(window.__swV28&&__swV28.expectedShown)return __swV28.expectedShown();
  var n=visible().length;
  return expanded?n:Math.min(n,100);}
function refresh(force){
  if(window.__swV28){window.__swV28.onLegacyRefresh(force);return;}
  var list=$('convList');if(!list)return;
  ['riskFilter','assignFilterBar','v13Filters'].forEach(function(id){
    var el=$(id);if(el)el.style.display='none';});
  buildBar(list);syncControls();
  var cs=allConvs();
  if(!cs.length)return; /* data not loaded yet: leave cached DOM alone */
  var items=[].slice.call(list.querySelectorAll(':scope > .guest'));
  var sig=JSON.stringify(F)+'|'+searchText()+'|'+expanded+'|'+(meKey()||'')+'|'+
    cs.map(function(c){
      return [c.business_id,c.guest_number,c.last_id,c.pinned?1:0,c.archived?1:0,
        c.chat_status,c.priority,c.assigned_key||'',needsReply(c)?1:0,
        highRisk(c)?1:0,aiPaused(c)?1:0,c.unread||0,
        c.latest_risk==null?'':c.latest_risk].join(':');}).join('~');
  if(!force&&sig===lastSig&&items.length){
    /* skip only if DOM visibility already equals the filter result */
    var seen={},shown=0,ok=true;
    items.forEach(function(el){
      var c=convForItem(el),want=false;
      if(c){var k=c.business_id+':'+c.guest_number;
        if(!seen[k]){seen[k]=1;want=match(c);
          if(want){shown++;if(shown>100&&!expanded)want=false;}}}
      if((el.style.display!=='none')!==want)ok=false;});
    if(ok)return;
  }
  lastSig=sig;
  var seen2={},shown2=0,matched=0;
  items.forEach(function(el){
    var c=convForItem(el);
    var chip=el.querySelector('.pin-chip');
    if(c&&c.pinned&&!chip){
      chip=document.createElement('span');chip.className='pin-chip';chip.textContent=' 📌';
      chip.title='Pinned chat';
      (el.querySelector('.name')||el).appendChild(chip);}
    else if((!c||!c.pinned)&&chip){chip.remove();}
    /* stale/duplicate DOM items never bypass the filter */
    var show=false;
    if(c){var k=c.business_id+':'+c.guest_number;
      if(!seen2[k]){seen2[k]=1;show=match(c);}}
    if(show){matched++;shown2++;
      if(!expanded&&shown2>100)show=false;}
    var disp=show?'':'none';
    if(el.style.display!==disp)el.style.display=disp;
  });
  /* hidden/empty box: same match() result, only when nothing shows */
  var empty=$('v16Empty'),act=activeFilters();
  if(matched===0){
    if(!empty){empty=document.createElement('div');empty.id='v16Empty';
      list.parentElement.insertBefore(empty,list.nextSibling);}
    var names=act.map(function(a){return a.label;}).join(' · ')||
      'Active view (archived chats are hidden)';
    var html='<div style="font-size:26px">💬</div>'+
      '<b>No chats available</b>'+
      '<div style="margin:6px 0 4px">No chats match: '+esc(names)+'</div>'+
      '<div style="margin:0 0 10px;font-size:12px">'+cs.length+' guest chat'+
      (cs.length===1?' exists':'s exist')+' outside this filter.</div>'+
      '<button type="button" class="btn sm" id="v16ShowAll">Show all chats</button>';
    if(empty.innerHTML!==html){empty.innerHTML=html;
      var sb=$('v16ShowAll');if(sb)sb.onclick=function(){reset();};}
    empty.style.display='';
    var core=list.querySelector(':scope > .empty');
    if(core)core.style.display='none';
  }else if(empty)empty.style.display='none';
  var legacy=$('v24Empty');if(legacy)legacy.style.display='none';
  var more=$('v16More');
  if(matched>100&&!expanded){
    if(!more){more=document.createElement('button');more.id='v16More';
      more.className='btn ghost sm';list.parentElement.appendChild(more);
      more.onclick=function(){expanded=true;refresh(true);};}
    var mt='Show all '+matched+' chats (showing first 100 for speed)';
    if(more.textContent!==mt)more.textContent=mt;
    more.style.display='';
  }else if(more)more.style.display='none';
}
window.__swFilters={refresh:refresh,get state(){return F;},
  match:match,needsReply:needsReply,highRisk:highRisk,aiPaused:aiPaused,
  counts:counts,visible:visible,visibleCount:function(){return visible().length;},
  expectedShown:expectedShown,activeFilters:activeFilters,
  reset:reset,removeFilter:removeFilter,definitions:DEFINITIONS,strict:true,
  ownsEmpty:true,ownsSummary:true,buildBar:buildBar,syncControls:syncControls,
  serverSide:function(){return !!window.__swV28;},
  setState:function(patch){Object.assign(F,patch||{});sanitize();
    expanded=false;save();refresh(true);}};
/* debounce global search for speed; typing also filters the list live */
try{
  if(typeof onSearch==='function'&&!window.__swSearchDebounced){
    window.__swSearchDebounced=true;
    var _os=onSearch,_t=null;
    onSearch=function(){clearTimeout(_t);_t=setTimeout(function(){
      _os();refresh(true);},160);};
  }
}catch(_){}
document.addEventListener('input',function(e){
  if(e.target&&e.target.id===(IS_ADMIN?'globalSearch':'search'))
    setTimeout(function(){refresh(false);},60);});
setInterval(function(){refresh(false);},500);
refresh(false);
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V16_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V16_OVERLAY + "</body>")

V17_OVERLAY = r"""<style>
/* v17 taller chat */
main{padding-top:12px!important}
.topbar{margin-bottom:10px!important}.topbar h1{font-size:20px!important}.topbar .sub{display:block!important}
.chat-layout,.chatwrap{height:calc(100dvh - 112px)!important;min-height:520px}
body.sw-fullscreen main{position:fixed;inset:0;z-index:90;background:var(--bg,#0b1220);max-width:none!important;padding:8px!important;overflow:auto}
body.sw-fullscreen .chat-layout,body.sw-fullscreen .chatwrap{height:calc(100dvh - 64px)!important}
body.sw-fullscreen aside{display:none}
#v16Filters.sw-collapsed .row2{display:none}
.thread{padding:10px 14px!important}
#threadCard textarea,#manualText{max-height:72px!important}
.quick{padding-top:3px!important}
@media(max-width:820px){.chat-layout,.chatwrap{height:auto!important}
 #threadCard{height:calc(100dvh - 150px)!important;min-height:420px}
 body.sw-fullscreen #threadCard{height:calc(100dvh - 110px)!important}}
.sw-media{margin:4px 0 6px}.sw-media img,.sw-media video{max-width:min(340px,100%);max-height:320px;border-radius:12px;display:block;cursor:zoom-in}
.sw-media audio{width:min(300px,100%)}
.sw-doc{display:inline-flex;gap:8px;align-items:center;background:rgba(148,163,184,.16);padding:9px 12px;border-radius:11px;color:inherit;text-decoration:none;font-weight:700}
#swAttachBar{display:flex;gap:8px;align-items:center;margin:6px 16px;padding:8px 10px;border:1px dashed var(--line,#223254);border-radius:12px;background:rgba(20,211,162,.06)}
#swAttachBar img{width:52px;height:52px;object-fit:cover;border-radius:9px}
#swSearchBox{position:fixed;top:64px;right:18px;z-index:200;width:min(480px,95vw);max-height:72vh;overflow:auto;background:var(--panel,#111a2e);border:1px solid var(--line,#223254);border-radius:16px;padding:10px;box-shadow:0 28px 70px rgba(0,0,0,.6)}
#swSearchBox h4{margin:10px 8px 5px;font-size:12px;text-transform:uppercase;letter-spacing:.07em;color:var(--muted,#93a4c4)}
.sw-hit{padding:9px 10px;border-radius:11px;cursor:pointer}
.sw-hit:hover,.sw-hit.sel{background:rgba(20,211,162,.13)}
.sw-hit .t{font-weight:700}.sw-hit .s{color:var(--muted,#93a4c4);font-size:13px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.bubble.sw-flash{outline:3px solid #facc15!important;transition:outline .3s}
</style>
<script>
(function(){
"use strict";
var IS_ADMIN=!!document.querySelector('nav button[data-view]');
var API=IS_ADMIN?'/admin/api':'/portal/api';
function $(id){return document.getElementById(id);}
function esc(s){return String(s==null?'':s).replace(/[&<>"]/g,function(c){return{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c];});}
function token(){try{return window.rtAdapter?window.rtAdapter.token():'';}catch(_){return '';}}
function authH(){try{return window.rtAdapter?window.rtAdapter.authHeaders():{};}catch(_){return {};}}
function api(path,opts){opts=opts||{};opts.headers=Object.assign({'Content-Type':'application/json'},authH(),opts.headers||{});
 return fetch(path,opts).then(function(r){return r.json().catch(function(){return{};}).then(function(d){
  if(!r.ok)throw new Error(d.error||('HTTP '+r.status));return d;});});}
function cur(){try{return (typeof current!=='undefined')?current:null;}catch(_){return null;}}
function curBid(){var c=cur();if(c&&c.bid!=null)return c.bid;
 try{return (typeof MY_BID!=='undefined')?MY_BID:null;}catch(_){return null;}}
function say(m,err){if(window.toast)toast(m,err);}

/* ---------- pause/resume state: one sync function, optimistic + rollback ---------- */
function pauseBtns(){return [$('pauseBtn'),$('pauseBtnP')].filter(Boolean);}
function syncPauseUI(){
 var c=cur();if(!c)return;
 var paused=!!c.paused;
 pauseBtns().forEach(function(b){
   var label=paused?'▶ Resume AI':'⏸ Pause AI & take over';
   if(b.textContent.trim()!==label)b.textContent=label;
   b.classList.toggle('danger',!paused);
   b.disabled=false;
   b.title=paused?'AI is paused for this guest — Radar still monitoring. Tap to resume AI replies.'
                 :'Pause AI replies for this guest and take over manually. Radar keeps monitoring.';
 });
 var badge=$('thPaused');
 if(badge){var h=paused?'<span class="badge off">⏸ AI paused — human takeover</span>'
                       :'<span class="badge">AI active</span>';
   if(badge.innerHTML!==h)badge.innerHTML=h;}
}
window.__swSyncPause=syncPauseUI;
var _pauseBusy=false;
window.togglePause=async function(){
 var c=cur();if(!c||_pauseBusy)return;
 var target=!c.paused, prev=c.paused;
 _pauseBusy=true;
 c.paused=target;syncPauseUI(); /* optimistic: button flips instantly */
 if(window.RT&&typeof rtPauseNote==='function')rtPauseNote(target);
 try{
   var body={guest:c.guest};if(IS_ADMIN)body.business_id=curBid();
   var r=await api(API+(target?'/pause':'/resume'),{method:'POST',body:JSON.stringify(body)});
   c.paused=!!r.paused;syncPauseUI();
   if(window.RT&&typeof rtPauseNote==='function')rtPauseNote(c.paused);
   say(c.paused?'⏸ AI paused — you have taken over. Radar still monitoring.'
               :'▶ AI resumed for this guest');
   if(window.rtAdapter)window.rtAdapter.softRefresh();
 }catch(e){
   c.paused=prev;syncPauseUI();
   if(window.RT&&typeof rtPauseNote==='function')rtPauseNote(prev);
   say('Could not '+(target?'pause':'resume')+' AI: '+e.message,true);
 }finally{_pauseBusy=false;syncPauseUI();}
};
/* keep button truthful from conv data / other viewers / auto-pause */
setInterval(function(){
 var c=cur();if(!c)return;
 try{var list=(typeof convs!=='undefined')?convs:[];
   var row=list.find(function(x){return x.guest_number===c.guest&&
     (curBid()==null||x.business_id===curBid());});
   if(row&&typeof row.paused==='boolean'&&row.paused!==c.paused&&!_pauseBusy){
     c.paused=row.paused;
     if(window.RT&&typeof rtPauseNote==='function')rtPauseNote(c.paused);
   }}catch(_){}
 syncPauseUI();
},900);

/* ---------- fullscreen + collapsible filters (more chat height) ---------- */
function ensureChrome(){
 var bar=$('rtBar');
 if(bar&&!$('swFsBtn')){
   var b=document.createElement('button');b.id='swFsBtn';b.className='btn ghost sm';
   b.textContent='⛶ Fullscreen chat';b.title='Expand inbox to full screen';
   b.onclick=function(){document.body.classList.toggle('sw-fullscreen');
     b.textContent=document.body.classList.contains('sw-fullscreen')?'⛶ Exit fullscreen':'⛶ Fullscreen chat';};
   bar.appendChild(b);
 }
 var f=$('v16Filters');
 if(f&&!$('swFilterToggle')){
   var t=document.createElement('button');t.id='swFilterToggle';
   t.className='btn ghost sm';t.textContent='⚙ Filters';
   t.title='Show/hide status, priority and assignee filters';
   t.onclick=function(){f.classList.toggle('sw-collapsed');
     t.setAttribute('aria-expanded',f.classList.contains('sw-collapsed')?'false':'true');
     try{sessionStorage.setItem('sw_filters_open',f.classList.contains('sw-collapsed')?'0':'1');}catch(_){}};
   var row=f.querySelector('.row1');if(row)row.appendChild(t);
   /* v29: dropdowns hidden by default; only an explicit open in this
      session keeps them expanded. Quick chips + active summary stay. */
   try{if(sessionStorage.getItem('sw_filters_open')!=='1')f.classList.add('sw-collapsed');
     t.setAttribute('aria-expanded',f.classList.contains('sw-collapsed')?'false':'true');}catch(_){f.classList.add('sw-collapsed');}
 }
}

/* ---------- attachments: picker, drag-drop, paste, preview, send ---------- */
var pendingFile=null;
function composer(){return $(IS_ADMIN?'manualText':'replyText');}
function fmtSize(n){return n>1048576?(n/1048576).toFixed(1)+'MB':Math.max(1,Math.round(n/1024))+'KB';}
function validateFile(file){
 var lim={'image/':5,'audio/':16,'video/':16};
 var max=25;
 Object.keys(lim).forEach(function(k){if(file.type.indexOf(k)===0)max=lim[k];});
 if(file.size>max*1048576)return 'File too large for WhatsApp: '+fmtSize(file.size)+' (max '+max+'MB for this type)';
 if(!/^(image\/(jpeg|png|webp)|audio\/|video\/(mp4|3gpp)|application\/(pdf|msword|vnd\.|ms-)|text\/(plain|csv))/.test(file.type||''))
   return 'File type not supported by WhatsApp ('+(file.type||file.name)+'). Use image, PDF/Word/Excel/text, audio or MP4 video.';
 return '';
}
function showPreview(file){
 pendingFile=file;
 var box=composer();if(!box)return;
 var old=$('swAttachBar');if(old)old.remove();
 var bar=document.createElement('div');bar.id='swAttachBar';
 var icon=file.type.indexOf('image/')===0?'🖼️':file.type.indexOf('audio/')===0?'🎤':
          file.type.indexOf('video/')===0?'🎬':'📄';
 bar.innerHTML=(file.type.indexOf('image/')===0?'<img alt="">':'<span style="font-size:26px">'+icon+'</span>')+
  '<span style="flex:1;min-width:0"><b>'+esc(file.name)+'</b><br><small style="color:var(--muted,#93a4c4)">'+
  esc(file.type||'file')+' · '+fmtSize(file.size)+' — caption = message box text (optional)</small></span>'+
  '<button type="button" class="btn sm" id="swAttachSend">Send attachment</button>'+
  '<button type="button" class="btn ghost sm" id="swAttachCancel">✕</button>';
 var wrap=box.closest('.row')||box.parentElement;
 wrap.parentElement.insertBefore(bar,wrap);
 if(file.type.indexOf('image/')===0){
   var img=bar.querySelector('img');img.src=URL.createObjectURL(file);}
 $('swAttachCancel').onclick=function(){pendingFile=null;bar.remove();};
 $('swAttachSend').onclick=sendAttachment;
}
async function sendAttachment(){
 var file=pendingFile,c=cur(),box=composer();
 if(!file||!c)return;
 var btn=$('swAttachSend');btn.disabled=true;btn.textContent='Uploading…';
 try{
   var buf=await file.arrayBuffer();
   var bytes=new Uint8Array(buf),bin='';
   for(var i=0;i<bytes.length;i+=32768)
     bin+=String.fromCharCode.apply(null,bytes.subarray(i,i+32768));
   var body={guest:c.guest,filename:file.name,mime:file.type||'application/octet-stream',
             caption:box?box.value.trim():'',data_base64:btoa(bin)};
   if(IS_ADMIN)body.business_id=curBid();
   var r=await api(API+'/attachment',{method:'POST',body:JSON.stringify(body)});
   pendingFile=null;var bar=$('swAttachBar');if(bar)bar.remove();
   if(box)box.value='';
   if(typeof r.paused==='boolean'){c.paused=r.paused;syncPauseUI();
     if(window.RT&&typeof rtPauseNote==='function')rtPauseNote(r.paused);}
   if(r.status==='sent')say('Attachment sent on WhatsApp ✓✓'+(r.paused?' · AI paused, you took over':''));
   else say('Attachment delivery failed: '+(r.error||'unknown error')+' — use Retry on the bubble',true);
   if(window.rtAdapter){window.rtAdapter.softRefresh();}
   if(typeof rtPollThread==='function')rtPollThread(true);
 }catch(e){btn.disabled=false;btn.textContent='Send attachment';
   say('Attachment failed: '+e.message,true);}
}
function pickFile(file){
 if(!file)return;
 var err=validateFile(file);
 if(err){say(err,true);return;}
 showPreview(file);
}
function ensureAttach(){
 var box=composer();if(!box||box.dataset.swAttach)return;
 box.dataset.swAttach='1';
 var btns=[].slice.call(document.querySelectorAll('#threadCard button'));
 var btn=btns.find(function(b){return b.textContent.trim()==='📎';});
 if(!btn){
   btn=document.createElement('button');btn.type='button';
   btn.className='btn ghost sm';btn.textContent='📎';
   var wrap=box.closest('.row')||box.parentElement;
   if(wrap)wrap.insertBefore(btn,box);
 }
 btn.disabled=false;btn.title='Attach image, document, audio or video';
 btn.onclick=function(){
   var inp=document.createElement('input');inp.type='file';
   inp.accept='image/jpeg,image/png,image/webp,audio/*,video/mp4,video/3gpp,.pdf,.doc,.docx,.xls,.xlsx,.ppt,.pptx,.txt,.csv';
   inp.onchange=function(){pickFile(inp.files&&inp.files[0]);};
   inp.click();
 };
 var card=$('threadCard');
 if(card&&!card.dataset.swDrop){
   card.dataset.swDrop='1';
   card.addEventListener('dragover',function(e){e.preventDefault();});
   card.addEventListener('drop',function(e){e.preventDefault();
     pickFile(e.dataTransfer&&e.dataTransfer.files&&e.dataTransfer.files[0]);});
 }
 box.addEventListener('paste',function(e){
   var items=(e.clipboardData||{}).items||[];
   for(var i=0;i<items.length;i++)
     if(items[i].kind==='file'){pickFile(items[i].getAsFile());break;}
 });
}

/* ---------- media rendering in bubbles ---------- */
var mediaCache={};
async function mediaUrl(fid){
 if(mediaCache[fid])return mediaCache[fid];
 var r=await fetch(API+'/media?id='+fid,{headers:authH()});
 if(!r.ok)throw new Error('HTTP '+r.status);
 var u=URL.createObjectURL(await r.blob());
 mediaCache[fid]=u;return u;
}
function decorateMedia(){
 if(!window.RT||!RT.thread||!RT.thread.msgs)return;
 document.querySelectorAll('#thread .bubble[data-mid]').forEach(function(el){
   var m=RT.thread.msgs.get(+el.dataset.mid)||RT.thread.msgs.get(el.dataset.mid);
   if(!m||!m.media_file_id||el.querySelector('.sw-media'))return;
   var kind=m.msg_type||'document';
   var div=document.createElement('div');div.className='sw-media';
   div.innerHTML='<small style="color:var(--muted,#93a4c4)">Loading attachment…</small>';
   el.insertBefore(div,el.firstChild);
   mediaUrl(m.media_file_id).then(function(u){
     var name=esc(m.media_filename||'attachment');
     if(kind==='image'||kind==='sticker')
       div.innerHTML='<img alt="'+name+'" src="'+u+'" onclick="window.open(this.src,\'_blank\')">';
     else if(kind==='video')div.innerHTML='<video controls src="'+u+'"></video>';
     else if(kind==='audio'||kind==='voice')div.innerHTML='<audio controls src="'+u+'"></audio>';
     else div.innerHTML='<a class="sw-doc" href="'+u+'" download="'+name+'">📄 '+name+
       (m.media_size?' <small>('+fmtSize(m.media_size)+')</small>':'')+'</a>';
     var th=$('thread');
     if(th&&window.RT&&RT.threadNearBottom)requestAnimationFrame(function(){th.scrollTop=th.scrollHeight;});
   }).catch(function(){
     div.innerHTML='<small>⚠ Attachment not downloaded yet — it will appear when sync completes.</small>';
   });
 });
}

/* ---------- global search: grouped, keyboard, click-to-open+highlight ---------- */
var searchSeq=0,searchItems=[],searchSel=-1;
function hideSearch(){var b=$('swSearchBox');if(b)b.remove();searchItems=[];searchSel=-1;}
function highlightMsg(mid){
 var tries=0;
 var iv=setInterval(function(){
   var el=document.querySelector('#thread .bubble[data-mid="'+mid+'"]');
   if(el){clearInterval(iv);el.scrollIntoView({block:'center',behavior:'smooth'});
     el.classList.add('sw-flash');setTimeout(function(){el.classList.remove('sw-flash');},2600);}
   if(++tries>20)clearInterval(iv);
 },300);
}
function openHit(it){
 hideSearch();
 if(!it)return;
 if(window.rtAdapter)window.rtAdapter.openGuest(it.business_id,it.guest_number);
 if(it.message_id)setTimeout(function(){highlightMsg(it.message_id);},450);
}
function renderSearch(data,q){
 hideSearch();
 var box=document.createElement('div');box.id='swSearchBox';
 searchItems=[];
 function section(title,rows,fn){
   if(!rows||!rows.length)return '';
   var h='<h4>'+title+'</h4>';
   rows.forEach(function(r){var it=fn(r);var idx=searchItems.length;searchItems.push(it);
     h+='<div class="sw-hit" data-i="'+idx+'"><div class="t">'+it.title+'</div>'+
        '<div class="s">'+it.sub+'</div></div>';});
   return h;
 }
 var html=section('Guests / customers',data.guests,function(g){return{
   business_id:g.business_id,guest_number:g.guest_number,
   title:'👤 '+esc(g.guest_name||('Guest +'+g.guest_number))+(g.vip?' ⭐':''),
   sub:'+'+esc(g.guest_number)+(g.business_name?' · '+esc(g.business_name):'')+
       (g.tags?' · '+esc(g.tags):'')};});
 html+=section('Messages',data.messages,function(m){return{
   business_id:m.business_id,guest_number:m.guest_number,message_id:m.id,
   title:'💬 '+esc(m.guest_name||('+'+m.guest_number)),
   sub:esc((m.role==='user'?'Guest':m.role==='manual'?'You':'AI')+': '+(m.text||''))};});
 html+=section('Issues / Radar',data.issues,function(m){return{
   business_id:m.business_id,guest_number:m.guest_number,message_id:m.id,
   title:'⚠️ '+esc(m.issue||'Issue')+' · '+(m.risk!=null?m.risk+'% risk':''),
   sub:'+'+esc(m.guest_number)+' — '+esc(m.text||'')};});
 box.innerHTML=html||'<div style="padding:16px;color:var(--muted,#93a4c4)">No results for “'+esc(q)+'”. Try a name, number, word from a message, or an issue like “cold”.</div>';
 document.body.appendChild(box);
 box.querySelectorAll('.sw-hit').forEach(function(el){
   el.onclick=function(){openHit(searchItems[+el.dataset.i]);};});
}
async function doSearch(q){
 var seq=++searchSeq;
 if(!q||q.length<2){hideSearch();return;}
 var box=$('swSearchBox');
 if(!box){box=document.createElement('div');box.id='swSearchBox';document.body.appendChild(box);}
 box.innerHTML='<div style="padding:16px;color:var(--muted,#93a4c4)">Searching guests, messages and issues…</div>';
 try{
   var data=await api(API+'/search?q='+encodeURIComponent(q));
   if(seq!==searchSeq)return;
   /* back-compat if server returns a bare list */
   if(Array.isArray(data))data={guests:[],messages:data,issues:[]};
   renderSearch(data,q);
 }catch(e){
   if(seq!==searchSeq)return;
   box.innerHTML='<div style="padding:16px;color:#f87171">Search failed: '+esc(e.message)+
     '<br><button class="btn ghost sm" id="swSearchRetry" style="margin-top:8px">Retry</button></div>';
   var r=$('swSearchRetry');if(r)r.onclick=function(){doSearch(q);};
 }
}
function ensureSearch(){
 var input=$(IS_ADMIN?'globalSearch':'search');
 if(!input||input.dataset.swSearch)return;
 /* Clone to drop inline oninput (renderPage per keystroke) + stale listeners:
    that fight was why search felt broken. */
 var clone=input.cloneNode(true);
 clone.dataset.swSearch='1';clone.removeAttribute('oninput');
 clone.placeholder='Search guests, messages, issues…';
 input.parentNode.replaceChild(clone,input);
 var deb=null;
 clone.addEventListener('input',function(){
   clearTimeout(deb);var q=clone.value.trim();
   deb=setTimeout(function(){doSearch(q);},250);});
 clone.addEventListener('keydown',function(e){
   var hits=[].slice.call(document.querySelectorAll('#swSearchBox .sw-hit'));
   if(e.key==='ArrowDown'||e.key==='ArrowUp'){
     e.preventDefault();
     searchSel=e.key==='ArrowDown'?Math.min(hits.length-1,searchSel+1):Math.max(0,searchSel-1);
     hits.forEach(function(h,i){h.classList.toggle('sel',i===searchSel);});
     if(hits[searchSel])hits[searchSel].scrollIntoView({block:'nearest'});
   }else if(e.key==='Enter'){
     e.preventDefault();
     openHit(searchItems[searchSel>=0?searchSel:0]);
   }else if(e.key==='Escape'){hideSearch();clone.blur();}
 });
 document.addEventListener('click',function(e){
   var box=$('swSearchBox');
   if(box&&!box.contains(e.target)&&e.target!==clone)hideSearch();});
}

/* ---------- auto-pause toggle in portal profile ---------- */
function ensureAutoPauseToggle(){
 if(IS_ADMIN)return;
 var host=$('page');
 if(!host||$('swAutoPauseCard'))return;
 var onProfile=document.querySelector('#nav button[data-page="profile"].active');
 if(!onProfile)return;
 var prof=null;try{prof=(typeof profile!=='undefined')?profile:null;}catch(_){}
 var card=document.createElement('div');card.className='card';card.id='swAutoPauseCard';
 var on=!prof||prof.auto_pause_on_human_reply==null||!!prof.auto_pause_on_human_reply;
 card.innerHTML='<h3>Human takeover</h3>'+
  '<label style="display:flex;gap:10px;align-items:flex-start;cursor:pointer">'+
  '<input type="checkbox" id="swAutoPause" style="width:auto;margin-top:3px" '+(on?'checked':'')+'>'+
  '<span><b>Auto-pause AI when a human replies</b><br>'+
  '<span style="color:var(--muted,#93a4c4)">When you or your team reply manually (including templates and attachments), '+
  'AI pauses for that guest and your team takes over. Radar still monitors. Tap Resume AI in the chat when AI should reply again.</span></span></label>';
 host.appendChild(card);
 $('swAutoPause').onchange=async function(){
   try{await api('/portal/api/profile/update',{method:'POST',
     body:JSON.stringify({auto_pause_on_human_reply:this.checked})});
     if(prof)prof.auto_pause_on_human_reply=this.checked?1:0;
     say(this.checked?'Auto-pause on human reply: ON':'Auto-pause on human reply: OFF');
   }catch(e){this.checked=!this.checked;say('Could not save: '+e.message,true);}
 };
}

setInterval(function(){
 try{ensureChrome();ensureAttach();ensureSearch();decorateMedia();
     ensureAutoPauseToggle();}catch(e){console.error('[ServeWisely v17]',e);}
},700);
window.__swV17={syncPauseUI:syncPauseUI,doSearch:doSearch,validateFile:validateFile,
  pickFile:pickFile,decorateMedia:decorateMedia};
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V17_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V17_OVERLAY + "</body>")


# ------------------------------------------------------------ v18 deterministic stabilizer
V18_OVERLAY = r"""
<style>
/* v18: deterministic inbox slots — header always on top, assignment always right */
.topbar .sub{display:block!important}
#swInboxHead{display:none;align-items:center;gap:10px;flex-wrap:wrap;margin:2px 0 12px}
body.sw-inbox #swInboxHead{display:flex}
#swInboxHead .sw-live-note{color:var(--muted,#93a4c4);font-size:13px}
#rtBar{display:inline-flex!important;gap:8px;align-items:center;flex-wrap:wrap}
.chat-layout,.chatwrap{grid-template-columns:320px minmax(0,1fr) 302px!important}
.chat-layout.no-details,.chatwrap.no-details{grid-template-columns:320px minmax(0,1fr)!important}
.chat-layout.no-details>#guestDetailsCard,.chatwrap.no-details>#guestDetailsCard{display:none!important}
#guestDetailsCard{grid-column:3;min-width:0;overflow:auto}
.chat-layout.no-details>#threadCard,.chatwrap.no-details>#threadCard{grid-column:2}
#assignBar{position:static!important;width:auto!important;margin:0 0 14px!important}
#swSyncBanner{display:none;background:#4a2b17;border:1px solid #f59e0b;color:#fde68a;
  padding:10px 14px;border-radius:12px;margin:0 0 12px;font-size:13.5px}
#swSyncBanner.show{display:block}
/* guest list item: fixed grid, no overlap at any width */
#convList .guest{display:grid!important;grid-template-columns:44px minmax(0,1fr) auto!important;
  gap:10px;align-items:start;padding:11px 10px;border-radius:14px;cursor:pointer;min-width:0}
#convList .guest .avatar{grid-column:1;flex:none}
#convList .guest .meta{grid-column:2;min-width:0;overflow:hidden}
#convList .guest .when{grid-column:3;white-space:nowrap;font-size:12px;color:var(--muted,#93a4c4);padding-top:2px}
#convList .guest .name{display:flex;flex-wrap:wrap;gap:5px;align-items:center;min-width:0;
  overflow-wrap:anywhere;line-height:1.35}
#convList .guest .last{white-space:nowrap;overflow:hidden;text-overflow:ellipsis;color:var(--muted,#93a4c4);
  font-size:13px;margin-top:3px}
#convList .guest .assign-tag{display:flex;flex-wrap:wrap;gap:5px;margin-top:6px}
#convList .guest .badge,#convList .guest .tagchip{white-space:nowrap}
@media(max-width:1180px){
  .chat-layout,.chatwrap{grid-template-columns:290px minmax(0,1fr)!important}
  #guestDetailsCard{grid-column:auto}
  .chat-layout.no-details>#guestDetailsCard,.chatwrap.no-details>#guestDetailsCard{display:block!important}}
@media(max-width:820px){
  .chat-layout,.chatwrap{grid-template-columns:1fr!important}
  #swInboxHead{gap:6px}#swInboxHead .sw-live-note{display:none}}
</style>
<script>
(function(){
"use strict";
var IS_ADMIN=!!document.querySelector('nav button[data-view]');
function $(id){return document.getElementById(id);}
function token(){try{return window.rtAdapter?window.rtAdapter.token():(localStorage.getItem(IS_ADMIN?'sw_admin_token':'sw_portal_token')||'');}catch(_){return '';}}
function loggedIn(){var sh=$('shell');return !!token()&&sh&&!sh.classList.contains('hidden');}
function inboxVisible(){
  if(IS_ADMIN){var v=$('view-conversations');return !!(v&&!v.classList.contains('hidden'));}
  try{return typeof page!=='undefined'&&page==='inbox';}catch(_){return !!$('convList');}
}
/* ---- deterministic header slot: Live/synced/refresh/bell/sound/fullscreen ---- */
function ensureHeader(){
  var main=document.querySelector('main');if(!main)return;
  var head=$('swInboxHead');
  if(!head){
    head=document.createElement('div');head.id='swInboxHead';
    head.innerHTML='<span id="swHeadSlot"></span>';
    var top=main.querySelector('.topbar');
    if(top&&top.parentElement===main)main.insertBefore(head,top.nextSibling);
    else main.insertBefore(head,main.firstChild);
    var fs=$('swFullscreen');
    if(fs)fs.onclick=function(){document.body.classList.toggle('sw-fullscreen');
      fs.textContent=document.body.classList.contains('sw-fullscreen')?'⛶ Exit fullscreen':'⛶ Fullscreen';};
  }
  document.body.classList.toggle('sw-inbox',inboxVisible());
  var sub=$('pageSub');
  if(sub&&inboxVisible())sub.textContent='Guest WhatsApp chats. AI replies first; jump in any time.';
  /* rtBar must live in the header slot; recreate controls if wiped */
  var bar=$('rtBar'),slot=$('swHeadSlot');
  if(!bar&&window.rtControls&&window.rtAdapter){
    try{rtControls();}catch(e){console.error('[ServeWisely v18] rtControls',e);}
    bar=$('rtBar');
  }
  if(bar&&slot&&bar.parentElement!==slot)slot.appendChild(bar);
  /* sync error banner slot */
  if(!$('swSyncBanner')){
    var b=document.createElement('div');b.id='swSyncBanner';b.setAttribute('role','alert');
    head.parentElement.insertBefore(b,head.nextSibling);
  }
}
/* ---- deterministic 3 slots: left list / center thread / right details ---- */
function ensureSlots(){
  var layout=document.querySelector('.chat-layout,.chatwrap');
  if(!layout||!inboxVisible())return;
  /* v21: moving DOM nodes closes any open native dropdown; defer
     slot enforcement until the user finishes interacting. */
  if(window.__swInteractBusy&&__swInteractBusy(document.body))return;
  var listCard=$('convList')?$('convList').closest('.card'):null;
  var thread=$('threadCard');
  var panel=$('guestDetailsCard');
  if(!panel){
    panel=document.createElement('div');panel.id='guestDetailsCard';panel.className='card';
    panel.innerHTML='<div id="assignSlot"></div><div id="rtGuestPanel">'+
      '<div class="empty">Select a guest chat — assignment and guest details will appear here.</div></div>';
  }
  if(!$('assignSlot')){
    var slot=document.createElement('div');slot.id='assignSlot';
    panel.insertBefore(slot,panel.firstChild);
  }
  if(!$('rtGuestPanel')){
    var gp=document.createElement('div');gp.id='rtGuestPanel';panel.appendChild(gp);
  }
  /* order: list, thread, panel — panel NEVER wraps below left column */
  [listCard,thread,panel].forEach(function(el){
    if(el&&el.parentElement!==layout)layout.appendChild(el);});
  if(listCard&&layout.children[0]!==listCard)layout.insertBefore(listCard,layout.firstChild);
  if(thread&&listCard&&thread.previousElementSibling!==listCard)
    layout.insertBefore(thread,listCard.nextSibling);
  if(panel&&thread&&panel.previousElementSibling!==thread)
    layout.insertBefore(panel,thread.nextSibling);
  /* assignment card always inside right column, at its top */
  var bar=$('assignBar'),aslot=$('assignSlot');
  if(bar&&aslot&&bar.parentElement!==aslot)aslot.appendChild(bar);
  if(window.rtApplyDetails)try{rtApplyDetails();}catch(_){}
  /* duplicate-ID cleanup (overlay archaeology) */
  ['rtBar','assignBar','guestDetailsCard','threadCard','convList'].forEach(function(id){
    var all=document.querySelectorAll('#'+id);
    for(var i=1;i<all.length;i++)all[i].remove();
  });
}
/* ---- real-time watchdog: self-heal instead of silent stale ---- */
var lastHeal=0,lastOkSync=Date.now(),inboxSince=0;
function rtObj(){try{return (typeof RT!=='undefined')?RT:null;}catch(_){return null;}}
function banner(msg){
  var b=$('swSyncBanner');if(!b)return;
  if(msg){if(b.textContent!==msg)b.textContent=msg;b.classList.add('show');}
  else b.classList.remove('show');
}
function watchdog(){
  ensureHeader();ensureSlots();
  if(!loggedIn())return;
  var now=Date.now();
  try{
    var rt=rtObj();
    if(rt){
      if(rt.lastPoll)lastOkSync=Math.max(lastOkSync,new Date(rt.lastPoll).getTime()||0);
      if(rt.lastSync)lastOkSync=Math.max(lastOkSync,new Date(rt.lastSync).getTime()||0);
      if(rt.lastEvent)lastOkSync=Math.max(lastOkSync,new Date(rt.lastEvent).getTime()||0);
      if(rt.connected)lastOkSync=now;
    }
  }catch(_){}
  if(inboxVisible()){if(!inboxSince)inboxSince=now;}else inboxSince=0;
  /* grace: never banner in first 12s after opening inbox/login */
  var stale=!!inboxSince&&(now-inboxSince>12000)&&(now-lastOkSync>9000);
  if(inboxVisible()&&stale&&now-lastHeal>8000){
    lastHeal=now;
    banner('⚠ Live sync reconnecting… messages will catch up automatically.');
    try{
      if(window.rtInit)rtInit();
      if(window.rtConnect)rtConnect();
      if(window.rtStartPoll)rtStartPoll();
      if(window.rtPollThread)rtPollThread(true);
      if(window.rtAdapter&&window.rtAdapter.softRefresh)window.rtAdapter.softRefresh();
    }catch(e){console.error('[ServeWisely v18] heal',e);}
    setTimeout(function(){
      try{var rt2=rtObj();
        if(rt2&&(rt2.connected||(rt2.lastPoll&&Date.now()-new Date(rt2.lastPoll).getTime()<9000)||
           (rt2.lastSync&&Date.now()-new Date(rt2.lastSync).getTime()<9000))){
          banner('');lastOkSync=Date.now();}}catch(_){}
    },3500);
  }else if(!stale)banner('');
  /* authoritative reconcile while inbox open, independent of SSE state */
  if(inboxVisible()&&!document.hidden){
    try{if(window.rtPollThread)rtPollThread(false);}catch(_){}
  }
}
setInterval(watchdog,2500);
document.addEventListener('visibilitychange',function(){if(!document.hidden)watchdog();});
window.addEventListener('focus',watchdog);
window.addEventListener('online',watchdog);
window.__swV18={ensureHeader:ensureHeader,ensureSlots:ensureSlots,watchdog:watchdog,
  inboxVisible:inboxVisible,
  _setInboxSince:function(t){inboxSince=t;},_setLastOk:function(t){lastOkSync=t;lastHeal=0;},
  _state:function(){return{inboxSince:inboxSince,lastOkSync:lastOkSync,lastHeal:lastHeal};}};
setTimeout(watchdog,300);
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V18_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V18_OVERLAY + "</body>")

# ------------------------------------------------------------ v19 polish fixes
V19_OVERLAY = r"""
<style>
/* v19: single subtitle, single fullscreen, composer always in viewport */
.sw-live-note,#swFullscreen{display:none!important}
body.sw-inbox .topbar{margin-bottom:2px!important}
#swInboxHead{margin:0 0 8px!important}
#swSyncBanner{margin:0 0 8px!important}
.chat-layout,.chatwrap{min-height:0!important}
#threadCard{display:flex;flex-direction:column;min-height:0!important}
#threadCard .thread{flex:1 1 auto;min-height:0!important}
#convList .guest .name{overflow-wrap:anywhere;word-break:break-word}
</style>
<script>
(function(){
"use strict";
var IS_ADMIN=!!document.querySelector('nav button[data-view]');
function $(id){return document.getElementById(id);}
try{if(typeof RT!=='undefined')window.RT=RT;}catch(_){}
function rtObj(){try{return (typeof RT!=='undefined')?RT:null;}catch(_){return null;}}
function cur(){try{return (typeof current!=='undefined')?current:null;}catch(_){return null;}}
function inboxVisible(){
  if(IS_ADMIN){var v=$('view-conversations');return !!(v&&!v.classList.contains('hidden'));}
  try{return typeof page!=='undefined'&&page==='inbox';}catch(_){return !!$('convList');}
}
/* ---- dedupe header: one subtitle, one fullscreen button ---- */
function dedupeHeader(){
  document.querySelectorAll('.sw-live-note,#swFullscreen').forEach(function(el){el.remove();});
  var sub='Guest WhatsApp chats. AI replies first; jump in any time.';
  var seen=false;
  document.querySelectorAll('main .topbar .sub, main #swInboxHead span').forEach(function(el){
    if(el.textContent.trim()===sub){if(seen)el.remove();else seen=true;}
  });
  var bar=$('rtBar');
  if(bar&&!$('swFsBtn')){
    var b=document.createElement('button');b.id='swFsBtn';b.className='btn ghost sm';
    b.textContent='⛶ Fullscreen chat';b.title='Expand inbox to full screen';
    b.onclick=function(){document.body.classList.toggle('sw-fullscreen');
      b.textContent=document.body.classList.contains('sw-fullscreen')?'⛶ Exit fullscreen':'⛶ Fullscreen chat';};
    bar.appendChild(b);
  }
  var kept=false;
  document.querySelectorAll('#swInboxHead button, #rtBar button').forEach(function(btn){
    if(/fullscreen/i.test(btn.textContent)){
      if(kept)btn.remove();else kept=true;
    }
  });
}
/* ---- fit inbox to viewport: thread scrolls, composer never cut off ---- */
var lastFitH=0;
function fitLayout(){
  /* v20: CSS flex layout owns inbox height. The old JS fit
     (innerHeight - rect.top) fed back on scroll: scrolled page ->
     negative top -> taller layout -> longer page -> endless growth. */
  var layout=document.querySelector('.chat-layout,.chatwrap');
  if(layout&&layout.style.height){layout.style.removeProperty('height');
    layout.style.removeProperty('min-height');}
}
/* ---- right column: populate for open/restored chat, placeholder only if none ---- */
var panelTry={key:'',at:0};
function ensureRightPanel(){
  if(!inboxVisible())return;
  var panel=$('guestDetailsCard');if(!panel)return;
  var c=cur();
  var guest=c&&c.guest?String(c.guest):null;
  if(!guest){var tc=$('threadCard');if(tc&&tc.dataset&&tc.dataset.guest)guest=tc.dataset.guest;}
  if(!guest)return; /* truly no chat: placeholder is correct */
  var bid=(c&&c.bid!=null)?c.bid:null;
  if(bid==null){try{bid=(typeof MY_BID!=='undefined')?MY_BID:null;}catch(_){}}
  var gp=$('rtGuestPanel');
  var placeholder=gp&&/Select a guest chat/.test(gp.textContent)&&!$('gp_save');
  var needDetails=placeholder||!gp||!$('gp_save');
  var needAssign=!$('assignBar');
  if(!needDetails&&!needAssign)return;
  var key=guest+'|'+needDetails+'|'+needAssign;
  var now=Date.now();
  if(panelTry.key===key&&now-panelTry.at<4000)return; /* backoff, no loop */
  panelTry={key:key,at:now};
  if(needDetails&&window.rtGuestPanel){
    var rt=rtObj();if(rt)rt.panelKey=null; /* placeholder must not block populate */
    try{rtGuestPanel(bid,guest);}catch(e){console.error('[ServeWisely v19] guest panel',e);}
  }
  if(needAssign&&window.__swTeam&&window.__swTeam.refreshMeta){
    try{window.__swTeam.refreshMeta(true);}catch(e){console.error('[ServeWisely v19] assign',e);}
  }
}
/* ---- banner belt: hide immediately whenever sync is provably OK ---- */
function bannerGuard(){
  var b=$('swSyncBanner');if(!b||!b.classList.contains('show'))return;
  var rt=rtObj();if(!rt)return;
  var now=Date.now();
  var ok=rt.connected||
    (rt.lastPoll&&now-new Date(rt.lastPoll).getTime()<9000)||
    (rt.lastSync&&now-new Date(rt.lastSync).getTime()<9000);
  if(ok)b.classList.remove('show');
}
function tick(){try{
    /* v21: header dedupe / panel populate can move or rebuild nodes;
       never while a dropdown is open or the user is typing. */
    if(!(window.__swInteractBusy&&__swInteractBusy(document.body))){
      dedupeHeader();ensureRightPanel();}
    fitLayout();bannerGuard();}
  catch(e){console.error('[ServeWisely v19]',e);}}
setInterval(tick,600);
window.addEventListener('resize',function(){lastFitH=0;fitLayout();});
window.__swV19={dedupeHeader:dedupeHeader,fitLayout:fitLayout,
  ensureRightPanel:ensureRightPanel,bannerGuard:bannerGuard,tick:tick};
setTimeout(tick,200);
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V19_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V19_OVERLAY + "</body>")


# ------------------------------------------------------------ v20 fixed viewport + pill truth + selection reset
V20_OVERLAY = r"""
<style>
/* v20: inbox is a fixed-viewport app screen. Page never scrolls/grows;
   guest list, thread and right panel scroll internally only. */
#v13Filters,#assignFilterBar{display:none!important}
@media(min-width:821px){
  body.sw-inbox{overflow:hidden!important;height:100dvh}
  body.sw-inbox #shell{height:100dvh;min-height:0!important}
  body.sw-inbox main{display:flex;flex-direction:column;height:100dvh;min-height:0;
    overflow:hidden;padding-bottom:12px}
  body.sw-inbox main>.topbar,body.sw-inbox #swInboxHead,
  body.sw-inbox #swSyncBanner,body.sw-inbox #tokenBanner{flex:0 0 auto}
  body.sw-inbox #page{flex:1 1 auto;min-height:0;display:flex;flex-direction:column}
  body.sw-inbox #view-conversations{flex:1 1 auto;min-height:0;
    display:flex;flex-direction:column}
  body.sw-inbox #view-conversations>.row{flex:0 0 auto}
  body.sw-inbox .chat-layout,body.sw-inbox .chatwrap{
    flex:1 1 auto;height:auto!important;min-height:0!important;max-height:100%}
  body.sw-inbox .chat-layout>.card,body.sw-inbox .chatwrap>.card{
    min-height:0!important;height:auto!important;max-height:100%;margin-bottom:0!important}
  /* left column: header+filters fixed, list scrolls */
  body.sw-inbox .chat-layout>.card:first-child,
  body.sw-inbox .chatwrap>.card:first-child{
    display:flex;flex-direction:column;overflow:hidden!important}
  body.sw-inbox #convList{flex:1 1 auto;min-height:0;overflow-y:auto;overscroll-behavior:contain}
  body.sw-inbox #v16Filters,body.sw-inbox #v16Empty,body.sw-inbox #v16More{flex:0 0 auto}
  /* center: header/composer fixed, thread scrolls */
  body.sw-inbox #threadCard{display:flex;flex-direction:column;overflow:hidden!important;min-height:0}
  body.sw-inbox #threadWrap{flex:1 1 auto;min-height:0;display:flex;flex-direction:column}
  body.sw-inbox #threadCard .thread{flex:1 1 auto;min-height:0!important;
    overflow-y:auto!important;overscroll-behavior:contain}
  body.sw-inbox #threadCard .quick,body.sw-inbox #threadCard .row,
  body.sw-inbox #threadCard label,body.sw-inbox #threadCard textarea,
  body.sw-inbox #threadCard p{flex:0 0 auto}
  /* right column scrolls internally */
  body.sw-inbox #guestDetailsCard{overflow-y:auto!important;min-height:0;overscroll-behavior:contain}
  body.sw-fullscreen main{overflow:hidden!important}
  body.sw-fullscreen .chat-layout,body.sw-fullscreen .chatwrap{height:auto!important}
}
@media(max-width:820px){
  body.sw-inbox{overflow:hidden!important;height:100dvh}
  body.sw-inbox #shell{height:100dvh;min-height:0!important}
  body.sw-inbox main{display:flex;flex-direction:column;height:100dvh;min-height:0;
    overflow:hidden;padding-bottom:86px}
  body.sw-inbox main>.topbar,body.sw-inbox #swInboxHead,
  body.sw-inbox #swSyncBanner{flex:0 0 auto}
  body.sw-inbox #page,body.sw-inbox #view-conversations{
    flex:1 1 auto;min-height:0;display:flex;flex-direction:column}
  body.sw-inbox .chat-layout,body.sw-inbox .chatwrap{
    flex:1 1 auto;min-height:0!important;height:auto!important;
    display:flex!important;flex-direction:column;gap:10px}
  body.sw-inbox .chat-layout>.card:first-child,
  body.sw-inbox .chatwrap>.card:first-child{
    flex:0 1 auto;max-height:36dvh;display:flex;flex-direction:column;
    overflow:hidden!important;margin-bottom:0!important}
  body.sw-inbox #convList{flex:1 1 auto;min-height:0;overflow-y:auto}
  body.sw-inbox #threadCard{flex:1 1 auto;min-height:0!important;height:auto!important;
    display:flex;flex-direction:column;overflow:hidden!important;margin-bottom:0!important}
  body.sw-inbox #threadWrap{flex:1 1 auto;min-height:0;display:flex;flex-direction:column}
  body.sw-inbox #threadCard .thread{flex:1 1 auto;min-height:0!important;overflow-y:auto!important}
}
</style>
<script>
(function(){
"use strict";
var IS_ADMIN=!!document.querySelector('nav button[data-view]');
var INBOX=IS_ADMIN?'conversations':'inbox';
function $(id){return document.getElementById(id);}
function rtObj(){try{return (typeof RT!=='undefined')?RT:null;}catch(_){return null;}}
function curGuest(){try{return (typeof current!=='undefined'&&current&&current.guest)?
  String(current.guest):null;}catch(_){return null;}}
function inboxVisible(){
  if(IS_ADMIN){var v=$('view-conversations');return !!(v&&!v.classList.contains('hidden'));}
  try{return typeof page!=='undefined'&&page==='inbox';}catch(_){return false;}
}
/* No auto-restore of previous chat on login/reload: inbox starts
   unselected until the user clicks a contact (or search/notification). */
window._restoredGuest=true;
try{localStorage.removeItem('sw_portal_guest');
    localStorage.removeItem('sw_admin_guest');
    localStorage.removeItem('sw_v13_filter');
    localStorage.removeItem('sw_assign_filter');}catch(_){}

/* ---------- selection reset ---------- */
function clearSelection(){
  try{current=null;}catch(_){}
  var rt=rtObj();
  if(rt&&rt.thread){rt.thread.key=null;rt.paintedKey=null;rt.panelKey=null;
    rt.typingFor=null;}
  try{localStorage.removeItem('sw_portal_guest');
      localStorage.removeItem('sw_admin_guest');}catch(_){}
  var card=$('threadCard');
  if(card){delete card.dataset.guest;
    if(IS_ADMIN){
      var te=$('threadEmpty'),tw=$('threadWrap'),th=$('thread');
      if(te)te.classList.remove('hidden');
      if(tw)tw.classList.add('hidden');
      if(th)th.innerHTML='';
    }else{
      card.innerHTML='<div class="empty"><div class="big">💬</div>'+
        'Select a guest chat to read and reply.</div>';
    }}
  var bar=$('assignBar');if(bar)bar.remove();
  var hb=$('assignHeadBtn');if(hb)hb.remove();
  var slot=$('assignSlot');if(slot)slot.innerHTML='';
  var gp=$('rtGuestPanel');
  if(gp)gp.innerHTML='<div class="empty">Select a guest chat — assignment '+
    'and guest details will appear here.</div>';
  /* drop selected highlight in list */
  try{if(IS_ADMIN){if(typeof renderConversations==='function')renderConversations();}
      else if(typeof renderConvList==='function')renderConvList();}catch(_){}
}
/* Leaving Inbox clears the chat; returning shows placeholders until a
   contact is clicked. Direct opens (search, notification, new chat,
   alert button) call openGuest/openThread after show(), so they work. */
try{
  var _show=show;
  show=function(p){
    var prev=IS_ADMIN?(typeof view!=='undefined'?view:null)
                     :(typeof page!=='undefined'?page:null);
    var r=_show(p);
    if(prev!==p&&(prev===INBOX||p===INBOX))clearSelection();
    document.body.classList.toggle('sw-inbox',inboxVisible());
    return r;
  };
}catch(e){console.error('[ServeWisely v20] show wrap',e);}

/* ---------- pill truth: Connecting only briefly ---------- */
var pillInitAt=Date.now(),pillState='';
function fmtT(t){return t?new Date(t).toLocaleTimeString([],{hour:'numeric',
  minute:'2-digit',second:'2-digit'}):'never';}
function pillEval(){
  var rt=rtObj(),el=$('rtLive');
  if(!rt||!el)return pillState;
  var now=Date.now();
  var pollOk=rt.lastPollOk||
    (rt.lastSync?new Date(rt.lastSync).getTime():0)||
    (rt.lastPoll?new Date(rt.lastPoll).getTime():0);
  if(rt.connected||pollOk)rt.everLive=true;
  var state;
  if(rt.connected)state='live';
  else if(pollOk&&now-pollOk<9000)state='polling';
  else if(now-pillInitAt<6000&&!rt.everLive)state='connecting';
  else state='reconnecting';
  var labels={live:'● Live (SSE)',polling:'● Live (polling)',
    connecting:'● Connecting…',reconnecting:'● Reconnecting…'};
  var classes={live:'badge',polling:'badge amber',
    connecting:'badge grey',reconnecting:'badge amber'};
  var title='Real-time: '+state+
    ' · stream '+(rt.connected?'connected':'down'+
      (rt.sseDownAt?' since '+fmtT(rt.sseDownAt):''))+
    ' · last sync '+fmtT(pollOk)+
    (rt.lastError?' · last error: '+rt.lastError:'')+
    (state==='polling'?' · stream reconnects in background; polling keeps messages live':'');
  if(state!==pillState){
    pillState=state;
    el.textContent=labels[state];el.className=classes[state];
    var ls=$('liveStatus');
    if(ls)ls.textContent={live:'Live · real-time connected',
      polling:'Live · polling backup',connecting:'Connecting…',
      reconnecting:'Reconnecting…'}[state];
  }
  if(el.title!==title)el.title=title;
  return state;
}
window.__swPillEval=pillEval;

/* ---------- guard tick: legacy nodes, no-guest panel, body class ---------- */
function tick(){
  try{
    /* Root cause of stuck "Connecting…": auto-login enter() runs before
       the rtInit wrapper is defined, so SSE/polling never started until
       the v18 watchdog healed ~12s later. Start RT as soon as logged in. */
    var rt=rtObj(),shell=$('shell');
    if(rt&&!rt.inited&&shell&&!shell.classList.contains('hidden')&&
       window.rtAdapter&&window.rtAdapter.token()&&window.rtInit){
      try{rtInit();}catch(e){console.error('[ServeWisely v20] rtInit',e);}
    }
    document.body.classList.toggle('sw-inbox',inboxVisible());
    ['v13Filters','assignFilterBar'].forEach(function(id){
      var el=$(id);if(el)el.remove();});
    if(inboxVisible()&&!curGuest()&&
       !(window.__swInteractBusy&&__swInteractBusy(document.body))){
      /* placeholder ONLY on the right when no chat is selected */
      var bar=$('assignBar');if(bar)bar.remove();
      var hb=$('assignHeadBtn');if(hb)hb.remove();
      var gp=$('rtGuestPanel');
      if(gp&&$('gp_save'))gp.innerHTML='<div class="empty">Select a guest '+
        'chat — assignment and guest details will appear here.</div>';
    }
    pillEval();
  }catch(e){console.error('[ServeWisely v20]',e);}
}
setInterval(tick,700);
window.__swV20={clearSelection:clearSelection,pillEval:pillEval,
  inboxVisible:inboxVisible,
  _pillState:function(){return pillState;},
  _setPillInit:function(t){pillInitAt=t;pillState='';}};
setTimeout(tick,200);
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V20_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V20_OVERLAY + "</body>")




# ------------------------------------------------------------ v21 toolbar/emoji/dropdown guard
V21_OVERLAY = r"""
<style>
/* v21: quick-replies + chat-tools rows are FIXED single rows.
   No vertical scrolling, no wheel chaining into thread/page. */
#threadCard .quick{flex:0 0 auto!important;height:40px;max-height:40px;
  display:flex;flex-wrap:nowrap!important;align-items:center;gap:7px;
  overflow-x:auto!important;overflow-y:hidden!important;
  overscroll-behavior:contain;scrollbar-width:none;padding:4px 2px;margin:4px 0}
#threadCard .quick::-webkit-scrollbar{display:none}
#threadCard .quick>*{flex:0 0 auto;white-space:nowrap}
#threadCard .v13-bar{flex:0 0 auto!important;height:42px;max-height:42px;
  display:flex;flex-wrap:nowrap!important;align-items:center;gap:6px;
  overflow:hidden!important;overscroll-behavior:contain;margin:4px 0;padding:0 2px}
#threadCard .v13-bar>*{flex:0 0 auto}
#threadCard .v13-bar input{flex:1 1 120px;min-width:0;height:32px}
#threadCard .v13-bar button{height:32px;white-space:nowrap}
/* emoji picker anchored above composer row */
#swEmojiPicker{position:absolute;bottom:calc(100% + 8px);left:0;z-index:80;
  background:var(--panel,#111a2e);border:1px solid var(--line,#223254);
  border-radius:14px;padding:10px;box-shadow:0 24px 60px rgba(0,0,0,.55);
  max-width:320px}
#swEmojiPicker button{font-size:20px;background:none;border:0;cursor:pointer;
  padding:4px;border-radius:8px}
#swEmojiPicker button:hover{background:rgba(148,163,184,.2)}
#swEmojiBtn{flex:0 0 auto;align-self:flex-end}
</style>
<script>
(function(){
"use strict";
var IS_ADMIN=!!document.querySelector('nav button[data-view]');
function $(id){return document.getElementById(id);}

/* ---------- interaction tracker: dropdowns/typing protection ----------
   Root cause of auto-closing dropdowns: 600-2500ms interval overlays
   rebuilt or MOVED the assignment card / filter bar / layout slots.
   Replacing or moving a <select> node (or an ancestor) closes its
   native dropdown instantly, and the click-to-open itself scheduled
   a refreshMeta 350ms later. Guards in refreshMeta / v16 syncControls
   / v18 ensureSlots / v19+v20 ticks / rtGuestPanel now consult
   __swInteractBusy(container) and defer until interaction ends. */
var openSelect=null,focusedEl=null,protectUntil=0;
function isField(el){return el&&(el.tagName==='SELECT'||el.tagName==='INPUT'||
  el.tagName==='TEXTAREA'||el.isContentEditable);}
function busyWithin(container){
  if(!container)return false;
  if(openSelect&&openSelect.isConnected&&container.contains(openSelect))
    return true;
  if(focusedEl&&focusedEl.isConnected&&container.contains(focusedEl)){
    if(focusedEl.tagName==='INPUT'||focusedEl.tagName==='TEXTAREA'||
       focusedEl.isContentEditable)return true;
    if(Date.now()<protectUntil)return true;
  }
  return false;
}
window.__swInteractBusy=busyWithin;
function flush(){
  setTimeout(function(){
    if(busyWithin(document.body))return;
    try{if(window.__swTeam&&window.__swTeam.refreshMeta)
      window.__swTeam.refreshMeta(false);}catch(_){}
    try{if(window.__swFilters)window.__swFilters.refresh(true);}catch(_){}
    try{if(window.__swV18)window.__swV18.ensureSlots();}catch(_){}
    try{if(window.__swV19)window.__swV19.ensureRightPanel();}catch(_){}
  },60);
}
document.addEventListener('pointerdown',function(e){
  var t=e.target;
  if(t&&t.tagName==='SELECT'){
    if(openSelect===t){openSelect=null;protectUntil=Date.now()+600;flush();}
    else openSelect=t;
  }else if(openSelect&&t!==openSelect){
    openSelect=null;protectUntil=Date.now()+300;flush();
  }
},true);
document.addEventListener('focusin',function(e){
  if(isField(e.target))focusedEl=e.target;
},true);
document.addEventListener('focusout',function(e){
  if(focusedEl===e.target)focusedEl=null;
  if(openSelect===e.target)openSelect=null;
  flush();
},true);
document.addEventListener('change',function(e){
  if(e.target&&e.target.tagName==='SELECT'){
    if(openSelect===e.target)openSelect=null;
    protectUntil=Date.now()+400;
  }
},true);
document.addEventListener('keydown',function(e){
  var t=e.target;
  if(t&&t.tagName==='SELECT'){
    if(e.key==='Escape'||e.key==='Enter'){openSelect=null;
      protectUntil=Date.now()+400;flush();}
    else if(e.key===' '||(e.altKey&&e.key==='ArrowDown'))openSelect=t;
  }
},true);
window.__swInteract={busyWithin:busyWithin,
  _state:function(){return{openSelect:openSelect?openSelect.id||'(select)':null,
    focused:focusedEl?focusedEl.id||focusedEl.tagName:null,
    protectUntil:protectUntil};},
  _open:function(el){openSelect=el;},
  _close:function(){openSelect=null;protectUntil=0;flush();}};

/* ---------- toolbar wheel: never scrolls toolbar/thread/page ------ */
document.addEventListener('wheel',function(e){
  var bar=e.target&&e.target.closest?
    e.target.closest('#threadCard .quick,#threadCard .v13-bar'):null;
  if(!bar)return;
  if(Math.abs(e.deltaY)>Math.abs(e.deltaX)){
    e.preventDefault();e.stopPropagation();
    if(bar.classList.contains('quick'))bar.scrollLeft+=e.deltaY;
    /* v13-bar: fixed row, wheel does nothing at all */
  }
},{passive:false,capture:true});

/* ---------- emoji beside attachment, above composer --------------- */
var EMOJIS=['😊','😂','🙏','❤️','👍','🎉','⭐','🍽️','☕','🎂',
  '✅','⏰','📍','💚','🔥','👋','😋','🥘','🍔','🍕'];
function composer(){return $(IS_ADMIN?'manualText':'replyText');}
function closePicker(){var d=$('swEmojiPicker');if(d)d.remove();}
function insertEmoji(box,emoji){
  var start=(box.selectionStart!=null)?box.selectionStart:box.value.length;
  var end=(box.selectionEnd!=null)?box.selectionEnd:start;
  box.value=box.value.slice(0,start)+emoji+box.value.slice(end);
  var caret=start+emoji.length;
  box.focus({preventScroll:true});
  try{box.setSelectionRange(caret,caret);}catch(_){}
  box.dispatchEvent(new Event('input',{bubbles:true}));
}
function ensureEmoji(){
  /* strip any legacy upper-toolbar emoji / coming-soon media icons */
  var bar=$('v13ComposerBar');
  if(bar){
    var old=$('v13EmojiBtn');if(old)old.remove();
    bar.querySelectorAll('button').forEach(function(b){
      if(/coming soon/i.test(b.title||''))b.remove();});
  }
  var box=composer();if(!box)return;
  var row=box.closest('.row')||box.parentElement;if(!row)return;
  if($('swEmojiBtn')&&row.contains($('swEmojiBtn')))return;
  var stale=$('swEmojiBtn');if(stale)stale.remove();
  row.style.position='relative';
  /* attachment button = enabled 📎 in composer row (v17) */
  var attach=null;
  row.querySelectorAll('button').forEach(function(b){
    if(b.textContent.trim()==='📎')attach=b;});
  var btn=document.createElement('button');
  btn.type='button';btn.id='swEmojiBtn';btn.className='btn ghost sm';
  btn.textContent='😊';btn.title='Emoji';
  btn.setAttribute('aria-label','Insert emoji');
  if(attach)row.insertBefore(btn,attach);
  else row.insertBefore(btn,box);
  btn.onclick=function(ev){
    ev.stopPropagation();
    if($('swEmojiPicker')){closePicker();return;}
    var d=document.createElement('div');d.id='swEmojiPicker';
    d.innerHTML=EMOJIS.map(function(em){
      return '<button type="button">'+em+'</button>';}).join('');
    row.appendChild(d);
    d.querySelectorAll('button').forEach(function(b){
      b.onclick=function(ev2){ev2.stopPropagation();
        insertEmoji(box,b.textContent);closePicker();};});
  };
}
document.addEventListener('click',function(e){
  var d=$('swEmojiPicker');if(!d)return;
  if(!d.contains(e.target)&&e.target!==$('swEmojiBtn'))closePicker();
},true);
document.addEventListener('keydown',function(e){
  if(e.key==='Escape')closePicker();
},true);

/* ---------- purge already-rendered 'replied' pills ----------------- */
var pillPurgedFor='';
function purgeRepliedPills(){
  try{
    if(typeof RT==='undefined'||!RT.thread||!RT.thread.msgs)return;
    var key=RT.thread.key||'';
    var removed=0;
    RT.thread.msgs.forEach(function(m,id){
      if(m&&m.role==='event'&&
         (m.event_type==='replied'||/ replied$/.test(m.text||''))){
        RT.thread.msgs.delete(id);removed++;}
    });
    if(removed&&window.rtRenderThread)rtRenderThread();
    pillPurgedFor=key;
  }catch(_){}
}
function tick(){
  try{ensureEmoji();purgeRepliedPills();}
  catch(e){console.error('[ServeWisely v21]',e);}
}
setInterval(tick,700);
window.__swV21={ensureEmoji:ensureEmoji,insertEmoji:insertEmoji,
  closePicker:closePicker,purgeRepliedPills:purgeRepliedPills,tick:tick};
setTimeout(tick,200);
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V21_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V21_OVERLAY + "</body>")


# ------------------------------------------------------------ v22 instant return + voice notes + notes field
V22_OVERLAY = r"""
<style>
/* v22 notes/textareas: full width, grow DOWN only, never sideways */
textarea{box-sizing:border-box;max-width:100%;resize:vertical}
#cu_notes,#gp_notes{width:100%!important;min-height:110px;resize:vertical!important}
.crm-drawer textarea,.modal textarea{width:100%;min-height:64px;resize:vertical}
#replyText,#manualText{resize:none!important}
#swPageCache{display:none!important}
/* v22 voice note */
#swVoiceBtn{flex:0 0 auto;align-self:flex-end}
#swVoiceBtn.rec{background:#7f1d1d!important;color:#fecaca!important}
#swVoiceBar{display:flex;gap:10px;align-items:center;margin:6px 16px;padding:9px 12px;
  border:1px solid var(--line,#223254);border-radius:12px;background:rgba(239,68,68,.07)}
#swVoiceBar .dot{width:11px;height:11px;border-radius:50%;background:#ef4444;flex:0 0 auto;
  animation:swPulse 1s infinite}
@keyframes swPulse{50%{opacity:.25}}
#swVoiceBar audio{height:36px;max-width:min(300px,55vw)}
#swVoiceLevel{display:flex;gap:2px;align-items:flex-end;height:22px;flex:1;min-width:40px}
#swVoiceLevel i{flex:1;background:var(--accent,#14d3a2);border-radius:2px;min-height:3px;height:3px}
</style>
<script>
(function(){
"use strict";
var IS_ADMIN=!!document.querySelector('nav button[data-view]');
var API=IS_ADMIN?'/admin/api':'/portal/api';
var INBOX=IS_ADMIN?'conversations':'inbox';
function $(id){return document.getElementById(id);}
function esc(s){return String(s==null?'':s).replace(/[&<>\"]/g,function(c){
  return{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c];});}
function say(m,err){if(window.toast)toast(m,err);}
function authH(){try{return window.rtAdapter?window.rtAdapter.authHeaders():
  {'Authorization':'Bearer '+(localStorage.getItem(IS_ADMIN?'sw_admin_token':'sw_portal_token')||'')};}catch(_){return{};}}
function api(path,opts){opts=opts||{};
  opts.headers=Object.assign({'Content-Type':'application/json'},authH(),opts.headers||{});
  return fetch(path,opts).then(function(r){
    return r.json().catch(function(){return{};}).then(function(d){
      if(!r.ok)throw new Error(d.error||('HTTP '+r.status));return d;});});}
function cur(){try{return (typeof current!=='undefined')?current:null;}catch(_){return null;}}
function curBid(){var c=cur();if(c&&c.bid!=null)return c.bid;
  try{return (typeof MY_BID!=='undefined')?MY_BID:null;}catch(_){return null;}}
function allConvs(){try{return (typeof convs!=='undefined'&&Array.isArray(convs))?convs:[];}catch(_){return[];}}
function curPage(){try{return IS_ADMIN?view:page;}catch(_){return null;}}

/* ==================================================================
   1. INSTANT PAGE RETURN
   Root cause of seconds-long load on returning to Inbox: the portal
   shares one #page container, so leaving Inbox DESTROYED its DOM;
   returning rebuilt the list, then filters (600ms timer), assignment
   tags (API fetch + 2.5s timer), emoji/attachment (700ms timer) were
   decorated afterwards, one timer at a time.
   Fix: keep-alive. Leaving a cached page MOVES its DOM nodes into a
   hidden cache (handlers/state preserved, live updates keep applying
   to the cached nodes); returning moves them back BEFORE the core
   render, which then updates in place from already-cached convs.
   paintNow() then synchronously paints filters + tags + composer
   tools in the same frame as show() — no timers, no network — and a
   background reconcile refreshes changed data without flicker.
   Admin already keeps sections alive (hidden), so it just gets the
   synchronous paint. Customers/Team get the same keep-alive; Radar
   already renders synchronously from cached alerts.
   ================================================================== */
var CACHE_PAGES={inbox:1,customers:1,team:1};
var cache={};
function cacheHost(){
  var h=$('swPageCache');
  if(!h){h=document.createElement('div');h.id='swPageCache';
    h.setAttribute('aria-hidden','true');document.body.appendChild(h);}
  return h;
}
function stash(p){
  var host=$('page');if(!host||!host.firstChild)return;
  var box=cache[p];
  if(!box){box=document.createElement('div');box.dataset.swCache=p;
    cacheHost().appendChild(box);cache[p]=box;}
  while(host.firstChild)box.appendChild(host.firstChild);
}
function restore(p){
  var host=$('page'),box=cache[p];
  if(!host||!box||!box.firstChild)return false;
  while(host.firstChild)host.removeChild(host.firstChild);
  while(box.firstChild)host.appendChild(box.firstChild);
  return true;
}
/* assignment/priority tags painted from cached convs — the old path
   refetched /conversations on a 2.5s timer just to draw these chips */
function paintTags(){
  var list=$('convList');if(!list)return;
  var byKey={};
  allConvs().forEach(function(c){
    byKey[c.business_id+':'+c.guest_number]=c;
    if(!byKey[':'+c.guest_number])byKey[':'+c.guest_number]=c;});
  list.querySelectorAll(':scope > .guest').forEach(function(item){
    var oc=item.getAttribute('onclick')||'';
    var m=oc.match(/open(?:Thread|Guest)\((?:(\d+),)?'(\d+)'\)/);
    var c=m?byKey[(m[1]||'')+':'+m[2]]:null;
    if(!c){var t=item.textContent.match(/\+?(\d{9,15})/);
      c=t?byKey[':'+t[1]]:null;}
    if(!c)return;
    var sig=(c.assigned_key||'')+'|'+(c.chat_status||'')+'|'+
      (c.priority||'')+'|'+(c.last_actor_name||'');
    var tag=item.querySelector('.assign-tag');
    if(!tag){tag=document.createElement('div');tag.className='assign-tag';
      tag.style.cssText='margin-top:4px';item.appendChild(tag);}
    if(tag.dataset.sig!==sig){
      tag.dataset.sig=sig;
      tag.innerHTML=(c.assigned_name?
          '<span class="tagchip">'+(c.assigned_avatar
            ?'<span class="sw-ava" style="width:18px;height:18px;font-size:8px"><img src="'+esc(c.assigned_avatar)+'" alt=""></span>'
            :'<span class="sw-ava" style="width:18px;height:18px;font-size:8px;background:'+
              esc(c.assigned_color||'#0ea5a4')+'">'+
              esc(c.assigned_name.split(/\s+/).map(w=>w[0]).slice(0,2).join('').toUpperCase())+'</span>')+
            ' '+esc(c.assigned_name)+'</span>':
          '<span class="tagchip" style="opacity:.65">Unassigned</span>')+
        (c.chat_status==='resolved'?'<span class="tagchip resolved">✅ Resolved</span>':'')+
        ((c.priority==='urgent'||c.priority==='high')?
          '<span class="tagchip pri-'+c.priority+'">'+c.priority+'</span>':'')+
        (c.last_actor_name?'<span class="tagchip">↩️ '+esc(c.last_actor_name)+'</span>':'');
    }
  });
}
function paintNow(p){
  var t0=(window.performance&&performance.now)?performance.now():Date.now();
  try{
    if(p===INBOX){
      if(window.__swV18){__swV18.ensureHeader();__swV18.ensureSlots();}
      if(window.__swFilters)__swFilters.refresh(true);
      paintTags();
      ensureComposerTools();
    }else if(p==='customers'){
      /* cached CRM render in same frame; crmLoad() reconciles behind */
      try{
        if(typeof CRM!=='undefined'&&CRM.list&&CRM.list.length){
          if(typeof crmRenderStats==='function')crmRenderStats();
          if(typeof crmRenderList==='function')crmRenderList();
        }
      }catch(_){}
    }
  }catch(e){console.error('[ServeWisely v22] paintNow',e);}
  var t1=(window.performance&&performance.now)?performance.now():Date.now();
  window.__swV22.lastPaintMs=Math.round((t1-t0)*10)/10;
  window.__swV22.lastPaintPage=p;
}
function reconcile(){
  /* background only: signature-guarded renders, no flicker */
  try{if(window.rtAdapter)window.rtAdapter.softRefresh();}catch(_){}
  try{if(typeof loadAll==='function')loadAll();}catch(_){}
}
try{
  var _show22=show;
  show=function(p){
    var prev=curPage(),restored=false;
    if(!IS_ADMIN&&prev&&prev!==p){
      if(CACHE_PAGES[prev]&&
         !(window.__swInteractBusy&&__swInteractBusy(document.body)))
        stash(prev);
      if(CACHE_PAGES[p])restored=restore(p);
    }
    var r=_show22(p);
    paintNow(p);
    if(restored&&(p===INBOX||p==='customers'))reconcile();
    return r;
  };
}catch(e){console.error('[ServeWisely v22] show wrap',e);}
/* every list rebuild is decorated in the same frame, not on a timer */
['renderConvList','renderConversations'].forEach(function(name){
  try{
    if(typeof window[name]==='function'&&!window[name].__sw22){
      var orig=window[name];
      var wrapped=function(){
        var r=orig.apply(this,arguments);
        paintTags();
        if(window.__swFilters)__swFilters.refresh(false);
        return r;
      };
      wrapped.__sw22=true;window[name]=wrapped;
    }
  }catch(_){}
});
/* composer tools appear with the chat, not 700ms later */
['openGuest','openThread'].forEach(function(name){
  try{
    if(typeof window[name]==='function'&&!window[name].__sw22){
      var orig2=window[name];
      var wrapped2=function(){
        var r=orig2.apply(this,arguments);
        ensureComposerTools();
        return r;
      };
      wrapped2.__sw22=true;window[name]=wrapped2;
    }
  }catch(_){}
});

/* ==================================================================
   2. VOICE NOTES (send)
   ================================================================== */
var VOICE={state:'idle',rec:null,stream:null,chunks:[],blob:null,
  mime:'',startedAt:0,duration:0,timer:null,url:null,analyser:null,raf:0};
var MAX_VOICE_SEC=300,MAX_VOICE_BYTES=16*1024*1024;
function composer(){return $(IS_ADMIN?'manualText':'replyText');}
function fmtDur(sec){sec=Math.max(0,Math.round(sec));
  return Math.floor(sec/60)+':'+('0'+(sec%60)).slice(-2);}
function pickMime(){
  var prefs=['audio/ogg;codecs=opus','audio/ogg','audio/mp4',
             'audio/mpeg','audio/webm;codecs=opus','audio/webm'];
  if(typeof MediaRecorder==='undefined')return '';
  for(var i=0;i<prefs.length;i++){
    try{if(MediaRecorder.isTypeSupported(prefs[i]))return prefs[i];}catch(_){}
  }
  return '';
}
function voiceSupported(){
  return !!(navigator.mediaDevices&&navigator.mediaDevices.getUserMedia&&
            typeof MediaRecorder!=='undefined');
}
function ensureComposerTools(){
  var box=composer();if(!box)return;
  var row=box.closest('.row')||box.parentElement;if(!row)return;
  /* attachment button now (v17 re-wires it identically when its tick runs) */
  var attach=null;
  row.querySelectorAll('button').forEach(function(b){
    if(b.textContent.trim()==='📎')attach=b;});
  if(!attach){
    attach=document.createElement('button');attach.type='button';
    attach.className='btn ghost sm';attach.textContent='📎';
    attach.title='Attach image, document, audio or video';
    attach.setAttribute('aria-label','Attach file');
    row.insertBefore(attach,box);
    attach.onclick=function(){
      var inp=document.createElement('input');inp.type='file';
      inp.accept='image/jpeg,image/png,image/webp,audio/*,video/mp4,video/3gpp,.pdf,.doc,.docx,.xls,.xlsx,.ppt,.pptx,.txt,.csv';
      inp.onchange=function(){
        if(window.__swV17)__swV17.pickFile(inp.files&&inp.files[0]);};
      inp.click();
    };
  }
  if(window.__swV21)__swV21.ensureEmoji();
  ensureVoiceBtn(row,box,attach);
}
function ensureVoiceBtn(row,box,attach){
  var btn=$('swVoiceBtn');
  if(btn&&row.contains(btn))return;
  if(btn)btn.remove();
  btn=document.createElement('button');
  btn.type='button';btn.id='swVoiceBtn';btn.className='btn ghost sm';
  btn.textContent='🎤';btn.title='Record a voice note';
  btn.setAttribute('aria-label','Record a voice note');
  btn.onclick=function(){
    if(VOICE.state==='idle')startRecording();
    else if(VOICE.state==='recording')stopToPreview();
  };
  if(attach&&attach.nextSibling)row.insertBefore(btn,attach.nextSibling);
  else if(attach)row.appendChild(btn);
  else row.insertBefore(btn,box);
}
function voiceBar(){
  var bar=$('swVoiceBar');if(bar)return bar;
  var box=composer();if(!box)return null;
  bar=document.createElement('div');bar.id='swVoiceBar';
  var wrap=box.closest('.row')||box.parentElement;
  wrap.parentElement.insertBefore(bar,wrap);
  return bar;
}
function removeVoiceBar(){var b=$('swVoiceBar');if(b)b.remove();}
function setVoiceBtn(){
  var btn=$('swVoiceBtn');if(!btn)return;
  btn.classList.toggle('rec',VOICE.state==='recording');
  btn.textContent=VOICE.state==='recording'?'⏹':'🎤';
  btn.title=VOICE.state==='recording'?'Stop recording':'Record a voice note';
}
function levelLoop(){
  var lv=$('swVoiceLevel');if(!lv||!VOICE.analyser)return;
  var data=new Uint8Array(VOICE.analyser.frequencyBinCount);
  VOICE.analyser.getByteFrequencyData(data);
  var bars=lv.children;
  for(var i=0;i<bars.length;i++){
    var v=data[Math.floor(i/bars.length*data.length)]||0;
    bars[i].style.height=Math.max(3,Math.round(v/255*22))+'px';
  }
  VOICE.raf=requestAnimationFrame(levelLoop);
}
async function startRecording(){
  if(!cur()){say('Open a guest chat first',true);return;}
  if(!voiceSupported()){
    say('Voice recording is not supported in this browser. '+
        'On iPhone/iPad use Safari 14.3+ or attach an audio file with 📎.',true);
    return;
  }
  var stream;
  try{
    stream=await navigator.mediaDevices.getUserMedia({audio:true});
  }catch(e){
    if(e&&(e.name==='NotAllowedError'||e.name==='SecurityError'))
      say('Microphone permission was blocked. Allow microphone access '+
          'for this site in your browser settings, then tap 🎤 again.',true);
    else if(e&&e.name==='NotFoundError')
      say('No microphone was found on this device.',true);
    else say('Could not start recording: '+((e&&e.message)||e),true);
    return;
  }
  VOICE.stream=stream;VOICE.chunks=[];VOICE.blob=null;
  VOICE.mime=pickMime();
  try{
    VOICE.rec=VOICE.mime?new MediaRecorder(stream,{mimeType:VOICE.mime})
                        :new MediaRecorder(stream);
  }catch(e){
    stopTracks();
    say('Could not start recording: '+e.message,true);return;
  }
  VOICE.mime=VOICE.rec.mimeType||VOICE.mime||'audio/ogg';
  VOICE.rec.ondataavailable=function(ev){
    if(ev.data&&ev.data.size)VOICE.chunks.push(ev.data);};
  VOICE.rec.onstop=function(){finishRecording();};
  VOICE.state='recording';VOICE.startedAt=Date.now();VOICE.duration=0;
  VOICE.rec.start(250);
  setVoiceBtn();
  var bar=voiceBar();
  if(bar){
    bar.innerHTML='<span class="dot"></span><b>Recording</b>'+
      '<span id="swVoiceTime">0:00</span>'+
      '<span id="swVoiceLevel">'+new Array(25).join('<i></i>')+'</span>'+
      '<button type="button" class="btn sm" id="swVoiceStop">⏹ Stop</button>'+
      '<button type="button" class="btn ghost sm" id="swVoiceCancel">✕ Cancel</button>';
    $('swVoiceStop').onclick=stopToPreview;
    $('swVoiceCancel').onclick=cancelRecording;
  }
  try{
    var AC=window.AudioContext||window.webkitAudioContext;
    if(AC){
      var ctx=new AC();
      var src=ctx.createMediaStreamSource(stream);
      VOICE.analyser=ctx.createAnalyser();VOICE.analyser.fftSize=64;
      src.connect(VOICE.analyser);levelLoop();
    }
  }catch(_){VOICE.analyser=null;}
  VOICE.timer=setInterval(function(){
    VOICE.duration=(Date.now()-VOICE.startedAt)/1000;
    var el=$('swVoiceTime');
    if(el)el.textContent=fmtDur(VOICE.duration);
    if(VOICE.duration>=MAX_VOICE_SEC){
      say('Voice note limit is 5 minutes — stopping here.');
      stopToPreview();
    }
  },250);
}
function stopTracks(){
  if(VOICE.stream)VOICE.stream.getTracks().forEach(function(t){
    try{t.stop();}catch(_){}});
  VOICE.stream=null;
  if(VOICE.raf)cancelAnimationFrame(VOICE.raf);
  VOICE.raf=0;VOICE.analyser=null;
  if(VOICE.timer)clearInterval(VOICE.timer);
  VOICE.timer=null;
}
function stopToPreview(){
  if(VOICE.state!=='recording'||!VOICE.rec)return;
  VOICE.duration=(Date.now()-VOICE.startedAt)/1000;
  VOICE.state='preview';
  try{VOICE.rec.stop();}catch(_){finishRecording();}
}
function finishRecording(){
  stopTracks();setVoiceBtn();
  if(VOICE.state==='idle')return; /* cancelled */
  VOICE.state='preview';
  VOICE.blob=new Blob(VOICE.chunks,{type:VOICE.mime});
  if(VOICE.url)URL.revokeObjectURL(VOICE.url);
  VOICE.url=URL.createObjectURL(VOICE.blob);
  var bar=voiceBar();if(!bar)return;
  /* v25: WebM recordings are transcoded to OGG/Opus on the server */
  bar.innerHTML='<span style="font-size:20px">🎤</span>'+
    '<audio controls src="'+VOICE.url+'"></audio>'+
    '<span style="color:var(--muted,#93a4c4);font-size:13px">'+
      fmtDur(VOICE.duration)+'</span>'+
    '<button type="button" class="btn sm" id="swVoiceSend">Send voice note</button>'+
    '<button type="button" class="btn ghost sm" id="swVoiceDelete">🗑 Delete</button>';
  $('swVoiceSend').onclick=sendVoice;
  $('swVoiceDelete').onclick=cancelRecording;
}
function cancelRecording(){
  var was=VOICE.state;
  VOICE.state='idle';VOICE.blob=null;VOICE.chunks=[];
  if(VOICE.rec&&was==='recording'){try{VOICE.rec.stop();}catch(_){}}
  VOICE.rec=null;stopTracks();setVoiceBtn();removeVoiceBar();
  if(VOICE.url){URL.revokeObjectURL(VOICE.url);VOICE.url=null;}
}
async function sendVoice(){
  var c=cur(),blob=VOICE.blob;
  if(!c||!blob)return;
  if(blob.size>MAX_VOICE_BYTES){
    say('Voice note too large for WhatsApp (max 16MB). Record a shorter one.',true);
    return;
  }
  var btn=$('swVoiceSend');
  if(btn){btn.disabled=true;btn.textContent='Sending…';}
  try{
    var buf=await blob.arrayBuffer();
    var bytes=new Uint8Array(buf),bin='';
    for(var i=0;i<bytes.length;i+=32768)
      bin+=String.fromCharCode.apply(null,bytes.subarray(i,i+32768));
    var ext=/mp4|m4a/.test(VOICE.mime)?'m4a':/mpeg/.test(VOICE.mime)?'mp3':
            /webm/.test(VOICE.mime)?'webm':'ogg';
    var body={guest:c.guest,filename:'voice-note.'+ext,mime:VOICE.mime,
      voice:true,duration_sec:Math.round(VOICE.duration),
      data_base64:btoa(bin)};
    if(IS_ADMIN)body.business_id=curBid();
    var r=await api(API+'/attachment',{method:'POST',body:JSON.stringify(body)});
    cancelRecording();
    if(typeof r.paused==='boolean'){c.paused=r.paused;
      if(window.__swSyncPause)__swSyncPause();
      if(window.RT&&typeof rtPauseNote==='function')rtPauseNote(r.paused);}
    if(r.status==='sent')
      say('Voice note sent on WhatsApp ✓✓'+(r.paused?' · AI paused, you took over':''));
    else
      say('Voice note delivery failed: '+(r.error||'unknown error')+
          ' — use Retry on the bubble',true);
    reconcile();
    if(typeof rtPollThread==='function')rtPollThread(true);
  }catch(e){
    if(btn){btn.disabled=false;btn.textContent='Send voice note';}
    say('Voice note failed: '+e.message,true);
  }
}

/* ==================================================================
   3. NOTES FIELD: auto-grow downward, resize vertical only (CSS)
   ================================================================== */
document.addEventListener('input',function(e){
  var t=e.target;
  if(t&&(t.id==='cu_notes'||t.id==='gp_notes')){
    t.style.height='auto';
    t.style.height=Math.min(320,Math.max(110,t.scrollHeight))+'px';
  }
},true);

window.__swV22={paintNow:paintNow,paintTags:paintTags,stash:stash,
  restore:restore,ensureComposerTools:ensureComposerTools,
  startRecording:startRecording,stopToPreview:stopToPreview,
  cancelRecording:cancelRecording,sendVoice:sendVoice,pickMime:pickMime,
  voiceSupported:voiceSupported,fmtDur:fmtDur,
  _voice:function(){return VOICE;},
  lastPaintMs:null,lastPaintPage:null};
setTimeout(function(){try{paintNow(curPage());}catch(_){}},300);
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V22_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V22_OVERLAY + "</body>")


# ------------------------------------------------------------ v23 profiles/avatars
V23_OVERLAY = r"""<style>
/* v23 profiles/avatars */
.sw-ava{position:relative;display:inline-flex;align-items:center;justify-content:center;border-radius:50%;color:#fff;font-weight:800;flex:0 0 auto;overflow:visible;vertical-align:middle}
.sw-ava img{width:100%;height:100%;border-radius:50%;object-fit:cover;display:block}
.sw-ava.vip{box-shadow:0 0 0 2px var(--panel,#111a2e),0 0 0 4px #f5a623}
.sw-ava .sw-dot{position:absolute;right:-1px;bottom:-1px;width:26%;height:26%;min-width:8px;min-height:8px;border-radius:50%;border:2px solid var(--panel,#111a2e);background:#64748b;z-index:2}
.sw-ava .sw-dot.on{background:#22c55e}
.sw-ava .sw-risk{position:absolute;right:-1px;top:-1px;width:24%;height:24%;min-width:8px;min-height:8px;border-radius:50%;border:2px solid var(--panel,#111a2e);background:#f0524f;z-index:2}
.sw-mini{width:18px;height:18px;font-size:8px;margin-right:5px}
.sw-prof-fields{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:10px;margin:10px 0}
.sw-photo-row{display:flex;gap:12px;align-items:center;flex-wrap:wrap;margin:8px 0}
.sw-photo-row input[type=file]{max-width:230px}
#swSearchBox .sw-hit{display:flex;gap:10px;align-items:center}
.alert-card .sw-alert-ava{margin-right:8px}
.bubble small .sw-ava{margin-right:5px}
.sys-pill .sw-ava{margin-right:6px}
</style>
<script>
(function(){
"use strict";
var IS_ADMIN=!!document.querySelector('nav button[data-view]');
var API=IS_ADMIN?'/admin/api':'/portal/api';
function $(id){return document.getElementById(id);}
function esc(x){return String(x==null?'':x).replace(/[&<>"']/g,function(c){return{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});}
function token(){return localStorage.getItem(IS_ADMIN?'sw_admin_token':'sw_portal_token')||'';}
function api(path,opts){opts=opts||{};opts.headers=Object.assign({'Content-Type':'application/json','Authorization':'Bearer '+token()},opts.headers||{});
  return fetch(path,opts).then(function(r){return r.json().catch(function(){return{};}).then(function(d){if(!r.ok)throw new Error(d.error||('HTTP '+r.status));return d;});});}
function toast23(m,err){if(window.toast)toast(m,err);}
var PALETTE=['#0ea5a4','#2563eb','#7c3aed','#db2777','#ea580c','#16a34a','#0891b2','#4f46e5','#b45309','#be185d'];
function colorFor(seed){var h=0,s=String(seed||'?');for(var i=0;i<s.length;i++)h=(h*31+s.charCodeAt(i))>>>0;return PALETTE[h%PALETTE.length];}
function initials(name,phone){var n=String(name||'').trim();
  if(n){var w=n.split(/\s+/).filter(Boolean);return ((w[0]||'')[0]+(w[1]?(w[1][0]):'')).toUpperCase()||'?';}
  var d=String(phone||'').replace(/\D/g,'');return d?d.slice(-2):'?';}
function avaHTML(o,size){o=o||{};size=size||42;
  var name=o.name||o.guest_name||'',phone=o.phone||o.guest_number||'';
  var img=o.avatar||o.guest_avatar||'';
  var bg=o.color||o.avatar_color||colorFor(phone||name);
  var inner=img?'<img src="'+esc(img)+'" alt="">':esc(initials(name,phone));
  var dot=(o.online!=null)?'<span class="sw-dot'+(o.online?' on':'')+'" title="'+(o.online?'Online':'Offline')+'"></span>':'';
  var risk=(o.risk!=null&&+o.risk>=60)?'<span class="sw-risk" title="High risk '+esc(o.risk)+'%"></span>':'';
  return '<span class="sw-ava'+(o.vip?' vip':'')+'" title="'+esc(name||('+'+phone))+
    '" style="width:'+size+'px;height:'+size+'px;flex-basis:'+size+'px;font-size:'+Math.max(9,Math.round(size*0.36))+'px;background:'+esc(bg)+'">'+inner+dot+risk+'</span>';}
window.swAvatarHTML=avaHTML;window.swAvatarColor=colorFor;window.swInitials=initials;
/* Customers list/detail/new-chat picker all render via crmAvatar */
if(typeof window.crmAvatar==='function'||typeof crmAvatar==='function'){
  window.crmAvatar=function(c,size){c=c||{};return avaHTML({name:c.name,phone:c.phone,avatar:c.avatar,vip:c.vip,risk:(c.last_risk!=null?c.last_risk:c.max_risk)},size||42);};
}
/* ---- photo resize: center-crop 160px JPEG, target <=~30KB ---- */
function resizePhoto(file,cb){
  if(!file)return;
  if(!/^image\//.test(file.type)){toast23('Please choose an image file',true);return;}
  var url=URL.createObjectURL(file),img=new Image();
  img.onload=function(){URL.revokeObjectURL(url);
    var size=160,q=0.82,out='';
    for(var t=0;t<5;t++){
      var cv=document.createElement('canvas');cv.width=size;cv.height=size;
      var ctx=cv.getContext('2d'),sc=Math.max(size/img.width,size/img.height);
      var w=img.width*sc,h=img.height*sc;
      ctx.drawImage(img,(size-w)/2,(size-h)/2,w,h);
      out=cv.toDataURL('image/jpeg',q);
      if(out.length<=44000)break;
      q-=0.14;if(q<0.45){size=112;q=0.7;}
    }
    cb(out);};
  img.onerror=function(){URL.revokeObjectURL(url);toast23('Could not read that image',true);};
  img.src=url;
}
window.swResizePhoto=resizePhoto;
function photoFieldHTML(prefix,current,label){
  return '<div class="sw-photo-row" id="'+prefix+'_row">'+avaHTML({avatar:current,name:label||'?'},54)+
   '<div><label style="display:block;margin-bottom:4px">Profile photo</label>'+
   '<input type="file" id="'+prefix+'_file" accept="image/png,image/jpeg,image/webp,image/gif"> '+
   '<button type="button" class="btn ghost sm" id="'+prefix+'_remove">Remove photo</button>'+
   '<div style="color:var(--muted,#93a4c4);font-size:12px;margin-top:3px">Round photo shown in chats. No photo = colored initials.</div></div></div>';
}
function wirePhoto(prefix,get,set){
  var f=$(prefix+'_file');if(!f||f.dataset.wired)return;f.dataset.wired='1';
  f.onchange=function(){resizePhoto(f.files[0],function(d){set(d);refreshPhoto(prefix,d);});};
  var r=$(prefix+'_remove');if(r)r.onclick=function(){set('');refreshPhoto(prefix,'');};
}
function refreshPhoto(prefix,data){
  var row=$(prefix+'_row');if(!row)return;
  var old=row.querySelector('.sw-ava');
  if(old){var tmp=document.createElement('div');tmp.innerHTML=avaHTML({avatar:data,name:'?'},54);
    row.replaceChild(tmp.firstChild,old);}
}
/* ---- directory (team members incl. owner) ---- */
var DIR={members:[],byKey:{},byName:{},at:0,me:null};
function bizId(){if(!IS_ADMIN){try{return (typeof MY_BID!=='undefined')?MY_BID:null;}catch(_){return null;}}
  var sel=$('bizFilter');if(sel&&sel.value)return +sel.value;
  try{return (typeof current!=='undefined'&&current&&current.bid)||null;}catch(_){return null;}}
function loadDir(force){
  if(!token())return;
  if(!force&&Date.now()-DIR.at<(DIR.members.length?20000:3000))return;
  var bid=bizId();if(IS_ADMIN&&!bid)return;
  DIR.at=Date.now();
  api(API+'/team'+(IS_ADMIN?'?business_id='+bid:'')).then(function(d){
    DIR.members=d.members||[];DIR.byKey={};DIR.byName={};
    DIR.members.forEach(function(m){DIR.byKey[m.assignee_key]=m;DIR.byName[m.name]=m;});
  }).catch(function(){
    /* Agents without team.view still need author avatars: chat/meta
       (inbox.view) carries the member directory for the open chat. */
    var guest=null;try{guest=(typeof current!=='undefined'&&current)?current.guest:null;}catch(_){}
    if(!guest)return;
    api(API+'/chat/meta?guest='+encodeURIComponent(guest)+
        (IS_ADMIN&&bid?'&business_id='+bid:'')).then(function(d){
      DIR.members=d.members||[];DIR.byKey={};DIR.byName={};
      DIR.members.forEach(function(m){DIR.byKey[m.assignee_key]=m;DIR.byName[m.name]=m;});
    }).catch(function(){});
  });
  if(!IS_ADMIN&&!DIR.me)api(API+'/me').then(function(d){DIR.me=d;}).catch(function(){});
}
function convOf(phone){try{return (typeof convs!=='undefined'?convs:[]).find(function(c){return c.guest_number===phone;})||null;}catch(_){return null;}}
function custOf(phone){try{return (typeof CRM!=='undefined'&&CRM.list?CRM.list:[]).find(function(c){return c.phone===phone;})||null;}catch(_){return null;}}
function guestInfo(phone){
  var c=convOf(phone),cu=custOf(phone);
  return {name:(c&&c.guest_name)||(cu&&cu.name)||'',phone:phone,
    avatar:(c&&c.guest_avatar)||(cu&&cu.avatar)||'',
    wa_name:(c&&c.guest_wa_name)||(cu&&cu.wa_name)||'',
    vip:(c&&c.vip)||(cu&&cu.vip),risk:c?c.latest_risk:(cu?cu.last_risk:null)};
}
/* ---- fetch merge: profile fields into team/customer saves ---- */
if(!window.__sw23Fetch){
  window.__sw23Fetch=true;
  var _fetch=window.fetch;
  window.fetch=function(url,opts){
    try{
      var u=String(url||'');
      if(opts&&opts.body&&typeof opts.body==='string'&&
         /\/(team\/create|team\/update|customers\/create|customers\/update)$/.test(u.split('?')[0])){
        var body=JSON.parse(opts.body);
        if(/team\/create$/.test(u)&&$('tm_title')){
          body.title=$('tm_title').value.trim();body.phone=$('tm_phone').value.trim();
          body.email=$('tm_email').value.trim();body.bio=$('tm_bio').value.trim();
          body.avatar=window.__swTmAvatar||'';
        }
        if(/team\/update$/.test(u)&&body.id){
          var card=document.querySelector('.team-card[data-member="'+body.id+'"]');
          var box=card&&card.querySelector('.member-edit');
          if(box&&box.querySelector('.me-title')){
            body.title=box.querySelector('.me-title').value.trim();
            body.phone=box.querySelector('.me-phone').value.trim();
            body.email=box.querySelector('.me-email').value.trim();
            body.bio=box.querySelector('.me-bio').value.trim();
            body.avatar=box.dataset.avatar||'';
          }
        }
        if(/customers\/(create|update)$/.test(u)&&$('cu_phone')){
          body.avatar=window.__swCustAvatar||'';
        }
        opts=Object.assign({},opts,{body:JSON.stringify(body)});
      }
    }catch(_){}
    return _fetch.call(this,url,opts);
  };
}
/* ---- decorate: guest list ---- */
function decorateList(){
  document.querySelectorAll('#convList .guest').forEach(function(item){
    var m=item.textContent.match(/\+?(\d{9,15})/);if(!m)return;
    var g=guestInfo(m[1]),av=item.querySelector('.avatar');if(!av)return;
    var sig=m[1]+'|'+g.name+'|'+(g.avatar?g.avatar.length:0)+'|'+(g.vip?1:0)+'|'+(g.risk>=60?1:0);
    if(av.dataset.sw23!==sig){
      av.dataset.sw23=sig;
      var unread=av.querySelector('.unread');
      av.innerHTML=avaHTML(g,42)+(unread?'<span class="unread"></span>':'');
      av.style.background='transparent';av.style.overflow='visible';
    }
    /* assignee mini avatar in tag chip */
    var c=convOf(m[1]),tag=item.querySelector('.assign-tag .tagchip');
    if(c&&c.assigned_name&&tag&&!tag.querySelector('.sw-ava')){
      var mem=DIR.byKey[c.assigned_key]||DIR.byName[c.assigned_name]||{};
      var tmp=document.createElement('span');
      tmp.innerHTML=avaHTML({name:c.assigned_name,avatar:c.assigned_avatar||mem.avatar,
        color:c.assigned_color||mem.avatar_color,online:c.assigned_online},18);
      tag.insertBefore(tmp.firstChild,tag.firstChild);
    }
  });
}
/* ---- decorate: thread header ---- */
function decorateHeader(){
  var card=$('threadCard');if(!card)return;
  var guest=null;try{guest=(typeof current!=='undefined'&&current)?current.guest:null;}catch(_){}
  if(!guest)return;
  var head=card.querySelector(':scope > .row')||card.querySelector('#threadWrap > .row');if(!head)return;
  var g=guestInfo(guest);
  var sig=guest+'|'+g.name+'|'+(g.avatar?g.avatar.length:0)+'|'+(g.vip?1:0);
  var slot=$('swThreadAva');
  if(!slot){slot=document.createElement('span');slot.id='swThreadAva';
    slot.style.cssText='display:inline-flex;margin-right:10px';
    head.insertBefore(slot,head.firstChild);}
  if(slot.dataset.sig!==sig){slot.dataset.sig=sig;slot.innerHTML=avaHTML(g,46);}
  var nameEl=$('swThreadName');
  if(g.name&&!nameEl){nameEl=document.createElement('div');nameEl.id='swThreadName';
    nameEl.style.cssText='font-weight:800;font-size:15px';
    var titleBox=head.children[1]||head.firstChild;
    if(titleBox)titleBox.insertBefore(nameEl,titleBox.firstChild);}
  if(nameEl&&nameEl.textContent!==g.name)nameEl.textContent=g.name;
}
/* ---- decorate: guest details panel + photo upload ---- */
function decorateDetails(){
  var panel=$('rtGuestPanel');if(!panel||!$('gp_save'))return;
  var guest=null;try{guest=(typeof current!=='undefined'&&current)?current.guest:null;}catch(_){}
  if(!guest){var m=panel.textContent.match(/\+(\d{9,15})/);guest=m&&m[1];}
  if(!guest)return;
  var g=guestInfo(guest);
  var sig=guest+'|'+g.name+'|'+g.wa_name+'|'+(g.avatar?g.avatar.length:0);
  var slot=$('swGuestProf');
  if(slot&&slot.dataset.sig===sig)return;
  if(slot)slot.remove();
  slot=document.createElement('div');slot.id='swGuestProf';slot.dataset.sig=sig;
  slot.innerHTML='<div class="sw-photo-row">'+avaHTML(g,64)+
    '<div><b style="font-size:16px">'+esc(g.name||('Guest +'+guest))+'</b>'+(g.vip?' ⭐ VIP':'')+
    '<div style="color:var(--muted,#93a4c4);font-size:13px">+'+esc(guest)+'</div>'+
    (g.wa_name&&g.wa_name!==g.name?'<div style="color:var(--muted,#93a4c4);font-size:13px">WhatsApp name: '+esc(g.wa_name)+'</div>':'')+
    '</div></div>'+
    '<div class="sw-photo-row"><input type="file" id="swGuestPhotoFile" accept="image/png,image/jpeg,image/webp,image/gif" style="max-width:230px">'+
    (g.avatar?'<button type="button" class="btn ghost sm" id="swGuestPhotoRemove">Remove photo</button>':'')+'</div>'+
    '<div style="color:var(--muted,#93a4c4);font-size:12px;margin-bottom:8px">WhatsApp does not share guest profile photos through its API — upload a photo here, or the colored initials circle shows automatically.</div>';
  var firstRow=panel.querySelector(':scope > .row');
  if(firstRow&&firstRow.nextSibling)panel.insertBefore(slot,firstRow.nextSibling);
  else panel.insertBefore(slot,panel.firstChild);
  function saveAvatar(data){
    var body={guest:guest,avatar:data,
      name:$('gp_name')?$('gp_name').value:g.name,
      tags:$('gp_tags')?$('gp_tags').value:'',
      notes:$('gp_notes')?$('gp_notes').value:'',
      vip:$('gp_vip')?$('gp_vip').checked:!!g.vip};
    if(IS_ADMIN)body.business_id=bizId();
    api(API+'/guest/update',{method:'POST',body:JSON.stringify(body)}).then(function(){
      toast23(data?'Guest photo saved':'Guest photo removed');
      var c=convOf(guest);if(c)c.guest_avatar=data;
      slot.remove();
      if(window.rtAdapter&&rtAdapter.softRefresh)rtAdapter.softRefresh();
    }).catch(function(e){toast23(e.message,true);});
  }
  var f=$('swGuestPhotoFile');
  if(f)f.onchange=function(){resizePhoto(f.files[0],saveAvatar);};
  var r=$('swGuestPhotoRemove');if(r)r.onclick=function(){saveAvatar('');};
}
/* ---- decorate: assignment bar ---- */
function decorateAssign(){
  var bar=$('assignBar');if(!bar)return;
  var sel=$('assignSel');
  if(sel){var pend=sel.querySelector('option[value="owner:0"]');if(pend)pend.remove();}
  if(sel&&!(window.__swInteractBusy&&__swInteractBusy(bar))){
    [].forEach.call(sel.options,function(op){
      var mem=DIR.byKey[op.value];if(!mem)return;
      var want=(mem.online?'🟢 ':'⚪ ')+mem.name+(mem.title?' · '+mem.title:'')+' ('+mem.role+')';
      if(op.textContent!==want)op.textContent=want;
    });
  }
  var guest=null;try{guest=(typeof current!=='undefined'&&current)?current.guest:null;}catch(_){}
  var c=guest?convOf(guest):null;
  var line=bar.querySelector(':scope > div');
  if(line&&c&&c.assigned_name&&!line.querySelector('.sw-ava')){
    var mem=DIR.byKey[c.assigned_key]||DIR.byName[c.assigned_name]||{};
    var tmp=document.createElement('span');
    tmp.innerHTML=avaHTML({name:c.assigned_name,avatar:c.assigned_avatar||mem.avatar,
      color:c.assigned_color||mem.avatar_color,online:c.assigned_online},24);
    line.insertBefore(tmp.firstChild,line.firstChild);
  }
  var btn=$('assignHeadBtn');
  if(btn&&c&&c.assigned_name){
    /* v30: signature-guarded — chip already in final form from
       ensureAssignHeadBtn; rebuild only if assignee/avatar changed. */
    var bsig=(c.assigned_key||'')+'|'+c.assigned_name+'|'+
      ((c.assigned_avatar)?c.assigned_avatar.length:0)+'|'+(c.assigned_online?1:0);
    if(btn.dataset.sw23assign!==bsig){
      btn.dataset.sw23assign=bsig;btn.dataset.assignSig=bsig;
      var mem2=DIR.byKey[c.assigned_key]||DIR.byName[c.assigned_name]||{};
      btn.innerHTML='';
      var t=document.createElement('span');
      t.innerHTML=avaHTML({name:c.assigned_name,avatar:c.assigned_avatar||mem2.avatar,
        color:c.assigned_color||mem2.avatar_color,online:c.assigned_online},20);
      btn.appendChild(t);
      var nm=document.createElement('span');
      nm.textContent=c.assigned_name.split(/\s+/)[0];
      btn.appendChild(nm);
    }
  }
}
/* ---- decorate: bubbles + system pills ---- */
function memberByTextName(name){return DIR.byName[name]||null;}
function decorateBubbles(){
  document.querySelectorAll('#thread .bubble.manual small, #thread .bubble.note small').forEach(function(sm){
    if(sm.querySelector('.sw-ava'))return;
    var m=sm.textContent.match(/(?:↩️|📝)\s*(.+?)\s+(?:replied|·)/);
    if(!m)return;
    var mem=memberByTextName(m[1].trim());
    var tmp=document.createElement('span');
    tmp.innerHTML=avaHTML({name:m[1].trim(),avatar:mem&&mem.avatar,color:mem&&mem.avatar_color},18);
    sm.insertBefore(tmp.firstChild,sm.firstChild);
  });
  /* v30: system pills are plain labels (emoji + text) like before —
     NO avatar/image inside pills. Bubble author avatars above stay. */
}
/* ---- decorate: search hits + alerts ---- */
function decorateSearchAlerts(){
  document.querySelectorAll('#swSearchBox .sw-hit').forEach(function(hit){
    if(hit.querySelector('.sw-ava'))return;
    var m=hit.textContent.match(/\+?(\d{9,15})/);if(!m)return;
    var tmp=document.createElement('span');
    tmp.innerHTML=avaHTML(guestInfo(m[1]),36);
    hit.insertBefore(tmp.firstChild,hit.firstChild);
  });
  var alertList=[];try{alertList=(typeof alerts!=='undefined')?alerts:[];}catch(_){}
  document.querySelectorAll('.alert-card').forEach(function(card,i){
    if(card.querySelector('.sw-alert-ava'))return;
    var a=alertList[i],guest=a&&a.guest_number;
    if(!guest){var m=card.textContent.match(/Guest \+(\d{9,15})/);guest=m&&m[1];}
    if(!guest)return;
    var g=guestInfo(guest);
    if(a){g.avatar=a.guest_avatar||g.avatar;g.name=a.guest_name||g.name;g.vip=a.guest_vip;}
    var tmp=document.createElement('span');tmp.className='sw-alert-ava';
    tmp.innerHTML=avaHTML(g,40);
    var head=card.querySelector(':scope > .row')||card.firstChild;
    if(head)head.insertBefore(tmp,head.firstChild);
  });
}
/* ---- team page: cards, add form, edit form, owner edit, activity ---- */
function decorateTeam(){
  document.querySelectorAll('.team-card').forEach(function(card){
    var nameEl=card.querySelector('b');if(!nameEl)return;
    var mem=DIR.byName[nameEl.textContent.trim()]||
      DIR.members.find(function(x){return String(x.id)===card.dataset.member&&!x.is_owner;});
    var ava=card.querySelector('.ava');
    if(ava&&mem){
      var sig=mem.assignee_key+'|'+(mem.avatar?mem.avatar.length:0)+'|'+(mem.online?1:0);
      if(ava.dataset.sw23!==sig){ava.dataset.sw23=sig;
        ava.innerHTML=avaHTML({name:mem.name,avatar:mem.avatar,color:mem.avatar_color,online:mem.online},44);
        ava.style.background='transparent';ava.style.width='44px';ava.style.height='44px';}
    }
    if(mem&&!card.querySelector('.sw-prof-line')){
      var bits=[mem.title,mem.phone,mem.email].filter(Boolean);
      if(bits.length||mem.bio){
        var line=document.createElement('div');line.className='sw-prof-line';
        line.style.cssText='opacity:.85;font-size:13px;margin-top:3px';
        line.textContent=bits.join(' · ')+(mem.bio?(bits.length?' — ':'')+mem.bio:'');
        var host=nameEl.parentElement;if(host)host.appendChild(line);
      }
    }
    /* owner profile edit */
    if(mem&&mem.is_owner&&!card.querySelector('.sw-owner-edit')){
      var wrap=document.createElement('div');wrap.className='sw-owner-edit';
      wrap.style.marginTop='10px';
      wrap.innerHTML='<button type="button" class="btn ghost sm">✏️ Edit owner profile</button>'+
        '<div class="sw-owner-form hidden" style="margin-top:10px">'+
        photoFieldHTML('swOwner',mem.avatar,mem.name)+
        '<div class="sw-prof-fields">'+
        '<input class="ow-name" placeholder="Owner display name" value="'+esc(mem.name)+'">'+
        '<input class="ow-title" placeholder="Job title (e.g. Owner / Manager)" value="'+esc(mem.title||'')+'">'+
        '<input class="ow-phone" placeholder="Phone" value="'+esc(mem.phone||'')+'">'+
        '<input class="ow-email" placeholder="Email" value="'+esc(mem.email||'')+'"></div>'+
        '<button type="button" class="btn sm ow-save">Save owner profile</button></div>';
      card.appendChild(wrap);
      window.__swOwnerAvatar=mem.avatar||'';
      wirePhoto('swOwner',function(){return window.__swOwnerAvatar;},
        function(d){window.__swOwnerAvatar=d;});
      wrap.querySelector('button').onclick=function(){
        wrap.querySelector('.sw-owner-form').classList.toggle('hidden');};
      wrap.querySelector('.ow-save').onclick=function(){
        var body={owner_name:wrap.querySelector('.ow-name').value.trim(),
          owner_title:wrap.querySelector('.ow-title').value.trim(),
          owner_phone:wrap.querySelector('.ow-phone').value.trim(),
          owner_email:wrap.querySelector('.ow-email').value.trim(),
          owner_avatar:window.__swOwnerAvatar||''};
        if(IS_ADMIN)body.business_id=bizId();
        api(API+'/team/owner-profile',{method:'POST',body:JSON.stringify(body)})
          .then(function(){toast23('Owner profile saved');DIR.at=0;loadDir(true);
            if(window.__swTeam&&__swTeam.loadTeam)setTimeout(__swTeam.loadTeam,350);})
          .catch(function(e){toast23(e.message,true);});
      };
    }
    /* member edit profile fields */
    var box=card.querySelector('.member-edit');
    if(box&&box.innerHTML&&mem&&!mem.is_owner&&!box.querySelector('.me-title')){
      box.dataset.avatar=mem.avatar||'';
      var div=document.createElement('div');
      div.innerHTML=photoFieldHTML('swMe'+mem.id,mem.avatar,mem.name)+
        '<div class="sw-prof-fields">'+
        '<input class="me-title" placeholder="Job title (e.g. Cashier)" value="'+esc(mem.title||'')+'">'+
        '<input class="me-phone" placeholder="Phone" value="'+esc(mem.phone||'')+'">'+
        '<input class="me-email" placeholder="Email" value="'+esc(mem.email||'')+'">'+
        '<input class="me-bio" placeholder="Short bio / notes" value="'+esc(mem.bio||'')+'"></div>';
      box.insertBefore(div,box.firstChild);
      wirePhoto('swMe'+mem.id,function(){return box.dataset.avatar;},
        function(d){box.dataset.avatar=d;});
    }
  });
  /* add-member profile fields */
  var addBtn=$('tm_add');
  if(addBtn&&!$('tm_title')){
    var card=addBtn.closest('.card');
    var div=document.createElement('div');
    div.innerHTML=photoFieldHTML('swTm','','New member')+
      '<div class="sw-prof-fields">'+
      '<input id="tm_title" placeholder="Job title (e.g. Manager, Cashier)">'+
      '<input id="tm_phone" placeholder="Phone">'+
      '<input id="tm_email" placeholder="Email">'+
      '<input id="tm_bio" placeholder="Short bio / notes"></div>';
    card.insertBefore(div,addBtn);
    window.__swTmAvatar='';
    wirePhoto('swTm',function(){return window.__swTmAvatar;},
      function(d){window.__swTmAvatar=d;});
  }
  /* activity feed avatars */
  document.querySelectorAll('.team-card, .card').forEach(function(){});
  var heads=document.querySelectorAll('h4');
  heads.forEach(function(h){
    if(h.textContent.indexOf('Recent team activity')<0)return;
    var host=h.parentElement;if(!host)return;
    host.querySelectorAll(':scope > div').forEach(function(row){
      if(row.querySelector('.sw-ava'))return;
      var hit=null;
      DIR.members.forEach(function(mem){if(!hit&&row.textContent.indexOf(mem.name)>=0)hit=mem;});
      if(!hit)return;
      var tmp=document.createElement('span');
      tmp.innerHTML=avaHTML({name:hit.name,avatar:hit.avatar,color:hit.avatar_color,online:hit.online},22);
      row.insertBefore(tmp.firstChild,row.firstChild);
    });
  });
}
/* ---- customer form photo ---- */
function decorateCustomerForm(){
  var phone=$('cu_phone');if(!phone||$('cu_avatar_row'))return;
  var inDrawer=!!phone.closest('#crmDrawer');
  var detail=null;try{detail=(typeof CRM!=='undefined')?CRM.detail:null;}catch(_){}
  window.__swCustAvatar=(inDrawer&&detail)?(detail.avatar||''):'';
  var div=document.createElement('div');
  div.innerHTML=photoFieldHTML('cu_avatar',window.__swCustAvatar,
      ($('cu_name')&&$('cu_name').value)||'Customer')+
    '<div style="color:var(--muted,#93a4c4);font-size:12px;margin-bottom:6px">WhatsApp does not share customer profile photos through its API — upload one here, or colored initials show automatically.'+
    (detail&&detail.wa_name&&detail.wa_name!==detail.name?' WhatsApp name: '+esc(detail.wa_name)+'.':'')+'</div>';
  phone.closest('.grid2').parentElement.insertBefore(div,phone.closest('.grid2'));
  wirePhoto('cu_avatar',function(){return window.__swCustAvatar;},
    function(d){window.__swCustAvatar=d;});
}
/* ---- My Profile card (portal password/profile pages) ---- */
function decorateMyProfile(){
  if(IS_ADMIN||$('swMyProfile'))return;
  if(!$('cp_cur')&&!$('p_name'))return;
  var page=$('page');if(!page)return;
  var actor=DIR.me&&DIR.me.actor;if(!actor){loadDir(false);return;}
  var card=document.createElement('div');card.className='card';card.id='swMyProfile';
  card.style.maxWidth='640px';
  card.innerHTML='<h3 style="margin-top:0">👤 My Profile</h3>'+
    '<p style="color:var(--muted,#93a4c4);margin-top:0">Your round profile photo and name appear on chats you reply to, assignments and team activity.</p>'+
    photoFieldHTML('swMy',actor.avatar,actor.name)+
    '<div class="sw-prof-fields">'+
    '<input id="my_name" placeholder="Display name" value="'+esc(actor.name||'')+'">'+
    '<input id="my_title" placeholder="Job title (e.g. Manager)" value="'+esc(actor.title||'')+'">'+
    '<input id="my_phone" placeholder="Phone" value="'+esc(actor.phone||'')+'">'+
    '<input id="my_email" placeholder="Email" value="'+esc(actor.email||'')+'">'+
    (actor.type==='member'?'<input id="my_bio" placeholder="Short bio / notes" value="'+esc(actor.bio||'')+'">':'')+
    '</div><button type="button" class="btn" id="my_save">Save my profile</button>';
  page.insertBefore(card,page.firstChild);
  window.__swMyAvatar=actor.avatar||'';
  wirePhoto('swMy',function(){return window.__swMyAvatar;},
    function(d){window.__swMyAvatar=d;});
  $('my_save').onclick=function(){
    var body={name:$('my_name').value.trim(),title:$('my_title').value.trim(),
      phone:$('my_phone').value.trim(),email:$('my_email').value.trim(),
      avatar:window.__swMyAvatar||''};
    if($('my_bio'))body.bio=$('my_bio').value.trim();
    api(API+'/my-profile',{method:'POST',body:JSON.stringify(body)}).then(function(d){
      toast23('Profile saved');
      if(DIR.me&&d.actor)DIR.me.actor=d.actor;
      DIR.at=0;loadDir(true);
    }).catch(function(e){toast23(e.message,true);});
  };
}
var _teamNudgeAt=0;
function tick(){
  if(!token())return;
  var tp=document.getElementById('teamPage');
  if(tp&&tp.innerHTML&&!tp.closest('.hidden')&&!document.getElementById('tm_add')&&
     Date.now()-_teamNudgeAt>6000&&window.__swTeam&&__swTeam.loadTeam){
    var canManage=IS_ADMIN||(DIR.me&&DIR.me.actor&&
      (DIR.me.actor.permissions||[]).includes('team.manage'));
    if(canManage){_teamNudgeAt=Date.now();__swTeam.loadTeam();}
  }
  var shell=$('shell');if(shell&&shell.classList.contains('hidden'))return;
  loadDir(false);
  try{decorateList();}catch(e){}
  try{decorateHeader();}catch(e){}
  try{decorateDetails();}catch(e){}
  try{decorateAssign();}catch(e){}
  try{decorateBubbles();}catch(e){}
  try{decorateSearchAlerts();}catch(e){}
  try{decorateTeam();}catch(e){}
  try{decorateCustomerForm();}catch(e){}
  try{decorateMyProfile();}catch(e){}
}
setInterval(tick,900);
document.addEventListener('click',function(){tick();requestAnimationFrame(tick);});
window.__swV23={tick:tick};
window.__sw23={tick:tick,loadDir:loadDir,dir:DIR,avaHTML:avaHTML};
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V23_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V23_OVERLAY + "</body>")

# ------------------------------------------------------------ v24 hidden-guest filter fix
# Root cause (Usama screenshot: Guests 1, All (1), Live synced, notification
# arrived, but list empty and Clear filters did NOTHING):
#  1. Persisted global search was restored into searchQ on login, then the
#     v17 search upgrade CLONED the search input (clone loses the JS-set
#     value), so the box looked empty while searchQ invisibly filtered the
#     core guest list. Typing in the clone never cleared searchQ.
#  2. Legacy riskFilter likewise persisted + hidden by the unified bar,
#     double-filtering the core list; v16 cleared its value but never
#     re-rendered the list.
#  3. "Clear filters" / All chip only reset the unified v16 filters —
#     neither touched searchQ/riskFilter nor forced a list re-render, so
#     clicking them visibly did nothing.
# v24: core no longer restores search/legacy filters and ignores riskFilter;
# this overlay makes All/Clear reset EVERYTHING + force re-render, shows
# active-filter summary chips even when collapsed, truthful empty state,
# login auto-reset when filters hide all chats, hidden-new-guest banner,
# notification/search opens bypass filters, consistent counts, and a
# self-heal if list DOM ever disagrees with conversation data.
V24_OVERLAY = r"""
<style>
#v24Summary{display:flex;gap:6px;flex-wrap:wrap;margin-top:8px}
#v24Summary:empty{display:none}
#v24Summary .v24chip{display:inline-flex;gap:6px;align-items:center;padding:4px 6px 4px 10px;
  border:1px solid var(--amber,#f59e0b);color:#fcd34d;border-radius:999px;font-size:12px;font-weight:700}
#v24Summary .v24chip button{background:none;border:0;color:inherit;cursor:pointer;
  font-size:14px;line-height:1;padding:0 2px}
#v24Empty,#v24Banner{padding:16px 14px;text-align:center;color:var(--muted,#93a4c4);
  border:1px dashed var(--amber,#f59e0b);border-radius:14px;margin:10px 0}
#v24Banner{text-align:left;display:flex;gap:10px;align-items:center;flex-wrap:wrap;
  background:rgba(245,158,11,.08);color:var(--text,#e8eefc)}
#v24Banner b{flex:1;min-width:180px}
#convList .guest.v24-flash{outline:2px solid var(--accent,#14d3a2);outline-offset:-2px}
</style>
<script>
(function(){
"use strict";
var IS_ADMIN=!!document.querySelector('nav button[data-view]');
function $(id){return document.getElementById(id);}
function esc(s){return String(s==null?'':s).replace(/[&<>"]/g,function(c){
  return{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c];});}
function convsAll(){try{return (typeof convs!=='undefined'&&Array.isArray(convs))?convs:[];}catch(_){return[];}}
function getSearch(){try{if(typeof searchQ!=='undefined'&&searchQ)return searchQ;}catch(_){}
  var inp=$(IS_ADMIN?'globalSearch':'search');
  return inp&&inp.value?inp.value.trim().toLowerCase():'';}
function setSearch(v){try{searchQ=v;}catch(_){}}
function F(){return window.__swFilters?__swFilters.state:null;}
function say(m){if(window.toast)toast(m);}
var LABELS={view:{pinned:'View: 📌 Pinned',archived:'View: 🗄️ Archived',all:'View: All views'},
  quick:{needs:'↩️ Needs reply',high:'🔴 High risk >60%',paused:'⏸ AI paused'},
  status:{open:'Status: Open',pending:'Status: Pending',resolved:'Status: Resolved'},
  priority:{urgent:'Priority: 🔴 Urgent',high:'Priority: 🟠 High',
    normal:'Priority: Normal',low:'Priority: Low'},
  assignee:{mine:'📌 Mine',unassigned:'Unassigned'}};
function activeFilters(){
  if(window.__swFilters&&__swFilters.activeFilters)
    return __swFilters.activeFilters();
  var f=F(),out=[];
  if(f){
    if(f.view!=='active')out.push({key:'view',label:(LABELS.view[f.view]||('View: '+f.view))});
    if(f.quick!=='all')out.push({key:'quick',label:(LABELS.quick[f.quick]||f.quick)});
    if(f.status!=='all')out.push({key:'status',label:(LABELS.status[f.status]||('Status: '+f.status))});
    if(f.priority!=='all')out.push({key:'priority',label:(LABELS.priority[f.priority]||('Priority: '+f.priority))});
    if(f.assignee!=='all')out.push({key:'assignee',label:(LABELS.assignee[f.assignee]||f.assignee)});
  }
  var q=getSearch();
  if(q)out.push({key:'search',label:'Search: "'+q+'"'});
  var rf=$('riskFilter');
  if(rf&&rf.value)out.push({key:'risk',label:'Legacy: '+rf.value});
  return out;
}
function searchMatch(c){
  var q=getSearch();if(!q)return true;
  return (c.guest_number+' '+(c.business_name||'')+' '+(c.last_text||'')+' '+
    (c.latest_issue||'')+' '+(c.guest_name||'')).toLowerCase().indexOf(q)>=0;
}
function visibleConvs(){
  var f=window.__swFilters;
  if(f&&f.visible)return f.visible();
  return convsAll().filter(function(c){return searchMatch(c);});
}
function rerenderList(){
  var list=$('convList');
  if(list)delete list.dataset.sig; /* bypass signature guard: force paint */
  try{
    if(IS_ADMIN){if(typeof renderConversations==='function')renderConversations();}
    else if(typeof renderConvList==='function')renderConvList();
  }catch(e){console.error('[ServeWisely v24] rerender',e);}
  if(window.__swFilters)__swFilters.refresh(true);
}
function persistF(){
  var f=F();if(!f)return;
  try{localStorage.setItem('sw_v16_filters',JSON.stringify(f));}catch(_){}
}
function syncSelects(){
  var f=F();if(!f)return;
  [['v16View',f.view],['v16Status',f.status],['v16Priority',f.priority],
   ['v16Assignee',f.assignee]].forEach(function(p){
    var el=$(p[0]);if(el&&el.value!==p[1])el.value=p[1];});
  document.querySelectorAll('#v16Filters [data-q]').forEach(function(b){
    b.classList.toggle('on',b.dataset.q===f.quick);});
}
function clearSearchAndLegacy(){
  setSearch('');
  ['search','globalSearch'].forEach(function(id){
    var el=$(id);if(el&&el.value)el.value='';});
  var rf=$('riskFilter');if(rf&&rf.value)rf.value='';
  try{['sw_portal_search','sw_admin_search','sw_portal_riskFilter',
       'sw_admin_riskFilter'].forEach(function(k){localStorage.removeItem(k);});}catch(_){}
}
function resetAll(reason){
  var f=F();
  if(f){f.view='active';f.quick='all';f.status='all';
    f.priority='all';f.assignee='all';persistF();}
  clearSearchAndLegacy();
  syncSelects();
  rerenderList();
  paintSummary();paintEmpty();hideBanner();
  console.info('[ServeWisely v24] filters reset',reason||'',
    'convs',convsAll().length,'visible',visibleConvs().length);
}
function removeFilter(key){
  var f=F();
  if(key==='search'||key==='risk')clearSearchAndLegacy();
  else if(f){
    if(key==='view')f.view='active';
    else if(key==='quick')f.quick='all';
    else f[key]='all';
    persistF();
  }
  syncSelects();rerenderList();paintSummary();paintEmpty();
}
/* ---- active-filter summary chips: visible even when Filters collapsed ---- */
var lastSummarySig='';
function paintSummary(){
  if(window.__swFilters&&__swFilters.ownsSummary)return; /* v26 paints it */
  var bar=$('v16Filters');if(!bar)return;
  var act=activeFilters();
  var sig=act.map(function(a){return a.key+'='+a.label;}).join('|');
  var host=$('v24Summary');
  if(!host){host=document.createElement('div');host.id='v24Summary';
    var row1=bar.querySelector('.row1');
    if(row1&&row1.nextSibling)bar.insertBefore(host,row1.nextSibling);
    else bar.appendChild(host);
    lastSummarySig='';}
  if(sig!==lastSummarySig){
    lastSummarySig=sig;
    host.innerHTML=act.length?
      '<span style="font-size:12px;color:var(--muted,#93a4c4);align-self:center">Active filters:</span>'+
      act.map(function(a){
        return '<span class="v24chip">'+esc(a.label)+
          '<button type="button" data-v24rm="'+a.key+'" title="Remove this filter" '+
          'aria-label="Remove filter '+esc(a.label)+'">×</button></span>';}).join('')+
      '<button type="button" class="btn ghost sm" data-v24clear="1">Show all chats</button>'
      :'';
    host.querySelectorAll('[data-v24rm]').forEach(function(b){
      b.onclick=function(){removeFilter(b.dataset.v24rm);};});
    var cb=host.querySelector('[data-v24clear]');
    if(cb)cb.onclick=function(){resetAll('summary-show-all');};
  }
  var t=$('swFilterToggle');
  if(t){var want='⚙ Filters'+(act.length?' ('+act.length+' active)':'');
    if(t.textContent!==want)t.textContent=want;}
}
/* ---- truthful empty state ---- */
var lastEmptySig='';
function paintEmpty(){
  if(window.__swFilters&&__swFilters.ownsEmpty)return; /* v26 paints it */
  var list=$('convList');if(!list||!list.parentElement)return;
  var total=convsAll().length,vis=visibleConvs().length;
  var act=activeFilters();
  var host=$('v24Empty');
  /* v25: never show the hidden-box while a guest item is visible in DOM */
  var domShown=0;
  list.querySelectorAll(':scope > .guest').forEach(function(el){
    if(el.style.display!=='none')domShown++;});
  if(total>0&&vis===0&&domShown===0){
    var names=act.map(function(a){return a.label;}).join(' · ')||'current filters';
    var sig=total+'|'+names;
    if(!host){host=document.createElement('div');host.id='v24Empty';
      list.parentElement.insertBefore(host,list.nextSibling);lastEmptySig='';}
    if(sig!==lastEmptySig){
      lastEmptySig=sig;
      host.innerHTML='<div style="font-size:26px">💬</div>'+
        '<b>'+total+' guest chat'+(total===1?' is':'s are')+' hidden by filters</b>'+
        '<div style="margin:6px 0 10px">'+esc(names)+'</div>'+
        '<button type="button" class="btn sm" id="v24ShowAll">Show all chats</button>';
      console.info('[ServeWisely v25] hidden by filters',total,'search',
        getSearch(),'filters',F());
      $('v24ShowAll').onclick=function(){resetAll('empty-show-all');};
    }
    host.style.display='';
    /* suppress contradictory generic empties */
    var core=list.querySelector(':scope > .empty');
    if(core)core.style.display='none';
    var v16=$('v16Empty');if(v16)v16.style.display='none';
  }else{
    if(host)host.style.display='none';
    lastEmptySig='';
  }
}
/* ---- hidden new-guest banner ---- */
var known={},knownSeeded=false,bannerFor=null;
function hideBanner(){var b=$('v24Banner');if(b)b.style.display='none';bannerFor=null;}
function showBanner(c){
  var list=$('convList');if(!list||!list.parentElement)return;
  var b=$('v24Banner');
  if(!b){b=document.createElement('div');b.id='v24Banner';
    list.parentElement.insertBefore(b,list);}
  bannerFor=c.business_id+':'+c.guest_number;
  b.innerHTML='<b>💬 New guest message hidden by filters</b>'+
    '<span>+'+esc(c.guest_number)+'</span>'+
    '<button type="button" class="btn sm" id="v24BannerShow">Show</button>'+
    '<button type="button" class="btn ghost sm" id="v24BannerX" aria-label="Dismiss">×</button>';
  b.style.display='';
  $('v24BannerShow').onclick=function(){
    var bid=c.business_id,guest=c.guest_number;
    resetAll('banner-show');openChat(bid,guest);};
  $('v24BannerX').onclick=hideBanner;
}
function watchNewGuests(){
  var cs=convsAll();
  if(!knownSeeded){
    cs.forEach(function(c){known[c.business_id+':'+c.guest_number]=c.last_id||0;});
    if(cs.length||loginChecked)knownSeeded=true;
    return;
  }
  cs.forEach(function(c){
    var k=c.business_id+':'+c.guest_number,last=c.last_id||0;
    var isNew=(known[k]==null&&last)||(last>(known[k]||0));
    /* AI may already have replied (last_role='assistant'): key on new
       guest / unread guest messages, not on last_role */
    if(isNew&&(known[k]==null||(c.unread||0)>0||c.last_role==='user')){
      var open=false;
      try{open=!!(typeof current!=='undefined'&&current&&
        current.guest===c.guest_number);}catch(_){}
      if(!open&&visibleConvs().indexOf(c)<0)showBanner(c);
    }
    if(last>(known[k]||0))known[k]=last;
  });
}
/* ---- notification / search opens bypass filters ---- */
var origAdapterOpen=null;
function openChat(bid,guest){
  resetAll('open-chat');
  if(origAdapterOpen)origAdapterOpen(bid,guest);
  else if(window.rtAdapter&&rtAdapter.openGuest)rtAdapter.openGuest(bid,guest);
  setTimeout(function(){
    document.querySelectorAll('#convList .guest').forEach(function(el){
      if(el.textContent.indexOf(guest)>=0){
        el.classList.add('v24-flash');
        try{el.scrollIntoView({block:'nearest'});}catch(_){}
        setTimeout(function(){el.classList.remove('v24-flash');},2200);}});
  },350);
}
function wrapAdapterOpen(){
  if(!window.rtAdapter||origAdapterOpen)return;
  origAdapterOpen=rtAdapter.openGuest;
  rtAdapter.openGuest=function(bid,guest){openChat(bid,guest);};
}
/* ---- refresh icon: force paint, clear invisible search ---- */
document.addEventListener('click',function(e){
  var t=e.target;if(!t||!t.closest||!t.closest('#rtRefresh'))return;
  setTimeout(function(){
    var inp=$(IS_ADMIN?'globalSearch':'search');
    if(inp&&!inp.value&&getSearch())clearSearchAndLegacy();
    rerenderList();paintSummary();paintEmpty();selfHeal();
    console.info('[ServeWisely v24] manual refresh paint',window.__swV24.state());
  },60);
},true);
/* ---- All chip + Clear filters reset EVERYTHING ---- */
document.addEventListener('click',function(e){
  var t=e.target;
  if(!t||!t.closest)return;
  if(t.closest('#v16Filters [data-q="all"]')||t.closest('#v16Clear')){
    /* v28: synchronous reset — a deferred reset could fire after the
       user already picked another filter and silently wipe it */
    resetAll('all-or-clear-click');
  }
},true);
/* ---- login sanity: filters hiding ALL chats auto-reset once per load ---- */
var loginChecked=false;
function loginSanity(){
  if(loginChecked)return;
  var cs=convsAll();
  if(!cs.length)return; /* wait until first data load */
  loginChecked=true;
  if(visibleConvs().length===0&&activeFilters().length){
    resetAll('login-auto-reset');
    say('Filters were hiding your guest chats — reset so they are visible.');
  }
}
/* ---- self-heal: list DOM must agree with data when no filters active ---- */
var healAt=0;
function selfHeal(){
  var list=$('convList');if(!list)return;
  var cs=convsAll(),vis=visibleConvs();
  var items=list.querySelectorAll(':scope > .guest');
  var shown=0;items.forEach(function(el){
    if(el.style.display!=='none')shown++;});
  var expect=Math.min(vis.length,100);
  if(cs.length&&vis.length&&shown<expect&&Date.now()-healAt>3000){
    healAt=Date.now();
    console.info('[ServeWisely v24] list self-heal: data',cs.length,
      'visible',vis.length,'dom shown',shown);
    rerenderList();
  }
  var gc=$('guestCount');
  if(gc&&gc.textContent!==String(cs.length))gc.textContent=String(cs.length);
}
function tick(){
  try{
    wrapAdapterOpen();
    loginSanity();
    watchNewGuests();
    paintSummary();
    paintEmpty();
    selfHeal();
  }catch(e){console.error('[ServeWisely v24]',e);}
}
setInterval(tick,600);
document.addEventListener('click',function(){setTimeout(tick,250);});
window.__swV24={resetAll:resetAll,removeFilter:removeFilter,
  activeFilters:activeFilters,visibleConvs:visibleConvs,openChat:openChat,
  tick:tick,state:function(){return{total:convsAll().length,
    visible:visibleConvs().length,active:activeFilters(),
    search:getSearch()};}};
tick();
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V24_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V24_OVERLAY + "</body>")


# ------------------------------------------------------------ v25 fixes
# 1) Voice notes: server-side transcode to OGG/Opus (above).
# 2) Filter contradiction: visible DOM items must exactly equal the filter
#    result; hidden/empty boxes only when zero items are visible.
# 3) Status/priority/assignee pills only for fields actually changed.
V25_OVERLAY = r"""
<script>
(function(){
"use strict";
function $(id){return document.getElementById(id);}
function reconcile(){
  var list=$('convList');if(!list)return;
  var items=[].slice.call(list.querySelectorAll(':scope > .guest'));
  if(!items.length)return;
  var shown=items.filter(function(el){return el.style.display!=='none';}).length;
  var expected=null;
  try{
    if(window.__swFilters&&__swFilters.expectedShown)
      expected=__swFilters.expectedShown();
    else if(window.__swV24&&__swV24.visibleConvs)
      expected=Math.min(__swV24.visibleConvs().length,100);
  }catch(_){}
  if(expected!==null&&shown!==expected&&window.__swFilters){
    /* DOM disagrees with filter result: force the one filter pass */
    __swFilters.refresh(true);
    shown=items.filter(function(el){return el.style.display!=='none';}).length;
  }
  if(shown>0){
    ['v24Empty','v16Empty'].forEach(function(id){
      var el=$(id);if(el&&el.style.display!=='none')el.style.display='none';});
  }
}
setInterval(function(){try{reconcile();}catch(e){}},500);
document.addEventListener('click',function(){setTimeout(reconcile,300);});
window.__swV25={reconcile:reconcile};
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V25_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V25_OVERLAY + "</body>")


# ------------------------------------------------------------ v26 fixes
# 1) Deterministic filter engine (above, replacing the v16 script):
#    one match() for visibility/counts/hidden-box/summary; core lists
#    render all chats with data-guest/data-bid; internal notes no
#    longer break needs_reply; search text is part of match().
# 2) Chat header: avatar + name grouped left (was space-between with
#    the avatar slot inserted, leaving a huge gap), actions right.
# 3) System pills wrap instead of truncating at the thread edge;
#    old "[Template sent: x]" text displays as "Template: x".
V26_OVERLAY = r"""
<style>
/* v26 chat header: avatar+name one compact group, actions right */
#threadCard>.row:first-child,#threadWrap>.row:first-child{
  justify-content:flex-start!important;gap:12px!important;flex-wrap:wrap}
#threadCard>.row:first-child>#swThreadAva,
#threadWrap>.row:first-child>#swThreadAva{margin-right:0!important;flex:0 0 auto}
#threadCard>.row:first-child>div,#threadWrap>.row:first-child>div{
  min-width:0;flex:0 1 auto}
#threadCard>.row:first-child>span.row,#threadWrap>.row:first-child>span.row{
  margin-left:auto;flex-wrap:wrap;justify-content:flex-end}
#threadTitle,#swThreadName{white-space:nowrap;overflow:hidden;
  text-overflow:ellipsis;max-width:46vw;display:inline-block;vertical-align:bottom}
/* guest list / details / customers: compact avatar+name grouping */
#convList .guest{gap:10px!important}
.sw-photo-row{gap:10px!important}
#swSearchBox .sw-hit{gap:10px}
/* system pills: wrap, centered, never clipped at the edge */
#thread .sys-pill{display:inline-flex!important;align-items:center;flex-wrap:wrap;
  justify-content:center;max-width:min(92%,560px);white-space:normal;
  overflow-wrap:anywhere;text-align:center;line-height:1.35}
</style>
<script>
(function(){
"use strict";
function $(id){return document.getElementById(id);}
/* friendly template label for messages stored before v26 */
function fixTemplateText(){
  ['convList','thread'].forEach(function(id){
    var root=$(id);if(!root)return;
    var walker=document.createTreeWalker(root,NodeFilter.SHOW_TEXT);
    var nodes=[];while(walker.nextNode())nodes.push(walker.currentNode);
    nodes.forEach(function(n){
      if(n.nodeValue&&n.nodeValue.indexOf('[Template sent:')>=0)
        n.nodeValue=n.nodeValue.replace(/\[Template sent: ([^\]]+)\]/g,'Template: $1');
    });});
}
setInterval(function(){try{fixTemplateText();}catch(e){}},900);
document.addEventListener('click',function(){setTimeout(fixTemplateText,350);});
window.__swV26={fixTemplateText:fixTemplateText};
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V26_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V26_OVERLAY + "</body>")



# ------------------------------------------------------------ v28 server-side filters
# Client renders EXACTLY the rows the server returns for the applied
# filters. No client-side hiding/showing passes (v16/v24/v25 delegate
# here). Cache per filter signature for instant page return; live
# updates refetch membership (debounced, race-guarded).
V28_OVERLAY = r"""
<style>
#swVersionBadge{position:fixed;left:10px;bottom:8px;z-index:60;font-size:11px;
  color:var(--muted,#93a4c4);background:rgba(10,16,32,.72);border:1px solid var(--line,#223254);
  border-radius:999px;padding:3px 9px;pointer-events:none}
#v28Debug{margin:0 0 10px;padding:10px;border:1px dashed var(--amber,#f59e0b);
  border-radius:14px;font-size:12px;overflow-x:auto;background:rgba(245,158,11,.05)}
#v28Debug table{border-collapse:collapse;width:100%;white-space:nowrap}
#v28Debug th,#v28Debug td{border-bottom:1px solid var(--line,#223254);
  padding:4px 6px;text-align:left}
#v28DebugBtn{opacity:.75}
</style>
<script>
(function(){
"use strict";
var IS_ADMIN=!!document.querySelector('nav button[data-view]');
var API=IS_ADMIN?'/admin/api':'/portal/api';
var DEFAULTS={view:'active',quick:'all',status:'all',priority:'all',assignee:'all'};
function $(id){return document.getElementById(id);}
function esc(s){return String(s==null?'':s).replace(/[&<>"]/g,function(c){
  return{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c];});}
function F(){return (window.__swFilters&&__swFilters.state)||DEFAULTS;}
function searchText(){
  var q='';
  try{q=(typeof searchQ!=='undefined'&&searchQ)?String(searchQ):'';}catch(_){}
  if(!q){var inp=$(IS_ADMIN?'globalSearch':'search');
    if(inp&&inp.value)q=inp.value;}
  return q.trim();}
function bizId(){
  if(!IS_ADMIN)return '';
  var sel=$('bizFilter');return sel&&sel.value?sel.value:'';}
function signature(){
  var f=F();
  return [f.quick,f.view,f.status,f.priority,f.assignee,
    searchText().toLowerCase(),bizId()].join('|');}
function token(){
  try{return localStorage.getItem(IS_ADMIN?'sw_admin_token':'sw_portal_token')||'';}
  catch(_){return '';}}
function authHeaders(){
  try{if(window.rtAdapter&&rtAdapter.authHeaders)return rtAdapter.authHeaders();}
  catch(_){}
  var h={'Authorization':'Bearer '+token()};
  if(IS_ADMIN){try{h['X-Admin-Password']=localStorage.getItem('sw_pw')||'';}catch(_){}}
  return h;}
var cache={},lastResp=null,lastCounts=null,lastSig='',expanded=false;
var seq=0,fetchTimer=null,lastFetchAt=0,loginChecked=false,debugOn=false;
try{localStorage.removeItem('sw_v28_debug');}catch(_){} /* v29: no visible debug UI */
function rows(){return lastResp?(lastResp.conversations||[]):[];}
function allConvs(){try{return (typeof convs!=='undefined'&&Array.isArray(convs))?convs:[];}catch(_){return[];}}
function visibleConvs(){
  if(!lastResp){
    /* before first server response: legacy estimate so login sanity
       and banners don't act on an empty list */
    if(window.__swFilters&&__swFilters.match)
      return allConvs().filter(function(c){return __swFilters.match(c);});
    return allConvs().slice();}
  var byKey={};
  allConvs().forEach(function(c){byKey[c.business_id+':'+c.guest_number]=c;});
  return rows().map(function(r){
    return byKey[r.business_id+':'+r.guest_number]||r;});}
function expectedShown(){
  if(!lastResp)return Math.min(visibleConvs().length,100);
  return expanded?rows().length:Math.min(rows().length,100);}
function counts(){
  if(lastCounts)return lastCounts;
  var out={all:0,needs:0,high:0,paused:0};
  if(window.__swFilters&&__swFilters.match){
    ['all','needs','high','paused'].forEach(function(q){
      var pure=Object.assign({},DEFAULTS,{quick:q,__pure:true});
      out[q]=allConvs().filter(function(c){
        return __swFilters.match(c,pure);}).length;});}
  return out;}
function fmt(iso){
  try{if(typeof fmtTime==='function')return fmtTime(iso);}catch(_){}
  return iso?String(iso).slice(0,16).replace('T',' '):'';}
function badge(r){
  try{if(typeof riskBadge==='function')return riskBadge(r);}catch(_){}
  return r==null?'<span class="badge grey">no score</span>':
    '<span class="badge '+(r>=85?'red':r>=60?'amber':'')+'">'+r+'% risk</span>';}
function rowHTML(c){
  var sel=false;
  try{sel=!!(typeof current!=='undefined'&&current&&
    current.guest===c.guest_number&&
    (!IS_ADMIN||current.bid===c.business_id));}catch(_){}
  var typing=false;
  try{typing=!!(window.RT&&RT.typingFor===c.guest_number);}catch(_){}
  var last=typing?'<span class="typingDots"><i></i><i></i><i></i></span>AI typing…':
    (IS_ADMIN?esc(c.business_name||'')+' · ':'')+
    (c.last_role==='user'?'':c.last_role==='manual'?'You: ':
     c.last_role==='assistant'?'AI: ':'')+
    esc(String(c.last_text||'').replace(/^\[Template sent: (.+)\]$/,'Template: $1'));
  var tagSig=(c.assigned_key||'')+(c.chat_status||c.status||'open')+
    (c.priority||'normal')+(c.last_actor_name||'');
  var tag='<div class="assign-tag" style="margin-top:4px" data-sig="'+esc(tagSig)+'">'+
    (c.assigned_name?'<span class="tagchip">'+
      (c.assigned_avatar
        ?'<span class="sw-ava" style="width:18px;height:18px;font-size:8px"><img src="'+esc(c.assigned_avatar)+'" alt=""></span>'
        :'<span class="sw-ava" style="width:18px;height:18px;font-size:8px;background:'+
          esc(c.assigned_color||'#0ea5a4')+'">'+
          esc(c.assigned_name.split(/\s+/).map(function(w){return w[0];}).slice(0,2).join('').toUpperCase())+'</span>')+
      ' '+esc(c.assigned_name)+'</span>':
      '<span class="tagchip" style="opacity:.65">Unassigned</span>')+
    ((c.chat_status||c.status)==='resolved'?'<span class="tagchip resolved">✅ Resolved</span>':'')+
    ((c.priority==='urgent'||c.priority==='high')?
      '<span class="tagchip pri-'+esc(c.priority)+'">'+esc(c.priority)+'</span>':'')+
    (c.last_actor_name?'<span class="tagchip">↩️ '+esc(c.last_actor_name)+'</span>':'')+
    '</div>';
  var open=IS_ADMIN?("openThread("+c.business_id+",'"+c.guest_number+"')"):
    ("openGuest('"+c.guest_number+"')");
  return '<div class="guest'+(sel?' sel':'')+'" tabindex="0" data-bid="'+
    esc(c.business_id)+'" data-guest="'+esc(c.guest_number)+
    '" data-v28="1" onclick="'+open+'" onkeydown="if(event.key===\'Enter\')'+open+'">'+
    '<div class="avatar">'+esc(String(c.guest_number||'?').slice(-2))+
    (c.needs_reply||c.needs_attention?'<span class="unread"></span>':'')+'</div>'+
    '<div class="meta"><div class="name">'+(c.vip?'⭐ ':'')+
    (c.guest_name?esc(c.guest_name)+' · ':'')+'+'+esc(c.guest_number)+' '+
    badge(c.risk!=null?c.risk:c.latest_risk)+
    (c.pinned?' <span class="pin-chip" title="Pinned chat">📌</span>':'')+
    (c.unread?' <span class="badge red">'+c.unread+' new</span>':'')+
    (c.ai_paused?' <span class="badge off">AI paused</span>':'')+'</div>'+
    '<div class="last">'+last+'</div>'+tag+'</div>'+
    '<span class="when" data-time="'+esc(c.last_at||'')+'">'+fmt(c.last_at)+'</span></div>';
}
var lastPaintSig='';
function paint(resp){
  var list=$('convList');if(!list||!resp)return;
  if(window.__swFilters&&__swFilters.buildBar)__swFilters.buildBar(list);
  ensureBarExtras();
  var rs=resp.conversations||[];
  var shown=expanded?rs:rs.slice(0,100);
  var html=shown.map(rowHTML).join('');
  var sig=signature()+'|'+expanded+'|'+html.replace(/data-time="[^"]*">[^<]*/g,'');
  /* DOM must EXACTLY equal server rows: core renders/keep-alive/
     decoration may have re-shown non-matching chats since last paint,
     so never signature-skip unless the DOM already matches. */
  var domKeys=[].slice.call(list.querySelectorAll(':scope > .guest'))
    .map(function(el){return el.dataset.bid+':'+el.dataset.guest;}).join(',');
  var wantKeys=shown.map(function(c){
    return c.business_id+':'+c.guest_number;}).join(',');
  if(sig!==lastPaintSig||domKeys!==wantKeys){
    lastPaintSig=sig;
    var st=list.scrollTop,pst=list.parentElement?list.parentElement.scrollTop:0;
    list.dataset.sig='v28:'+sig;
    list.innerHTML=html;
    list.scrollTop=st;if(list.parentElement)list.parentElement.scrollTop=pst;
  }
  var gc=$('guestCount');
  if(gc&&resp.total!=null&&gc.textContent!==String(resp.total))
    gc.textContent=String(resp.total);
  /* empty / hidden box: server truth only */
  var empty=$('v16Empty');
  if(rs.length===0){
    if(!empty){empty=document.createElement('div');empty.id='v16Empty';
      list.parentElement.insertBefore(empty,list.nextSibling);}
    var act=(window.__swFilters&&__swFilters.activeFilters)?
      __swFilters.activeFilters():[];
    var names=act.map(function(a){return a.label;}).join(' · ')||
      'Active view (archived chats are hidden)';
    var body=resp.total>0?
      '<div style="font-size:26px">💬</div><b>No chats available</b>'+
      '<div style="margin:6px 0 4px">No chats match: '+esc(names)+'</div>'+
      '<div style="margin:0 0 10px;font-size:12px">'+resp.total+' guest chat'+
      (resp.total===1?' exists':'s exist')+' outside this filter.</div>'+
      '<button type="button" class="btn sm" id="v16ShowAll">Show all chats</button>'
      :'<div style="font-size:26px">💬</div><b>No guest chats yet</b>'+
       '<div style="margin:6px 0 4px">When a guest messages your WhatsApp '+
       'number, the chat will appear here live.</div>';
    if(empty.innerHTML!==body){empty.innerHTML=body;
      var sb=$('v16ShowAll');
      if(sb)sb.onclick=function(){resetAll();};}
    empty.style.display='';
  }else if(empty)empty.style.display='none';
  var legacy=$('v24Empty');if(legacy)legacy.style.display='none';
  var more=$('v16More');
  if(rs.length>100&&!expanded){
    if(!more){more=document.createElement('button');more.id='v16More';
      more.className='btn ghost sm';list.parentElement.appendChild(more);
      more.onclick=function(){expanded=true;lastPaintSig='';paint(lastResp);};}
    var mt='Show all '+rs.length+' chats (showing first 100 for speed)';
    if(more.textContent!==mt)more.textContent=mt;
    more.style.display='';
  }else if(more)more.style.display='none';
  if(window.__swFilters&&__swFilters.syncControls)__swFilters.syncControls();
  paintDebug(resp);
}
function resetAll(){
  var f=F();
  Object.keys(DEFAULTS).forEach(function(k){f[k]=DEFAULTS[k];});
  expanded=false;
  try{searchQ='';}catch(_){}
  ['search','globalSearch'].forEach(function(id){
    var el=$(id);if(el&&el.value)el.value='';});
  try{localStorage.setItem('sw_v16_filters',JSON.stringify(f));}catch(_){}
  fetchFiltered(true);
}
function fetchFiltered(force){
  var list=$('convList');
  if(!list||!token())return Promise.resolve(null);
  var sig=signature();
  if(sig!==lastSig){lastSig=sig;expanded=false;
    if(cache[sig]){lastResp=cache[sig];lastCounts=cache[sig].counts;paint(cache[sig]);}}
  var mySeq=++seq;
  lastFetchAt=Date.now();
  var f=F(),p=new URLSearchParams();
  p.set('filtered','1');p.set('quick',f.quick);p.set('view',f.view);
  p.set('status',f.status);p.set('priority',f.priority);
  p.set('assignee',f.assignee);
  var q=searchText();if(q)p.set('search',q);
  if(IS_ADMIN&&bizId())p.set('business_id',bizId());
  return fetch(API+'/conversations?'+p.toString(),
      {headers:Object.assign({'Content-Type':'application/json'},authHeaders())})
    .then(function(r){return r.json().catch(function(){return{};})
      .then(function(d){if(!r.ok)throw new Error(d.error||('HTTP '+r.status));
        return d;});})
    .then(function(resp){
      if(mySeq!==seq||sig!==signature())return null; /* stale response */
      if(!resp||!Array.isArray(resp.conversations))return null;
      cache[sig]=resp;lastResp=resp;lastCounts=resp.counts||lastCounts;
      /* login sanity: persisted filters hiding everything auto-reset once */
      if(!loginChecked){
        loginChecked=true;
        var act=(window.__swFilters&&__swFilters.activeFilters)?
          __swFilters.activeFilters():[];
        if(resp.returned===0&&resp.total>0&&act.length){
          if(window.toast)toast('Filters were hiding your guest chats — reset so they are visible.');
          resetAll();return resp;
        }
      }
      paint(resp);
      return resp;
    })
    .catch(function(e){
      if(mySeq===seq)console.warn('[ServeWisely v28] filter fetch',e);
      return null;});
}
function scheduleFetch(ms){
  clearTimeout(fetchTimer);
  fetchTimer=setTimeout(function(){fetchFiltered(false);},ms==null?300:ms);
}
function inboxVisible(){
  if(!$('convList'))return false;
  try{
    if(IS_ADMIN)return typeof view!=='undefined'&&view==='conversations';
    return typeof page!=='undefined'&&page==='inbox';
  }catch(_){return true;}
}
function onLegacyRefresh(force){
  ensureBadge();
  var list=$('convList');if(!list)return;
  if(window.__swFilters&&__swFilters.buildBar)__swFilters.buildBar(list);
  ensureBarExtras();
  var sig=signature();
  if(cache[sig]){
    lastSig=sig;lastResp=cache[sig];lastCounts=cache[sig].counts;
    paint(cache[sig]); /* DOM-verified: corrects core re-shows */}
  if(force){fetchFiltered(true);return;}
  /* live membership: refetch at most every 2.5s while inbox visible */
  if(inboxVisible()&&Date.now()-lastFetchAt>2500)scheduleFetch(60);
}
/* ---- debug panel (owner/admin) ---- */
function canDebug(){
  if(IS_ADMIN)return true;
  try{var a=window.__swMe&&__swMe.actor;
    return !a||a.type==='owner';}catch(_){return true;}
}
function ensureBarExtras(){
  var bar=$('v16Filters');if(!bar)return;
  var staleBtn=$('v28DebugBtn');if(staleBtn)staleBtn.remove(); /* v29 */
  if(debugOn&&!$('v28Debug')){
    var d=document.createElement('div');d.id='v28Debug';
    bar.parentElement.insertBefore(d,bar.nextSibling);
  }
}
function paintDebug(resp){
  ensureBarExtras();
  var host=$('v28Debug');if(!host)return;
  if(!debugOn||!canDebug()){host.style.display='none';return;}
  host.style.display='';
  if(!resp){host.innerHTML='<b>Filter debug (v29)</b> — waiting for server…';return;}
  var f=resp.filters||{};
  var head='<b>Filter debug (v29, server-side)</b><br>Applied: quick='+
    esc(f.quick)+' · view='+esc(f.view)+' · status='+esc(f.status)+
    ' · priority='+esc(f.priority)+' · assignee='+esc(f.assignee)+
    (f.search?' · search="'+esc(f.search)+'"':'')+
    '<br>Server returned <b>'+resp.returned+'</b> of '+resp.total+
    ' chats · counts All('+((resp.counts||{}).all||0)+') Needs('+
    ((resp.counts||{}).needs||0)+') High('+((resp.counts||{}).high||0)+
    ') Paused('+((resp.counts||{}).paused||0)+')';
  var body=(resp.conversations||[]).map(function(c){
    return '<tr><td>+'+esc(c.guest_number)+'</td><td>'+esc(c.guest_name||'')+
      '</td><td>'+(c.risk==null?'—':c.risk+'%')+'</td><td>'+
      (c.ai_paused?'⏸ paused':'▶ active')+'</td><td>'+
      (c.needs_reply?'↩️ needs':'—')+'</td><td>'+esc(c.status||'open')+
      '</td><td>'+esc(c.priority||'normal')+'</td><td>'+
      esc(c.assigned_key||'unassigned')+'</td><td>'+
      (c.pinned?'📌':'')+(c.archived?' 🗄️':'')+'</td></tr>';}).join('');
  host.innerHTML=head+(body?
    '<table><tr><th>Guest</th><th>Name</th><th>Risk</th><th>AI</th>'+
    '<th>Reply</th><th>Status</th><th>Priority</th><th>Assignee</th>'+
    '<th>Pin/Arch</th></tr>'+body+'</table>'
    :'<div>No chats returned for these filters.</div>');
}
/* ---- version badge: proves which build is actually running ---- */
function ensureBadge(){
  if($('swVersionBadge'))return;
  var b=document.createElement('div');b.id='swVersionBadge';
  b.textContent='ServeWisely v32 · server filters';
  b.title='If you do not see v32, the old version is still deployed or cached.';
  document.body.appendChild(b);
}
/* ---- wrap core list renders: they paint all chats, we repaint exact
        server rows from cache synchronously, then refetch membership ---- */
function wrapCore(){
  ['renderConvList','renderConversations'].forEach(function(name){
    try{
      var orig=window[name]||eval(name);
      if(typeof orig!=='function'||orig.__v28)return;
      var wrapped=function(){
        var r=orig.apply(this,arguments);
        var sig=signature();
        if(cache[sig]){lastSig=sig;lastResp=cache[sig];
          lastCounts=cache[sig].counts;paint(cache[sig]);}
        else if(lastResp&&sig===lastSig)paint(lastResp);
        scheduleFetch(300);
        return r;};
      wrapped.__v28=true;
      window[name]=wrapped;
      eval(name+'=wrapped');
    }catch(_){}
  });
}
document.addEventListener('input',function(e){
  if(e.target&&e.target.id===(IS_ADMIN?'globalSearch':'search'))
    scheduleFetch(250); /* debounced server search */
});
document.addEventListener('change',function(e){
  if(e.target&&e.target.id==='bizFilter')scheduleFetch(60);
});
window.__swV28={fetchFiltered:fetchFiltered,scheduleFetch:scheduleFetch,
  onLegacyRefresh:onLegacyRefresh,paint:paint,counts:counts,
  visibleConvs:visibleConvs,expectedShown:expectedShown,resetAll:resetAll,
  state:function(){return{signature:signature(),returned:rows().length,
    total:lastResp?lastResp.total:null,counts:lastCounts,
    filters:lastResp?lastResp.filters:null,debug:debugOn};},
  setDebug:function(v){debugOn=!!v;paintDebug(lastResp);return debugOn;},
  version:'29.0'};
document.addEventListener('keydown',function(e){
  if(e.ctrlKey&&e.shiftKey&&(e.key==='D'||e.key==='d')){
    debugOn=!debugOn;paintDebug(lastResp);}});
ensureBadge();wrapCore();
setInterval(function(){ensureBadge();wrapCore();onLegacyRefresh(false);},2500);
scheduleFetch(60);
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V28_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V28_OVERLAY + "</body>")


# ------------------------------------------------------------ v29 UI cleanup + fast chat
# - No visible Filter debug button (console: __swV28.setDebug(true), Ctrl+Shift+D)
# - Filter dropdowns hidden by default; ⚙ Filters expands (session-remembered)
# - Legacy "All chats" dropdown removed at source (portal + admin)
# - Chat opens instantly: per-guest thread cache restored synchronously,
#   hover/idle prefetch of the single thread payload (messages+events+
#   assignment+members+guest profile), cache-served first paint after a
#   click with background reconcile, immediate decoration (no timers).
V29_OVERLAY = r"""
<style>
#v16Filters .row1{margin-bottom:0}
#v16Filters:not(.sw-collapsed) .row2{margin-top:8px;animation:swRow2In .16s ease-out}
#v16Filters.sw-collapsed #v24Summary{margin-top:8px}
#v16Filters.sw-collapsed #v24Summary:empty{display:none;margin:0}
@keyframes swRow2In{from{opacity:0;transform:translateY(-3px)}to{opacity:1;transform:none}}
.sw-skel{padding:14px 6px}
.sw-skel div{height:38px;border-radius:14px;margin:10px 0;background:linear-gradient(90deg,rgba(148,163,184,.10),rgba(148,163,184,.22),rgba(148,163,184,.10));background-size:200% 100%;animation:swSkel 1.1s infinite}
.sw-skel div:nth-child(2){width:62%;margin-left:auto}
.sw-skel div:nth-child(3){width:48%}
@keyframes swSkel{to{background-position:-200% 0}}
</style>
<script>
(function(){
"use strict";
var IS_ADMIN=!!document.querySelector('nav button[data-view]');
function $(id){return document.getElementById(id);}
var TTL=45000;
var payloadCache={};   /* bid:guest -> {at,payload} */
var msgsCache={};      /* rtKey -> [msg,...] */
var armed={};          /* bid:guest -> click timestamp (cache-serve window) */
var prefetching={};
var origFetch=window.fetch.bind(window);
function apiBase(){try{return window.rtAdapter.apiBase;}catch(_){return IS_ADMIN?'/admin/api':'/portal/api';}}
function authH(){try{return window.rtAdapter.authHeaders();}catch(_){return{};}}
function token(){try{return window.rtAdapter.token()||'';}catch(_){return '';}}
function keyOf(bid,guest){return (bid==null||bid===''?'portal':bid)+':'+guest;}
function myBid(){try{return (typeof MY_BID!=='undefined')?MY_BID:null;}catch(_){return null;}}
function threadUrl(bid,guest){
  return apiBase()+'/thread?format=v2&limit=200&guest='+encodeURIComponent(guest)+
    (IS_ADMIN?'&business_id='+bid:'');}
function storePayload(bid,guest,payload){
  if(!payload||!Array.isArray(payload.messages))return;
  payloadCache[keyOf(bid,guest)]={at:Date.now(),payload:payload};
  var rk=null;try{rk=rtKey(bid,guest);}catch(_){}
  if(rk){
    var byId={};
    (msgsCache[rk]||[]).forEach(function(m){byId[m.id]=m;});
    payload.messages.forEach(function(m){byId[m.id]=Object.assign({},byId[m.id]||{},m);});
    (payload.events||[]).forEach(function(ev){
      if(ev.event_type==='replied')return;
      byId['ev'+ev.id]={id:'ev'+ev.id,role:'event',text:ev.detail||ev.event_type,
        detail:ev.detail,event_type:ev.event_type,author_name:ev.actor_name,
        actor_avatar:ev.actor_avatar,actor_color:ev.actor_color,created_at:ev.created_at};});
    msgsCache[rk]=Object.values(byId);
  }
}
function prefetch(bid,guest,force){
  if(!guest||!token()||document.hidden)return Promise.resolve(null);
  var k=keyOf(bid,guest),hit=payloadCache[k];
  if(!force&&hit&&Date.now()-hit.at<TTL)return Promise.resolve(hit.payload);
  if(prefetching[k])return prefetching[k];
  prefetching[k]=origFetch(threadUrl(bid,guest),{headers:authH()})
    .then(function(r){return r.ok?r.json():null;})
    .then(function(d){delete prefetching[k];
      if(d)storePayload(bid,guest,d);return d;})
    .catch(function(){delete prefetching[k];return null;});
  return prefetching[k];
}
/* ---- cache-serve the first thread/meta/guest fetch after a click ---- */
function fakeResp(data){
  try{return new Response(JSON.stringify(data),
    {status:200,headers:{'Content-Type':'application/json'}});}
  catch(_){return{ok:true,status:200,
    json:function(){return Promise.resolve(data);},
    text:function(){return Promise.resolve(JSON.stringify(data));}};}
}
function parseCall(input,opts){
  var url=typeof input==='string'?input:(input&&input.url)||'';
  var method=((opts&&opts.method)||(input&&input.method)||'GET').toUpperCase();
  return{url:url,method:method};
}
window.fetch=function(input,opts){
  var c=parseCall(input,opts);
  if(c.method==='GET'&&token()){
    var m=c.url.match(/\/(thread|chat\/meta|guest)\?([^#]*)/);
    if(m&&c.url.indexOf('/thread/export')<0){
      var q=new URLSearchParams(m[2]);
      if(!q.get('since_id')&&!q.get('before_id')){
        var guest=q.get('guest')||'';
        var bid=IS_ADMIN?(q.get('business_id')||''):myBid();
        var k=keyOf(bid,guest),hit=payloadCache[k];
        var armedAt=armed[k]||0;
        if(guest&&hit&&Date.now()-hit.at<TTL&&Date.now()-armedAt<4000){
          var p=hit.payload,data=null;
          if(m[1]==='thread')data=p;
          else if(m[1]==='chat/meta'&&p.assignment)
            data={assignment:p.assignment,events:p.events||[],members:p.members||[]};
          else if(m[1]==='guest'&&p.guest_profile)data=p.guest_profile;
          if(data){
            /* background reconcile: refresh cache, merge if still open */
            prefetch(bid,guest,true).then(function(fresh){
              if(!fresh)return;
              try{
                if(window.RT&&RT.thread&&RT.thread.key===rtKey(bid,guest)){
                  if(rtMergeRows(bid,guest,fresh.messages||[],null)&&fresh.events)
                    rtMergeEvents(bid,guest,fresh.events);
                  if(typeof rtRenderThread==='function')rtRenderThread();
                }}catch(_){}
            });
            return Promise.resolve(fakeResp(data));
          }
        }
        /* real fetch: learn payloads for next open */
        return origFetch(input,opts).then(function(r){
          if(r.ok&&m[1]==='thread'){
            try{r.clone().json().then(function(d){
              if(d&&Array.isArray(d.messages))storePayload(bid,guest,d);
            }).catch(function(){});}catch(_){}
          }
          return r;});
      }
    }
  }
  return origFetch(input,opts);
};
/* ---- restore cached bubbles+pills synchronously on chat switch ---- */
function wrapBegin(){
  try{
    var orig=window.rtBeginThread||eval('rtBeginThread');
    if(typeof orig!=='function'||orig.__v29)return;
    var wrapped=function(bid,guest){
      try{
        if(window.RT&&RT.thread&&RT.thread.key&&RT.thread.msgs.size)
          msgsCache[RT.thread.key]=Array.from(RT.thread.msgs.values());
      }catch(_){}
      var seq=orig.apply(this,arguments);
      try{
        var rk=rtKey(bid,guest);
        if(window.RT&&RT.thread.msgs.size===0&&msgsCache[rk]&&msgsCache[rk].length){
          msgsCache[rk].forEach(function(m){RT.thread.msgs.set(m.id,m);});
          RT.renderSig='';
        }
      }catch(_){}
      return seq;};
    wrapped.__v29=true;
    window.rtBeginThread=wrapped;
    eval('rtBeginThread=wrapped');
  }catch(_){}
}
function decorateNow(){
  try{if(window.__swV23&&__swV23.tick)__swV23.tick();}catch(_){}
  try{if(window.__swV17&&__swV17.decorateMedia)__swV17.decorateMedia();}catch(_){}
  try{if(window.__swSyncPause)__swSyncPause();}catch(_){}
}
function guestOf(el){
  var item=el&&el.closest?el.closest('.guest[data-guest]'):null;
  if(!item)return null;
  return{bid:item.dataset.bid||myBid(),guest:item.dataset.guest,item:item};
}
var hoverTimer=null;
document.addEventListener('mouseover',function(e){
  var g=guestOf(e.target);if(!g)return;
  clearTimeout(hoverTimer);
  hoverTimer=setTimeout(function(){prefetch(g.bid,g.guest,false);},70);
},true);
document.addEventListener('click',function(e){
  var g=guestOf(e.target);
  if(g){
    armed[keyOf(g.bid,g.guest)]=Date.now();
    /* skeleton only if truly nothing to paint after 150ms */
    setTimeout(function(){
      var th=$('thread');
      if(th&&!th.querySelector('.bubble')&&!th.querySelector('.sw-skel')){
        th.innerHTML='<div class="sw-skel" aria-label="Loading chat"><div></div><div></div><div></div></div>';
      }
    },150);
    requestAnimationFrame(decorateNow);
    setTimeout(decorateNow,60);
  }
},true);
/* ---- idle prefetch of top visible chats (capped, sequential) ---- */
var idleDone={};
function idlePrefetch(){
  if(!token()||document.hidden)return;
  var items=[].slice.call(document.querySelectorAll('#convList > .guest[data-guest]')).slice(0,5);
  var chain=Promise.resolve();
  items.forEach(function(item){
    var bid=item.dataset.bid||myBid(),guest=item.dataset.guest,k=keyOf(bid,guest);
    if(idleDone[k]&&Date.now()-idleDone[k]<TTL)return;
    idleDone[k]=Date.now();
    chain=chain.then(function(){return prefetch(bid,guest,false);});
  });
}
/* ---- UI cleanup guards: stale nodes, fresh-login collapse ---- */
var lastToken='';
function cleanup(){
  ['riskFilter','v28DebugBtn'].forEach(function(id){
    var el=$(id);if(el)el.remove();});
  var dbg=$('v28Debug');
  if(dbg&&!(window.__swV28&&__swV28.state&&__swV28.state().debug))dbg.style.display='none';
  var t=token();
  if(t&&t!==lastToken){
    var first=!lastToken;lastToken=t;
    if(!first){ /* fresh login in same tab: dropdowns start hidden */
      try{sessionStorage.removeItem('sw_filters_open');}catch(_){}
      var f=$('v16Filters');if(f)f.classList.add('sw-collapsed');
      payloadCache={};msgsCache={};idleDone={};
    }
  }
  var f2=$('v16Filters');
  if(f2&&!$('swFilterToggle')){
    /* toggle not created yet (v17 chrome tick): keep row2 hidden meanwhile */
    f2.classList.add('sw-collapsed');
  }
}
window.__swV29={prefetch:prefetch,decorateNow:decorateNow,
  cache:function(){return{payloads:Object.keys(payloadCache),
    threads:Object.keys(msgsCache)};},
  version:'29.0'};
wrapBegin();cleanup();
setInterval(function(){wrapBegin();cleanup();},2500);
if(window.requestIdleCallback)
  requestIdleCallback(function(){idlePrefetch();},{timeout:4000});
setInterval(function(){
  if(window.requestIdleCallback)
    requestIdleCallback(function(){idlePrefetch();},{timeout:4000});
  else idlePrefetch();
},20000);
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V29_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V29_OVERLAY + "</body>")



# ------------------------------------------------------------ v30 chip/pill/order polish
# - Assigned header chip renders once in final form (sig-guarded in
#   ensureAssignHeadBtn + v23 decorator): no morphing/flicker.
# - Live bubbles carry a client stamp (_ts) so optimistic/confirmed/
#   SSE messages stay in chronological place; no up-then-down jump.
# - System pills: plain centered labels (emoji + text), no avatar.
V30_OVERLAY = r"""
<style>
/* v30 assigned chip: stable, no transition ghosting or layout shift */
#assignHeadBtn{display:inline-flex!important;align-items:center;gap:6px;
  min-height:32px;white-space:nowrap;transition:none!important}
#assignHeadBtn .sw-ava{flex:0 0 auto}
#convList .assign-tag .tagchip{display:inline-flex;align-items:center;gap:5px}
/* v30 system pills like before: simple centered rounded label */
#thread .bubble.event{text-align:center}
#thread .sys-pill{display:inline-block!important;background:rgba(148,163,184,.14);
  border:1px solid rgba(148,163,184,.22);color:var(--muted,#93a4c4);
  font-size:12px;font-weight:600;line-height:1.35;padding:4px 12px;
  border-radius:999px;max-width:min(92%,560px);white-space:normal;
  overflow-wrap:anywhere;text-align:center}
#thread .sys-pill .sw-ava{display:none!important}
</style>
<script>
(function(){
"use strict";
/* strip any avatar left inside pills by older cached DOM */
function cleanPills(){
  document.querySelectorAll('#thread .sys-pill .sw-ava').forEach(function(el){el.remove();});
}
cleanPills();
setInterval(cleanPills,2500);
window.__swV30={cleanPills:cleanPills,version:'30.0'};
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V30_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V30_OVERLAY + "</body>")


# ------------------------------------------------------------ v31 login landing
# Root cause: enter() restored the persisted last page
# (sw_admin_view / sw_portal_page), so login landed on Inbox/
# Conversations. Fixed at source in both enter() functions above:
# manual login and saved-session load always show Overview;
# navigation afterwards is untouched.
V31_OVERLAY = r"""
<script>
(function(){"use strict";
window.__swV31={version:'31.0',landing:'overview'};
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V31_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V31_OVERLAY + "</body>")


# ------------------------------------------------------------ v32 identity + mobile app
# 1) Business rename reflects everywhere live: bottom identity block showed
#    the login username (owner_name empty) and never refreshed. v32 paints
#    "{Business name} · {role} / @{username}" and syncs sidebar, composer,
#    tab title, mobile top bar from profile state + profile_changed events
#    (polled identity check covers other viewers; username never changes).
# 2) Mobile app responsiveness: bottom nav + More sheet, mobile top bar,
#    inbox list->chat full-screen with back button, details slide-over,
#    single-column cards, 44px targets, keyboard-safe composer.
V32_OVERLAY = r"""
<style>
/* ===== v32 mobile app shell (desktop unchanged) ===== */
#swMobileTop,#swBottomNav,#swMoreSheet,#swMoreBackdrop{display:none}
@media(max-width:820px){
  html{-webkit-text-size-adjust:100%}
  body{overflow-x:hidden}
  #shell aside{display:none!important}
  main{padding:64px 12px calc(84px + env(safe-area-inset-bottom))!important;max-width:100vw}
  .topbar{flex-wrap:wrap;gap:8px}
  .topbar h1{font-size:22px}
  .topbar .search{display:none;width:100%;max-width:none;order:5}
  body.sw-search-open .topbar .search{display:block}
  .topbar .search input{width:100%;min-height:44px;font-size:16px}
  #bizFilter{min-height:44px;max-width:46vw}
  /* top app bar */
  #swMobileTop{display:flex;position:fixed;top:0;left:0;right:0;z-index:55;
    align-items:center;gap:10px;padding:calc(8px + env(safe-area-inset-top)) 12px 8px;
    background:rgba(11,18,32,.94);backdrop-filter:blur(10px);
    border-bottom:1px solid var(--line,#22304d)}
  #swMobileTop .sw-m-ava{width:36px;height:36px;border-radius:11px;flex:none;
    display:flex;align-items:center;justify-content:center;font-weight:800;
    background:var(--brand,#14d3a2);color:#06281e;overflow:hidden}
  #swMobileTop .sw-m-ava img{width:100%;height:100%;object-fit:cover}
  #swMobileTop .sw-m-name{flex:1;min-width:0;line-height:1.15}
  #swMobileTop .sw-m-name b{display:block;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;font-size:15px}
  #swMobileTop .sw-m-name small{color:var(--muted,#93a4c4);font-size:11.5px}
  #swMobileTop .sw-m-live{font-size:11px;font-weight:700;color:#6ee7b7;white-space:nowrap}
  #swMobileTop button{min-width:44px;min-height:44px;border-radius:12px;border:1px solid var(--line,#22304d);
    background:var(--panel2,#16223c);color:var(--text,#e8eefc);font-size:17px}
  /* bottom navigation */
  #swBottomNav{display:flex;position:fixed;left:0;right:0;bottom:0;z-index:56;
    background:rgba(11,18,32,.97);border-top:1px solid var(--line,#22304d);
    padding:6px 4px calc(6px + env(safe-area-inset-bottom))}
  body.sw-kb #swBottomNav{display:none}
  #swBottomNav button{flex:1;position:relative;display:flex;flex-direction:column;align-items:center;
    gap:2px;background:none;border:0;color:var(--muted,#93a4c4);font-size:11px;font-weight:700;
    min-height:52px;padding:6px 2px;border-radius:12px;cursor:pointer}
  #swBottomNav button .sw-bn-ico{font-size:20px;line-height:1}
  #swBottomNav button.active{color:#14d3a2;background:rgba(20,211,162,.12)}
  #swBottomNav .sw-bn-badge{position:absolute;top:2px;right:calc(50% - 22px);min-width:18px;height:18px;
    border-radius:99px;background:#ef4444;color:#fff;font-size:11px;font-weight:800;
    display:flex;align-items:center;justify-content:center;padding:0 5px}
  /* More sheet */
  #swMoreBackdrop{display:block;position:fixed;inset:0;background:rgba(0,0,0,.55);z-index:57;
    opacity:0;pointer-events:none;transition:opacity .2s}
  #swMoreBackdrop.open{opacity:1;pointer-events:auto}
  #swMoreSheet{display:block;position:fixed;left:0;right:0;bottom:0;z-index:58;
    background:var(--panel,#101a2e);border-top:1px solid var(--line,#22304d);
    border-radius:20px 20px 0 0;padding:14px 14px calc(16px + env(safe-area-inset-bottom));
    transform:translateY(105%);transition:transform .25s ease;max-height:82dvh;overflow:auto}
  #swMoreSheet.open{transform:none}
  #swMoreSheet h3{margin:2px 4px 10px;font-size:16px}
  #swMoreSheet button{display:flex;width:100%;align-items:center;gap:12px;min-height:52px;
    background:var(--panel2,#16223c);border:1px solid var(--line,#22304d);color:var(--text,#e8eefc);
    border-radius:14px;padding:10px 14px;margin:0 0 8px;font-size:15px;font-weight:700;text-align:left}
  /* content: single column, touch targets, no overflow */
  .kpis{grid-template-columns:1fr 1fr!important;gap:10px}
  .grid2,.grid3{grid-template-columns:1fr!important}
  .card{border-radius:16px}
  button,.btn,.chip{min-height:44px}
  input,select,textarea{font-size:16px!important;min-height:44px;max-width:100%}
  table{display:block;overflow-x:auto;-webkit-overflow-scrolling:touch}
  .bubble{max-width:86%!important}
  .bubble img,.bubble video{max-width:100%;height:auto}
  .bubble audio{max-width:230px}
  .sys-pill,.bubble.event{max-width:94%}
  .modal,.drawer,[role="dialog"]{max-width:100vw!important;width:100vw!important;
    max-height:94dvh;overflow:auto;border-radius:18px 18px 0 0}
  /* inbox: list full screen -> chat full screen */
  body.sw-inbox main{padding-bottom:calc(84px + env(safe-area-inset-bottom))!important}
  .chat-layout,.chatwrap{grid-template-columns:1fr!important;height:auto!important}
  .chat-layout>.card:first-child,.chatwrap>.card:first-child{max-height:none!important}
  body.sw-chat-open .chat-layout>.card:first-child,
  body.sw-chat-open .chatwrap>.card:first-child{display:none!important}
  body:not(.sw-chat-open) #threadCard{display:none!important}
  body.sw-chat-open #threadCard{display:flex!important;flex-direction:column;
    height:calc(var(--vvh,100dvh) - 196px)!important;min-height:320px}
  body.sw-kb.sw-chat-open #threadCard{height:calc(var(--vvh,100dvh) - 118px)!important}
  #thread{flex:1;min-height:0;overflow-y:auto;-webkit-overflow-scrolling:touch}
  #swBackBtn{display:inline-flex!important;min-width:44px;min-height:44px;align-items:center;
    justify-content:center;border-radius:12px;border:1px solid var(--line,#22304d);
    background:var(--panel2,#16223c);color:var(--text,#e8eefc);font-size:19px;margin-right:8px;flex:none}
  /* details / assignment slide-over sheet */
  #guestDetailsCard{position:fixed!important;top:0;right:0;bottom:0;z-index:59;
    width:min(380px,94vw)!important;height:100dvh!important;overflow-y:auto;
    transform:translateX(105%);transition:transform .25s ease;margin:0!important;
    border-radius:18px 0 0 18px;box-shadow:-24px 0 60px rgba(0,0,0,.55)}
  body.sw-details-open #guestDetailsCard{transform:none}
  .quick{flex-wrap:nowrap!important;overflow-x:auto;-webkit-overflow-scrolling:touch;padding-bottom:4px}
  .quick button{flex:none}
  #swInboxHead{flex-wrap:wrap}
}
@media(min-width:821px){#swBackBtn{display:none!important}}
</style>
<script>
(function(){
"use strict";
var IS_ADMIN=!!document.querySelector('nav button[data-view]');
function $(id){return document.getElementById(id);}
function esc(s){return String(s==null?'':s).replace(/[&<>"']/g,function(c){
  return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});}
function actor(){try{return (window.__swMe&&__swMe.actor)||null;}catch(_){return null;}}
function biz(){
  try{
    if(!IS_ADMIN){var p=(typeof profile!=='undefined')?profile:null;if(p&&p.name)return p;}
    else{var bs=(typeof businesses!=='undefined')?businesses:null;
      var sel=$('bizFilter');var id=sel?sel.value:'';
      if(bs&&bs.length&&id){return bs.filter(function(b){
        return String(b.id)===String(id);})[0]||null;}
      return null; /* no business selected: admin identity, not arbitrary biz */}
  }catch(_){}
  return null;
}

/* ---------- 1) identity sync: rename reflects everywhere live ---------- */
var lastIdentSig='';
function applyIdentity(){
  var b=biz();if(!b||!b.name)return;
  var a=actor();
  var role=a?(a.role||'owner'):(IS_ADMIN?'admin':'owner');
  var uname=a?a.username:'';
  var sig=[b.id,b.name,b.type,b.location,b.logo,b.owner_name||'',role,uname].join('|');
  if(sig===lastIdentSig)return;
  lastIdentSig=sig;
  var bn=$('bizName');if(bn)bn.textContent=b.name;
  var bm=$('bizMeta');if(bm)bm.textContent=(b.type||'')+(b.location?' · '+b.location:'');
  var who=$('whoami');
  if(who&&!IS_ADMIN){who.dataset.teamDone='1';
    var _on=(b.owner_name||'').trim();
    var _an=a&&a.name&&a.name!==uname?a.name:'';
    var _disp=_on||_an;
    var _roleLbl=role==='owner'?'Owner':(role.charAt(0).toUpperCase()+role.slice(1));
    who.textContent=_disp?(_disp+' · '+_roleLbl)
      :((role==='owner'?'Owner account':'Team account')+' · ServeWisely');}
  document.title=b.name+' · ServeWisely '+(IS_ADMIN?'Admin':'Portal');
  var rt=$('replyText');
  if(rt)rt.placeholder='Reply as '+b.name+' on WhatsApp…';
  var mt=$('manualText');
  if(mt)mt.placeholder='Reply as '+b.name+' on WhatsApp…';
  document.querySelectorAll('[data-biz-name]').forEach(function(el){el.textContent=b.name;});
  var mn=document.querySelector('#swMobileTop .sw-m-name b');
  if(mn)mn.textContent=b.name;
  var ma=document.querySelector('#swMobileTop .sw-m-ava');
  if(ma){ma.innerHTML=b.logo?'<img alt="" src="'+esc(b.logo)+'">'
    :esc(b.name.trim().split(/\s+/).map(function(w){return w[0];}).slice(0,2).join('').toUpperCase());}
  /* v34: status line stays short — business name already in card above */
  window.__swIdentity={name:b.name,role:role,username:uname};
}
/* profile_changed arrives via existing SSE/poll loadAll -> profile state;
   this 1.5s identity check paints it everywhere without re-login/refresh.
   Also catches renames made by admin/another viewer. */
setInterval(applyIdentity,1500);
/* v32: fetch identity directly every 5s so a rename by admin/another
   viewer reflects here live even if RT polling is degraded. */
var _identFetching=false;
function fetchIdentity(){
  if(_identFetching||document.hidden)return;
  var tok=localStorage.getItem(IS_ADMIN?'sw_admin_token':'sw_portal_token');
  if(!tok&&!IS_ADMIN)return;
  _identFetching=true;
  var url=IS_ADMIN?'/admin/api/businesses':'/portal/api/profile';
  var headers={'Authorization':'Bearer '+(tok||'')};
  if(IS_ADMIN)headers['X-Admin-Password']=localStorage.getItem('sw_pw')||'';
  fetch(url,{headers:headers}).then(function(r){
    return r.ok?r.json():null;
  }).then(function(d){
    if(!d)return;
    try{
      if(IS_ADMIN){if(Array.isArray(d))businesses=d;}
      else if(d.name){profile=d;}
    }catch(_){}
    applyIdentity();
  }).catch(function(){}).then(function(){_identFetching=false;});
}
setInterval(fetchIdentity,5000);
document.addEventListener('visibilitychange',fetchIdentity);

/* ---------- 2) mobile app shell ---------- */
var NAV=IS_ADMIN
  ?[['overview','▦','Overview'],['businesses','▤','Businesses'],
    ['conversations','💬','Chats'],['alerts','⚠','Alerts']]
  :[['overview','◈','Overview'],['inbox','💬','Inbox'],
    ['customers','👥','Customers'],['alerts','⚠','Alerts']];
var MORE=IS_ADMIN
  ?[['customers','👥 Customers'],['team','👥 Team'],['settings','⚙ Settings']]
  :[['profile','▤ My Business'],['team','👥 Team'],
    ['password','🔑 Password']];
function curPage(){
  try{return IS_ADMIN?((typeof view!=='undefined')?view:'overview')
                     :((typeof page!=='undefined')?page:'overview');}
  catch(_){return 'overview';}
}
function go(p){if(window.show)show(p);closeMore();}
function badgeFor(p){
  var el=null;
  if(p==='inbox')el=$('navAttention');
  if(p==='alerts')el=$('navAlerts')||$('alertCount');
  if(!el||el.classList.contains('hidden'))return 0;
  return parseInt(el.textContent,10)||0;
}
function buildShell(){
  if($('swBottomNav'))return;
  var top=document.createElement('div');top.id='swMobileTop';
  top.innerHTML='<div class="sw-m-ava">SW</div>'+
    '<div class="sw-m-name"><b>ServeWisely</b><small id="swMobileSub">'+
    (IS_ADMIN?'Admin':'Owner Portal')+'</small></div>'+
    '<span class="sw-m-live" id="swMobileLive">● Live</span>'+
    '<button type="button" id="swMobileSearch" aria-label="Search">🔍</button>';
  document.body.appendChild(top);
  var nav=document.createElement('nav');nav.id='swBottomNav';
  nav.setAttribute('aria-label','Mobile');
  nav.innerHTML=NAV.map(function(n){
    return '<button type="button" data-mpage="'+n[0]+'">'+
      '<span class="sw-bn-ico">'+n[1]+'</span>'+n[2]+
      '<span class="sw-bn-badge" data-mbadge="'+n[0]+'" style="display:none"></span></button>';
  }).join('')+'<button type="button" data-mpage="__more">'+
    '<span class="sw-bn-ico">☰</span>More</button>';
  document.body.appendChild(nav);
  nav.addEventListener('click',function(e){
    var btn=e.target.closest('button[data-mpage]');if(!btn)return;
    if(btn.dataset.mpage==='__more'){openMore();return;}
    go(btn.dataset.mpage);
  });
  var bd=document.createElement('div');bd.id='swMoreBackdrop';
  bd.addEventListener('click',closeMore);
  document.body.appendChild(bd);
  var sheet=document.createElement('div');sheet.id='swMoreSheet';
  sheet.innerHTML='<h3>More</h3>'+MORE.map(function(m){
      return '<button type="button" data-more="'+m[0]+'">'+m[1]+'</button>';
    }).join('')+'<button type="button" data-more="__logout">↩ Log out</button>';
  document.body.appendChild(sheet);
  sheet.addEventListener('click',function(e){
    var btn=e.target.closest('button[data-more]');if(!btn)return;
    if(btn.dataset.more==='__logout'){closeMore();
      if(window.logout)logout();return;}
    go(btn.dataset.more);
  });
  $('swMobileSearch').addEventListener('click',function(){
    document.body.classList.toggle('sw-search-open');
    var inp=$('search')||$('globalSearch');
    if(inp&&document.body.classList.contains('sw-search-open'))inp.focus();
  });
  lastIdentSig='';applyIdentity();
}
function openMore(){buildShell();
  $('swMoreSheet').classList.add('open');
  $('swMoreBackdrop').classList.add('open');}
function closeMore(){var s=$('swMoreSheet'),b=$('swMoreBackdrop');
  if(s)s.classList.remove('open');if(b)b.classList.remove('open');}

/* inbox list -> chat toggle + back button + details sheet */
function chatOpen(){
  try{var c=(typeof current!=='undefined')?current:null;
    return !!(c&&(c.guest||c.guest_number||c.number));}catch(_){return false;}
}
function ensureBackBtn(){
  var card=$('threadCard');if(!card||$('swBackBtn'))return;
  var head=card.querySelector('.row')||card.firstElementChild;
  if(!head)return;
  var btn=document.createElement('button');
  btn.id='swBackBtn';btn.type='button';btn.textContent='‹';
  btn.setAttribute('aria-label','Back to chats');
  btn.addEventListener('click',function(){
    document.body.classList.remove('sw-chat-open','sw-details-open');
    try{current=null;}catch(_){}
    if(window.rtAdapter&&rtAdapter.clearSelection)rtAdapter.clearSelection();
    var p=curPage();if(window.show)show(p);
  });
  head.insertBefore(btn,head.firstChild);
}
document.addEventListener('click',function(e){
  var t=e.target;
  if(t.closest&&t.closest('button')&&
     /Details|📌/.test(t.closest('button').textContent||'')&&
     t.closest('#threadCard')){
    if(window.innerWidth<=820)
      document.body.classList.toggle('sw-details-open');
  }
  if(t.id==='guestDetailsCard')document.body.classList.remove('sw-details-open');
},true);

/* keyboard-safe viewport height */
function vp(){
  var h=window.visualViewport?window.visualViewport.height:window.innerHeight;
  document.documentElement.style.setProperty('--vvh',h+'px');
  document.body.classList.toggle('sw-kb',
    window.innerHeight-h>150&&window.innerWidth<=820);
}
if(window.visualViewport){
  window.visualViewport.addEventListener('resize',vp);
  window.visualViewport.addEventListener('scroll',vp);
}
window.addEventListener('resize',vp);vp();

/* lightweight sync tick: shell, active tab, badges, live pill, chat state.
   Signature-guarded: zero DOM writes when nothing changed. */
var lastTickSig='';
function tick(){
  var shell=$('shell');
  var loggedIn=shell&&!shell.classList.contains('hidden');
  document.body.classList.toggle('sw-logged-in',!!loggedIn);
  if(loggedIn)buildShell();
  var p=curPage(),open=chatOpen();
  var sig=[loggedIn,p,open,
    NAV.map(function(n){return badgeFor(n[0]);}).join(','),
    ($('swMobileLive')||{}).textContent].join('|');
  var live=document.querySelector('#swInboxHead .badge, .rt-pill, #liveStatus');
  var ml=$('swMobileLive');
  if(ml&&live&&live.textContent&&ml.textContent!==live.textContent.trim().slice(0,18))
    ml.textContent=live.textContent.trim().slice(0,18);
  if(sig===lastTickSig)return;
  lastTickSig=sig;
  document.body.classList.toggle('sw-chat-open',!!open);
  document.body.classList.toggle('sw-inbox',
    p==='inbox'||p==='conversations');
  if(!open)document.body.classList.remove('sw-details-open');
  ensureBackBtn();
  document.querySelectorAll('#swBottomNav button[data-mpage]').forEach(function(b){
    b.classList.toggle('active',b.dataset.mpage===p);
    var bd=b.querySelector('.sw-bn-badge');
    if(bd){var n=badgeFor(b.dataset.mpage);
      bd.textContent=n;bd.style.display=n?'flex':'none';}
  });
  var sub=$('swMobileSub');
  if(sub){var t=$('pageTitle');
    sub.textContent=(t?t.textContent:'')+(IS_ADMIN?' · Admin':' · Owner Portal');}
}
setInterval(tick,700);tick();applyIdentity();
window.__swV32={version:'32.0',applyIdentity:applyIdentity,
  openMore:openMore,closeMore:closeMore};
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V32_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V32_OVERLAY + "</body>")



# ------------------------------------------------------------ v33 billing
# Complete subscription / renewal system. Money is integer fils internally
# (100 fils = AED 1). Dates are Asia/Dubai calendar dates (UTC+4, no DST).
# No payment gateway is faked: admin records real payments manually and may
# paste an external payment link (e.g. Stripe) that the portal Pay button opens.
BILLING_CURRENCY = os.environ.get("BILLING_CURRENCY", "AED")
SERVE_WISELY_WHATSAPP = os.environ.get("SERVEWISELY_WHATSAPP", "971588090275")
SERVE_WISELY_EMAIL = os.environ.get("SERVEWISELY_EMAIL", "ostore2026@gmail.com")
BILLING_CYCLES = ("monthly", "quarterly", "yearly", "custom")

def billing_today():
    from datetime import date as _date
    return (datetime.now(timezone.utc) + timedelta(hours=4)).date()

def _bdate(v, default=None):
    from datetime import date as _date
    if isinstance(v, _date):
        return v
    try:
        return _date.fromisoformat(str(v)[:10])
    except Exception:
        return default

def _bmoney(v):
    """Parse AED amount (str/float/int) -> integer fils, Decimal-safe."""
    from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
    try:
        d = Decimal(str(v if v is not None else "0").replace(",", "").strip() or "0")
    except (InvalidOperation, ValueError):
        return 0
    return int((d * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))

def _bfmt(fils):
    fils = int(fils or 0)
    sign = "-" if fils < 0 else ""
    fils = abs(fils)
    return f"{sign}{BILLING_CURRENCY} {fils // 100:,}.{fils % 100:02d}"

def billing_add_months(d, months):
    import calendar as _cal
    from datetime import date as _date
    m = d.month - 1 + int(months)
    y = d.year + m // 12
    m = m % 12 + 1
    day = min(d.day, _cal.monthrange(y, m)[1])  # Jan 31 + 1mo -> Feb 28/29
    return _date(y, m, day)

def billing_add_cycle(d, cycle, custom_days=30):
    if cycle == "monthly":
        return billing_add_months(d, 1)
    if cycle == "quarterly":
        return billing_add_months(d, 3)
    if cycle == "yearly":
        return billing_add_months(d, 12)
    return d + timedelta(days=max(1, int(custom_days or 30)))

def billing_cycle_label(cycle, custom_days=None):
    return {"monthly": "Monthly", "quarterly": "Quarterly",
            "yearly": "Yearly"}.get(cycle, f"Every {int(custom_days or 30)} days")

def billing_monthly_equiv(amount_fils, cycle, custom_days=30):
    if cycle == "monthly":
        return int(amount_fils or 0)
    if cycle == "quarterly":
        return round(int(amount_fils or 0) / 3)
    if cycle == "yearly":
        return round(int(amount_fils or 0) / 12)
    return round(int(amount_fils or 0) * 30 / max(1, int(custom_days or 30)))


# ------------------------------------------------------------ v35 entitlements
# Real SaaS plan gating: a business gets exactly the features in its
# plan. Trial/active/due-soon/past-due(grace) = features ON.
# Expired(beyond grace)/suspended/cancelled/no-plan = premium features
# OFF immediately; minimal access remains (login, Overview basic,
# Inbox read-only, Billing to renew). Data is never deleted.
FEATURE_CATALOG = [
    ("ai_replies", "AI auto-replies", "AI answers guests on WhatsApp automatically"),
    ("radar_alerts", "Service Rescue Radar", "Bad-review risk scoring, Radar alerts page and manager WhatsApp alerts"),
    ("customers_crm", "Customers CRM", "Customer list, profiles and segments"),
    ("team_members", "Team members", "Team logins with roles and permissions (seat limit applies)"),
    ("chat_assignment", "Chat assignment", "Assign chats, status and priority workflow"),
    ("attachments", "Attachments", "Send and receive photos, documents and videos"),
    ("voice_notes", "Voice notes", "Record and send WhatsApp voice notes"),
    ("quick_replies", "Quick replies", "One-tap reply templates in the inbox"),
    ("templates", "WhatsApp templates", "Send approved template messages to start chats"),
    ("search", "Global search", "Search guests, messages and issues"),
    ("analytics_overview", "Advanced analytics", "Risk distribution and detailed overview analytics"),
    ("export_import", "Export & import", "Export chats/customers and import customer lists"),
    ("branding_logo", "Logo & branding", "Business logo and brand colour"),
    ("internal_notes", "Internal notes", "Private team notes inside chats"),
    ("guest_memory", "Guest memory", "Guest tags, VIP flags, notes and photo"),
    ("billing_view", "Billing & invoices", "Plan, renewal, payments and invoices in the portal"),
]
FEATURE_KEYS = [k for k, _, _ in FEATURE_CATALOG]
FEATURE_LABELS = {k: label for k, label, _ in FEATURE_CATALOG}
PLAN_TIER_FEATURES = {
    "starter": ["ai_replies", "radar_alerts", "customers_crm", "team_members",
                "quick_replies", "billing_view"],
    "growth": ["ai_replies", "radar_alerts", "customers_crm", "team_members",
               "chat_assignment", "attachments", "voice_notes", "quick_replies",
               "templates", "search", "internal_notes", "guest_memory",
               "billing_view"],
    "pro": list(FEATURE_KEYS),
}
PLAN_TIER_SEATS = {"starter": 2, "growth": 5, "pro": 999}
ENTITLEMENT_ACTIVE_STATUSES = ("trial", "active", "due_soon", "past_due")
_ENT_CACHE = {}

def invalidate_entitlements(business_id=None):
    if business_id is None:
        _ENT_CACHE.clear()
    else:
        _ENT_CACHE.pop(int(business_id), None)

def _plan_entitlements(plan_row):
    """(feature key set, team_seats) for a plan row. Legacy custom plans
    with entitlements never set (NULL) keep all features until edited."""
    if not plan_row:
        return set(), 0
    d = dict(plan_row)
    raw = d.get("entitlements")
    if raw is None:
        feats = set(FEATURE_KEYS)
    else:
        try:
            feats = {k for k in json.loads(raw or "[]") if k in FEATURE_KEYS}
        except Exception:
            feats = set()
    seats = d.get("team_seats")
    try:
        seats = int(seats) if seats is not None else 999
    except Exception:
        seats = 999
    return feats, seats

def entitlements_for_business(business_id):
    """Effective entitlements right now. Cached <=5s; invalidated on any
    billing/plan change so suspend/upgrade applies immediately."""
    try:
        bid = int(business_id)
    except Exception:
        bid = business_id
    hit = _ENT_CACHE.get(bid)
    if hit and time.time() - hit[0] < 5:
        return hit[1]
    with _db_lock, db() as conn:
        billing_init(conn)
        sub_row = current_sub_row(conn, bid)
        sub = dict(sub_row) if sub_row else None
        status, days = billing_status(sub) if sub else ("no_plan", None)
        plan_row = None
        if sub and sub.get("plan_id"):
            plan_row = conn.execute("SELECT * FROM plans WHERE id=?",
                                    (sub["plan_id"],)).fetchone()
        plan_feats, seats = _plan_entitlements(plan_row)
        seats_used = conn.execute(
            "SELECT COUNT(*) c FROM team_members WHERE business_id=? AND is_active=1",
            (bid,)).fetchone()["c"]
        # lowest active plan that includes each feature (upgrade hint)
        needed = {}
        for pr in conn.execute(
                "SELECT * FROM plans WHERE is_active=1 ORDER BY sort_order,id").fetchall():
            pf, _ = _plan_entitlements(pr)
            for k in pf:
                needed.setdefault(k, pr["name"])
    active = status in ENTITLEMENT_ACTIVE_STATUSES
    read_only = not active
    reasons = {
        "no_plan": "No plan is assigned yet. Ask ServeWisely to assign a plan to unlock features.",
        "expired": "Your subscription has expired. Renew to unlock your plan features again.",
        "suspended": "Your subscription is suspended. Contact ServeWisely or renew to unlock features.",
        "cancelled": "Your subscription is cancelled. Contact ServeWisely to restart and unlock features.",
    }
    catalog = []
    features = {}
    for key, label, desc in FEATURE_CATALOG:
        included = key in plan_feats
        # Billing stays reachable while read-only so the owner can renew.
        effective = bool(active and included) or key == "billing_view"
        features[key] = effective
        catalog.append({"key": key, "label": label, "description": desc,
                        "included": included, "effective": effective,
                        "needed_plan": needed.get(key, "a higher plan")})
    data = {
        "business_id": bid, "status": status,
        "status_label": BILLING_STATUS_LABELS.get(status, status),
        "plan_id": sub.get("plan_id") if sub else None,
        "plan_name": plan_row["name"] if plan_row else "No plan",
        "cycle": sub.get("cycle") if sub else None,
        "renewal_date": sub.get("renewal_date") if sub else None,
        "days_remaining": days, "active": active, "read_only": read_only,
        "reason": "" if active else reasons.get(status, ""),
        "features": features,
        "plan_features": {k: (k in plan_feats) for k in FEATURE_KEYS},
        "catalog": catalog,
        "limits": {"team_seats": seats if active else 0,
                   "plan_team_seats": seats, "team_seats_used": seats_used,
                   "team_seats_label": "Unlimited" if seats >= 999 else str(seats)},
        "enforcement": ("Plan features are on during trial, active, due-soon and "
                        "past-due grace. Expired, suspended, cancelled or no-plan "
                        "businesses keep login, basic Overview, read-only Inbox and "
                        "Billing; premium features lock until renewal/reactivation. "
                        "Data is never deleted."),
    }
    _ENT_CACHE[bid] = (time.time(), data)
    return data

def has_feature(business_id, key):
    try:
        return bool(entitlements_for_business(business_id)["features"].get(key))
    except Exception:
        return False

def feature_gate(business_id, key):
    """None if allowed, else (403, obj) with feature_not_in_plan."""
    ent = entitlements_for_business(business_id)
    if ent["features"].get(key):
        return None
    label = FEATURE_LABELS.get(key, key)
    if ent["read_only"]:
        msg = (f"{label} is locked: {ent['reason']} "
               f"Open Billing to renew or contact ServeWisely.")
    else:
        need = next((c["needed_plan"] for c in ent["catalog"]
                     if c["key"] == key), "a higher plan")
        msg = (f"{label} is not included in your {ent['plan_name']} plan. "
               f"It is available on the {need} plan — request an upgrade in Billing.")
    return 403, {"error": msg, "code": "feature_not_in_plan", "feature": key,
                 "feature_label": label, "plan_name": ent["plan_name"],
                 "status": ent["status"], "entitlements": ent}

def read_only_gate(business_id, action="send messages"):
    ent = entitlements_for_business(business_id)
    if not ent["read_only"]:
        return None
    return 403, {"error": (f"Your account is read-only, so you cannot {action} right now. "
                           f"{ent['reason']}"),
                 "code": "subscription_read_only", "status": ent["status"],
                 "plan_name": ent["plan_name"], "entitlements": ent}

def publish_entitlements(business_id):
    invalidate_entitlements(business_id)
    try:
        ent = entitlements_for_business(business_id)
    except Exception:
        ent = {}
    publish("entitlements_changed", business_id,
            {"business_id": business_id, "entitlements": ent})
    publish("billing_updated", business_id, {"business_id": business_id})

def portal_feature_for(path, method="GET", data=None):
    """Map portal API path -> plan feature key (None = basic access:
    login, Overview basic, Inbox read, Billing/renew, profile basics)."""
    data = data or {}
    if path.startswith("/portal/api/customers/export") or \
            path.startswith("/portal/api/customers/import") or \
            path == "/portal/api/thread/export":
        return "export_import"
    if path.startswith("/portal/api/customers"):
        return "customers_crm"
    if path.startswith("/portal/api/team"):
        if path.endswith("/team/owner-profile"):
            return None
        if path.endswith("/team/auto-assign"):
            return "chat_assignment"
        return "team_members"
    if path in ("/portal/api/chat/assign", "/portal/api/chat/status",
                "/portal/api/chat/join"):
        return "chat_assignment"
    if path == "/portal/api/chat/note":
        return "internal_notes"
    if path.startswith("/portal/api/alerts"):
        return "radar_alerts"
    if path == "/portal/api/search":
        return "search"
    if path == "/portal/api/template-send":
        return "templates"
    if path == "/portal/api/guest/update":
        return "guest_memory"
    if path == "/portal/api/attachment":
        mime = str(data.get("mime") or "").lower()
        if data.get("voice") or mime.startswith("audio/"):
            return "voice_notes"
        return "attachments"
    if path == "/portal/api/profile/update":
        if "logo" in data or "brand_color" in data:
            return "branding_logo"
        if "quick_replies" in data:
            return "quick_replies"
        if data.get("ai_enabled"):
            return "ai_replies"
        return None
    return None

def billing_init(conn):
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS plans (
            id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL,
            description TEXT DEFAULT '', features TEXT DEFAULT '[]',
            monthly_fils INTEGER DEFAULT 0, quarterly_fils INTEGER DEFAULT 0,
            yearly_fils INTEGER DEFAULT 0, setup_fee_fils INTEGER DEFAULT 0,
            trial_days INTEGER DEFAULT 0, is_active INTEGER DEFAULT 1,
            sort_order INTEGER DEFAULT 0, created_at TEXT, updated_at TEXT);
        CREATE TABLE IF NOT EXISTS subscriptions (
            id INTEGER PRIMARY KEY AUTOINCREMENT, business_id INTEGER NOT NULL,
            plan_id INTEGER, cycle TEXT DEFAULT 'monthly',
            custom_days INTEGER DEFAULT 30, amount_fils INTEGER DEFAULT 0,
            setup_fee_fils INTEGER DEFAULT 0, currency TEXT DEFAULT 'AED',
            start_date TEXT, renewal_date TEXT, trial_end TEXT,
            grace_days INTEGER DEFAULT 7, status_override TEXT DEFAULT '',
            cancel_at_period_end INTEGER DEFAULT 0, payment_link TEXT DEFAULT '',
            notes TEXT DEFAULT '', is_current INTEGER DEFAULT 1,
            created_at TEXT, updated_at TEXT);
        CREATE TABLE IF NOT EXISTS payments (
            id INTEGER PRIMARY KEY AUTOINCREMENT, business_id INTEGER NOT NULL,
            subscription_id INTEGER, invoice_number TEXT UNIQUE,
            amount_fils INTEGER DEFAULT 0, currency TEXT DEFAULT 'AED',
            method TEXT DEFAULT 'bank_transfer', reference TEXT DEFAULT '',
            paid_date TEXT, period_start TEXT, period_end TEXT,
            notes TEXT DEFAULT '', payment_link TEXT DEFAULT '',
            status TEXT DEFAULT 'paid', created_at TEXT);
        CREATE TABLE IF NOT EXISTS billing_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT, business_id INTEGER,
            subscription_id INTEGER, event_type TEXT, detail TEXT DEFAULT '',
            actor TEXT DEFAULT '', created_at TEXT);
        CREATE TABLE IF NOT EXISTS plan_change_requests (
            id INTEGER PRIMARY KEY AUTOINCREMENT, business_id INTEGER NOT NULL,
            current_plan_id INTEGER, requested_plan_id INTEGER,
            requested_cycle TEXT DEFAULT 'monthly', message TEXT DEFAULT '',
            status TEXT DEFAULT 'open', created_at TEXT, resolved_at TEXT);
        CREATE INDEX IF NOT EXISTS idx_sub_biz ON subscriptions(business_id,is_current);
        CREATE INDEX IF NOT EXISTS idx_pcr_status ON plan_change_requests(status,id);
        CREATE INDEX IF NOT EXISTS idx_pay_biz ON payments(business_id,paid_date);
        CREATE INDEX IF NOT EXISTS idx_bev_biz ON billing_events(business_id,id);
    """)
    # v36 plan-request receiving system columns + pending plan change
    _rcols = {r[1] for r in conn.execute("PRAGMA table_info(plan_change_requests)").fetchall()}
    for _c, _t in (("admin_note","TEXT DEFAULT ''"),("decided_at","TEXT"),
                   ("decided_by","TEXT DEFAULT ''"),("contacted_at","TEXT"),
                   ("invoice_id","INTEGER"),("effective","TEXT DEFAULT ''")):
        if _c not in _rcols:
            conn.execute(f"ALTER TABLE plan_change_requests ADD COLUMN {_c} {_t}")
    if conn.execute("SELECT 1 FROM plan_change_requests WHERE status IN ('open','') LIMIT 1").fetchone():
        conn.execute("UPDATE plan_change_requests SET status='pending' WHERE status IN ('open','')")
    _scols = {r[1] for r in conn.execute("PRAGMA table_info(subscriptions)").fetchall()}
    for _c, _t in (("pending_plan_id","INTEGER"),("pending_cycle","TEXT"),
                   ("pending_amount_fils","INTEGER"),("pending_effective_date","TEXT")):
        if _c not in _scols:
            conn.execute(f"ALTER TABLE subscriptions ADD COLUMN {_c} {_t}")
    _paycols = {r[1] for r in conn.execute("PRAGMA table_info(payments)").fetchall()}
    if "due_date" not in _paycols:
        conn.execute("ALTER TABLE payments ADD COLUMN due_date TEXT")
    _pcols = {r[1] for r in conn.execute("PRAGMA table_info(plans)").fetchall()}
    if "entitlements" not in _pcols:
        conn.execute("ALTER TABLE plans ADD COLUMN entitlements TEXT")
    if "team_seats" not in _pcols:
        conn.execute("ALTER TABLE plans ADD COLUMN team_seats INTEGER")
    # v35: backfill entitlement tiers for the seeded example plans (only
    # where never set). Unknown legacy custom plans keep NULL = all
    # features until admin edits them in the feature matrix.
    for _nm, _tier in (("Starter", "starter"), ("Growth", "growth"), ("Pro", "pro")):
        _row = conn.execute("SELECT id,entitlements FROM plans WHERE name=?", (_nm,)).fetchone()
        if _row and not _row["entitlements"]:
            conn.execute("UPDATE plans SET entitlements=?,team_seats=? WHERE id=?",
                         (json.dumps(PLAN_TIER_FEATURES[_tier]),
                          PLAN_TIER_SEATS[_tier], _row["id"]))
    if conn.execute("SELECT COUNT(*) c FROM plans").fetchone()["c"] == 0:
        seed = [
            ("Starter", "Editable example plan — change prices/features any time.",
             ["WhatsApp AI assistant", "Service Rescue Radar", "Owner portal inbox"],
             49900, 134700, 478800, 99900, 7, 1),
            ("Growth", "Editable example plan — change prices/features any time.",
             ["Everything in Starter", "Team members & assignment", "Customers CRM",
              "Voice notes & attachments"],
             99900, 269700, 959000, 149900, 7, 2),
            ("Pro", "Editable example plan — change prices/features any time.",
             ["Everything in Growth", "Priority support", "Multi-branch ready"],
             199900, 539700, 1919000, 249900, 14, 3),
        ]
        for name, desc, feats, mo, q, y, setup, trial, sort in seed:
            _tier = name.lower()
            conn.execute(
                "INSERT INTO plans (name,description,features,monthly_fils,quarterly_fils,"
                "yearly_fils,setup_fee_fils,trial_days,is_active,sort_order,created_at,updated_at,"
                "entitlements,team_seats) "
                "VALUES (?,?,?,?,?,?,?,?,1,?,?,?,?,?)",
                (name, desc, json.dumps(feats), mo, q, y, setup, trial, sort,
                 now_iso(), now_iso(),
                 json.dumps(PLAN_TIER_FEATURES.get(_tier, [])),
                 PLAN_TIER_SEATS.get(_tier, 2)))
    # Backfill: every existing business gets a current no-plan subscription so
    # admin sees a clear "assign a plan" prompt. v35: no-plan = read-only
    # limited access until a plan is assigned.
    for b in conn.execute("SELECT id FROM businesses").fetchall():
        if not conn.execute(
                "SELECT id FROM subscriptions WHERE business_id=? AND is_current=1",
                (b["id"],)).fetchone():
            conn.execute(
                "INSERT INTO subscriptions (business_id,plan_id,cycle,amount_fils,currency,"
                "start_date,grace_days,is_current,created_at,updated_at) "
                "VALUES (?,NULL,'monthly',0,?,?,7,1,?,?)",
                (b["id"], BILLING_CURRENCY, billing_today().isoformat(),
                 now_iso(), now_iso()))

def _billing_event(conn, bid, sub_id, event_type, detail="", actor="admin"):
    conn.execute(
        "INSERT INTO billing_events (business_id,subscription_id,event_type,detail,actor,created_at) "
        "VALUES (?,?,?,?,?,?)", (bid, sub_id, event_type, str(detail)[:1000], actor, now_iso()))

def plan_view(row):
    d = dict(row)
    try:
        d["features"] = json.loads(d.get("features") or "[]")
    except Exception:
        d["features"] = [x.strip() for x in str(d.get("features") or "").splitlines() if x.strip()]
    for k in ("monthly_fils", "quarterly_fils", "yearly_fils", "setup_fee_fils"):
        d[k.replace("_fils", "")] = round(int(d.get(k) or 0) / 100, 2)
        d[k.replace("_fils", "_fmt")] = _bfmt(d.get(k))
    d["is_active"] = bool(d.get("is_active"))
    _feats, _seats = _plan_entitlements(row)
    d["entitlements"] = [k for k in FEATURE_KEYS if k in _feats]
    d["entitlement_labels"] = [FEATURE_LABELS[k] for k in d["entitlements"]]
    d["team_seats"] = _seats
    d["team_seats_label"] = "Unlimited" if _seats >= 999 else str(_seats)
    return d

def billing_status(sub, today=None):
    """Computed lifecycle status. Returns (status, days_remaining)."""
    today = today or billing_today()
    if not sub or not sub.get("plan_id"):
        return "no_plan", None
    renewal = _bdate(sub.get("renewal_date"))
    days = (renewal - today).days if renewal else None
    override = (sub.get("status_override") or "").strip()
    if override == "suspended":
        return "suspended", days
    if override == "cancelled":
        return "cancelled", days
    if sub.get("cancel_at_period_end") and renewal and today >= renewal:
        return "cancelled", days
    trial_end = _bdate(sub.get("trial_end"))
    if trial_end and today <= trial_end:
        return "trial", (trial_end - today).days
    if days is None:
        return "active", None
    if days < 0:
        return ("past_due" if -days <= int(sub.get("grace_days") or 7) else "expired"), days
    if days <= 7:
        return "due_soon", days
    return "active", days

BILLING_STATUS_LABELS = {
    "no_plan": "No plan assigned", "trial": "Trial", "active": "Active",
    "due_soon": "Due soon", "past_due": "Past due (grace)",
    "expired": "Expired", "suspended": "Suspended", "cancelled": "Cancelled"}

def sub_view(conn, row, today=None):
    if row is None:
        return None
    d = dict(row)
    today = today or billing_today()
    status, days = billing_status(d, today)
    plan = None
    if d.get("plan_id"):
        pr = conn.execute("SELECT * FROM plans WHERE id=?", (d["plan_id"],)).fetchone()
        plan = plan_view(pr) if pr else None
    d["plan"] = plan
    d["plan_name"] = plan["name"] if plan else "No plan"
    d["status"] = status
    d["status_label"] = BILLING_STATUS_LABELS.get(status, status)
    d["days_remaining"] = days
    d["cycle_label"] = billing_cycle_label(d.get("cycle"), d.get("custom_days"))
    d["amount"] = round(int(d.get("amount_fils") or 0) / 100, 2)
    d["amount_fmt"] = _bfmt(d.get("amount_fils"))
    d["setup_fee"] = round(int(d.get("setup_fee_fils") or 0) / 100, 2)
    d["setup_fee_fmt"] = _bfmt(d.get("setup_fee_fils"))
    d["monthly_equiv_fils"] = billing_monthly_equiv(
        d.get("amount_fils"), d.get("cycle"), d.get("custom_days"))
    d["monthly_equiv_fmt"] = _bfmt(d["monthly_equiv_fils"])
    d["ai_blocked"] = status in ("expired", "suspended", "cancelled")
    try:
        _ent = entitlements_for_business(d.get("business_id"))
        d["entitlements"] = _ent
        d["features_on"] = [FEATURE_LABELS[k] for k in FEATURE_KEYS
                            if _ent["features"].get(k)]
        d["read_only"] = _ent["read_only"]
    except Exception:
        d["entitlements"] = None
        d["features_on"] = []
        d["read_only"] = d["ai_blocked"]
    d["cancel_at_period_end"] = bool(d.get("cancel_at_period_end"))
    renewal = _bdate(d.get("renewal_date"))
    start = _bdate(d.get("start_date"))
    if renewal and start and renewal > start:
        total = max(1, (renewal - start).days)
        elapsed = min(total, max(0, (today - start).days))
        d["period_progress"] = round(elapsed / total * 100)
    else:
        d["period_progress"] = 0
    return d

def current_sub_row(conn, business_id):
    billing_init(conn)
    _row = conn.execute(
        "SELECT * FROM subscriptions WHERE business_id=? AND is_current=1 "
        "ORDER BY id DESC LIMIT 1", (business_id,)).fetchone()
    if _row and _row["pending_plan_id"] and _row["pending_effective_date"] \
            and _bdate(_row["pending_effective_date"]) \
            and billing_today() >= _bdate(_row["pending_effective_date"]):
        conn.execute(
            "UPDATE subscriptions SET plan_id=?,cycle=?,amount_fils=?,"
            "pending_plan_id=NULL,pending_cycle=NULL,pending_amount_fils=NULL,"
            "pending_effective_date=NULL,status_override='',updated_at=? WHERE id=?",
            (_row["pending_plan_id"], _row["pending_cycle"] or _row["cycle"],
             _row["pending_amount_fils"] or 0, now_iso(), _row["id"]))
        _billing_event(conn, business_id, _row["id"], "pending_plan_applied",
                       "Approved plan change took effect at renewal", actor="system")
        invalidate_entitlements(business_id)
        _pend_plan = conn.execute("SELECT name FROM plans WHERE id=?",
                                  (_row["pending_plan_id"],)).fetchone()
        conn.commit()
        notify_business(business_id, "plan_changed",
                        "Your new plan is now active",
                        f"The {_pend_plan['name'] if _pend_plan else 'new'} plan "
                        f"took effect at renewal. Features are updated.",
                        link_page="billing", entity_type="subscription",
                        entity_id=_row["id"],
                        dedupe_key=f"pendingplan:{_row['id']}:"
                                   f"{_row['pending_effective_date']}")
    return conn.execute(
        "SELECT * FROM subscriptions WHERE business_id=? AND is_current=1 "
        "ORDER BY id DESC LIMIT 1", (business_id,)).fetchone()

def billing_ai_blocked(business_id):
    """v35: AI auto-reply only when the plan includes ai_replies AND the
    subscription is trial/active/due-soon/past-due-grace. Expired,
    suspended, cancelled and no-plan businesses get no AI replies."""
    try:
        return not has_feature(business_id, "ai_replies")
    except Exception:
        return False

def payment_view(row):
    d = dict(row)
    d["amount"] = round(int(d.get("amount_fils") or 0) / 100, 2)
    d["amount_fmt"] = _bfmt(d.get("amount_fils"))
    return d

def plan_request_view(conn, row):
    d = dict(row)
    if d.get("status") in ("open", "", None):
        d["status"] = "pending"
    for key, col in (("current_plan_name", "current_plan_id"),
                     ("requested_plan_name", "requested_plan_id")):
        if not d.get(key) and d.get(col):
            pr = conn.execute("SELECT name FROM plans WHERE id=?", (d[col],)).fetchone()
            d[key] = pr["name"] if pr else None
    d["status_label"] = {"pending": "Pending", "approved": "Approved",
                         "rejected": "Rejected", "cancelled": "Cancelled",
                         "done": "Done"}.get(d["status"], d["status"])
    return d

def billing_for_business(business_id):
    today = billing_today()
    with _db_lock, db() as conn:
        billing_init(conn)
        biz = conn.execute("SELECT * FROM businesses WHERE id=?", (business_id,)).fetchone()
        if not biz:
            return None
        sub = sub_view(conn, current_sub_row(conn, business_id), today)
        plans = [plan_view(r) for r in conn.execute(
            "SELECT * FROM plans WHERE is_active=1 ORDER BY sort_order,id").fetchall()]
        payments = [payment_view(r) for r in conn.execute(
            "SELECT * FROM payments WHERE business_id=? ORDER BY paid_date DESC,id DESC",
            (business_id,)).fetchall()]
        events = [dict(r) for r in conn.execute(
            "SELECT * FROM billing_events WHERE business_id=? ORDER BY id DESC LIMIT 50",
            (business_id,)).fetchall()]
        requests = [plan_request_view(conn, r) for r in conn.execute(
            "SELECT * FROM plan_change_requests WHERE business_id=? ORDER BY id DESC LIMIT 20",
            (business_id,)).fetchall()]
        bd = dict(biz)
    return {"business": {"id": bd["id"], "name": bd["name"], "type": bd.get("type"),
                         "location": bd.get("location"), "logo": bd.get("logo") or "",
                         "owner_name": bd.get("owner_name") or "",
                         "owner_phone": bd.get("owner_phone") or "",
                         "owner_email": bd.get("owner_email") or "",
                         "manager_number": bd.get("manager_number") or ""},
            "subscription": sub, "plans": plans, "payments": payments,
            "entitlements": entitlements_for_business(business_id),
            "feature_catalog": [{"key": k, "label": l, "description": d}
                                for k, l, d in FEATURE_CATALOG],
            "events": events, "requests": requests, "today": today.isoformat(),
            "currency": BILLING_CURRENCY,
            "contact": {"whatsapp": SERVE_WISELY_WHATSAPP, "email": SERVE_WISELY_EMAIL},
            "enforcement": ("Your plan features stay on during trial, active, due-soon "
                            "and past-due grace. If the subscription expires beyond "
                            "grace, is suspended or cancelled, premium features lock "
                            "immediately: AI replies and Radar alerts pause, sending "
                            "becomes read-only, and locked modules need renewal or an "
                            "upgrade. Login, basic Overview, read-only Inbox and "
                            "Billing always remain, and no data is deleted. Renewing "
                            "or upgrading unlocks features immediately.")}

def admin_billing():
    today = billing_today()
    with _db_lock, db() as conn:
        billing_init(conn)
        plans = [plan_view(r) for r in conn.execute(
            "SELECT * FROM plans ORDER BY sort_order,id").fetchall()]
        businesses = []
        for b in conn.execute("SELECT * FROM businesses ORDER BY id").fetchall():
            bd = dict(b)
            sub = sub_view(conn, current_sub_row(conn, bd["id"]), today)
            businesses.append({
                "id": bd["id"], "name": bd["name"], "type": bd.get("type"),
                "location": bd.get("location"), "logo": bd.get("logo") or "",
                "owner_name": bd.get("owner_name") or "",
                "owner_phone": bd.get("owner_phone") or "",
                "manager_number": bd.get("manager_number") or "",
                "subscription": sub})
        payments = [payment_view(r) for r in conn.execute(
            "SELECT p.*, b.name AS business_name FROM payments p "
            "LEFT JOIN businesses b ON b.id=p.business_id "
            "ORDER BY p.paid_date DESC,p.id DESC LIMIT 100").fetchall()]
        requests = [plan_request_view(conn, r) for r in conn.execute(
            "SELECT r.*, b.name AS business_name, b.owner_name, b.owner_phone, "
            "b.owner_email, b.manager_number, p.name AS requested_plan_name, "
            "cp.name AS current_plan_name "
            "FROM plan_change_requests r LEFT JOIN businesses b ON b.id=r.business_id "
            "LEFT JOIN plans p ON p.id=r.requested_plan_id "
            "LEFT JOIN plans cp ON cp.id=r.current_plan_id "
            "ORDER BY (r.status IN ('pending','open')) DESC, r.id DESC LIMIT 100").fetchall()]
        events = [dict(r) for r in conn.execute(
            "SELECT e.*, b.name AS business_name FROM billing_events e "
            "LEFT JOIN businesses b ON b.id=e.business_id ORDER BY e.id DESC LIMIT 50").fetchall()]
    live = [b for b in businesses
            if b["subscription"] and b["subscription"]["status"]
            in ("trial", "active", "due_soon", "past_due")]
    mrr = sum(b["subscription"]["monthly_equiv_fils"] for b in live)
    month_prefix = today.strftime("%Y-%m")
    collected = sum(p["amount_fils"] for p in payments
                    if str(p.get("paid_date") or "").startswith(month_prefix)
                    and p.get("status") == "paid")
    # collected must cover all payments this month, not just latest 100
    with _db_lock, db() as conn:
        row = conn.execute(
            "SELECT COALESCE(SUM(amount_fils),0) s FROM payments "
            "WHERE status='paid' AND substr(paid_date,1,7)=?", (month_prefix,)).fetchone()
        collected = int(row["s"] or 0)
    outstanding = sum(b["subscription"]["amount_fils"] for b in businesses
                      if b["subscription"] and b["subscription"]["status"]
                      in ("past_due", "expired"))
    def _days(b):
        d = b["subscription"]["days_remaining"] if b["subscription"] else None
        return 99999 if d is None else d
    expiring7 = [b for b in businesses if b["subscription"]
                 and b["subscription"]["status"] in ("trial", "due_soon")
                 and (b["subscription"]["days_remaining"] or 99) <= 7]
    expiring30 = [b for b in businesses if b["subscription"]
                  and b["subscription"]["status"] in ("trial", "active", "due_soon")
                  and (b["subscription"]["days_remaining"] or 99) <= 30]
    by_plan = {}
    for b in live:
        name = b["subscription"]["plan_name"]
        by_plan.setdefault(name, {"plan": name, "businesses": 0, "mrr_fils": 0})
        by_plan[name]["businesses"] += 1
        by_plan[name]["mrr_fils"] += b["subscription"]["monthly_equiv_fils"]
    for v in by_plan.values():
        v["mrr_fmt"] = _bfmt(v["mrr_fils"])
    return {"today": today.isoformat(), "currency": BILLING_CURRENCY,
            "feature_catalog": [{"key": k, "label": l, "description": d}
                                for k, l, d in FEATURE_CATALOG],
            "plans": plans, "businesses": sorted(businesses, key=_days),
            "payments": payments, "requests": requests, "events": events,
            "summary": {
                "mrr_fils": mrr, "mrr_fmt": _bfmt(mrr),
                "collected_month_fils": collected,
                "collected_month_fmt": _bfmt(collected),
                "outstanding_fils": outstanding,
                "outstanding_fmt": _bfmt(outstanding),
                "active": sum(1 for b in businesses if b["subscription"]
                              and b["subscription"]["status"] in ("active", "due_soon")),
                "trial": sum(1 for b in businesses if b["subscription"]
                             and b["subscription"]["status"] == "trial"),
                "past_due": sum(1 for b in businesses if b["subscription"]
                                and b["subscription"]["status"] == "past_due"),
                "expired": sum(1 for b in businesses if b["subscription"]
                               and b["subscription"]["status"] == "expired"),
                "no_plan": sum(1 for b in businesses if b["subscription"]
                               and b["subscription"]["status"] == "no_plan"),
                "expiring_7": len(expiring7), "expiring_30": len(expiring30),
                "pending_requests": sum(1 for r in requests if r["status"] == "pending")},
            "expiring_7": expiring7, "expiring_30": expiring30,
            "revenue_by_plan": sorted(by_plan.values(), key=lambda x: -x["mrr_fils"])}

def _next_invoice_number(conn, paid_date):
    year = paid_date.year
    prefix = f"SW-INV-{year}-"
    row = conn.execute(
        "SELECT invoice_number FROM payments WHERE invoice_number LIKE ? "
        "ORDER BY invoice_number DESC LIMIT 1", (prefix + "%",)).fetchone()
    seq = 1
    if row:
        try:
            seq = int(str(row["invoice_number"]).rsplit("-", 1)[1]) + 1
        except Exception:
            seq = conn.execute("SELECT COUNT(*) c FROM payments").fetchone()["c"] + 1
    while conn.execute("SELECT id FROM payments WHERE invoice_number=?",
                       (f"{prefix}{seq:04d}",)).fetchone():
        seq += 1
    return f"{prefix}{seq:04d}"

def _plan_cycle_price(plan_row, cycle):
    return int(plan_row[{"monthly": "monthly_fils", "quarterly": "quarterly_fils",
                         "yearly": "yearly_fils"}.get(cycle, "monthly_fils")] or 0)

def billing_admin_post(path, data):
    today = billing_today()
    with _db_lock, db() as conn:
        billing_init(conn)
        if path == "/admin/api/billing/plan/save":
            name = str(data.get("name") or "").strip()[:80]
            if not name:
                return 400, {"error": "Plan name is required"}
            feats = data.get("features")
            if isinstance(feats, str):
                feats = [x.strip() for x in feats.splitlines() if x.strip()]
            ent_in = data.get("entitlements")
            if ent_in is None:
                ent_list = None  # legacy caller: keep existing / all for new
            elif isinstance(ent_in, dict):
                ent_list = [k for k in FEATURE_KEYS if ent_in.get(k)]
            else:
                ent_list = [k for k in FEATURE_KEYS if k in set(ent_in or [])]
            seats_in = data.get("team_seats")
            try:
                seats_val = max(0, min(999, int(seats_in))) if seats_in not in (None, "") else None
            except Exception:
                seats_val = None
            vals = (name, str(data.get("description") or "")[:500],
                    json.dumps(list(feats or [])[:30]),
                    _bmoney(data.get("monthly")), _bmoney(data.get("quarterly")),
                    _bmoney(data.get("yearly")), _bmoney(data.get("setup_fee")),
                    max(0, min(365, int(data.get("trial_days") or 0))),
                    1 if data.get("is_active", True) else 0,
                    int(data.get("sort_order") or 0))
            pid = data.get("id")
            if pid:
                old = conn.execute("SELECT * FROM plans WHERE id=?", (pid,)).fetchone()
                if ent_list is None:
                    ent_json = old["entitlements"] if old else None
                else:
                    ent_json = json.dumps(ent_list)
                if seats_val is None:
                    seats_val = old["team_seats"] if old else 999
                conn.execute(
                    "UPDATE plans SET name=?,description=?,features=?,monthly_fils=?,"
                    "quarterly_fils=?,yearly_fils=?,setup_fee_fils=?,trial_days=?,"
                    "is_active=?,sort_order=?,updated_at=?,entitlements=?,team_seats=? WHERE id=?",
                    (*vals, now_iso(), ent_json, seats_val, pid))
            else:
                cur = conn.execute(
                    "INSERT INTO plans (name,description,features,monthly_fils,quarterly_fils,"
                    "yearly_fils,setup_fee_fils,trial_days,is_active,sort_order,created_at,updated_at,"
                    "entitlements,team_seats) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (*vals, now_iso(), now_iso(),
                     json.dumps(ent_list) if ent_list is not None else None,
                     seats_val if seats_val is not None else 999))
                pid = cur.lastrowid
            _billing_event(conn, None, None, "plan_saved",
                           f"Plan {name} saved · features: "
                           f"{', '.join(ent_list) if ent_list is not None else 'unchanged'}"
                           f" · seats {seats_val}")
            row = conn.execute("SELECT * FROM plans WHERE id=?", (pid,)).fetchone()
            affected = [r["business_id"] for r in conn.execute(
                "SELECT business_id FROM subscriptions WHERE plan_id=? AND is_current=1",
                (pid,)).fetchall()]
            conn.commit()
            invalidate_entitlements()
            if ent_list is not None and affected:
                _fh = hashlib.sha256(
                    (ent_json or "").encode()).hexdigest()[:12]
                for _bid in affected:
                    notify_business(
                        _bid, "features_updated", "Plan features updated",
                        f"Your {name} plan features were updated by "
                        f"ServeWisely. Open Billing to see what is included.",
                        link_page="billing", entity_type="plan",
                        entity_id=int(pid),
                        dedupe_key=f"plan:{pid}:features:{_fh}:{_bid}")
            for _bid in affected:
                publish_entitlements(_bid)
            return 200, {"ok": True, "plan": plan_view(row),
                         "affected_businesses": affected}
        if path == "/admin/api/billing/plan/deactivate":
            conn.execute("UPDATE plans SET is_active=0,updated_at=? WHERE id=?",
                         (now_iso(), data.get("id")))
            return 200, {"ok": True}
        bid = data.get("business_id")
        if path in ("/admin/api/billing/request/resolve",
                    "/admin/api/billing/request/action") and not bid:
            _rr = conn.execute("SELECT business_id FROM plan_change_requests WHERE id=?",
                               (data.get("request_id"),)).fetchone()
            bid = _rr["business_id"] if _rr else None
        if not bid or not conn.execute("SELECT id FROM businesses WHERE id=?", (bid,)).fetchone():
            return 404, {"error": "business not found"}
        bid = int(bid)
        sub_row = current_sub_row(conn, bid)
        if path == "/admin/api/billing/subscription/save":
            plan_id = data.get("plan_id") or None
            plan = conn.execute("SELECT * FROM plans WHERE id=?", (plan_id,)).fetchone() \
                if plan_id else None
            if plan_id and not plan:
                return 404, {"error": "plan not found"}
            cycle = data.get("cycle") if data.get("cycle") in BILLING_CYCLES else "monthly"
            custom_days = max(1, min(3650, int(data.get("custom_days") or 30)))
            start = _bdate(data.get("start_date"), today)
            amount = data.get("amount")
            amount_fils = _bmoney(amount) if amount not in (None, "") else \
                (_plan_cycle_price(plan, cycle) if plan else 0)
            setup_fils = _bmoney(data["setup_fee"]) if data.get("setup_fee") not in (None, "") \
                else (int(plan["setup_fee_fils"] or 0) if plan else 0)
            trial_days = data.get("trial_days")
            trial_days = int(trial_days) if trial_days not in (None, "") else \
                (int(plan["trial_days"] or 0) if plan else 0)
            use_trial = bool(data.get("start_trial")) and trial_days > 0
            trial_end = start + timedelta(days=trial_days) if use_trial else None
            renewal = _bdate(data.get("renewal_date"))
            if not renewal:
                renewal = trial_end or billing_add_cycle(start, cycle, custom_days)
            _old_sub = current_sub_row(conn, bid)
            _had_plan = bool(_old_sub and _old_sub["plan_id"])
            grace = max(0, min(90, int(data.get("grace_days")
                                        if data.get("grace_days") not in (None, "") else 7)))
            conn.execute("UPDATE subscriptions SET is_current=0,updated_at=? "
                         "WHERE business_id=? AND is_current=1", (now_iso(), bid))
            cur = conn.execute(
                "INSERT INTO subscriptions (business_id,plan_id,cycle,custom_days,amount_fils,"
                "setup_fee_fils,currency,start_date,renewal_date,trial_end,grace_days,"
                "payment_link,notes,is_current,created_at,updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,1,?,?)",
                (bid, plan_id, cycle, custom_days, amount_fils, setup_fils,
                 BILLING_CURRENCY, start.isoformat(), renewal.isoformat(),
                 trial_end.isoformat() if trial_end else None, grace,
                 str(data.get("payment_link") or "")[:500],
                 str(data.get("notes") or "")[:1000], now_iso(), now_iso()))
            _billing_event(conn, bid, cur.lastrowid, "subscription_assigned",
                           f"{plan['name'] if plan else 'No plan'} · {cycle} · "
                           f"{_bfmt(amount_fils)} · renewal {renewal.isoformat()}")
            conn.commit()
            if plan:
                notify_business(
                    bid, "plan_changed" if _had_plan else "plan_assigned",
                    "Plan updated" if _had_plan else "Plan assigned 🎉",
                    f"You are on the {plan['name']} plan ({cycle}, "
                    f"{_bfmt(amount_fils)}). Renewal date: "
                    f"{renewal.isoformat()}.",
                    link_page="billing", entity_type="subscription",
                    entity_id=cur.lastrowid,
                    dedupe_key=f"subassign:{cur.lastrowid}")
            publish_entitlements(bid)
            return 200, {"ok": True, "billing": billing_for_business(bid)}
        if not sub_row:
            return 404, {"error": "subscription not found"}
        sub = dict(sub_row)
        if path == "/admin/api/billing/payment/record":
            paid_date = _bdate(data.get("paid_date"), today)
            amount_fils = _bmoney(data.get("amount")) if data.get("amount") not in (None, "") \
                else int(sub["amount_fils"] or 0)
            if amount_fils <= 0:
                return 400, {"error": "Payment amount must be above zero"}
            extend = data.get("extend", True) is not False
            renewal = _bdate(sub.get("renewal_date"))
            period_start = period_end = None
            if extend:
                base = max(today, renewal) if renewal else today
                period_start = base
                period_end = billing_add_cycle(base, sub.get("cycle") or "monthly",
                                               sub.get("custom_days"))
            else:
                period_start = _bdate(data.get("period_start"), paid_date)
                period_end = _bdate(data.get("period_end"), renewal or paid_date)
            inv = _next_invoice_number(conn, paid_date)
            cur = conn.execute(
                "INSERT INTO payments (business_id,subscription_id,invoice_number,amount_fils,"
                "currency,method,reference,paid_date,period_start,period_end,notes,"
                "payment_link,status,created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?, 'paid',?)",
                (bid, sub["id"], inv, amount_fils, BILLING_CURRENCY,
                 str(data.get("method") or "bank_transfer")[:40],
                 str(data.get("reference") or "")[:120], paid_date.isoformat(),
                 period_start.isoformat() if period_start else None,
                 period_end.isoformat() if period_end else None,
                 str(data.get("notes") or "")[:1000],
                 str(data.get("payment_link") or sub.get("payment_link") or "")[:500],
                 now_iso()))
            if extend and period_end:
                conn.execute(
                    "UPDATE subscriptions SET renewal_date=?,trial_end=NULL,"
                    "status_override='',cancel_at_period_end=0,updated_at=? WHERE id=?",
                    (period_end.isoformat(), now_iso(), sub["id"]))
            _billing_event(conn, bid, sub["id"], "payment_recorded",
                           f"{inv} · {_bfmt(amount_fils)} · {data.get('method') or 'bank_transfer'}"
                           + (f" · renewal extended to {period_end.isoformat()}" if extend and period_end else ""))
            invalidate_entitlements(bid)
            pay = conn.execute("SELECT * FROM payments WHERE id=?", (cur.lastrowid,)).fetchone()
            _biz_nm = _biz_name(conn, bid)
            conn.commit()
            notify_business(
                bid, "payment_received", "Payment received 💰",
                f"{_bfmt(amount_fils)} received. Invoice {inv} is ready"
                + (f"; renewal extended to {period_end.isoformat()}."
                   if extend and period_end else "."),
                link_page="billing",
                link_params={"invoice_id": cur.lastrowid},
                entity_type="payment", entity_id=cur.lastrowid,
                dedupe_key=f"payment:{cur.lastrowid}:portal")
            notify_admin(
                bid, "payment_recorded", f"Payment recorded: {_biz_nm}",
                f"{_bfmt(amount_fils)} · invoice {inv}"
                + (f" · renewal {period_end.isoformat()}"
                   if extend and period_end else ""),
                link_page="billing", link_params={"business_id": bid},
                entity_type="payment", entity_id=cur.lastrowid,
                dedupe_key=f"payment:{cur.lastrowid}:admin")
            publish_entitlements(bid)
            return 200, {"ok": True, "payment": payment_view(pay),
                         "billing": billing_for_business(bid)}
        if path == "/admin/api/billing/action":
            action = str(data.get("action") or "")
            renewal = _bdate(sub.get("renewal_date"), today)
            detail = ""
            if action == "extend":
                days = int(data.get("days") or 0)
                if not days:
                    return 400, {"error": "Enter days to extend"}
                new_r = renewal + timedelta(days=days)
                conn.execute("UPDATE subscriptions SET renewal_date=?,updated_at=? WHERE id=?",
                             (new_r.isoformat(), now_iso(), sub["id"]))
                detail = f"Extended {days} days to {new_r.isoformat()}"
            elif action == "suspend":
                conn.execute("UPDATE subscriptions SET status_override='suspended',updated_at=? WHERE id=?",
                             (now_iso(), sub["id"]))
                detail = "Suspended by admin (features locked, read-only inbox + Billing)"
            elif action == "reactivate":
                conn.execute("UPDATE subscriptions SET status_override='',"
                             "cancel_at_period_end=0,updated_at=? WHERE id=?",
                             (now_iso(), sub["id"]))
                detail = "Reactivated by admin"
            elif action == "cancel":
                if data.get("immediate"):
                    conn.execute("UPDATE subscriptions SET status_override='cancelled',updated_at=? WHERE id=?",
                                 (now_iso(), sub["id"]))
                    detail = "Cancelled immediately by admin"
                else:
                    conn.execute("UPDATE subscriptions SET cancel_at_period_end=1,updated_at=? WHERE id=?",
                                 (now_iso(), sub["id"]))
                    detail = f"Will cancel at period end ({renewal.isoformat()})"
            elif action == "change_plan":
                plan = conn.execute("SELECT * FROM plans WHERE id=?",
                                    (data.get("plan_id"),)).fetchone()
                if not plan:
                    return 404, {"error": "plan not found"}
                cycle = data.get("cycle") if data.get("cycle") in BILLING_CYCLES else sub["cycle"]
                old_amt = int(sub["amount_fils"] or 0)
                new_amt = _bmoney(data["amount"]) if data.get("amount") not in (None, "") \
                    else _plan_cycle_price(plan, cycle)
                days_left = max(0, (renewal - today).days)
                detail = (f"Changed to {plan['name']} · {cycle} · {_bfmt(new_amt)} "
                          f"(was {_bfmt(old_amt)}). Renewal date unchanged "
                          f"({renewal.isoformat()}, {days_left} days left); settle any "
                          f"proration difference manually.")
                conn.execute("UPDATE subscriptions SET plan_id=?,cycle=?,amount_fils=?,"
                             "custom_days=?,updated_at=? WHERE id=?",
                             (plan["id"], cycle, new_amt,
                              max(1, int(data.get("custom_days") or sub["custom_days"] or 30)),
                              now_iso(), sub["id"]))
            elif action == "set_payment_link":
                conn.execute("UPDATE subscriptions SET payment_link=?,updated_at=? WHERE id=?",
                             (str(data.get("payment_link") or "")[:500], now_iso(), sub["id"]))
                detail = "Payment link updated"
            elif action == "reminder":
                biz = dict(conn.execute("SELECT * FROM businesses WHERE id=?", (bid,)).fetchone())
                view = sub_view(conn, sub_row, today)
                msg = (f"Assalamualaikum {biz['name']} team, this is ServeWisely. "
                       f"Your {view['plan_name']} plan ({view['cycle_label']}, "
                       f"{view['amount_fmt']}) renews on {sub.get('renewal_date') or '—'}"
                       + (f" ({view['days_remaining']} days left)" if view["days_remaining"] is not None else "")
                       + ". Please renew to keep AI guest replies running without interruption."
                       + (f"\nPay here: {sub['payment_link']}" if sub.get("payment_link") else
                          "\nReply here and we will share payment details."))
                _billing_event(conn, bid, sub["id"], "reminder_sent", msg)
                to = _digits(biz.get("owner_phone") or biz.get("manager_number") or "")
                result = {"ok": True, "message": msg,
                          "wa_link": f"https://wa.me/{to}?text=" +
                                     urllib.parse.quote(msg) if to else "",
                          "to": to}
                if data.get("send_whatsapp") and to and biz.get("phone_number_id"):
                    try:
                        send_whatsapp(biz["phone_number_id"], to, msg)
                        result["sent_via_whatsapp"] = True
                    except Exception as exc:
                        result["sent_via_whatsapp"] = False
                        result["wa_error"] = str(exc) + " (free-form WhatsApp needs the "
                        result["wa_error"] += "24-hour window; use the wa.me link or an approved template)"
                publish("billing_updated", bid, {"business_id": bid})
                return 200, result
            else:
                return 400, {"error": "unknown billing action"}
            _billing_event(conn, bid, sub["id"], f"action_{action}", detail)
            _biz_nm = _biz_name(conn, bid)
            conn.commit()
            _act_notif = {
                "suspend": ("subscription_suspended", "Subscription suspended",
                            "Your ServeWisely subscription is suspended. "
                            "Premium features are locked; open Billing to renew."),
                "reactivate": ("subscription_reactivated",
                               "Subscription reactivated ▶️",
                               "Your subscription is active again and plan "
                               "features are unlocked."),
                "cancel": ("subscription_cancelled", "Subscription cancelled",
                           detail + ". Open Billing or contact ServeWisely "
                           "to restart."),
                "change_plan": ("plan_changed", "Plan changed",
                                detail),
                "extend": ("subscription_extended", "Renewal extended",
                           detail + "."),
            }.get(action)
            if _act_notif:
                _ts = int(time.time())
                notify_business(bid, _act_notif[0], _act_notif[1],
                                _act_notif[2], link_page="billing",
                                entity_type="subscription",
                                entity_id=sub["id"],
                                dedupe_key=f"subaction:{sub['id']}:{action}:{_ts}")
                if action in ("suspend", "cancel"):
                    notify_admin(bid, _act_notif[0],
                                 f"{_act_notif[1]}: {_biz_nm}", detail,
                                 link_page="billing",
                                 link_params={"business_id": bid},
                                 entity_type="subscription",
                                 entity_id=sub["id"],
                                 dedupe_key=f"subaction:{sub['id']}:{action}:{_ts}:admin")
            publish_entitlements(bid)
            return 200, {"ok": True, "detail": detail, "billing": billing_for_business(bid)}
        if path in ("/admin/api/billing/request/resolve",
                    "/admin/api/billing/request/action"):
            rid = data.get("request_id")
            req_row = conn.execute(
                "SELECT * FROM plan_change_requests WHERE id=?", (rid,)).fetchone()
            if not req_row:
                return 404, {"error": "plan request not found"}
            req = dict(req_row)
            bid = req["business_id"]
            sub_row = current_sub_row(conn, bid)
            sub = dict(sub_row) if sub_row else {"id": None}
            action = str(data.get("action") or "").strip().lower()
            if not action:  # legacy resolve: done -> approved bookkeeping only
                action = "done"
            note = str(data.get("admin_note") or data.get("note") or "")[:500]
            if req["status"] not in ("pending", "open") and action in ("approve", "reject"):
                return 409, {"error": f"Request already {req['status']}"}
            invoice_id = None
            detail = ""
            if action == "contacted":
                conn.execute("UPDATE plan_change_requests SET contacted_at=?,"
                             "admin_note=CASE WHEN ?<>'' THEN ? ELSE admin_note END "
                             "WHERE id=?", (now_iso(), note, note, rid))
                detail = f"Plan request #{rid} marked contacted"
            elif action == "reject":
                conn.execute("UPDATE plan_change_requests SET status='rejected',"
                             "admin_note=?,decided_at=?,decided_by='admin',resolved_at=? "
                             "WHERE id=?", (note, now_iso(), now_iso(), rid))
                detail = f"Plan request #{rid} rejected" + (f": {note}" if note else "")
            elif action == "approve":
                plan = conn.execute("SELECT * FROM plans WHERE id=?",
                                    (req["requested_plan_id"],)).fetchone()
                if not plan:
                    return 404, {"error": "requested plan no longer exists"}
                cycle = req["requested_cycle"] if req["requested_cycle"] in BILLING_CYCLES else "monthly"
                new_amt = _plan_cycle_price(plan, cycle)
                effective = str(data.get("effective") or "immediate").lower()
                renewal = _bdate(sub.get("renewal_date"))
                if effective == "renewal" and renewal and renewal > today:
                    conn.execute(
                        "UPDATE subscriptions SET pending_plan_id=?,pending_cycle=?,"
                        "pending_amount_fils=?,pending_effective_date=?,updated_at=? WHERE id=?",
                        (plan["id"], cycle, new_amt, renewal.isoformat(),
                         now_iso(), sub["id"]))
                    due_fils = new_amt
                    period_start, period_end = renewal, billing_add_cycle(
                        renewal, cycle, sub.get("custom_days") or 30)
                    detail = (f"Approved: {plan['name']} ({cycle}) from renewal "
                              f"{renewal.isoformat()}")
                else:
                    effective = "immediate"
                    old_amt = int(sub.get("amount_fils") or 0)
                    due_fils = max(0, new_amt - old_amt)
                    conn.execute(
                        "UPDATE subscriptions SET plan_id=?,cycle=?,amount_fils=?,"
                        "status_override='',cancel_at_period_end=0,updated_at=? WHERE id=?",
                        (plan["id"], cycle, new_amt, now_iso(), sub["id"]))
                    period_start = today
                    period_end = renewal or billing_add_cycle(
                        today, cycle, sub.get("custom_days") or 30)
                    detail = f"Approved: {plan['name']} ({cycle}) effective immediately"
                if due_fils > 0:
                    inv_no = _next_invoice_number(conn, today)
                    cur = conn.execute(
                        "INSERT INTO payments (business_id,subscription_id,invoice_number,"
                        "amount_fils,currency,method,reference,paid_date,period_start,"
                        "period_end,notes,status,due_date,created_at) "
                        "VALUES (?,?,?,?,?,'payment_link',?,NULL,?,?,?,'due',?,?)",
                        (bid, sub["id"], inv_no, due_fils, BILLING_CURRENCY,
                         f"Plan request #{rid}", period_start.isoformat(),
                         period_end.isoformat(),
                         f"Amount due for approved plan change to {plan['name']}",
                         period_start.isoformat(), now_iso()))
                    invoice_id = cur.lastrowid
                    detail += f"; invoice {inv_no} due {_bfmt(due_fils)}"
                conn.execute("UPDATE plan_change_requests SET status='approved',"
                             "admin_note=?,decided_at=?,decided_by='admin',resolved_at=?,"
                             "invoice_id=?,effective=? WHERE id=?",
                             (note, now_iso(), now_iso(), invoice_id, effective, rid))
            else:  # legacy done
                conn.execute("UPDATE plan_change_requests SET status='approved',"
                             "decided_at=?,decided_by='admin',resolved_at=? WHERE id=?",
                             (now_iso(), now_iso(), rid))
                detail = f"Plan request #{rid} marked done"
            _billing_event(conn, bid, sub.get("id"), f"plan_request_{action}", detail)
            _req_plan = conn.execute("SELECT name FROM plans WHERE id=?",
                                     (req.get("requested_plan_id"),)).fetchone()
            _req_plan_nm = _req_plan["name"] if _req_plan else "requested"
            conn.commit()
            if action == "approve":
                notify_business(
                    bid, "plan_request_approved", "Plan change approved ✅",
                    f"Your {_req_plan_nm} plan request was approved"
                    + (" from your renewal date." if effective == "renewal"
                       else " and is active now.")
                    + (f" Note: {note}" if note else ""),
                    link_page="billing", entity_type="plan_change_request",
                    entity_id=int(rid),
                    dedupe_key=f"planreq:{rid}:approved")
                if invoice_id:
                    notify_business(
                        bid, "invoice_due", "Invoice due 🧾",
                        f"An amount is due for your approved plan change. "
                        f"Open Billing to view the invoice and pay.",
                        link_page="billing",
                        link_params={"invoice_id": invoice_id},
                        entity_type="payment", entity_id=invoice_id,
                        dedupe_key=f"invoice:{invoice_id}:due:portal")
                    notify_admin(
                        bid, "invoice_due_created",
                        f"Invoice due created: {_biz_name_from_id(bid)}",
                        detail, link_page="billing",
                        link_params={"business_id": bid},
                        entity_type="payment", entity_id=invoice_id,
                        dedupe_key=f"invoice:{invoice_id}:due:admin")
            elif action == "reject":
                notify_business(
                    bid, "plan_request_rejected", "Plan change not approved",
                    f"Your {_req_plan_nm} plan request was not approved."
                    + (f" Reason: {note}" if note else
                       " Contact ServeWisely for details."),
                    link_page="billing", entity_type="plan_change_request",
                    entity_id=int(rid),
                    dedupe_key=f"planreq:{rid}:rejected")
            elif action == "contacted":
                notify_business(
                    bid, "plan_request_contacted",
                    "ServeWisely replied to your plan request 📞",
                    note or "We are reviewing your plan-change request "
                            "and will update you soon.",
                    link_page="billing", entity_type="plan_change_request",
                    entity_id=int(rid),
                    dedupe_key=f"planreq:{rid}:contacted:{billing_today().isoformat()}")
            publish("plan_request_updated", bid,
                    {"business_id": bid, "request_id": rid, "action": action})
            publish_entitlements(bid)
            return 200, {"ok": True, "detail": detail, "invoice_id": invoice_id,
                         "billing": billing_for_business(bid)}
    return 404, {"error": "not found"}

def billing_portal_post(business_id, path, data, actor):
    if path == "/portal/api/billing/plan-change-request/cancel":
        with _db_lock, db() as conn:
            billing_init(conn)
            rid = data.get("request_id")
            row = conn.execute(
                "SELECT * FROM plan_change_requests WHERE id=? AND business_id=?",
                (rid, business_id)).fetchone()
            if not row:
                return 404, {"error": "plan request not found"}
            if row["status"] not in ("pending", "open"):
                return 409, {"error": f"Request already {row['status']}; it cannot be cancelled"}
            conn.execute("UPDATE plan_change_requests SET status='cancelled',"
                         "decided_at=?,decided_by=?,resolved_at=? WHERE id=?",
                         (now_iso(), actor.get("name", "owner"), now_iso(), rid))
            sub = current_sub_row(conn, business_id)
            _billing_event(conn, business_id, sub["id"] if sub else None,
                           "plan_request_cancelled", f"Request #{rid} cancelled by customer",
                           actor=actor.get("name", "owner"))
            conn.commit()
        notify_admin(business_id, "plan_request_cancelled",
                     "Plan-change request cancelled",
                     f"{_biz_name_from_id(business_id)} cancelled plan "
                     f"request #{rid}.",
                     link_page="billing",
                     link_params={"request_id": rid,
                                  "business_id": business_id},
                     entity_type="plan_change_request", entity_id=int(rid),
                     dedupe_key=f"planreq:{rid}:cancelled")
        publish("plan_request_updated", business_id,
                {"business_id": business_id, "request_id": rid, "action": "cancelled"})
        return 200, {"ok": True, "billing": billing_for_business(business_id)}
    if path != "/portal/api/billing/plan-change-request":
        return 404, {"error": "not found"}
    with _db_lock, db() as conn:
        billing_init(conn)
        sub = current_sub_row(conn, business_id)
        plan = conn.execute("SELECT * FROM plans WHERE id=? AND is_active=1",
                            (data.get("requested_plan_id"),)).fetchone()
        if not plan:
            return 404, {"error": "plan not found"}
        cycle = data.get("requested_cycle") if data.get("requested_cycle") in BILLING_CYCLES else "monthly"
        dup = conn.execute(
            "SELECT id FROM plan_change_requests WHERE business_id=? "
            "AND requested_plan_id=? AND requested_cycle=? "
            "AND status IN ('pending','open') ORDER BY id DESC LIMIT 1",
            (business_id, plan["id"], cycle)).fetchone()
        if dup:
            return 409, {"error": "You already have a pending request for this plan. "
                                  "ServeWisely will reply soon — you can cancel it below "
                                  "if you want to change it.",
                         "code": "duplicate_plan_request", "request_id": dup["id"],
                         "billing": billing_for_business(business_id)}
        cur = conn.execute(
            "INSERT INTO plan_change_requests (business_id,current_plan_id,requested_plan_id,"
            "requested_cycle,message,status,created_at) VALUES (?,?,?,?,?,'pending',?)",
            (business_id, sub["plan_id"] if sub else None, plan["id"], cycle,
             str(data.get("message") or "")[:500], now_iso()))
        _billing_event(conn, business_id, sub["id"] if sub else None,
                       "plan_change_requested",
                       f"Requested {plan['name']} · {cycle}", actor=actor.get("name", "owner"))
        conn.commit()
        request_id = cur.lastrowid
    notify_admin(business_id, "plan_request_submitted",
                 "New plan-change request",
                 f"{billing_for_business(business_id)['business']['name']} "
                 f"requested the {plan['name']} plan ({cycle}).",
                 link_page="billing",
                 link_params={"request_id": request_id,
                              "business_id": business_id},
                 entity_type="plan_change_request", entity_id=request_id,
                 dedupe_key=f"planreq:{request_id}:submitted")
    publish("plan_request_created", business_id,
            {"business_id": business_id, "request_id": request_id,
             "requested_plan": plan["name"], "requested_cycle": cycle})
    publish("billing_updated", business_id, {"business_id": business_id,
                                             "plan_change_request": request_id})
    biz = billing_for_business(business_id)
    msg = (f"Hello ServeWisely, we are {biz['business']['name']}. "
           f"We would like to change to the {plan['name']} plan ({cycle}). "
           f"Please confirm the amount and payment details.")
    return 200, {"ok": True, "request_id": request_id, "status": "pending",
                 "whatsapp_link": f"https://wa.me/{SERVE_WISELY_WHATSAPP}?text=" +
                                  urllib.parse.quote(msg),
                 "billing": biz}

def billing_invoice(business_id, payment_id):
    with _db_lock, db() as conn:
        billing_init(conn)
        row = conn.execute(
            "SELECT p.*, b.name AS business_name, b.location AS business_location, "
            "pl.name AS plan_name FROM payments p "
            "LEFT JOIN businesses b ON b.id=p.business_id "
            "LEFT JOIN subscriptions s ON s.id=p.subscription_id "
            "LEFT JOIN plans pl ON pl.id=s.plan_id WHERE p.id=?", (payment_id,)).fetchone()
        if not row:
            return None
        if business_id and row["business_id"] != business_id:
            return "forbidden"
        d = payment_view(row)
        d["business_name"] = row["business_name"]
        d["business_location"] = row["business_location"]
        d["plan_name"] = row["plan_name"] or "ServeWisely subscription"
        d["seller"] = {"name": "ServeWisely", "email": SERVE_WISELY_EMAIL,
                       "whatsapp": SERVE_WISELY_WHATSAPP}
        return d

def billing_export_csv():
    data = admin_billing()
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["business", "plan", "cycle", "amount", "currency", "start_date",
                "renewal_date", "days_remaining", "status", "payment_link"])
    for b in data["businesses"]:
        s = b["subscription"] or {}
        w.writerow([b["name"], s.get("plan_name"), s.get("cycle_label"),
                    s.get("amount"), BILLING_CURRENCY, s.get("start_date"),
                    s.get("renewal_date"), s.get("days_remaining"),
                    s.get("status"), s.get("payment_link") or ""])
    w.writerow([])
    w.writerow(["invoice", "business", "paid_date", "amount", "method", "reference",
                "period_start", "period_end"])
    for p in data["payments"]:
        w.writerow([p.get("invoice_number"), p.get("business_name"), p.get("paid_date"),
                    p.get("amount"), p.get("method"), p.get("reference"),
                    p.get("period_start"), p.get("period_end")])
    return buf.getvalue()

def billing_daily_check():
    """Cron-ready: log due-soon/past-due reminders once per day per business.
    Safe to call repeatedly; also invoked opportunistically by admin billing load."""
    today = billing_today()
    created = 0
    _threshold_jobs = []
    _threshold_all = []
    with _db_lock, db() as conn:
        billing_init(conn)
        for b in conn.execute("SELECT id,name FROM businesses").fetchall():
            sub_row = current_sub_row(conn, b["id"])
            if not sub_row:
                continue
            status, days = billing_status(dict(sub_row), today)
            if status in ("trial", "active", "due_soon", "past_due",
                          "expired"):
                _threshold_all.append((b["id"], b["name"], dict(sub_row),
                                       status, days))
            if status not in ("trial", "due_soon", "past_due", "expired"):
                continue
            marker = f"auto-reminder {today.isoformat()} {status}"
            exists = conn.execute(
                "SELECT id FROM billing_events WHERE business_id=? AND event_type='auto_reminder' "
                "AND detail LIKE ?", (b["id"], marker + "%")).fetchone()
            if exists:
                continue
            _billing_event(conn, b["id"], sub_row["id"], "auto_reminder",
                           f"{marker}: {b['name']} status {status}, days_remaining {days}, "
                           f"renewal {sub_row['renewal_date']}", actor="system")
            created += 1
            _threshold_jobs.append((b["id"], b["name"], dict(sub_row),
                                    status, days))
    # Threshold bells fire even if today's auto-reminder was already logged
    # (dedupe keys make them once-per-cycle); commit first so the notify
    # writer never contends with this connection's write transaction.
    for _bid, _nm, _sub, _st, _days in _threshold_all:
        with _db_lock, db() as _c2:
            notifications_init(_c2)
            created += _notify_renewal_thresholds(
                _c2, _bid, _nm, _sub, _st, _days, today)
    return {"date": today.isoformat(), "reminders_logged": created}



# ------------------------------------------------------------ v37 notifications
# Notification center (bell) for admin + portal, real-SaaS practice:
# persistent rows, per-reader read/cleared state, dedupe keys so redeploys
# and daily checks never spam, audience-scoped SSE delivery, preferences
# (sound / browser / admin radar+billing type toggles), 200-row retention.
NOTIF_ICONS = {
    "plan_request_submitted": "📩", "plan_request_cancelled": "↩️",
    "plan_request_approved": "✅", "plan_request_rejected": "❌",
    "plan_request_contacted": "📞", "payment_received": "💰",
    "payment_recorded": "💰", "invoice_due": "🧾",
    "invoice_due_created": "🧾", "plan_assigned": "🎉",
    "plan_changed": "🔄", "features_updated": "✨",
    "renewal_due_7d": "⏰", "renewal_due_1d": "⏰",
    "trial_ending": "⏳", "past_due": "⚠️", "expired": "⛔",
    "subscription_suspended": "⏸️", "subscription_reactivated": "▶️",
    "subscription_cancelled": "🚫", "subscription_extended": "📅",
    "business_created": "🏢", "radar_alert": "🚨",
}
# Portal types that are billing-category: only owner / billing.view sees them.
NOTIF_BILLING_CATEGORIES = ("billing", "plan", "payment", "subscription")

def notifications_init(conn):
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS notifications (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            audience TEXT NOT NULL,               -- 'admin' | 'business'
            business_id INTEGER,
            user_key TEXT,                        -- NULL = broadcast to audience
            type TEXT NOT NULL,
            category TEXT DEFAULT 'system',
            title TEXT NOT NULL,
            body TEXT DEFAULT '',
            icon TEXT DEFAULT '🔔',
            link_page TEXT DEFAULT '',
            link_params TEXT DEFAULT '{}',
            entity_type TEXT DEFAULT '',
            entity_id INTEGER,
            dedupe_key TEXT UNIQUE,
            is_read INTEGER DEFAULT 0,
            read_at TEXT,
            created_at TEXT);
        CREATE INDEX IF NOT EXISTS idx_notif_aud
            ON notifications(audience,business_id,id);
        CREATE TABLE IF NOT EXISTS notification_reads (
            notification_id INTEGER NOT NULL,
            reader_key TEXT NOT NULL,
            state TEXT DEFAULT 'read',            -- 'read' | 'cleared'
            read_at TEXT,
            PRIMARY KEY (notification_id, reader_key));
        CREATE TABLE IF NOT EXISTS notification_prefs (
            reader_key TEXT PRIMARY KEY,
            sound INTEGER DEFAULT 1,
            browser INTEGER DEFAULT 1,
            radar INTEGER DEFAULT 1,
            billing INTEGER DEFAULT 1,
            updated_at TEXT);
    """)
def notifications_backfill(conn):
    # Backfill: pending plan requests get their admin bell notification.
    # Same dedupe key as the live submit hook, so no duplicates on redeploy.
    # Called at list time only, so the live submit hook still publishes SSE.
    try:
        billing_init(conn)
        for r in conn.execute(
                "SELECT r.id, r.business_id, r.requested_cycle, "
                "b.name AS biz_name, p.name AS plan_name "
                "FROM plan_change_requests r "
                "LEFT JOIN businesses b ON b.id=r.business_id "
                "LEFT JOIN plans p ON p.id=r.requested_plan_id "
                "WHERE r.status IN ('pending','open')").fetchall():
            conn.execute(
                "INSERT OR IGNORE INTO notifications (audience,business_id,type,"
                "category,title,body,icon,link_page,link_params,entity_type,"
                "entity_id,dedupe_key,created_at) VALUES "
                "('admin',?,'plan_request_submitted','plan',?,?,?,'billing',?,"
                "'plan_change_request',?,?,?)",
                (r["business_id"], "New plan-change request",
                 f"{r['biz_name'] or 'A business'} requested the "
                 f"{r['plan_name'] or 'new'} plan ({r['requested_cycle']}).",
                 NOTIF_ICONS["plan_request_submitted"],
                 json.dumps({"request_id": r["id"],
                             "business_id": r["business_id"]}),
                 r["id"], f"planreq:{r['id']}:submitted", now_iso()))
    except Exception as exc:
        print("NOTIF BACKFILL ERROR", repr(exc), flush=True)

def _notif_prefs(conn, reader_key):
    row = conn.execute("SELECT * FROM notification_prefs WHERE reader_key=?",
                       (reader_key,)).fetchone()
    if not row:
        return {"sound": True, "browser": True, "radar": True, "billing": True}
    return {k: bool(row[k]) for k in ("sound", "browser", "radar", "billing")}

def _biz_name(conn, business_id):
    try:
        row = conn.execute("SELECT name FROM businesses WHERE id=?",
                           (business_id,)).fetchone()
        return row["name"] if row else "Business"
    except Exception:
        return "Business"

def notify(audience, business_id, ntype, title, body="", icon=None,
           link_page="", link_params=None, entity_type="", entity_id=None,
           dedupe_key=None, user_key=None, category=None):
    """Create one notification (deduped), prune retention, push live via
    audience-scoped SSE. Returns the row dict, or None if deduped/filtered
    by admin type preferences. Never raises into the caller."""
    try:
        category = category or {
            "radar_alert": "radar",
        }.get(ntype, "billing" if ntype.startswith(
            ("plan_", "payment_", "invoice_", "renewal_", "trial_",
             "past_due", "expired", "subscription_", "features_"))
            else "system")
        with _db_lock, db() as conn:
            notifications_init(conn)
            if audience == "admin":
                prefs = _notif_prefs(conn, "admin")
                if category == "radar" and not prefs["radar"]:
                    return None
                if category in NOTIF_BILLING_CATEGORIES and not prefs["billing"]:
                    return None
            cur = conn.execute(
                "INSERT OR IGNORE INTO notifications (audience,business_id,"
                "user_key,type,category,title,body,icon,link_page,link_params,"
                "entity_type,entity_id,dedupe_key,created_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (audience, business_id, user_key, ntype, category,
                 str(title)[:160], str(body)[:600],
                 icon or NOTIF_ICONS.get(ntype, "🔔"), link_page or "",
                 json.dumps(link_params or {}), entity_type or "",
                 entity_id, dedupe_key, now_iso()))
            if cur.rowcount == 0:
                return None  # dedupe: already notified for this event
            nid = cur.lastrowid
            # Retention: latest 200 per audience/business; prune read first.
            conn.execute(
                "DELETE FROM notifications WHERE audience=? AND "
                "COALESCE(business_id,0)=COALESCE(?,0) AND id NOT IN "
                "(SELECT id FROM notifications WHERE audience=? AND "
                "COALESCE(business_id,0)=COALESCE(?,0) "
                "ORDER BY is_read ASC, id DESC LIMIT 200)",
                (audience, business_id, audience, business_id))
            conn.execute(
                "DELETE FROM notification_reads WHERE notification_id NOT IN "
                "(SELECT id FROM notifications)")
            row = conn.execute("SELECT * FROM notifications WHERE id=?",
                               (nid,)).fetchone()
            conn.commit()
        data = _notif_view(row, is_read=False)
        publish("notification_created", business_id,
                {"audience": audience, "notification": data},
                audience=audience)
        return data
    except Exception as exc:
        print("NOTIFY ERROR", ntype, repr(exc), flush=True)
        return None

def _biz_name_from_id(business_id):
    try:
        with _db_lock, db() as conn:
            return _biz_name(conn, business_id)
    except Exception:
        return "Business"

def notify_admin(business_id, ntype, title, body="", **kw):
    return notify("admin", business_id, ntype, title, body, **kw)

def notify_business(business_id, ntype, title, body="", **kw):
    return notify("business", business_id, ntype, title, body, **kw)

def _notif_view(row, is_read=None):
    d = dict(row)
    try:
        d["link_params"] = json.loads(d.get("link_params") or "{}")
    except Exception:
        d["link_params"] = {}
    d["is_read"] = bool(d.get("is_read")) if is_read is None else bool(is_read)
    return d

def _notif_visibility(audience, business_id, reader_key, can_billing=True):
    """(where_sql, params) for rows this reader may see."""
    if audience == "admin":
        return "n.audience='admin'", []
    where = ("n.audience='business' AND n.business_id=? AND "
             "(n.user_key IS NULL OR n.user_key=?)")
    params = [business_id, reader_key]
    if not can_billing:
        where += " AND n.category NOT IN (%s)" % ",".join(
            "?" * len(NOTIF_BILLING_CATEGORIES))
        params += list(NOTIF_BILLING_CATEGORIES)
    return where, params

def notifications_list(audience, business_id, reader_key, can_billing=True,
                       limit=50):
    limit = max(1, min(200, int(limit or 50)))
    # Opportunistic renewal-threshold check so bells fire without a cron.
    try:
        billing_daily_check()
    except Exception:
        pass
    where, params = _notif_visibility(audience, business_id, reader_key,
                                      can_billing)
    with _db_lock, db() as conn:
        notifications_init(conn)
        if audience == "admin":
            notifications_backfill(conn)
            conn.commit()
        rows = conn.execute(
            "SELECT n.*, r.state AS read_state FROM notifications n "
            "LEFT JOIN notification_reads r ON r.notification_id=n.id "
            "AND r.reader_key=? WHERE " + where +
            " AND COALESCE(r.state,'')<>'cleared' "
            "ORDER BY n.id DESC LIMIT ?",
            [reader_key] + params + [limit]).fetchall()
        unread = conn.execute(
            "SELECT COUNT(*) c FROM notifications n "
            "LEFT JOIN notification_reads r ON r.notification_id=n.id "
            "AND r.reader_key=? WHERE " + where +
            " AND r.notification_id IS NULL",
            [reader_key] + params).fetchone()["c"]
        prefs = _notif_prefs(conn, reader_key)
    return {"notifications": [_notif_view(r, is_read=bool(r["read_state"]))
                              for r in rows],
            "unread_count": unread, "prefs": prefs, "version": APP_VERSION}

def notifications_post(audience, business_id, reader_key, can_billing,
                       path, data):
    """Shared admin/portal notification mutations. Returns (code, obj)."""
    where, params = _notif_visibility(audience, business_id, reader_key,
                                      can_billing)
    with _db_lock, db() as conn:
        notifications_init(conn)
        if path.endswith("/notifications/prefs"):
            cur = _notif_prefs(conn, reader_key)
            for k in ("sound", "browser", "radar", "billing"):
                if k in data:
                    cur[k] = bool(data[k])
            conn.execute(
                "INSERT INTO notification_prefs (reader_key,sound,browser,"
                "radar,billing,updated_at) VALUES (?,?,?,?,?,?) "
                "ON CONFLICT(reader_key) DO UPDATE SET sound=excluded.sound,"
                "browser=excluded.browser,radar=excluded.radar,"
                "billing=excluded.billing,updated_at=excluded.updated_at",
                (reader_key, int(cur["sound"]), int(cur["browser"]),
                 int(cur["radar"]), int(cur["billing"]), now_iso()))
            conn.commit()
            return 200, {"ok": True, "prefs": cur}
        if path.endswith("/notifications/read-all"):
            conn.execute(
                "INSERT OR REPLACE INTO notification_reads "
                "(notification_id,reader_key,state,read_at) "
                "SELECT n.id,?,'read',? FROM notifications n WHERE " + where,
                [reader_key, now_iso()] + params)
            if audience == "admin":
                conn.execute("UPDATE notifications SET is_read=1,read_at=? "
                             "WHERE audience='admin' AND is_read=0",
                             (now_iso(),))
            conn.commit()
            return 200, {"ok": True, "unread_count": 0}
        if path.endswith("/notifications/clear-read"):
            conn.execute(
                "UPDATE notification_reads SET state='cleared' "
                "WHERE reader_key=? AND state='read'", (reader_key,))
            conn.commit()
            return 200, {"ok": True}
        if path.endswith("/notifications/read"):
            nid = data.get("id")
            row = conn.execute(
                "SELECT n.* FROM notifications n WHERE n.id=? AND " + where,
                [nid] + params).fetchone()
            if not row:
                return 404, {"error": "notification not found"}
            conn.execute(
                "INSERT OR REPLACE INTO notification_reads "
                "(notification_id,reader_key,state,read_at) VALUES (?,?,"
                "'read',?)", (nid, reader_key, now_iso()))
            if audience == "admin" or row["user_key"] == reader_key:
                conn.execute("UPDATE notifications SET is_read=1,read_at=? "
                             "WHERE id=?", (now_iso(), nid))
            conn.commit()
            return 200, {"ok": True, "id": nid}
    return 404, {"error": "not found"}

def _notify_renewal_thresholds(conn, bid, biz_name, sub_row, status, days,
                               today):
    """Once-per-cycle renewal/trial/past-due/expired bells, both sides."""
    sub = dict(sub_row)
    renewal = sub.get("renewal_date") or ""
    plan_row = conn.execute("SELECT name FROM plans WHERE id=?",
                            (sub.get("plan_id"),)).fetchone() \
        if sub.get("plan_id") else None
    plan_name = plan_row["name"] if plan_row else "ServeWisely"
    amount = _bfmt(sub.get("amount_fils"))
    events = []  # (threshold, type, admin_title, portal_title, body)
    if status == "trial" and days is not None and days <= 3:
        events.append(("trial3", "trial_ending",
                       f"Trial ending: {biz_name}",
                       "Your trial is ending soon",
                       f"The {plan_name} trial ends in {max(days,0)} day(s). "
                       f"Renew to keep AI guest replies running."))
    if status in ("active", "due_soon") and days is not None and days <= 7:
        events.append(("7d", "renewal_due_7d",
                       f"Renewal in {max(days,0)} day(s): {biz_name}",
                       "Renewal coming up",
                       f"Your {plan_name} plan ({amount}) renews on "
                       f"{renewal} — {max(days,0)} day(s) left."))
    if status in ("active", "due_soon") and days is not None and days <= 1:
        events.append(("1d", "renewal_due_1d",
                       f"Renewal tomorrow/today: {biz_name}",
                       "Renewal due now",
                       f"Your {plan_name} plan ({amount}) renews on "
                       f"{renewal}. Please renew to avoid interruption."))
    if status == "past_due":
        events.append(("pastdue", "past_due",
                       f"Past due: {biz_name}",
                       "Payment past due",
                       f"Your {plan_name} renewal ({amount}, due {renewal}) "
                       f"is past due. You are in the grace period — please "
                       f"renew now to keep features on."))
    if status == "expired":
        events.append(("expired", "expired",
                       f"Subscription expired: {biz_name}",
                       "Subscription expired",
                       f"Your {plan_name} subscription expired on {renewal}. "
                       f"Premium features are locked until you renew."))
    created = 0
    for threshold, ntype, atitle, ptitle, body in events:
        base = f"renewal:{sub['id']}:{renewal}:{threshold}"
        if notify_admin(bid, ntype, atitle, body, link_page="billing",
                        link_params={"business_id": bid},
                        entity_type="subscription", entity_id=sub["id"],
                        dedupe_key=base + ":admin"):
            created += 1
        if notify_business(bid, ntype, ptitle, body, link_page="billing",
                           entity_type="subscription", entity_id=sub["id"],
                           dedupe_key=base + ":portal"):
            created += 1
    return created


V33_OVERLAY = r"""<style>
/* ===== v33 billing ===== */
.sw-bill-badge{display:inline-block;padding:2px 9px;border-radius:999px;font-size:11.5px;font-weight:700;background:#123528;color:#4ade80}
.sw-bill-badge.trial,.sw-bill-badge.due_soon{background:#3a2d10;color:#fbbf24}
.sw-bill-badge.past_due,.sw-bill-badge.expired,.sw-bill-badge.suspended,.sw-bill-badge.cancelled{background:#3d1620;color:#f87171}
.sw-bill-badge.no_plan{background:#26314a;color:#94a3b8}
.sw-bill-banner{border-radius:14px;padding:13px 16px;margin:0 0 14px;font-size:14px;line-height:1.5;border:1px solid #6b5316;background:#2b2110;color:#fde68a}
.sw-bill-banner.bad{border-color:#7f1d2d;background:#2b1118;color:#fecdd3}
.sw-bill-banner a{color:inherit;font-weight:800}
.sw-bill-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:14px;margin:14px 0}
.sw-bill-progress{height:10px;border-radius:999px;background:#1e293b;overflow:hidden;margin:8px 0}
.sw-bill-progress i{display:block;height:100%;background:linear-gradient(90deg,#14d3a2,#38bdf8);border-radius:999px}
.sw-bill-modal{position:fixed;inset:0;background:rgba(2,6,16,.72);z-index:90;display:flex;align-items:flex-end;justify-content:center;padding:0}
.sw-bill-sheet{background:#0f1a2e;color:#e8eef7;width:min(680px,100%);max-height:92dvh;overflow:auto;border-radius:20px 20px 0 0;padding:20px;border:1px solid #24344f}
@media(min-width:700px){.sw-bill-modal{align-items:center;padding:20px}.sw-bill-sheet{border-radius:20px}}
.sw-bill-sheet label{display:block;font-size:12.5px;color:#94a3b8;margin:12px 0 5px}
.sw-bill-sheet input,.sw-bill-sheet select,.sw-bill-sheet textarea{width:100%;box-sizing:border-box;background:#0b1424;color:#e8eef7;border:1px solid #2a3a56;border-radius:10px;padding:11px;font-size:16px}
.sw-bill-2{display:grid;grid-template-columns:1fr 1fr;gap:12px}
@media(max-width:560px){.sw-bill-2{grid-template-columns:1fr}}
.sw-bill-table{overflow:auto}.sw-bill-table table{width:100%;border-collapse:collapse;font-size:13.5px}
.sw-bill-table th,.sw-bill-table td{padding:9px 8px;border-bottom:1px solid rgba(148,163,184,.16);text-align:left;vertical-align:top}
.sw-invoice{background:#fff;color:#111827;border-radius:14px;padding:26px;line-height:1.55}
.sw-invoice h2{margin:0}.sw-invoice table{width:100%;border-collapse:collapse;margin:16px 0}
.sw-invoice td,.sw-invoice th{border-bottom:1px solid #e5e7eb;padding:9px;text-align:left}
@media print{body>*{display:none!important}.sw-bill-modal{display:block!important;position:static;background:#fff}.sw-bill-sheet{box-shadow:none;border:0;max-height:none}.sw-no-print{display:none!important}}
</style>
<script>
/* ===== ServeWisely v33: subscription / billing / renewal ===== */
(function(){
'use strict';
var IS_ADMIN=!!document.querySelector('nav button[data-view]');
var BDATA=null, BFILTER={status:'all',q:'',sort:'renewal'};
function E(s){return esc(s==null?'':s);}
function badge(s){if(!s)return '<span class="sw-bill-badge no_plan">No plan</span>';
  return '<span class="sw-bill-badge '+E(s.status)+'">'+E(s.status_label)+'</span>';}
function daysTxt(s){if(!s||s.days_remaining==null)return '—';
  var d=s.days_remaining;return d>=0?d+' day'+(d===1?'':'s')+' left':Math.abs(d)+' day'+(d===-1?'':'s')+' overdue';}
function modal(html){closeModal();var m=document.createElement('div');m.className='sw-bill-modal';m.id='swBillModal';
  m.innerHTML='<div class="sw-bill-sheet">'+html+'</div>';
  m.addEventListener('click',function(e){if(e.target===m)closeModal();});
  document.body.appendChild(m);return m;}
function closeModal(){var m=$('swBillModal');if(m)m.remove();}
function val(id){var e=$(id);return e?e.value.trim():'';}
function num(id){var v=parseFloat(val(id));return isNaN(v)?0:v;}
async function post(path,data){return api(path,{method:'POST',body:JSON.stringify(data||{})});}
function invoiceHtml(inv){
  return '<div class="sw-invoice"><div style="display:flex;justify-content:space-between;gap:16px;flex-wrap:wrap">'+
  '<div><h2>ServeWisely</h2><div>AI automation for restaurants & hotels<br>'+E(inv.seller.email)+'<br>WhatsApp +'+E(inv.seller.whatsapp)+'</div></div>'+
  '<div style="text-align:right"><h2>Invoice</h2><b>'+E(inv.invoice_number)+'</b><br>Paid: '+E(inv.paid_date)+'</div></div>'+
  '<p><b>Billed to:</b> '+E(inv.business_name||'')+(inv.business_location?'<br>'+E(inv.business_location):'')+'</p>'+
  '<table><tr><th>Description</th><th>Period</th><th style="text-align:right">Amount</th></tr>'+
  '<tr><td>'+E(inv.plan_name||'ServeWisely subscription')+'</td><td>'+E(inv.period_start||'—')+' → '+E(inv.period_end||'—')+
  '</td><td style="text-align:right"><b>'+E(inv.amount_fmt)+'</b></td></tr></table>'+
  '<p>Payment method: '+E(String(inv.method||'').replace(/_/g,' '))+
  (inv.reference?'<br>Reference: '+E(inv.reference):'')+
  '<br>Status: <b>Paid</b>'+(inv.notes?'<br>Notes: '+E(inv.notes):'')+'</p>'+
  '<p style="color:#6b7280">Thank you for choosing ServeWisely.</p></div>'+
  '<div class="row sw-no-print" style="margin-top:14px;gap:10px"><button class="btn" onclick="window.print()">🖨 Print / Save PDF</button>'+
  '<button class="btn ghost" onclick="__swBill.closeModal()">Close</button></div>';
}
async function showInvoice(id){
  try{var inv=await api((IS_ADMIN?'/admin':'/portal')+'/api/billing/invoice?id='+id);
    modal(invoiceHtml(inv));}catch(e){toast(e.message,true);}
}

/* ---------------- ADMIN ---------------- */
function ensureAdminNav(){
  if(!IS_ADMIN)return;
  var nav=$('nav');if(!nav||nav.querySelector('[data-view="billing"]'))return;
  var b=document.createElement('button');b.dataset.view='billing';
  b.textContent='💳 Billing';b.onclick=function(){show('billing');};
  var settings=nav.querySelector('[data-view="settings"]');
  nav.insertBefore(b,settings||null);
  var main=document.querySelector('main');if(!main)return;
  var sec=document.createElement('section');sec.id='view-billing';sec.className='hidden';
  sec.innerHTML='<div id="billingPage"><div class="card empty">Loading billing…</div></div>';
  main.appendChild(sec);
  try{TITLES.billing=['Billing & Renewals','Plans, subscriptions, payments and renewal dates'];}catch(_){}
}
async function loadAdminBilling(){
  var host=$('billingPage');if(!host)return;
  try{BDATA=await api('/admin/api/billing');renderAdminBilling();decorateBusinesses();}
  catch(e){host.innerHTML='<div class="card empty">Could not load billing: '+E(e.message)+'</div>';}
}
function bizRows(){
  var list=(BDATA.businesses||[]).slice();
  if(BFILTER.status!=='all')list=list.filter(function(b){return b.subscription&&b.subscription.status===BFILTER.status;});
  if(BFILTER.q)list=list.filter(function(b){return (b.name+' '+(b.subscription?b.subscription.plan_name:'')).toLowerCase().indexOf(BFILTER.q)>=0;});
  if(BFILTER.sort==='name')list.sort(function(a,b){return a.name.localeCompare(b.name);});
  else if(BFILTER.sort==='amount')list.sort(function(a,b){return (b.subscription.amount_fils||0)-(a.subscription.amount_fils||0);});
  else list.sort(function(a,b){var x=a.subscription.days_remaining,y=b.subscription.days_remaining;
    return (x==null?99999:x)-(y==null?99999:y);});
  return list;
}
function renderAdminBilling(){
  var host=$('billingPage');if(!host||!BDATA)return;
  var s=BDATA.summary;
  var exp=(BDATA.expiring_30||[]).map(function(b){
    return '<div class="row" style="justify-content:space-between;padding:8px 0;border-bottom:1px solid rgba(148,163,184,.15)">'+
    '<span><b>'+E(b.name)+'</b> · '+E(b.subscription.plan_name)+' · renews '+E(b.subscription.renewal_date||'—')+'</span>'+
    badge(b.subscription)+' <span>'+daysTxt(b.subscription)+'</span></div>';}).join('')
    ||'<div class="empty">Nothing expiring in the next 30 days.</div>';
  var reqs=(BDATA.requests||[]).map(function(r){
    return '<div class="row" style="justify-content:space-between;padding:8px 0;border-bottom:1px solid rgba(148,163,184,.15)">'+
    '<span>🔁 <b>'+E(r.business_name)+'</b> wants <b>'+E(r.requested_plan_name||'a plan change')+'</b> ('+E(r.requested_cycle)+')'+
    (r.message?' — '+E(r.message):'')+'</span>'+
    '<button class="btn ghost sm" onclick="__swBill.resolveReq('+r.business_id+','+r.id+')">Mark done</button></div>';}).join('')
    ||'<div class="empty">No open plan-change requests.</div>';
  var plans=(BDATA.plans||[]).map(function(p){
    return '<div class="card"><div class="row" style="justify-content:space-between"><h3 style="margin:0">'+E(p.name)+
    (p.is_active?'':' <span class="badge off">inactive</span>')+'</h3>'+
    '<button class="btn ghost sm" onclick="__swBill.editPlan('+p.id+')">Edit</button></div>'+
    '<p style="color:var(--muted)">'+E(p.description)+'</p>'+
    '<p><b>'+E(p.monthly_fmt)+'</b>/month · <b>'+E(p.quarterly_fmt)+'</b>/quarter · <b>'+E(p.yearly_fmt)+'</b>/year<br>'+
    'Setup '+E(p.setup_fee_fmt)+' · Trial '+p.trial_days+' days</p>'+
    '<p style="color:var(--muted)">👥 Team seats: <b>'+E(p.team_seats_label||p.team_seats)+'</b> · '+
    (p.entitlements?p.entitlements.length:0)+' plan features</p>'+
    '<ul>'+(p.entitlement_labels||p.features||[]).map(function(f){return '<li>'+E(f)+'</li>';}).join('')+'</ul></div>';}).join('');
  var rows=bizRows().map(function(b){var u=b.subscription;
    return '<tr><td><b>'+E(b.name)+'</b><div style="color:var(--muted)">'+E(b.location||'')+'</div></td>'+
    '<td>'+E(u.plan_name)+'<div style="color:var(--muted)">'+E(u.cycle_label)+'</div>'+
    '<div style="color:var(--muted);font-size:12px">'+(u.features_on?u.features_on.length:0)+' features on'+
    (u.read_only?' · 🔒 read-only':'')+
    (u.entitlements?' · seats '+u.entitlements.limits.team_seats_used+'/'+E(u.entitlements.limits.team_seats_label):'')+
    '</div></td>'+
    '<td><b>'+E(u.amount_fmt)+'</b><div style="color:var(--muted)">'+E(u.monthly_equiv_fmt)+'/mo equiv.</div></td>'+
    '<td>'+E(u.start_date||'—')+'</td><td><b>'+E(u.renewal_date||'—')+'</b><div>'+daysTxt(u)+'</div></td>'+
    '<td>'+badge(u)+(u.cancel_at_period_end?'<div style="color:#fbbf24">cancels at period end</div>':'')+'</td>'+
    '<td><div class="row" style="flex-wrap:wrap;gap:6px">'+
    '<button class="btn sm" onclick="__swBill.editSub('+b.id+')">'+(u.status==='no_plan'?'Assign plan':'Edit sub')+'</button>'+
    '<button class="btn ghost sm" onclick="__swBill.recordPay('+b.id+')">💰 Record payment</button>'+
    '<button class="btn ghost sm" onclick="__swBill.reminder('+b.id+')">🔔 Reminder</button>'+
    '<button class="btn ghost sm" onclick="__swBill.act('+b.id+',\'extend\')">+ Days</button>'+
    (u.status==='suspended'
      ?'<button class="btn ghost sm" onclick="__swBill.act('+b.id+',\'reactivate\')">Reactivate</button>'
      :'<button class="btn ghost sm" onclick="__swBill.act('+b.id+',\'suspend\')">Suspend</button>')+
    '<button class="btn danger sm" onclick="__swBill.act('+b.id+',\'cancel\')">Cancel</button>'+
    '</div></td></tr>';}).join('')
    ||'<tr><td colspan="7"><div class="empty">No businesses match this billing filter.</div></td></tr>';
  var pays=(BDATA.payments||[]).map(function(p){
    return '<tr><td><b>'+E(p.invoice_number)+'</b></td><td>'+E(p.business_name||'')+'</td><td>'+E(p.paid_date)+'</td>'+
    '<td><b>'+E(p.amount_fmt)+'</b></td><td>'+E(String(p.method||'').replace(/_/g,' '))+
    (p.reference?'<div style="color:var(--muted)">'+E(p.reference)+'</div>':'')+'</td>'+
    '<td>'+E(p.period_start||'—')+' → '+E(p.period_end||'—')+'</td>'+
    '<td><button class="btn ghost sm" onclick="__swBill.invoice('+p.id+')">Invoice</button></td></tr>';}).join('')
    ||'<tr><td colspan="7"><div class="empty">No payments recorded yet. Record the first payment from a business row above.</div></td></tr>';
  host.innerHTML=
    (s.no_plan?'<div class="sw-bill-banner">⚠ '+s.no_plan+' business(es) have <b>no plan assigned</b> yet. Assign a plan below to unlock their features — until then they have read-only limited access (login, basic Overview, read-only Inbox, Billing).</div>':'')+
    (s.expiring_7?'<div class="sw-bill-banner">⏰ <b>'+s.expiring_7+' subscription(s) renew within 7 days.</b> Send reminders from the business rows below.</div>':'')+
    '<div class="kpis">'+
    '<div class="kpi"><div class="label">MRR (monthly recurring)</div><div class="value" style="font-size:24px">'+E(s.mrr_fmt)+'</div><div class="delta">quarterly/yearly normalized</div></div>'+
    '<div class="kpi"><div class="label">Collected this month</div><div class="value" style="font-size:24px">'+E(s.collected_month_fmt)+'</div><div class="delta">recorded payments</div></div>'+
    '<div class="kpi"><div class="label">Outstanding</div><div class="value" style="font-size:24px;color:'+(s.outstanding_fils?'#f87171':'inherit')+'">'+E(s.outstanding_fmt)+'</div><div class="delta">past due + expired renewals</div></div>'+
    '<div class="kpi"><div class="label">Active / Trial</div><div class="value">'+s.active+' / '+s.trial+'</div><div class="delta">'+s.past_due+' past due · '+s.expired+' expired</div></div>'+
    '<div class="kpi"><div class="label">Expiring 7 / 30 days</div><div class="value">'+s.expiring_7+' / '+s.expiring_30+'</div><div class="delta">renewal reminders due</div></div>'+
    '</div>'+
    '<div class="cols"><div class="card"><h3>⏰ Renewals in next 30 days</h3>'+exp+'</div>'+
    '<div class="card"><h3>🔁 Plan-change requests</h3>'+reqs+
    '<h3 style="margin-top:18px">Revenue by plan (MRR)</h3>'+
    ((BDATA.revenue_by_plan||[]).map(function(r){return '<div class="row" style="justify-content:space-between;padding:7px 0"><span>'+E(r.plan)+' · '+r.businesses+' business(es)</span><b>'+E(r.mrr_fmt)+'/mo</b></div>';}).join('')||'<div class="empty">No active subscriptions yet.</div>')+
    '</div></div>'+
    '<div class="row" style="justify-content:space-between;margin:18px 0 6px"><h3 style="margin:0">Plans</h3>'+
    '<button class="btn" onclick="__swBill.editPlan(0)">＋ Add plan</button></div>'+
    '<p style="color:var(--muted);margin-top:0">Seeded plans are editable examples — set your real prices and features.</p>'+
    '<div class="sw-bill-grid">'+plans+'</div>'+
    '<div class="row" style="justify-content:space-between;margin:18px 0 10px;flex-wrap:wrap;gap:10px"><h3 style="margin:0">Business subscriptions</h3>'+
    '<span class="row" style="gap:8px;flex-wrap:wrap"><input id="billQ" placeholder="Search business…" value="'+E(BFILTER.q)+'" oninput="__swBill.filter(\'q\',this.value)" style="width:170px">'+
    '<select onchange="__swBill.filter(\'status\',this.value)" style="width:auto">'+
    ['all','trial','active','due_soon','past_due','expired','suspended','cancelled','no_plan'].map(function(x){
      return '<option value="'+x+'"'+(BFILTER.status===x?' selected':'')+'>'+(x==='all'?'All statuses':x.replace(/_/g,' '))+'</option>';}).join('')+'</select>'+
    '<select onchange="__swBill.filter(\'sort\',this.value)" style="width:auto">'+
    [['renewal','Sort: renewal date'],['name','Sort: name'],['amount','Sort: amount']].map(function(x){
      return '<option value="'+x[0]+'"'+(BFILTER.sort===x[0]?' selected':'')+'>'+x[1]+'</option>';}).join('')+'</select>'+
    '<a class="btn ghost sm" href="/admin/api/billing/export" target="_blank" rel="noopener">⬇ Export CSV</a></span></div>'+
    '<div class="card sw-bill-table"><table><tr><th>Business</th><th>Plan</th><th>Amount</th><th>Start</th><th>Renewal</th><th>Status</th><th>Actions</th></tr>'+rows+'</table></div>'+
    '<h3 style="margin:20px 0 10px">Recent payments & invoices</h3>'+
    '<div class="card sw-bill-table"><table><tr><th>Invoice</th><th>Business</th><th>Paid</th><th>Amount</th><th>Method</th><th>Period</th><th></th></tr>'+pays+'</table></div>'+
    '<p style="color:var(--muted)">Payments are recorded manually after you receive them (bank transfer, cash, card, or your own payment link). ServeWisely does not process cards itself. Expired beyond grace / suspended / cancelled = plan features lock immediately (AI and Radar pause, sending read-only); login, basic Overview, read-only Inbox and Billing remain, and renewing unlocks everything.</p>';
}
function decorateBusinesses(){
  if(!IS_ADMIN||!BDATA)return;
  var map={};(BDATA.businesses||[]).forEach(function(b){map[b.id]=b.subscription;});
  document.querySelectorAll('#bizList table tr').forEach(function(tr){
    var btn=tr.querySelector('button[onclick*="openBizModal"]');if(!btn)return;
    var m=/openBizModal\((\d+)\)/.exec(btn.getAttribute('onclick')||'');if(!m)return;
    var u=map[m[1]];if(!u)return;
    var cell=tr.cells[0];if(!cell)return;
    var sig=u.plan_name+'|'+u.status+'|'+(u.renewal_date||'');
    var old=cell.querySelector('.sw-bill-cell');
    if(old&&old.dataset.sig===sig)return;
    if(old)old.remove();
    var d=document.createElement('div');d.className='sw-bill-cell';d.dataset.sig=sig;
    d.style.marginTop='5px';
    d.innerHTML=badge(u)+' <span style="color:var(--muted);font-size:12px">'+E(u.plan_name)+
      (u.renewal_date?' · renews '+E(u.renewal_date)+' ('+daysTxt(u)+')':'')+'</span>';
    cell.appendChild(d);
  });
}
function findBiz(id){return (BDATA.businesses||[]).find(function(b){return b.id===id;});}
function editPlan(id){
  var p=id?(BDATA.plans||[]).find(function(x){return x.id===id;}):null;
  p=p||{name:'',description:'',features:[],monthly:0,quarterly:0,yearly:0,setup_fee:0,trial_days:7,is_active:true,sort_order:0};
  modal('<h3>'+(id?'Edit plan':'Add plan')+'</h3>'+
  '<label>Plan name</label><input id="bp_name" value="'+E(p.name)+'" placeholder="Starter / Growth / Pro">'+
  '<label>Description</label><input id="bp_desc" value="'+E(p.description)+'">'+
  '<label>Features (one per line, shown to customers)</label><textarea id="bp_feats" rows="3">'+E((p.features||[]).join('\n'))+'</textarea>'+
  '<label>Plan feature access — tick exactly what this plan unlocks</label>'+
  '<div id="bp_ent" style="display:grid;grid-template-columns:1fr 1fr;gap:6px 14px;margin:6px 0 4px">'+
  (BDATA.feature_catalog||[]).map(function(f){
    var on=(p.entitlements||[]).indexOf(f.key)>=0;
    return '<label style="display:flex;gap:8px;align-items:flex-start;margin:0;font-size:13.5px;color:inherit">'+
      '<input type="checkbox" data-ent="'+E(f.key)+'"'+(on?' checked':'')+
      ' style="width:auto;margin-top:3px"><span><b>'+E(f.label)+'</b><br>'+
      '<span style="color:var(--muted);font-size:12px">'+E(f.description)+'</span></span></label>';
  }).join('')+'</div>'+
  '<label>Team seats included (999 = unlimited)</label>'+
  '<input id="bp_seats" type="number" min="0" max="999" value="'+(p.team_seats==null?2:p.team_seats)+'">'+
  '<div class="sw-bill-2"><div><label>Monthly (AED)</label><input id="bp_mo" type="number" min="0" step="0.01" value="'+p.monthly+'"></div>'+
  '<div><label>Quarterly (AED)</label><input id="bp_q" type="number" min="0" step="0.01" value="'+p.quarterly+'"></div>'+
  '<div><label>Yearly (AED)</label><input id="bp_y" type="number" min="0" step="0.01" value="'+p.yearly+'"></div>'+
  '<div><label>Setup fee (AED)</label><input id="bp_setup" type="number" min="0" step="0.01" value="'+p.setup_fee+'"></div>'+
  '<div><label>Trial days</label><input id="bp_trial" type="number" min="0" value="'+p.trial_days+'"></div>'+
  '<div><label>Active</label><select id="bp_active"><option value="1"'+(p.is_active?' selected':'')+'>Active</option><option value="0"'+(!p.is_active?' selected':'')+'>Inactive</option></select></div></div>'+
  '<div class="row" style="margin-top:18px;gap:10px"><button class="btn" onclick="__swBill.savePlan('+id+')">Save plan</button>'+
  '<button class="btn ghost" onclick="__swBill.closeModal()">Cancel</button></div>');
}
async function savePlan(id){
  var _ent=[];document.querySelectorAll('#bp_ent input[data-ent]').forEach(function(c){
      if(c.checked)_ent.push(c.dataset.ent);});
    try{await post('/admin/api/billing/plan/save',{id:id||null,name:val('bp_name'),
    description:val('bp_desc'),features:val('bp_feats'),entitlements:_ent,
    team_seats:parseInt(val('bp_seats')||'0',10),monthly:num('bp_mo'),
    quarterly:num('bp_q'),yearly:num('bp_y'),setup_fee:num('bp_setup'),
    trial_days:parseInt(val('bp_trial')||'0',10),is_active:val('bp_active')==='1'});
    closeModal();toast('Plan saved');loadAdminBilling();}
  catch(e){toast(e.message,true);}
}
function editSub(id){
  var b=findBiz(id),u=b.subscription;
  var opts=(BDATA.plans||[]).filter(function(p){return p.is_active||p.id===u.plan_id;}).map(function(p){
    return '<option value="'+p.id+'"'+(p.id===u.plan_id?' selected':'')+'>'+E(p.name)+' — '+E(p.monthly_fmt)+'/mo</option>';}).join('');
  modal('<h3>Subscription — '+E(b.name)+'</h3>'+
  '<label>Plan</label><select id="bs_plan">'+opts+'</select>'+
  '<div class="sw-bill-2"><div><label>Billing cycle</label><select id="bs_cycle">'+
  ['monthly','quarterly','yearly','custom'].map(function(c){return '<option'+(u.cycle===c?' selected':'')+'>'+c+'</option>';}).join('')+'</select></div>'+
  '<div><label>Custom days (if custom)</label><input id="bs_custom" type="number" min="1" value="'+(u.custom_days||30)+'"></div>'+
  '<div><label>Amount per cycle (AED, blank = plan price)</label><input id="bs_amount" type="number" min="0" step="0.01" value="'+(u.amount||'')+'"></div>'+
  '<div><label>Setup fee (AED)</label><input id="bs_setup" type="number" min="0" step="0.01" value="'+(u.setup_fee||0)+'"></div>'+
  '<div><label>Start date</label><input id="bs_start" type="date" value="'+E(u.start_date||BDATA.today)+'"></div>'+
  '<div><label>Renewal date (blank = auto)</label><input id="bs_renewal" type="date" value="'+E(u.renewal_date||'')+'"></div>'+
  '<div><label>Grace days after renewal</label><input id="bs_grace" type="number" min="0" value="'+(u.grace_days==null?7:u.grace_days)+'"></div>'+
  '<div><label>Start with trial?</label><select id="bs_trial"><option value="0">No — paid period starts now</option><option value="1">Yes — use plan trial days</option></select></div></div>'+
  '<label>Payment link (optional — Stripe/payment page the portal Pay button opens)</label>'+
  '<input id="bs_link" value="'+E(u.payment_link||'')+'" placeholder="https://…">'+
  '<label>Notes</label><textarea id="bs_notes" rows="2">'+E(u.notes||'')+'</textarea>'+
  '<div class="row" style="margin-top:18px;gap:10px"><button class="btn" onclick="__swBill.saveSub('+id+')">Save subscription</button>'+
  '<button class="btn ghost" onclick="__swBill.closeModal()">Cancel</button></div>');
}
async function saveSub(id){
  try{await post('/admin/api/billing/subscription/save',{business_id:id,
    plan_id:parseInt(val('bs_plan'),10),cycle:val('bs_cycle'),
    custom_days:parseInt(val('bs_custom')||'30',10),
    amount:val('bs_amount')===''?null:num('bs_amount'),setup_fee:num('bs_setup'),
    start_date:val('bs_start'),renewal_date:val('bs_renewal')||null,
    grace_days:parseInt(val('bs_grace')||'7',10),start_trial:val('bs_trial')==='1',
    payment_link:val('bs_link'),notes:val('bs_notes')});
    closeModal();toast('Subscription saved');loadAdminBilling();}
  catch(e){toast(e.message,true);}
}
function recordPay(id){
  var b=findBiz(id),u=b.subscription;
  modal('<h3>Record payment — '+E(b.name)+'</h3>'+
  '<p style="color:var(--muted)">'+E(u.plan_name)+' · '+E(u.cycle_label)+' · renews '+E(u.renewal_date||'—')+
  '. Recording extends the renewal by one cycle from the later of today / current renewal date and creates an invoice.</p>'+
  '<div class="sw-bill-2"><div><label>Amount received (AED)</label><input id="pay_amt" type="number" min="0" step="0.01" value="'+(u.amount||0)+'"></div>'+
  '<div><label>Paid date</label><input id="pay_date" type="date" value="'+BDATA.today+'"></div>'+
  '<div><label>Method</label><select id="pay_method"><option value="bank_transfer">Bank transfer</option><option value="cash">Cash</option><option value="card">Card</option><option value="payment_link">Payment link</option><option value="other">Other</option></select></div>'+
  '<div><label>Reference</label><input id="pay_ref" placeholder="Bank ref / receipt no."></div></div>'+
  '<label>Notes</label><textarea id="pay_notes" rows="2"></textarea>'+
  '<div class="row" style="margin-top:18px;gap:10px"><button class="btn" onclick="__swBill.savePay('+id+')">Record payment & extend</button>'+
  '<button class="btn ghost" onclick="__swBill.closeModal()">Cancel</button></div>');
}
async function savePay(id){
  try{var r=await post('/admin/api/billing/payment/record',{business_id:id,
    amount:num('pay_amt'),paid_date:val('pay_date'),method:val('pay_method'),
    reference:val('pay_ref'),notes:val('pay_notes')});
    closeModal();toast('Payment recorded · '+r.payment.invoice_number);
    await loadAdminBilling();showInvoice(r.payment.id);}
  catch(e){toast(e.message,true);}
}
async function act(id,action){
  var data={business_id:id,action:action};
  if(action==='extend'){var d=prompt('Extend renewal by how many days?','30');if(!d)return;data.days=parseInt(d,10);}
  if(action==='suspend'&&!confirm('Suspend? Plan features will lock immediately (AI/Radar pause, sending read-only). Login, read-only Inbox and Billing stay accessible.'))return;
  if(action==='cancel'){data.immediate=confirm('Cancel immediately?\n\nOK = cancel now (AI off).\nCancel = cancel at period end.');}
  try{var r=await post('/admin/api/billing/action',data);toast(r.detail||'Done');loadAdminBilling();}
  catch(e){toast(e.message,true);}
}
async function reminder(id){
  try{var r=await post('/admin/api/billing/action',{business_id:id,action:'reminder'});
    modal('<h3>Renewal reminder</h3><textarea id="rem_msg" rows="7" readonly>'+E(r.message)+'</textarea>'+
    '<div class="row" style="margin-top:14px;gap:10px;flex-wrap:wrap">'+
    (r.wa_link?'<a class="btn" target="_blank" rel="noopener" href="'+E(r.wa_link)+'">Open WhatsApp to owner</a>':'')+
    '<button class="btn ghost" onclick="navigator.clipboard&&navigator.clipboard.writeText(document.getElementById(\'rem_msg\').value);toast(\'Copied\')">Copy message</button>'+
    '<button class="btn ghost" onclick="__swBill.sendReminder('+id+')">Send via WhatsApp API</button>'+
    '<button class="btn ghost" onclick="__swBill.closeModal()">Close</button></div>'+
    '<p style="color:var(--muted)">API sending needs the owner inside WhatsApp\'s 24-hour window, otherwise use the WhatsApp link or an approved template. The reminder is logged either way.</p>');
  }catch(e){toast(e.message,true);}
}
async function sendReminder(id){
  try{var r=await post('/admin/api/billing/action',{business_id:id,action:'reminder',send_whatsapp:true});
    toast(r.sent_via_whatsapp?'Reminder sent on WhatsApp':(r.wa_error||'Could not send via API'),!r.sent_via_whatsapp);}
  catch(e){toast(e.message,true);}
}
async function resolveReq(bid,rid){
  try{await post('/admin/api/billing/request/resolve',{business_id:bid,request_id:rid,status:'done'});
    toast('Request marked done');loadAdminBilling();}catch(e){toast(e.message,true);}
}

/* ---------------- PORTAL ---------------- */
function ensurePortalNav(){
  if(IS_ADMIN)return;
  var nav=$('nav');if(!nav)return;
  if(!nav.querySelector('[data-page="billing"]')){
    var b=document.createElement('button');b.dataset.page='billing';
    b.textContent='💳 Billing';b.onclick=function(){show('billing');};
    var pw=nav.querySelector('[data-page="password"]');
    nav.insertBefore(b,pw||null);
  }
  try{TITLES.billing=['Billing & Plan','Your subscription, renewal date, payments and invoices'];}catch(_){}
  /* mobile More sheet (v32 builds it once) */
  var sheet=$('swMoreSheet');
  if(sheet&&!sheet.querySelector('[data-more="billing"]')){
    var mb=document.createElement('button');mb.type='button';mb.dataset.more='billing';
    mb.textContent='💳 Billing';
    mb.onclick=function(){if(window.__swV32)__swV32.closeMore();show('billing');};
    var logout=sheet.querySelector('[data-more="__logout"]');
    sheet.insertBefore(mb,logout||null);
  }
}
function bannerFor(u){
  if(!u)return '';
  var msg='',bad=false;
  if(u.status==='trial')msg='🎁 You are on a free trial'+(u.trial_end?' ending <b>'+E(u.trial_end)+'</b>':'')+' ('+daysTxt(u)+'). Renew before it ends to keep AI replies running.';
  else if(u.status==='due_soon')msg='⏰ Your '+E(u.plan_name)+' plan renews on <b>'+E(u.renewal_date)+'</b> ('+daysTxt(u)+'). Please renew to avoid interruption.';
  else if(u.status==='past_due'){bad=true;msg='⚠ Payment is past due. You are in the grace period — AI is still on, but please renew now before it pauses.';}
  else if(u.status==='expired'){bad=true;msg='🔴 Your subscription has expired and <b>AI auto-replies are paused</b>. Manual inbox replies and Radar alerts still work, and your data is safe. Renew to reactivate AI immediately.';}
  else if(u.status==='suspended'){bad=true;msg='🔴 Your subscription is suspended and AI auto-replies are paused. Manual inbox still works. Please contact ServeWisely.';}
  else if(u.status==='cancelled'){bad=true;msg='Your subscription is cancelled. AI auto-replies are off; your data and manual inbox remain available. Contact ServeWisely to restart.';}
  else if(u.status==='no_plan')msg='Your plan setup is pending with ServeWisely. Features unlock as soon as a plan is assigned — meanwhile you have read-only access.';
  if(!msg)return '';
  return '<div class="sw-bill-banner'+(bad?' bad':'')+'" id="swBillBanner">'+msg+
    ' <a href="#" onclick="show(\'billing\');return false">View billing →</a></div>';
}
async function loadPortalBilling(render){
  try{BDATA=await api('/portal/api/billing');}
  catch(e){if(render){var h=$('page');if(h)h.innerHTML='<div class="card empty">'+
    (e.message.indexOf('permission')>=0?'Billing is available to the business owner only.':'Could not load billing: '+E(e.message))+'</div>';}
    return null;}
  paintBanner();
  if(render)renderPortalBilling();
  return BDATA;
}
function paintBanner(){
  if(IS_ADMIN||!BDATA)return;
  var main=document.querySelector('main');if(!main)return;
  var html=bannerFor(BDATA.subscription);
  var old=$('swBillBanner');
  if(!html){if(old)old.remove();return;}
  if(old&&old.outerHTML===html)return;
  if(old)old.remove();
  var top=main.querySelector('.topbar');
  var div=document.createElement('div');div.innerHTML=html;
  if(top&&top.nextSibling)main.insertBefore(div.firstChild,top.nextSibling);
  else main.insertBefore(div.firstChild,main.firstChild);
}
function renderPortalBilling(){
  var host=$('page');if(!host||!BDATA)return;
  var u=BDATA.subscription,b=BDATA.business;
  var payBtn=u.payment_link
    ?'<a class="btn" target="_blank" rel="noopener" href="'+E(u.payment_link)+'">💳 Pay / Renew now</a>'
    :'<a class="btn" target="_blank" rel="noopener" href="https://wa.me/'+E(BDATA.contact.whatsapp)+'?text='+
      encodeURIComponent('Hello ServeWisely, we are '+b.name+'. We would like to renew our '+u.plan_name+' plan ('+u.amount_fmt+'). Please share payment details.')+
      '">💬 Renew on WhatsApp</a>';
  var _ent=BDATA.entitlements||{};
  var feats=(_ent.catalog||[]).map(function(f){
    return '<li style="'+(f.effective?'':'color:var(--muted)')+'">'+
      (f.effective?'✅ ':'🔒 ')+E(f.label)+
      (f.effective?'':' — available on the '+E(f.needed_plan)+' plan')+'</li>';}).join('');
  var _seats=_ent.limits?('<p>👥 Team seats: <b>'+_ent.limits.team_seats_used+' / '+
    E(_ent.limits.team_seats_label)+'</b> used</p>'):'';
  var pays=(BDATA.payments||[]).map(function(p){
    return '<tr><td><b>'+E(p.invoice_number)+'</b></td><td>'+E(p.paid_date)+'</td><td><b>'+E(p.amount_fmt)+'</b></td>'+
    '<td>'+E(String(p.method||'').replace(/_/g,' '))+'</td><td>'+E(p.period_start||'—')+' → '+E(p.period_end||'—')+'</td>'+
    '<td><button class="btn ghost sm" onclick="__swBill.invoice('+p.id+')">Invoice</button></td></tr>';}).join('')
    ||'<tr><td colspan="6"><div class="empty">No payments yet. Your invoices will appear here after payment.</div></td></tr>';
  var planOpts=(BDATA.plans||[]).map(function(p){
    return '<option value="'+p.id+'">'+E(p.name)+' — '+E(p.monthly_fmt)+'/mo · '+E(p.quarterly_fmt)+'/qtr · '+E(p.yearly_fmt)+'/yr</option>';}).join('');
  host.innerHTML=bannerFor(u)+
    '<div class="card"><div class="row" style="justify-content:space-between;flex-wrap:wrap;gap:10px">'+
    '<div><h3 style="margin:0">'+E(u.plan_name)+' plan</h3><div style="color:var(--muted)">'+E(b.name)+' · '+E(u.cycle_label)+'</div></div>'+badge(u)+'</div>'+
    '<div class="sw-bill-grid">'+
    '<div><div style="color:var(--muted)">Amount</div><b style="font-size:22px">'+E(u.amount_fmt)+'</b><div style="color:var(--muted)">per '+E(u.cycle==='custom'?(u.custom_days+' days'):u.cycle.replace('ly',''))+
    (u.setup_fee_fils?' · setup '+E(u.setup_fee_fmt):'')+'</div></div>'+
    '<div><div style="color:var(--muted)">Started</div><b>'+E(u.start_date||'—')+'</b>'+
    (u.trial_end?'<div style="color:var(--muted)">Trial ends '+E(u.trial_end)+'</div>':'')+'</div>'+
    '<div><div style="color:var(--muted)">Renewal date</div><b style="font-size:20px">'+E(u.renewal_date||'—')+'</b>'+
    '<div>'+daysTxt(u)+' · grace '+u.grace_days+' days</div></div></div>'+
    '<div class="sw-bill-progress"><i style="width:'+(u.period_progress||0)+'%"></i></div>'+
    '<div class="row" style="gap:10px;flex-wrap:wrap;margin-top:12px">'+payBtn+
    '<a class="btn ghost" href="mailto:'+E(BDATA.contact.email)+'?subject='+encodeURIComponent('ServeWisely renewal — '+b.name)+'">✉ Email ServeWisely</a></div>'+
    (feats?'<h4>Your plan features</h4>'+_seats+'<ul>'+feats+'</ul>':'')+
    '<p style="color:var(--muted)">'+E(BDATA.enforcement)+'</p></div>'+
    '<div class="card"><h3>Change / upgrade plan</h3>'+
    '<div class="sw-bill-2"><div><label>Choose plan</label><select id="req_plan">'+planOpts+'</select></div>'+
    '<div><label>Billing cycle</label><select id="req_cycle"><option>monthly</option><option>quarterly</option><option>yearly</option></select></div></div>'+
    '<label>Message (optional)</label><textarea id="req_msg" rows="2" placeholder="Anything we should know?"></textarea>'+
    '<div style="margin-top:12px"><button class="btn" onclick="__swBill.requestPlan()">Request plan change</button></div>'+
    '<p style="color:var(--muted)">ServeWisely confirms the amount and payment details before anything changes. No automatic charge.</p></div>'+
    '<div class="card"><h3>Payment history & invoices</h3><div class="sw-bill-table"><table>'+
    '<tr><th>Invoice</th><th>Paid</th><th>Amount</th><th>Method</th><th>Period</th><th></th></tr>'+pays+'</table></div></div>';
  var reqPlan=$('req_plan');if(reqPlan&&u.plan_id)reqPlan.value=String(u.plan_id);
}
async function requestPlan(){
  try{var r=await post('/portal/api/billing/plan-change-request',{
      requested_plan_id:parseInt(val('req_plan'),10),requested_cycle:val('req_cycle'),
      message:val('req_msg')});
    BDATA=r.billing;renderPortalBilling();paintBanner();
    modal('<h3>Request sent ✅</h3><p>ServeWisely received your plan-change request and will confirm amount and payment details. Nothing is charged automatically.</p>'+
    '<div class="row" style="gap:10px"><a class="btn" target="_blank" rel="noopener" href="'+E(r.whatsapp_link)+'">Also message on WhatsApp</a>'+
    '<button class="btn ghost" onclick="__swBill.closeModal()">Close</button></div>');
  }catch(e){toast(e.message,true);}
}

/* ---------------- wiring ---------------- */
function ensureNav(){ensureAdminNav();ensurePortalNav();
  var b=$('swVersionBadge');if(b)b.textContent='ServeWisely v36 · plan features';}
try{
  var _show33=show;
  show=function(p){
    var r=_show33(p);
    ensureNav();
    if(p==='billing'){
      if(IS_ADMIN){var sec=$('view-billing');if(sec)sec.classList.remove('hidden');loadAdminBilling();}
      else loadPortalBilling(true);
    }
    return r;
  };
}catch(e){console.error('[ServeWisely v33] show wrap',e);}
var _billTick=0;
setInterval(function(){
  ensureNav();
  _billTick++;
  if(IS_ADMIN){if(BDATA)decorateBusinesses();
    if(_billTick%20===0&&document.querySelector('nav button[data-view="billing"].active'))loadAdminBilling();}
  else if(_billTick%15===0&&document.querySelector('#shell:not(.hidden)'))loadPortalBilling(false);
},4000);
ensureNav();
try{new MutationObserver(function(){ensureNav();}).observe(document.body,{childList:true});}catch(_){}
setTimeout(function(){ensureNav();if(!IS_ADMIN)loadPortalBilling(false);},1200);
window.__swBill={version:'35.0',closeModal:closeModal,editPlan:editPlan,savePlan:savePlan,
  editSub:editSub,saveSub:saveSub,recordPay:recordPay,savePay:savePay,act:act,
  reminder:reminder,sendReminder:sendReminder,resolveReq:resolveReq,invoice:showInvoice,
  requestPlan:requestPlan,
  filter:function(k,v){BFILTER[k]=k==='q'?String(v).toLowerCase():v;renderAdminBilling();
    var q=$('billQ');if(q&&k==='q'){q.focus();q.setSelectionRange(q.value.length,q.value.length);}},
  loadAdmin:loadAdminBilling,loadPortal:function(){return loadPortalBilling(true);}};
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V33_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V33_OVERLAY + "</body>")



# ------------------------------------------------------------ v34 sidebar identity polish
V34_OVERLAY = """
<style>
/* ===== v34 clean sidebar identity ===== */
.side-foot{padding:14px 10px 12px}
.sw-foot-status{display:flex;align-items:center;gap:8px;font-size:13px;
  font-weight:700;color:var(--text,#e8eefc);line-height:1.35}
.sw-foot-status .dot{flex:none;margin:0}
.sw-foot-role{font-size:12px;color:var(--muted,#93a4c4);margin:3px 0 12px 17px;
  line-height:1.4;overflow-wrap:anywhere}
.sw-foot-logout{margin-left:17px}
</style>
<script>
/* ===== ServeWisely v34: clean sidebar identity, live initials =====
   Bottom block, no repetition, no @username handle:
     ● AI assistant online
       Owner account · ServeWisely        (or "Usama · Owner" if set)
     [Log out]
   Business name lives once, in the card above. Username stays only in
   Password / My Profile where it is functionally needed. */
(function(){
"use strict";
var IS_ADMIN=!!document.querySelector('nav button[data-view]');
function $(id){return document.getElementById(id);}
function esc(s){return String(s==null?'':s).replace(/[&<>\"']/g,function(c){
  return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});}
function initials(name){
  var words=String(name||'').trim().split(/\\s+/).filter(function(w){
    return /[A-Za-z0-9]/.test(w);});
  if(!words.length)return '?';
  return words.slice(0,2).map(function(w){
    return w.replace(/[^A-Za-z0-9]/g,'').charAt(0).toUpperCase();}).join('')||'?';
}
function roleLine(){
  if(IS_ADMIN)return 'Super admin · ServeWisely';
  var a=null;try{a=(window.__swMe&&__swMe.actor)||null;}catch(_){}
  var prof=null;try{prof=(typeof profile!=='undefined')?profile:null;}catch(_){}
  var role=(a&&a.role)||'owner';
  var ownerName=prof&&(prof.owner_name||'').trim();
  var actorName=(a&&a.name&&a.name!==a.username)?a.name:'';
  var disp=(role==='owner'&&ownerName)?ownerName:actorName;
  var lbl=role==='owner'?'Owner':(role.charAt(0).toUpperCase()+role.slice(1));
  return disp?(disp+' · '+lbl)
    :((role==='owner'?'Owner account':'Team account')+' · ServeWisely');
}
var lastSig='';
function paint(){
  var foot=document.querySelector('.side-foot');
  var prof=null;try{prof=(typeof profile!=='undefined')?profile:null;}catch(_){}
  var bizName=(!IS_ADMIN&&prof&&prof.name)||'';
  var logo=(!IS_ADMIN&&prof&&prof.logo)||'';
  var sig=[IS_ADMIN?'admin':'portal',roleLine(),bizName,logo,
    prof?(prof.owner_name||''):''].join('|');
  var badge=$('swVersionBadge');
  if(badge&&badge.textContent!=='ServeWisely v36 · plan features')
    badge.textContent='ServeWisely v36 · plan features';
  if(sig===lastSig&&foot&&foot.querySelector('.sw-foot-role'))return;
  lastSig=sig;
  if(foot){
    var status=foot.querySelector('.sw-foot-status');
    if(!status){
      /* upgrade any legacy side-foot markup in place, keep logout btn */
      var btn=foot.querySelector('button');
      foot.innerHTML='<div class="sw-foot-status"><span class="dot"></span><span>'+
        (IS_ADMIN?'<span id="liveStatus">Live · real-time</span>':'AI assistant online')+
        '</span></div><div class="sw-foot-role" id="whoami"></div>';
      if(btn){btn.classList.add('sw-foot-logout');foot.appendChild(btn);}
      status=foot.querySelector('.sw-foot-status');
    }
    if(!IS_ADMIN){
      var st=status.querySelector('span:last-child');
      if(st&&st.textContent!=='AI assistant online')st.textContent='AI assistant online';
    }
    var who=$('whoami');
    if(who){who.classList.add('sw-foot-role');
      var line=roleLine();
      if(who.textContent!==line)who.textContent=line;}
  }
  /* business-card avatar: logo overrides, else initials from CURRENT name */
  if(!IS_ADMIN&&bizName){
    var head=document.querySelector('.bizhead');
    if(head){
      var wrap=head.querySelector('.crm-biz-logo');
      if(!wrap){wrap=document.createElement('div');wrap.className='crm-biz-logo';
        wrap.style.cssText='margin-bottom:9px';head.insertBefore(wrap,head.firstChild);}
      var bsig=logo+'|'+bizName+'|'+((prof&&prof.brand_color)||'');
      if(wrap.dataset.brandSig!==bsig){
        wrap.dataset.brandSig=bsig;
        var col=(prof&&prof.brand_color)||'#14d3a2';
        wrap.innerHTML=logo
          ?'<img src="'+esc(logo)+'" alt="" style="width:54px;height:54px;border-radius:14px;object-fit:cover;border:1px solid var(--line)">'
          :'<span style="display:inline-flex;width:54px;height:54px;border-radius:14px;background:'+
            esc(col)+';color:#04241b;font-weight:850;font-size:19px;align-items:center;'+
            'justify-content:center;vertical-align:middle;margin-right:9px">'+
            esc(initials(bizName))+'</span>';
      }
    }
    var bn=$('bizName');if(bn&&bn.textContent!==bizName)bn.textContent=bizName;
  }
}
setInterval(paint,1000);paint();
try{new MutationObserver(function(){paint();}).observe(document.body,{childList:true});}catch(_){}
window.__swV34={version:'35.0',paint:paint,initials:initials,roleLine:roleLine};
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V34_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V34_OVERLAY + "</body>")


# ------------------------------------------------------------ v35 entitlements UI
V35_OVERLAY = r"""<style>
/* ===== v35 plan feature locks ===== */
.sw-ent-locked{opacity:.55!important}
.sw-ent-lock{display:inline-block;margin-left:6px;font-size:12px}
nav button.sw-ent-locked{opacity:.65}
#swEntBanner{border-radius:14px;padding:13px 16px;margin:0 0 14px;font-size:14px;
  line-height:1.5;border:1px solid #7f1d2d;background:#2b1118;color:#fecdd3}
#swEntBanner a{color:inherit;font-weight:800}
.sw-ent-check{display:grid;grid-template-columns:1fr 1fr;gap:6px 14px}
@media(max-width:560px){.sw-ent-check{grid-template-columns:1fr}}
</style>
<script>
/* ===== ServeWisely v35: plan feature entitlements (portal locks) =====
   Server is authoritative (403 feature_not_in_plan); this layer paints
   🔒 locks live and explains upgrades. Polls entitlements every 4s so
   suspend / cancel / upgrade / payment unlocks without re-login. */
(function(){
'use strict';
var IS_ADMIN=!!document.querySelector('nav button[data-view]');
var ENT=null,lastSig='',firstLoad=true;
var PAGE_FEATURE={customers:'customers_crm',alerts:'radar_alerts',team:'team_members'};
function $(id){return document.getElementById(id);}
function esc(s){return String(s==null?'':s).replace(/[&<>"']/g,function(c){
  return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});}
function locked(key){return !!(ENT&&ENT.features&&!ENT.features[key]);}
function catOf(key){return ((ENT&&ENT.catalog)||[]).filter(function(c){
  return c.key===key;})[0]||{label:key,needed_plan:'a higher plan'};}
function closeModal(){var m=$('swEntModal');if(m)m.remove();}
function upgradeModal(key){
  if(IS_ADMIN||!ENT)return;
  var c=catOf(key);closeModal();
  var m=document.createElement('div');m.className='sw-bill-modal';m.id='swEntModal';
  var why=ENT.read_only
    ? esc(ENT.reason||'Your subscription is not active.')
    : 'It is available on the <b>'+esc(c.needed_plan)+'</b> plan. Your current plan is <b>'+
      esc(ENT.plan_name)+'</b>.';
  m.innerHTML='<div class="sw-bill-sheet"><h3>🔒 '+esc(c.label)+'</h3>'+
    '<p>'+esc(c.description||'')+'</p><p>'+why+'</p>'+
    '<p style="color:var(--muted)">Your data is safe. Renewing or upgrading unlocks '+
    'features immediately — no need to log in again.</p>'+
    '<div class="row" style="gap:10px;flex-wrap:wrap;margin-top:14px">'+
    '<button class="btn" id="swEntGoBilling">💳 View Billing / Renew</button>'+
    '<button class="btn ghost" id="swEntClose">Close</button></div></div>';
  m.addEventListener('click',function(e){if(e.target===m)closeModal();});
  document.body.appendChild(m);
  $('swEntClose').onclick=closeModal;
  $('swEntGoBilling').onclick=function(){closeModal();show('billing');};
}
function tag(el,key){
  if(!el||!key)return;
  if(el.dataset.entFeature!==key)el.dataset.entFeature=key;
  var isLocked=locked(key);
  el.classList.toggle('sw-ent-locked',isLocked);
  if(isLocked)el.setAttribute('aria-disabled','true');
  else el.removeAttribute('aria-disabled');
  if(el.tagName==='BUTTON'||el.getAttribute('role')==='button'){
    var lock=el.querySelector('.sw-ent-lock');
    if(isLocked&&!lock){
      lock=document.createElement('span');lock.className='sw-ent-lock';
      lock.textContent='🔒';el.appendChild(lock);
    }else if(!isLocked&&lock){lock.remove();}
  }
}
function paint(){
  var badge=$('swVersionBadge');
  if(badge&&badge.textContent!=='ServeWisely v36 · plan features')
    badge.textContent='ServeWisely v36 · plan features';
  if(IS_ADMIN||!ENT)return;
  /* nav locks (sidebar + mobile bottom nav + More sheet) */
  document.querySelectorAll('#nav button[data-page]').forEach(function(b){
    var f=PAGE_FEATURE[b.dataset.page];if(f)tag(b,f);});
  document.querySelectorAll('#swBottomNav button,#swMoreSheet button').forEach(function(b){
    var pg=b.dataset.page||b.dataset.more||'';
    var f=PAGE_FEATURE[pg];if(f)tag(b,f);});
  /* composer controls */
  document.querySelectorAll('#threadCard button').forEach(function(b){
    var t=(b.textContent||'').trim();
    if(t.indexOf('📎')===0)tag(b,'attachments');
    if(b.id==='swVoiceBtn'||t==='🎤')tag(b,'voice_notes');
  });
  document.querySelectorAll('#threadCard .quick').forEach(function(el){
    tag(el,'quick_replies');});
  var search=$('search');if(search)tag(search,'search');
  document.querySelectorAll('button,a').forEach(function(b){
    var t=(b.textContent||'').trim().toLowerCase();
    if(/export|import/.test(t)&&/customer|chat|csv|json/.test(t))tag(b,'export_import');
    else if(t.indexOf('internal note')>=0)tag(b,'internal_notes');
    else if(t.indexOf('template')>=0&&/send|whatsapp/.test(t))tag(b,'templates');
  });
  var assign=$('assignSlot');if(assign)tag(assign,'chat_assignment');
  ['gp_tags','gp_vip','gp_notes'].forEach(function(id){
    var el=$(id);if(el)tag(el,'guest_memory');});
  document.querySelectorAll('input[type="file"]').forEach(function(el){
    var ctx=((el.id||'')+' '+(el.name||'')).toLowerCase();
    if(ctx.indexOf('logo')>=0)tag(el,'branding_logo');});
  /* read-only composer */
  var box=$('replyText');
  if(box){
    if(ENT.read_only){
      if(!box.dataset.entRo){box.dataset.entRo='1';
        box.dataset.entPlaceholder=box.placeholder||'';}
      box.readOnly=true;
      box.placeholder='🔒 Read-only — renew in Billing to reply to guests';
    }else if(box.dataset.entRo){
      delete box.dataset.entRo;box.readOnly=false;
      box.placeholder=box.dataset.entPlaceholder||box.placeholder;
    }
  }
  /* read-only banner */
  var main=document.querySelector('main');
  var old=$('swEntBanner');
  if(ENT.read_only&&main){
    var html='🔒 <b>Read-only mode.</b> '+esc(ENT.reason||'')+
      ' Login, basic Overview, read-only Inbox and Billing remain available. '+
      '<a href="#" id="swEntBannerLink">Renew / view Billing →</a>';
    if(!old){
      old=document.createElement('div');old.id='swEntBanner';
      var top=main.querySelector('.topbar');
      if(top&&top.nextSibling)main.insertBefore(old,top.nextSibling);
      else main.insertBefore(old,main.firstChild);
    }
    if(old.innerHTML!==html){old.innerHTML=html;
      var link=$('swEntBannerLink');
      if(link)link.onclick=function(e){e.preventDefault();show('billing');};}
  }else if(old){old.remove();}
  /* if current page just locked live, move to Overview */
  try{
    var cur=(typeof page!=='undefined')?page:null;
    if(cur&&PAGE_FEATURE[cur]&&locked(PAGE_FEATURE[cur])){
      toast('🔒 '+catOf(PAGE_FEATURE[cur]).label+' locked on your '+
            ENT.plan_name+' plan',true);
      show('overview');
    }
  }catch(_){}
}
async function refresh(){
  if(IS_ADMIN)return;
  var shell=$('shell');
  if(!shell||shell.classList.contains('hidden'))return;
  try{
    var ent=await api('/portal/api/entitlements');
    var sig=JSON.stringify([ent.status,ent.plan_name,ent.features,
      ent.limits&&ent.limits.team_seats]);
    var changed=sig!==lastSig;
    ENT=ent;window.__swEnt=ent;
    if(changed){
      if(!firstLoad){
        toast(ent.read_only
          ? '🔒 Plan features locked ('+ent.status_label+') — see Billing'
          : '✅ Plan updated: '+ent.plan_name+' features are live');
      }
      lastSig=sig;firstLoad=false;
    }
    paint();
  }catch(_){/* billing poll / next tick retries */}
}
/* locked clicks explain instead of acting */
document.addEventListener('click',function(e){
  if(IS_ADMIN||!ENT)return;
  var el=e.target.closest?e.target.closest('[data-ent-feature]'):null;
  if(!el)return;
  var key=el.dataset.entFeature;
  if(locked(key)){
    e.preventDefault();e.stopPropagation();e.stopImmediatePropagation();
    upgradeModal(key);
  }
},true);
/* programmatic navigation to locked pages */
try{
  var _show35=show;
  show=function(p){
    if(!IS_ADMIN&&ENT&&PAGE_FEATURE[p]&&locked(PAGE_FEATURE[p])){
      upgradeModal(PAGE_FEATURE[p]);
      return _show35('overview');
    }
    var r=_show35(p);
    setTimeout(paint,60);
    return r;
  };
}catch(e){console.error('[ServeWisely v35] show wrap',e);}
setInterval(function(){refresh();paint();},4000);
setTimeout(refresh,900);
try{new MutationObserver(function(){paint();}).observe(document.body,{childList:true});}catch(_){}
window.__swV35={version:'35.0',refresh:refresh,paint:paint,
  entitlements:function(){return ENT;},locked:locked,upgrade:upgradeModal};
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V35_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V35_OVERLAY + "</body>")


# ------------------------------------------------------------ v36 boot + requests
V36_OVERLAY = r"""<style>
/* v36 request inbox */
.sw-req-badge{margin-left:auto;background:#f0524f;color:#fff;font-size:11px;font-weight:800;border-radius:99px;padding:1px 7px}
#swReqBanner{border:1px solid #6b5316;background:#2b2110;color:#fde68a;border-radius:14px;padding:13px 16px;margin:0 0 14px;line-height:1.5}
#swReqBanner button{margin-left:10px}
.sw-req-row{padding:12px 0;border-bottom:1px solid rgba(148,163,184,.16)}
.sw-req-row:last-child{border-bottom:0}
.sw-req-status{display:inline-block;padding:2px 9px;border-radius:999px;font-size:11.5px;font-weight:800;background:#3a2d10;color:#fbbf24}
.sw-req-status.approved{background:#123528;color:#4ade80}
.sw-req-status.rejected,.sw-req-status.cancelled{background:#3d1620;color:#f87171}
</style>
<script>
/* ===== ServeWisely v36: no-flash boot + plan-request receiving =====
   Boot: splash only in first paint (login hidden by body.sw-booting CSS
   in the source HTML). Valid token -> shell + cached widgets painted
   synchronously while session validates; no/expired token -> login.
   Requests: admin badge/banner/toast + approve/reject/contacted inbox;
   portal request status + cancel. Live via 12s poll (SSE billing events
   also trigger refresh through the existing soft-refresh paths). */
(function(){
"use strict";
var IS_ADMIN=!!document.querySelector('nav button[data-view]');
var TOKEN_KEY=IS_ADMIN?'sw_admin_token':'sw_portal_token';
var LOGIN_ID=IS_ADMIN?'loginWrap':'login';
var CACHE_KEY=IS_ADMIN?'sw_boot_cache_admin':'sw_boot_cache_portal';
function $(id){return document.getElementById(id);}
function esc(x){return String(x==null?'':x).replace(/[&<>"']/g,function(c){
  return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});}
function token(){try{return localStorage.getItem(TOKEN_KEY)||'';}catch(_){return '';}}
function fp(){var t=token();if(!t)return '';var h=0;
  for(var i=0;i<t.length;i++){h=((h<<5)-h+t.charCodeAt(i))|0;}return 'f'+h;}
function readCache(){try{var c=JSON.parse(localStorage.getItem(CACHE_KEY)||'null');
  if(!c||c.fp!==fp())return null;return c;}catch(_){return null;}}
function clearCache(){try{localStorage.removeItem(CACHE_KEY);}catch(_){}}
var bootDone=false, cachePainted=false;
function finishBoot(showLogin){
  bootDone=true;
  document.body.classList.remove('sw-booting');
  var sp=$('swSplash');if(sp)sp.remove();
  var login=$(LOGIN_ID),shell=$('shell');
  if(showLogin){if(shell)shell.classList.add('hidden');
    if(login)login.classList.remove('hidden');}
  else{if(login)login.classList.add('hidden');}
}
function skeleton(){
  var host=IS_ADMIN?$('view-overview'):$('page');
  if(!host)return;
  var txt=(host.textContent||'').trim();
  if(txt&&!/^Loading/.test(txt))return;
  if(host.querySelector('.sw-skel'))return;
  host.innerHTML='<div class="kpis"><div class="kpi"><div class="label">Guests</div><div class="sw-skel" style="min-height:44px"></div></div>'+
   '<div class="kpi"><div class="label">Radar alerts</div><div class="sw-skel" style="min-height:44px"></div></div>'+
   '<div class="kpi"><div class="label">AI replies</div><div class="sw-skel" style="min-height:44px"></div></div></div>'+
   '<div class="card"><h3>Loading your dashboard…</h3><div class="sw-skel"></div><div class="sw-skel"></div></div>';
}
function paintCache(){
  if(cachePainted)return false;
  var c=readCache();if(!c)return false;
  cachePainted=true;
  var shell=$('shell'),login=$(LOGIN_ID);
  if(login)login.classList.add('hidden');
  if(shell)shell.classList.remove('hidden');
  if(c.title&&$('pageTitle'))$('pageTitle').textContent=c.title;
  if(c.sub&&$('pageSub'))$('pageSub').textContent=c.sub;
  if(!IS_ADMIN){
    if(c.bizName&&$('bizName'))$('bizName').textContent=c.bizName;
    if(c.bizMeta&&$('bizMeta'))$('bizMeta').textContent=c.bizMeta;
    if(c.pageHtml&&$('page'))$('page').innerHTML=c.pageHtml;
    document.querySelectorAll('#nav button').forEach(function(b){
      b.classList.toggle('active',b.dataset.page===c.page);});
  }else if(c.sections){
    Object.keys(c.sections).forEach(function(id){
      var sec=$(id);if(sec)sec.innerHTML=c.sections[id];
      if(sec)sec.classList.toggle('hidden',id!=='view-'+c.page);});
    document.querySelectorAll('#nav button').forEach(function(b){
      b.classList.toggle('active',b.dataset.view===c.page);});
  }
  if(c.whoami&&$('whoami'))$('whoami').textContent=c.whoami;
  finishBoot(false);
  window.__swBootCachePainted=true;
  return true;
}
var lastCapture=0;
function captureCache(){
  var shell=$('shell');
  if(!shell||shell.classList.contains('hidden')||!token())return;
  var now=Date.now();if(now-lastCapture<1800)return;lastCapture=now;
  var page=IS_ADMIN?(window.view||'overview'):(window.page||'overview');
  try{page=localStorage.getItem(IS_ADMIN?'sw_admin_view':'sw_portal_page')||page;}catch(_){}
  var c={fp:fp(),page:page,ts:now,
    title:$('pageTitle')?$('pageTitle').textContent:'',
    sub:$('pageSub')?$('pageSub').textContent:'',
    whoami:$('whoami')?$('whoami').textContent:''};
  if(IS_ADMIN){c.sections={};
    document.querySelectorAll('main section[id^="view-"]').forEach(function(sec){
      var html=sec.innerHTML||'';
      if(html.length<160000&&!/Loading billing|Loading overview/.test(html))
        c.sections[sec.id]=html;});
  }else{
    c.bizName=$('bizName')?$('bizName').textContent:'';
    c.bizMeta=$('bizMeta')?$('bizMeta').textContent:'';
    var pg=$('page');var html=pg?pg.innerHTML:'';
    if(html.length<220000&&!/^<div class="card empty">/.test(html))c.pageHtml=html;
  }
  try{var raw=JSON.stringify(c);
    if(raw.length<480000)localStorage.setItem(CACHE_KEY,raw);}catch(_){}
}
/* boot decision (overlay runs before any fetch resolves) */
if(!token()){clearCache();finishBoot(true);}
else if(!paintCache()){
  /* token but no cache: splash stays until enter() shows the shell;
     skeleton reserves widget space once shell appears */
}
var bootWatch=setInterval(function(){
  var shell=$('shell');
  if(shell&&!shell.classList.contains('hidden')){
    if(!bootDone)finishBoot(false);
    skeleton();captureCache();
  }else if(!token()){
    clearCache();finishBoot(true);
  }
},180);
/* logout clears cached summaries */
try{
  var _logout=window.logout;
  if(typeof _logout==='function'){
    window.logout=function(){clearCache();return _logout.apply(this,arguments);};
  }
}catch(_){}

/* ---------------- plan-change request receiving ---------------- */
var lastPending=null,lastReqSig='',lastPortalReqSig='';
function reqBadge(n){
  if(!IS_ADMIN)return;
  var btn=document.querySelector('nav button[data-view="billing"]');
  if(btn){var b=btn.querySelector('.sw-req-badge');
    if(n>0){if(!b){b=document.createElement('span');b.className='sw-req-badge';btn.appendChild(b);}
      b.textContent=n;b.title=n+' pending plan request(s)';}
    else if(b)b.remove();}
  var main=document.querySelector('main');
  var banner=$('swReqBanner');
  if(n>0&&main){
    if(!banner){banner=document.createElement('div');banner.id='swReqBanner';
      var top=main.querySelector('.topbar');
      if(top&&top.nextSibling)main.insertBefore(banner,top.nextSibling);
      else main.insertBefore(banner,main.firstChild);}
    banner.innerHTML='🔔 <b>'+n+' pending plan-change request'+(n===1?'':'s')+
      '</b> from your customers. Review and approve or reject in Billing.'+
      '<button class="btn sm" onclick="show(\'billing\')">Review requests</button>';
  }else if(banner)banner.remove();
}
function reqRowAdmin(r){
  var contact='';
  var phone=String(r.owner_phone||r.manager_number||'').replace(/\D/g,'');
  if(phone)contact+=' <a class="btn ghost sm" target="_blank" rel="noopener" href="https://wa.me/'+esc(phone)+'">WhatsApp</a>';
  if(r.owner_email)contact+=' <a class="btn ghost sm" href="mailto:'+esc(r.owner_email)+'">Email</a>';
  var actions='';
  if(r.status==='pending'){
    actions='<div class="row" style="gap:7px;flex-wrap:wrap;margin-top:9px">'+
     '<button class="btn sm" onclick="__swV36.approveReq('+r.id+')">✅ Approve</button>'+
     '<button class="btn danger sm" onclick="__swV36.rejectReq('+r.id+')">Reject</button>'+
     '<button class="btn ghost sm" onclick="__swV36.contactedReq('+r.id+')">Mark contacted</button>'+contact+'</div>';
  }
  return '<div class="sw-req-row"><div class="row" style="justify-content:space-between;flex-wrap:wrap;gap:8px">'+
   '<span>🔁 <b>'+esc(r.business_name||('Business #'+r.business_id))+'</b>: '+
   esc(r.current_plan_name||'No plan')+' → <b>'+esc(r.requested_plan_name||'plan')+'</b> ('+esc(r.requested_cycle)+')</span>'+
   '<span class="sw-req-status '+esc(r.status)+'">'+esc(r.status_label||r.status)+'</span></div>'+
   '<div style="color:var(--muted);font-size:13px;margin-top:4px">Requested '+esc(String(r.created_at||'').slice(0,16).replace('T',' '))+
   (r.owner_name?' · '+esc(r.owner_name):'')+(r.contacted_at?' · contacted ✓':'')+
   (r.message?'<br>“'+esc(r.message)+'”':'')+
   (r.admin_note?'<br>Admin note: '+esc(r.admin_note):'')+
   (r.decided_at?'<br>Decided '+esc(String(r.decided_at).slice(0,16).replace('T',' '))+(r.effective?' · effective: '+esc(r.effective):''):'')+
   '</div>'+actions+'</div>';
}
function enhanceAdminRequests(data){
  var reqs=data.requests||[];
  var pending=reqs.filter(function(r){return r.status==='pending';});
  reqBadge(pending.length);
  if(lastPending!==null&&pending.length>lastPending&&typeof toast==='function')
    toast('🔔 New plan-change request received — open Billing to review');
  lastPending=pending.length;
  var host=$('billingPage');if(!host)return;
  var heads=host.querySelectorAll('h3'),card=null;
  heads.forEach(function(h){if(/Plan-change requests/.test(h.textContent))card=h.parentElement;});
  if(!card)return;
  var sig=JSON.stringify(reqs.map(function(r){return [r.id,r.status,r.contacted_at,r.admin_note];}));
  if(card.dataset.reqSig===sig)return;
  card.dataset.reqSig=sig;
  var history=reqs.filter(function(r){return r.status!=='pending';});
  card.innerHTML='<h3>🔔 Plan-change requests'+(pending.length?' ('+pending.length+' pending)':'')+'</h3>'+
   (pending.map(reqRowAdmin).join('')||'<div class="empty">No pending plan-change requests. Customer requests will appear here live.</div>')+
   (history.length?'<details style="margin-top:12px"><summary style="cursor:pointer;color:var(--muted);font-weight:700">Request history ('+history.length+')</summary>'+
     history.map(reqRowAdmin).join('')+'</details>':'');
}
async function refreshAdminRequests(){
  if(!IS_ADMIN||!token())return;
  var shell=$('shell');if(!shell||shell.classList.contains('hidden'))return;
  try{var d=await api('/admin/api/billing');enhanceAdminRequests(d);}catch(_){}
}
function reqModal(html){
  var old=$('swReqModal');if(old)old.remove();
  var m=document.createElement('div');m.id='swReqModal';m.className='sw-bill-modal';
  m.innerHTML='<div class="sw-bill-sheet">'+html+'</div>';
  m.addEventListener('click',function(e){if(e.target===m)m.remove();});
  document.body.appendChild(m);return m;
}
async function reqAction(id,action,extra){
  try{
    var r=await api('/admin/api/billing/request/action',{method:'POST',
      body:JSON.stringify(Object.assign({request_id:id,action:action},extra||{}))});
    var m=$('swReqModal');if(m)m.remove();
    if(typeof toast==='function')toast(r.detail||'Request updated');
    lastReqSig='';refreshAdminRequests();
    if(window.__swBill&&__swBill.loadAdmin)__swBill.loadAdmin();
  }catch(e){if(typeof toast==='function')toast(e.message,true);}
}
function approveReq(id){
  reqModal('<h3>Approve plan change</h3>'+
   '<p style="color:var(--muted)">Entitlements update live. An invoice for the amount due is created automatically.</p>'+
   '<label>Effective</label><select id="req_eff"><option value="immediate">Immediately</option>'+
   '<option value="renewal">From renewal date</option></select>'+
   '<label>Note to customer (optional)</label><textarea id="req_note" rows="2"></textarea>'+
   '<div class="row" style="gap:10px;margin-top:14px"><button class="btn" id="req_go">✅ Approve</button>'+
   '<button class="btn ghost" onclick="document.getElementById(\'swReqModal\').remove()">Cancel</button></div>');
  $('req_go').onclick=function(){reqAction(id,'approve',
    {effective:$('req_eff').value,admin_note:$('req_note').value});};
}
function rejectReq(id){
  reqModal('<h3>Reject plan change</h3>'+
   '<label>Reason / note to customer</label><textarea id="req_note" rows="3" placeholder="e.g. Please clear the current invoice first"></textarea>'+
   '<div class="row" style="gap:10px;margin-top:14px"><button class="btn danger" id="req_go">Reject request</button>'+
   '<button class="btn ghost" onclick="document.getElementById(\'swReqModal\').remove()">Cancel</button></div>');
  $('req_go').onclick=function(){reqAction(id,'reject',{admin_note:$('req_note').value});};
}
/* portal status card */
function paintPortalRequests(data){
  if(IS_ADMIN||!data)return;
  var reqs=data.requests||[];
  var sig=JSON.stringify(reqs.map(function(r){return [r.id,r.status,r.admin_note];}));
  var pageEl=$('page');
  var onBilling=document.querySelector('#nav button[data-page="billing"].active');
  if(sig!==lastPortalReqSig){
    if(lastPortalReqSig&&typeof toast==='function'){
      var latest=reqs[0];
      if(latest&&(latest.status==='approved'||latest.status==='rejected'))
        toast(latest.status==='approved'?'✅ Your plan-change request was approved'
          :'Your plan-change request was rejected — see Billing for the note',
          latest.status==='rejected');
    }
    lastPortalReqSig=sig;
  }
  if(!pageEl||!onBilling)return;
  var card=$('swReqStatus');
  if(!reqs.length){if(card)card.remove();return;}
  var html='<h3>🔁 Your plan-change requests</h3>'+reqs.map(function(r){
    return '<div class="sw-req-row"><div class="row" style="justify-content:space-between;flex-wrap:wrap;gap:8px">'+
     '<span>'+esc(r.current_plan_name||'No plan')+' → <b>'+esc(r.requested_plan_name||'plan')+'</b> ('+esc(r.requested_cycle)+')</span>'+
     '<span class="sw-req-status '+esc(r.status)+'">'+esc(r.status_label||r.status)+'</span></div>'+
     '<div style="color:var(--muted);font-size:13px;margin-top:4px">Requested '+esc(String(r.created_at||'').slice(0,10))+
     (r.admin_note?'<br>ServeWisely: '+esc(r.admin_note):'')+
     (r.status==='approved'?'<br>Your new plan features are active'+(r.effective==='renewal'?' from your renewal date':' now')+'.':'')+
     '</div>'+
     (r.status==='pending'?'<div style="margin-top:8px"><button class="btn ghost sm" onclick="__swV36.cancelReq('+r.id+')">Cancel request</button></div>':'')+
     '</div>';}).join('');
  if(!card){card=document.createElement('div');card.id='swReqStatus';card.className='card';
    pageEl.appendChild(card);}
  if(card.dataset.sig!==sig){card.dataset.sig=sig;card.innerHTML=html;}
}
async function refreshPortalRequests(){
  if(IS_ADMIN||!token())return;
  var shell=$('shell');if(!shell||shell.classList.contains('hidden'))return;
  try{var d=await api('/portal/api/billing');paintPortalRequests(d);}catch(_){}
}
async function cancelReq(id){
  try{var r=await api('/portal/api/billing/plan-change-request/cancel',
    {method:'POST',body:JSON.stringify({request_id:id})});
    if(typeof toast==='function')toast('Request cancelled');
    lastPortalReqSig='';paintPortalRequests(r.billing);
    if(window.__swBill&&__swBill.loadPortal)__swBill.loadPortal();
  }catch(e){if(typeof toast==='function')toast(e.message,true);}
}
setInterval(function(){
  if(IS_ADMIN)refreshAdminRequests();else refreshPortalRequests();
},12000);
setTimeout(function(){if(IS_ADMIN)refreshAdminRequests();else refreshPortalRequests();},1600);
/* keep admin request card enhanced after billing re-renders */
setInterval(function(){
  var badge=document.querySelector('nav button[data-view="billing"] .sw-req-badge');
  if(IS_ADMIN&&lastPending>0&&!badge)refreshAdminRequests();
  var b=document.querySelector('#swVersionBadge');
  if(b&&b.textContent!=='ServeWisely v36 · plan features')
    b.textContent='ServeWisely v36 · plan features';
},2000);
window.__swV36={version:'36.0',finishBoot:finishBoot,paintCache:paintCache,
  captureCache:captureCache,clearCache:clearCache,
  refreshRequests:function(){return IS_ADMIN?refreshAdminRequests():refreshPortalRequests();},
  approveReq:approveReq,rejectReq:rejectReq,
  contactedReq:function(id){reqAction(id,'contacted',{});},
  cancelReq:cancelReq,bootDone:function(){return bootDone;}};
})();
</script>
"""

ADMIN_HTML = ADMIN_HTML.replace("</body>", V36_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V36_OVERLAY + "</body>")


# ------------------------------------------------------------ v37 bell UI
V37_OVERLAY = r"""
<style>
/* ===== v37 notification bell ===== */
.sw-notif-wrap{position:relative;display:inline-flex;margin-left:auto}
.topbar .sw-notif-wrap{order:90}
.sw-notif-bell{position:relative;width:44px;height:44px;border-radius:13px;
  border:1px solid var(--line,#22304d);background:var(--panel2,#16223c);
  color:var(--text,#e8eefc);font-size:19px;cursor:pointer;flex:none;
  display:inline-flex;align-items:center;justify-content:center}
.sw-notif-bell:hover{border-color:#14d3a2}
.sw-notif-bell:focus-visible{outline:2px solid #14d3a2;outline-offset:2px}
.sw-notif-badge{position:absolute;top:-6px;right:-6px;min-width:20px;height:20px;
  border-radius:99px;background:#ef4444;color:#fff;font-size:11px;font-weight:800;
  display:none;align-items:center;justify-content:center;padding:0 5px;
  border:2px solid #0b1220}
.sw-notif-badge.on{display:flex}
@keyframes swBellRing{0%{transform:rotate(0)}25%{transform:rotate(14deg)}
  50%{transform:rotate(-11deg)}75%{transform:rotate(6deg)}100%{transform:rotate(0)}}
.sw-notif-bell.ring{animation:swBellRing .7s ease}
.sw-notif-panel{position:fixed;top:74px;right:18px;z-index:120;
  width:min(420px,calc(100vw - 24px));max-height:min(640px,calc(100dvh - 96px));
  display:none;flex-direction:column;background:var(--panel,#101a2e);
  color:var(--text,#e8eefc);border:1px solid var(--line,#22304d);
  border-radius:18px;box-shadow:0 28px 70px rgba(0,0,0,.6);overflow:hidden}
.sw-notif-panel.open{display:flex}
.sw-notif-head{display:flex;align-items:center;gap:8px;padding:14px 16px 10px;
  border-bottom:1px solid var(--line,#22304d)}
.sw-notif-head b{font-size:16px;flex:1}
.sw-notif-head button{background:none;border:0;color:#5eead4;font-size:12.5px;
  font-weight:700;cursor:pointer;min-height:36px;padding:4px 6px}
.sw-notif-list{overflow-y:auto;-webkit-overflow-scrolling:touch}
.sw-notif-item{display:flex;gap:11px;width:100%;text-align:left;background:none;
  border:0;border-bottom:1px solid rgba(148,163,184,.13);color:inherit;
  padding:13px 16px;cursor:pointer;min-height:44px;box-sizing:border-box}
.sw-notif-item:hover{background:rgba(20,211,162,.07)}
.sw-notif-item:focus-visible{outline:2px solid #14d3a2;outline-offset:-2px}
.sw-notif-ico{font-size:20px;flex:none;width:34px;height:34px;border-radius:11px;
  background:var(--panel2,#16223c);display:flex;align-items:center;justify-content:center}
.sw-notif-main{flex:1;min-width:0}
.sw-notif-title{font-weight:750;font-size:14px;line-height:1.35}
.sw-notif-body{color:var(--muted,#93a4c4);font-size:13px;line-height:1.45;margin-top:2px}
.sw-notif-time{color:var(--muted,#93a4c4);font-size:11.5px;margin-top:4px}
.sw-notif-dot{width:9px;height:9px;border-radius:99px;background:#14d3a2;
  flex:none;margin-top:7px;visibility:hidden}
.sw-notif-item.unread .sw-notif-dot{visibility:visible}
.sw-notif-item.unread{background:rgba(20,211,162,.05)}
.sw-notif-empty{padding:34px 20px;text-align:center;color:var(--muted,#93a4c4)}
.sw-notif-empty .big{font-size:34px;margin-bottom:8px}
.sw-notif-skel{padding:14px 16px}
.sw-notif-skel i{display:block;height:14px;border-radius:7px;margin:10px 0;
  background:linear-gradient(90deg,#16223c,#22304d,#16223c);
  background-size:200% 100%;animation:swSkel 1.2s infinite}
@keyframes swSkel{to{background-position:-200% 0}}
.sw-notif-prefs{border-top:1px solid var(--line,#22304d);padding:10px 16px 14px;
  display:flex;flex-wrap:wrap;gap:8px 16px;font-size:12.5px;
  color:var(--muted,#93a4c4)}
.sw-notif-prefs label{display:inline-flex;align-items:center;gap:6px;cursor:pointer;
  min-height:32px}
.sw-notif-prefs input{width:17px;height:17px;accent-color:#14d3a2}
@media(max-width:820px){
  .sw-notif-panel{top:calc(62px + env(safe-area-inset-top));left:8px;right:8px;
    width:auto;max-height:calc(100dvh - 150px);border-radius:18px}
  .topbar .sw-notif-wrap{display:none} /* bell lives in mobile top bar */
  #swMobileTop .sw-notif-wrap{margin-left:0}
  #swMobileTop .sw-notif-bell{width:44px;height:44px}
}
</style>
<script>
(function(){
"use strict";
var IS_ADMIN=!!document.querySelector('nav button[data-view]');
var API=IS_ADMIN?'/admin/api':'/portal/api';
var AUD=IS_ADMIN?'admin':'business';
function $(id){return document.getElementById(id);}
function esc(s){return String(s==null?'':s).replace(/[&<>\"']/g,function(c){
  return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});}
function token(){return localStorage.getItem(
  IS_ADMIN?'sw_admin_token':'sw_portal_token')||'';}
function loggedIn(){var s=$('shell');
  return !!(s&&!s.classList.contains('hidden'))&&(!!token()||IS_ADMIN&&
    !!localStorage.getItem('sw_pw'));}
function headers(){var h={'Content-Type':'application/json',
  'Authorization':'Bearer '+token()};
  if(IS_ADMIN)h['X-Admin-Password']=localStorage.getItem('sw_pw')||'';
  return h;}
var state={items:[],unread:0,prefs:{sound:true,browser:true,radar:true,
  billing:true},loaded:false,open:false,seenIds:{},firstLoad:true};

function timeAgo(iso){
  var t=Date.parse(iso||'');if(!t)return '';
  var s=Math.max(0,(Date.now()-t)/1000);
  if(s<60)return 'just now';
  if(s<3600)return Math.floor(s/60)+'m ago';
  if(s<86400)return Math.floor(s/3600)+'h ago';
  if(s<604800)return Math.floor(s/86400)+'d ago';
  return new Date(t).toLocaleDateString([],{day:'numeric',month:'short'});
}
function badgeText(n){return n>99?'99+':String(n);}
function paintBadges(){
  document.querySelectorAll('.sw-notif-badge').forEach(function(b){
    b.textContent=badgeText(state.unread);
    b.classList.toggle('on',state.unread>0);});
  document.querySelectorAll('.sw-notif-bell').forEach(function(b){
    b.setAttribute('aria-label','Notifications'+
      (state.unread?' ('+state.unread+' unread)':''));});
}
function ring(){
  document.querySelectorAll('.sw-notif-bell').forEach(function(b){
    b.classList.remove('ring');void b.offsetWidth;b.classList.add('ring');
    setTimeout(function(){b.classList.remove('ring');},750);});
}
function makeBell(id){
  var wrap=document.createElement('span');wrap.className='sw-notif-wrap';
  wrap.innerHTML='<button type="button" class="sw-notif-bell" id="'+id+'" '+
    'aria-haspopup="true" aria-expanded="false" title="Notifications">🔔'+
    '<span class="sw-notif-badge" aria-hidden="true"></span></button>';
  wrap.querySelector('button').addEventListener('click',function(e){
    e.stopPropagation();togglePanel();});
  return wrap;
}
function ensureBells(){
  if(!loggedIn())return;
  var top=document.querySelector('main .topbar');
  if(top&&!$('swNotifBell'))top.appendChild(makeBell('swNotifBell'));
  var mt=$('swMobileTop');
  if(mt&&!$('swNotifBellM')){
    var search=$('swMobileSearch');
    var bell=makeBell('swNotifBellM');
    if(search)mt.insertBefore(bell,search);else mt.appendChild(bell);
  }
  paintBadges();
}
function ensurePanel(){
  var p=$('swNotifPanel');if(p)return p;
  p=document.createElement('div');p.id='swNotifPanel';
  p.className='sw-notif-panel';p.setAttribute('role','dialog');
  p.setAttribute('aria-label','Notifications');
  p.innerHTML='<div class="sw-notif-head"><b>🔔 Notifications</b>'+
    '<button type="button" id="swNotifReadAll">Mark all read</button>'+
    '<button type="button" id="swNotifClear">Clear read</button></div>'+
    '<div class="sw-notif-list" id="swNotifList"></div>'+
    '<div class="sw-notif-prefs" id="swNotifPrefs"></div>';
  document.body.appendChild(p);
  $('swNotifReadAll').addEventListener('click',markAll);
  $('swNotifClear').addEventListener('click',clearRead);
  p.addEventListener('click',function(e){e.stopPropagation();});
  return p;
}
function prefHtml(){
  var p=state.prefs;
  var h='<label><input type="checkbox" data-pref="sound"'+
    (p.sound?' checked':'')+'> Sound</label>'+
    '<label><input type="checkbox" data-pref="browser"'+
    (p.browser?' checked':'')+'> Browser alerts</label>';
  if(IS_ADMIN)h+='<label><input type="checkbox" data-pref="radar"'+
    (p.radar?' checked':'')+'> Radar alerts</label>'+
    '<label><input type="checkbox" data-pref="billing"'+
    (p.billing?' checked':'')+'> Billing &amp; plans</label>';
  return h;
}
function renderPanel(){
  var list=$('swNotifList');if(!list)return;
  if(!state.loaded){
    list.innerHTML='<div class="sw-notif-skel" aria-label="Loading notifications">'+
      '<i style="width:72%"></i><i style="width:92%"></i><i style="width:60%"></i></div>';
  }else if(!state.items.length){
    list.innerHTML='<div class="sw-notif-empty"><div class="big">🔔</div>'+
      '<b>No notifications yet</b><div>Plan requests, payments, renewals '+
      'and important updates will appear here.</div></div>';
  }else{
    list.innerHTML=state.items.map(function(n){
      return '<button type="button" class="sw-notif-item'+
        (n.is_read?'':' unread')+'" data-nid="'+n.id+'">'+
        '<span class="sw-notif-ico">'+esc(n.icon||'🔔')+'</span>'+
        '<span class="sw-notif-main"><span class="sw-notif-title">'+
        esc(n.title)+'</span><div class="sw-notif-body">'+esc(n.body)+
        '</div><div class="sw-notif-time">'+esc(timeAgo(n.created_at))+
        '</div></span><span class="sw-notif-dot"></span></button>';
    }).join('');
    list.querySelectorAll('.sw-notif-item').forEach(function(el){
      el.addEventListener('click',function(){
        openItem(+el.dataset.nid);});});
  }
  var pf=$('swNotifPrefs');
  if(pf){pf.innerHTML=prefHtml();
    pf.querySelectorAll('input[data-pref]').forEach(function(inp){
      inp.addEventListener('change',function(){
        savePref(inp.dataset.pref,inp.checked);});});}
}
function togglePanel(force){
  ensureBells();var p=ensurePanel();
  state.open=(typeof force==='boolean')?force:!state.open;
  p.classList.toggle('open',state.open);
  document.querySelectorAll('.sw-notif-bell').forEach(function(b){
    b.setAttribute('aria-expanded',state.open?'true':'false');});
  if(state.open){renderPanel();refresh(true);}
}
document.addEventListener('click',function(e){
  if(state.open&&!e.target.closest('#swNotifPanel')&&
     !e.target.closest('.sw-notif-bell'))togglePanel(false);});
document.addEventListener('keydown',function(e){
  if(e.key==='Escape'&&state.open)togglePanel(false);});

async function api(path,opts){
  opts=opts||{};opts.headers=headers();
  var r=await fetch(API+path,opts);
  var d=await r.json().catch(function(){return {};});
  if(!r.ok)throw new Error(d.error||('HTTP '+r.status));
  return d;
}
var refreshing=false;
async function refresh(manual){
  if(!loggedIn()||refreshing)return;
  refreshing=true;
  try{
    var d=await api('/notifications?limit=50');
    var fresh=(d.notifications||[]).filter(function(n){
      return !n.is_read&&!state.seenIds[n.id];});
    state.items=d.notifications||[];
    state.unread=d.unread_count||0;
    if(d.prefs)state.prefs=d.prefs;
    state.loaded=true;
    state.items.forEach(function(n){state.seenIds[n.id]=1;});
    paintBadges();
    if(state.open)renderPanel();
    if(!state.firstLoad&&fresh.length&&!manual)announce(fresh[0]);
    state.firstLoad=false;
  }catch(_){/* bell stays quiet on auth/network errors */}
  refreshing=false;
}
function announce(n){
  ring();
  if(typeof toast==='function')toast((n.icon||'🔔')+' '+n.title);
  var soundOn=state.prefs.sound&&
    !(window.RT&&RT.sound===false)&&
    localStorage.getItem('sw_sound')!=='0';
  if(soundOn&&typeof rtBeep==='function'){try{rtBeep(false);}catch(_){}}
  if(state.prefs.browser&&'Notification' in window&&
     Notification.permission==='granted'){
    try{var bn=new Notification(n.title,{body:n.body||'',
      tag:'servewisely-notif-'+n.id});
      bn.onclick=function(){window.focus();openItem(n.id);};}catch(_){}
  }
}
async function markRead(id){
  var n=state.items.filter(function(x){return x.id===id;})[0];
  if(n&&!n.is_read){n.is_read=true;
    state.unread=Math.max(0,state.unread-1);paintBadges();
    if(state.open)renderPanel();}
  try{await api('/notifications/read',{method:'POST',
    body:JSON.stringify({id:id})});}catch(_){}
}
async function markAll(){
  state.items.forEach(function(n){n.is_read=true;});
  state.unread=0;paintBadges();renderPanel();
  try{await api('/notifications/read-all',{method:'POST',body:'{}'});
    if(typeof toast==='function')toast('All notifications marked read');
  }catch(e){if(typeof toast==='function')toast(e.message,true);}
}
async function clearRead(){
  state.items=state.items.filter(function(n){return !n.is_read;});
  renderPanel();
  try{await api('/notifications/clear-read',{method:'POST',body:'{}'});}
  catch(e){if(typeof toast==='function')toast(e.message,true);}
}
async function savePref(key,val){
  state.prefs[key]=val;
  if(key==='browser'&&val&&'Notification' in window&&
     Notification.permission==='default'){
    try{await Notification.requestPermission();}catch(_){}
  }
  try{var d=await api('/notifications/prefs',{method:'POST',
    body:JSON.stringify(state.prefs)});
    if(d.prefs)state.prefs=d.prefs;
  }catch(e){if(typeof toast==='function')toast(e.message,true);}
}
function navigate(n){
  var page=n.link_page||'',params=n.link_params||{};
  var map=IS_ADMIN?{billing:'billing',businesses:'businesses',
      conversations:'conversations',inbox:'conversations',
      alerts:'alerts',overview:'overview',customers:'customers'}
    :{billing:'billing',inbox:'inbox',conversations:'inbox',
      alerts:'alerts',overview:'overview',customers:'customers',
      profile:'profile'};
  var target=map[page];
  if(IS_ADMIN&&params.business_id){
    var sel=$('bizFilter');
    if(sel){sel.value=String(params.business_id);
      if(typeof loadAll==='function')loadAll();}
  }
  if(target&&typeof show==='function')show(target);
  if(params.guest&&window.rtAdapter&&rtAdapter.openGuest){
    setTimeout(function(){
      rtAdapter.openGuest(params.business_id||null,params.guest);},350);
  }
}
function openItem(id){
  var n=state.items.filter(function(x){return x.id===id;})[0];
  markRead(id);togglePanel(false);
  if(n)navigate(n);
}

/* Live delivery: attach to the existing RT EventSource (re-attaches on
   reconnect) + 15s poll backup. Audience-filtered client-side too. */
var attachedEs=null;
function attachSse(){
  var es=window.RT&&RT.es;
  if(!es||es===attachedEs)return;
  attachedEs=es;
  es.addEventListener('notification_created',function(e){
    try{
      var evt=JSON.parse(e.data),d=evt.data||{};
      if(d.audience&&d.audience!==AUD)return;
      var n=d.notification;
      if(n&&!state.seenIds[n.id]){
        state.seenIds[n.id]=1;
        state.items.unshift(n);
        if(!n.is_read)state.unread+=1;
        state.loaded=true;paintBadges();
        if(state.open)renderPanel();
        announce(n);
      }else refresh(false);
    }catch(_){refresh(false);}
  });
}
setInterval(function(){
  ensureBells();attachSse();
  var b=$('swVersionBadge');
  if(b&&b.textContent!=='ServeWisely v37 · notifications')
    b.textContent='ServeWisely v37 · notifications';
},900);
setInterval(function(){if(!document.hidden)refresh(false);},15000);
setTimeout(function(){ensureBells();refresh(false);},1200);
document.addEventListener('visibilitychange',function(){
  if(!document.hidden)refresh(false);});
window.__swV37={version:'37.0',refresh:refresh,toggle:togglePanel,
  state:function(){return state;},openItem:openItem};
})();
</script>
"""
ADMIN_HTML = ADMIN_HTML.replace("</body>", V37_OVERLAY + "</body>")
PORTAL_HTML = PORTAL_HTML.replace("</body>", V37_OVERLAY + "</body>")


if __name__ == "__main__":
    init_db()
    print(f"ServeWisely v37 (notification bell) on port {PORT} — webhook /webhook, admin /admin, portal /portal", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
