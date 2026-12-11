#!/usr/bin/env python3
"""ServeWisely WhatsApp webhook server (free-test ready).

Flow: guest WhatsApp message -> Meta webhook -> real AI (Groq) reply +
bad-review risk -> auto-reply to guest -> auto manager alert if risk >= 60.

Environment (set in hosting / secure storage, never commit values):
  WHATSAPP_TOKEN     Meta access token (temporary for test, permanent later)
  PHONE_NUMBER_ID    From Meta app WhatsApp > API Setup
  VERIFY_TOKEN       Any string we choose; same value entered in Meta webhook config
  GROQ_API_KEY       Groq key for the AI model
  MANAGER_NUMBER     Default 971562324669
  PORT               Default 8080

Run: python3 server.py   (stdlib only, no dependencies)
Webhook URL to give Meta: https://<your-host>/webhook
"""
import json
import os
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urlparse, parse_qs

WHATSAPP_TOKEN = os.environ.get("WHATSAPP_TOKEN", "")
PHONE_NUMBER_ID = os.environ.get("PHONE_NUMBER_ID", "")
VERIFY_TOKEN = os.environ.get("VERIFY_TOKEN", "servewisely-test")
GROQ_API_KEY = os.environ.get("GROQ_API_KEY", "")
MANAGER_NUMBER = os.environ.get("MANAGER_NUMBER", "971562324669")
PORT = int(os.environ.get("PORT", "8080"))

SYSTEM = """You are ServeWisely AI, the WhatsApp assistant of a restaurant in Dubai.
Reply like a real, warm human staff member: short, natural, in English.
Understand the whole message. Complaint: apologise first, ask which dish, offer to fix,
never ask about booking. Angry/abusive: calm apology, manager informed, never repeat
profanity. Booking: collect guests, day, time, name step by step.
Menu: biryani AED 45, butter chicken AED 52, grilled platter AED 89, juice AED 18,
kunafa AED 28. Delivery AED 10, free above AED 100. Hours 11am-11pm, Al Barsha Dubai.
Keep replies under 60 words. One question at a time.
Respond ONLY with JSON:
{"reply": "...", "risk": 0-100, "issue": "guest's exact issue or 'No issue'",
 "alert_manager": true/false}
Risk: happy/booking 5-20, question 10-30, mild complaint 40-60,
strong complaint 65-85, angry/review threat 85-98."""

history = {}  # guest number -> list of messages (demo-grade memory)

USE_SURROGATE = os.environ.get("USE_SURROGATE") == "1"
if USE_SURROGATE:
    import sys
    sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
    from dynamic_credentials import add_surrogate_to_request


def ai_reply(guest_number: str, text: str) -> dict:
    msgs = [{"role": "system", "content": SYSTEM}]
    msgs += history.get(guest_number, [])[-12:]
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
            "User-Agent": "ServeWisely/1.0",
        },
        method="POST",
    )
    if USE_SURROGATE:
        add_surrogate_to_request(req, "custom.groq", allowed_hosts=["api.groq.com"])
    with urllib.request.urlopen(req, timeout=60) as resp:
        data = json.loads(resp.read())
    result = json.loads(data["choices"][0]["message"]["content"])
    history.setdefault(guest_number, []).append({"role": "user", "content": text})
    history[guest_number].append({"role": "assistant", "content": result.get("reply", "")})
    return result


def send_whatsapp(to: str, text: str) -> None:
    body = {
        "messaging_product": "whatsapp",
        "to": to,
        "type": "text",
        "text": {"body": text},
    }
    req = urllib.request.Request(
        f"https://graph.facebook.com/v21.0/{PHONE_NUMBER_ID}/messages",
        data=json.dumps(body).encode(),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {WHATSAPP_TOKEN}",
            "User-Agent": "ServeWisely/1.0",
        },
        method="POST",
    )
    if USE_SURROGATE:
        add_surrogate_to_request(req, "custom.whatsapp", allowed_hosts=["graph.facebook.com"])
    with urllib.request.urlopen(req, timeout=30) as resp:
        resp.read()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        print("HTTP", fmt % args, flush=True)

    def do_GET(self):
        # Meta webhook verification handshake
        q = parse_qs(urlparse(self.path).query)
        if q.get("hub.mode", [""])[0] == "subscribe" and q.get("hub.verify_token", [""])[0] == VERIFY_TOKEN:
            challenge = q.get("hub.challenge", [""])[0]
            self.send_response(200)
            self.end_headers()
            self.wfile.write(challenge.encode())
        else:
            self.send_response(403)
            self.end_headers()

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        payload = json.loads(self.rfile.read(length) or b"{}")
        print("WEBHOOK RECEIVED", json.dumps(payload)[:500], flush=True)
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"EVENT_RECEIVED")
        try:
            value = payload["entry"][0]["changes"][0]["value"]
            for msg in value.get("messages", []):
                guest = msg["from"]
                text = msg.get("text", {}).get("body", "")
                if not text:
                    continue
                result = ai_reply(guest, text)
                print("AI RESULT", result, flush=True)
                send_whatsapp(guest, result.get("reply", "Thank you for your message."))
                print("REPLY SENT to", guest, flush=True)
                risk = int(result.get("risk", 0))
                if result.get("alert_manager") or risk >= 60:
                    alert = (
                        f"⚠️ ServeWisely Radar Alert\n"
                        f"Bad-review risk: {risk}%\n"
                        f"Guest issue: {result.get('issue', 'Not specified')}\n"
                        f"Guest said: \"{text}\"\n"
                        f"Guest number: +{guest}\n"
                        f"AI already replied. Please follow up now."
                    )
                    send_whatsapp(MANAGER_NUMBER, alert)
        except Exception as exc:  # keep webhook alive; log for debugging
            print("WEBHOOK ERROR:", repr(exc), flush=True)


if __name__ == "__main__":
    print(f"ServeWisely WhatsApp server on port {PORT}, webhook path /webhook")
    HTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
