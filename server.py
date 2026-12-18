#!/usr/bin/env python3
"""Wagdi AI Call Center bridge: Twilio Voice <-> Gemini Live.

Stdlib only. Secrets come from environment variables, never from code:
  GEMINI_API_KEY        server-side key (paid tier for customer data)
  TWILIO_ACCOUNT_SID / TWILIO_AUTH_TOKEN / TWILIO_FROM_NUMBER
  ADMIN_TOKEN           protects the outbound-call endpoint
  PUBLIC_BASE_URL       https://your-domain  (Twilio webhooks + wss stream)

Run:  python3 server.py            (PORT env, default 8080)
Mock: MOCK_GEMINI=1 python3 server.py   # no external calls at all
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import os
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
from pathlib import Path
from xml.sax.saxutils import escape as xml_escape

from audio import gemini_to_twilio, twilio_to_gemini
from wsproto import WebSocket, accept_key, ws_connect

BASE = Path(__file__).resolve().parent
DATA = BASE / "data"
DATA.mkdir(exist_ok=True)
RIYADH = timezone(timedelta(hours=3))

GEMINI_WS = (
    "wss://generativelanguage.googleapis.com/ws/"
    "google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent"
)


@dataclass
class Config:
    gemini_key: str = ""
    gemini_model: str = "gemini-2.5-flash-native-audio-preview-12-2025"
    twilio_sid: str = ""
    twilio_token: str = ""
    twilio_from: str = ""
    admin_token: str = ""
    public_base: str = ""
    company: str = "وجدي AI"
    agent_name: str = "نيل"
    human_number: str = ""
    recording_default: bool = False
    max_call_seconds: int = 600
    max_daily_minutes: int = 120
    mock: bool = False
    port: int = 8080

    @classmethod
    def from_env(cls) -> "Config":
        e = os.environ.get
        return cls(
            gemini_key=e("GEMINI_API_KEY", ""),
            gemini_model=e("GEMINI_LIVE_MODEL", cls.gemini_model),
            twilio_sid=e("TWILIO_ACCOUNT_SID", ""),
            twilio_token=e("TWILIO_AUTH_TOKEN", ""),
            twilio_from=e("TWILIO_FROM_NUMBER", ""),
            admin_token=e("ADMIN_TOKEN", ""),
            # PUBLIC_BASE_URL overrides; on Render the platform injects
            # RENDER_EXTERNAL_URL, so no manual copy step is needed there.
            public_base=(e("PUBLIC_BASE_URL", "") or e("RENDER_EXTERNAL_URL", "")).rstrip("/"),
            company=e("COMPANY_NAME", cls.company),
            agent_name=e("AGENT_NAME", cls.agent_name),
            human_number=e("HUMAN_TRANSFER_NUMBER", ""),
            recording_default=e("RECORDING_ENABLED", "0") == "1",
            max_call_seconds=int(e("MAX_CALL_SECONDS", "600")),
            max_daily_minutes=int(e("MAX_DAILY_CALL_MINUTES", "120")),
            mock=e("MOCK_GEMINI", "0") == "1",
            port=int(e("PORT", "8080")),
        )


AGENTS = {
    "support": "وكيل خدمة عملاء: يجاوب عن الخدمات والأسعار المعلنة فقط، يتابع الطلبات، ويحوّل لبشري عند الشكوى أو طلب العميل.",
    "sales": "وكيل مبيعات: يعرّف بالخدمة باختصار، يسأل عن الحاجة، يقترح موعد مكالمة أو عرضاً، ولا يضغط ولا يعد بخصم غير معلن.",
    "appointments": "وكيل حجوزات: يجمع الاسم والخدمة والوقت المفضل ويؤكد الموعد بأداة الحجز.",
    "contractors": "وكيل شركات ومقاولات: يستقبل طلبات عروض الأسعار والمتابعة، يجمع نطاق العمل والموقع والمدة، ويحجز معاينة.",
}


def system_instruction(cfg: Config, agent: str, recording_consent: bool, purpose: str = "") -> str:
    role = AGENTS.get(agent, AGENTS["support"])
    rec = (
        "وافق العميل على التسجيل؛ اشكره واذكر أن المكالمة مسجلة لتحسين الخدمة."
        if recording_consent
        else "لم يوافق العميل على التسجيل؛ لا تسجّل ولا تلمّح للتسجيل."
    )
    return f"""أنت «{cfg.agent_name}»، {role} تعمل لصالح {cfg.company}.
- أول جملة دائماً إفصاح واضح: «معاك {cfg.agent_name}، وكيل ذكاء اصطناعي من {cfg.company}» ثم سبب المكالمة، واسأل إن كان الوقت مناسباً للاستمرار.
- {rec}
- تكلم بعربية واضحة بلمسة سودانية خفيفة (زي: أهلاً بيك، تمام، حاضر)، جمل قصيرة، سؤال واحد في كل مرة، ولا تقاطع العميل.
- لا تطلب أبداً كلمة مرور أو رمز تحقق أو بيانات بطاقة أو تحويل مال داخل المكالمة.
- لا تخترع أسعاراً أو مواعيد أو وعوداً؛ إن لم تعرف قل سأتحقق وأحوّل لبشري أو أحجز متابعة.
- عند طلب بشري أو غضب أو شكوى: اعتذر واستخدم أداة transfer_to_human فوراً.
- عند الاتفاق على موعد: استخدم book_appointment بالاسم والخدمة والوقت كما قالها العميل حرفياً.
- في نهاية المكالمة لخّص ما اتفقتما عليه واستخدم end_call_with_summary.
{f'- هدف هذه المكالمة: {purpose}' if purpose else ''}"""


TOOLS = [{
    "functionDeclarations": [
        {
            "name": "transfer_to_human",
            "description": "حوّل المكالمة لموظف بشري فوراً عند طلب العميل أو الشكوى أو تعذر المساعدة.",
            "parameters": {"type": "OBJECT", "properties": {
                "reason": {"type": "STRING", "description": "سبب التحويل باختصار"}},
                "required": ["reason"]},
        },
        {
            "name": "book_appointment",
            "description": "احجز موعداً بعد تأكيد العميل الاسم والخدمة والوقت.",
            "parameters": {"type": "OBJECT", "properties": {
                "customer_name": {"type": "STRING"},
                "service": {"type": "STRING"},
                "when_text": {"type": "STRING", "description": "الوقت كما قاله العميل حرفياً"},
                "phone": {"type": "STRING"}},
                "required": ["customer_name", "service", "when_text"]},
        },
        {
            "name": "end_call_with_summary",
            "description": "اختم المكالمة بملخص ونتيجة واضحة.",
            "parameters": {"type": "OBJECT", "properties": {
                "summary": {"type": "STRING"},
                "outcome": {"type": "STRING", "description": "مثل: موعد، متابعة، رفض، لا رد لاحقاً"}},
                "required": ["summary"]},
        },
    ]
}]


def gemini_setup(cfg: Config, agent: str, recording_consent: bool, purpose: str = "") -> dict:
    return {"setup": {
        "model": f"models/{cfg.gemini_model}",
        "generationConfig": {
            "responseModalities": ["AUDIO"],
            "speechConfig": {"voiceConfig": {"prebuiltVoiceConfig": {"voiceName": "Kore"}}},
        },
        "systemInstruction": {"parts": [{"text": system_instruction(cfg, agent, recording_consent, purpose)}]},
        "tools": TOOLS,
        "inputAudioTranscription": {},
        "outputAudioTranscription": {},
        "realtimeInputConfig": {"automaticActivityDetection": {"disabled": False}},
    }}


# ---------------------------------------------------------------- storage
def mask_phone(p: str) -> str:
    p = (p or "").strip()
    return (p[:4] + "…" + p[-2:]) if len(p) > 6 else "…"


def log_event(kind: str, payload: dict) -> None:
    rec = {"ts": datetime.now(timezone.utc).isoformat(), "kind": kind, **payload}
    with open(DATA / "calls.jsonl", "a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")


def usage_today() -> float:
    path = DATA / "usage.json"
    today = datetime.now(RIYADH).date().isoformat()
    try:
        data = json.loads(path.read_text())
    except Exception:
        data = {}
    return float(data.get(today, 0.0))


def add_usage(minutes: float) -> None:
    path = DATA / "usage.json"
    today = datetime.now(RIYADH).date().isoformat()
    try:
        data = json.loads(path.read_text())
    except Exception:
        data = {}
    data = {today: float(data.get(today, 0.0)) + minutes}
    path.write_text(json.dumps(data))


@dataclass
class CallState:
    call_sid: str
    agent: str = "support"
    purpose: str = ""
    recording_consent: bool = False
    transfer_reason: str = ""
    summary: str = ""
    outcome: str = ""
    appointment: dict = field(default_factory=dict)
    transcript: list = field(default_factory=list)
    started: float = field(default_factory=time.time)


CALLS: dict[str, CallState] = {}


def apply_tool(state: CallState, name: str, args: dict) -> dict:
    """Execute a Gemini tool call against local state. Pure + testable."""
    if name == "transfer_to_human":
        state.transfer_reason = str(args.get("reason", "طلب العميل"))
        log_event("transfer", {"call": state.call_sid, "reason": state.transfer_reason})
        return {"status": "transferring", "message": "جارٍ التحويل لموظف بشري"}
    if name == "book_appointment":
        state.appointment = {
            "customer_name": str(args.get("customer_name", "")),
            "service": str(args.get("service", "")),
            "when_text": str(args.get("when_text", "")),
            "phone_masked": mask_phone(str(args.get("phone", ""))),
            "call": state.call_sid,
            "status": "بانتظار تأكيد بشري",
        }
        log_event("appointment", state.appointment)
        return {"status": "booked_pending_confirmation", "appointment": state.appointment}
    if name == "end_call_with_summary":
        state.summary = str(args.get("summary", ""))
        state.outcome = str(args.get("outcome", ""))
        log_event("summary", {"call": state.call_sid, "summary": state.summary, "outcome": state.outcome})
        return {"status": "ended"}
    return {"status": "unknown_tool", "name": name}


# ---------------------------------------------------------------- Twilio
def twilio_signature_valid(token: str, url: str, params: dict, signature: str) -> bool:
    if not token:
        return False
    data = url + "".join(k + params[k] for k in sorted(params))
    digest = hmac.new(token.encode(), data.encode(), hashlib.sha1).digest()
    expected = base64.b64encode(digest).decode()
    return hmac.compare_digest(expected, signature or "")


def twiml(body: str) -> bytes:
    return f'<?xml version="1.0" encoding="UTF-8"?><Response>{body}</Response>'.encode()


def consent_twiml(cfg: Config, agent: str, purpose: str = "") -> bytes:
    action = f"{cfg.public_base}/twilio/consent?agent={urllib.parse.quote(agent)}"
    if purpose:
        action += f"&purpose={urllib.parse.quote(purpose)}"
    say = (f"أهلاً بيك، معاك {cfg.agent_name} وكيل ذكاء اصطناعي من {cfg.company}. "
           "لتحسين الخدمة ممكن نسجل المكالمة. اضغط واحد للموافقة على التسجيل، "
           "أو اثنين للمتابعة دون تسجيل، أو صفر للتحويل لموظف بشري.")
    return twiml(
        f'<Gather numDigits="1" action="{xml_escape(action)}" method="POST" timeout="6">'
        f'<Say language="ar-SA">{xml_escape(say)}</Say></Gather>'
        f'<Redirect method="POST">{xml_escape(action)}&amp;Digits=2</Redirect>'
    )


def stream_twiml(cfg: Config, agent: str, recording_consent: bool, purpose: str = "") -> bytes:
    ws_url = cfg.public_base.replace("https://", "wss://").replace("http://", "ws://") + "/twilio/media-stream"
    rec = ""
    if recording_consent:
        rec = (f'<Start><Recording recordingStatusCallback="{xml_escape(cfg.public_base)}/twilio/recording-status" '
               f'recordingStatusCallbackMethod="POST"/></Start>')
    params = (
        f'<Parameter name="agent" value="{xml_escape(agent)}"/>'
        f'<Parameter name="recordingConsent" value="{"1" if recording_consent else "0"}"/>'
        f'<Parameter name="purpose" value="{xml_escape(purpose)}"/>'
    )
    action = f"{xml_escape(cfg.public_base)}/twilio/stream-action"
    return twiml(f'{rec}<Connect action="{action}"><Stream url="{xml_escape(ws_url)}">{params}</Stream></Connect>')


def quiet_hours_marketing(now: datetime | None = None, ramadan: bool = False) -> bool:
    """Saudi marketing-call blackout: 22:00-09:00 (Ramadan 01:00-12:00)."""
    now = now or datetime.now(RIYADH)
    h = now.hour
    return (1 <= h < 12) if ramadan else (h >= 22 or h < 9)


def create_outbound_call(cfg: Config, to: str, agent: str, purpose: str,
                         consent_attested: bool, marketing: bool = False,
                         opener=None) -> dict:
    """Create a Twilio outbound call. Guards first; no call without consent."""
    if not consent_attested:
        return {"ok": False, "error": "يلزم إثبات موافقة العميل الصريحة قبل أي مكالمة صادرة"}
    if marketing and quiet_hours_marketing(ramadan=os.environ.get("RAMADAN") == "1"):
        return {"ok": False, "error": "وقت محظور للمكالمات الدعائية في السعودية"}
    if usage_today() >= cfg.max_daily_minutes:
        return {"ok": False, "error": "بلغت حد الدقائق اليومي المضبوط للصرف"}
    if not (cfg.twilio_sid and cfg.twilio_token and cfg.twilio_from and cfg.public_base):
        return {"ok": False, "error": "حساب Twilio أو الرقم أو PUBLIC_BASE_URL غير مضبوط بعد"}
    url = f"https://api.twilio.com/2010-04-01/Accounts/{cfg.twilio_sid}/Calls.json"
    voice_url = (f"{cfg.public_base}/twilio/voice?agent={urllib.parse.quote(agent)}"
                 f"&purpose={urllib.parse.quote(purpose)}")
    body = urllib.parse.urlencode({
        "To": to, "From": cfg.twilio_from, "Url": voice_url,
        "StatusCallback": f"{cfg.public_base}/twilio/status",
        "StatusCallbackEvent": "completed",
        "TimeLimit": str(cfg.max_call_seconds),
    }).encode()
    req = urllib.request.Request(url, data=body, method="POST")
    auth = base64.b64encode(f"{cfg.twilio_sid}:{cfg.twilio_token}".encode()).decode()
    req.add_header("Authorization", f"Basic {auth}")
    req.add_header("Content-Type", "application/x-www-form-urlencoded")
    open_fn = opener or (lambda r: urllib.request.urlopen(r, timeout=20))
    with open_fn(req) as resp:
        data = json.loads(resp.read().decode())
    log_event("outbound_created", {"call": data.get("sid"), "to": mask_phone(to), "agent": agent})
    return {"ok": True, "call_sid": data.get("sid"), "status": data.get("status")}


# ---------------------------------------------------------------- Gemini session
class GeminiSession:
    def __init__(self, cfg: Config, state: CallState, twilio_ws: WebSocket, stream_sid: str):
        self.cfg, self.state, self.twilio_ws, self.stream_sid = cfg, state, twilio_ws, stream_sid
        self.ws: WebSocket | None = None
        self.ready = asyncio.Event()
        self.done = asyncio.Event()

    async def connect(self) -> None:
        if self.cfg.mock:
            self.ready.set()
            return
        if not self.cfg.gemini_key:
            raise RuntimeError("GEMINI_API_KEY غير مضبوط على الخادم")
        self.ws = await ws_connect(GEMINI_WS, headers={"x-goog-api-key": self.cfg.gemini_key})
        await self.ws.send(json.dumps(gemini_setup(
            self.cfg, self.state.agent, self.state.recording_consent, self.state.purpose),
            ensure_ascii=False))

    async def send_audio(self, mulaw_8k: bytes) -> None:
        if self.cfg.mock or not self.ws:
            return
        pcm = twilio_to_gemini(mulaw_8k)
        await self.ws.send(json.dumps({"realtimeInput": {"audio": {
            "data": base64.b64encode(pcm).decode(), "mimeType": "audio/pcm;rate=16000"}}}))

    async def greet(self) -> None:
        if self.cfg.mock or not self.ws:
            return
        await self.ready.wait()
        await self.ws.send(json.dumps({"realtimeInput": {"text":
            "ابدأ المكالمة الآن بالإفصاح والتحية كما في تعليماتك."}}, ensure_ascii=False))

    async def _to_twilio_audio(self, pcm24: bytes) -> None:
        mulaw = gemini_to_twilio(pcm24)
        await self.twilio_ws.send(json.dumps({
            "event": "media", "streamSid": self.stream_sid,
            "media": {"payload": base64.b64encode(mulaw).decode()}}))

    async def pump(self) -> None:
        if self.cfg.mock:
            # Local simulation: no speech synthesis; marks + transcript only.
            await self.twilio_ws.send(json.dumps({
                "event": "mark", "streamSid": self.stream_sid,
                "mark": {"name": "mock-greeting"}}))
            self.state.transcript.append({"role": "agent", "text": "[محاكاة محلية] إفصاح وتحية"})
            return
        assert self.ws
        try:
            async for raw in self.ws:
                msg = json.loads(raw) if isinstance(raw, str) else {}
                if "setupComplete" in msg:
                    self.ready.set()
                    continue
                content = msg.get("serverContent") or {}
                if content.get("interrupted"):
                    await self.twilio_ws.send(json.dumps(
                        {"event": "clear", "streamSid": self.stream_sid}))
                for part in (content.get("modelTurn") or {}).get("parts", []):
                    inline = part.get("inlineData") or {}
                    if inline.get("data"):
                        await self._to_twilio_audio(base64.b64decode(inline["data"]))
                for key, role in (("inputTranscription", "customer"),
                                  ("outputTranscription", "agent")):
                    text = (content.get(key) or {}).get("text")
                    if text:
                        self.state.transcript.append({"role": role, "text": text})
                tool_call = msg.get("toolCall") or {}
                responses = []
                for fc in tool_call.get("functionCalls", []):
                    result = apply_tool(self.state, fc.get("name", ""), fc.get("args") or {})
                    responses.append({"id": fc.get("id"), "name": fc.get("name"), "response": result})
                if responses:
                    await self.ws.send(json.dumps(
                        {"toolResponse": {"functionResponses": responses}}, ensure_ascii=False))
                    if self.state.transfer_reason or self.state.summary:
                        await asyncio.sleep(1.5)  # let the agent say goodbye/transfer line
                        break
        finally:
            self.done.set()


async def handle_media_stream(cfg: Config, ws: WebSocket) -> None:
    state: CallState | None = None
    session: GeminiSession | None = None
    pump_task: asyncio.Task | None = None
    deadline = time.time() + cfg.max_call_seconds
    try:
        async for raw in ws:
            if time.time() > deadline:
                break
            msg = json.loads(raw) if isinstance(raw, str) else {}
            event = msg.get("event")
            if event == "start":
                start = msg.get("start") or {}
                params = start.get("customParameters") or {}
                state = CallState(
                    call_sid=start.get("callSid", "unknown"),
                    agent=params.get("agent", "support"),
                    purpose=params.get("purpose", ""),
                    recording_consent=params.get("recordingConsent") == "1",
                )
                CALLS[state.call_sid] = state
                session = GeminiSession(cfg, state, ws, start.get("streamSid", ""))
                await session.connect()
                pump_task = asyncio.create_task(session.pump())
                asyncio.create_task(session.greet())
                log_event("stream_start", {"call": state.call_sid, "agent": state.agent,
                                           "recording_consent": state.recording_consent})
            elif event == "media" and session:
                payload = (msg.get("media") or {}).get("payload", "")
                if payload:
                    await session.send_audio(base64.b64decode(payload))
            elif event == "dtmf" and state:
                digit = (msg.get("dtmf") or {}).get("digit")
                if digit == "0":
                    apply_tool(state, "transfer_to_human", {"reason": "ضغط العميل صفر"})
                    break
            elif event == "stop":
                break
            if state and (state.transfer_reason or state.summary):
                break
    except (asyncio.IncompleteReadError, ConnectionError, json.JSONDecodeError) as exc:
        log_event("stream_error", {"error": type(exc).__name__})
    finally:
        if pump_task:
            pump_task.cancel()
        if session and session.ws:
            await session.ws.close()
        if state:
            minutes = max(0.1, (time.time() - state.started) / 60)
            add_usage(minutes)
            log_event("stream_end", {"call": state.call_sid, "minutes": round(minutes, 2),
                                     "transfer": bool(state.transfer_reason),
                                     "summary": state.summary, "outcome": state.outcome,
                                     "transcript_turns": len(state.transcript)})
        await ws.close()


# ---------------------------------------------------------------- HTTP layer
async def read_request(reader: asyncio.StreamReader):
    head = await reader.readuntil(b"\r\n\r\n")
    lines = head.decode("latin1").split("\r\n")
    method, target, _ = lines[0].split(" ", 2)
    headers = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()
    body = b""
    length = int(headers.get("content-length", "0") or 0)
    if length:
        body = await reader.readexactly(length)
    return method, target, headers, body


def http_response(writer, status: int, body: bytes, content_type: str = "application/json"):
    reason = {200: "OK", 400: "Bad Request", 401: "Unauthorized", 403: "Forbidden",
              404: "Not Found", 503: "Service Unavailable"}.get(status, "OK")
    writer.write((f"HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}; charset=utf-8\r\n"
                  f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n").encode() + body)


async def handle_client(cfg: Config, reader, writer):
    try:
        method, target, headers, body = await read_request(reader)
        parsed = urllib.parse.urlparse(target)
        path, query = parsed.path, dict(urllib.parse.parse_qsl(parsed.query))
        form = dict(urllib.parse.parse_qsl(body.decode())) if body else {}

        if headers.get("upgrade", "").lower() == "websocket" and path == "/twilio/media-stream":
            if cfg.twilio_token and not cfg.mock:
                url = cfg.public_base.replace("https://", "wss://") + path
                if not twilio_signature_valid(cfg.twilio_token, url, {},
                                              headers.get("x-twilio-signature", "")):
                    http_response(writer, 403, b'{"error":"bad signature"}')
                    await writer.drain(); writer.close(); return
            key = headers.get("sec-websocket-key", "")
            writer.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                          "Connection: Upgrade\r\n"
                          f"Sec-WebSocket-Accept: {accept_key(key)}\r\n\r\n").encode())
            await writer.drain()
            await handle_media_stream(cfg, WebSocket(reader, writer))
            return

        def json_out(status, obj):
            http_response(writer, status, json.dumps(obj, ensure_ascii=False).encode())

        if path == "/health":
            json_out(200, {
                "ok": True, "mock": cfg.mock,
                "gemini_configured": bool(cfg.gemini_key),
                "twilio_configured": bool(cfg.twilio_sid and cfg.twilio_token and cfg.twilio_from),
                "public_base_configured": bool(cfg.public_base),
                "agents": list(AGENTS),
                "usage_minutes_today": round(usage_today(), 2),
                "max_daily_minutes": cfg.max_daily_minutes,
            })
        elif path == "/twilio/voice" and method == "POST":
            json_body = None
            http_response(writer, 200, consent_twiml(cfg, query.get("agent", "support"),
                                                     query.get("purpose", "")), "text/xml")
        elif path == "/twilio/consent" and method == "POST":
            digit = form.get("Digits") or query.get("Digits", "2")
            agent, purpose = query.get("agent", "support"), query.get("purpose", "")
            if digit == "0":
                if cfg.human_number:
                    http_response(writer, 200, twiml(
                        f'<Say language="ar-SA">حاضر، نحوّلك لموظف بشري.</Say>'
                        f'<Dial>{xml_escape(cfg.human_number)}</Dial>'), "text/xml")
                else:
                    http_response(writer, 200, twiml(
                        '<Say language="ar-SA">عذراً، التحويل البشري غير مفعّل بعد. سنعاود الاتصال بك.</Say><Hangup/>'),
                        "text/xml")
            else:
                http_response(writer, 200, stream_twiml(cfg, agent, digit == "1", purpose), "text/xml")
        elif path == "/twilio/stream-action" and method == "POST":
            state = CALLS.get(form.get("CallSid", ""))
            if state and state.transfer_reason and cfg.human_number:
                http_response(writer, 200, twiml(
                    f'<Say language="ar-SA">لحظة واحدة، نحوّلك لموظف بشري.</Say>'
                    f'<Dial>{xml_escape(cfg.human_number)}</Dial>'), "text/xml")
            else:
                http_response(writer, 200, twiml(
                    '<Say language="ar-SA">شكراً لاتصالك، مع السلامة.</Say><Hangup/>'), "text/xml")
        elif path in ("/twilio/status", "/twilio/recording-status") and method == "POST":
            log_event(path.rsplit("/", 1)[-1], {
                "call": form.get("CallSid"), "status": form.get("CallStatus") or form.get("RecordingStatus"),
                "recording_sid": form.get("RecordingSid"), "duration": form.get("CallDuration")})
            json_out(200, {"ok": True})
        elif path == "/calls/outbound" and method == "POST":
            if not cfg.admin_token:
                json_out(503, {"ok": False, "error": "ADMIN_TOKEN غير مضبوط؛ الاتصال الصادر مقفل"})
            elif not hmac.compare_digest(headers.get("authorization", ""), f"Bearer {cfg.admin_token}"):
                json_out(401, {"ok": False, "error": "غير مصرح"})
            else:
                payload = json.loads(body or b"{}")
                result = create_outbound_call(
                    cfg, str(payload.get("to", "")), str(payload.get("agent", "support")),
                    str(payload.get("purpose", "")), bool(payload.get("consent_attested")),
                    bool(payload.get("marketing")))
                json_out(200 if result["ok"] else 400, result)
        elif path == "/simulate" and method == "POST":
            # Local text simulation of agent tools; no telephony, no model call.
            payload = json.loads(body or b"{}")
            state = CallState(call_sid="simulate", agent=str(payload.get("agent", "support")))
            text = str(payload.get("text", ""))
            if "بشري" in text or "موظف" in text:
                result = apply_tool(state, "transfer_to_human", {"reason": "طلب العميل في المحاكاة"})
            elif "موعد" in text or "احجز" in text:
                result = apply_tool(state, "book_appointment", {
                    "customer_name": payload.get("name", "عميل تجريبي"),
                    "service": payload.get("service", "استشارة"),
                    "when_text": payload.get("when", "بكرة الصباح")})
            else:
                result = {"status": "reply", "text": f"أهلاً بيك، معاك {cfg.agent_name} وكيل ذكاء اصطناعي من {cfg.company}. كيف أقدر أساعدك؟"}
            json_out(200, {"ok": True, "simulation": True, "result": result})
        else:
            json_out(404, {"ok": False, "error": "not found"})
        await writer.drain()
    except (asyncio.IncompleteReadError, ConnectionError, ValueError, json.JSONDecodeError):
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def main():
    cfg = Config.from_env()
    server = await asyncio.start_server(lambda r, w: handle_client(cfg, r, w), "0.0.0.0", cfg.port)
    print(f"call-center bridge on :{cfg.port} mock={cfg.mock} "
          f"gemini={'set' if cfg.gemini_key else 'missing'} "
          f"twilio={'set' if cfg.twilio_sid else 'missing'}")
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
