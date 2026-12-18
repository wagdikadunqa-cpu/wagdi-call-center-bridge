"""Local tests: no accounts, no spend, no real calls, no external network."""
import asyncio
import base64
import hashlib
import hmac
import json
import math
import os
import struct
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from audio import gemini_to_twilio, mulaw_to_pcm16, pcm16_to_mulaw, twilio_to_gemini
from server import (Config, CallState, apply_tool, consent_twiml, create_outbound_call,
                    gemini_setup, quiet_hours_marketing, stream_twiml,
                    system_instruction, twilio_signature_valid, RIYADH)
from wsproto import OP_TEXT, WebSocket, accept_key, encode_frame

CFG = Config(public_base="https://example.test", human_number="+966500000001")


def test_public_base_falls_back_to_render_url():
    old = {k: os.environ.get(k) for k in ("PUBLIC_BASE_URL", "RENDER_EXTERNAL_URL")}
    try:
        os.environ.pop("PUBLIC_BASE_URL", None)
        os.environ["RENDER_EXTERNAL_URL"] = "https://wagdi-call-center-bridge-5g9u.onrender.com/"
        assert Config.from_env().public_base == "https://wagdi-call-center-bridge-5g9u.onrender.com"
        os.environ["PUBLIC_BASE_URL"] = "https://calls.example.test/"
        assert Config.from_env().public_base == "https://calls.example.test"
    finally:
        for k, v in old.items():
            os.environ.pop(k, None) if v is None else os.environ.__setitem__(k, v)


def test_mulaw_roundtrip_and_rates():
    tone = b"".join(struct.pack("<h", int(12000 * math.sin(i / 8))) for i in range(800))
    mulaw = pcm16_to_mulaw(tone)
    assert len(mulaw) == 800
    back = mulaw_to_pcm16(mulaw)
    assert len(back) == 1600
    assert len(twilio_to_gemini(mulaw)) == 3200          # 8k -> 16k PCM16
    assert len(gemini_to_twilio(b"\x00\x10" * 2400)) == 800  # 24k PCM16 -> 8k mulaw


def test_consent_and_stream_twiml():
    consent = consent_twiml(CFG, "support").decode()
    assert "وكيل ذكاء اصطناعي" in consent and "<Gather" in consent and "صفر" in consent
    with_rec = stream_twiml(CFG, "sales", True, "متابعة عرض").decode()
    assert "<Connect" in with_rec and "wss://example.test/twilio/media-stream" in with_rec
    assert "<Recording" in with_rec and 'recordingConsent" value="1"' in with_rec
    without = stream_twiml(CFG, "sales", False).decode()
    assert "<Recording" not in without


def test_system_instruction_disclosure_and_safety():
    text = system_instruction(CFG, "contractors", False, "عرض سعر")
    assert "وكيل ذكاء اصطناعي" in text and "لا تطلب أبداً كلمة مرور" in text
    assert "لم يوافق العميل على التسجيل" in text and "سودانية" in text


def test_gemini_setup_shape_no_key():
    setup = gemini_setup(CFG, "support", True)
    assert setup["setup"]["generationConfig"]["responseModalities"] == ["AUDIO"]
    names = [d["name"] for d in setup["setup"]["tools"][0]["functionDeclarations"]]
    assert names == ["transfer_to_human", "book_appointment", "end_call_with_summary"]
    assert "key" not in json.dumps(setup).lower()


def test_tools_transfer_appointment_summary():
    state = CallState(call_sid="CA-test")
    assert apply_tool(state, "book_appointment", {
        "customer_name": "عميل", "service": "معاينة", "when_text": "بكرة ٩",
        "phone": "+966512345678"})["status"] == "booked_pending_confirmation"
    assert state.appointment["phone_masked"] == "+966…78"
    assert apply_tool(state, "transfer_to_human", {"reason": "شكوى"})["status"] == "transferring"
    assert state.transfer_reason == "شكوى"
    apply_tool(state, "end_call_with_summary", {"summary": "اتفقنا", "outcome": "موعد"})
    assert state.summary == "اتفقنا"


def test_twilio_signature():
    token, url, params = "test-token", "https://example.test/twilio/voice", {"CallSid": "CA1", "From": "+1"}
    data = url + "".join(k + params[k] for k in sorted(params))
    sig = base64.b64encode(hmac.new(token.encode(), data.encode(), hashlib.sha1).digest()).decode()
    assert twilio_signature_valid(token, url, params, sig)
    assert not twilio_signature_valid(token, url, params, "bogus")
    assert not twilio_signature_valid("", url, params, sig)


def test_quiet_hours():
    assert quiet_hours_marketing(datetime(2026, 12, 18, 23, tzinfo=RIYADH))
    assert quiet_hours_marketing(datetime(2026, 12, 18, 3, tzinfo=RIYADH))
    assert not quiet_hours_marketing(datetime(2026, 12, 18, 11, tzinfo=RIYADH))
    assert quiet_hours_marketing(datetime(2026, 3, 1, 5, tzinfo=RIYADH), ramadan=True)


def test_outbound_guards_and_mock_create():
    assert not create_outbound_call(CFG, "+9665", "support", "x", False)["ok"]
    bare = Config(public_base="https://example.test")
    assert not create_outbound_call(bare, "+9665", "support", "x", True)["ok"]

    class Resp:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def read(self): return json.dumps({"sid": "CA-mock", "status": "queued"}).encode()

    full = Config(public_base="https://example.test", twilio_sid="AC-test",
                  twilio_token="tok", twilio_from="+10000000000", max_daily_minutes=10**6)
    seen = {}
    def opener(req):
        seen["url"] = req.full_url
        seen["auth"] = req.headers.get("Authorization", "")
        return Resp()
    result = create_outbound_call(full, "+966512345678", "sales", "متابعة", True, opener=opener)
    assert result == {"ok": True, "call_sid": "CA-mock", "status": "queued"}
    assert "api.twilio.com" in seen["url"] and seen["auth"].startswith("Basic ")


def test_ws_frame_codec_and_accept_key():
    assert accept_key("dGhlIHNhbXBsZSBub25jZQ==") == "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
    frame = encode_frame(b"hello", OP_TEXT, mask=True)
    assert frame[0] == 0x81 and frame[1] & 0x80 and len(frame) == 2 + 4 + 5


def test_ws_echo_over_localhost():
    async def run():
        async def handler(reader, writer):
            head = await reader.readuntil(b"\r\n\r\n")
            key = [l.split(":", 1)[1].strip() for l in head.decode().split("\r\n")
                   if l.lower().startswith("sec-websocket-key")][0]
            writer.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                          "Connection: Upgrade\r\n"
                          f"Sec-WebSocket-Accept: {accept_key(key)}\r\n\r\n").encode())
            await writer.drain()
            ws = WebSocket(reader, writer)
            msg = await ws.recv()
            await ws.send("echo:" + msg)
            await ws.close()
        server = await asyncio.start_server(handler, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        from wsproto import ws_connect
        client = await ws_connect(f"ws://127.0.0.1:{port}/twilio/media-stream")
        await client.send(json.dumps({"event": "start"}))
        reply = await client.recv()
        await client.close()
        server.close()
        return reply
    assert asyncio.run(run()) == 'echo:{"event": "start"}'
