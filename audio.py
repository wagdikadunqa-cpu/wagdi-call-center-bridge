"""G.711 mu-law <-> PCM16 conversion and simple resampling (stdlib only).

Twilio Media Streams: audio/x-mulaw, 8000 Hz, mono, base64 payloads.
Gemini Live: PCM16 little-endian mono in (16 kHz) and out (24 kHz).
"""
from __future__ import annotations

import struct

_BIAS = 0x84
_CLIP = 32635


def _mulaw_decode_byte(u: int) -> int:
    u = (~u) & 0xFF
    sign = u & 0x80
    exponent = (u >> 4) & 0x07
    mantissa = u & 0x0F
    sample = ((mantissa << 3) + _BIAS) << exponent
    sample -= _BIAS
    return -sample if sign else sample


def _mulaw_encode_sample(sample: int) -> int:
    sign = 0x80 if sample < 0 else 0
    if sample < 0:
        sample = -sample
    if sample > _CLIP:
        sample = _CLIP
    sample += _BIAS
    exponent = 7
    mask = 0x4000
    while exponent > 0 and not (sample & mask):
        exponent -= 1
        mask >>= 1
    mantissa = (sample >> (exponent + 3)) & 0x0F
    return (~(sign | (exponent << 4) | mantissa)) & 0xFF


_DECODE_TABLE = [_mulaw_decode_byte(i) for i in range(256)]


def mulaw_to_pcm16(data: bytes) -> bytes:
    return struct.pack("<%dh" % len(data), *(_DECODE_TABLE[b] for b in data))


def pcm16_to_mulaw(data: bytes) -> bytes:
    n = len(data) // 2
    samples = struct.unpack("<%dh" % n, data[: n * 2])
    return bytes(_mulaw_encode_sample(s) for s in samples)


def resample_pcm16(data: bytes, src_rate: int, dst_rate: int) -> bytes:
    """Linear-interpolation resampler for mono PCM16. Good enough for telephony."""
    if src_rate == dst_rate or not data:
        return data
    n = len(data) // 2
    src = struct.unpack("<%dh" % n, data[: n * 2])
    out_len = max(1, int(n * dst_rate / src_rate))
    out = []
    ratio = src_rate / dst_rate
    for i in range(out_len):
        pos = i * ratio
        idx = int(pos)
        frac = pos - idx
        a = src[idx]
        b = src[idx + 1] if idx + 1 < n else a
        out.append(int(a + (b - a) * frac))
    return struct.pack("<%dh" % len(out), *out)


def twilio_to_gemini(mulaw_8k: bytes) -> bytes:
    """Twilio mu-law 8 kHz -> Gemini PCM16 16 kHz."""
    return resample_pcm16(mulaw_to_pcm16(mulaw_8k), 8000, 16000)


def gemini_to_twilio(pcm_24k: bytes) -> bytes:
    """Gemini PCM16 24 kHz -> Twilio mu-law 8 kHz."""
    return pcm16_to_mulaw(resample_pcm16(pcm_24k, 24000, 8000))
