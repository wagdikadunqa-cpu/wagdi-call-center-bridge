"""Minimal RFC 6455 WebSocket server/client on asyncio streams (stdlib only).

Enough for Twilio Media Streams (server side) and Gemini Live (client side):
text/binary frames, fragmentation, ping/pong, close, client masking.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import os
import ssl
import struct
from urllib.parse import urlparse

_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
OP_CONT, OP_TEXT, OP_BIN, OP_CLOSE, OP_PING, OP_PONG = 0, 1, 2, 8, 9, 10


def accept_key(client_key: str) -> str:
    digest = hashlib.sha1((client_key + _GUID).encode()).digest()
    return base64.b64encode(digest).decode()


def encode_frame(payload: bytes, opcode: int = OP_TEXT, mask: bool = False) -> bytes:
    header = bytearray([0x80 | opcode])
    mask_bit = 0x80 if mask else 0
    n = len(payload)
    if n < 126:
        header.append(mask_bit | n)
    elif n < 65536:
        header.append(mask_bit | 126)
        header += struct.pack(">H", n)
    else:
        header.append(mask_bit | 127)
        header += struct.pack(">Q", n)
    if mask:
        key = os.urandom(4)
        header += key
        payload = bytes(b ^ key[i % 4] for i, b in enumerate(payload))
    return bytes(header) + payload


class WebSocket:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, *, client: bool = False):
        self.reader = reader
        self.writer = writer
        self.client = client
        self.closed = False
        self._frag_opcode: int | None = None
        self._frag_parts: list[bytes] = []

    async def send(self, data: str | bytes) -> None:
        if self.closed:
            return
        if isinstance(data, str):
            frame = encode_frame(data.encode(), OP_TEXT, mask=self.client)
        else:
            frame = encode_frame(data, OP_BIN, mask=self.client)
        self.writer.write(frame)
        await self.writer.drain()

    async def _send_control(self, opcode: int, payload: bytes = b"") -> None:
        if self.closed:
            return
        self.writer.write(encode_frame(payload, opcode, mask=self.client))
        await self.writer.drain()

    async def close(self, code: int = 1000) -> None:
        if self.closed:
            return
        try:
            await self._send_control(OP_CLOSE, struct.pack(">H", code))
        except Exception:
            pass
        self.closed = True
        try:
            self.writer.close()
        except Exception:
            pass

    async def recv(self) -> str | bytes | None:
        """Return next complete message, or None when the peer closes."""
        while True:
            head = await self.reader.readexactly(2)
            fin = bool(head[0] & 0x80)
            opcode = head[0] & 0x0F
            masked = bool(head[1] & 0x80)
            length = head[1] & 0x7F
            if length == 126:
                length = struct.unpack(">H", await self.reader.readexactly(2))[0]
            elif length == 127:
                length = struct.unpack(">Q", await self.reader.readexactly(8))[0]
            mask_key = await self.reader.readexactly(4) if masked else b""
            payload = await self.reader.readexactly(length) if length else b""
            if masked:
                payload = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))
            if opcode == OP_PING:
                await self._send_control(OP_PONG, payload)
                continue
            if opcode == OP_PONG:
                continue
            if opcode == OP_CLOSE:
                self.closed = True
                return None
            if opcode == OP_CONT:
                self._frag_parts.append(payload)
                if fin:
                    data = b"".join(self._frag_parts)
                    op = self._frag_opcode or OP_TEXT
                    self._frag_parts, self._frag_opcode = [], None
                    return data.decode("utf-8", "replace") if op == OP_TEXT else data
                continue
            if not fin:
                self._frag_opcode = opcode
                self._frag_parts = [payload]
                continue
            return payload.decode("utf-8", "replace") if opcode == OP_TEXT else payload

    def __aiter__(self):
        return self

    async def __anext__(self):
        msg = await self.recv()
        if msg is None:
            raise StopAsyncIteration
        return msg


async def ws_connect(url: str, headers: dict[str, str] | None = None, timeout: float = 20.0) -> WebSocket:
    """Open a client WebSocket (ws:// or wss://). Headers may carry auth."""
    parsed = urlparse(url)
    secure = parsed.scheme == "wss"
    host = parsed.hostname or ""
    port = parsed.port or (443 if secure else 80)
    path = parsed.path or "/"
    if parsed.query:
        path += "?" + parsed.query
    ctx = ssl.create_default_context() if secure else None
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection(host, port, ssl=ctx, server_hostname=host if secure else None),
        timeout=timeout,
    )
    key = base64.b64encode(os.urandom(16)).decode()
    lines = [
        f"GET {path} HTTP/1.1",
        f"Host: {host}:{port}",
        "Upgrade: websocket",
        "Connection: Upgrade",
        f"Sec-WebSocket-Key: {key}",
        "Sec-WebSocket-Version: 13",
    ]
    for name, value in (headers or {}).items():
        lines.append(f"{name}: {value}")
    writer.write(("\r\n".join(lines) + "\r\n\r\n").encode())
    await writer.drain()
    status = await asyncio.wait_for(reader.readline(), timeout=timeout)
    if b" 101" not in status:
        writer.close()
        raise ConnectionError(f"WebSocket upgrade refused: {status.decode('latin1').strip()}")
    while True:
        line = await reader.readline()
        if line in (b"\r\n", b"\n", b""):
            break
    return WebSocket(reader, writer, client=True)
