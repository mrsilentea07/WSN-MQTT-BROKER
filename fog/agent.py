"""Agent HTTP endpoint of a fog node (SPEC §6, TCP 8000).

A very small HTTP/1.1 server on asyncio (stdlib only, one request per connection):

    GET  /health   -> 200 {"ok": true}
    GET  /metrics  -> 200 JSON from the broker (fog/metrics.py + broker fields)
    POST /config   -> 200 JSON; body {"proc_cost_ms": 20} changes the artificial cost per message
                      (#D13), answers with the values now in force
    POST /migrate  -> 200 {"accepted": bool, "reason", "mig_id"} (SPEC §5.2, fog/migration.py)

Handlers are plain functions: (body: dict | None) -> (status, dict). This keeps the routes
testable without sockets and lets the broker own all state.
"""

from __future__ import annotations

import asyncio
import json
import socket
from typing import Callable

Handler = Callable[[dict | None], tuple[int, dict]]
Routes = dict[tuple[str, str], Handler]          # (method, path) -> handler

_REASONS = {200: "OK", 400: "Bad Request", 404: "Not Found", 405: "Method Not Allowed",
            413: "Payload Too Large"}
MAX_BODY = 64 * 1024
READ_TIMEOUT_S = 5.0


def dispatch(routes: Routes, method: str, path: str, raw_body: bytes) -> tuple[int, dict]:
    """Route one request. Pure: no sockets."""
    path = path.split("?", 1)[0]
    handler = routes.get((method, path))
    if handler is None:
        if any(p == path for _, p in routes):
            return 405, {"error": "method_not_allowed"}
        return 404, {"error": "not_found"}
    body = None
    if raw_body:
        try:
            body = json.loads(raw_body)
        except (ValueError, UnicodeDecodeError):
            return 400, {"error": "bad_json"}
        if not isinstance(body, dict):
            return 400, {"error": "body_not_object"}
    return handler(body)


def _response(status: int, payload: dict) -> bytes:
    body = json.dumps(payload).encode()
    head = (f"HTTP/1.1 {status} {_REASONS.get(status, 'Error')}\r\n"
            "Content-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n\r\n")
    return head.encode() + body


async def _handle(routes: Routes, reader: asyncio.StreamReader,
                  writer: asyncio.StreamWriter) -> None:
    try:
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), READ_TIMEOUT_S)
        lines = head.decode("latin-1").split("\r\n")
        method, path, _ = lines[0].split(" ", 2)
        length = 0
        for line in lines[1:]:
            if line.lower().startswith("content-length:"):
                length = int(line.split(":", 1)[1])
        if length > MAX_BODY:
            status, payload = 413, {"error": "too_large"}
        else:
            raw = await asyncio.wait_for(reader.readexactly(length), READ_TIMEOUT_S) if length else b""
            status, payload = dispatch(routes, method, path, raw)
        writer.write(_response(status, payload))
        await writer.drain()
    except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, asyncio.TimeoutError,
            ValueError, ConnectionError):
        pass                                     # bad or half-closed request: just close
    finally:
        writer.close()


async def serve_http(routes: Routes, host: str = "::", port: int = 8000) -> asyncio.base_events.Server:
    return await asyncio.start_server(lambda r, w: _handle(routes, r, w), host, port,
                                      family=socket.AF_INET6)
