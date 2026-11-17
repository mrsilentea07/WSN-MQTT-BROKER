"""Subscriber / logger (SPEC §3.8, §8).

Each broker forwards every accepted PUBLISH to [fd01::30]:1885 as one UDP
datagram holding one JSON object:

    {"via": "fog-a", "client": "n2", "topic": "wsn/2/data", "data_hex": "..."}

We decode `data_hex` with the 12-byte payload of SPEC §3.6 and write one log
line per datagram:

    <ts_ms> subscriber subscriber recv <seq> node=n2 via=fog-a ts=<sensor ts> value=<v>

Bad input never stops the subscriber; it becomes a `drop reason=...` line.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
from collections.abc import Callable

from fog.eventlog import format_event
from fog.mqttsn import DecodeError, SensorData

NODE = "subscriber"          # 3rd log column: who writes the line


def handle(datagram: bytes, *, ts_ms: int | None = None) -> str:
    """One datagram from a broker -> one log line (no newline). Never raises."""
    try:
        doc = json.loads(datagram)
        via = doc["via"]
        data = bytes.fromhex(doc["data_hex"])
    except (ValueError, KeyError, TypeError):
        return format_event("subscriber", NODE, "drop", ts_ms=ts_ms, reason="bad_json")

    try:
        m = SensorData.unpack(data)
    except DecodeError as e:
        return format_event("subscriber", NODE, "drop", ts_ms=ts_ms,
                            reason=e.reason, via=via)

    return format_event("subscriber", NODE, "recv", m.seq, ts_ms=ts_ms,
                        node=f"n{m.node_id}", via=via, ts=m.ts_ms, value=m.value)


# ---------------------------------------------------------------------------
# asyncio UDP layer
# ---------------------------------------------------------------------------

class LineSink:
    """Writes each log line to stdout (docker logs) and appends it to a file."""

    def __init__(self, path: str | None):
        self.file = None
        if path:
            os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
            self.file = open(path, "a", buffering=1, encoding="utf-8")  # line-buffered

    def __call__(self, line: str) -> None:
        print(line, flush=True)
        if self.file:
            self.file.write(line + "\n")

    def close(self) -> None:
        if self.file:
            self.file.close()
            self.file = None


class SubscriberProtocol(asyncio.DatagramProtocol):
    def __init__(self, sink: Callable[[str], None]):
        self.sink = sink

    def datagram_received(self, data: bytes, addr: tuple) -> None:
        self.sink(handle(data))


async def serve(sink: Callable[[str], None], host: str = "::",
                port: int = 1885) -> asyncio.DatagramTransport:
    loop = asyncio.get_running_loop()
    transport, _ = await loop.create_datagram_endpoint(
        lambda: SubscriberProtocol(sink), local_addr=(host, port), family=socket.AF_INET6)
    return transport


async def main() -> None:
    port = int(os.environ.get("LISTEN_PORT", "1885"))
    path = os.environ.get("LOG_FILE", "logs/subscriber.log")
    sink = LineSink(path)
    await serve(sink, port=port)
    sink(format_event("subscriber", NODE, "start", port=port, file=path))
    await asyncio.Event().wait()          # run forever


if __name__ == "__main__":
    asyncio.run(main())
