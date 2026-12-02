"""Fake MQTT-SN sensor (plan: develop the fog side without Cooja).

Behaves like the Contiki-NG client of SPEC §3:
    CONNECT -> CONNACK, REGISTER "wsn/<id>/data" -> REGACK (topic id),
    PUBLISH x N with a SensorData payload (QoS 1 with PUBACK + RTT by default,
    SPEC §3.6; or QoS 0), optional PINGREQ -> PINGRESP, DISCONNECT.
Requests that expect a reply are resent after `timeout` s, up to `attempts`
sends in total; a resent PUBLISH carries DUP=1 and the same MsgId.

    python loadgen/fake_sensor.py --broker fd01::10 --node-id 100 --count 10 --qos 1

Fake node IDs start at 100 so they never clash with Cooja motes.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import socket
import sys
import time
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Callable

if __package__ in (None, ""):  # run as a script: make "fog" importable
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fog.eventlog import log_event
from fog.mqttsn import (
    Connack, Connect, DecodeError, Disconnect, Flags, Message, Pingreq, Pingresp, Puback,
    Publish, Regack, Register, ReturnCode, SensorData, decode, encode,
)


class SensorError(Exception):
    """No (accepted) reply after all attempts."""


@dataclass
class SensorConfig:
    broker: str = "fd01::10"
    port: int = 1884
    node_id: int = 100
    local_port: int = 1884          # SPEC §3.1: fixed client port; 0 = any free port
    qos: int = 1                    # SPEC §3.6: default QoS 1
    keepalive: int = 60
    timeout: float = 2.0            # SPEC §3.4 [TBD: 2 s]
    attempts: int = 3               # SPEC §3.4 [TBD: 3]


class _Protocol(asyncio.DatagramProtocol):
    def __init__(self, inbox: asyncio.Queue[Message], node: str):
        self.inbox = inbox
        self.node = node

    def datagram_received(self, data: bytes, addr: tuple) -> None:
        try:
            self.inbox.put_nowait(decode(data))
        except DecodeError as e:
            log_event("loadgen", self.node, "drop", reason=e.reason)


class FakeSensor:
    def __init__(self, cfg: SensorConfig):
        self.cfg = cfg
        self.node = f"n{cfg.node_id}"
        self.topic_id: int | None = None
        self._msg_id = 0
        self._inbox: asyncio.Queue[Message] = asyncio.Queue()
        self._transport: asyncio.DatagramTransport | None = None

    # -- transport ---------------------------------------------------------
    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        self._transport, _ = await loop.create_datagram_endpoint(
            lambda: _Protocol(self._inbox, self.node),
            local_addr=("::", self.cfg.local_port),
            family=socket.AF_INET6,
        )   # not connected: like the motes (simple-udp, any sender), a PUBACK may come from
            # another broker during a migration (FORWARD, #D19)

    def close(self) -> None:
        if self._transport is not None:
            self._transport.close()
            self._transport = None

    def _send(self, msg: Message) -> None:
        assert self._transport is not None, "call start() first"
        self._transport.sendto(encode(msg), (self.cfg.broker, self.cfg.port))

    def _next_msg_id(self) -> int:
        self._msg_id = self._msg_id % 0xFFFF + 1     # 1..65535, never 0
        return self._msg_id

    async def _wait_for(self, match: Callable[[Message], bool], timeout: float) -> Message | None:
        """Next inbox message for which match() is true; others are discarded."""
        deadline = time.monotonic() + timeout
        while (left := deadline - time.monotonic()) > 0:
            try:
                msg = await asyncio.wait_for(self._inbox.get(), left)
            except asyncio.TimeoutError:
                return None
            if match(msg):
                return msg
        return None

    async def _request(self, msgs: list[Message], match: Callable[[Message], bool],
                       seq: int | None = None) -> Message:
        """Send msgs[i] on attempt i (last one repeats) until a matching reply arrives."""
        for attempt in range(self.cfg.attempts):
            if attempt > 0:
                log_event("loadgen", self.node, "retx", seq, attempt=attempt + 1)
            self._send(msgs[min(attempt, len(msgs) - 1)])
            reply = await self._wait_for(match, self.cfg.timeout)
            if reply is not None:
                return reply
        raise SensorError(f"no reply after {self.cfg.attempts} attempts")

    # -- MQTT-SN steps -----------------------------------------------------
    async def connect(self, quiet: bool = False) -> None:
        if not quiet:
            log_event("loadgen", self.node, "connect", keepalive=self.cfg.keepalive)
        reply = await self._request(
            [Connect(self.node, self.cfg.keepalive)], lambda m: isinstance(m, Connack))
        if not quiet:
            log_event("loadgen", self.node, "connack", rc=int(reply.return_code))
        if reply.return_code != ReturnCode.ACCEPTED:
            raise SensorError(f"CONNECT rejected: {reply.return_code.name}")

    async def register(self, topic: str | None = None, quiet: bool = False) -> int:
        """REGISTER `topic` (default wsn/<id>/data, which becomes the PUBLISH topic).
        quiet=True: no register/regack lines (many topics per client, loadgen/stateload)."""
        default = topic is None
        topic = f"wsn/{self.cfg.node_id}/data" if default else topic
        msg_id = self._next_msg_id()
        if not quiet:
            log_event("loadgen", self.node, "register", topic=topic, msg_id=msg_id)
        reply = await self._request(
            [Register(0, msg_id, topic)],
            lambda m: isinstance(m, Regack) and m.msg_id == msg_id)
        if not quiet:
            log_event("loadgen", self.node, "regack", topic_id=reply.topic_id,
                      rc=int(reply.return_code))
        if reply.return_code != ReturnCode.ACCEPTED:
            raise SensorError(f"REGISTER rejected: {reply.return_code.name}")
        if default:
            self.topic_id = reply.topic_id
        return reply.topic_id

    async def publish(self, seq: int, value: int) -> float | None:
        """Send one reading. QoS 1: returns the PUBLISH->PUBACK RTT in ms."""
        assert self.topic_id is not None, "call register() first"
        data = SensorData(self.cfg.node_id, seq, time.time_ns() // 1_000_000, value).pack()
        qos = self.cfg.qos
        msg_id = self._next_msg_id() if qos == 1 else 0
        first = Publish(self.topic_id, msg_id, data, Flags(qos=qos))
        log_event("loadgen", self.node, "pub", seq, qos=qos, msg_id=msg_id)
        if qos == 0:
            self._send(first)
            return None
        dup = replace(first, flags=Flags(qos=qos, dup=True))
        t0 = time.monotonic()
        try:
            reply = await self._request(
                [first, dup],
                lambda m: isinstance(m, Puback) and m.msg_id == msg_id, seq)
        except SensorError:
            log_event("loadgen", self.node, "pub_fail", seq, msg_id=msg_id)
            raise
        rtt_ms = (time.monotonic() - t0) * 1000
        log_event("loadgen", self.node, "puback", seq, rtt_ms=round(rtt_ms, 1),
                  rc=int(reply.return_code))
        return rtt_ms

    def publish_nowait(self, seq: int, value: int) -> int:
        """Send one PUBLISH and return at once (open-loop load, no wait, no retransmit).

        Returns its MsgId (0 for QoS 0). The PUBACK, if any, arrives in `inbox`.
        """
        assert self.topic_id is not None, "call register() first"
        data = SensorData(self.cfg.node_id, seq, time.time_ns() // 1_000_000, value).pack()
        msg_id = self._next_msg_id() if self.cfg.qos == 1 else 0
        self._send(Publish(self.topic_id, msg_id, data, Flags(qos=self.cfg.qos)))
        return msg_id

    @property
    def inbox(self) -> asyncio.Queue[Message]:
        """Decoded replies from the broker (used by the open-loop generator)."""
        return self._inbox

    async def ping(self) -> float:
        """PINGREQ -> PINGRESP (keep-alive). Returns the RTT in ms."""
        log_event("loadgen", self.node, "ping")
        t0 = time.monotonic()
        await self._request([Pingreq()], lambda m: isinstance(m, Pingresp))
        rtt_ms = (time.monotonic() - t0) * 1000
        log_event("loadgen", self.node, "pingresp", rtt_ms=round(rtt_ms, 1))
        return rtt_ms

    def disconnect(self) -> None:
        log_event("loadgen", self.node, "disconnect")
        self._send(Disconnect())

    # -- whole scenario ----------------------------------------------------
    async def run(self, count: int, interval: float, ping: bool = False) -> dict[str, int]:
        """connect, register, [ping], publish `count` readings every `interval` s, disconnect."""
        stats = {"sent": 0, "acked": 0, "failed": 0}
        await self.start()
        try:
            await self.connect()
            await self.register()
            if ping:
                await self.ping()
            for seq in range(1, count + 1):            # SPEC §3.6: seq starts at 1
                if seq > 1:
                    await asyncio.sleep(interval)
                stats["sent"] += 1
                try:
                    if await self.publish(seq, 2000 + seq % 500) is not None:
                        stats["acked"] += 1
                except SensorError:
                    stats["failed"] += 1
            self.disconnect()
        finally:
            self.close()
        return stats


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--broker", default=os.environ.get("BROKER_ADDR", "fd01::10"))
    p.add_argument("--port", type=int, default=1884)
    p.add_argument("--node-id", type=int, default=100)
    p.add_argument("--local-port", type=int, default=1884)
    p.add_argument("--qos", type=int, choices=(0, 1), default=1)
    p.add_argument("--count", type=int, default=10)
    p.add_argument("--interval", type=float, default=1.0)
    p.add_argument("--timeout", type=float, default=2.0)
    p.add_argument("--attempts", type=int, default=3)
    p.add_argument("--ping", action="store_true", help="send PINGREQ after REGISTER")
    a = p.parse_args(argv)
    cfg = SensorConfig(a.broker, a.port, a.node_id, a.local_port, a.qos,
                       timeout=a.timeout, attempts=a.attempts)
    try:
        stats = asyncio.run(FakeSensor(cfg).run(a.count, a.interval, a.ping))
    except SensorError as e:
        print(f"fake_sensor: {e}", file=sys.stderr)
        return 1
    print(f"fake_sensor: {stats}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
