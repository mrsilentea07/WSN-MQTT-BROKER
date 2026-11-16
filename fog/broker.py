"""MQTT-SN broker (SPEC §3, §4, §3.8).

Supported:
    CONNECT -> CONNACK, REGISTER -> REGACK, DISCONNECT,
    PUBLISH QoS 0 -> forward to the subscriber,
    PUBLISH QoS 1 -> forward + PUBACK; duplicate MsgId (last DUP_WINDOW per client)
                     -> PUBACK again, not forwarded twice (SPEC §3.7),
    PINGREQ -> PINGRESP,
    keep-alive: no message for KEEPALIVE_FACTOR x Duration -> client LOST (SPEC §3.7).
      A LOST session stays in the state; anything but a new CONNECT is dropped.
Not yet (later days): export/import of the state, migration.

The protocol logic (Broker.handle) is pure: bytes in, list of (bytes, address) out,
no sockets. The asyncio UDP layer at the bottom only moves datagrams.

    python -m fog.broker          # env: NODE_NAME, GW_ID, LISTEN_PORT, SUBSCRIBER_ADDR, SUBSCRIBER_PORT
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import time
from dataclasses import dataclass, field
from typing import Callable

from fog.eventlog import log_event
from fog.mqttsn import (
    Connack, Connect, DecodeError, Disconnect, Message, Pingreq, Pingresp, Puback, Publish,
    Regack, Register, ReturnCode, SensorData, decode, encode,
)

Addr = tuple[str, int]
Send = tuple[bytes, Addr]

DUP_WINDOW = 16           # SPEC §3.7 [TBD: 16]: MsgIds remembered per client
KEEPALIVE_FACTOR = 1.5    # SPEC §3.7: client is lost after 1.5 x Duration of silence


def wall_ms() -> int:
    return time.time_ns() // 1_000_000


# ---------------------------------------------------------------------------
# State (subset of SPEC §4; export/import comes later)
# ---------------------------------------------------------------------------

@dataclass
class ClientSession:
    client_id: str
    addr: str
    port: int
    keepalive: int
    last_seen_ms: int
    state: str = "ACTIVE"
    topics: dict[int, str] = field(default_factory=dict)       # TopicId -> name
    recent_msgids: list[int] = field(default_factory=list)     # last DUP_WINDOW QoS 1 MsgIds
    stats: dict[str, int] = field(default_factory=lambda: {"rx": 0, "tx": 0})


@dataclass
class BrokerState:
    gw_id: int
    version: int = 0
    next_topic_id: int = 1
    topics: dict[str, int] = field(default_factory=dict)       # name -> TopicId (global)
    clients: dict[str, ClientSession] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Protocol logic
# ---------------------------------------------------------------------------

class Broker:
    def __init__(self, node: str, gw_id: int, subscriber: Addr | None,
                 clock: Callable[[], int] = wall_ms, dup_window: int = DUP_WINDOW):
        self.node = node
        self.dup_window = dup_window
        self.subscriber = subscriber
        self.clock = clock
        self.state = BrokerState(gw_id=gw_id)
        self._by_addr: dict[Addr, str] = {}                    # (addr, port) -> client_id

    # -- helpers -----------------------------------------------------------
    def _log(self, event: str, seq: int | None = None, **fields: object) -> None:
        log_event("broker", self.node, event, seq, **fields)

    def _changed(self) -> None:
        self.state.version += 1

    def _reply(self, msg: Message, addr: Addr, client: ClientSession | None) -> Send:
        self._log("tx", type=msg.TYPE.name, to=f"[{addr[0]}]:{addr[1]}")
        if client is not None:
            client.stats["tx"] += 1
        return encode(msg), addr

    # -- entry point -------------------------------------------------------
    def handle(self, data: bytes, addr: Addr) -> list[Send]:
        """One datagram from `addr` -> datagrams to send (replies and forwards)."""
        addr = (addr[0], addr[1])
        try:
            msg = decode(data)
        except DecodeError as e:
            self._log("drop", reason=e.reason, src=f"[{addr[0]}]:{addr[1]}")
            return []
        self._log("rx", type=msg.TYPE.name, src=f"[{addr[0]}]:{addr[1]}")

        if isinstance(msg, Connect):
            return self._on_connect(msg, addr)

        client = self._client_at(addr)
        if client is None:
            self._log("drop", reason="not_connected", src=f"[{addr[0]}]:{addr[1]}")
            return []
        if client.state == "LOST":
            self._log("drop", reason="client_lost", client=client.client_id)
            return []
        client.last_seen_ms = self.clock()
        client.stats["rx"] += 1

        if isinstance(msg, Register):
            return self._on_register(msg, addr, client)
        if isinstance(msg, Publish):
            return self._on_publish(msg, addr, client)
        if isinstance(msg, Pingreq):
            return [self._reply(Pingresp(), addr, client)]
        if isinstance(msg, Disconnect):
            return self._on_disconnect(client)
        self._log("drop", reason=f"unsupported_{msg.TYPE.name.lower()}", client=client.client_id)
        return []

    def _client_at(self, addr: Addr) -> ClientSession | None:
        cid = self._by_addr.get(addr)
        return self.state.clients.get(cid) if cid is not None else None

    # -- message handlers --------------------------------------------------
    def _on_connect(self, msg: Connect, addr: Addr) -> list[Send]:
        old = self.state.clients.get(msg.client_id)
        if old is not None:                       # reconnect, maybe from a new address
            self._by_addr.pop((old.addr, old.port), None)
        session = ClientSession(msg.client_id, addr[0], addr[1], msg.duration, self.clock())
        if old is not None and not msg.flags.clean_session:
            session.topics = old.topics
        self.state.clients[msg.client_id] = session
        self._by_addr[addr] = msg.client_id
        self._changed()
        session.stats["rx"] += 1
        return [self._reply(Connack(ReturnCode.ACCEPTED), addr, session)]

    def _on_register(self, msg: Register, addr: Addr, client: ClientSession) -> list[Send]:
        topic_id = self.state.topics.get(msg.topic_name)
        if topic_id is None:
            topic_id = self.state.next_topic_id
            self.state.next_topic_id += 1
            self.state.topics[msg.topic_name] = topic_id
        client.topics[topic_id] = msg.topic_name
        self._changed()
        return [self._reply(Regack(topic_id, msg.msg_id), addr, client)]

    def _on_publish(self, msg: Publish, addr: Addr, client: ClientSession) -> list[Send]:
        topic = client.topics.get(msg.topic_id)
        if topic is None:
            self._log("drop", reason="invalid_topic_id", client=client.client_id,
                      topic_id=msg.topic_id)
            return [self._reply(Puback(msg.topic_id, msg.msg_id, ReturnCode.INVALID_TOPIC_ID),
                                addr, client)]
        qos = msg.flags.qos
        if qos == 0:
            return self._forward(client, topic, msg.data)
        if qos != 1:
            self._log("drop", reason="qos_not_supported", client=client.client_id, qos=qos)
            return []
        puback = self._reply(Puback(msg.topic_id, msg.msg_id), addr, client)
        if msg.msg_id in client.recent_msgids:
            self._log("dup", _seq_of(msg.data), client=client.client_id, msg_id=msg.msg_id,
                      dup_flag=int(msg.flags.dup))
            return [puback]                       # ack again, do not forward twice
        client.recent_msgids.append(msg.msg_id)
        del client.recent_msgids[:-self.dup_window]
        self._changed()
        return self._forward(client, topic, msg.data) + [puback]

    def _on_disconnect(self, client: ClientSession) -> list[Send]:
        self._by_addr.pop((client.addr, client.port), None)
        del self.state.clients[client.client_id]
        self._changed()
        return []

    # -- keep-alive (SPEC §3.7) ---------------------------------------------
    def tick(self) -> list[str]:
        """Mark clients silent for KEEPALIVE_FACTOR x keepalive as LOST. Returns their ids."""
        now = self.clock()
        lost = []
        for c in self.state.clients.values():
            limit_ms = int(KEEPALIVE_FACTOR * c.keepalive * 1000)
            if c.state == "ACTIVE" and c.keepalive > 0 and now - c.last_seen_ms > limit_ms:
                c.state = "LOST"
                lost.append(c.client_id)
                self._log("client_lost", client=c.client_id,
                          silent_ms=now - c.last_seen_ms, keepalive=c.keepalive)
        if lost:
            self._changed()
        return lost

    # -- forwarding to the subscriber (SPEC §3.8) --------------------------
    def _forward(self, client: ClientSession, topic: str, data: bytes) -> list[Send]:
        seq = _seq_of(data)
        if self.subscriber is None:
            self._log("drop", seq, reason="no_subscriber", client=client.client_id)
            return []
        doc = {"via": self.node, "client": client.client_id, "topic": topic,
               "data_hex": data.hex()}
        self._log("fwd", seq, client=client.client_id, topic=topic)
        return [(json.dumps(doc, separators=(",", ":")).encode(), self.subscriber)]


def _seq_of(data: bytes) -> int | None:
    """Measurement number of a SPEC §3.6 payload, None for other payloads."""
    try:
        return SensorData.unpack(data).seq
    except DecodeError:
        return None


# ---------------------------------------------------------------------------
# asyncio UDP layer
# ---------------------------------------------------------------------------

class BrokerProtocol(asyncio.DatagramProtocol):
    def __init__(self, broker: Broker):
        self.broker = broker
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data: bytes, addr: tuple) -> None:
        for out, dst in self.broker.handle(data, addr):
            self.transport.sendto(out, dst)


async def serve(broker: Broker, host: str = "::", port: int = 1884) -> asyncio.DatagramTransport:
    loop = asyncio.get_running_loop()
    transport, _ = await loop.create_datagram_endpoint(
        lambda: BrokerProtocol(broker), local_addr=(host, port), family=socket.AF_INET6)
    return transport


async def run_ticker(broker: Broker, period_s: float = 1.0) -> None:
    """Call broker.tick() every period_s (keep-alive supervision)."""
    while True:
        await asyncio.sleep(period_s)
        broker.tick()


async def main() -> None:
    node = os.environ.get("NODE_NAME", socket.gethostname())
    gw_id = int(os.environ.get("GW_ID", "1"))
    port = int(os.environ.get("LISTEN_PORT", "1884"))
    sub = (os.environ.get("SUBSCRIBER_ADDR", "fd01::30"),
           int(os.environ.get("SUBSCRIBER_PORT", "1885")))
    broker = Broker(node, gw_id, sub)
    await serve(broker, port=port)
    log_event("broker", node, "start", gw_id=gw_id, port=port,
              subscriber=f"[{sub[0]}]:{sub[1]}")
    await run_ticker(broker)


if __name__ == "__main__":
    asyncio.run(main())
