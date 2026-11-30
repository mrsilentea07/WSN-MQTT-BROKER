"""MQTT-SN broker (SPEC §3, §4, §3.8).

Supported:
    CONNECT -> CONNACK, REGISTER -> REGACK, DISCONNECT,
    PUBLISH QoS 0 -> forward to the subscriber,
    PUBLISH QoS 1 -> forward + PUBACK; duplicate MsgId (last DUP_WINDOW per client)
                     -> PUBACK again, not forwarded twice (SPEC §3.7),
    PINGREQ -> PINGRESP,
    keep-alive: no message for KEEPALIVE_FACTOR x Duration -> client LOST (SPEC §3.7).
      A LOST session stays in the state; anything but a new CONNECT is dropped.
State snapshot: export_state/import_state (SPEC §4, #D9); kept on disk across restarts
when SNAPSHOT_FILE is set (fog/persist.py, #D10). Live migration channel on TCP MIG_PORT
(fog/migration.py, SPEC §5), started by POST /migrate: freeze/held/unfreeze/release on the
source, adopt on the destination (#D19).

Load (SPEC §6, #D13): received datagrams wait in a bounded queue (QUEUE_MAX, full -> drop
reason=queue_full) and one worker processes them in order. Each datagram costs PROC_COST_MS of
CPU (busy loop, default 0 = off), so the work grows with the message rate and a broker can
really saturate: queue, latency and CPU rise together. The busy loop runs in a worker thread (#D24): in the
event loop it blocked the agent, and an overloaded broker looked "unreachable" to the controller. /metrics, /health and /config
(change PROC_COST_MS at run time) are served on HTTP port AGENT_PORT (fog/agent.py).

The protocol logic (Broker.handle) is pure: bytes in, list of (bytes, address) out,
no sockets. The asyncio UDP layer at the bottom only moves datagrams.

    python -m fog.broker          # env: NODE_NAME, GW_ID, LISTEN_PORT, SUBSCRIBER_ADDR, SUBSCRIBER_PORT,
                                  #      SNAPSHOT_FILE (empty = off), SNAPSHOT_MAX_AGE_S,
                                  #      AGENT_PORT (0 = off), PROC_COST_MS, QUEUE_MAX,
                                  #      MIG_PORT (0 = off), TFWD_S, FWD_QUIET_S
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import time
from dataclasses import dataclass, field
from typing import Callable

from fog.agent import Routes, serve_http
from fog.eventlog import log_event
from fog.metrics import Metrics
from fog.migration import FWD_QUIET_S, MIG_PORT, MigrationSource, MigrationTarget, migrate_route, \
    serve_migration
from fog.persist import MAX_AGE_S, SnapshotFile
from fog.mqttsn import (
    Connack, Connect, DecodeError, Disconnect, GwInfo, Message, Pingreq, Pingresp, Puback,
    Publish, Regack, Register, ReturnCode, SensorData, decode, encode,
)

Addr = tuple[str, int]
Send = tuple[bytes, Addr]

DUP_WINDOW = 16           # SPEC §3.7 [TBD: 16]: MsgIds remembered per client
KEEPALIVE_FACTOR = 1.5    # SPEC §3.7: client is lost after 1.5 x Duration of silence
ANNOUNCE_TRIES = 5        # #D11: GWINFO sends per client until it shows up here
ANNOUNCE_RETRY_MS = 2000  # #D11: time between two GWINFO to the same client
ANNOUNCE_GAP_S = 0.05     # #D11: pacing between GWINFO to different clients (asyncio layer)
QUEUE_MAX = 1000          # #D13: datagrams waiting for the worker; more -> drop queue_full
AGENT_PORT = 8000         # SPEC §2, §6: HTTP metrics/commands


def wall_ms() -> int:
    return time.time_ns() // 1_000_000


# ---------------------------------------------------------------------------
# State (SPEC §4) and its JSON-ready snapshot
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

    def to_dict(self, client_ids: list[str] | None = None) -> dict:
        """SPEC §4 snapshot. client_ids=None -> all clients (full)."""
        ids = list(self.clients) if client_ids is None else client_ids
        return {
            "version": self.version,
            "gw_id": self.gw_id,
            "next_topic_id": self.next_topic_id,
            "topics": dict(self.topics),
            "clients": {cid: _session_to_dict(self.clients[cid]) for cid in ids},
            "outbound_queue": [],          # forwarding is immediate for now (SPEC §4)
        }

    @classmethod
    def from_dict(cls, d: dict) -> "BrokerState":
        return cls(
            gw_id=d["gw_id"],
            version=d["version"],
            next_topic_id=d["next_topic_id"],
            topics={name: int(tid) for name, tid in d["topics"].items()},
            clients={cid: _session_from_dict(cid, s) for cid, s in d["clients"].items()},
        )


def _session_to_dict(c: ClientSession) -> dict:
    return {
        "addr": c.addr, "port": c.port, "keepalive": c.keepalive,
        "last_seen_ms": c.last_seen_ms, "state": c.state,
        "topics": {str(tid): name for tid, name in c.topics.items()},  # JSON keys = str
        "recent_msgids": list(c.recent_msgids),
        "inflight_out": [],                # broker never PUBLISHes to clients
        "stats": dict(c.stats),
    }


def _session_from_dict(cid: str, s: dict) -> ClientSession:
    return ClientSession(
        client_id=cid, addr=s["addr"], port=s["port"], keepalive=s["keepalive"],
        last_seen_ms=s["last_seen_ms"], state=s["state"],
        topics={int(tid): name for tid, name in s["topics"].items()},  # back to int
        recent_msgids=list(s["recent_msgids"]),
        stats=dict(s["stats"]),
    )


# ---------------------------------------------------------------------------
# Protocol logic
# ---------------------------------------------------------------------------

class Broker:
    def __init__(self, node: str, gw_id: int, subscriber: Addr | None,
                 clock: Callable[[], int] = wall_ms, dup_window: int = DUP_WINDOW,
                 gw_addr: str | None = None):
        self.node = node
        self.gw_addr = gw_addr                                 # own IPv6, sent in GWINFO
        self.dup_window = dup_window
        self.subscriber = subscriber
        self.clock = clock
        self.state = BrokerState(gw_id=gw_id)
        self._by_addr: dict[Addr, str] = {}                    # (addr, port) -> client_id
        self._announcing: dict[str, tuple[int, int]] = {}      # client_id -> (sent, next_ms)
        self._frozen: set[str] = set()                         # migration: not processed here
        self.held: list[tuple[bytes, Addr]] = []               # their datagrams, in arrival order
        self._redirected: dict[Addr, tuple[str, int, str]] = {}  # B1: addr -> (cid, gw_id, gw_addr)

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
    def handle(self, data: bytes, addr: Addr, *, forwarded: bool = False) -> list[Send]:
        """One datagram from `addr` -> datagrams to send (replies and forwards).

        forwarded=True: it came from the old broker during FORWARD (SPEC §5.3), not straight from
        the client. It proves the client is alive, not that our GWINFO reached it, so it does not
        stop the GWINFO retries (#D21)."""
        addr = (addr[0], addr[1])
        if self._frozen and self._by_addr.get(addr) in self._frozen:
            self.held.append((data, addr))       # migration in progress (SPEC §5.3 FREEZE)
            return []
        try:
            msg = decode(data)
        except DecodeError as e:
            self._log("drop", reason=e.reason, src=f"[{addr[0]}]:{addr[1]}")
            return []
        self._log("rx", type=msg.TYPE.name, src=f"[{addr[0]}]:{addr[1]}")

        if addr in self._redirected:
            if not isinstance(msg, Connect):      # B1: our GWINFO was lost, send it again
                cid, gw_id, gw_addr = self._redirected[addr]
                self._log("redirect_again", client=cid, gw_addr=gw_addr, type=msg.TYPE.name)
                return [self._reply(GwInfo(gw_id, gw_addr), addr, None)]
            del self._redirected[addr]            # it chose to connect here after all

        if isinstance(msg, Connect):
            sends = self._on_connect(msg, addr)
            if not forwarded:
                self._arrived(msg.client_id)
            return sends

        client = self._client_at(addr)
        if client is None:
            self._log("drop", reason="not_connected", src=f"[{addr[0]}]:{addr[1]}")
            return []
        if client.state == "LOST":
            self._log("drop", reason="client_lost", client=client.client_id)
            return []
        if not forwarded:
            self._arrived(client.client_id)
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

    # -- snapshot (SPEC §4) -------------------------------------------------
    def export_state(self, client_ids: list[str] | None = None) -> dict:
        unknown = set(client_ids or []) - set(self.state.clients)
        if unknown:
            raise KeyError(f"unknown clients: {sorted(unknown)}")
        snap = self.state.to_dict(client_ids)
        self._log("state_export", version=snap["version"], clients=len(snap["clients"]))
        return snap

    def import_state(self, snap: dict) -> None:
        """Replace the whole state with `snap` (option α; merge comes with M3/M4)."""
        state = BrokerState.from_dict(snap)
        state.gw_id = self.state.gw_id     # gw_id belongs to this node, not to the state
        self.state = state
        self._by_addr = {(c.addr, c.port): cid for cid, c in state.clients.items()}
        self._log("state_import", version=state.version, clients=len(state.clients))

    # -- live migration (SPEC §5.3, #D19) ------------------------------------
    def freeze(self, client_ids: list[str]) -> None:
        """Stop processing these clients: their datagrams go to self.held."""
        self._frozen = set(client_ids)
        self._log("freeze", clients=len(client_ids))

    def served_clients(self) -> int:
        """ACTIVE clients this broker really serves: not frozen for a migration (#D21)."""
        return sum(1 for cid, c in self.state.clients.items()
                   if c.state == "ACTIVE" and cid not in self._frozen)

    def take_held(self) -> list[tuple[bytes, Addr]]:
        """Held datagrams so far (and forget them): the source forwards them."""
        held, self.held = self.held, []
        return held

    def unfreeze(self) -> list[Send]:
        """Rollback: process the clients again, held datagrams first, in order."""
        held = self.take_held()
        self._frozen = set()
        self._log("unfreeze", held=len(held))
        sends = []
        for data, addr in held:
            sends += self.handle(data, addr)
        return sends

    def release(self, client_ids: list[str]) -> None:
        """After a migration: these sessions now live on another broker, forget them."""
        for cid in client_ids:
            c = self.state.clients.pop(cid, None)
            if c is not None:
                self._by_addr.pop((c.addr, c.port), None)
            self._announcing.pop(cid, None)
        self._frozen -= set(client_ids)
        self.held = []
        self._changed()
        self._log("release", clients=len(client_ids))

    def adopt(self, snap: dict) -> list[str]:
        """Add the clients of a migrated snapshot to this broker's own state (merge, not replace).

        Each client keeps its own TopicIds (they live in the session), so no REGISTER is needed.
        Global topic names missing here are added; next_topic_id becomes the larger of the two, so
        a new REGISTER never reuses a TopicId a migrated client already has. Every adopted client
        gets a fresh keep-alive window. Returns the adopted client ids.
        """
        incoming = BrokerState.from_dict(snap)
        now = self.clock()
        for cid, c in incoming.clients.items():
            old = self.state.clients.get(cid)
            if old is not None:                   # e.g. an old LOST session of the same client
                self._by_addr.pop((old.addr, old.port), None)
            c.last_seen_ms = now
            self.state.clients[cid] = c
            self._by_addr[(c.addr, c.port)] = cid
        for name, tid in incoming.topics.items():
            self.state.topics.setdefault(name, tid)
        self.state.next_topic_id = max(self.state.next_topic_id, incoming.next_topic_id)
        self._changed()
        self._log("state_adopt", version=self.state.version, clients=len(incoming.clients))
        return list(incoming.clients)

    # -- B1 redirect without state (#D22) -------------------------------------
    def active_clients(self) -> list[str]:
        return [cid for cid, c in self.state.clients.items() if c.state == "ACTIVE"]

    def redirect(self, dst_addr: str, dst_gw_id: int,
                 client_ids: list[str] | None = None) -> list[Send]:
        """B1: send these ACTIVE clients a unicast GWINFO towards dst_addr and forget their
        sessions (no state moves). A B1 sensor (FULL_RECONNECT=1) then CONNECTs + REGISTERs at
        dst. Anything a redirected client still sends here (GWINFO lost) gets the GWINFO again."""
        ids = self.active_clients() if client_ids is None else client_ids
        sends = []
        for cid in ids:
            c = self.state.clients.pop(cid)
            addr = (c.addr, c.port)
            self._by_addr.pop(addr, None)
            self._announcing.pop(cid, None)
            self._redirected[addr] = (cid, dst_gw_id, dst_addr)
            sends.append(self._reply(GwInfo(dst_gw_id, dst_addr), addr, None))
        if ids:
            self._changed()
        self._log("redirect", gw_addr=dst_addr, gw_id=dst_gw_id, clients=len(ids))
        return sends

    def announce(self, client_ids: list[str] | None = None) -> list[Send]:
        """Unicast GWINFO "I am your broker now" to ACTIVE clients (SPEC §3.5, #D3)."""
        if self.gw_addr is None:
            raise ValueError("announce needs gw_addr (env GW_ADDR)")
        ids = list(self.state.clients) if client_ids is None else client_ids
        now = self.clock()
        sends = []
        for cid in ids:
            c = self.state.clients[cid]
            if c.state == "ACTIVE":
                sends.append(self._gwinfo(c))
                self._announcing[cid] = (1, now + ANNOUNCE_RETRY_MS)
        self._log("announce", gw_addr=self.gw_addr, clients=len(sends))
        return sends

    def announce_due(self) -> list[Send]:
        """GWINFO again to announced clients not heard from yet (#D11). Call every tick."""
        now = self.clock()
        sends = []
        for cid, (sent, next_ms) in list(self._announcing.items()):
            c = self.state.clients.get(cid)
            if c is None or c.state != "ACTIVE":
                del self._announcing[cid]
            elif now >= next_ms:
                if sent >= ANNOUNCE_TRIES:
                    del self._announcing[cid]
                    self._log("announce_fail", client=cid, tries=sent)
                else:
                    sends.append(self._gwinfo(c))
                    self._announcing[cid] = (sent + 1, now + ANNOUNCE_RETRY_MS)
        return sends

    def _gwinfo(self, c: ClientSession) -> Send:
        return self._reply(GwInfo(self.state.gw_id, self.gw_addr), (c.addr, c.port), c)

    def _arrived(self, cid: str) -> None:
        """First message of an announced client: the redirect worked."""
        entry = self._announcing.pop(cid, None)
        if entry is not None:
            self._log("announce_ok", client=cid, tries=entry[0])

    def touch_all(self) -> None:
        """Give every client a fresh keep-alive window (after this broker was down)."""
        now = self.clock()
        for c in self.state.clients.values():
            c.last_seen_ms = now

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

def burn(ms: float) -> None:
    """Keep the CPU busy for `ms` (artificial processing cost, #D13)."""
    if ms <= 0:
        return
    end = time.perf_counter() + ms / 1000
    while time.perf_counter() < end:
        pass


class BrokerProtocol(asyncio.DatagramProtocol):
    """UDP in -> bounded queue -> one worker: Broker.handle + PROC_COST_MS -> UDP out (#D13)."""

    def __init__(self, broker: Broker, metrics: Metrics | None = None,
                 proc_cost_ms: float = 0.0, queue_max: int = QUEUE_MAX):
        self.broker = broker
        self.metrics = metrics if metrics is not None else Metrics()
        self.proc_cost_ms = proc_cost_ms
        self.queue: asyncio.Queue[tuple[bytes, tuple, float]] = asyncio.Queue(maxsize=queue_max)
        self.transport: asyncio.DatagramTransport | None = None
        self.worker: asyncio.Task | None = None

    def connection_made(self, transport):
        self.transport = transport
        self.worker = asyncio.get_running_loop().create_task(self._work())

    def connection_lost(self, exc):
        if self.worker is not None:
            self.worker.cancel()

    def datagram_received(self, data: bytes, addr: tuple) -> None:
        self.metrics.on_rx()
        try:
            self.queue.put_nowait((data, addr, time.perf_counter()))
        except asyncio.QueueFull:
            self.metrics.on_drop()
            self.broker._log("drop", reason="queue_full", src=f"[{addr[0]}]:{addr[1]}",
                             queue=self.queue.qsize())

    async def _work(self) -> None:
        while True:
            data, addr, t_rx = await self.queue.get()
            t0 = time.perf_counter()
            if self.proc_cost_ms > 0:
                # in a worker thread, so the event loop (HTTP agent, ticker) keeps running while
                # the cost is paid; datagrams are still handled one at a time, in order (#D24)
                await asyncio.to_thread(burn, self.proc_cost_ms)
            for out, dst in self.broker.handle(data, addr):
                self.transport.sendto(out, dst)
            t1 = time.perf_counter()
            self.metrics.on_processed(latency_ms=(t1 - t_rx) * 1000, busy_s=t1 - t0)
            await asyncio.sleep(0)               # let HTTP and the ticker run between datagrams


async def serve(broker: Broker, host: str = "::", port: int = 1884, *,
                metrics: Metrics | None = None, proc_cost_ms: float = 0.0,
                queue_max: int = QUEUE_MAX) -> tuple[asyncio.DatagramTransport, BrokerProtocol]:
    loop = asyncio.get_running_loop()
    transport, proto = await loop.create_datagram_endpoint(
        lambda: BrokerProtocol(broker, metrics, proc_cost_ms, queue_max),
        local_addr=(host, port), family=socket.AF_INET6)
    return transport, proto


def agent_routes(broker: Broker, proto: BrokerProtocol, state: Callable[[], str],
                 migration: MigrationSource | None = None,
                 send_paced_bg: Callable[[list[Send]], None] | None = None) -> Routes:
    """HTTP routes of the agent (SPEC §6). POST /migrate only when `migration` is given,
    POST /redirect (B1, #D22) only when `send_paced_bg` is given (it sends the GWINFOs)."""

    def metrics(_body: dict | None) -> tuple[int, dict]:
        return 200, proto.metrics.snapshot(
            node=broker.node, ts_ms=wall_ms(), state=state(),
            clients=broker.served_clients(),
            clients_total=len(broker.state.clients),
            queue_len=proto.queue.qsize(), queue_max=proto.queue.maxsize,
            proc_cost_ms=proto.proc_cost_ms, version=broker.state.version)

    def config(body: dict | None) -> tuple[int, dict]:
        if body:
            if set(body) - {"proc_cost_ms"}:
                return 400, {"error": "unknown_key", "allowed": ["proc_cost_ms"]}
            try:
                cost = float(body["proc_cost_ms"])
            except (KeyError, TypeError, ValueError):
                return 400, {"error": "bad_value"}
            if not 0 <= cost <= 1000:
                return 400, {"error": "out_of_range", "min": 0, "max": 1000}
            old, proto.proc_cost_ms = proto.proc_cost_ms, cost
            broker._log("config", proc_cost_ms=cost, old=old)
        return 200, {"proc_cost_ms": proto.proc_cost_ms}

    routes: Routes = {("GET", "/health"): lambda _b: (200, {"ok": True}),
                      ("GET", "/metrics"): metrics,
                      ("GET", "/config"): config,
                      ("POST", "/config"): config}
    if migration is not None:
        routes[("POST", "/migrate")] = migrate_route(migration)
    if send_paced_bg is not None:
        routes[("POST", "/redirect")] = redirect_route(broker, state, send_paced_bg)
    return routes


def redirect_route(broker: Broker, state: Callable[[], str],
                   send_paced_bg: Callable[[list[Send]], None]):
    """POST /redirect {"dst": "fd01::11", "dst_gw_id": 2, "clients": "all"} (B1, #D22).
    Answers like /migrate: {"accepted", "reason": ok|busy|no_clients|unknown_clients, "clients"}."""

    def redirect(body: dict | None) -> tuple[int, dict]:
        body = body or {}
        dst, gw_id, clients = body.get("dst"), body.get("dst_gw_id", 0), body.get("clients", "all")
        if not isinstance(dst, str) or not dst or not isinstance(gw_id, int) \
                or not 0 <= gw_id <= 255:
            return 400, {"error": "bad_value", "accepted": False}
        if clients != "all" and not (isinstance(clients, list)
                                     and all(isinstance(c, str) for c in clients)):
            return 400, {"error": "bad_clients", "accepted": False}
        if state() != "ACTIVE":                   # a migration runs: do not touch its clients
            return 200, {"accepted": False, "reason": "busy", "clients": 0}
        active = broker.active_clients()
        ids = active if clients == "all" else clients
        if clients != "all" and set(ids) - set(active):
            return 200, {"accepted": False, "reason": "unknown_clients", "clients": 0}
        if not ids:
            return 200, {"accepted": False, "reason": "no_clients", "clients": 0}
        send_paced_bg(broker.redirect(dst, gw_id, ids))
        return 200, {"accepted": True, "reason": "ok", "clients": len(ids)}

    return redirect


def node_state(source: MigrationSource, target: MigrationTarget) -> str:
    """`state` of /metrics: the migration phase while one runs, else ACTIVE."""
    if source.phase != "SERVING":
        return source.phase
    if target.phase != "IDLE":
        return target.phase
    return "ACTIVE"


async def send_paced(transport: asyncio.DatagramTransport, sends: list[Send],
                     gap_s: float = ANNOUNCE_GAP_S) -> None:
    """Send datagrams gap_s apart: a burst towards the WSN loses packets (#D11)."""
    for i, (out, dst) in enumerate(sends):
        if i:
            await asyncio.sleep(gap_s)
        transport.sendto(out, dst)


async def run_ticker(broker: Broker, period_s: float = 1.0,
                     on_tick: Callable[[], object] | None = None,
                     transport: asyncio.DatagramTransport | None = None,
                     metrics: Metrics | None = None) -> None:
    """Every period_s: metrics sample, broker.tick() (keep-alive), on_tick(), GWINFO retries."""
    while True:
        await asyncio.sleep(period_s)
        if metrics is not None:
            metrics.sample()
        broker.tick()
        if on_tick is not None:
            on_tick()
        if transport is not None:
            await send_paced(transport, broker.announce_due())


async def main() -> None:
    node = os.environ.get("NODE_NAME", socket.gethostname())
    gw_id = int(os.environ.get("GW_ID", "1"))
    port = int(os.environ.get("LISTEN_PORT", "1884"))
    sub = (os.environ.get("SUBSCRIBER_ADDR", "fd01::30"),
           int(os.environ.get("SUBSCRIBER_PORT", "1885")))
    snap_path = os.environ.get("SNAPSHOT_FILE", "")
    broker = Broker(node, gw_id, sub, gw_addr=os.environ.get("GW_ADDR") or None)
    snap = None
    if snap_path:
        snap = SnapshotFile(broker, snap_path,
                            float(os.environ.get("SNAPSHOT_MAX_AGE_S", MAX_AGE_S)))
        snap.restore()
    metrics = Metrics()
    transport, proto = await serve(broker, port=port, metrics=metrics,
                                   proc_cost_ms=float(os.environ.get("PROC_COST_MS", "0")),
                                   queue_max=int(os.environ.get("QUEUE_MAX", QUEUE_MAX)))
    mig_port = int(os.environ.get("MIG_PORT", MIG_PORT))

    def send_now(sends: list[Send]) -> None:
        for out, dst in sends:
            transport.sendto(out, dst)

    tfwd = os.environ.get("TFWD_S")
    source = MigrationSource(broker, port=mig_port, udp_send=send_now,
                             tfwd_s=float(tfwd) if tfwd else None,
                             quiet_s=float(os.environ.get("FWD_QUIET_S", FWD_QUIET_S)))
    target = MigrationTarget(broker, send_now=send_now,
                             send_paced=lambda sends: send_paced(transport, sends))
    mig = await serve_migration(target, port=mig_port) if mig_port else None
    agent_port = int(os.environ.get("AGENT_PORT", AGENT_PORT))
    bg: set[asyncio.Task] = set()

    def send_paced_bg(sends: list[Send]) -> None:      # B1 GWINFOs, 50 ms apart (#D11)
        t = asyncio.get_running_loop().create_task(send_paced(transport, sends))
        bg.add(t)
        t.add_done_callback(bg.discard)

    routes = agent_routes(broker, proto, lambda: node_state(source, target),
                          source if mig_port else None, send_paced_bg)
    http = await serve_http(routes, port=agent_port) if agent_port else None
    log_event("broker", node, "start", gw_id=gw_id, port=port,
              subscriber=f"[{sub[0]}]:{sub[1]}", snapshot=snap_path or "-",
              agent_port=agent_port, mig_port=mig_port, proc_cost_ms=proto.proc_cost_ms,
              cpu_limit=metrics.cpu_limit)
    if snap and snap.from_gw is not None and broker.gw_addr:
        # the restored state came from another broker: its clients must switch to us
        await send_paced(transport, broker.announce())

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):    # docker stop sends SIGTERM
        loop.add_signal_handler(sig, stop.set)
    ticker = asyncio.create_task(
        run_ticker(broker, on_tick=snap.save_if_due if snap else None, transport=transport,
                   metrics=metrics))
    await stop.wait()
    ticker.cancel()
    if http is not None:
        http.close()
    if mig is not None:
        mig.close()
    if snap:
        snap.save_if_due(force=True)
    log_event("broker", node, "stop")


if __name__ == "__main__":
    asyncio.run(main())
