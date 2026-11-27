"""Live migration channel between fog nodes (SPEC §5, TCP 7000).

Thursday 26 Nov scope (pre-copy):

    source (A)                              destination (B)
      PREPARE  {clients, gw_id_src}  ──▶      busy? clients already ACTIVE here?
               ◀── PREPARE_ACK {ok, reason}
      SNAPSHOT {version, state}      ──▶      keep as shadow (not active)
               ◀── ACK {version}
      DELTA    {from, to, ops}       ──▶      apply to shadow; repeated while the delta has
               ◀── ACK {version}              more than FREEZE_OPS ops and rounds < PRECOPY_ROUNDS

Not yet (Friday 27 Nov): FREEZE, final DELTA, ACTIVATE, FORWARD, RELEASE. Until then a run ends
after pre-copy, the source closes the connection and the destination drops its shadow.

Framing (SPEC §5.1): 4-byte big-endian length + UTF-8 JSON. Every message has `type`, `mig_id`
and `ts_ms`.

DELTA ops (#D17): one op per changed part of the state, with the whole new value:
    {"op": "set", "path": "clients/n2", "value": {...session...}}
    {"op": "del", "path": "clients/n2"}
    {"op": "set", "path": "topics" | "next_topic_id", "value": ...}
A session is a few hundred bytes, so sending it whole is simpler than per-field paths and costs little.

The destination logic (MigrationTarget.handle) is pure: message in, reply out, no sockets.
"""

from __future__ import annotations

import asyncio
import copy
import json
import socket
import struct
import time
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING

from fog.eventlog import log_event

if TYPE_CHECKING:
    from fog.broker import Broker

MIG_PORT = 7000            # SPEC §2
REPLY_TIMEOUT_S = 3.0      # SPEC §5.4 [TBD: 3 s]: source waits this long for each answer
IDLE_TIMEOUT_S = 30.0      # destination: no message for this long -> drop the shadow
FREEZE_OPS = 20            # SPEC §5.3 [TBD: 20]: delta small enough to freeze
PRECOPY_ROUNDS = 5         # SPEC §5.3 [TBD: K = 5]: max DELTA rounds
MAX_FRAME = 16 * 1024 * 1024
_TOP_PATHS = ("next_topic_id", "topics")


class MigrationError(Exception):
    """A migration step failed. `reason` goes into the log and the ABORT message."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def now_ms() -> int:
    return time.time_ns() // 1_000_000


# ---------------------------------------------------------------------------
# Framing (SPEC §5.1)
# ---------------------------------------------------------------------------

def message(type_: str, mig_id: str, **fields: object) -> dict:
    return {"type": type_, "mig_id": mig_id, "ts_ms": now_ms(), **fields}


def encode_frame(msg: dict) -> bytes:
    body = json.dumps(msg, separators=(",", ":")).encode()
    return struct.pack(">I", len(body)) + body


async def send_msg(writer: asyncio.StreamWriter, msg: dict) -> int:
    """Send one message, return its size on the wire in bytes."""
    frame = encode_frame(msg)
    writer.write(frame)
    await writer.drain()
    return len(frame)


async def read_msg(reader: asyncio.StreamReader, timeout: float) -> dict:
    """Read one message. Raises MigrationError: timeout, closed, too_large, bad_json."""
    try:
        head = await asyncio.wait_for(reader.readexactly(4), timeout)
        (length,) = struct.unpack(">I", head)
        if length > MAX_FRAME:
            raise MigrationError("too_large")
        body = await asyncio.wait_for(reader.readexactly(length), timeout)
    except asyncio.TimeoutError:
        raise MigrationError("timeout") from None
    except (asyncio.IncompleteReadError, ConnectionError):
        raise MigrationError("closed") from None
    try:
        msg = json.loads(body)
    except (ValueError, UnicodeDecodeError):
        raise MigrationError("bad_json") from None
    if not isinstance(msg, dict) or "type" not in msg:
        raise MigrationError("bad_message")
    return msg


# ---------------------------------------------------------------------------
# DELTA: difference between two snapshots (SPEC §4) and its application
# ---------------------------------------------------------------------------

def diff(old: dict, new: dict) -> list[dict]:
    """Ops that turn snapshot `old` into `new` (version not included)."""
    ops = []
    for key in _TOP_PATHS:
        if old.get(key) != new[key]:
            ops.append({"op": "set", "path": key, "value": new[key]})
    for cid, session in new["clients"].items():
        if old["clients"].get(cid) != session:
            ops.append({"op": "set", "path": f"clients/{cid}", "value": session})
    for cid in old["clients"]:
        if cid not in new["clients"]:
            ops.append({"op": "del", "path": f"clients/{cid}"})
    return ops


def apply(snap: dict, ops: list[dict]) -> dict:
    """Return a copy of `snap` with `ops` applied. Raises MigrationError("bad_op")."""
    out = copy.deepcopy(snap)
    for op in ops:
        kind, path = op.get("op"), op.get("path", "")
        if path in _TOP_PATHS and kind == "set":
            out[path] = op["value"]
        elif path.startswith("clients/") and kind == "set":
            out["clients"][path[len("clients/"):]] = op["value"]
        elif path.startswith("clients/") and kind == "del":
            out["clients"].pop(path[len("clients/"):], None)
        else:
            raise MigrationError("bad_op")
    return out


def _size(snap: dict) -> int:
    return len(json.dumps(snap, separators=(",", ":")).encode())


# ---------------------------------------------------------------------------
# Source side (A)
# ---------------------------------------------------------------------------

@dataclass
class PrecopyResult:
    rounds: int          # DELTA rounds sent
    last_ops: int        # ops in the last DELTA (<= FREEZE_OPS means ready to freeze)
    version: int         # broker version the destination now has
    size_bytes: int      # SNAPSHOT size on the wire
    sent_bytes: int      # all frames sent


class MigrationSource:
    """Runs a migration of some clients of `broker` to another fog node.

    phase: SERVING -> PREPARING -> PRECOPY -> SERVING (SPEC §5.5; FROZEN/FORWARDING come Friday).
    """

    def __init__(self, broker: Broker, port: int = MIG_PORT,
                 reply_timeout: float = REPLY_TIMEOUT_S, freeze_ops: int = FREEZE_OPS,
                 max_rounds: int = PRECOPY_ROUNDS):
        self.broker = broker
        self.port = port
        self.reply_timeout = reply_timeout
        self.freeze_ops = freeze_ops
        self.max_rounds = max_rounds
        self.phase = "SERVING"
        self.task: asyncio.Task | None = None
        self.last_result: PrecopyResult | None = None

    def _log(self, event: str, **fields: object) -> None:
        log_event("agent", self.broker.node, event, **fields)

    def _phase(self, phase: str, mig_id: str, **fields: object) -> None:
        self.phase = phase
        self._log("mig_phase", mig_id=mig_id, phase=phase.lower(), **fields)

    def resolve_clients(self, clients: list[str] | str) -> list[str]:
        """"all" -> every ACTIVE client; a list must name known clients (else KeyError)."""
        if clients == "all":
            return [cid for cid, c in self.broker.state.clients.items() if c.state == "ACTIVE"]
        unknown = set(clients) - set(self.broker.state.clients)
        if unknown:
            raise KeyError(sorted(unknown))
        return list(clients)

    def start(self, mig_id: str, dst: str, clients: list[str] | str) -> tuple[bool, str]:
        """Called by POST /migrate: check, then run in the background. -> (accepted, reason)."""
        if self.phase != "SERVING":
            return False, "busy"
        try:
            ids = self.resolve_clients(clients)
        except KeyError:
            return False, "unknown_clients"
        if not ids:
            return False, "no_clients"
        self.phase = "PREPARING"                 # taken now, so a second request is refused
        self.task = asyncio.get_running_loop().create_task(self.run(mig_id, dst, ids))
        return True, "ok"

    async def run(self, mig_id: str, dst: str, client_ids: list[str]) -> PrecopyResult | None:
        """Connect, pre-copy, close. On any failure: ABORT (best effort) and back to SERVING."""
        t0 = now_ms()
        self._log("mig_start", mig_id=mig_id, dst=dst, clients=len(client_ids))
        writer = None
        try:
            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(dst, self.port, family=socket.AF_INET6),
                    self.reply_timeout)
            except (OSError, asyncio.TimeoutError):
                raise MigrationError("connect_failed") from None
            result = await self.precopy(reader, writer, mig_id, client_ids)
            self.last_result = result
            # Friday: FREEZE -> final DELTA -> ACTIVATE -> FORWARD -> RELEASE go here.
            self._log("mig_phase", mig_id=mig_id, phase="precopy_done", rounds=result.rounds,
                      last_ops=result.last_ops, version=result.version,
                      size_bytes=result.size_bytes, sent_bytes=result.sent_bytes,
                      duration_ms=now_ms() - t0)
            return result
        except MigrationError as e:
            self._log("mig_abort", mig_id=mig_id, reason=e.reason, phase=self.phase.lower())
            if writer is not None:
                try:
                    await send_msg(writer, message("ABORT", mig_id, reason=e.reason,
                                                   phase=self.phase.lower()))
                except (ConnectionError, OSError):
                    pass
            return None
        finally:
            if writer is not None:
                writer.close()
            self.phase = "SERVING"

    async def precopy(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                      mig_id: str, client_ids: list[str]) -> PrecopyResult:
        """PREPARE, SNAPSHOT, then DELTA rounds. The broker keeps serving the whole time:
        export_state runs between two datagrams (same event loop), so each copy is consistent."""
        self._phase("PREPARING", mig_id)
        snap = self.broker.export_state(client_ids)
        size = _size(snap)
        sent = await send_msg(writer, message("PREPARE", mig_id, clients=client_ids,
                                              gw_id_src=self.broker.state.gw_id,
                                              est_size_bytes=size))
        ack = await self._expect(reader, "PREPARE_ACK")
        if not ack.get("ok"):
            raise MigrationError(f"refused_{ack.get('reason', 'unknown')}")

        self._phase("PRECOPY", mig_id)
        snap_bytes = await send_msg(writer, message("SNAPSHOT", mig_id,
                                                    version=snap["version"], state=snap))
        sent += snap_bytes
        await self._expect_ack(reader, snap["version"])
        self._log("mig_phase", mig_id=mig_id, phase="snapshot", version=snap["version"],
                  clients=len(snap["clients"]), size_bytes=snap_bytes)

        rounds, ops = 0, []
        while rounds < self.max_rounds:
            new = self.broker.export_state(client_ids)
            ops = diff(snap, new)
            n = await send_msg(writer, message("DELTA", mig_id, from_version=snap["version"],
                                               to_version=new["version"], ops=ops))
            sent += n
            await self._expect_ack(reader, new["version"])
            rounds += 1
            self._log("mig_phase", mig_id=mig_id, phase="delta", round=rounds, ops=len(ops),
                      version=new["version"], size_bytes=n)
            snap = new
            if len(ops) <= self.freeze_ops:
                break
        return PrecopyResult(rounds, len(ops), snap["version"], snap_bytes, sent)

    async def _expect(self, reader: asyncio.StreamReader, type_: str) -> dict:
        msg = await read_msg(reader, self.reply_timeout)
        if msg["type"] == "ABORT":
            raise MigrationError(f"peer_abort_{msg.get('reason', 'unknown')}")
        if msg["type"] != type_:
            raise MigrationError(f"unexpected_{msg['type'].lower()}")
        return msg

    async def _expect_ack(self, reader: asyncio.StreamReader, version: int) -> None:
        ack = await self._expect(reader, "ACK")
        if ack.get("version") != version:
            raise MigrationError("version_mismatch")


# ---------------------------------------------------------------------------
# Destination side (B)
# ---------------------------------------------------------------------------

class MigrationTarget:
    """Receives a migration into a shadow state (not active yet).

    phase: IDLE -> SHADOW (SPEC §5.5; ACTIVE comes Friday). Any failure -> IDLE, shadow dropped.
    """

    def __init__(self, broker: Broker):
        self.broker = broker
        self.phase = "IDLE"
        self.mig_id: str | None = None
        self.shadow: dict | None = None

    def _log(self, event: str, **fields: object) -> None:
        log_event("agent", self.broker.node, event, **fields)

    def reset(self, reason: str) -> None:
        """Drop the shadow (ABORT, closed connection, error). No effect on the live broker."""
        if self.phase != "IDLE":
            self._log("mig_abort", mig_id=self.mig_id, reason=reason, phase=self.phase.lower())
        self.phase, self.mig_id, self.shadow = "IDLE", None, None

    def handle(self, msg: dict) -> dict | None:
        """One message from the source -> the reply to send (None = no reply)."""
        kind, mig_id = msg["type"], msg.get("mig_id", "-")
        if kind == "PREPARE":
            return self._on_prepare(msg, mig_id)
        if mig_id != self.mig_id or self.phase != "SHADOW":
            return message("ABORT", mig_id, reason="no_migration", phase=self.phase.lower())
        try:
            if kind == "SNAPSHOT":
                self.shadow = msg["state"]
                self.shadow["version"] = msg["version"]
            elif kind == "DELTA":
                if self.shadow is None or msg["from_version"] != self.shadow["version"]:
                    raise MigrationError("version_mismatch")
                self.shadow = apply(self.shadow, msg["ops"])
                self.shadow["version"] = msg["to_version"]
            elif kind == "ABORT":
                self.reset(f"peer_{msg.get('reason', 'abort')}")
                return None
            else:
                raise MigrationError(f"unexpected_{kind.lower()}")
        except (MigrationError, KeyError, TypeError) as e:
            reason = e.reason if isinstance(e, MigrationError) else "bad_message"
            phase = self.phase.lower()
            self.reset(reason)
            return message("ABORT", mig_id, reason=reason, phase=phase)
        return message("ACK", mig_id, version=self.shadow["version"])

    def _on_prepare(self, msg: dict, mig_id: str) -> dict:
        if self.phase != "IDLE":
            return message("PREPARE_ACK", mig_id, ok=False, reason="busy")
        clients = msg.get("clients", [])
        here = self.broker.state.clients
        if any(cid in here and here[cid].state == "ACTIVE" for cid in clients):
            return message("PREPARE_ACK", mig_id, ok=False, reason="client_exists")
        self.phase, self.mig_id, self.shadow = "SHADOW", mig_id, None
        self._log("mig_phase", mig_id=mig_id, phase="shadow", clients=len(clients),
                  src_gw=msg.get("gw_id_src"), est_size_bytes=msg.get("est_size_bytes"))
        return message("PREPARE_ACK", mig_id, ok=True, reason="ok")


async def _serve_conn(target: MigrationTarget, reader: asyncio.StreamReader,
                      writer: asyncio.StreamWriter, idle_timeout: float) -> None:
    owned: str | None = None                       # mig_id this connection started
    try:
        while True:
            msg = await read_msg(reader, idle_timeout)
            reply = target.handle(msg)
            if msg["type"] == "PREPARE" and reply and reply.get("ok"):
                owned = msg.get("mig_id")
            if reply is not None:
                await send_msg(writer, reply)
            if reply is None or reply["type"] == "ABORT" or reply.get("ok") is False:
                break
    except MigrationError as e:
        if owned is not None and target.mig_id == owned:
            target.reset(e.reason)
    except (ConnectionError, OSError):
        if owned is not None and target.mig_id == owned:
            target.reset("closed")
    finally:
        writer.close()


async def serve_migration(target: MigrationTarget, host: str = "::", port: int = MIG_PORT,
                          idle_timeout: float = IDLE_TIMEOUT_S) -> asyncio.base_events.Server:
    return await asyncio.start_server(
        lambda r, w: _serve_conn(target, r, w, idle_timeout), host, port, family=socket.AF_INET6)


def migrate_route(source: MigrationSource):
    """POST /migrate handler (SPEC §5.2, §6): {"mig_id", "dst", "clients": [...] | "all"}."""

    def migrate(body: dict | None) -> tuple[int, dict]:
        body = body or {}
        dst, clients = body.get("dst"), body.get("clients", "all")
        mig_id = body.get("mig_id") or str(uuid.uuid4())
        if not isinstance(dst, str) or not dst or not isinstance(mig_id, str):
            return 400, {"error": "bad_value", "accepted": False}
        if clients != "all" and not (isinstance(clients, list)
                                     and all(isinstance(c, str) for c in clients)):
            return 400, {"error": "bad_clients", "accepted": False}
        accepted, reason = source.start(mig_id, dst, clients)
        return 200, {"accepted": accepted, "reason": reason, "mig_id": mig_id}

    return migrate
