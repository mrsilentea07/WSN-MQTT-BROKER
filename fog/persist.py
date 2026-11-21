"""Broker snapshot on disk (SPEC §4, #D10): survive a restart of the fog container.

The broker keeps its SPEC §4 snapshot in SNAPSHOT_FILE:
- written on a tick (every 1 s) when the state version changed, at least every
  HEARTBEAT_S, and on SIGTERM (docker stop);
- restored at start only if the file is younger than MAX_AGE_S. An older file belongs to
  an earlier run: the sensors gave up on those sessions long ago (3 x 2 s, SPEC §3.4).
After a restore every client gets a fresh keep-alive window (the broker was down, not them).
A snapshot written by another broker (other gw_id) is an offline migration: after the start
the broker sends GWINFO to those clients (SPEC §3.5), see fog.broker.main.
"""

from __future__ import annotations

import json
import os
import time
from typing import TYPE_CHECKING, Callable

from fog.eventlog import log_event

if TYPE_CHECKING:
    from fog.broker import Broker

MAX_AGE_S = 60.0     # older snapshot = earlier run, ignored
HEARTBEAT_S = 10.0   # rewrite an unchanged state this often, so its age stays small


def save(snap: dict, path: str) -> int:
    """Write `snap` atomically (temp file + rename). Returns the size in bytes."""
    data = json.dumps(snap, separators=(",", ":")).encode()
    tmp = f"{path}.tmp"
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)            # atomic: readers see the old or the new file, never half
    return len(data)


def load(path: str) -> dict | None:
    """The snapshot in `path`, or None if there is no file."""
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return None


class SnapshotFile:
    """Connects one Broker to its snapshot file."""

    def __init__(self, broker: Broker, path: str, max_age_s: float = MAX_AGE_S,
                 heartbeat_s: float = HEARTBEAT_S,
                 clock: Callable[[], float] = time.monotonic):
        self.broker = broker
        self.path = path
        self.max_age_s = max_age_s
        self.heartbeat_s = heartbeat_s
        self.clock = clock
        self.saved_version: int | None = None
        self.saved_at = 0.0
        self.from_gw: int | None = None    # gw_id of another broker whose state we restored

    def _log(self, event: str, **fields: object) -> None:
        log_event("broker", self.broker.node, event, None, **fields)

    def restore(self) -> str:
        """Load the file into the broker. Returns restored | missing | stale | bad."""
        try:
            age_s = time.time() - os.path.getmtime(self.path)
        except FileNotFoundError:
            outcome, detail = "missing", {}
        else:
            if age_s > self.max_age_s:
                outcome, detail = "stale", {"age_s": round(age_s, 1)}
            else:
                try:
                    snap = load(self.path)
                    self.broker.import_state(snap)
                except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
                    outcome, detail = "bad", {"error": type(e).__name__}
                else:
                    self.broker.touch_all()
                    if snap["gw_id"] != self.broker.state.gw_id:
                        self.from_gw = snap["gw_id"]
                    outcome, detail = "restored", {
                        "age_s": round(age_s, 1), "version": self.broker.state.version,
                        "clients": len(self.broker.state.clients),
                        "from_gw": self.from_gw if self.from_gw is not None else "-"}
        self._log("state_restore", outcome=outcome, **detail)
        self.saved_version = self.broker.state.version if outcome == "restored" else None
        self.saved_at = self.clock()
        return outcome

    def save_if_due(self, force: bool = False) -> bool:
        """Write the file if the state changed or the heartbeat is due. Never raises."""
        now = self.clock()
        version = self.broker.state.version
        if not force and version == self.saved_version and now - self.saved_at < self.heartbeat_s:
            return False
        try:
            size = save(self.broker.state.to_dict(), self.path)
        except OSError as e:
            self._log("state_save_error", error=type(e).__name__)
            return False
        self.saved_version, self.saved_at = version, now
        if force:
            self._log("state_save", version=version, size_bytes=size)
        return True
