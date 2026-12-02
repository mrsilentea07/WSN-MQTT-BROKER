"""Controller (SPEC §7): reads every fog node's /metrics once per second and decides when and
where to migrate.

Decision rule (one step per sampling round):
  * load = metrics[LOAD_METRIC] (default cpu_pct, #D14).
  * Every node keeps its last AVG_WINDOW samples of load and busy_pct (#D23). The sensors
    publish in bursts (every 10 s, almost together), so a 1 s sample can be 0 or 100 while the
    real load is in between: decisions that need "how much" use the window means.
  * A node is overloaded after N consecutive samples with load > HIGH (fast reaction to a
    step, e.g. CPU stress) or when the mean of a full window is > HIGH (load in bursts;
    only for AVG_WINDOW >= N, so AVG_WINDOW=1 gives the rule before #D23).
    A missing sample (agent unreachable, no metric) resets its count and its window.
  * Source = the overloaded node with the highest mean load that has ACTIVE clients
    (nothing to move otherwise). Its window must be full (else: warmup, wait).
  * Destination = the reachable node with a full window and the lowest mean load, if < LOW.
  * Gain check (GAIN_CHECK=1, #D23): the clients bring their own work (busy_pct of the source)
    with them, so the destination would end at about dst mean load + src mean busy_pct. If
    that is not below HIGH, moving only shifts the overload (ping-pong): log no_gain.
  * After a decision: COOLDOWN_S with no new decision (for every node), and every count and
    window restarts, so the effect of the migration is measured on fresh samples.

Modes (CTRL_MODE):
  * B0: log only (`decide ... action=none`); the brokers are left alone.
  * B1: POST http://[src]:8000/redirect {"dst", "dst_gw_id", "clients": "all"} (#D22): GWINFO
    towards dst without state, the sensors CONNECT + REGISTER again there.
  * MIG: POST http://[src]:8000/migrate {"mig_id", "dst", "clients": "all"} (SPEC §5.2).
GwId of a node = its position in NODES (fog-a=1, fog-b=2, fog-c=3, SPEC §2).

Log (SPEC §8, component `controller`, node `ctrl`, stdout + LOG_FILE):
  sample node= load= ... | decide src= dst= ... | cooldown src= remaining_s= | no_target src=
  | no_clients src= | warmup src= samples= | no_gain src= dst= predicted= | migrate_req / redirect_req src= dst=
  mig_id= status= accepted=

Environment: NODES ("fog-a=fd01::10,fog-b=fd01::11"), CTRL_MODE, LOAD_METRIC, HIGH, LOW,
N_SAMPLES, AVG_WINDOW, COOLDOWN_S, GAIN_CHECK, PERIOD_S, AGENT_PORT, HTTP_TIMEOUT_S, LOG_FILE.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Callable

from fog.eventlog import LineSink, format_event

NODE = "ctrl"
MODES = ("B0", "B1", "MIG")
ACTIONS = {"B0": "none", "B1": "redirect", "MIG": "migrate"}
SAMPLE_FIELDS = ("cpu_pct", "busy_pct", "mem_mb", "clients", "queue_len", "rx_rate",
                 "proc_latency_ms_p95", "dropped")

Emit = Callable[..., None]         # emit(event, **fields)


@dataclass
class Params:
    high: float = 70.0
    low: float = 40.0
    n_samples: int = 3
    cooldown_s: float = 30.0
    metric: str = "cpu_pct"
    mode: str = "B0"
    gain_check: bool = True
    avg_window: int = 10               # samples (= s at PERIOD_S 1); >= one publish interval

    def __post_init__(self) -> None:
        if not 0 <= self.low < self.high:
            raise ValueError("need 0 <= LOW < HIGH")
        if self.n_samples < 1 or self.cooldown_s < 0 or self.avg_window < 1:
            raise ValueError("need N_SAMPLES >= 1, AVG_WINDOW >= 1 and COOLDOWN_S >= 0")
        if self.mode not in MODES:
            raise ValueError(f"CTRL_MODE must be one of {MODES}")

    @classmethod
    def from_env(cls, env: dict[str, str] | os._Environ = os.environ) -> "Params":
        return cls(high=float(env.get("HIGH", 70)), low=float(env.get("LOW", 40)),
                   n_samples=int(env.get("N_SAMPLES", 3)),
                   cooldown_s=float(env.get("COOLDOWN_S", 30)),
                   metric=env.get("LOAD_METRIC", "cpu_pct"),
                   mode=env.get("CTRL_MODE", "B0").upper(),
                   gain_check=env.get("GAIN_CHECK", "1") != "0",
                   avg_window=int(env.get("AVG_WINDOW", 10)))


@dataclass
class NodeView:
    name: str
    addr: str
    gw_id: int = 0
    load: float | None = None          # None = no valid sample this round
    busy: float = 0.0                  # busy_pct: the part of the load the clients cause
    clients: int = 0
    over: int = 0                      # consecutive samples > HIGH
    note: str = ""                     # last no_target/no_clients/cooldown logged (no repeats)
    loads: deque[float] = field(default_factory=deque)   # last AVG_WINDOW loads
    busys: deque[float] = field(default_factory=deque)   # last AVG_WINDOW busy_pct

    @property
    def load_avg(self) -> float:
        return sum(self.loads) / len(self.loads) if self.loads else 0.0

    @property
    def busy_avg(self) -> float:
        return sum(self.busys) / len(self.busys) if self.busys else 0.0

    def full(self, window: int) -> bool:
        return len(self.loads) >= window

    def forget(self) -> None:
        self.over = 0
        self.loads.clear()
        self.busys.clear()


@dataclass
class Decision:
    src: str
    dst: str
    src_addr: str
    dst_addr: str
    load: float
    dst_load: float
    dst_gw_id: int = 0
    clients: str | list[str] = "all"
    mig_id: str = field(default_factory=lambda: str(uuid.uuid4()))


def parse_nodes(spec: str) -> dict[str, str]:
    """'fog-a=fd01::10,fog-b=fd01::11' -> {'fog-a': 'fd01::10', 'fog-b': 'fd01::11'}"""
    nodes: dict[str, str] = {}
    for item in filter(None, (s.strip() for s in spec.split(","))):
        name, sep, addr = item.partition("=")
        if not sep or not name or not addr:
            raise ValueError(f"bad NODES entry {item!r}, expected name=addr")
        nodes[name.strip()] = addr.strip()
    if len(nodes) < 2:
        raise ValueError("NODES needs at least two fog nodes")
    return nodes


class Controller:
    """Pure decision logic: step(samples, now_s) -> Decision | None, events through emit()."""

    def __init__(self, nodes: dict[str, str], params: Params, emit: Emit):
        self.p = params
        self.emit = emit
        w = params.avg_window
        self.nodes = {name: NodeView(name, addr, gw_id=i + 1,
                                     loads=deque(maxlen=w), busys=deque(maxlen=w))
                      for i, (name, addr) in enumerate(nodes.items())}
        self.cooldown_until = 0.0

    def step(self, samples: dict[str, dict | None], now_s: float) -> Decision | None:
        for v in self.nodes.values():
            self._ingest(v, samples.get(v.name))

        w = self.p.avg_window
        overloaded = [v for v in self.nodes.values() if self._overloaded(v)]
        for v in self.nodes.values():
            if v not in overloaded:
                v.note = ""                        # episode over: log again next time
        if not overloaded:
            return None
        src = max(overloaded, key=lambda v: (v.load_avg, v.name))

        if now_s < self.cooldown_until:
            self._note(src, "cooldown", remaining_s=round(self.cooldown_until - now_s, 1))
            return None
        if src.clients == 0:
            self._note(src, "no_clients", load=src.load)
            return None
        if not src.full(w):
            self._note(src, "warmup", samples=len(src.loads), window=w)
            return None
        targets = [v for v in self.nodes.values()
                   if v is not src and v.load is not None and v.full(w) and v.load_avg < self.p.low]
        if not targets:
            self._note(src, "no_target", load=round(src.load_avg, 1), low=self.p.low)
            return None
        dst = min(targets, key=lambda v: (v.load_avg, v.name))
        # load = last sample (what N consecutive > HIGH looks at); the rest are window means
        load_avg, dst_load = round(src.load_avg, 1), round(dst.load_avg, 1)
        busy = round(src.busy_avg, 1)
        predicted = round(dst.load_avg + src.busy_avg, 1)
        if self.p.gain_check and predicted >= self.p.high:
            self._note(src, "no_gain", dst=dst.name, load=src.load, load_avg=load_avg,
                       dst_load=dst_load, busy=busy, predicted=predicted, high=self.p.high)
            return None

        d = Decision(src.name, dst.name, src.addr, dst.addr, src.load, dst_load, dst.gw_id)
        self.emit("decide", src=d.src, dst=d.dst, load=d.load, load_avg=load_avg,
                  dst_load=d.dst_load, busy=busy, predicted=predicted, metric=self.p.metric,
                  clients=d.clients, mig_id=d.mig_id, mode=self.p.mode,
                  action=ACTIONS[self.p.mode])
        self.cooldown_until = now_s + self.p.cooldown_s
        for v in self.nodes.values():
            v.forget()
            v.note = ""
        return d

    def _overloaded(self, v: NodeView) -> bool:
        """N consecutive samples > HIGH, or the mean of a full window > HIGH (bursts). The mean
        counts only for a window of at least N samples, so AVG_WINDOW=1 is the rule before #D23."""
        if v.load is None:
            return False
        w = self.p.avg_window
        return v.over >= self.p.n_samples or \
            (w >= self.p.n_samples and v.full(w) and v.load_avg > self.p.high)

    def _ingest(self, v: NodeView, m: dict | None) -> None:
        load = None
        if m is not None:
            try:
                load = float(m[self.p.metric])
            except (KeyError, TypeError, ValueError):
                load = None
        if load is None:
            v.load, v.busy, v.clients = None, 0.0, 0
            v.forget()
            self.emit("sample", node=v.name, reachable=0 if m is None else 1,
                      error="unreachable" if m is None else "no_metric")
            return
        v.load = load
        try:
            v.busy = float(m.get("busy_pct", 0) or 0)
        except (TypeError, ValueError):
            v.busy = 0.0
        v.clients = int(m.get("clients", 0) or 0)
        v.over = v.over + 1 if load > self.p.high else 0
        v.loads.append(load)
        v.busys.append(v.busy)
        extra = {k: m[k] for k in SAMPLE_FIELDS if k in m and k != self.p.metric}
        self.emit("sample", node=v.name, load=load, metric=self.p.metric, over=v.over,
                  load_avg=round(v.load_avg, 1), busy_avg=round(v.busy_avg, 1), **extra)

    def _note(self, v: NodeView, event: str, **fields: object) -> None:
        if v.note != event:                       # once per overload episode and reason
            v.note = event
            self.emit(event, src=v.name, **fields)


# ---------------------------------------------------------------------------
# asyncio HTTP (stdlib, one request per connection, like fog/agent.py)
# ---------------------------------------------------------------------------

async def http_json(host: str, port: int, method: str, path: str, body: dict | None = None,
                    timeout: float = 0.8) -> tuple[int, dict]:
    """One HTTP/1.1 request to [host]:port; returns (status, JSON body). Raises OSError/
    asyncio.TimeoutError/ValueError on failure."""
    async def go() -> tuple[int, dict]:
        reader, writer = await asyncio.open_connection(host, port)
        try:
            data = json.dumps(body).encode() if body is not None else b""
            head = (f"{method} {path} HTTP/1.1\r\nHost: [{host}]:{port}\r\n"
                    "Content-Type: application/json\r\n"
                    f"Content-Length: {len(data)}\r\nConnection: close\r\n\r\n")
            writer.write(head.encode() + data)
            await writer.drain()
            raw = await reader.read()             # server closes after the response
        finally:
            writer.close()
        head_b, _, payload = raw.partition(b"\r\n\r\n")
        status = int(head_b.split(b" ", 2)[1])
        return status, (json.loads(payload) if payload else {})
    return await asyncio.wait_for(go(), timeout)


async def fetch_metrics(nodes: dict[str, str], port: int, timeout: float) -> dict[str, dict | None]:
    async def one(addr: str) -> dict | None:
        try:
            status, m = await http_json(addr, port, "GET", "/metrics", timeout=timeout)
        except (OSError, asyncio.TimeoutError, ValueError, IndexError):
            return None
        return m if status == 200 and isinstance(m, dict) else None
    results = await asyncio.gather(*(one(a) for a in nodes.values()))
    return dict(zip(nodes, results))


async def request_migration(d: Decision, port: int, timeout: float, emit: Emit) -> None:
    """MIG mode: ask the source agent to migrate (SPEC §5.2) and log the answer."""
    body = {"mig_id": d.mig_id, "dst": d.dst_addr, "clients": d.clients}
    try:
        status, resp = await http_json(d.src_addr, port, "POST", "/migrate", body, timeout)
        accepted = bool(resp.get("accepted", False)) if status == 200 else False
        emit("migrate_req", src=d.src, dst=d.dst, mig_id=d.mig_id, status=status,
             accepted=int(accepted), **({"error": resp["error"]} if "error" in resp else {}))
    except (OSError, asyncio.TimeoutError, ValueError, IndexError) as e:
        emit("migrate_req", src=d.src, dst=d.dst, mig_id=d.mig_id, status=0, accepted=0,
             error=type(e).__name__)


async def request_redirect(d: Decision, port: int, timeout: float, emit: Emit) -> None:
    """B1 mode: ask the source agent to send its clients to dst without state (#D22)."""
    body = {"dst": d.dst_addr, "dst_gw_id": d.dst_gw_id, "clients": d.clients}
    try:
        status, resp = await http_json(d.src_addr, port, "POST", "/redirect", body, timeout)
        accepted = bool(resp.get("accepted", False)) if status == 200 else False
        emit("redirect_req", src=d.src, dst=d.dst, mig_id=d.mig_id, status=status,
             accepted=int(accepted), clients=resp.get("clients", 0),
             **({"reason": resp["reason"]} if "reason" in resp else {}),
             **({"error": resp["error"]} if "error" in resp else {}))
    except (OSError, asyncio.TimeoutError, ValueError, IndexError) as e:
        emit("redirect_req", src=d.src, dst=d.dst, mig_id=d.mig_id, status=0, accepted=0,
             error=type(e).__name__)


async def run(nodes: dict[str, str], params: Params, emit: Emit, *, port: int = 8000,
              period_s: float = 1.0, timeout_s: float = 0.8, rounds: int = 0,
              clock: Callable[[], float] = time.monotonic, fetch=fetch_metrics) -> None:
    """Sample every period_s (fixed grid, no drift) and act on decisions. rounds=0: forever.
    `fetch(nodes, port, timeout)` is replaceable for tests."""
    ctrl = Controller(nodes, params, emit)
    tasks: set[asyncio.Task] = set()
    next_t = clock()
    done = 0
    while rounds == 0 or done < rounds:
        samples = await fetch(nodes, port, timeout_s)
        d = ctrl.step(samples, clock())
        if d is not None and params.mode != "B0":
            req = request_migration if params.mode == "MIG" else request_redirect
            t = asyncio.get_running_loop().create_task(req(d, port, 2.0, emit))
            tasks.add(t)
            t.add_done_callback(tasks.discard)
        done += 1
        next_t += period_s
        delay = next_t - clock()
        if delay > 0:
            await asyncio.sleep(delay)
        else:                                     # late (slow round): restart the grid
            next_t = clock()
    if tasks:
        await asyncio.gather(*tasks)


async def main() -> None:
    env = os.environ
    nodes = parse_nodes(env.get("NODES", "fog-a=fd01::10,fog-b=fd01::11"))
    params = Params.from_env(env)
    sink = LineSink(env.get("LOG_FILE", "logs/controller.log"))

    def emit(event: str, **fields: object) -> None:
        sink(format_event("controller", NODE, event, **fields))

    port = int(env.get("AGENT_PORT", 8000))
    period = float(env.get("PERIOD_S", 1.0))
    emit("start", mode=params.mode, metric=params.metric, high=params.high, low=params.low,
         n=params.n_samples, cooldown_s=params.cooldown_s, gain_check=int(params.gain_check),
         avg_window=params.avg_window, period_s=period,
         nodes=",".join(f"{k}={v}" for k, v in nodes.items()))
    await run(nodes, params, emit, port=port, period_s=period,
              timeout_s=float(env.get("HTTP_TIMEOUT_S", 0.8)))


if __name__ == "__main__":
    asyncio.run(main())
