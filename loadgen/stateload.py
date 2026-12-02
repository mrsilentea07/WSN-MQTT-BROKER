"""Pseudo-clients that only make broker state (plan Tue 1 Dec, person B: migration time as a
function of the state size, Sweep 2).

    docker exec -d loadgen python -m loadgen.stateload --broker fd01::10 --clients 200 \
        --topics 10 --duration 600

K clients (ids from 2000, so they never clash with motes or other fake sensors), each CONNECT
(keepalive) + REGISTER T topics `wsn/<id>/t<j>`, then idle: a PINGREQ every PING_S s (random
first offset) to its current broker, so the session never becomes LOST. They publish nothing:
the state grows, the traffic stays small, and the migration numbers show the cost of the state
alone.

It ends after --duration s or as soon as --stop-file exists (experiments/state_sweep.sh), with a
DISCONNECT from every client, so the next measurement starts from an empty state.

A GWINFO switches the client's broker to the address in it (like the motes in MIG mode, SPEC §3.5),
so after a migration the pings go to the new broker and the session lives on there.

Log (SPEC §8, component `loadgen`, node `sl`, stdout + LOG_FILE): sl_start clients= topics=
keepalive= ping_s=, sl_ready ok= failed= topics= ms= (setup done), sl_tick every report_s s:
pings= pingresp= gwinfo= on=<addr>:<count>,..., sl_done (same fields).
"""

from __future__ import annotations

import argparse
import asyncio
import os
import random
import sys
import time
from collections import Counter
from dataclasses import dataclass

from fog.eventlog import LineSink, format_event
from fog.mqttsn import GwInfo, Pingreq, Pingresp
from loadgen.fake_sensor import FakeSensor, SensorConfig, SensorError

NODE = "sl"
FIRST_ID = 2000


@dataclass
class Counts:
    pings: int = 0
    pingresp: int = 0
    gwinfo: int = 0


def topic_names(node_id: int, topics: int) -> list[str]:
    return [f"wsn/{node_id}/t{j}" for j in range(topics)]


async def setup(sensor: FakeSensor, topics: int, gate: asyncio.Semaphore) -> bool:
    """CONNECT + REGISTER every topic; False (socket closed) if any step fails."""
    async with gate:                         # a few clients at a time: no burst into the queue
        await sensor.start()
        try:
            await sensor.connect(quiet=True)
            for name in topic_names(sensor.cfg.node_id, topics):
                await sensor.register(name, quiet=True)
            return True
        except SensorError:
            sensor.close()
            return False


def on_message(sensor: FakeSensor, msg: object, counts: Counts) -> None:
    """A GWINFO moves the client to the broker in it; a PINGRESP is counted."""
    if isinstance(msg, GwInfo):
        sensor.cfg.broker = msg.gw_addr
        counts.gwinfo += 1
    elif isinstance(msg, Pingresp):
        counts.pingresp += 1


async def _receive(sensor: FakeSensor, counts: Counts) -> None:
    while True:
        on_message(sensor, await sensor.inbox.get(), counts)


async def _pinger(sensor: FakeSensor, ping_s: float, counts: Counts) -> None:
    await asyncio.sleep(random.uniform(0, ping_s))
    while True:
        sensor._send(Pingreq())
        counts.pings += 1
        await asyncio.sleep(ping_s)


def where(sensors: list[FakeSensor]) -> str:
    """'fd01::10:120,fd01::11:80': clients per current broker."""
    return ",".join(f"{a}:{n}" for a, n in sorted(Counter(s.cfg.broker for s in sensors).items()))


async def run(broker: str, clients: int, topics: int, duration_s: float, emit, *,
              port: int = 1884, keepalive: int = 120, ping_s: float = 60.0,
              first_id: int = FIRST_ID, parallel: int = 20, report_s: float = 10.0,
              timeout: float = 2.0, stop_file: str | None = None) -> dict[str, object]:
    """Set up, idle for duration_s (or until stop_file exists, checked every 0.2 s), DISCONNECT."""
    if clients < 1 or topics < 0 or ping_s <= 0:
        raise ValueError("need clients >= 1, topics >= 0, ping_s > 0")
    emit("sl_start", clients=clients, topics=topics, keepalive=keepalive, ping_s=ping_s)
    sensors = [FakeSensor(SensorConfig(broker, port, first_id + i, local_port=0,
                                       keepalive=keepalive, timeout=timeout))
               for i in range(clients)]
    t0 = time.monotonic()
    gate = asyncio.Semaphore(parallel)
    ok = await asyncio.gather(*(setup(s, topics, gate) for s in sensors))
    active = [s for s, good in zip(sensors, ok) if good]
    emit("sl_ready", ok=len(active), failed=clients - len(active), topics=len(active) * topics,
         ms=round((time.monotonic() - t0) * 1000))

    counts = Counts()
    tasks = [asyncio.create_task(_receive(s, counts)) for s in active]
    tasks += [asyncio.create_task(_pinger(s, ping_s, counts)) for s in active]

    def report() -> dict[str, object]:
        return {"pings": counts.pings, "pingresp": counts.pingresp, "gwinfo": counts.gwinfo,
                "on": where(active) or "-"}
    try:
        end = time.monotonic() + duration_s
        next_report = time.monotonic() + report_s
        while time.monotonic() < end and not (stop_file and os.path.exists(stop_file)):
            await asyncio.sleep(min(0.2, max(0.0, end - time.monotonic())))
            if time.monotonic() >= next_report:
                emit("sl_tick", **report())
                next_report += report_s
    finally:
        for t in tasks:
            t.cancel()
        for s in active:
            s.disconnect()                       # the next sweep point starts from an empty state
            s.close()
    summary = report()
    emit("sl_done", **summary)
    return summary


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--broker", default="fd01::10")
    p.add_argument("--port", type=int, default=1884)
    p.add_argument("--clients", type=int, default=100)
    p.add_argument("--topics", type=int, default=1, help="topics per client")
    p.add_argument("--duration", type=float, default=600, help="seconds after setup")
    p.add_argument("--keepalive", type=int, default=120)
    p.add_argument("--ping", type=float, default=60, help="PINGREQ period per client (s)")
    p.add_argument("--first-id", type=int, default=FIRST_ID)
    p.add_argument("--stop-file", help="stop (DISCONNECT all) as soon as this file exists")
    a = p.parse_args(argv)
    sink = LineSink(os.environ.get("LOG_FILE", "logs/loadgen.log"))

    def emit(event: str, **fields: object) -> None:
        sink(format_event("loadgen", NODE, event, **fields))

    asyncio.run(run(a.broker, a.clients, a.topics, a.duration, emit, port=a.port,
                    keepalive=a.keepalive, ping_s=a.ping, first_id=a.first_id,
                    stop_file=a.stop_file))
    return 0


if __name__ == "__main__":
    sys.exit(main())
