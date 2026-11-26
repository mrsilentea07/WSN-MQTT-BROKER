"""Open-loop MQTT-SN load: N fake clients sending R PUBLISH/s in total (loadgen scenario β).

Unlike fake_sensor.run() (closed loop: the next PUBLISH waits for the PUBACK, so the rate drops
by itself when the broker is slow), here the send times are fixed in advance: message k leaves
at t0 + k/R, round robin over the clients, whatever the broker does. When the broker cannot keep
up, its queue and latency grow and, at QUEUE_MAX, it drops (#D13). That is the overload B0
has to "suffer" in M3.

No retransmissions: a PUBLISH whose PUBACK has not arrived after --ack-timeout s counts as lost.

    docker exec loadgen python -m loadgen.openloop --broker fd01::10 --clients 20 \
        --rate 100 --duration 120 [--delay 60] [--qos 1]

Client IDs: n<first_id + i> (default 1000+), so they never clash with motes or fake_sensor.
Log (SPEC §8, component `loadgen`, node `ol`), one line per report period and a summary:
    ol_start clients= rate= qos= duration_s= | ol_connect ok= failed=
    ol_tick sent= acked= lost= pending= rtt_p50_ms= rtt_p95_ms=      (values of that period)
    ol_done sent= acked= lost= rtt_p50_ms= rtt_p95_ms=               (whole run)
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
import time
from dataclasses import dataclass, field

from fog.eventlog import log_event
from fog.metrics import percentile
from fog.mqttsn import Puback
from loadgen.fake_sensor import FakeSensor, SensorConfig, SensorError

NODE = "ol"


@dataclass
class Stats:
    """PUBLISH bookkeeping. Pure (times are passed in), so it is tested without sockets."""
    ack_timeout_s: float = 5.0
    pending: dict[tuple[int, int], float] = field(default_factory=dict)  # (client, msg_id) -> t
    sent: int = 0
    acked: int = 0
    lost: int = 0
    rtts_ms: list[float] = field(default_factory=list)      # current period
    all_rtts_ms: list[float] = field(default_factory=list)  # whole run
    _period: dict[str, int] = field(default_factory=lambda: {"sent": 0, "acked": 0, "lost": 0})

    def on_sent(self, client: int, msg_id: int, now: float) -> None:
        self.sent += 1
        self._period["sent"] += 1
        if msg_id:                                    # QoS 1 only; QoS 0 expects no PUBACK
            self.pending[(client, msg_id)] = now

    def on_puback(self, client: int, msg_id: int, now: float) -> None:
        t = self.pending.pop((client, msg_id), None)
        if t is None:                                 # late (already lost) or duplicate
            return
        self.acked += 1
        self._period["acked"] += 1
        rtt = (now - t) * 1000
        self.rtts_ms.append(rtt)
        self.all_rtts_ms.append(rtt)

    def expire(self, now: float) -> None:
        old = [k for k, t in self.pending.items() if now - t > self.ack_timeout_s]
        for k in old:
            del self.pending[k]
        self.lost += len(old)
        self._period["lost"] += len(old)

    def period(self) -> dict[str, object]:
        """Numbers of the period since the last call, then start a new period."""
        out: dict[str, object] = dict(self._period)
        out["pending"] = len(self.pending)
        out["rtt_p50_ms"] = round(percentile(self.rtts_ms, 50), 1)
        out["rtt_p95_ms"] = round(percentile(self.rtts_ms, 95), 1)
        self._period = {"sent": 0, "acked": 0, "lost": 0}
        self.rtts_ms = []
        return out

    def summary(self) -> dict[str, object]:
        return {"sent": self.sent, "acked": self.acked, "lost": self.lost,
                "rtt_p50_ms": round(percentile(self.all_rtts_ms, 50), 1),
                "rtt_p95_ms": round(percentile(self.all_rtts_ms, 95), 1)}


async def _connect(sensor: FakeSensor) -> bool:
    await sensor.start()
    try:
        await sensor.connect()
        await sensor.register()
        return True
    except SensorError:
        sensor.close()
        return False


async def _receive(idx: int, sensor: FakeSensor, stats: Stats) -> None:
    while True:
        msg = await sensor.inbox.get()
        if isinstance(msg, Puback):
            stats.on_puback(idx, msg.msg_id, time.monotonic())


async def run(broker: str, clients: int, rate: float, duration_s: float, *, port: int = 1884,
              qos: int = 1, first_id: int = 1000, ack_timeout_s: float = 5.0,
              report_s: float = 1.0) -> dict[str, object]:
    if clients < 1 or rate <= 0:
        raise ValueError("need clients >= 1 and rate > 0")
    log_event("loadgen", NODE, "ol_start", clients=clients, rate=rate, qos=qos,
              duration_s=duration_s)
    sensors = [FakeSensor(SensorConfig(broker, port, first_id + i, local_port=0, qos=qos))
               for i in range(clients)]
    ok = await asyncio.gather(*(_connect(s) for s in sensors))
    active = [s for s, good in zip(sensors, ok) if good]
    log_event("loadgen", NODE, "ol_connect", ok=len(active), failed=clients - len(active))
    stats = Stats(ack_timeout_s)
    if not active:
        return stats.summary()

    receivers = [asyncio.create_task(_receive(i, s, stats)) for i, s in enumerate(active)]
    seqs = [0] * len(active)
    t0 = time.monotonic()
    next_report = t0 + report_s
    k = 0
    try:
        while (now := time.monotonic()) < t0 + duration_s:
            # every message whose time has come (catch up after a late wake-up: still open loop)
            while t0 + k / rate <= now:
                i = k % len(active)
                seqs[i] += 1
                msg_id = active[i].publish_nowait(seqs[i], 2000 + seqs[i] % 500)
                stats.on_sent(i, msg_id, now)
                k += 1
            if now >= next_report:
                stats.expire(now)
                log_event("loadgen", NODE, "ol_tick", **stats.period())
                next_report += report_s
            await asyncio.sleep(max(0.0, min(t0 + k / rate, next_report) - time.monotonic()))
        # wait for the last PUBACKs, then everything still pending is lost
        end = time.monotonic() + ack_timeout_s
        while stats.pending and time.monotonic() < end:
            await asyncio.sleep(0.1)
        stats.expire(float("inf"))
        log_event("loadgen", NODE, "ol_tick", **stats.period())
    finally:
        for r in receivers:
            r.cancel()
        for s in active:
            s.disconnect()
            s.close()
    summary = stats.summary()
    log_event("loadgen", NODE, "ol_done", **summary)
    return summary


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--broker", default=os.environ.get("BROKER_ADDR", "fd01::10"))
    p.add_argument("--port", type=int, default=1884)
    p.add_argument("--clients", type=int, default=20)
    p.add_argument("--rate", type=float, default=50.0, help="PUBLISH/s in total")
    p.add_argument("--duration", type=float, default=60.0, help="seconds of load")
    p.add_argument("--delay", type=float, default=0.0, help="seconds to wait before starting")
    p.add_argument("--qos", type=int, choices=(0, 1), default=1)
    p.add_argument("--first-id", type=int, default=1000)
    p.add_argument("--ack-timeout", type=float, default=5.0)
    a = p.parse_args(argv)
    if a.delay > 0:
        time.sleep(a.delay)
    asyncio.run(run(a.broker, a.clients, a.rate, a.duration, port=a.port, qos=a.qos,
                    first_id=a.first_id, ack_timeout_s=a.ack_timeout))
    return 0


if __name__ == "__main__":
    sys.exit(main())
