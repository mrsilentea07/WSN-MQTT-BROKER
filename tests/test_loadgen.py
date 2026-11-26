"""Tests for loadgen/openloop.py (Stats + a short run against a scripted broker on [::1])
and loadgen/stress.py."""

import asyncio
import time

import pytest

from fog.mqttsn import (
    Connack, Connect, Puback, Publish, Regack, Register, ReturnCode, decode, encode,
)
from loadgen import stress
from loadgen.openloop import Stats, run


# --------------------------------------------------------------------------- Stats

def test_stats_ack_and_rtt():
    s = Stats(ack_timeout_s=5)
    s.on_sent(0, 1, now=10.0)
    s.on_sent(1, 1, now=10.0)                   # same MsgId, other client: separate entry
    s.on_puback(0, 1, now=10.05)
    p = s.period()
    assert (p["sent"], p["acked"], p["lost"], p["pending"]) == (2, 1, 0, 1)
    assert p["rtt_p50_ms"] == pytest.approx(50.0)


def test_stats_expire_late_and_duplicate_puback():
    s = Stats(ack_timeout_s=1)
    s.on_sent(0, 7, now=0.0)
    s.expire(now=0.5)
    assert s.lost == 0
    s.expire(now=1.5)
    assert (s.lost, len(s.pending)) == (1, 0)
    s.on_puback(0, 7, now=2.0)                  # late PUBACK: already counted as lost
    assert s.acked == 0
    assert s.summary()["lost"] == 1


def test_stats_qos0_not_pending():
    s = Stats()
    s.on_sent(0, 0, now=0.0)
    assert s.sent == 1 and not s.pending


def test_stats_period_resets():
    s = Stats()
    s.on_sent(0, 1, now=0.0)
    s.period()
    assert s.period()["sent"] == 0
    assert s.summary()["sent"] == 1


# --------------------------------------------------------------------------- run()

class Broker(asyncio.DatagramProtocol):
    """Answers CONNECT/REGISTER; PUBACKs only every `ack_every`-th PUBLISH."""

    def __init__(self, ack_every: int = 1):
        self.ack_every = ack_every
        self.publishes = []

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        msg = decode(data)
        reply = None
        if isinstance(msg, Connect):
            reply = Connack(ReturnCode.ACCEPTED)
        elif isinstance(msg, Register):
            reply = Regack(5, msg.msg_id)
        elif isinstance(msg, Publish):
            self.publishes.append((addr, msg))
            if msg.flags.qos == 1 and len(self.publishes) % self.ack_every == 0:
                reply = Puback(msg.topic_id, msg.msg_id)
        if reply is not None:
            self.transport.sendto(encode(reply), addr)


async def scenario(broker: Broker, **kw):
    loop = asyncio.get_running_loop()
    transport, _ = await loop.create_datagram_endpoint(lambda: broker, local_addr=("::1", 0))
    port = transport.get_extra_info("sockname")[1]
    try:
        return await run("::1", port=port, ack_timeout_s=0.3, report_s=0.2, **kw)
    finally:
        transport.close()


def test_run_sends_at_rate_round_robin():
    broker = Broker()
    t0 = time.monotonic()
    summary = asyncio.run(scenario(broker, clients=3, rate=60, duration_s=0.5))
    assert summary["sent"] == pytest.approx(30, abs=2)        # rate × duration
    assert summary["acked"] == summary["sent"] and summary["lost"] == 0
    assert len({addr for addr, _ in broker.publishes}) == 3   # 3 clients, own ports
    assert all(p.flags.dup is False for _, p in broker.publishes)  # no retransmissions
    assert time.monotonic() - t0 < 2


def test_run_open_loop_counts_losses():
    broker = Broker(ack_every=2)                # broker answers only half
    summary = asyncio.run(scenario(broker, clients=2, rate=40, duration_s=0.5))
    assert summary["sent"] == len(broker.publishes)           # did not slow down
    assert summary["acked"] + summary["lost"] == summary["sent"]
    assert summary["lost"] == pytest.approx(summary["sent"] / 2, abs=1)


def test_run_qos0():
    broker = Broker()
    summary = asyncio.run(scenario(broker, clients=1, rate=20, duration_s=0.3, qos=0))
    assert summary["acked"] == 0 and summary["lost"] == 0 and summary["sent"] > 0


# --------------------------------------------------------------------------- stress

def test_stress_duty_cycle():
    t0, c0 = time.monotonic(), time.process_time()
    slots = stress.stress(0.5, 0.4, slot_s=0.05)
    wall, cpu = time.monotonic() - t0, time.process_time() - c0
    assert slots == pytest.approx(8, abs=1)
    assert 0.3 < cpu / wall < 0.7


def test_stress_bad_load():
    with pytest.raises(ValueError):
        stress.stress(0, 1)
