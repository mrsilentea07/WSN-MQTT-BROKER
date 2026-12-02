"""Tests for loadgen.stateload: pseudo-clients that only make broker state."""

import asyncio

from fog.broker import Broker, serve
from fog.mqttsn import GwInfo, Pingresp
from loadgen.fake_sensor import FakeSensor, SensorConfig
from loadgen.stateload import Counts, on_message, run, topic_names, where


def test_topic_names():
    assert topic_names(2001, 3) == ["wsn/2001/t0", "wsn/2001/t1", "wsn/2001/t2"]
    assert topic_names(2001, 0) == []


def test_gwinfo_moves_the_client_and_pingresp_is_counted():
    s = FakeSensor(SensorConfig(broker="fd01::10"))
    c = Counts()
    on_message(s, GwInfo(2, "fd01::11"), c)
    on_message(s, Pingresp(), c)
    assert s.cfg.broker == "fd01::11" and (c.gwinfo, c.pingresp) == (1, 1)
    other = FakeSensor(SensorConfig(broker="fd01::10"))
    assert where([s, other, other]) == "fd01::10:2,fd01::11:1"


def test_state_on_a_real_broker_and_pings():
    events = []

    def emit(event, **fields):
        events.append((event, fields))

    async def go():
        broker = Broker("fog-a", 1, ("::1", 9))
        seen = {}

        async def snapshot_after_setup():
            while not any(e == "sl_ready" for e, _ in events):
                await asyncio.sleep(0.01)
            seen["clients"] = {cid: len(c.topics) for cid, c in broker.state.clients.items()}

        t, _ = await serve(broker, host="::1", port=0)
        port = t.get_extra_info("sockname")[1]
        try:
            peek = asyncio.create_task(snapshot_after_setup())
            summary = await run("::1", 3, 4, 0.5, emit, port=port, ping_s=0.1,
                                report_s=0.2, timeout=0.5)
            await peek
            await asyncio.sleep(0.05)               # DISCONNECTs reach the broker
        finally:
            t.close()
        return summary, seen["clients"], broker

    summary, at_ready, broker = asyncio.run(go())
    assert at_ready == {"n2000": 4, "n2001": 4, "n2002": 4}
    assert len(broker.state.topics) == 12           # wsn/<id>/t<j>, all different
    ready = dict(events)["sl_ready"]
    assert (ready["ok"], ready["failed"], ready["topics"]) == (3, 0, 12)
    assert summary["pings"] >= 3 and summary["pingresp"] >= 3 and summary["gwinfo"] == 0
    assert summary["on"] == "::1:3"
    assert broker.state.clients == {}               # disconnected at the end
    assert [e for e, _ in events][-1] == "sl_done"


def test_stop_file_ends_early(tmp_path):
    stop = tmp_path / "stop"
    events = []

    async def go():
        broker = Broker("fog-a", 1, ("::1", 9))
        t, _ = await serve(broker, host="::1", port=0)
        port = t.get_extra_info("sockname")[1]

        async def stop_soon():
            await asyncio.sleep(0.3)
            stop.touch()
        try:
            asyncio.get_running_loop().create_task(stop_soon())
            t0 = asyncio.get_running_loop().time()
            await run("::1", 2, 1, 30, lambda e, **f: events.append(e), port=port,
                      timeout=0.5, stop_file=str(stop))
            return asyncio.get_running_loop().time() - t0
        finally:
            t.close()

    assert asyncio.run(go()) < 5 and events[-1] == "sl_done"
