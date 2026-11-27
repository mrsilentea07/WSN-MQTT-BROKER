"""Tests for fog/migration.py: migration channel up to pre-copy (SPEC §5, #D17)."""

import asyncio
import json
import socket
import struct

import pytest

from fog.agent import dispatch
from fog.broker import Broker, agent_routes, node_state, serve
from fog.migration import (
    MigrationError, MigrationSource, MigrationTarget, apply, diff, encode_frame, message,
    read_msg, send_msg, serve_migration,
)
from fog.mqttsn import Connect, Publish, Register, SensorData, encode
from loadgen.fake_sensor import FakeSensor, SensorConfig

SUB = ("fd01::30", 1885)


def addr(n: int) -> tuple[str, int]:
    return (f"fd00::2{n:02d}:{n}:{n}:{n}", 1884)


def busy_broker(node="fog-a", gw_id=1, clients=(2, 3)) -> Broker:
    """Broker with clients n<i>, each connected, registered and with one QoS 1 PUBLISH."""
    b = Broker(node, gw_id, SUB, clock=lambda: 1000)
    for i in clients:
        publish(b, i, msg_id=100, seq=1, register=True)
    return b


def publish(b: Broker, i: int, msg_id: int, seq: int, register: bool = False) -> None:
    if register:
        b.handle(encode(Connect(f"n{i}")), addr(i))
        b.handle(encode(Register(0, 1, f"wsn/{i}/data")), addr(i))
    tid = b.state.clients[f"n{i}"].topics and next(iter(b.state.clients[f"n{i}"].topics))
    b.handle(encode(Publish(tid, msg_id, SensorData(i, seq, 0, 2000).pack())), addr(i))


def stream_reader(data: bytes) -> asyncio.StreamReader:
    r = asyncio.StreamReader()
    r.feed_data(data)
    r.feed_eof()
    return r


# --- framing -------------------------------------------------------------------

def test_frame_layout():
    frame = encode_frame({"type": "ACK", "version": 3})
    (length,) = struct.unpack(">I", frame[:4])
    assert length == len(frame) - 4
    assert json.loads(frame[4:]) == {"type": "ACK", "version": 3}


def test_read_msg_round_trip():
    msg = message("ACK", "m1", version=7)

    async def go():
        return await read_msg(stream_reader(encode_frame(msg)), 1.0)

    assert asyncio.run(go()) == msg


@pytest.mark.parametrize("data, reason", [
    (b"", "closed"),
    (b"\x00\x00\x00\x10abc", "closed"),                       # cut in the middle
    (struct.pack(">I", 3) + b"{x}", "bad_json"),
    (struct.pack(">I", 2) + b"[]", "bad_message"),
    (struct.pack(">I", 1 << 30), "too_large"),
])
def test_read_msg_errors(data, reason):
    async def go():
        await read_msg(stream_reader(data), 1.0)

    with pytest.raises(MigrationError) as e:
        asyncio.run(go())
    assert e.value.reason == reason


def test_read_msg_timeout():
    async def go():
        await read_msg(asyncio.StreamReader(), 0.05)          # nothing ever arrives

    with pytest.raises(MigrationError) as e:
        asyncio.run(go())
    assert e.value.reason == "timeout"


# --- diff / apply ----------------------------------------------------------------

def test_diff_same_state_is_empty():
    snap = busy_broker().export_state()
    assert diff(snap, snap) == []


def test_diff_apply_round_trip():
    b = busy_broker()
    old = b.export_state()
    publish(b, 2, msg_id=101, seq=2)                           # n2 changes
    publish(b, 4, msg_id=100, seq=1, register=True)            # new client, new topic
    b.handle(encode(Connect("n3")), addr(3))                   # n3 reconnects (session changes)
    new = b.export_state()
    ops = diff(old, new)
    paths = {o["path"] for o in ops}
    assert paths == {"clients/n2", "clients/n3", "clients/n4", "topics", "next_topic_id"}
    out = apply(old, ops)
    out["version"] = new["version"]
    assert out == new


def test_diff_delete_client():
    b = busy_broker()
    old = b.export_state()
    new = b.export_state(["n2"])
    ops = diff(old, new)
    assert ops == [{"op": "del", "path": "clients/n3"}]
    assert apply(old, ops)["clients"].keys() == {"n2"}


def test_apply_does_not_change_input():
    old = busy_broker().export_state()
    before = json.dumps(old, sort_keys=True)
    apply(old, [{"op": "del", "path": "clients/n2"}])
    assert json.dumps(old, sort_keys=True) == before


@pytest.mark.parametrize("op", [
    {"op": "set", "path": "version", "value": 9},
    {"op": "del", "path": "topics"},
    {"op": "move", "path": "clients/n2"},
])
def test_apply_bad_op(op):
    with pytest.raises(MigrationError) as e:
        apply(busy_broker().export_state(), [op])
    assert e.value.reason == "bad_op"


# --- destination logic (pure) ---------------------------------------------------

def test_target_prepare_snapshot_delta():
    a, b = busy_broker(), Broker("fog-b", 2, SUB)
    t = MigrationTarget(b)
    assert t.handle(message("PREPARE", "m1", clients=["n2", "n3"]))["ok"] is True
    assert t.phase == "SHADOW"
    snap = a.export_state()
    assert t.handle(message("SNAPSHOT", "m1", version=snap["version"], state=snap)) \
        ["version"] == snap["version"]
    publish(a, 2, msg_id=101, seq=2)
    new = a.export_state()
    ack = t.handle(message("DELTA", "m1", from_version=snap["version"],
                           to_version=new["version"], ops=diff(snap, new)))
    assert ack["type"] == "ACK" and ack["version"] == new["version"]
    assert t.shadow == new
    assert b.state.clients == {}                    # live state untouched: shadow only


def test_target_busy_and_client_exists():
    b = busy_broker("fog-b", 2, clients=(5,))
    t = MigrationTarget(b)
    ack = t.handle(message("PREPARE", "m1", clients=["n5"]))
    assert (ack["ok"], ack["reason"]) == (False, "client_exists")
    assert t.handle(message("PREPARE", "m1", clients=["n2"]))["ok"] is True
    ack = t.handle(message("PREPARE", "m2", clients=["n3"]))
    assert (ack["ok"], ack["reason"]) == (False, "busy")
    assert t.mig_id == "m1"                         # the first migration is still there


def test_target_lost_session_is_not_a_conflict():
    b = busy_broker("fog-b", 2, clients=(5,))
    b.state.clients["n5"].state = "LOST"
    assert MigrationTarget(b).handle(message("PREPARE", "m1", clients=["n5"]))["ok"] is True


def test_target_version_mismatch_aborts():
    a = busy_broker()
    t = MigrationTarget(Broker("fog-b", 2, SUB))
    t.handle(message("PREPARE", "m1", clients=["n2"]))
    snap = a.export_state(["n2"])
    t.handle(message("SNAPSHOT", "m1", version=snap["version"], state=snap))
    reply = t.handle(message("DELTA", "m1", from_version=snap["version"] - 1,
                             to_version=snap["version"] + 1, ops=[]))
    assert (reply["type"], reply["reason"], reply["phase"]) == ("ABORT", "version_mismatch",
                                                                "shadow")
    assert (t.phase, t.shadow) == ("IDLE", None)


def test_target_rejects_messages_of_other_migration():
    t = MigrationTarget(Broker("fog-b", 2, SUB))
    reply = t.handle(message("DELTA", "zzz", from_version=0, to_version=1, ops=[]))
    assert (reply["type"], reply["reason"]) == ("ABORT", "no_migration")


def test_target_abort_from_source_resets():
    t = MigrationTarget(Broker("fog-b", 2, SUB))
    t.handle(message("PREPARE", "m1", clients=["n2"]))
    assert t.handle(message("ABORT", "m1", reason="timeout", phase="precopy")) is None
    assert t.phase == "IDLE"


# --- source + destination over TCP on [::1] ----------------------------------------

async def with_target(b: Broker, body):
    """Run `body(target, port)` with a migration server for broker `b` on [::1]."""
    target = MigrationTarget(b)
    server = await serve_migration(target, host="::1", port=0, idle_timeout=2.0)
    port = server.sockets[0].getsockname()[1]
    try:
        return await body(target, port)
    finally:
        server.close()


def test_precopy_over_tcp():
    a = busy_broker(clients=(2, 3, 4))

    async def body(target, port):
        src = MigrationSource(a, port=port)
        reader, writer = await asyncio.open_connection("::1", port)
        res = await src.precopy(reader, writer, "m1", ["n2", "n4"])
        shadow = target.shadow                       # read before the connection closes
        writer.close()
        await asyncio.sleep(0.05)
        return res, shadow, target.phase

    res, shadow, phase_after = asyncio.run(with_target(Broker("fog-b", 2, SUB), body))
    assert shadow["clients"].keys() == {"n2", "n4"}
    assert shadow == a.export_state(["n2", "n4"])
    assert (res.rounds, res.last_ops, res.version) == (1, 0, a.state.version)
    assert res.size_bytes > 0 and res.sent_bytes > res.size_bytes
    assert phase_after == "IDLE"                     # closed before ACTIVATE -> shadow dropped


def test_precopy_carries_changes_made_meanwhile():
    """Traffic between SNAPSHOT and DELTA ends up in the shadow through the DELTA."""
    a = busy_broker()
    real_export = a.export_state
    calls = []

    def export_with_traffic(ids=None):
        calls.append(1)
        if len(calls) == 2:                          # just before the first DELTA
            publish(a, 2, msg_id=101, seq=2)
        return real_export(ids)

    a.export_state = export_with_traffic

    async def body(target, port):
        reader, writer = await asyncio.open_connection("::1", port)
        res = await MigrationSource(a, port=port).precopy(reader, writer, "m1", ["n2", "n3"])
        shadow = target.shadow
        writer.close()
        return res, shadow

    res, shadow = asyncio.run(with_target(Broker("fog-b", 2, SUB), body))
    assert res.last_ops == 1
    assert shadow["clients"]["n2"]["recent_msgids"] == [100, 101]
    assert shadow == real_export(["n2", "n3"])


def test_precopy_repeats_rounds_while_delta_is_big():
    a = busy_broker(clients=(2, 3, 4))
    real_export = a.export_state
    msg_id = [200]

    def export_busy(ids=None):                       # every client changes before every copy
        for i in (2, 3, 4):
            msg_id[0] += 1
            publish(a, i, msg_id=msg_id[0], seq=msg_id[0])
        return real_export(ids)

    a.export_state = export_busy

    async def body(target, port):
        reader, writer = await asyncio.open_connection("::1", port)
        src = MigrationSource(a, port=port, freeze_ops=2, max_rounds=4)
        res = await src.precopy(reader, writer, "m1", ["n2", "n3", "n4"])
        shadow = target.shadow
        writer.close()
        return res, shadow

    res, shadow = asyncio.run(with_target(Broker("fog-b", 2, SUB), body))
    assert (res.rounds, res.last_ops) == (4, 3)      # never small enough: stops at K rounds
    assert shadow["version"] == res.version


def test_run_refused_when_client_exists_on_destination():
    a = busy_broker()

    async def body(target, port):
        src = MigrationSource(a, port=port)
        res = await src.run("m1", "::1", ["n2"])
        return res, src.phase

    res, phase = asyncio.run(with_target(busy_broker("fog-b", 2, clients=(2,)), body))
    assert res is None and phase == "SERVING"


def test_run_connect_failed():
    async def go():
        src = MigrationSource(busy_broker(), port=1, reply_timeout=0.5)   # nobody listens
        return await src.run("m1", "::1", ["n2"]), src.phase

    assert asyncio.run(go()) == (None, "SERVING")


def test_source_times_out_on_silent_destination(capsys):
    async def go():
        async def silent(reader, writer):            # accepts, never answers
            await asyncio.sleep(2)
            writer.close()

        server = await asyncio.start_server(silent, "::1", 0)
        port = server.sockets[0].getsockname()[1]
        src = MigrationSource(busy_broker(), port=port, reply_timeout=0.2)
        res = await src.run("m1", "::1", ["n2"])
        server.close()
        return res

    assert asyncio.run(go()) is None
    out = capsys.readouterr().out
    assert "mig_abort - mig_id=m1 reason=timeout phase=preparing" in out


# --- POST /migrate ----------------------------------------------------------------

def test_migrate_route_validation():
    a = busy_broker()
    routes = agent_routes(a, proto=None, state=lambda: "ACTIVE", migration=MigrationSource(a))
    assert dispatch(routes, "POST", "/migrate", b'{"clients": "all"}')[0] == 400
    assert dispatch(routes, "POST", "/migrate", b'{"dst": "fd01::11", "clients": 5}')[0] == 400
    status, body = dispatch(routes, "POST", "/migrate", b'{"dst": "fd01::11", "clients": ["n9"]}')
    assert (status, body["accepted"], body["reason"]) == (200, False, "unknown_clients")
    assert ("POST", "/migrate") not in agent_routes(a, None, lambda: "ACTIVE")


def test_migrate_route_no_clients():
    b = Broker("fog-a", 1, SUB)
    routes = agent_routes(b, None, lambda: "ACTIVE", MigrationSource(b))
    _, body = dispatch(routes, "POST", "/migrate", b'{"dst": "::1", "clients": "all"}')
    assert (body["accepted"], body["reason"]) == (False, "no_clients")


def test_migrate_route_runs_precopy_in_background():
    a = busy_broker()
    a.state.clients["n3"].state = "LOST"             # "all" = ACTIVE clients only

    async def body(target, port):
        src = MigrationSource(a, port=port, quiet_s=0.05)
        routes = agent_routes(a, None, lambda: node_state(src, target), src)
        req = json.dumps({"mig_id": "m1", "dst": "::1", "clients": "all"}).encode()
        status, resp = dispatch(routes, "POST", "/migrate", req)
        second = dispatch(routes, "POST", "/migrate", req)[1]
        state_during = node_state(src, target)
        res = await src.task
        return status, resp, second, state_during, res, src.phase

    status, resp, second, state_during, res, phase = asyncio.run(
        with_target(Broker("fog-b", 2, SUB), body))
    assert (status, resp["accepted"], resp["mig_id"]) == (200, True, "m1")
    assert (second["accepted"], second["reason"]) == (False, "busy")
    assert state_during == "PREPARING"
    assert res is not None and res.precopy.rounds == 1 and phase == "SERVING"
    assert a.state.clients.keys() == {"n3"}          # n2 migrated and released, LOST n3 stays


# --- with fake sensors over UDP: the broker keeps serving during pre-copy ---------------

def test_precopy_while_fake_sensors_publish():
    async def go():
        a = Broker("fog-a", 1, None)                 # no subscriber: forwards are dropped
        transport, _ = await serve(a, host="::1", port=0)
        a_port = transport.get_extra_info("sockname")[1]
        sensors = [FakeSensor(SensorConfig(broker="::1", port=a_port, node_id=100 + i,
                                           local_port=0, timeout=0.5)) for i in range(5)]
        for s in sensors:
            await s.start()
            await s.connect()
            await s.register()

        async def traffic():
            acked = 0
            for seq in range(1, 21):
                rtts = await asyncio.gather(*(s.publish(seq, seq) for s in sensors))
                acked += sum(r is not None for r in rtts)
                await asyncio.sleep(0.01)
            return acked

        async def body(target, port):
            pub = asyncio.create_task(traffic())
            await asyncio.sleep(0.05)
            src = MigrationSource(a, port=port)
            reader, writer = await asyncio.open_connection("::1", port)
            res = await src.precopy(reader, writer, "m1", src.resolve_clients("all"))
            shadow = target.shadow
            writer.close()
            return res, shadow, await pub

        try:
            return await with_target(Broker("fog-b", 2, SUB), body)
        finally:
            for s in sensors:
                s.close()
            transport.close()

    res, shadow, acked = asyncio.run(go())
    assert acked == 100                              # every PUBLISH acked during the migration
    assert shadow["clients"].keys() == {f"n{100 + i}" for i in range(5)}
    assert shadow["version"] == res.version


# =================================================================================
# Friday: FREEZE -> final DELTA -> ACTIVATE -> FORWARD -> RELEASE, rollback (#D19)
# =================================================================================

from fog.mqttsn import GwInfo, Puback, decode   # noqa: E402


def sends_to(sends, a):
    return [decode(d) for d, dst in sends if dst == a]


# --- broker: freeze / unfreeze / release / adopt ------------------------------------

def test_freeze_holds_only_the_frozen_clients():
    b = busy_broker()
    b.freeze(["n2"])
    pub2 = encode(Publish(1, 101, SensorData(2, 2, 0, 2000).pack()))
    pub3 = encode(Publish(2, 101, SensorData(3, 2, 0, 2000).pack()))
    assert b.handle(pub2, addr(2)) == []                       # held, no PUBACK
    assert sends_to(b.handle(pub3, addr(3)), addr(3)) == [Puback(2, 101)]   # n3 still served
    assert b.held == [(pub2, addr(2))]
    replay = b.unfreeze()                                      # rollback
    assert sends_to(replay, addr(2)) == [Puback(1, 101)]
    assert b.held == [] and b.handle(pub2, addr(2))            # processed again (dup ack)


def test_release_forgets_the_clients():
    b = busy_broker()
    b.freeze(["n2"])
    b.handle(encode(Publish(1, 102, b"x")), addr(2))
    v = b.state.version
    b.release(["n2"])
    assert b.state.clients.keys() == {"n3"} and b.held == [] and b.state.version == v + 1
    assert b.handle(encode(Publish(1, 103, b"x")), addr(2)) == []   # not_connected now


def test_adopt_merges_instead_of_replacing():
    a = busy_broker(clients=(2, 3))                  # topics wsn/2/data=1, wsn/3/data=2
    b = Broker("fog-b", 2, SUB, clock=lambda: 5000)
    b.handle(encode(Connect("n7")), addr(7))
    b.handle(encode(Register(0, 1, "wsn/7/data")), addr(7))   # B: wsn/7/data = 1 (clash with A)
    b.state.clients["n7"].state = "ACTIVE"
    adopted = b.adopt(a.export_state())
    assert sorted(adopted) == ["n2", "n3"]
    assert b.state.clients.keys() == {"n2", "n3", "n7"}
    assert b.state.topics["wsn/7/data"] == 1 and b.state.topics["wsn/3/data"] == 2
    assert b.state.next_topic_id == 3
    assert all(b.state.clients[c].last_seen_ms == 5000 for c in ("n2", "n3"))
    # n2 publishes on B with the TopicId it got from A: works, no REGISTER
    out = b.handle(encode(Publish(1, 150, SensorData(2, 9, 0, 1).pack())), addr(2))
    assert sends_to(out, addr(2)) == [Puback(1, 150)]
    assert json.loads(next(d for d, dst in out if dst == SUB))["topic"] == "wsn/2/data"
    # a new REGISTER on B never reuses an id a migrated client already has
    out = b.handle(encode(Register(0, 2, "wsn/2/extra")), addr(2))
    assert decode(out[0][0]).topic_id == 3


def test_adopt_replaces_an_old_lost_session():
    a = busy_broker(clients=(2,))
    b = busy_broker("fog-b", 2, clients=(2,))
    b.state.clients["n2"].state = "LOST"
    b.adopt(a.export_state())
    assert b.state.clients["n2"].state == "ACTIVE"


# --- destination logic (pure) ----------------------------------------------------

def run_to_activate(a: Broker, t: MigrationTarget, ids: list[str]) -> dict:
    t.handle(message("PREPARE", "m1", clients=ids))
    snap = a.export_state(ids)
    t.handle(message("SNAPSHOT", "m1", version=snap["version"], state=snap))
    assert t.handle(message("FREEZE", "m1")) is None
    t.handle(message("DELTA", "m1", from_version=snap["version"], to_version=snap["version"],
                     ops=[]))
    return t.handle(message("ACTIVATE", "m1", final_version=snap["version"]))


def test_target_full_sequence():
    a = busy_broker()
    b = Broker("fog-b", 2, SUB, gw_addr="fd01::11")
    t = MigrationTarget(b)
    assert run_to_activate(a, t, ["n2", "n3"])["type"] == "ACTIVATE_ACK"
    assert t.phase == "ACTIVE" and b.state.clients.keys() == {"n2", "n3"}
    gw = [decode(d) for d, _ in t.out_paced]
    assert gw == [GwInfo(2, "fd01::11")] * 2                    # unicast GWINFO to each client
    pub = encode(Publish(1, 101, SensorData(2, 2, 0, 2000).pack()))
    assert t.handle(message("FORWARD", "m1", src_addr=addr(2)[0], src_port=addr(2)[1],
                            payload_hex=pub.hex())) is None
    assert sends_to(t.out_now, addr(2)) == [Puback(1, 101)]    # B answers the sensor directly
    assert t.handle(message("RELEASE", "m1")) is None
    assert t.phase == "IDLE" and b.state.clients.keys() == {"n2", "n3"}


def test_target_activate_with_wrong_version_aborts_and_keeps_state():
    a = busy_broker()
    b = Broker("fog-b", 2, SUB)
    t = MigrationTarget(b)
    t.handle(message("PREPARE", "m1", clients=["n2"]))
    snap = a.export_state(["n2"])
    t.handle(message("SNAPSHOT", "m1", version=snap["version"], state=snap))
    reply = t.handle(message("ACTIVATE", "m1", final_version=snap["version"] + 5))
    assert (reply["type"], reply["reason"]) == ("ABORT", "version_mismatch")
    assert b.state.clients == {} and t.phase == "IDLE"


def test_target_closed_after_activate_keeps_clients():
    a = busy_broker()
    b = Broker("fog-b", 2, SUB)
    t = MigrationTarget(b)
    run_to_activate(a, t, ["n2"])
    t.reset("closed")                                # no rollback after ACTIVATE (SPEC §5.4)
    assert b.state.clients.keys() == {"n2"} and t.phase == "IDLE"


# --- whole migration over TCP + UDP with fake sensors ---------------------------------

class SubSink(asyncio.DatagramProtocol):
    def __init__(self):
        self.docs = []

    def datagram_received(self, data, addr):
        self.docs.append(json.loads(data))


async def two_brokers_and_sensors(n=5, target_cls=MigrationTarget):
    """fog-a and fog-b on [::1] (UDP + migration server on B), a subscriber, n fake sensors on A."""
    loop = asyncio.get_running_loop()
    sub_t, sink = await loop.create_datagram_endpoint(SubSink, local_addr=("::1", 0),
                                                      family=socket.AF_INET6)
    sub = ("::1", sub_t.get_extra_info("sockname")[1])
    a, b = Broker("fog-a", 1, sub), Broker("fog-b", 2, sub, gw_addr="::1")
    a_t, _ = await serve(a, host="::1", port=0)
    b_t, _ = await serve(b, host="::1", port=0)

    def sender(t):
        return lambda sends: [t.sendto(d, dst) for d, dst in sends]

    target = target_cls(b, send_now=sender(b_t), send_paced=None)
    server = await serve_migration(target, host="::1", port=0, idle_timeout=2.0)
    a_port = a_t.get_extra_info("sockname")[1]
    sensors = [FakeSensor(SensorConfig(broker="::1", port=a_port, node_id=100 + i,
                                       local_port=0, timeout=0.5)) for i in range(n)]
    for s in sensors:
        await s.start()
        await s.connect()
        await s.register()
    env = {"a": a, "b": b, "a_t": a_t, "target": target, "sink": sink, "sensors": sensors,
           "mig_port": server.sockets[0].getsockname()[1], "send_a": sender(a_t)}

    def close():
        for s in sensors:
            s.close()
        for t in (a_t, b_t, sub_t):
            t.close()
        server.close()

    return env, close


async def traffic(sensors, rounds=30, gap=0.01):
    acked = 0
    for seq in range(1, rounds + 1):
        rtts = await asyncio.gather(*(s.publish(seq, seq) for s in sensors))
        acked += sum(r is not None for r in rtts)
        await asyncio.sleep(gap)
    return acked


def received(sink):
    keys = [(d["client"], d["data_hex"]) for d in sink.docs]
    return len(keys), len(set(keys))


def test_live_migration_with_fake_sensors_no_loss_no_dup():
    async def go():
        env, close = await two_brokers_and_sensors()
        try:
            pub = asyncio.create_task(traffic(env["sensors"]))
            await asyncio.sleep(0.1)
            src = MigrationSource(env["a"], port=env["mig_port"], udp_send=env["send_a"],
                                  quiet_s=0.3, tfwd_s=3.0)
            res = await src.run("m1", "::1", src.resolve_clients("all"))
            acked = await pub
            await asyncio.sleep(0.1)
            return env, res, acked
        finally:
            close()

    env, res, acked = asyncio.run(go())
    assert acked == 150                                   # 5 sensors x 30, all acked
    total, unique = received(env["sink"])
    assert (total, unique) == (150, 150)                  # no loss, no duplicate at the subscriber
    assert env["a"].state.clients == {}                   # released on A
    assert env["b"].state.clients.keys() == {f"n{100 + i}" for i in range(5)}
    assert res.forwarded > 0 and res.forward_end in ("quiet", "tfwd")
    assert res.downtime_ms < 500
    vias = {d["via"] for d in env["sink"].docs}
    assert vias == {"fog-a", "fog-b"}                     # forwarded ones were handled by B


def test_rollback_when_activate_fails_keeps_clients_on_a():
    class FailingTarget(MigrationTarget):
        def _on_activate(self, msg, mig_id):
            raise MigrationError("disk_full")

    async def go():
        env, close = await two_brokers_and_sensors(target_cls=FailingTarget)
        try:
            pub = asyncio.create_task(traffic(env["sensors"], rounds=20))
            await asyncio.sleep(0.1)
            src = MigrationSource(env["a"], port=env["mig_port"], udp_send=env["send_a"])
            res = await src.run("m1", "::1", src.resolve_clients("all"))
            acked = await pub
            return env, res, acked, src.phase
        finally:
            close()

    env, res, acked, phase = asyncio.run(go())
    assert res is None and phase == "SERVING"
    assert acked == 100
    assert received(env["sink"]) == (100, 100)
    assert len(env["a"].state.clients) == 5 and env["b"].state.clients == {}
    assert env["a"].held == [] and not env["a"]._frozen


def test_migrate_twice_back_and_forth():
    """A -> B, then B -> A again: the old LOST/absent sessions do not block the way back."""
    async def go():
        env, close = await two_brokers_and_sensors(n=2)
        try:
            a, b = env["a"], env["b"]
            src_a = MigrationSource(a, port=env["mig_port"], quiet_s=0.05)
            assert await src_a.run("m1", "::1", ["n100", "n101"]) is not None
            back_target = MigrationTarget(a)
            server = await serve_migration(back_target, host="::1", port=0)
            src_b = MigrationSource(b, port=server.sockets[0].getsockname()[1], quiet_s=0.05)
            res = await src_b.run("m2", "::1", ["n100", "n101"])
            server.close()
            return a, b, res
        finally:
            close()

    a, b, res = asyncio.run(go())
    assert res is not None
    assert a.state.clients.keys() == {"n100", "n101"} and b.state.clients == {}
