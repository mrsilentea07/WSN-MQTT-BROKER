"""Tests for fog/broker.py.

1. Broker.handle() with hand-made datagrams (no sockets).
2. End-to-end over [::1]: FakeSensor -> broker (asyncio UDP) -> subscriber socket.
"""

import asyncio
import json

import pytest

from fog.broker import ANNOUNCE_RETRY_MS, ANNOUNCE_TRIES, DUP_WINDOW, Broker, serve
from fog.mqttsn import (
    Connack, Connect, Disconnect, Flags, GwInfo, Pingreq, Pingresp, Puback, Publish, Regack,
    Register, ReturnCode, SensorData, decode, encode,
)
from loadgen.fake_sensor import FakeSensor, SensorConfig

S2 = ("fd00::202:2:2:2", 1884)
S3 = ("fd00::203:3:3:3", 1884)
SUB = ("fd01::30", 1885)


def make_broker() -> Broker:
    return Broker("fog-a", 1, SUB, clock=lambda: 1000)


def send(broker, msg, addr):
    """Feed one message, return the decoded replies to `addr` and the raw forwards."""
    out = broker.handle(encode(msg), addr)
    replies = [decode(d) for d, dst in out if dst == addr]
    forwards = [json.loads(d) for d, dst in out if dst == SUB]
    assert len(replies) + len(forwards) == len(out)
    return replies, forwards


def connect_and_register(broker, addr=S2, cid="n2", topic="wsn/2/data") -> int:
    assert send(broker, Connect(cid), addr)[0] == [Connack(ReturnCode.ACCEPTED)]
    (regack,), _ = send(broker, Register(0, 1, topic), addr)
    assert isinstance(regack, Regack) and regack.return_code == ReturnCode.ACCEPTED
    return regack.topic_id


def payload(node=2, seq=5) -> bytes:
    return SensorData(node, seq, 123456, 2013).pack()


# --- CONNECT ---------------------------------------------------------------

def test_connect_creates_session_and_replies_connack():
    b = make_broker()
    replies, _ = send(b, Connect("n2", 60), S2)
    assert replies == [Connack(ReturnCode.ACCEPTED)]
    s = b.state.clients["n2"]
    assert (s.addr, s.port, s.keepalive, s.state) == (S2[0], S2[1], 60, "ACTIVE")
    assert b.state.version == 1


def test_reconnect_from_new_address_moves_the_session():
    b = make_broker()
    send(b, Connect("n2"), S2)
    new = ("fd00::202:2:2:2", 4000)
    send(b, Connect("n2"), new)
    assert len(b.state.clients) == 1
    assert b.state.clients["n2"].port == 4000
    assert send(b, Register(0, 1, "x"), S2) == ([], [])      # old address is forgotten


# --- REGISTER --------------------------------------------------------------

def test_register_assigns_global_topic_ids():
    b = make_broker()
    t2 = connect_and_register(b, S2, "n2", "wsn/2/data")
    t3 = connect_and_register(b, S3, "n3", "wsn/3/data")
    assert (t2, t3) == (1, 2)
    assert b.state.topics == {"wsn/2/data": 1, "wsn/3/data": 2}
    assert b.state.clients["n3"].topics == {2: "wsn/3/data"}


def test_same_topic_name_gets_same_id():
    b = make_broker()
    t_a = connect_and_register(b, S2, "n2", "shared")
    t_b = connect_and_register(b, S3, "n3", "shared")
    assert t_a == t_b == 1


def test_regack_echoes_msg_id():
    b = make_broker()
    send(b, Connect("n2"), S2)
    (regack,), _ = send(b, Register(0, 4242, "wsn/2/data"), S2)
    assert regack.msg_id == 4242


# --- PUBLISH ---------------------------------------------------------------

def test_publish_qos0_is_forwarded_as_json():
    b = make_broker()
    tid = connect_and_register(b)
    replies, forwards = send(b, Publish(tid, 0, payload(seq=5), Flags(qos=0)), S2)
    assert replies == []
    assert forwards == [{"via": "fog-a", "client": "n2", "topic": "wsn/2/data",
                         "data_hex": payload(seq=5).hex()}]
    assert SensorData.unpack(bytes.fromhex(forwards[0]["data_hex"])).seq == 5


def test_publish_with_unknown_topic_id_gets_puback_invalid_topic():
    b = make_broker()
    connect_and_register(b)
    replies, forwards = send(b, Publish(99, 0, payload(), Flags(qos=0)), S2)
    assert replies == [Puback(99, 0, ReturnCode.INVALID_TOPIC_ID)]
    assert forwards == []


def test_topic_id_of_another_client_is_invalid():
    b = make_broker()
    connect_and_register(b, S2, "n2", "wsn/2/data")     # topic 1 belongs to n2
    send(b, Connect("n3"), S3)
    replies, forwards = send(b, Publish(1, 0, payload(), Flags(qos=0)), S3)
    assert replies[0].return_code == ReturnCode.INVALID_TOPIC_ID and forwards == []


def test_publish_before_connect_is_dropped(capsys):
    b = make_broker()
    assert b.handle(encode(Publish(1, 0, payload(), Flags(qos=0))), S2) == []
    assert "drop - reason=not_connected" in capsys.readouterr().out


# --- QoS 1 -----------------------------------------------------------------

def test_qos1_is_forwarded_and_acked():
    b = make_broker()
    tid = connect_and_register(b)
    replies, forwards = send(b, Publish(tid, 7, payload(seq=5), Flags(qos=1)), S2)
    assert replies == [Puback(tid, 7, ReturnCode.ACCEPTED)]
    assert len(forwards) == 1 and forwards[0]["client"] == "n2"
    assert b.state.clients["n2"].recent_msgids == [7]


def test_qos1_duplicate_is_acked_but_not_forwarded_again(capsys):
    b = make_broker()
    tid = connect_and_register(b)
    send(b, Publish(tid, 7, payload(seq=5), Flags(qos=1)), S2)
    replies, forwards = send(b, Publish(tid, 7, payload(seq=5), Flags(qos=1, dup=True)), S2)
    assert replies == [Puback(tid, 7, ReturnCode.ACCEPTED)]
    assert forwards == []
    assert "broker fog-a dup 5 client=n2 msg_id=7 dup_flag=1" in capsys.readouterr().out


def test_dup_window_remembers_only_the_last_msgids():
    b = make_broker()
    tid = connect_and_register(b)
    for mid in range(1, DUP_WINDOW + 2):          # 17 messages: MsgId 1 falls out
        send(b, Publish(tid, mid, payload(seq=mid), Flags(qos=1)), S2)
    assert b.state.clients["n2"].recent_msgids == list(range(2, DUP_WINDOW + 2))
    _, forwards = send(b, Publish(tid, 1, payload(seq=1), Flags(qos=1)), S2)
    assert len(forwards) == 1                     # forgotten -> treated as new
    _, forwards = send(b, Publish(tid, DUP_WINDOW + 1, payload(), Flags(qos=1)), S2)
    assert forwards == []                         # still remembered -> duplicate


def test_dup_detection_is_per_client():
    b = make_broker()
    t2 = connect_and_register(b, S2, "n2", "wsn/2/data")
    t3 = connect_and_register(b, S3, "n3", "wsn/3/data")
    send(b, Publish(t2, 7, payload(node=2), Flags(qos=1)), S2)
    _, forwards = send(b, Publish(t3, 7, payload(node=3), Flags(qos=1)), S3)
    assert len(forwards) == 1                     # same MsgId, other client: not a dup


def test_qos1_unknown_topic_puback_echoes_msg_id():
    b = make_broker()
    connect_and_register(b)
    replies, forwards = send(b, Publish(99, 42, payload(), Flags(qos=1)), S2)
    assert replies == [Puback(99, 42, ReturnCode.INVALID_TOPIC_ID)] and forwards == []


# --- PINGREQ / keep-alive ----------------------------------------------------

def test_pingreq_gets_pingresp_and_refreshes_last_seen():
    t = [1000]
    b = Broker("fog-a", 1, SUB, clock=lambda: t[0])
    send(b, Connect("n2", 60), S2)
    t[0] = 50_000
    assert send(b, Pingreq(), S2) == ([Pingresp()], [])
    assert b.state.clients["n2"].last_seen_ms == 50_000


def test_keepalive_timeout_marks_client_lost_after_1_5x(capsys):
    t = [0]
    b = Broker("fog-a", 1, SUB, clock=lambda: t[0])
    send(b, Connect("n2", 60), S2)                # lost after 90 s of silence
    t[0] = 90_000
    assert b.tick() == []                         # exactly 1.5x: not yet
    t[0] = 90_001
    assert b.tick() == ["n2"]
    assert b.state.clients["n2"].state == "LOST"
    assert "broker fog-a client_lost - client=n2 silent_ms=90001 keepalive=60" in \
        capsys.readouterr().out
    assert b.tick() == []                         # reported once


def test_traffic_keeps_client_alive():
    t = [0]
    b = Broker("fog-a", 1, SUB, clock=lambda: t[0])
    send(b, Connect("n2", 60), S2)
    for t[0] in range(60_000, 400_000, 60_000):   # a PINGREQ every 60 s
        send(b, Pingreq(), S2)
        assert b.tick() == []
    assert b.state.clients["n2"].state == "ACTIVE"


def test_lost_client_is_dropped_until_it_reconnects(capsys):
    t = [0]
    b = Broker("fog-a", 1, SUB, clock=lambda: t[0])
    tid = connect_and_register(b)
    t[0] = 100_000
    b.tick()
    assert send(b, Publish(tid, 0, payload(), Flags(qos=0)), S2) == ([], [])
    assert send(b, Pingreq(), S2) == ([], [])
    assert "drop - reason=client_lost client=n2" in capsys.readouterr().out
    assert send(b, Connect("n2"), S2)[0] == [Connack(ReturnCode.ACCEPTED)]
    assert b.state.clients["n2"].state == "ACTIVE"


def test_keepalive_zero_never_expires():
    t = [0]
    b = Broker("fog-a", 1, SUB, clock=lambda: t[0])
    send(b, Connect("n2", 0), S2)
    t[0] = 10**9
    assert b.tick() == []


# --- other -----------------------------------------------------------------

def test_disconnect_removes_session():
    b = make_broker()
    connect_and_register(b)
    send(b, Disconnect(), S2)
    assert b.state.clients == {}
    assert b.handle(encode(Register(0, 2, "x")), S2) == []


def test_garbage_is_dropped_with_codec_reason(capsys):
    b = make_broker()
    assert b.handle(b"\x05\x0c\x00", S2) == []
    assert "drop - reason=bad_length" in capsys.readouterr().out


def test_unsupported_type_is_dropped(capsys):
    b = make_broker()
    send(b, Connect("n2"), S2)
    assert send(b, Connack(), S2) == ([], [])     # a client never sends CONNACK
    assert "reason=unsupported_connack" in capsys.readouterr().out


def test_version_counts_state_changes():
    b = make_broker()
    connect_and_register(b)                   # CONNECT + REGISTER
    send(b, Disconnect(), S2)
    assert b.state.version == 3


def test_stats_and_last_seen():
    t = [1000]
    b = Broker("fog-a", 1, SUB, clock=lambda: t[0])
    tid = connect_and_register(b)
    t[0] = 5000
    send(b, Publish(tid, 0, payload(), Flags(qos=0)), S2)
    s = b.state.clients["n2"]
    assert s.last_seen_ms == 5000
    assert s.stats == {"rx": 3, "tx": 2}       # rx: CONNECT, REGISTER, PUBLISH; tx: CONNACK, REGACK


# --- snapshot export/import (SPEC §4) --------------------------------------

def busy_broker() -> Broker:
    """n2 and n3 connected, registered, n2 has sent two QoS 1 PUBLISHes."""
    b = make_broker()
    t2 = connect_and_register(b, S2, "n2", "wsn/2/data")
    connect_and_register(b, S3, "n3", "wsn/3/data")
    for mid in (101, 102):
        send(b, Publish(t2, mid, payload(2, mid)), S2)
    return b


def test_export_import_round_trip():                       # SPEC: import(export(s)) == s
    a = busy_broker()
    snap = a.export_state()
    b = make_broker()
    b.import_state(snap)
    assert b.state == a.state
    assert b.export_state() == snap


def test_snapshot_survives_json():                          # int keys -> "1" -> int again
    a = busy_broker()
    text = json.dumps(a.export_state())
    b = make_broker()
    b.import_state(json.loads(text))
    assert b.state == a.state
    assert b.state.clients["n2"].topics == {1: "wsn/2/data"}


def test_snapshot_format_matches_spec():
    snap = busy_broker().export_state()
    assert set(snap) == {"version", "gw_id", "next_topic_id", "topics", "clients",
                         "outbound_queue"}
    assert set(snap["clients"]["n2"]) == {"addr", "port", "keepalive", "last_seen_ms",
                                          "state", "topics", "recent_msgids",
                                          "inflight_out", "stats"}
    assert snap["clients"]["n2"]["recent_msgids"] == [101, 102]


def test_export_selected_clients_only():                    # partial
    snap = busy_broker().export_state(["n3"])
    assert list(snap["clients"]) == ["n3"]
    assert snap["topics"] == {"wsn/2/data": 1, "wsn/3/data": 2}   # global map goes whole


def test_export_unknown_client_raises():
    with pytest.raises(KeyError):
        busy_broker().export_state(["n9"])


def test_imported_client_publishes_without_connect_or_register():
    b = Broker("fog-b", 2, SUB, clock=lambda: 2000)
    b.import_state(busy_broker().export_state())
    replies, fwds = send(b, Publish(1, 103, payload(2, 103)), S2)
    assert replies == [Puback(1, 103)]
    assert fwds[0]["via"] == "fog-b" and fwds[0]["client"] == "n2"


def test_imported_broker_still_detects_duplicates():
    b = make_broker()
    b.import_state(busy_broker().export_state())
    replies, fwds = send(b, Publish(1, 102, payload(2, 102), Flags(qos=1, dup=True)), S2)
    assert replies == [Puback(1, 102)] and fwds == []


def test_import_keeps_own_gw_id_and_replaces_old_clients():
    s4 = ("fd00::204:4:4:4", 1884)
    b = Broker("fog-b", 2, SUB, clock=lambda: 2000)
    connect_and_register(b, s4, "n4", "wsn/4/data")
    b.import_state(busy_broker().export_state())
    assert b.state.gw_id == 2
    assert set(b.state.clients) == {"n2", "n3"}             # option α: n4 is gone
    assert send(b, Pingreq(), s4) == ([], [])               # n4 is now not_connected


def test_export_and_import_are_logged(capsys):
    a = busy_broker()
    make_broker().import_state(a.export_state())
    out = capsys.readouterr().out
    assert "state_export" in out and "state_import" in out


# --- redirect: GWINFO "I am your broker now" (SPEC §3.5) ---------------------

def test_announce_sends_gwinfo_to_active_clients():
    b = Broker("fog-b", 2, SUB, clock=lambda: 2000, gw_addr="fd01::11")
    b.import_state(busy_broker().export_state())
    b.state.clients["n3"].state = "LOST"
    out = b.announce()
    assert [(decode(d), dst) for d, dst in out] == [(GwInfo(2, "fd01::11"), S2)]
    assert len(out[0][0]) == 19                           # Len | 02 | GwId | GwAdd(16)
    assert b.state.clients["n2"].stats["tx"] >= 1


def test_announce_selected_clients_only():
    b = Broker("fog-b", 2, SUB, gw_addr="fd01::11")
    b.import_state(busy_broker().export_state())
    assert [dst for _, dst in b.announce(["n3"])] == [S3]


def test_announce_retries_until_client_shows_up(capsys):
    t = [2000]
    b = Broker("fog-b", 2, SUB, clock=lambda: t[0], gw_addr="fd01::11")
    b.import_state(busy_broker().export_state())
    assert len(b.announce()) == 2                         # n2, n3
    assert b.announce_due() == []                         # retry not due yet
    t[0] += ANNOUNCE_RETRY_MS
    assert sorted(dst for _, dst in b.announce_due()) == sorted([S2, S3])
    send(b, Publish(1, 103, payload(2, 103)), S2)         # n2 arrived at fog-b
    assert "announce_ok - client=n2 tries=2" in capsys.readouterr().out
    t[0] += ANNOUNCE_RETRY_MS
    assert [dst for _, dst in b.announce_due()] == [S3]   # only n3 is still missing


def test_announce_gives_up_after_max_tries(capsys):
    t = [2000]
    b = Broker("fog-b", 2, SUB, clock=lambda: t[0], gw_addr="fd01::11")
    b.import_state(busy_broker().export_state())
    sent = len(b.announce(["n3"]))
    for _ in range(ANNOUNCE_TRIES + 2):
        t[0] += ANNOUNCE_RETRY_MS
        sent += len(b.announce_due())
    assert sent == ANNOUNCE_TRIES
    assert f"announce_fail - client=n3 tries={ANNOUNCE_TRIES}" in capsys.readouterr().out


def test_announce_stops_for_reconnect_or_disconnect():
    t = [2000]
    b = Broker("fog-b", 2, SUB, clock=lambda: t[0], gw_addr="fd01::11")
    b.import_state(busy_broker().export_state())
    b.announce()
    send(b, Connect("n2"), S2)                            # B1-style reconnect also counts
    send(b, Disconnect(), S3)
    t[0] += ANNOUNCE_RETRY_MS
    assert b.announce_due() == []


def test_announce_without_gw_addr_raises():
    with pytest.raises(ValueError):
        busy_broker().announce()


# --- B1: redirect without state (#D22) ---------------------------------------

def test_redirect_sends_gwinfo_to_dst_and_forgets_sessions(capsys):
    b = busy_broker()
    b.state.clients["n3"].state = "LOST"
    v = b.state.version
    out = b.redirect("fd01::11", 2)
    assert [(decode(d), dst) for d, dst in out] == [(GwInfo(2, "fd01::11"), S2)]
    assert list(b.state.clients) == ["n3"]                # only the LOST one stays
    assert b.state.version == v + 1
    assert "redirect - gw_addr=fd01::11 gw_id=2 clients=1" in capsys.readouterr().out


def test_redirected_client_gets_gwinfo_again_until_it_connects(capsys):
    b = busy_broker()
    b.redirect("fd01::11", 2, ["n2"])
    replies, fwd = send(b, Publish(1, 103, payload(2, 103)), S2)   # GWINFO was lost
    assert replies == [GwInfo(2, "fd01::11")] and fwd == []
    assert "redirect_again - client=n2" in capsys.readouterr().out
    assert send(b, Connect("n2"), S2)[0] == [Connack(ReturnCode.ACCEPTED)]   # failover back here
    replies, _ = send(b, Pingreq(), S2)
    assert replies == [Pingresp()]                        # served normally again


def test_redirect_route():
    from fog.broker import agent_routes
    b = busy_broker()
    sent = []
    routes = agent_routes(b, None, lambda: "ACTIVE", None, sent.append)
    r = routes[("POST", "/redirect")]
    assert r({"dst": 5})[0] == 400
    assert r({"dst": "fd01::11", "clients": ["n9"]})[1]["reason"] == "unknown_clients"
    assert r({"dst": "fd01::11", "dst_gw_id": 2}) == (200, {"accepted": True, "reason": "ok",
                                                          "clients": 2})
    assert len(sent[0]) == 2
    assert r({"dst": "fd01::11"})[1]["reason"] == "no_clients"
    busy = agent_routes(busy_broker(), None, lambda: "PRECOPY", None, sent.append)
    assert busy[("POST", "/redirect")]({"dst": "fd01::11"})[1]["reason"] == "busy"
    assert ("POST", "/redirect") not in agent_routes(b, None, lambda: "ACTIVE")


# --- end to end over UDP ---------------------------------------------------

class Collector(asyncio.DatagramProtocol):
    def __init__(self):
        self.docs = []

    def datagram_received(self, data, addr):
        self.docs.append(json.loads(data))


async def end_to_end(count: int, qos: int = 0):
    loop = asyncio.get_running_loop()
    sub_t, sub = await loop.create_datagram_endpoint(Collector, local_addr=("::1", 0))
    sub_addr = sub_t.get_extra_info("sockname")[:2]
    broker = Broker("fog-a", 1, sub_addr)
    br_t, _ = await serve(broker, host="::1", port=0)
    br_port = br_t.get_extra_info("sockname")[1]
    cfg = SensorConfig(broker="::1", port=br_port, node_id=100, local_port=0, qos=qos,
                       timeout=0.5)
    try:
        stats = await FakeSensor(cfg).run(count=count, interval=0.01, ping=True)
        await asyncio.sleep(0.1)
    finally:
        br_t.close()
        sub_t.close()
    return stats, sub.docs, broker


def test_fake_sensor_through_broker_to_subscriber():
    stats, docs, broker = asyncio.run(end_to_end(5))
    assert stats == {"sent": 5, "acked": 0, "failed": 0}
    assert [SensorData.unpack(bytes.fromhex(d["data_hex"])).seq for d in docs] == [1, 2, 3, 4, 5]
    assert {(d["via"], d["client"], d["topic"]) for d in docs} == {("fog-a", "n100", "wsn/100/data")}
    assert broker.state.clients == {}          # the sensor disconnected at the end


def test_fake_sensor_qos1_end_to_end():
    stats, docs, _ = asyncio.run(end_to_end(5, qos=1))
    assert stats == {"sent": 5, "acked": 5, "failed": 0}
    assert len(docs) == 5


def test_forwarded_datagram_does_not_stop_gwinfo_retries(capsys):
    """#D21: a PUBLISH that reaches fog-b through FORWARD means the client still talks to the
    old broker, so it has not seen our GWINFO yet: keep retrying."""
    t = [2000]
    b = Broker("fog-b", 2, SUB, clock=lambda: t[0], gw_addr="fd01::11")
    b.import_state(busy_broker().export_state())
    b.announce(["n2"])
    out = b.handle(encode(Publish(1, 103, payload(2, 103))), S2, forwarded=True)
    assert any(isinstance(decode(d), Puback) for d, dst in out if dst == S2)  # still served
    assert "announce_ok" not in capsys.readouterr().out
    t[0] += ANNOUNCE_RETRY_MS
    assert [dst for _, dst in b.announce_due()] == [S2]          # GWINFO again
    send(b, Publish(1, 104, payload(2, 104)), S2)                # now straight from n2
    assert "announce_ok - client=n2 tries=2" in capsys.readouterr().out


def test_served_clients_leaves_out_frozen_ones():
    """#D21: /metrics `clients` must drop to 0 once all clients are frozen for a migration,
    so the controller does not ask for the same migration again during FORWARD."""
    b = busy_broker()                                    # n2, n3 ACTIVE
    assert b.served_clients() == 2
    b.freeze(["n2"])
    assert b.served_clients() == 1
    b.state.clients["n3"].state = "LOST"
    assert b.served_clients() == 0
