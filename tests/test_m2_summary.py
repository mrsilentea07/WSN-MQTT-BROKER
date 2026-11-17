"""Tests for analysis.m2_summary."""

from analysis.m2_summary import NodeStats, parse_motes, parse_subscriber, percentile, table

MOTES = """\
26852000 2 [INFO: App       ] 26617 sensor n2 state - from=REGISTERING to=ACTIVE
26852000 2 [INFO: App       ] 26617 sensor n2 pub 1 qos=1 msg_id=2
26889208 2 [INFO: App       ] 26654 sensor n2 puback 1 rtt_ms=37 rc=0
36889000 2 [INFO: App       ] 36654 sensor n2 pub 2 qos=1 msg_id=3
38889000 2 [INFO: App       ] 38654 sensor n2 retx 2 type=PUBLISH attempt=2 msg_id=3
40889000 2 [INFO: App       ] 40654 sensor n2 retx 2 type=PUBLISH attempt=3 msg_id=3
42889000 2 [INFO: App       ] 42654 sensor n2 pub_fail 2 msg_id=3 reason=no_reply
52889000 2 [INFO: App       ] 52654 sensor n2 pub 3 qos=1 msg_id=5
52950000 2 [INFO: App       ] 52715 sensor n2 puback 3 rtt_ms=61 rc=0
62889000 2 [INFO: App       ] 62654 sensor n2 pub 4 qos=1 msg_id=6
40000000 3 [INFO: App       ] 39007 sensor n3 pub 1 qos=1 msg_id=2
40015464 3 [INFO: App       ] 39117 sensor n3 puback 1 rtt_ms=110 rc=0
40015464 3 [INFO: App       ] 39117 sensor n3 retx - type=CONNECT attempt=2
""".splitlines()

SUB = """\
1 subscriber subscriber start - port=1885 file=logs/subscriber.log
2 subscriber subscriber recv 9 node=n2 via=fog-a ts=1 value=1
3 subscriber subscriber start - port=1885 file=logs/subscriber.log
4 subscriber subscriber recv 1 node=n2 via=fog-a ts=26617 value=2398
5 subscriber subscriber recv 3 node=n2 via=fog-a ts=52654 value=2001
6 subscriber subscriber recv 3 node=n2 via=fog-a ts=52654 value=2001
7 subscriber subscriber recv 1 node=n3 via=fog-a ts=39007 value=2485
8 subscriber subscriber drop - reason=bad_json
""".splitlines()


def parsed() -> dict[str, NodeStats]:
    stats: dict[str, NodeStats] = {}
    parse_motes(MOTES, stats)
    parse_subscriber(SUB, stats)
    return stats


def test_sensor_side():
    n2 = parsed()["n2"]
    assert n2.sent == {1, 2, 3, 4}
    assert n2.acked == {1, 3}
    assert n2.failed == {2}
    assert n2.pending == {4}                 # last PUBLISH still in flight
    assert n2.retx == 2
    assert n2.rtt_ms == [37, 61]


def test_retx_of_connect_is_not_a_publish():
    n3 = parsed()["n3"]                      # "retx -" has no seq
    assert n3.retx == 0 and n3.sent == {1}


def test_subscriber_only_after_last_start_and_dups():
    n2 = parsed()["n2"]
    assert n2.recv == {1, 3}                 # seq 9 is from an older run
    assert n2.recv_dups == 1


def test_pdr_leaves_pending_out():
    s = parsed()
    assert s["n2"].pdr == 2 / 3              # 1 and 3 of {1, 2, 3}; 4 pending
    assert s["n3"].pdr == 1.0
    assert NodeStats().pdr is None


def test_percentile_nearest_rank():
    assert percentile([10, 20, 30, 40], 50) == 20
    assert percentile([10, 20, 30, 40], 95) == 40
    assert percentile([5], 95) == 5


def test_table_rows_and_total():
    lines = table(parsed()).splitlines()
    n2 = next(line for line in lines if line.startswith("n2 "))
    assert n2.split()[:9] == ["n2", "4", "2", "1", "1", "2", "2", "1", "66.7%"]
    total = lines[-1].split()
    assert total[0] == "all" and total[1] == "5" and total[8] == "75.0%"   # 3 of 4 done
