"""Tests for analysis/m3_phases.py."""

from analysis.m3_phases import parse_phases, summarize

RUNNER = [
    "1 runner m3 p0_baseline - sim_us=1000 duration_s=120",
    "2 runner m3 p1_load - sim_us=5000 cost_ms=8",
    "3 runner m3 end - sim_us=9000",
]


def mote(t: int, text: str) -> str:
    return f"{t} 2 [INFO: App       ] 0 sensor {text}"


def test_phases_split_by_pub_time():
    motes = [
        mote(1500, "n2 pub 1 qos=1 msg_id=1"),
        mote(1600, "n2 puback 1 rtt_ms=100 rc=0"),
        mote(4900, "n2 pub 2 qos=1 msg_id=2"),
        mote(5100, "n2 retx 2 attempt=2"),           # after p1 started, still p0's PUBLISH
        mote(5200, "n2 puback 2 rtt_ms=300 rc=0"),
        mote(6000, "n3 pub 1 qos=1 msg_id=1"),
        mote(7000, "n3 pub_fail 1 msg_id=1 reason=no_reply"),
        mote(7100, "n3 failover - from=fd01::10 to=fd01::11 reason=no_reply silent=0"),
    ]
    sub = ["9 subscriber subscriber recv 1 node=n2 via=fog-a ts=1 value=1",
           "9 subscriber subscriber recv 2 node=n2 via=fog-a ts=1 value=1",
           "9 subscriber subscriber recv 1 node=n1000 via=fog-a ts=1 value=1"]
    rows = summarize(parse_phases(RUNNER), motes, sub)
    assert [r["phase"] for r in rows] == ["p0_baseline", "p1_load"]
    p0, p1 = rows
    assert (p0["pubs"], p0["acked"], p0["retx"], p0["delivered_pct"]) == (2, 2, 1, 100.0)
    assert p0["rtt_max"] == 300
    assert (p1["pubs"], p1["acked"], p1["failed"], p1["failovers"]) == (1, 0, 1, 1)
    assert p1["delivered_pct"] == 0.0


def test_lines_before_first_phase_ignored():
    rows = summarize(parse_phases(RUNNER), [mote(10, "n2 pub 1 qos=1 msg_id=1")], [])
    assert rows[0]["pubs"] == 0
