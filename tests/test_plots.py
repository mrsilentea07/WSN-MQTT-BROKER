"""Tests for analysis.plots: the series collected from a run folder (drawing is not tested)."""

import math

from analysis.plots import bins, collect, gaps, rtt_p95

W0 = 1_800_000_000_000          # wall clock of run_start
S0 = 50_000                     # Cooja ms of run_start


def mote(sim_ms: int, node: int, text: str) -> str:
    return f"{sim_ms * 1000} {node} [INFO: App       ] {sim_ms} sensor n{node} {text}"


def write_run(tmp_path):
    run = tmp_path / "mig-n10" / "20261202-120000"
    logs = run / "logs"
    logs.mkdir(parents=True)
    (logs / "runner.log").write_text("\n".join([
        f"{W0} runner run run_start - sim_us={S0 * 1000} name=mig-n10",
        f"{W0} runner run sync - sim_us={S0 * 1000} sim_ms={S0} wall_ms={W0}",
        f"{W0 + 20_000} runner mig migrate - sim_us=0 src=fd01::10 dst=fd01::11",
        f"{W0 + 60_000} runner mig end - sim_us=0",
        f"{W0 + 60_000} runner run run_end - sim_us={(S0 + 60_000) * 1000} ok=1",
    ]) + "\n")
    (logs / "motes.log").write_text("\n".join([
        mote(S0 - 5_000, 2, "pub 1 qos=1 msg_id=1"),          # before the window: left out
        mote(S0 + 1_000, 2, "pub 2 qos=1 msg_id=2"),
        mote(S0 + 1_100, 2, "puback 2 rtt_ms=100 rc=0"),
        mote(S0 + 11_000, 2, "pub 3 qos=1 msg_id=3"),
        mote(S0 + 17_000, 2, "pub_fail 3 reason=no_reply"),
        mote(S0 + 21_000, 2, "pub 4 qos=1 msg_id=4"),
        mote(S0 + 21_200, 2, "puback 4 rtt_ms=200 rc=0"),
        mote(S0 + 59_000, 2, "pub 5 qos=1 msg_id=5"),         # no answer by the end: pending
        mote(S0 + 31_000, 3, "pub 1 qos=0 msg_id=0"),         # QoS 0: counted, not delivered
        mote(S0 + 2_000, 2, "energest - cpu=1 lpm=0 tx=50 rx=1"),
        mote(S0 + 50_000, 2, "energest - cpu=1 lpm=0 tx=80 rx=1"),
        mote(S0 + 3_000, 150, "pub 1 qos=1 msg_id=1"),        # fake sensor: left out
    ]) + "\n")
    (logs / "subscriber.log").write_text("\n".join([
        f"{W0 + 1_050} subscriber subscriber recv 2 node=n2 via=fog-a ts=1 value=1",
        f"{W0 + 21_100} subscriber subscriber recv 4 node=n2 via=fog-b ts=1 value=1",
    ]) + "\n")
    (logs / "controller.log").write_text("\n".join([
        f"{W0 + 1_000} controller ctrl sample - node=fog-a load=12.5 metric=cpu_pct over=0 clients=1",
        f"{W0 + 1_000} controller ctrl sample - node=fog-b reachable=0 error=unreachable",
        f"{W0 + 2_000} controller ctrl sample - node=fog-b load=3 metric=busy_pct cpu_pct=7.5 clients=0",
    ]) + "\n")
    (run / "docker-fog-a.log").write_text("\n".join([
        f"{W0 + 20_000} agent fog-a mig_start - mig_id=m1 dst=fd01::11 clients=1",
        f"{W0 + 20_005} agent fog-a mig_phase - mig_id=m1 phase=activated downtime_ms=1",
        f"{W0 + 36_000} agent fog-a mig_done - mig_id=m1 downtime_ms=1 forward_end=quiet",
    ]) + "\n")
    return run


def test_collect_series_on_one_time_axis(tmp_path):
    s = collect(str(write_run(tmp_path)))
    assert s.name == "mig-n10"
    assert s.rtt == [(1.1, 100), (21.2, 200)]
    assert s.pubs == [(1.0, True), (11.0, False), (21.0, True), (31.0, False)]
    assert s.fog == {"fog-a": [(1.0, 12.5, 1)], "fog-b": [(2.0, 7.5, 0)]}
    assert s.moves == [(20.005, "MIG")]
    assert s.marks == [(20.0, "migrate")]                    # `end` and node `run` left out
    assert s.tx_ms == {"n2": 30}
    assert s.end_s == 60.0


def test_bins_and_p95_per_10_s():
    pubs = [(1, True), (2, False), (15, True), (-1, False)]
    assert bins(pubs) == [(5.0, 50.0), (15.0, 100.0)]
    assert rtt_p95([(1, 100), (3, 300), (12, 50)]) == [(5.0, 300), (15.0, 50)]


def test_gaps_break_the_line_over_empty_bins():
    xs, ys = gaps([(5.0, 1.0), (15.0, 2.0), (45.0, 3.0)])
    assert xs[:2] == [5.0, 15.0] and xs[3] == 45.0
    assert math.isnan(ys[2]) and ys[3] == 3.0
