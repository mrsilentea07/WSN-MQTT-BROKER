"""Tests for analysis.state_sweep."""

from analysis.state_sweep import table

W = 1_800_000_000_000


def test_one_row_per_point_joined_by_mig_id(tmp_path):
    run = tmp_path / "state-sweep-n10" / "20261202-180000"
    (run / "logs").mkdir(parents=True)
    (run / "logs" / "runner.log").write_text("\n".join([
        f"{W} runner run run_start - sim_us=1",
        f"{W} runner sweep point - sim_us=1 n=1 clients=0 topics=0 src=fd01::10 dst=fd01::11",
        f"{W} runner sweep migrate - sim_us=1 n=1 src=fd01::10 dst=fd01::11",
        f"{W} runner sweep mig_done - sim_us=1 n=1 mig_id=m1",
        f"{W} runner sweep point - sim_us=1 n=2 clients=100 topics=10 src=fd01::11 dst=fd01::10",
        f"{W} runner sweep point_fail - sim_us=1 n=2 reason=setup",
    ]) + "\n")
    agent = "agent fog-a"
    (run / "docker-fog-a.log").write_text("\n".join([
        f"{W + 0} {agent} mig_start - mig_id=m1 dst=fd01::11 clients=10",
        f"{W + 1} {agent} mig_phase - mig_id=m1 phase=snapshot version=9 clients=10 size_bytes=2400",
        f"{W + 3} {agent} mig_phase - mig_id=m1 phase=precopy_done rounds=1 last_ops=0 "
        "version=9 size_bytes=2400 sent_bytes=2600 duration_ms=3",
        f"{W + 4} {agent} mig_phase - mig_id=m1 phase=activated final_ops=0 downtime_ms=1 held=0",
        f"{W + 20000} {agent} mig_done - mig_id=m1 downtime_ms=1 forward_ms=15000 forward_end=quiet",
        f"{W + 30000} {agent} mig_start - mig_id=other dst=fd01::11 clients=1",
    ]) + "\n")
    rows = table(str(run))
    assert rows[0] == {"n": "1", "pseudo_clients": "0", "topics_per_client": "0", "clients": "10",
                       "snapshot_bytes": "2400", "sent_bytes": "2600", "precopy_ms": "3",
                       "rounds": "1", "downtime_ms": "1", "final_ops": "0", "handover_ms": 4,
                       "forward_ms": "15000", "forward_end": "quiet"}
    assert rows[1]["pseudo_clients"] == "100" and rows[1]["snapshot_bytes"] == ""   # failed point
