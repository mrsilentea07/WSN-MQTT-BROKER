import math

from analysis.final_plots import clipped_yerr, mean_ci, summary_rows


def test_mean_ci_uses_student_t():
    mean, ci, n = mean_ci([1.0, 2.0, 3.0])
    assert (mean, n) == (2.0, 3)
    # sd = 1, se = 1/sqrt(3), t(2 dof) = 4.303
    assert math.isclose(ci, 4.303 / math.sqrt(3), rel_tol=1e-9)


def test_mean_ci_edge_cases():
    assert mean_ci([5.0]) == (5.0, 0.0, 1)
    mean, ci, n = mean_ci([])
    assert math.isnan(mean) and n == 0


def test_clipped_yerr_stops_at_limits():
    below, above = clipped_yerr([94.5, 50.0], [18.0, 5.0], 0.0, 100.0)
    assert above == [5.5, 5.0]
    assert below == [18.0, 5.0]
    below, _ = clipped_yerr([44.0], [139.0], 0.0, math.inf)
    assert below == [44.0]


def _run(ctrl_mode, sensors, pdr, gap="", failovers="0", loss="", interval="10"):
    return {"ctrl_mode": ctrl_mode, "sensors": str(sensors), "pdr": str(pdr),
            "gap_mig_max_ms": gap, "failovers": failovers, "loss_mig": loss,
            "publish_interval_s": interval, "tx_ms_avg": "250"}


def test_summary_rows_groups_by_system_and_size():
    main = [_run("B0", 10, 100), _run("B0", 10, 100),
            _run("B1", 10, 98, gap="13000"), _run("B1", 10, 100, gap="12000"),
            _run("m4_ctrl", 10, 100, gap="10000")]
    sweep2 = [{"clients": "25", "precopy_ms": "2", "downtime_ms": "1", "handover_ms": "3",
               "snapshot_bytes": "5700"}]
    rows = summary_rows(main, [], sweep2)
    pdr = {r["system"]: r for r in rows if r["figure"] == "main_pdr"}
    assert pdr["B1"]["mean"] == 99.0 and pdr["B1"]["n"] == 2
    assert pdr["P"]["values"] == [100.0]
    gap = [r for r in rows if r["figure"] == "main_gap"]
    assert {r["system"] for r in gap} == {"B1", "P"}     # B0 never moves, so no gap row
    assert [r["metric"] for r in rows if r["figure"] == "s2_times"] == \
        ["precopy_ms", "downtime_ms", "handover_ms"]
    energy = {r["system"]: r["mean"] for r in rows if r["figure"] == "main_energy"}
    assert energy == {"B0": 250.0, "B1": 250.0, "P": 250.0}   # B0 included: it is the baseline
