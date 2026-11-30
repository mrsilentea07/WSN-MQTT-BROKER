"""Tests for analysis.parse_run and analysis.collect (#D20)."""

import csv
import os

from analysis.collect import main as collect_main
from analysis.collect import run_dirs
from analysis.parse_run import gap_around, in_window, main, parse, parse_runner

# Cooja time = wall - 1_000_000 ms (sync below). run_start at sim 10 s, run_end at sim 100 s.
RUNNER = """\
1010000 runner run run_start - sim_us=10000000 name=t sensors=2 load=mig_once
1010000 runner run sync - sim_us=10000000 sim_ms=10000 wall_ms=1010000
1010000 runner run load_start - sim_us=10000000 load=mig_once
1050000 runner mig migrate - sim_us=50000000 src=fd01::10 dst=fd01::11
1100000 runner run run_end - sim_us=100000000 ok=1
"""


def mote(sim_ms: int, node: str, rest: str) -> str:
    return f"{sim_ms * 1000} {node[1:]} [INFO: App       ] {sim_ms} sensor {node} {rest}"


MOTES = "\n".join([
    mote(5000, "n2", "pub 1 qos=1 msg_id=2"),              # before run_start: left out
    mote(10100, "n2", "puback 1 rtt_ms=100 rc=0"),         # its answer: left out too
    mote(12000, "n2", "energest - cpu=12000 lpm=0 tx=50 rx=11000"),
    mote(12000, "n2", "stats - msg_tx=3 msg_rx=3 bytes_tx=1 bytes_rx=1 ip_sent=1 ip_recv=1 ip_fwd=4"),
    mote(20000, "n2", "pub 2 qos=1 msg_id=3"),
    mote(20080, "n2", "puback 2 rtt_ms=80 rc=0"),
    mote(30000, "n3", "pub 1 qos=1 msg_id=2"),
    mote(30150, "n3", "puback 1 rtt_ms=150 rc=0"),
    mote(45000, "n3", "pub 2 qos=1 msg_id=3"),             # 5 s before the migration
    mote(47000, "n3", "retx 2 type=PUBLISH attempt=2 msg_id=3"),
    mote(51000, "n3", "pub_fail 2 msg_id=3 reason=no_reply"),
    mote(50100, "n2", "gwinfo - gw=2 addr=fd01::11 type=GWINFO mode=keep state=ACTIVE"),
    mote(60000, "n2", "pub 3 qos=1 msg_id=4"),
    mote(60040, "n2", "puback 3 rtt_ms=40 rc=0"),
    mote(72000, "n2", "energest - cpu=72000 lpm=0 tx=90 rx=70000"),
    mote(72000, "n2", "stats - msg_tx=9 msg_rx=9 bytes_tx=1 bytes_rx=1 ip_sent=1 ip_recv=1 ip_fwd=10"),
    mote(99000, "n2", "pub 4 qos=1 msg_id=5"),             # answer after run_end: still counts
    mote(100500, "n2", "puback 4 rtt_ms=500 rc=0"),
    mote(105000, "n2", "pub 5 qos=1 msg_id=6"),            # after run_end: left out
]) + "\n"

SUB = """\
1000000 subscriber subscriber start - port=1885 file=logs/subscriber.log
1005100 subscriber subscriber recv 1 node=n2 via=fog-a ts=5000 value=1
1020100 subscriber subscriber recv 2 node=n2 via=fog-a ts=20000 value=1
1030200 subscriber subscriber recv 1 node=n3 via=fog-a ts=30000 value=1
1060100 subscriber subscriber recv 3 node=n2 via=fog-b ts=60000 value=1
1060200 subscriber subscriber recv 3 node=n2 via=fog-b ts=60000 value=1
1099600 subscriber subscriber recv 4 node=n2 via=fog-b ts=99000 value=1
"""

FOG_A = """\
1049990 agent fog-a mig_start - mig_id=m1 dst=fd01::11 clients=2
1049995 broker fog-a freeze - clients=2
1050000 agent fog-a mig_phase - mig_id=m1 phase=activated final_ops=0 downtime_ms=3 held=0
1065000 agent fog-a mig_done - mig_id=m1 downtime_ms=3 size_bytes=900 clients=2 rounds=1 final_ops=0 forwarded=1 forward_ms=15000 forward_end=quiet duration_ms=15010
"""
FOG_B = """\
1049992 agent fog-b mig_phase - mig_id=m1 phase=shadow clients=2 src_gw=1 est_size_bytes=880
"""


def make_run(tmp_path, name="mig-test", stamp="20261127-140000"):
    rdir = tmp_path / name / stamp
    (rdir / "logs").mkdir(parents=True)
    (rdir / "logs" / "runner.log").write_text(RUNNER)
    (rdir / "logs" / "motes.log").write_text(MOTES)
    (rdir / "logs" / "subscriber.log").write_text(SUB)
    (rdir / "logs" / "controller.log").write_text(
        "1 controller ctrl decide - src=fog-a dst=fog-b action=none\n")
    (rdir / "docker-fog-a.log").write_text(FOG_A)
    (rdir / "docker-fog-b.log").write_text(FOG_B)
    (rdir / "scenario.env").write_text(f"# test\nNAME={name}\nSENSORS=2\nLOAD=mig_once\n")
    (rdir / "meta.txt").write_text("commit=abc123\nready=1\nok=1\n")
    return str(rdir)


def test_runner_timeline():
    t = parse_runner(RUNNER.splitlines())
    assert (t.start_sim_ms, t.end_sim_ms, t.offset_ms) == (10000, 100000, 1000000)
    assert t.to_sim(1050000) == 50000


def test_window_drops_warmup_and_late_pubs_but_keeps_late_answers():
    lines = in_window(MOTES.splitlines(), parse_runner(RUNNER.splitlines()))
    text = "\n".join(lines)
    assert "pub 1 qos=1 msg_id=2" not in text.split("sensor n3")[0]   # n2 seq 1 is out
    assert "puback 1 rtt_ms=100" not in text
    assert "puback 4 rtt_ms=500" in text
    assert "pub 5 " not in text


def test_gap_around():
    assert gap_around([10, 20, 35, 45], 30) == 15
    assert gap_around([10, 20], 30) is None


def test_parse_nodes(tmp_path):
    nodes, _ = parse(make_run(tmp_path))
    n2, n3 = nodes
    assert (n2["node"], n2["sent"], n2["acked"], n2["recv"], n2["dups"]) == ("n2", 3, 3, 3, 1)
    assert n2["pdr"] == 100.0
    assert (n2["rtt_p50_ms"], n2["rtt_max_ms"]) == (80, 500)
    assert (n2["tx_ms"], n2["rx_ms"], n2["msg_tx"], n2["ip_fwd"]) == (40, 59000, 6, 6)
    assert n2["gwinfo"] == 1
    assert n2["gap_mig_ms"] == 1060100 - 1020100        # last recv before -> first after
    assert n2["loss_mig"] == 0
    assert (n3["sent"], n3["failed"], n3["retx"], n3["pdr"]) == (2, 1, 1, 50.0)
    assert n3["loss_mig"] == 1                          # seq 2 sent 5 s before, pub_fail
    assert n3["tx_ms"] == ""                            # no energest lines


def test_parse_run_row(tmp_path):
    _, row = parse(make_run(tmp_path))
    assert (row["scenario"], row["commit"], row["ok"], row["sensors"]) == ("mig-test", "abc123",
                                                                          "1", "2")
    assert (row["sent"], row["acked"], row["failed"], row["dups"]) == (5, 4, 1, 1)
    assert row["pdr"] == 80.0
    assert row["window_s"] == 90.0
    assert (row["migrations"], row["mig_downtime_ms"], row["mig_size_bytes"]) == (1, "3", "900")
    assert row["mig_forwarded"] == "1" and row["loss_mig"] == 1
    assert row["gap_mig_max_ms"] == 40000
    assert row["ctrl_decisions"] == 1 and row["ol_sent"] == ""


def test_b1_redirect_counts_as_a_move(tmp_path):
    rdir = make_run(tmp_path)
    with open(os.path.join(rdir, "docker-fog-a.log"), "w") as f:      # B1: no agent migration
        f.write("1040000 broker fog-a redirect - gw_addr=fd01::11 gw_id=2 clients=0\n"
                "1050000 broker fog-a redirect - gw_addr=fd01::11 gw_id=2 clients=2\n")
    _, row = parse(rdir)
    assert (row["move_kind"], row["migrations"], row["mig_downtime_ms"]) == ("redirect", 1, "")
    assert row["gap_mig_max_ms"] == 40000 and row["loss_mig"] == 1   # same moment as above
    _, mig_row = parse(make_run(tmp_path, stamp="20261127-150000"))
    assert mig_row["move_kind"] == "mig"


def test_every_move_counts_for_gap_and_loss(tmp_path):
    rdir = make_run(tmp_path)
    with open(os.path.join(rdir, "docker-fog-a.log"), "w") as f:      # two B1 moves
        f.write("1025000 broker fog-a redirect - gw_addr=fd01::11 gw_id=2 clients=2\n"
                "1050000 broker fog-a redirect - gw_addr=fd01::11 gw_id=2 clients=2\n")
    nodes, row = parse(rdir)
    assert row["migrations"] == 2
    n2 = next(n for n in nodes if n["node"] == "n2")
    assert n2["gap_mig_ms"] == 40000                     # 20.1 -> 60.1 s, the larger of the two
    assert row["loss_mig"] == 1


def test_run_without_migration_has_empty_migration_columns(tmp_path):
    rdir = make_run(tmp_path)
    os.remove(os.path.join(rdir, "docker-fog-a.log"))
    nodes, row = parse(rdir)
    assert row["migrations"] == 0 and row["mig_downtime_ms"] == "" and row["loss_mig"] == ""
    assert nodes[0]["gap_mig_ms"] == ""


def test_main_writes_csv(tmp_path, capsys):
    rdir = make_run(tmp_path)
    assert main([rdir]) == 0
    with open(os.path.join(rdir, "run.csv")) as f:
        (row,) = list(csv.DictReader(f))
    assert row["pdr"] == "80.0" and row["mig_downtime_ms"] == "3"
    with open(os.path.join(rdir, "nodes.csv")) as f:
        assert [r["node"] for r in csv.DictReader(f)] == ["n2", "n3"]
    assert "migrations=1" in capsys.readouterr().out


def test_collect_joins_runs_and_skips_previous(tmp_path):
    make_run(tmp_path, "a", "20261127-100000")
    make_run(tmp_path, "b", "20261127-110000")
    (tmp_path / "_previous" / "x").mkdir(parents=True)
    (tmp_path / "_previous" / "x" / "meta.txt").write_text("ok=1\n")
    assert [os.path.basename(os.path.dirname(d)) for d in run_dirs(str(tmp_path))] == ["a", "b"]
    assert collect_main([str(tmp_path)]) == 0
    with open(tmp_path / "all_runs.csv") as f:
        assert [r["scenario"] for r in csv.DictReader(f)] == ["a", "b"]
