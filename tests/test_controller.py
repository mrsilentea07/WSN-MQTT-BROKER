"""Tests for controller.controller (SPEC §7)."""

import asyncio

import pytest

from controller.controller import (Controller, Params, fetch_metrics, parse_nodes,
                                   request_migration, request_redirect, run)
from fog.agent import serve_http
from fog.eventlog import format_event

NODES = {"fog-a": "fd01::10", "fog-b": "fd01::11", "fog-c": "fd01::12"}


class Rec:
    """Collects emitted events as (event, fields) and checks they format as SPEC §8 lines."""

    def __init__(self):
        self.events: list[tuple[str, dict]] = []

    def __call__(self, event: str, **fields: object) -> None:
        format_event("controller", "ctrl", event, **fields)
        self.events.append((event, fields))

    def named(self, event: str) -> list[dict]:
        return [f for e, f in self.events if e == event]


def m(cpu: float, clients: int = 5, **extra) -> dict:
    return {"cpu_pct": cpu, "busy_pct": extra.pop("busy", 0.0), "clients": clients,
            "queue_len": 0, **extra}


def make(**kw) -> tuple[Controller, Rec]:
    rec = Rec()
    nodes = kw.pop("nodes", NODES)
    kw.setdefault("avg_window", 1)        # 1 = decide on the last sample (the rule before #D23)
    return Controller(nodes, Params(**kw), rec), rec


def test_parse_nodes():
    assert parse_nodes(" fog-a=fd01::10 , fog-b=fd01::11,") == {"fog-a": "fd01::10",
                                                               "fog-b": "fd01::11"}
    for bad in ("fog-a", "fog-a=fd01::10", "=fd01::10,fog-b=x", "fog-a=,fog-b=x"):
        with pytest.raises(ValueError):
            parse_nodes(bad)


def test_params_validation_and_env():
    with pytest.raises(ValueError):
        Params(high=40, low=40)
    with pytest.raises(ValueError):
        Params(n_samples=0)
    with pytest.raises(ValueError):
        Params(mode="XX")
    p = Params.from_env({"HIGH": "80", "LOW": "30", "N_SAMPLES": "5", "COOLDOWN_S": "10",
                         "LOAD_METRIC": "busy_pct", "CTRL_MODE": "mig"})
    assert (p.high, p.low, p.n_samples, p.cooldown_s, p.metric, p.mode) == \
        (80, 30, 5, 10, "busy_pct", "MIG")
    assert Params.from_env({}) == Params()            # SPEC §7 defaults
    assert Params().avg_window == 10 and Params.from_env({"AVG_WINDOW": "4"}).avg_window == 4
    with pytest.raises(ValueError):
        Params(avg_window=0)


def test_decides_after_n_consecutive_samples_to_least_loaded():
    c, rec = make()
    samples = {"fog-a": m(90), "fog-b": m(30), "fog-c": m(10)}
    assert c.step(samples, 0) is None
    assert c.step(samples, 1) is None
    d = c.step(samples, 2)
    assert d is not None and (d.src, d.dst, d.dst_addr) == ("fog-a", "fog-c", "fd01::12")
    assert d.clients == "all" and d.load == 90 and d.dst_load == 10
    [dec] = rec.named("decide")
    assert dec["action"] == "none" and dec["mode"] == "B0" and dec["mig_id"] == d.mig_id
    assert len(rec.named("sample")) == 9 and rec.named("sample")[0]["over"] == 1


def test_count_restarts_on_a_low_sample():
    c, _ = make()
    hi, lo = {"fog-a": m(90), "fog-b": m(10)}, {"fog-a": m(60), "fog-b": m(10)}
    for t, s in enumerate([hi, hi, lo, hi, hi]):
        assert c.step(s, t) is None
    assert c.step(hi, 5) is not None


def test_load_equal_to_high_is_not_over():
    c, _ = make(n_samples=1)
    assert c.step({"fog-a": m(70), "fog-b": m(0)}, 0) is None
    assert c.step({"fog-a": m(70.1), "fog-b": m(0)}, 1) is not None


def test_no_target_below_low_logged_once_per_episode():
    c, rec = make(n_samples=1)
    s = {"fog-a": m(90), "fog-b": m(40), "fog-c": m(55)}   # LOW=40 is strict
    for t in range(4):
        assert c.step(s, t) is None
    assert len(rec.named("no_target")) == 1
    c.step({"fog-a": m(20), "fog-b": m(40), "fog-c": m(55)}, 4)       # episode ends
    c.step(s, 5)
    assert len(rec.named("no_target")) == 2


def test_no_clients_means_nothing_to_move():
    c, rec = make(n_samples=1)
    assert c.step({"fog-a": m(95, clients=0), "fog-b": m(5)}, 0) is None
    assert rec.named("no_clients")[0]["src"] == "fog-a"


def test_cooldown_blocks_then_needs_fresh_samples():
    c, rec = make(n_samples=2, cooldown_s=30)
    s = {"fog-a": m(90), "fog-b": m(10)}
    c.step(s, 0)
    assert c.step(s, 1) is not None
    for t in range(2, 31):                         # 2..30: inside cooldown (until 31)
        assert c.step(s, t) is None
    assert len(rec.named("cooldown")) == 1
    assert rec.named("cooldown")[0]["src"] == "fog-a"
    d = c.step(s, 31)
    assert d is not None                           # counted 29 samples during cooldown


def test_counts_restart_after_decision():
    c, _ = make(n_samples=2, cooldown_s=0)
    s = {"fog-a": m(90), "fog-b": m(10)}
    c.step(s, 0)
    assert c.step(s, 1) is not None
    assert c.step(s, 2) is None                    # needs 2 fresh samples again
    assert c.step(s, 3) is not None


def test_most_loaded_overloaded_node_is_the_source():
    c, _ = make(n_samples=1)
    d = c.step({"fog-a": m(80), "fog-b": m(95), "fog-c": m(5)}, 0)
    assert (d.src, d.dst) == ("fog-b", "fog-c")


def test_unreachable_node_resets_and_is_never_a_target():
    c, rec = make(n_samples=2)
    c.step({"fog-a": m(90), "fog-b": None, "fog-c": m(60)}, 0)
    c.step({"fog-a": None, "fog-b": None, "fog-c": m(60)}, 1)      # resets fog-a
    assert c.step({"fog-a": m(90), "fog-b": None, "fog-c": m(60)}, 2) is None
    assert c.step({"fog-a": m(90), "fog-b": None, "fog-c": m(60)}, 3) is None  # no target
    assert rec.named("no_target")
    errs = {f.get("error") for f in rec.named("sample")}
    assert "unreachable" in errs


def test_other_metric_and_missing_metric():
    c, rec = make(n_samples=1, metric="busy_pct", gain_check=False)   # all load is client load
    d = c.step({"fog-a": m(10, busy=99), "fog-b": m(99, busy=1)}, 0)
    assert (d.src, d.dst) == ("fog-a", "fog-b")
    c2, rec2 = make(n_samples=1, metric="nope")
    assert c2.step({"fog-a": m(99), "fog-b": m(1)}, 0) is None
    assert rec2.named("sample")[0]["error"] == "no_metric"


# ---------------------------------------------------------------------------
# HTTP layer against a real agent server on ::1
# ---------------------------------------------------------------------------

def test_fetch_metrics_and_unreachable():
    async def go():
        routes = {("GET", "/metrics"): lambda b: (200, m(42))}
        srv = await serve_http(routes, host="::1", port=0)
        port = srv.sockets[0].getsockname()[1]
        got = await fetch_metrics({"fog-a": "::1", "fog-b": "::1"}, port, 1.0)
        srv.close()
        await srv.wait_closed()
        gone = await fetch_metrics({"fog-a": "::1"}, port, 0.5)
        return got, gone
    got, gone = asyncio.run(go())
    assert got["fog-a"]["cpu_pct"] == 42 and got["fog-b"]["clients"] == 5
    assert gone == {"fog-a": None}


def test_request_migration_accepted_and_not_implemented():
    async def go():
        seen = []

        def migrate(body):
            seen.append(body)
            return 200, {"accepted": True}
        rec = Rec()
        srv = await serve_http({("POST", "/migrate"): migrate}, host="::1", port=0)
        port = srv.sockets[0].getsockname()[1]
        c = Controller({"fog-a": "::1", "fog-b": "::1"}, Params(n_samples=1, avg_window=1), rec)
        d = c.step({"fog-a": m(90), "fog-b": m(1)}, 0)
        await request_migration(d, port, 1.0, rec)
        srv.close()
        await srv.wait_closed()
        srv2 = await serve_http({("GET", "/health"): lambda b: (200, {})}, host="::1", port=0)
        port2 = srv2.sockets[0].getsockname()[1]
        await request_migration(d, port2, 1.0, rec)           # agent without /migrate
        srv2.close()
        await srv2.wait_closed()
        return seen, rec, d
    seen, rec, d = asyncio.run(go())
    assert seen == [{"mig_id": d.mig_id, "dst": "::1", "clients": "all"}]
    ok, missing = rec.named("migrate_req")
    assert (ok["status"], ok["accepted"]) == (200, 1)
    assert (missing["status"], missing["accepted"], missing["error"]) == (404, 0, "not_found")


def test_run_loop_mig_mode_with_fake_metrics():
    async def go():
        calls = []

        def migrate(body):
            calls.append(body)
            return 200, {"accepted": True}
        srv = await serve_http({("POST", "/migrate"): migrate}, host="::1", port=0)
        port = srv.sockets[0].getsockname()[1]
        loads = iter([90, 90, 90, 90, 90, 90])

        async def fake_fetch(nodes, _port, _timeout):
            return {"fog-a": m(next(loads)), "fog-b": m(5)}
        rec = Rec()
        await run({"fog-a": "::1", "fog-b": "::1"}, Params(n_samples=2, avg_window=1, cooldown_s=60,
                  mode="MIG"), rec, port=port, period_s=0.01, rounds=6, fetch=fake_fetch)
        srv.close()
        await srv.wait_closed()
        return calls, rec
    calls, rec = asyncio.run(go())
    assert len(rec.named("decide")) == 1 and len(calls) == 1
    assert rec.named("decide")[0]["action"] == "migrate"
    assert rec.named("migrate_req")[0]["accepted"] == 1
    assert len(rec.named("sample")) == 12


# --- gain check (#D23) and B1 redirect (#D22) -----------------------------------

def test_no_gain_when_the_clients_would_overload_the_destination():
    c, rec = make(n_samples=1)
    # fog-a is loaded by its own clients (busy 75): moving them only moves the overload
    assert c.step({"fog-a": m(80, busy=75), "fog-b": m(5), "fog-c": m(10)}, 0) is None
    assert c.step({"fog-a": m(80, busy=75), "fog-b": m(5), "fog-c": m(10)}, 1) is None
    (ng,) = rec.named("no_gain")                          # logged once per episode
    assert (ng["src"], ng["dst"], ng["predicted"]) == ("fog-a", "fog-b", 80.0)
    # load from something else (CPU stress, busy 2): the move helps
    d = c.step({"fog-a": m(80, busy=2), "fog-b": m(5), "fog-c": m(10)}, 2)
    assert d is not None and d.dst == "fog-b"
    assert rec.named("decide")[0]["predicted"] == 7.0


def burst(t: int, peak: float = 100.0, every: int = 10, width: int = 4) -> float:
    """Load of a broker whose sensors publish together every `every` s: `width` busy seconds."""
    return peak if t % every < width else 0.0


def test_window_mean_sees_burst_overload_and_its_client_load():
    # fog-a: sensors in bursts, mean 40 > HIGH 30, all of it client work (busy = load);
    # fog-b idle. The old rule (last sample) let a move through whenever the burst was over.
    c, rec = make(high=30, low=15, n_samples=3, avg_window=10)
    for t in range(40):
        x = burst(t)
        assert c.step({"fog-a": m(x, busy=x), "fog-b": m(0.2, clients=0),
                       "fog-c": m(0.2, clients=0)}, t) is None
    ng = rec.named("no_gain")
    assert len(ng) >= 1 and ng[0]["busy"] == 40.0 and ng[0]["predicted"] == 40.2
    assert rec.named("decide") == []


def test_burst_overload_detected_without_consecutive_samples():
    # 100 every other second: never 3 consecutive > HIGH, mean 50 > HIGH 40 -> overloaded.
    # The load is not client work (busy 0), so the move helps.
    c, rec = make(high=40, low=20, n_samples=3, avg_window=10)
    d = None
    for t in range(12):
        d = d or c.step({"fog-a": m(100.0 * (t % 2)), "fog-b": m(1, clients=0),
                         "fog-c": m(30, clients=0)}, t)
    assert d is not None and (d.src, d.dst) == ("fog-a", "fog-b")
    assert rec.named("decide")[0]["load_avg"] == 50.0


def test_warmup_until_the_window_is_full_and_windows_restart_after_a_decision():
    c, rec = make(n_samples=1, avg_window=5, cooldown_s=0)
    s = {"fog-a": m(90), "fog-b": m(5), "fog-c": m(10)}
    for t in range(4):
        assert c.step(s, t) is None
    assert rec.named("warmup")[0]["samples"] == 1
    assert c.step(s, 4) is not None                   # 5th sample: window full
    assert c.step(s, 5) is None                       # windows were emptied by the decision
    assert len(c.nodes["fog-a"].loads) == 1


def test_destination_judged_by_its_mean_not_by_one_quiet_second():
    # fog-b has its own sensors in bursts (mean 40 >= LOW 20): not a target even when the last
    # sample is 0; fog-c with a steady 10 is.
    c, rec = make(high=70, low=20, n_samples=3, avg_window=10, gain_check=False)
    d = None
    for t in range(10):
        d = c.step({"fog-a": m(90), "fog-b": m(burst(t, every=10, width=4)), "fog-c": m(10)}, t)
    assert d is not None and d.dst == "fog-c" and rec.named("decide")[0]["dst_load"] == 10.0


def test_missing_sample_empties_the_window():
    c, rec = make(n_samples=1, avg_window=3)
    for t in range(2):
        c.step({"fog-a": m(90), "fog-b": m(5), "fog-c": m(5)}, t)
    c.step({"fog-a": None, "fog-b": m(5), "fog-c": m(5)}, 2)
    assert len(c.nodes["fog-a"].loads) == 0 and c.nodes["fog-a"].over == 0


def test_gain_check_off_allows_ping_pong_moves():
    c, rec = make(n_samples=1, gain_check=False)
    assert c.step({"fog-a": m(80, busy=75), "fog-b": m(5), "fog-c": m(10)}, 0) is not None
    assert Params.from_env({"GAIN_CHECK": "0"}).gain_check is False


def test_gw_id_is_position_in_nodes_and_b1_action():
    c, rec = make(n_samples=1, mode="B1")
    d = c.step({"fog-a": m(5), "fog-b": m(5), "fog-c": m(90)}, 0)
    assert (d.src, d.dst, d.dst_gw_id) == ("fog-c", "fog-a", 1)
    assert rec.named("decide")[0]["action"] == "redirect"


def test_request_redirect():
    async def go():
        seen = []

        def redirect(body):
            seen.append(body)
            return 200, {"accepted": True, "reason": "ok", "clients": 5}
        rec = Rec()
        srv = await serve_http({("POST", "/redirect"): redirect}, host="::1", port=0)
        port = srv.sockets[0].getsockname()[1]
        c = Controller({"fog-a": "::1", "fog-b": "::1"}, Params(n_samples=1, mode="B1", avg_window=1), rec)
        d = c.step({"fog-a": m(90), "fog-b": m(1)}, 0)
        await request_redirect(d, port, 1.0, rec)
        srv.close()
        await srv.wait_closed()
        return seen, rec
    seen, rec = asyncio.run(go())
    assert seen == [{"dst": "::1", "dst_gw_id": 2, "clients": "all"}]
    (r,) = rec.named("redirect_req")
    assert (r["accepted"], r["clients"], r["reason"]) == (1, 5, "ok")
