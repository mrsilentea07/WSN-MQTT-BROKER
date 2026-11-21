"""Tests for fog.metrics."""

from fog.metrics import Metrics, percentile, read_cpu_limit_cores, read_cpu_usage_s, read_mem_mb


class Fake:
    def __init__(self):
        self.t = 100.0
        self.cpu = 10.0

    def metrics(self, limit: float = 1.0, window_s: float = 5.0) -> Metrics:
        return Metrics(clock=lambda: self.t, cpu_usage=lambda: self.cpu,
                       cpu_limit=lambda: limit, mem_mb=lambda: 42.0, window_s=window_s)


def test_cpu_pct_from_cgroup_delta_and_limit():
    f = Fake()
    m = f.metrics(limit=0.5)
    f.t += 1.0
    f.cpu += 0.25                      # 0.25 s CPU in 1 s on a 0.5-core limit -> 50 %
    m.sample()
    assert m.snapshot()["cpu_pct"] == 50.0
    f.t += 2.0                          # idle for 2 s
    m.sample()
    assert m.snapshot()["cpu_pct"] == 0.0
    assert m.snapshot()["mem_mb"] == 42.0


def test_busy_pct_and_counters():
    f = Fake()
    m = f.metrics()
    m.on_processed(latency_ms=5, busy_s=0.2)
    m.on_processed(latency_ms=7, busy_s=0.3)
    m.on_drop()
    f.t += 1.0
    m.sample()
    s = m.snapshot()
    assert s["busy_pct"] == 50.0 and s["processed"] == 2 and s["dropped"] == 1
    f.t += 1.0
    m.sample()                          # busy time is per sample period
    assert m.snapshot()["busy_pct"] == 0.0


def test_rx_rate_and_latency_use_a_sliding_window():
    f = Fake()
    m = f.metrics(window_s=5.0)
    for i in range(10):                 # 10 datagrams with latency 1..10 ms
        m.on_rx()
        m.on_processed(latency_ms=i + 1, busy_s=0.0)
    s = m.snapshot()
    assert s["rx_rate"] == 2.0          # 10 / 5 s
    assert s["proc_latency_ms_p50"] == 5 and s["proc_latency_ms_p95"] == 10
    f.t += 5.1                          # all of them leave the window
    s = m.snapshot()
    assert s["rx_rate"] == 0.0 and s["proc_latency_ms_p95"] == 0.0


def test_snapshot_extra_fields():
    s = Fake().metrics().snapshot(node="fog-a", queue_len=3)
    assert s["node"] == "fog-a" and s["queue_len"] == 3


def test_percentile():
    assert percentile([], 95) == 0.0
    assert percentile([3, 1, 2], 50) == 2


def test_cgroup_readers(tmp_path):
    (tmp_path / "cpu.stat").write_text("usage_usec 2500000\nuser_usec 1\n")
    (tmp_path / "cpu.max").write_text("50000 100000\n")
    (tmp_path / "memory.current").write_text(str(64 * 2**20))
    assert read_cpu_usage_s(str(tmp_path)) == 2.5
    assert read_cpu_limit_cores(str(tmp_path)) == 0.5
    assert read_mem_mb(str(tmp_path)) == 64.0
    (tmp_path / "cpu.max").write_text("max 100000\n")
    assert read_cpu_limit_cores(str(tmp_path)) == 1.0      # no limit -> % of one core


def test_cgroup_readers_fall_back_outside_a_container(tmp_path):
    assert read_cpu_usage_s(str(tmp_path)) >= 0             # process time
    assert read_cpu_limit_cores(str(tmp_path)) == 1.0
    assert read_mem_mb(str(tmp_path)) > 0                   # VmRSS
