"""Tests for fog.watch (formatting; the HTTP side is covered in test_agent)."""

from fog.watch import HEADER, format_line


def test_format_line_columns():
    line = format_line({"node": "fog-a", "cpu_pct": 12.34, "busy_pct": 10, "mem_mb": 30.5,
                        "clients": 5, "rx_rate": 0.5, "queue_len": 0,
                        "proc_latency_ms_p50": 0.2, "proc_latency_ms_p95": 1.25,
                        "dropped": 0, "proc_cost_ms": 20})
    assert line.split() == ["fog-a", "12.3", "10.0", "30.5", "5", "0.50", "0", "0.20", "1.25",
                            "0", "20"]
    assert len(HEADER.split()) == len(line.split())


def test_format_line_missing_fields_are_zero():
    assert format_line({"node": "fog-b"}).split()[1] == "0.0"
