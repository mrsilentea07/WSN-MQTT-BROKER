"""Tests for fog/eventlog.py (SPEC §8 log line format)."""

import pytest

from fog.eventlog import format_event, log_event


def test_basic_line_with_seq_and_fields():
    line = format_event("loadgen", "n100", "puback", 5, ts_ms=1000, rtt_ms=12, msg_id=3)
    assert line == "1000 loadgen n100 puback 5 rtt_ms=12 msg_id=3"


def test_missing_seq_is_dash():
    assert format_event("broker", "fog-a", "client_lost", ts_ms=7) == "7 broker fog-a client_lost -"


def test_value_with_space_is_quoted():
    line = format_event("broker", "fog-a", "drop", ts_ms=1, reason="bad length")
    assert line == '1 broker fog-a drop - reason="bad length"'


def test_empty_value_and_quote_are_escaped():
    line = format_event("broker", "fog-a", "x", ts_ms=1, a="", b='say "hi"')
    assert line == '1 broker fog-a x - a="" b="say \\"hi\\""'


def test_ts_defaults_to_wall_clock_ms():
    ts = int(format_event("runner", "r", "run_start").split()[0])
    assert ts > 1_700_000_000_000  # ms since epoch, after 2023


@pytest.mark.parametrize("args", [
    ("nope", "n1", "e"),
    ("broker", "fog a", "e"),
    ("broker", "fog-a", ""),
])
def test_invalid_tokens_raise(args):
    with pytest.raises(ValueError):
        format_event(*args)


def test_fields_may_reuse_parameter_names():
    line = format_event("subscriber", "sub", "recv", ts_ms=1, node="n2", seq=4, via="fog-a")
    assert line == "1 subscriber sub recv - node=n2 seq=4 via=fog-a"


def test_log_event_prints_one_line(capsys):
    log_event("subscriber", "sub", "recv", 9, node="n2", seq=9, via="fog-a")
    out = capsys.readouterr().out
    assert out.endswith(" subscriber sub recv 9 node=n2 seq=9 via=fog-a\n")
    assert out.count("\n") == 1
