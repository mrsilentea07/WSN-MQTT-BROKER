"""Event log helper (SPEC §8), shared by every Python component.

One line per event, fields separated by a single space:

    <ts_ms> <component> <node> <event> <seq> key=value key=value ...

- ts_ms: Unix wall-clock in ms.
- seq: the measurement number of SPEC §3.6, or "-" when there is none.
- Values containing whitespace (or empty values) are wrapped in "...".

Lines go to stdout so `docker logs` and the experiment runner capture them.
"""

from __future__ import annotations

import os
import sys
import time

COMPONENTS = ("sensor", "broker", "agent", "controller", "subscriber", "loadgen", "runner")


def _value(v: object) -> str:
    s = str(v)
    if s == "" or any(c.isspace() for c in s) or '"' in s:
        return '"' + s.replace("\\", "\\\\").replace('"', '\\"') + '"'
    return s


def _token(name: str, s: str) -> str:
    if not s or any(c.isspace() for c in s):
        raise ValueError(f"{name} must be non-empty and contain no whitespace: {s!r}")
    return s


def format_event(component: str, node: str, event: str, seq: int | None = None, /,
                 *, ts_ms: int | None = None, **fields: object) -> str:
    """Build one SPEC §8 log line (without the trailing newline).

    The first four parameters are positional-only, so fields may reuse their
    names (SPEC §8: `subscriber ... recv node= seq= via=`).
    """
    if component not in COMPONENTS:
        raise ValueError(f"unknown component: {component!r}")
    if ts_ms is None:
        ts_ms = time.time_ns() // 1_000_000
    parts = [str(ts_ms), component, _token("node", node), _token("event", event),
             "-" if seq is None else str(seq)]
    for key, val in fields.items():
        if "=" in key:
            raise ValueError(f"field name must not contain '=': {key!r}")
        parts.append(f"{_token('field name', key)}={_value(val)}")
    return " ".join(parts)


def log_event(component: str, node: str, event: str, seq: int | None = None, /,
              **fields: object) -> None:
    """Print one SPEC §8 log line to stdout (flushed, so containers show it at once)."""
    print(format_event(component, node, event, seq, **fields), file=sys.stdout, flush=True)


class LineSink:
    """Writes each log line to stdout (docker logs) and appends it to a file."""

    def __init__(self, path: str | None):
        self.file = None
        if path:
            os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
            self.file = open(path, "a", buffering=1, encoding="utf-8")  # line-buffered

    def __call__(self, line: str) -> None:
        print(line, flush=True)
        if self.file:
            self.file.write(line + "\n")

    def close(self) -> None:
        if self.file:
            self.file.close()
            self.file = None
