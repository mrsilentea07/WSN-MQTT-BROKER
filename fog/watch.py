"""Watch the agents' /metrics (and change PROC_COST_MS) from inside the wsnfog network.

    python -m fog.watch fd01::10 fd01::11            # one line per broker every second
    python -m fog.watch --set 20 fd01::10            # POST /config {"proc_cost_ms": 20}

Debugging/demo tool; the controller reads /metrics itself.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.request

COLUMNS = (("node", "{:<6}"), ("cpu_pct", "{:>6.1f}"), ("busy_pct", "{:>6.1f}"),
           ("mem_mb", "{:>6.1f}"), ("clients", "{:>4}"), ("rx_rate", "{:>7.2f}"),
           ("queue_len", "{:>5}"), ("proc_latency_ms_p50", "{:>8.2f}"),
           ("proc_latency_ms_p95", "{:>8.2f}"), ("dropped", "{:>6}"), ("proc_cost_ms", "{:>5g}"))
HEADER = "node     cpu%  busy%  memMB  cli  rx/s    queue   p50ms    p95ms  drop  cost"


def format_line(m: dict) -> str:
    return " ".join(fmt.format(m.get(key, 0)) for key, fmt in COLUMNS)


def _url(host: str, path: str, port: int) -> str:
    return f"http://[{host}]:{port}{path}"


def get_metrics(host: str, port: int = 8000, timeout: float = 1.0) -> dict:
    with urllib.request.urlopen(_url(host, "/metrics", port), timeout=timeout) as r:
        return json.load(r)


def set_cost(host: str, cost: float, port: int = 8000, timeout: float = 2.0) -> dict:
    req = urllib.request.Request(_url(host, "/config", port), method="POST",
                                 data=json.dumps({"proc_cost_ms": cost}).encode(),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.load(r)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("hosts", nargs="+")
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--interval", type=float, default=1.0)
    p.add_argument("--count", type=int, default=0, help="samples, 0 = forever")
    p.add_argument("--set", type=float, metavar="COST_MS", help="set proc_cost_ms and exit")
    a = p.parse_args(argv)
    if a.set is not None:
        for h in a.hosts:
            print(h, set_cost(h, a.set, a.port))
        return 0
    print(HEADER)
    n = 0
    while a.count == 0 or n < a.count:
        for h in a.hosts:
            try:
                print(format_line(get_metrics(h, a.port)), flush=True)
            except OSError as e:
                print(f"{h:<6} unreachable ({e})", flush=True)
        n += 1
        if a.count == 0 or n < a.count:
            time.sleep(a.interval)
    return 0


if __name__ == "__main__":
    sys.exit(main())
