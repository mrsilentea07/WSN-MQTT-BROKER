"""Tests for fog.agent (HTTP endpoint) and the broker's agent routes."""

import asyncio
import json

from fog.agent import dispatch, serve_http
from fog.broker import Broker, BrokerProtocol, agent_routes, burn
from fog.metrics import Metrics

ROUTES = {("GET", "/health"): lambda b: (200, {"ok": True}),
          ("POST", "/echo"): lambda b: (200, {"got": b})}


def test_dispatch_routes_and_errors():
    assert dispatch(ROUTES, "GET", "/health?x=1", b"") == (200, {"ok": True})
    assert dispatch(ROUTES, "POST", "/echo", b'{"a": 1}') == (200, {"got": {"a": 1}})
    assert dispatch(ROUTES, "POST", "/echo", b"") == (200, {"got": None})
    assert dispatch(ROUTES, "GET", "/nope", b"")[0] == 404
    assert dispatch(ROUTES, "POST", "/health", b"")[0] == 405
    assert dispatch(ROUTES, "POST", "/echo", b"{bad")[0] == 400
    assert dispatch(ROUTES, "POST", "/echo", b"[1]")[0] == 400


async def http(port: int, method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    reader, writer = await asyncio.open_connection("::1", port)
    raw = json.dumps(body).encode() if body is not None else b""
    writer.write(f"{method} {path} HTTP/1.1\r\nHost: x\r\nContent-Length: {len(raw)}\r\n\r\n"
                 .encode() + raw)
    await writer.drain()
    data = await reader.read()
    writer.close()
    head, _, payload = data.partition(b"\r\n\r\n")
    return int(head.split()[1]), json.loads(payload)


def proto_for(broker: Broker, cost: float = 0.0) -> BrokerProtocol:
    m = Metrics(clock=lambda: 0.0, cpu_usage=lambda: 0.0, cpu_limit=lambda: 1.0,
                mem_mb=lambda: 10.0)
    return BrokerProtocol(broker, m, proc_cost_ms=cost, queue_max=2)


def test_http_metrics_health_config():
    async def run():
        broker = Broker("fog-a", 1, None)
        proto = proto_for(broker, cost=3)
        server = await serve_http(agent_routes(broker, proto, lambda: "ACTIVE"),
                                  host="::1", port=0)
        port = server.sockets[0].getsockname()[1]
        try:
            assert await http(port, "GET", "/health") == (200, {"ok": True})
            status, m = await http(port, "GET", "/metrics")
            assert status == 200
            assert m["node"] == "fog-a" and m["state"] == "ACTIVE" and m["clients"] == 0
            assert m["queue_len"] == 0 and m["queue_max"] == 2 and m["proc_cost_ms"] == 3
            for key in ("cpu_pct", "mem_mb", "rx_rate", "proc_latency_ms_p50",
                        "proc_latency_ms_p95", "busy_pct", "dropped", "ts_ms"):
                assert key in m
            assert await http(port, "POST", "/config", {"proc_cost_ms": 20}) == \
                (200, {"proc_cost_ms": 20.0})
            assert proto.proc_cost_ms == 20.0
            assert (await http(port, "POST", "/config", {"proc_cost_ms": -1}))[0] == 400
            assert (await http(port, "POST", "/config", {"other": 1}))[0] == 400
            assert await http(port, "GET", "/config") == (200, {"proc_cost_ms": 20.0})
            assert (await http(port, "GET", "/nope"))[0] == 404
        finally:
            server.close()
            await server.wait_closed()
    asyncio.run(run())


def test_queue_full_drops_and_counts():
    async def run():
        broker = Broker("fog-a", 1, None)
        proto = proto_for(broker)
        # no connection_made -> no worker: the queue (max 2) only fills
        for _ in range(3):
            proto.datagram_received(b"\x02\x16", ("::1", 5000))
        assert proto.queue.qsize() == 2 and proto.metrics.dropped == 1
    asyncio.run(run())


def test_burn_takes_about_the_cost():
    import time
    t = time.perf_counter()
    burn(20)
    assert 0.019 <= time.perf_counter() - t < 0.2
    burn(0)                                          # no-op


def test_worker_applies_cost_and_records_latency():
    from fog.broker import serve
    from loadgen.fake_sensor import FakeSensor, SensorConfig

    async def run():
        broker = Broker("fog-a", 1, None)
        m = Metrics()
        tr, proto = await serve(broker, host="::1", port=0, metrics=m, proc_cost_ms=5)
        port = tr.get_extra_info("sockname")[1]
        cfg = SensorConfig(broker="::1", port=port, node_id=100, local_port=0, qos=1, timeout=0.5)
        try:
            stats = await FakeSensor(cfg).run(count=3, interval=0.01)
        finally:
            tr.close()
        return stats, m.snapshot()

    stats, snap = asyncio.run(run())
    assert stats == {"sent": 3, "acked": 3, "failed": 0}
    assert snap["processed"] >= 5                      # CONNECT, REGISTER, 3 PUBLISH
    assert snap["proc_latency_ms_p50"] >= 5


def test_metrics_answer_while_the_worker_pays_a_big_cost():
    """#D24: with 300 ms per datagram and a full queue the agent must still answer at once
    (before, the busy loop ran in the event loop and /metrics took seconds)."""
    import socket
    import time

    from fog.broker import serve

    async def run():
        broker = Broker("fog-a", 1, None)
        tr, proto = await serve(broker, host="::1", port=0, proc_cost_ms=300)
        server = await serve_http(agent_routes(broker, proto, lambda: "ACTIVE"), host="::1", port=0)
        hport = server.sockets[0].getsockname()[1]
        udp = socket.socket(socket.AF_INET6, socket.SOCK_DGRAM)
        for _ in range(10):                                # ~3 s of work queued
            udp.sendto(b"\x02\x16", ("::1", tr.get_extra_info("sockname")[1]))
        udp.close()
        await asyncio.sleep(0.05)
        t0 = time.perf_counter()
        status, m = await asyncio.wait_for(_get(hport, "/metrics"), 1.0)
        took = time.perf_counter() - t0
        server.close()
        tr.close()
        return status, m, took

    status, m, took = asyncio.run(run())
    assert status == 200 and m["queue_len"] >= 5
    assert took < 0.5


async def _get(port, path):
    reader, writer = await asyncio.open_connection("::1", port)
    writer.write(f"GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".encode())
    raw = await reader.read()
    writer.close()
    head, _, body = raw.partition(b"\r\n\r\n")
    return int(head.split()[1]), json.loads(body)
