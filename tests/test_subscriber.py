"""Tests for subscriber.handle (SPEC §3.8, §8)."""

import asyncio
import json
import socket

import pytest

from fog.mqttsn import SensorData
from subscriber.subscriber import LineSink, handle, serve


def fwd(via="fog-a", data=None, **extra) -> bytes:
    """Build a datagram the way the broker does (SPEC §3.8)."""
    if data is None:
        data = SensorData(2, 5, 120000, 2013).pack()
    doc = {"via": via, "client": "n2", "topic": "wsn/2/data", "data_hex": data.hex(), **extra}
    return json.dumps(doc, separators=(",", ":")).encode()


def test_known_bytes_from_spec():
    # The exact example of SPEC §3.8
    dg = b'{"via":"fog-a","client":"n2","topic":"wsn/2/data","data_hex":"0002000000050001d4c007dd"}'
    assert handle(dg, ts_ms=1) == "1 subscriber subscriber recv 5 node=n2 via=fog-a ts=120000 value=2013"


def test_via_shows_which_broker():
    assert " via=fog-b " in handle(fwd(via="fog-b"), ts_ms=1)


def test_negative_value_int16():
    line = handle(fwd(data=SensorData(7, 1, 0, -150).pack()), ts_ms=1)
    assert line == "1 subscriber subscriber recv 1 node=n7 via=fog-a ts=0 value=-150"


@pytest.mark.parametrize("dg", [
    b"not json",
    b"\xff\xfe",                                   # not UTF-8
    b"[1, 2]",                                     # JSON but not an object
    b'{"client":"n2","data_hex":"00"}',            # missing via
    b'{"via":"fog-a"}',                            # missing data_hex
    b'{"via":"fog-a","data_hex":"zz"}',            # bad hex
    b'{"via":"fog-a","data_hex":5}',               # data_hex not a string
])
def test_bad_json_is_dropped(dg):
    assert handle(dg, ts_ms=1) == "1 subscriber subscriber drop - reason=bad_json"


@pytest.mark.parametrize("n", [0, 11, 13])
def test_wrong_payload_length_is_dropped(n):
    line = handle(fwd(data=bytes(n)), ts_ms=1)
    assert line == "1 subscriber subscriber drop - reason=bad_payload_length via=fog-a"


def test_default_timestamp_is_wall_clock():
    ts = int(handle(fwd()).split()[0])
    assert ts > 1_700_000_000_000                  # Unix ms, i.e. after 2023


def test_sink_appends_to_file(tmp_path, capsys):
    path = tmp_path / "sub" / "subscriber.log"        # parent dir is created
    for line in ("a", "b"):
        sink = LineSink(str(path))                    # reopen: must append, not truncate
        sink(line)
        sink.close()
    assert path.read_text() == "a\nb\n"
    assert capsys.readouterr().out == "a\nb\n"


def test_udp_end_to_end():
    async def scenario():
        lines = []
        tr = await serve(lines.append, host="::1", port=0)     # port 0 = any free port
        port = tr.get_extra_info("sockname")[1]
        loop = asyncio.get_running_loop()
        out, _ = await loop.create_datagram_endpoint(
            asyncio.DatagramProtocol, remote_addr=("::1", port), family=socket.AF_INET6)
        out.sendto(fwd())
        out.sendto(b"garbage")
        for _ in range(100):
            if len(lines) == 2:
                break
            await asyncio.sleep(0.01)
        out.close()
        tr.close()
        return lines
    lines = asyncio.run(scenario())
    assert len(lines) == 2
    assert " recv 5 node=n2 via=fog-a " in lines[0]
    assert lines[1].endswith(" drop - reason=bad_json")
