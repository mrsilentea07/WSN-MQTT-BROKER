"""Tests for loadgen/fake_sensor.py against a tiny scripted broker on [::1].

The scripted broker decodes everything it receives (so the test can check the
exact message sequence) and answers CONNACK / REGACK / PUBACK, optionally
ignoring some PUBLISH datagrams to exercise retransmission.
"""

import asyncio

import pytest

from fog.mqttsn import (
    Connack, Connect, Disconnect, Pingreq, Pingresp, Puback, Publish, Regack, Register,
    ReturnCode, SensorData, decode, encode,
)
from loadgen.fake_sensor import FakeSensor, SensorConfig, SensorError

TOPIC_ID = 7


class ScriptedBroker(asyncio.DatagramProtocol):
    def __init__(self, ignore_publishes: int = 0, connack_rc=ReturnCode.ACCEPTED):
        self.received = []
        self.ignore_publishes = ignore_publishes   # drop this many PUBLISH first
        self.connack_rc = connack_rc

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        msg = decode(data)
        self.received.append(msg)
        reply = None
        if isinstance(msg, Connect):
            reply = Connack(self.connack_rc)
        elif isinstance(msg, Register):
            reply = Regack(TOPIC_ID, msg.msg_id)
        elif isinstance(msg, Pingreq):
            reply = Pingresp()
        elif isinstance(msg, Publish) and msg.flags.qos == 1:
            if self.ignore_publishes > 0:
                self.ignore_publishes -= 1
            else:
                reply = Puback(msg.topic_id, msg.msg_id)
        if reply is not None:
            self.transport.sendto(encode(reply), addr)


async def scenario(broker: ScriptedBroker, *, qos: int, count: int, attempts: int = 3,
                   ping: bool = False):
    loop = asyncio.get_running_loop()
    transport, _ = await loop.create_datagram_endpoint(lambda: broker, local_addr=("::1", 0))
    port = transport.get_extra_info("sockname")[1]
    cfg = SensorConfig(broker="::1", port=port, node_id=100, local_port=0, qos=qos,
                       timeout=0.2, attempts=attempts)
    try:
        return await FakeSensor(cfg).run(count=count, interval=0.01, ping=ping)
    finally:
        await asyncio.sleep(0.05)          # let the final DISCONNECT arrive
        transport.close()


def test_qos0_message_sequence():
    broker = ScriptedBroker()
    stats = asyncio.run(scenario(broker, qos=0, count=3))
    types = [type(m) for m in broker.received]
    assert types == [Connect, Register, Publish, Publish, Publish, Disconnect]

    connect, register = broker.received[0], broker.received[1]
    assert connect.client_id == "n100"
    assert (register.topic_id, register.topic_name) == (0, "wsn/100/data")

    pubs = broker.received[2:5]
    assert all(p.topic_id == TOPIC_ID and p.msg_id == 0 and p.flags.qos == 0 for p in pubs)
    readings = [SensorData.unpack(p.data) for p in pubs]
    assert [r.seq for r in readings] == [1, 2, 3]
    assert all(r.node_id == 100 for r in readings)
    assert stats == {"sent": 3, "acked": 0, "failed": 0}


def test_qos1_gets_puback_with_distinct_msg_ids():
    broker = ScriptedBroker()
    stats = asyncio.run(scenario(broker, qos=1, count=3))
    pubs = [m for m in broker.received if isinstance(m, Publish)]
    assert len(pubs) == 3
    msg_ids = [p.msg_id for p in pubs]
    assert 0 not in msg_ids and len(set(msg_ids)) == 3
    assert not any(p.flags.dup for p in pubs)
    assert stats == {"sent": 3, "acked": 3, "failed": 0}


def test_qos1_retransmits_with_dup_and_same_msg_id(capsys):
    broker = ScriptedBroker(ignore_publishes=1)
    stats = asyncio.run(scenario(broker, qos=1, count=1))
    pubs = [m for m in broker.received if isinstance(m, Publish)]
    assert len(pubs) == 2
    assert (pubs[0].flags.dup, pubs[1].flags.dup) == (False, True)
    assert pubs[0].msg_id == pubs[1].msg_id
    assert pubs[0].data == pubs[1].data
    assert stats == {"sent": 1, "acked": 1, "failed": 0}
    assert " loadgen n100 retx 1 attempt=2" in capsys.readouterr().out


def test_qos1_gives_up_after_all_attempts(capsys):
    broker = ScriptedBroker(ignore_publishes=99)
    stats = asyncio.run(scenario(broker, qos=1, count=1, attempts=3))
    assert len([m for m in broker.received if isinstance(m, Publish)]) == 3
    assert stats == {"sent": 1, "acked": 0, "failed": 1}
    assert " loadgen n100 pub_fail 1 " in capsys.readouterr().out


def test_rejected_connect_raises():
    broker = ScriptedBroker(connack_rc=ReturnCode.CONGESTION)
    with pytest.raises(SensorError, match="CONNECT rejected"):
        asyncio.run(scenario(broker, qos=0, count=1))


def test_ping_gets_pingresp(capsys):
    broker = ScriptedBroker()
    asyncio.run(scenario(broker, qos=1, count=1, ping=True))
    assert [type(m) for m in broker.received] == [Connect, Register, Pingreq, Publish, Disconnect]
    assert " loadgen n100 pingresp - rtt_ms=" in capsys.readouterr().out


def test_default_qos_is_1():
    from loadgen.fake_sensor import SensorConfig
    assert SensorConfig().qos == 1
