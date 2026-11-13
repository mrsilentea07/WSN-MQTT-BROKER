"""Tests for fog/mqttsn.py (SPEC §3).

For every message type:
  1. known bytes: encode() gives exactly the bytes written by hand from SPEC §3.4,
     and decode() of those bytes gives back the same object;
  2. round-trip: decode(encode(msg)) == msg.
Plus tests for malformed input (DecodeError reasons).
"""

import pytest

from fog.mqttsn import (
    Advertise, Connack, Connect, DecodeError, Disconnect, Flags, GwInfo,
    Pingreq, Pingresp, Puback, Publish, Regack, Register, ReturnCode,
    SensorData, decode, encode,
)

# 12-byte payload used in PUBLISH: node 2, seq 1, ts 10000 ms, value 21.50 C
PAYLOAD = SensorData(node_id=2, seq=1, ts_ms=10_000, value=2150)
PAYLOAD_HEX = "0002" "00000001" "00002710" "0866"

# (message object, expected bytes in hex). Spaces separate the fields: Len | Type | ...
KNOWN = [
    (Advertise(gw_id=1, duration=900),
     "05 00 01 0384"),
    (GwInfo(gw_id=2, gw_addr="fd01::11"),
     "13 02 02 fd010000000000000000000000000011"),
    (Connect(client_id="n2", duration=60),
     "08 04 04 01 003c 6e32"),                          # Flags: CleanSession=1, "n2"
    (Connack(ReturnCode.ACCEPTED),
     "03 05 00"),
    (Connack(ReturnCode.CONGESTION),
     "03 05 01"),
    (Register(topic_id=0, msg_id=1, topic_name="wsn/2/data"),
     "10 0a 0000 0001 77736e2f322f64617461"),
    (Regack(topic_id=1, msg_id=1),
     "07 0b 0001 0001 00"),
    (Regack(topic_id=0, msg_id=1, return_code=ReturnCode.INVALID_TOPIC_ID),
     "07 0b 0000 0001 02"),
    (Publish(topic_id=1, msg_id=5, data=PAYLOAD.pack()),          # QoS 1 (default)
     "13 0c 20 0001 0005 " + PAYLOAD_HEX),
    (Publish(topic_id=1, msg_id=5, data=PAYLOAD.pack(), flags=Flags(dup=True, qos=1)),
     "13 0c a0 0001 0005 " + PAYLOAD_HEX),                        # retransmit
    (Publish(topic_id=1, msg_id=0, data=PAYLOAD.pack(), flags=Flags(qos=0)),
     "13 0c 00 0001 0000 " + PAYLOAD_HEX),                        # QoS 0
    (Puback(topic_id=1, msg_id=5),
     "07 0d 0001 0005 00"),
    (Pingreq(), "02 16"),
    (Pingresp(), "02 17"),
    (Disconnect(), "02 18"),
]


def _ids(case):
    return type(case).__name__ if not isinstance(case, str) else case


@pytest.mark.parametrize("msg,hexstr", KNOWN, ids=[_ids(m) for m, _ in KNOWN])
def test_encode_known_bytes(msg, hexstr):
    assert encode(msg) == bytes.fromhex(hexstr)


@pytest.mark.parametrize("msg,hexstr", KNOWN, ids=[_ids(m) for m, _ in KNOWN])
def test_decode_known_bytes(msg, hexstr):
    assert decode(bytes.fromhex(hexstr)) == msg


@pytest.mark.parametrize("msg,_", KNOWN, ids=[_ids(m) for m, _ in KNOWN])
def test_round_trip(msg, _):
    assert decode(encode(msg)) == msg


# --- Flags byte (SPEC §3.3) ------------------------------------------------

@pytest.mark.parametrize("flags,byte", [
    (Flags(), 0x00),
    (Flags(qos=1), 0x20),
    (Flags(dup=True, qos=1), 0xA0),
    (Flags(clean_session=True), 0x04),
    (Flags(dup=True, qos=1, retain=True, will=True, clean_session=True, topic_id_type=0), 0xBC),
])
def test_flags(flags, byte):
    assert flags.to_byte() == byte
    assert Flags.from_byte(byte) == flags


# --- Payload (SPEC §3.6) ---------------------------------------------------

def test_payload_known_bytes():
    assert PAYLOAD.pack() == bytes.fromhex(PAYLOAD_HEX)
    assert SensorData.unpack(bytes.fromhex(PAYLOAD_HEX)) == PAYLOAD


def test_payload_negative_value():
    d = SensorData(node_id=3, seq=7, ts_ms=0, value=-500)        # -5.00 C
    assert d.pack()[-2:] == bytes.fromhex("fe0c")
    assert SensorData.unpack(d.pack()) == d


def test_payload_ts_wraps_mod_2_32():
    d = SensorData(node_id=1, seq=1, ts_ms=2**32 + 5, value=0)
    assert SensorData.unpack(d.pack()).ts_ms == 5


def test_payload_wrong_length():
    with pytest.raises(DecodeError) as e:
        SensorData.unpack(b"\x00" * 11)
    assert e.value.reason == "bad_payload_length"


# --- Malformed input: decode() must raise DecodeError with the right reason --

@pytest.mark.parametrize("hexstr,reason", [
    ("", "too_short"),
    ("02", "too_short"),
    ("01 0007 0d 0001 0005 00", "long_header"),                 # 3-byte header (SPEC §3.1)
    ("08 0d 0001 0005 00", "bad_length"),                       # Length says 8, real 7
    ("02 12", "unsupported_type"),                              # SUBSCRIBE: out of scope
    ("02 0e", "unsupported_type"),                              # PUBREC (QoS 2): out of scope
    ("04 05 00 00", "bad_length"),                              # CONNACK with extra byte
    ("03 16 00", "bad_length"),                                 # PINGREQ with ClientId
    ("08 04 04 02 003c 6e32", "bad_protocol_id"),
    ("06 04 04 01 003c", "bad_length"),                         # CONNECT without ClientId
    ("07 0d 0001 0005 09", "bad_return_code"),
    ("07 04 04 01 003c ff", "bad_string"),                      # non-ASCII ClientId
])
def test_decode_errors(hexstr, reason):
    with pytest.raises(DecodeError) as e:
        decode(bytes.fromhex(hexstr))
    assert e.value.reason == reason


# --- encode() refuses things the SPEC does not allow -------------------------

def test_encode_too_long():
    with pytest.raises(ValueError):
        encode(Publish(topic_id=1, msg_id=1, data=b"x" * 250))      # 7 + 250 > 255


def test_encode_client_id_too_long():
    with pytest.raises(ValueError):
        encode(Connect(client_id="n" * 24))
