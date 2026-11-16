"""MQTT-SN codec (SPEC §3): turns messages into bytes and bytes into messages.

Shared by the broker (fog/broker.py) and the fake sensor (loadgen/fake_sensor.py),
so the wire format is defined in exactly one place.

All multi-byte fields are big-endian (struct format "!").
We only use the 1-byte Length header (messages <= 255 bytes, SPEC §3.1).
"""

from __future__ import annotations

import ipaddress
import struct
from dataclasses import dataclass
from enum import IntEnum


# ---------------------------------------------------------------------------
# 1. Constants
# ---------------------------------------------------------------------------

class MsgType(IntEnum):
    """MsgType byte values we support (SPEC §3.2)."""
    ADVERTISE = 0x00
    GWINFO = 0x02
    CONNECT = 0x04
    CONNACK = 0x05
    REGISTER = 0x0A
    REGACK = 0x0B
    PUBLISH = 0x0C
    PUBACK = 0x0D
    PINGREQ = 0x16
    PINGRESP = 0x17
    DISCONNECT = 0x18


class ReturnCode(IntEnum):
    """ReturnCode byte in CONNACK / REGACK / PUBACK (SPEC §3.4)."""
    ACCEPTED = 0x00
    CONGESTION = 0x01
    INVALID_TOPIC_ID = 0x02
    NOT_SUPPORTED = 0x03


PROTOCOL_ID = 0x01  # fixed value in CONNECT


class DecodeError(ValueError):
    """Raised for malformed input. `reason` goes straight into the log
    (e.g. `event=drop reason=long_header`)."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


# ---------------------------------------------------------------------------
# 2. Flags byte (SPEC §3.3)
#    bit 7 DUP | bits 6-5 QoS | bit 4 Retain | bit 3 Will | bit 2 CleanSession | bits 1-0 TopicIdType
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Flags:
    dup: bool = False
    qos: int = 0              # 0 or 1 only
    retain: bool = False
    will: bool = False
    clean_session: bool = False
    topic_id_type: int = 0    # 0 = normal topic ID (the only one we use)

    def to_byte(self) -> int:
        return (
            (int(self.dup) << 7)
            | ((self.qos & 0b11) << 5)
            | (int(self.retain) << 4)
            | (int(self.will) << 3)
            | (int(self.clean_session) << 2)
            | (self.topic_id_type & 0b11)
        )

    @classmethod
    def from_byte(cls, b: int) -> "Flags":
        return cls(
            dup=bool(b & 0x80),
            qos=(b >> 5) & 0b11,
            retain=bool(b & 0x10),
            will=bool(b & 0x08),
            clean_session=bool(b & 0x04),
            topic_id_type=b & 0b11,
        )


# ---------------------------------------------------------------------------
# 3. One dataclass per message type.
#    Each one knows its TYPE, how to build its body (`_body`) and how to be
#    rebuilt from a body (`_from_body`). The header (Length | MsgType) is
#    added/removed in encode()/decode() below, in one place.
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Advertise:
    """05 | 00 | GwId(1) | Duration(2)"""
    gw_id: int
    duration: int
    TYPE = MsgType.ADVERTISE

    def _body(self) -> bytes:
        return struct.pack("!BH", self.gw_id, self.duration)

    @classmethod
    def _from_body(cls, body: bytes) -> "Advertise":
        _exact(body, 3)
        gw_id, duration = struct.unpack("!BH", body)
        return cls(gw_id, duration)


@dataclass(frozen=True)
class GwInfo:
    """Len | 02 | GwId(1) | GwAdd(16 bytes IPv6)   (project extension, DECISIONS #D3)"""
    gw_id: int
    gw_addr: str  # e.g. "fd01::11"
    TYPE = MsgType.GWINFO

    def _body(self) -> bytes:
        return struct.pack("!B", self.gw_id) + ipaddress.IPv6Address(self.gw_addr).packed

    @classmethod
    def _from_body(cls, body: bytes) -> "GwInfo":
        _exact(body, 1 + 16)
        return cls(body[0], str(ipaddress.IPv6Address(body[1:])))


@dataclass(frozen=True)
class Connect:
    """Len | 04 | Flags(1) | ProtocolId(1)=0x01 | Duration(2) | ClientId(n)"""
    client_id: str           # "n<NodeID>", 1-23 bytes
    duration: int = 60       # keep-alive seconds
    flags: Flags = Flags(clean_session=True)
    TYPE = MsgType.CONNECT

    def _body(self) -> bytes:
        cid = self.client_id.encode("ascii")
        if not 1 <= len(cid) <= 23:
            raise ValueError("client_id must be 1-23 bytes")
        return struct.pack("!BBH", self.flags.to_byte(), PROTOCOL_ID, self.duration) + cid

    @classmethod
    def _from_body(cls, body: bytes) -> "Connect":
        _at_least(body, 4 + 1)
        flags, proto, duration = struct.unpack("!BBH", body[:4])
        if proto != PROTOCOL_ID:
            raise DecodeError("bad_protocol_id")
        return cls(_ascii(body[4:]), duration, Flags.from_byte(flags))


@dataclass(frozen=True)
class Connack:
    """03 | 05 | ReturnCode(1)"""
    return_code: ReturnCode = ReturnCode.ACCEPTED
    TYPE = MsgType.CONNACK

    def _body(self) -> bytes:
        return struct.pack("!B", self.return_code)

    @classmethod
    def _from_body(cls, body: bytes) -> "Connack":
        _exact(body, 1)
        return cls(_return_code(body[0]))


@dataclass(frozen=True)
class Register:
    """Len | 0A | TopicId(2) | MsgId(2) | TopicName(n)"""
    topic_id: int            # 0x0000 when sent by a client
    msg_id: int
    topic_name: str          # "wsn/<NodeID>/data"
    TYPE = MsgType.REGISTER

    def _body(self) -> bytes:
        return struct.pack("!HH", self.topic_id, self.msg_id) + self.topic_name.encode("ascii")

    @classmethod
    def _from_body(cls, body: bytes) -> "Register":
        _at_least(body, 4 + 1)
        topic_id, msg_id = struct.unpack("!HH", body[:4])
        return cls(topic_id, msg_id, _ascii(body[4:]))


@dataclass(frozen=True)
class Regack:
    """07 | 0B | TopicId(2) | MsgId(2) | ReturnCode(1)"""
    topic_id: int
    msg_id: int
    return_code: ReturnCode = ReturnCode.ACCEPTED
    TYPE = MsgType.REGACK

    def _body(self) -> bytes:
        return struct.pack("!HHB", self.topic_id, self.msg_id, self.return_code)

    @classmethod
    def _from_body(cls, body: bytes) -> "Regack":
        _exact(body, 5)
        topic_id, msg_id, rc = struct.unpack("!HHB", body)
        return cls(topic_id, msg_id, _return_code(rc))


@dataclass(frozen=True)
class Publish:
    """Len | 0C | Flags(1) | TopicId(2) | MsgId(2) | Data(n)"""
    topic_id: int
    msg_id: int              # 0 for QoS 0, 1..65535 for QoS 1
    data: bytes
    flags: Flags = Flags(qos=1)
    TYPE = MsgType.PUBLISH

    def _body(self) -> bytes:
        return struct.pack("!BHH", self.flags.to_byte(), self.topic_id, self.msg_id) + self.data

    @classmethod
    def _from_body(cls, body: bytes) -> "Publish":
        _at_least(body, 5)
        flags, topic_id, msg_id = struct.unpack("!BHH", body[:5])
        return cls(topic_id, msg_id, bytes(body[5:]), Flags.from_byte(flags))


@dataclass(frozen=True)
class Puback:
    """07 | 0D | TopicId(2) | MsgId(2) | ReturnCode(1)"""
    topic_id: int
    msg_id: int
    return_code: ReturnCode = ReturnCode.ACCEPTED
    TYPE = MsgType.PUBACK

    def _body(self) -> bytes:
        return struct.pack("!HHB", self.topic_id, self.msg_id, self.return_code)

    @classmethod
    def _from_body(cls, body: bytes) -> "Puback":
        _exact(body, 5)
        topic_id, msg_id, rc = struct.unpack("!HHB", body)
        return cls(topic_id, msg_id, _return_code(rc))


@dataclass(frozen=True)
class Pingreq:
    """02 | 16   (no ClientId: we have no sleeping clients)"""
    TYPE = MsgType.PINGREQ

    def _body(self) -> bytes:
        return b""

    @classmethod
    def _from_body(cls, body: bytes) -> "Pingreq":
        _exact(body, 0)
        return cls()


@dataclass(frozen=True)
class Pingresp:
    """02 | 17"""
    TYPE = MsgType.PINGRESP

    def _body(self) -> bytes:
        return b""

    @classmethod
    def _from_body(cls, body: bytes) -> "Pingresp":
        _exact(body, 0)
        return cls()


@dataclass(frozen=True)
class Disconnect:
    """02 | 18   (no Duration)"""
    TYPE = MsgType.DISCONNECT

    def _body(self) -> bytes:
        return b""

    @classmethod
    def _from_body(cls, body: bytes) -> "Disconnect":
        _exact(body, 0)
        return cls()


Message = (Advertise | GwInfo | Connect | Connack | Register | Regack
           | Publish | Puback | Pingreq | Pingresp | Disconnect)

_BY_TYPE = {cls.TYPE: cls for cls in (
    Advertise, GwInfo, Connect, Connack, Register, Regack,
    Publish, Puback, Pingreq, Pingresp, Disconnect,
)}


# ---------------------------------------------------------------------------
# 4. Public API: encode() / decode()
# ---------------------------------------------------------------------------

def encode(msg: Message) -> bytes:
    """Message object -> bytes on the wire: Length | MsgType | body."""
    body = msg._body()
    length = 2 + len(body)
    if length > 255:
        raise ValueError("message > 255 bytes needs a 3-byte header (not used, SPEC §3.1)")
    return bytes([length, msg.TYPE]) + body


def decode(data: bytes) -> Message:
    """Bytes from a UDP datagram -> Message object. Raises DecodeError."""
    if len(data) < 2:
        raise DecodeError("too_short")
    if data[0] == 0x01:
        raise DecodeError("long_header")
    if data[0] != len(data):
        raise DecodeError("bad_length")
    cls = _BY_TYPE.get(data[1])
    if cls is None:
        raise DecodeError("unsupported_type")
    return cls._from_body(data[2:])


# ---------------------------------------------------------------------------
# 5. PUBLISH payload (SPEC §3.6): 12 bytes node_id(2) | seq(4) | ts_ms(4) | value(2)
# ---------------------------------------------------------------------------

_PAYLOAD = struct.Struct("!HIIh")  # value is signed (temperature x 100 can be negative)


@dataclass(frozen=True)
class SensorData:
    node_id: int
    seq: int
    ts_ms: int
    value: int

    def pack(self) -> bytes:
        return _PAYLOAD.pack(self.node_id, self.seq, self.ts_ms & 0xFFFFFFFF, self.value)

    @classmethod
    def unpack(cls, data: bytes) -> "SensorData":
        if len(data) != _PAYLOAD.size:
            raise DecodeError("bad_payload_length")
        return cls(*_PAYLOAD.unpack(data))


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def _exact(body: bytes, n: int) -> None:
    if len(body) != n:
        raise DecodeError("bad_length")


def _at_least(body: bytes, n: int) -> None:
    if len(body) < n:
        raise DecodeError("bad_length")


def _ascii(raw: bytes) -> str:
    try:
        return raw.decode("ascii")
    except UnicodeDecodeError:
        raise DecodeError("bad_string") from None


def _return_code(b: int) -> ReturnCode:
    try:
        return ReturnCode(b)
    except ValueError:
        raise DecodeError("bad_return_code") from None
