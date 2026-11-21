"""Tests for fog/persist.py: broker snapshot on disk (#D10)."""

import json
import os
import time

from fog.broker import Broker
from fog.mqttsn import Connack, Connect, Puback, Publish, Regack, Register, ReturnCode, \
    SensorData, decode, encode
from fog.persist import SnapshotFile, load, save

S2 = ("fd00::202:2:2:2", 1884)
SUB = ("fd01::30", 1885)


def broker(t=None) -> Broker:
    t = t if t is not None else [1000]
    return Broker("fog-a", 1, SUB, clock=lambda: t[0])


def replies(b, msg, addr=S2):
    return [decode(d) for d, dst in b.handle(encode(msg), addr) if dst == addr]


def fwds(b, msg, addr=S2):
    return [json.loads(d) for d, dst in b.handle(encode(msg), addr) if dst == SUB]


def busy(b: Broker) -> Broker:
    assert replies(b, Connect("n2")) == [Connack(ReturnCode.ACCEPTED)]
    (regack,) = replies(b, Register(0, 1, "wsn/2/data"))
    assert isinstance(regack, Regack)
    assert replies(b, Publish(1, 101, SensorData(2, 1, 0, 2000).pack())) == [Puback(1, 101)]
    return b


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


# --- save / load -------------------------------------------------------------

def test_save_load_round_trip(tmp_path):
    p = str(tmp_path / "s.json")
    snap = busy(broker()).export_state()
    size = save(snap, p)
    assert load(p) == snap
    assert size == os.path.getsize(p)
    assert not os.path.exists(p + ".tmp")          # temp file renamed away


def test_load_missing_file_is_none(tmp_path):
    assert load(str(tmp_path / "nope.json")) is None


def test_save_replaces_old_file(tmp_path):
    p = str(tmp_path / "s.json")
    save({"a": 1}, p)
    save({"a": 2}, p)
    assert load(p) == {"a": 2}


# --- restore -------------------------------------------------------------------

def test_restore_brings_clients_back_without_connect(tmp_path, capsys):
    p = str(tmp_path / "s.json")
    save(busy(broker()).export_state(), p)
    b = broker([500_000])                           # restarted later
    assert SnapshotFile(b, p).restore() == "restored"
    assert replies(b, Publish(1, 102, SensorData(2, 2, 0, 2000).pack())) == [Puback(1, 102)]
    assert "state_restore" in capsys.readouterr().out


def test_restore_refreshes_keepalive(tmp_path):
    p = str(tmp_path / "s.json")
    save(busy(broker([1000])).export_state(), p)
    t = [10_000_000]                                # far beyond 1.5 x 60 s
    b = broker(t)
    SnapshotFile(b, p).restore()
    assert b.state.clients["n2"].last_seen_ms == 10_000_000
    assert b.tick() == []                           # nobody marked LOST


def test_restore_keeps_duplicate_detection(tmp_path):
    p = str(tmp_path / "s.json")
    save(busy(broker()).export_state(), p)
    b = broker()
    SnapshotFile(b, p).restore()
    data = SensorData(2, 1, 0, 2000).pack()
    assert fwds(b, Publish(1, 101, data)) == []     # MsgId 101 was forwarded before the restart


def test_restore_missing(tmp_path):
    b = broker()
    assert SnapshotFile(b, str(tmp_path / "s.json")).restore() == "missing"
    assert b.state.clients == {}


def test_restore_ignores_stale_file(tmp_path):
    p = str(tmp_path / "s.json")
    save(busy(broker()).export_state(), p)
    old = time.time() - 120
    os.utime(p, (old, old))
    b = broker()
    assert SnapshotFile(b, p, max_age_s=60).restore() == "stale"
    assert b.state.clients == {}


def test_restore_bad_file_starts_empty(tmp_path):
    p = tmp_path / "s.json"
    p.write_text('{"version": 1')                   # cut short
    b = broker()
    assert SnapshotFile(b, str(p)).restore() == "bad"
    assert b.state.clients == {}
    p.write_text('{"version": 1}')                  # valid JSON, missing fields
    assert SnapshotFile(b, str(p)).restore() == "bad"


# --- save_if_due -----------------------------------------------------------------

def test_save_only_when_changed_or_heartbeat(tmp_path):
    p = str(tmp_path / "s.json")
    clock = Clock()
    b = broker()
    sf = SnapshotFile(b, p, heartbeat_s=10, clock=clock)
    sf.restore()                                    # missing
    assert sf.save_if_due() is True                 # first save
    assert sf.save_if_due() is False                # nothing changed
    busy(b)
    assert sf.save_if_due() is True                 # version changed
    assert load(p) == b.export_state()
    clock.t = 9.9
    assert sf.save_if_due() is False
    clock.t = 10.0
    assert sf.save_if_due() is True                 # heartbeat keeps the file young


def test_forced_save_is_logged(tmp_path, capsys):
    p = str(tmp_path / "s.json")
    b = busy(broker())
    sf = SnapshotFile(b, p)
    sf.restore()
    sf.save_if_due()
    assert sf.save_if_due(force=True) is True
    assert "state_save" in capsys.readouterr().out


def test_save_error_is_logged_not_raised(tmp_path, capsys):
    b = busy(broker())
    sf = SnapshotFile(b, str(tmp_path / "no_dir" / "s.json"))
    assert sf.save_if_due() is False
    assert "state_save_error" in capsys.readouterr().out


# --- snapshot of another broker = offline migration ----------------------------

def test_restore_own_snapshot_is_not_foreign(tmp_path):
    p = str(tmp_path / "s.json")
    save(busy(broker()).export_state(), p)
    sf = SnapshotFile(broker(), p)
    sf.restore()
    assert sf.from_gw is None


def test_restore_foreign_snapshot_remembers_source_gw(tmp_path, capsys):
    p = str(tmp_path / "s.json")
    save(busy(broker()).export_state(), p)               # written by fog-a, gw_id 1
    b = Broker("fog-b", 2, SUB, gw_addr="fd01::11")
    sf = SnapshotFile(b, p)
    assert sf.restore() == "restored"
    assert sf.from_gw == 1 and b.state.gw_id == 2
    assert "from_gw=1" in capsys.readouterr().out
    assert len(b.announce()) == 1                         # n2 is told to switch to fog-b
