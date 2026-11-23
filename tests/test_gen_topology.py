"""Tests for wsn.tools.gen_topology (Cooja .csc generator)."""

import math
import os
import xml.etree.ElementTree as ET

import pytest

from wsn.tools.gen_topology import FOREVER_MS, WSN_DIR, auto_side, main, place, render


def _dist(a, b):
    return math.hypot(a[0] - b[0], a[1] - b[1])


@pytest.mark.parametrize("n", [1, 5, 10, 25, 50])
def test_place_connected_spaced_and_inside(n):
    t = place(n, seed=7)
    assert len(t.positions) == n + 1 and t.positions[0] == (0.0, 0.0)
    assert all(h >= 1 for h in t.hops()[1:])                  # every sensor reaches the BR
    half = t.side / 2
    for i, p in enumerate(t.positions):
        assert abs(p[0]) <= half and abs(p[1]) <= half
        for q in t.positions[i + 1:]:
            assert _dist(p, q) >= t.min_dist - 1e-9


def test_same_seed_same_layout_other_seed_differs():
    assert place(25, 3).positions == place(25, 3).positions
    assert place(25, 3).positions != place(25, 4).positions


def test_hops_bfs():
    t = place(2, 1)
    t.positions = [(0, 0), (45, 0), (90, 0)]
    assert t.hops() == [0, 1, 2]
    t.positions = [(0, 0), (45, 0), (200, 0)]
    assert t.hops() == [0, 1, -1]


def test_bad_parameters():
    with pytest.raises(ValueError):
        place(0, 1)
    with pytest.raises(ValueError):
        place(5, 1, min_dist=45, link=40)
    with pytest.raises(RuntimeError):
        place(50, 1, side=20)                                  # cannot fit
    assert auto_side(24) == 200.0


def _parse(text):
    return ET.fromstring(text.encode())


def test_render_is_valid_csc_with_all_motes(tmp_path):
    t = place(10, 1)
    root = _parse(render(t, out_dir=os.path.join(WSN_DIR, "sim", "gen")))
    sim = root.find("simulation")
    assert sim.findtext("speedlimit").strip() == "1.0"
    assert sim.findtext("randomseed").strip() == "1"
    types = sim.findall("motetype")
    assert [mt.findtext("source").strip() for mt in types] == [
        "[CONFIG_DIR]/../../day2-border-router/border-router/border-router.c",
        "[CONFIG_DIR]/../../sensor/sensor.c"]
    ids = [int(x.text) for x in root.iter("id")]
    assert ids == list(range(1, 12))
    script = root.find(".//plugin_config/script").text
    assert f"TIMEOUT({FOREVER_MS}, log.testOK());" in script
    assert "sim.setSpeedLimit(1.0);" in script and "&&" in script     # unescaped by the parser
    plugins = [p.text.strip() for p in root.findall("plugin")]
    assert "org.contikios.cooja.serialsocket.SerialSocketServer" in plugins
    assert "org.contikios.cooja.plugins.ScriptRunner" in plugins


def test_render_duration_and_no_speed_limit():
    root = _parse(render(place(3, 1), speed=0, duration_s=600, out_dir=WSN_DIR))
    assert root.find("simulation").find("speedlimit") is None
    script = root.find(".//plugin_config/script").text
    assert "TIMEOUT(600000, log.testOK());" in script
    assert "sim.setSpeedLimit(null);" in script
    assert root.find(".//motetype/source").text.strip().startswith("[CONFIG_DIR]/./")
    with pytest.raises(ValueError):
        render(place(3, 1), speed=-1)


def test_cli_writes_file(tmp_path, capsys):
    out = tmp_path / "x.csc"
    assert main(["-n", "4", "--seed", "2", "--duration", "60", "-o", str(out)]) == 0
    text = out.read_text()
    assert "TIMEOUT(60000" in text and "--seed 2" in text            # command kept in Notes
    _parse(text)
    assert "4 sensors" in capsys.readouterr().out
    assert main(["-n", "50", "--side", "20", "-o", str(out)]) == 1   # cannot place
