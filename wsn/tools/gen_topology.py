"""Generate a Cooja simulation (.csc) with a border router and N sensors.

    python3 -m wsn.tools.gen_topology -n 25 --seed 1                  # -> wsn/sim/gen/n25-s1.csc
    python3 -m wsn.tools.gen_topology -n 50 --seed 3 --duration 900 -o /tmp/x.csc
    python3 -m wsn.tools.gen_topology -n 10 --seed 1 --platform z1    # -> wsn/sim/gen/z1-n10-s1.csc
    CSC=/home/user/wsn-mqtt/wsn/sim/gen/n25-s1.csc docker compose -f docker/compose.yaml up -d

Layout (random but reproducible: same n, seed and options -> same file):
  * mote 1 = border router at (0, 0), sensors = motes 2..n+1 (SPEC §2 addresses).
  * Each new sensor is placed at distance [min_dist, link] from a random already placed mote
    (link = 0.8 x radio range by default), inside a square of side `side` centred on the BR,
    and at least min_dist from every other mote. So the network is always connected, and
    `side` controls the depth: default side = 40 m x sqrt(n + 1) keeps the density similar
    for every n (with the defaults: 2 hops for 10 sensors, 3-4 for 25, 4-5 for 50).
  * Cooja's own random seed (boot times, CSMA back-off) is the same seed.

Platform (--platform):
  * cooja (default): every mote is a Cooja mote (native code, no hardware limits).
  * z1: the sensors are emulated Zolertia Z1 motes (MSP430, 92 KB flash, 8 KB RAM, CC2420 radio,
    run cycle by cycle by MSPSim), so code size, RAM, CPU time and radio timing are those of a
    real node. The border router stays a Cooja mote: Contiki-NG does not build it for z1, and
    in a real deployment the gateway is a larger device anyway. A Z1 mote N has the address
    fd00::c30c:0:0:N (MAC c1:0c:00:00:00:00:00:N from platform/z1), not fd00::20N:N:N:N.

Simulation settings:
  * --speed: 1.0 = real time (needed with tunslip6 and real brokers); 0 = as fast as possible.
  * --duration: simulated seconds; when reached the ScriptRunner ends the test with OK and
    headless Cooja exits (so does the cooja container). 0 = run forever (default).

The file is the same as wsn/sim/m2-5sensors.csc otherwise: same firmware (border router of
wsn/day2-border-router, wsn/sensor), UDGM radio, SerialSocketServer on 60001, ScriptRunner that
writes the mote output to $MOTE_LOG.
"""

from __future__ import annotations

import argparse
import math
import os
import random
import sys
from collections import deque
from dataclasses import dataclass, field
from xml.sax.saxutils import escape

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
WSN_DIR = os.path.join(REPO, "wsn")
DEFAULT_OUT_DIR = os.path.join(WSN_DIR, "sim", "gen")

FOREVER_MS = 10_000_000_000          # ScriptRunner TIMEOUT that never fires (~115 days)


@dataclass
class Topology:
    n: int
    seed: int
    tx_range: float
    side: float
    min_dist: float
    link: float
    positions: list[tuple[float, float]] = field(default_factory=list)   # [0] = BR (mote 1)

    def hops(self) -> list[int]:
        """Hop count to the BR for every mote (BFS over links <= tx_range); -1 = unreachable."""
        dist = [-1] * len(self.positions)
        dist[0] = 0
        q = deque([0])
        while q:
            i = q.popleft()
            for j, p in enumerate(self.positions):
                if dist[j] < 0 and _d(self.positions[i], p) <= self.tx_range:
                    dist[j] = dist[i] + 1
                    q.append(j)
        return dist


def _d(a: tuple[float, float], b: tuple[float, float]) -> float:
    return math.hypot(a[0] - b[0], a[1] - b[1])


def auto_side(n: int, spacing: float = 40.0) -> float:
    return round(spacing * math.sqrt(n + 1), 1)


def place(n: int, seed: int, *, tx_range: float = 50.0, side: float | None = None,
          min_dist: float = 15.0, link: float | None = None, tries: int = 20_000) -> Topology:
    """Place the BR at (0, 0) and n sensors as described in the module docstring."""
    if n < 1:
        raise ValueError("n must be >= 1")
    link = 0.8 * tx_range if link is None else link
    if not 0 < min_dist < link <= tx_range:
        raise ValueError("need 0 < min_dist < link <= tx_range")
    side = auto_side(n) if side is None else side
    half = side / 2
    rng = random.Random(seed)
    pts: list[tuple[float, float]] = [(0.0, 0.0)]
    for k in range(n):
        for _ in range(tries):
            px, py = rng.choice(pts)
            ang = rng.uniform(0, 2 * math.pi)
            r = rng.uniform(min_dist, link)
            c = (round(px + r * math.cos(ang), 1), round(py + r * math.sin(ang), 1))
            if abs(c[0]) > half or abs(c[1]) > half:
                continue
            if all(_d(c, p) >= min_dist for p in pts):
                pts.append(c)
                break
        else:
            raise RuntimeError(f"could not place sensor {k + 1}/{n} in a {side} m square "
                               f"(min_dist {min_dist}); use a larger --side")
    return Topology(n, seed, tx_range, side, min_dist, link, pts)


# ---------------------------------------------------------------------------
# .csc rendering
# ---------------------------------------------------------------------------

_INTERFACES = """\
      <moteinterface>org.contikios.cooja.interfaces.Position</moteinterface>
      <moteinterface>org.contikios.cooja.interfaces.Battery</moteinterface>
      <moteinterface>org.contikios.cooja.contikimote.interfaces.ContikiVib</moteinterface>
      <moteinterface>org.contikios.cooja.contikimote.interfaces.ContikiMoteID</moteinterface>
      <moteinterface>org.contikios.cooja.contikimote.interfaces.ContikiRS232</moteinterface>
      <moteinterface>org.contikios.cooja.contikimote.interfaces.ContikiBeeper</moteinterface>
      <moteinterface>org.contikios.cooja.interfaces.IPAddress</moteinterface>
      <moteinterface>org.contikios.cooja.contikimote.interfaces.ContikiRadio</moteinterface>
      <moteinterface>org.contikios.cooja.contikimote.interfaces.ContikiButton</moteinterface>
      <moteinterface>org.contikios.cooja.contikimote.interfaces.ContikiPIR</moteinterface>
      <moteinterface>org.contikios.cooja.contikimote.interfaces.ContikiClock</moteinterface>
      <moteinterface>org.contikios.cooja.contikimote.interfaces.ContikiLED</moteinterface>
      <moteinterface>org.contikios.cooja.contikimote.interfaces.ContikiCFS</moteinterface>
      <moteinterface>org.contikios.cooja.contikimote.interfaces.ContikiEEPROM</moteinterface>
      <moteinterface>org.contikios.cooja.interfaces.Mote2MoteRelations</moteinterface>
      <moteinterface>org.contikios.cooja.interfaces.MoteAttributes</moteinterface>
"""

_Z1_INTERFACES = """\
      <moteinterface>org.contikios.cooja.interfaces.Position</moteinterface>
      <moteinterface>org.contikios.cooja.interfaces.RimeAddress</moteinterface>
      <moteinterface>org.contikios.cooja.interfaces.IPAddress</moteinterface>
      <moteinterface>org.contikios.cooja.interfaces.Mote2MoteRelations</moteinterface>
      <moteinterface>org.contikios.cooja.interfaces.MoteAttributes</moteinterface>
      <moteinterface>org.contikios.cooja.mspmote.interfaces.MspClock</moteinterface>
      <moteinterface>org.contikios.cooja.mspmote.interfaces.MspMoteID</moteinterface>
      <moteinterface>org.contikios.cooja.mspmote.interfaces.Msp802154Radio</moteinterface>
      <moteinterface>org.contikios.cooja.mspmote.interfaces.MspDefaultSerial</moteinterface>
      <moteinterface>org.contikios.cooja.mspmote.interfaces.MspLED</moteinterface>
      <moteinterface>org.contikios.cooja.mspmote.interfaces.MspDebugOutput</moteinterface>
"""

PLATFORMS = ("cooja", "z1")

_SCRIPT = """\
TIMEOUT({timeout_ms}, log.testOK());
/* Headless Cooja needs a controlling plugin. {speed_note}
   Duration: {duration_note} (TIMEOUT above, simulated ms). */
{speed_js}
/* Mote output -> $MOTE_LOG (one line per print: sim_time_us mote_id text), new file per run.
   Binary SLIP frames of the border router (mote 1) are not text and are skipped. */
var path = java.lang.System.getenv("MOTE_LOG");
var out = path ? new java.io.FileWriter(path, false) : null;
var text = /^[\\x20-\\x7e\\t\\r]*$/;
while (true) {{
  YIELD();
  if (out && text.test(msg)) {{ out.write(time + " " + id + " " + msg + "\\n"); out.flush(); }}
}}"""


def _mote(mote_id: int, pos: tuple[float, float], id_iface: str =
          "org.contikios.cooja.contikimote.interfaces.ContikiMoteID") -> str:
    return f"""\
      <mote>
        <interface_config>
          org.contikios.cooja.interfaces.Position
          <pos x="{pos[0]:.1f}" y="{pos[1]:.1f}" />
        </interface_config>
        <interface_config>
          {id_iface}
          <id>{mote_id}</id>
        </interface_config>
      </mote>
"""


def render(topo: Topology, *, speed: float = 1.0, duration_s: float = 0,
           out_dir: str = DEFAULT_OUT_DIR, command: str = "", platform: str = "cooja") -> str:
    """The .csc text. Firmware paths are relative to the file ([CONFIG_DIR])."""
    if speed < 0 or duration_s < 0:
        raise ValueError("speed and duration must be >= 0")
    if platform not in PLATFORMS:
        raise ValueError(f"platform must be one of {PLATFORMS}")
    rel = os.path.relpath(WSN_DIR, out_dir).replace(os.sep, "/")
    br_src = f"[CONFIG_DIR]/{rel}/day2-border-router/border-router/border-router.c"
    sensor_src = f"[CONFIG_DIR]/{rel}/sensor/sensor.c"
    hops = topo.hops()
    depth = max(hops)
    per_hop = {h: hops[1:].count(h) for h in range(1, depth + 1)}
    hops_txt = " ".join(f"{h}:{c}" for h, c in per_hop.items())

    speed_xml = f"<speedlimit>{speed}</speedlimit>\n" if speed > 0 else ""
    speed_js = f"sim.setSpeedLimit({speed});" if speed > 0 else "sim.setSpeedLimit(null);"
    speed_note = ("Real time for tunslip6/brokers." if speed == 1.0 else
                  f"Speed {speed}x." if speed > 0 else "No speed limit (offline only).")
    timeout_ms = int(duration_s * 1000) if duration_s > 0 else FOREVER_MS
    duration_note = f"{duration_s:g} s, then TEST OK and Cooja exits" if duration_s > 0 else "forever"
    script = escape(_SCRIPT.format(timeout_ms=timeout_ms, speed_note=speed_note,
                                   duration_note=duration_note, speed_js=speed_js))
    if platform == "z1":
        sensor_type = f"""\
    <motetype>
      org.contikios.cooja.mspmote.Z1MoteType
      <description>sensor (Z1)</description>
      <source>{sensor_src}</source>
      <commands>$(MAKE) -j$(CPUS) sensor.z1 TARGET=z1</commands>
      <firmware>[CONFIG_DIR]/{rel}/sensor/build/z1/sensor.z1</firmware>
{_Z1_INTERFACES}"""
        id_iface = "org.contikios.cooja.mspmote.interfaces.MspMoteID"
    else:
        sensor_type = f"""\
    <motetype>
      org.contikios.cooja.contikimote.ContikiMoteType
      <description>sensor</description>
      <source>{sensor_src}</source>
      <commands>$(MAKE) -j$(CPUS) sensor.cooja TARGET=cooja</commands>
{_INTERFACES}"""
        id_iface = "org.contikios.cooja.contikimote.interfaces.ContikiMoteID"
    sensors = "".join(_mote(i + 1, p, id_iface) for i, p in enumerate(topo.positions) if i > 0)
    zoom = round(400 / max(topo.side, 1), 2)
    kind = " Z1" if platform == "z1" else ""
    title = f"Generated: border router + {topo.n}{kind} sensors (seed {topo.seed})"
    notes = escape(f"{command}\nside={topo.side} m, range={topo.tx_range} m, depth={depth} hops, "
                   f"sensors per hop {hops_txt}")

    return f"""<?xml version="1.0" encoding="UTF-8"?>
<!-- Generated by wsn/tools/gen_topology.py; do not edit by hand (command in the Notes plugin).
     n={topo.n} seed={topo.seed} side={topo.side} range={topo.tx_range} min_dist={topo.min_dist} link={topo.link}
     platform={platform} speed={speed} duration_s={duration_s:g}  depth={depth} hops, sensors per hop {hops_txt} -->
<simconf version="2023090101">
  <simulation>
    <title>{escape(title)}</title>
    {speed_xml}    <randomseed>{topo.seed}</randomseed>
    <motedelay_us>1000000</motedelay_us>
    <radiomedium>
      org.contikios.cooja.radiomediums.UDGM
      <transmitting_range>{topo.tx_range}</transmitting_range>
      <interference_range>{2 * topo.tx_range}</interference_range>
      <success_ratio_tx>1.0</success_ratio_tx>
      <success_ratio_rx>1.0</success_ratio_rx>
    </radiomedium>
    <events>
      <logoutput>40000</logoutput>
    </events>
    <motetype>
      org.contikios.cooja.contikimote.ContikiMoteType
      <description>Boarder router</description>
      <source>{br_src}</source>
      <commands>$(MAKE) -j$(CPUS) border-router.cooja TARGET=cooja</commands>
{_INTERFACES}{_mote(1, topo.positions[0])}    </motetype>
{sensor_type}{sensors}    </motetype>
  </simulation>
  <plugin>
    org.contikios.cooja.plugins.Visualizer
    <plugin_config>
      <moterelations>true</moterelations>
      <skin>org.contikios.cooja.plugins.skins.IDVisualizerSkin</skin>
      <skin>org.contikios.cooja.plugins.skins.GridVisualizerSkin</skin>
      <skin>org.contikios.cooja.plugins.skins.TrafficVisualizerSkin</skin>
      <skin>org.contikios.cooja.plugins.skins.UDGMVisualizerSkin</skin>
      <viewport>{zoom} 0.0 0.0 {zoom} 250.0 250.0</viewport>
    </plugin_config>
    <bounds x="1" y="1" height="500" width="500" z="1" />
  </plugin>
  <plugin>
    org.contikios.cooja.plugins.LogListener
    <plugin_config>
      <filter />
      <formatted_time />
      <coloring />
    </plugin_config>
    <bounds x="500" y="1" height="500" width="700" />
  </plugin>
  <plugin>
    org.contikios.cooja.plugins.Notes
    <plugin_config>
      <notes>{notes}</notes>
      <decorations>true</decorations>
    </plugin_config>
    <bounds x="1" y="500" height="120" width="500" z="2" />
  </plugin>
  <plugin>
    org.contikios.cooja.serialsocket.SerialSocketServer
    <mote_arg>0</mote_arg>
    <plugin_config>
      <port>60001</port>
      <bound>true</bound>
    </plugin_config>
    <bounds x="0" y="0" height="116" width="362" z="-1" minimized="true" />
  </plugin>
  <plugin>
    org.contikios.cooja.plugins.ScriptRunner
    <plugin_config>
      <script>{script}</script>
      <active>true</active>
    </plugin_config>
    <bounds x="1037" y="40" height="700" width="600" z="-1" minimized="true" />
  </plugin>
</simconf>
"""


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("-n", "--sensors", type=int, required=True, help="number of sensors (motes 2..n+1)")
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--range", type=float, default=50.0, dest="tx_range", help="UDGM range (m)")
    p.add_argument("--side", type=float, help="square side (m), default 40*sqrt(n+1)")
    p.add_argument("--min-dist", type=float, default=15.0, help="minimum distance between motes (m)")
    p.add_argument("--link", type=float, help="max distance to the mote a sensor hangs from (default 0.8*range)")
    p.add_argument("--platform", choices=PLATFORMS, default="cooja",
                   help="sensor motes: cooja (native) or z1 (emulated Zolertia Z1)")
    p.add_argument("--speed", type=float, default=1.0, help="1.0 = real time, 0 = no limit")
    p.add_argument("--duration", type=float, default=0, help="simulated seconds, 0 = forever")
    p.add_argument("-o", "--out", help="output file (default wsn/sim/gen/n<N>-s<seed>.csc)")
    a = p.parse_args(argv)

    prefix = "" if a.platform == "cooja" else f"{a.platform}-"
    out = a.out or os.path.join(DEFAULT_OUT_DIR, f"{prefix}n{a.sensors}-s{a.seed}.csc")
    out_dir = os.path.dirname(os.path.abspath(out))
    try:
        topo = place(a.sensors, a.seed, tx_range=a.tx_range, side=a.side,
                     min_dist=a.min_dist, link=a.link)
    except (ValueError, RuntimeError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    cmd = "python3 -m wsn.tools.gen_topology " + " ".join(argv if argv is not None else sys.argv[1:])
    text = render(topo, speed=a.speed, duration_s=a.duration, out_dir=out_dir, command=cmd,
                  platform=a.platform)
    os.makedirs(out_dir, exist_ok=True)
    with open(out, "w", encoding="utf-8") as f:
        f.write(text)
    hops = topo.hops()
    per_hop = {h: hops[1:].count(h) for h in range(1, max(hops) + 1)}
    print(f"{out}: {a.sensors} sensors, side {topo.side} m, depth {max(hops)} hops, "
          f"sensors per hop {per_hop}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
