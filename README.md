# WSN-MQTT-BROKER — live migration of an MQTT-SN broker between fog nodes

A wireless sensor network sends its data over **MQTT-SN** to a broker on a **fog node**.
When that node gets overloaded, a controller **moves the broker's state live** to another
fog node: the client sessions, the topic IDs and the QoS 1 messages still in flight. The sensors switch over without
reconnecting and without losing messages.

*Project supervised by Emmanouil Tsardoulias (AUTh, School of Electrical and Computer Engineering).*

*Technical report (in Greek): [`docs/report/report.pdf`](docs/report/report.pdf).*
*[Ελληνική τεκμηρίωση → `README.el.md`](README.el.md) · full specification in [`docs/SPEC.md`](docs/SPEC.md).*

## Highlights

- **A complete, reproducible system** that starts with one command (`docker compose up`): an IPv6 sensor network in Cooja (Contiki-NG), routed through `tunslip6` to Docker containers running the brokers, the controller and a subscriber.
- **Live migration in the style of VM migration**: snapshot, then delta rounds while the broker keeps running, then a short freeze, then activation. Packets that still reach the old broker are forwarded to the new one.
- **The downtime is a few milliseconds**: from 1 ms to 14 ms as the state grows to 525 clients (115 KB snapshot).
- **No messages are lost during migration.** With the baseline that makes clients reconnect, about 10 messages are lost per migration when sensors publish every 2 s.
- **It runs on two sensor platforms**: Cooja motes, and Zolertia Z1 emulated in MSPSim, which also gives the stack depth and CPU/radio energy (Energest).

## Architecture

```
 Cooja (Contiki-NG)                         Docker network fd01::/64
 ┌──────────────────────────┐       ┌──────────┐  live migration  ┌──────────┐
 │ sensors: MQTT-SN clients │       │  fog-a   │ ───────────────▶ │  fog-b   │
 │   (C, RPL / 6LoWPAN)     │──UDP─▶│ broker + │     TCP 7000     │ broker + │
 │ border router            │       │  agent   │                  │  agent   │
 └────────────┬─────────────┘       └────▲─────┘                  └────▲─────┘
       SLIP → tunslip6 → tun0            │ /metrics every 1 s          │
                                    ┌────┴─────────────────────────────┴───┐
                                    │ controller: decides when and where   │
                                    └──────────────────────────────────────┘
                                         subscriber: receives all data
```

| component | language | what it does |
|---|---|---|
| `wsn/sensor/` | C (Contiki-NG) | the MQTT-SN client state machine: CONNECT, REGISTER, PUBLISH at QoS 0/1, and switching to a new gateway on GWINFO |
| `fog/` | Python | the MQTT-SN broker, plus an agent that exposes metrics and runs the migration protocol |
| `controller/` | Python | samples the load every second and starts a migration when a node stays over its threshold (with hysteresis and a cooldown) |
| `subscriber/`, `loadgen/` | Python | the "cloud" consumer, and generators of fake sensors and synthetic state |
| `experiments/`, `analysis/` | Bash, Python | scenario runner, CSV collection, and plots with 95% confidence intervals |
| `tests/` | pytest | protocol parsing, broker state, and migration |

### The migration protocol

```
 source A                                  destination B
   │── PREPARE ───────────────────────────────▶│  capacity check
   │── SNAPSHOT v0 ───────────────────────────▶│  import as a shadow copy
   │── DELTA v0→v1 … (pre-copy rounds) ───────▶│  while A keeps serving
   │── FREEZE + final DELTA ──────────────────▶│
   │── ACTIVATE ──────────────────────────────▶│  B sends unicast GWINFO to every client
   │   FORWARD late packets, then RELEASE      │
```

## Results

Three systems are compared on 10, 25 and 50 sensors, each run 3 times (mean ± 95% CI):
**B0** has no migration, **B1** redirects the clients and makes them fully reconnect, and **P** is the proposed live migration.

| | B1 (reconnect) | P (live migration) |
|---|---|---|
| longest data gap during migration, 25 sensors | 14.5 s | **10.2 s** (one publish interval: no publish is missed) |
| longest data gap, 50 sensors | 30.1 s | **11.1 s** |
| messages lost per migration, 2 s publish interval | 10.3 | **0** |
| delivery ratio, 50 sensors | 94.5% | **99.98%** |

| state moved (clients) | 25 | 125 | 525 |
|---|---:|---:|---:|
| snapshot size | 5.7 KB | 27.5 KB | 115 KB |
| downtime (freeze → activate) | 1 ms | 3 ms | 14 ms |

<p align="center">
  <img src="docs/figures/main_gap.png" width="49%" alt="Data gap during migration">
  <img src="docs/figures/s2_times.png" width="49%" alt="Migration times as the state grows">
</p>

The Cooja and Z1 results are compared in [`docs/z1_vs_cooja.md`](docs/z1_vs_cooja.md), and every design decision is recorded in [`docs/DECISIONS.md`](docs/DECISIONS.md).

## Quick start

You need Docker with Compose v2, and [Contiki-NG](https://github.com/contiki-ng/contiki-ng) in `~/contiki-ng` (or set `CNG_PATH`).

```bash
docker compose -f docker/compose.yaml up -d --build   # headless; the first build takes 1–2 minutes
./docker/check-network.sh                              # end-to-end checks, prints PASS/FAIL
experiments/run.sh experiments/scenarios/mig-n10.env   # one live migration fog-a → fog-b, logs in experiments/results/
docker compose -f docker/compose.yaml down
```

All the options are in [`README.el.md`](README.el.md) (in Greek): the GUI mode, QoS, the B1 mode, the Z1 platform, generated topologies and the full experiment suites.

## Tech

C · Contiki-NG · Cooja · MSPSim (Zolertia Z1) · RPL / 6LoWPAN · IPv6 · MQTT-SN · Python (asyncio) · Docker Compose · pytest · matplotlib
