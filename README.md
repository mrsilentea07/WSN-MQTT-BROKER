# WSN-MQTT-BROKER

Δίκτυα ΙΙ 2026-27, Θέμα 2: live migration κατάστασης MQTT-SN broker ανάμεσα σε Fog Nodes
(Docker), με WSN προσομοιωμένο στο Cooja (Contiki-NG). Πηγή αλήθειας: [`docs/SPEC.md`](docs/SPEC.md).
Αποφάσεις: [`docs/DECISIONS.md`](docs/DECISIONS.md). Οδηγίες για LLM: [`CLAUDE.md`](CLAUDE.md).

## Τι σηκώνεται

| Container | IPv6 | Τι τρέχει |
|---|---|---|
| `cooja` | `fd01::2` | Cooja (default `wsn/sim/m2-5sensors.csc`: border router + 5 αισθητήρες) + `tunslip6` → `tun0` `fd00::1`. Router WSN ↔ Docker |
| `fog-a` / `fog-b` | `fd01::10` / `::11` | MQTT-SN broker + agent (`python -m fog.broker`, UDP 1884, HTTP 8000), route `fd00::/64 via fd01::2` |
| `controller` | `fd01::20` | Controller (`python -m controller.controller`): `/metrics` κάθε 1 s, αποφάσεις migration (SPEC §7) |
| `subscriber` | `fd01::30` | Subscriber/logger (`python -m subscriber.subscriber`, UDP 1885) |

Δίκτυα: WSN `fd00::/64` (στο Cooja), Docker network `wsnfog` `fd01::/64`.

## Προαπαιτούμενα (μία φορά)
- Docker + Docker Compose v2.
- Contiki-NG στο `~/contiki-ng` (αλλιώς `CNG_PATH=/άλλο/path`).
- Το image του Cooja χτίζεται αυτόματα από το compose (`docker/cooja.Dockerfile`, βάση `contiker/contiki-ng`).

## Πώς σηκώνεται

```bash
cd ~/WSN-MQTT-BROKER
docker compose -f docker/compose.yaml up -d --build   # headless, όλα αυτόματα
./docker/check-network.sh                              # έλεγχοι 3-5, τυπώνει PASS/FAIL
docker compose -f docker/compose.yaml down             # κλείσιμο
```

Το `up -d` περιμένει το `cooja` να γίνει **healthy** (το `tun0` έχει `fd00::1` και ο border router
απαντά σε ping) και μετά ξεκινά τα fog. Η πρώτη εκκίνηση χτίζει το firmware και αργεί λίγο
(έως ~1–2 λεπτά).

### Παραλλαγές
```bash
# Με παράθυρο Cooja (για ανάπτυξη). Η οθόνη στο laptop είναι :1. Πατάμε Start στο Cooja.
xhost +local:docker
COOJA_GUI=1 DISPLAY=:1 docker compose -f docker/compose.yaml up -d

# Ρυθμίσεις firmware/δικτύου (περνούν από το compose στο cooja container· το build καθαρίζεται μόνο του)
PUBLISH_QOS=0 docker compose -f docker/compose.yaml up -d      # αισθητήρες με QoS 0 (default 1)
FULL_RECONNECT=1 docker compose -f docker/compose.yaml up -d   # B1: πλήρες reconnect σε GWINFO (default 0 = MIG)
TUN_PACE_MS=0 docker compose -f docker/compose.yaml up -d      # χωρίς pacing στο tun0 (default 20, #D12)
CSC=/home/user/wsn-mqtt/wsn/day2-border-router/day2.csc docker compose -f docker/compose.yaml up -d   # άλλη τοπολογία
CSC=/home/user/wsn-mqtt/wsn/sim/gen/n25-s1.csc docker compose -f docker/compose.yaml up -d       # 25 αισθητήρες

# Νέα τοπολογία: N αισθητήρες σε τυχαίες θέσεις με seed (πάντα συνδεδεμένη), real time,
# προαιρετική διάρκεια (μετά η Cooja τελειώνει μόνη της και το container βγαίνει με 0)
python3 -m wsn.tools.gen_topology -n 25 --seed 2 --duration 600     # -> wsn/sim/gen/n25-s2.csc

# Controller: B0 (default) μόνο καταγράφει, B1 στέλνει POST /redirect, MIG POST /migrate στην πηγή
# (#D14, #D22); AVG_WINDOW = δείγματα για τον μέσο φόρτο / busy (#D23)
CTRL_MODE=MIG HIGH=70 LOW=40 N_SAMPLES=3 AVG_WINDOW=10 COOLDOWN_S=30 docker compose -f docker/compose.yaml up -d

# Πείραμα από αρχείο σεναρίου: up → αναμονή ACTIVE → φόρτος → logs στο experiments/results/ → down (#D18)
experiments/run.sh experiments/scenarios/smoke-n10.env

# Ένα live migration fog-a → fog-b μέσα από τον runner (#D19)
experiments/run.sh experiments/scenarios/mig-n10.env

# Αποτελέσματα σε CSV: ανά run (nodes.csv, run.csv) και όλα μαζί (experiments/results/all_runs.csv, #D20)
python3 -m analysis.parse_run experiments/results/mig-n10/<ώρα>
python3 -m analysis.collect

# Γραφήματα ενός run (στον host, matplotlib από το requirements-analysis.txt): timeline.png, energy.png
python3 -m analysis.plots experiments/results/mig-n10/<ώρα>

# Χρόνος migration ως προς το μέγεθος της κατάστασης: K ψευδο-clients × T topics ανά σημείο,
# ένα migration ανά σημείο, πίνακας state_sweep.csv (loadgen/stateload.py)
experiments/run.sh experiments/scenarios/state-sweep-n10.env
python3 -m analysis.state_sweep experiments/results/state-sweep-n10/<ώρα>

# Live migration με το χέρι σε stack που τρέχει (#D17, #D19)
docker exec subscriber python -c "import urllib.request as u; print(u.urlopen(u.Request('http://[fd01::10]:8000/migrate', b'{\"dst\": \"fd01::11\", \"clients\": \"all\"}', method='POST')).read())"

# Μόνο η πλευρά Fog, χωρίς Cooja (ανάπτυξη broker με τον ψεύτικο αισθητήρα)
docker compose -f docker/compose.yaml up -d --no-deps fog-a subscriber
docker exec subscriber python /app/loadgen/fake_sensor.py --broker fd01::10 --count 5 --qos 0
```

## Πού βλέπω τι γίνεται
| Τι | Εντολή |
|---|---|
| Log broker (SPEC §8) | `docker logs -f fog-a` |
| Έξοδος motes (`sim_time_us mote_id γραμμή`) | `tail -f logs/motes.log` |
| Cooja / tunslip6 | `docker logs -f cooja` |
| Κατάσταση / health | `docker compose -f docker/compose.yaml ps` |
| Φόρτος brokers (`/metrics`, SPEC §6) | `docker exec subscriber python -m fog.watch fd01::10 fd01::11` |
| Τεχνητό κόστος ανά μήνυμα (#D13) | `docker exec subscriber python -m fog.watch --set 20 fd01::10` |
| Αποφάσεις controller | `grep -v " sample " logs/controller.log` (όλα: `tail -f logs/controller.log`) |

## Tests (pytest)
```bash
docker run --rm --sysctl net.ipv6.conf.all.disable_ipv6=0 -e PYTHONDONTWRITEBYTECODE=1 \
  -v "$PWD":/app -w /app --user "$(id -u):$(id -g)" -e HOME=/tmp wsn-mqtt-fog-a \
  sh -c "pip install -q --user -r requirements-dev.txt && python -m pytest -q -p no:cacheprovider"
```

## Παγίδες
- Ανοιχτό παλιό Cooja (`~/bin/cooja.sh`): κλείσ' το πριν το `up`. Μοιράζεται το `~/contiki-ng` και
  κρατά το lock του Gradle (`Timeout waiting to lock file hash cache`), οπότε το cooja container πεθαίνει.
- Πριν από κάθε μέτρηση κάνε restart τον subscriber (`up -d --force-recreate subscriber`): το
  `m2_summary` διαβάζει το `subscriber.log` από το τελευταίο `start`, και τα seq κάθε run ξεκινούν από 1.
- Μην κάνεις build με `docker exec cooja make ...` ως root: αφήνει root-owned `build/` και
  `~/.cache/ccache`. Χρησιμοποίησε `docker exec -u user cooja ...`.
- Το `docker/cooja-start.sh` αντιγράφεται **μέσα στο image** του cooja: μετά από αλλαγή του χρειάζεται
  `up -d --build` (αλλιώς τρέχει το παλιό). Έλεγχος pacing: `docker exec cooja tc qdisc show dev tun0`.
- Τα αρχεία του repo μέσα στα Python containers είναι read-only (`/app`). Οι αλλαγές κώδικα
  φαίνονται με `docker compose restart fog-a`, χωρίς rebuild.
