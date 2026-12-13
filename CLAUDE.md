# Οδηγίες για LLM: WSN-MQTT-BROKER

Project: Δίκτυα ΙΙ 2026-27, Θέμα 2. Live migration κατάστασης MQTT-SN broker και load balancing
ανάμεσα σε Fog Nodes (Docker), με WSN προσομοιωμένο στο Cooja (Contiki-NG). Ομάδα 2 ατόμων.
Προθεσμία: 31/1/2027 (αναφορά + προφορική 15–30 λεπτά).

## Πριν από οτιδήποτε
1. Διάβασε το `docs/SPEC.md`. Είναι η **πηγή αλήθειας** για διευθύνσεις, μορφή μηνυμάτων,
   κατάσταση, πρωτόκολλο migration, logs και μετρικές.
2. **Μην αλλάζεις το `docs/SPEC.md` χωρίς να ρωτήσεις.** Αν ο κώδικας και η SPEC διαφωνούν,
   σταμάτα και ρώτα. Μην «διορθώνεις» σιωπηλά τη μία πλευρά.
3. Οι αποφάσεις καταγράφονται στο `docs/DECISIONS.md`. Πρότεινε νέα εγγραφή όταν παίρνεται απόφαση.
4. Μην αλλάζεις το σχέδιο διευθύνσεων (SPEC §2).

## Γλώσσα
- Συζήτηση και docs: Ελληνικά. Κώδικας, ονόματα, comments, commit messages: Αγγλικά.
- Commits: Conventional Commits (`feat:`, `fix:`, `test:`, `chore:`, `docs:`).

## Δομή repo
| Φάκελος | Περιεχόμενο | Υπεύθυνος |
|---|---|---|
| `wsn/` | Firmware Contiki-NG (MQTT-SN client, project-conf.h), αρχεία `.csc`, γεννήτρια τοπολογιών | Α |
| `fog/` | Broker MQTT-SN + agent (metrics, migration) | Β |
| `controller/` | Controller (κατώφλια, υστέρηση, cooldown) | Β |
| `loadgen/` | Ψευδο-clients MQTT-SN, πρόκληση φόρτου, ψεύτικος αισθητήρας | Β |
| `subscriber/` | Καταγραφή δεδομένων («cloud») | Β |
| `docker/` | Dockerfiles, `compose.yaml`, entrypoints | Α + Β |
| `experiments/` | Σενάρια και runner. Τα αποτελέσματα **δεν** μπαίνουν στο git | Α |
| `analysis/` | Log parser → CSV, γραφήματα | Κοινό |
| `tests/` | pytest | Κοινό |
| `docs/` | SPEC, DECISIONS, σημειώσεις | Κοινό |

## Python (fog, controller, loadgen, subscriber, analysis)
- **Python 3.12**, image `python:3.12-slim` (+ `iproute2`).
- Δικτύωση με **asyncio** (`asyncio.DatagramProtocol` για UDP, streams για TCP). Χωρίς threads,
  εκτός αν υπάρχει λόγος που γράφεται στο DECISIONS.
- Χωρίς έτοιμες βιβλιοθήκες MQTT-SN: ο codec είναι δικός μας, σύμφωνα με τη SPEC §3.
- Ελάχιστα εξωτερικά πακέτα. Ό,τι μπαίνει, μπαίνει στο `requirements.txt` με pinned έκδοση.
- Type hints παντού, `dataclasses` για μηνύματα και κατάσταση.
- **Κάθε module έρχεται με test** (pytest, `pytest-asyncio` για async). Codec: round-trip test
  και test με γνωστά bytes για **κάθε** τύπο μηνύματος.
- Logs **μόνο** στη μορφή της SPEC §8, μέσω κοινού helper. Όχι `print` για γεγονότα.
- Διαμόρφωση με environment variables (π.χ. `GW_ID`, `LISTEN_ADDR`) και λογικά defaults.

## C / Contiki-NG (wsn/)
- Contiki-NG στο `~/contiki-ng` (μέσα στο container: `/home/user/contiki-ng`). Στο Makefile `CONTIKI`
  με σχετικό path ή μεταβλητή περιβάλλοντος, ποτέ απόλυτο path του host.
- Target: `cooja` (Cooja motes) και `z1` για τους αισθητήρες (#D26): ο κώδικας πρέπει να χτίζεται και για τα δύο
  (`make TARGET=z1`, flash ≤ 92 KB, RAM ≤ 8 KB μαζί με στοίβα).
- **Protothreads**: `PROCESS_THREAD`, `PROCESS_WAIT_EVENT_UNTIL`. Καμία blocking κλήση.
  Προσοχή: οι local μεταβλητές δεν επιβιώνουν από yield, οπότε χρησιμοποίησε `static`.
- **Χωρίς `malloc`/`free`**. Μόνο στατικά buffers (ή `memb` αν χρειαστεί).
- UDP με **`simple-udp`**, timers με **`etimer`/`ctimer`**.
- Ρυθμίσεις στο `project-conf.h` (broker address, θύρες, publish interval, QoS, `MQTTSN_FULL_RECONNECT`).
- Logging με το `LOG_INFO` του Contiki-NG, με γραμμές στη μορφή της SPEC §8.
- Όλα τα multi-byte πεδία είναι big-endian (`uip_htons` ή χειροκίνητα).
- Ο κώδικας πρέπει να χωράει σε constrained κόμβο: προσοχή στο μέγεθος buffers και στη στοίβα.

## Docker
- Η Cooja τρέχει μέσα σε container (`contiker/contiki-ng`, alias `contiker` στον host).
- Network `wsnfog`, IPv6 `fd01::/64`, σταθερές διευθύνσεις από τη SPEC §2.
- Όλο το σύστημα πρέπει να σηκώνεται με **ένα** `docker compose up`.

## Τρόπος δουλειάς
- Μικρά βήματα: κάθε αλλαγή που δουλεύει γίνεται commit.
- Πριν δηλώσεις ότι κάτι δουλεύει, τρέξε τα tests (`pytest`) ή το build (`make TARGET=cooja`)
  και δείξε το αποτέλεσμα.
- Μην προσθέτεις features εκτός scope (SPEC §3.2 «❌», QoS 2, sleeping clients, CRIU) χωρίς ερώτηση.
- Μην κάνεις push χωρίς ερώτηση.
