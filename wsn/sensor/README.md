# MQTT-SN sensor (Contiki-NG, C)

Ο αισθητήρας του project: MQTT-SN client σύμφωνα με τη SPEC §3, πάνω στο Contiki-NG
(protothreads, `simple-udp`, `etimer`, χωρίς `malloc`). Τρέχει στους motes 2–3 της
`wsn/day2-border-router/day2.csc`.

| Αρχείο | Ρόλος |
|---|---|
| `mqttsn.h/.c` | Μηνύματα MQTT-SN σε bytes και αντίστροφα (αντίστοιχο του `fog/mqttsn.py`) |
| `sensor.c` | State machine και logs (SPEC §8) |
| `project-conf.h` | Broker, θύρες, keep-alive, timeout, προσπάθειες |

## State machine
```
WAIT_NETWORK --(RPL route)--> CONNECTING --(CONNACK)--> REGISTERING --(REGACK)--> ACTIVE
     ^                             |                         |                      |
     +------- 10 s backoff <-------+---- 3 x 2 s χωρίς απάντηση / απόρριψη ---------+
```
- `WAIT_NETWORK` αντί για SEARCHGW: το multicast δεν περνά τον border router (SPEC §3.5).
- `ACTIVE`: PINGREQ κάθε 60 s (keep-alive). Εδώ θα μπει η PUBLISH (πλάνο, Τετάρτη).
- Αν ο broker χαθεί, ο αισθητήρας το καταλαβαίνει στο επόμενο PINGREQ, και όταν ξαναβρεθεί
  κάνει CONNECT/REGISTER από την αρχή.

## Build χωρίς Cooja
```bash
docker exec -u user cooja sh -c 'cd /home/user/wsn-mqtt/wsn/sensor && make sensor.cooja TARGET=cooja'
```
(Κανονικά το build το κάνει το Cooja από την `.csc`.)
