# Day 2 (A): RPL border router + tunslip6

Δοκιμαστική προσομοίωση για τους ελέγχους 1–2 (Ενότητα 2.5 του πλάνου): το WSN στο Cooja
επικοινωνεί με το Linux του container μέσω IPv6 (`tun0`, prefix `fd00::/64`).

Τα παραδείγματα του Contiki-NG **δεν** αλλάζουν. Εδώ υπάρχουν αντίγραφα:

| Φάκελος | Πηγή | Ρόλος |
|---|---|---|
| `border-router/` | `examples/rpl-border-router` | RPL root + SLIP προς `tunslip6`, webserver με κόμβους/routes |
| `node/` | `examples/hello-world` | Απλός κόμβος (δεν χρησιμοποιείται πια στη `day2.csc`): μπαίνει στο RPL, απαντά σε ping |
| `udp-client/` | `examples/rpl-udp` (client) | Έλεγχος 4 (ιστορικό): CONNECT κάθε 10 s. Δεν χρησιμοποιείται πια στη `day2.csc` |
| `../sensor/` | δικός μας κώδικας | **Motes 2–3**: MQTT-SN client (state machine), βλ. `wsn/sensor/README.md` |

Τα Makefile βρίσκουν το Contiki-NG με `CONTIKI ?= ../../../../contiki-ng`
(repo και `contiki-ng` είναι αδέρφια στο `$HOME` και στο `/home/user` του container).
Αν κάτι χαλάσει: `rm -rf` τον φάκελο / `git checkout` και ξανά από την αρχή.

## Πώς το τρέχουμε (Μέρα 3: αυτόματα)
Image `wsn-mqtt-cooja` (`docker/cooja.Dockerfile`, πάνω από το `contiker/contiki-ng` + `iproute2`).
Μία φορά: `docker build -f docker/cooja.Dockerfile -t wsn-mqtt-cooja .` (από τη ρίζα του repo).

```bash
./docker/run-cooja.sh                 # GUI, day2.csc φορτωμένο, πατάμε Start
COOJA_GUI=0 ./docker/run-cooja.sh     # headless, η προσομοίωση ξεκινά μόνη της
./docker/run-cooja.sh bash            # σκέτο shell, δεν ξεκινά τίποτα
```

Το `docker/cooja-start.sh` (CMD του image) κάνει με τη σειρά:
1. Ξεκινά το Cooja με το `$CSC`. Το Cooja κάνει build τα firmware από τις `<commands>` του `.csc`
   και ανοίγει τον Serial Socket Server (port 60001) στον κόμβο 1.
2. Περιμένει να ανοίξει η 60001 (`/dev/tcp`, χωρίς `nc`).
3. Ξεκινά το `tunslip6` (`make … connect-router-cooja`) → `tun0` με `fd00::1/64`.
4. Αν πέσει το Cooja ή το tunslip6, σταματά και το container.

Σημειώσεις:
- Το `day2.csc` έχει `<speedlimit>1.0</speedlimit>` και plugin **ScriptRunner** (script που απλώς
  τρέχει για πάντα). Χωρίς GUI το Cooja απαιτεί plugin που ελέγχει την προσομοίωση, αλλιώς
  σταματά με `No plugin controlling simulation`. Στα πειράματα το ίδιο script θα ορίζει τη διάρκεια.
- Volume `cooja-gradle` στο `/home/user/.gradle`: το Gradle κατεβαίνει μία φορά (~5 λεπτά), μετά ~5 s.
- Ο κόμβος 1 στο Mote output δείχνει «σκουπίδια» όταν περνά κίνηση: είναι τα SLIP πακέτα
  (π.χ. ping) στην ίδια σειριακή με τα logs. Φίλτρο `^ID:[2-9]` για να μη φαίνονται.

Έλεγχοι (μετά από ~60 s για σύγκλιση RPL):
```bash
docker exec cooja ip -6 addr show tun0                       # fd00::1/64
docker exec cooja ping6 -c 5 fd00::203:3:3:3                 # κόμβος 3, ttl=62 → 2 hops
docker exec cooja wget -q -O - "http://[fd00::201:1:1:1]/"   # γείτονες + routes του BR
```

## Χειροκίνητα (Μέρα 2, για debugging)
1. Host: `./docker/run-cooja.sh bash`. Μέσα στο container: `cooja`.
2. Cooja: File → Open simulation → `/home/user/wsn-mqtt/wsn/day2-border-router/day2.csc`.
3. Δεύτερο τερματικό στον host:
   `docker exec -u user cooja make -C /home/user/wsn-mqtt/wsn/day2-border-router/border-router TARGET=cooja connect-router-cooja`
4. Cooja: Start. Έλεγχοι όπως πάνω.

## Αποτελέσματα (12/11/2026)
Τοπολογία σε γραμμή: κόμβος 1 (x≈12), 2 (x≈31), 3 (x≈65), UDGM εμβέλεια 50 m.
Ο 1 και ο 3 απέχουν ~53 m, άρα ο 3 περνά υποχρεωτικά από τον 2.

| Κόμβος | Διεύθυνση | Hops | Απώλειες | Μέσο RTT |
|---|---|---|---|---|
| 1 (BR) | `fd00::201:1:1:1` | 0 | 0% | ~1.5 ms |
| 2 | `fd00::202:2:2:2` | 1 | 0% | ~52 ms |
| 3 | `fd00::203:3:3:3` | 2 | 0% | ~95 ms |

Σελίδα του BR: γείτονας μόνο ο `fe80::202:2:2:2`· routes `fd00::202:2:2:2` (parent 1) και
`fd00::203:3:3:3` (parent 2). Το RPL έφτιαξε τη διαδρομή 1 ← 2 ← 3.

## Αποτελέσματα (13/11/2026, αυτόματη εκκίνηση)
Ίδια τοπολογία και routes, 0% απώλειες σε όλους. Μέσο RTT: 1 (BR) ~1–9 ms, 2 ~44–49 ms,
3 ~92–108 ms. TTL απάντησης 64 / 63 / 62 = 0 / 1 / 2 hops. Ίδια συμπεριφορά σε GUI και headless.

Γιατί 1x: η προσομοίωση μιλά με πραγματικά processes (`tunslip6`, ping, αργότερα brokers).
Σε άλλη ταχύτητα ο χρόνος των κόμβων αποκλίνει από τον πραγματικό και τα RTT/timeouts
(RPL, MQTT-SN) δεν έχουν νόημα.
