# Day 2 (A): RPL border router + tunslip6

Δοκιμαστική προσομοίωση για τους ελέγχους 1–2 (Ενότητα 2.5 του πλάνου): το WSN στο Cooja
επικοινωνεί με το Linux του container μέσω IPv6 (`tun0`, prefix `fd00::/64`).

Τα παραδείγματα του Contiki-NG **δεν** αλλάζουν. Εδώ υπάρχουν αντίγραφα:

| Φάκελος | Πηγή | Ρόλος |
|---|---|---|
| `border-router/` | `examples/rpl-border-router` | RPL root + SLIP προς `tunslip6`, webserver με κόμβους/routes |
| `node/` | `examples/hello-world` | Απλός κόμβος: μπαίνει στο RPL, απαντά σε ping |

Τα Makefile βρίσκουν το Contiki-NG με `CONTIKI ?= ../../../../contiki-ng`
(repo και `contiki-ng` είναι αδέρφια στο `$HOME` και στο `/home/user` του container).
Αν κάτι χαλάσει: `rm -rf` τον φάκελο / `git checkout` και ξανά από την αρχή.

## Πώς το τρέχουμε
1. Host: `./docker/run-cooja.sh` (από τη ρίζα του repo). Μέσα στο container: `cooja`.
2. Cooja: File → Open simulation → `/home/user/wsn-mqtt/wsn/day2-border-router/day2.csc`.
   Ο Serial Socket Server (port 60001) στον κόμβο 1 ανοίγει μαζί με την προσομοίωση.
3. Δεύτερο τερματικό στον host:
   `docker exec -u user cooja make -C /home/user/wsn-mqtt/wsn/day2-border-router/border-router TARGET=cooja connect-router-cooja`
   (`tunslip6` → `tun0` με `fd00::1/64`).
4. Cooja: ταχύτητα **1x (real time)** → Start. Περιμένουμε ~60 s να συγκλίνει το RPL.
5. Έλεγχοι: `docker exec cooja ping6 -c 3 fd00::203:3:3:3` και
   `docker exec cooja wget -q -O - "http://[fd00::201:1:1:1]/"`.
   (Το image δεν έχει `ip`/`curl`: χρησιμοποιούμε `ifconfig`/`wget`.)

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

Γιατί 1x: η προσομοίωση μιλά με πραγματικά processes (`tunslip6`, ping, αργότερα brokers).
Σε άλλη ταχύτητα ο χρόνος των κόμβων αποκλίνει από τον πραγματικό και τα RTT/timeouts
(RPL, MQTT-SN) δεν έχουν νόημα.
