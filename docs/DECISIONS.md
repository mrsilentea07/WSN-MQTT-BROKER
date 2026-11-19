# Decision log

Μία εγγραφή ανά απόφαση. Οι αποφάσεις δεν σβήνονται. Αν αλλάξει κάτι, γράφεται νέα εγγραφή
που αναφέρει την παλιά.

Μορφή: `#Dn · ημερομηνία · απόφαση`, και από κάτω **Γιατί** και **Εναλλακτικές**.

---

### #D1 · 2026-11-12 · Η Cooja τρέχει μέσα σε Docker container
**Γιατί:** πρόταση του διδάσκοντα· ίδιο περιβάλλον και για τα δύο μέλη· όλο το σύστημα σηκώνεται με ένα `compose up`.
**Εναλλακτικές:** Cooja στον host με `network_mode: host` για τα containers (κρατιέται ως εφεδρεία αν το routing αποτύχει).

### #D2 · 2026-11-12 · Σχέδιο διευθύνσεων: WSN `fd00::/64`, Docker `fd01::/64`, το cooja container ως router
**Γιατί:** το Contiki-NG χρησιμοποιεί ήδη το `fd00::/64` (tunslip6). Με ξεχωριστό prefix για το Docker, το routing μένει απλό και καθαρό.
**Εναλλακτικές:** ένα κοινό prefix με NDP proxy (πιο πολύπλοκο).

### #D3 · 2026-11-12 · Ανακατεύθυνση clients με unicast GWINFO που περιέχει τη διεύθυνση του νέου broker
**Γιατί:** το multicast SEARCHGW/ADVERTISE δεν περνά τον border router. Ο νέος broker ξέρει τις διευθύνσεις των clients από την κατάσταση που παρέλαβε.
**Εναλλακτικές:** VIP / κινητή IPv6 διεύθυνση (εκτός scope), DNS (δεν υπάρχει στο WSN).

### #D4 · 2026-11-12 · Broker σε Python 3.12/asyncio με δικό μας codec MQTT-SN
**Γιατί:** χρειαζόμαστε πλήρη έλεγχο της κατάστασης για export/import. Οι έτοιμοι brokers (RSMB, Paho) δεν το επιτρέπουν εύκολα.
**Εναλλακτικές:** RSMB ως επιπλέον baseline (εκτός scope για τον μήνα).

### #D5 · 2026-11-12 · Κύρια μετρική latency: RTT PUBLISH→PUBACK μετρημένο στον αισθητήρα
**Γιατί:** δεν απαιτεί συγχρονισμό ρολογιών ανάμεσα σε sim time και wall-clock.
**Εναλλακτικές:** one-way latency με offset από `runner sync` (κρατιέται ως δευτερεύουσα).

### #D6 · 2026-11-12 · Καταμερισμός
- Άτομο **Α (WSN)**: J1 (firmware, Cooja, border router, γέφυρα δικτύου, Energest, runner)
- Άτομο **Β (Fog)**:fj (broker, κατάσταση, migration, controller, loadgen, subscriber)
- Κοινά: SPEC, πειράματα, ανάλυση.

### #D7 · 2026-11-16 · Προώθηση broker → subscriber: JSON πάνω σε UDP 1885
**Τι:** ένα datagram ανά PUBLISH με `{"via", "client", "topic", "data_hex"}` (SPEC §3.8).
**Γιατί:** διαβάζεται με tcpdump και στα logs. Το `via` δείχνει ποιος broker προώθησε, που χρειάζεται για να φαίνεται η αλλαγή broker στο migration. Ο subscriber αποκωδικοποιεί το payload με το `SensorData.unpack()` που ήδη υπάρχει.
**Εναλλακτικές:** αυτούσια bytes του MQTT-SN PUBLISH (πιο λιτό, αλλά ο subscriber δεν ξέρει ούτε τον broker ούτε το όνομα του topic).

### #D8 · 2026-11-16 · Το tunslip6 τρέχει με `-v1`
**Πρόβλημα:** με το default `verbose=2` (και 3, 5+) το tunslip6, σε κάθε byte `0x0a` (`\n`), ελέγχει αν
τα bytes που έχει λάβει ως τότε «μοιάζουν με κείμενο» (δέχεται και `0x00`). Αν ναι, τα τυπώνει και τα
πετά. Οι αισθητήρες στέλνουν IPv6 με μηδενικό flow label, οπότε ένα πακέτο με payload length 10
(UDP 8 + MQTT-SN 2: PINGREQ, DISCONNECT) αρχίζει `60 00 00 00 00 0a`. Τα 6 πρώτα bytes χάνονται, το
`write()` στο `tun0` δίνει `EINVAL` και το tunslip6 τερματίζει (`err(1)`), οπότε πέφτει όλη η γέφυρα.
**Απόφαση:** `TUNSLIP6_FLAGS=-v1` στο compose. Στο `-v1` ο έλεγχος «κειμένου» γίνεται μόνο σε ολόκληρο
frame, και ένα IPv6 πακέτο δεν περνά ποτέ (π.χ. bytes `fd` των διευθύνσεων). Οι γραμμές debug του
border router (`\r…`) τυπώνονται κανονικά.
**Εναλλακτικές:** patch στο `tools/serial-io/tunslip6.c` (δεν αλλάζουμε το Contiki-NG), padding στα
μηνύματα 2 bytes (παραβιάζει την προδιαγραφή MQTT-SN).
**Πώς βρέθηκε:** hex dump του tunslip6 (`TUNSLIP6_FLAGS=-v5`) στο πρώτο PINGREQ του `wsn/sensor`.

### #D9 · 2026-11-19 · Snapshot κατάστασης broker: export με λίστα clients, import με αντικατάσταση
**Τι:** `Broker.export_state(client_ids=None)` δίνει dict στη μορφή της SPEC §4. Χωρίς λίστα παίρνει
όλους τους clients (full), με λίστα παίρνει μόνο αυτούς (partial), και άγνωστο id δίνει `KeyError`.
Ο global πίνακας `topics` εξάγεται πάντα ολόκληρος. Το `Broker.import_state(snap)` **αντικαθιστά**
όλη την κατάσταση και ξαναχτίζει τον πίνακα διεύθυνση → client. Ο broker που κάνει import κρατά το
**δικό του** `gw_id`, και η `version` παίρνεται από το snapshot, ώστε `import(export(s)) == s`.
Τα `inflight_out` και `outbound_queue` εξάγονται άδεια: ο broker δεν στέλνει PUBLISH στους clients
και η προώθηση στον subscriber γίνεται αμέσως (χωρίς ουρά, μέχρι την τεχνητή καθυστέρηση).
**Γιατί:** η αντικατάσταση αρκεί για επανεκκίνηση από snapshot και για full migration προς άδειο
broker. Το `gw_id` ανήκει στον κόμβο (fog-a=1, fog-b=2), όχι στα δεδομένα.
**Ανοιχτό:** συγχώνευση σε broker που έχει ήδη clients (πιθανή σύγκρουση TopicId και `version`
για το DELTA). Αποφασίζεται στο M3/M4, μαζί με το full ή partial migration.

---

## Ανοιχτά [TBD] από τη SPEC v1
- [ ] Payload 12 bytes (§3.6) και publish interval
- [ ] Timeout και αριθμός retransmit για QoS 1 (§3.4)
- [ ] Παράθυρο διπλότυπων MsgId (§3.7)
- [x] Θύρα subscriber και τρόπος προώθησης από τον broker (§2, §3.8, #D7)
- [ ] Παράμετροι pre-copy και timeouts migration (§5.3, §5.4)
- [ ] Μετρική φόρτου του controller: CPU ή latency (§7)
- [ ] Διάρκεια run, χρόνος εκκίνησης φόρτου, δεύτερο sweep (§10)
