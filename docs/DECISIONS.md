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

### #D10 · 2026-11-19 · Ο broker κρατά το snapshot σε αρχείο και το φορτώνει στην εκκίνηση
**Τι:** με `SNAPSHOT_FILE` (default στο compose `/state/broker.json`, volume `fog-a-state`/`fog-b-state`,
κενό = off) ο broker γράφει το snapshot της SPEC §4 (`fog/persist.py`): στο tick του 1 s όταν άλλαξε η
`version`, τουλάχιστον κάθε 10 s (heartbeat), και στο SIGTERM (`docker stop`). Η εγγραφή είναι
ατομική (προσωρινό αρχείο + rename). Στην εκκίνηση το φορτώνει μόνο αν είναι νεότερο από
`SNAPSHOT_MAX_AGE_S` (60 s) και δίνει σε όλους τους clients νέο παράθυρο keep-alive (`touch_all`).
**Γιατί:** εγγραφή σε κάθε PUBLISH θα κόστιζε στα πειράματα φόρτου. Με SIGTERM δεν χάνεται τίποτα,
και σε `kill -9` χάνεται το πολύ 1 s αλλαγών. Ένα παλιότερο αρχείο ανήκει σε προηγούμενο run: οι
αισθητήρες έχουν ήδη εγκαταλείψει αυτές τις συνεδρίες (3 × 2 s, SPEC §3.4). Χωρίς το `touch_all`, ένας
broker που έμεινε σβηστός πάνω από 1.5 × keep-alive θα σημάδευε όλους LOST στο πρώτο tick.
**Διευκρίνιση:** το όριο των 60 s ελέγχεται **μόνο στην εκκίνηση** (= πόση ώρα ήταν σβηστός ο broker).
Όσο τρέχει, η κατάσταση μένει στη μνήμη χωρίς όριο. Ένα παλιό αρχείο δεν θα χαλούσε τη λειτουργία
(το νέο CONNECT αντικαθιστά τη συνεδρία, οι παλιοί clients γίνονται LOST), αλλά το volume επιζεί και
από το `compose down`. Χωρίς όριο, ένα νέο run θα φόρτωνε clients του προηγούμενου και θα αλλοίωνε
μετρήσεις (π.χ. μέγεθος κατάστασης στο migration).
**Εναλλακτική:** χωρίς όριο, με τον runner να σβήνει τα volumes στην αρχή κάθε run. Απορρίφθηκε
γιατί ξεχνιέται στα τρεξίματα με το χέρι.

### #D11 · 2026-11-19 · Το GWINFO επαναλαμβάνεται μέχρι να εμφανιστεί ο client, με απόσταση 50 ms
**Πρόβλημα:** το GWINFO είναι UDP χωρίς επιβεβαίωση. Στην πρώτη δοκιμή (offline migration μέσω αρχείου,
5 GWINFO στο ίδιο ms) χάθηκαν 2 από τα 5, και ένας αισθητήρας έλαβε διπλό.
**Απόφαση:** ο νέος broker ξαναστέλνει GWINFO κάθε 2 s (`ANNOUNCE_RETRY_MS`), έως 5 φορές
(`ANNOUNCE_TRIES`), σε όποιον client δεν του έχει στείλει ακόμα μήνυμα. Το πρώτο μήνυμα του client
(PUBLISH, PINGREQ, CONNECT, ...) σταματά τις επαναλήψεις (`announce_ok tries=`), και μετά από 5
αποστολές γράφεται `announce_fail`. Τα GWINFO προς διαφορετικούς clients φεύγουν με απόσταση 50 ms
(`ANNOUNCE_GAP_S`). Ο αισθητήρας αγνοεί GWINFO προς τον broker που ήδη έχει (`drop reason=same_broker`).
**Αποτέλεσμα:** 5/5 αισθητήρες άλλαξαν broker, με μέγιστο κενό παραλαβών 10.2 s (= publish interval,
καμία απώλεια) σε MIG. Με B1 (CONNECT + REGISTER στον νέο broker) επίσης χωρίς απώλειες εδώ, αλλά κενό
έως 17.5 s, γιατί μετά το REGACK ο αισθητήρας περιμένει ολόκληρο publish interval, και 4 επιπλέον μηνύματα
ανά αισθητήρα.
**Εναλλακτική:** ο αισθητήρας απαντά στο GWINFO με PINGREQ («ήρθα»). Λιγότερα περιττά πακέτα, αλλά
χρειάζεται αλλαγές και στο firmware, και την επανάληψη στον broker για όταν χάνεται το ίδιο το GWINFO.
**Σημείωση B1:** η λειτουργία του firmware (`FULL_RECONNECT=0|1` στο compose) περνά στο build μέσω του
αρχείου `wsn/sensor/build/.full_reconnect`, γιατί το Cooja τρέχει το `make` με δικό του περιβάλλον.
Το `cooja-start.sh` καθαρίζει το build όταν αλλάζει η τιμή. Τα motes γράφουν `boot ... mode=MIG|B1`.
**Αποτέλεσμα:** `docker restart fog-a` (≈ 0.3 s) με 3 ψεύτικους αισθητήρες QoS 1 στο 1 msg/s:
με snapshot 40/40 PUBACK, 1 retransmit ανά αισθητήρα, 0 διπλά, και τα motes χωρίς κενό. Χωρίς snapshot
όλα τα επόμενα PUBLISH απορρίπτονται (`not_connected`), και τα motes χρειάζονται reconnect (κενό ≈ 37 s).

### #D12 · 2026-11-21 · Pacing των πακέτων προς το WSN στο `tun0` (1 πακέτο / 20 ms)
**Πρόβλημα:** στο τεστ failover (fog-a σταματά) δύο αισθητήρες έκαναν retx στο ίδιο ms και οι
απαντήσεις του fog-b (CONNACK, PUBACK) χάθηκαν και τις 3 φορές, ενώ ο broker τις έστειλε. Πείραμα από
προσωρινό container (θύρα 1884, PINGRESP προς n3 και n5): **κολλητά** 2 πακέτα × 4 γύροι → ο n3 πήρε 2/4,
ο n5 6/4, δηλαδή σε 2 γύρους το πρώτο πακέτο χάθηκε και το δεύτερο παραδόθηκε δύο φορές· **με 50 ms
απόσταση** 8/8. Δύο πακέτα που φτάνουν κολλητά στον border router μέσω SLIP συγκρούονται στον buffer του.
Εξηγεί και τα 2/5 χαμένα GWINFO του #D11. Με 25–50 κόμβους θα συνέβαινε συχνά και θα αλλοίωνε το PDR.
**Απόφαση:** το `cooja-start.sh` βάζει `tc qdisc ... netem slot 20ms 20ms packets 1` στο `tun0`: το πολύ
1 πακέτο ανά 20 ms προς το WSN, από **όλους** τους αποστολείς μαζί (fog-a και fog-b ταυτόχρονα, π.χ. σε
migration). Ρύθμιση `TUN_PACE_MS` στο compose (20, 0 = off).
**Αποτέλεσμα:** ριπές 3 κολλητών πακέτων × 6 γύροι → 18/18, κανένα διπλό. Failover (fog-a σταματά,
QoS1, 5 αισθητήρες) με pacing: 5/5 περνούν στο fog-b με την πρώτη (`silent=1`), κενό δεδομένων 7.7–8.6 s,
1 απώλεια ανά κόμβο (το PUBLISH σε πτήση, κόστος B1).
**Εναλλακτικές:** pacing μέσα σε κάθε broker (δεν καλύπτει δύο brokers που στέλνουν μαζί)· διόρθωση του
SLIP input του border router στο Contiki-NG (σωστό στη ρίζα, αλλά αλλαγή σε κώδικα τρίτων).
**Κόστος:** έως 20 ms επιπλέον καθυστέρηση ανά πακέτο προς τα κάτω και όριο 50 πακέτα/s προς το WSN
(πολύ πάνω από 50 κόμβους × 1 PUBACK / 10 s). Μετρημένο: μέσο RTT 5 κόμβων ≈ 115 → 135 ms. Όλα τα
πειράματα τρέχουν με το ίδιο pacing, οπότε οι συγκρίσεις MIG/B1 δεν επηρεάζονται· το baseline RTT του M2
(65/135/180 ms) μετρήθηκε χωρίς pacing.

### #D13 · 2026-11-21 · Metrics endpoint και τεχνητό κόστος ανά μήνυμα στον broker
**Πρόβλημα:** ο controller χρειάζεται μετρική φόρτου ανά fog node (SPEC §6, §7). Με 10–50 αισθητήρες
στα 0,1 msg/s ένας Python broker είναι πρακτικά αδρανής, άρα δεν θα υπήρχε ποτέ υπερφόρτωση να
αντιμετωπίσουμε, και το B0 δεν θα «υπέφερε» (M3).
**Απόφαση:**
- Ο broker δεν επεξεργάζεται πια μέσα στο callback του UDP: τα datagrams μπαίνουν σε **ουρά**
  (`QUEUE_MAX` = 1000, γεμάτη → drop `queue_full`) και ένας worker τα επεξεργάζεται με τη σειρά.
- Κάθε datagram κοστίζει **`PROC_COST_MS`** CPU (busy loop, default 0). Η συνολική δουλειά είναι
  έτσι ανάλογη του ρυθμού μηνυμάτων (utilization ≈ ρυθμός × κόστος): με 40 msg/s και 15 ms → ~60%,
  με 30 ms → ~120% = κορεσμός, η ουρά μεγαλώνει, latency και retransmits ανεβαίνουν. Το κόστος
  αλλάζει και την ώρα που τρέχει (`POST /config`), ώστε ένα σενάριο να «ανάβει» φόρτο σε χρόνο t.
- Busy loop αντί για `sleep`: ο κορεσμός φαίνεται και στο `cpu_pct`, όπως σε πραγματικό server, και
  ένας δεύτερος φόρτος στο ίδιο container (stress του loadgen) ανταγωνίζεται πραγματικά τον broker.
- `cpu_pct` από το **cgroup** του container (όχι της διεργασίας) ως % του ορίου `cpus: 1.0` στο compose.
- Ο agent (HTTP 8000: `/metrics`, `/health`, `/config`) τρέχει στο ίδιο asyncio loop με τον broker,
  με stdlib (χωρίς νέα πακέτα). Ο worker κάνει `await asyncio.sleep(0)` μετά από κάθε datagram, ώστε
  το HTTP να απαντά και σε κορεσμό.
**Εναλλακτικές:** `sleep` ανάλογο του φόρτου (δεν φαίνεται στο CPU, ο controller θα έπρεπε να βλέπει
μόνο latency) · χωριστή διεργασία agent (χρειάζεται IPC για queue_len/latency) · πραγματικός φόρτος
μόνο από ψευδο-clients (χρειάζονται εκατοντάδες msg/s, φορτώνει και το δίκτυο/Cooja).
**Ανοιχτό:** ποια μετρική χρησιμοποιεί ο controller (`cpu_pct` ή `busy_pct`), θα κριθεί τη Δευτέρα.

### #D14 · 2026-11-23 · Controller: μετρική `cpu_pct`, κανόνας απόφασης και γεννήτρια τοπολογιών
**Πρόβλημα:** ο controller (SPEC §7) χρειάζεται μία μετρική φόρτου και σαφή κανόνα για το πότε
και πού γίνεται migration· το #D13 άφησε ανοιχτό το `cpu_pct` ή `busy_pct`. Για τα πειράματα
25/50 κόμβων χρειάζονται τοπολογίες που ξαναβγαίνουν ίδιες.
**Απόφαση (controller):**
- Μετρική **`cpu_pct`** (cgroup του container). Το `busy_pct` μετρά χρόνο ρολογιού μέσα στο
  `burn()`, οπότε **δεν** βλέπει stress CPU από άλλη διεργασία (loadgen σενάριο α, Τρίτη): ο broker
  απλώς παίρνει λιγότερη CPU, ενώ το `busy_pct` μένει ίδιο. Το `cpu_pct` βλέπει και τους δύο
  τύπους φόρτου. Ρυθμίζεται (`LOAD_METRIC`), οπότε μπορούμε να συγκρίνουμε αργότερα.
- Κανόνας: N = 3 συνεχόμενα δείγματα > HIGH = 70· προορισμός ο λιγότερο φορτωμένος με φόρτο
  < LOW = 40· cooldown 30 s για όλους και μηδενισμός των μετρήσεων μετά από απόφαση· πηγή χωρίς
  ACTIVE clients δεν μετακινείται (`no_clients`)· node που δεν απαντά δεν είναι ποτέ προορισμός.
- Τα `no_target`/`no_clients`/`cooldown` γράφονται **μία φορά** ανά επεισόδιο υπερφόρτωσης (όχι κάθε
  δευτερόλεπτο).
- HTTP με asyncio streams (stdlib, όπως ο agent), χωρίς threads. Σε MIG το `POST /migrate` στέλνεται
  ήδη· μέχρι να υπάρξει το endpoint (Πέμπτη 26) γράφεται `migrate_req status=404`.
**Απόφαση (τοπολογίες):** `wsn/tools/gen_topology.py`: BR στο (0, 0), κάθε νέος αισθητήρας σε
απόσταση 15–40 m από τυχαίο ήδη τοποθετημένο mote (εμβέλεια UDGM 50 m), μέσα σε τετράγωνο πλευράς
40·√(n+1) m. Το δίκτυο είναι **πάντα συνδεδεμένο** και η πυκνότητα ίδια για κάθε n (seed 1: 10 → 2
hops, 25 → 3, 50 → 4). Ίδιο seed και για την Cooja (`randomseed`). `--duration`: η ScriptRunner
τελειώνει με `TEST OK`, η Cooja κλείνει και το `cooja-start.sh` βγαίνει με **0** (για τον runner).
**Αποτέλεσμα (live, 23/11):** `n10-s1.csc` → check-network PASS (10/10 PUBACK, RTT 69–163 ms).
20 ψεύτικοι αισθητήρες × 2 msg/s στο fog-a + `proc_cost_ms=20` → `cpu_pct` ≈ 78% → `decide fog-a → fog-b`
στο 3ο δείγμα, μετά cooldown· σε MIG `migrate_req status=404`· με το fog-b σταματημένο `no_target`.
Διάρκεια 60 s → η Cooja σταμάτησε στα 60 s simulated, container exit 0.
**Εναλλακτικές:** ομοιόμορφα τυχαίες θέσεις με απόρριψη μη συνδεδεμένων (πολλές απορρίψεις στα
50, άνισο βάθος)· πλέγμα (όχι «τυχαίο»)· μέσος όρος/EWMA αντί για N δείγματα (λιγότερο διαφανές).

---

### #D15 · 2026-11-26 · Loadgen (α stress, β open-loop) και σενάριο M3 (B0)
**Πρόβλημα:** οι ψεύτικοι αισθητήρες είναι closed-loop (περιμένουν PUBACK), οπότε όταν ο broker
αργεί, ο ρυθμός τους πέφτει μόνος του και η ουρά δεν γεμίζει ποτέ (#D13). Για το M3 χρειάζεται
φόρτος που δεν «υποχωρεί», καθώς και φόρτος CPU που δεν περνά από τον broker.
**Απόφαση:**
- `loadgen/openloop.py` (β): N clients (n1000+), συνολικά R PUBLISH/s σε **προκαθορισμένους
  χρόνους** (μήνυμα k στο t0 + k/R, round robin). Χωρίς retransmit· PUBLISH χωρίς PUBACK σε 5 s =
  lost. Log ανά δευτερόλεπτο `ol_tick` και σύνοψη `ol_done`. Τρέχει στο νέο service `loadgen` (fd01::21).
- `loadgen/stress.py` (α): duty cycle ανά 100 ms, ως ξεχωριστή διεργασία **μέσα** στο fog container
  (`docker exec -d fog-a python -m loadgen.stress`), ώστε να τη μετρά το cgroup (`cpu_pct`).
- `experiments/m3_b0.sh`: P0 baseline 120 s → P1 `proc_cost_ms=8` + open-loop 90/s, 180 s (≈ 75% CPU)
  → P2 P1 + stress 0.5, 120 s → P3 recovery 180 s. Κάθε φάση γράφεται στο `logs/m3_runner.log` με τον
  χρόνο της Cooja (`sim_us`)· το `analysis/m3_phases.py` χωρίζει τα logs των κόμβων ανά φάση.
**Αποτέλεσμα (live, 26/11, n25-s1, B0):**

| Φάση | pubs | PDR | retx | RTT p50 / p95 / max (ms) |
|---|---|---|---|---|
| P0 baseline | 296 | 100% | 0 | 147 / 234 / 335 |
| P1 load (75% CPU) | 443 | 100% | 0 | 155 / 259 / 370 |
| P2 overload | 265 | 100% | 93 | 254 / **1941** / 2001 |
| P3 recovery | 443 | 100% | 1 | 145 / 238 / 738 |

Open-loop: 27000 sent, 706 lost (όλα στην P2), p50 8.6 ms (P1) → ≈ 2.4 s (P2). `queue_full` = 0
(η ουρά έφτασε περίπου τα 250 μηνύματα, όχι το QUEUE_MAX). Ο controller σε B0 έγραφε `decide fog-a →
fog-b action=none` κάθε 30 s από την P1 (cpu 75%) και στην P2 (cpu ≈ 101%). Κανένα failover:
οι retransmit των κόμβων κάλυψαν την καθυστέρηση (p95 < 3 × 2 s), οπότε στο B0 το κόστος φαίνεται
ως RTT/retx και όχι ως απώλειες στους κόμβους.
**Εναλλακτικές:** closed-loop με πολλούς clients (ο ρυθμός δεν ελέγχεται)· εξωτερικό `stress-ng` (νέο
πακέτο στο image)· stress σε ξεχωριστό container (δεν θα μετρούσε στο cgroup του fog).

---

### #D16 · 2026-11-26 · Crash της Cooja με 50 κόμβους: σειριακό buffer του border router
**Πρόβλημα:** στο τεστ με 50 κόμβους (n50-s1) η Cooja έπεσε μετά από ≈ 7 λεπτά: SIGSEGV στο
`doInterfaceActionsBeforeTick` του border router (hs_err). Η αιτία: στο Contiki-NG (develop 3c8c6c828)
το `arch/platform/cooja/dev/rs232.c` έχει `SERIAL_BUF_SIZE 2048`, ενώ το `ContikiRS232.java` θεωρεί
16 KiB και γράφει στον mote όλα τα bytes που περιμένουν μαζί, μέχρι τα 16 KiB. Όταν από το tunslip6
μαζεύονται > 2 KiB πριν από το επόμενο tick του BR, η Java γράφει έξω από τον πίνακα και χαλάει τη
μνήμη. Με 25 κόμβους δεν εμφανίστηκε ποτέ. Επιπλέον, το `cooja-start.sh` έγραψε «simulation finished
(duration reached)» και βγήκε με 0, γιατί το wrapper `~/.local/bin/cooja` του image επιστρέφει πάντα 0.
**Απόφαση:**
- Τοπικό αντίγραφο `wsn/day2-border-router/border-router/rs232.c` με `SERIAL_BUF_SIZE (16 * 1024)`, ίσο
  με το όριο της Java. Το `vpath` του Contiki-NG ψάχνει πρώτα στον φάκελο του project, οπότε αντικαθιστά
  το αρχείο της πλατφόρμας μόνο για τον BR. Το `~/contiki-ng` μένει ανέγγιχτο (ίδιο για όλους). Έλεγχος:
  `nm -S` → `simSerialReceivingData` 0x4000 bytes.
- Το `cooja-start.sh` καλεί απευθείας το `gradlew ... run`, οπότε ένα crash της Cooja δίνει exit ≠ 0.
**Αποτέλεσμα (live, 26/11, n50-s1, 15 λεπτά):** χωρίς crash (container up 16 λεπτά), real-time ratio
0.997 (sim 898 s / wall 901 s), Cooja CPU 6–10%, RAM 0.86 GB. 4628 PUBLISH, PDR 100%, 29 retx, 0 dups,
RTT μέσο 182 / p95 303 / max 555 ms. Δεν χρειάζεται μεγαλύτερο publish interval ούτε 40 κόμβοι.
**Εναλλακτικές:** patch στο `~/contiki-ng` (δεν φαίνεται στο repo μας, ο συνεργάτης θα το έχανε)·
μικρότερο buffer στη Java (θα έχανε bytes με `dropping rs232 data`)· λιγότεροι κόμβοι (κρύβει το bug).

---

### #D17 · 2026-11-27 · Κανάλι migration: πλαισίωση, DELTA ανά client, pre-copy
**Πρόβλημα:** για το live migration (SPEC §5) χρειάζεται κανάλι TCP ανάμεσα στους fog nodes, με τρόπο
να στέλνονται μόνο οι αλλαγές (DELTA) όσο η πηγή συνεχίζει να εξυπηρετεί. Η SPEC άφηνε ανοιχτό το
σχήμα των ops και πότε ο προορισμός αρνείται.
**Απόφαση:**
- `fog/migration.py`: πλαισίωση 4 bytes μήκος + JSON (§5.1), `MigrationSource` (πηγή) και
  `MigrationTarget` (προορισμός, καθαρή λογική `handle(msg) → reply`, χωρίς sockets) πάνω σε asyncio
  streams, στο ίδιο loop με τον broker. Θύρα `MIG_PORT` (7000, 0 = off).
- DELTA = ένα op ανά client που άλλαξε, με ολόκληρη τη session (μερικές εκατοντάδες bytes), συν
  `topics` και `next_topic_id`. Το `diff(old, new)` συγκρίνει δύο exports· το `apply` εφαρμόζει σε αντίγραφο.
  Πιο απλό από ops ανά πεδίο, με μικρό κόστος σε bytes.
- Το export γίνεται ανάμεσα σε δύο datagrams (ίδιο event loop), άρα κάθε αντίγραφο είναι συνεπές
  χωρίς κλείδωμα.
- PREPARE: άρνηση μόνο για `busy` ή `client_exists` (ACTIVE session· μια LOST δεν μετρά).
- Πρώτος DELTA πάντα· συνέχεια όσο > 20 ops, έως 5 γύρους. Timeout απάντησης 3 s στην πηγή, 30 s
  αδράνειας στον προορισμό.
- `POST /migrate` (agent) ξεκινά το migration στο παρασκήνιο και απαντά αμέσως `{"accepted"}`.
  Το `/metrics` δείχνει τη φάση στο `state`.
- Μέχρι να γραφτούν FREEZE/ACTIVATE (Παρ 27/11) η πηγή κλείνει τη σύνδεση μετά το pre-copy και ο
  προορισμός πετά τη shadow (`mig_abort reason=closed`).
**Αποτέλεσμα:** 31 νέα tests (246 συνολικά), μαζί με 5 fake sensors που στέλνουν QoS 1 την ώρα του
pre-copy (100/100 PUBACK). Live (27/11, n10-s1): `POST /migrate` fog-a → fog-b, 10 clients, SNAPSHOT
2760 bytes, 1 γύρος DELTA με 0 ops, 3025 bytes συνολικά, 2 ms.
**Εναλλακτικές:** ops ανά πεδίο (`clients/n2/last_seen_ms`, περισσότερος κώδικας, λίγο κέρδος)·
μόνο SNAPSHOT χωρίς DELTA (stop-and-copy, μεγαλύτερο downtime)· έλεγχος φόρτου στο PREPARE (διπλή
δουλειά με τον controller).

---

### #D18 · 2026-11-27 · Experiment runner με αρχεία σεναρίου
**Πρόβλημα:** τα πειράματα (§10) πρέπει να τρέχουν ίδια και επαναλήψιμα, με καθαρή αρχή και τα logs
μαζεμένα ανά run. Το `experiments/m3_b0.sh` έκανε μόνο τις φάσεις φόρτου σε stack που ήδη έτρεχε.
**Απόφαση:**
- Σενάριο = απλό αρχείο `KEY=VALUE` στο `experiments/scenarios/` (το διαβάζει το bash και το compose
  βλέπει τις τιμές ως env): `CSC`, `SENSORS`, `LOAD`, `DURATION_S` και όποια μεταβλητή του compose
  (`CTRL_MODE`, `FULL_RECONNECT`, `PUBLISH_QOS`, ...). Χωρίς YAML/νέα πακέτα.
- `experiments/run.sh <σενάριο>`: compose down → τα παλιά logs μετακινούνται στο
  `experiments/results/_previous/<ώρα>/` (δεν σβήνονται) → σβήνονται τα volumes `fog-a-state`/`fog-b-state`
  (κανένα snapshot από το προηγούμενο run) → up → αναμονή μέχρι και οι `SENSORS` αισθητήρες να γίνουν
  ACTIVE → φόρτος (`LOAD=idle` ή script `experiments/<LOAD>.sh`, π.χ. `m3_b0`) → συλλογή στο
  `experiments/results/<NAME>/<ώρα>/` (logs, `docker logs` κάθε service, σενάριο, `meta.txt` με commit)
  → down. Η συλλογή και το down γίνονται και σε σφάλμα ή Ctrl-C (trap).
- Ο αριθμός αισθητήρων δίνεται ρητά στο σενάριο (`SENSORS`): το μέτρημα `<mote>` στο .csc δεν είναι
  αξιόπιστο (εμφανίζεται και σε plugins).
**Αποτέλεσμα (27/11):** `smoke-n10` (idle 120 s): ready σε ≈ 40 s, 138 PUBLISH, PDR 100%, σύνολο 2:43.
Σύντομο `m3_b0` σε n10 (20/30/30/20 s): όλες οι φάσεις και το `loadgen.log` στον φάκελο αποτελεσμάτων.
**Εναλλακτικές:** σενάρια σε YAML/JSON (χρειάζεται parser)· runner σε Python (περισσότερος κώδικας
για docker/compose χωρίς όφελος εδώ)· καθάρισμα με `compose down -v` (θα έσβηνε και το `cooja-gradle`).

---

### #D19 · 2026-11-27 · Live migration: FREEZE, merge στον προορισμό, τέλος του FORWARD
**Πρόβλημα:** για να ολοκληρωθεί το live migration (SPEC §5.3) έπρεπε να αποφασιστούν: πού κρατιούνται
τα datagrams όσο οι clients είναι «παγωμένοι», πώς μπαίνουν οι clients στην κατάσταση του προορισμού
(που έχει ήδη δικούς του clients), πότε τελειώνει το FORWARD και τι γίνεται σε αποτυχία.
**Απόφαση:**
- **Freeze στον broker, ανά client:** `Broker.freeze(ids)`. Τα datagrams των παγωμένων clients (με βάση
  τη διεύθυνση) μπαίνουν στη λίστα `held` με τη σειρά άφιξης, πριν από κάθε άλλη επεξεργασία. Οι άλλοι
  clients εξυπηρετούνται κανονικά (χρήσιμο για μερικό migration).
- **Rollback πριν το ACTIVATE_ACK:** `unfreeze()` και επεξεργασία των `held` με τη σειρά. Αν ο αισθητήρας
  έκανε στο μεταξύ retransmit, το πιάνει ο έλεγχος διπλότυπων MsgId (§3.7).
- **Merge στον προορισμό (`Broker.adopt`) αντί για `import_state`:** το `import_state` αντικαθιστά όλη
  την κατάσταση και θα έσβηνε τους clients του προορισμού. Κάθε client κρατά τα TopicId του (ζουν στη
  session του), οπότε δεν χρειάζεται νέο REGISTER. Ονόματα topics που λείπουν προστίθενται. Το
  `next_topic_id` γίνεται το μεγαλύτερο από τα δύο, ώστε ένα νέο REGISTER να μην ξαναδώσει TopicId που έχει
  ήδη migrated client. Νέο keep-alive παράθυρο για όλους. Μια παλιά LOST session του ίδιου client αντικαθίσταται.
- **Τέλος του FORWARD:** όταν κανένας migrated client δεν έχει στείλει στην πηγή για 15 s (`FWD_QUIET_S`),
  ή το αργότερο στα 2 × keepalive (SPEC, `TFWD_S`). Οι αισθητήρες στέλνουν κάθε 10 s και τα GWINFO
  ξαναστέλνονται για έως 10 s, οπότε 15 s ησυχίας σημαίνει ότι όλοι άλλαξαν broker. Χωρίς νέο μήνυμα στο
  πρωτόκολλο: η πηγή το βλέπει μόνη της.
- **Απαντήσεις στα FORWARD:** τις στέλνει ο προορισμός απευθείας μέσω UDP στον αισθητήρα. Το firmware
  δέχεται πακέτα από οποιονδήποτε αποστολέα (`simple_udp_register(..., NULL, ...)`).
- **GWINFO μετά το ACTIVATE** με pacing σε ξεχωριστό task, ώστε να μην καθυστερούν τα FORWARD.
- Ο **ψεύτικος αισθητήρας** (`loadgen/fake_sensor.py`) είχε «συνδεδεμένο» UDP socket προς τον broker, οπότε
  ο kernel πετούσε τα PUBACK από τον προορισμό. Έγινε μη συνδεδεμένο (`sendto` με διεύθυνση), όπως τα motes.
- `experiments/mig_once.sh` + σενάριο `mig-n10`: ένα migration με το χέρι (χωρίς controller) για το M4.
**Αποτέλεσμα:** 264 tests (fake sensors: 150/150 PUBACK, 0 απώλειες/διπλότυπα στον subscriber κατά τη
διάρκεια migration· rollback: όλα επιβεβαιώθηκαν στον A· A → B → A). Live (27/11, n10-s1, QoS 1), δύο φορές:
downtime 1 ms, SNAPSHOT ≈ 2,5 KB, 10/10 αισθητήρες άλλαξαν σε fog-b σε ≤ 9,4 s, 0 απώλειες, 0 διπλότυπα,
0 retx, μέγιστο κενό στον subscriber 10,15–10,85 s (= publish interval), FORWARD 15 s (`quiet`, 0 προωθημένα).
**Εναλλακτικές:** freeze όλου του broker (σταματά και clients που δεν φεύγουν)· μήνυμα «όλοι έφτασαν» από
τον B στον A (νέο μήνυμα στο πρωτόκολλο)· σταθερό Tfwd 120 s (μπλοκάρει νέα migrations για 2 λεπτά)·
`import_state` με αντικατάσταση (σβήνει τους clients του προορισμού).

---

### #D20 · 2026-11-27 · Log parser: παράθυρο μέτρησης, κενό και απώλειες γύρω από το migration
**Πρόβλημα:** τα αποτελέσματα κάθε run πρέπει να γίνονται αριθμοί (SPEC §9) με τον ίδιο τρόπο κάθε φορά,
και τα logs έχουν δύο ρολόγια: χρόνο Cooja (αισθητήρες) και πραγματικό χρόνο (containers).
**Απόφαση:**
- `analysis/parse_run.py <run folder>` → `nodes.csv` (ανά αισθητήρα) και `run.csv` (μία γραμμή) δίπλα στα
  logs. `analysis/collect.py` → όλα τα runs στο `experiments/results/all_runs.csv`. Ξαναχρησιμοποιεί τον
  κώδικα του `m2_summary` (ίδιοι ορισμοί PDR/RTT/pending).
- **Παράθυρο:** μόνο PUBLISH που στάλθηκαν από το `run_start` ως το `run_end`. Οι απαντήσεις τους (puback,
  retx, pub_fail) μετράνε ακόμα κι αν έρθουν μετά το τέλος. Απαντήσεις σε PUBLISH του ζεσταμάτος δεν
  μετράνε (αλλιώς βγαίνει acked > sent, το είδαμε στο πρώτο τρέξιμο).
- **Ρολόγια:** η γραμμή `sync` του runner δίνει το offset (wall − sim). Με αυτό η στιγμή του migration
  (agent, wall clock) μπαίνει στη γραμμή χρόνου των αισθητήρων.
- **Στιγμή migration** = `activated` της πηγής (τότε αναλαμβάνει ο προορισμός).
- **Κενό στον subscriber** ανά αισθητήρα: τελευταία παραλαβή πριν → πρώτη μετά. Μετρά την επίδραση που
  βλέπει ο «χρήστης» και συγκρίνεται άμεσα με το publish interval.
- **Απώλειες migration:** PUBLISH στο ±10 s που κατέληξαν σε pub_fail (SPEC §9).
- **Ενέργεια:** διαφορά πρώτης-τελευταίας γραμμής `energest`/`stats` στο παράθυρο (οι τιμές είναι αθροιστικές).
- Κόμβοι με id ≥ 100 (ψεύτικοι αισθητήρες, loadgen) δεν μπαίνουν στους αισθητήρες· ο loadgen έχει δικές
  του στήλες (`ol_sent`, `ol_lost`).
- Ό,τι δεν υπάρχει μένει **κενό** στο CSV (όχι 0), για να ξεχωρίζει το «δεν μετρήθηκε» από το «μηδέν».
**Αποτέλεσμα:** 8 tests με συνθετικό run (παράθυρο, ρολόγια, migration, CSV, collect). Πάνω στα 3 πραγματικά
runs της ημέρας: smoke-n10 PDR 100% RTT p95 182 ms· m3-short-n10 RTT p95 1928 ms· mig-n10 downtime 1 ms,
κενό max 10,15 s, 0 απώλειες.
**Εναλλακτικές:** pandas (νέο πακέτο για λίγες γραμμές κώδικα)· ένα CSV με όλα τα γεγονότα (μεγάλο, ο
υπολογισμός θα γινόταν πάλι αλλού)· χρόνος migration = `mig_start` (περιλαμβάνει το pre-copy, όπου δεν
αλλάζει τίποτα για τους αισθητήρες).

### #D21 · 2026-11-28 · M4: ο controller αποφασίζει τη migration· GWINFO και clients κατά το FORWARD
**Πρόβλημα:** στο πρώτο M4 με 25 αισθητήρες (controller σε MIG, CPU stress στον fog-a) χάθηκαν και τα 2
πρώτα GWINFO προς τον n23. Ο n23 συνέχισε να στέλνει στον fog-a, που του έκανε FORWARD στον fog-b. Το
πρώτο προωθημένο PUBLISH μετρήθηκε ως `announce_ok`, οπότε ο fog-b σταμάτησε τις επαναλήψεις GWINFO. Το
FORWARD κράτησε ως το TFWD (120 s) και μετά το RELEASE ο n23 βρήκε τον fog-b μόνο με failover (1 απώλεια).
Επίσης, όσο διαρκούσε το FORWARD, το `/metrics` του fog-a έδειχνε ακόμα 25 clients, και ο controller ζητούσε
νέα migration κάθε 30 s (απορρίφθηκαν ως busy, αλλά 3 αποφάσεις αντί για 1).
**Απόφαση:**
- Ένα datagram που φτάνει στον προορισμό μέσω FORWARD (`Broker.handle(..., forwarded=True)`) εξυπηρετείται
  κανονικά, αλλά **δεν** σταματά τις επαναλήψεις GWINFO: δείχνει ότι ο client ζει, όχι ότι πήρε το GWINFO.
  Μόνο datagram που έρχεται απευθείας από τον client μετρά ως `announce_ok`.
- Το `clients` στο `/metrics` = ACTIVE clients που **δεν** είναι frozen για migration
  (`Broker.served_clients()`). Μετά το ACTIVATE ο controller βλέπει αμέσως `no_clients`.
- Φορτίο του M4 = CPU stress στον fog-a (`experiments/m4_ctrl.sh`, σενάρια `m4-ctrl-n10/n25`) και όχι
  open-loop: οι ψευδο-clients δεν ακολουθούν ακόμα το GWINFO.
**Αποτέλεσμα:** n10: απόφαση 4,1 s μετά το stress, downtime 1 ms, 10/10 GWINFO, PDR 100%, κενό max 10,19 s.
n25 μετά τη διόρθωση: 1 απόφαση και μετά `no_clients`, downtime 1 ms, 25/25 GWINFO, FORWARD 15 s (quiet),
PDR 100%, 0 απώλειες/διπλότυπα, 0 failovers, κενό max 10,32 s. Το GWINFO στάλθηκε 1–4 φορές ανά client
(3×1, 6×2, 9×3, 7×4): ο αισθητήρας «φαίνεται» στον fog-b μόνο με το επόμενο PUBLISH (ως 10 s), οπότε στο
μεταξύ φεύγουν επαναλήψεις ανά 2 s. Περιττά downlink μηνύματα που μετρούν στο overhead (πιθανόν και στα
18 retx έναντι 4 του πρώτου run).
**Εναλλακτικές:** ο client να επιβεβαιώνει το GWINFO (νέο μήνυμα, εκτός MQTT-SN)· ο controller να αγνοεί
απαντήσεις busy (ο θόρυβος θα έμενε και τα `clients` θα ήταν λάθος στα γραφήματα).


### #D22 · 2026-11-30 · B1 στον controller: ανακατεύθυνση με GWINFO χωρίς κατάσταση
**Πρόβλημα:** για τον κύριο πίνακα (B0 / B1 / MIG) το B1 πρέπει να αντιδρά στην ίδια απόφαση του controller
με το MIG, αλλά χωρίς μεταφορά κατάστασης. Ως τώρα ο controller σε B1 μόνο κατέγραφε.
**Απόφαση:**
- Νέο `POST /redirect {"dst", "dst_gw_id", "clients": "all"}` στον agent της πηγής: unicast GWINFO προς `dst`
  σε κάθε ACTIVE client (50 ms μεταξύ τους, όπως #D11) και οι sessions **σβήνονται** αμέσως από την πηγή.
  Απάντηση όπως στο `/migrate` (`busy` αν τρέχει migration, `no_clients`, `unknown_clients`).
- Αν ένας client που ανακατευθύνθηκε ξαναστείλει στην πηγή (χάθηκε το GWINFO), η πηγή του ξαναστέλνει GWINFO
  (`redirect_again`), χωρίς επαναλήψεις με timer. Αν τελικά κάνει CONNECT στην πηγή (π.χ. failover), γίνεται
  δεκτός κανονικά.
- Ο controller σε `CTRL_MODE=B1` καλεί `/redirect`· GwId = θέση του node στο `NODES` (fog-a=1, fog-b=2,
  fog-c=3, όπως SPEC §2). Οι αισθητήρες πρέπει να έχουν `FULL_RECONNECT=1` (CONNECT + REGISTER στον νέο).
- Ο parser μετρά το `redirect` της πηγής ως μετακίνηση (`move_kind=redirect`) για κενό και απώλειες.
**Αποτέλεσμα (n10, CPU stress 0,85 στον fog-a):** απόφαση 3,1 s μετά το stress, 10/10 άλλαξαν broker, 1 GWINFO
χάθηκε και διορθώθηκε με `redirect_again`, αλλά το PUBLISH που εκκρεμούσε χάθηκε (`pub_fail reason=redirect`):
PDR 99,66%, 1 απώλεια, 0 διπλότυπα, 0 failovers. Το μέσο κενό στον subscriber (7,0 s) είναι **μικρότερο** από
10 s, επειδή μετά το reconnect ο αισθητήρας στέλνει αμέσως PUBLISH· στο B1 το κενό δεν συγκρίνεται άμεσα με το
MIG, συγκρίνονται απώλειες και επιπλέον μηνύματα (CONNECT/REGISTER).
**Εναλλακτικές:** B1 = καμία ενέργεια, οι αισθητήρες ανακαλύπτουν μόνοι τους (με stress ο broker απαντά,
άρα δεν θα έφευγαν ποτέ)· επαναλήψεις GWINFO με timer όπως στο #D11 (χωρίς state δεν ξέρουμε πότε «ήρθε» ο client
στον νέο broker).

### #D23 · 2026-11-30 (διόρθωση 2026-12-02) · Controller: έλεγχος κέρδους κατά του ping-pong, μέσοι όροι παραθύρου, 3ος fog node
**Πρόβλημα 1 (30/11):** όταν ο φόρτος τον προκαλούν οι ίδιοι οι clients (π.χ. `PROC_COST_MS` ανά μήνυμα),
η migration μεταφέρει και τον φόρτο: ο προορισμός υπερφορτώνεται, μετά το cooldown οι clients γυρίζουν πίσω, κ.ο.κ.
Το cooldown μόνο αραιώνει το ping-pong, δεν το σταματά (pingpong-n25-gain0: 11 migrations σε 5 λεπτά).
**Απόφαση 1:** έλεγχος κέρδους (`GAIN_CHECK=1`, default): πρόβλεψη = φόρτος προορισμού + `busy_pct` της πηγής
(το κομμάτι του φόρτου που φέρνουν οι clients μαζί τους). Αν η πρόβλεψη ≥ HIGH: `no_gain`, καμία ενέργεια.
Με CPU stress (`busy_pct` ≈ 0) η μετακίνηση γίνεται κανονικά.
**Πρόβλημα 2 (βρέθηκε 2/12):** στο pingpong-n25-gain1 της 30/11 έγιναν **3** migrations αντί για 0. Οι αισθητήρες
στέλνουν σε ριπές (όλοι μαζί κάθε 10 s, 150 ms ο καθένας), οπότε το `busy_pct` του 1 s πήγαινε από 0 σε 100.
Ο έλεγχος κοίταζε μόνο το τελευταίο δείγμα: όταν έπεφτε σε «ήσυχο» δευτερόλεπτο (busy=15 ενώ ο μέσος ήταν ~37),
η μετακίνηση περνούσε. Το ίδιο ισχύει για τον προορισμό (με δικούς του αισθητήρες μπορεί να φαίνεται άδειος) και
για την ανίχνευση υπερφόρτωσης (100, 0, 100, … δεν δίνει ποτέ 3 συνεχόμενα > HIGH).
**Απόφαση 2:** κάθε node κρατά τα τελευταία **`AVG_WINDOW = 10`** δείγματα (10 s = ένα publish interval):
- υπερφόρτωση: N συνεχόμενα > HIGH (όπως πριν, γρήγορη αντίδραση) **ή** μέσος όρος γεμάτου παραθύρου > HIGH
  (μόνο αν `AVG_WINDOW ≥ N`· έτσι `AVG_WINDOW=1` = ο παλιός κανόνας)·
- προορισμός, πηγή και πρόβλεψη με μέσους όρους· απόφαση μόνο με γεμάτο παράθυρο (`warmup`)·
- μετά από απόφαση τα παράθυρα αδειάζουν (το cooldown 30 s ≥ 10 s τα ξαναγεμίζει)·
- στο `decide`/`no_gain`: `load` = τελευταίο δείγμα, `load_avg`, `dst_load`, `busy` = μέσοι όροι.
**Αποτελέσματα (2/12, n25, `PROC_COST_MS=150`, HIGH 30, LOW 15):** gain1: **0** migrations (ένα `no_gain`), το μέσο
`busy` του fog-a έμεινε 32–61 % σε όλο το run (ποτέ < HIGH, ενώ το δείγμα του 1 s έπεφτε στο 0), PDR 100 %.
gain0 (χωρίς έλεγχο): 11 migrations (ping-pong), PDR 100 %, 0 απώλειες· η 1η απόφαση πάρθηκε όσο συνδέονταν ακόμα
οι αισθητήρες (7/25), γι' αυτό η 2η είναι πάλι fog-a → fog-b. m4-ctrl-n10 (CPU stress): απόφαση 4,1 s μετά το
stress (όπως πριν), downtime 1 ms, PDR 100 %.
**3ος fog node:** `fog-c` (`fd01::12`) με `COMPOSE_PROFILES=fog-c` και `NODES=...,fog-c=fd01::12` (GwId = θέση στη
λίστα). m4-ctrl-fogc-n10 (30/11): fog-a stress 0,85, fog-b σταθερό 0,3 (< LOW αλλά όχι ο λιγότερο φορτωμένος) → ο
controller διάλεξε fog-c, PDR 100 %.
**Εναλλακτικές:** μέσος όρος μόνο των N=3 δειγμάτων (3 s < 10 s, θα έπεφτε ακόμα σε κενά)· `busy_pct` με
μεγαλύτερο παράθυρο μέσα στον agent (αλλάζει το `/metrics` για όλους)· EWMA (μία παράμετρος λιγότερο
διαισθητική από «τελευταία 10 s»).

### #D24 · 2026-11-30 · Το τεχνητό κόστος τρέχει σε thread· `docker kill` στις δοκιμές αποτυχίας
**Πρόβλημα 1:** στο πρώτο τεστ ping-pong (`PROC_COST_MS=300`, 25 αισθητήρες) ο agent του fog-a ήταν
`unreachable` για τον controller σχεδόν σε κάθε δείγμα: το busy loop του κόστους έτρεχε μέσα στο event loop, και
ένα αίτημα HTTP χρειάζεται αρκετούς γύρους του loop, ο καθένας μετά από ένα datagram των 300 ms. Ένας
υπερφορτωμένος broker φαινόταν «νεκρός» και ο controller δεν αποφάσιζε ποτέ. Επιπλέον, η αναμονή στην ουρά ξεπέρασε
τα timeouts των αισθητήρων (3 × 2 s) και έγινε καταιγίδα failover (852 σε 5 λεπτά).
**Απόφαση 1:** το `burn(PROC_COST_MS)` τρέχει με `asyncio.to_thread` (εξαίρεση στον κανόνα «χωρίς threads»): ο
worker περιμένει το thread, άρα τα datagrams μένουν ένα-ένα και με τη σειρά, αλλά το loop εξυπηρετεί HTTP και
ticker στο μεταξύ. Με κόστος 0 δεν αλλάζει τίποτα. Test: 10 datagrams των 300 ms στην ουρά, `/metrics` < 0,5 s
(πριν: αποτυγχάνει).
**Πρόβλημα 2:** στη δοκιμή «ο προορισμός πεθαίνει στο FORWARD» το `docker kill fog-b` (με netem delay ενεργό)
κράτησε ~6 λεπτά· στο μεταξύ ο fog-a δεν έγραψε **καμία** γραμμή (τα logs πάνε στο stdout μέσω του Docker daemon,
το pipe γέμισε και η διεργασία μπλόκαρε). Πριν από αυτό οι αισθητήρες είχαν ήδη κάνει failover ::11 → ::12 → ::10.
**Απόφαση 2:** για «θάνατο» κόμβου στα πειράματα, `DEATH=silence` (netem loss 100% στην έξοδο του κόμβου, μέσα στο
container) αντί για `docker kill`. Το `docker kill` μένει διαθέσιμο, αλλά τα αποτελέσματά του δεν χρησιμοποιούνται.
**Εναλλακτικές:** logs σε αρχείο αντί για stdout (αλλάζει τον runner και όλα τα σενάρια)· το κόστος σε άλλη
διεργασία (περισσότερος κώδικας, ίδιο αποτέλεσμα).

### #D25 · 2026-12-05 · B1: τυχαία αναμονή πριν το CONNECT μετά από GWINFO
**Πρόβλημα:** στο πιλοτικό B1 με 50 κόμβους (CPU stress στο fog-a, `pilot-n50/m4-b1-n50`) ο controller έκανε
`/redirect` και οι 43 από τους 50 αισθητήρες έστειλαν CONNECT στο fog-b μέσα σε ~3 s. Το fog-b απάντησε σε όλα με
CONNACK, αλλά πολλά χάθηκαν μέσα στο mesh (π.χ. n7: 3 CONNECT, 3 CONNACK, κανένα δεν έφτασε). Μετά από 3 αποτυχίες
ο αισθητήρας κάνει failover (::11 → ::12 που δεν υπάρχει → ::10 που τον ξαναστέλνει στο ::11) και ο κύκλος
επαναλαμβάνεται: 118 failovers, 389 PUBLISH αντί για ~1470, PDR 87,7%, κενό έως 19 s. Το P με 50 κόμβους: PDR
100%, 0 failovers. Χωρίς jitter, το B1 χάνει από καταιγίδα επανασυνδέσεων που μια λογική υλοποίηση θα απέφευγε,
οπότε η σύγκριση θα ήταν άδικη.
**Απόφαση:** στο B1 (`FULL_RECONNECT=1`) ο αισθητήρας περιμένει τυχαία 0..`RECONNECT_JITTER` (5 s) πριν από το
CONNECT που ακολουθεί ένα GWINFO (όπως η τυχαία καθυστέρηση του MQTT-SN πριν από SEARCHGW). Αν έρθει νέο GWINFO
στην αναμονή, αλλάζει broker και συνεχίζει. Το MIG δεν αλλάζει. Το πιλοτικό run χωρίς jitter μένει στα
αποτελέσματα ως εύρημα.
**Εναλλακτικές:** πιο αργό pacing των GWINFO στο fog-a (ντετερμινιστικό, θα έπρεπε να αλλάξει και στο MIG)·
exponential backoff αντί για failover (σβήνει την καταιγίδα αλλά δεν την αποτρέπει, ιδέα για βελτίωση).

### #D26 · 2026-12-12 · Αισθητήρες σε emulated Zolertia Z1 (ο border router μένει Cooja mote)
**Πρόβλημα:** με Cooja motes ο κώδικας τρέχει native στον host: δεν ελέγχεται αν χωράει σε πραγματικό κόμβο
(flash, RAM, στοίβα), ο χρόνος CPU είναι μηδενικός και το ράδιο είναι ιδανικό. Για πιο αξιόπιστα αποτελέσματα οι
αισθητήρες τρέχουν σε emulated motes (MSPSim, κύκλο προς κύκλο). Το Sky δεν χωρούσε (flash ~50,6 KB από ~49,1 KB),
ενώ το Z1 χωράει χωρίς αλλαγές: text 49,9 KB από 92 KB, data+bss 6,7 KB από 8 KB.
**Απόφαση:** `wsn/tools/gen_topology.py --platform z1` βγάζει την ίδια τοπολογία (ίδιο seed, ίδιες θέσεις) με
αισθητήρες Z1 (`wsn/sim/gen/z1-nN-sS.csc`). Ο border router μένει Cooja mote: το Contiki-NG δεν τον χτίζει για z1
(`PLATFORMS_EXCLUDE = z1`) και σε πραγματική εγκατάσταση το gateway είναι μεγαλύτερη συσκευή. Ο runner διαλέγει
πλατφόρμα με `PLATFORM=z1` (π.χ. `PLATFORM=z1 experiments/main_table.sh`, αποτελέσματα στο
`experiments/results/z1/<πίνακας>`), άρα τα σενάρια μένουν ίδια.
**Συνέπειες:**
- Ο Z1 περιμένει ACK μόνο 0,4 ms (`RTIMER_SECOND/2500`), ενώ ο Cooja BR απαντά με software ACK που αργεί: κανένα
  DAO δεν περνούσε, κανένας αισθητήρας δεν γινόταν ACTIVE. Στο `project-conf.h`, μόνο για z1:
  `CSMA_CONF_ACK_WAIT_TIME = RTIMER_SECOND/500` (2 ms, όπως στους Cooja motes).
- Διεύθυνση αισθητήρα N σε Z1: `fd00::c30c:0:0:N` (MAC από το platform/z1), όχι `fd00::20N:N:N:N` (SPEC §2). Η
  Python δεν εξαρτάται από αυτήν (οι brokers μαθαίνουν τη διεύθυνση από τα πακέτα), μόνο το
  `docker/check-network.sh`, που τη διαλέγει από το `$CSC`.
- Νέα γραμμή log `stack - used=.. reserved=..` κάθε 60 s (μόνο όπου το stack-check είναι ενεργό, δηλ. Z1).
  Smoke n10 (`z1-smoke-n10`): μέγιστο 504 από 1514 bytes, PDR 100%, RTT p95 234 ms (Cooja: ~230 ms),
  προσομοίωση στο ~98% του πραγματικού χρόνου.
- Η Energest δίνει πλέον πραγματικό χρόνο CPU (~1%) και ράδιο του CC2420.
**Εναλλακτικές:** Sky (δεν χωρά χωρίς να κοπούν FRAG και ND6, περιθώριο 0,3 KB)· border router σε Z1 (δεν
υποστηρίζεται από το Contiki-NG)· όλα σε Cooja motes (ό,τι είχαμε, λιγότερο ρεαλιστικό).

---

## Ανοιχτά [TBD] από τη SPEC v1
- [ ] Payload 12 bytes (§3.6) και publish interval
- [ ] Timeout και αριθμός retransmit για QoS 1 (§3.4)
- [ ] Παράθυρο διπλότυπων MsgId (§3.7)
- [x] Θύρα subscriber και τρόπος προώθησης από τον broker (§2, §3.8, #D7)
- [ ] Παράμετροι pre-copy και timeouts migration (§5.3, §5.4)
- [x] Μετρική φόρτου του controller: `cpu_pct` (§7, #D14)
- [ ] Διάρκεια run, χρόνος εκκίνησης φόρτου, δεύτερο sweep (§10)
