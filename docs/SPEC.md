# SPEC v1: MQTT-SN Broker Migration σε Fog (Θέμα 2)

> **Πηγή αλήθειας του project.** Ό,τι γράφεται εδώ υπερισχύει του κώδικα. Αλλαγές μόνο με
> συμφωνία και των δύο μελών και καταγραφή στο `docs/DECISIONS.md`.
> Όσα σημειώνονται με **[TBD]** δεν έχουν κλειδώσει ακόμα.

- Έκδοση: v1 (12/11/2026)
- Προδιαγραφή αναφοράς: MQTT-SN Protocol Specification v1.2 (OASIS/IBM)

---

## 1. Αρχιτεκτονική με μια ματιά

```
 Cooja (μέσα στο container "cooja")                Docker network "wsnfog" (fd01::/64)
 ┌───────────────────────────────┐                ┌───────────┐ ┌───────────┐ ┌───────────┐
 │ αισθητήρες (fd00::20N:N:N:N)  │                │ fog-a ::10│ │ fog-b ::11│ │ fog-c ::12│
 │        │ RPL / 6LoWPAN        │                │ broker    │ │ broker    │ │ broker    │
 │ border router (mote 1)        │                │ + agent   │ │ + agent   │ │ + agent   │
 └────────┬──────────────────────┘                └─────┬─────┘ └─────┬─────┘ └─────┬─────┘
          │ SLIP → Serial Socket :60001                 │             │             │
     tunslip6 → tun0 (fd00::1)                    ┌─────┴─────┐ ┌─────┴─────┐ ┌─────┴─────┐
     eth0 fd01::2 (forwarding=1) ─────────────────│controller │ │ loadgen   │ │subscriber │
                                                  │   ::20    │ │   ::21    │ │   ::30    │
                                                  └───────────┘ └───────────┘ └───────────┘
```

- Ο αισθητήρας είναι MQTT-SN client (C, Contiki-NG) και μιλά UDP με τον broker σε `[fd01::1X]:1884`.
- Κάθε Fog Node τρέχει **broker** (Python) και **agent** (metrics + εντολές migration).
- Ο **controller** διαβάζει metrics και αποφασίζει πότε και πού γίνεται migration.
- Ο **subscriber** είναι ο «cloud» καταναλωτής: λαμβάνει όλα τα δεδομένα και τα γράφει σε log.

---

## 2. Σχέδιο διευθύνσεων (κλειδωμένο, δεν αλλάζει)

| Στοιχείο | Διεύθυνση | Θύρες / σημειώσεις |
|---|---|---|
| WSN prefix | `fd00::/64` | Από tunslip6 |
| Border router (mote 1) | `fd00::201:1:1:1` | Ο mote N έχει `fd00::20N:N:N:N` (hex) |
| Αισθητήρας Z1 (mote N) | `fd00::c30c:0:0:N` | Μόνο με `PLATFORM=z1` (#D26): MAC `c1:0c:00:00:00:00:00:N` από το platform/z1. Ο BR μένει Cooja mote |
| tun0 στο cooja | `fd00::1` | tunslip6 `-v1 -a 127.0.0.1 fd00::1/64` (#D8) · pacing 1 πακέτο / 20 ms προς το WSN (#D12) |
| Docker network `wsnfog` | `fd01::/64` | user-defined bridge, `enable_ipv6: true` |
| cooja (eth0) | `fd01::2` | Router προς `fd00::/64` |
| fog-a / fog-b / fog-c | `fd01::10` / `::11` / `::12` | UDP 1884 MQTT-SN · TCP 7000 migration · TCP 8000 metrics/εντολές |
| controller | `fd01::20` | |
| loadgen | `fd01::21` | |
| subscriber | `fd01::30` | UDP 1885 (προώθηση δεδομένων από brokers, JSON, βλ. §3.8) |

Routes: κάθε container που μιλά με αισθητήρες έχει `ip -6 route add fd00::/64 via fd01::2`.

GwId (MQTT-SN Gateway ID): fog-a = 1, fog-b = 2, fog-c = 3.

---

## 3. MQTT-SN: μηνύματα που υποστηρίζουμε

### 3.1 Γενικά
- Μεταφορά: UDP/IPv6, θύρα **1884** στον broker. Ο client χρησιμοποιεί σταθερή τοπική θύρα **1884**.
- Όλα τα πεδία πολλών bytes είναι **big-endian** (network order).
- Header: `Length (1B) | MsgType (1B)`. Αν `Length` = `0x01`, ακολουθούν 2 bytes μήκους
  (3B header). Στο project **δεν** στέλνουμε μηνύματα > 255 bytes, άρα πάντα 1B Length.
  Ο broker απορρίπτει μηνύματα με 3B header (log `event=drop reason=long_header`).
- `Length` = συνολικό μήκος μηνύματος **μαζί** με το header.

### 3.2 Τύποι μηνυμάτων (υποσύνολο)

| MsgType | Όνομα | Κατεύθυνση | Στο scope |
|---|---|---|---|
| 0x00 | ADVERTISE | broker → client (**unicast**) | ✅ |
| 0x01 | SEARCHGW | client → broadcast | ❌ (δεν περνά το BR, βλ. §3.5) |
| 0x02 | GWINFO | broker → client (**unicast**) | ✅ |
| 0x04 | CONNECT | client → broker | ✅ |
| 0x05 | CONNACK | broker → client | ✅ |
| 0x0A | REGISTER | client → broker | ✅ |
| 0x0B | REGACK | broker → client | ✅ |
| 0x0C | PUBLISH | client → broker | ✅ (QoS 0/1) |
| 0x0D | PUBACK | broker → client | ✅ |
| 0x16 | PINGREQ | client → broker | ✅ |
| 0x17 | PINGRESP | broker → client | ✅ |
| 0x18 | DISCONNECT | αμφίδρομα | ✅ (χωρίς Duration, όχι sleeping) |
| 0x12/0x13 | SUBSCRIBE/SUBACK | | ❌ (εκτός scope) |
| 0x0E/0x0F/0x10 | PUBCOMP/PUBREC/PUBREL | | ❌ (QoS 2 εκτός scope) |
| 0x06–0x09, 0x1A–0x1D | WILL* | | ❌ |

### 3.3 Flags (1 byte)

| bit | 7 | 6–5 | 4 | 3 | 2 | 1–0 |
|---|---|---|---|---|---|---|
| πεδίο | DUP | QoS | Retain | Will | CleanSession | TopicIdType |

- QoS: `00` = 0, `01` = 1 (μόνο αυτά).
- TopicIdType: `00` = normal topic ID (μόνο αυτό χρησιμοποιούμε).
- Retain = 0, Will = 0 πάντα. CleanSession = 1 στο πρώτο CONNECT.

### 3.4 Μορφή ανά μήνυμα (byte-by-byte)

**ADVERTISE** (5B): `05 | 00 | GwId(1) | Duration(2)`
- Duration = δευτερόλεπτα μέχρι το επόμενο ADVERTISE. Εδώ σημαίνει «αυτός είναι πλέον ο broker σου».

**GWINFO** (3 + n): `Len | 02 | GwId(1) | GwAdd(n)`
- Επέκταση του project: ο broker στέλνει **GwAdd = 16 bytes IPv6** του νέου broker (n = 16 → Len = 19).
  Η προδιαγραφή ορίζει GwAdd μόνο όταν το στέλνει client. Η χρήση του για ανακατεύθυνση είναι
  δική μας σχεδιαστική επιλογή (βλ. DECISIONS #D3).

**CONNECT** (6 + n): `Len | 04 | Flags(1) | ProtocolId(1)=0x01 | Duration(2) | ClientId(n)`
- Duration = keep-alive σε δευτερόλεπτα. Default **60 s**.
- ClientId: `n<NodeID>`, π.χ. `n2`, `n17` (1–23 bytes).

**CONNACK** (3B): `03 | 05 | ReturnCode(1)`

**REGISTER** (6 + n): `Len | 0A | TopicId(2) | MsgId(2) | TopicName(n)`
- Από client: TopicId = `0x0000`.
- TopicName: `wsn/<NodeID>/data`.

**REGACK** (7B): `07 | 0B | TopicId(2) | MsgId(2) | ReturnCode(1)`

**PUBLISH** (7 + n): `Len | 0C | Flags(1) | TopicId(2) | MsgId(2) | Data(n)`
- QoS 0: MsgId = `0x0000`.
- QoS 1: MsgId 1..65535 ανά client, κυκλικά, χωρίς το 0.
- Retransmit (QoS 1): DUP = 1, ίδιο MsgId, timeout **[TBD: 2 s]**, έως **[TBD: 3]** προσπάθειες.

**PUBACK** (7B): `07 | 0D | TopicId(2) | MsgId(2) | ReturnCode(1)`

**PINGREQ** (2B): `02 | 16` (χωρίς ClientId)

**PINGRESP** (2B): `02 | 17`

**DISCONNECT** (2B): `02 | 18`

**ReturnCode**: `0x00` Accepted · `0x01` Rejected: congestion · `0x02` Rejected: invalid topic ID · `0x03` Rejected: not supported

### 3.5 Gateway discovery και ανακατεύθυνση
- **Δεν** χρησιμοποιούμε SEARCHGW/ADVERTISE με multicast/broadcast, γιατί δεν περνούν τον border router.
- Αρχικός broker: σταθερός στο `wsn/sensor/project-conf.h` (`BROKER_ADDR = fd01::10`).
- Κάθε client κρατά λίστα γνωστών brokers (`KNOWN_BROKERS` = `fd01::10`, `fd01::11`, `fd01::12`).
  GWINFO/ADVERTISE γίνεται δεκτό **μόνο** αν ο αποστολέας και η νέα διεύθυνση είναι στη λίστα·
  αλλιώς drop (`unknown_broker`).
- **Ανακατεύθυνση μετά από migration:** ο νέος broker στέλνει **unicast GWINFO** (με GwAdd) σε κάθε
  migrated client (#D11):
  - απέχει 50 ms ανάμεσα σε διαφορετικούς clients (για να μη γεμίσει το WSN),
  - ξαναστέλνει στον ίδιο client κάθε **2 s**, έως **5 φορές**, μέχρι να λάβει το πρώτο του μήνυμα
    (log `announce_ok`)· μετά τις 5 αποτυχίες log `announce_fail`.
- Ο client, όταν δεχτεί GWINFO (MIG mode):
  1. αλλάζει τη διεύθυνση broker,
  2. **δεν** ξαναστέλνει CONNECT/REGISTER (η session και τα TopicId μεταφέρθηκαν),
  3. ξαναστέλνει αμέσως στον νέο broker ό,τι εκκρεμεί (QoS1 PUBLISH χωρίς PUBACK με DUP = 1),
     με νέο μετρητή προσπαθειών.
- Σε B1 mode (`FULL_RECONNECT=1`): μετά από GWINFO κάνει πλήρες CONNECT + REGISTER στον νέο
  broker· το εκκρεμές PUBLISH χάνεται (`pub_fail reason=redirect`).
- **Failover (και στα δύο modes):** αν ένα exchange (CONNECT, REGISTER, PUBLISH QoS1, PINGREQ) δεν
  πάρει **καμία** απάντηση μετά από όλες τις προσπάθειες (`no_reply`), ο broker θεωρείται νεκρός:
  ο client πηγαίνει στον επόμενο της λίστας (κυκλικά `::10 → ::11 → ::12 → ::10`), log `failover`,
  και κάνει CONNECT + REGISTER εκεί **χωρίς** αναμονή. Αρνητική απάντηση = ο broker ζει: μένει,
  αναμονή `RETRY_BACKOFF`. Μόνο μετά από πλήρη κύκλο χωρίς καμία απάντηση (πιθανό πρόβλημα στο WSN)
  περιμένει `RETRY_BACKOFF`. Με QoS0 στο ACTIVE δεν έρχεται ποτέ απάντηση, οπότε ο client στέλνει
  και PINGREQ κάθε `KEEPALIVE_S` (μετά από ένα PUBLISH) για να καταλάβει νεκρό broker.

### 3.6 Payload δεδομένων (Data του PUBLISH)
Δυαδικό, 12 bytes, big-endian **[TBD: επιβεβαίωση]**:

| offset | μέγεθος | πεδίο | σημασία |
|---|---|---|---|
| 0 | 2 | node_id | Cooja mote ID |
| 2 | 4 | seq | αύξων αριθμός μετρήσεων (από 1) |
| 6 | 4 | ts_ms | χρόνος προσομοίωσης κατά την αποστολή (ms, mod 2^32) |
| 10 | 2 | value | ψευδο-μέτρηση (π.χ. θερμοκρασία × 100), **signed `int16`** (C: `int16_t`) |

Default publish interval: **[TBD: 10 s]**. Default QoS: 1 (ρύθμιση build `PUBLISH_QOS`, compose
`PUBLISH_QOS=0|1`). Το πρώτο PUBLISH φεύγει **αμέσως** μόλις ο client μπει σε ACTIVE (και μετά από κάθε
reconnect/failover) και μετά κάθε publish interval. Σε MIG redirect το πρόγραμμα αποστολών δεν αλλάζει.

### 3.7 Χρονικά όρια broker
- Keep-alive: ο broker θεωρεί τον client νεκρό μετά από `1.5 × Duration` χωρίς κανένα μήνυμα.
- Διπλότυπα QoS 1: ο broker κρατά ανά client το τελευταίο **[TBD: 16]** MsgId. Σε διπλότυπο
  ξαναστέλνει PUBACK χωρίς να προωθήσει ξανά.

### 3.8 Προώθηση broker → subscriber
Κάθε PUBLISH που δέχεται ο broker προωθείται στον subscriber `[fd01::30]:1885` ως **ένα UDP
datagram με ένα JSON object** (UTF-8, χωρίς newline):

```json
{"via": "fog-a", "client": "n2", "topic": "wsn/2/data", "data_hex": "0002000000050001d4c007dd"}
```

| Πεδίο | Τι είναι |
|---|---|
| `via` | ποιος broker προώθησε (hostname: `fog-a`, `fog-b`, `fog-c`). Δείχνει την αλλαγή broker στο migration |
| `client` | ClientId του αποστολέα (`n<NodeID>`) |
| `topic` | όνομα topic (όχι TopicId, γιατί τα TopicId είναι εσωτερικά του broker) |
| `data_hex` | τα bytes του Data του PUBLISH σε hex (για αισθητήρες: το payload 12 bytes του §3.6) |

Ο subscriber αποκωδικοποιεί το `data_hex` με τη μορφή του §3.6 και γράφει `recv node= seq= via=` (§8).
Βλ. DECISIONS #D7.

---

## 4. Μοντέλο κατάστασης του broker

Η κατάσταση είναι **ανά client**, γιατί στο MQTT-SN τα TopicId είναι ανά client session.
Το migration μεταφέρει ένα σύνολο clients (default: όλους) μαζί με όλη την κατάστασή τους.

```json
{
  "version": 42,
  "gw_id": 1,
  "next_topic_id": 7,
  "topics": { "wsn/2/data": 1, "wsn/3/data": 2 },
  "clients": {
    "n2": {
      "addr": "fd00::202:2:2:2",
      "port": 1884,
      "keepalive": 60,
      "last_seen_ms": 1731400000000,
      "state": "ACTIVE",
      "topics": { "1": "wsn/2/data" },
      "recent_msgids": [101, 102, 103],
      "inflight_out": [],
      "stats": { "rx": 120, "tx": 118 }
    }
  },
  "outbound_queue": [
    { "seq": 9001, "topic": "wsn/2/data", "client": "n2", "data_hex": "0002000000650000..." }
  ]
}
```

- `topics`: global αντιστοίχιση όνομα → TopicId. Ίδιο όνομα δίνει ίδιο ID για όλους τους clients.
- `state`: `ACTIVE` | `LOST` (keep-alive timeout) | `MIGRATING` | `MIGRATED`.
- `version`: αυξάνεται με **κάθε** αλλαγή κατάστασης. Βάση για το DELTA.
- `outbound_queue`: μηνύματα που δεν έχουν παραδοθεί ακόμα στον subscriber.
- Σειριοποίηση: JSON (UTF-8). Το `export()` και το `import()` είναι αντίστροφα και ελέγχονται με test
  (`import(export(s)) == s`).

---

## 5. Πρωτόκολλο migration (fog ↔ fog, TCP 7000)

### 5.1 Πλαισίωση
`Length (4B, big-endian) | JSON (UTF-8)`. Κάθε μήνυμα έχει τα πεδία `type`, `mig_id` (UUID) και `ts_ms`.

### 5.2 Ποιος ξεκινά
1. Ο **controller** στέλνει στον agent της πηγής: `POST http://[src]:8000/migrate`
   με σώμα `{"mig_id", "dst": "fd01::11", "clients": ["n2", ...] | "all"}`.
2. Η πηγή ανοίγει TCP προς `[dst]:7000` και τρέχει τη σειρά του §5.3.

### 5.3 Σειρά μηνυμάτων

```
 πηγή (A)                                  προορισμός (B)
   │── PREPARE {clients, gw_id_src} ──────────▶│  ελέγχει χωρητικότητα
   │◀───────────── PREPARE_ACK {ok} ───────────│
   │── SNAPSHOT {version=v0, state} ──────────▶│  import (shadow, ανενεργό)
   │◀───────────── ACK {version=v0} ───────────│
   │── DELTA {from=v0, to=v1, ops} ───────────▶│  pre-copy: επαναλαμβάνεται όσο
   │◀───────────── ACK {version=v1} ───────────│  το delta > όριο και γύροι < K
   │── FREEZE ────────────────────────────────▶│  A σταματά να επεξεργάζεται,
   │── DELTA {from=vk, to=vf, ops} (τελικό) ──▶│  βάζει τα εισερχόμενα σε buffer
   │◀───────────── ACK {version=vf} ───────────│
   │── ACTIVATE ──────────────────────────────▶│  B αναλαμβάνει, στέλνει unicast
   │◀───────────── ACTIVATE_ACK ───────────────│  GWINFO σε κάθε client
   │   A προωθεί σε B ό,τι φτάνει ακόμα (FORWARD, έως Tfwd)
   │── RELEASE ───────────────────────────────▶│  A σβήνει την κατάσταση των clients
```

| Μήνυμα | Πεδία |
|---|---|
| PREPARE | `clients`, `gw_id_src`, `est_size_bytes` |
| PREPARE_ACK | `ok` (bool), `reason` |
| SNAPSHOT | `version`, `state` (§4, μόνο οι επιλεγμένοι clients) |
| DELTA | `from_version`, `to_version`, `ops`: λίστα `{op: set|del, path, value}` |
| ACK | `version` |
| FREEZE | — |
| ACTIVATE | `final_version` |
| ACTIVATE_ACK | — |
| FORWARD | `src_addr`, `src_port`, `payload_hex` (UDP datagram που έφτασε στον A μετά το ACTIVATE) |
| RELEASE | — |
| ABORT | `reason`, `phase` |

Παράμετροι **[TBD]**: όριο delta για FREEZE = 20 ops, μέγιστοι γύροι pre-copy K = 5, Tfwd = 2 × keepalive.

Λεπτομέρειες (#D17):
- `ops` του DELTA: ένα op ανά μέρος της κατάστασης που άλλαξε, με **ολόκληρη** τη νέα τιμή:
  `{op: set, path: "clients/n2", value: {session}}`, `{op: del, path: "clients/n2"}`,
  `{op: set, path: "topics" | "next_topic_id", value}`. Το `version` δεν μπαίνει στα ops· το παίρνει
  ο προορισμός από το `to_version`.
- Γύροι pre-copy: ο πρώτος DELTA στέλνεται πάντα. Αν είχε ≤ 20 ops, η πηγή είναι έτοιμη για FREEZE·
  αλλιώς νέος γύρος, έως K = 5.
- `"clients": "all"` = οι clients της πηγής σε κατάσταση ACTIVE τη στιγμή του `/migrate`.
- Ο προορισμός απαντά `PREPARE_ACK ok=false` μόνο με `reason=busy` (τρέχει ήδη άλλο migration) ή
  `reason=client_exists` (έχει ήδη ACTIVE session για κάποιον από τους clients). Έλεγχο φόρτου δεν
  κάνει· αυτό είναι δουλειά του controller (§7).
- Ο προορισμός πετά τη shadow κατάσταση αν κλείσει η σύνδεση ή δεν έρθει μήνυμα για 30 s πριν από το
  ACTIVATE.
- FREEZE (#D19): ο broker της πηγής δεν επεξεργάζεται πια τα datagrams των migrated clients· τα κρατά
  με τη σειρά άφιξης. Οι υπόλοιποι clients εξυπηρετούνται κανονικά. Στο FREEZE ο προορισμός δεν απαντά.
- ACTIVATE: ο προορισμός **προσθέτει** τους clients στη δική του κατάσταση (merge, όχι αντικατάσταση).
  Κάθε client κρατά τα δικά του TopicId (δεν χρειάζεται νέο REGISTER), τα ονόματα topics που λείπουν
  προστίθενται, το `next_topic_id` γίνεται το μεγαλύτερο από τα δύο και όλοι παίρνουν νέο παράθυρο
  keep-alive. Μετά στέλνει unicast GWINFO (§3.5) σε όλους.
- FORWARD: πρώτα τα datagrams που κρατήθηκαν, μετά όσα φτάνουν ακόμα. Ο προορισμός τα επεξεργάζεται
  σαν να ήρθαν από τον αισθητήρα και απαντά ο ίδιος, απευθείας μέσω UDP. Το FORWARD τελειώνει όταν
  κανένας migrated client δεν έχει στείλει στην πηγή για **15 s** (`FWD_QUIET_S`, όλοι άλλαξαν broker)
  ή το αργότερο στα Tfwd = 2 × keepalive (`TFWD_S`).
- Σφάλμα πριν από το ACTIVATE_ACK: η πηγή επεξεργάζεται τα datagrams που κράτησε, με τη σειρά (rollback).
  Σφάλμα μετά: η πηγή κάνει RELEASE των clients τοπικά (`mig_done forward_end=error`).

### 5.4 Rollback
- Οποιαδήποτε αποτυχία (timeout **[TBD: 3 s]** ανά απάντηση, `ok=false`, κομμένη σύνδεση) **πριν**
  από το ACTIVATE_ACK σημαίνει: η πηγή στέλνει ABORT, κάνει unfreeze και αδειάζει το buffer.
  Ο προορισμός πετά την shadow κατάσταση.
- Μετά το ACTIVATE_ACK δεν γίνεται rollback. Μια αποτυχία εκεί λύνεται με νέο migration.

### 5.5 Καταστάσεις
- Πηγή: `SERVING → PREPARING → PRECOPY → FROZEN → FORWARDING → SERVING` (χωρίς τους migrated clients).
- Προορισμός: `IDLE → SHADOW → ACTIVE`.
- Από οποιαδήποτε κατάσταση πριν το ACTIVE, ένα ABORT επιστρέφει στην αρχική.

---

## 6. Agent: metrics και εντολές (HTTP, TCP 8000)

Ο agent τρέχει μέσα στη διεργασία του broker (ίδιο asyncio loop, `fog/agent.py`), HTTP/1.1 με JSON.

| Endpoint | Μέθοδος | Απάντηση |
|---|---|---|
| `/metrics` | GET | `{"cpu_pct", "mem_mb", "clients", "queue_len", "rx_rate", "proc_latency_ms_p50", "proc_latency_ms_p95", "state"}` + `busy_pct`, `processed`, `dropped`, `clients_total`, `queue_max`, `proc_cost_ms`, `cpu_limit_cores`, `node`, `ts_ms`, `version` |
| `/config` | GET / POST | `{"proc_cost_ms": x}`: τεχνητό κόστος ανά datagram (0–1000 ms, #D13) |
| `/migrate` | POST | βλ. §5.2 · επιστρέφει `{"accepted": bool, "reason", "mig_id"}`· `reason` = `ok` \| `busy` \| `no_clients` \| `unknown_clients` (400 για λάθος σώμα) |
| `/redirect` | POST | B1 (#D22): `{"dst", "dst_gw_id", "clients": [...] \| "all"}` → unicast GWINFO προς `dst` σε κάθε client, **χωρίς** μεταφορά κατάστασης· οι sessions σβήνονται από την πηγή. Επιστρέφει `{"accepted", "reason", "clients"}` με τα ίδια `reason` όπως το `/migrate` (`busy` = τρέχει migration) |
| `/health` | GET | `200 {"ok": true}` |

Ορισμοί (#D13):
- `cpu_pct`: CPU του **container** (cgroup v2 `cpu.stat`) στο τελευταίο δευτερόλεπτο, % του ορίου
  `cpus` του compose (fog: 1.0 core). Μετρά και φόρτο άλλων διεργασιών του container (π.χ. stress).
- `busy_pct`: % του τελευταίου δευτερολέπτου που ο worker του broker επεξεργαζόταν datagrams.
- `mem_mb`: cgroup `memory.current`.
- `clients`: sessions σε ACTIVE που δεν είναι frozen για migration (#D21)· `clients_total` = όλα τα sessions (μαζί με LOST και frozen).
- `queue_len`: datagrams που περιμένουν τον worker (όριο `QUEUE_MAX` = 1000· πάνω από αυτό drop
  `reason=queue_full`, μετρά στο `dropped`).
- `rx_rate`: datagrams/s στα τελευταία 5 s.
- `proc_latency_ms_p50/p95`: λήψη datagram → αποστολή απαντήσεων, **μαζί** με την αναμονή στην ουρά,
  στα τελευταία 5 s.
- Οι τιμές CPU/busy ανανεώνονται μία φορά το δευτερόλεπτο από τον ticker του broker, άρα δεν
  εξαρτώνται από το πόσο συχνά ρωτά ο controller.

## 7. Controller

`controller/controller.py`, container `controller` (`fd01::20`). Ρυθμίσεις με env (#D14).

- Δειγματοληψία `/metrics` όλων των fog nodes κάθε **1 s** (σταθερό πλέγμα χρόνου, παράλληλα,
  timeout 0,8 s ανά node).
- Μετρική φόρτου: **`cpu_pct`** (`LOAD_METRIC`, εναλλακτικά `busy_pct` ή `proc_latency_ms_p95`, #D14).
- Παράθυρο (#D23): κάθε node κρατά τα τελευταία **`AVG_WINDOW = 10`** δείγματα φόρτου και `busy_pct`
  (10 s ≥ ένα publish interval). Οι αισθητήρες στέλνουν σε ριπές, οπότε ένα δείγμα του 1 s μπορεί να
  είναι 0 ή 100 ενώ ο πραγματικός φόρτος είναι ενδιάμεσα· όπου μετρά το «πόσο» χρησιμοποιείται ο μέσος
  όρος του παραθύρου.
- Υπερφόρτωση: φόρτος > **HIGH = 70** για **N = 3** συνεχόμενα δείγματα (γρήγορη αντίδραση σε
  σκαλοπάτι, π.χ. CPU stress) **ή** μέσος όρος γεμάτου παραθύρου > HIGH (φόρτος σε ριπές· μόνο αν
  `AVG_WINDOW ≥ N`, άρα `AVG_WINDOW=1` = ο κανόνας πριν από το #D23). Ένα δείγμα που λείπει (agent
  δεν απαντά) μηδενίζει τη μέτρηση και αδειάζει το παράθυρο.
- Πηγή: ο υπερφορτωμένος node με τον μεγαλύτερο μέσο φόρτο που έχει ACTIVE clients· αν το παράθυρό
  του δεν είναι ακόμα γεμάτο: log `warmup`, αναμονή.
- Προορισμός: ο node (που απάντησε σε αυτόν τον γύρο, με γεμάτο παράθυρο) με τον μικρότερο μέσο
  φόρτο, μόνο αν < **LOW = 40**.
- Έλεγχος κέρδους (#D23, `GAIN_CHECK=1`): οι clients φέρνουν μαζί τους τη δουλειά τους, δηλαδή το
  μέσο `busy_pct` της πηγής. Αν `μέσος φόρτος προορισμού + μέσο busy_pct πηγής ≥ HIGH`, η μετακίνηση
  απλώς μεταφέρει την υπερφόρτωση (ping-pong): log `no_gain`, καμία ενέργεια.
- Μετά από απόφαση: **cooldown 30 s** για όλους τους nodes και μηδενισμός όλων των μετρήσεων και
  των παραθύρων, ώστε να μη γίνεται ping-pong (το cooldown ≥ AVG_WINDOW, άρα τα παράθυρα
  ξαναγεμίζουν με δείγματα μετά τη μετακίνηση).
- Migration όλων των clients της πηγής (`"clients": "all"`)· μερικό migration [TBD μετά το M4].
- Modes (`CTRL_MODE`): `B0` = μόνο καταγραφή (`decide ... action=none`), `B1` = `POST /redirect` στον
  agent της πηγής (#D22, οι αισθητήρες με `FULL_RECONNECT=1` κάνουν CONNECT + REGISTER στον νέο broker),
  `MIG` = `POST /migrate` στον agent της πηγής (§5.2).
- Nodes: `NODES` = `fog-a=fd01::10,fog-b=fd01::11[,fog-c=fd01::12]`· το GwId κάθε node = η θέση του στη
  λίστα (όπως §2). Ο fog-c σηκώνεται μόνο με `COMPOSE_PROFILES=fog-c`.

---

## 8. Μορφή logs (όλα τα components)

Μία γραμμή ανά γεγονός, πεδία χωρισμένα με κενό:

```
<ts_ms> <component> <node> <event> <seq> key=value key=value ...
```

- `ts_ms`: Unix wall-clock σε ms στα containers. Στους αισθητήρες, χρόνος προσομοίωσης σε ms.
- `component`: `sensor` | `broker` | `agent` | `controller` | `subscriber` | `loadgen` | `runner`
- `node`: `n2`, `fog-a`, `ctrl`, ...
- `seq`: ο αριθμός μέτρησης του §3.6 ή `-` όταν δεν αντιστοιχεί
- Τιμές χωρίς κενά. Αν χρειάζονται κενά, μπαίνουν σε `"..."`.

Ελάχιστα γεγονότα:

| component | events |
|---|---|
| sensor | `connect`, `connack`, `register`, `regack`, `pub`, `puback rtt_ms=`, `retx`, `pub_fail`, `gwinfo gw=`, `failover from= to= reason=`, `pingreq`, `pingresp rtt_ms=`, `energest cpu= lpm= tx= rx=`, `stats msg_tx= msg_rx= bytes_tx= bytes_rx= ip_sent= ip_recv= ip_fwd=`, `stack used= reserved=` (μόνο Z1) |
| broker | `rx type=`, `tx type=`, `dup`, `drop reason=`, `client_lost`, `fwd`· B1: `redirect gw_addr= gw_id= clients=`, `redirect_again client= gw_addr=`· migration: `freeze clients=`, `unfreeze held=`, `release clients=`, `state_adopt version= clients=` |
| agent | `mig_start mig_id= dst= clients=`, `mig_phase mig_id= phase=` (πηγή: `preparing`, `precopy`, `snapshot version= clients= size_bytes=`, `delta round= ops= version= size_bytes=`, `precopy_done rounds= last_ops= version= size_bytes= sent_bytes= duration_ms=`, `frozen`, `activated final_ops= downtime_ms= held=`, `forwarding`· προορισμός: `shadow clients= src_gw= est_size_bytes=`, `frozen`, `active clients=`, `release clients=`, `closed reason=`), `mig_done mig_id= downtime_ms= size_bytes= clients= rounds= final_ops= forwarded= forward_ms= forward_end=quiet\|tfwd\|error duration_ms=`, `mig_abort mig_id= reason= phase=` |
| controller | `sample node= load= over= load_avg= busy_avg=` (+ τα πεδία του `/metrics`), `decide src= dst= load= load_avg= dst_load= busy= predicted= mig_id= action=` (`load` = τελευταίο δείγμα, τα υπόλοιπα = μέσοι όροι του παραθύρου, #D23), `cooldown src=`, `no_target src=`, `no_clients src=`, `warmup src= samples= window=`, `no_gain src= dst= load= load_avg= dst_load= busy= predicted=`, `migrate_req src= dst= mig_id= status= accepted=`, `redirect_req src= dst= status= accepted= clients=` |
| subscriber | `recv node= seq= via=` |
| loadgen | `ol_start clients= rate= qos= duration_s=`, `ol_connect ok= failed=`, `ol_tick sent= acked= lost= pending= rtt_p50_ms= rtt_p95_ms=` (ανά δευτερόλεπτο, τιμές της περιόδου), `ol_done sent= acked= lost= rtt_p50_ms= rtt_p95_ms=` (node `ol`)· `stress_start load= duration_s=`, `stress_stop` (node `stress`)· ψευδο-clients κατάστασης (`loadgen/stateload.py`, node `sl`): `sl_start clients= topics= keepalive= ping_s=`, `sl_ready ok= failed= topics= ms=`, `sl_tick pings= pingresp= gwinfo= on=<addr>:<πλήθος>,...` (αθροιστικά), `sl_done` (ίδια πεδία)· ο ψεύτικος αισθητήρας γράφει τα ίδια events με τον `sensor` |
| runner | node `run`: `run_start name= sensors= load=`, `sync sim_ms= wall_ms=`, `load_start load=`, `run_end ok=`· όλα με `sim_us=` (`experiments/run.sh`, #D18) |
| runner (migration) | node `mig`: `p0_baseline duration_s=`, `migrate src= dst=`, `end` με `sim_us=` (`experiments/mig_once.sh`, #D19)· ειδικές περιπτώσεις (`experiments/mig_special.sh`): `kill_dst after_s=`, `blackhole duration_s=`, `route_back` |
| runner (state sweep) | node `sweep`: `point n= clients= topics= src= dst=`, `ready n= ok= failed=`, `migrate n= src= dst=`, `mig_done n= mig_id=`, `cleared n=`, `point_fail n= reason=`, `end points=` με `sim_us=` (`experiments/state_sweep.sh`, πίνακας: `analysis/state_sweep.py`) |
| runner (M3) | `p0_baseline`, `p1_load`, `p2_overload`, `p3_recovery`, `end` με `sim_us=` (χρόνος Cooja τη στιγμή της φάσης, για χωρισμό των logs ανά φάση· `experiments/m3_b0.sh`, #D15) |

Τα `energest` και `stats` γράφονται κάθε `STATS_INTERVAL` (60 s) με **αθροιστικές τιμές από την εκκίνηση**: χρόνοι σε ms, `msg_*`/`bytes_*` = datagrams MQTT-SN του client, `ip_*` = πακέτα IPv6 (`uip_stat`, `ip_fwd` = προωθημένα για άλλους κόμβους). Στα Cooja motes το CPU είναι πάντα ενεργό (`lpm=0`) και ο ασύρματος (CSMA) ακούει συνεχώς, οπότε για την ενέργεια συγκρίνουμε `tx` και τους μετρητές. Στους Z1 (#D26) οι χρόνοι είναι του εξομοιωμένου MSP430 και CC2420: το `cpu` είναι ο πραγματικός χρόνος επεξεργασίας και το `lpm` ο ύπνος του επεξεργαστή, ενώ ο ασύρματος εξακολουθεί να ακούει συνεχώς (CSMA χωρίς duty cycling). Το `stack` (κάθε `STATS_INTERVAL`, μόνο όπου είναι ενεργό το stack-check του Contiki-NG, δηλ. Z1): `used` = μέγιστη στοίβα από την εκκίνηση, `reserved` = μνήμη που μένει για στοίβα, σε bytes.

Ο συγχρονισμός ρολογιών γίνεται μέσω του `runner sync` (γεγονός στην αρχή κάθε run, που τυπώνει μαζί sim και wall time).

---

## 9. Μετρικές αξιολόγησης

| Μετρική | Ορισμός | Πηγή |
|---|---|---|
| **PDR** | μοναδικά (node, seq) στον subscriber / PUBLISH που έστειλαν οι αισθητήρες | sensor + subscriber |
| **RTT** (κύρια) | PUBLISH → PUBACK (QoS 1), μετρημένο στον αισθητήρα | sensor |
| One-way latency (δευτερεύουσα) | sensor ts → subscriber recv, με offset από `runner sync` | sensor + subscriber |
| **Downtime migration** | FREEZE → ACTIVATE_ACK, καθώς και τo μέγιστο κενό παραλαβών στον subscriber | agent + subscriber |
| Χρόνος migration | PREPARE → RELEASE, ως προς το μέγεθος κατάστασης | agent |
| Απώλειες κατά το migration | PUBLISH χωρίς PUBACK στο παράθυρο ±10 s | sensor |
| Ενέργεια | Energest (CPU, LPM, TX, RX) ανά κόμβο | sensor |
| CPU/RAM ανά fog | `/metrics` | controller log |

Υπολογισμός από τα logs (#D20, `analysis/parse_run.py`): μετρά μόνο ό,τι έστειλαν οι αισθητήρες μετά
το `run_start` του runner (μαζί με τις απαντήσεις τους, ακόμα κι αν έρθουν μετά το `run_end`). Για το
κενό στον subscriber: ανά αισθητήρα ο χρόνος από την τελευταία παραλαβή πριν από το `activated` της
πηγής μέχρι την πρώτη μετά· χωρίς επίδραση του migration ισούται με το publish interval (10 s). Στο B1 η
στιγμή της μετακίνησης είναι η γραμμή `redirect` της πηγής (στήλη `move_kind` = `mig` | `redirect`).

## 10. Πειράματα

- Συστήματα: **B0** (χωρίς αντίδραση), **B1** (client failover), **MIG** (live migration).
- Μεγέθη: 10 / 25 / 50 αισθητήρες × 3 επαναλήψεις.
- Sweeps: (α) μέγεθος κατάστασης → χρόνος migration, (β) publish interval ή ένταση φόρτου **[TBD]**.
- Σενάριο βάσης: όλοι οι αισθητήρες στο fog-a, φόρτος στο fog-a σε t = **[TBD: 120 s]**, διάρκεια run **[TBD: 10 λεπτά]**.
- Φόρτος (#D15): (α) stress CPU μέσα στο fog container (`loadgen/stress.py`), (β) open-loop ψευδο-clients με σταθερό ρυθμό R (`loadgen/openloop.py`, service `loadgen` fd01::21, χωρίς retransmit, PUBLISH χωρίς PUBACK σε 5 s = lost). M3: `proc_cost_ms=8` + R = 90/s (≈ 75% CPU), μετά + stress 0.5.
