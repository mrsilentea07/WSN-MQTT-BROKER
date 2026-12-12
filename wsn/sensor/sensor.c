/*
 * MQTT-SN sensor client (SPEC §3), state machine:
 *
 *   WAIT_NETWORK --(RPL route)--> CONNECTING --(CONNACK ok)--> REGISTERING --(REGACK ok)--> ACTIVE
 *        ^                             |                            |                         |
 *        +--- negative reply: RETRY_BACKOFF, same broker -----------+-------------------------+
 *        +--- no reply: failover to the next known broker (backoff only after a full cycle) -+
 *
 * WAIT_NETWORK replaces SEARCHGW: multicast does not cross the border router, the broker
 * address is configured (SPEC §3.5). Every request waits REPLY_TIMEOUT for its reply and
 * is sent up to REPLY_ATTEMPTS times. ACTIVE sends one PUBLISH (SPEC §3.6 payload) at once,
 * then every PUBLISH_INTERVAL; with QoS 1 it waits for PUBACK and retransmits with DUP=1 and the same
 * MsgId. The PUBLISHes keep the broker's keep-alive (1.5 x KEEPALIVE_S) alive, so ACTIVE
 * sends no PINGREQ with QoS 1 (with QoS 0 see Failover below). seq starts at 1 and is never reset, also not on reconnect (PDR).
 *
 * Redirect (SPEC §3.5): a unicast GWINFO (GwAdd = new broker) or ADVERTISE (new broker =
 * sender) from a known broker towards a known broker changes the broker address at once.
 * MIG (MQTTSN_FULL_RECONNECT=0): the session moved with the state, so no CONNECT/REGISTER;
 * a request waiting for its reply is sent again to the new broker right away (PUBLISH with
 * DUP=1, same MsgId) with fresh attempts. B1 (=1): CONNECT + REGISTER at the new broker;
 * a PUBLISH in flight is given up (pub_fail reason=redirect).
 *
 * Failover (SPEC §3.5, both modes): when an exchange gets no reply at all (no_reply), the
 * broker is taken as dead and the client moves to the next KNOWN_BROKERS entry (round robin)
 * and does CONNECT + REGISTER there, without RETRY_BACKOFF. A negative reply means the broker
 * is alive: stay, back off. Only after a full cycle without any reply (every known broker
 * silent, likely a WSN problem) does it wait RETRY_BACKOFF. With QoS 0 nothing is ever
 * answered in ACTIVE, so there it also sends a PINGREQ every PING_INTERVAL (after a PUBLISH)
 * to notice a dead broker.
 *
 * Log lines follow SPEC §8:  <ts_ms> sensor n<id> <event> <seq|-> key=value ...
 * (ts_ms = time since boot = simulation time in Cooja).
 *
 * stats_process logs every STATS_INTERVAL two lines with totals since boot: `energest`
 * (CPU/LPM/TX/RX time in ms) and `stats` (MQTT-SN datagrams/bytes and IPv6 packets).
 * On Cooja motes CPU is always on (LPM = 0) and the CSMA radio always listens, so only
 * TX time and the counters tell nodes apart.
 */
#include "contiki.h"
#include "net/ipv6/simple-udp.h"
#include "net/ipv6/uiplib.h"
#include "net/routing/routing.h"
#include "net/ipv6/uip.h"
#include "sys/energest.h"
#include "sys/node-id.h"
#include "sys/stack-check.h"
#include "random.h"
#include "mqttsn.h"
#include <stdio.h>
#include <string.h>

#include "sys/log.h"
#define LOG_MODULE "App"
#define LOG_LEVEL LOG_LEVEL_INFO

enum state { ST_WAIT_NETWORK, ST_CONNECTING, ST_REGISTERING, ST_ACTIVE };
static const char *const state_names[] = { "WAIT_NETWORK", "CONNECTING", "REGISTERING", "ACTIVE" };

static struct simple_udp_connection udp_conn;
static uip_ipaddr_t broker;
static enum state state;
static char client_id[8];            /* "n<node_id>" */
static char topic_name[16];          /* "wsn/<node_id>/data" */
static uint16_t topic_id;
static uint16_t next_msg_id;
static uint32_t seq;                 /* SPEC §3.6: 1, 2, 3, ...; survives reconnects */
static uint8_t payload[MQTTSN_SENSOR_DATA_LEN];

/* the request in flight and its expected reply */
static uint8_t tx_buf[32];
static uint16_t tx_len;
static uint8_t expect_type;
static uint16_t expect_msg_id;       /* 0 = reply carries no MsgId */
static uint8_t got_reply;
static struct mqttsn_msg reply;
static clock_time_t sent_at;

/* redirect (SPEC §3.5): set by the rx callback, taken by the process */
static const char *const known_broker_strs[] = KNOWN_BROKERS;
#define NUM_KNOWN_BROKERS (sizeof(known_broker_strs) / sizeof(known_broker_strs[0]))
static uip_ipaddr_t known_brokers[NUM_KNOWN_BROKERS];
static uint8_t redirect_pending;
static uip_ipaddr_t redirect_addr;
static uint8_t redirect_gw;
static uint8_t redirect_type;

/* failover (SPEC §3.5): index of `broker` in known_brokers, brokers silent in a row */
static uint8_t broker_idx;
static uint8_t silent_streak;
static uint8_t reconnect_wait;       /* B1: random wait before the CONNECT after a GWINFO (#D25) */
static uint8_t publish_now;          /* first PUBLISH right after (re)entering ACTIVE */
#if PUBLISH_QOS == 0
static uint8_t ping_now;             /* QoS 0, ACTIVE: next exchange is a PINGREQ */
static clock_time_t last_ping_at;
#endif

/* MQTT-SN traffic of this client, totals since boot (SPEC §8 `stats`) */
static uint32_t msg_tx, msg_rx, bytes_tx, bytes_rx;

PROCESS(sensor_process, "MQTT-SN sensor");
PROCESS(stats_process, "Energy and traffic stats");
AUTOSTART_PROCESSES(&sensor_process, &stats_process);
/*---------------------------------------------------------------------------*/
static unsigned long
now_ms(void)
{
  return (unsigned long)((uint64_t)clock_time() * 1000 / CLOCK_SECOND);
}

static unsigned long
rtt_ms(void)
{
  return (unsigned long)((uint64_t)(clock_time() - sent_at) * 1000 / CLOCK_SECOND);
}

static void
set_state(enum state s)
{
  LOG_INFO("%lu sensor %s state - from=%s to=%s\n",
           now_ms(), client_id, state_names[state], state_names[s]);
  state = s;
}

static uint16_t
new_msg_id(void)
{
  next_msg_id = next_msg_id == 0xffff ? 1 : next_msg_id + 1;   /* 1..65535, never 0 */
  return next_msg_id;
}

static const char *
addr_str(const uip_ipaddr_t *a)
{
  static char buf[UIPLIB_IPV6_MAX_STR_LEN];
  uiplib_ipaddr_snprint(buf, sizeof(buf), a);
  return buf;
}

static int
is_known_broker(const uip_ipaddr_t *a)
{
  uint8_t i;
  for(i = 0; i < NUM_KNOWN_BROKERS; i++) {
    if(uip_ipaddr_cmp(a, &known_brokers[i])) {
      return 1;
    }
  }
  return 0;
}

/* Index of a in known_brokers (0 if not there; callers pass known brokers). */
static uint8_t
known_index(const uip_ipaddr_t *a)
{
  uint8_t i;
  for(i = 0; i < NUM_KNOWN_BROKERS; i++) {
    if(uip_ipaddr_cmp(a, &known_brokers[i])) {
      return i;
    }
  }
  return 0;
}

/* The broker did not answer: move to the next known broker (SPEC §8 `failover`). */
static void
failover(void)
{
  static char from[UIPLIB_IPV6_MAX_STR_LEN];

  uiplib_ipaddr_snprint(from, sizeof(from), &broker);
  broker_idx = (broker_idx + 1) % NUM_KNOWN_BROKERS;
  uip_ipaddr_copy(&broker, &known_brokers[broker_idx]);
  LOG_INFO("%lu sensor %s failover - from=%s to=%s reason=no_reply silent=%u\n",
           now_ms(), client_id, from, addr_str(&broker), silent_streak);
}
/*---------------------------------------------------------------------------*/
/* GWINFO/ADVERTISE from the rx callback: check it and leave it for the process. */
static void
on_redirect(const struct mqttsn_msg *m, const uip_ipaddr_t *sender)
{
  static uip_ipaddr_t to;

  if(m->type == MQTTSN_GWINFO) {
    memcpy(&to, m->gw_addr, sizeof(to));
  } else {
    uip_ipaddr_copy(&to, sender);               /* ADVERTISE: the sender is the broker */
  }
  if(!is_known_broker(sender) || !is_known_broker(&to)) {
    LOG_INFO("%lu sensor %s drop - reason=unknown_broker type=%s to=%s\n", now_ms(),
             client_id, mqttsn_type_name(m->type), addr_str(&to));
    return;
  }
  if(uip_ipaddr_cmp(&to, &broker)) {
    LOG_INFO("%lu sensor %s drop - reason=same_broker type=%s gw=%u\n", now_ms(),
             client_id, mqttsn_type_name(m->type), m->gw_id);
    return;
  }
  uip_ipaddr_copy(&redirect_addr, &to);
  redirect_gw = m->gw_id;
  redirect_type = m->type;
  redirect_pending = 1;
  process_poll(&sensor_process);
}

/* Switch to the redirect target (SPEC §8 `gwinfo gw=`). */
static void
take_redirect(void)
{
  uip_ipaddr_copy(&broker, &redirect_addr);
  broker_idx = known_index(&broker);
  redirect_pending = 0;
  LOG_INFO("%lu sensor %s gwinfo - gw=%u addr=%s type=%s mode=%s state=%s\n",
           now_ms(), client_id, redirect_gw, addr_str(&broker), mqttsn_type_name(redirect_type),
           MQTTSN_FULL_RECONNECT ? "reconnect" : "keep", state_names[state]);
}
/*---------------------------------------------------------------------------*/
static void
udp_rx_callback(struct simple_udp_connection *c,
                const uip_ipaddr_t *sender_addr, uint16_t sender_port,
                const uip_ipaddr_t *receiver_addr, uint16_t receiver_port,
                const uint8_t *data, uint16_t datalen)
{
  static struct mqttsn_msg msg;
  const char *err = mqttsn_parse(data, datalen, &msg);

  msg_rx++;
  bytes_rx += datalen;
  if(err != NULL) {
    LOG_INFO("%lu sensor %s drop - reason=%s len=%u\n", now_ms(), client_id, err, datalen);
    return;
  }
  if(msg.type == MQTTSN_GWINFO || msg.type == MQTTSN_ADVERTISE) {
    on_redirect(&msg, sender_addr);
    return;
  }
  if(got_reply || msg.type != expect_type ||
     (expect_msg_id != 0 && msg.msg_id != expect_msg_id)) {
    LOG_INFO("%lu sensor %s drop - reason=unexpected type=%s msg_id=%u\n",
             now_ms(), client_id, mqttsn_type_name(msg.type), msg.msg_id);
    return;
  }
  reply = msg;
  got_reply = 1;
  process_poll(&sensor_process);     /* wake the state machine */
}
/*---------------------------------------------------------------------------*/
/* Build the request of the current state into tx_buf and log it. */
static void
prepare_request(void)
{
  expect_msg_id = 0;
  switch(state) {
  case ST_CONNECTING:
    tx_len = mqttsn_build_connect(tx_buf, sizeof(tx_buf), client_id, KEEPALIVE_S,
                                  MQTTSN_FLAG_CLEAN_SESSION);
    expect_type = MQTTSN_CONNACK;
    LOG_INFO("%lu sensor %s connect - keepalive=%u broker=%s\n",
             now_ms(), client_id, KEEPALIVE_S, addr_str(&broker));
    break;
  case ST_REGISTERING:
    expect_msg_id = new_msg_id();
    tx_len = mqttsn_build_register(tx_buf, sizeof(tx_buf), expect_msg_id, topic_name);
    expect_type = MQTTSN_REGACK;
    LOG_INFO("%lu sensor %s register - topic=%s msg_id=%u\n",
             now_ms(), client_id, topic_name, expect_msg_id);
    break;
  default:                           /* ST_ACTIVE: one measurement (or a QoS 0 PINGREQ) */
#if PUBLISH_QOS == 0
    if(ping_now) {
      ping_now = 0;
      last_ping_at = clock_time();
      tx_len = mqttsn_build_pingreq(tx_buf, sizeof(tx_buf));
      expect_type = MQTTSN_PINGRESP;
      LOG_INFO("%lu sensor %s pingreq - broker=%s\n", now_ms(), client_id, addr_str(&broker));
      break;
    }
#endif
    publish_now = 0;
    seq++;
    mqttsn_pack_sensor_data(payload, node_id, seq, (uint32_t)now_ms(),
                            2000 + (int16_t)(random_rand() % 500));
#if PUBLISH_QOS == 1
    expect_msg_id = new_msg_id();
    expect_type = MQTTSN_PUBACK;
#else
    expect_type = 0;                 /* QoS 0: no reply */
#endif
    tx_len = mqttsn_build_publish(tx_buf, sizeof(tx_buf),
                                  PUBLISH_QOS ? MQTTSN_FLAG_QOS1 : 0,
                                  topic_id, expect_msg_id, payload, sizeof(payload));
    LOG_INFO("%lu sensor %s pub %lu qos=%u msg_id=%u\n",
             now_ms(), client_id, (unsigned long)seq, PUBLISH_QOS, expect_msg_id);
    break;
  }
}

/* Act on the reply of the current state. Returns 0 if it was negative. */
static int
handle_reply(void)
{
  switch(state) {
  case ST_CONNECTING:
    LOG_INFO("%lu sensor %s connack - rc=%u rtt_ms=%lu\n",
             now_ms(), client_id, reply.return_code, rtt_ms());
    if(reply.return_code != MQTTSN_RC_ACCEPTED) {
      return 0;
    }
    set_state(ST_REGISTERING);
    return 1;
  case ST_REGISTERING:
    LOG_INFO("%lu sensor %s regack - topic_id=%u rc=%u rtt_ms=%lu\n",
             now_ms(), client_id, reply.topic_id, reply.return_code, rtt_ms());
    if(reply.return_code != MQTTSN_RC_ACCEPTED) {
      return 0;
    }
    topic_id = reply.topic_id;
    set_state(ST_ACTIVE);
    publish_now = 1;                 /* do not wait a whole PUBLISH_INTERVAL after a reconnect */
#if PUBLISH_QOS == 0
    last_ping_at = clock_time();
#endif
    return 1;
  default:                           /* ST_ACTIVE: PUBACK (or PINGRESP) */
    if(reply.type == MQTTSN_PINGRESP) {
      LOG_INFO("%lu sensor %s pingresp - rtt_ms=%lu\n", now_ms(), client_id, rtt_ms());
      return 1;
    }
    LOG_INFO("%lu sensor %s puback %lu rtt_ms=%lu rc=%u\n",
             now_ms(), client_id, (unsigned long)seq, rtt_ms(), reply.return_code);
    return reply.return_code == MQTTSN_RC_ACCEPTED;   /* e.g. 0x02: session lost -> reconnect */
  }
}
/*---------------------------------------------------------------------------*/
PROCESS_THREAD(sensor_process, ev, data)
{
  static struct etimer timer;
  static uint8_t attempt;
  static uint8_t sends;              /* sends of the current request (> 0 -> DUP / retx) */
  static uint8_t b1_redirect;        /* B1: current exchange given up for a redirect */
  static uint8_t i;

  PROCESS_BEGIN();

  snprintf(client_id, sizeof(client_id), "n%u", node_id);
  snprintf(topic_name, sizeof(topic_name), "wsn/%u/data", node_id);
  uiplib_ipaddrconv(BROKER_ADDR, &broker);
  for(i = 0; i < NUM_KNOWN_BROKERS; i++) {
    uiplib_ipaddrconv(known_broker_strs[i], &known_brokers[i]);
  }
  broker_idx = known_index(&broker);
  simple_udp_register(&udp_conn, CLIENT_PORT, NULL, BROKER_PORT, udp_rx_callback);
  state = ST_WAIT_NETWORK;
  LOG_INFO("%lu sensor %s boot - broker=%s keepalive=%u mode=%s\n", now_ms(), client_id,
           BROKER_ADDR, KEEPALIVE_S, MQTTSN_FULL_RECONNECT ? "B1" : "MIG");

  while(1) {
    if(state == ST_WAIT_NETWORK) {
      /* jitter so that motes do not all start at once */
      etimer_set(&timer, CLOCK_SECOND + random_rand() % CLOCK_SECOND);
      PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&timer) || redirect_pending);
      if(redirect_pending) {
        take_redirect();                       /* the next CONNECT goes to the new broker */
        continue;
      }
      if(NETSTACK_ROUTING.node_is_reachable()) {
        set_state(ST_CONNECTING);
      }
      continue;
    }
#if PUBLISH_QOS == 0
    if(state == ST_ACTIVE && clock_time() - last_ping_at >= PING_INTERVAL) {
      ping_now = 1;                            /* right after the last PUBLISH */
    }
    if(state == ST_ACTIVE && !ping_now && !publish_now) {
#else
    if(state == ST_ACTIVE && !publish_now) {
#endif
      etimer_set(&timer, PUBLISH_INTERVAL);
      while(state == ST_ACTIVE && !etimer_expired(&timer)) {
        PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&timer) || redirect_pending);
        if(redirect_pending) {
          take_redirect();                     /* MIG: keep the publish schedule */
          if(MQTTSN_FULL_RECONNECT) {
            set_state(ST_CONNECTING);
            reconnect_wait = 1;
          }
        }
      }
      if(state != ST_ACTIVE) {
        continue;
      }
    }

    if(reconnect_wait) {                       /* B1: spread the reconnects (#D25) */
      reconnect_wait = 0;
      etimer_set(&timer, random_rand() % RECONNECT_JITTER);
      PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&timer) || redirect_pending);
      if(redirect_pending) {
        take_redirect();
      }
    }

    /* one request/reply exchange: up to REPLY_ATTEMPTS sends per broker, REPLY_TIMEOUT each */
    prepare_request();
    got_reply = 0;
    sends = 0;
    b1_redirect = 0;
    attempt = 0;
    while(attempt < REPLY_ATTEMPTS) {
      attempt++;
      if(sends > 0) {
        if(tx_buf[1] == MQTTSN_PUBLISH) {
          tx_buf[2] |= MQTTSN_FLAG_DUP;        /* same MsgId and payload (SPEC §3.4) */
          LOG_INFO("%lu sensor %s retx %lu type=PUBLISH attempt=%u msg_id=%u\n",
                   now_ms(), client_id, (unsigned long)seq, attempt, expect_msg_id);
        } else {
          LOG_INFO("%lu sensor %s retx - type=%s attempt=%u\n",
                   now_ms(), client_id, mqttsn_type_name(tx_buf[1]), attempt);
        }
      }
      sent_at = clock_time();
      simple_udp_sendto(&udp_conn, tx_buf, tx_len, &broker);
      sends++;
      msg_tx++;
      bytes_tx += tx_len;
      if(expect_type == 0) {
        break;                                 /* QoS 0 PUBLISH: nothing to wait for */
      }
      etimer_set(&timer, REPLY_TIMEOUT);
      PROCESS_WAIT_EVENT_UNTIL(got_reply || etimer_expired(&timer) || redirect_pending);
      if(got_reply) {
        break;
      }
      if(redirect_pending) {
        take_redirect();
        if(MQTTSN_FULL_RECONNECT) {
          b1_redirect = 1;                     /* B1: start over at the new broker */
          break;
        }
        attempt = 0;                           /* MIG: resend now, fresh attempts */
      }
    }

    if(got_reply) {
      silent_streak = 0;                       /* this broker is alive */
    }
    if(expect_type == 0 || (got_reply && handle_reply())) {
      continue;
    }
    if(tx_buf[1] == MQTTSN_PUBLISH) {
      LOG_INFO("%lu sensor %s pub_fail %lu msg_id=%u reason=%s\n",
               now_ms(), client_id, (unsigned long)seq, expect_msg_id,
               b1_redirect ? "redirect" : got_reply ? "rejected" : "no_reply");
    } else {
      LOG_INFO("%lu sensor %s req_fail - type=%s state=%s reason=%s\n",
               now_ms(), client_id, mqttsn_type_name(tx_buf[1]), state_names[state],
               b1_redirect ? "redirect" : got_reply ? "rejected" : "no_reply");
    }
    if(b1_redirect) {
      set_state(ST_CONNECTING);                /* no backoff, only the jitter (#D25) */
      reconnect_wait = 1;
      continue;
    }
    if(!got_reply) {                           /* silent broker: try the next one (failover) */
      silent_streak++;
      failover();
      set_state(ST_WAIT_NETWORK);              /* checks the route, 1-2 s jitter */
      if(silent_streak < NUM_KNOWN_BROKERS) {
        continue;                              /* no backoff */
      }
      silent_streak = 0;                       /* full cycle: maybe the WSN, back off */
      etimer_set(&timer, RETRY_BACKOFF);
      PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&timer));
      continue;
    }
    set_state(ST_WAIT_NETWORK);
    etimer_set(&timer, RETRY_BACKOFF);
    PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&timer));
  }

  PROCESS_END();
}
/*---------------------------------------------------------------------------*/
static unsigned long
energest_ms(energest_type_t type)
{
  return (unsigned long)(energest_type_time(type) * 1000 / ENERGEST_SECOND);
}

PROCESS_THREAD(stats_process, ev, data)
{
  static struct etimer timer;

  PROCESS_BEGIN();

  etimer_set(&timer, STATS_INTERVAL);
  while(1) {
    PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&timer));
    etimer_reset(&timer);                      /* fixed period, no drift */
    energest_flush();
    LOG_INFO("%lu sensor %s energest - cpu=%lu lpm=%lu tx=%lu rx=%lu\n",
             now_ms(), client_id, energest_ms(ENERGEST_TYPE_CPU),
             energest_ms(ENERGEST_TYPE_LPM), energest_ms(ENERGEST_TYPE_TRANSMIT),
             energest_ms(ENERGEST_TYPE_LISTEN));
    LOG_INFO("%lu sensor %s stats - msg_tx=%lu msg_rx=%lu bytes_tx=%lu bytes_rx=%lu "
             "ip_sent=%lu ip_recv=%lu ip_fwd=%lu\n",
             now_ms(), client_id, (unsigned long)msg_tx, (unsigned long)msg_rx,
             (unsigned long)bytes_tx, (unsigned long)bytes_rx,
             (unsigned long)uip_stat.ip.sent, (unsigned long)uip_stat.ip.recv,
             (unsigned long)uip_stat.ip.forwarded);
#if STACK_CHECK_ENABLED
    /* Emulated motes (Z1): peak stack use since boot vs the free RAM left for the stack.
     * Not on Cooja motes (stack-check is off there). */
    LOG_INFO("%lu sensor %s stack - used=%u reserved=%u\n", now_ms(), client_id,
             (unsigned)stack_check_get_usage(), (unsigned)stack_check_get_reserved_size());
#endif
  }

  PROCESS_END();
}
