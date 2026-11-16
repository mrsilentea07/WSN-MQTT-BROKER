/*
 * MQTT-SN sensor client (SPEC §3), state machine:
 *
 *   WAIT_NETWORK --(RPL route)--> CONNECTING --(CONNACK ok)--> REGISTERING --(REGACK ok)--> ACTIVE
 *        ^                             |                            |                         |
 *        +------ RETRY_BACKOFF <-------+------ no/negative reply ---+---- PINGRESP missing ---+
 *
 * WAIT_NETWORK replaces SEARCHGW: multicast does not cross the border router, the broker
 * address is configured (SPEC §3.5). Every request waits REPLY_TIMEOUT for its reply and
 * is sent up to REPLY_ATTEMPTS times. ACTIVE sends PINGREQ every PING_INTERVAL so the
 * broker's keep-alive (1.5 x KEEPALIVE_S) never expires. PUBLISH comes next (plan, Wed).
 *
 * Log lines follow SPEC §8:  <ts_ms> sensor n<id> <event> <seq|-> key=value ...
 * (ts_ms = time since boot = simulation time in Cooja).
 */
#include "contiki.h"
#include "net/ipv6/simple-udp.h"
#include "net/ipv6/uiplib.h"
#include "net/routing/routing.h"
#include "sys/node-id.h"
#include "random.h"
#include "mqttsn.h"
#include <stdio.h>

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

/* the request in flight and its expected reply */
static uint8_t tx_buf[32];
static uint16_t tx_len;
static uint8_t expect_type;
static uint16_t expect_msg_id;       /* 0 = reply carries no MsgId */
static uint8_t got_reply;
static struct mqttsn_msg reply;
static clock_time_t sent_at;

PROCESS(sensor_process, "MQTT-SN sensor");
AUTOSTART_PROCESSES(&sensor_process);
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
/*---------------------------------------------------------------------------*/
static void
udp_rx_callback(struct simple_udp_connection *c,
                const uip_ipaddr_t *sender_addr, uint16_t sender_port,
                const uip_ipaddr_t *receiver_addr, uint16_t receiver_port,
                const uint8_t *data, uint16_t datalen)
{
  static struct mqttsn_msg msg;
  const char *err = mqttsn_parse(data, datalen, &msg);

  if(err != NULL) {
    LOG_INFO("%lu sensor %s drop - reason=%s len=%u\n", now_ms(), client_id, err, datalen);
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
             now_ms(), client_id, KEEPALIVE_S, BROKER_ADDR);
    break;
  case ST_REGISTERING:
    expect_msg_id = new_msg_id();
    tx_len = mqttsn_build_register(tx_buf, sizeof(tx_buf), expect_msg_id, topic_name);
    expect_type = MQTTSN_REGACK;
    LOG_INFO("%lu sensor %s register - topic=%s msg_id=%u\n",
             now_ms(), client_id, topic_name, expect_msg_id);
    break;
  default:                           /* ST_ACTIVE: keep-alive */
    tx_len = mqttsn_build_pingreq(tx_buf, sizeof(tx_buf));
    expect_type = MQTTSN_PINGRESP;
    LOG_INFO("%lu sensor %s ping -\n", now_ms(), client_id);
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
    return 1;
  default:
    LOG_INFO("%lu sensor %s pingresp - rtt_ms=%lu\n", now_ms(), client_id, rtt_ms());
    return 1;
  }
}
/*---------------------------------------------------------------------------*/
PROCESS_THREAD(sensor_process, ev, data)
{
  static struct etimer timer;
  static uint8_t attempt;

  PROCESS_BEGIN();

  snprintf(client_id, sizeof(client_id), "n%u", node_id);
  snprintf(topic_name, sizeof(topic_name), "wsn/%u/data", node_id);
  uiplib_ipaddrconv(BROKER_ADDR, &broker);
  simple_udp_register(&udp_conn, CLIENT_PORT, NULL, BROKER_PORT, udp_rx_callback);
  state = ST_WAIT_NETWORK;
  LOG_INFO("%lu sensor %s boot - broker=%s keepalive=%u\n",
           now_ms(), client_id, BROKER_ADDR, KEEPALIVE_S);

  while(1) {
    if(state == ST_WAIT_NETWORK) {
      /* jitter so that motes do not all start at once */
      etimer_set(&timer, CLOCK_SECOND + random_rand() % CLOCK_SECOND);
      PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&timer));
      if(NETSTACK_ROUTING.node_is_reachable()) {
        set_state(ST_CONNECTING);
      }
      continue;
    }
    if(state == ST_ACTIVE) {
      etimer_set(&timer, PING_INTERVAL);
      PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&timer));
    }

    /* one request/reply exchange: up to REPLY_ATTEMPTS sends, REPLY_TIMEOUT each */
    prepare_request();
    got_reply = 0;
    for(attempt = 1; attempt <= REPLY_ATTEMPTS; attempt++) {
      if(attempt > 1) {
        LOG_INFO("%lu sensor %s retx - type=%s attempt=%u\n",
                 now_ms(), client_id, mqttsn_type_name(tx_buf[1]), attempt);
      }
      sent_at = clock_time();
      simple_udp_sendto(&udp_conn, tx_buf, tx_len, &broker);
      etimer_set(&timer, REPLY_TIMEOUT);
      PROCESS_WAIT_EVENT_UNTIL(got_reply || etimer_expired(&timer));
      if(got_reply) {
        break;
      }
    }

    if(got_reply && handle_reply()) {
      continue;
    }
    LOG_INFO("%lu sensor %s req_fail - type=%s state=%s reason=%s\n",
             now_ms(), client_id, mqttsn_type_name(tx_buf[1]), state_names[state],
             got_reply ? "rejected" : "no_reply");
    set_state(ST_WAIT_NETWORK);
    etimer_set(&timer, RETRY_BACKOFF);
    PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&timer));
  }

  PROCESS_END();
}
