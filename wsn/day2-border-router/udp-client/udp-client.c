/*
 * Network check (plan §2.5, checks 4-5): every SEND_INTERVAL the sensor sends an
 * MQTT-SN CONNECT (SPEC §3.4) with ClientId "n<node_id>" to [BROKER_ADDR]:BROKER_PORT
 * and logs the CONNACK with its round-trip time. Lines follow SPEC §8:
 *     <ts_ms> sensor n<id> <event> - key=value ...
 * (ts_ms = time since boot, i.e. simulation time). First step towards the MQTT-SN client.
 */
#include "contiki.h"
#include "net/ipv6/simple-udp.h"
#include "net/ipv6/uiplib.h"
#include "net/routing/routing.h"
#include "sys/node-id.h"
#include "random.h"
#include <stdio.h>
#include <string.h>

#include "sys/log.h"
#define LOG_MODULE "App"
#define LOG_LEVEL LOG_LEVEL_INFO

#define MQTTSN_CONNECT      0x04
#define MQTTSN_CONNACK      0x05
#define MQTTSN_PROTOCOL_ID  0x01
#define MQTTSN_FLAG_CLEAN   0x04

static struct simple_udp_connection udp_conn;
static clock_time_t sent_at;
static uint32_t connack_count;

static unsigned long
now_ms(void)
{
  return (unsigned long)((uint64_t)clock_time() * 1000 / CLOCK_SECOND);
}

PROCESS(udp_client_process, "MQTT-SN CONNECT check");
AUTOSTART_PROCESSES(&udp_client_process);
/*---------------------------------------------------------------------------*/
static void
udp_rx_callback(struct simple_udp_connection *c,
                const uip_ipaddr_t *sender_addr, uint16_t sender_port,
                const uip_ipaddr_t *receiver_addr, uint16_t receiver_port,
                const uint8_t *data, uint16_t datalen)
{
  /* CONNACK: 03 | 05 | ReturnCode */
  if(datalen == 3 && data[0] == 3 && data[1] == MQTTSN_CONNACK) {
    connack_count++;
    LOG_INFO("%lu sensor n%u connack - rc=%u rtt_ms=%lu count=%lu\n",
             now_ms(), node_id, data[2],
             (unsigned long)((clock_time() - sent_at) * 1000 / CLOCK_SECOND),
             (unsigned long)connack_count);
  } else {
    LOG_INFO("%lu sensor n%u drop - reason=unexpected len=%u\n", now_ms(), node_id, datalen);
  }
}
/*---------------------------------------------------------------------------*/
/* CONNECT: Len | 04 | Flags | ProtocolId | Duration(2, big-endian) | ClientId */
static uint16_t
build_connect(uint8_t *buf, uint16_t size)
{
  char cid[8];
  uint16_t n = snprintf(cid, sizeof(cid), "n%u", node_id);
  uint16_t len = 6 + n;
  if(len > size) {
    return 0;
  }
  buf[0] = len;
  buf[1] = MQTTSN_CONNECT;
  buf[2] = MQTTSN_FLAG_CLEAN;
  buf[3] = MQTTSN_PROTOCOL_ID;
  buf[4] = (KEEPALIVE_S >> 8) & 0xff;
  buf[5] = KEEPALIVE_S & 0xff;
  memcpy(&buf[6], cid, n);
  return len;
}
/*---------------------------------------------------------------------------*/
PROCESS_THREAD(udp_client_process, ev, data)
{
  static struct etimer timer;
  static uip_ipaddr_t broker;
  static uint8_t buf[16];
  static uint16_t len;

  PROCESS_BEGIN();

  uiplib_ipaddrconv(BROKER_ADDR, &broker);
  simple_udp_register(&udp_conn, CLIENT_PORT, NULL, BROKER_PORT, udp_rx_callback);
  etimer_set(&timer, random_rand() % SEND_INTERVAL);

  while(1) {
    PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&timer));
    if(NETSTACK_ROUTING.node_is_reachable()) {
      len = build_connect(buf, sizeof(buf));
      LOG_INFO("%lu sensor n%u connect - keepalive=%u broker=%s\n",
               now_ms(), node_id, KEEPALIVE_S, BROKER_ADDR);
      sent_at = clock_time();
      simple_udp_sendto(&udp_conn, buf, len, &broker);
    } else {
      LOG_INFO("%lu sensor n%u wait - reason=no_rpl_route\n", now_ms(), node_id);
    }
    etimer_set(&timer, SEND_INTERVAL);
  }

  PROCESS_END();
}
