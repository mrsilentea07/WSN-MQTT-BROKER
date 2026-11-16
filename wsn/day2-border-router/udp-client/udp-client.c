/*
 * Check 4 (plan §2.5): every SEND_INTERVAL the sensor sends "node N seq S" to
 * [BROKER_ADDR]:BROKER_PORT (fog-a, fog/udp_echo.py) and logs the echoed reply
 * with its round-trip time. Placeholder for the MQTT-SN client.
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

static struct simple_udp_connection udp_conn;
static clock_time_t sent_at;
static uint32_t rx_count;

PROCESS(udp_client_process, "UDP client (check 4)");
AUTOSTART_PROCESSES(&udp_client_process);
/*---------------------------------------------------------------------------*/
static void
udp_rx_callback(struct simple_udp_connection *c,
                const uip_ipaddr_t *sender_addr, uint16_t sender_port,
                const uip_ipaddr_t *receiver_addr, uint16_t receiver_port,
                const uint8_t *data, uint16_t datalen)
{
  rx_count++;
  LOG_INFO("rx '%.*s' from ", datalen, (const char *)data);
  LOG_INFO_6ADDR(sender_addr);
  LOG_INFO_(" rtt=%lu ms rx_count=%lu\n",
            (unsigned long)((clock_time() - sent_at) * 1000 / CLOCK_SECOND),
            (unsigned long)rx_count);
}
/*---------------------------------------------------------------------------*/
PROCESS_THREAD(udp_client_process, ev, data)
{
  static struct etimer timer;
  static uip_ipaddr_t broker;
  static uint32_t seq;
  static char buf[32];

  PROCESS_BEGIN();

  uiplib_ipaddrconv(BROKER_ADDR, &broker);
  simple_udp_register(&udp_conn, CLIENT_PORT, NULL, BROKER_PORT, udp_rx_callback);
  etimer_set(&timer, random_rand() % SEND_INTERVAL);

  while(1) {
    PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&timer));
    if(NETSTACK_ROUTING.node_is_reachable()) {
      snprintf(buf, sizeof(buf), "node %u seq %lu", node_id, (unsigned long)seq);
      LOG_INFO("tx '%s' to ", buf);
      LOG_INFO_6ADDR(&broker);
      LOG_INFO_("\n");
      sent_at = clock_time();
      simple_udp_sendto(&udp_conn, buf, strlen(buf), &broker);
      seq++;
    } else {
      LOG_INFO("not reachable yet (no RPL route)\n");
    }
    etimer_set(&timer, SEND_INTERVAL);
  }

  PROCESS_END();
}
