#ifndef PROJECT_CONF_H_
#define PROJECT_CONF_H_

/* Broker (SPEC §2): fog-a. SEARCHGW does not cross the border router (SPEC §3.5). */
#define BROKER_ADDR          "fd01::10"
#define BROKER_PORT          1884
#define CLIENT_PORT          1884          /* SPEC §3.1: fixed client port */

#define KEEPALIVE_S          60            /* CONNECT Duration (SPEC §3.4) */
#define PING_INTERVAL        (KEEPALIVE_S * CLOCK_SECOND)   /* PINGREQ when idle */
#define REPLY_TIMEOUT        (2 * CLOCK_SECOND)             /* SPEC §3.4 [TBD: 2 s] */
#define REPLY_ATTEMPTS       3                              /* SPEC §3.4 [TBD: 3] */
#define RETRY_BACKOFF        (10 * CLOCK_SECOND)            /* after a failed exchange */

#define PUBLISH_INTERVAL     (10 * CLOCK_SECOND)            /* SPEC §3.6 [TBD: 10 s] */
#define PUBLISH_QOS          1                              /* SPEC §3.6 default; 0 or 1 */

/* Energy and traffic counters (SPEC §8 `energest`, `stats`; §9 energy) */
#define STATS_INTERVAL       (60 * CLOCK_SECOND)            /* period of the two log lines */
#define ENERGEST_CONF_ON     1
#define UIP_CONF_STATISTICS  1                              /* uip_stat.ip.sent/recv/forwarded */

#endif /* PROJECT_CONF_H_ */
