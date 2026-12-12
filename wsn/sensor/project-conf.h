#ifndef PROJECT_CONF_H_
#define PROJECT_CONF_H_

/* Broker (SPEC §2): fog-a. SEARCHGW does not cross the border router (SPEC §3.5). */
#define BROKER_ADDR          "fd01::10"

/* Known brokers (SPEC §3.5): GWINFO/ADVERTISE may redirect the client only to one of these,
 * and only when sent by one of these. fd01::12 = third slot (e.g. a mobile broker later). */
#define KNOWN_BROKERS        { "fd01::10", "fd01::11", "fd01::12" }

/* B1 (SPEC §3.5, §10): 1 = after GWINFO/ADVERTISE do a full CONNECT + REGISTER at the new
 * broker; 0 = keep the session (MIG). Set with `make FULL_RECONNECT=1` (see Makefile). */
#ifndef MQTTSN_FULL_RECONNECT
#define MQTTSN_FULL_RECONNECT 0
#endif
/* B1 only (#D25): random wait 0..RECONNECT_JITTER before the CONNECT that follows a GWINFO, so that
 * all redirected sensors do not reconnect at the same moment (reconnect storm in the mesh). */
#define RECONNECT_JITTER     (5 * CLOCK_SECOND)
#define BROKER_PORT          1884
#define CLIENT_PORT          1884          /* SPEC §3.1: fixed client port */

#define KEEPALIVE_S          60            /* CONNECT Duration (SPEC §3.4) */
#define PING_INTERVAL        (KEEPALIVE_S * CLOCK_SECOND)   /* PINGREQ when idle */
#define REPLY_TIMEOUT        (2 * CLOCK_SECOND)             /* SPEC §3.4 [TBD: 2 s] */
#define REPLY_ATTEMPTS       3                              /* SPEC §3.4 [TBD: 3] */
#define RETRY_BACKOFF        (10 * CLOCK_SECOND)            /* after a failed exchange */

/* SPEC §3.6: seconds between PUBLISHes (default 10). Set with `make PUBLISH_INTERVAL_S=30` or compose
 * PUBLISH_INTERVAL_S (see Makefile); Sweep 1 uses 30/10/2. */
#ifndef PUBLISH_INTERVAL_S
#define PUBLISH_INTERVAL_S   10
#endif
#define PUBLISH_INTERVAL     (PUBLISH_INTERVAL_S * CLOCK_SECOND)
/* SPEC §3.6: 0 or 1. Set with `make PUBLISH_QOS=0` or compose PUBLISH_QOS (see Makefile). */
#ifndef PUBLISH_QOS
#define PUBLISH_QOS          1
#endif

/* Energy and traffic counters (SPEC §8 `energest`, `stats`; §9 energy) */
#define STATS_INTERVAL       (60 * CLOCK_SECOND)            /* period of the two log lines */
#define ENERGEST_CONF_ON     1
#define UIP_CONF_STATISTICS  1                              /* uip_stat.ip.sent/recv/forwarded */

/* Emulated Z1 sensors with a Cooja-mote border router: the BR radio has no hardware auto-ACK,
 * it sends a software ACK (CSMA_CONF_SEND_SOFT_ACK in platform/cooja), which reaches the Z1 after
 * the CSMA default of RTIMER_SECOND/2500 = 0.4 ms. The Z1 then counts every unicast to the BR
 * as lost and never gets its DAO through. Wait as long as Cooja motes do (2 ms). */
#ifdef CONTIKI_TARGET_Z1
#define CSMA_CONF_ACK_WAIT_TIME                (RTIMER_SECOND / 500)
#define CSMA_CONF_AFTER_ACK_DETECTED_WAIT_TIME (RTIMER_SECOND / 1500)
#endif

#endif /* PROJECT_CONF_H_ */
