#ifndef PROJECT_CONF_H_
#define PROJECT_CONF_H_

/* SPEC §2: fog-a broker address and MQTT-SN port (client also uses 1884 locally). */
#define BROKER_ADDR      "fd01::10"
#define BROKER_PORT      1884
#define CLIENT_PORT      1884
#define SEND_INTERVAL    (10 * CLOCK_SECOND)
#define KEEPALIVE_S      60

#endif /* PROJECT_CONF_H_ */
