/*
 * MQTT-SN v1.2 messages used by the sensor (SPEC §3.4): build into a caller buffer,
 * parse a received datagram. No malloc; multi-byte fields are big-endian.
 * Counterpart of fog/mqttsn.py.
 */
#ifndef MQTTSN_H_
#define MQTTSN_H_

#include <stdint.h>

#define MQTTSN_ADVERTISE   0x00
#define MQTTSN_GWINFO      0x02
#define MQTTSN_CONNECT     0x04
#define MQTTSN_CONNACK     0x05
#define MQTTSN_REGISTER    0x0A
#define MQTTSN_REGACK      0x0B
#define MQTTSN_PUBLISH     0x0C
#define MQTTSN_PUBACK      0x0D
#define MQTTSN_PINGREQ     0x16
#define MQTTSN_PINGRESP    0x17
#define MQTTSN_DISCONNECT  0x18

#define MQTTSN_FLAG_CLEAN_SESSION  0x04
#define MQTTSN_PROTOCOL_ID         0x01
#define MQTTSN_RC_ACCEPTED         0x00
#define MQTTSN_RC_INVALID_TOPIC    0x02
#define MQTTSN_FLAG_DUP            0x80      /* bit 7 (SPEC §3.3) */
#define MQTTSN_FLAG_QOS1           0x20      /* bits 6-5 = 01 */

#define MQTTSN_SENSOR_DATA_LEN     12        /* SPEC §3.6 */

/* Fields of a received message; only the ones its type carries are set. */
struct mqttsn_msg {
  uint8_t type;
  uint8_t return_code;
  uint16_t topic_id;
  uint16_t msg_id;
  uint8_t gw_id;           /* GWINFO, ADVERTISE */
  uint16_t duration;       /* ADVERTISE: seconds until the next one (unused for now) */
  uint8_t gw_addr[16];     /* GWINFO: IPv6 of the new broker, network order (#D3) */
};

/* Builders: return the message length, or 0 if it does not fit in `size`. */
uint16_t mqttsn_build_connect(uint8_t *buf, uint16_t size, const char *client_id,
                              uint16_t duration, uint8_t flags);
uint16_t mqttsn_build_register(uint8_t *buf, uint16_t size, uint16_t msg_id,
                               const char *topic_name);
uint16_t mqttsn_build_publish(uint8_t *buf, uint16_t size, uint8_t flags, uint16_t topic_id,
                              uint16_t msg_id, const uint8_t *data, uint16_t data_len);
uint16_t mqttsn_build_pingreq(uint8_t *buf, uint16_t size);
uint16_t mqttsn_build_disconnect(uint8_t *buf, uint16_t size);

/* SPEC §3.6 payload: node_id(2) | seq(4) | ts_ms(4) | value(int16). Writes 12 bytes. */
void mqttsn_pack_sensor_data(uint8_t *buf, uint16_t node_id, uint32_t seq,
                             uint32_t ts_ms, int16_t value);

/* Parse one datagram. Returns NULL on success, else a short reason (SPEC §8 drop reason). */
const char *mqttsn_parse(const uint8_t *data, uint16_t len, struct mqttsn_msg *out);

const char *mqttsn_type_name(uint8_t type);

#endif /* MQTTSN_H_ */
