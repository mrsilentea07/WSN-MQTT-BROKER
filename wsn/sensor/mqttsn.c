#include "mqttsn.h"
#include <string.h>

static void
put16(uint8_t *p, uint16_t v)
{
  p[0] = (v >> 8) & 0xff;
  p[1] = v & 0xff;
}

static void
put32(uint8_t *p, uint32_t v)
{
  put16(&p[0], v >> 16);
  put16(&p[2], v & 0xffff);
}

static uint16_t
get16(const uint8_t *p)
{
  return ((uint16_t)p[0] << 8) | p[1];
}
/*---------------------------------------------------------------------------*/
/* CONNECT: Len | 04 | Flags | ProtocolId | Duration(2) | ClientId(1-23) */
uint16_t
mqttsn_build_connect(uint8_t *buf, uint16_t size, const char *client_id,
                     uint16_t duration, uint8_t flags)
{
  uint16_t n = strlen(client_id);
  uint16_t len = 6 + n;
  if(n < 1 || n > 23 || len > size) {
    return 0;
  }
  buf[0] = len;
  buf[1] = MQTTSN_CONNECT;
  buf[2] = flags;
  buf[3] = MQTTSN_PROTOCOL_ID;
  put16(&buf[4], duration);
  memcpy(&buf[6], client_id, n);
  return len;
}
/*---------------------------------------------------------------------------*/
/* REGISTER: Len | 0A | TopicId(2)=0 | MsgId(2) | TopicName */
uint16_t
mqttsn_build_register(uint8_t *buf, uint16_t size, uint16_t msg_id, const char *topic_name)
{
  uint16_t n = strlen(topic_name);
  uint16_t len = 6 + n;
  if(n < 1 || len > size || len > 255) {
    return 0;
  }
  buf[0] = len;
  buf[1] = MQTTSN_REGISTER;
  put16(&buf[2], 0);
  put16(&buf[4], msg_id);
  memcpy(&buf[6], topic_name, n);
  return len;
}
/*---------------------------------------------------------------------------*/
/* PUBLISH: Len | 0C | Flags | TopicId(2) | MsgId(2) | Data */
uint16_t
mqttsn_build_publish(uint8_t *buf, uint16_t size, uint8_t flags, uint16_t topic_id,
                     uint16_t msg_id, const uint8_t *data, uint16_t data_len)
{
  uint16_t len = 7 + data_len;
  if(len > size || len > 255) {
    return 0;
  }
  buf[0] = len;
  buf[1] = MQTTSN_PUBLISH;
  buf[2] = flags;
  put16(&buf[3], topic_id);
  put16(&buf[5], msg_id);
  memcpy(&buf[7], data, data_len);
  return len;
}

void
mqttsn_pack_sensor_data(uint8_t *buf, uint16_t node_id, uint32_t seq,
                        uint32_t ts_ms, int16_t value)
{
  put16(&buf[0], node_id);
  put32(&buf[2], seq);
  put32(&buf[6], ts_ms);
  put16(&buf[10], (uint16_t)value);        /* two's complement, as Python ">h" */
}
/*---------------------------------------------------------------------------*/
static uint16_t
build_header_only(uint8_t *buf, uint16_t size, uint8_t type)
{
  if(size < 2) {
    return 0;
  }
  buf[0] = 2;
  buf[1] = type;
  return 2;
}

uint16_t
mqttsn_build_pingreq(uint8_t *buf, uint16_t size)
{
  return build_header_only(buf, size, MQTTSN_PINGREQ);
}

uint16_t
mqttsn_build_disconnect(uint8_t *buf, uint16_t size)
{
  return build_header_only(buf, size, MQTTSN_DISCONNECT);
}
/*---------------------------------------------------------------------------*/
const char *
mqttsn_parse(const uint8_t *data, uint16_t len, struct mqttsn_msg *out)
{
  if(len < 2) {
    return "too_short";
  }
  if(data[0] == 0x01) {
    return "long_header";            /* 3-byte header is not used (SPEC §3.1) */
  }
  if(data[0] != len) {
    return "bad_length";
  }
  memset(out, 0, sizeof(*out));
  out->type = data[1];
  switch(out->type) {
  case MQTTSN_ADVERTISE:             /* 05 | 00 | GwId | Duration(2) */
    if(len != 5) {
      return "bad_length";
    }
    out->gw_id = data[2];
    out->duration = get16(&data[3]);
    return NULL;
  case MQTTSN_GWINFO:                /* 13 | 02 | GwId | GwAdd(16)  (SPEC §3.4, #D3) */
    if(len != 19) {
      return "bad_length";
    }
    out->gw_id = data[2];
    memcpy(out->gw_addr, &data[3], 16);
    return NULL;
  case MQTTSN_CONNACK:               /* 03 | 05 | ReturnCode */
    if(len != 3) {
      return "bad_length";
    }
    out->return_code = data[2];
    return NULL;
  case MQTTSN_REGACK:                /* 07 | 0B | TopicId | MsgId | ReturnCode */
  case MQTTSN_PUBACK:                /* 07 | 0D | TopicId | MsgId | ReturnCode */
    if(len != 7) {
      return "bad_length";
    }
    out->topic_id = get16(&data[2]);
    out->msg_id = get16(&data[4]);
    out->return_code = data[6];
    return NULL;
  case MQTTSN_PINGRESP:              /* 02 | 17 */
  case MQTTSN_DISCONNECT:            /* 02 | 18 */
    return len == 2 ? NULL : "bad_length";
  default:
    return "unsupported_type";
  }
}
/*---------------------------------------------------------------------------*/
const char *
mqttsn_type_name(uint8_t type)
{
  switch(type) {
  case MQTTSN_ADVERTISE: return "ADVERTISE";
  case MQTTSN_GWINFO: return "GWINFO";
  case MQTTSN_CONNECT: return "CONNECT";
  case MQTTSN_CONNACK: return "CONNACK";
  case MQTTSN_REGISTER: return "REGISTER";
  case MQTTSN_REGACK: return "REGACK";
  case MQTTSN_PUBLISH: return "PUBLISH";
  case MQTTSN_PUBACK: return "PUBACK";
  case MQTTSN_PINGREQ: return "PINGREQ";
  case MQTTSN_PINGRESP: return "PINGRESP";
  case MQTTSN_DISCONNECT: return "DISCONNECT";
  default: return "OTHER";
  }
}
