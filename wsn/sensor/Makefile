# MQTT-SN sensor (SPEC §3): client state machine on top of Contiki-NG.
CONTIKI_PROJECT = sensor
all: $(CONTIKI_PROJECT)

PROJECT_SOURCEFILES += mqttsn.c

# Build options. Cooja runs make with its own environment, so each value comes from a stamp
# file build/.<name>, written by docker/cooja-start.sh (which also cleans build/ when one
# changes). By hand: make FULL_RECONNECT=1 PUBLISH_QOS=0
#   FULL_RECONNECT  0 = MIG (keep the session on redirect), 1 = B1 (full reconnect)
#   PUBLISH_QOS     0 or 1 (SPEC §3.6)
#   PUBLISH_INTERVAL_S  seconds between PUBLISHes (default 10, Sweep 1)
SENSOR_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))
FULL_RECONNECT ?= $(shell cat $(SENSOR_DIR)build/.full_reconnect 2>/dev/null || echo 0)
PUBLISH_QOS ?= $(shell cat $(SENSOR_DIR)build/.publish_qos 2>/dev/null || echo 1)
PUBLISH_INTERVAL_S ?= $(shell cat $(SENSOR_DIR)build/.publish_interval_s 2>/dev/null || echo 10)
CFLAGS += -DMQTTSN_FULL_RECONNECT=$(FULL_RECONNECT) -DPUBLISH_QOS=$(PUBLISH_QOS) -DPUBLISH_INTERVAL_S=$(PUBLISH_INTERVAL_S)

# Repo and contiki-ng are siblings in $HOME (host) and in /home/user (container).
CONTIKI ?= ../../../contiki-ng
include $(CONTIKI)/Makefile.include
