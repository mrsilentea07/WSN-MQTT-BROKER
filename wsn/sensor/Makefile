# MQTT-SN sensor (SPEC §3): client state machine on top of Contiki-NG.
CONTIKI_PROJECT = sensor
all: $(CONTIKI_PROJECT)

PROJECT_SOURCEFILES += mqttsn.c

# 0 = MIG (keep the session on redirect), 1 = B1 (full reconnect). Cooja runs make with its
# own environment, so the value comes from build/.full_reconnect, written by
# docker/cooja-start.sh (which also cleans build/ when it changes). By hand: make FULL_RECONNECT=1
SENSOR_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))
FULL_RECONNECT ?= $(shell cat $(SENSOR_DIR)build/.full_reconnect 2>/dev/null || echo 0)
CFLAGS += -DMQTTSN_FULL_RECONNECT=$(FULL_RECONNECT)

# Repo and contiki-ng are siblings in $HOME (host) and in /home/user (container).
CONTIKI ?= ../../../contiki-ng
include $(CONTIKI)/Makefile.include
