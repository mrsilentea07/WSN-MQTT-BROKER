# MQTT-SN sensor (SPEC §3): client state machine on top of Contiki-NG.
CONTIKI_PROJECT = sensor
all: $(CONTIKI_PROJECT)

PROJECT_SOURCEFILES += mqttsn.c

# Repo and contiki-ng are siblings in $HOME (host) and in /home/user (container).
CONTIKI ?= ../../../contiki-ng
include $(CONTIKI)/Makefile.include
