# Check 4 (plan §2.5): sensor sends UDP to the fog-a echo and logs the reply.
CONTIKI_PROJECT = udp-client
all: $(CONTIKI_PROJECT)

# Repo and contiki-ng are siblings in $HOME (host) and in /home/user (container).
CONTIKI ?= ../../../../contiki-ng
include $(CONTIKI)/Makefile.include
