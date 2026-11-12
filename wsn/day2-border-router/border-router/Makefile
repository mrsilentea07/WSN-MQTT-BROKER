# Copy of contiki-ng/examples/rpl-border-router, kept outside the Contiki-NG tree.
CONTIKI_PROJECT = border-router
all: $(CONTIKI_PROJECT)

# Repo and contiki-ng are siblings in $HOME (host) and in /home/user (container).
CONTIKI ?= ../../../../contiki-ng

# The BR is either native or embedded, and in the latter case must support SLIP
PLATFORMS_EXCLUDE = z1

# Include RPL BR module
include $(CONTIKI)/Makefile.dir-variables
MODULES += $(CONTIKI_NG_SERVICES_DIR)/rpl-border-router
# Include webserver module
MODULES_REL += webserver

include $(CONTIKI)/Makefile.include
