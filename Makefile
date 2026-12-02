all: broadcast-example unicast-sender unicast-receiver
APPS=servreg-hack
CONTIKI=../contiki-3.0/

CONTIKI_WITH_IPV6 = 1
include $(CONTIKI)/Makefile.include
