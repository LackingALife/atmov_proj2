/*
 * Monitoring and Alarm System - no sensor/atuador (sala)
 *
 * Processos:
 *  - unicast_sender_process     : rede (HELLO periodico, envio de ALARM, receção de CMD)
 *  - temperature_process        : le a temperatura de X em X segundos, LED vermelho
 *  - presence_button_yellow_led : botao = presenca de pessoas, LED amarelo (luzes)
 *  - heartbeat_green_led        : LED verde pisca a cada segundo (atividade)
 *
 * Mensagens (texto, UDP porta 1234):
 *  source -> sink : "HELLO <id>"                 (registo / keep-alive)
 *                   "ALARM <id> <temp> <pres>"   (notificacao de alarme)
 *  sink -> source : "CMD TEMP <limiar>"
 *                   "CMD ALARM <0|1>"
 */

#include "contiki.h"
#include "lib/random.h"
#include "net/ip/uip-debug.h"
#include "net/ip/uip.h"
#include "net/ipv6/uip-ds6.h"
#include "net/rpl/rpl.h"
#include "sys/etimer.h"
#include "sys/node-id.h"

#include "servreg-hack.h"
#include "simple-udp.h"

#include "dev/button-sensor.h"
#include "dev/leds.h"
#include "lib/sensors.h"

#include <stdio.h>
#include <string.h>

#define UDP_PORT 1234
#define SERVICE_ID 190

#define HELLO_INTERVAL      (60 * CLOCK_SECOND)
#define TEMP_READ_INTERVAL  (5 * CLOCK_SECOND)
#define HEARTBEAT_INTERVAL  (1 * CLOCK_SECOND)

#define DEFAULT_TEMP_THRESHOLD 28
#define MSG_LEN 64

static struct simple_udp_connection unicast_connection;

/* Estado partilhado do no */
static int current_temp = 20;
static int temp_threshold = DEFAULT_TEMP_THRESHOLD;
static uint8_t temp_high = 0;        /* 1 se temp > limiar */
static uint8_t presence = 0;         /* 1 se ha pessoas na sala */
static uint8_t alarms_enabled = 1;   /* notificacoes para o sink ligadas? */

static process_event_t alarm_event;

/*---------------------------------------------------------------------------*/
PROCESS(unicast_sender_process, "Network process");
PROCESS(temperature_process, "Temperature monitor (red LED)");
PROCESS(presence_button_yellow_led, "Presence button (yellow LED)");
PROCESS(heartbeat_green_led, "Heartbeat (green LED)");
AUTOSTART_PROCESSES(&unicast_sender_process, &temperature_process,
                    &presence_button_yellow_led, &heartbeat_green_led);
/*---------------------------------------------------------------------------*/
/* Sensor de temperatura emulado (Cooja nao tem valores reais):
 * passeio aleatorio entre 15 e 40 C. Numa Sky real poderia usar-se o
 * sht11_sensor (SENSORS_ACTIVATE(sht11_sensor); valor = -39.6 + 0.01*raw). */
static int
read_temperature(void)
{
  int delta = (int)(random_rand() % 5) - 2; /* -2..+2 */
  current_temp += delta;
  if(current_temp < 15) {
    current_temp = 15;
  } else if(current_temp > 40) {
    current_temp = 40;
  }
  return current_temp;
}
/*---------------------------------------------------------------------------*/
/* Compara a temperatura com o limiar, atualiza o LED vermelho e, se a
 * situacao passou a "alta", pede o envio de um alarme. */
static void
evaluate_temperature(void)
{
  uint8_t high = (current_temp > temp_threshold);

  if(high) {
    leds_on(LEDS_RED);
  } else {
    leds_off(LEDS_RED);
  }

  if(high != temp_high) {
    temp_high = high;
    printf("[No %u] Temperatura %s (T=%dC, limiar=%dC)\n", node_id,
           high ? "ALTA" : "normal", current_temp, temp_threshold);
    if(high) {
      process_post(&unicast_sender_process, alarm_event, NULL);
    }
  }
}
/*---------------------------------------------------------------------------*/
static void
send_to_sink(const char *msg)
{
  uip_ipaddr_t *addr = servreg_hack_lookup(SERVICE_ID);

  /* O servreg-hack so anuncia o servico de 2 em 2 minutos (e propaga-se
   * salto a salto), por isso pode demorar. Enquanto nao chega, usa-se a
   * raiz do DAG RPL, que e o proprio sink (ver create_rpl_dag no Sink.c). */
  if(addr == NULL) {
    rpl_dag_t *dag = rpl_get_any_dag();
    if(dag != NULL && dag->joined) {
      addr = &dag->dag_id;
    }
  }

  if(addr == NULL) {
    printf("[No %u] Sink (servico %d) ainda nao encontrado\n", node_id, SERVICE_ID);
    return;
  }
  simple_udp_sendto(&unicast_connection, msg, strlen(msg) + 1, addr);
  printf("[No %u] Enviado: '%s'\n", node_id, msg);
}
/*---------------------------------------------------------------------------*/
/* Comandos vindos do sink */
static void
receiver(struct simple_udp_connection *c,
         const uip_ipaddr_t *sender_addr, uint16_t sender_port,
         const uip_ipaddr_t *receiver_addr, uint16_t receiver_port,
         const uint8_t *data, uint16_t datalen)
{
  char msg[MSG_LEN];
  int val;
  uint16_t len = (datalen < MSG_LEN - 1) ? datalen : (MSG_LEN - 1);

  memcpy(msg, data, len);
  msg[len] = '\0';

  if(sscanf(msg, "CMD TEMP %d", &val) == 1) {
    temp_threshold = val;
    printf("[No %u] Novo limiar de temperatura: %dC\n", node_id, temp_threshold);
    evaluate_temperature(); /* atualiza ja o LED vermelho */
  } else if(sscanf(msg, "CMD ALARM %d", &val) == 1) {
    alarms_enabled = val ? 1 : 0;
    printf("[No %u] Notificacoes de alarme %s\n", node_id,
           alarms_enabled ? "ATIVADAS" : "DESATIVADAS");
  } else {
    printf("[No %u] Mensagem desconhecida: '%s'\n", node_id, msg);
  }
}
/*---------------------------------------------------------------------------*/
static void
set_global_address(void)
{
  uip_ipaddr_t ipaddr;

  uip_ip6addr(&ipaddr, 0xaaaa, 0, 0, 0, 0, 0, 0, 0);
  uip_ds6_set_addr_iid(&ipaddr, &uip_lladdr);
  uip_ds6_addr_add(&ipaddr, 0, ADDR_AUTOCONF);
}
/*---------------------------------------------------------------------------*/
PROCESS_THREAD(unicast_sender_process, ev, data)
{
  static struct etimer hello_timer;
  char buf[MSG_LEN];

  PROCESS_BEGIN();

  alarm_event = process_alloc_event();

  servreg_hack_init();
  set_global_address();
  simple_udp_register(&unicast_connection, UDP_PORT, NULL, UDP_PORT, receiver);

  /* Primeiro HELLO com atraso aleatorio (dar tempo ao RPL e evitar colisoes) */
  etimer_set(&hello_timer, CLOCK_SECOND * 10 + random_rand() % (CLOCK_SECOND * 10));

  while(1) {
    PROCESS_WAIT_EVENT();

    if(ev == PROCESS_EVENT_TIMER && data == &hello_timer) {
      snprintf(buf, sizeof(buf), "HELLO %u", node_id);
      send_to_sink(buf);
      etimer_set(&hello_timer, HELLO_INTERVAL);

    } else if(ev == alarm_event) {
      if(!alarms_enabled) {
        printf("[No %u] Alarme nao enviado (notificacoes desativadas)\n", node_id);
        continue;
      }
      snprintf(buf, sizeof(buf), "ALARM %u %d %u", node_id, current_temp,
               (unsigned)presence);
      send_to_sink(buf);
    }
  }

  PROCESS_END();
}
/*---------------------------------------------------------------------------*/
PROCESS_THREAD(temperature_process, ev, data)
{
  static struct etimer temp_timer;

  PROCESS_BEGIN();

  etimer_set(&temp_timer, TEMP_READ_INTERVAL);

  while(1) {
    PROCESS_WAIT_EVENT_UNTIL(ev == PROCESS_EVENT_TIMER && data == &temp_timer);
    etimer_reset(&temp_timer);
    read_temperature();
    evaluate_temperature();
  }

  PROCESS_END();
}
/*---------------------------------------------------------------------------*/
/* Botao = sensor de presenca (cada clique alterna entre "ha pessoas" e
 * "sala vazia"). Luzes (LED amarelo) seguem a presenca. */
PROCESS_THREAD(presence_button_yellow_led, ev, data)
{
  PROCESS_BEGIN();

  SENSORS_ACTIVATE(button_sensor);

  while(1) {
    PROCESS_WAIT_EVENT_UNTIL(ev == sensors_event && data == &button_sensor);
    presence = !presence;
    if(presence) {
      leds_on(LEDS_YELLOW);
      printf("[No %u] Presenca detetada -> luzes ON\n", node_id);
      process_post(&unicast_sender_process, alarm_event, NULL);
    } else {
      leds_off(LEDS_YELLOW);
      printf("[No %u] Sala vazia -> luzes OFF\n", node_id);
    }
  }

  PROCESS_END();
}
/*---------------------------------------------------------------------------*/
PROCESS_THREAD(heartbeat_green_led, ev, data)
{
  static struct etimer heartbeat_timer;

  PROCESS_BEGIN();

  etimer_set(&heartbeat_timer, HEARTBEAT_INTERVAL);

  while(1) {
    PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&heartbeat_timer));
    etimer_reset(&heartbeat_timer);
    leds_toggle(LEDS_GREEN); /* sem printf: nao encher a consola */
  }

  PROCESS_END();
}
/*---------------------------------------------------------------------------*/
