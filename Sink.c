#include "contiki.h"
#include "sys/clock.h"
#include "net/ip/uip.h"
#include "net/ipv6/uip-ds6.h"
#include "net/ip/uip-debug.h"
#include "net/rpl/rpl.h"
#include "simple-udp.h"
#include "servreg-hack.h"
#include "dev/serial-line.h"

#include <stdio.h>
#include <string.h>

#define UDP_PORT 1234
#define SERVICE_ID 190

#define MAX_HISTORY 5
#define MAX_NODES 10
#define MSG_LEN 64

static struct simple_udp_connection unicast_connection;

/* Tabela para associar o ID da sala ao seu endereco IPv6 */
struct sensor_node {
  uint16_t id;
  uip_ipaddr_t ipaddr;
  uint8_t used;
};
static struct sensor_node known_nodes[MAX_NODES];

/* Buffer circular para as ultimas 5 notificacoes */
static char alarm_history[MAX_HISTORY][MSG_LEN];
static int history_head = 0;
static int history_count = 0;

/*---------------------------------------------------------------------------*/
PROCESS(unicast_receiver_process, "Sink receiver and console process");
AUTOSTART_PROCESSES(&unicast_receiver_process);
/*---------------------------------------------------------------------------*/
static void
register_node(uint16_t nid, const uip_ipaddr_t *addr)
{
  int i;
  /* Atualiza IP se o no ja estiver registado */
  for(i = 0; i < MAX_NODES; i++) {
    if(known_nodes[i].used && known_nodes[i].id == nid) {
      uip_ipaddr_copy(&known_nodes[i].ipaddr, addr);
      return;
    }
  }
  /* Caso contrario, guarda numa posicao livre */
  for(i = 0; i < MAX_NODES; i++) {
    if(!known_nodes[i].used) {
      known_nodes[i].id = nid;
      uip_ipaddr_copy(&known_nodes[i].ipaddr, addr);
      known_nodes[i].used = 1;
      printf("[Sink] Novo no registado: ID %u\n", nid);
      return;
    }
  }
}
/*---------------------------------------------------------------------------*/
static void
add_to_history(const char *entry)
{
  strncpy(alarm_history[history_head], entry, MSG_LEN - 1);
  alarm_history[history_head][MSG_LEN - 1] = '\0';
  history_head = (history_head + 1) % MAX_HISTORY;
  if(history_count < MAX_HISTORY) {
    history_count++;
  }
}
/*---------------------------------------------------------------------------*/
static void
print_history(void)
{
  int i, idx, start;
  printf("\n=== Ultimas %d Notificacoes ===\n", history_count);
  if(history_count == 0) {
    printf("(sem notificacoes)\n");
  } else {
    start = (history_count < MAX_HISTORY) ? 0 : history_head;
    for(i = 0; i < history_count; i++) {
      idx = (start + i) % MAX_HISTORY;
      printf("%d) %s\n", i + 1, alarm_history[idx]);
    }
  }
  printf("===============================\n");
}
/*---------------------------------------------------------------------------*/
static void
send_command_to_node(uint16_t target_id, const char *cmd)
{
  int i, sent = 0;
  for(i = 0; i < MAX_NODES; i++) {
    if(known_nodes[i].used && (target_id == 0 || known_nodes[i].id == target_id)) {
      simple_udp_sendto(&unicast_connection, cmd, strlen(cmd) + 1,
                        &known_nodes[i].ipaddr);
      printf("[Sink] Enviado '%s' para No %u\n", cmd, known_nodes[i].id);
      sent = 1;
    }
  }
  if(!sent) {
    printf("[Sink] No %u nao encontrado (aguarde um alarme desse no).\n", target_id);
  }
}
/*---------------------------------------------------------------------------*/
static void
receiver(struct simple_udp_connection *c,
         const uip_ipaddr_t *sender_addr,
         uint16_t sender_port,
         const uip_ipaddr_t *receiver_addr,
         uint16_t receiver_port,
         const uint8_t *data,
         uint16_t datalen)
{
  char msg[MSG_LEN];
  char log_entry[MSG_LEN];
  unsigned int nid, pres;
  int temp;
  uint16_t len = (datalen < MSG_LEN - 1) ? datalen : (MSG_LEN - 1);

  memcpy(msg, data, len);
  msg[len] = '\0';

  /* Formato esperado do source: "ALARM <node_id> <temp> <pres>" */
  if(sscanf(msg, "ALARM %u %d %u", &nid, &temp, &pres) == 3) {
    register_node((uint16_t)nid, sender_addr);
    snprintf(log_entry, sizeof(log_entry), "[t=%lus] Sala %u | Temp=%dC | Pres=%u",
             (unsigned long)clock_seconds(), nid, temp, pres);
    add_to_history(log_entry);
    printf("[Sink] ALARME: %s\n", log_entry);
  } else {
    printf("[Sink] Mensagem recebida: '%s'\n", msg);
  }
}
/*---------------------------------------------------------------------------*/
static uip_ipaddr_t *
set_global_address(void)
{
  static uip_ipaddr_t ipaddr;
  int i;
  uint8_t state;

  uip_ip6addr(&ipaddr, 0xaaaa, 0, 0, 0, 0, 0, 0, 0);
  uip_ds6_set_addr_iid(&ipaddr, &uip_lladdr);
  uip_ds6_addr_add(&ipaddr, 0, ADDR_AUTOCONF);

  printf("IPv6 addresses: ");
  for(i = 0; i < UIP_DS6_ADDR_NB; i++) {
    state = uip_ds6_if.addr_list[i].state;
    if(uip_ds6_if.addr_list[i].isused &&
       (state == ADDR_TENTATIVE || state == ADDR_PREFERRED)) {
      uip_debug_ipaddr_print(&uip_ds6_if.addr_list[i].ipaddr);
      printf("\n");
    }
  }
  return &ipaddr;
}
/*---------------------------------------------------------------------------*/
static void
create_rpl_dag(uip_ipaddr_t *ipaddr)
{
  struct uip_ds6_addr *root_if;

  root_if = uip_ds6_addr_lookup(ipaddr);
  if(root_if != NULL) {
    rpl_dag_t *dag;
    uip_ipaddr_t prefix;

    rpl_set_root(RPL_DEFAULT_INSTANCE, ipaddr);
    dag = rpl_get_any_dag();
    uip_ip6addr(&prefix, 0xaaaa, 0, 0, 0, 0, 0, 0, 0);
    rpl_set_prefix(dag, &prefix, 64);
    PRINTF("created a new RPL dag\n");
  } else {
    PRINTF("failed to create a new RPL DAG\n");
  }
}
/*---------------------------------------------------------------------------*/
PROCESS_THREAD(unicast_receiver_process, ev, data)
{
  uip_ipaddr_t *ipaddr;
  char cmd_buf[MSG_LEN];

  PROCESS_BEGIN();

  servreg_hack_init();
  ipaddr = set_global_address();
  create_rpl_dag(ipaddr);
  servreg_hack_register(SERVICE_ID, ipaddr);

  simple_udp_register(&unicast_connection, UDP_PORT,
                      NULL, UDP_PORT, receiver);

  printf("\nComandos disponiveis na consola do Sink:\n");
  printf("  hist             -> ver ultimas 5 notificacoes\n");
  printf("  temp <id> <val>  -> definir limiar de temp (id=0 para todos)\n");
  printf("  alarm <id> <0|1> -> desativar/ativar alarmes (id=0 para todos)\n\n");

  while(1) {
    PROCESS_WAIT_EVENT();

    /* Evento disparado quando o utilizador escreve na porta serie */
    if(ev == serial_line_event_message && data != NULL) {
      char *line = (char *)data;
      unsigned int target_id;
      int val;

      if(strcmp(line, "hist") == 0) {
        print_history();
      } else if(sscanf(line, "temp %u %d", &target_id, &val) == 2) {
        snprintf(cmd_buf, sizeof(cmd_buf), "CMD TEMP %d", val);
        send_command_to_node((uint16_t)target_id, cmd_buf);
      } else if(sscanf(line, "alarm %u %d", &target_id, &val) == 2) {
        snprintf(cmd_buf, sizeof(cmd_buf), "CMD ALARM %d", val ? 1 : 0);
        send_command_to_node((uint16_t)target_id, cmd_buf);
      } else {
        printf("[Sink] Comando invalido: '%s'\n", line);
      }
    }
  }

  PROCESS_END();
}