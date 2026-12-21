#include "contiki.h"
#include "net/routing/routing.h"
#include "net/netstack.h"
#include "net/ipv6/simple-udp.h"

#include "sys/log.h"
#define LOG_MODULE "App"
#define LOG_LEVEL LOG_LEVEL_INFO

#define UDP_CLIENT_PORT 8765
#define UDP_SERVER_PORT 5678

#define MAX_NODES       20
#define PRINT_INTERVAL  (60 * CLOCK_SECOND)
#define TIMEOUT_SECONDS (3 * 60)

typedef struct{
  uip_ipaddr_t node_id;
  uip_ipaddr_t parent_id;
  unsigned long last_seen;
  int active;
} node_entry_t;

static node_entry_t nodes[MAX_NODES];

static struct simple_udp_connection udp_conn;

/*---------------------------------------------------------------------------*/
PROCESS(udp_server_process, "UDP server");
PROCESS(udp_monitor_process, "UDP monitor");
AUTOSTART_PROCESSES(&udp_server_process, &udp_monitor_process);
/*---------------------------------------------------------------------------*/
static void
udp_rx_callback(struct simple_udp_connection *c,
                const uip_ipaddr_t *sender_addr,
                uint16_t sender_port,
                const uip_ipaddr_t *receiver_addr,
                uint16_t receiver_port,
                const uint8_t *data,
                uint16_t datalen)
{
  const uip_ipaddr_t *parent_addr = (const uip_ipaddr_t *)data;
  int found = 0;
  //primo slot disponibile
  int free_slot = -1;

  for(int i = 0; i < MAX_NODES; i++){
    if(nodes[i].active && uip_ipaddr_cmp(&nodes[i].node_id, sender_addr)){
      if(!uip_ipaddr_cmp(&nodes[i].parent_id, parent_addr)){
        LOG_INFO("Parent changed for ");
        LOG_INFO_6ADDR(sender_addr);
        LOG_INFO_("\n");
        uip_ipaddr_copy(&nodes[i].parent_id, parent_addr);
      }
      nodes[i].last_seen = clock_seconds();
      found = 1;
      break;
    }
    if(!nodes[i].active && free_slot == -1) {
      free_slot = i;
    }
  }

  if(!found && free_slot != -1){
    nodes[free_slot].active = 1;
    uip_ipaddr_copy(&nodes[free_slot].node_id, sender_addr);
    uip_ipaddr_copy(&nodes[free_slot].parent_id, parent_addr);
    nodes[free_slot].last_seen = clock_seconds();

    LOG_INFO("New node added: ");
    LOG_INFO_6ADDR(sender_addr);
    LOG_INFO_("\n");
  }


  LOG_INFO("Received request from ");
  LOG_INFO_6ADDR(sender_addr);
  LOG_INFO_("\n");
}
/*---------------------------------------------------------------------------*/
PROCESS_THREAD(udp_server_process, ev, data)
{
  PROCESS_BEGIN();

  /* Initialize DAG root */
  NETSTACK_ROUTING.root_start();

  /* Initialize UDP connection */
  simple_udp_register(&udp_conn, UDP_SERVER_PORT, NULL,
                      UDP_CLIENT_PORT, udp_rx_callback);

  PROCESS_END();
}

PROCESS_THREAD(udp_monitor_process, ev, data)
{

  static struct etimer print_timer;

  PROCESS_BEGIN();

  etimer_set(&print_timer, PRINT_INTERVAL);

  while(1){
    PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&print_timer));

    unsigned long now = clock_seconds();
    int active_count = 0;

    LOG_INFO("=== RPL Topology (t=%lu s) ===\n", now);

    for(int i = 0; i < MAX_NODES; i++){
      if(nodes[i].active){
        if((now - nodes[i].last_seen) >= TIMEOUT_SECONDS){
          LOG_INFO("Removing stale node: ");
          LOG_INFO_6ADDR(&nodes[i].node_id);
          LOG_INFO_("\n");
          nodes[i].active = 0;
        }
        else{
          active_count++;
          LOG_INFO("Node ");
          LOG_INFO_6ADDR(&nodes[i].node_id);
          LOG_INFO_(" -> Parent ");
          LOG_INFO_6ADDR(&nodes[i].parent_id);
          LOG_INFO_(" (last seen %lu s ago)\n", now - nodes[i].last_seen);
        }
      }
    }
    LOG_INFO("Total active nodes: %d\n", active_count);
    etimer_reset(&print_timer);
  }

  PROCESS_END();
}
/*---------------------------------------------------------------------------*/
