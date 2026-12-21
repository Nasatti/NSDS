#include "contiki.h"
#include "net/routing/routing.h"
#include "net/netstack.h"
#include "net/ipv6/simple-udp.h"
#include "random.h"
#include "protocol.h"

#include "sys/log.h"
#define LOG_MODULE "Consumer"
#define LOG_LEVEL LOG_LEVEL_INFO

#define RETRY_INTERVAL   (5 * CLOCK_SECOND)
#define MIN_OP_INTERVAL  (2 * CLOCK_SECOND)
#define OP_INTERVAL_SPAN (6 * CLOCK_SECOND)

static struct simple_udp_connection udp_conn;
static process_event_t done_event;
static uint8_t suspended = 0;

PROCESS(consumer_process, "PC Consumer Client");
AUTOSTART_PROCESSES(&consumer_process);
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
  pc_response_t res;

  if(datalen != sizeof(pc_response_t)) {
    LOG_WARN("Ignoring packet with unexpected size: %u\n", datalen);
    return;
  }

  res = *(const pc_response_t *)data;

  if(res.type == RES_PULL_SUSPENDED) {
    suspended = 1;
    LOG_INFO("PULL() SUSPENDED by server - waiting for value\n");
  } else if(res.type == RES_PULL_DONE) {
    suspended = 0;
    LOG_INFO("PULL() COMPLETED -> got value %ld\n", (long)res.value);
    process_post(&consumer_process, done_event, NULL);
  } else {
    LOG_WARN("Unexpected response type: %u\n", res.type);
  }
}
/*---------------------------------------------------------------------------*/
PROCESS_THREAD(consumer_process, ev, data)
{
  static struct etimer op_timer;
  static pc_request_t req;
  uip_ipaddr_t dest_ipaddr;

  PROCESS_BEGIN();

  done_event = process_alloc_event();
  simple_udp_register(&udp_conn, UDP_CLIENT_PORT, NULL,
                      UDP_SERVER_PORT, udp_rx_callback);

  /* Wait until the RPL root is reachable */
  while(!NETSTACK_ROUTING.node_is_reachable() ||
        !NETSTACK_ROUTING.get_root_ipaddr(&dest_ipaddr)) {
    LOG_INFO("Server not reachable yet\n");
    etimer_set(&op_timer, RETRY_INTERVAL);
    PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&op_timer));
  }

  while(1) {
    /* Schedule next PULL with a random timer (only when not suspended) */
    etimer_set(&op_timer, MIN_OP_INTERVAL + (random_rand() % OP_INTERVAL_SPAN));
    PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&op_timer));

    if(NETSTACK_ROUTING.node_is_reachable() &&
       NETSTACK_ROUTING.get_root_ipaddr(&dest_ipaddr)) {
      req.type = REQ_PULL;
      req.value = 0;

      LOG_INFO("Sending PULL() to ");
      LOG_INFO_6ADDR(&dest_ipaddr);
      LOG_INFO_("\n");

      simple_udp_sendto(&udp_conn, &req, sizeof(req), &dest_ipaddr);

      /* Wait for server completion (even if temporarily suspended) */
      PROCESS_WAIT_EVENT_UNTIL(ev == done_event);
    }
  }

  PROCESS_END();
}
/*---------------------------------------------------------------------------*/
