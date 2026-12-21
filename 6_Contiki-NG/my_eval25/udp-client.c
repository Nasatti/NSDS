#include "contiki.h"
#include "net/routing/routing.h"
#include "net/netstack.h"
#include "net/ipv6/simple-udp.h"
#include "random.h"

#include "sys/log.h"
#define LOG_MODULE "App"
#define LOG_LEVEL LOG_LEVEL_INFO

#define UDP_CLIENT_PORT 8765
#define UDP_SERVER_PORT 5678

#define READ 0
#define LOCK 1
#define WRITE 2

typedef struct {
  int command;
  int value;
} request_t;

typedef struct{
  int command;
  int status;
  int value;
} response_t;

static request_t req;

#define START_INTERVAL  (15 * CLOCK_SECOND)
#define SEND_INTERVAL   (60 * CLOCK_SECOND)

static struct simple_udp_connection udp_conn;

/*---------------------------------------------------------------------------*/
PROCESS(udp_client_process, "UDP client");
AUTOSTART_PROCESSES(&udp_client_process);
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
  response_t r = *(const response_t *)data;

  LOG_INFO("Response from ");
  LOG_INFO_6ADDR(sender_addr);
  if(r.command == READ) {
    LOG_INFO_(" -> READ value = %d (status %d)\n", r.value, r.status);
  } else if(r.command == WRITE) {
    LOG_INFO_(" -> WRITE status = %d\n", r.status);
  } else {
    LOG_INFO_(" -> cmd=%d status=%d\n", r.command, r.status);
  }
}
/*---------------------------------------------------------------------------*/
PROCESS_THREAD(udp_client_process, ev, data)
{
  static struct etimer periodic_timer;
  static int state = 0;
  static int next_val = 1;
  int wait_sec = 4;
  uip_ipaddr_t dest_ipaddr;

  PROCESS_BEGIN();

  /* Initialize UDP connection */
  simple_udp_register(&udp_conn, UDP_CLIENT_PORT, NULL,
                      UDP_SERVER_PORT, udp_rx_callback);

  etimer_set(&periodic_timer, random_rand() % SEND_INTERVAL);
  while(1) {
    PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&periodic_timer));

    if(NETSTACK_ROUTING.node_is_reachable() &&
       NETSTACK_ROUTING.get_root_ipaddr(&dest_ipaddr)) {

      if(state == 0) {
        req.command = LOCK;
        wait_sec = 2;              /* 1. LOCK -> tra 2s (prima del timeout 5s) faccio WRITE */
      } else if(state == 1) {
        req.command = WRITE;
        req.value = next_val++;
        wait_sec = 4;              /* 2. WRITE (deve riuscire!) */
      } else if(state == 2) {
        req.command = WRITE;
        req.value = next_val++;
        wait_sec = 4;              /* 3. WRITE senza lock (deve dare 403!) */
      } else if(state == 3) {
        req.command = READ;
        wait_sec = 4;              /* 4. READ (deve leggere il valore scritto al passo 2) */
      } else if(state == 4) {
        req.command = LOCK;
        wait_sec = 8;              /* 5. LOCK -> aspetto 8s (> 5s!) così il lock scade */
      } else if(state == 5) {
        req.command = WRITE;
        req.value = next_val++;
        wait_sec = 6;              /* 6. WRITE dopo timeout (deve dare 403!) */
      }

      LOG_INFO("State %d: sending cmd=%d", state, req.command);
      if(req.command == WRITE) {
        LOG_INFO_(" val=%d", req.value);
      }
      LOG_INFO_("\n");

      simple_udp_sendto(&udp_conn, &req, sizeof(request_t), &dest_ipaddr);
      state = (state + 1) % 6;
      etimer_set(&periodic_timer, wait_sec * CLOCK_SECOND);
    }
    else {
      LOG_INFO("Not reachable yet\n");
      etimer_set(&periodic_timer, 10 * CLOCK_SECOND);
    }
  }
  PROCESS_END();
}
/*---------------------------------------------------------------------------*/
