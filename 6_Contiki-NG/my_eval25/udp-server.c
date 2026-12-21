#include "contiki.h"
#include "net/routing/routing.h"
#include "net/netstack.h"
#include "net/ipv6/simple-udp.h"

#include "sys/log.h"
#define LOG_MODULE "App"
#define LOG_LEVEL LOG_LEVEL_INFO

#define UDP_CLIENT_PORT 8765
#define UDP_SERVER_PORT 5678

#define READ  0
#define LOCK  1
#define WRITE 2

#define LOCK_TIMEOUT (5 * CLOCK_SECOND)

typedef struct {
  int command;
  int value;
} request_t;

typedef struct {
  int command;
  int status;
  int value;
} response_t;

static struct simple_udp_connection udp_conn;
static int value = 0;
static int is_locked = 0;
static uip_ipaddr_t lock_address;
static struct ctimer lock_timeout;

/*---------------------------------------------------------------------------*/
PROCESS(udp_server_process, "UDP server");
AUTOSTART_PROCESSES(&udp_server_process);
/*---------------------------------------------------------------------------*/
static void
release_lock_cb(void *data)
{
  LOG_INFO("Lock timeout expired, releasing lock.\n");
  is_locked = 0;
}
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
  if(datalen != sizeof(request_t)) {
    LOG_WARN("Unexpected packet size: %u\n", datalen);
    return;
  }

  request_t req = *(const request_t *)data;
  response_t res;

  if(req.command == READ) {
    LOG_INFO("READ from ");
    LOG_INFO_6ADDR(sender_addr);
    LOG_INFO_(" -> value=%d\n", value);

    res.command = READ;
    res.status = 200;
    res.value = value;
    simple_udp_sendto(&udp_conn, &res, sizeof(res), sender_addr);

  } else if(req.command == LOCK) {
    LOG_INFO("LOCK from ");
    LOG_INFO_6ADDR(sender_addr);
    LOG_INFO_("\n");

    if(!is_locked || uip_ipaddr_cmp(sender_addr, &lock_address)) {
      LOG_INFO("Lock granted.\n");
      is_locked = 1;
      uip_ipaddr_copy(&lock_address, sender_addr);
      ctimer_set(&lock_timeout, LOCK_TIMEOUT, release_lock_cb, NULL);
    } else {
      LOG_INFO("Lock denied (held by another client).\n");
    }

  } else if(req.command == WRITE) {
    LOG_INFO("WRITE (%d) from ", req.value);
    LOG_INFO_6ADDR(sender_addr);
    LOG_INFO_("\n");

    res.command = WRITE;
    if(is_locked && uip_ipaddr_cmp(sender_addr, &lock_address)) {
      LOG_INFO("Write granted.\n");
      value = req.value;
      is_locked = 0;
      ctimer_stop(&lock_timeout);
      res.status = 200;
    } else {
      LOG_INFO("Write denied (403).\n");
      res.status = 403;
    }
    res.value = value;
    simple_udp_sendto(&udp_conn, &res, sizeof(res), sender_addr);

  } else {
    LOG_WARN("Unknown command %d\n", req.command);
  }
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
/*---------------------------------------------------------------------------*/
