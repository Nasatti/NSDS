#include "contiki.h"
#include "net/routing/routing.h"
#include "net/netstack.h"
#include "net/ipv6/simple-udp.h"
#include "protocol.h"

#include "sys/log.h"
#define LOG_MODULE "Server"
#define LOG_LEVEL LOG_LEVEL_INFO

/* Delay between immediate reply and deferred reply (UDP outgoing queue = 1) */
#define DEFERRED_REPLY_DELAY (CLOCK_SECOND / 2)

static struct simple_udp_connection udp_conn;

/* Shared 1-slot buffer state */
static uint8_t buffer_full = 0;
static int32_t buffer_value = 0;

/* At most one suspended push */
static uint8_t push_pending = 0;
static int32_t pending_push_value = 0;
static uip_ipaddr_t pending_push_addr;

/* At most one suspended pull */
static uint8_t pull_pending = 0;
static uip_ipaddr_t pending_pull_addr;

/* Deferred reply sent by reply_process to avoid dropping UDP packets */
static uint8_t deferred_active = 0;
static pc_response_t deferred_res;
static uip_ipaddr_t deferred_addr;

PROCESS(udp_server_process, "PC UDP Server");
PROCESS(reply_process, "PC Deferred Reply");
AUTOSTART_PROCESSES(&udp_server_process, &reply_process);
/*---------------------------------------------------------------------------*/
static void
schedule_deferred_reply(uint8_t type, int32_t value, const uip_ipaddr_t *dest)
{
  deferred_res.type = type;
  deferred_res.value = value;
  uip_ipaddr_copy(&deferred_addr, dest);
  deferred_active = 1;
  process_poll(&reply_process);
}
/*---------------------------------------------------------------------------*/
static void
handle_push(const uip_ipaddr_t *sender_addr, int32_t value)
{
  pc_response_t res;

  LOG_INFO("Received PUSH(%ld) from ", (long)value);
  LOG_INFO_6ADDR(sender_addr);
  LOG_INFO_("\n");

  if(!buffer_full) {
    /* Insert value into buffer and confirm push immediately */
    buffer_value = value;
    buffer_full = 1;

    res.type = RES_PUSH_DONE;
    res.value = value;
    LOG_INFO("Buffer filled with %ld -> replying PUSH_DONE\n", (long)value);
    simple_udp_sendto(&udp_conn, &res, sizeof(res), sender_addr);

    /* If a pull was suspended on an empty buffer, complete it now */
    if(pull_pending) {
      int32_t pulled = buffer_value;
      buffer_full = 0;
      pull_pending = 0;
      LOG_INFO("Waking suspended PULL with value %ld (buffer now empty)\n",
               (long)pulled);
      schedule_deferred_reply(RES_PULL_DONE, pulled, &pending_pull_addr);
    }
  } else {
    /* Buffer is full: retain push request and notify producer it is suspended */
    push_pending = 1;
    pending_push_value = value;
    uip_ipaddr_copy(&pending_push_addr, sender_addr);

    res.type = RES_PUSH_SUSPENDED;
    res.value = value;
    LOG_INFO("Buffer full (%ld) -> PUSH(%ld) SUSPENDED\n",
             (long)buffer_value, (long)value);
    simple_udp_sendto(&udp_conn, &res, sizeof(res), sender_addr);
  }
}
/*---------------------------------------------------------------------------*/
static void
handle_pull(const uip_ipaddr_t *sender_addr)
{
  pc_response_t res;

  LOG_INFO("Received PULL() from ");
  LOG_INFO_6ADDR(sender_addr);
  LOG_INFO_("\n");

  if(buffer_full) {
    /* Remove value from buffer and return it immediately */
    int32_t pulled = buffer_value;
    buffer_full = 0;

    res.type = RES_PULL_DONE;
    res.value = pulled;
    LOG_INFO("Returning %ld -> replying PULL_DONE\n", (long)pulled);
    simple_udp_sendto(&udp_conn, &res, sizeof(res), sender_addr);

    /* If a push was suspended on a full buffer, store its value and complete it */
    if(push_pending) {
      buffer_value = pending_push_value;
      buffer_full = 1;
      push_pending = 0;
      LOG_INFO("Waking suspended PUSH(%ld) (buffer now contains %ld)\n",
               (long)buffer_value, (long)buffer_value);
      schedule_deferred_reply(RES_PUSH_DONE, buffer_value, &pending_push_addr);
    }
  } else {
    /* Buffer is empty: retain pull request and notify consumer it is suspended */
    pull_pending = 1;
    uip_ipaddr_copy(&pending_pull_addr, sender_addr);

    res.type = RES_PULL_SUSPENDED;
    res.value = 0;
    LOG_INFO("Buffer empty -> PULL() SUSPENDED\n");
    simple_udp_sendto(&udp_conn, &res, sizeof(res), sender_addr);
  }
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
  pc_request_t req;

  if(datalen != sizeof(pc_request_t)) {
    LOG_WARN("Ignoring packet with unexpected size: %u\n", datalen);
    return;
  }

  req = *(const pc_request_t *)data;

  if(req.type == REQ_PUSH) {
    handle_push(sender_addr, req.value);
  } else if(req.type == REQ_PULL) {
    handle_pull(sender_addr);
  } else {
    LOG_WARN("Unknown request type: %u\n", req.type);
  }
}
/*---------------------------------------------------------------------------*/
PROCESS_THREAD(udp_server_process, ev, data)
{
  PROCESS_BEGIN();

  NETSTACK_ROUTING.root_start();
  simple_udp_register(&udp_conn, UDP_SERVER_PORT, NULL,
                      UDP_CLIENT_PORT, udp_rx_callback);

  LOG_INFO("Producer-Consumer server started as RPL root\n");

  PROCESS_END();
}
/*---------------------------------------------------------------------------*/
PROCESS_THREAD(reply_process, ev, data)
{
  static struct etimer delay_timer;

  PROCESS_BEGIN();

  while(1) {
    PROCESS_WAIT_EVENT_UNTIL(ev == PROCESS_EVENT_POLL && deferred_active);

    etimer_set(&delay_timer, DEFERRED_REPLY_DELAY);
    PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&delay_timer));

    LOG_INFO("Sending deferred reply type=%u val=%ld to ",
             deferred_res.type, (long)deferred_res.value);
    LOG_INFO_6ADDR(&deferred_addr);
    LOG_INFO_("\n");

    simple_udp_sendto(&udp_conn, &deferred_res, sizeof(deferred_res),
                      &deferred_addr);
    deferred_active = 0;
  }

  PROCESS_END();
}
/*---------------------------------------------------------------------------*/
