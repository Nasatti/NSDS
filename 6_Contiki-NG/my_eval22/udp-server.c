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
#define MAX_RECEIVERS   10
#define MAX_READINGS    10

#define ALERT_INTERVAL  (4 * CLOCK_SECOND)
#define ALERT_THRESHOLD 19

static struct simple_udp_connection udp_conn;

static unsigned readings[MAX_READINGS];
static unsigned next_reading = 0;

/* TODO 1: dichiara qui:
   - l'array degli indirizzi IPv6 dei client conosciuti (MAX_RECEIVERS)
   - il contatore known_receivers
   - eventuali variabili per il trigger dell'alert (es. flag alert o evento) */

  static uip_ipaddr_t receivers[MAX_RECEIVERS];
  static unsigned known_receivers = 0;
  static int alert = 0;
  
PROCESS(udp_server_process, "UDP server");
/* TODO 2: dichiara il secondo protothread udp_alert_process e aggiungilo ad AUTOSTART_PROCESSES */
PROCESS(udp_alert_process, "UDP alert process");
AUTOSTART_PROCESSES(&udp_server_process, &udp_alert_process);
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
  unsigned reading = *(const unsigned *)data;
  LOG_INFO("Received reading %u from ", reading);
  LOG_INFO_6ADDR(sender_addr);
  LOG_INFO_("\n");

  /* TODO 3: controlla se sender_addr è già in receivers (uip_ipaddr_cmp).
     Se non c'è e c'è spazio (< MAX_RECEIVERS), salvalo con uip_ipaddr_copy
     e incrementa known_receivers. */
  int found = 0;
  //scorer solo indirizzi già salvati
  for(int  i = 0; i < known_receivers; i++){
    //confronta indirizzi ip
    if(uip_ipaddr_cmp(&receivers[i], sender_addr)){
      found = 1;
      break;
    }
  }

  //se non c'è aggiungi il cliente
  if(!found && known_receivers < MAX_RECEIVERS) {
    uip_ipaddr_copy(&receivers[known_receivers], sender_addr);
    known_receivers++;
  }

  /* Salva lettura nel buffer circolare (già pronto) */
  readings[next_reading++] = reading;
  if(next_reading == MAX_READINGS) {
    next_reading = 0;
  }

  /* Calcola media (già pronto) */
  unsigned sum = 0;
  unsigned no = 0;
  for(int i = 0; i < MAX_READINGS; i++) {
    if(readings[i] != 0) {
      sum += readings[i];
      no++;
    }
  }
  float average = ((float)sum) / no;
  LOG_INFO("Current average is %f\n", average);

  /* TODO 4: se average > ALERT_THRESHOLD, segnala a udp_alert_process di
     inviare gli8 alert (es. alert = 1; process_poll(&udp_alert_process);
     oppure process_post). */
  if(average > ALERT_THRESHOLD && !alert){
    alert = 1;
    //risveglia udp_alert
    process_poll(&udp_alert_process);
  }
}
/*---------------------------------------------------------------------------*/
PROCESS_THREAD(udp_server_process, ev, data)
{
  PROCESS_BEGIN();

  NETSTACK_ROUTING.root_start();
  simple_udp_register(&udp_conn, UDP_SERVER_PORT, NULL,
                      UDP_CLIENT_PORT, udp_rx_callback);

  PROCESS_END();
}
/*---------------------------------------------------------------------------*/
/* TODO 5: scrivi PROCESS_THREAD(udp_alert_process, ev, data):
   - aspetta che scatti l'alert
   - scorre tutti i client in receivers[0 .. known_receivers - 1]
   - PRIMA di ogni simple_udp_sendto, aspetta un piccolo intervallo casuale
     con etimer (stagger_timer, random_rand() % ALERT_INTERVAL) così la coda
     UDP di dimensione 1 non perde pacchetti!
   - rimette alert = 0 alla fine del giro */

PROCESS_THREAD(udp_alert_process, ev, data){

  static struct etimer stagger_timer;
  static unsigned i;

  PROCESS_BEGIN();

  while(1){
    PROCESS_WAIT_EVENT_UNTIL(ev == PROCESS_EVENT_POLL && alert);
    LOG_INFO("Average exceeded threshold, sending alerts...\n");

    for(i = 0; i < known_receivers; i++){
      etimer_set(&stagger_timer, random_rand() % ALERT_INTERVAL);

      PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&stagger_timer));

      LOG_INFO("Sending alert to ");
      LOG_INFO_6ADDR(&receivers[i]);
      LOG_INFO_("\n");

      simple_udp_sendto(&udp_conn, "ALERT", sizeof("ALERT"), &receivers[i]);

    }
    alert = 0;
  }
  
  PROCESS_END();
}
