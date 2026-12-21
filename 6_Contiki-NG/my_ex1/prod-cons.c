#include "contiki.h"
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

#define LEN 3
#define MAX_DELAY 2

/*---------------------------------------------------------------------------*/
PROCESS(producer_process, "Producer process");
PROCESS(consumer_process, "Consumer process");
AUTOSTART_PROCESSES(&producer_process, &consumer_process);
/*---------------------------------------------------------------------------*/
/* TODO: dichiara qui gli eventi custom (process_event_t) e la coda condivisa */
static process_event_t ev_pushed, ev_pulled;
static int queue[LEN];
static int count = 0;

static void print_queue(void) {
  printf("   Coda (%d/%d): [", count, LEN);
  for (int i = 0; i < count; i++) {
    printf("%d%s", queue[i], (i < count - 1) ? ", " : "");
  }
  printf("]\n");
}
/*---------------------------------------------------------------------------*/

/**
 * prothread si sveglia, contiki passa:
 * ev   - evento che l'ha svegliato
 * data - puntatore ai dati
 */
PROCESS_THREAD(producer_process, ev, data)
{
  static struct etimer timer_p;
  static int next_item = 1;

  PROCESS_BEGIN();

  srand(time(NULL));
  ev_pushed = process_alloc_event();
  PROCESS_PAUSE();

  while(1) {
    if (count == LEN) {
      printf("[PROD] Coda PIENA -> aspetto consumer\n");
      print_queue();
      PROCESS_WAIT_EVENT_UNTIL(ev == ev_pulled);
    } else {
      queue[count++] = next_item++;
      printf("[PROD] Inserito %d\n", queue[count - 1]);
      print_queue();

      process_post(&consumer_process, ev_pushed, NULL);

      etimer_set(&timer_p, CLOCK_SECOND * ((rand() % MAX_DELAY) + 1));
      PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&timer_p));
    }
  }
  PROCESS_END();
}
/*---------------------------------------------------------------------------*/


PROCESS_THREAD(consumer_process, ev, data)
{
  static struct etimer timer_p;
  static int item = 0;

  PROCESS_BEGIN();

  srand(time(NULL));
  ev_pulled = process_alloc_event();
  PROCESS_PAUSE();

  while(1) {
    if (count == 0) {
      printf("[CONS] Coda VUOTA -> aspetto producer\n");
      print_queue();
      PROCESS_WAIT_EVENT_UNTIL(ev == ev_pushed);
    } else {
      item = queue[--count];
      printf("[CONS] letto %d\n", item);
      print_queue();

      process_post(&consumer_process, ev_pulled, NULL);

      etimer_set(&timer_p, CLOCK_SECOND * ((rand() % MAX_DELAY) + 1));
      PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&timer_p));
    }
  }
  PROCESS_END();
}
/*---------------------------------------------------------------------------*/
