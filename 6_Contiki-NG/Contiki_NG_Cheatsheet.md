# Contiki-NG & COOJA — Cheatsheet Completo (Teoria + Pratica)

---

## 0. Comandi frequenti (PowerShell & SSH)

### Da PowerShell (Windows / VS Code)
```powershell
# Collegarsi alla VM via SSH (password: user)
ssh -p 2222 user@127.0.0.1

# Copiare un singolo file nella VM
scp -P 2222 6_Contiki-NG\my_ex1\prod-cons.c user@127.0.0.1:~/nsds-contiki-ng/examples/prod-cons/

# Copiare un'intera cartella nella VM (ricorsivo con -r)
scp -P 2222 -r 6_Contiki-NG\my_eval22 user@127.0.0.1:~/nsds-contiki-ng/examples/eval22
```

### Da SSH (VM Ubuntu — Compilazione, COOJA, Border Router, Mosquitto)
```bash
# Creare un nuovo progetto copiando hello-world
cd ~/nsds-contiki-ng/examples
cp -r hello-world mio-prog && cd mio-prog
mv hello-world.c mio-prog.c
sed -i 's/hello-world/mio-prog/g' Makefile   # sostituisce il nome nel Makefile

# Compilare ed eseguire su piattaforma native (terminale Linux, senza radio)
make TARGET=native           # genera ./mio-prog.native
./mio-prog.native            # esegue (Ctrl+C per fermare)
make TARGET=native clean     # pulisce file oggetto / binari

# Avviare COOJA da SSH (mostra la GUI sullo schermo della VM VirtualBox)
cd ~/nsds-contiki-ng/tools/cooja
DISPLAY=:0 ant run

# Collegare il RPL Border Router (Mote 1 con Serial Socket Server su porta 60001)
cd ~/nsds-contiki-ng/examples/rpl-border-router
make TARGET=cooja connect-router-cooja       # crea tun0 con IPv6 fd00::1/64

# Ascoltare o pubblicare sul broker Mosquitto (in un secondo terminale SSH)
mosquitto_sub -h localhost -v -t "#"         # -v stampa topic + payload, "#" = tutti i topic
mosquitto_pub -h localhost -t "test/topic" -m "ciao"
```

**Struttura base del `Makefile`:**
```makefile
CONTIKI_PROJECT = udp-client udp-server   # elenco dei .c principali (senza .c)
all: $(CONTIKI_PROJECT)

CONTIKI = ../..
include $(CONTIKI)/Makefile.include
```

---

## 1. Protothreads, Scheduling Cooperativo ed Eventi

### Teoria in breve
- **Perché i protothreads:** i microcontrollori IoT hanno pochissima RAM (es. 10 KB su Sky Mote), quindi non possono permettersi uno stack per ogni thread come in Java/Linux. Un **protothread** è un thread leggerissimo senza stack proprio (implementato con uno `switch` nascosto in C): occupa solo 2 byte di stato.
- **Scheduling cooperativo:** i protothread **non** vengono interrotti a forza dallo scheduler. Un protothread gira finché non cede volontariamente la CPU chiamando una macro `PROCESS_WAIT_*`, `PROCESS_YIELD()` o `PROCESS_PAUSE()`. Solo allora Contiki-NG passa la CPU a un altro processo.
- **Conseguenza fondamentale (`static`):** quando un protothread si blocca su `PROCESS_WAIT_*` la funzione C ritorna e il suo frame sullo stack viene distrutto. Alla ripresa, tutte le variabili locali **non `static`** hanno perso il loro valore!
- **Eventi asincroni vs Poll:**
  - `process_post(&proc, ev, data)` mette un evento nella coda FIFO del kernel (può portare un puntatore `data`, ma la coda ha capacità finita).
  - `process_poll(&proc)` alza solo un bit sul processo destinatario e gli manda `PROCESS_EVENT_POLL` al prossimo giro con **priorità alta** e senza occupare slot nella coda eventi (ideale da chiamare dentro callback o interrupt).

### Codice e spiegazione
```c
#include "contiki.h"
#include <stdio.h>

/* Dichiara i processi e quelli da avviare automaticamente al boot */
PROCESS(producer_process, "Producer");
PROCESS(consumer_process, "Consumer");
AUTOSTART_PROCESSES(&producer_process, &consumer_process);

/* Evento custom condiviso tra i due protothread */
static process_event_t item_ready_event;

PROCESS_THREAD(producer_process, ev, data)
{
  static int item = 0;               // OBBLIGATORIO static per sopravvivere ai WAIT!

  PROCESS_BEGIN();                   // inizio dello switch nascosto del protothread
  item_ready_event = process_alloc_event();  // alloca un ID evento univoco

  while(1) {
    item++;
    /* Invia evento asincrono a consumer_process passando l'indirizzo di item */
    process_post(&consumer_process, item_ready_event, &item);

    /* Cede la CPU finché non arriva un evento qualsiasi (o usa WAIT_EVENT_UNTIL) */
    PROCESS_PAUSE();                 // cede la CPU e si rischedula subito
  }

  PROCESS_END();                     // fine dello switch nascosto
}

PROCESS_THREAD(consumer_process, ev, data)
{
  PROCESS_BEGIN();

  while(1) {
    /* Dorme finché non riceve esattamente item_ready_event */
    PROCESS_WAIT_EVENT_UNTIL(ev == item_ready_event);
    int val = *(int *)data;          // cast del payload void* ricevuto
    printf("Consumato: %d\n", val);
  }

  PROCESS_END();
}
```

**Variante con `process_poll` (usata in `eval22` tra callback e protothread):**
```c
/* Dentro una callback (non è un protothread, non può fare WAIT!): */
alert = 1;
process_poll(&udp_alert_process);

/* Dentro udp_alert_process: */
PROCESS_WAIT_EVENT_UNTIL(ev == PROCESS_EVENT_POLL && alert);
```

---

## 2. Timer in Contiki-NG (`etimer`, `ctimer`, `rtimer`)

### Teoria in breve

| Timer | Meccanismo | Scheduling | Tempo passato a `*_set` | Precisione / Uso tipico |
| :--- | :--- | :--- | :--- | :--- |
| **`etimer`** | Manda un evento (`PROCESS_EVENT_TIMER`) al protothread | **Cooperativo** | **Relativo** (`CLOCK_SECOND`) | Attese periodiche, timeout, stagger nei protothread |
| **`ctimer`** | Chiama una **callback** C | **Cooperativo** | **Relativo** (`CLOCK_SECOND`) | Azioni differite fuori dal flusso del protothread; l'intervallo è un **lower bound** (aspetta che il processo corrente ceda la CPU) |
| **`rtimer`** | Chiama una **callback** via interrupt hardware | **Preemptive** (priorità assoluta) | **Assoluto** (`RTIMER_NOW() + ... * RTIMER_SECOND`) | Scadenze hard real-time (es. slot radio MAC); interrompe subito qualsiasi protothread |

- **Perché Sky Mote (MSPSim) per `rtimer`:** sulla piattaforma `native` i timer sono emulati dal SO Linux; su **Sky Mote** in COOJA l'emulatore MSPSim simula l'hardware reale MSP430 (clock, interrupt e preemption reale tra `rtimer` e `ctimer`).
- **Pattern `rtimer` → `ctimer(..., 0, ...)` (Esercizio 2):** se vuoi che un `ctimer` giri immediatamente sincronizzato con un `rtimer`, lo scheduli da dentro `rtimer_callback` con intervallo `0`: appena l'interrupt dell'`rtimer` termina, il `ctimer` parte con uno scarto di 1–2 ms invece di accumulare deriva.
- **Trappola `etimer_restart` da callback (Esercizio 3):** ogni `etimer` appartiene al processo che lo ha creato. Chiamare `etimer_restart(&timer)` dentro una callback di rete (dove `PROCESS_CURRENT()` è lo stack TCP/IP, non il tuo processo!) corrompe la lista dei timer e può bloccare la simulazione (`Speed: 0%`). Soluzione: dalla callback fai `process_post(&mio_proc, rx_event, NULL)` e riavvia il timer **dentro** `mio_proc`.

### Codice e spiegazione
```c
/* --- 1. ETIMER (dentro un PROCESS_THREAD) --- */
static struct etimer et;
etimer_set(&et, 2 * CLOCK_SECOND);                 // scade tra 2 secondi
PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&et));     // cede la CPU finché scade
etimer_reset(&et);     // periodico: riparte dalla scadenza precedente (no drift)
etimer_restart(&et);   // timeout/watchdog: riparte da ADESSO
etimer_stop(&et);      // ferma il timer

/* --- 2. CTIMER (globale/statico + callback) --- */
static struct ctimer ct;
static void ct_cb(void *data) {
  printf("%s", (char *)data);
  ctimer_reset(&ct);                               // opzionale: rischedula
}
ctimer_set(&ct, 2 * CLOCK_SECOND, ct_cb, "CT\n");  // avvia ctimer (lower bound = 2s)
ctimer_stop(&ct);

/* --- 3. RTIMER (globale/statico + callback preemptive) --- */
static struct rtimer rt;
static void rt_cb(struct rtimer *t, void *data) {
  printf("%s", (char *)data);
  /* Tempo ASSOLUTO: RTIMER_NOW() + intervallo! */
  rtimer_set(&rt, RTIMER_NOW() + 2 * RTIMER_SECOND, 0, rt_cb, data);
  /* Opzionale (Ex 2): lancia subito il ctimer sincronizzato con l'rtimer */
  ctimer_set(&ct, 0, ct_cb, "CT\n");
}
// Nel PROCESS_THREAD, PRIMA di usare rtimer_set:
rtimer_init();
rtimer_set(&rt, RTIMER_NOW() + 2 * RTIMER_SECOND, 0, rt_cb, "RT\n");
```

---

## 3. Networking IoT: IPv6, 6LoWPAN, RPL & `simple-udp`

### Teoria in breve
- **Stack di rete Contiki-NG:** IEEE 802.15.4 (radio a basso consumo, frame da 127 byte) → **6LoWPAN** (comprime header IPv6 e frammenta i pacchetti) → **IPv6** → **RPL Lite** (routing) → **UDP / TCP**.
- **RPL (Routing Protocol for Low-Power and Lossy Networks):** organizza i nodi in un albero orientato (**DODAG**) radicato in un nodo speciale chiamato **root** (`NETSTACK_ROUTING.root_start()`).
  - I client usano `NETSTACK_ROUTING.node_is_reachable()` per sapere quando sono entrati nel DODAG e `NETSTACK_ROUTING.get_root_ipaddr(&dest)` per scoprire automaticamente l'IPv6 del server/root.
  - Indirizzi IPv6: `fe80::...` è **link-local** (valido solo a 1 hop), `fd00::...` è **global/ULA** (instradabile su tutta la rete RPL, es. `fd00::201:1:1:1` per il nodo 1).
- **Coda UDP in uscita di dimensione 1 (trappola Eval Lab):** lo stack radio/UDP di Contiki-NG ha buffer di uscita da **un solo pacchetto**. Chiamare `simple_udp_sendto()` più volte di fila dentro un ciclo `for` fa perdere i pacchetti successivi al primo! Bisogna sempre **scaglionare (stagger)** gli invii con un `etimer` dentro un protothread dedicato.
- **Jitter casuale nei client:** quando più client inviano periodicamente al server, aggiungere un offset casuale (`random_rand()`) evita che trasmettano tutti nello stesso millisecondo causando collisioni radio.

### Codice e spiegazione

**Header e Logging standard:**
```c
#include "contiki.h"
#include "net/routing/routing.h"
#include "net/netstack.h"
#include "net/ipv6/simple-udp.h"
#include "random.h"
#include "sys/log.h"
#define LOG_MODULE "App"
#define LOG_LEVEL LOG_LEVEL_INFO

/* LOG_INFO aggiunge prefisso "[INFO: App ] "; LOG_INFO_ continua la stessa riga */
LOG_INFO("Ricevuto %u da ", val);
LOG_INFO_6ADDR(sender_addr);     // formatta correttamente un uip_ipaddr_t IPv6
LOG_INFO_("\n");
```

**Connessione UDP, Server (root), Client e indirizzi IPv6:**
```c
#define UDP_CLIENT_PORT 8765
#define UDP_SERVER_PORT 5678
static struct simple_udp_connection udp_conn;

/* Callback eseguita quando arriva un datagramma UDP */
static void udp_rx_callback(struct simple_udp_connection *c,
                            const uip_ipaddr_t *sender_addr, uint16_t sender_port,
                            const uip_ipaddr_t *receiver_addr, uint16_t receiver_port,
                            const uint8_t *data, uint16_t datalen)
{
  unsigned reading = *(const unsigned *)data;   // deserializza il payload
  /* Confronto e copia indirizzi IPv6 (16 byte: MAI usare == o = diretti) */
  if(uip_ipaddr_cmp(&saved_addr, sender_addr)) { /* uguali */ }
  uip_ipaddr_copy(&saved_addr, sender_addr);
}

/* --- SERVER (diventa root RPL e ascolta sulla porta server) --- */
NETSTACK_ROUTING.root_start();
simple_udp_register(&udp_conn, UDP_SERVER_PORT, NULL,
                    UDP_CLIENT_PORT, udp_rx_callback);

/* --- CLIENT (aspetta RPL e invia al root con jitter casuale) --- */
static uip_ipaddr_t dest_ipaddr;
simple_udp_register(&udp_conn, UDP_CLIENT_PORT, NULL,
                    UDP_SERVER_PORT, udp_rx_callback);

if(NETSTACK_ROUTING.node_is_reachable() &&
   NETSTACK_ROUTING.get_root_ipaddr(&dest_ipaddr)) {
  simple_udp_sendto(&udp_conn, &reading, sizeof(reading), &dest_ipaddr);
}
/* Jitter casuale attorno a SEND_INTERVAL per evitare collisioni */
etimer_set(&timer, SEND_INTERVAL - CLOCK_SECOND + (random_rand() % (2 * CLOCK_SECOND)));
```

**Invio multiplo scaglionato (stagger per coda UDP di dimensione 1):**
```c
for(i = 0; i < known_receivers; i++) {
  etimer_set(&stagger_timer, random_rand() % ALERT_INTERVAL);
  PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&stagger_timer));
  simple_udp_sendto(&udp_conn, "ALERT", sizeof("ALERT"), &receivers[i]);
}
```

**Recuperare l'IPv6 del proprio genitore RPL (utile per topologia / `eval24`):**
```c
#include "net/routing/rpl-lite/rpl.h"
uip_ipaddr_t *parent_ip = rpl_parent_get_ipaddr(curr_instance.dag.preferred_parent);
```

---

## 4. MQTT, Mosquitto & RPL Border Router

### Teoria in breve
- **MQTT** è un protocollo publish/subscribe leggero sopra **TCP/IP** basato su un **broker** centrale (**Mosquitto**). In Contiki-NG supporta solo **QoS 0** (at most once) e **QoS 1** (at least once, con `PUBACK`), **non QoS 2**.
- **RPL Border Router:** fa da ponte tra la rete simulata 6LoWPAN/RPL dentro COOJA e la rete Linux della VM:
  `Mote MQTT (COOJA)` → radio RPL → `Border Router (Mote 1)` → `Serial Socket Server (porta 60001)` → `tunslip6` (`make TARGET=cooja connect-router-cooja`) → interfaccia `tun0` (`fd00::1`) → **Mosquitto** su Linux (porta `1883`).
- In COOJA, quando usi il Border Router con Mosquitto, imposta **Speed limit = 100%** (tempo reale), altrimenti i timeout TCP/MQTT tra simulatore e Linux scadono.

### Codice e spiegazione (le 4 funzioni essenziali)
```c
static struct mqtt_connection conn;

/* Unica callback per tutti gli eventi MQTT */
static void mqtt_event(struct mqtt_connection *m, mqtt_event_t event, void *data) {
  switch(event) {
    case MQTT_EVENT_CONNECTED: /* connessione TCP+MQTT ok -> fai subscribe/publish */ break;
    case MQTT_EVENT_PUBLISH:   /* messaggio ricevuto: ((struct mqtt_message *)data)->payload_chunk */ break;
    case MQTT_EVENT_PUBACK:    /* ACK del broker per un messaggio QoS 1 */ break;
    default: break;
  }
}

/* 1. Registra la connessione e la callback */
mqtt_register(&conn, &app_process, client_id, mqtt_event, MAX_TCP_SEGMENT_SIZE);

/* 2. Connette al broker (es. "fd00::1", porta 1883, keep-alive in secondi) */
mqtt_connect(&conn, "fd00::1", 1883, 60);

/* 3. Iscrizione a un topic */
mqtt_subscribe(&conn, NULL, "iot/topic", MQTT_QOS_LEVEL_0);

/* 4. Pubblicazione su un topic */
mqtt_publish(&conn, NULL, "iot/topic", (uint8_t *)buf, strlen(buf),
             MQTT_QOS_LEVEL_0, MQTT_RETAIN_OFF);
```

---

## 5. Trappole classiche & Checklist Eval Lab

### 6 bug da evitare sempre
1. **Variabile locale non `static` in `PROCESS_THREAD`:** se la usi prima e dopo un `PROCESS_WAIT_*` (come l'indice `i` di un `for` o un `etimer`), **deve** essere `static`.
2. **Flag `found` dichiarato `static` in una callback:** errore opposto! Dentro una callback normale, `found = 0` deve essere **non `static`**, altrimenti dopo il primo match resta `1` per sempre.
3. **`etimer_restart()` chiamato dentro una callback:** non farlo mai; usa `process_post()` o `process_poll()` e manipola l'`etimer` nel protothread proprietario.
4. **Più `simple_udp_sendto()` di fila senza pausa:** la coda di uscita ha dimensione 1 → usa sempre un `etimer` tra un invio e l'altro.
5. **Dimenticare `rtimer_init()` o passare tempo relativo a `rtimer_set()`:** `rtimer_set` vuole `RTIMER_NOW() + intervallo`.
6. **Usare `switch` C intorno a `PROCESS_WAIT_*`:** rompe il protothread (usa `if / else if`).

### Checklist consegna Evaluation Lab
- Controlla i limiti degli array (`known_receivers < MAX_RECEIVERS`).
- Testa in COOJA con **1 server + almeno 2–3 client** nel raggio radio.
- Salva lo scenario **`.csc`** in COOJA e verifica che i `<source>` puntino ai tuoi file `.c`.
- Fai `make clean` prima di creare lo zip (`contiking-groupXX.zip`) e includi `README.md` (gruppo, nomi, descrizione breve).
