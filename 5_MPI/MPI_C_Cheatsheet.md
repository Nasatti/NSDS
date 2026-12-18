# MPI & C — Quick Reference

## 1. Terminale (WSL / Ubuntu)

- **Compilare:**
  ```bash
  mpicc file.c -o /tmp/out
  ```
  Se il programma usa `<math.h>` (`sqrt`, `fabs`, `pow`), aggiungere `-lm` alla fine:
  ```bash
  mpicc file.c -o /tmp/out -lm
  ```
- **Eseguire con `N` processi (es. 4):**
  ```bash
  mpirun -np 4 /tmp/out
  ```
- **Limitare output lunghi:** aggiungere `| head -n 20` (prime 20 righe) oppure `| tail -n 20` (ultime 20 righe).

---

## 2. MPI — Ciclo di vita e informazioni sul processo

```c
MPI_Init(&argc, &argv);                    // inizializza il runtime MPI (oppure NULL, NULL)
MPI_Comm_rank(MPI_COMM_WORLD, &rank);      // il processo legge il proprio ID (0 .. num_procs - 1)
MPI_Comm_size(MPI_COMM_WORLD, &num_procs); // il processo legge il numero totale di processi
MPI_Barrier(MPI_COMM_WORLD);               // sincronizzazione: aspetta che tutti arrivino qui
MPI_Finalize();                            // chiude MPI in modo pulito prima del return
```

**Tipi MPI principali:** `MPI_INT`, `MPI_DOUBLE`, `MPI_FLOAT`, `MPI_CHAR`.

---

## 3. MPI — Comunicazione Punto-Punto

### `MPI_Send` — invio sincrono bloccante
```c
MPI_Send(send_buf, count, datatype, dest_rank, tag, MPI_COMM_WORLD);
```
- `send_buf`: indirizzo in memoria del dato (o array) da spedire (es. `&x` per una variabile singola, `arr` per un array)
- `count`: numero di elementi che stiamo spedendo
- `datatype`: tipo di ciascun elemento (`MPI_INT`, `MPI_DOUBLE`, ecc.)
- `dest_rank`: rank del destinatario
- `tag`: etichetta intera per distinguere diversi tipi di messaggio (es. `0`)
- `MPI_COMM_WORLD`: communicator (gruppo di processi coinvolti)

### `MPI_Probe` — sbirciare un messaggio in arrivo senza leggerlo
*(Non estrae il messaggio dal buffer: legge solo i metadati dentro `status`.)*
```c
MPI_Status status;
MPI_Probe(src_rank, tag, MPI_COMM_WORLD, &status);
int mittente = status.MPI_SOURCE; // rank del mittente del messaggio
```
- `src_rank`: rank del mittente atteso, oppure `MPI_ANY_SOURCE` per accettare messaggi da qualsiasi mittente
- `tag`: tag atteso, oppure `MPI_ANY_TAG` per accettare qualsiasi tag
- `MPI_COMM_WORLD`: communicator su cui ascolta
- `&status`: punta a una struct `MPI_Status` in cui MPI scrive le informazioni del messaggio trovato

### `MPI_Recv` — legge il messaggio e copia i dati nel buffer di destinazione
```c
MPI_Recv(recv_buf, count, datatype, src_rank, tag, MPI_COMM_WORLD, &status);
```
- `recv_buf`: indirizzo in memoria dove salvare i dati ricevuti (es. `&x` o `&arr[i]`)
- `count`: numero massimo di elementi da ricevere
- `datatype`: tipo dato atteso
- `src_rank`: rank del mittente (oppure `MPI_ANY_SOURCE`)
- `tag`: tag atteso (oppure `MPI_ANY_TAG`)
- `MPI_COMM_WORLD`: communicator su cui ascolta
- `&status`: puntatore a `MPI_Status`, oppure `MPI_STATUS_IGNORE` se non servono informazioni aggiuntive sulla ricezione

---

## 4. MPI — Comunicazione Collettiva

Tutte le primitive collettive devono essere chiamate da **tutti** i processi del communicator.

### `MPI_Bcast` — comunicazione 1 -> tutti (stesso dato)
```c
MPI_Bcast(buf, count, datatype, root_rank, MPI_COMM_WORLD);
```
- `buf`: indirizzo del dato (sul processo `root_rank` contiene il dato da inviare, su tutti gli altri è il buffer dove viene ricevuto)
- `count`: numero di elementi
- `datatype`: tipo dato
- `root_rank`: rank del processo mittente che trasmette a tutti
- `MPI_COMM_WORLD`: communicator

### `MPI_Reduce` — raccoglie i dati di tutti e applica un'operazione (risultato solo su `root_rank`)
```c
MPI_Reduce(send_buf, recv_buf, count, datatype, op, root_rank, MPI_COMM_WORLD);
```
- `send_buf`: indirizzo del dato locale inviato da ciascun processo
- `recv_buf`: indirizzo dove il processo `root_rank` salva il risultato finale (ignorato dagli altri processi)
- `count`: numero di elementi che manda ogni processo
- `datatype`: tipo dato
- `op`: operazione di riduzione (`MPI_SUM`, `MPI_MAX`, `MPI_MIN`, `MPI_PROD`, `MPI_LAND`)
- `root_rank`: rank del processo che raccoglie il risultato
- `MPI_COMM_WORLD`: gruppo di processi coinvolti

*(Variante **`MPI_Allreduce`**: stessi parametri **senza `root_rank`**; il risultato finale viene consegnato a **tutti** i processi.)*

### `MPI_Scatter` — distribuisce porzioni diverse di un array (1 -> tutti)
```c
MPI_Scatter(send_buf, send_count, send_type,
            recv_buf, recv_count, recv_type, root_rank, MPI_COMM_WORLD);
```
- `send_buf`: array completo sul processo `root_rank` (ignorato dagli altri)
- `send_count`: numero di elementi inviati a **ciascun** processo (non la lunghezza totale dell'array)
- `send_type`: tipo degli elementi inviati
- `recv_buf`: buffer locale dove ogni processo riceve la propria porzione
- `recv_count`: numero di elementi ricevuti da ciascun processo
- `recv_type`: tipo degli elementi ricevuti
- `root_rank`: rank del processo che distribuisce l'array
- `MPI_COMM_WORLD`: communicator

### `MPI_Gather` — raccoglie le porzioni di tutti in un array su `root_rank` (tutti -> 1)
```c
MPI_Gather(send_buf, send_count, send_type,
           recv_buf, recv_count, recv_type, root_rank, MPI_COMM_WORLD);
```
- `send_buf`: buffer locale inviato da ogni processo
- `send_count`: numero di elementi inviati da ciascun processo
- `send_type`: tipo inviato
- `recv_buf`: array sul processo `root_rank` dove vengono raccolte tutte le porzioni in ordine di rank (ignorato dagli altri)
- `recv_count`: numero di elementi ricevuti **da ciascun** processo
- `recv_type`: tipo ricevuto
- `root_rank`: rank del processo che raccoglie tutto
- `MPI_COMM_WORLD`: communicator

*(Variante **`MPI_Allgather`**: stessi parametri **senza `root_rank`**; l'array completo `recv_buf` viene consegnato a **tutti** i processi.)*

### `MPI_Allreduce` e `MPI_Allgather` — firme esplicite (risultato a tutti)
```c
MPI_Allreduce(send_buf, recv_buf, count, datatype, op, MPI_COMM_WORLD);
MPI_Allgather(send_buf, send_count, send_type,
              recv_buf, recv_count, recv_type, MPI_COMM_WORLD);
```
- Uguali a `MPI_Reduce` e `MPI_Gather`, ma **senza `root_rank`**: ogni processo ottiene il risultato finale in `recv_buf`.

---

## 5. MPI — Scambio sicuro, Non-Bloccante e Sottogruppi

### `MPI_Sendrecv` — invia e riceve insieme senza deadlock
*(Utile quando due processi vicini devono scambiarsi dati di confine contemporaneamente; puoi usare `MPI_PROC_NULL` per un vicino che non esiste, es. ai bordi.)*
```c
MPI_Sendrecv(send_buf, send_count, send_type, dest_rank, send_tag,
             recv_buf, recv_count, recv_type, src_rank,  recv_tag,
             MPI_COMM_WORLD, MPI_STATUS_IGNORE);
```
- `send_buf, send_count, send_type, dest_rank, send_tag`: cosa mandi e a chi
- `recv_buf, recv_count, recv_type, src_rank, recv_tag`: dove ricevi e da chi
- `MPI_COMM_WORLD`: communicator
- `MPI_STATUS_IGNORE`: oppure `&status`

### Comunicazione Non-Bloccante (`MPI_Isend`, `MPI_Irecv`, `MPI_Wait`, `MPI_Waitall`)
*(Avvia l'invio/ricezione e ritorna subito senza bloccare; prima di leggere/riutilizzare i buffer bisogna aspettare il completamento con `Wait`/`Waitall`.)*
```c
MPI_Request req;
MPI_Isend(send_buf, count, datatype, dest_rank, tag, MPI_COMM_WORLD, &req);
MPI_Irecv(recv_buf, count, datatype, src_rank,  tag, MPI_COMM_WORLD, &req);

MPI_Wait(&req, MPI_STATUS_IGNORE);               // aspetta 1 singola richiesta
MPI_Waitall(n_reqs, req_array, MPI_STATUSES_IGNORE); // aspetta un array di n_reqs richieste
```
- `&req`: handle (`MPI_Request`) che identifica l'operazione in corso da passare poi a `MPI_Wait` / `MPI_Waitall`

### `MPI_Comm_split` — dividere i processi in sottogruppi
```c
MPI_Comm new_comm;
MPI_Comm_split(MPI_COMM_WORLD, color, key, &new_comm);
```
- `MPI_COMM_WORLD`: communicator originale da dividere
- `color`: intero (tutti i processi con lo stesso `color` finiscono nello stesso `new_comm`; `MPI_UNDEFINED` per non partecipare)
- `key`: intero per decidere l'ordine dei nuovi rank dentro `new_comm` (di solito si passa `rank`)
- `&new_comm`: nuovo communicator creato (ricordarsi `MPI_Comm_free(&new_comm)` alla fine)

---

## 6. C — Costrutti essenziali per gli esercizi MPI

- **Allocazione dinamica (`<stdlib.h>`):**
  ```c
  int *a = (int *) malloc(n * sizeof(int));   // alloca ma NON inizializza
  int *b = (int *) calloc(n, sizeof(int));    // alloca e inizializza tutto = 0
  free(a);                                    // dealloca la memoria prima di MPI_Finalize
  ```
- **Azzeramento di un array esistente (`<string.h>`):**
  ```c
  memset(a, 0, n * sizeof(int));
  ```
- **Numeri casuali indipendenti per processo (`<stdlib.h>`, `<time.h>`):**
  ```c
  srand(time(NULL) + rank);                // seme diverso per ogni processo
  int r = min + rand() % (max - min + 1);  // intero uniforme in [min, max]
  double d = ((double) rand()) / RAND_MAX; // double uniforme in [0.0, 1.0]
  ```
- **Valore assoluto:** `abs(x)` per `int` (`<stdlib.h>`), `fabs(x)` per `double` (`<math.h>`).
- **Passaggio di indirizzi a MPI (`&`):**
  - Variabile scalare (`int x;`): passare **`&x`**.
  - Array o puntatore (`int *arr;` / `int arr[10];`): passare **`arr`** (senza `&`).
  - Singolo elemento di un array (`arr[i]`): passare **`&arr[i]`** (oppure `arr + i`).

---

## 7. Struttura generica di un esercizio / Eval Lab MPI

Quasi tutti i problemi seguono lo stesso schema a **5 fasi**:

```c
int main(int argc, char **argv) {
    // 1. INIZIALIZZAZIONE MPI
    MPI_Init(&argc, &argv);
    int rank, num_procs;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &num_procs);
    srand(time(NULL) + rank);

    // 2. ALLOCAZIONE DEI TRE TIPI DI ARRAY (secondo il problema)
    int local_n = N / num_procs;
    double *shared_arr = malloc(K * sizeof(double));       // dato condiviso uguale su tutti
    double *local_arr  = calloc(local_n, sizeof(double)); // porzione locale di questo processo
    double *global_arr = NULL;                            // array completo (solo su leader/root)
    if (rank == 0) {
        global_arr = malloc(N * sizeof(double));
        // inizializza shared_arr e global_arr (se generati da P0)
    }

    // 3. DISTRIBUZIONE INIZIALE (prima del ciclo)
    MPI_Bcast(shared_arr, K, MPI_DOUBLE, 0, MPI_COMM_WORLD);           // 1 -> tutti uguale
    MPI_Scatter(global_arr, local_n, MPI_DOUBLE,
                local_arr,  local_n, MPI_DOUBLE, 0, MPI_COMM_WORLD);   // 1 -> fette diverse
    // (In alternativa, se c'è una formula matematica, ogni rank inizializza local_arr da solo.)

    // 4. CICLO PRINCIPALE (iterazioni fisse o while(1) con condizione di arresto)
    for (int iter = 0; iter < num_iterations; iter++) {
        // 4a. Scambio confini tra processi vicini (se il calcolo dipende dai vicini)
        //     MPI_Sendrecv(...) verso rank - 1 e rank + 1 (con check rank != 0 / != num_procs - 1)

        // 4b. Calcolo locale sugli elementi assegnati a questo processo
        for (int i = 0; i < local_n; i++) {
            // aggiorna local_arr[i] e/o accumula risultato locale (es. local_sum, local_min, ...)
        }

        // 4c. Aggregazione / sincronizzazione a fine iterazione
        //     - Se il risultato serve solo a P0 (es. stampa): MPI_Reduce(..., 0, ...) o MPI_Gather(...)
        //     - Se il risultato serve a TUTTI (es. nuovo parametro o break): MPI_Allreduce(...) o MPI_Bcast(...)

        // 4d. Output periodico del leader
        if (rank == 0) {
            // printf("Iter %d: ...\n", iter, ...);
        }
        // Eventuale break su variabile nota a tutti (es. diff < allowed_diff)
    }

    // 5. RACCOLTA FINALE (se richiesta), PULIZIA MEMORIA E CHIUSURA
    // Eventuale MPI_Gather(...) o MPI_Reduce(...) finale su rank == 0 + printf finale
    free(shared_arr);
    free(local_arr);
    if (rank == 0) free(global_arr);

    MPI_Finalize();
    return 0;
}
```

