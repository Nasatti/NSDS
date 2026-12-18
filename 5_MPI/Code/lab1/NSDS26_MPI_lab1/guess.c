#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

int rank;
int num_procs;

const int num_rounds = 1000;

const int min_num = 1;
const int max_num = 1000;

// Array, one element per process
// The leader board, instantiated and used in process 0
int *leaderboard = NULL;

// Array, one element per process
// The array of number selected in the current round
int *selected_numbers = NULL;

// The leader for the current round
int leader = 0;

// Allocate dynamic variables
void allocate_vars() {
  //malloc --> non inizializza
  //calloc --> inizializza = 0
  selected_numbers = (int *) malloc(sizeof(int) * num_procs);
  if (rank == 0) {
    leaderboard = (int *) calloc(num_procs, sizeof(int));
  }
}

// Deallocate dynamic variables
void free_vars() {
  //free --> dealloca
  free(selected_numbers);
  if (rank == 0) {
    free(leaderboard);
  }
}

// Select a random number between min_num and max_num
int select_number() {
  return min_num + rand() % (max_num - min_num + 1);
}

// Function used to communicate the selected number to the leader
void send_num_to_leader(int num) {
  // TODO
  if (rank == leader) {
    selected_numbers[rank] = num;

    MPI_Status status;
    for (int i = 0; i < num_procs - 1; i++) {
      /*
      Sbirciare un msg senza leggerlo(non lo estare dal buffer, leggi metadati)
      MPI_ANY_SOURCE: accetta msg da qualsiasi mittente
      MPI_ANY_TAG: qualsiasi tag
      MPI_COMM_WORLD: communicator da cui ascolta
      &status: punta a una struct MPI_Status dove scrive info msg
      */
      MPI_Probe(MPI_ANY_SOURCE, MPI_ANY_TAG, MPI_COMM_WORLD, &status);
      //rank mittente del msg
      int source = status.MPI_SOURCE;

      /*
      legge messaggio e copia dati nel buffer destinazione
      &selected_numbers[source]: indirizzo dove salvare i dati
      1: #max di elementi da ricevere
      MPI_INIT: tipo dato atteso
      source: rank mittente
      MPI_ANY_TAG: qualsiasi tag
      MPI_COMM_WORLD: communicatori da cui ascolta
      MPI_STATUS_IGNORE: non ci serve perche abbiamo già status
      */
      MPI_Recv(&selected_numbers[source], 1, MPI_INT, source, MPI_ANY_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    }
  } else {
    /*
    invio sincrono bloccante
    &num: indirizoz memoria dato da spedire
    1: #elementi stiamo spedendo
    MPI_INT: tipo elemento
    leader: rank del destinatario
    0: tag per msg
    MPI_COMM_WORLD: il comunicator(gruppo)
    */
    MPI_Send(&num, 1, MPI_INT, leader, 0, MPI_COMM_WORLD);
  }
}

// Compute the winner (-1 if there is no winner)
// Function invoked by the leader only
int compute_winner(int number_to_guess) {
  // TODO
  int winner = 0;
  int min_distance = abs(selected_numbers[0] - number_to_guess);
  int tie = 0;

  for (int i = 1; i < num_procs; i++) {
    int distance = abs(selected_numbers[i] - number_to_guess);
    if (distance < min_distance) {
      min_distance = distance;
      winner = i;
      tie = 0;
    } else if (distance == min_distance) {
      tie = 1;
    }
  }

  if (tie) {
    return -1;
  }
  return winner;
}

// Function used to communicate the winner to everybody
void send_winner(int *winner) {
  // TODO

  /*
  comunicazione a tutti
  winner: ind dato
  1: #elementi
  MPI_INT: tipo dato
  leader: rank processo mittente
  MPI_COMM_WORLD
  */
  MPI_Bcast(winner, 1, MPI_INT, leader, MPI_COMM_WORLD);
}

// Update leader
void update_leader(int winner) {
  // TODO
  if (winner != -1) {
    leader = winner;
  }
}

// Update leaderboard (invoked by process 0 only)
void update_leaderboard(int winner) {
  // TODO
    if (winner != -1) {
    leaderboard[winner]++;
  }
}

// Print the leaderboard
void print_leaderboard(int round, int winner) {
  printf("\n* Round %d *\n", round);
  printf("Winner: %d\n", winner);
  printf("Leaderboard\n");
  for (int i=0; i<num_procs; i++) {
    printf("P%d:\t%d\n", i, leaderboard[i]);
  }
}

int main(int argc, char** argv) { 
  MPI_Init(NULL, NULL);
  MPI_Comm_rank(MPI_COMM_WORLD, &rank);
  MPI_Comm_size(MPI_COMM_WORLD, &num_procs);
  srand(time(NULL) + rank);

  allocate_vars();

  for (int round=0; round<num_rounds; round++) {
    int selected_number = select_number();
    send_num_to_leader(selected_number);

    int winner;
    if (rank == leader) {
      int num_to_guess = select_number();
      winner = compute_winner(num_to_guess);
    }
    send_winner(&winner);
    update_leader(winner);
    
    if (rank == 0) {
      update_leaderboard(winner);
      print_leaderboard(round, winner);
    }
  }

  MPI_Barrier(MPI_COMM_WORLD);
  free_vars();
  
  MPI_Finalize();
}
