#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

/**
 * Group number:
 *
 * Group members
 * Member 1
 * Member 2
 * Member 3
 *
 **/

// Set DEBUG 1 if you want car movement to be deterministic
#define DEBUG 1

const int num_segments = 4;

const int num_iterations = 10;
const int count_every = 2;

const double alpha = 0.5;
const int max_in_per_sec = 10;

// Returns the number of car that enter the first segment at a given iteration.
int create_random_input() {
#if DEBUG
  return 1;
#else
  return rand() % max_in_per_sec;
#endif
}

// Returns 1 if a car needs to move to the next segment at a given iteration, 0 otherwise.
int move_next_segment() {
#if DEBUG
  return 1;
#else
  return ((double) rand() / RAND_MAX) < alpha ? 1 : 0;
#endif
}

int main(int argc, char** argv) { 
  MPI_Init(NULL, NULL);

  int rank;
  int num_procs;
  MPI_Comm_rank(MPI_COMM_WORLD, &rank);
  MPI_Comm_size(MPI_COMM_WORLD, &num_procs);
  srand(time(NULL) + rank);
  
  // TODO: define and init variables
  const int segments_per_proc = num_segments / num_procs;
  int *segments = (int *) calloc(segments_per_proc, sizeof(int));

  
  // Simulate for num_iterations iterations
  for (int it = 1; it <= num_iterations; ++it) {
    // 1. Ultimo segmento del processo: quante auto escono verso rank+1 (o fuori strada)
    int num_car_exiting = 0;
    for (int car = 0; car < segments[segments_per_proc - 1]; ++car) {
      if (move_next_segment()) {
        num_car_exiting++;
      }
    }
    segments[segments_per_proc - 1] -= num_car_exiting;
    if (rank < num_procs - 1) {
      MPI_Send(&num_car_exiting, 1, MPI_INT, rank + 1, 0, MPI_COMM_WORLD);
    }

    // 2. Segmenti intermedi: scorriamo all'indietro per non spostare un'auto 2 volte
    for (int seg = segments_per_proc - 2; seg >= 0; --seg) {
      int num_cars_to_move = 0;
      for (int car = 0; car < segments[seg]; ++car) {
        if (move_next_segment()) {
          num_cars_to_move++;
        }
      }
      segments[seg] -= num_cars_to_move;
      segments[seg + 1] += num_cars_to_move;
    }

    // 3. Primo segmento del processo: nuove auto da fuori (rank 0) o da rank-1
    if (rank == 0) {
      segments[0] += create_random_input();
    } else {
      int received = 0;
      MPI_Recv(&received, 1, MPI_INT, rank - 1, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
      segments[0] += received;
    }

    // 4. Ogni count_every (10) iterazioni: somma locale + MPI_Reduce su rank 0
    if (it % count_every == 0) {
      int local_sum = 0;
      for (int seg = 0; seg < segments_per_proc; seg++) {
        local_sum += segments[seg];
      }
      int global_sum = 0;
      MPI_Reduce(&local_sum, &global_sum, 1, MPI_INT, MPI_SUM, 0, MPI_COMM_WORLD);

      if (rank == 0) {
        printf("Iteration: %d, sum: %d\n", it, global_sum);
      }
    }
  }

  // TODO deallocate dynamic variables, if needed
  free(segments);
  
  MPI_Finalize();
}
