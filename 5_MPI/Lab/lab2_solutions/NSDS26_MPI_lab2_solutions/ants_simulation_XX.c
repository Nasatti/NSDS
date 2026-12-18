#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <mpi.h>
#include <math.h>

/*
 * Group number: XX
 *
 * Group members
 *  - Student 1
 *  - Student 2
 *  - Student 3
 */

const float min = 0;
const float max = 1000;
const float len = max - min;
const int num_ants = 8 * 1000 * 1000;
const int num_food_sources = 10;
const int num_iterations = 500;

float random_position() {
  return min + (float) (((double) rand() / RAND_MAX) * (max - min));
}

/*
 * Process 0 invokes this function to initialize food sources.
 */
void init_food_sources(float* food_sources) {
  for (int i=0; i<num_food_sources; i++) {
    food_sources[i] = random_position();
  }
}

/*
 * Process 0 invokes this function to initialize the position of ants.
 */
void init_ants(float* ants) {
  for (int i=0; i<num_ants; i++) {
    ants[i] = random_position();
  }
}

int main() {
  MPI_Init(NULL, NULL);
    
  int rank;
  int num_procs;
  MPI_Comm_rank(MPI_COMM_WORLD, &rank);
  MPI_Comm_size(MPI_COMM_WORLD, &num_procs);

  if (num_ants % num_procs != 0) {
    if (rank == 0) printf("The number of ants must be a multiple of the number of processes.\n");
    MPI_Finalize();
    return 0;
  }
  
  srand(rank);

  // Allocate space in each process for food sources and ants
  // TODO
  
  // Process 0 initializes food sources and ants
  // TODO

  // Process 0 distributes food sources and ants
  // TODO
  
  // Iterative simulation
  double center = 0; // TODO
  for (int iter=0; iter<num_iterations; iter++) {
    // TODO
    
    if (rank == 0) {
      printf("Iteration: %d - Average position: %f\n", iter, center);
    }
  }

  // Free memory
  // TODO
  
  MPI_Finalize();
  return 0;
}
