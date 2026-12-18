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
const float max = 50;
const float len = max - min;
const int num_ants = 6; // divisibile sia per 2 che per 3 per il test veloce
const int num_food_sources = 3;
const int num_iterations = 10;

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
  int local_num_ant = num_ants / num_procs;
  float *food_sources = (float *)malloc(sizeof(float) * num_food_sources);
  float *local_ants = (float *)malloc(sizeof(float) * local_num_ant);
  float *ants = NULL;
  if(rank == 0){
    ants = (float *) malloc(sizeof(float) * num_ants);
  }

  // Process 0 initializes food sources and ants
  if(rank == 0){
    init_food_sources(food_sources);
    init_ants(ants);
    printf("[P0] Sorgenti di cibo: ");
    for (int j = 0; j < num_food_sources; j++) printf("%.1f ", food_sources[j]);
    printf("\n");
  }

  // Process 0 distributes food sources and ants
  MPI_Bcast(food_sources, num_food_sources, MPI_FLOAT, 0, MPI_COMM_WORLD);
  MPI_Scatter(ants, local_num_ant, MPI_FLOAT, local_ants, local_num_ant, MPI_FLOAT, 0, MPI_COMM_WORLD);

  printf("[P%d] Formiche iniziali ricevute: ", rank);
  for (int i = 0; i < local_num_ant; i++) printf("%.1f ", local_ants[i]);
  printf("\n");
  
  // Iterative simulation
  double local_sum = 0;
  double global_sum = 0;
  double center = 0;

  for (int i = 0; i < local_num_ant; i++) local_sum += local_ants[i];
  MPI_Allreduce(&local_sum, &global_sum, 1, MPI_DOUBLE, MPI_SUM, MPI_COMM_WORLD);
  center = global_sum / num_ants;

  for (int iter=0; iter<num_iterations; iter++) {
    local_sum = 0;

    for (int i = 0; i < local_num_ant; i++) {
      float nearest_food = food_sources[0];
      float min_dist = fabs(food_sources[0] - local_ants[i]);

      //fonte più vicina
      for(int j = 1; j < num_food_sources; j++){
        float dist = fabs(food_sources[j] - local_ants[i]);
        if(dist < min_dist){
          min_dist = dist;
          nearest_food = food_sources[j];
        }
      }

      //le due forze (con segno: target - posizione)
      float f1 = 0.01f * (nearest_food - local_ants[i]);
      float f2 = 0.012f * ((float) center - local_ants[i]);

      //posizione formiche
      local_ants[i] += f1 + f2;
      local_sum += local_ants[i];

      printf("[P%d iter %d] formica %d -> nearest_food=%.1f, f1=%.2f, f2=%.2f -> nuova pos=%.2f\n",
               rank, iter, i, nearest_food, f1, f2, local_ants[i]);
      
    }

    //ricalcola centro
    MPI_Allreduce(&local_sum, &global_sum, 1, MPI_DOUBLE, MPI_SUM, MPI_COMM_WORLD);
    center = global_sum / num_ants;
  
    if (rank == 0) {
      printf("Iteration: %d - Average position: %f\n", iter, center);
    }
  }

  // Free memory
  // TODO
  free(food_sources);
  free(local_ants);
  if(rank == 0) free(ants);
  
  MPI_Finalize();
  return 0;
}
