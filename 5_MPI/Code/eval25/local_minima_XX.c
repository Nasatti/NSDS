#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

// Group number: XX
// Group members:

const int N = 256;
// const int N = 64;

// Allocates and initializes matrix
int *generate_matrix() {
  int *A = (int *)malloc(N * N * sizeof(int));
  for (int i = 0; i < N * N; i++) {
    A[i] = rand() % 100;
  }
  return A;
}

// Returns the value at the given row and column
int val(int *A, int r, int c) { return A[r * N + c]; }

// ASSUMING we're not in bounds
int isLocalMin(int *rows, int r, int c) {
  int curr = val(rows, r, c);
  int up = val(rows, r - 1, c);
  int down = val(rows, r + 1, c);
  int left = val(rows, r, c - 1);
  int right = val(rows, r, c + 1);

  return curr < up && curr < down && curr < left && curr < right;
}

void print_matrix(int *matrix, int rows, int cols) {
  for (int r = 0; r < rows; r++) {
    for (int c = 0; c < cols; c++) {
      printf("%3d ", val(matrix, r, c));
    }
    printf("\n");
  }
  printf("\n");
}

int main(int argc, char **argv) {
  MPI_Init(&argc, &argv);

  int rank, size;
  MPI_Comm_rank(MPI_COMM_WORLD, &rank);
  MPI_Comm_size(MPI_COMM_WORLD, &size);

  // ------------------------------------------------------------
  // Generate matrix on rank 0
  // ------------------------------------------------------------
  // TODO
  int rows_per_proc = N / size;
  //numeri assegnati al processo
  int *buffer = (int *)calloc((rows_per_proc + 2) * N, sizeof(int));
  //punta alla prima riga
  int *local = buffer + N;
  //array conteggi
  int *local_result = (int *)calloc(rows_per_proc, sizeof(int));
  //risultati
  int *result = (int *)calloc(N, sizeof(int));

  int *full = NULL;
  if(rank == 0){
    full = generate_matrix();
  }
  // ------------------------------------------------------------
  // Distribute rows to all processes
  // ------------------------------------------------------------
  // TODO
  MPI_Scatter(full, rows_per_proc * N, MPI_INT, local, rows_per_proc * N, MPI_INT, 0, MPI_COMM_WORLD);

  // ------------------------------------------------------------
  // Exchange boundary rows with neighbors (rank - 1 and rank + 1)
  // ------------------------------------------------------------
  // TODO

  if(rank != 0) MPI_Sendrecv(local, N, MPI_INT, rank - 1, 0, buffer, N, MPI_INT, rank - 1, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
  if(rank != size - 1) MPI_Sendrecv(local + (rows_per_proc - 1) * N, N, MPI_INT, rank + 1, 0, local + rows_per_proc * N, N, MPI_INT, rank + 1, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

  // ------------------------------------------------------------
  // Compute local minima per row (excluding GLOBAL borders)
  // ------------------------------------------------------------
  // TODO

  int start_row = (rank == 0) ? 2 : 1;
  int end_row = (rank == size - 1) ? rows_per_proc : rows_per_proc + 1;
  for(int r = start_row; r < end_row; r++){
    for(int c = 1; c < N - 1; c++){
      if(isLocalMin(buffer, r, c)) local_result[r - 1]++;
    }
  }

  // ------------------------------------------------------------
  // Gather results on rank 0 and print:
  //   printf("- Row: %d, local minima: %d\n", r, results[r]);
  // ------------------------------------------------------------
  // TODO
  MPI_Gather(local_result, rows_per_proc, MPI_INT, result, rows_per_proc, MPI_INT, 0, MPI_COMM_WORLD);

  if (rank == 0) {
    for (int r = 0; r < N; r++) {
      printf("- Row: %d, local minima: %d\n", r, result[r]);
    }
  }

  // ------------------------------------------------------------
  // Free allocated memory
  // ------------------------------------------------------------
  // TODO
  free(buffer);
  free(local_result);
  free(result);
  if(rank == 0) free(full);

  MPI_Finalize();
  return 0;
}
