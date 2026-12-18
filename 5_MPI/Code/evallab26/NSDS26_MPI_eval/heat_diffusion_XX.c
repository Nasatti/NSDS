/*
 * Group number:
 * Group members:
 */

#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <float.h>

// Set DEBUG to 1 to obtain a deterministic matrix and check the correctness of your code
#define DEBUG 0

// Size of the matrix (N x N). It must be a multiple of the number of processes
const int N = 256;

// Number of iterations of the simulation
const int num_iterations = 1000;

// The maximum value is reported every report_every iterations
const int report_every = 10;

// Access the value of matrix A (stored in a linear array, row-major format) in row r and column c.
// It works on any array with rows of N elements (also on a portion of the matrix)
#define val(A, r, c) ((A)[(r) * N + (c)])

// ---------------------------------------------------------------------------------------------
// PROVIDED: do not modify
// ---------------------------------------------------------------------------------------------

// Initializes the N x N matrix A: global borders are 0, other values are pseudo-random in [0, 100)
// With DEBUG = 1 all values are 0, except for a single point in the middle of the matrix (1000)
static void generate_matrix(double *A) {
    for (int r = 0; r < N; r++) {
        for (int c = 0; c < N; c++) {
            if (DEBUG) {
                val(A, r, c) = (r == N / 2 && c == N / 2) ? 1000.0 : 0.0;
            } else if (r == 0 || r == N - 1 || c == 0 || c == N - 1) {
                val(A, r, c) = 0.0;
            } else {
                val(A, r, c) = (double) (rand() % 100);
            }
        }
    }
}

// Prints the maximum value of the matrix at a given iteration and its position
// (index is the position in the linear array: row * N + column)
static void print_max(int iteration, double max, int index) {
    printf("Iteration: %d, max: %.6f, position: (%d, %d)\n", iteration, max, index / N, index % N);
}

// ---------------------------------------------------------------------------------------------

int main(int argc, char **argv) {
    MPI_Init(&argc, &argv);

    int rank, size;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    if (N % size != 0) {
        if (rank == 0) {
            fprintf(stderr, "N (%d) must be a multiple of the number of processes (%d)\n", N, size);
        }
        MPI_Abort(MPI_COMM_WORLD, 1);
    }

    // Process 0 allocates and initializes the matrix (use generate_matrix)
    double *A = NULL;
    if (rank == 0) {
        A = (double *) malloc(sizeof(double) * N * N);
        generate_matrix(A);
    }

    // Distribute the matrix to the processes
    int rows_per_proc = N / size;
    double *cur  = (double *) calloc((rows_per_proc + 2) * N, sizeof(double));
    double *next = (double *) calloc((rows_per_proc + 2) * N, sizeof(double));
    double *local_cur  = cur + N;
    double *local_next = next + N;

    MPI_Scatter(A, rows_per_proc * N, MPI_DOUBLE,
                local_cur, rows_per_proc * N, MPI_DOUBLE, 0, MPI_COMM_WORLD);

    if (rank == 0) {
        free(A);
    }

    // Keep initial values (including global borders) in local_next
    memcpy(local_next, local_cur, sizeof(double) * rows_per_proc * N);

    double *all_max = NULL;
    int *all_idx = NULL;
    if (rank == 0) {
        all_max = (double *) malloc(sizeof(double) * size);
        all_idx = (int *) malloc(sizeof(int) * size);
    }

    int start_row = (rank == 0) ? 2 : 1;
    int end_row = (rank == size - 1) ? rows_per_proc : rows_per_proc + 1;

    for (int it = 1; it <= num_iterations; it++) {
        // Exchange boundary rows with neighbors
        if (rank > 0) {
            MPI_Sendrecv(local_cur, N, MPI_DOUBLE, rank - 1, 0,
                         cur,       N, MPI_DOUBLE, rank - 1, 0,
                         MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        }
        if (rank < size - 1) {
            MPI_Sendrecv(local_cur + (rows_per_proc - 1) * N, N, MPI_DOUBLE, rank + 1, 0,
                         local_cur + rows_per_proc * N,       N, MPI_DOUBLE, rank + 1, 0,
                         MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        }

        // Update internal points using values from the previous iteration (cur -> next)
        for (int r = start_row; r < end_row; r++) {
            for (int c = 1; c < N - 1; c++) {
                val(next, r, c) = (val(cur, r - 1, c) + val(cur, r + 1, c) +
                                   val(cur, r, c - 1) + val(cur, r, c + 1)) / 4.0;
            }
        }

        // Swap cur and next pointers for the next iteration
        double *tmp = cur;
        cur = next;
        next = tmp;
        local_cur = cur + N;
        local_next = next + N;

        if (it % report_every == 0) {
            // Find local maximum and its global linear index (first in row-major order on ties)
            double local_max = -DBL_MAX;
            int local_idx = 0;
            for (int r = 1; r <= rows_per_proc; r++) {
                int global_r = rank * rows_per_proc + (r - 1);
                for (int c = 0; c < N; c++) {
                    double v = val(cur, r, c);
                    if (v > local_max) {
                        local_max = v;
                        local_idx = global_r * N + c;
                    }
                }
            }

            MPI_Gather(&local_max, 1, MPI_DOUBLE, all_max, 1, MPI_DOUBLE, 0, MPI_COMM_WORLD);
            MPI_Gather(&local_idx, 1, MPI_INT, all_idx, 1, MPI_INT, 0, MPI_COMM_WORLD);

            if (rank == 0) {
                double global_max = -DBL_MAX;
                int global_idx = 0;
                for (int p = 0; p < size; p++) {
                    if (all_max[p] > global_max) {
                        global_max = all_max[p];
                        global_idx = all_idx[p];
                    }
                }
                print_max(it, global_max, global_idx);
            }
        }
    }

    // Free the allocated memory
    free(cur);
    free(next);
    if (rank == 0) {
        free(all_max);
        free(all_idx);
    }

    MPI_Finalize();
    return 0;
}
