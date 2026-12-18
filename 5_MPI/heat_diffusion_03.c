/*
 * Group number: 03
 * Group members: Alberto Spezzapria, Arsenii Prykhodko, Riccardo Nasatti
 */

 //Ci siamo accorti verso la fine di aver interpretato male la consegna: il nostro algoritmo calcola i nuovi valori dinamicamente, senza considerare la versione precedente, computando così valori diversi rispetto al debug richiesto

#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <float.h>

// Set DEBUG to 1 to obtain a deterministic matrix and check the correctness of your code
#define DEBUG 1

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

    int rows_per_process = N / size;
    double *A = NULL;
    double *local_A = malloc(sizeof(double) * (N * N / size));
    // TODO: Process 0 allocates and initializes the matrix (use generate_matrix)
    if(rank == 0) {
        A = malloc(sizeof(double) * N * N);
        generate_matrix(A);
    }

    // TODO: Distribute the matrix to the processes
    MPI_Scatter(A, N*N/size, MPI_DOUBLE, local_A, N*N/size, MPI_DOUBLE, 0, MPI_COMM_WORLD);

    double *unknown_top_row = malloc(sizeof(double) * N);
    double *unknown_bottom_row = malloc(sizeof(double) * N);

    for (int it = 1; it <= num_iterations; it++) {
        // TODO: Implement one iteration of the simulation
        if(rank != 0) {
            for(int c = 0; c < N; c++) {
                MPI_Sendrecv(&val(local_A, 0, c), 1, MPI_DOUBLE, rank-1, 0, &unknown_top_row[c], 1, MPI_DOUBLE, rank-1, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            }        
        }
        if(rank != size - 1) {
            for(int c = 0; c < N; c++) {
                MPI_Sendrecv(&val(local_A, rows_per_process-1, c), 1, MPI_DOUBLE, rank+1, 0, &unknown_bottom_row[c], 1, MPI_DOUBLE, rank+1, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            }
        }
        
        for(int c = 1; c < N - 1; c++) {
            local_A[c] = (unknown_top_row[c] + val(local_A, 1, c) + val(local_A, 0, c-1) + val(local_A, 0, c+1))/4.0;
        }


        for(int r = 1; r < rows_per_process - 1; r++) {
            for(int c = 1; c < N - 1; c++) {
                local_A[r * N + c] = (val(local_A, r-1, c) + val(local_A, r+1, c) + val(local_A, r, c-1) + val(local_A, r, c+1)) / 4.0;
            }
        }

        for(int c = 1; c < N - 1; c++) {
            local_A[(rows_per_process-1)*N + c] = (unknown_bottom_row[c] + val(local_A, rows_per_process-2, c) + val(local_A, rows_per_process-1, c-1) + val(local_A, rows_per_process-1, c+1))/4.0;
        }

        MPI_Barrier(MPI_COMM_WORLD);

        MPI_Gather(local_A, N*rows_per_process, MPI_DOUBLE, A, N*rows_per_process, MPI_DOUBLE, 0, MPI_COMM_WORLD);

        if (it % report_every == 0) {
             // TODO: Process 0 reports the maximum value and its position (use print_max)
            if(rank == 0) {
                double max = 0.0;
                int max_r;
                int max_c;
                for(int r = 0; r < N; r++) {
                    for(int c = 0; c < N; c++) {
                        if(val(A, r, c) > max) {
                            max = val(A, r,c);
                            max_r = r;
                            max_c = c;
                        }
                    }
                }
                print_max(it, max, max_r * N + max_c);
            }
        }
    }

    // TODO: Free the allocated memory
    free(local_A);
    free(unknown_top_row);
    free(unknown_bottom_row);
    if(rank == 0) free(A);

    MPI_Finalize();
    return 0;
}
