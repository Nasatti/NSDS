#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <math.h>

// Group number:
// Group members:

const double L = 4.0;                 // Length of the 1d domain
const int n = 8;                      // Total number of points (4 per proc con -np 2)
const int iterations_per_round = 2;   // Number of iterations for each round of simulation
const double allowed_diff = 0.1;      // Stopping condition: maximum allowed difference between values

double initial_condition(double x, double L) {
    return fabs(x - L / 2);
}

int main(int argc, char** argv) {
    MPI_Init(&argc, &argv);

    int rank, size;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    // Variables declaration and initialization
    // TODO
    int local_n = n / size;
    double *temp_points = (double *)calloc(local_n, sizeof(double));
    for(int i = 0; i < local_n; i++){
        double x = L * (local_n * rank + i) / (n - 1);
        temp_points[i] = initial_condition(x, L);
    }

    for(int i = 0; i < local_n; i++){
        printf("[P-%d] init temp_point[%d] = %.3f\n", rank, i, temp_points[i]);
    }

    int round = 0;
    while (1) {
        if (rank == 0) printf("\n--- round %d ---\n", round + 1);
        // Perform one round of iterations
        round++;
        for (int t = 0; t < iterations_per_round; t++) {
            // 1. Exchange boundary data with neighboring processes (rank - 1 and rank + 1)
            // 2. Update each point as the average of itself and its neighbors
            double t1 = 0, t2 = 0;
            if(rank != 0) MPI_Sendrecv(&temp_points[0], 1, MPI_DOUBLE, rank - 1, 0, &t1, 1, MPI_DOUBLE, rank - 1, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            if(rank != size - 1) MPI_Sendrecv(&temp_points[local_n - 1], 1, MPI_DOUBLE, rank + 1, 0, &t2, 1, MPI_DOUBLE, rank + 1, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            
            printf("[P-%d t=%d]: t1=%.3f ; t2=%.3f\n", rank, t, t1, t2);

            for (int i = 0; i < local_n; i++){
                double left  = (i == 0)           ? t1 : temp_points[i - 1];
                double right = (i == local_n - 1) ? t2 : temp_points[i + 1];
                if(rank == 0 && i == 0) temp_points[i] = (temp_points[i] + right) / 2;
                else if(rank == size - 1 && i == local_n - 1) temp_points[i] = (temp_points[i] + left) / 2;
                else temp_points[i] = (temp_points[i] + left + right) / 3;
                
                printf("[P-%d t=%d]: temp_point[%d]=%.3f (left=%.3f ; right=%.3f)\n", rank, t, i, temp_points[i], left, right);
            }
        }


        // TODO: Compute global minimum and maximum, then max_diff = global_max - global_min
        double global_min = 0, global_max = 0, max_diff = 0;
        double local_min = temp_points[0], local_max = temp_points[0];
        for(int i = 0; i < local_n; i++){
            if(temp_points[i] < local_min) local_min = temp_points[i];
            else if(temp_points[i] > local_max) local_max = temp_points[i];    
        }

        printf("[P-%d]: local_max=%.3f ; local_min=%.3f\n", rank, local_max, local_min);

        MPI_Allreduce(&local_max, &global_max, 1, MPI_DOUBLE, MPI_MAX, MPI_COMM_WORLD);
        MPI_Allreduce(&local_min, &global_min, 1, MPI_DOUBLE, MPI_MIN, MPI_COMM_WORLD);
        max_diff = global_max - global_min;

        if (rank == 0) {
            printf("GLOBAL MAX=%.3f ; GLOBAL MIN=%.3f\n", global_max, global_min);
            printf("Round: %d\tMin: %.5f\tMax: %.5f\tDiff: %.5f\n", round, global_min, global_max, max_diff);
        }

        // TODO: Implement stopping condition (break when max_diff < allowed_diff)
        if(max_diff < allowed_diff) break;
    }

    // TODO: Deallocation
    free(temp_points);

    MPI_Finalize();
    return 0;
}
