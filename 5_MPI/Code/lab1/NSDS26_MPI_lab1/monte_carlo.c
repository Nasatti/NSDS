#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <mpi.h>

// ogni processo lancia 10 milioni punti casuali
const int num_iter_per_proc = 10 * 1000 * 1000;

int main() {
  //inizializza runtime MPI
  MPI_Init(NULL, NULL);
    
  //ID processo
  int rank;
  //# processi
  int num_procs;
  //processo 0 raccoglierà la somma totale
  int sum;
  
  //processo chiede rank e la propria taglia
  MPI_Comm_rank(MPI_COMM_WORLD, &rank);
  MPI_Comm_size(MPI_COMM_WORLD, &num_procs);

  //seme diverso per ogni processo
  srand(time(NULL) + rank);

  // TODO
  int count = 0;
  for(int i = 0; i < num_iter_per_proc; i++){
    double x = ((double) rand()) / RAND_MAX;
    double y = ((double) rand()) / RAND_MAX;

    if(x*x + y*y <= 1.0){
      count++;
    }
  }
  /* 
  prende variabile count di tutti e li somma insieme (solo per rank = 0)
  - &count: indirizzo dato locale per ogni processi
  - &sum: indirzzo processo root salva risultato finale
  - 1: #elementi che manda un oggetto
  - MPI_INT: tipo dato
  - MPI_SUM: operazione riduzione (MPI_MAX, MPI_MIN, MPI_PROD)
  - 0: rank processo root
  - MPI_COMM_WORLD: il gruppo di processi coinvolti
  */
  MPI_Reduce(&count, &sum, 1, MPI_INT, MPI_SUM, 0, MPI_COMM_WORLD);
  
  //solo processo con rank == 0 entra
  if (rank == 0) {
    double pi = (4.0*sum) / (num_iter_per_proc*num_procs);
    printf("Pi = %f\n", pi);
  }
    
  //chiude MPI in modo pulito
  MPI_Finalize();
  return 0;
}
