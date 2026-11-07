#include <stdio.h>
#include <pthread.h>

void* worker(void* arg) {
    int id = *(int*)arg;
    printf("Worker %d: Working!\n", id);
    return NULL;
}

int main(void) {
    pthread_t threads[2];
    int ids[2] = {0, 1};

    // Create two worker threads
    for (int i = 0; i < 2; i++) {
        pthread_create(&threads[i], NULL, worker, &ids[i]);
    }

    // Wait for both workers to finish
    for (int i = 0; i < 2; i++) {
        pthread_join(threads[i], NULL);
    }

    printf("Main: Both workers finished!\n");
    return 0;
}