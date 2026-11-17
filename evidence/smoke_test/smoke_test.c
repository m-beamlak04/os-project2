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
        int result = pthread_create(&threads[i], NULL, worker, &ids[i]);

        if (result != 0) {
            fprintf(stderr, "Failed to create worker %d: %d\n", i, result);
            return 1;
        }
    }

    // Wait for both workers to finish
    for (int i = 0; i < 2; i++) {
        int result = pthread_join(threads[i], NULL);

        if (result != 0) {
            fprintf(stderr, "Failed to join worker %d: %d\n", i, result);
            return 1;
        }
    }

    printf("Main: Both workers finished!\n");
    return 0;
}