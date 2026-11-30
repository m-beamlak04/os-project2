#include <stdio.h>
#include <pthread.h>
#include <stdatomic.h>
#include <string.h>

// Individual reads and writes are atomic, but the entire read-modify-write operation is not.
atomic_int counter = 0;

pthread_mutex_t gate_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t gate_cv = PTHREAD_COND_INITIALIZER;
pthread_mutex_t repair_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t trace_mutex = PTHREAD_MUTEX_INITIALIZER;

int trace_seq = 0;
int readers_ready = 0;

// Intentionally demonstrates a lost update by allowing both threads to read the same counter
// value before either thread writes.
void *worker(void *arg) {
    int id = *(int *) arg;

    int temp = atomic_load(&counter);

    // Protect the trace sequence and output from concurrent access.
    pthread_mutex_lock(&trace_mutex);
    printf("%d. T%d READ counter=%d, private=%d\n",
           ++trace_seq, id, temp, temp);
    pthread_mutex_unlock(&trace_mutex);

    temp = temp + 1;

    // Make both threads finish reading the counter before either can write.
    pthread_mutex_lock(&gate_mutex);

    readers_ready++;

    if (readers_ready == 2) {
        pthread_cond_broadcast(&gate_cv);
    } else {
        while (readers_ready < 2) {
            pthread_cond_wait(&gate_cv, &gate_mutex);
        }
    }

    pthread_mutex_unlock(&gate_mutex);

    pthread_mutex_lock(&trace_mutex);

    // Both threads write the same incremented value, causing a lost update.
    atomic_store(&counter, temp);
    printf("%d. T%d WRITE private=%d to counter\n",
           ++trace_seq, id, temp);

    pthread_mutex_unlock(&trace_mutex);

    return NULL;
}

// Prevents the lost update by protecting the entire read-modify-write operation.
void *repaired_worker(void *arg) {
    int id = *(int *) arg;

    // Hold the mutex until the counter update is complete
    pthread_mutex_lock(&repair_mutex);

    int temp = atomic_load(&counter);
    pthread_mutex_lock(&trace_mutex);
    printf("%d. T%d READ counter=%d, private=%d\n",
           ++trace_seq, id, temp, temp);
    pthread_mutex_unlock(&trace_mutex);

    temp = temp + 1;
    atomic_store(&counter, temp);

    pthread_mutex_lock(&trace_mutex);
    printf("%d. T%d WRITE private=%d to counter\n",
           ++trace_seq, id, temp);
    pthread_mutex_unlock(&trace_mutex);

    pthread_mutex_unlock(&repair_mutex);

    return NULL;
}

int main(int argc, char *argv[]) {
    void * (*selected_worker)(void *) = NULL;

    if (argc > 2) {
        fprintf(stderr, "Too many arguments.\n");
        return 1;
    }

    // Select the experiment mode, using the repaired version by default.
    if (argc == 1) {
        selected_worker = repaired_worker;
    } else if (strcmp(argv[1], "broken") == 0) {
        selected_worker = worker;
    } else if (strcmp(argv[1], "repaired") == 0) {
        selected_worker = repaired_worker;
    } else {
        fprintf(stderr, "Invalid mode.\n");
        return 1;
    }

    pthread_t threads[2];
    int ids[2] = {0, 1};

    atomic_store(&counter, 0);

    // Create two worker threads
    for (int i = 0; i < 2; i++) {
        int result = pthread_create(&threads[i], NULL, selected_worker, &ids[i]);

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

    printf("Final Counter: %d\n", atomic_load(&counter));
    return 0;
}
