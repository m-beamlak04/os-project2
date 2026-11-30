#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <pthread.h>
#include <time.h>
#include <semaphore.h>

typedef struct {
    int id;
    int payload;
    int units;
    int is_stop;
} Job;

typedef struct {
    int seq;
    char actor[16];
    char event[16];
    char job_id[16];
    int occupancy;
    int result;
} Event;

typedef struct {
    Job buffer[64];
    int capacity;
    int head;
    int tail;
    int occupancy;
} JobQueue;

typedef enum {
    MODE_CV,
    MODE_SEM
} SyncMode;

typedef struct {
    JobQueue queue;
    SyncMode mode;
    pthread_mutex_t mutex;
    pthread_cond_t not_empty;
    pthread_cond_t not_full;
    sem_t empty_slots;
    sem_t filled_slots;
    Event *events;
    int event_count;
    int event_capacity;
    int produced;
    int dequeued;
    int completed;
    long long result_sum;
    int max_occupancy;
} SharedQueue;

typedef struct {
    int seed;
    int jobs;
    int producers;
    int consumers;
    int capacity;
    int delay_ms;
} Configuration;

typedef struct {
    int id;
    SharedQueue *shared;
    Configuration *config;
} WorkerData;

// Converts a configuration value to an integer and rejects invalid input
int validate_integer(const char *text, int *value) {
    char *end;
    errno = 0;

    long number = strtol(text, &end, 10);

    if (text == end || errno == ERANGE || number < INT_MIN || number > INT_MAX) {
        return 0;
    }

    while (isspace((unsigned char) *end)) {
        end++;
    }

    if (*end != '\0') {
        return 0;
    }

    *value = (int) number;
    return 1;
}

// Reads the configuration file and checks for missing, duplicate, unknown, or invalid
// settings before starting any threads.
int load_config(const char *filename, Configuration *config) {
    FILE *file = fopen(filename, "r");

    if (file == NULL) {
        perror("Cannot open configuration file");
        return 0;
    }

    const char *keys[] = {
        "seed", "jobs", "producers",
        "consumers", "capacity", "delay_ms"
    };

    int minimums[] = {0, 0, 1, 1, 1, 0};
    int maximums[] = {9999, 10000, 8, 8, 64, 10};

    // Track the values we read and which required keys have already appeared
    int values[6] = {0};
    int seen[6] = {0};

    char line[256];
    int line_number = 0;

    while (fgets(line, sizeof(line), file) != NULL) {
        line_number++;

        char *start = line;

        while (isspace((unsigned char) *start)) {
            start++;
        }

        if (*start == '\0' || *start == '#') {
            continue;
        }

        char *equals = strchr(start, '=');

        if (equals == NULL) {
            fprintf(stderr, "Line %d: Expected key=value\n", line_number);
            fclose(file);
            return 0;
        }

        *equals = '\0';

        char *key = start;
        char *value_text = equals + 1;

        char *end = key + strlen(key);

        while (end > key && isspace((unsigned char) end[-1])) {
            *--end = '\0';
        }

        int index = -1;

        for (int i = 0; i < 6; i++) {
            if (strcmp(key, keys[i]) == 0) {
                index = i;
                break;
            }
        }

        if (index == -1) {
            fprintf(stderr, "Line %d: Unknown key '%s'\n",
                    line_number, key);
            fclose(file);
            return 0;
        }

        if (seen[index]) {
            fprintf(stderr, "Line %d: Duplicate key '%s'\n",
                    line_number, key);
            fclose(file);
            return 0;
        }

        int number;

        if (!validate_integer(value_text, &number)) {
            fprintf(stderr, "Line %d: Invalid integer for '%s'\n",
                    line_number, key);
            fclose(file);
            return 0;
        }

        if (number < minimums[index] || number > maximums[index]) {
            fprintf(stderr, "Line %d: '%s' is out of range\n",
                    line_number, key);
            fclose(file);
            return 0;
        }

        values[index] = number;
        seen[index] = 1;
    }

    fclose(file);

    for (int i = 0; i < 6; i++) {
        if (!seen[i]) {
            fprintf(stderr, "Missing configuration key: %s\n", keys[i]);
            return 0;
        }
    }

    config->seed = values[0];
    config->jobs = values[1];
    config->producers = values[2];
    config->consumers = values[3];
    config->capacity = values[4];
    config->delay_ms = values[5];

    return 1;
}

// Adds a job at the tail and wraps around when reaching the end of the buffer.
int enqueue(JobQueue *queue, Job job) {
    if (queue->occupancy == queue->capacity) {
        return 0;
    }

    queue->buffer[queue->tail] = job;
    queue->tail = (queue->tail + 1) % queue->capacity;
    queue->occupancy++;

    return 1;
}

// Removes the oldest job from the head of the queue to maintain FIFO order.
int dequeue(JobQueue *queue, Job *job) {
    if (queue->occupancy == 0) {
        return 0;
    }

    *job = queue->buffer[queue->head];
    queue->head = (queue->head + 1) % queue->capacity;
    queue->occupancy--;

    return 1;
}

// Initializes the shared queue and synchronization resources.
// If initialization fails, previously initialized resources are cleaned up.
int initialize_shared_queue(SharedQueue *shared, int capacity, int jobs, int consumers, SyncMode mode) {
    shared->mode = mode;
    shared->queue.capacity = capacity;
    shared->queue.head = 0;
    shared->queue.tail = 0;
    shared->queue.occupancy = 0;
    shared->event_count = 0;
    shared->event_capacity = 3 * jobs + 2 * consumers;
    // Each normal job has three events, and each STOP job has two events.
    shared->produced = 0;
    shared->dequeued = 0;
    shared->completed = 0;
    shared->result_sum = 0;
    shared->max_occupancy = 0;

    shared->events = malloc(
        shared->event_capacity * sizeof(Event)
    );

    if (shared->events == NULL) {
        return 0;
    }

    if (pthread_mutex_init(&shared->mutex, NULL) != 0) {
        free(shared->events);
        return 0;
    }

    if (pthread_cond_init(&shared->not_empty, NULL) != 0) {
        pthread_mutex_destroy(&shared->mutex);
        free(shared->events);
        return 0;
    }

    if (pthread_cond_init(&shared->not_full, NULL) != 0) {
        pthread_cond_destroy(&shared->not_empty);
        pthread_mutex_destroy(&shared->mutex);
        free(shared->events);
        return 0;
    }

    // Initially, all queue slots are empty and no jobs are available.
    if (mode == MODE_SEM) {
        if (sem_init(&shared->empty_slots, 0, capacity) != 0) {
            pthread_cond_destroy(&shared->not_full);
            pthread_cond_destroy(&shared->not_empty);
            pthread_mutex_destroy(&shared->mutex);
            free(shared->events);
            return 0;
        }

        if (sem_init(&shared->filled_slots, 0, 0) != 0) {
            sem_destroy(&shared->empty_slots);
            pthread_cond_destroy(&shared->not_full);
            pthread_cond_destroy(&shared->not_empty);
            pthread_mutex_destroy(&shared->mutex);
            free(shared->events);
            return 0;
        }
    }

    return 1;
}

// Records an event while the caller holds the queue mutex.
int record_event(SharedQueue *shared, const char *actor, const char *event, const char *job_id, int result) {
    if (shared->event_count >= shared->event_capacity) {
        return 0;
    }

    Event *entry = &shared->events[shared->event_count];

    entry->seq = shared->event_count + 1;
    snprintf(entry->actor, sizeof(entry->actor), "%s", actor);
    snprintf(entry->event, sizeof(entry->event), "%s", event);
    snprintf(entry->job_id, sizeof(entry->job_id), "%s", job_id);

    entry->occupancy = shared->queue.occupancy;
    entry->result = result;

    shared->event_count++;

    return 1;
}

// Releases the synchronization resources after all threads have finished
void destroy_shared_queue(SharedQueue *shared) {
    if (shared->mode == MODE_SEM) {
        sem_destroy(&shared->filled_slots);
        sem_destroy(&shared->empty_slots);
    }

    pthread_cond_destroy(&shared->not_full);
    pthread_cond_destroy(&shared->not_empty);
    pthread_mutex_destroy(&shared->mutex);
    free(shared->events);
}

// Generates consistent job values based on the job ID and configuration seed.
Job create_job(int id, int seed) {
    Job job;

    job.id = id;
    job.payload = (37 * id + 11 * seed) % 1000;
    job.units = 1 + ((id + seed) % 5);
    job.is_stop = 0;

    return job;
}

// Safely adds a job using the selected synchronization mode.
// The producer waits when there is no available space in the queue.
void put_job(SharedQueue *shared, Job job, const char *actor) {
    if (shared->mode == MODE_SEM) {
        // Wait for an available queue slot before locking.
        while (sem_wait(&shared->empty_slots) == -1) {
            if (errno != EINTR) {
                perror("sem_wait empty_slots");
                exit(EXIT_FAILURE);
            }
        }
    }

    pthread_mutex_lock(&shared->mutex);

    if (shared->mode == MODE_CV) {
        // Recheck the queue condition after waking up.
        while (shared->queue.occupancy == shared->queue.capacity) {
            pthread_cond_wait(&shared->not_full, &shared->mutex);
        }
    }

    enqueue(&shared->queue, job);

    if (!job.is_stop) {
        shared->produced++;
    }

    if (shared->queue.occupancy > shared->max_occupancy) {
        shared->max_occupancy = shared->queue.occupancy;
    }

    char job_id[16];

    if (job.is_stop) {
        snprintf(job_id, sizeof(job_id), "STOP%d", job.id);

        if (!record_event(shared, actor, "STOP_ENQ", job_id, -1)) {
            fprintf(stderr, "Failed to record STOP_ENQ event.\n");
            exit(EXIT_FAILURE);
        }
    } else {
        snprintf(job_id, sizeof(job_id), "%d", job.id);

        if (!record_event(shared, actor, "ENQ", job_id, -1)) {
            fprintf(stderr, "Failed to record ENQ event.\n");
            exit(EXIT_FAILURE);
        }
    }

    // Wake a consumer that may be waiting for a job
    if (shared->mode == MODE_CV) {
        pthread_cond_signal(&shared->not_empty);
    }

    pthread_mutex_unlock(&shared->mutex);

    // Notify a waiting consumer that another job is available.
    if (shared->mode == MODE_SEM) {
        if (sem_post(&shared->filled_slots) == -1) {
            perror("sem_post filled_slots");
            exit(EXIT_FAILURE);
        }
    }
}

// Safely removes a job using the selected synchronization mode.
// The consumer waits when there are no available jobs.
Job get_job(SharedQueue *shared, const char *actor) {
    if (shared->mode == MODE_SEM) {
        // Wait until a job is available before locking.
        while (sem_wait(&shared->filled_slots) == -1) {
            if (errno != EINTR) {
                perror("sem_wait filled_slots");
                exit(EXIT_FAILURE);
            }
        }
    }

    pthread_mutex_lock(&shared->mutex);

    if (shared->mode == MODE_CV) {
        // Recheck that a job is available after waking up.
        while (shared->queue.occupancy == 0) {
            pthread_cond_wait(&shared->not_empty, &shared->mutex);
        }
    }

    Job job;
    dequeue(&shared->queue, &job);

    if (!job.is_stop) {
        shared->dequeued++;
    }

    char job_id[16];

    if (job.is_stop) {
        snprintf(job_id, sizeof(job_id), "STOP%d", job.id);

        if (!record_event(shared, actor, "STOP_GET", job_id, -1)) {
            fprintf(stderr, "Failed to record STOP_GET event.\n");
            exit(EXIT_FAILURE);
        }
    } else {
        snprintf(job_id, sizeof(job_id), "%d", job.id);

        if (!record_event(shared, actor, "DEQ", job_id, -1)) {
            fprintf(stderr, "Failed to record DEQ event.\n");
            exit(EXIT_FAILURE);
        }
    }

    // Wake a producer that may be waiting for space
    if (shared->mode == MODE_CV) {
        pthread_cond_signal(&shared->not_full);
    }

    pthread_mutex_unlock(&shared->mutex);

    // Return the empty-slot permit so another producer can add a job.
    if (shared->mode == MODE_SEM) {
        if (sem_post(&shared->empty_slots) == -1) {
            perror("sem_post empty_slots");
            exit(EXIT_FAILURE);
        }
    }

    return job;
}

// Each producer generates its assigned job IDs without overlapping with the other producers
void *producer_worker(void *arg) {
    WorkerData *data = (WorkerData *) arg;

    int id = data->id;
    Configuration *config = data->config;

    char actor[16];
    snprintf(actor, sizeof(actor), "P%d", id);

    for (int job_id = id + 1; job_id <= config->jobs; job_id += config->producers) {
        Job job = create_job(job_id, config->seed);
        put_job(data->shared, job, actor);
    }

    return NULL;
}

void *consumer_worker(void *arg) {
    WorkerData *data = (WorkerData *) arg;

    char actor[16];
    snprintf(actor, sizeof(actor), "C%d", data->id);

    while (1) {
        Job job = get_job(data->shared, actor);

        // A STOP job tells this consumer to exit its loop
        if (job.is_stop) {
            break;
        }

        // Simulate processing time without holding the queue mutex.
        struct timespec delay;
        delay.tv_sec = 0;
        delay.tv_nsec = job.units * data->config->delay_ms * 1000000L;

        while (nanosleep(&delay, &delay) == -1 && errno == EINTR) {
            // Continue sleeping for the remaining time if interrupted.
        }

        int result = job.payload * job.units + job.id;

        printf("C%d completed Job %d: result=%d\n",
               data->id, job.id, result);

        char job_id[16];
        snprintf(job_id, sizeof(job_id), "%d", job.id);

        // Record completion under the mutex, after processing outside the critical section.
        pthread_mutex_lock(&data->shared->mutex);

        if (!record_event(data->shared, actor, "DONE", job_id, result)) {
            fprintf(stderr, "Failed to record DONE event.\n");
            exit(EXIT_FAILURE);
        }

        data->shared->completed++;
        data->shared->result_sum += result;

        pthread_mutex_unlock(&data->shared->mutex);
    }

    return NULL;
}

long long elapsed_milliseconds(struct timespec start, struct timespec end) {
    long long seconds = end.tv_sec - start.tv_sec;
    long long nanoseconds = end.tv_nsec - start.tv_nsec;

    return seconds * 1000 + nanoseconds / 1000000;
}

// Writes the recorded events to a CSV file after all worker threads have finished.
int write_events_csv(const SharedQueue *shared, const char *filename) {
    FILE *file = fopen(filename, "w");

    if (file == NULL) {
        perror("Failed to open events CSV");
        return 0;
    }

    fprintf(file, "seq,actor,event,job_id,occupancy,result\n");

    for (int i = 0; i < shared->event_count; i++) {
        const Event *entry = &shared->events[i];

        if (fprintf(file, "%d,%s,%s,%s,%d,", entry->seq, entry->actor, entry->event, entry->job_id,
                    entry->occupancy) < 0) {
            fclose(file);
            return 0;
        }

        // Events without a processing result are represented by a dash.
        if (entry->result == -1) {
            fprintf(file, "-\n");
        } else {
            fprintf(file, "%d\n", entry->result);
        }
    }

    if (fclose(file) != 0) {
        perror("Failed to close events CSV");
        return 0;
    }

    return 1;
}

int main(int argc, char *argv[]) {
    if (argc != 3) {
        fprintf(stderr, "Usage: %s <cv|sem> <config_file>\n", argv[0]);
        return EXIT_FAILURE;
    }

    SyncMode mode;

    if (strcmp(argv[1], "cv") == 0) {
        mode = MODE_CV;
    } else if (strcmp(argv[1], "sem") == 0) {
        mode = MODE_SEM;
    } else {
        fprintf(stderr, "Invalid mode. Use cv or sem.\n");
        return EXIT_FAILURE;
    }

    Configuration config;

    if (!load_config(argv[2], &config)) {
        return EXIT_FAILURE;
    }

    SharedQueue shared;

    if (!initialize_shared_queue(&shared, config.capacity, config.jobs, config.consumers, mode)) {
        fprintf(stderr, "Failed to initialize shared queue.\n");
        return 1;
    }

    shared.mode = mode;

    pthread_t producers[8];
    pthread_t consumers[8];

    WorkerData producer_data[8];
    WorkerData consumer_data[8];

    struct timespec start_time;

    // Use a monotonic clock to measure execution time.
    clock_gettime(CLOCK_MONOTONIC, &start_time);

    for (int i = 0; i < config.consumers; i++) {
        consumer_data[i] = (WorkerData){i, &shared, &config};

        pthread_create(&consumers[i], NULL, consumer_worker, &consumer_data[i]);
    }

    for (int i = 0; i < config.producers; i++) {
        producer_data[i] = (WorkerData){i, &shared, &config};

        pthread_create(&producers[i], NULL, producer_worker, &producer_data[i]);
    }

    // Wait for all producers before adding STOP jobs, so consumers do not exit while normal
    // jobs are still being produced.
    for (int i = 0; i < config.producers; i++) {
        pthread_join(producers[i], NULL);
    }

    // Add one STOP job per consumer so every consumer can exit normally.
    for (int i = 0; i < config.consumers; i++) {
        Job stop = {0};
        stop.is_stop = 1;
        stop.id = i + 1;

        put_job(&shared, stop, "MAIN");
    }

    // Wait for all consumers to exit before destroying the shared queue
    for (int i = 0; i < config.consumers; i++) {
        pthread_join(consumers[i], NULL);
    }

    struct timespec end_time;
    clock_gettime(CLOCK_MONOTONIC, &end_time);

    long long elapsed_ms = elapsed_milliseconds(start_time, end_time);

    printf("Recorded events: %d\n", shared.event_count);

    if (!write_events_csv(&shared, "events.csv")) {
        fprintf(stderr, "Failed to write events.csv\n");
        destroy_shared_queue(&shared);
        return EXIT_FAILURE;
    }

    printf("Event trace saved to events.csv\n");

    printf("jobs=%d\n", config.jobs);
    printf("produced=%d\n", shared.produced);
    printf("dequeued=%d\n", shared.dequeued);
    printf("completed=%d\n", shared.completed);
    printf("result_sum=%lld\n", shared.result_sum);
    printf("max_occupancy=%d\n", shared.max_occupancy);
    printf("elapsed_ms=%lld\n", elapsed_ms);

    destroy_shared_queue(&shared);

    printf("All threads finished successfully.\n");

    return 0;
}
