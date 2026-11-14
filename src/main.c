#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <pthread.h>

typedef struct {
    int id;
    int payload;
    int units;
    int is_stop;
} Job;

typedef struct {
    Job buffer[64];
    int capacity;
    int head;
    int tail;
    int occupancy;
} JobQueue;

typedef struct {
    JobQueue queue;

    pthread_mutex_t mutex;
    pthread_cond_t not_empty;
    pthread_cond_t not_full;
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

int validate_integer(const char *text, int *value) {
    char *end;
    errno = 0;

    long number = strtol(text, &end, 10);

    if (text == end || errno == ERANGE ||
        number < INT_MIN || number > INT_MAX) {
        return 0;
        }

    while (isspace((unsigned char)*end)) {
        end++;
    }

    if (*end != '\0') {
        return 0;
    }

    *value = (int)number;
    return 1;
}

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

    int values[6] = {0};
    int seen[6] = {0};

    char line[256];
    int line_number = 0;

    while (fgets(line, sizeof(line), file) != NULL) {
        line_number++;

        char *start = line;

        while (isspace((unsigned char)*start)) {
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

        while (end > key && isspace((unsigned char)end[-1])) {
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

int enqueue(JobQueue *queue, Job job) {
    if (queue->occupancy == queue->capacity) {
        return 0;
    }

    queue->buffer[queue->tail] = job;
    queue->tail = (queue->tail + 1) % queue->capacity;
    queue->occupancy++;

    return 1;
}

int dequeue(JobQueue *queue, Job *job) {
    if (queue->occupancy == 0) {
        return 0;
    }

    *job = queue->buffer[queue->head];
    queue->head = (queue->head + 1) % queue->capacity;
    queue->occupancy--;

    return 1;
}

int initialize_shared_queue(SharedQueue *shared, int capacity) {
    shared->queue.capacity = capacity;
    shared->queue.head = 0;
    shared->queue.tail = 0;
    shared->queue.occupancy = 0;

    if (pthread_mutex_init(&shared->mutex, NULL) != 0) {
        return 0;
    }

    if (pthread_cond_init(&shared->not_empty, NULL) != 0) {
        pthread_mutex_destroy(&shared->mutex);
        return 0;
    }

    if (pthread_cond_init(&shared->not_full, NULL) != 0) {
        pthread_cond_destroy(&shared->not_empty);
        pthread_mutex_destroy(&shared->mutex);
        return 0;
    }

    return 1;
}

void destroy_shared_queue(SharedQueue *shared) {
    pthread_cond_destroy(&shared->not_full);
    pthread_cond_destroy(&shared->not_empty);
    pthread_mutex_destroy(&shared->mutex);
}

Job create_job(int id, int seed) {
    Job job;

    job.id = id;
    job.payload = (37 * id + 11 * seed) % 1000;
    job.units = 1 + ((id + seed) % 5);
    job.is_stop = 0;

    return job;
}

void put_job(SharedQueue *shared, Job job) {
    pthread_mutex_lock(&shared->mutex);

    while (shared->queue.occupancy == shared->queue.capacity) {
        pthread_cond_wait(&shared->not_full, &shared->mutex);
    }

    enqueue(&shared->queue, job);

    pthread_cond_signal(&shared->not_empty);
    pthread_mutex_unlock(&shared->mutex);
}

Job get_job(SharedQueue *shared) {
    pthread_mutex_lock(&shared->mutex);

    while (shared->queue.occupancy == 0) {
        pthread_cond_wait(&shared->not_empty, &shared->mutex);
    }

    Job job;
    dequeue(&shared->queue, &job);

    pthread_cond_signal(&shared->not_full);
    pthread_mutex_unlock(&shared->mutex);

    return job;
}

void *producer_worker(void *arg) {
    WorkerData *data = (WorkerData *)arg;

    int id = data->id;
    Configuration *config = data->config;

    for (int job_id = id + 1;
         job_id <= config->jobs;
         job_id += config->producers) {

        Job job = create_job(job_id, config->seed);
        put_job(data->shared, job);
         }

    return NULL;
}

void *consumer_worker(void *arg) {
    WorkerData *data = (WorkerData *)arg;

    while (1) {
        Job job = get_job(data->shared);

        if (job.is_stop) {
            break;
        }

        int result = job.payload * job.units + job.id;

        printf("C%d completed Job %d: result=%d\n",
               data->id, job.id, result);
    }

    return NULL;
}

int main(void) {
    Configuration config;

    if (!load_config("configuration/public.txt", &config)) {
        return 1;
    }

    SharedQueue shared;

    if (!initialize_shared_queue(&shared, config.capacity)) {
        fprintf(stderr, "Failed to initialize shared queue.\n");
        return 1;
    }

    pthread_t producers[8];
    pthread_t consumers[8];

    WorkerData producer_data[8];
    WorkerData consumer_data[8];

    for (int i = 0; i < config.consumers; i++) {
        consumer_data[i] = (WorkerData){i, &shared, &config};

        pthread_create(&consumers[i], NULL,
                       consumer_worker, &consumer_data[i]);
    }

    for (int i = 0; i < config.producers; i++) {
        producer_data[i] = (WorkerData){i, &shared, &config};

        pthread_create(&producers[i], NULL,
                       producer_worker, &producer_data[i]);
    }

    for (int i = 0; i < config.producers; i++) {
        pthread_join(producers[i], NULL);
    }

    Job stop = {0};
    stop.is_stop = 1;

    for (int i = 0; i < config.consumers; i++) {
        put_job(&shared, stop);
    }

    for (int i = 0; i < config.consumers; i++) {
        pthread_join(consumers[i], NULL);
    }

    destroy_shared_queue(&shared);

    printf("All threads finished successfully.\n");

    return 0;
}