#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>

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
    int seed;
    int jobs;
    int producers;
    int consumers;
    int capacity;
    int delay_ms;
} Configuration;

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

Job create_job(int id, int seed) {
    Job job;

    job.id = id;
    job.payload = (37 * id + 11 * seed) % 1000;
    job.units = 1 + ((id + seed) % 5);
    job.is_stop = 0;

    return job;
}

int main(void) {
    Configuration config;

    if (!load_config("configuration/public.txt", &config)) {
        return 1;
    }

    printf("Configuration loaded successfully!\n");
    printf("Seed: %d\n", config.seed);
    printf("Jobs: %d\n", config.jobs);
    printf("Producers: %d\n", config.producers);
    printf("Consumers: %d\n", config.consumers);
    printf("Capacity: %d\n", config.capacity);
    printf("Delay: %d ms\n", config.delay_ms);

    printf("\nGenerated jobs:\n");

    int expected_sum = 0;

    for (int id = 1; id <= config.jobs; id++) {
        Job job = create_job(id, config.seed);

        int result = job.payload * job.units + job.id;
        expected_sum += result;

        printf("Job %d: payload=%d, units=%d, result=%d\n",
               job.id, job.payload, job.units, result);
    }

    printf("Expected result_sum: %d\n", expected_sum);

    return 0;
}