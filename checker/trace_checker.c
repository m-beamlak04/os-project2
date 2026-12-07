#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <limits.h>

#define MAX_QUEUE 64

typedef struct {
    int jobs[MAX_QUEUE];
    int head;
    int tail;
    int occupancy;
} TraceQueue;

typedef struct {
    int seed;
    int jobs;
    int producers;
    int consumers;
    int capacity;
    int delay_ms;
} Configuration;

// Convert a job ID into a number, rejecting invalid text.
int parse_job_id(const char *text, int is_stop, int *id) {
    const char *number = text;

    if (is_stop) {
        if (strncmp(text, "STOP", 4) != 0) {
            return 0;
        }
        number = text + 4;
    }

    if (*number == '\0') {
        return 0;
    }

    // Only allow digits.
    for (const char *p = number; *p != '\0'; p++) {
        if (*p < '0' || *p > '9') {
            return 0;
        }
    }

    errno = 0;
    char *end;
    long value = strtol(number, &end, 10);

    if (errno == ERANGE || *end != '\0' ||
        value <= 0 || value > INT_MAX) {
        return 0;
    }

    // Use negative IDs to distinguish STOP jobs from normal jobs.
    *id = is_stop ? -(int) value : (int) value;
    return 1;
}

// Read the configuration used by the producer-consumer program.
int load_config(const char *filename, Configuration *config) {
    FILE *file = fopen(filename, "r");

    if (file == NULL) {
        perror("Cannot open configuration file");
        return 0;
    }

    char line[128];
    int count = 0;
    int seen[6] = {0};

    while (fgets(line, sizeof(line), file) != NULL) {
        char key[32];
        int value;
        char extra;

        if (sscanf(line, " %31[^=]=%d %c", key, &value, &extra) != 2) {
            fclose(file);
            return 0;
        }

        int key_index = -1;

        if (strcmp(key, "seed") == 0) {
            key_index = 0;
            config->seed = value;
        } else if (strcmp(key, "jobs") == 0) {
            key_index = 1;
            config->jobs = value;
        } else if (strcmp(key, "producers") == 0) {
            key_index = 2;
            config->producers = value;
        } else if (strcmp(key, "consumers") == 0) {
            key_index = 3;
            config->consumers = value;
        } else if (strcmp(key, "capacity") == 0) {
            key_index = 4;
            config->capacity = value;
        } else if (strcmp(key, "delay_ms") == 0) {
            key_index = 5;
            config->delay_ms = value;
        } else {
            fclose(file);
            return 0;
        }

        if (seen[key_index]) {
            fclose(file);
            return 0;
        }

        seen[key_index] = 1;

        count++;
    }

    fclose(file);
    return count == 6;
}

int main(int argc, char *argv[]) {
    if (argc != 2) {
        fprintf(stderr, "Usage: %s <config_file>\n", argv[0]);
        return EXIT_FAILURE;
    }

    Configuration config = {0};

    if (!load_config(argv[1], &config)) {
        fprintf(stderr, "FAIL: Invalid configuration file.\n");
        return EXIT_FAILURE;
    }

    if (config.jobs < 0 || config.jobs > 10000 ||
        config.producers < 1 ||
        config.consumers < 1 || config.consumers > 64 ||
        config.capacity < 1 || config.capacity > MAX_QUEUE ||
        config.seed < 0 || config.delay_ms < 0) {
        fprintf(stderr, "FAIL: Configuration values out of range.\n");
        return EXIT_FAILURE;
    }

    FILE *file = fopen("events.csv", "r");

    if (file == NULL) {
        perror("Cannot open events.csv");
        return EXIT_FAILURE;
    }

    char line[256];

    // Check that the CSV contains the expected header.
    if (fgets(line, sizeof(line), file) == NULL ||
        strcmp(line, "seq,actor,event,job_id,occupancy,result\n") != 0) {
        fprintf(stderr, "FAIL: Invalid CSV header.\n");
        fclose(file);
        return EXIT_FAILURE;
    }

    int event_count = 0;
    int expected_seq = 1;
    long long result_sum = 0;
    TraceQueue queue = {0};
    int producer_count = config.producers;
    int seed = config.seed;

    // Track how many times each normal job is enqueued, dequeued, and completed.
    int enq_count[10001] = {0};
    int deq_count[10001] = {0};
    int done_count[10001] = {0};

    // Track STOP jobs separately from normal jobs.
    int stop_enq_count[65] = {0};
    int stop_get_count[65] = {0};
    int expected_consumers = config.consumers;

    // Track whether shutdown has started.
    int shutdown_started = 0;

    // Track each consumer's active job and whether it has stopped.
    int current_job[64] = {0};
    int consumer_stopped[64] = {0};

    // Read each event and validate sequence, FIFO order, and occupancy.
    while (fgets(line, sizeof(line), file) != NULL) {
        if (strchr(line, '\n') == NULL && !feof(file)) {
            fprintf(stderr, "FAIL: CSV line too long.\n");
            fclose(file);
            return EXIT_FAILURE;
        }

        int seq;
        int occupancy;
        char actor[16];
        char event[16];
        char job_id[16];
        char result[32];

        int fields = sscanf(line, "%d,%15[^,],%15[^,],%15[^,],%d,%31[^\r\n]", &seq, actor, event, job_id, &occupancy,
                            result
        );

        if (fields != 6 || strchr(result, ',') != NULL ||
            (strcmp(event, "DONE") == 0 &&
             (result[0] == '\0' || strspn(result, "0123456789") != strlen(result)))) {
            fprintf(stderr, "FAIL: Invalid CSV format at event %d.\n", expected_seq);
            fclose(file);
            return EXIT_FAILURE;
        }

        if (seq != expected_seq) {
            fprintf(stderr, "FAIL: Invalid sequence number at event %d.\n", expected_seq);
            fclose(file);
            return EXIT_FAILURE;
        }

        if (strcmp(event, "ENQ") != 0 &&
            strcmp(event, "DEQ") != 0 &&
            strcmp(event, "DONE") != 0 &&
            strcmp(event, "STOP_ENQ") != 0 &&
            strcmp(event, "STOP_GET") != 0) {
            fprintf(stderr, "FAIL: Unknown event type at event %d.\n", seq);
            fclose(file);
            return EXIT_FAILURE;
        }

        int consumer_id = -1;

        if (strcmp(event, "DEQ") == 0 ||
            strcmp(event, "DONE") == 0) {
            char extra;

            if (sscanf(actor, "C%d%c", &consumer_id, &extra) != 1 ||
                consumer_id < 0 ||
                consumer_id >= config.consumers) {
                fprintf(stderr, "FAIL: Invalid consumer actor at event %d.\n", seq);
                fclose(file);
                return EXIT_FAILURE;
            }
        }

        if (consumer_id >= 0 && consumer_stopped[consumer_id]) {
            fprintf(stderr,
                    "FAIL: Consumer C%d acted after STOP at event %d.\n",
                    consumer_id, seq);
            fclose(file);
            return EXIT_FAILURE;
        }

        if (strcmp(event, "DONE") != 0 &&
            strcmp(result, "-") != 0) {
            fprintf(stderr, "FAIL: Unexpected result at event %d.\n", seq);
            fclose(file);
            return EXIT_FAILURE;
        }

        // Verify that each job was enqueued by its assigned producer.
        if (strcmp(event, "ENQ") == 0) {
            int producer_id;
            int job_number;
            char extra;

            if (sscanf(actor, "P%d%c", &producer_id, &extra) != 1 ||
                !parse_job_id(job_id, 0, &job_number) ||
                producer_id < 0 || producer_id >= producer_count ||
                (job_number - 1) % producer_count != producer_id) {
                fprintf(stderr,
                        "FAIL: Invalid producer ownership at event %d.\n", seq);
                fclose(file);
                return EXIT_FAILURE;
            }
        }

        // Normal jobs cannot be enqueued after shutdown begins.
        if (strcmp(event, "STOP_ENQ") == 0) {
            shutdown_started = 1;
        }

        if (strcmp(event, "ENQ") == 0 && shutdown_started) {
            fprintf(stderr,
                    "FAIL: Normal job enqueued after shutdown at event %d.\n",
                    seq);
            fclose(file);
            return EXIT_FAILURE;
        }

        if (strcmp(event, "ENQ") == 0 || strcmp(event, "DEQ") == 0 || strcmp(event, "DONE") == 0) {
            int id;

            if (!parse_job_id(job_id, 0, &id) || id > config.jobs || id > 10000) {
                fprintf(stderr, "FAIL: Invalid normal job ID at event %d.\n", seq);
                fclose(file);
                return EXIT_FAILURE;
            }

            if (strcmp(event, "ENQ") == 0) {
                enq_count[id]++;
                if (enq_count[id] > 1) {
                    fprintf(stderr, "FAIL: Job %d enqueued more than once.\n", id);
                    fclose(file);
                    return EXIT_FAILURE;
                }
            } else if (strcmp(event, "DEQ") == 0) {
                // A consumer must finish its current job before dequeuing another.
                if (current_job[consumer_id] != 0) {
                    fprintf(stderr,
                            "FAIL: Consumer C%d cannot dequeue another job at event %d.\n",
                            consumer_id, seq);
                    fclose(file);
                    return EXIT_FAILURE;
                }

                current_job[consumer_id] = id;

                deq_count[id]++;

                if (deq_count[id] > 1) {
                    fprintf(stderr, "FAIL: Job %d dequeued more than once.\n", id);
                    fclose(file);
                    return EXIT_FAILURE;
                }
            } else {
                // Verify that the consumer completes the same job it dequeued.
                if (current_job[consumer_id] != id) {
                    fprintf(stderr,
                            "FAIL: Consumer C%d completed the wrong job at event %d.\n",
                            consumer_id, seq);
                    fclose(file);
                    return EXIT_FAILURE;
                }

                // A job must be dequeued before it can be completed.
                if (deq_count[id] != 1) {
                    fprintf(stderr,
                            "FAIL: Job %d completed before being dequeued at event %d.\n",
                            id, seq);
                    fclose(file);
                    return EXIT_FAILURE;
                }

                done_count[id]++;
                current_job[consumer_id] = 0;

                if (done_count[id] > 1) {
                    fprintf(stderr, "FAIL: Job %d completed more than once.\n", id);
                    fclose(file);
                    return EXIT_FAILURE;
                }
            }
        }

        // Independently verify each completed job's result.
        if (strcmp(event, "DONE") == 0) {
            int id;

            if (!parse_job_id(job_id, 0, &id)) {
                fprintf(stderr, "FAIL: Invalid DONE job ID at event %d.\n", seq);
                fclose(file);
                return EXIT_FAILURE;
            }

            int payload = (37 * id + 11 * seed) % 1000;
            int units = 1 + ((id + seed) % 5);
            long long expected_result = (long long) payload * units + id;

            char expected_text[32];
            snprintf(expected_text, sizeof(expected_text), "%lld", expected_result);

            if (strcmp(result, expected_text) != 0) {
                fprintf(stderr,
                        "FAIL: Incorrect result for Job %d at event %d (expected %s, found %s).\n",
                        id, seq, expected_text, result);
                fclose(file);
                return EXIT_FAILURE;
            }

            result_sum += expected_result;
        }

        if (strcmp(event, "STOP_ENQ") == 0 || strcmp(event, "STOP_GET") == 0) {
            int stop_id;
            int is_enqueue = strcmp(event, "STOP_ENQ") == 0;

            // MAIN enqueues STOP jobs; consumers remove them.
            if (is_enqueue && strcmp(actor, "MAIN") != 0) {
                fprintf(stderr, "FAIL: STOP must be enqueued by MAIN at event %d.\n", seq);
                fclose(file);
                return EXIT_FAILURE;
            }

            if (!is_enqueue) {
                char extra;

                if (sscanf(actor, "C%d%c", &consumer_id, &extra) != 1 || consumer_id < 0 || consumer_id >=
                    expected_consumers) {
                    fprintf(stderr,
                            "FAIL: Invalid STOP consumer at event %d.\n", seq);
                    fclose(file);
                    return EXIT_FAILURE;
                }

                // A consumer cannot receive a STOP job twice or while it has unfinished work.
                if (consumer_stopped[consumer_id] || current_job[consumer_id] != 0) {
                    fprintf(stderr,
                            "FAIL: Consumer C%d cannot receive STOP at event %d.\n",
                            consumer_id, seq);
                    fclose(file);
                    return EXIT_FAILURE;
                }

                consumer_stopped[consumer_id] = 1;
            }


            if (!parse_job_id(job_id, 1, &stop_id) ||
                -stop_id > expected_consumers) {
                fprintf(stderr, "FAIL: Invalid STOP ID at event %d.\n", seq);
                fclose(file);
                return EXIT_FAILURE;
            }

            int index = -stop_id;

            if (is_enqueue) {
                stop_enq_count[index]++;

                if (stop_enq_count[index] > 1) {
                    fprintf(stderr, "FAIL: STOP%d enqueued more than once.\n", index);
                    fclose(file);
                    return EXIT_FAILURE;
                }
            } else {
                stop_get_count[index]++;

                if (stop_get_count[index] > 1) {
                    fprintf(stderr, "FAIL: STOP%d removed more than once.\n", index);
                    fclose(file);
                    return EXIT_FAILURE;
                }
            }
        }

        // Reconstruct the queue from recorded events to independently verify FIFO order.
        if (strcmp(event, "ENQ") == 0 || strcmp(event, "STOP_ENQ") == 0) {
            int id;
            int is_stop = strcmp(event, "STOP_ENQ") == 0;

            if (!parse_job_id(job_id, is_stop, &id)) {
                fprintf(stderr, "FAIL: Invalid job ID at event %d.\n", seq);
                fclose(file);
                return EXIT_FAILURE;
            }

            if (queue.occupancy >= config.capacity) {
                fprintf(stderr, "FAIL: Queue overflow at event %d.\n", seq);
                fclose(file);
                return EXIT_FAILURE;
            }

            queue.jobs[queue.tail] = id;
            queue.tail = (queue.tail + 1) % MAX_QUEUE;
            queue.occupancy++;
        } else if (strcmp(event, "DEQ") == 0 || strcmp(event, "STOP_GET") == 0) {
            int id;
            int is_stop = strcmp(event, "STOP_GET") == 0;

            if (!parse_job_id(job_id, is_stop, &id)) {
                fprintf(stderr, "FAIL: Invalid job ID at event %d.\n", seq);
                fclose(file);
                return EXIT_FAILURE;
            }

            // The removed job must match the oldest job in the reconstructed queue.
            if (queue.occupancy == 0 || queue.jobs[queue.head] != id) {
                fprintf(stderr, "FAIL: FIFO violation at event %d.\n", seq);
                fclose(file);
                return EXIT_FAILURE;
            }

            queue.head = (queue.head + 1) % MAX_QUEUE;
            queue.occupancy--;
        }

        // Compare the recorded occupancy with the independently calculated occupancy.
        if (occupancy != queue.occupancy) {
            fprintf(stderr,
                    "FAIL: Occupancy mismatch at event %d (expected %d, found %d).\n",
                    seq, queue.occupancy, occupancy);
            fclose(file);
            return EXIT_FAILURE;
        }

        event_count++;
        expected_seq++;
    }

    // Verify that every job was enqueued, dequeued, and completed exactly once.
    int expected_jobs = config.jobs;

    for (int id = 1; id <= expected_jobs; id++) {
        if (enq_count[id] != 1 || deq_count[id] != 1 || done_count[id] != 1) {
            fprintf(stderr, "FAIL: EOF - Job %d has incomplete event counts (ENQ=%d, DEQ=%d, DONE=%d).\n",
                    id, enq_count[id], deq_count[id], done_count[id]);
            fclose(file);
            return EXIT_FAILURE;
        }
    }

    // Verify that all consumers finished their work and stopped.
    for (int id = 0; id < expected_consumers; id++) {
        if (current_job[id] != 0 || !consumer_stopped[id]) {
            fprintf(stderr,
                    "FAIL: EOF - Consumer C%d has unfinished work or did not stop.\n",
                    id);
            fclose(file);
            return EXIT_FAILURE;
        }
    }

    // Verify that each STOP job is enqueued and removed exactly once.
    for (int id = 1; id <= expected_consumers; id++) {
        if (stop_enq_count[id] != 1 || stop_get_count[id] != 1) {
            fprintf(stderr,
                    "FAIL: EOF - STOP%d has incomplete event counts.\n", id);
            fclose(file);
            return EXIT_FAILURE;
        }
    }

    // Verify the total result sum.
    long long expected_sum = 0;

    for (int id = 1; id <= config.jobs; id++) {
        int payload = (37 * id + 11 * seed) % 1000;
        int units = 1 + ((id + seed) % 5);

        expected_sum += (long long) payload * units + id;
    }

    if (result_sum != expected_sum) {
        fprintf(stderr,
                "FAIL: EOF - Incorrect result sum (expected %lld, found %lld).\n",
                expected_sum, result_sum);
        fclose(file);
        return EXIT_FAILURE;
    }

    // Verify the expected number of events.
    int expected_events = 3 * config.jobs + 2 * config.consumers;

    if (event_count != expected_events) {
        fprintf(stderr,
                "FAIL: Expected %d events, found %d.\n",
                expected_events, event_count);
        fclose(file);
        return EXIT_FAILURE;
    }

    // All jobs, including STOP jobs, must leave the queue.
    if (queue.occupancy != 0) {
        fprintf(stderr,
                "FAIL: Queue is not empty at the end of the trace.\n");
        fclose(file);
        return EXIT_FAILURE;
    }

    fclose(file);

    printf("PASS: produced=%d dequeued=%d completed=%d result_sum=%lld events=%d\n",
           config.jobs, config.jobs, config.jobs, result_sum, event_count);

    return EXIT_SUCCESS;
}
