#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define MAX_QUEUE 64

typedef struct {
    int jobs[MAX_QUEUE];
    int head;
    int tail;
    int occupancy;
} TraceQueue;

int main(void) {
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
    TraceQueue queue = {0};

    // Read each event and validate sequence, FIFO order, and occupancy.
    while (fgets(line, sizeof(line), file) != NULL) {
        int seq;
        int occupancy;
        char actor[16];
        char event[16];
        char job_id[16];
        char result[32];

        int fields = sscanf(line, "%d,%15[^,],%15[^,],%15[^,],%d,%31[^\r\n]", &seq, actor, event, job_id, &occupancy, result
        );

        if (fields != 6) {
            fprintf(stderr, "FAIL: Invalid CSV format at event %d.\n", expected_seq);
            fclose(file);
            return EXIT_FAILURE;
        }

        if (seq != expected_seq) {
            fprintf(stderr, "FAIL: Invalid sequence number at event %d.\n", expected_seq);
            fclose(file);
            return EXIT_FAILURE;
        }

        if (strcmp(event, "ENQ") == 0 || strcmp(event, "STOP_ENQ") == 0) {
            int id = (strcmp(event, "STOP_ENQ") == 0) ? -atoi(job_id + 4) : atoi(job_id);

            if (queue.occupancy >= MAX_QUEUE) {
                fprintf(stderr, "FAIL: Queue overflow at event %d.\n", seq);
                fclose(file);
                return EXIT_FAILURE;
            }

            queue.jobs[queue.tail] = id;
            queue.tail = (queue.tail + 1) % MAX_QUEUE;
            queue.occupancy++;
        }
        else if (strcmp(event, "DEQ") == 0 || strcmp(event, "STOP_GET") == 0) {
            int id = (strcmp(event, "STOP_GET") == 0) ? -atoi(job_id + 4) : atoi(job_id);

            if (queue.occupancy == 0 || queue.jobs[queue.head] != id) {
                fprintf(stderr, "FAIL: FIFO violation at event %d.\n", seq);
                fclose(file);
                return EXIT_FAILURE;
            }

            queue.head = (queue.head + 1) % MAX_QUEUE;
            queue.occupancy--;
        }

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

    fclose(file);

    printf("CSV loaded successfully.\n");
    printf("Events read: %d\n", event_count);

    return EXIT_SUCCESS;
}