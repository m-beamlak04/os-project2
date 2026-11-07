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

int main(void) {

    return 0;
}