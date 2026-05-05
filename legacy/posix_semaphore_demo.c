#ifndef BOUNDED_QUEUE_H
#define BOUNDED_QUEUE_H

#include <stddef.h>
#include <stdbool.h>
#include <pthread.h>

typedef struct work_item {
    int id;
    int producer_id;
} work_item;

typedef struct bounded_queue {
    work_item *buffer;
    size_t capacity;
    size_t head;
    size_t tail;
    size_t count;
    bool shutdown;

    pthread_mutex_t mutex;
    pthread_cond_t not_empty;
    pthread_cond_t not_full;
} bounded_queue;

int queue_init(bounded_queue *q, size_t capacity);
int queue_enqueue(bounded_queue *q, work_item item);
int queue_dequeue(bounded_queue *q, work_item *out);
void queue_shutdown(bounded_queue *q);
void queue_destroy(bounded_queue *q);

#endif