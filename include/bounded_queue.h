#ifndef BOUNDED_QUEUE_H
#define BOUNDED_QUEUE_H

#include <pthread.h>
#include <stdbool.h>
#include <stddef.h>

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
    size_t max_depth;

    pthread_mutex_t mutex;
    pthread_cond_t not_empty;
    pthread_cond_t not_full;

    bool shutdown;
} bounded_queue;

int queue_init(bounded_queue *q, size_t capacity);
void queue_destroy(bounded_queue *q);

int queue_enqueue(bounded_queue *q, work_item item);
int queue_dequeue(bounded_queue *q, work_item *item);
void queue_shutdown(bounded_queue *q);

size_t queue_max_depth(bounded_queue *q);

#endif