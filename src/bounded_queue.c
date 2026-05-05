#include "bounded_queue.h"

#include <stdlib.h>

int queue_init(bounded_queue *q, size_t capacity) {
    if (q == NULL || capacity == 0) {
        return -1;
    }

    q->buffer = calloc(capacity, sizeof(work_item));
    if (q->buffer == NULL) {
        return -1;
    }

    q->capacity = capacity;
    q->head = 0;
    q->tail = 0;
    q->count = 0;
    q->max_depth = 0;
    q->shutdown = false;

    if (pthread_mutex_init(&q->mutex, NULL) != 0) {
        free(q->buffer);
        return -1;
    }

    if (pthread_cond_init(&q->not_empty, NULL) != 0) {
        pthread_mutex_destroy(&q->mutex);
        free(q->buffer);
        return -1;
    }

    if (pthread_cond_init(&q->not_full, NULL) != 0) {
        pthread_cond_destroy(&q->not_empty);
        pthread_mutex_destroy(&q->mutex);
        free(q->buffer);
        return -1;
    }

    return 0;
}

void queue_destroy(bounded_queue *q) {
    if (q == NULL) {
        return;
    }

    pthread_cond_destroy(&q->not_full);
    pthread_cond_destroy(&q->not_empty);
    pthread_mutex_destroy(&q->mutex);

    free(q->buffer);
    q->buffer = NULL;
}

int queue_enqueue(bounded_queue *q, work_item item) {
    if (q == NULL) {
        return -1;
    }

    pthread_mutex_lock(&q->mutex);

    while (q->count == q->capacity && !q->shutdown) {
        pthread_cond_wait(&q->not_full, &q->mutex);
    }

    if (q->shutdown) {
        pthread_mutex_unlock(&q->mutex);
        return -1;
    }

    q->buffer[q->tail] = item;
    q->tail = (q->tail + 1) % q->capacity;
    q->count++;

    if (q->count > q->max_depth) {
        q->max_depth = q->count;
    }

    pthread_cond_signal(&q->not_empty);
    pthread_mutex_unlock(&q->mutex);

    return 0;
}

int queue_dequeue(bounded_queue *q, work_item *item) {
    if (q == NULL || item == NULL) {
        return -1;
    }

    pthread_mutex_lock(&q->mutex);

    while (q->count == 0 && !q->shutdown) {
        pthread_cond_wait(&q->not_empty, &q->mutex);
    }

    if (q->count == 0 && q->shutdown) {
        pthread_mutex_unlock(&q->mutex);
        return -1;
    }

    *item = q->buffer[q->head];
    q->head = (q->head + 1) % q->capacity;
    q->count--;

    pthread_cond_signal(&q->not_full);
    pthread_mutex_unlock(&q->mutex);

    return 0;
}

void queue_shutdown(bounded_queue *q) {
    if (q == NULL) {
        return;
    }

    pthread_mutex_lock(&q->mutex);
    q->shutdown = true;
    pthread_cond_broadcast(&q->not_empty);
    pthread_cond_broadcast(&q->not_full);
    pthread_mutex_unlock(&q->mutex);
}

size_t queue_max_depth(bounded_queue *q) {
    if (q == NULL) {
        return 0;
    }

    pthread_mutex_lock(&q->mutex);
    size_t depth = q->max_depth;
    pthread_mutex_unlock(&q->mutex);

    return depth;
}