#include "bounded_queue.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <stdbool.h>
#include <time.h>

typedef struct pipeline_config {
    int producer_count;
    int consumer_count;
    int total_items;
    int queue_capacity;
} pipeline_config;

typedef struct producer_args {
    int producer_id;
    int start_id;
    int end_id;
    bounded_queue *queue;
} producer_args;

typedef struct consumer_args {
    int consumer_id;
    bounded_queue *queue;
    int *seen;
    int total_items;
    pthread_mutex_t *seen_mutex;
    int *consumed_count;
    int *duplicate_count;
} consumer_args;

typedef struct pipeline_result {
    int produced;
    int consumed;
    int missing;
    int duplicates;
    double elapsed_seconds;
    double throughput;
    size_t max_queue_depth;
    bool passed;
} pipeline_result;

static double elapsed_seconds(struct timespec start, struct timespec end) {
    double seconds = (double)(end.tv_sec - start.tv_sec);
    double nanoseconds = (double)(end.tv_nsec - start.tv_nsec) / 1000000000.0;
    return seconds + nanoseconds;
}

static void *producer_thread(void *arg) {
    producer_args *args = (producer_args *)arg;

    for (int id = args->start_id; id < args->end_id; id++) {
        work_item item;
        item.id = id;
        item.producer_id = args->producer_id;

        if (queue_enqueue(args->queue, item) != 0) {
            break;
        }
    }

    return NULL;
}

static void *consumer_thread(void *arg) {
    consumer_args *args = (consumer_args *)arg;
    work_item item;

    while (queue_dequeue(args->queue, &item) == 0) {
        pthread_mutex_lock(args->seen_mutex);

        if (item.id >= 0 && item.id < args->total_items) {
            if (args->seen[item.id] == 0) {
                args->seen[item.id] = 1;
            } else {
                (*args->duplicate_count)++;
            }
        }

        (*args->consumed_count)++;

        pthread_mutex_unlock(args->seen_mutex);
    }

    return NULL;
}

static bool validate_config(pipeline_config config) {
    return config.producer_count > 0 &&
           config.consumer_count > 0 &&
           config.total_items > 0 &&
           config.queue_capacity > 0;
}

static pipeline_result failed_result(void) {
    return (pipeline_result){
        .produced = 0,
        .consumed = 0,
        .missing = 0,
        .duplicates = 0,
        .elapsed_seconds = 0.0,
        .throughput = 0.0,
        .max_queue_depth = 0,
        .passed = false
    };
}

static pipeline_result run_pipeline(pipeline_config config) {
    if (!validate_config(config)) {
        fprintf(stderr, "Invalid pipeline configuration\n");
        return failed_result();
    }

    bounded_queue queue;

    if (queue_init(&queue, (size_t)config.queue_capacity) != 0) {
        fprintf(stderr, "Failed to initialize queue\n");
        return failed_result();
    }

    pthread_t *producers = malloc((size_t)config.producer_count * sizeof(pthread_t));
    pthread_t *consumers = malloc((size_t)config.consumer_count * sizeof(pthread_t));
    producer_args *p_args = malloc((size_t)config.producer_count * sizeof(producer_args));
    consumer_args *c_args = malloc((size_t)config.consumer_count * sizeof(consumer_args));
    int *seen = calloc((size_t)config.total_items, sizeof(int));

    if (producers == NULL || consumers == NULL || p_args == NULL || c_args == NULL || seen == NULL) {
        fprintf(stderr, "Failed to allocate memory\n");

        queue_destroy(&queue);
        free(producers);
        free(consumers);
        free(p_args);
        free(c_args);
        free(seen);

        return failed_result();
    }

    pthread_mutex_t seen_mutex;
    if (pthread_mutex_init(&seen_mutex, NULL) != 0) {
        fprintf(stderr, "Failed to initialize seen mutex\n");

        queue_destroy(&queue);
        free(producers);
        free(consumers);
        free(p_args);
        free(c_args);
        free(seen);

        return failed_result();
    }

    int consumed_count = 0;
    int duplicate_count = 0;

    struct timespec start_time;
    struct timespec end_time;
    clock_gettime(CLOCK_MONOTONIC, &start_time);

    for (int i = 0; i < config.consumer_count; i++) {
        c_args[i].consumer_id = i;
        c_args[i].queue = &queue;
        c_args[i].seen = seen;
        c_args[i].total_items = config.total_items;
        c_args[i].seen_mutex = &seen_mutex;
        c_args[i].consumed_count = &consumed_count;
        c_args[i].duplicate_count = &duplicate_count;

        if (pthread_create(&consumers[i], NULL, consumer_thread, &c_args[i]) != 0) {
            fprintf(stderr, "Failed to create consumer thread\n");
            queue_shutdown(&queue);

            pthread_mutex_destroy(&seen_mutex);
            queue_destroy(&queue);
            free(producers);
            free(consumers);
            free(p_args);
            free(c_args);
            free(seen);

            return failed_result();
        }
    }

    int base_items_per_producer = config.total_items / config.producer_count;
    int remainder = config.total_items % config.producer_count;
    int next_id = 0;

    for (int i = 0; i < config.producer_count; i++) {
        int item_count = base_items_per_producer + (i < remainder ? 1 : 0);

        p_args[i].producer_id = i;
        p_args[i].start_id = next_id;
        p_args[i].end_id = next_id + item_count;
        p_args[i].queue = &queue;

        next_id += item_count;

        if (pthread_create(&producers[i], NULL, producer_thread, &p_args[i]) != 0) {
            fprintf(stderr, "Failed to create producer thread\n");
            queue_shutdown(&queue);

            pthread_mutex_destroy(&seen_mutex);
            queue_destroy(&queue);
            free(producers);
            free(consumers);
            free(p_args);
            free(c_args);
            free(seen);

            return failed_result();
        }
    }

    for (int i = 0; i < config.producer_count; i++) {
        pthread_join(producers[i], NULL);
    }

    queue_shutdown(&queue);

    for (int i = 0; i < config.consumer_count; i++) {
        pthread_join(consumers[i], NULL);
    }

    clock_gettime(CLOCK_MONOTONIC, &end_time);

    int missing_count = 0;

    for (int i = 0; i < config.total_items; i++) {
        if (seen[i] == 0) {
            missing_count++;
        }
    }

    double elapsed = elapsed_seconds(start_time, end_time);
    double throughput = (double)config.total_items / elapsed;
    size_t max_depth = queue_max_depth(&queue);

    bool success = consumed_count == config.total_items &&
                   missing_count == 0 &&
                   duplicate_count == 0;

    pipeline_result result = {
        .produced = config.total_items,
        .consumed = consumed_count,
        .missing = missing_count,
        .duplicates = duplicate_count,
        .elapsed_seconds = elapsed,
        .throughput = throughput,
        .max_queue_depth = max_depth,
        .passed = success
    };

    pthread_mutex_destroy(&seen_mutex);
    queue_destroy(&queue);

    free(producers);
    free(consumers);
    free(p_args);
    free(c_args);
    free(seen);

    return result;
}

int main(void) {
    pipeline_config tests[] = {
        { .producer_count = 4, .consumer_count = 4, .total_items = 100000,  .queue_capacity = 1024 },
        { .producer_count = 2, .consumer_count = 8, .total_items = 100000,  .queue_capacity = 1024 },
        { .producer_count = 8, .consumer_count = 2, .total_items = 100000,  .queue_capacity = 1024 },
        { .producer_count = 4, .consumer_count = 4, .total_items = 1000000, .queue_capacity = 1024 },
        { .producer_count = 4, .consumer_count = 4, .total_items = 100000,  .queue_capacity = 16 }
    };

    int test_count = sizeof(tests) / sizeof(tests[0]);

    printf("\nProducer-Consumer Pipeline Benchmark\n\n");

    printf("%-8s %-8s %-12s %-10s %-12s %-16s %-12s %-8s\n",
           "Prod", "Cons", "Items", "Missing", "Duplicates",
           "Throughput(M/s)", "MaxDepth", "Result");

    bool all_passed = true;

    for (int i = 0; i < test_count; i++) {
        pipeline_result result = run_pipeline(tests[i]);

        printf("%-8d %-8d %-12d %-10d %-12d %-16.2f %-12zu %-8s\n",
               tests[i].producer_count,
               tests[i].consumer_count,
               tests[i].total_items,
               result.missing,
               result.duplicates,
               result.throughput / 1000000.0,
               result.max_queue_depth,
               result.passed ? "PASS" : "FAIL");

        if (!result.passed) {
            all_passed = false;
        }
    }

    return all_passed ? 0 : 1;
}