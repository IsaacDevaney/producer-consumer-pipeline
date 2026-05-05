#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>
#include <stdbool.h>

typedef struct my_semaphore {
    pthread_mutex_t lock;
    pthread_cond_t cond_var;
    int value;
} my_semaphore;

typedef struct arg_struct {
    int index;
    int num;
} arg_struct;

int *phil_index = NULL;
my_semaphore entry;

void pthread_sem_init(my_semaphore *s, int count) {
    s->value = count;
    pthread_cond_init(&s->cond_var, NULL);
    pthread_mutex_init(&s->lock, NULL);
}

void pthread_sem_destroy(my_semaphore *s) {
    pthread_cond_destroy(&s->cond_var);
    pthread_mutex_destroy(&s->lock);
}

void wait_sem(my_semaphore *s) {
    pthread_mutex_lock(&s->lock);

    while (s->value == 0) {
        pthread_cond_wait(&s->cond_var, &s->lock);
    }

    s->value--;

    pthread_mutex_unlock(&s->lock);
}

void signal_sem(my_semaphore *s) {
    pthread_mutex_lock(&s->lock);

    s->value++;
    pthread_cond_signal(&s->cond_var);

    pthread_mutex_unlock(&s->lock);
}

int max_int(int num1, int num2) {
    return (num1 > num2) ? num1 : num2;
}

int min_int(int num1, int num2) {
    return (num1 < num2) ? num1 : num2;
}

void philo_decide(int d, int num) {
    wait_sem(&entry);

    int a = min_int(d, (d + 1) % num);
    int b = max_int(d, (d + 1) % num);

    phil_index[d]++;

    printf("Philosopher %d is eating plate number %d using forks %d, %d\n",
           d + 1, phil_index[d], a, b);

    sleep(2);

    signal_sem(&entry);
}

void *philo(void *ptr) {
    arg_struct *args = (arg_struct *) ptr;

    int i = args->index;
    int num = args->num;

    sleep(1);
    philo_decide(i, num);

    return NULL;
}

bool everyone_full(int num) {
    for (int i = 0; i < num; i++) {
        if (phil_index[i] < 2) {
            return false;
        }
    }

    return true;
}

int main(int argc, char *argv[]) {
    if (argc < 2) {
        printf("Missing argument: number of philosophers\n");
        return 1;
    }

    int num = atoi(argv[1]);

    if (num < 2) {
        printf("Number of philosophers must be at least 2\n");
        return 1;
    }

    phil_index = calloc(num, sizeof(int));
    if (phil_index == NULL) {
        perror("Failed to allocate phil_index");
        return 1;
    }

    pthread_t *threads = malloc(num * sizeof(pthread_t));
    arg_struct *args = malloc(num * sizeof(arg_struct));

    if (threads == NULL || args == NULL) {
        perror("Failed to allocate thread data");
        free(phil_index);
        free(threads);
        free(args);
        return 1;
    }

    printf("%d philosophers have sat at the table\n", num);

    /*
     * Using num - 1 instead of num prevents every philosopher
     * from entering the eating section at the same time.
     *
     * This is still a simplified demo. It does not truly lock
     * individual forks yet.
     */
    pthread_sem_init(&entry, num - 1);

    while (!everyone_full(num)) {
        for (int i = 0; i < num; i++) {
            args[i].index = i;
            args[i].num = num;

            int result = pthread_create(&threads[i], NULL, philo, &args[i]);
            if (result != 0) {
                fprintf(stderr, "Failed to create thread %d\n", i);
                free(phil_index);
                free(threads);
                free(args);
                pthread_sem_destroy(&entry);
                return 1;
            }
        }

        for (int i = 0; i < num; i++) {
            pthread_join(threads[i], NULL);
        }
    }

    printf("Everyone is full!\n");

    pthread_sem_destroy(&entry);
    free(phil_index);
    free(threads);
    free(args);

    return 0;
}
