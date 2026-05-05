# Multithreaded Producer-Consumer Pipeline (C)

This project implements a producer-consumer pipeline in C using pthreads, mutexes, and condition variables. The goal was to build a thread-safe bounded queue and use it to coordinate multiple producer and consumer threads while ensuring correctness under concurrency.

## Overview

Producers generate work items and push them into a fixed-size queue. Consumers pull items from the queue and process them concurrently. The queue enforces a maximum capacity, so producers block when it is full and consumers block when it is empty.

Each run verifies that:
- Every item is processed exactly once
- No items are lost
- No duplicates occur

## Example Output

![Benchmark Output](docs/benchmark_output.png)

## What I Tested

I ran the pipeline under several configurations:

- Balanced load (4 producers / 4 consumers)
- Consumer-heavy (2 producers / 8 consumers)
- Producer-heavy (8 producers / 2 consumers)
- Large workload (1,000,000 items)
- Small buffer (queue capacity = 16)

## Observations

- When producers outnumber consumers, the queue fills up and throughput drops due to contention.
- When consumers outnumber producers, some threads sit idle waiting for work.
- Reducing queue capacity significantly lowers throughput because threads spend more time blocked.
- In all cases, the system maintained correctness (no missing or duplicate items).

## How to Build

Requirements:
- C compiler (gcc or clang)
- pthreads
- CMake

Build steps:

```bash
mkdir build
cd build
cmake ..
make
./consumer_pipeline
```
## Project Structure
include/
    bounded_queue.h

src/
    main.c
    bounded_queue.c

legacy/
    custom_semaphore.c
    posix_semaphore_demo.c

docs/
    benchmark_output.png
