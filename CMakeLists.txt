cmake_minimum_required(VERSION 4.2)
project(consumer_pipeline C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)

find_package(Threads REQUIRED)

add_executable(consumer_pipeline
        src/main.c
        src/bounded_queue.c
)

target_include_directories(consumer_pipeline PRIVATE
        include
)

target_link_libraries(consumer_pipeline PRIVATE
        Threads::Threads
)

add_executable(custom_semaphore_demo
        legacy/custom_semaphore.c
)

target_link_libraries(custom_semaphore_demo PRIVATE
        Threads::Threads
)

add_executable(posix_semaphore_demo
        legacy/posix_semaphore_demo.c
)

target_link_libraries(posix_semaphore_demo PRIVATE
        Threads::Threads
)