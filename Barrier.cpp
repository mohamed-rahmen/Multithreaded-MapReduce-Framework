#include "Barrier.h"
#include <cstdlib>
#include <cstdio>
#include <stdexcept>

namespace {
void check(int result) {
    if (result != 0) {
        std::fprintf(stderr, "Barrier: pthread operation failed (%d)\n", result);
        std::abort();
    }
}
}

Barrier::Barrier(int threads)
    : count(0), numThreads(threads), generation(0) {
    if (threads < 1) throw std::invalid_argument("threads must be positive");
    check(pthread_mutex_init(&mutex, nullptr));
    check(pthread_cond_init(&cv, nullptr));
}
Barrier::~Barrier() {
    check(pthread_cond_destroy(&cv));
    check(pthread_mutex_destroy(&mutex));
}
void Barrier::barrier() {
    check(pthread_mutex_lock(&mutex));
    const auto enteredGeneration = generation;
    if (++count == numThreads) {
        count = 0;
        ++generation;
        check(pthread_cond_broadcast(&cv));
    } else {
        while (generation == enteredGeneration)
            check(pthread_cond_wait(&cv, &mutex));
    }
    check(pthread_mutex_unlock(&mutex));
}
