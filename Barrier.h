#ifndef BARRIER_H
#define BARRIER_H
#include <pthread.h>

// Based on the reusable barrier supplied with the original course exercise.
// Portfolio revision: generation-based waiting handles spurious wakeups.
class Barrier {
public:
    explicit Barrier(int numThreads);
    ~Barrier();
    Barrier(const Barrier&) = delete;
    Barrier& operator=(const Barrier&) = delete;
    void barrier();

private:
    pthread_mutex_t mutex;
    pthread_cond_t cv;
    int count;
    const int numThreads;
    unsigned long generation;
};
#endif
