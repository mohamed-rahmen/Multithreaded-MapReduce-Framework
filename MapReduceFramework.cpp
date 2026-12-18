#include "MapReduceFramework.h"
#include "JobContext.h"
#include <stdexcept>

void emit2(K2* key, V2* value, void* context) {
    auto* tc = static_cast<ThreadContext*>(context);
    // Each worker owns its own intermediate vector during map.
    tc->_IntermediatePairs.emplace_back(key, value);
    ++tc->_jobContext->_pairsCount;
}

void emit3(K3* key, V3* value, void* context) {
    auto* tc = static_cast<ThreadContext*>(context);
    auto* jc = tc->_jobContext;
    std::lock_guard<std::mutex> lock(jc->_outputMutex);
    jc->_outputVec.emplace_back(key, value);
}

namespace {
void mapThread(ThreadContext* tc) {
    auto* jc = tc->_jobContext;
    for (;;) {
        const auto idx = jc->_mapCount.fetch_add(1);
        if (idx >= jc->_inputVec.size()) break;
        const auto& pair = jc->_inputVec[idx];
        jc->_client.map(pair.first, pair.second, tc);
        ++jc->_mapDoneCount;
    }
}

void shuffleThread(JobContext* jc) {
    jc->setStage(SHUFFLE_STAGE);
    for (auto& tc : jc->_contexts) {
        for (const auto& pair : tc->_IntermediatePairs) {
            jc->_IntermediateMap[pair.first].push_back(pair.second);
            ++jc->_shuffleCount;
        }
        tc->_IntermediatePairs.clear();
    }
    // The map is immutable after this phase; workers read distinct groups.
    for (auto it = jc->_IntermediateMap.cbegin();
         it != jc->_IntermediateMap.cend(); ++it)
        jc->_groups.push_back(it);
    jc->setStage(REDUCE_STAGE);
}

void reduceThread(ThreadContext* tc) {
    auto* jc = tc->_jobContext;
    for (;;) {
        const auto idx = jc->_reduceCount.fetch_add(1);
        if (idx >= jc->_groups.size()) break;
        const auto group = jc->_groups[idx];
        jc->_client.reduce(group->first, group->second, tc);
        ++jc->_reduceDoneCount;
    }
}

void worker(ThreadContext* tc) {
    auto* jc = tc->_jobContext;
    {
        std::unique_lock<std::mutex> lock(jc->_startMutex);
        jc->_startCV.wait(lock, [jc] { return jc->_started || jc->_cancelStart; });
        if (jc->_cancelStart) return;
    }
    // All workers map, one groups, then all workers reduce. Two barrier
    // phases eliminate the original polling loop and zero-output deadlock.
    mapThread(tc);
    jc->_barrier.barrier();
    if (tc->ID == 0) shuffleThread(jc);
    jc->_barrier.barrier();
    reduceThread(tc);
}

float progress(size_t done, size_t total) {
    return total == 0 ? 100.0f :
        static_cast<float>(100.0 * static_cast<double>(done) / total);
}
}

JobHandle startMapReduceJob(const MapReduceClient& client, const InputVec& input,
                            OutputVec& output, int multiThreadLevel) {
    if (multiThreadLevel < 1)
        throw std::invalid_argument("multiThreadLevel must be positive");
    std::unique_ptr<JobContext> jc(new JobContext(multiThreadLevel, client, input, output));
    jc->_threads.reserve(multiThreadLevel);
    try {
        for (const auto& tc : jc->_contexts)
            jc->_threads.emplace_back(worker, tc.get());
    } catch (...) {
        {
            std::lock_guard<std::mutex> lock(jc->_startMutex);
            jc->_cancelStart = true;
        }
        jc->_startCV.notify_all();
        for (auto& thread : jc->_threads) thread.join();
        throw;
    }
    {
        std::lock_guard<std::mutex> lock(jc->_startMutex);
        jc->_started = true;
    }
    jc->_startCV.notify_all();
    return jc.release();
}

void waitForJob(JobHandle job) {
    auto* jc = static_cast<JobContext*>(job);
    std::call_once(jc->_joined, [jc] {
        for (auto& thread : jc->_threads) thread.join();
    });
}

void getJobState(JobHandle job, JobState* state) {
    auto* jc = static_cast<JobContext*>(job);
    std::lock_guard<std::mutex> lock(jc->_stateMutex);
    state->stage = jc->_stage;
    switch (state->stage) {
        case MAP_STAGE:
            state->percentage = progress(jc->_mapDoneCount.load(), jc->_inputVec.size());
            break;
        case SHUFFLE_STAGE:
            state->percentage = progress(jc->_shuffleCount.load(), jc->_pairsCount.load());
            break;
        case REDUCE_STAGE:
            state->percentage = progress(jc->_reduceDoneCount.load(), jc->_groups.size());
            break;
        default: state->percentage = 0.0f;
    }
}

void closeJobHandle(JobHandle job) {
    waitForJob(job);
    delete static_cast<JobContext*>(job);
}
