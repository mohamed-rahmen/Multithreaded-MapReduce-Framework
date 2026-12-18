#ifndef JOB_CONTEXT_H
#define JOB_CONTEXT_H
#include "MapReduceFramework.h"
#include "Barrier.h"
#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <thread>

struct JobContext;

struct ThreadContext {
    ThreadContext(int id, JobContext* job) : ID(id), _jobContext(job) {}
    int ID;
    JobContext* _jobContext;
    IntermediateVec _IntermediatePairs;
};

struct JobContext {
    JobContext(int threads, const MapReduceClient& client,
               const InputVec& input, OutputVec& output)
        : _multiThreadLevel(threads), _client(client), _inputVec(input),
          _outputVec(output), _barrier(threads) {
        for (int i = 0; i < threads; ++i)
            _contexts.emplace_back(new ThreadContext(i, this));
    }

    const int _multiThreadLevel;
    const MapReduceClient& _client;
    const InputVec& _inputVec;
    OutputVec& _outputVec;

    std::mutex _outputMutex;
    std::mutex _stateMutex;
    stage_t _stage = MAP_STAGE;
    std::atomic<size_t> _mapCount{0}, _mapDoneCount{0};
    std::atomic<size_t> _pairsCount{0}, _shuffleCount{0};
    std::atomic<size_t> _reduceCount{0}, _reduceDoneCount{0};
    std::vector<std::unique_ptr<ThreadContext>> _contexts;
    std::vector<std::thread> _threads;
    IntermediateMap _IntermediateMap;
    std::vector<IntermediateMap::const_iterator> _groups;
    Barrier _barrier;
    std::once_flag _joined;

    // No worker may enter a barrier before all workers have been created.
    std::mutex _startMutex;
    std::condition_variable _startCV;
    bool _started = false;
    bool _cancelStart = false;

    void setStage(stage_t stage) {
        std::lock_guard<std::mutex> lock(_stateMutex);
        _stage = stage;
    }
};
#endif
