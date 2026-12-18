#ifndef MAP_REDUCE_FRAMEWORK_H
#define MAP_REDUCE_FRAMEWORK_H

#include <map>
#include <utility>
#include <vector>

// Reconstructed public API for this standalone repository. The original
// course-provided header was not included in the archived submission.
class K1 { public: virtual ~K1() = default; virtual bool operator<(const K1&) const = 0; };
class V1 { public: virtual ~V1() = default; };
class K2 { public: virtual ~K2() = default; virtual bool operator<(const K2&) const = 0; };
class V2 { public: virtual ~V2() = default; };
class K3 { public: virtual ~K3() = default; virtual bool operator<(const K3&) const = 0; };
class V3 { public: virtual ~V3() = default; };

using InputPair = std::pair<K1*, V1*>;
using InputVec = std::vector<InputPair>;
using IntermediatePair = std::pair<K2*, V2*>;
using IntermediateVec = std::vector<IntermediatePair>;
using OutputPair = std::pair<K3*, V3*>;
using OutputVec = std::vector<OutputPair>;

struct KeyLess {
    bool operator()(const K2* a, const K2* b) const { return *a < *b; }
};
using IntermediateMap = std::map<K2*, std::vector<V2*>, KeyLess>;

class MapReduceClient {
public:
    virtual ~MapReduceClient() = default;
    virtual void map(const K1* key, const V1* value, void* context) const = 0;
    virtual void reduce(const K2* key, const std::vector<V2*>& values,
                        void* context) const = 0;
};

enum stage_t { UNDEFINED_STAGE = 0, MAP_STAGE = 1, SHUFFLE_STAGE = 2, REDUCE_STAGE = 3 };
struct JobState { stage_t stage; float percentage; };
using JobHandle = void*;

// Client owns key/value objects and keeps them alive until the job is closed.
// Callbacks must be thread-safe, must not throw, and emit only during the
// corresponding callback. Jobs must not share a mutable output vector.
void emit2(K2* key, V2* value, void* context);
void emit3(K3* key, V3* value, void* context);
JobHandle startMapReduceJob(const MapReduceClient& client, const InputVec& input,
                            OutputVec& output, int multiThreadLevel);
void waitForJob(JobHandle job);
void getJobState(JobHandle job, JobState* state);
// Only close when no other caller can access the handle.
void closeJobHandle(JobHandle job);
#endif
