#include "MapReduceFramework.h"
#include <cassert>
#include <chrono>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>

struct IndexKey : K1 {
    explicit IndexKey(int i) : index(i) {}
    int index;
    bool operator<(const K1& rhs) const override {
        return index < static_cast<const IndexKey&>(rhs).index;
    }
};
struct WordKey : K2 {
    explicit WordKey(const std::string& w) : word(w) {}
    std::string word;
    bool operator<(const K2& rhs) const override {
        return word < static_cast<const WordKey&>(rhs).word;
    }
};
struct Unit : V2 {};
struct Record : V1 {
    explicit Record(const std::string& w) : key(w) {}
    mutable WordKey key;
    mutable Unit value;
};
struct ResultKey : K3 {
    explicit ResultKey(const std::string& w) : word(w) {}
    std::string word;
    bool operator<(const K3& rhs) const override {
        return word < static_cast<const ResultKey&>(rhs).word;
    }
};
struct Count : V3 {
    explicit Count(size_t n) : value(n) {}
    size_t value;
};
struct Data {
    explicit Data(const std::vector<std::string>& words) {
        for (const auto& word : words) {
            keys.emplace_back(new IndexKey(static_cast<int>(keys.size())));
            values.emplace_back(new Record(word));
            input.emplace_back(keys.back().get(), values.back().get());
        }
    }
    std::vector<std::unique_ptr<IndexKey>> keys;
    std::vector<std::unique_ptr<Record>> values;
    InputVec input;
};
class WordCount : public MapReduceClient {
    bool suppress;
    mutable std::mutex storageLock;
    mutable std::vector<std::unique_ptr<ResultKey>> keys;
    mutable std::vector<std::unique_ptr<Count>> counts;
public:
    explicit WordCount(bool suppressOutput = false) : suppress(suppressOutput) {}
    void map(const K1*, const V1* value, void* context) const override {
        if (suppress) return;
        const auto& record = static_cast<const Record&>(*value);
        emit2(&record.key, &record.value, context);
    }
    void reduce(const K2* key, const std::vector<V2*>& values, void* context) const override {
        std::lock_guard<std::mutex> lock(storageLock);
        keys.emplace_back(new ResultKey(static_cast<const WordKey&>(*key).word));
        counts.emplace_back(new Count(values.size()));
        emit3(keys.back().get(), counts.back().get(), context);
    }
};
std::map<std::string, size_t> collect(const OutputVec& output) {
    std::map<std::string, size_t> result;
    for (const auto& pair : output) {
        const auto& key = static_cast<ResultKey&>(*pair.first).word;
        assert(result.count(key) == 0);
        result[key] = static_cast<Count&>(*pair.second).value;
    }
    return result;
}
void runCase(const std::vector<std::string>& words, int threads, bool suppress = false) {
    Data data(words);
    WordCount client(suppress);
    OutputVec output;
    auto handle = startMapReduceJob(client, data.input, output, threads);
    std::map<std::string, size_t> expected;
    if (!suppress) for (const auto& word : words) ++expected[word];

    JobState prev{UNDEFINED_STAGE, 0.0f};
    for (int i = 0; i < 1000; ++i) {
        JobState state{};
        getJobState(handle, &state);
        assert(state.stage >= prev.stage);
        assert(state.percentage >= 0 && state.percentage <= 100);
        if (state.stage == prev.stage) assert(state.percentage >= prev.percentage);
        prev = state;
        if (state.stage == REDUCE_STAGE && state.percentage == 100) break;
        std::this_thread::sleep_for(std::chrono::microseconds(10));
    }
    std::thread anotherWaiter([&] { waitForJob(handle); });
    waitForJob(handle);
    anotherWaiter.join();
    waitForJob(handle);
    JobState finalState{};
    getJobState(handle, &finalState);
    assert(finalState.stage == REDUCE_STAGE && finalState.percentage == 100.0f);
    assert(collect(output) == expected);
    closeJobHandle(handle);
}

int main() {
    for (int threads : {1, 2, 4, 8}) {
        runCase({"apple", "banana", "apple", "pear", "banana", "apple"}, threads);
        runCase({}, threads);
        runCase({"apple", "banana"}, threads, true);
        runCase({"single"}, threads);
        std::vector<std::string> words;
        for (int i = 0; i < 2500; ++i) words.push_back("word" + std::to_string(i % 31));
        runCase(words, threads);
    }
    std::thread first([] { runCase({"one", "two", "one"}, 3); });
    std::thread second([] { runCase({"a", "b", "c", "a", "b"}, 5); });
    first.join();
    second.join();
    Data data({});
    WordCount client;
    OutputVec output;
    bool rejected = false;
    try { startMapReduceJob(client, data.input, output, 0); }
    catch (const std::invalid_argument&) { rejected = true; }
    assert(rejected);
    std::cout << "PASS: 23 cases (word counts, empty/no-output input, single worker, "
                 "concurrent jobs, progress, repeated waits, invalid thread count)\n";
}
