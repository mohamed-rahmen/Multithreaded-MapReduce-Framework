# Multithreaded MapReduce Framework

A C++11 framework for parallel, in-process data processing. It executes user-defined
Map and Reduce callbacks across a configurable number of worker threads and
groups intermediate key-value pairs during a Shuffle phase.

Originally developed for an Operating Systems course at the Hebrew University of
Jerusalem. This repository's standalone build and reliability improvements were
prepared in a later AI-assisted portfolio revision; the original course version
remains in the repository history / original archive.

## Features

- Concurrent Map and Reduce phases with dynamic task assignment using atomic counters.
- Intermediate key-value grouping based on logical key ordering.
- Reusable phase barriers, mutex-protected output, and job progress tracking.
- Configurable worker count, including a single worker.
- Asynchronous job start, repeatable wait, and explicit job cleanup.

## Architecture

```mermaid
flowchart TD
  A[Input key-value pairs] --> M[Parallel Map workers]
  M --> B[Barrier]
  B --> S[Shuffle: group by key]
  S --> C[Barrier]
  C --> R[Parallel Reduce workers]
  R --> O[Output key-value pairs]
```

| File | Responsibility |
| --- | --- |
| MapReduceFramework.h | Reconstructed public API and key/value types |
| MapReduceFramework.cpp | Job lifecycle, Map, Shuffle, Reduce and worker coordination |
| JobContext.h | Job state, worker context and intermediate data |
| Barrier.h / Barrier.cpp | Reusable POSIX barrier (originally course-provided, revised) |
| tests/mapreduce_tests.cpp | Word-count example and regression tests |
| Makefile | Static library build and test targets |

## Build & Run

Requirements: Linux or another compatible POSIX environment, a C++11 compiler,
GNU Make and pthread support. On Windows, use WSL.

```bash
make
make test
```

The build produces `libMapReduceFramework.a`. The test target compiles and runs
the included word-count client against the library.

To build a separate client:

```bash
g++ -std=c++11 -pthread -I. YOUR_CLIENT.cpp libMapReduceFramework.a -o client
./client
```

## Example: Word Count

Input: `apple banana apple pear banana apple`

The Map phase emits one intermediate pair per word. Shuffle groups equivalent
word keys. Reduce counts the values associated with each key.

Expected output (order is not guaranteed):

| Word | Count |
| --- | ---: |
| apple | 3 |
| banana | 2 |
| pear | 1 |

See [the executable example and tests](tests/mapreduce_tests.cpp) for an
implementation using the public API.

## Testing

The regression suite covers 23 cases, including varying thread counts, duplicate
logical keys, empty input, zero intermediate output, concurrent independent
jobs, progress reporting, repeated waits and invalid thread counts.

## Academic Context & Limitations

The original project implemented the MapReduce workflow, worker coordination and
progress tracking. The university supplied the original Barrier implementation.
The missing API header has been reconstructed for this standalone revision; it
is not an official copy of the course header. The portfolio revision uses
`std::thread` for workers and two separate phase barriers instead of overlapping
Map and Shuffle with polling. See [revision notes](docs/PORTFOLIO-REVISION.md).

This is an educational, single-process framework, not a distributed or
production-ready MapReduce service. Client callbacks must be thread-safe and
must not throw; the client owns key/value object lifetimes. This revision has
not been validated against the original course grader. The historical
performance graph and course notes do not measure the revised implementation.
