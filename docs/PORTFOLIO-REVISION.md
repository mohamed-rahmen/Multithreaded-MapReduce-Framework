# Portfolio Revision

## Provenance

The original academic source archive was preserved separately, unchanged.
The archived submission contains the MapReduce engine, context structures,
Makefile, performance graph and course-provided Barrier code. The original
MapReduceFramework.h was absent.

The enhanced source files in this package were prepared with AI assistance for
review and learning. They should not be presented as unchanged original course
code or as independently authored post-graduation work.

## Changes

- Reconstructed MapReduceFramework.h from the original implementation's usage.
  This is a standalone API, not a verified reconstruction of the university
  header. In particular, reduce accepts a key and a vector of values.
- Preserved the original Map/Shuffle/Reduce concept, atomic work allocation,
  per-worker intermediate vectors, key grouping and job lifecycle.
- Replaced the original concurrent polling shuffle design with two phase
  barriers. All workers map; one worker groups; all workers reduce. This
  sacrifices overlap between Map and Shuffle to simplify correctness.
- Used C++11 std::thread for worker creation and joining, with a start gate so
  workers cannot wait at a barrier if startup fails partway through.
- Synchronized stage changes; guarded output writes; avoided concurrent
  mutation of the intermediate map during Reduce.
- Corrected empty-input and no-emission completion behavior and zero
  denominators in progress reporting.
- Updated the supplied barrier to guard against spurious wakeups and prevent
  accidental copying; a generation counter distinguishes repeated rounds.
- Used unique_ptr and RAII mutex guards for framework-owned resources.
- Made waitForJob repeatable, including concurrent waiters.
- Added regression tests, documentation and a Makefile with dependency tracking.

## Verification

- C++11 compilation with -Wall -Wextra -Wpedantic succeeded.
- 23 regression cases passed; 20 additional repeat runs succeeded.
- AddressSanitizer and UndefinedBehaviorSanitizer passed the suite with leak
  detection disabled. LeakSanitizer itself could not run in the environment
  because of a tracing restriction.
- ThreadSanitizer passed one run of the suite without reporting a race.

These are bounded tests, not proof of correctness. No claim of performance
improvement, production readiness, original grader compatibility, or absence
of all bugs is made. No revised performance measurements were collected.

## Client contract

Keep the client, input/output vectors and pointed-to data alive until the job
is closed. A client owns all keys and values. Callbacks must be thread-safe and
must not throw. Emit only from the corresponding callback. Do not read the
output vector while workers mutate it; wait for completion. Do not call
closeJobHandle concurrently with other operations on that handle or reuse a
closed handle. Independent jobs must not share mutable output storage.
