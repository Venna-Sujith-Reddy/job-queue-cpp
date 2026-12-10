# Durable Job Queue (C++17)

[![CI](https://github.com/Venna-Sujith-Reddy/job-queue-cpp/actions/workflows/ci.yml/badge.svg)](https://github.com/Venna-Sujith-Reddy/job-queue-cpp/actions/workflows/ci.yml) ![C++17](https://img.shields.io/badge/C++17-blue) [![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A crash-safe, in-process job queue library with a worker pool, retries with
exponential backoff, a write-ahead log for persistence, and rate limiting.
No third-party dependencies (just the C++17 standard library and POSIX).

| Capability | How it works |
|---|---|
| **Worker pool** | Fixed thread pool; handlers registered per job type; graceful shutdown |
| **Retries** | Exponential backoff with bounded jitter, per-job `max_attempts`, dead-letter queue, operator re-queue |
| **Persistence** | CRC-framed append-only WAL, log-before-apply, torn-write detection, atomic compaction |
| **Rate limiting** | Token bucket per job type (dispatch side) + global producer admission control (enqueue side) |
| **Delivery semantics** | At-least-once, with lease timeouts and attempt-number fencing so zombie workers cannot ack |
| **Extras** | Priorities, delayed jobs, idempotency keys, lease extension, batched enqueue (group commit) |

Design rationale, trade-offs and a scaling analysis: **[docs/DESIGN.md](docs/DESIGN.md)**.

## Build & run

```bash
make test      # 29 unit/integration tests
make tsan      # same tests under ThreadSanitizer
make asan      # same tests under AddressSanitizer + UBSan
make crash     # SIGKILL a writer 8x at random moments; verify no acknowledged enqueue is lost
make demo      # crash -> recover -> retry -> dead-letter walkthrough
make bench     # throughput / latency numbers (see docs/bench-results.txt)
```

Requires a C++17 compiler (clang or gcc) and `make`. Tested on macOS/arm64 with Apple clang.

## Usage

```cpp
#include "jq/queue.h"
#include "jq/worker_pool.h"
using namespace jq;

QueueOptions opts;
opts.wal_path = "/var/lib/myapp/queue.wal";   // omit for in-memory only
opts.fsync    = FsyncMode::Always;            // or Interval / Never
opts.lease_ms = 30'000;
opts.backoff  = {/*base_ms=*/500, /*max_ms=*/60'000, /*jitter=*/0.2};

std::string err;
auto queue = JobQueue::open(opts, &err);        // replays the WAL on open
queue->set_type_rate_limit("email", /*per_sec=*/20, /*burst=*/5);

WorkerPool pool(*queue, /*workers=*/8);
pool.register_handler("email", [](const Job& job) {
  if (!send_email(job.payload)) return HandlerResult::retry("smtp timeout");  // backoff + retry
  return HandlerResult::ok();
});
pool.start();

EnqueueRequest r;
r.type = "email";
r.payload = R"({"to":"a@b.com"})";
r.priority = 5;
r.idempotency_key = "welcome-email-user-42";    // safe to retry the enqueue itself
queue->enqueue(r);
```

Handlers return `ok()`, `retry(msg)` (transient; backs off and retries up to
`max_attempts`) or `fatal(msg)` (permanent; goes straight to the dead-letter
queue). A handler that throws is treated as `retry`. Jobs with no registered
handler are dead-lettered.

## Measured results

From `make test`, `make tsan`, `make asan`, `make crash` and `make bench` on an
Apple-silicon laptop (full output in [docs/bench-results.txt](docs/bench-results.txt)):

* 29/29 tests pass, also clean under ThreadSanitizer and ASan+UBSan.
* **Crash safety:** across repeated `kill -9` rounds, zero acknowledged enqueues were lost (`make crash`).
* **Durability is expensive, batching fixes it** (`fsync=always` uses `F_FULLFSYNC` on macOS, a real flush):

  | Enqueue mode | Throughput |
  |---|---|
  | `fsync=never` | ~320,000 jobs/s |
  | `fsync=interval(50ms)` | ~305,000 jobs/s |
  | `fsync=always`, one job per fsync | ~290 jobs/s |
  | `fsync=always`, batches of 100 | ~24,600 jobs/s |
  | `fsync=always`, batches of 1000 | ~182,000 jobs/s |

* Blocked-consumer wake-up latency (enqueue to dispatch): p50 ≈ 4 µs, p99 ≈ 10 µs.
* Recovery: 100,000 pending jobs replayed from the WAL in ≈ 185 ms.
* Single-lock contention is visible: in-memory dispatch+ack goes from ~6.1M jobs/s with
  1 consumer to ~0.66M jobs/s with 8 busy-polling consumers (see DESIGN.md for what I'd do about it).

## Limitations (deliberate scope)

* It is a **library**, not a networked service: producers and workers live in one process.
  DESIGN.md describes how to put a network front-end on it and how it would scale out.
* One global lock protects queue state; fine for tens of thousands of jobs/s of real work, but
  it is the first thing to shard (DESIGN.md §6).
* A `kill -9` test validates process-crash safety and torn-write handling. It cannot simulate
  power loss; that guarantee rests on `fsync`/`F_FULLFSYNC` semantics of the host filesystem.
* Idempotency keys are remembered while the job is alive and until the next compaction/restart
  after it completes; they are a dedupe window, not a permanent uniqueness constraint.
* Rate-limit settings are configuration, not persisted state.

## Layout

```
include/jq/   public headers (queue, worker_pool, wal, rate_limiter, backoff, ...)
src/          implementation
tests/        unit + integration tests, crash-recovery harness
bench/        micro-benchmarks
examples/     demo and crash_writer
docs/         DESIGN.md, bench-results.txt
```

---

Built by [Sujith Venna](https://github.com/Venna-Sujith-Reddy) · [LinkedIn](https://linkedin.com/in/vennasujithreddy) · MIT licensed.
