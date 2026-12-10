# Design note: durable job queue

## 1. Goals and non-goals

**Goals**
1. Never lose a job once `enqueue` has returned `Ok` (with `fsync=always`).
2. Run every job at least once, tolerate worker crashes and hangs, and keep a bad job from
   poisoning the system (bounded retries, dead-letter queue).
3. Protect downstream systems (per-type dispatch rate limits) and the queue itself
   (producer admission control).
4. Be testable: every time-dependent behaviour runs against an injected clock.

**Non-goals** exactly-once execution (impossible without cooperation from the handler's side effects),
a network protocol, multi-node replication.

## 2. Architecture

```
 producers ──enqueue──▶ ┌──────────────────────────── JobQueue (one mutex) ───────────────┐
                        │  jobs_ : id → Job          idem_ : key → id                      │
                        │  ready  : per type, ordered set (priority desc, seq asc)         │
                        │  delayed_: ordered set (run_at, id)   leases_: set (expiry, id)  │
                        │  token buckets: one per type + one for producers                 │
                        └──────────────┬──────────────────────────────────┬────────────────┘
                                       │ log-before-apply                  │ dequeue / ack / nack
                                       ▼                                   ▼
                                   WAL (file)                        WorkerPool (N threads)
```

A job moves through: `Pending (delayed → ready) → Running → Done` or back to `Pending` on
retry, or to `Dead`. All indices are ordered sets, so every operation is O(log n) and
"what is due next?" is a lookup of `begin()`.

## 3. Persistence

### 3.1 Write-ahead log
Every state change is appended to the WAL **before** it is applied in memory. If the append
fails the operation fails and memory is unchanged, so memory can never be ahead of the log.

Records are line-framed: `<crc32> TAB <body> NL`. Tags: `J` (full job: enqueue or snapshot),
`S` (started), `D` (done), `R` (retry scheduled), `X` (dead), `Q` (dead job re-queued), `H`
(snapshot header with id counters). Strings are hex-encoded, so payloads may contain
arbitrary bytes, including newlines.

### 3.2 Recovery
Replay applies records in order and stops at the first record that is not newline-terminated
or whose CRC does not match, then truncates the file there. This handles the common crash
case, a torn final write. A corrupt record in the middle of the file also stops replay at that
point; later records are discarded (and reported via `RecoveryInfo.truncated_tail`). I chose
"stop and report" over "skip and continue" because later records may depend on the lost one
(for example an ack for a job whose enqueue record was damaged).

After replay, jobs that were `Running` are returned to `Pending` immediately: the workers that
held those leases died with the process. The lost attempt still counts toward `max_attempts`,
so a job that crashes the process cannot loop forever. If it was on its last attempt it goes to
the dead-letter queue.

### 3.3 Compaction
The log grows with every transition. When it holds more than `compact_min_records` records
and more than half of them describe finished jobs, the live state is written as a snapshot
(`H` + one `J` per live job) to `queue.wal.tmp`, fsynced, atomically `rename`d over the log, and
the directory is fsynced. A crash at any point leaves either the old log or the new one,
never a mix. Compaction runs under the queue lock (O(live jobs)); see §6 for why that is
acceptable here and how to move it off the hot path.

### 3.4 Durability modes and what they cost
| Mode | Guarantee | Measured enqueue rate |
|---|---|---|
| `Always` | An acknowledged enqueue survives process and OS crash | ~290/s one-at-a-time; ~182k/s in batches of 1000 |
| `Interval` | Loss window of up to `fsync_interval_ms` on OS crash/power loss | ~305k/s |
| `Never` | Survives process crash only (data is in the OS page cache) | ~320k/s |

The 1000x gap between one-at-a-time and `Never` is the reason `enqueue_batch` exists: it writes
N records with one `write` and one `fsync` (group commit). On macOS plain `fsync()` does not flush
the drive cache, so the WAL uses `fcntl(F_FULLFSYNC)` there; the numbers above include that cost.

## 4. Delivery semantics

### 4.1 Leases
Dispatch records `lease_expires = now + lease_ms`. If a worker neither acks nor nacks before
then, the next dispatch call reaps the job: it is treated as a failure (`"lease expired"`) and
retried with backoff. `extend_lease` lets long-running handlers heartbeat.

### 4.2 Fencing against zombie workers
A worker that hangs past its lease and later wakes up would otherwise ack a job that has been
re-dispatched to someone else. Each dispatch increments `job.attempts`, and `ack`/`nack`/
`extend_lease` must present that number. A mismatch returns `Status::Stale` and changes nothing.
(Test: `expired_lease_is_retried_and_stale_ack_is_fenced`.)

### 4.3 Why at-least-once, not exactly-once
If a worker finishes the side effect and then crashes before the `ack` is logged, the job
runs again. The queue cannot make that atomic with an external side effect. The supported
mitigation is to make handlers idempotent (use `job.id` as the key in the downstream system).
`idempotency_key` on enqueue covers the producer side (a retried HTTP request does not create
two jobs).

## 5. Retries and rate limiting

**Backoff:** `delay = min(max, base * 2^(attempt-1))`, then jitter drawn uniformly from
`[delay*(1-jitter), delay]`. Exponential growth gives a failing dependency room to recover;
jitter stops a burst of simultaneous failures from retrying in lockstep (thundering herd).
Fatal failures skip retries entirely.

**Token buckets** are pure functions of `(state, now)`, with no hidden clock, which makes them
deterministic in tests. Two uses:
* *Dispatch side, per type:* protects a downstream API ("max 20 emails/s"). A throttled type
  does not block other types; strict priority is applied across the types that have tokens.
* *Producer side, global:* returns `RateLimited` instead of letting an unbounded backlog form
  (backpressure belongs at the edge).

Priority is strict (higher first, FIFO within a level). Starvation of low priorities is possible
by design; if that matters, add aging or weighted fair queuing.

## 6. How this scales

Measured (see `docs/bench-results.txt`): one consumer can dispatch+ack ~6M jobs/s in memory, but
8 busy-polling consumers drop to ~0.66M/s: every operation takes the same mutex, and spinning
consumers fight over it. Real handlers do far more work than a lock hold (microseconds), so the
lock is not the bottleneck until handler time per job is near the lock hold time. Roughly,
throughput saturates around `workers = handler_time / lock_hold_time`. The staged plan, in
the order I would apply it:

1. **Stop busy-polling.** Workers already use `dequeue_wait` (condition variable with a timed
   wake for the next due job or token). Use it everywhere; the benchmark's spin loop is the
   worst case on purpose.
2. **Group commit across producers.** Today each producer thread fsyncs while holding the
   queue lock. Move the WAL into its own writer thread with a batch buffer: producers hand off
   records, the writer flushes many per fsync, and producers wait on a per-batch future. This
   gives the batched-enqueue throughput (~180k/s with durability) to concurrent single-job
   producers too.
3. **Shard by queue/type.** Jobs of different types never contend semantically. Give each shard
   its own lock and its own WAL file (also parallelises fsync across disks); route by
   `hash(type)` or by an explicit queue name. Rate limits per type stay local to a shard.
   Cross-type global priority is lost across shards, which is usually an acceptable trade.
4. **Compaction off the hot path.** Snapshot a copy-on-write view of live jobs on a background
   thread while the WAL keeps appending to a new segment; delete old segments once the snapshot
   is durable (the standard segment + checkpoint scheme).
5. **Move payloads out of memory.** Memory holds every live job including its payload. Past
   ~millions of live jobs, keep an index in memory and payloads in the log (or an object store),
   referenced by offset.
6. **Go multi-process / multi-node.** Put a thin RPC layer (gRPC or a line protocol) in front of
   the library: `Enqueue`, `Lease(type, n)`, `Ack`, `Nack`, `ExtendLease`. Workers become
   remote clients; leases and fencing tokens already exist for this. For availability, replicate
   the WAL (Raft over the log is the natural fit: the log *is* the state machine input) or
   rebuild on another node from shared storage. Scale reads of the dead-letter queue and stats
   independently of the hot path.

What does not scale by adding machines alone: strict global ordering and strict global
priority. Those force a single sequencer, which is why step 3 trades them away.

## 7. Failure modes considered

| Failure | Behaviour |
|---|---|
| Process crash mid-append | Torn tail detected by CRC/newline, truncated on recovery |
| Process crash with jobs running | Jobs re-queued on recovery; the lost attempt counts |
| Worker hangs | Lease expires, job retried; the late ack is rejected by fencing |
| Handler throws | Treated as a retryable failure |
| Poison job | Bounded by `max_attempts`, then dead-lettered; replay with `requeue_dead` |
| Disk full / write error | Operation returns `IoError`, in-memory state is unchanged, and the partial record is cut off so later writes still replay. If that cut or an fsync fails, the WAL refuses further writes |
| Retry storm | Exponential backoff + jitter |
| Producer flood | `RateLimited` at enqueue |
| Clock jumps backwards | Token buckets ignore negative elapsed time; schedules are wall-clock based (a large forward jump makes delayed jobs due early; a backward jump delays them) |

## 8. Testing strategy

* Deterministic unit tests via `ManualClock` for ordering, delays, backoff, leases, fencing,
  idempotency, and both rate limiters.
* Persistence tests that truncate, corrupt, and re-open the log.
* A harness (`make crash`) that `kill -9`s a live writer at random times and checks that every
  acknowledged enqueue is recovered.
* Concurrency tests (multi-producer / multi-consumer, no duplicate dispatch) run under
  ThreadSanitizer and AddressSanitizer + UBSan.
