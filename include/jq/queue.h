#pragma once
// Durable, priority-aware job queue.
//
// Delivery semantics: at-least-once. A job is leased to a worker; if the worker
// neither acks nor nacks before the lease expires (crash, hang) the job is
// retried. Every state transition is written to the WAL *before* it is applied
// in memory, so a crash can never acknowledge something that was not recorded.
//
// Fencing: each dispatch carries the attempt number as a fencing token. An ack
// from a worker whose lease already expired (and whose job was re-dispatched)
// is rejected, so a slow "zombie" worker cannot complete someone else's attempt.

#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

#include "jq/backoff.h"
#include "jq/clock.h"
#include "jq/job.h"
#include "jq/rate_limiter.h"
#include "jq/wal.h"

namespace jq {

struct QueueOptions {
  std::string wal_path;  // empty => purely in-memory (no durability)
  FsyncMode fsync = FsyncMode::Always;
  int64_t fsync_interval_ms = 50;

  int64_t lease_ms = 30'000;
  BackoffPolicy backoff;
  uint64_t rng_seed = 0x5EEDu;

  // Producer-side admission control (jobs/sec across all types). 0 = unlimited.
  double enqueue_rate_per_sec = 0.0;
  double enqueue_burst = 100.0;

  // Compact the WAL once it holds at least this many records AND more than
  // half of them are dead weight (records for finished jobs).
  uint64_t compact_min_records = 50'000;

  Clock clock = system_clock_fn();
};

struct EnqueueRequest {
  std::string type;
  std::string payload;
  int priority = 0;
  int64_t delay_ms = 0;
  int max_attempts = 5;
  std::string idempotency_key;  // same key => same job (no duplicate enqueue)
};

enum class Status { Ok, RateLimited, Invalid, Closed, IoError, NotFound, Stale };

struct EnqueueResult {
  Status status = Status::Ok;
  uint64_t id = 0;
  bool deduplicated = false;
  std::string error;
};

struct QueueStats {
  uint64_t pending_ready = 0;
  uint64_t pending_delayed = 0;
  uint64_t running = 0;
  uint64_t dead = 0;
  uint64_t enqueued_total = 0;
  uint64_t completed_total = 0;
  uint64_t retried_total = 0;
  uint64_t dead_total = 0;
  uint64_t lease_expired_total = 0;
  uint64_t rate_limited_enqueues = 0;
  uint64_t deduplicated_total = 0;
  uint64_t compactions = 0;
};

struct RecoveryInfo {
  uint64_t records_replayed = 0;
  bool truncated_tail = false;
  uint64_t jobs_recovered = 0;
  uint64_t running_requeued = 0;
};

class JobQueue {
 public:
  // Opens (and recovers from) the WAL if wal_path is set.
  static std::unique_ptr<JobQueue> open(QueueOptions opts, std::string* error = nullptr);
  ~JobQueue();

  EnqueueResult enqueue(const EnqueueRequest& req);
  // Enqueues many jobs with ONE WAL write + fsync. Results are per request
  // (invalid / rate-limited / duplicate requests are reported individually);
  // if the WAL write fails, every accepted request fails with IoError.
  std::vector<EnqueueResult> enqueue_batch(const std::vector<EnqueueRequest>& reqs);

  // Non-blocking: returns the highest-priority dispatchable job, or nullopt.
  std::optional<Job> try_dequeue();
  // Blocks up to timeout_ms (real time) waiting for a dispatchable job.
  std::optional<Job> dequeue_wait(int64_t timeout_ms);

  // `attempt` is the fencing token from the dispatched Job (job.attempts).
  Status ack(uint64_t id, int attempt);
  Status nack(uint64_t id, int attempt, const std::string& error, bool retryable = true);
  Status extend_lease(uint64_t id, int attempt);

  // Per-type dispatch rate limit (jobs/sec). Not persisted; set at startup.
  void set_type_rate_limit(const std::string& type, double rate_per_sec, double burst);

  // Dead-letter inspection / replay.
  std::vector<Job> dead_letters() const;
  Status requeue_dead(uint64_t id);

  QueueStats stats() const;
  RecoveryInfo recovery_info() const { return recovery_; }
  std::optional<Job> get(uint64_t id) const;

  // Wake blocked consumers and refuse further enqueues/dequeues.
  void close();

 private:
  explicit JobQueue(QueueOptions opts);

  struct ReadyKey {
    int priority;
    uint64_t seq;
    uint64_t id;
    bool operator<(const ReadyKey& o) const {
      if (priority != o.priority) return priority > o.priority;  // high first
      return seq < o.seq;
    }
  };
  struct TypeState {
    std::set<ReadyKey> ready;
    TokenBucket limiter;  // default: unlimited
  };

  // --- all of the following require mu_ held ---
  bool log(const std::string& record, std::string* error);
  void apply_record(const std::string& body);  // WAL replay
  void finish_recovery();
  void index_pending(const Job& j, int64_t now);
  void unindex_ready(const Job& j);
  void promote_due(int64_t now);
  void reap_expired(int64_t now);
  Status fail_locked(Job& j, const std::string& error, bool retryable, int64_t now,
                     bool from_lease_expiry);
  std::optional<Job> dispatch_locked(int64_t now);
  int64_t next_wake_ms_locked(int64_t now);
  void maybe_compact_locked();
  static std::string encode_job(const Job& j);
  void erase_done_locked(Job& j);

  QueueOptions opts_;
  mutable std::mutex mu_;
  std::condition_variable cv_;
  bool closed_ = false;

  std::unique_ptr<Wal> wal_;
  std::unordered_map<uint64_t, Job> jobs_;
  std::unordered_map<std::string, uint64_t> idem_;
  std::unordered_map<std::string, TypeState> types_;
  std::set<std::pair<int64_t, uint64_t>> delayed_;  // (run_at_ms, id)
  std::set<std::pair<int64_t, uint64_t>> leases_;   // (lease_expiry_ms, id)

  uint64_t next_id_ = 1;
  uint64_t next_seq_ = 1;
  TokenBucket producer_limiter_;
  std::mt19937_64 rng_;
  QueueStats stats_;
  RecoveryInfo recovery_;
};

}  // namespace jq
