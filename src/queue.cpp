#include "jq/queue.h"

#include <algorithm>
#include <chrono>
#include <sstream>

namespace jq {

namespace {

// WAL record tags.
//   H next_id next_seq                               snapshot header
//   J id seq created run_at prio max att state lease type key payload err
//                                                    full job (enqueue / snapshot)
//   S id attempts lease_expiry                       dispatched to a worker
//   D id                                             acknowledged (done)
//   R id run_at err                                  scheduled for retry
//   X id err                                         moved to dead-letter
//   Q id run_at                                      dead job re-queued by operator

std::vector<std::string> split(const std::string& s) {
  std::vector<std::string> out;
  std::string cur;
  for (char c : s) {
    if (c == ' ') {
      out.push_back(cur);
      cur.clear();
    } else {
      cur.push_back(c);
    }
  }
  out.push_back(cur);
  return out;
}

}  // namespace

JobQueue::JobQueue(QueueOptions opts)
    : opts_(std::move(opts)),
      producer_limiter_(opts_.enqueue_rate_per_sec, opts_.enqueue_burst),
      rng_(opts_.rng_seed) {}

JobQueue::~JobQueue() { close(); }

std::unique_ptr<JobQueue> JobQueue::open(QueueOptions opts, std::string* error) {
  std::unique_ptr<JobQueue> q(new JobQueue(std::move(opts)));
  if (!q->opts_.wal_path.empty()) {
    q->wal_ = std::make_unique<Wal>(q->opts_.wal_path, q->opts_.fsync,
                                    q->opts_.fsync_interval_ms);
    ReplayStats rs;
    JobQueue* self = q.get();
    if (!q->wal_->open([self](const std::string& body) { self->apply_record(body); }, &rs,
                       error)) {
      return nullptr;
    }
    q->recovery_.records_replayed = rs.records;
    q->recovery_.truncated_tail = rs.truncated_tail;
  }
  std::lock_guard<std::mutex> lk(q->mu_);
  q->finish_recovery();
  return q;
}

// ---------------------------------------------------------------- recovery --

void JobQueue::apply_record(const std::string& body) {
  auto f = split(body);
  if (f.empty() || f[0].empty()) return;
  const char tag = f[0][0];
  auto u64 = [&](size_t i) { return static_cast<uint64_t>(std::stoull(f.at(i))); };
  auto i64 = [&](size_t i) { return static_cast<int64_t>(std::stoll(f.at(i))); };
  try {
    switch (tag) {
      case 'H':
        next_id_ = std::max(next_id_, u64(1));
        next_seq_ = std::max(next_seq_, u64(2));
        break;
      case 'J': {
        Job j;
        j.id = u64(1);
        j.seq = u64(2);
        j.created_ms = i64(3);
        j.run_at_ms = i64(4);
        j.priority = static_cast<int>(i64(5));
        j.max_attempts = static_cast<int>(i64(6));
        j.attempts = static_cast<int>(i64(7));
        j.state = static_cast<JobState>(i64(8));
        j.lease_expires_ms = i64(9);
        hex_decode(f.at(10), &j.type);
        hex_decode(f.at(11), &j.idempotency_key);
        hex_decode(f.at(12), &j.payload);
        hex_decode(f.at(13), &j.last_error);
        next_id_ = std::max(next_id_, j.id + 1);
        next_seq_ = std::max(next_seq_, j.seq + 1);
        if (!j.idempotency_key.empty()) idem_[j.idempotency_key] = j.id;
        jobs_[j.id] = std::move(j);
        break;
      }
      case 'S': {
        auto it = jobs_.find(u64(1));
        if (it == jobs_.end()) break;
        it->second.attempts = static_cast<int>(i64(2));
        it->second.lease_expires_ms = i64(3);
        it->second.state = JobState::Running;
        break;
      }
      case 'D':
        jobs_.erase(u64(1));  // idem_ entry (if any) is kept for dedupe
        break;
      case 'R': {
        auto it = jobs_.find(u64(1));
        if (it == jobs_.end()) break;
        it->second.state = JobState::Pending;
        it->second.run_at_ms = i64(2);
        hex_decode(f.at(3), &it->second.last_error);
        break;
      }
      case 'X': {
        auto it = jobs_.find(u64(1));
        if (it == jobs_.end()) break;
        it->second.state = JobState::Dead;
        hex_decode(f.at(2), &it->second.last_error);
        break;
      }
      case 'Q': {
        auto it = jobs_.find(u64(1));
        if (it == jobs_.end()) break;
        it->second.state = JobState::Pending;
        it->second.attempts = 0;
        it->second.run_at_ms = i64(2);
        break;
      }
      default:
        break;
    }
  } catch (const std::exception&) {
    // A CRC-valid record that fails to parse indicates a format bug; skip it
    // rather than abort recovery.
  }
}

void JobQueue::finish_recovery() {
  const int64_t now = opts_.clock();
  for (auto& [id, j] : jobs_) {
    ++recovery_.jobs_recovered;
    if (j.state == JobState::Running) {
      // The workers that held these leases died with the previous process.
      ++recovery_.running_requeued;
      j.lease_expires_ms = 0;
      if (j.attempts >= j.max_attempts) {
        j.state = JobState::Dead;
        if (j.last_error.empty()) j.last_error = "crashed on final attempt";
      } else {
        j.state = JobState::Pending;
        j.run_at_ms = now;
      }
    }
    if (j.state == JobState::Pending) {
      index_pending(j, now);
    }
  }
  // Drop dedupe entries that point at nothing and are not tombstones we need.
  recovery_.jobs_recovered = jobs_.size();
}

// ----------------------------------------------------------------- helpers --

bool JobQueue::log(const std::string& record, std::string* error) {
  if (!wal_) return true;
  return wal_->append(record, error);
}

std::string JobQueue::encode_job(const Job& j) {
  std::ostringstream os;
  os << "J " << j.id << ' ' << j.seq << ' ' << j.created_ms << ' ' << j.run_at_ms << ' '
     << j.priority << ' ' << j.max_attempts << ' ' << j.attempts << ' '
     << static_cast<int>(j.state) << ' ' << j.lease_expires_ms << ' ' << hex_encode(j.type)
     << ' ' << hex_encode(j.idempotency_key) << ' ' << hex_encode(j.payload) << ' '
     << hex_encode(j.last_error);
  return os.str();
}

void JobQueue::index_pending(const Job& j, int64_t now) {
  if (j.run_at_ms <= now) {
    types_[j.type].ready.insert(ReadyKey{j.priority, j.seq, j.id});
  } else {
    delayed_.insert({j.run_at_ms, j.id});
  }
}

void JobQueue::unindex_ready(const Job& j) {
  auto it = types_.find(j.type);
  if (it != types_.end()) it->second.ready.erase(ReadyKey{j.priority, j.seq, j.id});
}

void JobQueue::promote_due(int64_t now) {
  while (!delayed_.empty() && delayed_.begin()->first <= now) {
    uint64_t id = delayed_.begin()->second;
    delayed_.erase(delayed_.begin());
    auto it = jobs_.find(id);
    if (it == jobs_.end() || it->second.state != JobState::Pending) continue;
    const Job& j = it->second;
    types_[j.type].ready.insert(ReadyKey{j.priority, j.seq, j.id});
  }
}

void JobQueue::reap_expired(int64_t now) {
  while (!leases_.empty() && leases_.begin()->first <= now) {
    uint64_t id = leases_.begin()->second;
    auto it = jobs_.find(id);
    if (it == jobs_.end() || it->second.state != JobState::Running) {
      leases_.erase(leases_.begin());
      continue;
    }
    Status st = fail_locked(it->second, "lease expired", /*retryable=*/true, now,
                            /*from_lease_expiry=*/true);
    if (st == Status::IoError) break;  // try again on the next call
  }
}

Status JobQueue::fail_locked(Job& j, const std::string& error, bool retryable, int64_t now,
                             bool from_lease_expiry) {
  std::string err;
  const bool dead = !retryable || j.attempts >= j.max_attempts;
  if (dead) {
    if (!log("X " + std::to_string(j.id) + " " + hex_encode(error), &err)) return Status::IoError;
    leases_.erase({j.lease_expires_ms, j.id});
    j.state = JobState::Dead;
    j.last_error = error;
    ++stats_.dead_total;
  } else {
    int64_t run_at = now + opts_.backoff.delay(j.attempts, rng_);
    if (!log("R " + std::to_string(j.id) + " " + std::to_string(run_at) + " " + hex_encode(error),
             &err)) {
      return Status::IoError;
    }
    leases_.erase({j.lease_expires_ms, j.id});
    j.state = JobState::Pending;
    j.run_at_ms = run_at;
    j.last_error = error;
    delayed_.insert({run_at, j.id});
    ++stats_.retried_total;
  }
  if (from_lease_expiry) ++stats_.lease_expired_total;
  j.lease_expires_ms = 0;
  return Status::Ok;
}

std::optional<Job> JobQueue::dispatch_locked(int64_t now) {
  promote_due(now);
  reap_expired(now);
  promote_due(now);  // reaped jobs with zero-ish backoff may be due already

  TypeState* best_ts = nullptr;
  ReadyKey best{};
  for (auto& [type, ts] : types_) {
    if (ts.ready.empty()) continue;
    if (!ts.limiter.available(now)) continue;
    const ReadyKey& head = *ts.ready.begin();
    if (!best_ts || head < best) {
      best_ts = &ts;
      best = head;
    }
  }
  if (!best_ts) return std::nullopt;

  Job& j = jobs_.at(best.id);
  const int attempt = j.attempts + 1;
  const int64_t lease = now + opts_.lease_ms;
  std::string err;
  if (!log("S " + std::to_string(j.id) + " " + std::to_string(attempt) + " " +
               std::to_string(lease),
           &err)) {
    return std::nullopt;
  }
  best_ts->limiter.try_acquire(now);
  best_ts->ready.erase(best_ts->ready.begin());
  j.state = JobState::Running;
  j.attempts = attempt;
  j.lease_expires_ms = lease;
  leases_.insert({lease, j.id});
  return j;
}

int64_t JobQueue::next_wake_ms_locked(int64_t now) {
  int64_t wake = 100;
  if (!delayed_.empty()) wake = std::min(wake, delayed_.begin()->first - now);
  if (!leases_.empty()) wake = std::min(wake, leases_.begin()->first - now);
  for (auto& [type, ts] : types_) {
    if (!ts.ready.empty()) wake = std::min(wake, ts.limiter.ms_until_token(now));
  }
  return std::max<int64_t>(wake, 1);
}

void JobQueue::erase_done_locked(Job& j) {
  const uint64_t id = j.id;  // copy: `j` lives inside the node being erased
  leases_.erase({j.lease_expires_ms, id});
  jobs_.erase(id);
}

void JobQueue::maybe_compact_locked() {
  if (!wal_) return;
  const uint64_t recs = wal_->records_since_open_or_rewrite();
  if (recs < opts_.compact_min_records) return;
  if (recs <= 2 * (jobs_.size() + 1)) return;

  std::vector<std::string> bodies;
  bodies.reserve(jobs_.size() + 1);
  bodies.push_back("H " + std::to_string(next_id_) + " " + std::to_string(next_seq_));
  for (const auto& [id, j] : jobs_) bodies.push_back(encode_job(j));
  std::string err;
  if (!wal_->rewrite(bodies, &err)) return;  // keep the old log; try again later
  ++stats_.compactions;
  for (auto it = idem_.begin(); it != idem_.end();) {
    it = jobs_.count(it->second) ? std::next(it) : idem_.erase(it);
  }
}

// -------------------------------------------------------------- public API --

EnqueueResult JobQueue::enqueue(const EnqueueRequest& req) {
  EnqueueResult res;
  if (req.type.empty() || req.max_attempts < 1 || req.delay_ms < 0) {
    res.status = Status::Invalid;
    res.error = "type must be non-empty, max_attempts >= 1, delay_ms >= 0";
    return res;
  }
  std::lock_guard<std::mutex> lk(mu_);
  if (closed_) {
    res.status = Status::Closed;
    return res;
  }
  if (!req.idempotency_key.empty()) {
    auto it = idem_.find(req.idempotency_key);
    if (it != idem_.end()) {
      res.id = it->second;
      res.deduplicated = true;
      ++stats_.deduplicated_total;
      return res;
    }
  }
  const int64_t now = opts_.clock();
  if (!producer_limiter_.try_acquire(now)) {
    ++stats_.rate_limited_enqueues;
    res.status = Status::RateLimited;
    return res;
  }

  Job j;
  j.id = next_id_;
  j.seq = next_seq_;
  j.type = req.type;
  j.payload = req.payload;
  j.idempotency_key = req.idempotency_key;
  j.priority = req.priority;
  j.max_attempts = req.max_attempts;
  j.created_ms = now;
  j.run_at_ms = now + req.delay_ms;
  j.state = JobState::Pending;

  if (!log(encode_job(j), &res.error)) {
    res.status = Status::IoError;
    return res;
  }
  ++next_id_;
  ++next_seq_;
  res.id = j.id;
  if (!j.idempotency_key.empty()) idem_[j.idempotency_key] = j.id;
  index_pending(j, now);
  jobs_.emplace(j.id, std::move(j));
  ++stats_.enqueued_total;
  maybe_compact_locked();
  cv_.notify_one();
  return res;
}

std::vector<EnqueueResult> JobQueue::enqueue_batch(const std::vector<EnqueueRequest>& reqs) {
  std::vector<EnqueueResult> results(reqs.size());
  std::lock_guard<std::mutex> lk(mu_);
  const int64_t now = opts_.clock();

  struct Pending {
    size_t index;
    Job job;
  };
  std::vector<Pending> accepted;
  std::unordered_map<std::string, uint64_t> batch_keys;  // dedupe inside the batch
  uint64_t id = next_id_, seq = next_seq_;

  for (size_t i = 0; i < reqs.size(); ++i) {
    const auto& req = reqs[i];
    auto& res = results[i];
    if (closed_) {
      res.status = Status::Closed;
      continue;
    }
    if (req.type.empty() || req.max_attempts < 1 || req.delay_ms < 0) {
      res.status = Status::Invalid;
      res.error = "type must be non-empty, max_attempts >= 1, delay_ms >= 0";
      continue;
    }
    if (!req.idempotency_key.empty()) {
      auto it = idem_.find(req.idempotency_key);
      auto bt = batch_keys.find(req.idempotency_key);
      if (it != idem_.end() || bt != batch_keys.end()) {
        res.id = it != idem_.end() ? it->second : bt->second;
        res.deduplicated = true;
        ++stats_.deduplicated_total;
        continue;
      }
    }
    if (!producer_limiter_.try_acquire(now)) {
      ++stats_.rate_limited_enqueues;
      res.status = Status::RateLimited;
      continue;
    }
    Job j;
    j.id = id++;
    j.seq = seq++;
    j.type = req.type;
    j.payload = req.payload;
    j.idempotency_key = req.idempotency_key;
    j.priority = req.priority;
    j.max_attempts = req.max_attempts;
    j.created_ms = now;
    j.run_at_ms = now + req.delay_ms;
    res.id = j.id;
    if (!j.idempotency_key.empty()) batch_keys[j.idempotency_key] = j.id;
    accepted.push_back({i, std::move(j)});
  }
  if (accepted.empty()) return results;

  if (wal_) {
    std::vector<std::string> bodies;
    bodies.reserve(accepted.size());
    for (const auto& a : accepted) bodies.push_back(encode_job(a.job));
    std::string err;
    if (!wal_->append_batch(bodies, &err)) {
      for (const auto& a : accepted) {
        results[a.index].status = Status::IoError;
        results[a.index].error = err;
        results[a.index].id = 0;
      }
      return results;
    }
  }
  next_id_ = id;
  next_seq_ = seq;
  for (auto& a : accepted) {
    if (!a.job.idempotency_key.empty()) idem_[a.job.idempotency_key] = a.job.id;
    index_pending(a.job, now);
    jobs_.emplace(a.job.id, std::move(a.job));
    ++stats_.enqueued_total;
  }
  maybe_compact_locked();
  cv_.notify_all();
  return results;
}

std::optional<Job> JobQueue::try_dequeue() {
  std::lock_guard<std::mutex> lk(mu_);
  if (closed_) return std::nullopt;
  return dispatch_locked(opts_.clock());
}

std::optional<Job> JobQueue::dequeue_wait(int64_t timeout_ms) {
  using namespace std::chrono;
  const auto deadline = steady_clock::now() + milliseconds(timeout_ms);
  std::unique_lock<std::mutex> lk(mu_);
  while (true) {
    if (closed_) return std::nullopt;
    const int64_t now = opts_.clock();
    if (auto j = dispatch_locked(now)) return j;
    auto remaining = duration_cast<milliseconds>(deadline - steady_clock::now());
    if (remaining.count() <= 0) return std::nullopt;
    int64_t wait = std::min<int64_t>(remaining.count(), next_wake_ms_locked(now));
    cv_.wait_for(lk, milliseconds(wait));
  }
}

Status JobQueue::ack(uint64_t id, int attempt) {
  std::lock_guard<std::mutex> lk(mu_);
  auto it = jobs_.find(id);
  if (it == jobs_.end()) return Status::NotFound;
  Job& j = it->second;
  if (j.state != JobState::Running || j.attempts != attempt) return Status::Stale;
  std::string err;
  if (!log("D " + std::to_string(id), &err)) return Status::IoError;
  erase_done_locked(j);
  ++stats_.completed_total;
  maybe_compact_locked();
  return Status::Ok;
}

Status JobQueue::nack(uint64_t id, int attempt, const std::string& error, bool retryable) {
  std::lock_guard<std::mutex> lk(mu_);
  auto it = jobs_.find(id);
  if (it == jobs_.end()) return Status::NotFound;
  Job& j = it->second;
  if (j.state != JobState::Running || j.attempts != attempt) return Status::Stale;
  Status st = fail_locked(j, error, retryable, opts_.clock(), false);
  if (st == Status::Ok) {
    cv_.notify_one();
    maybe_compact_locked();
  }
  return st;
}

Status JobQueue::extend_lease(uint64_t id, int attempt) {
  std::lock_guard<std::mutex> lk(mu_);
  auto it = jobs_.find(id);
  if (it == jobs_.end()) return Status::NotFound;
  Job& j = it->second;
  if (j.state != JobState::Running || j.attempts != attempt) return Status::Stale;
  leases_.erase({j.lease_expires_ms, j.id});
  j.lease_expires_ms = opts_.clock() + opts_.lease_ms;
  leases_.insert({j.lease_expires_ms, j.id});
  return Status::Ok;
}

void JobQueue::set_type_rate_limit(const std::string& type, double rate_per_sec, double burst) {
  std::lock_guard<std::mutex> lk(mu_);
  types_[type].limiter = TokenBucket(rate_per_sec, burst);
}

std::vector<Job> JobQueue::dead_letters() const {
  std::lock_guard<std::mutex> lk(mu_);
  std::vector<Job> out;
  for (const auto& [id, j] : jobs_) {
    if (j.state == JobState::Dead) out.push_back(j);
  }
  std::sort(out.begin(), out.end(), [](const Job& a, const Job& b) { return a.id < b.id; });
  return out;
}

Status JobQueue::requeue_dead(uint64_t id) {
  std::lock_guard<std::mutex> lk(mu_);
  auto it = jobs_.find(id);
  if (it == jobs_.end()) return Status::NotFound;
  Job& j = it->second;
  if (j.state != JobState::Dead) return Status::Stale;
  const int64_t now = opts_.clock();
  std::string err;
  if (!log("Q " + std::to_string(id) + " " + std::to_string(now), &err)) return Status::IoError;
  j.state = JobState::Pending;
  j.attempts = 0;
  j.run_at_ms = now;
  index_pending(j, now);
  cv_.notify_one();
  return Status::Ok;
}

QueueStats JobQueue::stats() const {
  std::lock_guard<std::mutex> lk(mu_);
  QueueStats s = stats_;
  for (const auto& [t, ts] : types_) s.pending_ready += ts.ready.size();
  s.pending_delayed = delayed_.size();
  s.running = leases_.size();
  for (const auto& [id, j] : jobs_) {
    if (j.state == JobState::Dead) ++s.dead;
  }
  return s;
}

std::optional<Job> JobQueue::get(uint64_t id) const {
  std::lock_guard<std::mutex> lk(mu_);
  auto it = jobs_.find(id);
  if (it == jobs_.end()) return std::nullopt;
  return it->second;
}

void JobQueue::close() {
  {
    std::lock_guard<std::mutex> lk(mu_);
    closed_ = true;
  }
  cv_.notify_all();
}

}  // namespace jq
