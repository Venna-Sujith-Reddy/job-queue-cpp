#include <sys/resource.h>
#include <sys/stat.h>
#include <unistd.h>

#include <csignal>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <mutex>
#include <set>
#include <thread>

#include "jq/backoff.h"
#include "jq/queue.h"
#include "jq/rate_limiter.h"
#include "jq/worker_pool.h"
#include "testing.h"

using namespace jq;

namespace {

struct TempDir {
  std::string path;
  TempDir() {
    char tmpl[] = "/tmp/jq_test_XXXXXX";
    path = mkdtemp(tmpl);
  }
  ~TempDir() {
    std::string cmd = "rm -rf " + path;
    (void)std::system(cmd.c_str());
  }
  std::string file(const std::string& n) const { return path + "/" + n; }
};

QueueOptions mem_opts(ManualClock& clk) {
  QueueOptions o;
  o.clock = clk.as_clock();
  o.backoff.base_ms = 1000;
  o.backoff.max_ms = 60'000;
  o.backoff.jitter = 0.0;  // deterministic
  o.lease_ms = 10'000;
  return o;
}

EnqueueRequest req(const std::string& type, const std::string& payload = "", int prio = 0) {
  EnqueueRequest r;
  r.type = type;
  r.payload = payload;
  r.priority = prio;
  return r;
}

}  // namespace

// ------------------------------------------------------------ primitives ----

TEST(backoff_grows_exponentially_and_caps) {
  BackoffPolicy p{1000, 10'000, 0.0};
  CHECK_EQ(p.nominal(1), 1000);
  CHECK_EQ(p.nominal(2), 2000);
  CHECK_EQ(p.nominal(3), 4000);
  CHECK_EQ(p.nominal(4), 8000);
  CHECK_EQ(p.nominal(5), 10'000);
  CHECK_EQ(p.nominal(100), 10'000);  // no overflow for huge attempt counts
}

TEST(backoff_jitter_stays_in_bounds) {
  BackoffPolicy p{1000, 60'000, 0.25};
  std::mt19937_64 rng(1);
  for (int i = 0; i < 1000; ++i) {
    int64_t d = p.delay(3, rng);  // nominal 4000
    CHECK(d >= 3000 && d <= 4000);
  }
}

TEST(token_bucket_refills_with_time) {
  TokenBucket b(2.0, 2.0);  // 2 tokens/s, burst 2
  CHECK(b.try_acquire(0));
  CHECK(b.try_acquire(0));
  CHECK(!b.try_acquire(0));
  CHECK_EQ(b.ms_until_token(0), 500);
  CHECK(!b.try_acquire(400));
  CHECK(b.try_acquire(500));
  CHECK(!b.try_acquire(500));
  // Long idle never accumulates more than `burst`.
  CHECK(b.try_acquire(60'000));
  CHECK(b.try_acquire(60'000));
  CHECK(!b.try_acquire(60'000));
}

// ----------------------------------------------------------- queue logic ----

TEST(priority_then_fifo_ordering) {
  ManualClock clk;
  auto q = JobQueue::open(mem_opts(clk));
  q->enqueue(req("t", "low-1", 0));
  q->enqueue(req("t", "high-1", 5));
  q->enqueue(req("t", "low-2", 0));
  q->enqueue(req("t", "high-2", 5));
  std::vector<std::string> order;
  while (auto j = q->try_dequeue()) order.push_back(j->payload);
  CHECK_EQ(order.size(), size_t(4));
  CHECK_EQ(order[0], std::string("high-1"));
  CHECK_EQ(order[1], std::string("high-2"));
  CHECK_EQ(order[2], std::string("low-1"));
  CHECK_EQ(order[3], std::string("low-2"));
}

TEST(priority_is_global_across_types) {
  ManualClock clk;
  auto q = JobQueue::open(mem_opts(clk));
  q->enqueue(req("a", "a-low", 0));
  q->enqueue(req("b", "b-high", 9));
  auto j = q->try_dequeue();
  CHECK(j.has_value());
  CHECK_EQ(j->payload, std::string("b-high"));
}

TEST(delayed_job_not_dispatched_until_due) {
  ManualClock clk;
  auto q = JobQueue::open(mem_opts(clk));
  EnqueueRequest r = req("t", "later");
  r.delay_ms = 5000;
  q->enqueue(r);
  CHECK(!q->try_dequeue().has_value());
  clk.advance(4999);
  CHECK(!q->try_dequeue().has_value());
  clk.advance(1);
  auto j = q->try_dequeue();
  CHECK(j.has_value());
  CHECK_EQ(j->payload, std::string("later"));
}

TEST(retry_uses_exponential_backoff_then_dead_letters) {
  ManualClock clk;
  QueueOptions o = mem_opts(clk);
  auto q = JobQueue::open(o);
  EnqueueRequest r = req("t", "flaky");
  r.max_attempts = 3;
  auto id = q->enqueue(r).id;

  auto j = q->try_dequeue();
  CHECK(j && j->attempts == 1);
  CHECK(q->nack(id, 1, "boom") == Status::Ok);
  CHECK(!q->try_dequeue().has_value());  // backing off 1000ms
  clk.advance(999);
  CHECK(!q->try_dequeue().has_value());
  clk.advance(1);

  j = q->try_dequeue();
  CHECK(j && j->attempts == 2);
  CHECK(q->nack(id, 2, "boom again") == Status::Ok);
  clk.advance(1999);
  CHECK(!q->try_dequeue().has_value());  // second backoff is 2000ms
  clk.advance(1);

  j = q->try_dequeue();
  CHECK(j && j->attempts == 3);
  CHECK(q->nack(id, 3, "final failure") == Status::Ok);  // attempts exhausted

  CHECK(!q->try_dequeue().has_value());
  auto dead = q->dead_letters();
  CHECK_EQ(dead.size(), size_t(1));
  CHECK_EQ(dead[0].last_error, std::string("final failure"));
  CHECK_EQ(q->stats().dead_total, uint64_t(1));
  CHECK_EQ(q->stats().retried_total, uint64_t(2));
}

TEST(fatal_nack_skips_retries) {
  ManualClock clk;
  auto q = JobQueue::open(mem_opts(clk));
  auto id = q->enqueue(req("t")).id;
  auto j = q->try_dequeue();
  CHECK(j.has_value());
  CHECK(q->nack(id, j->attempts, "bad input", /*retryable=*/false) == Status::Ok);
  CHECK_EQ(q->dead_letters().size(), size_t(1));
}

TEST(requeue_dead_letter_gives_fresh_attempts) {
  ManualClock clk;
  auto q = JobQueue::open(mem_opts(clk));
  auto id = q->enqueue(req("t")).id;
  auto j = q->try_dequeue();
  q->nack(id, j->attempts, "bad", false);
  CHECK(q->requeue_dead(id) == Status::Ok);
  auto again = q->try_dequeue();
  CHECK(again.has_value());
  CHECK_EQ(again->attempts, 1);
}

TEST(expired_lease_is_retried_and_stale_ack_is_fenced) {
  ManualClock clk;
  auto q = JobQueue::open(mem_opts(clk));  // lease 10s, backoff 1s
  auto id = q->enqueue(req("t", "work")).id;

  auto first = q->try_dequeue();  // worker A takes it
  CHECK(first && first->attempts == 1);

  clk.advance(10'000);  // A hangs past its lease
  CHECK(!q->try_dequeue().has_value());  // reaped, now backing off 1s
  CHECK_EQ(q->stats().lease_expired_total, uint64_t(1));
  clk.advance(1000);

  auto second = q->try_dequeue();  // worker B takes it
  CHECK(second && second->attempts == 2);

  // Zombie worker A finally finishes: its ack must NOT complete B's attempt.
  CHECK(q->ack(id, first->attempts) == Status::Stale);
  CHECK(q->get(id).has_value());
  CHECK(q->ack(id, second->attempts) == Status::Ok);
  CHECK(!q->get(id).has_value());
}

TEST(extend_lease_prevents_expiry) {
  ManualClock clk;
  auto q = JobQueue::open(mem_opts(clk));
  auto id = q->enqueue(req("t")).id;
  auto j = q->try_dequeue();
  clk.advance(9000);
  CHECK(q->extend_lease(id, j->attempts) == Status::Ok);
  clk.advance(9000);  // 18s since dispatch, but only 9s since extension
  CHECK(!q->try_dequeue().has_value());
  CHECK_EQ(q->stats().lease_expired_total, uint64_t(0));
  CHECK(q->ack(id, j->attempts) == Status::Ok);
}

TEST(idempotency_key_dedupes_enqueue) {
  ManualClock clk;
  auto q = JobQueue::open(mem_opts(clk));
  EnqueueRequest r = req("t", "x");
  r.idempotency_key = "order-42";
  auto a = q->enqueue(r);
  auto b = q->enqueue(r);
  CHECK(!a.deduplicated);
  CHECK(b.deduplicated);
  CHECK_EQ(a.id, b.id);
  CHECK_EQ(q->stats().enqueued_total, uint64_t(1));
  // Even after the job completes, the key is remembered (until compaction/restart).
  auto j = q->try_dequeue();
  q->ack(j->id, j->attempts);
  CHECK(q->enqueue(r).deduplicated);
}

TEST(per_type_rate_limit_throttles_dispatch) {
  ManualClock clk;
  auto q = JobQueue::open(mem_opts(clk));
  q->set_type_rate_limit("email", /*rate=*/1.0, /*burst=*/2.0);
  for (int i = 0; i < 5; ++i) q->enqueue(req("email", std::to_string(i)));
  q->enqueue(req("other", "unthrottled"));

  int email = 0, other = 0;
  while (auto j = q->try_dequeue()) (j->type == "email" ? email : other)++;
  CHECK_EQ(email, 2);  // burst only
  CHECK_EQ(other, 1);  // other types are unaffected

  clk.advance(1000);
  CHECK(q->try_dequeue().has_value());  // one token refilled
  CHECK(!q->try_dequeue().has_value());
  clk.advance(3000);
  int more = 0;
  while (q->try_dequeue()) ++more;
  CHECK_EQ(more, 2);  // remaining two, refilled up to the burst cap
}

TEST(producer_rate_limit_rejects_excess_enqueues) {
  ManualClock clk;
  QueueOptions o = mem_opts(clk);
  o.enqueue_rate_per_sec = 10.0;
  o.enqueue_burst = 3.0;
  auto q = JobQueue::open(o);
  int ok = 0, limited = 0;
  for (int i = 0; i < 10; ++i) {
    auto r = q->enqueue(req("t"));
    (r.status == Status::Ok ? ok : limited)++;
  }
  CHECK_EQ(ok, 3);
  CHECK_EQ(limited, 7);
  CHECK_EQ(q->stats().rate_limited_enqueues, uint64_t(7));
  clk.advance(100);  // one token at 10/s
  CHECK(q->enqueue(req("t")).status == Status::Ok);
}

TEST(invalid_requests_are_rejected) {
  ManualClock clk;
  auto q = JobQueue::open(mem_opts(clk));
  CHECK(q->enqueue(req("")).status == Status::Invalid);
  EnqueueRequest r = req("t");
  r.max_attempts = 0;
  CHECK(q->enqueue(r).status == Status::Invalid);
  CHECK(q->ack(12345, 1) == Status::NotFound);
}

TEST(dequeue_wait_returns_when_job_arrives_and_close_wakes_waiters) {
  auto q = JobQueue::open(QueueOptions{});
  std::thread producer([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    q->enqueue(req("t", "hello"));
  });
  auto j = q->dequeue_wait(2000);
  CHECK(j.has_value());
  producer.join();

  std::thread closer([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    q->close();
  });
  auto none = q->dequeue_wait(5000);
  CHECK(!none.has_value());
  closer.join();
}

// ------------------------------------------------------------ persistence ---

TEST(wal_recovers_pending_jobs_and_ids) {
  TempDir d;
  QueueOptions o;
  o.wal_path = d.file("q.wal");
  o.fsync = FsyncMode::Never;
  {
    auto q = JobQueue::open(o);
    q->enqueue(req("t", "a", 1));
    q->enqueue(req("t", "b", 2));
    q->enqueue(req("t", std::string("bin\0ary\n \t data", 14), 0));
  }
  auto q = JobQueue::open(o);
  CHECK_EQ(q->recovery_info().jobs_recovered, uint64_t(3));
  auto j1 = q->try_dequeue();
  auto j2 = q->try_dequeue();
  auto j3 = q->try_dequeue();
  CHECK(j1 && j2 && j3);
  CHECK_EQ(j1->payload, std::string("b"));
  CHECK_EQ(j2->payload, std::string("a"));
  CHECK_EQ(j3->payload, std::string("bin\0ary\n \t data", 14));  // binary-safe
  auto fresh = q->enqueue(req("t", "new"));
  CHECK(fresh.id > j3->id);  // ids keep increasing across restarts
}

TEST(wal_does_not_replay_acked_jobs) {
  TempDir d;
  QueueOptions o;
  o.wal_path = d.file("q.wal");
  o.fsync = FsyncMode::Never;
  {
    auto q = JobQueue::open(o);
    q->enqueue(req("t", "done-1"));
    q->enqueue(req("t", "still-pending"));
    auto j = q->try_dequeue();
    CHECK(q->ack(j->id, j->attempts) == Status::Ok);
  }
  auto q = JobQueue::open(o);
  CHECK_EQ(q->recovery_info().jobs_recovered, uint64_t(1));
  auto j = q->try_dequeue();
  CHECK(j.has_value());
  CHECK_EQ(j->payload, std::string("still-pending"));
  CHECK(!q->try_dequeue().has_value());
}

TEST(wal_requeues_jobs_that_were_running_at_crash) {
  TempDir d;
  QueueOptions o;
  o.wal_path = d.file("q.wal");
  o.fsync = FsyncMode::Never;
  {
    auto q = JobQueue::open(o);
    q->enqueue(req("t", "in-flight"));
    auto j = q->try_dequeue();  // leased, never acked: "crash"
    CHECK(j.has_value());
  }
  auto q = JobQueue::open(o);
  CHECK_EQ(q->recovery_info().running_requeued, uint64_t(1));
  auto j = q->try_dequeue();
  CHECK(j.has_value());
  CHECK_EQ(j->attempts, 2);  // the lost attempt still counts
}

TEST(wal_preserves_retry_state_and_dead_letters) {
  TempDir d;
  ManualClock clk;
  QueueOptions o = mem_opts(clk);
  o.wal_path = d.file("q.wal");
  o.fsync = FsyncMode::Never;
  uint64_t retry_id, dead_id;
  {
    auto q = JobQueue::open(o);
    retry_id = q->enqueue(req("t", "retry-me")).id;
    dead_id = q->enqueue(req("t", "kill-me")).id;
    auto a = q->try_dequeue();
    auto b = q->try_dequeue();
    q->nack(a->id, a->attempts, "transient", true);
    q->nack(b->id, b->attempts, "fatal", false);
  }
  auto q = JobQueue::open(o);
  CHECK_EQ(q->dead_letters().size(), size_t(1));
  CHECK_EQ(q->dead_letters()[0].id, dead_id);
  CHECK(!q->try_dequeue().has_value());  // still backing off
  clk.advance(1000);
  auto j = q->try_dequeue();
  CHECK(j.has_value());
  CHECK_EQ(j->id, retry_id);
  CHECK_EQ(j->attempts, 2);
}

TEST(wal_torn_final_record_is_discarded) {
  TempDir d;
  QueueOptions o;
  o.wal_path = d.file("q.wal");
  o.fsync = FsyncMode::Never;
  {
    auto q = JobQueue::open(o);
    q->enqueue(req("t", "intact-1"));
    q->enqueue(req("t", "intact-2"));
  }
  {
    // Simulate a crash mid-append: half a record with no newline.
    std::ofstream f(o.wal_path, std::ios::app | std::ios::binary);
    f << "deadbeef\tJ 3 3 0 0 0 5 0 0 0 7400";
  }
  auto q = JobQueue::open(o);
  CHECK(q->recovery_info().truncated_tail);
  CHECK_EQ(q->recovery_info().jobs_recovered, uint64_t(2));
  // The log must be usable again after truncation.
  q->enqueue(req("t", "after-crash"));
  q.reset();
  auto q2 = JobQueue::open(o);
  CHECK(!q2->recovery_info().truncated_tail);
  CHECK_EQ(q2->recovery_info().jobs_recovered, uint64_t(3));
}

TEST(wal_corrupt_record_stops_replay_at_that_point) {
  TempDir d;
  QueueOptions o;
  o.wal_path = d.file("q.wal");
  o.fsync = FsyncMode::Never;
  {
    auto q = JobQueue::open(o);
    q->enqueue(req("t", "one"));
    q->enqueue(req("t", "two"));
    q->enqueue(req("t", "three"));
  }
  // Flip a byte in the second record's body so its CRC no longer matches.
  std::string content;
  {
    std::ifstream f(o.wal_path, std::ios::binary);
    content.assign(std::istreambuf_iterator<char>(f), {});
  }
  size_t first_nl = content.find('\n');
  size_t flip = first_nl + 20;
  content[flip] = content[flip] == 'a' ? 'b' : 'a';
  {
    std::ofstream f(o.wal_path, std::ios::binary | std::ios::trunc);
    f << content;
  }
  auto q = JobQueue::open(o);
  CHECK(q->recovery_info().truncated_tail);
  CHECK_EQ(q->recovery_info().jobs_recovered, uint64_t(1));
}

TEST(wal_failed_write_does_not_hide_later_acknowledged_jobs) {
  // A write that fails half way (disk full, file size limit) leaves a partial
  // record on disk. If the next successful append lands after that garbage,
  // replay stops at the garbage and silently drops every acknowledged job
  // written after it. The WAL must roll the partial record back.
  TempDir d;
  QueueOptions o;
  o.wal_path = d.file("q.wal");
  o.fsync = FsyncMode::Never;
  {
    auto q = JobQueue::open(o);
    CHECK(q->enqueue(req("t", "before")).status == Status::Ok);

    struct stat st {};
    CHECK(::stat(o.wal_path.c_str(), &st) == 0);
    rlimit old {};
    CHECK(::getrlimit(RLIMIT_FSIZE, &old) == 0);
    auto prev_handler = std::signal(SIGXFSZ, SIG_IGN);
    rlimit tight = old;
    tight.rlim_cur = static_cast<rlim_t>(st.st_size) + 16;  // room for part of one record
    CHECK(::setrlimit(RLIMIT_FSIZE, &tight) == 0);

    auto failed = q->enqueue(req("t", std::string(200, 'x')));

    CHECK(::setrlimit(RLIMIT_FSIZE, &old) == 0);
    std::signal(SIGXFSZ, prev_handler);
    CHECK(failed.status == Status::IoError);

    // The partial bytes must be gone, so the log ends on a record boundary.
    struct stat after {};
    CHECK(::stat(o.wal_path.c_str(), &after) == 0);
    CHECK_EQ(after.st_size, st.st_size);

    CHECK(q->enqueue(req("t", "after")).status == Status::Ok);
  }
  auto q = JobQueue::open(o);
  CHECK(!q->recovery_info().truncated_tail);
  CHECK_EQ(q->recovery_info().jobs_recovered, uint64_t(2));
  auto j1 = q->try_dequeue();
  auto j2 = q->try_dequeue();
  CHECK(j1 && j2);
  if (j1 && j2) {
    CHECK_EQ(j1->payload, std::string("before"));
    CHECK_EQ(j2->payload, std::string("after"));
  }
}

TEST(wal_compaction_shrinks_log_and_preserves_state) {
  TempDir d;
  QueueOptions o;
  o.wal_path = d.file("q.wal");
  o.fsync = FsyncMode::Never;
  o.compact_min_records = 200;
  {
    auto q = JobQueue::open(o);
    for (int i = 0; i < 300; ++i) {
      q->enqueue(req("t", "p" + std::to_string(i)));
      auto j = q->try_dequeue();
      q->ack(j->id, j->attempts);
    }
    q->enqueue(req("t", "survivor-1"));
    q->enqueue(req("t", "survivor-2"));
    CHECK(q->stats().compactions >= 1);
  }
  std::ifstream f(o.wal_path);
  int lines = 0;
  for (std::string s; std::getline(f, s);) ++lines;
  CHECK(lines < 300);  // 900+ records were written in total

  auto q = JobQueue::open(o);
  CHECK_EQ(q->recovery_info().jobs_recovered, uint64_t(2));
  auto a = q->try_dequeue();
  auto b = q->try_dequeue();
  CHECK(a && b);
  CHECK_EQ(a->payload, std::string("survivor-1"));
  CHECK_EQ(b->payload, std::string("survivor-2"));
  CHECK(q->enqueue(req("t", "x")).id > b->id);
}

TEST(wal_interval_fsync_mode_works) {
  TempDir d;
  QueueOptions o;
  o.wal_path = d.file("q.wal");
  o.fsync = FsyncMode::Interval;
  o.fsync_interval_ms = 5;
  {
    auto q = JobQueue::open(o);
    for (int i = 0; i < 50; ++i) q->enqueue(req("t", std::to_string(i)));
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  auto q = JobQueue::open(o);
  CHECK_EQ(q->recovery_info().jobs_recovered, uint64_t(50));
}

TEST(enqueue_batch_reports_per_item_results_and_survives_restart) {
  TempDir d;
  QueueOptions o;
  o.wal_path = d.file("q.wal");
  o.fsync = FsyncMode::Always;
  std::vector<EnqueueRequest> batch;
  for (int i = 0; i < 5; ++i) batch.push_back(req("t", "p" + std::to_string(i)));
  EnqueueRequest bad = req("");
  batch.push_back(bad);
  EnqueueRequest dup = req("t", "dup");
  dup.idempotency_key = "k";
  batch.push_back(dup);
  batch.push_back(dup);  // same key inside the same batch
  {
    auto q = JobQueue::open(o);
    auto res = q->enqueue_batch(batch);
    CHECK_EQ(res.size(), batch.size());
    for (int i = 0; i < 5; ++i) CHECK(res[i].status == Status::Ok);
    CHECK(res[5].status == Status::Invalid);
    CHECK(res[6].status == Status::Ok && !res[6].deduplicated);
    CHECK(res[7].deduplicated);
    CHECK_EQ(res[7].id, res[6].id);
  }
  auto q = JobQueue::open(o);
  CHECK_EQ(q->recovery_info().jobs_recovered, uint64_t(6));
  auto again = q->enqueue_batch({dup});
  CHECK(again[0].deduplicated);  // idempotency state is rebuilt from the WAL
}

// ------------------------------------------------------------ worker pool ---

TEST(worker_pool_processes_all_jobs_exactly_once) {
  QueueOptions o;  // in-memory, real clock
  auto q = JobQueue::open(o);
  const int N = 2000;
  std::mutex mu;
  std::set<std::string> seen;
  std::atomic<int> dupes{0};

  WorkerPool pool(*q, 8);
  pool.register_handler("t", [&](const Job& j) {
    std::lock_guard<std::mutex> lk(mu);
    if (!seen.insert(j.payload).second) ++dupes;
    return HandlerResult::ok();
  });
  pool.start();
  for (int i = 0; i < N; ++i) q->enqueue(req("t", std::to_string(i)));
  for (int i = 0; i < 400 && q->stats().completed_total < uint64_t(N); ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  pool.stop();
  CHECK_EQ(q->stats().completed_total, uint64_t(N));
  CHECK_EQ(seen.size(), size_t(N));
  CHECK_EQ(dupes.load(), 0);
}

TEST(worker_pool_retries_transient_failures_and_deadletters_fatal) {
  QueueOptions o;
  o.backoff.base_ms = 5;
  o.backoff.max_ms = 20;
  o.backoff.jitter = 0.0;
  auto q = JobQueue::open(o);

  std::atomic<int> flaky_calls{0};
  WorkerPool pool(*q, 4);
  pool.register_handler("flaky", [&](const Job&) {
    return ++flaky_calls < 3 ? HandlerResult::retry("not yet") : HandlerResult::ok();
  });
  pool.register_handler("bad", [](const Job&) { return HandlerResult::fatal("invalid payload"); });
  pool.register_handler("throws", [](const Job&) -> HandlerResult { throw std::runtime_error("kaboom"); });
  pool.start();

  q->enqueue(req("flaky"));
  q->enqueue(req("bad"));
  q->enqueue(req("nohandler"));
  EnqueueRequest t = req("throws");
  t.max_attempts = 2;
  q->enqueue(t);

  for (int i = 0; i < 300; ++i) {
    auto s = q->stats();
    if (s.completed_total == 1 && s.dead == 3) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  pool.stop();
  auto s = q->stats();
  CHECK_EQ(s.completed_total, uint64_t(1));
  CHECK_EQ(flaky_calls.load(), 3);
  CHECK_EQ(s.dead, uint64_t(3));
  for (const auto& j : q->dead_letters()) {
    if (j.type == "throws") {
      CHECK_EQ(j.attempts, 2);
      CHECK(j.last_error.find("kaboom") != std::string::npos);
    }
  }
}

TEST(concurrent_producers_and_consumers_never_duplicate_a_dispatch) {
  QueueOptions o;
  auto q = JobQueue::open(o);
  const int PRODUCERS = 4, PER = 2000, CONSUMERS = 6;
  std::atomic<int> consumed{0};
  std::mutex mu;
  std::set<uint64_t> ids;
  std::atomic<int> dupes{0};

  std::vector<std::thread> threads;
  for (int c = 0; c < CONSUMERS; ++c) {
    threads.emplace_back([&] {
      while (consumed.load() < PRODUCERS * PER) {
        auto j = q->dequeue_wait(20);
        if (!j) continue;
        {
          std::lock_guard<std::mutex> lk(mu);
          if (!ids.insert(j->id).second) ++dupes;
        }
        q->ack(j->id, j->attempts);
        ++consumed;
      }
    });
  }
  for (int p = 0; p < PRODUCERS; ++p) {
    threads.emplace_back([&] {
      for (int i = 0; i < PER; ++i) q->enqueue(req("t", "x", i % 3));
    });
  }
  for (auto& t : threads) t.join();
  CHECK_EQ(consumed.load(), PRODUCERS * PER);
  CHECK_EQ(dupes.load(), 0);
  CHECK_EQ(q->stats().pending_ready, uint64_t(0));
}

int main(int argc, char** argv) {
  return testing::run_all(argc > 1 ? argv[1] : "");
}
