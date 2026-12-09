// End-to-end demo: durable queue + worker pool with retries, dead-lettering,
// per-type rate limiting and restart recovery.
//
//   make demo

#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <thread>

#include "jq/queue.h"
#include "jq/worker_pool.h"

using namespace jq;

static void print_stats(const char* when, const JobQueue& q) {
  auto s = q.stats();
  std::printf("[%s] ready=%llu delayed=%llu running=%llu dead=%llu | enq=%llu done=%llu retried=%llu\n",
              when, (unsigned long long)s.pending_ready, (unsigned long long)s.pending_delayed,
              (unsigned long long)s.running, (unsigned long long)s.dead,
              (unsigned long long)s.enqueued_total, (unsigned long long)s.completed_total,
              (unsigned long long)s.retried_total);
}

int main() {
  char tmpl[] = "/tmp/jq_demo_XXXXXX";
  std::string dir = mkdtemp(tmpl);
  QueueOptions opts;
  opts.wal_path = dir + "/queue.wal";
  opts.fsync = FsyncMode::Interval;
  opts.backoff.base_ms = 50;
  opts.backoff.max_ms = 400;

  std::printf("== phase 1: enqueue work, process part of it, then 'crash' ==\n");
  {
    auto q = JobQueue::open(opts);
    for (int i = 0; i < 20; ++i) {
      EnqueueRequest r;
      r.type = i % 5 == 0 ? "flaky" : "email";
      r.payload = "job-" + std::to_string(i);
      r.priority = i % 3;
      q->enqueue(r);
    }
    EnqueueRequest poison;
    poison.type = "poison";
    poison.payload = "malformed";
    q->enqueue(poison);

    // Take a few jobs and never ack them: simulates a process dying mid-work.
    for (int i = 0; i < 3; ++i) q->try_dequeue();
    print_stats("before crash", *q);
  }  // queue destroyed without acking => the leased jobs are "lost" with the process

  std::printf("\n== phase 2: restart, recover from WAL, run the worker pool ==\n");
  auto q = JobQueue::open(opts);
  auto ri = q->recovery_info();
  std::printf("recovered %llu jobs (%llu records replayed, %llu were mid-flight)\n",
              (unsigned long long)ri.jobs_recovered, (unsigned long long)ri.records_replayed,
              (unsigned long long)ri.running_requeued);

  q->set_type_rate_limit("email", /*per sec=*/50, /*burst=*/5);

  std::atomic<int> flaky_calls{0};
  WorkerPool pool(*q, 4);
  pool.register_handler("email", [](const Job&) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    return HandlerResult::ok();
  });
  pool.register_handler("flaky", [&](const Job& j) {
    // Fails the first two attempts of every flaky job.
    if (j.attempts < 3) return HandlerResult::retry("upstream timeout");
    ++flaky_calls;
    return HandlerResult::ok();
  });
  pool.register_handler("poison", [](const Job&) { return HandlerResult::fatal("cannot parse"); });
  pool.start();

  for (int i = 0; i < 100; ++i) {
    auto s = q->stats();
    if (s.pending_ready + s.pending_delayed + s.running == 0) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  pool.stop();
  print_stats("after run", *q);

  for (const auto& j : q->dead_letters()) {
    std::printf("dead-letter: id=%llu type=%s attempts=%d error=\"%s\"\n",
                (unsigned long long)j.id, j.type.c_str(), j.attempts, j.last_error.c_str());
  }
  std::string cmd = "rm -rf " + dir;
  (void)std::system(cmd.c_str());
  return 0;
}
