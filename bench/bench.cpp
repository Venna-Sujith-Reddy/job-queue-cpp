// Micro-benchmarks. Numbers are machine-specific; the point is the *relative*
// cost of durability settings and how throughput behaves under contention.

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <vector>

#include "jq/queue.h"

using namespace jq;
using SteadyClock = std::chrono::steady_clock;

static double secs_since(SteadyClock::time_point t0) {
  return std::chrono::duration<double>(SteadyClock::now() - t0).count();
}

static std::string make_tmp() {
  char tmpl[] = "/tmp/jq_bench_XXXXXX";
  return mkdtemp(tmpl);
}

static EnqueueRequest req(int i) {
  EnqueueRequest r;
  r.type = "bench";
  r.payload = "payload-" + std::to_string(i) + std::string(100, 'x');  // ~110 byte payload
  return r;
}

static void bench_enqueue(const char* label, FsyncMode mode, int n) {
  std::string dir = make_tmp();
  QueueOptions o;
  o.wal_path = dir + "/q.wal";
  o.fsync = mode;
  o.compact_min_records = 1ull << 60;
  auto q = JobQueue::open(o);
  auto t0 = SteadyClock::now();
  for (int i = 0; i < n; ++i) q->enqueue(req(i));
  double s = secs_since(t0);
  std::printf("  enqueue  %-22s n=%-7d %10.0f jobs/s   (%.1f us/job)\n", label, n, n / s,
              s / n * 1e6);
  q.reset();
  std::string cmd = "rm -rf " + dir;
  (void)std::system(cmd.c_str());
}

static void bench_enqueue_batched(int batch, int n) {
  std::string dir = make_tmp();
  QueueOptions o;
  o.wal_path = dir + "/q.wal";
  o.fsync = FsyncMode::Always;
  o.compact_min_records = 1ull << 60;
  auto q = JobQueue::open(o);
  auto t0 = SteadyClock::now();
  for (int i = 0; i < n; i += batch) {
    std::vector<EnqueueRequest> reqs;
    for (int k = 0; k < batch && i + k < n; ++k) reqs.push_back(req(i + k));
    q->enqueue_batch(reqs);
  }
  double s = secs_since(t0);
  std::printf("  enqueue  fsync=always batch=%-5d n=%-7d %10.0f jobs/s   (%.1f us/job)\n", batch, n,
              n / s, s / n * 1e6);
  q.reset();
  std::string cmd = "rm -rf " + dir;
  (void)std::system(cmd.c_str());
}

static void bench_dispatch(int consumers, int n) {
  QueueOptions o;  // in-memory: isolates queue-structure + lock contention cost
  auto q = JobQueue::open(o);
  for (int i = 0; i < n; ++i) q->enqueue(req(i));
  std::atomic<int> done{0};
  auto t0 = SteadyClock::now();
  std::vector<std::thread> ts;
  for (int c = 0; c < consumers; ++c) {
    ts.emplace_back([&] {
      while (done.load() < n) {
        auto j = q->try_dequeue();
        if (!j) continue;
        q->ack(j->id, j->attempts);
        ++done;
      }
    });
  }
  for (auto& t : ts) t.join();
  double s = secs_since(t0);
  std::printf("  dispatch+ack in-memory consumers=%-2d n=%-7d %10.0f jobs/s\n", consumers, n,
              n / s);
}

static void bench_recovery(int n) {
  std::string dir = make_tmp();
  QueueOptions o;
  o.wal_path = dir + "/q.wal";
  o.fsync = FsyncMode::Never;
  o.compact_min_records = 1ull << 60;
  {
    auto q = JobQueue::open(o);
    for (int i = 0; i < n; ++i) q->enqueue(req(i));
  }
  auto t0 = SteadyClock::now();
  auto q = JobQueue::open(o);
  double s = secs_since(t0);
  std::printf("  recovery of %d pending jobs from WAL: %.0f ms (%llu records replayed)\n", n,
              s * 1000, static_cast<unsigned long long>(q->recovery_info().records_replayed));
  q.reset();
  std::string cmd = "rm -rf " + dir;
  (void)std::system(cmd.c_str());
}

static void bench_latency(int n) {
  // End-to-end enqueue -> handler-start latency with an idle worker pool.
  QueueOptions o;
  auto q = JobQueue::open(o);
  std::vector<double> lat;
  lat.reserve(n);
  for (int i = 0; i < n; ++i) {
    auto t0 = SteadyClock::now();
    std::thread consumer([&] {
      auto j = q->dequeue_wait(1000);
      if (j) {
        lat.push_back(std::chrono::duration<double, std::micro>(SteadyClock::now() - t0).count());
        q->ack(j->id, j->attempts);
      }
    });
    std::this_thread::sleep_for(std::chrono::microseconds(200));  // let it block
    t0 = SteadyClock::now();
    q->enqueue(req(i));
    consumer.join();
  }
  std::sort(lat.begin(), lat.end());
  auto pct = [&](double p) { return lat[static_cast<size_t>(p * (lat.size() - 1))]; };
  std::printf("  wake-up latency (blocked consumer, enqueue -> dispatch): p50=%.0f us p99=%.0f us\n",
              pct(0.5), pct(0.99));
}

int main() {
  std::printf("job-queue benchmarks (%u hardware threads)\n", std::thread::hardware_concurrency());
  std::printf("\n[durability cost: single producer, ~110B payload]\n");
  bench_enqueue("fsync=never", FsyncMode::Never, 200000);
  bench_enqueue("fsync=interval(50ms)", FsyncMode::Interval, 200000);
  bench_enqueue("fsync=always", FsyncMode::Always, 300);
  for (int b : {10, 100, 1000}) bench_enqueue_batched(b, 20000);

  std::printf("\n[dispatch + ack throughput, no disk]\n");
  for (int c : {1, 2, 4, 8}) bench_dispatch(c, 200000);

  std::printf("\n[recovery]\n");
  bench_recovery(100000);

  std::printf("\n[latency]\n");
  bench_latency(500);
  return 0;
}
