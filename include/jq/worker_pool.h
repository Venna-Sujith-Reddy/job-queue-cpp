#pragma once
// Fixed-size pool of worker threads that pull jobs from a JobQueue, dispatch
// them to handlers registered per job type, and ack / nack based on the result.

#include <atomic>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "jq/queue.h"

namespace jq {

struct HandlerResult {
  enum class Kind { Success, Retry, Fatal } kind = Kind::Success;
  std::string message;

  static HandlerResult ok() { return {Kind::Success, ""}; }
  // Transient failure: retried with backoff until max_attempts.
  static HandlerResult retry(std::string m) { return {Kind::Retry, std::move(m)}; }
  // Permanent failure (bad input): straight to the dead-letter queue.
  static HandlerResult fatal(std::string m) { return {Kind::Fatal, std::move(m)}; }
};

using Handler = std::function<HandlerResult(const Job&)>;

class WorkerPool {
 public:
  WorkerPool(JobQueue& queue, size_t num_workers);
  ~WorkerPool();
  WorkerPool(const WorkerPool&) = delete;
  WorkerPool& operator=(const WorkerPool&) = delete;

  // Must be called before start().
  void register_handler(const std::string& type, Handler h);

  void start();
  // Stops taking new jobs, lets in-flight handlers finish, joins all threads.
  void stop();

  uint64_t processed() const { return processed_.load(); }

 private:
  void run();

  JobQueue& queue_;
  size_t num_workers_;
  std::unordered_map<std::string, Handler> handlers_;
  std::vector<std::thread> threads_;
  std::atomic<bool> stopping_{false};
  std::atomic<bool> started_{false};
  std::atomic<uint64_t> processed_{0};
};

}  // namespace jq
