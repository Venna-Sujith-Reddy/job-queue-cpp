#include "jq/worker_pool.h"

#include <exception>

namespace jq {

WorkerPool::WorkerPool(JobQueue& queue, size_t num_workers)
    : queue_(queue), num_workers_(num_workers == 0 ? 1 : num_workers) {}

WorkerPool::~WorkerPool() { stop(); }

void WorkerPool::register_handler(const std::string& type, Handler h) {
  handlers_[type] = std::move(h);
}

void WorkerPool::start() {
  if (started_.exchange(true)) return;
  stopping_ = false;
  for (size_t i = 0; i < num_workers_; ++i) {
    threads_.emplace_back([this] { run(); });
  }
}

void WorkerPool::stop() {
  if (!started_.load()) return;
  stopping_ = true;
  for (auto& t : threads_) {
    if (t.joinable()) t.join();
  }
  threads_.clear();
  started_ = false;
}

void WorkerPool::run() {
  while (!stopping_.load()) {
    auto job = queue_.dequeue_wait(50);
    if (!job) continue;

    HandlerResult result;
    auto it = handlers_.find(job->type);
    if (it == handlers_.end()) {
      result = HandlerResult::fatal("no handler registered for type '" + job->type + "'");
    } else {
      try {
        result = it->second(*job);
      } catch (const std::exception& e) {
        result = HandlerResult::retry(std::string("exception: ") + e.what());
      } catch (...) {
        result = HandlerResult::retry("unknown exception");
      }
    }

    switch (result.kind) {
      case HandlerResult::Kind::Success:
        queue_.ack(job->id, job->attempts);
        break;
      case HandlerResult::Kind::Retry:
        queue_.nack(job->id, job->attempts, result.message, /*retryable=*/true);
        break;
      case HandlerResult::Kind::Fatal:
        queue_.nack(job->id, job->attempts, result.message, /*retryable=*/false);
        break;
    }
    processed_.fetch_add(1);
  }
}

}  // namespace jq
