#pragma once

#include <cstdint>
#include <string>

namespace jq {

enum class JobState : uint8_t {
  Pending = 0,  // waiting (ready now, or delayed until run_at_ms)
  Running = 1,  // leased to a worker
  Done = 2,     // acknowledged; kept only as a tombstone for dedupe
  Dead = 3,     // retries exhausted or fatal failure (dead-letter)
};

inline const char* to_string(JobState s) {
  switch (s) {
    case JobState::Pending: return "pending";
    case JobState::Running: return "running";
    case JobState::Done: return "done";
    case JobState::Dead: return "dead";
  }
  return "?";
}

struct Job {
  uint64_t id = 0;
  uint64_t seq = 0;  // FIFO tie-breaker inside a priority level
  std::string type;
  std::string payload;
  std::string idempotency_key;  // empty => no dedupe
  int priority = 0;             // higher runs first
  int max_attempts = 5;
  int attempts = 0;  // number of times the job has been handed to a worker
  JobState state = JobState::Pending;
  int64_t created_ms = 0;
  int64_t run_at_ms = 0;         // earliest time the job may be dispatched
  int64_t lease_expires_ms = 0;  // only meaningful while Running
  std::string last_error;
};

}  // namespace jq
