#pragma once
// Time source abstraction. All persisted timestamps are wall-clock epoch
// milliseconds (steady clocks reset on reboot, so they cannot be stored).
// Tests inject a ManualClock so retry/lease/rate-limit logic is deterministic.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>

namespace jq {

using Clock = std::function<int64_t()>;

inline int64_t system_now_ms() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

inline Clock system_clock_fn() { return &system_now_ms; }

class ManualClock {
 public:
  explicit ManualClock(int64_t start_ms = 1'000'000) : now_(start_ms) {}
  void advance(int64_t ms) { now_.fetch_add(ms); }
  void set(int64_t ms) { now_.store(ms); }
  int64_t now() const { return now_.load(); }
  Clock as_clock() { return [this] { return now_.load(); }; }

 private:
  std::atomic<int64_t> now_;
};

}  // namespace jq
