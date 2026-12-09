#pragma once
// Exponential backoff with bounded jitter.
//   delay(attempt) = min(max_ms, base_ms * 2^(attempt-1))
//   jittered delay is drawn uniformly from [delay*(1-jitter), delay]
// Jitter de-synchronises retries so a burst of failures does not come back as
// a thundering herd.

#include <algorithm>
#include <cstdint>
#include <random>

namespace jq {

struct BackoffPolicy {
  int64_t base_ms = 500;
  int64_t max_ms = 60'000;
  double jitter = 0.2;  // 0 disables jitter (deterministic)

  int64_t nominal(int attempt) const {
    int shift = std::min(std::max(attempt - 1, 0), 30);
    int64_t d = base_ms;
    // Guard against overflow before shifting.
    if (d > (max_ms >> shift)) return max_ms;
    d <<= shift;
    return std::min(d, max_ms);
  }

  int64_t delay(int attempt, std::mt19937_64& rng) const {
    int64_t d = nominal(attempt);
    if (jitter <= 0.0) return d;
    double j = std::min(jitter, 1.0);
    int64_t lo = static_cast<int64_t>(static_cast<double>(d) * (1.0 - j));
    std::uniform_int_distribution<int64_t> dist(lo, d);
    return dist(rng);
  }
};

}  // namespace jq
