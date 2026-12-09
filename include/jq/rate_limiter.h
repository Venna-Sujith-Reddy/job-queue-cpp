#pragma once
// Token bucket rate limiter driven by an explicit timestamp (no internal clock),
// so behaviour is deterministic under test. Not internally synchronised; the
// queue guards it with its own mutex.

#include <algorithm>
#include <cmath>
#include <cstdint>

namespace jq {

class TokenBucket {
 public:
  // rate_per_sec <= 0 means "unlimited".
  TokenBucket(double rate_per_sec = 0.0, double burst = 1.0)
      : rate_(rate_per_sec), burst_(std::max(1.0, burst)), tokens_(std::max(1.0, burst)) {}

  bool unlimited() const { return rate_ <= 0.0; }

  // True if at least one token is available at `now_ms` (does not consume).
  bool available(int64_t now_ms) {
    if (unlimited()) return true;
    refill(now_ms);
    return tokens_ >= 1.0;
  }

  bool try_acquire(int64_t now_ms) {
    if (unlimited()) return true;
    refill(now_ms);
    if (tokens_ < 1.0) return false;
    tokens_ -= 1.0;
    return true;
  }

  // Milliseconds until the next token is available (0 if one is available now).
  int64_t ms_until_token(int64_t now_ms) {
    if (unlimited()) return 0;
    refill(now_ms);
    if (tokens_ >= 1.0) return 0;
    return static_cast<int64_t>(std::ceil((1.0 - tokens_) / rate_ * 1000.0));
  }

 private:
  void refill(int64_t now_ms) {
    if (!started_) {
      last_ms_ = now_ms;
      started_ = true;
      return;
    }
    if (now_ms <= last_ms_) return;  // clock stood still or went backwards
    double elapsed_s = static_cast<double>(now_ms - last_ms_) / 1000.0;
    tokens_ = std::min(burst_, tokens_ + elapsed_s * rate_);
    last_ms_ = now_ms;
  }

  double rate_;
  double burst_;
  double tokens_;
  int64_t last_ms_ = 0;
  bool started_ = false;
};

}  // namespace jq
