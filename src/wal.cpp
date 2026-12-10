#include "jq/wal.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <fstream>

#include "jq/crc32.h"

namespace jq {

namespace {

std::string errno_msg(const std::string& what) {
  return what + ": " + std::strerror(errno);
}

std::string frame(const std::string& body) {
  char crc[16];
  std::snprintf(crc, sizeof(crc), "%08x", crc32(body));
  std::string line;
  line.reserve(body.size() + 10);
  line.append(crc).push_back('\t');
  line.append(body).push_back('\n');
  return line;
}

std::string dir_of(const std::string& path) {
  auto pos = path.find_last_of('/');
  if (pos == std::string::npos) return ".";
  if (pos == 0) return "/";
  return path.substr(0, pos);
}

// fsync() on macOS only pushes data to the drive, not through the drive's
// write cache; F_FULLFSYNC is the call that actually guarantees durability
// there. On Linux fsync() already has the right semantics.
int durable_sync(int fd) {
#ifdef F_FULLFSYNC
  if (::fcntl(fd, F_FULLFSYNC) == 0) return 0;
#endif
  return ::fsync(fd);
}

void fsync_dir(const std::string& dir) {
  int dfd = ::open(dir.c_str(), O_RDONLY);
  if (dfd >= 0) {
    durable_sync(dfd);
    ::close(dfd);
  }
}

}  // namespace

std::string hex_encode(const std::string& s) {
  if (s.empty()) return "-";  // keeps fields non-empty so splitting is unambiguous
  static const char* digits = "0123456789abcdef";
  std::string out;
  out.reserve(s.size() * 2);
  for (unsigned char c : s) {
    out.push_back(digits[c >> 4]);
    out.push_back(digits[c & 0xF]);
  }
  return out;
}

bool hex_decode(const std::string& hex, std::string* out) {
  out->clear();
  if (hex == "-") return true;
  if (hex.size() % 2 != 0) return false;
  auto val = [](char c) -> int {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    return -1;
  };
  out->reserve(hex.size() / 2);
  for (size_t i = 0; i < hex.size(); i += 2) {
    int hi = val(hex[i]), lo = val(hex[i + 1]);
    if (hi < 0 || lo < 0) return false;
    out->push_back(static_cast<char>((hi << 4) | lo));
  }
  return true;
}

Wal::Wal(std::string path, FsyncMode mode, int64_t fsync_interval_ms)
    : path_(std::move(path)), mode_(mode), interval_ms_(fsync_interval_ms) {}

Wal::~Wal() {
  {
    std::lock_guard<std::mutex> lk(sync_mu_);
    stop_sync_ = true;
  }
  sync_cv_.notify_all();
  if (sync_thread_.joinable()) sync_thread_.join();
  if (fd_ >= 0) {
    if (mode_ != FsyncMode::Never) durable_sync(fd_);
    ::close(fd_);
  }
}

bool Wal::open(const std::function<void(const std::string&)>& apply, ReplayStats* stats,
               std::string* error) {
  ReplayStats local;
  uint64_t valid_bytes = 0;
  bool bad_tail = false;

  {
    std::ifstream in(path_, std::ios::binary);
    if (in) {
      std::string line;
      while (true) {
        if (!std::getline(in, line)) break;
        // getline strips '\n'; if we hit EOF without one, the record is torn.
        bool had_newline = !in.eof();
        if (!had_newline) {
          bad_tail = true;
          break;
        }
        if (line.size() < 10 || line[8] != '\t') {
          bad_tail = true;
          break;
        }
        std::string body = line.substr(9);
        char expect[16];
        std::snprintf(expect, sizeof(expect), "%08x", crc32(body));
        if (line.compare(0, 8, expect) != 0) {
          bad_tail = true;
          break;
        }
        apply(body);
        valid_bytes += line.size() + 1;
        ++local.records;
      }
    }
  }

  local.bytes_valid = valid_bytes;
  local.truncated_tail = bad_tail;

  if (bad_tail) {
    if (::truncate(path_.c_str(), static_cast<off_t>(valid_bytes)) != 0) {
      if (error) *error = errno_msg("truncate " + path_);
      return false;
    }
  }

  fd_ = ::open(path_.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
  if (fd_ < 0) {
    if (error) *error = errno_msg("open " + path_);
    return false;
  }
  record_count_ = local.records;
  if (stats) *stats = local;

  if (mode_ == FsyncMode::Interval) {
    sync_thread_ = std::thread([this] { sync_loop(); });
  }
  return true;
}

bool Wal::write_all(int fd, const char* data, size_t len, std::string* error) {
  while (len > 0) {
    ssize_t n = ::write(fd, data, len);
    if (n < 0) {
      if (errno == EINTR) continue;
      if (error) *error = errno_msg("write");
      return false;
    }
    data += n;
    len -= static_cast<size_t>(n);
  }
  return true;
}

bool Wal::append(const std::string& body, std::string* error) {
  return append_batch({body}, error);
}

bool Wal::rollback_to(off_t offset) {
  if (::ftruncate(fd_, offset) == 0) return true;
  failed_ = true;
  return false;
}

bool Wal::append_batch(const std::vector<std::string>& bodies, std::string* error) {
  if (failed_) {
    if (error) *error = "wal is unusable after an earlier I/O error that could not be rolled back";
    return false;
  }
  std::string buf;
  for (const auto& b : bodies) buf += frame(b);

  // Remember where this batch starts. If the write fails part way, the bytes
  // already written are a torn record; replay stops at a torn record, so any
  // later successful append would be hidden behind it and lost on restart.
  // Cutting the file back to `start` keeps the log ending on a record
  // boundary. Callers serialise appends, so the end of file is stable here.
  const off_t start = ::lseek(fd_, 0, SEEK_END);
  if (start < 0) {
    if (error) *error = errno_msg("lseek " + path_);
    return false;
  }
  if (!write_all(fd_, buf.data(), buf.size(), error)) {
    if (!rollback_to(start) && error) *error += "; rollback failed, wal disabled";
    return false;
  }
  switch (mode_) {
    case FsyncMode::Always:
      if (durable_sync(fd_) != 0) {
        if (error) *error = errno_msg("fsync");
        // The caller is told this batch failed, so it must not come back on
        // replay. After a failed fsync the kernel may already have dropped
        // the dirty pages, so the log can no longer be trusted for new writes.
        rollback_to(start);
        failed_ = true;
        return false;
      }
      break;
    case FsyncMode::Interval:
      dirty_.store(true, std::memory_order_release);
      break;
    case FsyncMode::Never:
      break;
  }
  record_count_ += bodies.size();
  return true;
}

void Wal::sync_loop() {
  std::unique_lock<std::mutex> lk(sync_mu_);
  while (!stop_sync_) {
    sync_cv_.wait_for(lk, std::chrono::milliseconds(interval_ms_));
    if (dirty_.exchange(false, std::memory_order_acq_rel) && fd_ >= 0) {
      durable_sync(fd_);
    }
  }
}

bool Wal::rewrite(const std::vector<std::string>& bodies, std::string* error) {
  std::string tmp = path_ + ".tmp";
  int tfd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (tfd < 0) {
    if (error) *error = errno_msg("open " + tmp);
    return false;
  }
  for (const auto& b : bodies) {
    std::string line = frame(b);
    if (!write_all(tfd, line.data(), line.size(), error)) {
      ::close(tfd);
      ::unlink(tmp.c_str());
      return false;
    }
  }
  if (mode_ != FsyncMode::Never && durable_sync(tfd) != 0) {
    if (error) *error = errno_msg("fsync " + tmp);
    ::close(tfd);
    ::unlink(tmp.c_str());
    return false;
  }
  ::close(tfd);
  if (::rename(tmp.c_str(), path_.c_str()) != 0) {
    if (error) *error = errno_msg("rename " + tmp);
    ::unlink(tmp.c_str());
    return false;
  }
  fsync_dir(dir_of(path_));

  // Re-open the append handle onto the new inode.
  int nfd = ::open(path_.c_str(), O_WRONLY | O_APPEND, 0644);
  if (nfd < 0) {
    if (error) *error = errno_msg("reopen " + path_);
    return false;
  }
  {
    // Serialise with the background syncer so it never fsyncs a closed fd.
    std::lock_guard<std::mutex> lk(sync_mu_);
    int old = fd_;
    fd_ = nfd;
    if (old >= 0) ::close(old);
  }
  record_count_ = bodies.size();
  return true;
}

}  // namespace jq
