#pragma once
// Append-only write-ahead log (WAL).
//
// On-disk format: one record per line
//     <crc32 of body, 8 hex chars> '\t' <body> '\n'
// A record is valid only if it is newline-terminated and its CRC matches. A
// crash in the middle of a write leaves a torn final line; replay stops at the
// first invalid record and truncates the file there so later appends start
// from a clean boundary.

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <sys/types.h>
#include <string>
#include <thread>
#include <vector>

namespace jq {

enum class FsyncMode {
  Always,    // fsync after every record: no acknowledged write is ever lost
  Interval,  // background fsync every `fsync_interval_ms`: bounded loss window
  Never,     // rely on the OS page cache: fastest, loses data on power failure
};

struct ReplayStats {
  uint64_t records = 0;
  uint64_t bytes_valid = 0;
  bool truncated_tail = false;  // a torn / corrupt tail was discarded
};

class Wal {
 public:
  Wal(std::string path, FsyncMode mode, int64_t fsync_interval_ms = 50);
  ~Wal();
  Wal(const Wal&) = delete;
  Wal& operator=(const Wal&) = delete;

  // Replays every valid record through `apply` (in order), truncates any bad
  // tail, then opens the file for appending. Returns false on I/O error.
  bool open(const std::function<void(const std::string&)>& apply, ReplayStats* stats,
            std::string* error);

  // Appends one record (body must not contain '\n'). Durability per FsyncMode.
  // If a write fails part way, the partial record is cut off again so the log
  // always ends on a record boundary. If that cut (or an fsync) fails, the WAL
  // refuses all further appends rather than risk losing acknowledged records.
  bool append(const std::string& body, std::string* error);
  // Appends several records with a single write and a single fsync (group
  // commit): the cost of durability is paid once per batch, not per record.
  bool append_batch(const std::vector<std::string>& bodies, std::string* error);

  // Atomically replaces the log with `bodies` (write temp file, fsync, rename,
  // fsync directory). Used for compaction.
  bool rewrite(const std::vector<std::string>& bodies, std::string* error);

  uint64_t records_since_open_or_rewrite() const { return record_count_; }
  const std::string& path() const { return path_; }

 private:
  bool write_all(int fd, const char* data, size_t len, std::string* error);
  bool rollback_to(off_t offset);
  void sync_loop();

  std::string path_;
  FsyncMode mode_;
  int64_t interval_ms_;
  int fd_ = -1;
  uint64_t record_count_ = 0;
  bool failed_ = false;  // set when the log can no longer be trusted for appends

  std::mutex sync_mu_;
  std::condition_variable sync_cv_;
  bool stop_sync_ = false;
  std::atomic<bool> dirty_{false};
  std::thread sync_thread_;
};

// Hex helpers used to make arbitrary bytes safe for the line-based format.
std::string hex_encode(const std::string& s);
bool hex_decode(const std::string& hex, std::string* out);

}  // namespace jq
