// Used by tests/crash_test.sh. Enqueues jobs against a WAL with fsync=always
// and prints the id of each job *after* enqueue() returned Ok (i.e. after the
// queue promised durability). The harness SIGKILLs this process at a random
// moment, then verifies every printed id is recovered.
//
//   crash_writer write <wal>    -> prints "ACK <id>" lines forever
//   crash_writer verify <wal>   -> reads ids from stdin, checks each is pending

#include <cstdio>
#include <cstring>
#include <iostream>
#include <set>

#include "jq/queue.h"

using namespace jq;

int main(int argc, char** argv) {
  if (argc < 3) return 2;
  QueueOptions o;
  o.wal_path = argv[2];
  o.fsync = FsyncMode::Always;
  o.compact_min_records = 1ull << 60;
  std::string err;
  auto q = JobQueue::open(o, &err);
  if (!q) {
    std::fprintf(stderr, "open failed: %s\n", err.c_str());
    return 2;
  }

  if (std::strcmp(argv[1], "write") == 0) {
    setvbuf(stdout, nullptr, _IOLBF, 0);
    for (int i = 0;; ++i) {
      EnqueueRequest r;
      r.type = "crash";
      r.payload = "payload-" + std::to_string(i);
      auto res = q->enqueue(r);
      if (res.status != Status::Ok) return 3;
      std::printf("ACK %llu\n", static_cast<unsigned long long>(res.id));
    }
  }

  // verify
  std::set<uint64_t> acked;
  std::string tag;
  unsigned long long id;
  while (std::cin >> tag >> id) {
    if (tag == "ACK") acked.insert(id);
  }
  std::set<uint64_t> present;
  while (auto j = q->try_dequeue()) present.insert(j->id);
  size_t lost = 0;
  for (uint64_t a : acked) {
    if (!present.count(a)) ++lost;
  }
  std::printf("acked=%zu recovered=%zu lost=%zu torn_tail_discarded=%s\n", acked.size(),
              present.size(), lost, q->recovery_info().truncated_tail ? "yes" : "no");
  return lost == 0 ? 0 : 1;
}
