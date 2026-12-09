#!/usr/bin/env bash
# Crash-recovery test: SIGKILL a writer at random moments and check that every
# enqueue the queue acknowledged is still there after restart.
set -euo pipefail
cd "$(dirname "$0")/.."

make -s build/crash_writer >/dev/null
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

ROUNDS=${1:-8}
for i in $(seq 1 "$ROUNDS"); do
  WAL="$TMP/q.wal"
  ./build/crash_writer write "$WAL" > "$TMP/acks.txt" &
  PID=$!
  # kill after a random 0.1 - 0.5 s
  sleep "0.$(( (RANDOM % 5) + 1 ))"
  kill -9 "$PID" 2>/dev/null || true
  wait "$PID" 2>/dev/null || true
  printf "round %d: " "$i"
  ./build/crash_writer verify "$WAL" < "$TMP/acks.txt"
  rm -f "$WAL"
done
echo "crash test passed: no acknowledged enqueue was lost in $ROUNDS SIGKILL rounds"
