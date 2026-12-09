#!/usr/bin/env bash
#
# Reproducible build + test driver for the StreamIngest feature.
# It (1) builds the LevelDB static library, (2) builds the SST builder
# helper, the crash helper and the test binary, then (3) runs the suite.
#
# Usage:  ./run_tests.sh [ROUNDS]
#         ROUNDS repeats the whole suite to shake out concurrency races
#         (default 1).

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
ROUNDS="${1:-1}"

echo "==> [1/3] Building LevelDB static library"
make -C "$ROOT" out-static/libleveldb.a

echo "==> [2/3] Building stream_ingest helper, crash helper and tests"
make -C "$HERE" clean all

echo "==> [3/3] Running test suite x${ROUNDS}"
fail=0
for round in $(seq 1 "$ROUNDS"); do
  if ! env \
      INGEST_HELPER="$HERE/leveldb_ingest_helper" \
      INGEST_CRASH_CHILD="$HERE/ingest_crash_child" \
      "$HERE/stream_ingest_test"; then
    echo "suite round ${round} FAILED"
    fail=1
  fi
done

if [ "$fail" -eq 0 ]; then
  echo "All stream_ingest tests passed (${ROUNDS} round(s))."
fi
exit "$fail"
