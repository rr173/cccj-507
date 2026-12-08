#!/usr/bin/env bash
#
# Reproducible build + test driver for the CopySnapshot() feature.
#
# It (1) builds the LevelDB static library in the repository root,
# (2) compiles snapshot_copy into it, and (3) builds and runs the test
# suite.  Safe to run repeatedly; all artifacts are regenerated.
#
# Usage:  ./run_tests.sh
#
# Environment:
#   LEVELDB_TESTS=<substring>   run only matching tests (see testharness.h)
#   CXX=<compiler>              override the C++ compiler (default g++)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "${HERE}/.." && pwd)"
CXX="${CXX:-g++}"

# Common flags, kept in sync with the repository's build_detect_platform
# output on Linux.
COMMON_FLAGS=(
  -I"${ROOT}" -I"${ROOT}/include" -std=c++0x -fno-builtin-memcmp -pthread
  -DOS_LINUX -DLEVELDB_PLATFORM_POSIX -DLEVELDB_ATOMIC_PRESENT
)
OPT_FLAGS=(-O2 -DNDEBUG)

echo "==> [1/4] Building libleveldb.a"
make -C "${ROOT}" out-static/libleveldb.a

echo "==> [2/4] Compiling snapshot_copy feature"
mkdir -p "${ROOT}/out-static/snapshot_copy"
"${CXX}" "${COMMON_FLAGS[@]}" "${OPT_FLAGS[@]}" \
  -c "${ROOT}/snapshot_copy/snapshot_copy.cc" \
  -o "${ROOT}/out-static/snapshot_copy/snapshot_copy.o"
ar r "${ROOT}/out-static/libleveldb.a" \
  "${ROOT}/out-static/snapshot_copy/snapshot_copy.o" >/dev/null

echo "==> [3/4] Building test binary and crash helper"
"${CXX}" "${COMMON_FLAGS[@]}" -O2 -g \
  "${ROOT}/snapshot_copy/snapshot_copy_test.cc" \
  "${ROOT}/out-static/libleveldb.a" \
  "${ROOT}/out-static/util/testharness.o" \
  -lpthread -o "${HERE}/snapshot_copy_test"
"${CXX}" "${COMMON_FLAGS[@]}" -O2 -g \
  "${ROOT}/snapshot_copy/crash_child.cc" \
  "${ROOT}/out-static/libleveldb.a" \
  -lpthread -o "${HERE}/crash_child"

echo "==> [4/4] Running tests"
cd "${HERE}"
SNAPCOPY_HELPER="${HERE}/crash_child" ./snapshot_copy_test

echo
echo "All snapshot-copy tests passed."
