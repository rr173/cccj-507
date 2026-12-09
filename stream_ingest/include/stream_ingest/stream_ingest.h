// Stream-based atomic bulk load into an open LevelDB database.
//
// This module loads a finite, externally generated key/value stream into a
// database that keeps serving ordinary reads, writes and background
// compaction while the stream is being received.  It is designed for the
// gateway recovery case where the controller sends a complete calibration
// parameter set and the process must not hold the whole set in memory.
//
// Why not a WriteBatch?
// ---------------------
// A WriteBatch buffers every key and value, so loading tens of thousands of
// multi-kilobyte parameters would grow the resident set by the full input
// size and also pin a single WAL record of the same size.  StreamIngest
// instead pipes the stream to a helper process that incrementally builds
// ordinary LevelDB SST files (each TableBuilder flushes data blocks to disk
// as they fill), and then installs those files with a single MANIFEST
// version edit.  Neither the caller, the database process nor the helper
// ever holds more than one record plus a handful of buffered blocks.
//
// Atomicity and ordering
// ----------------------
// The input keys are committed as one indivisible change:
//
//   * An input error or a key-order violation aborts the whole load before
//     anything is installed; no received prefix becomes visible.
//   * At commit time one sequence number S is assigned to every input key.
//     Ordinary sync writes that completed before the commit keep their
//     smaller sequence numbers and are therefore overwritten by the load
//     ("装载前已经完成的覆盖让位于本次装载").  Writes, point deletes and range
//     deletes that complete after the commit get larger sequence numbers and
//     take effect normally.
//   * Snapshots taken before the commit keep their old view forever;
//     snapshots taken after it see the complete load.  Point lookups and
//     forward/backward iteration observe the same state.
//   * Keys absent from the input are completely untouched.
//
// Crash behaviour
// ---------------
// The built SST files are fsynced (and the database directory fsynced after
// the final rename) before the MANIFEST record is written and fsynced.  A
// crash before that MANIFEST sync leaves only unreferenced files, which are
// never read and are swept on the next open; the database keeps every
// previously confirmed sync commit.  A crash at or after the MANIFEST sync
// may either expose the whole load or none of it — never a prefix.  A torn
// WAL tail or data-page tail from the crash is discarded by LevelDB's
// record checksums as usual, and the reopened database remains fully
// readable, writable and compactable.
//
// Memory
// ------
// The helper process does the streaming build; its peak RSS is a few MiB
// (process image plus a bounded number of SST data blocks), independent of
// the stream length.  The database process itself retains no per-record
// state.  See README.md for the measured 65536 x 2 KiB / <=64 MiB test.
//
// Limitations
// -----------
// - Linux only (the helper process is launched with fork/exec and pipes).
// - The database must use the default leveldb.BytewiseComparator, matching
//   the wire contract that keys are ordered by raw byte order.

#ifndef STORAGE_LEVELDB_STREAM_INGEST_STREAM_INGEST_H_
#define STORAGE_LEVELDB_STREAM_INGEST_STREAM_INGEST_H_

#include <functional>
#include <string>
#include "leveldb/db.h"
#include "leveldb/slice.h"
#include "leveldb/status.h"

namespace leveldb {

struct StreamIngestOptions {
  // Path to the SST builder helper executable.  Empty means look up
  // "leveldb_ingest_helper" next to /proc/self/exe, then in PATH.
  std::string helper_path;

  // Rotate to a new output SST after the current one reaches roughly this
  // many bytes.  All outputs are still committed atomically together.
  // Defaults to 4 MiB, which keeps the number of level-0 files below the
  // write-stall threshold for the required 128 MiB load.
  size_t target_file_size = 4u << 20;

  // fsync files and the containing directory so the commit survives a power
  // failure (as opposed to only a process crash).  Defaults to true.
  bool sync = true;
};

// Producer callback.  Called repeatedly; each invocation must fill exactly
// one next (key, value) pair in byte-wise increasing key order.  Returning
// false signals the end of the finite stream.  Returning a non-OK status
// aborts the load with that status and no partial effect.
//
// Keys must be non-empty and strictly increasing under the default byte
// order; values may contain arbitrary bytes and may be empty.  The pair is
// consumed before the next invocation, so the producer only needs storage
// for the current record (the required constant-memory behaviour).
typedef std::function<Status(Slice* key, Slice* value, bool* done)>
    StreamIngestSource;

// Load the finite key/value stream produced by "source" into "db" as one
// atomic, durable commit.
//
// On success every input key is visible with its input value, every other
// database key is unchanged, and the result survives process restart.
// On failure the database is left exactly as it was before the call; any
// staging data is removed.  Safe to call concurrently with ordinary DB
// operations from other threads (ordinary sync writes keep completing while
// the stream is being produced).
Status StreamIngest(DB* db,
                    const StreamIngestSource& source,
                    const StreamIngestOptions& options = StreamIngestOptions());

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_STREAM_INGEST_STREAM_INGEST_H_
