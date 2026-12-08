// Snapshot-based physical copy of an open LevelDB database.
//
// This module materializes a read snapshot into a brand new, independently
// openable, writable LevelDB database directory on the same Linux file
// system, without logically duplicating the bulk of the data.
//
// Implementation outline
// -----------------------
// SST files are immutable.  A snapshot is fully described by:
//   1. the set of SST files (and their levels) visible at the snapshot's
//      sequence number, and
//   2. that sequence number.
// The copy therefore consists of hard links (link(2)) to the source SST
// files plus a freshly written MANIFEST/CURRENT pair that references
// exactly that file set.  Hard links share inodes, so a 128 MiB source
// database costs only directory entries in extra blocks, which keeps the
// operation inside a few MiB of free space.
//
// Files whose key ranges straddle the snapshot sequence (possible when a
// memtable was flushed after GetSnapshot()) cannot be linked as-is: they
// contain entries newer than the snapshot.  Such "spanning" files are
// rewritten once, keeping only entries with sequence <= snapshot sequence;
// everything else is hard-linked.
//
// The target directory is built under a unique temporary name in the
// target's parent directory and published with a single rename(2), so a
// crash at any point leaves either no target path or a complete, openable
// copy.  No WAL is copied: the snapshot state is fully represented by the
// SST files and MANIFEST, so a partially written source WAL can never leak
// into the copy.
//
// Thread safety / liveness
// ------------------------
// Source writers, other snapshot readers and background compactions keep
// running.  Live snapshots pin every SST file their view needs (see
// VersionSet::AddLiveFiles / DBImpl::DeleteObsoleteFiles), so files that
// the copy links cannot be unlinked underneath us.  The mutex is held only
// over short metadata capture sections; the blocking flush and all file IO
// happen without the mutex.
//
// Limitations
// -----------
// - Source and target must reside on the same Linux file system
//   (hard links cannot cross mount points; EXDEV is reported).
// - The default leveldb.BytewiseComparator is required.
// - The supplied snapshot must still be live (not yet released).

#ifndef STORAGE_LEVELDB_SNAPSHOT_COPY_H_
#define STORAGE_LEVELDB_SNAPSHOT_COPY_H_

#include <string>
#include "leveldb/db.h"
#include "leveldb/status.h"

namespace leveldb {

struct SnapshotCopyOptions {
  // If true, fsync every created file, the containing directories and the
  // parent directory before publishing, and fsync the parent directory
  // again after the final rename so the copy survives a power failure.
  // Defaults to true.
  bool sync = true;
};

// Creates "target_path" as an independent LevelDB database whose contents
// equal the state of "db" visible through "snapshot".
//
// On success, target_path did not exist on entry and can immediately be
// opened with leveldb::DB::Open() (create_if_missing=false) and used
// independently of the source: either side may be compacted, closed or
// removed without affecting the other's data.
//
// On failure, target_path is left untouched if it already existed; if the
// failure happened during construction, only a temporary directory (named
// ".<basename>.snapcopy.<pid>.<n>.tmp" next to the target) may remain, and
// the function removes it before returning.
//
// REQUIRES: "snapshot" was obtained from db->GetSnapshot() and has not
// been released.
// REQUIRES: db was opened with the default BytewiseComparator.
Status CopySnapshot(DB* db,
                    const Snapshot* snapshot,
                    const std::string& target_path,
                    const SnapshotCopyOptions& options = SnapshotCopyOptions());

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_SNAPSHOT_COPY_H_
