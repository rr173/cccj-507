// Internal data exchanged between db_impl.cc and snapshot_copy.cc.
// Not part of the public API.

#ifndef STORAGE_LEVELDB_SNAPSHOT_COPY_INTERNAL_H_
#define STORAGE_LEVELDB_SNAPSHOT_COPY_INTERNAL_H_

#include <stdint.h>
#include <string>
#include <vector>
#include "db/dbformat.h"
#include "leveldb/env.h"

namespace leveldb {

// One SST file of the version captured for a snapshot copy.  The
// FileMetaData fields are copied by value (the source Version keeps
// ownership of its own metadata objects).  Whether a file holds entries
// newer than the snapshot is decided by an exact per-entry scan during
// the copy, not from the boundary keys stored here.
struct SnapshotCopyFile {
  int level;
  uint64_t number;
  uint64_t file_size;
  InternalKey smallest;
  InternalKey largest;
};

// Test-only fault injection.  When set, CopySnapshot() routes every Env
// operation through this wrapper instead of the DB's own Env.  Tests
// install an EnvWrapper that fails selected operations to simulate crashes
// at well-defined construction stages.  Reset to NULL after each test.
void SnapshotCopy_SetTestEnvOverride(Env* env);

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_SNAPSHOT_COPY_INTERNAL_H_
