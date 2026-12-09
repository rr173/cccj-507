// Internal declarations shared between db_impl.cc and stream_ingest/.
// Not part of the public API.

#ifndef STORAGE_LEVELDB_STREAM_INGEST_STREAM_INGEST_INTERNAL_H_
#define STORAGE_LEVELDB_STREAM_INGEST_STREAM_INGEST_INTERNAL_H_

#include <stdint.h>
#include <string>
#include <vector>
#include "db/dbformat.h"
#include "leveldb/env.h"
#include "leveldb/status.h"

namespace leveldb {

class DBImpl;

// Description of one externally built SST ready to be committed.
struct IngestFile {
  uint64_t number;            // Final .ldb file number (allocated by DBImpl)
  uint64_t file_size;         // Exact size in bytes
  InternalKey smallest;       // Boundary keys, rewritten with the commit seq
  InternalKey largest;
  uint64_t num_entries;       // Number of user key/value pairs inside
};

// Remove stale "*.ingest-*.tmp" staging files left by a crashed previous
// incarnation.  Called once while DBImpl::Recover() holds the mutex and the
// database is otherwise unused.  Errors are ignored (best-effort cleanup).
void IngestCleanupStagingFiles(DBImpl* db);

// Test-only fault injection points, used by the crash helper.
//   kIngestFaultNone       no injection
//   kIngestFaultAfterBuild kill after the helper finished an SST (temp file
//                          exists, MANIFEST untouched)
//   kIngestFaultAfterRename kill after a temp file was renamed to its final
//                          .ldb name (file exists, MANIFEST untouched)
//   kIngestFaultAfterManifest kill after the MANIFEST record was synced but
//                          before the call returns (commit is durable)
enum IngestFaultPoint {
  kIngestFaultNone = 0,
  kIngestFaultAfterBuild = 1,
  kIngestFaultAfterRename = 2,
  kIngestFaultAfterManifest = 3
};
void StreamIngest_SetFaultPoint(IngestFaultPoint point);

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_STREAM_INGEST_STREAM_INGEST_INTERNAL_H_
