// Crash helper for the StreamIngest test suite.
//
// Usage:
//   ingest_crash_child <db_dir> <helper_path> <fault_point> [count]
//
// Opens db_dir, seeds three ordinary sync writes, then runs a StreamIngest
// of "count" (default 5000) keys while the requested fault point is armed.
// Fault points call _exit() at a well-defined instant, simulating a hard
// process crash with no destructors and no rollback.  The parent test then
// reopens the database and asserts that either the whole load is present or
// none of it is, never a prefix.
//
// fault_point values match leveldb::IngestFaultPoint:
//   1 = after an SST was built (staging temp file exists, MANIFEST untouched)
//   2 = after renames (final .ldb exists, MANIFEST untouched)
//   3 = after MANIFEST sync (commit durable, crash before returning)

#include <stdio.h>
#include <stdlib.h>
#include <string>

#include "leveldb/db.h"
#include "leveldb/slice.h"
#include "leveldb/status.h"
#include "stream_ingest/include/stream_ingest/stream_ingest.h"
#include "stream_ingest/stream_ingest_internal.h"

int main(int argc, char** argv) {
  if (argc < 4 || argc > 5) {
    fprintf(stderr, "usage: %s <db_dir> <helper_path> <fault> [count]\n",
            argv[0]);
    return 2;
  }
  const std::string db_dir = argv[1];
  const std::string helper_path = argv[2];
  const int fault = atoi(argv[3]);
  const int count = (argc == 5) ? atoi(argv[4]) : 5000;

  leveldb::DB* db = NULL;
  leveldb::Options o;
  o.create_if_missing = true;
  leveldb::Status s = leveldb::DB::Open(o, db_dir, &db);
  if (!s.ok()) { fprintf(stderr, "open: %s\n", s.ToString().c_str()); return 3; }

  leveldb::WriteOptions wo;
  wo.sync = true;
  db->Put(wo, "seed/001", "seed-one");
  db->Put(wo, "seed/002", "seed-two");
  // An ordinary overwrite of a key the load also covers.
  db->Put(wo, "ingest/0000", "preload-old");

  leveldb::StreamIngest_SetFaultPoint(
      static_cast<leveldb::IngestFaultPoint>(fault));

  struct Ctx { int i; int limit; } ctx = {0, count};
  auto source = [&ctx](leveldb::Slice* k, leveldb::Slice* v, bool* done)
      -> leveldb::Status {
    if (ctx.i >= ctx.limit) { *done = true; return leveldb::Status::OK(); }
    static char kb[32], vb[32];
    const int kn = snprintf(kb, sizeof(kb), "ingest/%04d", ctx.i);
    const int vn = snprintf(vb, sizeof(vb), "bulk-value-%04d", ctx.i);
    *k = leveldb::Slice(kb, kn);
    *v = leveldb::Slice(vb, vn);
    ++ctx.i;
    return leveldb::Status::OK();
  };

  leveldb::StreamIngestOptions io;
  io.helper_path = helper_path;
  s = leveldb::StreamIngest(db, source, io);
  // For fault 3 the process is expected to be killed before returning; if we
  // reach here the fault did not fire, which is a test error.
  if (fault == 3) {
    fprintf(stderr, "fault point 3 did not fire\n");
    return 6;
  }
  if (!s.ok()) {
    fprintf(stderr, "ingest returned: %s\n", s.ToString().c_str());
  }
  delete db;
  return 0;
}
