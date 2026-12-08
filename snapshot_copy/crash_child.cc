// Helper executable for HardCrashDuringConstructionIsAtomic.
//
// Usage:
//   crash_child <src_db> <dst_path> <kill_on_writable>
//
// It opens src_db (its own fresh process, hence a real LevelDB thread
// pool), takes a snapshot, installs an Env that hard-exits the process the
// Nth time a table/MANIFEST file is created, and starts CopySnapshot().
// kill_on_writable == 0 means "do not crash": perform a normal copy and
// exit 0 on success.
//
// A non-zero exit after a crash is expected by the parent test.

#include <stdlib.h>
#include <unistd.h>
#include <string>

#include "leveldb/db.h"
#include "leveldb/env.h"
#include "snapshot_copy/snapshot_copy.h"
#include "snapshot_copy/snapshot_copy_internal.h"

namespace leveldb {
namespace {

class CrashEnv : public EnvWrapper {
 public:
  CrashEnv(Env* base, int kill_on)
      : EnvWrapper(base), count_(0), kill_on_(kill_on) {}

  Status NewWritableFile(const std::string& f, WritableFile** r) override {
    ++count_;
    if (kill_on_ > 0 && count_ == kill_on_) {
      // Hard crash: no destructors, no staging cleanup, no rename.
      _exit(99);
    }
    return target()->NewWritableFile(f, r);
  }

 private:
  int count_;
  int kill_on_;
};

}  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  if (argc != 4) return 2;
  const std::string src = argv[1];
  const std::string dst = argv[2];
  const int kill_on = atoi(argv[3]);

  leveldb::DB* db = NULL;
  leveldb::Options o;
  o.create_if_missing = false;
  leveldb::Status s = leveldb::DB::Open(o, src, &db);
  if (!s.ok()) return 3;

  const leveldb::Snapshot* snap = db->GetSnapshot();

  leveldb::CrashEnv cenv(leveldb::Env::Default(), kill_on);
  if (kill_on > 0) leveldb::SnapshotCopy_SetTestEnvOverride(&cenv);

  s = leveldb::CopySnapshot(db, snap, dst);
  if (kill_on > 0) leveldb::SnapshotCopy_SetTestEnvOverride(NULL);
  if (!s.ok()) return 4;

  db->ReleaseSnapshot(snap);
  delete db;
  return 0;
}
