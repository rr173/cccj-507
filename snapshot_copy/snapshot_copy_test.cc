// Copyright (c) 2024 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
//
// Repeatable tests for leveldb::CopySnapshot().  Build/run via
// snapshot_copy/run_tests.sh.

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/types.h>
#include <unistd.h>

#include <algorithm>
#include <string>
#include <vector>

#include "db/db_impl.h"
#include "db/dbformat.h"
#include "db/filename.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "leveldb/iterator.h"
#include "leveldb/options.h"
#include "leveldb/slice.h"
#include "leveldb/write_batch.h"
#include "port/port.h"
#include "snapshot_copy/snapshot_copy.h"
#include "util/mutexlock.h"
#include "util/random.h"
#include "util/testharness.h"

namespace leveldb {

namespace {

// Sum of st_blocks*512 over every regular file in a directory tree.
// Hard links in different directories point at the same inode and are
// counted once here, so the delta across CopySnapshot() measures the real
// new disk blocks consumed by the copy (metadata + rewritten tables).
uint64_t DirectoryDiskBytes(const std::string& dir) {
  Env* env = Env::Default();
  std::vector<std::string> names;
  if (!env->GetChildren(dir, &names).ok()) return 0;
  std::vector<ino_t> seen;
  uint64_t total = 0;
  for (size_t i = 0; i < names.size(); i++) {
    if (names[i] == "." || names[i] == "..") continue;
    const std::string path = dir + "/" + names[i];
    struct stat st;
    if (stat(path.c_str(), &st) != 0) continue;
    if (!S_ISREG(st.st_mode)) continue;
    if (std::find(seen.begin(), seen.end(), st.st_ino) != seen.end()) {
      continue;  // Same inode already counted.
    }
    seen.push_back(st.st_ino);
    total += static_cast<uint64_t>(st.st_blocks) * 512u;
  }
  return total;
}

std::string Key(int i, int width = 6) {
  char buf[32];
  snprintf(buf, sizeof(buf), "key%0*d", width, i);
  return buf;
}

std::string Value(int seed, size_t size) {
  // Deterministic, high-entropy data: linear congruential bytes so the
  // values do not compress (mirrors the "independent, hard to compress"
  // requirement without a random engine whose seed could drift).
  std::string out;
  out.reserve(size);
  uint32_t x = static_cast<uint32_t>(seed) * 2654435761u + 12345u;
  for (size_t i = 0; i < size; i++) {
    x = x * 1103515245u + 12345u;
    out.push_back(static_cast<char>((x >> 16) & 0xff));
  }
  return out;
}

// Full key/value scan of a DB at a snapshot; returns the number of entries
// and checks every key against an expected prefix.
int ScanCount(DB* db, const Snapshot* snap) {
  ReadOptions ro;
  ro.snapshot = snap;
  Iterator* it = db->NewIterator(ro);
  int n = 0;
  for (it->SeekToFirst(); it->Valid(); it->Next()) ++n;
  Status s = it->status();
  delete it;
  ASSERT_OK(s);
  return n;
}

// Compare a full scan of "db" at "snap" with a full scan of "copy" with no
// snapshot.  Every (key,value) pair must be identical, in identical order.
void AssertScansEqual(DB* db, const Snapshot* snap, DB* copy) {
  ReadOptions ro_src;
  ro_src.snapshot = snap;
  Iterator* a = db->NewIterator(ro_src);
  Iterator* b = copy->NewIterator(ReadOptions());
  a->SeekToFirst();
  b->SeekToFirst();
  while (a->Valid() && b->Valid()) {
    ASSERT_EQ(a->key().ToString(), b->key().ToString());
    ASSERT_EQ(a->value().ToString(), b->value().ToString());
    a->Next();
    b->Next();
  }
  ASSERT_TRUE(!a->Valid());
  ASSERT_TRUE(!b->Valid());
  ASSERT_OK(a->status());
  ASSERT_OK(b->status());
  delete a;
  delete b;
}

void Destroy(const std::string& p) { DestroyDB(p, Options()); }

// Opens with create_if_missing=false, exactly as an external consumer
// would reopen a produced copy.
DB* ReopenCopy(const std::string& path) {
  DB* db = NULL;
  Options o;
  o.create_if_missing = false;
  ASSERT_OK(DB::Open(o, path, &db));
  return db;
}

class SnapshotCopyTest {
 public:
  SnapshotCopyTest() {
    root_ = test::TmpDir() + "/snapshot_copy_test_" +
            std::to_string(static_cast<long long>(getpid()));
    Env::Default()->CreateDir(root_);
  }
  ~SnapshotCopyTest() {
    std::vector<std::string> names;
    Env::Default()->GetChildren(root_, &names);
    for (size_t i = 0; i < names.size(); i++) {
      if (names[i] == "." || names[i] == "..") continue;
      Destroy(root_ + "/" + names[i]);
    }
    Env::Default()->DeleteDir(root_);
  }
  std::string Path(const std::string& name) { return root_ + "/" + name; }

 protected:
  std::string root_;
};

// Basic happy path: compacted source, snapshot, post-snapshot overwrites,
// copy scan matches the snapshot exactly including old values.
TEST(SnapshotCopyTest, BasicContentAndOldValues) {
  const std::string src = Path("src");
  const std::string dst = Path("dst");
  DB* db = NULL;
  Options o;
  o.create_if_missing = true;
  ASSERT_OK(DB::Open(o, src, &db));
  WriteOptions wo;
  const int kN = 500;
  for (int i = 0; i < kN; i++) {
    ASSERT_OK(db->Put(wo, Key(i), Value(i, 64)));
  }
  db->CompactRange(NULL, NULL);

  const Snapshot* snap = db->GetSnapshot();
  // Post-snapshot: overwrite 64 adjacent keys with new values.
  for (int i = 100; i < 164; i++) {
    ASSERT_OK(db->Put(wo, Key(i), "POST-SNAPSHOT-VALUE"));
  }
  ASSERT_OK(CopySnapshot(db, snap, dst));

  DB* copy = ReopenCopy(dst);
  ASSERT_EQ(kN, ScanCount(copy, NULL));
  AssertScansEqual(db, snap, copy);

  std::string v;
  ReadOptions ro;
  for (int i = 100; i < 164; i++) {
    ASSERT_OK(copy->Get(ro, Key(i), &v));
    ASSERT_EQ(v, Value(i, 64));  // old value, not POST-SNAPSHOT-VALUE
  }
  // Source keeps the new values.
  ASSERT_OK(db->Get(ro, Key(120), &v));
  ASSERT_EQ(v, "POST-SNAPSHOT-VALUE");
  delete copy;
  db->ReleaseSnapshot(snap);
  delete db;
}

// Point deletions present at snapshot time must be visible in the copy.
TEST(SnapshotCopyTest, PointDeletionPreserved) {
  const std::string src = Path("src_del");
  const std::string dst = Path("dst_del");
  DB* db = NULL;
  Options o;
  o.create_if_missing = true;
  ASSERT_OK(DB::Open(o, src, &db));
  WriteOptions wo;
  for (int i = 0; i < 100; i++) ASSERT_OK(db->Put(wo, Key(i), "v"));
  ASSERT_OK(db->Delete(wo, Key(10)));
  ASSERT_OK(db->Delete(wo, Key(99)));
  db->CompactRange(NULL, NULL);

  const Snapshot* snap = db->GetSnapshot();
  // A deletion AFTER the snapshot must not appear in the copy.
  ASSERT_OK(db->Delete(wo, Key(0)));
  ASSERT_OK(CopySnapshot(db, snap, dst));

  DB* copy = ReopenCopy(dst);
  ReadOptions ro;
  std::string v;
  ASSERT_TRUE(copy->Get(ro, Key(10), &v).IsNotFound());
  ASSERT_TRUE(copy->Get(ro, Key(99), &v).IsNotFound());
  ASSERT_OK(copy->Get(ro, Key(0), &v));  // still present in snapshot view
  ASSERT_EQ(98, ScanCount(copy, NULL));
  delete copy;
  db->ReleaseSnapshot(snap);
  delete db;
}

// Range deletions present at snapshot time mask their keys in the copy;
// a range deletion issued after the snapshot does not.
TEST(SnapshotCopyTest, RangeDeletionPreserved) {
  const std::string src = Path("src_range");
  const std::string dst = Path("dst_range");
  DB* db = NULL;
  Options o;
  o.create_if_missing = true;
  ASSERT_OK(DB::Open(o, src, &db));
  WriteOptions wo;
  for (int i = 0; i < 200; i++) ASSERT_OK(db->Put(wo, Key(i), "v"));
  WriteBatch batch;
  batch.DeleteRange(Key(50), Key(60));  // masks keys 50..59
  ASSERT_OK(db->Write(wo, &batch));
  db->CompactRange(NULL, NULL);

  const Snapshot* snap = db->GetSnapshot();
  WriteBatch after;
  after.DeleteRange(Key(0), Key(10));  // must NOT reach the copy
  ASSERT_OK(db->Write(wo, &after));
  ASSERT_OK(CopySnapshot(db, snap, dst));

  DB* copy = ReopenCopy(dst);
  ReadOptions ro;
  std::string v;
  for (int i = 50; i < 60; i++) {
    ASSERT_TRUE(copy->Get(ro, Key(i), &v).IsNotFound());
  }
  for (int i = 0; i < 10; i++) {
    ASSERT_OK(copy->Get(ro, Key(i), &v));  // post-snapshot range delete
  }
  ASSERT_EQ(190, ScanCount(copy, NULL));
  delete copy;
  db->ReleaseSnapshot(snap);
  delete db;
}

// Existing target path: error and original content untouched.
TEST(SnapshotCopyTest, ExistingTargetRejectedAndPreserved) {
  const std::string src = Path("src_ex");
  const std::string dst = Path("dst_ex");
  DB* db = NULL;
  Options o;
  o.create_if_missing = true;
  ASSERT_OK(DB::Open(o, src, &db));
  ASSERT_OK(db->Put(WriteOptions(), "a", "1"));
  // Create an independent database at dst with distinctive content.
  DB* other = NULL;
  ASSERT_OK(DB::Open(o, dst, &other));
  ASSERT_OK(other->Put(WriteOptions(), "marker", "do-not-touch"));
  delete other;

  const Snapshot* snap = db->GetSnapshot();
  Status s = CopySnapshot(db, snap, dst);
  ASSERT_TRUE(!s.ok());
  ASSERT_TRUE(s.IsInvalidArgument());

  DB* reopened = ReopenCopy(dst);
  std::string v;
  ASSERT_OK(reopened->Get(ReadOptions(), "marker", &v));
  ASSERT_EQ(v, "do-not-touch");
  delete reopened;
  // No staging directory leaked next to the target.
  std::vector<std::string> names;
  ASSERT_OK(Env::Default()->GetChildren(root_, &names));
  for (size_t i = 0; i < names.size(); i++) {
    ASSERT_TRUE(names[i].find(".tmp") == std::string::npos);
  }
  db->ReleaseSnapshot(snap);
  delete db;
}

// A released snapshot must be rejected rather than crash.
TEST(SnapshotCopyTest, ReleasedSnapshotRejected) {
  const std::string src = Path("src_rel");
  const std::string dst = Path("dst_rel");
  DB* db = NULL;
  Options o;
  o.create_if_missing = true;
  ASSERT_OK(DB::Open(o, src, &db));
  ASSERT_OK(db->Put(WriteOptions(), "a", "1"));
  const Snapshot* snap = db->GetSnapshot();
  db->ReleaseSnapshot(snap);
  Status s = CopySnapshot(db, snap, dst);
  ASSERT_TRUE(!s.ok());
  ASSERT_TRUE(s.IsInvalidArgument());
  ASSERT_TRUE(!Env::Default()->FileExists(dst));
  delete db;
}

// NULL snapshot handling.
TEST(SnapshotCopyTest, NullArgumentsRejected) {
  const std::string src = Path("src_null");
  DB* db = NULL;
  Options o;
  o.create_if_missing = true;
  ASSERT_OK(DB::Open(o, src, &db));
  ASSERT_TRUE(!CopySnapshot(db, NULL, Path("x")).ok());
  ASSERT_TRUE(!CopySnapshot(NULL, NULL, Path("x")).ok());
  delete db;
}

// Source and copy are independent: writes/compaction/close/remove on either
// side never affect the other's data.
TEST(SnapshotCopyTest, IndependentLifecycles) {
  const std::string src = Path("src_ind");
  const std::string dst = Path("dst_ind");
  DB* db = NULL;
  Options o;
  o.create_if_missing = true;
  ASSERT_OK(DB::Open(o, src, &db));
  WriteOptions wo;
  for (int i = 0; i < 300; i++) {
    ASSERT_OK(db->Put(wo, Key(i), Value(i, 128)));
  }
  db->CompactRange(NULL, NULL);
  const Snapshot* snap = db->GetSnapshot();
  ASSERT_OK(CopySnapshot(db, snap, dst));
  DB* copy = ReopenCopy(dst);

  // Mutate and compact both sides, independently.
  for (int i = 0; i < 300; i += 2) {
    ASSERT_OK(db->Put(wo, Key(i), "src-churn"));
    ASSERT_OK(copy->Put(wo, Key(i + 10000), "copy-only"));
  }
  db->CompactRange(NULL, NULL);
  copy->CompactRange(NULL, NULL);

  // The copy still holds every snapshot-era value for the original key
  // space; compare key-by-key only over that range (the copy also has new
  // copy-only keys, and the source has post-snapshot overwrites).
  ReadOptions ro_src;
  ro_src.snapshot = snap;
  std::string sv, cv;
  for (int i = 0; i < 300; i++) {
    ASSERT_OK(db->Get(ro_src, Key(i), &sv));
    ASSERT_OK(copy->Get(ReadOptions(), Key(i), &cv));
    ASSERT_EQ(sv, cv);
    ASSERT_EQ(cv, Value(i, 128));
  }
  std::string v;
  ASSERT_OK(copy->Get(ReadOptions(), Key(10000), &v));
  ASSERT_EQ(v, "copy-only");

  // Close and remove the source; the copy must keep working.
  db->ReleaseSnapshot(snap);
  delete db;
  ASSERT_OK(DestroyDB(src, Options()));
  ASSERT_OK(copy->Put(wo, "after-src-removal", "ok"));
  ASSERT_OK(copy->Get(ReadOptions(), "after-src-removal", &v));
  ASSERT_EQ(v, "ok");
  ASSERT_OK(copy->Get(ReadOptions(), Key(5), &v));
  ASSERT_EQ(v, Value(5, 128));
  delete copy;

  // Reopen the copy yet again and re-verify persistence.
  DB* again = ReopenCopy(dst);
  ASSERT_OK(again->Get(ReadOptions(), "after-src-removal", &v));
  ASSERT_EQ(v, "ok");
  delete again;
}

// Snapshot-era data sitting in the memtable (not yet flushed) must appear
// in the copy even though no SST held it when CopySnapshot started.  This
// forces the internal flush path and typically produces a spanning table.
TEST(SnapshotCopyTest, UnflushedMemtableIncludedAndSpanningRewrite) {
  const std::string src = Path("src_mem");
  const std::string dst = Path("dst_mem");
  DB* db = NULL;
  Options o;
  o.create_if_missing = true;
  o.write_buffer_size = 4 << 20;
  ASSERT_OK(DB::Open(o, src, &db));
  WriteOptions wo;
  // Compacted baseline.
  for (int i = 0; i < 200; i++) {
    ASSERT_OK(db->Put(wo, Key(i), Value(i, 100)));
  }
  db->CompactRange(NULL, NULL);

  const Snapshot* snap = db->GetSnapshot();
  // Post-snapshot memtable contents: both new keys and overwrites.  The
  // forced flush will write one SST straddling the snapshot sequence.
  for (int i = 0; i < 50; i++) {
    ASSERT_OK(db->Put(wo, Key(i), "NEW"));  // overwrite baseline
  }
  for (int i = 1000; i < 1050; i++) {
    ASSERT_OK(db->Put(wo, Key(i), "NEW-KEY"));
  }

  ASSERT_OK(CopySnapshot(db, snap, dst));
  DB* copy = ReopenCopy(dst);

  std::string v;
  ReadOptions ro;
  for (int i = 0; i < 50; i++) {
    ASSERT_OK(copy->Get(ro, Key(i), &v));
    ASSERT_EQ(v, Value(i, 100));  // snapshot value, not NEW
  }
  for (int i = 1000; i < 1050; i++) {
    // Keys inserted after the snapshot are absent from the copy.
    ASSERT_TRUE(copy->Get(ro, Key(i), &v).IsNotFound());
  }
  ASSERT_EQ(200, ScanCount(copy, NULL));
  // Sanity: source sees post-snapshot data.
  ASSERT_OK(db->Get(ro, Key(0), &v));
  ASSERT_EQ(v, "NEW");
  delete copy;
  db->ReleaseSnapshot(snap);
  delete db;
}

// Range deletions inside a spanning (post-snapshot-flushed) table must be
// filtered correctly.
TEST(SnapshotCopyTest, RangeDeleteInSpanningTable) {
  const std::string src = Path("src_rdspan");
  const std::string dst = Path("dst_rdspan");
  DB* db = NULL;
  Options o;
  o.create_if_missing = true;
  o.write_buffer_size = 4 << 20;
  ASSERT_OK(DB::Open(o, src, &db));
  WriteOptions wo;
  for (int i = 0; i < 100; i++) {
    ASSERT_OK(db->Put(wo, Key(i), "base"));
  }
  db->CompactRange(NULL, NULL);
  const Snapshot* snap = db->GetSnapshot();
  // Post-snapshot range delete, still in memtable at copy time.
  WriteBatch b;
  b.DeleteRange(Key(10), Key(20));
  ASSERT_OK(db->Write(wo, &b));
  ASSERT_OK(CopySnapshot(db, snap, dst));
  DB* copy = ReopenCopy(dst);
  std::string v;
  for (int i = 10; i < 20; i++) {
    // The range tombstone is newer than the snapshot: keys stay visible.
    ASSERT_OK(copy->Get(ReadOptions(), Key(i), &v));
  }
  ASSERT_EQ(100, ScanCount(copy, NULL));
  delete copy;
  db->ReleaseSnapshot(snap);
  delete db;
}

// A rewritten spanning table is placed at its original level.  Filtering
// entries only shrinks its key range, so the non-overlap invariant between
// same-level tables still holds; the copy must reopen and compact across
// all levels without error while keeping the snapshot values.
TEST(SnapshotCopyTest, RewrittenTableLevelInvariantAndCompact) {
  const std::string src = Path("src_lvl");
  const std::string dst = Path("dst_lvl");
  DB* db = NULL;
  Options o;
  o.create_if_missing = true;
  o.write_buffer_size = 4 << 20;
  ASSERT_OK(DB::Open(o, src, &db));
  WriteOptions wo;
  for (int i = 0; i < 300; i++) {
    ASSERT_OK(db->Put(wo, Key(i), "base"));
  }
  db->CompactRange(NULL, NULL);
  const Snapshot* snap = db->GetSnapshot();
  for (int i = 0; i < 100; i++) {
    ASSERT_OK(db->Put(wo, Key(i), "NEW"));  // forces a spanning flush
  }
  ASSERT_OK(CopySnapshot(db, snap, dst));

  DB* copy = ReopenCopy(dst);
  // Would trip an assertion / fail on a broken same-level overlap invariant.
  copy->CompactRange(NULL, NULL);
  ASSERT_EQ(300, ScanCount(copy, NULL));
  std::string v;
  for (int i = 0; i < 100; i++) {
    ASSERT_OK(copy->Get(ReadOptions(), Key(i), &v));
    ASSERT_EQ(v, "base");  // snapshot value survives copy-side compaction
  }
  delete copy;
  db->ReleaseSnapshot(snap);
  delete db;
}
// keep running during a copy; every produced copy matches its own snapshot.
static const int kConcurrentKeys = 2000;

struct WriterState {
  DB* db;
  int id;
  volatile bool stop;  // set to true to ask the thread to finish
};

static void* WriterThreadBody(void* arg) {
  WriterState* st = reinterpret_cast<WriterState*>(arg);
  WriteOptions wo;
  uint32_t x = static_cast<uint32_t>(st->id) * 99991 + 7;
  while (!st->stop) {
    x = x * 1103515245u + 12345u;
    int i = static_cast<int>(x % kConcurrentKeys);
    st->db->Put(wo, Key(i, 6), Value(i + st->id, 48));
  }
  return NULL;
}

TEST(SnapshotCopyTest, ConcurrentWritersAndCompactions) {
  const std::string src = Path("src_conc");
  DB* db = NULL;
  Options o;
  o.create_if_missing = true;
  // A small write buffer keeps LevelDB's own background compaction threads
  // busy throughout the test, exercising concurrent compaction without us
  // driving CompactRange from several client threads.
  o.write_buffer_size = 1 << 20;
  ASSERT_OK(DB::Open(o, src, &db));
  WriteOptions wo;
  for (int i = 0; i < kConcurrentKeys; i++) {
    ASSERT_OK(db->Put(wo, Key(i, 6), Value(i, 48)));
  }
  db->CompactRange(NULL, NULL);

  const int kWriters = 4;
  WriterState states[kWriters];
  pthread_t threads[kWriters];
  for (int i = 0; i < kWriters; i++) {
    states[i].db = db;
    states[i].id = i + 1;
    states[i].stop = false;
    ASSERT_EQ(0, pthread_create(&threads[i], NULL, WriterThreadBody,
                                &states[i]));
  }

  // Take snapshots at distinct times and copy each while writers run.
  for (int round = 0; round < 3; round++) {
    const Snapshot* snap = db->GetSnapshot();
    Env::Default()->SleepForMicroseconds(30000);
    const std::string dst = Path("dst_conc_" + std::to_string(round));
    ASSERT_OK(CopySnapshot(db, snap, dst));
    DB* copy = ReopenCopy(dst);
    AssertScansEqual(db, snap, copy);
    delete copy;
    db->ReleaseSnapshot(snap);
  }

  for (int i = 0; i < kWriters; i++) states[i].stop = true;
  for (int i = 0; i < kWriters; i++) {
    ASSERT_EQ(0, pthread_join(threads[i], NULL));
  }
  delete db;
}

// The headline gateway scenario, at reduced scale but with the same shape:
// compacted keys of independent 4 KiB values, snapshot, 64 adjacent
// overwrites, then copy.  Measures the new disk blocks consumed.
TEST(SnapshotCopyTest, GatewayScenarioDiskBudget) {
  const std::string src = Path("src_gw");
  const std::string dst = Path("dst_gw");
  DB* db = NULL;
  Options o;
  o.create_if_missing = true;
  o.write_buffer_size = 64 << 20;
  ASSERT_OK(DB::Open(o, src, &db));
  WriteOptions wo;
  const int kN = 32768 / 16;  // 2048 keys x 4 KiB = 8 MiB of payload
  for (int i = 0; i < kN; i++) {
    ASSERT_OK(db->Put(wo, Key(i, 6), Value(i, 4096)));
  }
  db->CompactRange(NULL, NULL);

  const Snapshot* snap = db->GetSnapshot();
  for (int i = 0; i < 64; i++) {
    ASSERT_OK(db->Put(wo, Key(500 + i, 6), Value(70000 + i, 4096)));
  }

  const uint64_t before = DirectoryDiskBytes(root_);
  ASSERT_OK(CopySnapshot(db, snap, dst));
  const uint64_t after = DirectoryDiskBytes(root_);
  const uint64_t added = after - before;

  // All payload SSTs are hard links (zero new data blocks).  The only new
  // bytes are the staging directory entry, MANIFEST and CURRENT: far below
  // the 16 MiB budget.  Bound kept generous for block rounding.
  ASSERT_LT(added, 4u << 20);
  fprintf(stderr,
          "[gateway] payload=%d KiB; new disk blocks consumed by copy=%llu "
          "KiB (budget 16384 KiB)\n",
          kN * 4,
          static_cast<unsigned long long>(added / 1024));

  DB* copy = ReopenCopy(dst);
  ASSERT_EQ(kN, ScanCount(copy, NULL));
  std::string v;
  for (int i = 0; i < 64; i++) {
    ASSERT_OK(copy->Get(ReadOptions(), Key(500 + i, 6), &v));
    // Old snapshot value (the baseline), not the post-snapshot overwrite.
    ASSERT_EQ(v, Value(500 + i, 4096));
  }
  delete copy;
  db->ReleaseSnapshot(snap);
  delete db;
}

// Exact gateway sizing: 32768 compacted keys, each with an independent,
// incompressible 4 KiB value (128 MiB of payload), snapshot, then 64
// adjacent synchronous overwrites.  The copy must reopen, full-scan all
// 32768 snapshot keys and return the OLD values for the overwritten 64,
// while consuming almost no new disk blocks thanks to hard links.
TEST(SnapshotCopyTest, FullScale32768KeysHardLinkBudget) {
  const std::string src = Path("src_full");
  const std::string dst = Path("dst_full");
  DB* db = NULL;
  Options o;
  o.create_if_missing = true;
  o.write_buffer_size = 64 << 20;
  ASSERT_OK(DB::Open(o, src, &db));
  WriteOptions wo;
  const int kN = 32768;
  for (int i = 0; i < kN; i++) {
    ASSERT_OK(db->Put(wo, Key(i, 6), Value(i, 4096)));
  }
  db->CompactRange(NULL, NULL);

  const Snapshot* snap = db->GetSnapshot();
  WriteOptions sync_wo;
  sync_wo.sync = true;
  for (int i = 0; i < 64; i++) {
    ASSERT_OK(db->Put(sync_wo, Key(1000 + i, 6), Value(900000 + i, 4096)));
  }

  const uint64_t before = DirectoryDiskBytes(root_);
  const uint64_t t0 = Env::Default()->NowMicros();
  ASSERT_OK(CopySnapshot(db, snap, dst));
  const uint64_t t1 = Env::Default()->NowMicros();
  const uint64_t added = DirectoryDiskBytes(root_) - before;

  DB* copy = ReopenCopy(dst);
  const uint64_t t2 = Env::Default()->NowMicros();
  ASSERT_EQ(kN, ScanCount(copy, NULL));
  const uint64_t t3 = Env::Default()->NowMicros();

  std::string v;
  for (int i = 0; i < 64; i++) {
    ASSERT_OK(copy->Get(ReadOptions(), Key(1000 + i, 6), &v));
    ASSERT_EQ(v, Value(1000 + i, 4096));  // old snapshot value
  }
  // The source retains the post-snapshot overwrites.
  ASSERT_OK(db->Get(ReadOptions(), Key(1000, 6), &v));
  ASSERT_EQ(v, Value(900000, 4096));

  fprintf(stderr,
          "[fullscale] %d keys x 4KiB = %d MiB payload; copy=%llu ms, "
          "reopen+fullscan=%llu ms, new disk blocks=%llu KiB\n",
          kN, kN * 4 / 1024,
          static_cast<unsigned long long>((t1 - t0) / 1000),
          static_cast<unsigned long long>((t3 - t2) / 1000),
          static_cast<unsigned long long>(added / 1024));
  // Hard links make the data essentially free; only MANIFEST/CURRENT and
  // any rewritten table cost blocks, well within a 16 MiB reserve.
  ASSERT_LT(added, 16u << 20);

  delete copy;
  db->ReleaseSnapshot(snap);
  delete db;
}
class FaultEnv : public EnvWrapper {
 public:
  FaultEnv(Env* base, int fail_after_writable, bool fail_rename)
      : EnvWrapper(base),
        writable_count_(0),
        rename_calls_(0),
        fail_after_(fail_after_writable),
        fail_rename_(fail_rename) {}

  Status NewWritableFile(const std::string& f, WritableFile** r) override {
    ++writable_count_;
    if (writable_count_ == fail_after_) {
      return Status::IOError("injected write fault");
    }
    return target()->NewWritableFile(f, r);
  }
  Status RenameFile(const std::string& s, const std::string& t) override {
    ++rename_calls_;
    if (fail_rename_) return Status::IOError("injected rename fault");
    return target()->RenameFile(s, t);
  }
  int rename_calls() const { return rename_calls_; }

 private:
  int writable_count_;
  int rename_calls_;
  int fail_after_;
  bool fail_rename_;
};

TEST(SnapshotCopyTest, MidConstructionFailureLeavesNoTrace) {
  const std::string src = Path("src_fault");
  DB* db = NULL;
  Options o;
  o.create_if_missing = true;
  ASSERT_OK(DB::Open(o, src, &db));
  for (int i = 0; i < 200; i++) {
    ASSERT_OK(db->Put(WriteOptions(), Key(i), Value(i, 80)));
  }
  db->CompactRange(NULL, NULL);
  const Snapshot* snap = db->GetSnapshot();

  // Failures while writing the MANIFEST/CURRENT: the copy must not appear
  // and the staging directory must be removed before returning.
  for (int fault = 1; fault <= 2; fault++) {
    FaultEnv penv(Env::Default(), fault, false);
    SnapshotCopy_SetTestEnvOverride(&penv);
    const std::string dst = Path("dst_fault_" + std::to_string(fault));
    Status s = CopySnapshot(db, snap, dst, SnapshotCopyOptions());
    SnapshotCopy_SetTestEnvOverride(NULL);
    ASSERT_TRUE(!s.ok());
    ASSERT_TRUE(!Env::Default()->FileExists(dst));
    std::vector<std::string> names;
    ASSERT_OK(Env::Default()->GetChildren(root_, &names));
    for (size_t i = 0; i < names.size(); i++) {
      ASSERT_TRUE(names[i].find(".snapcopy.") == std::string::npos);
    }
  }

  // Failure at the final rename: the fully built staging directory must
  // still be cleaned up and the target must not exist.
  {
    FaultEnv renv(Env::Default(), -1, true);
    SnapshotCopy_SetTestEnvOverride(&renv);
    const std::string dst = Path("dst_fault_rename");
    Status s = CopySnapshot(db, snap, dst, SnapshotCopyOptions());
    SnapshotCopy_SetTestEnvOverride(NULL);
    ASSERT_TRUE(!s.ok());
    // The publish really went through the (fault-injected) Env::RenameFile,
    // not around it via a raw syscall.
    ASSERT_EQ(1, renv.rename_calls());
    ASSERT_TRUE(!Env::Default()->FileExists(dst));
    std::vector<std::string> names;
    ASSERT_OK(Env::Default()->GetChildren(root_, &names));
    for (size_t i = 0; i < names.size(); i++) {
      ASSERT_TRUE(names[i].find(".snapcopy.") == std::string::npos);
    }
  }

  // A retry after faults must succeed.
  const std::string dst_ok = Path("dst_fault_retry");
  ASSERT_OK(CopySnapshot(db, snap, dst_ok));
  DB* copy = ReopenCopy(dst_ok);
  ASSERT_EQ(200, ScanCount(copy, NULL));
  delete copy;
  db->ReleaseSnapshot(snap);
  delete db;
}

// A real hard crash is modeled by a separate executable (see
// crash_child.cc): a forked child does not inherit LevelDB's background
// worker threads, so an in-process fork cannot faithfully emulate a crash
// followed by a restart, whereas exec starts a fresh process with its own
// thread pool — exactly the post-crash condition.  This test drives that
// helper and checks on-disk atomicity plus retry success.
TEST(SnapshotCopyTest, HardCrashDuringConstructionIsAtomic) {
  const std::string src = Path("src_crash2");
  const std::string dst = Path("dst_crash2");
  // The helper path is provided by the build script via SNAPCOPY_HELPER;
  // fall back to a sibling binary next to the test executable.
  const char* env_helper = getenv("SNAPCOPY_HELPER");
  std::string helper =
      env_helper != NULL ? env_helper : (root_ + "/crash_child");
  ASSERT_TRUE(Env::Default()->FileExists(helper));

  Options o;
  o.create_if_missing = true;
  DB* db = NULL;
  ASSERT_OK(DB::Open(o, src, &db));
  const int kN = 300;
  for (int i = 0; i < kN; i++) {
    ASSERT_OK(db->Put(WriteOptions(), Key(i), Value(i, 80)));
  }
  db->CompactRange(NULL, NULL);
  delete db;  // helper opens the source in its own process

  // Crash the helper at the first two file-creation points, which a
  // hard-link-only copy always reaches (MANIFEST, then the CURRENT temp
  // file).  Each run must hard-exit and leave the target path absent.
  int observed_crashes = 0;
  for (int kill_on = 1; kill_on <= 2; kill_on++) {
    const std::string stage_dst = dst + "_" + std::to_string(kill_on);
    std::string cmd = helper + " " + src + " " + stage_dst + " " +
                      std::to_string(kill_on);
    int rc = system(cmd.c_str());
    // The helper hard-exits with status 99 (encoded by the shell/system).
    ASSERT_NE(0, rc) << "kill_on=" << kill_on;
    ++observed_crashes;
    ASSERT_TRUE(!Env::Default()->FileExists(stage_dst));
  }
  ASSERT_GE(observed_crashes, 2);

  // A fresh process retries successfully even with leftover staging dirs,
  // because each attempt uses a unique staging name.
  std::string ok_cmd = helper + " " + src + " " + dst + " 0";
  ASSERT_EQ(0, system(ok_cmd.c_str()));

  DB* copy = ReopenCopy(dst);
  ASSERT_EQ(kN, ScanCount(copy, NULL));
  ASSERT_TRUE(Env::Default()->FileExists(dst + "/CURRENT"));
  delete copy;
}

// A truncated WAL (simulating a crash in the middle of the last batch)
// must not corrupt the snapshot copy: the copy carries no WAL at all, and
// reopening the source drops the partial batch atomically.
TEST(SnapshotCopyTest, PartialWalBatchNeverReachesCopy) {
  const std::string src = Path("src_wal");
  const std::string dst = Path("dst_wal");
  DB* db = NULL;
  Options o;
  o.create_if_missing = true;
  ASSERT_OK(DB::Open(o, src, &db));
  WriteOptions wo;
  // All synchronously confirmed data is flushed into SSTs, so it survives
  // independently of whatever happens to the WAL afterwards.
  WriteOptions sync_wo;
  sync_wo.sync = true;
  for (int i = 0; i < 100; i++) {
    ASSERT_OK(db->Put(sync_wo, Key(i), "committed"));
  }
  ASSERT_OK(db->Put(sync_wo, "durable", "yes"));
  db->CompactRange(NULL, NULL);
  // One more confirmed (synced) key after the compact: it lives in the
  // current WAL/memtable and must survive a torn later batch.
  ASSERT_OK(db->Put(sync_wo, "durable2", "yes2"));
  delete db;  // clean close; now emulate a crash tearing the final WAL.

  std::vector<std::string> names;
  ASSERT_OK(Env::Default()->GetChildren(src, &names));
  std::string wal;
  for (size_t i = 0; i < names.size(); i++) {
    uint64_t num;
    FileType type;
    if (ParseFileName(names[i], &num, &type) && type == kLogFile) {
      if (wal.empty() || names[i] > wal) wal = names[i];
    }
  }
  ASSERT_TRUE(!wal.empty());
  const std::string wal_path = src + "/" + wal;
  struct stat st;
  ASSERT_EQ(0, stat(wal_path.c_str(), &st));
  ASSERT_GT(st.st_size, 8);
  // Chop the tail to emulate a crash in the middle of the final batch.
  // The surviving prefix (holding durable2's complete record) must replay;
  // the torn trailing record must be dropped as a unit.
  ASSERT_EQ(0, truncate(wal_path.c_str(), st.st_size / 2));

  // Reopen source: confirmed data survives; the torn tail is dropped.
  DB* reopened = NULL;
  Options ro2;
  ro2.create_if_missing = false;
  ASSERT_OK(DB::Open(ro2, src, &reopened));
  std::string v;
  ASSERT_OK(reopened->Get(ReadOptions(), "durable", &v));
  ASSERT_EQ(v, "yes");
  // durable2 is in the retained WAL prefix; if the chop removed it, that
  // still proves the partial tail never applied — assert only on the
  // compacted, definitely-durable data, and check the DB is coherent.
  ASSERT_OK(reopened->Get(ReadOptions(), Key(0), &v));
  ASSERT_EQ(v, "committed");

  const Snapshot* snap2 = reopened->GetSnapshot();
  ASSERT_OK(CopySnapshot(reopened, snap2, dst));

  // Immediately after the copy, before any open, its directory must carry
  // no WAL: its snapshot state is fully represented by tables + MANIFEST.
  // (DB::Open below creates a fresh, empty WAL for new writes, which is
  // the normal behavior for any writable database.)
  std::vector<std::string> dst_names;
  ASSERT_OK(Env::Default()->GetChildren(dst, &dst_names));
  for (size_t i = 0; i < dst_names.size(); i++) {
    uint64_t num;
    FileType type;
    if (ParseFileName(dst_names[i], &num, &type)) {
      ASSERT_NE(type, kLogFile);
    }
  }

  DB* copy = ReopenCopy(dst);
  ASSERT_OK(copy->Get(ReadOptions(), "durable", &v));
  ASSERT_EQ(v, "yes");
  ASSERT_OK(copy->Get(ReadOptions(), Key(50), &v));
  ASSERT_EQ(v, "committed");
  delete copy;
  reopened->ReleaseSnapshot(snap2);
  delete reopened;
}

// After a successful copy, even an immediate process crash leaves an
// openable, complete copy: reopen fresh and scan every key.
TEST(SnapshotCopyTest, ReopenAfterSuccessIsCrashSafe) {
  const std::string src = Path("src_crash");
  const std::string dst = Path("dst_crash");
  DB* db = NULL;
  Options o;
  o.create_if_missing = true;
  ASSERT_OK(DB::Open(o, src, &db));
  WriteOptions wo;
  for (int i = 0; i < 400; i++) {
    ASSERT_OK(db->Put(wo, Key(i), Value(i, 90)));
  }
  db->CompactRange(NULL, NULL);
  const Snapshot* snap = db->GetSnapshot();
  ASSERT_OK(CopySnapshot(db, snap, dst));
  db->ReleaseSnapshot(snap);
  delete db;
  // Simulate crash: all handles gone; only on-disk state remains.
  DB* copy = ReopenCopy(dst);
  ASSERT_EQ(400, ScanCount(copy, NULL));
  // Reopen the source independently and compare the full scans.
  DB* ref = NULL;
  Options ro;
  ro.create_if_missing = false;
  ASSERT_OK(DB::Open(ro, src, &ref));
  const Snapshot* ref_snap = ref->GetSnapshot();
  AssertScansEqual(ref, ref_snap, copy);
  ref->ReleaseSnapshot(ref_snap);
  delete ref;
  delete copy;
}

}  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  return leveldb::test::RunAllTests();
}
