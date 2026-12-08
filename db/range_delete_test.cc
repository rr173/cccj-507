// Copyright (c) 2024 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
//
// End-to-end tests for native range deletion (WriteBatch::DeleteRange /
// DB::DeleteRange).  Run with:
//
//   make out-static/range_delete_test
//   ./out-static/range_delete_test
//
// The WalBudget100k test generates its load at runtime and prints the
// exact number of WAL bytes charged to the measured synchronous range
// deletion (must be <= 1 MiB).

#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <string>
#include <thread>
#include <vector>

#include "db/db_impl.h"
#include "db/filename.h"
#include "db/log_format.h"
#include "db/write_batch_internal.h"
#include "leveldb/c.h"
#include "leveldb/cache.h"
#include "leveldb/comparator.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "leveldb/filter_policy.h"
#include "leveldb/options.h"
#include "leveldb/write_batch.h"
#include "util/coding.h"
#include "util/crc32c.h"
#include "util/testharness.h"
#include "util/testutil.h"

namespace leveldb {

namespace {

const Comparator* ByteCmp() { return BytewiseComparator(); }

std::string Key(int i, int width = 5) {
  char buf[32];
  snprintf(buf, sizeof(buf), "k%0*d", width, i);
  return std::string(buf);
}

// 64-byte contiguous, byte-wise ordered key for the 100k-key load test.
// "device-" (7 bytes) + 57 zero-padded decimal digits == 64 bytes.
std::string LoadKey(int i) {
  std::string k(64, '0');
  static const char kPrefix[] = "device-";  // 7 chars including no NUL copy
  memcpy(&k[0], kPrefix, 7);
  char num[64];
  snprintf(num, sizeof(num), "%057d", i);
  memcpy(&k[7], num, 57);
  return k;
}

std::string LoadValue(int i) {
  return std::string(256, static_cast<char>('A' + (i % 26)));
}

// Count keys in [begin, end) visible through `ro` and optionally verify the
// value size/content pattern for every key.
int CountRange(DB* db, const ReadOptions& ro, const Slice& begin,
               const Slice& end, bool check_values = false) {
  int count = 0;
  Iterator* it = db->NewIterator(ro);
  it->Seek(begin);
  for (; it->Valid(); it->Next()) {
    if (ByteCmp()->Compare(it->key(), end) >= 0) {
      break;
    }
    ++count;
    if (check_values) {
      ASSERT_EQ(it->value().size(), static_cast<size_t>(256));
    }
  }
  ASSERT_OK(it->status());
  delete it;
  return count;
}

std::vector<std::string> ForwardKeys(DB* db, const ReadOptions& ro,
                                     const Slice* begin = NULL,
                                     const Slice* end = NULL) {
  std::vector<std::string> keys;
  Iterator* it = db->NewIterator(ro);
  if (begin != NULL) {
    it->Seek(*begin);
  } else {
    it->SeekToFirst();
  }
  for (; it->Valid(); it->Next()) {
    if (end != NULL && ByteCmp()->Compare(it->key(), *end) >= 0) {
      break;
    }
    keys.push_back(it->key().ToString());
  }
  ASSERT_OK(it->status());
  delete it;
  return keys;
}

std::vector<std::string> ReverseKeys(DB* db, const ReadOptions& ro) {
  std::vector<std::string> keys;
  Iterator* it = db->NewIterator(ro);
  it->SeekToLast();
  for (; it->Valid(); it->Prev()) {
    keys.push_back(it->key().ToString());
  }
  ASSERT_OK(it->status());
  delete it;
  return keys;
}

Status GetStatus(DB* db, const std::string& key, std::string* value,
                 const ReadOptions& ro = ReadOptions()) {
  return db->Get(ro, key, value);
}

// Force every level (and the memtable) through a manual compaction.
void FullCompact(DB* db, const Slice* begin = NULL, const Slice* end = NULL) {
  DBImpl* impl = reinterpret_cast<DBImpl*>(db);
  ASSERT_OK(impl->TEST_CompactMemTable());
  // TEST_CompactRange(level) compacts level into level+1, so level must be
  // at most kNumLevels-2.
  for (int level = 0; level + 1 < config::kNumLevels; ++level) {
    impl->TEST_CompactRange(level, begin, end);
  }
}

// Env wrapper that counts every byte appended to *.log files.  This charges
// exactly the WAL stream (record headers, payload and block padding) to the
// operations performed while the counter is enabled.
class WalCountingEnv : public EnvWrapper {
 public:
  std::atomic<uint64_t> wal_bytes;

  explicit WalCountingEnv(Env* base) : EnvWrapper(base), wal_bytes(0) {}

  virtual Status NewWritableFile(const std::string& fname,
                                 WritableFile** result) {
    Status s = target()->NewWritableFile(fname, result);
    if (s.ok() && IsLogFile(fname)) {
      *result = new CountingWritableFile(*result, &wal_bytes);
    }
    return s;
  }

  virtual Status NewAppendableFile(const std::string& fname,
                                   WritableFile** result) {
    Status s = target()->NewAppendableFile(fname, result);
    if (s.ok() && IsLogFile(fname)) {
      *result = new CountingWritableFile(*result, &wal_bytes);
    }
    return s;
  }

 private:
  static bool IsLogFile(const std::string& fname) {
    static const char kSuffix[] = ".log";
    const size_t n = sizeof(kSuffix) - 1;
    return fname.size() >= n &&
           fname.compare(fname.size() - n, n, kSuffix) == 0;
  }

  class CountingWritableFile : public WritableFile {
   public:
    CountingWritableFile(WritableFile* base, std::atomic<uint64_t>* counter)
        : base_(base), counter_(counter) {}
    virtual ~CountingWritableFile() { delete base_; }
    virtual Status Append(const Slice& data) {
      counter_->fetch_add(data.size(), std::memory_order_relaxed);
      return base_->Append(data);
    }
    virtual Status Close() { return base_->Close(); }
    virtual Status Flush() { return base_->Flush(); }
    virtual Status Sync() { return base_->Sync(); }

   private:
    WritableFile* base_;
    std::atomic<uint64_t>* counter_;
  };
};

// Per-test fresh database fixture.
class RangeDeleteTestBase {
 public:
  std::string dir;
  DB* db;
  Options options;
  WalCountingEnv* wal_env;

  RangeDeleteTestBase() : db(NULL), wal_env(NULL) {
    static std::atomic<int> serial(0);
    dir = test::TmpDir() + "/range_delete_" +
          std::to_string(static_cast<long>(getpid())) + "_" +
          std::to_string(serial.fetch_add(1, std::memory_order_relaxed));
    DestroyDB(dir, Options());
    options.create_if_missing = true;
    options.compression = kNoCompression;
  }

  ~RangeDeleteTestBase() {
    Close();
    delete wal_env;
    DestroyDB(dir, Options());
  }

  void EnableWalCounting() {
    wal_env = new WalCountingEnv(Env::Default());
    options.env = wal_env;
  }

  void OpenDb(Options* opt = NULL) {
    Options o = (opt != NULL ? *opt : options);
    if (wal_env != NULL) {
      o.env = wal_env;
    }
    ASSERT_OK(DB::Open(o, dir, &db));
  }

  void Close() {
    delete db;
    db = NULL;
  }

  void Reopen(Options* opt = NULL) {
    Close();
    OpenDb(opt);
  }

  WriteOptions SyncWrite() {
    WriteOptions w;
    w.sync = true;
    return w;
  }
};

class RecordingHandler : public WriteBatch::Handler {
 public:
  struct Op {
    int kind;  // 0=put, 1=delete, 2=range
    std::string a;
    std::string b;
  };
  std::vector<Op> ops;

  virtual void Put(const Slice& key, const Slice& value) {
    ops.push_back(Op{0, key.ToString(), value.ToString()});
  }
  virtual void Delete(const Slice& key) {
    ops.push_back(Op{1, key.ToString(), ""});
  }
  virtual void RangeDelete(const Slice& begin, const Slice& end) {
    ops.push_back(Op{2, begin.ToString(), end.ToString()});
  }
};

}  // namespace

TEST(RangeDeleteTestBase, BatchEncodingAndHandler) {
  WriteBatch batch;
  batch.Put("a", "1");
  batch.Delete("b");
  batch.DeleteRange("rk0", "rk9");
  ASSERT_EQ(WriteBatchInternal::Count(&batch), 3);

  RecordingHandler handler;
  ASSERT_OK(batch.Iterate(&handler));
  ASSERT_EQ(handler.ops.size(), 3u);
  ASSERT_EQ(handler.ops[0].kind, 0);
  ASSERT_EQ(handler.ops[0].a, "a");
  ASSERT_EQ(handler.ops[0].b, "1");
  ASSERT_EQ(handler.ops[1].kind, 1);
  ASSERT_EQ(handler.ops[1].a, "b");
  ASSERT_EQ(handler.ops[2].kind, 2);
  ASSERT_EQ(handler.ops[2].a, "rk0");
  ASSERT_EQ(handler.ops[2].b, "rk9");

  // The raw batch must carry the new tag (3) for the range record.
  Slice contents = WriteBatchInternal::Contents(&batch);
  bool found_tag = false;
  for (size_t i = 12; i < contents.size(); ++i) {
    if (static_cast<unsigned char>(contents[i]) == kTypeRangeDeletion) {
      found_tag = true;
      break;
    }
  }
  ASSERT_TRUE(found_tag);

  // Appending batches preserves the range record and total count.
  WriteBatch other;
  other.DeleteRange("x", "y");
  WriteBatchInternal::Append(&batch, &other);
  ASSERT_EQ(WriteBatchInternal::Count(&batch), 4);
  RecordingHandler h2;
  ASSERT_OK(batch.Iterate(&h2));
  ASSERT_EQ(h2.ops.size(), 4u);
  ASSERT_EQ(h2.ops[3].kind, 2);
  ASSERT_EQ(h2.ops[3].a, "x");
  ASSERT_EQ(h2.ops[3].b, "y");
}

TEST(RangeDeleteTestBase, BasicSemantics) {
  RangeDeleteTestBase t;
  t.OpenDb();
  DB* db = t.db;

  for (int i = 0; i < 6; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), Key(i, 1), "v" + std::to_string(i)));
  }
  // Keys are k0..k5; delete [k1, k4) => removes k1,k2,k3; k4 survives.
  WriteBatch batch;
  batch.DeleteRange(Key(1, 1), Key(4, 1));
  ASSERT_OK(db->Write(WriteOptions(), &batch));

  std::string v;
  ASSERT_OK(db->Get(ReadOptions(), Key(0, 1), &v));
  ASSERT_EQ(v, "v0");
  ASSERT_TRUE(db->Get(ReadOptions(), Key(1, 1), &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), Key(2, 1), &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), Key(3, 1), &v).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), Key(4, 1), &v));
  ASSERT_EQ(v, "v4");
  ASSERT_OK(db->Get(ReadOptions(), Key(5, 1), &v));
  ASSERT_EQ(v, "v5");

  std::vector<std::string> fwd = ForwardKeys(db, ReadOptions());
  ASSERT_EQ(fwd.size(), 3u);
  ASSERT_EQ(fwd[0], Key(0, 1));
  ASSERT_EQ(fwd[1], Key(4, 1));
  ASSERT_EQ(fwd[2], Key(5, 1));

  std::vector<std::string> rev = ReverseKeys(db, ReadOptions());
  ASSERT_EQ(rev.size(), 3u);
  ASSERT_EQ(rev[0], Key(5, 1));
  ASSERT_EQ(rev[1], Key(4, 1));
  ASSERT_EQ(rev[2], Key(0, 1));

  // Seek/SeekToFirst/SeekToLast are consistent with the filtered view.
  Iterator* it = db->NewIterator(ReadOptions());
  it->Seek(Key(2, 1));  // inside the deleted interval
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ(it->key().ToString(), Key(4, 1));
  it->Seek(Key(3, 1));
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ(it->key().ToString(), Key(4, 1));
  it->Seek(Key(4, 1));
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ(it->key().ToString(), Key(4, 1));
  it->Seek(Key(9, 1));
  ASSERT_TRUE(!it->Valid());
  ASSERT_OK(it->status());
  it->SeekToFirst();
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ(it->key().ToString(), Key(0, 1));
  it->SeekToLast();
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ(it->key().ToString(), Key(5, 1));
  delete it;

  // New writes inside the deleted interval create keys again.
  ASSERT_OK(db->Put(WriteOptions(), Key(2, 1), "new2"));
  ASSERT_OK(db->Put(WriteOptions(), Key(3, 1), "new3"));
  ASSERT_OK(db->Get(ReadOptions(), Key(2, 1), &v));
  ASSERT_EQ(v, "new2");
  std::vector<std::string> fwd2 = ForwardKeys(db, ReadOptions());
  std::vector<std::string> expected2 = {Key(0, 1), Key(2, 1), Key(3, 1),
                                        Key(4, 1), Key(5, 1)};
  ASSERT_TRUE(fwd2 == expected2);

  // A second range delete removes the recreated keys; outside stays.
  WriteBatch b2;
  b2.DeleteRange(Key(2, 1), Key(4, 1));
  ASSERT_OK(db->Write(WriteOptions(), &b2));
  ASSERT_TRUE(db->Get(ReadOptions(), Key(2, 1), &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), Key(3, 1), &v).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), Key(4, 1), &v));
}

TEST(RangeDeleteTestBase, InvalidRangeRejectsWholeBatch) {
  RangeDeleteTestBase t;
  t.OpenDb();
  DB* db = t.db;
  ASSERT_OK(db->Put(WriteOptions(), "keep", "v"));

  // Reversed interval inside a batch with ordinary writes: the whole
  // batch must fail and nothing in it may take effect.
  WriteBatch bad;
  bad.Put("good1", "x");
  bad.DeleteRange("z-begin", "a-end");
  bad.Put("good2", "y");
  Status s = db->Write(WriteOptions(), &bad);
  ASSERT_TRUE(!s.ok());
  ASSERT_TRUE(s.IsInvalidArgument());

  std::string v;
  ASSERT_OK(db->Get(ReadOptions(), "keep", &v));
  ASSERT_EQ(v, "v");
  ASSERT_TRUE(db->Get(ReadOptions(), "good1", &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), "good2", &v).IsNotFound());

  // Equal endpoints are also invalid (empty interval).
  WriteBatch equal;
  equal.DeleteRange("same", "same");
  s = db->Write(WriteOptions(), &equal);
  ASSERT_TRUE(s.IsInvalidArgument());
  ASSERT_TRUE(db->Get(ReadOptions(), "same", &v).IsNotFound());

  // The convenience DB::DeleteRange validates too.
  s = db->DeleteRange(WriteOptions(), "b", "a");
  ASSERT_TRUE(s.IsInvalidArgument());

  // The DB remains fully usable after the rejected batches.
  ASSERT_OK(db->Put(WriteOptions(), "after", "ok"));
  ASSERT_OK(db->Get(ReadOptions(), "after", &v));
  ASSERT_EQ(v, "ok");

  // A valid range in a later batch still works.
  ASSERT_OK(db->Put(WriteOptions(), "rk1", "1"));
  ASSERT_OK(db->DeleteRange(WriteOptions(), "rk0", "rk9"));
  ASSERT_TRUE(db->Get(ReadOptions(), "rk1", &v).IsNotFound());
}

TEST(RangeDeleteTestBase, BatchOrderingAndOverlappingRanges) {
  RangeDeleteTestBase t;
  t.OpenDb();
  DB* db = t.db;

  WriteBatch b;
  b.Put("k1", "v1");
  b.DeleteRange("k1", "k5");        // RT1 covers k1..k4 at seq base+1
  b.Put("k2", "after-range");      // later point at k2
  b.Delete("k3");                   // explicit delete
  b.DeleteRange("k2", "k3");        // RT2 covers only k2, newer than Put k2
  b.Put("k4", "final-k4");          // after RT1; outside RT2
  ASSERT_OK(db->Write(WriteOptions(), &b));

  std::string v;
  ASSERT_TRUE(db->Get(ReadOptions(), "k1", &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), "k2", &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), "k3", &v).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), "k4", &v));
  ASSERT_EQ(v, "final-k4");

  std::vector<std::string> keys = ForwardKeys(db, ReadOptions());
  ASSERT_EQ(keys.size(), 1u);
  ASSERT_EQ(keys[0], "k4");

  // Overlapping ranges in separate batches, with interspersed writes.
  WriteBatch b2;
  b2.Put("o1", "1");
  b2.Put("o2", "2");
  b2.Put("o3", "3");
  b2.Put("o4", "4");
  ASSERT_OK(db->Write(WriteOptions(), &b2));

  ASSERT_OK(db->DeleteRange(WriteOptions(), "o1", "o4"));  // removes o1..o3
  ASSERT_OK(db->Put(WriteOptions(), "o2", "reborn"));       // later write
  ASSERT_OK(db->DeleteRange(WriteOptions(), "o2", "o3"));   // removes o2 again
  ASSERT_OK(db->DeleteRange(WriteOptions(), "o3", "o5"));   // overlaps; o4 in [o3,o5)
  ASSERT_TRUE(db->Get(ReadOptions(), "o1", &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), "o2", &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), "o3", &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), "o4", &v).IsNotFound());
}

TEST(RangeDeleteTestBase, BinaryKeysAndDefaultComparator) {
  RangeDeleteTestBase t;
  t.OpenDb();
  DB* db = t.db;

  const std::string b1("\x00\x01\x02", 3);
  const std::string b2("\x00\xff", 2);
  const std::string b3("\xff\x00", 2);  // exclusive end
  const std::string b4("\xff\xff", 2);  // outside, must survive

  ASSERT_OK(db->Put(WriteOptions(), b1, "v1"));
  ASSERT_OK(db->Put(WriteOptions(), b2, "v2"));
  ASSERT_OK(db->Put(WriteOptions(), b3, "v3"));
  ASSERT_OK(db->Put(WriteOptions(), b4, "v4"));

  ASSERT_OK(db->DeleteRange(WriteOptions(), b1, b3));

  std::string v;
  ASSERT_TRUE(db->Get(ReadOptions(), b1, &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), b2, &v).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), b3, &v));
  ASSERT_EQ(v, "v3");
  ASSERT_OK(db->Get(ReadOptions(), b4, &v));
  ASSERT_EQ(v, "v4");

  std::vector<std::string> keys = ForwardKeys(db, ReadOptions());
  ASSERT_EQ(keys.size(), 2u);
  ASSERT_EQ(keys[0], b3);
  ASSERT_EQ(keys[1], b4);

  std::vector<std::string> rev = ReverseKeys(db, ReadOptions());
  ASSERT_EQ(rev.size(), 2u);
  ASSERT_EQ(rev[0], b4);
  ASSERT_EQ(rev[1], b3);

  // A range whose endpoints themselves contain NUL/high bytes.
  const std::string lo("\x00", 1);
  const std::string hi("\x01", 1);
  ASSERT_OK(db->Put(WriteOptions(), std::string("\x00", 1), "nul"));
  ASSERT_OK(db->Put(WriteOptions(), std::string("\x00\x00", 2), "nul00"));
  ASSERT_OK(db->DeleteRange(WriteOptions(), lo, hi));
  ASSERT_TRUE(db->Get(ReadOptions(), std::string("\x00", 1), &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), std::string("\x00\x00", 2), &v).IsNotFound());
  // b3 starts with 0xff and is unaffected.
  ASSERT_OK(db->Get(ReadOptions(), b3, &v));
}

TEST(RangeDeleteTestBase, SnapshotIsolationAndCompaction) {
  RangeDeleteTestBase t;
  t.OpenDb();
  DB* db = t.db;

  const int N = 100;
  WriteBatch setup;
  for (int i = 0; i < N; ++i) {
    setup.Put(Key(i, 3), "value-" + std::to_string(i));
  }
  ASSERT_OK(db->Write(WriteOptions(), &setup));

  const Snapshot* snap = db->GetSnapshot();

  // Range delete [k010, k090) and a later write inside the interval.
  ASSERT_OK(db->DeleteRange(WriteOptions(), Key(10, 3), Key(90, 3)));
  ASSERT_OK(db->Put(WriteOptions(), Key(55, 3), "revived-55"));

  std::string v;
  ASSERT_OK(db->Get(ReadOptions(), Key(0, 3), &v));
  ASSERT_EQ(v, "value-0");
  ASSERT_TRUE(db->Get(ReadOptions(), Key(10, 3), &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), Key(89, 3), &v).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), Key(90, 3), &v));
  ASSERT_EQ(v, "value-90");
  ASSERT_OK(db->Get(ReadOptions(), Key(99, 3), &v));
  ASSERT_EQ(v, "value-99");
  ASSERT_OK(db->Get(ReadOptions(), Key(55, 3), &v));
  ASSERT_EQ(v, "revived-55");

  // The snapshot still sees the complete original view, including k055.
  ReadOptions snap_ro;
  snap_ro.snapshot = snap;
  ASSERT_EQ(CountRange(db, snap_ro, Key(0, 3), Key(N, 3)), N);
  ASSERT_OK(db->Get(snap_ro, Key(55, 3), &v));
  ASSERT_EQ(v, "value-55");
  ASSERT_OK(db->Get(snap_ro, Key(10, 3), &v));
  ASSERT_EQ(v, "value-10");

  // Compaction while the old snapshot is held must preserve its view.
  FullCompact(db);
  ASSERT_EQ(CountRange(db, snap_ro, Key(0, 3), Key(N, 3)), N);
  ASSERT_OK(db->Get(snap_ro, Key(55, 3), &v));
  ASSERT_EQ(v, "value-55");

  db->ReleaseSnapshot(snap);

  // After releasing the snapshot, repeated compaction clears the old
  // records; the post-delete write at k055 survives.
  FullCompact(db);
  FullCompact(db);

  ASSERT_TRUE(db->Get(ReadOptions(), Key(10, 3), &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), Key(89, 3), &v).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), Key(55, 3), &v));
  ASSERT_EQ(v, "revived-55");
  ASSERT_OK(db->Get(ReadOptions(), Key(90, 3), &v));
  ASSERT_EQ(v, "value-90");
  ASSERT_EQ(CountRange(db, ReadOptions(), Key(0, 3), Key(N, 3)),
            N - (90 - 10) + 1);  // 80 deleted; k055 recreated
}

TEST(RangeDeleteTestBase, SpansMultipleSstFilesAndRoundsOfCompaction) {
  Options opts;
  opts.create_if_missing = true;
  opts.compression = kNoCompression;
  opts.write_buffer_size = 64 << 10;  // force many small memtables/SSTs
  RangeDeleteTestBase t;
  t.options = opts;
  t.OpenDb();
  DB* db = t.db;

  const int N = 3000;
  // Write in disjoint groups and flush each group to its own SST so the
  // range deletion genuinely spans multiple existing table files.
  const int GROUPS = 6;
  const int PER_GROUP = N / GROUPS;
  for (int g = 0; g < GROUPS; ++g) {
    WriteBatch b;
    for (int i = g * PER_GROUP; i < (g + 1) * PER_GROUP; ++i) {
      b.Put(Key(i, 5), std::string(120, 'x') + std::to_string(i));
    }
    ASSERT_OK(db->Write(WriteOptions(), &b));
    ASSERT_OK(reinterpret_cast<DBImpl*>(db)->TEST_CompactMemTable());
  }

  int total_files = 0;
  for (int level = 0; level < config::kNumLevels; ++level) {
    std::string prop = "leveldb.num-files-at-level" + std::to_string(level);
    std::string num;
    if (db->GetProperty(prop, &num)) {
      total_files += atoi(num.c_str());
    }
  }
  ASSERT_GE(total_files, GROUPS);

  const Snapshot* snap = db->GetSnapshot();

  ASSERT_OK(db->DeleteRange(WriteOptions(), Key(500, 5), Key(2500, 5)));

  // Current reads are correct immediately (memtable tombstone + SST data).
  std::string v;
  ASSERT_TRUE(db->Get(ReadOptions(), Key(500, 5), &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), Key(1500, 5), &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), Key(2499, 5), &v).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), Key(499, 5), &v));
  ASSERT_OK(db->Get(ReadOptions(), Key(2500, 5), &v));
  ASSERT_EQ(CountRange(db, ReadOptions(), Key(500, 5), Key(2500, 5)), 0);

  // Old snapshot still sees everything across the many files.
  ReadOptions ro;
  ro.snapshot = snap;
  ASSERT_EQ(CountRange(db, ro, Key(0, 5), Key(N, 5)), N);

  // Several rounds of full compaction: the range tombstone must propagate
  // and covered records must be reclaimed, without reappearing.
  for (int round = 0; round < 3; ++round) {
    FullCompact(db);
    ASSERT_EQ(CountRange(db, ReadOptions(), Key(500, 5), Key(2500, 5)), 0);
    ASSERT_EQ(CountRange(db, ro, Key(0, 5), Key(N, 5)), N);
  }

  db->ReleaseSnapshot(snap);
  FullCompact(db);
  FullCompact(db);

  ASSERT_EQ(CountRange(db, ReadOptions(), Key(500, 5), Key(2500, 5)), 0);
  ASSERT_EQ(CountRange(db, ReadOptions(), Key(0, 5), Key(500, 5)), 500);
  ASSERT_EQ(CountRange(db, ReadOptions(), Key(2500, 5), Key(N, 5)), N - 2500);

  // Restart: tombstones live in SSTs now; semantics must survive reopen.
  t.Reopen();
  db = t.db;
  ASSERT_EQ(CountRange(db, ReadOptions(), Key(500, 5), Key(2500, 5)), 0);
  ASSERT_TRUE(db->Get(ReadOptions(), Key(1234, 5), &v).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), Key(10, 5), &v));
  ASSERT_OK(db->Get(ReadOptions(), Key(2999, 5), &v));

  // New writes in the long-deleted interval work after restart.
  ASSERT_OK(db->Put(WriteOptions(), Key(1234, 5), "fresh-after-restart"));
  ASSERT_OK(db->Get(ReadOptions(), Key(1234, 5), &v));
  ASSERT_EQ(v, "fresh-after-restart");
  FullCompact(db);
  t.Reopen();
  db = t.db;
  ASSERT_OK(db->Get(ReadOptions(), Key(1234, 5), &v));
  ASSERT_EQ(v, "fresh-after-restart");
  ASSERT_TRUE(db->Get(ReadOptions(), Key(1235, 5), &v).IsNotFound());
}

TEST(RangeDeleteTestBase, RestartAndWalReplay) {
  RangeDeleteTestBase t;
  t.OpenDb();
  DB* db = t.db;

  for (int i = 0; i < 50; ++i) {
    ASSERT_OK(db->Put(t.SyncWrite(), "rk-" + Key(i, 3), "v"));
  }
  WriteBatch b;
  b.Put("survive-put", "yes");
  b.DeleteRange("rk-000", "rk-050");
  ASSERT_OK(db->Write(t.SyncWrite(), &b));

  t.Close();
  t.OpenDb();
  db = t.db;

  std::string v;
  ASSERT_OK(db->Get(ReadOptions(), "survive-put", &v));
  ASSERT_EQ(v, "yes");
  ASSERT_TRUE(db->Get(ReadOptions(), "rk-000", &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), "rk-025", &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), "rk-049", &v).IsNotFound());

  FullCompact(db);
  t.Close();
  t.OpenDb();
  db = t.db;
  ASSERT_TRUE(db->Get(ReadOptions(), "rk-025", &v).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), "survive-put", &v));

  // The database is still writable after all the reopen/compact cycles.
  ASSERT_OK(db->DeleteRange(t.SyncWrite(), "new-a", "new-z"));
  ASSERT_OK(db->Put(t.SyncWrite(), "new-m", "ok"));
  ASSERT_OK(db->Get(ReadOptions(), "new-m", &v));
  ASSERT_EQ(v, "ok");
}

TEST(RangeDeleteTestBase, PointIterSeekConsistency) {
  RangeDeleteTestBase t;
  t.OpenDb();
  DB* db = t.db;

  WriteBatch setup;
  for (int i = 0; i < 200; ++i) {
    setup.Put(Key(i, 4), "v" + std::to_string(i));
  }
  ASSERT_OK(db->Write(WriteOptions(), &setup));
  FullCompact(db);

  // Delete a middle interval and add a few overwrites.
  WriteBatch b;
  b.DeleteRange(Key(40, 4), Key(160, 4));
  b.Put(Key(100, 4), "overwrite-100");  // after RT in batch order => wins
  ASSERT_OK(db->Write(WriteOptions(), &b));
  std::string v;
  ASSERT_OK(db->Get(ReadOptions(), Key(100, 4), &v));
  ASSERT_EQ(v, "overwrite-100");
  ASSERT_TRUE(db->Get(ReadOptions(), Key(99, 4), &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), Key(159, 4), &v).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), Key(39, 4), &v));
  ASSERT_OK(db->Get(ReadOptions(), Key(160, 4), &v));

  FullCompact(db);

  std::vector<std::string> fwd = ForwardKeys(db, ReadOptions());
  std::vector<std::string> rev = ReverseKeys(db, ReadOptions());
  ASSERT_EQ(fwd.size(), rev.size());
  for (size_t i = 0; i < fwd.size(); ++i) {
    ASSERT_EQ(fwd[i], rev[fwd.size() - 1 - i]);
  }
  // Expected surviving keys: k0000..k0039 (40), k0100 (overwrite),
  // k0160..k0199 (40) => 81.
  ASSERT_EQ(fwd.size(), 81u);
  ASSERT_EQ(fwd[39], Key(39, 4));
  ASSERT_EQ(fwd[40], Key(100, 4));
  ASSERT_EQ(fwd[41], Key(160, 4));

  // Every iterator key/value agrees with point Get and Seek-to-key.
  Iterator* it = db->NewIterator(ReadOptions());
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    std::string got;
    Status s = db->Get(ReadOptions(), it->key(), &got);
    ASSERT_OK(s);
    ASSERT_EQ(got, it->value().ToString());

    Iterator* seeker = db->NewIterator(ReadOptions());
    seeker->Seek(it->key());
    ASSERT_TRUE(seeker->Valid());
    ASSERT_EQ(seeker->key().ToString(), it->key().ToString());
    delete seeker;
  }
  delete it;

  // Seek to every deleted boundary lands on the next surviving key.
  Iterator* probe = db->NewIterator(ReadOptions());
  probe->Seek(Key(0, 4));
  ASSERT_TRUE(probe->Valid());
  ASSERT_EQ(probe->key().ToString(), Key(0, 4));
  probe->Seek(Key(40, 4));
  ASSERT_TRUE(probe->Valid());
  ASSERT_EQ(probe->key().ToString(), Key(100, 4));
  probe->Seek(Key(101, 4));
  ASSERT_TRUE(probe->Valid());
  ASSERT_EQ(probe->key().ToString(), Key(160, 4));
  probe->Seek(Key(199, 4));
  ASSERT_TRUE(probe->Valid());
  ASSERT_EQ(probe->key().ToString(), Key(199, 4));
  delete probe;
}

TEST(RangeDeleteTestBase, ConcurrentWritersReadersAndCompaction) {
  RangeDeleteTestBase t;
  t.OpenDb();
  DB* db = t.db;

  const int N = 2000;
  {
    WriteBatch b;
    for (int i = 0; i < N; ++i) {
      b.Put(Key(i, 5), "initial-" + std::to_string(i));
    }
    ASSERT_OK(db->Write(WriteOptions(), &b));
  }
  const Snapshot* initial_snap = db->GetSnapshot();

  std::atomic<bool> readers_done(false);
  std::vector<std::thread> workers;

  const int kWriters = 6;
  for (int w = 0; w < kWriters; ++w) {
    workers.emplace_back([db, w, N]() {
      for (int iter = 0; iter < 150; ++iter) {
        WriteBatch b;
        int center = (w * 137 + iter * 7) % N;
        b.Put(Key(center, 5), "w");
        b.Delete(Key((center + 1) % N, 5));
        int lo = (center + 10) % (N - 200);
        int hi = lo + 100 + (iter % 50);  // always lo < hi < N
        b.DeleteRange(Key(lo, 5), Key(hi, 5));
        b.Put(Key(lo + 5, 5), "after-range");
        Status s = db->Write(WriteOptions(), &b);
        ASSERT_TRUE(s.ok());
      }
    });
  }

  workers.emplace_back([db]() {
    for (int i = 0; i < 6; ++i) {
      db->CompactRange(NULL, NULL);
    }
  });

  const int kReaders = 4;
  for (int r = 0; r < kReaders; ++r) {
    workers.emplace_back([db, r, N, &readers_done]() {
      for (int i = 0; i < 120; ++i) {
        std::string v;
        Status s = db->Get(ReadOptions(), Key((r * 37 + i * 13) % N, 5), &v);
        ASSERT_TRUE(s.ok() || s.IsNotFound());

        Iterator* it = db->NewIterator(ReadOptions());
        std::string prev;
        int count = 0;
        for (it->SeekToFirst(); it->Valid(); it->Next()) {
          if (count > 0) {
            ASSERT_LT(ByteCmp()->Compare(prev, it->key()), 0);
          }
          prev = it->key().ToString();
          ++count;
          if (count > 4000) break;
        }
        ASSERT_OK(it->status());
        delete it;
      }
      (void)readers_done;
    });
  }

  for (size_t i = 0; i < workers.size(); ++i) {
    workers[i].join();
  }

  // The snapshot taken before all concurrent activity must still present
  // the complete initial view, even though compactions ran concurrently.
  ReadOptions ro;
  ro.snapshot = initial_snap;
  ASSERT_EQ(CountRange(db, ro, Key(0, 5), Key(N, 5)), N);
  std::string v;
  ASSERT_OK(db->Get(ro, Key(1234, 5), &v));
  ASSERT_EQ(v, "initial-1234");
  db->ReleaseSnapshot(initial_snap);

  FullCompact(db);
  t.Reopen();
  db = t.db;
  ASSERT_OK(db->Put(WriteOptions(), "post-concurrent", "ok"));
  ASSERT_OK(db->DeleteRange(WriteOptions(), "pc-a", "pc-z"));
  ASSERT_OK(db->Get(ReadOptions(), "post-concurrent", &v));
  ASSERT_EQ(v, "ok");
}

TEST(RangeDeleteTestBase, CppConvenienceAndCAPI) {
  RangeDeleteTestBase t;
  t.OpenDb();
  DB* db = t.db;

  ASSERT_OK(db->Put(WriteOptions(), "c-rk0", "0"));
  ASSERT_OK(db->Put(WriteOptions(), "c-rk5", "5"));
  ASSERT_OK(db->Put(WriteOptions(), "c-rk8", "8"));
  ASSERT_OK(db->DeleteRange(WriteOptions(), "c-rk0", "c-rk9"));
  std::string v;
  ASSERT_TRUE(db->Get(ReadOptions(), "c-rk5", &v).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), "c-rk8", &v).IsNotFound());

  // C API through the same implementation.
  std::string cdir = t.dir + "_capi";
  DestroyDB(cdir, Options());
  leveldb_options_t* opts = leveldb_options_create();
  leveldb_options_set_create_if_missing(opts, 1);
  char* err = NULL;
  leveldb_t* ldb = leveldb_open(opts, cdir.c_str(), &err);
  ASSERT_TRUE(err == NULL);
  if (err != NULL) leveldb_free(err);

  leveldb_writeoptions_t* wopts = leveldb_writeoptions_create();
  leveldb_put(ldb, wopts, "rk0", 3, "v0", 2, &err);
  ASSERT_TRUE(err == NULL);
  if (err) leveldb_free(err);
  leveldb_put(ldb, wopts, "rk5", 3, "v5", 2, &err);
  ASSERT_TRUE(err == NULL);
  if (err) leveldb_free(err);

  leveldb_writebatch_t* wb = leveldb_writebatch_create();
  leveldb_writebatch_put(wb, "rk1", 3, "v1", 2);
  leveldb_writebatch_delete_range(wb, "rk0", 3, "rk9", 3);
  leveldb_write(ldb, wopts, wb, &err);
  ASSERT_TRUE(err == NULL);
  if (err) leveldb_free(err);
  leveldb_writebatch_destroy(wb);

  size_t vlen = 0;
  char* got = leveldb_get(ldb, leveldb_readoptions_create(), "rk5", 3,
                          &vlen, &err);
  ASSERT_TRUE(got == NULL);  // deleted by the batch range
  ASSERT_TRUE(err == NULL);
  if (err) leveldb_free(err);
  leveldb_free(got);

  // C convenience range delete with an invalid interval reports an error.
  leveldb_delete_range(ldb, wopts, "z", 1, "a", 1, &err);
  ASSERT_TRUE(err != NULL);
  leveldb_free(err);
  err = NULL;

  leveldb_writeoptions_destroy(wopts);
  leveldb_close(ldb);
  leveldb_options_destroy(opts);
  DestroyDB(cdir, Options());
}

// Simulate an abrupt process exit after a successful synchronous range
// delete (forked child never closes the DB), plus a torn/incomplete WAL
// tail appended to a log after a clean close.
TEST(RangeDeleteTestBase, CrashExitAndTornWalTail) {
  const std::string dir = test::TmpDir() + "/range_delete_crash";
  DestroyDB(dir, Options());
  Options opts;
  opts.create_if_missing = true;
  opts.compression = kNoCompression;

  const std::string kRk0 = "rk-000";
  const std::string kRk500 = "rk-500";
  const std::string kRk998 = "rk-998";
  const std::string kOutsideBefore = "raa-before";
  const std::string kOutsideAfter = "rk-zzz-after";
  const std::string kCk500 = "ck-500";

  // Phase 1: baseline data + one synced range delete, clean close.
  {
    DB* db = NULL;
    ASSERT_OK(DB::Open(opts, dir, &db));
    WriteOptions sync;
    sync.sync = true;
    ASSERT_OK(db->Put(sync, kRk0, "v0"));
    ASSERT_OK(db->Put(sync, kRk500, "v500"));
    ASSERT_OK(db->Put(sync, kRk998, "v998"));
    ASSERT_OK(db->Put(sync, kOutsideBefore, "keep-before"));
    ASSERT_OK(db->Put(sync, kOutsideAfter, "keep-after"));
    ASSERT_OK(db->Put(sync, kCk500, "ck"));
    WriteBatch b;
    b.Put("persist-put", "pv");
    b.DeleteRange("rk-000", "rk-999");
    ASSERT_OK(db->Write(sync, &b));
    delete db;
  }

  // Phase 2: forked child reopens, commits a synced range delete and exits
  // abruptly without closing the DB (no destructors, no flush).
  pid_t pid = fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    DB* db = NULL;
    Status s = DB::Open(opts, dir, &db);
    if (!s.ok()) {
      _exit(10);
    }
    WriteOptions sync;
    sync.sync = true;
    WriteBatch b;
    b.Put("after-crash-put", "cv");
    b.DeleteRange("ck-000", "ck-999");
    s = db->Write(sync, &b);
    if (!s.ok()) {
      _exit(11);
    }
    _exit(42);
  }
  int child_status = 0;
  ASSERT_EQ(waitpid(pid, &child_status, 0), pid);
  ASSERT_TRUE(WIFEXITED(child_status));
  ASSERT_EQ(WEXITSTATUS(child_status), 42);

  // Phase 3: parent reopens; both the phase-1 and the crash-child commits
  // must survive.
  {
    DB* db = NULL;
    ASSERT_OK(DB::Open(opts, dir, &db));
    std::string v;
    ASSERT_OK(db->Get(ReadOptions(), "persist-put", &v));
    ASSERT_EQ(v, "pv");
    ASSERT_OK(db->Get(ReadOptions(), "after-crash-put", &v));
    ASSERT_EQ(v, "cv");
    ASSERT_TRUE(db->Get(ReadOptions(), kRk0, &v).IsNotFound());
    ASSERT_TRUE(db->Get(ReadOptions(), kRk500, &v).IsNotFound());
    ASSERT_TRUE(db->Get(ReadOptions(), kRk998, &v).IsNotFound());
    ASSERT_TRUE(db->Get(ReadOptions(), kCk500, &v).IsNotFound());
    ASSERT_OK(db->Get(ReadOptions(), kOutsideBefore, &v));
    ASSERT_EQ(v, "keep-before");
    ASSERT_OK(db->Get(ReadOptions(), kOutsideAfter, &v));
    ASSERT_EQ(v, "keep-after");
    delete db;
  }

  // Phase 4: a fresh synced batch then clean close, followed by appending a
  // truncated physical log record for a batch that never completed.
  // Use fixed-width decimal keys so the byte-wise [begin,end) interval is
  // contiguous in numeric order.
  {
    DB* db = NULL;
    ASSERT_OK(DB::Open(opts, dir, &db));
    WriteOptions sync;
    sync.sync = true;
    WriteBatch setup;
    setup.Put("tr-0001", "a");
    setup.Put("tr-0500", "b");
    setup.Put("tr-0999", "c");
    ASSERT_OK(db->Write(sync, &setup));
    WriteBatch committed;
    committed.Put("b2-committed", "yes");
    committed.DeleteRange("tr-0000", "tr-1000");
    ASSERT_OK(db->Write(sync, &committed));
    delete db;
  }

  // Locate the newest .log file.
  std::vector<std::string> children;
  ASSERT_OK(Env::Default()->GetChildren(dir, &children));
  std::string newest_log;
  uint64_t newest_num = 0;
  for (size_t i = 0; i < children.size(); ++i) {
    uint64_t number;
    FileType type;
    if (ParseFileName(children[i], &number, &type) && type == kLogFile &&
        number >= newest_num) {
      newest_num = number;
      newest_log = dir + "/" + children[i];
    }
  }
  ASSERT_TRUE(!newest_log.empty());

  // Craft a complete WriteBatch payload for the "torn" batch and emit only
  // a header plus part of its payload with the length claiming the full
  // record: the log reader must treat it as an incomplete tail record and
  // ignore the whole batch.
  WriteBatch torn;
  torn.Put("torn-should-not-exist", "tv");
  torn.DeleteRange("tor-begin", "tor-end");
  Slice payload = WriteBatchInternal::Contents(&torn);
  char header[log::kHeaderSize];
  const char record_type = static_cast<char>(log::kFullType);
  uint32_t type_crc = crc32c::Value(&record_type, 1);
  uint32_t crc = crc32c::Mask(crc32c::Extend(type_crc, payload.data(),
                                             payload.size()));
  EncodeFixed32(header, crc);
  header[4] = static_cast<char>(payload.size() & 0xff);
  header[5] = static_cast<char>((payload.size() >> 8) & 0xff);
  header[6] = record_type;

  int fd = open(newest_log.c_str(), O_WRONLY | O_APPEND);
  ASSERT_GE(fd, 0);
  ssize_t w = write(fd, header, sizeof(header));
  ASSERT_EQ(w, static_cast<ssize_t>(sizeof(header)));
  size_t partial = payload.size() / 2;
  w = write(fd, payload.data(), partial);
  ASSERT_EQ(w, static_cast<ssize_t>(partial));
  close(fd);

  // Phase 5: reopen.  The committed batches are present; the torn tail
  // batch has no effect; the DB opens and serves writes.
  Options reopen_opts = opts;
  reopen_opts.paranoid_checks = false;
  {
    DB* db = NULL;
    Status s = DB::Open(reopen_opts, dir, &db);
    ASSERT_OK(s);
    std::string v;
    ASSERT_OK(db->Get(ReadOptions(), "b2-committed", &v));
    ASSERT_EQ(v, "yes");
    ASSERT_TRUE(db->Get(ReadOptions(), "tr-0001", &v).IsNotFound());
    ASSERT_TRUE(db->Get(ReadOptions(), "tr-0500", &v).IsNotFound());
    ASSERT_TRUE(db->Get(ReadOptions(), "tr-0999", &v).IsNotFound());
    ASSERT_TRUE(db->Get(ReadOptions(), "torn-should-not-exist", &v).IsNotFound());
    ASSERT_OK(db->Put(WriteOptions(), "after-torn", "ok"));
    ASSERT_OK(db->Get(ReadOptions(), "after-torn", &v));
    ASSERT_EQ(v, "ok");
    delete db;
  }
  DestroyDB(dir, Options());
}

TEST(RangeDeleteTestBase, FilterPolicyAndBlockCache) {
  RangeDeleteTestBase t;
  const FilterPolicy* filter = NewBloomFilterPolicy(10);
  Cache* cache = NewLRUCache(1 << 20);
  t.options.filter_policy = filter;
  t.options.block_cache = cache;
  t.OpenDb();
  DB* db = t.db;

  WriteBatch setup;
  for (int i = 0; i < 500; ++i) {
    setup.Put(Key(i, 4), "v" + std::to_string(i));
  }
  ASSERT_OK(db->Write(WriteOptions(), &setup));
  FullCompact(db);

  ASSERT_OK(db->DeleteRange(WriteOptions(), Key(100, 4), Key(400, 4)));
  FullCompact(db);

  std::string v;
  for (int i = 0; i < 500; ++i) {
    Status s = db->Get(ReadOptions(), Key(i, 4), &v);
    if (i >= 100 && i < 400) {
      ASSERT_TRUE(s.IsNotFound());
    } else {
      ASSERT_OK(s);
      ASSERT_EQ(v, "v" + std::to_string(i));
    }
  }
  ASSERT_EQ(CountRange(db, ReadOptions(), Key(100, 4), Key(400, 4)), 0);
  ASSERT_EQ(CountRange(db, ReadOptions(), Key(0, 4), Key(500, 4)), 200);

  t.Close();
  delete cache;
  delete filter;
}

// The mandatory budget/load test: 100000 contiguous 64-byte keys with
// 256-byte values already in SSTs; one synchronous DeleteRange covering all
// of them must add at most 1 MiB to the WAL.  A pre-delete snapshot keeps
// all keys; the current view is empty afterwards.
TEST(RangeDeleteTestBase, WalBudget100k) {
  RangeDeleteTestBase t;
  t.EnableWalCounting();
  t.OpenDb();
  DB* db = t.db;

  const int N = 100000;

  // Persist the load with one foreground batch, then compact everything to
  // SST files and quiesce background work.
  {
    WriteBatch load;
    for (int i = 0; i < N; ++i) {
      load.Put(LoadKey(i), LoadValue(i));
    }
    load.Put("aaa-outside-before", "sentinel-before");
    load.Put("zzz-outside-after", "sentinel-after");
    ASSERT_OK(db->Write(WriteOptions(), &load));
  }
  FullCompact(db);
  FullCompact(db);

  const Snapshot* before_snapshot = db->GetSnapshot();

  // Sanity: snapshot sees the full load before the measured delete.
  ReadOptions snap_ro;
  snap_ro.snapshot = before_snapshot;
  ASSERT_EQ(CountRange(db, snap_ro, LoadKey(0), LoadKey(N), true), N);

  // Measure exactly the WAL bytes charged by the single sync range delete.
  t.wal_env->wal_bytes.store(0, std::memory_order_relaxed);
  uint64_t start_micros = Env::Default()->NowMicros();

  WriteBatch range_batch;
  range_batch.DeleteRange(LoadKey(0), LoadKey(N));
  WriteOptions sync;
  sync.sync = true;
  Status s = db->Write(sync, &range_batch);

  uint64_t elapsed_micros = Env::Default()->NowMicros() - start_micros;
  uint64_t wal_bytes = t.wal_env->wal_bytes.load(std::memory_order_relaxed);
  ASSERT_OK(s);

  fprintf(stderr,
          "[WalBudget100k] sync DeleteRange over %d x 64B keys "
          "charged %llu WAL bytes in %llu us (limit 1048576)\n",
          N,
          (unsigned long long)wal_bytes,
          (unsigned long long)elapsed_micros);
  ASSERT_LE(wal_bytes, static_cast<uint64_t>(1 << 20));

  // The pre-delete snapshot still reads every original key and value.
  ASSERT_EQ(CountRange(db, snap_ro, LoadKey(0), LoadKey(N), true), N);
  std::string value;
  ASSERT_OK(db->Get(snap_ro, LoadKey(0), &value));
  ASSERT_EQ(value.size(), static_cast<size_t>(256));
  ASSERT_EQ(value[0], static_cast<char>('A'));
  ASSERT_OK(db->Get(snap_ro, LoadKey(N - 1), &value));
  ASSERT_EQ(value.size(), static_cast<size_t>(256));

  // Current reads are empty across the whole interval, including boundary
  // point lookups.
  ASSERT_EQ(CountRange(db, ReadOptions(), LoadKey(0), LoadKey(N)), 0);
  ASSERT_TRUE(db->Get(ReadOptions(), LoadKey(0), &value).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), LoadKey(1), &value).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), LoadKey(50000), &value).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), LoadKey(N - 1), &value).IsNotFound());

  // Keys outside the interval are untouched.
  ASSERT_OK(db->Get(ReadOptions(), "aaa-outside-before", &value));
  ASSERT_EQ(value, "sentinel-before");
  ASSERT_OK(db->Get(ReadOptions(), "zzz-outside-after", &value));
  ASSERT_EQ(value, "sentinel-after");

  db->ReleaseSnapshot(before_snapshot);

  // After snapshot release, compaction reclaims the old records and the
  // result survives reopen (range tombstone persisted in SSTs).
  FullCompact(db);
  FullCompact(db);
  ASSERT_EQ(CountRange(db, ReadOptions(), LoadKey(0), LoadKey(N)), 0);

  t.Reopen();
  db = t.db;
  ASSERT_EQ(CountRange(db, ReadOptions(), LoadKey(0), LoadKey(N)), 0);
  ASSERT_TRUE(db->Get(ReadOptions(), LoadKey(50000), &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), "zzz-outside-after", &value));
  ASSERT_EQ(value, "sentinel-after");
}

}  // namespace leveldb

int main(int argc, char** argv) {
  (void)argc;
  (void)argv;
  return leveldb::test::RunAllTests();
}
