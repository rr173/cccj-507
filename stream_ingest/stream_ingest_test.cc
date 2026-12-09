// Copyright (c) 2024 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
//
// Repeatable tests for leveldb::StreamIngest().  Build/run via the
// stream_ingest/Makefile or run_tests.sh.
//
// The SST builder helper path comes from the INGEST_HELPER environment
// variable when set, otherwise from a "leveldb_ingest_helper" binary next to
// this test executable.  The hard-crash tests use a second helper binary,
// "ingest_crash_child", located the same way (INGEST_CRASH_CHILD).

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <functional>
#include <string>
#include <vector>

#include "leveldb/db.h"
#include "leveldb/env.h"
#include "leveldb/iterator.h"
#include "leveldb/options.h"
#include "leveldb/slice.h"
#include "leveldb/status.h"
#include "stream_ingest/include/stream_ingest/stream_ingest.h"
#include "util/testharness.h"

namespace leveldb {

namespace {

// Resident set size in KiB for one process (Linux /proc/<pid>/statm).
long ReadRssKb(pid_t pid) {
  char path[64];
  snprintf(path, sizeof(path), "/proc/%d/statm", static_cast<int>(pid));
  int fd = open(path, O_RDONLY);
  if (fd < 0) return -1;
  char buf[128];
  ssize_t n = read(fd, buf, sizeof(buf) - 1);
  close(fd);
  if (n <= 0) return -1;
  buf[n] = '\0';
  long size_pages = 0, resident_pages = 0;
  if (sscanf(buf, "%ld %ld", &size_pages, &resident_pages) != 2) return -1;
  long page_kb = sysconf(_SC_PAGESIZE) / 1024;
  return resident_pages * page_kb;
}

std::string Key(int i, int width = 4) {
  char buf[32];
  snprintf(buf, sizeof(buf), "k%0*d", width, i);
  return buf;
}

// Key/value naming used by ingest_crash_child.cc, kept in sync with it.
std::string CrashKey(int i) {
  char buf[32];
  snprintf(buf, sizeof(buf), "ingest/%04d", i);
  return buf;
}
std::string CrashValue(int i) {
  char buf[32];
  snprintf(buf, sizeof(buf), "bulk-value-%04d", i);
  return buf;
}

// Deterministic high-entropy bytes (LCG): hard to compress, independent per
// record, owned by the caller (mimics generated calibration values).
std::string Value(int seed, size_t size) {
  std::string out(size, '\0');
  uint32_t x = static_cast<uint32_t>(seed) * 2654435761u + 12345u;
  for (size_t i = 0; i < size; ++i) {
    x = x * 1103515245u + 12345u;
    out[i] = static_cast<char>((x >> 16) & 0xff);
  }
  return out;
}

// Producer for the inclusive range [lo, hi).  Only ever holds one record.
class RangeSource {
 public:
  RangeSource(int lo, int hi, size_t value_size)
      : next_(lo), hi_(hi), value_size_(value_size) { }
  Status operator()(Slice* k, Slice* v, bool* done) {
    if (next_ >= hi_) { *done = true; return Status::OK(); }
    key_ = Key(next_);
    val_ = Value(next_, value_size_);
    *k = key_;
    *v = val_;
    ++next_;
    return Status::OK();
  }
 private:
  int next_, hi_;
  size_t value_size_;
  std::string key_, val_;
};

class IngestTest {
 public:
  IngestTest() {
    root_ = test::TmpDir() + "/stream_ingest_test";
    Env::Default()->CreateDir(root_);  // OK if it already exists
    DestroyDB(root_, Options());
    Env::Default()->CreateDir(root_);
    const char* h = getenv("INGEST_HELPER");
    helper_ = (h != NULL && *h != '\0') ? std::string(h) : Sibling("leveldb_ingest_helper");
    const char* c = getenv("INGEST_CRASH_CHILD");
    crash_child_ = (c != NULL && *c != '\0') ? std::string(c) : Sibling("ingest_crash_child");
  }

  ~IngestTest() { DestroyDB(root_, Options()); }

  static std::string Sibling(const std::string& name) {
    char exe[4096];
    ssize_t n = readlink("/proc/self/exe", exe, sizeof(exe) - 1);
    if (n <= 0) return name;
    exe[n] = '\0';
    std::string p(exe);
    size_t slash = p.find_last_of('/');
    return (slash == std::string::npos) ? name : p.substr(0, slash + 1) + name;
  }

  std::string Path(const std::string& name) { return root_ + "/" + name; }

  DB* Open(const std::string& name, bool create = true) {
    const std::string db_path = Path(name);
    // Each named database lives in its own subdirectory; destroy any residue
    // from a previous test run there (DestroyDB is not recursive, so wiping
    // the parent root_ would not reach these subdirectories).
    if (create) {
      DestroyDB(db_path, Options());
    }
    Env::Default()->CreateDir(db_path);  // single level under root_
    DB* db = NULL;
    Options o;
    o.create_if_missing = create;
    ASSERT_OK(DB::Open(o, db_path, &db));
    return db;
  }

  StreamIngestOptions IOptions() {
    StreamIngestOptions io;
    io.helper_path = helper_;
    return io;
  }

  static int ScanCount(DB* db) {
    Iterator* it = db->NewIterator(ReadOptions());
    int n = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next()) ++n;
    delete it;
    return n;
  }

  std::string root_;
  std::string helper_;
  std::string crash_child_;
};

TEST(IngestTest, BasicAtomicLoadAndUntouchedKeys) {
  DB* db = Open("t1");
  WriteOptions sync; sync.sync = true;
  ASSERT_OK(db->Put(sync, "keep/001", "v1"));
  ASSERT_OK(db->Put(sync, "keep/002", "v2"));
  ASSERT_OK(db->Put(sync, Key(10), "old-overwrite"));

  ASSERT_OK(StreamIngest(db, RangeSource(0, 1000, 64), IOptions()));

  std::string val;
  for (int i = 0; i < 1000; ++i) {
    ASSERT_OK(db->Get(ReadOptions(), Key(i), &val));
    ASSERT_EQ(Value(i, 64), val);
  }
  ASSERT_OK(db->Get(ReadOptions(), Key(10), &val));
  ASSERT_EQ(Value(10, 64), val);              // pre-load overwrite loses
  ASSERT_OK(db->Get(ReadOptions(), "keep/001", &val));
  ASSERT_EQ("v1", val);                        // untouched
  ASSERT_OK(db->Get(ReadOptions(), "keep/002", &val));
  ASSERT_EQ("v2", val);
  ASSERT_EQ(1002, ScanCount(db));
  delete db;
}

TEST(IngestTest, ForwardAndBackwardIterationAreConsistent) {
  DB* db = Open("t2");
  ASSERT_OK(StreamIngest(db, RangeSource(0, 500, 32), IOptions()));

  Iterator* it = db->NewIterator(ReadOptions());
  std::vector<std::string> forward;
  for (it->SeekToFirst(); it->Valid(); it->Next())
    forward.push_back(it->key().ToString());
  ASSERT_EQ(500u, forward.size());
  for (size_t i = 1; i < forward.size(); ++i)
    ASSERT_LT(forward[i - 1], forward[i]);

  std::vector<std::string> backward;
  for (it->SeekToLast(); it->Valid(); it->Prev())
    backward.push_back(it->key().ToString());
  ASSERT_EQ(forward.size(), backward.size());
  std::reverse(backward.begin(), backward.end());
  for (size_t i = 0; i < forward.size(); ++i)
    ASSERT_EQ(forward[i], backward[i]);

  it->Seek(Key(250));
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ(Key(250), it->key().ToString());
  ASSERT_EQ(Value(250, 32), it->value().ToString());
  delete it;
  delete db;
}

TEST(IngestTest, OutOfOrderKeyRejectedWithNoEffect) {
  DB* db = Open("t3");
  WriteOptions sync; sync.sync = true;
  ASSERT_OK(db->Put(sync, "keep", "1"));

  struct BadSource {
    int n;
    Status operator()(Slice* k, Slice* v, bool* done) {
      static const char* keys[3] = {"a", "c", "b"};
      if (n >= 3) { *done = true; return Status::OK(); }
      *k = Slice(keys[n]); *v = Slice("x"); ++n; return Status::OK();
    }
  } src = {0};

  ASSERT_TRUE(!StreamIngest(db, src, IOptions()).ok());
  std::string val;
  ASSERT_TRUE(db->Get(ReadOptions(), "a", &val).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), "c", &val).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), "keep", &val));
  ASSERT_EQ("1", val);

  ASSERT_OK(db->Put(sync, "after", "2"));
  ASSERT_OK(StreamIngest(db, RangeSource(0, 10, 16), IOptions()));
  ASSERT_OK(db->Get(ReadOptions(), Key(5), &val));
  delete db;
}

TEST(IngestTest, EmptyKeyAndEmptyStreamRejected) {
  DB* db = Open("t4");
  struct EmptyKey {
    bool fired;
    Status operator()(Slice* k, Slice*, bool* done) {
      if (!fired) { fired = true; *k = Slice(""); return Status::OK(); }
      *done = true; return Status::OK();
    }
  } ek = {false};
  ASSERT_TRUE(!StreamIngest(db, ek, IOptions()).ok());

  struct Empty {
    Status operator()(Slice*, Slice*, bool* done) { *done = true; return Status::OK(); }
  } e;
  ASSERT_TRUE(!StreamIngest(db, e, IOptions()).ok());
  delete db;
}

TEST(IngestTest, ProducerErrorAbortsAtomically) {
  DB* db = Open("t5");
  WriteOptions sync; sync.sync = true;
  ASSERT_OK(db->Put(sync, "keep", "1"));
  struct ErrSource {
    int n;
    std::string key;
    Status operator()(Slice* k, Slice* v, bool*) {
      if (n == 50) return Status::IOError("controller disconnected");
      key = Key(n);
      *k = key; *v = Slice("v"); ++n; return Status::OK();
    }
  } src = {0};
  Status s = StreamIngest(db, src, IOptions());
  ASSERT_TRUE(s.IsIOError());
  std::string val;
  ASSERT_TRUE(db->Get(ReadOptions(), Key(0), &val).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), "keep", &val));
  ASSERT_EQ("1", val);
  delete db;
}

TEST(IngestTest, SnapshotBeforeKeepsOldViewAfterSeesFullLoad) {
  DB* db = Open("t6");
  WriteOptions sync; sync.sync = true;
  ASSERT_OK(db->Put(sync, Key(5), "before"));

  const Snapshot* before = db->GetSnapshot();
  ASSERT_OK(StreamIngest(db, RangeSource(0, 100, 32), IOptions()));
  const Snapshot* after = db->GetSnapshot();

  ReadOptions ro_before; ro_before.snapshot = before;
  ReadOptions ro_after;  ro_after.snapshot = after;

  std::string val;
  ASSERT_OK(db->Get(ro_before, Key(5), &val));
  ASSERT_EQ("before", val);
  ASSERT_TRUE(db->Get(ro_before, Key(0), &val).IsNotFound());

  ASSERT_OK(db->Get(ro_after, Key(0), &val));
  ASSERT_EQ(Value(0, 32), val);
  ASSERT_OK(db->Get(ro_after, Key(5), &val));
  ASSERT_EQ(Value(5, 32), val);

  ASSERT_OK(db->Get(ReadOptions(), Key(0), &val));
  ASSERT_EQ(Value(0, 32), val);

  db->ReleaseSnapshot(before);
  db->ReleaseSnapshot(after);
  delete db;
}

TEST(IngestTest, CommitOrderingWithWritesAndDeletes) {
  DB* db = Open("t7");
  WriteOptions sync; sync.sync = true;
  ASSERT_OK(db->Put(sync, Key(10), "pre-overwrite"));
  ASSERT_OK(StreamIngest(db, RangeSource(0, 100, 32), IOptions()));

  std::string val;
  ASSERT_OK(db->Get(ReadOptions(), Key(10), &val));
  ASSERT_EQ(Value(10, 32), val);

  ASSERT_OK(db->Put(sync, Key(10), "post-overwrite"));
  ASSERT_OK(db->Get(ReadOptions(), Key(10), &val));
  ASSERT_EQ("post-overwrite", val);

  ASSERT_OK(db->Delete(sync, Key(11)));
  ASSERT_TRUE(db->Get(ReadOptions(), Key(11), &val).IsNotFound());

  ASSERT_OK(db->DeleteRange(sync, Key(20), Key(21)));
  ASSERT_TRUE(db->Get(ReadOptions(), Key(20), &val).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), Key(21), &val));  // half-open
  delete db;
}

// Shared by the paused-stream test; defined at namespace scope so it has a
// name usable as a pthread routine.
struct PausingSource {
  int emitted;
  bool release;
  pthread_mutex_t mu;
  pthread_cond_t cv;
  Status operator()(Slice* k, Slice* v, bool* done) {
    if (emitted == 0) {
      emitted = 1;
      *k = Slice("ingest/000"); *v = Slice("z");
      return Status::OK();
    }
    pthread_mutex_lock(&mu);
    while (!release) pthread_cond_wait(&cv, &mu);
    pthread_mutex_unlock(&mu);
    *done = true;
    return Status::OK();
  }
};

struct PauseJob {
  DB* db;
  PausingSource* src;
  StreamIngestOptions io;
  Status result;
};

void* PauseLoadEntry(void* p) {
  PauseJob* j = reinterpret_cast<PauseJob*>(p);
  // std::ref keeps std::function referring to the shared PausingSource
  // instead of slicing a private copy whose condvar the main thread could
  // never signal.
  StreamIngestSource ref_source = std::ref(*j->src);
  j->result = StreamIngest(j->db, ref_source, j->io);
  return NULL;
}

TEST(IngestTest, OrdinaryWritesSucceedWhileStreamPaused) {
  DB* db = Open("t8");
  PausingSource source;
  source.emitted = 0; source.release = false;
  pthread_mutex_init(&source.mu, NULL);
  pthread_cond_init(&source.cv, NULL);

  PauseJob job = {db, &source, IOptions(), Status::OK()};
  pthread_t loader;
  ASSERT_EQ(0, pthread_create(&loader, NULL, &PauseLoadEntry, &job));

  WriteOptions sync; sync.sync = true;
  std::string val;
  for (int i = 0; i < 200; ++i) {
    char kb[32]; int kn = snprintf(kb, sizeof(kb), "live/%05d", i);
    ASSERT_OK(db->Put(sync, Slice(kb, kn), Slice("ok")));
  }
  // Overwrite the one key already streamed into the paused load.
  ASSERT_OK(db->Put(sync, "ingest/000", "concurrent-overwrite"));
  const Snapshot* snap = db->GetSnapshot();
  ASSERT_OK(db->Get(ReadOptions(), "live/00100", &val));
  db->ReleaseSnapshot(snap);

  pthread_mutex_lock(&source.mu);
  source.release = true;
  pthread_cond_signal(&source.cv);
  pthread_mutex_unlock(&source.mu);
  pthread_join(loader, NULL);
  ASSERT_OK(job.result);

  ASSERT_OK(db->Get(ReadOptions(), "ingest/000", &val));
  ASSERT_EQ("z", val);  // the later load beats the concurrent overwrite
  ASSERT_OK(db->Get(ReadOptions(), "live/00100", &val));
  ASSERT_EQ("ok", val);

  pthread_mutex_destroy(&source.mu);
  pthread_cond_destroy(&source.cv);
  delete db;
}

TEST(IngestTest, SurvivesReopenAndCompaction) {
  {
    DB* db = Open("t9");
    ASSERT_OK(StreamIngest(db, RangeSource(0, 2000, 100), IOptions()));
    delete db;
  }
  {
    DB* db = Open("t9", false);
    std::string val;
    for (int i = 0; i < 2000; ++i) {
      ASSERT_OK(db->Get(ReadOptions(), Key(i), &val));
      ASSERT_EQ(Value(i, 100), val);
    }
    db->CompactRange(NULL, NULL);
    ASSERT_EQ(2000, ScanCount(db));
    for (int i = 0; i < 2000; ++i) {
      ASSERT_OK(db->Get(ReadOptions(), Key(i), &val));
      ASSERT_EQ(Value(i, 100), val);
    }
    delete db;
  }
  {
    DB* db = Open("t9", false);
    ASSERT_EQ(2000, ScanCount(db));
    WriteOptions sync; sync.sync = true;
    ASSERT_OK(db->Put(sync, "new", "works"));
    delete db;
  }
}

TEST(IngestTest, MultiFileLoadIsStillAtomic) {
  DB* db = Open("t10");
  StreamIngestOptions io = IOptions();
  io.target_file_size = 32 * 1024;  // force dozens of SSTs
  ASSERT_OK(StreamIngest(db, RangeSource(0, 3000, 100), io));
  ASSERT_EQ(3000, ScanCount(db));
  std::string val;
  ASSERT_OK(db->Get(ReadOptions(), Key(2999), &val));
  ASSERT_EQ(Value(2999, 100), val);
  db->CompactRange(NULL, NULL);
  ASSERT_EQ(3000, ScanCount(db));
  delete db;
}

TEST(IngestTest, ArbitraryBinaryKeysAndValues) {
  DB* db = Open("t11");
  struct BinSource {
    int n;
    std::string key, val;
    Status operator()(Slice* k, Slice* v, bool* done) {
      if (n >= 100) { *done = true; return Status::OK(); }
      key.clear();
      key.push_back(static_cast<char>(0x00));
      key.push_back(static_cast<char>(n));
      key.push_back(static_cast<char>(0xff));
      val.assign(200, static_cast<char>(n ^ 0xa5));
      val[0] = '\0'; val[199] = '\0';
      *k = key; *v = val; ++n; return Status::OK();
    }
  } src = {0};
  ASSERT_OK(StreamIngest(db, src, IOptions()));
  ASSERT_EQ(100, ScanCount(db));

  BinSource check = {0};
  Slice k, v; bool d = false;
  std::string got;
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(check(&k, &v, &d));
    ASSERT_OK(db->Get(ReadOptions(), k, &got));
    ASSERT_EQ(v.ToString(), got);
  }
  delete db;
}

// Run the crash-child helper in a fresh process, reopen the database and
// assert the load is all-or-nothing while seeded sync commits survive.
void CheckCrashAtomicity(IngestTest* t, const std::string& name,
                         int fault, int count) {
  const std::string db_path = t->Path(name);
  DestroyDB(db_path, Options());
  const std::string cmd = t->crash_child_ + " " + db_path + " " +
                          t->helper_ + " " + std::to_string(fault) + " " +
                          std::to_string(count);
  const int rc = system(cmd.c_str());
  ASSERT_NE(0, rc) << "fault=" << fault;

  DB* db = NULL;
  Options o; o.create_if_missing = false;
  ASSERT_OK(DB::Open(o, db_path, &db));

  std::string val;
  ASSERT_OK(db->Get(ReadOptions(), "seed/001", &val));
  ASSERT_EQ("seed-one", val);
  ASSERT_OK(db->Get(ReadOptions(), "seed/002", &val));
  ASSERT_EQ("seed-two", val);

  // The preload already wrote CrashKey(0)="preload-old", so mere key
  // presence cannot distinguish a committed load.  Use the loaded *value*
  // (CrashValue(0)) as the commit indicator, and require all-or-nothing.
  std::string first_val, last_val;
  const bool first_present =
      db->Get(ReadOptions(), CrashKey(0), &first_val).ok() &&
      first_val == CrashValue(0);
  const bool last_present =
      db->Get(ReadOptions(), CrashKey(count - 1), &last_val).ok() &&
      last_val == CrashValue(count - 1);
  ASSERT_EQ(first_present, last_present);  // never a partial commit

  if (first_present) {
    for (int i = 0; i < count; i += 97) {
      ASSERT_OK(db->Get(ReadOptions(), CrashKey(i), &val));
      ASSERT_EQ(CrashValue(i), val);
    }
    ASSERT_OK(db->Get(ReadOptions(), CrashKey(0), &val));
    ASSERT_NE("preload-old", val);
  } else {
    // Not committed: the preload value survives and no bulk key leaked.
    ASSERT_OK(db->Get(ReadOptions(), CrashKey(0), &val));
    ASSERT_EQ("preload-old", val);
    ASSERT_TRUE(
        db->Get(ReadOptions(), CrashKey(count / 2), &val).IsNotFound());
  }

  WriteOptions sync; sync.sync = true;
  ASSERT_OK(db->Put(sync, "post/reopen", "ok"));
  db->CompactRange(NULL, NULL);
  ASSERT_OK(db->Get(ReadOptions(), "post/reopen", &val));
  ASSERT_EQ("ok", val);
  delete db;
}

TEST(IngestTest, CrashAfterBuildIsAtomic) {
  CheckCrashAtomicity(this, "c1", 1, 5000);
}
TEST(IngestTest, CrashAfterRenameIsAtomic) {
  CheckCrashAtomicity(this, "c2", 2, 5000);
}
TEST(IngestTest, CrashAfterManifestIsAtomic) {
  CheckCrashAtomicity(this, "c3", 3, 5000);
}

TEST(IngestTest, StagingFilesAreSweptOnReopen) {
  DB* db = Open("t12");
  delete db;
  const std::string junk = Path("t12") + "/.ingest-999-0.tmp";
  int fd = open(junk.c_str(), O_CREAT | O_WRONLY, 0644);
  ASSERT_GE(fd, 0);
  ASSERT_EQ(4, write(fd, "junk", 4));
  close(fd);
  db = Open("t12", false);
  struct stat st;
  ASSERT_NE(0, stat(junk.c_str(), &st));  // removed during Recover()
  ASSERT_EQ(0, ScanCount(db));
  delete db;
}

// Producer for the headline memory test.
class MemSource {
 public:
  MemSource(int hi, size_t value_size)
      : next_(0), hi_(hi), value_size_(value_size) { }
  Status operator()(Slice* k, Slice* v, bool* done) {
    if (next_ >= hi_) { *done = true; return Status::OK(); }
    key_ = Key(next_, 5);
    val_ = Value(next_ + 300000, value_size_);
    *k = key_; *v = val_; ++next_; return Status::OK();
  }
 private:
  int next_, hi_;
  size_t value_size_;
  std::string key_, val_;
};

struct MemJob {
  DB* db;
  MemSource* src;
  StreamIngestOptions io;
  Status result;
  volatile bool finished;
};

void* MemLoadEntry(void* p) {
  MemJob* j = reinterpret_cast<MemJob*>(p);
  j->result = StreamIngest(j->db, *j->src, j->io);
  j->finished = true;
  return NULL;
}

// Headline gateway budget: start from a 256 x 1 KiB database and load
// 65536 x (32-byte key, 2 KiB value) payloads (~134 MiB).  The combined RSS
// peak of the database process and its builder helper must grow by at most
// 64 MiB versus before the load.
TEST(IngestTest, GatewayMemoryBudget64MiB) {
  const std::string db_path = Path("memdb");
  DestroyDB(db_path, Options());
  DB* db = NULL;
  Options o; o.create_if_missing = true;
  ASSERT_OK(DB::Open(o, db_path, &db));
  WriteOptions sync; sync.sync = true;
  for (int i = 0; i < 256; ++i)
    ASSERT_OK(db->Put(sync, std::string("base/") + Key(i), Value(70000 + i, 1024)));
  db->CompactRange(NULL, NULL);

  const pid_t parent = getpid();
  const long parent_before = ReadRssKb(parent);
  ASSERT_GT(parent_before, 0);

  const int kCount = 65536;
  const size_t kValSize = 2048;
  MemSource source(kCount, kValSize);
  MemJob job = {db, &source, IOptions(), Status::OK(), false};
  pthread_t th;
  ASSERT_EQ(0, pthread_create(&th, NULL, &MemLoadEntry, &job));

  // The comm of the helper is truncated to 15 chars: "leveldb_ingest".
  long max_combined_kb = parent_before;
  while (!job.finished) {
    long helper_rss = 0;
    DIR* d = opendir("/proc");
    if (d != NULL) {
      struct dirent* e;
      while ((e = readdir(d)) != NULL) {
        if (e->d_name[0] < '0' || e->d_name[0] > '9') continue;
        char comm[256], cpath[320];
        snprintf(cpath, sizeof(cpath), "/proc/%s/comm", e->d_name);
        int cf = open(cpath, O_RDONLY);
        if (cf < 0) continue;
        ssize_t r = read(cf, comm, sizeof(comm) - 1);
        close(cf);
        if (r <= 0) continue;
        comm[r] = '\0';
        if (strstr(comm, "leveldb_ingest") != NULL) {
          long rss = ReadRssKb(atoi(e->d_name));
          if (rss > helper_rss) helper_rss = rss;
        }
      }
      closedir(d);
    }
    const long combined = ReadRssKb(parent) + helper_rss;
    if (combined > max_combined_kb) max_combined_kb = combined;
    struct timespec ts = {0, 20 * 1000 * 1000};
    nanosleep(&ts, NULL);
  }
  pthread_join(th, NULL);
  ASSERT_OK(job.result);

  const long growth_kb = max_combined_kb - parent_before;
  fprintf(stderr,
          "[memory] parent before=%ld KiB; max combined growth=%ld KiB "
          "(budget 65536 KiB)\n",
          parent_before, growth_kb);
  ASSERT_LE(growth_kb, 64L * 1024);

  ASSERT_EQ(256 + kCount, ScanCount(db));
  std::string val;
  ASSERT_OK(db->Get(ReadOptions(), Key(kCount - 1, 5), &val));
  ASSERT_EQ(Value(kCount - 1 + 300000, kValSize), val);
  delete db;
}

}  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  return leveldb::test::RunAllTests();
}
