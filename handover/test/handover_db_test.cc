// handover_db_test.cc —— 交接两阶段写接口测试
//
// 覆盖：
//   1. 基本业务读写 / 二进制键 / 快照 / 元数据不可见
//   2. 预备不可见、提交原子可见、快照隔离
//   3. 取消保持业务数据原状
//   4. 交接保护：单键/区间（含不存在的键）、整批冲突无部分效果、
//      预备批相互冲突、不相交写入成功、提交/取消后保护解除
//   5. 幂等与决定规则（重送/反向/未知编号/空批）
//   6. 重开持久性：状态保留、保护重新武装、重开后提交
//   7. 日志轮换与压实之后交接仍可落定
//   8. 多写者/读者快照并发
//   9. 崩溃恢复（fork + _exit 模拟异常退出）
//  10. WAL 尾部残缺（模拟只写出一部分的追加）-> 保留操作前结果
//  11. DeleteRange 经交接的语义（批内顺序、半开区间、压实、重开）
//  12. 迭代器包装（前缀剥离、边界、元数据不泄漏）

#include <dirent.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>

#include "handover_db.h"

using handover::HandoverDB;
using handover::HandoverState;
using handover::ReadOptions;
using handover::Status;

// ------------------------------------------------------------ 测试框架

static int g_checks = 0;
static int g_failures = 0;
static const char* g_current_test = "";

#define CHECK(cond)                                                        \
  do {                                                                     \
    ++g_checks;                                                            \
    if (!(cond)) {                                                         \
      ++g_failures;                                                        \
      fprintf(stderr, "FAIL [%s] %s:%d: CHECK(%s)\n", g_current_test,      \
              __FILE__, __LINE__, #cond);                                  \
    }                                                                      \
  } while (0)

#define CHECK_OK(st)                                                       \
  do {                                                                     \
    ++g_checks;                                                            \
    Status _s = (st);                                                      \
    if (!_s.ok()) {                                                        \
      ++g_failures;                                                        \
      fprintf(stderr, "FAIL [%s] %s:%d: CHECK_OK -> %s\n", g_current_test, \
              __FILE__, __LINE__, _s.ToString().c_str());                  \
    }                                                                      \
  } while (0)

#define CHECK_CONFLICT(st)                                                 \
  do {                                                                     \
    ++g_checks;                                                            \
    Status _s = (st);                                                      \
    if (!_s.IsConflict()) {                                                \
      ++g_failures;                                                        \
      fprintf(stderr, "FAIL [%s] %s:%d: expected Conflict, got %s\n",      \
              g_current_test, __FILE__, __LINE__, _s.ToString().c_str());  \
    }                                                                      \
  } while (0)

static std::string TestRoot() {
  return "/tmp/handover_test_" + std::to_string(getpid());
}

static std::string FreshDir(const std::string& name) {
  std::string dir = TestRoot() + "/" + name;
  std::filesystem::remove_all(dir);
  return dir;
}

static HandoverDB* Open(const std::string& dir) {
  HandoverDB* db = nullptr;
  HandoverDB::Options opt;
  Status s = HandoverDB::Open(dir, opt, &db);
  if (!s.ok()) {
    fprintf(stderr, "FAIL [%s] open %s: %s\n", g_current_test, dir.c_str(),
            s.ToString().c_str());
    ++g_failures;
  }
  return db;
}

static HandoverDB* OpenWith(const std::string& dir, size_t write_buffer_size) {
  HandoverDB* db = nullptr;
  HandoverDB::Options opt;
  opt.write_buffer_size = write_buffer_size;
  Status s = HandoverDB::Open(dir, opt, &db);
  CHECK(s.ok());
  return db;
}

static leveldb::WriteOptions Sync() {
  leveldb::WriteOptions o;
  o.sync = true;
  return o;
}
static leveldb::WriteOptions NoSync() { return leveldb::WriteOptions(); }

// 读取键；不存在时返回 "<nf>"。
static std::string GetOr(HandoverDB* db, const std::string& key) {
  std::string v;
  Status s = db->Get(ReadOptions(), key, &v);
  if (s.ok()) return v;
  CHECK(s.IsNotFound());
  return "<nf>";
}

static std::string GetAt(HandoverDB* db, const handover::Snapshot* snap,
                         const std::string& key) {
  ReadOptions ro;
  ro.snapshot = snap;
  std::string v;
  Status s = db->Get(ro, key, &v);
  if (s.ok()) return v;
  CHECK(s.IsNotFound());
  return "<nf>";
}

// 收集全部业务键（用于验证迭代器与元数据不可见）。
static std::vector<std::string> AllKeys(HandoverDB* db) {
  std::vector<std::string> out;
  handover::Iterator* it = db->NewIterator(ReadOptions());
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    out.push_back(it->key().ToString());
  }
  CHECK_OK(it->status());
  delete it;
  return out;
}

static int PrefixCount(HandoverDB* db, const std::string& prefix) {
  int n = 0;
  handover::Iterator* it = db->NewIterator(ReadOptions());
  for (it->Seek(prefix);
       it->Valid() && it->key().starts_with(leveldb::Slice(prefix));
       it->Next()) {
    ++n;
  }
  CHECK_OK(it->status());
  delete it;
  return n;
}

// ------------------------------------------------------------ 1. 基本业务读写

static void TestBasicBusinessOps() {
  std::string dir = FreshDir("basic");
  HandoverDB* db = Open(dir);

  CHECK_OK(db->Put(Sync(), "alpha", "1"));
  CHECK_OK(db->Put(Sync(), "beta", "2"));
  CHECK(GetOr(db, "alpha") == "1");
  CHECK(GetOr(db, "missing") == "<nf>");

  // 任意二进制键（含 0x00/0x01/0x02/0xFF、空键）
  const std::string k_empty;
  const std::string k_nul("\x00", 1);
  const std::string k_meta_like("\x00Hfoo", 5);  // 形似元数据键的业务键
  const std::string k_pfx("\x01", 1);
  const std::string k_hi("\xff\xff", 2);
  CHECK_OK(db->Put(Sync(), k_empty, "e"));
  CHECK_OK(db->Put(Sync(), k_nul, "n"));
  CHECK_OK(db->Put(Sync(), k_meta_like, "m"));
  CHECK_OK(db->Put(Sync(), k_pfx, "p"));
  CHECK_OK(db->Put(Sync(), k_hi, "h"));
  CHECK(GetOr(db, k_empty) == "e");
  CHECK(GetOr(db, k_nul) == "n");
  CHECK(GetOr(db, k_meta_like) == "m");
  CHECK(GetOr(db, k_pfx) == "p");
  CHECK(GetOr(db, k_hi) == "h");

  // 混合写批 + DeleteRange 便捷接口
  leveldb::WriteBatch b;
  b.Put("r/1", "x");
  b.Put("r/2", "x");
  b.Put("r/3", "x");
  CHECK_OK(db->Write(Sync(), b));
  CHECK_OK(db->DeleteRange(Sync(), "r/1", "r/3"));  // 半开：删 r/1,r/2 留 r/3
  CHECK(GetOr(db, "r/1") == "<nf>");
  CHECK(GetOr(db, "r/2") == "<nf>");
  CHECK(GetOr(db, "r/3") == "x");
  CHECK_OK(db->Delete(Sync(), "r/3"));
  CHECK(GetOr(db, "r/3") == "<nf>");

  // 非法区间：begin >= end
  Status s = db->DeleteRange(Sync(), "r/3", "r/1");
  CHECK(s.IsInvalidArgument());

  // 空写批：无操作
  leveldb::WriteBatch empty;
  CHECK_OK(db->Write(Sync(), empty));

  // 快照隔离
  CHECK_OK(db->Put(Sync(), "snapk", "v1"));
  const handover::Snapshot* snap = db->GetSnapshot();
  CHECK_OK(db->Put(Sync(), "snapk", "v2"));
  CHECK(GetOr(db, "snapk") == "v2");
  CHECK(GetAt(db, snap, "snapk") == "v1");
  db->ReleaseSnapshot(snap);

  // 迭代顺序（默认字节序）："" < 0x00 < 0x00Hfoo < 0x01 < alpha < beta < snapk < 0xffff
  std::vector<std::string> keys = AllKeys(db);
  std::vector<std::string> want = {k_empty, k_nul, k_meta_like, k_pfx,
                                   "alpha", "beta", "snapk", k_hi};
  CHECK(keys == want);

  // 同步业务写入重开后保留
  delete db;
  db = Open(dir);
  CHECK(GetOr(db, "alpha") == "1");
  CHECK(GetOr(db, k_meta_like) == "m");
  delete db;
}

// ------------------------------------------------------------ 2. 预备不可见 / 提交原子可见

static void TestPrepareInvisibleCommitAtomic() {
  std::string dir = FreshDir("atomic");
  HandoverDB* db = Open(dir);

  CHECK_OK(db->Put(Sync(), "k1", "old1"));
  CHECK_OK(db->Put(Sync(), "k2", "old2"));
  CHECK_OK(db->Put(Sync(), "r/1", "x"));
  CHECK_OK(db->Put(Sync(), "r/2", "y"));
  CHECK_OK(db->Put(Sync(), "r/3", "z"));

  const handover::Snapshot* s0 = db->GetSnapshot();

  leveldb::WriteBatch batch;
  batch.Put("k1", "new1");
  batch.Delete("k2");
  batch.DeleteRange("r/1", "r/3");
  batch.Put("k3", "v3");
  HandoverState st = HandoverState::kUnknown;
  CHECK_OK(db->Prepare("dev-001", batch, &st));
  CHECK(st == HandoverState::kPrepared);
  CHECK(db->State("dev-001") == HandoverState::kPrepared);

  // 预备后：点查/迭代/新快照只能看到已有业务数据
  CHECK(GetOr(db, "k1") == "old1");
  CHECK(GetOr(db, "k2") == "old2");
  CHECK(GetOr(db, "r/2") == "y");
  CHECK(GetOr(db, "k3") == "<nf>");
  CHECK(AllKeys(db).size() == 5);
  const handover::Snapshot* s1 = db->GetSnapshot();
  handover::Iterator* it_old = db->NewIterator(ReadOptions());  // 提交前建立

  // 提交：整批一次可见
  CHECK_OK(db->Commit("dev-001", &st));
  CHECK(st == HandoverState::kCommitted);
  CHECK(db->State("dev-001") == HandoverState::kCommitted);
  CHECK(GetOr(db, "k1") == "new1");
  CHECK(GetOr(db, "k2") == "<nf>");
  CHECK(GetOr(db, "r/1") == "<nf>");
  CHECK(GetOr(db, "r/2") == "<nf>");
  CHECK(GetOr(db, "r/3") == "z");
  CHECK(GetOr(db, "k3") == "v3");

  // 提交前建立的快照与迭代器仍看到原内容
  CHECK(GetAt(db, s0, "k1") == "old1");
  CHECK(GetAt(db, s1, "k1") == "old1");
  CHECK(GetAt(db, s1, "k2") == "old2");
  CHECK(GetAt(db, s1, "k3") == "<nf>");
  int old_count = 0;
  for (it_old->SeekToFirst(); it_old->Valid(); it_old->Next()) ++old_count;
  CHECK(old_count == 5);
  CHECK(GetAt(db, s1, "r/2") == "y");

  delete it_old;
  db->ReleaseSnapshot(s0);
  db->ReleaseSnapshot(s1);
  delete db;
}

// ------------------------------------------------------------ 3. 取消保持原状

static void TestCancelKeepsData() {
  std::string dir = FreshDir("cancel");
  HandoverDB* db = Open(dir);

  CHECK_OK(db->Put(Sync(), "a", "1"));
  CHECK_OK(db->Put(Sync(), "b", "2"));

  leveldb::WriteBatch batch;
  batch.Put("a", "changed");
  batch.Delete("b");
  batch.Put("c", "new");
  CHECK_OK(db->Prepare("h-cancel", batch));
  CHECK_OK(db->Cancel("h-cancel"));
  CHECK(db->State("h-cancel") == HandoverState::kCancelled);

  CHECK(GetOr(db, "a") == "1");
  CHECK(GetOr(db, "b") == "2");
  CHECK(GetOr(db, "c") == "<nf>");

  // 保护已解除：这些键可写
  CHECK_OK(db->Put(Sync(), "a", "free"));
  CHECK_OK(db->Put(Sync(), "c", "free"));
  delete db;
}

// ------------------------------------------------------------ 4. 交接保护

static void TestProtectionConflicts() {
  std::string dir = FreshDir("protect");
  HandoverDB* db = Open(dir);

  CHECK_OK(db->Put(Sync(), "p1", "v"));

  leveldb::WriteBatch h1;
  h1.Put("p1", "x");                    // 保护已存在的单键
  h1.Put("ghost", "x");                 // 保护不存在的单键
  h1.Put("solo", "x");                  // 保护另一单键
  h1.DeleteRange("r/a", "r/m");         // 保护区间 [r/a, r/m)
  CHECK_OK(db->Prepare("h1", h1));

  // 触及受保护单键 -> 整批冲突
  {
    leveldb::WriteBatch b;
    b.Put("p1", "y");
    CHECK_CONFLICT(db->Write(Sync(), b));
    CHECK(GetOr(db, "p1") == "v");
  }
  // 触及不存在的受保护单键 -> 冲突
  {
    leveldb::WriteBatch b;
    b.Put("ghost", "y");
    CHECK_CONFLICT(db->Write(Sync(), b));
    CHECK(GetOr(db, "ghost") == "<nf>");
  }
  // Delete 触及受保护单键 -> 冲突
  {
    leveldb::WriteBatch b;
    b.Delete("solo");
    CHECK_CONFLICT(db->Write(Sync(), b));
  }
  // 整批无部分效果：批内前一项不相交、后一项冲突
  {
    leveldb::WriteBatch b;
    b.Put("ok1", "1");
    b.Put("r/h", "2");  // 落入 [r/a, r/m)
    CHECK_CONFLICT(db->Write(Sync(), b));
    CHECK(GetOr(db, "ok1") == "<nf>");  // 前面项也未生效
    CHECK(GetOr(db, "r/h") == "<nf>");
  }
  // 区间相交 -> 冲突；区间覆盖受保护单键 -> 冲突
  {
    leveldb::WriteBatch b;
    b.DeleteRange("q/", "s/");  // 与 [r/a, r/m) 相交
    CHECK_CONFLICT(db->Write(Sync(), b));
  }
  {
    leveldb::WriteBatch b;
    b.DeleteRange("s", "t");  // 覆盖受保护单键 "solo"
    CHECK_CONFLICT(db->Write(Sync(), b));
  }
  // 相邻但不相交的区间 -> 成功
  {
    leveldb::WriteBatch b;
    b.DeleteRange("r/m", "r/z");  // 与 [r/a, r/m) 相邻不相交
    CHECK_OK(db->Write(Sync(), b));
  }
  {
    leveldb::WriteBatch b;
    b.DeleteRange("r/", "r/a");  // 左相邻
    CHECK_OK(db->Write(Sync(), b));
  }
  // 完全不相交 -> 成功
  CHECK_OK(db->Put(Sync(), "free", "1"));

  // 另一笔预备批触及保护 -> 冲突
  {
    leveldb::WriteBatch h2;
    h2.Put("ghost2", "1");
    h2.DeleteRange("r/l", "r/z");  // 与 h1 区间相交
    CHECK_CONFLICT(db->Prepare("h2", h2));
    CHECK(db->State("h2") == HandoverState::kUnknown);  // 未登记
  }
  {
    leveldb::WriteBatch h2;
    h2.Put("p1", "z");  // 点-点冲突
    CHECK_CONFLICT(db->Prepare("h2", h2));
  }
  // 不相交的预备批 -> 成功；取消后其保护解除
  {
    leveldb::WriteBatch h3;
    h3.Put("other", "1");
    CHECK_OK(db->Prepare("h3", h3));
    CHECK_OK(db->Cancel("h3"));
    CHECK_OK(db->Put(Sync(), "other", "2"));
  }

  // 提交后保护解除
  CHECK_OK(db->Commit("h1"));
  CHECK_OK(db->Put(Sync(), "p1", "y"));
  CHECK_OK(db->Put(Sync(), "ghost", "y"));
  CHECK_OK(db->DeleteRange(Sync(), "r/a", "r/m"));

  // 取消后保护解除
  {
    leveldb::WriteBatch h5;
    h5.Put("c1", "1");
    CHECK_OK(db->Prepare("h5", h5));
    leveldb::WriteBatch b;
    b.Put("c1", "2");
    CHECK_CONFLICT(db->Write(Sync(), b));
    CHECK_OK(db->Cancel("h5"));
    CHECK_OK(db->Write(Sync(), b));
  }
  delete db;
}

// ------------------------------------------------------------ 5. 幂等与决定规则

static void TestIdempotencyAndDecisionRules() {
  std::string dir = FreshDir("idem");
  HandoverDB* db = Open(dir);

  // 空批不能预备
  {
    leveldb::WriteBatch empty;
    Status s = db->Prepare("empty", empty);
    CHECK(s.IsInvalidArgument());
    CHECK(db->State("empty") == HandoverState::kUnknown);
  }
  // 非法区间不能预备
  {
    leveldb::WriteBatch bad;
    bad.DeleteRange("z", "a");
    Status s = db->Prepare("bad", bad);
    CHECK(s.IsInvalidArgument());
  }
  // 未知编号不能提交/取消
  CHECK(db->Commit("nobody").IsNotFound());
  CHECK(db->Cancel("nobody").IsNotFound());
  CHECK(db->State("nobody") == HandoverState::kUnknown);

  leveldb::WriteBatch x;
  x.Put("k", "1");
  x.DeleteRange("m/", "n/");
  leveldb::WriteBatch y;
  y.Put("k", "2");  // 与 x 不同内容

  HandoverState st = HandoverState::kUnknown;
  CHECK_OK(db->Prepare("h1", x, &st));
  CHECK(st == HandoverState::kPrepared);
  // 相同编号+相同内容重送 -> 已记录状态
  CHECK_OK(db->Prepare("h1", x, &st));
  CHECK(st == HandoverState::kPrepared);
  // 相同编号+不同内容 -> 冲突
  CHECK_CONFLICT(db->Prepare("h1", y, &st));

  // 提交；重复提交 -> 原结果；反向决定 -> 冲突
  CHECK_OK(db->Commit("h1", &st));
  CHECK(st == HandoverState::kCommitted);
  CHECK_OK(db->Commit("h1", &st));
  CHECK(st == HandoverState::kCommitted);
  CHECK_CONFLICT(db->Cancel("h1", &st));
  // 已提交后重送预备：相同内容 -> 已记录状态；不同内容 -> 冲突
  CHECK_OK(db->Prepare("h1", x, &st));
  CHECK(st == HandoverState::kCommitted);
  CHECK_CONFLICT(db->Prepare("h1", y, &st));
  CHECK(GetOr(db, "k") == "1");

  // 取消路径对称
  leveldb::WriteBatch x2;
  x2.Put("k2", "1");
  CHECK_OK(db->Prepare("h2", x2));
  CHECK_OK(db->Cancel("h2", &st));
  CHECK(st == HandoverState::kCancelled);
  CHECK_OK(db->Cancel("h2", &st));
  CHECK(st == HandoverState::kCancelled);
  CHECK_CONFLICT(db->Commit("h2", &st));
  CHECK_OK(db->Prepare("h2", x2, &st));
  CHECK(st == HandoverState::kCancelled);
  CHECK(GetOr(db, "k2") == "<nf>");
  delete db;
}

// ------------------------------------------------------------ 6. 重开持久性

static void TestReopenPersistence() {
  std::string dir = FreshDir("reopen");
  {
    HandoverDB* db = Open(dir);
    CHECK_OK(db->Put(Sync(), "biz", "1"));

    leveldb::WriteBatch pending;
    pending.Put("pk", "pv");
    pending.DeleteRange("pr/a", "pr/z");
    CHECK_OK(db->Prepare("h-pending", pending));

    leveldb::WriteBatch done;
    done.Put("ck", "cv");
    CHECK_OK(db->Prepare("h-committed", done));
    CHECK_OK(db->Commit("h-committed"));

    leveldb::WriteBatch dropped;
    dropped.Put("xk", "xv");
    CHECK_OK(db->Prepare("h-cancelled", dropped));
    CHECK_OK(db->Cancel("h-cancelled"));
    delete db;
  }
  {
    HandoverDB* db = Open(dir);
    // 已确认状态与同步业务写入保留
    CHECK(db->State("h-committed") == HandoverState::kCommitted);
    CHECK(db->State("h-cancelled") == HandoverState::kCancelled);
    CHECK(db->State("h-pending") == HandoverState::kPrepared);
    CHECK(GetOr(db, "biz") == "1");
    CHECK(GetOr(db, "ck") == "cv");
    CHECK(GetOr(db, "xk") == "<nf>");
    CHECK(GetOr(db, "pk") == "<nf>");  // 预备批次仍不可见

    // 未落定交接的保护在重开后重新武装
    leveldb::WriteBatch b;
    b.Put("pk", "other");
    CHECK_CONFLICT(db->Write(Sync(), b));
    leveldb::WriteBatch b2;
    b2.Put("pr/m", "x");
    CHECK_CONFLICT(db->Write(Sync(), b2));

    // 幂等重送 / 冲突重送（重开之后仍按记录判定）
    leveldb::WriteBatch same;
    same.Put("pk", "pv");
    same.DeleteRange("pr/a", "pr/z");
    HandoverState st;
    CHECK_OK(db->Prepare("h-pending", same, &st));
    CHECK(st == HandoverState::kPrepared);
    leveldb::WriteBatch diff;
    diff.Put("pk", "DIFFERENT");
    CHECK_CONFLICT(db->Prepare("h-pending", diff, &st));

    // 凭原编号做决定：提交后整批可见
    CHECK_OK(db->Commit("h-pending", &st));
    CHECK(st == HandoverState::kCommitted);
    CHECK(GetOr(db, "pk") == "pv");
    delete db;
  }
  {
    // 再次重开：状态依旧
    HandoverDB* db = Open(dir);
    CHECK(db->State("h-pending") == HandoverState::kCommitted);
    CHECK(GetOr(db, "pk") == "pv");
    delete db;
  }
}

// ------------------------------------------------------------ 7. 日志轮换与压实

static void TestLogRotationAndCompaction() {
  std::string dir = FreshDir("rotate");
  HandoverDB* db = OpenWith(dir, 32 * 1024);  // 小写缓冲，加速轮换/压实

  // 预备前在保护区间内埋一些旧数据
  CHECK_OK(db->Put(Sync(), "g/old1", "o1"));
  CHECK_OK(db->Put(Sync(), "g/old2", "o2"));

  leveldb::WriteBatch h;
  h.DeleteRange("g/", "h/");
  h.Put("guard", "1");
  CHECK_OK(db->Prepare("h-rotate", h));

  // 写入数 MB 不相交数据，制造多轮日志轮换与压实
  std::string value(1024, 'v');
  for (int r = 0; r < 40; ++r) {
    leveldb::WriteBatch b;
    for (int i = 0; i < 50; ++i) {
      char key[64];
      snprintf(key, sizeof(key), "data/%04d/%04d", r, i);
      b.Put(key, value);
    }
    CHECK_OK(db->Write(NoSync(), b));
    if (r == 20) db->Compact();
  }
  db->Compact();

  // 交接仍未落定，保护依旧
  CHECK(db->State("h-rotate") == HandoverState::kPrepared);
  {
    leveldb::WriteBatch b;
    b.Put("g/x", "1");
    CHECK_CONFLICT(db->Write(Sync(), b));
  }
  CHECK(GetOr(db, "g/old1") == "o1");  // 预备不可见
  CHECK(GetOr(db, "guard") == "<nf>");

  // 迟到的设备确认：提交成功并整批生效
  CHECK_OK(db->Commit("h-rotate"));
  CHECK(GetOr(db, "g/old1") == "<nf>");
  CHECK(GetOr(db, "g/old2") == "<nf>");
  CHECK(GetOr(db, "guard") == "1");
  CHECK(PrefixCount(db, "data/") == 40 * 50);

  delete db;
  db = Open(dir);  // 元数据经受住了轮换与压实
  CHECK(db->State("h-rotate") == HandoverState::kCommitted);
  CHECK(GetOr(db, "guard") == "1");
  delete db;
}

// ------------------------------------------------------------ 8. 并发

static void TestConcurrentWritersReaders() {
  for (int round = 0; round < 5; ++round) {
    std::string dir = FreshDir("conc" + std::to_string(round));
    HandoverDB* db = Open(dir);

    leveldb::WriteBatch h1;
    h1.Put("h1/a", "1");
    h1.Put("h1/b", "2");
    h1.Put("h1/c", "3");
    h1.Put("h1/done", "1");
    h1.DeleteRange("guard/", "guard/z");
    CHECK_OK(db->Prepare("h1", h1));

    std::atomic<bool> conflict_seen{false};
    std::atomic<bool> stop{false};
    std::atomic<int> atomicity_violations{0};

    // W1：不相交普通写入，应全部成功
    std::thread w1([&] {
      for (int i = 0; i < 200; ++i) {
        leveldb::WriteBatch b;
        char key[32];
        snprintf(key, sizeof(key), "w1/k%04d", i);
        b.Put(key, "v");
        if (!db->Write(NoSync(), b).ok()) ++atomicity_violations;
      }
    });

    // W2：反复尝试触及保护范围的写批，落定前必须全部冲突
    std::thread w2([&] {
      while (!stop.load()) {
        leveldb::WriteBatch b;
        b.Put("guard/a", "x");
        b.Put("w2/marker", "1");
        Status s = db->Write(NoSync(), b);
        if (s.ok()) {
          // 只有交接落定后才允许成功
          if (db->State("h1") != HandoverState::kCommitted) {
            ++atomicity_violations;
          }
          break;
        }
        if (!s.IsConflict()) ++atomicity_violations;
        conflict_seen.store(true);
      }
    });

    // R：持快照读者，提交批要么全见要么全不见
    std::thread r([&] {
      while (!stop.load()) {
        const handover::Snapshot* snap = db->GetSnapshot();
        int seen = 0;
        ReadOptions ro;
        ro.snapshot = snap;
        for (const char* k : {"h1/a", "h1/b", "h1/c", "h1/done"}) {
          std::string v;
          Status s = db->Get(ro, k, &v);
          if (s.ok()) ++seen;
        }
        if (seen != 0 && seen != 4) ++atomicity_violations;
        db->ReleaseSnapshot(snap);
      }
    });

    // 等冲突确实发生后才提交
    while (!conflict_seen.load()) std::this_thread::yield();
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    CHECK_OK(db->Commit("h1"));

    w1.join();
    w2.join();
    stop.store(true);
    r.join();

    CHECK(atomicity_violations.load() == 0);
    CHECK(GetOr(db, "h1/a") == "1");
    CHECK(GetOr(db, "h1/done") == "1");
    CHECK(GetOr(db, "guard/a") == "x");  // W2 落定后的写入
    CHECK(PrefixCount(db, "w1/") == 200);
    delete db;
  }
}

// ------------------------------------------------------------ 9. 崩溃恢复（fork）

// 子进程体：返回进程退出码。_exit 模拟异常退出（不走析构、不干净关闭）。
static int ChildPrepareThenCrash(const std::string& dir) {
  HandoverDB* db = Open(dir);
  leveldb::WriteBatch h;
  h.Put("ck1", "v1");
  h.DeleteRange("cr/a", "cr/z");
  if (!db->Prepare("crash-p", h).ok()) return 1;
  if (!db->Put(Sync(), "biz", "1").ok()) return 2;
  return 0;  // 不 delete db，直接 _exit
}

static int ChildCommitThenCrash(const std::string& dir) {
  HandoverDB* db = Open(dir);
  leveldb::WriteBatch h;
  h.Put("ck2", "v2");
  if (!db->Prepare("crash-c", h).ok()) return 1;
  if (!db->Commit("crash-c").ok()) return 2;
  return 0;
}

static int ChildCancelThenCrash(const std::string& dir) {
  HandoverDB* db = Open(dir);
  leveldb::WriteBatch h;
  h.Put("ck3", "v3");
  if (!db->Prepare("crash-x", h).ok()) return 1;
  if (!db->Cancel("crash-x").ok()) return 2;
  return 0;
}

static void RunChild(int (*fn)(const std::string&), const std::string& dir) {
  fflush(nullptr);
  pid_t pid = fork();
  if (pid == 0) {
    _exit(fn(dir));
  }
  int status = 0;
  CHECK(waitpid(pid, &status, 0) == pid);
  CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
}

static void TestCrashRecovery() {
  // 预备后崩溃：重开仍预备、保护在、可凭原编号提交
  {
    std::string dir = FreshDir("crash1");
    RunChild(ChildPrepareThenCrash, dir);
    HandoverDB* db = Open(dir);
    CHECK(db->State("crash-p") == HandoverState::kPrepared);
    CHECK(GetOr(db, "ck1") == "<nf>");   // 预备不可见
    CHECK(GetOr(db, "biz") == "1");      // 同步业务写入保留
    leveldb::WriteBatch b;
    b.Put("cr/m", "x");
    CHECK_CONFLICT(db->Write(Sync(), b));  // 保护重新武装
    CHECK_OK(db->Commit("crash-p"));
    CHECK(GetOr(db, "ck1") == "v1");
    delete db;
  }
  // 提交后崩溃：状态与数据都保留
  {
    std::string dir = FreshDir("crash2");
    RunChild(ChildCommitThenCrash, dir);
    HandoverDB* db = Open(dir);
    CHECK(db->State("crash-c") == HandoverState::kCommitted);
    CHECK(GetOr(db, "ck2") == "v2");
    delete db;
  }
  // 取消后崩溃：取消状态保留，业务数据原状
  {
    std::string dir = FreshDir("crash3");
    RunChild(ChildCancelThenCrash, dir);
    HandoverDB* db = Open(dir);
    CHECK(db->State("crash-x") == HandoverState::kCancelled);
    CHECK(GetOr(db, "ck3") == "<nf>");
    CHECK_OK(db->Put(Sync(), "ck3", "writable"));
    delete db;
  }
}

// ------------------------------------------------------------ 10. WAL 尾部残缺

static std::vector<std::string> LogFiles(const std::string& dir) {
  std::vector<std::string> out;
  DIR* d = opendir(dir.c_str());
  if (d == nullptr) return out;
  while (dirent* e = readdir(d)) {
    std::string name = e->d_name;
    if (name.size() >= 4 && name.compare(name.size() - 4, 4, ".log") == 0) {
      out.push_back(dir + "/" + name);
    }
  }
  closedir(d);
  return out;
}

static void AppendBytes(const std::string& file, const std::string& bytes) {
  FILE* f = fopen(file.c_str(), "ab");
  if (f == nullptr) return;
  fwrite(bytes.data(), 1, bytes.size(), f);
  fclose(f);
}

// 向目录中所有 WAL 追加“只写出一部分”的字节，模拟崩溃时的残缺追加。
static void CorruptWalTails(const std::string& dir, const std::string& junk) {
  std::vector<std::string> logs = LogFiles(dir);
  CHECK(!logs.empty());
  for (const std::string& f : logs) AppendBytes(f, junk);
}

static void TestTornWal() {
  // 场景一：预备已落盘，随后的 WAL 追加（如一次提交记录）只写出一部分
  // -> 重开必须保留操作前结果：仍预备、保护在、业务数据未变。
  {
    std::string dir = FreshDir("torn1");
    {
      HandoverDB* db = Open(dir);
      leveldb::WriteBatch h;
      h.Put("tk1", "v1");
      h.DeleteRange("tr/a", "tr/z");
      CHECK_OK(db->Prepare("h1", h));
      CHECK_OK(db->Put(Sync(), "biz1", "b1"));
      delete db;  // 干净关闭；预备记录已在 WAL 中
    }
    CorruptWalTails(dir, std::string("\x01\x02\x03", 3));  // 残缺记录头

    HandoverDB* db = Open(dir);
    CHECK(db->State("h1") == HandoverState::kPrepared);
    CHECK(GetOr(db, "tk1") == "<nf>");
    CHECK(GetOr(db, "biz1") == "b1");
    leveldb::WriteBatch b;
    b.Put("tr/m", "x");
    CHECK_CONFLICT(db->Write(Sync(), b));  // 保护重新武装
    CHECK_OK(db->Commit("h1"));            // 可凭原编号落定
    CHECK(GetOr(db, "tk1") == "v1");
    delete db;
  }
  // 场景二：提交已确认，之后出现垃圾尾部 -> 已确认状态与数据保留
  {
    std::string dir = FreshDir("torn2");
    {
      HandoverDB* db = Open(dir);
      leveldb::WriteBatch h;
      h.Put("tk2", "v2");
      CHECK_OK(db->Prepare("h2", h));
      CHECK_OK(db->Commit("h2"));
      delete db;
    }
    CorruptWalTails(dir, std::string(100, '\xff'));

    HandoverDB* db = Open(dir);
    CHECK(db->State("h2") == HandoverState::kCommitted);
    CHECK(GetOr(db, "tk2") == "v2");
    delete db;
  }
  // 场景三：取消已确认，之后出现垃圾尾部 -> 取消状态保留
  {
    std::string dir = FreshDir("torn3");
    {
      HandoverDB* db = Open(dir);
      leveldb::WriteBatch h;
      h.Put("tk3", "v3");
      CHECK_OK(db->Prepare("h3", h));
      CHECK_OK(db->Cancel("h3"));
      delete db;
    }
    CorruptWalTails(dir, std::string("\xde\xad\xbe", 3));

    HandoverDB* db = Open(dir);
    CHECK(db->State("h3") == HandoverState::kCancelled);
    CHECK(GetOr(db, "tk3") == "<nf>");
    delete db;
  }
}

// ------------------------------------------------------------ 11. DeleteRange 语义

static void TestDeleteRangeSemantics() {
  std::string dir = FreshDir("range");
  HandoverDB* db = Open(dir);

  for (char c = 'a'; c <= 'f'; ++c) {
    CHECK_OK(db->Put(Sync(), std::string(1, c), "v0"));
  }
  // 半开区间验证（普通写批）
  CHECK_OK(db->DeleteRange(Sync(), "b", "d"));  // 删 b,c 留 d
  CHECK(GetOr(db, "a") == "v0");
  CHECK(GetOr(db, "b") == "<nf>");
  CHECK(GetOr(db, "c") == "<nf>");
  CHECK(GetOr(db, "d") == "v0");

  const handover::Snapshot* s0 = db->GetSnapshot();

  // 批内顺序：Put x -> DeleteRange [a,z) -> Put y；x 被删、y 存活
  leveldb::WriteBatch h;
  h.Put("x", "1");
  h.DeleteRange("a", "z");
  h.Put("y", "2");
  CHECK_OK(db->Prepare("h-range", h));
  CHECK_OK(db->Commit("h-range"));

  CHECK(GetOr(db, "a") == "<nf>");
  CHECK(GetOr(db, "d") == "<nf>");
  CHECK(GetOr(db, "e") == "<nf>");
  CHECK(GetOr(db, "f") == "<nf>");
  CHECK(GetOr(db, "x") == "<nf>");
  CHECK(GetOr(db, "y") == "2");
  // 提交前快照不受影响
  CHECK(GetAt(db, s0, "a") == "v0");
  CHECK(GetAt(db, s0, "d") == "v0");
  CHECK(GetAt(db, s0, "y") == "<nf>");
  db->ReleaseSnapshot(s0);

  // 压实与重开后语义保持
  db->Compact();
  delete db;
  db = Open(dir);
  CHECK(GetOr(db, "y") == "2");
  CHECK(GetOr(db, "e") == "<nf>");
  CHECK(AllKeys(db).size() == 1);

  // 二进制键的区间删除
  const std::string lo("\x00\x01", 2);
  const std::string hi("\x00\x03", 2);
  CHECK_OK(db->Put(Sync(), std::string("\x00\x00", 2), "0"));
  CHECK_OK(db->Put(Sync(), lo, "1"));
  CHECK_OK(db->Put(Sync(), std::string("\x00\x02", 2), "2"));
  CHECK_OK(db->Put(Sync(), hi, "3"));
  CHECK_OK(db->DeleteRange(Sync(), lo, hi));  // 删 lo、\x00\x02，留 \x00\x00 与 hi
  CHECK(GetOr(db, std::string("\x00\x00", 2)) == "0");
  CHECK(GetOr(db, lo) == "<nf>");
  CHECK(GetOr(db, std::string("\x00\x02", 2)) == "<nf>");
  CHECK(GetOr(db, hi) == "3");
  delete db;
}

// ------------------------------------------------------------ 12. 迭代器包装

static void TestIteratorWrapper() {
  std::string dir = FreshDir("iter");
  HandoverDB* db = Open(dir);

  // 先制造若干元数据记录（多笔交接），验证不会泄漏到业务迭代
  for (int i = 0; i < 3; ++i) {
    leveldb::WriteBatch h;
    char key[32];
    snprintf(key, sizeof(key), "meta-shadow-%d", i);
    h.Put(key, "x");
    CHECK_OK(db->Prepare("h-iter-" + std::to_string(i), h));
  }
  // 只有元数据时：迭代器无效
  {
    handover::Iterator* it = db->NewIterator(ReadOptions());
    it->SeekToFirst();
    CHECK(!it->Valid());
    it->SeekToLast();
    CHECK(!it->Valid());
    delete it;
  }

  const std::string k_empty;
  const std::string k_nul("\x00", 1);
  const std::string k_pfx1("\x01\x01", 2);
  const std::string k_hi("\xff", 1);
  CHECK_OK(db->Put(Sync(), k_empty, "e"));
  CHECK_OK(db->Put(Sync(), k_nul, "n"));
  CHECK_OK(db->Put(Sync(), k_pfx1, "p"));
  CHECK_OK(db->Put(Sync(), "a", "1"));
  CHECK_OK(db->Put(Sync(), "b", "2"));
  CHECK_OK(db->Put(Sync(), k_hi, "h"));

  std::vector<std::string> want = {k_empty, k_nul, k_pfx1, "a", "b", k_hi};
  CHECK(AllKeys(db) == want);  // 元数据键不可见、前缀剥离正确

  handover::Iterator* it = db->NewIterator(ReadOptions());
  it->SeekToLast();
  CHECK(it->Valid() && it->key() == k_hi);
  it->Prev();
  CHECK(it->Valid() && it->key() == "b");
  it->Seek("a");
  CHECK(it->Valid() && it->key() == "a");
  it->Seek("aa");
  CHECK(it->Valid() && it->key() == "b");
  it->Seek(k_hi);
  CHECK(it->Valid() && it->key() == k_hi);
  it->Seek("\xff\xff");
  CHECK(!it->Valid());
  it->Seek(k_empty);
  CHECK(it->Valid() && it->key() == k_empty);
  CHECK_OK(it->status());
  delete it;

  // 显式快照上的迭代器
  const handover::Snapshot* snap = db->GetSnapshot();
  CHECK_OK(db->Put(Sync(), "later", "1"));
  ReadOptions ro;
  ro.snapshot = snap;
  handover::Iterator* sit = db->NewIterator(ro);
  int n = 0;
  for (sit->SeekToFirst(); sit->Valid(); sit->Next()) ++n;
  CHECK(n == 6);  // 看不到 "later"
  delete sit;
  CHECK(PrefixCount(db, "l") == 1);
  db->ReleaseSnapshot(snap);
  delete db;
}

// ------------------------------------------------------------ main

struct TestCase {
  const char* name;
  void (*fn)();
};

int main() {
  std::filesystem::remove_all(TestRoot());
  std::filesystem::create_directories(TestRoot());

  const TestCase cases[] = {
      {"BasicBusinessOps", TestBasicBusinessOps},
      {"PrepareInvisibleCommitAtomic", TestPrepareInvisibleCommitAtomic},
      {"CancelKeepsData", TestCancelKeepsData},
      {"ProtectionConflicts", TestProtectionConflicts},
      {"IdempotencyAndDecisionRules", TestIdempotencyAndDecisionRules},
      {"ReopenPersistence", TestReopenPersistence},
      {"LogRotationAndCompaction", TestLogRotationAndCompaction},
      {"ConcurrentWritersReaders", TestConcurrentWritersReaders},
      {"CrashRecovery", TestCrashRecovery},
      {"TornWal", TestTornWal},
      {"DeleteRangeSemantics", TestDeleteRangeSemantics},
      {"IteratorWrapper", TestIteratorWrapper},
  };

  for (const TestCase& c : cases) {
    g_current_test = c.name;
    const int before = g_failures;
    c.fn();
    printf("%-32s %s\n", c.name,
           (g_failures == before) ? "PASS" : "FAIL");
  }

  std::filesystem::remove_all(TestRoot());
  printf("----\nchecks: %d, failures: %d\n", g_checks, g_failures);
  if (g_failures == 0) {
    printf("ALL TESTS PASSED\n");
    return 0;
  }
  return 1;
}
