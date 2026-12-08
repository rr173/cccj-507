// handover_db.h —— 采集网关“交接两阶段写”接口
//
// 背景
// ----
// 采集网关更换设备编号时，值班程序需要等设备侧确认之后，才能把旧编号下的
// 一段采样数据清掉、并在新编号下写入接续记录。直接把这些改动放进一个
// LevelDB WriteBatch 同步提交，成功返回时整批已经可见，无法“等设备确认”；
// 若把批次留在程序内存里等确认，网关异常退出后重开数据库就再也找不回这笔
// 待处理操作。本接口在 LevelDB 之上提供可持久化的两阶段写（预备/提交/取消），
// 解决上述问题。
//
// 模型
// ----
// 值班程序用自选的交接编号 id 调用 Prepare(id, batch) 预备一笔非空写批：
//   * 批次内容（Put/Delete/DeleteRange，保持批内顺序）被同步持久化；
//   * 预备成功后，点查、迭代器、读快照仍然只能看到已有业务数据，
//     预备批次不可见；
//   * 自预备成功起，批次触及的所有单键与删除区间受到“交接保护”，
//     即使其中一些键当前并不存在。
// 设备确认后调用 Commit(id)：整批原子生效、一次可见；决定放弃则调用
// Cancel(id)：业务数据保持原状。提交或取消完成后，该笔交接的保护解除。
//
// 保护规则
// --------
// 交接处于“已预备”期间，普通写批（Write）或另一笔预备批（Prepare）只要
// 有任意一项触及受保护的单键或区间，即整批返回 kConflict，且无任何部分
// 效果；完全不相交的普通写入和其他交接可以正常成功。读者与后台压实不受
// 交接影响，可继续运行。
//
// 幂等与冲突
// ----------
//   * 相同编号 + 相同批次内容重送 Prepare：返回 OK，状态为已记录状态；
//   * 相同编号 + 不同批次内容：返回 kConflict；
//   * 同一决定重送（Commit/Cancel 重复调用）：返回与原决定相同的结果；
//   * 反向决定（已提交后 Cancel、已取消后 Commit）：返回 kConflict；
//   * 未知编号不能 Commit/Cancel：返回 kNotFound；
//   * 状态查询 State() 可区分 未知/已预备/已提交/已取消。
//
// 持久性与崩溃恢复
// ----------------
// Prepare/Commit/Cancel 均以 sync 方式落盘后才返回。设备确认可以迟至多轮
// 日志轮换与压实之后到达；期间进程异常退出（哪怕最新一次 WAL 追加只写出
// 一部分），重开后：
//   * 仍处于“已预备”的交接继续保护其原有范围，可凭原编号做决定；
//   * 此前已确认的交接状态（已提交/已取消）与已同步的业务写入保持不变；
//   * 介质中只留残缺记录、缺少完整落定依据时，保留操作前的结果
//     （交接状态、保护范围与业务数据共同对应操作前或操作完成后的完整结果，
//     不会出现中间态）。
//
// 键空间
// ------
// 业务键为任意二进制字节串，按默认字节序（BytewiseComparator）排序。
// 接口内部为每个业务键加一字节前缀存入 LevelDB，元数据记录使用另一前缀，
// 二者互不可见；对调用方完全透明。
//
// 线程安全：HandoverDB 的所有成员函数均可被多线程并发调用；
// 返回的 Iterator 不是线程安全的，须由使用方自行同步，并在 HandoverDB
// 析构前删除。

#ifndef HANDOVER_DB_H_
#define HANDOVER_DB_H_

#include <string>

#include "leveldb/db.h"
#include "leveldb/slice.h"
#include "leveldb/write_batch.h"

namespace handover {

// 交接状态。
enum class HandoverState {
  kUnknown = 0,  // 未知：该编号从未成功预备
  kPrepared,     // 已预备：等待设备确认，保护生效中
  kCommitted,    // 已提交：整批已原子可见
  kCancelled,    // 已取消：业务数据保持原状
};

// 返回状态的稳定字符串名（用于日志与测试）。
const char* HandoverStateName(HandoverState state);

// 调用结果。除 LevelDB 原有的错误类别外，增加 kConflict 表示
// “与未落定交接的保护范围冲突”或“编号/决定冲突”。
class Status {
 public:
  enum Code {
    kOk = 0,
    kNotFound = 1,
    kCorruption = 2,
    kNotSupported = 3,
    kInvalidArgument = 4,
    kIOError = 5,
    kConflict = 6,
  };

  Status() : code_(kOk) {}

  static Status OK() { return Status(); }
  static Status NotFound(const std::string& msg) { return Status(kNotFound, msg); }
  static Status Corruption(const std::string& msg) { return Status(kCorruption, msg); }
  static Status NotSupported(const std::string& msg) { return Status(kNotSupported, msg); }
  static Status InvalidArgument(const std::string& msg) {
    return Status(kInvalidArgument, msg);
  }
  static Status IOError(const std::string& msg) { return Status(kIOError, msg); }
  static Status Conflict(const std::string& msg) { return Status(kConflict, msg); }

  bool ok() const { return code_ == kOk; }
  bool IsNotFound() const { return code_ == kNotFound; }
  bool IsCorruption() const { return code_ == kCorruption; }
  bool IsNotSupported() const { return code_ == kNotSupported; }
  bool IsInvalidArgument() const { return code_ == kInvalidArgument; }
  bool IsIOError() const { return code_ == kIOError; }
  bool IsConflict() const { return code_ == kConflict; }

  Code code() const { return code_; }
  const std::string& message() const { return message_; }
  std::string ToString() const;

  // 将 leveldb::Status 映射为本接口的 Status。
  static Status FromLevelDB(const leveldb::Status& s);

 private:
  Status(Code code, const std::string& msg) : code_(code), message_(msg) {}
  Code code_;
  std::string message_;
};

class Snapshot;
class Iterator;

// 读选项。snapshot 为空时读取当前最新已提交内容；
// 否则读取该快照建立时的内容（快照须由本接口 GetSnapshot 获得）。
struct ReadOptions {
  const Snapshot* snapshot = nullptr;
};

class HandoverDB {
 public:
  struct Options {
    bool create_if_missing = true;
    bool error_if_exists = false;
    bool paranoid_checks = false;
    size_t write_buffer_size = 0;  // 0 表示沿用 LevelDB 默认值
    int max_open_files = 0;        // 0 表示沿用 LevelDB 默认值
  };

  // 打开（必要时创建）数据库。成功时 *dbptr 指向堆上对象，调用方负责 delete。
  // 打开过程中会恢复所有交接记录：未落定的交接重新武装保护，
  // 已落定的交接恢复其状态用于幂等与冲突判定。
  static Status Open(const std::string& dbname, const Options& options,
                     HandoverDB** dbptr);

  ~HandoverDB();

  HandoverDB(const HandoverDB&) = delete;
  HandoverDB& operator=(const HandoverDB&) = delete;

  // ---------------- 普通业务写入 ----------------
  //
  // 整批先与所有未落定交接的保护范围比对：任意一项触及受保护单键或区间，
  // 则整批返回 kConflict 且无任何部分效果；否则整批原子提交。
  // 批内顺序与 leveldb::WriteBatch 一致；DeleteRange 为半开区间 [begin, end)，
  // 要求 begin < end（默认字节序），否则返回 kInvalidArgument。
  // 持久性由 options.sync 决定。
  Status Write(const leveldb::WriteOptions& options, const leveldb::WriteBatch& batch);

  // 单操作便捷接口，语义等同于只含一个操作的 Write。
  Status Put(const leveldb::WriteOptions& options, const leveldb::Slice& key,
             const leveldb::Slice& value);
  Status Delete(const leveldb::WriteOptions& options, const leveldb::Slice& key);
  Status DeleteRange(const leveldb::WriteOptions& options, const leveldb::Slice& begin,
                     const leveldb::Slice& end);

  // ---------------- 交接两阶段写 ----------------
  //
  // 以编号 id 预备一笔非空写批。批次内容被同步持久化后返回。
  // 返回 OK 时 *state_out 为该编号当前状态：
  //   * kPrepared  —— 本次预备成功；
  //   * 其他状态   —— 相同编号+相同内容的重送，返回已记录状态（幂等）。
  // 失败返回：
  //   * kInvalidArgument —— 空批，或 DeleteRange 区间非法；
  //   * kConflict        —— 相同编号已登记不同内容，或批次触及他笔
  //                         未落定交接的保护范围；
  //   * kIOError 等      —— 持久化失败（此时不产生任何效果）。
  Status Prepare(const std::string& id, const leveldb::WriteBatch& batch,
                 HandoverState* state_out = nullptr);

  // 提交编号 id 的交接：整批原子生效、一次可见；此前建立的快照不受影响。
  // 已提交状态下重复调用返回 OK/kCommitted（同一决定重送）；
  // 已取消状态下调用返回 kConflict（反向决定）；
  // 未知编号返回 kNotFound。提交完成后保护解除。
  Status Commit(const std::string& id, HandoverState* state_out = nullptr);

  // 取消编号 id 的交接：业务数据保持原状，保护解除。
  // 已取消状态下重复调用返回 OK/kCancelled；
  // 已提交状态下调用返回 kConflict；未知编号返回 kNotFound。
  Status Cancel(const std::string& id, HandoverState* state_out = nullptr);

  // 查询编号 id 的交接状态（未知编号返回 kUnknown）。
  HandoverState State(const std::string& id);

  // ---------------- 业务读取 ----------------
  //
  // 只能看到已提交的业务数据；未落定交接的批次与内部元数据均不可见。
  Status Get(const ReadOptions& options, const leveldb::Slice& key,
             std::string* value);

  // 返回按默认字节序遍历业务键空间的迭代器（调用方负责 delete，
  // 且须在本对象析构前删除）。Next/Prev 要求 Valid() 为真。
  Iterator* NewIterator(const ReadOptions& options);

  // 建立读快照。快照建立之后提交的交接不影响该快照的视图。
  // 使用完须调用 ReleaseSnapshot。
  const Snapshot* GetSnapshot();
  void ReleaseSnapshot(const Snapshot* snapshot);

  // 触发一次全量人工压实（测试与维护用）。
  void Compact();

 private:
  class Impl;
  explicit HandoverDB(Impl* impl);
  Status Recover();  // 打开时恢复交接记录并重新武装保护
  Impl* impl_;
};

// 业务键空间迭代器。key() 返回去掉内部前缀后的原始业务键。
class Iterator {
 public:
  Iterator(const Iterator&) = delete;
  Iterator& operator=(const Iterator&) = delete;
  ~Iterator();

  bool Valid() const;
  void SeekToFirst();
  void SeekToLast();
  void Seek(const leveldb::Slice& target);
  void Next();  // 要求 Valid()
  void Prev();  // 要求 Valid()
  leveldb::Slice key() const;    // 要求 Valid()
  leveldb::Slice value() const;  // 要求 Valid()
  Status status() const;

 private:
  friend class HandoverDB;
  class Impl;
  explicit Iterator(Impl* impl);
  Impl* impl_;
};

// 读快照句柄（不透明）。由 HandoverDB::GetSnapshot 创建，
// HandoverDB::ReleaseSnapshot 释放。
class Snapshot {
 public:
  Snapshot(const Snapshot&) = delete;
  Snapshot& operator=(const Snapshot&) = delete;

 private:
  friend class HandoverDB;
  friend class Iterator;
  Snapshot(leveldb::DB* db, const leveldb::Snapshot* rep) : db_(db), rep_(rep) {}
  ~Snapshot() = default;
  leveldb::DB* db_;
  const leveldb::Snapshot* rep_;
};

}  // namespace handover

#endif  // HANDOVER_DB_H_
