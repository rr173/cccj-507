// handover_db.cc —— 交接两阶段写接口实现
//
// 实现要点
// ========
//
// 1. 键空间编码
//    业务键 k 落库为 "\x01" + k；交接元数据记录落库为 "\x00H" + id。
//    二者前缀不同，互不可见；业务键空间内部区间为 ["\x01", "\x02")。
//    统一前缀不改变默认字节序下的相对顺序，DeleteRange 的半开区间
//    [b, e) 映射为 ["\x01"+b, "\x01"+e)，语义不变。
//
// 2. 交接记录（元数据）
//    键 "\x00H"+id，值为 1 字节状态 + 批次规范化编码：
//      'P' 已预备 / 'C' 已提交 / 'X' 已取消。
//    规范化编码按批内顺序记录每个操作：
//      'P' len(key) key len(value) value   —— Put
//      'D' len(key) key                    —— Delete
//      'R' len(begin) begin len(end) end   —— DeleteRange（半开区间）
//    该编码用于：崩溃恢复后重建保护范围、提交时重放批次、
//    以及“相同编号相同内容”幂等判定（逐字节比较）。
//
// 3. 原子性与持久性
//    Prepare/Commit/Cancel 各自对应 LevelDB 的**一个** WriteBatch
//    （Commit 的批次 = 用户操作 + 状态记录），以 sync=true 写入。
//    LevelDB 保证单个 WriteBatch 的 WAL 记录要么完整重放、要么整体
//    丢弃（尾部残缺记录被恢复流程忽略），因此任何操作在崩溃后只呈现
//    “操作前”或“操作完成”两种完整结果。LevelDB 在整批应用进 memtable
//    之后才发布最新序列号，读者（含快照）对单批写入只见全有或全无，
//    提交因此“一次可见”，而先前建立的快照继续看到原有内容。
//
// 4. 并发
//    所有写路径（Write/Prepare/Commit/Cancel）共用一把互斥锁：
//    冲突检查与写入/保护登记原子完成，LevelDB 内部写者队列本就来串行化，
//    因此不损失写并发。读路径不加锁。交接处于已预备期间不持有任何锁，
//    不相干写入、读取与后台压实照常进行。

#include "handover_db.h"

#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <utility>
#include <vector>

#include "leveldb/iterator.h"
#include "leveldb/options.h"

namespace handover {

// ---------------------------------------------------------------- 工具

const char* HandoverStateName(HandoverState state) {
  switch (state) {
    case HandoverState::kUnknown:
      return "unknown";
    case HandoverState::kPrepared:
      return "prepared";
    case HandoverState::kCommitted:
      return "committed";
    case HandoverState::kCancelled:
      return "cancelled";
  }
  return "?";
}

std::string Status::ToString() const {
  if (code_ == kOk) return "OK";
  const char* name = "?";
  switch (code_) {
    case kNotFound: name = "NotFound"; break;
    case kCorruption: name = "Corruption"; break;
    case kNotSupported: name = "NotSupported"; break;
    case kInvalidArgument: name = "InvalidArgument"; break;
    case kIOError: name = "IOError"; break;
    case kConflict: name = "Conflict"; break;
    case kOk: break;
  }
  return std::string(name) + ": " + message_;
}

Status Status::FromLevelDB(const leveldb::Status& s) {
  if (s.ok()) return OK();
  if (s.IsNotFound()) return NotFound(s.ToString());
  if (s.IsCorruption()) return Corruption(s.ToString());
  if (s.IsIOError()) return IOError(s.ToString());
  if (s.IsNotSupportedError()) return NotSupported(s.ToString());
  if (s.IsInvalidArgument()) return InvalidArgument(s.ToString());
  return Corruption(s.ToString());
}

namespace {

// 业务键 / 元数据键前缀。
const char kUserPrefix = '\x01';
const std::string kMetaPrefix("\x00H", 2);  // 元数据键 = kMetaPrefix + 交接编号
const std::string kUserBegin(1, '\x01');    // 业务键空间下界（含）
const std::string kUserEnd(1, '\x02');      // 业务键空间上界（不含）

std::string UserToInternal(const leveldb::Slice& user_key) {
  std::string r;
  r.reserve(1 + user_key.size());
  r.push_back(kUserPrefix);
  r.append(user_key.data(), user_key.size());
  return r;
}

std::string MetaKey(const std::string& id) { return kMetaPrefix + id; }

// 与 LevelDB BytewiseComparator 一致的无符号字节序比较。
int Cmp(const leveldb::Slice& a, const leveldb::Slice& b) { return a.compare(b); }

struct BytewiseLess {
  bool operator()(const std::string& a, const std::string& b) const {
    return leveldb::Slice(a).compare(leveldb::Slice(b)) < 0;
  }
};

// 一笔未落定交接的保护范围：批次触及的全部单键与删除区间。
struct Protection {
  std::set<std::string, BytewiseLess> points;                 // 单键
  std::vector<std::pair<std::string, std::string>> ranges;    // 半开区间 [b, e)
  void Clear() {
    points.clear();
    ranges.clear();
  }
};

bool RangeCoversPoint(const std::string& begin, const std::string& end,
                      const std::string& p) {
  return Cmp(begin, p) <= 0 && Cmp(p, end) < 0;
}

bool RangesOverlap(const std::string& b1, const std::string& e1,
                   const std::string& b2, const std::string& e2) {
  return Cmp(b1, e2) < 0 && Cmp(b2, e1) < 0;
}

bool ProtectionsConflict(const Protection& a, const Protection& b) {
  for (const std::string& p : a.points) {
    if (b.points.find(p) != b.points.end()) return true;
    for (const auto& r : b.ranges) {
      if (RangeCoversPoint(r.first, r.second, p)) return true;
    }
  }
  for (const auto& ra : a.ranges) {
    for (const auto& rb : b.ranges) {
      if (RangesOverlap(ra.first, ra.second, rb.first, rb.second)) return true;
    }
    for (const std::string& p : b.points) {
      if (RangeCoversPoint(ra.first, ra.second, p)) return true;
    }
  }
  return false;
}

// ---------------------------------------------------- 批次规范化编码/解码

void PutFixed32(std::string* dst, uint32_t v) {
  char buf[4];
  buf[0] = static_cast<char>(v & 0xff);
  buf[1] = static_cast<char>((v >> 8) & 0xff);
  buf[2] = static_cast<char>((v >> 16) & 0xff);
  buf[3] = static_cast<char>((v >> 24) & 0xff);
  dst->append(buf, 4);
}

bool GetFixed32(leveldb::Slice* src, uint32_t* v) {
  if (src->size() < 4) return false;
  const unsigned char* p =
      reinterpret_cast<const unsigned char*>(src->data());
  *v = static_cast<uint32_t>(p[0]) | (static_cast<uint32_t>(p[1]) << 8) |
       (static_cast<uint32_t>(p[2]) << 16) | (static_cast<uint32_t>(p[3]) << 24);
  src->remove_prefix(4);
  return true;
}

void PutLengthPrefixed(std::string* dst, const leveldb::Slice& s) {
  PutFixed32(dst, static_cast<uint32_t>(s.size()));
  dst->append(s.data(), s.size());
}

bool GetLengthPrefixed(leveldb::Slice* src, leveldb::Slice* out) {
  uint32_t len = 0;
  if (!GetFixed32(src, &len)) return false;
  if (src->size() < len) return false;
  *out = leveldb::Slice(src->data(), len);
  src->remove_prefix(len);
  return true;
}

struct EncodedBatch {
  std::string canonical;             // 规范化编码（幂等比较/恢复/重放用）
  leveldb::WriteBatch transformed;   // 键已加内部前缀的可写批次
  Protection protection;             // 本批触及的单键与区间
  int op_count = 0;
};

// 将用户批次单遍编码为：规范化串 + 变换后批次 + 保护范围。
class BatchEncoder : public leveldb::WriteBatch::Handler {
 public:
  explicit BatchEncoder(EncodedBatch* out) : out_(out) {}

  void Put(const leveldb::Slice& key, const leveldb::Slice& value) override {
    if (failed_) return;
    out_->canonical.push_back('P');
    PutLengthPrefixed(&out_->canonical, key);
    PutLengthPrefixed(&out_->canonical, value);
    out_->transformed.Put(UserToInternal(key), value);
    out_->protection.points.insert(key.ToString());
    ++out_->op_count;
  }

  void Delete(const leveldb::Slice& key) override {
    if (failed_) return;
    out_->canonical.push_back('D');
    PutLengthPrefixed(&out_->canonical, key);
    out_->transformed.Delete(UserToInternal(key));
    out_->protection.points.insert(key.ToString());
    ++out_->op_count;
  }

  void RangeDelete(const leveldb::Slice& begin, const leveldb::Slice& end) override {
    if (failed_) return;
    if (Cmp(begin, end) >= 0) {
      failed_ = true;
      return;
    }
    out_->canonical.push_back('R');
    PutLengthPrefixed(&out_->canonical, begin);
    PutLengthPrefixed(&out_->canonical, end);
    out_->transformed.DeleteRange(UserToInternal(begin), UserToInternal(end));
    out_->protection.ranges.emplace_back(begin.ToString(), end.ToString());
    ++out_->op_count;
  }

  bool failed() const { return failed_; }

 private:
  EncodedBatch* out_;
  bool failed_ = false;
};

Status EncodeBatch(const leveldb::WriteBatch& batch, EncodedBatch* out) {
  BatchEncoder encoder(out);
  leveldb::Status s = batch.Iterate(&encoder);
  if (!s.ok()) return Status::FromLevelDB(s);
  if (encoder.failed()) {
    return Status::InvalidArgument(
        "DeleteRange requires begin < end (bytewise order)");
  }
  return Status::OK();
}

// 严格解析规范化编码；transformed / protection 均可为空指针表示不需要。
bool DecodeCanonical(const std::string& content,
                     leveldb::WriteBatch* transformed,
                     Protection* protection) {
  leveldb::Slice src(content);
  while (!src.empty()) {
    const char tag = src[0];
    src.remove_prefix(1);
    leveldb::Slice key, value, end;
    switch (tag) {
      case 'P':
        if (!GetLengthPrefixed(&src, &key) || !GetLengthPrefixed(&src, &value)) {
          return false;
        }
        if (transformed != nullptr) transformed->Put(UserToInternal(key), value);
        if (protection != nullptr) protection->points.insert(key.ToString());
        break;
      case 'D':
        if (!GetLengthPrefixed(&src, &key)) return false;
        if (transformed != nullptr) transformed->Delete(UserToInternal(key));
        if (protection != nullptr) protection->points.insert(key.ToString());
        break;
      case 'R':
        if (!GetLengthPrefixed(&src, &key) || !GetLengthPrefixed(&src, &end)) {
          return false;
        }
        if (Cmp(key, end) >= 0) return false;
        if (transformed != nullptr) {
          transformed->DeleteRange(UserToInternal(key), UserToInternal(end));
        }
        if (protection != nullptr) {
          protection->ranges.emplace_back(key.ToString(), end.ToString());
        }
        break;
      default:
        return false;
    }
  }
  return true;
}

// -------------------------------------------------------- 元数据记录编码

char StateToChar(HandoverState s) {
  switch (s) {
    case HandoverState::kPrepared: return 'P';
    case HandoverState::kCommitted: return 'C';
    case HandoverState::kCancelled: return 'X';
    case HandoverState::kUnknown: break;
  }
  return '?';
}

bool CharToState(char c, HandoverState* s) {
  switch (c) {
    case 'P': *s = HandoverState::kPrepared; return true;
    case 'C': *s = HandoverState::kCommitted; return true;
    case 'X': *s = HandoverState::kCancelled; return true;
  }
  return false;
}

std::string MetaValue(HandoverState state, const std::string& canonical) {
  std::string v;
  v.reserve(1 + canonical.size());
  v.push_back(StateToChar(state));
  v.append(canonical);
  return v;
}

}  // namespace

// ------------------------------------------------------------- Impl

class HandoverDB::Impl {
 public:
  struct Record {
    HandoverState state = HandoverState::kUnknown;
    std::string content;     // 批次规范化编码
    Protection protection;   // 仅 state == kPrepared 时有效
  };

  leveldb::DB* db = nullptr;
  std::mutex mu;                    // 保护 records，并使“检查+写入”原子化
  std::map<std::string, Record> records;  // 全部交接记录（含已落定）

  // 调用时需持有 mu。
  bool ConflictsWithPreparedLocked(const Protection& prot) const {
    for (const auto& kv : records) {
      const Record& r = kv.second;
      if (r.state == HandoverState::kPrepared &&
          ProtectionsConflict(r.protection, prot)) {
        return true;
      }
    }
    return false;
  }
};

// 打开时扫描元数据键空间，恢复交接状态并重新武装未落定交接的保护。
Status HandoverDB::Recover() {
  leveldb::Iterator* it = impl_->db->NewIterator(leveldb::ReadOptions());
  Status result = Status::OK();
  for (it->Seek(kMetaPrefix);
       it->Valid() && it->key().starts_with(kMetaPrefix); it->Next()) {
    leveldb::Slice raw_key = it->key();
    raw_key.remove_prefix(kMetaPrefix.size());
    const std::string id = raw_key.ToString();

    const leveldb::Slice value = it->value();
    if (value.size() < 1) {
      result = Status::Corruption("handover record too short: " + id);
      break;
    }
    HandoverState state;
    if (!CharToState(value[0], &state)) {
      result = Status::Corruption("handover record has bad state: " + id);
      break;
    }
    const std::string content(value.data() + 1, value.size() - 1);
    HandoverDB::Impl::Record rec;
    rec.state = state;
    rec.content = content;
    if (state == HandoverState::kPrepared) {
      if (!DecodeCanonical(content, nullptr, &rec.protection)) {
        result = Status::Corruption("handover record has bad batch: " + id);
        break;
      }
    } else {
      // 已落定记录的内容仅用于幂等比较，同样必须可解析。
      if (!DecodeCanonical(content, nullptr, nullptr)) {
        result = Status::Corruption("handover record has bad batch: " + id);
        break;
      }
    }
    impl_->records[id] = std::move(rec);
  }
  if (result.ok() && !it->status().ok()) {
    result = Status::FromLevelDB(it->status());
  }
  delete it;
  return result;
}

// ------------------------------------------------------------- Iterator

class Iterator::Impl {
 public:
  Impl(leveldb::Iterator* it, const Snapshot* owned_snapshot)
      : it(it), owned_snapshot(owned_snapshot) {}
  leveldb::Iterator* it;
  const Snapshot* owned_snapshot;  // 为空表示使用调用方提供的快照
};

// ------------------------------------------------------------- HandoverDB

HandoverDB::HandoverDB(Impl* impl) : impl_(impl) {}

HandoverDB::~HandoverDB() {
  delete impl_->db;
  delete impl_;
}

Status HandoverDB::Open(const std::string& dbname, const Options& options,
                        HandoverDB** dbptr) {
  *dbptr = nullptr;
  leveldb::Options lo;
  lo.create_if_missing = options.create_if_missing;
  lo.error_if_exists = options.error_if_exists;
  lo.paranoid_checks = options.paranoid_checks;
  if (options.write_buffer_size != 0) lo.write_buffer_size = options.write_buffer_size;
  if (options.max_open_files != 0) lo.max_open_files = options.max_open_files;

  leveldb::DB* raw = nullptr;
  leveldb::Status s = leveldb::DB::Open(lo, dbname, &raw);
  if (!s.ok()) return Status::FromLevelDB(s);

  Impl* impl = new Impl;
  impl->db = raw;
  std::unique_ptr<HandoverDB> h(new HandoverDB(impl));
  Status st = h->Recover();
  if (!st.ok()) return st;  // unique_ptr 析构时关闭数据库
  *dbptr = h.release();
  return Status::OK();
}

Status HandoverDB::Write(const leveldb::WriteOptions& options,
                         const leveldb::WriteBatch& batch) {
  EncodedBatch enc;
  Status es = EncodeBatch(batch, &enc);
  if (!es.ok()) return es;
  if (enc.op_count == 0) return Status::OK();  // 空批：无操作

  std::lock_guard<std::mutex> lock(impl_->mu);
  if (impl_->ConflictsWithPreparedLocked(enc.protection)) {
    return Status::Conflict(
        "batch touches keys/ranges protected by a pending handover");
  }
  return Status::FromLevelDB(impl_->db->Write(options, &enc.transformed));
}

Status HandoverDB::Put(const leveldb::WriteOptions& options,
                       const leveldb::Slice& key, const leveldb::Slice& value) {
  leveldb::WriteBatch batch;
  batch.Put(key, value);
  return Write(options, batch);
}

Status HandoverDB::Delete(const leveldb::WriteOptions& options,
                          const leveldb::Slice& key) {
  leveldb::WriteBatch batch;
  batch.Delete(key);
  return Write(options, batch);
}

Status HandoverDB::DeleteRange(const leveldb::WriteOptions& options,
                               const leveldb::Slice& begin,
                               const leveldb::Slice& end) {
  leveldb::WriteBatch batch;
  batch.DeleteRange(begin, end);
  return Write(options, batch);
}

Status HandoverDB::Prepare(const std::string& id,
                           const leveldb::WriteBatch& batch,
                           HandoverState* state_out) {
  EncodedBatch enc;
  Status es = EncodeBatch(batch, &enc);
  if (!es.ok()) return es;
  if (enc.op_count == 0) {
    return Status::InvalidArgument("handover batch must be non-empty");
  }

  std::lock_guard<std::mutex> lock(impl_->mu);
  auto it = impl_->records.find(id);
  if (it != impl_->records.end()) {
    if (it->second.content == enc.canonical) {
      // 相同编号 + 相同内容重送：返回已记录状态（幂等）。
      if (state_out != nullptr) *state_out = it->second.state;
      return Status::OK();
    }
    return Status::Conflict("handover id already used with a different batch: " +
                            id);
  }
  if (impl_->ConflictsWithPreparedLocked(enc.protection)) {
    return Status::Conflict(
        "handover batch touches keys/ranges protected by a pending handover");
  }

  // 先同步持久化预备记录，再在内存中登记保护（持锁完成，无空档）。
  leveldb::WriteBatch meta;
  meta.Put(MetaKey(id), MetaValue(HandoverState::kPrepared, enc.canonical));
  leveldb::WriteOptions wo;
  wo.sync = true;
  Status ws = Status::FromLevelDB(impl_->db->Write(wo, &meta));
  if (!ws.ok()) return ws;

  Impl::Record rec;
  rec.state = HandoverState::kPrepared;
  rec.content = std::move(enc.canonical);
  rec.protection = std::move(enc.protection);
  impl_->records[id] = std::move(rec);
  if (state_out != nullptr) *state_out = HandoverState::kPrepared;
  return Status::OK();
}

Status HandoverDB::Commit(const std::string& id, HandoverState* state_out) {
  std::lock_guard<std::mutex> lock(impl_->mu);
  auto it = impl_->records.find(id);
  if (it == impl_->records.end()) {
    return Status::NotFound("unknown handover id: " + id);
  }
  Impl::Record& rec = it->second;
  switch (rec.state) {
    case HandoverState::kCommitted:
      if (state_out != nullptr) *state_out = HandoverState::kCommitted;
      return Status::OK();  // 同一决定重送
    case HandoverState::kCancelled:
      return Status::Conflict("handover already cancelled: " + id);
    case HandoverState::kPrepared:
      break;
    case HandoverState::kUnknown:
      return Status::Corruption("handover record in bad state: " + id);
  }

  // 单个 WriteBatch：用户操作（按原批内顺序重放）+ 状态记录，原子生效。
  leveldb::WriteBatch commit_batch;
  if (!DecodeCanonical(rec.content, &commit_batch, nullptr)) {
    return Status::Corruption("handover record has bad batch: " + id);
  }
  commit_batch.Put(MetaKey(id),
                   MetaValue(HandoverState::kCommitted, rec.content));
  leveldb::WriteOptions wo;
  wo.sync = true;
  Status ws = Status::FromLevelDB(impl_->db->Write(wo, &commit_batch));
  if (!ws.ok()) return ws;

  rec.state = HandoverState::kCommitted;
  rec.protection.Clear();  // 提交完成，保护解除
  if (state_out != nullptr) *state_out = HandoverState::kCommitted;
  return Status::OK();
}

Status HandoverDB::Cancel(const std::string& id, HandoverState* state_out) {
  std::lock_guard<std::mutex> lock(impl_->mu);
  auto it = impl_->records.find(id);
  if (it == impl_->records.end()) {
    return Status::NotFound("unknown handover id: " + id);
  }
  Impl::Record& rec = it->second;
  switch (rec.state) {
    case HandoverState::kCancelled:
      if (state_out != nullptr) *state_out = HandoverState::kCancelled;
      return Status::OK();  // 同一决定重送
    case HandoverState::kCommitted:
      return Status::Conflict("handover already committed: " + id);
    case HandoverState::kPrepared:
      break;
    case HandoverState::kUnknown:
      return Status::Corruption("handover record in bad state: " + id);
  }

  leveldb::WriteBatch meta;
  meta.Put(MetaKey(id), MetaValue(HandoverState::kCancelled, rec.content));
  leveldb::WriteOptions wo;
  wo.sync = true;
  Status ws = Status::FromLevelDB(impl_->db->Write(wo, &meta));
  if (!ws.ok()) return ws;

  rec.state = HandoverState::kCancelled;
  rec.protection.Clear();  // 取消完成，保护解除
  if (state_out != nullptr) *state_out = HandoverState::kCancelled;
  return Status::OK();
}

HandoverState HandoverDB::State(const std::string& id) {
  std::lock_guard<std::mutex> lock(impl_->mu);
  auto it = impl_->records.find(id);
  return it == impl_->records.end() ? HandoverState::kUnknown : it->second.state;
}

Status HandoverDB::Get(const ReadOptions& options, const leveldb::Slice& key,
                       std::string* value) {
  leveldb::ReadOptions ro;
  if (options.snapshot != nullptr) ro.snapshot = options.snapshot->rep_;
  return Status::FromLevelDB(impl_->db->Get(ro, UserToInternal(key), value));
}

Iterator* HandoverDB::NewIterator(const ReadOptions& options) {
  leveldb::ReadOptions ro;
  const Snapshot* owned = nullptr;
  if (options.snapshot != nullptr) {
    ro.snapshot = options.snapshot->rep_;
  } else {
    // 固定一个一致的读视图，生命周期随迭代器。
    owned = new Snapshot(impl_->db, impl_->db->GetSnapshot());
    ro.snapshot = owned->rep_;
  }
  leveldb::Iterator* raw = impl_->db->NewIterator(ro);
  return new Iterator(new Iterator::Impl(raw, owned));
}

const Snapshot* HandoverDB::GetSnapshot() {
  return new Snapshot(impl_->db, impl_->db->GetSnapshot());
}

void HandoverDB::ReleaseSnapshot(const Snapshot* snapshot) {
  if (snapshot == nullptr) return;
  snapshot->db_->ReleaseSnapshot(snapshot->rep_);
  delete snapshot;
}

void HandoverDB::Compact() { impl_->db->CompactRange(nullptr, nullptr); }

Iterator::Iterator(Impl* impl) : impl_(impl) {}

Iterator::~Iterator() {
  delete impl_->it;
  if (impl_->owned_snapshot != nullptr) {
    const Snapshot* s = impl_->owned_snapshot;
    s->db_->ReleaseSnapshot(s->rep_);
    delete s;
  }
  delete impl_;
}

bool Iterator::Valid() const {
  return impl_->it->Valid() && impl_->it->key().starts_with(kUserBegin);
}

void Iterator::SeekToFirst() { impl_->it->Seek(kUserBegin); }

void Iterator::SeekToLast() {
  impl_->it->Seek(kUserEnd);
  if (impl_->it->Valid()) {
    impl_->it->Prev();
  } else {
    impl_->it->SeekToLast();
  }
  // 落点若不在业务键空间（元数据键或无效），Valid() 自然为假。
}

void Iterator::Seek(const leveldb::Slice& target) {
  impl_->it->Seek(UserToInternal(target));
}

void Iterator::Next() { impl_->it->Next(); }

void Iterator::Prev() { impl_->it->Prev(); }

leveldb::Slice Iterator::key() const {
  leveldb::Slice k = impl_->it->key();
  k.remove_prefix(1);  // 去掉内部前缀，还原业务键
  return k;
}

leveldb::Slice Iterator::value() const { return impl_->it->value(); }

Status Iterator::status() const { return Status::FromLevelDB(impl_->it->status()); }

}  // namespace handover
