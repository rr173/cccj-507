# 交接两阶段写接口（handover_db）

在 LevelDB 之上为采集网关值班程序提供的**可持久化两阶段写**接口：
用自选的交接编号预备一笔非空写批，等设备侧确认后再提交或取消；
预备、提交、取消的状态与保护范围都能经受进程崩溃、日志轮换与压实。

## 目录结构

```
handover/
├── include/handover_db.h      # 接口头文件（含完整中文文档注释）
├── src/handover_db.cc         # 实现
├── example/example.cc         # 值班程序使用示例
├── test/handover_db_test.cc   # 可重复运行的测试套件（12 个用例）
├── Makefile
└── README.md
```

依赖本仓库根目录（`/workspace`）的 LevelDB 静态库
（`out-static/libleveldb.a`，缺失时 Makefile 会自动构建）。

## 构建与运行

```sh
cd handover
make                 # 构建接口、测试与示例
make test            # 运行测试套件（一遍）
make run-tests       # 连续运行 3 轮（ROUNDS=N 可调），验证可重复性
make example         # 运行使用示例
```

## 接口用法

```cpp
#include "handover_db.h"
using handover::HandoverDB;
using handover::HandoverState;
using handover::ReadOptions;
using handover::Status;

// 打开（自动恢复交接记录）
HandoverDB* db = nullptr;
Status s = HandoverDB::Open("/var/lib/gateway/db", HandoverDB::Options(), &db);

// ---- 普通业务写入（任意二进制键，默认字节序）----
leveldb::WriteOptions sync;  sync.sync = true;
leveldb::WriteBatch b;
b.Put("sample/DEV-OLD/0004", "v4");
b.Delete("sample/DEV-OLD/0001");
b.DeleteRange("sample/tmp/", "sample/tmp0");   // 半开区间 [begin, end)
s = db->Write(sync, b);                         // 触及保护范围则整批 kConflict

// ---- 预备交接（批次非空；同步落盘后返回）----
leveldb::WriteBatch handover;
handover.DeleteRange("sample/DEV-OLD/", "sample/DEV-OLD0");
handover.Put("sample/DEV-NEW/0001", "v2(cont)");
s = db->Prepare("handover#42", handover);       // OK => 已预备并持久化

// ---- 状态查询 ----
HandoverState st = db->State("handover#42");
// kUnknown / kPrepared / kCommitted / kCancelled

// ---- 设备确认后：提交（整批一次可见）；放弃则：取消 ----
s = db->Commit("handover#42");                  // 或 db->Cancel("handover#42");

// ---- 读取（只能看到已提交业务数据）----
std::string v;
s = db->Get(ReadOptions(), "sample/DEV-NEW/0001", &v);

// 读快照：提交前建立的快照继续看到原有内容
const handover::Snapshot* snap = db->GetSnapshot();
ReadOptions ro;  ro.snapshot = snap;
s = db->Get(ro, "sample/DEV-OLD/0002", &v);
handover::Iterator* it = db->NewIterator(ro);
// ... 使用完毕：
delete it;
db->ReleaseSnapshot(snap);

delete db;
```

### 返回约定

| 调用 | 结果 |
| --- | --- |
| `Prepare(id, batch)` | 空批/非法区间 → `kInvalidArgument`；批次触及他笔未落定交接的保护 → `kConflict`；`id` 已登记**不同**内容 → `kConflict`；`id` 已登记**相同**内容 → OK 且返回已记录状态（幂等）；否则 OK + `kPrepared` |
| `Commit(id)` | 未知编号 → `kNotFound`；已预备 → 原子提交，OK + `kCommitted`；已提交 → OK + `kCommitted`（重送安全）；已取消 → `kConflict` |
| `Cancel(id)` | 未知编号 → `kNotFound`；已预备 → OK + `kCancelled`；已取消 → OK + `kCancelled`（重送安全）；已提交 → `kConflict` |
| `Write(batch)` | 任意一项触及未落定交接保护的单键/区间 → 整批 `kConflict`、无部分效果；否则原子提交 |
| `State(id)` | `kUnknown` / `kPrepared` / `kCommitted` / `kCancelled` |

`Status::IsConflict()` / `IsNotFound()` / `IsInvalidArgument()` 等可判定类别。

## 语义保证（与需求逐条对应）

1. **预备非空写批、按编号查状态、其后提交或取消**：`Prepare/State/Commit/Cancel`；
   空批返回 `kInvalidArgument`。
2. **默认字节序任意二进制键的 Put/Delete/半开区间删除，批内顺序沿用普通写批**：
   直接使用 `leveldb::WriteBatch`（含 `DeleteRange(begin, end)`，半开区间），
   提交时按原顺序重放。
3. **预备后点查/迭代/读快照只见已有业务数据**：预备只写元数据记录
   （独立键前缀，业务读取不可见），业务数据未动。
4. **提交整批一次可见，先前快照内容不变**：提交 = 一个 LevelDB `WriteBatch`
   （用户操作 + 状态记录），LevelDB 在整批应用后才发布序列号，
   读者与快照对单批只见全有/全无。
5. **取消保留业务数据原状**：仅落一条状态记录。
6. **状态区分 未知/预备/已提交/已取消**：`HandoverState`。
7. **幂等与冲突**：相同编号+相同内容重送返回已记录状态；不同内容同编号
   报 `kConflict`；同一决定重送得原结果；反向决定报 `kConflict`；
   未知编号提交/取消报 `kNotFound`。
8. **确认期间其他线程可继续写入**：未落定交接保护其批次触及的全部单键
   与删除区间（含当前不存在的键）；普通写批或另一笔预备批触及任一受保护
   项即整批 `kConflict` 且无部分效果；完全不相交的写入与交接正常成功；
   读者与后台压实不受影响。提交/取消完成后保护解除。
9. **多写者、多快照、压实交错**：所有写路径共用一把互斥锁，
   “冲突检查 + 写入/保护登记”原子完成；读路径不加锁；快照为 LevelDB
   原生快照，压实由 LevelDB 自行调度。
10. **确认可迟至日志轮换与压实之后；崩溃可恢复**：交接记录是普通 KV
    数据，随 WAL/SST 存活；重开时扫描恢复——仍预备的交接重新武装保护，
    可凭原编号做决定；已确认状态与同步业务写入保留。
11. **操作只呈现“操作前/完成后”两种完整结果**：Prepare/Commit/Cancel
    各自是单个 sync 写批；WAL 记录要么完整重放要么整体丢弃
    （尾部残缺记录被恢复流程忽略），故交接状态、保护范围与业务数据
    始终共同对应某个完整结果；介质中只有残缺记录时保留操作前结果。

## 设计要点

- **键空间隔离**：业务键落库为 `"\x01"+key`，交接记录落库为 `"\x00H"+id`。
  统一前缀保持字节序相对顺序，`DeleteRange [b,e)` 映射为
  `["\x01"+b, "\x01"+e)`；迭代器/点查对调用方完全透明。
- **交接记录**：值为 `状态(1B) + 批次规范化编码`。规范化编码按批内顺序
  记录每个操作，用于崩溃恢复后重建保护、提交时重放、以及“同编号同内容”
  的逐字节幂等比较。
- **保护范围**：内存中按交接编号登记 `单键集合 + 区间列表`；
  写入前整批预检，冲突即整批拒绝（尚未落盘，天然无部分效果）。
- **崩溃恢复**：打开数据库时扫描 `"\x00H"` 前缀——`prepared` 记录重新
  武装保护；`committed/cancelled` 记录用于幂等与冲突判定。
- **WAL 尾部残缺**：LevelDB 恢复流程按记录校验和截断尾部，本接口的
  每个决定都是单条 WAL 记录，不会出现“半个决定”。

## 测试

`test/handover_db_test.cc` 共 12 个用例、300+ 断言，全部可重复运行：

| 用例 | 内容 |
| --- | --- |
| BasicBusinessOps | 基本读写、任意二进制键、快照、元数据不可见、重开保留 |
| PrepareInvisibleCommitAtomic | 预备不可见；提交原子可见；提交前快照/迭代器视图不变 |
| CancelKeepsData | 取消后业务数据原状、保护解除 |
| ProtectionConflicts | 单键/区间保护（含不存在的键）、整批冲突无部分效果、预备批互斥、相邻区间、保护解除 |
| IdempotencyAndDecisionRules | 重送幂等、内容冲突、反向决定、未知编号、空批/非法区间 |
| ReopenPersistence | 重开后状态保留、保护重新武装、凭原编号提交 |
| LogRotationAndCompaction | 小写缓冲制造多轮日志轮换与压实后交接仍可落定 |
| ConcurrentWritersReaders | 多写者 + 快照读者并发：冲突整批拒绝、提交全有/全无（5 轮） |
| CrashRecovery | fork 子进程 `_exit` 模拟崩溃：预备/提交/取消后的恢复行为 |
| TornWal | 向 WAL 尾部追加残缺字节，重开后保留操作前完整结果 |
| DeleteRangeSemantics | 批内顺序（Put→区间删→Put）、半开区间、快照、压实、重开、二进制键 |
| IteratorWrapper | 前缀剥离、Seek/Prev 边界、空键空间、元数据不泄漏、快照迭代 |
