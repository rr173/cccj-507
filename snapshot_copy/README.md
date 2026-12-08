# LevelDB 读快照物理复制（CopySnapshot）

把一个**仍打开、仍在写入**的 LevelDB 库在某个读快照时刻的完整状态，
生成到一个**尚不存在的目标路径**，产出一个能用普通 `leveldb::DB::Open()`
打开、可独立读写的 LevelDB 库。

## 1. 公共接口

头文件：`snapshot_copy/snapshot_copy.h`

```cpp
namespace leveldb {

struct SnapshotCopyOptions {
  // 发布前 fsync 所有新建文件、所在目录及父目录；默认 true。
  bool sync = true;
};

// 用 db 上仍然有效的 snapshot，在 target_path 生成独立可写的副本。
// 要求：
//   - snapshot 由 db->GetSnapshot() 取得且尚未 ReleaseSnapshot；
//   - db 使用默认 leveldb.BytewiseComparator（默认字节序比较器）；
//   - target_path 与源库在同一个 Linux 文件系统上（硬链接不能跨挂载点）；
//   - target_path 当前不存在。
Status CopySnapshot(DB* db,
                    const Snapshot* snapshot,
                    const std::string& target_path,
                    const SnapshotCopyOptions& options = SnapshotCopyOptions());

}  // namespace leveldb
```

返回语义：

| 情况 | 行为 |
| --- | --- |
| 成功 | `target_path` 成为完整、可独立打开的 LevelDB 库 |
| `target_path` 已存在 | 返回错误，**原内容原样保留**，不创建任何临时目录残留 |
| 快照已释放 / 属于别的库 / 为 NULL | 返回 `InvalidArgument` |
| 源与目标不在同一文件系统 | 返回带 `EXDEV` 说明的 `IOError` |
| 构建中途任何 IO 失败 | 删除临时目录后返回错误，`target_path` 不出现 |

## 2. 使用示例

```cpp
#include "leveldb/db.h"
#include "snapshot_copy/snapshot_copy.h"

leveldb::DB* db;
leveldb::Options o;
o.create_if_missing = true;
leveldb::DB::Open(o, "/data/gateway", &db);

// ... 设备读数持续写入 ...

const leveldb::Snapshot* snap = db->GetSnapshot();   // 工程师持有的读快照

// 这之后源库的任何写入/删除都不会进入副本
leveldb::Status s = leveldb::CopySnapshot(db, snap, "/data/gateway_clone");
if (!s.ok()) { /* 处理错误 */ }

db->ReleaseSnapshot(snap);

// 像普通库一样打开副本（create_if_missing=false）
leveldb::DB* clone;
leveldb::Options co;
co.create_if_missing = false;
leveldb::DB::Open(co, "/data/gateway_clone", &clone);
// clone 的首次全量扫描与 snap 时刻的键值、单键删除、区间删除完全一致
```

## 3. 工作原理（为什么 16 MiB 剩余空间足够复制 128 MiB 库）

LevelDB 的 SST 文件是**不可变**的。一个快照完全由两样东西描述：

1. 该快照序号可见的 SST 文件集合（及其层级）；
2. 快照序号本身。

因此副本不需要逻辑复制数据块：

- **绝大多数 SST 直接 `link(2)` 硬链接**到目标目录，与源库共享 inode，
  额外占用几乎为零（仅目录项）。源库后续压实删除旧文件时，因为 inode
  仍被副本引用，数据不会消失；两库的压实、关闭、删除彼此独立。
- 对**跨越快照序号**的 SST（快照后的 memtable 落盘形成、混有序号更大的
  条目），逐条目精确扫描，只重写序号 `<= snapshot_seq` 的条目；这类表
  通常很小。点删除（`kTypeDeletion`）与区间删除（`kTypeRangeDeletion`）
  墓碑按同样的序号规则保留，因此快照时刻的删除效果完整保留。
- 重新生成只描述该文件集合的 **MANIFEST + CURRENT**，**不复制任何 WAL**。
  快照状态完全由 SST + MANIFEST 表达，源库最后一批只写了一半的 WAL
  根本不可能进入副本。
- 所有构建发生在目标同级的唯一临时目录
  `.<名字>.snapcopy.<pid>.<n>.tmp`，完成后用一次重命名原子发布。
  生产路径使用 `renameat2(RENAME_NOREPLACE)`：若目标在最后检查后被别的
  进程创建，发布以 `EEXIST` 失败而**绝不覆盖**已存在目录；老内核无
  `renameat2` 时回退到 `rename(2)`（仍有前置存在性检查）。进程在任何时刻
  崩溃：要么临时目录尚未发布（目标路径不存在），要么已经是完整可打开的
  副本。`sync=true` 时发布前后都 fsync 目录，掉电也满足同样的原子性。

### 关键的并发正确性

快照可能覆盖仍在 memtable 中、尚未落盘的条目。实现里
`SnapshotCopy_FlushForSnapshot()` 与版本文件集的捕获在**同一把 DB 互斥锁
的同一临界区**内完成：强制切换当前 memtable 并等待后台 flush 结束，期间
客户端写线程只能阻塞在锁上，无法把快照时刻的条目插到“切换”和“捕获”之间；
而后台压实会在文件 IO 时释放锁，照常运行。锁释放之后才进入新 memtable 的
写入天然被排除在捕获的文件集之外。

## 4. 磁盘与内存开销

- 数据块：硬链接共享，**零额外数据块**；只有跨快照表重写、MANIFEST、
  CURRENT 占用新块。128 MiB 压实库的实测新增占用为个位数 KiB 量级，
  远低于 16 MiB 预留。
- 重写表时顺序读源 SST、顺序写新 SST；为判定一张表是否跨快照，需要对
  每个 SST 做一次顺序扫描（遇到序号更大的条目即提前停止）。
- 副本首次被 `DB::Open` 时会像任何可写库一样创建一个**新的空 WAL**，
  这是正常行为，不影响其初始内容等于快照。

## 5. 构建与测试

```bash
cd snapshot_copy
./run_tests.sh
```

脚本会构建根目录的 `libleveldb.a`、编入本特性、编译并运行测试。
也可只跑部分测试：

```bash
LEVELDB_TESTS=FullScale ./run_tests.sh      # 只跑名字含 FullScale 的用例
```

测试套件（`snapshot_copy_test.cc`，17 个用例）覆盖：

- 基本内容一致、快照后覆盖的 64 个相邻键在副本中保留**旧值**；
- 单键删除、区间删除在快照时刻的效果保留，快照之后的删除不泄漏；
- 目标路径已存在时报错且原内容不变、无临时目录残留；
- 已释放/NULL 快照被拒绝；
- 两库独立读写、各自压实、删除源库后副本仍完好且可再次打开；
- memtable 未落盘数据被纳入（触发跨快照表重写路径）；
- 跨快照表中的区间墓碑按序号正确过滤；
- 重写表保留原层级，副本侧全量压实不破坏同层非重叠不变量；
- 4 个写线程 + 多时点快照 + 后台压实并发，每个副本都与各自快照逐键一致；
- 网关场景磁盘预算（计量新增实际磁盘块）；
- **完整 32768 键 × 4 KiB（128 MiB）**：副本全量扫描 32768 键、
  64 个覆盖键为旧值、复制耗时与新增块占用打印出来；
- 故障注入（MANIFEST/CURRENT 写失败、最终 rename 失败）后无目标、无残留，
  且之后重试成功；
- **真实硬崩溃**：独立 helper 进程（`crash_child.cc`，经 exec 启动、带完整
  LevelDB 线程池，等价于崩溃后重启）在创建文件的不同阶段 `_exit` 强杀，
  验证目标路径要么不存在、要么是完整副本，且留下的临时目录不影响后续重试；
- 截断 WAL 模拟半写批次：确认数据不进入副本、副本目录无 WAL、
  源库重开后已确认的同步写入仍在、半写批次不生效；
- 成功返回后模拟进程崩溃，仅靠磁盘状态即可打开完整副本。

> 说明：不能用 `fork()` 模拟崩溃——fork 不复制 LevelDB 的后台工作线程，
> 子进程里 flush 任务无人执行会死锁。真实崩溃后的状态是“进程重启”，
> 因此硬崩溃测试用 exec 独立进程建模。

### 关于 16 MiB 真实 ENOSPC

本环境无特权、不可挂载小容量 tmpfs，因此测试用 `st_blocks` 精确计量复制
**实际新增的磁盘块**（硬链接的同一 inode 只计一次），断言其远低于
16 MiB。在有 root 或 user namespace 的机器上可做端到端 ENOSPC 验证：

```bash
mkdir -p /tmp/gw && sudo mount -t tmpfs -o size=144m tmpfs /tmp/gw
# 源库（约128MiB）+ 复制产物放在 /tmp/gw，令其剩余空间约 16MiB 后运行
# FullScale32768KeysHardLinkBudget 对应的逻辑即可观察到复制成功。
```

## 6. 文件清单

| 文件 | 作用 |
| --- | --- |
| `snapshot_copy/snapshot_copy.h` | 公共接口 |
| `snapshot_copy/snapshot_copy.cc` | 复制实现（硬链接/重写/MANIFEST/原子发布） |
| `snapshot_copy/snapshot_copy_internal.h` | 内部数据结构与测试钩子 |
| `snapshot_copy/snapshot_copy_test.cc` | 可重复运行的测试套件（17 个用例） |
| `snapshot_copy/crash_child.cc` | 硬崩溃测试的独立进程 helper |
| `snapshot_copy/Makefile`, `run_tests.sh` | 构建与测试入口 |
| `db/db_impl.h/.cc` | 新增快照校验、原子 flush、文件集捕获访问器 |
| `db/version_set.h`, `db/snapshot.h` | 最小只读访问器 |
