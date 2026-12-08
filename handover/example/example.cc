// example.cc —— 值班程序使用交接两阶段写的完整示例
//
// 场景：采集网关要把设备从旧编号 DEV-OLD 换到新编号 DEV-NEW。
// 需要等“设备侧确认”后才执行：清掉旧编号下的一段采样数据，
// 并在新编号下写入接续记录。期间其他采集线程照常写入。

#include <cstdio>
#include <string>

#include "handover_db.h"

using handover::HandoverDB;
using handover::HandoverState;
using handover::ReadOptions;
using handover::Status;

static leveldb::WriteOptions Sync() {
  leveldb::WriteOptions o;
  o.sync = true;
  return o;
}

static void PrintState(HandoverDB* db, const std::string& id) {
  printf("  State(%s) = %s\n", id.c_str(),
         handover::HandoverStateName(db->State(id)));
}

int main() {
  const std::string dir = "/tmp/handover_example_db";
  {
    HandoverDB* db = nullptr;
    Status s = HandoverDB::Open(dir, HandoverDB::Options(), &db);
    if (!s.ok()) {
      fprintf(stderr, "open failed: %s\n", s.ToString().c_str());
      return 1;
    }

    // 其他采集线程的正常写入（与交接不相交，随时可写）
    db->Put(Sync(), "sample/DEV-OLD/0001", "v1");
    db->Put(Sync(), "sample/DEV-OLD/0002", "v2");
    db->Put(Sync(), "sample/DEV-OLD/0003", "v3");

    // 1) 预备交接：清掉旧编号下一段数据 + 写入新编号接续记录。
    //    批次同步落盘后才返回，此后进程崩溃也不会丢。
    leveldb::WriteBatch handover;
    handover.DeleteRange("sample/DEV-OLD/", "sample/DEV-OLD0");  // 半开区间
    handover.Put("sample/DEV-NEW/0001", "v2(cont)");
    handover.Put("sample/DEV-NEW/0002", "v3(cont)");
    handover.Put("handover/DEV-NEW/cursor", "0003");
    s = db->Prepare("handover#42", handover);
    printf("1) Prepare -> %s\n", s.ToString().c_str());

    // 预备成功后，业务读取仍只能看到已有数据
    std::string v;
    db->Get(ReadOptions(), "sample/DEV-OLD/0002", &v);
    printf("2) 预备后读旧编号: sample/DEV-OLD/0002 = %s (仍可见)\n", v.c_str());
    PrintState(db, "handover#42");

    // 2) 等待设备确认期间，受保护键/区间上的写入会被整批拒绝
    leveldb::WriteBatch touch;
    touch.Put("sample/DEV-OLD/0009", "late");
    s = db->Write(Sync(), touch);
    printf("3) 触及保护范围的写入 -> %s\n", s.ToString().c_str());

    // 不相干写入照常成功
    leveldb::WriteBatch other;
    other.Put("sample/OTHER/0001", "ok");
    s = db->Write(Sync(), other);
    printf("4) 不相交写入 -> %s\n", s.ToString().c_str());

    // 3) 模拟进程退出：预备记录已 sync 落盘，干净关闭与异常退出（崩溃）
    //    在恢复效果上完全等价——测试套件中用 fork + _exit 验证了真实崩溃。
    printf("5) 模拟网关退出（设备确认尚未到达）...\n");
    delete db;
  }

  {
    // 4) 进程重启：未落定的交接仍在，保护重新武装
    HandoverDB* db = nullptr;
    Status s = HandoverDB::Open(dir, HandoverDB::Options(), &db);
    if (!s.ok()) {
      fprintf(stderr, "reopen failed: %s\n", s.ToString().c_str());
      return 1;
    }
    printf("6) 重开后：");
    PrintState(db, "handover#42");

    // 设备确认终于到达：凭原编号提交
    s = db->Commit("handover#42");
    printf("7) 设备确认到达，Commit -> %s\n", s.ToString().c_str());

    std::string v;
    Status g = db->Get(ReadOptions(), "sample/DEV-OLD/0002", &v);
    printf("8) 提交后旧编号数据: %s\n",
           g.IsNotFound() ? "已清除" : v.c_str());
    db->Get(ReadOptions(), "sample/DEV-NEW/0001", &v);
    printf("9) 新编号接续记录: sample/DEV-NEW/0001 = %s\n", v.c_str());

    // 重复提交是安全的（同一决定重送，返回原结果）
    s = db->Commit("handover#42");
    printf("10) 重复 Commit -> %s\n", s.ToString().c_str());
    // 反向决定报冲突
    s = db->Cancel("handover#42");
    printf("11) 反向 Cancel -> %s\n", s.ToString().c_str());

    // 另一笔交接演示取消路径
    leveldb::WriteBatch h2;
    h2.Put("sample/DEV-OLD2/0001", "x");
    db->Prepare("handover#43", h2);
    db->Cancel("handover#43");
    printf("12) 取消后：");
    PrintState(db, "handover#43");
    g = db->Get(ReadOptions(), "sample/DEV-OLD2/0001", &v);
    printf("13) 取消的批次未生效: %s\n",
           g.IsNotFound() ? "无该键" : v.c_str());

    delete db;
  }

  printf("示例结束。\n");
  return 0;
}
