// dirreg_reconcile_test.cc —— 区间对账条件提交（reconciliation）集成测试。
//
// 覆盖需求逐条语义：
//   R1 基础流程：取凭据 -> 快照正查/反查 -> 条件提交新增/覆盖/删除；
//   R2 冲突检测：区间内普通写/导入/撤回/对账提交后凭据失效，
//      含“改回原字节”“同字节重写”“不存在->新增->删除”三种终态相同场景；
//   R3 区间外写入、仅内部状态操作（重复撤回、索引建立）不使凭据失效；
//   R4 区间边界（begin 含、end 不含、跨前缀、NUL/0xFF 字节）；
//   R5 幂等：同凭据同批重送返回同一成功且只有一笔；同凭据另一批被拒；
//   R6 唯一反查业务规则：对账提交仍受整笔终态唯一性约束，失败不消费凭据；
//   R7 快照：凭据快照固定在取得时点；成功后正查/反查看到同一整批；
//   R8 重开持久化、跨多轮压实/WAL 轮换后凭据仍可判定；
//   R9 并发：多线程读写区间 + 多凭据提交，线性化结果要么成功要么冲突；
//  R10 订阅：对账更正整批产生一条增量，幂等重送不产生第二条；
//  R11 WAL 尾部残缺：残缺写入视为未发生，凭据仍可正常提交；
//  R12 冲突状态可用 IsReconciliationConflict 判别；参数校验。
//
// 直接编译为独立可执行文件，返回码 0 表示全部通过。

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <fcntl.h>
#include <ftw.h>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "dir_registry.h"
#include "dirreg_sync.h"
#include "leveldb/db.h"
#include "leveldb/status.h"
#include "leveldb/write_batch.h"

using dirreg::Change;
using dirreg::IsReconciliationConflict;
using dirreg::ReadSnapshot;
using dirreg::ReconcileRange;
using dirreg::ReconciliationTicket;
using dirreg::Registry;
using dirreg::SyncRegistry;
using dirreg::UniqueConflict;
using leveldb::Status;

namespace {

int g_checks = 0;
int g_failures = 0;

#define CHECK(cond)                                                           \
  do {                                                                        \
    ++g_checks;                                                               \
    if (!(cond)) {                                                            \
      ++g_failures;                                                           \
      std::fprintf(stderr, "  CHECK failed %s:%d: %s\n", __FILE__, __LINE__,  \
                   #cond);                                                    \
    }                                                                         \
  } while (0)

#define CHECK_OK(expr)                                                        \
  do {                                                                        \
    ++g_checks;                                                               \
    Status _st = (expr);                                                      \
    if (!_st.ok()) {                                                          \
      ++g_failures;                                                           \
      std::fprintf(stderr, "  CHECK_OK failed %s:%d: %s -> %s\n", __FILE__,   \
                   __LINE__, #expr, _st.ToString().c_str());                  \
    }                                                                         \
  } while (0)

std::string TempDir() {
  char tmpl[] = "/tmp/dirreg_reconcile_test_XXXXXX";
  char* p = ::mkdtemp(tmpl);
  if (p == nullptr) {
    std::fprintf(stderr, "mkdtemp failed: %s\n", std::strerror(errno));
    std::exit(3);
  }
  return std::string(p);
}

int RmCb(const char* fpath, const struct stat*, int, struct FTW*) {
  return ::remove(fpath);
}

void Rmtree(const std::string& p) {
  ::nftw(p.c_str(), RmCb, 16, FTW_DEPTH | FTW_PHYS);
}

std::unique_ptr<Registry> OpenOrDie(
    const std::string& path,
    const Registry::Options& opts = Registry::Options()) {
  std::unique_ptr<Registry> reg;
  Status s = Registry::Open(path, &reg, opts);
  if (!s.ok()) {
    std::fprintf(stderr, "Registry::Open(%s) failed: %s\n", path.c_str(),
                 s.ToString().c_str());
    std::exit(2);
  }
  return reg;
}

void ExpectGet(Registry& reg, const std::string& key,
               const std::string& want, bool should_exist,
               const ReadSnapshot* snap = nullptr) {
  std::string value;
  Status s = reg.Get(key, &value, snap);
  if (should_exist) {
    CHECK_OK(s);
    CHECK(value == want);
  } else {
    CHECK(s.IsNotFound());
  }
}

void ExpectReverse(Registry& reg, const std::string& value,
                   const std::string& want_key, bool should_exist,
                   const ReadSnapshot* snap = nullptr) {
  std::string key;
  Status s = reg.ReverseLookup(value, &key, snap);
  if (should_exist) {
    CHECK_OK(s);
    CHECK(key == want_key);
  } else {
    CHECK(s.IsNotFound());
  }
}

// 直接在底层 LevelDB 上追加一条“残缺 WAL 尾部”：先写一条合法记录占位，
// 再追加物理上不完整的日志字节。重开时 LevelDB 恢复必须丢弃残缺尾部。
void AppendTruncatedWalTail(const std::string& db_path) {
  std::string only;
  DIR* d = ::opendir(db_path.c_str());
  CHECK(d != nullptr);
  if (d != nullptr) {
    struct dirent* e;
    while ((e = ::readdir(d)) != nullptr) {
      const std::string name = e->d_name;
      if (name.size() > 4 && name.substr(name.size() - 4) == ".log") {
        if (!only.empty()) only.clear();  // 多个 WAL 时不做假设
        only = db_path + "/" + name;
      }
    }
    ::closedir(d);
  }
  CHECK(!only.empty());
  if (only.empty()) return;
  FILE* f = std::fopen(only.c_str(), "ab");
  CHECK(f != nullptr);
  if (f == nullptr) return;
  // 伪造的物理记录头：声明长度 0x0fff，载荷只有 11 字节 -> EOF 截断。
  const unsigned char hdr[7] = {0, 0, 0, 0, 0xFF, 0x0F, 0x01};
  std::fwrite(hdr, 1, sizeof(hdr), f);
  std::fwrite("partial-wal", 1, 11, f);
  std::fflush(f);
  std::fclose(f);
}

// ---------------------------------------------------------------------------
// R1/R7：基础流程 + 快照固定时点 + 整批可见性
// ---------------------------------------------------------------------------

void TestBasicFlowAndSnapshot(const std::string& root) {
  std::printf("[R1] basic begin/commit + snapshot fixed point\n");
  auto reg = OpenOrDie(root + "/r1");
  CHECK_OK(reg->Put("ka", "v0"));
  CHECK_OK(reg->Put("kb", "v0"));

  ReconcileRange rg{"a", "z"};
  ReconciliationTicket ticket;
  CHECK_OK(reg->BeginReconciliation(rg, &ticket));
  CHECK(ticket.token.size() > 16);
  CHECK(ticket.base_revision >= 2);
  CHECK(ticket.snapshot != nullptr);

  // 快照视图固定在凭据时点：快照读旧值，当前读随后续写入变化。
  ExpectGet(*reg, "ka", "v0", true, ticket.snapshot.get());
  CHECK_OK(reg->Put("ka", "v1"));
  ExpectGet(*reg, "ka", "v0", true, ticket.snapshot.get());  // 快照仍旧
  ExpectGet(*reg, "ka", "v1", true, nullptr);                // 当前已新

  // 区间被改过 -> 旧凭据必然冲突。
  Status cs = reg->CommitReconciliation(
      ticket.token, std::vector<Change>{Change::Put("kc", "vc")});
  CHECK(IsReconciliationConflict(cs));
  CHECK(cs.IsInvalidArgument());

  // 重新取凭据后提交一批（新增 + 覆盖 + 删除）。
  ReconciliationTicket t2;
  CHECK_OK(reg->BeginReconciliation(rg, &t2));
  std::vector<Change> batch{
      Change::Put("ka", "va-final"),
      Change::Put("kd", "vd"),
      Change::Delete("kb"),
  };
  CHECK_OK(reg->CommitReconciliation(t2.token, batch));

  ExpectGet(*reg, "ka", "va-final", true);
  ExpectGet(*reg, "kd", "vd", true);
  ExpectGet(*reg, "kb", "", false);
  // 旧快照仍按取得时状态读取。
  ExpectGet(*reg, "ka", "v0", true, ticket.snapshot.get());
  ExpectGet(*reg, "kb", "v0", true, ticket.snapshot.get());
}

// ---------------------------------------------------------------------------
// R2：三种“终态相同但发生过提交”的冲突
// ---------------------------------------------------------------------------

void TestConflictsEvenWhenBytesRestored(const std::string& root) {
  std::printf("[R2] conflicts despite restored/same bytes and add-then-delete\n");
  auto reg = OpenOrDie(root + "/r2");
  CHECK_OK(reg->Put("k1", "orig"));

  // (a) 改回原字节。
  {
    ReconciliationTicket t;
    CHECK_OK(reg->BeginReconciliation(ReconcileRange{"a", "z"}, &t));
    CHECK_OK(reg->Put("k1", "temp"));
    CHECK_OK(reg->Put("k1", "orig"));  // 终值与凭据时点字节相同
    Status s = reg->CommitReconciliation(
        t.token, std::vector<Change>{Change::Put("k9", "x")});
    CHECK(IsReconciliationConflict(s));
  }

  // (b) 同字节重写。
  {
    ReconciliationTicket t;
    CHECK_OK(reg->BeginReconciliation(ReconcileRange{"a", "z"}, &t));
    CHECK_OK(reg->Put("k1", "orig"));  // 完全相同的字节
    Status s = reg->CommitReconciliation(
        t.token, std::vector<Change>{Change::Put("k9", "x")});
    CHECK(IsReconciliationConflict(s));
  }

  // (c) 不存在 -> 新增 -> 删除（终态仍是不存在）。
  {
    ReconciliationTicket t;
    CHECK_OK(reg->BeginReconciliation(ReconcileRange{"a", "z"}, &t));
    CHECK_OK(reg->Put("ghost", "g"));
    CHECK_OK(reg->Erase("ghost"));
    bool exists = true;
    CHECK_OK(reg->Exists("ghost", &exists));
    CHECK(!exists);
    Status s = reg->CommitReconciliation(
        t.token, std::vector<Change>{Change::Put("k9", "x")});
    CHECK(IsReconciliationConflict(s));
  }

  // (d) 导入批次与撤回同样使凭据失效。
  {
    ReconciliationTicket t;
    CHECK_OK(reg->BeginReconciliation(ReconcileRange{"a", "z"}, &t));
    CHECK_OK(reg->ImportBatch(
        "IB1", std::vector<Change>{Change::Put("k1", "via-import")}));
    Status s = reg->CommitReconciliation(
        t.token, std::vector<Change>{Change::Put("k9", "x")});
    CHECK(IsReconciliationConflict(s));

    ReconciliationTicket t2;
    CHECK_OK(reg->BeginReconciliation(ReconcileRange{"a", "z"}, &t2));
    dirreg::RollbackResult rr;
    CHECK_OK(reg->RollbackBatch("IB1", &rr));
    Status s2 = reg->CommitReconciliation(
        t2.token, std::vector<Change>{Change::Put("k9", "x")});
    CHECK(IsReconciliationConflict(s2));
  }

  // 对照：区间干净时提交成功。
  ReconciliationTicket t3;
  CHECK_OK(reg->BeginReconciliation(ReconcileRange{"a", "z"}, &t3));
  CHECK_OK(reg->CommitReconciliation(
      t3.token, std::vector<Change>{Change::Put("k9", "x")}));
  ExpectGet(*reg, "k9", "x", true);
}

// ---------------------------------------------------------------------------
// R3：区间外提交与仅内部状态操作不使凭据失效
// ---------------------------------------------------------------------------

void TestOutOfRangeAndInternalOps(const std::string& root) {
  std::printf("[R3] out-of-range writes and internal-only ops keep ticket valid\n");
  auto reg = OpenOrDie(root + "/r3");
  CHECK_OK(reg->Put("in1", "a"));
  CHECK_OK(reg->Put("in2", "b"));

  // 先放一个“区间外”的可撤回批次，供“内部状态操作”测试使用
  // （aaa-seed 字节序位于 [in0,in9) 之外，撤回不会弄脏区间）。
  CHECK_OK(reg->ImportBatch(
      "SEED", std::vector<Change>{Change::Put("aaa-seed", "seeded")}));

  ReconciliationTicket t;
  CHECK_OK(reg->BeginReconciliation(ReconcileRange{"in0", "in9"}, &t));

  // 区间外的键（字节序上位于 [in0,in9) 之外）大量写入。
  for (int i = 0; i < 20; ++i) {
    CHECK_OK(reg->Put("aaa-" + std::to_string(i), "x"));  // < in0
    CHECK_OK(reg->Put("zzz-" + std::to_string(i), "x"));  // >= in9
  }
  // 区间外的删除。
  CHECK_OK(reg->Erase("aaa-1"));

  // 区间外批次的首次撤回与重复撤回（幂等快路径）均不触碰区间内的键。
  dirreg::RollbackResult rr;
  CHECK_OK(reg->RollbackBatch("SEED", &rr));
  CHECK_OK(reg->RollbackBatch("SEED", &rr));

  // 凭据仍有效：提交成功。
  CHECK_OK(reg->CommitReconciliation(
      t.token, std::vector<Change>{Change::Put("in2", "b2")}));
  ExpectGet(*reg, "in2", "b2", true);
  ExpectGet(*reg, "aaa-0", "x", true);
  ExpectGet(*reg, "zzz-0", "x", true);

  // 仅内部状态操作：唯一索引建立（I/R 命名空间，不推进任何 V）。
  auto reg2 = OpenOrDie(root + "/r3b");
  CHECK_OK(reg2->Put("u1", "val1"));
  ReconciliationTicket t2;
  CHECK_OK(reg2->BeginReconciliation(ReconcileRange{"a", "z"}, &t2));
  dirreg::UniqueBuildResult br;
  CHECK_OK(reg2->EnableUniqueIndex(&br));
  CHECK(br.phase == dirreg::UniqueIndexPhase::kReady);
  CHECK_OK(reg2->CommitReconciliation(
      t2.token, std::vector<Change>{Change::Put("u2", "val2")}));
  ExpectReverse(*reg2, "val2", "u2", true);
}

// ---------------------------------------------------------------------------
// R3b：撤回的修订精确语义——restored 键使凭据失效，preserved 键不失效
// ---------------------------------------------------------------------------

void TestRollbackRevisionSemantics(const std::string& root) {
  std::printf("[R3b] rollback bumps restored keys but not preserved keys\n");
  auto reg = OpenOrDie(root + "/r3c");

  // 批次 RB 写两个键；随后其中一个键被普通写入接管（撤回时会 preserved），
  // 另一个保持批次归属（撤回时会 restored）。
  CHECK_OK(reg->ImportBatch(
      "RB", std::vector<Change>{Change::Put("keep", "batch-keep"),
                                Change::Put("chg", "batch-chg")}));
  CHECK_OK(reg->Put("chg", "later-value"));  // chg 被后来写入接管

  ReconciliationTicket t;
  CHECK_OK(reg->BeginReconciliation(ReconcileRange{"a", "z"}, &t));
  dirreg::RollbackResult rr;
  CHECK_OK(reg->RollbackBatch("RB", &rr));
  // keep 被恢复（实际写 U），chg 因后来写入而保留（未写 U）。
  bool has_keep = false, has_chg = false;
  for (const std::string& k : rr.restored) has_keep |= (k == "keep");
  for (const std::string& k : rr.preserved) has_chg |= (k == "chg");
  CHECK(has_keep && has_chg);

  // 区间内有 restored 键的真实写入 -> 凭据必须冲突。
  Status s = reg->CommitReconciliation(
      t.token, std::vector<Change>{Change::Put("new", "v")});
  CHECK(IsReconciliationConflict(s));

  // 对照：只含 preserved 键的撤回不应使凭据失效。
  auto reg2 = OpenOrDie(root + "/r3d");
  CHECK_OK(reg2->ImportBatch(
      "RB2", std::vector<Change>{Change::Put("p", "batch")}));
  CHECK_OK(reg2->Put("p", "later"));  // 撤回时 p 一定 preserved
  ReconciliationTicket t2;
  CHECK_OK(reg2->BeginReconciliation(ReconcileRange{"a", "z"}, &t2));
  dirreg::RollbackResult rr2;
  CHECK_OK(reg2->RollbackBatch("RB2", &rr2));
  CHECK(rr2.restored.empty() && rr2.preserved.size() == 1);
  // 无任何 U 写入 -> 凭据仍有效。
  CHECK_OK(reg2->CommitReconciliation(
      t2.token, std::vector<Change>{Change::Put("q", "v")}));
  ExpectGet(*reg2, "q", "v", true);
  ExpectGet(*reg2, "p", "later", true);  // preserved 终值保持
}

// ---------------------------------------------------------------------------
// R4：区间边界
// ---------------------------------------------------------------------------

void TestRangeBoundaries(const std::string& root) {
  std::printf("[R4] half-open range boundaries incl. NUL/0xFF bytes\n");
  auto reg = OpenOrDie(root + "/r4");
  const std::string k_lo = std::string("k") + char(0);
  const std::string k_mid = "k-middle";
  const std::string k_hi = std::string("k") + char(0xFF);
  CHECK_OK(reg->Put(k_lo, "lo"));
  CHECK_OK(reg->Put(k_mid, "mid"));
  CHECK_OK(reg->Put(k_hi, "hi"));

  // begin 包含：改 begin 键 -> 冲突。
  {
    ReconciliationTicket t;
    CHECK_OK(reg->BeginReconciliation(ReconcileRange{k_mid, k_hi}, &t));
    CHECK_OK(reg->Put(k_mid, "mid2"));
    Status s = reg->CommitReconciliation(
        t.token, std::vector<Change>{Change::Put("k-middle-x", "1")});
    CHECK(IsReconciliationConflict(s));
  }
  // end 不包含：改 end 键 -> 凭据仍有效。
  {
    ReconciliationTicket t;
    CHECK_OK(reg->BeginReconciliation(ReconcileRange{k_mid, k_hi}, &t));
    CHECK_OK(reg->Put(k_hi, "hi2"));
    CHECK_OK(reg->CommitReconciliation(
        t.token, std::vector<Change>{Change::Put("k-middle-y", "1")}));
  }
  // 越界变更键被拒绝。
  {
    ReconciliationTicket t;
    CHECK_OK(reg->BeginReconciliation(ReconcileRange{k_mid, k_hi}, &t));
    Status s = reg->CommitReconciliation(
        t.token, std::vector<Change>{Change::Put(k_hi, "no")});
    CHECK(s.IsInvalidArgument());
    CHECK(!IsReconciliationConflict(s));
  }
  // 参数校验：空区间/反向区间。
  {
    ReconciliationTicket t;
    Status s1 = reg->BeginReconciliation(ReconcileRange{"", "z"}, &t);
    CHECK(s1.IsInvalidArgument());
    Status s2 = reg->BeginReconciliation(ReconcileRange{"z", "a"}, &t);
    CHECK(s2.IsInvalidArgument());
    Status s3 = reg->BeginReconciliation(ReconcileRange{"x", "x"}, &t);
    CHECK(s3.IsInvalidArgument());
  }
  // 空 token / 空批次。
  {
    Status s1 = reg->CommitReconciliation(
        "", std::vector<Change>{Change::Put("a", "b")});
    CHECK(s1.IsInvalidArgument());
    ReconciliationTicket t;
    CHECK_OK(reg->BeginReconciliation(ReconcileRange{"a", "z"}, &t));
    Status s2 = reg->CommitReconciliation(t.token, std::vector<Change>{});
    CHECK(s2.IsInvalidArgument());
  }
  // 损坏 token（翻转字节破坏 CRC）。
  {
    ReconciliationTicket t;
    CHECK_OK(reg->BeginReconciliation(ReconcileRange{"a", "z"}, &t));
    std::string bad = t.token;
    bad[1] = static_cast<char>(bad[1] ^ 0x5A);
    Status s = reg->CommitReconciliation(
        bad, std::vector<Change>{Change::Put("a", "b")});
    CHECK(s.IsInvalidArgument());
  }
}

// ---------------------------------------------------------------------------
// R5：幂等重送与凭据一次性
// ---------------------------------------------------------------------------

void TestIdempotencyAndOneShot(const std::string& root) {
  std::printf("[R5] idempotent redelivery returns same result; token one-shot\n");
  auto reg = OpenOrDie(root + "/r5");

  ReconciliationTicket t;
  CHECK_OK(reg->BeginReconciliation(ReconcileRange{"a", "z"}, &t));
  const std::vector<Change> batch{
      Change::Put("p1", "1"), Change::Put("p2", "2"),
      Change::Delete("p3"), Change::Put("p1", "1final")};  // 同键末条为准
  CHECK_OK(reg->CommitReconciliation(t.token, batch));
  ExpectGet(*reg, "p1", "1final", true);
  ExpectGet(*reg, "p2", "2", true);

  // 同批重送（顺序与内容一致）：成功且无新写入。
  CHECK_OK(reg->CommitReconciliation(t.token, batch));
  // 同批的等价重排（同键集合、规范化后相同）：
  const std::vector<Change> reordered{
      Change::Put("p2", "2"), Change::Put("p1", "1"),
      Change::Put("p1", "1final"), Change::Delete("p3")};
  CHECK_OK(reg->CommitReconciliation(t.token, reordered));
  ExpectGet(*reg, "p1", "1final", true);

  // 同一凭据提交另一批：拒绝。
  Status s = reg->CommitReconciliation(
      t.token, std::vector<Change>{Change::Put("p1", "different")});
  CHECK(s.IsInvalidArgument());
  CHECK(!IsReconciliationConflict(s));
  ExpectGet(*reg, "p1", "1final", true);  // 数据未被改动

  // 同键不同值也算“另一批”。
  Status s2 = reg->CommitReconciliation(
      t.token, std::vector<Change>{Change::Put("p2", "999")});
  CHECK(s2.IsInvalidArgument());
  ExpectGet(*reg, "p2", "2", true);
}

// ---------------------------------------------------------------------------
// R6：唯一索引业务规则在对账提交上同样生效
// ---------------------------------------------------------------------------

void TestUniqueIndexRules(const std::string& root) {
  std::printf("[R6] unique-index business rules enforced on reconcile commits\n");
  auto reg = OpenOrDie(root + "/r6");
  CHECK_OK(reg->Put("a", "shared"));
  dirreg::UniqueBuildResult br;
  CHECK_OK(reg->EnableUniqueIndex(&br));

  // 冲突更正：把另一个键写成已存在的值 -> 拒绝，且凭据未被消费。
  ReconciliationTicket t;
  CHECK_OK(reg->BeginReconciliation(ReconcileRange{"a", "z"}, &t));
  UniqueConflict conflict;
  Status s = reg->CommitReconciliation(
      t.token, std::vector<Change>{Change::Put("b", "shared")}, &conflict);
  CHECK(s.IsInvalidArgument());
  CHECK(!IsReconciliationConflict(s));
  CHECK(conflict.key_a == "a" && conflict.key_b == "b");
  ExpectGet(*reg, "b", "", false);

  // 凭据未消费：修正为唯一值后用同一凭据提交成功。
  CHECK_OK(reg->CommitReconciliation(
      t.token, std::vector<Change>{Change::Put("b", "unique-b")}));
  ExpectGet(*reg, "b", "unique-b", true);
  ExpectReverse(*reg, "unique-b", "b", true);

  // 整笔终态交换两个键的值：合法。
  ReconciliationTicket t2;
  CHECK_OK(reg->BeginReconciliation(ReconcileRange{"a", "z"}, &t2));
  CHECK_OK(reg->CommitReconciliation(
      t2.token,
      std::vector<Change>{Change::Put("a", "unique-b"),
                          Change::Put("b", "shared")}));
  ExpectReverse(*reg, "unique-b", "a", true);
  ExpectReverse(*reg, "shared", "b", true);

  // 快照反查固定在凭据时点。
  ReconciliationTicket t3;
  CHECK_OK(reg->BeginReconciliation(ReconcileRange{"a", "z"}, &t3));
  CHECK_OK(reg->Put("c", "cval"));
  ExpectReverse(*reg, "cval", "c", true, nullptr);
  auto oc = reg->LookupUniqueKey("cval", t3.snapshot.get());
  CHECK(oc.status.ok() && oc.index_available && !oc.found);
}

// ---------------------------------------------------------------------------
// R8：重开 + 压实 + WAL 轮换后的持久判定
// ---------------------------------------------------------------------------

void TestReopenAndCompaction(const std::string& root) {
  std::printf("[R8] reopen / compaction / WAL rotation preserve ticket verdict\n");
  const std::string path = root + "/r8";
  std::string saved_token;
  {
    auto reg = OpenOrDie(path);
    for (int i = 0; i < 200; ++i) {
      CHECK_OK(reg->Put("key-" + std::to_string(i), "v" + std::to_string(i)));
    }
    ReconciliationTicket t;
    CHECK_OK(reg->BeginReconciliation(ReconcileRange{"key-0", "key-999"}, &t));
    saved_token = t.token;
    // 大量写入制造 memtable 切换 / WAL 轮换与压实压力。
    for (int round = 0; round < 4; ++round) {
      for (int i = 0; i < 300; ++i) {
        CHECK_OK(reg->Put("filler-" + std::to_string(round) + "-" +
                              std::to_string(i),
                          std::string(2048, 'x')));
      }
      reg->CompactAll();
    }
  }
  // 重开：区间在凭据之后被 filler 之外的 key-* 改过吗？没有——filler 键
  // 字节序位于 key-* 区间之外（filler < key）。凭据必须仍可提交。
  {
    auto reg = OpenOrDie(path);
    CHECK_OK(reg->CommitReconciliation(
        saved_token,
        std::vector<Change>{Change::Put("key-1000", "new-after-reopen")}));
    ExpectGet(*reg, "key-1000", "new-after-reopen", true);
  }

  // 再重开：同一凭据已消费，重送同批幂等成功，异批拒绝。
  {
    auto reg = OpenOrDie(path);
    CHECK_OK(reg->CommitReconciliation(
        saved_token,
        std::vector<Change>{Change::Put("key-1000", "new-after-reopen")}));
    Status s = reg->CommitReconciliation(
        saved_token, std::vector<Change>{Change::Put("key-1001", "x")});
    CHECK(s.IsInvalidArgument());
  }

  // 压实后冲突判定仍准确：取凭据 -> 区间内写 -> 多轮压实 -> 重开 -> 冲突。
  const std::string path2 = root + "/r8b";
  std::string token2;
  {
    auto reg = OpenOrDie(path2);
    CHECK_OK(reg->Put("rk", "0"));
    ReconciliationTicket t;
    CHECK_OK(reg->BeginReconciliation(ReconcileRange{"a", "z"}, &t));
    token2 = t.token;
    CHECK_OK(reg->Put("rk", "1"));
    for (int round = 0; round < 3; ++round) {
      for (int i = 0; i < 200; ++i) {
        CHECK_OK(reg->Put("bulk-" + std::to_string(i),
                          std::string(1500, 'y')));
      }
      reg->CompactAll();
    }
  }
  {
    auto reg = OpenOrDie(path2);
    reg->CompactAll();
    Status s = reg->CommitReconciliation(
        token2, std::vector<Change>{Change::Put("other", "v")});
    CHECK(IsReconciliationConflict(s));
  }
}

// ---------------------------------------------------------------------------
// R9：并发——多线程写 + 多凭据，结果必须可线性化
// ---------------------------------------------------------------------------

void TestConcurrent(const std::string& root) {
  std::printf("[R9] concurrent writers and reconciliation tickets linearize\n");
  auto reg = OpenOrDie(root + "/r9");
  constexpr int kKeys = 200;
  for (int i = 0; i < kKeys; ++i) {
    CHECK_OK(reg->Put("ck-" + std::to_string(i), "init"));
  }

  std::atomic<int> successes{0};
  std::atomic<int> conflicts{0};
  std::atomic<int> other_errors{0};
  std::atomic<bool> stop{false};

  // 背景写线程：持续对区间内随机键做普通写入。
  std::vector<std::thread> writers;
  for (int w = 0; w < 4; ++w) {
    writers.emplace_back([&, w]() {
      std::mt19937 rng(static_cast<unsigned>(0x9E3779B9u ^ (w + 1)));
      int n = 0;
      while (!stop.load(std::memory_order_relaxed)) {
        int i = static_cast<int>(rng() % kKeys);
        Status s = reg->Put("ck-" + std::to_string(i),
                            "w" + std::to_string(w) + "-" + std::to_string(n++));
        if (!s.ok()) ++other_errors;
      }
    });
  }

  // 对账线程：反复“取凭据 -> 读 -> 条件提交”，只接受成功或冲突两种结果。
  std::vector<std::thread> reconcilers;
  for (int r = 0; r < 4; ++r) {
    reconcilers.emplace_back([&, r]() {
      std::mt19937 rng(static_cast<unsigned>(0x85EBCA6Bu ^ (r + 7)));
      for (int it = 0; it < 150; ++it) {
        ReconciliationTicket t;
        Status bs = reg->BeginReconciliation(ReconcileRange{"ck-0", "ck-999"},
                                             &t);
        if (!bs.ok()) { ++other_errors; continue; }
        // 用快照读几个键，模拟对账期间的读取。
        for (int q = 0; q < 5; ++q) {
          int i = static_cast<int>(rng() % kKeys);
          std::string tmp;
          reg->Get("ck-" + std::to_string(i), &tmp, t.snapshot.get());
        }
        int i = static_cast<int>(rng() % kKeys);
        (void)i;
        Status s = reg->CommitReconciliation(
            t.token,
            std::vector<Change>{Change::Put(
                "ck-0-r" + std::to_string(r) + "-" + std::to_string(it),
                "from-r" + std::to_string(r))});
        if (s.ok()) ++successes;
        else if (IsReconciliationConflict(s)) ++conflicts;
        else ++other_errors;
      }
    });
  }

  for (auto& th : reconcilers) th.join();
  stop.store(true);
  for (auto& th : writers) th.join();

  std::printf("    reconcile success=%d conflict=%d other=%d\n",
              successes.load(), conflicts.load(), other_errors.load());
  CHECK(other_errors.load() == 0);
  CHECK(successes.load() > 0);
  CHECK(conflicts.load() > 0);  // 背景写足够频繁，必然出现过冲突

  // 成功的对账键都应可读且值正确（键位于 [ck-0, ck-999) 内）。
  for (int r = 0; r < 4; ++r) {
    std::string v;
    Status s = reg->Get("ck-0-r" + std::to_string(r) + "-0", &v);
    CHECK(s.ok() || s.IsNotFound());  // 第 0 次可能冲突，存在则值必须正确
    if (s.ok()) CHECK(v == "from-r" + std::to_string(r));
  }
}

// ---------------------------------------------------------------------------
// R10：订阅联动——整批一条增量，幂等重送不产生第二条
// ---------------------------------------------------------------------------

void TestSubscriptionIntegration(const std::string& root) {
  std::printf("[R10] reconcile correction is one atomic subscription record\n");
  auto sr = std::unique_ptr<SyncRegistry>();
  Status os = SyncRegistry::Open(root + "/r10", &sr);
  CHECK_OK(os);
  Registry* reg = sr->registry();
  CHECK_OK(reg->Put("s1", "old"));

  std::string sub_id;
  CHECK_OK(sr->CreateSubscription("sub-rec", 64, &sub_id));

  ReconciliationTicket t;
  CHECK_OK(reg->BeginReconciliation(ReconcileRange{"a", "z"}, &t));
  const std::vector<Change> batch{
      Change::Put("s1", "new"), Change::Put("s2", "v2"),
      Change::Delete("s3")};
  CHECK_OK(reg->CommitReconciliation(t.token, batch));
  // 幂等重送两次，不应产生额外增量。
  CHECK_OK(reg->CommitReconciliation(t.token, batch));
  CHECK_OK(reg->CommitReconciliation(t.token, batch));

  auto sub = std::unique_ptr<dirreg::Subscription>();
  CHECK_OK(sr->OpenSubscription(sub_id, &sub));
  // 排空全量页直到拿到增量/空闲。
  dirreg::SyncPage page;
  int incremental_pages = 0;
  dirreg::SyncPage reconcile_page;
  for (int i = 0; i < 1000; ++i) {
    CHECK_OK(sub->ReadPage(&page));
    if (page.kind == dirreg::SyncPage::kIncremental) {
      ++incremental_pages;
      bool matches = (page.changes.size() == 3);
      if (matches) {
        reconcile_page = page;
      }
      CHECK_OK(sub->Ack(page.token));
    } else if (page.kind == dirreg::SyncPage::kFull ||
               page.kind == dirreg::SyncPage::kFullEnd) {
      CHECK_OK(sub->Ack(page.token));
    } else {
      break;  // kIdle
    }
  }
  CHECK(incremental_pages == 1);  // 整批只产生一条增量
  CHECK(reconcile_page.changes.size() == 3);
  // 变更顺序与规范化内容一致。
  CHECK(reconcile_page.changes[0].key == "s1" &&
        reconcile_page.changes[0].op == dirreg::SyncChange::kPut &&
        reconcile_page.changes[0].value == "new");
  CHECK(reconcile_page.changes[1].key == "s2");
  CHECK(reconcile_page.changes[2].key == "s3" &&
        reconcile_page.changes[2].op == dirreg::SyncChange::kDelete);
}

// ---------------------------------------------------------------------------
// R11：WAL 尾部残缺——残缺写入未发生，凭据仍有效
// ---------------------------------------------------------------------------

void TestWalTornTail(const std::string& root) {
  std::printf("[R11] torn WAL tail never happens; ticket stays usable\n");
  const std::string path = root + "/r11";
  std::string token;
  {
    auto reg = OpenOrDie(path);
    CHECK_OK(reg->Put("w1", "confirmed"));
    ReconciliationTicket t;
    CHECK_OK(reg->BeginReconciliation(ReconcileRange{"a", "z"}, &t));
    token = t.token;
  }
  // 干净关闭后在唯一 WAL 尾部追加残缺记录。
  AppendTruncatedWalTail(path);
  {
    auto reg = OpenOrDie(path);
    ExpectGet(*reg, "w1", "confirmed", true);
    // 残缺尾部没有提交任何东西，凭据仍有效，更正正常生效。
    CHECK_OK(reg->CommitReconciliation(
        token, std::vector<Change>{Change::Put("w2", "after-torn-tail")}));
    ExpectGet(*reg, "w2", "after-torn-tail", true);
    // 再追加一次残缺尾部，模拟“更正本身只写了一半”。
  }
  AppendTruncatedWalTail(path);
  {
    auto reg = OpenOrDie(path);
    ExpectGet(*reg, "w2", "after-torn-tail", true);
    // 已确认的更正仍在；同凭据重送同批 -> 幂等成功（只有一笔）。
    CHECK_OK(reg->CommitReconciliation(
        token, std::vector<Change>{Change::Put("w2", "after-torn-tail")}));
  }

  // 残缺写入“没有发生”路径：取凭据后，外部制造残缺尾部，重开凭据未失效。
  const std::string path2 = root + "/r11b";
  std::string token2;
  {
    auto reg = OpenOrDie(path2);
    ReconciliationTicket t;
    CHECK_OK(reg->BeginReconciliation(ReconcileRange{"a", "z"}, &t));
    token2 = t.token;
    // zzz 前缀 >= "z"，确实位于区间 [a,z) 之外。
    CHECK_OK(reg->Put("zzz-outside-range", "x"));
  }
  AppendTruncatedWalTail(path2);
  {
    auto reg = OpenOrDie(path2);
    CHECK_OK(reg->CommitReconciliation(
        token2, std::vector<Change>{Change::Put("inside", "ok")}));
    ExpectGet(*reg, "inside", "ok", true);
  }
}

// ---------------------------------------------------------------------------
// 随机模型：串行调度下，以独立的“区间脏标记”模型对照实现判定
// ---------------------------------------------------------------------------

void TestRandomModel(const std::string& root) {
  std::printf("[R12] randomized serial model cross-check (600 ops)\n");
  auto reg = OpenOrDie(root + "/r12");
  std::mt19937 rng(20261208);
  // 模型侧为每个活跃凭据记录其区间与“是否已被区间内提交弄脏”。
  struct ModelTicket {
    std::string begin, end;
    bool dirty = false;
    std::vector<Change> committed;  // 已成功提交的规范化批次
    bool consumed = false;
  };
  std::map<std::string, ModelTicket> model;
  std::vector<std::string> live_tokens;

  auto in_range = [](const std::string& k, const std::string& b,
                     const std::string& e) { return k >= b && k < e; };

  auto model_key = [](std::uint32_t i) {
    char buf[8];
    std::snprintf(buf, sizeof(buf), "k%02u", i);  // 补零：字节序 == 数字序
    return std::string(buf);
  };

  for (int op = 0; op < 600; ++op) {
    const int kind = rng() % 10;
    const std::string key = model_key(rng() % 40);
    if (kind < 5) {
      // 普通写（可能在区间内/外）。
      const bool del = (rng() % 5 == 0);
      if (del) {
        CHECK_OK(reg->Erase(key));
      } else {
        CHECK_OK(reg->Put(key, "v" + std::to_string(rng() % 100)));
      }
      for (auto& kv : model) {
        if (in_range(key, kv.second.begin, kv.second.end)) {
          kv.second.dirty = true;
        }
      }
    } else if (kind < 7) {
      // 新凭据，区间边界随机（补零键保证 begin < end）。
      int lo = static_cast<int>(rng() % 40);
      int hi = lo + 1 + static_cast<int>(rng() % (40 - lo));
      ReconcileRange rg{model_key(lo), model_key(hi)};
      ReconciliationTicket t;
      CHECK_OK(reg->BeginReconciliation(rg, &t));
      ModelTicket mt;
      mt.begin = rg.begin;
      mt.end = rg.end;
      model.emplace(t.token, mt);
      live_tokens.push_back(t.token);
      if (live_tokens.size() > 24) live_tokens.erase(live_tokens.begin());
    } else {
      // 用某个存活凭据尝试提交。
      if (live_tokens.empty()) continue;
      const std::string tok = live_tokens[rng() % live_tokens.size()];
      ModelTicket& mt = model[tok];
      const std::string tkey = model_key(rng() % 40);
      std::vector<Change> ch{Change::Put(tkey, "r" + std::to_string(op))};
      Status s = reg->CommitReconciliation(tok, ch);
      const bool within = in_range(tkey, mt.begin, mt.end);
      if (mt.consumed) {
        // 已消费：同批幂等成功，异批拒绝。
        if (s.ok()) {
          CHECK(mt.committed.size() == 1 &&
                mt.committed[0].key == ch[0].key &&
                mt.committed[0].value == ch[0].value);
        } else {
          CHECK(s.IsInvalidArgument());
        }
      } else if (!within) {
        CHECK(s.IsInvalidArgument());
        CHECK(!IsReconciliationConflict(s));
      } else if (mt.dirty) {
        CHECK(IsReconciliationConflict(s));
      } else {
        CHECK_OK(s);
        if (s.ok()) {
          mt.consumed = true;
          mt.committed = ch;
          // 本次成功提交触及区间 -> 其他重叠凭据变脏。
          for (auto& kv : model) {
            if (kv.first != tok &&
                in_range(tkey, kv.second.begin, kv.second.end)) {
              kv.second.dirty = true;
            }
          }
        }
      }
    }
  }
}

}  // namespace

int main() {
  const std::string root = TempDir();
  std::printf("reconcile test workdir: %s\n", root.c_str());

  TestBasicFlowAndSnapshot(root);
  TestConflictsEvenWhenBytesRestored(root);
  TestOutOfRangeAndInternalOps(root);
  TestRollbackRevisionSemantics(root);
  TestRangeBoundaries(root);
  TestIdempotencyAndOneShot(root);
  TestUniqueIndexRules(root);
  TestReopenAndCompaction(root);
  TestConcurrent(root);
  TestSubscriptionIntegration(root);
  TestWalTornTail(root);
  TestRandomModel(root);

  Rmtree(root);
  std::printf("\n==== dirreg_reconcile_test: %d checks, %d failures ====\n",
              g_checks, g_failures);
  if (g_failures != 0) {
    std::printf("RESULT: FAIL\n");
    return 1;
  }
  std::printf("RESULT: PASS\n");
  return 0;
}
