// dirreg_unique_index_test.cc —— 唯一值反查索引的集成/并发/恢复测试。
//
// 覆盖：
//   * 在已有数据的库上发起、查询、完成建立；冲突失败并报告至少一对键；
//   * 修正数据后用原 build_id 重试/重开继续；
//   * 完整原始字节比较（NUL、0xFF、空值、前缀相似）；
//   * 生效前旧快照可正查但反查报告视图无索引；不同快照各自的正/反查；
//   * 生效后 Put/Erase/ImportBatch/Rollback 按整笔终态拒绝重复归属；
//   * 批次交换两个键的值、删除并接管旧值等整笔终态；
//   * 并发建立期间写入、4 写线程 + 4 快照读线程 + 压实线程；
//   * 重开后 ready 索引直接可用、building 作业凭原 ID 完成、failed 重试；
//   * 与 dirreg_sync 订阅在同一原子提交中同时生效，失败写不产生订阅记录。
//
// 独立可执行文件；退出码 0 表示全部通过。

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <fcntl.h>
#include <ftw.h>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "dir_registry.h"
#include "dirreg_sync.h"
#include "leveldb/db.h"
#include "leveldb/iterator.h"
#include "leveldb/status.h"

using dirreg::Change;
using dirreg::Registry;
using dirreg::RollbackResult;
using dirreg::BatchInfo;
using dirreg::SyncPage;
using dirreg::SyncRegistry;
using dirreg::Subscription;
using dirreg::UniqueBuildOptions;
using dirreg::UniqueBuildResult;
using dirreg::UniqueConflict;
using dirreg::UniqueIndexPhase;
using dirreg::UniqueIndexStatus;
using dirreg::ReadSnapshot;
using leveldb::Status;

namespace {

int g_checks = 0;
int g_failures = 0;

#define CHECK(cond)                                                             \
  do {                                                                          \
    ++g_checks;                                                                 \
    if (!(cond)) {                                                              \
      ++g_failures;                                                             \
      std::fprintf(stderr, "  CHECK failed %s:%d: %s\n", __FILE__, __LINE__,     \
                   #cond);                                                      \
    }                                                                           \
  } while (0)

#define CHECK_OK(expr)                                                          \
  do {                                                                          \
    ++g_checks;                                                                 \
    Status _st = (expr);                                                        \
    if (!_st.ok()) {                                                            \
      ++g_failures;                                                            \
      std::fprintf(stderr, "  CHECK_OK failed %s:%d: %s -> %s\n",              \
                   __FILE__, __LINE__, #expr, _st.ToString().c_str());         \
    }                                                                           \
  } while (0)

std::string Pad(int i, int width = 4) {
  std::string s = std::to_string(i);
  if (static_cast<int>(s.size()) < width)
    s = std::string(width - static_cast<int>(s.size()), '0') + s;
  return s;
}

std::string TempDir() {
  char tmpl[] = "/tmp/dirreg_unique_test_XXXXXX";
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

std::unique_ptr<Registry> OpenOrDie(const std::string& path) {
  std::unique_ptr<Registry> reg;
  Status s = Registry::Open(path, &reg);
  if (!s.ok()) {
    std::fprintf(stderr, "Registry::Open(%s) failed: %s\n", path.c_str(),
                 s.ToString().c_str());
    std::exit(2);
  }
  return reg;
}

std::unique_ptr<SyncRegistry> OpenSyncOrDie(const std::string& path) {
  std::unique_ptr<SyncRegistry> sr;
  Status s = SyncRegistry::Open(path, &sr);
  if (!s.ok()) {
    std::fprintf(stderr, "SyncRegistry::Open(%s) failed: %s\n", path.c_str(),
                 s.ToString().c_str());
    std::exit(2);
  }
  return sr;
}

void ExpectGet(Registry& reg, const std::string& key,
               const std::string& want, bool exists,
               const ReadSnapshot* snap = nullptr) {
  std::string got;
  Status s = reg.Get(key, &got, snap);
  if (exists) {
    CHECK_OK(s);
    CHECK(s.ok() && got == want);
  } else {
    CHECK(s.IsNotFound());
  }
}

void ExpectReverse(Registry& reg, const std::string& value,
                   const std::string& want_key,
                   const ReadSnapshot* snap = nullptr) {
  std::string got_key;
  Status s = reg.ReverseLookup(value, &got_key, snap);
  CHECK_OK(s);
  if (s.ok() && got_key != want_key) {
    std::fprintf(stderr, "  reverse mismatch value=%zu want=%s got=%s\n",
                 value.size(), want_key.c_str(), got_key.c_str());
  }
  CHECK(s.ok() && got_key == want_key);
}

void ExpectReverseNotFound(Registry& reg, const std::string& value,
                           const ReadSnapshot* snap = nullptr) {
  std::string key;
  Status s = reg.ReverseLookup(value, &key, snap);
  CHECK(s.IsNotFound());
}

void ExpectIndexUnavailable(Registry& reg, const std::string& value,
                            const ReadSnapshot* snap = nullptr) {
  dirreg::UniqueLookupOutcome out = reg.LookupUniqueKey(value, snap);
  CHECK(out.status.ok());
  CHECK(!out.index_available);
  CHECK(!out.found);

  std::string key;
  Status s = reg.ReverseLookup(value, &key, snap);
  CHECK(s.IsInvalidArgument());
  CHECK(s.ToString().find("unique reverse index is not available") !=
        std::string::npos);
}

void WaitForPhase(Registry& reg, UniqueIndexPhase phase, int timeout_ms = 10000) {
  const auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(timeout_ms);
  while (std::chrono::steady_clock::now() < deadline) {
    UniqueIndexStatus st;
    CHECK_OK(reg.GetUniqueIndexStatus(&st));
    if (st.phase == phase) return;
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  }
  UniqueIndexStatus st;
  CHECK_OK(reg.GetUniqueIndexStatus(&st));
  CHECK(st.phase == phase);
}

// 用 U 命名空间当前状态权威核对 R 索引：每个业务键的值都能反查到自己，
// 且每条 R 记录的原始值都与对应 U 值逐字节相同；R 条数等于业务键数
// （ready 后所有值必须唯一）。
void VerifyIndexMatchesUserSpace(Registry& reg) {
  std::vector<std::string> keys;
  CHECK_OK(reg.ListKeys(&keys));

  for (const std::string& key : keys) {
    std::string value;
    CHECK_OK(reg.Get(key, &value));
    std::string owner;
    Status s = reg.ReverseLookup(value, &owner);
    CHECK_OK(s);
    CHECK(owner == key);
  }

  std::unique_ptr<leveldb::Iterator> it(
      reg.raw_db()->NewIterator(leveldb::ReadOptions()));
  const std::string seek("R");
  std::uint64_t reverse_count = 0;
  for (it->Seek(seek); it->Valid(); it->Next()) {
    const leveldb::Slice rk = it->key();
    if (rk.size() < 1 || rk[0] != 'R') break;
    ++reverse_count;

    const std::string value(rk.data() + 1, rk.size() - 1);
    const std::string owner = it->value().ToString();
    std::string user_value;
    Status gs = reg.Get(owner, &user_value);
    CHECK_OK(gs);
    CHECK(user_value == value);
  }
  CHECK_OK(it->status());
  CHECK(reverse_count == static_cast<std::uint64_t>(keys.size()));
}

std::string BinaryDupValue() {
  return std::string("dup") + '\0' + "value" + '\xFF';
}

std::string BinaryNulValue() {
  return std::string("a") + '\0' + "b" + '\xFF';
}

// ---------------------------------------------------------------------------
// 1. 冲突失败、报告冲突、修正后凭原 ID 重试与重开
// ---------------------------------------------------------------------------

void TestConflictReportAndResume() {
  std::printf("[U1] conflict report, failed state, retry same build id, reopen\n");
  const std::string dir = TempDir();
  std::string build_id;
  {
    auto reg = OpenOrDie(dir);

    const std::string duplicate = BinaryDupValue();
    CHECK_OK(reg->Put("key-a", duplicate));
    CHECK_OK(reg->Put("key-b", duplicate));
    CHECK_OK(reg->Put("key-c", "unique-c"));
    CHECK_OK(reg->Put("empty-key", ""));

    UniqueBuildResult result;
    Status s = reg->EnableUniqueIndex(&result, &build_id);
    CHECK(!s.ok());
    CHECK(s.IsInvalidArgument());
    CHECK(s.ToString().find("key-a") != std::string::npos);
    CHECK(s.ToString().find("key-b") != std::string::npos);
    CHECK(!build_id.empty());
    CHECK(result.phase == UniqueIndexPhase::kFailed);
    CHECK(result.build_id == build_id);
    CHECK(!result.conflicts.empty());

    bool found_pair = false;
    for (const UniqueConflict& c : result.conflicts) {
      CHECK(c.value == duplicate);
      if ((c.key_a == "key-a" && c.key_b == "key-b") ||
          (c.key_a == "key-b" && c.key_b == "key-a")) {
        found_pair = true;
      }
    }
    CHECK(found_pair);

    UniqueIndexStatus status;
    CHECK_OK(reg->GetUniqueIndexStatus(&status));
    CHECK(status.failed());
    CHECK(status.build_id == build_id);
    CHECK(!status.conflicts.empty());
    ExpectIndexUnavailable(*reg, duplicate);

    // 失败后库仍可正常读写；此时尚未强制唯一性。
    CHECK_OK(reg->Put("key-d", "while-failed"));
    CHECK_OK(reg->Erase("key-c"));
    ExpectGet(*reg, "key-c", "", false);
    ExpectGet(*reg, "key-d", "while-failed", true);

    // 修正数据：把重复的第二个键改成不同值。
    CHECK_OK(reg->Put("key-b", "fixed-b-value"));

    // 凭原 build_id 重试失败作业（不重新发起新 ID）。
    UniqueBuildResult retry;
    CHECK_OK(reg->BuildUniqueIndex(build_id, &retry));
    CHECK(retry.phase == UniqueIndexPhase::kReady);
    CHECK(retry.build_id == build_id);
    CHECK(retry.conflicts.empty());

    CHECK_OK(reg->GetUniqueIndexStatus(&status));
    CHECK(status.ready() && status.build_id == build_id);

    ExpectReverse(*reg, duplicate, "key-a");
    ExpectReverse(*reg, "fixed-b-value", "key-b");
    ExpectReverse(*reg, "while-failed", "key-d");
    ExpectReverse(*reg, "", "empty-key");
    ExpectReverseNotFound(*reg, "unique-c");  // 已删除

    // 重复完成同一作业是幂等的。
    UniqueBuildResult again;
    CHECK_OK(reg->BuildUniqueIndex(build_id, &again));
    CHECK(again.phase == UniqueIndexPhase::kReady);

    reg->CompactAll();
    VerifyIndexMatchesUserSpace(*reg);
  }

  // 重开后 ready 索引直接可用，状态和反查不依赖进程内线程。
  {
    auto reg = OpenOrDie(dir);
    UniqueIndexStatus status;
    CHECK_OK(reg->GetUniqueIndexStatus(&status));
    CHECK(status.ready());
    CHECK(status.build_id == build_id);
    ExpectReverse(*reg, BinaryDupValue(), "key-a");
    ExpectReverse(*reg, "fixed-b-value", "key-b");
    VerifyIndexMatchesUserSpace(*reg);
  }
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 2. 原始字节、空值、前缀相似与快照时点语义
// ---------------------------------------------------------------------------

void TestRawBytesAndSnapshots() {
  std::printf("[U2] raw bytes, empty value, old snapshot without index, versioned reverse\n");
  const std::string dir = TempDir();
  {
    auto reg = OpenOrDie(dir);
    CHECK_OK(reg->Put("A", "alpha"));
    CHECK_OK(reg->Put("B", "beta"));
    CHECK_OK(reg->Put("NUL", BinaryNulValue()));
    CHECK_OK(reg->Put("EMPTY", ""));
    CHECK_OK(reg->Put("PREFIX1", "a"));
    CHECK_OK(reg->Put("PREFIX2", std::string("a\x00", 2)));

    std::unique_ptr<ReadSnapshot> before_build;
    CHECK_OK(reg->NewSnapshot(&before_build));

    // 旧快照时刻索引尚不存在：正查正常，反查明确报告该视图无索引。
    ExpectGet(*reg, "A", "alpha", true, before_build.get());
    ExpectIndexUnavailable(*reg, "alpha", before_build.get());
    ExpectIndexUnavailable(*reg, BinaryNulValue(), before_build.get());

    UniqueBuildResult result;
    CHECK_OK(reg->EnableUniqueIndex(&result));
    CHECK(result.phase == UniqueIndexPhase::kReady);

    // 当前视图：逐字节比较，NUL/0xFF/空串/前缀都不会混淆。
    ExpectReverse(*reg, "alpha", "A");
    ExpectReverse(*reg, "beta", "B");
    ExpectReverse(*reg, BinaryNulValue(), "NUL");
    ExpectReverse(*reg, "", "EMPTY");
    ExpectReverse(*reg, "a", "PREFIX1");
    ExpectReverse(*reg, std::string("a\x00", 2), "PREFIX2");
    ExpectReverseNotFound(*reg, std::string("a") + '\0' + "b");
    ExpectReverseNotFound(*reg, "alph");

    // 生效后取得的快照固定在 ready 时点。
    std::unique_ptr<ReadSnapshot> snap_v1;
    CHECK_OK(reg->NewSnapshot(&snap_v1));
    ExpectReverse(*reg, "alpha", "A", snap_v1.get());
    ExpectGet(*reg, "A", "alpha", true, snap_v1.get());

    // 一次唯一覆盖产生新时点；两个快照各自对应当时的正查/反查。
    CHECK_OK(reg->Put("A", "alpha-v2"));
    std::unique_ptr<ReadSnapshot> snap_v2;
    CHECK_OK(reg->NewSnapshot(&snap_v2));

    ExpectGet(*reg, "A", "alpha", true, snap_v1.get());
    ExpectGet(*reg, "A", "alpha-v2", true, snap_v2.get());
    ExpectGet(*reg, "A", "alpha-v2", true);

    ExpectReverse(*reg, "alpha", "A", snap_v1.get());
    ExpectReverseNotFound(*reg, "alpha", snap_v2.get());
    ExpectReverse(*reg, "alpha-v2", "A", snap_v2.get());
    ExpectReverse(*reg, "alpha-v2", "A");

    // 建立前旧快照仍然只能正查，反查永远报告无索引。
    ExpectGet(*reg, "A", "alpha", true, before_build.get());
    ExpectIndexUnavailable(*reg, "alpha", before_build.get());
    ExpectIndexUnavailable(*reg, "alpha-v2", before_build.get());

    // 结构化结果区分“视图无索引”和“值不存在”。
    dirreg::UniqueLookupOutcome missing = reg->LookupUniqueKey("does-not-exist");
    CHECK(missing.status.ok());
    CHECK(missing.index_available);
    CHECK(!missing.found);

    // 压实不破坏快照/索引。
    reg->CompactAll();
    ExpectReverse(*reg, "alpha", "A", snap_v1.get());
    ExpectReverse(*reg, "alpha-v2", "A", snap_v2.get());
    VerifyIndexMatchesUserSpace(*reg);

    snap_v1.reset();
    snap_v2.reset();
    before_build.reset();
  }
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 3. 生效后普通写/删除的冲突原子性
// ---------------------------------------------------------------------------

void TestPostReadyPointWrites() {
  std::printf("[U3] post-ready Put/Erase conflict atomicity\n");
  const std::string dir = TempDir();
  {
    auto reg = OpenOrDie(dir);
    CHECK_OK(reg->Put("A", "alpha"));
    CHECK_OK(reg->Put("B", "beta"));
    CHECK_OK(reg->Put("C", "gamma"));
    CHECK_OK(reg->EnableUniqueIndex());

    UniqueConflict conflict;
    Status s = reg->Put("A", "beta", &conflict);
    CHECK(!s.ok() && s.IsInvalidArgument());
    CHECK(conflict.value == "beta");
    CHECK((conflict.key_a == "B" && conflict.key_b == "A") ||
          (conflict.key_a == "A" && conflict.key_b == "B"));
    ExpectGet(*reg, "A", "alpha", true);
    ExpectGet(*reg, "B", "beta", true);
    ExpectReverse(*reg, "alpha", "A");
    ExpectReverse(*reg, "beta", "B");

    // 新键认领已被占用的值也失败，并报告既有键。
    UniqueConflict c2;
    s = reg->Put("D", "gamma", &c2);
    CHECK(s.IsInvalidArgument());
    CHECK(c2.value == "gamma");
    CHECK(c2.key_a == "C" || c2.key_b == "C");
    ExpectGet(*reg, "D", "", false);
    ExpectReverse(*reg, "gamma", "C");

    // 同键同值重写通过；同键改成新唯一值通过，旧反查释放。
    CHECK_OK(reg->Put("A", "alpha"));
    CHECK_OK(reg->Put("A", "alpha-new"));
    ExpectReverseNotFound(*reg, "alpha");
    ExpectReverse(*reg, "alpha-new", "A");

    // 删除释放值；之后其他键可以认领。
    CHECK_OK(reg->Erase("B"));
    ExpectGet(*reg, "B", "", false);
    ExpectReverseNotFound(*reg, "beta");
    CHECK_OK(reg->Put("D", "beta"));
    ExpectReverse(*reg, "beta", "D");

    // 删除不存在的键是允许的，索引保持一致。
    CHECK_OK(reg->Erase("never-existed"));
    VerifyIndexMatchesUserSpace(*reg);

    // 冲突写入后库仍可继续写，且失败操作没有留下任何 R/U/O 半成品。
    s = reg->Put("C", "beta");  // D currently owns beta
    CHECK(s.IsInvalidArgument());
    ExpectGet(*reg, "C", "gamma", true);
    ExpectReverse(*reg, "beta", "D");
    VerifyIndexMatchesUserSpace(*reg);
  }
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 4. 批次终态：交换合法；重复/接管冲突整笔不生效
// ---------------------------------------------------------------------------

void TestBatchEndState() {
  std::printf("[U4] batch swap, adopt/delete, duplicate rejection atomicity\n");
  const std::string dir = TempDir();
  {
    auto reg = OpenOrDie(dir);
    CHECK_OK(reg->Put("X", "one"));
    CHECK_OK(reg->Put("Y", "two"));
    CHECK_OK(reg->Put("Z", "three"));
    CHECK_OK(reg->Put("M", "m-value"));
    CHECK_OK(reg->Put("N", "n-value"));
    CHECK_OK(reg->EnableUniqueIndex());

    // 一个批次交换 X/Y 的值：结束时无重复，必须成功。
    std::vector<Change> swap = {
        Change::Put("X", "two"), Change::Put("Y", "one")};
    UniqueConflict conflict;
    CHECK_OK(reg->ImportBatch("SWAP-XY", swap, &conflict));
    CHECK(conflict.key_a.empty());
    ExpectGet(*reg, "X", "two", true);
    ExpectGet(*reg, "Y", "one", true);
    ExpectReverse(*reg, "one", "Y");
    ExpectReverse(*reg, "two", "X");
    BatchInfo swap_info;
    CHECK_OK(reg->GetBatchInfo("SWAP-XY", &swap_info));
    CHECK(swap_info.batch_id == "SWAP-XY");

    // 批次让 M 接管 N 的值，同时删除 N：终态唯一，成功。
    std::vector<Change> adopt = {
        Change::Put("M", "n-value"), Change::Delete("N")};
    CHECK_OK(reg->ImportBatch("ADOPT-N", adopt));
    ExpectGet(*reg, "M", "n-value", true);
    ExpectGet(*reg, "N", "", false);
    ExpectReverse(*reg, "n-value", "M");
    ExpectReverseNotFound(*reg, "m-value");
    VerifyIndexMatchesUserSpace(*reg);

    // 只改 X 去撞 Z 的当前值：整批拒绝，批次记录也不存在。
    std::vector<Change> collide_existing = {Change::Put("X", "three")};
    UniqueConflict c;
    Status s = reg->ImportBatch("DUP-EXISTING", collide_existing, &c);
    CHECK(s.IsInvalidArgument());
    CHECK(!c.value.empty());
    bool pair = (c.key_a == "Z" && c.key_b == "X") ||
                (c.key_a == "X" && c.key_b == "Z");
    CHECK(pair);
    BatchInfo info;
    CHECK(reg->GetBatchInfo("DUP-EXISTING", &info).IsNotFound());
    ExpectGet(*reg, "X", "two", true);
    ExpectGet(*reg, "Z", "three", true);
    ExpectReverse(*reg, "three", "Z");
    ExpectReverse(*reg, "two", "X");

    // 批次内部把两个原本不存在的键写成同一值：终态重复，拒绝。
    std::vector<Change> internal_dup = {
        Change::Put("P1", "same-final"),
        Change::Put("P2", "same-final")};
    s = reg->ImportBatch("DUP-INTERNAL", internal_dup, &c);
    CHECK(s.IsInvalidArgument());
    CHECK(c.value == "same-final");
    CHECK((c.key_a == "P1" && c.key_b == "P2") ||
          (c.key_a == "P2" && c.key_b == "P1"));
    ExpectGet(*reg, "P1", "", false);
    ExpectGet(*reg, "P2", "", false);
    ExpectReverseNotFound(*reg, "same-final");
    CHECK(reg->GetBatchInfo("DUP-INTERNAL", &info).IsNotFound());

    // 批次内先重复后由最后一条去重为不同值：现有 Import 语义以最后一条为准，
    // 因而终态合法（同键多条只保留末条；这里两个不同键各一条）。
    std::vector<Change> dedup_same_key = {
        Change::Put("Q", "first"), Change::Put("Q", "unique-q")};
    CHECK_OK(reg->ImportBatch("DEDUP-Q", dedup_same_key));
    ExpectGet(*reg, "Q", "unique-q", true);
    ExpectReverse(*reg, "unique-q", "Q");
    ExpectReverseNotFound(*reg, "first");

    VerifyIndexMatchesUserSpace(*reg);
  }
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 5. 首次撤回的终态冲突：整笔不生效；修正后重试；幂等重送
// ---------------------------------------------------------------------------

void TestRollbackConflict() {
  std::printf("[U5] first rollback end-state conflict and retry\n");
  const std::string dir = TempDir();
  {
    auto reg = OpenOrDie(dir);

    // K1 的批次前值是 restore-value；批次 B-RB 把 K1 改成 batch-value。
    CHECK_OK(reg->Put("K1", "restore-value"));
    CHECK_OK(reg->Put("K2", "other-value"));
    std::vector<Change> batch = {Change::Put("K1", "batch-value")};
    CHECK_OK(reg->ImportBatch("B-ROLL", batch));

    CHECK_OK(reg->EnableUniqueIndex());

    // 索引生效后，K2 合法地改成 K1 撤回后将恢复的旧值。
    CHECK_OK(reg->Put("K2", "restore-value"));
    ExpectReverse(*reg, "restore-value", "K2");
    ExpectReverse(*reg, "batch-value", "K1");

    RollbackResult rb;
    UniqueConflict conflict;
    Status s = reg->RollbackBatch("B-ROLL", &rb, &conflict);
    CHECK(s.IsInvalidArgument());
    CHECK(conflict.value == "restore-value");
    CHECK((conflict.key_a == "K2" && conflict.key_b == "K1") ||
          (conflict.key_a == "K1" && conflict.key_b == "K2"));

    // 整笔撤回没有生效：批次仍未撤回，K1 仍是批次值，索引不变。
    BatchInfo info;
    CHECK_OK(reg->GetBatchInfo("B-ROLL", &info));
    CHECK(!info.rolled_back);
    ExpectGet(*reg, "K1", "batch-value", true);
    ExpectGet(*reg, "K2", "restore-value", true);
    ExpectReverse(*reg, "restore-value", "K2");
    ExpectReverse(*reg, "batch-value", "K1");

    // 修正冲突归属后重试同一首次撤回。
    CHECK_OK(reg->Put("K2", "safe-other"));
    CHECK_OK(reg->RollbackBatch("B-ROLL", &rb));
    CHECK(rb.batch_id == "B-ROLL");
    CHECK(rb.restored == std::vector<std::string>{"K1"});
    CHECK(rb.preserved.empty());
    ExpectGet(*reg, "K1", "restore-value", true);
    ExpectGet(*reg, "K2", "safe-other", true);
    ExpectReverse(*reg, "restore-value", "K1");
    ExpectReverse(*reg, "safe-other", "K2");

    // 再次撤回走持久化幂等快路径，结果相同且索引不变。
    RollbackResult rb2;
    CHECK_OK(reg->RollbackBatch("B-ROLL", &rb2));
    CHECK(rb2.restored == rb.restored);
    CHECK(rb2.preserved == rb.preserved);
    ExpectReverse(*reg, "restore-value", "K1");

    VerifyIndexMatchesUserSpace(*reg);
  }
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 6. 建立期间并发写入、快照读者与压实交错
// ---------------------------------------------------------------------------

void TestConcurrentBuildWithWritersReadersCompaction() {
  std::printf("[U6] concurrent build, 4 writers, snapshot readers, compaction\n");
  const std::string dir = TempDir();
  const int kInitial = 24;
  const int kWriterThreads = 4;
  const int kWritesPerThread = 120;

  std::vector<std::pair<std::string, std::string>> main_expected;
  std::vector<std::vector<std::pair<std::string, std::string>>> expected(
      kWriterThreads);
  std::atomic<int> writer_errors{0};
  std::atomic<int> reader_errors{0};
  std::atomic<bool> stop_readers{false};
  std::atomic<bool> stop_compaction{false};

  {
    auto reg = OpenOrDie(dir);
    for (int i = 0; i < kInitial; ++i) {
      const std::string key = "init-" + Pad(i);
      const std::string value =
          "init-value-" + Pad(i, 5) + std::string("-raw\x00", 5);
      CHECK_OK(reg->Put(key, value));
    }

    std::string build_id;
    UniqueBuildOptions opts;
    opts.scan_batch_keys = 1;
    opts.chunk_delay_us = 20000;  // 24 chunks ~= 480ms，制造稳定交错窗口
    CHECK_OK(reg->StartUniqueIndex(&build_id, opts));

    // 等到后台预扫描确实开始，再从主线程写入；此时 I 仍为 building。
    bool observed_building = false;
    for (int i = 0; i < 100; ++i) {
      UniqueIndexStatus st;
      CHECK_OK(reg->GetUniqueIndexStatus(&st));
      if (st.building() && st.scanned_keys >= 1) {
        observed_building = true;
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    CHECK(observed_building);

    for (int i = 0; i < 20; ++i) {
      const std::string key = "main-write-" + Pad(i, 3);
      const std::string value = "main-value-" + Pad(i, 5);
      CHECK_OK(reg->Put(key, value));
      main_expected.emplace_back(key, value);
    }

    // 多个不同时点的快照在建立/写入/压实期间保持活跃。
    std::vector<std::unique_ptr<ReadSnapshot>> snapshots;
    for (int i = 0; i < 4; ++i) {
      std::unique_ptr<ReadSnapshot> snap;
      CHECK_OK(reg->NewSnapshot(&snap));
      snapshots.push_back(std::move(snap));
    }

    std::vector<std::thread> writers;
    for (int t = 0; t < kWriterThreads; ++t) {
      writers.emplace_back([&, t]() {
        for (int i = 0; i < kWritesPerThread; ++i) {
          const std::string key =
              "w" + std::to_string(t) + "-" + Pad(i, 4);
          const std::string value =
              "wval-" + std::to_string(t) + "-" + Pad(i, 5) + "-\xFF";
          Status s = reg->Put(key, value);
          if (!s.ok()) {
            ++writer_errors;
            std::fprintf(stderr, "writer %d.%d failed: %s\n", t, i,
                         s.ToString().c_str());
          } else {
            expected[t].emplace_back(key, value);
          }
        }
      });
    }

    std::vector<std::thread> readers;
    for (int r = 0; r < 4; ++r) {
      readers.emplace_back([&, r]() {
        while (!stop_readers.load()) {
          std::vector<std::string> keys;
          Status s = reg->ListKeys(&keys, snapshots[r].get());
          if (!s.ok()) ++reader_errors;
          std::this_thread::sleep_for(std::chrono::milliseconds(3));
        }
      });
    }

    std::thread compactor([&]() {
      while (!stop_compaction.load()) {
        reg->CompactAll();
        std::this_thread::sleep_for(std::chrono::milliseconds(15));
      }
    });

    CHECK(reg->WaitForUniqueIndex(30000));
    WaitForPhase(*reg, UniqueIndexPhase::kReady, 5000);

    stop_readers.store(true);
    for (std::thread& th : readers) th.join();

    stop_compaction.store(true);
    compactor.join();

    for (std::thread& th : writers) th.join();
    CHECK(writer_errors.load() == 0);
    CHECK(reader_errors.load() == 0);

    UniqueIndexStatus st;
    CHECK_OK(reg->GetUniqueIndexStatus(&st));
    CHECK(st.ready());
    CHECK(st.build_id == build_id);
    // key_count 是索引生效点的键数；后台写线程可能在生效后继续提交，
    // 那些写入由 ready 后的事务路径增量维护，最终由 Verify... 全量核对。
    CHECK(st.key_count >=
          static_cast<std::uint64_t>(kInitial + 20));

    for (int i = 0; i < kInitial; ++i) {
      const std::string key = "init-" + Pad(i);
      const std::string value =
          "init-value-" + Pad(i, 5) + std::string("-raw\x00", 5);
      ExpectReverse(*reg, value, key);
    }
    for (const auto& kv : main_expected) ExpectReverse(*reg, kv.second, kv.first);
    for (int t = 0; t < kWriterThreads; ++t) {
      for (const auto& kv : expected[t]) ExpectReverse(*reg, kv.second, kv.first);
    }
    VerifyIndexMatchesUserSpace(*reg);

    reg->CompactAll();
    for (const auto& snap : snapshots) {
      std::vector<std::string> keys;
      CHECK_OK(reg->ListKeys(&keys, snap.get()));
      CHECK(!keys.empty());
    }
    snapshots.clear();

    reg.reset();

    // 重开后索引直接可用，并与所有已应答写入一致。
    auto reopened = OpenOrDie(dir);
    CHECK_OK(reopened->GetUniqueIndexStatus(&st));
    CHECK(st.ready() && st.build_id == build_id);
    VerifyIndexMatchesUserSpace(*reopened);
    for (int t = 0; t < kWriterThreads; ++t) {
      for (const auto& kv : expected[t])
        ExpectReverse(*reopened, kv.second, kv.first);
    }
  }
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 7. 重开恢复：building 凭原 ID 完成；failed 修复后重试
// ---------------------------------------------------------------------------

void TestReopenBuildResume() {
  std::printf("[U7] reopen: unfinished build resumes by id; failed retry\n");

  // 7a. Begin 后不执行建立，关闭进程内句柄；重开状态仍 building，原 ID 可继续。
  {
    const std::string dir = TempDir();
    std::string id;
    {
      auto reg = OpenOrDie(dir);
      for (int i = 0; i < 100; ++i)
        CHECK_OK(reg->Put("resume-" + Pad(i, 3), "rv-" + Pad(i, 5)));
      CHECK_OK(reg->BeginUniqueIndex(&id, "stable-build-id-1"));
      UniqueIndexStatus st;
      CHECK_OK(reg->GetUniqueIndexStatus(&st));
      CHECK(st.building() && st.build_id == id);
      ExpectIndexUnavailable(*reg, "rv-00000");
    }

    {
      auto reg = OpenOrDie(dir);
      UniqueIndexStatus st;
      CHECK_OK(reg->GetUniqueIndexStatus(&st));
      CHECK(st.building());
      CHECK(st.build_id == "stable-build-id-1");
      ExpectIndexUnavailable(*reg, "rv-00000");

      UniqueBuildResult result;
      CHECK_OK(reg->BuildUniqueIndex("stable-build-id-1", &result,
                                     UniqueBuildOptions{}));
      CHECK(result.phase == UniqueIndexPhase::kReady);
      for (int i = 0; i < 100; ++i)
        ExpectReverse(*reg, "rv-" + Pad(i, 5), "resume-" + Pad(i, 3));
      VerifyIndexMatchesUserSpace(*reg);
    }

    {
      auto reg = OpenOrDie(dir);
      UniqueIndexStatus st;
      CHECK_OK(reg->GetUniqueIndexStatus(&st));
      CHECK(st.ready() && st.build_id == "stable-build-id-1");
      VerifyIndexMatchesUserSpace(*reg);
    }
    Rmtree(dir);
  }

  // 7b. 冲突导致 failed；重开后仍报告冲突，修正后用同一 ID 完成。
  {
    const std::string dir = TempDir();
    const std::string dup = "same-after-reopen";
    {
      auto reg = OpenOrDie(dir);
      CHECK_OK(reg->Put("a", dup));
      CHECK_OK(reg->Put("b", dup));
      UniqueBuildResult result;
      Status s = reg->EnableUniqueIndex(&result, nullptr);
      CHECK(s.IsInvalidArgument());
      CHECK(result.phase == UniqueIndexPhase::kFailed);
      CHECK(!result.build_id.empty());
      // 用显式 ID 再制造一个可追踪的 failed 作业：
      std::string id;
      CHECK_OK(reg->BeginUniqueIndex(&id, "failed-build-id-2"));
      UniqueBuildResult failed;
      s = reg->BuildUniqueIndex("failed-build-id-2", &failed);
      CHECK(s.IsInvalidArgument());
      CHECK(failed.phase == UniqueIndexPhase::kFailed &&
            !failed.conflicts.empty());
    }

    {
      auto reg = OpenOrDie(dir);
      UniqueIndexStatus st;
      CHECK_OK(reg->GetUniqueIndexStatus(&st));
      CHECK(st.failed() && st.build_id == "failed-build-id-2");
      CHECK(!st.conflicts.empty());
      ExpectIndexUnavailable(*reg, dup);

      CHECK_OK(reg->Put("b", "different-after-reopen"));
      UniqueBuildResult ready;
      CHECK_OK(reg->BuildUniqueIndex("failed-build-id-2", &ready));
      CHECK(ready.phase == UniqueIndexPhase::kReady);
      ExpectReverse(*reg, dup, "a");
      ExpectReverse(*reg, "different-after-reopen", "b");
      VerifyIndexMatchesUserSpace(*reg);
    }
    Rmtree(dir);
  }
}

// ---------------------------------------------------------------------------
// 8. 与订阅同步层原子联动
// ---------------------------------------------------------------------------

void TestSubscriptionAtomicVisibility() {
  std::printf("[U8] index and existing subscription receive same committed ops\n");
  const std::string dir = TempDir();
  {
    auto sr = OpenSyncOrDie(dir);
    CHECK_OK(sr->Put("A", "alpha"));
    CHECK_OK(sr->Put("B", "beta"));

    std::string sub_id;
    CHECK_OK(sr->CreateSubscription("sub-index-test", 16, &sub_id));
    std::unique_ptr<dirreg::Subscription> sub;
    CHECK_OK(sr->OpenSubscription(sub_id, &sub));

    // 排空全量页 + FullEnd + idle。
    for (int page = 0; page < 10; ++page) {
      SyncPage p;
      CHECK_OK(sub->ReadPage(&p));
      if (p.kind == SyncPage::kIdle) break;
      dirreg::AckResult ack;
      CHECK_OK(sub->Ack(p.token, &ack));
      if (p.kind == SyncPage::kFullEnd) break;
    }

    UniqueBuildResult build;
    CHECK_OK(sr->registry()->EnableUniqueIndex(&build));
    CHECK(build.phase == UniqueIndexPhase::kReady);

    std::uint64_t head_before = 0;
    CHECK_OK(sr->JournalHead(&head_before));

    // 冲突写失败：不触发订阅日志，head 不变，订阅无增量。
    UniqueConflict conflict;
    Status bad = sr->Put("A", "beta", &conflict);
    CHECK(bad.IsInvalidArgument());
    CHECK(conflict.key_a == "B" || conflict.key_b == "B");
    std::uint64_t head_after_bad = 0;
    CHECK_OK(sr->JournalHead(&head_after_bad));
    CHECK(head_before == head_after_bad);

    SyncPage idle;
    CHECK_OK(sub->ReadPage(&idle));
    CHECK(idle.kind == SyncPage::kIdle);

    // 交换批次通过：业务 U、R、C/J 在同一个 Registry WriteBatch 中。
    std::vector<Change> swap = {Change::Put("A", "beta"),
                                Change::Put("B", "alpha")};
    CHECK_OK(sr->ImportBatch("SYNC-SWAP", swap));

    std::uint64_t head_after = 0;
    CHECK_OK(sr->JournalHead(&head_after));
    CHECK(head_after == head_before + 1);

    SyncPage inc;
    CHECK_OK(sub->ReadPage(&inc));
    CHECK(inc.kind == SyncPage::kIncremental);
    CHECK(inc.commit_seq == head_after);
    CHECK(inc.changes.size() == 2);
    std::unordered_map<std::string, std::string> changed;
    for (const auto& c : inc.changes) {
      CHECK(c.op == dirreg::SyncChange::kPut);
      changed[c.key] = c.value;
    }
    CHECK(changed["A"] == "beta");
    CHECK(changed["B"] == "alpha");
    dirreg::AckResult ack;
    CHECK_OK(sub->Ack(inc.token, &ack));
    CHECK(!ack.duplicate);

    SyncPage again_idle;
    CHECK_OK(sub->ReadPage(&again_idle));
    CHECK(again_idle.kind == SyncPage::kIdle);

    // 反查与正查看到交换后的同一完整结果。
    std::string key;
    CHECK_OK(sr->registry()->ReverseLookup("alpha", &key));
    CHECK(key == "B");
    CHECK_OK(sr->registry()->ReverseLookup("beta", &key));
    CHECK(key == "A");
    ExpectGet(*sr->registry(), "A", "beta", true);
    ExpectGet(*sr->registry(), "B", "alpha", true);
    VerifyIndexMatchesUserSpace(*sr->registry());

    // 新订阅在索引生效后创建，全量分页也应读到交换后的状态。
    std::string sub2;
    CHECK_OK(sr->CreateSubscription("sub-after-index", 1, &sub2));
    std::unique_ptr<dirreg::Subscription> sub2h;
    CHECK_OK(sr->OpenSubscription(sub2, &sub2h));
    int data_pages = 0;
    std::unordered_map<std::string, std::string> full;
    for (int i = 0; i < 100; ++i) {
      SyncPage p;
      CHECK_OK(sub2h->ReadPage(&p));
      if (p.kind == SyncPage::kIdle) break;
      if (p.kind == SyncPage::kFull) {
        ++data_pages;
        for (const auto& c : p.changes) full[c.key] = c.value;
      }
      CHECK_OK(sub2h->Ack(p.token));
      if (p.kind == SyncPage::kFullEnd) break;
    }
    CHECK(data_pages >= 2);  // page_size=1 => A/B 至少两页
    CHECK(full["A"] == "beta");
    CHECK(full["B"] == "alpha");
  }
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 9. API 边界与状态查询
// ---------------------------------------------------------------------------

void TestApiBoundaries() {
  std::printf("[U9] API null/boundary and idempotent status\n");
  const std::string dir = TempDir();
  {
    auto reg = OpenOrDie(dir);
    UniqueIndexStatus st;
    CHECK_OK(reg->GetUniqueIndexStatus(&st));
    CHECK(st.disabled());

    std::string key;
    CHECK(reg->ReverseLookup("x", &key).IsInvalidArgument());
    CHECK(reg->BuildUniqueIndex("").IsInvalidArgument());

    std::string id1;
    CHECK_OK(reg->BeginUniqueIndex(&id1));
    CHECK(!id1.empty());
    std::string id2;
    CHECK_OK(reg->BeginUniqueIndex(&id2));
    CHECK(id2 == id1);
    CHECK(reg->BeginUniqueIndex(&id2, "different-id").IsInvalidArgument());

    CHECK_OK(reg->BuildUniqueIndex(id1));  // empty DB: ready with zero keys
    CHECK_OK(reg->GetUniqueIndexStatus(&st));
    CHECK(st.ready() && st.build_id == id1 && st.key_count == 0);

    std::string id3;
    CHECK_OK(reg->BeginUniqueIndex(&id3));
    CHECK(id3 == id1);  // ready => 幂等返回当前索引 ID
    UniqueBuildResult result;
    CHECK_OK(reg->EnableUniqueIndex(&result, &id3));
    CHECK(result.phase == UniqueIndexPhase::kReady &&
          result.build_id == id1);

    // 空库索引也能处理空值键吗？没有任何 U 键；写入空值后维护 R=""。
    CHECK_OK(reg->Put("only-empty", ""));
    ExpectReverse(*reg, "", "only-empty");
    VerifyIndexMatchesUserSpace(*reg);
  }
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 10. 已生效索引 + WAL 尾部垃圾/残缺记录后重开一致性
// ---------------------------------------------------------------------------

std::string FindOneWalLog(const std::string& dir) {
  DIR* d = ::opendir(dir.c_str());
  if (d == nullptr) return "";
  std::string found;
  struct dirent* e;
  while ((e = ::readdir(d)) != nullptr) {
    const std::string name = e->d_name;
    if (name.size() > 4 && name.compare(name.size() - 4, 4, ".log") == 0)
      found = dir + "/" + name;
  }
  ::closedir(d);
  return found;
}

void TestWALTailWithIndex() {
  std::printf("[U10] WAL tail corruption with ready unique index\n");
  const std::string dir = TempDir();
  std::vector<std::pair<std::string, std::string>> expected;
  {
    auto reg = OpenOrDie(dir);
    for (int i = 0; i < 40; ++i) {
      const std::string key = "wal-key-" + Pad(i, 3);
      const std::string value = "wal-value-" + Pad(i, 5);
      CHECK_OK(reg->Put(key, value));
      expected.emplace_back(key, value);
    }
    CHECK_OK(reg->EnableUniqueIndex());
    CHECK_OK(reg->Put("confirmed-after-ready", "confirmed-index-value"));
    expected.emplace_back("confirmed-after-ready", "confirmed-index-value");
    VerifyIndexMatchesUserSpace(*reg);
  }

  const std::string log = FindOneWalLog(dir);
  CHECK(!log.empty());
  if (!log.empty()) {
    FILE* f = std::fopen(log.c_str(), "ab");
    CHECK(f != nullptr);
    if (f != nullptr) {
      const char garbage[] = "\xff\xfe\x00\x01garbage-index-wal-tail";
      std::fwrite(garbage, 1, sizeof(garbage) - 1, f);
      unsigned char header[7] = {0, 0, 0, 0, 0xff, 0x0f, 0x01};
      std::fwrite(header, 1, sizeof(header), f);
      std::fwrite("partial-index-payload", 1, 20, f);
      std::fclose(f);
    }
  }

  {
    auto reg = OpenOrDie(dir);
    UniqueIndexStatus st;
    CHECK_OK(reg->GetUniqueIndexStatus(&st));
    CHECK(st.ready());
    VerifyIndexMatchesUserSpace(*reg);
    for (const auto& kv : expected) ExpectReverse(*reg, kv.second, kv.first);

    // 残缺尾部被恢复丢弃后，新的已确认写入仍与索引原子一致。
    CHECK_OK(reg->Put("post-wal-corruption", "post-index-value"));
    ExpectReverse(*reg, "post-index-value", "post-wal-corruption");
    VerifyIndexMatchesUserSpace(*reg);
  }
  Rmtree(dir);
}

}  // namespace

int main() {
  std::setvbuf(stdout, nullptr, _IONBF, 0);  // 崩溃/超时日志也能保留最后用例
  std::printf("==== dirreg unique reverse index tests ====\n");
  TestConflictReportAndResume();
  TestRawBytesAndSnapshots();
  TestPostReadyPointWrites();
  TestBatchEndState();
  TestRollbackConflict();
  TestConcurrentBuildWithWritersReadersCompaction();
  TestReopenBuildResume();
  TestSubscriptionAtomicVisibility();
  TestApiBoundaries();
  TestWALTailWithIndex();

  std::printf("==== unique index checks=%d failures=%d ====\n", g_checks,
              g_failures);
  return g_failures == 0 ? 0 : 1;
}
