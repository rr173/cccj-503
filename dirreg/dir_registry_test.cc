// dir_registry_test.cc —— 目录登记+批次撤回系统的集成测试。
//
// 覆盖：
//   1. 基础撤回：新增/覆盖/删除三类变更的前值恢复与“原先不存在”恢复；
//   2. 撤回前后两个快照版本，且撤回原子性（观察者快照永不出现半批状态）；
//   3. 后来写入保留：普通写入/其他批次/字节相同的后来值都按归属保留；
//   4. 幂等重送（同进程与重开后）返回完全相同的结果；
//   5. 300 轮随机串行模型（含重开、字节相同、删除、随机子集）对照模型校验；
//   6. 目标批次被 CompactRange 压实后仍可撤回，压实/重开后结果不变；
//   7. 多线程并发提交者 + 并发快照读；
//   8. WAL 尾部残缺/垃圾尾部后重开，已确认写入与已完成撤回保留；
//   9. 嵌套批次的归属 lineage（B 撤回后回到 A 的值与归属，再撤回 A）；
//  10. 参数与重复批次错误。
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
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "dir_registry.h"
#include "leveldb/db.h"
#include "leveldb/status.h"

using dirreg::Change;
using dirreg::Registry;
using dirreg::RollbackResult;
using dirreg::BatchInfo;
using dirreg::ReadSnapshot;
using leveldb::Status;

namespace {

int g_checks = 0;
int g_failures = 0;

#define CHECK(cond)                                                            \
  do {                                                                         \
    ++g_checks;                                                                \
    if (!(cond)) {                                                             \
      ++g_failures;                                                            \
      std::fprintf(stderr, "  CHECK failed %s:%d: %s\n", __FILE__, __LINE__,   \
                   #cond);                                                     \
    }                                                                          \
  } while (0)

#define CHECK_OK(expr)                                                         \
  do {                                                                         \
    ++g_checks;                                                                \
    Status _st = (expr);                                                       \
    if (!_st.ok()) {                                                           \
      ++g_failures;                                                            \
      std::fprintf(stderr, "  CHECK_OK failed %s:%d: %s -> %s\n", __FILE__,    \
                   __LINE__, #expr, _st.ToString().c_str());                   \
    }                                                                          \
  } while (0)

std::string Pad(int i, int width = 6) {
  std::string s = std::to_string(i);
  if (static_cast<int>(s.size()) < width) {
    s = std::string(width - s.size(), '0') + s;
  }
  return s;
}

std::string TempDir() {
  char tmpl[] = "/tmp/dirreg_test_XXXXXX";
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

std::unique_ptr<Registry> OpenOrDie(const std::string& path,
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
    if (s.ok() && value != want) {
      std::fprintf(stderr,
                   "  ExpectGet mismatch key=%s\n    want(%zu)=%s\n    got (%zu)=%s\n",
                   key.c_str(), want.size(), want.c_str(), value.size(),
                   value.c_str());
    }
    CHECK(s.ok() && value == want);
  } else {
    CHECK(s.IsNotFound());
  }
}

void ExpectSameResult(const RollbackResult& a, const RollbackResult& b) {
  CHECK(a.batch_id == b.batch_id);
  CHECK(a.restored == b.restored);
  CHECK(a.preserved == b.preserved);
}

// ---------------------------------------------------------------------------
// 1. 基础撤回：新增 / 覆盖 / 删除 + 快照两版本 + 幂等 + 重开持久
// ---------------------------------------------------------------------------

void TestBasicLifecycle() {
  std::printf("[1] BasicLifecycle (add/overwrite/delete, snapshot, idempotent, reopen)\n");
  const std::string dir = TempDir();
  {
    auto reg = OpenOrDie(dir);

    // 批次前的既有状态：b 会被覆盖，c 会被删除；a 原先不存在（新增）。
    CHECK_OK(reg->Put("b", "before-b"));
    CHECK_OK(reg->Put("c", "before-c"));

    std::vector<Change> batch = {
        Change::Put("a", "after-a"),
        Change::Put("b", "after-b"),
        Change::Delete("c"),
    };
    CHECK_OK(reg->ImportBatch("BASIC-1", batch));

    ExpectGet(*reg, "a", "after-a", true);
    ExpectGet(*reg, "b", "after-b", true);
    ExpectGet(*reg, "c", "", false);

    // 撤回前快照：固定在“批次已应用、撤回未发生”的版本。
    std::unique_ptr<ReadSnapshot> before_rb;
    CHECK_OK(reg->NewSnapshot(&before_rb));
    ExpectGet(*reg, "a", "after-a", true, before_rb.get());
    ExpectGet(*reg, "b", "after-b", true, before_rb.get());
    ExpectGet(*reg, "c", "", false, before_rb.get());

    RollbackResult res;
    CHECK_OK(reg->RollbackBatch("BASIC-1", &res));
    CHECK(res.batch_id == "BASIC-1");
    const std::vector<std::string> expect_abc = {"a", "b", "c"};
    CHECK(res.restored == expect_abc);
    CHECK(res.preserved.empty());

    // 撤回后的当前状态：a 回到不存在，b/c 回到前值。
    ExpectGet(*reg, "a", "", false);
    ExpectGet(*reg, "b", "before-b", true);
    ExpectGet(*reg, "c", "before-c", true);

    // 旧快照仍可读撤回前版本（撤回前后两个版本分别可读）。
    ExpectGet(*reg, "a", "after-a", true, before_rb.get());
    ExpectGet(*reg, "b", "after-b", true, before_rb.get());
    ExpectGet(*reg, "c", "", false, before_rb.get());

    // 新快照读到撤回后版本。
    std::unique_ptr<ReadSnapshot> after_rb;
    CHECK_OK(reg->NewSnapshot(&after_rb));
    ExpectGet(*reg, "a", "", false, after_rb.get());
    ExpectGet(*reg, "b", "before-b", true, after_rb.get());
    ExpectGet(*reg, "c", "before-c", true, after_rb.get());

    // 同进程重送：同一结果，数据不变。
    RollbackResult res2;
    CHECK_OK(reg->RollbackBatch("BASIC-1", &res2));
    ExpectSameResult(res, res2);
    ExpectGet(*reg, "a", "", false);
    ExpectGet(*reg, "b", "before-b", true);
    ExpectGet(*reg, "c", "before-c", true);

    // 批次信息中持久化了已撤回状态与原始结果。
    BatchInfo info;
    CHECK_OK(reg->GetBatchInfo("BASIC-1", &info));
    CHECK(info.rolled_back);
    const std::vector<std::string> expect_info_keys = {"a", "b", "c"};
    CHECK(info.keys == expect_info_keys);
    ExpectSameResult(info.rollback, res);

    before_rb.reset();
    after_rb.reset();
  }

  // 重开：已完成的撤回与结果保留；重送仍返回同一结果。
  {
    auto reg = OpenOrDie(dir);
    ExpectGet(*reg, "a", "", false);
    ExpectGet(*reg, "b", "before-b", true);
    ExpectGet(*reg, "c", "before-c", true);

    RollbackResult res;
    CHECK_OK(reg->RollbackBatch("BASIC-1", &res));
    const std::vector<std::string> expect_abc = {"a", "b", "c"};
    CHECK(res.restored == expect_abc);
    CHECK(res.preserved.empty());

    BatchInfo info;
    CHECK_OK(reg->GetBatchInfo("BASIC-1", &info));
    CHECK(info.rolled_back);
    CHECK(info.rollback.restored == res.restored);
    CHECK(info.rollback.preserved == res.preserved);

    // 普通写入在重开后仍正常。
    CHECK_OK(reg->Put("d", "d-value"));
    ExpectGet(*reg, "d", "d-value", true);
  }
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 2. 后来写入必须保留（含值恰好相同的情况）
// ---------------------------------------------------------------------------

void TestLaterWritersPreserved() {
  std::printf("[2] LaterWritersPreserved (ownership not byte comparison)\n");
  const std::string dir = TempDir();
  auto reg = OpenOrDie(dir);

  CHECK_OK(reg->Put("k1", "old-1"));
  CHECK_OK(reg->Put("k2", "old-2"));
  CHECK_OK(reg->Put("k3", "old-3"));
  CHECK_OK(reg->Put("k4", "old-4"));

  const std::string k3_batch_value = "same-bytes-on-purpose";
  std::vector<Change> batch = {
      Change::Put("k1", "batch-1"),
      Change::Put("k2", "batch-2"),
      Change::Put("k3", k3_batch_value),
      Change::Put("k4", "batch-4"),
  };
  CHECK_OK(reg->ImportBatch("LATER-B", batch));

  // k2：普通写入覆盖；k3：普通写入写入与批次完全相同的字节；
  // k4：被另一个已确认批次覆盖；k1：无人再动。
  CHECK_OK(reg->Put("k2", "normal-later-2"));
  CHECK_OK(reg->Put("k3", k3_batch_value));  // 字节相同，归属已转移
  CHECK_OK(reg->ImportBatch("OTHER-C", {Change::Put("k4", "other-batch-4")}));

  RollbackResult res;
  CHECK_OK(reg->RollbackBatch("LATER-B", &res));
  CHECK(res.restored == std::vector<std::string>{"k1"});
  const std::vector<std::string> expect_later_preserved = {"k2", "k3", "k4"};
  CHECK(res.preserved == expect_later_preserved);

  ExpectGet(*reg, "k1", "old-1", true);
  ExpectGet(*reg, "k2", "normal-later-2", true);
  ExpectGet(*reg, "k3", k3_batch_value, true);  // 后来状态原样保留
  ExpectGet(*reg, "k4", "other-batch-4", true);

  // 重送结果一致且不改变任何状态。
  RollbackResult res2;
  CHECK_OK(reg->RollbackBatch("LATER-B", &res2));
  ExpectSameResult(res, res2);
  ExpectGet(*reg, "k2", "normal-later-2", true);
  ExpectGet(*reg, "k3", k3_batch_value, true);
  ExpectGet(*reg, "k4", "other-batch-4", true);

  // 撤回 OTHER-C：k4 由 C 最后写入，恢复的是“C 写入之前”的状态，
  // 即 LATER-B 写下的 batch-4（而不是更早的 old-4）；归属 lineage 回退到 B。
  RollbackResult resC;
  CHECK_OK(reg->RollbackBatch("OTHER-C", &resC));
  CHECK(resC.restored == std::vector<std::string>{"k4"});
  ExpectGet(*reg, "k4", "batch-4", true);

  // LATER-B 早已完成撤回（当时 k4 因 C 而保留）；再次重送仍返回原始结果，
  // 不会因 C 的撤回而重新决策，k4 保持 batch-4。
  RollbackResult resB3;
  CHECK_OK(reg->RollbackBatch("LATER-B", &resB3));
  ExpectSameResult(res, resB3);
  ExpectGet(*reg, "k4", "batch-4", true);

  reg.reset();
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 3. 嵌套批次的归属 lineage
// ---------------------------------------------------------------------------

void TestNestedBatchLineage() {
  std::printf("[3] NestedBatchLineage (rollback B restores A's ownership)\n");
  const std::string dir = TempDir();
  auto reg = OpenOrDie(dir);

  // k 最初不存在；批次 A 写入 A-v。
  CHECK_OK(reg->ImportBatch("A", {Change::Put("k", "A-v")}));
  // 批次 B 覆盖为 B-v，撤销信息记录前值 A-v 与前归属 A。
  CHECK_OK(reg->ImportBatch("B", {Change::Put("k", "B-v")}));

  RollbackResult rbB;
  CHECK_OK(reg->RollbackBatch("B", &rbB));
  CHECK(rbB.restored == std::vector<std::string>{"k"});
  ExpectGet(*reg, "k", "A-v", true);

  // 此时 k 的归属应已回退为批次 A，因此撤回 A 能恢复到“原先不存在”。
  RollbackResult rbA;
  CHECK_OK(reg->RollbackBatch("A", &rbA));
  CHECK(rbA.restored == std::vector<std::string>{"k"});
  ExpectGet(*reg, "k", "", false);

  // 两个批次的重送各自返回原始结果。
  RollbackResult rbB2, rbA2;
  CHECK_OK(reg->RollbackBatch("B", &rbB2));
  CHECK_OK(reg->RollbackBatch("A", &rbA2));
  ExpectSameResult(rbB, rbB2);
  ExpectSameResult(rbA, rbA2);
  ExpectGet(*reg, "k", "", false);

  reg.reset();
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 4. 随机串行模型：任意交错的导入/后来写入/撤回/重开，逐键对照模型
// ---------------------------------------------------------------------------

void TestRandomModel() {
  std::printf("[4] RandomModel (300 cycles vs in-test model, reopen mid-way)\n");
  const std::string dir = TempDir();
  Registry::Options opts;
  opts.sync_writes = false;  // 逻辑/恢复语义由专门的持久化测试覆盖
  opts.write_buffer_size = 64ull * 1024 * 1024;
  auto reg = OpenOrDie(dir, opts);

  const int K = 12;
  auto Key = [](int i) { return "rk-" + Pad(i, 3); };

  std::vector<bool> has(K, false);
  std::vector<std::string> cur(K);
  for (int i = 0; i < K; ++i) {
    cur[i] = "seed-" + Key(i);
    has[i] = true;
    CHECK_OK(reg->Put(Key(i), cur[i]));
  }

  std::mt19937 rng(20261208);
  for (int cycle = 0; cycle < 300; ++cycle) {
    const std::string bid = "RB-" + std::to_string(cycle);
    std::vector<Change> changes;
    std::vector<std::string> batch_val(K);
    for (int i = 0; i < K; ++i) {
      batch_val[i] = "B" + std::to_string(cycle) + "-v" + std::to_string(i) +
                     "-" + std::string(8, static_cast<char>('a' + (i % 26)));
      changes.push_back(Change::Put(Key(i), batch_val[i]));
    }
    CHECK_OK(reg->ImportBatch(bid, changes));

    std::vector<bool> before_has = has;
    std::vector<std::string> before_val = cur;
    for (int i = 0; i < K; ++i) {
      has[i] = true;
      cur[i] = batch_val[i];
    }

    // 随机挑选若干键做“后来已确认写入”。
    std::vector<int> order(K);
    for (int i = 0; i < K; ++i) order[i] = i;
    std::shuffle(order.begin(), order.end(), rng);
    const int n_later = static_cast<int>(rng() % static_cast<unsigned>(K + 1));
    std::vector<bool> later(K, false);
    for (int q = 0; q < n_later; ++q) {
      const int i = order[q];
      later[i] = true;
      const int kind = static_cast<int>(rng() % 3);
      if (kind == 0) {
        // 刻意写入与批次值逐字节相同的值：必须仍判为后来写入而保留。
        CHECK_OK(reg->Put(Key(i), batch_val[i]));
        cur[i] = batch_val[i];
        has[i] = true;
      } else if (kind == 1) {
        cur[i] = "LATER-" + std::to_string(cycle) + "-" + std::to_string(i) +
                 "-" + std::to_string(rng());
        has[i] = true;
        CHECK_OK(reg->Put(Key(i), cur[i]));
      } else {
        CHECK_OK(reg->Erase(Key(i)));
        has[i] = false;
        cur[i].clear();
      }
    }

    RollbackResult res;
    CHECK_OK(reg->RollbackBatch(bid, &res));

    std::vector<std::string> exp_restored, exp_preserved;
    for (int i = 0; i < K; ++i) {
      if (!later[i]) {
        exp_restored.push_back(Key(i));
        has[i] = before_has[i];
        cur[i] = before_val[i];
      } else {
        exp_preserved.push_back(Key(i));
      }
    }
    CHECK(res.restored == exp_restored);
    CHECK(res.preserved == exp_preserved);

    for (int i = 0; i < K; ++i) {
      std::string got;
      Status s = reg->Get(Key(i), &got);
      if (has[i]) {
        CHECK_OK(s);
        if (s.ok()) CHECK(got == cur[i]);
      } else {
        CHECK(s.IsNotFound());
      }
    }

    RollbackResult res2;
    CHECK_OK(reg->RollbackBatch(bid, &res2));
    ExpectSameResult(res, res2);

    if (cycle % 50 == 49) {
      reg.reset();
      reg = OpenOrDie(dir, opts);
    }
  }

  reg.reset();
  reg = OpenOrDie(dir);  // 默认 sync=true 再开一次
  for (int cycle : {0, 149, 299}) {
    BatchInfo info;
    CHECK_OK(reg->GetBatchInfo("RB-" + std::to_string(cycle), &info));
    CHECK(info.rolled_back);
    CHECK(info.rollback.restored.size() + info.rollback.preserved.size() == K);
  }
  reg.reset();
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 5. compaction 后仍可撤回
// ---------------------------------------------------------------------------

void TestCompactionAfterCompaction() {
  std::printf("[5] CompactionAfterCompaction\n");
  const std::string dir = TempDir();
  auto reg = OpenOrDie(dir);

  const int N = 400;
  std::vector<Change> batch;
  for (int i = 0; i < N; ++i) {
    const std::string k = "comp-k-" + Pad(i);
    if (i % 2 == 0) CHECK_OK(reg->Put(k, "prev-" + Pad(i)));
    batch.push_back(Change::Put(k, std::string(256, 'x') + Pad(i)));
  }
  CHECK_OK(reg->ImportBatch("COMP-B", batch));

  // 目标批次已被压实到 SST。
  reg->CompactAll();

  RollbackResult res;
  CHECK_OK(reg->RollbackBatch("COMP-B", &res));
  CHECK(res.restored.size() == static_cast<std::size_t>(N));
  CHECK(res.preserved.empty());

  for (int i = 0; i < N; ++i) {
    const std::string k = "comp-k-" + Pad(i);
    if (i % 2 == 0) ExpectGet(*reg, k, "prev-" + Pad(i), true);
    else ExpectGet(*reg, k, "", false);
  }

  // 撤回后再次压实 + 重送。
  reg->CompactAll();
  RollbackResult res2;
  CHECK_OK(reg->RollbackBatch("COMP-B", &res2));
  ExpectSameResult(res, res2);

  reg.reset();
  reg = OpenOrDie(dir);
  BatchInfo info;
  CHECK_OK(reg->GetBatchInfo("COMP-B", &info));
  CHECK(info.rolled_back);
  CHECK(info.rollback.restored.size() == static_cast<std::size_t>(N));
  for (int i = 0; i < N; i += 7) {
    const std::string k = "comp-k-" + Pad(i);
    if (i % 2 == 0) ExpectGet(*reg, k, "prev-" + Pad(i), true);
    else ExpectGet(*reg, k, "", false);
  }
  reg.reset();
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 6. 快照原子性：撤回期间并发快照永远看不到“半批”状态
// ---------------------------------------------------------------------------

void TestSnapshotAtomicity() {
  std::printf("[6] SnapshotAtomicity (observer never sees mixed batch)\n");
  const std::string dir = TempDir();
  Registry::Options opts;
  opts.sync_writes = false;
  opts.write_buffer_size = 128ull * 1024 * 1024;
  auto reg = OpenOrDie(dir, opts);

  const int N = 1200;
  const std::string pad1 = std::string(1024, 'o');
  const std::string pad2 = std::string(1024, 'n');

  for (int cycle = 0; cycle < 3; ++cycle) {
    const std::string bid = "ATOM-" + std::to_string(cycle);
    std::vector<std::string> keys(N);
    std::vector<Change> changes;
    for (int i = 0; i < N; ++i) {
      keys[i] = "atom-c" + std::to_string(cycle) + "-k" + Pad(i, 5);
      CHECK_OK(reg->Put(keys[i], "OLD-" + Pad(i, 5) + pad1));
      changes.push_back(Change::Put(keys[i], "NEW-" + Pad(i, 5) + pad2));
    }
    CHECK_OK(reg->ImportBatch(bid, changes));

    // 主流程持有的撤回前快照：撤回后仍必须读到整批 NEW。
    std::unique_ptr<ReadSnapshot> before;
    CHECK_OK(reg->NewSnapshot(&before));

    std::atomic<bool> observing{true};
    std::atomic<int> mixed{0};
    std::atomic<int> snapshots_taken{0};
    std::thread observer([&]() {
      std::mt19937 rng(777 + cycle);
      while (observing.load(std::memory_order_relaxed)) {
        std::unique_ptr<ReadSnapshot> snap;
        if (!reg->NewSnapshot(&snap).ok()) continue;
        snapshots_taken.fetch_add(1, std::memory_order_relaxed);
        int old_count = 0, new_count = 0, other = 0;
        for (int i = 0; i < N; ++i) {
          std::string v;
          Status s = reg->Get(keys[i], &v, snap.get());
          if (!s.ok()) {
            ++other;
            continue;
          }
          if (v.compare(0, 4, "OLD-") == 0) ++old_count;
          else if (v.compare(0, 4, "NEW-") == 0) ++new_count;
          else ++other;
        }
        // 原子批 + 快照序列保证：要么整批 OLD（撤回已生效），
        // 要么整批 NEW（撤回未生效），绝不能混合。
        if (other != 0 || (old_count != 0 && new_count != 0)) {
          mixed.fetch_add(1, std::memory_order_relaxed);
        }
        (void)rng;
      }
    });

    RollbackResult res;
    CHECK_OK(reg->RollbackBatch(bid, &res));
    observing.store(false);
    observer.join();

    CHECK(mixed.load() == 0);
    CHECK(res.restored.size() == static_cast<std::size_t>(N));
    CHECK(res.preserved.empty());
    std::printf("    cycle %d: observer snapshots=%d mixed=%d\n", cycle,
                snapshots_taken.load(), mixed.load());

    // 撤回前快照仍读 NEW（两个版本分别可读）。
    for (int i = 0; i < N; i += 37) {
      std::string v;
      CHECK_OK(reg->Get(keys[i], &v, before.get()));
      CHECK(v.compare(0, 4, "NEW-") == 0);
    }
    before.reset();

    // 撤回后当前读全部 OLD。
    for (int i = 0; i < N; ++i) {
      std::string v;
      CHECK_OK(reg->Get(keys[i], &v));
      CHECK(v.compare(0, 4, "OLD-") == 0);
    }
  }
  reg.reset();
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 7. 多线程并发提交者 + 并发快照读
// ---------------------------------------------------------------------------

void TestConcurrentCommitters() {
  std::printf("[7] ConcurrentCommitters (8 writers + 4 snapshot readers)\n");
  const std::string dir = TempDir();
  Registry::Options opts;
  opts.sync_writes = false;
  opts.write_buffer_size = 64ull * 1024 * 1024;
  auto reg = OpenOrDie(dir, opts);

  const int T = 8;
  const int BPT = 10;
  const int KPB = 12;
  auto KeyOf = [](int t, int b, int i) {
    return "ct" + Pad(t, 2) + "-b" + Pad(b, 3) + "-k" + Pad(i, 2);
  };
  auto BatchOf = [](int t, int b) {
    return "CB-t" + std::to_string(t) + "-b" + std::to_string(b);
  };

  // 预置前值（普通写入）。
  for (int t = 0; t < T; ++t)
    for (int b = 0; b < BPT; ++b)
      for (int i = 0; i < KPB; ++i)
        CHECK_OK(reg->Put(KeyOf(t, b, i), "seed-" + KeyOf(t, b, i)));

  std::atomic<int> start{0};
  std::atomic<bool> stop_readers{false};
  std::atomic<int> errors{0};

  std::vector<std::thread> readers;
  for (int r = 0; r < 4; ++r) {
    readers.emplace_back([&, r]() {
      std::mt19937 rng(1000 + r);
      while (!stop_readers.load()) {
        const int t = rng() % T;
        const int b = rng() % BPT;
        const int i = rng() % KPB;
        const std::string k = KeyOf(t, b, i);
        std::unique_ptr<ReadSnapshot> snap;
        if (!reg->NewSnapshot(&snap).ok()) continue;
        std::string v;
        Status s = reg->Get(k, &v, snap.get());
        if (!s.ok() && !s.IsNotFound()) {
          errors.fetch_add(1);
        }
        std::vector<std::string> keys;
        if (!reg->ListKeys(&keys, snap.get()).ok()) errors.fetch_add(1);
      }
    });
  }

  std::vector<std::thread> writers;
  for (int t = 0; t < T; ++t) {
    writers.emplace_back([&, t]() {
      while (start.load(std::memory_order_acquire) == 0) {
        std::this_thread::yield();
      }
      std::mt19937 rng(42 + t);
      for (int b = 0; b < BPT; ++b) {
        const std::string bid = BatchOf(t, b);
        std::vector<Change> changes;
        for (int i = 0; i < KPB; ++i) {
          const std::string k = KeyOf(t, b, i);
          changes.push_back(Change::Put(
              k, "batch-" + bid + "-" + std::to_string(i) + "-" +
                     std::string(16, static_cast<char>('a' + (rng() % 26)))));
        }
        Status s = reg->ImportBatch(bid, changes);
        if (!s.ok()) {
          errors.fetch_add(1);
          std::fprintf(stderr, "    import %s: %s\n", bid.c_str(),
                       s.ToString().c_str());
          continue;
        }
        RollbackResult res;
        s = reg->RollbackBatch(bid, &res);
        if (!s.ok()) {
          errors.fetch_add(1);
          std::fprintf(stderr, "    rollback %s: %s\n", bid.c_str(),
                       s.ToString().c_str());
          continue;
        }
        if (static_cast<int>(res.restored.size()) != KPB ||
            !res.preserved.empty()) {
          errors.fetch_add(1);
          std::fprintf(stderr, "    bad result %s restored=%zu preserved=%zu\n",
                       bid.c_str(), res.restored.size(), res.preserved.size());
        }
        for (int i = 0; i < KPB; ++i) {
          const std::string k = KeyOf(t, b, i);
          std::string v;
          if (!reg->Get(k, &v).ok() || v != "seed-" + k) {
            errors.fetch_add(1);
          }
        }
        // 并发重送幂等。
        RollbackResult res2;
        s = reg->RollbackBatch(bid, &res2);
        if (!s.ok() || res2.restored != res.restored ||
            res2.preserved != res.preserved) {
          errors.fetch_add(1);
        }
      }
      // 噪声普通写入。
      for (int j = 0; j < 100; ++j) {
        CHECK_OK(reg->Put("noise-" + Pad(j % 32, 2),
                          "noise-value-" + std::to_string(j)));
      }
    });
  }

  start.store(1, std::memory_order_release);
  for (auto& th : writers) th.join();
  stop_readers.store(true);
  for (auto& th : readers) th.join();

  CHECK(errors.load() == 0);

  // 重开后全量审计。
  reg.reset();
  reg = OpenOrDie(dir);
  int audited = 0;
  for (int t = 0; t < T; ++t) {
    for (int b = 0; b < BPT; ++b) {
      BatchInfo info;
      CHECK_OK(reg->GetBatchInfo(BatchOf(t, b), &info));
      CHECK(info.rolled_back);
      CHECK(static_cast<int>(info.rollback.restored.size()) == KPB);
      CHECK(info.rollback.preserved.empty());
      for (int i = 0; i < KPB; ++i) {
        ExpectGet(*reg, KeyOf(t, b, i), "seed-" + KeyOf(t, b, i), true);
        ++audited;
      }
    }
  }
  std::printf("    audited %d keys after reopen\n", audited);
  reg.reset();
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 8. WAL 尾部残缺 / 垃圾尾部后重开
// ---------------------------------------------------------------------------

std::string FindWalLog(const std::string& dir) {
  DIR* d = ::opendir(dir.c_str());
  if (d == nullptr) return "";
  std::string found;
  struct dirent* e;
  while ((e = ::readdir(d)) != nullptr) {
    const std::string name = e->d_name;
    if (name.size() > 4 && name.compare(name.size() - 4, 4, ".log") == 0) {
      found = dir + "/" + name;
    }
  }
  ::closedir(d);
  return found;
}

void TestWALTailTorn() {
  std::printf("[8] WALTailTorn (garbage/partial tail survives reopen)\n");
  const std::string dir = TempDir();
  {
    auto reg = OpenOrDie(dir);
    CHECK_OK(reg->Put("wal-normal", "confirmed-normal-value"));
    CHECK_OK(reg->Put("wal-del-key", "will-be-deleted-by-batch"));
    CHECK_OK(reg->ImportBatch(
        "WAL-B",
        {Change::Put("wal-add", "batch-add-value"),
         Change::Delete("wal-del-key")}));
    RollbackResult res;
    CHECK_OK(reg->RollbackBatch("WAL-B", &res));  // 已完成撤回
    const std::vector<std::string> expect_wal = {"wal-add", "wal-del-key"};
    CHECK(res.restored == expect_wal);
    ExpectGet(*reg, "wal-normal", "confirmed-normal-value", true);
    ExpectGet(*reg, "wal-add", "", false);
    ExpectGet(*reg, "wal-del-key", "will-be-deleted-by-batch", true);
  }

  const std::string log = FindWalLog(dir);
  CHECK(!log.empty());
  if (log.empty()) {
    std::fprintf(stderr, "    no .log file found in %s\n", dir.c_str());
    Rmtree(dir);
    return;
  }

  // 情形 A：在完整 WAL 尾部追加一段垃圾字节（模拟只写出一部分/损坏尾部）。
  {
    FILE* f = std::fopen(log.c_str(), "ab");
    CHECK(f != nullptr);
    const char garbage[] = "\xff\xfe\x00\x01garbage-tail-not-a-record";
    std::fwrite(garbage, 1, sizeof(garbage) - 1, f);
    std::fclose(f);
  }
  {
    auto reg = OpenOrDie(dir);  // 必须能正常打开
    ExpectGet(*reg, "wal-normal", "confirmed-normal-value", true);
    ExpectGet(*reg, "wal-del-key", "will-be-deleted-by-batch", true);
    RollbackResult res2;
    CHECK_OK(reg->RollbackBatch("WAL-B", &res2));  // 已完成撤回走持久结果
    const std::vector<std::string> expect_wal2 = {"wal-add", "wal-del-key"};
    CHECK(res2.restored == expect_wal2);
    // 追加一段“声称很长但内容不足”的残缺记录头 + 部分载荷。
    reg.reset();
  }
  {
    FILE* f = std::fopen(log.c_str(), "ab");
    CHECK(f != nullptr);
    // log 记录头：crc(4) length-low(1) length-high(1) type(1)
    unsigned char hdr[7] = {0, 0, 0, 0, 0xff, 0x0f, 0x01};  // length=0x0fff
    std::fwrite(hdr, 1, sizeof(hdr), f);
    std::fwrite("partial-payload", 1, 15, f);
    std::fclose(f);
  }
  {
    auto reg = OpenOrDie(dir);
    ExpectGet(*reg, "wal-normal", "confirmed-normal-value", true);
    RollbackResult res3;
    CHECK_OK(reg->RollbackBatch("WAL-B", &res3));
    CHECK(res3.restored.size() == 2);
    CHECK_OK(reg->Put("after-wal-corruption", "still-writable"));
    ExpectGet(*reg, "after-wal-corruption", "still-writable", true);
  }
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 9. 错误处理
// ---------------------------------------------------------------------------

void TestApiErrors() {
  std::printf("[9] ApiErrors\n");
  const std::string dir = TempDir();
  auto reg = OpenOrDie(dir);

  RollbackResult res;
  Status s = reg->RollbackBatch("does-not-exist", &res);
  CHECK(s.IsNotFound());

  CHECK(reg->ImportBatch("", {Change::Put("k", "v")}).IsInvalidArgument());
  CHECK(reg->ImportBatch("EMPTY", {}).IsInvalidArgument());

  CHECK_OK(reg->ImportBatch("DUP", {Change::Put("k", "v")}));
  Status dup = reg->ImportBatch("DUP", {Change::Put("k", "v2")});
  CHECK(dup.IsInvalidArgument());
  CHECK(std::string(dup.ToString()).find("already imported") !=
        std::string::npos);

  // 重复批次没有覆盖原批次。
  ExpectGet(*reg, "k", "v", true);
  BatchInfo info;
  CHECK_OK(reg->GetBatchInfo("DUP", &info));
  CHECK(info.keys == std::vector<std::string>{"k"});

  // 打开不存在的父路径且 create_if_missing=false 应失败。
  Registry::Options no_create;
  no_create.create_if_missing = false;
  std::unique_ptr<Registry> reg2;
  Status open_s =
      Registry::Open(dir + "/no/such/deep/path/db", &reg2, no_create);
  CHECK(!open_s.ok());

  reg.reset();
  reg2.reset();
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 10. 自然 flush / 后台 compaction 与导入撤回并发
// ---------------------------------------------------------------------------

void TestBackgroundCompactionStress() {
  std::printf("[10] BackgroundCompactionStress (natural flush/compaction)\n");
  const std::string dir = TempDir();
  Registry::Options opts;
  opts.sync_writes = false;
  opts.write_buffer_size = 256 * 1024;  // 小 memtable -> 频繁 flush/compaction
  opts.max_open_files = 256;
  auto reg = OpenOrDie(dir, opts);

  std::atomic<int> errors{0};
  std::atomic<bool> stop_noise{false};

  // 噪声写线程：持续覆盖一批键，制造大量版本与 L0 文件，推动后台 compaction。
  std::thread noise([&]() {
    std::mt19937 rng(99);
    int seq = 0;
    while (!stop_noise.load(std::memory_order_relaxed)) {
      for (int j = 0; j < 200; ++j) {
        const std::string k = "noise-comp-" + Pad(seq % 4000, 5);
        std::string v(512, static_cast<char>('a' + (rng() % 26)));
        v += Pad(seq, 8);
        if (!reg->Put(k, v).ok()) errors.fetch_add(1);
        ++seq;
      }
    }
  });

  const int T = 4, CYC = 40, K = 24;
  auto KeyOf = [](int t, int i) { return "cs-t" + Pad(t, 2) + "-k" + Pad(i, 3); };
  auto BatchOf = [](int t, int c) {
    return "CS-t" + std::to_string(t) + "-c" + std::to_string(c);
  };

  std::vector<std::thread> workers;
  for (int t = 0; t < T; ++t) {
    workers.emplace_back([&, t]() {
      for (int c = 0; c < CYC; ++c) {
        const std::string bid = BatchOf(t, c);
        std::vector<Change> changes;
        changes.reserve(K);
        for (int i = 0; i < K; ++i) {
          changes.push_back(Change::Put(
              KeyOf(t, i),
              "csval-" + bid + "-" + Pad(i, 3) + std::string(512, 'x')));
        }
        if (!reg->ImportBatch(bid, changes).ok()) {
          errors.fetch_add(1);
          continue;
        }
        RollbackResult res;
        Status s = reg->RollbackBatch(bid, &res);
        if (!s.ok()) {
          errors.fetch_add(1);
          continue;
        }
        if (static_cast<int>(res.restored.size()) != K ||
            !res.preserved.empty()) {
          errors.fetch_add(1);
        }
        // 这些键在批次前不存在，撤回后必须回到不存在。
        for (int i = 0; i < K; ++i) {
          std::string v;
          if (reg->Get(KeyOf(t, i), &v).ok()) errors.fetch_add(1);
        }
        RollbackResult r2;
        if (!reg->RollbackBatch(bid, &r2).ok() ||
            r2.restored != res.restored || r2.preserved != res.preserved) {
          errors.fetch_add(1);
        }
      }
    });
  }
  for (auto& th : workers) th.join();
  stop_noise.store(true);
  noise.join();

  CHECK(errors.load() == 0);

  // 再强制全量压实，然后重开审计所有批次。
  reg->CompactAll();
  reg.reset();
  reg = OpenOrDie(dir);
  for (int t = 0; t < T; ++t) {
    for (int c = 0; c < CYC; ++c) {
      BatchInfo info;
      CHECK_OK(reg->GetBatchInfo(BatchOf(t, c), &info));
      CHECK(info.rolled_back);
      CHECK(static_cast<int>(info.rollback.restored.size()) == K);
      CHECK(info.rollback.preserved.empty());
    }
    for (int i = 0; i < K; ++i) {
      ExpectGet(*reg, KeyOf(t, i), "", false);
    }
  }
  reg.reset();
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 11. 同一撤回请求被多线程并发重送：结果一致、效果恰好一次
// ---------------------------------------------------------------------------

void TestConcurrentSameBatchRollback() {
  std::printf("[11] ConcurrentSameBatchRollback (16 threads, one batch)\n");
  const std::string dir = TempDir();
  Registry::Options opts;
  opts.sync_writes = false;
  auto reg = OpenOrDie(dir, opts);

  const int K = 24;
  std::vector<std::string> keys(K);
  for (int i = 0; i < K; ++i) {
    keys[i] = "same-batch-k" + Pad(i, 3);
    CHECK_OK(reg->Put(keys[i], "prev-" + Pad(i, 3)));
  }
  std::vector<Change> changes;
  for (int i = 0; i < K; ++i) {
    changes.push_back(Change::Put(keys[i], "batch-" + Pad(i, 3)));
  }
  CHECK_OK(reg->ImportBatch("SAME-SB", changes));

  const int T = 16;
  std::vector<RollbackResult> results(T);
  std::vector<Status> statuses(T);
  std::atomic<int> start{0};
  std::vector<std::thread> threads;
  for (int t = 0; t < T; ++t) {
    threads.emplace_back([&, t]() {
      while (start.load(std::memory_order_acquire) == 0) {
        std::this_thread::yield();
      }
      statuses[t] = reg->RollbackBatch("SAME-SB", &results[t]);
    });
  }
  start.store(1, std::memory_order_release);
  for (auto& th : threads) th.join();

  for (int t = 0; t < T; ++t) {
    CHECK_OK(statuses[t]);
    CHECK(results[t].batch_id == "SAME-SB");
    CHECK(static_cast<int>(results[t].restored.size()) == K);
    CHECK(results[t].preserved.empty());
    if (t > 0) ExpectSameResult(results[0], results[t]);
  }

  for (int i = 0; i < K; ++i) {
    ExpectGet(*reg, keys[i], "prev-" + Pad(i, 3), true);
  }
  BatchInfo info;
  CHECK_OK(reg->GetBatchInfo("SAME-SB", &info));
  CHECK(info.rolled_back);
  ExpectSameResult(info.rollback, results[0]);

  reg.reset();
  Rmtree(dir);
}

}  // namespace

int main() {
  std::printf("dir_registry_test starting (LevelDB %d.%d)\n",
              leveldb::kMajorVersion, leveldb::kMinorVersion);

  TestBasicLifecycle();
  TestLaterWritersPreserved();
  TestNestedBatchLineage();
  TestRandomModel();
  TestCompactionAfterCompaction();
  TestSnapshotAtomicity();
  TestConcurrentCommitters();
  TestWALTailTorn();
  TestApiErrors();
  TestBackgroundCompactionStress();
  TestConcurrentSameBatchRollback();

  std::printf("\n==== dir_registry_test: %d checks, %d failures ====\n",
              g_checks, g_failures);
  if (g_failures != 0) {
    std::printf("RESULT: FAIL\n");
    return 1;
  }
  std::printf("RESULT: PASS\n");
  return 0;
}
