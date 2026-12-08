// dirreg_sync_test.cc —— 订阅式持续同步层的集成测试。
//
// 覆盖：
//   1. 全量分页：字节序、每页上限、创建时点快照不可变、未确认页重读一致、
//      全量结束标识、idle 识别；
//   2. 增量提交语义：同值重写仍记录、不存在键删除、导入整批一条记录、
//      首次撤回（含空恢复）一条记录、重复撤回/失败操作不产生记录、
//      提交位置连续稳定；
//   3. Ack 协议：停等重放、重复确认幂等不跳过、未交付/伪造令牌拒绝、
//      进度跨重开持久；
//   4. 不同时间创建的订阅各自独立进度与全量时点；
//   5. 历史回收水位：快订阅追上、慢订阅暂停时不删其未确认历史；
//      回收后慢订阅仍完整读取；全量物化页的分阶段回收；
//   6. 进程重开续传 + WAL 尾部撕裂后恢复；
//   7. 4 写线程 + 3 订阅线程 + 并发 compaction；
//   8. SyncReplicator 跨源/目标重开的幂等收敛；
//   9. 预算场景：1000 键 × 100 轮 × 4KiB 不可压缩值，一快一慢两个订阅，
//      全部追上/结束、释放快照并压实后源库占用 <= 64 MiB；
//      暂停期间占用必须明显超过预算（不能靠提前删历史达标）。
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
#include <sys/stat.h>
#include <sys/types.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "dirreg_sync.h"
#include "leveldb/db.h"
#include "leveldb/status.h"

using dirreg::AckResult;
using dirreg::Change;
using dirreg::ReadSnapshot;
using dirreg::Registry;
using dirreg::RollbackResult;
using dirreg::SubProgress;
using dirreg::SyncChange;
using dirreg::SyncPage;
using dirreg::SyncRegistry;
using dirreg::SyncReplicator;
using dirreg::Subscription;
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

std::string TempDir() {
  char tmpl[] = "/tmp/dirreg_sync_test_XXXXXX";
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

std::unique_ptr<SyncRegistry> OpenSyncOrDie(
    const std::string& path,
    const Registry::Options& opts = Registry::Options()) {
  std::unique_ptr<SyncRegistry> sr;
  Status s = SyncRegistry::Open(path, &sr, opts);
  if (!s.ok()) {
    std::fprintf(stderr, "SyncRegistry::Open(%s) failed: %s\n", path.c_str(),
                 s.ToString().c_str());
    std::exit(2);
  }
  return sr;
}

std::unique_ptr<Registry> OpenRegOrDie(const std::string& path,
                                       const Registry::Options& opts =
                                           Registry::Options()) {
  std::unique_ptr<Registry> reg;
  Status s = Registry::Open(path, &reg, opts);
  if (!s.ok()) {
    std::fprintf(stderr, "Registry::Open(%s) failed: %s\n", path.c_str(),
                 s.ToString().c_str());
    std::exit(2);
  }
  return reg;
}

std::string Pad(int i, int width = 6) {
  std::string s = std::to_string(i);
  if (static_cast<int>(s.size()) < width) {
    s = std::string(width - s.size(), '0') + s;
  }
  return s;
}

uint64_t Fnv64(const std::string& s) {
  uint64_t h = 1469598103934665603ULL;
  for (unsigned char c : s) {
    h ^= static_cast<uint64_t>(c);
    h *= 1099511628211ULL;
  }
  return h;
}

// 递归统计目录中普通文件实际分配块数（st_blocks*512）。
int64_t DirAllocatedBytes(const std::string& path) {
  int64_t total = 0;
  DIR* d = ::opendir(path.c_str());
  if (d == nullptr) return -1;
  struct dirent* e;
  while ((e = ::readdir(d)) != nullptr) {
    const std::string name = e->d_name;
    if (name == "." || name == "..") continue;
    const std::string full = path + "/" + name;
    struct stat st;
    if (::lstat(full.c_str(), &st) != 0) continue;
    if (S_ISDIR(st.st_mode)) {
      int64_t sub = DirAllocatedBytes(full);
      if (sub < 0) {
        ::closedir(d);
        return -1;
      }
      total += sub;
    } else if (S_ISREG(st.st_mode)) {
      total += static_cast<int64_t>(st.st_blocks) * 512;
    }
  }
  ::closedir(d);
  return total;
}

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

// 测试用内部键构造（与 dirreg_sync.cc 的编码保持一致）。
std::string CommitKeyOf(uint64_t seq) {
  std::string k(1, 'C');
  for (int i = 7; i >= 0; --i) {
    k.push_back(static_cast<char>((seq >> (8 * i)) & 0xff));
  }
  return k;
}

std::string FullPageKeyOf(const std::string& id, uint32_t no) {
  std::string k = "F";
  k += id;
  k.push_back('\x00');  // 不能用 + "\x00"（const char* 会在 NUL 处截断）
  for (int i = 3; i >= 0; --i) {
    k.push_back(static_cast<char>((no >> (8 * i)) & 0xff));
  }
  return k;
}

bool RawKeyExists(SyncRegistry* sr, const std::string& key) {
  std::string v;
  Status s = sr->raw_db()->Get(leveldb::ReadOptions(), key, &v);
  return s.ok();
}

// 把一页的变更应用到下游副本 Registry（全量页只有 put；增量按 op）。
Status ApplyPageTo(Registry* dst, const SyncPage& p) {
  for (const SyncChange& c : p.changes) {
    if (c.op == SyncChange::kPut) {
      Status s = dst->Put(c.key, c.value);
      if (!s.ok()) return s;
    } else {
      Status s = dst->Erase(c.key);
      if (!s.ok()) return s;
    }
  }
  return Status::OK();
}

// 从当前进度一直 ReadPage+Ack 到 kIdle。返回处理的页数；
// 若提供 out_pages 则收集所有页（含 idle 之外的页）。
uint64_t DrainToIdle(SyncRegistry* sr, const std::string& id,
                     Registry* dst = nullptr,
                     std::vector<SyncPage>* out_pages = nullptr,
                     std::atomic<int>* error_counter = nullptr) {
  uint64_t processed = 0;
  while (true) {
    SyncPage p;
    Status s = sr->ReadPage(id, &p);
    if (!s.ok()) {
      if (error_counter) error_counter->fetch_add(1);
      std::fprintf(stderr, "    DrainToIdle read failed: %s\n",
                   s.ToString().c_str());
      return processed;
    }
    if (out_pages) out_pages->push_back(p);
    if (p.kind == SyncPage::kIdle) break;
    if (dst != nullptr) {
      s = ApplyPageTo(dst, p);
      if (!s.ok()) {
        if (error_counter) error_counter->fetch_add(1);
        return processed;
      }
    }
    AckResult ar;
    s = sr->Ack(id, p.token, &ar);
    if (!s.ok()) {
      if (error_counter) error_counter->fetch_add(1);
      std::fprintf(stderr, "    DrainToIdle ack failed: %s\n",
                   s.ToString().c_str());
      return processed;
    }
    ++processed;
  }
  return processed;
}

std::vector<std::string> SortedBytes(std::vector<std::string> keys) {
  std::sort(keys.begin(), keys.end());
  return keys;
}

// ---------------------------------------------------------------------------
// 1. 全量分页 / 快照不可变 / 重放一致 / 结束标识 / idle
// ---------------------------------------------------------------------------

void TestSyncFullPagination() {
  std::printf("[S1] FullPagination (byte order, page cap, immutable point)\n");
  const std::string dir = TempDir();
  auto sr = OpenSyncOrDie(dir);

  // 含 NUL、高位字节、前缀关系的键，验证严格字节序。
  // 注意：不能用 "a\x00" 之类的 C 字符串字面量直接构造 std::string
  // （会在首个 NUL 处截断），必须显式给定长度。
  const std::vector<std::string> keys = {
      std::string("a"),
      std::string("b"),
      std::string("c"),
      std::string("aa"),
      std::string("a") + std::string(1, '\x00'),
      std::string(1, '\x00'),
      std::string(1, '\xff'),
      std::string("z"),
      std::string("m")};
  for (const std::string& k : keys) {
    CHECK_OK(sr->Put(k, std::string("value-of-") + k));
  }
  const std::vector<std::string> want_keys = SortedBytes(keys);

  std::string id;
  CHECK_OK(sr->CreateSubscription("FULL", 3, &id));
  CHECK(id == "FULL");

  std::vector<std::string> got_keys;
  std::vector<SyncPage> pages;
  // 第 0 页：先读两次验证未确认重读完全一致。
  SyncPage p0a;
  CHECK_OK(sr->ReadPage("FULL", &p0a));
  CHECK(p0a.kind == SyncPage::kFull);
  CHECK(p0a.ordinal == 0);
  CHECK(p0a.token == "v1:F:0");
  CHECK(p0a.changes.size() == 3);
  SyncPage p0b;
  CHECK_OK(sr->ReadPage("FULL", &p0b));
  CHECK(p0b.token == p0a.token);
  CHECK(p0b.ordinal == p0a.ordinal);
  CHECK(p0b.changes.size() == p0a.changes.size());
  for (std::size_t i = 0; i < p0a.changes.size(); ++i) {
    CHECK(p0b.changes[i].key == p0a.changes[i].key);
    CHECK(p0b.changes[i].value == p0a.changes[i].value);
  }
  CHECK_OK(sr->Ack("FULL", p0a.token));

  // 继续收完所有全量页与结束标识。
  pages.push_back(p0a);
  for (int guard = 0; guard < 32; ++guard) {
    SyncPage p;
    CHECK_OK(sr->ReadPage("FULL", &p));
    pages.push_back(p);
    if (p.kind == SyncPage::kFullEnd) {
      CHECK(p.ordinal == 3);  // 9 键 / 每页 3 -> P=3，标识序号 3
      CHECK(p.token == "v1:E:3");
      CHECK(p.changes.empty());
      // 标识页未确认时重读一致。
      SyncPage pe2;
      CHECK_OK(sr->ReadPage("FULL", &pe2));
      CHECK(pe2.kind == SyncPage::kFullEnd);
      CHECK(pe2.token == p.token);
      CHECK_OK(sr->Ack("FULL", p.token));
      break;
    }
    CHECK(p.kind == SyncPage::kFull);
    CHECK(p.changes.size() <= 3);
    for (const SyncChange& c : p.changes) {
      got_keys.push_back(c.key);
      CHECK(c.op == SyncChange::kPut);
      CHECK(c.value == std::string("value-of-") + c.key);
    }
    CHECK_OK(sr->Ack("FULL", p.token));
  }
  // p0 的键也要计入。
  for (const SyncChange& c : p0a.changes) got_keys.insert(got_keys.begin(),
                                                          c.key);
  // p0 是第一页，其键在字节序最前；重新整体比对。
  std::vector<std::string> all_full;
  for (const SyncPage& p : pages) {
    if (p.kind == SyncPage::kFull) {
      for (const SyncChange& c : p.changes) all_full.push_back(c.key);
    }
  }
  CHECK(all_full == want_keys);
  CHECK(all_full.size() == keys.size());

  // 全量读完且无新增量 -> idle。
  SyncPage idle;
  CHECK_OK(sr->ReadPage("FULL", &idle));
  CHECK(idle.kind == SyncPage::kIdle);
  CHECK(idle.token.empty());
  CHECK(idle.latest_seq == keys.size());  // 创建前的 9 次普通提交

  // 创建另一个小页订阅，在其第 0 页未确认时改变源目录，验证全量视图不变。
  CHECK_OK(sr->CreateSubscription("IMM", 2, &id));
  SyncPage imm0;
  CHECK_OK(sr->ReadPage("IMM", &imm0));
  const std::vector<SyncChange> imm0_saved = imm0.changes;
  CHECK_OK(sr->Put("a", "CHANGED-AFTER-SNAPSHOT"));
  CHECK_OK(sr->Put("brand-new-key", "new-value"));
  CHECK_OK(sr->Erase("b"));
  SyncPage imm0_again;
  CHECK_OK(sr->ReadPage("IMM", &imm0_again));
  CHECK(imm0_again.kind == SyncPage::kFull);
  CHECK(imm0_again.token == imm0.token);
  CHECK(imm0_again.changes.size() == imm0_saved.size());
  for (std::size_t i = 0; i < imm0_saved.size(); ++i) {
    CHECK(imm0_again.changes[i].key == imm0_saved[i].key);
    CHECK(imm0_again.changes[i].value == imm0_saved[i].value);
  }
  // 收完 IMM 全量（Drain 会从 ack_count=0 重放未确认的 imm0），
  // 仍必须是变更前的 9 键视图（"\x00" 仍在、无新键、a 旧值）。
  std::vector<SyncPage> imm_pages;
  uint64_t imm_n = DrainToIdle(sr.get(), "IMM", nullptr, &imm_pages);
  // 9 键 / 每页 2 -> P=5 个全量页 + 1 个标识页；创建后发生的 3 次变更
  // 也在同一轮 Drain 中作为增量交付并确认 -> 共 9 页。
  CHECK(imm_n == 9);
  std::vector<std::string> imm_keys;
  for (const SyncPage& p : imm_pages) {
    if (p.kind == SyncPage::kFull) {
      for (const SyncChange& c : p.changes) {
        imm_keys.push_back(c.key);
        CHECK(c.value == std::string("value-of-") + c.key);
      }
    }
  }
  CHECK(SortedBytes(imm_keys) == want_keys);

  // FULL 的增量现在应交付刚才 3 次变更（seq 10/11/12，base=9）。
  std::vector<SyncPage> inc;
  uint64_t dn = DrainToIdle(sr.get(), "FULL", nullptr, &inc);
  CHECK(dn == 3);
  CHECK(inc.size() == 4);  // 3 个增量页 + 1 个 idle
  CHECK(inc[0].kind == SyncPage::kIncremental);
  CHECK(inc[0].commit_seq == 10);
  CHECK(inc[0].changes.size() == 1 && inc[0].changes[0].key == "a" &&
        inc[0].changes[0].value == "CHANGED-AFTER-SNAPSHOT");
  CHECK(inc[1].commit_seq == 11 && inc[1].changes[0].key == "brand-new-key");
  CHECK(inc[2].commit_seq == 12 && inc[2].changes[0].op == SyncChange::kDelete &&
        inc[2].changes[0].key == "b");
  CHECK(inc[3].kind == SyncPage::kIdle);

  sr.reset();
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 2. 增量提交语义
// ---------------------------------------------------------------------------

void TestSyncIncrementalSemantics() {
  std::printf("[S2] IncrementalCommitSemantics\n");
  const std::string dir = TempDir();
  auto sr = OpenSyncOrDie(dir);
  std::string id2;
  CHECK_OK(sr->CreateSubscription("INC2", 4, &id2));
  // 确认 INC2 的标识页。
  SyncPage m;
  CHECK_OK(sr->ReadPage("INC2", &m));
  CHECK(m.kind == SyncPage::kFullEnd);
  CHECK_OK(sr->Ack("INC2", m.token));

  auto read_inc = [&](SyncPage* p) {
    Status s = sr->ReadPage("INC2", p);
    CHECK_OK(s);
  };
  auto ack_cur = [&](const SyncPage& p) {
    AckResult ar;
    CHECK_OK(sr->Ack("INC2", p.token, &ar));
  };

  // seq1：普通写入。
  CHECK_OK(sr->Put("same", "v1"));
  // seq2：同键同值再次写入——即使字节相同也必须有记录。
  CHECK_OK(sr->Put("same", "v1"));
  // seq3：删除一个从不存在的键——删除本身也是一次已生效提交。
  CHECK_OK(sr->Erase("never-existed"));
  // seq4：导入批次（同键多次出现，最后一条为准；整批一条记录）。
  CHECK_OK(sr->ImportBatch(
      "B-A",
      {Change::Put("a1", "va1"), Change::Put("a2", "va2"),
       Change::Put("a1", "va1-final"), Change::Delete("a2")}));
  // seq5：首次撤回 B-A（a1 恢复为不存在->删除；a2 批次删除前也不存在->删除）。
  RollbackResult rr;
  CHECK_OK(sr->RollbackBatch("B-A", &rr));
  const std::vector<std::string> want_ba_restored = {"a1", "a2"};
  CHECK(rr.restored == want_ba_restored);
  CHECK(rr.preserved.empty());
  // seq6 不存在：重复撤回不产生新记录。
  CHECK_OK(sr->RollbackBatch("B-A", &rr));
  CHECK(rr.restored == want_ba_restored);

  // 驱动 INC2 读取 seq1..5。
  for (uint64_t expect_seq = 1; expect_seq <= 5; ++expect_seq) {
    SyncPage p;
    read_inc(&p);
    CHECK(p.kind == SyncPage::kIncremental);
    CHECK(p.commit_seq == expect_seq);
    CHECK(p.ordinal == expect_seq);  // base=0, P=0
    if (expect_seq == 1) {
      CHECK(p.changes.size() == 1);
      CHECK(p.changes[0].key == "same" && p.changes[0].value == "v1");
    } else if (expect_seq == 2) {
      CHECK(p.changes.size() == 1);
      CHECK(p.changes[0].key == "same" && p.changes[0].value == "v1");
      CHECK(p.token == "v1:I:2:2");
    } else if (expect_seq == 3) {
      CHECK(p.changes.size() == 1);
      CHECK(p.changes[0].op == SyncChange::kDelete);
      CHECK(p.changes[0].key == "never-existed");
    } else if (expect_seq == 4) {
      CHECK(p.changes.size() == 2);  // 导入全部变更在同一条记录
      CHECK(p.changes[0].key == "a1" && p.changes[0].op == SyncChange::kPut &&
            p.changes[0].value == "va1-final");
      CHECK(p.changes[1].key == "a2" &&
            p.changes[1].op == SyncChange::kDelete);
    } else if (expect_seq == 5) {
      CHECK(p.changes.size() == 2);  // 首次撤回全部恢复在同一条记录
      CHECK(p.changes[0].key == "a1" &&
            p.changes[0].op == SyncChange::kDelete);
      CHECK(p.changes[1].key == "a2" &&
            p.changes[1].op == SyncChange::kDelete);
    }
    ack_cur(p);
  }
  // 此时日志高水位应为 5（重复撤回没有追加）。
  uint64_t head = 0;
  CHECK_OK(sr->JournalHead(&head));
  CHECK(head == 5);
  // C1..C5 存在，C6 不存在。
  {
    std::string v;
    CHECK(sr->raw_db()->Get(leveldb::ReadOptions(), CommitKeyOf(5), &v).ok());
    CHECK(sr->raw_db()
              ->Get(leveldb::ReadOptions(), CommitKeyOf(6), &v)
              .IsNotFound());
  }

  // seq6：导入 B-EMPTY（e1 新键）。
  CHECK_OK(sr->ImportBatch("B-EMPTY", {Change::Put("e1", "e-v")}));
  // seq7：后来的普通写入覆盖 e1，使 B-EMPTY 撤回时该键被保留。
  CHECK_OK(sr->Put("e1", "later-value"));
  // seq8：首次撤回 B-EMPTY：0 恢复、1 保留；仍必须有一条“空变更”记录。
  RollbackResult rr2;
  CHECK_OK(sr->RollbackBatch("B-EMPTY", &rr2));
  CHECK(rr2.restored.empty());
  CHECK(rr2.preserved == std::vector<std::string>{"e1"});
  // 重复撤回 B-EMPTY：无新记录。
  CHECK_OK(sr->RollbackBatch("B-EMPTY", &rr2));
  CHECK(rr2.restored.empty() && rr2.preserved.size() == 1);

  // seq9：一个正常批次（用于后续失败操作对照）。
  CHECK_OK(sr->ImportBatch("B-DUP", {Change::Put("x", "1")}));

  // 失败/非法操作不产生记录。
  Status dup = sr->ImportBatch("B-DUP", {Change::Put("x", "2")});
  CHECK(dup.IsInvalidArgument());
  CHECK(sr->ImportBatch("", {Change::Put("k", "v")}).IsInvalidArgument());
  CHECK(sr->ImportBatch("B-EMPTY-BATCH", {}).IsInvalidArgument());
  CHECK(sr->RollbackBatch("does-not-exist", &rr).IsNotFound());

  CHECK_OK(sr->JournalHead(&head));
  CHECK(head == 9);  // 只有 9 次成功业务提交

  // 交付 seq6..9，重点检查 seq8 是空变更记录。
  for (uint64_t expect_seq = 6; expect_seq <= 9; ++expect_seq) {
    SyncPage p;
    read_inc(&p);
    CHECK(p.kind == SyncPage::kIncremental);
    CHECK(p.commit_seq == expect_seq);
    if (expect_seq == 6) {
      CHECK(p.changes.size() == 1 && p.changes[0].key == "e1" &&
            p.changes[0].value == "e-v");
    } else if (expect_seq == 7) {
      CHECK(p.changes.size() == 1 && p.changes[0].value == "later-value");
    } else if (expect_seq == 8) {
      CHECK(p.changes.empty());  // 首次撤回空恢复 -> 空变更记录仍交付
      CHECK(p.token == "v1:I:8:8");
    } else if (expect_seq == 9) {
      CHECK(p.changes.size() == 1 && p.changes[0].key == "x");
    }
    ack_cur(p);
  }
  SyncPage idle;
  read_inc(&idle);
  CHECK(idle.kind == SyncPage::kIdle);
  CHECK(idle.latest_seq == 9);

  sr.reset();
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 3. Ack 协议 + 跨重开进度持久
// ---------------------------------------------------------------------------

void TestSyncAckProtocol() {
  std::printf("[S3] AckProtocol (redelivery, duplicate, reject undelivered, "
              "reopen)\n");
  const std::string dir = TempDir();
  {
    auto sr = OpenSyncOrDie(dir);
    for (int i = 0; i < 5; ++i) {
      CHECK_OK(sr->Put("k" + Pad(i, 1), "v" + std::to_string(i)));
    }
    std::string id;
    CHECK_OK(sr->CreateSubscription("ACK", 2, &id));

    SyncPage p0;
    CHECK_OK(sr->ReadPage("ACK", &p0));
    CHECK(p0.kind == SyncPage::kFull && p0.ordinal == 0);
    const std::string t0 = p0.token;
    SyncPage p0b;
    CHECK_OK(sr->ReadPage("ACK", &p0b));
    CHECK(p0b.token == t0 && p0b.changes.size() == p0.changes.size());

    AckResult ar;
    CHECK_OK(sr->Ack("ACK", t0, &ar));
    CHECK(ar.ack_count == 1 && !ar.duplicate);
    // 重复确认同一页：幂等、不推进、不跳过。
    CHECK_OK(sr->Ack("ACK", t0, &ar));
    CHECK(ar.ack_count == 1 && ar.duplicate);
    // 非法/未交付令牌。
    CHECK(sr->Ack("ACK", "garbage-token").IsInvalidArgument());
    CHECK(sr->Ack("ACK", "v1:F:9").IsInvalidArgument());
    CHECK(sr->Ack("ACK", "v1:I:99:99").IsInvalidArgument());

    // 下一页是 ordinal 1（F），读出但不确认，然后关闭源进程（模拟故障）。
    SyncPage p1;
    CHECK_OK(sr->ReadPage("ACK", &p1));
    CHECK(p1.ordinal == 1 && p1.token == "v1:F:1");
    CHECK(p1.changes.size() == 2);
    // 故意只确认到 0；p1 处于未确认状态。
  }

  // 重开：进度 ack_count==1 必须持久；p1 必须以相同内容/位置重放。
  auto sr = OpenSyncOrDie(dir);
  std::unique_ptr<Subscription> sub;
  CHECK_OK(sr->OpenSubscription("ACK", &sub));
  SubProgress prog;
  CHECK_OK(sub->Progress(&prog));
  CHECK(prog.ack_count == 1);
  CHECK(prog.full_pages == 3);  // 5 键 / 每页 2
  SyncPage p1again;
  CHECK_OK(sub->ReadPage(&p1again));
  CHECK(p1again.kind == SyncPage::kFull);
  CHECK(p1again.ordinal == 1);
  CHECK(p1again.token == "v1:F:1");
  CHECK(p1again.changes.size() == 2);
  // 5 键 k0..k4、每页 2：page0=k0,k1；page1=k2,k3；page2=k4。
  CHECK(p1again.changes[0].key == "k2");
  CHECK(p1again.changes[1].key == "k3");
  CHECK_OK(sub->Ack(p1again.token));

  // 继续：page2 -> marker -> 一条新增量，中途再重开一次。
  SyncPage p2;
  CHECK_OK(sub->ReadPage(&p2));
  CHECK(p2.ordinal == 2 && p2.changes.size() == 1);  // 最后一个键
  CHECK_OK(sub->Ack(p2.token));
  SyncPage pm;
  CHECK_OK(sub->ReadPage(&pm));
  CHECK(pm.kind == SyncPage::kFullEnd && pm.ordinal == 3);
  CHECK_OK(sub->Ack(pm.token));
  CHECK_OK(sr->Put("late", "after-reopen"));  // seq6（base=5）
  SyncPage pi;
  CHECK_OK(sub->ReadPage(&pi));
  CHECK(pi.kind == SyncPage::kIncremental && pi.commit_seq == 6);
  CHECK(pi.token == "v1:I:4:6");  // ordinal = P + seq - base = 3+6-5 = 4
  // 不 Ack 就关闭，模拟确认前故障。
  sub.reset();
  sr.reset();

  sr = OpenSyncOrDie(dir);
  CHECK_OK(sr->OpenSubscription("ACK", &sub));
  SyncPage pi2;
  CHECK_OK(sub->ReadPage(&pi2));
  CHECK(pi2.kind == SyncPage::kIncremental && pi2.commit_seq == 6);
  CHECK(pi2.token == "v1:I:4:6");
  CHECK(pi2.changes.size() == 1 && pi2.changes[0].key == "late");
  AckResult ar2;
  CHECK_OK(sub->Ack(pi2.token, &ar2));
  CHECK(ar2.ack_count == 5);  // ordinal 4 确认后 ack_count=5

  SyncPage idle;
  CHECK_OK(sub->ReadPage(&idle));
  CHECK(idle.kind == SyncPage::kIdle);

  // 结束幂等；结束后读取/确认被拒绝。
  CHECK_OK(sub->End());
  CHECK_OK(sub->End());
  SyncPage ended_page;
  CHECK(sub->ReadPage(&ended_page).IsInvalidArgument());
  CHECK(sub->Ack("v1:I:4:6").IsInvalidArgument());
  SubProgress p2prog;
  CHECK_OK(sub->Progress(&p2prog));
  CHECK(p2prog.ended);

  sr.reset();
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 4. 不同时间创建的订阅独立进度/时点
// ---------------------------------------------------------------------------

void TestSyncIndependentSubs() {
  std::printf("[S4] IndependentSubscriptions (different creation times)\n");
  const std::string dir = TempDir();
  auto sr = OpenSyncOrDie(dir);

  for (int i = 0; i < 4; ++i) CHECK_OK(sr->Put("k" + Pad(i, 1), "old" + std::to_string(i)));

  std::string early;
  CHECK_OK(sr->CreateSubscription("EARLY", 2, &early));
  // EARLY：base=4，全量 4 键 P=2；收完全部全量+标识。
  CHECK(DrainToIdle(sr.get(), "EARLY") == 3);  // 2 数据页 + 1 标识页

  CHECK_OK(sr->Put("k0", "new0"));   // seq5
  CHECK_OK(sr->Put("k5", "new5"));   // seq6
  CHECK_OK(sr->Erase("k1"));         // seq7

  std::string late;
  CHECK_OK(sr->CreateSubscription("LATE", 3, &late));
  SubProgress lp;
  CHECK_OK(sr->GetSubscription("LATE", &lp));
  CHECK(lp.base_commit == 7);
  // seq7 之后：k1 被删、k5 新增、k0 覆盖 -> 当前 4 个键。
  CHECK(lp.full_records == 4);
  CHECK(lp.full_pages == 2);    // 4 键 / 每页 3 -> 2 页（3+1）

  // LATE 全量内容必须是 seq7 之后的当前状态。
  std::vector<SyncPage> late_pages;
  uint64_t ln = DrainToIdle(sr.get(), "LATE", nullptr, &late_pages);
  // 2 全量页 + 1 标识 = 3 个被确认页；随后 idle 不计数。
  CHECK(ln == 3);
  std::map<std::string, std::string> late_view;
  for (const SyncPage& p : late_pages) {
    for (const SyncChange& c : p.changes) {
      if (c.op == SyncChange::kPut) late_view[c.key] = c.value;
      else late_view.erase(c.key);
    }
  }
  CHECK(late_view.size() == 4);
  CHECK(late_view["k0"] == "new0");
  CHECK(late_view["k2"] == "old2");
  CHECK(late_view["k3"] == "old3");
  CHECK(late_view["k5"] == "new5");
  CHECK(late_view.find("k1") == late_view.end());

  // EARLY 的增量必须恰好收到 seq5/6/7 三次变更（它的全量是更早时点）。
  std::vector<SyncPage> early_inc;
  uint64_t en = DrainToIdle(sr.get(), "EARLY", nullptr, &early_inc);
  CHECK(en == 3);
  CHECK(early_inc[0].commit_seq == 5 && early_inc[0].changes[0].value == "new0");
  CHECK(early_inc[1].commit_seq == 6 && early_inc[1].changes[0].key == "k5");
  CHECK(early_inc[2].commit_seq == 7 &&
        early_inc[2].changes[0].op == SyncChange::kDelete &&
        early_inc[2].changes[0].key == "k1");

  // 再写一个提交，两个订阅各自独立收到同一 seq8，进度互不影响。
  CHECK_OK(sr->Put("k9", "eighth"));
  for (const char* id : {"EARLY", "LATE"}) {
    SyncPage p;
    CHECK_OK(sr->ReadPage(id, &p));
    CHECK(p.kind == SyncPage::kIncremental);
    CHECK(p.commit_seq == 8);
    CHECK(p.changes[0].key == "k9");
    AckResult ar;
    CHECK_OK(sr->Ack(id, p.token, &ar));
  }
  SubProgress pe, pl2;
  CHECK_OK(sr->GetSubscription("EARLY", &pe));
  CHECK_OK(sr->GetSubscription("LATE", &pl2));
  CHECK(pe.ack_count != pl2.ack_count);  // 页空间不同 -> 序号不同
  CHECK(pe.caught_up && pl2.caught_up);

  // 自动生成 ID 的订阅 + 列表。
  std::string auto_id;
  CHECK_OK(sr->CreateSubscription(16, &auto_id));
  CHECK(auto_id.rfind("sub-", 0) == 0);
  std::vector<SubProgress> all;
  CHECK_OK(sr->ListSubscriptions(&all));
  CHECK(all.size() >= 3);

  sr.reset();
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 5. 历史回收水位 + 慢订阅保留 + 全量页回收
// ---------------------------------------------------------------------------

void TestSyncReclaimRetention() {
  std::printf("[S5] ReclaimRetention (fast caught, slow paused pins history)\n");
  const std::string dir = TempDir();
  Registry::Options opts;
  opts.sync_writes = false;
  auto sr = OpenSyncOrDie(dir, opts);

  std::string f, s;
  CHECK_OK(sr->CreateSubscription("FAST", 8, &f));
  CHECK_OK(sr->CreateSubscription("SLOW", 8, &s));

  const int N = 40;
  for (int i = 1; i <= N; ++i) {
    CHECK_OK(sr->Put("k" + Pad(i % 20, 3), "val-" + std::to_string(i)));
  }

  // FAST 完整追上并确认全部（marker + 40 提交）。
  std::atomic<int> errs{0};
  uint64_t fn = DrainToIdle(sr.get(), "FAST", nullptr, nullptr, &errs);
  CHECK(errs.load() == 0);
  CHECK(fn == 41);  // marker + 40 inc

  // SLOW 只确认 marker + 前 10 条增量，然后暂停在 seq11 之前。
  SyncPage sm;
  CHECK_OK(sr->ReadPage("SLOW", &sm));
  CHECK(sm.kind == SyncPage::kFullEnd);
  CHECK_OK(sr->Ack("SLOW", sm.token));
  for (uint64_t seq = 1; seq <= 10; ++seq) {
    SyncPage p;
    CHECK_OK(sr->ReadPage("SLOW", &p));
    CHECK(p.commit_seq == seq);
    CHECK_OK(sr->Ack("SLOW", p.token));
  }
  SubProgress sp;
  CHECK_OK(sr->GetSubscription("SLOW", &sp));
  CHECK(sp.ack_count == 11);

  // 回收：全局水位 = min(FAST 40, SLOW 10) = 10。
  uint64_t dc = 0, dp = 0;
  CHECK_OK(sr->ReclaimHistory(&dc, &dp));
  CHECK(dc == 10);
  CHECK(dp == 0);
  CHECK(!RawKeyExists(sr.get(), CommitKeyOf(10)));
  CHECK(RawKeyExists(sr.get(), CommitKeyOf(11)));
  CHECK(RawKeyExists(sr.get(), CommitKeyOf(40)));

  // 暂停期间目录可正常统计（保留正确性由上面 C11/C40 仍存在与后续完整
  // 重放证明；大负载下的占用下界在预算用例 S9 中量化断言）。
  int64_t occ = DirAllocatedBytes(dir);
  CHECK(occ >= 0);

  // SLOW 随后完整读取 11..40，内容/序号连续。
  uint64_t got = 0;
  for (uint64_t expect = 11; expect <= 40; ++expect) {
    SyncPage p;
    CHECK_OK(sr->ReadPage("SLOW", &p));
    CHECK(p.kind == SyncPage::kIncremental);
    CHECK(p.commit_seq == expect);
    CHECK(p.changes.size() == 1);
    const int key_idx = static_cast<int>(expect % 20);
    CHECK(p.changes[0].key == "k" + Pad(key_idx, 3));
    CHECK(p.changes[0].value == "val-" + std::to_string(expect));
    AckResult ar;
    CHECK_OK(sr->Ack("SLOW", p.token, &ar));
    ++got;
  }
  CHECK(got == 30);
  SyncPage idle;
  CHECK_OK(sr->ReadPage("SLOW", &idle));
  CHECK(idle.kind == SyncPage::kIdle);

  // 再次回收：两个活跃订阅都已追上 -> 11..40 删除（30 条）。
  CHECK_OK(sr->ReclaimHistory(&dc, &dp));
  CHECK(dc == 30);
  CHECK(!RawKeyExists(sr.get(), CommitKeyOf(40)));
  sr->CompactAll();

  // 旧历史清理后，新订阅 + 新写入不受影响。
  std::string after;
  CHECK_OK(sr->CreateSubscription("AFTER", 4, &after));
  std::vector<SyncPage> after_pages;
  uint64_t an = DrainToIdle(sr.get(), "AFTER", nullptr, &after_pages);
  CHECK(an >= 1);  // 全量页 + marker
  SubProgress ap;
  CHECK_OK(sr->GetSubscription("AFTER", &ap));
  CHECK(ap.full_records == 20);  // 20 个固定键的最新值
  CHECK_OK(sr->Put("k-new", "post-gc"));  // seq41
  SyncPage np;
  CHECK_OK(sr->ReadPage("AFTER", &np));
  CHECK(np.kind == SyncPage::kIncremental && np.commit_seq == 41);
  CHECK(np.changes[0].key == "k-new");
  CHECK_OK(sr->Ack("AFTER", np.token));

  sr.reset();
  Rmtree(dir);

  // ---- 全量物化页的分阶段回收 ----
  const std::string dir2 = TempDir();
  auto sr2 = OpenSyncOrDie(dir2);
  for (int i = 0; i < 7; ++i) CHECK_OK(sr2->Put("fp-k" + Pad(i, 2), "v"));
  std::string fpid;
  CHECK_OK(sr2->CreateSubscription("FP", 2, &fpid));  // P = ceil(7/2) = 4
  for (uint32_t no = 0; no < 2; ++no) {
    SyncPage p;
    CHECK_OK(sr2->ReadPage("FP", &p));
    CHECK(p.kind == SyncPage::kFull && p.ordinal == no);
    CHECK_OK(sr2->Ack("FP", p.token));
  }
  uint64_t dcp = 0, dpp = 0;
  CHECK_OK(sr2->ReclaimHistory(&dcp, &dpp));
  CHECK(dpp == 2);  // page0/1 已确认 -> 删除；page2/3 保留
  CHECK(!RawKeyExists(sr2.get(), FullPageKeyOf("FP", 0)));
  CHECK(!RawKeyExists(sr2.get(), FullPageKeyOf("FP", 1)));
  CHECK(RawKeyExists(sr2.get(), FullPageKeyOf("FP", 2)));
  CHECK(RawKeyExists(sr2.get(), FullPageKeyOf("FP", 3)));
  // 未确认的 page2 仍可重读且内容正确。
  SyncPage p2;
  CHECK_OK(sr2->ReadPage("FP", &p2));
  CHECK(p2.ordinal == 2 && p2.changes.size() == 2);
  // 全部读完并结束 -> 回收删除剩余 F 页。
  CHECK(DrainToIdle(sr2.get(), "FP") >= 3);  // page2,page3,marker
  CHECK_OK(sr2->EndSubscription("FP"));
  CHECK_OK(sr2->ReclaimHistory(&dcp, &dpp));
  CHECK(dpp == 2);  // page2/3（marker 不是 F 键）
  CHECK(!RawKeyExists(sr2.get(), FullPageKeyOf("FP", 2)));
  CHECK(!RawKeyExists(sr2.get(), FullPageKeyOf("FP", 3)));
  sr2->CompactAll();
  sr2.reset();
  Rmtree(dir2);
}

// ---------------------------------------------------------------------------
// 6. 重开续传 + WAL 尾部撕裂
// ---------------------------------------------------------------------------

void TestSyncCrashResumeAndWALTail() {
  std::printf("[S6] CrashResumeAndWALTail\n");
  const std::string dir = TempDir();
  {
    auto sr = OpenSyncOrDie(dir);
    for (int i = 0; i < 6; ++i) {
      CHECK_OK(sr->Put("c" + Pad(i, 1), "cv" + std::to_string(i)));
    }
    std::string id;
    CHECK_OK(sr->CreateSubscription("CR", 2, &id));
    SyncPage p0;
    CHECK_OK(sr->ReadPage("CR", &p0));
    CHECK(p0.ordinal == 0);
    CHECK_OK(sr->Ack("CR", p0.token));  // 只确认第一页即“崩溃”
  }

  // 重开续传全量阶段。
  auto sr = OpenSyncOrDie(dir);
  std::unique_ptr<Subscription> sub;
  CHECK_OK(sr->OpenSubscription("CR", &sub));
  SubProgress prog;
  CHECK_OK(sub->Progress(&prog));
  CHECK(prog.ack_count == 1 && prog.full_pages == 3);
  SyncPage p1;
  CHECK_OK(sub->ReadPage(&p1));
  CHECK(p1.ordinal == 1 && p1.changes.size() == 2);
  CHECK_OK(sub->Ack(p1.token));
  SyncPage p2;
  CHECK_OK(sub->ReadPage(&p2));
  CHECK(p2.ordinal == 2 && p2.changes.size() == 2);
  CHECK_OK(sub->Ack(p2.token));
  SyncPage pm;
  CHECK_OK(sub->ReadPage(&pm));
  CHECK(pm.kind == SyncPage::kFullEnd);
  CHECK_OK(sub->Ack(pm.token));

  CHECK_OK(sr->Put("p1", "x1"));  // seq7
  CHECK_OK(sr->Put("p2", "x2"));  // seq8
  CHECK_OK(sr->Put("p3", "x3"));  // seq9
  SyncPage i7;
  CHECK_OK(sub->ReadPage(&i7));
  CHECK(i7.commit_seq == 7);
  CHECK_OK(sub->Ack(i7.token));
  sub.reset();
  sr.reset();  // 进程退出（模拟源进程重启）

  sr = OpenSyncOrDie(dir);
  CHECK_OK(sr->OpenSubscription("CR", &sub));
  SyncPage i8;
  CHECK_OK(sub->ReadPage(&i8));
  CHECK(i8.commit_seq == 8 && i8.changes[0].value == "x2");
  CHECK_OK(sub->Ack(i8.token));
  SyncPage i9;
  CHECK_OK(sub->ReadPage(&i9));
  CHECK(i9.commit_seq == 9);
  // 不 Ack i9 直接关闭 -> 再开必须重放 i9。
  sub.reset();
  sr.reset();

  sr = OpenSyncOrDie(dir);
  CHECK_OK(sr->OpenSubscription("CR", &sub));
  SyncPage i9b;
  CHECK_OK(sub->ReadPage(&i9b));
  CHECK(i9b.commit_seq == 9);
  CHECK(i9b.token == "v1:I:6:9");  // ordinal = P(3)+seq(9)-base(6) = 6
  CHECK(i9b.changes.size() == 1 && i9b.changes[0].value == "x3");
  CHECK_OK(sub->Ack(i9b.token));
  SyncPage idle;
  CHECK_OK(sub->ReadPage(&idle));
  CHECK(idle.kind == SyncPage::kIdle);
  sub.reset();

  // WAL 尾部追加垃圾 + 伪造残缺记录头，重开必须成功且状态一致。
  const std::string log = FindWalLog(dir);
  CHECK(!log.empty());
  if (!log.empty()) {
    FILE* f = std::fopen(log.c_str(), "ab");
    CHECK(f != nullptr);
    const char garbage[] = "\xff\xfe\x00\x01sync-garbage-tail";
    std::fwrite(garbage, 1, sizeof(garbage) - 1, f);
    unsigned char hdr[7] = {0, 0, 0, 0, 0xff, 0x0f, 0x01};
    std::fwrite(hdr, 1, sizeof(hdr), f);
    std::fwrite("partial-payload", 1, 15, f);
    std::fclose(f);
  }
  sr.reset();
  sr = OpenSyncOrDie(dir);  // 撕裂尾部被 LevelDB 丢弃
  uint64_t head = 0;
  CHECK_OK(sr->JournalHead(&head));
  CHECK(head == 9);  // 9 次已确认提交都在
  std::string v;
  CHECK_OK(sr->registry()->Get("p3", &v));
  CHECK(v == "x3");
  // 撕裂后继续写入：序号从 10 继续，订阅可正常交付。
  CHECK_OK(sr->Put("after-torn", "ok"));
  CHECK_OK(sr->JournalHead(&head));
  CHECK(head == 10);
  CHECK_OK(sr->OpenSubscription("CR", &sub));
  SyncPage next;
  CHECK_OK(sub->ReadPage(&next));
  CHECK(next.kind == SyncPage::kIncremental && next.commit_seq == 10);
  CHECK(next.changes[0].key == "after-torn");
  CHECK_OK(sub->Ack(next.token));
  sub.reset();
  sr.reset();
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 7. 多提交者 + 多订阅者 + 并发 compaction
// ---------------------------------------------------------------------------

void TestSyncConcurrent() {
  std::printf("[S7] Concurrent (4 writers + 3 subscribers + compaction)\n");
  const std::string dir = TempDir();
  Registry::Options opts;
  opts.sync_writes = false;
  opts.write_buffer_size = 256 * 1024;
  opts.max_open_files = 256;
  auto sr = OpenSyncOrDie(dir, opts);

  constexpr int T = 4, N = 200;
  constexpr uint64_t TOTAL = static_cast<uint64_t>(T) * N;
  for (int s = 0; s < 3; ++s) {
    std::string id;
    CHECK_OK(sr->CreateSubscription("CONC" + std::to_string(s), 64, &id));
  }

  std::atomic<int> writer_errors{0};
  std::vector<std::thread> writers;
  for (int t = 0; t < T; ++t) {
    writers.emplace_back([&, t]() {
      for (int i = 0; i < N; ++i) {
        const std::string k = "w" + std::to_string(t) + "-" + Pad(i, 4);
        const std::string val = "v-" + std::to_string(t) + "-" + Pad(i, 4) +
                                std::string(128, 'x');
        if (!sr->Put(k, val).ok()) writer_errors.fetch_add(1);
      }
    });
  }

  struct ConsumerResult {
    int errors = 0;
    uint64_t inc = 0;
    uint64_t last_seq = 0;
    std::map<std::string, std::string> view;
  };
  std::vector<ConsumerResult> results(3);
  std::vector<std::thread> consumers;
  std::atomic<bool> writers_done{false};
  for (int s = 0; s < 3; ++s) {
    consumers.emplace_back([&, s]() {
      const std::string id = "CONC" + std::to_string(s);
      uint64_t expect_seq = 1;
      while (true) {
        SyncPage p;
        Status st = sr->ReadPage(id, &p);
        if (!st.ok()) {
          results[s].errors++;
          return;
        }
        if (p.kind == SyncPage::kIdle) {
          if (writers_done.load(std::memory_order_acquire)) break;
          std::this_thread::yield();
          continue;
        }
        if (p.kind == SyncPage::kIncremental) {
          results[s].inc++;
          if (p.commit_seq != expect_seq) results[s].errors++;
          expect_seq++;
          if (p.changes.size() != 1) {
            results[s].errors++;
          } else {
            const SyncChange& c = p.changes[0];
            if (c.op == SyncChange::kPut) results[s].view[c.key] = c.value;
            else results[s].view.erase(c.key);
          }
          results[s].last_seq = p.commit_seq;
        } else if (p.kind == SyncPage::kFull) {
          for (const SyncChange& c : p.changes)
            results[s].view[c.key] = c.value;
        }
        AckResult ar;
        if (!sr->Ack(id, p.token, &ar).ok()) {
          results[s].errors++;
          return;
        }
      }
    });
  }

  // 并发维护压实（与写入/读取并行）。
  std::thread compactor([&]() {
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    sr->CompactAll();
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    sr->CompactAll();
  });

  for (auto& th : writers) th.join();
  writer_errors.load();  // 完成
  writers_done.store(true, std::memory_order_release);
  compactor.join();
  for (auto& th : consumers) th.join();

  CHECK(writer_errors.load() == 0);
  for (int s = 0; s < 3; ++s) {
    CHECK(results[s].errors == 0);
    CHECK(results[s].inc == TOTAL);
    CHECK(results[s].last_seq == TOTAL);
    CHECK(static_cast<uint64_t>(results[s].view.size()) == TOTAL);
  }

  // 消费者视图与源库当前状态逐键一致。
  std::vector<std::string> src_keys;
  CHECK_OK(sr->registry()->ListKeys(&src_keys));
  CHECK(src_keys.size() == TOTAL);  // 仅并发写线程的键（无批次）
  for (const std::string& k : src_keys) {
    std::string want;
    CHECK_OK(sr->registry()->Get(k, &want));
    for (int s = 0; s < 3; ++s) {
      auto it = results[s].view.find(k);
      CHECK(it != results[s].view.end());
      if (it != results[s].view.end()) CHECK(it->second == want);
    }
  }

  sr.reset();
  Rmtree(dir);
}

// ---------------------------------------------------------------------------
// 8. SyncReplicator 跨重开幂等收敛
// ---------------------------------------------------------------------------

void TestSyncReplicator() {
  std::printf("[S8] SyncReplicator (apply+ack, restart source & target)\n");
  const std::string root = TempDir();
  const std::string src = root + "/src";
  const std::string dst = root + "/dst";
  Registry::Options ropts;
  ropts.sync_writes = false;
  auto sr = OpenSyncOrDie(src, ropts);
  for (int i = 0; i < 7; ++i) {
    CHECK_OK(sr->Put("rep-k" + Pad(i, 2), "rep-val-" + Pad(i, 2) +
                                            std::string(64, 'z')));
  }
  std::string id;
  CHECK_OK(sr->CreateSubscription("REP", 2, &id));

  {
    auto target = OpenRegOrDie(dst, ropts);
    SyncReplicator rep(sr.get(), id, target.get());
    uint64_t n = 0;
    // 只处理 2 页（page0、page1）后停止，模拟中途故障/暂停。
    CHECK_OK(rep.RunUntilIdle(&n, 2));
    CHECK(n == 2);
  }  // target 关闭（模拟下游进程退出）

  // 源端也重开。
  sr.reset();
  sr = OpenSyncOrDie(src, ropts);
  {
    auto target = OpenRegOrDie(dst, ropts);  // 下游重开，已有前两页数据
    SyncReplicator rep(sr.get(), id, target.get());
    uint64_t n = 0;
    CHECK_OK(rep.RunUntilIdle(&n));  // 剩余 page2/3 + marker
    CHECK(n == 3);
    // 再跑一次：已追上，0 页。
    uint64_t n2 = 999;
    CHECK_OK(rep.RunUntilIdle(&n2));
    CHECK(n2 == 0);
    // 副本与源逐键一致。
    std::vector<std::string> keys;
    CHECK_OK(target->ListKeys(&keys));
    CHECK(keys.size() == 7);
    for (int i = 0; i < 7; ++i) {
      const std::string k = "rep-k" + Pad(i, 2);
      std::string sv, dv;
      CHECK_OK(sr->registry()->Get(k, &sv));
      CHECK_OK(target->Get(k, &dv));
      CHECK(sv == dv);
    }
  }
  Rmtree(root);
}

// ---------------------------------------------------------------------------
// 9. 64 MiB 有界历史回收预算（1000 键 × 100 轮 × 4KiB 随机值，一快一慢）
// ---------------------------------------------------------------------------

void TestSyncBudget64MiB() {
  std::printf("[S9] Budget64MiB (1000 keys x100 rounds x4KiB random; "
              "fast+slow; final <=64MiB)\n");
  const std::string root = TempDir();
  const std::string src = root + "/src";
  const std::string fast_dst = root + "/fast-dst";
  const std::string slow_dst = root + "/slow-dst";

  Registry::Options opts;
  opts.sync_writes = false;  // 本用例验证空间边界；持久性由 S6/Python 覆盖
  auto sr = OpenSyncOrDie(src, opts);
  Registry::Options dopts;
  dopts.sync_writes = false;
  auto fast_target = OpenRegOrDie(fast_dst, dopts);
  auto slow_target = OpenRegOrDie(slow_dst, dopts);

  constexpr int K = 1000;
  constexpr int ROUNDS = 100;
  constexpr int VSIZE = 4096;
  constexpr uint64_t TOTAL = static_cast<uint64_t>(K) * ROUNDS;  // 100000

  auto KeyOf = [](int i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "key-%04d", i);
    return std::string(buf);
  };

  struct Expected {
    uint32_t key_idx;
    uint64_t hash;
  };
  std::vector<Expected> expected(TOTAL + 1);

  std::mt19937_64 rng(0x5EED1234CAFEULL);
  std::string value(VSIZE, '\0');
  auto fill_random = [&]() {
    for (int off = 0; off < VSIZE; off += 8) {
      const uint64_t r = rng();
      const int n = std::min(8, VSIZE - off);
      std::memcpy(&value[off], &r, static_cast<std::size_t>(n));
    }
  };

  std::string fast_id, slow_id;
  CHECK_OK(sr->CreateSubscription("BUDGET-FAST", 256, &fast_id));
  CHECK_OK(sr->CreateSubscription("BUDGET-SLOW", 256, &slow_id));
  // 两个订阅都在空库创建：base=0、P=0，序号空间即提交序号。

  std::atomic<int> fast_errors{0};
  std::atomic<uint64_t> fast_inc{0};
  std::thread fast_thread([&]() {
    uint64_t seen = 0;
    while (seen < TOTAL) {
      SyncPage p;
      Status s = sr->ReadPage(fast_id, &p);
      if (!s.ok()) {
        fast_errors.fetch_add(1);
        return;
      }
      if (p.kind == SyncPage::kIdle) {
        std::this_thread::yield();
        continue;
      }
      if (p.kind == SyncPage::kIncremental) {
        if (p.commit_seq != seen + 1 || p.changes.size() != 1) {
          fast_errors.fetch_add(1);
          return;
        }
        const SyncChange& c = p.changes[0];
        const uint64_t seq = p.commit_seq;
        if (c.key != KeyOf(expected[seq].key_idx) ||
            Fnv64(c.value) != expected[seq].hash ||
            c.value.size() != VSIZE) {
          fast_errors.fetch_add(1);
          return;
        }
        if (!fast_target->Put(c.key, c.value).ok()) {
          fast_errors.fetch_add(1);
          return;
        }
        ++seen;
        fast_inc.store(seen, std::memory_order_relaxed);
      } else if (p.kind == SyncPage::kFull) {
        for (const SyncChange& c : p.changes) {
          if (!fast_target->Put(c.key, c.value).ok()) {
            fast_errors.fetch_add(1);
            return;
          }
        }
      }
      AckResult ar;
      if (!sr->Ack(fast_id, p.token, &ar).ok()) {
        fast_errors.fetch_add(1);
        return;
      }
    }
  });

  // 源端负载：100 轮，每轮固定 1000 键各写一次独立随机 4KiB 值。
  uint64_t seq = 0;
  for (int r = 0; r < ROUNDS; ++r) {
    for (int i = 0; i < K; ++i) {
      fill_random();
      ++seq;
      expected[seq] = {static_cast<uint32_t>(i), Fnv64(value)};
      Status s = sr->Put(KeyOf(i), value);
      if (!s.ok()) {
        std::fprintf(stderr, "budget put failed at seq=%llu: %s\n",
                     static_cast<unsigned long long>(seq),
                     s.ToString().c_str());
        ++g_failures;
      }
    }
  }
  CHECK(seq == TOTAL);
  fast_thread.join();
  CHECK(fast_errors.load() == 0);
  CHECK(fast_inc.load() == TOTAL);

  // 慢订阅：只消费到第 1500 条提交（约 1.5 轮）后暂停。
  {
    SyncPage m;
    CHECK_OK(sr->ReadPage(slow_id, &m));
    CHECK(m.kind == SyncPage::kFullEnd);
    CHECK_OK(sr->Ack(slow_id, m.token));
    for (uint64_t s = 1; s <= 1500; ++s) {
      SyncPage p;
      CHECK_OK(sr->ReadPage(slow_id, &p));
      CHECK(p.kind == SyncPage::kIncremental);
      CHECK(p.commit_seq == s);
      const SyncChange& c = p.changes[0];
      CHECK(c.key == KeyOf(expected[s].key_idx));
      CHECK(Fnv64(c.value) == expected[s].hash);
      CHECK_OK(slow_target->Put(c.key, c.value));
      CHECK_OK(sr->Ack(slow_id, p.token));
    }
  }

  // 快订阅已追上；此时回收只能删慢订阅已确认的 1..1500。
  uint64_t dc = 0, dp = 0;
  CHECK_OK(sr->ReclaimHistory(&dc, &dp));
  CHECK(dc == 1500);
  CHECK(dp == 0);
  CHECK(!RawKeyExists(sr.get(), CommitKeyOf(1500)));
  CHECK(RawKeyExists(sr.get(), CommitKeyOf(1501)));
  CHECK(RawKeyExists(sr.get(), CommitKeyOf(TOTAL)));

  // 慢订阅下一页（1501）重读校验，但故意不确认。
  SyncPage slow_next;
  CHECK_OK(sr->ReadPage(slow_id, &slow_next));
  CHECK(slow_next.kind == SyncPage::kIncremental);
  CHECK(slow_next.commit_seq == 1501);
  CHECK(Fnv64(slow_next.changes[0].value) == expected[1501].hash);

  // 暂停保留期间源库占用必须远超 64 MiB：不能靠提前删历史达标。
  const int64_t occ_paused = DirAllocatedBytes(src);
  std::printf("    occupancy while slow paused: %.1f MiB\n",
              occ_paused / 1048576.0);
  CHECK(occ_paused > 64LL * 1024 * 1024);

  // 慢订阅追上剩余全部提交（1501..100000），逐条哈希校验并应用到副本。
  uint64_t slow_seen = 0;
  while (true) {
    SyncPage p;
    CHECK_OK(sr->ReadPage(slow_id, &p));
    if (p.kind == SyncPage::kIdle) break;
    if (p.kind == SyncPage::kIncremental) {
      const uint64_t s = p.commit_seq;
      CHECK(s >= 1501 && s <= TOTAL);
      CHECK(p.changes.size() == 1);
      const SyncChange& c = p.changes[0];
      CHECK(c.key == KeyOf(expected[s].key_idx));
      CHECK(Fnv64(c.value) == expected[s].hash);
      CHECK(c.value.size() == VSIZE);
      CHECK_OK(slow_target->Put(c.key, c.value));
      ++slow_seen;
    } else if (p.kind == SyncPage::kFull) {
      for (const SyncChange& c : p.changes) CHECK_OK(slow_target->Put(c.key, c.value));
    }
    AckResult ar;
    CHECK_OK(sr->Ack(slow_id, p.token, &ar));
  }
  CHECK(slow_seen == TOTAL - 1500);  // 98500（含未确认的 1501 重放）

  // 两个下游副本与源目录最终状态逐键逐值一致。
  for (int i = 0; i < K; ++i) {
    const std::string k = KeyOf(i);
    std::string sv, fv, slv;
    CHECK_OK(sr->registry()->Get(k, &sv));
    CHECK_OK(fast_target->Get(k, &fv));
    CHECK_OK(slow_target->Get(k, &slv));
    CHECK(sv.size() == VSIZE);
    CHECK(fv == sv);
    CHECK(slv == sv);
    // 最新值正是第 100 轮（seq 99001+i）写入的随机值。
    CHECK(Fnv64(sv) == expected[99001ULL + static_cast<uint64_t>(i)].hash);
  }

  // 全部追上：结束两个订阅；释放普通读快照；关闭并删除下游副本目录。
  CHECK_OK(sr->EndSubscription(fast_id));
  CHECK_OK(sr->EndSubscription(slow_id));
  {
    std::unique_ptr<ReadSnapshot> snap;
    CHECK_OK(sr->registry()->NewSnapshot(&snap));
    std::string tmp;
    CHECK_OK(sr->registry()->Get(KeyOf(0), &tmp, snap.get()));
    CHECK(tmp.size() == VSIZE);
    snap.reset();  // 释放普通读快照后才能彻底压实旧版本
  }
  fast_target.reset();
  slow_target.reset();
  Rmtree(fast_dst);
  Rmtree(slow_dst);

  // 回收全部同步历史并完成维护压实（两轮，确保级联压实与墓碑清除）。
  uint64_t dc2 = 0, dp2 = 0;
  CHECK_OK(sr->ReclaimHistory(&dc2, &dp2));
  CHECK(dc2 == TOTAL - 1500);  // 第一次已删 1..1500
  CHECK(dp2 == 0);
  sr->CompactAll();
  sr->CompactAll();

  // 重开源库再压实一次，模拟维护后重启并让 WAL/清单稳定。
  sr.reset();
  sr = OpenSyncOrDie(src, opts);
  sr->CompactAll();

  const int64_t occ_final = DirAllocatedBytes(src);
  std::printf("    final source sync-library occupancy: %.2f MiB "
              "(limit 64 MiB)\n",
              occ_final / 1048576.0);
  CHECK(occ_final >= 0);
  CHECK(occ_final <= 64LL * 1024 * 1024);

  // C 提交记录应已全部清除；J 高水位保留。
  uint64_t head = 0;
  CHECK_OK(sr->JournalHead(&head));
  CHECK(head == TOTAL);
  {
    std::string v;
    CHECK(sr->raw_db()->Get(leveldb::ReadOptions(), CommitKeyOf(1), &v)
              .IsNotFound());
    CHECK(sr->raw_db()->Get(leveldb::ReadOptions(), CommitKeyOf(TOTAL), &v)
              .IsNotFound());
  }

  // 旧历史清理后：新订阅全量交付当前 1000 键的最新值，新写入从 seq100001
  // 增量交付，证明继续写入与新订阅不受旧历史影响。
  std::string new_id;
  CHECK_OK(sr->CreateSubscription("BUDGET-NEW", 128, &new_id));
  SubProgress np;
  CHECK_OK(sr->GetSubscription(new_id, &np));
  CHECK(np.full_records == K);
  uint64_t full_keys_seen = 0;
  std::vector<char> key_idx_seen(K, 0);
  while (true) {
    SyncPage p;
    CHECK_OK(sr->ReadPage(new_id, &p));
    if (p.kind == SyncPage::kFullEnd) {
      CHECK_OK(sr->Ack(new_id, p.token));
      break;
    }
    CHECK(p.kind == SyncPage::kFull);
    for (const SyncChange& c : p.changes) {
      CHECK(c.value.size() == VSIZE);
      // 反查键序号并校验其为第 100 轮值。
      int idx = -1;
      if (c.key.rfind("key-", 0) == 0) idx = std::atoi(c.key.c_str() + 4);
      CHECK(idx >= 0 && idx < K);
      if (idx >= 0 && idx < K) {
        CHECK(!key_idx_seen[idx]);
        key_idx_seen[idx] = 1;
        CHECK(Fnv64(c.value) ==
              expected[99001ULL + static_cast<uint64_t>(idx)].hash);
        ++full_keys_seen;
      }
    }
    CHECK_OK(sr->Ack(new_id, p.token));
  }
  CHECK(full_keys_seen == K);
  for (int i = 0; i < K; ++i) CHECK(key_idx_seen[i]);

  CHECK_OK(sr->Put(KeyOf(0), "after-budget-history-gc"));  // seq TOTAL+1
  SyncPage inc;
  CHECK_OK(sr->ReadPage(new_id, &inc));
  CHECK(inc.kind == SyncPage::kIncremental);
  CHECK(inc.commit_seq == TOTAL + 1);
  CHECK(inc.changes.size() == 1);
  CHECK(inc.changes[0].key == KeyOf(0));
  CHECK(inc.changes[0].value == "after-budget-history-gc");
  CHECK_OK(sr->Ack(new_id, inc.token));
  SyncPage idle;
  CHECK_OK(sr->ReadPage(new_id, &idle));
  CHECK(idle.kind == SyncPage::kIdle);

  sr.reset();
  Rmtree(root);
}

}  // namespace

int main() {
  std::printf("dirreg_sync_test starting (LevelDB %d.%d)\n",
              leveldb::kMajorVersion, leveldb::kMinorVersion);

  TestSyncFullPagination();
  TestSyncIncrementalSemantics();
  TestSyncAckProtocol();
  TestSyncIndependentSubs();
  TestSyncReclaimRetention();
  TestSyncCrashResumeAndWALTail();
  TestSyncConcurrent();
  TestSyncReplicator();
  TestSyncBudget64MiB();

  std::printf("\n==== dirreg_sync_test: %d checks, %d failures ====\n",
              g_checks, g_failures);
  if (g_failures != 0) {
    std::printf("RESULT: FAIL\n");
    return 1;
  }
  std::printf("RESULT: PASS\n");
  return 0;
}
