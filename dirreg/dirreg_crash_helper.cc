// dirreg_crash_helper.cc —— 崩溃/恢复端到端测试辅助程序。
//
// 子命令：
//   setup   <db> <batch-id> <n-keys> <value-size>
//       用一个 SEED 批次写入 n 个键的“前值”，再用目标批次 <batch-id>
//       对同样 n 个键写入等长的“批次值”。全部为 sync 持久提交。
//       输出 SETUP_OK n=.. vsize=..
//   rollback <db> <batch-id>
//       打开库并执行一次 RollbackBatch，打印 ROLLBACK_OK。
//       若设置环境变量 DIRREG_CRASH_AFTER_ROLLBACK_COMMIT=1，
//       库会在撤回事务提交后、应答前 _exit(137)（确定性模拟应答丢失）。
//   recover <db> <batch-id>
//       重新打开库并重送撤回（幂等），打印 RECOVER_OK restored=.. preserved=..
//   verify  <db> <batch-id> <n-keys> <value-size>
//       重新打开库，校验批次已撤回、结果为 restored=n/preserved=0，
//       且每个键的当前值逐字节等于 setup 写入的前值。
//       输出 VERIFY_OK 或 VERIFY_FAIL <原因>，失败时退出码 1。

#include <cstdio>
#include <cstdlib>
#include <string>
#include <vector>

#include "dir_registry.h"

using dirreg::Change;
using dirreg::Registry;
using dirreg::RollbackResult;

namespace {

std::string KeyOf(int i) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "k%06d", i);
  return std::string(buf);
}

std::string PrevValue(int i, int vsize) {
  std::string v = "prev-" + KeyOf(i) + "-";
  if (static_cast<int>(v.size()) < vsize) {
    v.append(static_cast<size_t>(vsize) - v.size(), 'p');
  }
  return v;
}

std::string BatchValue(int i, int vsize) {
  std::string v = "batch-" + KeyOf(i) + "-";
  if (static_cast<int>(v.size()) < vsize) {
    v.append(static_cast<size_t>(vsize) - v.size(), 'B');
  }
  return v;
}

int CmdSetup(const std::string& db, const std::string& batch_id, int n,
             int vsize) {
  std::unique_ptr<Registry> reg;
  leveldb::Status s = Registry::Open(db, &reg);
  if (!s.ok()) {
    std::fprintf(stderr, "open: %s\n", s.ToString().c_str());
    return 2;
  }
  std::vector<Change> seed, batch;
  seed.reserve(n);
  batch.reserve(n);
  for (int i = 0; i < n; ++i) {
    const std::string k = KeyOf(i);
    seed.push_back(Change::Put(k, PrevValue(i, vsize)));
    batch.push_back(Change::Put(k, BatchValue(i, vsize)));
  }
  s = reg->ImportBatch("SEED", seed);
  if (!s.ok()) {
    std::fprintf(stderr, "seed import: %s\n", s.ToString().c_str());
    return 2;
  }
  s = reg->ImportBatch(batch_id, batch);
  if (!s.ok()) {
    std::fprintf(stderr, "batch import: %s\n", s.ToString().c_str());
    return 2;
  }
  std::printf("SETUP_OK n=%d vsize=%d\n", n, vsize);
  std::fflush(stdout);
  return 0;
}

int CmdRollback(const std::string& db, const std::string& batch_id) {
  std::unique_ptr<Registry> reg;
  leveldb::Status s = Registry::Open(db, &reg);
  if (!s.ok()) {
    std::fprintf(stderr, "open: %s\n", s.ToString().c_str());
    return 2;
  }
  RollbackResult res;
  s = reg->RollbackBatch(batch_id, &res);
  if (!s.ok()) {
    std::fprintf(stderr, "rollback: %s\n", s.ToString().c_str());
    return 1;
  }
  std::printf("ROLLBACK_OK batch=%s restored=%zu preserved=%zu\n",
              batch_id.c_str(), res.restored.size(), res.preserved.size());
  std::fflush(stdout);
  return 0;
}

int CmdRecover(const std::string& db, const std::string& batch_id) {
  std::unique_ptr<Registry> reg;
  leveldb::Status s = Registry::Open(db, &reg);
  if (!s.ok()) {
    std::fprintf(stderr, "open: %s\n", s.ToString().c_str());
    return 2;
  }
  RollbackResult res;
  s = reg->RollbackBatch(batch_id, &res);
  if (!s.ok()) {
    std::fprintf(stderr, "recover rollback: %s\n", s.ToString().c_str());
    return 1;
  }
  std::printf("RECOVER_OK restored=%zu preserved=%zu\n", res.restored.size(),
              res.preserved.size());
  std::fflush(stdout);
  return 0;
}

int CmdVerify(const std::string& db, const std::string& batch_id, int n,
              int vsize) {
  std::unique_ptr<Registry> reg;
  leveldb::Status s = Registry::Open(db, &reg);
  if (!s.ok()) {
    std::printf("VERIFY_FAIL open: %s\n", s.ToString().c_str());
    return 1;
  }
  dirreg::BatchInfo info;
  s = reg->GetBatchInfo(batch_id, &info);
  if (!s.ok()) {
    std::printf("VERIFY_FAIL batch info: %s\n", s.ToString().c_str());
    return 1;
  }
  if (!info.rolled_back) {
    std::printf("VERIFY_FAIL batch not rolled back\n");
    return 1;
  }
  if (info.rollback.restored.size() != static_cast<std::size_t>(n) ||
      !info.rollback.preserved.empty()) {
    std::printf("VERIFY_FAIL result counts restored=%zu preserved=%zu expected=%d/0\n",
                info.rollback.restored.size(), info.rollback.preserved.size(), n);
    return 1;
  }
  for (int i = 0; i < n; ++i) {
    const std::string k = KeyOf(i);
    const std::string want = PrevValue(i, vsize);
    std::string got;
    s = reg->Get(k, &got);
    if (!s.ok()) {
      std::printf("VERIFY_FAIL get %s: %s\n", k.c_str(), s.ToString().c_str());
      return 1;
    }
    if (got != want) {
      std::printf("VERIFY_FAIL value mismatch at %s got_len=%zu want_len=%zu\n",
                  k.c_str(), got.size(), want.size());
      return 1;
    }
  }
  std::printf("VERIFY_OK n=%d vsize=%d\n", n, vsize);
  std::fflush(stdout);
  return 0;
}

void Usage() {
  std::fprintf(stderr,
               "usage: dirreg_crash_helper setup|rollback|recover|verify ...\n");
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 2) {
    Usage();
    return 2;
  }
  const std::string cmd = argv[1];
  if (cmd == "setup" && argc == 6) {
    return CmdSetup(argv[2], argv[3], std::atoi(argv[4]), std::atoi(argv[5]));
  }
  if (cmd == "rollback" && argc == 4) {
    return CmdRollback(argv[2], argv[3]);
  }
  if (cmd == "recover" && argc == 4) {
    return CmdRecover(argv[2], argv[3]);
  }
  if (cmd == "verify" && argc == 6) {
    return CmdVerify(argv[2], argv[3], std::atoi(argv[4]), std::atoi(argv[5]));
  }
  Usage();
  return 2;
}
