// dirreg_reconcile_helper.cc —— 区间对账条件提交的跨进程/崩溃 E2E 辅助程序。
//
// 子命令（参数约定与 dirreg_cli 一致：db 路径在前）：
//   <db> begin <token-file> <begin-key> <end-key>
//       打开库并取得区间 [begin,end) 的对账凭据；token 为二进制不透明字节，
//       原样写入 token-file（调用方自行持久化，可跨进程重开使用）。
//       输出 BEGIN_OK base=<revision>
//   <db> commit <token-file> <spec-file>
//       读取 token 与 TSV 规格（"PUT\t<key>\t<value>" / "DEL\t<key>"），
//       执行 CommitReconciliation。
//         成功               -> COMMIT_OK，退出码 0
//         对账冲突           -> RECONCILE_CONFLICT，退出码 3
//         其他错误           -> ERROR: ...，退出码 1
//       设置环境变量 DIRREG_CRASH_AFTER_RECONCILE_COMMIT=1 时，库会在更正
//       事务提交后、应答前 _exit(137)（确定性模拟应答丢失）。
//   <db> expect-get <key> <value>
//       校验键存在且值逐字节相等，输出 VERIFY_OK / VERIFY_FAIL。
//   <db> expect-absent <key>
//       校验键不存在。
//
// 本程序刻意每次调用都重新打开库，以模拟“调用方保留 token 与读到的结果、
// 重开库后直接提交”的真实跨进程流程（LevelDB 同一时刻只允许一个进程打开）。

#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

#include "dir_registry.h"

using dirreg::Change;
using dirreg::IsReconciliationConflict;
using dirreg::ReconcileRange;
using dirreg::ReconciliationTicket;
using dirreg::Registry;

namespace {

int Fail(const leveldb::Status& s) {
  std::fprintf(stderr, "ERROR: %s\n", s.ToString().c_str());
  return 1;
}

bool ReadFileAll(const std::string& path, std::string* out) {
  std::ifstream in(path, std::ios::binary);
  if (!in) return false;
  in.seekg(0, std::ios::end);
  const std::streamoff n = in.tellg();
  if (n < 0) return false;
  in.seekg(0, std::ios::beg);
  out->resize(static_cast<std::size_t>(n));
  if (n > 0) in.read(&(*out)[0], n);
  return static_cast<bool>(in);
}

bool WriteFileAll(const std::string& path, const std::string& data) {
  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  if (!out) return false;
  if (!data.empty()) out.write(data.data(), static_cast<std::streamsize>(data.size()));
  return static_cast<bool>(out);
}

bool LoadSpec(const std::string& path, std::vector<Change>* changes) {
  std::ifstream in(path, std::ios::binary);
  if (!in) {
    std::fprintf(stderr, "ERROR: cannot open spec file: %s\n", path.c_str());
    return false;
  }
  std::string line;
  while (std::getline(in, line)) {
    if (!line.empty() && line.back() == '\r') line.pop_back();
    if (line.empty()) continue;
    const std::size_t t1 = line.find('\t');
    if (t1 == std::string::npos) {
      std::fprintf(stderr, "ERROR: bad spec line (no tab): %s\n", line.c_str());
      return false;
    }
    const std::string op = line.substr(0, t1);
    if (op == "DEL") {
      changes->push_back(Change::Delete(line.substr(t1 + 1)));
    } else if (op == "PUT") {
      const std::size_t t2 = line.find('\t', t1 + 1);
      if (t2 == std::string::npos) {
        std::fprintf(stderr, "ERROR: bad PUT spec line: %s\n", line.c_str());
        return false;
      }
      changes->push_back(
          Change::Put(line.substr(t1 + 1, t2 - t1 - 1), line.substr(t2 + 1)));
    } else {
      std::fprintf(stderr, "ERROR: unknown op '%s'\n", op.c_str());
      return false;
    }
  }
  return true;
}

int CmdBegin(const std::string& db, const std::string& token_file,
             const std::string& begin, const std::string& end) {
  std::unique_ptr<Registry> reg;
  leveldb::Status s = Registry::Open(db, &reg);
  if (!s.ok()) return Fail(s);
  ReconciliationTicket ticket;
  s = reg->BeginReconciliation(ReconcileRange{begin, end}, &ticket);
  if (!s.ok()) return Fail(s);
  if (!WriteFileAll(token_file, ticket.token)) {
    std::fprintf(stderr, "ERROR: cannot write token file: %s\n",
                 token_file.c_str());
    return 1;
  }
  std::printf("BEGIN_OK base=%llu token_bytes=%zu\n",
              static_cast<unsigned long long>(ticket.base_revision),
              ticket.token.size());
  std::fflush(stdout);
  return 0;
}

int CmdCommit(const std::string& db, const std::string& token_file,
              const std::string& spec_file) {
  std::string token;
  if (!ReadFileAll(token_file, &token)) {
    std::fprintf(stderr, "ERROR: cannot read token file: %s\n",
                 token_file.c_str());
    return 1;
  }
  std::vector<Change> changes;
  if (!LoadSpec(spec_file, &changes)) return 2;

  std::unique_ptr<Registry> reg;
  leveldb::Status s = Registry::Open(db, &reg);
  if (!s.ok()) return Fail(s);
  s = reg->CommitReconciliation(token, changes);
  if (s.ok()) {
    std::printf("COMMIT_OK changes=%zu\n", changes.size());
    std::fflush(stdout);
    return 0;
  }
  if (IsReconciliationConflict(s)) {
    std::printf("RECONCILE_CONFLICT\n");
    std::fflush(stdout);
    return 3;
  }
  return Fail(s);
}

int CmdExpectGet(const std::string& db, const std::string& key,
                 const std::string& want) {
  std::unique_ptr<Registry> reg;
  leveldb::Status s = Registry::Open(db, &reg);
  if (!s.ok()) return Fail(s);
  std::string got;
  s = reg->Get(key, &got);
  if (!s.ok()) {
    std::printf("VERIFY_FAIL get %s: %s\n", key.c_str(),
                s.ToString().c_str());
    return 1;
  }
  if (got != want) {
    std::printf("VERIFY_FAIL key=%s want_len=%zu got_len=%zu\n", key.c_str(),
                want.size(), got.size());
    return 1;
  }
  std::printf("VERIFY_OK\n");
  std::fflush(stdout);
  return 0;
}

int CmdExpectAbsent(const std::string& db, const std::string& key) {
  std::unique_ptr<Registry> reg;
  leveldb::Status s = Registry::Open(db, &reg);
  if (!s.ok()) return Fail(s);
  bool exists = true;
  s = reg->Exists(key, &exists);
  if (!s.ok()) return Fail(s);
  if (exists) {
    std::printf("VERIFY_FAIL key=%s expected absent\n", key.c_str());
    return 1;
  }
  std::printf("VERIFY_OK\n");
  std::fflush(stdout);
  return 0;
}

void Usage() {
  std::fprintf(stderr,
               "usage: dirreg_reconcile_helper <db-path> {begin|commit|"
               "expect-get|expect-absent} ...\n");
}

}  // namespace

int main(int argc, char** argv) {
  // 约定与 dirreg_cli 一致：helper <db-path> <command> [args...]
  if (argc < 3) {
    Usage();
    return 2;
  }
  const std::string db = argv[1];
  const std::string cmd = argv[2];
  // argv[0]=程序名, argv[1]=db, argv[2]=cmd，其后为子命令参数。
  if (cmd == "begin" && argc == 6) {
    return CmdBegin(db, argv[3], argv[4], argv[5]);
  }
  if (cmd == "commit" && argc == 5) {
    return CmdCommit(db, argv[3], argv[4]);
  }
  if (cmd == "expect-get" && argc == 5) {
    return CmdExpectGet(db, argv[3], argv[4]);
  }
  if (cmd == "expect-absent" && argc == 4) {
    return CmdExpectAbsent(db, argv[3]);
  }
  Usage();
  return 2;
}
