// dirreg_cli.cc —— 目录登记系统的命令行工具（也供黑盒/崩溃测试驱动）。
//
// 用法：
//   dirreg_cli <db-path> put      <key> <value>
//   dirreg_cli <db-path> get     <key>            # 值原样输出到 stdout（末尾换行）
//   dirreg_cli <db-path> exists   <key>            # 输出 1/0
//   dirreg_cli <db-path> delete  <key>
//   dirreg_cli <db-path> list
//   dirreg_cli <db-path> import  <batch-id> <spec-file>
//       spec-file 每行一条："PUT\t<key>\t<value>" 或 "DEL\t<key>"
//       （<value> 为第二个制表符之后的全部字节，可为空）
//   dirreg_cli <db-path> info    <batch-id>
//   dirreg_cli <db-path> rollback <batch-id>
//       输出：ROLLBACK_OK batch=.. restored=n preserved=m
//             RESTORED\t<key> / PRESERVED\t<key>
//   dirreg_cli <db-path> compact
//
// 唯一反查索引：
//   dirreg_cli <db-path> index-enable [--delay-us N] [--batch-keys N]
//       同步建立并等待生效；冲突时输出 INDEX_BUILD phase=failed 与
//       CONFLICT_B64 行，退出码 1。
//   dirreg_cli <db-path> index-start  [build-id]
//       仅持久化 building 作业并打印 INDEX_STARTED build=...（跨进程恢复用）
//   dirreg_cli <db-path> index-build  <build-id> [--delay-us N] [--batch-keys N]
//       同步执行/恢复指定作业；环境变量 DIRREG_CRASH_AFTER_INDEX_COMMIT=1
//       可在生效事务提交后、应答前 _exit(137)。
//   dirreg_cli <db-path> index-status
//   dirreg_cli <db-path> index-lookup    <value>
//   dirreg_cli <db-path> index-lookupb64 <value-base64>
//       成功输出 LOOKUP_OK key_b64=...；值不存在输出 LOOKUP_MISSING（rc=0）。
//
// 区间对账条件提交（凭据 token 以 base64 承载，二进制安全、可跨进程保存）：
//   dirreg_cli <db-path> reconcile-begin <token-file> <begin-key> <end-key>
//       取得区间 [begin,end) 的凭据并把 token（base64 单行）写入 token-file，
//       输出 RECONCILE_BEGIN base=<revision> token_b64=...
//   dirreg_cli <db-path> reconcile-commit <token-file> <spec-file>
//       spec 每行 "PUT\t<key>\t<value>" 或 "DEL\t<key>"，且键必须落在区间内。
//       成功输出 RECONCILE_COMMIT_OK；区间被改过输出 RECONCILE_CONFLICT(rc=3)。

#include <cstdio>
#include <cstdint>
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
using dirreg::RollbackResult;

namespace {

int Fail(const leveldb::Status& s) {
  std::fprintf(stderr, "ERROR: %s\n", s.ToString().c_str());
  return 1;
}

// ---- 标准 base64（仅用于二进制安全的 CLI 输出/参数） ----
std::string B64Encode(const std::string& in) {
  static const char tbl[] =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  std::string out;
  out.reserve(((in.size() + 2) / 3) * 4);
  std::size_t i = 0;
  while (i + 3 <= in.size()) {
    const unsigned char a = static_cast<unsigned char>(in[i++]);
    const unsigned char b = static_cast<unsigned char>(in[i++]);
    const unsigned char c = static_cast<unsigned char>(in[i++]);
    const std::uint32_t n =
        (static_cast<std::uint32_t>(a) << 16) |
        (static_cast<std::uint32_t>(b) << 8) | c;
    out.push_back(tbl[(n >> 18) & 63]);
    out.push_back(tbl[(n >> 12) & 63]);
    out.push_back(tbl[(n >> 6) & 63]);
    out.push_back(tbl[n & 63]);
  }
  const std::size_t rem = in.size() - i;
  if (rem == 1) {
    const unsigned char a = static_cast<unsigned char>(in[i]);
    const std::uint32_t n = static_cast<std::uint32_t>(a) << 16;
    out.push_back(tbl[(n >> 18) & 63]);
    out.push_back(tbl[(n >> 12) & 63]);
    out.push_back('=');
    out.push_back('=');
  } else if (rem == 2) {
    const unsigned char a = static_cast<unsigned char>(in[i]);
    const unsigned char b = static_cast<unsigned char>(in[i + 1]);
    const std::uint32_t n =
        (static_cast<std::uint32_t>(a) << 16) |
        (static_cast<std::uint32_t>(b) << 8);
    out.push_back(tbl[(n >> 18) & 63]);
    out.push_back(tbl[(n >> 12) & 63]);
    out.push_back(tbl[(n >> 6) & 63]);
    out.push_back('=');
  }
  return out;
}

int B64Val(char c) {
  if (c >= 'A' && c <= 'Z') return c - 'A';
  if (c >= 'a' && c <= 'z') return c - 'a' + 26;
  if (c >= '0' && c <= '9') return c - '0' + 52;
  if (c == '+') return 62;
  if (c == '/') return 63;
  return -1;
}

bool B64Decode(const std::string& in, std::string* out) {
  int buf = 0, bits = 0;
  for (char c : in) {
    if (c == '=') break;
    const int v = B64Val(c);
    if (v < 0) return false;
    buf = (buf << 6) | v;
    bits += 6;
    if (bits >= 8) {
      bits -= 8;
      out->push_back(static_cast<char>((buf >> bits) & 0xff));
    }
  }
  return true;
}

const char* IndexPhaseName(dirreg::UniqueIndexPhase phase) {
  switch (phase) {
    case dirreg::UniqueIndexPhase::kDisabled: return "disabled";
    case dirreg::UniqueIndexPhase::kBuilding: return "building";
    case dirreg::UniqueIndexPhase::kReady: return "ready";
    case dirreg::UniqueIndexPhase::kFailed: return "failed";
  }
  return "unknown";
}

void PrintIndexStatus(const dirreg::UniqueIndexStatus& st) {
  std::printf("INDEX_STATUS phase=%s build=%s scanned=%llu keys=%llu "
              "conflicts=%zu\n",
              IndexPhaseName(st.phase), st.build_id.c_str(),
              static_cast<unsigned long long>(st.scanned_keys),
              static_cast<unsigned long long>(st.key_count),
              st.conflicts.size());
  for (const dirreg::UniqueConflict& c : st.conflicts) {
    std::printf("CONFLICT_B64\t%s\t%s\t%s\n", B64Encode(c.value).c_str(),
                B64Encode(c.key_a).c_str(), B64Encode(c.key_b).c_str());
  }
  std::fflush(stdout);
}

void PrintIndexResult(const dirreg::UniqueBuildResult& r) {
  std::printf("INDEX_BUILD phase=%s build=%s keys=%llu conflicts=%zu\n",
              IndexPhaseName(r.phase), r.build_id.c_str(),
              static_cast<unsigned long long>(r.key_count),
              r.conflicts.size());
  for (const dirreg::UniqueConflict& c : r.conflicts) {
    std::printf("CONFLICT_B64\t%s\t%s\t%s\n", B64Encode(c.value).c_str(),
                B64Encode(c.key_a).c_str(), B64Encode(c.key_b).c_str());
  }
  std::fflush(stdout);
}

// 解析 index-build/index-enable 的可选性能/测试参数。
dirreg::UniqueBuildOptions ParseIndexOptions(int argc, char** argv,
                                             int start_index) {
  dirreg::UniqueBuildOptions opts;
  for (int i = start_index; i + 1 < argc; ++i) {
    const std::string flag = argv[i];
    if (flag == "--delay-us") {
      opts.chunk_delay_us = static_cast<std::uint32_t>(
          std::strtoul(argv[i + 1], nullptr, 10));
      ++i;
    } else if (flag == "--batch-keys") {
      opts.scan_batch_keys = std::strtoull(argv[i + 1], nullptr, 10);
      ++i;
    }
  }
  return opts;
}

int PrintReverseLookup(Registry& reg, const std::string& value) {
  std::string key;
  leveldb::Status s = reg.ReverseLookup(value, &key);
  if (s.ok()) {
    std::printf("LOOKUP_OK key_b64=%s\n", B64Encode(key).c_str());
    std::fflush(stdout);
    return 0;
  }
  if (s.IsNotFound()) {
    std::printf("LOOKUP_MISSING\n");
    std::fflush(stdout);
    return 0;
  }
  return Fail(s);
}

void PrintResult(const RollbackResult& r) {
  std::printf("ROLLBACK_OK batch=%s restored=%zu preserved=%zu\n",
              r.batch_id.c_str(), r.restored.size(), r.preserved.size());
  for (const std::string& k : r.restored) {
    std::printf("RESTORED\t%s\n", k.c_str());
  }
  for (const std::string& k : r.preserved) {
    std::printf("PRESERVED\t%s\n", k.c_str());
  }
  std::fflush(stdout);
}

// 解析 TSV 变更文件。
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
      std::string key = line.substr(t1 + 1);
      changes->push_back(Change::Delete(std::move(key)));
    } else if (op == "PUT") {
      const std::size_t t2 = line.find('\t', t1 + 1);
      if (t2 == std::string::npos) {
        std::fprintf(stderr, "ERROR: bad PUT spec line: %s\n", line.c_str());
        return false;
      }
      std::string key = line.substr(t1 + 1, t2 - t1 - 1);
      std::string value = line.substr(t2 + 1);
      changes->push_back(Change::Put(std::move(key), std::move(value)));
    } else {
      std::fprintf(stderr, "ERROR: unknown op '%s' in spec\n", op.c_str());
      return false;
    }
  }
  return true;
}

// ---- 区间对账条件提交 ----

bool WriteTokenFile(const std::string& path, const std::string& token) {
  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  if (!out) return false;
  out << B64Encode(token) << "\n";
  return static_cast<bool>(out);
}

bool ReadTokenFile(const std::string& path, std::string* token) {
  std::ifstream in(path, std::ios::binary);
  if (!in) return false;
  std::string line;
  if (!std::getline(in, line)) return false;
  if (!line.empty() && line.back() == '\r') line.pop_back();
  return B64Decode(line, token);
}

int CmdReconcileBegin(Registry& reg, const std::string& token_file,
                      const std::string& begin, const std::string& end) {
  ReconciliationTicket ticket;
  leveldb::Status s = reg.BeginReconciliation(ReconcileRange{begin, end},
                                              &ticket);
  if (!s.ok()) return Fail(s);
  if (!WriteTokenFile(token_file, ticket.token)) {
    std::fprintf(stderr, "ERROR: cannot write token file: %s\n",
                 token_file.c_str());
    return 1;
  }
  std::printf("RECONCILE_BEGIN base=%llu token_b64=%s\n",
              static_cast<unsigned long long>(ticket.base_revision),
              B64Encode(ticket.token).c_str());
  std::fflush(stdout);
  return 0;
}

int CmdReconcileCommit(Registry& reg, const std::string& token_file,
                       const std::string& spec_file) {
  std::string token;
  if (!ReadTokenFile(token_file, &token)) {
    std::fprintf(stderr, "ERROR: cannot read/decode token file: %s\n",
                 token_file.c_str());
    return 2;
  }
  std::vector<Change> changes;
  if (!LoadSpec(spec_file, &changes)) return 2;
  leveldb::Status s = reg.CommitReconciliation(token, changes);
  if (s.ok()) {
    std::printf("RECONCILE_COMMIT_OK changes=%zu\n", changes.size());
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

void Usage() {
  std::fprintf(stderr,
               "usage: dirreg_cli <db-path> "
               "{put|get|exists|delete|list|import|info|rollback|compact|"
               "index-enable|index-start|index-build|index-status|"
               "index-lookup|index-lookupb64|"
               "reconcile-begin|reconcile-commit} ...\n");
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 3) {
    Usage();
    return 2;
  }
  const std::string db_path = argv[1];
  const std::string cmd = argv[2];

  std::unique_ptr<Registry> reg;
  leveldb::Status s = Registry::Open(db_path, &reg);
  if (!s.ok()) return Fail(s);

  if (cmd == "put") {
    if (argc != 5) {
      std::fprintf(stderr, "usage: dirreg_cli <db> put <key> <value>\n");
      return 2;
    }
    s = reg->Put(argv[3], argv[4]);
    return s.ok() ? 0 : Fail(s);
  }

  if (cmd == "get") {
    if (argc != 4) {
      std::fprintf(stderr, "usage: dirreg_cli <db> get <key>\n");
      return 2;
    }
    std::string value;
    s = reg->Get(argv[3], &value);
    if (!s.ok()) return Fail(s);
    std::fwrite(value.data(), 1, value.size(), stdout);
    std::fputc('\n', stdout);
    return 0;
  }

  if (cmd == "exists") {
    if (argc != 4) {
      std::fprintf(stderr, "usage: dirreg_cli <db> exists <key>\n");
      return 2;
    }
    bool exists = false;
    s = reg->Exists(argv[3], &exists);
    if (!s.ok()) return Fail(s);
    std::printf("%d\n", exists ? 1 : 0);
    return 0;
  }

  if (cmd == "delete") {
    if (argc != 4) {
      std::fprintf(stderr, "usage: dirreg_cli <db> delete <key>\n");
      return 2;
    }
    s = reg->Erase(argv[3]);
    return s.ok() ? 0 : Fail(s);
  }

  if (cmd == "list") {
    if (argc != 3) {
      std::fprintf(stderr, "usage: dirreg_cli <db> list\n");
      return 2;
    }
    std::vector<std::string> keys;
    s = reg->ListKeys(&keys);
    if (!s.ok()) return Fail(s);
    for (const std::string& k : keys) std::printf("%s\n", k.c_str());
    return 0;
  }

  if (cmd == "import") {
    if (argc != 5) {
      std::fprintf(stderr, "usage: dirreg_cli <db> import <batch-id> <spec-file>\n");
      return 2;
    }
    std::vector<Change> changes;
    if (!LoadSpec(argv[4], &changes)) return 2;
    s = reg->ImportBatch(argv[3], changes);
    if (!s.ok()) return Fail(s);
    std::printf("IMPORT_OK batch=%s changes=%zu\n", argv[3], changes.size());
    return 0;
  }

  if (cmd == "info") {
    if (argc != 4) {
      std::fprintf(stderr, "usage: dirreg_cli <db> info <batch-id>\n");
      return 2;
    }
    dirreg::BatchInfo info;
    s = reg->GetBatchInfo(argv[3], &info);
    if (!s.ok()) return Fail(s);
    std::printf("BATCH batch=%s rolled_back=%d keys=%zu\n", info.batch_id.c_str(),
                info.rolled_back ? 1 : 0, info.keys.size());
    for (const std::string& k : info.keys) std::printf("KEY\t%s\n", k.c_str());
    if (info.rolled_back) PrintResult(info.rollback);
    return 0;
  }

  if (cmd == "rollback") {
    if (argc != 4) {
      std::fprintf(stderr, "usage: dirreg_cli <db> rollback <batch-id>\n");
      return 2;
    }
    RollbackResult result;
    s = reg->RollbackBatch(argv[3], &result);
    if (!s.ok()) return Fail(s);
    PrintResult(result);
    return 0;
  }

  if (cmd == "compact") {
    if (argc != 3) {
      std::fprintf(stderr, "usage: dirreg_cli <db> compact\n");
      return 2;
    }
    reg->CompactAll();
    std::printf("COMPACT_OK\n");
    return 0;
  }

  if (cmd == "index-enable") {
    const dirreg::UniqueBuildOptions opts = ParseIndexOptions(argc, argv, 3);
    dirreg::UniqueBuildResult result;
    std::string build_id;
    s = reg->EnableUniqueIndex(&result, &build_id, opts);
    PrintIndexResult(result);
    if (!s.ok()) return Fail(s);
    std::printf("INDEX_ENABLED build=%s keys=%llu\n", build_id.c_str(),
                static_cast<unsigned long long>(result.key_count));
    return 0;
  }

  if (cmd == "index-start") {
    if (argc != 3 && argc != 4) {
      std::fprintf(stderr,
                   "usage: dirreg_cli <db> index-start [build-id]\n");
      return 2;
    }
    std::string build_id;
    s = reg->BeginUniqueIndex(&build_id, argc == 4 ? argv[3] : "");
    if (!s.ok()) return Fail(s);
    std::printf("INDEX_STARTED build=%s\n", build_id.c_str());
    return 0;
  }

  if (cmd == "index-build") {
    if (argc < 4) {
      std::fprintf(stderr,
                   "usage: dirreg_cli <db> index-build <build-id> "
                   "[--delay-us N] [--batch-keys N]\n");
      return 2;
    }
    const dirreg::UniqueBuildOptions opts = ParseIndexOptions(argc, argv, 4);
    dirreg::UniqueBuildResult result;
    s = reg->BuildUniqueIndex(argv[3], &result, opts);
    PrintIndexResult(result);
    if (!s.ok()) return Fail(s);
    std::printf("INDEX_READY build=%s keys=%llu\n", argv[3],
                static_cast<unsigned long long>(result.key_count));
    return 0;
  }

  if (cmd == "index-status") {
    if (argc != 3) {
      std::fprintf(stderr, "usage: dirreg_cli <db> index-status\n");
      return 2;
    }
    dirreg::UniqueIndexStatus status;
    s = reg->GetUniqueIndexStatus(&status);
    if (!s.ok()) return Fail(s);
    PrintIndexStatus(status);
    return 0;
  }

  if (cmd == "index-lookup") {
    if (argc != 4) {
      std::fprintf(stderr, "usage: dirreg_cli <db> index-lookup <value>\n");
      return 2;
    }
    return PrintReverseLookup(*reg, argv[3]);
  }

  if (cmd == "index-lookupb64") {
    if (argc != 4) {
      std::fprintf(stderr,
                   "usage: dirreg_cli <db> index-lookupb64 <value-b64>\n");
      return 2;
    }
    std::string value;
    if (!B64Decode(argv[3], &value)) {
      std::fprintf(stderr, "ERROR: bad base64 value\n");
      return 2;
    }
    return PrintReverseLookup(*reg, value);
  }

  if (cmd == "reconcile-begin") {
    if (argc != 6) {
      std::fprintf(stderr,
                   "usage: dirreg_cli <db> reconcile-begin <token-file> "
                   "<begin-key> <end-key>\n");
      return 2;
    }
    return CmdReconcileBegin(*reg, argv[3], argv[4], argv[5]);
  }

  if (cmd == "reconcile-commit") {
    if (argc != 5) {
      std::fprintf(stderr,
                   "usage: dirreg_cli <db> reconcile-commit <token-file> "
                   "<spec-file>\n");
      return 2;
    }
    return CmdReconcileCommit(*reg, argv[3], argv[4]);
  }

  std::fprintf(stderr, "unknown command: %s\n", cmd.c_str());
  Usage();
  return 2;
}
