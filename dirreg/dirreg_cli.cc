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

#include <cstdio>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

#include "dir_registry.h"

using dirreg::Change;
using dirreg::Registry;
using dirreg::RollbackResult;

namespace {

int Fail(const leveldb::Status& s) {
  std::fprintf(stderr, "ERROR: %s\n", s.ToString().c_str());
  return 1;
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

void Usage() {
  std::fprintf(stderr,
               "usage: dirreg_cli <db-path> "
               "{put|get|exists|delete|list|import|info|rollback|compact} ...\n");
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

  std::fprintf(stderr, "unknown command: %s\n", cmd.c_str());
  Usage();
  return 2;
}
