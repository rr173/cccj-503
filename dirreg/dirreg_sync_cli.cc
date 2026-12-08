// dirreg_sync_cli.cc —— 订阅同步层命令行工具（也供 Python 崩溃 E2E 驱动）。
//
// 用法（所有命令都打开同一个 <db>；LevelDB 同一时刻只允许一个进程打开）：
//   dirreg_sync_cli <db> sub-create   <page-size> [sub-id]
//       -> 打印 "SUB_ID=<id>"（省略 id 时自动生成）
//   dirreg_sync_cli <db> sub-read     <sub-id>
//       读取下一个未确认页，输出：
//         PAGE kind=<full|end|inc|idle> ordinal=<n> token=<t|->
//              seq=<s|-> latest=<h> count=<m> ack=<a>
//         CHANGE <put|del> <key-base64> <value-base64>   （每行一条）
//   dirreg_sync_cli <db> sub-ack      <sub-id> <token>
//       -> "ACK_OK ack_count=<n> duplicate=<0|1>"
//       环境变量 DIRREG_SYNC_CRASH_AFTER_ACK=1：确认事务持久后 _exit(137)
//   dirreg_sync_cli <db> sub-end      <sub-id>
//       -> "END_OK"
//   dirreg_sync_cli <db> sub-progress <sub-id>
//       -> 一行 "PROGRESS key=value ..."
//   dirreg_sync_cli <db> sub-list
//       -> 每个订阅一行 "SUB id=.. page_size=.. ack=.. ended=.."
//   dirreg_sync_cli <db> put          <key> <value>      （argv 原样）
//   dirreg_sync_cli <db> putb64       <key-b64> <value-b64>
//   dirreg_sync_cli <db> erase        <key>
//   dirreg_sync_cli <db> import       <batch-id> <spec.tsv>
//       spec 每行 "PUT<TAB><key><TAB><value>" 或 "DEL<TAB><key>"
//   dirreg_sync_cli <db> rollback     <batch-id>
//   dirreg_sync_cli <db> drive        <sub-id> [target-db] [max-pages]
//       循环 ReadPage->(可选应用到 target-db 副本)->Ack 直到 idle；
//       打印 "DRIVE_DONE pages=<n>"。供 SIGKILL 恢复测试驱动。
//   dirreg_sync_cli <db> gc           （ReclaimHistory + CompactAll）
//   dirreg_sync_cli <db> compact
//   dirreg_sync_cli <db> measure      （递归统计目录占用字节）

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <fstream>
#include <iostream>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#include <vector>

#include "dirreg_sync.h"

using dirreg::AckResult;
using dirreg::Change;
using dirreg::Registry;
using dirreg::RollbackResult;
using dirreg::SubProgress;
using dirreg::SyncPage;
using dirreg::SyncRegistry;
using dirreg::SyncReplicator;
using dirreg::SyncChange;

namespace {

int Fail(const leveldb::Status& s) {
  std::fprintf(stderr, "ERROR: %s\n", s.ToString().c_str());
  return 1;
}

// ---- 标准 base64（仅用于 CLI 输出/二进制参数） ----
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
    const uint32_t n = (static_cast<uint32_t>(a) << 16) |
                      (static_cast<uint32_t>(b) << 8) | c;
    out.push_back(tbl[(n >> 18) & 63]);
    out.push_back(tbl[(n >> 12) & 63]);
    out.push_back(tbl[(n >> 6) & 63]);
    out.push_back(tbl[n & 63]);
  }
  const std::size_t rem = in.size() - i;
  if (rem == 1) {
    const unsigned char a = static_cast<unsigned char>(in[i]);
    const uint32_t n = static_cast<uint32_t>(a) << 16;
    out.push_back(tbl[(n >> 18) & 63]);
    out.push_back(tbl[(n >> 12) & 63]);
    out.push_back('=');
    out.push_back('=');
  } else if (rem == 2) {
    const unsigned char a = static_cast<unsigned char>(in[i]);
    const unsigned char b = static_cast<unsigned char>(in[i + 1]);
    const uint32_t n = (static_cast<uint32_t>(a) << 16) |
                      (static_cast<uint32_t>(b) << 8);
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

const char* KindName(SyncPage::Kind k) {
  switch (k) {
    case SyncPage::kFull: return "full";
    case SyncPage::kFullEnd: return "end";
    case SyncPage::kIncremental: return "inc";
    case SyncPage::kIdle: return "idle";
  }
  return "?";
}

void PrintPage(const SyncPage& p) {
  std::printf("PAGE kind=%s ordinal=%llu token=%s seq=%s latest=%llu "
              "count=%zu ack=%llu page_size=%u full_records=%llu "
              "full_pages=%llu\n",
              KindName(p.kind),
              static_cast<unsigned long long>(p.ordinal),
              p.token.empty() ? "-" : p.token.c_str(),
              p.commit_seq ? std::to_string(p.commit_seq).c_str() : "-",
              static_cast<unsigned long long>(p.latest_seq),
              p.changes.size(),
              static_cast<unsigned long long>(p.ack_count),
              p.page_size,
              static_cast<unsigned long long>(p.full_records),
              static_cast<unsigned long long>(p.full_pages));
  for (const SyncChange& c : p.changes) {
    std::printf("CHANGE %s %s %s\n",
                c.op == SyncChange::kDelete ? "del" : "put",
                B64Encode(c.key).c_str(), B64Encode(c.value).c_str());
  }
  std::fflush(stdout);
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
      std::fprintf(stderr, "ERROR: bad spec line (no tab)\n");
      return false;
    }
    const std::string op = line.substr(0, t1);
    if (op == "DEL") {
      changes->push_back(Change::Delete(line.substr(t1 + 1)));
    } else if (op == "PUT") {
      const std::size_t t2 = line.find('\t', t1 + 1);
      if (t2 == std::string::npos) {
        std::fprintf(stderr, "ERROR: bad PUT spec line\n");
        return false;
      }
      std::string key = line.substr(t1 + 1, t2 - t1 - 1);
      std::string value = line.substr(t2 + 1);
      changes->push_back(Change::Put(std::move(key), std::move(value)));
    } else {
      std::fprintf(stderr, "ERROR: unknown op '%s'\n", op.c_str());
      return false;
    }
  }
  return true;
}

// 递归统计目录占用（实际分配块 st_blocks*512 与表观字节）。
int64_t DirOccupancy(const std::string& path, uint64_t* apparent) {
  uint64_t blocks = 0, bytes = 0;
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
      int64_t sub = DirOccupancy(full, apparent);
      if (sub < 0) {
        ::closedir(d);
        return -1;
      }
      blocks += static_cast<uint64_t>(sub);
    } else if (S_ISREG(st.st_mode)) {
      blocks += static_cast<uint64_t>(st.st_blocks) * 512;
      bytes += static_cast<uint64_t>(st.st_size);
    }
  }
  ::closedir(d);
  *apparent += bytes;
  return static_cast<int64_t>(blocks);
}

void Usage() {
  std::fprintf(stderr,
               "usage: dirreg_sync_cli <db> %s\n",
               "{sub-create|sub-read|sub-ack|sub-end|sub-progress|sub-list|"
               "put|putb64|erase|import|rollback|drive|gc|compact|measure} ...");
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 3) {
    Usage();
    return 2;
  }
  const std::string db_path = argv[1];
  const std::string cmd = argv[2];

  std::unique_ptr<SyncRegistry> sr;
  leveldb::Status s = SyncRegistry::Open(db_path, &sr);
  if (!s.ok()) return Fail(s);

  if (cmd == "sub-create") {
    if (argc < 4 || argc > 5) {
      std::fprintf(stderr, "usage: sub-create <page-size> [sub-id]\n");
      return 2;
    }
    const uint32_t page_size = static_cast<uint32_t>(std::atoi(argv[3]));
    std::string id;
    if (argc == 5) {
      s = sr->CreateSubscription(argv[4], page_size, &id);
    } else {
      s = sr->CreateSubscription(page_size, &id);
    }
    if (!s.ok()) return Fail(s);
    std::printf("SUB_ID=%s\n", id.c_str());
    return 0;
  }

  if (cmd == "sub-read") {
    if (argc != 4) {
      std::fprintf(stderr, "usage: sub-read <sub-id>\n");
      return 2;
    }
    SyncPage page;
    s = sr->ReadPage(argv[3], &page);
    if (!s.ok()) return Fail(s);
    PrintPage(page);
    return 0;
  }

  if (cmd == "sub-ack") {
    if (argc != 5) {
      std::fprintf(stderr, "usage: sub-ack <sub-id> <token>\n");
      return 2;
    }
    AckResult ar;
    s = sr->Ack(argv[3], argv[4], &ar);
    if (!s.ok()) return Fail(s);
    std::printf("ACK_OK ack_count=%llu duplicate=%d\n",
                static_cast<unsigned long long>(ar.ack_count),
                ar.duplicate ? 1 : 0);
    std::fflush(stdout);
    // 测试注入：确认已持久化但应答尚未返回时进程被杀（模拟应答丢失/故障）。
    const char* crash = std::getenv("DIRREG_SYNC_CRASH_AFTER_ACK");
    if (crash != nullptr && crash[0] == '1') {
      std::fprintf(stderr,
                   "[dirreg-sync][crash-inject] ack of '%s' committed; "
                   "exiting before response\n",
                   argv[4]);
      std::fflush(stderr);
      _exit(137);
    }
    return 0;
  }

  if (cmd == "sub-end") {
    if (argc != 4) {
      std::fprintf(stderr, "usage: sub-end <sub-id>\n");
      return 2;
    }
    s = sr->EndSubscription(argv[3]);
    if (!s.ok()) return Fail(s);
    std::printf("END_OK sub=%s\n", argv[3]);
    return 0;
  }

  if (cmd == "sub-progress") {
    if (argc != 4) {
      std::fprintf(stderr, "usage: sub-progress <sub-id>\n");
      return 2;
    }
    SubProgress p;
    s = sr->GetSubscription(argv[3], &p);
    if (!s.ok()) return Fail(s);
    std::printf(
        "PROGRESS id=%s page_size=%u base=%llu full_records=%llu "
        "full_pages=%llu ack=%llu ended=%d head=%llu marker_acked=%d "
        "next_seq=%llu caught_up=%d\n",
        p.id.c_str(), p.page_size,
        static_cast<unsigned long long>(p.base_commit),
        static_cast<unsigned long long>(p.full_records),
        static_cast<unsigned long long>(p.full_pages),
        static_cast<unsigned long long>(p.ack_count), p.ended ? 1 : 0,
        static_cast<unsigned long long>(p.head_commit),
        p.marker_acked ? 1 : 0,
        static_cast<unsigned long long>(p.next_commit_seq),
        p.caught_up ? 1 : 0);
    return 0;
  }

  if (cmd == "sub-list") {
    std::vector<SubProgress> subs;
    s = sr->ListSubscriptions(&subs);
    if (!s.ok()) return Fail(s);
    for (const SubProgress& p : subs) {
      std::printf("SUB id=%s page_size=%u base=%llu full_pages=%llu "
                  "ack=%llu ended=%d caught_up=%d\n",
                  p.id.c_str(), p.page_size,
                  static_cast<unsigned long long>(p.base_commit),
                  static_cast<unsigned long long>(p.full_pages),
                  static_cast<unsigned long long>(p.ack_count),
                  p.ended ? 1 : 0, p.caught_up ? 1 : 0);
    }
    return 0;
  }

  if (cmd == "put") {
    if (argc != 5) {
      std::fprintf(stderr, "usage: put <key> <value>\n");
      return 2;
    }
    s = sr->Put(argv[3], argv[4]);
    return s.ok() ? 0 : Fail(s);
  }

  if (cmd == "putb64") {
    if (argc != 5) {
      std::fprintf(stderr, "usage: putb64 <key-b64> <value-b64>\n");
      return 2;
    }
    std::string key, value;
    if (!B64Decode(argv[3], &key) || !B64Decode(argv[4], &value)) {
      std::fprintf(stderr, "ERROR: bad base64 argument\n");
      return 2;
    }
    s = sr->Put(key, value);
    return s.ok() ? 0 : Fail(s);
  }

  if (cmd == "erase") {
    if (argc != 4) {
      std::fprintf(stderr, "usage: erase <key>\n");
      return 2;
    }
    s = sr->Erase(argv[3]);
    return s.ok() ? 0 : Fail(s);
  }

  if (cmd == "import") {
    if (argc != 5) {
      std::fprintf(stderr, "usage: import <batch-id> <spec-file>\n");
      return 2;
    }
    std::vector<Change> changes;
    if (!LoadSpec(argv[4], &changes)) return 2;
    s = sr->ImportBatch(argv[3], changes);
    if (!s.ok()) return Fail(s);
    std::printf("IMPORT_OK batch=%s changes=%zu\n", argv[3], changes.size());
    return 0;
  }

  if (cmd == "rollback") {
    if (argc != 4) {
      std::fprintf(stderr, "usage: rollback <batch-id>\n");
      return 2;
    }
    RollbackResult rr;
    s = sr->RollbackBatch(argv[3], &rr);
    if (!s.ok()) return Fail(s);
    std::printf("ROLLBACK_OK batch=%s restored=%zu preserved=%zu\n",
                rr.batch_id.c_str(), rr.restored.size(), rr.preserved.size());
    for (const std::string& k : rr.restored) {
      std::printf("RESTORED\t%s\n", k.c_str());
    }
    for (const std::string& k : rr.preserved) {
      std::printf("PRESERVED\t%s\n", k.c_str());
    }
    std::fflush(stdout);
    return 0;
  }

  if (cmd == "drive") {
    if (argc < 4 || argc > 6) {
      std::fprintf(stderr,
                   "usage: drive <sub-id> [target-db] [max-pages]\n");
      return 2;
    }
    std::unique_ptr<Registry> target;
    if (argc >= 5 && std::strcmp(argv[4], "-") != 0) {
      Registry::Options topts;
      topts.sync_writes = true;
      s = Registry::Open(argv[4], &target, topts);
      if (!s.ok()) return Fail(s);
    }
    const int64_t max_pages = (argc == 6) ? std::atoll(argv[5]) : -1;
    SyncReplicator rep(sr.get(), argv[3], target.get());
    uint64_t processed = 0;
    s = rep.RunUntilIdle(&processed, max_pages);
    if (!s.ok()) return Fail(s);
    SubProgress p;
    if (sr->GetSubscription(argv[3], &p).ok()) {
      std::printf("DRIVE_DONE pages=%llu ack=%llu head=%llu caught_up=%d\n",
                  static_cast<unsigned long long>(processed),
                  static_cast<unsigned long long>(p.ack_count),
                  static_cast<unsigned long long>(p.head_commit),
                  p.caught_up ? 1 : 0);
    } else {
      std::printf("DRIVE_DONE pages=%llu\n",
                  static_cast<unsigned long long>(processed));
    }
    std::fflush(stdout);
    return 0;
  }

  if (cmd == "gc") {
    uint64_t dc = 0, dp = 0;
    s = sr->Maintenance(&dc, &dp);
    if (!s.ok()) return Fail(s);
    std::printf("GC_OK deleted_commits=%llu deleted_pages=%llu\n",
                static_cast<unsigned long long>(dc),
                static_cast<unsigned long long>(dp));
    return 0;
  }

  if (cmd == "compact") {
    sr->CompactAll();
    std::printf("COMPACT_OK\n");
    return 0;
  }

  if (cmd == "measure") {
    uint64_t apparent = 0;
    int64_t blocks = DirOccupancy(db_path, &apparent);
    if (blocks < 0) {
      std::fprintf(stderr, "ERROR: cannot stat %s\n", db_path.c_str());
      return 1;
    }
    std::printf("BYTES blocks=%lld apparent=%llu\n",
                static_cast<long long>(blocks),
                static_cast<unsigned long long>(apparent));
    return 0;
  }

  if (cmd == "verify-replica") {
    if (argc != 4) {
      std::fprintf(stderr, "usage: verify-replica <source-db> <target-db>\n");
      return 2;
    }
    std::unique_ptr<Registry> target;
    s = Registry::Open(argv[3], &target);
    if (!s.ok()) return Fail(s);
    std::vector<std::string> src_keys, dst_keys;
    s = sr->registry()->ListKeys(&src_keys);
    if (!s.ok()) return Fail(s);
    s = target->ListKeys(&dst_keys);
    if (!s.ok()) return Fail(s);
    if (src_keys != dst_keys) {
      std::printf("VERIFY_FAIL key-set mismatch source=%zu target=%zu\n",
                  src_keys.size(), dst_keys.size());
      return 1;
    }
    for (const std::string& k : src_keys) {
      std::string sv, dv;
      s = sr->registry()->Get(k, &sv);
      if (!s.ok()) {
        std::printf("VERIFY_FAIL source get %s: %s\n", k.c_str(),
                    s.ToString().c_str());
        return 1;
      }
      s = target->Get(k, &dv);
      if (!s.ok()) {
        std::printf("VERIFY_FAIL target get %s: %s\n", k.c_str(),
                    s.ToString().c_str());
        return 1;
      }
      if (sv != dv) {
        std::printf("VERIFY_FAIL value mismatch key=%s src_len=%zu "
                    "dst_len=%zu\n",
                    k.c_str(), sv.size(), dv.size());
        return 1;
      }
    }
    std::printf("VERIFY_OK keys=%zu\n", src_keys.size());
    return 0;
  }

  std::fprintf(stderr, "unknown command: %s\n", cmd.c_str());
  Usage();
  return 2;
}
