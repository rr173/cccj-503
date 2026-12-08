// dirreg_reconcile.cc —— 区间对账的条件提交（乐观并发 / compare-and-swap）
//
// 本文件在 Registry 之上实现“先按区间取快照与凭据、读后凭凭据条件提交”：
//
//   BeginReconciliation(range) -> ReadSnapshot + 不透明 token（含 base 修订）
//   CommitReconciliation(token, changes) -> 整批成功或对账冲突
//
// 持久化机制（与 U/O/B/R/I/C/J/S/F/G 同库，首字节命名空间互不冲突）：
//   'V' + user_key  -> u64le 该业务键最近一次成功业务提交的修订版本
//   'H'              -> u64le 全局修订高水位（单调递增；仅业务写事务推进）
//   'W' + token_id   -> 凭据消费记录（已生效更正的规范化内容，幂等重送依据）
//
// 为什么用每键修订版本而不是比较值字节：
//   * 同字节重写、改回原值、“不存在 -> 新增 -> 删除”都必须使凭据失效，
//     值比较无法识别这些“发生过但终态相同”的提交；
//   * V 标记与业务数据在同一个 LevelDB WriteBatch 中原子写入，确认即持久，
//     WAL 尾部残缺的事务整体被 LevelDB 恢复丢弃（V/H/W 也不会有半截状态）；
//   * V 是独立命名空间的普通 KV，删除业务键不删除其修订标记，后台
//     compaction / WAL 轮换 / 进程退出都不影响其可判定性。
//
// 线性化：所有业务写事务（含对账提交）都经由 Registry::write_mu_ 串行化。
// 对账校验（区间 V 扫描）与更正提交在同一个持锁临界区内完成，因此并发
// 写入与对账提交之间存在可判断的先后：锁内扫描看到的最新 V 即线性化点。
// 区间外写入只推进区间外键的 V，扫描区间内 V 不受影响，凭据保持有效。

#include "dir_registry.h"

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "leveldb/db.h"
#include "leveldb/iterator.h"
#include "leveldb/options.h"
#include "leveldb/slice.h"
#include "leveldb/write_batch.h"
#include "util/crc32c.h"

namespace dirreg {

const char* const kReconcileConflictPrefix =
    "dirreg: reconciliation conflict: range was modified after the ticket "
    "was issued";

namespace {

constexpr char kNsRevision = 'V';  // V + user_key -> u64le per-key revision
constexpr char kNsRevisionHead = 'H';  // H -> u64le global revision head
constexpr char kNsTicket = 'W';       // W + token_id -> consumption record

constexpr std::uint8_t kTicketVersion = 1;
constexpr std::uint8_t kTicketRecordVersion = 1;

// ---------------------------------------------------------------------------
// 小端定长整数 / 长度前缀字节串编解码（带边界检查）
// ---------------------------------------------------------------------------

class BufWriter {
 public:
  void PutU8(std::uint8_t v) { buf_.push_back(static_cast<char>(v)); }

  void PutU32(std::uint32_t v) {
    for (int i = 0; i < 4; ++i) {
      buf_.push_back(static_cast<char>((v >> (8 * i)) & 0xffu));
    }
  }

  void PutU64(std::uint64_t v) {
    for (int i = 0; i < 8; ++i) {
      buf_.push_back(static_cast<char>((v >> (8 * i)) & 0xffu));
    }
  }

  void PutBytes(const std::string& s) {
    PutU32(static_cast<std::uint32_t>(s.size()));
    buf_.append(s);
  }

  const std::string& buf() const { return buf_; }
  std::string Take() { return std::move(buf_); }

 private:
  std::string buf_;
};

class BufReader {
 public:
  explicit BufReader(const std::string& buf) : buf_(buf) {}

  bool GetU8(std::uint8_t* out) {
    if (pos_ + 1 > buf_.size()) return false;
    *out = static_cast<std::uint8_t>(buf_[pos_++]);
    return true;
  }

  bool GetU32(std::uint32_t* out) {
    if (pos_ + 4 > buf_.size()) return false;
    std::uint32_t v = 0;
    for (int i = 3; i >= 0; --i) {
      v = (v << 8) |
          static_cast<std::uint8_t>(buf_[pos_ + static_cast<std::size_t>(i)]);
    }
    pos_ += 4;
    *out = v;
    return true;
  }

  bool GetU64(std::uint64_t* out) {
    if (pos_ + 8 > buf_.size()) return false;
    std::uint64_t v = 0;
    for (int i = 7; i >= 0; --i) {
      v = (v << 8) |
          static_cast<std::uint8_t>(buf_[pos_ + static_cast<std::size_t>(i)]);
    }
    pos_ += 8;
    *out = v;
    return true;
  }

  bool GetBytes(std::string* out) {
    std::uint32_t n = 0;
    if (!GetU32(&n)) return false;
    if (static_cast<std::uint64_t>(pos_) + n > buf_.size()) return false;
    out->assign(buf_, pos_, n);
    pos_ += n;
    return true;
  }

  bool AtEnd() const { return pos_ == buf_.size(); }

 private:
  const std::string& buf_;
  std::size_t pos_ = 0;
};

// ---- 命名空间键构造 ----

std::string RevisionKey(const std::string& user_key) {
  std::string k;
  k.reserve(user_key.size() + 1);
  k.push_back(kNsRevision);
  k += user_key;
  return k;
}

std::string RevisionHeadKey() { return std::string(1, kNsRevisionHead); }

std::string TicketRecordKey(const std::string& token_id) {
  std::string k;
  k.reserve(token_id.size() + 1);
  k.push_back(kNsTicket);
  k += token_id;
  return k;
}

void EncodeU64(std::uint64_t v, std::string* out) {
  for (int i = 0; i < 8; ++i) {
    out->push_back(static_cast<char>((v >> (8 * i)) & 0xffu));
  }
}

bool DecodeU64(const std::string& bytes, std::uint64_t* out) {
  if (bytes.size() != 8) return false;
  std::uint64_t v = 0;
  for (int i = 7; i >= 0; --i) {
    v = (v << 8) | static_cast<std::uint8_t>(bytes[i]);
  }
  *out = v;
  return true;
}

// ---- 凭据（token）线格式 ----
//
//   u8   version (= kTicketVersion)
//   bytes token_id（库内唯一随机标识，也是 W 记录键的一部分）
//   u64  base_revision（凭据时点全局修订高水位）
//   bytes range.begin
//   bytes range.end
//   u32  crc32c(前面全部字节)
//
// token 是自描述的：重开进程后无需额外登记即可解析；W 记录只在更正
// 成功提交时才写入，因此未使用的 token 不占持久空间。

std::uint32_t Crc32(const std::string& data) {
  return leveldb::crc32c::Value(data.data(), data.size());
}

std::string EncodeToken(const std::string& token_id,
                        std::uint64_t base_revision,
                        const ReconcileRange& range) {
  BufWriter w;
  w.PutU8(kTicketVersion);
  w.PutBytes(token_id);
  w.PutU64(base_revision);
  w.PutBytes(range.begin);
  w.PutBytes(range.end);
  const std::uint32_t crc = Crc32(w.buf());
  w.PutU32(crc);
  return w.Take();
}

leveldb::Status DecodeToken(const std::string& token, std::string* token_id,
                            std::uint64_t* base_revision,
                            ReconcileRange* range) {
  // 至少：version(1) + 4 个长度前缀各 4 字节 + crc(4)。
  if (token.size() < 1 + 4 + 8 + 4 + 4 + 4) {
    return leveldb::Status::InvalidArgument(
        "dirreg: malformed reconciliation token (too short)");
  }
  const std::size_t crc_pos = token.size() - 4;
  const std::uint32_t stored_crc =
      static_cast<std::uint32_t>(
          static_cast<std::uint8_t>(token[crc_pos])) |
      (static_cast<std::uint32_t>(
           static_cast<std::uint8_t>(token[crc_pos + 1]))
       << 8) |
      (static_cast<std::uint32_t>(
           static_cast<std::uint8_t>(token[crc_pos + 2]))
       << 16) |
      (static_cast<std::uint32_t>(
           static_cast<std::uint8_t>(token[crc_pos + 3]))
       << 24);
  if (Crc32(token.substr(0, crc_pos)) != stored_crc) {
    return leveldb::Status::InvalidArgument(
        "dirreg: reconciliation token checksum mismatch");
  }

  BufReader r(token);
  std::uint8_t version = 0;
  std::string id;
  std::uint64_t base = 0;
  ReconcileRange rg;
  std::uint32_t stored_crc2 = 0;
  if (!r.GetU8(&version) || version != kTicketVersion ||
      !r.GetBytes(&id) || id.empty() || !r.GetU64(&base) ||
      !r.GetBytes(&rg.begin) || !r.GetBytes(&rg.end) ||
      !r.GetU32(&stored_crc2) || !r.AtEnd()) {
    return leveldb::Status::InvalidArgument(
        "dirreg: malformed reconciliation token");
  }
  if (stored_crc2 != stored_crc) {
    return leveldb::Status::InvalidArgument(
        "dirreg: reconciliation token checksum mismatch");
  }
  if (rg.begin.empty() || rg.end.empty() || rg.begin >= rg.end) {
    return leveldb::Status::InvalidArgument(
        "dirreg: reconciliation token carries an empty/invalid range");
  }
  *token_id = std::move(id);
  *base_revision = base;
  *range = std::move(rg);
  return leveldb::Status::OK();
}

// 生成进程内/跨进程碰撞概率可忽略的 token id。
std::string GenerateTokenId() {
  static std::atomic<std::uint64_t> sequence{0};
  const std::uint64_t seq =
      sequence.fetch_add(1, std::memory_order_relaxed) + 1;
  const auto now = std::chrono::duration_cast<std::chrono::nanoseconds>(
                       std::chrono::steady_clock::now().time_since_epoch())
                       .count();
  std::string id = "rt-";
  id += std::to_string(static_cast<unsigned long long>(now));
  id.push_back('-');
  id += std::to_string(static_cast<unsigned long long>(::getpid()));
  id.push_back('-');
  id += std::to_string(static_cast<unsigned long long>(seq));
  return id;
}

// ---- 凭据消费记录（W）：规范化后的更正内容，幂等重送的权威依据 ----

struct StoredChange {
  std::string key;
  Change::Op op = Change::kPut;
  std::string value;  // kPut 时有效
};

struct TicketRecord {
  std::string token_id;
  std::uint64_t base_revision = 0;
  std::uint64_t commit_revision = 0;  // 本更正分配到的修订版本
  ReconcileRange range;
  std::vector<StoredChange> changes;  // 规范化（按键去重、末条为准）后的内容
};

std::string EncodeTicketRecord(const TicketRecord& rec) {
  BufWriter w;
  w.PutU8(kTicketRecordVersion);
  w.PutBytes(rec.token_id);
  w.PutU64(rec.base_revision);
  w.PutU64(rec.commit_revision);
  w.PutBytes(rec.range.begin);
  w.PutBytes(rec.range.end);
  w.PutU32(static_cast<std::uint32_t>(rec.changes.size()));
  for (const StoredChange& c : rec.changes) {
    w.PutBytes(c.key);
    w.PutU8(c.op == Change::kDelete ? 1 : 0);
    w.PutBytes(c.value);
  }
  return w.Take();
}

leveldb::Status DecodeTicketRecord(const std::string& bytes,
                                   TicketRecord* rec) {
  BufReader r(bytes);
  std::uint8_t version = 0;
  if (!r.GetU8(&version) || version != kTicketRecordVersion) {
    return leveldb::Status::Corruption(
        "dirreg: unsupported reconciliation record version");
  }
  if (!r.GetBytes(&rec->token_id) || rec->token_id.empty() ||
      !r.GetU64(&rec->base_revision) ||
      !r.GetU64(&rec->commit_revision) ||
      !r.GetBytes(&rec->range.begin) || !r.GetBytes(&rec->range.end)) {
    return leveldb::Status::Corruption(
        "dirreg: truncated reconciliation record header");
  }
  std::uint32_t n = 0;
  if (!r.GetU32(&n)) {
    return leveldb::Status::Corruption(
        "dirreg: truncated reconciliation record change count");
  }
  rec->changes.clear();
  rec->changes.reserve(n);
  for (std::uint32_t i = 0; i < n; ++i) {
    StoredChange c;
    std::uint8_t op = 0;
    if (!r.GetBytes(&c.key) || !r.GetU8(&op) || !r.GetBytes(&c.value)) {
      return leveldb::Status::Corruption(
          "dirreg: truncated reconciliation record change");
    }
    c.op = (op == 1) ? Change::kDelete : Change::kPut;
    if (c.op == Change::kDelete) c.value.clear();
    rec->changes.push_back(std::move(c));
  }
  if (!r.AtEnd()) {
    return leveldb::Status::Corruption(
        "dirreg: trailing bytes in reconciliation record");
  }
  return leveldb::Status::OK();
}

// 把调用方的变更规范化：同键多次出现以最后一条为准，保持键首次出现顺序。
std::vector<StoredChange> NormalizeChanges(
    const std::vector<Change>& changes) {
  std::vector<StoredChange> out;
  std::unordered_map<std::string, std::size_t> index;
  index.reserve(changes.size() * 2 + 1);
  for (const Change& c : changes) {
    auto it = index.find(c.key);
    if (it == index.end()) {
      StoredChange sc;
      sc.key = c.key;
      sc.op = c.op;
      sc.value = c.value;
      index.emplace(c.key, out.size());
      out.push_back(std::move(sc));
    } else {
      out[it->second].op = c.op;
      out[it->second].value = c.value;
    }
  }
  for (StoredChange& sc : out) {
    if (sc.op == Change::kDelete) sc.value.clear();
  }
  return out;
}

// 两批规范化变更是否为“同一更正”：按键集合与每键最终操作/值比较，
// 与调用方给出的条目顺序无关（同一键在批次内仍以末条为准）。
bool SameNormalizedChanges(const std::vector<StoredChange>& a,
                           const std::vector<StoredChange>& b) {
  if (a.size() != b.size()) return false;
  std::unordered_map<std::string, const StoredChange*> by_key;
  by_key.reserve(a.size() * 2 + 1);
  for (const StoredChange& c : a) by_key.emplace(c.key, &c);
  for (const StoredChange& c : b) {
    auto it = by_key.find(c.key);
    if (it == by_key.end()) return false;
    const StoredChange& x = *it->second;
    if (x.op != c.op) return false;
    if (x.op == Change::kPut && x.value != c.value) return false;
  }
  return true;
}

leveldb::Status ReconcileConflictStatus() {
  return leveldb::Status::InvalidArgument(
      std::string(kReconcileConflictPrefix));
}

// 测试专用：在对账更正的原子 WriteBatch 落盘前注入延时，使跨进程 SIGKILL
// 能确定性地落在“提交窗口”内（WAL 只写了一部分或尚未开始）。仅当环境
// 变量 DIRREG_RECONCILE_COMMIT_DELAY_MS 设为正数时生效；未设置时无开销。
void MaybeDelayBeforeReconcileWrite() {
  const char* flag = std::getenv("DIRREG_RECONCILE_COMMIT_DELAY_MS");
  if (flag == nullptr || flag[0] == '\0') return;
  const long ms = std::strtol(flag, nullptr, 10);
  if (ms <= 0) return;
  usleep(static_cast<useconds_t>(ms * 1000L));
}

// 测试/崩溃演练注入：对账更正事务已提交、调用方尚未拿到应答时杀死进程。
// 仅当 DIRREG_CRASH_AFTER_RECONCILE_COMMIT=1 时生效，用于确定性验证
// “已生效但应答丢失 -> 重送拿到同一成功结果，且下游只有一笔”。
void MaybeCrashAfterReconcileCommit(const std::string& token_id) {
  const char* flag = std::getenv("DIRREG_CRASH_AFTER_RECONCILE_COMMIT");
  if (flag != nullptr && flag[0] == '1') {
    std::fprintf(stderr,
                 "[dirreg][crash-inject] reconciliation '%s' committed; "
                 "exiting before response\n",
                 token_id.c_str());
    std::fflush(stderr);
    _exit(137);
  }
}

}  // namespace

bool IsReconciliationConflict(const leveldb::Status& status) {
  return status.IsInvalidArgument() &&
         status.ToString().find(kReconcileConflictPrefix) !=
             std::string::npos;
}

// ---------------------------------------------------------------------------
// 修订版本机制
// ---------------------------------------------------------------------------

leveldb::Status Registry::ReadGlobalRevision(std::uint64_t* out) const {
  std::string raw;
  leveldb::Status s =
      db_->Get(MakeReadOptions(nullptr), RevisionHeadKey(), &raw);
  if (s.IsNotFound()) {
    *out = 0;
    return leveldb::Status::OK();
  }
  if (!s.ok()) return s;
  std::uint64_t v = 0;
  if (!DecodeU64(raw, &v)) {
    return leveldb::Status::Corruption(
        "dirreg: malformed global revision head value");
  }
  *out = v;
  return leveldb::Status::OK();
}

leveldb::Status Registry::BumpRevisions(
    leveldb::WriteBatch* batch,
    const std::vector<std::string>& affected_user_keys,
    std::uint64_t* assigned_revision) {
  if (affected_user_keys.empty()) {
    if (assigned_revision != nullptr) *assigned_revision = 0;
    return leveldb::Status::OK();
  }
  std::uint64_t head = 0;
  leveldb::Status s = ReadGlobalRevision(&head);
  if (!s.ok()) return s;
  // 一次事务分配一个新版本；事务内所有受影响键一起推进到该版本。
  const std::uint64_t next = head + 1;
  std::string encoded;
  encoded.reserve(8);
  EncodeU64(next, &encoded);
  for (const std::string& key : affected_user_keys) {
    batch->Put(RevisionKey(key), encoded);
  }
  batch->Put(RevisionHeadKey(), encoded);
  if (assigned_revision != nullptr) *assigned_revision = next;
  return leveldb::Status::OK();
}

// ---------------------------------------------------------------------------
// BeginReconciliation
// ---------------------------------------------------------------------------

leveldb::Status Registry::BeginReconciliation(
    const ReconcileRange& range, ReconciliationTicket* ticket) const {
  if (ticket == nullptr) {
    return leveldb::Status::InvalidArgument(
        "dirreg: reconciliation ticket out parameter is null");
  }
  if (range.begin.empty() || range.end.empty() ||
      !(range.begin < range.end)) {
    return leveldb::Status::InvalidArgument(
        "dirreg: reconciliation range must be a non-empty half-open "
        "interval [begin,end) with begin < end in byte order");
  }

  std::lock_guard<std::mutex> lock(write_mu_);
  return BeginReconciliationLocked(range, ticket);
}

leveldb::Status Registry::BeginReconciliationLocked(
    const ReconcileRange& range, ReconciliationTicket* ticket) const {
  std::uint64_t base = 0;
  leveldb::Status s = ReadGlobalRevision(&base);
  if (!s.ok()) return s;

  const leveldb::Snapshot* raw = db_->GetSnapshot();
  if (raw == nullptr) {
    return leveldb::Status::IOError("dirreg: DB returned null snapshot");
  }

  ticket->range = range;
  ticket->base_revision = base;
  ticket->snapshot.reset(new ReadSnapshot(db_.get(), raw));
  ticket->token = EncodeToken(GenerateTokenId(), base, range);
  return leveldb::Status::OK();
}

// ---------------------------------------------------------------------------
// CommitReconciliation
// ---------------------------------------------------------------------------

leveldb::Status Registry::CommitReconciliation(
    const std::string& token, const std::vector<Change>& changes,
    UniqueConflict* conflict) {
  if (token.empty()) {
    return leveldb::Status::InvalidArgument(
        "dirreg: reconciliation token must not be empty");
  }
  if (changes.empty()) {
    return leveldb::Status::InvalidArgument(
        "dirreg: reconciliation commit must contain at least one change");
  }
  for (const Change& c : changes) {
    if (c.key.empty()) {
      return leveldb::Status::InvalidArgument(
          "dirreg: reconciliation change key must not be empty");
    }
  }

  std::lock_guard<std::mutex> lock(write_mu_);
  return CommitReconciliationLocked(token, changes, conflict);
}

leveldb::Status Registry::CommitReconciliationLocked(
    const std::string& token, const std::vector<Change>& changes,
    UniqueConflict* conflict) {
  // 1) 解析并校验凭据。
  std::string token_id;
  std::uint64_t base_revision = 0;
  ReconcileRange range;
  leveldb::Status s = DecodeToken(token, &token_id, &base_revision, &range);
  if (!s.ok()) return s;

  const std::vector<StoredChange> normalized = NormalizeChanges(changes);

  // 2) 幂等/凭据复用检查：W 记录存在说明该凭据已被一次成功更正消费。
  std::string existing_bytes;
  leveldb::Status ws =
      db_->Get(MakeReadOptions(nullptr), TicketRecordKey(token_id),
               &existing_bytes);
  if (ws.ok()) {
    TicketRecord existing;
    leveldb::Status ds = DecodeTicketRecord(existing_bytes, &existing);
    if (!ds.ok()) return ds;
    // 同一凭据重送同一批更正（规范化后逐字节一致）：返回首次的成功结果，
    // 不产生任何写入——下游只能读到一笔。
    if (SameNormalizedChanges(existing.changes, normalized) &&
        existing.range.begin == range.begin &&
        existing.range.end == range.end &&
        existing.base_revision == base_revision) {
      return leveldb::Status::OK();
    }
    return leveldb::Status::InvalidArgument(
        "dirreg: reconciliation token was already consumed by a different "
        "correction; each token can commit at most one batch");
  }
  if (!ws.IsNotFound()) return ws;

  // 3) 所有变更键必须落在对账区间内（参数错误优先于状态判定，保证调用方
  //    不会因为“区间恰好也被改过”而把越界请求误读成对账冲突）。
  for (const StoredChange& c : normalized) {
    if (!(c.key >= range.begin && c.key < range.end)) {
      return leveldb::Status::InvalidArgument(
          "dirreg: reconciliation change key is outside the ticket range: " +
          c.key);
    }
  }

  // 4) 区间修订扫描（线性化点）：任何 V(键) > base 都意味着凭据签发后
  //    有成功提交触及该键。V 与业务数据同批原子，扫描在写锁内进行，
  //    因此结果与并发写入有确定的先后关系。
  {
    std::unique_ptr<leveldb::Iterator> it(
        db_->NewIterator(MakeReadOptions(nullptr)));
    const std::string seek = RevisionKey(range.begin);
    const std::string limit = RevisionKey(range.end);
    for (it->Seek(seek); it->Valid(); it->Next()) {
      const leveldb::Slice raw_key = it->key();
      if (raw_key.size() < 1 || raw_key[0] != kNsRevision) break;
      if (raw_key.compare(leveldb::Slice(limit)) >= 0) break;

      const std::string user_key(raw_key.data() + 1, raw_key.size() - 1);
      if (!(user_key >= range.begin && user_key < range.end)) {
        return leveldb::Status::Corruption(
            "dirreg: internal revision key escaped its requested range");
      }
      std::uint64_t rev = 0;
      const std::string rev_bytes = it->value().ToString();
      if (!DecodeU64(rev_bytes, &rev)) {
        return leveldb::Status::Corruption(
            "dirreg: malformed per-key revision value");
      }
      if (rev > base_revision) {
        return ReconcileConflictStatus();
      }
    }
    if (!it->status().ok()) return it->status();
  }

  // 5) 构造原子更正批：业务数据 + 归属 + 唯一索引 + 修订 + 凭据记录 +
  //    订阅日志，全部在同一个 WriteBatch 中，要么整笔生效要么完全不生效。
  leveldb::WriteBatch batch;
  JournalCommit journal_commit;
  journal_commit.kind = JournalCommit::kNormal;
  journal_commit.changes.reserve(normalized.size());

  std::vector<IndexMutation> index_changes;
  index_changes.reserve(normalized.size());
  std::vector<std::string> affected_keys;
  affected_keys.reserve(normalized.size());

  for (const StoredChange& c : normalized) {
    affected_keys.push_back(c.key);
    if (c.op == Change::kPut) {
      batch.Put(UserKey(c.key), c.value);
      batch.Put(OwnerKey(c.key), Registry::NormalOwnerValue());
      index_changes.push_back(IndexMutation{c.key, true, c.value});
      journal_commit.changes.push_back(
          JournalChange{c.key, Change::kPut, c.value});
    } else {
      batch.Delete(UserKey(c.key));
      // 删除同样转移归属，与普通 Erase 语义一致。
      batch.Put(OwnerKey(c.key), Registry::NormalOwnerValue());
      index_changes.push_back(IndexMutation{c.key, false, std::string()});
      journal_commit.changes.push_back(
          JournalChange{c.key, Change::kDelete, std::string()});
    }
  }

  // 5a) 唯一反查业务规则：整笔终态唯一性校验，失败则整批丢弃（凭据未消费）。
  leveldb::Status is = ApplyUniqueIndex(&batch, index_changes, conflict);
  if (!is.ok()) return is;

  // 5b) 修订推进：本更正与普通业务提交一样使其他凭据按区间规则失效。
  std::uint64_t commit_revision = 0;
  leveldb::Status rs =
      BumpRevisions(&batch, affected_keys, &commit_revision);
  if (!rs.ok()) return rs;

  // 5c) 凭据消费记录与业务变更同批落盘：重送据此幂等，崩溃后据此判定
  //     “已生效”或“未发生（WAL 残缺 -> 无 W 记录）”。
  TicketRecord record;
  record.token_id = token_id;
  record.base_revision = base_revision;
  record.commit_revision = commit_revision;
  record.range = range;
  record.changes = normalized;
  batch.Put(TicketRecordKey(token_id), EncodeTicketRecord(record));

  // 5d) 订阅同步日志（若安装）：整批更正只产生一条提交记录。
  leveldb::Status js = AttachJournal(&batch, journal_commit);
  if (!js.ok()) return js;

  MaybeDelayBeforeReconcileWrite();
  s = db_->Write(MakeWriteOptions(), &batch);
  if (!s.ok()) return s;

  MaybeCrashAfterReconcileCommit(token_id);
  return leveldb::Status::OK();
}

}  // namespace dirreg
