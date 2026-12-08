// dirreg_sync.cc —— 订阅式持续同步层实现。
// 设计与正确性论证见 dirreg_sync.h 顶部注释与 dirreg/README.md。

#include "dirreg_sync.h"

#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "leveldb/db.h"
#include "leveldb/iterator.h"
#include "leveldb/options.h"
#include "leveldb/slice.h"
#include "leveldb/write_batch.h"

namespace dirreg {

namespace {

// ---- 同步命名空间首字节（与 U/O/B 及彼此均不冲突） ----
constexpr char kNsCommit = 'C';  // C + u64be(seq)      -> 提交记录
constexpr char kNsHead = 'J';    // J                   -> u64be(head_seq)
constexpr char kNsSub = 'S';     // S + sub_id          -> 订阅状态
constexpr char kNsFull = 'F';    // F + sub_id + NUL + u32be(page_no) -> 全量页
constexpr char kNsGc = 'G';      // G                   -> u64be(last_reclaimed_watermark)
constexpr char kNsUser = 'U';    // 与 dir_registry.cc 一致的业务键前缀

constexpr uint8_t kSyncVersion = 1;

// ---- 大端定长编码（用于键，保证序号/页号字典序 == 数值序） ----
void PutBe32(std::string* out, uint32_t v) {
  out->push_back(static_cast<char>((v >> 24) & 0xff));
  out->push_back(static_cast<char>((v >> 16) & 0xff));
  out->push_back(static_cast<char>((v >> 8) & 0xff));
  out->push_back(static_cast<char>(v & 0xff));
}

void PutBe64(std::string* out, uint64_t v) {
  for (int i = 7; i >= 0; --i) {
    out->push_back(static_cast<char>((v >> (8 * i)) & 0xff));
  }
}

uint64_t GetBe64(const char* p) {
  uint64_t v = 0;
  for (int i = 0; i < 8; ++i) {
    v = (v << 8) | static_cast<unsigned char>(p[i]);
  }
  return v;
}

std::string CommitKey(uint64_t seq) {
  std::string k(1, kNsCommit);
  PutBe64(&k, seq);
  return k;
}

std::string HeadKey() { return std::string(1, kNsHead); }

std::string GcCursorKey() { return std::string(1, kNsGc); }

std::string SubStateKey(const std::string& id) {
  std::string k(1, kNsSub);
  k += id;
  return k;
}

std::string FullPagePrefix(const std::string& id) {
  std::string k(1, kNsFull);
  k += id;
  k.push_back('\x00');
  return k;
}

std::string FullPageKey(const std::string& id, uint32_t page_no) {
  std::string k = FullPagePrefix(id);
  PutBe32(&k, page_no);
  return k;
}

uint32_t PageNoFromFullKey(const std::string& key) {
  const std::size_t off = key.size() - 4;
  const auto* p = reinterpret_cast<const unsigned char*>(key.data() + off);
  return (static_cast<uint32_t>(p[0]) << 24) |
         (static_cast<uint32_t>(p[1]) << 16) |
         (static_cast<uint32_t>(p[2]) << 8) |
         static_cast<uint32_t>(p[3]);
}

// ---- 带边界检查的小端长度前缀编解码（记录值） ----
class ByteWriter {
 public:
  void PutU8(uint8_t v) { buf_.push_back(static_cast<char>(v)); }
  void PutU32(uint32_t v) {
    buf_.push_back(static_cast<char>(v & 0xffu));
    buf_.push_back(static_cast<char>((v >> 8) & 0xffu));
    buf_.push_back(static_cast<char>((v >> 16) & 0xffu));
    buf_.push_back(static_cast<char>((v >> 24) & 0xffu));
  }
  void PutU64(uint64_t v) {
    for (int i = 0; i < 8; ++i) {
      buf_.push_back(static_cast<char>((v >> (8 * i)) & 0xffu));
    }
  }
  void PutBytes(const std::string& s) {
    PutU32(static_cast<uint32_t>(s.size()));
    buf_.append(s, 0, s.size());
  }
  const std::string& buf() const { return buf_; }
  std::string Take() { return std::move(buf_); }

 private:
  std::string buf_;
};

class ByteReader {
 public:
  explicit ByteReader(const std::string& buf) : buf_(buf) {}

  bool GetU8(uint8_t* out) {
    if (pos_ + 1 > buf_.size()) return false;
    *out = static_cast<uint8_t>(buf_[pos_]);
    pos_ += 1;
    return true;
  }
  bool GetU32(uint32_t* out) {
    if (pos_ + 4 > buf_.size()) return false;
    const auto* p = reinterpret_cast<const unsigned char*>(buf_.data() + pos_);
    *out = static_cast<uint32_t>(p[0]) | (static_cast<uint32_t>(p[1]) << 8) |
           (static_cast<uint32_t>(p[2]) << 16) |
           (static_cast<uint32_t>(p[3]) << 24);
    pos_ += 4;
    return true;
  }
  bool GetU64(uint64_t* out) {
    if (pos_ + 8 > buf_.size()) return false;
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) {
      v |= static_cast<uint64_t>(static_cast<unsigned char>(buf_[pos_ + i]))
           << (8 * i);
    }
    pos_ += 8;
    *out = v;
    return true;
  }
  bool GetBytes(std::string* out) {
    uint32_t n = 0;
    if (!GetU32(&n)) return false;
    if (static_cast<uint64_t>(pos_) + n > buf_.size()) return false;
    out->assign(buf_, pos_, n);
    pos_ += n;
    return true;
  }
  bool AtEnd() const { return pos_ == buf_.size(); }

 private:
  const std::string& buf_;
  std::size_t pos_ = 0;
};

struct CommitRecord {
  uint8_t kind = 0;  // JournalCommit::Kind
  std::string source_id;
  std::vector<SyncChange> changes;
};

std::string EncodeCommit(const CommitRecord& rec) {
  ByteWriter w;
  w.PutU8(kSyncVersion);
  w.PutU8(rec.kind);
  w.PutBytes(rec.source_id);
  w.PutU32(static_cast<uint32_t>(rec.changes.size()));
  for (const SyncChange& c : rec.changes) {
    w.PutBytes(c.key);
    w.PutU8(c.op == SyncChange::kDelete ? 1 : 0);
    w.PutBytes(c.value);
  }
  return w.Take();
}

leveldb::Status DecodeCommit(const std::string& bytes, CommitRecord* rec) {
  ByteReader r(bytes);
  uint8_t version = 0, kind = 0;
  if (!r.GetU8(&version) || version != kSyncVersion) {
    return leveldb::Status::Corruption("dirreg-sync: bad commit record version");
  }
  if (!r.GetU8(&kind) || kind > JournalCommit::kRollback) {
    return leveldb::Status::Corruption("dirreg-sync: bad commit kind");
  }
  rec->kind = kind;
  if (!r.GetBytes(&rec->source_id)) {
    return leveldb::Status::Corruption("dirreg-sync: truncated source id");
  }
  uint32_t n = 0;
  if (!r.GetU32(&n)) {
    return leveldb::Status::Corruption("dirreg-sync: truncated change count");
  }
  rec->changes.clear();
  rec->changes.reserve(n);
  for (uint32_t i = 0; i < n; ++i) {
    SyncChange c;
    uint8_t op = 0;
    if (!r.GetBytes(&c.key) || !r.GetU8(&op) || !r.GetBytes(&c.value)) {
      return leveldb::Status::Corruption("dirreg-sync: truncated change");
    }
    c.op = (op == 1) ? SyncChange::kDelete : SyncChange::kPut;
    if (c.op == SyncChange::kDelete) c.value.clear();
    rec->changes.push_back(std::move(c));
  }
  if (!r.AtEnd()) {
    return leveldb::Status::Corruption("dirreg-sync: trailing bytes in commit");
  }
  return leveldb::Status::OK();
}

std::string EncodeFullPage(uint32_t page_no,
                           const std::vector<SyncChange>& records) {
  ByteWriter w;
  w.PutU8(kSyncVersion);
  w.PutU32(page_no);
  w.PutU32(static_cast<uint32_t>(records.size()));
  for (const SyncChange& c : records) {
    w.PutBytes(c.key);
    w.PutBytes(c.value);  // 全量页只含当前存在的键，均为 put 视图
  }
  return w.Take();
}

leveldb::Status DecodeFullPage(const std::string& bytes, uint32_t* page_no,
                               std::vector<SyncChange>* records) {
  ByteReader r(bytes);
  uint8_t version = 0;
  if (!r.GetU8(&version) || version != kSyncVersion) {
    return leveldb::Status::Corruption("dirreg-sync: bad full page version");
  }
  if (!r.GetU32(page_no)) {
    return leveldb::Status::Corruption("dirreg-sync: truncated page no");
  }
  uint32_t n = 0;
  if (!r.GetU32(&n)) {
    return leveldb::Status::Corruption("dirreg-sync: truncated page count");
  }
  records->clear();
  records->reserve(n);
  for (uint32_t i = 0; i < n; ++i) {
    SyncChange c;
    c.op = SyncChange::kPut;
    if (!r.GetBytes(&c.key) || !r.GetBytes(&c.value)) {
      return leveldb::Status::Corruption("dirreg-sync: truncated page record");
    }
    records->push_back(std::move(c));
  }
  if (!r.AtEnd()) {
    return leveldb::Status::Corruption("dirreg-sync: trailing bytes in page");
  }
  return leveldb::Status::OK();
}

// ---- 订阅状态编解码 ----
//
// 状态结构在 SyncRegistry 内以嵌套类型 SubState 声明；这里用独立的
// 扁平结构承担编解码，避免头文件暴露内部布局。
struct StateBlob {
  std::string id;
  uint32_t page_size = 0;
  uint64_t base_commit = 0;
  uint64_t full_records = 0;
  uint64_t full_pages = 0;
  uint64_t ack_count = 0;
  bool ended = false;
  uint64_t created_micros = 0;
};

std::string EncodeStateBlob(const StateBlob& st) {
  ByteWriter w;
  w.PutU8(kSyncVersion);
  w.PutBytes(st.id);
  w.PutU32(st.page_size);
  w.PutU64(st.base_commit);
  w.PutU64(st.full_records);
  w.PutU64(st.full_pages);
  w.PutU64(st.ack_count);
  w.PutU8(st.ended ? 1 : 0);
  w.PutU64(st.created_micros);
  return w.Take();
}

leveldb::Status DecodeStateBlob(const std::string& bytes,
                                const std::string& expect_id,
                                StateBlob* st) {
  ByteReader r(bytes);
  uint8_t version = 0, ended = 0;
  if (!r.GetU8(&version) || version != kSyncVersion) {
    return leveldb::Status::Corruption("dirreg-sync: bad subscription version");
  }
  if (!r.GetBytes(&st->id) || st->id.empty()) {
    return leveldb::Status::Corruption("dirreg-sync: bad subscription id");
  }
  if (!expect_id.empty() && st->id != expect_id) {
    return leveldb::Status::Corruption("dirreg-sync: subscription id mismatch");
  }
  if (!r.GetU32(&st->page_size) || st->page_size == 0) {
    return leveldb::Status::Corruption("dirreg-sync: bad page_size");
  }
  if (!r.GetU64(&st->base_commit) || !r.GetU64(&st->full_records) ||
      !r.GetU64(&st->full_pages) || !r.GetU64(&st->ack_count)) {
    return leveldb::Status::Corruption("dirreg-sync: truncated state counters");
  }
  if (!r.GetU8(&ended) || !r.GetU64(&st->created_micros)) {
    return leveldb::Status::Corruption("dirreg-sync: truncated state tail");
  }
  st->ended = (ended != 0);
  if (!r.AtEnd()) {
    return leveldb::Status::Corruption("dirreg-sync: trailing bytes in state");
  }
  return leveldb::Status::OK();
}

// ---- Ack 令牌（自描述、确定性；序号即订阅内交付页序号） ----
std::string MakeToken(char tag, uint64_t ordinal) {
  return std::string("v1:") + std::string(1, tag) + ":" +
         std::to_string(ordinal);
}

std::string MakeIncToken(uint64_t ordinal, uint64_t seq) {
  return "v1:I:" + std::to_string(ordinal) + ":" + std::to_string(seq);
}

bool AllDigits(const std::string& s) {
  if (s.empty()) return false;
  for (char ch : s) {
    if (ch < '0' || ch > '9') return false;
  }
  return true;
}

uint64_t ParseDigits(const std::string& s) {
  uint64_t v = 0;
  for (char ch : s) v = v * 10 + static_cast<uint64_t>(ch - '0');
  return v;
}

// 解析令牌。成功时 tag 为 F/E/I，ordinal 为页序号；I 令牌额外给出 seq。
bool ParseToken(const std::string& token, char* tag, uint64_t* ordinal,
                uint64_t* seq) {
  std::vector<std::string> parts;
  std::size_t start = 0;
  while (true) {
    const std::size_t p = token.find(':', start);
    if (p == std::string::npos) {
      parts.push_back(token.substr(start));
      break;
    }
    parts.push_back(token.substr(start, p - start));
    start = p + 1;
  }
  if (parts.size() < 3 || parts[0] != "v1") return false;
  const std::string& tag_part = parts[1];
  if (tag_part.size() != 1) return false;
  const char tagc = tag_part[0];
  if (tagc != 'F' && tagc != 'E' && tagc != 'I') return false;
  if (!AllDigits(parts[2])) return false;
  const uint64_t ord = ParseDigits(parts[2]);
  if (tagc == 'I') {
    if (parts.size() != 4 || !AllDigits(parts[3])) return false;
    if (seq != nullptr) *seq = ParseDigits(parts[3]);
  } else {
    if (parts.size() != 3) return false;  // F/E 不允许额外字段
  }
  if (tag != nullptr) *tag = tagc;
  if (ordinal != nullptr) *ordinal = ord;
  return true;
}

uint64_t NowMicros() {
  using namespace std::chrono;
  return static_cast<uint64_t>(
      duration_cast<microseconds>(system_clock::now().time_since_epoch())
          .count());
}

std::string GenerateSubId() {
  char stack_anchor = 0;
  std::mt19937_64 rng(
      static_cast<uint64_t>(NowMicros()) ^
      static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&stack_anchor)) ^
      static_cast<uint64_t>(::getpid()));
  static const char hex[] = "0123456789abcdef";
  std::string id = "sub-";
  for (int i = 0; i < 8; ++i) {
    id.push_back(hex[(rng() >> (i * 4)) & 0xf]);
  }
  return id;
}

// 无 J 键时的兜底：扫描 C 命名空间求最大序号（正常路径下 J 与 C 同批）。
uint64_t ScanMaxCommitSeq(leveldb::DB* db) {
  uint64_t max_seq = 0;
  std::unique_ptr<leveldb::Iterator> it(
      db->NewIterator(leveldb::ReadOptions()));
  for (it->Seek(CommitKey(0)); it->Valid(); it->Next()) {
    const leveldb::Slice k = it->key();
    if (k.size() != 9 || k[0] != kNsCommit) break;
    max_seq = GetBe64(k.data() + 1);
  }
  return max_seq;
}

leveldb::Status DeleteKeysInBatches(leveldb::DB* db,
                                    const std::vector<std::string>& keys) {
  constexpr std::size_t kBatch = 2048;
  for (std::size_t i = 0; i < keys.size(); i += kBatch) {
    leveldb::WriteBatch b;
    const std::size_t end = std::min(keys.size(), i + kBatch);
    for (std::size_t j = i; j < end; ++j) b.Delete(keys[j]);
    leveldb::WriteOptions wo;
    wo.sync = false;  // 回收是维护操作：漏删只导致多保留，下次回收重试
    leveldb::Status s = db->Write(wo, &b);
    if (!s.ok()) return s;
  }
  return leveldb::Status::OK();
}

}  // namespace

// ---------------------------------------------------------------------------
// SyncJournal：把 C/J 键追加进 Registry 正在提交的同一个 WriteBatch。
// ---------------------------------------------------------------------------

class SyncJournal : public CommitJournal {
 public:
  explicit SyncJournal(uint64_t initial_head) : head_(initial_head) {}

  // 仅在 Registry 写串行锁内被 AttachCommit 递增；CreateSubscription
  // 在同一把锁内读取，因此无数据竞争。
  uint64_t head() const { return head_; }

  leveldb::Status AttachCommit(leveldb::WriteBatch* batch,
                               const JournalCommit& commit,
                               uint64_t* commit_seq) override {
    const uint64_t seq = head_ + 1;
    head_ = seq;

    CommitRecord rec;
    rec.kind = static_cast<uint8_t>(commit.kind);
    rec.source_id = commit.source_id;
    rec.changes.reserve(commit.changes.size());
    for (const JournalChange& jc : commit.changes) {
      SyncChange c;
      c.key = jc.key;
      c.op = (jc.op == Change::kDelete) ? SyncChange::kDelete
                                         : SyncChange::kPut;
      c.value = jc.value;
      rec.changes.push_back(std::move(c));
    }

    batch->Put(CommitKey(seq), EncodeCommit(rec));
    std::string head_value;
    PutBe64(&head_value, seq);
    batch->Put(HeadKey(), head_value);

    if (commit_seq != nullptr) *commit_seq = seq;
    return leveldb::Status::OK();
  }

 private:
  uint64_t head_;
};

// ---------------------------------------------------------------------------
// SyncChange 工厂
// ---------------------------------------------------------------------------

SyncChange SyncChange::Put(std::string key, std::string value) {
  SyncChange c;
  c.key = std::move(key);
  c.op = kPut;
  c.value = std::move(value);
  return c;
}

SyncChange SyncChange::Delete(std::string key) {
  SyncChange c;
  c.key = std::move(key);
  c.op = kDelete;
  return c;
}

// ---------------------------------------------------------------------------
// SyncRegistry::SubState（内部持久化状态）
// ---------------------------------------------------------------------------

struct SyncRegistry::SubState {
  std::string id;
  uint32_t page_size = 0;
  uint64_t base_commit = 0;
  uint64_t full_records = 0;
  uint64_t full_pages = 0;
  uint64_t ack_count = 0;
  bool ended = false;
  uint64_t created_micros = 0;

  StateBlob Blob() const {
    StateBlob b;
    b.id = id;
    b.page_size = page_size;
    b.base_commit = base_commit;
    b.full_records = full_records;
    b.full_pages = full_pages;
    b.ack_count = ack_count;
    b.ended = ended;
    b.created_micros = created_micros;
    return b;
  }

  static SubState FromBlob(const StateBlob& b) {
    SubState st;
    st.id = b.id;
    st.page_size = b.page_size;
    st.base_commit = b.base_commit;
    st.full_records = b.full_records;
    st.full_pages = b.full_pages;
    st.ack_count = b.ack_count;
    st.ended = b.ended;
    st.created_micros = b.created_micros;
    return st;
  }
};

// ---------------------------------------------------------------------------
// SyncRegistry 打开/关闭
// ---------------------------------------------------------------------------

SyncRegistry::SyncRegistry(std::unique_ptr<Registry> reg, std::string path,
                            Registry::Options options,
                            std::shared_ptr<SyncJournal> journal)
    : reg_(std::move(reg)),
      path_(std::move(path)),
      options_(std::move(options)),
      journal_(std::move(journal)) {}

SyncRegistry::~SyncRegistry() = default;

leveldb::Status SyncRegistry::Open(const std::string& db_path,
                                    std::unique_ptr<SyncRegistry>* out,
                                    const Registry::Options& options) {
  if (out == nullptr) {
    return leveldb::Status::InvalidArgument(
        "dirreg-sync: out parameter is null");
  }
  *out = nullptr;

  std::unique_ptr<Registry> reg;
  leveldb::Status s = Registry::Open(db_path, &reg, options);
  if (!s.ok()) return s;

  uint64_t head = 0;
  std::string head_raw;
  s = reg->raw_db()->Get(leveldb::ReadOptions(), HeadKey(), &head_raw);
  if (s.ok()) {
    if (head_raw.size() != 8) {
      return leveldb::Status::Corruption(
          "dirreg-sync: bad journal head value");
    }
    head = GetBe64(head_raw.data());
  } else if (s.IsNotFound()) {
    head = ScanMaxCommitSeq(reg->raw_db());
  } else {
    return s;
  }

  auto journal = std::make_shared<SyncJournal>(head);
  reg->SetCommitJournal(journal);

  std::unique_ptr<SyncRegistry> sr(new SyncRegistry(
      std::move(reg), db_path, options, std::move(journal)));
  *out = std::move(sr);
  return leveldb::Status::OK();
}

// ---- 业务提交委托（钩子已在 Registry 写路径内追加 C/J 键） ----

leveldb::Status SyncRegistry::Put(const std::string& key,
                                  const std::string& value,
                                  UniqueConflict* conflict) {
  return reg_->Put(key, value, conflict);
}

leveldb::Status SyncRegistry::Erase(const std::string& key,
                                    UniqueConflict* conflict) {
  return reg_->Erase(key, conflict);
}

leveldb::Status SyncRegistry::ImportBatch(
    const std::string& batch_id, const std::vector<Change>& changes,
    UniqueConflict* conflict) {
  return reg_->ImportBatch(batch_id, changes, conflict);
}

leveldb::Status SyncRegistry::RollbackBatch(
    const std::string& batch_id, RollbackResult* result,
    UniqueConflict* conflict) {
  return reg_->RollbackBatch(batch_id, result, conflict);
}

leveldb::Status SyncRegistry::JournalHead(uint64_t* head) const {
  if (head == nullptr) {
    return leveldb::Status::InvalidArgument("dirreg-sync: head out is null");
  }
  std::string raw;
  leveldb::Status s = raw_db()->Get(leveldb::ReadOptions(), HeadKey(), &raw);
  if (s.IsNotFound()) {
    *head = 0;
    return leveldb::Status::OK();
  }
  if (!s.ok()) return s;
  if (raw.size() != 8) {
    return leveldb::Status::Corruption("dirreg-sync: bad journal head value");
  }
  *head = GetBe64(raw.data());
  return leveldb::Status::OK();
}

// ---------------------------------------------------------------------------
// 订阅状态持久化
// ---------------------------------------------------------------------------

leveldb::Status SyncRegistry::LoadState(const std::string& id,
                                       SubState* st) const {
  std::string raw;
  leveldb::Status s = raw_db()->Get(leveldb::ReadOptions(), SubStateKey(id),
                                    &raw);
  if (!s.ok()) return s;
  StateBlob blob;
  s = DecodeStateBlob(raw, id, &blob);
  if (!s.ok()) return s;
  *st = SubState::FromBlob(blob);
  return leveldb::Status::OK();
}

leveldb::Status SyncRegistry::SaveState(const SubState& st, bool sync) {
  leveldb::WriteOptions wo;
  wo.sync = sync && options_.sync_writes;
  return raw_db()->Put(wo, SubStateKey(st.id), EncodeStateBlob(st.Blob()));
}

leveldb::Status SyncRegistry::LoadAllStates(
    std::vector<SubState>* states) const {
  states->clear();
  std::unique_ptr<leveldb::Iterator> it(
      raw_db()->NewIterator(leveldb::ReadOptions()));
  const std::string seek(1, kNsSub);
  for (it->Seek(seek); it->Valid(); it->Next()) {
    const leveldb::Slice k = it->key();
    if (k.size() < 1 || k[0] != kNsSub) break;
    const std::string id(k.data() + 1, k.size() - 1);
    StateBlob blob;
    leveldb::Status ds =
        DecodeStateBlob(it->value().ToString(), id, &blob);
    if (!ds.ok()) return ds;
    states->push_back(SubState::FromBlob(blob));
  }
  return it->status();
}

SubProgress SyncRegistry::MakeProgress(const SubState& st, uint64_t head) {
  SubProgress p;
  p.id = st.id;
  p.page_size = st.page_size;
  p.base_commit = st.base_commit;
  p.full_records = st.full_records;
  p.full_pages = st.full_pages;
  p.ack_count = st.ack_count;
  p.ended = st.ended;
  p.head_commit = head;
  p.marker_acked = st.ack_count > st.full_pages;
  if (st.ack_count <= st.full_pages) {
    // 仍在全量数据页/结束标识区域；进入增量后的第一条 seq = base+1。
    p.next_commit_seq = st.base_commit + 1;
    p.caught_up = false;  // 尚未开始增量，不报告 idle
  } else {
    p.next_commit_seq = st.base_commit + (st.ack_count - st.full_pages);
    p.caught_up = (p.next_commit_seq > head);
  }
  return p;
}

leveldb::Status SyncRegistry::GetSubscription(const std::string& sub_id,
                                              SubProgress* progress) const {
  if (progress == nullptr) {
    return leveldb::Status::InvalidArgument(
        "dirreg-sync: progress out is null");
  }
  SubState st;
  leveldb::Status s = LoadState(sub_id, &st);
  if (!s.ok()) return s;
  uint64_t head = 0;
  s = JournalHead(&head);
  if (!s.ok()) return s;
  *progress = MakeProgress(st, head);
  return leveldb::Status::OK();
}

leveldb::Status SyncRegistry::ListSubscriptions(
    std::vector<SubProgress>* subs) {
  if (subs == nullptr) {
    return leveldb::Status::InvalidArgument(
        "dirreg-sync: subs out is null");
  }
  std::vector<SubState> states;
  leveldb::Status s = LoadAllStates(&states);
  if (!s.ok()) return s;
  uint64_t head = 0;
  s = JournalHead(&head);
  if (!s.ok()) return s;
  subs->clear();
  subs->reserve(states.size());
  for (const SubState& st : states) {
    subs->push_back(MakeProgress(st, head));
  }
  return leveldb::Status::OK();
}

// ---------------------------------------------------------------------------
// 创建订阅（全量时点物化）
// ---------------------------------------------------------------------------

leveldb::Status SyncRegistry::CreateSubscription(uint32_t page_size,
                                                 std::string* sub_id) {
  if (page_size == 0) {
    return leveldb::Status::InvalidArgument(
        "dirreg-sync: page_size must be >= 1");
  }
  return CreateSubscription(GenerateSubId(), page_size, sub_id);
}

leveldb::Status SyncRegistry::CreateSubscription(
    const std::string& requested_id, uint32_t page_size,
    std::string* sub_id) {
  if (sub_id == nullptr) {
    return leveldb::Status::InvalidArgument(
        "dirreg-sync: sub_id out is null");
  }
  if (requested_id.empty()) {
    return leveldb::Status::InvalidArgument(
        "dirreg-sync: subscription id must not be empty");
  }
  if (requested_id.find('\0') != std::string::npos) {
    return leveldb::Status::InvalidArgument(
        "dirreg-sync: subscription id must not contain NUL");
  }
  if (page_size == 0) {
    return leveldb::Status::InvalidArgument(
        "dirreg-sync: page_size must be >= 1");
  }
  *sub_id = requested_id;

  // 已存在同 ID 订阅：幂等返回（崩溃在创建应答后重连的场景）。
  SubState existing;
  leveldb::Status s = LoadState(requested_id, &existing);
  if (s.ok()) {
    if (existing.page_size != page_size) {
      return leveldb::Status::InvalidArgument(
          "dirreg-sync: subscription '" + requested_id +
          "' already exists with a different page_size");
    }
    return leveldb::Status::OK();
  }
  if (!s.IsNotFound()) return s;

  // 捕获创建边界：与所有业务提交共用 Registry 写串行锁。锁内先读日志高水位
  // （由同一把锁保护的 SyncJournal 计数），再取 LevelDB 快照；期间不可能
  // 有业务提交完成，因此全量快照恰好包含 base 号提交、且不含其后的提交。
  uint64_t base = 0;
  const leveldb::Snapshot* snapshot = nullptr;
  {
    std::lock_guard<std::mutex> lock(reg_->write_mutex());
    base = journal_->head();
    snapshot = reg_->raw_db()->GetSnapshot();
  }
  if (snapshot == nullptr) {
    return leveldb::Status::IOError("dirreg-sync: GetSnapshot returned null");
  }

  // 基于快照按业务键字节序扫描，切分为每页至多 page_size 条，逐页编码并
  // 与订阅状态一起放入同一个 WriteBatch 原子落盘。物化后全量视图不再依赖
  // 内存中的 LevelDB 快照，进程重开后页内容依然逐字节一致。
  leveldb::WriteBatch create_batch;
  uint64_t total_records = 0;
  uint32_t page_no = 0;
  std::vector<SyncChange> page_records;

  {
    leveldb::ReadOptions ro;
    ro.snapshot = snapshot;
    std::unique_ptr<leveldb::Iterator> it(
        reg_->raw_db()->NewIterator(ro));
    const std::string seek_target(1, kNsUser);
    it->Seek(seek_target);
    for (; it->Valid(); it->Next()) {
      const leveldb::Slice k = it->key();
      if (k.size() < 1 || k[0] != kNsUser) break;  // 离开 U 命名空间
      SyncChange c;
      c.key.assign(k.data() + 1, k.size() - 1);
      const leveldb::Slice v = it->value();
      c.value.assign(v.data(), v.size());
      page_records.push_back(std::move(c));
      ++total_records;
      if (page_records.size() == static_cast<std::size_t>(page_size)) {
        create_batch.Put(FullPageKey(requested_id, page_no),
                         EncodeFullPage(page_no, page_records));
        ++page_no;
        page_records.clear();
      }
    }
    s = it->status();
  }
  reg_->raw_db()->ReleaseSnapshot(snapshot);
  if (!s.ok()) return s;

  if (!page_records.empty()) {
    create_batch.Put(FullPageKey(requested_id, page_no),
                     EncodeFullPage(page_no, page_records));
    ++page_no;
  }
  const uint64_t full_pages = page_no;

  SubState st;
  st.id = requested_id;
  st.page_size = page_size;
  st.base_commit = base;
  st.full_records = total_records;
  st.full_pages = full_pages;
  st.ack_count = 0;
  st.ended = false;
  st.created_micros = NowMicros();
  create_batch.Put(SubStateKey(requested_id), EncodeStateBlob(st.Blob()));

  leveldb::WriteOptions wo;
  wo.sync = options_.sync_writes;
  s = reg_->raw_db()->Write(wo, &create_batch);
  if (!s.ok()) return s;

  return leveldb::Status::OK();
}

leveldb::Status SyncRegistry::OpenSubscription(
    const std::string& sub_id, std::unique_ptr<Subscription>* sub) {
  if (sub == nullptr) {
    return leveldb::Status::InvalidArgument(
        "dirreg-sync: sub out parameter is null");
  }
  SubState st;
  leveldb::Status s = LoadState(sub_id, &st);
  if (!s.ok()) return s;
  sub->reset(new Subscription(this, sub_id));
  return leveldb::Status::OK();
}

// ---------------------------------------------------------------------------
// 分页读取
// ---------------------------------------------------------------------------

leveldb::Status SyncRegistry::BuildPage(const SubState& st, uint64_t ordinal,
                                       SyncPage* page) const {
  page->sub_id = st.id;
  page->ordinal = ordinal;
  page->token.clear();
  page->commit_seq = 0;
  page->page_size = st.page_size;
  page->full_records = st.full_records;
  page->full_pages = st.full_pages;
  page->ack_count = st.ack_count;
  page->changes.clear();

  uint64_t head = 0;
  leveldb::Status hs = JournalHead(&head);
  if (!hs.ok()) return hs;
  page->latest_seq = head;

  if (ordinal < st.full_pages) {
    // 全量数据页：内容来自创建时物化的持久页记录，重放逐字节一致。
    std::string raw;
    leveldb::Status s = raw_db()->Get(
        leveldb::ReadOptions(), FullPageKey(st.id, static_cast<uint32_t>(ordinal)),
        &raw);
    if (s.IsNotFound()) {
      return leveldb::Status::Corruption(
          "dirreg-sync: materialized full page missing: sub=" + st.id +
          " page=" + std::to_string(ordinal));
    }
    if (!s.ok()) return s;
    uint32_t decoded_no = 0;
    leveldb::Status ds = DecodeFullPage(raw, &decoded_no, &page->changes);
    if (!ds.ok()) return ds;
    if (decoded_no != ordinal) {
      return leveldb::Status::Corruption(
          "dirreg-sync: full page ordinal mismatch");
    }
    page->kind = SyncPage::kFull;
    page->token = MakeToken('F', ordinal);
    return leveldb::Status::OK();
  }

  if (ordinal == st.full_pages) {
    // 明确的全量阶段结束标识页。
    page->kind = SyncPage::kFullEnd;
    page->token = MakeToken('E', ordinal);
    return leveldb::Status::OK();
  }

  // 增量页：页序号与提交位置的映射为 seq = base_commit + ordinal - P。
  const uint64_t seq = st.base_commit + (ordinal - st.full_pages);
  page->commit_seq = seq;

  std::string raw;
  leveldb::Status s =
      raw_db()->Get(leveldb::ReadOptions(), CommitKey(seq), &raw);
  if (s.ok()) {
    CommitRecord rec;
    leveldb::Status ds = DecodeCommit(raw, &rec);
    if (!ds.ok()) return ds;
    page->kind = SyncPage::kIncremental;
    page->token = MakeIncToken(ordinal, seq);
    page->changes = std::move(rec.changes);  // 可能为空（空变更提交）
    return leveldb::Status::OK();
  }
  if (s.IsNotFound()) {
    if (seq > head) {
      // 已读到当时最新提交：暂时无新变更。
      page->kind = SyncPage::kIdle;
      page->commit_seq = 0;
      return leveldb::Status::OK();
    }
    // seq <= head 却找不到记录：说明回收水位算错或存储损坏；正常机制下
    // 活跃订阅未确认的提交绝不可能被清理。
    return leveldb::Status::Corruption(
        "dirreg-sync: commit record missing below head: seq=" +
        std::to_string(seq) + " head=" + std::to_string(head));
  }
  return s;
}

leveldb::Status SyncRegistry::ReadPage(const std::string& sub_id,
                                      SyncPage* page) {
  if (page == nullptr) {
    return leveldb::Status::InvalidArgument(
        "dirreg-sync: page out parameter is null");
  }
  SubState st;
  leveldb::Status s = LoadState(sub_id, &st);
  if (!s.ok()) return s;
  if (st.ended) {
    return leveldb::Status::InvalidArgument(
        "dirreg-sync: subscription '" + sub_id + "' has ended");
  }
  // 交付位置永远是已确认页数所指的下一页；重复读取未确认页得到同一页。
  return BuildPage(st, st.ack_count, page);
}

// ---------------------------------------------------------------------------
// 确认进度
// ---------------------------------------------------------------------------

leveldb::Status SyncRegistry::Ack(const std::string& sub_id,
                                  const std::string& token,
                                  AckResult* result) {
  std::lock_guard<std::mutex> state_lock(state_mu_);
  SubState st;
  leveldb::Status s = LoadState(sub_id, &st);
  if (!s.ok()) return s;
  if (st.ended) {
    return leveldb::Status::InvalidArgument(
        "dirreg-sync: subscription '" + sub_id + "' has ended");
  }

  char tag = 0;
  uint64_t ordinal = 0;
  uint64_t tok_seq = 0;
  if (!ParseToken(token, &tag, &ordinal, &tok_seq)) {
    return leveldb::Status::InvalidArgument(
        "dirreg-sync: malformed ack token: " + token);
  }

  if (ordinal < st.ack_count) {
    // 重复确认：该页早已确认并推进；幂等返回，绝不改动进度、不跳过后续。
    if (result != nullptr) {
      result->ack_count = st.ack_count;
      result->duplicate = true;
    }
    return leveldb::Status::OK();
  }
  if (ordinal > st.ack_count) {
    // 未交付的位置不能被确认（停等协议下只可能确认当前页）。
    return leveldb::Status::InvalidArgument(
        "dirreg-sync: cannot ack undelivered page ordinal " +
        std::to_string(ordinal) + " (next expected " +
        std::to_string(st.ack_count) + ")");
  }

  // ordinal == ack_count：校验令牌身份与服务器当前应交付页完全一致。
  char expected_tag;
  uint64_t expected_seq = 0;
  if (ordinal < st.full_pages) {
    expected_tag = 'F';
  } else if (ordinal == st.full_pages) {
    expected_tag = 'E';
  } else {
    expected_tag = 'I';
    expected_seq = st.base_commit + (ordinal - st.full_pages);
  }
  if (tag != expected_tag) {
    return leveldb::Status::InvalidArgument(
        "dirreg-sync: ack token kind mismatch for ordinal " +
        std::to_string(ordinal));
  }
  if (tag == 'I' && tok_seq != expected_seq) {
    return leveldb::Status::InvalidArgument(
        "dirreg-sync: ack token commit seq mismatch");
  }
  if (tag == 'I') {
    // 双保险：被确认的增量记录必须真实存在。
    std::string raw;
    leveldb::Status gs =
        raw_db()->Get(leveldb::ReadOptions(), CommitKey(expected_seq), &raw);
    if (!gs.ok()) return gs;
  }

  st.ack_count = ordinal + 1;
  s = SaveState(st, /*sync=*/true);
  if (!s.ok()) return s;

  if (result != nullptr) {
    result->ack_count = st.ack_count;
    result->duplicate = false;
  }
  return leveldb::Status::OK();
}

leveldb::Status SyncRegistry::EndSubscription(const std::string& sub_id) {
  std::lock_guard<std::mutex> state_lock(state_mu_);
  SubState st;
  leveldb::Status s = LoadState(sub_id, &st);
  if (!s.ok()) return s;
  if (st.ended) return leveldb::Status::OK();  // 结束幂等
  st.ended = true;
  return SaveState(st, /*sync=*/true);
}

// ---------------------------------------------------------------------------
// 历史回收与维护
// ---------------------------------------------------------------------------

leveldb::Status SyncRegistry::ReclaimHistory(
    uint64_t* deleted_commit_records, uint64_t* deleted_full_pages) {
  std::vector<SubState> states;
  leveldb::Status s = LoadAllStates(&states);
  if (!s.ok()) return s;

  uint64_t head = 0;
  s = JournalHead(&head);
  if (!s.ok()) return s;

  // 全局可清理提交水位 = 所有订阅“已不再需要的最大 seq”的最小值。
  // 对每个订阅：
  //   * 已结束            -> 全部 C 都可清理（阈值 head）；
  //   * 仍在全量/标识区域  -> 它只需要 base_commit 之后的 C，
  //                           故 ≤ base_commit 的 C 对它无用（阈值 base）；
  //   * 已进入增量        -> ack_count=N 表示序号 < N 的页已确认，
  //                           已确认的最大提交 seq = base + N - P - 1。
  uint64_t watermark = head;
  if (!states.empty()) {
    watermark = std::numeric_limits<uint64_t>::max();
    for (const SubState& st : states) {
      uint64_t threshold;
      if (st.ended) {
        threshold = head;
      } else if (st.ack_count <= st.full_pages) {
        threshold = st.base_commit;
      } else {
        threshold = st.base_commit + st.ack_count - st.full_pages - 1;
      }
      if (threshold < watermark) watermark = threshold;
    }
  }
  if (watermark > head) watermark = head;  // 防御

  // 持久化的回收游标 G：全局安全水位随订阅推进/结束单调不减（新订阅的
  // 边界 base 不小于当前 head，不可能拉低水位）。因此本次只删除
  // (gc_cursor, watermark] 区间，返回值即本次实际清除的提交记录数；
  // 游标更新与删除一样是维护性写，丢失只会导致下次幂等重删。
  uint64_t gc_cursor = 0;
  std::string gc_raw;
  s = raw_db()->Get(leveldb::ReadOptions(), GcCursorKey(), &gc_raw);
  if (s.ok()) {
    if (gc_raw.size() != 8) {
      return leveldb::Status::Corruption("dirreg-sync: bad gc cursor value");
    }
    gc_cursor = GetBe64(gc_raw.data());
  } else if (!s.IsNotFound()) {
    return s;
  }

  uint64_t deleted_commits = 0;
  if (watermark > gc_cursor) {
    const uint64_t first = gc_cursor + 1;
    constexpr uint64_t kSeqChunk = 4096;
    for (uint64_t lo = first; lo <= watermark; lo += kSeqChunk) {
      const uint64_t hi = std::min(watermark, lo + kSeqChunk - 1);
      leveldb::WriteBatch b;
      for (uint64_t seq = lo; seq <= hi; ++seq) {
        b.Delete(CommitKey(seq));
      }
      leveldb::WriteOptions wo;
      wo.sync = false;
      s = raw_db()->Write(wo, &b);
      if (!s.ok()) return s;
      deleted_commits += (hi - lo + 1);
    }
    std::string cursor_value;
    PutBe64(&cursor_value, watermark);
    leveldb::WriteOptions wo;
    wo.sync = false;
    s = raw_db()->Put(wo, GcCursorKey(), cursor_value);
    if (!s.ok()) return s;
  }

  // 全量页回收：已结束订阅删全部 F 页；活跃订阅只删已确认的数据页
  // （page_no < ack_count）。当前未确认页（page_no == ack_count）保留。
  uint64_t deleted_pages = 0;
  for (const SubState& st : states) {
    const std::string prefix = FullPagePrefix(st.id);
    const leveldb::Slice prefix_slice(prefix);
    std::vector<std::string> to_delete;
    std::unique_ptr<leveldb::Iterator> it(
        raw_db()->NewIterator(leveldb::ReadOptions()));
    it->Seek(prefix);
    for (; it->Valid(); it->Next()) {
      const leveldb::Slice k = it->key();
      if (!k.starts_with(prefix_slice)) break;
      if (k.size() != prefix.size() + 4) {
        return leveldb::Status::Corruption(
            "dirreg-sync: unexpected full page key length");
      }
      const uint32_t page_no = PageNoFromFullKey(k.ToString());
      if (st.ended || static_cast<uint64_t>(page_no) < st.ack_count) {
        to_delete.push_back(k.ToString());
      }
    }
    s = it->status();
    if (!s.ok()) return s;
    s = DeleteKeysInBatches(raw_db(), to_delete);
    if (!s.ok()) return s;
    deleted_pages += static_cast<uint64_t>(to_delete.size());
  }

  if (deleted_commit_records != nullptr) {
    *deleted_commit_records = deleted_commits;
  }
  if (deleted_full_pages != nullptr) {
    *deleted_full_pages = deleted_pages;
  }
  return leveldb::Status::OK();
}

void SyncRegistry::CompactAll() { reg_->CompactAll(); }

leveldb::Status SyncRegistry::Maintenance(uint64_t* deleted_commit_records,
                                         uint64_t* deleted_full_pages) {
  leveldb::Status s =
      ReclaimHistory(deleted_commit_records, deleted_full_pages);
  if (!s.ok()) return s;
  CompactAll();
  return leveldb::Status::OK();
}

// ---------------------------------------------------------------------------
// Subscription 句柄
// ---------------------------------------------------------------------------

Subscription::Subscription(SyncRegistry* owner, std::string id)
    : owner_(owner), id_(std::move(id)) {}

Subscription::~Subscription() = default;

leveldb::Status Subscription::ReadPage(SyncPage* page) {
  std::lock_guard<std::mutex> lock(mu_);
  return owner_->ReadPage(id_, page);
}

leveldb::Status Subscription::Ack(const std::string& token,
                                  AckResult* result) {
  std::lock_guard<std::mutex> lock(mu_);
  return owner_->Ack(id_, token, result);
}

leveldb::Status Subscription::End() {
  std::lock_guard<std::mutex> lock(mu_);
  return owner_->EndSubscription(id_);
}

leveldb::Status Subscription::Progress(SubProgress* progress) {
  std::lock_guard<std::mutex> lock(mu_);
  return owner_->GetSubscription(id_, progress);
}

// ---------------------------------------------------------------------------
// SyncReplicator：把订阅流应用到下游副本 Registry
// ---------------------------------------------------------------------------

SyncReplicator::SyncReplicator(SyncRegistry* source, std::string sub_id,
                               Registry* target)
    : src_(source), sub_id_(std::move(sub_id)), dst_(target) {}

leveldb::Status SyncReplicator::Step(bool* applied, SyncPage* page_out) {
  if (applied == nullptr) {
    return leveldb::Status::InvalidArgument(
        "dirreg-sync: applied out parameter is null");
  }
  *applied = false;

  SyncPage page;
  leveldb::Status s = src_->ReadPage(sub_id_, &page);
  if (!s.ok()) return s;
  if (page_out != nullptr) *page_out = page;
  if (page.kind == SyncPage::kIdle) {
    return leveldb::Status::OK();
  }

  // 先幂等应用到下游副本，再确认源进度。重复交付同一页时重放结果相同。
  // dst_ 为空时为“只消费+确认”模式（不落副本）。
  if (dst_ != nullptr) {
    for (const SyncChange& c : page.changes) {
      if (c.op == SyncChange::kPut) {
        s = dst_->Put(c.key, c.value);
      } else {
        s = dst_->Erase(c.key);
      }
      if (!s.ok()) return s;
    }
  }

  AckResult ack;
  s = src_->Ack(sub_id_, page.token, &ack);
  if (!s.ok()) return s;
  *applied = true;
  return leveldb::Status::OK();
}

leveldb::Status SyncReplicator::RunUntilIdle(uint64_t* processed,
                                             int64_t max_pages) {
  uint64_t n = 0;
  while (max_pages < 0 || n < static_cast<uint64_t>(max_pages)) {
    bool applied = false;
    leveldb::Status s = Step(&applied);
    if (!s.ok()) return s;
    if (!applied) break;  // kIdle
    ++n;
  }
  if (processed != nullptr) *processed = n;
  return leveldb::Status::OK();
}

}  // namespace dirreg
