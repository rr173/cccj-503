// dir_registry.cc —— 目录登记系统核心实现
// 设计与正确性论证见 dir_registry.h 顶部注释与 README.md。

#include "dir_registry.h"

#include <unistd.h>
#include <sys/stat.h>
#include <sys/types.h>

#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "leveldb/db.h"
#include "leveldb/iterator.h"
#include "leveldb/options.h"
#include "leveldb/slice.h"
#include "leveldb/write_batch.h"

namespace dirreg {

namespace {

// ---- 内部键命名空间首字节（与业务键完全隔离，业务键可为任意字节串） ----
constexpr char kNsUser = 'U';  // U + user_key -> 业务值
constexpr char kNsOwner = 'O'; // O + user_key -> 键归属标记
constexpr char kNsBatch = 'B'; // B + batch_id -> 批次记录

// ---- 归属标记（存于 owner 键的值中） ----
// 普通业务写入的归属。
constexpr char kOwnerNormalTag = '\x00';
// 导入批次归属：'\x01' + batch_id。
constexpr char kOwnerBatchTag = '\x01';
// 兜底撤回标记（仅当批次导入时该键没有任何归属记录时使用）。
constexpr char kOwnerRollbackTag = '\x02';

std::string BatchOwnerValue(const std::string& batch_id) {
  std::string v;
  v.reserve(batch_id.size() + 1);
  v.push_back(kOwnerBatchTag);
  v += batch_id;
  return v;
}

// ---------------------------------------------------------------------------
// 极简、带边界检查的二进制编解码（长度前缀字符串，小端定长整数）。
// 批次记录只由本库读写；版本号 + 严格校验保证损坏/截断可被发现。
// ---------------------------------------------------------------------------

class ByteWriter {
 public:
  void PutU8(uint8_t v) { buf_.push_back(static_cast<char>(v)); }

  void PutU32(uint32_t v) {
    buf_.push_back(static_cast<char>(v & 0xffu));
    buf_.push_back(static_cast<char>((v >> 8) & 0xffu));
    buf_.push_back(static_cast<char>((v >> 16) & 0xffu));
    buf_.push_back(static_cast<char>((v >> 24) & 0xffu));
  }

  void PutBytes(const std::string& s) {
    PutU32(static_cast<uint32_t>(s.size()));
    buf_.append(s, 0, s.size());
  }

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

// ---- 持久化记录结构 ----

struct UndoEntry {
  std::string key;
  Change::Op final_op = Change::kPut;  // 批次内该键最后一条变更的类型
  std::string new_value;               // 批次写入的值（kPut 时）
  bool prev_exists = false;            // 批次写入前该键是否存在
  std::string prev_value;              // 批次写入前的值（prev_exists 时有效）
  std::string prev_owner;             // 批次写入前的归属标记（空=无归属记录）
};

struct RollbackRecord {
  bool done = false;
  std::vector<std::string> restored;
  std::vector<std::string> preserved;
};

struct BatchRecord {
  std::string batch_id;
  std::vector<UndoEntry> entries;
  RollbackRecord rollback;
};

constexpr uint8_t kRecordVersion = 1;

std::string EncodeBatchRecord(const BatchRecord& rec) {
  ByteWriter w;
  w.PutU8(kRecordVersion);
  w.PutBytes(rec.batch_id);
  w.PutU32(static_cast<uint32_t>(rec.entries.size()));
  for (const UndoEntry& e : rec.entries) {
    w.PutBytes(e.key);
    w.PutU8(e.final_op == Change::kDelete ? 1 : 0);
    w.PutBytes(e.new_value);
    w.PutU8(e.prev_exists ? 1 : 0);
    w.PutBytes(e.prev_value);
    w.PutBytes(e.prev_owner);
  }
  w.PutU8(rec.rollback.done ? 1 : 0);
  if (rec.rollback.done) {
    w.PutU32(static_cast<uint32_t>(rec.rollback.restored.size()));
    for (const std::string& k : rec.rollback.restored) w.PutBytes(k);
    w.PutU32(static_cast<uint32_t>(rec.rollback.preserved.size()));
    for (const std::string& k : rec.rollback.preserved) w.PutBytes(k);
  }
  return w.Take();
}

leveldb::Status DecodeBatchRecord(const std::string& bytes, BatchRecord* rec) {
  ByteReader r(bytes);
  uint8_t version = 0;
  if (!r.GetU8(&version) || version != kRecordVersion) {
    return leveldb::Status::Corruption("dirreg: unsupported batch record version");
  }
  if (!r.GetBytes(&rec->batch_id) || rec->batch_id.empty()) {
    return leveldb::Status::Corruption("dirreg: bad batch id in record");
  }
  uint32_t n = 0;
  if (!r.GetU32(&n)) return leveldb::Status::Corruption("dirreg: truncated entry count");
  rec->entries.clear();
  rec->entries.reserve(n);
  for (uint32_t i = 0; i < n; ++i) {
    UndoEntry e;
    uint8_t op = 0;
    uint8_t prev_exists = 0;
    if (!r.GetBytes(&e.key) || !r.GetU8(&op) || !r.GetBytes(&e.new_value) ||
        !r.GetU8(&prev_exists) || !r.GetBytes(&e.prev_value) ||
        !r.GetBytes(&e.prev_owner)) {
      return leveldb::Status::Corruption("dirreg: truncated undo entry");
    }
    e.final_op = (op == 1) ? Change::kDelete : Change::kPut;
    e.prev_exists = (prev_exists != 0);
    if (!e.prev_exists) e.prev_value.clear();
    rec->entries.push_back(std::move(e));
  }
  uint8_t rb_done = 0;
  if (!r.GetU8(&rb_done)) {
    return leveldb::Status::Corruption("dirreg: truncated rollback flag");
  }
  rec->rollback = RollbackRecord();
  rec->rollback.done = (rb_done != 0);
  if (rec->rollback.done) {
    uint32_t nr = 0, np = 0;
    if (!r.GetU32(&nr)) return leveldb::Status::Corruption("dirreg: truncated restored count");
    rec->rollback.restored.resize(nr);
    for (uint32_t i = 0; i < nr; ++i) {
      if (!r.GetBytes(&rec->rollback.restored[i])) {
        return leveldb::Status::Corruption("dirreg: truncated restored key");
      }
    }
    if (!r.GetU32(&np)) return leveldb::Status::Corruption("dirreg: truncated preserved count");
    rec->rollback.preserved.resize(np);
    for (uint32_t i = 0; i < np; ++i) {
      if (!r.GetBytes(&rec->rollback.preserved[i])) {
        return leveldb::Status::Corruption("dirreg: truncated preserved key");
      }
    }
  }
  if (!r.AtEnd()) {
    return leveldb::Status::Corruption("dirreg: trailing bytes in batch record");
  }
  return leveldb::Status::OK();
}

// 递归创建目录（已存在视为成功）。
leveldb::Status EnsureDirectory(const std::string& path) {
  if (path.empty()) {
    return leveldb::Status::InvalidArgument("dirreg: empty db path");
  }
  std::string cur;
  cur.reserve(path.size());
  for (std::size_t i = 0; i < path.size(); ++i) {
    cur.push_back(path[i]);
    const bool at_end = (i + 1 == path.size());
    if (path[i] == '/' || at_end) {
      if (cur.size() == 1 && cur[0] == '/') continue;  // 根目录
      if (::mkdir(cur.c_str(), 0755) != 0 && errno != EEXIST) {
        return leveldb::Status::IOError(cur, std::strerror(errno));
      }
    }
  }
  return leveldb::Status::OK();
}

RollbackResult MakeResult(const std::string& batch_id,
                          const RollbackRecord& rec) {
  RollbackResult out;
  out.batch_id = batch_id;
  out.restored = rec.restored;
  out.preserved = rec.preserved;
  return out;
}

// 测试专用崩溃注入：撤回事务已成功提交（含结果标记）但调用方尚未拿到应答时，
// 模拟进程被杀死。默认关闭；仅当环境变量 DIRREG_CRASH_AFTER_ROLLBACK_COMMIT=1。
// 这用于确定性验证“已生效但应答丢失 -> 重送得到与生效结果完全一致的应答”。
void MaybeCrashAfterRollbackCommit(const std::string& batch_id) {
  const char* flag = std::getenv("DIRREG_CRASH_AFTER_ROLLBACK_COMMIT");
  if (flag != nullptr && flag[0] == '1') {
    std::fprintf(stderr,
                 "[dirreg][crash-inject] rollback of batch '%s' committed; "
                 "exiting before response\n",
                 batch_id.c_str());
    std::fflush(stderr);
    _exit(137);
  }
}

// 测试专用：普通 Put 事务（含唯一索引 R 变更与同步日志钩子）已提交、
// 但应答尚未返回时杀死进程。用于验证“应答丢失但状态/反查是同一完整结果”。
void MaybeCrashAfterPutCommit(const std::string& key) {
  const char* flag = std::getenv("DIRREG_CRASH_AFTER_PUT_COMMIT");
  if (flag != nullptr && flag[0] == '1') {
    std::fprintf(stderr,
                 "[dirreg][crash-inject] Put key '%s' committed; exiting "
                 "before response\n",
                 key.c_str());
    std::fflush(stderr);
    _exit(137);
  }
}

}  // namespace

// ---------------------------------------------------------------------------
// ReadSnapshot
// ---------------------------------------------------------------------------

ReadSnapshot::~ReadSnapshot() {
  if (db_ != nullptr && snapshot_ != nullptr) {
    db_->ReleaseSnapshot(snapshot_);
  }
}

// ---------------------------------------------------------------------------
// Registry
// ---------------------------------------------------------------------------

Registry::Registry(std::unique_ptr<leveldb::DB> db, std::string path,
                   Options options)
    : db_(std::move(db)), path_(std::move(path)), options_(std::move(options)) {}

leveldb::Status Registry::Open(const std::string& db_path,
                               std::unique_ptr<Registry>* registry) {
  return Open(db_path, registry, Options());
}

leveldb::Status Registry::Open(const std::string& db_path,
                               std::unique_ptr<Registry>* registry,
                               const Options& options) {
  if (registry == nullptr) {
    return leveldb::Status::InvalidArgument("dirreg: registry out parameter is null");
  }
  *registry = nullptr;

  leveldb::Status dir_status = EnsureDirectory(db_path);
  if (!dir_status.ok()) return dir_status;

  leveldb::Options ldb_options;
  ldb_options.create_if_missing = options.create_if_missing;
  ldb_options.error_if_exists = options.error_if_exists;
  ldb_options.max_open_files = options.max_open_files;
  ldb_options.write_buffer_size = options.write_buffer_size;
  // 本构建未编入 Snappy；显式不压缩，保证行为与产物可复现。
  ldb_options.compression = leveldb::kNoCompression;

  leveldb::DB* raw_db = nullptr;
  leveldb::Status s = leveldb::DB::Open(ldb_options, db_path, &raw_db);
  if (!s.ok()) return s;

  registry->reset(new Registry(
      std::unique_ptr<leveldb::DB>(raw_db), db_path, options));
  return leveldb::Status::OK();
}

// 析构函数定义在 dirreg_unique_index.cc：需要 join 可能仍在运行的
// 唯一索引后台建立线程（db_ 成员仍存活）。

std::string Registry::UserKey(const std::string& key) {
  std::string out;
  out.reserve(key.size() + 1);
  out.push_back(kNsUser);
  out += key;
  return out;
}

std::string Registry::OwnerKey(const std::string& key) {
  std::string out;
  out.reserve(key.size() + 1);
  out.push_back(kNsOwner);
  out += key;
  return out;
}

std::string Registry::BatchKey(const std::string& batch_id) {
  std::string out;
  out.reserve(batch_id.size() + 1);
  out.push_back(kNsBatch);
  out += batch_id;
  return out;
}

std::string Registry::NormalOwnerValue() {
  return std::string(1, kOwnerNormalTag);
}

leveldb::ReadOptions Registry::MakeReadOptions(
    const ReadSnapshot* snapshot) const {
  leveldb::ReadOptions ro;
  if (snapshot != nullptr) ro.snapshot = snapshot->raw();
  return ro;
}

leveldb::WriteOptions Registry::MakeWriteOptions() const {
  leveldb::WriteOptions wo;
  wo.sync = options_.sync_writes;
  return wo;
}

// ---- 普通业务读写 -----------------------------------------------------------

leveldb::Status Registry::Get(const std::string& key, std::string* value,
                              const ReadSnapshot* snapshot) const {
  if (value == nullptr) {
    return leveldb::Status::InvalidArgument("dirreg: value out parameter is null");
  }
  std::string raw;
  leveldb::Status s = db_->Get(MakeReadOptions(snapshot), UserKey(key), &raw);
  if (s.ok()) {
    value->swap(raw);
  }
  return s;
}

leveldb::Status Registry::Exists(const std::string& key, bool* exists,
                                 const ReadSnapshot* snapshot) const {
  if (exists == nullptr) {
    return leveldb::Status::InvalidArgument("dirreg: exists out parameter is null");
  }
  std::string value;
  leveldb::Status s = Get(key, &value, snapshot);
  if (s.ok()) {
    *exists = true;
    return leveldb::Status::OK();
  }
  if (s.IsNotFound()) {
    *exists = false;
    return leveldb::Status::OK();
  }
  return s;
}

leveldb::Status Registry::ListKeys(std::vector<std::string>* keys,
                                  const ReadSnapshot* snapshot) const {
  if (keys == nullptr) {
    return leveldb::Status::InvalidArgument("dirreg: keys out parameter is null");
  }
  keys->clear();

  std::unique_ptr<leveldb::Iterator> it(
      db_->NewIterator(MakeReadOptions(snapshot)));
  const std::string seek_target(1, kNsUser);
  for (it->Seek(seek_target); it->Valid(); it->Next()) {
    const leveldb::Slice k = it->key();
    if (k.size() < 1 || k[0] != kNsUser) break;  // 离开 U 命名空间
    keys->emplace_back(k.data() + 1, k.size() - 1);
  }
  return it->status();
}

leveldb::Status Registry::Put(const std::string& key,
                              const std::string& value,
                              UniqueConflict* conflict) {
  // 与导入/撤回共用同一把写锁：归属转移与数据写入在同一原子批中。
  std::lock_guard<std::mutex> lock(write_mu_);
  leveldb::WriteBatch batch;
  batch.Put(UserKey(key), value);
  batch.Put(OwnerKey(key), NormalOwnerValue());

  std::vector<IndexMutation> index_changes;
  index_changes.push_back(IndexMutation{key, true, value});
  leveldb::Status is =
      ApplyUniqueIndex(&batch, index_changes, conflict);
  if (!is.ok()) return is;

  JournalCommit commit;
  commit.kind = JournalCommit::kNormal;
  commit.changes.push_back(JournalChange{key, Change::kPut, value});
  leveldb::Status js = AttachJournal(&batch, commit);
  if (!js.ok()) return js;
  // 修订版本与业务数据同批原子推进：同字节重写也会留下修订痕迹。
  js = BumpRevisions(&batch, std::vector<std::string>{key});
  if (!js.ok()) return js;
  leveldb::Status ws = db_->Write(MakeWriteOptions(), &batch);
  if (!ws.ok()) return ws;
  MaybeCrashAfterPutCommit(key);
  return leveldb::Status::OK();
}

leveldb::Status Registry::Erase(const std::string& key,
                                UniqueConflict* conflict) {
  std::lock_guard<std::mutex> lock(write_mu_);
  leveldb::WriteBatch batch;
  batch.Delete(UserKey(key));
  // 删除本身也是一次已确认写入：把归属转移给普通写入，
  // 这样目标批次之后的撤回会正确保留“已被删除”的后来状态。
  batch.Put(OwnerKey(key), NormalOwnerValue());

  std::vector<IndexMutation> index_changes;
  index_changes.push_back(IndexMutation{key, false, std::string()});
  leveldb::Status is =
      ApplyUniqueIndex(&batch, index_changes, conflict);
  if (!is.ok()) return is;

  JournalCommit commit;
  commit.kind = JournalCommit::kNormal;
  commit.changes.push_back(JournalChange{key, Change::kDelete, std::string()});
  leveldb::Status js = AttachJournal(&batch, commit);
  if (!js.ok()) return js;
  js = BumpRevisions(&batch, std::vector<std::string>{key});
  if (!js.ok()) return js;
  return db_->Write(MakeWriteOptions(), &batch);
}

// ---- 批次导入 ---------------------------------------------------------------

leveldb::Status Registry::ImportBatch(const std::string& batch_id,
                                      const std::vector<Change>& changes,
                                      UniqueConflict* conflict) {
  if (batch_id.empty()) {
    return leveldb::Status::InvalidArgument("dirreg: batch_id must not be empty");
  }
  if (changes.empty()) {
    return leveldb::Status::InvalidArgument(
        "dirreg: batch must contain at least one change");
  }

  std::lock_guard<std::mutex> lock(write_mu_);

  // 同一业务 ID 的批次只允许导入一次（批次身份是撤回与幂等的基石）。
  std::string existing;
  leveldb::Status s =
      db_->Get(MakeReadOptions(nullptr), BatchKey(batch_id), &existing);
  if (s.ok()) {
    // LevelDB 1.20 的 Status 没有 AlreadyExists 码，用 InvalidArgument
    // 并在消息中明确“批次已导入”。
    return leveldb::Status::InvalidArgument(
        "dirreg: batch already imported: " + batch_id);
  }
  if (!s.IsNotFound()) return s;

  // 去重并确定每个键的“批次最终变更”（同一键在批次内出现多次时最后一条为准），
  // 同时保持键首次出现的顺序作为应答顺序。
  BatchRecord record;
  record.batch_id = batch_id;
  std::unordered_map<std::string, std::size_t> index;
  index.reserve(changes.size() * 2 + 1);
  for (const Change& c : changes) {
    auto it = index.find(c.key);
    if (it == index.end()) {
      UndoEntry e;
      e.key = c.key;
      e.final_op = c.op;
      e.new_value = c.value;
      index.emplace(c.key, record.entries.size());
      record.entries.push_back(std::move(e));
    } else {
      UndoEntry& e = record.entries[it->second];
      e.final_op = c.op;
      e.new_value = c.value;
    }
  }

  // 在锁内读取每个键的批次前状态与此前归属。锁保证此间没有其他写事务插入。
  for (UndoEntry& e : record.entries) {
    std::string prev_value;
    leveldb::Status gs =
        db_->Get(MakeReadOptions(nullptr), UserKey(e.key), &prev_value);
    if (gs.ok()) {
      e.prev_exists = true;
      e.prev_value = std::move(prev_value);
    } else if (gs.IsNotFound()) {
      e.prev_exists = false;
      e.prev_value.clear();
    } else {
      return gs;
    }

    std::string prev_owner;
    leveldb::Status os =
        db_->Get(MakeReadOptions(nullptr), OwnerKey(e.key), &prev_owner);
    if (os.ok()) {
      e.prev_owner = std::move(prev_owner);
    } else if (!os.IsNotFound()) {
      return os;
    }
    // owner 不存在时 prev_owner 保持空串：撤回后删除归属键即可。
  }

  const std::string encoded = EncodeBatchRecord(record);
  const std::string batch_owner = BatchOwnerValue(batch_id);

  // 数据变更、归属标记、批次记录在同一个 WriteBatch 中原子提交：
  // 要么整批全部可见（含撤销信息），要么完全不可见。
  leveldb::WriteBatch write_batch;
  JournalCommit journal_commit;
  journal_commit.kind = JournalCommit::kImport;
  journal_commit.source_id = batch_id;
  journal_commit.changes.reserve(record.entries.size());
  for (const UndoEntry& e : record.entries) {
    if (e.final_op == Change::kPut) {
      write_batch.Put(UserKey(e.key), e.new_value);
      journal_commit.changes.push_back(
          JournalChange{e.key, Change::kPut, e.new_value});
    } else {
      write_batch.Delete(UserKey(e.key));
      journal_commit.changes.push_back(
          JournalChange{e.key, Change::kDelete, std::string()});
    }
    write_batch.Put(OwnerKey(e.key), batch_owner);
  }

  // 唯一索引：按整个批次结束后的最终键值统一校验并追加 R 变更。
  // 交换两个键的值属于合法的“最终无重复”；任何重复归属都会在这里拒绝，
  // 此时下面的批次记录与整个 WriteBatch 都不会提交。
  std::vector<IndexMutation> index_changes;
  index_changes.reserve(record.entries.size());
  for (const UndoEntry& e : record.entries) {
    if (e.final_op == Change::kPut) {
      index_changes.push_back(IndexMutation{e.key, true, e.new_value});
    } else {
      index_changes.push_back(IndexMutation{e.key, false, std::string()});
    }
  }
  leveldb::Status is =
      ApplyUniqueIndex(&write_batch, index_changes, conflict);
  if (!is.ok()) return is;

  write_batch.Put(BatchKey(batch_id), encoded);

  // 同步提交记录追加进同一批：导入涉及的全部键变更只产生一条同步记录。
  leveldb::Status js = AttachJournal(&write_batch, journal_commit);
  if (!js.ok()) return js;

  // 修订推进：导入触及的每个键（含删除）都获得新修订，使区间对账凭据
  // 能识别“本批导入改过这些键”，即使终值与旧值字节相同。
  std::vector<std::string> affected;
  affected.reserve(record.entries.size());
  for (const UndoEntry& e : record.entries) affected.push_back(e.key);
  js = BumpRevisions(&write_batch, affected);
  if (!js.ok()) return js;

  return db_->Write(MakeWriteOptions(), &write_batch);
}

leveldb::Status Registry::GetBatchInfo(const std::string& batch_id,
                                       BatchInfo* info) const {
  if (info == nullptr) {
    return leveldb::Status::InvalidArgument("dirreg: info out parameter is null");
  }
  std::string bytes;
  leveldb::Status s =
      db_->Get(MakeReadOptions(nullptr), BatchKey(batch_id), &bytes);
  if (!s.ok()) return s;

  BatchRecord record;
  leveldb::Status ds = DecodeBatchRecord(bytes, &record);
  if (!ds.ok()) return ds;

  info->batch_id = record.batch_id;
  info->keys.clear();
  info->keys.reserve(record.entries.size());
  for (const UndoEntry& e : record.entries) info->keys.push_back(e.key);
  info->rolled_back = record.rollback.done;
  info->rollback = MakeResult(record.batch_id, record.rollback);
  return leveldb::Status::OK();
}

// ---- 批次撤回（核心） --------------------------------------------------------

leveldb::Status Registry::RollbackBatch(const std::string& batch_id,
                                        RollbackResult* result,
                                        UniqueConflict* conflict) {
  if (batch_id.empty()) {
    return leveldb::Status::InvalidArgument("dirreg: batch_id must not be empty");
  }

  std::lock_guard<std::mutex> lock(write_mu_);

  // 1) 读取批次记录。
  std::string bytes;
  leveldb::Status s =
      db_->Get(MakeReadOptions(nullptr), BatchKey(batch_id), &bytes);
  if (!s.ok()) return s;  // 批次不存在 -> NotFound

  BatchRecord record;
  s = DecodeBatchRecord(bytes, &record);
  if (!s.ok()) return s;

  // 2) 幂等快路径：撤回结果与恢复写入早已在同一个原子事务中落盘。
  //    无论调用方是正常重送，还是“首次应答丢失/进程崩溃后重送”，
  //    都返回完全相同的 restored/preserved，且不再产生任何写入。
  if (record.rollback.done) {
    if (result != nullptr) {
      *result = MakeResult(batch_id, record.rollback);
    }
    return leveldb::Status::OK();
  }

  // 3) 逐键依据“归属标记”判定，而不是比较值字节。
  //    持有写锁直到事务提交，因此判定与提交之间不可能插入其他已确认写入。
  RollbackResult outcome;
  outcome.batch_id = batch_id;
  const std::string my_owner = BatchOwnerValue(batch_id);

  leveldb::WriteBatch rollback_batch;
  // 本次首次撤回对 U 命名空间的真实变更（仅 restored 键；preserved 键
  // 不触碰）。即使一个键都没有恢复，changes 也保持为空——仍会产生一条
  // 空的增量提交记录。
  JournalCommit rollback_commit;
  rollback_commit.kind = JournalCommit::kRollback;
  rollback_commit.source_id = batch_id;

  for (const UndoEntry& e : record.entries) {
    std::string owner;
    leveldb::Status os =
        db_->Get(MakeReadOptions(nullptr), OwnerKey(e.key), &owner);

    bool still_owned_by_batch = false;
    if (os.ok()) {
      still_owned_by_batch = (owner == my_owner);
    } else if (os.IsNotFound()) {
      // 没有归属记录：无法证明当前值由本批次最后写入，按“保留”处理，
      // 绝不依据值内容猜测恢复。
      still_owned_by_batch = false;
    } else {
      return os;
    }

    if (still_owned_by_batch) {
      // 当前值最后一次写入者正是目标批次 -> 恢复批次前状态。
      if (e.prev_exists) {
        rollback_batch.Put(UserKey(e.key), e.prev_value);
        rollback_commit.changes.push_back(
            JournalChange{e.key, Change::kPut, e.prev_value});
      } else {
        rollback_batch.Delete(UserKey(e.key));
        rollback_commit.changes.push_back(
            JournalChange{e.key, Change::kDelete, std::string()});
      }
      // 归属 lineage 回退到批次导入前的归属（普通写入或更早批次），
      // 使嵌套批次的依次撤回仍符合归属语义；无此前归属则删除归属键。
      if (!e.prev_owner.empty()) {
        rollback_batch.Put(OwnerKey(e.key), e.prev_owner);
      } else {
        rollback_batch.Delete(OwnerKey(e.key));
      }
      outcome.restored.push_back(e.key);
    } else {
      // 已被其他已确认写入（普通写入或其他批次）更改：保持其后来状态，
      // 不触碰数据键与归属键；即使后来值与批次写入字节相同也同样保留。
      outcome.preserved.push_back(e.key);
    }
  }

  // 撤回的索引冲突判断同样以整笔事务结束后的归属为准：只有本次真正恢复的
  // 键进入 mutations；preserved 键完全不变。若恢复值会与其他键形成重复，
  // 整笔撤回（含批次 done 标记）都不提交，修正冲突数据后可重试。
  std::vector<IndexMutation> index_changes;
  index_changes.reserve(rollback_commit.changes.size());
  for (const JournalChange& c : rollback_commit.changes) {
    if (c.op == Change::kPut) {
      index_changes.push_back(IndexMutation{c.key, true, c.value});
    } else {
      index_changes.push_back(IndexMutation{c.key, false, std::string()});
    }
  }
  leveldb::Status is =
      ApplyUniqueIndex(&rollback_batch, index_changes, conflict);
  if (!is.ok()) return is;

  // 4) 把撤回结果写回批次记录，并与全部恢复/保留决策放在同一个原子批中。
  record.rollback.done = true;
  record.rollback.restored = outcome.restored;
  record.rollback.preserved = outcome.preserved;
  rollback_batch.Put(BatchKey(batch_id), EncodeBatchRecord(record));

  // 首次撤回的全部业务变更（含空变更）作为同一条同步记录追加进同一批。
  leveldb::Status js = AttachJournal(&rollback_batch, rollback_commit);
  if (!js.ok()) return js;

  // 修订推进：只对本事务真正写入了 U 数据的 restored 键推进修订——
  // “触及区间中的键”严格对应一次实际业务写入。preserved 键的数据与归属
  // 都未被写（仅批次记录这一内部状态变化），与“仅修改内部状态不使凭据
  // 失效”的原则一致，故不推进其修订，避免对终值未变的键产生误冲突。
  // restored 键即使恢复到与撤回前相同的字节，也是一次真实写入，仍会留下
  // 修订痕迹（与同字节重写的处理一致）。
  std::vector<std::string> affected;
  affected.reserve(outcome.restored.size());
  for (const std::string& k : outcome.restored) affected.push_back(k);
  js = BumpRevisions(&rollback_batch, affected);
  if (!js.ok()) return js;

  s = db_->Write(MakeWriteOptions(), &rollback_batch);
  if (!s.ok()) return s;

  // 测试崩溃注入点：事务已持久化但应答尚未返回。
  MaybeCrashAfterRollbackCommit(batch_id);

  if (result != nullptr) {
    *result = std::move(outcome);
  }
  return leveldb::Status::OK();
}

// ---- 快照与维护 -------------------------------------------------------------

leveldb::Status Registry::NewSnapshot(
    std::unique_ptr<ReadSnapshot>* snapshot) const {
  if (snapshot == nullptr) {
    return leveldb::Status::InvalidArgument("dirreg: snapshot out parameter is null");
  }
  const leveldb::Snapshot* raw = db_->GetSnapshot();
  if (raw == nullptr) {
    return leveldb::Status::IOError("dirreg: DB returned null snapshot");
  }
  snapshot->reset(new ReadSnapshot(db_.get(), raw));
  return leveldb::Status::OK();
}

void Registry::CompactAll() { db_->CompactRange(nullptr, nullptr); }

void Registry::SetCommitJournal(std::shared_ptr<CommitJournal> journal) {
  commit_journal_ = std::move(journal);
}

leveldb::Status Registry::AttachJournal(leveldb::WriteBatch* batch,
                                       const JournalCommit& commit) {
  if (!commit_journal_) {
    return leveldb::Status::OK();  // 未启用同步：保持原有写路径。
  }
  uint64_t seq = 0;
  return commit_journal_->AttachCommit(batch, commit, &seq);
}

}  // namespace dirreg
