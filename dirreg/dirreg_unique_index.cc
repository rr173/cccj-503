// dirreg_unique_index.cc —— 唯一完整值 -> 业务键反查索引实现
//
// 本文件实现 Registry 的在线唯一反查能力：
//
//   I                         -> UniqueIndexStatus 编码（唯一的当前索引状态/作业）
//   R + <完整原始 value>      -> <唯一 business key>（索引生效后随业务事务维护）
//
// 建立采用“可中断/可重开的作业标识 + 预扫描草稿 + 锁内权威生效事务”：
//   * Begin/Start 先把 I 持久化为 building(build_id)；
//   * 后台/同步预扫描可以在不持写锁的情况下扫描 U，并分批写 R 草稿；
//     此时 I 仍不是 ready，ReverseLookup 一律报告视图无索引；
//   * Build 完成时持有 Registry::write_mu_，权威扫描当前 U、检测同值异键，
//     并在同一个 LevelDB WriteBatch 中完成 R 的对账/写入与 I=ready；
//   * 冲突时把 I=failed 与至少一对冲突键持久化，不切换索引；业务库继续可写；
//   * 崩溃在生效批之前：I 仍为 building，重开后凭原 build_id 重跑；
//     崩溃在生效批之后：I=ready 与全部 R 在同一原子批中，重开直接可用。
//
// 索引生效后的所有 Registry 业务写路径都调用 ApplyUniqueIndex：它按整笔
// WriteBatch 结束时的最终键值集合判断冲突，并把 R 的旧映射删除、新映射写入
// 同一个业务 WriteBatch，因此正查、反查、归属与订阅日志原子生效。

#include "dir_registry.h"

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>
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

constexpr char kNsIndexState = 'I';  // I -> 当前唯一索引状态/建立作业
constexpr char kNsReverse = 'R';    // R + value -> key

constexpr std::uint8_t kIndexStateVersion = 1;
constexpr std::size_t kMaxStoredConflicts = 64;

class IndexByteWriter {
 public:
  void PutU8(std::uint8_t v) { buf_.push_back(static_cast<char>(v)); }

  void PutU32(std::uint32_t v) {
    buf_.push_back(static_cast<char>(v & 0xffu));
    buf_.push_back(static_cast<char>((v >> 8) & 0xffu));
    buf_.push_back(static_cast<char>((v >> 16) & 0xffu));
    buf_.push_back(static_cast<char>((v >> 24) & 0xffu));
  }

  void PutU64(std::uint64_t v) {
    for (int i = 0; i < 8; ++i) {
      buf_.push_back(
          static_cast<char>((v >> (8 * i)) & 0xffu));
    }
  }

  void PutBytes(const std::string& s) {
    PutU32(static_cast<std::uint32_t>(s.size()));
    buf_.append(s, 0, s.size());
  }

  std::string Take() { return std::move(buf_); }

 private:
  std::string buf_;
};

class IndexByteReader {
 public:
  explicit IndexByteReader(const std::string& buf) : buf_(buf) {}

  bool GetU8(std::uint8_t* out) {
    if (pos_ + 1 > buf_.size()) return false;
    *out = static_cast<std::uint8_t>(buf_[pos_]);
    pos_ += 1;
    return true;
  }

  bool GetU32(std::uint32_t* out) {
    if (pos_ + 4 > buf_.size()) return false;
    const auto* p = reinterpret_cast<const unsigned char*>(buf_.data() + pos_);
    *out = static_cast<std::uint32_t>(p[0]) |
           (static_cast<std::uint32_t>(p[1]) << 8) |
           (static_cast<std::uint32_t>(p[2]) << 16) |
           (static_cast<std::uint32_t>(p[3]) << 24);
    pos_ += 4;
    return true;
  }

  bool GetU64(std::uint64_t* out) {
    if (pos_ + 8 > buf_.size()) return false;
    const auto* p = reinterpret_cast<const unsigned char*>(buf_.data() + pos_);
    std::uint64_t v = 0;
    for (int i = 7; i >= 0; --i) {
      v = (v << 8) | static_cast<std::uint64_t>(p[i]);
    }
    *out = v;
    pos_ += 8;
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

std::string IndexStateKey() { return std::string(1, kNsIndexState); }

std::string ReverseKey(const std::string& value) {
  std::string out;
  out.reserve(value.size() + 1);
  out.push_back(kNsReverse);
  out += value;  // 原始字节，长度由 LevelDB key 自身长度界定
  return out;
}

std::string EncodeIndexStatus(const UniqueIndexStatus& st) {
  IndexByteWriter w;
  w.PutU8(kIndexStateVersion);
  w.PutU8(static_cast<std::uint8_t>(st.phase));
  w.PutBytes(st.build_id);
  w.PutU64(st.scanned_keys);
  w.PutU64(st.key_count);
  const std::uint32_t n =
      static_cast<std::uint32_t>(std::min<std::size_t>(
          st.conflicts.size(), kMaxStoredConflicts));
  w.PutU32(n);
  for (std::uint32_t i = 0; i < n; ++i) {
    const UniqueConflict& c = st.conflicts[i];
    w.PutBytes(c.value);
    w.PutBytes(c.key_a);
    w.PutBytes(c.key_b);
  }
  w.PutBytes(st.message);
  return w.Take();
}

leveldb::Status DecodeIndexStatus(const std::string& bytes,
                                 UniqueIndexStatus* out) {
  IndexByteReader r(bytes);
  std::uint8_t version = 0;
  std::uint8_t phase_wire = 0;
  if (!r.GetU8(&version) || version != kIndexStateVersion) {
    return leveldb::Status::Corruption(
        "dirreg: unsupported unique-index state version");
  }
  if (!r.GetU8(&phase_wire) || phase_wire > static_cast<std::uint8_t>(
                                                 UniqueIndexPhase::kFailed)) {
    return leveldb::Status::Corruption(
        "dirreg: bad unique-index phase");
  }
  UniqueIndexStatus st;
  st.phase = static_cast<UniqueIndexPhase>(phase_wire);
  if (!r.GetBytes(&st.build_id) || !r.GetU64(&st.scanned_keys) ||
      !r.GetU64(&st.key_count)) {
    return leveldb::Status::Corruption(
        "dirreg: truncated unique-index state");
  }
  std::uint32_t n = 0;
  if (!r.GetU32(&n) || n > kMaxStoredConflicts) {
    return leveldb::Status::Corruption(
        "dirreg: bad unique-index conflict count");
  }
  st.conflicts.reserve(n);
  for (std::uint32_t i = 0; i < n; ++i) {
    UniqueConflict c;
    if (!r.GetBytes(&c.value) || !r.GetBytes(&c.key_a) ||
        !r.GetBytes(&c.key_b)) {
      return leveldb::Status::Corruption(
          "dirreg: truncated unique-index conflict");
    }
    st.conflicts.push_back(std::move(c));
  }
  if (!r.GetBytes(&st.message) || !r.AtEnd()) {
    return leveldb::Status::Corruption(
        "dirreg: trailing bytes in unique-index state");
  }
  *out = std::move(st);
  return leveldb::Status::OK();
}

leveldb::Status LoadIndexState(leveldb::DB* db, UniqueIndexStatus* out,
                               const ReadSnapshot* snapshot) {
  leveldb::ReadOptions ro;
  if (snapshot != nullptr) ro.snapshot = snapshot->raw();
  std::string raw;
  leveldb::Status s = db->Get(ro, IndexStateKey(), &raw);
  if (s.IsNotFound()) {
    *out = UniqueIndexStatus();  // 库上从未建立索引
    return leveldb::Status::OK();
  }
  if (!s.ok()) return s;
  return DecodeIndexStatus(raw, out);
}

leveldb::Status SaveIndexState(leveldb::DB* db,
                                const UniqueIndexStatus& st, bool sync) {
  leveldb::WriteOptions wo;
  wo.sync = sync;
  return db->Put(wo, IndexStateKey(), EncodeIndexStatus(st));
}

std::string GenerateBuildId() {
  static std::atomic<std::uint64_t> sequence{0};
  const std::uint64_t seq = sequence.fetch_add(1, std::memory_order_relaxed) + 1;
  const auto now = std::chrono::duration_cast<std::chrono::microseconds>(
                       std::chrono::steady_clock::now().time_since_epoch())
                       .count();
  return "uib-" + std::to_string(static_cast<unsigned long long>(now)) + "-" +
         std::to_string(static_cast<unsigned long long>(::getpid())) + "-" +
         std::to_string(static_cast<unsigned long long>(seq));
}

leveldb::Status MakeConflictStatus(const UniqueConflict& c) {
  std::string msg =
      "dirreg: unique reverse index conflict: complete raw value is claimed "
      "by different business keys '";
  msg += c.key_a;
  msg += "' and '";
  msg += c.key_b;
  msg += "'";
  return leveldb::Status::InvalidArgument(msg);
}

void FillBuildResult(const UniqueIndexStatus& st, UniqueBuildResult* out) {
  if (out == nullptr) return;
  out->build_id = st.build_id;
  out->phase = st.phase;
  out->key_count = st.key_count;
  out->scanned_keys = st.scanned_keys;
  out->conflicts = st.conflicts;
}

// 测试/崩溃演练注入：生效事务已提交、调用方尚未拿到 Build/Enable 应答时
// 杀死进程。仅当 DIRREG_CRASH_AFTER_INDEX_COMMIT=1 时生效。
void MaybeCrashAfterIndexCommit(const std::string& build_id) {
  const char* flag = std::getenv("DIRREG_CRASH_AFTER_INDEX_COMMIT");
  if (flag != nullptr && flag[0] == '1') {
    std::fprintf(stderr,
                 "[dirreg][crash-inject] unique index build '%s' committed; "
                 "exiting before response\n",
                 build_id.c_str());
    std::fflush(stderr);
    _exit(137);
  }
}

}  // namespace

// ---------------------------------------------------------------------------
// Registry 生命周期与后台建立线程
// ---------------------------------------------------------------------------

Registry::~Registry() {
  // 后台线程可能正在 RunUniqueBuild；join 保证它不会在 db_ 销毁后访问 DB。
  if (index_worker_.joinable()) {
    index_worker_.join();
  }
}

leveldb::Status Registry::BeginUniqueIndex(
    std::string* build_id, const std::string& requested_build_id) {
  if (build_id == nullptr) {
    return leveldb::Status::InvalidArgument(
        "dirreg: build_id out parameter is null");
  }

  std::lock_guard<std::mutex> write_lock(write_mu_);

  UniqueIndexStatus current;
  leveldb::Status s = LoadIndexState(db_.get(), &current, nullptr);
  if (!s.ok()) return s;

  if (current.phase == UniqueIndexPhase::kReady) {
    // 已启用：重复发起是幂等查询，不创建第二个索引。
    *build_id = current.build_id;
    return leveldb::Status::OK();
  }

  if (current.phase == UniqueIndexPhase::kBuilding) {
    if (requested_build_id.empty() ||
        requested_build_id == current.build_id) {
      *build_id = current.build_id;
      return leveldb::Status::OK();
    }
    return leveldb::Status::InvalidArgument(
        "dirreg: another unique-index build is already in progress: " +
        current.build_id);
  }

  // disabled 或 failed：开启（或重试）一个新的持久作业。
  const std::string id =
      requested_build_id.empty() ? GenerateBuildId() : requested_build_id;
  UniqueIndexStatus next;
  next.phase = UniqueIndexPhase::kBuilding;
  next.build_id = id;
  next.message = "unique index build started";
  // 作业身份是崩溃续建的依据，控制记录始终 fsync，不随业务 sync 选项降级。
  s = SaveIndexState(db_.get(), next, true);
  if (!s.ok()) return s;

  index_scanned_.store(0, std::memory_order_relaxed);
  index_key_count_.store(0, std::memory_order_relaxed);
  *build_id = id;
  return leveldb::Status::OK();
}

leveldb::Status Registry::StartUniqueIndex(
    std::string* build_id, const UniqueBuildOptions& options) {
  std::string id;
  leveldb::Status s = BeginUniqueIndex(&id);
  if (!s.ok()) return s;

  UniqueIndexStatus state;
  s = GetUniqueIndexStatus(&state);
  if (!s.ok()) return s;
  if (state.ready()) {
    if (build_id != nullptr) *build_id = state.build_id;
    return leveldb::Status::OK();
  }

  {
    std::lock_guard<std::mutex> worker_lock(index_worker_mu_);
    if (index_worker_.joinable()) {
      if (index_worker_done_) {
        index_worker_.join();
      } else if (index_worker_id_ == id) {
        if (build_id != nullptr) *build_id = id;
        return leveldb::Status::OK();
      } else {
        return leveldb::Status::InvalidArgument(
            "dirreg: unique-index worker is already running: " +
            index_worker_id_);
      }
    }

    index_worker_done_ = false;
    index_worker_id_ = id;
    index_worker_status_ = leveldb::Status();
    index_worker_result_ = UniqueBuildResult();
    index_worker_ = std::thread(&Registry::RunUniqueIndexWorker, this, id,
                                 options);
  }

  if (build_id != nullptr) *build_id = id;
  return leveldb::Status::OK();
}

bool Registry::WaitForUniqueIndex(std::uint64_t timeout_ms) {
  std::unique_lock<std::mutex> lock(index_worker_mu_);
  if (index_worker_.joinable() && !index_worker_done_) {
    if (timeout_ms == std::numeric_limits<std::uint64_t>::max()) {
      index_worker_cv_.wait(lock,
                            [this] { return index_worker_done_; });
    } else {
      index_worker_cv_.wait_for(
          lock, std::chrono::milliseconds(timeout_ms),
          [this] { return index_worker_done_; });
    }
  }

  const bool done = index_worker_done_;
  if (done && index_worker_.joinable()) {
    lock.unlock();
    index_worker_.join();
    lock.lock();
  }
  return done;
}

leveldb::Status Registry::EnableUniqueIndex(
    UniqueBuildResult* result, std::string* build_id,
    const UniqueBuildOptions& options) {
  UniqueIndexStatus current;
  leveldb::Status s = GetUniqueIndexStatus(&current);
  if (!s.ok()) return s;

  if (current.ready()) {
    FillBuildResult(current, result);
    if (build_id != nullptr) *build_id = current.build_id;
    return leveldb::Status::OK();
  }

  std::string id;
  s = BeginUniqueIndex(&id);
  if (!s.ok()) return s;

  UniqueBuildResult local_result;
  s = BuildUniqueIndex(id, &local_result, options);
  if (result != nullptr) *result = std::move(local_result);
  if (build_id != nullptr) *build_id = id;
  return s;
}

leveldb::Status Registry::GetUniqueIndexStatus(
    UniqueIndexStatus* status) const {
  if (status == nullptr) {
    return leveldb::Status::InvalidArgument(
        "dirreg: status out parameter is null");
  }
  leveldb::Status s = LoadIndexState(db_.get(), status, nullptr);
  if (!s.ok()) return s;
  if (status->phase == UniqueIndexPhase::kBuilding) {
    // 后台线程的原子进度是本进程内的实时值；持久记录中的计数可能为 0。
    const std::uint64_t scanned = index_scanned_.load(std::memory_order_relaxed);
    if (scanned > status->scanned_keys) status->scanned_keys = scanned;
    const std::uint64_t count =
        index_key_count_.load(std::memory_order_relaxed);
    if (count > status->key_count) status->key_count = count;
  }
  return leveldb::Status::OK();
}

void Registry::RunUniqueIndexWorker(const std::string& build_id,
                                     UniqueBuildOptions options) {
  UniqueBuildResult result;
  leveldb::Status s = BuildUniqueIndex(build_id, &result, options);

  std::lock_guard<std::mutex> lock(index_worker_mu_);
  index_worker_status_ = s;
  index_worker_result_ = std::move(result);
  index_worker_done_ = true;
  index_worker_cv_.notify_all();
}

leveldb::Status Registry::BuildUniqueIndex(
    const std::string& build_id, UniqueBuildResult* result,
    const UniqueBuildOptions& options) {
  if (build_id.empty()) {
    return leveldb::Status::InvalidArgument(
        "dirreg: unique-index build_id must not be empty");
  }
  std::lock_guard<std::mutex> run_lock(unique_build_run_mu_);
  return RunUniqueBuild(build_id, result, options);
}

// ---------------------------------------------------------------------------
// 建立状态机
// ---------------------------------------------------------------------------

leveldb::Status Registry::RunUniqueBuild(
    const std::string& build_id, UniqueBuildResult* result,
    const UniqueBuildOptions& options) {
  UniqueIndexStatus state;
  leveldb::Status s = LoadIndexState(db_.get(), &state, nullptr);
  if (!s.ok()) return s;
  if (state.build_id != build_id) {
    return leveldb::Status::InvalidArgument(
        "dirreg: unknown or superseded unique-index build id: " + build_id);
  }
  if (state.phase == UniqueIndexPhase::kReady) {
    FillBuildResult(state, result);
    return leveldb::Status::OK();
  }
  if (state.phase != UniqueIndexPhase::kBuilding &&
      state.phase != UniqueIndexPhase::kFailed) {
    return leveldb::Status::InvalidArgument(
        "dirreg: unique-index build is not resumable from phase " +
        std::to_string(static_cast<int>(state.phase)));
  }

  UniqueBuildOptions opt = options;
  if (opt.scan_batch_keys == 0) opt.scan_batch_keys = 4096;

  index_scanned_.store(0, std::memory_order_relaxed);
  index_key_count_.store(0, std::memory_order_relaxed);

  // 阶段 1：不持写锁的预扫描。这里写出的 R 只是草稿；I 仍为 building，
  // 所以任何反查都不会使用它。并发业务写入可以在此期间正常提交。
  std::uint64_t scanned = 0;
  {
    std::unique_ptr<leveldb::Iterator> it(
        db_->NewIterator(leveldb::ReadOptions()));
    leveldb::WriteBatch draft;
    std::uint64_t batch_count = 0;
    const std::string user_seek(1, 'U');

    for (it->Seek(user_seek); it->Valid(); it->Next()) {
      const leveldb::Slice raw_key = it->key();
      if (raw_key.size() < 1 || raw_key[0] != 'U') break;

      const std::string key(raw_key.data() + 1, raw_key.size() - 1);
      const std::string value = it->value().ToString();
      ++scanned;
      index_scanned_.store(scanned, std::memory_order_relaxed);

      if (opt.prime_partial_index) {
        draft.Put(ReverseKey(value), key);
        ++batch_count;
      }

      if (batch_count >= opt.scan_batch_keys) {
        leveldb::WriteOptions wo;
        wo.sync = false;  // 草稿可丢；生效事务会权威重建
        s = db_->Write(wo, &draft);
        if (!s.ok()) return s;
        draft.Clear();
        batch_count = 0;
        if (opt.chunk_delay_us != 0) {
          usleep(static_cast<useconds_t>(opt.chunk_delay_us));
        }
      }
    }
    if (!it->status().ok()) return it->status();

    if (batch_count != 0) {
      leveldb::WriteOptions wo;
      wo.sync = false;
      s = db_->Write(wo, &draft);
      if (!s.ok()) return s;
    }
  }
  index_scanned_.store(scanned, std::memory_order_relaxed);

  // 阶段 2：持有业务写锁做权威生效。此后到提交前，本进程所有 Registry
  // 写事务都无法插入；锁内扫描看到的就是“生效时已提交的数据”。
  std::lock_guard<std::mutex> write_lock(write_mu_);

  // 重新读取状态，防止极端情况下状态已被其他恢复路径改变。
  s = LoadIndexState(db_.get(), &state, nullptr);
  if (!s.ok()) return s;
  if (state.build_id != build_id) {
    return leveldb::Status::InvalidArgument(
        "dirreg: unique-index build id changed during build: " + build_id);
  }
  if (state.phase == UniqueIndexPhase::kReady) {
    FillBuildResult(state, result);
    return leveldb::Status::OK();
  }

  std::unordered_map<std::string, std::string> owner_by_value;
  owner_by_value.reserve(static_cast<std::size_t>(scanned + 16));
  std::vector<UniqueConflict> conflicts;
  std::uint64_t total_keys = 0;

  {
    std::unique_ptr<leveldb::Iterator> it(
        db_->NewIterator(MakeReadOptions(nullptr)));
    const std::string user_seek(1, 'U');
    for (it->Seek(user_seek); it->Valid(); it->Next()) {
      const leveldb::Slice raw_key = it->key();
      if (raw_key.size() < 1 || raw_key[0] != 'U') break;

      std::string key(raw_key.data() + 1, raw_key.size() - 1);
      std::string value = it->value().ToString();
      ++total_keys;

      auto inserted = owner_by_value.emplace(value, key);
      if (!inserted.second && inserted.first->second != key) {
        if (conflicts.size() < kMaxStoredConflicts) {
          conflicts.push_back(
              UniqueConflict{value, inserted.first->second, key});
        }
      }
    }
    if (!it->status().ok()) return it->status();
  }
  index_key_count_.store(total_keys, std::memory_order_relaxed);

  if (!conflicts.empty()) {
    UniqueIndexStatus failed;
    failed.phase = UniqueIndexPhase::kFailed;
    failed.build_id = build_id;
    failed.scanned_keys = total_keys;
    failed.key_count = total_keys;
    failed.conflicts = std::move(conflicts);
    failed.message =
        "unique index build rejected because duplicate complete values exist";
    s = SaveIndexState(db_.get(), failed, true);
    if (!s.ok()) return s;

    FillBuildResult(failed, result);
    return MakeConflictStatus(failed.conflicts[0]);
  }

  // 无冲突：在同一个 WriteBatch 中对账 R 命名空间、写入全部权威映射，
  // 并把 I 切到 ready。任何读者看到 I=ready 时，同一批的 R 也一定可见。
  leveldb::WriteBatch activation;

  {
    std::unique_ptr<leveldb::Iterator> it(
        db_->NewIterator(MakeReadOptions(nullptr)));
    const std::string reverse_seek(1, kNsReverse);
    for (it->Seek(reverse_seek); it->Valid(); it->Next()) {
      const leveldb::Slice raw_key = it->key();
      if (raw_key.size() < 1 || raw_key[0] != kNsReverse) break;
      const std::string value(raw_key.data() + 1, raw_key.size() - 1);
      if (owner_by_value.find(value) == owner_by_value.end()) {
        activation.Delete(raw_key);
      }
    }
    if (!it->status().ok()) return it->status();
  }

  for (const auto& entry : owner_by_value) {
    activation.Put(ReverseKey(entry.first), entry.second);
  }

  UniqueIndexStatus ready;
  ready.phase = UniqueIndexPhase::kReady;
  ready.build_id = build_id;
  ready.scanned_keys = total_keys;
  ready.key_count = total_keys;
  ready.message = "unique reverse index is ready";
  activation.Put(IndexStateKey(), EncodeIndexStatus(ready));

  leveldb::WriteOptions wo;
  wo.sync = true;  // 索引生效是调用方依赖的持久状态，始终 fsync
  s = db_->Write(wo, &activation);
  if (!s.ok()) return s;

  index_scanned_.store(total_keys, std::memory_order_relaxed);
  index_key_count_.store(total_keys, std::memory_order_relaxed);

  MaybeCrashAfterIndexCommit(build_id);

  FillBuildResult(ready, result);
  return leveldb::Status::OK();
}

// ---------------------------------------------------------------------------
// 生效后的业务写事务唯一归属校验与 R 维护
// ---------------------------------------------------------------------------

leveldb::Status Registry::ApplyUniqueIndex(
    leveldb::WriteBatch* batch,
    const std::vector<IndexMutation>& mutations,
    UniqueConflict* conflict_out) {
  if (batch == nullptr) {
    return leveldb::Status::InvalidArgument(
        "dirreg: index batch out parameter is null");
  }
  if (mutations.empty()) return leveldb::Status::OK();

  UniqueIndexStatus state;
  leveldb::Status s = LoadIndexState(db_.get(), &state, nullptr);
  if (!s.ok()) return s;

  // 未生效（disabled/building/failed）时不强制唯一性，也不依赖当前 R；
  // 建立状态机的权威生效事务会完整重建 R 并检查生效点冲突。
  if (state.phase != UniqueIndexPhase::kReady) {
    return leveldb::Status::OK();
  }

  std::unordered_map<std::string, std::size_t> affected;
  affected.reserve(mutations.size() * 2 + 1);
  for (std::size_t i = 0; i < mutations.size(); ++i) {
    affected.emplace(mutations[i].key, i);  // 调用方已按最终键去重
  }

  // 1) 整笔事务内部的最终值冲突（例如一个批次把两个键写成同一个值，
  //    或交换值之外还有第三个键碰撞）。
  std::unordered_map<std::string, std::string> final_owner;
  final_owner.reserve(mutations.size() * 2 + 1);
  for (const IndexMutation& m : mutations) {
    if (!m.put) continue;
    auto inserted = final_owner.emplace(m.value, m.key);
    if (!inserted.second && inserted.first->second != m.key) {
      UniqueConflict c{m.value, inserted.first->second, m.key};
      if (conflict_out != nullptr) *conflict_out = c;
      return MakeConflictStatus(c);
    }
  }

  struct OldState {
    bool exists = false;
    std::string value;
  };
  std::vector<OldState> old_states(mutations.size());

  // 2) 读取每个受影响键的事务前 U 状态，并检查新值当前是否被“本事务之外”
  //    的键持有。当前 R 指向本事务受影响键时，旧映射会在本批中被统一替换，
  //    因而交换两个键的值不会被误判。
  for (std::size_t i = 0; i < mutations.size(); ++i) {
    const IndexMutation& m = mutations[i];

    std::string old_value;
    leveldb::Status gs =
        db_->Get(MakeReadOptions(nullptr), UserKey(m.key), &old_value);
    if (gs.ok()) {
      old_states[i].exists = true;
      old_states[i].value = std::move(old_value);
    } else if (gs.IsNotFound()) {
      old_states[i].exists = false;
    } else {
      return gs;
    }

    if (m.put) {
      std::string current_owner;
      leveldb::Status rs = db_->Get(
          MakeReadOptions(nullptr), ReverseKey(m.value), &current_owner);
      if (rs.ok()) {
        if (current_owner != m.key &&
            affected.find(current_owner) == affected.end()) {
          UniqueConflict c{m.value, current_owner, m.key};
          if (conflict_out != nullptr) *conflict_out = c;
          return MakeConflictStatus(c);
        }
      } else if (!rs.IsNotFound()) {
        return rs;
      }
    }
  }

  // 3) 先删除所有受影响键的旧反查键，再写入整笔事务的最终反查映射。
  //    顺序很重要：若 A 的旧值被同批删除的 B 采用/释放，或两键交换值，
  //    “先全部删旧、后全部写新”保证 WriteBatch 应用后的 R 正是终态。
  for (std::size_t i = 0; i < mutations.size(); ++i) {
    if (old_states[i].exists) {
      batch->Delete(ReverseKey(old_states[i].value));
    }
  }
  for (const IndexMutation& m : mutations) {
    if (m.put) {
      batch->Put(ReverseKey(m.value), m.key);
    }
  }
  return leveldb::Status::OK();
}

// ---------------------------------------------------------------------------
// 快照/当前反查
// ---------------------------------------------------------------------------

UniqueLookupOutcome Registry::LookupUniqueKey(
    const std::string& value, const ReadSnapshot* snapshot) const {
  UniqueLookupOutcome outcome;

  UniqueIndexStatus state;
  leveldb::Status s = LoadIndexState(db_.get(), &state, snapshot);
  if (!s.ok()) {
    outcome.status = s;
    return outcome;
  }

  // I 与全部 R 在同一个生效批中原子切换；因此用同一快照读到 ready 时，
  // 该快照必然包含完整索引。旧快照只能读到 building/disabled/failed 的 I。
  if (state.phase != UniqueIndexPhase::kReady) {
    outcome.index_available = false;
    outcome.status = leveldb::Status::OK();
    return outcome;
  }
  outcome.index_available = true;

  std::string key;
  s = db_->Get(MakeReadOptions(snapshot), ReverseKey(value), &key);
  if (s.ok()) {
    outcome.found = true;
    outcome.key = std::move(key);
    outcome.status = leveldb::Status::OK();
  } else if (s.IsNotFound()) {
    outcome.found = false;
    outcome.status = leveldb::Status::OK();
  } else {
    outcome.status = s;
  }
  return outcome;
}

leveldb::Status Registry::ReverseLookup(const std::string& value,
                                       std::string* key,
                                       const ReadSnapshot* snapshot) const {
  if (key == nullptr) {
    return leveldb::Status::InvalidArgument(
        "dirreg: reverse lookup key out parameter is null");
  }

  UniqueLookupOutcome outcome = LookupUniqueKey(value, snapshot);
  if (!outcome.status.ok()) return outcome.status;

  if (!outcome.index_available) {
    return leveldb::Status::InvalidArgument(
        "dirreg: unique reverse index is not available in this view "
        "(index not ready or snapshot predates activation)");
  }
  if (!outcome.found) {
    return leveldb::Status::NotFound(
        "dirreg: no unique business key for the complete raw value");
  }
  *key = std::move(outcome.key);
  return leveldb::Status::OK();
}

}  // namespace dirreg
