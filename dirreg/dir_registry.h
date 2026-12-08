// dir_registry.h —— 基于 LevelDB 的目录登记系统
//
// 能力：
//   * 普通业务键值读写（Put / Get / Erase），每次写入都是已确认的持久写入；
//   * 自动导入批次（ImportBatch）：一个业务批次由带业务 ID 的若干键变更组成，
//     变更类型包括新增(kPut)、覆盖(kPut)、删除(kDelete)；整批在一个 LevelDB
//     WriteBatch 中原子提交，同时持久化“撤销信息”和“键归属标记”；
//   * 在线撤回（RollbackBatch）：仅当某个键的当前值仍由目标批次最后写入时，
//     才把该键恢复到批次写入之前的值（或原先不存在的状态）；被其他已确认写入
//     后来改过的键一律保留其当前状态（判定依据是归属标记而非字节比较，因此即使
//     后来写入的值与批次写入的字节完全相同也不会被误恢复）；
//   * 撤回应答列出 restored（已恢复）与 preserved（因后来写入而保留）两类键；
//   * 同一批次的撤回请求重送（含进程崩溃后重送）得到完全相同的结果——撤回结果
//     与恢复写入在同一个原子 WriteBatch 中落盘；
//   * 快照（NewSnapshot）提供一致性读；撤回整体是一个 WriteBatch，快照不可能
//     看到“一半键已恢复”；
//   * 所有元数据都存放在同一个 LevelDB 实例的独立键命名空间中，后台 compaction
//     或手动 CompactAll 之后批次记录与撤销信息依然可查、可撤回；
//   * 所有已确认提交均使用 sync=true（WAL fsync），进程故障造成 WAL 尾部部分
//     写出时，LevelDB 恢复会丢弃不完整的尾部记录，此前确认的写入与已完成撤回
//     重开后保留。
//
// 并发模型：LevelDB 本身支持多线程访问同一 DB，但同一时刻只允许一个进程打开
// 同一个数据库。本库在进程内用一把写串行锁把“读取归属 -> 决策 -> 构造并提交
// 事务”做成临界区，因此多个并发提交者（线程）的复合事务彼此可线性化；读操作
// 与快照不持该锁，可与写入并发。
//
// 线程安全：Registry 的公共方法可被多线程并发调用；每个 ReadSnapshot 可被
// 多线程并发使用（底层 LevelDB Snapshot 不可变）。

#ifndef DIRREG_DIR_REGISTRY_H_
#define DIRREG_DIR_REGISTRY_H_

#include <cstddef>
#include <cstdint>
#include <limits>
#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "leveldb/options.h"
#include "leveldb/status.h"

namespace leveldb {
class DB;
class Snapshot;
class WriteBatch;
}  // namespace leveldb

namespace dirreg {

// 批次内的单条键变更。
struct Change {
  enum Op { kPut = 0, kDelete = 1 };

  std::string key;       // 业务键（任意字节串，不含内部命名空间前缀）
  Op op = kPut;
  std::string value;    // 仅 op == kPut 时有效

  static Change Put(std::string key, std::string value) {
    Change c;
    c.key = std::move(key);
    c.op = kPut;
    c.value = std::move(value);
    return c;
  }

  static Change Delete(std::string key) {
    Change c;
    c.key = std::move(key);
    c.op = kDelete;
    return c;
  }
};

// 一次已生效业务提交对 U 业务命名空间的“最终”变更（同键在一个事务内
// 多次出现时已按最后一条去重）。同步层据此生成增量提交记录。
struct JournalChange {
  std::string key;
  Change::Op op = Change::kPut;
  std::string value;  // 仅 op == kPut 时有效
};

// 一次业务提交的同步日志描述。
struct JournalCommit {
  enum Kind {
    kNormal = 0,    // 普通 Put / Erase（每次调用一个提交）
    kImport = 1,    // ImportBatch：source_id 为批次 ID
    kRollback = 2   // RollbackBatch 首次生效：source_id 为批次 ID；
                    // 即使没有恢复任何键，changes 也可能为空
  };

  Kind kind = kNormal;
  std::string source_id;  // kImport/kRollback 时为业务批次 ID，否则为空
  std::vector<JournalChange> changes;
};

// 提交日志钩子：由 dirreg_sync 同步层实现并通过
// Registry::SetCommitJournal 安装。
//
// Registry 在持有写串行锁 write_mu_、业务 WriteBatch 即将提交之前调用
// AttachCommit；实现方必须把同步提交记录（以及提交位置高水位）追加进
// *batch 本身，从而与业务数据变更处于同一个 LevelDB WriteBatch 中——
// 要么整批原子生效，要么在 WAL 尾部残缺时被整体丢弃，绝不出现
// “业务已生效而同步记录缺失/错位”。
class CommitJournal {
 public:
  virtual ~CommitJournal() = default;

  // 为本次提交分配稳定且单调连续的提交位置 *commit_seq（从 1 起），
  // 并把同步记录键值写入 batch。调用期间 Registry 的写串行锁被持有。
  virtual leveldb::Status AttachCommit(leveldb::WriteBatch* batch,
                                       const JournalCommit& commit,
                                       uint64_t* commit_seq) = 0;
};

// 撤回结果。restored 与 preserved 的顺序与批次中键首次出现的顺序一致。
struct RollbackResult {
  std::string batch_id;
  std::vector<std::string> restored;   // 已恢复到批次前状态的键
  std::vector<std::string> preserved;  // 因后来被其他已确认写入更改而保留的键

  std::size_t restored_count() const { return restored.size(); }
  std::size_t preserved_count() const { return preserved.size(); }
  std::size_t total() const { return restored.size() + preserved.size(); }
};

// 批次的持久化信息（用于查询/测试）。
struct BatchInfo {
  std::string batch_id;
  bool rolled_back = false;             // 该批次是否已完成撤回
  std::vector<std::string> keys;        // 批次涉及的去重键（首次出现顺序）
  RollbackResult rollback;              // rolled_back == true 时的原始撤回结果
};

// ---- 唯一值反查索引（value -> 唯一 business key；按原始字节比较） ----

// 一对具有相同完整值的不同业务键。value 为原始字节，可能含 NUL/0xFF。
struct UniqueConflict {
  std::string value;
  std::string key_a;
  std::string key_b;
};

enum class UniqueIndexPhase : std::uint8_t {
  kDisabled = 0,  // 库上从未成功建立索引，或尚未发起建立
  kBuilding = 1,  // 已有持久化建立作业（可能在本进程后台线程或其他进程中）
  kReady = 2,     // 索引已在某个原子提交时点生效，可反查并强制唯一性
  kFailed = 3     // 最近一次建立在生效点发现冲突；库仍可读写，可重新发起
};

// 索引建立作业/当前索引的持久状态与可读进度。
struct UniqueIndexStatus {
  UniqueIndexPhase phase = UniqueIndexPhase::kDisabled;
  std::string build_id;  // 建立作业的稳定标识；崩溃重开后凭它继续

  // 本进程后台构建已扫描的业务键数（仅进度提示；持久状态不依赖它）。
  std::uint64_t scanned_keys = 0;
  // 生效点扫描到的业务键总数（ready/failed 时可能有效）。
  std::uint64_t key_count = 0;

  // phase == kFailed 时发现的冲突；至少包含一对冲突键。
  std::vector<UniqueConflict> conflicts;
  std::string message;

  bool disabled() const { return phase == UniqueIndexPhase::kDisabled; }
  bool building() const { return phase == UniqueIndexPhase::kBuilding; }
  bool ready() const { return phase == UniqueIndexPhase::kReady; }
  bool failed() const { return phase == UniqueIndexPhase::kFailed; }
  bool available() const { return phase == UniqueIndexPhase::kReady; }
};

// 建立索引的可调参数。默认值适合生产；小 batch / 延时主要用于可重复的
// 并发与崩溃测试，使“长建立期间并发写入”的交错稳定出现。
struct UniqueBuildOptions {
  // 预扫描阶段每多少个 U 键提交一次影子 R 记录。
  std::uint64_t scan_batch_keys = 4096;
  // 每个预扫描批次后暂停的微秒数（0 表示不暂停）。
  std::uint32_t chunk_delay_us = 0;
  // 预扫描是否先写一批不对外可见的 R 草稿；最终生效事务会权威重建/对账。
  bool prime_partial_index = true;
};

// 一次建立/恢复作业的最终结果。
struct UniqueBuildResult {
  std::string build_id;
  UniqueIndexPhase phase = UniqueIndexPhase::kDisabled;
  std::uint64_t key_count = 0;
  std::uint64_t scanned_keys = 0;
  std::vector<UniqueConflict> conflicts;
};

// 反查的结构化结果。即使底层 Status 为 OK，也可用 index_available=false
// 明确区分“该快照视图没有索引”与“索引中有索引但没有这个值”。
struct UniqueLookupOutcome {
  bool index_available = false;
  bool found = false;
  std::string key;
  leveldb::Status status;
};

// ---- 区间对账的条件提交（optimistic concurrency / compare-and-swap） ----
// 具体类型 ReconcileRange / ReconciliationTicket 在 ReadSnapshot 之后定义。
class ReadSnapshot;

// 一致性读快照。由 Registry::NewSnapshot 创建；析构时释放。
// 可传给 Registry::Get / Exists / ListKeys，使读取固定在快照时刻。
class ReadSnapshot {
 public:
  ~ReadSnapshot();

  ReadSnapshot(const ReadSnapshot&) = delete;
  ReadSnapshot& operator=(const ReadSnapshot&) = delete;

  const leveldb::Snapshot* raw() const { return snapshot_; }

 private:
  friend class Registry;
  ReadSnapshot(leveldb::DB* db, const leveldb::Snapshot* snapshot)
      : db_(db), snapshot_(snapshot) {}

  leveldb::DB* db_;
  const leveldb::Snapshot* snapshot_;
};

// ---- 区间对账的条件提交（optimistic concurrency / compare-and-swap） ----

// 对账区间（按业务键字节序比较的半开区间 [begin, end)）。
// begin/end 为业务键（不含内部命名空间前缀），可以包含任意字节。
struct ReconcileRange {
  std::string begin;  // 包含
  std::string end;    // 不包含
};

// BeginReconciliation 的结构化结果：一个一致性读快照 + 与该时点对应的
// 不透明对账凭据（token）。token 可由调用方持久化并跨进程重开使用。
struct ReconciliationTicket {
  ReconcileRange range;
  std::uint64_t base_revision = 0;  // 凭据时点的全局修订版本（诊断/测试用）
  std::unique_ptr<ReadSnapshot> snapshot;  // 与凭据同一时点的一致性快照
  std::string token;  // 不透明、可持久化的对账凭据（含校验和）
};

// 判断一个状态是否为“对账冲突”：取得凭据后区间内已有其他成功提交。
// 冲突状态为 InvalidArgument，消息以固定前缀开头。
bool IsReconciliationConflict(const leveldb::Status& status);

// 冲突状态消息的固定前缀（同时供测试与 CLI 使用）。
extern const char* const kReconcileConflictPrefix;

class Registry {
 public:
  struct Options {
    // 数据库不存在时是否创建。
    bool create_if_missing = true;
    // 数据库已存在时是否直接报错。
    bool error_if_exists = false;
    // 每个已确认提交是否 fsync WAL。本系统要求“确认即持久”，默认 true。
    bool sync_writes = true;
    int max_open_files = 1000;
    std::size_t write_buffer_size = 4 * 1024 * 1024;  // 4 MiB
  };

  // 打开（或创建）位于 db_path 的登记库。成功时 *registry 非空。
  static leveldb::Status Open(const std::string& db_path,
                              std::unique_ptr<Registry>* registry);
  static leveldb::Status Open(const std::string& db_path,
                              std::unique_ptr<Registry>* registry,
                              const Options& options);

  ~Registry();

  Registry(const Registry&) = delete;
  Registry& operator=(const Registry&) = delete;

  // ---- 普通业务读写（每一次都是独立的已确认写入，归属为“普通写入”） ----

  // 读取业务键；不存在返回 Status::NotFound()。
  // snapshot 非空时在该快照视图中读取。
  leveldb::Status Get(const std::string& key, std::string* value,
                      const ReadSnapshot* snapshot = nullptr) const;

  // 判断键是否存在（可基于快照）。
  leveldb::Status Exists(const std::string& key, bool* exists,
                         const ReadSnapshot* snapshot = nullptr) const;

  // 普通写入：新增或覆盖。索引已生效时，若操作结束后同一完整值会被
  // 另一个不同键持有，则返回 InvalidArgument；*conflict（若非空）填入
  // 至少一对冲突键，且整笔写入不生效。
  leveldb::Status Put(const std::string& key, const std::string& value,
                      UniqueConflict* conflict = nullptr);

  // 普通删除（键不存在也视为一次已确认的删除写入，会转移归属）。
  // 删除会在同一原子批中更新反查索引；不会产生重复归属。
  leveldb::Status Erase(const std::string& key,
                        UniqueConflict* conflict = nullptr);

  // 列出全部业务键（内部 U 命名空间），顺序为 LevelDB 键序。
  // snapshot 非空时基于快照枚举。
  leveldb::Status ListKeys(std::vector<std::string>* keys,
                           const ReadSnapshot* snapshot = nullptr) const;

  // ---- 自动导入批次 ----

  // 原子导入一个批次。batch_id 必须非空且此前未导入过（重复返回
  // InvalidArgument，消息含 "already imported"）。
  // changes 中同一键出现多次时以最后一条变更为准，撤销信息记录该键在批次前的
  // 真实状态（值/是否存在/此前归属）。
  //
  // 唯一索引已生效时，按整个批次结束后的值归属统一判断：批次内部交换两个
  // 键的值可以成功；任何会使两个不同键持有同一完整值的批次都在提交前被拒绝，
  // 业务数据、归属、批次记录、反查索引与订阅日志均不写入。conflict 可选地
  // 接收第一对冲突键。
  leveldb::Status ImportBatch(const std::string& batch_id,
                              const std::vector<Change>& changes,
                              UniqueConflict* conflict = nullptr);

  // 查询批次元数据与（若已撤回）原始撤回结果。
  leveldb::Status GetBatchInfo(const std::string& batch_id,
                               BatchInfo* info) const;

  // ---- 在线撤回（幂等） ----

  // 撤回指定批次。
  //   * 批次不存在 -> Status::NotFound()；
  //   * 批次已撤回 -> 直接返回首次撤回时持久化的完全相同的 RollbackResult，
  //     不再改动任何数据（重送/崩溃恢复后的重送走此路径）；
  //   * 否则执行归属判定并在单个原子 WriteBatch 中完成全部恢复/保留决策的
  //     落盘以及撤回结果记录。
  leveldb::Status RollbackBatch(const std::string& batch_id,
                                RollbackResult* result,
                                UniqueConflict* conflict = nullptr);

  // ---- 唯一值反查索引（在线建立 / 状态 / 快照视图） ----

  // 持久化一个建立作业并返回其稳定 build_id，但不在调用线程中执行扫描。
  //   * 当前无索引或最近建立失败：生成（或使用 requested_build_id）新作业，
  //     状态落为 building；
  //   * 当前已有 building 作业：空 requested 时返回原 build_id；指定相同 ID
  //     时幂等返回；指定不同 ID 返回 InvalidArgument；
  //   * 当前索引已 ready：幂等返回当前 ready 索引的 build_id，不重建。
  // 崩溃后重开的进程可用返回/记录中的 build_id 调 BuildUniqueIndex 继续。
  leveldb::Status BeginUniqueIndex(
      std::string* build_id,
      const std::string& requested_build_id = std::string());

  // 发起建立：BeginUniqueIndex 后在本 Registry 的后台线程中执行完整建立。
  // 立即返回 build_id；用 GetUniqueIndexStatus / WaitForUniqueIndex 观察。
  // 同一 Registry 同时只有一个后台建立；重复调用同一作业是幂等的。
  leveldb::Status StartUniqueIndex(
      std::string* build_id = nullptr,
      const UniqueBuildOptions& options = UniqueBuildOptions());

  // 同步执行或恢复一个未完成（或失败后重试）的建立作业。成功时索引在一个
  // 原子提交点生效；发现同值异键时返回 InvalidArgument 并在 *result 中
  // 给出冲突对，状态持久为 failed。重开后凭原 build_id 调用本方法即可继续。
  leveldb::Status BuildUniqueIndex(
      const std::string& build_id,
      UniqueBuildResult* result = nullptr,
      const UniqueBuildOptions& options = UniqueBuildOptions());

  // 便捷接口：发起后台建立并等待其到达 ready/failed。返回值为建立结果状态；
  // 若因冲突失败，Status 为 InvalidArgument，*result 仍包含冲突键。
  leveldb::Status EnableUniqueIndex(
      UniqueBuildResult* result = nullptr,
      std::string* build_id = nullptr,
      const UniqueBuildOptions& options = UniqueBuildOptions());

  // 读取持久索引状态（线程安全；不要求当前没有写入）。后台线程的实时扫描
  // 进度会合并进 scanned_keys。
  leveldb::Status GetUniqueIndexStatus(UniqueIndexStatus* status) const;

  // 等待本进程后台建立结束。timeout_ms 为最大等待时间；UINT64_MAX 表示
  // 一直等待。返回 true 表示后台作业已结束（可用 GetStatus/Enable 结果查详情）。
  bool WaitForUniqueIndex(
      std::uint64_t timeout_ms = std::numeric_limits<std::uint64_t>::max());

  // 按完整原始值反查唯一业务键。
  //   * 当前/快照视图索引 ready 且值存在 -> OK，*key 为唯一键；
  //   * 索引 ready 但该值在视图中不存在 -> Status::NotFound；
  //   * 索引尚未生效、建立中/失败，或 snapshot 取自索引生效前 ->
  //     Status::InvalidArgument，消息以 "dirreg: unique reverse index is not
  //     available" 开头（可用 LookupUniqueKey 得到结构化 index_available）。
  // snapshot 非空时，正查与反查都固定在该 LevelDB 快照时点。
  leveldb::Status ReverseLookup(const std::string& value, std::string* key,
                                 const ReadSnapshot* snapshot = nullptr) const;

  // 结构化反查：不把“视图无索引”当作普通 NotFound。存储错误填入 outcome.status
  // 并返回该 Status；其余情况返回 OK，由 index_available/found 表达结果。
  UniqueLookupOutcome LookupUniqueKey(
      const std::string& value,
      const ReadSnapshot* snapshot = nullptr) const;

  // 创建当前时刻的一致性快照。
  leveldb::Status NewSnapshot(std::unique_ptr<ReadSnapshot>* snapshot) const;

  // ---- 区间对账的条件提交 ----
  //
  // BeginReconciliation：在写串行锁内取得“当前全局修订版本 + 一致性
  // LevelDB 快照 + 不透明凭据”。凭据与快照对应同一时点：之后调用方可
  // 用该快照做正查（Get/Exists/ListKeys）与反查（ReverseLookup）。
  // range 必须是非空半开区间（begin < end，按字节序）。
  // 该调用不产生持久写入；凭据只有在被成功提交消费时才落盘。
  leveldb::Status BeginReconciliation(
      const ReconcileRange& range, ReconciliationTicket* ticket) const;

  // CommitReconciliation：凭 token 原子提交一批区间内变更（新增/覆盖/
  // 删除），并在同一 WriteBatch 中维护归属、唯一反查索引、订阅日志与
  // 修订版本。
  //   * 取得凭据后只要有成功提交触及区间中的任意键（即使值又变回原字节、
  //     同字节重写，或经历“新增后删除”），返回对账冲突（可用
  //     IsReconciliationConflict 判别），整批不生效；
  //   * 区间外提交与只改内部状态的操作不使凭据失效；
  //   * 唯一索引已生效时，变更仍须通过整笔终态唯一性业务规则，冲突时
  //     返回普通的唯一索引冲突状态且凭据未被消费，可用同一凭据修正后重试；
  //   * 同一凭据重送“同一批更正”（规范化后逐字节相同）返回首次的成功
  //     结果且下游只有一笔；同一凭据提交另一批更正返回 InvalidArgument；
  //   * 崩溃/重开后凭原 token 可直接提交或得到对账冲突；WAL 尾部残缺的
  //     更正视为从未发生，凭据仍可正常使用。
  leveldb::Status CommitReconciliation(const std::string& token,
                                       const std::vector<Change>& changes,
                                       UniqueConflict* conflict = nullptr);

  // 对整个键范围执行一次同步 compaction（维护/测试用；撤回不依赖它）。
  void CompactAll();

  const std::string& path() const { return path_; }

  // 底层 LevelDB 句柄（供高级用途/测试直接观察）。
  leveldb::DB* raw_db() const { return db_.get(); }

  // 安装同步提交日志钩子（dirreg_sync 层使用）。安装后，每一次
  // Put/Erase/ImportBatch/首次 Rollback 的业务 WriteBatch 都会在同一批内
  // 追加同步提交记录；重复撤回快路径与失败操作不触发钩子。
  void SetCommitJournal(std::shared_ptr<CommitJournal> journal);

  // 写串行锁。同步层在“订阅创建边界”捕获提交位置与一致性快照时持有它，
  // 使边界点与业务提交序列严格对齐（见 dirreg_sync.h 设计说明）。
  std::mutex& write_mutex() { return write_mu_; }

 private:
  Registry(std::unique_ptr<leveldb::DB> db, std::string path, Options options);

  // 若安装了提交日志钩子，把本次提交的同步记录追加进 batch；
  // 未安装时为空操作（旧用法/既有测试行为完全不变）。
  leveldb::Status AttachJournal(leveldb::WriteBatch* batch,
                                const JournalCommit& commit);

  // 内部键命名空间（首字节区分，与业务键空间隔离，任意业务键都不会冲突）：
  //   'U' + user_key   -> 业务值
  //   'O' + user_key   -> 归属标记（最后一次写入该键的提交者）
  //   'B' + batch_id   -> 批次记录（撤销信息 + 撤回结果）
  static std::string UserKey(const std::string& key);
  static std::string OwnerKey(const std::string& key);
  static std::string BatchKey(const std::string& batch_id);
  // 普通业务写入的归属标记值（对账提交与 Put/Erase 共用同一格式）。
  static std::string NormalOwnerValue();

  leveldb::ReadOptions MakeReadOptions(const ReadSnapshot* snapshot) const;
  leveldb::WriteOptions MakeWriteOptions() const;

  // 一次业务事务对 U 命名空间中单个键的“操作结束后最终状态”。
  struct IndexMutation {
    std::string key;
    bool put = true;             // false 表示该键在事务结束时不存在
    std::string value;           // put == true 时的完整原始值
  };

  // 索引 ready 时，在 *batch 中追加反查键的删除/写入，并按整笔事务的最终
  // 归属做冲突判定。必须持有 write_mu_ 调用；校验失败时不修改数据库，
  // 但 *batch 可能已被追加部分 R 操作——调用方直接丢弃该 batch 即可。
  leveldb::Status ApplyUniqueIndex(
      leveldb::WriteBatch* batch,
      const std::vector<IndexMutation>& mutations,
      UniqueConflict* conflict);

  // ---- 区间对账的修订版本机制（实现见 dirreg_reconcile.cc） ----
  //
  // 每个业务键在 V 命名空间持有一个单调修订版本（u64 小端）；G 命名空间
  // 的单键保存全局修订高水位。任何成功的业务写事务（Put/Erase/Import/
  // Rollback/对账提交）都会把受影响键的版本推进到一个新分配的全局版本，
  // 因此“同字节重写”“改回原值”“新增后删除”都会留下可判定的修订痕迹，
  // 且该痕迹与业务数据同批原子落盘、随 compaction 永久保留（删除业务键
  // 不会删除其 V 标记）。

  // 读取全局修订高水位（无记录时 *out=0）。必须持有 write_mu_ 调用。
  // 读盘失败或记录损坏返回非 OK，调用方必须中止而不是按 0 继续。
  leveldb::Status ReadGlobalRevision(std::uint64_t* out) const;

  // 为一次业务事务把 affected_user_keys 的修订版本推进到新分配的全局
  // 版本，并把 V/G 写入追加进 *batch。必须持有 write_mu_ 调用。
  // affected_user_keys 已由调用方按业务键去重；assigned_revision 非空时
  // 回传本次事务分配到的修订版本。
  leveldb::Status BumpRevisions(
      leveldb::WriteBatch* batch,
      const std::vector<std::string>& affected_user_keys,
      std::uint64_t* assigned_revision = nullptr);

  // 区间对账状态机的两个步骤（均在 CommitReconciliation 持锁后调用）。
  leveldb::Status BeginReconciliationLocked(
      const ReconcileRange& range, ReconciliationTicket* ticket) const;
  leveldb::Status CommitReconciliationLocked(
      const std::string& token, const std::vector<Change>& changes,
      UniqueConflict* conflict);

  // 建立作业的实际状态机（同步执行；BuildUniqueIndex 与后台线程共用）。
  leveldb::Status RunUniqueBuild(const std::string& build_id,
                                 UniqueBuildResult* result,
                                 const UniqueBuildOptions& options);
  void RunUniqueIndexWorker(const std::string& build_id,
                            UniqueBuildOptions options);

  std::unique_ptr<leveldb::DB> db_;
  std::string path_;
  Options options_;

  // 串行化所有复合写事务（普通写/导入/撤回），保证“判定-提交”原子。
  mutable std::mutex write_mu_;

  // 可选的同步提交日志钩子（dirreg_sync 安装）；为空时写路径行为与
  // 早期版本完全一致。
  std::shared_ptr<CommitJournal> commit_journal_;

  // ---- 唯一索引后台建立线程的进程内状态 ----
  // build_run_mu_ 串行化同一 Registry 内的建立状态机（后台线程与同步恢复）。
  std::mutex unique_build_run_mu_;

  // index_worker_mu_/cv_ 保护后台线程句柄与最近一次完成结果。
  mutable std::mutex index_worker_mu_;
  std::condition_variable index_worker_cv_;
  std::thread index_worker_;
  bool index_worker_done_ = true;
  std::string index_worker_id_;
  leveldb::Status index_worker_status_;
  UniqueBuildResult index_worker_result_;

  // 仅用于 GetUniqueIndexStatus 的实时进度；持久权威状态在 I 键中。
  std::atomic<std::uint64_t> index_scanned_{0};
  std::atomic<std::uint64_t> index_key_count_{0};
};

}  // namespace dirreg

#endif  // DIRREG_DIR_REGISTRY_H_
