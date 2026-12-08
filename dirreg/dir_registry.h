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
#include <memory>
#include <mutex>
#include <string>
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

  // 普通写入：新增或覆盖。
  leveldb::Status Put(const std::string& key, const std::string& value);

  // 普通删除（键不存在也视为一次已确认的删除写入，会转移归属）。
  leveldb::Status Erase(const std::string& key);

  // 列出全部业务键（内部 U 命名空间），顺序为 LevelDB 键序。
  // snapshot 非空时基于快照枚举。
  leveldb::Status ListKeys(std::vector<std::string>* keys,
                           const ReadSnapshot* snapshot = nullptr) const;

  // ---- 自动导入批次 ----

  // 原子导入一个批次。batch_id 必须非空且此前未导入过（重复返回
  // InvalidArgument，消息含 "already imported"）。
  // changes 中同一键出现多次时以最后一条变更为准，撤销信息记录该键在批次前的
  // 真实状态（值/是否存在/此前归属）。
  leveldb::Status ImportBatch(const std::string& batch_id,
                              const std::vector<Change>& changes);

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
                                RollbackResult* result);

  // 创建当前时刻的一致性快照。
  leveldb::Status NewSnapshot(std::unique_ptr<ReadSnapshot>* snapshot) const;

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

  leveldb::ReadOptions MakeReadOptions(const ReadSnapshot* snapshot) const;
  leveldb::WriteOptions MakeWriteOptions() const;

  std::unique_ptr<leveldb::DB> db_;
  std::string path_;
  Options options_;

  // 串行化所有复合写事务（普通写/导入/撤回），保证“判定-提交”原子。
  mutable std::mutex write_mu_;

  // 可选的同步提交日志钩子（dirreg_sync 安装）；为空时写路径行为与
  // 早期版本完全一致。
  std::shared_ptr<CommitJournal> commit_journal_;
};

}  // namespace dirreg

#endif  // DIRREG_DIR_REGISTRY_H_
