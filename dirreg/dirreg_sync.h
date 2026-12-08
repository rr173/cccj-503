// dirreg_sync.h —— 目录登记库的持续同步（订阅 / 分页读取 / 确认 / 结束）
//
// 在 dir_registry.h 的“目录登记系统”之上提供面向多个独立下游目录的
// 订阅式持续同步能力：
//
//   1. CreateSubscription(page_size) 创建订阅并返回稳定的订阅 ID。
//      创建时刻在写串行锁内同时捕获“同步提交高水位 base_commit”与一个
//      LevelDB 一致性快照；全量阶段按业务键字节序分页，每页最多
//      page_size 条记录。全量页在创建时即物化为持久页记录（F 命名空间），
//      因此源进程中途退出、重开后，凭原订阅 ID 仍读到同一全量时点的
//      相同页内容与位置，已确认进度不丢、不需要重新全量同步。
//
//   2. ReadPage(sub_id) 按“下一个未确认页”交付：
//        - kFull        全量数据页（键值为创建时点快照内容）；
//        - kFullEnd     明确的全量阶段结束标识页（需 Ack）；
//        - kIncremental 一条已生效业务提交（稳定 commit_seq + 该提交
//                       实际写入/删除的全部业务键变更；导入与首次撤回的
//                       全部变更都在同一条记录内；首次撤回空恢复也有
//                       一条空变更记录；重复撤回与失败操作不产生记录）；
//        - kIdle        增量已追到读取时刻的最新提交，暂时无新变更
//                       （无 token、无需 Ack；之后有新提交时再读即得）。
//
//   3. Ack(sub_id, token) 确认一页。协议为严格的停等 + 幂等重放：
//        - 只有当前交付位置（ack_count 所指页）的 token 可确认；
//        - 未交付位置 / 伪造 token 返回 InvalidArgument；
//        - 重复确认已确认页返回 duplicate=true 且不改变进度，
//          绝不会跳过后续数据；
//        - 确认进度与订阅状态在单个 LevelDB 事务中 sync 落盘，
//          确认应答丢失或进程故障后重开，未确认页可重读且内容/位置
//          与首次完全一致，已确认页不再交付。
//
//   4. EndSubscription(sub_id) 结束订阅（幂等），释放其历史保留责任；
//      ReclaimHistory() 按所有未结束订阅的确认进度计算全局可清理水位，
//      删除不再需要的 C 提交记录与已确认/已结束订阅的 F 全量页；
//      随后 CompactAll() / Maintenance() 经 compaction 物理释放空间。
//      暂停的慢订阅会持续钉住其尚未确认的全部提交与全量页。
//
// 存储布局（与 U/O/B 同库，首字节命名空间互不冲突）：
//   'C' + u64be(commit_seq) -> 提交记录（SyncCommit 编码）
//   'J'                     -> u64le? 不，u64 大端的提交位置高水位
//   'S' + sub_id            -> 订阅状态（分页大小/边界/全量页数/ack_count/ended）
//   'F' + sub_id + '\x00' + u32be(page_no) -> 物化的全量页记录
//
// 线程模型：SyncRegistry 的方法可多线程并发调用（底层 Registry/LevelDB
// 线程安全，业务写仍由 Registry 写锁串行化）；同一个 Subscription 句柄
// 内部有互斥保护。一个订阅按“单消费者停等”模型驱动；不同订阅各自独立
// 进度，可在不同时间创建。

#ifndef DIRREG_DIRREG_SYNC_H_
#define DIRREG_DIRREG_SYNC_H_

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "dir_registry.h"
#include "leveldb/status.h"

namespace dirreg {

class SyncRegistry;

// 同步流中的单条业务键变更（与一次提交实际写入/删除一致）。
struct SyncChange {
  enum Op { kPut = 0, kDelete = 1 };

  std::string key;        // 业务键（任意字节串）
  Op op = kPut;
  std::string value;      // 仅 op == kPut 有效

  static SyncChange Put(std::string key, std::string value);
  static SyncChange Delete(std::string key);
};

// 一次 ReadPage 交付的一页。
struct SyncPage {
  enum Kind {
    kFull = 0,         // 全量数据页
    kFullEnd = 1,      // 全量阶段结束标识
    kIncremental = 2, // 增量提交记录
    kIdle = 3          // 暂时没有新的增量提交
  };

  Kind kind = kIdle;
  std::string sub_id;

  // 订阅内连续页序号（0 起）。kFull/kFullEnd/kIncremental 时即 token
  // 所确认的页序号；kIdle 时为“下一个待交付页”的序号。
  uint64_t ordinal = 0;

  // 确认令牌；仅 kFull/kFullEnd/kIncremental 非空，原样传给 Ack。
  std::string token;

  // kIncremental：该提交的稳定全局位置（C 命名空间序号，单调连续）。
  uint64_t commit_seq = 0;

  // 读取时刻日志高水位（最新提交位置）。
  uint64_t latest_seq = 0;

  // 订阅创建时约定的全量页上限与全量时点规模（便于消费者对账）。
  uint32_t page_size = 0;
  uint64_t full_records = 0;  // 全量时点业务键总数
  uint64_t full_pages = 0;    // 全量数据页数 P（结束标识占序号 P）

  // 读取时刻持久化的已确认页数（= 下一个待交付页序号）。
  uint64_t ack_count = 0;

  // 本页携带的变更：
  //   kFull        -> 该页的业务键/值（按字节序，至多 page_size 条）；
  //   kFullEnd     -> 空；
  //   kIncremental -> 该提交的全部最终变更（可能为空向量，表示空变更提交）；
  //   kIdle        -> 空。
  std::vector<SyncChange> changes;

  bool IsDataPage() const {
    return kind == kFull || kind == kIncremental;
  }
};

// 订阅进度快照（ListSubscriptions / GetSubscription / Subscription::Progress）。
struct SubProgress {
  std::string id;
  uint32_t page_size = 0;
  uint64_t base_commit = 0;   // 创建时的提交高水位；增量从 base+1 开始
  uint64_t full_records = 0;  // 全量时点业务键数
  uint64_t full_pages = 0;    // 全量数据页数
  uint64_t ack_count = 0;     // 已确认页数（下一个待交付序号）
  bool ended = false;

  uint64_t head_commit = 0;       // 当前日志高水位
  bool marker_acked = false;      // 全量结束标识是否已确认（进入增量）
  uint64_t next_commit_seq = 0;   // 下一条待读增量提交位置
  bool caught_up = false;         // 下一条增量尚不存在（已到最新）
};

// Ack 结果。
struct AckResult {
  uint64_t ack_count = 0;  // 确认后的持久化已确认页数
  bool duplicate = false;  // true 表示该 token 此前已确认（幂等重复应答）
};

// 一个已打开的订阅句柄。所有方法线程安全（句柄内串行化）；
// 典型用法是单消费者线程循环 ReadPage -> 应用 -> Ack。
class Subscription {
 public:
  ~Subscription();

  Subscription(const Subscription&) = delete;
  Subscription& operator=(const Subscription&) = delete;

  const std::string& id() const { return id_; }

  // 读取下一个未确认页；无新增量时返回 OK 且 page->kind == kIdle。
  leveldb::Status ReadPage(SyncPage* page);

  // 确认 page->token（或此前收到的 token）。
  leveldb::Status Ack(const std::string& token, AckResult* result = nullptr);

  // 结束订阅（幂等）。
  leveldb::Status End();

  // 读取当前持久化进度。
  leveldb::Status Progress(SubProgress* progress);

 private:
  friend class SyncRegistry;
  Subscription(SyncRegistry* owner, std::string id);

  SyncRegistry* owner_;
  std::string id_;
  std::mutex mu_;
};

// 同步登记库：拥有并打开底层 Registry，安装提交日志钩子，提供订阅管理、
// 分页读取、确认、结束、历史回收与维护。
class SyncRegistry {
 public:
  // 打开（或创建）位于 db_path 的同步登记库。options 透传给 Registry
  // （默认 sync_writes=true：每次确认/提交即 fsync）。
  static leveldb::Status Open(const std::string& db_path,
                              std::unique_ptr<SyncRegistry>* out,
                              const Registry::Options& options =
                                  Registry::Options());

  ~SyncRegistry();

  SyncRegistry(const SyncRegistry&) = delete;
  SyncRegistry& operator=(const SyncRegistry&) = delete;

  // 底层登记系统（业务读/快照/批次查询等直接复用其 API）。
  Registry* registry() const { return reg_.get(); }
  leveldb::DB* raw_db() const { return reg_->raw_db(); }
  const std::string& path() const { return path_; }

  // ---- 业务提交（全部自动写入同步提交日志） ----
  // 语义与 Registry 同名方法完全一致；区别仅在于这些提交会在同一原子批
  // 内追加一条 C 提交记录，可供订阅增量交付。
  leveldb::Status Put(const std::string& key, const std::string& value,
                      UniqueConflict* conflict = nullptr);
  leveldb::Status Erase(const std::string& key,
                        UniqueConflict* conflict = nullptr);
  leveldb::Status ImportBatch(const std::string& batch_id,
                               const std::vector<Change>& changes,
                               UniqueConflict* conflict = nullptr);
  leveldb::Status RollbackBatch(const std::string& batch_id,
                                RollbackResult* result,
                                UniqueConflict* conflict = nullptr);

  // ---- 订阅管理 ----

  // 创建新订阅，page_size 为全量阶段每页最多业务记录数（>=1）。
  // 生成的订阅 ID 通过 *sub_id 返回（形如 "sub-" + 8 位十六进制）。
  leveldb::Status CreateSubscription(uint32_t page_size,
                                     std::string* sub_id);

  // 用调用方指定的稳定 ID 创建订阅（便于跨进程/崩溃恢复脚本使用）。
  // 若该 ID 已存在且 page_size 一致，则幂等返回已有订阅；
  // page_size 不一致返回 InvalidArgument。
  leveldb::Status CreateSubscription(const std::string& requested_id,
                                     uint32_t page_size,
                                     std::string* sub_id);

  // 按原 ID 重新打开订阅句柄（源进程重开后凭 ID 继续）。
  leveldb::Status OpenSubscription(const std::string& sub_id,
                                    std::unique_ptr<Subscription>* sub);

  // 列出全部订阅（含已结束）及其进度。
  leveldb::Status ListSubscriptions(std::vector<SubProgress>* subs);

  // 查询单个订阅进度；不存在返回 NotFound。
  leveldb::Status GetSubscription(const std::string& sub_id,
                                  SubProgress* progress) const;

  // ---- 一次性分页/确认/结束（每次调用都从持久状态加载，适合 CLI/新进程） ----
  leveldb::Status ReadPage(const std::string& sub_id, SyncPage* page);
  leveldb::Status Ack(const std::string& sub_id, const std::string& token,
                      AckResult* result = nullptr);
  leveldb::Status EndSubscription(const std::string& sub_id);

  // ---- 有界历史回收与维护 ----

  // 删除“不再被任何未结束订阅需要”的 C 提交记录，以及已确认/已结束
  // 订阅的物化全量页。返回删除数量（可为 nullptr）。
  // 注意：本调用只删除键；物理空间需随后 CompactAll() 释放。
  leveldb::Status ReclaimHistory(uint64_t* deleted_commit_records = nullptr,
                                 uint64_t* deleted_full_pages = nullptr);

  // 强制 flush memtable 并对整个键范围做同步 compaction（释放已删除/
  // 旧版本空间；调用前应释放所有普通读快照）。
  void CompactAll();

  // 回收 + 多轮全量压实，便于预算验证/维护命令直接调用。
  leveldb::Status Maintenance(uint64_t* deleted_commit_records = nullptr,
                              uint64_t* deleted_full_pages = nullptr);

  // 当前提交位置高水位（J 键；无同步提交时为 0）。
  leveldb::Status JournalHead(uint64_t* head) const;

 private:
  friend class Subscription;
  friend class SyncReplicator;

  SyncRegistry(std::unique_ptr<Registry> reg, std::string path,
               Registry::Options options,
               std::shared_ptr<class SyncJournal> journal);

  struct SubState;  // 内部持久化状态（定义在 .cc）

  leveldb::Status LoadState(const std::string& id, SubState* st) const;
  leveldb::Status SaveState(const SubState& st, bool sync);
  leveldb::Status LoadAllStates(std::vector<SubState>* states) const;
  leveldb::Status BuildPage(const SubState& st, uint64_t ordinal,
                            SyncPage* page) const;
  static SubProgress MakeProgress(const SubState& st, uint64_t head);

  std::unique_ptr<Registry> reg_;
  std::string path_;
  Registry::Options options_;
  std::shared_ptr<SyncJournal> journal_;

  // 串行化同一订阅状态的“读-改-写”确认/结束操作（不同订阅互不阻塞）。
  std::mutex state_mu_;
};

// 参考下游复制器：把一个订阅的流持续应用到另一个（下游）Registry 副本。
//
// 每个数据页先幂等写入目标库（全量页 Put；增量按变更 Put/Erase），
// 应用成功后才 Ack 源订阅。若应用后、Ack 前进程故障，重开后该页会被
// 重新交付并再次幂等应用，随后 Ack——目标副本最终与源目录一致。
// target 为 nullptr 时退化为“只读消费并确认”（不落下游副本）。
class SyncReplicator {
 public:
  // source 必须比 replicator 活得久；target 为下游副本库（由调用方持有）。
  SyncReplicator(SyncRegistry* source, std::string sub_id, Registry* target);

  // 推进一页。
  //   *applied == true  : 处理并确认了一个数据页/结束标识页；
  //   *applied == false : 当前为 kIdle（已追上最新提交）。
  // page_out 非空时回传本页内容。
  leveldb::Status Step(bool* applied, SyncPage* page_out = nullptr);

  // 循环 Step 直到 kIdle；processed 为处理并确认的页数（可为空）。
  // max_pages >= 0 时最多处理这么多页（用于分步/暂停驱动）。
  leveldb::Status RunUntilIdle(uint64_t* processed = nullptr,
                               int64_t max_pages = -1);

 private:
  SyncRegistry* src_;
  std::string sub_id_;
  Registry* dst_;
};

}  // namespace dirreg

#endif  // DIRREG_DIRREG_SYNC_H_
