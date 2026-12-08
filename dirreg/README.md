# 目录登记系统：基于 LevelDB 的自动导入批次在线撤回 + 多下游持续订阅同步

本目录在随仓库提供的 LevelDB 1.20 C++ 源码（`/workspace`）之上，实现了一个
**目录登记系统**：业务键值的普通读写、带业务 ID 的自动导入批次（新增/覆盖/删除），
满足严格语义的**在线批次撤回**，以及面向多个独立下游目录的**订阅式持续同步层**
（`dirreg_sync`：同一提交时点的全量分页 + 按提交顺序的增量记录 + 可持久化的
分页确认 + 结束订阅 + 有界历史回收）。

- 批次导入 / 归属标记 / 幂等撤回：`dir_registry.h` / `dir_registry.cc`
  （详见本文第 1–9 节）；
- 订阅同步：`dirreg_sync.h` / `dirreg_sync.cc`（详见本文第 10–16 节）；
- 两套 C++ 测试与两个 Python 崩溃 E2E，均由 `make check` 一键运行。

## 1. 需求与实现的对应关系

| 需求 | 实现机制 | 验证 |
| --- | --- | --- |
| 批次由带业务 ID 的多个键变更组成（新增/覆盖/删除） | `Registry::ImportBatch(batch_id, changes)`；同一 WriteBatch 内提交数据、归属标记与批次记录；同键多条变更以最后一条为准，撤销信息记录批次前真实状态 | `TestBasicLifecycle`、`TestRandomModel` |
| 仅当当前值仍由目标批次最后写入时才恢复前值/原先不存在 | 每个业务键有独立**归属标记** `O<key>`，值为 `\x01<batch_id>`（普通写入为 `\x00`）；撤回逐键比对归属，**不比较值字节** | `TestLaterWritersPreserved`（含后来写入与批次值逐字节相同的用例） |
| 后来被其他已确认写入更改的键保持后来状态 | 归属不匹配的键完全不写入，列入 `preserved`；普通 `Put/Erase` 与其他批次导入都会在同一原子批中转移归属 | 同上；`TestRandomModel` 300 轮随机交错模型 |
| 应答列出恢复与保留的键 | `RollbackResult{restored, preserved}`，顺序与批次键首次出现顺序一致；CLI 输出 `RESTORED/PRESERVED` | 全部测试与 CLI 冒烟 |
| 相同撤回请求重送得到同一结果 | 撤回结果与恢复写入、批次状态在**同一个 LevelDB WriteBatch** 中落盘；再次撤回（含重开后）走持久化结果快路径，原样返回 | `TestBasicLifecycle`（同进程+重开）、`TestRandomModel`、崩溃用例 A/B |
| 正常业务读写继续接收 | 读/快照不持写锁，与写并发；写事务经进程内 `std::mutex` 串行化以保证“判定-提交”原子；LevelDB 自身多线程安全 | `TestConcurrentCommitters`（8 写线程+4 快照读线程，960 键重开审计） |
| 多并发提交者、持久快照、后台 compaction | 全部元数据与数据同库；快照为 LevelDB Snapshot；撤回是单 WriteBatch，快照序列不可能落在批中间；`CompactAll()` 后撤回正常 | `TestSnapshotAtomicity`（观察者线程断言快照中整批 OLD 或整批 NEW）、`TestCompactionAfterCompaction` |
| 目标批次被压实后仍可撤回 | 批次记录/撤销信息/归属都是普通键，compaction 不删除；`CompactRange(nullptr,nullptr)` 后撤回并校验 | `TestCompactionAfterCompaction` |
| 快照分别读撤回前后两版本、看不到半恢复 | 撤回整体一个原子批；主流程持有撤回前快照读取整批旧值，撤回后新读为整批新值；并发观察者永不遇到混合 | `TestBasicLifecycle`、`TestSnapshotAtomicity` |
| WAL 尾部只写出一部分 | 所有已确认提交 `sync=true`（WAL fsync）；LevelDB 恢复丢弃不完整/损坏尾部记录，完整记录照常回放 | `TestWALTailTorn`、`tests/crash_recovery.py` 用例 C |
| 已确认普通写入与完成的撤回重开后保留 | 提交即 fsync；批次记录与撤回结果原子持久；重开后校验 | 多个测试重开审计；崩溃脚本每个用例都新进程 `verify` |
| 应答未完成但撤回已生效：影响与结果一致；否则重送可完成 | 撤回效果+结果标记同一事务：提交成功则结果必已持久，重送返回同一结果；未提交则 WAL 尾部被丢弃，重送重新执行 | 崩溃用例 A（`DIRREG_CRASH_AFTER_ROLLBACK_COMMIT=1` 确定性 `_exit(137)`）、用例 B（12 次随机延时 SIGKILL） |

## 2. 存储布局（同一个 LevelDB 数据库）

所有键都带一个命名空间首字节，业务键可为任意字节串且绝不会与内部键冲突：

```
'U' + <user_key>   -> 业务值（原样，业务读写直接可见）
'O' + <user_key>   -> 归属标记（最后一次确认写入该键的提交者）
'B' + <batch_id>   -> 批次记录（二进制编码：变更列表、每键的前值/是否存在/
                      前归属、撤回完成标志与 restored/preserved 结果）
```

归属标记取值：

- `\x00`：普通业务写入（`Put`/`Erase`）；
- `\x01` + `<batch_id>`：该导入批次是该键当前值的最后写入者；
- 批次导入时把当时的归属原样存入撤销信息；撤回恢复时把归属回退到批次前归属
  （普通写入或更早批次），使嵌套批次按相反顺序撤回时语义依然成立
  （见 `TestNestedBatchLineage`）；若批次前没有归属记录则删除归属键。

批次记录用带版本号、长度前缀、边界检查的私有编解码（`dir_registry.cc`），
截断/损坏会返回 `Status::Corruption` 而不是错误恢复。

## 3. 关键并发与崩溃论证

1. **判定与提交的原子性**：进程内一把 `write_mu_` 覆盖普通写、导入、撤回的
   “读归属/前值 → 决策 → 构造 WriteBatch → `DB::Write(sync)`”全过程。
   LevelDB 限制同一数据库同一时刻只允许一个进程打开；多个并发提交者以
   多线程方式工作，由此所有复合事务可线性化。
2. **撤回的物理原子性**：一次撤回对所有键的恢复/保留决策、归属回退、
   批次记录更新（含结果列表）全部放进**一个** `WriteBatch`。LevelDB 对
   WriteBatch 以单一序列号原子提交；崩溃时 WAL 中该批要么完整回放，要么
   因尾部不完整被整体丢弃，不存在“恢复了一半键”。
3. **幂等与应答一致性**：撤回事务把 `rollback.done=true` 与
   `restored/preserved` 列表写入批次记录。因此：
   - 事务提交后、应答返回前进程崩溃 → 重开重送走快路径，返回的列表与
     首次将返回的列表逐字节相同，且不再写数据；
   - 事务未提交（崩溃在 WAL 写出期间）→ 批次记录仍是未撤回状态，重送
     重新执行完整判定，得到当时的正确结果。
4. **持久化**：默认 `Options::sync_writes=true`，每次确认的提交都 fsync WAL；
   进程被 `SIGKILL` 不影响已 fsync 的记录。WAL 尾部的撕裂/垃圾由 LevelDB
   日志读取器按校验和与长度判定丢弃（`log_reader.cc` 中 `kEof/kBadRecord`
   路径），库仍可正常打开。
5. **快照**：`Registry::NewSnapshot` 包装 LevelDB Snapshot；快照创建在 LevelDB
   内部锁下取得当前最后序列号，不可能落在一个 WriteBatch 的条目之间。

## 4. 构建

依赖：g++（C++17）、GNU make、pthread；不需要 Snappy（本目录构建显式
`kNoCompression`；若系统装有 libsnappy，LevelDB 自身的构建会自动启用，
不影响本库）。

```bash
# 1) 构建随仓库的 LevelDB 静态库（约 1 分钟，16 核更快；产物在 ../out-static）
make -C /workspace out-static/libleveldb.a

# 2) 构建本系统的库对象、测试、CLI、崩溃辅助程序
make -C /workspace/dirreg all

# 或一键：构建 LevelDB + dirreg 全部产物
make -C /workspace/dirreg
```

产物：

- `dir_registry.o` + `dir_registry.h`：可嵌入的目录登记库（链接 `../out-static/libleveldb.a -pthread`）；
- `dirreg_sync.o` + `dirreg_sync.h`：订阅同步层（依赖 `dir_registry` 的提交日志钩子）；
- `dir_registry_test`：27k+ 断言的集成/并发/崩溃单元测试（11 组用例）；
- `dirreg_sync_test`：81 万+ 断言的订阅同步测试（9 组用例，含 64 MiB 预算）；
- `dirreg_cli`：目录登记/撤回命令行工具；
- `dirreg_sync_cli`：订阅/分页/确认/结束/回收/复制校验命令行工具；
- `dirreg_crash_helper`：崩溃恢复测试专用辅助程序。

## 4b. 订阅同步层构建与验证

```bash
make -C /workspace/dirreg sync-test         # 构建并运行 dirreg_sync_test
make -C /workspace/dirreg sync-crash-test   # python3 -I tests/sync_recovery.py
make -C /workspace/dirreg check             # 上述全部 + 原有两套测试
```

## 5. 运行全部验证

```bash
make -C /workspace/dirreg check        # C++ 测试 + Python 崩溃端到端
# 或分开运行：
make -C /workspace/dirreg test         # ./dir_registry_test（连跑稳定性可重复执行）
make -C /workspace/dirreg crash-test   # python3 -I tests/crash_recovery.py
```

最近一次实测结果：

- `dir_registry_test`：**27173 checks, 0 failures**，连续多次通过；
  覆盖 11 组用例：基础撤回（新增/覆盖/删除+快照两版本+幂等+重开）、
  后来写入保留（含字节相同）、嵌套批次 lineage、300 轮随机串行模型、
  compaction 后撤回、快照原子性观察者、8 写线程+4 读线程并发、
  WAL 尾部损坏、API 错误、自然 flush/compaction 压力、
  16 线程并发重送同一撤回。
  另用 `g++ -fsanitize=address,undefined` 构建运行，无任何 sanitizer 报告。
- `dirreg_sync_test`：**816913 checks, 0 failures**，连跑 3 次稳定
  （约 33–41 s/次）；ASan/UBSan 构建同样干净。覆盖 9 组用例：
  全量字节序分页（含 NUL/0xFF/前缀键）与快照不可变、增量提交语义
  （同值重写/空删除/导入与撤回整批一条/空变更记录/重复与失败不记录）、
  Ack 停等与跨重开持久、不同时间订阅独立性、回收水位与慢订阅保留、
  重开续传+WAL 撕裂、4 写线程+3 订阅线程+并发压实、`SyncReplicator`
  跨源/目标重开收敛、**64 MiB 预算场景**（实测暂停期源库约 420 MiB、
  全部追上并结束+释放快照+两轮压实+重开压实后 **4.23 MiB**）。
- `tests/crash_recovery.py`：**90 checks, 0 failures**：
  - 用例 A：`DIRREG_CRASH_AFTER_ROLLBACK_COMMIT=1` 确定性在撤回事务提交后
    `_exit(137)`，重开重送结果一致、2000 键逐字节校验前值；
  - 用例 B：12 轮、每轮 1500 键×2KB 的大批撤回，在 2–60ms 随机延时后
    `SIGKILL`（12/12 均在撤回执行中被杀死），恢复后全部收敛到
    `restored=1500 preserved=0`，`verify` 逐键通过，再次重送幂等；
  - 用例 C：干净关闭后向 WAL 追加垃圾与伪造残缺记录头，重开成功，
    已确认写入与已完成撤回保留，重送返回持久结果。
- `tests/sync_recovery.py`：**99 checks, 0 failures**，全部经
  `dirreg_sync_cli` 子命令、每次调用都是新进程：
  - 用例 A：5 个订阅前键 + `page_size=2` 全量分页（含未确认页跨进程
    重读一致），随后 8 个提交（普通写/同值覆盖/删除/导入/首次撤回/
    重复撤回/空恢复撤回/重复撤回）的增量记录逐 seq、逐键值对照期望模型，
    最终用原 `dirreg_cli` 校验源目录状态；
  - 用例 B：Ack 事务持久后注入 `_exit(137)`，重开进度已推进、旧 token
    重复确认 `duplicate=1` 不跳过、`v1:F:9` 被拒绝、结束后读取被拒；
  - 用例 C：同步库 WAL 尾部追加垃圾+残缺头后重开，`sub-list`/新写入/
    新订阅全量读取正常；
  - 用例 D：900 键导入后建订阅，`drive`（应用到下游副本+Ack）在
    15–220 ms 随机延时下被 `SIGKILL` 8 轮（8/8 被杀），每轮凭原 ID
    续跑；最终 drive 到 idle，`verify-replica` 逐键逐值
    `VERIFY_OK keys=900`，再次 drive 为 `pages=0`，中断后新写入按
    seq2 增量交付。

## 6. API 概览（`dir_registry.h`）

```cpp
namespace dirreg {

struct Change {
  static Change Put(std::string key, std::string value);
  static Change Delete(std::string key);
  std::string key;
  Change::Op op;
  std::string value;
};

struct RollbackResult {
  std::string batch_id;
  std::vector<std::string> restored;   // 已恢复到批次前状态的键
  std::vector<std::string> preserved;   // 因后来写入而保留的键
};

class Registry {
 public:
  struct Options {
    bool create_if_missing = true;
    bool error_if_exists = false;
    bool sync_writes = true;           // 确认即 fsync
    int max_open_files = 1000;
    std::size_t write_buffer_size = 4 << 20;
  };

  static leveldb::Status Open(const std::string& db_path,
                              std::unique_ptr<Registry>* r);
  static leveldb::Status Open(const std::string& db_path,
                              std::unique_ptr<Registry>* r,
                              const Options& opts);

  // 普通业务读写
  leveldb::Status Get(const std::string& key, std::string* value,
                      const ReadSnapshot* snap = nullptr) const;
  leveldb::Status Exists(const std::string& key, bool* exists,
                         const ReadSnapshot* snap = nullptr) const;
  leveldb::Status Put(const std::string& key, const std::string& value);
  leveldb::Status Erase(const std::string& key);
  leveldb::Status ListKeys(std::vector<std::string>* keys,
                            const ReadSnapshot* snap = nullptr) const;

  // 批次与撤回
  leveldb::Status ImportBatch(const std::string& batch_id,
                             const std::vector<Change>& changes);
  leveldb::Status GetBatchInfo(const std::string& batch_id, BatchInfo* info) const;
  leveldb::Status RollbackBatch(const std::string& batch_id,
                                RollbackResult* result);   // 幂等

  leveldb::Status NewSnapshot(std::unique_ptr<ReadSnapshot>* snap) const;
  void CompactAll();
  leveldb::DB* raw_db() const;
};

}  // namespace dirreg
```

错误通过 `leveldb::Status` 返回：批次不存在为 `NotFound`；空 ID/空批次/
重复批次为 `InvalidArgument`（重复消息含 `already imported`，因为
LevelDB 1.20 的 `Status` 没有 `AlreadyExists` 码）；记录损坏为 `Corruption`。

## 7. CLI 用法

```bash
C=./dirreg_cli
$C <db> put <key> <value>
$C <db> get <key>
$C <db> exists <key>            # 1/0
$C <db> delete <key>
$C <db> list
$C <db> import <batch-id> <spec.tsv>
# spec.tsv 每行： PUT<TAB><key><TAB><value>  或  DEL<TAB><key>
$C <db> rollback <batch-id>
#   ROLLBACK_OK batch=.. restored=n preserved=m
#   RESTORED<TAB><key> / PRESERVED<TAB><key>
$C <db> info <batch-id>
$C <db> compact
```

崩溃辅助程序 `dirreg_crash_helper` 的 `setup/rollback/recover/verify`
子命令供 `tests/crash_recovery.py` 驱动，也可手工用于故障演练；
环境变量 `DIRREG_CRASH_AFTER_ROLLBACK_COMMIT=1` 会在撤回事务提交后、
应答前以 `_exit(137)` 终止进程（仅测试注入）。

## 8. 目录结构

```
dirreg/
├── dir_registry.h          # 目录登记公共 API + 提交日志钩子接口 CommitJournal
├── dir_registry.cc         # 命名空间/编解码/事务/幂等撤回/崩溃注入/钩子挂载
├── dirreg_sync.h           # 订阅同步公共 API（SyncRegistry/Subscription/SyncReplicator）
├── dirreg_sync.cc          # 提交日志、订阅状态、全量物化页、Ack 协议、回收压实
├── dir_registry_test.cc    # 27k+ 断言集成测试（自带 main）
├── dirreg_sync_test.cc     # 81 万+ 断言同步测试（含 64 MiB 预算，自带 main）
├── dirreg_cli.cc           # 目录登记/撤回命令行工具
├── dirreg_sync_cli.cc      # 订阅/分页/确认/结束/drive/gc/verify-replica CLI
├── dirreg_crash_helper.cc  # 崩溃恢复演练辅助
├── tests/
│   ├── crash_recovery.py   # 批次撤回 SIGKILL / 提交后崩溃 / WAL 撕裂 E2E
│   └── sync_recovery.py    # 订阅同步跨进程 / Ack 崩溃 / WAL 撕裂 / SIGKILL drive E2E
├── Makefile
└── README.md
```

## 9. 边界与约束

- LevelDB 同一数据库同一时刻只允许**一个进程**打开（文件锁 `LOCK`）；
  多并发提交者按多线程模型支持，进程内写事务由本库串行化。需要多进程
  接入时应在本库之外加一个服务进程（CLI/库作为其存储层；`dirreg_sync_cli`
  的每个子命令本身就是“打开—操作—关闭”的可调用单元，Python E2E 即按
  跨进程模型驱动）。
- 业务键/值均为任意字节串（含 NUL、0xFF）；C++ API 与 `putb64`/`sub-read`
  的 base64 字段完整保留二进制；CLI 的 argv/TSV 仅用于简单文本场景。
- 本库不修改 `/workspace` 下的 LevelDB 源码；只使用其公共 API 与
  `out-static/libleveldb.a`（回收压实依赖 `CompactRange` 内部先
  `TEST_CompactMemTable` flush 的既有行为）。
- 同步提交日志覆盖经由 `SyncRegistry`（或安装了 `CommitJournal` 钩子的
  `Registry`）的全部四类业务提交；直接调用 `Registry::raw_db()->Write`
  绕过登记 API 的写入不在同步流保证范围内（与既有“业务读写走 Registry”
  的契约一致）。

---

# 第二部分：订阅式持续同步层（dirreg_sync）

## 10. 需求 → 机制 → 验证对照

| 需求 | 实现机制 | 验证 |
| --- | --- | --- |
| 下游首次订阅取得同一提交时点的全部键值，之后按提交顺序取变更 | 创建时在 `Registry::write_mu_` 内读日志高水位 `base` 并取 LevelDB 快照；全量按 `U` 命名空间字节序扫描、按 `page_size` 切页并**物化**为 `F<id>/<page>` 持久记录；增量交付 `C<seq>` 中 `seq>base` 的提交 | `S1`、Python `A` |
| 全量按业务键字节序分页，每页 ≤ 创建时约定记录数；后续增删改不改变全量视图 | 页大小存于订阅状态且不可变；全量页是创建时点快照的物化副本，之后源写入只改 `U`/`C`，不触碰 `F` | `S1`（含 NUL/0xFF/前缀键、未确认页在源变更后重读一致） |
| 全量读完有明确阶段结束标识；增量追到最新能识别暂时无变更 | 序号 `P=ceil(K/page_size)` 为可 Ack 的 `kFullEnd` 标识页；下一条增量 `seq>head` 时返回无 token 的 `kIdle` | `S1/S2/S3`、Python `A/B` |
| 每条增量记录对应一次已生效业务提交，含稳定位置与实际写入/删除的键值 | 四类写路径在构造同一 `WriteBatch` 时调用 `CommitJournal::AttachCommit`，把 `C<u64be(seq)>` 记录与 `J` 高水位**追加进同一批**；seq 在写锁内单调连续分配 | `S2`（seq1..9 逐条）、`S7`（800 提交三订阅连续） |
| 导入与首次撤回的全部变更在同一条记录；普通写同值也记录；首次撤回空恢复仍有一条空记录；重复撤回/失败操作无记录 | 钩子变更列表直接取自该批对 `U` 的最终写入（导入已按键去重取末条；撤回只含 restored）；幂等撤回快路径与参数/重复批次错误在钩子之前返回 | `S2`（同值 seq1/2、空撤回 seq8）、Python `A`（seq9/10/13 对照模型） |
| 订阅创建前的数据只经全量交付 | 边界 `base=创建时 head`；增量映射从 `base+1` 开始；旧 `C` 可被回收而 `F` 独立保留 | `S1`（9 个订阅前提交只在 idle.latest 体现）、`S4`（LATE 晚创建的全量含 EARLY 之后的写入） |
| 掉线/应答丢失后未确认页可重读，内容位置一致；确认成功页不再交付；重复确认不跳过；未交付位置不能确认 | 单消费者停等：`ReadPage` 永远交付 `ack_count` 所指页且页内容由持久键确定性重建；`Ack` 仅接受 `token.ordinal==ack_count`，持久化 `ack_count+1`（sync）；`ordinal<ack_count` 为幂等重复；`ordinal>ack_count` 拒绝 | `S3`（同进程+两次重开）、Python `B`（Ack 后 `_exit(137)`、旧 token duplicate、`v1:F:9` 拒绝） |
| 源进程全量中途退出/重开、增量提交与确认期间 WAL 尾部部分写入，原 ID 继续，同全量时点与已确认进度有效 | `S` 状态与 `F/C/J` 同在一个 LevelDB；Ack/创建均为单键/单批 sync 提交；C 与业务变更同批，WAL 撕裂由 LevelDB 恢复整体丢弃残缺批；重开 `SyncRegistry::Open` 从 `J` 恢复 seq 计数 | `S6`（三次重开+WAL 垃圾/残缺头）、Python `A/B/C/D` |
| 恢复后交付变更与实际生效写入完全一致 | 同步记录与业务数据原子同批；消费者逐条 FNV 哈希/逐键值校验；`SyncReplicator` 应用到副本后 `verify-replica` 全量比对 | `S2/S7/S8/S9`、Python `A/D`（900 键 8 次 SIGKILL 后 `VERIFY_OK keys=900`） |
| 多独立下游、不同时间创建、独立进度 | 每个订阅一个 `S<id>` 状态与独立 `F<id>*`；Ack 只改自己的状态；`ListSubscriptions` | `S4`、`S7`（3 订阅线程） |
| 有界历史回收：快订阅追上后暂停的慢订阅仍能读全部未确认提交和全量页 | `ReclaimHistory` 取所有未结束订阅阈值的最小值为水位：全量阶段阈值=`base`；增量阶段阈值=`base+ack_count-P-1`；已结束阈值=`head`；`F` 只删已确认页/已结束订阅页；持久 GC 游标 `G` 保证增量删除 | `S5`（慢停在 seq10 时 GC 只删 1..10，C11/C40 与 F2/F3 保留，随后完整重放 11..40）、`S9` |
| 回收历史经 compaction 释放；继续写入与新订阅不受旧历史影响 | 删除 `C/F` 键后 `CompactAll()`（内含 memtable flush + 逐级手动压实，底部丢弃旧版本与墓碑）；`J/G/S` 保留；新订阅全量读当前状态，新提交 seq 接续 | `S5`（GC+压实后新订阅 20 键、seq41）、`S9`（压实重开后新建 BUDGET-NEW 读 1000 键并收 seq100001） |
| 预算：1000 固定键×100 轮×独立 4KiB 不可压缩值，一快一慢；追上/结束、释放快照、压实后 ≤64 MiB；暂停期不得提前删历史达标 | `S9` 精确复现负载并对每条提交做哈希校验；暂停点断言源库 >64 MiB（实测 ~420 MiB）且第一次 GC 仅删慢订阅已确认的 1500 条；结束后 GC 删除其余 98500 条、两轮 `CompactAll`+重开再压实；`DirAllocatedBytes` 统计 `st_blocks*512` | `dirreg_sync_test [S9]`：**最终 4.23 MiB**（限值 64 MiB），暂停 423.2 MiB |
| 全量/增量读取期间多提交者、多一致性快照、后台 compaction 并行；导入撤回语义不变 | 同步读只走 LevelDB 快照/物化键，不持写锁；`S7` 4 写线程+3 消费线程+压实线程；原 27173 断言全绿 | `S7`、原 `dir_registry_test`、`crash_recovery.py` |

## 11. 存储布局（同一个 LevelDB 数据库，新增四个命名空间）

```
'U' + <user_key>          -> 业务值（既有，业务读写直接可见）
'O' + <user_key>          -> 归属标记（既有）
'B' + <batch_id>          -> 批次记录（既有）
'C' + u64be(commit_seq)   -> SyncCommit 编码：kind(普通/导入/撤回)+source_id
                             + 变更列表[(key, op, value)]；seq 从 1 单调连续
'J'                       -> u64be(最新提交 seq 高水位；与 C 记录同批写入)
'G'                       -> u64be(上次回收水位游标；维护性)
'S' + <sub_id>            -> SubscriptionState：page_size、base_commit、
                             full_records、full_pages(P)、ack_count、ended、
                             created_micros
'F' + <sub_id> + NUL + u32be(page_no) -> FullPage 编码：
                             [(key, value), ...]，每页 ≤ page_size 条
```

页序号（token 中的 ordinal）是订阅内的连续交付序号，与数据的映射为：

- `0 .. P-1`：全量数据页（`P = ceil(full_records / page_size)`）；
- `P`：全量结束标识页（`kFullEnd`，需 Ack）；
- `P+1 ..`：增量提交页，提交位置 `seq = base_commit + ordinal - P`。

因此 token 是确定性、自描述的：`v1:F:<ord>`、`v1:E:<P>`、`v1:I:<ord>:<seq>`。

**崩溃论证要点**：`C/J` 由 `CommitJournal` 钩子追加进 Registry 正在提交的
同一个 `WriteBatch`，与 `U/O/B` 变更原子提交；`S` 的 Ack 是单键 sync 写；
`F+S` 的创建是单个 sync `WriteBatch`。WAL 尾部撕裂时 LevelDB 恢复丢弃
不完整批，所以“业务变更、C 记录、J 水位、S 进度”始终处于同一一致状态；
全量页物化使全量时点不依赖进程内 LevelDB 快照对象，重开后逐字节重建。

## 12. C++ API 概览（`dirreg_sync.h`）

```cpp
namespace dirreg {

struct SyncChange { enum Op { kPut, kDelete }; std::string key, value; Op op; ... };
struct SyncPage {
  enum Kind { kFull, kFullEnd, kIncremental, kIdle };
  Kind kind; std::string sub_id, token;
  uint64_t ordinal, commit_seq, latest_seq, ack_count;
  uint32_t page_size; uint64_t full_records, full_pages;
  std::vector<SyncChange> changes;   // kIncremental 可能为空（空变更提交）
};
struct SubProgress { std::string id; uint32_t page_size; uint64_t base_commit,
    full_records, full_pages, ack_count, head_commit, next_commit_seq;
    bool ended, marker_acked, caught_up; };
struct AckResult { uint64_t ack_count; bool duplicate; };

class SyncRegistry {
 public:
  static Status Open(const std::string& db_path,
                     std::unique_ptr<SyncRegistry>* out,
                     const Registry::Options& options = Registry::Options());
  Registry* registry();                       // 业务 Get/快照/批次查询等

  // 业务提交（自动写同步日志）
  Status Put(key, value); Status Erase(key);
  Status ImportBatch(batch_id, const std::vector<Change>&);
  Status RollbackBatch(batch_id, RollbackResult*);

  // 订阅
  Status CreateSubscription(uint32_t page_size, std::string* sub_id);        // 自动 ID
  Status CreateSubscription(const std::string& id, uint32_t page_size,
                             std::string* sub_id);                            // 指定 ID（幂等）
  Status OpenSubscription(const std::string& id,
                          std::unique_ptr<Subscription>* sub);
  Status ReadPage(const std::string& id, SyncPage* page);                   // 一次性
  Status Ack(const std::string& id, const std::string& token, AckResult*);
  Status EndSubscription(const std::string& id);
  Status ListSubscriptions(std::vector<SubProgress>*);
  Status GetSubscription(const std::string& id, SubProgress*);

  // 回收/维护
  Status ReclaimHistory(uint64_t* deleted_commits = nullptr,
                        uint64_t* deleted_full_pages = nullptr);
  void CompactAll();
  Status Maintenance(uint64_t* = nullptr, uint64_t* = nullptr);  // 回收+压实
  Status JournalHead(uint64_t* head) const;
};

class Subscription {                 // OpenSubscription 得到；句柄内串行
  Status ReadPage(SyncPage*);
  Status Ack(const std::string& token, AckResult* = nullptr);
  Status End();
  Status Progress(SubProgress*);
};

// 参考复制器：ReadPage -> 幂等应用到下游 Registry -> Ack。
class SyncReplicator {
 public:
  SyncReplicator(SyncRegistry* source, std::string sub_id, Registry* target);
  Status Step(bool* applied, SyncPage* page_out = nullptr);
  Status RunUntilIdle(uint64_t* processed = nullptr, int64_t max_pages = -1);
};

}  // namespace dirreg
```

典型消费者循环：

```cpp
std::unique_ptr<SyncRegistry> src;
SyncRegistry::Open("/var/lib/dirreg", &src);
std::string sub;
src->CreateSubscription(256, &sub);          // 每页最多 256 个业务键
std::unique_ptr<Subscription> h;
src->OpenSubscription(sub, &h);
while (true) {
  SyncPage p;
  if (!h->ReadPage(&p).ok()) { /* 退避重试；订阅状态在源端持久 */ }
  if (p.kind == SyncPage::kIdle) { std::this_thread::sleep_for(1ms); continue; }
  ApplyToDownstream(p);                       // 全量 Put；增量按 op Put/Erase（幂等）
  h->Ack(p.token);                            // 失败/超时可直接重读同一页
}
```

故障恢复：消费者或源进程重启后，用同一 `sub_id` 调 `OpenSubscription`
（或一次性 `ReadPage/Ack`）即可从持久 `ack_count` 继续；未确认页内容由
`F/C` 持久记录确定性重建，与首次逐字节相同。

## 13. CLI 用法（`dirreg_sync_cli`，便于脚本/跨进程驱动）

```bash
C=./dirreg_sync_cli
$C <db> sub-create   <page-size> [sub-id]      # 打印 SUB_ID=...
$C <db> sub-read     <sub-id>                 # PAGE ... + 每行 CHANGE <op> <key-b64> <val-b64>
$C <db> sub-ack      <sub-id> <token>         # ACK_OK ack_count=n duplicate=0|1
#   DIRREG_SYNC_CRASH_AFTER_ACK=1 时确认持久后 _exit(137)（测试注入）
$C <db> sub-end      <sub-id>
$C <db> sub-progress <sub-id>
$C <db> sub-list
$C <db> put          <key> <value>           # 同步日志内建的业务写
$C <db> putb64       <key-b64> <value-b64>   # 二进制安全
$C <db> erase        <key>
$C <db> import      <batch-id> <spec.tsv>   # 与 dirreg_cli 相同 TSV
$C <db> rollback    <batch-id>
$C <db> drive       <sub-id> [target-db] [max-pages]
#   进程内循环 ReadPage->应用到 target-db 副本->Ack 到 idle；打印 DRIVE_DONE
$C <db> gc          # ReclaimHistory + CompactAll
$C <db> compact
$C <db> measure     # BYTES blocks=<分配块*512> apparent=<表观字节>
$C <db> verify-replica <target-db>           # 逐键逐值比对源与下游副本
```

`tests/sync_recovery.py` 即用这些子命令完成跨进程、SIGKILL 与 WAL 撕裂
端到端验证（`python3 -I tests/sync_recovery.py`）。

## 14. 有界历史回收与 64 MiB 预算的设计要点

1. **保留责任按订阅独立计算**：每个未结束订阅都可能从其当前 `ack_count`
   重放，因此回收水位是所有订阅阈值的最小值；暂停的慢订阅即使从不调用
   GC，也会钉住其未确认的全部 `C` 与自己的 `F` 页。
2. **回收只删安全区间**：持久游标 `G` 记录上次水位，本次只删
   `(G, w]`；删除分批（每批 4096 条）且 `sync=false`（维护性操作，
   丢失只导致下次幂等重删）；`F` 页按 `page_no < ack_count` 或订阅
   ended 删除。
3. **物理释放靠 compaction**：`CompactAll()` 调 `CompactRange(null,null)`，
   其内部先 `TEST_CompactMemTable()` 把含删除的 memtable flush，再逐级
   手动压实；所有读快照释放后，底部压实丢弃旧版本与删除墓碑。预算用例
   额外执行两轮压实 + 重开后再压实，测量 `st_blocks*512`。
4. **预算实测**：1000 个固定键、100 轮、每次独立 MT19937 生成的
   4096 字节随机值（无压缩，LevelDB 显式 `kNoCompression`），两个订阅
   在建库时创建（快订阅线程逐条哈希校验并应用到副本；慢订阅确认 1500
   条后暂停）。负载结束时第一次 GC 仅删除慢订阅已确认的 1..1500，
   暂停期源库 **~420 MiB > 64 MiB**（证明未提前删历史）；慢订阅随后
   逐条哈希校验追完 1501..100000；两订阅结束、释放读快照、删除下游
   副本目录、GC 删除其余 98500 条、压实并重开压实后，源同步库及附属
   持久文件总计 **4.23 MiB ≤ 64 MiB**；新建订阅仍能全量读到 1000 个
   最新键并收到 `seq=100001` 的新提交。

## 15. 并发与故障模型

- 业务写（含同步钩子追加）仍由 `Registry::write_mu_` 串行化，
  “判定—构造同一批—提交”原子；`SyncRegistry` 自身的订阅状态 Ack/End
  用 `state_mu_` 保护读-改-写；不同订阅的 `S/F` 键互不相交，可并行。
- 全量物化扫描使用创建时快照；扫描期间业务提交照常，物化批不持写锁、
  不写 `C/J`（它是同步层簿记，不是业务提交）。
- 所有面向消费者的进度写默认 `sync=true`（随 `Registry::Options`）；
  业务提交默认 fsync WAL。进程 `SIGKILL`、Ack 后崩溃、WAL 尾部撕裂
  均由 LevelDB 的批原子性与日志校验恢复覆盖；测试见 `S6` 与
  `tests/sync_recovery.py` B/C/D。

## 16. 构建与运行命令汇总

```bash
make -C /workspace out-static/libleveldb.a   # 若尚未构建 LevelDB
make -C /workspace/dirreg all                # 全部库对象与二进制
make -C /workspace/dirreg test               # 原有登记/撤回 C++ 套件
make -C /workspace/dirreg sync-test          # 订阅同步 C++ 套件（约 35–45s）
make -C /workspace/dirreg crash-test         # 原有 Python 崩溃 E2E
make -C /workspace/dirreg sync-crash-test    # 同步 Python 崩溃 E2E
make -C /workspace/dirreg check              # 以上全部
make -C /workspace/dirreg clean
```

ASan/UBSan 单独验证示例（对象可输出到任意目录）：

```bash
g++ -std=c++17 -g -O1 -fsanitize=address,undefined -fno-omit-frame-pointer \
  -I/workspace/dirreg -I/workspace -I/workspace/include \
  -c /workspace/dirreg/dirreg_sync.cc -o /tmp/ds.o
g++ -std=c++17 -g -O1 -fsanitize=address,undefined -fno-omit-frame-pointer \
  -I/workspace/dirreg -I/workspace -I/workspace/include \
  /workspace/dirreg/dirreg_sync_test.cc /tmp/ds.o \
  /workspace/dirreg/dir_registry.o /workspace/out-static/libleveldb.a \
  -pthread -o /tmp/ds_test
ASAN_OPTIONS=detect_leaks=1 UBSAN_OPTIONS=halt_on_error=1 /tmp/ds_test
```

