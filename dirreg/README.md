# 目录登记系统：基于 LevelDB 的自动导入批次在线撤回 + 多下游持续订阅同步

本目录在随仓库提供的 LevelDB 1.20 C++ 源码（`/workspace`）之上，实现了一个
**目录登记系统**：业务键值的普通读写、带业务 ID 的自动导入批次（新增/覆盖/删除），
满足严格语义的**在线批次撤回**，以及面向多个独立下游目录的**订阅式持续同步层**
（`dirreg_sync`：同一提交时点的全量分页 + 按提交顺序的增量记录 + 可持久化的
分页确认 + 结束订阅 + 有界历史回收）。

- 批次导入 / 归属标记 / 幂等撤回：`dir_registry.h` / `dir_registry.cc`
  （详见本文第 1–9 节）；
- 订阅同步：`dirreg_sync.h` / `dirreg_sync.cc`（详见本文第 10–16 节）；
- 唯一完整值反查索引：公共 API 在 `dir_registry.h`，实现在
  `dirreg_unique_index.cc`（详见本文第三部分第 17–23 节）；
- 三套 C++ 测试与三个 Python 崩溃/恢复 E2E，均由 `make check` 一键运行。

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
- `dirreg_unique_index.o`：唯一值反查索引实现（API 声明在 `dir_registry.h`）；
- `dirreg_sync.o` + `dirreg_sync.h`：订阅同步层（依赖 `dir_registry` 的提交日志钩子）；
- `dir_registry_test`：27k+ 断言的集成/并发/崩溃单元测试（11 组用例）；
- `dirreg_unique_index_test`：9,971 checks 的唯一索引/并发/恢复/订阅联动测试（U1–U10）；
- `dirreg_sync_test`：81 万+ 断言的订阅同步测试（9 组用例，含 64 MiB 预算）；
- `dirreg_cli`：目录登记/撤回/唯一索引命令行工具；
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
make -C /workspace/dirreg check        # 三套 C++ 测试 + 三个 Python 崩溃/恢复 E2E
# 或分开运行：
make -C /workspace/dirreg test               # 原有登记/撤回 C++ 套件
make -C /workspace/dirreg unique-index-test  # 唯一反查索引 C++ 套件（U1–U10）
make -C /workspace/dirreg unique-crash-test  # 唯一索引 Python 跨进程/崩溃/WAL E2E
make -C /workspace/dirreg crash-test         # 原有 Python 崩溃 E2E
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
├── dir_registry.h          # 目录登记公共 API + 唯一索引类型/API + 提交日志钩子接口 CommitJournal
├── dir_registry.cc         # 命名空间/编解码/事务/幂等撤回/崩溃注入/钩子挂载
├── dirreg_unique_index.cc  # 唯一反查索引状态机、建立/恢复、快照视图与写事务冲突维护
├── dirreg_sync.h           # 订阅同步公共 API（SyncRegistry/Subscription/SyncReplicator）
├── dirreg_sync.cc          # 提交日志、订阅状态、全量物化页、Ack 协议、回收压实
├── dir_registry_test.cc    # 27k+ 断言集成测试（自带 main）
├── dirreg_unique_index_test.cc  # 9,971 checks 唯一索引 U1–U10（自带 main）
├── dirreg_sync_test.cc     # 81 万+ 断言同步测试（含 64 MiB 预算，自带 main）
├── dirreg_cli.cc           # 目录登记/撤回/唯一索引命令行工具
├── dirreg_sync_cli.cc      # 订阅/分页/确认/结束/drive/gc/verify-replica CLI
├── dirreg_crash_helper.cc  # 崩溃恢复演练辅助
├── tests/
│   ├── crash_recovery.py          # 批次撤回 SIGKILL / 提交后崩溃 / WAL 撕裂 E2E
│   ├── unique_index_recovery.py   # 唯一索引冲突/崩溃/SIGKILL 续建/WAL E2E（76 checks）
│   └── sync_recovery.py           # 订阅同步跨进程 / Ack 崩溃 / WAL 撕裂 / SIGKILL drive E2E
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

---

# 第三部分：唯一完整值反查索引（Unique Reverse Index）

## 17. 需求 → 机制 → 验证对照

本部分在既有 `Registry` 上增加“完整业务值 → 唯一业务键”的在线索引，
解决两个调用方用不同键写入同一值后无法按值认领、以及索引生效后仍允许
重复归属的问题。值始终按**原始字节**比较（NUL、`0xFF`、空串、前缀相似
均不做归一化）。

| 需求 | 实现机制 | 验证 |
| --- | --- | --- |
| 在已有数据的库上发起建立并查询状态 | `BeginUniqueIndex` 持久化 `I=building/<build_id>`；`StartUniqueIndex` 在后台线程执行；`GetUniqueIndexStatus` 返回 phase/build_id/进度/冲突；`BuildUniqueIndex` 同步执行或恢复；`EnableUniqueIndex` 一站式完成 | `U1/U6/U7/U9`、Python A/B/C |
| 索引生效后按完整值查唯一键 | `R + <raw value>` -> `<key>`；`Registry::ReverseLookup` / `LookupUniqueKey`；LevelDB key 本身带长度，值中可含任意字节 | `U2`（NUL/0xFF/空串/前缀）、Python A/D |
| 生效前读写不受影响，旧快照可读正查 | 建立预扫描只写 `R` 草稿且 `I` 仍为 building；反查先以同一快照读 `I`，非 ready 即返回 `index_available=false`/`InvalidArgument`；`U/O/B` 写路径在非 ready 时不做强制、不依赖 R | `U2` 建立前快照、`U6` 并发写、Python A |
| 生效点存在同值异键时建立失败并报告至少一对键 | 生效事务在 `write_mu_` 内权威扫描 `U`，用 `value -> first key` 检测重复；冲突编码进 `I=failed`（最多持久化 64 对），`Enable/Build` 返回 `InvalidArgument`，`UniqueBuildResult.conflicts` 与 `index-status`/CLI `CONFLICT_B64` 给出键和值 | `U1`（二进制重复值、三键场景由扫描覆盖）、Python A |
| 失败后库仍可写，修正后可重新发起/原 ID 重试 | failed 不阻止 `Put/Erase/Import/Rollback`；修正后可 `Begin` 新 ID，也可对原 `build_id` 再调 `BuildUniqueIndex`（状态机允许 failed 重试） | `U1/U7`、Python A/C |
| 建立期间并发写入可在生效前成功返回 | 预扫描不持 `write_mu_`，可分块、可配置 pacing；业务写仍走原串行事务。生效阶段才短暂持写锁做权威扫描和原子切换；测试用 `--batch-keys=1 --delay-us=20000` 稳定制造交错，4 写线程+4 快照读+压实线程并发 | `U6`（9211+ checks 中并发部分）、Python C（SIGKILL 慢建立） |
| 索引可用时完整反映生效时已提交数据 | 生效时持 `write_mu_` 扫描当前 `U`，在**同一个 LevelDB WriteBatch** 中删除过期 R、写入全部权威 R、写入 `I=ready`；原子批保证读者不会看到“ready 但 R 不全” | `U6` 生效后全量核对、`U10` 重开核对 |
| 生效后普通写/删除/导入/首次撤回按整笔终态判冲突 | 四条写路径在构造业务批后调用 `ApplyUniqueIndex`；它收集本事务每个键的最终状态，先查批内重复，再查当前 R 中是否被事务外键持有；校验通过后把“旧 R 删除 + 终态 R 写入”追加进同一业务批 | `U3/U4/U5/U8` |
| 批次可交换两个键的值；任何重复归属整笔不生效 | 冲突判断基于整笔 mutations 而非逐条即时 DB；当前 R 指向同事务受影响键时视为将被本批替换；所有旧 R 删除先于所有新 R 写入，正确处理交换、删除接管、批内去重 | `U4` swap/adopt/internal duplicate；Python A swap/dup |
| 通过的操作对正查、反查与已有订阅同时生效 | R 变更与 `U/O/B`、同步层 `C/J` 钩子在同一个 `WriteBatch`；冲突在 `AttachJournal`/提交前返回，因此失败操作既无索引也无订阅记录 | `U8`（先建订阅、排空全量、失败写不增 head、交换批增量+Ack+反查） |
| 多个旧快照、后台压实、登记写入交错 | 所有索引键与业务键同库；快照由 LevelDB 序列号固定；`CompactAll` 不删除 `I/R/U`；测试持有 4 个快照并运行压实线程 | `U2/U6/U10` |
| WAL 尾部半笔/垃圾后重开一致 | 所有确认提交 `sync=true`；R 与业务变更同批；LevelDB 恢复丢弃不完整/损坏尾部；新增 WAL 尾部损坏测试和 Python D | `U10`、Python D；原 `TestWALTailTorn`/`crash_recovery.py C` 继续覆盖核心批 |
| ready 索引重开直接可用 | `I=ready` 与 R 已持久；`Registry::Open` 不需要后台重建；`GetUniqueIndexStatus`/`ReverseLookup` 立即工作 | `U1/U6/U7/U10`、Python B/D |
| 未结束建立凭原标识继续，重开查不到半成品 | `I=building/<id>` 是持久作业身份；后台线程仅为本进程加速；重开后 `BuildUniqueIndex(id)` 重跑状态机。R 草稿在 `I!=ready` 时不可查询；生效批原子切换 | `U7`、Python A/C |
| 建立完成或索引后写入丢失应答，重开状态/结果对应同一完整结果 | 生效批提交后才有 ready；测试注入 `DIRREG_CRASH_AFTER_INDEX_COMMIT=1` 和 `DIRREG_CRASH_AFTER_PUT_COMMIT=1` 在提交后 `_exit(137)`；重开查询同一持久结果，重送建立幂等 | Python B（76 checks 全绿） |

## 18. 新增存储布局

在既有命名空间之外增加两个首字节命名空间：

```
'I'                       -> UniqueIndexStatus 编码
                             （version + phase + build_id +
                              scanned/key_count + conflict[] + message）
'R' + <完整 value 原始字节> -> <business key 原始字节>
```

- `I` 是当前唯一索引状态/最近作业，phase 为 `disabled/building/ready/failed`。
  它与全部 `R` 权威映射在建立生效事务中同批写入；因此快照读到 `ready` 时，
  同一快照一定能读到完整 R。
- `R` 的键直接以首字节 `R` 后接**未长度编码的原始值**。LevelDB key 是
  带长度的字节串，所以值中的 NUL/`0xFF` 不会截断或产生歧义；不同长度、
  前缀相似的值也是不同 key。
- 建立预扫描可能分批写一些 `R` 草稿，但 `I` 仍为 `building`，公共反查
  不会使用它们；生效事务会扫描现有 R，删除不再对应任何当前 U 值的键，
  并覆盖写入全部权威映射。冲突失败时不切换 `I=ready`，草稿残留无害，
  下次建立的生效事务会对账清理。
- 索引是派生数据，但与业务数据同事务维护；不需要单独的索引 WAL 或服务。

## 19. C++ API（`dir_registry.h`）

```cpp
namespace dirreg {

struct UniqueConflict {
  std::string value;   // 完整原始值
  std::string key_a;
  std::string key_b;
};

enum class UniqueIndexPhase : std::uint8_t {
  kDisabled = 0, kBuilding = 1, kReady = 2, kFailed = 3
};

struct UniqueIndexStatus {
  UniqueIndexPhase phase = UniqueIndexPhase::kDisabled;
  std::string build_id;
  std::uint64_t scanned_keys = 0;
  std::uint64_t key_count = 0;
  std::vector<UniqueConflict> conflicts;
  std::string message;

  bool disabled() const; bool building() const;
  bool ready() const;   bool failed() const;
};

struct UniqueBuildOptions {
  std::uint64_t scan_batch_keys = 4096;
  std::uint32_t chunk_delay_us = 0;  // 测试/慢速演练
  bool prime_partial_index = true;
};

struct UniqueBuildResult {
  std::string build_id;
  UniqueIndexPhase phase;
  std::uint64_t key_count = 0;
  std::uint64_t scanned_keys = 0;
  std::vector<UniqueConflict> conflicts;
};

struct UniqueLookupOutcome {
  bool index_available = false;  // 该快照/当前视图是否已有 ready 索引
  bool found = false;
  std::string key;
  leveldb::Status status;
};

class Registry {
 public:
  // 持久化作业（不执行扫描）；可指定稳定 build_id，崩溃后凭它恢复。
  leveldb::Status BeginUniqueIndex(
      std::string* build_id,
      const std::string& requested_build_id = std::string());

  // Begin + 本进程后台线程执行；立即返回。
  leveldb::Status StartUniqueIndex(
      std::string* build_id = nullptr,
      const UniqueBuildOptions& options = UniqueBuildOptions());

  // 同步执行/恢复；failed 作业也可用同一 ID 重试。
  leveldb::Status BuildUniqueIndex(
      const std::string& build_id,
      UniqueBuildResult* result = nullptr,
      const UniqueBuildOptions& options = UniqueBuildOptions());

  // 最常用：同步发起并完成；冲突时返回 InvalidArgument，result 含冲突对。
  leveldb::Status EnableUniqueIndex(
      UniqueBuildResult* result = nullptr,
      std::string* build_id = nullptr,
      const UniqueBuildOptions& options = UniqueBuildOptions());

  leveldb::Status GetUniqueIndexStatus(UniqueIndexStatus* status) const;
  bool WaitForUniqueIndex(
      std::uint64_t timeout_ms = std::numeric_limits<std::uint64_t>::max());

  // 便捷反查：视图无索引 -> InvalidArgument（消息以
  // "dirreg: unique reverse index is not available" 开头）；
  // ready 但值不存在 -> NotFound。
  leveldb::Status ReverseLookup(
      const std::string& value, std::string* key,
      const ReadSnapshot* snapshot = nullptr) const;

  // 结构化结果：index_available=false 表示该视图无索引，而不是值缺失。
  UniqueLookupOutcome LookupUniqueKey(
      const std::string& value,
      const ReadSnapshot* snapshot = nullptr) const;

  // 写方法新增可选冲突出参；旧调用源码/二进制兼容。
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
};

}  // namespace dirreg
```

典型启用与认领：

```cpp
std::unique_ptr<dirreg::Registry> reg;
CHECK_OK(dirreg::Registry::Open("/var/lib/dirreg", &reg));

dirreg::UniqueBuildResult built;
std::string build_id;
leveldb::Status s = reg->EnableUniqueIndex(&built, &build_id);
if (!s.ok()) {
  // 例如 InvalidArgument：built.conflicts[0] 给出 value/key_a/key_b。
  for (const auto& c : built.conflicts) {
    fprintf(stderr, "conflict value=%zu bytes keys=%s,%s\n",
            c.value.size(), c.key_a.c_str(), c.key_b.c_str());
  }
  // 修正同值异键后，可再次 Enable，或对 built.build_id 调 BuildUniqueIndex。
  return;
}

std::string owner;
CHECK_OK(reg->ReverseLookup(claim_value, &owner));  // claim_value 为原始字节
// 此后 reg->Put(new_key, claim_value) 若 owner 是另一个键，会返回
// InvalidArgument 并通过 UniqueConflict 返回冲突双方；整笔不生效。
```

快照视图：

```cpp
std::unique_ptr<dirreg::ReadSnapshot> old_snap;
CHECK_OK(reg->NewSnapshot(&old_snap));  // 若在此之前建索引则按当时 I 状态判断

std::string old_key;
leveldb::Status rs = reg->ReverseLookup(value, &old_key, old_snap.get());
if (rs.IsInvalidArgument() &&
    rs.ToString().find("unique reverse index is not available") !=
        std::string::npos) {
  // 该快照取自索引生效前：可继续 reg->Get(key, &v, old_snap.get()) 正查，
  // 但该视图没有反查索引。
}
```

使用 `dirreg::SyncRegistry` 时，索引方法同样可通过
`sync->registry()->EnableUniqueIndex(...)` 调用；经由 `SyncRegistry::Put`、
`ImportBatch`、`RollbackBatch` 的写入会同时维护 R 与订阅 `C/J` 记录。
`SyncRegistry` 的四个写方法也增加了可选 `UniqueConflict*` 出参。

## 20. 冲突判定与原子性要点

1. **建立生效是单点原子切换**：预扫描和草稿可以慢、可以崩溃、可以有并发写；
   权威生效在 `write_mu_` 临界区内扫描当前 U，并把 R 对账、全部映射和
   `I=ready` 放进一个 `sync=true` 的 `WriteBatch`。
2. **生效后写事务按终态判定**：`ApplyUniqueIndex` 接收该操作对每个受影响
   键的最终状态（导入已按批内最后一条去重；撤回只包含实际 restored 键）。
   它先检测事务内重复，再读取当前 `R<value>`；若当前 owner 属于同一事务
   的受影响键，则认为该旧归属会在本批中被删除/替换，因此交换值合法。
3. **R 更新顺序**：校验通过后，先为所有事务前存在的受影响键追加
   `Delete(R<old_value>)`，再为所有最终 Put 追加 `Put(R<new_value>, key)`。
   这样“交换”“A 接管被删 B 的值”“同键重写”的批内顺序都不会留下错误终态。
4. **失败不提交**：冲突检测发生在 `DB::Write` 之前；业务 U/O/B、R、
   同步 `C/J` 都在同一个批中构造，冲突时直接丢弃本地批，因此没有任何
   部分效果，也不会产生订阅增量。
5. **崩溃一致性**：生效批与业务批都依赖 LevelDB WriteBatch 单序列号原子提交
   和 sync WAL；WAL 尾部残缺由 LevelDB 日志读取器整体丢弃。`I` 状态使重开
   后要么看到 ready 的完整索引，要么看到 building/failed 作业并可继续，
   不会把半成品 R 当作可用索引。
6. **进程模型不变**：仍只支持一个进程打开同一 LevelDB 目录；多线程通过
   `Registry` 的写锁和 LevelDB 线程安全 API 工作。跨进程驱动请使用 CLI 或
   在外层加服务。

## 21. CLI 用法

```bash
C=./dirreg_cli

# 一站式建立；冲突时 rc=1，stdout 有 INDEX_BUILD phase=failed 和
# CONFLICT_B64 <value-base64> <key-a-base64> <key-b-base64>
$C <db> index-enable
$C <db> index-enable --batch-keys 1024 --delay-us 0

# 跨进程/崩溃演练：先持久化作业（本命令不跑后台线程）
$C <db> index-start build-20260101-1
$C <db> index-status
$C <db> index-build build-20260101-1
# 可选慢速分块，便于 SIGKILL 演练：
$C <db> index-build build-20260101-1 --batch-keys 1 --delay-us 5000

# 反查（argv 不能传 NUL；二进制值用 index-lookupb64）
$C <db> index-lookup 'claim-value'
# LOOKUP_OK key_b64=<base64(key)>；值不存在输出 LOOKUP_MISSING，rc=0
$C <db> index-lookupb64 $(printf 'a\x00b' | base64)
```

崩溃注入（仅测试/演练）：

- `DIRREG_CRASH_AFTER_INDEX_COMMIT=1`：`index-build` 的生效事务提交后、
  输出/应答前 `_exit(137)`；重开 `index-status` 应为 ready。
- `DIRREG_CRASH_AFTER_PUT_COMMIT=1`：普通 `put` 的完整业务批（含 R）提交后
  `_exit(137)`；重开反查必须找到该键。

## 22. 测试与运行

```bash
make -C /workspace out-static/libleveldb.a
make -C /workspace/dirreg all
make -C /workspace/dirreg unique-index-test     # 新增 C++ 套件
make -C /workspace/dirreg unique-crash-test      # Python 跨进程/崩溃/WAL E2E
make -C /workspace/dirreg check                  # 全部 C++ + 三个 Python 套件
```

新增 `dirreg/dirreg_unique_index_test.cc` 自带 main，覆盖 U1–U10：

- U1 冲突报告/失败后写入/原 ID 重试/重开；
- U2 原始字节、空值、前缀、建立前快照无反查、两个时点快照；
- U3 生效后 Put/Erase 冲突原子性；
- U4 批次交换、删除接管、批内/既有冲突整批拒绝；
- U5 首次撤回终态冲突、整笔不生效、修正后重试与幂等；
- U6 24 键慢速建立窗口 + 4 写线程×120、4 快照读线程、压实线程、重开核对；
- U7 重开后 building 凭原 ID 完成、failed 修复后同 ID 重试；
- U8 与 `dirreg_sync` 订阅全量/增量/Ack/失败无记录联动；
- U9 API 边界与幂等状态；
- U10 ready 索引 + WAL 垃圾/残缺尾部重开一致性。

`dirreg/tests/unique_index_recovery.py` 使用 `python3 -I` 运行，共 76 个
检查：CLI 冲突与交换、索引提交后 `_exit(137)`、Put 提交后 `_exit(137)`、
1000 键慢速建立中 SIGKILL 后原 ID 恢复、WAL 尾部损坏后索引核对。

ASan/UBSan 示例：

```bash
g++ -std=c++17 -g -O1 -fsanitize=address,undefined -fno-omit-frame-pointer \
  -I/workspace/dirreg -I/workspace -I/workspace/include \
  -c /workspace/dirreg/dirreg_unique_index.cc -o /tmp/uidx.o
g++ -std=c++17 -g -O1 -fsanitize=address,undefined -fno-omit-frame-pointer \
  -I/workspace/dirreg -I/workspace -I/workspace/include \
  /workspace/dirreg/dirreg_unique_index_test.cc \
  /workspace/dirreg/dirreg_sync.o /workspace/dirreg/dir_registry.o \
  /tmp/uidx.o /workspace/out-static/libleveldb.a -pthread \
  -o /tmp/uidx_test
ASAN_OPTIONS=detect_leaks=1 UBSAN_OPTIONS=halt_on_error=1 /tmp/uidx_test
```

## 23. 边界与限制（新增部分）

- 唯一约束只在索引 `ready` 后由本库写 API 强制；建立失败/建立中不拒绝
  业务写入，这是需求明确要求的过渡语义。建立生效点会检查当时全部数据，
  若有冲突则不切换 ready。
- 若调用方绕过 `Registry`/`SyncRegistry` 直接 `raw_db()->Write` 修改 `U`，
  R 不会同步维护；这与既有“业务写走 Registry”的契约一致。
- 目前提供一个当前索引世代；ready 后不支持原地关闭/重建第二个索引。
  失败作业可用原 ID 重试；如需在数据修复后全新建立，可使用新的 build_id
  （失败态会被新作业覆盖；ready 态下 `Begin/Start/Enable` 幂等返回当前索引）。
- 反查值是完整 key 精确匹配；不提供前缀反查或值的二次索引。需要前缀扫描
  时可继续使用正查 `ListKeys`/快照迭代 `U`。


# 第四部分：区间对账的条件提交（Reconciliation / Compare-And-Swap）

面向“先读一个键区间、再据读到的登记值提交更正批次，且提交必须以‘这次
核对仍然有效’为前提”的场景。代码位于 `dirreg_reconcile.cc`，公共类型与
方法在 `dir_registry.h`，测试为 `dirreg_reconcile_test.cc` 与
`tests/reconcile_recovery.py`，命令行入口为 `dirreg_cli` 的
`reconcile-begin` / `reconcile-commit`，跨进程驱动为
`dirreg_reconcile_helper`。

## 24. 需求 → 机制 → 验证对照

| 需求 | 机制 | 验证 |
| --- | --- | --- |
| 指定按字节序的非空半开区间，取一个正查/反查通用的读快照与对账凭据 | `BeginReconciliation` 在写锁内同时取得全局修订高水位、LevelDB 快照与自描述 token（含 CRC32C） | R1/R4，E2E-A |
| 取凭据后任何成功提交触及区间任一键即整批冲突，即使改回原值、同字节重写、新增后删除 | 每键修订版本 `V`，每次业务事务把受影响键推进到新的全局版本；提交时锁内扫描区间内是否有 `V > base` | R2（三种终态相同场景）、随机模型 R12、E2E-A/E |
| 区间外提交、仅内部状态操作不使凭据失效 | 扫描只覆盖区间 `[begin,end)` 内的 `V`；索引建立只写 I/R、不推进任何 `V` | R3、R4、E2E-A/E |
| 对账校验与并发写入有可判断的先后 | 所有业务写（含对账提交）经同一把 `write_mu_` 串行；区间扫描与更正提交在同一持锁临界区，扫描点即线性化点 | R9（4 写线程+4 对账线程，结果只有成功/冲突两类） |
| 成功后正查、反查、订阅看到同一整批；旧快照保持旧时点 | 数据/归属/反查 R/订阅记录/修订/凭据记录在**一个** WriteBatch；快照不可变 | R1/R7/R10 |
| 同凭据重送同一更正返回原结果且下游只有一笔；同凭据不能提交另一批 | 首次成功在同批写 `W` 凭据消费记录（规范化内容）；重送按键集合比对，相同则无写入返回 OK，不同则 InvalidArgument | R5、E2E-A/B/D |
| 更正仍须通过唯一反查业务规则，失败不消费凭据 | 提交路径复用 `ApplyUniqueIndex` 做整笔终态唯一性校验，冲突时整批丢弃、不写 `W` | R6 |
| 崩溃/WAL 撕裂后区分“已生效”与“只写了一半” | `V/H/W` 与业务数据同批原子；残缺 WAL 被 LevelDB 整体丢弃，无 `W` 即视为更正未发生、凭据仍可用；有 `W` 即幂等重放 | R8/R11、E2E-B/C/D（10 轮全部 SIGKILL 在提交窗口内） |
| 跨多轮压实、WAL 轮换、进程退出后凭据仍可判定 | `V/H/W` 是普通 KV，compaction 只做物理整理，修订标记独立于业务键，删除业务键也不删除其 `V` | R8（多轮 CompactAll + 重开） |

## 25. 存储布局（新增三个命名空间，与 U/O/B/R/I/C/J/S/F/G 互不冲突）

```
'V' + <user_key>  -> u64le 该业务键最近一次成功业务提交的修订版本
'H'               -> u64le 全局修订高水位（仅业务写事务单调推进）
'W' + <token_id>  -> 凭据消费记录（区间、base 修订、提交修订、规范化更正内容）
```

要点：

1. **为什么不能比较值字节**：同字节重写、改回原值、“不存在→新增→删除”
   的终态与核对时点完全相同，但需求要求它们都使凭据失效。修订版本只记录
   “发生过成功提交”这一事实，与终值无关，因此稳定可判定。
2. **原子性**：`V`/`H` 的推进与对应业务数据、归属、反查索引、订阅记录在
   同一个 WriteBatch。一次事务分配一个新全局修订，事务内全部受影响键一起
   推进到该修订。确认即 fsync；WAL 尾部残缺时整批被丢弃，不可能出现
   “数据已改而修订未推进”或反之。
3. **删除保留痕迹**：`V` 与业务键 `U` 是独立命名空间。删除业务键不会删除
   其修订标记，所以“新增后删除”仍留下一次大于 base 的修订；后台 compaction
   不影响判定。
4. **凭据是自描述的**：token 内含版本号、随机 token_id、base 修订、区间与
   CRC32C 校验和，调用方可自行持久化，重开进程后无需任何额外登记即可解析。
   未使用的 token 不占持久空间（只有成功提交才写 `W`）。
5. **哪些操作推进 `V`**：`Put`/`Erase`、`ImportBatch`、对账更正对其实际
   写入的每个业务键推进一次修订；`RollbackBatch` 只对真正恢复（实际写 `U`）
   的 restored 键推进——preserved 键的数据与归属都未被写，仅批次记录这一
   内部状态变化，因而不推进，与“仅修改内部状态不使凭据失效”一致。唯一
   索引建立、重复撤回（幂等快路径）等只写内部命名空间的操作不推进任何 `V`。

## 26. C++ API（`dir_registry.h`）

```cpp
using namespace dirreg;

// 1) 取凭据：非空半开区间 [begin,end)，按业务键字节序。
ReconciliationTicket ticket;
Status s = reg->BeginReconciliation(ReconcileRange{"k0", "k9"}, &ticket);
// ticket.snapshot 是与凭据同一时点的一致性快照，可用于既有正查与反查：
std::string val;
reg->Get("k1", &val, ticket.snapshot.get());           // 正查
reg->ReverseLookup(some_value, &owner, ticket.snapshot.get()); // 反查

// 2) 调用方在快照上读完、生成更正（新增/覆盖/删除，键必须落在区间内）。
std::vector<Change> batch{
    Change::Put("k1", "new"),
    Change::Delete("k2"),
};

// 3) 条件提交：区间自凭据后未被触及才整批生效。
s = reg->CommitReconciliation(ticket.token, batch);
if (IsReconciliationConflict(s)) {
    // 区间在核对后被别的成功提交改过：丢弃这批，重新取凭据再对账。
} else if (!s.ok()) {
    // 其他错误（含唯一索引冲突、越界键、损坏 token）；凭据未被消费，
    // 修正后可用同一凭据重试。
}

// 4) 崩溃/重开后，用保存的同一个 token 重发同一批：
//    - 首次已生效  -> 幂等返回 OK，下游只有一笔；
//    - 首次只写了一半（WAL 残缺）-> 当作未发生，正常提交成功；
//    - 区间期间被他人改过 -> 对账冲突。
```

状态判别约定：

- 对账冲突是 `Status::InvalidArgument`，消息以
  `kReconcileConflictPrefix`（"dirreg: reconciliation conflict: ..."）开头，
  一律用 `IsReconciliationConflict(status)` 判别，不要字符串硬匹配；
- 同一凭据提交另一批更正返回普通 `InvalidArgument`（消息含
  "already consumed"），不是对账冲突；
- 变更键越界、空区间、空批次、token 校验和错误均为 `InvalidArgument`，
  且都发生在任何写入之前，凭据不会被消费。

## 27. 线性化与并发模型

- `BeginReconciliation` 与 `CommitReconciliation` 都获取 `Registry::write_mu_`。
  取凭据在锁内读取当前全局修订并取 LevelDB 快照，因此快照时点与 base 修订
  严格对齐。
- 提交临界区依次执行：解析/校验 token → 查 `W` 幂等 → 校验变更键在区间内 →
  扫描区间 `V` 判定冲突 → 复用唯一索引校验 → 推进修订 → 写 `W` → 追加订阅
  记录 → 单次 `DB::Write(sync)`。扫描看到的最新 `V` 就是该提交相对其他写入
  的线性化点：并发写要么整笔排在扫描之前（使凭据冲突），要么排在其后（其
  修订更大，不影响本次判定）。
- 读与快照不持写锁，对账期间其他调用方可照常读写该区间；写者之间由写锁
  串行，不会有两个提交同时判定成功。
- 对账更正对其他凭据的影响与普通业务提交完全相同：它推进所触及键的 `V`，
  因而任何区间与这些键重叠、且 base 更早的凭据随后提交都会得到冲突。

## 28. 崩溃恢复与 WAL 尾部的精确语义

| 崩溃时机 | 持久状态 | 重开后重发同一 token 的结果 |
| --- | --- | --- |
| 更正 WriteBatch fsync 之后、应答之前 | 数据/`V`/`W` 全部已落盘 | 读到 `W`，幂等返回首次 OK，无第二笔 |
| WAL 只写了一部分（进程被 SIGKILL） | LevelDB 恢复按校验和丢弃残缺尾记录，整批不存在，无 `W` | 视为更正未发生，凭据仍有效，正常提交 |
| 他人一笔完整写入后其 WAL 尾又残缺 | 他人写入完整保留；残缺部分丢弃 | 区间被该完整写入触及 → 对账冲突，凭据不会被残缺记录误伤 |

测试用的两个环境变量（默认不设置即零开销、生产无影响）：

- `DIRREG_CRASH_AFTER_RECONCILE_COMMIT=1`：更正 fsync 后、应答前 `_exit(137)`，
  确定性演练“应答丢失”；
- `DIRREG_RECONCILE_COMMIT_DELAY_MS=<n>`：落盘前睡眠 n 毫秒，让跨进程
  SIGKILL 能稳定落在提交窗口内。

## 29. CLI 用法（`dirreg_cli`，token 以 base64 单行存盘，二进制安全）

```bash
# 取凭据，token 写入 token.txt（区间 [k0,k9)）
dirreg_cli <db> reconcile-begin token.txt k0 k9
#   RECONCILE_BEGIN base=<revision> token_b64=...

# 准备更正规格（与 import 同一 TSV 格式，键必须在区间内）
printf 'PUT\tk1\tnew\nDEL\tk2\n' > spec.tsv

# 条件提交：成功 RECONCILE_COMMIT_OK(rc=0)；冲突 RECONCILE_CONFLICT(rc=3)
dirreg_cli <db> reconcile-commit token.txt spec.tsv

# 重发同一 spec：幂等 OK；换一批内容：rc=1 already consumed
```

跨进程/崩溃演练用 `dirreg_reconcile_helper`（参数约定 db 在前），由
`tests/reconcile_recovery.py` 驱动，覆盖 A 基本流程/冲突/区间外/重开幂等、
B 确定性崩溃、C WAL 撕裂、D 十轮 SIGKILL 命中提交窗口、E 多凭据交错。

## 30. 构建与测试命令

```bash
make -C /workspace out-static/libleveldb.a     # 随仓 LevelDB
make -C /workspace/dirreg reconcile-test       # C++ 集成测试（3000+ 断言）
make -C /workspace/dirreg reconcile-crash-test # 跨进程/崩溃/WAL E2E（147 项）
make -C /workspace/dirreg check                # 全部 C++ 与 Python 验证
```

## 31. 边界与限制

- 区间必须非空且 `begin < end`（字节序）；半开语义：begin 包含、end 不包含。
  键可含 NUL/0xFF 等任意字节，区间比较始终用原始字节序。
- 每批更正至少一条变更，且所有变更键必须落在凭据区间内；同键多条以最后
  一条为准（与 `ImportBatch` 的规范化一致）。幂等重送按“键集合 + 每键最终
  操作/值”比较，与条目顺序无关。
- 修订版本是每键一条 KV。对极大区间的高频对账，提交时需扫描区间内现有 `V`
  键（普通有序迭代，范围即区间）；这是用一次范围扫描换取无需中心锁计数器
  的可线性化判定，适合“读多写少、按区间核对”的目录对账负载。
- 与既有契约一致：业务写必须走 `Registry`/`SyncRegistry`/对账 API。绕过本库
  直接写底层 `U` 不会推进 `V`，也就不会被对账机制观测到。
- token 含校验和但不是访问控制凭证：任何能打开该库并持有 token 的一方都可
  提交；调用方需像保管其他写凭证一样保管 token 文件。



