# 目录登记系统：基于 LevelDB 的自动导入批次在线撤回

本目录在随仓库提供的 LevelDB 1.20 C++ 源码（`/workspace`）之上，实现了一个
**目录登记系统**：业务键值的普通读写、带业务 ID 的自动导入批次（新增/覆盖/删除），
以及满足严格语义的**在线批次撤回**。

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

- `dir_registry.o` + `dir_registry.h`：可嵌入的库（链接 `../out-static/libleveldb.a -pthread`）；
- `dir_registry_test`：27k+ 断言的集成/并发/崩溃单元测试（11 组用例）；
- `dirreg_cli`：命令行工具；
- `dirreg_crash_helper`：崩溃恢复测试专用辅助程序。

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
- `tests/crash_recovery.py`：**90 checks, 0 failures**：
  - 用例 A：`DIRREG_CRASH_AFTER_ROLLBACK_COMMIT=1` 确定性在撤回事务提交后
    `_exit(137)`，重开重送结果一致、2000 键逐字节校验前值；
  - 用例 B：12 轮、每轮 1500 键×2KB 的大批撤回，在 2–60ms 随机延时后
    `SIGKILL`（12/12 均在撤回执行中被杀死），恢复后全部收敛到
    `restored=1500 preserved=0`，`verify` 逐键通过，再次重送幂等；
  - 用例 C：干净关闭后向 WAL 追加垃圾与伪造残缺记录头，重开成功，
    已确认写入与已完成撤回保留，重送返回持久结果。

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
├── dir_registry.h          # 公共 API
├── dir_registry.cc         # 命名空间/编解码/事务/幂等撤回/崩溃注入
├── dir_registry_test.cc    # 26k+ 断言集成测试（自带 main）
├── dirreg_cli.cc           # 命令行工具
├── dirreg_crash_helper.cc  # 崩溃恢复演练辅助
├── tests/
│   └── crash_recovery.py   # SIGKILL / 提交后崩溃 / WAL 尾部损坏 E2E
├── Makefile
└── README.md
```

## 9. 边界与约束

- LevelDB 同一数据库同一时刻只允许**一个进程**打开（文件锁 `LOCK`）；
  多并发提交者按多线程模型支持，进程内写事务由本库串行化。需要多进程
  接入时应在本库之外加一个服务进程（CLI/库作为其存储层）。
- 业务键/值均为任意字节串（含 NUL）；CLI 的 argv/TSV 仅用于简单场景，
  二进制大容量数据请直接使用 C++ API 或崩溃辅助程序。
- 本库不修改 `/workspace` 下的 LevelDB 源码；只使用其公共 API 与
  `out-static/libleveldb.a`。
