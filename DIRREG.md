# 目录登记 + 批次在线撤回 + 持续订阅同步系统（dirreg）

本任务在当前目录的 LevelDB 1.20 源码之上实现了完整的“目录登记系统”，
代码、测试与文档全部位于 **[`dirreg/`](dirreg/README.md)**：

- `dirreg/dir_registry.h` / `dir_registry.cc`：核心库
  （批次导入、基于归属标记的幂等在线撤回、快照、崩溃恢复）；
- `dirreg/dir_registry.h`：公共 API（含唯一索引类型与 `Registry` 方法）；
  `dirreg/dirreg_unique_index.cc`：唯一完整值反查索引实现
  （持久化 build_id/状态、冲突对报告、后台/同步建立与重开续建、
  快照视图无索引语义、生效后四类写事务按整笔终态强制唯一、R 与业务/订阅
  原子同批维护、提交后崩溃注入）；
- `dirreg/dir_registry_test.cc`：27k+ 断言集成测试
  （基础语义、字节相同的后来写入、随机模型、快照原子性、8 线程并发、
  16 线程并发重送同一撤回、自然 compaction 压力、WAL 尾部损坏、嵌套批次）；
- `dirreg/dirreg_unique_index_test.cc`：9,971 checks 的唯一索引套件
  （冲突恢复、原始字节/快照、批次交换与整笔拒绝、撤回冲突、并发建立+
  写/快照/压实、重开续建、订阅联动、WAL 尾部）；
- `dirreg/dirreg_cli.cc`：目录登记/撤回/唯一索引命令行工具
  （`index-enable/start/build/status/lookup/lookupb64`）；
- `dirreg/dirreg_crash_helper.cc` + `dirreg/tests/crash_recovery.py`：
  SIGKILL / 提交后崩溃注入 / WAL 撕裂的端到端测试；
- `dirreg/tests/unique_index_recovery.py`：76 checks 的唯一索引跨进程
  冲突、提交后 `_exit(137)`、SIGKILL 慢建立续建、WAL 撕裂 E2E；
- **`dirreg/dirreg_sync.h` / `dirreg_sync.cc`：多下游持续订阅同步层**
  （订阅创建、字节序全量分页、增量提交记录、停等 Ack 与幂等重放、
  结束订阅、按慢订阅水位的有界历史回收与 compaction 释放、
  参考复制器 `SyncReplicator`）；
- `dirreg/dirreg_sync_test.cc`：81 万+ 断言同步测试
  （全量分页/NUL 字节序、增量语义、Ack 协议、独立订阅、回收水位、
  重开/WAL 撕裂、4 写线程+3 订阅线程并发、复制器重开收敛、
  **1000 键×100 轮×4KiB 随机值一快一慢的 64 MiB 预算场景**）；
- `dirreg/dirreg_sync_cli.cc` + `dirreg/tests/sync_recovery.py`：
  同步 CLI 与跨进程/SIGKILL/Ack 崩溃/WAL 撕裂 E2E（99 checks）。

一键构建与验证：

```bash
make -C /workspace out-static/libleveldb.a   # 构建随仓 LevelDB 静态库
make -C /workspace/dirreg check              # 构建并运行全部 C++ 与崩溃测试
```

`make -C /workspace/dirreg check` 依次运行：

- `dir_registry_test`：**27173 checks, 0 failures**（ASan/UBSan 同样干净）；
- `dirreg_unique_index_test`：**9971 checks, 0 failures**
  （唯一索引冲突/快照/批次终态/并发建立/重开/订阅/WAL）；
- `dirreg_unique_index_recovery.py`：**76 checks, 0 failures**
  （CLI 冲突、提交后崩溃、SIGKILL 续建、WAL 尾部）；
- `dirreg_sync_test`：**816913 checks, 0 failures**（连跑 3 次稳定；
  ASan/UBSan 干净；预算场景实测回收压实后源同步库 **4.23 MiB ≤ 64 MiB**，
  慢订阅暂停期间保留约 420 MiB 历史）；
- `tests/crash_recovery.py`：**90 checks, 0 failures**；
- `tests/sync_recovery.py`：**99 checks, 0 failures**
  （含 8 轮随机 SIGKILL 驱动进程后副本逐键收敛）。

唯一索引的详细设计、需求→机制→验证对照表、C++/CLI API 与故障演练见
`dirreg/README.md` 第三部分（第 17–23 节）。
