# 目录登记 + 批次在线撤回系统（dirreg）

本任务在当前目录的 LevelDB 1.20 源码之上实现了完整的“目录登记系统”，
代码、测试与文档全部位于 **[`dirreg/`](dirreg/README.md)**：

- `dirreg/dir_registry.h` / `dir_registry.cc`：核心库
  （批次导入、基于归属标记的幂等在线撤回、快照、崩溃恢复）；
- `dirreg/dir_registry_test.cc`：27k+ 断言集成测试
  （基础语义、字节相同的后来写入、随机模型、快照原子性、8 线程并发、
  16 线程并发重送同一撤回、自然 compaction 压力、WAL 尾部损坏、嵌套批次）；
- `dirreg/dirreg_cli.cc`：命令行工具；
- `dirreg/dirreg_crash_helper.cc` + `dirreg/tests/crash_recovery.py`：
  SIGKILL / 提交后崩溃注入 / WAL 撕裂的端到端测试。

一键构建与验证：

```bash
make -C /workspace out-static/libleveldb.a   # 构建随仓 LevelDB 静态库
make -C /workspace/dirreg check              # 构建并运行全部 C++ 与崩溃测试
```

详细设计、需求→机制→验证对照表与 API 说明见 `dirreg/README.md`。

实测：C++ 套件 `27173 checks, 0 failures`（ASan/UBSan 同样干净）；
崩溃 E2E `90 checks, 0 failures`（含 12 次随机时机 SIGKILL 撤回进程，
恢复后全部收敛且逐键校验一致）。
