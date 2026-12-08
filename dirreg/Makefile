# dirreg —— 基于自带 LevelDB 1.20 静态库的目录登记+批次撤回系统
#           以及订阅式持续同步层（dirreg_sync）与区间对账条件提交（reconcile）
#
# 用法：
#   make            构建测试程序、CLI、崩溃辅助程序、同步 CLI 与同步测试
#   make test       构建并运行目录登记/撤回全部功能/并发/快照/压实/WAL 测试
#   make unique-index-test  构建并运行唯一值反查索引 U1–U10 测试
#   make unique-crash-test  运行唯一索引 Python 跨进程/崩溃/SIGKILL/WAL E2E
#   make sync-test  构建并运行订阅同步层全部测试（含 64MiB 有界回收预算）
#   make crash-test       运行批次撤回 Python 崩溃/WAL 端到端测试
#   make sync-crash-test  运行订阅同步 Python 跨进程崩溃/WAL 端到端测试
#   make reconcile-test       构建并运行区间对账条件提交全部 C++ 测试
#   make reconcile-crash-test 运行区间对账跨进程/崩溃/WAL 撕裂 E2E
#   make check      运行全部 C++ 与 Python 验证
#   make clean

LEVELDB_ROOT ?= $(abspath $(CURDIR)/..)
LDB_A := $(LEVELDB_ROOT)/out-static/libleveldb.a

CXX ?= g++
CXXSTD ?= -std=c++17
CXXFLAGS ?= -O2 -DNDEBUG -Wall -Wextra -Wno-unused-parameter -pthread
CPPFLAGS += -I$(CURDIR) -I$(LEVELDB_ROOT) -I$(LEVELDB_ROOT)/include
LDLIBS += -pthread

LIB_OBJ := dir_registry.o dirreg_unique_index.o dirreg_sync.o dirreg_reconcile.o
BINARIES := dir_registry_test dirreg_cli dirreg_crash_helper \
             dirreg_sync_test dirreg_sync_cli dirreg_unique_index_test \
             dirreg_reconcile_test dirreg_reconcile_helper

.PHONY: all test unique-index-test unique-crash-test sync-test crash-test sync-crash-test reconcile-test reconcile-crash-test check clean leveldb

all: $(BINARIES)

# 一键验证：四套 C++ 集成测试 + 四个 Python 崩溃/恢复端到端测试。
check: $(BINARIES) test unique-index-test unique-crash-test sync-test crash-test sync-crash-test reconcile-test reconcile-crash-test
	@echo "==== dirreg: all checks passed ===="

leveldb: $(LDB_A)

$(LDB_A):
	$(MAKE) -C $(LEVELDB_ROOT) out-static/libleveldb.a

dir_registry.o: dir_registry.h dir_registry.cc
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) -c dir_registry.cc -o $@

dirreg_unique_index.o: dir_registry.h dirreg_unique_index.cc
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) -c dirreg_unique_index.cc -o $@

dirreg_reconcile.o: dir_registry.h dirreg_reconcile.cc
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) -c dirreg_reconcile.cc -o $@

dirreg_sync.o: dirreg_sync.h dir_registry.h dirreg_sync.cc dir_registry.o
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) -c dirreg_sync.cc -o $@

dir_registry_test: dir_registry_test.cc dir_registry.o dirreg_unique_index.o dirreg_reconcile.o $(LDB_A)
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) dir_registry_test.cc \
	    dir_registry.o dirreg_unique_index.o dirreg_reconcile.o $(LDB_A) -o $@ $(LDLIBS)

dirreg_unique_index_test: dirreg_unique_index_test.cc dir_registry.o dirreg_unique_index.o dirreg_reconcile.o dirreg_sync.o $(LDB_A)
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) dirreg_unique_index_test.cc \
	    dirreg_sync.o dir_registry.o dirreg_unique_index.o dirreg_reconcile.o $(LDB_A) -o $@ $(LDLIBS)

dirreg_cli: dirreg_cli.cc dir_registry.o dirreg_unique_index.o dirreg_reconcile.o $(LDB_A)
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) dirreg_cli.cc \
	    dir_registry.o dirreg_unique_index.o dirreg_reconcile.o $(LDB_A) -o $@ $(LDLIBS)

dirreg_crash_helper: dirreg_crash_helper.cc dir_registry.o dirreg_unique_index.o dirreg_reconcile.o $(LDB_A)
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) dirreg_crash_helper.cc \
	    dir_registry.o dirreg_unique_index.o dirreg_reconcile.o $(LDB_A) -o $@ $(LDLIBS)

dirreg_sync_test: dirreg_sync_test.cc dirreg_sync.o dir_registry.o dirreg_unique_index.o dirreg_reconcile.o $(LDB_A)
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) dirreg_sync_test.cc \
	    dirreg_sync.o dir_registry.o dirreg_unique_index.o dirreg_reconcile.o $(LDB_A) -o $@ $(LDLIBS)

dirreg_sync_cli: dirreg_sync_cli.cc dirreg_sync.o dir_registry.o dirreg_unique_index.o dirreg_reconcile.o $(LDB_A)
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) dirreg_sync_cli.cc \
	    dirreg_sync.o dirreg_unique_index.o dirreg_reconcile.o dir_registry.o $(LDB_A) -o $@ $(LDLIBS)

dirreg_reconcile_test: dirreg_reconcile_test.cc dirreg_reconcile.o dirreg_sync.o dir_registry.o dirreg_unique_index.o $(LDB_A)
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) dirreg_reconcile_test.cc \
	    dirreg_reconcile.o dirreg_sync.o dir_registry.o dirreg_unique_index.o $(LDB_A) -o $@ $(LDLIBS)

dirreg_reconcile_helper: dirreg_reconcile_helper.cc dir_registry.o dirreg_unique_index.o dirreg_reconcile.o $(LDB_A)
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) dirreg_reconcile_helper.cc \
	    dir_registry.o dirreg_unique_index.o dirreg_reconcile.o $(LDB_A) -o $@ $(LDLIBS)

test: dir_registry_test
	./dir_registry_test

unique-index-test: dirreg_unique_index_test
	./dirreg_unique_index_test

unique-crash-test: dirreg_unique_index_test dirreg_cli
	python3 -I tests/unique_index_recovery.py

sync-test: dirreg_sync_test
	./dirreg_sync_test

crash-test: dirreg_crash_helper dirreg_cli
	python3 -I tests/crash_recovery.py

sync-crash-test: dirreg_sync_cli dirreg_cli
	python3 -I tests/sync_recovery.py

reconcile-test: dirreg_reconcile_test
	./dirreg_reconcile_test

reconcile-crash-test: dirreg_reconcile_helper
	python3 -I tests/reconcile_recovery.py

clean:
	rm -f $(LIB_OBJ) $(BINARIES)
