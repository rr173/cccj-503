# dirreg —— 基于自带 LevelDB 1.20 静态库的目录登记+批次撤回系统
#           以及订阅式持续同步层（dirreg_sync）
#
# 用法：
#   make            构建测试程序、CLI、崩溃辅助程序、同步 CLI 与同步测试
#   make test       构建并运行目录登记/撤回全部功能/并发/快照/压实/WAL 测试
#   make sync-test  构建并运行订阅同步层全部测试（含 64MiB 有界回收预算）
#   make crash-test       运行批次撤回 Python 崩溃/WAL 端到端测试
#   make sync-crash-test  运行订阅同步 Python 跨进程崩溃/WAL 端到端测试
#   make check      运行全部 C++ 与 Python 验证
#   make clean

LEVELDB_ROOT ?= $(abspath $(CURDIR)/..)
LDB_A := $(LEVELDB_ROOT)/out-static/libleveldb.a

CXX ?= g++
CXXSTD ?= -std=c++17
CXXFLAGS ?= -O2 -DNDEBUG -Wall -Wextra -Wno-unused-parameter -pthread
CPPFLAGS += -I$(CURDIR) -I$(LEVELDB_ROOT) -I$(LEVELDB_ROOT)/include
LDLIBS += -pthread

LIB_OBJ := dir_registry.o dirreg_sync.o
BINARIES := dir_registry_test dirreg_cli dirreg_crash_helper \
             dirreg_sync_test dirreg_sync_cli

.PHONY: all test sync-test crash-test sync-crash-test check clean leveldb

all: $(BINARIES)

# 一键验证：两套 C++ 集成测试 + 两个 Python 崩溃端到端测试。
check: $(BINARIES) test sync-test crash-test sync-crash-test
	@echo "==== dirreg: all checks passed ===="

leveldb: $(LDB_A)

$(LDB_A):
	$(MAKE) -C $(LEVELDB_ROOT) out-static/libleveldb.a

dir_registry.o: dir_registry.h dir_registry.cc
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) -c dir_registry.cc -o $@

dirreg_sync.o: dirreg_sync.h dir_registry.h dirreg_sync.cc dir_registry.o
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) -c dirreg_sync.cc -o $@

dir_registry_test: dir_registry_test.cc dir_registry.o $(LDB_A)
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) dir_registry_test.cc \
	    dir_registry.o $(LDB_A) -o $@ $(LDLIBS)

dirreg_cli: dirreg_cli.cc dir_registry.o $(LDB_A)
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) dirreg_cli.cc \
	    dir_registry.o $(LDB_A) -o $@ $(LDLIBS)

dirreg_crash_helper: dirreg_crash_helper.cc dir_registry.o $(LDB_A)
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) dirreg_crash_helper.cc \
	    dir_registry.o $(LDB_A) -o $@ $(LDLIBS)

dirreg_sync_test: dirreg_sync_test.cc dirreg_sync.o dir_registry.o $(LDB_A)
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) dirreg_sync_test.cc \
	    dirreg_sync.o dir_registry.o $(LDB_A) -o $@ $(LDLIBS)

dirreg_sync_cli: dirreg_sync_cli.cc dirreg_sync.o dir_registry.o $(LDB_A)
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) dirreg_sync_cli.cc \
	    dirreg_sync.o dir_registry.o $(LDB_A) -o $@ $(LDLIBS)

test: dir_registry_test
	./dir_registry_test

sync-test: dirreg_sync_test
	./dirreg_sync_test

crash-test: dirreg_crash_helper dirreg_cli
	python3 -I tests/crash_recovery.py

sync-crash-test: dirreg_sync_cli dirreg_cli
	python3 -I tests/sync_recovery.py

clean:
	rm -f $(LIB_OBJ) $(BINARIES)
