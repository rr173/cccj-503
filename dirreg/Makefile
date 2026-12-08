# dirreg —— 基于自带 LevelDB 1.20 静态库的目录登记+批次撤回系统
#
# 用法：
#   make            构建测试程序、CLI、崩溃辅助程序
#   make test       构建并运行全部功能/并发/快照/压实/WAL 测试
#   make crash-test 运行 Python 崩溃与 WAL 尾部残缺端到端测试
#   make clean

LEVELDB_ROOT ?= $(abspath $(CURDIR)/..)
LDB_A := $(LEVELDB_ROOT)/out-static/libleveldb.a

CXX ?= g++
CXXSTD ?= -std=c++17
CXXFLAGS ?= -O2 -DNDEBUG -Wall -Wextra -Wno-unused-parameter -pthread
CPPFLAGS += -I$(CURDIR) -I$(LEVELDB_ROOT) -I$(LEVELDB_ROOT)/include
LDLIBS += -pthread

LIB_OBJ := dir_registry.o
BINARIES := dir_registry_test dirreg_cli dirreg_crash_helper

.PHONY: all test crash-test check clean leveldb

all: $(BINARIES)

# 一键验证：C++ 全量集成测试 + Python 崩溃/WAL 端到端测试。
check: $(BINARIES) test crash-test
	@echo "==== dirreg: all checks passed ===="

leveldb: $(LDB_A)

$(LDB_A):
	$(MAKE) -C $(LEVELDB_ROOT) out-static/libleveldb.a

dir_registry.o: dir_registry.h dir_registry.cc
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) -c dir_registry.cc -o $@

dir_registry_test: dir_registry_test.cc dir_registry.o $(LDB_A)
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) dir_registry_test.cc \
	    dir_registry.o $(LDB_A) -o $@ $(LDLIBS)

dirreg_cli: dirreg_cli.cc dir_registry.o $(LDB_A)
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) dirreg_cli.cc \
	    dir_registry.o $(LDB_A) -o $@ $(LDLIBS)

dirreg_crash_helper: dirreg_crash_helper.cc dir_registry.o $(LDB_A)
	$(CXX) $(CXXSTD) $(CPPFLAGS) $(CXXFLAGS) dirreg_crash_helper.cc \
	    dir_registry.o $(LDB_A) -o $@ $(LDLIBS)

test: dir_registry_test
	./dir_registry_test

crash-test: dirreg_crash_helper dirreg_cli
	python3 -I tests/crash_recovery.py

clean:
	rm -f $(LIB_OBJ) $(BINARIES)
