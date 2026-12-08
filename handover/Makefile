# 交接两阶段写接口 —— 构建与测试
#
# 依赖本仓库（/workspace）中的 LevelDB 静态库；若尚未构建会自动触发构建。

LEVELDB_DIR := /workspace
LEVELDB_LIB := $(LEVELDB_DIR)/out-static/libleveldb.a

CXX      ?= g++
CXXFLAGS ?= -std=c++17 -O2 -g -Wall -Wextra -pthread
CPPFLAGS += -Iinclude -I$(LEVELDB_DIR)/include

HANDOVER_SRC := src/handover_db.cc
HANDOVER_OBJ := build/handover_db.o

TEST_BIN    := build/handover_db_test
EXAMPLE_BIN := build/handover_example

.PHONY: all test example clean run-tests

all: $(TEST_BIN) $(EXAMPLE_BIN)

$(LEVELDB_LIB):
	$(MAKE) -C $(LEVELDB_DIR) CC=gcc -j$$(nproc) out-static/libleveldb.a

build:
	mkdir -p build

$(HANDOVER_OBJ): $(HANDOVER_SRC) include/handover_db.h | build
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -c $< -o $@

$(TEST_BIN): test/handover_db_test.cc $(HANDOVER_OBJ) $(LEVELDB_LIB) | build
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $< $(HANDOVER_OBJ) $(LEVELDB_LIB) -o $@

$(EXAMPLE_BIN): example/example.cc $(HANDOVER_OBJ) $(LEVELDB_LIB) | build
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $< $(HANDOVER_OBJ) $(LEVELDB_LIB) -o $@

test: $(TEST_BIN)
	./$(TEST_BIN)

example: $(EXAMPLE_BIN)
	./$(EXAMPLE_BIN)

# 重复运行测试（默认 3 轮，可用 ROUNDS=N 调整），验证可重复性。
run-tests: $(TEST_BIN)
	@for i in $$(seq 1 $${ROUNDS:-3}); do \
		echo "===== round $$i ====="; \
		./$(TEST_BIN) || exit 1; \
	done

clean:
	rm -rf build
