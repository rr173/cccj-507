# Build rules for the snapshot copy feature and its tests.
# The LevelDB static library is expected at ../out-static/libleveldb.a
# (build it first with `make` in the repository root, or use run_tests.sh).

LEVELDB_ROOT ?= ..
CXX ?= g++
CXXFLAGS += -I$(LEVELDB_ROOT) -I$(LEVELDB_ROOT)/include -std=c++0x \
            -fno-builtin-memcmp -pthread -DOS_LINUX \
            -DLEVELDB_PLATFORM_POSIX -DLEVELDB_ATOMIC_PRESENT -O2 -g
LIBS = $(LEVELDB_ROOT)/out-static/libleveldb.a \
       $(LEVELDB_ROOT)/out-static/util/testharness.o -lpthread

TEST_BIN = snapshot_copy_test
HELPER_BIN = crash_child

all: $(TEST_BIN) $(HELPER_BIN)

$(TEST_BIN): snapshot_copy_test.cc $(LEVELDB_ROOT)/out-static/libleveldb.a
	$(CXX) $(CXXFLAGS) $< $(LIBS) -o $@

$(HELPER_BIN): crash_child.cc $(LEVELDB_ROOT)/out-static/libleveldb.a
	$(CXX) $(CXXFLAGS) crash_child.cc \
	  $(LEVELDB_ROOT)/out-static/libleveldb.a -lpthread -o $@

check: $(TEST_BIN) $(HELPER_BIN)
	SNAPCOPY_HELPER=$(abspath $(HELPER_BIN)) ./$(TEST_BIN)

clean:
	rm -f $(TEST_BIN) $(HELPER_BIN)

.PHONY: all check clean
