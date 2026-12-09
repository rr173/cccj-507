# Build rules for the StreamIngest feature and its tests.
# The LevelDB static library is expected at ../out-static/libleveldb.a
# (build it first with `make` in the repository root, or use run_tests.sh).

LEVELDB_ROOT ?= ..
CXX ?= g++
CXXFLAGS += -I$(LEVELDB_ROOT) -I$(LEVELDB_ROOT)/include \
            -I$(LEVELDB_ROOT)/stream_ingest/include \
            -std=c++0x -fno-builtin-memcmp -pthread -DOS_LINUX \
            -DLEVELDB_PLATFORM_POSIX -DLEVELDB_ATOMIC_PRESENT -O2 -g
LIBS = $(LEVELDB_ROOT)/out-static/libleveldb.a \
       $(LEVELDB_ROOT)/out-static/util/testharness.o -lpthread

TEST_BIN = stream_ingest_test
HELPER_BIN = leveldb_ingest_helper
CRASH_BIN = ingest_crash_child
EXAMPLE_BIN = example_stream_ingest

all: $(TEST_BIN) $(HELPER_BIN) $(CRASH_BIN) $(EXAMPLE_BIN)

# Build the core library on demand from a fresh checkout.
$(LEVELDB_ROOT)/out-static/libleveldb.a:
	$(MAKE) -C $(LEVELDB_ROOT) out-static/libleveldb.a

# The test harness object is not part of libleveldb.a; build it on demand so
# a fresh checkout works without a separate manual step.  It depends on the
# library target so the two recursive makes never race creating out-static/.
$(LEVELDB_ROOT)/out-static/util/testharness.o: $(LEVELDB_ROOT)/out-static/libleveldb.a
	$(MAKE) -C $(LEVELDB_ROOT) $(@:$(LEVELDB_ROOT)/%=%)

$(TEST_BIN): stream_ingest_test.cc $(LEVELDB_ROOT)/out-static/libleveldb.a \
             $(LEVELDB_ROOT)/out-static/util/testharness.o
	$(CXX) $(CXXFLAGS) stream_ingest_test.cc $(LIBS) -o $@

$(HELPER_BIN): ingest_helper.cc $(LEVELDB_ROOT)/out-static/libleveldb.a
	$(CXX) $(CXXFLAGS) ingest_helper.cc \
	  $(LEVELDB_ROOT)/out-static/libleveldb.a -lpthread -o $@

$(CRASH_BIN): ingest_crash_child.cc $(LEVELDB_ROOT)/out-static/libleveldb.a
	$(CXX) $(CXXFLAGS) ingest_crash_child.cc \
	  $(LEVELDB_ROOT)/out-static/libleveldb.a -lpthread -o $@

$(EXAMPLE_BIN): example/example_stream_ingest.cc \
                 $(LEVELDB_ROOT)/out-static/libleveldb.a
	$(CXX) $(CXXFLAGS) example/example_stream_ingest.cc \
	  $(LEVELDB_ROOT)/out-static/libleveldb.a -lpthread -o $@

check: all
	INGEST_HELPER=$(abspath $(HELPER_BIN)) \
	INGEST_CRASH_CHILD=$(abspath $(CRASH_BIN)) ./$(TEST_BIN)

clean:
	rm -f $(TEST_BIN) $(HELPER_BIN) $(CRASH_BIN) $(EXAMPLE_BIN)

.PHONY: all check clean
