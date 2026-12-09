// Minimal usage example for leveldb::StreamIngest().
//
// It streams 10000 generated calibration parameters into an already open
// database without ever holding more than one key/value pair in the caller.
// Build with the stream_ingest Makefile target, or directly:
//
//   g++ -I.. -I../include -Iinclude -std=c++0x -fno-builtin-memcmp -pthread \
//       -DOS_LINUX -DLEVELDB_PLATFORM_POSIX -DLEVELDB_ATOMIC_PRESENT -O2 \
//       example_stream_ingest.cc ../out-static/libleveldb.a -lpthread \
//       -o example_stream_ingest
//
// Run:  ./example_stream_ingest <db_dir> [path/to/leveldb_ingest_helper]

#include <stdio.h>
#include <string>

#include "leveldb/db.h"
#include "leveldb/slice.h"
#include "leveldb/status.h"
#include "stream_ingest/include/stream_ingest/stream_ingest.h"

namespace {

// A stateful producer: it only ever stores the *current* record, yet
// presents a finite stream of 10000 strictly increasing keys.
class CalibrationSource {
 public:
  explicit CalibrationSource(int limit) : next_(0), limit_(limit) {}

  leveldb::Status operator()(leveldb::Slice* key,
                             leveldb::Slice* value,
                             bool* done) {
    if (next_ >= limit_) {
      *done = true;
      return leveldb::Status::OK();
    }
    char key_buf[40];
    // Zero-padded width keeps the decimal suffix in byte-wise order.
    snprintf(key_buf, sizeof(key_buf), "cal/param/%08d", next_);
    key_storage_ = key_buf;
    // A deterministic, arbitrary-bytes value.
    value_storage_.assign(128, static_cast<char>(next_ & 0xff));
    *key = key_storage_;
    *value = value_storage_;
    ++next_;
    return leveldb::Status::OK();
  }

 private:
  int next_;
  const int limit_;
  std::string key_storage_;
  std::string value_storage_;
};

}  // namespace

int main(int argc, char** argv) {
  if (argc < 2) {
    fprintf(stderr,
            "usage: %s <db_dir> [path/to/leveldb_ingest_helper]\n", argv[0]);
    return 2;
  }
  const std::string db_dir = argv[1];

  leveldb::DB* db = NULL;
  leveldb::Options options;
  options.create_if_missing = true;
  leveldb::Status s = leveldb::DB::Open(options, db_dir, &db);
  if (!s.ok()) {
    fprintf(stderr, "open failed: %s\n", s.ToString().c_str());
    return 1;
  }

  leveldb::StreamIngestOptions ingest_options;
  if (argc >= 3) ingest_options.helper_path = argv[2];
  // Rotate SST outputs at 4 MiB; all outputs still commit atomically.
  ingest_options.target_file_size = 4u << 20;

  CalibrationSource source(10000);
  s = leveldb::StreamIngest(db, source, ingest_options);
  if (!s.ok()) {
    fprintf(stderr, "ingest failed: %s\n", s.ToString().c_str());
    delete db;
    return 1;
  }

  std::string value;
  s = db->Get(leveldb::ReadOptions(), "cal/param/00009999", &value);
  printf("ingest committed; lookup cal/param/00009999 -> %s (%zu bytes)\n",
         s.ToString().c_str(), value.size());

  delete db;
  return 0;
}
