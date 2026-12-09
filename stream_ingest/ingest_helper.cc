// SST builder helper for StreamIngest.
//
// This program never opens a database: it reads a framed key/value stream on
// stdin, builds one or more ordinary LevelDB SST files in a staging
// directory, fsyncs them, and reports the resulting file metadata on stdout.
// Running it in its own process keeps the TableBuilder block buffers and all
// per-record allocations out of the database process's resident set, which
// is what gives StreamIngest its bounded-memory guarantee.
//
// Usage:
//   leveldb_ingest_helper <staging_dir> <target_file_bytes>
//
// Wire protocol (stdin, all integers little-endian):
//   record := PUT frame | END frame
//   PUT frame:  u32 len=1, u32 key_len, u32 val_len,
//               key_len bytes key, val_len bytes value
//   END frame:  u32 len=0
//
// SST keys are LevelDB internal keys: the user key followed by an 8-byte tag
// encoding sequence number 0 and kTypeValue; the real sequence number is
// assigned at commit time via the file's global-seqno MANIFEST marker.
//
// Output protocol (stdout, only after a fully successful run):
//   u32 num_files
//   repeated per file:
//     u64 file_size, u64 num_entries,
//     u32 smallest_len, smallest bytes (internal key),
//     u32 largest_len,  largest bytes (internal key)
// Any failure prints nothing, removes its staging files and exits non-zero.

#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include <string>
#include <vector>

#include "db/dbformat.h"
#include "leveldb/env.h"
#include "leveldb/options.h"
#include "leveldb/slice.h"
#include "leveldb/status.h"
#include "leveldb/table_builder.h"
#include "util/coding.h"

namespace {

bool ReadFully(int fd, unsigned char* buf, size_t n) {
  size_t got = 0;
  while (got < n) {
    ssize_t r = read(fd, buf + got, n - got);
    if (r == 0) return false;  // unexpected EOF
    if (r < 0) {
      if (errno == EINTR) continue;
      return false;
    }
    got += static_cast<size_t>(r);
  }
  return true;
}

bool WriteFully(int fd, const unsigned char* buf, size_t n) {
  size_t off = 0;
  while (off < n) {
    ssize_t r = write(fd, buf + off, n - off);
    if (r < 0) {
      if (errno == EINTR) continue;
      return false;
    }
    off += static_cast<size_t>(r);
  }
  return true;
}

void AppendUint32(std::string* out, uint32_t v) {
  char buf[4];
  leveldb::EncodeFixed32(buf, v);
  out->append(buf, sizeof(buf));
}
void AppendUint64(std::string* out, uint64_t v) {
  char buf[8];
  leveldb::EncodeFixed64(buf, v);
  out->append(buf, sizeof(buf));
}
void AppendLenPrefixed(std::string* out, const leveldb::Slice& s) {
  AppendUint32(out, static_cast<uint32_t>(s.size()));
  out->append(s.data(), s.size());
}

struct BuiltFile {
  std::string name;
  uint64_t file_size;
  uint64_t num_entries;
  std::string smallest;  // internal keys
  std::string largest;
};

}  // namespace

int main(int argc, char** argv) {
  if (argc != 3) {
    fprintf(stderr, "usage: %s <staging_dir> <target_file_bytes>\n", argv[0]);
    return 2;
  }
  const std::string staging_dir = argv[1];
  const uint64_t target_file_size = strtoull(argv[2], NULL, 10);
  if (target_file_size == 0) {
    fprintf(stderr, "invalid target file size\n");
    return 2;
  }

  leveldb::Options options;
  options.comparator = leveldb::BytewiseComparator();
  options.block_cache = NULL;       // never cache blocks in the helper
  options.filter_policy = NULL;     // keep it small; point reads are rare here
  leveldb::InternalKeyComparator icmp(options.comparator);
  leveldb::Env* env = leveldb::Env::Default();

  std::vector<BuiltFile> built;
  std::string staging_prefix =
      staging_dir + "/.ingest-" + std::to_string(getpid()) + "-";

  leveldb::WritableFile* outfile = NULL;
  leveldb::TableBuilder* builder = NULL;
  std::string cur_name;
  uint64_t cur_entries = 0;
  std::string cur_smallest;
  std::string cur_largest;
  uint64_t total_entries = 0;
  leveldb::Status status;
  std::string prev_user_key;
  char hdr[4];

  auto finish_current = [&]() -> leveldb::Status {
    if (builder == NULL) return leveldb::Status::OK();
    leveldb::Status s = builder->Finish();
    const uint64_t size = builder->FileSize();
    delete builder;
    builder = NULL;
    if (s.ok()) s = outfile->Sync();
    if (s.ok()) s = outfile->Close();
    delete outfile;
    outfile = NULL;
    if (!s.ok()) {
      env->DeleteFile(cur_name);
      return s;
    }
    BuiltFile f;
    f.name = cur_name;
    f.file_size = size;
    f.num_entries = cur_entries;
    f.smallest = cur_smallest;
    f.largest = cur_largest;
    built.push_back(f);
    return leveldb::Status::OK();
  };

  while (true) {
    if (!ReadFully(0, reinterpret_cast<unsigned char*>(hdr), sizeof(hdr))) {
      status = leveldb::Status::IOError("truncated frame header");
      break;
    }
    const uint32_t frame_tag = leveldb::DecodeFixed32(hdr);
    if (frame_tag == 0) break;  // END
    if (frame_tag != 1) {
      status = leveldb::Status::InvalidArgument("unknown frame tag");
      break;
    }

    char lenbuf[8];
    if (!ReadFully(0, reinterpret_cast<unsigned char*>(lenbuf),
                   sizeof(lenbuf))) {
      status = leveldb::Status::IOError("truncated length field");
      break;
    }
    const uint32_t key_len = leveldb::DecodeFixed32(lenbuf);
    const uint32_t val_len = leveldb::DecodeFixed32(lenbuf + 4);
    if (key_len == 0) {
      status = leveldb::Status::InvalidArgument("empty key");
      break;
    }
    std::string key_buf(key_len, '\0');
    std::string val_buf(val_len, '\0');
    if (!ReadFully(0, reinterpret_cast<unsigned char*>(&key_buf[0]),
                   key_len) ||
        !ReadFully(0, reinterpret_cast<unsigned char*>(&val_buf[0]),
                   val_len)) {
      status = leveldb::Status::IOError("truncated record payload");
      break;
    }
    const leveldb::Slice user_key(key_buf);
    if (!prev_user_key.empty() &&
        options.comparator->Compare(leveldb::Slice(prev_user_key),
                                    user_key) >= 0) {
      status = leveldb::Status::InvalidArgument(
          "keys must be strictly increasing and non-repeating");
      break;
    }

    // Rotate output before inserting when the current file is already big
    // enough; a single oversized record still gets its own file.
    if (builder != NULL && builder->FileSize() >= target_file_size) {
      status = finish_current();
      if (!status.ok()) break;
    }
    if (builder == NULL) {
      cur_name = staging_prefix + std::to_string(built.size()) + ".tmp";
      status = env->NewWritableFile(cur_name, &outfile);
      if (!status.ok()) break;
      builder = new leveldb::TableBuilder(options, outfile);
      cur_entries = 0;
      cur_smallest.clear();
      cur_largest.clear();
    }

    leveldb::InternalKey ikey(user_key, 0, leveldb::kTypeValue);
    const leveldb::Slice internal_key = ikey.Encode();
    if (cur_entries == 0) cur_smallest.assign(internal_key.data(),
                                              internal_key.size());
    cur_largest.assign(internal_key.data(), internal_key.size());
    builder->Add(internal_key, leveldb::Slice(val_buf));
    if (!builder->status().ok()) {
      status = builder->status();
      break;
    }
    ++cur_entries;
    ++total_entries;
    prev_user_key.swap(key_buf);
  }

  if (status.ok()) status = finish_current();

  if (!status.ok()) {
    if (builder != NULL) {
      builder->Abandon();
      delete builder;
    }
    if (outfile != NULL) {
      outfile->Close();
      delete outfile;
    }
    for (size_t i = 0; i < built.size(); ++i) {
      env->DeleteFile(built[i].name);
    }
    env->DeleteFile(cur_name);
    fprintf(stderr, "ingest helper failed: %s\n", status.ToString().c_str());
    return 1;
  }
  if (total_entries == 0) {
    fprintf(stderr, "ingest helper: empty input stream\n");
    return 1;
  }

  // Success: emit metadata.  No temp file is removed: the parent takes
  // ownership of every name we report here.
  std::string report;
  AppendUint32(&report, static_cast<uint32_t>(built.size()));
  for (size_t i = 0; i < built.size(); ++i) {
    AppendUint64(&report, built[i].file_size);
    AppendUint64(&report, built[i].num_entries);
    AppendLenPrefixed(&report, leveldb::Slice(built[i].smallest));
    AppendLenPrefixed(&report, leveldb::Slice(built[i].largest));
  }
  if (!WriteFully(1, reinterpret_cast<const unsigned char*>(report.data()),
                  report.size())) {
    for (size_t i = 0; i < built.size(); ++i) {
      env->DeleteFile(built[i].name);
    }
    fprintf(stderr, "ingest helper: report write failed\n");
    return 1;
  }
  return 0;
}
