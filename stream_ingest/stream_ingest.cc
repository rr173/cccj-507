// Implementation of the stream-based atomic bulk load.  See
// include/stream_ingest/stream_ingest.h for the contract and rationale.

#include "stream_ingest/include/stream_ingest/stream_ingest.h"

#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <string>
#include <vector>

#include "db/db_impl.h"
#include "db/dbformat.h"
#include "db/filename.h"
#include "db/version_edit.h"
#include "db/version_set.h"
#include "leveldb/comparator.h"
#include "leveldb/env.h"
#include "leveldb/slice.h"
#include "leveldb/status.h"
#include "stream_ingest/stream_ingest_internal.h"
#include "util/coding.h"
#include "util/mutexlock.h"

namespace leveldb {

namespace {

// Test-only crash injection.
IngestFaultPoint g_fault_point = kIngestFaultNone;

void MaybeCrash(IngestFaultPoint point) {
  if (g_fault_point == point) {
    // Hard crash: no destructors, no cleanup, no MANIFEST rollback.
    _exit(87);
  }
}

// Read exactly n bytes, retrying on EINTR.  Returns false on EOF/error.
bool ReadFully(int fd, unsigned char* buf, size_t n) {
  size_t got = 0;
  while (got < n) {
    ssize_t r = read(fd, buf + got, n - got);
    if (r == 0) return false;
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
  char b[4];
  EncodeFixed32(b, v);
  out->append(b, sizeof(b));
}
void AppendUint64(std::string* out, uint64_t v) {
  char b[8];
  EncodeFixed64(b, v);
  out->append(b, sizeof(b));
}

// fsync a directory so that renames/creates inside it survive power loss.
// Best effort: returns OK when fsync is unsupported rather than failing the
// whole commit (process-crash durability still holds).
Status SyncDirectory(const std::string& dir) {
  int fd = open(dir.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) {
    return Status::IOError(dir, strerror(errno));
  }
  int rc = fsync(fd);
  const int saved = errno;
  close(fd);
  if (rc < 0 && saved != EINVAL && saved != EACCES) {
    return Status::IOError(dir + " fsync", strerror(saved));
  }
  return Status::OK();
}

std::string DefaultHelperPath() {
  char exe[4096];
  ssize_t n = readlink("/proc/self/exe", exe, sizeof(exe) - 1);
  if (n > 0) {
    exe[n] = '\0';
    std::string p(exe);
    size_t slash = p.find_last_of('/');
    if (slash != std::string::npos) {
      std::string candidate = p.substr(0, slash + 1) + "leveldb_ingest_helper";
      struct stat st;
      if (stat(candidate.c_str(), &st) == 0 && S_ISREG(st.st_mode)) {
        return candidate;
      }
    }
  }
  return "leveldb_ingest_helper";  // fall back to PATH
}

// One file description decoded from the helper's stdout report.
struct HelperFile {
  uint64_t file_size;
  uint64_t num_entries;
  std::string smallest;
  std::string largest;
  std::string temp_path;
};

bool ReadLenPrefixed(int fd, std::string* out) {
  char lb[4];
  if (!ReadFully(fd, reinterpret_cast<unsigned char*>(lb), 4)) return false;
  uint32_t len = DecodeFixed32(lb);
  out->resize(len);
  if (len > 0 &&
      !ReadFully(fd, reinterpret_cast<unsigned char*>(&(*out)[0]), len)) {
    return false;
  }
  return true;
}

}  // namespace

void StreamIngest_SetFaultPoint(IngestFaultPoint point) {
  g_fault_point = point;
}

void IngestCleanupStagingFiles(DBImpl* db) {
  Env* env = db->Ingest_env();
  const std::string& dbname = db->Ingest_dbname();
  std::vector<std::string> children;
  if (!env->GetChildren(dbname, &children).ok()) return;
  for (size_t i = 0; i < children.size(); ++i) {
    const std::string& name = children[i];
    if (name.find(".ingest-") != std::string::npos &&
        name.size() >= 4 &&
        name.compare(name.size() - 4, 4, ".tmp") == 0) {
      env->DeleteFile(dbname + "/" + name);
    }
  }
}

// Allocate final file numbers and pin them against obsolete-file sweeps.
void DBImpl::IngestReserveFileNumbers(std::vector<IngestFile>* files) {
  mutex_.AssertHeld();
  for (size_t i = 0; i < files->size(); ++i) {
    const uint64_t number = versions_->NewFileNumber();
    pending_outputs_.insert(number);
    (*files)[i].number = number;
  }
}

// Flush every write committed before this load.  Reuses the snapshot-copy
// memtable drain: it switches any non-empty active memtable to immutable and
// blocks until all flushes finish.  No client write can interleave because
// the mutex is held throughout.
Status DBImpl::IngestFlushPendingWrites() {
  mutex_.AssertHeld();
  return SnapshotCopy_FlushForSnapshot(versions_->LastSequence());
}

void DBImpl::IngestWaitForBackgroundIdle() {
  mutex_.AssertHeld();
  // BackgroundCall clears bg_compaction_scheduled_ and signals bg_cv_ when
  // done.  Wait until no work is scheduled; a newly scheduled compaction
  // triggered by the wait itself will also run to completion before exit.
  while (bg_compaction_scheduled_ && bg_error_.ok()) {
    bg_cv_.Wait();
  }
}

void DBImpl::IngestReleaseFileNumbers(const std::vector<IngestFile>& files) {
  mutex_.AssertHeld();
  for (size_t i = 0; i < files.size(); ++i) {
    pending_outputs_.erase(files[i].number);
  }
}

// The atomic commit itself.  Runs under mutex_; LogAndApply releases it only
// while writing the MANIFEST record, at which point the file set is already
// fully renamed and fsynced, so no other operation can observe a half state.
Status DBImpl::IngestCommitFiles(const std::vector<IngestFile>& files) {
  mutex_.AssertHeld();
  if (files.empty()) {
    return Status::InvalidArgument("StreamIngest: empty input stream");
  }

  // One sequence number for the whole load, strictly above every commit
  // that has finished up to this instant.  Concurrent writers block on
  // mutex_ until we are done, so they can never steal an interleaving
  // sequence number and always land above the load.
  const SequenceNumber commit_seq = versions_->LastSequence() + 1;
  if (commit_seq >= kMaxSequenceNumber) {
    return Status::IOError("StreamIngest: sequence number space exhausted");
  }

  VersionEdit edit;
  for (size_t i = 0; i < files.size(); ++i) {
    const IngestFile& f = files[i];
    // Boundary keys already encode commit_seq; store it explicitly as the
    // table-wide global sequence so readers rewrite every entry's tag.
    edit.AddFileWithGlobalSeqno(0, f.number, f.file_size,
                                f.smallest, f.largest, commit_seq);
  }
  edit.SetLastSequence(commit_seq);

  Status s = versions_->LogAndApply(&edit, &mutex_);
  if (s.ok()) {
    versions_->SetLastSequence(commit_seq);
    // A level-0 file just appeared; let the compaction machinery notice it.
    MaybeScheduleCompaction();
  }
  return s;
}

namespace {

// Turn helper boundary internal keys (placeholder seq 0) into real internal
// keys carrying the commit sequence, once that sequence is known.
InternalKey ReboundKey(const std::string& internal_key, SequenceNumber seq) {
  ParsedInternalKey parsed;
  if (!ParseInternalKey(Slice(internal_key), &parsed)) {
    return InternalKey();
  }
  return InternalKey(parsed.user_key, seq, parsed.type);
}

}  // namespace

Status StreamIngest(DB* db,
                    const StreamIngestSource& source,
                    const StreamIngestOptions& options) {
  if (db == NULL) {
    return Status::InvalidArgument("StreamIngest: db is NULL");
  }
  DBImpl* impl = dynamic_cast<DBImpl*>(db);
  if (impl == NULL) {
    return Status::InvalidArgument(
        "StreamIngest: database was not opened through leveldb::DB::Open");
  }
  if (impl->Ingest_internal_comparator().user_comparator() !=
      BytewiseComparator()) {
    return Status::InvalidArgument(
        "StreamIngest: only the default leveldb.BytewiseComparator is "
        "supported");
  }
  if (options.target_file_size == 0) {
    return Status::InvalidArgument(
        "StreamIngest: target_file_size must be positive");
  }

  const std::string helper = options.helper_path.empty()
                                 ? DefaultHelperPath()
                                 : options.helper_path;
  const std::string dbname = impl->Ingest_dbname();
  Env* env = impl->Ingest_env();

  // Two pipes: framed records to the helper, metadata report back.
  int in_pipe[2];
  int out_pipe[2];
  if (pipe(in_pipe) != 0 || pipe(out_pipe) != 0) {
    return Status::IOError("StreamIngest: pipe", strerror(errno));
  }
  for (int i = 0; i < 2; ++i) {
    fcntl(in_pipe[i], F_SETFD, FD_CLOEXEC);
    fcntl(out_pipe[i], F_SETFD, FD_CLOEXEC);
  }

  const pid_t pid = fork();
  if (pid < 0) {
    close(in_pipe[0]); close(in_pipe[1]);
    close(out_pipe[0]); close(out_pipe[1]);
    return Status::IOError("StreamIngest: fork", strerror(errno));
  }

  if (pid == 0) {
    // Child: stdin = in_pipe[0], stdout = out_pipe[1].
    dup2(in_pipe[0], 0);
    dup2(out_pipe[1], 1);
    close(in_pipe[0]); close(in_pipe[1]);
    close(out_pipe[0]); close(out_pipe[1]);
    const std::string size_arg = std::to_string(
        static_cast<unsigned long long>(options.target_file_size));
    execlp(helper.c_str(), helper.c_str(), dbname.c_str(),
           size_arg.c_str(), static_cast<char*>(NULL));
    const int e = errno;
    fprintf(stderr, "StreamIngest: exec %s failed: %s\n", helper.c_str(),
            strerror(e));
    _exit(127);
  }

  close(in_pipe[0]);
  close(out_pipe[1]);
  const int write_fd = in_pipe[1];
  const int report_fd = out_pipe[0];

  // Stream the caller's records.  Only the current key/value pair is live at
  // any time, keeping the parent's per-record memory constant.
  Status stream_status;
  std::string prev_key;
  uint64_t record_count = 0;

  while (stream_status.ok()) {
    Slice key, value;
    bool done = false;
    stream_status = source(&key, &value, &done);
    if (!stream_status.ok()) break;
    if (done) break;
    if (key.empty()) {
      stream_status = Status::InvalidArgument(
          "StreamIngest: empty keys are not allowed");
      break;
    }
    if (!prev_key.empty() &&
        BytewiseComparator()->Compare(Slice(prev_key), key) >= 0) {
      stream_status = Status::InvalidArgument(
          "StreamIngest: keys must be strictly increasing and non-repeating");
      break;
    }
    if (key.size() > 0xffffffffu || value.size() > 0xffffffffu) {
      stream_status = Status::InvalidArgument(
          "StreamIngest: key or value too large for the frame format");
      break;
    }

    std::string frame;
    frame.reserve(12 + key.size() + value.size());
    AppendUint32(&frame, 1);  // PUT
    AppendUint32(&frame, static_cast<uint32_t>(key.size()));
    AppendUint32(&frame, static_cast<uint32_t>(value.size()));
    frame.append(key.data(), key.size());
    frame.append(value.data(), value.size());
    if (!WriteFully(write_fd,
                    reinterpret_cast<const unsigned char*>(frame.data()),
                    frame.size())) {
      stream_status = Status::IOError(
          "StreamIngest: broken pipe to builder helper");
      break;
    }
    prev_key.assign(key.data(), key.size());
    ++record_count;
  }

  if (stream_status.ok() && record_count == 0) {
    stream_status = Status::InvalidArgument(
        "StreamIngest: input stream must be non-empty");
  }

  if (stream_status.ok()) {
    unsigned char end[4] = {0, 0, 0, 0};
    if (!WriteFully(write_fd, end, 4)) {
      stream_status = Status::IOError(
          "StreamIngest: broken pipe sending end marker");
    }
  }
  close(write_fd);  // signals EOF to the helper even on failure

  // Reap the helper regardless of outcome.
  int wait_status = 0;
  while (waitpid(pid, &wait_status, 0) < 0 && errno == EINTR) {
  }
  const bool helper_ok =
      WIFEXITED(wait_status) && WEXITSTATUS(wait_status) == 0;

  std::vector<HelperFile> helper_files;
  if (stream_status.ok()) {
    if (!helper_ok) {
      stream_status = Status::IOError(
          "StreamIngest: builder helper failed (see its stderr)");
    } else {
      char hdr[4];
      if (!ReadFully(report_fd, reinterpret_cast<unsigned char*>(hdr), 4)) {
        stream_status = Status::IOError(
            "StreamIngest: truncated helper report");
      } else {
        const uint32_t num_files = DecodeFixed32(hdr);
        if (num_files == 0) {
          stream_status = Status::IOError(
              "StreamIngest: helper produced no files");
        }
        for (uint32_t i = 0; stream_status.ok() && i < num_files; ++i) {
          char fixed[16];
          HelperFile hf;
          if (!ReadFully(report_fd, reinterpret_cast<unsigned char*>(fixed),
                         sizeof(fixed)) ||
              !ReadLenPrefixed(report_fd, &hf.smallest) ||
              !ReadLenPrefixed(report_fd, &hf.largest)) {
            stream_status = Status::IOError(
                "StreamIngest: truncated helper file metadata");
            break;
          }
          hf.file_size = DecodeFixed64(fixed);
          hf.num_entries = DecodeFixed64(fixed + 8);
          hf.temp_path =
              dbname + "/.ingest-" + std::to_string(static_cast<unsigned long long>(pid)) +
              "-" + std::to_string(i) + ".tmp";
          helper_files.push_back(hf);
        }
      }
    }
  }
  close(report_fd);

  if (!stream_status.ok()) {
    // Nothing was ever installed.  Sweep any staging files the helper may
    // have left (it cleans up on its own failures, but a kill or our error
    // can leave some behind).
    for (size_t i = 0; i < helper_files.size(); ++i) {
      env->DeleteFile(helper_files[i].temp_path);
    }
    IngestCleanupStagingFiles(impl);
    return stream_status;
  }

  MaybeCrash(kIngestFaultAfterBuild);

  // Resolve final file numbers and rename the staged files into place.
  std::vector<IngestFile> committed(helper_files.size());
  Status flush_status;
  {
    MutexLock l(impl->SnapshotCopy_mutex());
    // Drain all background work first, so no compaction holds a pre-ingest
    // Version that could race the ingested tables' file numbers or delete
    // them from an obsolete-file sweep.  Then flush every write committed
    // before this load, which also makes the ingested tables the
    // highest-numbered level-0 files (the L0 "largest number wins" lookup
    // invariant).  Both run while holding the mutex; the condition waits
    // release it only for the background thread.
    impl->IngestWaitForBackgroundIdle();
    flush_status = impl->IngestFlushPendingWrites();
    // The flush may have scheduled further compaction; wait for that too so
    // the file-number space is quiescent before we reserve our numbers.
    if (flush_status.ok()) {
      impl->IngestWaitForBackgroundIdle();
    }
    if (flush_status.ok()) {
      impl->IngestReserveFileNumbers(&committed);
    }
  }
  if (!flush_status.ok()) {
    for (size_t i = 0; i < helper_files.size(); ++i) {
      env->DeleteFile(helper_files[i].temp_path);
    }
    IngestCleanupStagingFiles(impl);
    return flush_status;
  }
  for (size_t i = 0; i < helper_files.size(); ++i) {
    committed[i].file_size = helper_files[i].file_size;
    committed[i].num_entries = helper_files[i].num_entries;
  }

  Status rename_status;
  for (size_t i = 0; i < helper_files.size(); ++i) {
    const std::string final_name =
        TableFileName(dbname, committed[i].number);
    Status s = env->RenameFile(helper_files[i].temp_path, final_name);
    if (!s.ok()) {
      rename_status = s;
      break;
    }
  }
  if (options.sync && rename_status.ok()) {
    rename_status = SyncDirectory(dbname);
  }

  MaybeCrash(kIngestFaultAfterRename);

  if (!rename_status.ok()) {
    // Roll back every rename that happened and release the file numbers.
    for (size_t i = 0; i < helper_files.size(); ++i) {
      env->DeleteFile(TableFileName(dbname, committed[i].number));
      // If this rename never ran, remove the untouched staging file too.
      env->DeleteFile(helper_files[i].temp_path);
    }
    MutexLock l(impl->SnapshotCopy_mutex());
    impl->IngestReleaseFileNumbers(committed);
    return rename_status;
  }

  // Read the commit sequence under the mutex, then rewrite the boundary keys
  // to carry it.  The actual LogAndApply happens in IngestCommitFiles(),
  // still under the same mutex acquisition so no write can interleave.
  Status commit_status;
  {
    MutexLock l(impl->SnapshotCopy_mutex());
    const SequenceNumber commit_seq =
        impl->Ingest_version_set()->LastSequence() + 1;
    for (size_t i = 0; i < committed.size(); ++i) {
      committed[i].smallest =
          ReboundKey(helper_files[i].smallest, commit_seq);
      committed[i].largest =
          ReboundKey(helper_files[i].largest, commit_seq);
    }
    commit_status = impl->IngestCommitFiles(committed);
    // Background work was drained before the file-number reservation above,
    // so no compaction is running against a pre-ingest Version.  The pending
    // entries stay until the function returns; on failure they are released
    // together with the orphan files below, on success after the files are
    // live in the current Version.
  }

  MaybeCrash(kIngestFaultAfterManifest);

  if (!commit_status.ok()) {
    // MANIFEST never published these numbers: remove the orphan files and
    // release the reservations.
    MutexLock l(impl->SnapshotCopy_mutex());
    impl->IngestReleaseFileNumbers(committed);
    for (size_t i = 0; i < committed.size(); ++i) {
      env->DeleteFile(TableFileName(dbname, committed[i].number));
    }
    return commit_status;
  }

  // Successful commit: the files are live in the current Version, whose
  // file set already protects them through AddLiveFiles() in every
  // DeleteObsoleteFiles() sweep.  Release the redundant pending protection.
  {
    MutexLock l(impl->SnapshotCopy_mutex());
    impl->IngestReleaseFileNumbers(committed);
  }
  return Status::OK();
}

}  // namespace leveldb
