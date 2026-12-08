// Copyright (c) 2024 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

// Exposes renameat2(2) and RENAME_NOREPLACE (glibc hides them unless a
// GNU-style feature macro is selected).  Must precede all includes.
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "snapshot_copy/snapshot_copy.h"

#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include <string>
#include <vector>

#include "db/db_impl.h"
#include "db/dbformat.h"
#include "db/filename.h"
#include "db/log_writer.h"
#include "db/version_edit.h"
#include "leveldb/comparator.h"
#include "leveldb/env.h"
#include "leveldb/table.h"
#include "leveldb/table_builder.h"
#include "port/port.h"
#include "snapshot_copy/snapshot_copy_internal.h"
#include "util/mutexlock.h"

namespace leveldb {

namespace {

// fsync(2) a directory so that file creation, unlink and rename inside it
// become durable.
Status SyncDirectory(const std::string& dirname) {
  int fd = open(dirname.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) {
    return Status::IOError("open directory " + dirname, strerror(errno));
  }
  Status s;
  if (fsync(fd) < 0) {
    s = Status::IOError("fsync directory " + dirname, strerror(errno));
  }
  close(fd);
  return s;
}

// Hard link, mapping errno (notably EXDEV) to a LevelDB status.
Status HardLink(const std::string& old_path, const std::string& new_path) {
  if (link(old_path.c_str(), new_path.c_str()) != 0) {
    int e = errno;
    if (e == EXDEV) {
      return Status::IOError(
          "CopySnapshot: source and target must be on the same file system "
          "(hard links cannot cross mount points); EXDEV linking " +
          old_path);
    }
    return Status::IOError("link " + old_path + " -> " + new_path,
                           strerror(e));
  }
  return Status::OK();
}

// Split "/a/b/c" into parent "/a/b" and base name "c".
void SplitPath(const std::string& path, std::string* parent,
               std::string* base) {
  size_t slash = path.find_last_of('/');
  if (slash == std::string::npos) {
    *parent = ".";
    *base = path;
  } else {
    *parent = path.substr(0, slash);
    if (parent->empty()) *parent = "/";
    *base = path.substr(slash + 1);
  }
}

// Recursively delete a tree (used to remove the staging directory on error).
// The staging tree is one directory level of plain files plus MANIFEST and
// CURRENT, so the recursion stays shallow.
Status RemoveAll(Env* env, const std::string& path) {
  std::vector<std::string> children;
  Status s = env->GetChildren(path, &children);
  if (!s.ok()) return s;
  for (size_t i = 0; i < children.size(); i++) {
    if (children[i] == "." || children[i] == "..") continue;
    const std::string child = path + "/" + children[i];
    Status ds = env->DeleteFile(child);
    if (!ds.ok()) {
      ds = RemoveAll(env, child);
      if (ds.ok()) ds = env->DeleteDir(child);
    }
    if (!ds.ok()) s = ds;
  }
  if (s.ok()) s = env->DeleteDir(path);
  return s;
}

// One output table produced while rewriting a spanning file.
struct RewrittenTable {
  int level;
  uint64_t new_number;
  uint64_t new_file_size;
  InternalKey smallest;
  InternalKey largest;
};

// Opens the source SST "file" and scans every internal entry.  Returns
// OK and sets *has_newer true iff at least one entry has sequence >
// snapshot_seq.  Boundary keys are deliberately not trusted because a
// compaction may merge post-snapshot entries into a table whose smallest
// key still carries an old sequence.
Status TableHasNewerEntries(Env* env, const Options& table_options,
                            const std::string& source_dir,
                            const SnapshotCopyFile& file,
                            SequenceNumber snapshot_seq, bool* has_newer) {
  const std::string source_path = TableFileName(source_dir, file.number);
  RandomAccessFile* raf = NULL;
  Status s = env->NewRandomAccessFile(source_path, &raf);
  if (!s.ok()) return s;
  uint64_t file_size = 0;
  if (s.ok()) s = env->GetFileSize(source_path, &file_size);
  Table* table = NULL;
  if (s.ok()) s = Table::Open(table_options, raf, file_size, &table);
  if (!s.ok()) {
    delete raf;
    return s;
  }
  *has_newer = false;
  Iterator* it = table->NewIterator(ReadOptions());
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    ParsedInternalKey parsed;
    if (!ParseInternalKey(it->key(), &parsed)) {
      s = Status::Corruption("bad internal key while scanning table " +
                             source_path);
      break;
    }
    if (parsed.sequence > snapshot_seq) {
      *has_newer = true;
      break;
    }
  }
  if (s.ok()) s = it->status();
  delete it;
  delete table;
  delete raf;
  return s;
}

// Rewrites "file" so that only internal entries with sequence <=
// snapshot_seq remain (point puts, point deletions and range-deletion
// tombstones alike).  The result is a normal table: entries stay in
// internal-key order, and dropping only the newest entries preserves
// strict ordering.  Sets *kept to the number of retained entries.
Status RewriteSpanningTable(Env* env, const Options& table_options,
                            const std::string& source_dir,
                            const std::string& staging_dir,
                            const SnapshotCopyFile& file,
                            SequenceNumber snapshot_seq, uint64_t new_number,
                            RewrittenTable* out, uint64_t* kept) {
  const std::string source_path = TableFileName(source_dir, file.number);
  const std::string staging_path = TableFileName(staging_dir, new_number);

  RandomAccessFile* raf = NULL;
  Status s = env->NewRandomAccessFile(source_path, &raf);
  if (!s.ok()) return s;
  uint64_t file_size = 0;
  if (s.ok()) s = env->GetFileSize(source_path, &file_size);
  Table* table = NULL;
  if (s.ok()) s = Table::Open(table_options, raf, file_size, &table);
  if (!s.ok()) {
    delete raf;
    return s;
  }

  WritableFile* wf = NULL;
  s = env->NewWritableFile(staging_path, &wf);
  TableBuilder* builder = NULL;
  if (s.ok()) builder = new TableBuilder(table_options, wf);

  *kept = 0;
  Iterator* it = table->NewIterator(ReadOptions());
  for (it->SeekToFirst(); s.ok() && it->Valid(); it->Next()) {
    ParsedInternalKey parsed;
    if (!ParseInternalKey(it->key(), &parsed)) {
      s = Status::Corruption("bad internal key while rewriting table " +
                             source_path);
      break;
    }
    if (parsed.sequence > snapshot_seq) {
      continue;  // Newer than the snapshot: hide it.
    }
    builder->Add(it->key(), it->value());
    if (*kept == 0) out->smallest.DecodeFrom(it->key());
    out->largest.DecodeFrom(it->key());
    ++(*kept);
  }
  if (s.ok()) s = it->status();
  delete it;

  if (s.ok()) {
    s = builder->Finish();
  } else {
    builder->Abandon();
  }
  if (s.ok()) {
    out->new_file_size = builder->FileSize();
    s = wf->Sync();
  }
  delete builder;
  if (s.ok()) s = wf->Close();
  delete wf;
  delete table;
  delete raf;

  if (!s.ok()) {
    env->DeleteFile(staging_path);
    return s;
  }
  out->new_number = new_number;
  return s;
}

// Writes a fresh MANIFEST (one VersionEdit snapshot record) and CURRENT
// into the staging directory, describing exactly the tables that make up
// the copy.  Log number 0 means no WAL is referenced: the snapshot is
// wholly represented by tables, and DB::Open simply creates a fresh WAL.
Status WriteManifestAndCurrent(Env* env, const std::string& staging_dir,
                               const SnapshotCopyOptions& options,
                               const std::vector<SnapshotCopyFile>& linked,
                               const std::vector<RewrittenTable>& rewritten,
                               SequenceNumber snapshot_seq,
                               uint64_t next_file_number,
                               uint64_t manifest_number) {
  VersionEdit edit;
  edit.SetComparatorName(BytewiseComparator()->Name());
  edit.SetLogNumber(0);
  edit.SetPrevLogNumber(0);
  edit.SetNextFile(next_file_number);
  edit.SetLastSequence(snapshot_seq);

  for (size_t i = 0; i < linked.size(); i++) {
    const SnapshotCopyFile& f = linked[i];
    edit.AddFile(f.level, f.number, f.file_size, f.smallest, f.largest);
  }
  // Rewritten tables replace their originals at the same level.
  for (size_t i = 0; i < rewritten.size(); i++) {
    const RewrittenTable& r = rewritten[i];
    edit.AddFile(r.level, r.new_number, r.new_file_size, r.smallest,
                 r.largest);
  }

  std::string record;
  edit.EncodeTo(&record);

  const std::string manifest_path =
      DescriptorFileName(staging_dir, manifest_number);
  WritableFile* file = NULL;
  Status s = env->NewWritableFile(manifest_path, &file);
  log::Writer* writer = NULL;
  if (s.ok()) {
    writer = new log::Writer(file);
    s = writer->AddRecord(record);
  }
  if (s.ok() && options.sync) s = file->Sync();
  if (s.ok()) s = file->Close();
  delete writer;
  delete file;
  if (!s.ok()) {
    env->DeleteFile(manifest_path);
    return s;
  }

  s = SetCurrentFile(env, staging_dir, manifest_number);
  if (!s.ok()) return s;
  if (options.sync) s = SyncDirectory(staging_dir);
  return s;
}

}  // namespace

namespace {
Env* g_test_env_override = NULL;
}  // namespace

void SnapshotCopy_SetTestEnvOverride(Env* env) { g_test_env_override = env; }

namespace {
Env* EffectiveEnv(Env* db_env) {
  return g_test_env_override != NULL ? g_test_env_override : db_env;
}
}  // namespace

Status CopySnapshot(DB* db, const Snapshot* snapshot,
                    const std::string& target_path,
                    const SnapshotCopyOptions& options) {
  if (db == NULL) {
    return Status::InvalidArgument("CopySnapshot: db is NULL");
  }
  DBImpl* impl = reinterpret_cast<DBImpl*>(db);

  // ---- 1. Validate inputs and read the snapshot sequence --------------
  SequenceNumber snapshot_seq = 0;
  Status s = impl->SnapshotCopy_ValidateSnapshot(snapshot, &snapshot_seq);
  if (!s.ok()) return s;

  std::string parent, base;
  SplitPath(target_path, &parent, &base);
  if (base.empty()) {
    return Status::InvalidArgument("CopySnapshot: invalid target path " +
                                   target_path);
  }
  Env* const env = EffectiveEnv(impl->SnapshotCopy_env());
  const std::string& source_dir = impl->SnapshotCopy_dbname();

  // Target must not pre-exist.  Re-checked after staging, before rename.
  if (env->FileExists(target_path)) {
    return Status::InvalidArgument(
        "CopySnapshot: target path already exists: " + target_path);
  }

  // ---- 2 + 3. Flush snapshot-era memtables and capture the version,
  // atomically under the DB mutex ---------------------------------------
  // A snapshot also covers entries still buffered in memtables.  The flush
  // and the file-set capture must be one critical section: holding mutex_
  // stops client writers from interleaving a snapshot-era entry between
  // the memtable switch and the version capture, while background
  // compaction (which releases the mutex during file IO) keeps running.
  std::vector<SnapshotCopyFile> captured;
  uint64_t next_file_number = 0;
  {
    MutexLock l(impl->SnapshotCopy_mutex());
    s = impl->SnapshotCopy_FlushForSnapshot(snapshot_seq);
    if (!s.ok()) return s;
    impl->SnapshotCopy_CaptureFiles(snapshot_seq, &captured,
                                    &next_file_number);
  }

  // Files required by a live snapshot cannot be unlinked by
  // DeleteObsoleteFiles() (VersionSet::AddLiveFiles walks every live
  // version), so every captured number stays on disk for the whole copy,
  // regardless of concurrent compactions.

  Options table_options;
  table_options.comparator =
      &impl->SnapshotCopy_internal_comparator();  // internal key order
  table_options.env = env;
  table_options.paranoid_checks = true;
  table_options.filter_policy = NULL;  // filters are optional metadata

  // ---- 4. Build everything in a unique staging directory ---------------
  std::string staging;
  bool staging_created = false;
  for (uint64_t suffix = 0; suffix < 64 && !staging_created; suffix++) {
    char buf[128];
    snprintf(buf, sizeof(buf), ".%s.snapcopy.%ld.%llu.tmp", base.c_str(),
             static_cast<long>(getpid()),
             static_cast<unsigned long long>(suffix));
    const std::string candidate = parent + "/" + buf;
    if (env->FileExists(candidate)) continue;
    s = env->CreateDir(candidate);
    if (s.ok()) {
      staging = candidate;
      staging_created = true;
    } else {
      return s;
    }
  }
  if (!staging_created) {
    return Status::IOError(
        "CopySnapshot: could not create staging directory under " + parent);
  }

  struct StagingGuard {
    Env* env;
    std::string path;
    bool armed;
    ~StagingGuard() {
      if (armed) RemoveAll(env, path);
    }
  } guard = {env, staging, true};

  std::vector<SnapshotCopyFile> linked;
  std::vector<RewrittenTable> rewritten;

  for (size_t i = 0; i < captured.size(); i++) {
    const SnapshotCopyFile& f = captured[i];

    // Exact per-entry classification: hard-link the table only when every
    // one of its entries is already visible to the snapshot.  This cannot
    // be inferred from the boundary keys.
    bool has_newer = false;
    s = TableHasNewerEntries(env, table_options, source_dir, f,
                             snapshot_seq, &has_newer);
    if (!s.ok()) return s;
    if (!has_newer) {
      // Entire table predates the snapshot: share its inode.
      s = HardLink(TableFileName(source_dir, f.number),
                   TableFileName(staging, f.number));
      if (!s.ok()) return s;
      linked.push_back(f);
      continue;
    }

    // The table straddles the snapshot: rewrite it keeping only entries
    // with sequence <= snapshot_seq.
    const uint64_t new_number = next_file_number++;
    RewrittenTable r;
    uint64_t kept = 0;
    s = RewriteSpanningTable(env, table_options, source_dir, staging, f,
                             snapshot_seq, new_number, &r, &kept);
    if (!s.ok()) return s;
    if (kept == 0) {
      // Every entry was newer than the snapshot: this file contributes
      // nothing.  Its number was never written; shrink the counter back.
      next_file_number--;
      continue;
    }
    r.level = f.level;  // preserve the original level
    rewritten.push_back(r);
  }

  if (options.sync) {
    s = SyncDirectory(staging);
    if (!s.ok()) return s;
  }

  // ---- 5. MANIFEST + CURRENT describing exactly the snapshot view ------
  const uint64_t manifest_number = next_file_number++;
  s = WriteManifestAndCurrent(env, staging, options, linked, rewritten,
                              snapshot_seq, next_file_number,
                              manifest_number);
  if (!s.ok()) return s;

  // ---- 6. Re-check target absence, then publish atomically ------------
  if (env->FileExists(target_path)) {
    return Status::InvalidArgument(
        "CopySnapshot: target path already exists: " + target_path);
  }
  if (g_test_env_override != NULL) {
    // Test build: route through the Env abstraction so an injected
    // RenameFile fault can be exercised.  Tests are single-threaded with
    // respect to the target, so the existence check above is race-free.
    s = env->RenameFile(staging, target_path);
  } else if (renameat2(AT_FDCWD, staging.c_str(), AT_FDCWD,
                       target_path.c_str(), RENAME_NOREPLACE) != 0) {
    // Production: atomic, non-replacing publish.  renameat2(RENAME_NOREPLACE)
    // fails with EEXIST if the target appeared after the check above,
    // closing the TOCTOU window and guaranteeing an existing target is
    // never overwritten (a plain rename(2) would silently replace an empty
    // directory).  Fall back to rename(2) on kernels without renameat2; the
    // explicit existence checks still protect every practical caller.
    int e = errno;
    if (e == ENOSYS) {
      s = env->RenameFile(staging, target_path);
    } else {
      s = Status::IOError("rename " + staging + " -> " + target_path,
                          strerror(e));
    }
  } else {
    s = Status::OK();
  }
  if (!s.ok()) return s;
  guard.armed = false;  // Staging directory became the target.
  if (options.sync) {
    s = SyncDirectory(parent);
  }
  return s;
}

}  // namespace leveldb
