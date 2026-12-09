// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#ifndef STORAGE_LEVELDB_DB_DB_IMPL_H_
#define STORAGE_LEVELDB_DB_DB_IMPL_H_

#include <deque>
#include <set>
#include "db/dbformat.h"
#include "db/log_writer.h"
#include "db/snapshot.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "port/port.h"
#include "port/thread_annotations.h"
#include "snapshot_copy/snapshot_copy_internal.h"
#include "stream_ingest/stream_ingest_internal.h"

namespace leveldb {

class MemTable;
class TableCache;
class Version;
class VersionEdit;
class VersionSet;
class RangeDelAggregator;

class DBImpl : public DB {
 public:
  DBImpl(const Options& options, const std::string& dbname);
  virtual ~DBImpl();

  // Implementations of the DB interface
  virtual Status Put(const WriteOptions&, const Slice& key, const Slice& value);
  virtual Status Delete(const WriteOptions&, const Slice& key);
  virtual Status DeleteRange(const WriteOptions& options,
                              const Slice& begin, const Slice& end);
  virtual Status Write(const WriteOptions& options, WriteBatch* updates);
  virtual Status Get(const ReadOptions& options,
                     const Slice& key,
                     std::string* value);
  virtual Iterator* NewIterator(const ReadOptions&);
  virtual const Snapshot* GetSnapshot();
  virtual void ReleaseSnapshot(const Snapshot* snapshot);
  virtual bool GetProperty(const Slice& property, std::string* value);
  virtual void GetApproximateSizes(const Range* range, int n, uint64_t* sizes);
  virtual void CompactRange(const Slice* begin, const Slice* end);

  // Extra methods (for testing) that are not in the public DB interface

  // Compact any files in the named level that overlap [*begin,*end]
  void TEST_CompactRange(int level, const Slice* begin, const Slice* end);

  // Force current memtable contents to be compacted.
  Status TEST_CompactMemTable();

  // Return an internal iterator over the current state of the database.
  // The keys of this iterator are internal keys (see format.h).
  // The returned iterator should be deleted when no longer needed.
  Iterator* TEST_NewInternalIterator();

  // Return the maximum overlapping data (in bytes) at next level for any
  // file at a level >= 1.
  int64_t TEST_MaxNextLevelOverlappingBytes();

  // Record a sample of bytes read at the specified internal key.
  // Samples are taken approximately once every config::kReadBytesPeriod
  // bytes.
  void RecordReadSample(Slice key);

  // --- Snapshot copy support (implemented in
  //     snapshot_copy/snapshot_copy.cc together with the public
  //     CopySnapshot() API) ---

  // Validates that "snap" is a live snapshot of this DB and returns its
  // sequence number.  Also verifies the DB uses the bytewise comparator,
  // since the copied MANIFEST records a comparator name that must match on
  // reopen.
  Status SnapshotCopy_ValidateSnapshot(const Snapshot* snap,
                                       SequenceNumber* snapshot_seq);

  // REQUIRES: mutex_ held.  Copies the current version's file set into
  // *out (metadata copied by value) and sets *next_file_number to one more
  // than the largest file number in use.  Newer-than-snapshot filtering is
  // done later by an exact per-entry scan, not here.
  void SnapshotCopy_CaptureFiles(SequenceNumber snapshot_seq,
                                 std::vector<SnapshotCopyFile>* out,
                                 uint64_t* next_file_number);

  // Atomically forces every memtable whose contents may include entries at
  // or below "snapshot_seq" into SST files, then waits for the resulting
  // background flush(es) to finish, all while holding mutex_.  On return no
  // entry with sequence <= snapshot_seq remains in mem_/imm_, so the
  // on-disk version fully represents the snapshot.  Concurrent writers
  // block on mutex_ only for the short memtable switch; their later writes
  // land in a fresh memtable/WAL and are excluded from the captured view.
  Status SnapshotCopy_FlushForSnapshot(SequenceNumber snapshot_seq);

  // Accessors used by snapshot_copy.cc (kept out of the public DB API).
  Env* SnapshotCopy_env() const { return env_; }
  const std::string& SnapshotCopy_dbname() const { return dbname_; }
  port::Mutex* SnapshotCopy_mutex() const {
    return const_cast<port::Mutex*>(&mutex_);
  }
  const InternalKeyComparator& SnapshotCopy_internal_comparator() const {
    return internal_comparator_;
  }

  // --- Stream ingest support (implemented in
  //     stream_ingest/stream_ingest.cc together with the public
  //     StreamIngest() API) ---

  // Accessors used by stream_ingest.cc.
  Env* Ingest_env() const { return env_; }
  const std::string& Ingest_dbname() const { return dbname_; }
  const Options& Ingest_options() const { return options_; }
  const InternalKeyComparator& Ingest_internal_comparator() const {
    return internal_comparator_;
  }
  TableCache* Ingest_table_cache() const { return table_cache_; }
  VersionSet* Ingest_version_set() const { return versions_; }

  // Allocate final file numbers for the staged SSTs and remember them as
  // pending outputs so obsolete-file sweeps cannot remove them while the
  // renames are in flight.  REQUIRES: mutex_ held.
  void IngestReserveFileNumbers(std::vector<IngestFile>* files)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  // Force the active and immutable memtables (every write committed before
  // the ingest) into SST files and wait for the flushes to finish, all under
  // mutex_.  Called before allocating ingest file numbers so that the
  // ingested tables are the highest-numbered level-0 files.  L0 point
  // lookups assume a higher file number means newer data; without this
  // flush, a memtable flushed after the number allocation could out-number
  // an ingested table and wrongly shadow it even though its entries carry
  // smaller sequence numbers.  REQUIRES: mutex_ held.
  Status IngestFlushPendingWrites() EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  // Block until every background compaction/flush scheduled or running at
  // entry has finished.  Called before allocating ingest file numbers so no
  // compaction can act on a pre-ingest Version and race the ingested tables'
  // file numbers or the obsolete-file sweeps.  REQUIRES: mutex_ held; the
  // condition wait releases it while the background thread works.
  void IngestWaitForBackgroundIdle() EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  // Atomically commit the staged files: every file in "files" (already
  // renamed to its final .ldb name and fsynced) is added to level 0 in one
  // VersionEdit, tagged with a single freshly allocated commit sequence
  // number.  On failure the database state is unchanged; the caller removes
  // the physical files.  REQUIRES: mutex_ held on entry.
  Status IngestCommitFiles(const std::vector<IngestFile>& files)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  // Forget the reservations made by IngestReserveFileNumbers().  REQUIRES:
  // mutex_ held.
  void IngestReleaseFileNumbers(const std::vector<IngestFile>& files)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

 private:
  friend class DB;
  struct CompactionState;
  struct Writer;

  Iterator* NewInternalIterator(const ReadOptions&,
                                SequenceNumber* latest_snapshot,
                                uint32_t* seed);

  // Build a RangeDelAggregator containing all range tombstones visible at
  // `snapshot` from the active/immutable memtables and the current version.
  // The returned object is owned by the caller.
  RangeDelAggregator* NewRangeDelAggregator(const ReadOptions& options,
                                            SequenceNumber snapshot);

  Status NewDB();

  // Recover the descriptor from persistent storage.  May do a significant
  // amount of work to recover recently logged updates.  Any changes to
  // be made to the descriptor are added to *edit.
  Status Recover(VersionEdit* edit, bool* save_manifest)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  void MaybeIgnoreError(Status* s) const;

  // Delete any unneeded files and stale in-memory entries.
  void DeleteObsoleteFiles();

  // Compact the in-memory write buffer to disk.  Switches to a new
  // log-file/memtable and writes a new descriptor iff successful.
  // Errors are recorded in bg_error_.
  void CompactMemTable() EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  Status RecoverLogFile(uint64_t log_number, bool last_log, bool* save_manifest,
                        VersionEdit* edit, SequenceNumber* max_sequence)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  Status WriteLevel0Table(MemTable* mem, VersionEdit* edit, Version* base)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  Status MakeRoomForWrite(bool force /* compact even if there is room? */)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  WriteBatch* BuildBatchGroup(Writer** last_writer);

  void RecordBackgroundError(const Status& s);

  void MaybeScheduleCompaction() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  static void BGWork(void* db);
  void BackgroundCall();
  void  BackgroundCompaction() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void CleanupCompaction(CompactionState* compact)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  Status DoCompactionWork(CompactionState* compact)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  Status OpenCompactionOutputFile(CompactionState* compact);
  Status FinishCompactionOutputFile(CompactionState* compact, Iterator* input);
  Status InstallCompactionResults(CompactionState* compact)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  // Constant after construction
  Env* const env_;
  const InternalKeyComparator internal_comparator_;
  const InternalFilterPolicy internal_filter_policy_;
  const Options options_;  // options_.comparator == &internal_comparator_
  bool owns_info_log_;
  bool owns_cache_;
  const std::string dbname_;

  // table_cache_ provides its own synchronization
  TableCache* table_cache_;

  // Lock over the persistent DB state.  Non-NULL iff successfully acquired.
  FileLock* db_lock_;

  // State below is protected by mutex_
  port::Mutex mutex_;
  port::AtomicPointer shutting_down_;
  port::CondVar bg_cv_;          // Signalled when background work finishes
  MemTable* mem_;
  MemTable* imm_;                // Memtable being compacted
  port::AtomicPointer has_imm_;  // So bg thread can detect non-NULL imm_
  WritableFile* logfile_;
  uint64_t logfile_number_;
  log::Writer* log_;
  uint32_t seed_;                // For sampling.

  // Queue of writers.
  std::deque<Writer*> writers_;
  WriteBatch* tmp_batch_;

  SnapshotList snapshots_;

  // Set of table files to protect from deletion because they are
  // part of ongoing compactions.
  std::set<uint64_t> pending_outputs_;

  // Has a background compaction been scheduled or is running?
  bool bg_compaction_scheduled_;

  // Information for a manual compaction
  struct ManualCompaction {
    int level;
    bool done;
    const InternalKey* begin;   // NULL means beginning of key range
    const InternalKey* end;     // NULL means end of key range
    InternalKey tmp_storage;    // Used to keep track of compaction progress
  };
  ManualCompaction* manual_compaction_;

  VersionSet* versions_;

  // Have we encountered a background error in paranoid mode?
  Status bg_error_;

  // Per level compaction stats.  stats_[level] stores the stats for
  // compactions that produced data for the specified "level".
  struct CompactionStats {
    int64_t micros;
    int64_t bytes_read;
    int64_t bytes_written;

    CompactionStats() : micros(0), bytes_read(0), bytes_written(0) { }

    void Add(const CompactionStats& c) {
      this->micros += c.micros;
      this->bytes_read += c.bytes_read;
      this->bytes_written += c.bytes_written;
    }
  };
  CompactionStats stats_[config::kNumLevels];

  // No copying allowed
  DBImpl(const DBImpl&);
  void operator=(const DBImpl&);

  const Comparator* user_comparator() const {
    return internal_comparator_.user_comparator();
  }
};

// Sanitize db options.  The caller should delete result.info_log if
// it is not equal to src.info_log.
extern Options SanitizeOptions(const std::string& db,
                               const InternalKeyComparator* icmp,
                               const InternalFilterPolicy* ipolicy,
                               const Options& src);

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_DB_IMPL_H_
