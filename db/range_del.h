// Copyright (c) 2024 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
//
// Native range deletion support.
//
// A range deletion is represented inside the database exactly like an
// ordinary internal entry:
//
//   internal key:  <begin user key><seq:56><type=kTypeRangeDeletion:8>
//   value:         <end user key>          (raw bytes, NOT length prefixed)
//
// i.e. the entry's user key is the inclusive left endpoint `begin` and the
// entry value is the exclusive right endpoint `end`.  The encoding is carried
// through the write batch tag kTypeRangeDeletion, the WAL, the memtable and
// SST files unchanged, so range tombstones survive log rotation, process
// restart and compaction.
//
// RangeDelAggregator collects the range tombstones visible to one read at a
// fixed snapshot sequence and answers whether a particular point entry is
// masked by a newer range deletion.  The sequence comparison is what makes
// the operation ordered correctly inside a batch (a Put that follows a
// DeleteRange in the same batch has a larger sequence and remains visible).

#ifndef STORAGE_LEVELDB_DB_RANGE_DEL_H_
#define STORAGE_LEVELDB_DB_RANGE_DEL_H_

#include <stdint.h>
#include <string>
#include <vector>
#include "db/dbformat.h"
#include "leveldb/slice.h"

namespace leveldb {

class Comparator;
class MemTable;
class Version;
struct ReadOptions;

// One range tombstone.  All strings own their bytes so that an aggregator
// can outlive the iterators/sources it was collected from.
struct RangeTombstone {
  std::string start;  // inclusive left endpoint
  std::string end;    // exclusive right endpoint
  SequenceNumber seq;

  RangeTombstone() : seq(0) {}
  RangeTombstone(const Slice& s, const Slice& e, SequenceNumber sequence)
      : start(s.data(), s.size()),
        end(e.data(), e.size()),
        seq(sequence) {}

  // Returns true iff user key `key` lies in [start, end) under the
  // comparator used by the database.
  bool Covers(const Comparator* cmp, const Slice& key) const;
};

// Collects range tombstones for a single read.  Not thread-safe: create one
// per Get/NewIterator call.
class RangeDelAggregator {
 public:
  // `snapshot` is the read sequence: only tombstones with seq <= snapshot
  // are considered visible.  Pass kMaxSequenceNumber to collect every
  // tombstone (used by compaction, which applies its own snapshot horizon).
  RangeDelAggregator(const Comparator* user_comparator,
                     SequenceNumber snapshot);

  // Add a tombstone directly.  Tombstones newer than the read snapshot are
  // ignored.
  void Add(const Slice& begin, const Slice& end, SequenceNumber seq);
  void Add(const RangeTombstone& tombstone);

  // Scan every entry of `mem` (active or immutable memtable) and collect
  // its range deletion entries.
  void AddMemTable(MemTable* mem);

  // Collect the range deletion entries stored in all SST files of `version`
  // (the Version caches the parsed list).
  void AddVersion(Version* version, const ReadOptions& options);

  // Read-path predicate.  `point_seq` is the sequence of the newest point
  // operation (Put/Delete) resolved for `key`.  Returns true iff a visible
  // range tombstone covering `key` is newer than that point operation, in
  // which case the point entry must not be yielded.
  bool HiddenByNewerRangeDelete(const Slice& key,
                                SequenceNumber point_seq) const;

  // Compaction predicate.  `snapshot_horizon` is
  // CompactionState::smallest_snapshot (the oldest live snapshot sequence,
  // or the last sequence when no snapshot exists).  A point entry at
  // `point_seq` may be dropped because of a range tombstone only when the
  // tombstone is itself visible to the oldest snapshot (rt_seq <= horizon)
  // and is newer than the point entry.  This keeps old versions needed by
  // older snapshots intact.
  bool DropPointForRangeDelete(const Slice& key,
                                SequenceNumber point_seq,
                                SequenceNumber snapshot_horizon) const;

  bool empty() const { return tombstones_.empty(); }
  size_t size() const { return tombstones_.size(); }
  const std::vector<RangeTombstone>& tombstones() const {
    return tombstones_;
  }

 private:
  const Comparator* cmp_;
  SequenceNumber snapshot_;
  std::vector<RangeTombstone> tombstones_;
};

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_RANGE_DEL_H_
