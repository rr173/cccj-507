// Copyright (c) 2024 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/range_del.h"

#include "db/dbformat.h"
#include "db/memtable.h"
#include "db/version_set.h"
#include "leveldb/comparator.h"
#include "leveldb/iterator.h"

namespace leveldb {

bool RangeTombstone::Covers(const Comparator* cmp, const Slice& key) const {
  return cmp->Compare(key, Slice(start)) >= 0 &&
         cmp->Compare(key, Slice(end)) < 0;
}

RangeDelAggregator::RangeDelAggregator(const Comparator* user_comparator,
                                       SequenceNumber snapshot)
    : cmp_(user_comparator), snapshot_(snapshot) {
}

void RangeDelAggregator::Add(const Slice& begin, const Slice& end,
                             SequenceNumber seq) {
  if (seq <= snapshot_ && cmp_->Compare(begin, end) < 0) {
    tombstones_.emplace_back(begin, end, seq);
  }
}

void RangeDelAggregator::Add(const RangeTombstone& t) {
  if (t.seq <= snapshot_ && cmp_->Compare(Slice(t.start), Slice(t.end)) < 0) {
    tombstones_.push_back(t);
  }
}

void RangeDelAggregator::AddMemTable(MemTable* mem) {
  if (mem == NULL) {
    return;
  }
  Iterator* it = mem->NewIterator();
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    ParsedInternalKey ikey;
    if (ParseInternalKey(it->key(), &ikey) &&
        ikey.type == kTypeRangeDeletion) {
      // For a range deletion entry the iterator value is the raw end key.
      Add(ikey.user_key, it->value(), ikey.sequence);
    }
  }
  delete it;
}

void RangeDelAggregator::AddVersion(Version* version,
                                    const ReadOptions& options) {
  if (version == NULL) {
    return;
  }
  const std::vector<RangeTombstone>& rts =
      version->GetRangeTombstones(options);
  for (size_t i = 0; i < rts.size(); ++i) {
    Add(rts[i]);
  }
}

bool RangeDelAggregator::HiddenByNewerRangeDelete(
    const Slice& key, SequenceNumber point_seq) const {
  // All collected tombstones are already <= the read snapshot.
  for (size_t i = 0; i < tombstones_.size(); ++i) {
    const RangeTombstone& rt = tombstones_[i];
    if (rt.seq > point_seq && rt.Covers(cmp_, key)) {
      return true;
    }
  }
  return false;
}

bool RangeDelAggregator::DropPointForRangeDelete(
    const Slice& key, SequenceNumber point_seq,
    SequenceNumber snapshot_horizon) const {
  // The masking tombstone must be visible to the oldest live snapshot
  // (rt.seq <= snapshot_horizon) so that dropping the point entry cannot
  // change any live snapshot's view.  It must also be newer than the point
  // entry itself.
  for (size_t i = 0; i < tombstones_.size(); ++i) {
    const RangeTombstone& rt = tombstones_[i];
    if (rt.seq <= snapshot_horizon && rt.seq > point_seq &&
        rt.Covers(cmp_, key)) {
      return true;
    }
  }
  return false;
}

}  // namespace leveldb
