// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
//
// WriteBatch holds a collection of updates to apply atomically to a DB.
//
// The updates are applied in the order in which they are added
// to the WriteBatch.  For example, the value of "key" will be "v3"
// after the following batch is written:
//
//    batch.Put("key", "v1");
//    batch.Delete("key");
//    batch.Put("key", "v2");
//    batch.Put("key", "v3");
//
// Multiple threads can invoke const methods on a WriteBatch without
// external synchronization, but if any of the threads may call a
// non-const method, all threads accessing the same WriteBatch must use
// external synchronization.

#ifndef STORAGE_LEVELDB_INCLUDE_WRITE_BATCH_H_
#define STORAGE_LEVELDB_INCLUDE_WRITE_BATCH_H_

#include <string>
#include "leveldb/status.h"

namespace leveldb {

class Slice;

class WriteBatch {
 public:
  WriteBatch();
  ~WriteBatch();

  // Store the mapping "key->value" in the database.
  void Put(const Slice& key, const Slice& value);

  // If the database contains a mapping for "key", erase it.  Else do nothing.
  void Delete(const Slice& key);

  // Remove every key in the half-open interval [begin, end) (ordered with
  // the database comparator; for the default comparator this is ordinary
  // byte-wise lexicographic order, so arbitrary binary keys are supported).
  //
  // The operation is buffered in the batch like Put/Delete and becomes
  // effective only when the batch is submitted with DB::Write.  It is encoded
  // as a single compact range-tombstone record (O(1) in the number of keys
  // covered), so its WAL footprint does not grow with the interval size.
  //
  // begin must compare strictly less than end.  The check is performed when
  // the batch is written: if the interval is empty or reversed, DB::Write
  // returns a non-OK status and the whole batch is rejected without any
  // partial effect.
  //
  // Range deletions participate in batch ordering: operations added after
  // a DeleteRange and covering the same keys (e.g. a later Put) win.
  void DeleteRange(const Slice& begin, const Slice& end);

  // Clear all updates buffered in this batch.
  void Clear();

  // Support for iterating over the contents of a batch.
  class Handler {
   public:
    virtual ~Handler();
    virtual void Put(const Slice& key, const Slice& value) = 0;
    virtual void Delete(const Slice& key) = 0;

    // Called for each DeleteRange record.  The default implementation is a
    // no-op so that existing Handler subclasses keep compiling.
    virtual void RangeDelete(const Slice& begin, const Slice& end);
  };
  Status Iterate(Handler* handler) const;

 private:
  friend class WriteBatchInternal;

  std::string rep_;  // See comment in write_batch.cc for the format of rep_

  // Intentionally copyable
};

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_INCLUDE_WRITE_BATCH_H_
