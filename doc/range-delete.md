# Native Range Deletion (`DeleteRange`)

This branch adds a native, O(1)-in-the-number-of-covered-keys range deletion
operation to LevelDB.  It is designed for device-collection workloads where
time-ordered sample data is keyed by device id and timestamp and entire
continuous key intervals are retired at once (device decommissioning, data
retention).  Enumerating and deleting every key would make WAL write volume
grow with the number of historical records; a single range tombstone record
is written instead.

The feature supports the **default byte-wise comparator** and arbitrary
binary keys (keys may contain `'\0'` and bytes `>= 0x80`).

## API

### As part of a write batch (recommended)

`WriteBatch::DeleteRange(begin, end)` records one range deletion for the
half-open interval **`[begin, end)`** — `begin` is included, `end` is
excluded:

```cpp
#include "leveldb/db.h"
#include "leveldb/write_batch.h"

leveldb::WriteBatch batch;
batch.Put("device-001:2024-01-01T00:00:00", sample_value);
batch.DeleteRange("device-001:2024-01-01", "device-001:2024-02-01");
batch.Delete("device-002:stale-key");
leveldb::Status s = db->Write(leveldb::WriteOptions(), &batch);
if (!s.ok()) { /* the whole batch was rejected; nothing was applied */ }
```

Range deletions are ordinary batch records.  Multiple range deletions,
`Put`s and `Delete`s may be mixed in one batch and are applied **in batch
order**, exactly like the existing operations.  Because every batch operation
receives its own increasing sequence number, a write placed *after* a
`DeleteRange` for the same key wins, while a write placed before it is hidden.

### Convenience one-shot call

`DB::DeleteRange` is a thin wrapper that builds a one-record batch and calls
`DB::Write`:

```cpp
leveldb::WriteOptions wo;
wo.sync = true;                 // same durability promise as Put/Delete
leveldb::Status s = db->DeleteRange(wo, begin, end);
```

### C API

```c
leveldb_writebatch_t* wb = leveldb_writebatch_create();
leveldb_writebatch_put(wb, "k1", 2, "v", 1, ...);
leveldb_writebatch_delete_range(wb, "begin", 5, "end", 3);
leveldb_write(wb->db, wopts, wb, &err);   /* err == NULL on success */
leveldb_writebatch_destroy(wb);

/* or directly: */
leveldb_delete_range(db, wopts, "begin", 5, "end", 3, &err);
```

## Semantics and guarantees

* **Interval shape:** `[begin, end)` under the database comparator
  (byte-wise lexicographic order for the default comparator).
* **Validation / atomic rejection:** `begin` must compare strictly less
  than `end`.  The check runs inside `DB::Write` before the batch is written
  to the WAL or applied to the memtable.  If any `DeleteRange` record in the
  submitted batch has `begin >= end` (including `begin == end`), `Write`
  returns `Status::InvalidArgument` and **the entire batch has no effect** —
  no Put/Delete/RangeDelete in that batch is partially applied.
* **Effect:** every existing key in the interval disappears from current
  reads; keys outside the interval are untouched.  The interval may cover
  keys that do not currently exist, and keys created later inside the
  interval are stored and read normally (they have a newer sequence number).
* **Atomic visibility:** a successful `Write` commits the whole batch
  (including all its range records) as one WAL record and applies it to the
  memtable before returning; readers see the batch entirely or not at all.
* **Snapshots:** a snapshot keeps the exact view at its sequence number.
  Range tombstones newer than the snapshot are invisible to it, so a
  snapshot taken before a range delete still reads all original keys even
  after the delete and after compactions.  Releasing snapshots lets
  compaction reclaim the obsolete records.
* **Consistent reads:** point `Get`, forward/reverse iterators and `Seek`
  all apply the same range-tombstone rule, so they never disagree.
* **Concurrency:** multiple writers, snapshot readers and background
  compactions run concurrently using the existing DB locking; the feature
  adds no new locking protocol for applications.
* **Persistence / crash:** range deletion records use the same WAL path,
  checksums, framing and `sync` semantics as Put/Delete.  A successfully
  returned synchronous commit is fsynced and survives process kill and
  restart.  A torn/incomplete tail record is ignored by the log reader, so an
  unfinished batch has no effect; complete batches replay atomically.  Range
  tombstones are carried into SST files and through compaction, so deleted
  data cannot reappear after WAL rotation, restart or repeated compactions.
* **Compatibility:** databases created and used without range deletion open
  and work exactly as before; the original Put/Delete/WriteBatch APIs are
  unchanged (the new `WriteBatch::Handler::RangeDelete` callback has a
  default no-op implementation, so existing `Handler` subclasses keep
  compiling).

## WAL budget for large intervals

A range deletion is encoded as a single record whose size is `12-byte batch
header + 1 tag + length-prefixed begin + length-prefixed end` plus the
7-byte log record header.  Its cost is independent of the number of keys
covered.

The repeatable load test `RangeDeleteTestBase.WalBudget100k`
(`db/range_delete_test.cc`) generates, at runtime:

* 100,000 contiguous 64-byte keys (`device-` + zero-padded index) with
  256-byte values each, persisted into SST files and fully compacted;
* a snapshot taken before the delete (it must still observe all 100,000
  keys/values);
* one **synchronous** `DeleteRange(LoadKey(0), LoadKey(100000))` while a
  counting `Env` wrapper totals every byte appended to `*.log` files during
  the call (record headers, payload and block-padding included).

Measured result on the reference environment (Linux x86_64, g++ 12):

```
[WalBudget100k] sync DeleteRange over 100000 x 64B keys charged 150 WAL bytes in ~3.4 ms (limit 1048576)
```

The budget is **1 MiB (1,048,576 bytes)**; the measured charge is
**150 bytes** (143-byte batch payload + 7-byte physical record header).
After the commit the current scan of the interval is empty and every
boundary point lookup is `NotFound`; the pre-delete snapshot still reads all
100,000 keys with their 256-byte values.  After releasing the snapshot and
running compaction plus a reopen, the interval stays empty and keys outside
the interval survive.

## Running the tests

Build and run just the new suite:

```bash
make out-static/range_delete_test
./out-static/range_delete_test                 # all tests
LEVELDB_TESTS=WalBudget100k ./out-static/range_delete_test
LEVELDB_TESTS=Snapshot ./out-static/range_delete_test
```

Run the whole repository test suite (the new test is registered in the
`TESTS` list and therefore part of `make check`):

```bash
make check
```

> In this sandbox `/usr/local/bin/cc` is a non-interactive harness shim; if
> the C test build fails with “Extra arguments are not allowed”, invoke
> `make check CC=/usr/bin/gcc`.  The C++ library and tests build with
> `CXX=g++` normally.

The suite covers: batch encoding/`Handler` iteration; basic `[begin,end)`
semantics for Get/forward/reverse/Seek; whole-batch rejection of reversed
and empty intervals; in-batch ordering with overlapping ranges; binary keys
(`\0`, `0xff`); snapshot isolation across compaction; a range spanning six
separate SST files over three compaction rounds plus reopen; WAL replay and
reopen cycles; point/iterator/Seek value consistency; concurrent writers +
readers + compaction with a held snapshot; the C++ convenience and C APIs;
a `fork()` crash-exit scenario plus a forged torn WAL tail; and the 100k-key
WAL-budget load test.

## Implementation sketch

* **On-wire / batch tag:** `ValueType::kTypeRangeDeletion = 0x3` (the values
  `0x0` deletion and `0x1` value are unchanged on disk).  A batch record is
  `tag(3) | varstring(begin) | varstring(end)`.
* **Internal representation:** a range tombstone is an ordinary internal
  entry whose user key is `begin` and whose value is the raw `end` key, with
  sequence/type suffix `(seq << 8) | 3`.  It therefore flows through the
  skip-list memtable, the WAL replay path, `BuildTable`/SST blocks, the
  merging iterator and the MANIFEST/version machinery without new file
  formats.
* **Read path:** each `Get`/iterator builds a per-read
  `RangeDelAggregator` (`db/range_del.{h,cc}`) from the active and immutable
  memtables and from the range-tombstone entries of every SST in the current
  `Version` (the list is lazily scanned once per immutable `Version` and
  cached).  A point entry `(key, seq)` is hidden when a covering tombstone
  has a **larger sequence**; this is exactly the MVCC ordering needed for
  batch order and for later writes.  `DBIter` applies the rule in both
  forward and reverse scans and ignores tombstone entries themselves.
  `DBImpl::Get` additionally captures the resolved point sequence so a found
  value can be overridden to `NotFound` by a newer covering tombstone.
* **Compaction:** the compaction merge collects tombstones from its inputs.
  A point entry is dropped due to a range tombstone only when the tombstone
  is newer than the entry **and** its sequence is at or below
  `smallest_snapshot` (the oldest live snapshot sequence, or the last
  sequence with no snapshots) — this preserves every version an old snapshot
  might need.  Tombstone entries are always emitted to the output (they are
  the durable mask for lower levels and future compactions); rule (A) never
  drops a tombstone merely because a newer point write targets its `begin`
  key, since that point write only supersedes the tombstone at the single
  begin key, not over the whole interval.  After old snapshots are released,
  ordinary compaction drops the covered records; the tombstone remains tiny.
* **Crash safety:** no new persistence mechanism is introduced; the
  range record rides the existing atomic batch WAL record and the existing
  recovery/torn-tail handling.
