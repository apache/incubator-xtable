<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# RFC-6: Row-level deletes from Iceberg sources

## Proposers

- @JeonDaehong

## Approvers

- Anyone from the XTable community can approve or add feedback.

## Status

GH Feature Request: https://github.com/apache/incubator-xtable/issues/1026

Related: #339, #341, #346, #347, #640

Discussion thread: https://lists.apache.org/thread/xnt1njc2qd0q0cyfftrkb6879sfjt5ms

Status: Proposed.

## Abstract

An Iceberg source with merge-on-read deletes is synced as if every row were still live, so the
targets return rows that the source has deleted (#1026). #1027 turns that into a failed sync. This
RFC proposes to carry the deletes to the Delta target instead, in phases. The first phase covers
Iceberg v3 deletion vectors, whose blob a Delta table can read as is, either copied byte for byte
into the target or referenced in place.

## Background

### What happens today

Measured on main at 0c8a9f6 with Spark 3.4.2, Iceberg 1.9.2 and Delta 2.4.0. Each table starts
with 100 rows.

| Change in the Iceberg source | Iceberg | Delta | Hudi |
|---|---|---|---|
| copy-on-write `DELETE` of 10 rows | 90 | 90 | 90 |
| v2 merge-on-read `DELETE` of 10 rows (position delete file) | 90 | 100 | 100 |
| v2 merge-on-read `UPDATE` of 5 rows | 100 | 105 | 105 |
| equality delete of 5 ids | 95 | 100 | 100 |
| v3 merge-on-read `DELETE` of 10 rows (deletion vector) | 90 | 100 | 100 |

Full and incremental sync give the same numbers. `IcebergConversionSource` reads
`FileScanTask.file()` and `Snapshot.addedDataFiles/removedDataFiles` and never looks at the delete
files.

### How the two formats store a deletion vector

- Iceberg v3 keeps one deletion vector per data file as a `deletion-vector-v1` blob in a Puffin
  file. The manifest entry of the delete file carries `referenced_data_file`, `content_offset`,
  `content_size_in_bytes` and `record_count`.
- Delta keeps a `deletionVector` descriptor on the `add` action: `storageType`, `pathOrInlineDv`,
  `offset`, `sizeInBytes`, `cardinality`. With `storageType` `p` the path is absolute.

The blob that Iceberg writes has the layout a Delta reader expects at that offset: a 4-byte
length, the magic number and bitmap, then a 4-byte CRC. So a Delta `add` action can point at the
Iceberg blob directly:

| Delta descriptor | Value from the Iceberg delete file |
|---|---|
| `storageType` | `p` |
| `pathOrInlineDv` | `location` of the Puffin file |
| `offset` | `content_offset` |
| `sizeInBytes` | `content_size_in_bytes - 8` |
| `cardinality` | `record_count` |

### Experiment

I synced a v3 table with a deletion vector to Delta with XTable, enabled the `deletionVectors`
table feature on the target, and added one commit by hand that removes and re-adds the data file
with the descriptor above. Nothing was copied.

| Step | Iceberg | Delta, read by Delta Spark 2.4.0 | Delta, read by Delta Kernel 4.0.0 |
|---|---|---|---|
| after the hand-written commit | 90 | 90 | 90 |
| Iceberg `INSERT` of 10 rows, then a normal XTable sync | 100 | 100 | 100 |

The result is the same when the Delta target was written by `DeltaConversionTarget` and by
`DeltaKernelConversionTarget`, and both keep syncing incrementally on a table that has the
feature enabled.

### What breaks, and when

The Delta table now depends on a file that the Iceberg table owns. I measured when that matters,
on the same table:

| Step in the Iceberg source | Delta target, not synced again yet |
|---|---|
| second `DELETE` on the same data file (Iceberg writes a new merged DV, the old one leaves the snapshot) | still readable, returns the old 100 rows |
| `expire_snapshots` after that (the old Puffin file is deleted, the data file stays) | fails: `FileNotFoundException` on the Puffin file, in Delta Spark and in Kernel |
| re-pointing the `add` action at the new DV | readable again, 90 rows |
| `rewrite_data_files` (compaction) | still readable, 90 rows |
| `expire_snapshots` after that (the old data files are deleted) | fails: `FileNotFoundException` on the data file |
| normal XTable sync | readable again, 90 rows |

The last three rows are what happens today with any source file that is expired before the next
sync. The second row is new: a target that is behind by a delete and an expiry cannot be read at
all, where today it would return stale rows. The window is the same as for data files, between
the source expiring a file and the next sync, but it now also opens for tables that only delete.

Copying the vector into the target, the default below, removes the second row. Data files still
depend on the source's retention as they do today.

## Scope

In scope: Iceberg source to Delta target, for v3 deletion vectors (phase 1 and 2) and v2 position
delete files (phase 3), in snapshot and incremental sync.

Phase 1 targets Spark merge-on-read `DELETE`, `UPDATE` and `MERGE` on format-version 3 tables,
which is where Iceberg writes deletion vectors. Spark merge-on-read on v2 writes position delete
files (phase 3). Flink upserts and other CDC writers use equality deletes and stay unsupported.

Out of scope, and still rejected by the check from #1027:

- Equality deletes. Turning them into positions means reading the data files.
- Hudi targets.
- Delta to Iceberg, which RFC-2 and #661 cover.
- Cleanup of files that XTable writes into the target (#655). Phase 1 and 2 write none.

## Implementation

### Internal representation

Main has `InternalFile` and `InternalDataFile` only. RFC-2 proposed `InternalDeletionVector` as a
separate `InternalFile` that travels in `InternalFilesDiff` next to the data files (#661, not
merged).

I propose to attach the delete to the data file instead: an optional field on `InternalDataFile`
that holds the physical path, offset, size and cardinality of the vector, plus a supplier for the
positions for targets that have to rewrite it. Reasons:

- It is how both the Iceberg scan (`FileScanTask.deletes()`) and the Delta log (`add.deletionVector`)
  present it, so neither side has to join two lists.
- Snapshot sync compares files by path: both Delta targets call `FilesDiff.findNewAndRemovedFiles`
  from `applySnapshot` (`DeltaDataFileUpdatesExtractor`, `DeltaKernelDataFileUpdatesExtractor`),
  and the Iceberg target does the same in `IcebergDataFileUpdatesSync`. A data file whose vector
  changed has the same path, so the comparison has to include the vector either way, and that is
  simpler when it is a field of the file.
- Targets that do not understand the field can detect it on the file they are about to add and
  fail, per target.

The RFC-2 shape remains possible for Delta to Iceberg, where the target writes a new file per
vector. This is the main open question of the RFC.

### Iceberg source

- Snapshot sync: `planFiles` already returns the delete files of each task. A task with one
  Puffin DV becomes a data file with the field set. A task with anything else fails as in #1027.
- Incremental sync: `Snapshot.addedDeleteFiles` gives the new vectors, and `referenced_data_file`
  names the data file of each. The data file was not added in that commit, so the change is
  reported as an update of an existing file: removed and added again with the new vector. A
  commit that removes a vector without removing its data file is reported the same way with an
  empty field.

### Delta target

- Conversion is enabled per target by a property. The first sync that sees a vector upgrades the
  protocol to reader version 3 and writer version 7 with the `deletionVectors` feature and sets
  `delta.enableDeletionVectors=true`, which the protocol requires before a writer adds vectors.
  `DeltaConversionTarget` drops the property on its next sync today, because it rebuilds the
  configuration on every commit (the protocol stays at 3 and 7); #1078 makes it keep the existing
  properties. `DeltaKernelConversionTarget` keeps it. Kernel 4.0 accepts it through
  `withTableProperties` and upgrades the protocol itself. Tables without vectors stay at 1 and 4.
- Both `applySnapshot` methods treat a file whose path matches but whose vector differs as
  changed: the target entry is removed and the file is added with the new descriptor.
- Every `remove` is built from the target's current entry for that path, so it carries the
  vector that entry has, in place or copied, and matches its `(path, uniqueId)` key. Today only
  the Spark snapshot path does this (`AddFile::remove`); both `applyDiff` paths and the Kernel
  snapshot path rebuild the remove from `InternalDataFile` without a vector. Incremental sync
  has to look up the target entries for the paths in the diff.
- Files with a vector keep `numRecords` as the physical count (the Iceberg source already uses
  `DataFile.recordCount()`) and get `tightBounds: false`. Kernel 4.0 `DataFileStatistics` has no
  `tightBounds`, so the Kernel target writes only `numRecords` for those files.
- By default the blob is copied into a Delta DV file under the target table, written the way
  Delta writes its own (storageType `u`): a version byte followed by the Iceberg blob unchanged,
  so offset 1 and `sizeInBytes` = `content_size_in_bytes - 8`. Referencing the Puffin blob in
  place (the table in Background) is a property for users who sync after every commit and
  expire later. Delta `VACUUM` does not count a `p` vector as referenced: with `RETAIN 0 HOURS`,
  Delta 2.4 deleted the Puffin file an in-place vector pointed at, and the target could no longer
  be read. In place therefore also means not running `VACUUM` on the target.

### Other targets

A target that cannot represent the field fails for that table with the message from #1027. The
check moves from the source to the targets, so a Delta target can sync while a Hudi target of
the same table fails.

### Phases

1. Model change, Iceberg snapshot sync and Delta target (both implementations) for v3 DVs,
   copying by default and in place as an option.
2. Incremental sync for v3 DVs: new vector, replaced vector, vector removed by compaction.
3. v2 position delete files. All position deletes of a data file are merged into one bitmap and
   written as a Delta DV file, since there is no blob to point at. Each delete file is read once
   per sync and split into one bitmap per data file (rows are sorted by `file_path`, `pos`);
   files with `referenced_data_file` set are read lazily.
4. Follow-ups, each on its own: equality deletes, the Iceberg target (#348), Hudi.

## Rollout/Adoption Plan

- No change for tables without delete files.
- The conversion is off by default behind a target property, also after phase 2, because it
  upgrades the target protocol. With it off, or for deletes that are not converted, the #1027
  check fails the sync.
- A Delta target with vectors needs readers that support the `deletionVectors` feature. The
  protocol upgrade only happens for tables that have vectors.
- Targets that were synced from a table with delete files by an earlier release already contain
  the deleted rows and need a full sync once.
- The docs get a note on the dependency on source files and on expiring snapshots after a sync
  and not before it.

## Test Plan

- `ITConversionController`: the source and Delta target return the same rows (ids and updated
  values, compared both ways) for a v3 `DELETE`, a second `DELETE` on the same file, an `UPDATE`,
  and compaction, in both sync modes, for `DeltaConversionTarget` and
  `DeltaKernelConversionTarget`. Tables have several data files per partition, and each sync is
  run twice to check the second one changes nothing.
- Filtered reads on a column whose min or max row was deleted, to check the wide bounds.
- Copy mode and in-place mode, and the target after a source `expire_snapshots`.
- The target is read with Delta Spark and with Delta Kernel.
- Unit tests for the descriptor mapping, the protocol upgrade and the per-target failure.
- A test that a Hudi target of the same table still fails with the #1027 message.

## Open questions

1. Delete as a field of `InternalDataFile`, or as a separate `InternalFile` as in RFC-2.
2. Delta `VACUUM` on a target that shares the Iceberg table root. Measured with `RETAIN 0 HOURS`
   on Delta 2.4: with copies it removes the replaced copies and keeps the current one; with
   in-place vectors it deletes the Puffin file the vector points at; in both cases it deletes the
   Iceberg `metadata/` files and the source table is gone, as reported in #1021. What the docs
   should say about `VACUUM` on such targets is open.
3. Object stores. The experiment ran on a local file system with `file:` paths. The absolute
   path form is the same for `s3a://`, but it has not been run there.
