/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
 
package org.apache.xtable.delta;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import lombok.Builder;
import lombok.extern.log4j.Log4j2;

import org.apache.spark.sql.SparkSession;

import org.apache.spark.sql.delta.DeltaHistoryManager;
import org.apache.spark.sql.delta.DeltaLog;
import org.apache.spark.sql.delta.Snapshot;
import org.apache.spark.sql.delta.actions.Action;
import org.apache.spark.sql.delta.actions.AddFile;
import org.apache.spark.sql.delta.actions.Metadata;
import org.apache.spark.sql.delta.actions.RemoveFile;

import scala.Option;

import com.google.common.base.Preconditions;

import io.delta.tables.DeltaTable;

import org.apache.xtable.exception.ReadException;
import org.apache.xtable.model.CommitsBacklog;
import org.apache.xtable.model.InstantsForIncrementalSync;
import org.apache.xtable.model.InternalSnapshot;
import org.apache.xtable.model.InternalTable;
import org.apache.xtable.model.TableChange;
import org.apache.xtable.model.schema.InternalSchema;
import org.apache.xtable.model.storage.FileFormat;
import org.apache.xtable.model.storage.InternalDataFile;
import org.apache.xtable.model.storage.InternalDeletionVector;
import org.apache.xtable.model.storage.InternalFilesDiff;
import org.apache.xtable.model.storage.PartitionFileGroup;
import org.apache.xtable.spi.extractor.ConversionSource;
import org.apache.xtable.spi.extractor.DataFileIterator;

@Log4j2
@Builder
public class DeltaConversionSource implements ConversionSource<Long> {
  @Builder.Default
  private final DeltaDataFileExtractor dataFileExtractor = DeltaDataFileExtractor.builder().build();

  @Builder.Default
  private final DeltaActionsConverter actionsConverter = DeltaActionsConverter.getInstance();

  @Builder.Default
  private final DeltaTableExtractor tableExtractor = DeltaTableExtractor.builder().build();

  @Builder.Default
  private Optional<DeltaIncrementalChangesState> deltaIncrementalChangesState = Optional.empty();

  private final SparkSession sparkSession;
  private final DeltaLog deltaLog;
  private final DeltaTable deltaTable;
  private final String tableName;
  private final String basePath;

  // See DeltaConversionSourceConfig#REUSE_METADATA_ACROSS_COMMITS.
  @Builder.Default private final boolean reuseMetadataAcrossCommits = false;

  // Scoped to a single backlog; cleared by resetState.
  private Metadata cachedMetadata;
  private Long lastProcessedVersion;

  @Override
  public InternalTable getTable(Long version) {
    return tableExtractor.table(deltaLog, tableName, version);
  }

  @Override
  public InternalTable getCurrentTable() {
    Snapshot snapshot = deltaLog.snapshot();
    return tableExtractor.table(snapshot, tableName);
  }

  @Override
  public InternalSnapshot getCurrentSnapshot() {
    Snapshot snapshot = deltaLog.snapshot();
    InternalTable table = tableExtractor.table(snapshot, tableName);
    return InternalSnapshot.builder()
        .table(table)
        .partitionedDataFiles(getInternalDataFiles(snapshot, table.getReadSchema()))
        .sourceIdentifier(getCommitIdentifier(snapshot.version()))
        .build();
  }

  @Override
  public TableChange getTableChangeForCommit(Long versionNumber) {
    List<Action> actionsForVersion = getChangesState().getActionsForVersion(versionNumber);
    String tableBasePath = deltaLog.dataPath().toUri().toString();
    InternalTable tableAtVersion;
    FileFormat fileFormat;
    if (reuseMetadataAcrossCommits) {
      Metadata metadataAtVersion = resolveMetadataForCommit(versionNumber, actionsForVersion);
      // latestCommitTime is persisted as the sync watermark and matched against commit-file mtimes
      // on the next run, so it must come from that clock. Snapshot.timestamp() is the same mtime;
      // the changes state carries it without the read.
      tableAtVersion =
          tableExtractor.table(
              metadataAtVersion,
              deltaLog,
              tableName,
              getChangesState().getCommitTimestamp(versionNumber));
      fileFormat = actionsConverter.convertToFileFormat(metadataAtVersion.format().provider());
    } else {
      Snapshot snapshotAtVersion = deltaLog.getSnapshotAt(versionNumber, Option.empty());
      tableAtVersion = tableExtractor.table(snapshotAtVersion, tableName);
      fileFormat =
          actionsConverter.convertToFileFormat(snapshotAtVersion.metadata().format().provider());
    }

    // All 4 of the following data structures use data file's absolute path as the key
    Map<String, InternalDataFile> addedFiles = new HashMap<>();
    Map<String, InternalDataFile> removedFiles = new HashMap<>();
    // Deletion vectors of added files, and the retired deletion vectors of removed files
    Map<String, InternalDeletionVector> addedDeletionVectors = new HashMap<>();
    Map<String, InternalDeletionVector> removedDeletionVectors = new HashMap<>();

    for (Action action : actionsForVersion) {
      if (action instanceof AddFile) {
        AddFile addFile = (AddFile) action;
        InternalDataFile dataFile =
            actionsConverter.convertAddActionToInternalDataFile(
                addFile,
                tableBasePath,
                fileFormat,
                tableAtVersion.getPartitioningFields(),
                tableAtVersion.getReadSchema().getAllFields(),
                true,
                DeltaPartitionExtractor.getInstance(),
                DeltaStatsExtractor.getInstance());
        addedFiles.put(dataFile.getPhysicalPath(), dataFile);
        InternalDeletionVector deletionVector =
            actionsConverter.extractDeletionVector(
                addFile,
                deltaLog,
                tableAtVersion.getPartitioningFields(),
                DeltaPartitionExtractor.getInstance());
        if (deletionVector != null) {
          addedDeletionVectors.put(deletionVector.getDataFilePath(), deletionVector);
        }
      } else if (action instanceof RemoveFile) {
        RemoveFile removeFile = (RemoveFile) action;
        InternalDataFile dataFile =
            actionsConverter.convertRemoveActionToInternalDataFile(
                removeFile,
                tableBasePath,
                fileFormat,
                tableAtVersion.getPartitioningFields(),
                DeltaPartitionExtractor.getInstance());
        removedFiles.put(dataFile.getPhysicalPath(), dataFile);
        InternalDeletionVector deletionVector =
            actionsConverter.extractDeletionVector(
                removeFile,
                deltaLog,
                tableAtVersion.getPartitioningFields(),
                DeltaPartitionExtractor.getInstance());
        if (deletionVector != null) {
          removedDeletionVectors.put(deletionVector.getDataFilePath(), deletionVector);
        }
      }
    }

    // In Delta Lake, a commit that changes the deletion vector of a data file without rewriting the
    // file removes the file and adds it again with the new deletion vector. A DELETE does this, and
    // so does a RESTORE to a version with another deletion vector or none. The data file does not
    // change, so the Remove and Add pair is dropped from the data files. Only the deletion vectors
    // are kept, the new one as added and the retired one as removed. An Add with a deletion vector
    // and no Remove for the same path is a real addition, for example when RESTORE brings back a
    // compacted file.
    Set<String> dataFilesWithDeletionVectors = new HashSet<>(addedDeletionVectors.keySet());
    dataFilesWithDeletionVectors.addAll(removedDeletionVectors.keySet());
    for (String dataFileForDeletionVector : dataFilesWithDeletionVectors) {
      if (addedFiles.containsKey(dataFileForDeletionVector)
          && removedFiles.containsKey(dataFileForDeletionVector)) {
        addedFiles.remove(dataFileForDeletionVector);
        removedFiles.remove(dataFileForDeletionVector);
        // the same deletion vector removed and added again is no change
        InternalDeletionVector added = addedDeletionVectors.get(dataFileForDeletionVector);
        if (added != null && added.equals(removedDeletionVectors.get(dataFileForDeletionVector))) {
          addedDeletionVectors.remove(dataFileForDeletionVector);
          removedDeletionVectors.remove(dataFileForDeletionVector);
        }
      }
    }

    InternalFilesDiff internalFilesDiff =
        InternalFilesDiff.builder()
            .filesAdded(addedFiles.values())
            .filesAdded(addedDeletionVectors.values())
            .filesRemoved(removedFiles.values())
            .filesRemoved(removedDeletionVectors.values())
            .build();
    return TableChange.builder()
        .tableAsOfChange(tableAtVersion)
        .filesDiff(internalFilesDiff)
        .sourceIdentifier(getCommitIdentifier(versionNumber))
        .build();
  }

  @Override
  public CommitsBacklog<Long> getCommitsBacklog(
      InstantsForIncrementalSync instantsForIncrementalSync) {
    DeltaHistoryManager.Commit deltaCommitAtLastSyncInstant =
        deltaLog
            .history()
            .getActiveCommitAtTime(
                Timestamp.from(instantsForIncrementalSync.getLastSyncInstant()), true, false, true);
    long versionNumberAtLastSyncInstant = deltaCommitAtLastSyncInstant.version();
    resetState(versionNumberAtLastSyncInstant + 1);
    return CommitsBacklog.<Long>builder()
        .commitsToProcess(getChangesState().getVersionsInSortedOrder())
        .build();
  }

  /*
   * In Delta Lake, each commit is a self-describing one i.e. it contains list of new files while
   * also containing list of files that were deleted. So, vacuum has no special effect on the
   * incremental sync. Hence, existence of commit is the only check required.
   */
  @Override
  public boolean isIncrementalSyncSafeFrom(Instant instant) {
    DeltaHistoryManager.Commit deltaCommitAtOrBeforeInstant =
        deltaLog.history().getActiveCommitAtTime(Timestamp.from(instant), true, false, true);
    // There is a chance earliest commit of the table is returned if the instant is before the
    // earliest commit of the table, hence the additional check.
    Instant deltaCommitInstant = Instant.ofEpochMilli(deltaCommitAtOrBeforeInstant.getTimestamp());
    return deltaCommitInstant.equals(instant) || deltaCommitInstant.isBefore(instant);
  }

  @Override
  public String getCommitIdentifier(Long commit) {
    return String.valueOf(commit);
  }

  /**
   * Returns the table metadata as of the given commit, reading a snapshot only for the first commit
   * of a backlog. Everything the conversion needs from the snapshot derives from the table
   * metadata, so it is carried across the backlog rather than re-read from the checkpoint per
   * commit, and refreshed from the commit's own metadata action when the schema evolves.
   */
  private Metadata resolveMetadataForCommit(Long versionNumber, List<Action> actionsForVersion) {
    // Walking backwards would convert a commit with metadata the table did not have yet, and
    // nothing would correct it, so pin the ordering the SPI does not state.
    Preconditions.checkArgument(
        lastProcessedVersion == null || versionNumber >= lastProcessedVersion,
        String.format(
            "Version %s is before the last processed version %s. A backlog must be walked in "
                + "non-decreasing version order when %s is enabled.",
            versionNumber,
            lastProcessedVersion,
            DeltaConversionSourceConfig.REUSE_METADATA_ACROSS_COMMITS));
    lastProcessedVersion = versionNumber;
    Metadata metadataInCommit = null;
    for (Action action : actionsForVersion) {
      if (action instanceof Metadata) {
        // last one in a commit wins, mirroring InMemoryLogReplay
        metadataInCommit = (Metadata) action;
      }
    }
    if (cachedMetadata == null) {
      // baseline; the snapshot is read for its metadata and not retained
      cachedMetadata = deltaLog.getSnapshotAt(versionNumber, Option.empty()).metadata();
    } else if (metadataInCommit != null) {
      cachedMetadata = metadataInCommit;
    }
    return cachedMetadata;
  }

  private DeltaIncrementalChangesState getChangesState() {
    return deltaIncrementalChangesState.orElseThrow(
        () -> new IllegalStateException("DeltaIncrementalChangesState is not initialized"));
  }

  private void resetState(long versionToStartFrom) {
    // The cache is scoped to one backlog, not to the source instance: an embedder holding a source
    // across syncs can start a later backlog at an earlier version, which would otherwise convert
    // those commits with newer metadata. Clearing costs one snapshot read per backlog.
    cachedMetadata = null;
    lastProcessedVersion = null;
    deltaIncrementalChangesState =
        Optional.of(
            DeltaIncrementalChangesState.builder()
                .deltaLog(deltaLog)
                .versionToStartFrom(versionToStartFrom)
                .loadCommitTimestamps(reuseMetadataAcrossCommits)
                .build());
  }

  private List<PartitionFileGroup> getInternalDataFiles(Snapshot snapshot, InternalSchema schema) {
    // the deletion vectors are collected in the same pass over the snapshot's files
    List<InternalDeletionVector> deletionVectors = new ArrayList<>();
    try (DataFileIterator fileIterator =
        dataFileExtractor.iterator(snapshot, schema, deletionVectors::add)) {
      List<InternalDataFile> dataFiles = new ArrayList<>();
      fileIterator.forEachRemaining(dataFiles::add);
      return PartitionFileGroup.fromFiles(dataFiles, deletionVectors);
    } catch (Exception e) {
      throw new ReadException("Failed to iterate through Delta data files", e);
    }
  }

  @Override
  public void close() {
    // nothing to close
  }
}
