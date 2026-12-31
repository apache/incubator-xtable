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
 
package org.apache.xtable.iceberg;

import static org.apache.iceberg.BaseMetastoreTableOperations.METADATA_LOCATION_PROP;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import lombok.AccessLevel;
import lombok.Builder;
import lombok.Getter;
import lombok.NonNull;
import lombok.extern.log4j.Log4j2;

import org.apache.hadoop.conf.Configuration;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;

import org.apache.xtable.conversion.SourceTable;
import org.apache.xtable.exception.NotSupportedException;
import org.apache.xtable.exception.ReadException;
import org.apache.xtable.model.CommitsBacklog;
import org.apache.xtable.model.InstantsForIncrementalSync;
import org.apache.xtable.model.InternalSnapshot;
import org.apache.xtable.model.InternalTable;
import org.apache.xtable.model.TableChange;
import org.apache.xtable.model.schema.InternalPartitionField;
import org.apache.xtable.model.schema.InternalSchema;
import org.apache.xtable.model.stat.PartitionValue;
import org.apache.xtable.model.storage.DataLayoutStrategy;
import org.apache.xtable.model.storage.InternalDataFile;
import org.apache.xtable.model.storage.InternalFilesDiff;
import org.apache.xtable.model.storage.PartitionFileGroup;
import org.apache.xtable.model.storage.TableFormat;
import org.apache.xtable.spi.extractor.ConversionSource;

@Log4j2
@Builder
public class IcebergConversionSource implements ConversionSource<Snapshot> {
  @NonNull private final Configuration hadoopConf;
  @NonNull private final SourceTable sourceTableConfig;

  @Getter(lazy = true, value = AccessLevel.PACKAGE)
  private final Table sourceTable = initSourceTable();

  @Getter(lazy = true, value = AccessLevel.PACKAGE)
  private final FileIO tableOps = initTableOps();

  @Getter(lazy = true, value = AccessLevel.PRIVATE)
  private final IcebergConversionSourceConfig sourceConfig =
      IcebergConversionSourceConfig.fromProperties(sourceTableConfig.getAdditionalProperties());

  private final AtomicBoolean deleteFileWarningLogged = new AtomicBoolean();

  @Builder.Default
  private final IcebergPartitionValueConverter partitionConverter =
      IcebergPartitionValueConverter.getInstance();

  @Builder.Default
  private final IcebergDataFileExtractor dataFileExtractor =
      IcebergDataFileExtractor.builder().build();

  private Table initSourceTable() {
    IcebergCatalogConfig catalogConfig =
        (IcebergCatalogConfig) sourceTableConfig.getCatalogConfig();
    String tableName = sourceTableConfig.getName();
    String metadataLocation = getCatalogMetadataLocation();
    if (catalogConfig == null && metadataLocation != null) {
      // A metastore catalog such as AWS Glue or Hive keeps no version hint next to the table, so
      // the table is loaded from the metadata file the catalog points to, as the catalog would.
      log.info("Loading Iceberg table {} from metadata file {}", tableName, metadataLocation);
      return new BaseTable(new StaticTableOperations(metadataLocation, getTableOps()), tableName);
    }
    IcebergTableManager tableManager = IcebergTableManager.of(hadoopConf);
    String[] namespace = sourceTableConfig.getNamespace();
    TableIdentifier tableIdentifier =
        namespace == null
            ? TableIdentifier.of(tableName)
            : TableIdentifier.of(Namespace.of(namespace), tableName);
    return tableManager.getTable(catalogConfig, tableIdentifier, sourceTableConfig.getBasePath());
  }

  /**
   * Returns the current metadata file of a table read from a metastore catalog, which the catalog
   * conversion sources pass on with the catalog's table parameters, or null if there is none.
   */
  private String getCatalogMetadataLocation() {
    Properties properties = sourceTableConfig.getAdditionalProperties();
    return properties == null ? null : properties.getProperty(METADATA_LOCATION_PROP);
  }

  private FileIO initTableOps() {
    return new HadoopFileIO(hadoopConf);
  }

  @Override
  public InternalTable getTable(Snapshot snapshot) {
    Table iceTable = getSourceTable();
    Schema iceSchema =
        (snapshot != null) ? iceTable.schemas().get(snapshot.schemaId()) : iceTable.schema();
    TableOperations iceOps = ((BaseTable) iceTable).operations();
    IcebergSchemaExtractor schemaExtractor = IcebergSchemaExtractor.getInstance();
    InternalSchema irSchema = schemaExtractor.fromIceberg(iceSchema);

    // TODO select snapshot specific partition spec
    IcebergPartitionSpecExtractor partitionExtractor = IcebergPartitionSpecExtractor.getInstance();
    List<InternalPartitionField> irPartitionFields =
        partitionExtractor.fromIceberg(iceTable.spec(), iceSchema, irSchema);
    // Data layout is hive storage for partitioned by default. See
    // (https://github.com/apache/iceberg/blob/main/docs/aws.md)
    DataLayoutStrategy dataLayoutStrategy =
        irPartitionFields.size() > 0
            ? DataLayoutStrategy.HIVE_STYLE_PARTITION
            : DataLayoutStrategy.FLAT;

    Instant latestCommitTime =
        (snapshot != null)
            ? Instant.ofEpochMilli(snapshot.timestampMillis())
            : Instant.ofEpochMilli(
                ((BaseTable) iceTable).operations().current().lastUpdatedMillis());

    return InternalTable.builder()
        .tableFormat(TableFormat.ICEBERG)
        .basePath(iceTable.location())
        .name(iceTable.name())
        .partitioningFields(irPartitionFields)
        .latestCommitTime(latestCommitTime)
        .readSchema(irSchema)
        .layoutStrategy(dataLayoutStrategy)
        .latestMetadataPath(iceOps.current().metadataFileLocation())
        .build();
  }

  @Override
  public InternalTable getCurrentTable() {
    Table iceTable = getSourceTable();
    Snapshot currentSnapshot = iceTable.currentSnapshot();
    return getTable(currentSnapshot);
  }

  @Override
  public InternalSnapshot getCurrentSnapshot() {
    Table iceTable = getSourceTable();

    Snapshot currentSnapshot = iceTable.currentSnapshot();

    if (currentSnapshot == null) {
      // Handle empty table case - return snapshot with schema but no data files
      InternalTable irTable = getTable(null);
      return InternalSnapshot.builder()
          .version("0")
          .table(irTable)
          .partitionedDataFiles(Collections.emptyList())
          .sourceIdentifier("0")
          .build();
    }

    InternalTable irTable = getTable(currentSnapshot);

    TableScan scan =
        iceTable.newScan().useSnapshot(currentSnapshot.snapshotId()).includeColumnStats();
    PartitionSpec partitionSpec = iceTable.spec();
    List<PartitionFileGroup> partitionedDataFiles;
    try (CloseableIterable<FileScanTask> files = scan.planFiles()) {
      List<InternalDataFile> irFiles = new ArrayList<>();
      for (FileScanTask fileScanTask : files) {
        DataFile file = fileScanTask.file();
        // The scan already joins each data file with the delete files that apply to it, so this
        // check reads nothing extra.
        if (!fileScanTask.deletes().isEmpty()) {
          onDeleteFilesFound(
              currentSnapshot,
              String.format("delete files apply to data file %s", file.location()));
        }
        InternalDataFile irDataFile = fromIceberg(file, partitionSpec, irTable);
        irFiles.add(irDataFile);
      }
      partitionedDataFiles = PartitionFileGroup.fromFiles(irFiles);
    } catch (IOException e) {
      throw new ReadException("Failed to fetch current snapshot files from Iceberg source", e);
    }

    return InternalSnapshot.builder()
        .version(String.valueOf(currentSnapshot.snapshotId()))
        .table(irTable)
        .partitionedDataFiles(partitionedDataFiles)
        .sourceIdentifier(getCommitIdentifier(currentSnapshot))
        .build();
  }

  private InternalDataFile fromIceberg(
      DataFile file, PartitionSpec partitionSpec, InternalTable internalTable) {
    List<PartitionValue> partitionValues =
        partitionConverter.toXTable(internalTable, file.partition(), partitionSpec);
    return dataFileExtractor.fromIceberg(file, partitionValues, internalTable.getReadSchema());
  }

  @Override
  public TableChange getTableChangeForCommit(Snapshot snapshot) {
    FileIO fileIO = getTableOps();
    Table iceTable = getSourceTable();
    PartitionSpec partitionSpec = iceTable.spec();
    InternalTable irTable = getTable(snapshot);

    // isIncrementalSyncSafeFrom sends a backlog with such a commit to a snapshot sync, so this only
    // fails for callers that skip that check. Only the delete manifests written by this snapshot
    // are read, and the snapshot caches them, so commits that add no delete files cost nothing
    // extra.
    Iterator<DeleteFile> addedDeleteFiles = snapshot.addedDeleteFiles(fileIO).iterator();
    if (addedDeleteFiles.hasNext()) {
      DeleteFile deleteFile = addedDeleteFiles.next();
      onDeleteFilesFound(
          snapshot,
          String.format(
              "the commit adds %s %s", describeDeleteFile(deleteFile), deleteFile.location()));
    }

    Set<InternalDataFile> dataFilesAdded =
        StreamSupport.stream(snapshot.addedDataFiles(fileIO).spliterator(), false)
            .map(dataFile -> fromIceberg(dataFile, partitionSpec, irTable))
            .collect(Collectors.toSet());

    Set<InternalDataFile> dataFilesRemoved =
        StreamSupport.stream(snapshot.removedDataFiles(fileIO).spliterator(), false)
            .map(dataFile -> fromIceberg(dataFile, partitionSpec, irTable))
            .collect(Collectors.toSet());

    InternalFilesDiff filesDiff =
        InternalFilesDiff.builder()
            .filesAdded(dataFilesAdded)
            .filesRemoved(dataFilesRemoved)
            .build();

    InternalTable table = getTable(snapshot);
    return TableChange.builder()
        .tableAsOfChange(table)
        .filesDiff(filesDiff)
        .sourceIdentifier(getCommitIdentifier(snapshot))
        .build();
  }

  @Override
  public CommitsBacklog<Snapshot> getCommitsBacklog(InstantsForIncrementalSync lastSyncInstant) {

    long epochMilli = lastSyncInstant.getLastSyncInstant().toEpochMilli();
    Table iceTable = getSourceTable();

    // There are two ways to fetch Iceberg table's change log; 1) fetch the history using .history()
    // method and 2) fetch the snapshots using .snapshots() method and traverse the snapshots in
    // reverse chronological order. The issue with #1 is that if transactions are involved, the
    // history tracks only the last snapshot of a multi-snapshot transaction. As a result the
    // timeline generated for sync would be incomplete. Hence, #2 is used.

    Snapshot pendingSnapshot = iceTable.currentSnapshot();
    if (pendingSnapshot.timestampMillis() <= epochMilli) {
      // Even the latest snapshot was committed before the lastSyncInstant. No new commits were made
      // and no new snapshots need to be synced. Return empty state.
      return CommitsBacklog.<Snapshot>builder().build();
    }

    List<Snapshot> snapshots = new ArrayList<>();
    while (pendingSnapshot != null && pendingSnapshot.timestampMillis() > epochMilli) {
      snapshots.add(pendingSnapshot);
      pendingSnapshot =
          pendingSnapshot.parentId() != null ? iceTable.snapshot(pendingSnapshot.parentId()) : null;
    }
    // reverse the list to process the oldest snapshot first
    Collections.reverse(snapshots);
    return CommitsBacklog.<Snapshot>builder().commitsToProcess(snapshots).build();
  }

  /*
   * Following checks are to be performed:
   * 1. Check if snapshot at or before the provided instant exists.
   * 2. Check if expiring of snapshots has impacted the provided instant.
   * 3. Check if a commit after the provided instant adds delete files. An incremental sync would
   *    fail on that commit for as long as the snapshot is kept, even after the deletes have been
   *    applied to the data files, while a snapshot sync fails only if delete files still apply to
   *    the current snapshot.
   */
  @Override
  public boolean isIncrementalSyncSafeFrom(Instant instant) {
    long timeInMillis = instant.toEpochMilli();
    Table iceTable = getSourceTable();
    FileIO fileIO = getTableOps();
    boolean checkDeleteFiles = !getSourceConfig().isAllowUnsupportedDeleteFiles();
    Snapshot currentSnapshot = iceTable.currentSnapshot();

    while (currentSnapshot != null && currentSnapshot.timestampMillis() > timeInMillis) {
      if (checkDeleteFiles && currentSnapshot.addedDeleteFiles(fileIO).iterator().hasNext()) {
        log.info(
            "Snapshot {} adds delete files, so the sync must start from a snapshot sync.",
            currentSnapshot.snapshotId());
        return false;
      }
      Long parentSnapshotId = currentSnapshot.parentId();
      if (parentSnapshotId == null) {
        // no more snapshots in the chain and did not find targetSnapshot
        return false;
      }

      Snapshot parentSnapshot = iceTable.snapshot(parentSnapshotId);
      if (parentSnapshot == null) {
        // chain is broken due to expired snapshot
        log.info("Expired snapshot id: {}", parentSnapshotId);
        return false;
      }
      currentSnapshot = parentSnapshot;
    }
    return currentSnapshot != null;
  }

  /**
   * XTable converts only data files, so a target synced from a snapshot with position deletes,
   * equality deletes or deletion vectors would still return the deleted rows. Fails the sync unless
   * {@link IcebergConversionSourceConfig#ALLOW_UNSUPPORTED_DELETE_FILES} is set. With the override,
   * one warning is logged per source instance and the delete files are ignored.
   */
  private void onDeleteFilesFound(Snapshot snapshot, String detail) {
    String message =
        String.format(
            "Iceberg row-level delete files are not supported by XTable conversion targets. In"
                + " snapshot %d of table %s, %s.",
            snapshot.snapshotId(), getSourceTable().name(), detail);
    if (!getSourceConfig().isAllowUnsupportedDeleteFiles()) {
      throw new NotSupportedException(
          message
              + " To ignore delete files and continue with target tables that can contain rows"
              + " deleted from the source, set "
              + IcebergConversionSourceConfig.ALLOW_UNSUPPORTED_DELETE_FILES
              + "=true.");
    }
    if (deleteFileWarningLogged.compareAndSet(false, true)) {
      log.warn(
          "{} Continuing because {} is enabled. Target tables can contain rows that were deleted"
              + " from the source.",
          message,
          IcebergConversionSourceConfig.ALLOW_UNSUPPORTED_DELETE_FILES);
    } else {
      log.debug(message);
    }
  }

  private static String describeDeleteFile(DeleteFile deleteFile) {
    if (deleteFile.content() == FileContent.EQUALITY_DELETES) {
      return "an equality delete file";
    }
    return deleteFile.format() == FileFormat.PUFFIN
        ? "a deletion vector"
        : "a position delete file";
  }

  @Override
  public String getCommitIdentifier(Snapshot commit) {
    return String.valueOf(commit.snapshotId());
  }

  @Override
  public void close() {
    getTableOps().close();
  }
}
