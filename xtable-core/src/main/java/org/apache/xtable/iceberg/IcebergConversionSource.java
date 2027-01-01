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
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import lombok.AccessLevel;
import lombok.Builder;
import lombok.Getter;
import lombok.NonNull;
import lombok.extern.log4j.Log4j2;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.schema.MessageType;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.util.Tasks;
import org.apache.iceberg.util.ThreadPools;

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
import org.apache.xtable.parquet.ParquetMetadataExtractor;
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

  private final AtomicBoolean renamedColumnWarningLogged = new AtomicBoolean();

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
    boolean checkColumnNames = needsColumnNameCheck(currentSnapshot);
    List<String> parquetFilesToCheck = new ArrayList<>();
    try (CloseableIterable<FileScanTask> files = scan.planFiles()) {
      List<InternalDataFile> irFiles = new ArrayList<>();
      for (FileScanTask fileScanTask : files) {
        DataFile file = fileScanTask.file();
        if (checkColumnNames && file.format() == FileFormat.PARQUET) {
          parquetFilesToCheck.add(file.location());
        }
        InternalDataFile irDataFile = fromIceberg(file, partitionSpec, irTable);
        irFiles.add(irDataFile);
      }
      partitionedDataFiles = PartitionFileGroup.fromFiles(irFiles);
    } catch (IOException e) {
      throw new ReadException("Failed to fetch current snapshot files from Iceberg source", e);
    }
    findFileWithRenamedColumn(currentSnapshot.schemaId(), parquetFilesToCheck)
        .ifPresent(
            file -> {
              throw new NotSupportedException(
                  String.format(
                      "Renamed Iceberg columns are not supported by XTable conversion targets. In"
                          + " snapshot %d of table %s, %s. Targets read columns by name, so they"
                          + " would return wrong values for it. Rewrite the data files with the"
                          + " current column names and sync again. To continue with wrong values in"
                          + " the target tables, set %s=true.",
                      currentSnapshot.snapshotId(),
                      iceTable.name(),
                      file,
                      IcebergConversionSourceConfig.ALLOW_RENAMED_COLUMNS));
            });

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
   * 3. Check if a commit after the provided instant renamed a column, or added data files that store
   *    a column under an old name. A snapshot sync has to check all of the current data files then.
   */
  @Override
  public boolean isIncrementalSyncSafeFrom(Instant instant) {
    long timeInMillis = instant.toEpochMilli();
    Table iceTable = getSourceTable();
    Snapshot currentSnapshot = iceTable.currentSnapshot();
    List<Snapshot> laterSnapshots = new ArrayList<>();

    while (currentSnapshot != null && currentSnapshot.timestampMillis() > timeInMillis) {
      laterSnapshots.add(currentSnapshot);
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
    return currentSnapshot != null && usesCurrentColumnNames(currentSnapshot, laterSnapshots);
  }

  /**
   * Returns whether the files of the synced snapshot and the files added after it store all columns
   * under the names that the later snapshots use.
   */
  private boolean usesCurrentColumnNames(Snapshot syncedSnapshot, List<Snapshot> laterSnapshots) {
    if (getSourceConfig().isAllowRenamedColumns()) {
      return true;
    }
    Set<Integer> renamedSchemaIds =
        laterSnapshots.stream()
            .map(Snapshot::schemaId)
            .distinct()
            .filter(this::hasRenamedColumns)
            .collect(Collectors.toSet());
    if (renamedSchemaIds.isEmpty()) {
      return true;
    }
    Integer syncedSchemaId = syncedSnapshot.schemaId();
    if (!renamedSchemaIds.equals(Collections.singleton(syncedSchemaId))) {
      log.info(
          "Columns of table {} were renamed after snapshot {}, so it needs a snapshot sync.",
          getSourceTable().name(),
          syncedSnapshot.snapshotId());
      return false;
    }
    // A writer that started before the rename keeps adding files with the old names.
    List<String> parquetFilesAdded =
        laterSnapshots.stream()
            .filter(snapshot -> syncedSchemaId.equals(snapshot.schemaId()))
            .flatMap(
                snapshot ->
                    StreamSupport.stream(
                        snapshot.addedDataFiles(getTableOps()).spliterator(), false))
            .filter(file -> file.format() == FileFormat.PARQUET)
            .map(DataFile::location)
            .collect(Collectors.toList());
    Optional<String> fileWithRenamedColumn =
        findFileWithRenamedColumn(syncedSchemaId, parquetFilesAdded);
    fileWithRenamedColumn.ifPresent(
        file ->
            log.info("Table {} needs a snapshot sync because {}.", getSourceTable().name(), file));
    return !fileWithRenamedColumn.isPresent();
  }

  /** Returns whether any other schema the table has had uses other names for its columns. */
  private boolean hasRenamedColumns(Integer schemaId) {
    Map<Integer, Schema> schemas = getSourceTable().schemas();
    Schema schema = schemas.get(schemaId);
    return schemas.values().stream()
        .anyMatch(other -> IcebergColumnNameChecker.hasRenamedColumns(other, schema));
  }

  /**
   * The table metadata is enough to rule out renamed columns for most tables, so data files are
   * read only for the tables that have had one.
   */
  private boolean needsColumnNameCheck(Snapshot snapshot) {
    if (!hasRenamedColumns(snapshot.schemaId())) {
      return false;
    }
    if (!getSourceConfig().isAllowRenamedColumns()) {
      return true;
    }
    if (renamedColumnWarningLogged.compareAndSet(false, true)) {
      log.warn(
          "Columns of table {} were renamed, or dropped and added again. Continuing because {} is"
              + " enabled. Target tables can return wrong values for these columns.",
          getSourceTable().name(),
          IcebergConversionSourceConfig.ALLOW_RENAMED_COLUMNS);
    }
    return false;
  }

  /**
   * Describes a data file that stores a column under a name other than the one the schema uses, and
   * that column. Every file has to be read, since one commit can add files that were written with
   * different schemas.
   */
  private Optional<String> findFileWithRenamedColumn(Integer schemaId, List<String> parquetFiles) {
    if (parquetFiles.isEmpty()) {
      return Optional.empty();
    }
    Table iceTable = getSourceTable();
    String nameMapping = iceTable.properties().get(TableProperties.DEFAULT_NAME_MAPPING);
    IcebergColumnNameChecker columnNameChecker =
        new IcebergColumnNameChecker(
            iceTable.schemas().get(schemaId),
            nameMapping == null ? null : NameMappingParser.fromJson(nameMapping));
    ParquetMetadataExtractor metadataExtractor = ParquetMetadataExtractor.getInstance();
    AtomicReference<String> result = new AtomicReference<>();
    Tasks.foreach(parquetFiles)
        .executeWith(ThreadPools.getWorkerPool())
        .stopOnFailure()
        .throwFailureWhenFinished()
        .run(
            file -> {
              if (result.get() != null) {
                return;
              }
              MessageType fileSchema =
                  metadataExtractor.getSchema(
                      metadataExtractor.readParquetMetadata(hadoopConf, new Path(file)));
              columnNameChecker
                  .findRenamedColumn(fileSchema)
                  .ifPresent(column -> result.set("data file " + file + " stores " + column));
            });
    return Optional.ofNullable(result.get());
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
