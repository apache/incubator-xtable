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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.PrimitiveIterator;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import org.apache.hadoop.conf.Configuration;
import org.apache.spark.serializer.KryoSerializer;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;

import org.apache.spark.sql.delta.DeltaLog;
import org.apache.spark.sql.delta.actions.AddFile;
import org.apache.spark.sql.delta.actions.DeletionVectorDescriptor;
import org.apache.spark.sql.delta.storage.dv.HadoopFileSystemDVStore;

import scala.Option;

import org.apache.xtable.GenericTable;
import org.apache.xtable.TestSparkDeltaTable;
import org.apache.xtable.ValidationTestHelper;
import org.apache.xtable.conversion.ConversionConfig;
import org.apache.xtable.conversion.ConversionController;
import org.apache.xtable.conversion.SourceTable;
import org.apache.xtable.conversion.TargetTable;
import org.apache.xtable.model.CommitsBacklog;
import org.apache.xtable.model.InstantsForIncrementalSync;
import org.apache.xtable.model.InternalSnapshot;
import org.apache.xtable.model.TableChange;
import org.apache.xtable.model.storage.InternalDataFile;
import org.apache.xtable.model.storage.InternalDeletionVector;
import org.apache.xtable.model.storage.InternalFile;
import org.apache.xtable.model.storage.InternalFilesDiff;
import org.apache.xtable.model.storage.PartitionFileGroup;
import org.apache.xtable.model.storage.TableFormat;
import org.apache.xtable.model.sync.SyncMode;
import org.apache.xtable.model.sync.SyncResult;
import org.apache.xtable.model.sync.SyncStatusCode;

public class ITDeltaDeleteVectorConvert {
  @TempDir private static Path tempDir;
  private static SparkSession sparkSession;

  private DeltaConversionSourceProvider conversionSourceProvider;
  private TestSparkDeltaTable testSparkDeltaTable;
  private SourceTable tableConfig;
  // ids of each data file in physical row order; data files never change, so each is read once
  private final Map<String, List<Integer>> physicalIdsByDataFile = new HashMap<>();

  @BeforeAll
  public static void setupOnce() {
    sparkSession =
        SparkSession.builder()
            .appName("TestDeltaTable")
            .master("local[4]")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
            .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.default.parallelism", "1")
            .config("spark.databricks.delta.snapshotPartitions", "1")
            .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "1")
            .config("spark.ui.enabled", "false")
            .config("spark.serializer", KryoSerializer.class.getName())
            .getOrCreate();
  }

  @AfterAll
  public static void teardown() {
    if (sparkSession != null) {
      sparkSession.close();
    }
  }

  @BeforeEach
  void setUp() {
    Configuration hadoopConf = new Configuration();
    hadoopConf.set("fs.defaultFS", "file:///");

    conversionSourceProvider = new DeltaConversionSourceProvider();
    conversionSourceProvider.init(hadoopConf);
  }

  /** The active files of the table after a commit, and the ids deleted from the table so far. */
  private static class TableState {
    final long version;
    final Map<String, AddFile> activeFiles;
    final Set<Integer> deletedIds;

    TableState(long version, Map<String, AddFile> activeFiles, Set<Integer> deletedIds) {
      this.version = version;
      this.activeFiles = activeFiles;
      this.deletedIds = new HashSet<>(deletedIds);
    }
  }

  @Test
  public void testInsertsUpsertsAndDeletes() {
    createTableWithDeletionVectors(null);

    List<TableState> testTableStates = new ArrayList<>();
    List<TableChange> allTableChanges = new ArrayList<>();
    Set<Integer> deletedIds = new HashSet<>();
    List<Row> rows = testSparkDeltaTable.insertRows(50);
    Long timestamp1 = testSparkDeltaTable.getLastCommitTimestamp();
    testTableStates.add(captureTableState(deletedIds));

    List<Row> rows1 = testSparkDeltaTable.insertRows(50);
    testTableStates.add(captureTableState(deletedIds));
    validateDeletedRecordCount(testSparkDeltaTable.getDeltaLog(), 0, 0);
    assertEquals(100L, testSparkDeltaTable.getNumRows());

    // upsert does not create delete vectors
    testSparkDeltaTable.upsertRows(rows.subList(0, 20));
    testTableStates.add(captureTableState(deletedIds));
    validateDeletedRecordCount(testSparkDeltaTable.getDeltaLog(), 0, 0);
    assertEquals(100L, testSparkDeltaTable.getNumRows());

    testSparkDeltaTable.insertRows(50);
    testTableStates.add(captureTableState(deletedIds));
    validateDeletedRecordCount(testSparkDeltaTable.getDeltaLog(), 0, 0);
    assertEquals(150L, testSparkDeltaTable.getNumRows());

    // delete a few rows with gaps in ids
    long versionBeforeFirstDelete = testSparkDeltaTable.getVersion();
    List<Row> rowsToDelete =
        rows1.subList(0, 10).stream()
            .filter(row -> (row.get(0).hashCode() % 2) == 0)
            .collect(Collectors.toList());
    rowsToDelete.addAll(rows.subList(35, 45));
    deleteRows(rowsToDelete, deletedIds);
    testTableStates.add(captureTableState(deletedIds));
    validateDeletedRecordCount(testSparkDeltaTable.getDeltaLog(), 2, 15);
    assertEquals(135L, testSparkDeltaTable.getNumRows());

    testSparkDeltaTable.insertRows(50);
    testTableStates.add(captureTableState(deletedIds));
    validateDeletedRecordCount(testSparkDeltaTable.getDeltaLog(), 2, 15);
    assertEquals(185L, testSparkDeltaTable.getNumRows());

    // delete a few rows from a file which already has a deletion vector, this should generate a
    // merged deletion vector file. Some rows were already deleted in the previous delete step.
    // This deletion step intentionally deletes the same rows again to test the merge.
    deleteRows(rows1.subList(5, 15), deletedIds);
    testTableStates.add(captureTableState(deletedIds));
    validateDeletedRecordCount(testSparkDeltaTable.getDeltaLog(), 2, 22);
    assertEquals(178L, testSparkDeltaTable.getNumRows());

    testSparkDeltaTable.insertRows(50);
    testTableStates.add(captureTableState(deletedIds));
    validateDeletedRecordCount(testSparkDeltaTable.getDeltaLog(), 2, 22);
    assertEquals(228L, testSparkDeltaTable.getNumRows());

    // OPTIMIZE rewrites the files without the deleted rows, so their deletion vectors go away
    long versionBeforeOptimize = testSparkDeltaTable.getVersion();
    testSparkDeltaTable.runCompaction();
    testTableStates.add(captureTableState(deletedIds));
    validateDeletedRecordCount(testSparkDeltaTable.getDeltaLog(), 0, 0);
    assertEquals(228L, testSparkDeltaTable.getNumRows());

    // RESTORE adds back the files from before OPTIMIZE with their deletion vectors, without a
    // Remove action for those paths
    restoreToVersion(versionBeforeOptimize, testTableStates, deletedIds);
    validateDeletedRecordCount(testSparkDeltaTable.getDeltaLog(), 2, 22);
    assertEquals(228L, testSparkDeltaTable.getNumRows());

    // RESTORE to a version before the first DELETE removes the deletion vectors from files that are
    // not rewritten: a Remove with a deletion vector and an Add without one, for the same path
    restoreToVersion(versionBeforeFirstDelete, testTableStates, deletedIds);
    validateDeletedRecordCount(testSparkDeltaTable.getDeltaLog(), 0, 0);
    assertEquals(150L, testSparkDeltaTable.getNumRows());

    DeltaConversionSource conversionSource =
        conversionSourceProvider.getConversionSourceInstance(tableConfig);

    // Get changes in incremental format.
    InstantsForIncrementalSync instantsForIncrementalSync =
        InstantsForIncrementalSync.builder()
            .lastSyncInstant(Instant.ofEpochMilli(timestamp1))
            .build();
    CommitsBacklog<Long> commitsBacklog =
        conversionSource.getCommitsBacklog(instantsForIncrementalSync);
    for (Long version : commitsBacklog.getCommitsToProcess()) {
      TableChange tableChange = conversionSource.getTableChangeForCommit(version);
      allTableChanges.add(tableChange);
    }

    List<List<String>> allActiveDataFilePaths =
        testTableStates.stream()
            .map(s -> s.activeFiles)
            .map(Map::keySet)
            .map(ArrayList::new)
            .collect(Collectors.toList());
    ValidationTestHelper.validateTableChanges(allActiveDataFilePaths, allTableChanges);

    validateDeletionVectorsInTableChanges(testTableStates, allTableChanges);

    // deletion vectors added and removed by each commit after the first insert
    List<List<Integer>> expectedDeletionVectorCounts =
        Arrays.asList(
            Arrays.asList(0, 0), // insert
            Arrays.asList(0, 0), // upsert (copy-on-write in Delta 2.4)
            Arrays.asList(0, 0), // insert
            Arrays.asList(2, 0), // DELETE from two files
            Arrays.asList(0, 0), // insert
            Arrays.asList(1, 1), // DELETE again from one of them: its deletion vector is replaced
            Arrays.asList(0, 0), // insert
            Arrays.asList(0, 2), // OPTIMIZE
            Arrays.asList(2, 0), // RESTORE to before OPTIMIZE
            Arrays.asList(0, 2)); // RESTORE to before the first DELETE
    assertEquals(
        expectedDeletionVectorCounts,
        allTableChanges.stream()
            .map(
                change ->
                    Arrays.asList(
                        change.getFilesDiff().deletionVectorsAdded().size(),
                        change.getFilesDiff().deletionVectorsRemoved().size()))
            .collect(Collectors.toList()));
  }

  @Test
  public void testDeletionVectorsInPartitionedTable() {
    createTableWithDeletionVectors("level");
    List<TableState> testTableStates = new ArrayList<>();
    Set<Integer> deletedIds = new HashSet<>();
    List<Row> rows = testSparkDeltaTable.insertRows(100);
    Long timestamp1 = testSparkDeltaTable.getLastCommitTimestamp();
    testTableStates.add(captureTableState(deletedIds));

    // one DELETE across partitions stores the deletion vectors of several files in one file
    deleteRows(rows.subList(0, 30), deletedIds);
    TableState afterDelete = captureTableState(deletedIds);
    testTableStates.add(afterDelete);
    List<DeletionVectorDescriptor> deletionVectors =
        afterDelete.activeFiles.values().stream()
            .map(AddFile::deletionVector)
            .filter(deletionVector -> deletionVector != null)
            .collect(Collectors.toList());
    assertTrue(deletionVectors.size() > 1);
    assertEquals(
        1,
        deletionVectors.stream()
            .map(deletionVector -> deletionVector.absolutePath(tablePath()))
            .distinct()
            .count());

    deleteRows(rows.subList(30, 40), deletedIds);
    testTableStates.add(captureTableState(deletedIds));
    assertEquals(60L, testSparkDeltaTable.getNumRows());

    DeltaConversionSource conversionSource =
        conversionSourceProvider.getConversionSourceInstance(tableConfig);
    CommitsBacklog<Long> commitsBacklog =
        conversionSource.getCommitsBacklog(
            InstantsForIncrementalSync.builder()
                .lastSyncInstant(Instant.ofEpochMilli(timestamp1))
                .build());
    List<TableChange> allTableChanges = new ArrayList<>();
    for (Long version : commitsBacklog.getCommitsToProcess()) {
      allTableChanges.add(conversionSource.getTableChangeForCommit(version));
    }
    ValidationTestHelper.validateTableChanges(
        testTableStates.stream()
            .map(state -> new ArrayList<>(state.activeFiles.keySet()))
            .collect(Collectors.toList()),
        allTableChanges);
    validateDeletionVectorsInTableChanges(testTableStates, allTableChanges);
  }

  /**
   * The targets do not use deletion vectors yet. A source that now reports them, in snapshots and
   * in incremental changes, must not make any target fail, and the Iceberg target must keep the
   * same data files as the source.
   */
  @Test
  public void testTargetsIgnoreDeletionVectors() {
    createTableWithDeletionVectors(null);
    List<Row> rows = testSparkDeltaTable.insertRows(50);
    List<Row> rows1 = testSparkDeltaTable.insertRows(50);
    // the deletion vectors of both files are stored in one file
    testSparkDeltaTable.deleteRows(Arrays.asList(rows.get(3), rows1.get(4), rows1.get(7)));
    validateDeletedRecordCount(testSparkDeltaTable.getDeltaLog(), 2, 3);

    ConversionController conversionController = new ConversionController(new Configuration());
    // first sync: a snapshot with deletion vectors
    syncAndValidateTargets(conversionController, SyncMode.FULL);

    // a deletion vector replaced
    testSparkDeltaTable.deleteRows(rows1.subList(10, 12));
    syncAndValidateTargets(conversionController, SyncMode.INCREMENTAL);

    // deletion vectors removed with their data files
    testSparkDeltaTable.runCompaction();
    syncAndValidateTargets(conversionController, SyncMode.INCREMENTAL);

    // a snapshot with a deletion vector, onto targets that already exist
    testSparkDeltaTable.deleteRows(rows.subList(20, 22));
    validateDeletedRecordCount(testSparkDeltaTable.getDeltaLog(), 1, 2);
    syncAndValidateTargets(conversionController, SyncMode.FULL);
  }

  private void syncAndValidateTargets(ConversionController conversionController, SyncMode mode) {
    List<String> targetFormats = Arrays.asList(TableFormat.ICEBERG, TableFormat.HUDI);
    ConversionConfig conversionConfig =
        ConversionConfig.builder()
            .sourceTable(tableConfig)
            .targetTables(
                targetFormats.stream()
                    .map(
                        format ->
                            TargetTable.builder()
                                .name(testSparkDeltaTable.getTableName())
                                .formatName(format)
                                .basePath(testSparkDeltaTable.getBasePath())
                                .build())
                    .collect(Collectors.toList()))
            .syncMode(mode)
            .build();
    Map<String, SyncResult> results =
        conversionController.sync(conversionConfig, conversionSourceProvider);
    for (String format : targetFormats) {
      SyncResult result = results.get(format);
      assertEquals(
          SyncStatusCode.SUCCESS,
          result.getTableFormatSyncStatus().getStatusCode(),
          format + " " + mode + " sync: " + result.getErrorMessage());
      assertEquals(mode, result.getMode(), format + " sync mode");
    }

    Table icebergTable =
        new HadoopTables(new Configuration()).load(testSparkDeltaTable.getBasePath());
    List<String> icebergDataFiles = new ArrayList<>();
    try (CloseableIterable<FileScanTask> tasks = icebergTable.newScan().planFiles()) {
      tasks.forEach(task -> icebergDataFiles.add(task.file().path().toString()));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    List<String> deltaDataFiles = new ArrayList<>(captureActiveFiles().keySet());
    icebergDataFiles.replaceAll(path -> path.replaceFirst("file:///", "file:/"));
    deltaDataFiles.replaceAll(path -> path.replaceFirst("file:///", "file:/"));
    Collections.sort(icebergDataFiles);
    Collections.sort(deltaDataFiles);
    assertEquals(deltaDataFiles, icebergDataFiles);
  }

  private void createTableWithDeletionVectors(String partitionField) {
    String tableName = GenericTable.getTableName();
    testSparkDeltaTable =
        new TestSparkDeltaTable(tableName, tempDir, sparkSession, partitionField, false);
    tableConfig =
        SourceTable.builder()
            .name(testSparkDeltaTable.getTableName())
            .basePath(testSparkDeltaTable.getBasePath())
            .formatName(TableFormat.DELTA)
            .build();

    // enable deletion vectors for the test table
    testSparkDeltaTable
        .getSparkSession()
        .sql(
            "ALTER TABLE "
                + tableName
                + " SET TBLPROPERTIES ('delta.enableDeletionVectors' = true)");
  }

  private void restoreToVersion(
      long version, List<TableState> testTableStates, Set<Integer> deletedIds) {
    testSparkDeltaTable.getDeltaTable().restoreToVersion(version);
    TableState restoredState =
        testTableStates.stream().filter(state -> state.version == version).findFirst().get();
    deletedIds.clear();
    deletedIds.addAll(restoredState.deletedIds);
    testTableStates.add(captureTableState(deletedIds));
  }

  private void deleteRows(List<Row> rowsToDelete, Set<Integer> deletedIds) {
    testSparkDeltaTable.deleteRows(rowsToDelete);
    rowsToDelete.forEach(row -> deletedIds.add(row.getInt(0)));
  }

  private TableState captureTableState(Set<Integer> deletedIds) {
    TableState state =
        new TableState(testSparkDeltaTable.getVersion(), captureActiveFiles(), deletedIds);
    validateSnapshot(state);
    return state;
  }

  private Map<String, AddFile> captureActiveFiles() {
    return testSparkDeltaTable.getAllActiveFilesInfo().stream()
        .collect(
            Collectors.toMap(
                file -> getAddFileAbsolutePath(file, testSparkDeltaTable.getBasePath()),
                Function.identity()));
  }

  /**
   * Checks the snapshot of the table as of {@code state}: its data files, and a deletion vector
   * next to each data file that has one in Delta, with the right ordinals. A data file keeps its
   * physical record count.
   */
  private void validateSnapshot(TableState state) {
    InternalSnapshot internalSnapshot =
        conversionSourceProvider.getConversionSourceInstance(tableConfig).getCurrentSnapshot();
    ValidationTestHelper.validateSnapshot(
        internalSnapshot, new ArrayList<>(state.activeFiles.keySet()));

    Map<String, InternalDeletionVector> deletionVectors = new HashMap<>();
    for (PartitionFileGroup group : internalSnapshot.getPartitionedDataFiles()) {
      Set<String> dataFilePathsInGroup =
          group.getDataFiles().stream()
              .map(InternalFile::getPhysicalPath)
              .collect(Collectors.toSet());
      for (InternalDeletionVector deletionVector : group.getDeletionVectors()) {
        assertTrue(dataFilePathsInGroup.contains(deletionVector.getDataFilePath()));
        assertNull(deletionVectors.put(deletionVector.getDataFilePath(), deletionVector));
      }
      for (InternalDataFile dataFile : group.getDataFiles()) {
        if (state.activeFiles.get(dataFile.getPhysicalPath()).deletionVector() != null) {
          assertEquals(
              physicalIds(dataFile.getPhysicalPath()).size(),
              dataFile.getRecordCount(),
              "record count of " + dataFile.getPhysicalPath());
        }
      }
    }
    Map<String, DeletionVectorDescriptor> expected = new HashMap<>();
    state.activeFiles.forEach(
        (dataFilePath, file) -> {
          if (file.deletionVector() != null) {
            expected.put(dataFilePath, file.deletionVector());
          }
        });
    assertDeletionVectors(state, expected, deletionVectors);
  }

  private void validateDeletionVectorsInTableChanges(
      List<TableState> testTableStates, List<TableChange> allTableChanges) {
    assertEquals(
        testTableStates.size() - 1,
        allTableChanges.size(),
        "Number of table changes should be equal to number of commits - 1");

    for (int i = 0; i < allTableChanges.size(); i++) {
      TableState stateBeforeCommit = testTableStates.get(i);
      TableState stateAfterCommit = testTableStates.get(i + 1);
      InternalFilesDiff filesDiff = allTableChanges.get(i).getFilesDiff();
      // every deletion vector that is new in this commit is in the files added
      assertDeletionVectors(
          stateAfterCommit,
          changedDeletionVectors(stateAfterCommit, stateBeforeCommit),
          deletionVectorsByDataFile(filesDiff.getFilesAdded()));
      // every deletion vector that this commit retires, because its data file was removed or it
      // was replaced, is in the files removed
      assertDeletionVectors(
          stateBeforeCommit,
          changedDeletionVectors(stateBeforeCommit, stateAfterCommit),
          deletionVectorsByDataFile(filesDiff.getFilesRemoved()));
    }
  }

  /**
   * Returns the deletion vectors of {@code state}, by data file path, that {@code otherState} does
   * not have for the same data file.
   */
  private static Map<String, DeletionVectorDescriptor> changedDeletionVectors(
      TableState state, TableState otherState) {
    Map<String, DeletionVectorDescriptor> changed = new HashMap<>();
    state.activeFiles.forEach(
        (dataFilePath, file) -> {
          DeletionVectorDescriptor deletionVector = file.deletionVector();
          if (deletionVector == null) {
            return;
          }
          AddFile otherFile = otherState.activeFiles.get(dataFilePath);
          DeletionVectorDescriptor otherDeletionVector =
              otherFile == null ? null : otherFile.deletionVector();
          if (otherDeletionVector == null
              || !otherDeletionVector.uniqueId().equals(deletionVector.uniqueId())) {
            changed.put(dataFilePath, deletionVector);
          }
        });
    return changed;
  }

  private static Map<String, InternalDeletionVector> deletionVectorsByDataFile(
      Set<? extends InternalFile> files) {
    return files.stream()
        .filter(InternalDeletionVector.class::isInstance)
        .map(InternalDeletionVector.class::cast)
        .collect(Collectors.toMap(InternalDeletionVector::getDataFilePath, Function.identity()));
  }

  private void assertDeletionVectors(
      TableState state,
      Map<String, DeletionVectorDescriptor> expected,
      Map<String, InternalDeletionVector> actual) {
    assertEquals(expected.keySet(), actual.keySet());
    expected.forEach(
        (dataFilePath, descriptor) ->
            assertDeletionVector(state, dataFilePath, descriptor, actual.get(dataFilePath)));
  }

  private void assertDeletionVector(
      TableState state,
      String dataFilePath,
      DeletionVectorDescriptor descriptor,
      InternalDeletionVector actual) {
    assertNotNull(actual);
    assertEquals(dataFilePath, actual.getDataFilePath());
    assertEquals(
        descriptor.absolutePath(tablePath()).toString(),
        actual.getPhysicalPath(),
        "physical path of the deletion vector of " + dataFilePath);
    assertEquals(descriptor.sizeInBytes(), actual.getFileSizeBytes());
    assertEquals(descriptor.cardinality(), actual.getRecordCount());
    assertEquals(descriptor.uniqueId(), actual.getSourceIdentifier());

    long[] ordinals = toArray(actual.ordinalsIterator());
    assertEquals(descriptor.cardinality(), ordinals.length);
    // the same positions delta-core reads for the descriptor
    assertArrayEquals(readWithDeltaCore(descriptor), ordinals);
    // the positions of the deleted ids in the data file
    assertArrayEquals(
        expectedOrdinals(dataFilePath, state.deletedIds),
        ordinals,
        "deleted ordinals of " + dataFilePath);
  }

  private long[] readWithDeltaCore(DeletionVectorDescriptor descriptor) {
    return new HadoopFileSystemDVStore(sparkSession.sparkContext().hadoopConfiguration())
        .read(descriptor, tablePath())
        .values();
  }

  private long[] expectedOrdinals(String dataFilePath, Set<Integer> deletedIds) {
    List<Integer> ids = physicalIds(dataFilePath);
    return IntStream.range(0, ids.size())
        .filter(position -> deletedIds.contains(ids.get(position)))
        .asLongStream()
        .toArray();
  }

  private List<Integer> physicalIds(String dataFilePath) {
    return physicalIdsByDataFile.computeIfAbsent(
        dataFilePath,
        path ->
            sparkSession.read().parquet(path).select("id").collectAsList().stream()
                .map(row -> row.getInt(0))
                .collect(Collectors.toList()));
  }

  private static long[] toArray(PrimitiveIterator.OfLong iterator) {
    LongStream.Builder builder = LongStream.builder();
    iterator.forEachRemaining((long ordinal) -> builder.add(ordinal));
    return builder.build().toArray();
  }

  private org.apache.hadoop.fs.Path tablePath() {
    return new org.apache.hadoop.fs.Path(testSparkDeltaTable.getBasePath());
  }

  private static String getAddFileAbsolutePath(AddFile file, String tableBasePath) {
    String filePath = file.path();
    if (filePath.startsWith(tableBasePath)) {
      return filePath;
    }
    return Paths.get(tableBasePath, file.path()).toString();
  }

  private void validateDeletedRecordCount(
      DeltaLog deltaLog, int deleteVectorFileCount, int deletionRecordCount) {
    List<AddFile> allFiles =
        deltaLog
            .getSnapshotAt(deltaLog.snapshot().version(), Option.empty())
            .allFiles()
            .collectAsList();
    List<AddFile> filesWithDeletionVectors =
        allFiles.stream().filter(f -> f.deletionVector() != null).collect(Collectors.toList());

    assertEquals(deleteVectorFileCount, filesWithDeletionVectors.size());
    assertEquals(
        deletionRecordCount,
        filesWithDeletionVectors.stream()
            .collect(Collectors.summarizingLong(AddFile::numDeletedRecords))
            .getSum());
  }
}
