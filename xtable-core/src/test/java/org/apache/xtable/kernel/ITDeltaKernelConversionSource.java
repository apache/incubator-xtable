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
 
package org.apache.xtable.kernel;

import static org.apache.xtable.testutil.ITTestUtils.validateTable;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.hadoop.conf.Configuration;
import org.apache.spark.serializer.KryoSerializer;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import io.delta.kernel.Snapshot;
import io.delta.kernel.Table;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;

import org.apache.xtable.GenericTable;
import org.apache.xtable.TestSparkDeltaTable;
import org.apache.xtable.ValidationTestHelper;
import org.apache.xtable.conversion.SourceTable;
import org.apache.xtable.model.CommitsBacklog;
import org.apache.xtable.model.InstantsForIncrementalSync;
import org.apache.xtable.model.InternalSnapshot;
import org.apache.xtable.model.InternalTable;
import org.apache.xtable.model.TableChange;
import org.apache.xtable.model.schema.InternalField;
import org.apache.xtable.model.schema.InternalPartitionField;
import org.apache.xtable.model.schema.InternalSchema;
import org.apache.xtable.model.schema.InternalType;
import org.apache.xtable.model.schema.PartitionTransformType;
import org.apache.xtable.model.stat.ColumnStat;
import org.apache.xtable.model.stat.PartitionValue;
import org.apache.xtable.model.stat.Range;
import org.apache.xtable.model.storage.DataLayoutStrategy;
import org.apache.xtable.model.storage.FileFormat;
import org.apache.xtable.model.storage.InternalDataFile;
import org.apache.xtable.model.storage.PartitionFileGroup;
import org.apache.xtable.model.storage.TableFormat;

public class ITDeltaKernelConversionSource {
  private static final InternalField COL1_INT_FIELD =
      InternalField.builder()
          .name("col1")
          .schema(
              InternalSchema.builder()
                  .name("int")
                  .dataType(InternalType.INT)
                  .isNullable(true)
                  .build())
          .defaultValue(InternalField.Constants.NULL_DEFAULT_VALUE)
          .build();

  private static final InternalField COL2_INT_FIELD =
      InternalField.builder()
          .name("col2")
          .schema(
              InternalSchema.builder()
                  .name("int")
                  .dataType(InternalType.INT)
                  .isNullable(true)
                  .build())
          .defaultValue(InternalField.Constants.NULL_DEFAULT_VALUE)
          .build();

  private static final InternalField COL3_STR_FIELD =
      InternalField.builder()
          .name("col3")
          .schema(
              InternalSchema.builder()
                  .name("int")
                  .dataType(InternalType.INT)
                  .isNullable(true)
                  .build())
          .defaultValue(InternalField.Constants.NULL_DEFAULT_VALUE)
          .build();
  private static final ColumnStat COL2_COLUMN_STAT =
      ColumnStat.builder()
          .field(COL2_INT_FIELD)
          .range(Range.vector(2, 2))
          .numNulls(0L)
          .numValues(1)
          .build();
  private static final ColumnStat COL1_COLUMN_STAT =
      ColumnStat.builder()
          .field(COL1_INT_FIELD)
          .range(Range.vector(1, 1))
          .numNulls(0L)
          .numValues(1)
          .build();

  private DeltaKernelConversionSourceProvider conversionSourceProvider;
  private static SparkSession sparkSession;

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

  @TempDir private static Path tempDir;

  @AfterAll
  public static void tearDownSparkSession() {
    if (sparkSession != null) {
      sparkSession.catalog().clearCache();
      sparkSession.stop();
    }
  }

  @BeforeEach
  void setUp() {
    Configuration hadoopConf = new Configuration();
    hadoopConf.set("fs.defaultFS", "file:///");

    conversionSourceProvider = new DeltaKernelConversionSourceProvider();
    conversionSourceProvider.init(hadoopConf);
  }

  @Test
  void getCurrentSnapshotNonPartitionedTest() throws URISyntaxException {
    // Table name
    final String tableName = GenericTable.getTableName();
    final Path basePath = tempDir.resolve(tableName);
    // Create table with a single row using Spark
    sparkSession.sql(
        "CREATE TABLE `"
            + tableName
            + "` USING DELTA LOCATION '"
            + basePath
            + "' AS SELECT * FROM VALUES (1, 2)");
    // Create Delta source
    SourceTable tableConfig =
        SourceTable.builder()
            .name(tableName)
            .basePath(basePath.toString())
            .formatName(TableFormat.DELTA)
            .build();
    DeltaKernelConversionSource conversionSource =
        conversionSourceProvider.getConversionSourceInstance(tableConfig);
    // Get current snapshot
    InternalSnapshot snapshot = conversionSource.getCurrentSnapshot();
    // Validate table
    List<InternalField> fields = Arrays.asList(COL1_INT_FIELD, COL2_INT_FIELD);
    validateTable(
        snapshot.getTable(),
        tableName,
        TableFormat.DELTA,
        InternalSchema.builder()
            .name("struct")
            .dataType(InternalType.RECORD)
            .fields(fields)
            .build(),
        DataLayoutStrategy.FLAT,
        "file://" + basePath,
        snapshot.getTable().getLatestMetadataPath(),
        Collections.emptyList());
    // Validate data files
    List<ColumnStat> columnStats = Arrays.asList(COL1_COLUMN_STAT, COL2_COLUMN_STAT);
    Assertions.assertEquals(1, snapshot.getPartitionedDataFiles().size());

    validatePartitionDataFiles(
        PartitionFileGroup.builder()
            .files(
                Collections.singletonList(
                    InternalDataFile.builder()
                        .physicalPath("file:/fake/path")
                        .fileFormat(FileFormat.APACHE_PARQUET)
                        .partitionValues(Collections.emptyList())
                        .fileSizeBytes(716)
                        .recordCount(1)
                        .columnStats(columnStats)
                        .build()))
            .partitionValues(Collections.emptyList())
            .build(),
        snapshot.getPartitionedDataFiles().get(0));
  }

  @Test
  void getCurrentTableTest() {
    // Table name
    final String tableName = GenericTable.getTableName();
    final Path basePath = tempDir.resolve(tableName);
    ;
    // Create table with a single row using Spark
    sparkSession.sql(
        "CREATE TABLE `"
            + tableName
            + "` USING DELTA LOCATION '"
            + basePath
            + "' AS SELECT * FROM VALUES (1, 2, 3)");
    // Create Delta source
    SourceTable tableConfig =
        SourceTable.builder()
            .name(tableName)
            .basePath(basePath.toString())
            .formatName(TableFormat.DELTA)
            .build();
    DeltaKernelConversionSource conversionSource =
        conversionSourceProvider.getConversionSourceInstance(tableConfig);
    // Get current table
    InternalTable internalTable = conversionSource.getCurrentTable();
    List<InternalField> fields = Arrays.asList(COL1_INT_FIELD, COL2_INT_FIELD, COL3_STR_FIELD);
    validateTable(
        internalTable,
        tableName,
        TableFormat.DELTA,
        InternalSchema.builder()
            .name("struct")
            .dataType(InternalType.RECORD)
            .fields(fields)
            .build(),
        DataLayoutStrategy.FLAT,
        "file://" + basePath,
        internalTable.getLatestMetadataPath(),
        Collections.emptyList());
  }

  @Test
  void getCurrentSnapshotPartitionedTest() throws URISyntaxException {
    // Table name
    final String tableName = GenericTable.getTableName();
    final Path basePath = tempDir.resolve(tableName);
    // Create table with a single row using Spark
    sparkSession.sql(
        "CREATE TABLE `"
            + tableName
            + "` USING DELTA PARTITIONED BY (part_col)\n"
            + "LOCATION '"
            + basePath
            + "' AS SELECT 'SingleValue' AS part_col, 1 AS col1, 2 AS col2");
    // Create Delta source
    SourceTable tableConfig =
        SourceTable.builder()
            .name(tableName)
            .basePath(basePath.toString())
            .formatName(TableFormat.DELTA)
            .build();
    DeltaKernelConversionSource conversionSource =
        conversionSourceProvider.getConversionSourceInstance(tableConfig);
    // Get current snapshot
    InternalSnapshot snapshot = conversionSource.getCurrentSnapshot();
    // Validate table
    InternalField partCol =
        InternalField.builder()
            .name("part_col")
            .schema(
                InternalSchema.builder()
                    .name("string")
                    .dataType(InternalType.STRING)
                    .isNullable(true)
                    .build())
            .defaultValue(InternalField.Constants.NULL_DEFAULT_VALUE)
            .build();
    List<InternalField> fields = Arrays.asList(partCol, COL1_INT_FIELD, COL2_INT_FIELD);
    validateTable(
        snapshot.getTable(),
        tableName,
        TableFormat.DELTA,
        InternalSchema.builder()
            .name("struct")
            .dataType(InternalType.RECORD)
            .fields(fields)
            .build(),
        DataLayoutStrategy.HIVE_STYLE_PARTITION,
        "file://" + basePath,
        snapshot.getTable().getLatestMetadataPath(),
        Collections.singletonList(
            InternalPartitionField.builder()
                .sourceField(partCol)
                .transformType(PartitionTransformType.VALUE)
                .build()));
    // Validate data files
    List<ColumnStat> columnStats = Arrays.asList(COL1_COLUMN_STAT, COL2_COLUMN_STAT);
    Assertions.assertEquals(1, snapshot.getPartitionedDataFiles().size());
    List<PartitionValue> partitionValue =
        Collections.singletonList(
            PartitionValue.builder()
                .partitionField(
                    InternalPartitionField.builder()
                        .sourceField(partCol)
                        .transformType(PartitionTransformType.VALUE)
                        .build())
                .range(Range.scalar("SingleValue"))
                .build());
    validatePartitionDataFiles(
        PartitionFileGroup.builder()
            .partitionValues(partitionValue)
            .files(
                Collections.singletonList(
                    InternalDataFile.builder()
                        .physicalPath("file:/fake/path")
                        .fileFormat(FileFormat.APACHE_PARQUET)
                        .partitionValues(partitionValue)
                        .fileSizeBytes(716)
                        .recordCount(1)
                        .columnStats(columnStats)
                        .build()))
            .build(),
        snapshot.getPartitionedDataFiles().get(0));
  }

  @Test
  void getCurrentSnapshotKeepsPartitionColumnOrderTest() {
    // The partition columns are declared in a different order than in the schema.
    final String tableName = GenericTable.getTableName();
    final Path basePath = tempDir.resolve(tableName);
    sparkSession.sql(
        "CREATE TABLE `"
            + tableName
            + "` (id INT, a INT, b STRING) USING DELTA PARTITIONED BY (b, a) LOCATION '"
            + basePath
            + "'");
    sparkSession.sql("INSERT INTO TABLE `" + tableName + "` VALUES (1, 10, 'x')");

    InternalSnapshot snapshot = getConversionSource(tableName, basePath).getCurrentSnapshot();

    List<InternalPartitionField> partitionFields = snapshot.getTable().getPartitioningFields();
    assertEquals(
        Arrays.asList("b", "a"),
        partitionFields.stream()
            .map(field -> field.getSourceField().getName())
            .collect(Collectors.toList()));
    assertEquals(
        Arrays.asList(
            PartitionValue.builder()
                .partitionField(partitionFields.get(0))
                .range(Range.scalar("x"))
                .build(),
            PartitionValue.builder()
                .partitionField(partitionFields.get(1))
                .range(Range.scalar(10))
                .build()),
        snapshot.getPartitionedDataFiles().get(0).getPartitionValues());
  }

  @Test
  void getCurrentSnapshotColumnMappingStatsTest() {
    // Column mapping enabled after data exists keeps a as the physical name of a. After renaming a
    // to a_old and re-adding a, a_old has physical name a and the new a has a col-<uuid> name.
    final String tableName = GenericTable.getTableName();
    final Path basePath = tempDir.resolve(tableName);
    sparkSession.sql(
        "CREATE TABLE `" + tableName + "` (id INT, a INT) USING DELTA LOCATION '" + basePath + "'");
    sparkSession.sql("INSERT INTO TABLE `" + tableName + "` VALUES (1, 10), (2, 20)");
    sparkSession.sql(
        "ALTER TABLE `"
            + tableName
            + "` SET TBLPROPERTIES ('delta.minReaderVersion'='2',"
            + " 'delta.minWriterVersion'='5', 'delta.columnMapping.mode'='name')");
    sparkSession.sql("ALTER TABLE `" + tableName + "` RENAME COLUMN a TO a_old");
    sparkSession.sql("ALTER TABLE `" + tableName + "` ADD COLUMNS (a INT)");
    sparkSession.sql("INSERT INTO TABLE `" + tableName + "` VALUES (3, 30, 300)");
    DeltaKernelConversionSource conversionSource = getConversionSource(tableName, basePath);

    InternalSnapshot snapshot = conversionSource.getCurrentSnapshot();

    List<InternalField> fields = snapshot.getTable().getReadSchema().getFields();
    assertEquals(
        Arrays.asList("id", "a_old", "a"),
        fields.stream().map(InternalField::getName).collect(Collectors.toList()));
    InternalField id = fields.get(0);
    InternalField aOld = fields.get(1);
    InternalField a = fields.get(2);
    assertEquals("a", aOld.getStorageName());
    assertTrue(a.getStorageName().startsWith("col-"));
    Map<Long, List<ColumnStat>> columnStatsByRecordCount = columnStatsByRecordCount(snapshot);
    assertEquals(2, columnStatsByRecordCount.size());
    // The file written before a was re-added has no stats for the new a.
    assertEquals(
        Arrays.asList(columnStat(id, 1, 2, 0, 2), columnStat(aOld, 10, 20, 0, 2)),
        columnStatsByRecordCount.get(2L));
    assertEquals(
        Arrays.asList(
            columnStat(id, 3, 3, 0, 1),
            columnStat(aOld, 30, 30, 0, 1),
            columnStat(a, 300, 300, 0, 1)),
        columnStatsByRecordCount.get(1L));
  }

  @ParameterizedTest
  @MethodSource("testWithPartitionToggle")
  public void testInsertsUpsertsAndDeletes(boolean isPartitioned) {
    String tableName = GenericTable.getTableName();
    TestSparkDeltaTable testSparkDeltaTable =
        new TestSparkDeltaTable(
            tableName, tempDir, sparkSession, isPartitioned ? "yearOfBirth" : null, false);
    List<List<String>> allActiveFiles = new ArrayList<>();
    List<TableChange> allTableChanges = new ArrayList<>();
    List<Row> rows = testSparkDeltaTable.insertRows(50);
    Long timestamp1 = testSparkDeltaTable.getLastCommitTimestamp();
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());

    testSparkDeltaTable.insertRows(50);
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());

    testSparkDeltaTable.upsertRows(rows.subList(0, 20));
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());

    testSparkDeltaTable.insertRows(50);
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());

    testSparkDeltaTable.insertRows(50);
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());
    SourceTable tableConfig =
        SourceTable.builder()
            .name(testSparkDeltaTable.getTableName())
            .basePath(testSparkDeltaTable.getBasePath())
            .formatName(TableFormat.DELTA)
            .build();
    DeltaKernelConversionSource conversionSource =
        conversionSourceProvider.getConversionSourceInstance(tableConfig);
    assertEquals(200L, testSparkDeltaTable.getNumRows());
    InternalSnapshot internalSnapshot = conversionSource.getCurrentSnapshot();

    if (isPartitioned) {
      validateDeltaPartitioning(internalSnapshot);
    }
    ValidationTestHelper.validateSnapshot(
        internalSnapshot, allActiveFiles.get(allActiveFiles.size() - 1));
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
    ValidationTestHelper.validateTableChanges(allActiveFiles, allTableChanges);
  }

  @Test
  void testGetCommitsBacklogWithNoNewCommits() {
    String tableName = GenericTable.getTableName();
    TestSparkDeltaTable testSparkDeltaTable =
        new TestSparkDeltaTable(tableName, tempDir, sparkSession, null, false);
    testSparkDeltaTable.insertRows(50);

    SourceTable tableConfig =
        SourceTable.builder()
            .name(testSparkDeltaTable.getTableName())
            .basePath(testSparkDeltaTable.getBasePath())
            .formatName(TableFormat.DELTA)
            .build();
    DeltaKernelConversionSource conversionSource =
        conversionSourceProvider.getConversionSourceInstance(tableConfig);

    CommitsBacklog<Long> commitsBacklog =
        conversionSource.getCommitsBacklog(
            InstantsForIncrementalSync.builder()
                .lastSyncInstant(Instant.ofEpochMilli(testSparkDeltaTable.getLastCommitTimestamp()))
                .build());

    assertTrue(commitsBacklog.getCommitsToProcess().isEmpty());
  }

  @Test
  void testNestedColumnStats() {
    final String tableName = GenericTable.getTableName();
    final Path basePath = tempDir.resolve(tableName);
    sparkSession.sql(
        "CREATE TABLE `"
            + tableName
            + "` (id INT, nested STRUCT<name: STRING, score: INT>) USING DELTA LOCATION '"
            + basePath
            + "'");
    sparkSession.sql(
        "INSERT INTO TABLE `"
            + tableName
            + "` VALUES (1, named_struct('name', 'a', 'score', 10)),"
            + " (2, named_struct('name', 'b', 'score', NULL))");
    Engine engine = DefaultEngine.create(new Configuration());
    long timestamp1 =
        Table.forPath(engine, basePath.toString()).getLatestSnapshot(engine).getTimestamp(engine);
    sparkSession.sql(
        "INSERT INTO TABLE `"
            + tableName
            + "` VALUES (3, named_struct('name', 'c', 'score', 30)),"
            + " (4, named_struct('name', NULL, 'score', 40)),"
            + " (5, named_struct('name', 'd', 'score', 50))");
    DeltaKernelConversionSource conversionSource = getConversionSource(tableName, basePath);

    // The snapshot read goes through DeltaKernelDataFileExtractor.
    InternalSnapshot snapshot = conversionSource.getCurrentSnapshot();
    Map<String, InternalField> fieldsByPath =
        snapshot.getTable().getReadSchema().getAllFields().stream()
            .collect(Collectors.toMap(InternalField::getPath, field -> field));
    InternalField id = fieldsByPath.get("id");
    InternalField name = fieldsByPath.get("nested.name");
    InternalField score = fieldsByPath.get("nested.score");
    List<ColumnStat> secondFileStats =
        Arrays.asList(
            columnStat(id, 3, 5, 0, 3),
            columnStat(name, "c", "d", 1, 3),
            columnStat(score, 30, 50, 0, 3));
    Map<Long, List<ColumnStat>> columnStatsByRecordCount = columnStatsByRecordCount(snapshot);
    assertEquals(2, columnStatsByRecordCount.size());
    assertEquals(
        Arrays.asList(
            columnStat(id, 1, 2, 0, 2),
            columnStat(name, "a", "b", 0, 2),
            columnStat(score, 10, 10, 1, 2)),
        columnStatsByRecordCount.get(2L));
    assertEquals(secondFileStats, columnStatsByRecordCount.get(3L));

    // The incremental read goes through DeltaKernelConversionSource#getTableChangeForCommit.
    CommitsBacklog<Long> commitsBacklog =
        conversionSource.getCommitsBacklog(
            InstantsForIncrementalSync.builder()
                .lastSyncInstant(Instant.ofEpochMilli(timestamp1))
                .build());
    assertEquals(1, commitsBacklog.getCommitsToProcess().size());
    TableChange tableChange =
        conversionSource.getTableChangeForCommit(commitsBacklog.getCommitsToProcess().get(0));
    Set<InternalDataFile> addedFiles = tableChange.getFilesDiff().dataFilesAdded();
    assertEquals(1, addedFiles.size());
    assertEquals(secondFileStats, addedFiles.iterator().next().getColumnStats());
  }

  @Test
  public void testsShowingVacuumHasNoEffectOnIncrementalSync() {
    boolean isPartitioned = true;
    String tableName = GenericTable.getTableName();
    TestSparkDeltaTable testSparkDeltaTable =
        new TestSparkDeltaTable(
            tableName, tempDir, sparkSession, isPartitioned ? "yearOfBirth" : null, false);
    // Insert 50 rows to 2018 partition.
    List<Row> commit1Rows = testSparkDeltaTable.insertRowsForPartition(50, 2018);
    Long timestamp1 = testSparkDeltaTable.getLastCommitTimestamp();
    SourceTable tableConfig =
        SourceTable.builder()
            .name(testSparkDeltaTable.getTableName())
            .basePath(testSparkDeltaTable.getBasePath())
            .formatName(TableFormat.DELTA)
            .build();
    DeltaKernelConversionSource conversionSource =
        conversionSourceProvider.getConversionSourceInstance(tableConfig);
    InternalSnapshot snapshotAfterCommit1 = conversionSource.getCurrentSnapshot();
    List<String> allActivePaths = ValidationTestHelper.getAllFilePaths(snapshotAfterCommit1);
    assertEquals(1, allActivePaths.size());
    String activePathAfterCommit1 = allActivePaths.get(0);

    // Upsert all rows inserted before, so all files are replaced.
    testSparkDeltaTable.upsertRows(commit1Rows.subList(0, 50));

    // Insert 50 rows to different (2020) partition.
    testSparkDeltaTable.insertRowsForPartition(50, 2020);

    InstantsForIncrementalSync instantsForIncrementalSync =
        InstantsForIncrementalSync.builder()
            .lastSyncInstant(Instant.ofEpochMilli(timestamp1))
            .build();
    conversionSource = conversionSourceProvider.getConversionSourceInstance(tableConfig);
    CommitsBacklog<Long> instantCurrentCommitState =
        conversionSource.getCommitsBacklog(instantsForIncrementalSync);
    assertTrue(conversionSource.isIncrementalSyncSafeFrom(Instant.ofEpochMilli(timestamp1)));
    //        // Table doesn't have instant of this older commit, hence it is not safe.
    Instant instantAsOfHourAgo = Instant.now().minus(1, ChronoUnit.HOURS);
    assertFalse(conversionSource.isIncrementalSyncSafeFrom(instantAsOfHourAgo));
  }

  @ParameterizedTest
  @MethodSource("testWithPartitionToggle")
  public void testAddColumns(boolean isPartitioned) {
    String tableName = GenericTable.getTableName();
    TestSparkDeltaTable testSparkDeltaTable =
        new TestSparkDeltaTable(
            tableName, tempDir, sparkSession, isPartitioned ? "yearOfBirth" : null, true);
    List<List<String>> allActiveFiles = new ArrayList<>();
    List<TableChange> allTableChanges = new ArrayList<>();
    List<Row> rows = testSparkDeltaTable.insertRows(50);
    Long timestamp1 = testSparkDeltaTable.getLastCommitTimestamp();
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());

    testSparkDeltaTable.insertRows(50);
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());

    testSparkDeltaTable.insertRows(50);
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());

    SourceTable tableConfig =
        SourceTable.builder()
            .name(testSparkDeltaTable.getTableName())
            .basePath(testSparkDeltaTable.getBasePath())
            .formatName(TableFormat.DELTA)
            .build();
    DeltaKernelConversionSource conversionSource =
        conversionSourceProvider.getConversionSourceInstance(tableConfig);
    assertEquals(150L, testSparkDeltaTable.getNumRows());
    InternalSnapshot internalSnapshot = conversionSource.getCurrentSnapshot();
    if (isPartitioned) {
      validateDeltaPartitioning(internalSnapshot);
    }
    ValidationTestHelper.validateSnapshot(
        internalSnapshot, allActiveFiles.get(allActiveFiles.size() - 1));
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
    ValidationTestHelper.validateTableChanges(allActiveFiles, allTableChanges);
  }

  @Test
  public void testDropPartition() {
    String tableName = GenericTable.getTableName();
    TestSparkDeltaTable testSparkDeltaTable =
        new TestSparkDeltaTable(tableName, tempDir, sparkSession, "yearOfBirth", false);
    List<List<String>> allActiveFiles = new ArrayList<>();
    List<TableChange> allTableChanges = new ArrayList<>();

    List<Row> rows = testSparkDeltaTable.insertRows(50);
    Long timestamp1 = testSparkDeltaTable.getLastCommitTimestamp();
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());

    List<Row> rows1 = testSparkDeltaTable.insertRows(50);
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());

    List<Row> allRows = new ArrayList<>();
    allRows.addAll(rows);
    allRows.addAll(rows1);

    Map<Integer, List<Row>> rowsByPartition = testSparkDeltaTable.getRowsByPartition(allRows);
    Integer partitionValueToDelete = rowsByPartition.keySet().stream().findFirst().get();
    testSparkDeltaTable.deletePartition(partitionValueToDelete);
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());

    // Insert few records for deleted partition again to make it interesting.
    testSparkDeltaTable.insertRowsForPartition(20, partitionValueToDelete);
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());

    SourceTable tableConfig =
        SourceTable.builder()
            .name(testSparkDeltaTable.getTableName())
            .basePath(testSparkDeltaTable.getBasePath())
            .formatName(TableFormat.DELTA)
            .build();
    DeltaKernelConversionSource conversionSource =
        conversionSourceProvider.getConversionSourceInstance(tableConfig);
    assertEquals(
        120 - rowsByPartition.get(partitionValueToDelete).size(), testSparkDeltaTable.getNumRows());
    InternalSnapshot internalSnapshot = conversionSource.getCurrentSnapshot();

    validateDeltaPartitioning(internalSnapshot);
    ValidationTestHelper.validateSnapshot(
        internalSnapshot, allActiveFiles.get(allActiveFiles.size() - 1));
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
    ValidationTestHelper.validateTableChanges(allActiveFiles, allTableChanges);
  }

  @Test
  void testConvertFromDeltaPartitionSinglePartition() {
    // Mock the partition schema
    Configuration hadoopConf = new Configuration();
    Engine engine = DefaultEngine.create(hadoopConf);
    final String tableName = GenericTable.getTableName();
    final Path basePath = tempDir.resolve(tableName);
    // Create table with a single row using Spark
    sparkSession.sql(
        "CREATE TABLE `"
            + tableName
            + "` USING DELTA PARTITIONED BY (part_col)\n"
            + "LOCATION '"
            + basePath
            + "' AS SELECT 'SingleValue' AS part_col, 1 AS col1, 2 AS col2");
    // Create Delta source
    SourceTable tableConfig =
        SourceTable.builder()
            .name(tableName)
            .basePath(basePath.toString())
            .formatName(TableFormat.DELTA)
            .build();
    DeltaKernelSchemaExtractor schemaExtractor = DeltaKernelSchemaExtractor.getInstance();
    Table table = Table.forPath(engine, basePath.toString());
    Snapshot snapshot = table.getLatestSnapshot(engine);
    io.delta.kernel.types.StructType schema = snapshot.getSchema();
    InternalSchema internalSchema = schemaExtractor.toInternalSchema(schema);
    // Get partition columns);
    StructType fullSchema = snapshot.getSchema(); // The full table schema
    List<String> partitionColumns = snapshot.getPartitionColumnNames(); // List<String>
    List<StructField> partitionFields_strfld =
        fullSchema.fields().stream()
            .filter(field -> partitionColumns.contains(field.getName()))
            .collect(Collectors.toList());
    StructType partitionSchema = new StructType(partitionFields_strfld);
    List<InternalPartitionField> partitionFields =
        DeltaKernelPartitionExtractor.getInstance()
            .convertFromDeltaPartitionFormat(internalSchema, partitionSchema);
    assertNotNull(partitionFields, "Partition fields should not be null");
    assertEquals(1, partitionFields.size(), "Should have exactly one partition field");
    InternalPartitionField partColPartition = partitionFields.get(0);
    assertEquals(
        PartitionTransformType.VALUE,
        partColPartition.getTransformType(),
        "Partition transform type should be VALUE");
    List<String> expectedPartitionFieldNames = Collections.singletonList("part_col");
    assertEquals(
        expectedPartitionFieldNames,
        Collections.singletonList(partitionFields.get(0).getSourceField().getName()),
        "Partition field names should match expected");
    InternalField expectedSourceField =
        InternalField.builder()
            .name("part_col")
            .schema(
                InternalSchema.builder()
                    .name("string")
                    .dataType(InternalType.STRING)
                    .isNullable(true)
                    .build())
            .defaultValue(InternalField.Constants.NULL_DEFAULT_VALUE)
            .build();

    InternalPartitionField expectedPartitionField =
        InternalPartitionField.builder()
            .sourceField(expectedSourceField)
            .transformType(PartitionTransformType.VALUE)
            .build();
    assertEquals(
        Collections.singletonList(expectedPartitionField),
        partitionFields,
        "Partition field should match expected");
  }

  @ParameterizedTest
  @MethodSource("testWithPartitionToggle")
  public void testOptimizeAndClustering(boolean isPartitioned) {
    String tableName = GenericTable.getTableName();
    TestSparkDeltaTable testSparkDeltaTable =
        new TestSparkDeltaTable(
            tableName, tempDir, sparkSession, isPartitioned ? "yearOfBirth" : null, false);
    List<List<String>> allActiveFiles = new ArrayList<>();
    List<TableChange> allTableChanges = new ArrayList<>();
    List<Row> rows = testSparkDeltaTable.insertRows(50);
    Long timestamp1 = testSparkDeltaTable.getLastCommitTimestamp();
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());

    testSparkDeltaTable.insertRows(50);
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());

    testSparkDeltaTable.insertRows(50);
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());

    testSparkDeltaTable.runCompaction();
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());

    testSparkDeltaTable.insertRows(50);
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());

    testSparkDeltaTable.runClustering();
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());

    testSparkDeltaTable.insertRows(50);
    allActiveFiles.add(testSparkDeltaTable.getAllActiveFiles());

    SourceTable tableConfig =
        SourceTable.builder()
            .name(testSparkDeltaTable.getTableName())
            .basePath(testSparkDeltaTable.getBasePath())
            .formatName(TableFormat.DELTA)
            .build();
    DeltaKernelConversionSource conversionSource =
        conversionSourceProvider.getConversionSourceInstance(tableConfig);
    assertEquals(250L, testSparkDeltaTable.getNumRows());
    InternalSnapshot internalSnapshot = conversionSource.getCurrentSnapshot();
    if (isPartitioned) {
      validateDeltaPartitioning(internalSnapshot);
    }
    ValidationTestHelper.validateSnapshot(
        internalSnapshot, allActiveFiles.get(allActiveFiles.size() - 1));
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
    ValidationTestHelper.validateTableChanges(allActiveFiles, allTableChanges);
  }

  private void validateDeltaPartitioning(InternalSnapshot internalSnapshot) {
    List<InternalPartitionField> partitionFields =
        internalSnapshot.getTable().getPartitioningFields();
    assertEquals(1, partitionFields.size());
    InternalPartitionField partitionField = partitionFields.get(0);
    assertEquals("birthDate", partitionField.getSourceField().getName());
    assertEquals(PartitionTransformType.YEAR, partitionField.getTransformType());
  }

  private void validatePartitionDataFiles(
      PartitionFileGroup expectedPartitionFiles, PartitionFileGroup actualPartitionFiles)
      throws URISyntaxException {
    assertEquals(
        expectedPartitionFiles.getPartitionValues(), actualPartitionFiles.getPartitionValues());
    validateDataFiles(expectedPartitionFiles.getDataFiles(), actualPartitionFiles.getDataFiles());
  }

  private void validateDataFiles(
      List<InternalDataFile> expectedFiles, List<InternalDataFile> actualFiles)
      throws URISyntaxException {
    Assertions.assertEquals(expectedFiles.size(), actualFiles.size());
    for (int i = 0; i < expectedFiles.size(); i++) {
      InternalDataFile expected = expectedFiles.get(i);
      InternalDataFile actual = actualFiles.get(i);
      validatePropertiesDataFile(expected, actual);
    }
  }

  private static Stream<Arguments> testWithPartitionToggle() {
    return Stream.of(Arguments.of(false), Arguments.of(true));
  }

  private DeltaKernelConversionSource getConversionSource(String tableName, Path basePath) {
    SourceTable tableConfig =
        SourceTable.builder()
            .name(tableName)
            .basePath(basePath.toString())
            .formatName(TableFormat.DELTA)
            .build();
    return conversionSourceProvider.getConversionSourceInstance(tableConfig);
  }

  /** Returns the column stats of each data file in the snapshot, keyed by its record count. */
  private static Map<Long, List<ColumnStat>> columnStatsByRecordCount(InternalSnapshot snapshot) {
    return snapshot.getPartitionedDataFiles().stream()
        .flatMap(group -> group.getDataFiles().stream())
        .collect(
            Collectors.toMap(InternalDataFile::getRecordCount, InternalDataFile::getColumnStats));
  }

  private static ColumnStat columnStat(
      InternalField field, Object min, Object max, long numNulls, long numValues) {
    return ColumnStat.builder()
        .field(field)
        .range(Range.vector(min, max))
        .numNulls(numNulls)
        .numValues(numValues)
        .build();
  }

  private void validatePropertiesDataFile(InternalDataFile expected, InternalDataFile actual)
      throws URISyntaxException {
    assertTrue(
        Paths.get(new URI(actual.getPhysicalPath()).getPath()).isAbsolute(),
        () -> "path == " + actual.getPhysicalPath() + " is not absolute");
    Assertions.assertEquals(expected.getFileFormat(), actual.getFileFormat());
    Assertions.assertEquals(expected.getPartitionValues(), actual.getPartitionValues());
    Assertions.assertEquals(expected.getFileSizeBytes(), actual.getFileSizeBytes());
    Assertions.assertEquals(expected.getRecordCount(), actual.getRecordCount());
    Instant now = Instant.now();
    long minRange = now.minus(1, ChronoUnit.HOURS).toEpochMilli();
    long maxRange = now.toEpochMilli();
    assertTrue(
        actual.getLastModified() > minRange && actual.getLastModified() <= maxRange,
        () ->
            "last modified == "
                + actual.getLastModified()
                + " is expected between "
                + minRange
                + " and "
                + maxRange);
    Assertions.assertEquals(expected.getColumnStats(), actual.getColumnStats());
  }
}
