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
 
package org.apache.xtable;

import static org.apache.xtable.GenericTable.getTableName;
import static org.apache.xtable.hudi.HudiSourceConfig.PARTITION_FIELD_SPEC_CONFIG;
import static org.apache.xtable.hudi.HudiTestUtil.PartitionConfig;
import static org.apache.xtable.model.storage.TableFormat.DELTA;
import static org.apache.xtable.model.storage.TableFormat.HUDI;
import static org.apache.xtable.model.storage.TableFormat.ICEBERG;
import static org.apache.xtable.model.storage.TableFormat.PAIMON;
import static org.apache.xtable.model.storage.TableFormat.PARQUET;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import lombok.Builder;
import lombok.Value;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import org.apache.hudi.client.HoodieReadClient;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.HoodieAvroPayload;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.timeline.HoodieInstant;

import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.spark.actions.SparkActions;

import org.apache.spark.sql.delta.DeltaLog;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ImmutableList;

import org.apache.xtable.conversion.ConversionConfig;
import org.apache.xtable.conversion.ConversionController;
import org.apache.xtable.conversion.ConversionSourceProvider;
import org.apache.xtable.conversion.SourceTable;
import org.apache.xtable.conversion.TargetTable;
import org.apache.xtable.delta.DeltaConversionSourceProvider;
import org.apache.xtable.delta.DeltaConversionTargetConfig;
import org.apache.xtable.exception.NotSupportedException;
import org.apache.xtable.hudi.HudiConversionSourceProvider;
import org.apache.xtable.hudi.HudiTargetConfig;
import org.apache.xtable.hudi.HudiTestUtil;
import org.apache.xtable.iceberg.IcebergConversionSourceProvider;
import org.apache.xtable.iceberg.TestIcebergDataHelper;
import org.apache.xtable.kernel.DeltaKernelConversionSourceProvider;
import org.apache.xtable.model.storage.TableFormat;
import org.apache.xtable.model.sync.SyncMode;
import org.apache.xtable.model.sync.SyncResult;
import org.apache.xtable.model.sync.SyncStatusCode;
import org.apache.xtable.paimon.PaimonConversionSourceProvider;

public class ITConversionController {
  @TempDir public static Path tempDir;

  private static final DateTimeFormatter DATE_FORMAT =
      DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneId.of("UTC"));
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  private static JavaSparkContext jsc;
  private static SparkSession sparkSession;
  private static ConversionController conversionController;

  @BeforeAll
  public static void setupOnce() {
    SparkConf sparkConf = HudiTestUtil.getSparkConf(tempDir);

    sparkSession =
        SparkSession.builder().config(HoodieReadClient.addHoodieSupport(sparkConf)).getOrCreate();
    sparkSession
        .sparkContext()
        .hadoopConfiguration()
        .set("parquet.avro.write-old-list-structure", "false");

    jsc = JavaSparkContext.fromSparkContext(sparkSession.sparkContext());
    conversionController = new ConversionController(jsc.hadoopConfiguration());
  }

  @AfterAll
  public static void teardown() {
    if (jsc != null) {
      jsc.close();
    }
    if (sparkSession != null) {
      sparkSession.close();
    }
  }

  private static Stream<Arguments> testCasesWithPartitioningAndSyncModes() {
    return addBasicPartitionCases(testCasesWithSyncModes());
  }

  /** Crosses the partitioning and sync mode cases with both Hudi source table versions. */
  private static Stream<Arguments> testCasesWithPartitioningSyncModesAndSourceVersions() {
    return testCasesWithPartitioningAndSyncModes()
        .flatMap(
            arguments ->
                Stream.of(HoodieTableVersion.SIX, HoodieTableVersion.NINE)
                    .map(version -> Arguments.of(arguments.get()[0], arguments.get()[1], version)));
  }

  private static Stream<Arguments> generateTestParametersForFormatsSyncModesAndPartitioning() {
    List<Arguments> arguments = new ArrayList<>();
    for (String sourceFormat : Arrays.asList(HUDI, DELTA, ICEBERG, PAIMON)) {
      for (SyncMode syncMode : SyncMode.values()) {
        for (boolean isPartitioned : new boolean[] {true, false}) {
          if (sourceFormat.equals(HUDI)) {
            // Hudi is the source here (not a target), so the Hudi target version does not apply.
            arguments.add(Arguments.of(sourceFormat, syncMode, isPartitioned, null));
          } else {
            // Hudi is one of the targets; exercise both supported target versions.
            arguments.add(
                Arguments.of(sourceFormat, syncMode, isPartitioned, HoodieTableVersion.SIX));
            arguments.add(
                Arguments.of(sourceFormat, syncMode, isPartitioned, HoodieTableVersion.NINE));
          }
        }
      }
    }
    return arguments.stream();
  }

  private static Stream<Arguments> generateTestParametersForSyncModesAndPartitioning() {
    List<Arguments> arguments = new ArrayList<>();
    for (SyncMode syncMode : SyncMode.values()) {
      for (boolean isPartitioned : new boolean[] {true, false}) {
        arguments.add(Arguments.of(syncMode, isPartitioned));
      }
    }
    return arguments.stream();
  }

  private static Stream<Arguments> generateTestParametersForUUID() {
    List<Arguments> arguments = new ArrayList<>();
    for (SyncMode syncMode : SyncMode.values()) {
      for (boolean isPartitioned : new boolean[] {true, false}) {
        // TODO: Add Hudi UUID support later (https://github.com/apache/incubator-xtable/issues/543)
        // Current spark parquet reader can not handle fix-size byte array with UUID logic type
        List<String> targetTableFormats = Arrays.asList(DELTA);
        arguments.add(Arguments.of(ICEBERG, targetTableFormats, syncMode, isPartitioned));
      }
    }
    return arguments.stream();
  }

  private static Stream<Arguments> testCasesWithSyncModes() {
    return Stream.of(Arguments.of(SyncMode.INCREMENTAL), Arguments.of(SyncMode.FULL));
  }

  private ConversionSourceProvider<?> getDeltaConversionSourceProvider(boolean useKernelSource) {
    if (!useKernelSource) {
      return getConversionSourceProvider(DELTA);
    }
    ConversionSourceProvider<Long> provider = new DeltaKernelConversionSourceProvider();
    provider.init(jsc.hadoopConfiguration());
    return provider;
  }

  private ConversionSourceProvider<?> getConversionSourceProvider(String sourceTableFormat) {
    switch (sourceTableFormat.toUpperCase()) {
      case HUDI:
        {
          ConversionSourceProvider<HoodieInstant> hudiConversionSourceProvider =
              new HudiConversionSourceProvider();
          hudiConversionSourceProvider.init(jsc.hadoopConfiguration());
          return hudiConversionSourceProvider;
        }
      case DELTA:
        {
          ConversionSourceProvider<Long> deltaConversionSourceProvider =
              new DeltaConversionSourceProvider();
          deltaConversionSourceProvider.init(jsc.hadoopConfiguration());
          return deltaConversionSourceProvider;
        }
      case ICEBERG:
        {
          ConversionSourceProvider<Snapshot> icebergConversionSourceProvider =
              new IcebergConversionSourceProvider();
          icebergConversionSourceProvider.init(jsc.hadoopConfiguration());
          return icebergConversionSourceProvider;
        }
      case PAIMON:
        {
          ConversionSourceProvider<org.apache.paimon.Snapshot> paimonConversionSourceProvider =
              new PaimonConversionSourceProvider();
          paimonConversionSourceProvider.init(jsc.hadoopConfiguration());
          return paimonConversionSourceProvider;
        }
      default:
        throw new IllegalArgumentException("Unsupported source format: " + sourceTableFormat);
    }
  }

  /*
   * This test has the following steps at a high level.
   * 1. Insert few records.
   * 2. Upsert few records.
   * 3. Delete few records.
   * 4. Insert records with new columns.
   * 5. Insert records in a new partition if table is partitioned.
   * 6. drop a partition if table is partitioned.
   * 7. Insert records in the dropped partition again if table is partitioned.
   */
  @ParameterizedTest
  @MethodSource("generateTestParametersForFormatsSyncModesAndPartitioning")
  public void testVariousOperations(
      String sourceTableFormat,
      SyncMode syncMode,
      boolean isPartitioned,
      HoodieTableVersion hudiTargetVersion) {
    runVariousOperationsTest(
        sourceTableFormat,
        syncMode,
        isPartitioned,
        hudiTargetVersion,
        getConversionSourceProvider(sourceTableFormat));
  }

  // Runs the same equivalence checks as testVariousOperations above, but forces the Delta Kernel
  // conversion source rather than resolving the provider from sourceTableFormat. This covers the
  // Kernel source path against the same assertions the Standalone source is validated with today,
  // per https://github.com/apache/incubator-xtable/issues/886. A targeted (sync mode x
  // partitioning) subset is used here rather than folding DELTA_KERNEL into
  // generateTestParametersForFormatsSyncModesAndPartitioning, since sourceTableFormat there also
  // drives GenericTable selection, Spark format-name reads, and target-format exclusion for every
  // other format, none of which differ for Kernel vs Standalone.
  @ParameterizedTest
  @MethodSource("generateTestParametersForSyncModesAndPartitioning")
  public void testVariousOperationsDeltaKernelSource(SyncMode syncMode, boolean isPartitioned) {
    ConversionSourceProvider<Long> deltaKernelConversionSourceProvider =
        new DeltaKernelConversionSourceProvider();
    deltaKernelConversionSourceProvider.init(jsc.hadoopConfiguration());
    runVariousOperationsTest(
        DELTA, syncMode, isPartitioned, null, deltaKernelConversionSourceProvider);
  }

  // Validates the DELTA target routed through DeltaKernelConversionTarget (via
  // DeltaConversionTargetConfig.USE_KERNEL on that target's properties, using
  // ConversionTargetFactory's normal dispatch path). Source is fixed to HUDI, a simple,
  // always-available source unrelated to what's under test here (the target-side dispatch).
  // Covers the "as a target" half of prerequisite #1 in
  // https://github.com/apache/incubator-xtable/issues/886.
  //
  // DeltaKernelConversionTarget does not support schema evolution on an already-existing table
  // (Delta Kernel 4.0.0 only applies withSchema() at CREATE_TABLE; see
  // https://github.com/delta-io/delta/issues/4305) and throws NotSupportedException rather than
  // silently committing a stale schema. ConversionController.sync() catches that per-target
  // (TableFormatSync#buildResultForError) rather than propagating it, so the exception surfaces
  // as a SyncStatusCode.ERROR entry in the returned result map, not as a thrown exception from
  // sync() itself. This test therefore doesn't reuse runVariousOperationsTest: it syncs an
  // initial snapshot (expected to succeed, verified via the normal equivalence check), resyncs
  // the same unchanged schema to an existing table (expected to still succeed -- this guards
  // against a false positive in syncSchema()'s drift check, since it compares in Kernel's
  // StructType rather than InternalSchema specifically to avoid InternalSchema<->StructType
  // round-trip asymmetry causing an unchanged schema to look "evolved"), then exercises upserts
  // and deletes against the Kernel target with that same unchanged schema (since incorrect
  // removal/update handling could otherwise leave deleted rows or stale values visible without
  // failing this target's matrix), then evolves the schema and syncs again, asserting the DELTA
  // target's sync result is ERROR with the expected message, and that the target's data was left
  // at its last-good state rather than partially written.
  @ParameterizedTest
  @MethodSource("generateTestParametersForSyncModesAndPartitioning")
  public void testVariousOperationsDeltaKernelTarget(SyncMode syncMode, boolean isPartitioned) {
    String tableName = getTableName();
    ConversionSourceProvider<?> conversionSourceProvider = getConversionSourceProvider(HUDI);
    String partitionConfig = isPartitioned ? "level:VALUE" : null;
    List<String> targetTableFormats = Collections.singletonList(DELTA);

    try (GenericTable table =
        GenericTable.getInstance(tableName, tempDir, sparkSession, jsc, HUDI, isPartitioned)) {
      List<?> insertRecords = table.insertRows(100);
      ConversionConfig conversionConfig =
          getTableSyncConfig(
              HUDI, syncMode, tableName, table, targetTableFormats, partitionConfig, null, true);
      Map<String, SyncResult> results =
          conversionController.sync(conversionConfig, conversionSourceProvider);
      assertEquals(
          SyncStatusCode.SUCCESS, results.get(DELTA).getTableFormatSyncStatus().getStatusCode());
      checkDatasetEquivalence(HUDI, table, targetTableFormats, 100);

      // Resync the same table with its unchanged schema. The table now exists, so this exercises
      // syncSchema()'s drift check on the existing-table path without any real schema evolution.
      table.insertRows(50);
      results = conversionController.sync(conversionConfig, conversionSourceProvider);
      assertEquals(
          SyncStatusCode.SUCCESS,
          results.get(DELTA).getTableFormatSyncStatus().getStatusCode(),
          "An unchanged-schema resync of an existing table must not be flagged as schema drift");
      checkDatasetEquivalence(HUDI, table, targetTableFormats, 150);

      // Cover updates and deletes against the Kernel target before moving on to schema evolution
      // below -- still with an unchanged schema, so this isolates removal/update handling from
      // the schema-drift behavior exercised above and below.
      table.upsertRows(insertRecords.subList(0, 20));
      results = conversionController.sync(conversionConfig, conversionSourceProvider);
      assertEquals(
          SyncStatusCode.SUCCESS, results.get(DELTA).getTableFormatSyncStatus().getStatusCode());
      checkDatasetEquivalence(HUDI, table, targetTableFormats, 150);

      table.deleteRows(insertRecords.subList(30, 50));
      results = conversionController.sync(conversionConfig, conversionSourceProvider);
      assertEquals(
          SyncStatusCode.SUCCESS, results.get(DELTA).getTableFormatSyncStatus().getStatusCode());
      checkDatasetEquivalence(HUDI, table, targetTableFormats, 130);
      checkDatasetEquivalenceWithFilter(
          HUDI, table, targetTableFormats, table.getFilterQuery(), Collections.emptyMap());
      // Delta readers skip files by the min and max stats in the Delta log, so a filter on a
      // timestamp-millis column drops rows if the target writes its stats in the wrong unit.
      checkDatasetEquivalenceWithFilter(
          HUDI,
          table,
          targetTableFormats,
          String.format(
              "timestamp_millis_nullable_field >= timestamp_millis(%d)",
              Instant.now().truncatedTo(ChronoUnit.DAYS).minus(2, ChronoUnit.DAYS).toEpochMilli()),
          Collections.emptyMap());
    }

    try (GenericTable tableWithUpdatedSchema =
        GenericTable.getInstanceWithAdditionalColumns(
            tableName, tempDir, sparkSession, jsc, HUDI, isPartitioned)) {
      tableWithUpdatedSchema.insertRows(100);
      ConversionConfig conversionConfig =
          getTableSyncConfig(
              HUDI,
              syncMode,
              tableName,
              tableWithUpdatedSchema,
              targetTableFormats,
              partitionConfig,
              null,
              true);
      Map<String, SyncResult> results =
          conversionController.sync(conversionConfig, conversionSourceProvider);
      SyncResult.SyncStatus deltaStatus = results.get(DELTA).getTableFormatSyncStatus();
      assertEquals(SyncStatusCode.ERROR, deltaStatus.getStatusCode());
      assertTrue(
          deltaStatus
              .getErrorDetails()
              .getErrorMessage()
              .contains("https://github.com/delta-io/delta/issues/4305"));

      // The target should be left exactly at its last successfully-synced state (130 rows, old
      // schema), not partially written with some but not all of the new rows/columns.
      long targetRowCount =
          sparkSession.read().format("delta").load(tableWithUpdatedSchema.getDataPath()).count();
      assertEquals(130, targetRowCount);
    }
  }

  private void runVariousOperationsTest(
      String sourceTableFormat,
      SyncMode syncMode,
      boolean isPartitioned,
      HoodieTableVersion hudiTargetVersion,
      ConversionSourceProvider<?> conversionSourceProvider) {
    String tableName = getTableName();
    List<String> targetTableFormats = getOtherFormats(sourceTableFormat);
    String partitionConfig = null;
    if (isPartitioned) {
      partitionConfig = "level:VALUE";
    }
    List<?> insertRecords;
    try (GenericTable table =
        GenericTable.getInstance(
            tableName, tempDir, sparkSession, jsc, sourceTableFormat, isPartitioned)) {
      insertRecords = table.insertRows(100);

      ConversionConfig conversionConfig =
          getTableSyncConfig(
              sourceTableFormat,
              syncMode,
              tableName,
              table,
              targetTableFormats,
              partitionConfig,
              null,
              hudiTargetVersion);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(sourceTableFormat, table, targetTableFormats, 100);

      // make multiple commits and then sync
      table.insertRows(100);
      table.upsertRows(insertRecords.subList(0, 20));
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(sourceTableFormat, table, targetTableFormats, 200);

      table.deleteRows(insertRecords.subList(30, 50));
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(sourceTableFormat, table, targetTableFormats, 180);
      checkDatasetEquivalenceWithFilter(
          sourceTableFormat,
          table,
          targetTableFormats,
          table.getFilterQuery(),
          Collections.emptyMap());
    }

    try (GenericTable tableWithUpdatedSchema =
        GenericTable.getInstanceWithAdditionalColumns(
            tableName, tempDir, sparkSession, jsc, sourceTableFormat, isPartitioned)) {
      ConversionConfig conversionConfig =
          getTableSyncConfig(
              sourceTableFormat,
              syncMode,
              tableName,
              tableWithUpdatedSchema,
              targetTableFormats,
              partitionConfig,
              null,
              hudiTargetVersion);
      List<Row> insertsAfterSchemaUpdate = tableWithUpdatedSchema.insertRows(100);
      tableWithUpdatedSchema.reload();
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(sourceTableFormat, tableWithUpdatedSchema, targetTableFormats, 280);

      tableWithUpdatedSchema.deleteRows(insertsAfterSchemaUpdate.subList(60, 90));
      conversionController.sync(conversionConfig, conversionSourceProvider);
      // Partitioned: the next check still covers this sync.
      if (!isPartitioned) {
        checkDatasetEquivalence(sourceTableFormat, tableWithUpdatedSchema, targetTableFormats, 250);
      }

      if (isPartitioned) {
        // Adds new partition.
        tableWithUpdatedSchema.insertRecordsForSpecialPartition(50);
        conversionController.sync(conversionConfig, conversionSourceProvider);
        checkDatasetEquivalence(sourceTableFormat, tableWithUpdatedSchema, targetTableFormats, 300);

        // Not checked here: an error would still show up after the partition is re-populated.
        tableWithUpdatedSchema.deleteSpecialPartition();
        conversionController.sync(conversionConfig, conversionSourceProvider);

        // Insert records to the dropped partition again.
        tableWithUpdatedSchema.insertRecordsForSpecialPartition(50);
        conversionController.sync(conversionConfig, conversionSourceProvider);
        checkDatasetEquivalence(sourceTableFormat, tableWithUpdatedSchema, targetTableFormats, 300);
      }
    }
  }

  // The test content is the simplified version of testVariousOperations
  // The difference is that the data source from Iceberg contains UUID columns
  @ParameterizedTest
  @MethodSource("generateTestParametersForUUID")
  public void testVariousOperationsWithUUID(
      String sourceTableFormat,
      List<String> targetTableFormats,
      SyncMode syncMode,
      boolean isPartitioned) {
    String tableName = getTableName();
    String partitionConfig = null;
    if (isPartitioned) {
      partitionConfig = "level:VALUE";
    }
    ConversionSourceProvider<?> conversionSourceProvider =
        getConversionSourceProvider(sourceTableFormat);
    List<?> insertRecords;
    try (GenericTable table =
        GenericTable.getInstanceWithUUIDColumns(
            tableName, tempDir, sparkSession, jsc, sourceTableFormat, isPartitioned)) {
      insertRecords = table.insertRows(100);

      ConversionConfig conversionConfig =
          getTableSyncConfig(
              sourceTableFormat,
              syncMode,
              tableName,
              table,
              targetTableFormats,
              partitionConfig,
              null);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(sourceTableFormat, table, targetTableFormats, 100);

      // Upsert some records and sync again
      table.upsertRows(insertRecords.subList(0, 20));
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(sourceTableFormat, table, targetTableFormats, 100);

      table.deleteRows(insertRecords.subList(30, 50));
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(sourceTableFormat, table, targetTableFormats, 80);
      checkDatasetEquivalenceWithFilter(
          sourceTableFormat,
          table,
          targetTableFormats,
          table.getFilterQuery(),
          Collections.emptyMap());
    }
  }

  @ParameterizedTest
  @MethodSource("testCasesWithPartitioningSyncModesAndSourceVersions")
  public void testConcurrentInsertWritesInSource(
      SyncMode syncMode, PartitionConfig partitionConfig, HoodieTableVersion sourceVersion) {
    String tableName = getTableName();
    ConversionSourceProvider<?> conversionSourceProvider = getConversionSourceProvider(HUDI);
    List<String> targetTableFormats = getOtherFormats(HUDI);
    try (TestJavaHudiTable table =
        TestJavaHudiTable.forStandardSchema(
            tableName,
            tempDir,
            partitionConfig.getHudiConfig(),
            HoodieTableType.COPY_ON_WRITE,
            sourceVersion)) {
      // commit time 1 starts first but ends 2nd.
      // commit time 2 starts second but ends 1st.
      List<HoodieRecord<HoodieAvroPayload>> insertsForCommit1 = table.generateRecords(50);
      List<HoodieRecord<HoodieAvroPayload>> insertsForCommit2 = table.generateRecords(50);
      String commitInstant1 = table.startCommit();

      String commitInstant2 = table.startCommit();
      table.insertRecordsWithCommitAlreadyStarted(insertsForCommit2, commitInstant2, true);

      ConversionConfig conversionConfig =
          getTableSyncConfig(
              HUDI,
              syncMode,
              tableName,
              table,
              targetTableFormats,
              partitionConfig.getXTableConfig(),
              null);
      conversionController.sync(conversionConfig, conversionSourceProvider);

      checkDatasetEquivalence(HUDI, table, targetTableFormats, 50);
      table.insertRecordsWithCommitAlreadyStarted(insertsForCommit1, commitInstant1, true);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, targetTableFormats, 100);
    }
  }

  /**
   * A commit that is still inflight during an incremental sync must reach the targets once it
   * completes, also when a later commit completed first.
   */
  @ParameterizedTest
  @EnumSource(
      value = HoodieTableVersion.class,
      names = {"SIX", "NINE"})
  public void testConcurrentInsertWritesInSourceDuringIncrementalSync(
      HoodieTableVersion sourceVersion) {
    String tableName = getTableName();
    ConversionSourceProvider<?> conversionSourceProvider = getConversionSourceProvider(HUDI);
    List<String> targetTableFormats = getOtherFormats(HUDI);
    try (TestJavaHudiTable table =
        TestJavaHudiTable.forStandardSchema(
            tableName, tempDir, null, HoodieTableType.COPY_ON_WRITE, sourceVersion)) {
      ConversionConfig conversionConfig =
          getTableSyncConfig(
              HUDI, SyncMode.INCREMENTAL, tableName, table, targetTableFormats, null, null);
      table.insertRecords(50, true);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, targetTableFormats, 50);

      // commit 1 starts first but ends 2nd, and commit 2 starts second but ends 1st.
      List<HoodieRecord<HoodieAvroPayload>> insertsForCommit1 = table.generateRecords(50);
      List<HoodieRecord<HoodieAvroPayload>> insertsForCommit2 = table.generateRecords(50);
      String commitInstant1 = table.startCommit();
      String commitInstant2 = table.startCommit();
      table.insertRecordsWithCommitAlreadyStarted(insertsForCommit2, commitInstant2, true);
      // incremental sync while commit 1 is inflight
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, targetTableFormats, 100);

      table.insertRecordsWithCommitAlreadyStarted(insertsForCommit1, commitInstant1, true);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, targetTableFormats, 150);
    }
  }

  /**
   * An up-to-date target must not apply a commit again when a lagging target makes the sync replay
   * commits that completed in a different order than they were requested.
   */
  @ParameterizedTest
  @EnumSource(
      value = HoodieTableVersion.class,
      names = {"SIX", "NINE"})
  public void testLaggingTargetWithOutOfOrderCompletedCommits(HoodieTableVersion sourceVersion) {
    String tableName = getTableName();
    ConversionSourceProvider<?> conversionSourceProvider = getConversionSourceProvider(HUDI);
    try (TestJavaHudiTable table =
        TestJavaHudiTable.forStandardSchema(
            tableName, tempDir, null, HoodieTableType.COPY_ON_WRITE, sourceVersion)) {
      ConversionConfig singleTableConfig =
          getTableSyncConfig(
              HUDI, SyncMode.INCREMENTAL, tableName, table, ImmutableList.of(ICEBERG), null, null);
      ConversionConfig dualTableConfig =
          getTableSyncConfig(
              HUDI,
              SyncMode.INCREMENTAL,
              tableName,
              table,
              Arrays.asList(ICEBERG, DELTA),
              null,
              null);
      table.insertRecords(50, true);
      conversionController.sync(dualTableConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, Arrays.asList(ICEBERG, DELTA), 50);

      // commit 1 starts first but ends 2nd, and commit 2 starts second but ends 1st.
      List<HoodieRecord<HoodieAvroPayload>> insertsForCommit1 = table.generateRecords(50);
      List<HoodieRecord<HoodieAvroPayload>> insertsForCommit2 = table.generateRecords(50);
      String commitInstant1 = table.startCommit();
      String commitInstant2 = table.startCommit();
      table.insertRecordsWithCommitAlreadyStarted(insertsForCommit2, commitInstant2, true);
      table.insertRecordsWithCommitAlreadyStarted(insertsForCommit1, commitInstant1, true);

      // iceberg syncs both commits, and delta lags behind
      conversionController.sync(singleTableConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, Collections.singletonList(ICEBERG), 150);
      // delta replays both commits, and iceberg must skip them
      conversionController.sync(dualTableConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, Arrays.asList(ICEBERG, DELTA), 150);
    }
  }

  @ParameterizedTest
  @MethodSource("testCasesWithPartitioningAndSyncModes")
  public void testConcurrentInsertsAndTableServiceWrites(
      SyncMode syncMode, PartitionConfig partitionConfig) {
    HoodieTableType tableType = HoodieTableType.MERGE_ON_READ;
    ConversionSourceProvider<?> conversionSourceProvider = getConversionSourceProvider(HUDI);
    List<String> targetTableFormats = getOtherFormats(HUDI);
    String tableName = getTableName();
    try (TestSparkHudiTable table =
        TestSparkHudiTable.forStandardSchema(
            tableName, tempDir, jsc, partitionConfig.getHudiConfig(), tableType)) {
      List<HoodieRecord<HoodieAvroPayload>> insertedRecords1 = table.insertRecords(50, true);

      ConversionConfig conversionConfig =
          getTableSyncConfig(
              HUDI,
              syncMode,
              tableName,
              table,
              targetTableFormats,
              partitionConfig.getXTableConfig(),
              null);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, targetTableFormats, 50);

      table.deleteRecords(insertedRecords1.subList(0, 20), true);
      // At this point table should have 30 records but only after compaction.
      String scheduledCompactionInstant = table.onlyScheduleCompaction();

      table.insertRecords(50, true);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      Map<String, String> sourceHudiOptions =
          Collections.singletonMap("hoodie.datasource.query.type", "read_optimized");
      // Because compaction is not completed yet and read optimized query, there are 100 records.
      checkDatasetEquivalence(
          HUDI, table, sourceHudiOptions, targetTableFormats, Collections.emptyMap(), 100);

      table.insertRecords(50, true);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      // Because compaction is not completed yet and read optimized query, there are 150 records.
      checkDatasetEquivalence(
          HUDI, table, sourceHudiOptions, targetTableFormats, Collections.emptyMap(), 150);

      table.completeScheduledCompaction(scheduledCompactionInstant);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, targetTableFormats, 130);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {HUDI, DELTA, ICEBERG})
  public void testTimeTravelQueries(String sourceTableFormat) throws Exception {
    String tableName = getTableName();
    try (GenericTable table =
        GenericTable.getInstance(tableName, tempDir, sparkSession, jsc, sourceTableFormat, false)) {
      table.insertRows(50);
      List<String> targetTableFormats = getOtherFormats(sourceTableFormat);
      ConversionConfig conversionConfig =
          getTableSyncConfig(
              sourceTableFormat,
              SyncMode.INCREMENTAL,
              tableName,
              table,
              targetTableFormats,
              null,
              null);
      ConversionSourceProvider<?> conversionSourceProvider =
          getConversionSourceProvider(sourceTableFormat);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      Instant instantAfterFirstSync = Instant.now();
      // sleep before starting the next commit to avoid any rounding issues
      Thread.sleep(1000);

      table.insertRows(50);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      Instant instantAfterSecondSync = Instant.now();
      // sleep before starting the next commit to avoid any rounding issues
      Thread.sleep(1000);

      table.insertRows(50);
      conversionController.sync(conversionConfig, conversionSourceProvider);

      checkDatasetEquivalence(
          sourceTableFormat,
          table,
          getTimeTravelOption(sourceTableFormat, instantAfterFirstSync),
          targetTableFormats,
          targetTableFormats.stream()
              .collect(
                  Collectors.toMap(
                      Function.identity(),
                      targetTableFormat ->
                          getTimeTravelOption(targetTableFormat, instantAfterFirstSync))),
          50);
      checkDatasetEquivalence(
          sourceTableFormat,
          table,
          getTimeTravelOption(sourceTableFormat, instantAfterSecondSync),
          targetTableFormats,
          targetTableFormats.stream()
              .collect(
                  Collectors.toMap(
                      Function.identity(),
                      targetTableFormat ->
                          getTimeTravelOption(targetTableFormat, instantAfterSecondSync))),
          100);
    }
  }

  private static List<String> getOtherFormats(String sourceTableFormat) {
    return Arrays.stream(TableFormat.values())
        .filter(fmt -> !fmt.equals(sourceTableFormat))
        .filter(fmt -> !fmt.equals(PAIMON)) // Paimon target is not supported yet
        .filter(fmt -> !fmt.equals(PARQUET)) // upserts/inserts are not supported in Parquet
        .collect(Collectors.toList());
  }

  private static Stream<Arguments> provideArgsForPartitionTesting() {
    String timestampFilter =
        String.format(
            "timestamp_micros_nullable_field < timestamp_millis(%s)",
            Instant.now().truncatedTo(ChronoUnit.DAYS).minus(2, ChronoUnit.DAYS).toEpochMilli());
    String levelFilter = "level = 'INFO'";
    String nestedLevelFilter = "nested_record.level = 'INFO'";
    String severityFilter = "severity = 1";
    String timestampAndLevelFilter = String.format("%s and %s", timestampFilter, levelFilter);
    return Stream.of(
            buildArgsForPartition(
                HUDI, Arrays.asList(ICEBERG, DELTA), "level:SIMPLE", "level:VALUE", levelFilter),
            buildArgsForPartition(
                DELTA, Arrays.asList(ICEBERG, HUDI), null, "level:VALUE", levelFilter),
            buildArgsForPartition(
                ICEBERG, Arrays.asList(DELTA, HUDI), null, "level:VALUE", levelFilter),
            // Delta is excluded here since it does not support nested partition columns.
            buildArgsForPartition(
                HUDI,
                Arrays.asList(ICEBERG),
                "nested_record.level:SIMPLE",
                "nested_record.level:VALUE",
                nestedLevelFilter),
            buildArgsForPartition(
                HUDI,
                Arrays.asList(ICEBERG, DELTA),
                "severity:SIMPLE",
                "severity:VALUE",
                severityFilter),
            buildArgsForPartition(
                HUDI,
                Arrays.asList(ICEBERG, DELTA),
                "timestamp_micros_nullable_field:TIMESTAMP,level:SIMPLE",
                "timestamp_micros_nullable_field:DAY:yyyy/MM/dd,level:VALUE",
                timestampAndLevelFilter,
                getAdditionalHudiReadOptions()))
        .flatMap(ITConversionController::withHudiTargetVersions);
  }

  /**
   * Expands a partition-test case across both Hudi target versions (6 and 9) when Hudi is one of
   * the target formats; otherwise yields the single case with no version override.
   */
  private static Stream<Arguments> withHudiTargetVersions(TableFormatPartitionDataHolder holder) {
    if (holder.getTargetTableFormats().contains(HUDI)) {
      return Stream.of(
          Arguments.of(holder, HoodieTableVersion.SIX),
          Arguments.of(holder, HoodieTableVersion.NINE));
    }
    return Stream.of(Arguments.of(holder, (HoodieTableVersion) null));
  }

  @ParameterizedTest
  @MethodSource("provideArgsForPartitionTesting")
  public void testPartitionedData(
      TableFormatPartitionDataHolder tableFormatPartitionDataHolder,
      HoodieTableVersion hudiTargetVersion) {
    String tableName = getTableName();
    String sourceTableFormat = tableFormatPartitionDataHolder.getSourceTableFormat();
    List<String> targetTableFormats = tableFormatPartitionDataHolder.getTargetTableFormats();
    Optional<String> hudiPartitionConfig = tableFormatPartitionDataHolder.getHudiSourceConfig();
    String xTablePartitionConfig = tableFormatPartitionDataHolder.getXTablePartitionConfig();
    String filter = tableFormatPartitionDataHolder.getFilter();
    ConversionSourceProvider<?> conversionSourceProvider =
        getConversionSourceProvider(sourceTableFormat);
    GenericTable table;
    if (hudiPartitionConfig.isPresent()) {
      table =
          GenericTable.getInstanceWithCustomPartitionConfig(
              tableName, tempDir, jsc, sourceTableFormat, hudiPartitionConfig.get());
    } else {
      table =
          GenericTable.getInstance(tableName, tempDir, sparkSession, jsc, sourceTableFormat, true);
    }
    try (GenericTable tableToClose = table) {
      ConversionConfig conversionConfig =
          getTableSyncConfig(
              sourceTableFormat,
              SyncMode.INCREMENTAL,
              tableName,
              table,
              targetTableFormats,
              xTablePartitionConfig,
              null,
              hudiTargetVersion);
      tableToClose.insertRows(100);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      // Do a second sync to force the test to read back the metadata it wrote earlier
      tableToClose.insertRows(100);
      conversionController.sync(conversionConfig, conversionSourceProvider);

      checkDatasetEquivalenceWithFilter(
          sourceTableFormat,
          tableToClose,
          targetTableFormats,
          filter,
          tableFormatPartitionDataHolder.getAdditionalHudiReadOptions());
    }
  }

  /**
   * Verifies that incremental sync emits a REMOVE when Hudi CLEAN deletes the previous base file
   * version from storage before XTable processes the UPSERT commit.
   */
  @Test
  public void testIncrementalSyncEmitsRemoveWhenHudiCleanRunsBeforeSync() {
    String tableName = getTableName();
    ConversionSourceProvider<?> conversionSourceProvider = getConversionSourceProvider(HUDI);
    try (TestJavaHudiTable table =
        TestJavaHudiTable.forStandardSchema(
            tableName, tempDir, null, HoodieTableType.COPY_ON_WRITE)) {
      ConversionConfig conversionConfig =
          getTableSyncConfig(
              HUDI, SyncMode.INCREMENTAL, tableName, table, ImmutableList.of(DELTA), null, null);
      ConversionController conversionController =
          new ConversionController(jsc.hadoopConfiguration());

      // Commit A: insert 100 records; sync so Delta has ADD actions for commitA files.
      List<HoodieRecord<HoodieAvroPayload>> insertedRecords = table.insertRecords(100, true);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, Collections.singletonList(DELTA), 100);

      // Commit B: upsert 50 records, creating new file versions for those file groups.
      // XTable does NOT sync here — simulating the lag between Hudi writes and XTable runs.
      table.upsertRecords(insertedRecords.subList(0, 50), true);

      // Commit C: insert 20 brand-new records. A third commit is required before CLEAN so
      // that Hudi's clean plan is non-empty (retainCommits=1 needs N+1 commits to purge N).
      table.insertRecords(20, true);

      // CLEAN physically deletes commitA's file versions from disk — this is the race condition.
      // After this point getAllBaseFiles() for the upserted file groups returns only commitB files.
      table.clean();

      // Incremental sync picks up commits B and C. For the upserted file groups in commit B, the
      // fix recovers the commitA file path from prevCommit metadata and emits a REMOVE, preventing
      // Delta from retaining a stale ADD that would cause FileNotFoundException on read.
      conversionController.sync(conversionConfig, conversionSourceProvider);

      // 100 original + 20 new inserts = 120 records (50 upserted records are updated, not added).
      // Reading via Spark would throw FileNotFoundException on stale commitA ADDs without the fix.
      checkDatasetEquivalence(HUDI, table, Collections.singletonList(DELTA), 120);
    }
  }

  @Test
  public void testSyncFallsBackToSnapshotWhenCleanDeletesReplacedFileGroupsOfPendingCommit() {
    String tableName = getTableName();
    ConversionSourceProvider<?> conversionSourceProvider = getConversionSourceProvider(HUDI);
    try (TestJavaHudiTable table =
        TestJavaHudiTable.forStandardSchema(
            tableName, tempDir, null, HoodieTableType.COPY_ON_WRITE)) {
      ConversionConfig conversionConfig =
          getTableSyncConfig(
              HUDI,
              SyncMode.INCREMENTAL,
              tableName,
              table,
              ImmutableList.of(DELTA, ICEBERG),
              null,
              null);
      ConversionController conversionController =
          new ConversionController(jsc.hadoopConfiguration());

      // Commit A: insert 100 records; sync so the targets reference commitA files.
      table.insertRecords(100, true);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, ImmutableList.of(DELTA, ICEBERG), 100);

      // Replace commit B: schedule async clustering over the commitA file groups, but do not run
      // it yet.
      String clusteringInstant = table.onlyScheduleClustering();

      // Commit C: insert 20 records and sync. XTable syncs C and records B as a pending commit.
      table.insertRecords(20, true);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, ImmutableList.of(DELTA, ICEBERG), 120);

      // B completes after the sync and marks the commitA file groups as replaced.
      table.completeScheduledClustering(clusteringInstant);

      // CLEAN retains C, so the earliest commit to retain equals the last synced commit and the
      // next sync stays incremental. B is older than C, so CLEAN physically deletes the replaced
      // commitA file groups before XTable processes B.
      table.clean();

      // B is still a pending commit for the targets and is older than the earliest commit to
      // retain, so the controller falls back to snapshot sync instead of processing B
      // incrementally against a file system view that no longer has the commitA file groups.
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, ImmutableList.of(DELTA, ICEBERG), 120);
    }
  }

  @ParameterizedTest
  @EnumSource(value = SyncMode.class)
  public void testSyncWithSingleFormat(SyncMode syncMode) {
    String tableName = getTableName();
    ConversionSourceProvider<?> conversionSourceProvider = getConversionSourceProvider(HUDI);
    try (TestJavaHudiTable table =
        TestJavaHudiTable.forStandardSchema(
            tableName, tempDir, null, HoodieTableType.COPY_ON_WRITE)) {
      table.insertRecords(100, true);

      ConversionConfig conversionConfigIceberg =
          getTableSyncConfig(
              HUDI, syncMode, tableName, table, ImmutableList.of(ICEBERG), null, null);
      ConversionConfig conversionConfigDelta =
          getTableSyncConfig(HUDI, syncMode, tableName, table, ImmutableList.of(DELTA), null, null);

      conversionController.sync(conversionConfigIceberg, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, Collections.singletonList(ICEBERG), 100);
      conversionController.sync(conversionConfigDelta, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, Collections.singletonList(DELTA), 100);

      table.insertRecords(100, true);
      conversionController.sync(conversionConfigIceberg, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, Collections.singletonList(ICEBERG), 200);
      conversionController.sync(conversionConfigDelta, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, Collections.singletonList(DELTA), 200);
    }
  }

  @Test
  public void testOutOfSyncIncrementalSyncs() {
    String tableName = getTableName();
    ConversionSourceProvider<?> conversionSourceProvider = getConversionSourceProvider(HUDI);
    try (TestJavaHudiTable table =
        TestJavaHudiTable.forStandardSchema(
            tableName, tempDir, null, HoodieTableType.COPY_ON_WRITE)) {
      ConversionConfig singleTableConfig =
          getTableSyncConfig(
              HUDI, SyncMode.INCREMENTAL, tableName, table, ImmutableList.of(ICEBERG), null, null);
      ConversionConfig dualTableConfig =
          getTableSyncConfig(
              HUDI,
              SyncMode.INCREMENTAL,
              tableName,
              table,
              Arrays.asList(ICEBERG, DELTA),
              null,
              null);

      table.insertRecords(50, true);
      // sync iceberg only
      conversionController.sync(singleTableConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, Collections.singletonList(ICEBERG), 50);
      // insert more records
      table.insertRecords(50, true);
      // iceberg will be an incremental sync and delta will need to bootstrap with snapshot sync
      conversionController.sync(dualTableConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, Arrays.asList(ICEBERG, DELTA), 100);

      // insert more records
      table.insertRecords(50, true);
      // insert more records
      table.insertRecords(50, true);
      // incremental sync for two commits for iceberg only
      conversionController.sync(singleTableConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, Collections.singletonList(ICEBERG), 200);

      // insert more records
      table.insertRecords(50, true);
      // incremental sync for one commit for iceberg and three commits for delta
      conversionController.sync(dualTableConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, Arrays.asList(ICEBERG, DELTA), 250);
    }
  }

  @Test
  public void testIncrementalSyncsWithNoChangesDoesNotThrowError() {
    String tableName = getTableName();
    ConversionSourceProvider<?> conversionSourceProvider = getConversionSourceProvider(HUDI);
    try (TestJavaHudiTable table =
        TestJavaHudiTable.forStandardSchema(
            tableName, tempDir, null, HoodieTableType.COPY_ON_WRITE)) {
      ConversionConfig dualTableConfig =
          getTableSyncConfig(
              HUDI,
              SyncMode.INCREMENTAL,
              tableName,
              table,
              Arrays.asList(ICEBERG, DELTA),
              null,
              null);

      table.insertRecords(50, true);
      ConversionController conversionController =
          new ConversionController(jsc.hadoopConfiguration());
      // sync once
      conversionController.sync(dualTableConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, Arrays.asList(DELTA, ICEBERG), 50);
      // sync again
      conversionController.sync(dualTableConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, Arrays.asList(DELTA, ICEBERG), 50);
    }
  }

  @Test
  public void testIcebergCorruptedSnapshotRecovery() throws Exception {
    String tableName = getTableName();
    ConversionSourceProvider<?> conversionSourceProvider = getConversionSourceProvider(HUDI);
    try (TestJavaHudiTable table =
        TestJavaHudiTable.forStandardSchema(
            tableName, tempDir, null, HoodieTableType.COPY_ON_WRITE)) {
      table.insertRows(20);
      ConversionConfig conversionConfig =
          getTableSyncConfig(
              HUDI,
              SyncMode.INCREMENTAL,
              tableName,
              table,
              Collections.singletonList(ICEBERG),
              null,
              null);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      table.insertRows(10);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      table.insertRows(10);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      // corrupt last two snapshots
      Table icebergTable = new HadoopTables(jsc.hadoopConfiguration()).load(table.getBasePath());
      long currentSnapshotId = icebergTable.currentSnapshot().snapshotId();
      long previousSnapshotId = icebergTable.currentSnapshot().parentId();
      Files.delete(
          Paths.get(URI.create(icebergTable.snapshot(currentSnapshotId).manifestListLocation())));
      Files.delete(
          Paths.get(URI.create(icebergTable.snapshot(previousSnapshotId).manifestListLocation())));
      table.insertRows(10);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(HUDI, table, Collections.singletonList(ICEBERG), 50);
    }
  }

  @ParameterizedTest(name = "useKernelSource={0}")
  @ValueSource(booleans = {false, true})
  public void testColumnMappingEnabledDeltaToIceberg(boolean useKernelSource) {
    String tableName = getTableName();
    ConversionSourceProvider<?> conversionSourceProvider =
        getDeltaConversionSourceProvider(useKernelSource);
    try (TestSparkDeltaTable table =
        // Partitioned so partition values keyed by physical name are validated.
        TestSparkDeltaTable.forColumnMappingEnabled(tableName, tempDir, sparkSession, "level")) {
      table.insertRows(20);
      ConversionController conversionController =
          new ConversionController(jsc.hadoopConfiguration());
      ConversionConfig conversionConfig =
          getTableSyncConfig(
              DELTA,
              SyncMode.INCREMENTAL,
              tableName,
              table,
              Collections.singletonList(ICEBERG),
              null,
              null);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      table.insertRows(10);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      table.insertRows(10);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(DELTA, table, Collections.singletonList(ICEBERG), 40);

      table.dropColumn("long_field");
      table.insertRows(10);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(DELTA, table, Collections.singletonList(ICEBERG), 50);

      table.renameColumn("double_field", "scores");
      table.insertRows(10);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(DELTA, table, Collections.singletonList(ICEBERG), 60);

      table.addColumn();
      table.insertRows(10);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(DELTA, table, Collections.singletonList(ICEBERG), 70);
    }
  }

  // Column mapping enabled after data exists, then the partition column is renamed and another
  // column takes its old name, so logical and physical names cross.
  @ParameterizedTest(name = "useKernelSource={0}")
  @ValueSource(booleans = {false, true})
  public void testLateColumnMappingRenameDeltaToIceberg(boolean useKernelSource) {
    String tableName = getTableName();
    ConversionSourceProvider<?> conversionSourceProvider =
        getDeltaConversionSourceProvider(useKernelSource);
    try (TestSparkDeltaTable table =
        TestSparkDeltaTable.forSchemaWithAdditionalColumnsAndPartitioning(
            tableName, tempDir, sparkSession, "level")) {
      table.insertRows(20);
      sparkSession.sql(
          String.format(
              "ALTER TABLE delta.`%s` SET TBLPROPERTIES "
                  + "('delta.minReaderVersion'='2','delta.minWriterVersion'='5',"
                  + "'delta.columnMapping.mode'='name')",
              table.getBasePath()));
      // tmp now has physical name "level"; level has physical name "street".
      table.renameColumn("level", "tmp");
      table.renameColumn("street", "level");
      table.insertRows(10);
      ConversionController conversionController =
          new ConversionController(jsc.hadoopConfiguration());
      ConversionConfig conversionConfig =
          getTableSyncConfig(
              DELTA,
              SyncMode.INCREMENTAL,
              tableName,
              table,
              Collections.singletonList(ICEBERG),
              null,
              null);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(DELTA, table, Collections.singletonList(ICEBERG), 30);
    }
  }

  @Test
  public void testMetadataRetention() throws Exception {
    String tableName = getTableName();
    ConversionSourceProvider<?> conversionSourceProvider = getConversionSourceProvider(HUDI);
    try (TestJavaHudiTable table =
        TestJavaHudiTable.forStandardSchema(
            tableName, tempDir, null, HoodieTableType.COPY_ON_WRITE)) {
      ConversionConfig conversionConfig =
          getTableSyncConfig(
              HUDI,
              SyncMode.INCREMENTAL,
              tableName,
              table,
              Arrays.asList(ICEBERG, DELTA),
              null,
              Duration.ofHours(0)); // force cleanup
      table.insertRecords(10, true);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      // later we will ensure we can still read the source table at this instant to ensure that
      // neither target cleaned up the underlying parquet files in the table
      Instant instantAfterFirstCommit = Instant.now();
      // Ensure gap between commits for time-travel query
      Thread.sleep(1000);
      // create 5 total commits to ensure Delta Log cleanup is
      IntStream.range(0, 4)
          .forEach(
              unused -> {
                table.insertRecords(10, true);
                conversionController.sync(conversionConfig, conversionSourceProvider);
              });
      // ensure that hudi rows can still be read and underlying files were not removed
      List<Row> rows =
          sparkSession
              .read()
              .format("hudi")
              .options(getTimeTravelOption(HUDI, instantAfterFirstCommit))
              .load(table.getBasePath())
              .collectAsList();
      Assertions.assertEquals(10, rows.size());
      // check snapshots retained in iceberg is under 4
      Table icebergTable = new HadoopTables().load(table.getBasePath());
      int snapshotCount =
          (int) StreamSupport.stream(icebergTable.snapshots().spliterator(), false).count();
      Assertions.assertEquals(1, snapshotCount);
      // assert that proper settings are enabled for delta log
      DeltaLog deltaLog = DeltaLog.forTable(sparkSession, table.getBasePath());
      Assertions.assertTrue(deltaLog.enableExpiredLogCleanup(deltaLog.snapshot().metadata()));
    }
  }

  @Test
  void otherIcebergPartitionTypes() {
    String tableName = getTableName();
    ConversionController conversionController = new ConversionController(jsc.hadoopConfiguration());
    List<String> targetTableFormats = Collections.singletonList(DELTA);

    ConversionSourceProvider<?> conversionSourceProvider = getConversionSourceProvider(ICEBERG);
    try (TestIcebergTable table =
        new TestIcebergTable(
            tableName,
            tempDir,
            jsc.hadoopConfiguration(),
            "id",
            Arrays.asList("level", "string_field"),
            TestIcebergDataHelper.SchemaType.COMMON)) {
      table.insertRows(100);

      ConversionConfig conversionConfig =
          getTableSyncConfig(
              ICEBERG, SyncMode.FULL, tableName, table, targetTableFormats, null, null);
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalence(ICEBERG, table, targetTableFormats, 100);
      // Query with filter to assert partition does not impact ability to query
      checkDatasetEquivalenceWithFilter(
          ICEBERG,
          table,
          targetTableFormats,
          "level == 'INFO' AND string_field > 'abc'",
          Collections.emptyMap());
    }
  }

  // Delta readers skip files with the min and max stats in the Delta log, and add 1 ms to a
  // timestamp max since Delta stats keep milliseconds. A filter just inside the min or max of a
  // timestamp column must return the same rows from the Delta target as from the source, whatever
  // the reader's session time zone. Each time zone gets its own table, since Delta caches the
  // parsed stats per snapshot.
  @ParameterizedTest
  @ValueSource(strings = {"UTC", "Asia/Kolkata", "America/Los_Angeles"})
  public void testTimestampFilterNearMinAndMaxIcebergToDelta(String sessionTimeZone) {
    String tableName = getTableName();
    String icebergTable = "default_iceberg.xtable_it." + tableName;
    String basePath = tempDir.resolve("xtable_it").resolve(tableName).toString();
    String dataPath = basePath + "/data";
    // 2026-11-14T00:39:17.250Z and 2026-11-14T00:39:18.926789Z, in one data file.
    long minMicros = 1794616757250000L;
    long maxMicros = 1794616758926789L;
    sparkSession.sql(
        String.format("CREATE TABLE %s (id INT, ts TIMESTAMP) USING iceberg", icebergTable));
    sparkSession.sql(
        String.format(
            "INSERT INTO %s VALUES (1, timestamp_micros(%d)), (2, timestamp_micros(%d))",
            icebergTable, minMicros, maxMicros));
    ConversionConfig conversionConfig =
        ConversionConfig.builder()
            .sourceTable(
                SourceTable.builder()
                    .name(tableName)
                    .formatName(ICEBERG)
                    .basePath(basePath)
                    .dataPath(dataPath)
                    .additionalProperties(new Properties())
                    .build())
            .targetTables(
                Collections.singletonList(
                    TargetTable.builder()
                        .name(tableName)
                        .formatName(DELTA)
                        .basePath(dataPath)
                        .additionalProperties(new Properties())
                        .build()))
            .syncMode(SyncMode.INCREMENTAL)
            .build();
    Map<String, SyncResult> results =
        conversionController.sync(conversionConfig, getConversionSourceProvider(ICEBERG));
    assertEquals(
        SyncStatusCode.SUCCESS, results.get(DELTA).getTableFormatSyncStatus().getStatusCode());

    // A new session, so tests running at the same time keep the UTC session time zone.
    SparkSession session = sparkSession.newSession();
    session.conf().set("spark.sql.session.timeZone", sessionTimeZone);
    for (String filter :
        Arrays.asList(
            String.format("ts > timestamp_micros(%d)", maxMicros - 1),
            String.format("ts < timestamp_micros(%d)", minMicros + 1))) {
      long sourceCount = session.read().format("iceberg").load(basePath).filter(filter).count();
      long targetCount = session.read().format("delta").load(dataPath).filter(filter).count();
      assertEquals(1, sourceCount, "Source row count for: " + filter);
      assertEquals(
          sourceCount,
          targetCount,
          String.format("Delta row count for %s in session time zone %s", filter, sessionTimeZone));
    }
  }

  // Delta and Hudi read columns by name, so a data file that stores a column under its old name
  // would return null for it, and a column that was dropped and added again would return the
  // dropped values.
  @ParameterizedTest
  @CsvSource({
    "FULL, RENAME COLUMN a TO b",
    "INCREMENTAL, RENAME COLUMN a TO b",
    "FULL, DROP COLUMN a; ADD COLUMN a STRING",
    "INCREMENTAL, DROP COLUMN a; ADD COLUMN a STRING"
  })
  public void testRenamedIcebergColumnFailsSyncUntilDataFilesAreRewritten(
      SyncMode syncMode, String schemaChanges) {
    String tableName = getTableName();
    String icebergTable = "default_iceberg.xtable_it." + tableName;
    String basePath = tempDir.resolve("xtable_it").resolve(tableName).toString();
    String dataPath = basePath + "/data";
    List<String> targetTableFormats = Arrays.asList(DELTA, HUDI);
    ConversionConfig conversionConfig =
        ConversionConfig.builder()
            .sourceTable(
                SourceTable.builder()
                    .name(tableName)
                    .formatName(ICEBERG)
                    .basePath(basePath)
                    .dataPath(dataPath)
                    .additionalProperties(new Properties())
                    .build())
            .targetTables(
                targetTableFormats.stream()
                    .map(
                        format ->
                            TargetTable.builder()
                                .name(tableName)
                                .formatName(format)
                                .basePath(dataPath)
                                .additionalProperties(new Properties())
                                .build())
                    .collect(Collectors.toList()))
            .syncMode(syncMode)
            .build();
    ConversionSourceProvider<?> conversionSourceProvider = getConversionSourceProvider(ICEBERG);

    sparkSession.sql(
        String.format("CREATE TABLE %s (id INT, a STRING) USING iceberg", icebergTable));
    sparkSession.sql(String.format("INSERT INTO %s VALUES (1, 'a1'), (2, 'a2')", icebergTable));
    conversionController.sync(conversionConfig, conversionSourceProvider);

    for (String schemaChange : schemaChanges.split(";")) {
      sparkSession.sql(String.format("ALTER TABLE %s %s", icebergTable, schemaChange));
    }
    sparkSession.sql(String.format("INSERT INTO %s VALUES (3, 'a3')", icebergTable));
    assertThrows(
        NotSupportedException.class,
        () -> conversionController.sync(conversionConfig, conversionSourceProvider));

    SparkActions.get(sparkSession)
        .rewriteDataFiles(new HadoopTables(jsc.hadoopConfiguration()).load(basePath))
        .option("rewrite-all", "true")
        .execute();
    checkTargetsMatchIcebergSource(
        conversionController.sync(conversionConfig, conversionSourceProvider),
        SyncMode.FULL,
        basePath,
        3);

    sparkSession.sql(String.format("REFRESH TABLE %s", icebergTable));
    sparkSession.sql(String.format("INSERT INTO %s VALUES (4, 'a4')", icebergTable));
    checkTargetsMatchIcebergSource(
        conversionController.sync(conversionConfig, conversionSourceProvider),
        syncMode,
        basePath,
        4);
  }

  private void checkTargetsMatchIcebergSource(
      Map<String, SyncResult> results, SyncMode expectedMode, String basePath, int expectedRows) {
    Dataset<Row> source = sparkSession.read().format("iceberg").load(basePath).orderBy("id");
    List<Row> sourceRows = source.collectAsList();
    assertEquals(expectedRows, sourceRows.size());
    results.forEach(
        (format, result) -> {
          assertEquals(
              SyncStatusCode.SUCCESS, result.getTableFormatSyncStatus().getStatusCode(), format);
          assertEquals(expectedMode, result.getMode(), format);
          assertEquals(
              sourceRows.toString(),
              sparkSession
                  .read()
                  .format(format.toLowerCase())
                  .load(basePath + "/data")
                  .select("id", source.columns()[1])
                  .orderBy("id")
                  .collectAsList()
                  .toString(),
              format);
        });
  }

  private Map<String, String> getTimeTravelOption(String tableFormat, Instant time) {
    Map<String, String> options = new HashMap<>();
    switch (tableFormat) {
      case HUDI:
        options.put("as.of.instant", DATE_FORMAT.format(time));
        break;
      case ICEBERG:
        options.put("as-of-timestamp", String.valueOf(time.toEpochMilli()));
        break;
      case DELTA:
        options.put("timestampAsOf", DATE_FORMAT.format(time));
        break;
      default:
        throw new IllegalArgumentException("Unknown table format: " + tableFormat);
    }
    return options;
  }

  private void checkDatasetEquivalenceWithFilter(
      String sourceFormat,
      GenericTable<?, ?> sourceTable,
      List<String> targetFormats,
      String filter,
      Map<String, String> additionalHudiReadOptions) {
    Map<String, Map<String, String>> targetOptions =
        targetFormats.contains(HUDI)
            ? Collections.singletonMap(HUDI, additionalHudiReadOptions)
            : Collections.emptyMap();
    checkDatasetEquivalence(
        sourceFormat,
        sourceTable,
        HUDI.equals(sourceFormat) ? additionalHudiReadOptions : Collections.emptyMap(),
        targetFormats,
        targetOptions,
        null,
        filter);
  }

  private void checkDatasetEquivalence(
      String sourceFormat,
      GenericTable<?, ?> sourceTable,
      List<String> targetFormats,
      Integer expectedCount) {
    checkDatasetEquivalence(
        sourceFormat,
        sourceTable,
        Collections.emptyMap(),
        targetFormats,
        Collections.emptyMap(),
        expectedCount,
        "1 = 1");
  }

  private void checkDatasetEquivalence(
      String sourceFormat,
      GenericTable<?, ?> sourceTable,
      Map<String, String> sourceOptions,
      List<String> targetFormats,
      Map<String, Map<String, String>> targetOptions,
      Integer expectedCount) {
    checkDatasetEquivalence(
        sourceFormat,
        sourceTable,
        sourceOptions,
        targetFormats,
        targetOptions,
        expectedCount,
        "1 = 1");
  }

  private void checkDatasetEquivalence(
      String sourceFormat,
      GenericTable<?, ?> sourceTable,
      Map<String, String> sourceOptions,
      List<String> targetFormats,
      Map<String, Map<String, String>> targetOptions,
      Integer expectedCount,
      String filterCondition) {
    Dataset<Row> sourceRows =
        sparkSession
            .read()
            .options(sourceOptions)
            .format(sourceFormat.toLowerCase())
            .load(sourceTable.getBasePath())
            .orderBy(sourceTable.getOrderByColumn())
            .filter(filterCondition);
    Map<String, Dataset<Row>> targetRowsByFormat =
        targetFormats.stream()
            .collect(
                Collectors.toMap(
                    Function.identity(),
                    targetFormat -> {
                      Map<String, String> finalTargetOptions =
                          targetOptions.getOrDefault(targetFormat, Collections.emptyMap());
                      if (targetFormat.equals(HUDI)) {
                        finalTargetOptions = new HashMap<>(finalTargetOptions);
                        finalTargetOptions.put(HoodieMetadataConfig.ENABLE.key(), "true");
                        finalTargetOptions.put(
                            "hoodie.datasource.read.extract.partition.values.from.path", "true");
                      }
                      return sparkSession
                          .read()
                          .options(finalTargetOptions)
                          .format(targetFormat.toLowerCase())
                          .load(sourceTable.getDataPath())
                          .orderBy(sourceTable.getOrderByColumn())
                          .filter(filterCondition);
                    }));

    List<String> sourceRowsList =
        sourceRows
            .selectExpr(getSelectColumnsArr(sourceTable.getColumnsToSelect(), sourceFormat))
            .toJSON()
            .collectAsList();
    targetRowsByFormat.forEach(
        (targetFormat, targetRows) -> {
          List<String> targetRowsList =
              targetRows
                  .selectExpr(getSelectColumnsArr(sourceTable.getColumnsToSelect(), targetFormat))
                  .toJSON()
                  .collectAsList();
          assertEquals(
              sourceRowsList.size(),
              targetRowsList.size(),
              String.format(
                  "Datasets have different row counts when reading from Spark. Source: %s, Target: %s",
                  sourceFormat, targetFormat));
          // sanity check the count to ensure test is set up properly
          if (expectedCount != null) {
            assertEquals(expectedCount, sourceRowsList.size());
          } else {
            // if count is not known ahead of time, ensure datasets are non-empty
            assertFalse(sourceRowsList.isEmpty());
          }

          if (containsUUIDFields(sourceRowsList) && containsUUIDFields(targetRowsList)) {
            compareDatasetWithUUID(sourceRowsList, targetRowsList);
          } else {
            assertEquals(
                sourceRowsList,
                targetRowsList,
                String.format(
                    "Datasets are not equivalent when reading from Spark. Source: %s, Target: %s",
                    sourceFormat, targetFormat));
          }
        });
  }

  /**
   * Extra Hudi read options for partition tests that need them. Hudi 1.2 defaults to lazy
   * file-index listing, which fails to parse partition values for some partition transforms (e.g.
   * timestamp-based partitions); forcing eager listing avoids that. Passed only for the cases that
   * require it via {@link #buildArgsForPartition}.
   */
  private static Map<String, String> getAdditionalHudiReadOptions() {
    Map<String, String> options = new HashMap<>();
    options.put("hoodie.datasource.read.file.index.listing.mode", "eager");
    return options;
  }

  /**
   * Compares two datasets where dataset1Rows is for Iceberg and dataset2Rows is for other formats
   * (such as Delta or Hudi). - For the "uuid_field", if present, the UUID from dataset1 (Iceberg)
   * is compared with the Base64-encoded UUID from dataset2 (other formats), after decoding. - For
   * all other fields, the values are compared directly. - If neither row contains the "uuid_field",
   * the rows are compared as plain JSON strings.
   *
   * @param dataset1Rows List of JSON rows representing the dataset in Iceberg format (UUID is
   *     stored as a string).
   * @param dataset2Rows List of JSON rows representing the dataset in other formats (UUID might be
   *     Base64-encoded).
   */
  private void compareDatasetWithUUID(List<String> dataset1Rows, List<String> dataset2Rows) {
    for (int i = 0; i < dataset1Rows.size(); i++) {
      String row1 = dataset1Rows.get(i);
      String row2 = dataset2Rows.get(i);
      if (row1.contains("uuid_field") && row2.contains("uuid_field")) {
        try {
          JsonNode node1 = OBJECT_MAPPER.readTree(row1);
          JsonNode node2 = OBJECT_MAPPER.readTree(row2);

          // check uuid field
          String uuidStr1 = node1.get("uuid_field").asText();
          byte[] bytes = Base64.getDecoder().decode(node2.get("uuid_field").asText());
          ByteBuffer bb = ByteBuffer.wrap(bytes);
          UUID uuid2 = new UUID(bb.getLong(), bb.getLong());
          String uuidStr2 = uuid2.toString();
          assertEquals(
              uuidStr1,
              uuidStr2,
              String.format(
                  "Datasets are not equivalent when reading from Spark. Source: %s, Target: %s",
                  uuidStr1, uuidStr2));

          // check other fields
          ((ObjectNode) node1).remove("uuid_field");
          ((ObjectNode) node2).remove("uuid_field");
          assertEquals(
              node1.toString(),
              node2.toString(),
              String.format(
                  "Datasets are not equivalent when comparing other fields. Source: %s, Target: %s",
                  node1, node2));
        } catch (JsonProcessingException e) {
          throw new RuntimeException(e);
        }
      } else {
        assertEquals(
            row1,
            row2,
            String.format(
                "Datasets are not equivalent when reading from Spark. Source: %s, Target: %s",
                row1, row2));
      }
    }
  }

  private static String[] getSelectColumnsArr(List<String> columnsToSelect, String format) {
    boolean isHudi = format.equals(HUDI);
    boolean isIceberg = format.equals(ICEBERG);
    return columnsToSelect.stream()
        .map(
            colName -> {
              if (colName.startsWith("timestamp_local_millis")) {
                if (isHudi) {
                  return String.format(
                      "unix_millis(CAST(%s AS TIMESTAMP)) AS %s", colName, colName);
                } else if (isIceberg) {
                  // iceberg is showing up as micros, so we need to divide by 1000 to get millis
                  return String.format("%s div 1000 AS %s", colName, colName);
                } else {
                  return colName;
                }
              } else if (isHudi && colName.startsWith("timestamp_local_micros")) {
                return String.format("unix_micros(CAST(%s AS TIMESTAMP)) AS %s", colName, colName);
              } else {
                return colName;
              }
            })
        .toArray(String[]::new);
  }

  private boolean containsUUIDFields(List<String> rows) {
    for (String row : rows) {
      if (row.contains("\"uuid_field\"")) {
        return true;
      }
    }
    return false;
  }

  private static Stream<Arguments> addBasicPartitionCases(Stream<Arguments> arguments) {
    // add unpartitioned and partitioned cases
    return arguments.flatMap(
        args -> {
          Object[] unpartitionedArgs = Arrays.copyOf(args.get(), args.get().length + 1);
          unpartitionedArgs[unpartitionedArgs.length - 1] = PartitionConfig.of(null, null);
          Object[] partitionedArgs = Arrays.copyOf(args.get(), args.get().length + 1);
          partitionedArgs[partitionedArgs.length - 1] =
              PartitionConfig.of("level:SIMPLE", "level:VALUE");
          return Stream.of(
              Arguments.arguments(unpartitionedArgs), Arguments.arguments(partitionedArgs));
        });
  }

  private static TableFormatPartitionDataHolder buildArgsForPartition(
      String sourceFormat,
      List<String> targetFormats,
      String hudiPartitionConfig,
      String xTablePartitionConfig,
      String filter) {
    return buildArgsForPartition(
        sourceFormat,
        targetFormats,
        hudiPartitionConfig,
        xTablePartitionConfig,
        filter,
        Collections.emptyMap());
  }

  private static TableFormatPartitionDataHolder buildArgsForPartition(
      String sourceFormat,
      List<String> targetFormats,
      String hudiPartitionConfig,
      String xTablePartitionConfig,
      String filter,
      Map<String, String> additionalHudiReadOptions) {
    return TableFormatPartitionDataHolder.builder()
        .sourceTableFormat(sourceFormat)
        .targetTableFormats(targetFormats)
        .hudiSourceConfig(Optional.ofNullable(hudiPartitionConfig))
        .xTablePartitionConfig(xTablePartitionConfig)
        .filter(filter)
        .additionalHudiReadOptions(additionalHudiReadOptions)
        .build();
  }

  @Builder
  @Value
  private static class TableFormatPartitionDataHolder {
    String sourceTableFormat;
    Map<String, String> sourceTableOptions;
    List<String> targetTableFormats;
    String xTablePartitionConfig;
    Optional<String> hudiSourceConfig;
    String filter;
    Map<String, String> additionalHudiReadOptions;
  }

  private static ConversionConfig getTableSyncConfig(
      String sourceTableFormat,
      SyncMode syncMode,
      String tableName,
      GenericTable table,
      List<String> targetTableFormats,
      String partitionConfig,
      Duration metadataRetention) {
    return getTableSyncConfig(
        sourceTableFormat,
        syncMode,
        tableName,
        table,
        targetTableFormats,
        partitionConfig,
        metadataRetention,
        null,
        false);
  }

  private static ConversionConfig getTableSyncConfig(
      String sourceTableFormat,
      SyncMode syncMode,
      String tableName,
      GenericTable table,
      List<String> targetTableFormats,
      String partitionConfig,
      Duration metadataRetention,
      HoodieTableVersion hudiTargetVersion) {
    return getTableSyncConfig(
        sourceTableFormat,
        syncMode,
        tableName,
        table,
        targetTableFormats,
        partitionConfig,
        metadataRetention,
        hudiTargetVersion,
        false);
  }

  // Same as above, but when useDeltaKernelTarget is true, routes any DELTA target through
  // ConversionTargetFactory's DeltaKernelConversionTarget rather than the default Standalone one,
  // by setting DeltaConversionTargetConfig.USE_KERNEL on that target's additional properties. This
  // lets a test validate the Kernel target writer through the same dispatch path (and the same
  // equivalence assertions) a Standalone target is validated with, per
  // https://github.com/apache/incubator-xtable/issues/886.
  private static ConversionConfig getTableSyncConfig(
      String sourceTableFormat,
      SyncMode syncMode,
      String tableName,
      GenericTable table,
      List<String> targetTableFormats,
      String partitionConfig,
      Duration metadataRetention,
      boolean useDeltaKernelTarget) {
    return getTableSyncConfig(
        sourceTableFormat,
        syncMode,
        tableName,
        table,
        targetTableFormats,
        partitionConfig,
        metadataRetention,
        null,
        useDeltaKernelTarget);
  }

  private static ConversionConfig getTableSyncConfig(
      String sourceTableFormat,
      SyncMode syncMode,
      String tableName,
      GenericTable table,
      List<String> targetTableFormats,
      String partitionConfig,
      Duration metadataRetention,
      HoodieTableVersion hudiTargetVersion,
      boolean useDeltaKernelTarget) {
    Properties sourceProperties = new Properties();
    if (partitionConfig != null) {
      sourceProperties.put(PARTITION_FIELD_SPEC_CONFIG, partitionConfig);
    }
    SourceTable sourceTable =
        SourceTable.builder()
            .name(tableName)
            .formatName(sourceTableFormat)
            .basePath(table.getBasePath())
            .dataPath(table.getDataPath())
            .additionalProperties(sourceProperties)
            .build();

    List<TargetTable> targetTables =
        targetTableFormats.stream()
            .map(
                formatName -> {
                  TypedProperties targetProperties =
                      hudiTargetProperties(formatName, hudiTargetVersion);
                  if (useDeltaKernelTarget && formatName.equals(DELTA)) {
                    targetProperties.setProperty(DeltaConversionTargetConfig.USE_KERNEL, "true");
                  }
                  return TargetTable.builder()
                      .name(tableName)
                      .formatName(formatName)
                      // set the metadata path to the data path as the default (required by Hudi)
                      .basePath(table.getDataPath())
                      .metadataRetention(metadataRetention)
                      .additionalProperties(targetProperties)
                      .build();
                })
            .collect(Collectors.toList());

    return ConversionConfig.builder()
        .sourceTable(sourceTable)
        .targetTables(targetTables)
        .syncMode(syncMode)
        .build();
  }

  /**
   * Returns the additional properties for a target table, pinning the Hudi target table version
   * when one is supplied (and the target is Hudi) so a single test can exercise both v6 and v9.
   */
  private static TypedProperties hudiTargetProperties(
      String formatName, HoodieTableVersion hudiTargetVersion) {
    TypedProperties properties = new TypedProperties();
    if (HUDI.equals(formatName) && hudiTargetVersion != null) {
      properties.setProperty(
          HudiTargetConfig.HUDI_TABLE_VERSION, String.valueOf(hudiTargetVersion.versionCode()));
    }
    return properties;
  }
}
