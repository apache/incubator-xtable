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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.hadoop.conf.Configuration;
import org.apache.spark.SparkConf;
import org.apache.spark.serializer.KryoSerializer;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import org.apache.spark.sql.delta.GeneratedColumn;

import scala.Option;
import scala.collection.JavaConverters;
import scala.collection.Seq;

import io.delta.standalone.DeltaLog;
import io.delta.standalone.DeltaScan;
import io.delta.standalone.Snapshot;
import io.delta.standalone.actions.AddFile;
import io.delta.standalone.data.CloseableIterator;
import io.delta.standalone.expressions.And;
import io.delta.standalone.expressions.Column;
import io.delta.standalone.expressions.EqualTo;
import io.delta.standalone.expressions.Expression;
import io.delta.standalone.expressions.Literal;
import io.delta.standalone.types.IntegerType;
import io.delta.standalone.types.StringType;

import org.apache.xtable.conversion.TargetTable;
import org.apache.xtable.model.InternalSnapshot;
import org.apache.xtable.model.InternalTable;
import org.apache.xtable.model.metadata.TableSyncMetadata;
import org.apache.xtable.model.schema.InternalField;
import org.apache.xtable.model.schema.InternalPartitionField;
import org.apache.xtable.model.schema.InternalSchema;
import org.apache.xtable.model.schema.InternalType;
import org.apache.xtable.model.schema.PartitionTransformType;
import org.apache.xtable.model.stat.PartitionValue;
import org.apache.xtable.model.stat.Range;
import org.apache.xtable.model.storage.DataLayoutStrategy;
import org.apache.xtable.model.storage.FileFormat;
import org.apache.xtable.model.storage.InternalDataFile;
import org.apache.xtable.model.storage.InternalFile;
import org.apache.xtable.model.storage.InternalFilesDiff;
import org.apache.xtable.model.storage.PartitionFileGroup;
import org.apache.xtable.model.storage.TableFormat;
import org.apache.xtable.model.sync.SyncResult;
import org.apache.xtable.model.sync.SyncStatusCode;
import org.apache.xtable.schema.SchemaFieldFinder;
import org.apache.xtable.spi.sync.TableFormatSync;

/**
 * Validates that the delta log is properly created/updated. Also validates that our assumptions
 * around partitioning are working as expected.
 */
@Execution(SAME_THREAD)
public class TestDeltaSync {
  private static final Random RANDOM = new Random();
  private static final Instant LAST_COMMIT_TIME = Instant.ofEpochSecond(1000);
  private static SparkSession sparkSession;

  @TempDir public static java.nio.file.Path tempDir;
  private DeltaConversionTarget conversionTarget;
  private Path basePath;
  private String tableName;

  @BeforeAll
  public static void setupOnce() {
    sparkSession = buildSparkSession();
  }

  @AfterAll
  public static void teardown() {
    sparkSession.close();
  }

  @BeforeEach
  public void setup() throws IOException {
    useBasePath("test-" + UUID.randomUUID());
  }

  @Test
  public void testCreateSnapshotControlFlow() throws Exception {
    InternalSchema schema1 = getInternalSchema();
    List<InternalField> fields2 = new ArrayList<>(schema1.getFields());
    fields2.add(
        InternalField.builder()
            .name("float_field")
            .schema(
                InternalSchema.builder()
                    .name("float")
                    .dataType(InternalType.FLOAT)
                    .isNullable(true)
                    .build())
            .build());
    InternalSchema schema2 = getInternalSchema().toBuilder().fields(fields2).build();
    InternalTable table1 = getInternalTable(tableName, basePath, schema1, null, LAST_COMMIT_TIME);
    InternalTable table2 = getInternalTable(tableName, basePath, schema2, null, LAST_COMMIT_TIME);

    InternalDataFile dataFile1 = getDataFile(1, Collections.emptyList(), basePath);
    InternalDataFile dataFile2 = getDataFile(2, Collections.emptyList(), basePath);
    InternalDataFile dataFile3 = getDataFile(3, Collections.emptyList(), basePath);

    InternalSnapshot snapshot1 = buildSnapshot(table1, "0", dataFile1, dataFile2);
    InternalSnapshot snapshot2 = buildSnapshot(table2, "1", dataFile2, dataFile3);

    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot1);
    validateDeltaTable(basePath, new HashSet<>(Arrays.asList(dataFile1, dataFile2)), null);

    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot2);
    validateDeltaTable(basePath, new HashSet<>(Arrays.asList(dataFile2, dataFile3)), null);
  }

  @Test
  public void testPrimitiveFieldPartitioning() throws Exception {
    InternalSchema schema = getInternalSchema();
    InternalPartitionField internalPartitionField =
        InternalPartitionField.builder()
            .sourceField(
                InternalField.builder()
                    .name("string_field")
                    .schema(
                        InternalSchema.builder()
                            .name("string")
                            .dataType(InternalType.STRING)
                            .build())
                    .build())
            .transformType(PartitionTransformType.VALUE)
            .build();
    InternalTable table =
        getInternalTable(
            tableName,
            basePath,
            schema,
            Collections.singletonList(internalPartitionField),
            LAST_COMMIT_TIME);

    List<PartitionValue> partitionValues1 =
        Collections.singletonList(
            PartitionValue.builder()
                .partitionField(internalPartitionField)
                .range(Range.scalar("level"))
                .build());
    List<PartitionValue> partitionValues2 =
        Collections.singletonList(
            PartitionValue.builder()
                .partitionField(internalPartitionField)
                .range(Range.scalar("warning"))
                .build());
    InternalDataFile dataFile1 = getDataFile(1, partitionValues1, basePath);
    InternalDataFile dataFile2 = getDataFile(2, partitionValues1, basePath);
    InternalDataFile dataFile3 = getDataFile(3, partitionValues2, basePath);

    EqualTo equalToExpr =
        new EqualTo(new Column("string_field", new StringType()), Literal.of("warning"));

    InternalSnapshot snapshot1 = buildSnapshot(table, "0", dataFile1, dataFile2, dataFile3);

    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot1);
    validateDeltaTable(basePath, new HashSet<>(Arrays.asList(dataFile3)), equalToExpr);
  }

  @Test
  public void testPartitionSpecChangeOnExistingTable() throws Exception {
    InternalPartitionField stringPartition = getValuePartitionField("string_field");
    InternalPartitionField intPartition = getValuePartitionField("int_field");
    PartitionValue stringValue = getPartitionValue(stringPartition, "level");
    PartitionValue intValue = getPartitionValue(intPartition, 10);
    List<InternalPartitionField> bothPartitions = Arrays.asList(stringPartition, intPartition);

    InternalDataFile dataFile1 = getDataFile(1, Collections.singletonList(stringValue), basePath);
    syncWithPartitionFields(Collections.singletonList(stringPartition), "0", dataFile1);

    // dataFile1 stays in the table without a value for int_field.
    InternalDataFile dataFile2 = getDataFile(2, Arrays.asList(stringValue, intValue), basePath);
    SyncResult.SyncStatus status =
        syncWithPartitionFields(bothPartitions, "1", dataFile1, dataFile2);
    assertEquals(SyncStatusCode.ERROR, status.getStatusCode());
    String message = status.getErrorDetails().getErrorMessage();
    assertTrue(message.contains("Cannot change the partition columns"), message);
    validateDeltaTable(basePath, Collections.singleton(dataFile1), null);

    // Every file is replaced, so all files have values for both columns.
    status = syncWithPartitionFields(bothPartitions, "2", dataFile2);
    assertEquals(SyncStatusCode.SUCCESS, status.getStatusCode());
    validateDeltaTable(basePath, Collections.singleton(dataFile2), null);

    // dataFile2 stays in the table and has a value for the remaining column.
    InternalDataFile dataFile3 = getDataFile(3, Collections.singletonList(intValue), basePath);
    status =
        syncWithPartitionFields(Collections.singletonList(intPartition), "3", dataFile2, dataFile3);
    assertEquals(SyncStatusCode.SUCCESS, status.getStatusCode());
    validateDeltaTable(basePath, new HashSet<>(Arrays.asList(dataFile2, dataFile3)), null);
  }

  private SyncResult.SyncStatus syncWithPartitionFields(
      List<InternalPartitionField> partitionFields,
      String sourceIdentifier,
      InternalDataFile... dataFiles) {
    InternalTable table =
        getInternalTable(
            tableName, basePath, getInternalSchema(), partitionFields, LAST_COMMIT_TIME);
    return TableFormatSync.getInstance()
        .syncSnapshot(
            Collections.singletonList(conversionTarget),
            buildSnapshot(table, sourceIdentifier, dataFiles))
        .get(TableFormat.DELTA)
        .getTableFormatSyncStatus();
  }

  private InternalPartitionField getValuePartitionField(String fieldName) {
    return InternalPartitionField.builder()
        .sourceField(
            SchemaFieldFinder.getInstance().findFieldByPath(getInternalSchema(), fieldName))
        .transformType(PartitionTransformType.VALUE)
        .build();
  }

  private static PartitionValue getPartitionValue(InternalPartitionField field, Object value) {
    return PartitionValue.builder().partitionField(field).range(Range.scalar(value)).build();
  }

  @Test
  public void testMultipleFieldPartitioning() throws Exception {
    InternalSchema schema = getInternalSchema();
    InternalPartitionField internalPartitionField1 =
        InternalPartitionField.builder()
            .sourceField(
                InternalField.builder()
                    .name("string_field")
                    .schema(
                        InternalSchema.builder()
                            .name("string")
                            .dataType(InternalType.STRING)
                            .build())
                    .build())
            .transformType(PartitionTransformType.VALUE)
            .build();
    InternalPartitionField internalPartitionField2 =
        InternalPartitionField.builder()
            .sourceField(
                InternalField.builder()
                    .name("int_field")
                    .schema(InternalSchema.builder().name("int").dataType(InternalType.INT).build())
                    .build())
            .transformType(PartitionTransformType.VALUE)
            .build();
    InternalTable table =
        getInternalTable(
            tableName,
            basePath,
            schema,
            Arrays.asList(internalPartitionField1, internalPartitionField2),
            LAST_COMMIT_TIME);

    List<PartitionValue> partitionValues1 =
        Arrays.asList(
            PartitionValue.builder()
                .partitionField(internalPartitionField1)
                .range(Range.scalar("level"))
                .build(),
            PartitionValue.builder()
                .partitionField(internalPartitionField2)
                .range(Range.scalar(10))
                .build());
    List<PartitionValue> partitionValues2 =
        Arrays.asList(
            PartitionValue.builder()
                .partitionField(internalPartitionField1)
                .range(Range.scalar("level"))
                .build(),
            PartitionValue.builder()
                .partitionField(internalPartitionField2)
                .range(Range.scalar(20))
                .build());
    List<PartitionValue> partitionValues3 =
        Arrays.asList(
            PartitionValue.builder()
                .partitionField(internalPartitionField1)
                .range(Range.scalar("warning"))
                .build(),
            PartitionValue.builder()
                .partitionField(internalPartitionField2)
                .range(Range.scalar(20))
                .build());

    InternalDataFile dataFile1 = getDataFile(1, partitionValues1, basePath);
    InternalDataFile dataFile2 = getDataFile(2, partitionValues2, basePath);
    InternalDataFile dataFile3 = getDataFile(3, partitionValues3, basePath);

    EqualTo equalToExpr1 =
        new EqualTo(new Column("string_field", new StringType()), Literal.of("level"));
    EqualTo equalToExpr2 = new EqualTo(new Column("int_field", new IntegerType()), Literal.of(20));
    And CombinedExpr = new And(equalToExpr1, equalToExpr2);

    InternalSnapshot snapshot1 = buildSnapshot(table, "0", dataFile1, dataFile2, dataFile3);
    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot1);
    validateDeltaTable(basePath, new HashSet<>(Arrays.asList(dataFile2)), CombinedExpr);
  }

  // As of delta version 2.1.1, there is no way to use generated partition filters when listing
  // files for a snapshot. Instead we check our assumptions around how to generate partition filters
  // by manually invoking code within Delta that translates filters from the base column to the
  // generated column.
  @ParameterizedTest
  @MethodSource(value = "timestampPartitionTestingArgs")
  public void testTimestampPartitioning(PartitionTransformType transformType) throws Exception {
    InternalSchema schema = getInternalSchema();
    InternalPartitionField partitionField =
        InternalPartitionField.builder()
            .sourceField(SchemaFieldFinder.getInstance().findFieldByPath(schema, "timestamp_field"))
            .transformType(transformType)
            .build();
    InternalTable table =
        getInternalTable(
            tableName,
            basePath,
            schema,
            Collections.singletonList(partitionField),
            LAST_COMMIT_TIME);

    List<PartitionValue> partitionValues1 =
        Collections.singletonList(
            PartitionValue.builder()
                .partitionField(partitionField)
                .range(Range.scalar(Instant.parse("2022-10-01T00:00:00.00Z").toEpochMilli()))
                .build());
    List<PartitionValue> partitionValues2 =
        Collections.singletonList(
            PartitionValue.builder()
                .partitionField(partitionField)
                .range(Range.scalar(Instant.parse("2022-10-03T00:00:00.00Z").toEpochMilli()))
                .build());
    InternalDataFile dataFile1 = getDataFile(1, partitionValues1, basePath);
    InternalDataFile dataFile2 = getDataFile(2, partitionValues1, basePath);
    InternalDataFile dataFile3 = getDataFile(3, partitionValues2, basePath);

    InternalSnapshot snapshot1 = buildSnapshot(table, "0", dataFile1, dataFile2, dataFile3);

    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot1);

    Dataset<Row> dataset = sparkSession.read().format("delta").load(basePath.toString());
    org.apache.spark.sql.catalyst.expressions.Expression expression =
        dataset
            .col("timestamp_field")
            .leq(
                org.apache.spark.sql.catalyst.expressions.Literal.create(
                    Instant.parse("2022-10-02T00:00:00.00Z").toEpochMilli() * 1000,
                    DataTypes.TimestampType))
            .expr();
    org.apache.spark.sql.delta.DeltaLog deltaLog =
        org.apache.spark.sql.delta.DeltaLog.forTable(sparkSession, basePath.toString());
    org.apache.spark.sql.delta.Snapshot snapshot = deltaLog.getSnapshotAtInit().snapshot();
    Seq<org.apache.spark.sql.catalyst.expressions.Expression> expressionSeq =
        scala.collection.JavaConversions.asScalaBuffer(Collections.singletonList(expression));
    Seq<org.apache.spark.sql.catalyst.expressions.Expression> translatedExpression =
        GeneratedColumn.generatePartitionFilters(
            sparkSession, snapshot, expressionSeq, dataset.logicalPlan());
    assertEquals(1, translatedExpression.size());
    assertTrue(
        JavaConverters.seqAsJavaList(translatedExpression)
            .get(0)
            .toString()
            .contains(String.format("xtable_partition_col_%s_timestamp_field", transformType)));
  }

  @Test
  public void testSourceTargetIdMapping() throws Exception {
    InternalSchema baseSchema = getInternalSchema();
    InternalTable sourceTable =
        getInternalTable("source_table", basePath, baseSchema, null, LAST_COMMIT_TIME);

    InternalDataFile sourceDataFile1 = getDataFile(101, Collections.emptyList(), basePath);
    InternalDataFile sourceDataFile2 = getDataFile(102, Collections.emptyList(), basePath);
    InternalDataFile sourceDataFile3 = getDataFile(103, Collections.emptyList(), basePath);

    InternalSnapshot sourceSnapshot1 =
        buildSnapshot(sourceTable, "0", sourceDataFile1, sourceDataFile2);
    InternalSnapshot sourceSnapshot2 =
        buildSnapshot(sourceTable, "1", sourceDataFile2, sourceDataFile3);

    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), sourceSnapshot1);
    Optional<String> mappedTargetId1 =
        conversionTarget.getTargetCommitIdentifier(sourceSnapshot1.getSourceIdentifier());
    validateDeltaTable(
        basePath, new HashSet<>(Arrays.asList(sourceDataFile1, sourceDataFile2)), null);
    assertTrue(mappedTargetId1.isPresent());
    assertEquals("0", mappedTargetId1.get());

    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), sourceSnapshot2);
    Optional<String> mappedTargetId2 =
        conversionTarget.getTargetCommitIdentifier(sourceSnapshot2.getSourceIdentifier());
    validateDeltaTable(
        basePath, new HashSet<>(Arrays.asList(sourceDataFile2, sourceDataFile3)), null);
    assertTrue(mappedTargetId2.isPresent());
    assertEquals("1", mappedTargetId2.get());

    Optional<String> unmappedTargetId = conversionTarget.getTargetCommitIdentifier("s3");
    assertFalse(unmappedTargetId.isPresent());
  }

  @Test
  public void testGetTargetCommitIdentifierWithNullSourceIdentifier() throws Exception {
    InternalSchema baseSchema = getInternalSchema();
    InternalTable internalTable =
        getInternalTable("source_table", basePath, baseSchema, null, LAST_COMMIT_TIME);
    InternalDataFile sourceDataFile = getDataFile(101, Collections.emptyList(), basePath);
    InternalSnapshot snapshot = buildSnapshot(internalTable, "0", sourceDataFile);

    // Mock the snapshot sync process like getSyncResult()
    conversionTarget.beginSync(internalTable);
    TableSyncMetadata tableSyncMetadata =
        TableSyncMetadata.of(internalTable.getLatestCommitTime(), snapshot.getPendingCommits());
    conversionTarget.syncMetadata(tableSyncMetadata);
    conversionTarget.syncSchema(internalTable.getReadSchema());
    conversionTarget.syncPartitionSpec(internalTable.getPartitioningFields());
    conversionTarget.syncFilesForSnapshot(snapshot.getPartitionedDataFiles());
    conversionTarget.completeSync();

    // No crash should happen during the process
    Optional<String> unmappedTargetId = conversionTarget.getTargetCommitIdentifier("0");
    // The targetIdentifier is expected to not be found
    assertFalse(unmappedTargetId.isPresent());
  }

  @Test
  public void testTimestampNtz() {
    InternalSchema schema1 = getInternalSchemaWithTimestampNtz();
    List<InternalField> fields2 = new ArrayList<>(schema1.getFields());
    fields2.add(
        InternalField.builder()
            .name("float_field")
            .schema(
                InternalSchema.builder()
                    .name("float")
                    .dataType(InternalType.FLOAT)
                    .isNullable(true)
                    .build())
            .build());
    InternalSchema schema2 = getInternalSchema().toBuilder().fields(fields2).build();
    InternalTable table1 = getInternalTable(tableName, basePath, schema1, null, LAST_COMMIT_TIME);
    InternalTable table2 = getInternalTable(tableName, basePath, schema2, null, LAST_COMMIT_TIME);

    InternalDataFile dataFile1 = getDataFile(1, Collections.emptyList(), basePath);
    InternalDataFile dataFile2 = getDataFile(2, Collections.emptyList(), basePath);
    InternalDataFile dataFile3 = getDataFile(3, Collections.emptyList(), basePath);

    InternalSnapshot snapshot1 = buildSnapshot(table1, "0", dataFile1, dataFile2);
    InternalSnapshot snapshot2 = buildSnapshot(table2, "1", dataFile2, dataFile3);

    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot1);
    validateDeltaTableUsingSpark(basePath, new HashSet<>(Arrays.asList(dataFile1, dataFile2)));
    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot2);
    validateDeltaTableUsingSpark(basePath, new HashSet<>(Arrays.asList(dataFile2, dataFile3)));
  }

  @Test
  public void testTablePropertiesSetOnTargetAreKept() throws Exception {
    InternalSchema schema = getInternalSchema();
    InternalTable table = getInternalTable(tableName, basePath, schema, null, LAST_COMMIT_TIME);
    InternalDataFile dataFile1 = getDataFile(1, Collections.emptyList(), basePath);
    InternalDataFile dataFile2 = getDataFile(2, Collections.emptyList(), basePath);

    TableFormatSync.getInstance()
        .syncSnapshot(
            Collections.singletonList(conversionTarget), buildSnapshot(table, "0", dataFile1));
    sparkSession.sql(
        "ALTER TABLE delta.`"
            + basePath
            + "` SET TBLPROPERTIES ('delta.checkpointInterval' = '5',"
            + " 'delta.enableDeletionVectors' = 'true')");
    TableFormatSync.getInstance()
        .syncSnapshot(
            Collections.singletonList(conversionTarget),
            buildSnapshot(table, "1", dataFile1, dataFile2));

    Map<String, String> properties =
        sparkSession.sql("SHOW TBLPROPERTIES delta.`" + basePath + "`").collectAsList().stream()
            .collect(Collectors.toMap(row -> row.getString(0), row -> row.getString(1)));
    assertEquals("5", properties.get("delta.checkpointInterval"));
    assertEquals("true", properties.get("delta.enableDeletionVectors"));
    assertEquals("interval 1 hours", properties.get("delta.logRetentionDuration"));
    assertTrue(properties.containsKey(TableSyncMetadata.XTABLE_METADATA));
    assertEquals(
        2L,
        sparkSession
            .sql("DESCRIBE DETAIL delta.`" + basePath + "`")
            .select("numFiles")
            .first()
            .getLong(0));
  }

  @Test
  public void testColumnMappingSetOnTargetIsNotKept() throws Exception {
    InternalSchema schema = getInternalSchema();
    InternalTable table = getInternalTable(tableName, basePath, schema, null, LAST_COMMIT_TIME);
    InternalDataFile dataFile1 = getDataFile(1, Collections.emptyList(), basePath);
    InternalDataFile dataFile2 = getDataFile(2, Collections.emptyList(), basePath);

    TableFormatSync.getInstance()
        .syncSnapshot(
            Collections.singletonList(conversionTarget), buildSnapshot(table, "0", dataFile1));
    sparkSession.sql(
        "ALTER TABLE delta.`"
            + basePath
            + "` SET TBLPROPERTIES ('delta.minReaderVersion' = '2',"
            + " 'delta.minWriterVersion' = '5', 'delta.columnMapping.mode' = 'name')");
    TableFormatSync.getInstance()
        .syncSnapshot(
            Collections.singletonList(conversionTarget),
            buildSnapshot(table, "1", dataFile1, dataFile2));

    // Delta refuses to turn column mapping off, so the sync fails instead of giving the columns
    // new physical names that the existing files do not have.
    StructType targetSchema =
        org.apache.spark.sql.delta.DeltaLog.forTable(sparkSession, basePath.toString())
            .update(false, Option.empty())
            .metadata()
            .schema();
    assertEquals(
        "long_field",
        targetSchema.apply("long_field").metadata().getString("delta.columnMapping.physicalName"));
    assertEquals(
        1L,
        sparkSession
            .sql("DESCRIBE DETAIL delta.`" + basePath + "`")
            .select("numFiles")
            .first()
            .getLong(0));
  }

  @Test
  public void testPathsWithSpecialCharacters() throws Exception {
    useBasePath("table with space-" + UUID.randomUUID());
    InternalTable table =
        getInternalTable(tableName, basePath, getInternalSchema(), null, LAST_COMMIT_TIME);
    Set<InternalDataFile> removed = new HashSet<>();
    Set<InternalDataFile> retained = new HashSet<>();
    for (String directory :
        Arrays.asList("s=level 1", "s=10%3A00", "s=10:00", "s=a%2Fb", "s=a+b#c?d", "s=é")) {
      String path = "file:" + basePath + "/" + directory;
      removed.add(InternalDataFile.builder().physicalPath(path + "/removed.parquet").build());
      retained.add(InternalDataFile.builder().physicalPath(path + "/retained.parquet").build());
    }
    Set<InternalDataFile> all = new HashSet<>(removed);
    all.addAll(retained);

    for (String commit : Arrays.asList("0", "1")) {
      TableFormatSync.getInstance()
          .syncSnapshot(
              Collections.singletonList(conversionTarget),
              buildSnapshot(table, commit, all.toArray(new InternalDataFile[0])));
      validateDeltaTable(basePath, all, null);
    }

    conversionTarget.beginSync(table);
    conversionTarget.syncSchema(table.getReadSchema());
    conversionTarget.syncMetadata(
        TableSyncMetadata.of(LAST_COMMIT_TIME, Collections.emptyList(), "TEST", "2"));
    conversionTarget.syncFilesForDiff(InternalFilesDiff.builder().filesRemoved(removed).build());
    conversionTarget.completeSync();
    validateDeltaTable(basePath, retained, null);
  }

  private void useBasePath(String name) throws IOException {
    tableName = name;
    basePath = tempDir.resolve(name);
    Files.createDirectories(basePath);
    conversionTarget =
        new DeltaConversionTarget(
            TargetTable.builder()
                .name(tableName)
                .basePath(basePath.toString())
                .metadataRetention(Duration.of(1, ChronoUnit.HOURS))
                .formatName(TableFormat.DELTA)
                .build(),
            sparkSession);
  }

  private static Stream<Arguments> timestampPartitionTestingArgs() {
    return Stream.of(
        Arguments.of(PartitionTransformType.YEAR),
        Arguments.of(PartitionTransformType.MONTH),
        Arguments.of(PartitionTransformType.DAY),
        Arguments.of(PartitionTransformType.HOUR));
  }

  private void validateDeltaTable(
      Path basePath, Set<InternalDataFile> internalDataFiles, Expression filterExpression)
      throws IOException {
    DeltaLog deltaLog = DeltaLog.forTable(new Configuration(), basePath.toString());
    assertTrue(deltaLog.tableExists());
    Snapshot snapshot =
        deltaLog.getSnapshotForVersionAsOf(
            deltaLog.getVersionBeforeOrAtTimestamp(Instant.now().toEpochMilli()));
    DeltaScan deltaScan;
    if (filterExpression == null) {
      deltaScan = snapshot.scan();
    } else {
      deltaScan = snapshot.scan(filterExpression);
    }
    Map<String, InternalDataFile> pathToFile =
        internalDataFiles.stream()
            .collect(Collectors.toMap(InternalDataFile::getPhysicalPath, Function.identity()));
    int count = 0;
    try (CloseableIterator<AddFile> fileItr = deltaScan.getFiles()) {
      for (CloseableIterator<AddFile> it = fileItr; it.hasNext(); ) {
        AddFile addFile = it.next();
        String fullPath =
            new org.apache.hadoop.fs.Path(
                    "file:" + basePath,
                    new org.apache.hadoop.fs.Path(URI.create(addFile.getPath())))
                .toString();
        InternalDataFile expected = pathToFile.get(fullPath);
        assertNotNull(expected);
        assertEquals(addFile.getSize(), expected.getFileSizeBytes());
        count++;
      }
    }
    assertEquals(
        internalDataFiles.size(), count, "Number of files from DeltaScan don't match expectation");
  }

  private void validateDeltaTableUsingSpark(
      Path basePath, Set<InternalDataFile> internalDataFiles) {
    Dataset<Row> dataset = sparkSession.read().format("delta").load(basePath.toString());
    long countFromFiles = internalDataFiles.stream().mapToLong(InternalFile::getRecordCount).sum();
    Assertions.assertEquals(countFromFiles, dataset.count());
  }

  private InternalSnapshot buildSnapshot(
      InternalTable table, String sourceIdentifier, InternalDataFile... dataFiles) {
    return InternalSnapshot.builder()
        .table(table)
        .partitionedDataFiles(PartitionFileGroup.fromFiles(Arrays.asList(dataFiles)))
        .sourceIdentifier(sourceIdentifier)
        .build();
  }

  private InternalTable getInternalTable(
      String tableName,
      Path basePath,
      InternalSchema schema,
      List<InternalPartitionField> partitionFields,
      Instant lastCommitTime) {
    return InternalTable.builder()
        .name(tableName)
        .basePath(basePath.toUri().toString())
        .layoutStrategy(DataLayoutStrategy.FLAT)
        .tableFormat(TableFormat.HUDI)
        .readSchema(schema)
        .partitioningFields(partitionFields)
        .latestCommitTime(lastCommitTime)
        .build();
  }

  private InternalDataFile getDataFile(
      int index, List<PartitionValue> partitionValues, Path basePath) {
    String physicalPath =
        new org.apache.hadoop.fs.Path(basePath.toUri() + "physical" + index + ".parquet")
            .toString();
    return InternalDataFile.builder()
        .fileFormat(FileFormat.APACHE_PARQUET)
        .fileSizeBytes(RANDOM.nextInt(10000))
        .physicalPath(physicalPath)
        .recordCount(RANDOM.nextInt(10000))
        .partitionValues(partitionValues)
        .columnStats(Collections.emptyList())
        .build();
  }

  private InternalSchema getInternalSchema() {
    Map<InternalSchema.MetadataKey, Object> timestampMetadata = new HashMap<>();
    timestampMetadata.put(
        InternalSchema.MetadataKey.TIMESTAMP_PRECISION, InternalSchema.MetadataValue.MILLIS);
    return InternalSchema.builder()
        .dataType(InternalType.RECORD)
        .name("top_level_schema")
        .fields(
            Arrays.asList(
                InternalField.builder()
                    .name("long_field")
                    .schema(
                        InternalSchema.builder()
                            .name("long")
                            .dataType(InternalType.LONG)
                            .isNullable(true)
                            .build())
                    .build(),
                InternalField.builder()
                    .name("string_field")
                    .schema(
                        InternalSchema.builder()
                            .name("string")
                            .dataType(InternalType.STRING)
                            .isNullable(true)
                            .build())
                    .build(),
                InternalField.builder()
                    .name("int_field")
                    .schema(
                        InternalSchema.builder()
                            .name("int")
                            .dataType(InternalType.INT)
                            .isNullable(true)
                            .build())
                    .build(),
                InternalField.builder()
                    .name("timestamp_field")
                    .schema(
                        InternalSchema.builder()
                            .name("time")
                            .dataType(InternalType.TIMESTAMP)
                            .isNullable(true)
                            .metadata(timestampMetadata)
                            .build())
                    .build()))
        .isNullable(false)
        .build();
  }

  private InternalSchema getInternalSchemaWithTimestampNtz() {
    Map<InternalSchema.MetadataKey, Object> timestampMetadata = new HashMap<>();
    timestampMetadata.put(
        InternalSchema.MetadataKey.TIMESTAMP_PRECISION, InternalSchema.MetadataValue.MICROS);
    List<InternalField> fields = new ArrayList<>(getInternalSchema().getFields());
    fields.add(
        InternalField.builder()
            .name("timestamp_ntz_field")
            .schema(
                InternalSchema.builder()
                    .name("time_ntz")
                    .dataType(InternalType.TIMESTAMP_NTZ)
                    .isNullable(true)
                    .metadata(timestampMetadata)
                    .build())
            .build());
    return getInternalSchema().toBuilder().fields(fields).build();
  }

  private static SparkSession buildSparkSession() {
    SparkConf sparkConf =
        new SparkConf()
            .setAppName("testdeltasync")
            .set("spark.serializer", KryoSerializer.class.getName())
            .set("spark.databricks.delta.constraints.allowUnenforcedNotNull.enabled", "true")
            .set("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .set(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .set("spark.master", "local[2]");
    return SparkSession.builder().config(sparkConf).getOrCreate();
  }
}
