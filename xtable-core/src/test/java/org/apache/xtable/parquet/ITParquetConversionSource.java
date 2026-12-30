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
 
package org.apache.xtable.parquet;

import static org.apache.spark.sql.functions.expr;
import static org.apache.xtable.GenericTable.getTableName;
import static org.apache.xtable.model.storage.TableFormat.DELTA;
import static org.apache.xtable.model.storage.TableFormat.HUDI;
import static org.apache.xtable.model.storage.TableFormat.ICEBERG;
import static org.apache.xtable.model.storage.TableFormat.PARQUET;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import lombok.Builder;
import lombok.Value;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.DataFrameReader;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.MetadataBuilder;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import org.apache.hudi.client.HoodieReadClient;
import org.apache.hudi.common.config.HoodieMetadataConfig;

import org.apache.xtable.GenericTable;
import org.apache.xtable.conversion.ConversionConfig;
import org.apache.xtable.conversion.ConversionController;
import org.apache.xtable.conversion.ConversionSourceProvider;
import org.apache.xtable.conversion.SourceTable;
import org.apache.xtable.conversion.TargetTable;
import org.apache.xtable.exception.NotSupportedException;
import org.apache.xtable.hudi.HudiTestUtil;
import org.apache.xtable.model.InstantsForIncrementalSync;
import org.apache.xtable.model.InstantsForIncrementalSync.TargetSyncInstant;
import org.apache.xtable.model.InternalSnapshot;
import org.apache.xtable.model.InternalTable;
import org.apache.xtable.model.TableChange;
import org.apache.xtable.model.storage.InternalDataFile;
import org.apache.xtable.model.storage.TableFormat;
import org.apache.xtable.model.sync.SyncMode;
import org.apache.xtable.model.sync.SyncResult;
import org.apache.xtable.model.sync.SyncStatusCode;

public class ITParquetConversionSource {
  public static final String PARTITION_FIELD_SPEC_CONFIG =
      "xtable.parquet.source.partition_field_spec_config";
  @TempDir public static Path tempDir;
  private static JavaSparkContext jsc;
  private static SparkSession sparkSession;
  private static StructType schema;

  @BeforeAll
  public static void setupOnce() {
    SparkConf sparkConf = HudiTestUtil.getSparkConf(tempDir);
    sparkConf = HoodieReadClient.addHoodieSupport(sparkConf);
    sparkConf.set("parquet.avro.write-old-list-structure", "false");
    sparkConf.set("spark.sql.parquet.writeLegacyFormat", "false");
    sparkConf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS");
    sparkSession = SparkSession.builder().config(sparkConf).getOrCreate();
    jsc = JavaSparkContext.fromSparkContext(sparkSession.sparkContext());
  }

  @AfterAll
  public static void teardown() {
    if (jsc != null) {
      jsc.stop();
      jsc = null;
    }
    if (sparkSession != null) {
      sparkSession.stop();
      sparkSession = null;
    }
  }

  private static TableFormatPartitionDataHolder buildArgsForPartition(
      String sourceFormat,
      List<String> targetFormats,
      String hudiPartitionConfig,
      String xTablePartitionConfig,
      SyncMode syncMode) {
    return TableFormatPartitionDataHolder.builder()
        .sourceTableFormat(sourceFormat)
        .targetTableFormats(targetFormats)
        .hudiSourceConfig(Optional.ofNullable(hudiPartitionConfig))
        .xTablePartitionConfig(xTablePartitionConfig)
        .syncMode(syncMode)
        .build();
  }

  private static ConversionConfig getTableSyncConfig(
      String sourceTableFormat,
      SyncMode syncMode,
      String tableName,
      GenericTable table,
      List<String> targetTableFormats,
      String partitionConfig,
      Duration metadataRetention) {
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
                formatName ->
                    TargetTable.builder()
                        .name(tableName)
                        .formatName(formatName)
                        .basePath(table.getBasePath())
                        .metadataRetention(metadataRetention)
                        .build())
            .collect(Collectors.toList());

    return ConversionConfig.builder()
        .sourceTable(sourceTable)
        .targetTables(targetTables)
        .syncMode(syncMode)
        .build();
  }

  private static Stream<Arguments> provideArgsForSyncTesting() {
    List<String> partitionConfigs = Arrays.asList(null, "timestamp:MONTH:year=yyyy/month=MM");
    return partitionConfigs.stream()
        .flatMap(
            partitionConfig ->
                Stream.of(SyncMode.FULL, SyncMode.INCREMENTAL)
                    .map(
                        syncMode ->
                            Arguments.of(
                                buildArgsForPartition(
                                    PARQUET,
                                    Arrays.asList(ICEBERG, DELTA, HUDI),
                                    partitionConfig,
                                    partitionConfig,
                                    syncMode))));
  }

  private ConversionSourceProvider<?> getConversionSourceProvider(String sourceTableFormat) {
    if (sourceTableFormat.equalsIgnoreCase(PARQUET)) {
      ConversionSourceProvider<Long> parquetConversionSourceProvider =
          new ParquetConversionSourceProvider();
      parquetConversionSourceProvider.init(jsc.hadoopConfiguration());
      return parquetConversionSourceProvider;
    } else {
      throw new IllegalArgumentException("Unsupported source format: " + sourceTableFormat);
    }
  }

  @ParameterizedTest
  @MethodSource("provideArgsForSyncTesting")
  void testSync(TableFormatPartitionDataHolder tableFormatPartitionDataHolder) {
    String tableName = getTableName();
    String sourceTableFormat = tableFormatPartitionDataHolder.getSourceTableFormat();
    List<String> targetTableFormats = tableFormatPartitionDataHolder.getTargetTableFormats();
    String xTablePartitionConfig = tableFormatPartitionDataHolder.getXTablePartitionConfig();
    ConversionSourceProvider<?> conversionSourceProvider =
        getConversionSourceProvider(sourceTableFormat);

    List<Row> data =
        Arrays.asList(
            RowFactory.create(1, "Alice", true, 30.1, new Timestamp(System.currentTimeMillis())),
            RowFactory.create(
                2, "Bob", false, 24.6, new Timestamp(System.currentTimeMillis() + 1000)),
            RowFactory.create(
                3, "Charlie", true, 35.2, new Timestamp(System.currentTimeMillis() + 2000)),
            RowFactory.create(
                4, null, false, 29.5, new Timestamp(System.currentTimeMillis() + 3000)),
            RowFactory.create(
                5, "Eve", true, 22.2, new Timestamp(System.currentTimeMillis() + 4000)));

    schema =
        DataTypes.createStructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.IntegerType, false),
              // nullable, as Spark writes most columns; covers #958
              DataTypes.createStructField("name", DataTypes.StringType, true),
              DataTypes.createStructField("hasSiblings", DataTypes.BooleanType, false),
              DataTypes.createStructField("age", DataTypes.DoubleType, false),
              DataTypes.createStructField(
                  "timestamp",
                  DataTypes.TimestampType,
                  false,
                  new MetadataBuilder().putString("precision", "millis").build())
            });
    Dataset<Row> df = sparkSession.createDataFrame(data, schema);
    Path dataPath =
        tempDir.resolve(
            (xTablePartitionConfig == null ? "non_partitioned_data_" : "partitioned_data_")
                + tableFormatPartitionDataHolder.getSyncMode());

    writeData(df, dataPath.toString(), xTablePartitionConfig);
    boolean isPartitioned = xTablePartitionConfig != null;

    try (GenericTable table =
        GenericTable.getInstance(
            tableName, dataPath, sparkSession, jsc, sourceTableFormat, isPartitioned)) {
      ConversionConfig conversionConfig =
          getTableSyncConfig(
              sourceTableFormat,
              tableFormatPartitionDataHolder.getSyncMode(),
              tableName,
              table,
              targetTableFormats,
              xTablePartitionConfig,
              null);
      ConversionController conversionController =
          new ConversionController(jsc.hadoopConfiguration());
      conversionController.sync(conversionConfig, conversionSourceProvider);
      checkDatasetEquivalenceWithFilter(
          sourceTableFormat, table, targetTableFormats, isPartitioned);

      // update the current parquet file data with another attribute the sync again
      List<Row> dataToAppend =
          Collections.singletonList(
              RowFactory.create(
                  10,
                  "BobAppended",
                  false,
                  70.3,
                  new Timestamp(System.currentTimeMillis() + 1500)));

      Dataset<Row> dfAppend = sparkSession.createDataFrame(dataToAppend, schema);
      writeData(dfAppend, dataPath.toString(), xTablePartitionConfig);
      ConversionConfig conversionConfigAppended =
          getTableSyncConfig(
              sourceTableFormat,
              tableFormatPartitionDataHolder.getSyncMode(),
              tableName,
              table,
              targetTableFormats,
              xTablePartitionConfig,
              null);
      ConversionController conversionControllerAppended =
          new ConversionController(jsc.hadoopConfiguration());
      conversionControllerAppended.sync(conversionConfigAppended, conversionSourceProvider);
      checkDatasetEquivalenceWithFilter(
          sourceTableFormat, table, targetTableFormats, isPartitioned);
    }
  }

  private void writeData(Dataset<Row> df, String dataPath, String partitionConfig) {
    if (partitionConfig != null) {
      // extract partition columns from config
      String[] partitionCols =
          Arrays.stream(partitionConfig.split(":")[2].split("/"))
              .map(s -> s.split("=")[0])
              .toArray(String[]::new);
      // add partition columns to dataframe
      for (String partitionCol : partitionCols) {
        if (partitionCol.equals("year")) {
          df =
              df.withColumn(
                  "year", functions.year(functions.col("timestamp").cast(DataTypes.TimestampType)));
        } else if (partitionCol.equals("month")) {
          df =
              df.withColumn(
                  "month",
                  functions.date_format(
                      functions.col("timestamp").cast(DataTypes.TimestampType), "MM"));
        } else if (partitionCol.equals("day")) {
          df =
              df.withColumn(
                  "day",
                  functions.date_format(
                      functions.col("timestamp").cast(DataTypes.TimestampType), "dd"));
        } else {
          throw new IllegalArgumentException("Unsupported partition column: " + partitionCol);
        }
      }
      df.write().mode(SaveMode.Append).partitionBy(partitionCols).parquet(dataPath);
    } else {
      df.write().mode(SaveMode.Append).parquet(dataPath);
    }
  }

  private void checkDatasetEquivalenceWithFilter(
      String sourceFormat,
      GenericTable<?, ?> sourceTable,
      List<String> targetFormats,
      boolean isPartitioned) {
    checkDatasetEquivalence(
        sourceFormat,
        sourceTable,
        Collections.emptyMap(),
        targetFormats,
        Collections.emptyMap(),
        null,
        isPartitioned,
        schema);
  }

  private void checkDatasetEquivalence(
      String sourceFormat,
      GenericTable<?, ?> sourceTable,
      Map<String, String> sourceOptions,
      List<String> targetFormats,
      Map<String, Map<String, String>> targetOptions,
      Integer expectedCount,
      boolean isPartitioned,
      StructType schema) {
    Dataset<Row> sourceRows =
        sparkSession
            .read()
            .schema(schema)
            .options(sourceOptions)
            .option("recursiveFileLookup", "true")
            .option("pathGlobFilter", "*.parquet")
            .parquet(sourceTable.getDataPath())
            .orderBy("id"); // order by id to ensure deterministic order for comparison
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
                          .orderBy("id");
                    }));

    String[] selectColumnsArr = schema.fieldNames();
    List<String> dataset1Rows = sourceRows.selectExpr(selectColumnsArr).toJSON().collectAsList();

    Set<Map.Entry<String, Dataset<Row>>> entrySet = targetRowsByFormat.entrySet();

    for (Map.Entry<String, Dataset<Row>> entry : entrySet) {

      String format = entry.getKey();

      Dataset<Row> targetRows = entry.getValue();

      List<String> dataset2Rows = targetRows.selectExpr(selectColumnsArr).toJSON().collectAsList();

      assertEquals(
          dataset1Rows.size(),
          dataset2Rows.size(),
          String.format(
              "Datasets have different row counts when reading from Spark. Source: %s, Target: %s",
              sourceFormat, format));

      if (expectedCount != null) {
        assertEquals(expectedCount, dataset1Rows.size());
      } else {
        assertFalse(dataset1Rows.isEmpty());
      }
      if (isPartitioned) { // discard Hudi case because the partitioned col values won't be equal
        if (!format.equals("HUDI")) {
          assertEquals(
              dataset1Rows,
              dataset2Rows,
              String.format(
                  "Datasets are not equivalent when reading from Spark. Source: %s, Target: %s",
                  sourceFormat, format));
        }
      } else {
        assertEquals(
            dataset1Rows,
            dataset2Rows,
            String.format(
                "Datasets are not equivalent when reading from Spark. Source: %s, Target: %s",
                sourceFormat, format));
      }
    }
  }

  @Test
  void testSyncWithPathOnlyValuePartitions() {
    String tableName = getTableName();
    Path dataPath = tempDir.resolve("path_only_partitions");
    StructType schema =
        new StructType()
            .add("id", DataTypes.IntegerType, false)
            .add("region", DataTypes.StringType, true)
            .add("bucket", DataTypes.IntegerType, true);
    List<Row> expected = new ArrayList<>();
    List<String> targets = Arrays.asList(ICEBERG, DELTA, HUDI);
    try (GenericTable<?, ?> table =
        GenericTable.getInstance(tableName, dataPath, sparkSession, jsc, PARQUET, true)) {
      for (SyncMode mode : Arrays.asList(SyncMode.FULL, SyncMode.INCREMENTAL)) {
        List<Row> batch =
            mode == SyncMode.FULL
                ? Arrays.asList(RowFactory.create(1, "eu", 7), RowFactory.create(2, null, 8))
                : Arrays.asList(RowFactory.create(3, "us", null), RowFactory.create(4, "eu", 7));
        expected.addAll(batch);
        sparkSession
            .createDataFrame(batch, schema)
            .write()
            .partitionBy("region", "bucket")
            .mode(SaveMode.Append)
            .parquet(table.getDataPath());
        ConversionConfig config =
            getTableSyncConfig(
                PARQUET,
                mode,
                tableName,
                table,
                targets,
                "region:VALUE:STRING,bucket:VALUE:INT",
                null);
        Map<String, SyncResult> results =
            new ConversionController(jsc.hadoopConfiguration())
                .sync(config, getConversionSourceProvider(PARQUET));
        for (String target : targets) {
          SyncResult result = results.get(target);
          assertEquals(
              SyncStatusCode.SUCCESS,
              result.getTableFormatSyncStatus().getStatusCode(),
              target + ": " + result.getErrorMessage());
          assertEquals(mode, result.getMode(), target);
          DataFrameReader reader = sparkSession.read().format(target.toLowerCase());
          if (target.equals(HUDI)) {
            reader
                .option(HoodieMetadataConfig.ENABLE.key(), "true")
                .option("hoodie.datasource.read.extract.partition.values.from.path", "true");
          }
          Dataset<Row> actual = reader.load(table.getDataPath()).select("id", "region", "bucket");
          assertEquals(expected, actual.orderBy("id").collectAsList(), target);
          if (mode == SyncMode.INCREMENTAL) {
            assertEquals(
                Arrays.asList(expected.get(0), expected.get(3)),
                actual.filter("bucket = 7").orderBy("id").collectAsList(),
                target);
          }
        }
      }
    }
  }

  @Test
  void testSyncWithValuePartitions() {
    String tableName = getTableName();
    StructType valueSchema =
        DataTypes.createStructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.IntegerType, false),
              DataTypes.createStructField("region", DataTypes.StringType, false),
              DataTypes.createStructField("order_date", DataTypes.DateType, false)
            });
    Path dataPath = tempDir.resolve("value_partitioned_data");
    // Partition columns stay in the files, as when a Hive-style layout is written without Spark's
    // partitionBy.
    writeHiveStyle(
        Arrays.asList(
            RowFactory.create(1, "us-west", java.sql.Date.valueOf("2026-08-01")),
            RowFactory.create(2, "us-west", java.sql.Date.valueOf("2026-08-02")),
            RowFactory.create(3, "us-east", java.sql.Date.valueOf("2026-08-01"))),
        valueSchema,
        dataPath);
    List<String> targetFormats = Arrays.asList(ICEBERG, DELTA, HUDI);

    try (GenericTable table =
        GenericTable.getInstance(tableName, dataPath, sparkSession, jsc, PARQUET, true)) {
      syncValuePartitioned(tableName, table, valueSchema, targetFormats, SyncMode.FULL);
      writeHiveStyle(
          Collections.singletonList(
              RowFactory.create(4, "eu-central", java.sql.Date.valueOf("2026-08-03"))),
          valueSchema,
          dataPath);
      syncValuePartitioned(tableName, table, valueSchema, targetFormats, SyncMode.INCREMENTAL);

      assertEquals(
          "[identity(region), identity(order_date)]",
          new org.apache.iceberg.hadoop.HadoopTables(jsc.hadoopConfiguration())
              .load(table.getDataPath()).spec().fields().stream()
                  .map(field -> field.transform() + "(" + field.name() + ")")
                  .collect(Collectors.toList())
                  .toString());
      Row deltaDetail =
          sparkSession
              .sql(String.format("DESCRIBE DETAIL delta.`%s`", table.getDataPath()))
              .first();
      // The Delta target does not keep the partition column order, so compare as sets.
      assertEquals(
          new HashSet<>(Arrays.asList("region", "order_date")),
          new HashSet<>(deltaDetail.getList(deltaDetail.fieldIndex("partitionColumns"))));
    }
  }

  private void syncValuePartitioned(
      String tableName,
      GenericTable table,
      StructType valueSchema,
      List<String> targetFormats,
      SyncMode syncMode) {
    ConversionConfig conversionConfig =
        getTableSyncConfig(
            PARQUET,
            syncMode,
            tableName,
            table,
            targetFormats,
            "region:VALUE,order_date:VALUE",
            null);
    new ConversionController(jsc.hadoopConfiguration())
        .sync(conversionConfig, getConversionSourceProvider(PARQUET));
    checkDatasetEquivalence(
        PARQUET,
        table,
        Collections.emptyMap(),
        targetFormats,
        Collections.emptyMap(),
        null,
        true,
        valueSchema);
  }

  private void writeHiveStyle(List<Row> rows, StructType valueSchema, Path dataPath) {
    Dataset<Row> df = sparkSession.createDataFrame(rows, valueSchema);
    for (Row partition : df.select("region", "order_date").distinct().collectAsList()) {
      df.filter(
              functions
                  .col("region")
                  .equalTo(partition.get(0))
                  .and(functions.col("order_date").equalTo(partition.get(1))))
          .coalesce(1)
          .write()
          .mode(SaveMode.Append)
          .parquet(
              dataPath
                  .resolve("region=" + partition.get(0))
                  .resolve("order_date=" + partition.get(1))
                  .toString());
    }
  }

  @Test
  void testIncrementalSyncWithMultiplePartitions() throws IOException {

    Configuration conf = sparkSession.sparkContext().hadoopConfiguration();

    StructType schema =
        DataTypes.createStructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.IntegerType, false),
              DataTypes.createStructField("value", DataTypes.StringType, false),
              DataTypes.createStructField("year", DataTypes.IntegerType, false),
              DataTypes.createStructField("month", DataTypes.IntegerType, false)
            });
    List<Row> data =
        Arrays.asList(
            RowFactory.create(100, "A", 2026, 12),
            RowFactory.create(101, "AA", 2026, 12),
            RowFactory.create(102, "CB", 2027, 11),
            RowFactory.create(103, "BA", 2027, 11));

    Dataset<Row> dfInit = sparkSession.createDataFrame(data, schema);
    Path fixedPath = tempDir.resolve("fixed-parquet-data/parquet_table_test_2");

    Dataset<Row> df = dfInit.withColumn("full_date", expr("make_date(year, month, 1)"));
    String outputPath = fixedPath.toString();
    df.coalesce(1).write().partitionBy("year", "month").mode("overwrite").parquet(outputPath);

    // test find files to sync
    FileSystem fs = FileSystem.get(fixedPath.toUri(), conf);
    // set the modification time to the table file
    // update modificationTime for file to append
    // many partitions case
    List<String> newPartitions = Arrays.asList("year=2026/month=12", "year=2027/month=11");
    long targetModificationTime = System.currentTimeMillis() - 360000;
    long newModificationTime = System.currentTimeMillis() - 50000;
    long testTime = System.currentTimeMillis() - 90000; // between two prev times
    for (String partition : newPartitions) {
      org.apache.hadoop.fs.Path partitionPath =
          new org.apache.hadoop.fs.Path(outputPath, partition);
      if (fs.exists(partitionPath)) {
        updateModificationTimeRecursive(fs, partitionPath, targetModificationTime);
      }
    }
    // create new file to append using Spark
    List<Row> futureDataToSync =
        Arrays.asList(
            RowFactory.create(101, "A", 2026, 12),
            RowFactory.create(301, "D", 2027, 11),
            RowFactory.create(302, "DA", 2027, 11));
    Dataset<Row> dfToSyncInit = sparkSession.createDataFrame(futureDataToSync, schema);
    Dataset<Row> dfToSync = dfToSyncInit.withColumn("full_date", expr("make_date(year, month, 1)"));
    dfToSync.coalesce(1).write().partitionBy("year", "month").mode("append").parquet(outputPath);

    // conversionSource operations
    Properties sourceProperties = new Properties();
    String partitionConfig = "full_date:MONTH:year=yyyy/month=MM";
    sourceProperties.put(PARTITION_FIELD_SPEC_CONFIG, partitionConfig);

    SourceTable tableConfig =
        SourceTable.builder()
            .name("parquet_table_test_2")
            .basePath(fixedPath.toAbsolutePath().toString())
            .additionalProperties(sourceProperties)
            .formatName(TableFormat.PARQUET)
            .build();

    ParquetConversionSourceProvider conversionSourceProvider =
        new ParquetConversionSourceProvider();
    conversionSourceProvider.init(conf);
    ParquetConversionSource conversionSource =
        conversionSourceProvider.getConversionSourceInstance(tableConfig);
    Set<InternalDataFile> expectedAddedFiles = new HashSet<>();

    for (String partition : newPartitions) {
      org.apache.hadoop.fs.Path partitionPath =
          new org.apache.hadoop.fs.Path(outputPath, partition);

      RemoteIterator<LocatedFileStatus> it = fs.listFiles(partitionPath, true);
      while (it.hasNext()) {
        LocatedFileStatus fileStatus = it.next();

        if (fileStatus.getModificationTime() > testTime) {
          fs.setTimes(fileStatus.getPath(), newModificationTime, -1);
          FileStatus refreshedStatus = fs.getFileStatus(fileStatus.getPath());
          expectedAddedFiles.add(
              conversionSource.createInternalDataFileFromParquetFile(
                  refreshedStatus, conversionSource.getCurrentTable().getReadSchema()));
        } else {
          fs.setTimes(fileStatus.getPath(), targetModificationTime, -1);
        }
      }
      fs.setTimes(partitionPath, newModificationTime, -1);
    }
    InternalTable result = conversionSource.getTable(newModificationTime);
    assertEquals(
        Instant.ofEpochMilli(newModificationTime).toString(),
        result.getLatestCommitTime().toString());
    assertEquals("parquet_table_test_2", result.getName());
    assertEquals(TableFormat.PARQUET, result.getTableFormat());
    assertNotNull(result.getReadSchema());
    InternalSnapshot snapshot = conversionSource.getCurrentSnapshot();
    assertNotNull(snapshot);
    // record counts come from the parquet footers: 4 initial rows plus 3 appended rows
    assertEquals(
        data.size() + futureDataToSync.size(),
        snapshot.getPartitionedDataFiles().stream()
            .flatMap(group -> group.getDataFiles().stream())
            .mapToLong(InternalDataFile::getRecordCount)
            .sum());
    TableChange changes = conversionSource.getTableChangeForCommit(testTime);
    assertNotNull(changes);
    assertFalse(changes.getFilesDiff().dataFilesAdded().isEmpty(), "Should have found added files");
    assertEquals(expectedAddedFiles, changes.getFilesDiff().dataFilesAdded());
    assertEquals(
        futureDataToSync.size(),
        changes.getFilesDiff().dataFilesAdded().stream()
            .mapToLong(InternalDataFile::getRecordCount)
            .sum());
    // The committed source identifier must be the most-recent modification time from the same
    // listing used to compute filesAdded, otherwise a file could be marked synced without being
    // included in the changes.
    assertEquals(String.valueOf(newModificationTime), changes.getSourceIdentifier());
    Instant instantBeforeFirstSnapshot =
        Instant.ofEpochMilli(snapshot.getTable().getLatestCommitTime().toEpochMilli());
    assertEquals(instantBeforeFirstSnapshot.toEpochMilli(), newModificationTime);
    assertTrue(conversionSource.isIncrementalSyncSafeFrom(Instant.ofEpochMilli(testTime)));
  }

  @Test
  void testGetCommitsBacklog_rejectsDifferentTargetSyncInstants() {
    ParquetConversionSource source =
        ParquetConversionSource.builder().hadoopConf(new Configuration()).build();
    InstantsForIncrementalSync syncInstants =
        InstantsForIncrementalSync.builder()
            .lastSyncInstant(Instant.ofEpochMilli(1000L))
            .targetSyncInstants(
                Arrays.asList(
                    TargetSyncInstant.builder()
                        .tableFormat(ICEBERG)
                        .lastSyncInstant(Instant.ofEpochMilli(1000L))
                        .build(),
                    TargetSyncInstant.builder()
                        .tableFormat(DELTA)
                        .lastSyncInstant(Instant.ofEpochMilli(2000L))
                        .build()))
            .build();

    NotSupportedException exception =
        assertThrows(NotSupportedException.class, () -> source.getCommitsBacklog(syncInstants));
    assertTrue(exception.getMessage().contains("target formats synced to different instants"));
    assertTrue(exception.getMessage().contains("ICEBERG=1970-01-01T00:00:01Z"));
    assertTrue(exception.getMessage().contains("DELTA=1970-01-01T00:00:02Z"));
  }

  private void updateModificationTimeRecursive(
      FileSystem fs, org.apache.hadoop.fs.Path path, long time) throws IOException {
    RemoteIterator<LocatedFileStatus> it = fs.listFiles(path, true);
    while (it.hasNext()) {
      LocatedFileStatus status = it.next();
      if (status.getPath().getName().endsWith(".parquet")) {
        fs.setTimes(status.getPath(), time, -1);
      }
    }
  }

  @Builder
  @Value
  private static class TableFormatPartitionDataHolder {
    String sourceTableFormat;
    List<String> targetTableFormats;
    String xTablePartitionConfig;
    Optional<String> hudiSourceConfig;
    String filter;
    SyncMode syncMode;
  }
}
