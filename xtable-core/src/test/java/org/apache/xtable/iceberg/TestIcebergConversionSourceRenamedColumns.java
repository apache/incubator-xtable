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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.stream.Collectors;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;

import org.apache.xtable.conversion.SourceTable;
import org.apache.xtable.exception.NotSupportedException;
import org.apache.xtable.model.InternalSnapshot;
import org.apache.xtable.model.storage.PartitionFileGroup;
import org.apache.xtable.model.storage.TableFormat;

/**
 * Conversion targets read columns by name, so the Iceberg source must fail instead of emitting data
 * files that store a column under a name the table no longer uses for it.
 */
class TestIcebergConversionSourceRenamedColumns {
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "name", Types.StringType.get()));

  @TempDir private Path tempDir;
  private Configuration hadoopConf;

  @BeforeEach
  void setUp() {
    hadoopConf = new Configuration();
    hadoopConf.set("fs.defaultFS", "file:///");
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3})
  void snapshotSyncFailsOnDataFileWrittenBeforeRename(int formatVersion) throws IOException {
    Table table = createTable(formatVersion);
    DataFile oldFile = writeDataFile(table);
    append(table, oldFile);
    table.updateSchema().renameColumn("name", "full_name").commit();
    Snapshot snapshot = append(table, writeDataFile(table));

    NotSupportedException exception =
        assertThrows(
            NotSupportedException.class, () -> getConversionSource(table).getCurrentSnapshot());

    String message = exception.getMessage();
    assertTrue(message.contains("snapshot " + snapshot.snapshotId()), message);
    assertTrue(
        message.contains(
            oldFile.location() + " stores column name, which was renamed to full_name"),
        message);
    assertTrue(
        message.contains(IcebergConversionSourceConfig.ALLOW_RENAMED_COLUMNS + "=true"), message);
    assertEquals(2, countDataFiles(getLenientConversionSource(table).getCurrentSnapshot()));
  }

  @Test
  void snapshotSyncFailsOnDataFileWrittenBeforeColumnWasAddedAgain() throws IOException {
    Table table = createTable(2);
    DataFile oldFile = writeDataFile(table);
    append(table, oldFile);
    table.updateSchema().deleteColumn("name").commit();
    table.updateSchema().addColumn("name", Types.StringType.get()).commit();
    append(table, writeDataFile(table));

    NotSupportedException exception =
        assertThrows(
            NotSupportedException.class, () -> getConversionSource(table).getCurrentSnapshot());

    assertTrue(
        exception
            .getMessage()
            .contains(oldFile.location() + " stores column name, which was dropped"),
        exception.getMessage());
  }

  @Test
  void snapshotSyncSucceedsOnceDataFilesUseTheCurrentNames() throws IOException {
    Table table = createTable(2);
    DataFile oldFile = writeDataFile(table);
    append(table, oldFile);
    // No commit uses the new name yet, so the snapshot still has the old one.
    table.updateSchema().renameColumn("name", "full_name").commit();
    assertEquals(1, countDataFiles(getConversionSource(table).getCurrentSnapshot()));

    table
        .newRewrite()
        .rewriteFiles(Collections.singleton(oldFile), Collections.singleton(writeDataFile(table)))
        .commit();
    assertEquals(1, countDataFiles(getConversionSource(table).getCurrentSnapshot()));
  }

  @Test
  void dataFilesAreNotReadWhenNoColumnWasRenamed() {
    Table table = createTable(2);
    table.updateProperties().set(TableProperties.DEFAULT_NAME_MAPPING, "not json").commit();
    DataFile missingFile =
        DataFiles.builder(table.spec())
            .withPath(table.location() + "/data/missing.parquet")
            .withFileSizeInBytes(1)
            .withRecordCount(1)
            .build();
    append(table, missingFile);
    table.updateSchema().addColumn("age", Types.IntegerType.get()).commit();
    table.updateSchema().deleteColumn("name").commit();
    append(table, missingFile);

    assertEquals(2, countDataFiles(getConversionSource(table).getCurrentSnapshot()));
  }

  @Test
  void incrementalSyncIsNotSafeAcrossRename() throws IOException {
    Table table = createTable(2);
    Instant beforeRename = appendAndGetInstant(table);
    table.updateSchema().renameColumn("name", "full_name").commit();
    assertTrue(getConversionSource(table).isIncrementalSyncSafeFrom(beforeRename));

    Instant afterRename = appendAndGetInstant(table);
    appendAndGetInstant(table);

    assertFalse(getConversionSource(table).isIncrementalSyncSafeFrom(beforeRename));
    assertTrue(getConversionSource(table).isIncrementalSyncSafeFrom(afterRename));
    assertTrue(getLenientConversionSource(table).isIncrementalSyncSafeFrom(beforeRename));
  }

  @Test
  void incrementalSyncIsNotSafeWhenColumnIsAddedAgain() throws IOException {
    Table table = createTable(2);
    Instant withColumn = appendAndGetInstant(table);
    table.updateSchema().deleteColumn("name").commit();
    Instant withoutColumn = appendAndGetInstant(table);
    assertTrue(getConversionSource(table).isIncrementalSyncSafeFrom(withColumn));

    table.updateSchema().addColumn("name", Types.StringType.get()).commit();
    appendAndGetInstant(table);

    // The schema at this instant has no such column, but older data files in the target do.
    assertFalse(getConversionSource(table).isIncrementalSyncSafeFrom(withoutColumn));
  }

  @Test
  void snapshotSyncChecksEveryDataFileOfOneCommit() throws IOException {
    Table table = createTable(2);
    DataFile oldFile = writeDataFile(table);
    table.updateSchema().renameColumn("name", "full_name").commit();
    table.newAppend().appendFile(writeDataFile(table)).appendFile(oldFile).commit();

    NotSupportedException exception =
        assertThrows(
            NotSupportedException.class, () -> getConversionSource(table).getCurrentSnapshot());

    assertTrue(exception.getMessage().contains(oldFile.location()), exception.getMessage());
  }

  @Test
  void incrementalSyncIsNotSafeWhenLaterDataFileUsesOldName() throws IOException {
    Table table = createTable(2);
    DataFile lateFile = writeDataFile(table);
    table.updateSchema().renameColumn("name", "full_name").commit();
    Instant afterRename = appendAndGetInstant(table);
    appendAndGetInstant(table);
    assertTrue(getConversionSource(table).isIncrementalSyncSafeFrom(afterRename));

    append(table, lateFile);

    assertFalse(getConversionSource(table).isIncrementalSyncSafeFrom(afterRename));
    assertTrue(getLenientConversionSource(table).isIncrementalSyncSafeFrom(afterRename));
  }

  private Table createTable(int formatVersion) {
    return new HadoopTables(hadoopConf)
        .create(
            SCHEMA,
            PartitionSpec.unpartitioned(),
            Collections.singletonMap(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion)),
            tempDir.resolve("table").toString());
  }

  private static Snapshot append(Table table, DataFile dataFile) {
    table.newAppend().appendFile(dataFile).commit();
    return table.currentSnapshot();
  }

  /**
   * Waits until the clock has moved past the new snapshot, so that the next commit gets a later
   * timestamp and the returned instant separates the two.
   */
  private static Instant appendAndGetInstant(Table table) throws IOException {
    long timestampMillis = append(table, writeDataFile(table)).timestampMillis();
    while (System.currentTimeMillis() <= timestampMillis) {
      Thread.yield();
    }
    return Instant.ofEpochMilli(timestampMillis);
  }

  private IcebergConversionSource getConversionSource(Table table) {
    return getConversionSource(table, new Properties());
  }

  private IcebergConversionSource getLenientConversionSource(Table table) {
    Properties properties = new Properties();
    properties.setProperty(IcebergConversionSourceConfig.ALLOW_RENAMED_COLUMNS, "true");
    return getConversionSource(table, properties);
  }

  private IcebergConversionSource getConversionSource(Table table, Properties properties) {
    SourceTable sourceTable =
        SourceTable.builder()
            .name(table.name())
            .basePath(table.location())
            .formatName(TableFormat.ICEBERG)
            .additionalProperties(properties)
            .build();
    return IcebergConversionSource.builder()
        .hadoopConf(hadoopConf)
        .sourceTableConfig(sourceTable)
        .build();
  }

  /** Writes one record with the current schema of the table. */
  private static DataFile writeDataFile(Table table) throws IOException {
    String path = table.locationProvider().newDataLocation(UUID.randomUUID() + ".parquet");
    DataWriter<GenericRecord> writer =
        Parquet.writeData(table.io().newOutputFile(path))
            .schema(table.schema())
            .createWriterFunc(GenericParquetWriter::create)
            .overwrite()
            .withSpec(table.spec())
            .build();
    try {
      GenericRecord record = GenericRecord.create(table.schema());
      record.setField("id", 1L);
      writer.write(record);
    } finally {
      writer.close();
    }
    return writer.toDataFile();
  }

  private static int countDataFiles(InternalSnapshot snapshot) {
    List<?> dataFiles =
        snapshot.getPartitionedDataFiles().stream()
            .map(PartitionFileGroup::getDataFiles)
            .flatMap(List::stream)
            .collect(Collectors.toList());
    return dataFiles.size();
  }
}
