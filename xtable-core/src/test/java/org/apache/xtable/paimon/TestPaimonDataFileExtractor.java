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
 
package org.apache.xtable.paimon;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import org.apache.xtable.TestPaimonTable;
import org.apache.xtable.exception.NotSupportedException;
import org.apache.xtable.model.schema.InternalSchema;
import org.apache.xtable.model.storage.FileFormat;
import org.apache.xtable.model.storage.InternalDataFile;
import org.apache.xtable.model.storage.InternalFilesDiff;

public class TestPaimonDataFileExtractor {
  private static final PaimonDataFileExtractor extractor = PaimonDataFileExtractor.getInstance();
  private static final PaimonSchemaExtractor schemaExtractor = PaimonSchemaExtractor.getInstance();

  @TempDir private Path tempDir;
  private TestPaimonTable testTable;
  private FileStoreTable paimonTable;

  @Test
  void testToInternalDataFilesWithUnpartitionedTable() {
    createUnpartitionedTable();
    InternalSchema schema = schemaExtractor.toInternalSchema(testTable.getPaimonTable().schema());
    assertEquals(1, schema.getRecordKeyFields().size());

    // Insert some data to create files
    testTable.insertRows(5);

    List<InternalDataFile> result =
        extractor.toInternalDataFiles(
            paimonTable, paimonTable.snapshotManager().latestSnapshot(), schema);

    assertNotNull(result);
    assertFalse(result.isEmpty());

    InternalDataFile dataFile = result.get(0);
    assertNotNull(dataFile.getPhysicalPath());
    assertTrue(dataFile.getPhysicalPath().contains("bucket-"));
    assertTrue(dataFile.getFileSizeBytes() > 0);
    assertEquals(5, dataFile.getRecordCount());
    assertEquals(0, dataFile.getPartitionValues().size());
    // check all fields have stats, and stats values (min->max range) are not null
    assertEquals(
        schema.getFields().size(),
        dataFile.getColumnStats().stream()
            .filter(stat -> stat.getRange() != null)
            .collect(Collectors.toList())
            .size());
  }

  @Test
  void testToInternalDataFilesWithPartitionedTable() {
    createPartitionedTable();
    InternalSchema schema = schemaExtractor.toInternalSchema(testTable.getPaimonTable().schema());

    // Insert some data to create files
    testTable.insertRows(5);

    List<InternalDataFile> result =
        extractor.toInternalDataFiles(
            paimonTable, paimonTable.snapshotManager().latestSnapshot(), schema);

    assertNotNull(result);
    assertFalse(result.isEmpty());

    InternalDataFile dataFile = result.get(0);
    assertNotNull(dataFile.getPhysicalPath());
    assertTrue(dataFile.getPhysicalPath().contains("bucket-"));
    assertTrue(dataFile.getFileSizeBytes() > 0);
    assertEquals(5, dataFile.getRecordCount());
    assertNotNull(dataFile.getPartitionValues());
    // check all fields have stats, and stats values (min->max range) are not null
    assertEquals(
        schema.getFields().size(),
        dataFile.getColumnStats().stream()
            .filter(stat -> stat.getRange() != null)
            .collect(Collectors.toList())
            .size());
  }

  @Test
  void testToInternalDataFilesWithTableWithPrimaryKeys() {
    createTableWithPrimaryKeys();
    InternalSchema schema = schemaExtractor.toInternalSchema(testTable.getPaimonTable().schema());

    // Insert some data to create files
    testTable.insertRows(5);

    // Get the latest snapshot
    List<InternalDataFile> result =
        extractor.toInternalDataFiles(
            paimonTable, paimonTable.snapshotManager().latestSnapshot(), schema);

    assertNotNull(result);
    assertFalse(result.isEmpty());

    InternalDataFile dataFile = result.get(0);
    assertNotNull(dataFile.getPhysicalPath());
    assertTrue(dataFile.getFileSizeBytes() > 0);
    assertEquals(5, dataFile.getRecordCount());
    // check all fields have stats, and stats values (min->max range) are not null
    assertEquals(
        schema.getFields().size(),
        dataFile.getColumnStats().stream()
            .filter(stat -> stat.getRange() != null)
            .collect(Collectors.toList())
            .size());
  }

  @Test
  void testPhysicalPathFormat() {
    createUnpartitionedTable();
    InternalSchema schema = schemaExtractor.toInternalSchema(testTable.getPaimonTable().schema());

    // Insert data
    testTable.insertRows(2);

    List<InternalDataFile> result =
        extractor.toInternalDataFiles(
            paimonTable, paimonTable.snapshotManager().latestSnapshot(), schema);

    assertFalse(result.isEmpty());

    for (InternalDataFile dataFile : result) {
      String path = dataFile.getPhysicalPath();
      assertTrue(path.contains("bucket-"));
      assertTrue(path.endsWith(".orc") || path.endsWith(".parquet"));
      // the bucket directory is the partition subdirectory
      String parentPath = path.substring(0, path.lastIndexOf('/'));
      String bucketDirectory = parentPath.substring(parentPath.lastIndexOf('/') + 1);
      assertEquals(Optional.of(bucketDirectory), dataFile.getPartitionSubdirectory());
    }
  }

  @Test
  void testExtractFilesDiffWithNewFiles() {
    createUnpartitionedTable();
    InternalSchema schema = schemaExtractor.toInternalSchema(testTable.getPaimonTable().schema());

    // Insert initial data
    testTable.insertRows(5);
    Snapshot firstSnapshot = paimonTable.snapshotManager().latestSnapshot();
    assertNotNull(firstSnapshot);

    // Insert more data to create a second snapshot
    testTable.insertRows(3);
    Snapshot secondSnapshot = paimonTable.snapshotManager().latestSnapshot();
    assertNotNull(secondSnapshot);

    InternalFilesDiff filesDiff = extractor.extractFilesDiff(paimonTable, secondSnapshot, schema);

    // Verify we have replaced the single file on this setup
    assertNotNull(filesDiff);
    assertNotNull(filesDiff.getFilesAdded());
    assertEquals(1, filesDiff.getFilesAdded().size());
    // Note: Even for inserts, Paimon tables with primary keys (which all test tables have)
    // may have removed files due to compaction. The compaction merges files, so old files are
    // removed
    // and new compacted files are added. This is expected behavior.
    assertNotNull(filesDiff.getFilesRemoved());
    assertEquals(1, filesDiff.getFilesRemoved().size());
  }

  @Test
  void testExtractFilesDiffWithPartitionedTable() {
    createPartitionedTable();
    InternalSchema schema = schemaExtractor.toInternalSchema(testTable.getPaimonTable().schema());

    // Insert initial data
    testTable.insertRows(5);
    Snapshot firstSnapshot = paimonTable.snapshotManager().latestSnapshot();
    assertNotNull(firstSnapshot);

    // Insert more data
    testTable.insertRows(3);
    Snapshot secondSnapshot = paimonTable.snapshotManager().latestSnapshot();
    assertNotNull(secondSnapshot);

    InternalFilesDiff filesDiff = extractor.extractFilesDiff(paimonTable, secondSnapshot, schema);

    // Verify we have added files with partition values
    assertNotNull(filesDiff);
    assertTrue(filesDiff.getFilesAdded().size() > 0);

    for (InternalDataFile file : filesDiff.dataFilesAdded()) {
      assertNotNull(file.getPartitionValues());
      assertTrue(file.getPartitionSubdirectory().orElse("").startsWith("bucket-"));
    }
  }

  @Test
  void testExtractFilesDiffWithTableWithPrimaryKeys() {
    createTableWithPrimaryKeys();
    InternalSchema schema = schemaExtractor.toInternalSchema(testTable.getPaimonTable().schema());

    // Insert initial data
    testTable.insertRows(5);
    Snapshot firstSnapshot = paimonTable.snapshotManager().latestSnapshot();
    assertNotNull(firstSnapshot);

    // Insert more data to create compaction
    testTable.insertRows(3);
    Snapshot secondSnapshot = paimonTable.snapshotManager().latestSnapshot();
    assertNotNull(secondSnapshot);

    InternalFilesDiff filesDiff = extractor.extractFilesDiff(paimonTable, secondSnapshot, schema);

    // Verify the diff is returned (size may vary based on compaction)
    assertNotNull(filesDiff);
    assertNotNull(filesDiff.getFilesAdded());
    assertNotNull(filesDiff.getFilesRemoved());
  }

  @ParameterizedTest
  @CsvSource({"parquet,APACHE_PARQUET", "orc,APACHE_ORC", "avro,APACHE_AVRO"})
  void testFileFormat(String paimonFileFormat, FileFormat expectedFileFormat) {
    Schema paimonSchema =
        Schema.newBuilder()
            .column("id", DataTypes.INT())
            .column("name", DataTypes.STRING())
            .option("bucket", "1")
            .option("bucket-key", "id")
            .option("file.format", paimonFileFormat)
            .build();
    FileStoreTable table =
        ((TestPaimonTable)
                TestPaimonTable.createTable(
                    "test_table", null, tempDir, new Configuration(), false, paimonSchema))
            .getPaimonTable();
    InternalSchema schema = schemaExtractor.toInternalSchema(table.schema());

    TestPaimonTable.writeRows(
        table, Collections.singletonList(GenericRow.of(1, BinaryString.fromString("a"))));
    Snapshot snapshot = table.snapshotManager().latestSnapshot();

    // both the snapshot sync and the incremental sync report the format of the file
    List<InternalDataFile> dataFiles = extractor.toInternalDataFiles(table, snapshot, schema);
    assertEquals(1, dataFiles.size());
    assertTrue(dataFiles.get(0).getPhysicalPath().endsWith("." + paimonFileFormat));
    assertEquals(expectedFileFormat, dataFiles.get(0).getFileFormat());
    Set<InternalDataFile> addedFiles =
        extractor
            .extractFilesDiff(table, table.snapshotManager().earliestSnapshot(), schema)
            .dataFilesAdded();
    assertEquals(1, addedFiles.size());
    addedFiles.forEach(file -> assertEquals(expectedFileFormat, file.getFileFormat()));
  }

  @Test
  void testUnsupportedFileFormat() {
    assertThrows(NotSupportedException.class, () -> PaimonDataFileExtractor.toFileFormat("csv"));
  }

  @Test
  void testExtractFilesDiffForFirstSnapshot() {
    createUnpartitionedTable();
    InternalSchema schema = schemaExtractor.toInternalSchema(testTable.getPaimonTable().schema());

    // Insert data to create first snapshot
    testTable.insertRows(5);
    Snapshot firstSnapshot = paimonTable.snapshotManager().latestSnapshot();
    assertNotNull(firstSnapshot);

    InternalFilesDiff filesDiff = extractor.extractFilesDiff(paimonTable, firstSnapshot, schema);

    // First snapshot should only have added files
    assertNotNull(filesDiff);
    assertTrue(filesDiff.getFilesAdded().size() > 0);
    assertEquals(0, filesDiff.getFilesRemoved().size());
  }

  private void createUnpartitionedTable() {
    testTable =
        (TestPaimonTable)
            TestPaimonTable.createTable("test_table", null, tempDir, new Configuration(), false);
    paimonTable = testTable.getPaimonTable();
  }

  private void createPartitionedTable() {
    testTable =
        (TestPaimonTable)
            TestPaimonTable.createTable("test_table", "level", tempDir, new Configuration(), false);
    paimonTable = testTable.getPaimonTable();
  }

  private void createTableWithPrimaryKeys() {
    testTable =
        (TestPaimonTable)
            TestPaimonTable.createTable("test_table", null, tempDir, new Configuration(), false);
    paimonTable = testTable.getPaimonTable();
  }
}
