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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.PrimitiveIterator;
import java.util.UUID;
import java.util.stream.LongStream;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import org.apache.spark.sql.delta.DeltaLog;
import org.apache.spark.sql.delta.actions.AddFile;
import org.apache.spark.sql.delta.actions.DeletionVectorDescriptor;
import org.apache.spark.sql.delta.actions.RemoveFile;
import org.apache.spark.sql.delta.deletionvectors.RoaringBitmapArray;
import org.apache.spark.sql.delta.deletionvectors.RoaringBitmapArrayFormat;

import scala.Option;

import org.apache.xtable.exception.NotSupportedException;
import org.apache.xtable.model.schema.InternalPartitionField;
import org.apache.xtable.model.stat.PartitionValue;
import org.apache.xtable.model.stat.Range;
import org.apache.xtable.model.storage.FileFormat;
import org.apache.xtable.model.storage.InternalDataFile;
import org.apache.xtable.model.storage.InternalDeletionVector;

class TestDeltaActionsConverter {

  private final String basePath = "https://container.blob.core.windows.net/tablepath/";
  private final String dataFilePath = "data_file";
  private final int size = 372;
  private final long time = 376;
  private final boolean dataChange = true;
  private final String stats = "";
  private final int cardinality = 42;
  private final int offset = 634;
  private final long[] ordinals = {45, 78, 98};
  private final List<InternalPartitionField> partitionFields =
      Collections.singletonList(Mockito.mock(InternalPartitionField.class));
  private final List<PartitionValue> partitionValues =
      Collections.singletonList(
          PartitionValue.builder()
              .partitionField(partitionFields.get(0))
              .range(Range.scalar("2026"))
              .build());
  private final scala.collection.immutable.Map<String, String> deltaPartitionValues =
      new scala.collection.immutable.Map.Map1<>("year", "2026");

  @Test
  void extractMissingDeletionVector() {
    DeltaActionsConverter actionsConverter = DeltaActionsConverter.getInstance();
    AddFile addFileAction = addFile(basePath + "file_path", null);
    assertNull(
        actionsConverter.extractDeletionVector(
            addFileAction, mockDeltaLog(), partitionFields, mockPartitionExtractor()));
  }

  @Test
  void extractDeletionVectorInFileAbsolutePath() {
    String deleteFilePath = "https://container.blob.core.windows.net/tablepath/delete_file";
    DeletionVectorDescriptor deletionVector =
        DeletionVectorDescriptor.onDiskWithAbsolutePath(
            deleteFilePath, size, cardinality, Option.apply(offset), Option.empty());

    assertOnDiskDeletionVectorExtracted(deletionVector, deleteFilePath);
  }

  @Test
  void extractDeletionVectorInFileRelativePath() {
    UUID deleteFileId = UUID.randomUUID();
    String deleteFilePath = basePath + "deletion_vector_" + deleteFileId + ".bin";
    DeletionVectorDescriptor deletionVector =
        DeletionVectorDescriptor.onDiskWithRelativePath(
            deleteFileId, "", size, cardinality, Option.apply(offset), Option.empty());

    assertOnDiskDeletionVectorExtracted(deletionVector, deleteFilePath);
  }

  @Test
  void extractInlineDeletionVector() {
    RoaringBitmapArray rbm = new RoaringBitmapArray();
    Arrays.stream(ordinals).forEach(rbm::add);
    byte[] bytes = rbm.serializeAsByteArray(RoaringBitmapArrayFormat.Portable());
    DeletionVectorDescriptor deletionVector =
        DeletionVectorDescriptor.inlineInLog(bytes, ordinals.length);

    InternalDeletionVector internalDeletionVector =
        extract(addFile(dataFilePath, deletionVector), mockDeltaLog());
    assertDeletionVector(
        internalDeletionVector,
        deletionVector,
        basePath + dataFilePath + "#inline-dv",
        bytes.length,
        ordinals.length);
    assertArrayEquals(ordinals, toArray(internalDeletionVector.ordinalsIterator()));
  }

  @Test
  void extractDeletionVectorOfRemoveFile() {
    UUID deleteFileId = UUID.randomUUID();
    String deleteFilePath = basePath + "deletion_vector_" + deleteFileId + ".bin";
    DeletionVectorDescriptor deletionVector =
        DeletionVectorDescriptor.onDiskWithRelativePath(
            deleteFileId, "", size, cardinality, Option.apply(offset), Option.empty());
    DeltaLog deltaLog = mockDeltaLog();
    DeltaActionsConverter actionsConverter = DeltaActionsConverter.getInstance();

    InternalDeletionVector internalDeletionVector =
        actionsConverter.extractDeletionVector(
            removeFile(deletionVector), deltaLog, partitionFields, mockPartitionExtractor());
    assertDeletionVector(internalDeletionVector, deletionVector, deleteFilePath, size, cardinality);
    verify(deltaLog, never()).newDeltaHadoopConf();

    assertNull(
        actionsConverter.extractDeletionVector(
            removeFile(null), deltaLog, partitionFields, mockPartitionExtractor()));
  }

  @Test
  void dataFilePathMatchesDataFileInTablePathWithSpace() {
    Path tablePath = new Path("file:/warehouse/my table");
    DeltaLog deltaLog = mockDeltaLog();
    when(deltaLog.dataPath()).thenReturn(tablePath);
    AddFile addFile =
        addFile(
            "city=New%20York/data_file",
            DeletionVectorDescriptor.onDiskWithRelativePath(
                UUID.randomUUID(), "", size, cardinality, Option.apply(offset), Option.empty()));

    InternalDataFile dataFile =
        DeltaActionsConverter.getInstance()
            .convertAddActionToInternalDataFile(
                addFile,
                tablePath.toString(),
                FileFormat.APACHE_PARQUET,
                partitionFields,
                Collections.emptyList(),
                false,
                mockPartitionExtractor(),
                DeltaStatsExtractor.getInstance());
    assertEquals("file:/warehouse/my table/city=New York/data_file", dataFile.getPhysicalPath());
    assertEquals(dataFile.getPhysicalPath(), extract(addFile, deltaLog).getDataFilePath());
  }

  @Test
  void unsupportedStorageTypeFailsOnExtraction() {
    DeletionVectorDescriptor deletionVector =
        new DeletionVectorDescriptor(
            "x", "unknown", Option.empty(), size, cardinality, Option.empty());
    assertThrows(
        NotSupportedException.class,
        () -> extract(addFile(dataFilePath, deletionVector), mockDeltaLog()));
  }

  private void assertOnDiskDeletionVectorExtracted(
      DeletionVectorDescriptor deletionVector, String expectedDeleteFilePath) {
    DeltaLog deltaLog = mockDeltaLog();
    InternalDeletionVector internalDeletionVector =
        extract(addFile(dataFilePath, deletionVector), deltaLog);
    assertDeletionVector(
        internalDeletionVector, deletionVector, expectedDeleteFilePath, size, cardinality);
    // the deletion vector file is not opened, and no configuration is created to open it, until
    // the ordinals are requested
    verify(deltaLog, never()).newDeltaHadoopConf();
  }

  private InternalDeletionVector extract(AddFile addFile, DeltaLog deltaLog) {
    return DeltaActionsConverter.getInstance()
        .extractDeletionVector(addFile, deltaLog, partitionFields, mockPartitionExtractor());
  }

  private AddFile addFile(String path, DeletionVectorDescriptor deletionVector) {
    return new AddFile(
        path, deltaPartitionValues, size, time, dataChange, stats, null, deletionVector);
  }

  private RemoveFile removeFile(DeletionVectorDescriptor deletionVector) {
    return new RemoveFile(
        dataFilePath,
        Option.apply(time),
        dataChange,
        Option.apply(true),
        deltaPartitionValues,
        Option.apply(size),
        null,
        deletionVector);
  }

  private DeltaLog mockDeltaLog() {
    DeltaLog deltaLog = Mockito.mock(DeltaLog.class);
    when(deltaLog.dataPath()).thenReturn(new Path(basePath));
    when(deltaLog.newDeltaHadoopConf()).thenReturn(new Configuration());
    return deltaLog;
  }

  private DeltaPartitionExtractor mockPartitionExtractor() {
    DeltaPartitionExtractor partitionExtractor = Mockito.mock(DeltaPartitionExtractor.class);
    when(partitionExtractor.partitionValueExtraction(deltaPartitionValues, partitionFields))
        .thenReturn(partitionValues);
    return partitionExtractor;
  }

  private void assertDeletionVector(
      InternalDeletionVector internalDeletionVector,
      DeletionVectorDescriptor deletionVector,
      String expectedPhysicalPath,
      long expectedSizeInBytes,
      long expectedCardinality) {
    assertNotNull(internalDeletionVector);
    assertEquals(basePath + dataFilePath, internalDeletionVector.getDataFilePath());
    assertEquals(expectedPhysicalPath, internalDeletionVector.getPhysicalPath());
    assertEquals(expectedCardinality, internalDeletionVector.getRecordCount());
    assertEquals(expectedSizeInBytes, internalDeletionVector.getFileSizeBytes());
    assertEquals(partitionValues, internalDeletionVector.getPartitionValues());
    assertEquals(deletionVector.uniqueId(), internalDeletionVector.getSourceIdentifier());
  }

  private static long[] toArray(PrimitiveIterator.OfLong iterator) {
    LongStream.Builder builder = LongStream.builder();
    iterator.forEachRemaining((long ordinal) -> builder.add(ordinal));
    return builder.build().toArray();
  }
}
