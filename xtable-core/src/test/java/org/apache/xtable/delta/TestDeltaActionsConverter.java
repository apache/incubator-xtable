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
import java.util.PrimitiveIterator;
import java.util.UUID;
import java.util.stream.LongStream;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import org.apache.spark.sql.delta.DeltaLog;
import org.apache.spark.sql.delta.Snapshot;
import org.apache.spark.sql.delta.actions.AddFile;
import org.apache.spark.sql.delta.actions.DeletionVectorDescriptor;
import org.apache.spark.sql.delta.deletionvectors.RoaringBitmapArray;
import org.apache.spark.sql.delta.deletionvectors.RoaringBitmapArrayFormat;

import scala.Option;

import org.apache.xtable.exception.NotSupportedException;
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

  @Test
  void extractMissingDeletionVector() {
    DeltaActionsConverter actionsConverter = DeltaActionsConverter.getInstance();
    Snapshot snapshot = Mockito.mock(Snapshot.class);

    AddFile addFileAction = addFile(basePath + "file_path", null);
    assertNull(actionsConverter.extractDeletionVector(snapshot, addFileAction));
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
    DeltaActionsConverter actionsConverter = DeltaActionsConverter.getInstance();
    RoaringBitmapArray rbm = new RoaringBitmapArray();
    Arrays.stream(ordinals).forEach(rbm::add);
    byte[] bytes = rbm.serializeAsByteArray(RoaringBitmapArrayFormat.Portable());
    DeletionVectorDescriptor deletionVector =
        DeletionVectorDescriptor.inlineInLog(bytes, ordinals.length);

    InternalDeletionVector internalDeletionVector =
        actionsConverter.extractDeletionVector(
            mockSnapshot(), addFile(dataFilePath, deletionVector));
    assertDeletionVector(internalDeletionVector, "", bytes.length, ordinals.length);
    assertArrayEquals(ordinals, toArray(internalDeletionVector.ordinalsIterator()));
  }

  @Test
  void unsupportedStorageTypeFailsOnExtraction() {
    DeletionVectorDescriptor deletionVector =
        new DeletionVectorDescriptor(
            "x", "unknown", Option.empty(), size, cardinality, Option.empty());
    assertThrows(
        NotSupportedException.class,
        () ->
            DeltaActionsConverter.getInstance()
                .extractDeletionVector(mockSnapshot(), addFile(dataFilePath, deletionVector)));
  }

  private void assertOnDiskDeletionVectorExtracted(
      DeletionVectorDescriptor deletionVector, String expectedDeleteFilePath) {
    Snapshot snapshot = mockSnapshot();
    InternalDeletionVector internalDeletionVector =
        DeltaActionsConverter.getInstance()
            .extractDeletionVector(snapshot, addFile(dataFilePath, deletionVector));
    assertDeletionVector(internalDeletionVector, expectedDeleteFilePath, size, cardinality);
    // the deletion vector file is not opened, and no configuration is created to open it, until
    // the ordinals are requested
    verify(snapshot.deltaLog(), never()).newDeltaHadoopConf();
  }

  private AddFile addFile(String path, DeletionVectorDescriptor deletionVector) {
    return new AddFile(path, null, size, time, dataChange, stats, null, deletionVector);
  }

  private Snapshot mockSnapshot() {
    Snapshot snapshot = Mockito.mock(Snapshot.class);
    DeltaLog deltaLog = Mockito.mock(DeltaLog.class);
    when(snapshot.deltaLog()).thenReturn(deltaLog);
    when(deltaLog.dataPath()).thenReturn(new Path(basePath));
    when(deltaLog.newDeltaHadoopConf()).thenReturn(new Configuration());
    return snapshot;
  }

  private void assertDeletionVector(
      InternalDeletionVector internalDeletionVector,
      String expectedPhysicalPath,
      long expectedSizeInBytes,
      long expectedCardinality) {
    assertNotNull(internalDeletionVector);
    assertEquals(basePath + dataFilePath, internalDeletionVector.getDataFilePath());
    assertEquals(expectedPhysicalPath, internalDeletionVector.getPhysicalPath());
    assertEquals(expectedCardinality, internalDeletionVector.getRecordCount());
    assertEquals(expectedSizeInBytes, internalDeletionVector.getFileSizeBytes());
  }

  private static long[] toArray(PrimitiveIterator.OfLong iterator) {
    LongStream.Builder builder = LongStream.builder();
    iterator.forEachRemaining((long ordinal) -> builder.add(ordinal));
    return builder.build().toArray();
  }
}
