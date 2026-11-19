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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.Iterator;
import java.util.UUID;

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
        DeletionVectorDescriptor.inlineInLog(bytes, cardinality);

    InternalDeletionVector internalDeletionVector =
        actionsConverter.extractDeletionVector(
            mockSnapshot(new Configuration()), addFile(dataFilePath, deletionVector));
    assertDeletionVector(internalDeletionVector, "", bytes.length);
  }

  private void assertOnDiskDeletionVectorExtracted(
      DeletionVectorDescriptor deletionVector, String expectedDeleteFilePath) {
    DeltaActionsConverter actionsConverter = spy(DeltaActionsConverter.getInstance());
    Configuration conf = new Configuration();
    Snapshot snapshot = mockSnapshot(conf);
    Mockito.doReturn(ordinals)
        .when(actionsConverter)
        .parseOrdinalFile(conf, new Path(expectedDeleteFilePath), size, offset);

    InternalDeletionVector internalDeletionVector =
        actionsConverter.extractDeletionVector(snapshot, addFile(dataFilePath, deletionVector));
    assertDeletionVector(internalDeletionVector, expectedDeleteFilePath, size);
  }

  private AddFile addFile(String path, DeletionVectorDescriptor deletionVector) {
    return new AddFile(path, null, size, time, dataChange, stats, null, deletionVector);
  }

  private Snapshot mockSnapshot(Configuration conf) {
    Snapshot snapshot = Mockito.mock(Snapshot.class);
    DeltaLog deltaLog = Mockito.mock(DeltaLog.class);
    when(snapshot.deltaLog()).thenReturn(deltaLog);
    when(deltaLog.dataPath()).thenReturn(new Path(basePath));
    when(deltaLog.newDeltaHadoopConf()).thenReturn(conf);
    return snapshot;
  }

  private void assertDeletionVector(
      InternalDeletionVector internalDeletionVector,
      String expectedPhysicalPath,
      long expectedSizeInBytes) {
    assertNotNull(internalDeletionVector);
    assertEquals(basePath + dataFilePath, internalDeletionVector.getDataFilePath());
    assertEquals(expectedPhysicalPath, internalDeletionVector.getPhysicalPath());
    assertEquals(cardinality, internalDeletionVector.getRecordCount());
    assertEquals(expectedSizeInBytes, internalDeletionVector.getFileSizeBytes());

    Iterator<Long> iterator = internalDeletionVector.ordinalsIterator();
    Arrays.stream(ordinals).forEach(o -> assertEquals(o, iterator.next()));
    assertFalse(iterator.hasNext());
  }
}
