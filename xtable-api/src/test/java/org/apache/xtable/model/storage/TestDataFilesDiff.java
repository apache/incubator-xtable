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
 
package org.apache.xtable.model.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Arrays;
import java.util.Collections;
import java.util.stream.LongStream;

import org.junit.jupiter.api.Test;

public class TestDataFilesDiff {
  @Test
  void testFrom() {
    InternalDataFile sourceFile1 =
        InternalDataFile.builder().physicalPath("file://new_source_file1.parquet").build();
    InternalDataFile sourceFile2 =
        InternalDataFile.builder().physicalPath("file://new_source_file2.parquet").build();
    InternalDataFile targetFile1 =
        InternalDataFile.builder().physicalPath("file://already_in_target1.parquet").build();
    InternalDataFile targetFile2 =
        InternalDataFile.builder().physicalPath("file://already_in_target2.parquet").build();
    InternalDataFile sourceFileInTargetAlready =
        InternalDataFile.builder().physicalPath("file://already_in_target3.parquet").build();
    InternalFilesDiff actual =
        InternalFilesDiff.from(
            Arrays.asList(sourceFile1, sourceFile2, sourceFileInTargetAlready),
            Arrays.asList(targetFile1, targetFile2, sourceFileInTargetAlready));

    InternalFilesDiff expected =
        InternalFilesDiff.builder()
            .filesAdded(Arrays.asList(sourceFile1, sourceFile2))
            .filesRemoved(Arrays.asList(targetFile1, targetFile2))
            .build();
    assertEquals(expected, actual);
  }

  @Test
  void deletionVectorsAreSeparatedFromDataFiles() {
    InternalDataFile added =
        InternalDataFile.builder().physicalPath("file:/t/added.parquet").build();
    InternalDataFile removed =
        InternalDataFile.builder().physicalPath("file:/t/removed.parquet").build();
    InternalDeletionVector newDeletionVector = deletionVector("file:/t/kept.parquet", "u1@1");
    InternalDeletionVector retiredDeletionVector = deletionVector("file:/t/kept.parquet", "u0@1");
    InternalFilesDiff diff =
        InternalFilesDiff.builder()
            .filesAdded(Arrays.asList(added, newDeletionVector))
            .filesRemoved(Arrays.asList(removed, retiredDeletionVector))
            .build();

    assertEquals(Collections.singleton(added), diff.dataFilesAdded());
    assertEquals(Collections.singleton(removed), diff.dataFilesRemoved());
    assertEquals(Collections.singleton(newDeletionVector), diff.deletionVectorsAdded());
    assertEquals(Collections.singleton(retiredDeletionVector), diff.deletionVectorsRemoved());
  }

  private static InternalDeletionVector deletionVector(String dataFilePath, String id) {
    return InternalDeletionVector.builder()
        .physicalPath("file:/t/deletion_vector_" + id.charAt(1) + ".bin")
        .fileSizeBytes(34)
        .recordCount(1)
        .dataFilePath(dataFilePath)
        .sourceIdentifier(id)
        .ordinalsSupplier(() -> LongStream.of(0).iterator())
        .build();
  }
}
