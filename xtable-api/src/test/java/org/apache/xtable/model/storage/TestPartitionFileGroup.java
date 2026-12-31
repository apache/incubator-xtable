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
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import org.junit.jupiter.api.Test;

import org.apache.xtable.model.schema.InternalField;
import org.apache.xtable.model.schema.InternalPartitionField;
import org.apache.xtable.model.schema.InternalSchema;
import org.apache.xtable.model.schema.InternalType;
import org.apache.xtable.model.schema.PartitionTransformType;
import org.apache.xtable.model.stat.PartitionValue;
import org.apache.xtable.model.stat.Range;

public class TestPartitionFileGroup {
  private static final InternalPartitionField YEAR =
      InternalPartitionField.builder()
          .sourceField(
              InternalField.builder()
                  .name("year")
                  .schema(InternalSchema.builder().name("int").dataType(InternalType.INT).build())
                  .build())
          .transformType(PartitionTransformType.VALUE)
          .build();

  @Test
  void deletionVectorsAreGroupedWithTheirDataFiles() {
    InternalDataFile file2025 = dataFile("file:/t/year=2025/a.parquet", 2025);
    InternalDataFile otherFile2025 = dataFile("file:/t/year=2025/b.parquet", 2025);
    InternalDataFile file2026 = dataFile("file:/t/year=2026/c.parquet", 2026);
    // both deletion vectors are stored in one file
    InternalDeletionVector deletionVector2025 = deletionVector(file2025, 1);
    InternalDeletionVector deletionVector2026 = deletionVector(file2026, 41);

    List<PartitionFileGroup> groups =
        PartitionFileGroup.fromFiles(
            Arrays.asList(file2025, otherFile2025, file2026),
            Arrays.asList(deletionVector2025, deletionVector2026));

    assertEquals(2, groups.size());
    Map<List<PartitionValue>, PartitionFileGroup> byPartition =
        groups.stream()
            .collect(Collectors.toMap(PartitionFileGroup::getPartitionValues, Function.identity()));
    PartitionFileGroup group2025 = byPartition.get(file2025.getPartitionValues());
    assertEquals(Arrays.asList(file2025, otherFile2025), group2025.getDataFiles());
    assertEquals(Collections.singletonList(deletionVector2025), group2025.getDeletionVectors());
    assertEquals(3, group2025.getFiles().size());
    PartitionFileGroup group2026 = byPartition.get(file2026.getPartitionValues());
    assertEquals(Collections.singletonList(file2026), group2026.getDataFiles());
    assertEquals(Collections.singletonList(deletionVector2026), group2026.getDeletionVectors());
  }

  @Test
  void groupsWithoutDeletionVectors() {
    InternalDataFile file = dataFile("file:/t/year=2025/a.parquet", 2025);
    List<PartitionFileGroup> groups =
        PartitionFileGroup.fromFiles(Collections.singletonList(file), Collections.emptyList());
    assertEquals(PartitionFileGroup.fromFiles(Collections.singletonList(file)), groups);
    assertEquals(Collections.emptyList(), groups.get(0).getDeletionVectors());
  }

  @Test
  void deletionVectorWithoutItsDataFileIsRejected() {
    InternalDataFile file = dataFile("file:/t/year=2025/a.parquet", 2025);
    InternalDataFile missing = dataFile("file:/t/year=2025/missing.parquet", 2025);
    InternalDataFile otherPartition = dataFile("file:/t/year=2026/a.parquet", 2026);
    for (InternalDeletionVector orphan :
        Arrays.asList(
            deletionVector(missing, 1),
            // the data file path exists, but in another partition
            deletionVector(otherPartition, 1).toBuilder()
                .dataFilePath(file.getPhysicalPath())
                .build())) {
      assertThrows(
          IllegalArgumentException.class,
          () ->
              PartitionFileGroup.fromFiles(
                  Collections.singletonList(file), Collections.singletonList(orphan)));
    }
  }

  private static InternalDataFile dataFile(String path, int year) {
    return InternalDataFile.builder()
        .physicalPath(path)
        .partitionValues(
            Collections.singletonList(
                PartitionValue.builder().partitionField(YEAR).range(Range.scalar(year)).build()))
        .build();
  }

  private static InternalDeletionVector deletionVector(InternalDataFile dataFile, int offset) {
    return InternalDeletionVector.builder()
        .physicalPath("file:/t/deletion_vector_1.bin")
        .fileSizeBytes(34)
        .recordCount(1)
        .dataFilePath(dataFile.getPhysicalPath())
        .partitionValues(dataFile.getPartitionValues())
        .sourceIdentifier("u1@" + offset)
        .ordinalsSupplier(() -> LongStream.of(0).iterator())
        .build();
  }
}
