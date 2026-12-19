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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import lombok.Builder;
import lombok.Value;

import org.apache.xtable.model.stat.PartitionValue;

/** Represents a grouping of {@link InternalFile} with the same partition values. */
@Value
@Builder
public class PartitionFileGroup {
  List<PartitionValue> partitionValues;
  List<? extends InternalFile> files;

  public static List<PartitionFileGroup> fromFiles(List<InternalDataFile> files) {
    return fromFiles(files.stream());
  }

  public static List<PartitionFileGroup> fromFiles(Stream<InternalDataFile> files) {
    Map<List<PartitionValue>, List<InternalDataFile>> filesGrouped =
        files.collect(Collectors.groupingBy(InternalDataFile::getPartitionValues));
    return filesGrouped.entrySet().stream()
        .map(
            entry ->
                PartitionFileGroup.builder()
                    .partitionValues(entry.getKey())
                    .files(entry.getValue())
                    .build())
        .collect(Collectors.toList());
  }

  /**
   * Groups data files and their deletion vectors by partition values. Each deletion vector is put
   * in the same group as its data file.
   *
   * @param dataFiles the data files
   * @param deletionVectors the deletion vectors of some of the data files
   * @return the file groups
   * @throws IllegalArgumentException if a deletion vector has no data file in its partition
   */
  public static List<PartitionFileGroup> fromFiles(
      List<InternalDataFile> dataFiles, List<InternalDeletionVector> deletionVectors) {
    // grouped the same way as fromFiles(List<InternalDataFile>), so the groups come out in the same
    // order when there are no deletion vectors
    Map<List<PartitionValue>, List<InternalFile>> filesGrouped =
        dataFiles.stream()
            .collect(
                Collectors.groupingBy(
                    InternalDataFile::getPartitionValues, Collectors.toCollection(ArrayList::new)));
    Map<List<PartitionValue>, Set<String>> dataFilePathsGrouped = new HashMap<>();
    filesGrouped.forEach(
        (partitionValues, files) ->
            dataFilePathsGrouped.put(
                partitionValues,
                files.stream().map(InternalFile::getPhysicalPath).collect(Collectors.toSet())));
    for (InternalDeletionVector deletionVector : deletionVectors) {
      Set<String> dataFilePaths = dataFilePathsGrouped.get(deletionVector.getPartitionValues());
      if (dataFilePaths == null || !dataFilePaths.contains(deletionVector.getDataFilePath())) {
        throw new IllegalArgumentException(
            "No data file in the partition of the deletion vector for "
                + deletionVector.getDataFilePath());
      }
      filesGrouped.get(deletionVector.getPartitionValues()).add(deletionVector);
    }
    return filesGrouped.entrySet().stream()
        .map(
            entry ->
                PartitionFileGroup.builder()
                    .partitionValues(entry.getKey())
                    .files(entry.getValue())
                    .build())
        .collect(Collectors.toList());
  }

  /** Filters storage files of type {@link InternalDataFile} and returns them. */
  public List<InternalDataFile> getDataFiles() {
    return files.stream()
        .filter(InternalDataFile.class::isInstance)
        .map(file -> (InternalDataFile) file)
        .collect(Collectors.toList());
  }

  /** Filters storage files of type {@link InternalDeletionVector} and returns them. */
  public List<InternalDeletionVector> getDeletionVectors() {
    return files.stream()
        .filter(InternalDeletionVector.class::isInstance)
        .map(file -> (InternalDeletionVector) file)
        .collect(Collectors.toList());
  }
}
