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

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import lombok.EqualsAndHashCode;
import lombok.Value;
import lombok.experimental.SuperBuilder;

/** Container for holding the list of files added and files removed between source and target. */
@Value
@EqualsAndHashCode(callSuper = true)
@SuperBuilder
public class InternalFilesDiff extends FilesDiff<InternalFile, InternalFile> {

  /**
   * Creates a InternalFilesDiff from the list of files in the target table and the list of files in
   * the source table.
   *
   * @param source list of files currently in the source table
   * @param target list of files currently in the target table
   * @return files that need to be added and removed for the target table match the source table
   */
  public static InternalFilesDiff from(
      List<InternalDataFile> source, List<InternalDataFile> target) {
    Map<String, InternalDataFile> targetPaths =
        target.stream()
            .collect(Collectors.toMap(InternalDataFile::getPhysicalPath, Function.identity()));
    Map<String, InternalDataFile> sourcePaths =
        source.stream()
            .collect(Collectors.toMap(InternalDataFile::getPhysicalPath, Function.identity()));

    FilesDiff<InternalDataFile, InternalDataFile> diff =
        findNewAndRemovedFiles(sourcePaths, targetPaths);
    return InternalFilesDiff.builder()
        .filesAdded(diff.getFilesAdded())
        .filesRemoved(diff.getFilesRemoved())
        .build();
  }

  /**
   * Filters files of type {@link InternalDataFile} from the list of files added to the source table
   * and returns the list.
   */
  public Set<InternalDataFile> dataFilesAdded() {
    Set<InternalDataFile> result =
        getFilesAdded().stream()
            .filter(InternalDataFile.class::isInstance)
            .map(file -> (InternalDataFile) file)
            .collect(Collectors.toSet());
    return result;
  }

  /**
   * Filters files of type {@link InternalDataFile} from the list of files removed to the source
   * table and returns the list.
   */
  public Set<InternalDataFile> dataFilesRemoved() {
    Set<InternalDataFile> result =
        getFilesRemoved().stream()
            .filter(InternalDataFile.class::isInstance)
            .map(file -> (InternalDataFile) file)
            .collect(Collectors.toSet());
    return result;
  }

  /**
   * Filters files of type {@link InternalDeletionVector} from the list of files added to the source
   * table and returns the list. These are the deletion vectors that are new in the source.
   */
  public Set<InternalDeletionVector> deletionVectorsAdded() {
    return getFilesAdded().stream()
        .filter(InternalDeletionVector.class::isInstance)
        .map(file -> (InternalDeletionVector) file)
        .collect(Collectors.toSet());
  }

  /**
   * Filters files of type {@link InternalDeletionVector} from the list of files removed from the
   * source table and returns the list. These are the deletion vectors that the source no longer
   * applies, because their data file was removed or because a newer deletion vector replaced them.
   */
  public Set<InternalDeletionVector> deletionVectorsRemoved() {
    return getFilesRemoved().stream()
        .filter(InternalDeletionVector.class::isInstance)
        .map(file -> (InternalDeletionVector) file)
        .collect(Collectors.toSet());
  }
}
