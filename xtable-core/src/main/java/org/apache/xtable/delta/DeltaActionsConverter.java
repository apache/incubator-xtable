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

import java.util.Collections;
import java.util.List;
import java.util.PrimitiveIterator;
import java.util.function.Supplier;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import org.apache.hadoop.fs.Path;

import org.apache.spark.sql.delta.DeltaLog;
import org.apache.spark.sql.delta.Snapshot;
import org.apache.spark.sql.delta.actions.AddFile;
import org.apache.spark.sql.delta.actions.DeletionVectorDescriptor;
import org.apache.spark.sql.delta.actions.RemoveFile;

import org.apache.xtable.exception.NotSupportedException;
import org.apache.xtable.model.schema.InternalField;
import org.apache.xtable.model.schema.InternalPartitionField;
import org.apache.xtable.model.stat.ColumnStat;
import org.apache.xtable.model.stat.FileStats;
import org.apache.xtable.model.storage.FileFormat;
import org.apache.xtable.model.storage.InternalDataFile;
import org.apache.xtable.model.storage.InternalDeletionVector;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class DeltaActionsConverter {

  private static final DeltaActionsConverter INSTANCE = new DeltaActionsConverter();

  // An inline deletion vector has no file of its own. Its physical path is the path of its data
  // file with this suffix, which keeps it distinct from the data file and is not a readable file.
  static final String INLINE_DELETION_VECTOR_PATH_SUFFIX = "#inline-dv";

  public static DeltaActionsConverter getInstance() {
    return INSTANCE;
  }

  public InternalDataFile convertAddActionToInternalDataFile(
      AddFile addFile,
      Snapshot deltaSnapshot,
      FileFormat fileFormat,
      List<InternalPartitionField> partitionFields,
      List<InternalField> fields,
      boolean includeColumnStats,
      DeltaPartitionExtractor partitionExtractor,
      DeltaStatsExtractor fileStatsExtractor) {
    return convertAddActionToInternalDataFile(
        addFile,
        tableBasePath(deltaSnapshot),
        fileFormat,
        partitionFields,
        fields,
        includeColumnStats,
        partitionExtractor,
        fileStatsExtractor);
  }

  public InternalDataFile convertAddActionToInternalDataFile(
      AddFile addFile,
      String tableBasePath,
      FileFormat fileFormat,
      List<InternalPartitionField> partitionFields,
      List<InternalField> fields,
      boolean includeColumnStats,
      DeltaPartitionExtractor partitionExtractor,
      DeltaStatsExtractor fileStatsExtractor) {
    FileStats fileStats = fileStatsExtractor.getColumnStatsForFile(addFile, fields);
    List<ColumnStat> columnStats =
        includeColumnStats ? fileStats.getColumnStats() : Collections.emptyList();
    long recordCount = fileStats.getNumRecords();
    return InternalDataFile.builder()
        .physicalPath(DeltaPathUtils.getFullPathToFile(tableBasePath, addFile.path()))
        .fileFormat(fileFormat)
        .fileSizeBytes(addFile.size())
        .lastModified(addFile.modificationTime())
        .partitionValues(
            partitionExtractor.partitionValueExtraction(addFile.partitionValues(), partitionFields))
        .columnStats(columnStats)
        .recordCount(recordCount)
        .build();
  }

  public InternalDataFile convertRemoveActionToInternalDataFile(
      RemoveFile removeFile,
      Snapshot deltaSnapshot,
      FileFormat fileFormat,
      List<InternalPartitionField> partitionFields,
      DeltaPartitionExtractor partitionExtractor) {
    return convertRemoveActionToInternalDataFile(
        removeFile, tableBasePath(deltaSnapshot), fileFormat, partitionFields, partitionExtractor);
  }

  public InternalDataFile convertRemoveActionToInternalDataFile(
      RemoveFile removeFile,
      String tableBasePath,
      FileFormat fileFormat,
      List<InternalPartitionField> partitionFields,
      DeltaPartitionExtractor partitionExtractor) {
    return InternalDataFile.builder()
        .physicalPath(DeltaPathUtils.getFullPathToFile(tableBasePath, removeFile.path()))
        .fileFormat(fileFormat)
        .partitionValues(
            partitionExtractor.partitionValueExtraction(
                removeFile.partitionValues(), partitionFields))
        .build();
  }

  public FileFormat convertToFileFormat(String provider) {
    if (provider.equals("parquet")) {
      return FileFormat.APACHE_PARQUET;
    } else if (provider.equals("orc")) {
      return FileFormat.APACHE_ORC;
    }
    throw new NotSupportedException(
        String.format("delta file format %s is not recognized", provider));
  }

  static String getFullPathToFile(Snapshot snapshot, String dataFilePath) {
    return DeltaPathUtils.getFullPathToFile(tableBasePath(snapshot), dataFilePath);
  }

  private static String tableBasePath(Snapshot snapshot) {
    return snapshot.deltaLog().dataPath().toUri().toString();
  }

  /**
   * Converts the deletion vector of an AddFile action. No deletion vector data is read here. The
   * ordinals are read by {@link DeltaDeletionVectorReader} when the consumer asks for them.
   *
   * @param addFile the add file action
   * @param deltaLog the log of the table, used to resolve the deletion vector path and to read it
   * @param partitionFields the partition fields of the table
   * @param partitionExtractor converts the partition values of the action
   * @return the deletion vector, or null if the action has no deletion vector
   */
  public InternalDeletionVector extractDeletionVector(
      AddFile addFile,
      DeltaLog deltaLog,
      List<InternalPartitionField> partitionFields,
      DeltaPartitionExtractor partitionExtractor) {
    return convertDeletionVector(
        addFile.deletionVector(),
        addFile.path(),
        addFile.partitionValues(),
        deltaLog,
        partitionFields,
        partitionExtractor);
  }

  /**
   * Converts the deletion vector of a RemoveFile action: the deletion vector that the data file had
   * until this commit. No deletion vector data is read here.
   *
   * @param removeFile the remove file action
   * @param deltaLog the log of the table, used to resolve the deletion vector path and to read it
   * @param partitionFields the partition fields of the table
   * @param partitionExtractor converts the partition values of the action
   * @return the deletion vector, or null if the action has no deletion vector
   */
  public InternalDeletionVector extractDeletionVector(
      RemoveFile removeFile,
      DeltaLog deltaLog,
      List<InternalPartitionField> partitionFields,
      DeltaPartitionExtractor partitionExtractor) {
    return convertDeletionVector(
        removeFile.deletionVector(),
        removeFile.path(),
        removeFile.partitionValues(),
        deltaLog,
        partitionFields,
        partitionExtractor);
  }

  private InternalDeletionVector convertDeletionVector(
      DeletionVectorDescriptor deletionVector,
      String dataFilePathInLog,
      scala.collection.Map<String, String> partitionValues,
      DeltaLog deltaLog,
      List<InternalPartitionField> partitionFields,
      DeltaPartitionExtractor partitionExtractor) {
    if (deletionVector == null) {
      return null;
    }

    Path tablePath = deltaLog.dataPath();
    String dataFilePath =
        DeltaPathUtils.getFullPathToFile(tablePath.toUri().toString(), dataFilePathInLog);
    // checks the storage type before anything else reads the descriptor
    Supplier<PrimitiveIterator.OfLong> ordinalsSupplier =
        DeltaDeletionVectorReader.ordinalsSupplier(
            deletionVector, tablePath, deltaLog::newDeltaHadoopConf);
    String physicalPath =
        deletionVector.isInline()
            ? dataFilePath + INLINE_DELETION_VECTOR_PATH_SUFFIX
            : deletionVector.absolutePath(tablePath).toString();

    return InternalDeletionVector.builder()
        .physicalPath(physicalPath)
        .fileSizeBytes(deletionVector.sizeInBytes())
        .recordCount(deletionVector.cardinality())
        .dataFilePath(dataFilePath)
        .partitionValues(
            partitionExtractor.partitionValueExtraction(partitionValues, partitionFields))
        .sourceIdentifier(deletionVector.uniqueId())
        .ordinalsSupplier(ordinalsSupplier)
        .build();
  }
}
