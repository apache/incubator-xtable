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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import lombok.extern.log4j.Log4j2;

import org.apache.paimon.Snapshot;
import org.apache.paimon.deletionvectors.DeletionVectorsIndexFile;
import org.apache.paimon.index.DeletionVectorMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestList;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.snapshot.SnapshotReader;

import org.apache.xtable.exception.NotSupportedException;
import org.apache.xtable.model.schema.InternalSchema;
import org.apache.xtable.model.storage.FileFormat;
import org.apache.xtable.model.storage.InternalDataFile;
import org.apache.xtable.model.storage.InternalFilesDiff;
import org.apache.xtable.paimon.PaimonStatsExtractor.StatsLayout;

@Log4j2
public class PaimonDataFileExtractor {

  private final PaimonPartitionExtractor partitionExtractor =
      PaimonPartitionExtractor.getInstance();

  private final PaimonStatsExtractor statsExtractor = PaimonStatsExtractor.getInstance();

  private static final PaimonDataFileExtractor INSTANCE = new PaimonDataFileExtractor();

  public static PaimonDataFileExtractor getInstance() {
    return INSTANCE;
  }

  public List<InternalDataFile> toInternalDataFiles(
      FileStoreTable table, Snapshot snapshot, InternalSchema internalSchema) {
    List<InternalDataFile> result = new ArrayList<>();
    Map<Long, StatsLayout> statsLayouts = new HashMap<>();
    Set<String> filesWithDeletionVectors = getFilesWithDeletionVectors(table, snapshot);
    Iterator<ManifestEntry> manifestEntryIterator =
        newSnapshotReader(table, snapshot).readFileIterator();
    while (manifestEntryIterator.hasNext()) {
      ManifestEntry entry = manifestEntryIterator.next();
      if (filesWithDeletionVectors.contains(entry.file().fileName())) {
        throw deletionVectorsNotSupported(table, snapshot, entry.file().fileName());
      }
      result.add(toInternalDataFile(table, entry, internalSchema, statsLayouts));
    }
    return result;
  }

  /**
   * Fails if a data file of the snapshot has a deletion vector. XTable converts only data files, so
   * a target synced from such a snapshot would still return the rows the deletion vector removes.
   *
   * @param table the Paimon table
   * @param snapshot the snapshot to check
   * @throws NotSupportedException if a data file of the snapshot has a deletion vector
   */
  public void checkNoDeletionVectors(FileStoreTable table, Snapshot snapshot) {
    Optional<String> file = findFileWithDeletionVector(table, snapshot);
    if (file.isPresent()) {
      throw deletionVectorsNotSupported(table, snapshot, file.get());
    }
  }

  /**
   * Checks whether a data file of the snapshot has a deletion vector.
   *
   * @param table the Paimon table
   * @param snapshot the snapshot to check
   * @return true if a data file of the snapshot has a deletion vector
   */
  public boolean hasDeletionVectors(FileStoreTable table, Snapshot snapshot) {
    return findFileWithDeletionVector(table, snapshot).isPresent();
  }

  private Optional<String> findFileWithDeletionVector(FileStoreTable table, Snapshot snapshot) {
    Set<String> filesWithDeletionVectors = getFilesWithDeletionVectors(table, snapshot);
    if (filesWithDeletionVectors.isEmpty()) {
      return Optional.empty();
    }
    Iterator<ManifestEntry> manifestEntryIterator =
        newSnapshotReader(table, snapshot).readFileIterator();
    while (manifestEntryIterator.hasNext()) {
      String fileName = manifestEntryIterator.next().file().fileName();
      if (filesWithDeletionVectors.contains(fileName)) {
        return Optional.of(fileName);
      }
    }
    return Optional.empty();
  }

  /**
   * Returns the names of the data files the deletion vector index of the snapshot has an entry for.
   * Only the index manifest of the snapshot is read.
   *
   * <p>Primary key tables are left out. Only their top level files are synced, so the targets
   * already show the table as of its last full compaction, with or without deletion vectors.
   */
  private Set<String> getFilesWithDeletionVectors(FileStoreTable table, Snapshot snapshot) {
    if (!table.schema().primaryKeys().isEmpty()) {
      return Collections.emptySet();
    }
    Set<String> fileNames = new HashSet<>();
    List<IndexManifestEntry> indexEntries =
        table
            .store()
            .newIndexFileHandler()
            .scan(snapshot, DeletionVectorsIndexFile.DELETION_VECTORS_INDEX);
    for (IndexManifestEntry indexEntry : indexEntries) {
      Map<String, DeletionVectorMeta> deletionVectors = indexEntry.indexFile().dvRanges();
      if (deletionVectors != null) {
        fileNames.addAll(deletionVectors.keySet());
      }
    }
    return fileNames;
  }

  private static NotSupportedException deletionVectorsNotSupported(
      FileStoreTable table, Snapshot snapshot, String fileName) {
    return new NotSupportedException(
        String.format(
            "Paimon deletion vectors are not supported by XTable conversion targets. In snapshot"
                + " %d of table %s, data file %s has a deletion vector, so the targets would"
                + " still return its deleted rows.",
            snapshot.id(), table.name(), fileName));
  }

  /**
   * Converts a Paimon ManifestEntry to an InternalDataFile. This method is used for both full
   * snapshot reads and incremental sync.
   *
   * @param table the Paimon table
   * @param entry the manifest entry representing a data file
   * @param internalSchema the internal schema for partition value extraction
   * @param statsLayouts the stats layouts built so far by schema id, to which the layout of the
   *     schema the data file was written with is added if it is missing
   * @return InternalDataFile representation
   */
  InternalDataFile toInternalDataFile(
      FileStoreTable table,
      ManifestEntry entry,
      InternalSchema internalSchema,
      Map<Long, StatsLayout> statsLayouts) {
    return InternalDataFile.builder()
        .physicalPath(toFullPhysicalPath(table, entry))
        .partitionSubdirectory(Optional.of(bucketPath(entry)))
        .fileFormat(toFileFormat(entry.file().fileFormat()))
        .fileSizeBytes(entry.file().fileSize())
        .lastModified(entry.file().creationTimeEpochMillis())
        .recordCount(entry.file().rowCount())
        .partitionValues(
            partitionExtractor.toPartitionValues(table, entry.partition(), internalSchema))
        .columnStats(
            statsExtractor.extractColumnStats(
                entry.file(),
                getStatsLayout(table, entry.file().schemaId(), internalSchema, statsLayouts)))
        .build();
  }

  /**
   * Maps the format of a Paimon data file to the internal file format.
   *
   * @param paimonFileFormat the format of the data file as Paimon records it, set by the {@code
   *     file.format} table option when the file is written
   * @return the matching internal file format
   * @throws NotSupportedException if the format is not Parquet, ORC or Avro
   */
  static FileFormat toFileFormat(String paimonFileFormat) {
    switch (paimonFileFormat.toLowerCase(Locale.ROOT)) {
      case "parquet":
        return FileFormat.APACHE_PARQUET;
      case "orc":
        return FileFormat.APACHE_ORC;
      case "avro":
        return FileFormat.APACHE_AVRO;
      default:
        throw new NotSupportedException(
            "Paimon data files in " + paimonFileFormat + " format are not supported");
    }
  }

  private String toFullPhysicalPath(FileStoreTable table, ManifestEntry entry) {
    String basePath = table.location().toString();
    String bucketPath = bucketPath(entry);
    String filePath = entry.file().fileName();

    Optional<String> partitionPath = partitionExtractor.toPartitionPath(table, entry.partition());
    if (partitionPath.isPresent()) {
      return String.join("/", basePath, partitionPath.get(), bucketPath, filePath);
    } else {
      return String.join("/", basePath, bucketPath, filePath);
    }
  }

  private static String bucketPath(ManifestEntry entry) {
    return "bucket-" + entry.bucket();
  }

  /**
   * Extracts file changes (added and removed files) from delta manifests for a given snapshot. This
   * method reads only the delta manifests which contain the changes introduced in this specific
   * snapshot, making it efficient for incremental sync.
   *
   * @param table the Paimon table
   * @param snapshot the snapshot to extract changes from
   * @param internalSchema the internal schema for partition value extraction
   * @return InternalFilesDiff containing added and removed files
   */
  public InternalFilesDiff extractFilesDiff(
      FileStoreTable table, Snapshot snapshot, InternalSchema internalSchema) {

    ManifestList manifestList = table.store().manifestListFactory().create();
    ManifestFile manifestFile = table.store().manifestFileFactory().create();

    // Read delta manifests - these contain only the changes in this snapshot
    List<ManifestFileMeta> deltaManifests = manifestList.readDeltaManifests(snapshot);
    log.debug("Found {} delta manifests for snapshot {}", deltaManifests.size(), snapshot.id());

    Set<InternalDataFile> addedFiles = new HashSet<>();
    Set<InternalDataFile> removedFiles = new HashSet<>();
    Map<Long, StatsLayout> statsLayouts = new HashMap<>();

    // For primary key tables, only consider top-level files (fully compacted)
    int topLevel = table.coreOptions().numLevels() - 1;
    boolean hasPrimaryKeys = !table.schema().primaryKeys().isEmpty();

    for (ManifestFileMeta manifestMeta : deltaManifests) {
      List<ManifestEntry> entries = manifestFile.read(manifestMeta.fileName());
      log.debug("Processing {} manifest entries from {}", entries.size(), manifestMeta.fileName());

      for (ManifestEntry entry : entries) {
        if (hasPrimaryKeys && entry.file().level() != topLevel) {
          continue;
        }

        InternalDataFile dataFile = toInternalDataFile(table, entry, internalSchema, statsLayouts);
        if (entry.kind() == FileKind.ADD) {
          addedFiles.add(dataFile);
        } else if (entry.kind() == FileKind.DELETE) {
          removedFiles.add(dataFile);
        }
      }
    }

    log.info(
        "Snapshot {} has {} files added and {} files removed",
        snapshot.id(),
        addedFiles.size(),
        removedFiles.size());

    return InternalFilesDiff.builder().filesAdded(addedFiles).filesRemoved(removedFiles).build();
  }

  private StatsLayout getStatsLayout(
      FileStoreTable table,
      long schemaId,
      InternalSchema internalSchema,
      Map<Long, StatsLayout> statsLayouts) {
    return statsLayouts.computeIfAbsent(
        schemaId,
        id -> statsExtractor.getStatsLayout(table.schemaManager().schema(id), internalSchema));
  }

  private SnapshotReader newSnapshotReader(FileStoreTable table, Snapshot snapshot) {
    // If the table has primary keys, we read only the top level files
    // which means we can only consider fully compacted files.
    if (!table.schema().primaryKeys().isEmpty()) {
      return table
          .newSnapshotReader()
          .withLevel(table.coreOptions().numLevels() - 1)
          .withSnapshot(snapshot);
    } else {
      return table.newSnapshotReader().withSnapshot(snapshot);
    }
  }
}
