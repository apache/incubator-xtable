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

import java.util.Iterator;
import java.util.List;
import java.util.function.Consumer;

import lombok.Builder;

import org.apache.spark.sql.delta.Snapshot;

import org.apache.xtable.model.schema.InternalField;
import org.apache.xtable.model.schema.InternalPartitionField;
import org.apache.xtable.model.schema.InternalSchema;
import org.apache.xtable.model.storage.FileFormat;
import org.apache.xtable.model.storage.InternalDataFile;
import org.apache.xtable.model.storage.InternalDeletionVector;
import org.apache.xtable.spi.extractor.DataFileIterator;

/** DeltaDataFileExtractor lets the consumer iterate over partitions. */
@Builder
public class DeltaDataFileExtractor {

  @Builder.Default
  private final DeltaPartitionExtractor partitionExtractor = DeltaPartitionExtractor.getInstance();

  @Builder.Default
  private final DeltaStatsExtractor fileStatsExtractor = DeltaStatsExtractor.getInstance();

  @Builder.Default
  private final DeltaActionsConverter actionsConverter = DeltaActionsConverter.getInstance();

  /**
   * Initializes an iterator for Delta Lake files. Deletion vectors are not reported.
   *
   * @return Delta table file iterator
   */
  public DataFileIterator iterator(Snapshot deltaSnapshot, InternalSchema schema) {
    return new DeltaDataFileIterator(deltaSnapshot, schema, true, null);
  }

  /**
   * Initializes an iterator for Delta Lake files that also reports the deletion vectors of the
   * files. When the iterator returns a data file that has a deletion vector, it first passes that
   * deletion vector to {@code deletionVectorConsumer}. Deletion vector data is not read.
   *
   * @param deltaSnapshot the snapshot to iterate
   * @param schema the schema of the table
   * @param deletionVectorConsumer receives the deletion vector of each data file that has one
   * @return Delta table file iterator
   */
  public DataFileIterator iterator(
      Snapshot deltaSnapshot,
      InternalSchema schema,
      Consumer<InternalDeletionVector> deletionVectorConsumer) {
    return new DeltaDataFileIterator(deltaSnapshot, schema, true, deletionVectorConsumer);
  }

  public class DeltaDataFileIterator implements DataFileIterator {
    private final FileFormat fileFormat;
    private final List<InternalField> fields;
    private final List<InternalPartitionField> partitionFields;
    private final Iterator<InternalDataFile> dataFilesIterator;

    private DeltaDataFileIterator(
        Snapshot snapshot,
        InternalSchema schema,
        boolean includeColumnStats,
        Consumer<InternalDeletionVector> deletionVectorConsumer) {
      this.fileFormat =
          actionsConverter.convertToFileFormat(snapshot.metadata().format().provider());
      this.fields = schema.getAllFields();
      this.partitionFields =
          partitionExtractor.convertFromDeltaPartitionFormat(
              schema, snapshot.metadata().partitionSchema());
      this.dataFilesIterator =
          snapshot.allFiles().collectAsList().stream()
              .map(
                  addFile -> {
                    if (deletionVectorConsumer != null) {
                      InternalDeletionVector deletionVector =
                          actionsConverter.extractDeletionVector(
                              addFile, snapshot.deltaLog(), partitionFields, partitionExtractor);
                      if (deletionVector != null) {
                        deletionVectorConsumer.accept(deletionVector);
                      }
                    }
                    return actionsConverter.convertAddActionToInternalDataFile(
                        addFile,
                        snapshot,
                        fileFormat,
                        partitionFields,
                        fields,
                        includeColumnStats,
                        partitionExtractor,
                        fileStatsExtractor);
                  })
              .iterator();
    }

    @Override
    public void close() throws Exception {}

    @Override
    public boolean hasNext() {
      return this.dataFilesIterator.hasNext();
    }

    @Override
    public InternalDataFile next() {
      return dataFilesIterator.next();
    }
  }
}
