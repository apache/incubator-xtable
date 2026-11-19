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

import java.util.PrimitiveIterator;
import java.util.function.Supplier;

import lombok.AccessLevel;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NonNull;
import lombok.ToString;
import lombok.experimental.FieldDefaults;
import lombok.experimental.SuperBuilder;

/**
 * A deletion vector: the positions of the rows of one data file that are deleted, without the data
 * file being rewritten.
 *
 * <p>A deletion vector holds the complete set of deleted positions of its data file as of the
 * commit or snapshot it belongs to. A newer deletion vector for the same data file replaces the
 * older one; it is not merged with it.
 *
 * <p>The deleted positions are read through {@link #ordinalsIterator()} only. Sources must not read
 * or decode the deletion vector before that method is called. Instances are in-memory only and are
 * not serializable.
 */
@SuperBuilder(toBuilder = true)
@FieldDefaults(makeFinal = true, level = lombok.AccessLevel.PRIVATE)
@Getter
@ToString(callSuper = true)
@EqualsAndHashCode(callSuper = true)
public class InternalDeletionVector extends InternalFile {
  // path (absolute with scheme) of data file to which this deletion vector belongs
  @NonNull String dataFilePath;

  // super.getFileSizeBytes() is the size of the deletion vector file
  // super.getPhysicalPath() is the absolute path (with scheme) of the deletion vector file
  // super.getRecordCount() is the count of records in the deletion vector file

  // Where the deletion vector sits in its storage file, and whether it is stored inline, are
  // details of the source format. They are captured by the ordinals supplier and are not exposed,
  // so that consumers only read the ordinals through ordinalsIterator().

  /**
   * Supplies iterators over the ordinals of the records deleted by this deletion vector in the
   * linked data file, identified by {@link #dataFilePath}. Each call must return a new iterator.
   * The supplier is not part of {@link #equals(Object)}, {@link #hashCode()} or {@link
   * #toString()}.
   */
  @Getter(AccessLevel.NONE)
  @EqualsAndHashCode.Exclude
  @ToString.Exclude
  @NonNull
  Supplier<PrimitiveIterator.OfLong> ordinalsSupplier;

  /**
   * Returns a new iterator over the ordinals (0-based row positions) of the records deleted from
   * the linked data file, in ascending order. The source reads the deletion vector when this method
   * is called, and the iterator decodes it as it advances, so a large deletion vector is never held
   * as a list of positions.
   *
   * @return a new iterator over the deleted ordinals
   */
  public PrimitiveIterator.OfLong ordinalsIterator() {
    return ordinalsSupplier.get();
  }
}
