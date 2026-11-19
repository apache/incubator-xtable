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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.PrimitiveIterator;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.LongStream;

import org.junit.jupiter.api.Test;

public class TestInternalDeletionVector {
  private static final String DATA_FILE = "file:/table/part-00000.parquet";
  private static final String DV_FILE = "file:/table/deletion_vector_1.bin";

  @Test
  void ordinalsAreNotReadUntilAnIteratorIsRequested() {
    AtomicInteger reads = new AtomicInteger();
    Supplier<PrimitiveIterator.OfLong> supplier =
        () -> {
          reads.incrementAndGet();
          return LongStream.of(3, 7, 11).iterator();
        };
    InternalDeletionVector deletionVector = deletionVector(supplier);

    // building, comparing, hashing and printing the deletion vector does not read it
    assertEquals(deletionVector, deletionVector.toBuilder().build());
    deletionVector.hashCode();
    deletionVector.toString();
    assertEquals(0, reads.get());

    PrimitiveIterator.OfLong first = deletionVector.ordinalsIterator();
    assertEquals(1, reads.get());
    assertEquals(3, first.nextLong());

    // each call returns a new iterator that starts from the first ordinal
    PrimitiveIterator.OfLong second = deletionVector.ordinalsIterator();
    assertEquals(2, reads.get());
    assertNotSame(first, second);
    assertEquals(3, second.nextLong());
    assertEquals(7, first.nextLong());
  }

  @Test
  void emptyDeletionVector() {
    InternalDeletionVector deletionVector =
        deletionVector(() -> LongStream.empty().iterator()).toBuilder().recordCount(0).build();
    PrimitiveIterator.OfLong ordinals = deletionVector.ordinalsIterator();
    assertFalse(ordinals.hasNext());
    assertEquals(0, deletionVector.getRecordCount());
  }

  @Test
  void largeDeletionVectorIsIteratedAsItIsProduced() {
    // 50 million ordinals spread over positions above 2^32 would need 400 MB as a long[]; the
    // iterator produces them one at a time
    long count = 50_000_000L;
    long start = (1L << 32) - 10;
    InternalDeletionVector deletionVector =
        deletionVector(() -> LongStream.range(start, start + count).iterator()).toBuilder()
            .recordCount(count)
            .build();

    PrimitiveIterator.OfLong ordinals = deletionVector.ordinalsIterator();
    long seen = 0;
    long previous = -1;
    while (ordinals.hasNext()) {
      long ordinal = ordinals.nextLong();
      if (seen == 0) {
        assertEquals(start, ordinal);
      } else {
        assertEquals(previous + 1, ordinal);
      }
      previous = ordinal;
      seen++;
    }
    assertEquals(count, seen);
    assertEquals(deletionVector.getRecordCount(), seen);
    assertEquals(start + count - 1, previous);
  }

  @Test
  void equalityIgnoresTheOrdinalsSupplier() {
    InternalDeletionVector first = deletionVector(() -> LongStream.of(1, 2).iterator());
    InternalDeletionVector second = deletionVector(() -> LongStream.of(5).iterator());
    assertEquals(first, second);
    assertEquals(first.hashCode(), second.hashCode());
  }

  @Test
  void ordinalsSupplierIsRequired() {
    assertThrows(
        NullPointerException.class,
        () ->
            InternalDeletionVector.builder().physicalPath(DV_FILE).dataFilePath(DATA_FILE).build());
  }

  private static InternalDeletionVector deletionVector(
      Supplier<PrimitiveIterator.OfLong> ordinalsSupplier) {
    return InternalDeletionVector.builder()
        .physicalPath(DV_FILE)
        .fileSizeBytes(34)
        .recordCount(3)
        .dataFilePath(DATA_FILE)
        .ordinalsSupplier(ordinalsSupplier)
        .build();
  }
}
