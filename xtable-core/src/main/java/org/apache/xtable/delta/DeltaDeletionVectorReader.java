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

import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.NoSuchElementException;
import java.util.PrimitiveIterator;
import java.util.function.Supplier;
import java.util.stream.LongStream;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.roaringbitmap.IntIterator;
import org.roaringbitmap.InvalidRoaringFormat;
import org.roaringbitmap.RoaringBitmap;

import org.apache.spark.sql.delta.actions.DeletionVectorDescriptor;
import org.apache.spark.sql.delta.storage.dv.DeletionVectorStore;

import org.apache.xtable.exception.NotSupportedException;
import org.apache.xtable.exception.ReadException;

/**
 * Reads the ordinals of the rows deleted by a Delta Lake deletion vector.
 *
 * <p>Supports the three storage types of the Delta protocol. Type {@code u} is a file in the table
 * directory whose name is derived from a UUID, type {@code p} is a file at an absolute path, and
 * type {@code i} is stored inline in the commit log. delta-core resolves the file path and decodes
 * inline data, and checks the size prefix and the checksum of a deletion vector read from a file.
 *
 * <p>delta-core's {@code RoaringBitmapArray} returns all ordinals at once with {@code values()} or
 * pushes them to a callback with {@code forEach}. To iterate without materializing the ordinals,
 * this class decodes the portable serialization of the bitmap itself, one 32-bit bucket at a time.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class DeltaDeletionVectorReader {
  // Magic number of the portable RoaringBitmapArray serialization, stored little endian
  static final int PORTABLE_MAGIC_NUMBER = 1681511377;

  /**
   * Returns a supplier of iterators over the ordinals deleted by the deletion vector. Nothing is
   * read when the supplier is created. Each call to the supplier reads the deletion vector, from
   * its file for the storage types {@code u} and {@code p}, and returns a new iterator that decodes
   * the ordinals in ascending order as it advances.
   *
   * @param descriptor the deletion vector descriptor from an {@code AddFile} or {@code RemoveFile}
   * @param tablePath the data path of the Delta table, used to resolve storage type {@code u}
   * @param hadoopConf supplies the configuration used to open the deletion vector file
   * @throws NotSupportedException if the storage type is not {@code u}, {@code p} or {@code i}
   */
  public static Supplier<PrimitiveIterator.OfLong> ordinalsSupplier(
      DeletionVectorDescriptor descriptor, Path tablePath, Supplier<Configuration> hadoopConf) {
    String storageType = descriptor.storageType();
    switch (storageType) {
      case "i":
        if (descriptor.isEmpty()) {
          return () -> LongStream.empty().iterator();
        }
        return () -> iterateSerializedBitmap(descriptor.inlineData());
      case "u":
      case "p":
        if (descriptor.isEmpty()) {
          return () -> LongStream.empty().iterator();
        }
        Path deletionVectorPath = descriptor.absolutePath(tablePath);
        // delta-core reads from offset 0 when the descriptor has no offset
        int offset = descriptor.offset().isDefined() ? (Integer) descriptor.offset().get() : 0;
        int sizeInBytes = descriptor.sizeInBytes();
        return () ->
            iterateSerializedBitmap(
                readFromFile(hadoopConf.get(), deletionVectorPath, offset, sizeInBytes));
      default:
        throw new NotSupportedException(
            String.format(
                "Delta deletion vector storage type '%s' is not supported. Supported types are "
                    + "'u', 'p' and 'i'.",
                storageType));
    }
  }

  /**
   * Returns an iterator over the ordinals of a serialized deletion vector bitmap: the portable
   * {@code RoaringBitmapArray} format of the Delta protocol, starting with its magic number. The
   * iterator decodes one 32-bit bucket at a time.
   *
   * @param serializedBitmap the magic number followed by the serialized buckets
   * @return an iterator over the ordinals in ascending order
   */
  static PrimitiveIterator.OfLong iterateSerializedBitmap(byte[] serializedBitmap) {
    ByteBuffer buffer = ByteBuffer.wrap(serializedBitmap).order(ByteOrder.LITTLE_ENDIAN);
    try {
      int magicNumber = buffer.getInt();
      if (magicNumber != PORTABLE_MAGIC_NUMBER) {
        throw new ReadException(
            String.format(
                "Unexpected deletion vector magic number %d, expected %d",
                magicNumber, PORTABLE_MAGIC_NUMBER));
      }
      long bucketCount = buffer.getLong();
      if (bucketCount < 0 || bucketCount > Integer.MAX_VALUE) {
        throw new ReadException("Invalid deletion vector bucket count " + bucketCount);
      }
      return new PortableBitmapIterator(buffer, (int) bucketCount);
    } catch (BufferUnderflowException e) {
      throw new ReadException("Deletion vector is truncated", e);
    }
  }

  /**
   * Reads one deletion vector from its file: a 4 byte big endian size, the serialized bitmap, and a
   * 4 byte big endian CRC-32 checksum. delta-core checks the size and the checksum.
   */
  private static byte[] readFromFile(
      Configuration hadoopConf, Path deletionVectorPath, int offset, int sizeInBytes) {
    try {
      FileSystem fileSystem = deletionVectorPath.getFileSystem(hadoopConf);
      try (FSDataInputStream stream = fileSystem.open(deletionVectorPath)) {
        stream.seek(offset);
        return DeletionVectorStore.readRangeFromStream(stream, sizeInBytes);
      }
    } catch (IOException e) {
      throw new ReadException(
          String.format(
              "Failed to read deletion vector from %s at offset %d", deletionVectorPath, offset),
          e);
    }
  }

  /**
   * Iterates the buckets of a portable {@code RoaringBitmapArray}. Bucket {@code key} holds the
   * ordinals whose high 32 bits are {@code key}, as a 32-bit {@link RoaringBitmap} of their low 32
   * bits. A bucket is deserialized only when the iterator reaches it.
   */
  private static final class PortableBitmapIterator implements PrimitiveIterator.OfLong {
    private final ByteBuffer buffer;
    private int bucketsLeft;
    private long previousKey = -1;
    private long highBits;
    private IntIterator bucket;

    private PortableBitmapIterator(ByteBuffer buffer, int bucketCount) {
      this.buffer = buffer;
      this.bucketsLeft = bucketCount;
    }

    @Override
    public boolean hasNext() {
      while (bucket == null || !bucket.hasNext()) {
        if (bucketsLeft == 0) {
          return false;
        }
        readNextBucket();
      }
      return true;
    }

    @Override
    public long nextLong() {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      return highBits | Integer.toUnsignedLong(bucket.next());
    }

    private void readNextBucket() {
      try {
        int key = buffer.getInt();
        if (key < 0 || key <= previousKey) {
          throw new ReadException(
              String.format(
                  "Deletion vector bucket keys must be ascending, found %d after %d",
                  key, previousKey));
        }
        RoaringBitmap bitmap = new RoaringBitmap();
        // deserialize from a slice so the position of the outer buffer is moved explicitly
        bitmap.deserialize(buffer.slice().order(ByteOrder.LITTLE_ENDIAN));
        buffer.position(buffer.position() + bitmap.serializedSizeInBytes());
        previousKey = key;
        highBits = ((long) key) << 32;
        bucket = bitmap.getIntIterator();
        bucketsLeft--;
      } catch (IOException
          | BufferUnderflowException
          | IllegalArgumentException
          | InvalidRoaringFormat e) {
        throw new ReadException("Failed to decode deletion vector bucket", e);
      }
    }
  }
}
