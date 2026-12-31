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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.PrimitiveIterator;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import org.apache.spark.sql.delta.DeltaLog;
import org.apache.spark.sql.delta.actions.AddFile;
import org.apache.spark.sql.delta.actions.DeletionVectorDescriptor;
import org.apache.spark.sql.delta.deletionvectors.RoaringBitmapArray;
import org.apache.spark.sql.delta.deletionvectors.RoaringBitmapArrayFormat;
import org.apache.spark.sql.delta.storage.dv.DeletionVectorStoreUtils;
import org.apache.spark.sql.delta.storage.dv.HadoopFileSystemDVStore;
import org.apache.spark.sql.delta.util.PathWithFileSystem;

import scala.Option;

import org.apache.xtable.exception.NotSupportedException;
import org.apache.xtable.exception.ReadException;

// Uses the JVM's default SparkSession, which TestDeltaSync also uses and closes, so it must not run
// concurrently with other test classes.
@Isolated
public class TestDeltaDeletionVectorReader {
  private static final long TWO_TO_THE_32 = 1L << 32;

  @TempDir static java.nio.file.Path tempDir;
  private static SparkSession sparkSession;
  private static Configuration hadoopConf;

  @BeforeAll
  static void setUp() {
    sparkSession =
        SparkSession.builder()
            .appName("TestDeltaDeletionVectorReader")
            .master("local[2]")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.default.parallelism", "1")
            .config("spark.ui.enabled", "false")
            .getOrCreate();
    hadoopConf = sparkSession.sparkContext().hadoopConfiguration();
  }

  @AfterAll
  static void tearDown() {
    if (sparkSession != null) {
      sparkSession.close();
    }
  }

  /**
   * Deletion vectors written by a Delta 2.4 DELETE. One DELETE over three files writes the three
   * deletion vectors into one file, with storage type {@code u}. The same vectors are also read
   * through an absolute path as storage type {@code p} and inline as storage type {@code i}.
   */
  @Test
  void readsDeletionVectorsWrittenByDelta() {
    java.nio.file.Path tableDir = tempDir.resolve("delta_written");
    String table = "delta.`" + tableDir + "`";
    sparkSession.sql(
        "CREATE TABLE "
            + table
            + " (id BIGINT) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')");
    sparkSession
        .range(0, 3000)
        .repartitionByRange(3, functions.col("id"))
        .sortWithinPartitions("id")
        .write()
        .format("delta")
        .mode("append")
        .save(tableDir.toString());
    sparkSession.sql("DELETE FROM " + table + " WHERE id % 7 = 0 OR (id >= 1500 AND id < 1600)");

    DeltaLog deltaLog = DeltaLog.forTable(sparkSession, tableDir.toString());
    Path tablePath = deltaLog.dataPath();
    List<AddFile> filesWithDeletionVectors =
        deltaLog.update(false, Option.empty()).allFiles().collectAsList().stream()
            .filter(file -> file.deletionVector() != null)
            .collect(Collectors.toList());
    assertEquals(3, filesWithDeletionVectors.size());
    Set<Path> deletionVectorFiles =
        filesWithDeletionVectors.stream()
            .map(file -> file.deletionVector().absolutePath(tablePath))
            .collect(Collectors.toSet());
    assertEquals(1, deletionVectorFiles.size(), "Delta packs the three deletion vectors together");

    for (AddFile file : filesWithDeletionVectors) {
      DeletionVectorDescriptor relative = file.deletionVector();
      assertEquals("u", relative.storageType());
      long[] expected = deletedPositions(new Path(tablePath, file.path()));
      assertEquals(relative.cardinality(), expected.length);

      assertOrdinals(expected, relative, tablePath);

      DeletionVectorDescriptor absolute = relative.copyWithAbsolutePath(tablePath);
      assertEquals("p", absolute.storageType());
      assertOrdinals(expected, absolute, tablePath);

      byte[] bitmap =
          new HadoopFileSystemDVStore(hadoopConf)
              .read(relative, tablePath)
              .serializeAsByteArray(RoaringBitmapArrayFormat.Portable());
      DeletionVectorDescriptor inline =
          DeletionVectorDescriptor.inlineInLog(bitmap, relative.cardinality());
      assertEquals("i", inline.storageType());
      assertOrdinals(expected, inline, tablePath);
    }
  }

  @Test
  void readsSeveralHandBuiltDeletionVectorsFromOneFile() {
    Path tablePath = new Path(tempDir.resolve("hand_built").toUri());
    List<RoaringBitmapArray> bitmaps = handBuiltBitmaps();

    // storage type p: all bitmaps in one file at an absolute path
    Path absoluteFile = new Path(tablePath, "absolute_dvs.bin");
    List<DeletionVectorStoreUtils.DVRangeDescriptor> ranges =
        writeDeletionVectors(absoluteFile, bitmaps);
    // storage type u: all bitmaps in one file named from a UUID under the table path
    UUID uuid = UUID.randomUUID();
    String prefix = "ab";
    Path relativeFile =
        DeletionVectorDescriptor.assembleDeletionVectorPath(tablePath, uuid, prefix);
    assertEquals(ranges, writeDeletionVectors(relativeFile, bitmaps));

    for (int i = 0; i < bitmaps.size(); i++) {
      RoaringBitmapArray bitmap = bitmaps.get(i);
      DeletionVectorStoreUtils.DVRangeDescriptor range = ranges.get(i);
      if (i > 0) {
        assertTrue(range.offset() > ranges.get(i - 1).offset());
      }
      DeletionVectorDescriptor absolute =
          DeletionVectorDescriptor.onDiskWithAbsolutePath(
              absoluteFile.toString(),
              range.length(),
              bitmap.cardinality(),
              Option.apply(range.offset()),
              Option.empty());
      assertOrdinals(bitmap.values(), absolute, tablePath);

      DeletionVectorDescriptor relative =
          DeletionVectorDescriptor.onDiskWithRelativePath(
              uuid,
              prefix,
              range.length(),
              bitmap.cardinality(),
              Option.apply(range.offset()),
              Option.empty());
      assertEquals(relativeFile, relative.absolutePath(tablePath));
      assertOrdinals(bitmap.values(), relative, tablePath);
    }
  }

  @Test
  void readsHandBuiltInlineDeletionVectors() {
    Path tablePath = new Path(tempDir.resolve("inline").toUri());
    for (RoaringBitmapArray bitmap : handBuiltBitmaps()) {
      DeletionVectorDescriptor inline =
          DeletionVectorDescriptor.inlineInLog(
              bitmap.serializeAsByteArray(RoaringBitmapArrayFormat.Portable()),
              bitmap.cardinality());
      assertOrdinals(bitmap.values(), inline, tablePath);
    }
  }

  @Test
  void emptyDeletionVectorIsNotRead() {
    Path tablePath = new Path(tempDir.resolve("empty").toUri());
    Supplier<Configuration> failingConf =
        () -> {
          throw new AssertionError("an empty deletion vector must not be read");
        };
    DeletionVectorDescriptor emptyOnDisk =
        DeletionVectorDescriptor.onDiskWithAbsolutePath(
            new Path(tablePath, "missing.bin").toString(), 10, 0, Option.apply(1), Option.empty());
    for (DeletionVectorDescriptor descriptor :
        Arrays.asList(DeletionVectorDescriptor.EMPTY(), emptyOnDisk)) {
      PrimitiveIterator.OfLong ordinals =
          DeltaDeletionVectorReader.ordinalsSupplier(descriptor, tablePath, failingConf).get();
      assertFalse(ordinals.hasNext());
      assertThrows(NoSuchElementException.class, ordinals::nextLong);
    }
  }

  @Test
  void nothingIsReadUntilTheSupplierIsCalled() {
    Path tablePath = new Path(tempDir.resolve("lazy").toUri());
    RoaringBitmapArray bitmap = bitmap(1, 2, 3);
    int sizeInBytes = bitmap.serializeAsByteArray(RoaringBitmapArrayFormat.Portable()).length;
    Path file = new Path(tablePath, "lazy.bin");
    DeletionVectorDescriptor descriptor =
        DeletionVectorDescriptor.onDiskWithAbsolutePath(
            file.toString(), sizeInBytes, bitmap.cardinality(), Option.apply(1), Option.empty());
    AtomicInteger confRequests = new AtomicInteger();
    Supplier<PrimitiveIterator.OfLong> supplier =
        DeltaDeletionVectorReader.ordinalsSupplier(
            descriptor,
            tablePath,
            () -> {
              confRequests.incrementAndGet();
              return hadoopConf;
            });
    assertEquals(0, confRequests.get());

    // the file does not exist yet, so a read fails
    assertThrows(ReadException.class, supplier::get);
    assertEquals(1, confRequests.get());

    // once the file exists, the same supplier reads it, with a new iterator per call
    DeletionVectorStoreUtils.DVRangeDescriptor range =
        writeDeletionVectors(file, Arrays.asList(bitmap)).get(0);
    assertEquals(1, range.offset());
    assertEquals(sizeInBytes, range.length());
    PrimitiveIterator.OfLong first = supplier.get();
    PrimitiveIterator.OfLong second = supplier.get();
    assertEquals(1, first.nextLong());
    assertEquals(2, first.nextLong());
    assertEquals(1, second.nextLong());
    assertEquals(3, confRequests.get());
  }

  @Test
  void checksumMismatchFails() throws IOException {
    Path tablePath = new Path(tempDir.resolve("checksum").toUri());
    Path file = new Path(tablePath, "corrupt.bin");
    RoaringBitmapArray bitmap = bitmap(4, 8, 15, 16, 23, 42);
    DeletionVectorStoreUtils.DVRangeDescriptor range =
        writeDeletionVectors(file, Arrays.asList(bitmap)).get(0);
    // flip the last byte of the serialized bitmap, just before the checksum
    try (RandomAccessFile raf = new RandomAccessFile(file.toUri().getPath(), "rw")) {
      long position = range.offset() + 4L + range.length() - 1;
      raf.seek(position);
      int value = raf.read();
      raf.seek(position);
      raf.write(value ^ 0xFF);
    }
    // the local file system keeps a .crc side file, which would fail the read before Delta's own
    // checksum is checked
    Files.delete(Paths.get(tablePath.toUri().getPath(), ".corrupt.bin.crc"));
    DeletionVectorDescriptor descriptor =
        DeletionVectorDescriptor.onDiskWithAbsolutePath(
            file.toString(),
            range.length(),
            bitmap.cardinality(),
            Option.apply(range.offset()),
            Option.empty());
    Supplier<PrimitiveIterator.OfLong> supplier =
        DeltaDeletionVectorReader.ordinalsSupplier(descriptor, tablePath, () -> hadoopConf);
    ReadException exception = assertThrows(ReadException.class, supplier::get);
    Throwable cause = exception;
    while (cause.getCause() != null) {
      cause = cause.getCause();
    }
    assertTrue(cause.getMessage().contains("CRC checksum verification failed"), cause.getMessage());
  }

  @Test
  void sizeMismatchFails() {
    Path tablePath = new Path(tempDir.resolve("size").toUri());
    Path file = new Path(tablePath, "size.bin");
    RoaringBitmapArray bitmap = bitmap(7);
    DeletionVectorStoreUtils.DVRangeDescriptor range =
        writeDeletionVectors(file, Arrays.asList(bitmap)).get(0);
    DeletionVectorDescriptor descriptor =
        DeletionVectorDescriptor.onDiskWithAbsolutePath(
            file.toString(),
            range.length() + 1,
            bitmap.cardinality(),
            Option.apply(range.offset()),
            Option.empty());
    Supplier<PrimitiveIterator.OfLong> supplier =
        DeltaDeletionVectorReader.ordinalsSupplier(descriptor, tablePath, () -> hadoopConf);
    assertThrows(ReadException.class, supplier::get);
  }

  @Test
  void unsupportedStorageTypeFails() {
    DeletionVectorDescriptor descriptor =
        new DeletionVectorDescriptor("x", "unknown", Option.empty(), 10, 1, Option.empty());
    assertThrows(
        NotSupportedException.class,
        () ->
            DeltaDeletionVectorReader.ordinalsSupplier(
                descriptor, new Path("file:/table"), () -> hadoopConf));
  }

  @Test
  void nonPortableSerializationFails() {
    RoaringBitmapArray bitmap = bitmap(1, 2, 3);
    byte[] nativeFormat = bitmap.serializeAsByteArray(RoaringBitmapArrayFormat.Native());
    assertNotEquals(
        DeltaDeletionVectorReader.PORTABLE_MAGIC_NUMBER,
        java.nio.ByteBuffer.wrap(nativeFormat).order(java.nio.ByteOrder.LITTLE_ENDIAN).getInt());
    assertThrows(
        ReadException.class, () -> DeltaDeletionVectorReader.iterateSerializedBitmap(nativeFormat));
  }

  @Test
  void truncatedBitmapFails() {
    byte[] portable =
        bitmap(1, 70_000, TWO_TO_THE_32 + 1)
            .serializeAsByteArray(RoaringBitmapArrayFormat.Portable());
    byte[] truncated = Arrays.copyOf(portable, portable.length - 3);
    PrimitiveIterator.OfLong ordinals =
        DeltaDeletionVectorReader.iterateSerializedBitmap(truncated);
    assertThrows(
        ReadException.class,
        () -> {
          while (ordinals.hasNext()) {
            ordinals.nextLong();
          }
        });
  }

  private static void assertOrdinals(
      long[] expected, DeletionVectorDescriptor descriptor, Path tablePath) {
    Supplier<PrimitiveIterator.OfLong> supplier =
        DeltaDeletionVectorReader.ordinalsSupplier(descriptor, tablePath, () -> hadoopConf);
    long[] actual = toArray(supplier.get());
    assertArrayEquals(expected, actual, "ordinals of " + descriptor);
    // delta-core reads the same ordinals for the descriptor
    assertArrayEquals(
        new HadoopFileSystemDVStore(hadoopConf).read(descriptor, tablePath).values(), actual);
    assertEquals(descriptor.cardinality(), actual.length);
    // a second iterator starts again from the first ordinal
    assertArrayEquals(expected, toArray(supplier.get()));
  }

  /** Positions of the rows of a data file that are no longer in the table. */
  private static long[] deletedPositions(Path dataFile) {
    List<Long> idsInFile =
        sparkSession.read().parquet(dataFile.toString()).select("id").collectAsList().stream()
            .map(row -> row.getLong(0))
            .collect(Collectors.toList());
    return IntStream.range(0, idsInFile.size())
        .filter(
            position -> {
              long id = idsInFile.get(position);
              return id % 7 == 0 || (id >= 1500 && id < 1600);
            })
        .asLongStream()
        .toArray();
  }

  private static List<RoaringBitmapArray> handBuiltBitmaps() {
    List<RoaringBitmapArray> bitmaps = new ArrayList<>();
    // a few positions: array container
    bitmaps.add(bitmap(0, 5, 1000));
    // a long run of positions: run container
    RoaringBitmapArray run = new RoaringBitmapArray();
    LongStream.range(0, 100_000).forEach(run::add);
    run.runOptimize();
    bitmaps.add(run);
    // every third position below 3 million: bitmap containers, one million ordinals
    RoaringBitmapArray dense = new RoaringBitmapArray();
    LongStream.range(0, 1_000_000).forEach(i -> dense.add(i * 3));
    bitmaps.add(dense);
    // positions at and above 2^32, with an empty bucket between them
    bitmaps.add(
        bitmap(
            TWO_TO_THE_32 - 1,
            TWO_TO_THE_32,
            TWO_TO_THE_32 + 7,
            3 * TWO_TO_THE_32 + 1,
            3 * TWO_TO_THE_32 + Integer.MAX_VALUE + 5L));
    return bitmaps;
  }

  private static RoaringBitmapArray bitmap(long... values) {
    RoaringBitmapArray bitmap = new RoaringBitmapArray();
    Arrays.stream(values).forEach(bitmap::add);
    return bitmap;
  }

  /** Writes the bitmaps into one file with delta-core's deletion vector writer. */
  private static List<DeletionVectorStoreUtils.DVRangeDescriptor> writeDeletionVectors(
      Path file, List<RoaringBitmapArray> bitmaps) {
    HadoopFileSystemDVStore store = new HadoopFileSystemDVStore(hadoopConf);
    DeletionVectorStoreUtils.Writer writer =
        store.createWriter(PathWithFileSystem.withConf(file, hadoopConf));
    try {
      List<DeletionVectorStoreUtils.DVRangeDescriptor> ranges = new ArrayList<>();
      for (RoaringBitmapArray bitmap : bitmaps) {
        ranges.add(writer.write(bitmap.serializeAsByteArray(RoaringBitmapArrayFormat.Portable())));
      }
      return ranges;
    } finally {
      writer.close();
    }
  }

  private static long[] toArray(PrimitiveIterator.OfLong iterator) {
    LongStream.Builder builder = LongStream.builder();
    iterator.forEachRemaining((long ordinal) -> builder.add(ordinal));
    return builder.build().toArray();
  }
}
