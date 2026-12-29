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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import org.apache.xtable.model.storage.FilesDiff;
import org.apache.xtable.model.storage.InternalDataFile;
import org.apache.xtable.model.storage.InternalFile;
import org.apache.xtable.model.storage.PartitionFileGroup;

class TestDeltaPathUtils {

  private static Stream<Arguments> fullPathCases() {
    return Stream.of(
        // relative paths are resolved against the table base path
        Arguments.of("s3a://bucket/tab", "part-0.parquet", "s3a://bucket/tab/part-0.parquet"),
        Arguments.of("s3a://bucket/tab/", "part-0.parquet", "s3a://bucket/tab/part-0.parquet"),
        Arguments.of(
            "s3a://bucket/tab",
            "year=2024/part-0.parquet",
            "s3a://bucket/tab/year=2024/part-0.parquet"),
        // absolute paths are used as-is
        Arguments.of(
            "s3a://bucket/tab",
            "s3a://bucket/tab/part-0.parquet",
            "s3a://bucket/tab/part-0.parquet"),
        Arguments.of(
            "s3a://bucket/tab", "s3://bucket/tab/part-0.parquet", "s3://bucket/tab/part-0.parquet"),
        Arguments.of(
            "s3a://bucket/tab",
            "s3://other-bucket/x/part-0.parquet",
            "s3://other-bucket/x/part-0.parquet"),
        Arguments.of(
            "s3a://bucket/tab", "file:///local/t/part-0.parquet", "file:///local/t/part-0.parquet"),
        Arguments.of("/tmp/tab", "/tmp/other/part-0.parquet", "/tmp/other/part-0.parquet"),
        Arguments.of(
            "s3a://bucket/tab",
            "level=level%201/part-0.parquet",
            "s3a://bucket/tab/level=level 1/part-0.parquet"),
        Arguments.of(
            "s3a://bucket/tab",
            "level=level%25252/part-0.parquet",
            "s3a://bucket/tab/level=level%252/part-0.parquet"),
        Arguments.of(
            "s3a://bucket/tab",
            "s3://bucket/tab/level=level%201/part-0.parquet",
            "s3://bucket/tab/level=level 1/part-0.parquet"),
        Arguments.of(
            "s3a://bucket/tab",
            "level=level 1/part-0.parquet",
            "s3a://bucket/tab/level=level 1/part-0.parquet"),
        Arguments.of(
            "s3a://bucket/tab",
            "level=100%/part-0.parquet",
            "s3a://bucket/tab/level=100%/part-0.parquet"));
  }

  @ParameterizedTest
  @MethodSource("fullPathCases")
  void getFullPathToFile(String tableBasePath, String dataFilePath, String expected) {
    assertEquals(expected, DeltaPathUtils.getFullPathToFile(tableBasePath, dataFilePath));
  }

  private static Stream<Arguments> deltaLogPathCases() {
    return Stream.of(
        // files under the base path are recorded relative to it
        Arguments.of("s3a://bucket/tab", "s3a://bucket/tab/part-0.parquet", "part-0.parquet"),
        Arguments.of(
            "s3a://bucket/tab",
            "s3://bucket/tab/year=2024/part-0.parquet",
            "year=2024/part-0.parquet"),
        Arguments.of("s3://bucket/tab", "s3a://bucket/tab/part-0.parquet", "part-0.parquet"),
        Arguments.of("file:///tmp/tab", "file:/tmp/tab/part-0.parquet", "part-0.parquet"),
        Arguments.of("s3a://bucket/tab", "part-0.parquet", "part-0.parquet"),
        // files outside the base path keep their absolute path
        Arguments.of(
            "s3a://bucket/target/tab",
            "s3://bucket/source/tab/data/part-0.parquet",
            "s3://bucket/source/tab/data/part-0.parquet"),
        Arguments.of(
            "s3a://bucket/tab",
            "s3a://other-bucket/tab/part-0.parquet",
            "s3a://other-bucket/tab/part-0.parquet"),
        Arguments.of(
            "s3a://bucket/tab",
            "s3a://bucket/tab2/part-0.parquet",
            "s3a://bucket/tab2/part-0.parquet"),
        Arguments.of(
            "s3a://bucket/tab",
            "s3a://bucket/tab/level=level 1/part-0.parquet",
            "level=level%201/part-0.parquet"),
        Arguments.of(
            "s3a://bucket/tab",
            "s3a://bucket/tab/level=level%252/part-0.parquet",
            "level=level%25252/part-0.parquet"),
        Arguments.of(
            "s3a://bucket/target/tab",
            "s3://bucket/source/level=level 1/part-0.parquet",
            "s3://bucket/source/level=level%201/part-0.parquet"),
        Arguments.of(
            "file:///tmp/tab",
            "file:/tmp/other/level=level 1/part-0.parquet",
            "file:/tmp/other/level=level%201/part-0.parquet"),
        Arguments.of(
            "s3a://bucket/tab",
            "s3a://bucket/tab/ts=2024-01-01 10:00:00/part-0.parquet",
            "ts=2024-01-01%2010%3A00%3A00/part-0.parquet"));
  }

  @ParameterizedTest
  @MethodSource("deltaLogPathCases")
  void getPathForDeltaLog(String tableBasePath, String dataFilePath, String expected) {
    assertEquals(expected, DeltaPathUtils.getPathForDeltaLog(tableBasePath, dataFilePath));
  }

  private static Stream<Arguments> fileIdentityCases() {
    return Stream.of(
        Arguments.of("s3://bucket/table/a.parquet", "s3a://bucket/table/a.parquet"),
        Arguments.of("s3n://bucket/table/a.parquet", "s3a://bucket/table/a.parquet"),
        Arguments.of("file:/tmp/table/a.parquet", "file:///tmp/table/a.parquet"),
        Arguments.of("data/a.parquet", "data/a.parquet"));
  }

  @ParameterizedTest
  @MethodSource("fileIdentityCases")
  void fileIdentityIgnoresScheme(String path, String alias) {
    assertEquals(DeltaPathUtils.fileIdentity(path), DeltaPathUtils.fileIdentity(alias));
  }

  @Test
  void fileIdentityKeepsBucketsApart() {
    assertNotEquals(
        DeltaPathUtils.fileIdentity("s3://bucket/table/a.parquet"),
        DeltaPathUtils.fileIdentity("s3a://other-bucket/table/a.parquet"));
  }

  private static Stream<Arguments> s3PathSchemes() {
    return Stream.of(
        Arguments.of("s3", "s3a"), Arguments.of("s3a", "s3"), Arguments.of("s3n", "s3a"));
  }

  @ParameterizedTest
  @MethodSource("s3PathSchemes")
  void snapshotDiffRetainsTheSameS3ObjectAcrossSchemes(String deltaScheme, String sourceScheme) {
    String base = deltaScheme + "://bucket/table";
    String retained = "data/retained.parquet";
    String removed = "data/removed.parquet";
    Map<String, String> previousFiles = new HashMap<>();
    previousFiles.put(
        DeltaPathUtils.fileIdentity(DeltaPathUtils.getFullPathToFile(base, retained)), retained);
    previousFiles.put(
        DeltaPathUtils.fileIdentity(DeltaPathUtils.getFullPathToFile(base, removed)), removed);

    InternalDataFile retainedFile =
        InternalDataFile.builder()
            .physicalPath(sourceScheme + "://bucket/table/" + retained)
            .build();
    InternalDataFile addedFile =
        InternalDataFile.builder()
            .physicalPath(sourceScheme + "://other-bucket/table/" + retained)
            .build();
    PartitionFileGroup group =
        PartitionFileGroup.builder().files(Arrays.asList(retainedFile, addedFile)).build();
    FilesDiff<InternalFile, String> diff =
        FilesDiff.findNewAndRemovedFiles(
            Collections.singletonList(group), previousFiles, DeltaPathUtils::fileIdentity);

    assertEquals(Collections.singleton(addedFile), diff.getFilesAdded());
    assertEquals(Collections.singleton(removed), diff.getFilesRemoved());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "s3a://bucket/tab/part-0.parquet",
        "s3a://bucket/tab/level=level 1/part-0.parquet",
        "s3a://bucket/tab/level=level%252/part-0.parquet",
        "s3a://bucket/tab/level=a+b&c/part-0.parquet",
        "s3://bucket/source/level=level 1/part-0.parquet",
        "s3a://bucket/tab/ts=2024-01-01 10:00:00/part-0.parquet"
      })
  void deltaLogPathRoundTrips(String dataFilePath) {
    String tableBasePath = "s3a://bucket/tab";
    assertEquals(
        dataFilePath,
        DeltaPathUtils.getFullPathToFile(
            tableBasePath, DeltaPathUtils.getPathForDeltaLog(tableBasePath, dataFilePath)));
  }
}
