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

import static org.apache.xtable.testutil.ColumnStatMapUtil.getColumnStats;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.apache.spark.sql.delta.actions.AddFile;

import scala.Option;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.xtable.model.schema.InternalField;
import org.apache.xtable.model.schema.InternalSchema;
import org.apache.xtable.model.schema.InternalType;
import org.apache.xtable.model.stat.ColumnStat;
import org.apache.xtable.model.stat.FileStats;
import org.apache.xtable.model.stat.Range;
import org.apache.xtable.testutil.ColumnStatMapUtil;

public class TestDeltaStatsExtractor {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @BeforeEach
  public void setUp() {
    // Clear static state to ensure test isolation
    DeltaStatsUtils.clearUnsupportedStats();
  }

  @Test
  public void testDeltaStats() throws JsonProcessingException {
    InternalSchema schema = ColumnStatMapUtil.getSchema();

    List<ColumnStat> columnStats = getColumnStats();

    String actualStats =
        DeltaStatsExtractor.getInstance().convertStatsToDeltaFormat(schema, 50L, columnStats);
    Map<String, Object> actualStatsMap = MAPPER.readValue(actualStats, HashMap.class);
    assertEquals(50, actualStatsMap.get("numRecords"));

    Map<String, Object> minValueStatsMap =
        (HashMap<String, Object>) actualStatsMap.get("minValues");
    assertEquals(10, minValueStatsMap.get("long_field"));
    assertEquals("a", minValueStatsMap.get("string_field"));
    assertEquals(null, minValueStatsMap.get("null_string_field"));
    assertEquals("2022-10-08T21:08:17.000Z", minValueStatsMap.get("timestamp_field"));
    assertEquals("2022-10-08T21:08:17.000Z", minValueStatsMap.get("timestamp_micros_field"));
    assertEquals(1.23, minValueStatsMap.get("float_field"));
    assertEquals(1.23, minValueStatsMap.get("double_field"));
    assertEquals(1.0, minValueStatsMap.get("decimal_field"));
    // TOD0: Local timestamp depends on env where it is run, it is non determinstic and this has to
    // be computed dynamically.
    // assertEquals("2022-10-08 14:08:17", minValueStatsMap.get("local_timestamp_field"));
    assertEquals("2019-10-12", minValueStatsMap.get("date_field"));
    Map<String, Object> nestedMapInMinValueStatsMap =
        (HashMap<String, Object>) minValueStatsMap.get("nested_struct_field");
    assertEquals(500, nestedMapInMinValueStatsMap.get("nested_long_field"));

    Map<String, Object> maxValueStatsMap =
        (HashMap<String, Object>) actualStatsMap.get("maxValues");
    assertEquals(20, maxValueStatsMap.get("long_field"));
    assertEquals("c", maxValueStatsMap.get("string_field"));
    assertEquals(null, maxValueStatsMap.get("null_string_field"));
    assertEquals("2022-10-10T21:08:17.000Z", maxValueStatsMap.get("timestamp_field"));
    assertEquals("2022-10-10T21:08:17.000Z", maxValueStatsMap.get("timestamp_micros_field"));
    // TOD0: Local timestamp depends on env where it is run, it is non determinstic and this has to
    // be computed dynamically.
    // assertEquals("2022-10-10 14:08:17", maxValueStatsMap.get("local_timestamp_field"));
    assertEquals("2020-10-12", maxValueStatsMap.get("date_field"));
    assertEquals(6.54321, maxValueStatsMap.get("float_field"));
    assertEquals(6.54321, maxValueStatsMap.get("double_field"));
    assertEquals(2.0, maxValueStatsMap.get("decimal_field"));
    Map<String, Object> nestedMapInMaxValueStatsMap =
        (HashMap<String, Object>) maxValueStatsMap.get("nested_struct_field");
    assertEquals(600, nestedMapInMaxValueStatsMap.get("nested_long_field"));

    Map<String, Object> nullValueStatsMap =
        (HashMap<String, Object>) actualStatsMap.get("nullCount");
    assertEquals(4, nullValueStatsMap.get("long_field"));
    assertEquals(1, nullValueStatsMap.get("string_field"));

    assertEquals(3, nullValueStatsMap.get("null_string_field"));
    assertEquals(105, nullValueStatsMap.get("timestamp_field"));
    assertEquals(1, nullValueStatsMap.get("timestamp_micros_field"));
    assertEquals(1, nullValueStatsMap.get("local_timestamp_field"));
    assertEquals(250, nullValueStatsMap.get("date_field"));
    assertEquals(2, nullValueStatsMap.get("float_field"));
    assertEquals(3, nullValueStatsMap.get("double_field"));
    assertEquals(1, nullValueStatsMap.get("decimal_field"));
    Map<String, Object> nestedMapInNullCountMap =
        (HashMap<String, Object>) nullValueStatsMap.get("nested_struct_field");
    assertEquals(4, nestedMapInNullCountMap.get("nested_long_field"));
  }

  @Test
  void convertStatsWithUnknownNullCount() throws IOException {
    InternalField intField =
        InternalField.builder()
            .name("int_field")
            .schema(InternalSchema.builder().name("int").dataType(InternalType.INT).build())
            .build();
    InternalField stringField =
        InternalField.builder()
            .name("string_field")
            .schema(InternalSchema.builder().name("string").dataType(InternalType.STRING).build())
            .build();
    InternalSchema schema =
        InternalSchema.builder()
            .name("record")
            .dataType(InternalType.RECORD)
            .fields(Arrays.asList(intField, stringField))
            .build();
    List<ColumnStat> columnStats =
        Arrays.asList(
            ColumnStat.builder().field(intField).numValues(10).range(Range.vector(1, 9)).build(),
            ColumnStat.builder()
                .field(stringField)
                .numValues(10)
                .numNulls(2L)
                .range(Range.vector("a", "z"))
                .build());

    String actualStats =
        DeltaStatsExtractor.getInstance().convertStatsToDeltaFormat(schema, 10L, columnStats);

    // int_field keeps its bounds, and its unknown null count is left out instead of written as 0.
    assertEquals(
        MAPPER.readTree(
            "{\"numRecords\":10,"
                + "\"minValues\":{\"int_field\":1,\"string_field\":\"a\"},"
                + "\"maxValues\":{\"int_field\":9,\"string_field\":\"z\"},"
                + "\"nullCount\":{\"string_field\":2}}"),
        MAPPER.readTree(actualStats));
  }

  @Test
  void roundTripStatsConversion() throws IOException {
    InternalSchema schema = ColumnStatMapUtil.getSchema();
    List<InternalField> fields = schema.getAllFields();
    List<ColumnStat> columnStats = getColumnStats();

    long numRecords = 50L;
    String stats =
        DeltaStatsExtractor.getInstance()
            .convertStatsToDeltaFormat(schema, numRecords, columnStats);
    FileStats actual = extractFileStats(stats, fields);

    Set<ColumnStat> expected = new HashSet<>();
    columnStats.forEach(
        stat -> {
          InternalType dataType = stat.getField().getSchema().getDataType();
          if (dataType != InternalType.RECORD
              && dataType != InternalType.LIST
              && dataType != InternalType.MAP) {
            ColumnStat columnStatWithoutSize = stat.toBuilder().totalSize(null).build();
            expected.add(columnStatWithoutSize);
          }
        });
    assertEquals(expected, new HashSet<>(actual.getColumnStats()));
    assertEquals(numRecords, actual.getNumRecords());
  }

  @Test
  void convertStatsToInternalRepresentation() throws IOException {
    List<InternalField> fields = getSchemaFields();
    Map<String, Object> minValues = generateMap("a", 1, 1.0, 10);
    Map<String, Object> maxValues = generateMap("b", 2, 2.0, 20);
    Map<String, Object> nullValues = generateMap(1L, 2L, 3L, 4L);
    Map<String, Object> deltaStats = new HashMap<>();
    long numRecords = 100;
    deltaStats.put("minValues", minValues);
    deltaStats.put("maxValues", maxValues);
    deltaStats.put("nullCount", nullValues);
    deltaStats.put("numRecords", numRecords);
    deltaStats.put("tightBounds", Boolean.TRUE);
    deltaStats.put("nonExisting", minValues);
    String stats = MAPPER.writeValueAsString(deltaStats);
    FileStats actual = extractFileStats(stats, fields);
    Set<String> unsupportedStats = DeltaStatsExtractor.getInstance().getUnsupportedStats();
    assertEquals(2, unsupportedStats.size());
    assertTrue(unsupportedStats.contains("tightBounds"));
    assertTrue(unsupportedStats.contains("nonExisting"));
    assertEquals(numRecords, actual.getNumRecords());

    List<ColumnStat> expected =
        Arrays.asList(
            ColumnStat.builder()
                .field(fields.get(0))
                .numValues(100)
                .numNulls(1L)
                .range(Range.vector("a", "b"))
                .build(),
            ColumnStat.builder()
                .field(fields.get(2))
                .numValues(100)
                .numNulls(2L)
                .range(Range.vector(1, 2))
                .build(),
            ColumnStat.builder()
                .field(fields.get(4))
                .numValues(100)
                .numNulls(3L)
                .range(Range.vector(1.0, 2.0))
                .build(),
            ColumnStat.builder()
                .field(fields.get(5))
                .numValues(100)
                .numNulls(4L)
                .range(Range.vector(10, 20))
                .build());
    assertEquals(expected, actual.getColumnStats());
  }

  @Test
  void convertStatsWithoutNullCountToInternalRepresentation() throws IOException {
    List<InternalField> fields = getSchemaFields();
    Map<String, Object> deltaStats = new HashMap<>();
    deltaStats.put("minValues", generateMap("a", 1, 1.0, 10));
    deltaStats.put("maxValues", generateMap("b", 2, 2.0, 20));
    deltaStats.put("numRecords", 100L);
    String stats = MAPPER.writeValueAsString(deltaStats);
    AddFile addFile =
        new AddFile(
            "file://path/to/file",
            null,
            0,
            0,
            true,
            stats,
            null,
            null,
            Option.empty(),
            Option.empty(),
            Option.empty());
    List<ColumnStat> actualColumStats =
        DeltaStatsExtractor.getInstance().getColumnStatsForFile(addFile, fields).getColumnStats();

    // Without a nullCount the number of nulls is unknown, not zero
    assertEquals(4, actualColumStats.size());
    for (ColumnStat columnStat : actualColumStats) {
      assertNull(columnStat.getNumNulls(), columnStat.getField().getName());
    }
  }

  @Test
  void convertNullStatsToInternalRepresentation() {
    List<InternalField> fields = getSchemaFields();
    FileStats actual = extractFileStats(null, fields);
    assertEquals(Collections.emptyList(), actual.getColumnStats());
    assertEquals(0, actual.getNumRecords());
  }

  @Test
  void convertStatsWithColumnMappingPhysicalNames() {
    // With column mapping, the stats are keyed by physical name at every level of nesting.
    List<InternalField> fields =
        Arrays.asList(
            columnMappedField("top_level_string", "col-1f2e", null, InternalType.STRING),
            columnMappedField("nested", "col-3d4c", null, InternalType.RECORD),
            columnMappedField("int_field", "col-5b6a", "nested", InternalType.INT));
    String stats =
        "{\"numRecords\":100,"
            + "\"minValues\":{\"col-1f2e\":\"a\",\"col-3d4c\":{\"col-5b6a\":1}},"
            + "\"maxValues\":{\"col-1f2e\":\"b\",\"col-3d4c\":{\"col-5b6a\":2}},"
            + "\"nullCount\":{\"col-1f2e\":3,\"col-3d4c\":{\"col-5b6a\":4}}}";
    List<ColumnStat> expected =
        Arrays.asList(
            ColumnStat.builder()
                .field(fields.get(0))
                .numValues(100)
                .numNulls(3L)
                .range(Range.vector("a", "b"))
                .build(),
            ColumnStat.builder()
                .field(fields.get(2))
                .numValues(100)
                .numNulls(4L)
                .range(Range.vector(1, 2))
                .build());
    FileStats actual = extractFileStats(stats, fields);
    assertEquals(expected, actual.getColumnStats());
    assertEquals(100, actual.getNumRecords());
  }

  @Test
  void convertStatsWithColumnMappingSwappedNames() {
    // Column mapping enabled on an existing table keeps the old names as physical names. After a
    // and b swap names, each logical name is the other column's physical name.
    List<InternalField> fields =
        Arrays.asList(
            columnMappedField("a", "b", null, InternalType.INT),
            columnMappedField("b", "a", null, InternalType.INT));
    String stats =
        "{\"numRecords\":100,"
            + "\"minValues\":{\"a\":1,\"b\":10},"
            + "\"maxValues\":{\"a\":2,\"b\":20},"
            + "\"nullCount\":{\"a\":0,\"b\":5}}";
    List<ColumnStat> expected =
        Arrays.asList(
            ColumnStat.builder()
                .field(fields.get(0))
                .numValues(100)
                .numNulls(5L)
                .range(Range.vector(10, 20))
                .build(),
            ColumnStat.builder()
                .field(fields.get(1))
                .numValues(100)
                .numNulls(0L)
                .range(Range.vector(1, 2))
                .build());
    FileStats actual = extractFileStats(stats, fields);
    assertEquals(expected, actual.getColumnStats());
    assertEquals(100, actual.getNumRecords());
  }

  @Test
  void convertStatsWithColumnMappingReAddedColumn() {
    // After renaming a to a_old, a_old keeps physical name a and a re-added a gets a new physical
    // name. A file written before the re-add has stats keyed by a, but none for the new a. The new
    // a is a DATE, so the INT stats of a_old do not parse as its stats.
    List<InternalField> fields =
        Arrays.asList(
            columnMappedField("a_old", "a", null, InternalType.INT),
            columnMappedField("a", "col-1f2e", null, InternalType.DATE));
    String stats =
        "{\"numRecords\":100,"
            + "\"minValues\":{\"a\":1},"
            + "\"maxValues\":{\"a\":2},"
            + "\"nullCount\":{\"a\":0}}";
    List<ColumnStat> expected =
        Collections.singletonList(
            ColumnStat.builder()
                .field(fields.get(0))
                .numValues(100)
                .numNulls(0L)
                .range(Range.vector(1, 2))
                .build());
    FileStats actual = extractFileStats(stats, fields);
    assertEquals(expected, actual.getColumnStats());
    assertEquals(100, actual.getNumRecords());
  }

  private static FileStats extractFileStats(String stats, List<InternalField> fields) {
    AddFile addFile =
        new AddFile(
            "file://path/to/file",
            null,
            0,
            0,
            true,
            stats,
            null,
            null,
            Option.empty(),
            Option.empty(),
            Option.empty());
    return DeltaStatsExtractor.getInstance().getColumnStatsForFile(addFile, fields);
  }

  private static InternalField columnMappedField(
      String name, String physicalName, String parentPath, InternalType dataType) {
    return InternalField.builder()
        .name(name)
        .storageName(physicalName)
        .parentPath(parentPath)
        .schema(InternalSchema.builder().dataType(dataType).build())
        .build();
  }

  private List<InternalField> getSchemaFields() {
    return Arrays.asList(
        InternalField.builder()
            .name("top_level_string")
            .schema(InternalSchema.builder().dataType(InternalType.STRING).build())
            .build(),
        InternalField.builder()
            .name("nested")
            .schema(InternalSchema.builder().dataType(InternalType.RECORD).build())
            .build(),
        InternalField.builder()
            .name("int_field")
            .parentPath("nested")
            .schema(InternalSchema.builder().dataType(InternalType.INT).build())
            .build(),
        InternalField.builder()
            .name("double_nesting")
            .parentPath("nested")
            .schema(InternalSchema.builder().dataType(InternalType.RECORD).build())
            .build(),
        InternalField.builder()
            .name("double_field")
            .parentPath("nested.double_nesting")
            .schema(InternalSchema.builder().dataType(InternalType.DOUBLE).build())
            .build(),
        InternalField.builder()
            .name("top_level_int")
            .schema(InternalSchema.builder().dataType(InternalType.INT).build())
            .build());
  }

  private Map<String, Object> generateMap(
      Object topLevelStringValue,
      Object nestedIntValue,
      Object doubleNestedValue,
      Object topLevelIntValue) {
    Map<String, Object> doubleNestedValues = new HashMap<>();
    doubleNestedValues.put("double_field", doubleNestedValue);
    Map<String, Object> nestedValues = new HashMap<>();
    nestedValues.put("int_field", nestedIntValue);
    nestedValues.put("double_nesting", doubleNestedValues);
    Map<String, Object> values = new HashMap<>();
    values.put("top_level_string", topLevelStringValue);
    values.put("nested", nestedValues);
    values.put("top_level_int", topLevelIntValue);
    return values;
  }
}
