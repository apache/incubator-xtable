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
 
package org.apache.xtable.iceberg;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Arrays;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import org.apache.iceberg.Schema;
import org.apache.iceberg.mapping.MappedField;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.types.Types;

class TestIcebergColumnNameChecker {
  private static final Types.IntegerType INT = Types.IntegerType.get();
  private static final Schema SCHEMA = new Schema(optional(1, "id", INT), optional(2, "a", INT));

  private static Stream<Arguments> schemas() {
    return Stream.of(
        Arguments.of("unchanged", SCHEMA, false),
        Arguments.of("added", new Schema(optional(1, "id", INT)), false),
        Arguments.of(
            "dropped",
            new Schema(optional(1, "id", INT), optional(2, "a", INT), optional(3, "b", INT)),
            false),
        Arguments.of("reordered", new Schema(optional(2, "a", INT), optional(1, "id", INT)), false),
        Arguments.of(
            "renamed", new Schema(optional(1, "id", INT), optional(2, "old_a", INT)), true),
        Arguments.of(
            "renamed in case only",
            new Schema(optional(1, "id", INT), optional(2, "A", INT)),
            false),
        Arguments.of(
            "added again in another case",
            new Schema(optional(1, "id", INT), optional(3, "A", INT)),
            true),
        Arguments.of(
            "added again", new Schema(optional(1, "id", INT), optional(3, "a", INT)), true),
        Arguments.of("swapped", new Schema(optional(1, "a", INT), optional(2, "id", INT)), true));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("schemas")
  void findsRenamedColumnsBetweenSchemas(String name, Schema earlierSchema, boolean expected) {
    assertEquals(expected, IcebergColumnNameChecker.hasRenamedColumns(earlierSchema, SCHEMA), name);
  }

  private static Stream<Arguments> nestedSchemas() {
    Types.StructType stored = Types.StructType.of(optional(10, "x", INT));
    Types.StructType renamed = Types.StructType.of(optional(10, "y", INT));
    return Stream.of(
        Arguments.of(new Schema(optional(1, "s", stored)), new Schema(optional(1, "s", renamed))),
        Arguments.of(
            new Schema(optional(1, "l", Types.ListType.ofOptional(2, stored))),
            new Schema(optional(1, "l", Types.ListType.ofOptional(2, renamed)))),
        Arguments.of(
            new Schema(
                optional(1, "m", Types.MapType.ofOptional(2, 3, Types.StringType.get(), stored))),
            new Schema(
                optional(
                    1, "m", Types.MapType.ofOptional(2, 3, Types.StringType.get(), renamed)))));
  }

  @ParameterizedTest
  @MethodSource("nestedSchemas")
  void findsRenamedNestedColumnsBetweenSchemas(Schema earlierSchema, Schema schema) {
    assertEquals(true, IcebergColumnNameChecker.hasRenamedColumns(earlierSchema, schema));
    assertEquals(false, IcebergColumnNameChecker.hasRenamedColumns(schema, schema));
  }

  private static Stream<Arguments> dataFileSchemas() {
    Types.StructType struct = Types.StructType.of(optional(10, "y", INT));
    return Stream.of(
        Arguments.of("optional int32 id = 1; optional int32 a = 2;", SCHEMA, null),
        // The file was written before column a was added.
        Arguments.of("optional int32 id = 1;", SCHEMA, null),
        // Column b was dropped after the file was written.
        Arguments.of(
            "optional int32 id = 1; optional int32 a = 2; optional int32 b = 3;", SCHEMA, null),
        Arguments.of(
            "optional int32 id = 1; optional int32 old_a = 2;",
            SCHEMA,
            "column old_a, which was renamed to a"),
        Arguments.of(
            "optional int32 id = 1; optional int32 a = 3;",
            SCHEMA,
            "column a, which was dropped before a new column with that name was added"),
        Arguments.of(
            "optional int32 a = 1; optional int32 id = 2;",
            SCHEMA,
            "column a, which was renamed to id"),
        Arguments.of("optional int32 id = 1; optional int32 A = 2;", SCHEMA, null),
        Arguments.of(
            "optional int32 id = 1; optional int32 A = 3;",
            SCHEMA,
            "column A, which was dropped before a new column with that name was added"),
        // Iceberg stores a name with a character that Avro does not allow in this form.
        Arguments.of(
            "optional int32 user_x2Did = 1;", new Schema(optional(1, "user-id", INT)), null),
        Arguments.of(
            "optional group s = 1 { optional int32 x = 10; }",
            new Schema(optional(1, "s", struct)),
            "column s.x, which was renamed to y"),
        Arguments.of(
            "optional group s = 1 { optional int32 y = 9; }",
            new Schema(optional(1, "s", struct)),
            "column s.y, which was dropped before a new column with that name was added"),
        Arguments.of(
            "optional group l (LIST) = 1 { repeated group list {"
                + " optional group element = 2 { optional int32 x = 10; } } }",
            new Schema(optional(1, "l", Types.ListType.ofOptional(2, struct))),
            "column l.element.x, which was renamed to y"),
        Arguments.of(
            "optional group l (LIST) = 1 { repeated group array = 2 { optional int32 x = 10; } }",
            new Schema(optional(1, "l", Types.ListType.ofOptional(2, struct))),
            "column l.element.x, which was renamed to y"),
        Arguments.of(
            "optional group l (LIST) = 1 { repeated group list { optional int32 item = 2; } }",
            new Schema(optional(1, "l", Types.ListType.ofOptional(2, INT))),
            null),
        Arguments.of(
            "optional group m (MAP) = 1 { repeated group key_value {"
                + " required group key = 2 { optional int32 x = 10; }"
                + " optional int32 value = 3; } }",
            new Schema(optional(1, "m", Types.MapType.ofOptional(2, 3, struct, INT))),
            "column m.key.x, which was renamed to y"),
        Arguments.of(
            "optional group m (MAP) = 1 { repeated group key_value {"
                + " required int32 key = 2;"
                + " optional group value = 3 { optional int32 x = 10; } } }",
            new Schema(optional(1, "m", Types.MapType.ofOptional(2, 3, INT, struct))),
            "column m.value.x, which was renamed to y"));
  }

  @ParameterizedTest
  @MethodSource("dataFileSchemas")
  void findsRenamedColumnInDataFile(String columns, Schema schema, String expected) {
    assertEquals(Optional.ofNullable(expected), findRenamedColumn(columns, schema, null), columns);
  }

  @Test
  void resolvesImportedDataFilesByNameMapping() {
    // Iceberg adds the new name to the mapping when a column is renamed.
    NameMapping nameMapping =
        NameMapping.of(MappedField.of(1, "id"), MappedField.of(2, Arrays.asList("old_a", "a")));
    assertEquals(
        Optional.of("column old_a, which was renamed to a"),
        findRenamedColumn("optional int32 id; optional int32 old_a;", SCHEMA, nameMapping));
    assertEquals(
        Optional.empty(),
        findRenamedColumn("optional int32 id; optional int32 a;", SCHEMA, nameMapping));
  }

  private static Optional<String> findRenamedColumn(
      String columns, Schema schema, NameMapping nameMapping) {
    return new IcebergColumnNameChecker(schema, nameMapping)
        .findRenamedColumn(MessageTypeParser.parseMessageType("message table { " + columns + " }"));
  }
}
