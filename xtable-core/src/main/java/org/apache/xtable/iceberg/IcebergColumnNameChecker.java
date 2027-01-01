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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import lombok.RequiredArgsConstructor;

import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;

import org.apache.iceberg.Schema;
import org.apache.iceberg.avro.AvroSchemaUtil;
import org.apache.iceberg.mapping.MappedField;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;

/**
 * Finds columns that a data file stores under a name other than the one the table uses now.
 *
 * <p>Iceberg resolves columns by field id, so renaming a column, or dropping it and adding a new
 * one with the same name, leaves the existing data files as they are. The conversion targets
 * resolve columns by name. They would return null for a renamed column and the dropped values for a
 * column that was added again. Names that differ only in case count as equal, as they do for the
 * readers of the targets.
 */
@RequiredArgsConstructor
class IcebergColumnNameChecker {
  private final Schema tableSchema;
  // Maps the columns of imported data files, which have no field ids. Null if the table has none.
  private final NameMapping nameMapping;

  /**
   * Returns whether a column has the same field id but another name in the two schemas, or the same
   * name but another field id. Columns that were only added or dropped do not count.
   */
  static boolean hasRenamedColumns(Schema earlierSchema, Schema schema) {
    Map<Integer, String> earlierNames = getLowerCaseNames(earlierSchema);
    Set<String> allEarlierNames = new HashSet<>(earlierNames.values());
    return getLowerCaseNames(schema).entrySet().stream()
        .anyMatch(
            column -> {
              String earlierName = earlierNames.get(column.getKey());
              return earlierName == null
                  ? allEarlierNames.contains(column.getValue())
                  : !earlierName.equals(column.getValue());
            });
  }

  private static Map<Integer, String> getLowerCaseNames(Schema schema) {
    return TypeUtil.indexNameById(schema.asStruct()).entrySet().stream()
        .collect(
            Collectors.toMap(
                Map.Entry::getKey, entry -> entry.getValue().toLowerCase(Locale.ROOT)));
  }

  /**
   * Describes the first column of the data file that a reader would resolve to the wrong column of
   * the table by its name. Returns empty if there is none.
   */
  Optional<String> findRenamedColumn(MessageType fileSchema) {
    return findInStruct(fileSchema, tableSchema.asStruct(), new ArrayList<>());
  }

  private Optional<String> findInStruct(
      GroupType group, Types.StructType struct, List<String> parentPath) {
    for (Type column : group.getFields()) {
      List<String> path = append(parentPath, column.getName());
      Integer fieldId = getFieldId(column, path);
      if (fieldId == null) {
        continue;
      }
      Types.NestedField field = struct.field(fieldId);
      if (field == null) {
        // The table no longer has this column, which is fine unless a new one took its name.
        if (struct.fields().stream()
            .anyMatch(other -> isStoredUnder(other.name(), column.getName()))) {
          return Optional.of(
              String.format(
                  "column %s, which was dropped before a new column with that name was added",
                  String.join(".", path)));
        }
        continue;
      }
      if (!isStoredUnder(field.name(), column.getName())) {
        return Optional.of(
            String.format(
                "column %s, which was renamed to %s", String.join(".", path), field.name()));
      }
      Optional<String> nestedColumn = findInType(column, field.type(), path);
      if (nestedColumn.isPresent()) {
        return nestedColumn;
      }
    }
    return Optional.empty();
  }

  private Optional<String> findInType(
      Type column, org.apache.iceberg.types.Type type, List<String> path) {
    if (column.isPrimitive() || type.isPrimitiveType()) {
      return Optional.empty();
    }
    GroupType group = column.asGroupType();
    switch (type.typeId()) {
      case STRUCT:
        return findInStruct(group, type.asStructType(), path);
      case LIST:
        return findInType(
            getListElement(group), type.asListType().elementType(), append(path, "element"));
      case MAP:
        GroupType keyValue = group.getType(0).asGroupType();
        Optional<String> keyColumn =
            findInType(keyValue.getType(0), type.asMapType().keyType(), append(path, "key"));
        return keyColumn.isPresent()
            ? keyColumn
            : findInType(keyValue.getType(1), type.asMapType().valueType(), append(path, "value"));
      default:
        return Optional.empty();
    }
  }

  // Older writers leave out the group around the element. See the backward compatibility rules at
  // https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#lists
  private static Type getListElement(GroupType list) {
    Type repeated = list.getType(0);
    boolean isElement =
        repeated.isPrimitive()
            || repeated.asGroupType().getFieldCount() != 1
            || repeated.getName().equals("array")
            || repeated.getName().equals(list.getName() + "_tuple");
    return isElement ? repeated : repeated.asGroupType().getType(0);
  }

  private Integer getFieldId(Type column, List<String> path) {
    if (column.getId() != null) {
      return column.getId().intValue();
    }
    MappedField mappedField = nameMapping == null ? null : nameMapping.find(path);
    return mappedField == null ? null : mappedField.id();
  }

  // Iceberg replaces the characters that Avro does not allow in a name when it writes a data file.
  private static boolean isStoredUnder(String fieldName, String storedName) {
    return storedName.equalsIgnoreCase(fieldName)
        || storedName.equalsIgnoreCase(AvroSchemaUtil.makeCompatibleName(fieldName));
  }

  private static List<String> append(List<String> path, String name) {
    List<String> result = new ArrayList<>(path);
    result.add(name);
    return result;
  }
}
