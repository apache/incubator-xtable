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
 
package org.apache.xtable.parquet;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import lombok.AllArgsConstructor;

import com.google.common.base.Preconditions;

import org.apache.xtable.hudi.PathBasedPartitionSpecExtractor;
import org.apache.xtable.model.schema.InternalField;
import org.apache.xtable.model.schema.InternalPartitionField;
import org.apache.xtable.model.schema.InternalSchema;
import org.apache.xtable.model.schema.InternalType;
import org.apache.xtable.model.schema.PartitionFieldSpec;
import org.apache.xtable.model.schema.PartitionTransformType;
import org.apache.xtable.schema.SchemaFieldFinder;

/**
 * Parses the InternalPartitionFields from a configured list of specs with the format
 * path:transform:format for date transforms or path:VALUE[:type] for identity partitions.
 */
@AllArgsConstructor
public class ParquetPartitionSpecExtractor implements PathBasedPartitionSpecExtractor {
  private static final String PATH_ONLY = "pathOnly";
  private static final Set<InternalType> PATH_ONLY_TYPES =
      EnumSet.of(InternalType.STRING, InternalType.INT, InternalType.LONG, InternalType.DATE);
  private static final ParquetPartitionSpecExtractor INSTANCE =
      new ParquetPartitionSpecExtractor(new ArrayList<>());
  private List<PartitionFieldSpec> partitionFieldSpecs;

  public static ParquetPartitionSpecExtractor getInstance() {
    return INSTANCE;
  }

  static boolean isPathOnly(InternalPartitionField field) {
    return Boolean.TRUE.equals(field.getTransformOptions().get(PATH_ONLY));
  }

  @Override
  public List<InternalPartitionField> spec(InternalSchema tableSchema) {
    List<InternalPartitionField> partitionFields = new ArrayList<>(partitionFieldSpecs.size());
    Set<String> valuePaths = new HashSet<>();
    for (PartitionFieldSpec fieldSpec : partitionFieldSpecs) {
      String path = fieldSpec.getSourceFieldPath();
      if (fieldSpec.getTransformType() == PartitionTransformType.VALUE) {
        Preconditions.checkArgument(valuePaths.add(path), "Duplicate VALUE partition: %s", path);
        partitionFields.add(valuePartitionField(fieldSpec, tableSchema));
        continue;
      }
      InternalField sourceField =
          SchemaFieldFinder.getInstance().findFieldByPath(tableSchema, path);
      Preconditions.checkArgument(
          sourceField != null, "Partition field not found in the Parquet schema: %s", path);
      partitionFields.add(
          InternalPartitionField.builder()
              .sourceField(sourceField)
              .partitionFieldNames(
                  fieldSpec.getFormat() == null
                      ? Collections.emptyList()
                      : getListPartitionNamesFromFormatInput(fieldSpec.getFormat()))
              .transformType(fieldSpec.getTransformType())
              .build());
    }
    return partitionFields;
  }

  private InternalPartitionField valuePartitionField(
      PartitionFieldSpec spec, InternalSchema tableSchema) {
    String path = spec.getSourceFieldPath();
    String typeName = spec.getFormat();
    Preconditions.checkArgument(
        typeName == null || (!path.isEmpty() && !path.contains(".")),
        "Typed VALUE partition fields must be top-level: %s",
        path);
    InternalField field = SchemaFieldFinder.getInstance().findFieldByPath(tableSchema, path);
    InternalPartitionField.InternalPartitionFieldBuilder partition =
        InternalPartitionField.builder().transformType(PartitionTransformType.VALUE);
    if (field != null) {
      InternalType type = field.getSchema().getDataType();
      Preconditions.checkArgument(
          typeName == null || type.name().equalsIgnoreCase(typeName),
          "Partition type %s does not match the Parquet field %s of type %s",
          typeName,
          path,
          type);
      return partition.sourceField(field).build();
    }
    Preconditions.checkArgument(
        typeName != null,
        "Partition field %s is not in the Parquet schema. Specify its type, e.g. %s:VALUE:STRING",
        path,
        path);
    InternalType type =
        PATH_ONLY_TYPES.stream()
            .filter(candidate -> candidate.name().equalsIgnoreCase(typeName))
            .findFirst()
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        "Unsupported Parquet VALUE type for "
                            + path
                            + ": "
                            + typeName
                            + ". Expected one of "
                            + PATH_ONLY_TYPES));
    InternalSchema schema =
        InternalSchema.builder().name(path).dataType(type).isNullable(true).build();
    return partition
        .sourceField(InternalField.builder().name(path).schema(schema).build())
        .transformOptions(Collections.singletonMap(PATH_ONLY, true))
        .build();
  }

  public List<String> getListPartitionNamesFromFormatInput(String inputFormat) {
    return Arrays.stream(inputFormat.split("/"))
        .map(s -> s.split("=")[0])
        .collect(Collectors.toList());
  }

  public List<String> getListPartitionValuesFromFormatInput(String inputFormat) {
    return Arrays.stream(inputFormat.split("/"))
        .map(s -> s.split("=")[1])
        .collect(Collectors.toList());
  }

  @Override
  public Map<String, String> getPathToPartitionFieldFormat() {
    Map<String, String> pathToPartitionFieldFormat = new HashMap<>();

    partitionFieldSpecs.forEach(
        partitionFieldSpec -> {
          if (partitionFieldSpec.getTransformType() != PartitionTransformType.VALUE
              && partitionFieldSpec.getFormat() != null) {
            pathToPartitionFieldFormat.put(
                partitionFieldSpec.getSourceFieldPath(), partitionFieldSpec.getFormat());
          }
        });
    return pathToPartitionFieldFormat;
  }
}
