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
 
package org.apache.xtable.conversion;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.BiPredicate;

import lombok.Builder;
import lombok.NonNull;

import org.apache.xtable.delta.DeltaConversionTargetConfig;
import org.apache.xtable.hudi.HudiSourceConfig;
import org.apache.xtable.model.storage.TableFormat;
import org.apache.xtable.model.sync.SyncMode;
import org.apache.xtable.parquet.ParquetSourceConfig;

public class ConversionUtils {

  /** Builds an incremental sync from the table settings supplied by the caller. */
  @Builder(builderMethodName = "incrementalSync", builderClassName = "IncrementalSyncBuilder")
  private static ConversionConfig buildIncrementalConfig(
      String tableName,
      String basePath,
      String dataPath,
      String[] namespace,
      CatalogConfig catalogConfig,
      String sourceFormat,
      String partitionSpec,
      List<String> targetFormats,
      Map<String, Map<String, String>> targetProperties,
      @NonNull BiPredicate<String, String> formatMatches,
      boolean useDeltaKernel) {
    SourceTable source =
        SourceTable.builder()
            .name(tableName)
            .basePath(basePath)
            .dataPath(dataPath)
            .namespace(namespace)
            .catalogConfig(catalogConfig)
            .formatName(sourceFormat)
            .additionalProperties(sourceProperties(sourceFormat, partitionSpec))
            .build();
    List<TargetTable> targets =
        buildTargetTables(source, targetFormats, targetProperties, formatMatches);
    if (useDeltaKernel) {
      for (TargetTable target : targets) {
        target
            .getAdditionalProperties()
            .setProperty(DeltaConversionTargetConfig.USE_KERNEL, Boolean.TRUE.toString());
      }
    }
    return ConversionConfig.builder()
        .sourceTable(source)
        .targetTables(targets)
        .syncMode(SyncMode.INCREMENTAL)
        .build();
  }

  private static Properties sourceProperties(String sourceFormat, String partitionSpec) {
    Properties properties = new Properties();
    if (partitionSpec != null) {
      String key =
          TableFormat.PARQUET.equals(sourceFormat)
              ? ParquetSourceConfig.PARTITION_FIELD_SPEC_CONFIG
              : HudiSourceConfig.PARTITION_FIELD_SPEC_CONFIG;
      properties.setProperty(key, partitionSpec);
    }
    return properties;
  }

  /**
   * Builds targets in the requested order. The caller's format comparison applies only to path
   * selection; format names and property keys keep their original case.
   */
  public static List<TargetTable> buildTargetTables(
      SourceTable source,
      List<String> targetFormats,
      Map<String, Map<String, String>> targetProperties,
      BiPredicate<String, String> formatMatches) {
    List<TargetTable> targets = new ArrayList<>(targetFormats.size());
    for (String format : targetFormats) {
      Properties properties = new Properties();
      if (targetProperties != null) {
        properties.putAll(targetProperties.getOrDefault(format, Collections.emptyMap()));
      }
      // Hudi resolves partitions relative to its base path. The source data path defaults to
      // the table root when no separate data directory is configured.
      String basePath =
          formatMatches.test(TableFormat.HUDI, format)
              ? source.getDataPath()
              : source.getBasePath();
      targets.add(
          TargetTable.builder()
              .name(source.getName())
              .basePath(basePath)
              .namespace(source.getNamespace() == null ? null : source.getNamespace().clone())
              .catalogConfig(source.getCatalogConfig())
              .formatName(format)
              .additionalProperties(properties)
              .build());
    }
    return targets;
  }

  public static SourceTable convertToSourceTable(TargetTable table) {
    return new SourceTable(
        table.getName(),
        table.getFormatName(),
        table.getBasePath(),
        table.getBasePath(),
        table.getNamespace(),
        table.getCatalogConfig(),
        table.getAdditionalProperties());
  }
}
