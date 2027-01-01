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

import java.util.Properties;

import lombok.Value;

/**
 * Configuration of the Iceberg source format for the sync process, read from the source table's
 * additional properties.
 */
@Value
public class IcebergConversionSourceConfig {
  /**
   * Allows the sync to continue when data files store a column under a name other than the one the
   * table uses now. Defaults to {@code false}, so the sync fails instead of producing targets that
   * return wrong values for that column.
   */
  public static final String ALLOW_RENAMED_COLUMNS = "xtable.iceberg.source.allow_renamed_columns";

  boolean allowRenamedColumns;

  public static IcebergConversionSourceConfig fromProperties(Properties properties) {
    boolean allowRenamedColumns =
        properties != null
            && Boolean.parseBoolean(
                properties.getProperty(ALLOW_RENAMED_COLUMNS, Boolean.FALSE.toString()));
    return new IcebergConversionSourceConfig(allowRenamedColumns);
  }
}
