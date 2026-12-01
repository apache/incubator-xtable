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
 
package org.apache.xtable;

import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;

import lombok.Getter;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;

import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;

import org.apache.xtable.iceberg.IcebergCatalogConfig;
import org.apache.xtable.iceberg.IcebergTableManager;

/**
 * Settings of the Iceberg pluggable table format for one Hudi table. The table config keeps only
 * what belongs to the table: {@code hoodie.table.format=ICEBERG} and the Iceberg format version the
 * table is created with, {@value #FORMAT_VERSION}. The catalog and the namespace can change on the
 * table, so as in Iceberg they are settings of the job, taken from the Hadoop configuration (in
 * Spark, under {@code spark.hadoop.}): the catalog from {@code xtable.iceberg.catalog.}, without
 * which the Iceberg metadata is kept at the Hudi base path, and the namespace from {@value
 * #HADOOP_NAMESPACE}. The Iceberg table is named after the Hudi table.
 *
 * <p>A table the format creates gets the format version from the table config, else {@value
 * #DEFAULT_FORMAT_VERSION}; an existing table keeps its version.
 */
@Getter
public class IcebergFormatConfig {
  public static final String PREFIX = "hoodie.table.format.iceberg.";
  public static final String FORMAT_VERSION = PREFIX + "format.version";

  public static final String HADOOP_PREFIX = "xtable.iceberg.catalog.";
  public static final String HADOOP_CATALOG_NAME = HADOOP_PREFIX + "name";
  public static final String HADOOP_CATALOG_IMPL = HADOOP_PREFIX + "impl";
  public static final String HADOOP_CATALOG_OPTION_PREFIX = HADOOP_PREFIX + "option.";
  /** Dot separated namespace of the Iceberg table, for example {@code db} or {@code a.b}. */
  public static final String HADOOP_NAMESPACE = "xtable.iceberg.namespace";

  static final String DEFAULT_CATALOG_NAME = "iceberg";
  static final int DEFAULT_FORMAT_VERSION = 3;

  /** Null when the Iceberg metadata is kept at the Hudi base path. */
  private final IcebergCatalogConfig catalogConfig;

  /** Null when the table is not in a namespace. */
  private final String[] namespace;

  private final int formatVersion;

  private IcebergFormatConfig(
      IcebergCatalogConfig catalogConfig, String[] namespace, int formatVersion) {
    this.catalogConfig = catalogConfig;
    this.namespace = namespace;
    this.formatVersion = formatVersion;
  }

  public static IcebergFormatConfig of(HoodieTableMetaClient metaClient) {
    return of(
        metaClient.getTableConfig().getProps(),
        (Configuration) metaClient.getStorageConf().unwrap());
  }

  /**
   * @param tableConfig the table's {@code hoodie.properties}
   * @param hadoopConf the source of the catalog and the namespace; may be null
   * @throws IllegalArgumentException when the table config holds a {@value #PREFIX} key other than
   *     {@value #FORMAT_VERSION}, or the format version is not 2 or 3
   */
  public static IcebergFormatConfig of(Properties tableConfig, Configuration hadoopConf) {
    requireNoJobSettings(tableConfig);
    String namespace = hadoopConf == null ? null : hadoopConf.get(HADOOP_NAMESPACE);
    return new IcebergFormatConfig(
        catalogConfig(hadoopConf),
        namespace == null || namespace.isEmpty() ? null : namespace.split("\\."),
        formatVersion(tableConfig));
  }

  /**
   * Hudi copies every write option under {@code hoodie.table.format.} into {@code
   * hoodie.properties} when it creates the table. A catalog setting passed that way would be kept
   * with the table yet never read, and the table would be written without its catalog, so it is
   * refused.
   */
  private static void requireNoJobSettings(Properties tableConfig) {
    for (String key : tableConfig.stringPropertyNames()) {
      if (!key.startsWith(PREFIX) || key.equals(FORMAT_VERSION)) {
        continue;
      }
      String setting = key.substring(PREFIX.length());
      String instead;
      if (setting.startsWith("catalog.") || setting.equals("namespace")) {
        String hadoopKey = "xtable.iceberg." + setting;
        instead =
            String.format(
                "set %s in the Hadoop configuration instead (spark.hadoop.%s in Spark)",
                hadoopKey, hadoopKey);
      } else {
        instead = "it has no effect";
      }
      throw new IllegalArgumentException(
          String.format(
              "%s is set in hoodie.properties of table %s, but the Iceberg table format keeps only"
                  + " %s there: %s. Remove it from the write options; a table created with it has"
                  + " to have it removed from hoodie.properties",
              key,
              tableConfig.getProperty(HoodieTableConfig.NAME.key(), ""),
              FORMAT_VERSION,
              instead));
    }
  }

  private static int formatVersion(Properties tableConfig) {
    String version = tableConfig.getProperty(FORMAT_VERSION);
    if (version == null) {
      return DEFAULT_FORMAT_VERSION;
    }
    String trimmed = version.trim();
    if (!trimmed.equals("2") && !trimmed.equals("3")) {
      throw new IllegalArgumentException(
          String.format("The Iceberg format version must be 2 or 3 but is %s", version));
    }
    return Integer.parseInt(trimmed);
  }

  private static IcebergCatalogConfig catalogConfig(Configuration hadoopConf) {
    if (hadoopConf == null || hadoopConf.get(HADOOP_CATALOG_IMPL) == null) {
      return null;
    }
    return catalogConfig(
        hadoopConf.get(HADOOP_CATALOG_NAME),
        hadoopConf.get(HADOOP_CATALOG_IMPL),
        new HashMap<>(hadoopConf.getPropsWithPrefix(HADOOP_CATALOG_OPTION_PREFIX)));
  }

  private static IcebergCatalogConfig catalogConfig(
      String name, String impl, Map<String, String> options) {
    return IcebergCatalogConfig.builder()
        .catalogName(name == null ? DEFAULT_CATALOG_NAME : name)
        .catalogImpl(impl)
        .catalogOptions(options)
        .build();
  }

  public TableIdentifier tableIdentifier(String tableName) {
    return namespace == null
        ? TableIdentifier.of(tableName)
        : TableIdentifier.of(Namespace.of(namespace), tableName);
  }

  public boolean tableExists(IcebergTableManager tableManager, HoodieTableMetaClient metaClient) {
    return tableManager.tableExists(
        catalogConfig,
        tableIdentifier(metaClient.getTableConfig().getTableName()),
        metaClient.getBasePath().toString());
  }

  /**
   * @throws IllegalStateException when the catalog names a table at another location than the Hudi
   *     base path, as when two Hudi tables of the same name share a catalog and namespace
   */
  public Table getTable(IcebergTableManager tableManager, HoodieTableMetaClient metaClient) {
    String basePath = metaClient.getBasePath().toString();
    TableIdentifier identifier = tableIdentifier(metaClient.getTableConfig().getTableName());
    Table table = tableManager.getTable(catalogConfig, identifier, basePath);
    if (catalogConfig != null && !sameLocation(table.location(), basePath)) {
      throw new IllegalStateException(
          String.format(
              "Iceberg table %s in catalog %s is located at %s, not at the Hudi base path %s, so it"
                  + " belongs to another Hudi table; give each Hudi table its own name or namespace"
                  + " in the catalog",
              identifier, catalogConfig.getCatalogName(), table.location(), basePath));
    }
    return table;
  }

  /**
   * Compares the paths and authorities of two locations. A missing scheme matches any scheme, and
   * the S3 schemes match each other, since a catalog may record the location with another S3
   * filesystem's scheme than the writer uses.
   */
  static boolean sameLocation(String location, String basePath) {
    URI first = new Path(location).toUri();
    URI second = new Path(basePath).toUri();
    return Objects.equals(trimTrailingSlash(first.getPath()), trimTrailingSlash(second.getPath()))
        && Objects.equals(first.getAuthority(), second.getAuthority())
        && compatibleSchemes(first.getScheme(), second.getScheme());
  }

  private static String trimTrailingSlash(String path) {
    return path.length() > 1 && path.endsWith("/") ? path.substring(0, path.length() - 1) : path;
  }

  private static boolean compatibleSchemes(String first, String second) {
    if (first == null || second == null || first.equalsIgnoreCase(second)) {
      return true;
    }
    return isS3(first) && isS3(second);
  }

  private static boolean isS3(String scheme) {
    return scheme.equalsIgnoreCase("s3")
        || scheme.equalsIgnoreCase("s3a")
        || scheme.equalsIgnoreCase("s3n");
  }
}
