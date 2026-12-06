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
 
package org.apache.xtable.utilities;

import static org.apache.iceberg.BaseMetastoreTableOperations.METADATA_LOCATION_PROP;
import static org.apache.iceberg.BaseMetastoreTableOperations.TABLE_TYPE_PROP;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import lombok.SneakyThrows;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import org.apache.hudi.common.model.HoodieTableType;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.xtable.GenericTable;
import org.apache.xtable.TestIcebergTable;
import org.apache.xtable.TestJavaHudiTable;
import org.apache.xtable.catalog.TableFormatUtils;
import org.apache.xtable.conversion.ExternalCatalogConfig;
import org.apache.xtable.conversion.SourceTable;
import org.apache.xtable.model.catalog.CatalogTableIdentifier;
import org.apache.xtable.model.storage.CatalogType;
import org.apache.xtable.spi.extractor.CatalogConversionSource;
import org.apache.xtable.testutil.ITTestUtils;
import org.apache.xtable.utilities.RunCatalogSync.DatasetConfig;
import org.apache.xtable.utilities.RunCatalogSync.DatasetConfig.SourceTableIdentifier;
import org.apache.xtable.utilities.RunCatalogSync.DatasetConfig.StorageIdentifier;
import org.apache.xtable.utilities.RunCatalogSync.DatasetConfig.TableIdentifier;
import org.apache.xtable.utilities.RunCatalogSync.DatasetConfig.TargetTableIdentifier;

// The tests share the call counts of TestCatalogSyncImpl.
@Execution(ExecutionMode.SAME_THREAD)
public class ITRunCatalogSync {

  private static final List<String> EXPECTED_FUNCTION_CALLS =
      Arrays.asList(
          "hasDatabase",
          "createDatabase",
          "getTable",
          "getStorageLocation",
          "createTable",
          "getCatalogId");

  @Test
  void testCatalogSync(@TempDir Path tempDir) throws Exception {
    String tableName = "test-table";
    try (GenericTable table =
        TestJavaHudiTable.forStandardSchema(
            tableName, tempDir, null, HoodieTableType.COPY_ON_WRITE)) {
      table.insertRows(20);
      File configFile = writeConfigFile(tempDir, table, tableName);
      String[] args = new String[] {"-catalogConfig", configFile.getPath()};
      // The calls are counted across tests, so count the ones this sync makes.
      Map<String, Integer> callsBefore =
          new HashMap<>(ITTestUtils.TestCatalogSyncImpl.getFunctionCalls());
      RunCatalogSync.main(args);
      validateTargetMetadataIsPresent(table.getBasePath());
      Map<String, Integer> functionCalls = ITTestUtils.TestCatalogSyncImpl.getFunctionCalls();
      EXPECTED_FUNCTION_CALLS.forEach(
          (function ->
              Assertions.assertEquals(
                  2, functionCalls.get(function) - callsBefore.getOrDefault(function, 0))));
    }
  }

  @Test
  void testCatalogSyncOfIcebergTableInMetastoreCatalog(@TempDir Path tempDir) throws Exception {
    String tableName = "metastore_table";
    String tableLocation = tempDir.resolve(tableName).toUri().toString();
    Configuration hadoopConf = new Configuration();
    Table table =
        new HadoopTables(hadoopConf)
            .create(
                new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                PartitionSpec.unpartitioned(),
                tableLocation);
    // The sync reads only the table's metadata, so the data files do not need to exist.
    table.newAppend().appendFile(newDataFile(tableLocation, 20)).commit();
    table.newAppend().appendFile(newDataFile(tableLocation, 10)).commit();
    // AWS Glue and Hive keep the current metadata file in the catalog and no version hint.
    String metadataLocation = TestIcebergTable.moveToMetastoreCatalogLayout(table, hadoopConf);
    File configFile =
        writeMetastoreCatalogConfigFile(tempDir, tableName, tableLocation, metadataLocation);

    RunCatalogSync.main(new String[] {"-catalogConfig", configFile.getPath()});

    // RunCatalogSync logs a failed sync and returns, so check the Delta table it should write.
    Assertions.assertEquals(30, getDeltaRecordCount(tableLocation));
  }

  private static DataFile newDataFile(String tableLocation, long recordCount) {
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath(tableLocation + "/data/" + UUID.randomUUID() + ".parquet")
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(1024)
        .withRecordCount(recordCount)
        .build();
  }

  private static File writeMetastoreCatalogConfigFile(
      Path tempDir, String tableName, String tableLocation, String metadataLocation)
      throws IOException {
    Map<String, String> catalogProperties = new HashMap<>();
    catalogProperties.put(MetastoreCatalogConversionSource.TABLE_NAME, tableName);
    catalogProperties.put(MetastoreCatalogConversionSource.TABLE_LOCATION, tableLocation);
    catalogProperties.put(METADATA_LOCATION_PROP, metadataLocation);
    DatasetConfig config =
        DatasetConfig.builder()
            .sourceCatalog(
                ExternalCatalogConfig.builder()
                    .catalogId("source-catalog-1")
                    .catalogConversionSourceImpl(MetastoreCatalogConversionSource.class.getName())
                    .catalogProperties(catalogProperties)
                    .build())
            .targetCatalogs(
                Collections.singletonList(
                    ExternalCatalogConfig.builder()
                        .catalogId("target-catalog-1")
                        .catalogSyncClientImpl(ITTestUtils.TestCatalogSyncImpl.class.getName())
                        .build()))
            .datasets(
                Collections.singletonList(
                    DatasetConfig.Dataset.builder()
                        .sourceCatalogTableIdentifier(
                            SourceTableIdentifier.builder()
                                .tableIdentifier(
                                    TableIdentifier.builder()
                                        .hierarchicalId("database-1." + tableName)
                                        .build())
                                .build())
                        .targetCatalogTableIdentifiers(
                            Collections.singletonList(
                                TargetTableIdentifier.builder()
                                    .catalogId("target-catalog-1")
                                    .tableFormat("DELTA")
                                    .tableIdentifier(
                                        TableIdentifier.builder()
                                            .hierarchicalId("database-1." + tableName)
                                            .build())
                                    .build()))
                        .build()))
            .build();
    File configFile = tempDir.resolve("metastore-catalog-config.yaml").toFile();
    RunSync.YAML_MAPPER.writeValue(configFile, config);
    return configFile;
  }

  @SneakyThrows
  private static long getDeltaRecordCount(String basePath) {
    Path deltaLogPath =
        Paths.get(new org.apache.hadoop.fs.Path(basePath).toUri().getPath(), "_delta_log");
    ObjectMapper mapper = new ObjectMapper();
    long numRecords = 0;
    try (Stream<Path> files = Files.list(deltaLogPath)) {
      for (Path commit :
          files.filter(p -> p.toString().endsWith(".json")).collect(Collectors.toList())) {
        for (String line : Files.readAllLines(commit)) {
          JsonNode add = mapper.readTree(line).get("add");
          if (add != null) {
            numRecords += mapper.readTree(add.get("stats").asText()).get("numRecords").asLong();
          }
        }
      }
    }
    return numRecords;
  }

  /**
   * Turns the catalog entry of an Iceberg table into a source table the way {@code
   * GlueCatalogConversionSource} and {@code HMSCatalogConversionSource} do: the table location, and
   * the catalog's table parameters, which hold the current metadata file.
   */
  public static class MetastoreCatalogConversionSource implements CatalogConversionSource {
    static final String TABLE_NAME = "test.table.name";
    static final String TABLE_LOCATION = "test.table.location";

    private final Map<String, String> catalogProperties;

    public MetastoreCatalogConversionSource(
        ExternalCatalogConfig catalogConfig, Configuration configuration) {
      this.catalogProperties = catalogConfig.getCatalogProperties();
    }

    @Override
    public SourceTable getSourceTable(CatalogTableIdentifier tableIdentifier) {
      Map<String, String> parameters = new HashMap<>();
      parameters.put(TABLE_TYPE_PROP, "ICEBERG");
      parameters.put(METADATA_LOCATION_PROP, catalogProperties.get(METADATA_LOCATION_PROP));
      String tableFormat = TableFormatUtils.getTableFormat(parameters);
      String tableLocation = catalogProperties.get(TABLE_LOCATION);
      Properties tableProperties = new Properties();
      tableProperties.putAll(parameters);
      return SourceTable.builder()
          .name(catalogProperties.get(TABLE_NAME))
          .basePath(tableLocation)
          .dataPath(TableFormatUtils.getTableDataLocation(tableFormat, tableLocation, parameters))
          .formatName(tableFormat)
          .additionalProperties(tableProperties)
          .build();
    }

    @Override
    public String getCatalogType() {
      return "METASTORE_TEST";
    }

    @Override
    public void init(ExternalCatalogConfig catalogConfig, Configuration configuration) {}
  }

  private static File writeConfigFile(Path tempDir, GenericTable table, String tableName)
      throws IOException {
    DatasetConfig config =
        DatasetConfig.builder()
            .sourceCatalog(
                ExternalCatalogConfig.builder()
                    .catalogId("source-catalog-1")
                    .catalogType(CatalogType.STORAGE)
                    .build())
            .targetCatalogs(
                Collections.singletonList(
                    ExternalCatalogConfig.builder()
                        .catalogId("target-catalog-1")
                        .catalogSyncClientImpl(ITTestUtils.TestCatalogSyncImpl.class.getName())
                        .build()))
            .datasets(
                Collections.singletonList(
                    DatasetConfig.Dataset.builder()
                        .sourceCatalogTableIdentifier(
                            SourceTableIdentifier.builder()
                                .storageIdentifier(
                                    StorageIdentifier.builder()
                                        .tableBasePath(table.getBasePath())
                                        .tableName(tableName)
                                        .tableFormat("HUDI")
                                        .build())
                                .build())
                        .targetCatalogTableIdentifiers(
                            Arrays.asList(
                                TargetTableIdentifier.builder()
                                    .catalogId("target-catalog-1")
                                    .tableFormat("DELTA")
                                    .tableIdentifier(
                                        TableIdentifier.builder()
                                            .hierarchicalId("database-1.table-1")
                                            .build())
                                    .build(),
                                TargetTableIdentifier.builder()
                                    .catalogId("target-catalog-1")
                                    .tableFormat("ICEBERG")
                                    .tableIdentifier(
                                        TableIdentifier.builder()
                                            .hierarchicalId("catalog-2.database-2.table-2")
                                            .build())
                                    .build()))
                        .build()))
            .build();
    File configFile = new File(tempDir + "config.yaml");
    RunSync.YAML_MAPPER.writeValue(configFile, config);
    return configFile;
  }

  @SneakyThrows
  private void validateTargetMetadataIsPresent(String basePath) {
    Path icebergMetadataPath = Paths.get(URI.create(basePath + "/metadata"));
    long icebergMetadataFiles =
        Files.list(icebergMetadataPath).filter(p -> p.toString().endsWith("metadata.json")).count();
    Assertions.assertEquals(3, icebergMetadataFiles);
    Path deltaMetadataPath = Paths.get(URI.create(basePath + "/_delta_log"));
    long deltaMetadataFiles =
        Files.list(deltaMetadataPath).filter(p -> p.toString().endsWith(".json")).count();
    Assertions.assertEquals(1, deltaMetadataFiles);
  }
}
