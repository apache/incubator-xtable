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

import static org.apache.xtable.model.storage.TableFormat.DELTA;
import static org.apache.xtable.model.storage.TableFormat.HUDI;
import static org.apache.xtable.model.storage.TableFormat.ICEBERG;
import static org.apache.xtable.model.storage.TableFormat.PAIMON;
import static org.apache.xtable.model.storage.TableFormat.PARQUET;

import java.io.IOException;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.apache.xtable.conversion.CatalogConfig;
import org.apache.xtable.conversion.ConversionConfig;
import org.apache.xtable.conversion.SourceTable;
import org.apache.xtable.conversion.TargetTable;
import org.apache.xtable.hudi.HudiSourceConfig;
import org.apache.xtable.iceberg.IcebergCatalogConfig;
import org.apache.xtable.model.sync.SyncMode;
import org.apache.xtable.parquet.ParquetSourceConfig;
import org.apache.xtable.utilities.RunSync.DatasetConfig;
import org.apache.xtable.utilities.RunSync.TableFormatConverters;

class TestRunSync {

  private static String datasetConfigPath() throws URISyntaxException {
    return Paths.get(TestRunSync.class.getResource("/my_config.yaml").toURI()).toString();
  }

  @Test
  public void testMain() throws URISyntaxException {
    String[] args = new String[] {"--datasetConfig", datasetConfigPath()};
    Assertions.assertDoesNotThrow(
        () -> RunSync.main(args), "RunSync.main() threw an unexpected exception.");
  }

  @Test
  public void testGetDatasetConfigWithNonExistentFile() {
    URL resourceUrl = TestRunSync.class.getClassLoader().getResource("my_config1.yaml");
    Assertions.assertNull(resourceUrl, "Config file not found in classpath");
  }

  @Test
  public void testGetDatasetConfigWithValidYAML() throws IOException, URISyntaxException {
    DatasetConfig config = RunSync.getDatasetConfig(datasetConfigPath());
    // Assert
    Assertions.assertNotNull(config);
  }

  @Test
  public void testTargetTablesForEachFormat(@TempDir Path tempDir) throws IOException {
    Path configFile = tempDir.resolve("config.yaml");
    String config =
        "sourceFormat: ICEBERG\n"
            + "targetFormats:\n"
            + "  - HUDI\n"
            + "  - DELTA\n"
            + "datasets:\n"
            + "  - tableBasePath: /tmp/warehouse/people\n"
            + "    tableDataPath: /tmp/warehouse/people/data\n"
            + "    tableName: people\n"
            + "    targetProperties:\n"
            + "      HUDI:\n"
            + "        xtable.hudi.target.secondary.index.column: email\n";
    Files.write(configFile, config.getBytes(StandardCharsets.UTF_8));
    DatasetConfig datasetConfig = RunSync.getDatasetConfig(configFile.toString());

    ConversionConfig conversionConfig =
        RunSync.buildConversionConfig(
            datasetConfig.getDatasets().get(0),
            null,
            datasetConfig.getSourceFormat(),
            datasetConfig.getTargetFormats());

    Assertions.assertEquals(SyncMode.INCREMENTAL, conversionConfig.getSyncMode());
    Assertions.assertEquals(
        "file:///tmp/warehouse/people/data", conversionConfig.getSourceTable().getDataPath());
    // a Hudi target sits at the data path, other targets at the table root
    List<TargetTable> targetTables = conversionConfig.getTargetTables();
    Assertions.assertEquals("file:///tmp/warehouse/people/data", targetTables.get(0).getBasePath());
    Assertions.assertEquals("file:///tmp/warehouse/people", targetTables.get(1).getBasePath());
    Properties hudiProperties = new Properties();
    hudiProperties.setProperty("xtable.hudi.target.secondary.index.column", "email");
    Assertions.assertEquals(hudiProperties, targetTables.get(0).getAdditionalProperties());
    Assertions.assertEquals(new Properties(), targetTables.get(1).getAdditionalProperties());
  }

  @Test
  public void testSourceAndTargetsWithoutDataPathKeepCatalogAndNamespace() {
    CatalogConfig catalog =
        IcebergCatalogConfig.builder().catalogName("warehouse").catalogImpl("hadoop").build();
    DatasetConfig.Table table =
        DatasetConfig.Table.builder()
            .tableName("people")
            .tableBasePath("s3://warehouse/people")
            .namespace("org.sales")
            .build();

    ConversionConfig config =
        RunSync.buildConversionConfig(table, catalog, DELTA, Arrays.asList(HUDI, ICEBERG));
    SourceTable source = config.getSourceTable();
    Assertions.assertEquals(DELTA, source.getFormatName());
    Assertions.assertEquals("s3://warehouse/people", source.getDataPath());
    Assertions.assertArrayEquals(new String[] {"org", "sales"}, source.getNamespace());
    Assertions.assertSame(catalog, source.getCatalogConfig());

    List<TargetTable> targets = config.getTargetTables();
    for (TargetTable target : targets) {
      Assertions.assertEquals("people", target.getName());
      Assertions.assertEquals("s3://warehouse/people", target.getBasePath());
      Assertions.assertArrayEquals(new String[] {"org", "sales"}, target.getNamespace());
      Assertions.assertSame(catalog, target.getCatalogConfig());
    }
    targets.get(0).getNamespace()[1] = "other";
    targets.get(0).getAdditionalProperties().setProperty("only.hudi", "true");
    Assertions.assertEquals("sales", targets.get(1).getNamespace()[1]);
    Assertions.assertTrue(targets.get(1).getAdditionalProperties().isEmpty());
  }

  @Test
  public void testTargetDataPathRequiresExactHudiFormat() {
    DatasetConfig.Table table =
        DatasetConfig.Table.builder()
            .tableName("people")
            .tableBasePath("s3://warehouse/people")
            .tableDataPath("s3://warehouse/people/data")
            .build();

    List<TargetTable> targets =
        RunSync.buildConversionConfig(table, null, ICEBERG, Arrays.asList("hudi", HUDI))
            .getTargetTables();

    Assertions.assertEquals("s3://warehouse/people", targets.get(0).getBasePath());
    Assertions.assertEquals("s3://warehouse/people/data", targets.get(1).getBasePath());
  }

  /** Tests that the default hadoop configs are loaded. */
  @Test
  public void testLoadDefaultHadoopConfig() {
    Configuration conf;
    conf = new Configuration();
    String value = conf.get("fs.file.impl");
    Assertions.assertNull(value);

    conf = RunSync.loadHadoopConf(null);
    value = conf.get("fs.file.impl");
    Assertions.assertEquals("org.apache.hadoop.fs.LocalFileSystem", value);
  }

  /** Tests that the custom hadoop configs are loaded and can override defaults. */
  @Test
  public void testLoadCustomHadoopConfig() {
    Configuration conf;
    conf = new Configuration();
    String value = conf.get("fs.azure.account.oauth2.client.endpoint");
    Assertions.assertNull(value);

    // build a custom hadoop config
    String customXmlConfig =
        "<configuration>"
            + "  <property>"
            + "    <name>fs.file.impl</name>"
            + "    <value>override_default_value</value>"
            + "  </property>"
            + "  <property>"
            + "    <name>fs.azure.account.oauth2.client.endpoint</name>"
            + "    <value>https://login.microsoftonline.com/</value>"
            + "  </property>"
            + "</configuration>";

    conf = RunSync.loadHadoopConf(customXmlConfig.getBytes());
    value = conf.get("fs.file.impl");
    Assertions.assertEquals("override_default_value", value);
    value = conf.get("fs.azure.account.oauth2.client.endpoint");
    Assertions.assertEquals("https://login.microsoftonline.com/", value);
  }

  @Test
  public void testTableFormatConverterConfigDefault() throws IOException {
    TableFormatConverters converters = RunSync.loadTableFormatConversionConfigs(null);
    Map<String, TableFormatConverters.ConversionConfig> tfConverters =
        converters.getTableFormatConverters();
    Assertions.assertEquals(4, tfConverters.size());
    Assertions.assertNotNull(tfConverters.get(DELTA));
    Assertions.assertNotNull(tfConverters.get(HUDI));
    Assertions.assertNotNull(tfConverters.get(ICEBERG));
    Assertions.assertNotNull(tfConverters.get(PAIMON));

    Assertions.assertEquals(
        "org.apache.xtable.hudi.HudiConversionSourceProvider",
        tfConverters.get(HUDI).getConversionSourceProviderClass());
    Assertions.assertEquals(
        "org.apache.xtable.hudi.HudiConversionTarget",
        tfConverters.get(HUDI).getConversionTargetProviderClass());
    Assertions.assertEquals(
        "org.apache.xtable.iceberg.IcebergConversionTarget",
        tfConverters.get(ICEBERG).getConversionTargetProviderClass());
    Assertions.assertEquals(
        "org.apache.xtable.iceberg.IcebergConversionSourceProvider",
        tfConverters.get(ICEBERG).getConversionSourceProviderClass());
    Assertions.assertEquals(
        "org.apache.xtable.delta.DeltaConversionTarget",
        tfConverters.get(DELTA).getConversionTargetProviderClass());
    Assertions.assertEquals(
        "org.apache.xtable.delta.DeltaConversionSourceProvider",
        tfConverters.get(DELTA).getConversionSourceProviderClass());
    Assertions.assertEquals(
        "org.apache.xtable.paimon.PaimonConversionSourceProvider",
        tfConverters.get(PAIMON).getConversionSourceProviderClass());
  }

  @Test
  public void testTableFormatConverterCustom() throws IOException {
    String customConverters =
        "tableFormatConverters:\n"
            + "  HUDI:\n"
            + "    conversionSourceProviderClass: foo\n"
            + "  DELTA:\n"
            + "    configuration:\n"
            + "      spark.master: local[4]\n"
            + "      foo: bar\n"
            + "  NEW_FORMAT:\n"
            + "    conversionSourceProviderClass: bar\n";
    TableFormatConverters converters =
        RunSync.loadTableFormatConversionConfigs(customConverters.getBytes());
    Map<String, TableFormatConverters.ConversionConfig> tfConverters =
        converters.getTableFormatConverters();
    Assertions.assertEquals(5, tfConverters.size());

    Assertions.assertNotNull(tfConverters.get("NEW_FORMAT"));
    Assertions.assertEquals(
        "bar", tfConverters.get("NEW_FORMAT").getConversionSourceProviderClass());

    Assertions.assertEquals("foo", tfConverters.get(HUDI).getConversionSourceProviderClass());

    Map<String, String> deltaConfigs = tfConverters.get(DELTA).getConfiguration();
    Assertions.assertEquals(3, deltaConfigs.size());
    Assertions.assertEquals("local[4]", deltaConfigs.get("spark.master"));
    Assertions.assertEquals("bar", deltaConfigs.get("foo"));
  }

  @Test
  public void testIcebergCatalogConfig() throws IOException {
    String icebergConfig =
        "catalogImpl: org.apache.xtable.CatalogImpl\n"
            + "catalogName: test\n"
            + "catalogOptions: \n"
            + "  option1: value1\n"
            + "  option2: value2";
    CatalogConfig catalogConfig = RunSync.loadIcebergCatalogConfig(icebergConfig.getBytes());
    Assertions.assertEquals("org.apache.xtable.CatalogImpl", catalogConfig.getCatalogImpl());
    Assertions.assertEquals("test", catalogConfig.getCatalogName());
    Assertions.assertEquals(2, catalogConfig.getCatalogOptions().size());
    Assertions.assertEquals("value1", catalogConfig.getCatalogOptions().get("option1"));
    Assertions.assertEquals("value2", catalogConfig.getCatalogOptions().get("option2"));
  }

  @Test
  public void testPartitionSpecUsesSourceFormatKey() {
    Properties parquet = sourceProperties(PARQUET, "region:VALUE");
    Assertions.assertEquals(
        "region:VALUE", parquet.getProperty(ParquetSourceConfig.PARTITION_FIELD_SPEC_CONFIG));
    Assertions.assertNull(parquet.getProperty(HudiSourceConfig.PARTITION_FIELD_SPEC_CONFIG));

    Properties hudi = sourceProperties(HUDI, "region:VALUE");
    Assertions.assertEquals(
        "region:VALUE", hudi.getProperty(HudiSourceConfig.PARTITION_FIELD_SPEC_CONFIG));
    Assertions.assertNull(hudi.getProperty(ParquetSourceConfig.PARTITION_FIELD_SPEC_CONFIG));

    Assertions.assertTrue(sourceProperties(PARQUET, null).isEmpty());
    Assertions.assertEquals(
        "", sourceProperties(HUDI, "").getProperty(HudiSourceConfig.PARTITION_FIELD_SPEC_CONFIG));
  }

  private static Properties sourceProperties(String format, String partitionSpec) {
    DatasetConfig.Table table =
        DatasetConfig.Table.builder()
            .tableName("people")
            .tableBasePath("s3://warehouse/people")
            .partitionSpec(partitionSpec)
            .build();
    return RunSync.buildConversionConfig(table, null, format, Collections.singletonList(ICEBERG))
        .getSourceTable()
        .getAdditionalProperties();
  }

  @Test
  public void testSourceTableRejectsExplicitlyEmptyDataPath() {
    DatasetConfig.Table table =
        DatasetConfig.Table.builder()
            .tableName("people")
            .tableBasePath("s3://warehouse/people")
            .tableDataPath("")
            .build();

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> RunSync.buildConversionConfig(table, null, ICEBERG, Collections.singletonList(HUDI)));
  }
}
