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
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.fasterxml.jackson.databind.exc.InvalidFormatException;

import org.apache.xtable.conversion.CatalogConfig;
import org.apache.xtable.conversion.TargetTable;
import org.apache.xtable.delta.DeltaConversionSourceConfig;
import org.apache.xtable.hudi.HudiSourceConfig;
import org.apache.xtable.parquet.ParquetSourceConfig;
import org.apache.xtable.utilities.RunSync.DatasetConfig;
import org.apache.xtable.utilities.RunSync.TableFormatConverters;
import org.apache.xtable.utilities.RunSync.TableFormatConverters.ConversionConfig;

class TestRunSync {

  @Test
  public void testMain() {
    String filePath = TestRunSync.class.getClassLoader().getResource("my_config.yaml").getPath();
    String[] args = new String[] {"--datasetConfig", filePath};
    Assertions.assertDoesNotThrow(
        () -> RunSync.main(args), "RunSync.main() threw an unexpected exception.");
  }

  @Test
  public void testGetDatasetConfigWithNonExistentFile() {
    URL resourceUrl = TestRunSync.class.getClassLoader().getResource("my_config1.yaml");
    Assertions.assertNull(resourceUrl, "Config file not found in classpath");
  }

  @Test
  public void testGetDatasetConfigWithValidYAML() throws IOException {
    String filePath = TestRunSync.class.getClassLoader().getResource("my_config.yaml").getPath();
    DatasetConfig config = RunSync.getDatasetConfig(filePath);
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

    List<TargetTable> targetTables =
        RunSync.targetTableBuilder(
            datasetConfig.getDatasets().get(0), null, Arrays.asList(HUDI, DELTA));

    // a Hudi target sits at the data path, other targets at the table root
    Assertions.assertEquals("file:///tmp/warehouse/people/data", targetTables.get(0).getBasePath());
    Assertions.assertEquals("file:///tmp/warehouse/people", targetTables.get(1).getBasePath());
    Properties hudiProperties = new Properties();
    hudiProperties.setProperty("xtable.hudi.target.secondary.index.column", "email");
    Assertions.assertEquals(hudiProperties, targetTables.get(0).getAdditionalProperties());
    Assertions.assertEquals(new Properties(), targetTables.get(1).getAdditionalProperties());
  }

  @Test
  public void testAllowUnsupportedDeletionVectorsSourceProperty() {
    DatasetConfig.Table table =
        DatasetConfig.Table.builder().allowUnsupportedDeletionVectors("true").build();

    Properties sourceProperties = RunSync.sourceProperties(DELTA, table);

    Assertions.assertEquals(
        "true",
        sourceProperties.getProperty(
            DeltaConversionSourceConfig.ALLOW_UNSUPPORTED_DELETION_VECTORS));
  }

  @ParameterizedTest
  @CsvSource({
    "true, true",
    "TRUE, true",
    "'\"true\"', true",
    "false, false",
    "FALSE, false",
    "'\"false\"', false"
  })
  public void testAllowUnsupportedDeletionVectorsAcceptsBooleanLiterals(
      String configuredValue, String expected) throws IOException {
    DatasetConfig config =
        RunSync.YAML_MAPPER.readValue(
            "datasets:\n  - allowUnsupportedDeletionVectors: " + configuredValue,
            DatasetConfig.class);

    Properties sourceProperties = RunSync.sourceProperties(DELTA, config.getDatasets().get(0));

    Assertions.assertEquals(
        expected,
        sourceProperties.getProperty(
            DeltaConversionSourceConfig.ALLOW_UNSUPPORTED_DELETION_VECTORS));
  }

  @ParameterizedTest
  @ValueSource(strings = {"ture", "yes", "on", "1", "no", "off", "0"})
  public void testAllowUnsupportedDeletionVectorsRejectsInvalidValues(String invalidValue) {
    InvalidFormatException exception =
        Assertions.assertThrows(
            InvalidFormatException.class,
            () ->
                RunSync.YAML_MAPPER.readValue(
                    "datasets:\n  - allowUnsupportedDeletionVectors: " + invalidValue,
                    DatasetConfig.class));

    Assertions.assertTrue(exception.getPathReference().contains("allowUnsupportedDeletionVectors"));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "datasets:\n  - tableName: test",
        "datasets:\n  - allowUnsupportedDeletionVectors: null"
      })
  public void testAllowUnsupportedDeletionVectorsAllowsMissingAndNullValues(String yaml)
      throws IOException {
    DatasetConfig config = RunSync.YAML_MAPPER.readValue(yaml, DatasetConfig.class);
    DatasetConfig.Table table = config.getDatasets().get(0);

    Assertions.assertNull(table.getAllowUnsupportedDeletionVectors());
    Assertions.assertNull(
        RunSync.sourceProperties(DELTA, table)
            .getProperty(DeltaConversionSourceConfig.ALLOW_UNSUPPORTED_DELETION_VECTORS));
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
    Map<String, ConversionConfig> tfConverters = converters.getTableFormatConverters();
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
    Map<String, ConversionConfig> tfConverters = converters.getTableFormatConverters();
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
    DatasetConfig.Table table = DatasetConfig.Table.builder().partitionSpec("region:VALUE").build();
    Properties parquet = RunSync.sourceProperties(PARQUET, table);
    Assertions.assertEquals(
        "region:VALUE", parquet.getProperty(ParquetSourceConfig.PARTITION_FIELD_SPEC_CONFIG));
    Assertions.assertNull(parquet.getProperty(HudiSourceConfig.PARTITION_FIELD_SPEC_CONFIG));

    Properties hudi = RunSync.sourceProperties(HUDI, table);
    Assertions.assertEquals(
        "region:VALUE", hudi.getProperty(HudiSourceConfig.PARTITION_FIELD_SPEC_CONFIG));
    Assertions.assertNull(hudi.getProperty(ParquetSourceConfig.PARTITION_FIELD_SPEC_CONFIG));

    Assertions.assertTrue(
        RunSync.sourceProperties(PARQUET, DatasetConfig.Table.builder().build()).isEmpty());
  }
}
