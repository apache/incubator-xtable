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
 
package org.apache.xtable.hudi;

import static org.apache.hudi.hadoop.fs.HadoopFSUtils.getStorageConf;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.table.HoodieTableMetaClient;

/** Reproduction for issue 813: does Hudi's file system listing report _delta_log as a partition? */
public class TestDeltaLogPartitionListing {

  @TempDir Path tempDir;

  @Test
  void fileSystemListingIgnoresDeltaLogWithCheckpoints() throws Exception {
    String basePath = tempDir.toUri().toString();
    HoodieTableMetaClient metaClient = HudiTestUtil.initTableAndGetMetaClient(basePath, "year");

    // A real Hudi partition carries the partition marker.
    Path partition = Files.createDirectories(tempDir.resolve("year=2024"));
    Files.write(
        partition.resolve(".hoodie_partition_metadata"),
        "commitTime=001\npartitionDepth=1\n".getBytes());

    // A Delta log next to it, with a checkpoint parquet and JSON commits, but no Hudi marker.
    Path deltaLog = Files.createDirectories(tempDir.resolve("_delta_log"));
    Files.write(deltaLog.resolve("00000000000000000150.checkpoint.parquet"), new byte[] {1, 2, 3});
    Files.write(deltaLog.resolve("00000000000000000150.json"), "{}".getBytes());
    Files.write(deltaLog.resolve("_last_checkpoint"), "{}".getBytes());

    HoodieMetadataConfig metadataDisabled = HoodieMetadataConfig.newBuilder().enable(false).build();
    List<String> partitions =
        FSUtils.getAllPartitionPaths(
            new HoodieLocalEngineContext(getStorageConf(new Configuration())),
            metaClient,
            metadataDisabled);

    assertEquals(Collections.singletonList("year=2024"), partitions);
  }
}
