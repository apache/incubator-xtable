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
 
package org.apache.xtable.spark;

import java.util.Locale;
import java.util.Map;

import lombok.extern.log4j.Log4j2;

import org.apache.hadoop.conf.Configuration;

import com.google.common.base.Strings;

import org.apache.xtable.conversion.ConversionConfig;
import org.apache.xtable.conversion.ConversionController;
import org.apache.xtable.conversion.ConversionSourceProvider;
import org.apache.xtable.conversion.ConversionUtils;
import org.apache.xtable.delta.DeltaConversionSourceProvider;
import org.apache.xtable.hudi.HudiConversionSourceProvider;
import org.apache.xtable.iceberg.IcebergConversionSourceProvider;
import org.apache.xtable.kernel.DeltaKernelConversionSourceProvider;
import org.apache.xtable.model.storage.TableFormat;
import org.apache.xtable.model.sync.SyncResult;
import org.apache.xtable.paimon.PaimonConversionSourceProvider;
import org.apache.xtable.parquet.ParquetConversionSourceProvider;

/**
 * Runs an incremental {@link ConversionController#sync} for a {@link TableSyncSpec}. The sync falls
 * back to a full snapshot when an incremental sync is not safe, so it is safe to call after every
 * write.
 */
@Log4j2
public class XTableSyncService {

  /** Runs a single sync for the given spec, returning the per-format results. */
  public Map<String, SyncResult> sync(TableSyncSpec spec, Configuration hadoopConf) {
    ConversionConfig conversionConfig = buildConversionConfig(spec);
    ConversionSourceProvider<?> sourceProvider =
        sourceProviderFor(spec.getSourceFormat(), spec.isUseDeltaKernel());
    sourceProvider.init(hadoopConf);

    log.info(
        "Running XTable sync for table {} ({} -> {}) at {}",
        spec.getKey(),
        spec.getSourceFormat(),
        spec.getTargets(),
        spec.getBasePath());
    return new ConversionController(hadoopConf).sync(conversionConfig, sourceProvider);
  }

  // package-private for unit testing
  static ConversionConfig buildConversionConfig(TableSyncSpec spec) {
    return ConversionUtils.incrementalSync()
        .tableName(spec.getKey())
        .basePath(spec.getBasePath())
        .dataPath(Strings.emptyToNull(spec.getDataPath()))
        .namespace(spec.getNamespace())
        .sourceFormat(spec.getSourceFormat())
        .partitionSpec(Strings.emptyToNull(spec.getPartitionSpec()))
        .targetFormats(spec.getTargets())
        .targetProperties(spec.getTargetProperties())
        .formatMatches(String::equalsIgnoreCase)
        .useDeltaKernel(spec.isUseDeltaKernel())
        .build();
  }

  private static ConversionSourceProvider<?> sourceProviderFor(
      String sourceFormat, boolean useDeltaKernel) {
    switch (sourceFormat.toUpperCase(Locale.ROOT)) {
      case TableFormat.HUDI:
        return new HudiConversionSourceProvider();
      case TableFormat.DELTA:
        // The default delta-core reader is Spark-3.4-only; the Kernel reader is Spark-free.
        return useDeltaKernel
            ? new DeltaKernelConversionSourceProvider()
            : new DeltaConversionSourceProvider();
      case TableFormat.ICEBERG:
        return new IcebergConversionSourceProvider();
      case TableFormat.PAIMON:
        return new PaimonConversionSourceProvider();
      case TableFormat.PARQUET:
        return new ParquetConversionSourceProvider();
      default:
        throw new UnsupportedOperationException(
            "Unsupported source format for spark-runtime sync: " + sourceFormat);
    }
  }
}
