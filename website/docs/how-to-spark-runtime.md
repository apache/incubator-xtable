---
sidebar_position: 3
title: "Run an XTable sync on Apache Spark"
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Run an XTable sync on Apache Spark

`xtable-spark-runtime` is a runtime jar that runs an Apache XTable™ (Incubating) sync on an Apache
Spark cluster. As with any XTable sync, no data files are rewritten — the sync reads the source
table's metadata and writes the target format's metadata alongside the data that is already there.

The jar is meant to be dropped into a Spark job you already run, so you don't need a separate
process or a separate cluster to keep a table interoperable across formats.

## Getting the jar

The jar is published to Maven Central as
`org.apache.xtable:xtable-spark-runtime_2.12:0.5.0-incubating`. Download it once:

```shell md title="shell"
curl -O https://repo1.maven.org/maven2/org/apache/xtable/xtable-spark-runtime_2.12/0.5.0-incubating/xtable-spark-runtime_2.12-0.5.0-incubating.jar
```

Every engine dependency is `provided`, so the jar is about 4 MB and reuses the Hudi, Iceberg and
Delta libraries your cluster already has. See the [Downloads](/releases/downloads) page for the
full list of releases.

From 0.5.0, the jar is built against Hudi 1.2.x, so a sync with a Hudi source or target needs the
Hudi 1.2.x Spark bundle on the classpath. Hudi 1.2.x reads tables written by Hudi 0.14.x, 0.15.x
and 1.0.x without upgrading them. Use the 0.4.0 jar on a cluster that has to stay on Hudi 0.14.x.
The 0.4.0 jar does not work with Hudi 0.15.x or later: a sync with a Hudi source fails with
`NoSuchMethodError` ([#941](https://github.com/apache/incubator-xtable/issues/941)).

## Adding the sync to a Spark job

This is what the jar is for. Your job already writes a table in one format, and you want that same
table to be interoperable with the others as soon as the write finishes.

Add the jar to the `spark-submit` you already use, alongside your application jar:

```shell md title="shell"
$SPARK_HOME/bin/spark-submit \
  --jars xtable-spark-runtime_2.12-0.5.0-incubating.jar \
  --class com.example.OrdersJob \
  orders-job.jar
```

Then call `XTableSyncService` after your write. You describe the table with a `TableSyncSpec` and
hand it the session's Hadoop configuration:

<Tabs
groupId="language"
defaultValue="scala"
values={[
{ label: 'Scala', value: 'scala', },
{ label: 'Java', value: 'java', },
]}
>
<TabItem value="scala">

```scala md title="OrdersJob.scala"
import java.util.{Arrays => JArrays}
import org.apache.xtable.spark.{TableSyncSpec, XTableSyncService}

val basePath = "s3://example-warehouse/db/orders"

// the write your job already does
df.write.format("hudi").options(hudiOptions).mode("append").save(basePath)

// the one call you add
new XTableSyncService().sync(
  TableSyncSpec.builder()
    .key("orders")
    .basePath(basePath)
    .sourceFormat("HUDI")
    .targets(JArrays.asList("ICEBERG", "DELTA"))
    .build(),
  spark.sparkContext.hadoopConfiguration)
```

</TabItem>
<TabItem value="java">

```java md title="OrdersJob.java"
import java.util.Arrays;
import org.apache.xtable.spark.TableSyncSpec;
import org.apache.xtable.spark.XTableSyncService;

String basePath = "s3://example-warehouse/db/orders";

// the write your job already does
df.write().format("hudi").options(hudiOptions).mode("append").save(basePath);

// the one call you add
new XTableSyncService()
    .sync(
        TableSyncSpec.builder()
            .key("orders")
            .basePath(basePath)
            .sourceFormat("HUDI")
            .targets(Arrays.asList("ICEBERG", "DELTA"))
            .build(),
        spark.sparkContext().hadoopConfiguration());
```

</TabItem>
</Tabs>

On Spark 3.5, add `.useDeltaKernel(true)` before `.build()` in either example. See
[Spark version support](#spark-version-support) for the required Delta Kernel jars.

To compile against these classes, add the same Maven coordinates to your build with `provided`
scope.

The sync runs incrementally and tracks its own watermark in the target's sync metadata, falling
back to a full snapshot whenever an incremental sync isn't safe — the first run, for example. That
makes it safe to call after every write.

:::note Tables are addressed by path
The runtime jar identifies tables by path rather than through a catalog, so there is no equivalent
of the `RunSync` Iceberg catalog config (`-i`) yet. When a table's data files don't sit directly
under `basePath`, set `dataPath` to wherever they do, because that's the location each target
writes its metadata to. Iceberg tables often end up at `<basePath>/data`, but nothing in Iceberg
requires it — `write.data.path` and object-storage layouts can put data files anywhere — so check
where your table actually writes.
:::

:::tip Runnable example
[`demo/spark-runtime`](https://github.com/apache/incubator-xtable/tree/main/demo/spark-runtime) is
a complete job that syncs both directions and verifies the row counts.
:::

## Running a sync as its own job

The jar also ships a `spark-submit` entry point, which is the equivalent of `RunSync` for this
bundle. Pass the jar as the application jar rather than with `--jars`:

```shell md title="shell"
$SPARK_HOME/bin/spark-submit \
  --class org.apache.xtable.spark.XTableSparkSync \
  --master 'local[*]' \
  xtable-spark-runtime_2.12-0.5.0-incubating.jar \
  --basepath /path/to/hudi_table \
  --sourceformat HUDI \
  --targets ICEBERG,DELTA
```

To sync several tables in one submit, use `--datasetconfig`. It takes the same YAML that `RunSync`
uses, so an existing config works unchanged, and unlike `RunSync` the config itself may live on
cloud storage:

```yaml md title="my_config.yaml"
sourceFormat: HUDI
targetFormats:
  - DELTA
  - ICEBERG
datasets:
  -
    tableBasePath: s3://tpc-ds-datasets/1GB/hudi/call_center
    tableDataPath: s3://tpc-ds-datasets/1GB/hudi/call_center/data
    tableName: call_center
    namespace: my.db
  -
    tableBasePath: s3://tpc-ds-datasets/1GB/hudi/catalog_sales
    tableName: catalog_sales
    partitionSpec: cs_sold_date_sk:VALUE
  -
    tableBasePath: s3://hudi/multi-partition-dataset
    tableName: multi_partition_dataset
    partitionSpec: time_millis:DAY:yyyy-MM-dd,type:VALUE
```

```shell md title="shell"
$SPARK_HOME/bin/spark-submit \
  --class org.apache.xtable.spark.XTableSparkSync \
  xtable-spark-runtime_2.12-0.5.0-incubating.jar \
  --datasetconfig my_config.yaml
```

`--datasetconfig` and `--basepath` are mutually exclusive — pass one or the other.

A table entry can also set `targetProperties`, keyed by target format, for example the
[secondary index settings](how-to-index#building-the-index-with-a-sync-job) of a Hudi target.

| Option | Description |
| --- | --- |
| `--basepath` | Base path of the source table. |
| `--sourceformat` | Source format: `HUDI`, `ICEBERG`, `DELTA`, `PAIMON` or `PARQUET`. |
| `--targets` | Comma-separated target formats, for example `ICEBERG,DELTA`. |
| `--datasetconfig` | Path to a YAML config listing several tables. May be local or on cloud storage. |
| `--datapath` | Path to the data files, when it differs from the base path. |
| `--tablename` | Table name. Defaults to the last segment of the base path. |
| `--namespace` | Dot-separated table namespace. |
| `--partitionspec` | Partition field spec of a Hudi or Parquet source, for example `level:VALUE`. |
| `--usedeltakernel` | Force Delta Kernel for a Delta source or target. |
| `--help` | Print the usage text. |

## Hudi targets

A sync to a Hudi target writes the Hudi commit with Hudi's Java client by default, and the Hudi
Spark bundle doesn't include it. When the sync has a Hudi target, do one of these:

- Add `org.apache.hudi:hudi-java-client:1.2.1` to the classpath, next to the Hudi Spark bundle.
- Use Hudi's Spark client, which the bundle includes, by setting
  `xtable.hudi.target.execution.engine: spark` in the `targetProperties` of each table in
  `--datasetconfig`, or in the `targetProperties` of the `TableSyncSpec`.

Without either, the sync fails with
`NoClassDefFoundError: org/apache/hudi/client/common/HoodieJavaEngineContext`. See
[Hudi](/docs/features-and-limitations#hudi) for the other Hudi target properties.

## Supported formats

Paimon and Parquet are read-only sources; XTable does not write either format as a target.

| Source ↓ / Target → | Hudi | Iceberg | Delta |
| --- | :---: | :---: | :---: |
| **Hudi** | – | ✅ | ✅ |
| **Iceberg** | ✅ | – | ✅ |
| **Delta** | ✅ | ✅ | – |
| **Paimon** | ✅ | ✅ | ✅ |
| **Parquet** | ✅ | ✅ | ✅ |

## Spark version support

Converting to and from Hudi and Iceberg doesn't require Spark at all, so those run on any of the
Spark versions below. Delta is the only engine whose implementation depends on the Spark version:

| Spark version | Hudi and Iceberg | Delta implementation |
| --- | :---: | --- |
| 3.4.x | ✅ | `delta-core` |
| 3.5.x and newer | ✅ | [Delta Kernel](https://docs.delta.io/latest/delta-kernel.html) |

The `delta-core` implementation doesn't run on Spark 3.5. On 3.5 and newer, `XTableSparkSync`
routes a Delta source or target through Delta Kernel with no flag needed. `XTableSyncService`
doesn't check the Spark version, so for a job that calls it with a Delta source or target on Spark
3.5, we recommend setting `.useDeltaKernel(true)` on the `TableSyncSpec`. A Delta target can also
select Kernel with `xtable.delta.target.use_kernel` set to `true` in its `targetProperties`, but a
Delta source only reads the spec flag. To use Kernel on Spark 3.4 as well, pass `--usedeltakernel`
to `XTableSparkSync`, or set `.useDeltaKernel(true)` on the `TableSyncSpec`.

Delta Kernel is not part of the Delta Spark jars. When the sync uses Kernel, add
`io.delta:delta-kernel-api:4.0.0` and `io.delta:delta-kernel-defaults:4.0.0` to the classpath, or
the sync fails with `NoClassDefFoundError: io/delta/kernel/engine/Engine`.

## Running on AWS Glue

From 0.5.0, the jar is built against Hudi 1.2.x, and a sync job with a Hudi source or target uses
Hudi 1.2.x. AWS Glue 5.1 includes Hudi 1.0.2, and Glue documents how to
[use a different Hudi version](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-etl-format-hudi.html)
in a job. For the sync job:

- Pass the XTable jar and `hudi-spark3.5-bundle_2.12` 1.2.x with `--extra-jars`.
- Set `--user-jars-first` to `true`.
- Leave `hudi` out of `--datalake-formats`, so that Glue does not add its own Hudi jars.

```text md title="Glue job parameters"
--extra-jars       s3://<bucket>/jars/xtable-spark-runtime_2.12-0.5.0-incubating.jar,s3://<bucket>/jars/hudi-spark3.5-bundle_2.12-1.2.1.jar
--user-jars-first  true
--conf             spark.serializer=org.apache.spark.serializer.KryoSerializer
```

The sync also needs the Iceberg or Delta libraries for its targets, as it does on any other Spark
cluster, and a sync to a Hudi target needs the setup in [Hudi targets](#hudi-targets). Your other Glue jobs can keep writing the table with the Hudi version they already use,
because Hudi 1.2.x reads tables written by Hudi 0.15.x and 1.0.x without upgrading them.

## Next steps

- See the [Quickstart](/docs/how-to) for an end-to-end interoperability walkthrough.
- See [Apache Spark](/docs/spark) for the options each format needs when you query a synced table.
- See [Installation](/docs/setup) if you'd rather build the project from source.
