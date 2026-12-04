# THIS REPOSITORY IS NOT MAINTAINED AS THE CODE HAS BEEN DONATED TO THE UPSTREAM APACHE ICEBERG PROJECT
Please visit the [Documentation](https://iceberg.apache.org/docs/nightly/kafka-connect/) or find the current maintained source code [here](https://github.com/apache/iceberg/tree/main/kafka-connect)

# Apache Iceberg Sink Connector
The Apache Iceberg Sink Connector for Kafka Connect is a sink connector for writing data from Kafka into Iceberg tables.

# Features
* Commit coordination for centralized Iceberg commits
* Exactly-once delivery semantics
* Multi-table fan-out
* Row mutations (update/delete rows), upsert mode
* Automatic table creation and schema evolution
* Field name mapping via Iceberg’s column mapping functionality

## S3 Tables PutRows write mode

The connector automatically uses the S3 Tables PutRows API for an **append-only**
destination when `iceberg.catalog.uri` is an AWS S3 Tables Iceberg REST endpoint and
automatic schema evolution is disabled. It recognizes endpoints of
the form `https://s3tables.<region>.amazonaws.com/iceberg` (also `.com.cn`, and an
optional trailing slash). Other endpoints, including custom proxies and VPC endpoint
hostnames, continue to use the regular Iceberg writer. PutRows uses the same static or
dynamic table routing and Iceberg record conversion, and sends newline-delimited JSON
in bounded batches. The connector logs the selected path at startup.

```json
{
  "iceberg.tables": "gamedb.game_logs",
  "iceberg.catalog.type": "rest",
  "iceberg.catalog.uri": "https://s3tables.us-east-1.amazonaws.com/iceberg",
  "iceberg.catalog.warehouse": "arn:aws:s3tables:us-east-1:123456789012:bucket/example-bucket",
  "iceberg.catalog.rest.sigv4-enabled": "true",
  "iceberg.catalog.rest.signing-name": "s3tables",
  "iceberg.catalog.rest.signing-region": "us-east-1",
  "iceberg.s3tables.batch.max-bytes": "4194304",
  "iceberg.s3tables.batch.max-rows": "5000"
}
```

The connector retains the regular Iceberg writer for CDC, upsert, automatic schema
evolution, or a configured Iceberg branch. Set
`iceberg.s3tables.put-rows.enabled=false` to retain that writer for any S3 Tables
workload, including when Iceberg's coordinated exactly-once processing is required.
This optional setting defaults to `true`; no write-mode setting is needed.

Set `iceberg.s3tables.table-bucket-arn` if the bucket ARN is not supplied as
`iceberg.catalog.warehouse`. It must identify the same bucket as the catalog. PutRows
uses the AWS SDK default credentials chain and the region in the bucket ARN. It looks up
the table ARN with `GetTable`, then uses PutRows; the caller needs `s3tables:GetTable`,
`s3tables:GetTableData`, `s3tables:PutTableData`, `s3tables:GetTableMetadataLocation`
and `s3tables:UpdateTableMetadataLocation`. SSE-KMS tables additionally require a key
policy allowing the PutRows service principal to use the key. See the AWS PutRows setup
documentation for the applicable policy and regional availability.

The maximum configurable batch is 50 MiB and 500,000 rows. A row larger than the
configured byte limit fails the task; increase the limit up to 50 MiB where necessary.
The connector sends each Connect `put` batch synchronously, and Connect may commit the
source offsets only after all its PutRows requests have succeeded. A successful PutRows
response means the service has durably accepted the rows, not that an Iceberg snapshot
is already queryable. Use `GetChannel` and a query to monitor the subsequent table commit.

**Automatic selection changes delivery to at least once.** Retrying an ambiguous request, restarting before offset
commit, or failing partway through a multi-table batch can duplicate accepted rows.
PutRows does not deduplicate and there is no atomic transaction with Kafka offsets.
Use a stable event key and downstream deduplication if duplicates are unacceptable.
This mode does not use the connector's control topic, sink-managed offset group, or
Iceberg snapshot offset checkpoints. When switching an existing connector, plan the
cutover explicitly: the Kafka Connect group offset may differ from the Iceberg sink's
control group offset. Reset or initialize the Connect group only after recording and
reconciling both positions; otherwise the switch can replay or skip records.

PutRows only appends. Existing schemas must match the input; automatic table creation
is supported, but automatic schema evolution uses the regular writer. JSON map keys
must be primitive Iceberg types; tombstones are ignored
as in the regular writer. An absent dynamic destination fails the batch rather than
silently dropping the record. Schema changes need to be coordinated with the service's
buffered rows, as described in the AWS PutRows documentation. The existing record
converter ignores source fields absent from the table schema when schema evolution is
disabled; review the table schema before starting the connector.

# Installation
The Apache Iceberg Sink Connector is under active development, with early access builds available under
[Releases](https://github.com/tabular-io/iceberg-kafka-connect/releases). You can build the connector
zip archive yourself by running:
```bash
./gradlew -xtest clean build
```
The zip archive will be found under `./kafka-connect-runtime/build/distributions`.

# Configuration

| Property                                   | Description                                                                                                      |
|--------------------------------------------|------------------------------------------------------------------------------------------------------------------|
| iceberg.tables                             | Comma-separated list of destination tables                                                                       |
| iceberg.tables.dynamic-enabled             | Set to `true` to route to a table specified in `routeField` instead of using `routeRegex`, default is `false`    |
| iceberg.tables.route-field                 | For multi-table fan-out, the name of the field used to route records to tables                                   |
| iceberg.tables.default-commit-branch       | Default branch for commits, main is used if not specified                                                        |
| iceberg.tables.default-id-columns          | Default comma-separated list of columns that identify a row in tables (primary key)                              |
| iceberg.tables.default-partition-by        | Default comma-separated list of partition fields to use when creating tables                                     |
| iceberg.tables.default-row-mutation-mode   | How CDC and upsert row changes are committed, `merge-on-read` (default) or `copy-on-write`, see below            |
| iceberg.tables.cdc-field                   | Name of the field containing the CDC operation, `I`, `U`, or `D`, default is none                                |
| iceberg.tables.upsert-mode-enabled         | Set to `true` to enable upsert mode, default is `false`                                                          |
| iceberg.tables.auto-create-enabled         | Set to `true` to automatically create destination tables, default is `false`                                     |
| iceberg.tables.evolve-schema-enabled       | Set to `true` to add any missing record fields to the table schema, default is `false`                           |
| iceberg.tables.schema-force-optional       | Set to `true` to set columns as optional during table create and evolution, default is `false` to respect schema |
| iceberg.tables.schema-case-insensitive     | Set to `true` to look up table columns by case-insensitive name, default is `false` for case-sensitive           |
| iceberg.tables.auto-create-props.*         | Properties set on new tables during auto-create                                                                  |
| iceberg.tables.write-props.*               | Properties passed through to Iceberg writer initialization, these take precedence                                |
| iceberg.table.\<table name\>.commit-branch | Table-specific branch for commits, use `iceberg.tables.default-commit-branch` if not specified                   |
| iceberg.table.\<table name\>.row-mutation-mode | Table-specific row mutation mode, use `iceberg.tables.default-row-mutation-mode` if not specified           |
| iceberg.table.\<table name\>.id-columns    | Comma-separated list of columns that identify a row in the table (primary key)                                   |
| iceberg.table.\<table name\>.partition-by  | Comma-separated list of partition fields to use when creating the table                                          |
| iceberg.table.\<table name\>.route-regex   | The regex used to match a record's `routeField` to a table                                                       |
| iceberg.control.topic                      | Name of the control topic, default is `control-iceberg`                                                          |
| iceberg.control.group-id                   | Name of the consumer group to store offsets, default is `cg-control-<connector name>`                            |
| iceberg.control.commit.interval-ms         | Commit interval in msec, default is 300,000 (5 min)                                                              |
| iceberg.control.commit.timeout-ms          | Commit timeout interval in msec, default is 30,000 (30 sec)                                                      |
| iceberg.control.commit.threads             | Number of threads to use for commits, default is (cores * 2)                                                     |
| iceberg.catalog                            | Name of the catalog, default is `iceberg`                                                                        |
| iceberg.catalog.*                          | Properties passed through to Iceberg catalog initialization                                                      |
| iceberg.hadoop-conf-dir                    | If specified, Hadoop config files in this directory will be loaded                                               |
| iceberg.hadoop.*                           | Properties passed through to the Hadoop configuration                                                            |
| iceberg.kafka.*                            | Properties passed through to control topic Kafka client initialization                                           |

If `iceberg.tables.dynamic-enabled` is `false` (the default) then you must specify `iceberg.tables`. If
`iceberg.tables.dynamic-enabled` is `true` then you must specify `iceberg.tables.route-field` which will
contain the name of the table. Enabling `iceberg.tables.upsert-mode-enabled` will cause all appends to be
preceded by an equality delete. Both CDC and upsert mode require an Iceberg V2 table with identity fields
defined.

## Row mutation modes (merge-on-read and copy-on-write)

When CDC (`iceberg.tables.cdc-field`) or upsert mode (`iceberg.tables.upsert-mode-enabled`) is enabled,
the row mutation mode controls how updates and deletes are committed. Append-only writes are not affected.

* `merge-on-read` (default, unchanged behavior): the coordinator commits the new data files together with
  equality delete files for the changed keys and position delete files for rows replaced within the same
  batch, using a single row delta. Readers apply the deletes at read time.
* `copy-on-write`: the coordinator reads every live data file of the target branch that contains a changed
  key, writes its remaining rows to new data files and replaces it, and commits the new rows, with a single
  overwrite. No delete files are committed. Position deletes and deletion vectors scoped to a replaced file
  are removed with it.

**Choosing the mode.** The mode is only selected by connector configuration. The precedence is
`iceberg.table.<table name>.row-mutation-mode`, then `iceberg.tables.default-row-mutation-mode`, then
`merge-on-read`. Values are case-insensitive, invalid values fail the connector configuration.

**Relationship to `write.delete.mode`, `write.update.mode` and `write.merge.mode`.** These Iceberg table
properties tell engines such as Spark how to run `DELETE`, `UPDATE` and `MERGE`. The connector does not read
them to choose its mode, so changing a table property never silently changes how the connector writes. If a
table has one of these properties set to a different mode than the connector, the workers log a warning.
To make other engines use the same mode for tables created by the connector, set the property with
`iceberg.tables.auto-create-props.*`, for example:

```
"iceberg.tables.default-row-mutation-mode": "copy-on-write",
"iceberg.tables.auto-create-props.write.delete.mode": "copy-on-write",
"iceberg.tables.auto-create-props.write.update.mode": "copy-on-write",
"iceberg.tables.auto-create-props.write.merge.mode": "copy-on-write",
"iceberg.tables.auto-create-props.format-version": "2"
```

`auto-create-props` only sets table properties when a table is created; it has no effect on the connector mode.

**Semantics.** The mode is applied when the coordinator commits, and in copy-on-write mode the workers
also track keys across partitions, see below. The mode of a table can be changed by updating the connector
configuration and restarting it. Existing equality deletes, position deletes and deletion vectors are applied
when a file is rewritten.

* In copy-on-write mode a key identifies one row in the whole table. An update or delete replaces the rows
  of the key in all partitions and all partition specs of the table, so updates that move a key to another
  partition and tables with evolved partition specs are supported. The remaining rows of a rewritten file
  keep their partition and spec. Within one commit interval, a worker remembers which partition holds the
  latest row of each key, so a change after a partition move replaces that row, and an insert of a key that
  the worker already wrote replaces the earlier row.
* Merge-on-read behavior is unchanged: its equality deletes only apply to data files of the same partition
  spec and partition, so an update that moves a key to another partition, or rows in files of an older
  partition spec, can leave the old row in place. Use copy-on-write, or partition only by columns derived
  from the identifier columns (for example `bucket(id, 16)`), if keys can move between partitions.
* On format version 3 tables, rows carried over into a rewritten file keep their `_row_id` and
  `_last_updated_sequence_number`. Updated rows get new row IDs, as with merge-on-read.

**Ordering and key affinity.** The connector does not know a global source order. The coordinator only
knows the order of the results of one worker task (one producer writing to one control topic partition),
which is the order in which that worker consumed its records. Copy-on-write therefore requires that **all
changes of a key come from one source topic partition**, for example because the CDC source uses the
primary key as the Kafka record key, and that the topic is not repartitioned while the connector runs.
Results of one worker are applied in order, including the several results a worker sends when it flushes
for schema evolution.

Before it rewrites any existing data file, the coordinator rejects the copy-on-write commit of a table, and
commits no snapshot for that table, when:

* a key is changed by results of more than one worker producer in the same commit, because their order is
  unknown. This happens if the key affinity requirement is violated. It can also happen after a task restart
  or rebalance, if results sent before the restart were not committed yet and the same key changed again
  after the restart.
* a result contains an equality delete for a key in one partition and a row of the same key in another
  partition, and was not written by a copy-on-write worker. This can only happen for results written
  before the mode was changed from merge-on-read.
* equality delete files of one commit use different equality fields.

A rejected table commit is retried, and rejected again, on every commit cycle. The error names the table
and key. It needs manual resolution; changing the mode to merge-on-read commits the pending results, but
with the merge-on-read semantics described above, which may not be correct for the conflicting key.

What a rejected (or otherwise failed) table commit means for the connector state:

* **Table snapshot:** no snapshot is committed to the rejected table, so its snapshot summary, including
  the stored control-topic offsets, is unchanged.
* **Buffered responses:** the coordinator keeps the worker responses (`DataWritten` events) in memory and
  includes them in the next commit cycle.
* **Control-topic consumer offsets:** the coordinator only commits the offsets of its control-topic
  consumer group after the commits of all tables in the cycle succeeded, so it does not advance them. After
  a coordinator restart the responses are read again from the control topic.
* **Source topic offsets:** these are not held back. A worker sends its responses and its source offsets
  to the control group (`iceberg.control.group-id`) in one Kafka transaction when it answers a commit
  request, and then also commits them to the Kafka Connect consumer group, before the coordinator commits
  any table. The source records are not read again; their changes exist only in the durable control-topic
  events and the files the workers wrote.
* **Other tables:** tables are committed concurrently, so other tables of the same cycle may already have
  committed snapshots. On the next cycle their responses are skipped using the control-topic offsets stored
  in their snapshot summaries.
* **Files:** the workers' data and delete files for the pending responses exist in table storage, but are not
  referenced by the rejected table until a commit succeeds.

**Commits, conflicts and retries.** The overwrite validates from the snapshot it was planned from and fails
if a concurrent commit added data files that may contain a changed key, added deletes for a replaced file,
or removed a replaced file (for example compaction). The data files rewritten by the failed attempt are
deleted, the worker results are kept, and the next commit cycle plans again from the latest snapshot. If
the commit state is unknown, nothing is deleted; the next cycle skips results that were already committed
using the control-topic offsets stored in the snapshot summary, as in merge-on-read.

**Requirements and rejected cases.** Copy-on-write fails with an error, instead of writing, for:

* tables with format version 1,
* tables without identifier fields or `id-columns`,
* format version 3 tables that use a data file format other than Parquet.

**Limitations and costs.**

* The coordinator reads and rewrites the affected files during the commit. Files are pruned using the
  column statistics and partitions of the changed keys (`int`, `long`, `string` and `uuid` key columns, up to
  100,000 distinct values per column). Random keys prune poorly, so many files may be read. Keys of other
  types are not used for pruning and every file is checked. The same filter is used for conflict detection,
  so a broad filter also makes conflicts with concurrent writers more likely.
* The changed keys of a commit are held in memory by the coordinator.
* Large rewrites take longer than a merge-on-read commit. The coordinator does not poll the control topic
  while committing, so you may need to raise `iceberg.kafka.max.poll.interval.ms` for very large tables.
* The intermediate delete files the workers write, and new data files that were rewritten before commit,
  are not referenced by the table. Remove them with the orphan file cleanup of your engine.
* Rewritten files are not sorted by the table sort order.
* To check ordering, the coordinator reads the key columns of all new data files of a commit, and keeps
  the keys of the commit in memory.

## Kafka configuration

By default the connector will attempt to use Kafka client config from the worker properties for connecting to
the control topic. If that config cannot be read for some reason, Kafka client settings
can be set explicitly using `iceberg.kafka.*` properties.

### Source topic offsets

Source topic offsets are stored in two different consumer groups. The first is the sink-managed consumer
group defined by the `iceberg.control.group-id` property. The second is the Kafka Connect managed
consumer group which is named `connect-<connector name>` by default. The sink-managed consumer
group is used by the sink to achieve exactly-once processing. The Kafka Connect consumer group is
only used as a fallback if the sink-managed consumer group is missing. To reset the offsets,
both consumer groups need to be reset.

### Message format

Messages should be converted to a struct or map using the appropriate Kafka Connect converter.

## Catalog configuration

The `iceberg.catalog.*` properties are required for connecting to the Iceberg catalog. The core catalog
types are included in the default distribution, including REST, Glue, DynamoDB, Hadoop, Nessie,
JDBC, and Hive. JDBC drivers are not included in the default distribution, so you will need to include
those if needed. When using a Hive catalog, you can use the distribution that includes the Hive metastore client,
otherwise you will need to include that yourself.

To set the catalog type, you can set `iceberg.catalog.type` to `rest`, `hive`, or `hadoop`. For other
catalog types, you need to instead set `iceberg.catalog.catalog-impl` to the name of the catalog class.

### REST example
```
"iceberg.catalog.type": "rest",
"iceberg.catalog.uri": "https://catalog-service",
"iceberg.catalog.credential": "<credential>",
"iceberg.catalog.warehouse": "<warehouse>",
```

### Hive example
NOTE: Use the distribution that includes the HMS client (or include the HMS client yourself). Use `S3FileIO` when
using S3 for storage (the default is `HadoopFileIO` with `HiveCatalog`).
```
"iceberg.catalog.type": "hive",
"iceberg.catalog.uri": "thrift://hive:9083",
"iceberg.catalog.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
"iceberg.catalog.warehouse": "s3a://bucket/warehouse",
"iceberg.catalog.client.region": "us-east-1",
"iceberg.catalog.s3.access-key-id": "<AWS access>",
"iceberg.catalog.s3.secret-access-key": "<AWS secret>",
```

### Glue example
```
"iceberg.catalog.catalog-impl": "org.apache.iceberg.aws.glue.GlueCatalog",
"iceberg.catalog.warehouse": "s3a://bucket/warehouse",
"iceberg.catalog.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
```

### Nessie example
```
"iceberg.catalog.catalog-impl": "org.apache.iceberg.nessie.NessieCatalog",
"iceberg.catalog.uri": "http://localhost:19120/api/v1",
"iceberg.catalog.ref": "main",
"iceberg.catalog.warehouse": "s3a://bucket/warehouse",
"iceberg.catalog.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
```

### Notes
Depending on your setup, you may need to also set `iceberg.catalog.s3.endpoint`, `iceberg.catalog.s3.staging-dir`,
or `iceberg.catalog.s3.path-style-access`. See the [Iceberg docs](https://iceberg.apache.org/docs/latest/) for
full details on configuring catalogs.

## Azure ADLS configuration example

When using ADLS, Azure requires the passing of AZURE_CLIENT_ID, AZURE_TENANT_ID, and AZURE_CLIENT_SECRET for its Java SDK. If you're running Kafka Connect in a container, be sure to inject those values as environment variables. See the [Azure Identity Client library for Java](https://learn.microsoft.com/en-us/java/api/overview/azure/identity-readme?view=azure-java-stable) for more information.

An example of these would be:
```
AZURE_CLIENT_ID=e564f687-7b89-4b48-80b8-111111111111
AZURE_TENANT_ID=95f2f365-f5b7-44b1-88a1-111111111111
AZURE_CLIENT_SECRET="XXX"
```
Where the CLIENT_ID is the Application ID of a registered application under [App Registrations](https://portal.azure.com/#view/Microsoft_AAD_RegisteredApps/ApplicationsListBlade), the TENANT_ID is from your [Azure Tenant Properties](https://portal.azure.com/#view/Microsoft_AAD_IAM/TenantProperties.ReactView), and the CLIENT_SECRET is created within the "Certificates & Secrets" section, under "Manage" after choosing your specific App Registration. You might have to choose "Client secrets" in the middle panel and the "+" in front of "New client secret" to generate one. Be sure to set this variable to the Value and not the Id.
It's also important that the App Registration is granted the Role Assignment "Storage Blob Data Contributor" in your Storage Account's Access Control (IAM), or it won't be able to write new files there.

Then, within the Connector's configuration, you'll want to include the following:

```
"iceberg.catalog.type": "rest",
"iceberg.catalog.uri": "https://catalog:8181",
"iceberg.catalog.warehouse": "abfss://storage-container-name@storageaccount.dfs.core.windows.net/warehouse",
"iceberg.catalog.io-impl": "org.apache.iceberg.azure.adlsv2.ADLSFileIO",
"iceberg.catalog.include-credentials": "true"
```

Where `storage-container-name` is the container name within your Azure Storage Account, `/warehouse` is the location within that container where your Apache Iceberg files will be written by default (or if iceberg.tables.auto-create-enabled=true), and the `include-credentials` parameter passes along the Azure Java client credentials along. This will configure the Iceberg Sink connector to connect to the REST catalog implementation at `iceberg.catalog.uri` to obtain the required Connection String for the ADLSv2 client

## Google GCS configuration example

```
"iceberg.catalog.type": "rest",
"iceberg.catalog.uri": "https://catalog:8181",
"iceberg.catalog.warehouse": "gs://bucket-name/warehouse",
"iceberg.catalog.io-impl": "org.apache.iceberg.google.gcs.GCSFileIO"
```

## Hadoop configuration

When using HDFS or Hive, the sink will initialize the Hadoop configuration. First, config files
from the classpath are loaded. Next, if `iceberg.hadoop-conf-dir` is specified, config files
are loaded from that location. Finally, any `iceberg.hadoop.*` properties from the sink config are
applied. When merging these, the order of precedence is sink config > config dir > classpath.

# Examples

## Initial setup

### Source topic
This assumes the source topic already exists and is named `events`.

### Control topic
If your Kafka cluster has `auto.create.topics.enable` set to `true` (the default), then the control topic will be automatically created. If not, then you will need to create the topic first. The default topic name is `control-iceberg`:
```bash
bin/kafka-topics  \
  --command-config command-config.props \
  --bootstrap-server ${CONNECT_BOOTSTRAP_SERVERS} \
  --create \
  --topic control-iceberg \
  --partitions 1
```
*NOTE: Clusters running on Confluent Cloud have `auto.create.topics.enable` set to `false` by default.*

### Iceberg catalog configuration
Configuration properties with the prefix `iceberg.catalog.` will be passed to Iceberg catalog initialization.
See the [Iceberg docs](https://iceberg.apache.org/docs/latest/) for details on how to configure
a particular catalog.

## Single destination table
This example writes all incoming records to a single table.

### Create the destination table
```sql
CREATE TABLE default.events (
    id STRING,
    type STRING,
    ts TIMESTAMP,
    payload STRING)
PARTITIONED BY (hours(ts))
```

### Connector config
This example config connects to a Iceberg REST catalog.
```json
{
"name": "events-sink",
"config": {
    "connector.class": "io.tabular.iceberg.connect.IcebergSinkConnector",
    "tasks.max": "2",
    "topics": "events",
    "iceberg.tables": "default.events",
    "iceberg.catalog.type": "rest",
    "iceberg.catalog.uri": "https://localhost",
    "iceberg.catalog.credential": "<credential>",
    "iceberg.catalog.warehouse": "<warehouse name>"
    }
}
```

## Multi-table fan-out, static routing
This example writes records with `type` set to `list` to the table `default.events_list`, and
writes records with `type` set to `create` to the table `default.events_create`. Other records
will be skipped.

### Create two destination tables
```sql
CREATE TABLE default.events_list (
    id STRING,
    type STRING,
    ts TIMESTAMP,
    payload STRING)
PARTITIONED BY (hours(ts));

CREATE TABLE default.events_create (
    id STRING,
    type STRING,
    ts TIMESTAMP,
    payload STRING)
PARTITIONED BY (hours(ts));
```

### Connector config
```json
{
"name": "events-sink",
"config": {
    "connector.class": "io.tabular.iceberg.connect.IcebergSinkConnector",
    "tasks.max": "2",
    "topics": "events",
    "iceberg.tables": "default.events_list,default.events_create",
    "iceberg.tables.route-field": "type",
    "iceberg.table.default.events_list.route-regex": "list",
    "iceberg.table.default.events_create.route-regex": "create",
    "iceberg.catalog.type": "rest",
    "iceberg.catalog.uri": "https://localhost",
    "iceberg.catalog.credential": "<credential>",
    "iceberg.catalog.warehouse": "<warehouse name>"
    }
}
```

## Multi-table fan-out, dynamic routing
This example writes to tables with names from the value in the `db_table` field. If a table with
the name does not exist, then the record will be skipped. For example, if the record's `db_table`
field is set to `default.events_list`, then the record is written to the `default.events_list` table.

### Create two destination tables
See above for creating two tables.

### Connector config
```json
{
"name": "events-sink",
"config": {
    "connector.class": "io.tabular.iceberg.connect.IcebergSinkConnector",
    "tasks.max": "2",
    "topics": "events",
    "iceberg.tables.dynamic-enabled": "true",
    "iceberg.tables.route-field": "db_table",
    "iceberg.catalog.type": "rest",
    "iceberg.catalog.uri": "https://localhost",
    "iceberg.catalog.credential": "<credential>",
    "iceberg.catalog.warehouse": "<warehouse name>"
    }
}
```

## Change data capture
This example applies inserts, updates, and deletes based on the value of a field in the record.
For example, if the `_cdc_op` field is set to `I` then the record is inserted, if `U` then it is
upserted, and if `D` then it is deleted. This requires that the table be in Iceberg v2 format.
The Iceberg identifier field(s) are used to identify a row, if that is not set for the table,
then the `iceberg.tables.default-id-columns` or `iceberg.table.\<table name\>.id-columns`configuration
can be set instead. CDC can be combined with multi-table fan-out.

### Create the destination table
See above for creating the table

### Connector config
```json
{
"name": "events-sink",
"config": {
    "connector.class": "io.tabular.iceberg.connect.IcebergSinkConnector",
    "tasks.max": "2",
    "topics": "events",
    "iceberg.tables": "default.events",
    "iceberg.tables.cdc-field": "_cdc_op",
    "iceberg.catalog.type": "rest",
    "iceberg.catalog.uri": "https://localhost",
    "iceberg.catalog.credential": "<credential>",
    "iceberg.catalog.warehouse": "<warehouse name>"
    }
}
```

## Resources

* [Running IcebergSinkConnector locally](https://github.com/wuerike/kafka-iceberg-streaming)
