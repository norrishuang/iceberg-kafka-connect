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

### PutRows batching, concurrency and offset commits

Rows are converted on the task thread and buffered per destination table across Connect `put`
calls, so one request can contain rows of many Kafka polls. A table's batch is sent when it
reaches `iceberg.s3tables.batch.max-rows` or `iceberg.s3tables.batch.max-bytes`, before a row
would add a 1,001st distinct partition value (see below), when the table
state it was encoded with changes (schema refresh or recreated table), or when its oldest row is
older than `iceberg.s3tables.batch.linger-ms`; a background timer sends lingering batches even
when no more records arrive. Up to `iceberg.s3tables.max-in-flight-requests` requests run
concurrently per task, so rows of one table can be accepted out of order.

| Property | Default | Description |
|----------|---------|-------------|
| iceberg.s3tables.batch.max-bytes | 4194304 | Uncompressed payload bytes per request, at most 50 MiB |
| iceberg.s3tables.batch.max-rows | 5000 | Rows per request; values above 100,000 are capped at 100,000 |
| iceberg.s3tables.batch.linger-ms | 1000 | Approximate age after which a timer sends a partial batch; not a latency guarantee. 0 sends at the end of each `put` |
| iceberg.s3tables.max-in-flight-requests | 4 | Concurrent PutRows requests per task (1-32) |
| iceberg.s3tables.buffer.max-bytes | 67108864 | Payload bytes buffered, queued or in flight per task, across all tables |
| iceberg.s3tables.buffer.max-rows | 200000 | Rows buffered, queued or in flight per task, across all tables |
| iceberg.s3tables.request.timeout-ms | 60000 | Deadline of one request including retries; an expired request fails the task |
| iceberg.s3tables.flush.timeout-ms | 30000 | How long an offset commit waits for outstanding requests |

The buffer limits must be at least the batch limits. When they are reached, `put` blocks until
a request completes (backpressure). They count encoded payload bytes; the JVM heap used is
higher, about twice the payload of a batch while it is sealed and sent, plus the records of the
current `put` call. A row larger than `iceberg.s3tables.batch.max-bytes` fails the task with a
`DataException` naming its topic, partition and offset; the check runs while the row is being
serialized, so the serialization buffer never grows beyond that limit, and a buffer that grew
beyond 64 KiB is released after each row. Increase the limit up to 50 MiB where necessary.

**Partition values per request.** The S3 Tables quotas allow at most 1,000 distinct partition
values in one PutRows request; a request above that is rejected as a whole, even if every row is
valid. The connector computes each row's partition from the converted Iceberg record with the
table's partition spec, using the same Iceberg transforms (identity, bucket, truncate, year,
month, day, hour, nested source fields and null values) as the regular writer. It tracks the
distinct values of each open batch and sends the batch before a row would add a 1,001st value.
Rows of values already in the batch keep filling it up to the row and byte limits, so a request
of an unpartitioned table, or of a daily partitioned table whose rows span a few days, can still
contain `iceberg.s3tables.batch.max-rows` rows. Rows spread over many partitions (for example
backfilling years of data into a daily table, or a fine `bucket` combined with `hour`) produce
more, smaller requests. This limit is not configurable. A row whose partition value cannot be
computed fails the task rather than being sent unchecked.

The public S3 Tables quota page lists 100,000 rows per PutRows request, while the AWS API model
accepts 500,000. The connector never sends more than 100,000 rows in one request; larger
configured values remain valid and are capped, with a warning at startup. The 50 MiB limit is
the decoded, uncompressed payload.

Offsets are committed through the Kafka Connect consumer group. At each offset commit the task
sends all buffered rows and waits until every request is accepted; only then does it return the
offsets of all records it received, for every partition and table. If that does not finish within
`iceberg.s3tables.flush.timeout-ms`, no offsets are committed in that cycle. A request that
fails, returns an unexpected accepted row count, or exceeds its deadline (an ambiguous outcome)
fails the task permanently: queued rows are dropped, no further requests are sent, and `put`,
the offset commit and close throw. Closing partitions during a rebalance, and stopping the task,
first drains the buffered rows; if that fails, the task refuses to open new partitions or commit
offsets. Kafka Connect does not necessarily restart a failed task; after the task is restarted by
the operator or by automation, it resumes from the last committed offsets and replays the records. Throttling and server errors are retried by the AWS SDK and conflicts (HTTP 409) by
the connector before a request counts as failed. A successful PutRows response means the
service has durably accepted the rows, not that an Iceberg snapshot is already queryable. Use
`GetChannel` and a query to monitor the subsequent table commit.

Each request is logged at DEBUG with the table name, row count, payload size and latency; failures
are logged with the same fields and the error type. A summary of request, row, byte, latency,
concurrency and backpressure counters is logged every minute while requests are sent and when the
task closes. Record contents are never logged.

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
silently dropping the record. The existing record converter ignores source fields absent from
the table schema when schema evolution is disabled; review the table schema before starting the
connector.

**Schema and partition spec changes are not seen immediately.** Each task caches a table's
schema, partition spec, ARN and record converter for 60 seconds. The first row routed to a table after its entry is 60 seconds old
reloads the table from the catalog (the ARN is looked up again only if the table UUID changed).
A failure while routing or encoding a row for a table also drops its entry, as does a task
restart, since the cache lives in the task. The interval is fixed and not configurable. Until
the entry is reloaded, rows are encoded with the cached schema: source fields missing from it
are dropped, so values of new columns are written as absent (null), and partition values are
computed with the cached spec. Rows that were already encoded and buffered are sent as they were
encoded. A reloaded entry starts new batches: a batch never mixes rows encoded with different
schemas or partition specs, and the partition values of earlier batches do not count towards
the 1,000 values of a new one. Schema changes also need to be coordinated with the rows the service has
already accepted and buffered, as described in the AWS PutRows documentation. Apply every schema
change (backward compatible or not, for example adding, dropping, renaming or retyping columns)
and every partition spec change in this order:

1. Stop the connector, and any other PutRows writers of the table, so that no new rows are sent.
2. Wait until the rows the service already accepted are committed to the table. The buffered row
   count reported by `GetChannel` is approximate and weakly consistent, so a count of zero alone
   does not prove that all accepted rows are committed; confirm with the table's snapshots or a
   query that the expected rows are present.
3. Apply the schema or partition spec change to the table.
4. Start the connector. Its new tasks load the current schema and partition spec from the catalog.

Prefer backward compatible changes, for example adding only optional columns. Stop the connector
rather than pausing it: pausing and resuming keeps the tasks and their cache, so resumed tasks can
keep encoding rows with the previous schema and grouping them by the previous partition spec for
about 60 seconds plus `iceberg.s3tables.batch.linger-ms`. A change applied while the connector
runs has the same delay and does not follow the AWS sequence above. A finer partition spec (for
example `day` to `hour`) can raise the number of distinct partition values per request once the
tasks use it.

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
contain the name of the table. With no CDC field configured, enabling
`iceberg.tables.upsert-mode-enabled` causes each record to be preceded by an equality delete.
Both CDC and upsert mode require an Iceberg V2 table with identity fields defined.

When `iceberg.tables.cdc-field` is also set, the CDC operation takes precedence: `I` appends, `U`
deletes then inserts, and `D` deletes, even if upsert mode is enabled. A missing or unrecognized
operation is treated as an insert. Ensure the CDC operation field reaches the sink correctly.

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
* Merge-on-read equality deletes only apply to data files of the same partition
  spec and partition, so an update that moves a key to another partition, or rows in files of an older
  partition spec, can leave the old row in place. Use copy-on-write, or partition only by columns derived
  from the identifier columns (for example `bucket(id, 16)`), if keys can move between partitions.
* On format version 3 tables, rows carried over into a rewritten file keep their `_row_id` and
  `_last_updated_sequence_number`. Updated rows get new row IDs, as with merge-on-read.

**Merge-on-read recovery.** If results from multiple commit cycles, or multiple results from the same
worker, are buffered for a table, the coordinator commits them as ordered row deltas within one Iceberg
transaction. Later equality deletes can then remove matching rows from earlier results. The normal
single-result commit path is unchanged. Only the last snapshot records the control-topic checkpoint;
ordinary readers see the transaction's final snapshot, while intermediate snapshots can appear in
snapshot history. Each result creates a snapshot, so a long backlog can increase metadata size and
commit time. A failed transaction keeps its worker results for retry.

Results of a single sender are ordered by their control-topic positions. When ordered results contain
multiple senders, the coordinator reads the result files to check whether the same key was changed by
different senders. If so, it rejects the table commit rather than guessing their order. This can happen
after a task restart or rebalance as well as when source-key affinity is violated. Pending results remain
buffered and require manual resolution. The validation adds file reads and memory use during recovery.
This does not establish a source order across Kafka partitions or change the semantics of CDC inserts.
Regular same-cycle results from different workers still share a row delta and rely on key affinity:
Iceberg identifier fields do not enforce uniqueness, and the same key written by multiple workers can
still produce duplicates.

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
and key. It needs manual resolution. Changing to merge-on-read is not a safe automatic resolution:
ordered merge-on-read recovery also rejects keys whose order across senders cannot be established.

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
