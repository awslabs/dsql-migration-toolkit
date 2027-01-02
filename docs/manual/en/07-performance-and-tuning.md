# 7. Performance, tuning, and why this design

[User Manual](README.md) › 7. Performance, tuning, and why this design

_Language: **English** | [한국어](../ko/07-performance-and-tuning.md) | [日本語](../ja/07-performance-and-tuning.md)_

**Most migrations need no tuning.** The defaults fit Aurora DSQL's limits and put a modest load on
your source. Use this chapter when a load is too slow, when the source is busy, or when you size the
task for a large run.

| Your case | What to do |
|---|---|
| A large migration | Set *Tables in parallel* to the task's vCPU count, up to 16 ([§7.2](#72-tuning-parallelism)). |
| The source serves production traffic | Start *Tables in parallel* at 2 to 4, and raise it while you watch the source ([§7.3](#73-minimizing-impact-on-the-source)). |
| CDC falls behind | Raise *Sink compute (MCU)* ([§7.2](#sink-compute)). |
| Writes stay slow after cut over | Check the primary key ([§7.1](#primary-key-strategy--avoid-hot-partitions)) or tune the query ([§7.4](#74-tuning-an-individual-query)). |

**Topics**

- [7.1 What the tool does for you on Aurora DSQL](#71-what-the-tool-does-for-you-on-aurora-dsql)
- [7.2 Tuning parallelism](#72-tuning-parallelism)
- [7.3 Minimizing impact on the source](#73-minimizing-impact-on-the-source)
- [7.4 Tuning an individual query](#74-tuning-an-individual-query)
- [7.5 Measured on live infrastructure — what backs §7.1 and §7.2](#75-measured-on-live-infrastructure--what-backs-71-and-72)
- [7.6 The Settings dialog](#76-the-settings-dialog)

## 7.1 What the tool does for you on Aurora DSQL

The tool already works within these Aurora DSQL limits and behaviors, so you configure nothing for
them:

| Aurora DSQL behavior | What the tool does |
|---|---|
| A transaction holds at most 3,000 rows and 10 MiB, runs at most 5 minutes, and carries one DDL statement. | Writes batches of at most 3,000 rows and about 8 MiB. Runs one DDL statement per transaction. |
| There are no row locks. A write conflict fails at commit with `40001`. | Retries the transaction. A repeated write never creates a duplicate row. |
| Rows are stored in primary-key order, so inserts in key order all go to one key range. | Reads and writes a large table in several key ranges at once ([§7.2](#key-ranges-of-a-large-table)). |
| Indexes are built in the background (`CREATE INDEX ASYNC`). | Creates secondary indexes on the empty table, where they build much faster. **Drop & reload** waits up to 10 minutes for them before it loads. |
| Sign-in tokens are short-lived, and a connection ends after 60 minutes. | Renews tokens and connections itself, so a load or CDC stream can run for hours. |

The limits are in the AWS documentation:
[quotas and limits](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/CHAP_quotas.html),
[concurrency control](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-concurrency-control.html),
[PostgreSQL compatibility](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-postgresql-compatibility-migration-guide.html),
[asynchronous indexes](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-create-index-async.html) and
[primary keys](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-primary-keys.html).

### When a write fails

What happens next depends on the error:

| Error | Full Load | CDC |
|---|---|---|
| **Temporary:** a conflict (`40001`), Aurora DSQL briefly unavailable (`XX000`), a lost connection or an expired token | Runs the whole transaction again after a growing wait. If the attempts run out, the table fails and no row is quarantined for it. Choose **Retry unfinished tables**. | Runs the whole transaction again, and keeps trying. No row is dead-lettered for it. |
| **Any other error,** such as a value that does not fit | Quarantines only the rejected row. The other rows are written. | Sends only the rejected row to the DLQ. The other rows are written. |

If `XX000` keeps coming back, contact AWS Support.

### Primary-key strategy — avoid hot partitions

**A key that always increases sends every new row to the same partition.** A MySQL `AUTO_INCREMENT`
key is an example. Under heavy inserts, write latency can then rise even though no two rows
conflict. AWS recommends a randomly distributed primary key for tables with high write volumes.

This matters for your application's inserts after cut over, and for CDC's inserts before it. The Full
Load spreads its own writes over several key ranges.

Evaluation reports these keys (`AUTO_INCREMENT`). You choose a strategy for each table in Schema
Conversion: a cached identity column, the source's integer key, or a composite key. A cached identity
column is the default for a single-column key that `bigint` can hold. See
[Choose the primary-key strategy](02-evaluation-and-schema-conversion.md#choose-the-primary-key-strategy).

#### The composite-key option for a hot partition

A composite key puts a column with many distinct values in front of the original key. For example,
`(id)` becomes `(customer_id, id)`. Every write to the table is then spread over many key ranges,
including CDC's writes and your application's writes after cut over.

Choose it only when both of these are true:

- **The writes hit one partition.** Under load, `CommitLatency` has a long tail (seconds at p99, tens
  of seconds at the maximum), while conflicts (`OccConflicts`) stay near zero.
- **The table has a natural leading column** with many distinct values, such as a customer ID.

If something else limits the load, such as the task's CPU, a composite key does not help. Measure
first.

Before you choose it, consider the following:

- **Your application must change.** After cut over, its queries, joins and upserts must use the
  composite key.
- **The leading column must never change its value.** Aurora DSQL cannot update a primary key in place.
- **Not every column qualifies.** The app lists only `NOT NULL` columns of a type Aurora DSQL can
  index. A key has at most 8 columns and 1 KiB in total.
- **The original key stays unique.** The tool adds a unique index on it. The source is not changed.
- **CDC needs current infrastructure.** If an earlier version of the tool deployed it, see
  [Chapter 6](06-limitations.md#cdc-infrastructure-deployed-by-an-earlier-version).
- **On a PostgreSQL source, CDC also needs `REPLICA IDENTITY FULL`** on the table and on every
  partition, for the whole run. Without it, Start is blocked
  ([§5.6](05-validation.md#56-re-keyed-postgresql-tables-and-cut-over)).

## 7.2 Tuning parallelism

Raise a setting when a phase is too slow and the hardware has room. Lower it to protect a busy source.
For a Full Load, the setting that matters is *Tables in parallel*. CDC is sized for you.

### Where to change a setting

| Where | When it applies | How long it lasts |
|---|---|---|
| **Settings** in the sidebar ([§7.6](#76-the-settings-dialog)) | Full Load and Validation: the next run. CDC: the next Start CDC. | Until the app restarts |
| An environment variable of the app | After a restart of the app, or a redeploy on Fargate | Until you change it |

Experiment in **Settings**. Then put the values that you want to keep in environment variables:

- **ECS Fargate:** for *Tables in parallel*, run `deploy --set FullLoadTableParallelism=<number>`. Add the
  others to the container's `Environment` block in `deploy/cloudformation.yaml`, or in your own task
  definition, and redeploy.
- **Single EC2 host:** append each one to `/etc/dsql-migrator.env` with the following commands. Do not
  open the file, because it also holds the app's cookie-signing secret.

  ```bash
  echo '<NAME>=<value>' | sudo tee -a /etc/dsql-migrator.env >/dev/null
  sudo systemctl restart dsql-migrator
  ```

- **Local run:** export them in the shell you launch `dsql-migration-toolkit ui` from. The app does not
  read these settings from `.env`.

### Full Load

The next two tables list the Full Load settings. The names in italics are the labels in
**Settings → Full Load**. Two of them exist only as environment variables.

| Setting (env var) | Default | Range | What it does |
|---|---|---|---|
| `DSQL_MIGRATOR_FULL_LOAD_TABLE_PARALLELISM` | 4 | 1–16 | *Tables in parallel*: how many tables, or parts of a large table, load at once. Each uses one worker process and one source connection. |
| `DSQL_MIGRATOR_FULL_LOAD_READER_SHARDS` | `0` (automatic) | ≤ 32 | *Reader shards per large table*: how many key ranges a large table is read and written in. `0` chooses by size, `1` turns it off, and `2`–`32` sets the number for every table large enough to split. |
| `DSQL_MIGRATOR_FULL_LOAD_SHARD_MIN_ROWS` | 1000000 | ≥ 1 | The fewest estimated rows a table needs to be split. Automatic also needs 5,000,000. Environment variable only. |
| `DSQL_MIGRATOR_FULL_LOAD_MAX_SOURCE_THREADS_RUNNING` | `0` (off) | 0–10000 | *Source-load throttle (max Threads_running)*: pauses reads while the source is busier than this ([§7.3](#pause-reads-when-the-source-is-busy)). |

These settings affect only the writes to Aurora DSQL. They rarely need a change:

| Setting (env var) | Default | Range | What it does |
|---|---|---|---|
| `DSQL_MIGRATOR_FULL_LOAD_BATCH_PARALLELISM` | 8 | 1–32 | *Batches per table*: the most batches in flight per table or part. Other caps, at most 128 per run, usually apply first ([below](#batches-in-flight-and-connections)). |
| `DSQL_MIGRATOR_FULL_LOAD_BATCH_ROWS` | 2000 | 1–3000 | *Rows per batch*: rows in one write. Aurora DSQL allows 3,000 rows per transaction. |
| `DSQL_MIGRATOR_FULL_LOAD_OCC_MAX_ATTEMPTS` | 20 | 1–100 | How many times one batch is tried after a temporary error. At 20, the waits add up to at most about 66 s. If a batch runs out, its table fails: choose **Retry unfinished tables**. Environment variable only. |

Raise `OCC_MAX_ATTEMPTS` only if tables fail this way while many connections drop at once.

#### Key ranges of a large table

**A large table loads faster when it is written in several key ranges.** Aurora DSQL wrote one key
range at about 20,000 rows/s, whatever the batch size or the number of batches in flight. This was
measured in October 2026, before Aurora DSQL's November 2026 storage upgrade. AWS says the upgrade raises
write throughput, most for a table whose primary key always increases.

By default, a table of 5,000,000 estimated rows or more gets one range per 2,500,000 rows, at most 32.
For example, 20 million rows give 8 ranges.

A table is split only if its first primary-key column is an integer and *Tables in parallel* is above 1.

What a split costs depends on the source:

| Source | How the ranges are read | What to expect |
|---|---|---|
| **PostgreSQL** | By several worker processes that share one snapshot. A table gets workers by its share of the run's rows. | 150M rows in 32 ranges loaded at about 205,000 rows/s. The source keeps the snapshot until the last table that shares it has loaded. |
| **MySQL** (default) | By one session, from one snapshot. | One connection and about one CPU core per table: about 25,000–55,000 rows/s, depending on the host. |
| **MySQL in parts** | By one worker process per part, each from its own snapshot. | 150M rows in 16 parts loaded at about 164,000 rows/s. The copy needs CDC's replay to be consistent. |

**To load one huge MySQL table faster**

1. Use **Full load + CDC**, with a start point that has a binlog file and position. Every unique key of
   the table must include the first primary-key column.
2. In **Settings → Full Load**, set *Reader shards per large table* to 2 or more. Set *Tables in
   parallel* to at least the same number, up to 16, so that the parts load at once.
3. Run the Full Load, then start CDC from **Automatic**.

After such a load, the tool refuses the actions that would skip CDC's replay. It refuses
to untick the table, to switch to **Full load only**, or to start CDC from a later point.
[§3.8](03-full-load.md#38-parallel-loading) lists these refusals and how to end them.

> [!IMPORTANT]
> On PostgreSQL, and for MySQL in parts, a split means concurrent reads of the same table for its whole
> read. The source read rate, the Aurora DSQL connections and the task's memory can rise by up to
> *Tables in parallel* times. On a production source, also set the
> [throttle](#pause-reads-when-the-source-is-busy).

#### Batches in flight and connections

Within *Batches per table*, the tool applies its own caps:

- At most 2 per key range, but never fewer than 4 per table or part unless *Batches per table* is lower.
- At most 128 per run.

For a table read in one or two key ranges, a *Batches per table* above 4 therefore changes nothing. More
batches would not load more rows per second. They only add commit latency and Aurora DSQL compute cost
(`ComputeDPU`).

Each batch in flight uses one Aurora DSQL connection, and each running table or part uses one more. A run
therefore stays far below the default quota of 10,000 connections per cluster. Aurora DSQL also limits new
connections to 100 per second.

### Validation

| Setting (env var) | Default | Range | What it does |
|---|---|---|---|
| `DSQL_MIGRATOR_VALIDATE_MAX_WORKERS` | 4 | 1–32 | *Tables in parallel*: how many tables are compared at once. Each uses one source and one target connection. `1` compares them one after another. |

Validation scans the source tables, so lower this value on a busy source.

### CDC (data plane)

**The tool sizes CDC when it deploys the CDC infrastructure.** Each captured table has its own Kafka
topic. One sink task reads one or more topic partitions, and the tool uses up to 8 sink tasks:

| Captured tables | Partitions per topic | Sink tasks |
|---|---|---|
| 1 | 8 | 8 |
| 2 | 4 | 8 |
| 3 | 3 | 8 |
| 4 to 7 | 2 | 8 |
| 8 or more | 1, or more for the largest tables | 8 |

**Large tables get more partitions.** This applies when you capture 8 or more tables. A table with at
least twice the average row count gets 2 partitions, and one with at least four times gets 4. If all
tables are about the same size, each keeps 1.

**A table with a [primary key whose new type keeps
less](06-limitations.md#primary-keys-whose-new-type-keeps-less) always gets 1 partition.** No setting
changes this.

The row counts are estimates, and no table is scanned. They come from the Full Load's start point, or
from the source if you deploy the CDC infrastructure first. On MySQL 8.0 and later (Aurora MySQL 3), they
come from InnoDB, not from the copy that MySQL caches for a day by default
(`information_schema_stats_expiry`).

**The order of changes to a row is kept** as long as its primary key does not change. When another row
still holds a unique value, CDC waits up to 5 minutes for each held change. The wait shows as Stream lag
on its table. [§6.2](06-limitations.md#primary-key-changes-and-unique-values) has the details.

#### Sink compute

**If the sink cannot keep up, raise *Sink compute (MCU)* first.** The sink is the part that needs CPU.
The source connector has CPU to spare. One MCU is 1 vCPU and 4 GiB of memory, and a higher value costs
more for as long as the connector runs.

| Setting (env var) | Default | Values | Where |
|---|---|---|---|
| `DSQL_MIGRATOR_CDC_SINK_MCU_COUNT` | 4 | 1, 2, 4 or 8 | **Settings → CDC → Sink compute (MCU)** |

In our tests, 4 MCUs applied about 21,000 rows/s and 8 MCUs about 26,000
([appendix](12-performance-test-results.md#cdc-throughput)).

The new value applies at a Start CDC:

| Pipeline state | Effect of changing it |
|---|---|
| No CDC deployed yet | Used by the next infrastructure deploy and Start CDC. |
| Infrastructure deployed, not started | Used by the next Start CDC. |
| **Already streaming** | **Nothing changes until the next Start CDC: Stop CDC, then Start CDC.** |

**To change the sink compute while CDC streams**

1. Set *Sink compute (MCU)* in **Settings → CDC**.
2. Choose **Stop CDC**.
3. Choose **Start CDC**. The connectors are created again with the new value. Each time a
   connector is created or deleted, it uses MSK Serverless partitions.

> [!WARNING]
> The restart is gapless only while the CDC topics still retain the changes that the sink had not applied
> at the Stop. Do not leave CDC stopped for long
> ([§4.3](04-cdc-and-dsql-constraints.md#43-the-gapless-full-load--cdc-handoff)).

#### Override the CDC sizing (advanced)

There is rarely a reason to do this. In our tests, going from 4 to 8 partitions gave about 1.4 times the
throughput, not twice. Set these variables on the app before it deploys the CDC infrastructure. A blank
or invalid value is ignored.

| Environment variable | Default | What it sets |
|---|---|---|
| `DSQL_MIGRATOR_CDC_TOPIC_PARTITIONS` | By table count | Partitions of every table's topic. It also turns off the extra partitions for large tables. |
| `DSQL_MIGRATOR_CDC_SINK_TASKS_MAX` | Up to 8 | The most sink tasks. Tasks beyond the number of partitions do nothing. |
| `DSQL_MIGRATOR_CDC_MCU_COUNT` | 2 | MCUs per worker of the **source** connector: 1, 2, 4 or 8. |

The partition count of a topic is fixed when the topic is created. To change it later, delete the CDC
infrastructure and deploy it again. After the load, this also deletes the stream position, so read
[Chapter 6](06-limitations.md#cdc-infrastructure-deployed-by-an-earlier-version) first.

#### When the source restarts

You do not need to stop and start CDC. The source connector retries for up to 30 minutes during a reboot,
a failover or an instance resize. It then continues from where it stopped, with no gap.

If the source is away for longer, the CDC step shows the source connector as **FAILED**. When the
source is back, choose **Stop CDC**, then **Start CDC**. There is no gap while the source still keeps
the binlog, or the replication slot, from the point where CDC stopped.

If a PostgreSQL source comes back without the replication slot, CDC stops, and the CDC step says
how to continue.

This needs CDC infrastructure deployed by v0.1.618 or later. On an earlier one, the source connector can
fail during a reboot. Stop and start CDC then.

### Size the task (ECS Fargate)

Set *Tables in parallel* to the task's vCPU count, up to 16. In Settings it lasts until the app
restarts; the parameter `FullLoadTableParallelism` keeps it. Then give the task enough memory:

| Parameter | Evaluation and small loads (default) | A large Full Load |
|---|---|---|
| `ContainerCpu` | 1 vCPU (`1024`) | 4–16 vCPU (`4096`–`16384`) |
| `ContainerMemory` | `2048` MiB | At least `8192` MiB with 4 vCPU, or `32768` MiB with 16 vCPU |
| `FullLoadTableParallelism` | `4` | The vCPU count, up to 16 |

An app first deployed with v0.1.623 or earlier keeps its size, by default 0.5 vCPU and 1 GB, until you
change it. That is too small for a large load.

> [!WARNING]
> Memory is a hard limit. If the task exceeds it, the task is killed without a message in the app. You see
> only a memory spike in CloudWatch, and the page stops answering for a while. If only a load worker is killed, the load fails with the message
> "a load worker process ended unexpectedly".

- **Wide rows need more memory.** Rows with large `TEXT` or `BLOB` values fill each batch to about 8 MiB.
- **Watch the activity log.** The app logs the peak memory use, and a warning at about 80% of the limit.
- **A MySQL load needs CPU.** It uses about one core per table or part. On 16 vCPUs, 16 tables of 20M rows
  loaded at about 193,000 rows/s, with every core busy.
- **A PostgreSQL load needs little CPU.** It used about 3.5 cores at 336,000 rows/s. Aurora DSQL is the
  limit, so key ranges matter more.
- **Fargate hosts differ.** The same MySQL load ran up to about 1.8 times faster on one task than on
  another. Compare more than one run.

A change of size is a redeploy. Fargate does not raise a task's memory by itself. All valid pairs are in
[Task sizing](../../../deploy/REFERENCE.md#task-sizing--containercpu--containermemory).

## 7.3 Minimizing impact on the source

**One setting controls the read load: *Tables in parallel*.** The tool reads small pages in key order,
takes no global lock for the read, and uses estimates instead of `COUNT(*)`. What you manage is how many
reads run at once.

### The one lever: table parallelism

*Tables in parallel* (default 4, at most 16) is the number of tables, or parts of a large table, that are
read at once. Each read uses one source connection. PostgreSQL uses one more while a table shares its
snapshot. *Batches per table* and *Rows per batch* do not change the load on the source.

**To find a safe value**

1. Confirm that the source has room, with the [checklist](#check-the-source-before-you-start) below.
2. Set *Tables in parallel* to 2–4, even on a large instance.
3. Start the load, and watch the source for 5 to 10 minutes.
4. If the source has clear room, raise the value a little. The change applies to the next run.
5. Repeat steps 3 and 4. Go back a step at the first warning sign.

Run the load off-peak, and outside the backup and maintenance windows.

#### Signals to watch

Your application's own query latency comes first. If it rises, lower the parallelism, whatever the
instance metrics say. The other signals are in Amazon CloudWatch and CloudWatch Database Insights:

| Metric | Room to raise | Lower it now |
|---|---|---|
| `CPUUtilization` | Well below the limit | Above about 85–90% for a sustained time |
| `ReadLatency` | Flat while `ReadIOPS` rises | 2 to 5 times higher while IOPS stop rising |
| `DiskQueueDepth` | Low | Keeps growing |
| `BurstBalance`, `EBSIOBalance%` | Near 100% | Falling toward 0. Recovery is slow. |
| `CPUCreditBalance` (burstable instances) | Steady | Falling toward 0. Recovery is slow. |
| `FreeableMemory`, `SwapUsage` | Enough free memory, little swap | Near zero free memory, or growing swap |
| `BufferCacheHitRatio` (Aurora) | Steady, about 99% | Falling: the load pushes your application's pages out of memory |

#### Pause reads when the source is busy

*Source-load throttle (max Threads_running)* pauses new reads while the source runs more active queries
than the value you set. The default, `0`, turns it off. On MySQL, it compares the value with
`Threads_running`. On PostgreSQL, it counts the active sessions. The load never fails because of a pause.

On PostgreSQL, the source user sees other users' sessions only with the `pg_read_all_stats` or `pg_monitor`
role. Without it, the throttle does not react to your application's queries.

Set it above your application's normal number of active queries, plus room for the load itself. The load's
own reads count too, up to *Tables in parallel*. If the value is too low, the load stays paused. The
progress caption shows the pause.

There is no limit on queries per second.

### Check the source before you start

Record these values at a typical peak, and confirm that there is room for the load:

- **CPU:** `CPUUtilization`.
- **Storage:** `ReadIOPS`, `ReadThroughput`, `ReadLatency` and `DiskQueueDepth`. On Aurora, also
  `VolumeReadIOPs`.
- **gp2 volumes:** `BurstBalance`. A long scan can use it up, and the volume then falls to its baseline
  IOPS. This is the most common way to slow down production. A gp3 volume with spare IOPS avoids it.
- **Memory:** `FreeableMemory`, and on Aurora `BufferCacheHitRatio`.
- **Connections:** `DatabaseConnections` against `max_connections`. Leave room for the load's reads, up to 16,
  and a few more.
- **Free storage:** `FreeStorageSpace` on RDS.

### Large tables on a write-heavy source

**A long read makes a busy source keep old row versions,** so its disk use grows and its reads can slow
down. The oldest open read decides how much is kept.

- **MySQL:** each table is read in one `REPEATABLE READ` snapshot, held for the table's whole read. This is
  so even if the source is set to `READ-COMMITTED`
  ([§3.2](03-full-load.md#32-streaming-export--bounded-memory-at-any-table-size)). InnoDB keeps the undo
  history, which you see as **History List Length**. Validation does the same for each table it compares.
- **PostgreSQL:** the source keeps old row versions until the last table that shares the snapshot has
  loaded.

To limit the effect:

- Lower *Tables in parallel*, so that fewer reads are open.
- Leave free storage before you start, and monitor it. On MySQL, also monitor History List Length.
- For a huge MySQL table in Full load + CDC, consider
  [reading it in parts](#key-ranges-of-a-large-table). Each snapshot is then shorter, but the parts are
  read at the same time.

### What about reading from a read replica?

**For Full load only, a read replica is the best way to protect production.** It takes the whole read load
off the primary. With CDC, connect to the primary (the writer):

|  | Full load only | Full load + CDC |
|---|---|---|
| **Read from** | A read replica or an Aurora reader | The primary or writer, never a replica |
| **Start *Tables in parallel* at** | 4–8 | 2–4 |
| **Also** | The copy is slightly older than the primary, by the replica's lag. | Run off-peak. Keep the binlog longer than the whole Full Load takes. |

> [!WARNING]
> Do not use a MySQL read replica as the source for CDC. CDC starts from the binlog position of the host
> that you connect to. A replica has its own positions, and its binlog is often off or kept only briefly.
> Changes can then be lost without an error.

To set how long RDS for MySQL or Aurora MySQL keeps the binlog, run
`CALL mysql.rds_set_configuration('binlog retention hours', N)`.
[Chapter 1](01-setup.md) has the recommended value.

## 7.4 Tuning an individual query

To tune one query for Aurora DSQL, use the optional **Query Converter**. It converts a query from your
source, and tests it on the target with `EXPLAIN` or `EXPLAIN ANALYZE`, read-only. With AI assist on, the
**AI DBA** can rewrite the query and test the rewrite against the original.

Compare queries by **DPU**, the unit that Aurora DSQL bills, not by PostgreSQL's `cost=`. The primary key
and the filters decide most of the cost. See
[Chapter 9](09-query-validation.md) for the full workflow.

## 7.5 Measured on live infrastructure — what backs §7.1 and §7.2

Read these results as an illustration, **not as a guarantee**. The source, the task's host and the state of
Aurora DSQL all change the numbers.

> [!NOTE]
> Measured in October 2026, before Aurora DSQL's November 2026 storage upgrade, so a run today can give
> other numbers. The tool ran on one Fargate task (16 vCPU, 120 GB) in Seoul (`ap-northeast-2`). The
> sources were Aurora MySQL and Aurora PostgreSQL on `db.r8g.16xlarge`. *Tables in parallel* was 16, and
> the other settings were at their defaults.

The [appendix](12-performance-test-results.md#at-a-glance) lists the throughput of each Full Load and CDC run.

### What the results show

These points also draw on smaller runs, on a 4 vCPU task with `db.r7g.large` sources.

- **More key ranges help.** One key range took about 20,000 rows/s. This was measured before the November
  2026 storage upgrade. In 4 ranges, a 10M-row table loaded at about 37,000–40,000 rows/s overall.
- **More batches do not help.** The next table shows one key range with more batches in flight. Its compute
  cost rose about 4 times, and its speed did not change.
- **Secondary indexes build faster on an empty table.** With 8.5M rows and 25 secondary
  indexes on MySQL, a **Drop & reload** took 512 s from start to end. With the indexes created after the
  rows, it took 873 s.
- **A new table starts slowly.** Aurora DSQL starts it on one partition and splits it as it grows. Judge a
  short test by its steady phase, after the first minute or two.
- **An earlier copy can slow the next load.** **Drop & reload** drops the old table in the background. For a
  copy of 75M rows, this took over an hour.

One key range, with more batches in flight:

| Batches in flight | Rows/s | Commit latency |
|---|---|---|
| Light load | — | 26 ms |
| 8 | about 20,000 | 0.7 s |
| 32 | about 20,000 | 3 s |

An 80M-row PostgreSQL table in 31–32 key ranges shows why the tool uses 2 batches per range:

| Batches per key range | Rows/s | Commit latency | Compute cost (`ComputeDPU`) |
|---|---|---|---|
| 2 | about 150,000 | 1.4–1.6 s | About half as much |
| 4 | about 150,000 | 2.8 s | About twice as much |

With 2 batches, `TotalDPU` per row was about 5% lower.

### CDC replication lag

This is the time from the commit on the source until the row is visible on Aurora DSQL. It can grow with
many tables or a high change rate.

| Load | p50 | p95 |
|---|---|---|
| Sustained | 0.8 s | 1.3 s |
| Burst | 0.5 s | 0.7 s |

It was measured separately, in `us-east-1`, with an RDS for MySQL 8.0 source, a sink of 1 MCU and a table of
one column.

### Measure it yourself

> [!WARNING]
> `full-load` drops and creates the target tables again. Use it only on a non-production target.

`scripts/measure_performance.py` has two commands:

| Command | What it reports |
|---|---|
| `full-load --yes` | Throughput per table and over time, retries, latencies, and when the index builds finished |
| `cdc-lag` | Replication lag. It needs a running CDC pipeline. |

For `full-load`, use these options to repeat the runs above:

- `--table-parallelism` and `--reader-shards` set the two settings.
- `--cdc-mode` runs it as Full load + CDC.
- `--wait-sys-jobs` first waits for Aurora DSQL's background jobs. For a fair comparison, drop the earlier
  copy and use this option.

The [appendix](12-performance-test-results.md#reproducing-these-measurements) shows how to run it on
Fargate.

## 7.6 The Settings dialog

Choose **Settings** at the bottom of the sidebar to change these settings without a restart. They apply to
everyone who uses the app.

- **Full Load** tab: *Tables in parallel*, *Batches per table*, *Rows per batch*, *Reader shards per large
  table* and *Source-load throttle (max Threads_running)*. Its notice reads *Batches in flight are capped
  at 2 per key range (never fewer than 4 per table or part unless Batches per table is lower) and 128 per
  run*. Changes apply to the next run.
- **CDC** tab: *Sink compute (MCU)*. Changes apply to the next Start CDC.
- **Validation** tab: *Tables in parallel*. Changes apply to the next run.
- **Activity log** tab: the log level (DEBUG or INFO), a switch that copies the log elsewhere, and the
  download of the log. The switch is **"Mirror to CloudWatch Logs"** on ECS, where the copy survives a task
  replacement. It is **"Mirror to the system journal"** on the EC2 host, where journald keeps the copy, and
  **"Mirror to the console"** on a local run.
  Changes apply immediately.

> [!IMPORTANT]
> Every change here is lost when the app restarts. To keep a value, set its environment variable
> ([§7.2](#where-to-change-a-setting)). For the log level and the mirror, the variables are
> `DSQL_MIGRATOR_LOG_LEVEL` and `DSQL_MIGRATOR_ACTIVITY_LOG_STDOUT`.

---

| ← Previous | Next → |
| :--- | ---: |
| [6. Limitations](06-limitations.md) | [8. Testing and verification](08-testing-and-verification.md) |
