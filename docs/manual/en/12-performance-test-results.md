# Appendix: Performance test results

[User Manual](README.md) › Appendix: Performance test results

_Language: **English** | [한국어](../ko/12-performance-test-results.md) | [日本語](../ja/12-performance-test-results.md)_

This appendix lists the measured speed of Full Load and CDC, and what limited each run. Use it to estimate
your own migration, **not as a guarantee**. Your source, schema, hardware and Aurora DSQL cluster give other
numbers.

The Full Load runs were measured in October 2026, and the CDC runs in July 2026 with the sink plugin of that
time. Both were before Aurora DSQL's November 2026 storage upgrade. The tool ran on Amazon ECS with AWS
Fargate, in the same VPC as the source.

To change the settings that this appendix names, see
[§7.2](07-performance-and-tuning.md#72-tuning-parallelism).

**Topics**

- [At a glance](#at-a-glance)
- [Full Load](#full-load)
- [CDC throughput](#cdc-throughput)
- [Reproducing these measurements](#reproducing-these-measurements)

## At a glance

*Overall* is the whole run. *Steady* leaves out the slower start and end.

| Full Load on 16 vCPU | Source | Overall | Steady |
|---|---|---|---|
| 16 tables of 20M rows | PostgreSQL | ~336,000 rows/s | ~600,000 rows/s |
| 16 tables of 20M rows | MySQL | ~193,000 rows/s | ~226,000 rows/s |
| One table of 150M rows | PostgreSQL | ~205,000 rows/s | ~280,000 rows/s |
| One table of 150M rows, read by one session (the default) | MySQL | Not measured | ~55,500 rows/s |
| One table of 150M rows, Full load + CDC, *Reader shards per large table* 16 | MySQL | ~164,000 rows/s | ~226,000 rows/s |

| CDC, MySQL source | Speed |
|---|---|
| *Sink compute (MCU)* 4, the default | ~21,000 rows/s |
| *Sink compute (MCU)* 8 | ~26,000 rows/s |

## Full Load

### Test setup

| Item | Value |
|---|---|
| Task | ECS Fargate, 16 vCPU, 120 GB of memory |
| Sources | Aurora MySQL and Aurora PostgreSQL, `db.r8g.16xlarge` |
| Target | Aurora DSQL in `ap-northeast-2` |
| *Tables in parallel* | 16 |
| *Reader shards per large table* | Automatic, unless the run says otherwise |
| *Batches per table* and *Rows per batch* | 8 and 2000, the defaults |

### Time and limiting factor

| Run | Rows | Time | What limited it |
|---|---|---|---|
| PostgreSQL, 16 tables | 320M | 15m53s | Aurora DSQL. The task used about 3.5 cores. |
| PostgreSQL, one table in 32 key ranges, read by 16 processes | 150M | 12m12s | Aurora DSQL |
| MySQL, 16 tables | 320M | 27m | The task's CPU. All 16 vCPUs were busy. |
| MySQL, one table, Full load only, read by one session | 75M of 150M | Stopped at 25m | One CPU core |
| MySQL, one table, Full load + CDC, read in 16 parts | 150M | 15m12s | The task's CPU. Aurora DSQL was also still dropping the previous copy. |

### What the results mean for you

- **Load several tables at once.** Reading and converting MySQL rows uses about one CPU core for each table
  or part. Set *Tables in parallel* to the number of vCPUs of the task, up to 16. A PostgreSQL load uses
  less CPU, because its values are copied unchanged.
- **Let the tool split a large table.** It does so by default if the first
  primary-key column is an integer. Aurora DSQL wrote one key range at about
  20,000 rows/s, whatever the number of batches in flight. This was measured in October 2026, before the
  November 2026 storage upgrade. AWS says that the upgrade raises write throughput, most for a table whose
  primary key always increases.
- **Read one huge MySQL table in parts.** By default, one session reads the table, at the speed of one core.
  With **Full load + CDC** and a binlog start point, you can set *Reader shards per large table* to read it
  on several cores. The copy is consistent only after CDC replays the changes
  ([§3.8](03-full-load.md#38-parallel-loading)).
- **Do not judge a load by its first minute.** Aurora DSQL starts a new table on one partition and splits it
  as it grows.
- **Expect differences between runs.** The same MySQL load ran up to about 1.8 times faster on one Fargate
  host than on another.
- **An earlier copy can slow the next load.** After a table of 75M rows was dropped, Aurora DSQL worked on it
  in the background for over an hour.

The next table shows how much the split helped the 150M-row table, against one key range:

| Source | Speed with several key ranges |
|---|---|
| PostgreSQL | About 10 times faster overall |
| MySQL, read in parts | About 8 times faster overall |
| MySQL, read by one session | 2.8 times faster in the steady phase |

## CDC throughput

CDC sends each change from the source connector through Amazon MSK to the sink connector, which writes to
Aurora DSQL.

### Test setup

| Item | Value |
|---|---|
| Source connector | Debezium for MySQL on MSK Connect, 4 MCUs |
| Sink connector | 4 or 8 MCUs, with 4 to 8 tasks |
| Workload | Four ECS tasks that inserted about 20,000 rows/s in total into one source table |
| Measurement | MSK Connect metrics in CloudWatch, checked against the row count on Aurora DSQL |

The tool now deploys the source connector with 2 MCUs.

### Results

| *Sink compute (MCU)* | Speed | Sink CPU |
|---|---|---|
| 4 | ~21,000 rows/s | About 80% |
| 8 | ~26,000 rows/s | About 34% |

- **If the sink's CPU is high, raise *Sink compute (MCU)*.** The source connector had CPU to spare
  ([§7.2](07-performance-and-tuning.md#sink-compute)).
- **After that, the source is the limit.** One reader reads the binlog. A source with 2 vCPUs ran at 93% CPU
  and held CDC back until it was made larger. The source connector itself reached about 31,000 records/s.
- **Check for write conflicts before you blame Aurora DSQL.** In these runs, its `OccConflicts` metric stayed
  at 0.
- **A restart of the source needs no action.** CDC continued from its last position in the binlog, with no
  gap ([§7.2](07-performance-and-tuning.md#when-the-source-restarts)).

## Reproducing these measurements

[`deploy/run_measure_on_fargate.sh`](../../../deploy/run_measure_on_fargate.sh) measures a Full Load from a
MySQL source. It starts a one-time Fargate task with the network settings of your deployed app.

> [!WARNING]
> The measurement drops the target tables and creates them again. Run it **only on a non-production
> target**.

### Before you start

- **List your tables.** The script accepts only the schemas in `scripts/_e2e_tables.py`. Add your schema, its
  tables and their primary keys to that file.
- **Build an image** that contains the changed file
  ([`deploy/build_in_codebuild.sh`](../../../deploy/build_in_codebuild.sh)).
- **Register a task definition for the test.** Copy the app's task definition, and change two things: use your
  image, and set the container's `entryPoint` to `["/bin/sh","-c"]`. Without the entry point, the task cannot
  run the measurement. Do not deploy this revision to the app's service. To repeat the runs above, also give the
  task 16 vCPUs and 120 GB of memory.
- **Store the source's username and password in AWS Secrets Manager,** as JSON with `username` and `password`.
  The app's task role can read secrets named `mysql-dsql-migrator/cdc/*`. It can also read the stack's
  `SourceSecretArn`, which the script uses if you leave out `DB_SECRET_ID`.

### Measure a Full Load

**To measure a Full Load on Fargate**

1. Drop the earlier copy of the tables on Aurora DSQL. Wait until `sys.jobs` shows no job that is submitted
   or processing.
2. Run the script:

   ```bash
   AWS_REGION=<region> APP_STACK=<app-stack> TASK_DEF=<test-task-definition> \
   DB_HOST=<source-host> DB_PORT=3306 DB_SECRET_ID=<secret-arn> \
   TARGET_ENDPOINT=<dsql-cluster-endpoint> \
   MEASURE_SCHEMA=<schema> MEASURE_TABLES="<table> <table>" \
   TABLE_PARALLELISM=16 VARIANTS=auto \
   deploy/run_measure_on_fargate.sh
   ```

   `VARIANTS=auto` measures the default settings. `VARIANTS=shard16` reads each large table in 16 key ranges.
3. Read the report in `perf-runs/auto-in-vpc.json`. It gives the speed for each table and over time, the
   retries, the write times, and when the index builds finished.

The script starts
[`scripts/measure_performance.py`](../../../scripts/measure_performance.py) in the task. For
the cases that the script does not cover, run `measure_performance.py full-load --yes` directly, with the
same connection variables. Add the following:

| Case | What to add |
|---|---|
| PostgreSQL source | The environment variables `PERF_SOURCE_ENGINE=postgres` and `DB_NAME=<database>` |
| Full load + CDC, with a MySQL table read in parts | `--cdc-mode --reader-shards 16 --table-parallelism 16` |
| Wait for Aurora DSQL's background jobs before the load | `--wait-sys-jobs` |

### Measure CDC

**To measure CDC**

1. Deploy the CDC infrastructure and start CDC.
2. Insert rows into the source at a steady rate.
3. In CloudWatch, open the `AWS/KafkaConnect` metrics. Read `SourceRecordWriteRate` for the connector whose
   name ends in `-debezium-source`, and `SinkRecordSendRate` for the one that ends in `-dsql-sink`.
4. Compare these rates with the growth of `COUNT(*)` on Aurora DSQL over a fixed time.

---

| ← Previous | Next → |
| :--- | ---: |
| [11. Customer FAQ](11-customer-faq.md) | [13. Excluding tables and columns](13-excluding-tables-and-columns.md) |
