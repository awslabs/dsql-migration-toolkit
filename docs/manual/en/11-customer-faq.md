# 11. Customer FAQ

[User Manual](README.md) › 11. Customer FAQ

_Language: **English** | [한국어](../ko/11-customer-faq.md) | [日本語](../ja/11-customer-faq.md)_

This page gives short answers to the questions customers ask most, with a link to the
chapter that has the detail. If you have not started yet, read
[Chapter 0 — Before you begin](00-before-you-begin.md) first.

**Topics**

- [A. Getting started & general](#a-getting-started--general)
- [B. Full Load (the bulk copy)](#b-full-load-the-bulk-copy)
- [C. CDC (streaming replication)](#c-cdc-streaming-replication)
- [D. Schema & type conversion](#d-schema--type-conversion)
- [E. Validation & correctness](#e-validation--correctness)
- [F. Cut-over, rollback & operations](#f-cut-over-rollback--operations)
- [G. Where to go next](#g-where-to-go-next)

## A. Getting started & general

**Q1. What does this tool migrate, and in which direction?**

It migrates Amazon RDS and Aurora databases to Amazon Aurora DSQL, in that direction only.

| Source | Versions tested end to end |
|---|---|
| RDS for MySQL, Aurora MySQL | 5.7, 8.0, 8.4 |
| RDS for PostgreSQL, Aurora PostgreSQL | 13–18 |

The tool never changes your source data. A **Full load only** migration writes nothing on the
source. A migration with **CDC** (change data capture, which copies ongoing changes) does this:

- **MySQL:** a Full load + CDC run executes one `FLUSH BINARY LOGS`, unless the source has
  `gtid_mode=ON`. The source user needs the `RELOAD` privilege for it.
- **PostgreSQL:** CDC creates a replication slot and a publication. The tool removes them when
  you delete the CDC infrastructure. If you changed a table's key for Aurora DSQL, the tool
  also sets `REPLICA IDENTITY FULL` on that source table.

For the exact list, see [§1.1](01-setup.md#11-prerequisites).

**Q2. Is Aurora DSQL a drop-in replacement for my source engine (Aurora MySQL /
PostgreSQL)?**

No. Plan for changes in your schema and, in places, in your application. The main
differences are:

- It uses the PostgreSQL wire protocol, so a MySQL application needs a PostgreSQL driver
  and dialect.
- You sign in with short-lived IAM tokens, not a password.
- It uses optimistic concurrency: when two transactions conflict, one fails with SQLSTATE
  `40001`. Your application must run that transaction again.
- A transaction can change at most 3,000 rows, and one value can hold at most 1 MiB.
- It has no event scheduler.

Foreign keys, triggers and PL/pgSQL routines are supported
([Q20](#d-schema--type-conversion)). The **Evaluation** step lists what must change in your
schema. See [§6.1](06-limitations.md#61-aurora-dsql-feature-limits-your-schema-must-fit-these).

**Q3. Should I run the tool locally, deploy it on ECS Fargate, or run it on a single EC2
host?**

Run it locally to evaluate, and on ECS Fargate for a real migration. The web UI is the
same in all three.

| Option | Choose it for | How you open it |
|---|---|---|
| **Run locally** | An evaluation or a small migration | `http://127.0.0.1:8080` |
| **ECS Fargate** | A production migration, or a team that shares the tool | An Application Load Balancer, with an optional Amazon Cognito sign-in |
| **Single EC2 host** | A network or an account that ECS Fargate does not fit | A Session Manager port-forward |

The single EC2 host helps in two situations:

- You have no VPN into the VPC and no domain name.
- Your account cannot use containers.

To set up each option, see [Chapter 1](01-setup.md) and the
[deployment guide](../../../deploy/DEPLOYMENT.md).

**Q4. Do source and target have to be in the same AWS region?**

Yes. The source, the Aurora DSQL cluster and the optional CDC pipeline must be in the same
Region. Cross-Region migration is not supported.

**Q5. What are the two data paths, and which do I need?**

Choose by how long your application can stop writing.

| Your situation | Use |
|---|---|
| Writes can stop while the data is loaded and validated | **Full load only** |
| Writes can stop only briefly | **Full load + CDC** |

- **Full load only** copies the tables once. It has no streaming infrastructure to pay for.
- **Full load + CDC** copies the tables, then keeps Aurora DSQL up to date while the source stays
  live. It adds Amazon MSK and MSK Connect, which cost money while they are deployed.

For example, if the load and the validation take 6 hours, **Full load only** needs 6 hours or
more without writes. See
[Chapter 0](00-before-you-begin.md#choose-a-migration-type).

**Q6. Does the tool cut over my application for me?**

No. *Cut over* means switching your application from the source to Aurora DSQL. You decide
when to do it, and you change the application's connection yourself. The **Cut over** step
shows the steps to follow. See
[Chapter 10](10-cut-over.md).

## B. Full Load (the bulk copy)

**Q7. How does Full Load work — and is it safe for very large tables?**

Full Load reads each table in primary-key order, one page at a time, and writes the rows
as it reads them. It never holds a whole table in memory, so memory use does not grow with
the table's size. See [Chapter 3](03-full-load.md).

**Q8. Is Full Load idempotent? What if it's interrupted?**

Yes. Loading a row again never creates a duplicate. After a stop, a crash or a task
replacement, choose **Retry unfinished tables**:

- Tables that finished are kept.
- Each unfinished table is read again from its start, however large it is. The rows already
  written are skipped.
- With **Drop & reload**, the unfinished table is recreated first.

One table that fails does not stop the others. See [§3.7](03-full-load.md#37-resumability).

**Q8a. What if the source Aurora cluster fails over mid-load?**

Usually you do nothing. The tool reads the affected table again by itself and skips the rows
already written. It makes up to 3 attempts in all. The first wait is 15 seconds, and later
waits are longer.

You must act in two cases:

- **You run Full load only, and the source took writes during the load.** Rows that changed
  between the two reads can be out of date. Run the load again with **Drop & reload**. In a
  Full load + CDC run, CDC corrects those rows.
- **You run Full load + CDC from MySQL, and you set *Reader shards per large table* to 2 or
  more.** A table that was being read in separate parts fails instead. Choose
  **Retry unfinished tables**. See [§3.8](03-full-load.md#38-parallel-loading).

Only a lost connection is retried this way. A data or schema error fails the table at once.

To change the number of attempts, set `DSQL_MIGRATOR_FULL_LOAD_SOURCE_RETRY_ATTEMPTS`. A value
of 1 means no retry.

**Q9. Does Full Load need binary logging on the source?**

No. Full Load needs only a user that can read the source. Binary logging, logical
replication and a replication user are needed only for CDC (Q12).

**Q10. Can I tune Full Load throughput?**

Yes, but start with the defaults. For a large run, change *Tables in parallel* first.

- *Tables in parallel* (`DSQL_MIGRATOR_FULL_LOAD_TABLE_PARALLELISM`, default 4): set it to
  the task's vCPU count, up to 16. Lower it to protect a busy source.
- *Rows per batch* (`…_BATCH_ROWS`, default 2000) rarely needs a change. The maximum is
  3000, the Aurora DSQL limit per transaction.
- *Batches per table* (`…_BATCH_PARALLELISM`, default 8) rarely needs a change. It is how many
  batches one table writes at the same time, and the tool often uses fewer.

The tool limits the batches in flight, which are the batches being written at one moment:

- At most 2 per key range, but never fewer than 4 per table or part unless *Batches per table*
  is lower. A *key range* is a set of neighboring primary-key values.
- At most 128 per run.

You can change the three settings in two places:

- **Settings → Full Load:** the change applies to the next run, with no restart. It is lost
  when the app restarts.
- **An environment variable:** the change takes effect after you restart the app or, on
  Fargate, redeploy it. It stays until you change it again.

A value that is out of range or not a whole number is refused. See
[§7.2](07-performance-and-tuning.md#72-tuning-parallelism) and the
[environment variables](../../../deploy/REFERENCE.md#environment-variables).

**Q11. Why does raising parallelism sometimes not speed things up?**

Because more batches do not help when they write to the same key range. Aurora DSQL stores a
table by primary key, and each key range takes writes at a limited rate. Extra batches only
wait and add cost.

We measured about 20,000 rows/s per key range in October 2026. That was before Aurora DSQL's
November 2026 storage upgrade, which AWS says raises write throughput.

By default, Full Load already writes a large table to several key ranges. For a MySQL source,
the task's CPU can also be the limit: each table that loads keeps about one core busy.

**The same limit applies to your application after cut over.** With `AUTO_INCREMENT` or
`serial`, every new key is larger than the last one, so all inserts go to one key range.
Evaluation reports such keys, and Schema Conversion offers other key strategies. See
[§7.1](07-performance-and-tuning.md#primary-key-strategy--avoid-hot-partitions).

## C. CDC (streaming replication)

**Q12. What does CDC require on the source?**

It needs the source's change log (the binlog on MySQL, the WAL on PostgreSQL) and a user that
can read it. The tool's prerequisite check blocks CDC until the required settings are in place.
For the steps, see [§1.6](01-setup.md#16-prepare-the-source-for-cdc).

**MySQL source**

- Set `binlog_format=ROW` and `binlog_row_image=FULL`, and leave
  `binlog_row_value_options` empty. On RDS and Aurora, use a parameter group.
- Use a user with replication privileges. Full load + CDC also needs `RELOAD`, unless the
  source runs `gtid_mode=ON`.
- Raise the binlog retention with `mysql.rds_set_configuration`. When CDC starts, the source
  must still have its log from the start of the Full Load. If you set no retention, Aurora
  MySQL usually removes the log within a day, and RDS for MySQL does not retain it. The check only
  warns about this. See [§1.6](01-setup.md#16-prepare-the-source-for-cdc).

**PostgreSQL source**

- Set `rds.logical_replication=1` in a custom parameter group and reboot the writer. This
  gives `wal_level=logical`.
- Connect to the writer, with a user that has replication rights.
- Give every replicated table, and every partition, a usable `REPLICA IDENTITY`. This setting
  tells PostgreSQL how to identify a changed row. A valid primary key that is not `DEFERRABLE`
  is enough.
- If a table or partition has no such key, set `REPLICA IDENTITY FULL`. It works for any table
  except, on PostgreSQL 18, one with a generated column.
- Keep a replication slot and a WAL sender free. The check only warns when none is free.

> [!WARNING]
> On PostgreSQL, the tool's replication slot keeps WAL on the source until CDC reads it. A
> slot that nobody reads can fill the source's disk. Watch `wal_status`, and delete the CDC
> infrastructure when you no longer need it.

**Q13. How is the Full Load → CDC handoff "gapless"?**

No change is missed between the two steps, because CDC starts from the point where Full Load
began. Full Load records the source's log position when it starts its copy. This position is
called the **watermark**:

- **MySQL:** a GTID or a binlog position.
- **PostgreSQL:** a WAL position.

For example, a row changes at 10:05 during a load that started at 10:00. CDC reads from 10:00,
so it applies that change. If the load already copied the new values, CDC writes them again to
the same row. It creates no duplicate.

This works only while the source still has its log from the watermark on. See
[§4.3](04-cdc-and-dsql-constraints.md#43-the-gapless-full-load--cdc-handoff).

**Q14. What does CDC replicate — and what does it NOT?**

CDC replicates row changes: `INSERT`, `UPDATE` and `DELETE`. It does not replicate schema
changes (DDL).

If you change the source's schema while CDC runs, make the same change on Aurora DSQL
yourself:

- **An added or renamed column:** choose **Fix target schema…** on the CDC step.
- **Any other change:** see
  [§4.2](04-cdc-and-dsql-constraints.md#42-cdc-replicates-data-not-schema--important).

Until you do, a row that no longer fits its table is usually set aside as a **dead letter**: it
is reported, but not written to Aurora DSQL. Cut over stays closed until that table matches in a
checksum validation.

Some schema changes leave no dead letter. After every schema change on the source, validate with
**Row count + checksum** (Q22).

**Q15. Why a custom DSQL sink connector instead of a stock JDBC sink?**

Because a stock sink does not handle three Aurora DSQL rules. The *sink connector* is the part of
CDC that writes the changes to Aurora DSQL. It must do the following:

- **Retry conflicts.** After a write conflict (`40001`), the whole transaction must run again.
- **Renew sign-in tokens.** They are short-lived, so a long stream needs new ones.
- **Set aside a row that can never be written**, for example one over a size limit, without
  stopping the stream.

The tool deploys the connector for you. See
[§4.1](04-cdc-and-dsql-constraints.md#41-the-pipeline).

**Q16. Can CDC be paused, and is it billable?**

You can stop CDC and start it again, but you still pay while it is stopped. **Stop CDC**
removes the two connectors. The MSK Serverless cluster stays and keeps billing, and so does
a NAT gateway if the tool created one.

To end the cost, delete the infrastructure after cut over: **Start over** (at the bottom of the
sidebar) → **Delete all CDC infrastructure**. For prices, see
[Estimated cost](../../../deploy/DEPLOYMENT.md#estimated-cost). A Full Load alone creates
none of this.

**Q17. How long do the CDC steps take — and why so long?**

Deploying often takes 2–5 minutes, and starting 5–6 minutes. They are separate steps, so plan
time for both, and plan for the longer times in this table. With Full load + CDC, deploy while
the Full Load runs: then only the start is left, and the tool can make it by itself
([§4.3](04-cdc-and-dsql-constraints.md#start-cdc)). Most of the time is AWS creating or
removing resources.

| Operation | Time | What it waits for |
|---|---|---|
| **Deploy CDC infrastructure** | 2–5 minutes. Allow 20. | The MSK Serverless cluster |
| **Start CDC** | 5–6 minutes. Allow 30. | The two MSK Connect connectors |
| **Delete CDC infrastructure** | 2–5 minutes | The removal of the stack's resources |

The activity log records the result and the elapsed time of each operation.

**To restart CDC**, choose **Stop CDC** and then **Start CDC**. You do not need to delete and
deploy again. CDC continues from where it stopped.

> [!IMPORTANT]
> Do not leave CDC stopped for long. Changes that were not yet applied wait in the CDC topics on
> Amazon MSK, and the next start applies them. Therefore the resume is gapless only while the
> topics still retain them. For the retention period, see
> [§4.3](04-cdc-and-dsql-constraints.md#starting-again).

## D. Schema & type conversion

**Q18. How does the tool decide what can move?**

The **Evaluation** step gives every object one of three grades.

| Grade | Meaning | What you do |
|---|---|---|
| **Automatic** | The tool converts it. | Nothing |
| **Review needed** | It needs a decision or a change in your application. | Decide before you load. |
| **Unsupported** | The tool has no conversion for it. | Redesign it before you load. |

See [Chapter 2](02-evaluation-and-schema-conversion.md).

**Q19. How are source data types mapped to DSQL?**

Most types map directly, and Evaluation reports the ones that need your attention. Full Load
and CDC use the same mapping.

**MySQL source.** These are the types customers ask about most:

| MySQL type | Aurora DSQL type | What to know |
|---|---|---|
| `TINYINT(1)` | `boolean` | A value other than 0 or 1 stops the load of that table. |
| Unsigned integers | The next type that holds every value | `BIGINT UNSIGNED` becomes `numeric(20,0)`. |
| `BIT(n)` | An integer type, or `numeric(20,0)` | Aurora DSQL has no column type `bit`. |
| `DECIMAL(p,s)` | `numeric(p,s)` | Precision and scale are kept. |
| `DATETIME` | `timestamp` | The value is copied as it is, with no time zone shift. |
| `ENUM` | `text` with a `CHECK` | Aurora DSQL has no `ENUM`. |
| `BLOB`, `BINARY` | `bytea` | The bytes are kept. You can change a `BINARY(16)` column to `uuid`. |
| `JSON` | `json` | The checksum in Validation leaves it out (Q22). |

If your source does not run in UTC and a `DATETIME` default reads the clock, such as
`CURRENT_TIMESTAMP`, read the `SOURCE_TIME_ZONE` finding in Evaluation.

**PostgreSQL source.** The types Aurora DSQL supports stay the same, with one exception: a
`character varying` with no length is created as `text`. Such a `varchar` holds at most
65,535 bytes per value on Aurora DSQL, and a `text` holds 1 MiB.

Other types need your review:

| PostgreSQL type | What happens | Grade |
|---|---|---|
| Arrays | `jsonb`, or a child table | **Review needed** |
| `money` | `numeric(23,4)` | **Review needed** |
| `enum`, geometric, `xml`, `bit`, `tsvector`, range types | `text` | **Review needed** |
| Domain | Create the domain on Aurora DSQL first. | **Review needed** |
| Composite types, extension types such as pgvector | No conversion. Remodel the column. | **Unsupported** |

A `STORED` generated column is kept. A `VIRTUAL` one becomes an ordinary column, and your
application must compute its value.

For every type, see
[§2.3](02-evaluation-and-schema-conversion.md#23-type-mapping-reference).

**Q20. What happens to foreign keys, triggers, and stored procedures?**

The tool re-creates foreign keys. You re-create triggers and routines yourself.

**Foreign keys.** Aurora DSQL supports and enforces them. The tool adds them when you choose
**Apply foreign keys**, after the data is in place:

- **Full load only:** after the Full Load.
- **A CDC migration:** at cut over.

A key enforces new writes at once. Aurora DSQL then checks the rows already loaded, in the
background.

What foreign keys mean for your application:

- They add reads to your writes, and a conflict fails with `40001`. Retry it.
- Rows that `CASCADE`, `SET NULL` or `SET DEFAULT` change count toward the 3,000-row limit.
- You can choose to leave foreign keys out and enforce them in the application.

On PostgreSQL, `MATCH FULL`, `DEFERRABLE` and `INITIALLY DEFERRED` are kept. Two kinds of
PostgreSQL 18 key are not created:

- `NOT ENFORCED` (finding `PG_FK_NOT_ENFORCED`).
- `FOREIGN KEY … PERIOD` (finding `PG_FK_PERIOD`). Enforce this one in your application.

**Triggers, functions and procedures.** Aurora DSQL supports them in SQL and PL/pgSQL, but
the tool does not migrate them. Evaluation lists each one and says how to re-create it.

- **MySQL source:** rewrite it in PL/pgSQL.
- **PostgreSQL source:** you can usually create it from its own definition.
- **When to create triggers:** only after the data is loaded. For a CDC migration, create them
  at cut over, after the last changes have arrived. A trigger that exists earlier runs again on
  rows that already hold its result.

Rare cases on PostgreSQL:

- Aurora DSQL has no `TRUNCATE`. Re-create a `TRUNCATE` trigger as a statement-level `DELETE`
  trigger that acts only on the deletes that empty the table.
- A PostgreSQL aggregate or window function you defined, or a routine in a language other than
  SQL or PL/pgSQL, is **Unsupported**.

**Scheduled jobs.** Aurora DSQL has no scheduler, so move the jobs to EventBridge / Lambda.

- **MySQL source:** Evaluation lists each event as **Unsupported**.
- **PostgreSQL source:** Evaluation does not list the jobs of `pg_cron` on PostgreSQL, only the
  extension itself (`PG_EXTENSION_UNSUPPORTED`). List its jobs yourself from the `cron.job` table.

See [§6.1](06-limitations.md#61-aurora-dsql-feature-limits-your-schema-must-fit-these).

**Q21. My table has no primary key. Can I migrate it?**

Not until you add one on the source. The tool reads and applies rows by primary key, so
Evaluation grades such a table **Unsupported** and Full Load refuses it.

If a `UNIQUE` index on `NOT NULL` columns already identifies each row, Evaluation names it. You
can use its columns for the primary key.

## E. Validation & correctness

**Q22. How do I know the migration is correct?**

Run the **Validation** step. It compares the source with Aurora DSQL, table by table. You
choose how deep it looks.

| Option | What it compares | What it finds |
|---|---|---|
| **Row count** (default) | The exact number of rows | Missing or extra rows |
| **Row count + checksum** | The values in every row | Rows whose values differ |
| **Reconcile every record** | Every primary key, for tables with a single-column integer key | Which rows are missing or extra |

Use **Row count + checksum** for the final check before cut over. Equal row counts do not
prove that the values are equal.

**After you fix a table**, choose **Re-check** on that table. You do not need to run the whole
validation again.

**Cut over opens only on a match.** There is one exception: the only missing rows are the ones
that the load already reported as dropped. The Cut over step then asks you to accept that gap.

Two limits to know:

- **A checksum does not compare every column.** The report names the columns it leaves out:
  `FLOAT`, `DOUBLE` and `JSON` for a MySQL source, and `json` for a PostgreSQL source. It also
  leaves out some columns whose target type you changed
  ([§5.1](05-validation.md#columns-the-checksum-leaves-out)).
- **Fast sweep** saves time by running the deeper checks only on tables whose row counts differ.
  The report says which tables it verified by row count only, and lets you check them later.

See [Chapter 5](05-validation.md).

**Q23. The source keeps changing during migration — won't validation be wrong?**

It can show differences that are only changes still on their way. For the final decision,
stop writes on the source, let CDC finish, and then run Validation (Q27).

- **MySQL source:** the report says whether the source has changed since the Full Load. It
  calls this *drift*.
- **PostgreSQL source:** the report cannot tell. Wait until CDC has caught up, then validate.

See [§5.2](05-validation.md#52-live-source-drift).

**Q24. What happens to rows DSQL can't store (e.g. a value > 1 MiB)?**

The row is set aside and reported, and the other rows still arrive.

- **During Full Load**, the row is *quarantined*: it is not on Aurora DSQL, and the error log
  gives its primary key and the reason. If about 1,000 rows of one table are quarantined, that
  table fails.
- **During CDC**, the row becomes a *dead letter* (Q14).

The 1 MiB limit depends on the type. A `text` or JSON value is measured after Aurora DSQL
compresses it, so a larger value can still fit. A `bytea` value is measured as it is.

**To exclude a column with very large values**

CDC stops for every table when one change event is larger than 4 MiB. On MySQL, an `UPDATE`
event carries both the old and the new row, so a value of about 2 MiB can be enough. Exclude
such a column before you deploy the CDC infrastructure
([§4.5](04-cdc-and-dsql-constraints.md#45-the-1-mib-per-value-limit-and-the-dlq)).

1. On the Data Migration step, open **Exclude tables & columns...**.
2. In *Oversized-LOB candidates*, choose **Check sizes** to measure the columns.
3. Choose **+ add rule** for the column you want to exclude, then choose **Save**.

You cannot exclude a key column or a column whose domain is `NOT NULL`.

In an excluded column, the rows the tool writes hold NULL. Rows that were on Aurora DSQL before
CDC started keep their values. See
[§13.5](13-excluding-tables-and-columns.md#135-oversized-lob-candidates-and-check-sizes).

**Q25. What does "loud over silent" mean in practice?**

The tool stops and tells you, rather than change a value without telling you. For example,
these MySQL values stop the load of their table:

- a `TINYINT(1)` other than 0 or 1, for a `boolean` column
- a `TIME` that is negative or longer than 24 hours

To continue, do one of these, then run that table again:

- Fix the value on the source.
- Choose a type that holds the value. For example, use `smallint` instead of `boolean`.
- Exclude the column.

A load that did not finish is shown as failed, never as a success.

**The exceptions.** Three cases are still changed without an error:

- A `FLOAT` or `DOUBLE` value in a `numeric` column that keeps fewer decimal places.
- A PostgreSQL `numeric` without a precision. By default it is stored as `numeric(18,6)`.
- A value in a column whose type you changed to one that keeps less, such as a date and time in a `date`
  column.

See
[§3.6](03-full-load.md#36-how-failures-are-isolated--and-the-one-that-isnt).

## F. Cut-over, rollback & operations

**Q26. Is there downtime at cut-over?**

Yes. It depends on the path:

- **Full load only:** writes stop for the whole load and validation.
- **Full load + CDC:** writes stop only while the last changes arrive, you validate, and you
  switch and test the application.

**Q27. What's the safe cut-over sequence?**

For a CDC migration:

1. Let CDC catch up.
2. Stop writes on the source.
3. Wait at least 5 minutes after the last write. Then refresh the counts, and check that no
   table is behind and that the sink has not stalled.
4. Run Validation again with **Row count + checksum**. Continue only on a match. Equal row counts do
   not show an update that never arrived.
5. Apply the foreign keys, and create the triggers and routines your application needs.
6. Point the application at Aurora DSQL and test it.
7. Delete the CDC infrastructure.

For each step in full, see [§10.3](10-cut-over.md#103-cut-over-with-cdc). For the sequence for
**Full load only**, see [§10.2](10-cut-over.md#102-cut-over-after-a-full-load-only-run).

**Q28. Can I roll back?**

Yes. How easy it is depends on whether the application has written to Aurora DSQL.

| When you roll back | What it takes |
|---|---|
| Before the application writes to Aurora DSQL | Point the application at the source again. Nothing is lost. |
| After it writes to Aurora DSQL | The new rows are only on Aurora DSQL. You must copy them back, by hand or with a replicator that you prepared before cut over. |

Before you cut over:

- Decide what would make you roll back.
- Keep the source read-only, and do not delete it, until you have accepted Aurora DSQL.
- Turn on point-in-time recovery for the Aurora DSQL cluster (it is off by default), or back
  it up with AWS Backup.

A restore undoes a bad change on Aurora DSQL. It creates a new cluster with a new endpoint. It
does not take you back to the source.

**Rolling back with the data written in Aurora DSQL**

This tool replicates only toward Aurora DSQL. A separate open-source project,
[dsql-fallback-replicator](https://github.com/awslabs/dsql-fallback-replicator), replicates
the other way. After cut over, it copies each change from Aurora DSQL to a clone of your
original Aurora or RDS database. If you roll back, the application moves to that clone and
keeps the data it wrote in Aurora DSQL.

Before you choose it:

- **Check the version.** The clone must be Aurora MySQL version 3, Aurora PostgreSQL 15,
  RDS for MySQL 8.0.23 or RDS for PostgreSQL 15, or later.
- **Check the location.** The clone must be in the same account and Region.
- **Plan for its cost:** an EC2 host, a Kinesis data stream and the clone.
- **Test it first, including a rollback dry run.** It is not an AWS service, and AWS Support
  does not cover it. Its README says that RDS targets are not yet tested end to end.
- **Prepare it days before the cut over.** It captures only the changes made after its Aurora
  DSQL change stream is active.

On the cut-over day, stop this tool's CDC before you start the replicator. If both run, each
undoes the other's changes. The order is:

1. Stop writes on the source.
2. Let CDC finish, then validate.
3. Choose **Stop CDC**.
4. Create the clone.
5. Switch the application, and start the replicator.

For the full procedure, see
[§10.5](10-cut-over.md#return-with-the-data-written-in-aurora-dsql).

**Q29. What credentials and permissions are needed, and how is my data protected?**

You need a database user for the source and an IAM identity for Aurora DSQL.

- **Source:** a user name and password, typed in or read from AWS Secrets Manager. IAM
  authentication is not supported. A user that can read is enough for Full Load. CDC adds
  replication privileges ([§1.6](01-setup.md#16-prepare-the-source-for-cdc)).
- **Aurora DSQL:** IAM tokens. There is no database password.

**How your data is protected**

- Connections to Aurora DSQL always use TLS. The tool verifies the certificate and host name of
  the cluster before it sends the token. CDC does the same from sink plugin v61.
- Connections to the source use TLS when the source offers it. To enforce it, turn on
  **Require TLS** on the Connect screen ([§1.5](01-setup.md#source-fields)), or set
  `require_secure_transport` (MySQL) or `rds.force_ssl` (PostgreSQL) on the source. The
  certificate of the source is not verified.
- The tool keeps credentials only in memory, never on disk or in logs, reports or saved state.
  The one exception is the CDC source secret described below.
- Logs and reports hold primary keys and counts, not whole rows. The Full Load error log
  shows a key value only if it is an integer, a boolean or a UUID. It hides an email address,
  for example.
- An error can also quote the one value that Aurora DSQL refused, such as text in a `uuid`
  column. The error log keeps it, because it helps you find the row in the source.
- AI assist (Amazon Bedrock) is off by default. It only advises, and is never part of the data
  path. It does not receive the refused value ([§9.5](09-query-validation.md#95-the-ai-dba--your-app-wide-assistant)).

**Who needs the IAM permissions**

- **Run locally:** your own AWS identity needs them, including the broad CDC set if you use
  CDC.
- **On ECS Fargate or the EC2 host:** the stack creates the roles, so the person who deploys the
  app stack needs permission to create IAM roles. The app itself has a small role. It takes the
  CDC deploy role only for operations on the CDC stack: to deploy, start, stop and delete CDC,
  and to read its status.

This table lists the permissions for each feature. A Full Load needs none of the CDC permissions.

| For | IAM permissions |
|---|---|
| Aurora DSQL (always) | `dsql:DbConnect`, `dsql:DbConnectAdmin`, `dsql:GetCluster` |
| A source password in Secrets Manager | `secretsmanager:GetSecretValue`, `rds:DescribeDBInstances`, `rds:DescribeDBClusters` |
| AI assist | `bedrock:InvokeModel`, `bedrock:InvokeModelWithResponseStream` |
| CDC | The broad CDC set, listed below |

The CDC set is the right to create, update and delete:

- CloudFormation stacks, EC2 networking and IAM roles
- MSK and MSK Connect resources
- CloudWatch and S3 resources
- the source secret in Secrets Manager

For the exact CDC actions, see the roles in
[`deploy/cloudformation.yaml`](../../../deploy/cloudformation.yaml).

**The CDC source secret**

This applies only if you typed the source password in. The CDC connector reads the password from
Secrets Manager, so **Deploy CDC infrastructure** stores it in the secret
`mysql-dsql-migrator/cdc/<CDC stack name>/source`. **Delete CDC infrastructure** schedules
that secret for deletion.

If the source user or password changes later:

1. On the Connect step, test the source connection with the new user name and password.
2. If CDC is running, choose **Stop CDC**.
3. Choose **Start CDC**. It saves the user name and password in the secret before the connector
   starts.

**Start CDC** saves the user you are connected with. Before you choose it, connect as the CDC
user, with the source host name that the CDC infrastructure uses.

The secret is encrypted with the AWS managed key `aws/secretsmanager`. If that is enough for you,
go to the next question.

To use your own KMS key instead, set `DSQL_MIGRATOR_CDC_SECRET_KMS_KEY_ID` to its key ID, ARN or
alias before the first **Deploy CDC infrastructure**. The setting applies only when the secret is
created:

- A secret that already exists keeps its key.
- A secret scheduled for deletion less than 7 days ago also keeps its key, because the next
  deploy restores it.

**To use your own KMS key**

1. In the key policy, allow these two identities:
   - the identity the app runs as: `kms:GenerateDataKey` and `kms:Decrypt`
   - the CDC connectors' role: `kms:Decrypt`

   The CDC stack generates the name of the connectors' role, so you may not know it in advance.
   You can allow the principals of your account instead, with two conditions:
   - `kms:CallerAccount` is your account ID.
   - `kms:ViaService` is `secretsmanager.<region>.amazonaws.com`.
2. Set the variable where the app runs:
   - **Locally:** export it in the shell that starts the app. The app does not read it from
     `.env`.
   - **On the EC2 host:** run this command in a Session Manager session. Do not open
     `/etc/dsql-migrator.env`, because it also holds the app's cookie-signing secret.

     ```bash
     echo 'DSQL_MIGRATOR_CDC_SECRET_KMS_KEY_ID=<key>' | sudo tee -a /etc/dsql-migrator.env >/dev/null
     ```

     Then restart the app with `sudo systemctl restart dsql-migrator`.
   - **On ECS Fargate:** the template has no parameter for this setting.
3. Choose **Deploy CDC infrastructure**.

**Q30. Can I run more than one migration / scale the tool horizontally?**

No. On ECS Fargate the tool runs as one task, and you must not raise the task count.

If the task is replaced, the saved progress stays in Amazon S3. A Full Load that was running
is interrupted. Choose **Retry unfinished tables** to continue it (Q8). See
[§6.3](06-limitations.md#63-deployment-limits-the-aws-hosted-form).

**Q31. How do I remove ALL the AWS infrastructure and start completely fresh?**

Delete the CDC infrastructure first, then the app, then the S3 bucket and anything you added by
hand. If you only want to repeat the migration on the same deployment, see
[Restart the migration only](#restart-the-migration-only) instead.

**To remove everything**

1. **Delete the CDC infrastructure**, if you deployed it, while the app is still running.
   Choose **Start over** (at the bottom of the sidebar) → **Delete all CDC infrastructure**. This also deletes the
   CDC source secret and, on PostgreSQL, the replication slot and the publication.

   This choice covers the CDC stacks that write to the connected Aurora DSQL cluster, so test the
   target connection first. A CDC stack of another cluster has its own **Also delete** box, which
   is off: another migration can still need it.

   **PostgreSQL source with Full load + CDC:** if you never deployed the CDC infrastructure, still
   choose **Start over** while the app is running. The Full Load created a replication slot, which
   keeps WAL on the source. The dialog offers to drop the slot and the publication.

   If it cannot drop the replication slot, it keeps that secret, because you need those
   credentials to drop the slot yourself.

   If this delete fails and you delete the stack in the CloudFormation console, the secret
   and the slot stay. The app then shows *CDC cleanup is not finished*. Choose
   **Finish cleanup** there. Do not delete a stack that, as the app says, belongs to another
   migration.

   If the app no longer runs, delete the CDC stack by hand. See
   [If the app is already gone](#if-the-app-is-already-gone).
2. **Delete the app stack.** The command lists what it deletes and asks you to confirm:

   ```bash
   uv run dsql-migration-toolkit destroy
   ```

   For a single EC2 host, add `--stack-name dsql-migration-toolkit-ec2`, or your own stack name.
   Its state volume stays and costs money until you delete it.
3. **Delete the build stack**, only if you built your own image with CodeBuild.
4. **Delete the tool's S3 bucket**, but only when no deployment of this tool is left in the same
   account and Region. They all use this bucket, and the delete cannot be undone. The bucket
   holds the CDC plugin files and, on ECS Fargate, the saved progress. Its name is one of these:
   - `mysql-dsql-migrator-plugins-<account>-<region>-an`
   - `mysql-dsql-migrator-plugins-<account>-<region>`, from an earlier version, or in
     me-south-1 and me-central-1

   First check that your account owns it, with
   `aws s3api head-bucket --expected-bucket-owner`. Then delete it with `aws s3 rb` and
   `--force`.
5. **Delete the self-signed test certificate**, if you used one, and any Route 53 record you
   added.
6. **Check that no stack remains** whose name starts with `mysql-dsql-*`,
   `dsql-migration-toolkit*` or `dsql-cdc-*`.

For all the commands, see
[Remove everything, by hand](../../../deploy/REFERENCE.md#remove-everything-by-hand).

### If the app is already gone

Delete the CDC stack by hand. The default name is `dsql-cdc-stack`. An older stack can be named
`mysql-dsql-cdc-stack`.

Deleting the stack does not remove these, so delete them yourself:

- The CDC source secret in Secrets Manager.
- On PostgreSQL, the replication slot. Until you drop it, it keeps WAL on the source.
- On PostgreSQL, the publication.

For the commands, see
[Remove the CDC infrastructure without the app](../../../deploy/REFERENCE.md#remove-the-cdc-infrastructure-without-the-app).
Start there before you delete the stack, because the stack holds the names of the slot and the
publication. Then continue with step 2 above.

### Restart the migration only

Choose **Start over** at the bottom of the sidebar. In a narrow window, open the sidebar with the menu
icon at the top left. Start over clears the session: the connections, the plan and the progress. It
deletes AWS resources only if you choose that in its dialog. CDC that writes to another Aurora DSQL
cluster stays as it is, unless you select its own box.

Start over also stops a running evaluation, Full Load or validation. A stopped Full Load
finishes the batches it is writing. The rows already written stay in Aurora DSQL. A running
schema apply cannot be stopped, so it finishes in the background.

Two cases need one more action:

- **If CDC has streamed on the stack you keep**, a new Full load + CDC run needs a new
  deployment of it. Choose **Delete CDC infrastructure**, then deploy again. The Full
  Load step refuses a new start point until then ([§3.5](03-full-load.md#a-new-start-point-needs-new-cdc-topics)).
- **If the target tables still hold rows from the earlier run**, choose **Drop & reload** in
  the Start Full Load dialog. The default, *Append*, keeps those rows as they are.

## G. Where to go next

- **Plan your migration and choose a migration type:** [Chapter 0 — Before you begin](00-before-you-begin.md).
- **Check the limits:** [Chapter 6 — Limitations](06-limitations.md).
- **Cut over:** [Chapter 10 — Cut over](10-cut-over.md).

---

| ← Previous | Next → |
| :--- | ---: |
| [10. Cut over](10-cut-over.md) | [Appendix: Performance test results](12-performance-test-results.md) |
