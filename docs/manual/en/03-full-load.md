# 3. How Full Load works

[User Manual](README.md) › 3. How Full Load works

_Language: **English** | [한국어](../ko/03-full-load.md) | [日本語](../ja/03-full-load.md)_

> **Leaving tables or columns out?** See [13. Excluding tables and columns](13-excluding-tables-and-columns.md): an excluded column loads as NULL on Aurora DSQL.

A Full Load copies the existing rows of your source database, MySQL or PostgreSQL, into
Aurora DSQL. You run it from the **Data Migration** step, after you apply the schema. It
only reads your tables, and you can retry it without creating duplicate rows.

**Topics**

- [Run a Full Load](#run-a-full-load)
- [3.1 The big picture](#31-the-big-picture)
- [3.2 Streaming export — bounded memory at any table size](#32-streaming-export--bounded-memory-at-any-table-size)
- [3.3 Type conversion on the fly](#33-type-conversion-on-the-fly)
- [3.4 Batched, idempotent, bounded-parallel load](#34-batched-idempotent-bounded-parallel-load)
- [3.5 The watermark — the bridge to CDC](#35-the-watermark--the-bridge-to-cdc)
- [3.6 How failures are isolated — and the one that isn't](#36-how-failures-are-isolated--and-the-one-that-isnt)
- [3.7 Resumability](#37-resumability)
- [3.8 Parallel loading](#38-parallel-loading)

## Run a Full Load

### Before you start

- Apply the converted schema ([Chapter 2](02-evaluation-and-schema-conversion.md)). The load
  needs the target tables to exist.
- For **Full load only**, stop writes to the source if the copy must include every change.
  The load copies one moment of each table and nothing after it.
- On a busy production source, read
  [§7.3](07-performance-and-tuning.md#73-minimizing-impact-on-the-source) first.

### Start and watch the load

**To start a Full Load**

1. Open the **Data Migration** step. Choose the migration type and select the tables.
2. Under **Prerequisites**, run the checks. Fix every failed required check, then continue to
   **Full Load**.
3. Choose **Start Full Load**. The tool checks the target and opens a confirmation dialog.
4. If selected tables already hold rows, choose what to do with those rows:

   | Choice | What happens | When to use it |
   |---|---|---|
   | **Append** (default) | Existing rows stay as they are. Only missing rows are added. | You continue an earlier copy. |
   | **Drop & reload** | The tables are dropped, recreated from your applied schema and loaded again. | You want a fresh copy, or CDC will start from this load. |

5. Read the other notices in the dialog, such as triggers on the target
   ([§3.4](#triggers-on-the-target-tables)). With Full load + CDC, the tool can also start CDC
   when the load is done ([§4.3](04-cdc-and-dsql-constraints.md#start-cdc)). Then confirm.

> [!WARNING]
> **Drop & reload** permanently deletes the rows those tables hold on Aurora DSQL. Their
> triggers and foreign keys are dropped too.

An empty table whose primary key differs from the one you applied in Schema Conversion is
recreated in either case. The dialog lists it.

**To watch the load**

1. Read the overall share of rows above the progress table, then each table's row. Tables with a
   problem come first:

   | Column | What it shows |
   |---|---|
   | **Status** | *Pending*, *In progress*, *Done* or *Failed*. An amber *N dropped* means that rows were quarantined ([§3.6](#36-how-failures-are-isolated--and-the-one-that-isnt)). |
   | **Rows (target / source est.)** | Rows on the target, and an estimate of the source rows. The two can differ on a complete load. |
   | **Time** | The time left while the table loads, then the total time. |
   | **Attempts** | How often the table was tried. |

2. To stop, choose **Stop Full Load**. Batches in flight finish first. Loaded tables are
   kept, and you can retry the rest.

At the end, the page says *Updating identity sequences*. With hundreds of tables, this can take
about a minute.

### After the load

| Result | Next step |
|---|---|
| Every table is *Done*, **Full load only** | Choose **Apply foreign keys** if the step shows it ([Chapter 2](02-evaluation-and-schema-conversion.md#foreign-keys)). Then run Validation ([Chapter 5](05-validation.md)). |
| Every table is *Done*, **Full load + CDC** | Choose **Continue to CDC** ([Chapter 4](04-cdc-and-dsql-constraints.md)). Foreign keys are applied at cut over. |
| A table failed or rows were quarantined | Follow [What to do](#what-to-do). |
| A notice says that identity sequences are not updated yet | Go on. Before you cut over, run Validation or choose **Sync identity sequences** on **Cut over**. |

### Load tables again

| Action | What it loads | CDC start point |
|---|---|---|
| **Retry unfinished tables** | Only the tables that did not finish. You can clear any of them in the dialog. | Kept |
| **Reload specific tables** | The loaded tables that you tick. The button appears when every table has loaded. | Kept |
| **Reload**, on a table with quarantined rows | That table. | Kept |
| **Re-run Full Load**, or **Re-run all tables** after a run that left unfinished tables | Every selected table. | New |

On a migration whose CDC stack has already streamed, a new start point needs more steps. See
[A new start point needs new CDC topics](#a-new-start-point-needs-new-cdc-topics).

### Load from the command line (optional)

For a MySQL source, `scripts/run_full_load.py` runs the same load without the web UI, for
example for automation. It prints a plan first, and loads when you add `--yes`. See
[`scripts/README.md`](../../../scripts/README.md).

- **`--clean`** drops and recreates the target tables before the load.
- **`--watermark-out`** saves the CDC start point to a file. The run is then a Full load + CDC
  load, so it can write `FLUSH BINARY LOGS` to the source
  ([§3.1](#what-the-tool-writes-to-your-source)).

## 3.1 The big picture

A Full Load does the following:

1. It records a **watermark**: the point in the source's change stream where CDC starts
   later.
2. It reads each table in primary-key order, one page of rows at a time.
3. It converts each value to its Aurora DSQL form.
4. It writes the rows to Aurora DSQL in small batches, many at a time. The tables already
   have their secondary indexes.

### What the tool writes to your source

The load never changes your data. The following table lists the only writes the tool makes
to a source.

| Run | What the tool writes to the source |
|---|---|
| MySQL **Full load + CDC**, source not running `gtid_mode=ON` | One **`FLUSH BINARY LOGS`** statement. It needs the `RELOAD` privilege, writes no data and locks no table. The binlog moves to a new file ([§3.5](#mysql-making-the-start-point-exact)). |
| PostgreSQL **CDC** | A logical replication slot, and a publication for exactly the migrated tables. Both are dropped when you delete the CDC infrastructure. |
| PostgreSQL **CDC**, in some cases | `REPLICA IDENTITY FULL` on a re-keyed table. The publication's `publish_via_partition_root` setting, if it needs repair. A table that you select after the Full Load is added to the publication. |
| Any other run | Nothing. |

### PostgreSQL checks before the first write

For **Full load + CDC**, the tool checks the source before it creates the publication or the
slot. The run stops, and names the fix, in these cases:

- **A table has no usable `REPLICA IDENTITY`.** On PostgreSQL 18, a re-keyed table with a
  generated column stops the run too.
- **The replication slot name is taken.** A slot of that name is in use, belongs to another
  database, or is not a logical `pgoutput` slot. It can belong to another migration with the
  same CDC stack name. An inactive slot in this database is replaced.
- **The CDC stack name belongs to another migration.** The stack with this name writes to another
  Aurora DSQL cluster. Enter another name in the prerequisites or on the CDC step
  ([§4.3](04-cdc-and-dsql-constraints.md#if-the-cdc-stack-name-belongs-to-another-migration)).
  If the target connection is not tested yet, test it on the Connect step first.
- **`publish_via_partition_root` cannot be set** for a partitioned table. Run the
  `ALTER PUBLICATION` statement that the message names, as the publication's owner.

Two related cases do not stop the operation:

- At Start CDC, a failed repair of `publish_via_partition_root` does not stop the Start. The
  log names the same statement. The repair also fails when the session has no source password.
- A table that you select after the Full Load gets the `REPLICA IDENTITY` check on its own. If
  it fails, only that table is not loaded, and its row says why
  ([§13.7](13-excluding-tables-and-columns.md#137-changing-exclusions-later)).

## 3.2 Streaming export — bounded memory at any table size

The load reads each table page by page in primary-key order and writes the rows as they
arrive. Memory use does not grow with the size of the table.

Each table is copied as of **one consistent snapshot**, even while the source changes. The
one exception is a MySQL table read in separate parts ([§3.8](#38-parallel-loading)).

### Primary key requirements

**Every table needs a primary key**, with one or more columns. A table without one is
refused, and Evaluation marks it **Unsupported**. Aurora DSQL can create a table without one,
but this tool needs it to read the table and to apply changes. If a table's key always
increases, consider a composite key
([§7.1](07-performance-and-tuning.md#primary-key-strategy--avoid-hot-partitions)).

Some MySQL `ENUM` and `SET` key columns cannot be read in a safe order. The load stops such a
table instead of losing rows:

| MySQL key column | When the table stops | What to do |
|---|---|---|
| `ENUM`, `SET` | The members cannot be read exactly, or the source compares two members as equal, for example under a case-insensitive collation. | Follow the fix in the message, then retry the table. |

`TIME` and `BIT` key columns work like any other. If you add an `ENUM` or `SET` member on the
source, run Evaluation and Schema Conversion again, so that the target's `CHECK` lists it.

### Effect on a MySQL source

The load reads MySQL at `REPEATABLE READ`, even if the source is set to `READ-COMMITTED`. It
sets this for its own sessions only. The server's `transaction_isolation` does not change, and
no privilege is needed.

Each table read holds one InnoDB read view until it ends. On a write-heavy source, the
History List Length grows while a large table is read
([§7.3](07-performance-and-tuning.md#large-tables-on-a-write-heavy-source)).

## 3.3 Type conversion on the fly

The load converts each value to the column type that you applied in Schema Conversion
([full mapping](02-evaluation-and-schema-conversion.md#23-type-mapping-reference)).

**PostgreSQL source.** Supported values are copied unchanged, except for the rounding that
[§3.6](#table-fatal-the-whole-table-stops) describes. You resolve unsupported types in Schema
Conversion, before the load.

**MySQL source.** The following table shows the conversions that change how a value looks.

| MySQL type | Aurora DSQL type | What happens to the value |
|---|---|---|
| `TINYINT(1)` | `boolean` | `0` becomes `false` and `1` becomes `true`. Any other value stops the table ([§3.6](#table-fatal-the-whole-table-stops)). |
| `BIT(n)` | An integer type | The number is kept. |
| `DATETIME` | `timestamp` | The date and time are copied as stored, with no time zone shift. See `SOURCE_TIME_ZONE` in [Chapter 2](02-evaluation-and-schema-conversion.md). |
| `TIMESTAMP` | `timestamptz` | The same instant is kept. |
| `BLOB`, `BINARY`, `VARBINARY` | `bytea` | The bytes are kept. |
| `BINARY(16)`, `VARBINARY(16)` | `uuid`, if you chose it | The bytes are kept. A row whose value is not 16 bytes long is quarantined. |

### Zero and invalid MySQL dates

Aurora DSQL has no value for dates such as `0000-00-00`, `2024-00-15` or `2024-02-31`. The load
writes one of these instead: NULL, the column's `DEFAULT`, or `1970-01-01`.
[§6.2](06-limitations.md#62-migration-process-limits) gives the rule.

- **You get a warning.** The activity log has one WARNING line per table, with the number of
  changed values per column.
- **Key columns are not changed.** A date in a primary key or a unique key is left as stored.
  Aurora DSQL rejects it, so that row is quarantined.
- **CDC treats one case differently.** The load writes `1970-01-01` for a day that the month
  does not have, such as `2024-02-31`. CDC stops at such a value.

## 3.4 Batched, idempotent, bounded-parallel load

The load writes many small batches at the same time. You do not need to size them: the tool
keeps them within Aurora DSQL's transaction and connection limits. It retries a batch
automatically, up to 20 attempts by default, after a write conflict, a dropped connection or a
temporary "server unavailable" error.

### Retries never create duplicates

When a table may already hold rows, the load adds only the rows whose primary key is missing.
It never overwrites an existing row, so it cannot replace a newer value that CDC wrote.

After some type changes of a key column, the load cannot tell which rows are already there, because
the new type stores the key in another form. It then stops the table, and you need **Drop & reload**.
Examples are text to a number, `DOUBLE` to `text`, `TIME` to `interval`, a date with a time to
`date`, PostgreSQL `timestamptz` to `timestamp`, and text in a form other than `2026-01-31` to `date`.

It cannot know that CDC deleted a row, and would add that row again. For this reason, no Full
Load runs while CDC streams, and Start CDC waits for a running Full Load. This also applies to a
pipeline that [another session started](04-cdc-and-dsql-constraints.md#if-another-session-started-cdc).

Two Full Loads never write to the same table at the same time. While a load that another browser
started writes to one of your tables, **Start**, **Retry**, **Reload** and **Replace** are refused
for it, and the message names the tables. To follow that load, open the app in the browser that
started it. **Start CDC** waits for that load too
([§4.3](04-cdc-and-dsql-constraints.md#if-start-cdc-waits-for-your-tables)).

### Identity columns

If you converted a key to an identity column, the tool moves its sequence past the largest
loaded key. New inserts after cut over then do not collide with loaded keys. This happens only
when the load is complete, or when you accept its quarantined rows.

### Secondary indexes

The secondary indexes exist before the rows load, because an index builds much faster on an
empty table. Schema Conversion creates them with the table. **Drop & reload** creates them
again, then waits up to 10 minutes for the builds before it loads rows.

A unique index is therefore active during the load. A row that breaks it is quarantined, and
the other rows load.

Aurora DSQL builds indexes in the background, so a build can still run when the load is done.
The step shows one of these messages:

| Message | What it means | What to do |
|---|---|---|
| *Waiting for Aurora DSQL to build the secondary indexes of N recreated table(s) before loading* | The load starts when the indexes are built, or after 10 minutes. | Nothing. |
| *Aurora DSQL is building secondary indexes: n of m built* | The data is loaded. Queries that need an unfinished index are slower for now. | Continue with the next step. Before cut over, wait for the unique indexes that the notice names. |
| *Secondary indexes built: all m* | Every index is ready. | Nothing. |
| *UNIQUE index build failed: a constraint is missing*, *UNIQUE index not created: a constraint is missing*, or *Secondary index builds failed* | Aurora DSQL could not build or create an index. For a unique index, a constraint is missing. | Fix it before cut over, as described after this table. |
| *Secondary indexes not created yet (N table(s))* | The run ended before it created these indexes. No data is missing. | Choose **Retry unfinished tables**. It creates the indexes without reloading data. |
| An index is **not confirmed** | The connection failed while the index was created, so the index may exist. | Check the table on Aurora DSQL. Create the index only if it is missing. |

**To fix a failed index build**

1. Fix the cause that the notice names. For a unique index, remove the duplicate rows.
2. If the table still lists the index, drop it.
3. Create the index again.

The notice stays until the index is valid, also after the tool restarts and after another run with
**Append**. The **Cut over** screen checks the unique indexes again
([§10.4](10-cut-over.md#check-the-unique-indexes)).

### Triggers on the target tables

The tool creates no triggers, but a trigger that you created on Aurora DSQL fires for every row
the load writes. The copied rows already contain what the source's triggers did. The trigger
does that work again, and a row it changes no longer matches the source in a CHECKSUM
validation.

The start dialog lists the triggers of the tables you ticked:

| Notice in the dialog | What it means | What to do |
|---|---|---|
| *N enabled triggers on tables this load writes* | These triggers fire during the load. | Before you start, run each listed `ALTER TABLE … DISABLE TRIGGER …` statement, one at a time. Enable the triggers again afterward. |
| *N triggers are dropped with their tables* | The run drops and recreates these tables, so their triggers are lost. | Save the listed `CREATE TRIGGER` statements. Run them afterward. |
| *N triggers are dropped with their tables and views* | A view that reads a dropped table is dropped and re-created too. It loses its triggers. The list includes triggers on a lower-case copy that v0.1.570 or earlier made of a mixed-case view. | The same. |

"Afterward" means after the load for **Full load only**. For **Full load + CDC**, it means at cut
over, after CDC's final drain, because CDC's writes fire triggers too.

### Starting from the page header

**Start migration** in the page header (**Re-run migration** after the first run) opens the same
dialog, on a migration type that has a Full Load. A **Drop & reload** choice counts only for the
run that you confirm. The next dialog starts on **Append** again.

If a run left tables that are not loaded, the header button is **Retry unfinished tables (N)**. To
load every table again, use **Re-run all tables** on the Full Load step.

**CDC only** has no Full Load step, so the header button there is **Continue to CDC**. To load
tables with the tool, switch the migration type to **Full load + CDC**.

## 3.5 The watermark — the bridge to CDC

The **watermark** is the point in the source's change stream where CDC starts. The tool records
it before it reads any table, so CDC can replay every change made during and after the load.
Changes that are in both the load and CDC do no harm, because CDC applies each change by primary
key ([§4.3](04-cdc-and-dsql-constraints.md#43-the-gapless-full-load--cdc-handoff)).

| Source | What the watermark records |
|---|---|
| **MySQL** | The binlog file and position, the GTID set and the `gtid_mode`. With `gtid_mode=ON`, CDC starts after the GTID set. Otherwise it starts at the file and position. |
| **PostgreSQL** | A position in the write-ahead log (a WAL LSN), with the replication slot and publication that the tool created there. The slot keeps the WAL from that point, so watch disk use on the source. |

The watermark also shows a row count for each table. These counts are **estimates**, so that the
source is not scanned. Validation does the exact comparison ([Chapter 5](05-validation.md)).

### MySQL: making the start point exact

A binlog position can include a transaction that is not committed yet. The load would not see
that transaction, and CDC would start after it. In **Full load + CDC**, the tool prevents this
loss as follows:

| Source | What the tool does | What you need |
|---|---|---|
| `gtid_mode=ON` | Nothing. The GTID set lists only committed transactions. | Nothing. |
| `gtid_mode` is not `ON` | It runs `FLUSH BINARY LOGS` once, before it reads any table. MySQL then waits until the transactions in the binlog are committed, normally for milliseconds. New commits wait too. | The `RELOAD` privilege. |
| Aurora MySQL with enhanced binlog, `gtid_mode` not `ON` | It stops the run. | Set `gtid_mode=ON`, or turn off enhanced binlog. |

**XA transactions.** A transaction that was prepared with `XA PREPARE` before the watermark can
also be missed. The run waits up to 30 seconds for the ones it finds, then stops if one is still
prepared. On MySQL 8.0.19 and later this check needs `XA_RECOVER_ADMIN`. Without it, the run logs
a warning and continues.

The prerequisite **CDC start point can be made exact** checks the privilege and the enhanced
binlog. If the start point cannot be made exact, the run stops before it reads a table and names
the fix.

### If you run Full load only and want CDC later

A Full load only run records a watermark when it can. If the source is not ready for CDC, for
example because binary logging is off, the load still works. You only lose the option to start CDC
from that point.

- **MySQL without `gtid_mode=ON`:** the watermark is not exact, because the tool runs no `FLUSH`. A
  later Start CDC shows *This start point was recorded without waiting for in-flight commits*. For an
  exact start point, run the Full Load again in **Full load + CDC**.
- **PostgreSQL:** this run creates no replication slot, so a new CDC stack first copies every selected
  table again.

### A new start point needs new CDC topics

After a CDC stack has **streamed**, you cannot simply take a new watermark. The stack still holds
old changes that would overwrite the reloaded tables, and some newer changes would be skipped.
Only a CHECKSUM validation would show the damage.

The tool therefore refuses every action that takes a new start point: **Start Full Load**,
**Re-run Full Load**, **Re-run all tables**, and **Re-run migration** in the page header. This
applies to **Full load + CDC** when the stack is stopped after a Start, or when CloudFormation
rolled the Start back.

**To take a new start point after CDC has streamed**

1. If CDC is running, choose **Stop CDC**.
2. Choose **Delete CDC infrastructure**, and deploy it again. The new stack starts with empty
   topics.
3. Choose **Re-run Full Load** with **Drop & reload**.
4. Choose **Start CDC**.

The following table shows what you can run in each CDC state. "Keeps the start point" means
**Retry unfinished tables**, **Reload specific tables**, a table's **Reload**, and
**Change & reload**.

| CDC state | Action takes a new start point | Action keeps the start point |
|---|---|---|
| Not streamed yet | Allowed. | Allowed. |
| Streaming | Disabled. Use the procedure. | Disabled. Stop CDC, run the action, then start CDC again. |
| A Start, Stop or Delete is in progress | Disabled. Wait for it to finish. | Disabled. Wait for it to finish. |
| Stopped after it streamed | Refused. Use the procedure. | Allowed. Start CDC again afterward. |

> [!IMPORTANT]
> After Stop CDC, start CDC again before the CDC topics' retention period ends. The topics hold
> changes that Aurora DSQL has not received yet. If they expire, those changes are lost.

If the tool has not read the CDC state yet, for example after an app restart, you cannot take
a new start point yet. Choose **Re-check CDC state** on the CDC step. If the read failed, fix the AWS access
first.

### When Start CDC refuses a newer start point (MySQL)

Changing the migration type does not avoid this rule. On MySQL, Start CDC refuses a start point
that is newer than the one the stack last started from. Examples are the watermark of a later Full
load only run, or a later **Manual** point. A start point at or before the last one is accepted,
and the stream continues.

| Message | Cause |
|---|---|
| *This CDC stack cannot start from a newer start point* | The stack has streamed, or CloudFormation rolled back its first Start, and the new point is later. A stopped stack whose last Start had no start point refuses every point. |
| *This CDC stack's last start point is not known* | CloudFormation rolled back the first Start, and the tool cannot find the start point it used. Every start point is refused. |

To continue, follow the procedure in the previous section. With **CDC only**, skip the Full Load:
delete the CDC infrastructure, deploy it again, then start CDC.

**CDC only, after a Full Load that appended.** If that Full Load kept rows that were already on the
target, those rows can be out of date, and CDC does not repair them. Before you start CDC, switch
to **Full load + CDC** and run the load again with **Drop & reload**.

**PostgreSQL** has no such refusal. Start CDC continues from the stack's own replication slot,
whatever the watermark of a later load says. If the stack's source connector never streamed,
it first copies every selected table again.

## 3.6 How failures are isolated — and the one that isn't

One bad row does not stop a table, and one failed table does not stop the others. There is one
exception: a value that would be changed without an error stops its whole table.

### Per-row quarantine (the table keeps loading)

If Aurora DSQL rejects a row, the load skips that row and loads the rest. The skipped row is
**quarantined**: it is not on the target, and it is listed in the error log. Common reasons are a
value over the 1 MiB limit, a duplicate value for a unique index, or a NUL character (`0x00`) in a
MySQL text value, which PostgreSQL text cannot hold.

- **What the log shows.** The log has the table, the reason and the primary key, but no other
  values. A key value is shown only if it is an integer, a boolean or a UUID. For any other type,
  such as an email address, the log shows `<withheld>`.
- **Limit.** A table fails when about 1,000 of its rows are quarantined. The table's message gives
  the reason for the first row, and the error log lists the first rows. Fix the common cause, then
  retry the table. A table read by several workers can reach the limit earlier.
- **Temporary errors do not quarantine rows.** If a batch runs out of retries, the table fails and
  you can retry it, but no row is quarantined for it.

### Table-fatal (the whole table stops)

Some values do not fit their column type, and Aurora DSQL would change them without an error. The
load refuses such a value and stops the table. The message names the column and its type, but not
the value.

| Source value | Example |
|---|---|
| A number other than 0 or 1 in a column that became `boolean`, such as a MySQL `TINYINT(1)` | `2` |
| Text that is not a boolean word (`true`, `false`, `yes`, `no`, `on`, `off`, `1` or `0`) in a MySQL text column that you changed to `boolean` | `maybe` |
| More decimal places than the target's `numeric(p,s)` keeps, in a number or in a text column that you changed to `numeric` | `1.2345` for `numeric(10,2)` |
| A fraction for an integer column | `1.5` for `bigint` |
| A MySQL `TIME` below 00:00:00 or above 24:00:00 | `-01:00:00` |

The two number cases occur when the source type changed after Evaluation, or when you chose a
narrower type in Schema Conversion.

> [!IMPORTANT]
> Two kinds of number are still rounded without an error: a `FLOAT` or `DOUBLE` value in a
> `numeric` column that keeps fewer decimal places, and a PostgreSQL `numeric` without a precision
> in a default `numeric(18,6)` column. A type that you chose can also drop part of a value without an
> error, such as the time of day in a `date` column.

### The run-level verdict

A run with failed tables or quarantined rows is not complete. The step says what is missing, such
as *2 tables not loaded* or *Loaded - 3 rows dropped*. You have two ways to complete it:

- Fix the cause and load the affected tables again.
- If quarantined rows are the only problem, choose **Accept quarantined rows & continue**. The
  rows stay missing, and Validation still reports them. If a later retry or reload drops more
  rows, or rows of another table, the tool asks again.

### What to do

| Symptom or message | Cause | What to do |
|---|---|---|
| *N dropped* on a table | Aurora DSQL rejected those rows. | See [Fix quarantined rows](#fix-quarantined-rows). |
| A table is *Failed* after its retries | A temporary Aurora DSQL error lasted too long. | Choose **Retry unfinished tables**. |
| *Failed*: the column "cannot be loaded without changing its values", or it maps to `boolean` or `time` | A value does not fit the column type. | See [Fix a column that does not fit](#fix-a-column-that-does-not-fit). |
| *Failed*: "two source rows … have the same primary key", or "Aurora DSQL already has the primary key of a source row" | Two source keys are one value in the type that you chose for a key column. Or another program wrote to the table. Or an earlier load wrote the row, and the tool cannot recognize its key in the new type. | Follow the fix in the message. Usually, you give the key column a type that keeps the values apart, apply the table again with **Replace**, and choose **Retry unfinished tables**. If an earlier load filled the table, choose **Drop & reload**. |
| *Failed*: "quarantine cap … reached" | Too many rows were rejected, usually for one common reason. The message gives the reason for the first row. | Fix that reason, or exclude the column. Then choose **Retry unfinished tables**. |
| "a load worker process ended unexpectedly" | Usually, the task ran out of memory. | Lower *Tables in parallel* or *Batches per table*, or [give the task more memory](07-performance-and-tuning.md#size-the-task-ecs-fargate). Then choose **Retry unfinished tables**. |
| "apply this view again in Schema Conversion", "these views", or "3 views again (see the activity log)" | The load ended early. It had dropped the views that read the tables, and not all of their tables were loaded. | If the message also says what to fix, fix it first. Choose **Retry unfinished tables**. Then choose **Apply to target** for each view in Schema Conversion. In a Full load + CDC migration, do this before you start CDC: Schema Conversion applies nothing while CDC runs. The activity log names each view. |
| Tables are *Pending* or *Failed* after a stop, a crash or a restart | The run was interrupted. | Verify both connections on **Connect** if the step asks. Then choose **Retry unfinished tables**. |
| *N selected tables do not exist on the target* | The schema was not applied, or the table was deleted. | Apply Schema Conversion for those tables, then load them. |
| *Full Load finished — counts differ from the pre-load estimate* | The source counts are estimates. | Nothing. Run Validation for the exact check. |

#### Fix quarantined rows

**To load the quarantined rows**

1. Choose **Download Full Load error log**, and read the reason for each row.
2. Fix the cause: correct the source value, or change the column type in Schema Conversion and
   apply the table again.
3. Choose **Reload** on the table.

If a column can never fit, choose **Exclude column & reload** instead. The table is loaded again
without that column's values
([§13.7](13-excluding-tables-and-columns.md#from-a-quarantine-or-a-dead-letter)).

#### Fix a column that does not fit

**To change the column type and retry**

1. If the source type changed, run Evaluation again.
2. In Schema Conversion, give the column a type that holds the values. For example, use `smallint`
   instead of `boolean`, or `interval` instead of `time`.
3. Apply the table again with **Replace**.
4. Choose **Retry unfinished tables**.

You can also correct the source data, or exclude the column.

## 3.7 Resumability

If a Full Load is interrupted, **Retry unfinished tables** continues it table by table:

- **Finished tables are kept.** They are not loaded again.
- **Unfinished tables load again from their first row.** A very large table that stopped near its
  end is read again in full.
- **The original watermark is kept,** so CDC can still start from it.

### Selecting other tables after the load

You can change the table selection after a load. In **Full load + CDC**, you can do so only until CDC
starts for the first time. [§13.7](13-excluding-tables-and-columns.md#137-changing-exclusions-later)
has the full rules.

- **If you untick a table,** it stays as it is on Aurora DSQL, and this migration ignores it.
- **If you tick a new table,** choose **Retry unfinished tables** to load it.

The original watermark does not cover a table that you add:

- **Full load only:** you cannot switch to a CDC type. To unlock it, untick the table, or choose
  **Re-run Full Load** with **Drop & reload**.
- **Full load + CDC:** the retry loads the table once CDC can capture it without a gap. On MySQL,
  the retry refuses a table that has no start-point record. For that table, choose **Re-run all
  tables** with **Drop & reload**.

Do not use **Append** for these re-runs. It keeps the old rows as they are, so later updates and
deletes on the source would be missing.

## 3.8 Parallel loading

A Full Load copies several tables at once, and it splits large tables so that they load faster. For
a large migration, raise *Tables in parallel*. The other defaults rarely need a change.

### Tuning it

- **Large migration:** set *Tables in parallel* to the task's vCPU count, up to 16. A Full Load can
  use up to 16 vCPUs of the task.
- **Production source:** start at 2 to 4
  ([§7.3](07-performance-and-tuning.md#73-minimizing-impact-on-the-source)).

You change it in **Settings → Full Load**. All settings and limits are in
[§7.2](07-performance-and-tuning.md#72-tuning-parallelism), and measured results are in the
[appendix](12-performance-test-results.md).

### How it works

*Tables in parallel* (`TABLE_PARALLELISM`) is the number of tables, or parts of a table, that load at
the same time. Those with the most rows start first.

A large table is also read and written in several primary-key ranges. Aurora DSQL writes one key range
of a table at about 20,000 rows/s, so several ranges are faster. This rate was measured in October 2026,
before Aurora DSQL's November 2026 storage upgrade. AWS says that the upgrade raises write throughput,
most for a table whose primary key always increases.

A table is split only if all of these are true:

- The first column of its primary key is an integer.
- It has enough estimated rows, as the next table shows.
- *Tables in parallel* is more than 1.

*Reader shards per large table* (`FULL_LOAD_READER_SHARDS`) sets the number of ranges:

| Value | What happens |
|---|---|
| `0` (automatic, default) | A table of 5,000,000 rows or more gets one range per 2,500,000 rows, at most 32. For example, 10 million rows give 4 ranges. |
| `1` | No table is split. |
| `2` to `32` | A table of at least `SHARD_MIN_ROWS` rows gets exactly that many ranges. |

The row counts are estimates. On MySQL 8.0 and later (Aurora MySQL 3), the tool reads them from InnoDB,
not from the copy that MySQL caches for a day by default (`information_schema_stats_expiry`).

**How the ranges are read:**

- **PostgreSQL:** several workers can share the ranges of one table. They share one snapshot.
- **MySQL:** one session reads all ranges from one snapshot, so the table uses one connection and one
  worker. An explicit value of 2 or more can change this, as the next section describes.

**If the source connection drops,** the tool reads the affected table or range again. A MySQL table
read in parts is the exception: it is *Failed* with that reason (*range 2 of 4*). Choose **Retry
unfinished tables**.

### A table read in parts needs CDC's replay (MySQL)

With the default setting, no MySQL table is read in parts, and you can skip this section. A MySQL table
is read in parts only if all of these are true:

- *Reader shards per large table* is 2 or more.
- The migration type is **Full load + CDC**, and the start point has a binlog file and position.
- Every unique key of the table on Aurora DSQL includes the first primary-key column.

Each part is then read by its own worker from its own snapshot. This is faster, but a row whose key
changes during the read can be copied twice or not at all. **The copy is not consistent** until CDC has
replayed the changes from the watermark. The progress table shows *read in K parts* under the table's
name.

The tool refuses every action that would skip that replay:

| Refused action | What to do |
|---|---|
| Untick the table, or unselect it with a table rule | Reload it with one reader, before CDC starts. After CDC has started, the table set is fixed. |
| Switch to **Full load only** | Reload it with one reader, or prove the copy with a CHECKSUM validation. |
| Start CDC from a **Manual** point later than the watermark | Use **Automatic**, or a point at or before the watermark. These are never refused. To use the later point, first reload or prove the table as for **Full load only**. |

**To reload the table with one reader**

1. In **CDC only**, first switch the migration type to **Full load + CDC**.
2. In **Settings → Full Load**, set *Reader shards per large table* to 0 or 1.
3. Choose **Retry unfinished tables** if the step shows it. Otherwise choose **Reload specific tables**
   and tick the table. The tool drops and reloads it, even if you choose **Append**.

**To prove the copy with a CHECKSUM validation**

1. Start CDC from **Automatic**, and wait until it has caught up.
2. Run Validation with **Row count + checksum** and *Fast sweep* off. If the table matches, the refusals end.

A Start CDC alone does not end the refusals, because the tool cannot tell whether CDC replayed the table.
If a Start failed before it streamed, start CDC again from **Automatic**.

**Re-run Full Load**, **Re-run all tables** and **Re-run migration** always drop and reload such a table,
because they take a new start point.

---

| ← Previous | Next → |
| :--- | ---: |
| [2. Evaluation and Schema Conversion](02-evaluation-and-schema-conversion.md) | [4. How CDC works, and how DSQL constraints are handled](04-cdc-and-dsql-constraints.md) |
