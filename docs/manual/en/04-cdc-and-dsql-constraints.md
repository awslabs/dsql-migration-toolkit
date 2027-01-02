# 4. How CDC works, and how DSQL constraints are handled

[User Manual](README.md) › 4. How CDC works, and how DSQL constraints are handled

_Language: **English** | [한국어](../ko/04-cdc-and-dsql-constraints.md) | [日本語](../ja/04-cdc-and-dsql-constraints.md)_

**CDC (change data capture)** streams every insert, update and delete from the source to
Aurora DSQL after the Full Load. It is optional:

- **Use CDC** for a large or busy database, so that you can cut over with minimal downtime.
- **Use a Full Load alone** if a short write freeze is acceptable.

To leave columns out of CDC, see
[13.8 The CDC capture list](13-excluding-tables-and-columns.md#138-the-cdc-capture-list).

**Topics**

- [Terms used on this page](#terms-used-on-this-page)
- [4.1 The pipeline](#41-the-pipeline)
- [4.2 CDC replicates *data*, not *schema* — important](#42-cdc-replicates-data-not-schema--important)
- [4.3 The gapless Full Load → CDC handoff](#43-the-gapless-full-load--cdc-handoff)
- [4.4 How the sink handles DSQL's constraints in the data path](#44-how-the-sink-handles-dsqls-constraints-in-the-data-path)
- [4.5 The 1 MiB per-value limit, and the DLQ](#45-the-1-mib-per-value-limit-and-the-dlq)
- [4.6 Monitoring CDC progress (the migration monitor)](#46-monitoring-cdc-progress-the-migration-monitor)

## Terms used on this page

- **Full load + CDC** and **CDC only:** the two migration types that use CDC. With **CDC
  only**, there is no Full Load step.
- **Sink:** the connector that writes the changes to Aurora DSQL.
- **Dead-letter:** the sink sets aside a change that it cannot apply, and continues with the
  others. The change goes to the dead-letter queue (**DLQ**).
- **Watermark:** the position in the source's change log where CDC starts.
- **Stream lag:** how far Aurora DSQL is behind the source, in time.
- **Drop & reload:** a Full Load choice that drops the target table, creates it again and
  loads all its rows.
- **CHECKSUM:** the **Row count + checksum** mode of Validation, which compares values, not
  only row counts.
- **Re-keyed table:** a table whose primary key on Aurora DSQL has a column that is not in
  the source primary key. **Composite key** in Schema Conversion makes one.
- **`42703`, `23505` and similar:** error codes (SQLSTATE) that Aurora DSQL returns.

## 4.1 The pipeline

<p align="center">
  <img src="../../images/architecture-cdc-pipeline.png" alt="CDC pipeline: source change log (MySQL binlog / PostgreSQL WAL via a logical replication slot) → Debezium source connector → Amazon MSK (per-table topics keyed by PK + DLQ) → custom DSQL sink connector → Aurora DSQL" width="900">
</p>

A change passes through three parts. The tool deploys them in your AWS account and
monitors them.

1. **The source connector** reads the source's change log. It is Debezium, and it runs on
   MSK Connect.
   - **MySQL:** the change log is the binary log (binlog).
   - **PostgreSQL:** the change log is the write-ahead log (WAL), read through a logical
     replication slot.
2. **Amazon MSK** (Kafka) stores the changes. Each table has its own **topic**, and the
   changes of one row stay in order.
3. **The sink connector** applies the changes to Aurora DSQL. It also runs on MSK Connect.

The sink retries a **transaction** that meets a write conflict (`SQLSTATE 40001`). It
**dead-letters** a row that Aurora DSQL permanently rejects. You read the dead letters on
the CDC step ([§4.5](#inspect-dead-letters)).

### What the tool writes to the source

The source stays read-only, with these exceptions:

- **PostgreSQL:** the tool creates a logical replication slot, and a publication for
  exactly the migrated tables. It drops both when you delete the CDC infrastructure.
- **PostgreSQL, in some cases:** the tool sets `REPLICA IDENTITY FULL` on a re-keyed table, and
  updates its own publication, for example to add a table that you select after the Full Load.
  The `REPLICA IDENTITY` stays after you delete the CDC infrastructure.
- **MySQL without `gtid_mode=ON`:** a Full load + CDC run issues one `FLUSH BINARY LOGS`
  right after it records the start point
  ([§3.5](03-full-load.md#35-the-watermark--the-bridge-to-cdc)).

## 4.2 CDC replicates *data*, not *schema* — important

CDC replicates row changes, not DDL. A source `ALTER TABLE`, `CREATE` or `DROP` does not
reach Aurora DSQL. If you change the source schema while CDC runs, make the matching
change on Aurora DSQL yourself.

Until the two match, the rows that Aurora DSQL cannot take are dead-lettered and never
retried. Cut over stays locked for each such table. To unlock it, the table must pass a
CHECKSUM that started after its last dead letter
([§5.5](05-validation.md#55-cdc-dead-letters-and-cut-over)).

> [!TIP]
> To add a nullable column, add it on Aurora DSQL **before** you add it on the source.
> This order is safe and causes no dead letters.

**To handle a source schema change**

1. On the CDC step, read the **Source schema change detected** banner or the **Source
   schema changed on N captured table(s)** notice. Each line names a table and what
   changed.
2. Repair the table's definition on Aurora DSQL:
   - **An added or renamed column:** choose **Fix target schema…**, review the statements,
     and choose **Apply N statement(s)**. Then re-run Step 1 (Evaluation), so that
     Validation compares the column.
   - **Any other change:** re-run Step 1 first. Then find the repair, if one is needed, in
     [the table below](#detecting-and-handling-source-schema-drift). If the repair
     recreates the table or drops a column, wait until CDC is stopped in step 3.
3. Bring the table's rows up to date. Rows already set aside are not replayed.
   - **Full load + CDC:** follow **To reload a table while CDC is stopped**, below.
   - **CDC only:** [correct the rows by hand](#repair-a-table-with-cdc-only).
4. If the red notice is still open, choose **Check again**.
5. Validate the table with CHECKSUM.

Instead of step 2, you can undo the change on the source.

**To reload a table while CDC is stopped** (Full load + CDC)

1. Wait until [CDC has caught up](#46-monitoring-cdc-progress-the-migration-monitor), then
   choose **Stop CDC**. Run no DDL on migrated tables while CDC is stopped.
2. If the repair recreates the table or drops a column, do it now.
3. Reload the table with **Drop & reload**.
4. Choose **Start CDC**.

> [!WARNING]
> Do not try to use Schema Conversion for the repair while CDC streams. Its Apply is
> blocked, **Replace** included. Replace drops the table with its loaded rows, and only a
> **Drop & reload** brings them back.

### Detecting and handling source schema drift

When dead letters show that the source shape changed, the CDC step shows the **Source
schema change detected** banner. The tool never drops or rewrites target data by itself.

Find the banner's code in this table:

| Banner row | Code | What to do on Aurora DSQL |
|---|---|---|
| Column added or renamed at the source | `42703` | Choose [**Fix target schema…**](#fix-target-schema). |
| A NOT NULL column got no value | `23502` | [Drop the column or its `NOT NULL`](#a-not-null-column-without-a-value). |
| A NULL sent for a NOT NULL column | `23502` | [Drop the column's `NOT NULL`](#a-not-null-column-without-a-value). |
| A column's type does not accept the value | `42804`, or `42883` on a delete | If the source changed the type, [recreate the table](#recreate-a-table). If you chose the type in Schema Conversion, see [Columns whose type you changed](#columns-whose-type-you-changed). |
| A value does not fit its column | `22001`, `22003`, or refused by the sink | Recreate the table with [a type that holds the values](#a-value-that-its-column-cannot-hold). |
| A CHECK constraint rejected the row | `23514` | [Replace the `CHECK`](#a-new-enum-value). |
| The key no longer matches the Aurora DSQL primary key | `42P10` | [Restore the key, or recreate the table](#a-changed-primary-key). |

#### Recreate a table

Aurora DSQL cannot change these in place, so you recreate the table:

- the type of a column;
- the primary key;
- a column that must become `NOT NULL`.

**To recreate a table** (Full load + CDC)

1. Wait until [CDC has caught up](#46-monitoring-cdc-progress-the-migration-monitor), then
   choose **Stop CDC**.
2. In Schema Conversion, check the new definition and apply it with **Replace**.
3. Load the table with **Drop & reload**.
4. Choose **Start CDC**.

With CDC only, see [Repair a table with CDC only](#repair-a-table-with-cdc-only).

#### A NOT NULL column without a value

The code is `23502`. The repair depends on the cause:

| Cause | What to do on Aurora DSQL |
|---|---|
| The source dropped the column | Run `DROP COLUMN`, then **Drop & reload**. |
| Your exclusions keep the column out | Run `ALTER COLUMN … DROP NOT NULL`. |
| PostgreSQL: an update left a large value unchanged | Run `ALTER COLUMN … DROP NOT NULL`. |
| The source column now allows NULL | Run `ALTER COLUMN … DROP NOT NULL`. |

- You cannot add `NOT NULL` again later.
- For a dropped column, run `DROP COLUMN` before the reload. **Drop & reload** refuses to
  run while the target still has the column.
- A primary-key column cannot be dropped. Recreate the table instead.

#### A new enum value

A MySQL `ENUM` and a PostgreSQL enum are both stored as `text` with a `CHECK`. When the
source adds a value, the `CHECK` rejects it (`23514`). Replace the `CHECK` with one that
lists the new value. The banner gives the constraint's name.

For example, to allow `refunded`, run each statement in its own transaction:

```sql
ALTER TABLE orders DROP CONSTRAINT orders_status_check;
ALTER TABLE orders ADD CONSTRAINT orders_status_check
  CHECK (status IN ('new', 'paid', 'refunded')) NOT VALID;
```

#### A changed primary key

The code is `42P10`. Either the source primary key changed, or you applied the table again
with another key. Every insert and update of the table is dead-lettered until you repair
it.

- **Full load + CDC:** [recreate the table](#recreate-a-table), or restore the key and
  reload the table. A **re-keyed table** that you recreate also needs **Delete CDC
  infrastructure** and a new deploy, before Start CDC.
- **CDC only:** use **Start over**, or restore the key and
  [correct the rows by hand](#repair-a-table-with-cdc-only).

#### Fix target schema

**Fix target schema…** shows the exact statements and runs them only when you approve. CDC
then resumes for that table.

- **A new column** is added as nullable, with no default. An **ENUM** column is added as
  `text` without its `CHECK`. The dialog's warning gives the statement that adds it.
- **A renamed column** is renamed and keeps its values, when the change looks like a
  rename. For example, the Step 1 inventory has the old name at the same position with the
  same type. If it is a [PostgreSQL column that CDC sends as
  text](06-limitations.md#columns-that-cdc-writes-differently-from-full-load), such as an array or
  a `bit varying` held as `text`, re-run Step 1, then choose **Stop CDC** and **Start CDC**. Until
  then, CDC dead-letters its new values, or writes them in another form or as NULL.
- **A rename that the tool does not recognize** is offered as a new column, with a warning
  about the old one. If the dialog guessed wrong, cancel it and make the change by hand.

The dialog does not add these columns, and says what to do instead:

- a generated column;
- a column of a type Aurora DSQL cannot hold (after you add a PostgreSQL array by hand as `text`,
  re-run Step 1, then choose **Stop CDC** and **Start CDC**);
- a column that your exclusions keep out
  ([§13.8](13-excluding-tables-and-columns.md#138-the-cdc-capture-list)). Its rows are
  dead-lettered until the capture list changes.

The dialog also leaves alone **a primary-key or CDC key column** that was renamed, removed
or changed. It gives the steps to recreate the table.

#### Repair a table with CDC only

CDC only has no Full Load step to reload from. Where this chapter says **Drop & reload**,
do one of these instead:

- **Correct the table by hand** on Aurora DSQL, at most 3,000 rows per transaction.
- **Use Start over** to migrate the table again.

**To find the rows,** use the dead-letter queue card. It names each record's primary key,
but shows a key value only when it is an integer or a UUID. For a table whose key values
it withholds, use Start over.

**To change a column's type by hand**

1. Add a column of the new type.
2. Copy the values into it.
3. Drop the old column.
4. Rename the new column.

#### Other tables the banner can name

The banner also shows a row for the rejections in this table. The notice below it depends
on the migration type:

- **Full load + CDC:** *Stop CDC and reload these tables*.
- **CDC only:** *Stop CDC and repair these tables*.

| Rejection | What to do |
|---|---|
| The target table no longer exists (`42P01`) | Apply the table again in Schema Conversion, then reload it. With CDC only, use **Start over**. |
| A unique-key conflict (`23505`) | Reload or repair the table. If the source dropped the unique index that the row names, drop it on Aurora DSQL too ([§4.4](#unique-indexes-besides-the-primary-key)). |
| A value the sink cannot send (`07006`) | Reload or repair the table. |

With CDC only, a missing table needs **Start over** because the rows applied before the
drop are lost too. No dead letter lists them.

#### Dead letters without a banner row

You see these dead letters only in the dead-letter queue card:

- a value too large for Aurora DSQL ([§4.5](#45-the-1-mib-per-value-limit-and-the-dlq));
- a value the sink cannot convert, for example a PostgreSQL `timetz[]`, `bytea[]` or
  unconstrained `numeric[]` column that Aurora DSQL holds as `jsonb`;
- a change without a key, after the source primary key was dropped on MySQL or PostgreSQL.
  The source schema re-check reports it as "primary key changed at the source";
- any other rejection, for example `22P02`, `22007`, `22008`, `22021`, `23503` or `54000`.

Evaluation names the columns that CDC cannot carry in advance, as `CDC_UNCARRYABLE_COLUMN`.
It also names those that arrive as NULL, for example `interval[]`, `money[]`, `tsvector`
and pgvector's `vector` ([§6.2](06-limitations.md#62-migration-process-limits)). For an array,
choose `text` in Schema Conversion: CDC then writes it as Full Load does (CDC plugins v63 or later).

#### A value that its column cannot hold

CDC never rounds or changes a value to make it fit, except in the three cases below. It
dead-letters the row and shows **Rows set aside: a value does not fit its Aurora DSQL
column**, with the table and column.

Common cases are:

- **A number other than 0 or 1 for a `boolean` column.** A MySQL `TINYINT(1)` can hold such
  a number without any source `ALTER`.
- **A number with more decimal places** than the column keeps.
- **A string that is too long** (`22001`), or **a number out of range** (`22003`).

The cause can also be a wider source type, or a narrower type that you chose in Schema
Conversion.

**What to do:** [recreate the table](#recreate-a-table) with a type that holds the values.
For example, use `smallint` for a `TINYINT(1)`.

> [!NOTE]
> Three cases are still changed, with no dead letter:
>
> - a `FLOAT` or `DOUBLE` value for a `numeric` column that keeps fewer decimal places;
> - a PostgreSQL `numeric` declared without precision, which is stored as `numeric(18,6)`;
> - a value for a column whose type you changed to one that keeps less, such as a date and time
>   for a `date` column, or a number for a `real` column.

The banner row names up to six such columns. CDC infrastructure deployed before version
0.1.600 (sink plugin v59) names none for `22001` and `22003`.

#### A source TRUNCATE

A `TRUNCATE` is not replicated, so the target keeps the rows that the source removed. It is
dead-lettered, and the CDC step shows **Source TRUNCATE was not replicated**. Later
changes keep streaming, but Cut over stays locked for the table until it passes a CHECKSUM.

**To repair a truncated table**

1. Choose **Stop CDC**.
2. Remove the extra rows:
   - **Full load + CDC:** reload the table with **Drop & reload**. **Append** cannot
     remove rows.
   - **CDC only:** delete the rows that the source no longer has, at most 3,000 rows per
     transaction.
3. Choose **Start CDC**, then validate the table with CHECKSUM.

To find the extra rows of a table with a single-column integer key, use Validation's
**Reconcile every record**. It counts them and lists a sample of their keys.

If your application truncates a table routinely, such as a staging table, and you do not
need its data, leave the table out of the migration.

#### Partition maintenance

**Pause partition maintenance until cut over.** Some partition commands change rows without
a change event, so CDC reports nothing. Only Validation shows the extra or missing rows.

- **MySQL:** `TRUNCATE PARTITION` and `DROP PARTITION`.
- **PostgreSQL:** dropping, detaching or truncating a partition, and attaching one that
  already holds rows.

If such a command already ran, repair the table as for a `TRUNCATE`.

#### Slower apply while a table drifts

While a table's definition does not match, the sink applies its changes one row per
transaction. Stream lag can grow, for the other tables too. This happens for:

- a missing column or table;
- a key or type change;
- a `NOT NULL` column without a value;
- a value sent to a generated column.

The table returns to batches after the repair, at the latest 60 seconds after its last
rejection. A rejected value, such as a unique or `CHECK` violation, slows only the batch
that holds it.

### Changes that dead-letter nothing: the source schema re-check

Some source changes cause no rejection, so no dead letter or banner shows them:

| Source change | Effect on Aurora DSQL |
|---|---|
| A dropped column that is nullable or has a DEFAULT on the target | New rows get NULL or the DEFAULT. Updated rows keep the old value. |
| A wider `VARCHAR` or integer that the target still accepts | Values stay intact. |
| A column changed to `FLOAT` or `DOUBLE`, on a `numeric(p,s)` target | Values with more decimal places are rounded. |
| A table dropped, renamed or moved to another schema | The target table stops changing. |
| PostgreSQL: a generated column, or a column of a type CDC cannot convert, such as `tsvector` | The column's values never arrive. |
| A NULL-rule or primary-key change | The definitions differ, even if no row is rejected yet. |

To find such changes, the tool reads the captured tables' definitions on the source again.
It compares them with the Step 1 (Evaluation) inventory.

- **When:** at most every 5 minutes, while the CDC monitor, Validation or Cut over is open.
  It reads no table data.
- **Compared:** whether the table exists, and its column names, types, NULL rules and
  primary key.
- **Not compared:** excluded columns, generated columns CDC does not capture, defaults,
  comments, collations and indexes.

The CDC step shows a difference ([§4.6](#the-source-schema-re-check)), and Cut over is held
for that table. To release it, [handle the
change](#42-cdc-replicates-data-not-schema--important), then pass a CHECKSUM
([§5.7](05-validation.md#57-source-schema-changes-and-cut-over)).

> [!NOTE]
> A column that **Fix target schema…** added counts as part of the definition. A column
> that it renamed does not, so re-run Step 1 after a rename.

#### A renamed or dropped table

You cannot repair such a table in place, because CDC captures the table names it was
deployed with. Choose one:

- **Renamed:** rename it back on the source, or use **Start over** to migrate it under its
  new name.
- **Dropped on purpose:** re-run Step 1. Cut over then asks you to acknowledge it.

What happens to later changes differs by engine:

- **MySQL:** a table created again under its old name streams into the same target table.
- **PostgreSQL:** a renamed table's changes reach the old target only until the connector
  restarts.

## 4.3 The gapless Full Load → CDC handoff

With **Full load + CDC**, the Full Load copies the rows, and CDC applies every change made
since the Full Load started. No change is missed and none is duplicated.

### How it works

1. **The Full Load records a watermark** when it starts
   ([§3.5](03-full-load.md#35-the-watermark--the-bridge-to-cdc)):
   - **MySQL:** the binlog `file:position`, the GTID set and the source's `gtid_mode`.
   - **PostgreSQL:** the position of the replication slot that the load creates.
2. **CDC starts at that watermark.** It reads only the changes after it, and no row a
   second time.
3. **Every change is applied by primary key.** If a change arrives twice, the result is
   still one row.

The watermark is the **Automatic** start point. On MySQL you can choose a **Manual** one
instead.

### Before you start CDC

**On both engines**

- **Let the Full Load finish.** Until then, the CDC step shows *Start CDC waits for the
  Full Load to finish*. While CDC streams, the Full Load step runs nothing.
- **To change the table set** after the Full Load, see
  [§13.7](13-excluding-tables-and-columns.md).

**On MySQL: keep the binlog.** The binlog at the watermark must still exist when CDC
starts. If you set no retention, Aurora MySQL usually removes it within a day, and RDS for
MySQL does not retain it. Set the retention before the Full Load ([§1.6](01-setup.md#16-prepare-the-source-for-cdc)).

If the binlog is already gone, re-run Full Load with **Drop & reload** to record a new
watermark. On a stack that has streamed, delete and redeploy the CDC infrastructure first.

**On PostgreSQL: watch the slot.** The source needs `wal_level=logical`. The slot keeps the
WAL that CDC still needs, so an unused slot can fill the source's disk. If the slot falls
too far behind (`wal_status='lost'`), Start CDC is blocked.

#### If the Full Load appended

**What to do:** Re-run Full Load choosing **Drop & reload** before Start CDC. With CDC
only, switch the migration type to Full load + CDC for that run.

**Why:** the default choice, *Append*, keeps the rows that were already on the target as
they were. If they differ from the source, they stay different.

**What you see:**

- The Full Load dialog warns in advance: *CDC from this run's new start point needs 'Drop &
  reload' …*.
- The start-point card then shows *Gapless only if this Full Load did not append*. This
  notice does not block Start CDC. It can also appear after a copy that did not append. It
  goes away after a Drop & reload.

### Start CDC

First deploy the infrastructure, then start the connectors. The deploy creates an MSK
Serverless cluster, its networking in your VPC, the connector plugins and an IAM role.

> [!IMPORTANT]
> The CDC infrastructure costs money from the deploy until you delete it, even while CDC
> is stopped. The deploy dialog shows an estimate.

**To deploy the CDC infrastructure**

1. On the Data Migration step, run the prerequisite checks for CDC.
2. Open **CDC streaming infrastructure** below the checks, or open the CDC step. With Full
   load + CDC you can deploy while the Full Load runs.
3. Enter your VPC ID, and check the other values.
4. Choose **Deploy CDC infrastructure**, and review the notices and the cost. If the dialog has
   a **Start CDC when …** check box, clear it if you want to start CDC yourself.
5. Choose **Deploy**. This usually takes 2–5 minutes, but allow 20. Nothing streams until CDC
   starts.

> [!TIP]
> With Full load + CDC, deploy the infrastructure when you start the Full Load. It is then ready
> when the load ends. Until you start CDC, it costs about half of what running CDC costs.

**To let CDC start by itself after the Full Load** (Full load + CDC)

1. In the Start Full Load dialog, keep **Start CDC when the load is done** selected, then confirm.
2. If the infrastructure is not deployed yet and the tool knows your VPC, the deploy dialog
   opens. Check the values, then choose **Deploy**. Otherwise, deploy it as above.
3. You can now close the browser. CDC starts when every table is loaded and the infrastructure
   is ready.

The tool first makes the checks of the Start CDC dialog. If a check fails or warns, CDC does not
start. The CDC step and the activity log then show *CDC did not start by itself* and the reason.
Solve it, then start CDC yourself. Also start it yourself if the app restarted before CDC
started, because the tool does not store this choice.

**To start CDC yourself**

1. When the Full Load is complete, choose **Continue to CDC** in the page header. The header says
   *Full Load done - CDC not started* until you start CDC.
2. On the **CDC start point** card, keep **Automatic**.
3. Check the tables listed under **Ready to start CDC**, then choose **Start CDC**.
4. In the dialog, resolve each red notice. For example, if Aurora DSQL already has this
   migration's foreign keys, choose **Remove foreign keys**. Cut over adds them again.
5. Choose **Start CDC**. The connectors usually need 5–6 minutes.
6. Wait until the header says *CDC is streaming*, then follow **Stream lag**
   ([§4.6](#46-monitoring-cdc-progress-the-migration-monitor)). Right after a start, *CDC state not
   read yet* is normal: Amazon CloudWatch needs a few minutes to report the connectors. If a
   connector fails later, the header says *CDC stopped - action needed*.

**If only one connector exists after a Start,** choose **Retry CDC** to create the missing
one. If that keeps failing, choose **Clean up leftover connector**, then start again.

#### If Start CDC waits for your tables

CDC writes only the changes made after its start point. If a table is empty or half loaded when CDC
starts, its earlier rows stay missing. **Start CDC** and the automatic start therefore check what the
app knows about each table.

| What you see | What to do |
|---|---|
| *Wait until it ends* or *Wait until that load ends*. A load or a **Replace** writes to one of your tables now. It can run in another browser. | Wait. If that job drops a table and does not load it completely, load the table again before you start CDC. |
| *Reload the re-created tables first*. **Replace**, or a load that did not finish, dropped and re-created a table after its last complete load. | Reload the named tables on the Full Load step, then start CDC. |
| *Check that these tables are loaded*, mostly with **CDC only**. The app does not know whether the table holds its rows. | If you loaded the table by other means, start CDC. If not, load it first. To load it with the tool, switch to **Full load + CDC**. |

#### If the CDC infrastructure reads another source

CDC infrastructure reads the source that was connected when you deployed it. The CDC step
shows it as *Source of this pipeline*. If you are now connected to another source, **Start
CDC** and **Retry CDC** are blocked, and the tool does not offer to attach that stack.

| What you see | What to do |
|---|---|
| *This CDC infrastructure reads a different source database*. The engine, the port or the PostgreSQL database differs. | To use this pipeline, connect to its source on the Connect step. To keep your source, enter another CDC stack name below the notice, choose **Use this name**, and deploy a second pipeline. |
| *Check that this CDC infrastructure reads your source database*. Only the host name differs. | If both names are the same database, such as the writer and the cluster endpoint, choose **Both names are the same database**. If not, do the same as above. |

#### If the CDC stack name belongs to another migration

Every session suggests the same CDC stack name. A stack of that name can therefore exist for a
migration to another Aurora DSQL cluster. The tool does not start, stop, change or delete that
stack from your session.

| What you see | What to do |
|---|---|
| *The CDC stack … belongs to another migration* | For this migration, enter another CDC stack name below the notice, choose **Use this name**, and deploy its infrastructure. To work with the existing stack, connect to its cluster on the Connect step. |
| *Test the target connection first: the CDC stack … writes to another cluster* | Choose **Test target connection** on the Connect step, then try again. This applies to attaching a stack too. |
| *cdc-stack '…' belongs to another migration: it writes to the Aurora DSQL cluster …*, after you chose to stop or delete it. Nothing was stopped or deleted. | A stack of another migration now has this name. Leave it as it is, also in the CloudFormation console. |

#### If another session started CDC

A session that did not start a pipeline has none of its history. The tool still finds a running
pipeline that writes to your target, and protects the tables that it writes.

| What you see | What to do |
|---|---|
| *A CDC pipeline is writing to these tables now*, in the Full Load dialog or in **Change & reload**. Start, Retry and Reload are blocked for these tables with every migration type. **Replace** in Schema Conversion is blocked too. | Choose **Stop CDC** in the session that started the pipeline. If that session is gone, set the migration type to **Full load + CDC**, attach the stack that the message names, then choose **Stop CDC** on the CDC step. If the message says that the stack's last update failed, first undo that update with the command in the message. If the message says that this session cannot attach the stack, [use a new session](#stop-a-pipeline-that-this-session-cannot-attach). |
| *The load did not start*, on the Data Migration step. The tool checks again when the load begins, and the pipeline was running by then. | Nothing was read or written, and your last load and its validation still count. Stop the pipeline as above, then start the load again. |
| *The tool could not check whether a running CDC pipeline writes to these tables*. The tool cannot read CloudFormation in this Region, or the last update of a CDC stack failed and the stack does not show whether CDC runs. | You can continue. If you use CDC on this cluster, make sure first that it is stopped. |

##### Stop a pipeline that this session cannot attach

A session cannot attach a stack that reads another source, that writes to another Aurora DSQL
cluster, or that does not stream every table that you selected. Do not reduce the selection to
attach it: after an attach, the table list stays locked to those tables. Stop the pipeline from
a new session instead:

1. Open the tool in a private browser window. This starts a new session, and your session keeps
   its selection.
2. Connect to the source that the stack reads, and to the target that it writes.
3. Run Evaluation. Until then, Data Migration does not show the stack.
4. In Data Migration, choose **Full load + CDC**. Do not select tables. Attach the stack.
5. On the CDC step, choose **Stop CDC**.

##### Tables that a session takes from its pipeline

With a migration type that includes CDC, a session that has no Full Load and no table selection
selects the tables that its pipeline streams. Validation and Cut over then cover those tables.
This happens after you attach the stack, or without an attach when the stack has the name that
this session uses and writes to your target. The table list names the stack that the selection came from.

To migrate other tables, delete that CDC infrastructure on the CDC step, if no other migration
uses it. The tables that you converted in Schema Conversion are then selected again. Run the
prerequisite checks again before you continue. If Data Migration is already complete in this
session, choose **Start over** instead.

#### Use a Manual start point (MySQL)

In step 2, choose **Manual**. Then choose **Fetch current position** or enter a position,
and choose **Use this start point**.

> [!NOTE]
> A Manual start point saved by version 0.1.565 or earlier has lost its GTID set. On a
> source with `gtid_mode=ON`, enter the GTID set executed at exactly that position. Or
> choose **Fetch current position** again, which moves the start point to now.

### Start CDC after a Full load only run

You can still start CDC later without losing changes. First check this:

- **The run appended to rows from an earlier load:** Re-run Full Load choosing **Drop &
  reload**.
- **MySQL without `gtid_mode=ON`:** the watermark may miss a transaction that was
  committing at that moment. Validate with **Row count + checksum** once CDC has caught up. For an exact
  start point, run the Full Load again as Full load + CDC.

What Start CDC then does depends on the engine:

- **PostgreSQL:** the source connector creates its own slot and **re-snapshots every
  selected table first**, so the source is read a second time. A slot cannot be created at
  a past position.
- **MySQL:** CDC starts at the watermark, with no second read.

**MySQL, on a stack that has streamed before:** Start CDC refuses the newer start point.

1. Set the migration type to CDC only.
2. On the CDC step, delete the CDC infrastructure, then deploy it again.
3. Start CDC.

To compare the migration types, see [Chapter 0](00-before-you-begin.md#choose-a-migration-type).

### Starting again

**Stop CDC** deletes the two connectors. It keeps MSK, the networking and the recorded
position, so the next Start continues from there. No row is read again.

**To stop and restart CDC**

1. On the CDC step, choose **Stop CDC**, then confirm.
2. Do the work that needs CDC stopped, such as a reload.
3. When the card shows **Ready to resume CDC**, choose **Start CDC**, then **Start CDC**
   in the dialog.

> [!WARNING]
> Do not leave CDC stopped for long. The changes that the sink had not applied exist only
> in the MSK topics, so a restart is gapless only while the topics still retain them. They
> keep a change for 30 days. A stack deployed with 0.1.618 or earlier keeps it for 7 days,
> and at most 250 GiB per partition. Start CDC does not check this.
>
> After more than 7 days without a running sink, the next Start can apply all the retained
> changes again. When CDC has caught up, validate with **Row count + checksum**.

Also mind these points:

- **PostgreSQL:** while CDC is stopped, the slot makes the source keep its WAL, and the
  source's disk usage grows.
- **MySQL:** the binlog at the recorded position must still exist when you start again.
- **Many restarts:** each one uses more MSK partition capacity, which is not freed. After
  many restarts you may need to delete and redeploy the CDC infrastructure.
- **A table whose primary key has a [new type that keeps
  less](06-limitations.md#primary-keys-whose-new-type-keeps-less), or a type with fewer than six
  digits of a second:** after a start, the sink can first read up to 3 million earlier changes of
  the table again. In a test, 1 million took 22 seconds. New changes of the table wait meanwhile,
  and its **Stream lag** is not updated.

#### What the next Start does

After a Stop CDC, or after a Start that CloudFormation rolled back, the next Start continues
from the recorded position. On PostgreSQL that is the slot's position. You do nothing, as
long as the topics still retain the changes that were not applied.

These situations are different:

| Situation | What Start CDC does | What you do |
|---|---|---|
| The topics' retention period has passed | Skips the expired changes, with no error. | Move to new topics, as below. |
| MySQL: a newer start point, on a stack that has streamed | Refuses it: *This CDC stack cannot start from a newer start point*. | Move to new topics, as below. |
| MySQL: the first Start at a new start point | Checks that the captured tables are unchanged since that point ([Chapter 6](06-limitations.md)). No row is read again. | Nothing. |
| PostgreSQL: the source connector never completed its first snapshot | Snapshots every selected table again. | Nothing. |

**To move to new topics**

1. For a Manual start point, or CDC only on MySQL, first read [Moving CDC to a new start
   point](06-limitations.md#moving-cdc-to-a-new-start-point).
2. Choose **Delete CDC infrastructure**, then deploy it again. The new stack has empty
   topics.
3. With **Full load + CDC**, Re-run Full Load with **Drop & reload**. With **CDC only**,
   skip this step.
4. Choose **Start CDC**. With CDC only on PostgreSQL, this snapshots every selected table.

### When Start CDC is blocked (PostgreSQL source)

Start CDC checks the publication, the replication slot and inheritance child tables before
it creates a connector. Find your message below.

**These messages need only the route below:**

- *Replication slot invalidated*
- *CDC's replication slot is not at this Full Load's start point*
- a missing publication or slot
- a publication that misses a selected table

**These messages need something else first:**

| What you see | What to do first | Then |
|---|---|---|
| *CDC's publication does not publish every change type* | On the source, as the publication's owner, run `ALTER PUBLICATION … SET (publish = 'insert, update, delete')`. | Follow the route below. Only the route brings back the changes missed meanwhile. |
| A slot with that name belongs to another database, or is not a logical `pgoutput` slot | Drop it, or give this migration its own CDC stack name. | Follow the route below. With CDC only, start CDC again instead. |
| *CDC cannot snapshot a table that has inheritance child tables* | Full load + CDC: nothing. CDC only: switch the migration type to Full load + CDC. | Follow the route below. Or untick the parent table, while the table picker can still change. |

**This message does not block Start CDC:** *CDC's publication and replication slot could
not be checked*. The checks above do not run. Test the source connection on the Connect
step, then open Start CDC again.

**The route.** It depends on whether the stack's connectors were ever started. A Start that
CloudFormation rolled back counts as started.

**If they were never started:**

- **Full load + CDC:** Re-run Full Load with **Drop & reload**, which creates the slot
  again. Then choose **Start CDC**.
- **CDC only:** switch the migration type to Full load + CDC first, then do the same.
- **Without a second Full Load:** choose **Re-snapshot every table instead** in the Start
  CDC dialog. The dialog offers it only when that Start would pass its own checks.
  Otherwise it says *Re-snapshot every table is not offered here: a Start that re-snapshots
  is refused too.* Take one of the routes above.

**If they were started before:** the CDC topics may still hold changes no sink applied.
No re-snapshot is offered.

- **Full load + CDC:** choose **Delete CDC infrastructure** and deploy it again, then Re-run
  Full Load with **Drop & reload**. Then choose **Start CDC**.
- **CDC only:** choose **Delete CDC infrastructure** and deploy it again, then choose
  **Start CDC**. It snapshots every selected table. A row deleted on the source in between
  stays on Aurora DSQL, and Validation reports it as an EXTRA row.

**To undo a recorded re-snapshot** (*Manual re-snapshots instead of resuming from this
load's slot*), choose **Resume from the Full Load's slot instead** on the start point card.

> [!IMPORTANT]
> Give each migration in one AWS account and Region its own CDC stack name. On PostgreSQL, the
> slot's name derives from the CDC stack name.

### Other Start CDC messages

These messages stop Start CDC before it changes anything:

| Message | What to do |
|---|---|
| *A table needs a Kafka topic with one partition* | The table has a [primary key whose new type keeps less](06-limitations.md#primary-keys-whose-new-type-keeps-less), and its topic has more partitions. You changed the type, or added the table, after you deployed the CDC infrastructure. Choose **Delete CDC infrastructure** and deploy it again. Or set the column back to its converted type in Schema Conversion, apply it, and reload the table with **Drop & reload**. |
| *The column types on Aurora DSQL could not be read* | Choose **Start CDC** again. If it fails again, test the target connection on the Connect step. |
| *The MySQL version of the source could not be read* | Test the source connection on the Connect step, then choose **Start CDC** again. |
| *Too many key columns to send as text* (PostgreSQL) | The names of the `bit varying`, `numeric`, `money` and array primary-key columns that Aurora DSQL holds as `text` do not fit in the CDC configuration. Change the type of some of these columns in Schema Conversion and create the tables again. Or use **Start over** with fewer of these tables. |

## 4.4 How the sink handles DSQL's constraints in the data path

The sink handles most Aurora DSQL constraints for you. This table lists what you may
notice:

| Aurora DSQL constraint | What the sink does |
|---|---|
| **IAM authentication, no password** | Signs in with a short-lived token and renews it before it expires. |
| **Write conflicts (`SQLSTATE 40001`)** | Retries the whole **transaction** up to 10 times, with growing waits. After that, it keeps trying. |
| **Temporary condition (`XX000`, "server unavailable")** | Retries in the same way until Aurora DSQL answers. The row is **never dead-lettered**. |
| **At most 3,000 rows and 10 MiB per transaction** | Splits the changes into smaller transactions. |
| **Lost or refused connections** | Reconnects with a new token and applies the same changes again. Nothing is dead-lettered. |
| **Unique indexes** | Holds a conflicting change for up to 5 minutes. See [below](#unique-indexes-besides-the-primary-key). |

If `XX000` lasts, the CDC step reports that the sink is not applying changes. The stream
resumes by itself. If the error keeps coming back, contact AWS Support.

### Unique indexes besides the primary key

Usually you do nothing here: the sink waits, and the conflict resolves itself.

Aurora DSQL checks a unique index at once. It can therefore reject a change (`23505`)
because another row still holds the same value. Two source changes cause this:

- **An `UPDATE` of the primary key.** CDC replicates it as a delete and an insert, which can
  arrive in either order.
- **A unique value that passes from one row to another.** For example, one user gives up an
  email address and another user takes it.

**What the sink does.** It holds the change, and the later changes on its partition, until
the change that frees the value has applied. Other partitions keep applying. The wait shows
as Stream lag on its table.

**How long it waits.** Up to 5 minutes. The 5 minutes apply to each held change, longer if
an Aurora DSQL outage interrupts the wait. After that, the change is dead-lettered (*a
unique constraint rejected the row*) with the index name.

**When it skips the change.** On a table that is not re-keyed, the sink skips the held
change if a later change of the same row replaces it entirely. Until that later change
applies, the row keeps its earlier values. On a re-keyed (Composite key) table nothing is
skipped.

A change that waits for the same unique value can still be dead-lettered.
[§6.2](06-limitations.md#62-migration-process-limits) lists the cases, and how to repair
them.

### Foreign keys (applied at cut over, after the drain)

**While CDC streams, Aurora DSQL must have no foreign keys.** The changes of different
tables do not arrive in parent-before-child order, so a key would reject child rows
(`23503`). Start CDC is blocked until the keys are removed.

**At cut over, you add the keys,** after the last change has applied:

1. Each key is added `NOT VALID` at once. It enforces every new write from then on.
2. Aurora DSQL then validates the loaded rows in the background
   ([Chapter 2](02-evaluation-and-schema-conversion.md)).

> [!IMPORTANT]
> **MySQL:** child-row changes made by an `ON DELETE` or `ON UPDATE` action are not in the
> binlog, so they do not reach Aurora DSQL. The rows can then fail validation. **I've cut
> over to DSQL** waits until such a key has validated, or until you choose to cut over without that
> check.

### Triggers and routines

**Create triggers at cut over,** after the last change has applied. The tool does not create
triggers or routines.

The changes that CDC writes already include what the source trigger did. If the same trigger
runs on Aurora DSQL while CDC streams, it does the work twice. Its writes also count toward
the limit of 3,000 rows per transaction.

- **To prepare a trigger earlier**, create it while nothing writes to the table. Disable it
  at once with `ALTER TABLE … DISABLE TRIGGER …`. Enable it at cut over with
  `ENABLE TRIGGER`.
- **Routines** can be created at any time before something calls them.
- **After a reload**, create the table's triggers again. **Drop & reload**, and Replace in
  Schema Conversion, drop them.

Start CDC's dialog warns about each enabled trigger that CDC's writes would fire (*N
enabled triggers on tables CDC writes*). It also gives the statement that disables it.
Retry CDC opens no dialog, so it writes the warning to the activity log.

### CDC infrastructure with older CDC plugins

CDC infrastructure keeps the CDC plugins it was deployed with, even after you upgrade the
tool. These are the source connector and the sink. The CDC step then shows *This CDC
infrastructure runs older CDC plugins*.

How you get the current plugins depends on the version that deployed the CDC infrastructure:

- **0.1.618 or later, CDC runs:** choose **Update CDC plugins** in that notice. The tool makes
  the checks of Start CDC first. Then it stops CDC and starts it again with the current plugins.
  CDC continues from where it stopped, so no change is lost. New changes reach Aurora DSQL again
  after 8–10 minutes. You can close the browser.
- **0.1.618 or later, CDC is stopped:** choose **Start CDC**. It updates the plugins.
- **Earlier than 0.1.618:** choose **Delete CDC infrastructure** and deploy it again.
  [§6.2](06-limitations.md#cdc-infrastructure-deployed-by-an-earlier-version) lists what
  differs, and what the delete costs you.

If the checks find a problem, **Update CDC plugins** stops nothing and shows the problem. If CDC
still does not start again, the CDC step says why. Solve it, and choose **Start CDC**. Choose it
also if the app restarts before CDC runs again.

If a start with new plugins fails, the stack keeps its earlier plugins, and the next **Start
CDC** uses them. To try the update again, choose **Update CDC plugins** when CDC runs.

#### PostgreSQL network addresses

A column that is `inet`, `cidr`, `macaddr` or `macaddr8` on Aurora DSQL needs CDC
infrastructure deployed by version 0.1.592 or later (sink plugin v58).

On an older stack, Start CDC and Retry CDC refuse the table (*This CDC infrastructure cannot
stream network-address columns*). With Full load + CDC, the Full Load step warns before the
load.

These columns are not affected:

- a column stored as `text`;
- a column that your exclusions keep out;
- a STORED generated column.

#### Columns whose type you changed

CDC infrastructure with older CDC plugins cannot write these columns:

| Column | CDC plugins | What goes to the dead-letter queue |
|---|---|---|
| A text column whose type you changed in Schema Conversion, for example to `uuid`, `jsonb`, `date` or `numeric` | Before v61 | Every insert and update of the table |
| A primary-key column of another type, such as `TIME` or `INT`, that you changed to `text` | Before v61 | Every delete |
| A MySQL `FLOAT` or PostgreSQL `real` primary-key column that you changed to `text` | Before v62 | Every delete |
| A MySQL `BINARY` or `VARBINARY` column that you changed to `uuid` | Before v62 | Every change that holds a value for the column |

The CDC step names these columns (*This CDC infrastructure cannot write a column whose type was
changed*). With Full load + CDC, the Full Load step names them before the load. Start CDC stays
available, so do one of the following first:

- Choose **Delete CDC infrastructure** and deploy it again.
- Set the column back to its converted type in Schema Conversion, then reload the table with
  **Drop & reload**. You cannot do this for a `BINARY` or `VARBINARY` primary-key column, because
  Aurora DSQL refuses `bytea` in a key.

With any plugin, CDC writes a few changed types differently from Full Load. See
[§6.2](06-limitations.md#columns-that-cdc-writes-differently-from-full-load).

## 4.5 The 1 MiB per-value limit, and the DLQ

Aurora DSQL rejects a **single value larger than 1 MiB**. How the size is measured depends
on the type:

- **`bytea`:** the raw size.
- **`text`, `json` and `jsonb`:** the size after Aurora DSQL's compression, so a larger
  value can still fit.

What happens depends on the size of the value, and of the whole change event that carries
it:

| Size | What happens |
|---|---|
| **Value up to 1 MiB** | It is applied. |
| **`bytea` value over 1 MiB** | The sink refuses it **before writing**, and dead-letters the row. |
| **`text` or JSON value over 1 MiB** | It goes to Aurora DSQL, as in Full Load. It is stored if it compresses below 1 MiB. Otherwise the row is dead-lettered. |
| **Change event over 4 MiB** | The source connector stops, and **CDC stops for every table**. Nothing is dead-lettered. |

A row refused for its size is dead-lettered as an oversized value, and the other changes
keep flowing.

> [!WARNING]
> Exclude a column that can make a change event this large **before** you deploy the CDC
> infrastructure. A MySQL `UPDATE` carries the old and the new row, so a value of about
> 2 MiB can already make a 4 MiB change event. The same applies to a PostgreSQL table with
> `REPLICA IDENTITY FULL`. For a MySQL `JSON` value, the size of the text that MySQL prints
> counts. It can be larger than the stored value.

**To exclude a large column**

1. On the Data Migration step, open **Exclude tables & columns...** under the table list.
2. Check the *Oversized-LOB candidates* section. It lists the columns that Evaluation flags
   as `OVERSIZED_LOB`.
3. Add a rule for the column, and save.

A key column, or one whose domain is `NOT NULL`, cannot be excluded
([§13.5](13-excluding-tables-and-columns.md#135-oversized-lob-candidates-and-check-sizes)).

An excluded column is NULL in the rows the tool writes. Rows that were on Aurora DSQL
before CDC started keep their values, and Validation counts them.

### What gets dead-lettered

The sink dead-letters two kinds of change:

- **A change that Aurora DSQL permanently rejects.** Examples are an oversized value, a
  missing column, a type mismatch, and a `CHECK` or unique violation.
- **A value that its column cannot hold exactly** ([§4.2](#a-value-that-its-column-cannot-hold)).

The sink retries temporary failures and does not dead-letter them.

A dead letter is **never retried**. The rest of the stream continues. If the sink can
neither apply nor dead-letter a change, the connector stops instead of skipping it.

### Inspect dead letters

The **Dead-letter queue (poison records)** card on the CDC step shows what was set aside. Its
header gives the number of records.

**To inspect dead letters**

1. On the CDC step, open the **Dead-letter queue (poison records)** card. Choose the
   refresh icon to read the newest records.
2. Read the banner at the top of the card, if there is one. It names the cause and the
   repair ([§4.2](#detecting-and-handling-source-schema-drift)).
3. See which tables are affected under **By table**.
4. Look through the records: **Time**, **Table**, **SQLSTATE** and **Reason**. The list
   shows the latest 200. To narrow it, type in **Filter records**.
5. To save the records, choose **Download CDC error log**. The file is JSON.
6. Repair each table, then validate it with CHECKSUM.

**What the card shows**

- **Row values are never shown.** The reason contains the SQL statement with `?`
  placeholders, and no credentials.
- **An oversized value** has an **Exclude column…** button. It prepares an exclusion rule,
  which applies when the rules can change.

**When the card is not complete**

- **After an app restart** the record list is empty, but the count per table remains. Cut
  over uses that count ([§5.5](05-validation.md#55-cdc-dead-letters-and-cut-over)).
- **After 10,000 dead letters** the list and the download have only the newest 10,000. The
  counts still include every record.
- **"This count is a minimum, not a total"** means the tool could not read the whole log.

In all three cases, find the complete record in the CloudWatch log group
`/msk-connect/<stack>-cdc`. The sink writes each dead letter there too, and the log group
keeps it for 30 days.

### What CDC does with later changes to a row that Full Load quarantined

The Full Load can also set a row aside (**quarantine** it). That row is on the source but
not on Aurora DSQL. When it changes later:

| Source change | Result on Aurora DSQL |
|---|---|
| `DELETE` | Nothing to delete. The row is absent on both sides, which is correct. |
| `UPDATE` that makes the value small enough | The row is inserted. The gap is closed. |
| `UPDATE` with a value still too large | The row is dead-lettered. The gap remains, and you can see it. |
| No change | The gap remains, and CDC reports nothing. Only **Validation** shows it. |

**To close the gap before cut over**

1. Fix the value on the source.
2. Choose **Stop CDC**.
3. **Reload** the table.
4. Choose **Start CDC**.

Or exclude the column.

## 4.6 Monitoring CDC progress (the migration monitor)

While CDC runs, the Data Migration step shows a live monitor. It refreshes by itself and
never runs a `COUNT(*)` on the source. To update the two row-count columns, choose
**Refresh source/target counts**.

| Column | What it means |
|---|---|
| **Full Load rows** | Rows that the Full Load loaded. |
| **Inserts**, **Updates**, **Deletes** | Changes applied since CDC started streaming. |
| **Source rows (est.)** | An estimate from the source's catalog. |
| **Target rows** | The exact count on Aurora DSQL. |
| **Stream lag** | How far the target is behind the source, in time. |
| **Quarantined** | Dead-lettered changes. |
| **Consistency** | The overall state of the table, as below. |

| Consistency | Meaning |
|---|---|
| *consistent* (green) | Nothing looks wrong. This is not a proven match. |
| *replicating…* (amber) | The target is still catching up. |
| *rows missing* (red) | The newest rows arrived, but some earlier rows are missing. |
| *data quarantined* (red) | Changes were dead-lettered. |
| *refresh to check* | The counts are missing, or older than the last applied change. Choose **Refresh source/target counts**. |
| *validate to check* | The lag could not be read, or the sink had stopped. Only Validation can tell. |

Only Validation proves that the source and the target match.

### Stream lag — a real time measure, not a row count

**Stream lag** is the time between the commit on the source and the apply on Aurora DSQL.
The sink reports it only while it applies changes. A chart plots the worst lag over time.
When the sink applies nothing, the line stops. It does not fall to zero.

| Stream lag | Meaning |
|---|---|
| `8.5s behind`, `2m 10s behind` | How late the newest change was applied. |
| `caught up` | The newest change was applied in less than one second, or the highest primary keys were equal when you last refreshed the counts. |
| `no change applied for 9 min (last one was 2.5s late)` | The sink applied nothing newer to this table. Either no change is waiting, or the sink has stopped. |
| `N behind (PK)` | When you last refreshed the counts, the highest primary key on Aurora DSQL was N behind the source. This works only for a single-column integer key. |
| `—` | The tool has not seen an applied change yet. |
| `unknown` | The tool could not read the lag. Check that its IAM role allows `cloudwatch:ListMetrics` and `cloudwatch:GetMetricData`. |

- **`caught up` is not proof on its own.** It can also mean that a first snapshot has not
  reached the table yet. Only Validation is proof.
- **A change that the sink holds for a unique index** counts as lag on its table while it
  waits.

**CDC has caught up** when both of these are true:

- Stream lag is a few seconds at most, or shows `no change applied` for 5 minutes or more.
- **Pipeline health** shows both connectors running, and no stall.

**Before cut over**

1. Stop writes on the source.
2. Wait at least 5 minutes after the last write. The sink can hold a change that long.
3. Choose **Refresh source/target counts**. Check that no table is behind, and that
   **Pipeline health** shows no stall.
4. Follow [the cut-over steps](10-cut-over.md#103-cut-over-with-cdc).

### Pipeline health and change flow

The **Pipeline health** card shows the state of each connector, and two rates: what the
source connector reads and what the sink writes. The **Change flow** line says:

| Change flow | Meaning |
|---|---|
| *Streaming — changes are flowing* | CDC is working. |
| *At or below the idle floor* | There is little or no traffic. This does not prove that every change has applied. |
| **Sink stalled — changes are NOT reaching DSQL** | The source has had changes for about 3 minutes in total, but the sink has applied none. Do not cut over. |

If the source goes quiet during a stall, for example because you stopped writes, the notice
changes to **The sink had stopped applying changes, and nothing shows that it resumed**.
Changes may still be waiting.

1. Choose **Refresh source/target counts**.
2. Validate every table with **Row count + checksum**. When every table matches, nothing is
   waiting and the notice goes away.
3. If a table does not match, choose **Stop CDC**, then **Start CDC**.

When the sink is stalled, open the sink connector log in the CloudWatch log group
`/msk-connect/<stack>-cdc`, and look for a repeating line.

**`Commit of offsets timed out`** means that the sink lost its place in the stream. Choose
**Stop CDC**, then **Start CDC**.

**`DSQL apply failed (transient sqlstate=…)`** contains a code. Find the code in this table:

| Code | What it means | What to do |
|---|---|---|
| `XX000` | A temporary Aurora DSQL condition. | Wait: the sink resumes by itself. Contact AWS Support if it lasts. |
| `08xxx`, `57xxx` or `null` | The sink cannot reach the cluster. | [Check the connection](#check-the-sinks-connection-to-aurora-dsql). |
| `28xxx` | Aurora DSQL refused the IAM token. | Check that the connector's IAM role may still connect. |
| `53300` | The cluster has too many open connections. | Close idle connections elsewhere, or raise the quota. |
| `53400` | Connections are opened too fast. | Wait, or open fewer connections elsewhere. |
| `40001` | Something else writes the same rows on Aurora DSQL. | Stop it until cut over. |

#### Check the sink's connection to Aurora DSQL

1. Check that the cluster still exists.
2. Check that the connector subnets reach its endpoint on port 5432: the security group,
   and the NAT gateway or the Aurora DSQL VPC endpoint with its DNS.
3. Check that the connector's IAM role may still connect.

The sink resumes once it can connect.

#### A stopped connector

A stopped connector's row turns red. **Retry CDC** cannot restart it.

1. Read the cause. If the tool recognizes it, the row reads *Stopped —* with the cause, and
   an error notice says what to do. Otherwise the row reads *Stopped — a task is not
   running. Restart required.*, and the log group above has the details.
2. Fix the cause.
3. Choose **Stop CDC**, then **Start CDC**. The Start CDC card keeps the cause until then.

If the notice **Column values are arriving empty** appears, the source connector could not
convert the named columns and sent NULL. The rows were applied, so there is no dead
letter. Follow the notice.

### Re-keyed PostgreSQL tables: the REPLICA IDENTITY re-check

This section applies only to a PostgreSQL table that CDC **re-keys**: its composite key on
Aurora DSQL adds a column outside the source primary key. The source table and every
partition need `REPLICA IDENTITY` **FULL**.

> [!WARNING]
> Below FULL, a `DELETE` can leave its row on Aurora DSQL with no error and no dead letter.
> An `UPDATE` that changes only the added column is dead-lettered (*a unique constraint
> rejected the row*) and leaves the old row.

While CDC runs, the tool re-reads `REPLICA IDENTITY`, at most every 2 minutes. It shows
these notices:

**Deletes on re-keyed tables can be lost** (red)

- **Meaning:** a table or one of its partitions is below FULL. Cut over is held.
- **What to do:** follow the procedure below.

**REPLICA IDENTITY is FULL again** (amber)

- **Meaning:** the fix is in, but earlier deletes may be missing.
- **What to do:** run a CHECKSUM. Cut over waits for a match that started after the fix
  ([§5.6](05-validation.md#56-re-keyed-postgresql-tables-and-cut-over)).

**REPLICA IDENTITY was below FULL on re-keyed tables** (amber)

- **Meaning:** the same, for a table that CDC no longer re-keys. Either you set it back to
  **Keep source PK** and redeployed CDC, or the source primary key now covers the composite
  key.
- **What to do:** run a CHECKSUM, as above.

**Can't re-check REPLICA IDENTITY on the source**

- **Meaning:** the tool has no source password after an app restart, or the last read
  failed.
- **What to do:** reconnect on the Connect step, or wait 2 minutes for the next read. Keep
  the tables at FULL meanwhile.

**To repair a table below FULL**

1. On the source, run this for the table and for each partition:

   ```sql
   ALTER TABLE orders REPLICA IDENTITY FULL;
   ```

   Partitions do not inherit the setting, and a new partition starts at `DEFAULT`.
2. On the CDC step, choose **Check again**.
3. Run Validation. It compares the table by CHECKSUM.
4. If the table differs, repair its rows:
   - **Full load + CDC:** let CDC catch up and choose **Stop CDC**. Reload the table with
     **Drop & reload**, then choose **Start CDC**.
   - **CDC only:** delete the extra rows on Aurora DSQL by hand.
5. If you repaired rows, validate the table again.

**PostgreSQL 18:** for a table with a generated column, the notice names **Keep source PK**
instead of FULL ([Chapter 6](06-limitations.md)).

### The source schema re-check

While CDC runs, the tool compares the captured tables' definitions with the Step 1
inventory ([§4.2](#changes-that-dead-letter-nothing-the-source-schema-re-check)). It shows
these notices beside the dead-letter queue card:

**Source schema changed on N captured table(s)** (red)

- **Meaning:** one line per table says what changed and what that does to the rows. Cut over
  is held. A change that the dead-letter banner already reports is listed only there.
- **What to do:** follow [To handle a source schema
  change](#42-cdc-replicates-data-not-schema--important), then choose **Check again**.

**The source schema changed while CDC ran** (amber)

- **Meaning:** the definitions match again, but values written meanwhile may differ.
- **What to do:** run a CHECKSUM. Cut over waits for a match that started after that time
  ([§5.7](05-validation.md#57-source-schema-changes-and-cut-over)).

**Can't re-check the source schema**

- **Meaning:** the tool has no source password after an app restart, or the last read failed
  or found none of the tables.
- **What to do:** reconnect on the Connect step to the same database, or wait 5 minutes for
  the next read. Avoid DDL on migrated tables meanwhile.

A table that is no longer in the Step 1 inventory cannot be compared. Acknowledge it on the
Cut over step with **Continue without this check**.

---

| ← Previous | Next → |
| :--- | ---: |
| [3. How Full Load works](03-full-load.md) | [5. How Validation works](05-validation.md) |
