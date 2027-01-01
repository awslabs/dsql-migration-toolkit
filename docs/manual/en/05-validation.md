# 5. How Validation works

[User Manual](README.md) › 5. How Validation works

_Language: **English** | [한국어](../ko/05-validation.md) | [日本語](../ja/05-validation.md)_

> **Excluded columns** are proven NULL rather than value-compared: see [13.9 Validation and Cut over](13-excluding-tables-and-columns.md#139-validation-and-cut-over).

Validation compares every migrated table on Aurora DSQL with its source table and tells you
whether you can cut over. Run it after Full Load. With CDC, run it after the stream has
caught up, and again as the last check before cut over.

**Topics**

- [Run Validation](#run-validation)
- [Read the verdict](#read-the-verdict)
- [5.1 What it compares](#51-what-it-compares)
- [5.2 Live-source drift](#52-live-source-drift)
- [5.3 The orphan check](#53-the-orphan-check)
- [5.4 Investigate and repair a mismatch](#54-investigate-and-repair-a-mismatch)
- [5.5 CDC dead letters and cut over](#55-cdc-dead-letters-and-cut-over)
- [5.6 Re-keyed PostgreSQL tables and cut over](#56-re-keyed-postgresql-tables-and-cut-over)
- [5.7 Source schema changes and cut over](#57-source-schema-changes-and-cut-over)

## Run Validation

### Before you start

- Finish the **Data Migration** step.
- Test the source and target connections on the **Connect** screen. After an app restart,
  test them again.
- For the final check, stop writes to the source first. With CDC, then let the stream
  drain: wait at least 5 minutes after the last source write, and check that no table is behind
  and that the sink has not stalled ([§10.3](10-cut-over.md#103-cut-over-with-cdc)).

### Start and read a run

**To run Validation**

1. Open the **Validation** step.
2. Under **Objects to validate**, keep every table selected. Choose a table to leave it out. With
   more than 20 tables, open **Show the N tables** first.
3. Under **Comparison mode**, choose **Row count** (the default) or **Row count + checksum**.
   For the check before cut over, choose **Row count + checksum**: only a checksum sees a
   changed value.
4. Keep **Reconcile every record** on (the default). If you need them, turn on **Check for
   orphan records** ([§5.3](#53-the-orphan-check)) and **Fast sweep**
   ([§5.1](#51-what-it-compares)). Both are off by default.
5. Choose **Start validation**. The comparison runs in the background and changes no
   rows on either database.
6. Read the verdict at the top of the page, then **Tables needing attention**. The report appears
   when the comparison ends. **Cut over** opens when the identity sequences are updated too.
7. If you fixed a table, choose **Re-check** beside it. The tool compares only that table
   again and updates the report.
8. Under **Export report**, choose **JSON** or **Text** to keep the result with your cut-over
   decision. The report holds primary key values but no other row values.

**Cancel validation** stops the run without a report. A statement that is already running
finishes first, which can take a while on a [very large table](#very-large-tables).

> [!NOTE]
> After the comparison, the tool advances the identity sequences on Aurora DSQL past the
> migrated rows. **Stop updating** stops that and keeps the report. If a notice says *Identity
> sequence sync failed — do not cut over yet*, or that the update did not finish, run Validation again. Otherwise the application's first insert can hit a duplicate key. If it fails
> again, advance each named sequence with `ALTER TABLE … ALTER COLUMN … RESTART WITH`.

**From the command line (optional).** Two read-only scripts exit with a nonzero code when
something differs ([`scripts/README.md`](../../../scripts/README.md)). They do not compare
values, so use the Validation step for the cut-over decision.

- `scripts/compare_rows.py` compares row counts. `--watch N` repeats the check every N
  seconds while CDC catches up.
- `scripts/cdc_consistency_check.py` names every primary key that is missing or extra, for
  tables with a single-column integer key.

## Read the verdict

The following table lists the verdicts at the top of the page. The page header and the sidebar show the
short form, such as *Match* or *3 tables differ*.

| Verdict | Meaning | What to do |
|---|---|---|
| **Ready for cut-over** | Every table matches in the checks that ran. | Read the note in the verdict, then continue to **Cut over**. |
| **Row counts match - run Row count + checksum before you cut over** | The run compared only row counts, so a changed value would not show. | Run again with **Row count + checksum**. If the verdict names **Fast sweep**, also turn that off. |
| **Matched in the last session** or **Row counts matched in the last session** | The app restarted after the comparison. | You can continue. To be sure, run Validation again. |
| **Row counts match, but records are unverified** | No table has a single-column integer key, so no record was reconciled. | Run again with **Row count + checksum**. Cut over waits for it. |
| **Tables match — cut over waits until the identity sequences are updated** | The comparison is done and the sequences are being updated. | Wait. |
| **Tables match — update the identity sequences before you cut over** or **… are not updated yet** | The update was stopped, failed or did not run. | Run Validation again, or choose **Sync identity sequences** on **Cut over**. |
| **Tables match — cut over waits until the result covers every migrated table** | A table you selected later has no result. | Load it and run Validation again, or turn it off under **Objects to validate**. |
| **Tables match — cut over waits …** or **is held …**, naming CDC changes, REPLICA IDENTITY or the source schema | The tables match, but CDC may have missed a change. | Choose **Re-check N table(s) with CHECKSUM** if it is offered. See [§5.5](#55-cdc-dead-letters-and-cut-over), [§5.6](#56-re-keyed-postgresql-tables-and-cut-over) or [§5.7](#57-source-schema-changes-and-cut-over). |
| **Tables may have changed after they were validated — cut over waits** or **A Full Load is running — cut over waits until it finishes** | A table was loaded again, or Schema Conversion ran **Replace** on it, after the comparison. | If a load is running, wait until it finishes. If a table is not completely loaded, or **Replace** recreated it, load it first (**Retry unfinished tables** or **Reload specific tables**). Then **Re-check** the tables. If the message says that the record of the last Full Load was lost, start a new Full Load and run Validation again. |
| **The missing rows are explained — accept the gap or fix the source and reload** | The only missing rows are rows that the load could not store. The values of the other rows in those tables are not proven. | See [Missing rows](#missing-rows). |
| **Not ready for cut-over** | At least one table did not pass, or orphan rows were found. | See [§5.4](#54-investigate-and-repair-a-mismatch). |
| **Not ready for cut-over - N tables could not be compared** | No difference was found, but the comparison is not complete. | Fix the cause that each table names, then choose **Re-check**. |

A table in **Per-table results** that is not a **Match** has one of these results:

| Result | Meaning | What to do |
|---|---|---|
| **Differs** | Row counts, checksums or primary keys differ, or an excluded column holds values. | See [§5.4](#54-investigate-and-repair-a-mismatch). For an excluded column, see [§13.9](13-excluding-tables-and-columns.md#139-validation-and-cut-over). |
| **Missing rows explained** | The only missing rows are rows that the load could not store. | See [Missing rows](#missing-rows). |
| **Orphan check could not run** | The data matched, but the orphan check failed. | See [§5.3](#53-the-orphan-check). |
| **Could not be compared** | The comparison failed. Other tables are not affected. | Fix the cause that the message names, then choose **Re-check**. |

The **Cut over** step shows its runbook only when every table passes, no orphan row was
found, no table changed after it was compared, and the CDC checks in 5.5–5.7 are clear. Two
exceptions need your decision there: an explained gap that you accept, and a CDC check that you
[continue without](#continue-without-this-check).

A new Full Load clears the last result, so run Validation again after it. A retry or a reload of
single tables keeps the result, and you **Re-check** only those tables.

With Full load + CDC, a table that you deselect after the Full Load, before CDC starts, is not
validated. If your last report is older than that change, run Validation again.

## 5.1 What it compares

Validation counts the rows on both sides when you run it. The counts are exact.

| Check | What it finds | What it cannot find | Cost |
|---|---|---|---|
| **Row count** | A different number of rows. | Changed values, or a missing row that an extra row offsets. | Lowest |
| **Checksum** | Any difference in the compared columns. | A difference in a column it leaves out. | Reads every row |
| **Reconcile every record** | The primary keys that are missing or extra on the target. | Changed values in other columns. | Reads every key |

Validation compares rows, not indexes. A match does not show that every unique index is in place.
The **Cut over** screen checks them ([§10.4](10-cut-over.md#check-the-unique-indexes)).

### Columns the checksum leaves out

Some types have no text form that is the same on both engines. The report lists these
columns under **Some columns were not value-compared**.

| Source | Types left out |
|---|---|
| MySQL | `FLOAT`, `DOUBLE`, `JSON` |
| MySQL, when you changed the target type | A text, `ENUM` or `SET` column that you changed to `json`, `jsonb`, `interval` or a floating-point type. A number that you changed to a floating-point type. A `FLOAT` or `DOUBLE` column, unless you changed it to an integer type or `boolean`. A `JSON` column, unless you changed it to `jsonb`, `text`, `varchar` or `char` |
| PostgreSQL | `json` (`jsonb` and floating-point types are compared) |
| PostgreSQL, when you changed the target type | A column that you changed to `json`. A `money` column that you changed to a floating-point type. A `bit(n)` column, with n of 2 or more, that you changed to `numeric`, `boolean` or a floating-point type. A `bit varying(n)` column that you changed to a number type |

The report also lists other changes between types that have no common text form, such as `uuid` to
`bytea`.

No check finds a different value in such a column. If the values matter, compare them
another way.

### Columns whose type you changed

The checksum compares the value that the new type stores. For example, the text `007` matches the
number `7`. It reads a text as Aurora DSQL reads it: `Jan 2, 2024` and `01/02/2024` in a `date` column
are both January 2, 2024.

The following cases show as a difference:

- **The new type shortens the value.** For example, a number loses decimal places, or a `date` column
  loses the time of day.
- **A MySQL `JSON` column that you changed to `jsonb` holds `-0.0`, or a number that MySQL prints with an
  exponent,** such as `1e15` or `1e-20`. `jsonb` prints it in another form. The stored value can still be
  right.

**If the report says that MySQL did not return the texts of some rows,** the table is not compared. Raise
`max_allowed_packet` on the source, for example to 64 MB, then choose **Re-check**. The default of
MySQL 5.7 is 4 MB.

### Tables that are not reconciled

**Reconcile applies to single-column integer PKs** (a PostgreSQL domain over an integer type
counts). A MySQL `TINYINT(1)` key counts too, although it is a boolean on Aurora DSQL. An integer
key that you changed to `text`, `varchar` or `char` does not count. A single-column MySQL `BINARY(16)`
key that you changed to `uuid` is reconciled too.

A table with a composite or non-integer key shows *n/a* under **Missing** and **Extra**. Its
row count is still compared, and so is its checksum if you chose that mode.

### Tables compared by row count only

**Fast sweep** makes a large run faster. A table whose row counts match gets no checksum and
no reconciliation, and the report says so. To check those tables fully, choose **Deep-check N
count-only table(s)**.

A table that CDC may have missed a change for is always compared by CHECKSUM, whatever mode
you choose. The options name these tables before you run.

### Very large tables

Validation normally reads a table in small pages. These cases are different:

- **One long statement on a MySQL source.** The checksum is read in one statement when the
  key has a descending part or a prefix part, or when a page cannot be trusted. It reports
  no progress while it runs. On a very large table the 15-minute no-progress limit can end
  the run.
- **A MySQL text column whose type you changed.** The checksum of its table can take more than twice as
  long, for example when most of the texts look like `Jan 2, 2024`.
- **A page that cannot be trusted on a PostgreSQL source.** The result is **Could not
  be compared**, never a match.
- **A table with no primary key on Aurora DSQL.** The tool does not migrate such a table. If
  you validate one, a very large count can exceed Aurora DSQL's 5-minute transaction limit
  and end as **Could not be compared**.

## 5.2 Live-source drift

**Source changes since the comparison** says whether the source changed after the Full
Load's start point, the *watermark*. The report shows that time as **As-of (consistency
point)**.

| Result | What to do |
|---|---|
| **No source changes since the snapshot** | Nothing. |
| **Source has advanced since the snapshot — expected with CDC** | Before cut over, stop source writes, let CDC drain, and run Validation again. |
| **Source has advanced since the snapshot — not replicated now** | CDC is part of the migration but does not run. Start or repair it, let it catch up, and run Validation again. |
| **Source has advanced since the snapshot** | The tool has not read the state of CDC yet. Open the Data Migration step, then come back. |
| **Source has advanced since the snapshot — not replicated** | Stop source writes and run Validation again with **Row count + checksum**. If a table differs, run Full Load again with **Drop & reload**. |
| **Could not tell whether the source changed** | Stop source writes and run Validation again. |
| **Compared against the live source (no snapshot)** | The run had no start point to compare with, which is normal with CDC only. Stop source writes and run Validation again. |

- **MySQL source:** the tool compares the source's GTID with the start point's. Without GTID
  it compares the binlog position.
- **PostgreSQL source:** the result is always **Could not tell whether the source changed**.

## 5.3 The orphan check

An *orphan* is a child row whose foreign key has no matching parent row. Choose **Check for
orphan records** in these cases:

- **You keep the foreign keys.** Orphans make Aurora DSQL's validation of an added foreign
  key fail ([Foreign keys](02-evaluation-and-schema-conversion.md#foreign-keys)). The check is
  your **early warning**, so run it in a rehearsal, before you stop writes.
- **You removed the foreign keys.** The check shows whether the data still follows them.

It counts the rows whose (non-null; for a `MATCH FULL` key, not all-NULL) foreign key has no
parent. The **Orphan records** section shows the result:

| Result | Effect | What to do |
|---|---|---|
| Orphan rows found | Not ready for cut-over. **Cut-over readiness** shows a failed **No orphan rows** row. | Fix the rows on the source. See [Fix orphan rows](#fix-orphan-rows). |
| **N foreign key(s) not checked** | None on the verdict. The parent table is not on Aurora DSQL. | Migrate the parent table. If you do not want foreign keys on Aurora DSQL, turn off **Preserve foreign keys** in Schema Conversion. This applies to all of them. |
| **The orphan check could not run** | The table is not matched. Its counts and checksum stay visible. | Fix the cause that **Orphan records** names and choose **Re-check**, or turn off **Check for orphan records** and run again. |

A check can fail, for example, because a foreign key column's type no longer matches its
parent key. If the data matched, the table's result reads **Orphan check could not run**, and
**Cut-over readiness** shows a failed **Orphan check ran** row. A reload does not help: **How
to recover** says there is nothing to backfill.

### Fix orphan rows

A reload copies the same orphan rows again, so fix them on the source.

**To fix orphan rows**

1. If CDC is running, let it catch up and choose **Re-run validation**. A child row can arrive
   before its parent. Continue only if the orphan rows stay.
2. On the source, correct the child rows or add their parent rows.
3. Get the change to Aurora DSQL. CDC carries it. With Full load only, choose **Reload
   specific tables** on the Full Load step and select the tables that you changed. Choose
   **Drop & reload** if you changed or deleted rows.
4. Choose **Re-run validation**. A table that matched has no **Re-check**.

If other tables also differ, repair them first ([§5.4](#54-investigate-and-repair-a-mismatch)).
A parent row that is missing on Aurora DSQL also leaves orphan rows. If the load could not store
the parent row, do not change the child rows. Close the gap in the parent table instead
([Missing rows](#missing-rows)).

With a MySQL source and CDC, a row can be an orphan on Aurora DSQL only, because CDC does not
carry the changes of an `ON DELETE` or `ON UPDATE` action. In that case,
[reload the child table](#reload-one-table).

If you do not want foreign keys on Aurora DSQL, turn off **Preserve foreign keys** in Schema
Conversion. This applies to all of them. Then turn off **Check for orphan records** and run
Validation again. The check covers the source's foreign keys, also when **Preserve foreign keys**
is off.

## 5.4 Investigate and repair a mismatch

**Tables needing attention** gives the reason for each table and, for a reconciled table,
sample primary keys.

**Rule of thumb:** three differences are expected. CDC has not caught up yet, the source
changed after a Full load only run, or the load could not store some rows. Any other
difference is a fault that you repair before cut over.

### Missing rows

A table with fewer target rows has one of these causes:

- **The source changed after the load.** Check [§5.2](#52-live-source-drift). With CDC, wait
  until the stream catches up and choose **Re-check**.
- **The load could not store some rows**, for example because of a value over Aurora DSQL's
  1 MiB limit. The table says *Fully explained: N rows were permanently dropped during the
  migration*. Its result is **Missing rows explained**, not a match, because the rows are missing.
- **Something else.** The table says *Partly explained*, or gives no explanation. Repair it
  with [How to recover](#how-to-recover).

**To close a fully explained gap**, do one of these:

- Reduce the source value below the limit, then reload the table. A reload alone does not
  help.
- On the **Cut over** step, choose **Accept the N-row gap and continue to cut-over**. Those
  rows will not exist on Aurora DSQL. A new Validation run, or a **Re-check** that finds a
  different gap, asks you again. If child rows of the missing rows are left without a parent, the
  step names them. Aurora DSQL's check of the loaded rows then fails for those foreign keys.

A checksum always differs while a row is missing. It therefore does not prove the values of the
other rows in that table.

After an app restart, the tool no longer knows how many rows were dropped and reports the
gap as unexplained. Compare it with the **Full Load error log**.

### Extra rows

A **target surplus** during CDC usually means that a source `DELETE` is not applied yet. Wait
until the stream catches up, then choose **Re-check**.

If the rows stay, the delete was lost, or the rows were deleted between the Full Load and a
CDC start that took a new snapshot. **How to recover** then shows *The target holds rows the
source does not — a delete never landed*. While CDC runs, the title is *If the extra rows stay,
a delete never landed*. Appending cannot remove a row, so [reload that table](#reload-one-table).

### A checksum difference with equal row counts

Some rows hold different values. [Reload the table](#reload-one-table) with **Drop &
reload**. An append does not repair a changed row.

A CHECKSUM difference on a table that has a trigger on Aurora DSQL can come from the
trigger, which may have changed the copied rows. When the table's row counts match,
Validation names the triggers Aurora DSQL has on it.

**To repair a table that a trigger changed**

1. [Reload the table](#reload-one-table) with **Drop & reload**. This also drops the trigger.
2. Run Validation again.
3. Create the trigger again after the load. With CDC, do so at cut over, after the final
   drain.

After an app restart, a restored report names the triggers only once you **Re-check** that
table.

### Reload one table

This repair keeps the original CDC start point, so CDC can continue afterward.

> [!WARNING]
> **Drop & reload** deletes the table's rows on Aurora DSQL, with its triggers and foreign
> keys, and copies the table again.

**To reload one table**

1. If CDC is running, let it catch up and choose **Stop CDC**.
2. With **CDC only**, switch the migration type to **Full load + CDC**. CDC only has no Full
   Load step.
3. On the Full Load step, choose **Retry unfinished tables** first if it is shown. **Reload
   specific tables** appears when no table is left unfinished.
4. Choose **Reload specific tables**, select the table, and choose **Drop & reload**. With **Full
   load only**, **Reload these tables…** on the Validation step opens this dialog with the tables
   that differ selected.
5. With CDC, choose **Start CDC** and let it catch up.
6. On the Validation step, choose **Re-check**.

With CDC only and no Full Load record in this session, there is no table to reload. Use the
CDC procedure in [How to recover](#how-to-recover).

### How to recover

For an unexplained mismatch, the result shows a **How to recover** card with the steps for
your migration. Two findings have their own steps, because a reload alone does not fix them:

- **A table that could not be compared:** fix the cause, then choose **Re-check**.
- **Orphan rows:** see [Fix orphan rows](#fix-orphan-rows).

**Full load only**

- **Rows are missing:** the card is *Re-run Full Load to backfill the gap*. Run Full Load
  again, then choose **Re-run validation**.
- **Values differ:** the card is *Reload with Drop & reload — a backfill cannot repair a
  changed row*. [Reload the table](#reload-one-table), together with any table that has
  missing rows.

**Full load + CDC, or CDC only**

The card reloads every selected table from a new start point. Before you do that:

- **Rule out lag.** A difference can be a change that CDC has not applied yet. Let CDC catch
  up and choose **Re-check**. If the source changed while CDC was not running, start CDC first.
- **Count the tables.** If only a few tables differ, [reload those tables](#reload-one-table)
  instead.

If the difference stays on many tables, follow the steps on the card:

1. If CDC is running, choose **Stop CDC**.
2. Choose **Delete CDC infrastructure**, then deploy it again.
3. With CDC only, set the migration type to **Full load + CDC**.
4. Choose **Re-run Full Load** (**Re-run all tables** when some failed) with **Drop &
   reload**. An append would keep rows that are older than the new start point.
5. Choose **Start CDC**. It starts from the new Full Load's start point.
6. Choose **Re-run validation**.

If the CDC stack has never streamed, the card leaves out steps 1 and 2. A stack whose Start
CloudFormation rolled back counts as streamed. After an app restart, the card shows all steps
until the Data Migration step has read the CDC state.

> [!IMPORTANT]
> Do not skip step 2 on a stack that has streamed. Resuming it after a Full Load with a new
> start point is **not** gapless, and the tool refuses that load
> ([§3.5](03-full-load.md#a-new-start-point-needs-new-cdc-topics)).

## 5.5 CDC dead letters and cut over

A *dead letter* is a change that Aurora DSQL rejected and CDC set aside. CDC **never
retries** it. The row stays missing or stale until a later update writes the full row again. A
lost `DELETE` leaves an extra row. A row count cannot see a missed `UPDATE`.

This section applies to **Full load + CDC** and **CDC only**. It also applies to **Full load
only** if CDC ran earlier in the same session.

### When Cut over opens

Cut over opens when both of these are true:

- **Every dead-lettered table has matched by CHECKSUM.** The comparison must have started
  more than a minute after the table's latest dead letter.
- **The tool has read the whole CDC dead-letter log** in CloudWatch Logs since your latest
  validation. The log must reach back to the Full Load watermark, or to the CDC start with
  CDC only.

You normally do nothing for either one. Validation compares dead-lettered tables by CHECKSUM
automatically. The tool reads the log by itself while the Validation or Cut over step is open,
at most once a minute.

If a dead letter arrives after your validation, the verdict is *Tables match — cut over waits
for a CHECKSUM re-check of N table(s)*. Choose **Re-check N table(s) with CHECKSUM**.

A change that waits on a unique index is not a dead letter yet
([§4.4](04-cdc-and-dsql-constraints.md#44-how-the-sink-handles-dsqls-constraints-in-the-data-path)).
This is why the final validation waits at least 5 minutes after the last source write.

The count of dead letters per table survives an app restart. The list of records on the Data
Migration step does not.

### When Cut over cannot confirm the log

Cut over shows one of these notices instead of the runbook:

| Notice | Cause | What to do |
|---|---|---|
| **Can't read the CDC dead-letter queue** | The app's AWS identity usually lacks `logs:FilterLogEvents`. The deployed task role covers only stacks named `dsql-cdc-*` or `mysql-dsql-cdc-*`. | Add the permission to the task role or your local AWS profile. Choose **Check again**. |
| The same, with *The log group … does not exist* | The log was deleted with the CDC infrastructure. | Validate every table with **Row count + checksum**, then choose **Continue without this check**. |
| **The CDC dead-letter queue was only partly read** | The log is too large for one read. | Choose **Check again** until the read reaches the end. If it never does, use **Continue without this check**. |
| **Part of the CDC dead-letter history can't be confirmed** | CDC was already running when you attached it, or an earlier version saved the session. | Validate every table with **Row count + checksum** and **Fast sweep** off. The notice then clears by itself. |

### Continue without this check

**Continue without this check** opens Cut over without the missing proof. The activity log
records your decision. The same button serves the checks in 5.6 and 5.7.

- It covers a table that is not in the report or is in a gap you accepted, and a dead-letter
  log that the tool cannot confirm.
- It appears only when no table is left to fix or re-check. It never overrides a mismatch.
- Cut over closes again after a new dead letter, a new drop below FULL or a new schema
  change. A new validation run also closes it.
- While the dead-letter log cannot be read, the tool cannot see a newer dead letter. Check
  the stream another way before you switch the application.

If a dead-lettered table fails with an error on every re-check, turn it off under **Objects
to validate** and run Validation again. The button then appears. If only its orphan check
failed, fix that instead ([§5.3](#53-the-orphan-check)).

Cut over also warns about columns of dead-lettered tables that the checksum
[leaves out](#columns-the-checksum-leaves-out). The warning does not block you.

### Repair a dead-lettered table that differs

**Full load + CDC, or Full load only:** if the source schema changed, run Step 1 (Evaluation)
again first. Then [reload the table](#reload-one-table).

**CDC only:**

- **Rejected rows:** correct them on Aurora DSQL by hand, then choose **Re-check**. The
  dead-letter queue card lists each record's primary key and Kafka offset, but shows the
  key's value only when that is an integer or a UUID. For a table whose key values the card
  withholds, use **Start over**.
- **A source `TRUNCATE`:** its dead letter names no row. Choose **Stop CDC**, delete the rows
  that the source no longer has (at most 3,000 rows per transaction), and choose
  **Start CDC**. Then choose **Re-check**
  ([§4.2](04-cdc-and-dsql-constraints.md#42-cdc-replicates-data-not-schema--important)).

## 5.6 Re-keyed PostgreSQL tables and cut over

This section applies only to a PostgreSQL source with CDC, and only to **re-keyed** tables. A
re-keyed table has a composite key on Aurora DSQL that adds a column outside the source
primary key.

Such a table and all its partitions need `REPLICA IDENTITY` **FULL** on the source. Below
FULL, a `DELETE` can leave its row on Aurora DSQL with no error and no dead letter. This can
happen after `ALTER TABLE … REPLICA IDENTITY DEFAULT` or `USING INDEX`, or when you add a
partition.

While CDC runs, the tool re-checks this setting and records each drop. The record survives an
app restart, and only **Start over** clears it. Validation compares a recorded table by
CHECKSUM automatically.

| State | What to do |
|---|---|
| A table is below FULL. Cut over is held, and no checksum releases it. | Set the table and its partitions to FULL ([§4.6](04-cdc-and-dsql-constraints.md#re-keyed-postgresql-tables-the-replica-identity-re-check)). |
| It is FULL again. Cut over waits for a CHECKSUM match. | Wait more than a minute, then choose **Re-check N table(s) with CHECKSUM**. |
| The table is not in the report. | Include it and run Validation again, or [continue without this check](#continue-without-this-check). |
| The table is in a gap you accepted. | Correct its source rows and reload it with **Drop & reload**, or [continue without this check](#continue-without-this-check). |

Before it opens, Cut over reads the setting once more. If it cannot read the source and no
table is recorded below FULL, it opens with a warning. Reconnect the source on the
**Connect** step, or choose **Check again** after a failed read. Otherwise confirm FULL on
the source yourself.

**If the table differs after the fix:** with Full load + CDC,
[reload it](#reload-one-table). With CDC only, delete the extra rows on Aurora DSQL by hand,
then choose **Re-check**.

## 5.7 Source schema changes and cut over

This section applies to **Full load + CDC** and **CDC only**, with either source engine. It
also applies to **Full load only** if CDC ran earlier in the same session.

Some source DDL changes what CDC writes without a dead letter. Examples are a dropped
nullable column, a widened type and a renamed table
([§4.2](04-cdc-and-dsql-constraints.md#changes-that-dead-letter-nothing-the-source-schema-re-check)).
While CDC runs, the tool compares the source tables with the Step 1 (Evaluation) inventory
and records each difference
([§4.6](04-cdc-and-dsql-constraints.md#the-source-schema-re-check)). The record survives an
app restart, and only **Start over** clears it.

### Release a held cut over

While a definition differs, the verdict is *Tables match — cut over is held: the source
schema changed on N table(s)*. No checksum releases it, because the comparison uses the old
definition and can match falsely. For example, a `TINYINT(1)` widened to `INT` still compares
as true or false.

After an added or dropped column, or a missing table, the result of the table may instead be **Could not be compared**.

**To release Cut over**

1. Make the source and the Step 1 inventory agree again, in one of these ways:
   - Undo the change on the source.
   - Run Step 1 (Evaluation) again. For an added or renamed column, first change it on Aurora
     DSQL with **Fix target schema…**.
2. Choose **Check again**, or wait for the tool to read the source again.
3. Wait more than a minute, then choose **Re-check N table(s) with CHECKSUM** on the
   Validation step.

Step 3 is also needed when a new Step 1 run changes a captured table's definition, because
values that CDC wrote before may differ. Before it opens, Cut over reads the source
definitions once more.

### Tables and sources that cannot be checked

- **A table that is not in the report**, was dropped or renamed at the source, or is in a gap
  you accepted: [continue without this check](#continue-without-this-check).
- **A source that cannot be read**, or a missing Step 1 inventory, with no recorded change:
  Cut over opens with a warning. Reconnect the source on the **Connect** step, or choose
  **Check again** after a failed read. Otherwise confirm that no DDL ran on the migrated
  tables while CDC ran.

**If the table differs in the CHECKSUM:** with Full load + CDC,
[reload it](#reload-one-table). With CDC only, correct its rows on Aurora DSQL by hand, then
choose **Re-check**.

---

| ← Previous | Next → |
| :--- | ---: |
| [4. How CDC works, and how DSQL constraints are handled](04-cdc-and-dsql-constraints.md) | [6. Limitations](06-limitations.md) |
