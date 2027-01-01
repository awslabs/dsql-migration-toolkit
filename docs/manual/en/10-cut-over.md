# 10. Cut over

[User Manual](README.md) › 10. Cut over

_Language: **English** | [한국어](../ko/10-cut-over.md) | [日本語](../ja/10-cut-over.md)_

The cut over is the moment when your application stops using the source and starts using Aurora DSQL.
The tool shows the steps on the **Cut over** screen, but you switch the application yourself.

Prepare with [§10.1](#101-before-the-cut-over-day) some days before. On the day, follow one procedure:

- [§10.2](#102-cut-over-after-a-full-load-only-run) if you used **Full load only**.
- [§10.3](#103-cut-over-with-cdc) if CDC is running.

One step in both procedures sends you to [§10.4](#104-prepare-aurora-dsql-before-you-repoint) for its
details.

**Topics**

- [10.1 Before the cut-over day](#101-before-the-cut-over-day)
- [10.2 Cut over after a Full load only run](#102-cut-over-after-a-full-load-only-run)
- [10.3 Cut over with CDC](#103-cut-over-with-cdc)
- [10.4 Prepare Aurora DSQL before you repoint](#104-prepare-aurora-dsql-before-you-repoint)
- [10.5 Roll back](#105-roll-back)

## 10.1 Before the cut-over day

Complete the following preparations before the day that you switch the application:

- **Decide when you would roll back**, and who decides it. See [§10.5](#105-roll-back).
- **Turn on point-in-time recovery** for the Aurora DSQL cluster. It is off by default.
- **If you want to return to Aurora or RDS with the new data**, set up dsql-fallback-replicator days
  ahead. See
  [Return with the data written in Aurora DSQL](#return-with-the-data-written-in-aurora-dsql).
- **Rewrite the triggers, functions and procedures** that your application needs, and test them.
- **Test the application against Aurora DSQL**: the IAM-token sign-in, and a retry when a
  transaction fails with `40001`.

### When the Cut over screen shows the steps

The **Cut over** screen shows the steps only when Validation is a match, or when every missing row is a row that the
load reported and you accept that gap. If you load or recreate a table after Validation, the steps
wait until you **Re-check** it. For a CDC migration, the following checks must also be clear:

- [Dead letters](05-validation.md#55-cdc-dead-letters-and-cut-over)
- [Re-keyed PostgreSQL tables](05-validation.md#56-re-keyed-postgresql-tables-and-cut-over)
- [Source schema changes](05-validation.md#57-source-schema-changes-and-cut-over)

## 10.2 Cut over after a Full load only run

Writes stop from the first step until the application runs on Aurora DSQL.

**To cut over after a Full Load**

1. **Stop writes on the source.** Put the application in maintenance or read-only mode.
2. **Load again if the source changed** after the load. Choose **Re-run Full Load** with
   **Drop & reload**. The default, *Append*, only adds missing rows and applies no update or delete.
   A reload also drops the tables' foreign keys and triggers, so create both again in step 4. The
   dialog lists the triggers with their `CREATE TRIGGER`.
3. **Validate** with **Row count + checksum**. Continue only on a match.
4. **Prepare Aurora DSQL.** Complete the items that the **Cut over** screen lists
   ([§10.4](#104-prepare-aurora-dsql-before-you-repoint)).
5. **If you use dsql-fallback-replicator**, create its clone now
   ([§10.5](#return-with-the-data-written-in-aurora-dsql)).
6. **Point the application at the Aurora DSQL endpoint.** Test the most important reads and writes.
7. **End the maintenance mode.** The application now runs on Aurora DSQL. Keep the source read-only.
8. Choose **I've cut over to DSQL**.

## 10.3 Cut over with CDC

CDC keeps Aurora DSQL up to date while the application still writes to the source. Writes stop only
from step 2 until the application runs on Aurora DSQL.

**To cut over with CDC**

1. **Let CDC catch up.** On the Data Migration step, wait until **Stream lag** is a few
   seconds at most. A table without new writes shows `no change applied` instead. The **CDC status**
   box at the top of the **Cut over** screen shows both connectors, the lag and the last change applied.
2. **Stop writes on the source.** Put the application in maintenance or read-only mode.
3. **Wait for the final drain.** Wait at least 5 minutes after the last source write. CDC can hold a
   change to a unique index that long. Stream lag then shows `caught up` or `no change applied`,
   because CDC reports lag only while it applies changes.
   1. On the Data Migration step, choose **Refresh source/target counts**.
   2. Check that no table is behind. If one is, wait and refresh again.
   3. Check that **Pipeline health** shows both connectors running, and no stall. If it says that the
      sink stalled or had stopped, see [§4.6](04-cdc-and-dsql-constraints.md#pipeline-health-and-change-flow).
4. **Validate again** with **Row count + checksum**. Continue only on a match. Equal row counts do not
   show an update that never arrived. The checksum reads every row on both sides while writes are
   stopped, so allow time for it when tables are very large.
5. **Prepare Aurora DSQL.** First select *I have frozen source writes, both CDC connectors are RUNNING,
   and CDC has drained*, if it is shown. The tool does not check this for you. Then
   complete the items that the **Cut over** screen lists
   ([§10.4](#104-prepare-aurora-dsql-before-you-repoint)).
6. **If you use dsql-fallback-replicator**, choose **Stop CDC**, then create its clone
   ([§10.5](#return-with-the-data-written-in-aurora-dsql)).
7. **Point the application at the Aurora DSQL endpoint.** Test the most important reads and writes.
8. **End the maintenance mode.** The application now runs on Aurora DSQL. Keep the source read-only.
9. Choose **I've cut over to DSQL**.
10. **Delete the CDC infrastructure last**, when you are confident. Choose **Start over** at the
    bottom of the sidebar, then **Delete all CDC infrastructure**. This ends replication and stops the
    MSK, MSK Connect and NAT gateway charges. You also need it before a new migration can deploy CDC.
    CDC stacks of other Aurora DSQL clusters are listed separately and stay unless you select them.

## 10.4 Prepare Aurora DSQL before you repoint

The **Cut over** screen lists only the items that apply to your migration. Do them after the last load
or the final drain, and before you point the application at Aurora DSQL.

### Check the unique indexes

When you open the **Cut over** screen, the tool reads the unique indexes of the migrated tables on
Aurora DSQL. If all of them are valid, the screen shows one line and you have nothing to do.
Otherwise, *Before you repoint: unique indexes* names each index.

| Listed as | Meaning | What to do |
|---|---|---|
| *Still building* | The table accepts duplicate values until the build ends. | Wait until the index is valid. The screen checks again every minute. |
| *Not valid* | The build failed, usually because the loaded rows hold duplicates. The index refuses new duplicates, but queries do not use it, and `INSERT … ON CONFLICT` on its columns fails. | Remove the duplicate rows. Then run the listed statements to drop the index and create it again. |
| *Not on Aurora DSQL* | The table accepts duplicate values. | Run the listed statement. If you dropped the index on purpose, or created it under another name, leave it. |

Then choose **Check again**. This item is a warning. It does not stop **I've cut over to DSQL**.

### Apply foreign keys

Choose **Apply foreign keys**. It takes seconds, and you can run it again. Each key refuses new writes
that break it from then on. Aurora DSQL then checks the loaded rows in the background. If that check
fails, the screen shows how many rows break the key, and a query that lists them. Fix the rows, then
choose **Validate again**
([§2.2](02-evaluation-and-schema-conversion.md#foreign-keys)).

For a CDC migration, also note the following:

- **Apply the keys again after every Start CDC.** CDC needs the keys to be absent, so an earlier
  apply no longer counts. The same is true after **Remove foreign keys**.
- **I've cut over to DSQL waits until the keys are in place.** To continue without them, choose
  **Cut over without enforced foreign keys**.
- **For some keys from a MySQL source, it also waits for the check of the loaded rows**, because CDC
  can leave orphan rows for them. These are keys with an `ON DELETE` or `ON UPDATE` action, and keys
  on a text column with a case-insensitive or PAD SPACE collation. To continue without this check,
  choose **Cut over without this check**.

### Move the sequences

Without this step, the application's first insert can fail with a duplicate key (`23505`).

- **Identity keys:** choose **Sync identity sequences**. It moves each sequence past the migrated
  rows. If a red notice names a table that was not reached, run it again. In a CDC migration, the
  final validation also does this.
- **PostgreSQL sequences that no column owns:** move these yourself. The screen names each one, which
  Evaluation reported as `PG_STANDALONE_SEQUENCE`.

  1. Create the sequence on Aurora DSQL if you have not done so. Evaluation gives the statement.
  2. Run the first statement on the source:

     ```sql
     SELECT last_value, is_called FROM <sequence>;
     ```

  3. Run the second statement on Aurora DSQL, with the two values from the first:

     ```sql
     SELECT setval('<sequence>', <last_value>, <is_called>);
     ```

### Restore the DEFAULTs of excluded columns

If you excluded columns, the tool may have dropped their DEFAULT so that they load as NULL. Choose
**Restore DEFAULTs**, and decide on any column that the screen lists separately. Without the DEFAULT,
new rows store NULL when the application leaves the column out
([§13.9](13-excluding-tables-and-columns.md#restore-the-dropped-defaults)).

### Create the triggers and routines

The tool does not migrate triggers, functions or procedures. The screen lists each one that Evaluation
found, with its advice.

1. Create each function and procedure before anything calls it.
2. Create a trigger only after the data load. For a CDC migration, create it at cut over, after the final
   drain. A trigger that exists while CDC writes repeats work that the copied rows already contain
   ([§4.4](04-cdc-and-dsql-constraints.md#44-how-the-sink-handles-dsqls-constraints-in-the-data-path)).
3. Enable each trigger that you created disabled, or that you disabled for the load or for CDC:

   ```sql
   ALTER TABLE <table> ENABLE TRIGGER <trigger>;
   ```

4. Choose **Check Aurora DSQL**. It only reads the catalog. It shows which triggers and routines
   exist, and which triggers are disabled, with the statement that enables each one.

The check compares names. If you gave a trigger another name, it shows *not found under this name*, and
lists the new name below. A PostgreSQL trigger that is disabled or replica-only on the source can stay
disabled, or you can leave it out.

### Set the session time zone

An Aurora DSQL session uses UTC unless it sets another time zone. If the screen shows this item
and your application relies on the session's time zone, run the statement on every new connection. Test
it before you switch. For example:

```sql
SET TIME ZONE 'Asia/Seoul';
```

If Evaluation could not tell the source's time zone, use the one that your application's sessions use.
In that case, a converted clock default can also need a change. If it reads
`(now() AT TIME ZONE 'UTC')`, set it to your zone on Aurora DSQL. The loaded rows do not change:

```sql
ALTER TABLE <table> ALTER COLUMN <column> SET DEFAULT (now() AT TIME ZONE 'Asia/Seoul');
```

## 10.5 Roll back

Keep the source **read-only, and do not delete it**, until you have accepted Aurora DSQL. How you roll
back depends on whether the application has written to Aurora DSQL.

| When you roll back | What to do |
|---|---|
| Before the application writes to Aurora DSQL | Point the application at the source again. Nothing is lost. |
| After it writes to Aurora DSQL | The new rows are only on Aurora DSQL, because this tool replicates only from the source to Aurora DSQL. Copy them back yourself, or use a replicator that you prepared before the cut over. |

**Protect Aurora DSQL itself.** Turn on point-in-time recovery before you repoint, or back up the
cluster with AWS Backup. Point-in-time recovery is off by default, and you can restore only to a time
after you turned it on. A restore creates a new cluster with a new endpoint. It undoes a bad change on
Aurora DSQL, but it does not take you back to the source.

### Return with the data written in Aurora DSQL

A separate open-source project,
[dsql-fallback-replicator](https://github.com/awslabs/dsql-fallback-replicator), replicates in the
other direction. After the cut over, it copies each change from Aurora DSQL to a clone of your original
Aurora or RDS database. If you roll back, the application moves to that clone, with the data that it
wrote in Aurora DSQL. The original database stays unchanged.

> [!IMPORTANT]
> dsql-fallback-replicator is not an AWS service, and AWS Support does not cover it. Test it in your own
> environment first, including a rollback dry run.

**To use it with this migration**

1. **Days before the cut over**, install it and create its Aurora DSQL change stream. The stream
   captures only what is committed after it is active.
2. On the cut-over day, stop writes on the source. For a CDC migration, also wait for the final drain.
3. Validate, and prepare Aurora DSQL ([§10.4](#104-prepare-aurora-dsql-before-you-repoint)).
4. For a CDC migration, choose **Stop CDC**, and do not start it again.
5. Create the clone with the replicator's script.
6. Point the application at Aurora DSQL, and start the replicator. The order of these two does not
   matter.
7. Wait until the replicator's status is `READY`. A rollback is possible from then on.

> [!WARNING]
> Stop this tool's CDC before you start the replicator. If both run, each one undoes the other's
> changes, and nothing warns you.

It needs an EC2 host, an Amazon Kinesis data stream and the clone, all billed to your account. It does
not replicate schema changes. For the supported versions, see
[FAQ Q28](11-customer-faq.md#f-cut-over-rollback--operations). For the steps, see its
[getting started guide](https://github.com/awslabs/dsql-fallback-replicator/blob/main/docs/getting-started.md).

---

| ← Previous | Next → |
| :--- | ---: |
| [9. The Query Converter and the AI DBA](09-query-validation.md) | [11. Customer FAQ](11-customer-faq.md) |
