# 10. Conclusion

[User Manual](README.md) › 10. Conclusion

_Language: **English** | [한국어](../ko/10-conclusion.md) | [日本語](../ja/10-conclusion.md)_

Use this chapter to choose a migration type, to see the whole migration on one page, and to follow
the steps on the day you switch your application to Aurora DSQL.

**Topics**

- [10.1 Which path do I need?](#101-which-path-do-i-need)
- [10.2 A recommended end-to-end flow](#102-a-recommended-end-to-end-flow)
- [10.3 The cut-over: switching your application to DSQL](#103-the-cut-over-switching-your-application-to-dsql)
- [10.4 Principles the tool follows (so you can trust the verdicts)](#104-principles-the-tool-follows-so-you-can-trust-the-verdicts)
- [10.5 Where to go next](#105-where-to-go-next)

## 10.1 Which path do I need?

If your application can stop writing for the whole load and validation, use **Full load only**. It is
simpler and cheaper. Use CDC only when writes can stop just briefly. The following table compares the
migration types.

| Migration type | Use it when | Writes stop for | Extra infrastructure |
|---|---|---|---|
| **Full load only** | A maintenance window is acceptable. | The whole load and validation | None |
| **Full load + CDC** | The database is large, or the application can stop only briefly. | The last changes, the final checks and the switch | Amazon MSK and MSK Connect, billed until you delete them |
| **CDC only** | The target is already loaded, and you need to start or resume CDC. | As for Full load + CDC | As for Full load + CDC |

**Choose before the load.** If you might need CDC, choose **Full load + CDC** from the start. You can
start CDC after a Full load only run, but with these costs:

- **PostgreSQL:** on a new CDC stack, CDC first copies every selected table again.
- **MySQL:** CDC starts from the point that the Full Load recorded. That point is not exact unless
  `gtid_mode` is `ON`. If the CDC stack has already streamed, you must delete it and deploy it again.

For the steps, see
[Start CDC after a Full load only run](04-cdc-and-dsql-constraints.md#start-cdc-after-a-full-load-only-run).

## 10.2 A recommended end-to-end flow

1. **Connect.** Enter the source and the Aurora DSQL cluster ([§1.5](01-setup.md#15-connect-to-your-source-and-target)).
2. **Evaluation.** Read the report before you load anything
   ([§2.1](02-evaluation-and-schema-conversion.md#21-evaluation--the-compatibility-assessment)).
   - Resolve every **Unsupported** item (for example, a table without a primary key).
   - Decide every **Review needed** item (for example, a trigger, a spatial column, or a large LOB/JSON column).
   - For CDC from MySQL, look for foreign keys with a cascade. CDC does not see the rows that a
     cascade changes, so it can leave orphan rows on Aurora DSQL.
3. **Schema Conversion.** Review the converted definitions and apply them
   ([§2.2](02-evaluation-and-schema-conversion.md#22-schema-conversion--generate-and-apply-the-dsql-ddl)).
4. **Data Migration.**
   1. Choose the migration type and run the prerequisite checks.
   2. For CDC, deploy the CDC infrastructure now. It usually takes about 5 minutes, but allow 20. The Full Load
      can run at the same time.
   3. Run the **Full Load**, then read the list of quarantined rows. These are rows that Aurora DSQL
      refused ([Chapter 3](03-full-load.md)).
   4. For CDC, choose **Start CDC** and wait until the target catches up
      ([Chapter 4](04-cdc-and-dsql-constraints.md)).
5. **Validation.** Compare the two sides with **Row count + checksum**. Investigate each difference,
   until the verdict is a match or only rows that the load reported are missing
   ([Chapter 5](05-validation.md)).
6. **Cut over.** Follow the steps in the next section.

## 10.3 The cut-over: switching your application to DSQL

The cut over is the moment when your application stops using the source and starts using Aurora DSQL.
The tool shows the steps on the **Cut over** screen, but you switch the application yourself.

The screen shows the steps only when Validation is a match, or when every difference is a row that the
load reported and you accept that gap. For a CDC migration, the checks for
[dead letters](05-validation.md#55-cdc-dead-letters-and-cut-over),
[re-keyed PostgreSQL tables](05-validation.md#56-re-keyed-postgresql-tables-and-cut-over) and
[source schema changes](05-validation.md#57-source-schema-changes-and-cut-over) must also be clear.

This section has the following parts:

- [Before the cut-over day](#before-the-cut-over-day)
- [Full load only (a short maintenance freeze)](#full-load-only-a-short-maintenance-freeze)
- [Full load + CDC (near-zero-downtime)](#full-load--cdc-near-zero-downtime)
- [Prepare Aurora DSQL before you repoint](#prepare-aurora-dsql-before-you-repoint): the details of
  one step in both procedures
- [Rollback anchor](#rollback-anchor)

### Before the cut-over day

- **Decide when you would roll back**, and who decides it. See [Rollback anchor](#rollback-anchor).
- **Turn on point-in-time recovery** for the Aurora DSQL cluster. It is off by default.
- **If you want to return to Aurora or RDS with the new data**, set up dsql-fallback-replicator days
  ahead. See
  [Return with the data written in Aurora DSQL](#return-with-the-data-written-in-aurora-dsql).
- **Rewrite the triggers, functions and procedures** that your application needs, and test them.
- **Test the application against Aurora DSQL**: the IAM-token sign-in, and a retry when a
  transaction fails with `40001`.

### Full load only (a short maintenance freeze)

**To cut over after a Full Load**

1. **Stop writes on the source.** Put the application in maintenance or read-only mode.
2. **Load again if the source changed** after the load. Choose **Re-run Full Load** with
   **Drop & reload**. The default, *Append*, only adds missing rows and applies no update or delete.
   A reload also drops the tables' foreign keys and triggers, so create both again in step 4. The
   dialog lists the triggers with their `CREATE TRIGGER`.
3. **Validate** with **Row count + checksum**. Continue only on a match.
4. **Prepare Aurora DSQL.** Complete the items that the **Cut over** screen lists
   ([details](#prepare-aurora-dsql-before-you-repoint)).
5. **Point the application at the Aurora DSQL endpoint.** Test the most important reads and writes.
6. **End the maintenance mode.** The application now runs on Aurora DSQL. Keep the source read-only.
7. Choose **I've cut over to DSQL**.

### Full load + CDC (near-zero-downtime)

**To cut over with CDC**

1. **Let CDC catch up.** On the Data Migration step, wait until the lag is at or near zero.
2. **Stop writes on the source.** Put the application in maintenance or read-only mode.
3. **Wait for the final drain.** Wait until Stream lag shows `caught up` again, and at least 5 minutes after the
   last source write. CDC can hold a change to a unique index that long, and the lag can take a
   minute or two to show it.
4. **Validate again.** Continue only on a match. The tool compares tables with dead letters by
   checksum automatically.
5. **Prepare Aurora DSQL.** Complete the items that the **Cut over** screen lists
   ([details](#prepare-aurora-dsql-before-you-repoint)). First select *I have frozen source writes,
   both CDC connectors are RUNNING, and CDC has drained to zero lag*, if it is shown. The tool does
   not check this for you.
6. **Point the application at the Aurora DSQL endpoint.** Test the most important reads and writes.
   If you use dsql-fallback-replicator, choose **Stop CDC** and create its clone before this step.
7. Choose **I've cut over to DSQL**.
8. **Delete the CDC infrastructure last**, when you are confident. Choose **Start over** at the top
   right, then **Delete all CDC infrastructure**. This ends replication and stops the MSK, MSK Connect
   and NAT gateway charges. You also need it before a new migration can deploy CDC.

### Prepare Aurora DSQL before you repoint

The **Cut over** screen lists only the items that apply to your migration. Do them after the last load
or the final drain, and before you point the application at Aurora DSQL.

#### Apply foreign keys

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

#### Move the sequences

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

#### Restore the DEFAULTs of excluded columns

If you excluded columns, the tool may have dropped their DEFAULT so that they load as NULL. Choose
**Restore DEFAULTs**, and decide on any column that the screen lists separately. Without the DEFAULT,
new rows store NULL when the application leaves the column out
([§13.9](13-excluding-tables-and-columns.md#restore-the-dropped-defaults)).

#### Create the triggers and routines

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

#### Set the session time zone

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

### Rollback anchor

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

#### Return with the data written in Aurora DSQL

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
3. Validate, and prepare Aurora DSQL as described in the previous sections.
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

## 10.4 Principles the tool follows (so you can trust the verdicts)

- **Source is read-only.** The tool never writes your source's data. CDC needs a few other statements
  there ([§1.1](01-setup.md#11-prerequisites)):
  - On MySQL, a Full load + CDC run issues one `FLUSH BINARY LOGS` when the source does not run
    `gtid_mode=ON`.
  - On PostgreSQL, CDC creates a replication slot and a publication, and drops them when you delete
    the CDC infrastructure. It can add a table to that publication, and set `REPLICA IDENTITY FULL` on
    a table whose CDC key changed.
- **Failures are visible.** A value that Aurora DSQL cannot hold is reported, not changed silently. An
  incomplete load is never shown as a success.
- **You can run it again.** Repeating a load batch or replaying CDC creates no duplicates. **Retry
  unfinished tables** loads only what is left. For a fresh copy, use **Drop & reload**, because
  *Append* only adds the missing rows.
- **A match has evidence.** Validation reports one only when the row counts, checksums and keys that it
  compared support it.
- **Passwords stay in memory.** The tool never writes them to disk, logs, reports or job state. The one
  exception is for CDC: a source password that you typed is stored in AWS Secrets Manager
  ([FAQ Q29](11-customer-faq.md#f-cut-over-rollback--operations)).
- **AI only advises.** Its suggestions are for you to review, and it is never in the path of your
  migration data.

## 10.5 Where to go next

- **Common questions:** [Chapter 11 — Customer FAQ](11-customer-faq.md)
- **Start a migration:** [Chapter 1 — Set up](01-setup.md)
- **Deploy on AWS:** [deployment guide](../../../deploy/DEPLOYMENT.md)
- **Architecture and AWS services:** [top-level README](../../../README.md)
- **The connector that writes CDC changes to Aurora DSQL:**
  [`connectors/dsql-sink/`](../../../connectors/dsql-sink)

---

| ← Previous | Next → |
| :--- | ---: |
| [9. The Query Converter and the AI DBA](09-query-validation.md) | [11. Customer FAQ](11-customer-faq.md) |
