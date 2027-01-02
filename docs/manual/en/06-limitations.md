# 6. Limitations

[User Manual](README.md) › 6. Limitations

_Language: **English** | [한국어](../ko/06-limitations.md) | [日本語](../ja/06-limitations.md)_

This page lists the limits to plan around. Evaluation reports the ones that apply to your
schema.

- Before you convert the schema, read
  [6.1](#61-aurora-dsql-feature-limits-your-schema-must-fit-these).
- Before you start a CDC migration, read [6.2](#62-migration-process-limits). It starts
  with a list of the sections that also apply to **Full load only**.
- Before you deploy the tool on AWS, read
  [6.3](#63-deployment-limits-the-aws-hosted-form).

**Topics**

- [Terms used on this page](#terms-used-on-this-page)
- [6.1 Aurora DSQL feature limits (your schema must fit these)](#61-aurora-dsql-feature-limits-your-schema-must-fit-these)
- [6.2 Migration-process limits](#62-migration-process-limits)
- [6.3 Deployment limits (the AWS-hosted form)](#63-deployment-limits-the-aws-hosted-form)

## Terms used on this page

- **Quarantine:** Full Load sets aside a row that Aurora DSQL refuses, and loads the other
  rows.
- **Dead-letter:** CDC sets aside a change that it cannot apply, and continues. The change
  goes to the dead-letter queue (**DLQ**).
- **CDC stack:** the CDC infrastructure that you deploy on the CDC step.
- **Sink:** the part of the CDC stack that writes to Aurora DSQL.
- **CHECKSUM:** the **Row count + checksum** mode of Validation, which compares values, not
  only row counts.
- **`54000`, `23505` and similar:** error codes (SQLSTATE) that Aurora DSQL returns.

## 6.1 Aurora DSQL feature limits (your schema must fit these)

Aurora DSQL does not support, or caps, the items below, except the first: the primary key
is this tool's own requirement.

A name in parentheses, such as `TOO_MANY_COLUMNS`, is the finding that Evaluation reports.
For the full advice on each finding, see
[§2.4](02-evaluation-and-schema-conversion.md#24-findings-reference). For the service
limits, see [Aurora DSQL
quotas](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/CHAP_quotas.html).

### Limits that block the migration

Evaluation classifies these objects as blocking (**Unsupported**). Resolve each one before
you migrate.

**MySQL and PostgreSQL sources**

| Limit | Effect | What to do |
|---|---|---|
| A primary key (`NO_PRIMARY_KEY`). It is this tool's requirement: Aurora DSQL can create a table without one. | The tool cannot migrate the table. Full Load, CDC and Validation all work by key. | Add a primary key on the source. |
| 8 columns in a primary key (`TOO_MANY_KEY_COLUMNS`) | The key is rejected (`54011`), so nothing loads. MySQL allows 16. | Shorten the key on the source. |
| 255 columns per table (`TOO_MANY_COLUMNS`) | The `CREATE TABLE` fails (`54011`). | Split the table on the source. |
| 1,000 tables per database (`TABLE_COUNT_LIMIT`) | The `CREATE` fails (`54000`). | Split the migration across clusters. |
| 1,000 schemas per database (`SCHEMA_COUNT_LIMIT`) | The same. | The same. |
| 5,000 views per database (`VIEW_COUNT_LIMIT`) | The same. | The same. |

The table, schema and view counts include what the target already holds. When a count is
over its limit, the readiness score reads **Blocked**.

**MySQL sources only**

| Limit | Effect | What to do |
|---|---|---|
| No scheduled events (`EVENT_UNSUPPORTED`) | They are not migrated. | Run the schedule outside the database, for example with EventBridge Scheduler and Lambda. |

**PostgreSQL sources only**

| Limit | Effect | What to do |
|---|---|---|
| No user-defined aggregates or window functions, and no functions or procedures in a language other than SQL or PL/pgSQL (`PROC_PLPGSQL`) | They are not migrated. | Use the built-in functions, or compute in the application. Rewrite a C, PL/Perl or PL/Python routine in PL/pgSQL. |
| No row-level security (`PG_ROW_LEVEL_SECURITY`) | After cut over, every role that can reach the table reaches every row. | Enforce each policy in the application. |
| No stand-in for some column types (`PG_UNSUPPORTED_TYPE`) | A composite type, pgvector, and a domain over a type Aurora DSQL lacks have no stand-in. | Choose another target type ([§2.3](02-evaluation-and-schema-conversion.md#23-type-mapping-reference)). |

**The migration user and row-level security.** The tool refuses a migration user that the
policies apply to, so it never makes a partial copy. Use one of these:

- a superuser;
- a role with `BYPASSRLS`;
- the table's owner, unless the table uses `FORCE ROW LEVEL SECURITY`.

### Limits that change behavior after cut over

Evaluation marks these for your review (**Review needed**). The data migrates, but your
application or the target schema may need a change.

**MySQL and PostgreSQL sources**

| Limit | Effect | What to do |
|---|---|---|
| Triggers, stored procedures and functions are not migrated (`TRIGGER_UNSUPPORTED`, `PROC_PLPGSQL`) | Aurora DSQL supports them, but nothing does their work until you re-create them. | Re-create them in SQL or PL/pgSQL, and a `TRUNCATE` trigger as a `DELETE` trigger. See [the rules](#re-create-triggers-and-routines). |
| Source `CHECK` constraints are not carried (`CHECK_CONSTRAINT_DROPPED`) | The rule is not enforced. | Re-add the `CHECK`, or enforce the rule in the application. |
| 8 columns in an index (`TOO_MANY_KEY_COLUMNS`) | A wider index is left out. MySQL allows 16. | Check whether your queries need a narrower index. |
| 24 indexes per table, the primary key included (`TOO_MANY_INDEXES`) | Each secondary index after the 23rd is left out. MySQL allows 64. | Choose which 23 secondary indexes to keep before you apply. |

- **Left-out indexes.** Schema Conversion's note names them. Their queries fall back to a
  scan, and a left-out `UNIQUE` index is not enforced.
- **Enums.** The tool does generate a `CHECK … IN (…)` for an enum column. If the source
  enum gains a value later, CDC dead-letters the rows that use it (`23514`). See
  [§4.2](04-cdc-and-dsql-constraints.md#detecting-and-handling-source-schema-drift).

**MySQL sources only**

| Limit | Effect | What to do |
|---|---|---|
| No spatial types (`SPATIAL_TYPE`) | The values are stored as `bytea`, in WKB format. | Adapt the application ([§2.3](02-evaluation-and-schema-conversion.md#23-type-mapping-reference)). |
| No FULLTEXT or SPATIAL indexes (`UNSUPPORTED_INDEX_TYPE`) | The table and its data migrate without the index. | Move that search outside the database, for example to Amazon OpenSearch Service. |

**PostgreSQL sources only**

| Limit | Effect | What to do |
|---|---|---|
| No `EXCLUDE` constraints (`PG_EXCLUSION_CONSTRAINT`) | The constraint is not created. A row that breaks the rule is accepted. | Enforce the rule in the application: make concurrent writers update one shared row. |
| No `PERIOD` foreign keys (`PG_FK_PERIOD`) | The same. | The same. |
| No `WITHOUT OVERLAPS` keys (`PG_TEMPORAL_KEY`) | The key becomes an ordinary key. It refuses only an exact duplicate, not an overlap. | Enforce the rule in the same way. |
| No deferrable unique keys (`PG_DEFERRABLE_KEY`) | The key is checked at once, so swapping or renumbering key values can fail. | Change the statements that swap values. |
| No table inheritance | A parent and each child migrate as separate tables. | See [Inheritance parents](#inheritance-parents). |
| No arrays, `money`, geometric types or enums (`PG_UNSUPPORTED_TYPE`) | They migrate in a stand-in type. See below. | Adapt the application ([§2.3](02-evaluation-and-schema-conversion.md#23-type-mapping-reference)). |
| Sequences are `bigint` only (`PG_STANDALONE_SEQUENCE`, `NON_KEY_SEQUENCE`) | Some sequences are not created. See below. | Create them yourself. |

- **`WITHOUT OVERLAPS` primary keys.** Before you load a large table with one, add a btree
  index on its key columns on the source.
- **Deferrable primary keys with CDC** (`PG_DEFERRABLE_KEY`). Such a key cannot serve as
  `REPLICA IDENTITY`. A table left at `REPLICA IDENTITY DEFAULT` fails the prerequisite
  check. Re-create the key `NOT DEFERRABLE`, or set the table `REPLICA IDENTITY FULL`.
- **Stand-in types.** An array becomes `jsonb`, and `money` becomes `numeric(23,4)`.
  Geometric types and enums become `text`.
- **Domains.** Create the domain on Aurora DSQL before you apply the table.
- **A sequence that no column owns** (`PG_STANDALONE_SEQUENCE`). Create it on Aurora DSQL
  before cut over. Its `CACHE` must be 1, or 65536 or more.
- **A `serial` or identity column that is not the key** (`NON_KEY_SEQUENCE`). It loses its
  generator. To keep one, declare the column `bigint … AS IDENTITY` in the target DDL
  before you apply. Its type cannot change later. The same `CACHE` rule applies.

#### Re-create triggers and routines

- **MySQL.** Rewrite the trigger or routine in PL/pgSQL. PL/pgSQL on Aurora DSQL has no
  `EXCEPTION` blocks, explicit cursors, `RAISE LOG` or `RAISE DEBUG`.
- **When.** Create a trigger only after the data load. For a CDC migration, create it at
  cut over
  ([§4.4](04-cdc-and-dsql-constraints.md#44-how-the-sink-handles-dsqls-constraints-in-the-data-path)).
- **PostgreSQL `TRUNCATE` triggers.** Aurora DSQL has no `TRUNCATE` and refuses such a
  trigger. Replace it with a statement-level `DELETE` trigger. A `DELETE` trigger fires on
  every `DELETE`, so make it act only on the deletes that empty the table.
- **PostgreSQL triggers that are disabled or replica-only** on the source need no
  replacement.

### Size limits

| Limit | What happens above it |
|---|---|
| 1 MiB per column value (`OVERSIZED_LOB`) | Aurora DSQL refuses the value (`54000`). Full Load quarantines the row, and CDC sends it to the **DLQ**. |
| 2 MiB per row | The same. |
| 10 MiB per write transaction | The tool keeps its own transactions under this limit. Your application must do the same. |
| 1 KiB for the combined columns of each key or index | The `INSERT` or `UPDATE` of that row fails (`54000`, `key size too large`). |

**Large values.** Check sizes before the load. Store large objects outside the database, or
exclude the column at capture
([§13.5](13-excluding-tables-and-columns.md#135-oversized-lob-candidates-and-check-sizes)).

**Long keys.** The 1 KiB limit is checked on the value, not on the DDL. Only rows whose key
is too long fail. Conversion warns when the declared widths could exceed the limit, but it
never blocks. It counts 4 bytes per `utf8mb4` character. Check your longest key values.

> [!WARNING]
> With CDC, exclude a column that can produce a change event over 4 MiB. Such an event
> stops CDC for every table
> ([§4.5](04-cdc-and-dsql-constraints.md#45-the-1-mib-per-value-limit-and-the-dlq)).

**How the 1 MiB limit is measured**

| Type | Measured on | Example |
|---|---|---|
| `json`, `jsonb` | The [compressed size](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-postgresql-compatibility-supported-data-types.html) | A larger document that compresses below 1 MiB is stored. |
| `text` | The compressed size | In a test, a 1.5 MiB JSON-shaped value was stored. A value of 1.05 MiB of random characters was refused. |
| `bytea` | The raw size | A 1.5 MiB image is refused. |

**The error messages** are one of these. The last one names the type, not the column.

- `maximum column size exceeded`
- `maximum row size exceeded`
- `datatype limit greater than 1048576 bytes not supported for <type>`

**Which columns Evaluation flags** (`OVERSIZED_LOB`)

| Source | Reported as a possible loss | Reported as a recommendation |
|---|---|---|
| MySQL | `MEDIUMBLOB`, `LONGBLOB`, `MEDIUMTEXT`, `LONGTEXT`, `JSON` | None |
| PostgreSQL | `bytea`, `json`, `jsonb` | `text`, and `varchar` without a length |

### Features that work differently

| Aurora DSQL | What it means for you |
|---|---|
| Partitions become one table (`PARTITIONED_TABLE`, advice only) | Aurora DSQL distributes the rows itself. With CDC, pause partition maintenance until cut over. |
| No `TRUNCATE` | Use `DELETE`, at most 3,000 rows per transaction. |
| One DDL statement and 3,000 changed rows per transaction | Split larger transactions in your application. |
| Optimistic concurrency | Your application must retry a transaction that fails with `40001`. |
| IAM tokens instead of passwords | Your application must sign in with IAM tokens. |
| Foreign keys are enforced, at a cost | See below. |

For its own work, the tool handles the missing `TRUNCATE`, the transaction limits, the
retries and the IAM tokens.

**The cost of foreign keys**

- Writes to the related tables do extra reads.
- A concurrent conflict fails with `40001`. Retry the transaction.
- Rows that a `CASCADE`, `SET NULL` or `SET DEFAULT` changes count toward the 3,000 rows
  per transaction. Where a parent can have any number of children, prefer `NO ACTION` or
  `RESTRICT`.
- On PostgreSQL 18, a key declared `NOT ENFORCED` (`PG_FK_NOT_ENFORCED`) or with `PERIOD`
  (`PG_FK_PERIOD`) is not created.

See [Foreign keys](#foreign-keys) for when the tool adds them.

### Inheritance parents

This section applies to PostgreSQL tables that use `INHERITS`. Select the parent **and**
every child table, and give each child its own primary key. PostgreSQL does not inherit
one.

Each table is copied with its own rows only. If all the rows live in the children, the
parent loads none. This is common when inheritance is used as partitioning.

The prerequisite check warns about each such parent. What happens next depends on the
migration type:

- **Full load + CDC** is not affected, because CDC starts from the Full Load's snapshot
  point.
- **CDC only** takes a snapshot, so Start CDC is refused (*CDC cannot snapshot a table that
  has inheritance child tables*). Untick the parent and keep
  the children ticked. Each child still migrates as a table of its own.

Any other Start CDC that takes a snapshot is refused too
([§4.3](04-cdc-and-dsql-constraints.md#when-start-cdc-is-blocked-postgresql-source)).

## 6.2 Migration-process limits

Most of these limits apply only to **Full load + CDC** and **CDC only**. For **Full load
only**, read these sections:

- [Region, prerequisites and cost](#region-prerequisites-and-cost)
- [Foreign keys](#foreign-keys)
- [Values Aurora DSQL cannot hold](#values-aurora-dsql-cannot-hold)
- [Zero and invalid MySQL dates](#zero-and-invalid-mysql-dates)
- [PostgreSQL 17 and 18](#postgresql-17-and-18)

### Region, prerequisites and cost

- **Single region.** Source, target and the CDC pipeline must be in the same Region. Create
  the Aurora DSQL cluster in the source's Region. The tool runs in any Region where Aurora
  DSQL is available.
- **CDC is billable while deployed.** You pay for MSK Serverless, MSK Connect, and a NAT
  gateway if one is created. Stop CDC does not end the MSK Serverless charge. Use **Delete
  CDC infrastructure** after cut over. Full Load alone creates no streaming
  infrastructure.
- **CDC needs source settings.** The prerequisite check blocks CDC until they are met. Full
  Load alone needs none of them. [§1.6](01-setup.md#16-prepare-the-source-for-cdc) shows
  how to set them.

| Source | Settings that CDC needs |
|---|---|
| MySQL | A row-format binary log with full row images, replication privileges, and longer binlog retention |
| PostgreSQL | `wal_level=logical`, a replication user, the writer endpoint, and a usable `REPLICA IDENTITY` |

#### PostgreSQL: replication slot and `REPLICA IDENTITY`

**An inactive replication slot keeps WAL on the source** and can fill its disk. Watch the
slot's `wal_status`. Delete the CDC infrastructure when you no longer need it. If you never
deployed it, the slot from your Full Load is still there. Drop it with **Start over**
([§1.6](01-setup.md#watch-the-replication-slot)).

`REPLICA IDENTITY` must be usable on every replicated table, and on every partition of a
partitioned one:

| Setting | Works when |
|---|---|
| `DEFAULT` | The table has a valid primary key that is not `DEFERRABLE`. |
| `USING INDEX` | The unique index is valid. |
| `FULL` | Any table except, on PostgreSQL 18, one with a generated column. |

The prerequisite check and the Full Load refuse a table without a usable identity. They do
so before they change anything on the source, and give the statement to run.

**On PostgreSQL 18,** the identity must not include a generated column. This rules out
`FULL` on a table with a generated column, and a key that contains one. Otherwise the
source itself refuses every `UPDATE` and `DELETE` on the table once it is published.

### Moving CDC to a new start point

CDC streams from a **start point**. It is the position the Full Load recorded
(**Automatic**), or one you choose (**Manual**, MySQL).

Several problems on this page can be solved only by starting CDC from a later point. Start
CDC and Retry CDC alone never help with them, because they read the same changes again.

> [!WARNING]
> With a Manual start point, changes made between where CDC stopped and the
> new point are not replicated. Reload or correct every table that changed in between.

**To move CDC to a new start point**

1. On the CDC step, choose **Stop CDC**.
2. If the CDC stack has streamed, choose **Delete CDC infrastructure** and deploy it
   again. The new stack has empty topics. A stack has streamed if it was ever started,
   even if CloudFormation rolled the Start back.
3. If the definition of a captured table changed, update it as described
   [below](#update-a-changed-table-definition).
4. Set the start point:
   - **Full load + CDC:** choose **Re-run Full Load** with **Drop & reload** for all
     tables. Do not keep the default, *Append*. It keeps old rows as they were, so you
     would lose the updates and deletes made in between.
   - **CDC only, MySQL:** choose **Manual**, **Fetch current position**, then **Use this
     start point**. Correct the rows changed in between on Aurora DSQL.
   - **CDC only, PostgreSQL:** there is nothing to set. The next Start CDC copies every
     selected table again. A row deleted on the source in the meantime stays on Aurora
     DSQL, and Validation reports it as an EXTRA row.
5. Choose **Start CDC**.
6. Run Validation with **Row count + checksum**.

**A reload of single tables does not need this procedure.** **Reload specific tables**
and **Retry unfinished tables** keep the original start point, so you can run them once CDC
is stopped.
[§3.5](03-full-load.md#a-new-start-point-needs-new-cdc-topics) has the details.

#### Update a changed table definition

1. Re-run Step 1 (Evaluation).
2. Update the table in Schema Conversion. If you edited its DDL or key, redo or reset the
   table, because it keeps your edit.
3. If a column was dropped or renamed, drop it on Aurora DSQL first, or apply the table
   with **Replace**.

#### Full load + CDC on MySQL: reload only the changed tables

You can also use **Manual** in step 4 with **Full load + CDC**. Then you reload only the
tables that changed in between, with **Drop & reload**.

A reload switches the start point back to **Automatic**. Choose **Manual** again before
Start CDC. The fetched point is kept.

#### If you skip step 2

The old stack's topics could write older changes over the reloaded tables. The tool
therefore refuses to continue:

- With **Full load + CDC**, the Full Load step refuses the re-run.
- On MySQL, Start CDC refuses a newer start point, whatever the migration type.

The **Full load only** type has no CDC step. Switch to a CDC type before you delete the
stack.

**PostgreSQL.** Start CDC continues from the stack's own replication slot, whatever the
Full Load recorded. There is no gap only while the CDC topics still hold the changes that
were not applied.

If the source connector never streamed, it first copies every selected table again. A row
that the source deleted between the reload and that copy stays on Aurora DSQL. Validation
reports it as an EXTRA row.

### Tables one CDC pipeline can capture

Some table names, and too many tables, stop CDC. Deploy CDC infrastructure and Start CDC
refuse such a capture before they create anything. Retry CDC refuses it too for the name
rules. With **Full load + CDC**, the Full Load step warns about a topic name or the table
count, but the load still runs.

#### Table names

CDC turns the database, schema and table name into a Kafka topic name. These names
can use ASCII letters, digits, `_` and `-`. A `.` inside the table name alone also
works, on CDC infrastructure deployed by version 0.1.589 or later. Examples are MySQL
`shop`.`orders.v2` and PostgreSQL `app."orders.v2"`.

| CDC cannot capture | What you see | What to do |
|---|---|---|
| A name with any other character, such as a space | *Table names CDC cannot stream*, and `CDC_TOPIC_NAME` in Evaluation (advice only) | Leave the table out of CDC, or rename it on the source before you migrate. |
| Two tables whose names differ only in a `.` against a `_` | The same | Capture one of them. |
| A table in a database or schema whose own name holds a `.` | **Unsupported** (`DOTTED_SCHEMA_NAME`). No step of the tool supports it. | Rename the database or schema, or leave its tables and views out of the migration ([§2.4](02-evaluation-and-schema-conversion.md#24-findings-reference)). |
| A MySQL table with a database, table or captured column name over 63 bytes | *Names over 63 bytes CDC cannot stream*, and `IDENTIFIER_LENGTH` in Evaluation | Shorten the name on the source, exclude the column, or migrate the table with Full load only. |
| A PostgreSQL database whose name contains `?`, `%`, `$`, `+`, `/` or `\` | *CDC cannot read a PostgreSQL database whose name contains one of these characters* | Rename the database on the source, or migrate it with Full load only. |

- **A character that does not show** is written as its code point (`<U+0020>`, `<U+200B>`).
- **A `.` against a `_`.** Two such pairs are `shop.orders.v2` and `shop.orders_v2`, or
  `app.v2_users` and `app_v2.users`.
- **A dotted database or schema** can also block a table elsewhere that has the same full
  name. For example, `orders.v2` in `shop` and `v2` in `shop.orders` are both
  `shop.orders.v2`.
- **Names over 63 bytes.** Aurora DSQL cuts such a name, so CDC could store a changed value
  unnoticed. An excluded or STORED generated column does not count.

#### Number of tables

One CDC stack captures about 80 to 160 tables with typical names. Full load only has no
such limit. With more tables, you see one of these messages:

- *Too many tables for one CDC pipeline*
- *Possibly too many tables for one CDC pipeline*, while only the worst case is over

Capture fewer tables, or use Full load only. Shorter names leave room for more tables:

| Average length of `database.table` or `schema.table` | 15 bytes | 20 bytes | 30 bytes | 40 bytes |
|---|---|---|---|---|
| Tables, about | 155 | 130 | 100 | 80 |

For another length L, the number is about 4,097 ÷ (L + 11). The table list is one
CloudFormation parameter, and CloudFormation limits its value to 4,096 bytes.

#### Migrate a table that CDC leaves out

1. Take the table out of CDC:
   - With **Full load + CDC**, load it, then untick it before CDC starts. It stays on
     Aurora DSQL as loaded, and CDC and Validation skip it
     ([§13.7](13-excluding-tables-and-columns.md#changing-the-table-set-after-a-full-load-full-load--cdc)).
   - With **CDC only**, deselect it before you deploy the CDC infrastructure.
2. Once writes to it stop, copy it in a separate **Full load only** migration.

#### A topic left by an earlier Start CDC

A topic from an earlier run on the same cluster can collide with a new one. This can happen
after Start over with another table set. Start CDC then fails while it creates the
connectors, and CloudFormation rolls the update back.

The error or the activity log names the topic. On CDC infrastructure deployed before
version 0.1.589, the activity log may not. To fix it, delete the CDC infrastructure and
deploy it again.

#### A MySQL table read in parts

This applies only if you set *Reader shards per large table* to 2 or more in a
**Full load + CDC** run. Each part of the table then has its own snapshot. Until CDC
replays the table, a row can be there twice or not at all. Row counts can still be equal, so only
CHECKSUM shows it.

The tool therefore refuses these actions for such a table:

| Refused action | Until |
|---|---|
| Untick the table | You reload it with one reader (**Drop & reload**). |
| Switch to **Full load only**, or use a later CDC start point | You reload it with one reader, or a CHECKSUM validation matches it. |

[§3.8](03-full-load.md#a-table-read-in-parts-needs-cdcs-replay-mysql) has the full rules.

### Primary-key changes and unique values

This section matters for a table with a unique index besides its primary key. CDC can apply
two related changes in either order, and the second row then meets a value that the first
row still holds. Aurora DSQL rejects that change (`23505`).

Two source changes can cause it:

- **An `UPDATE` of a primary key.** CDC replicates it as a delete of the old key and an
  insert of the new one.
- **A unique value that passes from one row to another.** For example, one user gives up an
  email address and another user takes it.

The order can change only when the table's topic has more than one partition. That is the
case with fewer than 8 captured tables, or for a large table.

**CDC waits first.** It holds the rejected change, and every later change on its partition,
for up to **5 minutes** until the other row's change has applied. Other partitions keep
flowing. The table's Stream lag shows the wait.

On a table that is not [re-keyed](#re-keyed-postgresql-tables), CDC skips the held change
if a later change of the same row replaces it entirely.

**CDC still dead-letters the change** (*a unique constraint rejected the row*, with the
index name) in these cases:

- The change that frees the value is more than 5 minutes behind.
- The target already holds the value from outside the stream.
- Two changes wait on each other. Examples are a value passed along several rows, or a
  PostgreSQL transaction that swaps values under a `DEFERRABLE` unique constraint.
- An older change is replayed after a restart. It meets values that its own later change
  already wrote.
- On a re-keyed (Composite key) table, the row's own later change already resolved the
  conflict. The target ends up right.
- The source dropped or relaxed the `UNIQUE` index. Drop it on Aurora DSQL too. With
  **Full load + CDC**, re-run Step 1 before you reload.

**To repair a dead-lettered table**

1. Choose **Stop CDC**.
2. Reload the table on the Full Load step with **Drop & reload**. With **CDC only**,
   correct the rows on Aurora DSQL by hand.
3. Choose **Start CDC**.
4. Validate the table with CHECKSUM. Cut over waits until it matches. The CDC step then
   shows it as *Verified by CHECKSUM*.

#### Re-keyed PostgreSQL tables

A table is **re-keyed** in one of two cases:

- You choose **Composite key** in Schema Conversion.
- You edit the target key and add a column that is not in the source primary key.

On a PostgreSQL source, a re-keyed table needs **`REPLICA IDENTITY FULL` for the whole CDC
run**. Set it on the table and on every partition. A partition created later starts at
`DEFAULT`, so set it there too.

> [!WARNING]
> Below FULL, a `DELETE` can leave its row on Aurora DSQL with no error and
> no dead letter. An `UPDATE` that changes the added key column is dead-lettered and
> leaves the old row.

**How the tool checks it**

- The prerequisites block Start CDC below FULL.
- While CDC runs, the tool reads the setting again, at most every 2 minutes. It does this
  only while the Data Migration, Validation or Cut over step is open.
- If the setting dropped, the tool shows a red notice and holds Cut over
  ([§5.6](05-validation.md#56-re-keyed-postgresql-tables-and-cut-over)).
- The tool does not see a drop that is reversed between two reads.
- After an app restart, it reads again only once you reconnect the source on the Connect
  step.

**PostgreSQL 18.** A re-keyed table with a generated column cannot use FULL, so the tool
refuses it before any write. Set it back to **Keep source PK** in Schema Conversion, then
reload it. With CDC only, migrate it again with **Start over**.

### Source schema changes while CDC runs

**CDC replicates data, not DDL.** Make the matching change on Aurora DSQL yourself:

| Source change | What to do on Aurora DSQL |
|---|---|
| A column added or renamed | Use **Fix target schema…** on the CDC step. |
| A column that now allows NULL | Run `ALTER TABLE … ALTER COLUMN … DROP NOT NULL`. |
| A type or key change | Recreate the table with CDC stopped (**Replace**, then **Drop & reload**). For CDC only, see [§4.2](04-cdc-and-dsql-constraints.md#detecting-and-handling-source-schema-drift). |
| `TRUNCATE` of a table | Remove the extra rows with **Drop & reload**, or by hand with CDC only. Then validate with CHECKSUM. CDC dead-letters the `TRUNCATE`, and Cut over is held. |
| Partition maintenance | Pause it until cut over. See below. |

You cannot apply a table in Schema Conversion, **Replace** included, while CDC streams.

**Partition maintenance is not reported.** Only Validation shows the extra or missing rows.
It means these statements:

- **MySQL:** `TRUNCATE PARTITION` or `DROP PARTITION`.
- **PostgreSQL:** dropping, detaching or truncating a partition, or attaching one that
  holds rows.

#### Changes that the tool detects for you

Some changes dead-letter nothing, such as a dropped nullable column or a renamed table. The
tool finds them by reading the captured tables' definitions again. It does this at most
every 5 minutes, while the CDC monitor, Validation or Cut over is open. It holds Cut over
on a difference ([§5.7](05-validation.md#57-source-schema-changes-and-cut-over)).

It does not see:

- a change undone between two reads;
- a change made while none of those pages is open, until the next read;
- a MySQL `DROP TABLE` and `CREATE TABLE` with the same shape;
- a value added to a PostgreSQL enum;
- defaults, comments, collations, indexes and generated-column expressions;
- a column reorder or a character-set conversion;
- a change that is already in the Step 1 inventory when the tool first checks the table;
- anything after an app restart, until you reconnect the source on the Connect step.

So validate a table with CHECKSUM after any DDL on it.

#### PostgreSQL: DDL while CDC is stopped

Make the same change on Aurora DSQL, and validate the table with CHECKSUM before Cut over.

The PostgreSQL change stream (`pgoutput`) carries no DDL. When CDC continues, it can apply
the waiting changes with the table's current key and NULL rule. This includes changes made
before the DDL. The tool cannot tell you that this happened.

#### MySQL: DDL between the start point and Start CDC

Avoid DDL on the captured tables between the start point and the first Start CDC. CDC would
read the old rows with the tables' current definitions, and match values to columns by
position:

| Change since the start point | Effect if CDC started |
|---|---|
| A column added, dropped or renamed | The connector stops on every Start. |
| A type change, a reorder, a dropped column replaced by another, or a character-set conversion | CDC writes shifted or NULL values **with no error**. |

This applies to these Starts:

- the first Start from the Full Load watermark or a Manual point;
- the first Start after you delete and redeploy the CDC infrastructure.

So Start CDC compares each captured table with the definition recorded at the start point:

| Result | When |
|---|---|
| **Refused** | A table changed (*Captured tables changed since the CDC start point*). Widening an integer type or appending an `ENUM` value counts too. |
| **Refused** | The tool cannot read the source. Re-test the source on the Connect step. |
| **Allowed** | Only a `CHAR`, `VARCHAR` or `VARBINARY` length changed, or a `DECIMAL` precision at the same scale. The Aurora DSQL column may still need widening. |
| **Warning only** | The start point has no recorded definitions, for example a position you typed. |

To continue after a refusal, [move CDC to a new start
point](#moving-cdc-to-a-new-start-point).

The comparison does not see:

- a column rename on a table CDC does not capture;
- a change made while the connectors start. An automatic connector restart carries the same
  risk until Stop CDC.

#### MySQL: DDL while CDC is stopped

**A restart after Stop CDC is different.** It continues from its recorded position and
applies the DDL made while CDC was stopped, in order. Follow up that DDL as in the [first
table of this section](#source-schema-changes-while-cdc-runs). If the recorded schema
history is missing, the Start fails and says so.

**To rebuild a missing schema history**

1. Choose **Stop CDC**, or **Clean up leftover connector** if a connector is still listed.
2. Choose **Start CDC**. This Start makes the comparison above, against the original start
   point.

### MySQL `gtid_mode`

**Decide `gtid_mode` before the Full Load and keep it until cut over.** It decides how CDC
finds its start point:

| `gtid_mode` | CDC starts from |
|---|---|
| `ON` | The GTID set recorded with the start point. It ignores the binlog position. |
| Any other value | The binlog `file:position`. |

A start point recorded in one way cannot always be used in the other. MySQL would stop the
connector, or skip changes with no error.

> [!WARNING]
> Do not change `gtid_mode` while CDC streams. The change takes effect at the
> next automatic connector restart and can skip changes with no error. The tool cannot
> prevent it. Stop CDC first.

#### When Start CDC refuses the start point

On a source with `gtid_mode=ON`, Start CDC refuses a start point it cannot use (*Start CDC
blocked: …*):

| Start point | What to do |
|---|---|
| It has no GTID set, for example a position you typed. | Choose **Fetch current position**, which records the position and the GTID set together. Or enter the GTID set the source had executed at exactly that position. |
| It was recorded, or the stack last ran, while `gtid_mode` was not `ON`. | Set `gtid_mode` back to `ON_PERMISSIVE` until cut over, and start CDC again. Or [move CDC to a new start point](#moving-cdc-to-a-new-start-point). |
| It has a GTID set the source has not executed. | [Move CDC to a new start point](#moving-cdc-to-a-new-start-point). |
| It has a GTID set whose later binary logs are purged. | Raise the binlog retention, then [move CDC to a new start point](#moving-cdc-to-a-new-start-point). |
| The tool cannot check `gtid_mode` or the GTID set. The source is not connected, or a read failed. | Re-test the source on the Connect step, then Start CDC again. |

- **No GTID set.** MySQL would send its whole retained binary log again.
- **Recorded while `gtid_mode` was not `ON`.** A restart after Stop CDC is refused too.

#### Use or edit a start point

- **A new stack starts exactly at the start point you hold.** If `gtid_mode`
  was `ON` when that point was recorded and has stayed `ON`, you can use it again.
  Otherwise take a new one.
- **If you edit the position** after **Fetch current position**, the GTID set is cleared.
- **If you edit the GTID set,** the recorded table definitions are cleared. Start CDC can
  then only warn about changed tables.
- **Format.** Enter a GTID set as `<server UUID>:<interval>`, separated by commas. Start
  CDC refuses quotes or a pasted `SET` statement, whatever the `gtid_mode`. For example:

  ```
  3E11FA47-71CA-11E1-9E33-C80AA9429562:1-100
  ```

### A MySQL DDL statement CDC cannot parse

If CDC meets a DDL statement that its connector (Debezium) cannot parse, it stops just
before that statement. **Retry CDC**, and **Start CDC** after a stop, stop there again. The
CDC step names the cause. It shows the start of the statement, with quoted values hidden.

The statement can come from any database on the server. CDC reads every DDL statement made
after the start point, including stored routines, triggers, views and account statements.

**To continue,** [move CDC to a new start point](#moving-cdc-to-a-new-start-point) after the
statement. Do not use the *binlog reader near position* from the connector log: the
failing statement begins there. You cannot skip the statement, because later rows could go
to the wrong columns with no error.

In two cases a new start point is not enough:

- **A table's own definition uses the unsupported syntax.** CDC reads the definition again
  at each such Start. Change the definition on the source, then choose **Stop CDC** and
  **Start CDC**. Or migrate that server with Full load only.
- **The statement runs again,** from a scheduled job or a schema-migration tool. CDC stops
  each time, so stop that job until cut over.

PostgreSQL sources are not affected.

### Foreign keys

The tool adds foreign keys after the load, or at cut over for a CDC migration. It adds them
as `NOT VALID`, and Aurora DSQL then validates the loaded rows ([Chapter
2](02-evaluation-and-schema-conversion.md#foreign-keys)). To enforce integrity in the
application instead, turn off **Preserve foreign keys** in Schema Conversion.

**PostgreSQL.** A key keeps `MATCH FULL`, `DEFERRABLE` and `INITIALLY DEFERRED`. A key
declared `NOT ENFORCED` (PostgreSQL 18) or `FOREIGN KEY … PERIOD` is not created.

#### A key that Aurora DSQL could not validate

The key **stays `NOT VALID`**. It is still enforced for every new write: a missing parent,
or deleting a parent still in use, is refused (`23503`). Rows already there are not
checked. You can still delete them, or change their other columns.

To fix it, correct the rows, at most 3,000 per transaction, then choose **Validate again**.
For a MySQL source you can also cut over without that check.

#### MySQL cascading actions with CDC

**MySQL's cascading actions don't replicate over CDC** (`FK_CASCADE_CDC_GAP`, **Review
needed**). MySQL applies `CASCADE`, `SET NULL` and `SET DEFAULT` inside its engine and
writes none of it to the binlog.

For example, you delete an order, and MySQL deletes its order lines through `ON DELETE
CASCADE`. CDC deletes only the order on Aurora DSQL, and the order lines stay.

- **What you see.** The key's validation fails on the child rows at cut over. Validation's
  orphan check reports them too. **I've cut over to DSQL** waits until the key validates, or until
  you choose to cut over without that check.
- **What to do.** Replace the action with explicit child-row statements in the application.
  Stop source writes before the final comparison.

### Values Aurora DSQL cannot hold

**A value its target column cannot hold exactly is refused, never converted.** Full Load
stops the table. CDC dead-letters the row and shows a banner. This covers:

- a number other than 0 or 1 for a `boolean` column, such as a MySQL `TINYINT(1)` that
  holds `2`;
- more decimal places than a `numeric(p,s)` column keeps;
- a fraction for an integer column.

It usually happens when a source type was widened after Step 1, or you chose a narrower
type in Schema Conversion.

**A PostgreSQL `interval` column that you changed to `time`** holds only 00:00:00 to 24:00:00. Full Load
quarantines the row of any other interval, such as `1 day` or `-1 hour`, and CDC dead-letters it.

**To fix it,** give the column a type that holds the values, apply it with **Replace** and
reload the table. Or correct the source data.

> [!NOTE]
> Three cases are changed without an error:
>
> - A `FLOAT` or `DOUBLE` value in a `numeric` column that keeps fewer decimal places.
> - A PostgreSQL `numeric` declared without precision. It is stored as `numeric(18,6)` unless you
>   change its type.
> - A value in a column whose type you changed to one that keeps less, such as a date and time in a
>   `date` column, or a number in a `real` column. For a key column, see [Primary keys whose new type
>   keeps less](#primary-keys-whose-new-type-keeps-less).

### Columns that CDC writes differently from Full Load

For the following columns, a row that arrives through CDC can hold another value than a row that Full
Load copied. Most such changes are not dead-lettered. CDC infrastructure deployed by an earlier version
has [more such columns](#what-older-versions-do-differently).

**PostgreSQL columns whose type you changed.** The CDC prerequisite check *Every column's type can be
carried by CDC* names these columns. If one is part of the primary key, the check holds the table.

| Source column | Type on Aurora DSQL | What to choose instead |
|---|---|---|
| `time with time zone` | `text`, `varchar`, `char` or `time` | `time with time zone` |
| `money`, when the source does not print it like `$1,234.50` | `text`, `varchar` or `char` | `numeric(23,4)`, or [another setting on the source](#money-values) |

**PostgreSQL `time with time zone` values.** CDC writes them in UTC: `12:00:00+09` becomes `03:00:00+00`.
Validation reads the two as equal in a `time with time zone` column.

**PostgreSQL `interval[]` columns held as `text`.** CDC writes the values in the source's `IntervalStyle`.
Full Load always uses the style `postgres`, so set this style on the source.

**PostgreSQL `NaN` and `Infinity`.** Replace these values on the source before you migrate:

- **In a `real` or `double precision` column,** CDC writes 0 instead. Nothing is dead-lettered, but CHECKSUM
  reports the row.
- **In a `numeric` column,** CDC writes NULL instead. If the column is `NOT NULL`, the source connector
  stops, and **CDC stops for every table**. A `numeric` column without a precision that you changed to
  `text` keeps the values.

**Very many PostgreSQL columns held as `text`.** Start CDC passes the names of some columns that Aurora DSQL
holds as `text`: `bit varying`, arrays, `money`, `numeric` without a precision, and domains over `hstore`.
The list has room for 4,096 bytes. If it is full, Start CDC leaves columns out and names them in the
activity log (*columns sent as text*):

- **`bit varying` without a length, `bytea[]`, `timetz[]`, `numeric[]`, and `NOT NULL` arrays such as
  `interval[]`:** CDC dead-letters every insert and update that has a value there. A `NOT NULL` `bit(n)[]`
  column stops CDC for every table. Delete the CDC infrastructure, [exclude the
  columns](13-excluding-tables-and-columns.md), then deploy it again and start CDC.
- **The other columns:** CDC writes the value in another form, or NULL, and CHECKSUM reports it.

**MySQL `ENUM` and `SET` labels with a backslash.** While CDC runs, do not change such a
column with `ALTER TABLE` in a session that uses `NO_BACKSLASH_ESCAPES`. CDC would store its labels
changed, or dead-letter the rows.

### Primary keys whose new type keeps less

Two source rows become one row on Aurora DSQL when their keys are the same in the type there. This can
happen when you change a primary key column in Schema Conversion to a type that keeps less of the value.
**To avoid it, keep the converted type.**

| Source column | A type that keeps less |
|---|---|
| A date and time, such as `DATETIME` or `timestamptz` | `date`, or fewer digits of a second, such as `timestamp(0)` |
| A time | Fewer digits of a second, such as `time(0)` |
| An integer, `DECIMAL`, `numeric`, `DOUBLE` or `double precision` | `real` |
| `FLOAT`, `real`, `DOUBLE` or `double precision` | `numeric(p,s)` |

The CDC prerequisite check *The primary key keeps its whole value on Aurora DSQL* names these columns.

- **Full Load** stops a table that has two such rows.
- **CDC** keeps the row that was written last. Nothing is dead-lettered.
- **The Kafka topic** of the table must have one partition. **Deploy CDC infrastructure** creates it that
  way. If you change the type after that, [Start CDC can refuse to
  start](04-cdc-and-dsql-constraints.md#other-start-cdc-messages).
- **An `UPDATE` that moves many rows onto each other's keys,** such as one that adds a day to a key held as
  `date`, can lose rows when these tables have more than a million keys. The limit is for all such tables of
  one sink task together. Run Validation with CHECKSUM after such an `UPDATE`.

**A deleted row can stay on Aurora DSQL** with the following keys. Compare the row counts in Validation
before you cut over: Aurora DSQL has more rows than the source when a deleted row stayed.

- A PostgreSQL `numeric` key without a precision, when the value has more than 6 decimals. Give the column
  a `numeric(p,s)` type with enough decimals.
- A text key that you changed to a type that keeps less, such as `timestamp(0)`.

### Zero and invalid MySQL dates

MySQL can store dates that Aurora DSQL has no value for. Evaluation lists the date columns
under `ZERO_DATES`, with a query that counts the affected rows. Full Load and CDC write
these values instead:

| Source value | Column | Written as |
|---|---|---|
| `0000-00-00`, or a zero year, month or day (`2024-00-15`) | `DATE` or `DATETIME` that allows NULL | NULL |
| The same | `NOT NULL` column with a date as its `DEFAULT` | The `DEFAULT` |
| The same | Any other `NOT NULL` column | `1970-01-01` |
| The zero `TIMESTAMP` | Any | `1970-01-01 00:00:00` UTC |
| A day the month does not have (`2024-02-31`, stored under `ALLOW_INVALID_DATES`) | Any | Full Load writes `1970-01-01`. **CDC stops at it** (below). |

In a `DATETIME` column, `1970-01-01` is written as `1970-01-01 00:00:00`.

The activity log has one WARNING line per table, with the count per column. Validation
applies the same rule before it compares, so a table that differs only in such values
matches.

**Correct the following cases on the source before the migration.**

#### A day the month does not have

The connector (Debezium) stops at any change to a row that holds such a date, in any table
on the server. It stops there again after every restart.

The correction is itself such a change, so make it before the start point:

- **Full load + CDC:** before the Full Load.
- **CDC only:** before **Start CDC**.

If CDC has already stopped at one, or you corrected it later, [move CDC to a new start
point](#moving-cdc-to-a-new-start-point).

#### A primary key or unique key that holds such a date

- **Full Load** leaves the value as stored, because one fixed date could make two keys
  equal. Aurora DSQL rejects it (`22008`), so the row is quarantined and Validation reports
  the difference.
- **CDC** writes the fixed date instead. For a primary key, that can overwrite or delete
  another row. For a unique key, the change is dead-lettered when another row holds the
  value (`23505`).

#### SQL in your application

Aurora DSQL rejects such a date in an `INSERT`, `UPDATE` or `WHERE` (`22008`). It also
refuses to compare a date with the number 0 (`42883`).

Replace `deleted_at = '0000-00-00 00:00:00'` or `deleted_at = 0` with `IS NULL`, or with the
value in the table above. Schema Conversion reports the views that do this, and the Query
Converter reports the statements.

### PostgreSQL specifics

#### Extension types CDC does not carry

CDC carries only these extension types, and arrays of them: `citext`, `hstore`, `ltree`,
`isbn`, and PostGIS `geometry` and `geography`.

It leaves out a column of any other one. Examples are pgvector's `vector`, `halfvec` and
`sparsevec`, `cube`, `seg`, `lquery`, and another `isn` type. Full Load does carry the
column.

| Column | Effect on a row that arrives through CDC |
|---|---|
| Allows NULL, or has a `DEFAULT` | An insert stores NULL or the `DEFAULT`, and an update leaves the old value. Nothing is dead-lettered; only CHECKSUM shows it. |
| `NOT NULL` with no `DEFAULT` | Every insert and update is dead-lettered (`23502`). |
| Part of the primary key | CDC applies changes by the other key columns alone, so a `DELETE` removes every row that shares them. The CDC prerequisite check holds that table. |

With **Full load + CDC**, the prerequisite check for a key column holds the migration before
the Full Load.

Evaluation (`CDC_UNCARRYABLE_COLUMN`) and the prerequisite check *Every column's type can
be carried by CDC* name these columns. They also name the built-in types CDC cannot carry
([§4.2](04-cdc-and-dsql-constraints.md#detecting-and-handling-source-schema-drift)).

**Before you deploy CDC,** do one of the following:

- Change the column to a type CDC carries on the source, such as `text`.
- Leave the table out, and migrate it with Full load only.
- Exclude the column ([Chapter 13](13-excluding-tables-and-columns.md)). A source
  primary-key column cannot be excluded.
- Accept the gap. After writes to the table stop, reload it with **Drop & reload** before
  Cut over.

For a key column, only the first two options work, or a target key in Schema Conversion
that leaves the column out. The column is then treated like any other column of its type.

#### Column names CDC cannot read

PostgreSQL CDC cannot read some column names. A character outside ASCII is, for example, `é` or a
Korean or Japanese letter.

| Column | Effect | What to do |
|---|---|---|
| Two columns whose names differ only in letter case, such as `"Name"` and `"name"` | The source connector stops at the first change of the table, and **CDC stops for every table**. | Rename one of them on the source, or migrate the table with Full load only. |
| A primary-key column whose name has a character outside ASCII | CDC does not see that part of the key. A `DELETE` can remove other rows, and other changes are dead-lettered. | Rename it on the source, or migrate the table with Full load only. |
| Any other column whose name has a character outside ASCII | None on CDC infrastructure with sink plugin v62 or later. An older one dead-letters every insert and update of the table. | **Delete CDC infrastructure** and deploy it again. |

The prerequisite check *CDC can read every column name* names the columns of the first two rows and
holds the table. It names a column of the third row only when the deployed sink plugin is older than
v62, or when you excluded the column. Excluding such a column does not help, because CDC still
receives it.

#### `money` values

CDC reads a PostgreSQL `money` value from the text that the source prints. The `lc_monetary` setting of the
source decides its form:

| The source prints 1234.50 as | Effect on CDC |
|---|---|
| `$1,234.50` (`C` and `en_US`) | None. |
| A currency sign of one character, commas between the groups, and a point before any decimals, such as `£1,234.50` or `₩1,235` | A `money` column that you changed to `text`, `varchar` or `char` gets only the number, such as `1234.50`, without the currency sign and the commas. Other types are not affected. |
| Any other form, such as `1.234,50 €` or `HK$1,234.50` | The first change with a `money` value stops the source connector, and **CDC stops for every table**. This happens with every type on Aurora DSQL, and also when you exclude the column. |

The prerequisite check *Every column's type can be carried by CDC* names these columns. For the last form,
it holds the migration.

**To avoid both effects when the currency has two decimals,** set `lc_monetary` to `C` before the Full Load.
Or migrate the table with Full load only.

> [!WARNING]
> Do not do this for a currency that does not have two decimals, such as the Korean won or the Japanese yen.
> PostgreSQL then reads the amounts with two decimals: `₩1,235` becomes `12.35` on both paths, and
> Validation does not find it. Keep `numeric(23,4)` for such a column. If the source prints the last form in
> the table, migrate the table with Full load only.

1. Run this statement on the source, with the name of the user that the tool and CDC connect as:

   ```sql
   ALTER ROLE migration_user SET lc_monetary = 'C';
   ```

2. Run Evaluation again. Do this also after you upgrade the tool from 0.1.611 or earlier, because Evaluation
   reads the form.

A `text` column then holds `$1,234.50` on both paths.

With **CDC only**, the first copy of the tables rounds a `money` value of more than 15 digits. To keep every
digit, use **Full load + CDC**.

#### Large values an `UPDATE` leaves unchanged

PostgreSQL stores the largest values of a row outside it when the row is over about 2 KB. An
`UPDATE` that does not change such a value does not send it to CDC. For most types, CDC then
reads the value from the source again. For the following columns it cannot. The arrays in this table are
those that Aurora DSQL holds as `jsonb`:

| Column | Effect of such an `UPDATE` |
|---|---|
| `real[]`, `double precision[]`, `numeric(p,s)[]`, `smallint[]`, `boolean[]`, `timestamp[]` and other arrays, a domain over an array, PostGIS `geometry` and `geography` | CDC writes NULL over the value on Aurora DSQL. |
| `bytea` or `uuid[]` | Aurora DSQL keeps the value. If the `UPDATE` changes the primary key, the row can have NULL there instead. |
| `bytea` or `uuid[]` that is `NOT NULL` | Aurora DSQL refuses the `UPDATE` (`23502`), and CDC sends it to the dead-letter queue. |
| A column of the first row that is `NOT NULL` | The source connector stops, and **CDC stops for every table**. |

`text`, `varchar`, `json`, `jsonb`, `integer[]`, `bigint[]`, `text[]`, `varchar[]`, `date[]`, `json[]`
and `jsonb[]` columns are not affected, and neither is any array that you changed to `text`, `varchar` or
`char`. The exceptions are these cases, in which they behave like `bytea`:

- The primary key has a `timestamp`, `date`, `time`, `bit`, `bytea` or `hstore` column, a `numeric` column
  without a precision, or a `bit varying` column that is not `text`, `varchar` or `char` on Aurora DSQL.
- The type of a primary-key column is in a schema that is not on the source user's `search_path`.
- The CDC plugins are older than v63, and the primary key has a `bit varying` column, or a column whose
  name or type name needs quotes in SQL, such as `"orderId"` or `"order"`. To use newer plugins, delete the
  CDC infrastructure and deploy it again.
- One of these columns has a [name outside ASCII](#column-names-cdc-cannot-read), and the same `UPDATE`
  leaves a large value in it unchanged. An array that you changed to `text` affects only itself.

If an `UPDATE` moves rows onto each other's keys, a row can also have the large value of another row.

Full Load carries every value. Nothing is dead-lettered when a value becomes NULL; CHECKSUM finds the
difference.

The prerequisite check *Every column's type can be carried by CDC* names these columns when
the table already stores large values. It holds the migration only if it finds such a value
in a `NOT NULL` column of the first row. Another `NOT NULL` column, such as a password hash, is
listed for information only when the first 1,000 rows of the table hold no such value.

**To keep these values,** run this statement on the source before the Full Load (for CDC
only, before **Start CDC**). The tool does not run it for you. A column that behaves like `bytea` and
allows NULL needs it only if an `UPDATE` changes the primary key of such a row.

```sql
ALTER TABLE items REPLICA IDENTITY FULL;
```

- For a partitioned table, run it on each partition.
- The source then writes more WAL. An `UPDATE` carries the old and the new row, and both count
  toward the
  [4 MiB limit of a change event](04-cdc-and-dsql-constraints.md#45-the-1-mib-per-value-limit-and-the-dlq).
- On PostgreSQL 18 or later, do not run it on a table with a generated column. Every `UPDATE`
  and `DELETE` on the table would fail. [Exclude the
  column](13-excluding-tables-and-columns.md), or migrate the table with Full load only.

**If values were already lost,** run the statement now. At Cut over, after you stop
CDC, reload the table with **Drop & reload**.

**If the source connector stopped** (*a change arrived without the value of a NOT NULL
column*):

1. Drop the column's `NOT NULL` on the source and on Aurora DSQL
   (`ALTER TABLE … ALTER COLUMN … DROP NOT NULL`).
2. Run the statement above on the source.
3. Choose **Stop CDC**, then **Start CDC**.
4. At Cut over, after you stop CDC, reload the table with **Drop & reload**.

#### Network-address columns

`inet`, `cidr`, `macaddr` and `macaddr8` columns stream only on CDC infrastructure
deployed by version 0.1.592 or later (sink plugin v58).

On an older one, Start CDC and Retry CDC refuse the table (*This CDC infrastructure cannot
stream network-address columns*). The Full Load step warns.

To fix a refused table, **Delete CDC infrastructure** and deploy it again, or leave the
table out of CDC. A redeploy after the load loses the stream position
([§13.7](13-excluding-tables-and-columns.md#why-the-set-locks)).

**Which columns count**

- Only a column CDC sends counts: an excluded or STORED generated column does not.
- Start CDC and Retry CDC judge a table by its column types on Aurora DSQL. An earlier
  version created these columns as `text`. Such a column streams on any plugin until a
  **Drop & reload**, except an `inet` primary key.

**Other messages**

- *Start CDC will check network-address columns* is only a warning: the tool has not read
  the table yet. You do nothing unless Start CDC refuses it.
- *Could not check network-address columns on Aurora DSQL* means that the read failed and
  nothing changed. Run Start CDC again once Aurora DSQL can be read.

#### An `inet` primary key held as `text`

This key needs CDC infrastructure deployed by version 0.1.602 or later, or by 0.1.612 or later when its
type is a domain over `inet`. Start CDC tells you about such a key.

Full Load writes the key with its netmask, as `1.2.3.4/32`. An older CDC stack writes it
without, as `1.2.3.4`. An update then adds a second row, and a delete leaves the row in
place.

**To fix it,** do one of the following:

- Re-create the table with the key as `inet`.
- **Delete CDC infrastructure** and deploy it again. If an earlier CDC run or another tool
  wrote rows as `1.2.3.4`, also reload the table with **Drop & reload** before you start
  CDC.

**With CDC only,** the rows already on Aurora DSQL must have the form that CDC writes.
CDC only has no Full Load step, and when it first starts it copies every row again. A row in
the other form then gets a second copy at once. The exception is a Start that continues from the replication slot of an
earlier Full load + CDC run.

So do this before Start CDC:

| Rows on Aurora DSQL | What CDC writes | What to do |
|---|---|---|
| `1.2.3.4`, written by another tool, as `pg_dump` and `COPY` do | `1.2.3.4/32` | Rewrite the keys with the netmask, or load the table again with it. If CDC will copy every row, emptying the table first is enough. |
| `1.2.3.4/32`, written by this tool's Full Load | `1.2.3.4` (older infrastructure) | Apply a fix above. To re-create and reload the table, switch the migration type to Full load + CDC. |

#### Old dates in a CDC snapshot

If a table holds dates before 1582-10-15, migrate it with **Full load + CDC**, which takes no
snapshot. Then validate it with CHECKSUM.

A Start of a **CDC only** migration, a re-snapshot and a **Manual** start copy the tables
through the CDC connector. Such a copy changes some old dates:

| Source value | Stored as |
|---|---|
| A `date` or `timestamp` from 1582-10-05 to 1582-10-14 | Ten days later |
| A BC `date` or `timestamp` | Without its era: `0044-03-15 BC` becomes `0044-03-15` |
| A `timestamptz` before 1582-10-15 | Days off: `1000-01-01` five days later, `0001-01-01` two days earlier |

#### PostgreSQL 17 and 18

PostgreSQL 13 to 18 are supported. Versions 17 and 18 add four considerations; none blocks
a migration.

**Infinite intervals (17 and later).** Aurora DSQL has no `interval` value `infinity` or
`-infinity`.

- **Effect:** Full Load quarantines the row. CDC writes a zero interval (`00:00:00`) with no
  error, also in a `time` column, and only CHECKSUM shows it. An infinite `date` or
  `timestamp` is stored as it is.
- **What to do:** replace the value with a finite one before you migrate.

**VIRTUAL generated columns (18).** This is the default kind of generated column in version
18. A STORED column is kept.

- **Effect:** the column becomes an ordinary one (**Review needed**). Full Load stores the
  computed value, but nothing maintains it, and CDC does not carry it.
- **What to do:** compute it in the application. Or, unless it is a key column, add a
  `STORED` expression to the target DDL before you apply. Aurora DSQL cannot add an
  expression later.

**`NOT NULL … NOT VALID` (18).** Aurora DSQL cannot add `NOT NULL` to a column later.

- **Effect:** the column is created without `NOT NULL`, so existing NULLs load
  (`PG_NOT_NULL_NOT_VALID`, **Review needed**).
- **What to do:** to keep the rule, fix the rows and run `ALTER TABLE … VALIDATE
  CONSTRAINT` on the source. Re-run Evaluation, then apply the table.

**CDC connector coverage (17 and 18).** CDC is tested end to end on both versions. The
bundled Debezium connector's own tested versions end at 16.

- **What to do:** on 18, confirm that `idle_replication_slot_timeout` is `0`, so that a
  quiet period cannot invalidate the slot.

### CDC infrastructure deployed by an earlier version

A CDC stack keeps the CDC plugins and settings it was deployed with when you upgrade the
tool. The CDC step tells you when a stack runs older CDC plugins. You can
[update the plugins](04-cdc-and-dsql-constraints.md#cdc-infrastructure-with-older-cdc-plugins)
of a stack that version 0.1.618 or later deployed. For an earlier stack, **Delete CDC
infrastructure** and deploy it again, ideally before the Full Load.

#### What a redeploy after the load costs

The delete also deletes the stream position. See "Starting CDC again after a delete" in
[§13.7](13-excluding-tables-and-columns.md#why-the-set-locks).

- **MySQL, Full load + CDC:** Start CDC reads the binlog again from the Full Load
  watermark.
- **MySQL, CDC only:** Start CDC begins at the source's current position. Changes made
  after the last one Aurora DSQL applied are not replicated.
- **PostgreSQL:** the replication slot is dropped, so the next Start copies every table
  again. A row the source deleted meanwhile stays on Aurora DSQL. With **Full load + CDC**,
  choose **"Re-snapshot every table instead"** when the Start CDC dialog offers it.

#### What older versions do differently

Find the version that deployed or first started your stack. A redeploy fixes each of these.

| Stack | Effect | What else to do |
|---|---|---|
| 0.1.565 or earlier, source with `gtid_mode=ON` | Every Start sends the whole retained binlog again. | See [below](#gtid_modeon-and-01565-or-earlier). |
| 0.1.566 or earlier | Start CDC cannot always refuse a start point that does not fit `gtid_mode`. | If `gtid_mode` is not `ON`, do not turn it on until cut over. |
| 0.1.580 or earlier | A selected name also captures tables that differ only in letter case. | See [below](#letter-case-and-01580-or-earlier). |
| Before 0.1.589 | A table with a `.` in its name is refused. | None. |
| Before 0.1.592 | Network-address columns do not stream. | See [Network-address columns](#network-address-columns). |
| Before 0.1.602 | `inet` keys held as `text` are written in another form. | See [the section on these keys](#an-inet-primary-key-held-as-text). |
| Before sink plugin v51 | A value its column cannot hold exactly is written changed instead of refused. | Reload the affected tables and validate them with CHECKSUM. |
| Before sink plugin v53 | A unique conflict is dead-lettered at once, without the 5-minute wait. | Reload a dead-lettered table. |
| Before sink plugin v54 | Old dates are stored changed. See [below](#dates-before-sink-plugin-v54). | Reload the affected tables and validate them with CHECKSUM. |
| Before sink plugin v61 | Changes to a column whose type you changed in Schema Conversion can be dead-lettered. | See [the columns this affects](04-cdc-and-dsql-constraints.md#columns-whose-type-you-changed). |
| Before sink plugin v62 | Some values are written in another form than Full Load writes, or are dead-lettered. | See the note below. |
| Before 0.1.612 (CDC plugins v63) | Rows with some `JSON`, `bit varying`, array or `interval` values are missing. Other values are written changed. | See the 0.1.612 note below. |
| Before 0.1.617 (CDC plugins v64) | PostgreSQL tables whose primary key has `INCLUDE` columns are not replicated: inserts and updates are dead-lettered, and deletes can be lost. | Reload these tables. |
| Before 0.1.617 (CDC plugins v64) | Some PostgreSQL sources stop CDC for every table, or `bytea` values are written changed. | See the 0.1.617 note below. |
| Before 0.1.618 (CDC plugins v65) | CDC cannot start on MySQL 8.4 with `gtid_mode=ON`. | None. |
| Before 0.1.618 (CDC plugins v65) | A reboot or failover of the source can stop CDC until you stop and start it. | None. |
| Before 0.1.618 (CDC plugins v65) | If a PostgreSQL source loses the replication slot of CDC while CDC runs, CDC makes a new one and skips the changes in between, without an error. | Validate with CHECKSUM before cut over. |
| Deployed before 0.1.619 | The Kafka topics keep a change for 7 days and at most 250 GiB per partition, instead of 30 days. | Do not leave CDC stopped for more than 7 days. An update of the plugins does not change this. |

- **0.1.566 or earlier.** The stack has no record of the `gtid_mode` it last ran with. Start
  points recorded by 0.1.565 or earlier have none either.
- **Before sink plugin v51.** On a re-keyed table, a new value in the leading key column can
  lose the row. Its insert is dead-lettered, then its delete applies.
- **Before sink plugin v54.** A PostgreSQL infinite date or timestamp can be stored wrong or
  stop the sink.
- **Before sink plugin v61.** Some values in a `text` column are written in another form than
  Full Load writes: a MySQL `TIMESTAMP` (`2024-01-02 03:04:05+00`), a MySQL `BIT(1)` (`true`) and
  a PostGIS value (`\x0101…`). An `UPDATE` that leaves a large `uuid[]` value unchanged writes a
  UUID that is not in the source over it. Reload the affected tables.
- **Before sink plugin v62.** The following can hold other values than Full Load writes, or be
  dead-lettered. Reload the affected tables.
  - **MySQL:** `ENUM` and `SET` labels with a comma, a backslash or a line break; `FLOAT`, `DOUBLE` and
    `BIT(1)` columns that you changed to `numeric`; deletes by a `FLOAT` key that you changed to `text`.
  - **PostgreSQL:** `bit(1)` columns; an array of text inside an array; `hstore` and `char(n)`
    columns that you changed to `text`; `real`, `double precision`, `bit` and `boolean` columns that
    you changed to a number type; deletes by a `real` key that you changed to `text`; tables with a
    [column name outside ASCII](#column-names-cdc-cannot-read).
  - **A text column that you changed to `bytea`:** on v61, one invalid value stops CDC for every table
    that the same task writes.
- **Before 0.1.612.** Reload the affected tables. In a table whose primary key has such a column, rows
  in the old form otherwise stay beside the new ones.
  - **MySQL `JSON`:** an unsigned integer that SQL put into the document, as `JSON_OBJECT('n', n)` does
    with an unsigned column. A value of 2,147,483,648 or more can become negative, and the row is
    dead-lettered when the document is over 64 KB. Dates, times, `BINARY` and `BIT` values and some
    `DOUBLE` numbers have another form than MySQL prints.
  - **PostgreSQL `bit varying`:** a column without a length is dead-lettered. A column with a length has
    extra zeros in front, or `true` and `false` for `bit varying(1)`.
  - **PostgreSQL arrays that you changed to `text`:** `bytea[]`, `timetz[]` and `numeric[]` columns are
    dead-lettered. Others, such as `interval[]` and `money[]`, arrive as NULL, or as JSON (`[1, 2]`).
  - **Other PostgreSQL columns that you changed to `text`:** a `numeric` without a precision loses the zeros
    at its end, and `money` its currency sign and commas. A domain over `bit(1)`, `char(n)`, `inet` or
    `hstore` is written in another form.
  - **PostgreSQL `interval` columns that you changed to `time`:** every insert and update with a value there
    is dead-lettered.
  - **[A primary key whose new type keeps less](#primary-keys-whose-new-type-keeps-less):** a deleted row
    can stay on Aurora DSQL.
- **Before 0.1.617, `bytea_output` set to `escape` on a PostgreSQL source.** CDC writes a changed `bytea`
  value wrong, or stops for every table. Reload the tables that have a `bytea` column.
- **Before 0.1.617.** CDC stops for every table when a PostgreSQL source has one of these:
  - A selected table whose name also matches the name of another table or view when `_` stands for any
    one character, such as `t_1` and `t11`, and both have a column of the same name.
  - A `time with time zone` value whose offset has seconds, such as `12:00:00+08:27:52`.
  - A domain over an enum type, in any table or in none.
  - A NULL inside an array of an enum type in a `NOT NULL` column. In another column, CDC writes NULL for
    the whole array: reload the table.

#### `gtid_mode=ON` and 0.1.565 or earlier

Every Start and connector restart sends the whole retained binlog again. Older values are
applied again, and a unique conflict can be dead-lettered. A DDL statement CDC cannot parse
stops every Start, even one older than the start point.

**To fix it**

1. Do one of the following:
   - Choose **Stop CDC**, set the source's `gtid_mode` to `ON_PERMISSIVE` until cut over, and
     choose **Start CDC**. CDC continues from where it stopped, with no gap while the CDC topics
     still hold the changes that were not applied
     ([§4.3](04-cdc-and-dsql-constraints.md#43-the-gapless-full-load--cdc-handoff)).
   - **Delete CDC infrastructure** and deploy it again. Read
     [what a redeploy after the load costs](#what-a-redeploy-after-the-load-costs) first.
2. Validate with CHECKSUM before cut over.

You do not need this if a version from 0.1.566 to 0.1.617 has started this CDC since: that Start
fixed it.

A Manual start point saved by such a version comes back without its GTID set. Choose
**Fetch current position** again.

#### Letter case and 0.1.580 or earlier

With `shop.users` selected, the stack also captures `shop.Users`. On MySQL with
`lower_case_table_names` 0, it also captures `SHOP.users`. Those changes go to a topic that
nothing reads.

On PostgreSQL this happens only where the connector copies the tables itself: CDC only, CDC
after Full load only, or **Re-snapshot every table instead**. The extra table is then also
read in full and added to the publication. If you keep such a stack:

- **Key.** Give the extra table a primary key or `REPLICA IDENTITY FULL`. Otherwise every `UPDATE`
  and `DELETE` on it fails on the source.
- **Owner.** Check that the CDC database user owns the table. Otherwise the source connector fails.

#### Dates before sink plugin v54

Nothing was dead-lettered and row counts still match, so only CHECKSUM shows these. Full
Load stores every such date as it is.

| Source value | Stored by the older stack as |
|---|---|
| A `DATETIME`, `timestamp` or `timestamptz` before 1582-10-15 | Days off: `1000-01-01` as `0999-12-27`, `0001-01-01` as `0001-01-03` |
| A `DATE` from 1582-10-05 to 1582-10-14 | Ten days later: `1582-10-10` as `1582-10-20` |
| A MySQL year 0 to 99 | 2000–2069 or 1970–1999: `0001-01-01` as `2001-01-01` |

## 6.3 Deployment limits (the AWS-hosted form)

- **One task only.** The tool runs as one ECS Fargate task. Do not raise the task count:
  the app is not built for two writers.
- **A task replacement interrupts work but keeps progress.** Job and session state is
  stored in a managed S3 bucket. CDC runs outside the task and continues. An interrupted
  Full Load is marked failed, and its finished tables are kept. Choose **Retry unfinished
  tables** to reload the others from their start.
- **The app has no login of its own.** With Session Manager, the default, IAM controls who can open
  it. With a load balancer, the allowed address range does, with an
  optional Amazon Cognito login. The deploy template requires Cognito only when the allowed
  range is `0.0.0.0/0`. For any other internet-facing deployment, enable Cognito or limit
  the range to your own addresses.
- **Passwords are kept in memory only.** After a restart, reconnect the source and target
  on the Connect step.

---

| ← Previous | Next → |
| :--- | ---: |
| [5. How Validation works](05-validation.md) | [7. Performance, tuning, and why this design](07-performance-and-tuning.md) |
