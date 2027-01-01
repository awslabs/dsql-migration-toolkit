# 2. Evaluation and Schema Conversion

[User Manual](README.md) › 2. Evaluation and Schema Conversion

_Language: **English** | [한국어](../ko/02-evaluation-and-schema-conversion.md) | [日本語](../ja/02-evaluation-and-schema-conversion.md)_

Evaluation reports what in your source database does and does not move to Aurora DSQL, and
how much work each object needs. Schema Conversion then generates the Aurora DSQL DDL, lets
you edit it, and applies it to the target. Run both before you move any data:

```
Connect → [ 1. Evaluation → 2. Schema Conversion ] → 3. Data Migration → 4. Validation → 5. Cut over
```

Both steps only read the source. The target changes only when you apply the DDL. The steps
are the same for a MySQL and a PostgreSQL source, except where a note or table says otherwise.

**Topics**

- [2.1 Evaluation — the compatibility assessment](#21-evaluation--the-compatibility-assessment)
- [2.2 Schema Conversion — generate and apply the DSQL DDL](#22-schema-conversion--generate-and-apply-the-dsql-ddl)
- [2.3 Type mapping (reference)](#23-type-mapping-reference)
- [2.4 Findings reference](#24-findings-reference)
- [2.5 AI assist (optional)](#25-ai-assist-optional)

## 2.1 Evaluation — the compatibility assessment

Evaluation reads the source schema and what the target already holds, and shows a compatibility
report. It changes nothing on either side, and it scans no table.

What it reads on the source depends on the engine:

- **MySQL**: the database you named on **Connect**, or every database if you left it blank.
- **PostgreSQL**: every non-system schema of the connected database.

It also reads the server settings that your application runs under, such as the time zone. The
report shows them under **Source server settings**, below the source object counts. On MySQL, the
`sql_mode` decides whether the source can hold zero dates such as `0000-00-00`. Aurora DSQL has no
value for those (`ZERO_DATES`, [§6.2](06-limitations.md#62-migration-process-limits)).

**To run an evaluation**

1. Give the migration user the privileges in [§1.1](01-setup.md#11-prerequisites).
2. Open the **Evaluation** step. The first evaluation starts by itself. After a failed or cancelled
   run, choose **Run evaluation**. For a new report, choose **Re-run evaluation**.
3. [Read the report](#read-the-report), then act on it
   ([How to use the report](#how-to-use-the-report)).

To stop a run, choose **Cancel evaluation**. It stops after the table being read. If you run
Evaluation again, the previous report stays on screen until the new run succeeds.

### Every object gets one classification

The class tells you how much of your work an object needs. The screen shows the label, and the
exported reports show the value in parentheses.

| Class | What it means | What you do |
|---|---|---|
| **Automatic** (`AUTO`) | Converts with no action from you. | Nothing. |
| **Review needed** (`MANUAL`) | Converts, but something is lost or behaves differently. An `ENUM` column is an example. | Decide each finding. |
| **Unsupported** (`UNSUPPORTED`) | Cannot move as it is, such as a table with no primary key or a scheduled event. | Change the source, or rebuild the object outside the database, before you migrate it. |

Triggers, functions and procedures are usually **Review needed** too, although the tool does not
migrate them. You re-create them on the target yourself.

An object can have several findings, and all of them are listed under it. The object gets the most
demanding class among them. An object with no finding is **Automatic**.

A finding can also be a **Recommended** note: advice about running well on Aurora DSQL. The
conversion is correct without it. A note does not change the object's class, its effort or the
readiness score.

### Read the report

The report has the following parts:

| Part of the report | What it shows |
|---|---|
| **Migration readiness** | A score from 0 to 100 for the per-object work, and a label for it, the *band*. |
| **Compatibility by object kind** | The number of **Automatic**, **Review needed** and **Unsupported** objects of each kind. |
| **Findings** | Each finding and the number of objects that have it. Choose one to list only those objects. |
| **Objects by importance (most critical first)** | Every object, grouped by kind. Expand one to see its findings and its effort. |
| **Classification** and **Estimated manual effort** filters, and the search box | Only the objects that match. The search box takes an object name or a rule ID. |
| **Target analysis (Aurora DSQL)** | **Objects already exist on target**, and **Names held on the target by another object**. You choose to skip or replace existing objects when you apply. |
| **Export:** **HTML**, **JSON**, **Text** | A file with every object and the target analysis. It leaves out the server settings and any AI output. |

An expanded object shows the following:

- **Risk** and **Recommendation** for each finding. Advice shows **Note** instead of **Risk**.
- The effort: **Simple (< 2h)**, **Medium (2–6h)** or **Significant (> 6h)**.

The exported file is about compatibility. For what the conversion does with each object, see
[Download the conversion report](#download-the-conversion-report).

**What Evaluation cannot see.** Your application or its driver can change a setting for its own
session, for example with `SET sql_mode` or `SET TIME ZONE`. Check those settings yourself.

#### The readiness score

Use the score to rank and plan the work, not as a time estimate. A score of 100 means that every
object converts automatically. The score stays below 100 while any object needs a review or work.

Each of those objects has a weight: Simple is 1, Medium is 3 and Significant is 7. An
**Unsupported** object with no estimate counts as Significant. The score compares the total with the
worst case, in which every object is Significant.

For example, 1 of 10 objects is Medium and the others are **Automatic**. The total is 3 and the worst
case is 70, so the score is 96.

The band usually follows the score. The first two bands in this table are exceptions:

| Band | When |
|---|---|
| **Blocked** (red) | Whatever the score, the target database would exceed a limit: 1,000 tables, 1,000 schemas or 5,000 views. What the target already holds counts too. |
| **Unsupported objects** (amber) | At least one object is **Unsupported**, and the score is at least 70. |
| **Ready** (green) | Score of 90 or more, with nothing **Unsupported**. |
| **Low effort** (green) | Score of 70 to 89, with nothing **Unsupported**. |
| **Moderate effort** (amber) | Score of 45 to 69. |
| **Significant effort** (amber) | Score of 1 to 44. |
| **High effort** (red) | Score of 0. |

### How to use the report

If the band reads **Blocked**, resolve that database limit first. Then do the following:

1. Resolve every **Unsupported** item (`UNSUPPORTED`). These items block the migration. Change the
   source, or plan to rebuild the object outside the database.
2. Decide every **Review needed** item (`MANUAL`). Accept the difference, change the target DDL in
   Schema Conversion, or change the application before cut over. Plan to re-create triggers and
   routines on the target yourself.
3. If the report has `OVERSIZED_LOB` findings, check the sizes of those large text, binary (LOB)
   and JSON columns before you change anything. Use the Data Migration prerequisite checks or **Check sizes**
   ([§13.5](13-excluding-tables-and-columns.md#135-oversized-lob-candidates-and-check-sizes)).

If a value exceeds the limit, do one of the following. Otherwise, the finding needs no action.

- Move that content to external storage, such as Amazon S3.
- Exclude the column. The tool then writes NULL in it.

[§2.4](#24-findings-reference) says what to do about each finding.

> [!TIP]
> One fix often applies to many objects. To list them, choose the finding under **Findings**.

## 2.2 Schema Conversion — generate and apply the DSQL DDL

**To convert the schema**

1. In the **Object browser**, all objects are selected at first. Clear the ones that you do not
   want to create on the target.
2. Keep or clear **Preserve foreign keys** ([Foreign keys](#foreign-keys)).
3. Choose **Generate DDL for selected**.
4. For each table, choose the primary-key strategy
   ([Choose the primary-key strategy](#choose-the-primary-key-strategy)). You cannot change the
   key after the table exists on Aurora DSQL.
5. Review each object's DDL and its **Conversion warnings**, and edit the DDL where a finding
   asks you to.
6. Apply the DDL ([Review, edit and apply](#review-edit-and-apply)).

You can also do the following:

- **To start again with a new selection**, choose **Reset all**. This discards the generated DDL and
  your edits.
- **If the target tables already exist**, choose **Skip conversion & continue to Data Migration**.
  Data Migration then loads only the tables that have a target table.
- **To leave out tables or columns of data**, use **Exclude tables & columns...** on Data Migration
  ([Chapter 13](13-excluding-tables-and-columns.md)). An excluded column still exists on
  Aurora DSQL, and every row the tool writes holds NULL there.

### What the conversion does for you

A MySQL schema is translated to PostgreSQL syntax that Aurora DSQL accepts. A PostgreSQL schema
is kept almost as it is. For column types, see [§2.3](#23-type-mapping-reference).

**On both engines:**

| Part of the schema | What happens |
|---|---|
| Defaults | Carried over. One with no Aurora DSQL equivalent is dropped and reported (`DEFAULT_DROPPED`). |
| Defaults that read the clock, such as `CURRENT_TIMESTAMP` | Written in the source's time zone ([Source time zone and server settings](#source-time-zone-and-server-settings)). |
| Indexes | Created with the table, before any row loads, and built in the background. |
| Foreign keys | Kept, and applied after the load ([Foreign keys](#foreign-keys)). |
| `CHECK` constraints | Not carried (`CHECK_CONSTRAINT_DROPPED`). |
| Partitioning | Dropped. The partitions become one table. |
| Names | Kept exactly as spelled, by quoting them (`MIXED_CASE_IDENTIFIERS`). |
| Triggers, routines and events | Not migrated. |

**On MySQL only:**

| Part of the schema | What happens |
|---|---|
| Several databases | Each becomes a schema in the single Aurora DSQL database. |
| `ON UPDATE CURRENT_TIMESTAMP` | Not carried. |
| Generated columns | Become ordinary columns. Their values are copied, but nothing computes them after cut over. |
| FULLTEXT and SPATIAL indexes | Not created. |
| Views that read the clock | Read the clock of the source's time zone. |

**On PostgreSQL only:**

| Part of the schema | What happens |
|---|---|
| `STORED` generated columns | Kept, and Aurora DSQL computes them. A write must leave the column out, as Full Load and CDC do. |
| `VIRTUAL` generated columns | Become ordinary columns. Their values are copied, but nothing computes them after cut over. |
| GIN and GiST indexes | Become btree indexes, which no longer serve the same searches. |
| `UNIQUE … NULLS NOT DISTINCT` indexes | Keep `NULLS NOT DISTINCT`. |

#### Keep a MySQL generated column computed

Before you apply, add the translated expression to the target DDL as
`GENERATED ALWAYS AS (…) STORED`. You cannot do this later: Aurora DSQL cannot make an existing
column generated. It can turn a generated column into an ordinary one.

#### Views

Compare each flagged view with its source, side by side, before you apply it.

**MySQL views** are translated, including MySQL's date, string, number and JSON behavior.

- The tool flags a view that it cannot reproduce (`VIEW_NOT_CONVERTED`) or whose results differ.
- The column list, the check option and `SQL SECURITY INVOKER` are kept.
- `WITH CHECK OPTION` is left out, and the view flagged, when Aurora DSQL cannot write through the
  view. Causes include a join, `GROUP BY`, `DISTINCT` or an aggregate, and reading another view of
  that kind. The view is then read-only on Aurora DSQL.

**PostgreSQL views** are copied as PostgreSQL stores them.

- The options `check_option`, `security_invoker` and `security_barrier` are kept.
- `FOR SHARE` or `FOR NO KEY UPDATE` becomes `FOR UPDATE` (`VIEW_ROW_LOCK_REWRITTEN`).
- A view over a column whose type changed is flagged (`VIEW_REMODELLED_COLUMN`).
- A view that names a collation Aurora DSQL does not have, such as `COLLATE "en_US"`, is flagged
  (`VIEW_UNSUPPORTED_SQL`). Remove the `COLLATE` from its target DDL before you apply.

### Choose the primary-key strategy

Choose the **Primary key** strategy on each table's card before you apply. To change the key
later, you must stop CDC, use **Replace** and reload the table ([The end state](#the-end-state)).

A new choice generates the table's DDL again. If you edited that DDL, the tool asks before it
discards your edits.

| Strategy | Who generates the key on Aurora DSQL | When it is offered |
|---|---|---|
| **Server-generated (IDENTITY)** | Aurora DSQL | For a one-column key that the source generates. The default when the key fits `bigint`. |
| **Keep source PK** | Nothing | Always. The default for every other key. |
| **Composite key** | Nothing | When the table has a column with many distinct values to lead the key. |

#### Server-generated (IDENTITY)

This strategy is for a MySQL `AUTO_INCREMENT` key, or a PostgreSQL `serial` or identity key. The key
becomes a cached `bigint` identity. Full Load keeps the source's ids. New ids have gaps and are only
loosely in order.

**A `numeric` or `boolean` column that references the key becomes `bigint` too.** Aurora DSQL refuses a
foreign key from a `numeric` or `boolean` column to a `bigint` one. This applies to a MySQL
`BIGINT UNSIGNED` or `TINYINT(1)` column and to a PostgreSQL `numeric` column.

- The card and the **Conversion warnings** name each column that changes. A row whose value is above
  9,223,372,036,854,775,807 does not load.
- Apply the tables that reference the key again, with **Replace** if they already exist on Aurora DSQL.
  **Replace** deletes the rows of a table. For a table that is already loaded, use **Reload specific
  tables** with **Drop & reload** instead.
- The tool does not change a table whose DDL you edited. The card names the column. Change it to
  `bigint` in the DDL.

If the types of a foreign key do not match, the prerequisite check fails and the load does not start.
If you do not want foreign keys on Aurora DSQL, turn off **Preserve foreign keys** instead. This
applies to all of them.

For a table that Full Load has already loaded, the check only warns. Correct the type in the DDL. Then
load the table again with **Reload specific tables** and **Drop & reload**. With **Full load + CDC**, do
this before you start CDC.

With **CDC only**, the check reads the types on Aurora DSQL, and only warns. Do not use **Replace**
there: it deletes the rows of the table, and CDC only has no Full Load step. Switch the migration type
to **Full load + CDC** and load the table with **Drop & reload**.

The tool moves each identity past the loaded ids after a complete Full Load, and again at cut over.
The application's first insert after cut over then cannot collide
([§3.4](03-full-load.md#34-batched-idempotent-bounded-parallel-load),
[§10.4](10-cut-over.md#move-the-sequences)).

**On a MySQL source**, three insert habits no longer work as they did. Change them in the
application:

- An explicit `NULL` or `0` for the key no longer generates an id.
- `LAST_INSERT_ID()` does not exist. Use `RETURNING` instead.
- An id that the application supplies itself does not advance the identity.

#### Keep source PK

The key keeps its type, and nothing generates it on Aurora DSQL. If the source generated the key,
the application must now supply the value on every insert.

This is also the default for a MySQL `BIGINT UNSIGNED` `AUTO_INCREMENT` key, because `bigint` cannot
hold all its values.

#### Composite key

The column you pick under **Leading column (high-cardinality)** goes in front of the key. For example,
the key `id` becomes `(customer_id, id)`. This spreads writes across partitions
([§7.1](07-performance-and-tuning.md#primary-key-strategy--avoid-hot-partitions)).

- The application's queries, joins and upserts must use the full key. A UNIQUE index keeps the
  original key unique.
- Pick a column whose value never changes. The tool cannot check this.
- With CDC, do not exclude any column of the key.

### Foreign keys

Aurora DSQL enforces foreign keys, and the tool keeps them by default (**Preserve foreign
keys**). **A target with no foreign keys right after Schema Apply is expected**, because the tool
applies them after the data load. During the load, child rows can arrive before their parent rows,
and an enforced key would refuse them.

Each table's keys appear in a read-only pane,
**Foreign keys — applied by a separate action, not at Schema Apply**.

**When you apply them:**

- **Full load only**: after the load finishes, use the explicit **Apply foreign keys** action on the
  Data Migration step. The load does not apply them for you.
- **CDC**: apply them on the Cut over step, after the final drain and before you repoint the
  application ([§10.4](10-cut-over.md#apply-foreign-keys)). You
  can safely run this again.

**Added first, validated after.** The tool adds each key as `NOT VALID`, the only form Aurora DSQL
accepts. This takes seconds, whatever the size of the child table. From then on, the key checks every
new write. Aurora DSQL then validates the rows already loaded, in the background.

**Keys counted before they are added.** In two cases, the tool first counts the child rows whose
parent row is missing:

- The key's referenced column is excluded.
- The key's parent or child table is not migrated.

If it finds such rows, it skips the key. A note says why and how many rows.

**When a validation fails.** Some loaded rows reference a parent row that is not on Aurora DSQL. The
key stays in place, `NOT VALID`, and still refuses new writes that break it. To fix the rows:
1. Read the number of rows that break the key, and run the query on the screen that lists them.
2. Fix those rows on Aurora DSQL, with at most 3,000 rows per transaction. Add the missing parents,
   point the rows at an existing parent or NULL, or delete them.
3. Choose **Validate again**.

#### Considerations for foreign keys

- **Cost.** An enforced key adds reads to every write on the tables involved. Benchmark
  write-heavy tables first. A conflict returns the error `40001`. Have the application retry the
  transaction.
- **Cascades.** A `CASCADE`, `SET NULL` or `SET DEFAULT` action counts toward the limit of 3,000
  rows per transaction, and a larger one fails. If a parent can have any number of child rows,
  prefer `NO ACTION` or `RESTRICT`.
- **A key you add or rename.** A key in your edited DDL is applied and validated like the others. Aurora
  DSQL stores an unquoted name in lower case: `FK_Orders_Cust` is `fk_orders_cust`.
- **PostgreSQL source.** A key keeps the clauses it declares. Examples are `MATCH FULL`, `DEFERRABLE`
  and the column list of an `ON DELETE SET NULL (…)`.
- **PostgreSQL 18 source.** A key declared `NOT ENFORCED` or with `PERIOD` is not created
  (`PG_FK_NOT_ENFORCED`, `PG_FK_PERIOD`).
- **To enforce integrity in the application instead,** turn **Preserve foreign keys** off. The
  tool then creates no foreign keys, but Validation still checks for orphan rows, which are child
  rows with no parent row. The choice is remembered across a reconnect.

#### MySQL cascades with CDC

CDC does not replicate the child rows that a MySQL cascade changes. The target can therefore keep
orphaned or stale child rows (`FK_CASCADE_CDC_GAP`, **Review needed**).

This affects `ON DELETE` and `ON UPDATE` with `CASCADE`, `SET NULL` or `SET DEFAULT`. MySQL runs these
actions inside the engine and does not write the child changes to the binary log. Do one of the
following:

- Replace the action with explicit statements that change the child rows.
- Stop source writes before the final comparison.

#### Keys that hold back the cut over

On a MySQL source with CDC, **I've cut over to DSQL** waits until the following keys are validated, or until you choose to
cut over without that check
([§10.4](10-cut-over.md#apply-foreign-keys)):

- A key with a cascading action, as described above.
- A key on a text column that MySQL matches more loosely than Aurora DSQL does. Such a column has a
  case-insensitive collation, or a PAD SPACE collation, which ignores trailing spaces. An example is
  `utf8mb4_bin` on a `VARCHAR`.

### Review, edit and apply

After you generate the DDL, the screen shows the following:

- **Each object:** open it to see its source DDL and Aurora DSQL DDL side by side, with the changes
  highlighted, and its **Conversion warnings** and **Recommendations**.
- **A long list:** tables and views are shown 50 at a time. **Expand all on this page** opens the
  objects on the page. To find an object, enter its name or its status in the filter, for example
  *Review needed* or *failed*. The filter does not change which objects are applied.
- **Export report:** **HTML** / **JSON**, beside **Expand all**, to download the
  [conversion report](#download-the-conversion-report).

You cannot apply while CDC streams into the target ([The end state](#the-end-state)).

**To edit the target DDL**

1. Choose **Edit** on the object and change its target DDL. For example, a `TINYINT(1)` column becomes
   `boolean`. If yours holds numbers other than 0 and 1, change it to `smallint`.
2. Choose **Done**. To discard your edit, choose **Reset to generated**.

With AI assist on, the AI DBA can draft the change ([§2.5](#25-ai-assist-optional)).

**To apply every generated object**

1. On the **Apply generated DDL to target** card, choose what to do **When an object already
   exists on the target**:
   - **Skip if the object already exists** (the default) leaves it as it is.
   - **Replace existing objects (destructive)** drops and re-creates it.
2. Choose **Apply all N generated objects to target**.
3. If you chose to replace, read the list of objects to drop, then choose **Confirm replace**.
4. Read **Apply results**, which shows each object as created, skipped or failed while the apply
   runs. In a list of more than 50 results, the failed objects come first. Fix the DDL of a failed
   object, then choose **Retry failed (N)**.

**To apply one object**, choose **Apply to target** on it. If it already exists, the tool asks
**Replace**, **Skip** or **Cancel**. Use **Replace** to re-apply a table after you change its DDL.

> [!WARNING]
> Replace deletes a table's rows and drops the triggers on each table and view it
> replaces.

The confirmation lists those triggers, with the `CREATE TRIGGER` of each to copy. Run them after
the data load, or at cut over after the final drain for a CDC migration.

**If v0.1.570 or earlier created a view with upper-case letters in its name**, a lower-case copy of it
can also exist. For example, `shop.v_orders` exists beside `shop."V_Orders"`. Replace drops the copy
and does not re-create it. In the listed triggers of the copy, write the view's own name after `ON`.

### Download the conversion report

After **Generate DDL for selected**, you can download a report of what the conversion does with each
generated table and view. It follows your DDL edits and your primary-key choices.

In the **Generated DDL** row, next to **Export report:**, choose **HTML** to read and share, or
**JSON** for tools. The buttons are unavailable while an apply runs.

The report contains the following:

- **For each table:** its source and target names, its DDL, its **Conversion warnings** and its
  **Recommendations**. If the table is not created, the report says why.
- **Primary key:** how its values are generated, and whether you chose that strategy.
- **Columns:** the type, nullability and default on each side, and why a default was dropped. It also
  shows whether a generated column stays generated, and which collations change comparison. MySQL's
  `ON UPDATE CURRENT_TIMESTAMP` is listed as not carried.
- **Indexes:** each index, and why one is not created.
- **Foreign keys:** each key, its actions, whether it is added after the load, and why one is not
  created.
- **CHECK constraints** of the source.
- **Views:** each generated view.
- **Objects not migrated, for the whole source:** triggers, routines and events. For PostgreSQL,
  also extensions, standalone sequences, row-level security and the database collation.
- **Columns excluded in Data Migration** ([Chapter 13](13-excluding-tables-and-columns.md)): listed
  for the generated tables as they stand when you export, and counted for other tables.

The report's header says how far the apply has gone:

| Header | What it means |
|---|---|
| **Not applied yet** (`NOT_APPLIED`) | The report shows the DDL that Apply will run. |
| **Applied in this session** (`APPLIED`) | Each object shows its result: created, skipped or failed. **changed since applied** means that its DDL changed after you applied it. |
| **Applied before the app restarted** (`APPLIED_BEFORE_RESTART`) | The step was applied, but per-object results are not kept across a restart. |
| **Schema Conversion was skipped** (`STEP_SKIPPED`) | You chose **Skip conversion & continue to Data Migration**. The report shows the DDL the tool would apply. |

A **skipped** object is one that Apply did not change, and the report gives the reason:
- It already existed on the target. The report describes the tool's DDL, not that object.
- Apply did not run its DDL: a table the tool does not create, or a Replace you did not confirm.

**Before you apply**, the report also describes the tool's DDL for an object that already exists.
While **Skip if the object already exists** is chosen, applying all objects leaves that one as it is. If
you edited its DDL, its own **Apply to target** replaces it after you confirm.

**The JSON's top-level keys** are the following:

- About the report: `format`, `format_version`, `metadata`, `source`, `target`, `options`, `apply`,
  `scope` and `summary`.
- About the objects: `tables`, `views`, `additional_views`, `not_migrated` and `column_exclusions`.
  `additional_views` holds the views that your edited DDL creates.
- An absent key means null, false or empty. The exception is `exists_on_target`: when it is absent,
  the tool does not know.

The report holds no AI output, credentials or row data. The file name is
`schema_conversion_report_<database>_<YYYYMMDD-HHMMSS>.html` (or `.json`). It holds the source
database (or host) and the export time in UTC.

### The end state

After Schema Conversion, the target schema is fixed. Full Load writes into it, and CDC streams
row changes into it. CDC does **not** carry later schema changes from the source.

- **If the source schema changes while CDC runs**, make the matching change on Aurora DSQL
  yourself. You cannot re-apply here, because Apply and **Replace** are blocked while CDC streams.
  **Replace** is also blocked while a Full Load writes to the table, from any browser.
- **To change a type or a key**, stop CDC, use **Replace** here, then **Drop & reload** the table
  ([§4.2](04-cdc-and-dsql-constraints.md#42-cdc-replicates-data-not-schema--important)).

### Check your application's queries

Schema Conversion converts the schema, not the SQL that your application sends. To convert a
query from your source, or test one read-only on the target, use the **Query Converter** in the
sidebar ([Chapter 9](09-query-validation.md)). With AI assist on, it can also tune the query.

On either engine, check your `SELECT … FOR UPDATE` statements. Aurora DSQL uses optimistic
concurrency, so they behave differently there.

## 2.3 Type mapping (reference)

These tables show what Schema Conversion writes for each source column type. Go to the section for
your source engine: [MySQL](#mysql--aurora-dsql) or [PostgreSQL](#postgresql--aurora-dsql).

The **Classification** column gives the exported class: AUTO is **Automatic**, MANUAL is **Review
needed**, and UNSUPPORTED is **Unsupported** ([§2.1](#every-object-gets-one-classification)). The
finding's rule ID follows it.

For the limits on keys, indexes, columns and value sizes, see
[§6.1](06-limitations.md#61-aurora-dsql-feature-limits-your-schema-must-fit-these).

### MySQL → Aurora DSQL

Full Load and CDC store each value the same way, and CDC carries every MySQL type.

**When a value does not fit the new type**, Full Load fails the table. CDC *dead-letters* the row: it
sets the change aside and does not write it to the target. Examples are a `TINYINT(1)` holding `2`
and a negative `TIME`.

MySQL's display widths (`INT(11)`) and `ZEROFILL` only change how MySQL prints a number, so they are
dropped.

#### Integers

<!-- type-map: mysql -->
| MySQL type | Aurora DSQL type | Classification | What to know |
|---|---|---|---|
| `TINYINT`, `TINYINT UNSIGNED` | `smallint` | AUTO | PostgreSQL has no 1-byte integer. |
| `TINYINT(1)` (`BOOL`, `BOOLEAN`) | `boolean` | MANUAL `TINYINT_BOOLEAN` | `0` and `1` become `false` and `true`. Any other value is refused. A column that is or references a **Server-generated (IDENTITY)** key becomes `bigint` instead and keeps its numbers. `TINYINT(1) UNSIGNED` is an ordinary `smallint`. |
| `SMALLINT` | `smallint` | AUTO | |
| `SMALLINT UNSIGNED`, `MEDIUMINT`, `MEDIUMINT UNSIGNED`, `INT` (`INTEGER`) | `integer` | AUTO | Widened where needed, so every value fits. |
| `INT UNSIGNED`, `BIGINT` | `bigint` | AUTO | |
| `BIGINT UNSIGNED` | `numeric(20,0)` | AUTO | Holds every value up to 18,446,744,073,709,551,615. |
| `BIT(n)` | `smallint`, `integer`, `bigint` or `numeric(20,0)` | MANUAL `BIT_TYPE` | The smallest type that holds every value. See *Bit columns* below. |

**`TINYINT(1)` columns that hold other numbers.** Change the column's type to `smallint` before you
apply. A query that tests the column, such as `WHERE flag`, then needs `flag <> 0`. The Query
Converter writes that for you.

**Bit columns.** The target stores the number that the bits make: `b'101'` is `5`. Convert queries
that use bit operators or `b'…'` literals with the
[Query Converter](09-query-validation.md#mysql-bit-operators-and-literals). The type depends on the
length: `smallint` up to `BIT(15)`, `integer` up to `BIT(31)`, `bigint` up to `BIT(63)`, and
`numeric(20,0)` for `BIT(64)`. If the
application uses a `BIT(1)` column as a flag, you can change its type to `boolean` before you apply.

**Auto-increment keys.**

- An `AUTO_INCREMENT` column that is the whole primary key becomes
  `bigint GENERATED BY DEFAULT AS IDENTITY`, so Aurora DSQL keeps generating its values.
- One in a composite key keeps its type, and nothing generates its values. The application must
  supply them.
- A `BIGINT UNSIGNED` key is `numeric(20,0)`, and nothing generates its values either. You can choose
  **Server-generated (IDENTITY)** instead. The key and the columns that reference it then become
  `bigint`, and a row whose key is above 9,223,372,036,854,775,807 does not load.

See [Choose the primary-key strategy](#choose-the-primary-key-strategy).

#### Fixed-point and floating-point

<!-- type-map: mysql -->
| MySQL type | Aurora DSQL type | Classification | What to know |
|---|---|---|---|
| `DECIMAL(p,s)`, `DECIMAL(p,s) UNSIGNED` (`NUMERIC`, `DEC`, `FIXED`) | `numeric(p,s)` | AUTO | Precision and scale are kept. `UNSIGNED` is dropped, so the target accepts negative values too. |
| `FLOAT`, `FLOAT(M,D)`, `FLOAT UNSIGNED` | `real` | AUTO | Values are copied exactly. `(M,D)` and `UNSIGNED` are dropped: new values are not rounded to `D` decimals, and negative ones are accepted. |
| `DOUBLE`, `DOUBLE(M,D)`, `DOUBLE UNSIGNED` (`REAL`, `DOUBLE PRECISION`) | `double precision` | AUTO | As for `FLOAT`. |

**`FLOAT` changed to `numeric`.** A number of eight digits or more can change in its last digits:
`123456792` is stored as `123456790`. To keep the exact number, change the column to `double precision`
instead.

#### Date and time

<!-- type-map: mysql -->
| MySQL type | Aurora DSQL type | Classification | What to know |
|---|---|---|---|
| `DATE` | `date` | AUTO | See *Zero and invalid dates* below. |
| `DATETIME`, `DATETIME(fsp)` | `timestamp` | AUTO | The same date and time: no time zone is applied. Fractional seconds are kept. |
| `TIMESTAMP`, `TIMESTAMP(fsp)` | `timestamptz` | AUTO | The same instant, in UTC. Fractional seconds are kept. |
| `TIME`, `TIME(fsp)` | `time` | MANUAL `TIME_TYPE` | Aurora DSQL `time` is a time of day. A value below `00:00:00` or above `24:00:00` is refused. |
| `YEAR` | `smallint` | MANUAL `YEAR_TYPE` | Stored as the year number (`2024`). `0000` is stored as `0`. |

**Zero and invalid dates.** `0000-00-00` and `2024-02-30` have no Aurora DSQL value. This applies to
`DATE`, `DATETIME` and `TIMESTAMP`. If the source can hold such dates, the `ZERO_DATES` finding says
what Full Load and CDC write instead.

**`TIME` columns that hold durations.** MySQL `TIME` can hold `-838:59:59` to `838:59:59`. If yours
holds durations, change its type to `interval` before you load. If a key or index uses the column,
change it to `text` instead.

#### Strings, binary and structured

<!-- type-map: mysql -->
| MySQL type | Aurora DSQL type | Classification | What to know |
|---|---|---|---|
| `CHAR(n)` | `char(n)` | AUTO | |
| `VARCHAR(n)` | `varchar(n)` | AUTO | |
| `TINYTEXT`, `TEXT` | `text` | AUTO | |
| `MEDIUMTEXT`, `LONGTEXT` | `text` | MANUAL `OVERSIZED_LOB` | A value over 1 MiB, by its compressed size, cannot be stored. |
| `BINARY(n)`, `VARBINARY(n)`, `TINYBLOB`, `BLOB` | `bytea` | AUTO | The bytes are copied exactly. |
| `MEDIUMBLOB`, `LONGBLOB` | `bytea` | MANUAL `OVERSIZED_LOB` | A value over 1 MiB cannot be stored. Aurora DSQL does not compress `bytea`. |
| `ENUM('a','b',…)` | `text`, with a CHECK on the values | MANUAL `ENUM_SET_TYPE` | The CHECK keeps the allowed values. Sorting and comparison become alphabetical instead of the declaration order. MySQL's empty-string error value (`''`) is refused. |
| `SET('a','b',…)` | `text` | MANUAL `ENUM_SET_TYPE` | Stored as the comma-separated members (`'a,b'`), with no CHECK: the allowed values are no longer enforced. |
| `JSON` | `json` | MANUAL `OVERSIZED_LOB` | The same JSON text. A document over 1 MiB, by its compressed size, cannot be stored. |

**Oversized values.** Full Load *quarantines* a row whose value exceeds the 1 MiB limit: it leaves the
row out and reports it. CDC dead-letters the row. The Data Migration prerequisite checks find such
values before you load.

**Case-insensitive collations.** Every value migrates exactly, but Aurora DSQL compares text
case-sensitively. For example, a `UNIQUE` column that refused `Bob` beside `bob` accepts both.

Most MySQL text columns have such a collation: `utf8mb4_0900_ai_ci` is MySQL 8's default. Evaluation
grades their tables MANUAL. It does not flag a `_bin` or `_cs` collation, which is case-sensitive
already.

The finding (`CI_COLLATION`) means that the following can give other results:
- `=`, `LIKE`, `ORDER BY` and `UNIQUE`.
- `REGEXP`, `RLIKE`, `REGEXP_REPLACE`, and a `REGEXP_LIKE` with no match type.

#### Others

<!-- type-map: mysql -->
| MySQL type | Aurora DSQL type | Classification | What to know |
|---|---|---|---|
| `GEOMETRY`, `POINT`, `LINESTRING`, `POLYGON`, `MULTIPOINT`, `MULTILINESTRING`, `MULTIPOLYGON`, `GEOMETRYCOLLECTION` | `bytea` | MANUAL `SPATIAL_TYPE` | Kept as WKB bytes, without the SRID. Spatial functions and `SPATIAL` indexes are not available. |

**Columns Aurora DSQL cannot index.** A `bytea` or `interval` column cannot be part of a primary
key or index (`BYTEA_KEY`). `BINARY`, `VARBINARY`, `BLOB` and spatial columns become `bytea`.

- **A primary key** over such a column makes the table UNSUPPORTED.
- **An index** over such a column is not created.

If the column is a `BINARY(16)` or `VARBINARY(16)` that holds 16-byte values, change it to `uuid`.

**To store a binary UUID as `uuid`**, change the column's type in Schema Conversion. Also change every
column that references it.

- **Indexes.** For an index that the tool left out, add the statement that the conversion note shows.
- **Default.** In place of `UUID_TO_BIN(UUID())`, use `DEFAULT gen_random_uuid()`.
- **Byte order.** The bytes keep their order. A value that `UUID_TO_BIN(x, 1)` stored therefore reads as
  a different UUID than `x`.
- **Other lengths.** A value that is not 16 bytes long is refused.

### PostgreSQL → Aurora DSQL

Most types are kept as they are. A type that Aurora DSQL lacks is handled in one of two ways:

- **MANUAL**: it is changed to a type that holds the same data. The application must follow the new
  type.
- **UNSUPPORTED**: the tool has no replacement and leaves the column as it is. Change its type in
  Schema Conversion before you apply.

**The CDC column.** Read it only if you replicate with CDC. Full Load carries every value of a
converted column, and this column says where CDC differs. Evaluation reports such columns as
`CDC_UNCARRYABLE_COLUMN`.

| CDC | What happens |
|---|---|
| — | CDC carries the column as Full Load does. |
| *Arrives NULL* | CDC does not receive the column's value. An insert writes NULL or the column's default. An update leaves the old value. If the column is `NOT NULL` with no default, those changes fail. |
| *Dead-lettered* | Every change that sets the column is set aside and does not reach the target. |

Of the validation methods, only CHECKSUM finds *Arrives NULL* differences. For workarounds, see
[Chapter 4](04-cdc-and-dsql-constraints.md) and [§6.2](06-limitations.md#62-migration-process-limits).

#### Integers

<!-- type-map: postgres -->
| PostgreSQL type | Aurora DSQL type | Classification | CDC | What to know |
|---|---|---|---|---|
| `smallint`, `integer`, `bigint` (`int2`, `int4`, `int8`) | `smallint`, `integer`, `bigint` | AUTO | — | The same type. |

**Serial and identity columns.** These are `smallserial`, `serial`, `bigserial` and identity columns.

- **As the whole primary key**, the column becomes `bigint GENERATED BY DEFAULT AS IDENTITY`. Aurora
  DSQL keeps generating its values
  ([Choose the primary-key strategy](#choose-the-primary-key-strategy)).
- **In a composite key, or on another column**, the sequence is not carried. The application must
  supply the value. Evaluation names a non-key column of this kind (`NON_KEY_SEQUENCE`).

#### Fixed-point and floating-point

<!-- type-map: postgres -->
| PostgreSQL type | Aurora DSQL type | Classification | CDC | What to know |
|---|---|---|---|---|
| `numeric(p,s)` (`decimal(p,s)`) | `numeric(p,s)` | AUTO | — | Precision and scale are kept, up to a precision of 1000. |
| `numeric` (`decimal`), with no precision | `numeric` | MANUAL `PG_UNCONSTRAINED_NUMERIC` | — | Aurora DSQL stores it as `numeric(18,6)`. See *Numbers with no precision* below. |
| `real`, `double precision` (`float4`, `float8`) | `real`, `double precision` | AUTO | — | The same type. |
| `money` | `numeric(23,4)` | MANUAL `PG_UNSUPPORTED_TYPE` | — | The exact amount is kept. Currency formatting and `money` arithmetic move to the application. With CDC, some `lc_monetary` settings of the source stop CDC. See [`money` values](06-limitations.md#money-values). |

**Numbers with no precision.** `numeric(18,6)` rounds a value past 6 decimal places, and a value with
more than 12 integer digits does not fit. If the column holds such values, give it an explicit
`numeric(p,s)` before you apply.

#### Date and time

<!-- type-map: postgres -->
| PostgreSQL type | Aurora DSQL type | Classification | CDC | What to know |
|---|---|---|---|---|
| `date`, `time without time zone`, `timestamp without time zone`, `timestamp with time zone` (`time`, `timestamp`, `timestamptz`) | `date`, `time`, `timestamp`, `timestamptz` | AUTO | — | The same type and precision. |
| `time with time zone` (`timetz`) | `timetz` | AUTO | — | Cannot be part of a primary key or index (`PG_UNINDEXABLE_COLUMN`). For CDC, see *`timetz` values* below. |
| `interval`, with or without fields or a precision (`interval day to second`, `interval(3)`) | `interval` | AUTO | — | The fields are kept. A precision is dropped from the declaration, not from the values. Cannot be part of a primary key or index (`PG_UNINDEXABLE_COLUMN`). |

**`timetz` values of `24:00:00+00`.** Full Load copies such a value as it is, but CDC writes
`00:00:00+00`. Validation reads the two as equal and does not report the difference. Update such rows
on Aurora DSQL after CDC has applied every change, and before you cut over.

#### Strings, binary and structured

<!-- type-map: postgres -->
| PostgreSQL type | Aurora DSQL type | Classification | CDC | What to know |
|---|---|---|---|---|
| `character varying(n)`, `character(n)`, `text` (`varchar(n)`, `char(n)`) | `varchar(n)`, `char(n)`, `text` | AUTO | — | The same type. For a `text` column, Evaluation recommends a size check (`OVERSIZED_LOB`). |
| `character varying` (`varchar`), with no length | `text` | AUTO | — | PostgreSQL treats the two the same way, and `text` holds longer values. Evaluation recommends a size check (`OVERSIZED_LOB`). |
| `character varying(n)` with n over 65535, `character(n)` with n over 4096 | `text` | MANUAL `PG_CHARACTER_LENGTH` | — | Aurora DSQL refuses such a declared length. If the application relies on the limit, add `CHECK (length(col) <= n)`. |
| `bytea` | `bytea` | MANUAL `OVERSIZED_LOB` | — | The bytes are copied exactly. A value over 1 MiB cannot be stored, and Aurora DSQL does not compress `bytea`. Cannot be part of a primary key or index (`BYTEA_KEY`). |
| `boolean`, `uuid` (`bool`) | `boolean`, `uuid` | AUTO | — | The same type. |
| `json`, `jsonb` | `json`, `jsonb` | MANUAL `OVERSIZED_LOB` | — | A document over 1 MiB, by its compressed size, cannot be stored. Cannot be part of a primary key or index (`PG_UNINDEXABLE_COLUMN`). |
| `xml` | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | — | The document text is kept. XML functions such as `xpath()` no longer apply. |

**Value sizes.** On Aurora DSQL, a value holds at most 65,535 bytes in a `varchar`, 4,096 in a `char`
and 1 MiB in a `text`.

**Functions that return a `varchar` with no length.** The column is now `text`. A PL/pgSQL
function that returns the column with `RETURN QUERY` as `varchar` needs a `::varchar` cast.

#### Types you define

<!-- type-map: postgres -->
| PostgreSQL type | Aurora DSQL type | Classification | CDC | What to know |
|---|---|---|---|---|
| A user-defined enum (`CREATE TYPE … AS ENUM`) | `text`, with a CHECK on the values | MANUAL `PG_UNSUPPORTED_TYPE` | — | The CHECK keeps the allowed values, and a default is kept as text. Sorting becomes alphabetical instead of the enum's order. |
| A composite type (`CREATE TYPE … AS (…)`) | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | Arrives NULL | Change the column to `text`. Full Load then copies the value's text form, such as `(1,abc)`. |
| A domain (`CREATE DOMAIN`) | As on the source | MANUAL `PG_UNSUPPORTED_TYPE` | — | The tool does not create domains. Create the domain yourself, or change the column to its base type. See [Domains](#domains). The size check (`OVERSIZED_LOB`) follows the base type. |
| A domain over a type Aurora DSQL lacks (`CREATE DOMAIN … AS money`) | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | — | Change the column's type, for example to `numeric(23,4)` for a domain over `money`, or to `text`. See [Domains](#domains). |

##### Domains

**To keep a domain**, create it on Aurora DSQL before you apply:

1. Copy its definition from the source with `\dD+`.
2. If its schema is not on Aurora DSQL yet, run `CREATE SCHEMA IF NOT EXISTS`.
3. Create the domain.

**To use the base type instead**, change the column to that type in Schema Conversion and add the
domain's CHECK.

The following cases need more attention:

- **A domain over another domain** is graded by the type it is finally built on. Create the
  domains inner first, or change the column to that type and re-add every domain's CHECK.
- **A domain over `character varying` with no length:** create it over `text`. On Aurora DSQL a
  `varchar` value holds at most 65,535 bytes, and a `text` value 1 MiB.
- **A domain over a `varchar(n)` longer than 65535 or a `char(n)` longer than 4096** is
  UNSUPPORTED, because Aurora DSQL refuses it. Change the column to `text`.
- **Sizes.** After you apply, Data Migration's size check uses the limit of the type that the
  domain has on Aurora DSQL.
- **CDC** treats the column as its base type. A domain over a type marked *Arrives NULL*, such as
  `cube`, arrives NULL too.
- **CDC and a `NOT NULL` on an inner domain.** This matters when you keep a domain that is built on
  another domain. Evaluation does not see a `NOT NULL` declared on the inner one. Data Migration's CDC
  check (*Every column's type can be carried by CDC*) does, because it reads the DDL you applied.

#### Ranges and geometry

<!-- type-map: postgres -->
| PostgreSQL type | Aurora DSQL type | Classification | CDC | What to know |
|---|---|---|---|---|
| `int4range`, `int8range`, `numrange`, `tsrange`, `tstzrange`, `daterange` | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | — | Kept in its text form (`[1,5)`). Range operators (`@>`, `&&`) and functions (`lower()`, `upper()`) no longer apply. |
| `int4multirange`, `int8multirange`, `nummultirange`, `tsmultirange`, `tstzmultirange`, `datemultirange` | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | Arrives NULL | As for ranges (text form `{[1,3),[5,7)}`). |
| A user-defined range (`CREATE TYPE … AS RANGE`) | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | Arrives NULL | Change the column to `text`. |
| `point` | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | — | Kept in its text form (`(1,2)`). Geometric operators no longer apply. |
| `line`, `lseg`, `box`, `path`, `polygon`, `circle` | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | Arrives NULL | As for `point`. |

#### Network addresses, bit strings and text search

<!-- type-map: postgres -->
| PostgreSQL type | Aurora DSQL type | Classification | CDC | What to know |
|---|---|---|---|---|
| `inet`, `cidr`, `macaddr`, `macaddr8` | `inet`, `cidr`, `macaddr`, `macaddr8` | AUTO | — | The same type, with its operators, functions and indexes. Keep an `inet` key column as `inet`. For CDC, see [Network addresses](#network-addresses-with-cdc). |
| `bit(n)` (`bit`), `bit varying(n)` (`varbit(n)`), `bit varying` (`varbit`) | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | — | Kept as the bit string (`'10101010'`). Bit operators no longer apply. |
| `tsvector`, `tsquery` | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | Arrives NULL | Full-text search operators and indexes no longer apply. |

##### Network addresses with CDC

To stream network-address columns, you need CDC infrastructure deployed by version 0.1.592 or later.

**An `inet` primary key that Aurora DSQL holds as `text` needs newer infrastructure:** deployed by
version 0.1.602 or later, or by 0.1.612 or later when the key's type is a domain over `inet`. On older
infrastructure, an update inserts a second copy of the row, and a delete leaves the row in place.

Version 0.1.591 or earlier created `inet` keys as `text`. Start CDC tells you about such a key (*An
inet primary key is stored as text on Aurora DSQL*).

To fix such a key, do one of the following. [PostgreSQL
specifics](06-limitations.md#postgresql-specifics) gives the full steps.

- Re-create the table with the key as `inet` ([The end state](#the-end-state)).
- Delete the CDC infrastructure and deploy it again.

#### Arrays

<!-- type-map: postgres -->
| PostgreSQL type | Aurora DSQL type | Classification | CDC | What to know |
|---|---|---|---|---|
| `integer[]`, `text[]` and other arrays | `jsonb` | MANUAL `PG_UNSUPPORTED_TYPE` | — | Stored as a JSON array: `{1,2}` becomes `[1, 2]`. Replace array operators and subscripts with JSON ones. With CDC, some array types need a setting on the source to keep [a large value an `UPDATE` leaves unchanged](06-limitations.md#large-values-an-update-leaves-unchanged). |
| `numeric[]` (no precision), `time with time zone[]`, `bytea[]` | `jsonb` | MANUAL `PG_UNSUPPORTED_TYPE` | Dead-lettered | As for other arrays. |
| `interval[]`, `money[]`, `xml[]`, `point[]`, `bit(n)[]`, `bit varying(n)[]` | `jsonb` | MANUAL `PG_UNSUPPORTED_TYPE` | Arrives NULL | As for other arrays. |

The CDC column and the notes on CDC below are for `jsonb`. If you change an array to `text` in Schema
Conversion, CDC writes it as Full Load does (CDC plugins v63 or later).

- **Arrays as keys.** A table whose primary key uses an array column fails to apply
  (`PG_UNINDEXABLE_COLUMN`), unless you change the column to `text`.
- **Other arrays that arrive NULL with CDC.** These are arrays of every other type marked *Arrives
  NULL*, and arrays of any domain. Evaluation does not report an array of a domain, but Data
  Migration's CDC check does.
- **Bit arrays with CDC.** For a `bit(n)[]` or `bit varying(n)[]` column, or a domain over one, both an
  insert and an update write NULL. The column's default is not used. On a `NOT NULL` column, every
  such change fails.
- **An array inside an array with CDC.** CDC dead-letters the row if the array holds text, `uuid` or
  `inet` values. For other types, such as numbers and dates, the inner arrays arrive as null.

#### System and extension types

<!-- type-map: postgres -->
| PostgreSQL type | Aurora DSQL type | Classification | CDC | What to know |
|---|---|---|---|---|
| `"char"`, `name`, `oid` | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | — | PostgreSQL system types. Change the column to `char(1)`, `varchar(63)` or `bigint`. |
| `jsonpath`, `pg_lsn`, `xid`, `regclass` (and `regtype`, `regproc`, …) | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | Arrives NULL | PostgreSQL system types. Change the column to `text`. |
| Extension types: `citext`, `ltree`, PostGIS `geometry` and `geography` | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | — | Aurora DSQL has no extensions. Change the column to `text`, and Full Load copies the value's text form. A `citext` column then compares case-sensitively. With CDC, `geometry` and `geography` need a setting on the source to keep [a large value an `UPDATE` leaves unchanged](06-limitations.md#large-values-an-update-leaves-unchanged). |
| Extension type: `hstore` | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | — | Change the column to `text`, which keeps the value's text form (`"color"=>"red"`). Or change it to `jsonb`, which holds the value as JSON (`{"color": "red"}`). |
| Extension types: pgvector `vector`, `halfvec`, `sparsevec`, and `cube` | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | Arrives NULL | Change the column to `jsonb` or `text` (`text` for `sparsevec`). CDC cannot carry it, whichever type you choose. |

#### Collations and unindexable columns

**Collations.** Every value migrates exactly, but Aurora DSQL compares text with the `C` collation
only. Text can therefore sort and compare differently after the move. Evaluation reports the
following:

- A column with another collation (`PG_COLLATION_DROPPED`).
- A database whose default collation is not `C` (`PG_DATABASE_COLLATION`).

**Columns Aurora DSQL cannot index.** These are `bytea`, `json`, `jsonb`, `interval` and
`time with time zone` columns, domains over them, and arrays (`BYTEA_KEY`, `PG_UNINDEXABLE_COLUMN`).

- **A primary key** that uses such a column makes the table fail to apply.
- **An index** over such a column is not created.

## 2.4 Findings reference

Look up a finding by its rule ID in the report. The tables list the findings you are most likely to
meet. The screen also names the objects and values involved and gives the full advice.

Each engine's tables are grouped by what the finding means for you:

| Group | Class in the report |
|---|---|
| Blocks the migration | **Unsupported** |
| Changes or refuses data | **Review needed** |
| Needs an application change before cut over | **Review needed** |

These findings are elsewhere:

- **Recommended** notes, and findings about a report that is incomplete, are in
  [Advice, and an incomplete report](#advice-and-an-incomplete-report).
- `SOURCE_TIME_ZONE`, `SQL_MODE`, `EXPLICIT_DEFAULTS_FOR_TIMESTAMP` and `AUTO_INCREMENT_STEP` are
  in [Source time zone and server settings](#source-time-zone-and-server-settings).

### Common findings and what to do

Read [Both engines](#both-engines), then [MySQL only](#mysql-only) or
[PostgreSQL only](#postgresql-only).

#### Both engines

**Blocks the migration** (Unsupported)

| Finding | What to do |
|---|---|
| No primary key (`NO_PRIMARY_KEY`) | Add one on the source. If the table has a unique key that you can promote, the finding names it. |
| Scheduled events (`EVENT_UNSUPPORTED`) | Not migrated. Move the schedule outside the database. For example, Amazon EventBridge Scheduler can start an AWS Lambda function that runs the event's SQL. |
| PostgreSQL materialized views and foreign tables (`PG_UNSUPPORTED_RELATION`) | Not migrated. Rebuild a materialized view as a table that a job refreshes. Move a foreign table's data access to the application. |
| A primary key on a column Aurora DSQL cannot index (`BYTEA_KEY`, `PG_UNINDEXABLE_COLUMN`) | Change a MySQL `BINARY(16)` key to `uuid` ([how](#others)). For another type, re-key the table on the source, for example on a text or hash form of the value. [§2.3](#23-type-mapping-reference) lists such types. For an index over one, see after this table. |
| Over an Aurora DSQL database limit (`TABLE_COUNT_LIMIT`, `SCHEMA_COUNT_LIMIT`, `VIEW_COUNT_LIMIT`) | The target would hold more than 1,000 tables, 1,000 schemas or 5,000 views, counting what it already holds. Split the migration across clusters. |
| Over a table limit (`TOO_MANY_COLUMNS`, `TOO_MANY_KEY_COLUMNS`) | The table has more than 255 columns, or a primary key over more than 8 columns. Change it on the source. |
| Names over 63 bytes that collide, on MySQL (`IDENTIFIER_LENGTH`, `NAME_COLLISION`) | The names have the same first 63 bytes. Rename them on the source. Two such columns make the table fail to apply. Two such tables or views are both left out. |
| A `.` inside a database or schema name (`DOTTED_SCHEMA_NAME`) | None of its tables and views can be migrated. Rename the database or schema on the source to a name without a `.`, or leave its tables and views out. The steps are after this table. |

**An index on a column Aurora DSQL cannot index** is **Review needed**, not Unsupported. The index is not
created. If it was `UNIQUE`, nothing enforces the uniqueness on Aurora DSQL.

**To rename a database or schema that contains a `.`**

- **MySQL** cannot rename a database, so move its contents. Create a new database, drop the tables'
  triggers, and move each table with `RENAME TABLE`. Then re-create the views and triggers in the
  new database.
- **PostgreSQL**: run `ALTER SCHEMA … RENAME TO …`.

**Changes or refuses data** (Review needed)

| Finding | What to do |
|---|---|
| A value over the 1 MiB limit (`OVERSIZED_LOB`) | Check sizes before the load ([How to use the report](#how-to-use-the-report), step 3). Full Load quarantines a row with such a value, and CDC dead-letters it. |
| A type Aurora DSQL lacks is changed (`PG_UNSUPPORTED_TYPE`, `ENUM_SET_TYPE`, `BIT_TYPE`, `YEAR_TYPE`, `SPATIAL_TYPE`, `PG_CHARACTER_LENGTH`) | The data migrates in another type, such as an array as `jsonb`. Adapt the application to the type in [§2.3](#23-type-mapping-reference). |
| Text compares differently (`CI_COLLATION`, `PG_COLLATION_DROPPED`, `PG_DATABASE_COLLATION`) | Aurora DSQL compares text by its bytes (the `C` collation). Review the queries and keys that depend on the source collation: see [case-insensitive collations](#strings-binary-and-structured) for MySQL. |

**Needs an application change before cut over** (Review needed)

| Finding | What to do |
|---|---|
| A dropped default (`DEFAULT_DROPPED`) | An `INSERT` that leaves the column out stores NULL, or is refused on a `NOT NULL` column. Have the application set the value, or add a default after you apply. |
| MySQL `ON UPDATE CURRENT_TIMESTAMP` (`ON_UPDATE_TIMESTAMP`) | An update no longer refreshes the timestamp. Have the application set it, or use a trigger. See after this table. |
| A generated column that becomes ordinary (`GENERATED_COLUMN`) | Nothing computes the value after cut over. Compute it in the application, or re-add the expression before you apply ([What the conversion does for you](#what-the-conversion-does-for-you)). |
| Source `CHECK` constraints (`CHECK_CONSTRAINT_DROPPED`) | They are not carried. After the load, re-add each one that Aurora DSQL accepts, with the statement in the conversion note. Or enforce the rule in the application. |
| A view the tool cannot reproduce (`VIEW_NOT_CONVERTED`, `VIEW_UNSUPPORTED_SQL`, `VIEW_REMODELLED_COLUMN`) | As converted, it would fail to apply or return different results. Edit its target DDL before you apply, or re-create it after the load. |
| Triggers, stored procedures and functions (`TRIGGER_UNSUPPORTED`, `PROC_PLPGSQL`) | Not migrated. Re-create the ones you need on the target ([Triggers and routines](#triggers-and-routines)). |
| Full-text, spatial, GIN or GiST indexes (`UNSUPPORTED_INDEX_TYPE`, `PG_INDEX_NOT_PRESERVED`) | Move these searches outside the database, for example to Amazon OpenSearch Service. |
| Expression indexes (`EXPRESSION_INDEX`) | Re-create the index after the load with `CREATE INDEX ASYNC`. |
| Too many indexes (`TOO_MANY_INDEXES`) | Keep at most 23 secondary indexes per table. |

**To refresh a timestamp with a trigger**, create a `BEFORE UPDATE` trigger that sets the column
(`NEW.col := CURRENT_TIMESTAMP`). Create it only after the data load, or at cut over for a CDC
migration. An earlier trigger overwrites the copied values.

#### MySQL only

**Changes or refuses data** (Review needed)

| Finding | What to do |
|---|---|
| `TINYINT(1)` becomes `boolean` (`TINYINT_BOOLEAN`) | A value other than 0 or 1 is refused. If the column holds other numbers, change its target type to `smallint` before you apply. |
| `TIME` used for durations (`TIME_TYPE`) | A value below 00:00:00 or above 24:00:00 is refused. For durations, change the column's target type to `interval` before you load. |
| Zero or invalid dates (`ZERO_DATES`) | Full Load and CDC write NULL, the column's default or `1970-01-01` instead ([§6.2](06-limitations.md#62-migration-process-limits)). Count such dates with the finding's queries, and correct them on the source before the load. |

**Needs an application change before cut over** (Review needed)

| Finding | What to do |
|---|---|
| Mixed-case names (`MIXED_CASE_IDENTIFIERS`) | Aurora DSQL reads an unquoted name in lower case, so an unquoted `CustomerId` finds nothing. Quote such names in the application's SQL, or see after this table. |
| A cascading foreign-key action under CDC (`FK_CASCADE_CDC_GAP`) | CDC does not replicate MySQL's cascades. See [MySQL cascades with CDC](#mysql-cascades-with-cdc). |

**To use lower-case names instead of quoting**, rename them on the source before Schema Conversion.
Never rename them on the target before cut over.

#### PostgreSQL only

**Blocks the migration** (Unsupported)

| Finding | What to do |
|---|---|
| Row-level security (`PG_ROW_LEVEL_SECURITY`) | Migrate as a user that reads every row, and enforce the policies in the application. See after this table. |
| A column type with no stand-in (`PG_UNSUPPORTED_TYPE`) | Change the column's target type before you apply, for example to `text`. [§2.3](#postgresql--aurora-dsql) names a type for each. |
| A user-defined aggregate or window function (`PROC_PLPGSQL`) | Aurora DSQL has none. Compute the value in a query with the built-in functions, or in the application. |
| A routine in a language other than SQL or PL/pgSQL (`PROC_PLPGSQL`) | Aurora DSQL refuses C, `internal`, PL/Perl, PL/Python, PL/v8 and any other language. Rewrite the routine in PL/pgSQL, or move its logic to the application. |

**Row-level security.** After cut over, every role that reaches the table reaches every row. The finding
lists the policies that the application must enforce instead.

During the migration, the migration user must read every row, or the load stops on that table. Such a
user is one of the following:

- A superuser.
- A role with `BYPASSRLS`.
- The table's owner, if the table is not `FORCE ROW LEVEL SECURITY`.

**Changes or refuses data** (Review needed)

| Finding | What to do |
|---|---|
| `numeric` with no precision (`PG_UNCONSTRAINED_NUMERIC`) | Stored as `numeric(18,6)`. If values have more than 6 decimal places or 12 integer digits, give the column an explicit `numeric(p,s)` before you apply. |
| A column CDC cannot carry (`CDC_UNCARRYABLE_COLUMN`) | With CDC, the value arrives NULL or altered, or the row is dead-lettered. Before you deploy CDC, change the column's type on the source, exclude it, or move the table with Full load only. |

**Needs an application change before cut over** (Review needed)

| Finding | What to do |
|---|---|
| A `serial` or identity column that is not the key (`NON_KEY_SEQUENCE`) | Nothing generates its value on the target. Have the application supply the value, or keep the generator. See after this table. |
| A sequence no column owns (`PG_STANDALONE_SEQUENCE`) | Create it before cut over with the finding's statement. At cut over, move it past the source's last value: the tool does not sync it ([§10.4](10-cut-over.md#move-the-sequences)). |
| A domain column (`PG_UNSUPPORTED_TYPE`) | Create each domain on Aurora DSQL before you apply, or change the column to its base type ([Domains](#domains)). |
| Rules Aurora DSQL cannot enforce as declared (`PG_EXCLUSION_CONSTRAINT`, `PG_TEMPORAL_KEY`, `PG_FK_PERIOD`) | An `EXCLUDE` constraint, a `WITHOUT OVERLAPS` key and a `FOREIGN KEY … PERIOD` are not enforced after cut over. Enforce the rule in the application, or change the design. |
| A `DEFERRABLE` primary or unique key (`PG_DEFERRABLE_KEY`) | Aurora DSQL checks the key at once and cannot defer the check. With CDC, a primary key can need a change on the source. See after this table. |
| An installed extension (`PG_EXTENSION_UNSUPPORTED`) | Aurora DSQL has no extensions. Replace the application's calls to it. `gen_random_uuid()` is built in. |
| A view holding `FOR SHARE` or `FOR NO KEY UPDATE` (`VIEW_ROW_LOCK_REWRITTEN`) | It is created with `FOR UPDATE`. Retry the whole transaction on `40001`. If a `FOR SHARE` only has to keep the row and its key in place, write `FOR KEY SHARE` in the view's target DDL. |
| A trigger that fires on `TRUNCATE`, or that is disabled or replica-only on the source (`TRIGGER_UNSUPPORTED`) | Rewrite it or leave it out. See [Triggers and routines](#triggers-and-routines). |

**A `serial` or identity column that is not the key.** An `INSERT` that leaves the column out is refused
(`23502`), or stores NULL if the column is nullable. To keep the generator instead:

1. Before you apply, declare the column `bigint GENERATED BY DEFAULT AS IDENTITY` in the target DDL.
   Its type cannot change later.
2. Before cut over, restart the identity past the loaded values.

**A `DEFERRABLE` primary or unique key** (`PG_DEFERRABLE_KEY`).

- **In the application:** a write that briefly gives two rows the same key value fails. Swapping or
  renumbering keys does this.
- **With CDC:** a `DEFERRABLE` primary key cannot be the `REPLICA IDENTITY`. A table left at
  `REPLICA IDENTITY DEFAULT` fails the prerequisite check. On the source, re-create the key
  `NOT DEFERRABLE`, or set `REPLICA IDENTITY FULL`.

**Before you load a large table with a `WITHOUT OVERLAPS` primary key**, add a btree index on its key
columns on the source.

#### Triggers and routines

Aurora DSQL supports triggers with a PL/pgSQL trigger function, and functions and procedures in SQL
and PL/pgSQL. The tool does not migrate them.

**To re-create triggers and routines**

1. Rewrite a MySQL trigger or routine in PL/pgSQL. You can usually re-create a PostgreSQL one from
   its definition.
2. Move to the application any logic that needs `EXCEPTION` blocks, explicit cursors or
   `RAISE LOG`/`DEBUG`. Aurora DSQL's PL/pgSQL has none of them. A `FOR … IN` query loop works.
3. Create each routine before anything calls it.
4. Create each trigger only after the data load, or at cut over after the final drain for a CDC
   migration. The copied rows already hold what the source trigger did. A trigger created earlier
   does it again ([§4.4](04-cdc-and-dsql-constraints.md#44-how-the-sink-handles-dsqls-constraints-in-the-data-path)).

A **Drop & reload**, or **Replace** in Schema Conversion, drops a table's triggers. The confirmation
names them with their definitions, so that you can re-create them afterwards.

**A PostgreSQL trigger that fires on `TRUNCATE`.** Aurora DSQL has no `TRUNCATE` and refuses such a
trigger.

- If the trigger only refuses `TRUNCATE`, it needs no replacement.
- If it also fires on other events, leave out `OR TRUNCATE`.
- To keep its logic, put that logic in a statement-level `DELETE` trigger (`FOR EACH STATEMENT`)
  with the same timing, `BEFORE` or `AFTER`.

A `DELETE` trigger does not behave exactly like a `TRUNCATE` one:

- The application deletes in transactions of at most 3,000 rows, so the trigger fires once per batch.
- A `DELETE` also fires the table's row-level `DELETE` triggers, which `TRUNCATE` did not.
- The trigger fires on every other `DELETE` too. Make its logic act only on the deletes that empty
  the table. For example, an `AFTER` trigger can check that the table is now empty. Or run that logic
  from the application, where it empties the table.

**A PostgreSQL trigger that is disabled or replica-only on the source.** Leave it out. It does not fire
for the application on the source.

- A replica-only trigger (`ENABLE REPLICA TRIGGER`) never fires on Aurora DSQL.
- To keep a disabled trigger for later, create it after the data load (at cut over for a CDC
  migration). A trigger is created enabled, so run `ALTER TABLE … DISABLE TRIGGER` right after it.
- You cannot create one that also fires on `TRUNCATE`.

#### Advice, and an incomplete report

**Advice only** (Recommended). The migration itself needs nothing from you, except where a row
names a CDC action.

| Finding | What it tells you |
|---|---|
| `AUTO_INCREMENT` | Aurora DSQL keeps generating the key ([Choose the primary-key strategy](#choose-the-primary-key-strategy)). If nothing will generate it there, the finding is **Review needed** instead. |
| `FK_PRESERVED` | The foreign keys are kept and applied after the load ([Foreign keys](#foreign-keys)). |
| `PARTITIONED_TABLE` | The partitions become one table, and no data is lost. With CDC, pause partition maintenance (drop, truncate, detach, attach) until cut over, because CDC cannot carry it. |
| `CDC_TOPIC_NAME` | CDC cannot stream the table because of its name. See after this table. |
| `MULTIPLE_DATABASES` (MySQL) | Each database becomes its own schema. Point the application at schema-qualified names, or set its `search_path`. |
| `NAME_COLLISION` (an index) | An index whose name another table, view or index of the schema uses is created as `<table>_<index>`. |
| `PG_FK_NOT_ENFORCED` (PostgreSQL 18) | The key is not created, because the source does not enforce it. You can have Aurora DSQL enforce it. See after this table. |

**To enforce a `NOT ENFORCED` key on Aurora DSQL**, add its
`ALTER TABLE … ADD CONSTRAINT … NOT VALID` to the table's target DDL. This is not possible for a key
declared with `PERIOD`.

**Table names CDC cannot stream.** A Full load only migration is not affected.
The finding means one of the following:

- The name holds a character other than an ASCII letter, a digit, `.`, `_` or `-`.
- The name differs from another table's only in a `.` against a `_`. CDC can stream only one of the
  two.

Rename the table on the source. Or leave it out of the CDC pipeline, and copy it in a Full load only
migration after its writes stop ([§6.2](06-limitations.md#62-migration-process-limits)).

**When the report is incomplete**, it says so. The tool neither assesses nor migrates an object that
Evaluation could not see.

| Finding | Cause | What to do |
|---|---|---|
| `SOURCE_VISIBILITY` (MySQL) | The migration user lacks `TRIGGER`, `EVENT` or `SHOW_ROUTINE`, so it cannot list those objects. | Grant what is missing, or review the objects as an administrator. `TRIGGER` and `EVENT` also allow changing those objects. |
| `VIEW_DEFINITION_UNREADABLE` (MySQL) | The migration user lacks `SHOW VIEW`. | Grant it, or review the views as an administrator. |
| `PG_CATALOG_UNREAD` (PostgreSQL) | A catalog read failed. | Grant what is missing, or run Evaluation again. |
| `CATALOG_CHANGED_DURING_READ` (both) | Tables disappeared while Evaluation read the catalog. | Run Evaluation again. |

### Source time zone and server settings

If your source runs in UTC, you can skip the time zone part of this section.

An Aurora DSQL session runs in UTC unless it sets another zone. The source's `DATETIME` columns
(`timestamp` on PostgreSQL) hold its local time as it was written. For example, at noon in Seoul the
source writes `12:00`, and `now()` on Aurora DSQL reads `03:00`.

When the source's zone is not UTC, Evaluation reports `SOURCE_TIME_ZONE` (**Review needed**) with the
columns and views involved.

**What the tool does.** Schema Conversion writes the source's zone into the defaults and the MySQL views
that read the clock:

- A `DATETIME` (`timestamp`) default becomes `DEFAULT (now() AT TIME ZONE 'Asia/Seoul')`.
- A MySQL view's `NOW()` reads that zone's clock.
- A PostgreSQL view is copied as it is, without the zone. The finding lists the views that read the
  clock. Review them.

**What you do.** Check whether the application relies on the session's zone. It does if it writes `NOW()`
or `CURRENT_DATE` into such a column, or compares the two. If so, do one of the following:

- Run `SET TIME ZONE 'Asia/Seoul'` on every new Aurora DSQL connection. For a fixed offset, run
  `SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE`. Do not write `'+09:00'` alone: PostgreSQL reads
  it as west of UTC.
- Name the zone in the application's SQL.

The Cut over step repeats the statement under *Before you repoint: set the session time zone*.

**If Evaluation cannot tell the zone**, an advisory item says so and the conversion assumes UTC. If
the source is not in UTC, edit those defaults in Schema Conversion and set the zone in the
application.

On a MySQL source, you can also change those defaults after the rows are loaded. The Cut over step
says how (`ALTER TABLE … ALTER COLUMN … SET DEFAULT`, which keeps the rows).

**Which zone it reads.** Evaluation reads the zone that an application session gets by default:

- **MySQL**: the GLOBAL `time_zone`, or the one that the parameter group's `init_connect` sets.
- **PostgreSQL**: the default `TimeZone`, including an `ALTER DATABASE` or `ALTER ROLE` default, but
  not the migration user's own.

**Other MySQL settings.** Each of these is a database-level **Review needed** item:

| Setting on the source | Finding | What it means on Aurora DSQL |
|---|---|---|
| `sql_mode` without `ONLY_FULL_GROUP_BY` | `SQL_MODE` | Outside the `GROUP BY` and the aggregates, Aurora DSQL accepts only columns of a table whose whole primary key is in the `GROUP BY`. It refuses a view or query that reads any other column there (`42803`). Evaluation flags such a view, and the Query Converter flags such a query. |
| `sql_mode` with `ANSI_QUOTES` or `PIPES_AS_CONCAT` | `SQL_MODE` | SQL that you paste into the Query Converter means something else. |
| `explicit_defaults_for_timestamp=OFF` | `EXPLICIT_DEFAULTS_FOR_TIMESTAMP` | MySQL stores the current time when you write NULL to a `NOT NULL` `TIMESTAMP` column. Aurora DSQL refuses that write. Have the application write the time, or leave the column out of the `INSERT`. |
| `auto_increment_increment` above 1 | `AUTO_INCREMENT_STEP` | The identity on Aurora DSQL steps by 1. Move any logic that relies on the step, such as key ranges per writer, into the application. |

A `sql_mode` that lets the source hold zero dates is reported as `ZERO_DATES`
([MySQL only](#mysql-only)).

## 2.5 AI assist (optional)

AI assist helps with the parts of the conversion that need a human decision. It is off by default
and runs only on Amazon Bedrock, with the tool's AWS credentials. Each call adds Bedrock cost and
some latency.

- Without AI assist, the workflow is the same.
- Nothing that AI assist writes reaches the target until you apply it.
- AI assist sees schema, DDL and errors. The tool removes row values from an error before it
  sends it ([§9.5](09-query-validation.md#95-the-ai-dba--your-app-wide-assistant)).

### Optional AI assist (Amazon Bedrock)

| Where | What you choose | What it does |
|---|---|---|
| Evaluation | The **Ask AI about this finding** icon beside a finding | Opens the **AI DBA** panel on that finding. |
| Schema Conversion | The AI icon beside a conversion warning, or **Ask AI DBA about converting this object** | Opens the AI DBA on that object. When a reply holds DDL, **Use as target DDL** copies it into the object's target DDL. Review and apply it like any edit. |
| Schema Conversion | **Ask AI DBA how to re-create these** | Says how to re-create each trigger, routine and event. |

**To turn on AI assist**

1. Allow the tool's AWS credentials to call `bedrock:InvokeModel` and
   `bedrock:InvokeModelWithResponseStream` on the model. On the AWS-hosted deployment, enable it in
   the stack ([Enable AI-assisted conversion (optional)](../../../deploy/REFERENCE.md#enable-ai-assisted-conversion-optional)).
2. On the **Connect** screen, expand **AI Assist** and turn on **Enable AI Assist**. There is no
   API-key field.
3. To change the model or Region, open **Bedrock settings**. The default model is
   `global.anthropic.claude-sonnet-5`.
4. Choose **Verify AI access**, which calls the model with these credentials.

The check tries a fallback model if Bedrock rejects the model as unavailable, or denies it for a
reason other than its agreement. If the fallback answers, the Model ID switches to it, and a warning
names both models.

#### If the model is not enabled for the account

Anthropic models on Bedrock need an AWS Marketplace agreement once per AWS account. Without it, the
AI DBA panel and the AI Assist status on Connect say *the configured model is not enabled for this
AWS account yet*. If the first-time use form is missing, they can say *not enabled or not available*
instead.

**To enable the model**

1. Have someone with AWS Marketplace permissions accept the model's agreement in the Amazon Bedrock
   console, and submit the form if it asks for one. The
   [reference](../../../deploy/REFERENCE.md#enable-ai-assisted-conversion-optional) has the commands.
2. Wait about 2 minutes, then run **Verify AI access** again.

In a new account, calls can succeed for up to about 15 minutes even without the agreement. If **Verify
AI access** passes in that time, the calls can still stop later.

---

| ← Previous | Next → |
| :--- | ---: |
| [1. Set up](01-setup.md) | [3. How Full Load works](03-full-load.md) |
