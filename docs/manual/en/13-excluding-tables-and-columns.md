# 13. Excluding tables and columns

[User Manual](README.md) › 13. Excluding tables and columns

_Language: **English** | [한국어](../ko/13-excluding-tables-and-columns.md) | [日本語](../ja/13-excluding-tables-and-columns.md)_

You can keep tables and columns out of the migration. Typical examples are personal data,
tables you no longer need, and columns whose values are too large for Aurora DSQL.

You write short text rules in the **Exclude tables & columns** popup on the **Data
Migration** step. The rules work the same way for every migration type. Decide on them before
the first Full Load, because a later change drops and reloads tables.

**Topics**

- [13.1 What excluding does](#131-what-excluding-does)
- [13.2 The Exclude tables & columns popup](#132-the-exclude-tables--columns-popup)
- [13.3 Rule language reference](#133-rule-language-reference)
- [13.4 What cannot be excluded, and the warnings](#134-what-cannot-be-excluded-and-the-warnings)
- [13.5 Oversized LOB candidates and Check sizes](#135-oversized-lob-candidates-and-check-sizes)
- [13.6 What happens on Aurora DSQL](#136-what-happens-on-aurora-dsql)
- [13.7 Changing exclusions later](#137-changing-exclusions-later)
- [13.8 The CDC capture list](#138-the-cdc-capture-list)
- [13.9 Validation and Cut over](#139-validation-and-cut-over)
- [13.10 Limits](#1310-limits)

## 13.1 What excluding does

An excluded **table** is not migrated. An excluded **column** still exists on Aurora DSQL,
but every row the tool writes holds **NULL** there.

| | Excluding a table | Excluding a column |
|---|---|---|
| Rule | `exclude table shop.audit_log` | `exclude shop.users.ssn` |
| Full Load and CDC | The table is unselected in the table list, the same as unticking it. It is not loaded, and CDC does not capture it. | The table still migrates. The tool never writes this column's source values to Aurora DSQL. |
| On Aurora DSQL | The table is left as is and **never dropped**. If it already exists, it keeps its rows. | The column stays in the table. Before the first row is written, it is made nullable with no DEFAULT ([§13.6](#136-what-happens-on-aurora-dsql)). |
| Validation | Not compared. | Rows are compared as usual. The column is not value-compared, but Validation proves that it is NULL ([§13.9](#139-validation-and-cut-over)). |

Before you exclude anything, know the following:

- **The column holds NULL, not its DEFAULT.**
- **A NOT NULL column can be excluded**, even one with no DEFAULT. The tool drops the NOT NULL first. Aurora DSQL cannot
  add it back in place, so the column stays nullable after the migration.
- **Saving changes nothing on Aurora DSQL.** The changes run later, with a Full Load, Start CDC
  or Change & reload. Each of these shows them to you first.
- **Some columns cannot be excluded**, such as key columns
  ([§13.4](#134-what-cannot-be-excluded-and-the-warnings)).
- **The rules lock after a Full Load, and once a CDC stack is deployed.** The CDC stack is the
  CDC infrastructure that the tool deploys. To change locked rules, see
  [§13.7](#137-changing-exclusions-later).

This chapter also uses these terms:

| Term | Meaning |
|---|---|
| Quarantined row | A row that the Full Load could not write. It is kept out of Aurora DSQL and listed with its reason. |
| Dead letter | A change that CDC could not apply. It is set aside and listed on the CDC step. |
| Watermark | The position in the source's change stream that the Full Load recorded. CDC starts from it ([§3.5](03-full-load.md#35-the-watermark--the-bridge-to-cdc)). |
| A number such as (23502) | The error code (SQLSTATE) that Aurora DSQL returns. |

## 13.2 The Exclude tables & columns popup

### Write and save rules

**To exclude tables or columns**

1. On the **Data Migration** step, under **Tables to migrate**, choose **Exclude tables &
   columns...**.
2. Enter one rule per line, for example `exclude shop.users.ssn`. The **?** icon shows
   examples, and [§13.3](#133-rule-language-reference) describes the language.
3. Check the preview under the editor. It updates shortly after you stop typing.
4. Correct each line that the preview reports as an error. Where a one-click fix exists,
   the preview shows it.
5. To see every item in one table, choose **Review all N items**. You can filter it by
   **All**, **Excluded**, **Blocked** or **Warning**.
6. Choose **Save**. The rules and the table selection are stored with the session.

To discard your edit, choose **Cancel**. Esc and a click outside the popup do not close it.

The preview shows the following:

| Part of the preview | What it tells you |
|---|---|
| Line results | What the rule on each line matches. See the example below. |
| **Result** | The tables your rules unselect, the columns "migrated as NULL", and each refused column with its reason. |
| **Oversized-LOB candidates** | Columns that can exceed Aurora DSQL's value limit ([§13.5](#135-oversized-lob-candidates-and-check-sizes)). |
| **Changes to Aurora DSQL** | The exact `ALTER` statements that will run ([§13.6](#136-what-happens-on-aurora-dsql)). |
| **CDC capture list** | For CDC migration types, the list that CDC receives ([§13.8](#138-the-cdc-capture-list)). |

This is a line result for the rule on line 3:

```
L3  matches 4 columns - 1 kept by include on L5 - 2 blocked (primary key, computed)
```

The rule matches four columns, but only one is excluded. The `include` rule on line 5 keeps one,
and the tool refuses two ([§13.4](#134-what-cannot-be-excluded-and-the-warnings)).

### Why Save is disabled

**Save** is disabled until you correct each of these problems:

| Problem | What to do |
|---|---|
| A syntax error | Correct the line, or use its fix. |
| A name that matches nothing | Use a suggested name, or delete the line. |
| A source column is missing from the Aurora DSQL table and is not excluded | Add the column back in Schema Conversion, or use the fix that adds its `exclude` line. See [the 42703 section](#a-source-column-missing-from-the-aurora-dsql-table-42703). |
| A rule changes which tables migrate while the table set is locked | See [§13.7](#137-changing-exclusions-later). |
| A column rule matches a table whose name contains `:` | Exclude the whole table, or keep its columns. |
| The CDC capture list is over 4,096 bytes | Exclude fewer columns ([§13.8](#138-the-cdc-capture-list)). |
| The rules leave no table selected | Keep at least one table. |

Save is also refused if the exclusions changed after you opened the popup. For example, you
changed them in another browser tab, or a run started. Your text is kept. Copy it, then close
the popup and open it again.

### Read the status line

A status line beside the button shows what is excluded now, for example `Nothing excluded`
or `Rules exclude 2 tables, 5 columns`. Tables you unticked yourself are not counted.

These status lines need your attention:

| Status line | Meaning | What to do |
|---|---|---|
| `... excluded - locked` | You can no longer edit the rules directly. | See [§13.7](#137-changing-exclusions-later). |
| `Your rules now ... - review` | The source schema changed, and your rules now match other items. For example, a new column matches a wildcard. | Open the popup and choose **Save** to accept the new result. It is **never applied by itself**. |
| `N saved exclusions no longer apply. Starting is blocked until you review them.` | A saved entry is refused, or names something the source no longer has. | Choose **Review** ([§13.4](#saved-exclusions-that-no-longer-apply)). |

A second line appears when selected tables have columns that can exceed Aurora DSQL's value
limit ([§13.5](#135-oversized-lob-candidates-and-check-sizes)). It becomes a warning once a size check (**Check sizes** or the prerequisite checks)
finds such a value.

### When the popup is read-only

When the exclusions are locked, the popup shows the cause, the remedy and the saved rules. For a
deployed CDC stack, it also shows the capture list. It can offer two buttons:

- **Change & reload** changes the rules and reloads the affected tables
  ([§13.7](#change--reload)).
- **Change migration type** scrolls to the migration type selector. It does not switch the
  type for you.

## 13.3 Rule language reference

### Rule forms

| Line | Meaning |
|---|---|
| `exclude table schema.table` | Leave the table out of the migration. |
| `exclude schema.table.column` | Migrate the column as NULL. |
| `exclude type:name[,name...]` | Exclude every column of these **source** data types. |
| `include ...` | Keep the matching items. It takes any of the three forms above and cancels a matching `exclude`. |
| `# ...` | A comment, on its own line or after a rule. Blank lines are ignored. |

On a MySQL source, `schema` is the database name.

This example is for a MySQL source:

```
# Personal data: never copy these values
exclude *.*.ssn
exclude shop.*.password_hash
exclude shop.customers.date_of_birth

# Large objects that can exceed Aurora DSQL's per-value limit
exclude type:longtext,longblob
include shop.pages.body        # page bodies are small: keep them

# Tables this migration does not need
exclude table shop.audit_*
exclude table shop."tmp import"
```

This example is for a PostgreSQL source:

```
exclude public.users.national_id
exclude type:bytea,jsonb
include public.settings.preferences
```

Remove the lines that do not apply to your schema, because a line that matches nothing is
an error.

### Syntax rules

| Topic | Rule |
|---|---|
| Case | Names are case-sensitive: `shop.Users` does not match `shop.users`. The keywords `exclude`, `include`, `table` and `type:` are not. |
| Name parts | A column rule has three parts. A table rule needs the word `table`. |
| Lists | One rule per line. A comma list is allowed only after `type:`, without spaces: `type:longtext,longblob`. |
| Wildcard | `*` matches any characters, including none, **within one name part**. It never crosses a `.`. |
| Other characters | `_`, `%` and `?` are ordinary characters. A quoted `"*"` is a literal asterisk. Type names take no wildcard. |
| Quoting | Use double quotes around a name part that contains a space, `.`, `,`, `*`, `#` or `"`. Write `"` inside the quotes as `""`. |

These wildcard rules are valid:

- `exclude table shop.audit_*` matches every table in `shop` that starts with `audit_`.
- `exclude shop.*.password_hash` matches that column in every `shop` table.
- `exclude *.*.ssn` matches every `ssn` column.

These names need quotes:

```
exclude "my schema"."order.items".notes
exclude shop.reviews."say ""hi"""
```

A name that contains a line break cannot be written as a rule. Exclude its table, or change
the target DDL in Schema Conversion.

### How rules combine

- **Include wins, whatever the line order.** If an `include` and an `exclude` match the
  same item, the item is kept. AWS DMS selection rules work differently. For example, these two
  lines exclude every `longtext` column except `shop.pages.body`:

  ```
  exclude type:longtext
  include shop.pages.body
  ```

- **Tables and columns are separate.** `include table` cancels only table rules. A column or
  `type:` include cancels only column rules.
- **Column rules act only on selected tables.** A line that matches only unselected tables
  is marked `only unselected tables`.
- **Deleting a table rule selects its tables again.** A table that you unticked yourself
  stays unticked.
- **A table rule wins over a tick.** If you tick a table that a rule unselected, your next
  Save unselects it again. To keep the table, change the rule.

### Type names

A `type:` rule matches the **source** column type without its length or precision:

| Source | Name to use | Examples |
|---|---|---|
| MySQL | The base type in lower case, up to the first `(` or space | `int unsigned` → `int`; `decimal(10,2) unsigned` → `decimal`; `varchar(255)` → `varchar` |
| PostgreSQL | The full type name as PostgreSQL prints it, without the length. Quote a name with spaces, and keep `[]`. | `numeric(10,2)` → `numeric`; `character varying(40)` → `"character varying"`; `integer[]` |

You can also write the length (`type:varchar(255)` means `type:varchar`) or another case
(`type:TEXT` finds `text`). Aliases do not match. For example, on PostgreSQL `type:varchar`
does not match `character varying`, but the error suggests the correct name.

## 13.4 What cannot be excluded, and the warnings

### Columns that are refused

The preview lists a refused column as `(not excluded)`. You can still save the other rules,
and the refused column migrates normally.

| Column | Shown as | Why it is refused |
|---|---|---|
| A source primary-key column | primary key | The tool needs it to read, de-duplicate and replicate rows. |
| A target primary-key column chosen in Schema Conversion, such as the leading column of a composite key | target key | The load reads it for every row, and CDC needs it to write and delete each row by that key. |
| A column that a preserved foreign key of a selected table references | referenced by a foreign key | Every child row would become an orphan, and the foreign key could not be added. |
| A preserved `GENERATED ... STORED` column, or an identity column outside the primary key | computed | Aurora DSQL computes it, and the tool never writes it. |
| A PostgreSQL column whose domain, or a domain it is built on, is `NOT NULL` | NOT NULL domain | The domain refuses the NULL, so every row would fail (23502). To exclude the column, first change its type in Schema Conversion's target DDL to the type its domain is built on. |

### Warnings

You can save a rule that has a warning. The Start dialogs repeat only the first two
warnings. Change & reload shows all of them for the tables it reloads.

| If the excluded column... | What happens |
|---|---|
| is NOT NULL on Aurora DSQL | NOT NULL is dropped, and the column stays nullable after cut over. Only a later Drop & reload of the table restores it. |
| has a DEFAULT | The DEFAULT is dropped for the migration. You restore it at Cut over, for new rows only ([§13.9](#restore-the-dropped-defaults)). |
| is the child column of a preserved foreign key | Its relationship to the parent is not migrated, because NULL passes the foreign key. A `MATCH FULL` key can fail (see below). |
| is in a UNIQUE constraint or index | Uniqueness is not enforced for the migrated rows, because they are all NULL. A `NULLS NOT DISTINCT` index can fail (see below). |
| is used by a generated column that is kept | The generated column is computed from NULL and differs from the source. If it is NOT NULL and its result is NULL, every row is rejected (23502). |
| is mentioned by a view (text match) | The view reads NULL. |

Two cases make rows or constraints fail:

- **A `MATCH FULL` foreign key over more than one column refuses a partly NULL key.** The
  key's validation fails on the migrated rows, and Cut over holds **I've cut over to DSQL**. Later writes
  that leave only this column NULL are refused (23503). Do one of the following:
  - Exclude every column of the key.
  - Keep this column.
  - Remove `MATCH FULL`, or the key, from the target script.
- **A `NULLS NOT DISTINCT` index (PostgreSQL 15+) treats NULLs as equal.** Migrated rows
  that share the index's other columns are rejected after the first (23505). Keep the
  column, or remove `NULLS NOT DISTINCT` from the index in the target script.

The tool does **not** detect a `CHECK` constraint that rejects NULL. Such a table fails at
load (23514).

### Effects of excluding a table

- **Foreign keys.** A selected child table can have a foreign key to the excluded table. The
  result depends on what Aurora DSQL holds when the tool applies foreign keys:
  - The key is applied if every referenced row is there.
  - The key is skipped if a referenced row is missing.
  - The key is not applied if the excluded table does not exist there.
- **Views.** A view that reads the table returns no rows if the table is empty on Aurora
  DSQL.
- **Column rules.** Column rules on the table have no effect.

### A source column missing from the Aurora DSQL table (42703)

This happens when you delete a column from the target DDL in Schema Conversion but do not
exclude it.

The tool then holds **Start Full Load**, **Deploy CDC infrastructure** and **Start
CDC** with "shop.t.c is not in your Aurora DSQL table; ...". Without this check, every load
batch of the table would fail, and every CDC change to it would become a dead letter.

Do one of the following:

- Add the column back to the target DDL in Schema Conversion.
- Exclude the column. The popup offers the line, but never adds it by itself.

### Saved exclusions that no longer apply

A saved exclusion stops applying when the tool now refuses the column, or when the source no
longer has it. The effect depends on whether data has moved:

- **Before any data has moved**, the tool holds **Start Full Load**, **Deploy CDC
  infrastructure** and **Attach**. The message is "N saved column exclusions no longer apply:
  ...". Remove the entries in the popup.
- **After data has moved**, nothing is held. The tool reports what each entry does:

| Entry | Reported as |
|---|---|
| A key column | "is still migrated" |
| A computed column | "already omitted" |
| A column a foreign key references, or one whose domain is `NOT NULL` | "stays excluded, but: ..." |

### Prerequisite checks

The prerequisite checks take your exclusions into account:

- `TARGET_COLUMNS_LOADABLE` accepts an excluded NOT NULL column with no DEFAULT.
- On PostgreSQL, `COLUMN_REPLICABLE` skips excluded columns, except a `money` column that [stops
  CDC](06-limitations.md#money-values). Excluding that column does not help.
- If you change the exclusions after the checks ran, a note says that the results describe
  the earlier set. It does not block you. A table that you add after the checks does block,
  so run the checks again.

## 13.5 Oversized LOB candidates and Check sizes

Aurora DSQL limits the size of one value to 1 MiB for most types
([§4.5](04-cdc-and-dsql-constraints.md#45-the-1-mib-per-value-limit-and-the-dlq)). If you
exclude a column that holds larger values, its rows still migrate and the column is NULL.

If you do not exclude it, the Full Load quarantines each row with a larger value. After about 1,000
quarantined rows, the table fails. CDC cannot apply such a row either.

### Find and exclude oversized columns

**To exclude columns that hold oversized values**

1. In the popup, expand **Oversized-LOB candidates (N)**. It lists the columns whose type
   can hold a value over the limit.
2. Choose **Check sizes** to measure the columns on the current page (up to 25).
3. For a column that you want to exclude, choose **+ add rule**. To add every column found
   over the limit, choose **+ add rules for the N over the limit**.
4. Choose **Save**.

If an `include` line keeps the column, the row shows a button for that line instead, for
example **Go to L5**. A column that cannot be excluded shows its reason.

> [!NOTE]
> Check sizes reads the source. It runs one query per column. Each query stops at the first
> value over the limit, and runs for at most 15 seconds. The popup shows the worst case
> before you start. **Cancel** stops after the current column.

### Read the results

The list is based on the column type, so a listed column may hold only small values. A
`longtext` column, for example, may never hold more than a few kilobytes.

The popup measures nothing until you ask, but it shows a result that the prerequisite checks
already have.

| Result | Meaning |
|---|---|
| **Over the limit found** | At least one value is over the limit. For text and JSON types, the value may still fit (see below). |
| **No value over the limit** | Every value was checked, and none is over the limit. |
| **Not determined** | The read failed, took longer than 15 seconds, or was cancelled. This is not a pass. |

Consider the following when you read a result:

- **Compression.** Aurora DSQL applies the limit to the compressed size for text and JSON
  types, but Check sizes measures uncompressed bytes. The limit on `bytea` applies to the
  uncompressed size.
- **Target type.** Each column is judged against the limit of its applied target type. A
  column that you changed to `varchar` in Schema Conversion is judged by the `varchar` limit.
- **MySQL character sets.** A text column that is not `utf8mb4` is measured in its own
  character set. Aurora DSQL stores UTF-8, which can be larger.
- **PostgreSQL inheritance.** A parent table (`INHERITS`) is measured over its own rows
  only. A value in a child table counts only for that child
  ([§6.1](06-limitations.md#61-aurora-dsql-feature-limits-your-schema-must-fit-these)).

### Which columns are listed

- **MySQL:** `mediumtext`, `longtext`, `mediumblob`, `longblob`, `json`.
- **PostgreSQL:** `text`, `bytea`, `json`, `jsonb`, `character varying` or `bpchar` with no
  length, or a domain over one of these. A column that a CHECK limits to a fixed set of
  literals is not listed.

These are the columns that Evaluation flags `OVERSIZED_LOB`, except two kinds that cannot be
excluded:

- A primary-key column.
- A column whose domain is `NOT NULL`, unless you gave it another type in Schema Conversion's
  target DDL. The prerequisite checks still measure its values.

The section does not highlight the following types, which can also exceed the limit. You can
still exclude them with a rule:

- MySQL spatial columns
- PostgreSQL arrays, `xml`, `tsvector` and geometric types
- Large `varchar(n)` or `char(n)` columns that hold multi-byte text

Check sizes also does not check whether a whole row is over 2 MiB.

## 13.6 What happens on Aurora DSQL

### Changes before the first row

Before the tool writes a table's first row, it makes each excluded column nullable with no
DEFAULT:

```sql
-- shop.users.ssn: NOT NULL, no DEFAULT
ALTER TABLE "shop"."users" ALTER COLUMN "ssn" DROP NOT NULL
-- shop.users.status: NOT NULL DEFAULT 'active'
ALTER TABLE "shop"."users" ALTER COLUMN "status" DROP NOT NULL
ALTER TABLE "shop"."users" ALTER COLUMN "status" DROP DEFAULT
```

The tool records each DEFAULT before it drops it, so that you can restore it at Cut over.
The record belongs to the Aurora DSQL target, not to your session. A new session on the same
cluster and database still sees it.

If the record cannot be read, the tool changes nothing:

- The Start Full Load dialog disables Start and offers **Retry**.
- Start CDC is blocked.

### What the Start Full Load dialog shows

When exclusions apply, the dialog shows the following before you confirm:

- "N columns in M tables will load as NULL", with the list under **show columns**.
- "Aurora DSQL changes before loading: ...", with the exact statements under **show
  statements**.
- The tables that must be dropped and reloaded, with the reason for each.
- How many tables your rules leave out.

The **Start migration** or **Re-run migration** button in the page header opens the same dialog
when the migration type has a Full Load step. While tables are not loaded, that button is **Retry
unfinished tables (N)** instead.

With CDC only, there is no Full Load step. The header button then refuses to run while
exclusions apply. To start that run, switch the migration type to Full load + CDC.

### Tables that already hold rows

**Append** keeps the rows that are already on Aurora DSQL, so it cannot turn their values into
NULL. The dialog therefore **forces Drop & reload** for these tables:

- A table that holds rows loaded with a different exclusion set, or with none recorded.
- A table in which you include a previously excluded column again, over rows that hold NULL.
- A table that the tool recreated but did not finish.

> [!WARNING]
> Drop & reload permanently deletes the table's rows on Aurora DSQL and loads them again
> from the source. The table, and any view dropped with it, also loses its triggers. Nothing
> re-creates them.

Forced tables appear in a red box without an Append choice. The confirm button reads **Drop N
tables, recreate and load**. A retry with the same exclusions is never forced.

If the dialog cannot read Aurora DSQL, it warns you and forces nothing. A table that needs Drop
& reload then fails with "needs Drop & reload: ...". Its rows are not mixed.

While CDC streams, no Full Load runs at all
([§3.5](03-full-load.md#35-the-watermark--the-bridge-to-cdc)).

### What Start CDC changes

Start CDC makes the same changes **before it creates or changes any connector**. After a Full
Load with the same exclusions, nothing is left to change. The CDC-only Start dialog lists the
changes under "Aurora DSQL changes when CDC starts: ...".

- **If a change fails, Start CDC stops** with "Start CDC blocked: ...". No connector is
  touched. Correct the cause and start again.
- **Start CDC drops a restored DEFAULT again.** Restore DEFAULTs only after your last Start
  CDC.
- **Rows that were on Aurora DSQL before CDC started keep their values** in an excluded
  column, because CDC never writes that column. The CDC-only Start dialog names those tables,
  and Validation reports them ([§13.9](#139-validation-and-cut-over)).

## 13.7 Changing exclusions later

### Why the set locks

Two things lock the exclusions:

- **Data has moved.** A direct change to the rules would leave some rows with NULL and others
  with values.
- **A CDC stack is deployed.** The stack keeps the exclusions it was deployed with. **Stop CDC
  does not unlock them.** You must delete the stack.

To change locked exclusions, find your situation in one of the next two tables.

**Without a CDC stack**

| Situation | How to change the exclusions |
|---|---|
| No Full Load has run | Edit the rules and save. Nothing is locked. |
| A Full Load ran (Full load only or Full load + CDC) | Use [Change & reload](#change--reload). To change only which tables migrate, see the two table-set sections below. |
| A Full Load ran, then you switched to CDC only | Switch the type to Full load + CDC and use Change & reload there. Then continue with CDC. |
| A Full Load ran, but its job record is gone | Use **Start over**. |

**With a CDC stack**

| Situation | How to change the exclusions |
|---|---|
| The stack is being created | Wait until it is created. Then use the row below that matches. |
| The stack is being deleted | Wait until it is deleted (2–5 minutes). |
| A Full Load ran | Follow [the procedure below](#change-exclusions-when-a-cdc-stack-exists). |
| No Full Load ran, Full load + CDC | Delete the stack, change the rules, deploy again and Start Full Load. If CDC already streamed, choose to drop and recreate the tables in the Start Full Load dialog. |
| No Full Load ran, CDC only | Read [the cost](#the-cost-of-deleting-a-cdc-only-stack) first. Then delete the stack, change the rules, deploy again and Start CDC. After CDC has streamed, you can change only the column rules. |
| A Full Load ran, but its job record is gone | Delete the stack, then use **Start over**. |

If CDC streams, choose **Stop CDC** before you delete the stack. Full load only has no CDC
step, so switch to Full load + CDC to delete a stack.

### Change exclusions when a CDC stack exists

**To change exclusions after a Full Load with a CDC stack**

1. If CDC streams, choose **Stop CDC** on the CDC step.
2. Choose **Delete CDC infrastructure** and wait until the deletion finishes.
3. For CDC only, switch the migration type to Full load + CDC.
4. Change the rules with [Change & reload](#change--reload).
5. Deploy the CDC infrastructure again.
6. Start CDC as described in the next section.

There is one shortcut. In Full load + CDC, before CDC has ever started, you can tick or untick
tables in the table list without deleting the stack.

### Starting CDC again after a delete

#### MySQL source

Start CDC on **Automatic** begins again from the Full Load watermark. Change & reload keeps that
watermark. Two conditions apply:

- **The source must still have the binary log since that load.** Start CDC warns you if it was
  purged.
- **The definition of each captured table must be unchanged since that load.** If one changed,
  Start CDC refuses. Do one of the following
  ([Chapter 6](06-limitations.md#source-schema-changes-while-cdc-runs)):
  - Re-run Full Load for all tables with **Drop & reload**.
  - Choose **Manual** and fetch the current position.

#### PostgreSQL source

Deleting the stack drops the replication slot and the publication. After a Full Load, Start CDC
can therefore no longer resume from that load's slot. In the Start CDC dialog, choose
**"Re-snapshot every table instead"**.

If the dialog does not offer that choice, it shows why:

| Refusal | What to do |
|---|---|
| A captured table has inheritance child tables ([§4.3](04-cdc-and-dsql-constraints.md)) | Re-run Full Load with **Drop & reload**, then Start CDC. For CDC only, switch the type to Full load + CDC first. |
| CDC cannot use the existing slot of that name | Drop that slot, or use a different CDC stack name. Then Re-run Full Load with **Drop & reload** and Start CDC. For CDC only, just Start CDC again. |

If the deletion cannot drop the slot or the publication, it still completes. Its log gives the
statements to run on the source. Run them, because an undropped slot keeps WAL on the source.

If the slot could not be dropped, the tool also keeps the source-credentials secret that it
created. You need those credentials to drop the slot. After the slot is gone, delete the secret
yourself.

### The cost of deleting a CDC-only stack

Deleting the stack also deletes its stream position:

- **MySQL.** The next Start CDC on **Automatic** begins at the source's current position.
  Changes between the last one applied on Aurora DSQL and that position are **not** replicated.
  To copy them, see the procedure below.
- **PostgreSQL.** The next Start CDC snapshots the captured tables again. A row that the
  source deleted in the meantime stays on Aurora DSQL.

Rows already on Aurora DSQL keep their values in newly excluded columns.

**To copy the missed MySQL changes**

1. Delete the stack and switch the migration type to Full load + CDC.
2. Run the Full Load. Choose to drop and recreate the tables that hold rows.
3. Deploy the new stack and Start CDC.

Run the load before the first Start CDC on this stack. After the stack has streamed, a new
start point needs another delete and deploy.

### Change & reload

Change & reload saves the rules, then drops and reloads only the tables whose excluded
columns change.

> [!WARNING]
> The rows of those tables on Aurora DSQL are permanently deleted, then loaded again from
> the source. The tables, and any views dropped with them, also lose their triggers. Nothing
> re-creates them.

**To change exclusions and reload**

1. Open **Exclude tables & columns...** and choose **Change & reload**.
2. Edit the rules. You can always change column rules. For table rules, see the table-set
   sections below.
3. Check the list of tables to drop. For each table, it shows:
   - The column changes: `+ c (NULL)` for a newly excluded column, `- c` for one no longer
     excluded.
   - An estimate of the rows to read again: "~N rows re-read (estimate)".
   - The warnings and the `ALTER` statements.
4. Choose **Drop & reload** *table* or **Drop & reload N tables**. The reload starts at once,
   with no further dialog.

If no table's excluded columns change, nothing is dropped and the button reads **Save**.

Change & reload is available when the Full Load is recorded and no CDC stack exists. It is
disabled in these cases, and the popup shows the reason:

- A Full Load runs, foreign keys are being applied, or Cut over restores DEFAULTs. Wait until
  it finishes.
- The app restarted. Verify the connections again on the Connect step.

### Changing the table set after a Full Load (Full load only)

Tick or untick tables in the table list, or use a table rule in Change & reload. This works
while no other operation runs and no CDC stack exists.

| Action | What happens |
|---|---|
| **Untick a table** | It stays as is on Aurora DSQL. This migration no longer loads or validates it. If a table rule unselects it, the tool also forgets its excluded columns. |
| **Tick a table that is not loaded yet** | The Full Load step says how many tables are not loaded. Choose **Retry unfinished tables** to load the table. Loaded tables are kept. Run the prerequisite checks again if the tool asks. |
| **Tick a table that is already loaded** | It is kept as is. To load it again, use **Reload specific tables**. If a rule had unselected it, its column rules do not apply until you use Change & reload. |

After you add a table:

- **Foreign keys.** When the table is loaded, apply foreign keys again if the card asks. Keys already in place are
  kept. If you only untick tables after a complete pass, you do not need to apply them again.
- **Validation.** Run Validation again after the table is loaded. Cut over waits for it,
  unless you turn off the table's chip under **Objects to validate**.

#### Switching to a CDC type afterward

You can switch the type at once if you only unticked tables and CDC has never started for this
migration.

The type is locked if you added a table, or if you changed the table set after CDC had started.
To unlock it, undo that change or do the following.

**To switch to a CDC type after you changed the table set**

1. Choose **Re-run Full Load** with **Drop & reload**. CDC then starts from the new watermark.
   Do not use *Append*: it misses the updates and deletes made on the source since the earlier
   load.
2. Switch the migration type.
3. If a CDC stack that has streamed still exists, choose **Delete CDC infrastructure** on the
   CDC step and deploy it again. A stack that has streamed only continues from where it
   stopped, never from a newer start point.
4. Start CDC.

### Changing the table set after a Full Load (Full load + CDC)

You can change which tables migrate **until CDC starts for the first time**:

- Tick or untick tables in the table list.
- Without a CDC stack, you can also use a table rule in Change & reload.
- For CDC only, first switch the migration type to Full load + CDC.

After CDC has started, even if you stopped it since, the table set is fixed. To change it, use
**Start over**.

| Action | What happens |
|---|---|
| **Untick a table** | It stays as is on Aurora DSQL. This migration no longer loads, captures or validates it. |
| **Untick a table that failed to load** | It no longer holds the Full Load step. |
| **Untick a MySQL table that the Full Load read in parts** (with parallel readers) | Not possible until you reload it with one reader, before CDC starts. See [§3.8](03-full-load.md#38-parallel-loading). |
| **Tick a table that is not loaded** | You load it first, and CDC then captures it. See the procedure below. |
| **Tick a table that an exclude table rule unselected** | Refused, and a lock icon marks the table. Delete the rule in Change & reload instead. |
| **Tick or load a table after the CDC infrastructure is deployed** | Its Kafka topic gets the default partition count of the infrastructure. |

The table list can also be locked for one of these reasons:

| Reason | What to do |
|---|---|
| The tool is still reading the CDC state, or an operation runs | Wait until it finishes. |
| The CDC state cannot be read | Correct the AWS access shown on the CDC step and choose **Re-check CDC state**. |
| The CDC infrastructure failed to create | Delete it on the CDC step first. |

#### Add a table before CDC starts

**To add a table that the Full Load did not load**

1. Tick the table in the table list.
2. Run the prerequisite checks again if the tool asks.
3. On the Full Load step, choose **Retry unfinished tables**. The tool checks that CDC can
   capture the table with no gap, and then loads it. Loaded tables are kept.
4. If the table is not loaded, read the reason in its row and correct it.
5. Start CDC when every table is loaded. Start CDC, Validation and Cut over wait until then.

> [!WARNING]
> The table must be empty on Aurora DSQL. If it holds rows, the load drops and reloads it.

**On a MySQL source**, the table must meet these conditions:

- The binary log since the Full Load must still exist.
- The table's definition must be unchanged since the Full Load.
- The Full Load must have recorded that definition. There is no record if an earlier version of
  the tool ran the load, or if you converted the table after the load.

If the definition changed or has no record, choose **Re-run all tables** with **Drop &
reload**, or untick the table.

**On a PostgreSQL source**, the table must meet these conditions:

- The source user must own the table and the publication.
- The table and each of its partitions must have a usable `REPLICA IDENTITY`:
  - `DEFAULT`, with a valid primary key that is not `DEFERRABLE`.
  - `USING INDEX`, with a valid unique index.
  - `FULL`.
- A re-keyed table, whose primary key you changed in Schema Conversion, must use `FULL`. On
  PostgreSQL 18, a re-keyed table with a generated column is refused. Set it back to **Keep
  source PK** in Schema Conversion ([Chapter 6](06-limitations.md#postgresql-specifics)).

The tool adds the table to CDC's publication, without its inheritance children. It waits for the
transactions that are already open to finish, then copies the table.

If you used **Delete CDC infrastructure** on PostgreSQL, the publication is gone. Choose
**Re-run all tables** with **Drop & reload** instead.

**After the load**, check the following:

- **CDC captures the table only if no row was quarantined.** Correct the source values or
  exclude the column, then retry the load. Change & reload does not drop such a table. It
  saves the column rules, and the next load applies them.
- **CDC may repeat changes that the copy already holds.** The table still ends up the same as
  the source. A change that briefly conflicts on a unique index can become a dead letter. Cut
  over then waits for a CHECKSUM validation.

**To reload the whole set instead**, choose **Re-run Full Load** with **Drop & reload**. CDC
starts from the new watermark. Do not use *Append*, because it keeps rows as they were loaded
before. On PostgreSQL, the `REPLICA IDENTITY` conditions above apply to each table the run adds.

#### Tables that CDC cannot capture

You can load these tables, but CDC refuses to start while they are selected. The Full Load
step warns you before the load.

You can untick such a table here, but not one the Full Load read in parts. An unticked table
stays on Aurora DSQL as loaded. After writes to it stop, copy it again in a Full load only
migration.

| Table | What CDC does | What to do |
|---|---|---|
| **More tables than one CDC pipeline captures** (about 80-160, see [Chapter 6](06-limitations.md#62-migration-process-limits)) | Deploy CDC infrastructure and Start CDC refuse the capture. | Untick tables until the rest fit. |
| **A table whose name CDC cannot stream**, such as a name with a space or `$` (see [Chapter 6](06-limitations.md#62-migration-process-limits)) | Deploy CDC infrastructure and Start CDC refuse the table. | Untick it. For a name with a `.`, see below the table. |
| **A PostgreSQL table with an `inet`, `cidr`, `macaddr` or `macaddr8` column, on CDC infrastructure deployed by a version before 0.1.592** (see [Chapter 6](06-limitations.md#postgresql-specifics)) | Start CDC and Retry CDC refuse the capture (*This CDC infrastructure cannot stream network-address columns*). | **Delete CDC infrastructure** and deploy it again. After a load, [this has a cost](#starting-cdc-again-after-a-delete). Or untick the table, or exclude the column. |

For a name that contains a `.`:

- **In a table name.** A `.` in a table name works on CDC infrastructure deployed by version
  0.1.589 or later. On older infrastructure, delete it and deploy again.
- **Two names that differ only in a `.` against a `_`**, such as `v2.users` and `v2_users`.
  Untick one of the two tables.
- **In a database or schema name.** A `.` in a database or schema name is not supported at any
  step, including the load.

### From a quarantine or a dead letter

You often find out which column to exclude only after data has moved. Two buttons open the
popup with the rule prepared.

**To exclude a column that caused quarantined rows**

1. On the Full Load step, choose **Exclude column & reload** for the table. Change & reload
   opens with one `exclude` line for each column that the reason names. The lines are not saved
   yet.
2. If no line was added, the database did not name the column. Pick it in the
   **Oversized-LOB candidates** section with **+ add rule**.
3. If the popup points to an `include` line, for example **Go to L5**, edit or delete that
   line.
4. Confirm the reload. For a table that CDC does not capture yet, choose **Save**, then load
   the table with **Retry unfinished tables**.

If a CDC stack still holds the exclusions, the popup opens read-only. It keeps the lines as
[pending lines](#pending-lines).

If the column cannot be excluded, for example a primary key, give it a type that holds the
value in Schema Conversion. Then reload the table.

**To exclude a column that caused dead letters**

1. In the dead-letter list on the CDC step, choose **Exclude column…**. The tool records the
   rule as a [pending line](#pending-lines) and opens the popup.
2. Follow [Change exclusions when a CDC stack exists](#change-exclusions-when-a-cdc-stack-exists).
   Without a Full Load, use the "No Full Load ran" rows under
   [Why the set locks](#why-the-set-locks).

#### Pending lines

A **pending line** is a rule that waits until you can edit the rules again. It excludes nothing
by itself. The read-only popup shows it like this:

```
Pending: "exclude ..." (from ...) will be added when the rules can be edited again.
```

The line appears in the editor the next time you can edit the rules. It takes effect when you
save.

## 13.8 The CDC capture list

The capture list names the columns that CDC leaves out when it reads the source. An excluded
column therefore never enters the change stream. The list covers only the tables CDC captures.
It also contains the generated columns that Aurora DSQL computes.

The tool sends the list to the CDC stack as the `ColumnExcludeList` parameter.

You can see the list in these places:

- **The popup**: **CDC capture list (B of 4,096 bytes)**.
- **The Deploy CDC infrastructure dialog**: "Excluded: N tables, M columns. They are fixed once
  deployed: changing them later needs Delete CDC infrastructure."
- **The CDC step**: **What CDC receives**. If the deployed list and your session's list
  differ, it shows both.

When a name contains a `.`, two columns can have the same full name. For example, `a.b.c` can be
column `c` of table `a.b`, or column `b.c` of table `a`. CDC cannot tell them apart, so
excluding one also drops the other. Deploy CDC infrastructure and Start CDC warn you. Rename one
column, or exclude both.

### The 4,096-byte limit

CloudFormation limits one parameter value to 4,096 bytes.

| Cause | Effect | What to do |
|---|---|---|
| Too many excluded columns | **Save**, Deploy CDC infrastructure and Start CDC are held. For Full load + CDC, Start Full Load is held too. | Exclude fewer columns in the tables CDC captures. |
| Generated columns alone exceed the limit | Deploy CDC infrastructure and Start CDC refuse. Save and Start Full Load still work. | Capture fewer tables, or use Full load only. |

### Columns the source adds or renames

The list holds the column names from when you saved the rules. CDC therefore still captures a
column in these cases:

- The source adds a column that a rule would match.
- The source renames an excluded column.

Every insert and update that carries the column then becomes a dead letter (42703). **Fix target
schema…** does not add the column, because that would copy the data your rule keeps out.

**To keep the column out**

1. Choose **Stop CDC**, then **Delete CDC infrastructure**.
2. Run the Evaluation step again, so that the rules see the column.
3. For a renamed column, change the rule to match the new name. A wildcard that still matches
   other tables reports no error, so check it yourself.
4. For a renamed column in Full load + CDC, drop the old column on Aurora DSQL
   (`ALTER TABLE … DROP COLUMN …`). The dialog shows the statement. The old column holds only
   NULLs or the values your rule keeps out.
5. Save the rules. For Full load + CDC, use [Change & reload](#change--reload), which creates
   the column on Aurora DSQL as NULL.
6. Deploy again and Start CDC
   ([Starting CDC again after a delete](#starting-cdc-again-after-a-delete)).

To replicate the new column instead, follow the same steps, but change the rule so that it no
longer matches the column.

### Attaching a stack that excludes columns

A new session can attach a CDC stack that excludes columns. The tool then adds those columns to
your rules, marked `# adopted from <stack>`. It does so only if it can read the list exactly.

If your session's exclusions differ from those of a stack that has streamed, Start CDC and
Retry CDC refuse to run. For Full load + CDC, Start Full Load refuses too. The message names
both sets.

## 13.9 Validation and Cut over

### Validation proves the excluded columns are NULL

While Validation counts a table's rows on Aurora DSQL, it also counts the rows that hold a
value in an excluded column. The **Excluded** column of each table shows `NULL` or `N non-NULL`. If
this check fails, the result is *Not determined*, and the table's verdict does not change.

The meaning of a value in an excluded column depends on the migration:

| Migration | Result | What to do |
|---|---|---|
| A Full Load ran | The table is **not matched**, and cut over is blocked: "Excluded columns hold values: reload those tables with Drop & reload". | Reload the table with **Drop & reload**. See the first procedure below. |
| CDC only, onto a target that already held rows | A warning: "Excluded columns hold values from before CDC started". | Nothing, if the values may stay. Otherwise, see the second procedure below. |

**To clear values after a Full Load**

1. If the Full Load's job record is gone, use **Start over** instead of these steps.
2. If CDC streams, choose **Stop CDC**.
3. For CDC only, switch the migration type to Full load + CDC.
4. Reload the table with **Drop & reload**. *Append* keeps the values.

**To clear values from before CDC started**

1. Delete the CDC infrastructure and deploy it again.
2. Switch the migration type to Full load + CDC.
3. Run the Full Load with **Drop & reload** for the table, then Start CDC.

### Restore the dropped DEFAULTs

The Cut over step shows **Excluded-column DEFAULTs restored: n of m**, with the exact
statements, for example:

```sql
ALTER TABLE "shop"."users" ALTER COLUMN "status" SET DEFAULT ('active'::text)
```

**To restore the DEFAULTs**

1. For a CDC migration, stop writes on the source and wait until CDC has drained.
2. Select "I have frozen source writes, both CDC connectors are running, and CDC has
   drained". The tool does not check this for you, so select it only when it is true.
3. Choose **Restore DEFAULTs**.
4. Under **Needs your decision**, read the reason for each remaining column. Choose
   **Restore**, or run the statement yourself if there is no button.

> [!WARNING]
> Restore only after your last Start CDC and after CDC has drained. If a connector still
> copies or replays rows, those rows get the DEFAULT instead of NULL.

Consider the following:

- **A restored DEFAULT applies to new rows only.** Migrated rows stay NULL.
- **NOT NULL is not restored.** The step lists the columns that stay nullable.
- **Some DEFAULTs need your decision**, for example when:
  - The column is no longer excluded.
  - The table is no longer selected.
  - The table's DDL in Schema Conversion changed.
- **A DEFAULT that someone changed since is left as it is.**
- **You can cut over without restoring.** A warning above "I've cut over to DSQL" reminds you.
- **A restore does not run** while a Full Load, a Start CDC or a stack change is in progress.
- **Every Start CDC clears the confirmation.** Select it again before you restore.

If the record of dropped DEFAULTs cannot be read, choose **Check again**.

## 13.10 Limits

- **Some names do not work in rules.** You cannot exclude a column of a table whose name
  contains `:`, or write a name that contains a line break. Exclude the whole table instead.
- **CDC slows down briefly when you alter a table it streams.** After you restore a DEFAULT,
  CDC writes its next batch for that table one row at a time. No row is lost or dead-lettered.
- **Column exclusion was tested live on a MySQL source (Aurora MySQL 8.0.42) only.** Try one
  table first in these cases, and check that Validation reports its excluded columns as NULL:
  - The source is PostgreSQL.
  - A name contains a `.` or a comma, or has a space at its edge.

---

| ← Previous | Next → |
| :--- | ---: |
| [Appendix: Performance test results](12-performance-test-results.md) | [User Manual](README.md) |
