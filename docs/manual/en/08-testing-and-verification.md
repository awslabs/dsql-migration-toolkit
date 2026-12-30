# 8. Testing and verification

[User Manual](README.md) › 8. Testing and verification

_Language: **English** | [한국어](../ko/08-testing-and-verification.md) | [日本語](../ja/08-testing-and-verification.md)_

This chapter helps you judge whether your data can be lost or changed during a migration. It lists the
known risks, what the tool does about each one, and where you see the result. It also shows the results of
a test migration on AWS with data that was made to fail.

For proof about your own data, run **Validation** before you cut over ([Chapter 5](05-validation.md)).

**Topics**

- [8.1 Risks to your data, and where you check them](#81-risks-to-your-data-and-where-you-check-them)
- [8.2 Results of an end-to-end test](#82-results-of-an-end-to-end-test)
- [8.3 Get the same proof for your data](#83-get-the-same-proof-for-your-data)

## 8.1 Risks to your data, and where you check them

**When the tool cannot store a value correctly, it reports an error that you can fix.** It does not report
an incomplete load as a success. A few conversions do change a value and continue. They are listed under
[Values the tool changes](#values-the-tool-changes).

Most of the risks below apply to both source engines. The first column names the engine when only one is
affected.

### Values and types

The following table lists the risks from values and objects that Aurora DSQL cannot take as they are.

| Risk | What the tool does | Where you check |
|---|---|---|
| **A value over 1 MiB.** Aurora DSQL cannot store it. The limit for `text` and JSON applies after compression. | Full Load skips the row and records it (*quarantine*). CDC puts the change in the dead-letter queue (DLQ). The other rows continue. | Full Load error log, the CDC step's **Dead-letter queue** card, and Validation |
| **A value that does not fit its new type.** Examples from MySQL are `2` in a `TINYINT(1)` column, and a `TIME` below 00:00:00 or above 24:00:00. | Full Load stops that table and names the column. CDC dead-letters the change. | Full Load error log, **Dead-letter queue** card |
| **An object or type that Aurora DSQL does not have,** such as a MySQL FULLTEXT index or a PostgreSQL composite type. | Evaluation reports it before you load, with the recommended action. Some types are converted to another type, for example an array to `jsonb`. | **Evaluation** report |
| **Triggers and routines.** The tool does not migrate them. | Evaluation lists them. You create them again on Aurora DSQL. | **Evaluation** report |
| **A value that Full Load and CDC could store in different forms.** | Both paths write a value in the same form. | Validation, in **Row count + checksum** mode |

> [!IMPORTANT]
> A CDC change event over 4 MiB stops CDC for every table. Exclude a column that can hold such values before
> you deploy the CDC infrastructure ([§4.5](04-cdc-and-dsql-constraints.md#45-the-1-mib-per-value-limit-and-the-dlq)).

For the details, see [§2.3](02-evaluation-and-schema-conversion.md#23-type-mapping-reference) (types),
[§3.6](03-full-load.md#36-how-failures-are-isolated--and-the-one-that-isnt) (rows and tables that fail to
load) and [§4.5](04-cdc-and-dsql-constraints.md#45-the-1-mib-per-value-limit-and-the-dlq) (dead letters).

#### Values the tool changes

The tool stores these values in a changed form and continues:

- **MySQL dates such as `0000-00-00`.** Full Load and CDC write NULL, the column's default, or `1970-01-01`. The
  activity log has a warning for each table. CDC stops at a day that does not exist, such as `2024-02-31`
  ([§6.2](06-limitations.md#zero-and-invalid-mysql-dates)).
- **Two kinds of number are rounded without an error.** One is a `FLOAT` or `DOUBLE` value in a `numeric`
  column that keeps fewer decimal places. The other is a PostgreSQL `numeric` without a precision, in a
  default `numeric(18,6)` column
  ([§6.2](06-limitations.md#values-aurora-dsql-cannot-hold)).
- **A type that you chose can drop part of a value without an error,** such as the time of day in a `date`
  column.

### Load and write behavior

The following table lists the risks from table size, write conflicts and interruptions.

| Risk | What the tool does | Where you check |
|---|---|---|
| **A very large table.** An Aurora DSQL transaction holds at most 3,000 rows and 10 MiB, and runs at most 5 minutes. | Reads and writes the table in small batches. Memory use does not grow with the table. Validation also reads in small pages, with [some exceptions](05-validation.md#very-large-tables). | Full Load progress, Validation row counts |
| **A write conflict** (`40001`) or **a short Aurora DSQL outage** (`XX000`). | Runs the transaction again. A repeated write creates no duplicate row. If a Full Load batch runs out of attempts, its table fails and you can retry it. CDC keeps trying. | Full Load table status, CDC monitor |
| **An expired token or a closed connection.** Aurora DSQL closes every connection after 60 minutes. | Connects again with a new token and continues. | Nothing to check |
| **An interrupted load.** | **Retry unfinished tables** keeps the finished tables and loads the others again. It creates no duplicates. | Full Load progress after the retry |

### CDC and foreign keys

The following table lists the risks in a **Full load + CDC** migration, and with foreign keys.

| Risk | What the tool does | Where you check |
|---|---|---|
| **A gap or an overlap between Full Load and CDC.** | CDC starts from the *watermark*, the point in the change stream that the load recorded first. A change that is applied twice creates no duplicate. | Validation, **Missing** and **Extra** |
| **A unique value that another row still holds** (`23505`). | CDC holds the change for up to 5 minutes, until the other change frees the value. After that, it dead-letters the change ([§4.4](04-cdc-and-dsql-constraints.md#unique-indexes-besides-the-primary-key)). | Stream lag, **Dead-letter queue** card |
| **A source schema change while CDC runs.** CDC does not copy DDL. | Dead-letters the rows that no longer fit, and shows a notice. You make the same change on Aurora DSQL ([§4.2](04-cdc-and-dsql-constraints.md#42-cdc-replicates-data-not-schema--important)). | CDC step |
| **Foreign keys.** During the load and CDC, a child row can arrive before its parent. | Adds the keys after the data: after the load, or at cut over with CDC. Aurora DSQL then validates the rows. | Validation, **Check for orphan records** |
| **A source that changes during the migration.** Row counts then differ. | Shows whether the source changed after the load. On a PostgreSQL source it cannot tell. | Validation, **Source changes since the comparison** |

- **Keys that are not created.** A PostgreSQL key declared `NOT ENFORCED` or with `PERIOD` is not created on
  Aurora DSQL ([§6.2](06-limitations.md#foreign-keys)).
- **Cascaded changes on a MySQL source.** CDC does not receive the child rows that a `CASCADE` or `SET NULL`
  changed. They can become orphan rows. The orphan check, which is off by default, finds them
  ([§5.3](05-validation.md#53-the-orphan-check)).

## 8.2 Results of an end-to-end test

The complete migration was tested on AWS from both source engines: Schema Conversion, Full Load, CDC and
cut over. This section shows the MySQL run, from Amazon RDS for MySQL through Amazon MSK to Aurora DSQL.

**Every table that was expected to match did match, with no missing and no extra rows.** The values that
were made to fail were reported.

The PostgreSQL run used Amazon RDS and Aurora PostgreSQL as the source and kept the foreign keys. Most PostgreSQL types
exist on Aurora DSQL, so fewer of the type risks apply. The other risks in 8.1 are the same.

### What was tested

The test schema contained:

- **A chain of foreign keys** across a parent, a child and a LOB table.
- **Most MySQL types:** all integer types, `DECIMAL` up to (65,30), `FLOAT`, `DOUBLE`, `BIT`, `ENUM`, `SET`,
  `JSON`, all date and time types, all LOB types, and several collations.
- **Values made to fail:** a LOB value of about 1.5 MiB, and a `2` in a `TINYINT(1)` column. The `2` was in a
  separate table.

Writes to the source continued while the test ran. CDC started from the load's watermark. After CDC
caught up, every primary key was compared.

### Row comparison

| Table | Source rows | Target rows | Missing on target | Extra on target | Result |
|---|---|---|---|---|---|
| `typetest_parent` | 3,906 | 3,906 | 0 | 0 | **MATCH** |
| `typetest_child` | 3,785 | 3,785 | 0 | 0 | **MATCH** |
| `typetest_lob` | 2,309 | 2,309 | 0 | 0 | **MATCH** |

- **No loss and no duplicates.** Every source row arrived once, and every delete was applied.
- **The values matched.** The checksum compared the column values too. It leaves out MySQL `FLOAT`, `DOUBLE`
  and `JSON` columns, as in your own migration ([§5.1](05-validation.md#columns-the-checksum-leaves-out)).
- **The 1.5 MiB value was quarantined.** Its row was not on the target, and the error log gave its primary
  key.
- **The `TINYINT(1)` value stopped its table** with an error.

### Interrupted load

A load of about 1.8 million rows was stopped after about 10,000 rows, then continued. Only the unfinished
tables loaded again. Every table then had 0 missing and 0 extra rows, including one of 1.07 million rows.

### Unusual changes during CDC

These source changes gave the same rows on Aurora DSQL:

- A change of a primary key.
- An insert, a delete and a new insert of the same key, repeated.
- An insert and a delete in one transaction.
- Many updates of one row in a short time.
- A large insert of many rows in one commit.

A column was also added on the source while CDC ran. The row that used it went to the dead-letter queue, as
expected.

## 8.3 Get the same proof for your data

**To verify your own migration**

1. For the final check before cut over, stop writes to the source. With CDC, wait until all changes are applied
   ([Before you start](05-validation.md#before-you-start)).
2. Open **Validation**. Choose **Row count + checksum**, and keep **Reconcile every record** on.
3. To check foreign keys, turn on **Check for orphan records**.
4. Choose **Start validation**, and read the verdict ([Read the verdict](05-validation.md#read-the-verdict)).

Reconciliation covers tables with a single-column integer key. Other tables are compared by row count and
checksum.

You can also compare rows and keys from a shell, with `scripts/compare_rows.py` and
`scripts/cdc_consistency_check.py` ([`scripts/README.md`](../../../scripts/README.md)). These scripts do not
compare values. Use the **Validation** step to decide on cut over.

---

| ← Previous | Next → |
| :--- | ---: |
| [7. Performance, tuning, and why this design](07-performance-and-tuning.md) | [9. The Query Converter and the AI DBA](09-query-validation.md) |
