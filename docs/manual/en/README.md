# Aurora DSQL Migration Toolkit — User Manual (English)

_Language: **English** | [한국어](../ko/README.md) | [日本語](../ja/README.md)_

The Aurora DSQL Migration Toolkit is a web tool that migrates an Amazon RDS or Aurora database,
**MySQL or PostgreSQL**, to **Amazon Aurora DSQL**. It checks your schema, converts it, copies the
data, compares both sides, and guides you through the cut over. This manual is for the database
engineer who runs the migration. It does not assume that you know Aurora DSQL.

**Start with [Before you begin](00-before-you-begin.md)**, a checklist of what to know and decide
first. If the tool is not running yet, see [Set up](01-setup.md) to run it locally, or the
[deployment guide](../../../deploy/DEPLOYMENT.md) to run it on AWS. For the architecture, see the
[top-level README](../../../README.md).

**Topics**

- [The migration flow](#the-migration-flow)
- [Chapters](#chapters)
- [Aurora DSQL compared with MySQL and PostgreSQL](#aurora-dsql-compared-with-mysql-and-postgresql)
- [What the tool changes on your source](#what-the-tool-changes-on-your-source)
- [Conventions](#conventions)

## The migration flow

You first enter your source and target on the **Connect** screen. Then you work through five steps.

1. **Evaluation**: find out what moves as it is, what needs a decision, and what blocks the
   migration.
2. **Schema Conversion**: review the converted table definitions and apply them to Aurora DSQL.
3. **Data Migration**: copy the rows with a **Full Load**. Optionally, keep Aurora DSQL up to date
   with **change data capture (CDC)** while the application still writes to the source.
4. **Validation**: compare the source with Aurora DSQL.
5. **Cut over**: switch your application to Aurora DSQL. The tool shows the steps, and you do the
   switch.

## Chapters

The following tables list the chapters by what you want to do.

**Plan and run the migration**

| Chapter | What it covers |
|---|---|
| [0. Before you begin](00-before-you-begin.md) | The checklist to read first, and how to choose a migration type |
| [1. Set up](01-setup.md) | Run the tool, connect to the source and target, and prepare the source for CDC |
| [2. Evaluation and Schema Conversion](02-evaluation-and-schema-conversion.md) | Read the report, convert the schema, and look up data types and findings |
| [3. Full Load](03-full-load.md) | Copy the rows, load again, and fix rows that did not load |
| [4. CDC and DSQL constraints](04-cdc-and-dsql-constraints.md) | Start, watch and stop CDC, and handle dead letters and source schema changes |
| [5. Validation](05-validation.md) | Compare both sides, read the verdict, and repair a mismatch |
| [10. Cut over](10-cut-over.md) | Prepare, switch the application, and roll back |

**Look something up**

| Chapter | What it covers |
|---|---|
| [6. Limitations](06-limitations.md) | The limits of Aurora DSQL, the migration and the deployment, with what to do about each |
| [7. Performance and tuning](07-performance-and-tuning.md) | Make a load, Validation or CDC faster, and limit the load on the source |
| [8. Testing and verification](08-testing-and-verification.md) | What can go wrong with your data, and where you check it |
| [9. The Query Converter and the AI DBA](09-query-validation.md) | Optional: convert a single query from your source to Aurora DSQL, test it, and tune it with AI |
| [11. Customer FAQ](11-customer-faq.md) | Short answers to common questions |
| [12. Performance test results](12-performance-test-results.md) | Measured Full Load and CDC throughput |
| [13. Excluding tables and columns](13-excluding-tables-and-columns.md) | Leave tables or columns out of the migration |

## Aurora DSQL compared with MySQL and PostgreSQL

Aurora DSQL is a distributed database that is compatible with PostgreSQL. It is not a drop-in
replacement for Aurora MySQL or for Aurora PostgreSQL. A MySQL source needs its data types and SQL
converted. A PostgreSQL source needs fewer changes, but the same limits apply. The following table
lists the main differences.

| Topic | On Aurora DSQL |
|---|---|
| Sign-in | Short-lived AWS Identity and Access Management (IAM) tokens. There is no password. |
| Concurrent writes | Optimistic concurrency. A conflicting transaction fails with `40001`, and the application retries it. |
| Size limits | 3,000 rows per transaction, and 1 MiB per value. |
| Foreign keys | Supported. The tool migrates them. |
| Triggers, functions and procedures | Supported. The tool does not migrate them, so you create them again. |
| PL/pgSQL | No `EXCEPTION` blocks and no explicit cursors. |
| Scheduled events | Not supported. |

For the full list, see [Chapter 6](06-limitations.md).

## What the tool changes on your source

The tool never writes your source's data. A **Full load only** migration only reads. CDC needs a few
statements on the source. On MySQL, this can be one `FLUSH BINARY LOGS`, which needs the `RELOAD`
privilege. On PostgreSQL, it is a replication slot, a publication and sometimes a `REPLICA IDENTITY`
change.

For details, see [§1.1](01-setup.md#11-prerequisites).

## Conventions

- **Bold** text such as **Start Full Load** is a label on the screen.
- *Italic* text is a message or a longer text on the screen.
- `Code` is something you type, or a name in the database or in AWS.
- A reference such as §10.3 is a section number. The first number is the chapter.
- "Source" is your MySQL or PostgreSQL database. "Target" is your Aurora DSQL cluster.
