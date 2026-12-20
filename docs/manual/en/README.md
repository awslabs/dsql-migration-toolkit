# Aurora DSQL Migration Toolkit — User Manual (English)

_Language: **English** | [한국어](../ko/README.md) | [日本語](../ja/README.md)_

A guided manual for migrating an **Amazon RDS / Aurora MySQL or PostgreSQL**
database to **Amazon Aurora DSQL** with this tool. The tool supports **two source
engines — RDS / Aurora MySQL and RDS / Aurora PostgreSQL** — which you pick on the
**Connect** screen. It is written primarily for a **database operations
(DB Operation) practitioner who knows MySQL well and is about to start using
Aurora DSQL** — because of its distributed-database design, DSQL differs
considerably even from PostgreSQL, and this manual explains *how* the tool helps
you convert across those differences. PostgreSQL sources are **fully supported**
too, and the two paths differ: a MySQL source is a **heterogeneous** conversion,
while a PostgreSQL source → DSQL is **near-identity** (both speak the
PostgreSQL-16 wire).

> New to the project? Read the [top-level README](../../../README.md) for the
> architecture and AWS-services overview first; this manual is the task-oriented
> companion that walks you through actually running a migration.
>
> This manual assumes the tool is **already running** (locally or on AWS). If it
> isn't up yet, deploy it with [`deploy/DEPLOYMENT.md`](../../../deploy/DEPLOYMENT.md)
> first, then come back — [Set up](01-setup.md) also covers running locally.

## What this tool is

It is a **web tool** (and importable engine) that performs a **deterministic-first
migration**, and the path depends on the source engine: **MySQL sources** take the
**heterogeneous** MySQL → PostgreSQL-dialect → DSQL-constraints path; **PostgreSQL
sources** skip the dialect step and take a **near-identity** PostgreSQL-16 → DSQL
path (value pass-through, same wire, reduced only to DSQL's constraints and
unsupported types). A **MySQL source (and a PostgreSQL Full-Load-only migration)
is never written** — a MySQL Full load + CDC run on a source not running
`gtid_mode=ON` only issues one `FLUSH BINARY LOGS` right after recording CDC's start
point (it needs `RELOAD`; no data is written); the single exception that writes is
**PostgreSQL CDC**, where at the Full
Load consistency point the tool creates — and at teardown drops — a pgoutput
logical replication slot and a publication scoped to exactly the migrated tables;
it also sets `REPLICA IDENTITY FULL` on a re-keyed table and adds a table selected
after the Full Load to that publication (Full load + CDC, before CDC starts) —
autocommit, allowlisted, audited. These are the only writes the tool ever makes
to any source. The migration is a five-step guided flow, with **Connect** as the
preliminary step:

```
Connect → 1. Evaluation → 2. Schema Conversion → 3. Data Migration → 4. Validation → 5. Cut over
```

Data Migration is **Full Load** (the tool's own bulk loader) and, optionally,
streaming **CDC** (a separate, optional pipeline for near-zero-downtime cut-over).
The final step, **Cut over**, is the operational runbook for switching your
application to DSQL once Validation passes.

## Manual contents

| # | Chapter | What you'll learn |
|---|---|---|
| 0 | [Before you begin](00-before-you-begin.md) | The pre-flight checklist — the must-know facts (same-region only, read-only source — apart from PostgreSQL CDC's audited slot/publication, DSQL's omitted features, CDC is optional/billable) that shape your plan from step one. **Start here.** |
| 1 | [Set up](01-setup.md) | Prerequisites, how to run the tool (local or on AWS), how to connect to your source and target, and the source-side setup for CDC. |
| 2 | [Evaluation and Schema Conversion](02-evaluation-and-schema-conversion.md) | How the tool assesses what will/won't move to DSQL (AUTO / MANUAL / UNSUPPORTED, effort estimates, name conflicts) and converts + applies the schema. Includes the complete **MySQL → DSQL and PostgreSQL → DSQL type and constraint reference** (the PostgreSQL reference is near-identity, with DSQL-unsupported PG types — arrays, geometric, xml, money, bit/varbit, range/multirange, enum, composite, tsvector/tsquery, pgvector — flagged at Evaluation and Schema Conversion: a stand-in that keeps the value is MANUAL, a type with none is UNSUPPORTED). |
| 3 | [Full Load](03-full-load.md) | How the bulk snapshot load works: streaming export, batched idempotent load, the watermark, and how failures are isolated. |
| 4 | [CDC and DSQL constraints](04-cdc-and-dsql-constraints.md) | How streaming CDC works, the gapless Full Load → CDC handoff, and how DSQL's constraints (1 MiB values, OCC, IAM auth, deferred foreign-key apply) are handled in the data path. |
| 5 | [Validation](05-validation.md) | How the tool proves the target matches the source: row counts, checksums, full PK reconciliation, and live-source drift. |
| 6 | [Limitations](06-limitations.md) | The real, enforced limits you must plan around (DSQL constraints, single-region CDC, single-task control plane). |
| 7 | [Performance and tuning](07-performance-and-tuning.md) | What the tool does for you on Aurora DSQL (OCC retry, key ranges, hot-partition PKs, transaction envelope, async indexes, IAM tokens), how to tune Full Load / Validation / CDC parallelism — locally and on Fargate — how to keep the load on your source in check, and the live measurements behind it. |
| 8 | [Testing and verification](08-testing-and-verification.md) | For each situation in your data that can go wrong on Aurora DSQL (large tables, 1 MiB values, ambiguous types, OCC conflicts, long streams, the gapless hand-off, drift): what the tool does for you and where you check it — plus a 100% match from a real AWS run on deliberately tricky data. |
| 9 | [The Query Converter and the AI DBA](09-query-validation.md) | The optional Query Converter: convert a single query from your source to Aurora DSQL, test it read-only on the target (`EXPLAIN` / `EXPLAIN ANALYZE` + DPU cost), and have the **AI DBA** rewrite it for DSQL efficiency and prove the improvement by re-testing. |
| 10 | [Conclusion](10-conclusion.md) | When to use which path, a recommended end-to-end flow, and where to go next. |
| 11 | [Customer FAQ](11-customer-faq.md) | The questions customers ask most — Full Load, CDC, limitations, type mapping, validation, cut-over/rollback, and operations — each answered from the tool's actual behavior with links to the detail. |
| 12 | [Appendix: Performance test results](12-performance-test-results.md) | Measured Full Load and CDC throughput — the 16 vCPU runs from MySQL and PostgreSQL sources and what drives them — and how to reproduce the measurements. |
| 13 | [Excluding tables and columns](13-excluding-tables-and-columns.md) | The **Exclude tables & columns** rules popup: rule language, what cannot be excluded, how an excluded column becomes NULL on Aurora DSQL, changing exclusions later (Change & reload), the CDC capture list, Validation and Cut over. |

## A note for MySQL and PostgreSQL users about Aurora DSQL

Aurora DSQL is **not MySQL** and **not a drop-in Aurora MySQL replacement**. It
speaks the **PostgreSQL** wire protocol, authenticates with **short-lived IAM
tokens** (no password), is **distributed** (optimistic concurrency, not locks),
and intentionally omits features that don't scale horizontally — **a per-transaction
row limit, a 1 MiB per-value limit, and no event scheduler** (foreign keys,
triggers and PL/pgSQL functions and procedures, by contrast, **are supported**; the
tool migrates the foreign keys, and you re-create the triggers and routines). And even
though it speaks the PostgreSQL wire, it is **not a drop-in Aurora PostgreSQL
replacement either**: it is a constrained, distributed PostgreSQL that adds IAM-token
auth and those same per-transaction / per-value limits, and whose PL/pgSQL has no
`EXCEPTION` blocks or explicit cursors — so PostgreSQL users can't
treat it as vanilla Aurora PostgreSQL. (These DSQL differences apply regardless of
the source engine.) This manual calls out each of these where it matters and shows
what the tool does about it, so you don't have to learn DSQL's rules the hard way.
