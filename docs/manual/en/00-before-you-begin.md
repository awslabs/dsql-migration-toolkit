# 0. Before you begin

[User Manual](README.md) › 0. Before you begin

_Language: **English** | [한국어](../ko/00-before-you-begin.md) | [日本語](../ja/00-before-you-begin.md)_

Go through this checklist before you start a migration. Each item says what to have ready or what
to decide, and links to the details.

**Topics**

- [Source, target and access](#source-target-and-access)
- [Your schema](#your-schema)
- [Choose a migration type](#choose-a-migration-type)
- [If you use CDC](#if-you-use-cdc)
- [The tool itself](#the-tool-itself)

## Source, target and access

- [ ] **The source version is supported.** You can migrate from RDS for MySQL or Aurora MySQL 5.7,
      8.0 and 8.4, and from RDS for PostgreSQL or Aurora PostgreSQL 13 to 18.
      → [§1.1](01-setup.md#11-prerequisites)

- [ ] **The source, the target and the tool are in the same AWS Region.** Cross-Region migration is
      not supported. → [§6.2](06-limitations.md#62-migration-process-limits)

- [ ] **You have a source user that can read.** It signs in with a user name and password, typed in
      or read from AWS Secrets Manager. IAM authentication to the source is not supported.
      → [§1.5](01-setup.md#15-connect-to-your-source-and-target)

- [ ] **You have an Aurora DSQL cluster and an AWS identity that can connect to it.** You enter the
      cluster endpoint. Aurora DSQL has no password: the tool uses short-lived IAM tokens.
      → [§1.1](01-setup.md#11-prerequisites)

- [ ] **You can enter the connection details again.** The tool keeps passwords only in memory, for
      the session. After a restart, you enter them again. If you type a source password and deploy
      CDC, the tool also stores it in an AWS Secrets Manager secret, because CDC reads it there.
      → [§1.5](01-setup.md#15-connect-to-your-source-and-target)

**What the tool changes on the source.** Without CDC, nothing. With CDC, it depends on the engine:

- **MySQL, Full load + CDC:** when `gtid_mode` is not `ON`, the tool runs one `FLUSH BINARY LOGS`.
  The source user needs the `RELOAD` privilege for it.
- **PostgreSQL CDC:** the tool creates a replication slot and a publication, and drops them when you
  delete the CDC infrastructure. It sets `REPLICA IDENTITY FULL` on a table whose CDC key you
  changed. It adds a table that you select after the Full Load to the publication.

## Your schema

You do not have to search for these yourself. **Evaluation** grades each object **Automatic**,
**Review needed** or **Unsupported**, and says what to do. Before you load data, do the following
([Chapter 2](02-evaluation-and-schema-conversion.md)):

- Resolve every **Unsupported** item (for example, a table without a primary key).
- Decide every **Review needed** item (for example, a trigger, a spatial column, or a large LOB/JSON
  column).

Also check the following:

- [ ] **Every table has a primary key**, on one or more columns. This is a requirement of the tool.
      Aurora DSQL itself can create a table without one, but Full Load refuses it. Add a key before
      you load.
      → [§6.1](06-limitations.md#61-aurora-dsql-feature-limits-your-schema-must-fit-these)

- [ ] **No value is larger than 1 MiB.** Aurora DSQL refuses it, unless it is text or JSON that
      compresses below 1 MiB. Check the sizes first, then store the value elsewhere or exclude the
      column.
      → [§13.5](13-excluding-tables-and-columns.md#135-oversized-lob-candidates-and-check-sizes)

- [ ] **Your application writes at most 3,000 rows per transaction, and retries conflicts.** Aurora
      DSQL refuses a larger transaction. It takes no locks, so a conflicting transaction fails with
      `40001` and the application must run it again.
      → [§6.1](06-limitations.md#61-aurora-dsql-feature-limits-your-schema-must-fit-these)

- [ ] **You have a plan for triggers, functions and procedures.** Aurora DSQL supports them in
      PL/pgSQL, but the tool does not migrate them. Create a trigger only after the data load (at cut
      over for a CDC migration).
      → [§2.4](02-evaluation-and-schema-conversion.md#triggers-and-routines)

- [ ] **You have a plan for scheduled events and spatial columns.** Aurora DSQL has no event
      scheduler and no spatial types.
      → [§6.1](06-limitations.md#61-aurora-dsql-feature-limits-your-schema-must-fit-these)

- [ ] **You know when to apply foreign keys.** The tool keeps them, and you apply them after the
      data load, or at cut over for a CDC migration.
      → [§2.2](02-evaluation-and-schema-conversion.md#foreign-keys)

For a **PostgreSQL source**, also check the following:

- [ ] **Column types.** Aurora DSQL cannot store some PostgreSQL types. Most are converted to one
      that holds the same data, for you to review: an array becomes `jsonb`, `money` becomes
      `numeric`, and an `enum` becomes `text`. A composite type or an extension type such as pgvector
      has no replacement. Create a domain on Aurora DSQL yourself, before its tables.
      → [§2.3](02-evaluation-and-schema-conversion.md#postgresql--aurora-dsql)

- [ ] **Row-level security.** Aurora DSQL does not have it, so move the rule into the application.
      The source user must be able to read every row. It must own the table, have `BYPASSRLS`, or be
      a superuser. Owning the table is not enough with `FORCE ROW LEVEL SECURITY`. If the user cannot
      read every row, Full Load and Validation stop.
      → [Chapter 2](02-evaluation-and-schema-conversion.md)

## Choose a migration type

- [ ] **You have chosen a migration type.** If your application can stop writing for the whole load
      and validation, use **Full load only**. It is simpler and cheaper. Use CDC when writes can stop
      only briefly.

The following table compares the migration types.

| Migration type | Use it when | Writes stop for | Extra infrastructure |
|---|---|---|---|
| **Full load only** | A maintenance window is acceptable. | The whole load and validation | None |
| **Full load + CDC** | The database is large, or the application can stop only briefly. | The last changes, the final checks and the switch | Amazon MSK, MSK Connect and, if needed, a NAT gateway |
| **CDC only** | The target is already loaded, and you need to start or resume CDC. | As for Full load + CDC | As for Full load + CDC |

> [!WARNING]
> The CDC infrastructure costs money until you delete it.

- [ ] **You have chosen it before the load.** If you might need CDC, choose **Full load + CDC** from
      the start.

You can start CDC after a Full load only run, but with these costs:

- **PostgreSQL:** on a new CDC stack, CDC first copies every selected table again.
- **MySQL:** CDC starts from the point that the Full Load recorded. That point is not exact unless
  `gtid_mode` is `ON`. If the CDC stack has already streamed, you must delete it and deploy it again.

For the steps, see
[Start CDC after a Full load only run](04-cdc-and-dsql-constraints.md#start-cdc-after-a-full-load-only-run).

## If you use CDC

- [ ] **The source is prepared.** Until the settings that the following table lists are in place, the
      prerequisite checks block CDC. → [§1.6](01-setup.md#16-prepare-the-source-for-cdc)

| Source | What CDC needs |
|---|---|
| MySQL | Binary logging in `ROW` format with full row images, and a user with replication privileges |
| PostgreSQL | `wal_level=logical` (on RDS and Aurora, set `rds.logical_replication` to `1`), a user that can replicate, the cluster's **writer** endpoint, and a usable `REPLICA IDENTITY` on every table |

On RDS and Aurora, you change these with a parameter group, not with `SET GLOBAL` or a
configuration file. For the PostgreSQL `REPLICA IDENTITY`, `FULL` works for any table except, on
PostgreSQL 18, one with a generated column.

- [ ] **On MySQL, the binary logs are kept long enough.** Set the retention with
      `mysql.rds_set_configuration`. The checks only warn about a short retention, but CDC can lose
      changes when a log is deleted before CDC reads it.
      → [§1.6](01-setup.md#16-prepare-the-source-for-cdc)

- [ ] **Your team does not change the schema during the migration.** **CDC replicates data, not
      schema.** If a source table does change, make the same change on Aurora DSQL yourself:
  - For an added or renamed column, use **Fix target schema…**.
  - For a column that now allows NULL, run `ALTER TABLE … ALTER COLUMN … DROP NOT NULL`.
  - For a changed type or key, stop CDC and create the table again.

  Some changes cause no error, so run Validation afterward.
  → [§4.2](04-cdc-and-dsql-constraints.md#42-cdc-replicates-data-not-schema--important)

## The tool itself

- [ ] **On AWS, you have chosen where it runs.** The usual choice is one ECS Fargate task,
      with its state in Amazon S3. The other choice is a single EC2 host, for an account that cannot
      use containers. You open both on your own machine through Session Manager. On ECS Fargate you
      can use a load balancer instead, with an Amazon Cognito sign-in if it is open to the internet.
      → [§1.3](01-setup.md#13-run-the-tool-on-aws-ecs-fargate),
      [§1.4](01-setup.md#14-run-on-a-single-ec2-host-from-source)

- [ ] **You have decided whether to use AI assist.** It is optional and off by default. It uses only
      Amazon Bedrock with your AWS credentials, and the model must be enabled for your account. It
      only gives suggestions for you to review, and it is never in the path of your migration data.
      → [§2.5](02-evaluation-and-schema-conversion.md#25-ai-assist-optional)

---

| ← Previous | Next → |
| :--- | ---: |
| [User Manual](README.md) | [1. Set up](01-setup.md) |
