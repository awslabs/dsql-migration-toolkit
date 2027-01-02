# Aurora DSQL Migration Toolkit

_Language: **English** | [한국어](README.ko.md) | [日本語](README.ja.md)_

A web tool that migrates Amazon RDS / Aurora **MySQL** or **PostgreSQL** to **Amazon
Aurora DSQL**, a distributed, PostgreSQL-compatible database. It assesses the schema,
converts what converts deterministically, loads the data, optionally keeps it in sync
(CDC), validates the result, and shows clearly what needs your own work.

> **Start here:** the [**Customer FAQ**](docs/manual/en/11-customer-faq.md) says what to
> plan for; the [**User Manual**](docs/manual/README.md) walks through each step.

## How it works

`Connect → Evaluation → Schema Conversion → Data Migration → Validation → Cut over`

| Step | What it does |
| --- | --- |
| Connect | Takes the source and target connection details; credentials stay in memory only. |
| 1. Evaluation | Classifies every source object (`AUTO` / `MANUAL` / `UNSUPPORTED`) with effort estimates. |
| 2. Schema Conversion | Shows source and converted DDL side by side and applies what you approve. |
| 3. Data Migration | Runs a resumable **Full Load** of a consistent snapshot, then optional **CDC** (continuous replication). |
| 4. Validation | Compares row counts, checksums and primary keys, and reports drift. |
| 5. Cut over | A runbook for switching your application; the tool does not switch it for you. |

**Measured, not guaranteed:** on a 16 vCPU Fargate task, a Full Load from an Aurora `db.r8g.16xlarge`
source ran at about 205,000 rows/s for one PostgreSQL table of 150M rows, and about 193,000 rows/s
for 16 MySQL tables of 20M rows in parallel ([conditions and results](docs/manual/en/12-performance-test-results.md)).

<details>
<summary><b>Screenshot</b></summary>

<img src="docs/images/demo-ui.png" alt="The tool's UI — the guided five-step migration workflow" width="720">

</details>

## Architecture

<p align="center">
  <img src="docs/images/architecture-aws-simple.png" alt="Architecture diagram" width="720">
</p>

- **The app runs in your own AWS account** (or on your machine) as one Python process.
- **CDC is a separate, optional stack:** Debezium and this project's
  [Aurora DSQL sink connector](connectors/dsql-sink) on Amazon MSK Connect. It resumes
  where the Full Load's snapshot ends, so no change is lost.
- **AI assist (Amazon Bedrock) is off by default.** It works from schema, DDL, query plans and
  errors, and the tool removes row values from an error before it sends it
  ([what it can see](docs/manual/en/09-query-validation.md#95-the-ai-dba--your-app-wide-assistant)).

> [Full AWS diagram](docs/images/architecture-aws.png) ·
> [AWS services used](deploy/REFERENCE.md#aws-services-used)

## Prerequisites

- **[`uv`](https://docs.astral.sh/uv/)** and Python 3.10+, to run or deploy the tool.
- **AWS credentials** in your shell, with `dsql:DbConnect` (`dsql:DbConnectAdmin` for the `admin`
  user). Deploying needs [more](deploy/DEPLOYMENT.md#1-prerequisites).
- **Source:** RDS / Aurora MySQL 5.7, 8.0 or 8.4, or RDS / Aurora PostgreSQL 13–18, with a
  read-only user, reachable from where the tool runs. CDC needs more: replication
  privileges, and `RELOAD` for a MySQL Full load + CDC run unless the source runs
  `gtid_mode=ON` ([§1.6](docs/manual/en/01-setup.md#16-prepare-the-source-for-cdc)).
- **Target:** an existing Aurora DSQL cluster in the **same AWS Region** as the source.
  [Create it](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/getting-started.html) first:
  the tool does not.

> Full checklist: [§1.1](docs/manual/en/01-setup.md#11-prerequisites).

## Quick start

| | **Local** | **ECS Fargate** | **EC2 (from source)** |
|---|---|---|---|
| Best for | Evaluation, small migrations | Real / large-scale migrations | No containers/ECR allowed |
| Setup | `uv sync` + run | One command, no image build | One command, no image |
| Data path | Through your machine | Stays in AWS | Stays in AWS |
| Guide | below | [Deploy on ECS Fargate](deploy/DEPLOYMENT.md#deploy-on-ecs-fargate) | [Run on a single EC2 host](deploy/DEPLOYMENT.md#run-on-a-single-ec2-host-from-source) |

To run it locally:

```bash
git clone --filter=blob:none https://github.com/awslabs/dsql-migration-toolkit.git
cd dsql-migration-toolkit
uv sync
uv run dsql-migration-toolkit ui
```

Open `http://127.0.0.1:8080` and start from **Connect**
([§1.2](docs/manual/en/01-setup.md#12-run-the-tool-locally) has the options).

To deploy it in your AWS account instead (v0.1.623 or later), pick where it runs. Either command
finds the VPC, subnets and ports, shows what it will create, and asks first. Leave out `--dsql` or
`--source` to choose from a list of what the region has.

**ECS Fargate** (the default, recommended for real migrations):

```bash
uv run dsql-migration-toolkit deploy --dsql "<cluster ARN>" --source "<RDS identifier>"
uv run dsql-migration-toolkit open
```

`open` shows the app on `http://localhost:8080` through AWS Systems Manager Session Manager, so you
need no VPN, domain, certificate or inbound rule. It needs the
[Session Manager plugin](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html).
A team can use a [load balancer](deploy/DEPLOYMENT.md#first-how-will-you-open-the-app) instead.

**A single EC2 host** (if you cannot use containers/ECR) opens the same way:

```bash
uv run dsql-migration-toolkit deploy --target ec2 --dsql "<cluster ARN>" --source "<RDS identifier>"
```

The source's security group must accept the app. The command checks that, and prints the
[commands that add the rules](deploy/DEPLOYMENT.md#let-the-source-accept-the-app) when they are missing.

## What to know first

- **The source's rows and columns are never changed.** The only statements CDC runs on it
  are audited ([§3.1](docs/manual/en/03-full-load.md#31-the-big-picture)):
  - On PostgreSQL, CDC creates a replication slot and a publication, and in some cases updates
    that publication. On a table whose key you change, it also sets `REPLICA IDENTITY FULL`,
    which stays after the migration.
  - On MySQL, a Full load + CDC run issues `FLUSH BINARY LOGS`.
- **From PostgreSQL, choose Full load + CDC up front if you will want CDC;** starting it
  after a **Full load only** run copies the tables again.
- **Triggers and routines are not migrated.** Evaluation lists each one and says how to
  re-create it yourself, a trigger only after the data load (at cut over for a CDC
  migration).
- **CDC does not replicate DDL.** You make a source schema change on Aurora DSQL yourself.
- **This tool does not copy changes back to the source.** To be able to return after the cut
  over with the data written in Aurora DSQL, look at
  [**dsql-fallback-replicator**](https://github.com/awslabs/dsql-fallback-replicator), a separate
  open-source project that replicates Aurora DSQL to a clone of the original database. Set it
  up days before you cut over, and stop this tool's CDC before you start its replication.
- **Aurora DSQL's own limits apply:** at most 3,000 rows per transaction, about 1 MiB per
  value, and more ([Chapter 6](docs/manual/en/06-limitations.md)).

## Documentation

- [**User manual**](docs/manual/README.md): each step, performance results, limitations, FAQ
- [**Deployment guide**](deploy/DEPLOYMENT.md): opening the app, updating, AI assist, teardown,
  [environment variables](deploy/REFERENCE.md#environment-variables)
- [**Changelog**](CHANGELOG.md)

## Questions and bug reports

Use [GitHub Issues](https://github.com/awslabs/dsql-migration-toolkit/issues). For a security
issue, follow [`SECURITY.md`](SECURITY.md) instead.

## License

**Apache License 2.0**: see [`LICENSE`](LICENSE) and [`NOTICE`](NOTICE). The connector
artifacts bundled under `connectors/plugins/` are third-party software
([`THIRD-PARTY-NOTICES.md`](THIRD-PARTY-NOTICES.md)); one of them, MySQL Connector/J, is
GPL-2.0 with the Universal FOSS Exception, so review it before redistributing.
