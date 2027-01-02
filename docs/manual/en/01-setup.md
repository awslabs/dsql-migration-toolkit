# 1. Set up

[User Manual](README.md) › 1. Set up

_Language: **English** | [한국어](../ko/01-setup.md) | [日本語](../ja/01-setup.md)_

In this chapter you start the tool, open it in your browser, and connect it to your source
database and your Aurora DSQL cluster.

If the tool is already open in your browser, go to
[§1.5](#15-connect-to-your-source-and-target). To try the tool first, run it locally
([§1.2](#12-run-the-tool-locally)).

The tool and its screens are the same wherever it runs. The following table compares the
three places.

| Where it runs | Best for | How you open it | Where its state is kept |
|---|---|---|---|
| **[Locally](#12-run-the-tool-locally)** | Evaluation and smaller migrations | `http://127.0.0.1:8080` | Files on your machine |
| **[ECS Fargate](#13-run-the-tool-on-aws-ecs-fargate)** | Real migrations. This is the usual choice. | `http://localhost:8080`, through Session Manager. A load balancer is an option | Amazon S3. It survives a task replacement. |
| **[Single EC2 host](#14-run-on-a-single-ec2-host-from-source)** | An account that cannot use containers or Amazon ECR | `http://localhost:8080`, through Session Manager | An EBS volume that is kept when the host is replaced |

**Topics**

- [1.1 Prerequisites](#11-prerequisites)
- [1.2 Run the tool locally](#12-run-the-tool-locally)
- [1.3 Run the tool on AWS (ECS Fargate)](#13-run-the-tool-on-aws-ecs-fargate)
- [1.4 Run on a single EC2 host (from source)](#14-run-on-a-single-ec2-host-from-source)
- [1.5 Connect to your source and target](#15-connect-to-your-source-and-target)
- [1.6 Prepare the source for CDC](#16-prepare-the-source-for-cdc)

## 1.1 Prerequisites

### Source database

You need an Amazon RDS or Aurora database that the tool can reach over the network. The
following versions are tested end to end.

| Source | Versions |
|---|---|
| RDS for MySQL | 5.7, 8.0, 8.4 |
| Aurora MySQL | 5.7 (version 2), 8.0 (version 3), 8.4 |
| RDS for PostgreSQL, Aurora PostgreSQL | 13 to 18 |

- MySQL 5.7 is past standard support, so RDS Extended Support charges can apply.
- The tool does not refuse other PostgreSQL major versions, but they are not tested.

**The source user needs only read access**, unless you use CDC. If a PostgreSQL table has
row-level security, the user must also be able to read every row
([Chapter 0](00-before-you-begin.md)).

With CDC, the tool also runs a few statements on the source:

- **MySQL, Full load + CDC, when `gtid_mode` is not `ON`:** one `FLUSH BINARY LOGS`. It
  needs the `RELOAD` privilege. It writes no data and locks no table.
- **PostgreSQL CDC:** the tool creates a logical replication slot, and a publication for
  exactly the tables you migrate. It drops both when you delete the CDC infrastructure.
- **PostgreSQL CDC, in some cases:** the tool sets `REPLICA IDENTITY FULL` on a table whose
  key you changed, and adds a table you select after the Full Load to the publication.

### Target cluster

You need an Aurora DSQL cluster, which the tool does not create for you. See
[Getting started with Aurora DSQL](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/getting-started.html).

- **Region.** The source, the cluster and the tool must be in the same AWS Region.
  Cross-Region migration is not supported.
- **Access.** Aurora DSQL has no password. The tool signs in with short-lived tokens that
  it creates from your AWS identity, so that identity must be allowed to connect to the
  cluster.
- **Version.** Use the generally available version, `MVR.2025.1` (PostgreSQL 16).

> [!WARNING]
> Do not migrate to the PostgreSQL 18 preview (`MVR.2026.1`), except for a trial run. It
> runs only on an ephemeral cluster, which has no backups or point-in-time recovery. The
> cluster and its data are deleted within 7 days.

### To run the tool locally

- Python 3.10 or later, and [`uv`](https://docs.astral.sh/uv/).
- Network access from your machine to both the source and Aurora DSQL. A source in a
  private subnet needs a VPN or an SSM port-forward.
- AWS credentials in the environment, in `~/.aws`, or in a named profile. The following
  table lists the permissions they need.

| Permission | Needed for |
|---|---|
| `dsql:DbConnectAdmin` | Connecting to Aurora DSQL as `admin`, the default user |
| `dsql:DbConnect` | Connecting to Aurora DSQL as another database user |
| `dsql:GetCluster` | Showing the cluster's name, and deploying the CDC infrastructure |
| `secretsmanager:GetSecretValue`, `rds:DescribeDBInstances` and `rds:DescribeDBClusters` | Reading the source user name and password from AWS Secrets Manager (optional). An RDS or Aurora endpoint needs all three. A tunnel on `localhost` needs only the first. |
| `bedrock:InvokeModel` and `bedrock:InvokeModelWithResponseStream` | AI assist (optional). It needs both. |
| The CDC permissions listed in [FAQ Q29](11-customer-faq.md#f-cut-over-rollback--operations) | Deploying, starting and deleting the CDC infrastructure. Only a migration with CDC needs them. |

### To run the tool on AWS

See the prerequisites in the Deployment guide for
[ECS Fargate](../../../deploy/DEPLOYMENT.md#1-prerequisites) or for
[a single EC2 host](../../../deploy/DEPLOYMENT.md#run-on-a-single-ec2-host-from-source).

## 1.2 Run the tool locally

All data flows through your machine and its network, so use this for an evaluation or a
smaller migration.

**To run the tool locally**

1. Get the repository and install the dependencies:

   ```bash
   git clone --filter=blob:none https://github.com/awslabs/dsql-migration-toolkit.git
   cd dsql-migration-toolkit
   uv sync
   ```

2. Start the web UI:

   ```bash
   uv run dsql-migration-toolkit ui
   ```

3. Open `http://127.0.0.1:8080` in your browser. The tool opens at **Connect**
   ([§1.5](#15-connect-to-your-source-and-target)).

The tool answers only to `127.0.0.1` and `localhost`. If you see **Invalid host header**, you
opened it under another name, for example through a reverse proxy. Set
`DSQL_MIGRATOR_ALLOWED_HOSTS` to that name, and restart the tool.

### Fill in the Connect form from a file

To avoid typing the connection details each time, put them in a file named `.env` in the
root of the repository, one `KEY=value` per line. Restart the tool after you change it.

| Side | Keys |
|---|---|
| Source | `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_REQUIRE_TLS` (`true`) |
| Aurora DSQL | `TARGET_ENDPOINT`, `TARGET_REGION`, `TARGET_USERNAME` |

Git ignores this file. Use it for local work only, because the password in it is plain text. The
**Password** field stays empty: leave it empty to use `DB_PASSWORD` for the host in `DB_HOST`.

> [!TIP]
> To return to the same session after a restart, also set `DSQL_MIGRATOR_STORAGE_SECRET`
> once. See [Run locally](../../../deploy/DEPLOYMENT.md#run-locally) in the Deployment guide.

## 1.3 Run the tool on AWS (ECS Fargate)

One command deploys the tool into the source's VPC, as one ECS Fargate task. A second command
opens it on your machine. The [Deployment guide](../../../deploy/DEPLOYMENT.md) covers every
option, updates and removal.

### Before you deploy

- **Install the
  [Session Manager plugin](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html)**
  on your machine. By default you open the app through AWS Systems Manager Session Manager, so you
  need no VPN, domain or certificate. For a load balancer instead, see
  [how will you open the app](../../../deploy/DEPLOYMENT.md#first-how-will-you-open-the-app).
- **Use a VPC and subnets that belong to your account.** Subnets shared from another account
  through AWS RAM are not supported. With them, CDC fails with `AccessDenied` when it
  creates its network interfaces.

### Deploy

**To deploy the tool**

1. From a clone of the repository, v0.1.623 or later, run:

   ```bash
   uv run dsql-migration-toolkit deploy --dsql "<cluster ARN>" --source "<RDS identifier>"
   ```

   The command finds the Region, VPC, subnets, security group and port. It shows every value
   and change. Leave out `--dsql` or `--source` to choose from a list of what the Region has.

2. Confirm the changes. Nothing is deployed before you do. The deploy takes a few minutes.

3. [Let the source accept the app](../../../deploy/DEPLOYMENT.md#let-the-source-accept-the-app).
   The command says whether it already does, and prints the commands that add the missing rules. It
   does not change the source's security group.

4. Open the app, and go to [§1.5](#15-connect-to-your-source-and-target):

   ```bash
   uv run dsql-migration-toolkit open
   ```

   Keep this command running while you use the app. Full Load and CDC run in AWS and go on without
   it. Run it again to come back.

To update the app, update your clone and run `deploy` again. `status` shows whether the app runs,
and `destroy` deletes it.

### Control who can open the app

> [!IMPORTANT]
> The app has no sign-in of its own. By default, anyone whose IAM permissions allow
> `ssm:StartSession` on the app's task can open it. Give people who only use the app
> [this policy](../../../deploy/DEPLOYMENT.md#who-can-open-the-app): a wider one also opens a root
> shell in the app's container.

| To do this | Add these options |
|---|---|
| Open the app by URL over a VPN or Direct Connect | `--access load-balancer --allow-cidr <range>`. Without `--allow-cidr`, the range is the VPC's own. Anyone in the range can open the app. |
| Open the app from the internet, behind an Amazon Cognito sign-in | `--public --certificate <ARN> --admin-email <address>`, and `--domain <name>` for your own domain. Add `--allow-cidr` to limit it to your network. |
| Require a sign-in on a private load balancer | `--access load-balancer --set EnableCognitoAuth=true --admin-email <address>`. The load balancer's subnets then need a route to a NAT gateway, because it calls Cognito. |

### Settings for a real migration

- **Run the task in private subnets** that have a NAT gateway. The command chooses them when it
  finds them. Otherwise, it uses public subnets and gives the task a public IP address. For a large
  source, add a VPC endpoint for the cluster, because the gateway costs about $45 per TB: see
  [Estimated cost](../../../deploy/DEPLOYMENT.md#estimated-cost).
- **Keep the activity log** in CloudWatch with `--set EnableActivityLogCloudWatch=true`. The
  switch under **Settings → Activity log** also turns this on, but returns to the deployed
  value when the app restarts.
- **Size the task** for your load. See
  [task sizing](../../../deploy/REFERENCE.md#task-sizing--containercpu--containermemory).

If the task is replaced, your work is kept, but a running Full Load is interrupted. Choose
**Retry unfinished tables** to reload each unfinished table from its start
([§6.3](06-limitations.md#63-deployment-limits-the-aws-hosted-form)).

## 1.4 Run on a single EC2 host (from source)

The tool runs on one EC2 host in the source's VPC, installed from source, for an account that cannot
use containers. You open it through Session Manager, as on ECS Fargate.

Your machine needs the
[Session Manager plugin](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html).
The host's subnet needs outbound internet access.

**To deploy the tool on an EC2 host**

1. From a clone of the repository, v0.1.623 or later, run:

   ```bash
   uv run dsql-migration-toolkit deploy --target ec2 --dsql "<cluster ARN>" --source "<RDS identifier>"
   ```

2. Confirm the changes. The command waits a few minutes while the host installs the app.

3. [Let the source accept the host's subnet](../../../deploy/DEPLOYMENT.md#let-the-source-accept-the-app),
   if the command says that it does not yet.

4. Run `uv run dsql-migration-toolkit open`, keep it running while you use the app, and go to
   [§1.5](#15-connect-to-your-source-and-target).

To update or remove the host, see the
[Deployment guide](../../../deploy/DEPLOYMENT.md#run-on-a-single-ec2-host-from-source).

## 1.5 Connect to your source and target

The tool opens at **Connect**. You enter the details of both databases and test each
connection.

**To connect**

1. Under **Source engine**, choose **MySQL** or **PostgreSQL**. A tool deployed on AWS with
   `--source` starts with that source's engine, host and port filled in.
2. Under **Source (RDS / Aurora)**, fill in the fields. See
   [Source fields](#source-fields).
3. Optional: under **AWS profile (optional)**, choose the AWS identity to use for Aurora DSQL,
   Secrets Manager and Amazon Bedrock. The section appears only when the tool finds AWS
   profiles. If you choose another profile later, test the connections again that the page
   then shows as not tested.
4. Choose **Test source connection**. If a test fails, the message says what to check. The
   driver's own text is under **Details**.
5. Under **Target (Aurora DSQL)**, fill in the fields. See [Target fields](#target-fields).
6. Choose **Test target connection**.
7. When both tests succeed, choose **Next: Evaluation**
   ([Chapter 2](02-evaluation-and-schema-conversion.md)). After a restart of the tool, the button
   takes you back to the step you were on.

If you plan to use Full load + CDC, also prepare the source
([§1.6](#16-prepare-the-source-for-cdc)) before you start the Full Load.

### Source fields

| Field | What to enter |
|---|---|
| **Host** | The endpoint of the database. For CDC, use the writer. |
| **Port** | The default is `3306` for MySQL and `5432` for PostgreSQL. |
| **Require TLS** | **On:** the tool connects only over TLS. **Off** (default): it uses TLS when the source offers it, and otherwise connects unencrypted. The server certificate is not verified. CDC uses the setting from the next Start CDC. |
| **Database** | **MySQL:** leave it empty to assess every database, or name one. **PostgreSQL:** the one database to migrate, not a schema name. Empty means the user's default database. |
| **Authentication** | **Username & password**, or **AWS Secrets Manager**, which a tool deployed with a source secret starts with. IAM authentication is not supported for a source. |

With **AWS Secrets Manager**, enter the ARN or name of a secret that holds `username` and
`password`. The host and port do not come from the secret. The host must be the endpoint of an RDS or
Aurora DB instance or cluster in the AWS account that the tool uses, or `localhost` for a tunnel:
the tool sends the password of a secret nowhere else. For any other source, such as one in another
AWS account or behind RDS Proxy, type the user name and password instead. A tool deployed on AWS
can read only the secret named in its stack's `SourceSecretArn` parameter. To set it, deploy with
`--set SourceSecretArn=<secret ARN>`.

When you return to this page, the **Password** field is empty, because the tool never sends a
password back to the browser. Leave it empty to use the password that you typed before, for the
same host, port and user name.

### Target fields

| Field | What to enter |
|---|---|
| **Cluster endpoint** | The endpoint of your Aurora DSQL cluster. A tool deployed on AWS can connect only to the cluster you deployed it with. |
| **AWS region** | Filled in from the endpoint. |
| **Database** | Always `postgres`. You cannot change it. |
| **Username** | `admin` by default. There is no password. |

The tool verifies the certificate and host name of the cluster before it connects. If a proxy
on your network inspects TLS traffic, the test fails with a certificate error. Set
[`SSL_CERT_FILE`](../../../deploy/REFERENCE.md#environment-variables) to a file that includes
the proxy's CA certificate, and restart the tool.

### How your credentials are handled

The tool keeps the credentials you enter in memory, for your session only. It never writes
them to disk, logs, reports or job state. After a restart, enter them again.

## 1.6 Prepare the source for CDC

Do this only for a migration with CDC, and finish it **before you start the Full Load**. The
tool checks most of these settings before CDC starts, and names each one that is missing.

On RDS and Aurora, you change server variables in a custom **parameter group**, because a
default one cannot be edited. You set the binlog retention with a stored procedure.

- [MySQL source](#mysql-source)
- [PostgreSQL source](#postgresql-source)

### MySQL source

**To prepare a MySQL source**

1. Turn on binary logging:
   - **RDS for MySQL:** turn on automated backups, with a retention period above 0.
   - **Aurora MySQL:** step 2 turns it on.

2. Set the following parameters. On Aurora MySQL, use the DB *cluster* parameter group.

   | Parameter | Value | Notes |
   |---|---|---|
   | `binlog_format` | `ROW` | On Aurora MySQL, the default is `OFF`. |
   | `binlog_row_image` | `FULL` | This is the default. Check that nobody changed it. |
   | `binlog_row_value_options` | Empty | MySQL 8.0 and later. CDC cannot apply the partial JSON updates that `PARTIAL_JSON` logs. |

3. Apply the changes:
   - **You attached a different parameter group:** reboot the source. On Aurora MySQL, reboot
     the writer.
   - **You changed `binlog_format` on Aurora MySQL:** reboot the writer.
   - **You cleared `binlog_row_value_options`:** reboot, or recycle your applications'
     connection pools. A connection that was already open keeps logging partial JSON updates,
     and CDC loses them without an error.

4. Keep the binary logs for 7 days:

   ```sql
   CALL mysql.rds_set_configuration('binlog retention hours', 168);
   ```

   See [Choose the binlog retention](#choose-the-binlog-retention).

5. Create a dedicated user for the migration, not an administrator:

   ```sql
   CREATE USER 'migrator'@'%' IDENTIFIED BY '<password>';
   GRANT SELECT, REPLICATION CLIENT, REPLICATION SLAVE, RELOAD, LOCK TABLES
     ON *.* TO 'migrator'@'%';
   ```

   On MySQL 8.0.19 and later, also grant `XA_RECOVER_ADMIN` if your application uses XA
   transactions.

6. Recommended: decide on GTID now. See [Decide on GTID](#decide-on-gtid).

CDC cannot start if a setting from steps 1 and 2 is wrong, or if the user lacks `SELECT`,
`REPLICATION CLIENT` or `REPLICATION SLAVE`.

#### Choose the binlog retention

CDC starts from the position that the Full Load recorded, called the **watermark**. The
binary log at that position must still exist when CDC starts. If you do not set a retention,
Aurora MySQL usually removes the log within a day, and RDS for MySQL does not retain it.

- **Choose a period that covers** the Full Load, the deployment of the CDC
  infrastructure (usually 2–5 minutes, but allow 20), and the time CDC needs to catch up.
- **The maximum** is 168 hours (7 days) on RDS for MySQL and 2160 hours (90 days) on Aurora
  MySQL.
- **The tool only warns** when the retention is unset or under 24 hours. It cannot know how
  long your Full Load takes.
- **Watch the source's storage**, and lower the retention again after cut over.

#### Decide on GTID

Set `gtid_mode` before the Full Load, and do not change it until cut over. If you turn it on
later, CDC cannot start from a start point that was recorded before, or on CDC infrastructure
that last ran before ([§6.2](06-limitations.md#mysql-gtid_mode)).

- **With `gtid_mode=ON` (recommended):** CDC also survives a failover to a replica whose
  binary log files differ. Set `enforce_gtid_consistency=ON` too.
- **With any other value:** CDC works, but a Full load + CDC run needs the `RELOAD`
  privilege for one `FLUSH BINARY LOGS`
  ([§3.5](03-full-load.md#35-the-watermark--the-bridge-to-cdc)).
- **On Aurora MySQL with enhanced binlog:** a Full load + CDC run needs `gtid_mode=ON`.
  Otherwise, turn enhanced binlog off. Either change needs a reboot of the writer.

### PostgreSQL source

**To prepare a PostgreSQL source**

1. In a custom parameter group, set `rds.logical_replication` to `1`. On Aurora PostgreSQL,
   use the DB *cluster* parameter group.

2. Reboot the source. On Aurora PostgreSQL, reboot the writer. `SHOW wal_level;` then returns
   `logical`.

3. Create a dedicated user for the migration, not an administrator. It needs:
   - The right to create a replication slot: `GRANT rds_replication TO migrator;`
   - `SELECT` on every table you migrate.
   - `CREATE` on the database, and ownership of the tables you migrate. PostgreSQL requires
     both to create a publication. Membership in the role that owns the tables is enough.

   If the source sets `scram_iterations` above 100,000, lower it before you set the user's
   password. CDC cannot log in otherwise. PostgreSQL uses 4,096 by default.

4. Check that every table you migrate has a usable `REPLICA IDENTITY`. See
   [Check the REPLICA IDENTITY](#check-the-replica-identity).

5. On **Connect**, use the endpoint of the writer. A standby cannot be used for CDC.

A migration with CDC cannot go ahead if one of these is missing. The source also needs a free
replication slot and a free WAL sender. The tool warns when none is free, and stops when
`max_replication_slots` or `max_wal_senders` is 0. Both parameters need a reboot.

#### Check the REPLICA IDENTITY

PostgreSQL needs a `REPLICA IDENTITY` to replicate an `UPDATE` or a `DELETE`. The default
works for a table with an ordinary primary key. For a partitioned table, every partition
needs one. The following table lists the usable settings.

| Setting | When it works |
|---|---|
| `DEFAULT` | The table has a valid primary key that is not `DEFERRABLE`. |
| `USING INDEX` | The named unique index is valid. |
| `FULL` | It works for any table except, on PostgreSQL 18, one with a generated column. |

To change it, run `ALTER TABLE <table> REPLICA IDENTITY FULL;`. If a table has no usable
setting, the Full Load stops before it changes anything on the source. Otherwise, every
`UPDATE` and `DELETE` on that table would fail on the source.

#### Watch the replication slot

You do not set a retention for PostgreSQL. With Full load + CDC, the tool creates a
replication slot at the start of the Full Load, and the slot keeps the WAL that CDC needs. If
`max_slot_wal_keep_size` is not `-1`, it limits that WAL, and the tool warns you.

> [!WARNING]
> A slot that nothing reads keeps collecting WAL and can fill the source's disk. Monitor the
> source's free storage from the Full Load until cut over.

The Full Load creates the slot even if you have not deployed the CDC infrastructure. If you do
not continue with CDC, drop the slot:

- **To start again:** choose **Start over**. Its dialog offers to drop the slot and the
  publication.
- **To keep the session with Full load only:** run the statements that the Data Migration page
  shows on the source.

If the tool shows `wal_status='lost'`, PostgreSQL has invalidated the slot and Start CDC is
blocked. With Full load + CDC, recover as follows:

1. If the stack's connectors were started before, choose **Delete CDC infrastructure**, and
   then deploy it again.
2. Re-run Full Load with **Drop & reload**.

For the other cases, see [§4.3](04-cdc-and-dsql-constraints.md).

---

| ← Previous | Next → |
| :--- | ---: |
| [0. Before you begin](00-before-you-begin.md) | [2. Evaluation and Schema Conversion](02-evaluation-and-schema-conversion.md) |
