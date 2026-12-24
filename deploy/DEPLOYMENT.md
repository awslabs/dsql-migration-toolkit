# Deployment Guide — MySQL / PostgreSQL → Aurora DSQL Migration Toolkit (app-stack)

_Language: **English** | [한국어](DEPLOYMENT.ko.md) | [日本語](DEPLOYMENT.ja.md)_

Deploy the migration tool **inside your own AWS account** (single-tenant) — it's the
same tool and UI everywhere, only **where it runs** differs. The optional streaming
**CDC pipeline** (MSK + Debezium + sink) is a separate `cdc-stack`, not covered here.

---

## Choose where to run

Pick one — each mode has its own section below.

- **[Run locally](#run-locally)** — `uv run …`, **no infrastructure.** Your machine is
  the engine, so it must reach **both** the source (MySQL or PostgreSQL) and DSQL. Best for evaluation
  and small migrations. **👉 Try this first.**
- **[Deploy on ECS Fargate](#deploy-on-ecs-fargate)** — **recommended for real,
  large-scale migrations.** A single-task **ECS Fargate** service behind an **HTTPS ALB**
  in your VPC, image pulled from **ECR**, so the data path stays in AWS (not your laptop).
  The ALB is **`internal`** by default; **Cognito** (OIDC) login is an opt-in add-on for
  public exposure.
- **[Run on a single EC2 host](#run-on-a-single-ec2-host-from-source-lambda-free)** —
  runs the app **from source** (`git` + `uv` + a **systemd** service), reached over an
  **SSM port-forward** (no ALB, no public IP); state on a retained EBS volume, CDC seeded
  **in-process** (no offset-seeder Lambda). For accounts that can't use
  **containers/ECR** or **AWS Lambda**.

---

<br>

## Estimated cost

Rough, **order-of-magnitude** figures for **us-east-1** (2025) — **not a quote**. Actual cost
varies by region and usage; price it for your account with the
[AWS Pricing Calculator](https://calculator.aws/). Two very different pieces:

**1. The control-plane app** (always running while deployed) — small:

| Resource | Rough cost | Notes |
|---|---|---|
| ECS Fargate task | ~$0.02–0.15/hr | 0.5 vCPU/1 GB eval → 4 vCPU/8 GB for a large Full Load; the CPU/memory you pick |
| Application Load Balancer | ~$0.0225/hr + LCU | Fargate mode only (not the EC2/SSM mode) |
| S3 (job/session state, plugin bucket) + CloudWatch Logs | cents | tiny |
| Cognito (optional) | free tier covers a few admins | only if you enable OIDC login |

Aurora **DSQL** (the target) and cross-region **data transfer** are **usage-based** (writes,
storage, egress) — not estimable up front; see the calculator.

**2. The optional CDC pipeline** (only while a CDC migration is running) — **this dominates**:

| Resource | Rough cost |
|---|---|
| **Amazon MSK Serverless** (1 cluster) | ~$0.75/hr base **+ partition-hours/storage** |
| **MSK Connect** (source + sink) | ~6 MCU × $0.11 ≈ $0.66/hr |
| NAT gateway (only if the stack creates its own) | ~$0.045/hr + per-GB data processing |

→ **≈ $1.4–$2.0 / hour while deployed** (the exact range the app shows on the CDC deploy
dialog via `estimate_cdc_hourly_cost`). The CDC pipeline is provisioned **only for the
duration of a cut-over** and **bills continuously until you delete it** — so **run "Delete CDC
infrastructure" as soon as the migration completes**. Full Load without CDC provisions **none**
of this. (The app surfaces this same estimate in-context at deploy time and warns about leftover
billing at teardown.)

---

<br>

## Run locally

**Before you commit to an ECS Fargate deployment, try it locally first** — **one
command and the UI is up. That's it.**

```console
$ uv run dsql-migration-toolkit ui
NiceGUI ready to go on http://127.0.0.1:8080
```

Open that URL in your browser and you're in — **no infrastructure, no build, no AWS
resources to create.** Great for a first look, evaluation, and smaller migrations
before deciding on Fargate.

<details>
<summary><b>Screenshot</b> — the tool's UI (the guided five-step workflow)</summary>

<div align="center">
  <a href="../docs/images/demo-ui.png"><img src="../docs/images/demo-ui.png" alt="The tool's UI — the guided five-step migration workflow" width="900"></a>
</div>

</details>

The UI runs on your own machine (browser → `127.0.0.1:8080`), and **the migration
itself runs there too**: your workstation is the engine that reads the source and
writes to DSQL, so all data flows through your machine and its network. This means
your **desktop must be able to reach _both_** the source (MySQL or PostgreSQL) **and** the target
Aurora DSQL — a private source needs an SSM port-forward / VPN, and your machine
needs outbound HTTPS + AWS credentials to the DSQL region. Zero infra — best for
evaluation / smaller migrations / development. It is *not* the hosted architecture;
for a real migration use **[ECS Fargate](#deploy-on-ecs-fargate)**.

> [!TIP]
> **Keep your session (and edits) across restarts.** Launch with a fixed
> `DSQL_MIGRATOR_STORAGE_SECRET` so the browser-session id — the key your saved
> workbench is stored under — stays stable:
>
> ```bash
> DSQL_MIGRATOR_STORAGE_SECRET=$(python -c "import secrets; print(secrets.token_urlsafe(32))") \
>   uv run dsql-migration-toolkit ui
> ```
>
> - **Without it** — each restart gets a new session id, so workflow progress **and your
>   Schema Conversion edits** (a customized target DDL, e.g. `TINYINT(1)`→`smallint`) are
>   not restored, and a Full Load re-run recreates the table from the default conversion.
> - **With it** — the session resumes where you left off and the re-run reuses your
>   applied schema.
>
> Treat the value as a secret and keep it out of version control: the app also reads it
> from a git-ignored `.env` file in the repository root.

---

<br>

## Deploy on ECS Fargate

> [!TIP]
> **Recommended for production — real, large-scale migrations.** The whole data path
> stays inside AWS (source → Fargate → DSQL), not your laptop.

Three ways to deploy, no image build needed — the image is on **ECR Public** and
CloudFormation pulls it. Deploy the same `deploy/cloudformation.yaml` via:

- **AI coding agent (easiest).** An agent — Claude Code / Kiro / Cursor — discovers the parameters and runs the deploy for you.
- **AWS Console — recommended.** Upload the template; a guided form collects the values.
- **AWS CLI.** One `aws cloudformation deploy` with parameter overrides.

Both are detailed in [Deploy the app-stack](#2-deploy-the-app-stack) — gather the values
first in [Prerequisites](#1-prerequisites).

**Reaching the UI.** The ALB is `internal` by default, so browse
`https://<LoadBalancerDns>/` from inside the VPC — over VPN, Direct Connect, or an SSM
port-forward. There is no public endpoint by design — Well-Architected SEC05-BP02. To
expose it publicly, see the override note under [Deploy the app-stack](#2-deploy-the-app-stack).

<details>
<summary><b>Architecture diagram</b> — full topology (app-stack + optional CDC on MSK Connect)</summary>

<div align="center">
  <a href="../docs/images/architecture-aws.png"><img src="../docs/images/architecture-aws.png" alt="Full AWS architecture — the operator reaches the ECS Fargate control-plane app through an HTTPS ALB (optional Cognito); the app drives Full Load to Aurora DSQL and, for the optional CDC pipeline, deploys the cdc-stack whose Debezium source + custom DSQL sink connectors run on MSK Connect (plugins from S3), streaming through Amazon MSK to Aurora DSQL, with an in-VPC offset-seeder Lambda for a gapless handoff" width="900"></a>
</div>

</details>

### AWS services used

<details>
<summary><b>Every service, by stack</b> (app-stack always; cdc-stack optional)</summary>

The migration **source** (RDS / Aurora MySQL or PostgreSQL) is customer-owned and external
to both stacks. Debezium is open-source software running *on* MSK Connect.

**Control plane & shared (app-stack)**

| Service | Role |
| --- | --- |
| Amazon ECS (Fargate) | Runs the single-task control-plane app (NiceGUI + engine). |
| Amazon ECR | Stores the app container image (published ECR Public image by default). |
| Elastic Load Balancing (ALB) | HTTPS entry point forwarding to the app (`internal` by default). |
| Amazon Route 53 | Custom domain only — you create an alias record to the ALB (not provisioned by the stack). |
| Amazon Cognito | OIDC auth gate at the ALB (required when exposed to the public internet). |
| AWS Certificate Manager | TLS certificate for the ALB HTTPS listener. |
| Amazon VPC | Private subnets, security groups, NAT / VPC endpoints. |
| AWS IAM | Least-privilege roles and DSQL IAM-token auth. |
| AWS Secrets Manager | UI session-cookie signing secret (auto-created); optional reuse of an existing source-creds secret. |
| Amazon Aurora DSQL | The migration target (PostgreSQL-compatible, IAM auth, OCC). |
| Amazon S3 | Connector plugin artifacts, CodeBuild source. |
| Amazon CloudWatch (Logs) | App and connector logs; CDC lag / metrics. |
| Amazon Bedrock | Optional AI assist (control plane only). |
| AWS CloudFormation | Infrastructure-as-code for both stacks. |

> **Note** — A normal deploy uses the ECR Public image as-is (no build). **AWS CodeBuild** is not a
> runtime component — it's an optional build tool (`deploy/codebuild.yaml`) used once
> only when you must build your own image on a restricted network.

> **Important** — **EC2 (from-source) deploy** uses **Amazon EC2 + a retained EBS volume + AWS Systems
> Manager** (Session Manager) in place of ECS / ECR / ALB / Cognito, and keeps **app
> state on that EBS volume instead of S3**. In that mode CDC seeds Kafka in-process, so
> the **AWS Lambda** offset-seeder below is **not** created. (CDC still auto-provisions
> the S3 plugin bucket above for the connector artifacts.) See [Run on a single EC2 host (from source, Lambda-free)](#run-on-a-single-ec2-host-from-source-lambda-free).

**Optional CDC data plane (cdc-stack)**

| Service | Role |
| --- | --- |
| Amazon MSK (Serverless) | Kafka backbone: per-table topics partitioned by PK, plus a DLQ topic. |
| Amazon MSK Connect | Managed Kafka Connect hosting the Debezium source and our custom DSQL sink connector (JSON converter, `schemas.enable=true` — no schema registry). |
| AWS Lambda | In-VPC offset seeder (CFN custom resource) auto-seeding the Debezium watermark for a gapless handoff. **MySQL only** — a PostgreSQL stack resumes from its replication slot, so it creates no seeder. |
| Amazon VPC | CDC runs in the VPC you provide (typically the source's) to reach the source privately — optionally in its own subnets + NAT that the stack creates there. |

</details>

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 1. Prerequisites

What to gather, then go straight to [Deploy the app-stack](#2-deploy-the-app-stack).
Full descriptions are in the collapsible below and in [Parameter reference](#parameter-reference).

| What | Parameter | Notes |
| --- | --- | --- |
| Access | — | AWS Console (recommended) or AWS CLI v2, able to create IAM roles, ECS, an ALB, security groups, and CloudWatch Logs. No image build — it's pulled from ECR Public. |
| A VPC | `VpcId` | Ideally your source DB's VPC, **same region as DSQL**. The subnets below are picked from it. |
| Two ALB + two task subnets | `AlbSubnetIds` / `ServiceSubnetIds` | Distinct AZs; task subnets need **egress on 443**. |
| An ACM certificate | `CertificateArn` | Same region. No domain? Run `AWS_REGION=<region> deploy/create_test_cert.sh` for a self-signed test cert. |
| The DSQL cluster ARN | `DsqlClusterArn` | The migration target. |
| Source-DB reachability | `SourceDbSecurityGroupId` (preferred) or `SourceDbCidr` | One of the two. |

Source-DB credentials go in the UI **after** deploy (no AWS secret unless you reuse one);
every other parameter keeps a sensible default.

<details>
<summary><b>Full parameter details</b> — VPC / subnet / certificate guidance, plus every optional value</summary>

#### Access

- **AWS Console** access (recommended path), **or** AWS CLI v2 authenticated to the
  target account (`aws sts get-caller-identity`).
- Permission to create the stack's resources: IAM roles, ECS, ELB (ALB), EC2
  security groups, CloudWatch Logs, and Cognito (optional — public ALB only).
- No image build needed — the image is pulled from ECR Public. (Building your own
  is only for a restricted network; see the Appendix.)

#### Good to know before you fill the form

> [!IMPORTANT]
> **Start with the VPC.** Use the one your source RDS/Aurora (MySQL or PostgreSQL) already lives
> in — same region as DSQL — and the subnets/certificate you pick from it are
> required by AWS itself (an ALB and a Fargate task must sit in subnets; an HTTPS
> listener must have a certificate). **The VPC must be owned by this account** —
> a RAM-shared (cross-account) VPC is not supported, because the CDC deploy role's
> EC2 permissions are scoped to the deploying account, so the connector's ENI
> create would fail with `AccessDenied`.

#### Optional values (sensible defaults otherwise)

| Optional | Parameter | When you need it |
| --- | --- | --- |
| **Source secret ARN** | `SourceSecretArn` | Only to **reuse an existing** Secrets Manager secret for the source creds. Leave empty to use username/password in the UI (the common case). |
| **Source DB reachability** | `SourceDbSecurityGroupId` (preferred) / `SourceDbCidr` | **Provide at least one** so the task gets egress to the source DB on `SourceDbPort`. `SourceDbSecurityGroupId` scopes egress to the source DB's SG; use `SourceDbCidr` if you have no SG id. With both empty the deploy is rejected (the task would have no route to the source). |
| **Custom domain** | `AppDomainName` | Only if you front the ALB with your own Route 53 domain. |
| **Public access / Cognito** | `AlbScheme`, `AllowedIngressCidr`, `EnableCognitoAuth`, `CognitoDomainPrefix` | Only to expose the UI publicly; defaults keep it `internal` (no login). |
| **AI assist** | `EnableAiAssist`, `BedrockModelId`, `BedrockRegion` | Only to enable Amazon Bedrock-assisted conversion (pick a model; IAM allows any Anthropic model unless `BedrockModelArns` narrows it). |
| **Custom image / sizing** | `ContainerImageUri`, `ContainerCpu`, `ContainerMemory` | Only for a private-ECR image or non-default task size. |

</details>

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 2. Deploy the app-stack

Three ways to deploy `deploy/cloudformation.yaml` — **pick one** (all produce the same
stack; see **Parameter reference** below):

| | Option | Best for |
| --- | --- | --- |
| **A** | **AI coding agent** | Easiest, least error-prone — you use Claude Code / Kiro / Cursor. |
| **B** | **AWS Console** | Guided form with native pickers (recommended). |
| **C** | **AWS CLI** | Scriptable / repeatable deploys. |

#### Option A — Easiest: let an AI coding agent deploy it

If you use an AI coding agent with shell access — **Claude Code, Kiro, Cursor, or any
agent that can run the AWS CLI** — it can drive this whole deploy for you. It reads this
guide, **discovers most parameters from your AWS account** (region, VPC, subnets, DSQL
cluster ARN, the source-DB security group and port), asks you only for the few real
decisions, then runs the CloudFormation deploy and prints the URL. This is the
least error-prone path: the agent handles the subnet/AZ picking, the `--s3-bucket`
template staging, the stack-name limits, and the `CAPABILITY_NAMED_IAM` flag that most
often trip up a manual deploy — for a **MySQL or PostgreSQL** source alike.

**You need:** the cloned repo with the agent pointed at it, and **AWS credentials usable
in the agent's shell** (`aws sts get-caller-identity` should succeed) for the account and
region of your target Aurora DSQL cluster.

**Paste this prompt into the agent** (fill the two blanks):

```text
Deploy this repo's ECS Fargate app-stack (deploy/cloudformation.yaml) to my AWS
account by following deploy/DEPLOYMENT.md ("Deploy on ECS Fargate").

Target Aurora DSQL cluster: <DSQL cluster ARN or endpoint>
Source database: <RDS/Aurora identifier — or "I'll enter it in the UI later">

Steps:
1. Read deploy/DEPLOYMENT.md and the parameters in deploy/cloudformation.yaml.
2. DISCOVER (read-only), don't ask, wherever you can: derive the region from the DSQL
   ARN/endpoint; find the source DB's VpcId; choose AlbSubnetIds and ServiceSubnetIds
   as 2 subnets in DISTINCT AZs within that VPC (classify public vs private by route
   table); find the source DB's security-group id (SourceDbSecurityGroupId) and port
   (SourceDbPort: 3306 for MySQL, 5432 for PostgreSQL); confirm the DsqlClusterArn.
3. If I have no ACM certificate, run deploy/create_test_cert.sh and use the ARN it
   prints (self-signed TEST cert; browsers warn — fine for a private/internal ALB).
4. Show me the full resolved parameter set and the exact `aws cloudformation deploy`
   command, and WAIT for my approval before creating anything. Ask me ONLY what you
   truly can't infer — chiefly: internal ALB (reach via VPN/peering) vs internet-facing
   + Cognito login, and whether to enable AI assist (Amazon Bedrock).
5. On my OK, deploy — stack name lowercase and <=28 chars; stage the template with
   --s3-bucket (it exceeds CloudFormation's 51,200-byte inline limit) in a bucket whose
   name ends in a random suffix, after `aws s3api head-bucket --expected-bucket-owner`
   confirms this account owns it (stop if it does not); use
   --capabilities CAPABILITY_IAM CAPABILITY_NAMED_IAM. Wait for CREATE_COMPLETE, then
   print the AppUrl output and how to reach it (the ALB is internal by default).

Guardrails: single region only (the DSQL cluster's); read/describe before you create;
never modify or delete existing resources; treat everything as production; stop and ask
if anything is ambiguous or a step fails.
```

The agent surfaces the handful of real decisions (internal vs public/Cognito, whether
to enable AI assist, cost acknowledgement) and fills in everything else. **Review the
parameter set it resolves before you approve** — you own the AWS actions it runs on your
credentials. To tear it down later, tell the agent *"delete the `dsql-migration-toolkit`
stack"* and it follows [Teardown](#teardown).

> This uses the same `deploy/cloudformation.yaml` as the two manual paths below — the
> agent only resolves the parameters and runs the deploy for you. If you'd rather do it
> by hand (or your agent lacks AWS access), use the Console or CLI path instead.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

#### Option B — Recommended: AWS Console (guided form)

![CloudFormation — Create stack → Upload a template file](../docs/images/cfn-create-stack.png)

First confirm you're in the **right region** (top-right of the console — the same
region as your Aurora DSQL cluster), then:

**1. Open the Create stack wizard.** Go to the CloudFormation console:
<https://console.aws.amazon.com/cloudformation/home> → **Create stack** →
**With new resources (standard)**. (Direct link, swap your region:
`https://<region>.console.aws.amazon.com/cloudformation/home?region=<region>#/stacks/create`.)

**2. Prerequisite — Prepare template.** Choose **Template is ready**, then under
**Specify template** choose **Upload a template file** → **Choose file** →
select `deploy/cloudformation.yaml` from this repo → **Next**.

**3. Specify stack details.** Set the **Stack name** to `dsql-migration-toolkit`,
then fill the parameters. The form uses native pickers, so you **select from
your account** instead of typing ids.

**Fill these required fields** (everything else has a working default):

| Field | What to enter |
| --- | --- |
| `VpcId` | Dropdown — the VPC your source DB lives in. |
| `AlbSubnetIds` | Subnet multi-select — **2 subnets in distinct AZs** (see the subnet callout below). |
| `ServiceSubnetIds` | Subnet multi-select — **2 private subnets in distinct AZs** (or reuse the ALB subnets + set `AssignPublicIp=ENABLED` if you have no private/NAT subnets). |
| `CertificateArn` | ACM cert ARN for HTTPS — **no domain? see the command just below.** |
| `DsqlClusterArn` | The target Aurora DSQL cluster ARN. |
| `SourceDbSecurityGroupId` (or `SourceDbCidr`) | One of the two — scopes the task's egress to the source DB. Prefer the security-group id; use the CIDR only if you have none. |

> [!WARNING]
> The subnet dropdowns list **every subnet in the region**, not just your
> VpcId's. Picking one from another VPC fails the deploy — choose the right ones
> using the **"Which subnets to pick"** callout below.

**Optional:** leave `SourceSecretArn` empty unless reusing an existing source
secret — you'll enter the source host/username/password in the UI after deploy.

> [!TIP]
> **No ACM certificate yet?** Generate a self-signed **test** cert in one line, then
> paste the ARN it prints into `CertificateArn` (browsers warn; test only — for prod,
> request a real ACM cert for a domain you own instead):

```bash
AWS_REGION=<region> deploy/create_test_cert.sh
#  → prints:  CertificateArn=arn:aws:acm:<region>:<account>:certificate/xxxx
```

**Reaching the UI from your desktop browser?** The default is an `internal` ALB
(reachable only from inside the VPC/VPN). Two ways to open it from your own
machine — pick A or B:

**A. Recommended — sign in via Cognito** (works from anywhere, any number of users):

| Field | What to enter |
| --- | --- |
| `AlbScheme` | `internet-facing` |
| `AlbSubnetIds` | **public** subnets (not private) |
| `EnableCognitoAuth` | `true` — plus `CognitoDomainPrefix` and `CognitoAdminEmail` (see the note below) |
| `AllowedIngressCidr` | `0.0.0.0/0` is fine — the Cognito login is the access gate; narrow it further only if you also know your users' network CIDR |

**B. Alternative — just your machine, no login:**

| Field | What to enter |
| --- | --- |
| `AlbScheme` | `internet-facing` |
| `AlbSubnetIds` | **public** subnets (not private) |
| `AllowedIngressCidr` | your desktop public IP as `/32` — get it with `curl https://checkip.amazonaws.com` (e.g. `203.0.113.5/32`) |

Leave the remaining parameters at their defaults (e.g. the container image).
In particular **keep `HttpsEgressCidr` at `0.0.0.0/0`** — it's the task's
outbound CIDR for reaching AWS APIs (DSQL, Secrets Manager, ECR, CloudWatch) via
NAT/IGW; only tighten it if you front all of those with VPC endpoints (PrivateLink),
otherwise the task can't pull its image or reach DSQL and fails to start.
`MskEgressCidr` is deliberately separate: a PostgreSQL source's cdc-stack is seeded
by the app itself over MSK port **9098**, which resolves *inside* the CDC VPC — so
that destination gets its own parameter and must not be folded into
`HttpsEgressCidr`. → **Next**.

> [!TIP]
> **Which subnets to pick.** The dropdown lists **every subnet in the region**
> (across all your VPCs). **First narrow to your VpcId's subnets by their CIDR
> range** (e.g. a VPC on `172.31.0.0/16` → pick the `172.31.x` subnets; ignore
> other CIDRs, which belong to other VPCs), then use the **AZ column** for
> "distinct AZs" and the **Name tag** for public vs. private. Not sure which is
> which? Open the **VPC console → Subnets**, filter by your VPC, and check each
> subnet's route table (`0.0.0.0/0 → nat-…` = private with egress; `→ igw-…` =
> public) — a clear Name-tag convention (`…-private-a` / `…-public-a`) makes the
> dropdown self-explanatory going forward.

> [!IMPORTANT]
> If you picked **Option A** (Cognito) above, set `EnableCognitoAuth=true`,
> `CognitoDomainPrefix`, **and `CognitoAdminEmail`** together in step 3 (then
> continue through steps 4–5 as usual). Afterward, see
> [Point DNS at the ALB](#point-dns-at-the-alb--optional-custom-domain-only)
> (custom domain only) and
> [Create operator users](#create-operator-users-cognito--only-with-cognito) (sign
> in and add more Cognito users). `CognitoAdminEmail` is not optional here — the
> template rejects Cognito without it, because the user pool has no self sign-up
> and you would get an app with no way in. `AppDomainName` stays optional: leave
> it empty to use the ALB's own DNS name.

**4. Configure stack options.** Defaults are fine. Optionally add tags. → **Next**.

**5. Review and create.** Scroll to the bottom and **check the acknowledgement**
   "I acknowledge that AWS CloudFormation might create IAM resources with custom
   names" (`CAPABILITY_NAMED_IAM`). → **Submit**.

**6. Wait and get the URL.** The stack moves through `CREATE_IN_PROGRESS` →
   `CREATE_COMPLETE` (a few minutes; watch the **Events** tab). Then open the
   **Outputs** tab and copy **`AppUrl`** — that's your tool URL (reach it from
   inside the VPC; see "Reaching the UI" above).

**7. Open it — you should see the tool.** Browse `AppUrl` in a browser (from
   inside the VPC). The **Aurora DSQL Migration Toolkit** UI loads — the
   guided workflow starting at **Connect** (Connect → Evaluation → Schema
   Conversion → Data Migration → Validation → Cut over). If it loads, the
   deployment is done; enter your source DB credentials at **Connect** to begin.

> [!NOTE]
> **▶ Next: run your first migration.** Deployment ends here — the UI is up. For
> what each step does and how to drive an actual migration, follow the
> [**User Manual**](../docs/manual/en/README.md) (start at
> [Set up](../docs/manual/en/01-setup.md) → Connect).

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

#### Option C — AWS CLI

<details>
<summary><b>Show the AWS CLI commands</b></summary>

Set your environment as shell variables once; the command itself is identical for
every customer. The minimal (Dev/Test) deploy:

```bash
# --- Your environment (edit these) -------------------------------------------
export AWS_REGION=us-east-1
# VpcId: recommended -- the VPC of the source DB
export VPC_ID=vpc-0a1b2c3d4e5f6a7b8
# AlbSubnetIds: 2 subnets, distinct AZs
export ALB_SUBNET_IDS=subnet-0f1e2d3c4b5a69788,subnet-0a9b8c7d6e5f43210
# ServiceSubnetIds: 2 private subnets
export SERVICE_SUBNET_IDS=subnet-0123456789abcdef0,subnet-0fedcba987654321f
# CertificateArn: a real ACM cert ARN, or a self-signed TEST cert, see below the block
export CERTIFICATE_ARN=arn:aws:acm:us-east-1:123456789012:certificate/a1b2c3d4-e5f6-47a8-9b0c-1d2e3f4a5b6c
export DSQL_CLUSTER_ARN=arn:aws:dsql:us-east-1:123456789012:cluster/f0a1b2c3d4e5f6a7b8c9d0e1f2
export SOURCE_DB_SG=sg-0a1b2c3d4e5f6a7b8
# -----------------------------------------------------------------------------
```

No ACM certificate? After the block, this fills `CERTIFICATE_ARN` with a self-signed TEST
certificate instead (no domain needed; browsers warn):

```bash
export CERTIFICATE_ARN=$(deploy/create_test_cert.sh | sed -n 's/^CertificateArn=//p')
```

> [!WARNING]
> **Stack name: use lower case, 28 characters or fewer.** The stack provisions its
> ALB as `<stack-name>-alb`, which the ALB service caps at 32 characters — a longer
> stack name fails the deploy, after a ~2 minute rollback, with
> `The load balancer name '<stack-name>-alb' cannot be longer than '32' characters`.
> Lower case matters too:
> the ALB's DNS name inherits the casing of its name, and Cognito login (if you enable
> it) only works when that DNS name is lower case, because the ALB sends the OAuth
> `redirect_uri` with the host lower-cased and Cognito compares the two exactly.

An app stack created from an earlier version of this guide is named `mysql-dsql-migrator`
(`mysql-dsql-migrator-ec2` on a single EC2 host) and keeps that name: CloudFormation cannot
rename a stack. Use your stack's name in the update and teardown commands.

This template exceeds CloudFormation's 51,200-byte inline-upload limit, so the CLI
needs an S3 bucket to stage it (the Console handles this invisibly — one reason
it's the recommended path). Create one once, or reuse a bucket you already have
in this account/region. Give a new bucket a random suffix: a name built only from the
account ID and Region is predictable, and another AWS account can create it first. Then
confirm that this account owns the bucket, and **stop if that check fails** — CloudFormation
would deploy whatever template that bucket hands it. Every deploy from the bucket in this
guide repeats that check in the same command, chained with `&&`, so the deploy does not run
when the check fails:

```bash
export ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
# A new bucket. To reuse one you own, set TEMPLATE_BUCKET to its name and skip "s3 mb".
export TEMPLATE_BUCKET=mysql-dsql-migrator-templates-$ACCOUNT-$(openssl rand -hex 4)
aws s3 mb "s3://$TEMPLATE_BUCKET" --region "$AWS_REGION"
# Fails unless this account owns the bucket. Do not deploy from it if it fails.
aws s3api head-bucket --bucket "$TEMPLATE_BUCKET" --expected-bucket-owner "$ACCOUNT"
echo "$TEMPLATE_BUCKET"  # keep the name: a later update deploys from the same bucket
```

```bash
# Deploys only if this account owns the bucket: the head-bucket check fails otherwise.
aws s3api head-bucket --bucket "$TEMPLATE_BUCKET" --expected-bucket-owner "$ACCOUNT" \
  && aws cloudformation deploy \
  --template-file deploy/cloudformation.yaml \
  --stack-name dsql-migration-toolkit \
  --region "$AWS_REGION" \
  --s3-bucket "$TEMPLATE_BUCKET" \
  --s3-prefix cfn-templates \
  --capabilities CAPABILITY_IAM CAPABILITY_NAMED_IAM \
  --parameter-overrides \
    VpcId="$VPC_ID" \
    AlbSubnetIds="$ALB_SUBNET_IDS" \
    ServiceSubnetIds="$SERVICE_SUBNET_IDS" \
    CertificateArn="$CERTIFICATE_ARN" \
    DsqlClusterArn="$DSQL_CLUSTER_ARN" \
    SourceDbSecurityGroupId="$SOURCE_DB_SG" \
    EnableAiAssist=true \
    BedrockRegion="$AWS_REGION" \
    BedrockModelId=global.anthropic.claude-sonnet-5
    # BedrockModelId default shown; other model choices in §8
    # SourceSecretArn=...   # optional — only to reuse an existing source secret
```

> [!TIP]
> **AI assist (recommended).** `EnableAiAssist=true` + `BedrockRegion` turns on the
> AI DBA for Schema Conversion and the Query Converter — an opt-in, advisory-only
> feature granted `bedrock:InvokeModel` and `bedrock:InvokeModelWithResponseStream` on
> Anthropic models (any `anthropic.` foundation model or inference profile). The model
> (`BedrockModelId`, default `global.anthropic.claude-sonnet-5`) must also be
> **enabled once for your AWS account** — its AWS Marketplace agreement accepted by
> someone with AWS Marketplace permissions, because the task role deliberately has
> none (§8) — and the task needs egress to the Bedrock endpoint. Omit both to deploy
> without AI (the deterministic path is unchanged). Full details + model choices in §8.

For external access with Cognito sign-in, add these to
`--parameter-overrides`:

```bash
    AlbScheme=internet-facing \
    AllowedIngressCidr=0.0.0.0/0 \
    EnableCognitoAuth=true \
    CognitoDomainPrefix=<your-unique-prefix> \
    CognitoAdminEmail=<your-email>
```

All three Cognito fields are required together — the template enforces it.

> [!TIP]
> **Other overrides for `--parameter-overrides`**
>
> - **Public UI (from your desktop):** `AlbScheme=internet-facing` **and**
>   `AllowedIngressCidr=<your-public-ip>/32` (get it: `curl https://checkip.amazonaws.com`).
>   The default `10.0.0.0/8` is internal-only and blocks public browsers; never use
>   `0.0.0.0/0` (fully-open additionally requires `EnableCognitoAuth=true`).
> - **Custom domain:** add `AppDomainName=<your-domain>` — see
>   [Point DNS at the ALB](#point-dns-at-the-alb--optional-custom-domain-only).
> - **Custom image:** override `ContainerImageUri` — your own private ECR copy
>   ([pull-through cache](https://docs.aws.amazon.com/AmazonECR/latest/userguide/pull-through-cache.html)
>   or build from `deploy/Dockerfile`, see the Appendix) for a restricted network, or
>   any other image you maintain.
> - **Review changes before applying (production):** add `--no-execute-changeset`
>   to the command above; it prints a change-set ARN instead of deploying. Inspect
>   it with `aws cloudformation describe-change-set --change-set-name <the ARN>
>   --region "$AWS_REGION" --query 'Changes[].ResourceChange.[Action,LogicalResourceId,ResourceType,Replacement]' --output table`,
>   then apply it with `aws cloudformation execute-change-set --change-set-name
>   <the ARN> --region "$AWS_REGION"` once it looks right.

Read the outputs after it completes:

```bash
aws cloudformation describe-stacks --stack-name dsql-migration-toolkit \
  --region "$AWS_REGION" --query 'Stacks[0].Outputs' --output table
```

Key outputs: `LoadBalancerDns`, `AppUrl`, `ClusterName`, `ServiceName`,
`TaskRoleArn`, `CognitoHostedUiDomain`.

Open **`AppUrl`** in a browser (from inside the VPC). The **Aurora DSQL
Migration Toolkit** UI loads — the guided workflow starting at **Connect** (Connect
→ Evaluation → Schema Conversion → Data Migration → Validation → Cut
over). Seeing the UI means the deployment succeeded; enter your source DB
credentials at **Connect** to begin.

</details>

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### Reference and operations

Optional deep-dives — expand what you need; none of this is required for a first deploy.

<details>
<summary><b>Parameter reference and task sizing</b> — every parameter, plus how to size CPU / memory</summary>

### Parameter reference

| Parameter | Required | Default | Description |
| --- | --- | --- | --- |
| `VpcId` | yes | — | VPC that can reach the source DB privately. |
| `AlbSubnetIds` | yes | — | ≥2 subnets (distinct AZs) for the ALB. |
| `ServiceSubnetIds` | yes | — | Private subnets for the Fargate task. |
| `AlbScheme` | no | `internal` | `internal` or `internet-facing`. **Recommended: `internal`** (reach via VPN/Direct Connect/peering); use `internet-facing` only with Cognito on. |
| `CertificateArn` | yes | — | ACM cert ARN for the HTTPS (443) listener. |
| `ContainerImageUri` | no | published ECR Public image | Defaults to the image published on ECR Public — no build needed. Override only for a restricted network (your private ECR copy / pull-through cache) or a custom build; prefer an immutable tag or digest. |
| `ContainerCpu` | no | `512` | Fargate task CPU units. **A MySQL Full Load is CPU-bound** (reading and converting rows keeps about one core busy per table loading at once), so raise this for a large migration and set the Full Load's *Tables in parallel* to the vCPU count, up to 16 — measured, `16384` (16 vCPU) with *Tables in parallel* 16 loaded 16 MySQL tables at **~193K rows/s** with every core busy; `32768` (32 vCPU) is accepted too, but loads no more tables or parts at once (not measured). A PostgreSQL Full Load needs far fewer cores (it is bound by Aurora DSQL). Default `512` is fine for evaluation; use **4096 or higher** for a real large-scale Full Load. See [manual §7.2](../docs/manual/en/07-performance-and-tuning.md#72-tuning-parallelism). |
| `ContainerMemory` | no | `1024` | Fargate task memory (MiB) — a **hard limit**: exceed it and the kernel OOM-kills the task (no graceful shutdown, only a CloudWatch spike + ELB timeout). Memory is bounded by the buffered pipeline — roughly `table_parallelism × (prefetch + batch_parallelism) × per-batch-bytes` **summed across the worker processes**, not by table size — and **wide / oversized-LOB rows push per-batch bytes up**, so the `1024` default can be tight for a real load with concurrent source writes. **Sizing:** `1024` is fine for evaluation / small tables; use **≥ 2048** for a real Full Load, and **≥ 8192** (`8192` itself is valid with `ContainerCpu` `1024`, `2048` or `4096`) when tables have large `TEXT`/`BLOB` values or you raise the parallelism settings. Must be valid for the CPU (Fargate pairs `256` CPU with 512 MiB, 1 GB or 2 GB, `512` with 1–4 GB, `1024` with 2–8 GB, `2048` with 4–16 GB, `4096` with 8–30 GB, `8192` with 16–60 GB in 4 GB steps, `16384` with 32–120 GB in 8 GB steps, `32768` with 60 GB, 120 GB or 244 GB — see the sizing table below). The app logs a memory high-water and an ~80% pressure warning (in the activity log too) so an approaching OOM is visible before the kill. |
| `AppPort` | no | `8080` | Container listen port. |
| `AssignPublicIp` | no | `DISABLED` | `ENABLED` to run the task in public subnets without a NAT (test); **recommended: keep `DISABLED`** for production (NAT gateway or VPC endpoints). |
| `AllowedIngressCidr` | no | `10.0.0.0/8` | CIDR allowed to reach the ALB on 443. **Recommended: scope to your network**, not `0.0.0.0/0`. |
| `DsqlClusterArn` | yes | — | Target DSQL cluster ARN (scopes `dsql:DbConnect`). |
| `SourceSecretArn` | no | `""` | **Optional.** Set only to **reuse an existing** Secrets Manager secret for the source creds (scopes `GetSecretValue`). Leave empty to enter username/password in the UI (the common case). |
| `SourceDbSecurityGroupId` | no* | `""` | Source DB SG; **preferred (recommended) egress target** over a raw CIDR. *One of this / `SourceDbCidr` is required. |
| `SourceDbCidr` | no* | `""` | Source DB CIDR (use if no SG id). *One of this / `SourceDbSecurityGroupId` is required. |
| `SourceDbPort` | no | `3306` | Source DB port — **`3306` for MySQL, `5432` for PostgreSQL** (override the default for a PostgreSQL source). |
| `HttpsEgressCidr` | no | `0.0.0.0/0` | Destination CIDR for the task's outbound 443 (AWS APIs: DSQL token, Secrets Manager, ECR, CloudWatch, Bedrock) and 5432 (DSQL). **Recommended: leave the `0.0.0.0/0` default** — the task reaches public AWS endpoints via NAT/IGW. Only tighten (e.g. to your VPC CIDR) when you front *all* those services with interface VPC endpoints (PrivateLink); tightening without them blocks image pull / DSQL and the task fails to start. |
| `MskEgressCidr` | no | `0.0.0.0/0` | Destination CIDR for the task's outbound **9098** to MSK Serverless (IAM/TLS SASL). **Required for a PostgreSQL source:** its cdc-stack is always `SeedMode=External`, so the *app* — not a seeder Lambda — creates the CDC Kafka topics and seeds the start offset itself. Kept separate from `HttpsEgressCidr` on purpose: that one is for *public* AWS endpoints, while the MSK bootstrap resolves inside the CDC VPC, so narrowing `HttpsEgressCidr` must not silently break CDC. Leave the default, or narrow to the CIDR of the VPC you will deploy the CDC infrastructure into. |
| `EnableCognitoAuth` | no | `false` | ALB authenticates via Cognito (OIDC). Defaults to `false`: an internal ALB (or one scoped to your CIDR) is the access gate and the operator already holds the IAM/DB permissions, so no login is needed. **Required (enforced) only when `AllowedIngressCidr=0.0.0.0/0`.** Needs **both** `CognitoDomainPrefix` and `CognitoAdminEmail` when `true`. |
| `AppDomainName` | no | `""` | DNS name fronting the ALB (must match the cert). Leave **empty** to use the ALB's own DNS name as the Cognito callback host — then no custom domain or Route 53 record is needed. |
| `CognitoDomainPrefix` | if Cognito | `""` | Globally-unique Cognito hosted-UI prefix (`https://<prefix>.auth.<region>.amazoncognito.com`). |
| `CognitoAdminEmail` | if Cognito | `""` | Email of the **first login user**, created by the stack. Cognito mails it a temporary password; the hosted UI asks for a new one on first sign-in. **Required with Cognito** — the user pool disables self sign-up, so without it the deploy succeeds and produces an app nobody can log in to (the template rejects that combination). Add more users later — see [§Create operator users](#create-operator-users-cognito--only-with-cognito). |
| `EnableActivityLogCloudWatch` | no | `false` | `true`: the app mirrors each activity-log event to stdout as a JSON line, which the container's `awslogs` driver forwards to this stack's CloudWatch log group — a durable, queryable audit trail that survives task replacement (the rotating file lives on the task's ephemeral `/tmp`). The local rotating file remains regardless; no extra IAM or log group is needed (the task already logs to CloudWatch via `awslogs`). **Settings → Activity log** (*Mirror to CloudWatch Logs*) also switches it at runtime; a restart returns it to this value. |
| `EnableAiAssist` | no | `false` | Opt-in; grants `bedrock:InvokeModel` / `InvokeModelWithResponseStream` on Anthropic models. |
| `BedrockModelArns` | no | `""` | **Optional override** that narrows the invoke scope; blank = any Anthropic model (so the UI can switch models without a redeploy). |
| `BedrockRegion` | no | `""` | `BEDROCK_REGION` for the app. |
| `BedrockModelId` | no | `global.anthropic.claude-sonnet-5` | Anthropic model (dropdown); the IAM scope does not depend on it. |

### Task sizing — `ContainerCpu` / `ContainerMemory`

Fargate does **not** let you pick CPU and memory independently: each CPU value allows
only a fixed memory range, and memory is a **hard limit** (over it → OOM kill, no app
shutdown). Pick a valid pair:

| `ContainerCpu` (vCPU) | Allowed `ContainerMemory` | Step |
| --- | --- | --- |
| `256` (0.25) | 512, 1024, 2048 MiB | fixed |
| `512` (0.5) | 1–4 GB | 1 GB |
| `1024` (1) | 2–8 GB | 1 GB |
| `2048` (2) | 4–16 GB | 1 GB |
| `4096` (4) | 8–30 GB | 1 GB |
| `8192` (8) | 16–60 GB | 4 GB |
| `16384` (16) | 32–120 GB | 8 GB |
| `32768` (32) | 60, 120, 244 GB | fixed |

**Recommended by workload:**

- **Evaluation / small tables:** the `512` / `1024` MiB default is fine.
- **Real Full Load:** **`1024` CPU / `2048` MiB** or higher, up to **`16384` CPU** for a
  large MySQL load with *Tables in parallel* at the vCPU count, up to 16 (a MySQL load keeps about
  one core busy per table loading at once; a PostgreSQL one far less).
  *Tables in parallel* stops at 16, so `32768` loads no more tables or parts at once.
  Memory grows with `table_parallelism × batch_parallelism` across worker processes —
  the `512`/`1024` default has OOM-killed a load that ran with concurrent source writes.
- **Large tables with big `TEXT`/`BLOB`, or raised parallelism:** **`4096` CPU /
  `8192`+ MiB** — wide rows enlarge each buffered batch. (Memory and CPU rise together:
  more than 4 GB needs CPU ≥ `1024`, more than 8 GB ≥ `2048`, more than 16 GB ≥ `4096`,
  and `4096` CPU in turn needs at least 8 GB — see the table above.)

> [!TIP]
> Memory to raise it is a **redeploy** (the stack updates the task in place) — Fargate
> does not auto-scale a task's memory, and this single-task control plane does not scale
> horizontally. If unsure, size up: an over-provisioned task only costs a little more,
> an under-provisioned one OOM-kills mid-migration. The app logs a memory high-water and
> an ~80% pressure warning (also on the activity log) so you can right-size from evidence.

</details>

<details>
<summary><b>Custom domain and Cognito login</b> — optional; skip with the default internal ALB</summary>

### Point DNS at the ALB — optional (custom domain only)

Only when you set `AppDomainName` (your own domain). **Skip this with the default
setup** — you reach the app at the ALB DNS name (the `AppUrl` output) directly.

Create a Route 53 **alias A record** for `AppDomainName` targeting the ALB
(`LoadBalancerDns`). The name must match `CertificateArn`. Example
(alias to an internal ALB in your private zone):

```bash
aws elbv2 describe-load-balancers \
  --names "$(aws cloudformation describe-stack-resource \
    --stack-name dsql-migration-toolkit --logical-resource-id LoadBalancer \
    --query 'StackResourceDetail.PhysicalResourceId' --output text)" \
  --query 'LoadBalancers[0].[DNSName,CanonicalHostedZoneId]' --output text
```

Use the returned DNS name + hosted-zone id to create the alias record (console
or `aws route53 change-resource-record-sets`).

### Create operator users (Cognito) — only with Cognito

Only when you enabled Cognito (`EnableCognitoAuth=true`). Skip this with the default
`internal` ALB and no Cognito.

**The first user already exists** — the stack created it from `CognitoAdminEmail`, and
Cognito emailed a temporary password to that address. Check the **`CognitoFirstUser`**
stack output for which address it went to. To log in, open `AppUrl`, sign in with that
email + the temporary password, and set a new password when prompted.

To add **more** users, use the `CognitoUserPoolId` stack output:

```bash
POOL_ID=$(aws cloudformation describe-stacks --stack-name dsql-migration-toolkit \
  --query "Stacks[0].Outputs[?OutputKey=='CognitoUserPoolId'].OutputValue | [0]" \
  --output text)

aws cognito-idp admin-create-user \
  --user-pool-id "$POOL_ID" \
  --username operator@example.com \
  --user-attributes Name=email,Value=operator@example.com Name=email_verified,Value=true \
  --desired-delivery-mediums EMAIL
```

Each user receives a temporary password and is prompted to set a new one on first
sign-in via the Cognito hosted UI (triggered by the ALB). The pool has **self sign-up
disabled**, so every user must be created this way.

</details>

<details>
<summary><b>Verify, update, and AI assist</b> — post-deploy checks, new-image rollout, enabling Bedrock</summary>

### Verify

```bash
# ECS service should reach runningCount = desiredCount (1) and be ACTIVE.
aws ecs describe-services --cluster "$(... ClusterName ...)" \
  --services "$(... ServiceName ...)" \
  --query 'services[0].[status,desiredCount,runningCount]' --output text

# Tail application logs.
aws logs tail /ecs/dsql-migration-toolkit-mysql-dsql-migrator --follow --region "$AWS_REGION"
```

Then open `https://AppDomainName/` from a host inside the allowed network
(`AllowedIngressCidr`). You should be redirected to Cognito sign-in (if enabled)
and then to the migration workflow (Connect → Evaluation → Schema
Conversion → Data Migration → Validation → Cut over).

#### Observability & runtime diagnostics

Deployment is deliberately parameter-light: **the log level is not a
CloudFormation parameter, and CloudWatch mirroring of the activity log is one
only to have it on from the start** (`EnableActivityLogCloudWatch`) — adjust both
at runtime from **Settings → Activity log** in the app (the gear in the sidebar
footer), no redeploy:

- **Log level** — flip `INFO`/`DEBUG` while troubleshooting (DEBUG adds Python
  stacktraces to failure events; never row values or credentials).
- **Mirror to CloudWatch Logs** — toggle on to stream the activity log to
  stdout, which the container's `awslogs` driver forwards to this stack's
  CloudWatch log group (a durable audit copy that survives task replacement).
- **Download activity log** — pull the full UTC, one-line-per-event timeline
  (connection / assessment / schema apply / Full Load / CDC) from the same tab.
  The file is size-capped and rotated on `/tmp`.

Changes apply app-wide (single task) and reset to startup defaults on restart;
advanced operators can set the startup defaults via the
`DSQL_MIGRATOR_LOG_LEVEL` / `DSQL_MIGRATOR_ACTIVITY_LOG_STDOUT` environment
variables, but the Settings dialog is the intended path.

### Update to a new image version

An app stack created from an earlier version of this guide is named `mysql-dsql-migrator`
(`mysql-dsql-migrator-ec2` on a single EC2 host) and keeps that name: CloudFormation cannot
rename a stack. Use your stack's name in the update and teardown commands.

Build and push a new tag, then redeploy with the new `ContainerImageUri`. ECS
performs a rolling replacement of the task. `$TEMPLATE_BUCKET` is the staging bucket from
the AWS CLI deploy section above (the template exceeds the 51,200-byte CloudFormation
inline-upload limit), and the deploy runs only if the `head-bucket` check confirms that this
account owns it:

```bash
export IMAGE_TAG=0.1.1
export IMAGE_URI="$ACCOUNT.dkr.ecr.$AWS_REGION.amazonaws.com/$ECR_REPO:$IMAGE_TAG"
docker build -f deploy/Dockerfile -t "$ECR_REPO:$IMAGE_TAG" .
docker tag "$ECR_REPO:$IMAGE_TAG" "$IMAGE_URI"
docker push "$IMAGE_URI"

aws s3api head-bucket --bucket "$TEMPLATE_BUCKET" --expected-bucket-owner "$ACCOUNT" \
  && aws cloudformation deploy \
  --template-file deploy/cloudformation.yaml \
  --stack-name dsql-migration-toolkit --region "$AWS_REGION" \
  --s3-bucket "$TEMPLATE_BUCKET" \
  --capabilities CAPABILITY_IAM CAPABILITY_NAMED_IAM \
  --parameter-overrides ContainerImageUri=$IMAGE_URI
  # (re-supply the other parameters, or rely on previous values)
```

If the check fails, do not deploy from that bucket: create a new one as in the AWS CLI
deploy section above and deploy from it. An earlier version of this guide named the bucket
`mysql-dsql-migrator-templates-<account>-<region>`, a name another AWS account can create
first; if another account owns the bucket you deployed from, see *Ran an earlier version in
this account?* in the security notes below.

> [!IMPORTANT]
> **Upgrading to v0.1.503 or later with a PostgreSQL source needs the FULL template**
> (`--template-file deploy/cloudformation.yaml`, as above) — not an image-only
> `ContainerImageUri` override on the existing template. A PostgreSQL cdc-stack is
> always seeded by the app itself over MSK port 9098, which needs two things only the
> template can grant: the `MskEgress` security-group rule and the task role's
> `cdc-external-seed` policy. Until the template is updated the tool **refuses** the
> CDC infrastructure deploy up front (with the remedy in the message) instead of
> creating a billable MSK Serverless cluster it could never seed. `MskEgressCidr` has
> a default, so no new input is required. MySQL is unaffected either way.

> [!WARNING]
> The control plane runs as a **single task**, so expect a brief interruption
> during replacement. Your migrated data, the DSQL cluster, and a deployed
> cdc-stack are unaffected and recovered on reconnect. A deployed cdc-stack keeps
> the connector plugins it was deployed with: Start CDC never registers new ones, so
> when the new image bundles a newer sink plugin, the CDC step says so (*This CDC
> infrastructure runs an older sink plugin*), and only **Delete CDC infrastructure**
> and a new deploy register it. The session state and the Full Load record are kept
> in the tool's managed S3 bucket (`sessions/` and `jobs/` prefixes; the template sets
> `DSQL_MIGRATOR_SESSION_STATE_BUCKET` and `DSQL_MIGRATOR_JOB_STATE_BUCKET`), so the
> same browser reconnects to the same step with its Evaluation result, schema choices,
> table selection, exclusion rules and CDC start point, without re-running Evaluation.
> What does **not** survive: the connection credentials (kept in memory only: re-test
> the source and target connections on the Connect step), and any job running at that
> moment. An in-progress Full Load is interrupted and marked failed with its finished
> tables kept, and **Retry unfinished tables** reloads each interrupted table from its
> start, so a large table is read again in full. A CloudFormation operation the CDC
> step had already started keeps running in AWS, and the CDC step reads the stack
> again when you reconnect. **Finish or stop in-flight jobs before updating.**

> [!IMPORTANT]
> **Rolling back to an older image can cost you saved sessions.** A later version
> records things v0.1.574 and earlier do not know — a MySQL Evaluation records the
> source's server settings, for one — and those versions cannot read a session that
> holds any: they ignore it and start the session fresh, and their next save overwrites
> it, so re-run Evaluation and Schema Conversion there. Versions after v0.1.574 keep a
> session whose only difference is fields they do not know, and restore it without them.
>
> **An image older than this version does not see the `-an` bucket.** On an ECS Fargate
> deployment whose managed bucket is `mysql-dsql-migrator-plugins-<account>-<region>-an`
> (the activity log's *S3 bucket in use* entry names the bucket a deployment uses), an
> older image uses only the earlier name, `mysql-dsql-migrator-plugins-<account>-<region>`,
> and creates that bucket: every reconnecting browser starts fresh, an interrupted Full Load's
> record is not found, so it cannot be resumed, and what the older image saves stays in
> the earlier bucket, which this version does not read once the `-an` bucket exists, so it
> is not seen after you roll forward again. On the single EC2 host, an older version's
> Start CDC stops because the earlier bucket does not exist and tells you to delete the
> CDC infrastructure and deploy it again: do not, because deleting the CDC infrastructure
> loses the position the stream has reached; run this version or a later one instead.

### Enable AI-assisted conversion (optional)

AI assist is opt-in and grants `bedrock:InvokeModel` and
`bedrock:InvokeModelWithResponseStream`, **scoped to the `anthropic.` provider**. Redeploy
with these overrides (`...` is the rest of the deploy command above), from the template
bucket and behind its owner check:

```bash
aws s3api head-bucket --bucket "$TEMPLATE_BUCKET" --expected-bucket-owner "$ACCOUNT" \
  && aws cloudformation deploy ... \
  --s3-bucket "$TEMPLATE_BUCKET" \
  --parameter-overrides \
    EnableAiAssist=true \
    BedrockModelId=global.anthropic.claude-sonnet-5 \
    BedrockRegion=$AWS_REGION
```

**AI assist runs only on Amazon Bedrock.** Bedrock is the sole AI backend — the
tool has no field for a direct Anthropic/OpenAI (or any other) API key, so the
only model you can select is a Bedrock foundation model invoked with your AWS
credentials. Set the model with `BedrockModelId` (default
`global.anthropic.claude-sonnet-5`).

**Recommended models — the latest Anthropic Claude Opus or Sonnet:**

| Model | Bedrock model id (`BedrockModelId`) | When to use |
|---|---|---|
| Claude Sonnet 5 (default) | `global.anthropic.claude-sonnet-5` | Best balance of quality, speed, and cost for most schemas. |
| Claude Opus 5 | `global.anthropic.claude-opus-5` | Hardest `MANUAL` / `UNSUPPORTED` conversions; highest quality. |
| Claude Opus 4.8 | `global.anthropic.claude-opus-4-8` | High quality; a step below Opus 5. |
| Claude Sonnet 4.6 | `global.anthropic.claude-sonnet-4-6` | Previous-generation Sonnet. |

`BedrockModelId` is a **dropdown** of these `global.` cross-region inference profiles
(they resolve from every commercial region, so one list serves any deploy),
and the task role may invoke **any** Anthropic model (foundation model or
inference profile, any region) — so you can switch models without redeploying and do
**not** set `BedrockModelArns` (use it only to narrow the scope to specific ARNs, or to
allow a non-Anthropic model).

**Model access is a one-time, per-account step the stack does not do for you.**
Anthropic models are provided through AWS Marketplace, and the task role can only
invoke models: it deliberately has **no** `aws-marketplace:*` permissions, so its
first call cannot subscribe the account. Have someone with `aws-marketplace:Subscribe`
/ `aws-marketplace:Unsubscribe` / `aws-marketplace:ViewSubscriptions` accept the
model's agreement once, in the Amazon Bedrock console or with:

```bash
aws bedrock list-foundation-model-agreement-offers --model-id <foundation-model-id>
aws bedrock create-foundation-model-agreement --model-id <foundation-model-id> --offer-token <offer-token>
```

`<foundation-model-id>` is `BedrockModelId` without its `global.` prefix
(`aws bedrock list-foundation-models --by-provider anthropic` lists them);
`<offer-token>` comes from the first command. Anthropic models may also need the
one-time first-time use form (`PutUseCaseForModelAccess`, once per account or AWS
Organization), and the account needs a valid payment method. Allow about 2 minutes.
No change to the stack or the task role is needed.

Ensure task egress can reach the Bedrock runtime endpoint (NAT or a Bedrock VPC
endpoint). Enable AI in the UI and run **Verify AI access**: it confirms the model
answers right now. In a new account a pass can be temporary (calls can succeed for
up to about 15 minutes while the Marketplace subscription is attempted), so if AI
replies are later denied with *the configured model is not enabled for this AWS
account yet*, accept the agreement as above and verify again.

</details>

<details>
<summary><b>Teardown, troubleshooting, and security</b> — remove everything, common issues, security notes</summary>

### Teardown

> [!WARNING]
> **Complete teardown order (remove ALL resources / stop ALL cost).** The
> migration uses up to three stacks and one S3 bucket that no stack owns; remove them
> in this order so nothing — and no cost — is left behind:
>
> 1. **cdc-stack first (if you ever deployed CDC)** — this is the costly one
>    (Amazon MSK / MSK Connect / NAT). Remove it **while the app is still up**, from
>    the UI: **Start over (top right) → "Delete all CDC infrastructure"** (the app
>    drives the `cdc-stack` deletion, ~15–25 min). If the app is already gone, delete it
>    manually: `aws cloudformation delete-stack --stack-name dsql-cdc-stack --region "$AWS_REGION"`
>    (use your actual cdc-stack name — the default is `dsql-cdc-stack`; a legacy
>    deployment may be named `mysql-dsql-cdc-stack`).
>    (CDC is the separate `cdc-stack`; see the CDC docs.)
> 2. **app-stack** — `deploy/teardown.sh` (below).
> 3. **build-stack** — only if you used Option B (CodeBuild) (below).
> 4. **Plugin bucket (if present)** — the app creates its managed bucket itself, so no
>    stack owns it and no `delete-stack` removes it:
>    `mysql-dsql-migrator-plugins-<account>-<region>-an`, or
>    `mysql-dsql-migrator-plugins-<account>-<region>`, the name earlier versions created
>    (a deployment that has it keeps using it, and me-south-1 and me-central-1 always use
>    it). It keeps every CDC plugin file a deploy uploaded (`cdc-plugins/<hash>/<file>`, up
>    to about 31 MiB each; nothing prunes them) and, on ECS Fargate, the saved session and
>    job state. Every deployment of the tool in this account and region uses it, so delete
>    it only when none of them is still in use. Deleting it cannot be undone; the tool
>    creates a bucket again when it next needs one, and never uses one that another account
>    owns. Run both commands: each deletes its bucket only if the bucket exists and this
>    account owns it; otherwise its `head-bucket` check fails (404 or 403) and nothing is
>    deleted:
>    - `aws s3api head-bucket --bucket "mysql-dsql-migrator-plugins-<account>-<region>-an" --expected-bucket-owner "<account>" && aws s3 rb "s3://mysql-dsql-migrator-plugins-<account>-<region>-an" --force --region "$AWS_REGION"`
>    - `aws s3api head-bucket --bucket "mysql-dsql-migrator-plugins-<account>-<region>" --expected-bucket-owner "<account>" && aws s3 rb "s3://mysql-dsql-migrator-plugins-<account>-<region>" --force --region "$AWS_REGION"`
> 5. **Verify nothing is left** — no `mysql-dsql-*`, `dsql-migration-toolkit*` or `dsql-cdc-*` CloudFormation stacks remain
>    (`aws cloudformation list-stacks --query "StackSummaries[?(starts_with(StackName,\`mysql-dsql\`) || starts_with(StackName,\`dsql-migration-toolkit\`) || starts_with(StackName,\`dsql-cdc-\`)) && StackStatus!=\`DELETE_COMPLETE\`].StackName"`),
>    plus any **Route 53** records and the **CodeBuild source S3 bucket** you created.

An app stack created from an earlier version of this guide is named `mysql-dsql-migrator`
(`mysql-dsql-migrator-ec2` on a single EC2 host) and keeps that name: CloudFormation cannot
rename a stack. Use your stack's name in the update and teardown commands.

Use the helper script (deletes the stack and waits; keeps the ECR repo by
default). It needs the stack's name, and when no stack in the Region has that name it
deletes nothing and says so. If the stack was already deleted, `DELETE_ECR=true` still
removes the ECR repo:

```bash
export AWS_REGION=us-east-1
# Delete the stack only:
deploy/teardown.sh dsql-migration-toolkit
# Also remove the ECR repo + images:
DELETE_ECR=true deploy/teardown.sh dsql-migration-toolkit
```

Route 53 records you created manually must be removed manually.

If you used **Option B (CodeBuild)**, also delete the build stack (its ECR repo
has `EmptyOnDelete`, so images are removed with it):

```bash
aws cloudformation delete-stack --stack-name mysql-dsql-migrator-build --region "$AWS_REGION"
```

### Troubleshooting

| Symptom | Likely cause / fix |
| --- | --- |
| Service never reaches `runningCount=1` | Image pull failed (check `ContainerImageUri`, execution role, ECR egress/VPC endpoints) — see ECS service events. |
| Task stuck pulling image / no egress (private subnets, no NAT) | Either add a NAT gateway or VPC endpoints (ecr.api, ecr.dkr, S3 gateway, logs, secretsmanager, sts), or for a test set `AssignPublicIp=ENABLED` with `ServiceSubnetIds` in public subnets. |
| Task stops with `exec format error` | Image architecture mismatch. `build_and_push.sh` builds `linux/amd64` to match the task's default X86_64; only set `IMAGE_PLATFORM=linux/arm64` if the task runs on ARM64/Graviton. |
| `docker: command not found` when building | No local container runtime. Either install one (Option A: `brew install colima docker && colima start`) or use Option B (CodeBuild) to build in the cloud with no local Docker. |
| Target group unhealthy / 502 | App not listening on `0.0.0.0:AppPort`, or health check path `/` failing — check container logs. |
| 504 / timeout from ALB | Task SG does not allow inbound from the ALB SG, or task is in a subnet without egress. |
| Cognito redirect loop / 401 | `AppDomainName` must match the cert and the Cognito callback `https://AppDomainName/oauth2/idpresponse`; user not created/confirmed. |
| App cannot reach the source DB | Source DB SG must allow inbound on `SourceDbPort` from the task SG; verify `SourceDbSecurityGroupId`/`SourceDbCidr`. |
| DSQL auth errors | `DsqlClusterArn` scope, region (`DSQL_MIGRATOR_AWS_REGION`), and task-role `dsql:DbConnect`. |
| Bedrock errors when AI on | `BedrockModelArns` scope, the model enabled for the account (its agreement accepted, §8), and egress to the Bedrock endpoint. |
| AI replies denied with *the configured model is not enabled for this AWS account yet* (Verify AI access may have passed at first) | The model's one-time AWS Marketplace agreement is not in place: the first calls passed while the background subscription was attempted, and it failed because the task role (by design) cannot subscribe. Someone with AWS Marketplace permissions accepts it (Bedrock console, or `list-foundation-model-agreement-offers` + `create-foundation-model-agreement`, §8); wait about 2 minutes, then run Verify AI access again. No task-role change. |
| Need more detail when diagnosing a failure | Set log level to `DEBUG` under **Settings → Activity log** (the gear in the sidebar footer) to add Python stacktraces to activity-log failure events; toggle "Mirror to CloudWatch Logs" for a durable copy. No redeploy. |

### Security notes

- **Least privilege**: the task role grants only `dsql:DbConnect` +
  `dsql:DbConnectAdmin` (scoped to the cluster; the app connects as the DSQL
  `admin` role by default), the read-only `dsql:GetCluster` +
  `dsql:ListTagsForResource` (scoped to the cluster; used only to show the
  cluster's `Name` tag on the overview diagram), and
  `secretsmanager:GetSecretValue` (scoped to the
  source secret); `bedrock:InvokeModel` / `bedrock:InvokeModelWithResponseStream` are
  added only when AI assist is enabled and are scoped to Anthropic models (or to
  `BedrockModelArns` when set). A separate execution role handles
  ECR pull + logs and reads only the auto-generated session-cookie secret
  (scoped `secretsmanager:GetSecretValue`) to inject it at container start.
- **Auto-generated session-cookie secret**: the stack creates an
  `AWS::SecretsManager::Secret` (no operator input) that signs the browser
  session cookie (`DSQL_MIGRATOR_STORAGE_SECRET`), so the browser session id stays
  stable across restarts — the key under which the durable snapshot (next bullet)
  is found. It signs the cookie only — no DB/user credentials — and is never
  plaintext in the template.
- **Durable session resume**: each session's non-secret workbench snapshot
  (workflow progress, Evaluation result, schema choices, CDC start point) is
  written to the tool's managed plugin bucket
  (`mysql-dsql-migrator-plugins-<account>-<region>-an`, or the earlier name in the next
  bullet; auto-provisioned — no operator input) under a `sessions/` prefix, so it
  survives a Fargate **task replacement**
  (a redeploy), not just an in-task restart. Combined with the stable cookie secret
  above, a reconnecting browser resumes its workbench instead of re-running Step 1
  (Evaluation). Non-secret only (Property 7) — the source DB password is re-entered
  on the Connect screen.
- **Managed bucket ownership**: the app keeps the CDC plugin files and the cdc-stack
  template it stages and, on ECS Fargate, the job and session state and the record of the
  DEFAULTs that column exclusions drop in a bucket it creates itself, one per account and
  Region. A new deployment's is `mysql-dsql-migrator-plugins-<account>-<region>-an`, in
  this account's S3 account regional namespace, where only this account can create a
  bucket. A deployment that already has a bucket by the name earlier versions created,
  `mysql-dsql-migrator-plugins-<account>-<region>`, keeps using it and the state in it
  (nothing is copied or moved) while it exists and this account owns it; me-south-1 and
  me-central-1, which have no account regional namespace, always use that name. The
  activity log's *S3 bucket in use* entry names the bucket the app uses and why. Every
  request the app sends to the bucket names this account as its expected owner, which S3
  refuses unless this account owns the bucket, and the templates' IAM grants on both names
  carry `s3:ResourceAccount` = this account, so S3 refuses the roles on a bucket by either
  name in another account even for a request that does not name the owner. The earlier
  name follows from the account ID and Region, so another AWS account could create a
  bucket by that name first: the tool never uses such a bucket, and uses the `-an` bucket
  instead. If the tool has no bucket it can use (in me-south-1 or me-central-1 while
  another account holds the earlier name, or elsewhere when this identity may not create
  the `-an` bucket — an app stack template older than this version grants only the earlier
  name, and an SCP or a permissions boundary can forbid it — and the earlier name is not
  usable either), Deploy CDC infrastructure and Start CDC stop with an error that names
  the buckets it tried and what to do, and the job and session state are not saved (an
  error notice above every screen of the app says so and names them, and the activity log
  records it).
  Without that record (the overlay ledger, manual §13.6), a Full Load that includes a
  table with excluded columns does not start: its Start dialog says *Could not read the
  record of excluded-column changes* and keeps Start disabled, and a run that reaches such a
  table fails it with *cannot read the record of dropped DEFAULTs; nothing was changed on
  this table* (the activity log's *overlay ledger unreadable* entry names the refused
  bucket). A Full Load whose tables have no excluded columns runs as usual. The same holds
  for a bucket set with `DSQL_MIGRATOR_JOB_STATE_BUCKET` or
  `DSQL_MIGRATOR_SESSION_STATE_BUCKET` that another account owns (the overlay ledger is
  kept in the session state bucket), except the earlier name, which the ECS Fargate
  template sets: it means the managed bucket above.
- **Ran an earlier version in this account?** Versions before the owner check used a
  bucket by the plugin bucket's earlier name, `mysql-dsql-migrator-plugins-<account>-<region>`,
  in another account when its bucket policy let them in, and an earlier version of this
  guide created the template bucket as `mysql-dsql-migrator-templates-<account>-<region>`
  without checking it (the `-an` name needs no check: only this account can create it, and
  no earlier version used it). Check both names as an administrator of this account, and
  before you update the app stack: on ECS Fargate, an app start (v0.1.93 and later) can
  create a bucket by the earlier plugin bucket name in this account when none exists.
  `aws s3api head-bucket --bucket <name> --expected-bucket-owner <account>` answers 403 if
  another account owns the bucket now. Its 200 (this account owns it) and its 404 (no such
  bucket) do not clear the name by themselves: another account may have held it while an
  earlier version used it, and deleted its bucket since. A 200 clears the name only if this
  account's bucket was created no later than the first use of the name (the plugin bucket:
  the first Deploy CDC infrastructure or the first start of an app stack on ECS Fargate,
  either of which creates it when no bucket by that name exists; the template bucket: the
  first deploy from it). This account's latest successful CloudTrail `CreateBucket` event for
  the name shows when (one with an `errorCode` such as `BucketAlreadyExists` created nothing;
  the console's Event history keeps 90 days), and so does a `CreationDate` from
  `aws s3api list-buckets` no later than that first use (S3 can move this date later when the
  bucket changes, such as a bucket policy edit, so a later date proves nothing). A 404 clears
  the name only if nothing used it. If another account owns either name, or you cannot clear
  it, treat what came from it as untrusted: the CDC infrastructure's connector plugins, offset
  seeder and template (the plugin bucket), the app stack's template (the template bucket),
  and, on ECS Fargate, the job and session state restored from the plugin bucket and the
  record of dropped DEFAULTs (the overlay ledger) read from it. That code and state acted on
  both databases: the connector plugins ran with a role that can read the source secret and
  connect to the Aurora DSQL cluster as `admin`, a Full Load applies a restored session's
  edited target DDL, and Cut over restores the DEFAULTs that a ledger record names. Delete
  the CDC infrastructure, review the stacks' resources and their CloudTrail history, rotate
  the source database credentials that the source secret holds, check the target's schema
  and DEFAULTs against the Schema Conversion output and its data with a CHECKSUM Validation,
  and deploy again with this version
  from a bucket this account owns.
- **Audit trail**: the structured activity log (success + failure timeline,
  downloadable from the UI) records non-secret fields only — never row values,
  passwords, or IAM tokens. It is size-capped and rotated on the task's
  ephemeral disk; enable the CloudWatch mirror (see **Verify**) for a durable
  copy.
- **Network**: the ALB accepts 443 only from `AllowedIngressCidr`; the task
  accepts traffic only from the ALB; task egress is scoped to the source DB
  (`SourceDbPort`), outbound 443 (AWS endpoints), and 5432 (the Aurora DSQL
  endpoint). Prefer an `internal` ALB.
- **Credentials are never stored** in the template or image; the app reads the
  source secret at runtime and authenticates to DSQL with short-lived IAM
  tokens.
- **Container image CVEs (perl).** An ECR scan of the app image flags several
  `perl` CVEs (e.g. CVE-2026-12087, CVE-2026-489xx) against the base image's
  `perl 5.40.1-6`. `perl` is a **transitive package of the `python:3.12-slim`
  (Debian trixie) base**, not something the tool uses — the app is **pure Python
  and never invokes perl**, so the vulnerable code paths are **unreachable** in
  this container. The `Dockerfile` runtime stage runs `apt-get upgrade` at build
  time, so a rebuild adopts the fix automatically once Debian ships it; as of now
  these CVEs are still **open in Debian trixie/sid** (no fixed `perl` exists to
  upgrade to), so the scan cannot be cleared today by any image rebuild. If your
  compliance posture requires a clean scan before then, rebuild on a base without
  perl (e.g. a distroless Python image) — note this is a larger change that needs
  its own validation.
- This stack has **not** been deployed from this repository — validate it in
  your target account before production use.

</details>

---

<br>

## Run on a single EC2 host (from source, Lambda-free)

For accounts that **cannot use containers/ECR or AWS Lambda**. The same control-plane
app runs on **one in-VPC EC2 host, from source**, as a **`systemd` service** — no image
build, no ECR, no ALB. You reach the UI over an **SSM port-forward** (the host has no
public IP and no inbound rule). State (the Full Load job / session) lives on a
**retained EBS volume** — it survives a reboot and needs **no S3 bucket**. For CDC it
seeds Kafka **in-process**, so — unlike Fargate — it creates **no offset-seeder Lambda**
(`SeedMode=External`).

Template: **`deploy/cloudformation-ec2.yaml`**.

<details>
<summary><b>Architecture diagram</b> — single EC2 host, in-process CDC seed (SeedMode=External)</summary>

<div align="center">
  <a href="../docs/images/architecture-aws-ec2.png"><img src="../docs/images/architecture-aws-ec2.png" alt="Single EC2 host architecture — the migration tool runs from source on one in-VPC EC2 host reached over an SSM port-forward (no ALB), drives Full Load to Aurora DSQL and seeds CDC in-process to MSK, with the Debezium source + custom DSQL sink connectors on MSK Connect loading plugins from S3" width="820"></a>
</div>

</details>

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### When to use it

- ✅ Your account/policy **forbids running containers or pulling from ECR**, or
  **forbids AWS Lambda**.
- ✅ You still want the **private in-VPC data path** (source → host → DSQL) that
  Fargate gives — not routing data through a laptop.
- ❌ Otherwise prefer **[ECS Fargate](#deploy-on-ecs-fargate)**: it's the managed,
  load-balanced path with no host to patch.

> [!WARNING]
> **Single host = single point of failure.** There is no ALB, no Auto Scaling, no
> second task. State survives an instance reboot / replacement on the retained EBS
> volume, but the control plane itself is one box — fine for a migration you actively
> run, not a long-lived HA service.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 1. Prerequisites

- **A private subnet with internet egress (a NAT gateway).** The host has **no public
  IP**, and at **first boot it pulls `uv` / CPython / Python wheels and clones the repo
  from the public internet** (astral.sh · PyPI · GitHub) — then reaches the source DB,
  DSQL, and AWS APIs over the same egress. VPC endpoints alone won't work: those public
  sources aren't reachable over PrivateLink. Put it in **the same VPC as your source
  DB (MySQL or PostgreSQL)** (and, if you'll run CDC, the same VPC as the MSK).
- **The AWS CLI with the Session Manager plugin** on your machine — this is how you open
  the UI (there's no ALB or public endpoint; you port-forward over SSM).
  [Install guide](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html).
- **For CDC only — your host subnet's CIDR.** You pass it to the cdc-stack so MSK admits
  the host on port 9098 for the in-process seed (see
  [Admit the host to MSK](#5-admit-the-host-to-msk-on-9098-cdc-only) below).
- **A way for the host to fetch the app source.** By default (`SourceMode=git`) it clones
  the public repo over HTTPS — no credentials. If the host's network can't reach the
  repo, upload a tarball of your checkout to a bucket this account owns and use
  `SourceMode=s3` (`SourceS3Uri`): the host downloads it only from a bucket this account
  owns (`aws s3api get-object --expected-bucket-owner`), so a bucket by that name in another
  account is refused.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 2. Required / key parameters

| Parameter | Required | Default | What it is |
| --- | --- | --- | --- |
| `VpcId` | yes | — | VPC of the source DB / MSK (same region as DSQL). |
| `HostSubnetId` | yes | — | A **NAT-egress private subnet** of `VpcId`, co-located with the MSK. |
| `DsqlClusterArn` | yes | — | Target DSQL cluster (scopes `dsql:DbConnect`). |
| `SourceDbSecurityGroupId` / `SourceDbCidr` | one required | `""` | Opens host egress to the source DB (SG preferred over a raw CIDR). |
| `SourceMode` | no | `git` | `git` (clone `SourceRepoUrl@SourceRepoRef` over public HTTPS) or `s3` (tarball from `SourceS3Uri`). |
| `SourceS3Uri` | if `s3` | `""` | `s3://…/source.tar.gz` of the repo root — the temporary "run my local copy" path. The bucket must be this account's: the host's download asserts it. `SourceMode=s3` adds to the host role a grant of `s3:GetObject` on this one object. |
| `MskEgressCidr` | no | `0.0.0.0/0` | CIDR the host may reach MSK on 9098 for the in-process seed; narrow to the connector subnet CIDR for least privilege. |
| `InstanceType` | no | `t3.large` | Control-plane host size. |
| `StateVolumeSizeGiB` | no | `20` | Retained EBS state volume; size up for a large-table Full Load's local CSV spillover. |
| `SourceSecretArn` | no | `""` | Only to reuse an existing source-creds secret (else enter username/password in the UI). |
| `EnableActivityLogCloudWatch` | no | `false` | `true`: the app mirrors each activity-log event to stdout as a JSON line, which journald captures on this host (`journalctl -u dsql-migrator`), not CloudWatch. **Settings → Activity log** (*Mirror to the system journal*) also switches it at runtime; a restart returns it to the value in `/etc/dsql-migrator.env` (see [§3](#3-deploy)). |
| `EnableAiAssist` / `BedrockModelId` / `BedrockRegion` | no | off / `global.anthropic.claude-sonnet-5` | Opt-in Bedrock AI assist (on EC2 the IAM scope is derived from the model). |
| `KeyName` | no | `""` | Optional SSH key; SSM is the primary access path, so usually left empty (the host has no inbound rule at all). |

> [!WARNING]
> The stack name **must not start with `dsql-cdc-` or `mysql-dsql-cdc-`** (either
> prefix falls inside the CDC deploy role's scope — `dsql-cdc-*` is the canonical
> cdc-stack family and `mysql-dsql-cdc-*` is the still-accepted legacy family).
> `dsql-migration-toolkit-ec2` is a good choice.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 3. Deploy

Three ways to deploy this stack (`deploy/cloudformation-ec2.yaml`) — **pick one** (all
produce the same host; parameters are in the table above):

| | Option | Best for |
| --- | --- | --- |
| **A** | **AI coding agent** | Easiest, least error-prone — you use Claude Code / Kiro / Cursor. |
| **B** | **AWS Console** | Guided form with native pickers (recommended). |
| **C** | **AWS CLI** | Scriptable / repeatable deploys. |

#### Option A — Easiest: let an AI coding agent deploy it

An agent with shell access (**Claude Code, Kiro, Cursor, or any agent that can run the
AWS CLI**) can discover the parameters from your account and run this deploy for you —
the same idea as [Option A for Fargate](#2-deploy-the-app-stack), but targeting the
EC2-from-source stack (reach the UI over an SSM port-forward; no ALB/Cognito). You need
the cloned repo and **AWS credentials usable in the agent's shell**
(`aws sts get-caller-identity` should succeed). Paste this prompt (fill the two blanks):

```text
Deploy this repo's single-EC2-host app-stack (deploy/cloudformation-ec2.yaml) to my
AWS account by following deploy/DEPLOYMENT.md ("Run on a single EC2 host").

Target Aurora DSQL cluster: <DSQL cluster ARN or endpoint>
Source database: <RDS/Aurora identifier — or "I'll enter it in the UI later">

Steps:
1. Read deploy/DEPLOYMENT.md ("Run on a single EC2 host") and the parameters in
   deploy/cloudformation-ec2.yaml.
2. DISCOVER (read-only), don't ask, wherever you can: derive the region from the DSQL
   ARN/endpoint; find the source DB's VpcId; pick HostSubnetId = a NAT-egress PRIVATE
   subnet of that VPC (its route table has 0.0.0.0/0 -> a NAT gateway), co-located with
   the MSK if I'll run CDC; read that subnet's CIDR for MskEgressCidr; find the source
   DB's SourceDbSecurityGroupId and its port (SourceDbPort: 3306 for MySQL, 5432 for
   PostgreSQL); confirm the DsqlClusterArn.
3. Show me the full resolved parameter set and the exact `aws cloudformation deploy`
   command, and WAIT for my approval before creating anything. Ask me ONLY what you
   truly can't infer — chiefly: whether I'll run CDC (affects the subnet choice and
   MskEgressCidr), SourceMode git (default; clones the public repo) vs s3, and whether
   to enable AI assist (Amazon Bedrock).
4. On my OK, deploy — stage the template with --s3-bucket (it exceeds CloudFormation's
   51,200-byte inline limit) in a bucket whose name ends in a random suffix, after
   `aws s3api head-bucket --expected-bucket-owner` confirms this account owns it (stop if
   it does not); use --capabilities CAPABILITY_IAM CAPABILITY_NAMED_IAM;
   name the stack dsql-migration-toolkit-ec2 (it must NOT start with dsql-cdc- or
   mysql-dsql-cdc-). Wait
   for CREATE_COMPLETE, then tell me how to reach the UI over an SSM port-forward.

Guardrails: single region only (the DSQL cluster's); read/describe before you create;
never modify or delete existing resources; treat everything as production; stop and ask
if anything is ambiguous or a step fails.
```

**Review the resolved parameters before you approve** — you own the AWS actions it runs
on your credentials. To tear it down later, tell the agent *"delete the
`dsql-migration-toolkit-ec2` stack"* and it follows [Teardown](#6-teardown).

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

#### Option B — Recommended: AWS Console (guided form)

Upload the template and fill the guided form (native pickers for `VpcId` /
`HostSubnetId`; the Console stages the template for you, so no S3 bucket is needed). The
steps match [Option B — AWS Console](#2-deploy-the-app-stack) above — just pick this
template, enter the EC2 parameters above, and name the stack `dsql-migration-toolkit-ec2`.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

#### Option C — AWS CLI

One `aws cloudformation deploy`:

```bash
# --- Your environment (edit these) -------------------------------------------
export AWS_REGION=us-east-1
export ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
export VPC_ID=vpc-0a1b2c3d4e5f6a7b8
# HostSubnetId: a NAT-egress private subnet in VPC_ID, co-located with the MSK
export HOST_SUBNET_ID=subnet-0123456789abcdef0
export DSQL_CLUSTER_ARN=arn:aws:dsql:us-east-1:123456789012:cluster/f0a1b2c3d4e5f6a7b8c9d0e1f2
export SOURCE_DB_SG=sg-0a1b2c3d4e5f6a7b8
# -----------------------------------------------------------------------------

# The host subnet's CIDR — scopes the host's egress to MSK (MskEgressCidr below) and,
# for CDC, admits the host on 9098 (see "Admit the host to MSK"):
export HOST_SUBNET_CIDR=$(aws ec2 describe-subnets --subnet-ids "$HOST_SUBNET_ID" \
  --region "$AWS_REGION" --query 'Subnets[0].CidrBlock' --output text)

# This template exceeds the 51,200-byte CloudFormation inline-upload limit, so the CLI
# needs an S3 bucket to stage it. Create one once, or reuse a bucket you already have
# (set TEMPLATE_BUCKET to its name and skip "s3 mb"). The random suffix keeps another
# AWS account from creating the name first.
export TEMPLATE_BUCKET=mysql-dsql-migrator-templates-$ACCOUNT-$(openssl rand -hex 4)
aws s3 mb "s3://$TEMPLATE_BUCKET" --region "$AWS_REGION"
# Fails unless this account owns the bucket. Do not run the deploy below if it fails.
aws s3api head-bucket --bucket "$TEMPLATE_BUCKET" --expected-bucket-owner "$ACCOUNT"
```

The deploy repeats the `head-bucket` check and runs only if it succeeds:

```bash
aws s3api head-bucket --bucket "$TEMPLATE_BUCKET" --expected-bucket-owner "$ACCOUNT" \
  && aws cloudformation deploy \
  --template-file deploy/cloudformation-ec2.yaml \
  --stack-name dsql-migration-toolkit-ec2 \
  --region "$AWS_REGION" \
  --s3-bucket "$TEMPLATE_BUCKET" \
  --capabilities CAPABILITY_IAM CAPABILITY_NAMED_IAM \
  --parameter-overrides \
    VpcId="$VPC_ID" \
    HostSubnetId="$HOST_SUBNET_ID" \
    DsqlClusterArn="$DSQL_CLUSTER_ARN" \
    SourceDbSecurityGroupId="$SOURCE_DB_SG" \
    MskEgressCidr="$HOST_SUBNET_CIDR"
    # Default SourceMode=git clones the public repo (no credentials). If the host
    # cannot reach it, add:  SourceMode=s3 SourceS3Uri=s3://$TEMPLATE_BUCKET/dsql-src.tar.gz
    # (the host downloads it only from a bucket this account owns)
```

First boot takes ~3–4 min: the host installs Python 3.12 + wheels over 443, runs
`uv sync --extra cdc-external` (which brings in `kafka-python` + the MSK IAM signer for
the in-process seed), then starts the service. Progress is in
`/var/log/dsql-migrator-userdata.log` (readable by root only, so use `sudo`) on the host.

> [!IMPORTANT]
> **The host takes its settings and its code at first boot only.** When the instance
> first launches, the startup script writes the app's settings to
> `/etc/dsql-migrator.env` and fetches the source. A later stack update that changes one
> of the parameters below restarts the host without applying the change: the app comes
> back with the settings and the code it first booted with, while the stack's IAM
> policies and outputs follow the new values.
>
> - `AppPort`, `EnableActivityLogCloudWatch`, `BedrockModelId`, `BedrockRegion`,
>   `SourceSecretArn` and `DsqlClusterArn` are lines of that file
>   (`DSQL_MIGRATOR_APP_PORT`, `DSQL_MIGRATOR_ACTIVITY_LOG_STDOUT`, `BEDROCK_MODEL_ID`,
>   `BEDROCK_REGION`, `DSQL_MIGRATOR_SOURCE_SECRET_ARN`, `DSQL_MIGRATOR_DSQL_CLUSTER_ARN`).
>   After the stack update, open an SSM session to the host and replace the line without
>   opening the file, which also holds the app's cookie-signing secret: an editor or `cat`
>   would show the secret on screen, and so in the session log if Session Manager keeps
>   one. Then restart the app. For `DSQL_MIGRATOR_ACTIVITY_LOG_STDOUT`, for example:
>
>   ```bash
>   sudo sed -i '/^DSQL_MIGRATOR_ACTIVITY_LOG_STDOUT=/d' /etc/dsql-migrator.env
>   echo 'DSQL_MIGRATOR_ACTIVITY_LOG_STDOUT=true' | sudo tee -a /etc/dsql-migrator.env >/dev/null
>   sudo systemctl restart dsql-migrator
>   ```
>
> - `SourceMode`, `SourceS3Uri`, `SourceRepoUrl` and `SourceRepoRef` are read at first
>   boot only: changing them later changes nothing on the host.
> - So a host runs the version it first booted with. To run a newer one -- for example one
>   with the S3 bucket owner check -- deploy a new stack with it (or replace the instance),
>   and if the host deployed CDC infrastructure, first follow *Ran an earlier version in
>   this account?* in the ECS Fargate security notes: its checks apply to a host too.
>
> `EnableAiAssist`, `BedrockModelArns`, `SourceDbSecurityGroupId`, `SourceDbCidr`,
> `SourceDbPort`, `HttpsEgressCidr` and `MskEgressCidr` take effect on the update (they
> set IAM policies and security-group rules), and so does `InstanceType`, with a
> restart. A larger `StateVolumeSizeGiB` grows the volume but not its file system: run
> `sudo xfs_growfs /var/lib/dsql-migrator` on the host. Check the change set before you
> execute an update: once AWS publishes a newer Amazon Linux 2023 image, every update
> also replaces the instance (the template always takes the latest image). A replacement
> through a stack update has not been tested, so do not execute one while a migration
> runs. A restart or a replacement stops any Full Load or Validation in progress.

> [!WARNING]
> **A host created from an earlier template needs two fixes by hand.** Its startup script
> runs only when an instance first launches, so the fixed script reaches only a host
> launched from this template: a stack update that keeps the host stops and starts it
> without running the script again. Such a host names its state volume by device
> (`grep ' /var/lib/dsql-migrator ' /etc/fstab` prints a line that starts with `/dev/`), and
> its startup log holds the cookie-signing secret
> (`sudo grep -c STORAGE_SECRET= /var/log/dsql-migrator-userdata.log` prints `1`). Run the
> commands in an SSM session to the host, except the one for your own machine.
>
> **Before the host next stops and starts (a stack update to this template does), name the
> state volume by its UUID.** NVMe device names follow the order the devices answer at boot
> and can change from one boot to the next. `/etc/fstab` then names another device, the
> volume is not mounted, and the app, which does not wait for it, cannot open its state and
> restarts every 5 seconds. Name the volume by its file-system UUID and make the app require
> it (nothing restarts):
>
> ```bash
> STATE_UUID=$(sudo blkid -s UUID -o value "$(readlink -f /dev/sdf)") &&
>   sudo sed -i "s|^/dev/[^ ]* /var/lib/dsql-migrator |UUID=$STATE_UUID /var/lib/dsql-migrator |" /etc/fstab
> sudo mkdir -p /etc/systemd/system/dsql-migrator.service.d
> printf '[Unit]\nRequiresMountsFor=/var/lib/dsql-migrator\n' |
>   sudo tee /etc/systemd/system/dsql-migrator.service.d/state-volume.conf >/dev/null
> sudo systemctl daemon-reload
> grep ' /var/lib/dsql-migrator ' /etc/fstab
> ```
>
> The last command prints the volume's line, which now starts with `UUID=`. If
> `findmnt /var/lib/dsql-migrator` prints nothing, the volume is not mounted now:
> `sudo systemctl restart dsql-migrator` mounts it, then starts the app.
>
> **Remove the cookie-signing secret from the startup log.** The script traced each command
> it ran into `/var/log/dsql-migrator-userdata.log`, the one that read the secret with its
> value, and any local user could read the log. Delete that line and make the log readable
> by root only (nothing restarts):
>
> ```bash
> sudo sed -i '/STORAGE_SECRET=/d' /var/log/dsql-migrator-userdata.log
> sudo chmod 600 /var/log/dsql-migrator-userdata.log
> ```
>
> **Then rotate the secret when no migration is in progress: before one starts, or after
> Cut over.** It signs only the UI's session cookie (it is no database or AWS credential),
> but whoever has read the log, or a copy of it, can forge that cookie until the secret
> changes. A new value starts every browser on a new session, and the progress the app
> saved for the old sessions is not restored: the Evaluation report, Schema Conversion
> choices and DDL edits, the Data Migration selection (an interrupted Full Load cannot be
> resumed), and what CDC and Cut over recorded. The migrated data, Aurora DSQL and a
> deployed CDC pipeline are not touched. On your own machine or in AWS CloudShell (the
> host's role can only read the secret), give the secret a new value. The commands pass the
> new value through a pipe and never put it on a command line (which other programs on the
> machine can read while the command runs):
>
> ```bash
> SECRET_ARN=$(aws cloudformation describe-stack-resource --stack-name dsql-migration-toolkit-ec2 \
>   --logical-resource-id StorageSecret --region "$AWS_REGION" \
>   --query StackResourceDetail.PhysicalResourceId --output text)
> aws secretsmanager get-random-password --password-length 64 --exclude-punctuation \
>   --region "$AWS_REGION" --query RandomPassword --output text | tr -d '\n' |
>   aws secretsmanager put-secret-value --secret-id "$SECRET_ARN" --region "$AWS_REGION" \
>   --secret-string file:///dev/stdin
> echo "$SECRET_ARN"
> ```
>
> The host copied the secret into `/etc/dsql-migrator.env` at first boot. On the host, write
> the new value there and restart the app (the restart stops a Full Load or Validation in
> progress):
>
> ```bash
> SECRET_ARN=arn:aws:secretsmanager:us-east-1:123456789012:secret:StorageSecret-a1B2c3D4e5F6-GhIjKl  # printed above
> AWS_REGION=us-east-1  # the stack's region
> S=$(aws secretsmanager get-secret-value --secret-id "$SECRET_ARN" --region "$AWS_REGION" \
>   --query SecretString --output text) &&
>   sudo sed -i '/^DSQL_MIGRATOR_STORAGE_SECRET=/d' /etc/dsql-migrator.env &&
>   printf 'DSQL_MIGRATOR_STORAGE_SECRET=%s\n' "$S" | sudo tee -a /etc/dsql-migrator.env >/dev/null &&
>   unset S && sudo systemctl restart dsql-migrator
> ```

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 4. Reach the UI (SSM port-forward)

The stack outputs `HostInstanceId` and a ready-to-run `SsmPortForwardCommand`:

```bash
INSTANCE_ID=$(aws cloudformation describe-stacks --stack-name dsql-migration-toolkit-ec2 \
  --region "$AWS_REGION" --query "Stacks[0].Outputs[?OutputKey=='HostInstanceId'].OutputValue" --output text)

aws ssm start-session --target "$INSTANCE_ID" \
  --document-name AWS-StartPortForwardingSession \
  --parameters '{"portNumber":["8080"],"localPortNumber":["8080"]}' \
  --region "$AWS_REGION"
```

Open `http://localhost:8080` → the tool UI loads (the same guided workflow). Check the
service health over SSM Run Command with `systemctl is-active dsql-migrator.service` and
`journalctl -u dsql-migrator`.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 5. Admit the host to MSK on 9098 (CDC only)

For CDC the host seeds Kafka in-process, so it must reach MSK Serverless on 9098 — the
cdc-stack admits it via its `HostSubnetCidr` parameter (which adds the connector-SG
ingress). **On this EC2 host that's automatic:** the host derives its own subnet CIDR at
boot and the tool passes it when you **Deploy CDC infrastructure** from the UI — you set
nothing. (You'd only pass `HostSubnetCidr` by hand if you deploy the cdc-stack yourself,
outside the tool.) Either way, if the host can't reach MSK, **Start CDC fails loudly
before creating any connector** (`CdcDeployError`) — never a silent gap.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 6. Teardown

An app stack created from an earlier version of this guide is named `mysql-dsql-migrator`
(`mysql-dsql-migrator-ec2` on a single EC2 host) and keeps that name: CloudFormation cannot
rename a stack. Use your stack's name in the update and teardown commands.

If you deployed CDC, remove it **first, while the host is still running** — on the
**Data Migration** step, use **Delete all CDC infrastructure**. That teardown runs from
the app on the host, so deleting the host first leaves you to remove the cdc-stack by
hand (`aws cloudformation delete-stack`). Then tear down the EC2 host:

```bash
# Deletes only if a stack of this name exists: describe-stacks fails otherwise. Without
# that check, delete-stack and its waiter both succeed for a wrong name and delete nothing.
aws cloudformation describe-stacks --stack-name dsql-migration-toolkit-ec2 --region "$AWS_REGION" >/dev/null \
  && aws cloudformation delete-stack --stack-name dsql-migration-toolkit-ec2 --region "$AWS_REGION" \
  && aws cloudformation wait stack-delete-complete --stack-name dsql-migration-toolkit-ec2 --region "$AWS_REGION"
```

> [!WARNING]
> The state EBS volume has **`DeletionPolicy: Retain`** by design, so it **survives
> stack deletion** — delete it manually if you don't want to keep it (find it by the
> `aws:cloudformation:stack-name` tag).

If you deployed CDC, the app also created its plugin bucket:
`mysql-dsql-migrator-plugins-<account>-<region>-an`, or
`mysql-dsql-migrator-plugins-<account>-<region>`, the name earlier versions created (a
deployment that has it keeps using it, and me-south-1 and me-central-1 always use it). No
stack owns it, so it survives too, and nothing prunes it: it keeps every CDC plugin file a
deploy uploaded (`cdc-plugins/<hash>/<file>`, up to about 31 MiB each). Every deployment of
the tool in this account and region uses it; once none of them is still in use, delete it
for a clean slate. This cannot be undone; the tool creates a bucket again when it next
needs one, and never uses one that another account owns. Run both commands: each deletes
its bucket only if the bucket exists and this account owns it; otherwise its `head-bucket`
check fails (404 or 403) and nothing is deleted:

```bash
aws s3api head-bucket --bucket "mysql-dsql-migrator-plugins-<account>-<region>-an" \
  --expected-bucket-owner "<account>" \
  && aws s3 rb "s3://mysql-dsql-migrator-plugins-<account>-<region>-an" --force --region "$AWS_REGION"
aws s3api head-bucket --bucket "mysql-dsql-migrator-plugins-<account>-<region>" \
  --expected-bucket-owner "<account>" \
  && aws s3 rb "s3://mysql-dsql-migrator-plugins-<account>-<region>" --force --region "$AWS_REGION"
```

---

<br>

## Environment variables

Everything is set in the UI with sensible defaults; most operators never touch these.

Read from environment variables (no config file, no persisted credentials). On
Fargate, set these in the ECS task definition. Five of the Full Load / Validation
knobs below (`FULL_LOAD_TABLE_PARALLELISM`, `FULL_LOAD_BATCH_PARALLELISM`,
`FULL_LOAD_BATCH_ROWS`, `FULL_LOAD_READER_SHARDS` and `VALIDATE_MAX_WORKERS`) can
also be retuned **at runtime** from the sidebar's **Settings** (the Full Load and
Validation tabs) — no redeploy; resets on restart.

| Variable | Default | Description |
| --- | --- | --- |
| `DSQL_MIGRATOR_APP_HOST` | `127.0.0.1` | Host/interface the UI binds to. |
| `DSQL_MIGRATOR_APP_PORT` | `8080` | Port the UI listens on. |
| `DSQL_MIGRATOR_AWS_REGION` | _(unset)_ | AWS region for boto3 clients. |
| `DSQL_MIGRATOR_AWS_PROFILE` | _(unset)_ | Optional global AWS named profile; falls back to the standard chain. Only the (non-secret) name is stored. |
| `DSQL_MIGRATOR_JOB_STATE_PATH` | `job_state.sqlite` | Full Load job snapshots (status, per-table progress, watermark) for resume after restart. |
| `DSQL_MIGRATOR_ACTIVITY_LOG_PATH` | `migration_activity.log` | Structured activity log (one UTC-timestamped JSON line per event); downloadable from the UI, size-capped/rotated (~20 MB × 4 backups). |
| `DSQL_MIGRATOR_SESSION_STATE_PATH` | `session_state.sqlite` | Per-session non-secret workbench state so a reconnecting browser resumes. Pair with `DSQL_MIGRATOR_STORAGE_SECRET`. Local disk — the Fargate deploy uses the durable S3 store below instead. |
| `DSQL_MIGRATOR_SESSION_STATE_BUCKET` | _(unset)_ | Durable S3 store for the per-session snapshot, so resume survives a Fargate task replacement (a redeploy), not just an in-task restart. The Fargate deploy auto-sets it to the managed plugin bucket (no setup): it sets the bucket's earlier name, `mysql-dsql-migrator-plugins-<account>-<region>`, which the app reads as its managed bucket: `mysql-dsql-migrator-plugins-<account>-<region>-an` for a new deployment, the earlier-named bucket for a deployment that has it (the *Managed bucket ownership* security note above). Leave unset locally to use the SQLite path above. `DSQL_MIGRATOR_JOB_STATE_BUCKET` does the same for the Full Load job snapshots. Any other name is used as given. Every request to either bucket names this identity's own AWS account as its expected owner, so a bucket another account owns is never used: when the app has no bucket it can use, no state is saved or restored, the app shows the refusal above every screen, and the activity log records it. |
| `DSQL_MIGRATOR_FULL_LOAD_TABLE_PARALLELISM` | `4` (≤16) | Tables, or parts of a large table, loaded concurrently (one worker process each). For a large run, set it to the task's vCPU count, up to 16. |
| `DSQL_MIGRATOR_FULL_LOAD_BATCH_PARALLELISM` | `8` (≤32) | At most this many in-flight `INSERT … ON CONFLICT` batches per table or part (within that, up to 2 per key range it is read in, never fewer than 4 unless this is lower), and 128 per run: a key range of an Aurora DSQL table takes about 20,000 rows/s whatever the batches in flight (measured in October 2026, before Aurora DSQL's November 2026 storage upgrade, which AWS says raises write throughput), so more batches only add commit latency and Aurora DSQL compute cost. |
| `DSQL_MIGRATOR_FULL_LOAD_BATCH_ROWS` | `2000` (≤3000) | Rows per batched write, capped at DSQL's 3000-row per-transaction limit. |
| `DSQL_MIGRATOR_FULL_LOAD_PREFETCH` | `1` (on) | Read-ahead prefetch queue (reader thread fills a bounded queue while writes drain). Keep on; set `0` only to reproduce the pre-prefetch path in an A/B benchmark. |
| `DSQL_MIGRATOR_FULL_LOAD_READER_SHARDS` | `0` (automatic, ≤32) | How many primary-key ranges a large table with an integer leading key column is read and written in, when `FULL_LOAD_TABLE_PARALLELISM` is above 1: `0` = one per 2,500,000 estimated rows from 5,000,000, at most 32; `1` = off; `2`–`32` = exactly that many. PostgreSQL: the ranges share one snapshot. MySQL: one reader session reads them from one snapshot; separate-snapshot parts need an explicit 2 or more in Full load + CDC from a binlog start point. See manual §3.8 / §7.2. |
| `DSQL_MIGRATOR_FULL_LOAD_SHARD_MIN_ROWS` | `1000000` | Minimum estimated rows for a table to be split (automatic also needs 5,000,000); smaller tables use one reader. |
| `DSQL_MIGRATOR_VALIDATE_MAX_WORKERS` | `4` (≤32) | Tables compared concurrently in Validation. `1` = sequential. |
| `DSQL_MIGRATOR_LOG_LEVEL` | `INFO` | Startup log level; `DEBUG` adds a stacktrace (call stack only) to failure events. Also changeable at runtime via **Settings → Activity log** (*Log level*). |
| `DSQL_MIGRATOR_ACTIVITY_LOG_STDOUT` | `false` | Mirror activity-log events to stdout (→ CloudWatch on ECS, → journald on the EC2 host). Also toggleable at runtime via **Settings → Activity log** (*Mirror to CloudWatch Logs* on ECS, *Mirror to the system journal* on the EC2 host). |
| `BEDROCK_MODEL_ID` | `global.anthropic.claude-sonnet-5` | Bedrock model / inference-profile id for AI assist. Always a `global.*` profile: those are reachable from any commercial region, while a `us.*` profile only resolves from us-east-1/us-east-2/us-west-2. |
| `BEDROCK_REGION` | _(unset)_ | Region for Amazon Bedrock calls. |

AI assist is off by default and enabled in the UI, which also offers a **Verify AI
access** preflight (a minimal call to the configured model — and, if Bedrock rejects
that model as unavailable or denies it for a reason other than its model agreement, to
a fallback model, which Connect then selects with a warning; reports actionable
failures). Each model must also be enabled once for your AWS account — its agreement
accepted by someone with AWS Marketplace permissions (manual
[Chapter 2](../docs/manual/en/02-evaluation-and-schema-conversion.md)).
Full background on the tuning knobs: manual
[Performance and tuning](../docs/manual/en/07-performance-and-tuning.md).

> **Note** — CDC scaling is inferred, not set here. The connector knobs (per-table topic
> partitions, sink `tasks.max`, MSK Connect MCUs) are derived from the captured-table
> count at cdc-stack deploy time; advanced env overrides
> (`DSQL_MIGRATOR_CDC_TOPIC_PARTITIONS` / `_SINK_TASKS_MAX` / `_MCU_COUNT`) are
> documented in manual [§7.2 — CDC](../docs/manual/en/07-performance-and-tuning.md).

## Appendix — Build your own image (ECS Fargate; restricted network only)

> [!NOTE]
> **This applies to the ECS Fargate deployment only** — the single-EC2-host mode runs
> from source and uses no container image, so it never needs this.
>
> **And most Fargate deployments skip it too.** The image is published to ECR Public and
> CloudFormation pulls it by default — you build nothing. Build your own image only
> if your network can't reach ECR Public (then pass the result as
> `ContainerImageUri`). Pick Option A or B below; both create the ECR repository,
> build `deploy/Dockerfile` for `linux/amd64`, push to ECR, and print the image URI.

### Option A — local build (requires a Docker-compatible runtime)

```bash
export AWS_REGION=us-east-1
# The tag defaults to the project version:
deploy/build_and_push.sh
# or pin an explicit tag:
deploy/build_and_push.sh 0.1.0
```

<!-- markdownlint-disable-next-line -->
Requires a running `docker` daemon (Docker Desktop, or `brew install colima
docker && colima start`).

### Option B — cloud build with AWS CodeBuild (no local Docker)

Deploy the build infrastructure once (ECR repo + S3 source bucket + CodeBuild
project), then run the helper to zip the source, upload it, and start a build:

```bash
export AWS_REGION=us-east-1

# One-time: provision the build infrastructure.
aws cloudformation deploy \
  --template-file deploy/codebuild.yaml \
  --stack-name mysql-dsql-migrator-build \
  --capabilities CAPABILITY_IAM \
  --region "$AWS_REGION"

# Each build: zip + upload source, run CodeBuild, wait, print the image URI.
# The tag defaults to the project version:
deploy/build_in_codebuild.sh
# or pin an explicit tag:
deploy/build_in_codebuild.sh 0.1.0
```

CodeBuild runs Docker in its managed (privileged) environment, so your machine
only needs the AWS CLI. The image is built for `linux/amd64` and pushed to the
same ECR repository.

> [!TIP]
> Use an immutable tag (or an image digest) per release so deployments are
> reproducible.
