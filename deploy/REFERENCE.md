# Deployment Reference — Aurora DSQL Migration Toolkit (app-stack)

_Language: **English** | [한국어](REFERENCE.ko.md) | [日本語](REFERENCE.ja.md)_

The details behind the [deployment guide](DEPLOYMENT.md). To deploy, update or delete the tool, start
there: you need this page only for deploying by hand, for a setting the guide does not cover, or
for a security review.

- [Deploy by hand (Console or AWS CLI)](#deploy-by-hand-console-or-aws-cli)
- [Parameter reference](#parameter-reference)
- [Task sizing — `ContainerCpu` / `ContainerMemory`](#task-sizing--containercpu--containermemory)
- [Point DNS at the ALB — optional (custom domain only)](#point-dns-at-the-alb--optional-custom-domain-only)
- [Create operator users (Cognito) — only with Cognito](#create-operator-users-cognito--only-with-cognito)
- [Verify](#verify)
- [Update by hand, what survives, and rolling back](#update-by-hand-what-survives-and-rolling-back)
- [Enable AI-assisted conversion (optional)](#enable-ai-assisted-conversion-optional)
- [Remove everything, by hand](#remove-everything-by-hand)
- [Single EC2 host](#single-ec2-host)
- [AWS services used](#aws-services-used)
- [Environment variables](#environment-variables)
- [Security notes](#security-notes)
- [Appendix — Build your own image (ECS Fargate only)](#appendix--build-your-own-image-ecs-fargate-only)

## Deploy by hand (Console or AWS CLI)

The command applies `deploy/cloudformation.yaml`. You can deploy the same template yourself and
get the same stack: gather the values, then use the Console or the AWS CLI.

<details>
<summary><b>The values to gather</b> — required and optional parameters</summary>

| What | Parameter | Notes |
| --- | --- | --- |
| A VPC | `VpcId` | Ideally your source DB's VPC, **same region as DSQL**. The subnets below are picked from it. |
| How you will open the app | `AppAccess` | **`session-manager`** for a new stack: no load balancer, certificate or VPN. The form's default is `load-balancer`, so that updating an existing stack keeps its load balancer. |
| Subnets for the task | `ServiceSubnetIds` | They need **egress on 443**. |
| Subnets for the load balancer | `AlbSubnetIds` | Two, in distinct AZs. With `session-manager` the form still asks: give the task's subnets. |
| An ACM certificate | `CertificateArn` | Only for a load balancer. Same region. No domain? Run `AWS_REGION=<region> deploy/create_test_cert.sh` for a self-signed test cert. |
| The DSQL cluster ARN | `DsqlClusterArn` | The migration target. |
| Source-DB reachability | `SourceDbSecurityGroupId` (preferred) or `SourceDbCidr` | One of the two. |
| Who can open the app | `AllowedIngressCidr` | Only for a load balancer. Default `10.0.0.0/8`. Set your VPC's or VPN's range if it is outside that, such as `172.31.0.0/16`. |

Source-DB credentials go in the UI **after** deploy (no AWS secret unless you reuse one);
every other parameter keeps a sensible default.

### Good to know before you fill the form

> [!IMPORTANT]
> **Start with the VPC.** Use the one your source RDS/Aurora (MySQL or PostgreSQL) already lives
> in — same region as DSQL — and pick the subnets from it. **The VPC must be owned by this account** —
> a RAM-shared (cross-account) VPC is not supported, because the CDC deploy role's
> EC2 permissions are scoped to the deploying account, so the connector's ENI
> create would fail with `AccessDenied`.

### Optional values (sensible defaults otherwise)

| Optional | Parameter | When you need it |
| --- | --- | --- |
| **Source secret ARN** | `SourceSecretArn` | Only to **reuse an existing** Secrets Manager secret for the source creds. Leave empty to use username/password in the UI (the common case). |
| **Source DB reachability** | `SourceDbSecurityGroupId` (preferred) / `SourceDbCidr` | **Provide at least one** so the task gets egress to the source DB on `SourceDbPort`. `SourceDbSecurityGroupId` scopes egress to the source DB's SG; use `SourceDbCidr` if you have no SG id. With both empty the deploy is rejected (the task would have no route to the source). |
| **Custom domain** | `AppDomainName` | Only if you front the ALB with your own Route 53 domain. |
| **Aurora DSQL over PrivateLink** | `DsqlEndpoint` | Only if the app reaches the cluster through a VPC endpoint: the cluster's host name there. `aws dsql get-vpc-endpoint-service-name --identifier <cluster ID>` returns it as `clusterVpcEndpoint`. |
| **Public access / Cognito** | `AlbScheme`, `AllowedIngressCidr`, `EnableCognitoAuth`, `CognitoDomainPrefix` | Only to expose the UI publicly behind a load balancer; defaults keep it `internal` (no login). |
| **AI assist** | `EnableAiAssist`, `BedrockModelId`, `BedrockRegion` | Only to enable Amazon Bedrock-assisted conversion (pick a model; IAM allows any Anthropic model unless `BedrockModelArns` narrows it). |
| **Custom image / sizing** | `ContainerImageUri`, `ContainerCpu`, `ContainerMemory` | Only for a private-ECR image or non-default task size. |

</details>

<details>
<summary><b>AWS Console</b> — guided form</summary>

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
| `AppAccess` | **`session-manager`** — you open the app on your own machine with `uv run dsql-migration-toolkit open`. Choose `load-balancer` only for a team that reaches the VPC over a VPN, or for public access. |
| `AlbSubnetIds` | Subnet multi-select — with `session-manager`, the same subnets as `ServiceSubnetIds`. With a load balancer, **2 subnets in distinct AZs** (see **Which subnets to pick** below; the list also shows other VPCs, and one of theirs fails the deploy). |
| `ServiceSubnetIds` | Subnet multi-select — **private subnets** with a NAT gateway (or reuse the ALB subnets + set `AssignPublicIp=ENABLED` if you have no private/NAT subnets). |
| `CertificateArn` | Empty with `session-manager`. With a load balancer, the ACM cert ARN for HTTPS — **no domain? see the command just below.** |
| `DsqlClusterArn` | The target Aurora DSQL cluster ARN. |
| `SourceDbSecurityGroupId` (or `SourceDbCidr`) | One of the two — scopes the task's egress to the source DB. Prefer the security-group id; use the CIDR only if you have none. |

**Optional:** leave `SourceSecretArn` empty unless reusing an existing source
secret — you'll enter the source username/password in the UI after deploy, and the host too unless
you fill `SourceDbEngine` and `SourceDbHost`.

> [!TIP]
> **No ACM certificate yet?** Generate a self-signed **test** cert in one line, then
> paste the ARN it prints into `CertificateArn` (browsers warn; test only — for prod,
> request a real ACM cert for a domain you own instead):

```bash
AWS_REGION=<region> deploy/create_test_cert.sh
#  → prints:  CertificateArn=arn:aws:acm:<region>:<account>:certificate/xxxx
```

**Opening a load balancer from the internet?** It is `internal` by default
(reachable only from inside the VPC/VPN). With `AppAccess=load-balancer`, there are two ways to
open it from outside — pick A or B:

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
outbound CIDR for reaching AWS APIs (DSQL, Secrets Manager, ECR, CloudWatch, and RDS
if the source's password is in Secrets Manager) via NAT/IGW; only tighten it if you front
all of those with VPC endpoints (PrivateLink), otherwise the task can't pull its image or
reach DSQL and fails to start. → **Next**.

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
> If you picked **A** (Cognito) above, set `EnableCognitoAuth=true`,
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

**6. Wait.** The stack moves through `CREATE_IN_PROGRESS` →
   `CREATE_COMPLETE` (a few minutes; watch the **Events** tab).

**7. Open it — you should see the tool.** From a checkout of this repository, run
   `uv run dsql-migration-toolkit open --region <region>` (see
   [Open the app](DEPLOYMENT.md#open-the-app)). With a load balancer, open **`AppUrl`** from the
   **Outputs** tab instead, from inside the VPC. The **Aurora DSQL Migration Toolkit** UI loads — the
   guided workflow starting at **Connect** (Connect → Evaluation → Schema
   Conversion → Data Migration → Validation → Cut over). If it loads, the
   deployment is done; enter your source DB credentials at **Connect** to begin.

</details>

<details>
<summary><b>AWS CLI</b> — commands to copy</summary>

Set your environment as shell variables once; the command itself is identical for
every customer. The minimal (Dev/Test) deploy:

```bash
# --- Your environment (edit these) -------------------------------------------
export AWS_REGION=us-east-1
# VpcId: recommended -- the VPC of the source DB
export VPC_ID=vpc-0a1b2c3d4e5f6a7b8
# ServiceSubnetIds: private subnets with a NAT gateway
export SERVICE_SUBNET_IDS=subnet-0123456789abcdef0,subnet-0fedcba987654321f
export DSQL_CLUSTER_ARN=arn:aws:dsql:us-east-1:123456789012:cluster/f0a1b2c3d4e5f6a7b8c9d0e1f2
export SOURCE_DB_SG=sg-0a1b2c3d4e5f6a7b8
# -----------------------------------------------------------------------------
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
needs an S3 bucket to stage it (the Console does this for you). Create one once, or reuse a bucket you already have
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
    AppAccess=session-manager \
    VpcId="$VPC_ID" \
    AlbSubnetIds="$SERVICE_SUBNET_IDS" \
    ServiceSubnetIds="$SERVICE_SUBNET_IDS" \
    DsqlClusterArn="$DSQL_CLUSTER_ARN" \
    SourceDbSecurityGroupId="$SOURCE_DB_SG" \
    EnableAiAssist=true \
    BedrockRegion="$AWS_REGION" \
    BedrockModelId=global.anthropic.claude-sonnet-5
    # BedrockModelId default shown
    # SourceSecretArn=...   # optional — only to reuse an existing source secret
```

The three AI lines turn on [AI assist](#enable-ai-assisted-conversion-optional), which also needs
the model enabled once for your AWS account. Leave them out to deploy without it.

For a load balancer instead of Session Manager, change these. `AlbSubnetIds` takes two subnets in
distinct AZs. Without an ACM certificate, `deploy/create_test_cert.sh` makes a self-signed test one
(no domain needed; browsers warn) and prints its ARN:

```bash
    AppAccess=load-balancer \
    AlbSubnetIds=<subnet ID>,<subnet ID> \
    CertificateArn=<certificate ARN> \
    AllowedIngressCidr=<VPN or VPC range>
```

For external access with Cognito sign-in, use a load balancer with these too:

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
> - **Public load balancer, only for your desktop:** `AlbScheme=internet-facing` **and**
>   `AllowedIngressCidr=<your-public-ip>/32` (get it: `curl https://checkip.amazonaws.com`).
>   The default `10.0.0.0/8` is internal-only and blocks public browsers; never use
>   `0.0.0.0/0` (fully-open additionally requires `EnableCognitoAuth=true`).
> - **Custom domain:** add `AppDomainName=<your-domain>` — see
>   [Point DNS at the ALB](#point-dns-at-the-alb--optional-custom-domain-only).
> - **Custom image:** override `ContainerImageUri` — for a restricted network, a
>   [copy of the published image in your own ECR repository](DEPLOYMENT.md#copy-the-published-image-to-your-own-ecr-repository),
>   or any other image you maintain.
> - **Review changes before applying (production):** add `--no-execute-changeset`
>   to the command above; it prints a change-set ARN instead of deploying. Inspect
>   it with `aws cloudformation describe-change-set --change-set-name <the ARN>
>   --region "$AWS_REGION" --query 'Changes[].ResourceChange.[Action,LogicalResourceId,ResourceType,Replacement]' --output table`,
>   then apply it with `aws cloudformation execute-change-set --change-set-name
>   <the ARN> --region "$AWS_REGION"` once it looks right.

The stack does not change the source's security group:
[let the source accept the app](DEPLOYMENT.md#let-the-source-accept-the-app) before you open Connect.

Read the outputs after it completes:

```bash
aws cloudformation describe-stacks --stack-name dsql-migration-toolkit \
  --region "$AWS_REGION" --query 'Stacks[0].Outputs' --output table
```

Key outputs: `AppAccess`, `ClusterName`, `ServiceName` and `TaskRoleArn`. With a load balancer, also
`AppUrl` and `LoadBalancerDns`, and with a Cognito sign-in `CognitoHostedUiDomain`.

</details>

## Parameter reference

| Parameter | Required | Default | Description |
| --- | --- | --- | --- |
| `VpcId` | yes | — | VPC that can reach the source DB privately. |
| `AppAccess` | no | `load-balancer` | `session-manager`: no load balancer and no inbound rule, and the app listens only on the task's own loopback address. You open it with `dsql-migration-toolkit open`. **Recommended for a new stack**, and what `deploy` chooses. `load-balancer` is the template's default only so that an existing stack keeps its load balancer. |
| `AlbSubnetIds` | yes | — | ≥2 subnets (distinct AZs) for the ALB. Not used with `AppAccess=session-manager`: give the task's subnets. |
| `ServiceSubnetIds` | yes | — | Private subnets for the Fargate task. |
| `AlbScheme` | no | `internal` | `internal` or `internet-facing`. **Recommended: `internal`** (reach via VPN/Direct Connect/peering); use `internet-facing` only with Cognito on. |
| `CertificateArn` | with a load balancer | `""` | ACM cert ARN for the HTTPS (443) listener. |
| `ContainerImageUri` | no | published ECR Public image | Defaults to the image published on ECR Public — no build needed. Override only for a restricted network ([your own copy in ECR](DEPLOYMENT.md#copy-the-published-image-to-your-own-ecr-repository)) or a custom build; prefer an immutable tag or digest. |
| `ContainerCpu` | no | `1024` | Fargate task CPU units. **A MySQL Full Load is CPU-bound** (reading and converting rows keeps about one core busy per table loading at once), so raise this for a large migration and set the Full Load's *Tables in parallel* to the vCPU count, up to 16 — measured, `16384` (16 vCPU) with *Tables in parallel* 16 loaded 16 MySQL tables at **~193K rows/s** with every core busy; `32768` (32 vCPU) is accepted too, but loads no more tables or parts at once (not measured). A PostgreSQL Full Load needs far fewer cores (it is bound by Aurora DSQL). The default `1024` is for evaluation and small loads; use **4096 or higher** for a large Full Load. See [manual §7.2](../docs/manual/en/07-performance-and-tuning.md#72-tuning-parallelism). |
| `ContainerMemory` | no | `2048` | Fargate task memory (MiB) — a **hard limit**: exceed it and the kernel OOM-kills the task (no graceful shutdown, only a CloudWatch spike + ELB timeout). Memory is bounded by the buffered pipeline — roughly `table_parallelism × (prefetch + batch_parallelism) × per-batch-bytes` **summed across the worker processes**, not by table size — and **wide / oversized-LOB rows push per-batch bytes up**. **Sizing:** the default `2048` is for evaluation and small loads; use **≥ 8192** (`8192` itself is valid with `ContainerCpu` `1024`, `2048` or `4096`) for a large Full Load, for tables with large `TEXT`/`BLOB` values, or when you raise the parallelism settings. Must be valid for the CPU (Fargate pairs `256` CPU with 512 MiB, 1 GB or 2 GB, `512` with 1–4 GB, `1024` with 2–8 GB, `2048` with 4–16 GB, `4096` with 8–30 GB, `8192` with 16–60 GB in 4 GB steps, `16384` with 32–120 GB in 8 GB steps, `32768` with 60 GB, 120 GB or 244 GB — see the sizing table below). The app logs a memory high-water and an ~80% pressure warning (in the activity log too) so an approaching OOM is visible before the kill. |
| `FullLoadTableParallelism` | no | `4` | How many tables, or parts of a large table, a Full Load loads at once (1–16): *Tables in parallel* in the app's Settings, which can change it until the app restarts. For a large load, use the task's vCPU count, up to 16. Keep it at 2–4 while the source serves production traffic. |
| `AppPort` | no | `8080` | Container listen port. |
| `AssignPublicIp` | no | `DISABLED` | `ENABLED` to run the task in public subnets without a NAT (test); **recommended: keep `DISABLED`** for production (NAT gateway or VPC endpoints). |
| `AllowedIngressCidr` | no | `10.0.0.0/8` | CIDR allowed to reach the ALB on 443. **Recommended: scope to your network**, not `0.0.0.0/0`. |
| `DsqlClusterArn` | yes | — | Target DSQL cluster ARN (scopes `dsql:DbConnect`). |
| `DsqlEndpoint` | no | `""` | The cluster's host name when the app reaches it through a VPC endpoint (PrivateLink): `<cluster id>.dsql-<suffix>.<region>.on.aws`. Connect starts with it. Empty means the cluster's public name. `deploy` sets it when it finds the endpoint in the VPC. |
| `SourceSecretArn` | no | `""` | **Optional.** Set only to **reuse an existing** Secrets Manager secret for the source creds (scopes `GetSecretValue`). Leave empty to enter username/password in the UI (the common case). |
| `SourceDbSecurityGroupId` | no* | `""` | Source DB SG; **preferred (recommended) egress target** over a raw CIDR. *One of this / `SourceDbCidr` is required. |
| `SourceDbCidr` | no* | `""` | Source DB CIDR (use if no SG id). *One of this / `SourceDbSecurityGroupId` is required. |
| `SourceDbPort` | no | `3306` | Source DB port — **`3306` for MySQL, `5432` for PostgreSQL** (override the default for a PostgreSQL source). |
| `SourceDbHost` | no | `""` | The source's writer endpoint. Connect starts with it, the engine and `SourceDbPort` filled in. Give both, or neither. |
| `SourceDbEngine` | no | `""` | `mysql` or `postgres`: the engine of `SourceDbHost`. `deploy --source` sets both. |
| `HttpsEgressCidr` | no | `0.0.0.0/0` | Destination CIDR for the task's outbound 443 (AWS APIs: DSQL token, Secrets Manager, ECR, CloudWatch, Bedrock, and RDS if the source's password is in Secrets Manager) and 5432 (DSQL). **Recommended: leave the `0.0.0.0/0` default** — the task reaches public AWS endpoints via NAT/IGW. Only tighten (e.g. to your VPC CIDR) when you front *all* those services with interface VPC endpoints (PrivateLink); tightening without them blocks image pull / DSQL and the task fails to start. |
| `EnableCognitoAuth` | no | `false` | ALB authenticates via Cognito (OIDC). Defaults to `false`: an internal ALB (or one scoped to your CIDR) is the access gate and the operator already holds the IAM/DB permissions, so no login is needed. **Required (enforced) only when `AllowedIngressCidr=0.0.0.0/0`.** Needs **both** `CognitoDomainPrefix` and `CognitoAdminEmail` when `true`. |
| `AppDomainName` | no | `""` | DNS name fronting the ALB (must match the cert). Leave **empty** to use the ALB's own DNS name as the Cognito callback host — then no custom domain or Route 53 record is needed. |
| `CognitoDomainPrefix` | if Cognito | `""` | Globally-unique Cognito hosted-UI prefix (`https://<prefix>.auth.<region>.amazoncognito.com`). |
| `CognitoAdminEmail` | if Cognito | `""` | Email of the **first login user**, created by the stack. Cognito mails it a temporary password; the hosted UI asks for a new one on first sign-in. **Required with Cognito** — the user pool disables self sign-up, so without it the deploy succeeds and produces an app nobody can log in to (the template rejects that combination). Add more users later — see [§Create operator users](#create-operator-users-cognito--only-with-cognito). |
| `EnableActivityLogCloudWatch` | no | `false` | `true`: the app mirrors each activity-log event to stdout as a JSON line, which the container's `awslogs` driver forwards to this stack's CloudWatch log group — a durable, queryable audit trail that survives task replacement (the rotating file lives on the task's ephemeral `/tmp`). The local rotating file remains regardless; no extra IAM or log group is needed (the task already logs to CloudWatch via `awslogs`). **Settings → Activity log** (*Mirror to CloudWatch Logs*) also switches it at runtime; a restart returns it to this value. |
| `EnableAiAssist` | no | `false` | Opt-in; grants `bedrock:InvokeModel` / `InvokeModelWithResponseStream` on Anthropic models. |
| `BedrockModelArns` | no | `""` | **Optional override** that narrows the invoke scope; blank = any Anthropic model (so the UI can switch models without a redeploy). |
| `BedrockRegion` | no | `""` | `BEDROCK_REGION` for the app. |
| `BedrockModelId` | no | `global.anthropic.claude-sonnet-5` | Anthropic model (dropdown); the IAM scope does not depend on it. |

## Task sizing — `ContainerCpu` / `ContainerMemory`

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

- **Evaluation and small loads:** the default, `1024` CPU / `2048` MiB.
- **Real Full Load:** **`4096` CPU / `8192` MiB** or higher, up to **`16384` CPU** for a
  large MySQL load with *Tables in parallel* at the vCPU count, up to 16 (a MySQL load keeps about
  one core busy per table loading at once; a PostgreSQL one far less).
  *Tables in parallel* stops at 16, so `32768` loads no more tables or parts at once.
  Memory grows with `table_parallelism × batch_parallelism` across worker processes.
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

## Point DNS at the ALB — optional (custom domain only)

Only when you set `AppDomainName` (your own domain). **Skip this with the default
setup** — you reach the app at the ALB DNS name (the `AppUrl` output) directly.

Create a Route 53 **alias A record** for `AppDomainName` targeting the ALB
(`LoadBalancerDns`). The name must match `CertificateArn`. Example
(alias to an internal ALB in your private zone):

```bash
aws elbv2 describe-load-balancers \
  --load-balancer-arns "$(aws cloudformation describe-stack-resource \
    --stack-name dsql-migration-toolkit --logical-resource-id LoadBalancer \
    --query 'StackResourceDetail.PhysicalResourceId' --output text)" \
  --query 'LoadBalancers[0].[DNSName,CanonicalHostedZoneId]' --output text
```

Use the returned DNS name + hosted-zone id to create the alias record (console
or `aws route53 change-resource-record-sets`).

## Create operator users (Cognito) — only with Cognito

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

## Verify

`uv run dsql-migration-toolkit status` shows the stack's state, image and URL. For the ECS
service and its logs:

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

### Observability & runtime diagnostics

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

## Update by hand, what survives, and rolling back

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
> **Update the template with every new version, not only the image.** An image-only update keeps
> the old template, and with it the old permissions and ECS settings. For example, only the
> current template lets ECS give up on a task that cannot start and put the version before back,
> and lets the app finish the rollback of a CDC stack that is stuck in `UPDATE_ROLLBACK_FAILED`.
> These changes replace no resource that holds data.
>
> **If you ever set `MskEgressCidr`,** leave it out of `--parameter-overrides`, and out of `[set]` in
> `deploy.toml`: the template does not have this parameter.

> [!WARNING]
> The control plane runs as a **single task**, so expect a brief interruption
> during replacement. Your migrated data, the DSQL cluster, and a deployed
> cdc-stack are unaffected and recovered on reconnect. A running cdc-stack keeps
> its connector plugins: when the new image bundles newer ones, the CDC step says so
> (*This CDC infrastructure runs older CDC plugins*), and **Update CDC plugins** there
> stops and starts CDC with them. Start CDC updates a stopped stack by itself. A
> cdc-stack deployed by a version before 0.1.618 needs **Delete CDC infrastructure**
> and a new deploy instead. The session state and the Full Load record are kept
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
> **An image older than v0.1.589 does not see the `-an` bucket.** On an ECS Fargate
> deployment whose managed bucket is `mysql-dsql-migrator-plugins-<account>-<region>-an`
> (the activity log's *S3 bucket in use* entry names the bucket a deployment uses), an
> older image uses only the earlier name, `mysql-dsql-migrator-plugins-<account>-<region>`,
> and creates that bucket: every reconnecting browser starts fresh, an interrupted Full Load's
> record is not found, so it cannot be resumed, and what the older image saves stays in
> the earlier bucket, which v0.1.589 and later do not read once the `-an` bucket exists, so it
> is not seen after you roll forward again. On the single EC2 host, the
> older image's Start CDC stops because the earlier bucket does not exist and tells you to delete the
> CDC infrastructure and deploy it again: do not, because deleting the CDC infrastructure
> loses the position the stream has reached; run v0.1.589 or later instead.
>
> **An image older than v0.1.612 cannot start CDC infrastructure that v0.1.612 or later deployed
> or started.** Start CDC fails with a CloudFormation error about parameters that do not exist in
> the template (`SourceValueConverter`, `SourceTextColumns`), and the infrastructure stays as it
> is. **Stop CDC** and **Delete CDC infrastructure** work. To start CDC, run v0.1.612 or later
> again.
>
> **v0.1.617 and earlier cannot deploy CDC infrastructure with this template.** To use CDC with one of
> them, go back to the template of that version too. **They also cannot start CDC infrastructure that a
> later version deployed,** with either template. **Stop CDC** and **Delete CDC infrastructure** work.
> To start CDC, run the later version again.

## Enable AI-assisted conversion (optional)

AI assist is opt-in and grants `bedrock:InvokeModel` and
`bedrock:InvokeModelWithResponseStream`, **scoped to the `anthropic.` provider**. Turn it on, at
the first deploy or later:

```bash
uv run dsql-migration-toolkit deploy --ai
```

Add `--set BedrockModelId=global.anthropic.claude-opus-5` for another default model. By hand,
redeploy with these overrides (`...` is the rest of the AWS CLI deploy command), from the
template bucket and behind its owner check:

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

## Remove everything, by hand

> [!WARNING]
> **Complete teardown order (remove ALL resources / stop ALL cost).** The
> migration uses up to three stacks and one S3 bucket that no stack owns; remove them
> in this order so nothing — and no cost — is left behind:
>
> 1. **cdc-stack first (if you ever deployed CDC)** — this is the costly one
>    (Amazon MSK / MSK Connect / NAT). Remove it **while the app is still up**, from
>    the UI: **Start over (at the bottom of the sidebar) → "Delete all CDC infrastructure"** (the app
>    drives the `cdc-stack` deletion, 2–5 min). This covers the stacks that write to the
>    connected Aurora DSQL cluster; any other has its own **Also delete** box. If the app is
>    already gone, follow
>    [Remove the CDC infrastructure without the app](#remove-the-cdc-infrastructure-without-the-app)
>    below: a `delete-stack` alone leaves the source secret and, on a PostgreSQL source, a
>    replication slot that keeps WAL there.
>
>    **PostgreSQL source with Full load + CDC:** if you never deployed the CDC infrastructure,
>    still choose **Start over** while the app is up. The Full Load created a replication slot
>    on the source, and the dialog offers to drop the slot and the publication. If the app is
>    already gone, drop them with step 3 of that section.
> 2. **app-stack** — `destroy` ([the guide](DEPLOYMENT.md#teardown)), or by hand `deploy/teardown.sh` (below).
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
>    plus any **Route 53** records and the **CodeBuild source S3 bucket** you created, and the
>    self-signed **test certificate** in ACM (its ARN is in what `destroy` printed; ACM refuses
>    while a load balancer still uses it):
>    `aws acm delete-certificate --certificate-arn "<certificate ARN>" --region "$AWS_REGION"`
>
>    If you deployed CDC, also check that no source secret of this migration remains
>    (`aws secretsmanager list-secrets --filters Key=name,Values=mysql-dsql-migrator/cdc/ --query "SecretList[].Name" --region "$AWS_REGION"`).
>
>    If you ran Full load + CDC from a PostgreSQL source, also check that no replication slot or
>    publication remains there, even if you never deployed CDC (the queries in
>    [step 3 below](#remove-the-cdc-infrastructure-without-the-app)). Another migration that is
>    still in use has its own secret, slot and publication.

By hand, use the helper script (deletes the stack and waits; keeps the ECR repo by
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

### Remove the CDC infrastructure without the app

Use these steps only when the app that deployed the CDC infrastructure is gone. The stack does
not own these, so deleting it leaves them behind:

- **The source secret**, if you typed the source password in. It holds the source's user name and
  password.
- **On a PostgreSQL source, a replication slot and a publication.** Until you drop the slot, the
  source keeps WAL for it, which can fill the source's storage.

**To remove the stack and what it leaves behind**

1. Read the stack's settings and note them. Set `CDC_STACK` to your stack's name: the default is
   `dsql-cdc-stack`, and an older stack can be named `mysql-dsql-cdc-stack`.

   ```bash
   export AWS_REGION=us-east-1
   export CDC_STACK=dsql-cdc-stack
   aws cloudformation describe-stacks --stack-name "$CDC_STACK" --region "$AWS_REGION" --output text \
     --query "Stacks[0].Parameters[?contains(['EngineType','SourceDbHostname','PgDatabaseName','PgSlotName','PgPublicationName','SourceSecretName'], ParameterKey)].[ParameterKey,ParameterValue]"
   ```

   If the stack does not exist, check the name and the Region. If you already deleted it, continue
   with step 3.
2. Delete the stack and wait until it is gone. PostgreSQL does not drop a slot while a connector
   still reads it.

   ```bash
   aws cloudformation delete-stack --stack-name "$CDC_STACK" --region "$AWS_REGION" \
     && aws cloudformation wait stack-delete-complete --stack-name "$CDC_STACK" --region "$AWS_REGION"
   ```

   If the delete fails, the stack's events in the CloudFormation console say why. Then run the
   command again.
3. **PostgreSQL source only:** drop the slot and the publication. Connect to the database in
   `PgDatabaseName` as the user the migration used, and list them:

   ```sql
   SELECT slot_name, active FROM pg_replication_slots WHERE slot_name LIKE 'dsqlmig%';
   SELECT pubname FROM pg_publication WHERE pubname LIKE 'dsqlmig_pub%';
   ```

   Then drop the two that `PgSlotName` and `PgPublicationName` name:

   ```sql
   SELECT pg_drop_replication_slot('<slot name>');
   DROP PUBLICATION IF EXISTS "<publication name>";
   ```

   Each CDC stack has its own slot and publication, so leave the others: another migration may use
   them. If you did not note the names, look for your stack's name in them. For `dsql-cdc-stack`
   they start with `dsqlmig_dsql_cdc_stack_` and `dsqlmig_pub_dsql_cdc_stack_`.
4. Delete the source secret last, because it holds the credentials that step 3 needs. Do this only if
   `SourceSecretName` is `mysql-dsql-migrator/cdc/<CDC stack name>/source`. Any other secret is your
   own, so keep it.

   ```bash
   aws secretsmanager delete-secret --secret-id "mysql-dsql-migrator/cdc/$CDC_STACK/source" \
     --recovery-window-in-days 7 --region "$AWS_REGION"
   ```

   You can restore the secret for 7 days. If the tool made no secret, the command says that it
   cannot find it.

## Single EC2 host

### Parameters and deploying by hand

<details>
<summary><b>Parameters</b> — for <code>--set</code>, the Console and the AWS CLI</summary>

| Parameter | Required | Default | What it is |
| --- | --- | --- | --- |
| `VpcId` | yes | — | VPC of the source DB (same region as DSQL). |
| `HostSubnetId` | yes | — | A subnet of `VpcId` with outbound internet access: best a private one behind a NAT gateway. |
| `AssignPublicIp` | no | `DISABLED` | `ENABLED` gives the host a public IP address, for a public subnet that assigns none itself. Nothing can connect to it from outside. Set it only for a new stack: a later change would replace the host. |
| `DsqlClusterArn` | yes | — | Target DSQL cluster (scopes `dsql:DbConnect`). |
| `SourceDbSecurityGroupId` / `SourceDbCidr` | one required | `""` | Opens host egress to the source DB (SG preferred over a raw CIDR). |
| `SourceDbEngine` / `SourceDbHost` | no | `""` | `mysql` or `postgres`, and the writer endpoint. Connect starts with them and `SourceDbPort` filled in. Give both, or neither. `deploy --source` sets them. |
| `SourceMode` | no | `git` | `git` (clone `SourceRepoUrl@SourceRepoRef` over public HTTPS) or `s3` (tarball from `SourceS3Uri`). |
| `SourceRepoRef` | no | the release of this template | The branch or tag that the host clones. |
| `SourceS3Uri` | if `s3` | `""` | `s3://…/source.tar.gz` of the repo root — the temporary "run my local copy" path. The bucket must be this account's: the host's download asserts it. `SourceMode=s3` adds to the host role a grant of `s3:GetObject` on this one object. |
| `InstanceType` | no | `t3.large` | Control-plane host size. |
| `StateVolumeSizeGiB` | no | `20` | Retained EBS volume for the saved sessions, job state and activity log. It does not hold table data, so the default is enough whatever the size of the tables. |
| `SourceSecretArn` | no | `""` | Only to reuse an existing source-creds secret (else enter username/password in the UI). |
| `EnableActivityLogCloudWatch` | no | `false` | `true`: the app mirrors each activity-log event to stdout as a JSON line, which journald captures on this host (`journalctl -u dsql-migrator`), not CloudWatch. **Settings → Activity log** (*Mirror to the system journal*) also switches it at runtime; a restart returns it to the value in `/etc/dsql-migrator.env` (see [What an update changes](#what-an-update-changes-on-the-host)). |
| `EnableAiAssist` / `BedrockModelId` / `BedrockRegion` | no | off / `global.anthropic.claude-sonnet-5` | Opt-in Bedrock AI assist. The host may call any Anthropic model in any Region; `BedrockModelArns` narrows that. |
| `KeyName` | no | `""` | Optional SSH key; SSM is the primary access path, so usually left empty (the host has no inbound rule at all). |

> [!WARNING]
> The stack name **must not start with `dsql-cdc-` or `mysql-dsql-cdc-`** (either
> prefix falls inside the CDC deploy role's scope — `dsql-cdc-*` is the canonical
> cdc-stack family and `mysql-dsql-cdc-*` is the still-accepted legacy family).
> `dsql-migration-toolkit-ec2` is a good choice.

</details>

<details>
<summary><b>AWS Console</b> — guided form</summary>

Upload `deploy/cloudformation-ec2.yaml` and fill the form (native pickers for `VpcId` /
`HostSubnetId`; the Console stages the template for you, so no S3 bucket is needed). The steps
are the ones for [ECS Fargate](#deploy-by-hand-console-or-aws-cli): pick this template, enter
the parameters above, and name the stack `dsql-migration-toolkit-ec2`.

</details>

<details>
<summary><b>AWS CLI</b> — commands to copy</summary>

```bash
# --- Your environment (edit these) -------------------------------------------
export AWS_REGION=us-east-1
export ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
export VPC_ID=vpc-0a1b2c3d4e5f6a7b8
# HostSubnetId: a private subnet in VPC_ID with a route to a NAT gateway. For a public
# subnet that assigns no public IP address, also pass AssignPublicIp=ENABLED below.
export HOST_SUBNET_ID=subnet-0123456789abcdef0
export DSQL_CLUSTER_ARN=arn:aws:dsql:us-east-1:123456789012:cluster/f0a1b2c3d4e5f6a7b8c9d0e1f2
export SOURCE_DB_SG=sg-0a1b2c3d4e5f6a7b8
# -----------------------------------------------------------------------------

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
    SourceDbSecurityGroupId="$SOURCE_DB_SG"
    # Default SourceMode=git clones this template's release from the public repo (no
    # credentials). If the host
    # cannot reach it, add:  SourceMode=s3 SourceS3Uri=s3://$TEMPLATE_BUCKET/dsql-src.tar.gz
    # (the host downloads it only from a bucket this account owns)
```

</details>

The stack does not change the source's security group:
[let the source accept the app](DEPLOYMENT.md#let-the-source-accept-the-app) before you open Connect.

### What an update changes on the host

> [!IMPORTANT]
> **The host takes its settings and its code at first boot only.** When the instance
> first launches, the startup script writes the app's settings to
> `/etc/dsql-migrator.env` and fetches the source. A later stack update that changes one
> of the parameters below restarts the host without applying the change: the app comes
> back with the settings and the code it first booted with, while the stack's IAM
> policies and outputs follow the new values.
>
> - `AppPort`, `EnableActivityLogCloudWatch`, `BedrockModelId`, `BedrockRegion`,
>   `SourceSecretArn`, `DsqlClusterArn`, `SourceDbEngine`, `SourceDbHost` and `SourceDbPort` are
>   lines of that file (`DSQL_MIGRATOR_APP_PORT`, `DSQL_MIGRATOR_ACTIVITY_LOG_STDOUT`,
>   `BEDROCK_MODEL_ID`, `BEDROCK_REGION`, `DSQL_MIGRATOR_SOURCE_SECRET_ARN`,
>   `DSQL_MIGRATOR_DSQL_CLUSTER_ARN`, `DSQL_MIGRATOR_SOURCE_DB_ENGINE`,
>   `DSQL_MIGRATOR_SOURCE_DB_HOST`, `DSQL_MIGRATOR_SOURCE_DB_PORT`).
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
>   with the S3 bucket owner check -- deploy a new stack with it,
>   and if the host deployed CDC infrastructure, first follow *Ran an earlier version in
>   this account?* in the ECS Fargate security notes: its checks apply to a host too.
>
> `EnableAiAssist`, `BedrockModelArns`, `SourceDbSecurityGroupId`, `SourceDbCidr`,
> `SourceDbPort` and `HttpsEgressCidr` take effect on the update (they
> set IAM policies and security-group rules), and so does `InstanceType`, with a
> restart. A larger `StateVolumeSizeGiB` grows the volume but not its file system: run
> `sudo xfs_growfs /var/lib/dsql-migrator` on the host. Check the change set before you
> execute an update: once AWS publishes a newer Amazon Linux 2023 image, every update
> also replaces the instance (the template always takes the latest image). A replacement
> through a stack update fails and is rolled back to the old host, because the state volume
> is still attached to it, so `deploy --target ec2` stops before it. Deploy a new stack
> instead, and do not execute an update while a migration runs. A restart or a replacement stops any Full Load or Validation in progress.

<details>
<summary><b>A host created from an earlier template</b> — two fixes by hand</summary>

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

</details>

### Teardown by hand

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
> `aws:cloudformation:stack-name` tag; `destroy` also prints its ID). This deletes the saved
> sessions and cannot be undone:
> `aws ec2 delete-volume --volume-id "<volume ID>" --region "$AWS_REGION"`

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

## AWS services used

<details>
<summary><b>Architecture diagram</b> — full topology (app-stack + optional CDC on MSK Connect)</summary>

<div align="center">
  <a href="../docs/images/architecture-aws.png"><img src="../docs/images/architecture-aws.png" alt="Full AWS architecture — the operator opens the ECS Fargate control-plane app through Session Manager, or through an optional HTTPS ALB with a Cognito sign-in; the app drives Full Load to Aurora DSQL and, for the optional CDC pipeline, deploys the cdc-stack whose Debezium source + custom DSQL sink connectors run on MSK Connect (plugins from S3), streaming through Amazon MSK to Aurora DSQL" width="900"></a>
</div>

</details>

<details>
<summary><b>Every service, by stack</b> (app-stack always; cdc-stack optional)</summary>

The migration **source** (RDS / Aurora MySQL or PostgreSQL) is customer-owned and external
to both stacks. Debezium is open-source software running *on* MSK Connect.

**Control plane & shared (app-stack)**

| Service | Role |
| --- | --- |
| Amazon ECS (Fargate) | Runs the single-task control-plane app (NiceGUI + engine). |
| Amazon ECR | Stores the app container image (published ECR Public image by default). |
| AWS Systems Manager (Session Manager) | Forwards a port of your own machine to the app (the default for a new stack). |
| Elastic Load Balancing (ALB) | Optional: HTTPS entry point forwarding to the app (`internal` by default). |
| Amazon Route 53 | Load balancer with a custom domain only — you create an alias record to the ALB (not provisioned by the stack). |
| Amazon Cognito | OIDC auth gate at the ALB (required when exposed to the public internet). |
| AWS Certificate Manager | With a load balancer only: TLS certificate for the ALB HTTPS listener. |
| Amazon VPC | Private subnets, security groups, NAT / VPC endpoints. |
| AWS IAM | Least-privilege roles and DSQL IAM-token auth. |
| AWS Secrets Manager | UI session-cookie signing secret (auto-created); optional reuse of an existing source-creds secret. |
| Amazon Aurora DSQL | The migration target (PostgreSQL-compatible, IAM auth, OCC). |
| Amazon S3 | Connector plugin artifacts, CodeBuild source. |
| Amazon CloudWatch (Logs) | App and connector logs; CDC lag / metrics. |
| Amazon Bedrock | Optional AI assist (control plane only). |
| AWS CloudFormation | Infrastructure-as-code for both stacks. |

> **Note** — A normal deploy uses the ECR Public image as-is (no build). **AWS CodeBuild** is not a
> runtime component — it's an optional build tool (`deploy/codebuild.yaml`), used
> only if you build your own image.

> **Important** — **EC2 (from-source) deploy** uses **Amazon EC2 + a retained EBS volume + AWS Systems
> Manager** (Session Manager) in place of ECS / ECR / ALB / Cognito, and keeps **app
> state on that EBS volume instead of S3**. (CDC still auto-provisions
> the S3 plugin bucket above for the connector artifacts.) See [Run on a single EC2 host (from source)](DEPLOYMENT.md#run-on-a-single-ec2-host-from-source).

**Optional CDC data plane (cdc-stack)**

| Service | Role |
| --- | --- |
| Amazon MSK (Serverless) | Kafka backbone: per-table topics partitioned by PK, plus a DLQ topic. |
| Amazon MSK Connect | Managed Kafka Connect hosting the Debezium source and our custom DSQL sink connector (JSON converter, `schemas.enable=true` — no schema registry). |
| Amazon VPC | CDC runs in the VPC you provide (typically the source's) to reach the source privately — optionally in its own subnets + NAT that the stack creates there. |

</details>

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
| `DSQL_MIGRATOR_ALLOWED_HOSTS` | _(unset)_ | Used only while the UI binds to a loopback address, as it does locally and on the EC2 host. The UI then answers only to `localhost` and `127.0.0.1`, and refuses any other host name with *Invalid host header*. If you open it through a reverse proxy under another name, list that name here, separated by commas. Wildcards are not accepted. |
| `DSQL_MIGRATOR_APP_PORT` | `8080` | Port the UI listens on. |
| `DSQL_MIGRATOR_UPDATE_CHECK` | `true` | Once a day the app reads the number of the latest release from `api.github.com`, and the sidebar says when a newer version is available. It sends nothing about your deployment. Without internet access, nothing is shown. `false` turns it off. |
| `DSQL_MIGRATOR_AWS_REGION` | _(unset)_ | AWS region for boto3 clients. |
| `DSQL_MIGRATOR_APP_STACK` | _(unset)_ | The CloudFormation stack the app runs in, set by the app templates. The app names it with each job it saves, and gives the stack's tags to the CDC stack it creates. |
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
| `DB_REQUIRE_TLS` | `false` | `true`: **Require TLS** starts on in Connect. |
| `SSL_CERT_FILE` | _(unset)_ | The CA certificates that connections from the tool to Aurora DSQL are verified against. By default, the tool uses the public CA certificates installed with it. If a proxy on your network inspects TLS traffic, set this to a PEM file that holds the public CA certificates and the proxy's. The verification cannot be turned off. |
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

## Security notes

- **Least privilege**: the app runs with the task role, which grants the following.
  - **Aurora DSQL:** `dsql:DbConnect` + `dsql:DbConnectAdmin` (the app connects as the DSQL
    `admin` role by default), and the read-only `dsql:GetCluster` + `dsql:ListTagsForResource`.
    All are scoped to your cluster.
  - **The source secret:** `secretsmanager:GetSecretValue` on `SourceSecretArn`, only when you
    set it. To use it, the app also looks the source up with `rds:DescribeDBInstances` and
    `rds:DescribeDBClusters`.
  - **AI assist:** `bedrock:InvokeModel` / `bedrock:InvokeModelWithResponseStream`, only when AI
    assist is enabled. They are scoped to Anthropic models (or to `BedrockModelArns` when set).
  - **The tool's S3 bucket:** create the bucket, and list, read, write and delete its objects.
    The app keeps the session and job state there, and the CDC files.
  - **CDC, whether or not you use it:** create, read, update and delete the source secrets under
    `mysql-dsql-migrator/cdc/`; describe the account's VPC networking, Amazon RDS databases and MSK
    Connect connectors; read CloudWatch metrics and the connectors' logs; and assume the CDC
    deploy role.
- **The CDC deploy role** (`<stack name>-cdc-deploy`) can create, update and delete the CDC
  infrastructure, including IAM roles and VPC networking. The stack always creates it. Only the
  task role can assume it, and the app does so only for operations on the CDC stack. Most of its
  permissions are limited to resources named `dsql-cdc-*` or `mysql-dsql-cdc-*`. The main
  exceptions are EC2 networking, and creating MSK Connect connectors and plugins.
- **The execution role** is separate. It pulls the image, writes the logs, and reads only the
  auto-generated session-cookie secret, to inject it at container start.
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
  on the Connect screen. The browser keeps its session for 90 days, and each page load
  starts the 90 days again. After a longer gap, or in another browser, the tool starts a
  new session; the target data and a deployed cdc-stack are not affected, and the new
  session can attach that stack in Data Migration.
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
  the `-an` bucket — an app stack template older than v0.1.589 grants only the earlier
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
  it, treat what came from it as untrusted: the CDC infrastructure's connector plugins
  and template (the plugin bucket), the app stack's template (the template bucket),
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
- **Network**: with `AppAccess=session-manager`, the app listens only on the task's loopback
  address and its security group has no inbound rule. IAM decides who can open it
  ([the policy](DEPLOYMENT.md#who-can-open-the-app)). With a load balancer, the ALB accepts 443 only
  from `AllowedIngressCidr`, and the task
  accepts traffic only from the ALB. Task egress is scoped to the source DB
  (`SourceDbPort`), outbound 443 (AWS endpoints), and 5432 (the Aurora DSQL
  endpoint). Prefer an `internal` ALB.
- **Credentials are never stored** in the template or image; the app reads the
  source secret at runtime and authenticates to DSQL with short-lived IAM
  tokens.
- **Container image CVEs (perl).** A scan of the app image can list open `perl` CVEs.
  `perl` comes with the `python:3.12-slim` (Debian trixie) base image, and the app never
  runs it. Each image build installs the fixes that Debian has published (`apt-get upgrade`
  in the `Dockerfile`), so a rebuild picks up the newer ones; a CVE that Debian has not
  fixed yet stays in the scan. If your compliance posture requires a clean scan, rebuild on
  a base without perl (e.g. a distroless Python image) — note this is a larger change that
  needs its own validation.

## Appendix — Build your own image (ECS Fargate only)

> [!NOTE]
> **This applies to the ECS Fargate deployment only** — the single-EC2-host mode runs
> from source and uses no container image, so it never needs this.
>
> **And most Fargate deployments skip it too.** The image is published to ECR Public and
> CloudFormation pulls it by default — you build nothing. If your network can't reach
> ECR Public, [copy the published image](DEPLOYMENT.md#copy-the-published-image-to-your-own-ecr-repository)
> instead: it is simpler. Build your own image only if you cannot use the published one (then pass the
> result with `deploy --set ContainerImageUri=<image URI>`). Pick Option A or B below; both create the ECR repository,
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
docker && colima start`). With `docker: command not found`, install one or use Option B.

The script builds `linux/amd64`, the task's default (X86_64). A task that stops with
`exec format error` runs an image of the other architecture: set `IMAGE_PLATFORM=linux/arm64`
only if the task runs on ARM64/Graviton.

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
