# Deployment Guide — MySQL / PostgreSQL → Aurora DSQL Migration Toolkit (app-stack)

_Language: **English** | [한국어](DEPLOYMENT.ko.md) | [日本語](DEPLOYMENT.ja.md)_

Deploy the migration tool **inside your own AWS account** (single-tenant) — it's the
same tool and UI everywhere, only **where it runs** differs. The optional streaming
**CDC pipeline** (MSK + Debezium + sink) is a separate `cdc-stack`, not covered here.

## Choose where to run

Pick one — each mode has its own section below.

- **[Run locally](#run-locally)** — `uv run …`, **no infrastructure.** Your machine is
  the engine, so it must reach **both** the source (MySQL or PostgreSQL) and DSQL. Best for evaluation
  and small migrations. **👉 Try this first.**
- **[Deploy on ECS Fargate](#deploy-on-ecs-fargate)** — **recommended for real,
  large-scale migrations.** A single-task **ECS Fargate** service in your VPC, image pulled
  from **ECR**, so the data path stays in AWS (not your laptop). You open it on `localhost`
  through **AWS Systems Manager Session Manager**: no load balancer, certificate, VPN or inbound
  rule. An **HTTPS load balancer**, private or public behind a **Cognito** sign-in, is an option.
- **[Run on a single EC2 host](#run-on-a-single-ec2-host-from-source)** —
  runs the app **from source** (`git` + `uv` + a **systemd** service), reached over an
  **SSM port-forward** (no ALB, no inbound rule); state on a retained EBS volume. For accounts
  that can't use **containers/ECR**.

Parameters, deploying by hand, environment variables and security notes are in the
[deployment reference](REFERENCE.md).

---

<br>

## Estimated cost

Rough, **order-of-magnitude** figures for **us-east-1** (2025) — **not a quote**. Actual cost
varies by region and usage; price it for your account with the
[AWS Pricing Calculator](https://calculator.aws/). Two very different pieces:

**1. The control-plane app** (always running while deployed) — small:

| Resource | Rough cost | Notes |
|---|---|---|
| ECS Fargate task | ~$0.05–0.20/hr | 1 vCPU/2 GB by default → 4 vCPU/8 GB for a large Full Load; the CPU/memory you pick |
| NAT gateway, if the app's subnets use one | ~$0.045 per GB | Everything that a Full Load writes to Aurora DSQL goes through it: about $45 per TB |
| Application Load Balancer | ~$0.0225/hr + LCU | Only if you choose a load balancer |
| EC2 instance + EBS volume | the instance type's hourly price + the volume's | EC2 mode only, in place of the Fargate task and the load balancer; the volume bills until you delete it |
| S3 (job/session state, plugin bucket) + CloudWatch Logs | cents | tiny |
| Cognito (optional) | free tier covers a few admins | only if you enable OIDC login |

**A large Full Load is cheaper without the NAT gateway.** Two ways around it:

- **A VPC endpoint for the cluster** ([AWS PrivateLink](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/privatelink-managing-clusters.html)):
  about $10 per TB, plus $0.01 an hour per Availability Zone. Turn on private DNS names, and let the
  app's security group and, with CDC, the connectors' reach it on port 5432. A new `deploy` finds the
  endpoint by itself. For an app that is already deployed, run `deploy --dsql "<cluster ARN>"` again.
- **Public subnets for the app**, with `--subnets`: nothing per GB, and about $0.005 an hour for the
  task's public IP address. Its security group still accepts nothing from the internet.

Aurora **DSQL** (the target) and cross-region **data transfer** are **usage-based** (writes,
storage, egress) — not estimable up front; see the calculator.

**2. The optional CDC pipeline** (only while a CDC migration is running) — **this dominates**:

| Resource | Rough cost |
|---|---|
| **Amazon MSK Serverless** (1 cluster) | ~$0.75/hr base **+ partition-hours/storage** (the topics keep 30 days of changes) |
| **MSK Connect** (source + sink) | ~6 MCU × $0.11 ≈ $0.66/hr |
| NAT gateway (only if the stack creates its own) | ~$0.045/hr + per-GB data processing |

→ **≈ $1.5–$2.0 / hour while CDC runs, and ≈ $0.8–$1.1 / hour before you start it and while it is
stopped**: the connectors exist only while CDC runs. The CDC pipeline **bills from the moment you deploy it
until you delete it** — so **run "Delete CDC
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
> **Keep your session (and edits) across restarts.** Save a fixed
> `DSQL_MIGRATOR_STORAGE_SECRET` so the browser-session id — the key your saved
> workbench is stored under — stays stable. Run this **once**, in the repository root; every
> later `ui` reads it from `.env`:
>
> ```bash
> echo "DSQL_MIGRATOR_STORAGE_SECRET=$(openssl rand -hex 32)" >> .env
> ```
>
> - **Without it** — each restart gets a new session id, so workflow progress **and your
>   Schema Conversion edits** (a customized target DDL, e.g. `TINYINT(1)`→`smallint`) are
>   not restored, and a Full Load re-run recreates the table from the default conversion.
> - **With it** — the session resumes where you left off and the re-run reuses your
>   applied schema.
>
> Treat the value as a secret. Git ignores `.env`.

---

<br>

## Deploy on ECS Fargate

> [!TIP]
> **Recommended for production — real, large-scale migrations.** The whole data path
> stays inside AWS (source → Fargate → DSQL), not your laptop.

### First: how will you open the app?

| How you open it | Deploy with | Choose it when |
| --- | --- | --- |
| **Session Manager** (default) | The command below | One person or a few use the tool for the migration. It opens on `http://localhost:8080` from your own machine. You need no VPN, domain or certificate, and IAM decides who can open it |
| **Private load balancer** | `--access load-balancer` | A team opens it by URL over a VPN or Direct Connect into the VPC. **There is no sign-in** unless you [add one](#private-load-balancer): anyone in the allowed address range can open the app |
| **Public load balancer** | [`--public`](#public-access-with-a-cognito-sign-in) | You must open it from the internet and have a domain. It is always behind a Cognito sign-in |

You can change between Session Manager and a load balancer later with `deploy --access`. Do that
before a migration starts or after it ends: the app gets a new address, and a browser starts a new
session there. A load balancer cannot change between private and public. A stack that an earlier
version deployed has a load balancer, and keeps it when you update.

One command creates the stack. Run it from a checkout of this repository, v0.1.623 or later:

```bash
git clone --filter=blob:none https://github.com/awslabs/dsql-migration-toolkit.git
cd dsql-migration-toolkit
uv run dsql-migration-toolkit deploy --dsql "<cluster ARN>" --source "<RDS identifier>"
uv run dsql-migration-toolkit open
```

Leave out `--dsql` or `--source` to choose from a list of what the region has. From those two it
finds everything else, prints each value and where it came from, lists what it will create, and
asks before it creates anything. A deploy takes a few minutes, and `open` then opens the app in
your browser. There is no image to build: the published one is pulled from **ECR Public**.
Add `--dry-run` to see all of that first and create nothing but the tool's own S3 bucket.

### 1. Prerequisites

- **This repository and [`uv`](https://docs.astral.sh/uv/)** on the machine you run the
  command on, and a current **AWS CLI v2** for the `aws` commands in this guide.
- **The [Session Manager plugin](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html)**
  on each machine that opens the app. On macOS, run `brew install --cask session-manager-plugin`.
- **AWS credentials.** An administrator role is enough. A narrower one must be able to create
  the stack's resources through CloudFormation (IAM roles, ECS, security
  groups, a Secrets Manager secret, CloudWatch Logs) and the
  tool's own S3 bucket, and read your RDS, VPC and Aurora DSQL resources. To open the app, it needs
  [these permissions](#who-can-open-the-app). A load balancer also needs Elastic Load Balancing and
  ACM permissions, a self-signed test certificate `openssl` and the permission to import it into
  ACM, and public access Cognito.
- **An Aurora DSQL cluster** in the source's region
  ([create one](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/getting-started.html)).
- **A VPC this account owns** that reaches the source, with outbound internet access from
  a subnet. A load balancer needs subnets in two Availability Zones. The source's own VPC is used
  unless you say otherwise. Without internet
  access, [copy the image to your own ECR repository](#copy-the-published-image-to-your-own-ecr-repository).
- **A source inside a VPC.** An Aurora PostgreSQL cluster made with express configuration is in
  none: move it into a VPC first, or restore a snapshot of it into one.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 2. Deploy the app-stack

`--dsql` takes the cluster's ARN, endpoint or identifier. `--source` takes the identifier or
endpoint of an RDS or Aurora instance or cluster. Without them, the command lists the clusters and
databases of the region (`--region`, else `AWS_REGION`, else your profile's region), and you choose
by number. For a source that is not in RDS, say where it is instead:

```bash
uv run dsql-migration-toolkit deploy --dsql "<cluster ARN>" \
  --vpc-id "<VPC ID>" --source-cidr 10.20.0.0/16 --source-port 3306
```

**What it finds**

| Value | Where it comes from | To choose it yourself |
| --- | --- | --- |
| Region | The cluster's ARN or endpoint | `--region`, for a bare cluster identifier (else `AWS_REGION`, else your profile's region) |
| VPC, source security group and port | The source database | `--vpc-id`, `--source-cidr`, `--source-port` instead of `--source` |
| Source engine and writer host, which Connect starts with | The source database. An Aurora reader or instance gives its cluster's writer | `--set SourceDbEngine`, `--set SourceDbHost` |
| Subnets | The VPC's route tables: private ones with an outbound route, else public ones with a public IP address for the task. It asks first when private ones exist but do not fit, such as full ones | `--subnets`, `--alb-subnets` |
| How the app opens | Session Manager, with no inbound rule | `--access load-balancer`, `--public` |
| The Aurora DSQL host name | The cluster's public name, or its private one when the VPC has a VPC endpoint for that cluster | `--set DsqlEndpoint` |

**What it asks**

- **The Aurora DSQL cluster and the source database**, if you left them out. If there is only one,
  it uses that one and says so.
- **The HTTPS certificate**, only for a load balancer, unless you name an ACM certificate with
  `--certificate` or say `--self-signed`. It offers a self-signed **test** certificate, which
  browsers warn about, and reuses the one it made before.
- **Which one to use** when it finds candidates that are not equivalent. It never picks one
  silently.
- **Whether to go ahead**, after it shows the changes.

**Common options** (`deploy --help` lists them all)

| Option | What it does |
| --- | --- |
| `--dry-run` | Shows the values and the changes and applies nothing. It can leave the tool's S3 bucket, with the template in it. |
| `--access load-balancer` | Puts a [private load balancer](#private-load-balancer) in front of the app instead of Session Manager. |
| `--allow-cidr 10.0.0.0/8` | With a load balancer: the one address range that can open the app. Give your VPN or Direct Connect range here. |
| `--ai` | Turns on [AI assist](REFERENCE.md#enable-ai-assisted-conversion-optional). |
| `--set ContainerCpu=4096 --set ContainerMemory=8192` | Sets any other [template parameter](REFERENCE.md#parameter-reference), here the [task size](REFERENCE.md#task-sizing--containercpu--containermemory) for a real Full Load. |
| `--tag team=data` | Tags the stack and its resources. Repeat it for more tags. The CDC stack that the app creates later gets the same tags. |
| `--stack-name` | Default `dsql-migration-toolkit`. Lower case, at most 28 characters. |
| `--profile` | The AWS named profile to use. |

#### Let the source accept the app

**`deploy` does not change the source's security group.** It reads the group's inbound rules, and
says whether the source already accepts the app. If not, it prints the commands that add the missing
rules, before it asks you to confirm and again at the end. Whoever manages that group can run them
while the stack is being created.

For a source given with `--source-cidr`, or when you deploy by hand, add one inbound rule per subnet
of the app yourself. The port is `SourceDbPort`, and the subnets are `ServiceSubnetIds`, or
`HostSubnetId` on EC2:

```bash
# The address range of each subnet:
aws ec2 describe-subnets --region "<region>" --subnet-ids "<subnet ID>" "<subnet ID>" \
  --query 'Subnets[].CidrBlock' --output text
# Once per range (3306 for MySQL, 5432 for PostgreSQL, or your own port):
aws ec2 authorize-security-group-ingress --region "<region>" --group-id "<source security group ID>" \
  --protocol tcp --port 3306 --cidr "<subnet range>"
```

An answer of `InvalidPermission.Duplicate` means the rule is already there. Remove the rules
after the migration. A rule that names the app's own security group instead of its subnets also
works for the app, but delete it before `destroy`: AWS does not delete a group that another
group's rule names. For CDC the source must also accept the connectors' subnets, which do not use
the app's group.

#### Open the app

```bash
uv run dsql-migration-toolkit open
```

It forwards `http://localhost:8080` to the app and opens your browser. Keep it running while you use
the app, and stop it with Ctrl-C. `--port` takes another local port.

- **The migration does not need it.** Full Load and CDC run in AWS. If you close it or your laptop
  sleeps, they go on. Run `open` again to see them.
- **It connects again by itself** when the session ends, your network changes or the app's task is
  replaced.
- **It keeps the session from being idle**, because it asks the app every 15 seconds whether it
  still answers. To limit how long one session can last, set the
  [maximum session duration](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-preferences-max-timeout.html)
  of Session Manager.

With a load balancer, `open` opens the printed URL instead.

##### Who can open the app

With Session Manager, anyone whose IAM permissions allow `ssm:StartSession` on the app's task. The
app itself has no sign-in. To let someone open the app and do nothing else, give them this policy.
Replace the region, the account and `dsql-migration-toolkit`, the name of the stack:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "FindTheStack",
      "Effect": "Allow",
      "Action": ["cloudformation:DescribeStacks", "cloudformation:DescribeStackResources"],
      "Resource": "arn:aws:cloudformation:us-east-1:123456789012:stack/dsql-migration-toolkit/*"
    },
    {
      "Sid": "FindTheTask",
      "Effect": "Allow",
      "Action": ["ecs:ListTasks", "ecs:DescribeTasks"],
      "Resource": "*",
      "Condition": {
        "ArnEquals": {
          "ecs:cluster": "arn:aws:ecs:us-east-1:123456789012:cluster/dsql-migration-toolkit-cluster"
        }
      }
    },
    {
      "Sid": "ForwardAPort",
      "Effect": "Allow",
      "Action": "ssm:StartSession",
      "Resource": [
        "arn:aws:ecs:us-east-1:123456789012:task/dsql-migration-toolkit-cluster/*",
        "arn:aws:ssm:us-east-1::document/AWS-StartPortForwardingSession"
      ],
      "Condition": { "BoolIfExists": { "ssm:SessionDocumentAccessCheck": "true" } }
    },
    {
      "Sid": "OwnSessions",
      "Effect": "Allow",
      "Action": ["ssm:TerminateSession", "ssm:ResumeSession", "ssmmessages:OpenDataChannel"],
      "Resource": "arn:aws:ssm:*:*:session/*",
      "Condition": {
        "StringEquals": { "ssm:resourceTag/aws:ssmmessages:session-id": "${aws:userid}" }
      }
    }
  ]
}
```

- **Keep `ForwardAPort` as it is.** Without its condition, or with other documents, `ssm:StartSession`
  also opens a root shell in the app's container, which holds the app's IAM role.
  `ecs:ExecuteCommand` does the same, so do not give it to people who only use the app.
- **Ask for MFA** in the role or permission set that holds this policy.
- **AWS CloudTrail records** who started each session and when. Session Manager does not log what
  goes through a forwarded port.

##### Private load balancer

```bash
uv run dsql-migration-toolkit deploy --dsql "<cluster ARN>" --source "<RDS identifier>" \
  --access load-balancer --allow-cidr "<VPN range>"
```

Open the printed URL from inside the VPC, or over a VPN or Direct Connect into it, with an address
in the allowed range. That is the VPC's own range, or the one you give with `--allow-cidr`, which
**replaces** it: give one range that covers everyone. With a self-signed certificate the browser
warns first; continue past it.

**Anyone in the range can open the app.** To require a sign-in, add
`--set EnableCognitoAuth=true --admin-email <address>`. The load balancer's subnets then need a
route to a NAT gateway, because it calls Cognito.

##### What you see first

The tool opens at **Connect**, with these filled in:

- **Source:** the engine, host and port, if you deployed with `--source`. Have the user name and
  password ready, and for PostgreSQL the database name.
- **Target:** the Aurora DSQL cluster's endpoint and region. There is no password: the app signs
  in with its own IAM role.

From there, follow the [**User Manual**](../docs/manual/en/README.md), starting at
[Connect to your source and target](../docs/manual/en/01-setup.md#15-connect-to-your-source-and-target).

#### Public access with a Cognito sign-in

`--public` puts the app on the internet, always behind a Cognito sign-in. It needs an ACM
certificate for a domain you own, in the same region, and the first user's email address:

```bash
uv run dsql-migration-toolkit deploy --dsql "<cluster ARN>" --source "<RDS identifier>" \
  --public --certificate "<certificate ARN>" --domain migrate.example.com \
  --admin-email you@example.com
```

- Cognito emails that user a temporary password. To add users, see
  [Create operator users](REFERENCE.md#create-operator-users-cognito--only-with-cognito).
- `--domain` is a name the certificate covers.
  [Point it at the ALB](REFERENCE.md#point-dns-at-the-alb--optional-custom-domain-only) after the deploy.
  Without it the address is the ALB's own name, and browsers warn about the certificate.
- Any address can reach the sign-in page. `--allow-cidr` narrows that.
- A load balancer cannot switch between private and public. Deploy another stack under a new
  `--stack-name`.

#### Copy the published image to your own ECR repository

Do this if the task's subnets have no route to the internet. The published image is on ECR Public,
and VPC endpoints do not carry its image pulls.

Run these commands in the repository root, on a machine with internet access and Docker or a
compatible tool. They copy the image that your checkout deploys. Set `AWS_REGION` to the source's
Region. The image is for `linux/amd64`, which the task runs on.

```bash
export AWS_REGION=us-east-1
export VERSION="$(sed -n 's|^ *Default: public.ecr.aws/z0q0i9j0/mysql-dsql-migrator:||p' deploy/cloudformation.yaml)"
export REGISTRY="$(aws sts get-caller-identity --query Account --output text).dkr.ecr.$AWS_REGION.amazonaws.com"
export IMAGE="$REGISTRY/dsql-migration-toolkit:$VERSION"

aws ecr create-repository --repository-name dsql-migration-toolkit \
  --image-tag-mutability IMMUTABLE --region "$AWS_REGION"
aws ecr get-login-password --region "$AWS_REGION" \
  | docker login --username AWS --password-stdin "$REGISTRY"

docker pull --platform linux/amd64 "public.ecr.aws/z0q0i9j0/mysql-dsql-migrator:$VERSION"
docker tag "public.ecr.aws/z0q0i9j0/mysql-dsql-migrator:$VERSION" "$IMAGE"
docker push "$IMAGE"
```

Before you deploy, make sure that the VPC has these endpoints:

- **For every deploy:** ecr.api, ecr.dkr, S3 (gateway), logs, secretsmanager, sts, ssmmessages (to
  open the app with Session Manager) and the
  [connection endpoint](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/privatelink-managing-clusters.html#privatelink-connecting-clusters)
  of your Aurora DSQL cluster. If the source's password is in Secrets Manager, rds too.
- **For AI assist:** the Bedrock runtime.
- **For CDC:** the other AWS APIs that it calls, such as CloudFormation and Amazon MSK.

Turn on private DNS for the interface endpoints. Let their security groups accept the address ranges
of the app's subnets on port 443, and on port 5432 for the Aurora DSQL cluster.

Then deploy with your copy. Name the subnets, because the command does not choose subnets without a
route to the internet by itself:

```bash
uv run dsql-migration-toolkit deploy --dsql "<cluster ARN>" --source "<RDS identifier>" \
  --subnets "<subnet ID>,<subnet ID>" --set ContainerImageUri="$IMAGE"
```

- **The tag is immutable** in this repository, so it always names the same image. To name the image
  by its digest instead, use the one that `docker push` prints.
- **An update keeps your copy** and moves only the template to the checkout's version. So copy the
  image of that version too, without `create-repository`, and give it to the update:
  `deploy --set ContainerImageUri="$IMAGE"`.
- **An ECR pull-through cache is not simpler here.** With ECR over AWS PrivateLink, the first pull
  of an image through the cache
  [needs a route to the internet](https://docs.aws.amazon.com/AmazonECR/latest/userguide/vpc-endpoints.html#ecr-vpc-endpoint-considerations).

#### Keep the options in a file

A first deploy without `--config` writes its inputs to `./deploy.toml`, unless that file exists.
It holds no secrets, and git ignores it. A file you write yourself takes the same option names,
and `[set]` holds the template parameters. Tags go in a `[tags]` table:

```toml
dsql = "arn:aws:dsql:us-east-1:123456789012:cluster/f0a1b2c3d4e5f6a7b8c9d0e1f2"
source = "my-aurora-cluster"
access = "session-manager"

[set]
ContainerCpu = 4096
ContainerMemory = 8192

[tags]
team = "data"
```

```bash
uv run dsql-migration-toolkit deploy --config deploy.toml
```

An option on the command line wins over the file. `status`, `destroy` and a later `deploy` in the
same folder take the stack's name, region and profile from `./deploy.toml` by themselves, and say
so. They do not when you give `--stack-name` or `--region`, or when `AWS_REGION` names another
region, and neither does `destroy --yes`. `deploy --yes` stops if the file names another stack than
the default one. The other values are read only with `--config`.

#### From a script or an AI agent

`--yes` answers no question for you except the last one: where it would have to ask, it stops,
lists the candidates and names the option to give. For a load balancer, give `--certificate` or
`--self-signed` with it. The exit code is 0 for success, a dry run included, 1 for a failure and 2 for a wrong
command line.

An AI coding agent needs no special prompt. Tell it to run `deploy --dry-run` first and to show
you the output, and to deploy only after you agree.

#### Afterwards

```bash
uv run dsql-migration-toolkit open
uv run dsql-migration-toolkit status
uv run dsql-migration-toolkit deploy
uv run dsql-migration-toolkit destroy
```

`status` shows the stack's state, image and URL, whether the app runs, why its last task failed, and
the command that shows its log. `deploy` again [updates](#update-to-a-new-image-version) it, and
`destroy` [deletes](#teardown) it. Without `./deploy.toml`, they use the default stack name, and the
region in `AWS_REGION` or else your profile's. If that stack does not exist, they list this tool's
app stacks in the region.

To deploy the same template yourself from the Console or the AWS CLI, see
[Deploy by hand](REFERENCE.md#deploy-by-hand-console-or-aws-cli).

#### If the deploy fails or you stop it

- **Ctrl-C before you approve the changes:** nothing is deployed, and the command removes what it
  prepared, except the tool's own S3 bucket.
- **Ctrl-C after that, or your credentials expire:** only the watching stops. CloudFormation goes
  on in AWS. Sign in again if you need to, and run the `status` command it prints.
- **To stop a deploy that is already running:** `destroy` refuses until CloudFormation is done. Run
  the AWS command that `status` prints: `aws cloudformation delete-stack` for a first deploy,
  `aws cloudformation cancel-update-stack` for an update. On a single EC2 host the state volume can
  stay after a first deploy: delete it, because it bills.
- **A first deploy fails:** the command prints what failed. Fix the cause and run the same command
  again: it offers to delete the failed stack, and goes on. With `--yes` it does not ask, so run the
  `destroy` command it prints first. On a single EC2 host a state volume can stay: the command names
  it. Delete it, because it bills.
- **A single EC2 host cannot install the app:** the command names the step that failed and how to
  read the log. The stack itself exists, so fix the cause, run the `destroy` command it prints, and
  `deploy` again.
- **An update fails:** CloudFormation puts the stack back as it was. Fix the cause and run the same
  command again. If the stack is in another state, the command prints what to run.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### Update to a new image version

Update the checkout and run `deploy` again:

```bash
git pull
uv run dsql-migration-toolkit deploy
```

The image and the template move to the checkout's version, so the update also brings changes to the
app's permissions and to its ECS service. Every parameter you do not give keeps its value, so
`--dsql` and `--source` are not needed. The command shows the changes, marks what would be
replaced or removed, and asks. With `--yes` it stops instead if the update would replace or
remove the sign-in users or the load balancer. A single EC2 host updates
[differently](#4-update-a-host).

**Finish or stop running jobs first**: the update can restart the app. On ECS Fargate the command
looks for a running Full Load, says how far it is, and with `--yes` stops instead of ending it.
`destroy` does the same. An app of v0.1.623 or earlier does not say which jobs are its own: for that
one, the command only warns, also with `--yes`.

To change a setting, give only that one, such as
`deploy --set ContainerCpu=4096 --set ContainerMemory=8192`. A stack that runs your own image
keeps it until you name another with `--set ContainerImageUri=<image URI>`, such as a
[copy of the new version](#copy-the-published-image-to-your-own-ecr-repository).

An app stack created from an earlier version of this guide is named `mysql-dsql-migrator`
(`mysql-dsql-migrator-ec2` on a single EC2 host) and keeps that name: CloudFormation cannot
rename a stack. Use your stack's name in the update and teardown commands.

A short interruption is normal: the control plane is one task. Your data, the Aurora DSQL
cluster and any CDC infrastructure are not touched, and the same browser returns to the step it was
on; enter the database credentials again on Connect. See
[what survives an update, and rolling back](REFERENCE.md#update-by-hand-what-survives-and-rolling-back) before you go back to an older version.

**CDC infrastructure that v0.1.617 or earlier deployed** keeps streaming through the update, and you
can stop it, start it again and delete it. Start CDC asks you to delete it and deploy it again in
these cases:

- **It was never started,** and its source is PostgreSQL or a single EC2 host deployed it.
- **The new start point is later than the recorded one,** and a single EC2 host deployed it for a
  MySQL source.
- **It does not have a setting that this Start needs,** such as **Require TLS** on CDC infrastructure
  deployed before v0.1.604.

With a MySQL source, unless a single EC2 host deployed it, deleting it takes 15–25 minutes, because
AWS first removes the network interfaces of its Lambda function.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### Turn on AI assist (optional)

```bash
uv run dsql-migration-toolkit deploy --ai
```

AI assist runs only on Amazon Bedrock, with your AWS credentials. Someone with AWS Marketplace
permissions accepts the model's agreement once per account; then turn AI on in the app and run
**Verify AI access**. The models and that one-time step are in the
[reference](REFERENCE.md#enable-ai-assisted-conversion-optional).

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### Teardown

Remove things in this order, so that nothing is left running and billing:

1. **The CDC infrastructure**, if you deployed it. It costs the most. Delete it while the app is
   still up: **Start over (at the bottom of the sidebar) → Delete all CDC infrastructure** (2–5 minutes). If the app is already gone,
   [remove it by hand](REFERENCE.md#remove-the-cdc-infrastructure-without-the-app).

   This covers the CDC stacks that write to the connected Aurora DSQL cluster, so test the target
   connection first. CDC of another cluster has its own **Also delete** box.

   **PostgreSQL source with Full load + CDC:** if you never deployed the CDC infrastructure, still
   choose **Start over** while the app is up. The Full Load created a replication slot, which keeps
   WAL on the source. The dialog offers to drop the slot and the publication.
2. **The app stack:**

   ```bash
   uv run dsql-migration-toolkit destroy
   ```

   It lists what it deletes and what it keeps, and asks you to type the stack's name. It refuses
   while any CDC infrastructure of this tool is left in the region.
3. **What no stack owns:** the tool's S3 bucket, a self-signed test certificate, and any Route 53
   record you made. The [reference](REFERENCE.md#remove-everything-by-hand) has the commands. The Aurora DSQL cluster, its data and
   the source database stay.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### Troubleshooting

| Symptom | Likely cause / fix |
| --- | --- |
| The URL of the load balancer times out from your laptop | It is private: your address must reach the VPC and be in the allowed range. Over a VPN, run `deploy --allow-cidr <VPN range>` again. With no VPN, change to Session Manager with `deploy --access session-manager`, and run `open`. |
| `open` says access denied | Your IAM identity needs [the permissions to open the app](#who-can-open-the-app). |
| Connect cannot reach Aurora DSQL, in a VPC without internet access | The app needs a VPC endpoint for the cluster, with private DNS on, whose security group accepts port 5432. The cluster then has another host name, `<cluster id>.dsql-<suffix>.<region>.on.aws`. `deploy` fills it in when it finds the endpoint; if you made the endpoint later, run `deploy --config deploy.toml`. |
| Connect cannot reach the source DB | Its security group does not accept the app's subnets: [add the rules](#let-the-source-accept-the-app). Then check that `SourceDbPort` and `SourceDbSecurityGroupId` (or `SourceDbCidr`) name the right database. |
| Service never reaches `runningCount=1` | Usually the task cannot pull its image. `deploy` prints the reason as soon as a task stops, and `status` shows it later. After two failed starts ECS gives up: a first deploy fails, and an update goes back to the version before. To stop sooner, see [If the deploy fails or you stop it](#if-the-deploy-fails-or-you-stop-it). If you update by hand and change only the image of an older stack, ECS keeps trying for hours: [update the template too](REFERENCE.md#update-by-hand-what-survives-and-rolling-back). |
| Task stuck pulling image / no egress (private subnets, no NAT) | The default image is on ECR Public, and VPC endpoints do not carry its image pulls. Add a NAT gateway, or name public subnets with `--subnets`. With VPC endpoints only, [copy the image to your own ECR repository](#copy-the-published-image-to-your-own-ecr-repository), and check the endpoints that section lists. |
| Target group unhealthy / 502 | App not listening on `0.0.0.0:AppPort`, or health check path `/` failing — check container logs. |
| 504 / timeout from ALB | Task SG does not allow inbound from the ALB SG, or task is in a subnet without egress. |
| Cognito redirect loop / 401 | `AppDomainName` must match the cert and the Cognito callback `https://AppDomainName/oauth2/idpresponse`; user not created/confirmed. |
| DSQL auth errors | `DsqlClusterArn` scope, region (`DSQL_MIGRATOR_AWS_REGION`), and task-role `dsql:DbConnect`. |
| Bedrock errors when AI on | `BedrockModelArns` scope, the model enabled for the account (its agreement accepted, [reference](REFERENCE.md#enable-ai-assisted-conversion-optional)), and egress to the Bedrock endpoint. |
| AI replies denied with *the configured model is not enabled for this AWS account yet* (Verify AI access may have passed at first) | The model's one-time AWS Marketplace agreement is not in place: the first calls passed while the background subscription was attempted, and it failed because the task role (by design) cannot subscribe. Someone with AWS Marketplace permissions accepts it (Bedrock console, or `list-foundation-model-agreement-offers` + `create-foundation-model-agreement`, [reference](REFERENCE.md#enable-ai-assisted-conversion-optional)); wait about 2 minutes, then run Verify AI access again. No task-role change. |
| Need more detail when diagnosing a failure | Set log level to `DEBUG` under **Settings → Activity log** (the gear in the sidebar footer) to add Python stacktraces to activity-log failure events; toggle "Mirror to CloudWatch Logs" for a durable copy. No redeploy. |

---

<br>

## Run on a single EC2 host (from source)

For accounts that **cannot use containers/ECR**. The same control-plane
app runs on **one in-VPC EC2 host, from source**, as a **`systemd` service** — no image
build, no ECR, no ALB. You reach the UI over an **SSM port-forward** (the host has no
inbound rule). State (the Full Load job / session) lives on a
**retained EBS volume** — it survives a reboot and needs **no S3 bucket**.

Template: **`deploy/cloudformation-ec2.yaml`**.

<details>
<summary><b>Architecture diagram</b> — single EC2 host</summary>

<div align="center">
  <a href="../docs/images/architecture-aws-ec2.png"><img src="../docs/images/architecture-aws-ec2.png" alt="Single EC2 host architecture — the migration tool runs from source on one in-VPC EC2 host reached over an SSM port-forward (no ALB), drives Full Load to Aurora DSQL, with the Debezium source + custom DSQL sink connectors on MSK Connect loading plugins from S3" width="820"></a>
</div>

</details>

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### When to use it

- ✅ Your account/policy **forbids running containers or pulling from ECR**.
- ✅ You still want the **private in-VPC data path** (source → host → DSQL) that
  Fargate gives — not routing data through a laptop.
- ❌ Otherwise prefer **[ECS Fargate](#deploy-on-ecs-fargate)**: it opens the same way, and there
  is no host to patch.

> [!WARNING]
> **Single host = single point of failure.** There is no ALB, no Auto Scaling, no
> second task. State survives an instance reboot / replacement on the retained EBS
> volume, but the control plane itself is one box — fine for a migration you actively
> run, not a long-lived HA service.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 1. Prerequisites

- **This repository, [`uv`](https://docs.astral.sh/uv/) and the Session Manager plugin** on your
  machine. The plugin is how you open the UI
  ([install guide](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html)).
- **AWS credentials.** An administrator role is enough. A narrower one must be able to create
  the stack's resources through CloudFormation (IAM roles, an EC2 instance, an EBS volume, a security group and a Secrets Manager secret) and the tool's
  own S3 bucket, read your RDS, VPC and Aurora DSQL resources, and open the UI with
  `ssm:StartSession` (on the instance and the `AWS-StartPortForwardingSession` document),
  `ssmmessages:OpenDataChannel` (on your own sessions), `ec2:DescribeInstances`,
  `cloudformation:DescribeStacks` and `cloudformation:DescribeStackResources`.
- **An Aurora DSQL cluster** in the source's region. The
  [ECS Fargate prerequisites](#1-prerequisites) link to how to create one.
- **A subnet with internet egress**, in the source's VPC. At **first boot the host pulls `uv`,
  CPython and Python wheels and clones the repo from the public internet** (astral.sh · PyPI ·
  GitHub), so VPC endpoints alone are not enough. A private subnet behind a NAT gateway is best.
- **A way for the host to fetch the app source.** By default (`SourceMode=git`) it clones
  the public repo over HTTPS — no credentials. If the host's network can't reach the
  repo, upload a tarball of your checkout to a bucket this account owns and use
  `SourceMode=s3` (`SourceS3Uri`): the host downloads it only from a bucket this account
  owns (`aws s3api get-object --expected-bucket-owner`), so a bucket by that name in another
  account is refused.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 2. Deploy

Run this from a checkout of this repository, v0.1.623 or later:

```bash
git clone --filter=blob:none https://github.com/awslabs/dsql-migration-toolkit.git
cd dsql-migration-toolkit
uv run dsql-migration-toolkit deploy --target ec2 --dsql "<cluster ARN>" --source "<RDS identifier>"
```

It works as [on ECS Fargate](#2-deploy-the-app-stack): it finds the region, VPC, security group
and port, shows the values and the changes, and asks before it creates anything. The
differences:

- It picks one subnet: a private one with an outbound route, else a public one. In a public subnet
  the host gets a public IP address, its only way out to the internet, which AWS bills by the hour.
  Nothing can connect to it from outside: its security group has no inbound rule. `--subnets` names
  another subnet.
- The host installs the release that your checkout belongs to. `--set SourceRepoRef=<branch or tag>`
  names another one.
- There is no load balancer, so there is no certificate, `--public` or `--allow-cidr`.
- The default stack name is `dsql-migration-toolkit-ec2`. Outside the folder with this deploy's
  `deploy.toml`, give it to `status` and `destroy` with `--stack-name`, also
  [if the deploy fails or you stop it](#if-the-deploy-fails-or-you-stop-it).
- `--set SourceMode=s3 --set SourceS3Uri=s3://<bucket>/<key>` runs your own tarball.

It waits until the host has installed the app, usually a few minutes, and ends with the
command that [opens the UI](#3-reach-the-ui-ssm-port-forward). Ctrl-C stops only the
waiting. The host installs Python 3.12 and wheels over 443, then starts the service. Its log is
`/var/log/dsql-migrator-userdata.log` (readable by root only, so use `sudo`) on the host.

**Then [let the source accept the host's subnet](#let-the-source-accept-the-app)**, as on ECS
Fargate.

The parameters for `--set`, and deploying from the Console or the AWS CLI, are in the
[reference](REFERENCE.md#parameters-and-deploying-by-hand).

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 3. Reach the UI (SSM port-forward)

```bash
uv run dsql-migration-toolkit open --stack-name dsql-migration-toolkit-ec2
```

It works as [on ECS Fargate](#open-the-app). In the folder with this deploy's `deploy.toml`, leave
out `--stack-name`. To forward the port with the AWS CLI instead, for example on a machine without
this repository, use the stack's output `HostInstanceId`. The output `SsmPortForwardCommand` is this
same command, ready to run:

```bash
INSTANCE_ID=$(aws cloudformation describe-stacks --stack-name dsql-migration-toolkit-ec2 \
  --region "$AWS_REGION" --query "Stacks[0].Outputs[?OutputKey=='HostInstanceId'].OutputValue" --output text)

aws ssm start-session --target "$INSTANCE_ID" \
  --document-name AWS-StartPortForwardingSession \
  --parameters '{"portNumber":["8080"],"localPortNumber":["8080"]}' \
  --region "$AWS_REGION"
```

Open `http://localhost:8080` → the tool UI loads (the same guided workflow). If the page does not
load, `status --stack-name dsql-migration-toolkit-ec2` says whether the app is ready. If port 8080 is taken on your machine,
such as by the tool running locally, change `localPortNumber` and open that port. Check the
service health over SSM Run Command with `systemctl is-active dsql-migrator.service` and
`journalctl -u dsql-migrator`.

Keep the command running while you use the app. If your account's automatic patching restarts the
host, the app starts with it. `open` then connects again; run the AWS CLI command again yourself. The tool opens at **Connect**:
[have these ready](#what-you-see-first), then follow the manual from
[Connect to your source and target](../docs/manual/en/01-setup.md#15-connect-to-your-source-and-target).

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 4. Update a host

Run `deploy` again with what you want to change; everything else keeps its value:

```bash
uv run dsql-migration-toolkit deploy --target ec2 --set InstanceType=t3.xlarge
```

- **It does not move the host to a newer version of the app.** A host installs the app at first
  boot only. For a newer version, deploy a new stack with another `--stack-name` (it does not have
  this host's saved sessions), then `destroy` this one.
- **It does bring the newer template's permissions**, such as those of the CDC and AI features.
- **Do not update a host that installed v0.1.617 or earlier if you use CDC on it.** That version
  cannot start CDC with the newer template. Deploy a new stack instead.
- **It stops before an update that would replace the host**, which happens once AWS has published a
  newer Amazon Linux image: the new host could not attach the state volume.
- **Some settings also need a change on the host.** See
  [what an update changes](REFERENCE.md#what-an-update-changes-on-the-host).
- **Finish or stop running jobs first.** An update can restart the host.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 5. Teardown

Delete the CDC infrastructure first if you deployed it, **while the host is still running**:
**Start over (at the bottom of the sidebar) → Delete all CDC infrastructure**. This covers the CDC
stacks that write to the connected Aurora DSQL cluster, so test the target connection first. CDC of
another cluster has its own **Also delete** box.

**PostgreSQL source with Full load + CDC:** if you never deployed the CDC infrastructure, still
choose **Start over** while the host is running. The Full Load created a replication slot, which
keeps WAL on the source. The dialog offers to drop the slot and the publication.

Then delete the stack:

```bash
uv run dsql-migration-toolkit destroy --stack-name dsql-migration-toolkit-ec2
```

It lists what it deletes and what it keeps, and asks you to type the stack's name.

> [!WARNING]
> **The state volume stays, and bills until you delete it.** `destroy` prints its ID. If you
> deployed CDC, the tool's S3 bucket stays too: the [reference](REFERENCE.md#teardown-by-hand) has the commands.

---

<br>

## More detail

| To read about | Go to |
| --- | --- |
| Deploying from the Console or the AWS CLI | [Deploy by hand (Console or AWS CLI)](REFERENCE.md#deploy-by-hand-console-or-aws-cli) |
| Every parameter | [Parameter reference](REFERENCE.md#parameter-reference) |
| CPU and memory for a real Full Load | [Task sizing — `ContainerCpu` / `ContainerMemory`](REFERENCE.md#task-sizing--containercpu--containermemory) |
| A custom domain and Cognito users | [Point DNS at the ALB — optional (custom domain only)](REFERENCE.md#point-dns-at-the-alb--optional-custom-domain-only) |
| Logs and diagnostics | [Verify](REFERENCE.md#verify) |
| Update by hand, rolling back | [Update by hand, what survives, and rolling back](REFERENCE.md#update-by-hand-what-survives-and-rolling-back) |
| AWS services and the architecture diagram | [AWS services used](REFERENCE.md#aws-services-used) |
| Environment variables | [Environment variables](REFERENCE.md#environment-variables) |
| Security notes | [Security notes](REFERENCE.md#security-notes) |
| Building your own image | [Appendix — Build your own image (ECS Fargate only)](REFERENCE.md#appendix--build-your-own-image-ecs-fargate-only) |
