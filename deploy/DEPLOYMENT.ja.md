# デプロイガイド — MySQL / PostgreSQL → Aurora DSQL Migration Toolkit (app-stack)

_言語: [English](DEPLOYMENT.md) | [한국어](DEPLOYMENT.ko.md) | **日本語**_

本ツールは**お客様自身の AWS アカウント内（シングルテナント）に**デプロイします — どこでも
同じツール・同じ UI で、**どこで実行するか**だけが異なります。オプションのストリーミング
**CDC パイプライン**（MSK + Debezium + シンク）は別の `cdc-stack` であり、本書では扱いません。

## 実行場所を選ぶ

1 つを選んでください — 各モードには以下に専用セクションがあります。

- **[ローカルで実行](#ローカルで実行)** — `uv run …`、**インフラ不要。** ご自身のマシンがエンジンに
  なるため、ソース（MySQL または PostgreSQL）と DSQL の**両方**に到達できる必要があります。評価・小規模な移行に最適。
  **👉 まずこちらを試してください。**
- **[ECS Fargate にデプロイ](#ecs-fargate-にデプロイ)** — **実運用・大規模な移行に推奨。** ご自身の
  VPC 内で、単一タスクの **ECS Fargate** サービスとして動作します。イメージは **ECR** から取得するため、
  データ経路は AWS 内にとどまります（ノート PC を経由しません）。アプリは **AWS Systems Manager
  Session Manager** 経由で `localhost` に開きます。ロードバランサー、証明書、VPN、インバウンドルールは
  不要です。オプションで **HTTPS ロードバランサー**も使えます（プライベート、または **Cognito** サインインを
  付けて公開）。
- **[単一 EC2 ホストで実行](#単一-ec2-ホストで実行-ソースから)** — アプリを
  **ソースから**（`git` + `uv` + **systemd** サービス）実行し、**SSM ポートフォワード**で接続します
  （ALB もインバウンドルールもなし）。状態は保持型 EBS ボリュームに保存します。
  アカウントが**コンテナ/ECR** を使えない場合に選びます。

パラメータ、手動でのデプロイ、環境変数、セキュリティに関する注記は[デプロイリファレンス](REFERENCE.ja.md)にあります。

---

<br>

## 概算コスト

**us-east-1**（2025）基準の**桁レベル**の概算であり — **見積もりではありません**。実際のコストは
リージョン・使用量で変動するため、[AWS Pricing Calculator](https://calculator.aws/) でアカウント基準
に算定してください。性質の異なる 2 つの部分:

**1. コントロールプレーンのアプリ**（デプロイ中は常時稼働）— 少額:

| リソース | 概算コスト | 備考 |
|---|---|---|
| ECS Fargate タスク | ~$0.05–0.20/hr | デフォルト 1 vCPU/2 GB → 大規模 Full Load 時 4 vCPU/8 GB; 選んだ CPU/メモリに比例 |
| NAT ゲートウェイ（アプリのサブネットが使う場合） | 1 GB あたり ~$0.045 | Full Load が Aurora DSQL に書き込むデータはすべてここを通ります: 1 TB あたり約 $45 |
| Application Load Balancer | ~$0.0225/hr + LCU | ロードバランサーを選んだ場合のみ |
| EC2 インスタンス + EBS ボリューム | インスタンスタイプの時間料金 + ボリューム料金 | EC2 モードのみ、Fargate タスクとロードバランサーの代わり。ボリュームは削除するまで課金 |
| S3（ジョブ/セッション状態・プラグインバケット）+ CloudWatch Logs | セント単位 | ごく僅か |
| Cognito（任意） | 管理者数名は無料枠内 | OIDC ログイン有効時のみ |

**大規模な Full Load は、NAT ゲートウェイを通さないほうが安くなります。** 方法は 2 つあります。

- **クラスター用の VPC エンドポイント**（[AWS PrivateLink](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/privatelink-managing-clusters.html)）:
  1 TB あたり約 $10 と、アベイラビリティーゾーンごとに 1 時間 $0.01 です。プライベート DNS 名を有効にし、アプリの
  セキュリティグループと、CDC を使う場合はコネクタのセキュリティグループから、ポート 5432 で接続できるようにして
  ください。新しくデプロイする場合は、`deploy` がエンドポイントを自動で見つけます。デプロイ済みのアプリでは、
  `deploy --dsql "<クラスター ARN>"` をもう一度実行してください。
- **アプリをパブリックサブネットに置く**（`--subnets`）: 1 GB あたりの料金はなく、タスクのパブリック IP アドレスに
  1 時間あたり約 $0.005 かかります。この場合も、セキュリティグループはインターネットからの接続を受け付けません。

Aurora **DSQL**（ターゲット）とリージョン間**データ転送**は**使用量ベース**（書き込み・ストレージ・
egress）で事前算定不可 — 計算機を参照。

**2. 任意の CDC パイプライン**（CDC 移行の実行中のみ）— **ここが支配的**:

| リソース | 概算コスト |
|---|---|
| **Amazon MSK Serverless**（1 クラスタ） | ~$0.75/hr 基本 **+ パーティション時間/ストレージ**（トピックは変更を 30 日間保持） |
| **MSK Connect**（ソース + シンク） | ~6 MCU × $0.11 ≈ $0.66/hr |
| NAT ゲートウェイ（スタックが自前で作る場合のみ） | ~$0.045/hr + GB あたりデータ処理 |

→ **CDC の実行中は 1 時間あたり ≈ $1.5–$2.0、開始前と停止中は 1 時間あたり ≈ $0.8–$1.1**: コネクタは CDC の
実行中にだけ存在します。CDC パイプラインは**デプロイした時点から
削除するまで課金が続く**ため、**移行が完了したらすぐに「CDC インフラの削除」を
実行**してください。CDC なしの Full Load はこれらを**一切**作りません。（アプリもデプロイ時に同じ
概算を文脈内で表示し、後片付けの段階で残存課金を警告します。）

---

<br>

## ローカルで実行

**ECS Fargate のデプロイを決める前に、まずローカルで試してください** — **コマンド 1 つで
UI が起動します。それだけです。**

```console
$ uv run dsql-migration-toolkit ui
NiceGUI ready to go on http://127.0.0.1:8080
```

この URL をブラウザで開けばすぐ使えます — **インフラも、ビルドも、作成する AWS リソースも
ありません。** 最初の確認・評価・小規模な移行に最適で、Fargate に進むか決める前に試すのに
向いています。

<details>
<summary><b>スクリーンショット</b> — ツールの UI（ガイド付き 5 ステップのワークフロー）</summary>

<div align="center">
  <a href="../docs/images/demo-ui.png"><img src="../docs/images/demo-ui.png" alt="ツールの UI — ガイド付き 5 ステップの移行ワークフロー" width="900"></a>
</div>

</details>

UI はご自身のマシンで動作し（ブラウザ → `127.0.0.1:8080`）、**移行そのものもそこで実行
されます**。ご自身のワークステーションがソースを読み取り DSQL に書き込むエンジンとなるため、
すべてのデータがご自身のマシンとそのネットワークを通過します。つまり、**ご自身のデスクトップが
ソース（MySQL または PostgreSQL）_と_ ターゲット Aurora DSQL の _両方_ に到達できる必要があります** —
プライベートなソースには SSM ポートフォワード / VPN が必要で、ご自身のマシンには
DSQL リージョンへのアウトバウンド HTTPS + AWS 認証情報が必要です。インフラ不要 —
評価 / 小規模な移行 / 開発に最適です。これはホスティングされたアーキテクチャ
では *ありません*。実際の移行には **[ECS Fargate](#ecs-fargate-にデプロイ)** を使用してください。

> [!TIP]
> **再起動をまたいでセッション（と編集内容）を維持する。** 固定の `DSQL_MIGRATOR_STORAGE_SECRET` を
> 保存しておくと、ブラウザセッション ID（保存されたワークベンチが格納されるキー）が変わりません。
> リポジトリのルートで **1 回だけ** 実行してください。以降の `ui` は `.env` からこの値を読み取ります:
>
> ```bash
> echo "DSQL_MIGRATOR_STORAGE_SECRET=$(openssl rand -hex 32)" >> .env
> ```
>
> - **設定しないと** — 再起動のたびに新しいセッション ID が発行され、ワークフローの進捗**および
>   Schema Conversion の編集内容**（カスタマイズしたターゲット DDL、例: `TINYINT(1)`→`smallint`）が
>   復元されず、Full Load を再実行するとデフォルトの変換でテーブルが再作成されます。
> - **設定すると** — セッションは中断したところから再開され、再実行では適用済みのスキーマが
>   再利用されます。
>
> この値はシークレットとして扱ってください。`.env` は git の管理対象外です。

---

<br>

## ECS Fargate にデプロイ

> [!TIP]
> **実運用・大規模な移行に推奨。** データ経路全体がノート PC ではなく AWS 内にとどまります
> （ソース → Fargate → DSQL）。

### 最初に決めること: アプリの開き方

| 開き方 | デプロイ方法 | 向いている場合 |
| --- | --- | --- |
| **Session Manager**（デフォルト） | 下のコマンド | 1 人または数人が移行のためにツールを使う場合。自分のマシンの `http://localhost:8080` で開きます。VPN もドメインも証明書も不要で、アプリを開ける人は IAM で決まります |
| **プライベートロードバランサー** | `--access load-balancer` | チームが、VPC への VPN や Direct Connect 経由で URL から開く場合。[追加](#プライベートロードバランサー)しない限り**サインインはなく**、許可したアドレス範囲にいる人なら誰でもアプリを開けます |
| **パブリックロードバランサー** | [`--public`](#cognito-サインインを付けて公開する) | インターネットから開く必要があり、ドメインを所有している場合。手前に必ず Cognito のサインインが入ります |

Session Manager とロードバランサーは、後から `deploy --access` で切り替えられます。切り替えは、移行を始める前か、
終わった後に行ってください。アプリのアドレスが変わり、ブラウザは新しいセッションを開始するためです。ロード
バランサーのプライベートとパブリックは切り替えられません。以前のバージョンでデプロイしたスタックには
ロードバランサーがあり、更新してもそのまま使い続けます。

コマンド 1 つでスタックを作成します。このリポジトリの v0.1.623 以降のチェックアウトで実行してください。

```bash
git clone --filter=blob:none https://github.com/awslabs/dsql-migration-toolkit.git
cd dsql-migration-toolkit
uv run dsql-migration-toolkit deploy --dsql "<クラスター ARN>" --source "<RDS 識別子>"
uv run dsql-migration-toolkit open
```

`--dsql` や `--source` を省くと、リージョンにあるものの一覧から選べます。残りの値は、この 2 つからすべて見つけます。それぞれの値とその出どころ、作成するリソースを先に表示し、何かを
作成する前に確認を求めます。デプロイは数分で終わり、続けて実行する `open` がアプリをブラウザで開きます。イメージは
**ECR Public** に公開されたものを取得するため、ビルドは不要です。`--dry-run` を付けると、先に内容だけを確認できます。
このとき作成されるのは、ツールの S3 バケットだけです。

### 1. 前提条件

- **このリポジトリと [`uv`](https://docs.astral.sh/uv/)** — コマンドを実行するマシンに必要です。このガイドの `aws`
  コマンドには、最新の **AWS CLI v2** も必要です。
- **[Session Manager プラグイン](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html)** —
  アプリを開くマシンごとに必要です。macOS では `brew install --cask session-manager-plugin` を実行します。
- **AWS 認証情報** — 管理者ロールがあれば十分です。権限を絞ったロールの場合は、
  CloudFormation でスタックのリソース（IAM ロール、ECS、セキュリティグループ、
  Secrets Manager シークレット、CloudWatch Logs）を作成し、ツールの S3 バケットを
  作成し、RDS、VPC、Aurora DSQL のリソースを読み取れる権限が必要です。アプリを開くには、
  [こちらの権限](#アプリを開ける人)が必要です。ロードバランサーを使う場合は、Elastic Load Balancing と ACM の権限も
  必要です。自己署名のテスト証明書を使う場合は、`openssl` と、ACM へインポートする権限も必要です。公開アクセスには、
  Cognito の権限も必要です。
- **ソースと同じリージョンの Aurora DSQL クラスター**
  （[作成方法](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/getting-started.html)）
- **このアカウントが所有する VPC** — ソースに到達でき、インターネットへ出られるサブネットが必要です。
  ロードバランサーを使う場合は、2 つのアベイラビリティーゾーンのサブネットが必要です。
  指定しなければ、ソースの VPC を使います。インターネットへ出られない場合は、
  [イメージを自分の ECR リポジトリにコピー](#公開イメージを自分の-ecr-リポジトリにコピーする)してください。
- **VPC 内にあるソース** — express configuration で作成した Aurora PostgreSQL クラスターは、どの VPC にも属しません。先に VPC へ
  移すか、スナップショットを VPC 内に復元してください。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 2. app-stack のデプロイ

`--dsql` にはクラスターの ARN、エンドポイント、識別子のいずれかを、`--source` には RDS または Aurora の
インスタンスかクラスターの識別子またはエンドポイントを指定します。省くと、リージョン（`--region`、なければ
`AWS_REGION`、それもなければプロファイルのリージョン）のクラスターとデータベースを表示し、番号で選んでもらいます。
ソースが RDS にない場合は、場所を直接指定してください。

```bash
uv run dsql-migration-toolkit deploy --dsql "<クラスター ARN>" \
  --vpc-id "<VPC ID>" --source-cidr 10.20.0.0/16 --source-port 3306
```

**自動で見つける値**

| 値 | どこから見つけるか | 自分で決めるには |
| --- | --- | --- |
| リージョン | クラスターの ARN またはエンドポイント | クラスターの識別子だけを渡すときは `--region`（なければ `AWS_REGION`、それもなければプロファイルのリージョン） |
| VPC、ソースのセキュリティグループとポート | ソースデータベース | `--source` の代わりに `--vpc-id`、`--source-cidr`、`--source-port` |
| Connect に入力しておくソースのエンジンと writer のホスト | ソースデータベース。Aurora の reader やインスタンスを指定すると、そのクラスターの writer を使います | `--set SourceDbEngine`、`--set SourceDbHost` |
| サブネット | VPC のルートテーブル。外部へ出られるプライベートサブネットを使い、なければパブリックサブネットを使ってタスクにパブリック IP を付けます。プライベートサブネットがあっても、アドレス不足などで使えないときは先に確認します | `--subnets`、`--alb-subnets` |
| アプリの開き方 | Session Manager。インバウンドルールはありません | `--access load-balancer`、`--public` |
| Aurora DSQL のホスト名 | クラスターのパブリックな名前。VPC にそのクラスターの VPC エンドポイントがあれば、プライベートな名前 | `--set DsqlEndpoint` |

**確認を求めること**

- **Aurora DSQL クラスターとソースデータベース。** 省いたときだけ尋ねます。1 つしかなければ、それを使うと表示して進みます。
- **HTTPS 証明書。** ロードバランサーを使うときだけ尋ねます。`--certificate` で ACM 証明書を指定するか `--self-signed` を
  付ければ、尋ねません。どちらもなければ、ブラウザが警告する自己署名の**テスト**証明書を提案し、以前に作成したものが
  あれば再利用します。
- **どれを使うか。** 同等ではない候補が複数あるときは、一覧を表示して選んでもらいます。黙って選ぶことは
  ありません。
- **実行してよいか。** 変更内容を表示したあと、最後に確認します。

**よく使うオプション**（すべての一覧は `deploy --help`）

| オプション | 動作 |
| --- | --- |
| `--dry-run` | 値と変更内容を表示するだけで、何も適用しません。ツールの S3 バケットと、その中のテンプレートは残ることがあります。 |
| `--access load-balancer` | Session Manager の代わりに、アプリの手前に[プライベートロードバランサー](#プライベートロードバランサー)を置きます。 |
| `--allow-cidr 10.0.0.0/8` | ロードバランサーを使う場合に、アプリを開けるアドレス範囲を 1 つ指定します。VPN や Direct Connect で接続する場合は、その範囲を指定してください。 |
| `--ai` | [AI アシスト](REFERENCE.ja.md#ai-アシスト変換の有効化-オプション) を有効にします。 |
| `--set ContainerCpu=4096 --set ContainerMemory=8192` | その他の [テンプレートパラメータ](REFERENCE.ja.md#パラメータリファレンス) を設定します。この例は、実運用の Full Load 向けの [タスクサイズ](REFERENCE.ja.md#タスクのサイジング--containercpu--containermemory) です。 |
| `--tag team=data` | スタックとそのリソースにタグを付けます。複数のタグには繰り返して指定します。アプリが後で作成する CDC スタックにも同じタグが付きます。 |
| `--stack-name` | デフォルトは `dsql-migration-toolkit`。小文字で、最大 28 文字。 |
| `--profile` | 使用する AWS プロファイル。 |

#### ソースでアプリからの接続を許可する

**`deploy` はソースのセキュリティグループを変更しません。** グループのインバウンドルールを読み取り、ソースがアプリからの
接続をすでに許可しているかどうかを表示します。許可していなければ、足りないルールを追加するコマンドを、確認を求める前と
最後の 2 回表示します。そのセキュリティグループの管理者が、スタックの作成中に実行できます。

`--source-cidr` で指定したソースの場合や、手動でデプロイする場合は、アプリのサブネットごとにインバウンドルールを 1 つ、
自分で追加してください。ポートは `SourceDbPort`、サブネットは `ServiceSubnetIds`（EC2 では `HostSubnetId`）です。

```bash
# 各サブネットのアドレス範囲:
aws ec2 describe-subnets --region "<リージョン>" --subnet-ids "<サブネット ID>" "<サブネット ID>" \
  --query 'Subnets[].CidrBlock' --output text
# 範囲ごとに 1 回 (MySQL は 3306、PostgreSQL は 5432、または実際に使っているポート):
aws ec2 authorize-security-group-ingress --region "<リージョン>" --group-id "<ソースのセキュリティグループ ID>" \
  --protocol tcp --port 3306 --cidr "<サブネットの範囲>"
```

`InvalidPermission.Duplicate` が返る場合、そのルールはすでにあります。移行が終わったらルールを削除してください。
サブネットの代わりにアプリのセキュリティグループを指定したルールでも、アプリは接続できます。ただし、そのルールは
`destroy` の前に削除してください。ほかのグループのルールから参照されているセキュリティグループを、AWS は削除しない
ためです。CDC を使う場合は、コネクタのサブネットからの接続も許可する必要があります。コネクタはアプリのセキュリティ
グループを使いません。

#### アプリを開く

```bash
uv run dsql-migration-toolkit open
```

`http://localhost:8080` をアプリに転送し、ブラウザを開きます。アプリを使っている間は実行したままにし、終わったら
Ctrl-C で止めます。別のローカルポートを使うには `--port` を指定します。

- **移行はこのコマンドに依存しません。** Full Load と CDC は AWS で動作します。コマンドを止めても、ノート PC がスリープ
  しても続きます。様子を見るには、`open` をもう一度実行してください。
- **自動で再接続します。** セッションが終了したとき、ネットワークが変わったとき、アプリのタスクが置き換わったときです。
- **セッションをアイドル状態にしません。** アプリが応答するかどうかを、15 秒ごとに確認するためです。1 つのセッションが
  続く時間を制限するには、Session Manager の
  [最大セッション時間](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-preferences-max-timeout.html)を
  設定します。

ロードバランサーを使う場合、`open` は代わりに表示された URL を開きます。

##### アプリを開ける人

Session Manager の場合は、アプリのタスクに対する `ssm:StartSession` を IAM で許可されている人なら、誰でも開けます。
アプリ自体にサインインはありません。アプリを開くことだけを許可するには、次のポリシーを付与します。リージョン、
アカウント、スタックの名前である `dsql-migration-toolkit` は、ご自身のものに置き換えてください。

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

- **`ForwardAPort` は変えないでください。** 条件を外すか、ほかのドキュメントを加えると、`ssm:StartSession` で、アプリの
  IAM ロールを持つコンテナの root シェルも開けます。`ecs:ExecuteCommand` でも同じことができるため、アプリを使う
  だけの人には付与しないでください。
- **MFA を必須にしてください。** このポリシーを付けるロールまたは許可セットで設定します。
- **AWS CloudTrail に記録が残ります。** 誰がいつセッションを開始したかがわかります。転送したポートを通る内容は、
  Session Manager のログには残りません。

##### プライベートロードバランサー

```bash
uv run dsql-migration-toolkit deploy --dsql "<クラスター ARN>" --source "<RDS 識別子>" \
  --access load-balancer --allow-cidr "<VPN の範囲>"
```

表示された URL を、VPC 内から、または VPC への VPN や Direct Connect 経由で開きます。接続元のアドレスは、許可した範囲に
入っている必要があります。この範囲は、VPC 自身の範囲か、`--allow-cidr` に指定した範囲です。指定した範囲は VPC の範囲を
**置き換える**ため、全員を含む範囲を 1 つ指定してください。自己署名証明書の場合は、最初にブラウザが警告を表示するので、
そのまま進んでください。

**範囲内にいる人なら、誰でもアプリを開けます。** サインインを必須にするには、
`--set EnableCognitoAuth=true --admin-email <メールアドレス>` を付けます。ロードバランサーが Cognito を呼び出すため、
そのサブネットには NAT ゲートウェイへのルートが必要です。

##### 最初に表示される画面

ツールは **Connect** 画面から始まり、次の項目は入力済みです。

- **ソース:** `--source` を付けてデプロイした場合は、エンジン、ホスト、ポート。ユーザー名とパスワードを用意してください。
  PostgreSQL ではデータベース名も必要です。
- **ターゲット:** Aurora DSQL クラスターのエンドポイントとリージョン。パスワードはありません。アプリが自身の IAM
  ロールでサインインします。

その後は [**ユーザーマニュアル**](../docs/manual/ja/README.md) に従い、
[ソースとターゲットへの接続](../docs/manual/ja/01-setup.md#15-ソースとターゲットへの接続) から進めてください。

#### Cognito サインインを付けて公開する

`--public` はアプリをインターネットに公開し、その手前に必ず Cognito のサインインを置きます。同じリージョンにある、
所有するドメインの ACM 証明書と、最初のユーザーのメールアドレスが必要です。

```bash
uv run dsql-migration-toolkit deploy --dsql "<クラスター ARN>" --source "<RDS 識別子>" \
  --public --certificate "<証明書 ARN>" --domain migrate.example.com \
  --admin-email you@example.com
```

- Cognito がそのユーザーに一時パスワードをメールで送ります。ユーザーを追加するには
  [運用者ユーザーの作成](REFERENCE.ja.md#運用者ユーザーの作成-cognito--cognito-を有効にした場合のみ) を参照してください。
- `--domain` には証明書に含まれる名前を指定します。デプロイ後に
  [その名前を ALB に向けて](REFERENCE.ja.md#dns-を-alb-に向ける--オプション-カスタムドメインのみ) ください。指定しないと
  アドレスは ALB 自身の名前になり、ブラウザが証明書を警告します。
- サインインページにはどこからでも到達できます。範囲を絞るには `--allow-cidr` を使います。
- ロードバランサーは、プライベートと公開を切り替えられません。新しい `--stack-name` で別のスタックをデプロイして
  ください。

#### 公開イメージを自分の ECR リポジトリにコピーする

タスクのサブネットにインターネットへの経路がない場合に必要です。公開イメージは ECR Public にあり、VPC
エンドポイント経由では取得できません。

次のコマンドは、インターネットに接続でき、Docker または互換ツールがあるマシンで、リポジトリのルートから
実行します。チェックアウトがデプロイするイメージをそのままコピーします。`AWS_REGION` にはソースのリージョンを
指定します。イメージは、タスクのアーキテクチャである `linux/amd64` 用です。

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

デプロイする前に、VPC に次のエンドポイントがあることを確認してください。

- **すべてのデプロイ:** ecr.api、ecr.dkr、S3（ゲートウェイ）、logs、secretsmanager、sts、ssmmessages（Session Manager で
  アプリを開くため）と、Aurora DSQL クラスターの
  [接続エンドポイント](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/privatelink-managing-clusters.html#privatelink-connecting-clusters)。
  ソースのパスワードが Secrets Manager にある場合は、rds も必要です。
- **AI アシストを使う場合:** Bedrock runtime。
- **CDC を使う場合:** CloudFormation や Amazon MSK など、CDC がさらに呼び出す AWS API。

インターフェイスエンドポイントでは、プライベート DNS を有効にしてください。エンドポイントのセキュリティグループでは、
アプリのサブネットのアドレス範囲からのポート 443 の接続を許可し、Aurora DSQL クラスターのエンドポイントでは
ポート 5432 の接続を許可してください。

次に、コピーしたイメージでデプロイします。インターネットへの経路がないサブネットは、コマンドが自動では選ばない
ため、ご自身で指定します。

```bash
uv run dsql-migration-toolkit deploy --dsql "<クラスター ARN>" --source "<RDS 識別子>" \
  --subnets "<サブネット ID>,<サブネット ID>" --set ContainerImageUri="$IMAGE"
```

- **このリポジトリのタグは変更できないため、** 常に同じイメージを指します。タグの代わりにダイジェストで
  指定するには、`docker push` が表示するダイジェストを使います。
- **更新では、コピーしたイメージはそのままで、** テンプレートだけがチェックアウトの
  バージョンに変わります。そのため、そのバージョンのイメージもコピーし（`create-repository` は不要）、更新時に指定します:
  `deploy --set ContainerImageUri="$IMAGE"`。
- **この場合、ECR の pull-through キャッシュは簡単な方法ではありません。** ECR を AWS PrivateLink 経由で使うと、
  キャッシュを通してイメージを初めて取得するときに
  [インターネットへの経路が必要です](https://docs.aws.amazon.com/AmazonECR/latest/userguide/vpc-endpoints.html#ecr-vpc-endpoint-considerations)。

#### オプションをファイルに保存する

`--config` なしで初めてデプロイすると、そのときの入力を `./deploy.toml` に保存します（ファイルがすでにあれば
そのまま残します）。シークレットは含まれず、git の対象からも外れています。自分で書く場合もオプション名をそのまま
使い、テンプレートパラメータは `[set]` に、タグは `[tags]` に入れます。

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

コマンドラインのオプションは、ファイルより優先されます。同じフォルダで実行する `status`、`destroy`、次の `deploy` は、
スタックの名前、リージョン、プロファイルを `./deploy.toml` から自動で読み取り、そのことを表示します。`--stack-name` か
`--region` を指定した場合や、`AWS_REGION` が別のリージョンの場合は読み取らず、`destroy --yes` も読み取りません。ファイルの
スタックがデフォルトのスタックでなければ、`deploy --yes` は停止します。ほかの値は、`--config` を指定したときだけ読み込みます。

#### スクリプトや AI エージェントから実行する

`--yes` が代わりに答えるのは、最後の実行確認だけです。ほかに尋ねる必要が生じたときは停止し、候補と指定すべき
オプションを示します。ロードバランサーを使う場合は、`--certificate` か `--self-signed` を一緒に指定してください。
終了コードは、成功（dry run を含む）が 0、失敗が 1、コマンドラインの誤りが 2 です。

AI コーディングエージェントに長いプロンプトは不要です。まず `deploy --dry-run` を実行して結果を見せ、同意を得て
からデプロイするように指示してください。

#### デプロイした後

```bash
uv run dsql-migration-toolkit open
uv run dsql-migration-toolkit status
uv run dsql-migration-toolkit deploy
uv run dsql-migration-toolkit destroy
```

`status` はスタックの状態、イメージ、URL に加えて、アプリが動いているか、最後のタスクが失敗した理由、ログを見るコマンドを
表示します。`deploy` をもう一度実行すると [更新](#新しいイメージバージョンへの更新) し、`destroy` はスタックを
[削除](#teardown) します。`./deploy.toml` がなければ、デフォルトのスタック名と `AWS_REGION` のリージョン（なければ
プロファイルのリージョン）を使います。そのスタックがなければ、リージョンにあるこのツールのアプリスタックを一覧で表示します。

同じテンプレートを Console や AWS CLI から自分でデプロイするには、[手動でデプロイする](REFERENCE.ja.md#手動でデプロイする-console-または-aws-cli)を参照してください。

#### デプロイが失敗したとき、または中断したとき

- **変更を承認する前に Ctrl-C を押した場合:** 何もデプロイされません。コマンドは準備したものを削除しますが、ツールの
  S3 バケットは残ります。
- **承認後に Ctrl-C を押した場合、または認証情報の期限が切れた場合:** 止まるのは進行状況の表示だけで、
  CloudFormation は AWS 側で処理を続けます。必要ならサインインし直し、表示された `status` コマンドを実行してください。
- **実行中のデプロイを止めたい場合:** CloudFormation の処理が終わるまで `destroy` は実行できません。`status` が
  表示する AWS コマンドを実行してください。初回のデプロイでは `aws cloudformation delete-stack`、更新では
  `aws cloudformation cancel-update-stack` です。単一 EC2 ホストの初回のデプロイを止めると、状態ボリュームが
  残ることがあります。課金が続くため、削除してください。
- **初回のデプロイが失敗した場合:** 何が失敗したかを表示します。原因を直して同じコマンドをもう一度実行すると、失敗した
  スタックを削除するか確認し、そのままデプロイを続けます。`--yes` を付けると尋ねないので、先に、表示された `destroy`
  コマンドを実行してください。単一 EC2 ホストでは状態ボリュームが残ることがあり、コマンドがその ID を表示します。課金が
  続くため、削除してください。
- **単一 EC2 ホストがアプリをインストールできなかった場合:** 失敗した手順と、ログの見方を表示します。スタック自体は
  作成されています。原因を直し、表示された `destroy` コマンドを実行してから、`deploy` をもう一度実行してください。
- **更新が失敗した場合:** CloudFormation がスタックを元の状態に戻します。原因を直して、同じコマンドをもう一度実行して
  ください。スタックが別の状態にあるときは、実行すべきコマンドを表示します。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 新しいイメージバージョンへの更新

チェックアウトを最新にして、`deploy` をもう一度実行します。

```bash
git pull
uv run dsql-migration-toolkit deploy
```

イメージとテンプレートがチェックアウトのバージョンに変わるため、アプリの権限と ECS サービスの設定の変更も反映
されます。指定しなかったパラメータは現在の値のままなので、`--dsql` と
`--source` は不要です。変更内容を表示し、置き換えや削除になるものに印を付けてから、確認を求めます。`--yes` を
付けた場合、サインインユーザーやロードバランサーを置き換えたり削除したりする更新は、適用せずに停止します。
単一 EC2 ホストの更新は [手順が異なります](#4-ホストの更新)。

**実行中のジョブを先に終えるか停止してください。** 更新でアプリが再起動することがあります。ECS Fargate では、コマンドが
実行中の Full Load を確認して進み具合を表示し、`--yes` を付けた場合は Full Load を終わらせずに停止します。
`destroy` も同じです。v0.1.623 以前のアプリは、どのジョブが自分のものかを記録しません。その場合は、`--yes` を
付けても警告だけを表示して続行します。

設定を変えるときは、`deploy --set ContainerCpu=4096 --set ContainerMemory=8192` のように変えるものだけを指定します。
自前のイメージで動いているスタックは、`--set ContainerImageUri=<イメージ URI>` で別のイメージ（例:
[新しいバージョンのコピー](#公開イメージを自分の-ecr-リポジトリにコピーする)）を指定するまで、そのイメージを使い続けます。

このガイドの以前のバージョンで作成したアプリスタックの名前は `mysql-dsql-migrator`(シングル EC2
ホストでは `mysql-dsql-migrator-ec2`)のままです: CloudFormation はスタック名を変更できません。
更新と解体のコマンドでは、ご自身のスタック名を使ってください。

コントロールプレーンは 1 つのタスクなので、短い中断は正常です。データ、Aurora DSQL クラスター、CDC インフラは
そのままで、同じブラウザで開き直すと元のステップに戻ります。データベースの認証情報だけは Connect で入力し直して
ください。以前のバージョンに戻す前に、[更新後に残るものとロールバック](REFERENCE.ja.md#手動での更新残るものロールバック)を確認してください。

**v0.1.617 以前のバージョンでデプロイした CDC インフラ**は、更新中もストリーミングを続け、更新後も停止、再開、削除が
できます。ただし、次の場合は、CDC インフラを削除してデプロイし直すよう Start CDC が案内します。

- **一度も開始していない場合。** PostgreSQL ソースの CDC インフラと、単一 EC2 ホストからデプロイした CDC インフラが
  該当します。
- **新しい開始位置が、記録された位置より後の場合。** MySQL ソース用に単一 EC2 ホストからデプロイした CDC インフラが
  該当します。
- **今回の Start に必要な設定がそのインフラにない場合。** たとえば、v0.1.604 より前にデプロイした CDC インフラには
  **Require TLS** の設定がありません。

MySQL ソースの場合、単一 EC2 ホストからデプロイしたものを除き、削除に 15–25 分かかります。AWS が先に Lambda 関数の
ネットワークインターフェイスを削除するためです。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### AI アシストを有効にする (オプション)

```bash
uv run dsql-migration-toolkit deploy --ai
```

AI アシストは、ご自身の AWS 認証情報を使って Amazon Bedrock だけで動作します。AWS Marketplace の権限を持つ人が
モデルの契約をアカウントごとに 1 回承諾したら、アプリで AI を有効にし、**Verify AI access** を実行します。モデルの
一覧と承諾の手順は[リファレンス](REFERENCE.ja.md#ai-アシスト変換の有効化-オプション)にあります。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### Teardown

残って課金され続けるものがないように、次の順序で削除します。

1. **CDC インフラ** (デプロイした場合)。最もコストがかかります。アプリが動いている間に、**Start over (サイドバーの一番下) →
   Delete all CDC infrastructure** で削除します
   (2–5 分)。アプリがすでにない場合は、
   [手動で削除してください](REFERENCE.ja.md#アプリなしで-cdc-インフラを削除する)。

   対象は、接続している Aurora DSQL クラスターに書き込む CDC スタックだけです。先にターゲットの接続をテストして
   ください。別のクラスターの CDC には、専用の **Also delete** があります。

   **PostgreSQL ソースで Full load + CDC を実行した場合:** CDC インフラをデプロイしていなくても、アプリが
   動いている間に **Start over** を選択してください。Full Load がソースにレプリケーションスロットを作成しており、
   このスロットはソースに WAL を保持し続けます。ダイアログで、スロットと publication を削除できます。
2. **アプリのスタック:**

   ```bash
   uv run dsql-migration-toolkit destroy
   ```

   削除するものと残すものを表示し、スタック名の入力を求めます。このツールの CDC インフラがリージョンに残っている
   間は拒否します。
3. **どのスタックにも属さないもの:** ツールの S3 バケット、自己署名のテスト証明書、自分で作成した Route 53
   レコード。コマンドは[リファレンス](REFERENCE.ja.md#すべてを手動で削除する)にあります。Aurora DSQL クラスターとそのデータ、ソースデータベースは
   そのまま残ります。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### トラブルシューティング

| 症状 | 考えられる原因 / 対処 |
| --- | --- |
| ノート PC からロードバランサーの URL を開くとタイムアウトする | ロードバランサーはプライベートです。接続元が VPC に到達でき、許可した範囲に入っている必要があります。VPN 経由なら `deploy --allow-cidr <VPN の範囲>` をもう一度実行してください。VPN がない場合は、`deploy --access session-manager` で Session Manager に切り替え、`open` を実行してください。 |
| `open` がアクセス拒否のエラーになる | ご自身の IAM アイデンティティに、[アプリを開くための権限](#アプリを開ける人)が必要です。 |
| インターネットへ出られない VPC で、Connect が Aurora DSQL に到達できない | クラスターの VPC エンドポイントが必要です。プライベート DNS を有効にし、エンドポイントのセキュリティグループでポート 5432 の接続を許可してください。この場合、クラスターは別のホスト名 `<cluster id>.dsql-<suffix>.<region>.on.aws` を使います。`deploy` がエンドポイントを見つけると、この名前を自動で設定します。エンドポイントを後から作成した場合は、`deploy --config deploy.toml` を実行してください。 |
| Connect がソース DB に到達できない | ソースのセキュリティグループが、アプリのサブネットからの接続を許可していません。[ルールを追加](#ソースでアプリからの接続を許可する) してください。次に、`SourceDbPort` と `SourceDbSecurityGroupId`（または `SourceDbCidr`）が正しいデータベースを指しているか確認してください。 |
| サービスが `runningCount=1` に達しない | 多くの場合、タスクがイメージを取得できていません。タスクが停止すると `deploy` がすぐに理由を表示し、後からは `status` で確認できます。起動に 2 回失敗すると ECS は試行をやめます。初回のデプロイは失敗し、更新は前のバージョンに戻ります。すぐに止めるには、[デプロイが失敗したとき、または中断したとき](#デプロイが失敗したときまたは中断したとき)を参照してください。古いスタックを手動で更新し、イメージだけを変えると、ECS は何時間も試行を続けます。[テンプレートも更新](REFERENCE.ja.md#手動での更新残るものロールバック)してください。 |
| タスクがイメージの取得で停止 / egress なし（プライベートサブネット、NAT なし） | デフォルトのイメージは ECR Public にあり、VPC エンドポイント経由では取得できません。NAT ゲートウェイを追加するか、`--subnets` でパブリックサブネットを指定してください。VPC エンドポイントしか使えない場合は、[イメージを自分の ECR リポジトリにコピー](#公開イメージを自分の-ecr-リポジトリにコピーする)し、そのセクションにあるエンドポイントがそろっているか確認してください。 |
| ターゲットグループが unhealthy / 502 | アプリが `0.0.0.0:AppPort` でリッスンしていない、またはヘルスチェックパス `/` が失敗している — コンテナログを確認。 |
| ALB からの 504 / タイムアウト | タスク SG が ALB SG からのインバウンドを許可していない、またはタスクが egress のないサブネットにある。 |
| Cognito リダイレクトループ / 401 | `AppDomainName` は証明書および Cognito コールバック `https://AppDomainName/oauth2/idpresponse` と一致する必要がある。ユーザーが未作成/未確認。 |
| DSQL 認証エラー | `DsqlClusterArn` のスコープ、リージョン（`DSQL_MIGRATOR_AWS_REGION`）、タスクロールの `dsql:DbConnect`。 |
| AI オン時の Bedrock エラー | `BedrockModelArns` のスコープ、アカウントでのモデル有効化（契約の承諾、[リファレンス](REFERENCE.ja.md#ai-アシスト変換の有効化-オプション)）、Bedrock エンドポイントへの egress。 |
| AI の応答が *the configured model is not enabled for this AWS account yet* で拒否される（最初は Verify AI access が合格していた場合がある） | モデルの 1 回限りの AWS Marketplace の契約が承諾されていません。バックグラウンドのサブスクリプションを試行している間は最初の呼び出しが成功しましたが、タスクロールが（設計上）サブスクライブできないため失敗しました。AWS Marketplace の権限を持つ人が契約を承諾し（Bedrock コンソール、または `list-foundation-model-agreement-offers` + `create-foundation-model-agreement`、[リファレンス](REFERENCE.ja.md#ai-アシスト変換の有効化-オプション)）、約 2 分待ってから Verify AI access を再実行してください。タスクロールの変更は不要です。 |
| 失敗の診断にさらに詳細が必要 | **Settings → Activity log**（サイドバーのフッターの歯車）でログレベルを `DEBUG` に設定して、アクティビティログの失敗イベントに Python スタックトレースを追加。「Mirror to CloudWatch Logs」をトグルして耐久性のあるコピーを取得。再デプロイ不要。 |

---

<br>

## 単一 EC2 ホストで実行 (ソースから)

**コンテナ/ECR を使えないアカウント**向けです。同じコントロールプレーンアプリが、
VPC 内の **EC2 ホスト 1 台でソースのまま**、**systemd サービス**として動作します — イメージビルドも
ECR も ALB もありません。UI には **SSM ポートフォワード**で接続します（ホストには
インバウンドルールがありません）。状態（Full Load ジョブ / セッション）は**保持型 EBS ボリューム**
にあり、再起動後も保持され、**S3 バケットは不要です。**

テンプレート: **`deploy/cloudformation-ec2.yaml`**。

<details>
<summary><b>アーキテクチャ図</b> — 単一 EC2 ホスト</summary>

<div align="center">
  <a href="../docs/images/architecture-aws-ec2.png"><img src="../docs/images/architecture-aws-ec2.png" alt="単一 EC2 ホストのアーキテクチャ — 移行ツールが VPC 内の EC2 ホスト 1 台でソースのまま動作し、SSM ポートフォワードで接続（ALB なし）、Aurora DSQL への Full Load を行い、Debezium ソース + カスタム DSQL シンクコネクタが MSK Connect で S3 からプラグインをロード" width="820"></a>
</div>

</details>

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### いつ使うか

- ✅ アカウント/ポリシーが**コンテナ実行や ECR からの pull を禁止**している場合。
- ✅ それでも Fargate と同じ **VPC 内のプライベートなデータ経路**（ソース → ホスト → DSQL）が欲しく、
  データをノート PC 経由にしたくない場合。
- ❌ それ以外は **[ECS Fargate](#ecs-fargate-にデプロイ)** が適しています — 開き方は同じで、
  パッチすべきホストがありません。

> [!WARNING]
> **単一ホスト = 単一障害点（SPOF）。** ALB も Auto Scaling も 2 つ目のタスクもありません。状態は
> インスタンスの再起動 / 置き換え後も保持型 EBS ボリュームで残りますが、コントロールプレーン自体は
> 1 台です — 能動的に進める移行には適していますが、長期常設の HA サービス用ではありません。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 1. 前提条件

- **このリポジトリ、[`uv`](https://docs.astral.sh/uv/)、Session Manager プラグイン** — ご自身の
  マシンに必要です。UI はこのプラグインで開きます
  （[インストール手順](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html)）。
- **AWS 認証情報** — 管理者ロールがあれば十分です。権限を絞ったロールの場合は、CloudFormation でスタックの
  リソース（IAM ロール、EC2 インスタンス、EBS ボリューム、セキュリティグループ、Secrets Manager シークレット）を
  作成し、ツールの S3 バケットを作成し、RDS、VPC、Aurora DSQL のリソースを読み取れる権限が必要です。UI を開くには、
  `ssm:StartSession`（対象はインスタンスと `AWS-StartPortForwardingSession` ドキュメント）、
  `ssmmessages:OpenDataChannel`（対象は自分のセッション）、`ec2:DescribeInstances`、
  `cloudformation:DescribeStacks`、`cloudformation:DescribeStackResources` も必要です。
- **ソースと同じリージョンの Aurora DSQL クラスター** — 作成方法へのリンクは、
  [ECS Fargate の前提条件](#1-前提条件) にあります。
- **インターネットへ出られるサブネット** — ソースと同じ VPC に必要です。
  ホストは**初回起動時に `uv`、CPython、Python ホイールの取得とリポジトリのクローンをすべて公開
  インターネット**（astral.sh · PyPI · GitHub）から行うため、VPC エンドポイントだけでは不十分です。NAT
  ゲートウェイのあるプライベートサブネットが最適です。
- **ホストがアプリソースを取得する方法。** デフォルト（`SourceMode=git`）は公開リポジトリを
  HTTPS でクローンします — 認証情報は不要。ホストのネットワークがリポジトリに到達できない
  場合は、チェックアウトの tarball をこのアカウントが所有するバケットにアップロードして
  `SourceMode=s3`（`SourceS3Uri`）を使用してください: ホストはこのアカウントが所有するバケットから
  のみダウンロードするため（`aws s3api get-object --expected-bucket-owner`）、別のアカウントにある
  その名前のバケットは拒否されます。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 2. デプロイ

このリポジトリの v0.1.623 以降のチェックアウトで実行してください。

```bash
git clone --filter=blob:none https://github.com/awslabs/dsql-migration-toolkit.git
cd dsql-migration-toolkit
uv run dsql-migration-toolkit deploy --target ec2 --dsql "<クラスター ARN>" --source "<RDS 識別子>"
```

動作は [ECS Fargate のデプロイ](#2-app-stack-のデプロイ) と同じです。リージョン、VPC、セキュリティグループ、
ポートを見つけ、値と変更内容を表示し、何かを作成する前に確認を求めます。違いは次のとおりです。

- サブネットは 1 つだけ選びます。外部へ出られるプライベートサブネットを使い、なければパブリックサブネットを使います。
  パブリックサブネットでは、ホストにパブリック IP を付けます。インターネットへ出る唯一の経路で、AWS が時間単位で課金します。
  セキュリティグループにインバウンドルールがないため、外部からホストには接続できません。別のサブネットは `--subnets` で
  指定します。
- ホストは、チェックアウトが属するリリースをインストールします。別のものは
  `--set SourceRepoRef=<ブランチかタグ>` で指定します。
- ロードバランサーがないため、証明書、`--public`、`--allow-cidr` もありません。
- デフォルトのスタック名は `dsql-migration-toolkit-ec2` です。このデプロイの `deploy.toml` があるフォルダ以外では、
  `status` と `destroy` に `--stack-name` でこの名前を指定してください。[デプロイが失敗したときや中断したとき](#デプロイが失敗したときまたは中断したとき) も同じです。
- 自分で用意した tarball を実行するには `--set SourceMode=s3 --set SourceS3Uri=s3://<bucket>/<key>` を
  使います。

ホストがアプリをインストールするまで（通常は数分）待ってから、
[UI を開く](#3-ui-に接続する-ssm-ポートフォワード) ためのコマンドを表示して終わります。Ctrl-C で止まるのは
待機だけです。ホストは 443 経由で Python 3.12 と wheel をインストールしてから、
サービスを開始します。ログはホストの `/var/log/dsql-migrator-userdata.log` にあります
（root だけが読めるので `sudo` で見てください）。

**続けて、[ソースでホストのサブネットからの接続を許可](#ソースでアプリからの接続を許可する) してください。** 手順は
ECS Fargate と同じです。

`--set` に使うパラメータと、Console や AWS CLI からのデプロイは[リファレンス](REFERENCE.ja.md#パラメータと手動デプロイ)にあります。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 3. UI に接続する (SSM ポートフォワード)

```bash
uv run dsql-migration-toolkit open --stack-name dsql-migration-toolkit-ec2
```

動作は [ECS Fargate の場合](#アプリを開く)と同じです。このデプロイの `deploy.toml` があるフォルダでは、`--stack-name` を
省けます。このリポジトリがないマシンなどで、代わりに AWS CLI でポートを転送するには、スタック出力の `HostInstanceId` を
使います。出力の `SsmPortForwardCommand` は、次のコマンドをそのまま実行できる形にしたものです:

```bash
INSTANCE_ID=$(aws cloudformation describe-stacks --stack-name dsql-migration-toolkit-ec2 \
  --region "$AWS_REGION" --query "Stacks[0].Outputs[?OutputKey=='HostInstanceId'].OutputValue" --output text)

aws ssm start-session --target "$INSTANCE_ID" \
  --document-name AWS-StartPortForwardingSession \
  --parameters '{"portNumber":["8080"],"localPortNumber":["8080"]}' \
  --region "$AWS_REGION"
```

`http://localhost:8080` を開くとツールの UI が表示されます（同じガイド付きワークフロー）。ページが
開かない場合は、`status --stack-name dsql-migration-toolkit-ec2` でアプリの準備ができたかどうかを確認できます。ローカルで実行中のツールなどが
マシンの 8080 番ポートを使っている場合は、`localPortNumber` を変えて、そのポートを開きます。SSM Run
Command で `systemctl is-active dsql-migrator.service` と `journalctl -u dsql-migrator` を使って
サービスの状態を確認してください。

アプリを使っている間は、コマンドを実行したままにします。アカウントの自動パッチ適用でホストが再起動しても、アプリは
ホストと一緒に起動します。`open` は自動で再接続します。AWS CLI のコマンドは、ご自身でもう一度実行してください。ツールは
**Connect** 画面から始まります。
[必要な情報を用意](#最初に表示される画面) してから、マニュアルの
[ソースとターゲットへの接続](../docs/manual/ja/01-setup.md#15-ソースとターゲットへの接続) に進んでください。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 4. ホストの更新

変えるものだけを指定して、`deploy` をもう一度実行します。ほかの値はそのままです。

```bash
uv run dsql-migration-toolkit deploy --target ec2 --set InstanceType=t3.xlarge
```

- **アプリを新しいバージョンにはしません。** ホストは最初の起動時にだけアプリをインストールします。新しい
  バージョンにするには、別の `--stack-name` で新しいスタックをデプロイし (このホストに保存されたセッションは
  引き継がれません)、このスタックを `destroy` で削除します。
- **新しいテンプレートの権限は反映されます。** CDC や AI 機能の権限などです。
- **v0.1.617 以前のバージョンをインストールしたホストで CDC を使う場合は、更新しないでください。** そのバージョンは、
  新しいテンプレートでは CDC を開始できません。代わりに新しいスタックをデプロイしてください。
- **ホストを置き換えることになる更新は、適用前に停止します。** AWS が新しい Amazon Linux イメージを公開した後の
  更新がこれに当たります。新しいホストが状態ボリュームを接続できないためです。
- **一部の設定はホスト側でも変更が必要です。** [更新で変わるもの](REFERENCE.ja.md#更新がホストで変えるもの)を参照してください。
- **実行中のジョブを先に終えるか停止してください。** 更新でホストが再起動することがあります。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 5. Teardown

CDC インフラをデプロイした場合は、**ホストが動いている間に**先に削除します: **Start over (サイドバーの一番下) → Delete all
CDC infrastructure**。対象は、接続している Aurora DSQL クラスターに書き込む CDC スタックだけです。先にターゲットの
接続をテストしてください。別のクラスターの CDC には、専用の **Also delete** があります。

**PostgreSQL ソースで Full load + CDC を実行した場合:** CDC インフラをデプロイしていなくても、ホストが動いている
間に **Start over** を選択してください。Full Load がソースにレプリケーションスロットを作成しており、このスロットは
ソースに WAL を保持し続けます。ダイアログで、スロットと publication を削除できます。

その後、スタックを削除します:

```bash
uv run dsql-migration-toolkit destroy --stack-name dsql-migration-toolkit-ec2
```

削除するものと残すものを表示し、スタック名の入力を求めます。

> [!WARNING]
> **状態ボリュームは残り、削除するまで課金されます。** `destroy` がボリュームの ID を表示します。CDC をデプロイした
> 場合は、ツールの S3 バケットも残ります。コマンドは[リファレンス](REFERENCE.ja.md#手動での削除)にあります。

---

<br>

## さらに詳しく

| 内容 | 参照先 |
| --- | --- |
| Console や AWS CLI からのデプロイ | [手動でデプロイする (Console または AWS CLI)](REFERENCE.ja.md#手動でデプロイする-console-または-aws-cli) |
| すべてのパラメータ | [パラメータリファレンス](REFERENCE.ja.md#パラメータリファレンス) |
| 実際の Full Load のための CPU とメモリ | [タスクのサイジング — `ContainerCpu` / `ContainerMemory`](REFERENCE.ja.md#タスクのサイジング--containercpu--containermemory) |
| カスタムドメインと Cognito ユーザー | [DNS を ALB に向ける — オプション (カスタムドメインのみ)](REFERENCE.ja.md#dns-を-alb-に向ける--オプション-カスタムドメインのみ) |
| ログと診断 | [検証](REFERENCE.ja.md#検証) |
| 手動での更新、ロールバック | [手動での更新、残るもの、ロールバック](REFERENCE.ja.md#手動での更新残るものロールバック) |
| AWS サービスとアーキテクチャ図 | [使用する AWS サービス](REFERENCE.ja.md#使用する-aws-サービス) |
| 環境変数 | [環境変数](REFERENCE.ja.md#環境変数) |
| セキュリティに関する注記 | [セキュリティに関する注記](REFERENCE.ja.md#セキュリティに関する注記) |
| 自前のイメージのビルド | [付録 — 自前のイメージをビルドする (ECS Fargate 専用)](REFERENCE.ja.md#付録--自前のイメージをビルドする-ecs-fargate-専用) |
