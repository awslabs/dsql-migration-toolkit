# デプロイガイド — MySQL / PostgreSQL → Aurora DSQL Migration Toolkit (app-stack)

_言語: [English](DEPLOYMENT.md) | [한국어](DEPLOYMENT.ko.md) | **日本語**_

本ツールは**お客様自身の AWS アカウント内（シングルテナント）に**デプロイします — どこでも
同じツール・同じ UI で、**どこで実行するか**だけが異なります。オプションのストリーミング
**CDC パイプライン**（MSK + Debezium + シンク）は別の `cdc-stack` であり、本書では扱いません。

---

## 実行場所を選ぶ

1 つを選んでください — 各モードには以下に専用セクションがあります。

- **[ローカルで実行](#ローカルで実行)** — `uv run …`、**インフラ不要。** ご自身のマシンがエンジンに
  なるため、ソース（MySQL または PostgreSQL）と DSQL の**両方**に到達できる必要があります。評価・小規模な移行に最適。
  **👉 まずこちらを試してください。**
- **[ECS Fargate にデプロイ](#ecs-fargate-にデプロイ)** — **実運用・大規模な移行に推奨。** ご自身の
  VPC 内の単一タスク **ECS Fargate** サービスが **HTTPS ALB** の背後で動作し、イメージは **ECR**
  から取得するため、データ経路は AWS 内にとどまります（ノート PC を経由しません）。ALB は既定で
  **`internal`** で、**Cognito**（OIDC）ログインは公開時のみ使う opt-in の追加機能です。
- **[単一 EC2 ホストで実行](#単一-ec2-ホストで実行-ソースからlambda-free)** — アプリを
  **ソースから**（`git` + `uv` + **systemd** サービス）実行し、**SSM ポートフォワード**で接続します
  （ALB もパブリック IP もなし）。状態は保持型 EBS ボリューム、CDC は**インプロセスで**シード
  （オフセットシーダー Lambda なし）。アカウントが**コンテナ/ECR** や **AWS Lambda** を使えない場合。

---

<br>

## 概算コスト

**us-east-1**（2025）基準の**桁レベル**の概算であり — **見積もりではありません**。実際のコストは
リージョン・使用量で変動するため、[AWS Pricing Calculator](https://calculator.aws/) でアカウント基準
に算定してください。性質の異なる 2 つの部分:

**1. コントロールプレーンのアプリ**（デプロイ中は常時稼働）— 少額:

| リソース | 概算コスト | 備考 |
|---|---|---|
| ECS Fargate タスク | ~$0.02–0.15/hr | 評価用 0.5 vCPU/1 GB → 大規模 Full Load 時 4 vCPU/8 GB; 選んだ CPU/メモリに比例 |
| Application Load Balancer | ~$0.0225/hr + LCU | Fargate モードのみ（EC2/SSM モードにはなし） |
| S3（ジョブ/セッション状態・プラグインバケット）+ CloudWatch Logs | セント単位 | ごく僅か |
| Cognito（任意） | 管理者数名は無料枠内 | OIDC ログイン有効時のみ |

Aurora **DSQL**（ターゲット）とリージョン間**データ転送**は**使用量ベース**（書き込み・ストレージ・
egress）で事前算定不可 — 計算機を参照。

**2. 任意の CDC パイプライン**（CDC 移行の実行中のみ）— **ここが支配的**:

| リソース | 概算コスト |
|---|---|
| **Amazon MSK Serverless**（1 クラスタ） | ~$0.75/hr 基本 **+ パーティション時間/ストレージ** |
| **MSK Connect**（ソース + シンク） | ~6 MCU × $0.11 ≈ $0.66/hr |
| NAT ゲートウェイ（スタックが自前で作る場合のみ） | ~$0.045/hr + GB あたりデータ処理 |

→ **≈ デプロイ中は 1 時間あたり $1.4–$2.0**（アプリが CDC デプロイダイアログで
`estimate_cdc_hourly_cost` により表示する範囲と同じ）。CDC パイプラインは**カットオーバーの期間だけ**
プロビジョニングされ、**削除するまで課金が続く**ため — **移行完了後すぐに「CDC インフラの削除」を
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
> **再起動をまたいでセッション（と編集内容）を維持する。** ブラウザセッション ID（保存された
> ワークベンチが格納されるキー）が固定されるよう、`DSQL_MIGRATOR_STORAGE_SECRET` を固定の
> ランダム文字列に設定して起動してください:
>
> ```bash
> DSQL_MIGRATOR_STORAGE_SECRET=$(python -c "import secrets; print(secrets.token_urlsafe(32))") \
>   uv run dsql-migration-toolkit ui
> ```
>
> - **設定しないと** — 再起動のたびに新しいセッション ID が発行され、ワークフローの進捗**および
>   Schema Conversion の編集内容**（カスタマイズしたターゲット DDL、例: `TINYINT(1)`→`smallint`）が
>   復元されず、Full Load を再実行するとデフォルトの変換でテーブルが再作成されます。
> - **設定すると** — セッションは中断したところから再開され、再実行では適用済みのスキーマが
>   再利用されます。
>
> この値はシークレットとして扱い、バージョン管理に含めないでください。アプリはリポジトリのルートにある
> git 管理外の `.env` ファイルからもこの値を読み取ります。

---

<br>

## ECS Fargate にデプロイ

> [!TIP]
> **実運用・大規模な移行に推奨。** データ経路全体がノート PC ではなく AWS 内にとどまります
> （ソース → Fargate → DSQL）。

イメージのビルド不要で 3 つの方法でデプロイできます — イメージは **ECR Public** にあり、
CloudFormation が取得します。同じ `deploy/cloudformation.yaml` を次のいずれかで:

- **AI コーディングエージェント（最も簡単）。** エージェント（Claude Code / Kiro / Cursor）がパラメータを発見し、代わりにデプロイします。
- **AWS Console — 推奨。** テンプレートをアップロードすると、ガイド付きフォームが値を集めます。
- **AWS CLI。** `aws cloudformation deploy` 1 回でパラメータを渡します。

いずれも [app-stack のデプロイ](#2-app-stack-のデプロイ) に詳細があります — 必要な値はまず
[前提条件](#1-前提条件) で集めてください。

**UI への到達。** ALB はデフォルトで internal なので、`https://<LoadBalancerDns>/` には
VPC 内から — VPN、Direct Connect、または SSM ポートフォワードで — アクセスします。設計上、
公開エンドポイントはありません — Well-Architected SEC05-BP02。公開するには、
[app-stack のデプロイ](#2-app-stack-のデプロイ) のオーバーライドの注記を参照してください。

<details>
<summary><b>アーキテクチャ図</b> — 全体トポロジ（app-stack + オプションの CDC on MSK Connect）</summary>

<div align="center">
  <a href="../docs/images/architecture-aws.png"><img src="../docs/images/architecture-aws.png" alt="AWS アーキテクチャ全体 — オペレーターが HTTPS ALB（オプションで Cognito）経由で ECS Fargate コントロールプレーンアプリに接続し、アプリが Aurora DSQL への Full Load を行い、オプションの CDC パイプラインでは cdc-stack をデプロイして Debezium ソース + カスタム DSQL シンクコネクタが MSK Connect で（S3 からプラグインをロード）実行され、Amazon MSK を経由して Aurora DSQL へストリーミングし、gapless ハンドオフのための VPC 内 offset-seeder Lambda を備える" width="900"></a>
</div>

</details>

### 使用する AWS サービス

<details>
<summary><b>スタック別の全サービス</b>（app-stack は常時、cdc-stack は任意）</summary>

移行の**ソース**（RDS / Aurora MySQL または PostgreSQL）は顧客所有であり、両スタックの外部です。Debezium は
MSK Connect *上で*動作するオープンソースソフトウェアです。

**コントロールプレーンと共有（app-stack）**

| サービス | 役割 |
| --- | --- |
| Amazon ECS (Fargate) | 単一タスクのコントロールプレーンアプリ（NiceGUI + エンジン）を実行。 |
| Amazon ECR | アプリのコンテナイメージを保管（既定では ECR Public イメージ）。 |
| Elastic Load Balancing (ALB) | アプリへ転送する HTTPS のエントリポイント（既定は `internal`）。 |
| Amazon Route 53 | カスタムドメイン時のみ — ALB への alias レコードを自分で作成（スタックは作成しない）。 |
| Amazon Cognito | ALB での OIDC 認証ゲート（パブリックインターネット公開時に必須）。 |
| AWS Certificate Manager | ALB HTTPS リスナー用の TLS 証明書。 |
| Amazon VPC | プライベートサブネット、セキュリティグループ、NAT / VPC エンドポイント。 |
| AWS IAM | 最小権限のロールと DSQL の IAM トークン認証。 |
| AWS Secrets Manager | UI セッションクッキー署名シークレット（自動作成）。既存のソース認証情報シークレットの再利用は任意。 |
| Amazon Aurora DSQL | 移行のターゲット（PostgreSQL 互換、IAM 認証、OCC）。 |
| Amazon S3 | コネクタプラグインのアーティファクト、CodeBuild のソース。 |
| Amazon CloudWatch (Logs) | アプリとコネクタのログ。CDC のラグ / メトリクス。 |
| Amazon Bedrock | 任意の AI アシスト（コントロールプレーンのみ）。 |
| AWS CloudFormation | 両スタックの Infrastructure-as-Code。 |

> **注記** — 通常のデプロイは ECR Public イメージをそのまま使うため、ビルドは不要です。**AWS CodeBuild**
> はランタイムコンポーネントではなく、ローカルに Docker がない制限されたネットワークで自前
> イメージをビルドする場合にのみ一度だけ使うオプションのビルドツール（`deploy/codebuild.yaml`）です。

> **重要** — **EC2（ソースから）デプロイ**は ECS / ECR / ALB / Cognito の代わりに **Amazon EC2 + 保持型 EBS
> ボリューム + AWS Systems Manager**（Session Manager）を使い、**アプリの状態を S3 ではなくその EBS
> ボリュームに**保持します。このモードでは CDC が Kafka をインプロセスでシードするため、下記の
> **AWS Lambda** オフセットシーダーは作成されません。（CDC はコネクタアーティファクトのために上記の
> S3 プラグインバケットを引き続き自動プロビジョニングします。）[単一 EC2 ホストで実行 (ソースから、Lambda-free)](#単一-ec2-ホストで実行-ソースからlambda-free)を参照。

**任意の CDC データプレーン（cdc-stack）**

| サービス | 役割 |
| --- | --- |
| Amazon MSK (Serverless) | Kafka のバックボーン。PK でパーティション分割されたテーブルごとのトピックと、DLQ トピック。 |
| Amazon MSK Connect | Debezium ソースとカスタム DSQL シンクコネクタをホストするマネージド Kafka Connect（JSON コンバータ、`schemas.enable=true` — スキーマレジストリ不要）。 |
| AWS Lambda | VPC 内のオフセットシーダー（CFN カスタムリソース）— ギャップのない引き継ぎのため Debezium ウォーターマークを自動投入。**MySQL のみ** — PostgreSQL のスタックはレプリケーションスロットから再開するため、シーダーを作成しません。 |
| Amazon VPC | CDC は指定した VPC（通常はソースの VPC）で動作し、ソースにプライベートに到達 — 必要に応じてスタックがその中に専用サブネット + NAT を作成。 |

</details>

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 1. 前提条件

何を集めるか。その後すぐ [app-stack のデプロイ](#2-app-stack-のデプロイ) へ進んでください。
詳細な説明は下記の折りたたみと [パラメータリファレンス](#パラメータリファレンス) にあります。

| 何 | パラメータ | 補足 |
| --- | --- | --- |
| アクセス | — | AWS Console（推奨）または AWS CLI v2 — IAM ロール、ECS、ALB、セキュリティグループ、CloudWatch Logs を作成できること。イメージのビルドは不要 — ECR Public から取得します。 |
| VPC | `VpcId` | ソース DB の VPC が理想的、**DSQL と同一リージョン**。以下のサブネットはここから選びます。 |
| ALB サブネット 2 つ + タスクサブネット 2 つ | `AlbSubnetIds` / `ServiceSubnetIds` | 異なる AZ。タスクサブネットは**443 の egress**が必要。 |
| ACM 証明書 | `CertificateArn` | 同一リージョン。ドメインがない場合は `AWS_REGION=<region> deploy/create_test_cert.sh` で自己署名のテスト証明書を作成してください。 |
| DSQL クラスター ARN | `DsqlClusterArn` | 移行のターゲット。 |
| ソース DB への到達性 | `SourceDbSecurityGroupId`（推奨）または `SourceDbCidr` | いずれか一方。 |

ソース DB の認証情報はデプロイ**後**に UI で入力します（再利用する場合を除き AWS シークレットは
不要）。それ以外のパラメータはすべて妥当なデフォルトのままです。

<details>
<summary><b>パラメータの詳細</b> — VPC / サブネット / 証明書のガイダンスと、すべてのオプション値</summary>

#### アクセス

- **AWS Console** へのアクセス（推奨経路）、**または**対象アカウントに認証済みの
  AWS CLI v2（`aws sts get-caller-identity`）。
- スタックのリソースを作成する権限: IAM ロール、ECS、ELB (ALB)、EC2 セキュリティ
  グループ、CloudWatch Logs、Cognito（オプション — 公開 ALB の場合のみ）。
- イメージのビルドは不要です — イメージは ECR Public から取得されます。（自前ビルドは
  制限されたネットワーク向けのみ。付録を参照。）

#### フォームを入力する前に知っておくこと

> [!IMPORTANT]
> **VPC から始めてください。** ソースの RDS/Aurora（MySQL または PostgreSQL）がすでに存在する VPC を使用してください
> — DSQL と同一リージョン — ここで選ぶサブネット/証明書は AWS 自体が要求するものです（ALB と
> Fargate タスクは必ずサブネットに配置する必要があり、HTTPS リスナーには証明書が必要です）。
> **この VPC はこのアカウントが所有している必要があります** — RAM 共有（クロスアカウント）の
> VPC はサポートされません。CDC デプロイロールの EC2 権限はデプロイ先アカウントにスコープ
> 限定されているため、コネクタの ENI 作成が `AccessDenied` で失敗します。

#### オプションの値 (それ以外の場合は妥当なデフォルト)

| オプション | パラメータ | 必要になる場合 |
| --- | --- | --- |
| **ソースシークレット ARN** | `SourceSecretArn` | 既存の Secrets Manager シークレットをソース認証情報として**再利用する場合のみ**。空のままにすると UI でユーザー名/パスワードを使用します（一般的なケース）。 |
| **ソース DB への到達性** | `SourceDbSecurityGroupId`（推奨） / `SourceDbCidr` | タスクが `SourceDbPort` でソース DB への egress を得られるよう、**少なくとも一方を指定**してください。`SourceDbSecurityGroupId` は egress をソース DB の SG に絞り込みます。SG id がない場合は `SourceDbCidr` を使用します。両方とも空だとデプロイは拒否されます（タスクにソースへの経路がなくなるため）。 |
| **カスタムドメイン** | `AppDomainName` | ご自身の Route 53 ドメインで ALB をフロントする場合のみ。 |
| **公開アクセス / Cognito** | `AlbScheme`, `AllowedIngressCidr`, `EnableCognitoAuth`, `CognitoDomainPrefix` | UI を公開する場合のみ。デフォルトは `internal`（ログインなし）のままです。 |
| **AI アシスト** | `EnableAiAssist`, `BedrockModelId`, `BedrockRegion` | Amazon Bedrock 支援の変換を有効化する場合のみ（モデルを選択。`BedrockModelArns` で絞らない限り IAM はすべての Anthropic モデルを許可）。 |
| **カスタムイメージ / サイジング** | `ContainerImageUri`, `ContainerCpu`, `ContainerMemory` | プライベート ECR イメージ、またはデフォルト以外のタスクサイズの場合のみ。 |

</details>

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 2. app-stack のデプロイ

`deploy/cloudformation.yaml` をデプロイする 3 つの方法があります — いずれか 1 つを
選んでください。いずれも同じスタックを作成します。パラメータのリファレンスは
**パラメータリファレンス** セクションにあります。

| | オプション | 適したケース |
| --- | --- | --- |
| **A** | **AI コーディングエージェント** | 最も簡単・ミスが少ない — Claude Code / Kiro / Cursor を使う場合。 |
| **B** | **AWS Console** | ネイティブピッカー付きのガイド付きフォーム（推奨）。 |
| **C** | **AWS CLI** | スクリプト化/反復デプロイ。 |

#### オプション A — 最も簡単: AI コーディングエージェントにデプロイさせる

シェルアクセスを持つ AI コーディングエージェント — **Claude Code、Kiro、Cursor、
あるいは AWS CLI を実行できる任意のエージェント** — を使っている場合は、このデプロイ
全体をエージェントに任せられます。エージェントはこのガイドを読み、**ほとんどの
パラメータをご自身の AWS アカウントから発見し**（リージョン、VPC、サブネット、DSQL
クラスター ARN、ソース DB のセキュリティグループとポート）、本当に判断が必要な数点
だけをあなたに尋ね、その後 CloudFormation デプロイを実行して URL を出力します。これは
最もミスの少ない経路です: 手動デプロイで最もつまずきやすいサブネット/AZ の選択、
`--s3-bucket` によるテンプレートのステージング、スタック名の制限、`CAPABILITY_NAMED_IAM`
フラグを、エージェントが処理します — **MySQL でも PostgreSQL** でもソースを問わず同様に。

**必要なもの:** エージェントを向けたクローン済みのリポジトリと、ターゲットの Aurora
DSQL クラスターのアカウント・リージョンに対して**エージェントのシェルで使える AWS
認証情報**（`aws sts get-caller-identity` が成功すること）。

**このプロンプトをエージェントに貼り付けてください**（2 つの空欄を埋める）:

```text
deploy/DEPLOYMENT.md（「Deploy on ECS Fargate」）に従って、このリポジトリの ECS Fargate
app-stack（deploy/cloudformation.yaml）を私の AWS アカウントにデプロイしてください。

ターゲットの Aurora DSQL クラスター: <DSQL cluster ARN or endpoint>
ソースデータベース: <RDS/Aurora identifier — or "I'll enter it in the UI later">

手順:
1. deploy/DEPLOYMENT.md と deploy/cloudformation.yaml のパラメータを読む。
2. 可能な限り、尋ねずに（読み取り専用で）発見する: DSQL の ARN/エンドポイントから
   リージョンを導出する; ソース DB の VpcId を見つける; その VPC 内の異なる AZ にある
   2 つのサブネットを AlbSubnetIds と ServiceSubnetIds として選ぶ（ルートテーブルで
   パブリックかプライベートかを分類する）; ソース DB のセキュリティグループ id
   （SourceDbSecurityGroupId）とポート（SourceDbPort: MySQL は 3306、PostgreSQL は 5432）を
   見つける; DsqlClusterArn を確認する。
3. ACM 証明書がない場合は deploy/create_test_cert.sh を実行し、出力される ARN を使う
   （自己署名のテスト証明書; ブラウザは警告する — プライベート/internal ALB なら問題ない）。
4. 解決した全パラメータセットと、正確な `aws cloudformation deploy` コマンドを私に見せ、
   何かを作成する前に私の承認を待つ。本当に推測できないことだけを尋ねる — 主に: internal ALB
   （VPN/ピアリングで到達）か internet-facing + Cognito ログインか、そして AI assist
   （Amazon Bedrock）を有効にするかどうか。
5. 私の OK が出たらデプロイする — スタック名は小文字で 28 文字以内; テンプレートは
   --s3-bucket でステージングする（CloudFormation の 51,200 バイトのインライン上限を超えるため）。
   そのバケットは名前の末尾にランダムなサフィックスを付け、先に `aws s3api head-bucket
   --expected-bucket-owner` でこのアカウントの所有であることを確認する（違えば止まる）;
   --capabilities CAPABILITY_IAM CAPABILITY_NAMED_IAM を使う。CREATE_COMPLETE を待ってから、
   AppUrl 出力とその到達方法を表示する（ALB はデフォルトで internal）。

ガードレール: リージョンは 1 つだけ（DSQL クラスターのもの）; 作成する前に read/describe する;
既存のリソースを変更・削除しない; すべてを本番として扱う; 曖昧な点があるか、ステップが
失敗したら、止まって尋ねる。
```

エージェントは数点の本当の判断（internal か 公開/Cognito か、AI assist を有効にするか、
コストの承認）を提示し、それ以外はすべて埋めます。**承認する前に、エージェントが解決した
パラメータセットを確認してください** — エージェントがあなたの認証情報で実行する AWS の
操作は、あなたの責任です。後で解体するには、エージェントに *「`dsql-migration-toolkit`
スタックを削除して」* と伝えれば、[Teardown](#teardown) に従います。

> これは下の 2 つの手動経路と同じ `deploy/cloudformation.yaml` を使います — エージェントは
> パラメータを解決してデプロイを実行するだけです。手作業で行いたい場合（またはエージェントに
> AWS アクセスがない場合）は、代わりに Console または CLI 経路を使ってください。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

#### オプション B — 推奨: AWS Console (ガイド付きフォーム)

![CloudFormation — Create stack → Upload a template file](../docs/images/cfn-create-stack.png)

まず、**正しいリージョン**（コンソール右上 — Aurora DSQL クラスターと同一リージョン）
にいることを確認し、次に:

**1. Create stack ウィザードを開く。** CloudFormation コンソールへ移動:
<https://console.aws.amazon.com/cloudformation/home> → **Create stack** →
**With new resources (standard)**。（直接リンク、リージョンを置き換えてください:
`https://<region>.console.aws.amazon.com/cloudformation/home?region=<region>#/stacks/create`。）

**2. Prerequisite — Prepare template。** **Template is ready** を選択し、次に
**Specify template** の下で **Upload a template file** → **Choose file** →
このリポジトリの `deploy/cloudformation.yaml` を選択 → **Next**。

**3. Specify stack details。** **Stack name** を `dsql-migration-toolkit` に設定し、
続いてパラメータを入力します。フォームはネイティブのピッカーを備えているため、
id を入力する代わりに**ご自身のアカウントから選択**します。

**以下の必須フィールドを入力します**（それ以外はすべて動作するデフォルトがあります）:

| フィールド | 入力する値 |
| --- | --- |
| `VpcId` | ドロップダウン — ソース DB が存在する VPC。 |
| `AlbSubnetIds` | サブネットのマルチセレクト — **異なる AZ の 2 つのサブネット**（下のサブネットの注記を参照）。 |
| `ServiceSubnetIds` | サブネットのマルチセレクト — **異なる AZ の 2 つのプライベートサブネット**（プライベート/NAT サブネットがない場合は ALB サブネットを流用し `AssignPublicIp=ENABLED` を設定）。 |
| `CertificateArn` | HTTPS 用の ACM 証明書 ARN — **ドメインがない場合は、すぐ下のコマンドを参照。** |
| `DsqlClusterArn` | ターゲットの Aurora DSQL クラスター ARN。 |
| `SourceDbSecurityGroupId`（または `SourceDbCidr`） | いずれか一方 — タスクのソース DB への egress の範囲を指定します。セキュリティグループ id を優先し、ない場合のみ CIDR を使用してください。 |

> [!WARNING]
> サブネットのドロップダウンは、ご自身の VpcId のものだけでなく、**リージョン内の
> すべてのサブネット**を一覧表示します。別の VPC のものを選ぶとデプロイが失敗します —
> 下の **「どのサブネットを選ぶか」** の注記を使って正しいものを選んでください。

**オプション:** 既存のソースシークレットを再利用する場合を除き `SourceSecretArn` は空のまま
にします — デプロイ後に UI でソースのホスト/ユーザー名/パスワードを入力します。

> [!TIP]
> **ACM 証明書がまだありませんか。** 自己署名の**テスト**証明書を 1 行で生成し、
> 出力される ARN を `CertificateArn` に貼り付けます（ブラウザは警告します。テスト専用 —
> 本番では、ご自身のドメイン用の実際の ACM 証明書を取得してください）:

```bash
AWS_REGION=<region> deploy/create_test_cert.sh
#  → 出力:  CertificateArn=arn:aws:acm:<region>:<account>:certificate/xxxx
```

**デスクトップのブラウザから UI に到達しますか。** デフォルトは `internal` ALB
（VPC/VPN 内部からのみ到達可能）です。ご自身のマシンから開く方法は 2 つ —
A か B のいずれかを選んでください:

**A. 推奨 — Cognito でサインインする**（どこからでも、複数人でアクセス可能）:

| フィールド | 入力する値 |
| --- | --- |
| `AlbScheme` | `internet-facing` |
| `AlbSubnetIds` | **パブリック**サブネット（プライベートではない） |
| `EnableCognitoAuth` | `true` — さらに `CognitoDomainPrefix` と `CognitoAdminEmail`（下の注記を参照） |
| `AllowedIngressCidr` | `0.0.0.0/0` で問題ありません — Cognito のログインがアクセスゲートになります。ユーザーのネットワーク CIDR が分かる場合はさらに絞り込んでも構いません |

**B. 代替 — ご自身のマシンのみ、ログインなし:**

| フィールド | 入力する値 |
| --- | --- |
| `AlbScheme` | `internet-facing` |
| `AlbSubnetIds` | **パブリック**サブネット（プライベートではない） |
| `AllowedIngressCidr` | デスクトップのパブリック IP を `/32` で — `curl https://checkip.amazonaws.com` で取得（例: `203.0.113.5/32`） |

残りのパラメータはデフォルトのままにします（例: コンテナイメージ）。特に
**`HttpsEgressCidr` は `0.0.0.0/0` のままにしてください** — これは
タスクが NAT/IGW 経由で AWS API（DSQL、Secrets Manager、ECR、CloudWatch）に到達する
ためのアウトバウンド CIDR です。これらすべてを VPC エンドポイント（PrivateLink）で
フロントする場合にのみ絞り込んでください。そうでないのに絞り込むと、タスクは
イメージを取得できず DSQL に到達できず、起動に失敗します。
`MskEgressCidr` を分けているのは意図的です — PostgreSQL ソースの cdc-stack はアプリ自身が
MSK の **9098** ポート経由でシードし、そのアドレスは CDC VPC の*内部*に解決されるため、
独立したパラメータを使い `HttpsEgressCidr` に統合してはいけません。→ **Next**。

> [!TIP]
> **どのサブネットを選ぶか。** ドロップダウンは（すべての VPC にわたる）**リージョン内の
> すべてのサブネット**を一覧表示します。**まず CIDR 範囲でご自身の VpcId のサブネットに
> 絞り込んでください**（例: `172.31.0.0/16` の VPC → `172.31.x` のサブネットを選び、他の
> VPC に属する別の CIDR は無視）。次に **AZ 列**を使って「異なる AZ」を満たし、**Name
> タグ**でパブリックとプライベートを見分けます。どれがどれか分からない場合は、**VPC
> コンソール → Subnets** を開き、ご自身の VPC でフィルターして、各サブネットのルート
> テーブルを確認します（`0.0.0.0/0 → nat-…` のルート = egress を持つプライベート。
> `→ igw-…` = パブリック）— 明確な Name タグの規約（`…-private-a` / `…-public-a`）が
> あれば、以降はドロップダウンが一目で分かります。

> [!IMPORTANT]
> 上記で **A**（Cognito）を選んだ場合は、step 3 で `EnableCognitoAuth=true`、
> `CognitoDomainPrefix`、**および `CognitoAdminEmail`** を併せて設定してください（その後
> step 4〜5 はそのまま進めます）。続いて
> [DNS を ALB に向ける](#dns-を-alb-に向ける--オプション-カスタムドメインのみ)
> （カスタムドメインの場合のみ）と
> [運用者ユーザーの作成](#運用者ユーザーの作成-cognito--cognito-を有効にした場合のみ)
> （サインインと追加ユーザーの作成）を参照してください。`CognitoAdminEmail` は任意では
> ありません — ユーザープールにセルフサインアップがないため、これなしで Cognito を有効に
> するとログイン手段のないアプリになり、テンプレートが拒否します。`AppDomainName` は
> 任意で、空のままにすると ALB 自身の DNS 名を使用します。

**4. Configure stack options。** デフォルトで問題ありません。必要ならタグを追加します。→ **Next**。

**5. Review and create。** 一番下までスクロールし、確認事項
   「I acknowledge that AWS CloudFormation might create IAM resources with custom
   names」（`CAPABILITY_NAMED_IAM`）を**チェック**します。→ **Submit**。

**6. 待機して URL を取得する。** スタックは `CREATE_IN_PROGRESS` →
   `CREATE_COMPLETE` へと進みます（数分。**Events** タブで観察してください）。その後、
   **Outputs** タブを開いて **`AppUrl`** をコピーします — これがツールの URL です
   （VPC 内から到達してください。上記の「UI への到達」を参照）。

**7. 開く — ツールが表示されるはずです。** ブラウザで `AppUrl` にアクセスします
   （VPC 内から）。**Aurora DSQL Migration Toolkit** の UI が読み込まれます —
   **Connect** から始まるガイド付きワークフロー（Connect → Evaluation → Schema
   Conversion → Data Migration → Validation → Cut over）です。読み込まれれば
   デプロイは完了です。**Connect** でソース DB の認証情報を入力して開始します。

> [!NOTE]
> **▶ 次: 最初の移行を実行する。** デプロイはここで終わりです — UI が起動しています。
> 各ステップが何をするか、実際の移行をどう進めるかは、
> [**ユーザーマニュアル**](../docs/manual/ja/README.md) に従ってください（[セットアップ](../docs/manual/ja/01-setup.md)
> → Connect から開始）。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

#### オプション C — AWS CLI

<details>
<summary><b>AWS CLI コマンドを表示</b></summary>

環境をシェル変数として一度設定します。コマンド自体はどのお客様でも同一です。
最小構成（Dev/Test）のデプロイ:

```bash
# --- あなたの環境 (ここを編集) -----------------------------------------------
export AWS_REGION=us-east-1
# VpcId: 推奨 -- ソース DB の VPC
export VPC_ID=vpc-0a1b2c3d4e5f6a7b8
# AlbSubnetIds: サブネット 2 つ、異なる AZ
export ALB_SUBNET_IDS=subnet-0f1e2d3c4b5a69788,subnet-0a9b8c7d6e5f43210
# ServiceSubnetIds: プライベートサブネット 2 つ
export SERVICE_SUBNET_IDS=subnet-0123456789abcdef0,subnet-0fedcba987654321f
# CertificateArn: 実際の ACM 証明書 ARN、または自己署名のテスト証明書はブロックの下を参照
export CERTIFICATE_ARN=arn:aws:acm:us-east-1:123456789012:certificate/a1b2c3d4-e5f6-47a8-9b0c-1d2e3f4a5b6c
export DSQL_CLUSTER_ARN=arn:aws:dsql:us-east-1:123456789012:cluster/f0a1b2c3d4e5f6a7b8c9d0e1f2
export SOURCE_DB_SG=sg-0a1b2c3d4e5f6a7b8
# -----------------------------------------------------------------------------
```

ACM 証明書がない場合は、ブロックの後にこれを実行すると、`CERTIFICATE_ARN` が自己署名のテスト証明書で
埋まります（ドメイン不要、ブラウザは警告を表示）:

```bash
export CERTIFICATE_ARN=$(deploy/create_test_cert.sh | sed -n 's/^CertificateArn=//p')
```

> [!WARNING]
> **スタック名は小文字で、28 文字以内にしてください。** スタックは ALB を
> `<スタック名>-alb` として作成し、ALB サービスはこの名前を 32 文字に制限します。
> これを超えると約 2 分のロールバックの後、`The load balancer name '<スタック名>-alb'
> cannot be longer than '32' characters` でデプロイが失敗します。小文字であることも
> 重要です。ALB の DNS 名は ALB 名の大文字小文字をそのまま継承し、Cognito ログインは
> この DNS 名が小文字のときのみ動作します。ALB が OAuth `redirect_uri` のホストを
> 小文字に変換して送信する一方、Cognito は 2 つの文字列を厳密に比較するためです。

このガイドの以前のバージョンで作成したアプリスタックの名前は `mysql-dsql-migrator`(シングル EC2
ホストでは `mysql-dsql-migrator-ec2`)のままです: CloudFormation はスタック名を変更できません。
更新と解体のコマンドでは、ご自身のスタック名を使ってください。

このテンプレートは CloudFormation のインライン アップロード上限(51,200 バイト)を超えて
いるため、CLI がステージング用の S3 バケットを必要とします(Console はこれを裏側で
自動的に処理するため、推奨パスになっています)。一度だけ作成するか、この
アカウント/リージョンに既存のバケットがあれば再利用してください。新しいバケットには
ランダムなサフィックスを付けてください: アカウント ID とリージョンだけで作った名前は予測でき、
別の AWS アカウントが先に作成できます。そのうえでこのアカウントがバケットを所有していることを
確認し、**確認が失敗したら止まってください** — CloudFormation はそのバケットが渡すテンプレートを
何であれデプロイします。このガイドでこのバケットから行うデプロイはどれも、同じコマンドの中でその確認を
`&&` でつないでもう一度行うため、確認が失敗するとデプロイは実行されません:

```bash
export ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
# 新しいバケット。所有するバケットを再利用する場合は TEMPLATE_BUCKET をその名前にし、"s3 mb" は飛ばします。
export TEMPLATE_BUCKET=mysql-dsql-migrator-templates-$ACCOUNT-$(openssl rand -hex 4)
aws s3 mb "s3://$TEMPLATE_BUCKET" --region "$AWS_REGION"
# このアカウントがバケットを所有していなければ失敗します。失敗したらこのバケットからデプロイしないでください。
aws s3api head-bucket --bucket "$TEMPLATE_BUCKET" --expected-bucket-owner "$ACCOUNT"
echo "$TEMPLATE_BUCKET"  # 名前を控えてください: 後の更新も同じバケットからデプロイします
```

```bash
# このアカウントがバケットを所有しているときだけデプロイします: そうでなければ head-bucket の確認が失敗します。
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
    # BedrockModelId はデフォルト値を表示; 他のモデル選択肢は §8 参照
    # SourceSecretArn=...   # オプション — 既存のソースシークレットを再利用する場合のみ
```

> [!TIP]
> **AI アシスト（推奨）。** `EnableAiAssist=true` + `BedrockRegion` で Schema
> Conversion と Query Converter の AI DBA を有効にします — オプトインかつ助言専用の
> 機能で、Anthropic モデル(`anthropic.` 基盤モデル・推論プロファイル)に対する `bedrock:InvokeModel` と
> `bedrock:InvokeModelWithResponseStream` が付与されます。
> モデル（`BedrockModelId`、デフォルト `global.anthropic.claude-sonnet-5`）も **AWS
> アカウントで 1 回有効化** されている必要があります — AWS Marketplace の権限を持つ人が
> モデルの契約（agreement）を承諾する必要があり、タスクロールにはその権限が意図的に
> ないためです（§8）。また、タスクが Bedrock エンドポイントへ egress できる必要があります。
> 両方省略すれば AI なしでデプロイされます（決定論的パスは変わりません）。詳細とモデル
> 選択は §8 を参照。

外部アクセス + Cognito ログインを使う場合は、`--parameter-overrides` に
次を追加してください:

```bash
    AlbScheme=internet-facing \
    AllowedIngressCidr=0.0.0.0/0 \
    EnableCognitoAuth=true \
    CognitoDomainPrefix=<一意なprefix> \
    CognitoAdminEmail=<あなたのメール>
```

Cognito の 3 つのフィールドは常にセットで必要です — テンプレートが強制します。

> [!TIP]
> **`--parameter-overrides` に追加できるその他のオーバーライド**
>
> - **公開 UI（デスクトップから）:** `AlbScheme=internet-facing` **かつ**
>   `AllowedIngressCidr=<あなたのパブリック IP>/32`（取得方法: `curl https://checkip.amazonaws.com`）。
>   デフォルトの `10.0.0.0/8` は内部専用で公開ブラウザをブロックします。`0.0.0.0/0` は
>   決して使用しないでください（完全開放は追加で `EnableCognitoAuth=true` を必要とします）。
> - **カスタムドメイン:** `AppDomainName=<あなたのドメイン>` を追加 —
>   [DNS を ALB に向ける](#dns-を-alb-に向ける--オプション-カスタムドメインのみ) を参照。
> - **カスタムイメージ:** `ContainerImageUri` をオーバーライド — 制限されたネットワークなら
>   ご自身のプライベート ECR コピー（[pull-through キャッシュ](https://docs.aws.amazon.com/AmazonECR/latest/userguide/pull-through-cache.html)
>   または `deploy/Dockerfile` からビルド。付録を参照）で、それ以外なら管理している
>   任意のイメージで。
> - **適用前に変更内容を確認する（本番）:** 上のコマンドに `--no-execute-changeset` を
>   追加すると、デプロイの代わりに change-set の ARN が出力されます。`aws cloudformation
>   describe-change-set --change-set-name <その ARN> --region "$AWS_REGION" --query
>   'Changes[].ResourceChange.[Action,LogicalResourceId,ResourceType,Replacement]'
>   --output table` で確認し、問題なければ `aws cloudformation execute-change-set
>   --change-set-name <その ARN> --region "$AWS_REGION"` で適用してください。

完了後、出力を読み取ります:

```bash
aws cloudformation describe-stacks --stack-name dsql-migration-toolkit \
  --region "$AWS_REGION" --query 'Stacks[0].Outputs' --output table
```

主な出力: `LoadBalancerDns`、`AppUrl`、`ClusterName`、`ServiceName`、
`TaskRoleArn`、`CognitoHostedUiDomain`。

ブラウザで **`AppUrl`** を開きます（VPC 内から）。**Aurora DSQL
Migration Toolkit** の UI が読み込まれます — **Connect** から始まるガイド付き
ワークフロー（Connect → Evaluation → Schema Conversion →
Data Migration → Validation → Cut over）です。UI が表示されればデプロイは
成功です。**Connect** でソース DB の認証情報を入力して開始します。

</details>

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 参考資料と運用

任意の詳細情報 — 必要なものだけ展開してください。初回デプロイに必須ではありません。

<details>
<summary><b>パラメータリファレンスとタスクのサイジング</b> — すべてのパラメータ、CPU/メモリのサイジング方法</summary>

### パラメータリファレンス

| パラメータ | 必須 | デフォルト | 説明 |
| --- | --- | --- | --- |
| `VpcId` | yes | — | ソース DB にプライベートに到達できる VPC。 |
| `AlbSubnetIds` | yes | — | ALB 用のサブネット ≥2 つ（異なる AZ）。 |
| `ServiceSubnetIds` | yes | — | Fargate タスク用のプライベートサブネット。 |
| `AlbScheme` | no | `internal` | `internal` または `internet-facing`。**推奨: `internal`**（VPN/Direct Connect/ピアリング経由で到達）。`internet-facing` は Cognito オンの場合のみ使用。 |
| `CertificateArn` | yes | — | HTTPS (443) リスナー用の ACM 証明書 ARN。 |
| `ContainerImageUri` | no | 公開された ECR Public イメージ | デフォルトは ECR Public に公開されたイメージ — ビルド不要。制限されたネットワーク（ご自身のプライベート ECR コピー / pull-through キャッシュ）またはカスタムビルドの場合のみオーバーライド。イミュータブルなタグまたはダイジェストを推奨。 |
| `ContainerCpu` | no | `512` | Fargate タスクの CPU ユニット。**MySQL の Full Load は CPU バウンド**（行の読み取りと変換が、同時にロードするテーブルごとにほぼ 1 コアを使う）なので、大規模移行では引き上げ、Full Load の *Tables in parallel* を vCPU 数（最大 16）に設定すること — 実測では、`16384`（16 vCPU）で *Tables in parallel* を 16 にすると、MySQL の 16 テーブルを全コアが稼働した状態で **約 193K rows/s** でロードした。`32768`（32 vCPU）も指定できるが、同時にロードするテーブルや部分は増えない（未測定）。PostgreSQL の Full Load が必要とするコアははるかに少ない（Aurora DSQL に律速される）。評価用途はデフォルト `512` で十分、実際の大規模 Full Load には **4096 以上** を推奨。[マニュアル §7.2](../docs/manual/ja/07-performance-and-tuning.md#72-並列度のチューニング) 参照。 |
| `ContainerMemory` | no | `1024` | Fargate タスクのメモリ（MiB）— **ハード制限**: 超えるとカーネルがタスクを OOM-kill します（graceful shutdown なし、CloudWatch のスパイクと ELB タイムアウトのみ）。メモリはテーブルサイズではなくバッファされたパイプライン — おおよそ `table_parallelism × (prefetch + batch_parallelism) × バッチあたりバイト` を**ワーカープロセスにわたって合算** — で制限され、**広い / 大きな LOB 行がバッチあたりバイトを増やす**ため、同時にソース書き込みがある実運用ロードでは `1024` デフォルトが厳しいことがあります。**サイジング:** 評価/小規模は `1024` で十分、実運用の Full Load には **≥ 2048**、大きな `TEXT`/`BLOB` や並列度を上げる場合は **≥ 8192**（`8192` 自体は `ContainerCpu` `1024`、`2048`、`4096` と組み合わせ可能）。CPU に対して有効な値であること（下のサイジング表を参照）。アプリはメモリの high-water と約 80% の圧迫警告をログ（+アクティビティログ）に残すので、kill の前に OOM の接近が見えます。 |
| `AppPort` | no | `8080` | コンテナのリッスンポート。 |
| `AssignPublicIp` | no | `DISABLED` | NAT なしでタスクをパブリックサブネットで実行するには `ENABLED`（テスト）。**推奨: 本番では `DISABLED` のまま**（NAT ゲートウェイまたは VPC エンドポイント）。 |
| `AllowedIngressCidr` | no | `10.0.0.0/8` | ALB の 443 に到達を許可する CIDR。**推奨: `0.0.0.0/0` ではなく、ご自身のネットワークに絞り込む**。 |
| `DsqlClusterArn` | yes | — | ターゲットの DSQL クラスター ARN（`dsql:DbConnect` のスコープを指定）。 |
| `SourceSecretArn` | no | `""` | **オプション。** 既存の Secrets Manager シークレットをソース認証情報として**再利用する**場合のみ設定します（`GetSecretValue` のスコープを指定）。空のままにすると UI でユーザー名/パスワードを入力します（一般的なケース）。 |
| `SourceDbSecurityGroupId` | no* | `""` | ソース DB の SG。生の CIDR よりも**推奨される（望ましい）egress ターゲット**。*これ / `SourceDbCidr` のいずれか一方が必須。 |
| `SourceDbCidr` | no* | `""` | ソース DB の CIDR（SG id がない場合に使用）。*これ / `SourceDbSecurityGroupId` のいずれか一方が必須。 |
| `SourceDbPort` | no | `3306` | ソース DB ポート — **`3306` は MySQL、`5432` は PostgreSQL**（PostgreSQL ソースは既定値を上書き）。 |
| `HttpsEgressCidr` | no | `0.0.0.0/0` | タスクのアウトバウンド 443（AWS API: DSQL トークン、Secrets Manager、ECR、CloudWatch、Bedrock）および 5432（DSQL）の宛先 CIDR。**推奨: デフォルトの `0.0.0.0/0` のまま**にする — タスクは NAT/IGW 経由でパブリックな AWS エンドポイントに到達します。絞り込み（例: ご自身の VPC CIDR へ）は、それらのサービス*すべて*をインターフェース VPC エンドポイント（PrivateLink）でフロントする場合にのみ行ってください。エンドポイントなしで絞り込むとイメージの取得 / DSQL がブロックされ、タスクは起動に失敗します。 |
| `MskEgressCidr` | no | `0.0.0.0/0` | タスクのアウトバウンド **9098**（MSK Serverless、IAM/TLS SASL）の宛先 CIDR。**PostgreSQL ソースでは必須** — PostgreSQL の cdc-stack は常に `SeedMode=External` なので、シーダー Lambda ではなく*アプリ自身*が CDC Kafka トピックを作成し開始オフセットをシードします。`HttpsEgressCidr` と分けているのは意図的です。あちらは*パブリック*な AWS エンドポイント向けで、MSK のブートストラップは CDC VPC 内部に解決されるため、`HttpsEgressCidr` を絞り込んでも CDC が黙って壊れないようにしています。デフォルトのままにするか、CDC インフラをデプロイする VPC の CIDR に絞り込んでください。 |
| `EnableCognitoAuth` | no | `false` | ALB が Cognito (OIDC) で認証します。デフォルトは `false`: internal ALB（またはご自身の CIDR に絞り込んだ ALB）がアクセスゲートであり、運用者はすでに IAM/DB の権限を保持しているため、ログインは不要です。**`AllowedIngressCidr=0.0.0.0/0` の場合にのみ必須（強制されます）。** `true` の場合は `CognitoDomainPrefix` と `CognitoAdminEmail` の **両方**が必要です。 |
| `AppDomainName` | no | `""` | ALB をフロントする DNS 名（証明書と一致する必要があります）。**空のままにすると** ALB 自身の DNS 名を Cognito のコールバックホストとして使用します — カスタムドメインや Route 53 レコードは不要です。 |
| `CognitoDomainPrefix` | Cognito 時 | `""` | グローバルに一意な Cognito hosted-UI プレフィックス（`https://<prefix>.auth.<region>.amazoncognito.com`）。 |
| `CognitoAdminEmail` | Cognito 時 | `""` | スタックが作成する**最初のログインユーザー**のメールアドレス。Cognito がこのアドレスに一時パスワードを送信し、hosted UI が初回サインイン時に新しいパスワードを求めます。**Cognito を有効にする場合は必須** — ユーザープールはセルフサインアップを無効にしているため、この値がないとデプロイは成功しても誰もログインできないアプリになります（テンプレートがその組み合わせを拒否します）。ユーザーの追加は [§運用者ユーザーの作成](#運用者ユーザーの作成-cognito--cognito-を有効にした場合のみ) を参照。 |
| `EnableActivityLogCloudWatch` | no | `false` | `true` にすると、アプリはアクティビティログのイベントごとに JSON 1 行を stdout にも出力し、コンテナの `awslogs` ドライバーがそれをこのスタックの CloudWatch ロググループに転送します — タスクの置き換えを乗り越えて残る、クエリ可能な監査証跡です（ローテーションするファイルはタスクのエフェメラルな `/tmp` 上にあります）。ローカルのローテーションファイルはどちらの場合も残り、追加の IAM やロググループは不要です（タスクはすでに `awslogs` で CloudWatch にログを送っています）。**Settings → Activity log**（*Mirror to CloudWatch Logs*）から実行時にも切り替えられ、再起動するとこの値に戻ります。 |
| `EnableAiAssist` | no | `false` | opt-in。Anthropic モデルに対する `bedrock:InvokeModel` / `InvokeModelWithResponseStream` を付与。 |
| `BedrockModelArns` | no | `""` | invoke スコープを絞る**オプションのオーバーライド**。空欄 = すべての Anthropic モデル（再デプロイなしで UI からモデルを切り替え可能）。 |
| `BedrockRegion` | no | `""` | アプリの `BEDROCK_REGION`。 |
| `BedrockModelId` | no | `global.anthropic.claude-sonnet-5` | Anthropic モデル（ドロップダウン）。IAM スコープはこの値に依存しません。 |

### タスクのサイジング — `ContainerCpu` / `ContainerMemory`

Fargate では CPU とメモリを**独立に選べません**: CPU 値ごとに許容メモリ範囲が固定で、メモリは
**ハード制限**（超過で OOM kill、アプリの終了ログなし）です。有効な組み合わせから選びます:

| `ContainerCpu` (vCPU) | 許容 `ContainerMemory` | 刻み |
| --- | --- | --- |
| `256` (0.25) | 512, 1024, 2048 MiB | 固定 |
| `512` (0.5) | 1–4 GB | 1 GB |
| `1024` (1) | 2–8 GB | 1 GB |
| `2048` (2) | 4–16 GB | 1 GB |
| `4096` (4) | 8–30 GB | 1 GB |
| `8192` (8) | 16–60 GB | 4 GB |
| `16384` (16) | 32–120 GB | 8 GB |
| `32768` (32) | 60, 120, 244 GB | 固定 |

**ワークロード別の推奨:**

- **評価 / 小規模テーブル:** `512` / `1024` MiB のデフォルトで十分。
- **実運用の Full Load:** **`1024` CPU / `2048` MiB** 以上。*Tables in parallel* を vCPU 数（最大 16）にした大規模な
  MySQL のロードでは最大 **`16384` CPU** まで（MySQL のロードは同時にロードするテーブルごとにほぼ 1 コアを
  使い、PostgreSQL のロードははるかに少ない）。*Tables in parallel* の上限は 16 なので、
  `32768` にしても同時にロードするテーブルや部分は増えません。メモリはワーカープロセスにわたって
  `table_parallelism × batch_parallelism` で増加します — 同時にソース書き込みがあるロードで
  `512`/`1024` デフォルトが OOM-kill された事例があります。
- **大きな `TEXT`/`BLOB` テーブル、または並列度を上げる場合:** **`4096` CPU / `8192`+ MiB** — 広い行が
  バッチを大きくします。（メモリと CPU は一緒に上がります: 4 GB 超は CPU ≥ `1024`、8 GB 超は ≥ `2048`、
  16 GB 超は ≥ `4096` が必要で、逆に `4096` CPU にはメモリ 8 GB 以上が必要です — 上の表を参照。）

> [!TIP]
> メモリの引き上げは**再デプロイ**（スタックがタスクをインプレース更新）です — Fargate はタスクの
> メモリを自動スケールせず、単一タスクのコントロールプレーンなので水平スケールもしません。迷ったら
> 大きめに: 過剰プロビジョニングはコストがわずかに増えるだけですが、不足すると移行の途中で OOM-kill
> されます。アプリはメモリの high-water と約 80% の圧迫警告をログ（+アクティビティログ）に残すので、
> 根拠を見て適切なサイズを決められます。

</details>

<details>
<summary><b>カスタムドメインと Cognito ログイン</b> — オプション。デフォルトの internal ALB ならスキップ</summary>

### DNS を ALB に向ける — オプション (カスタムドメインのみ)

`AppDomainName`（ご自身のドメイン）を設定した場合のみです。**デフォルト設定では
これをスキップしてください** — アプリには ALB の DNS 名（`AppUrl` 出力）で直接
到達します。

`AppDomainName` 用の Route 53 **エイリアス A レコード**を作成し、ALB
（`LoadBalancerDns`）をターゲットにします。名前は `CertificateArn` と一致しなければ
なりません。例（プライベートゾーン内の internal ALB へのエイリアス）:

```bash
aws elbv2 describe-load-balancers \
  --names "$(aws cloudformation describe-stack-resource \
    --stack-name dsql-migration-toolkit --logical-resource-id LoadBalancer \
    --query 'StackResourceDetail.PhysicalResourceId' --output text)" \
  --query 'LoadBalancers[0].[DNSName,CanonicalHostedZoneId]' --output text
```

返された DNS 名 + ホストゾーン id を使ってエイリアスレコードを作成します
（コンソールまたは `aws route53 change-resource-record-sets`）。

### 運用者ユーザーの作成 (Cognito) — Cognito を有効にした場合のみ

Cognito を有効化した場合のみです（`EnableCognitoAuth=true`）。デフォルトの `internal` ALB で
Cognito を使わない場合はスキップします。

**最初のユーザーはすでに存在します** — スタックが `CognitoAdminEmail` から作成し、Cognito が
そのアドレスに一時パスワードを送信しています。どのアドレスに送られたかはスタック出力
**`CognitoFirstUser`** で確認できます。ログインは `AppUrl` を開き、そのメールアドレスと一時
パスワードでサインインし、求められたら新しいパスワードを設定します。

**追加**のユーザーを作成するには、スタック出力 `CognitoUserPoolId` を使います:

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

各ユーザーは一時パスワードを受け取り、（ALB がトリガーする）Cognito hosted UI 経由の
初回サインイン時に新しいパスワードを設定するよう求められます。ユーザープールは**セルフ
サインアップが無効**なため、すべてのユーザーをこの方法で作成する必要があります。

</details>

<details>
<summary><b>検証、更新、AI アシスト</b> — デプロイ後の確認、新イメージのロールアウト、Bedrock の有効化</summary>

### 検証

```bash
# ECS サービスは runningCount = desiredCount (1) に達し、ACTIVE であるべきです。
aws ecs describe-services --cluster "$(... ClusterName ...)" \
  --services "$(... ServiceName ...)" \
  --query 'services[0].[status,desiredCount,runningCount]' --output text

# アプリケーションログを tail します。
aws logs tail /ecs/dsql-migration-toolkit-mysql-dsql-migrator --follow --region "$AWS_REGION"
```

次に、許可されたネットワーク（`AllowedIngressCidr`）内のホストから
`https://AppDomainName/` を開きます。（有効な場合は）Cognito サインインに
リダイレクトされ、その後、移行ワークフロー（Connect → Evaluation →
Schema Conversion → Data Migration → Validation → Cut over）に移動するはずです。

#### 可観測性 & ランタイム診断

デプロイは意図的にパラメータを最小限にしています: **ログレベルは CloudFormation パラメータでは
なく、アクティビティログの CloudWatch ミラーリングは最初からオンにする場合にだけパラメータ
（`EnableActivityLogCloudWatch`）を使います** — どちらもアプリの **Settings → Activity log**
（サイドバーのフッターの歯車）からランタイムで調整します。再デプロイは不要です:

- **ログレベル** — トラブルシューティング中に `INFO`/`DEBUG` を切り替えます（DEBUG は
  失敗イベントに Python のスタックトレースを追加します。行の値や認証情報は決して
  含みません）。
- **Mirror to CloudWatch Logs** — オンにするとアクティビティログを stdout に
  ストリーミングし、コンテナの `awslogs` ドライバーがそれをこのスタックの CloudWatch
  ロググループに転送します（タスクの置き換えを乗り越えて残る、耐久性のある監査コピー）。
- **Download activity log** — 同じタブから、完全な UTC のイベントごとに 1 行の
  タイムライン（接続 / 評価 / スキーマ適用 / Full Load / CDC）を取得します。ファイルは
  `/tmp` 上でサイズ上限が設けられローテーションされます。

変更はアプリ全体（単一タスク）に適用され、再起動時に起動時のデフォルトにリセット
されます。上級の運用者は `DSQL_MIGRATOR_LOG_LEVEL` / `DSQL_MIGRATOR_ACTIVITY_LOG_STDOUT`
環境変数で起動時のデフォルトを設定できますが、Settings ダイアログが意図された
経路です。

### 新しいイメージバージョンへの更新

このガイドの以前のバージョンで作成したアプリスタックの名前は `mysql-dsql-migrator`(シングル EC2
ホストでは `mysql-dsql-migrator-ec2`)のままです: CloudFormation はスタック名を変更できません。
更新と解体のコマンドでは、ご自身のスタック名を使ってください。

新しいタグをビルドしてプッシュし、新しい `ContainerImageUri` で再デプロイします。
ECS はタスクのローリング置き換えを実行します。`$TEMPLATE_BUCKET` は上の AWS CLI デプロイのセクションで
作成したステージング用バケットで（このテンプレートは CloudFormation のインラインアップロード上限
51,200 バイトを超えています）、デプロイは `head-bucket` の確認でこのアカウントがそのバケットを所有して
いると確かめられたときだけ実行されます:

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
  # (他のパラメータを再度指定するか、以前の値に依存する)
```

確認が失敗したら、そのバケットからはデプロイしないでください: 上の AWS CLI デプロイのセクションのとおりに
新しいバケットを作成し、そこからデプロイします。このガイドの以前の版はバケット名を
`mysql-dsql-migrator-templates-<account>-<region>` としていましたが、この名前は別の AWS アカウントが
先に作成できます。デプロイに使ったバケットを別のアカウントが所有している場合は、下のセキュリティに関する
注記の *このアカウントで以前のバージョンを実行した場合は?* を参照してください。

> [!IMPORTANT]
> **PostgreSQL ソースで v0.1.503 以降にアップグレードする場合は、完全なテンプレート**
> （上記の `--template-file deploy/cloudformation.yaml`）**が必要です** — 既存テンプレートに
> 対する `ContainerImageUri` のみの上書きでは不十分です。PostgreSQL の cdc-stack は常に
> アプリ自身が MSK の 9098 ポート経由でシードし、それにはテンプレートだけが付与できる
> 2 つ（`MskEgress` セキュリティグループ規則と、タスクロールの `cdc-external-seed`
> ポリシー）が必要です。テンプレートを更新するまでは、シードできない課金対象の MSK
> Serverless クラスターを作成する代わりに、ツールが CDC インフラのデプロイを事前に
> **拒否**します（メッセージに対処方法を含みます）。`MskEgressCidr` にはデフォルトが
> あるため、新たな入力は不要です。MySQL はいずれの場合も影響を受けません。

> [!WARNING]
> コントロールプレーンは**単一タスク**として実行されるため、置き換え中は短い中断が
> 予想されます。移行済みのデータ、DSQL クラスター、デプロイ済みの cdc-stack は影響を
> 受けず、再接続時に復旧します。デプロイ済みの cdc-stack は、デプロイ時のコネクタ
> プラグインをそのまま使い続けます。Start CDC は新しいプラグインを登録しないため、新しい
> イメージにより新しいシンクプラグインが同梱されている場合は CDC ステップがその旨を
> 表示し（*This CDC infrastructure runs an older sink plugin*）、**Delete CDC
> infrastructure** の後に再デプロイした場合にのみ、そのプラグインが登録されます。
> セッション状態と Full Load の記録はツールが管理する S3 バケット（`sessions/` と
> `jobs/` プレフィックス。テンプレートが `DSQL_MIGRATOR_SESSION_STATE_BUCKET` と
> `DSQL_MIGRATOR_JOB_STATE_BUCKET` を設定します）に保持されるため、同じブラウザで再接続
> すると、Evaluation を再実行せずに同じステップへ戻り、Evaluation の結果、スキーマの選択、
> テーブルの選択、除外ルール、CDC の開始点をそのまま使えます。**残らないもの**: 接続の
> 認証情報（メモリ上にのみ保持されるため、Connect ステップでソースとターゲットの接続を
> 再テストしてください）と、その時点で実行中のジョブです。進行中の Full Load は中断され、
> 完了したテーブルを保持したまま失敗として記録されます。**Retry unfinished tables** は
> 中断された各テーブルを最初からロードし直すため、大きなテーブルも最初から読み直されます。
> CDC ステップがすでに開始した CloudFormation の操作は AWS 上で続行され、再接続すると
> CDC ステップがスタックを読み直します。**更新前に進行中のジョブを完了または停止して
> ください。**

> [!IMPORTANT]
> **古いイメージにロールバックすると、保存されたセッションを失うことがあります。**
> 新しいバージョンは v0.1.574 以前のバージョンが知らないものを記録します（たとえば
> MySQL の Evaluation はソースのサーバー設定を記録します）。それを 1 つでも含む
> セッションをそれらのバージョンは読み取れず、無視して新しく開始し、次の保存で上書き
> するため、そこで Evaluation と Schema Conversion を再実行してください。v0.1.574
> より後のバージョンは、知らないフィールドだけが異なるセッションを破棄せず、その
> フィールドを除いて復元します。
>
> **このバージョンより古いイメージには `-an` バケットが見えません。** 管理バケットが
> `mysql-dsql-migrator-plugins-<account>-<region>-an` の ECS Fargate デプロイ（デプロイが使用する
> バケットはアクティビティログの *S3 bucket in use* エントリが示します）では、古い
> イメージは以前の名前 `mysql-dsql-migrator-plugins-<account>-<region>` だけを使い、
> そのバケットを作成します: 再接続するすべてのブラウザが新しく開始し、中断された
> Full Load の記録が見つからないため再開できず、古いイメージが保存したものは以前の
> バケットに残りますが、このバージョンは `-an` バケットがあれば以前のバケットを読まない
> ため、再びロールフォワードした後には見えません。単一の EC2 ホストでは、古い
> バージョンの Start CDC が以前のバケットがないため止まり、CDC インフラを削除して
> 再デプロイするよう案内します: そうしないでください。CDC インフラを削除すると、
> ストリームが到達した位置が失われます。代わりにこのバージョン以降を実行してください。

### AI 支援変換の有効化 (オプション)

AI アシストは opt-in であり、`bedrock:InvokeModel` と `bedrock:InvokeModelWithResponseStream` を **`anthropic.`
プロバイダーにスコープを限定して** 付与します。これらのオーバーライドで再デプロイします（`...` は上の
デプロイコマンドの残りの部分）。テンプレートバケットから、その所有者の確認を経てデプロイします:

```bash
aws s3api head-bucket --bucket "$TEMPLATE_BUCKET" --expected-bucket-owner "$ACCOUNT" \
  && aws cloudformation deploy ... \
  --s3-bucket "$TEMPLATE_BUCKET" \
  --parameter-overrides \
    EnableAiAssist=true \
    BedrockModelId=global.anthropic.claude-sonnet-5 \
    BedrockRegion=$AWS_REGION
```

**AI アシストは Amazon Bedrock 上でのみ動作します。** Bedrock が唯一の AI バックエンド
です — このツールには直接の Anthropic/OpenAI（またはその他）の API キーを入力する
欄がないため、選択できるモデルは、ご自身の AWS 認証情報で呼び出す Bedrock 基盤モデル
だけです。モデルは `BedrockModelId` で設定します（デフォルト
`global.anthropic.claude-sonnet-5`）。

**推奨モデル — 最新の Anthropic Claude Opus または Sonnet:**

| モデル | Bedrock モデル id (`BedrockModelId`) | 使用する場面 |
|---|---|---|
| Claude Sonnet 5 (デフォルト) | `global.anthropic.claude-sonnet-5` | ほとんどのスキーマで品質・速度・コストの最良のバランス。 |
| Claude Opus 5 | `global.anthropic.claude-opus-5` | 最も難しい `MANUAL` / `UNSUPPORTED` の変換。最高品質。 |
| Claude Opus 4.8 | `global.anthropic.claude-opus-4-8` | 高品質。Opus 5 より一段下。 |
| Claude Sonnet 4.6 | `global.anthropic.claude-sonnet-4-6` | 前世代の Sonnet。 |

`BedrockModelId` はこれらの `global.` クロスリージョン推論プロファイルの**ドロップダウン**
であり（すべての商用リージョンから解決できるため、1 つのリストでどのデプロイにも対応します）、
タスクロールは Anthropic モデル(基盤モデルまたは推論プロファイル、全リージョン)を**すべて**呼び出せます
— したがって再デプロイせずにモデルを切り替えられ、`BedrockModelArns` は**設定する必要はありません**（特定の ARN に
絞る場合や、Anthropic 以外のモデルを許可する場合にのみ使用）。

**モデルアクセスは、スタックが代わりに行わない、アカウントごとに 1 回の手順です。**
Anthropic のモデルは AWS Marketplace を通じて提供されますが、タスクロールはモデルを呼び出す
ことしかできません。意図的に `aws-marketplace:*` の権限を**一切持たない**ため、タスクの最初の
呼び出しではアカウントをサブスクライブできません。`aws-marketplace:Subscribe` /
`aws-marketplace:Unsubscribe` / `aws-marketplace:ViewSubscriptions` の権限を持つ人に、Amazon
Bedrock コンソールで、または次のコマンドで、モデルの契約を 1 回承諾してもらってください:

```bash
aws bedrock list-foundation-model-agreement-offers --model-id <foundation-model-id>
aws bedrock create-foundation-model-agreement --model-id <foundation-model-id> --offer-token <offer-token>
```

`<foundation-model-id>` は `BedrockModelId` から `global.` プレフィックスを除いた値で
（`aws bedrock list-foundation-models --by-provider anthropic` で一覧表示できます）、
`<offer-token>` は 1 つ目のコマンドから取得します。Anthropic のモデルでは 1 回限りの初回利用
（first-time use）フォーム（`PutUseCaseForModelAccess`、アカウントまたは AWS Organization ごとに
1 回）も必要な場合があり、アカウントには有効な支払い方法が必要です。約 2 分待ってください。
スタックやタスクロールを変更する必要はありません。

タスクの egress が Bedrock ランタイムエンドポイントに到達できることを確認してください
（NAT または Bedrock VPC エンドポイント）。UI で AI を有効化し、**Verify AI access** を実行
してください。モデルが今応答するかを確認します。新しいアカウントでは合格が一時的な場合が
あるため（Marketplace サブスクリプションを試行している間、最大約 15 分は呼び出しが成功する
ことがあります）、その後 AI の応答が *the configured model is not enabled for this AWS account
yet* で拒否された場合は、上記のとおり契約を承諾してから再度チェックしてください。

</details>

<details>
<summary><b>Teardown、トラブルシューティング、セキュリティ</b> — すべて削除、よくある問題、セキュリティに関する注記</summary>

### Teardown

> [!WARNING]
> **完全な teardown の順序 (すべてのリソースを削除 / すべてのコストを停止)。** 移行は
> 最大 3 つのスタックと、どのスタックも所有しない S3 バケット 1 つを使用します。何も —
> そしてコストも — 残らないよう、この順序で削除してください:
>
> 1. **最初に cdc-stack（一度でも CDC をデプロイした場合）** — これはコストのかかるもの
>    です（Amazon MSK / MSK Connect / NAT）。**アプリがまだ起動している間に** UI から
>    削除します: **Start over（右上） → 「Delete all CDC infrastructure」**（アプリが
>    `cdc-stack` の削除を実行、~15〜25 分）。アプリがすでにない場合は手動で削除します:
>    `aws cloudformation delete-stack --stack-name dsql-cdc-stack --region "$AWS_REGION"`
>    （実際の cdc-stack 名を使用してください — デフォルトは `dsql-cdc-stack` で、レガシーの
>    デプロイでは `mysql-dsql-cdc-stack` の場合があります）。
>    （CDC は別の `cdc-stack` です。CDC のドキュメントを参照。）
> 2. **app-stack** — `deploy/teardown.sh`（下記）。
> 3. **build-stack** — Option B（CodeBuild）を使用した場合のみ（下記）。
> 4. **プラグインバケット（ある場合）** — アプリが管理バケットを自ら作成するため、どのスタックも
>    所有しておらず、どの `delete-stack` でも削除されません:
>    `mysql-dsql-migrator-plugins-<account>-<region>-an`、または以前のバージョンが作成した名前の
>    `mysql-dsql-migrator-plugins-<account>-<region>`（そのバケットがあるデプロイは引き続きそれを
>    使用し、me-south-1 と me-central-1 は常にこの名前を使用します）。このバケットは、デプロイが
>    アップロードしたすべての CDC プラグインファイル（`cdc-plugins/<hash>/<file>`、それぞれ最大約
>    31 MiB。整理するものはありません）と、ECS Fargate では保存されたセッションとジョブの状態を保持
>    します。このアカウントとリージョンにあるツールのすべてのデプロイがこのバケットを使用するため、
>    どのデプロイももう使用していないときにだけ削除してください。削除は元に戻せません。ツールは次に
>    必要になったときバケットを作り直し、別のアカウントが所有するバケットは決して使用しません。
>    両方のコマンドを実行してください: 各コマンドは、バケットが存在しこのアカウントが所有している
>    場合にだけそのバケットを削除し、そうでなければ `head-bucket` の確認が失敗し（404 または
>    403）、何も削除されません:
>    - `aws s3api head-bucket --bucket "mysql-dsql-migrator-plugins-<account>-<region>-an" --expected-bucket-owner "<account>" && aws s3 rb "s3://mysql-dsql-migrator-plugins-<account>-<region>-an" --force --region "$AWS_REGION"`
>    - `aws s3api head-bucket --bucket "mysql-dsql-migrator-plugins-<account>-<region>" --expected-bucket-owner "<account>" && aws s3 rb "s3://mysql-dsql-migrator-plugins-<account>-<region>" --force --region "$AWS_REGION"`
> 5. **何も残っていないことを確認** — `mysql-dsql-*`、`dsql-migration-toolkit*` または `dsql-cdc-*` の CloudFormation
>    スタックが残っていないこと
>    （`aws cloudformation list-stacks --query "StackSummaries[?(starts_with(StackName,\`mysql-dsql\`) || starts_with(StackName,\`dsql-migration-toolkit\`) || starts_with(StackName,\`dsql-cdc-\`)) && StackStatus!=\`DELETE_COMPLETE\`].StackName"`）、
>    加えて、作成したすべての **Route 53** レコードと **CodeBuild ソース S3 バケット**。

このガイドの以前のバージョンで作成したアプリスタックの名前は `mysql-dsql-migrator`(シングル EC2
ホストでは `mysql-dsql-migrator-ec2`)のままです: CloudFormation はスタック名を変更できません。
更新と解体のコマンドでは、ご自身のスタック名を使ってください。

ヘルパースクリプトを使用します（スタックを削除して待機します。デフォルトでは ECR
リポジトリを保持します）。スタック名の指定が必要で、リージョンにその名前のスタックがなければ
何も削除せずにそう表示します。スタックがすでに削除済みなら、`DELETE_ECR=true` を付ければ ECR
リポジトリを削除できます:

```bash
export AWS_REGION=us-east-1
# スタックのみ削除:
deploy/teardown.sh dsql-migration-toolkit
# ECR リポジトリ + イメージも削除:
DELETE_ECR=true deploy/teardown.sh dsql-migration-toolkit
```

手動で作成した Route 53 レコードは手動で削除する必要があります。

**Option B（CodeBuild）を**使用した場合は、ビルドスタックも削除します（その ECR
リポジトリは `EmptyOnDelete` なので、イメージはそれと一緒に削除されます）:

```bash
aws cloudformation delete-stack --stack-name mysql-dsql-migrator-build --region "$AWS_REGION"
```

### トラブルシューティング

| 症状 | 考えられる原因 / 対処 |
| --- | --- |
| サービスが `runningCount=1` に達しない | イメージの取得に失敗（`ContainerImageUri`、実行ロール、ECR egress/VPC エンドポイントを確認）— ECS サービスイベントを参照。 |
| タスクがイメージの取得で停止 / egress なし（プライベートサブネット、NAT なし） | NAT ゲートウェイまたは VPC エンドポイント（ecr.api, ecr.dkr, S3 gateway, logs, secretsmanager, sts）を追加するか、テストではパブリックサブネットの `ServiceSubnetIds` に `AssignPublicIp=ENABLED` を設定。 |
| タスクが `exec format error` で停止 | イメージのアーキテクチャ不一致。`build_and_push.sh` はタスクのデフォルト X86_64 に合わせて `linux/amd64` をビルドします。タスクが ARM64/Graviton で動作する場合にのみ `IMAGE_PLATFORM=linux/arm64` を設定。 |
| ビルド時に `docker: command not found` | ローカルのコンテナランタイムがない。インストールする（Option A: `brew install colima docker && colima start`）か、Option B（CodeBuild）でローカル Docker なしにクラウドでビルド。 |
| ターゲットグループが unhealthy / 502 | アプリが `0.0.0.0:AppPort` でリッスンしていない、またはヘルスチェックパス `/` が失敗している — コンテナログを確認。 |
| ALB からの 504 / タイムアウト | タスク SG が ALB SG からのインバウンドを許可していない、またはタスクが egress のないサブネットにある。 |
| Cognito リダイレクトループ / 401 | `AppDomainName` は証明書および Cognito コールバック `https://AppDomainName/oauth2/idpresponse` と一致する必要がある。ユーザーが未作成/未確認。 |
| アプリがソース DB に到達できない | ソース DB の SG がタスク SG から `SourceDbPort` のインバウンドを許可する必要がある。`SourceDbSecurityGroupId`/`SourceDbCidr` を確認。 |
| DSQL 認証エラー | `DsqlClusterArn` のスコープ、リージョン（`DSQL_MIGRATOR_AWS_REGION`）、タスクロールの `dsql:DbConnect`。 |
| AI オン時の Bedrock エラー | `BedrockModelArns` のスコープ、アカウントでのモデル有効化（契約の承諾、§8）、Bedrock エンドポイントへの egress。 |
| AI の応答が *the configured model is not enabled for this AWS account yet* で拒否される（最初は Verify AI access が合格していた場合がある） | モデルの 1 回限りの AWS Marketplace の契約が承諾されていません。バックグラウンドのサブスクリプションを試行している間は最初の呼び出しが成功しましたが、タスクロールが（設計上）サブスクライブできないため失敗しました。AWS Marketplace の権限を持つ人が契約を承諾し（Bedrock コンソール、または `list-foundation-model-agreement-offers` + `create-foundation-model-agreement`、§8）、約 2 分待ってから Verify AI access を再実行してください。タスクロールの変更は不要です。 |
| 失敗の診断にさらに詳細が必要 | **Settings → Activity log**（サイドバーのフッターの歯車）でログレベルを `DEBUG` に設定して、アクティビティログの失敗イベントに Python スタックトレースを追加。「Mirror to CloudWatch Logs」をトグルして耐久性のあるコピーを取得。再デプロイ不要。 |

### セキュリティに関する注記

- **最小権限**: タスクロールは、`dsql:DbConnect` + `dsql:DbConnectAdmin`（クラスターに
  スコープ限定。アプリはデフォルトで DSQL の `admin` ロールとして接続します）、読み取り
  専用の `dsql:GetCluster` + `dsql:ListTagsForResource`（クラスターにスコープ限定。
  概要図にクラスターの `Name` タグを表示するためだけに使用）、および
  `secretsmanager:GetSecretValue`（ソースシークレットにスコープ限定）のみを付与します。
  `bedrock:InvokeModel` / `bedrock:InvokeModelWithResponseStream` は AI アシストを有効化した場合にのみ
  追加され、Anthropic モデル(設定した場合は `BedrockModelArns`)にスコープ限定されます。別の実行ロールが ECR の pull + ログを処理し、自動生成の
  セッションクッキーシークレットのみを読み取って（`secretsmanager:GetSecretValue` に
  スコープ限定）、コンテナ起動時に注入します。
- **自動生成のセッションクッキーシークレット**: スタックは、ブラウザセッションクッキー
  （`DSQL_MIGRATOR_STORAGE_SECRET`）に署名する `AWS::SecretsManager::Secret`（運用者の
  入力なし）を作成します。これにより再起動をまたいでブラウザセッション id が安定して保たれ
  — 次項の durable なスナップショットを見つける鍵になります。これはクッキーの署名のみを行い —
  DB/ユーザーの認証情報ではありません — テンプレート内に平文で存在することは決してありません。
- **Durable なセッション再開**: 各セッションの非機密のワークベンチスナップショット（ワークフロー
  進捗・Evaluation 結果・スキーマ選択・CDC 開始点）を、ツールが管理するプラグインバケット
  （`mysql-dsql-migrator-plugins-<account>-<region>-an`、または次項の以前の名前。自動プロビジョニング —
  運用者の入力なし）の `sessions/` プレフィックスに書き込むため、プロセス内再起動だけでなく Fargate の**タスク置換**
  （再デプロイ）を越えて保持されます。上記の安定したクッキーシークレットと合わせて、再接続した
  ブラウザは Step 1（Evaluation）を再実行せずにワークベンチを再開します。非機密のみ（Property 7）—
  ソース DB のパスワードは Connect 画面で再入力します。
- **管理バケットの所有権**: アプリは CDC プラグインファイルとステージングする cdc-stack テンプレート、
  そして ECS Fargate ではジョブとセッションの状態と列の除外が削除した DEFAULT の記録を、自ら作成する
  バケット（アカウントとリージョンごとに 1 つ）に保持します。新しいデプロイのバケットは
  `mysql-dsql-migrator-plugins-<account>-<region>-an` で、このアカウントだけがバケットを作成できる、
  このアカウントの S3 アカウントリージョナル名前空間（account regional namespace）にあります。以前の
  バージョンが作成した名前 `mysql-dsql-migrator-plugins-<account>-<region>` のバケットがすでにある
  デプロイは、そのバケットが存在しこのアカウントが所有している間、そのバケットとその中の状態を引き続き
  使用します（何もコピーも移動もしません）。アカウントリージョナル名前空間のない me-south-1 と
  me-central-1 は常にその名前を使用します。アプリが使用するバケットとその理由は、アクティビティログの
  *S3 bucket in use* エントリが示します。アプリがバケットに送るすべてのリクエストは、このアカウントを
  バケットの想定所有者として指定し、このアカウントがバケットを所有していなければ S3 が拒否します。
  テンプレートの IAM 権限にも両方の名前に対して `s3:ResourceAccount` = このアカウントの条件が付いている
  ため、所有者を指定しないリクエストでも、別のアカウントにあるどちらの名前のバケットに対しても S3 が
  ロールを拒否します。以前の名前はアカウント ID とリージョンから決まるため、別の AWS アカウントがその
  名前のバケットを先に作成できます: ツールはそのようなバケットを決して使用せず、代わりに `-an` バケットを
  使用します。ツールが使用できるバケットがない場合（me-south-1 または me-central-1 で別のアカウントが
  以前の名前を持っている間、またはそれ以外のリージョンでこの ID が `-an` バケットを作成できず — この
  バージョンより古いアプリスタックのテンプレートは以前の名前だけを許可し、SCP やアクセス許可の境界が
  禁止することもあります — 以前の名前も使用できない場合）、Deploy CDC infrastructure と Start CDC は
  試したバケットの名前と対処方法を示すエラーで止まり、ジョブとセッションの状態は保存されません（アプリの
  すべての画面の上に、それらのバケット名を示すエラー通知が表示され、アクティビティログに記録されます）。その記録（オーバーレイ台帳、マニュアル §13.6）がないと、
  除外された列を持つテーブルを含む Full Load は開始されません: Start ダイアログが
  *Could not read the record of excluded-column changes* と表示して Start を無効にし、そのような
  テーブルに達した実行はそのテーブルを *cannot read the record of dropped DEFAULTs; nothing was changed
  on this table* で失敗させます（アクティビティログの *overlay ledger unreadable* エントリが拒否された
  バケットを示します）。除外された列のないテーブルだけの Full Load は通常どおり実行されます。
  `DSQL_MIGRATOR_JOB_STATE_BUCKET` または `DSQL_MIGRATOR_SESSION_STATE_BUCKET` で指定したバケットを
  別のアカウントが所有している場合も同じです（オーバーレイ台帳はセッション状態のバケットにあります）。
  ただし、ECS Fargate のテンプレートが指定する以前の名前は、上記の管理バケットを意味します。
- **このアカウントで以前のバージョンを実行した場合は?** 所有者の確認より前のバージョンは、別のアカウントに
  あるプラグインバケットの以前の名前 `mysql-dsql-migrator-plugins-<account>-<region>` のバケットを、
  そのバケットポリシーが許可していれば使用しました。また、このガイドの以前の版はテンプレートバケットを
  確認なしで `mysql-dsql-migrator-templates-<account>-<region>` として作成しました（`-an` の名前は確認
  不要です: このアカウントだけが作成でき、以前のバージョンはどれも使用していません）。このアカウントの
  管理者として、アプリスタックを更新する前に両方の名前を確認してください: ECS Fargate では、アプリの
  起動（v0.1.93 以降）が、プラグインバケットの以前の名前のバケットがなければ、このアカウントにその名前で
  バケットを作成することがあります。
  `aws s3api head-bucket --bucket <name> --expected-bucket-owner <account>` は、いま別のアカウントが
  バケットを所有していれば 403 を返します。200（このアカウントが所有）と 404（そのようなバケットはない）
  だけでは、その名前が安全だとは言えません: 以前のバージョンがその名前を使っていた間に別のアカウントが
  その名前を持っていて、その後バケットを削除した可能性があります。200 で安全と言えるのは、このアカウントの
  バケットがその名前の最初の使用の時点かそれより前に作成された場合だけです（プラグインバケット: 最初の
  Deploy CDC infrastructure、または ECS Fargate のアプリスタックの最初の起動で、どちらもその名前の
  バケットがなければバケットを作成します。テンプレートバケット: そのバケットからの最初のデプロイ）。その
  時点は、このアカウントの CloudTrail にあるその名前の最新の成功した `CreateBucket` イベント
  （`BucketAlreadyExists` などの `errorCode` があるイベントは何も作成していません。コンソールの Event
  history は 90 日間保持）か、最初の使用の時点より後でない `aws s3api list-buckets` の `CreationDate` で
  わかります（S3 はバケットポリシーの編集などバケットの変更でこの日付を後ろにずらすことがあるため、より後の
  日付では何も証明できません）。404 で安全と言えるのは、その名前を何も使っていなかった場合だけです。
  どちらかを別のアカウントが所有している場合、または安全だと確認できない場合は、そこから来たものを信頼
  しないでください: CDC インフラのコネクタープラグイン・オフセットシーダー・テンプレート（プラグイン
  バケット）、アプリスタックのテンプレート（テンプレートバケット）、そして ECS Fargate で
  プラグインバケットから復元されたジョブとセッションの状態と、
  そこから読み取った削除された DEFAULT の記録（オーバーレイ台帳）です。
  そのコードと状態は両方のデータベースに作用しました: コネクタープラグインはソースシークレットを読み取り
  Aurora DSQL クラスターに `admin` として接続できるロールで実行され、
  Full Load は復元されたセッションの編集済みターゲット DDL を適用し、
  Cut over は台帳の記録が示す DEFAULT を復元します。
  CDC インフラを削除し、スタックのリソースと CloudTrail の履歴を確認し、
  ソースシークレットが保持するソースデータベースの認証情報をローテーションし、
  ターゲットのスキーマと DEFAULT を Schema Conversion の出力と、データを CHECKSUM の Validation で照合したうえで、
  このアカウントが所有するバケットからこのバージョンで再デプロイしてください。
- **監査証跡**: 構造化されたアクティビティログ（成功 + 失敗のタイムライン、UI から
  ダウンロード可能）は、シークレットではないフィールドのみを記録します — 行の値、
  パスワード、IAM トークンは決して記録しません。タスクの一時ディスク上でサイズ上限が
  設けられローテーションされます。耐久性のあるコピーには CloudWatch ミラー（セクション
  6 を参照）を有効化してください。
- **ネットワーク**: ALB は `AllowedIngressCidr` からのみ 443 を受け付けます。タスクは
  ALB からのトラフィックのみを受け付けます。タスクの egress は、ソース DB
  （`SourceDbPort`）、アウトバウンド 443（AWS エンドポイント）、および 5432
  （Aurora DSQL エンドポイント）にスコープ限定されます。`internal` ALB を推奨します。
- **認証情報は決して保存されません** — テンプレートやイメージに保存されません。アプリは
  ランタイムでソースシークレットを読み取り、短命な IAM トークンで DSQL に認証します。
- **コンテナイメージの CVE (perl)。** アプリイメージの ECR スキャンは、ベースイメージの
  `perl 5.40.1-6` に対していくつかの `perl` CVE（例: CVE-2026-12087、CVE-2026-489xx）を
  フラグします。`perl` は **`python:3.12-slim`（Debian trixie）ベースの推移的
  （transitive）パッケージ**であり、ツールが使用するものではありません — アプリは
  **純粋な Python であり、perl を決して呼び出さない**ため、このコンテナでは脆弱な
  コードパスは**到達不能**です。`Dockerfile` のランタイムステージはビルド時に
  `apt-get upgrade` を実行するので、Debian が修正版を出荷すれば再ビルドが自動的に
  それを取り込みます。現時点ではこれらの CVE は依然として **Debian trixie/sid で open**
  （アップグレードできる修正済みの `perl` が存在しない）であるため、今日どのイメージの
  再ビルドでもスキャンをクリアにすることはできません。それまでの間、コンプライアンス上の
  姿勢としてクリーンなスキャンが必要な場合は、perl を含まないベース（例: distroless
  Python イメージ）で再ビルドしてください — ただしこれは独自の検証を要する、より大きな
  変更である点に注意してください。
- このスタックはこのリポジトリからデプロイされたことが**ありません** — 本番利用の前に
  対象アカウントで検証してください。

</details>

---

<br>

## 単一 EC2 ホストで実行 (ソースから、Lambda-free)

**コンテナ/ECR や AWS Lambda を使えないアカウント**向けです。同じコントロールプレーンアプリが、
VPC 内の **EC2 ホスト 1 台でソースのまま**、**systemd サービス**として動作します — イメージビルドも
ECR も ALB もありません。UI には **SSM ポートフォワード**で接続します（ホストにはパブリック IP も
インバウンドルールもありません）。状態（Full Load ジョブ / セッション）は**保持型 EBS ボリューム**
にあり、再起動後も保持され、**S3 バケットは不要です。** CDC では Kafka を**インプロセスで**シード
するため、Fargate と異なり**オフセットシーダー Lambda を作成しません**（`SeedMode=External`）。

テンプレート: **`deploy/cloudformation-ec2.yaml`**。

<details>
<summary><b>アーキテクチャ図</b> — 単一 EC2 ホスト、インプロセス CDC シード（SeedMode=External）</summary>

<div align="center">
  <a href="../docs/images/architecture-aws-ec2.png"><img src="../docs/images/architecture-aws-ec2.png" alt="単一 EC2 ホストのアーキテクチャ — 移行ツールが VPC 内の EC2 ホスト 1 台でソースのまま動作し、SSM ポートフォワードで接続（ALB なし）、Aurora DSQL への Full Load とインプロセスの CDC シードを MSK に対して行い、Debezium ソース + カスタム DSQL シンクコネクタが MSK Connect で S3 からプラグインをロード" width="820"></a>
</div>

</details>

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### いつ使うか

- ✅ アカウント/ポリシーが**コンテナ実行や ECR からの pull を禁止**している、または **AWS Lambda を
  禁止**している場合。
- ✅ それでも Fargate と同じ **VPC 内のプライベートなデータ経路**（ソース → ホスト → DSQL）が欲しく、
  データをノート PC 経由にしたくない場合。
- ❌ それ以外は **[ECS Fargate](#ecs-fargate-にデプロイ)** が適しています — マネージド・ロード
  バランス経路で、パッチすべきホストがありません。

> [!WARNING]
> **単一ホスト = 単一障害点（SPOF）。** ALB も Auto Scaling も 2 つ目のタスクもありません。状態は
> インスタンスの再起動 / 置き換え後も保持型 EBS ボリュームで残りますが、コントロールプレーン自体は
> 1 台です — 能動的に進める移行には適していますが、長期常設の HA サービス用ではありません。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 1. 前提条件

- **インターネット egress ができるプライベートサブネット（NAT ゲートウェイ）。** ホストには
  **パブリック IP がなく**、**初回起動時に `uv`・CPython・Python ホイールの取得とリポジトリの
  クローンをすべて公開インターネット**（astral.sh · PyPI · GitHub）から行い、その後もソース
  DB・DSQL・AWS API へは同じ egress で到達します。VPC エンドポイントだけでは不十分です
  （これらの公開ソースは PrivateLink では取得できません）。**ソース DB（MySQL または PostgreSQL）と同じ VPC**
  （CDC を使う場合は MSK とも同じ VPC）に配置してください。
- **AWS CLI と Session Manager プラグイン**（ご自身のマシンに）— UI を開く手段です（ALB や
  公開エンドポイントはなく、SSM でポートフォワードします）。
  [インストール手順](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html)。
- **CDC を使う場合のみ — ホストサブネットの CIDR。** これを cdc-stack に渡すと、MSK が
  インプロセスシードのためにホストをポート 9098 で許可します（下記
  [ホストを MSK 9098 に許可](#5-ホストを-msk-9098-に許可-cdc-のみ) を参照）。
- **ホストがアプリソースを取得する方法。** デフォルト（`SourceMode=git`）は公開リポジトリを
  HTTPS でクローンします — 認証情報は不要。ホストのネットワークがリポジトリに到達できない
  場合は、チェックアウトの tarball をこのアカウントが所有するバケットにアップロードして
  `SourceMode=s3`（`SourceS3Uri`）を使用してください: ホストはこのアカウントが所有するバケットから
  のみダウンロードするため（`aws s3api get-object --expected-bucket-owner`）、別のアカウントにある
  その名前のバケットは拒否されます。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 2. 必須 / 主要パラメータ

| パラメータ | 必須 | デフォルト | 内容 |
| --- | --- | --- | --- |
| `VpcId` | はい | — | ソース DB / MSK の VPC（DSQL と同一リージョン）。 |
| `HostSubnetId` | はい | — | `VpcId` の **NAT-egress プライベートサブネット**、MSK と同じ場所。 |
| `DsqlClusterArn` | はい | — | ターゲット DSQL クラスター（`dsql:DbConnect` のスコープ）。 |
| `SourceDbSecurityGroupId` / `SourceDbCidr` | いずれか必須 | `""` | ソース DB へのホスト egress を開放（生の CIDR より SG を推奨）。 |
| `SourceMode` | いいえ | `git` | `git`（公開 HTTPS で `SourceRepoUrl@SourceRepoRef` をクローン）または `s3`（`SourceS3Uri` の tarball）。 |
| `SourceS3Uri` | `s3` の場合必須 | `""` | リポジトリルートの `s3://…/source.tar.gz` — 一時的な「ローカルコピーを実行」パス。バケットはこのアカウントのものである必要があります: ホストのダウンロードがそれを確認します。`SourceMode=s3` は、このオブジェクト 1 つに対する `s3:GetObject` の許可をホストロールに追加します。 |
| `MskEgressCidr` | いいえ | `0.0.0.0/0` | インプロセスシードのためにホストが MSK 9098 に到達する CIDR。最小権限のためコネクタサブネット CIDR に絞る。 |
| `InstanceType` | いいえ | `t3.large` | コントロールプレーンホストのサイズ。 |
| `StateVolumeSizeGiB` | いいえ | `20` | 保持型 EBS 状態ボリューム。大きなテーブルの Full Load でローカル CSV がスピルする場合は大きく。 |
| `SourceSecretArn` | いいえ | `""` | 既存のソース資格情報シークレットを再利用する場合のみ（それ以外は UI でユーザー名/パスワードを入力）。 |
| `EnableActivityLogCloudWatch` | いいえ | `false` | `true` にすると、アプリはアクティビティログのイベントごとに JSON 1 行を stdout にも出力し、このホストでは CloudWatch ではなく journald がそれを記録します（`journalctl -u dsql-migrator`）。**Settings → Activity log**（*Mirror to the system journal*）から実行時にも切り替えられ、再起動すると `/etc/dsql-migrator.env` にある値に戻ります（[§3](#3-デプロイ) を参照）。 |
| `EnableAiAssist` / `BedrockModelId` / `BedrockRegion` | いいえ | off / `global.anthropic.claude-sonnet-5` | opt-in の Bedrock AI アシスト（EC2 では IAM スコープをモデルから導出）。 |
| `KeyName` | いいえ | `""` | オプションの SSH キー。SSM が主要なアクセス経路なので通常は空（ホストにはインバウンドルールが一切なし）。 |

> [!WARNING]
> スタック名は **`dsql-cdc-` または `mysql-dsql-cdc-` で始めてはいけません**（どちらの接頭辞も CDC
> デプロイロールのスコープに入ります — `dsql-cdc-*` は標準の cdc-stack 系列、`mysql-dsql-cdc-*`
> は引き続き受け付けられるレガシー系列です）。`dsql-migration-toolkit-ec2` が適切です。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 3. デプロイ

このスタック（`deploy/cloudformation-ec2.yaml`）をデプロイする 3 つの方法 — **いずれか 1 つを選択**（いずれも同じホストを作成。パラメータは上の表を参照）:

| | オプション | 適したケース |
| --- | --- | --- |
| **A** | **AI コーディングエージェント** | 最も簡単・ミスが少ない — Claude Code / Kiro / Cursor。 |
| **B** | **AWS Console** | ネイティブピッカー付きガイド付きフォーム（推奨）。 |
| **C** | **AWS CLI** | スクリプト化/反復。 |

#### オプション A — 最も簡単: AI コーディングエージェントにデプロイさせる

シェルアクセスを持つエージェント（**Claude Code、Kiro、Cursor、あるいは AWS CLI を実行できる
任意のエージェント**）は、パラメータをご自身のアカウントから発見し、このデプロイを実行できます —
[Fargate のオプション A](#2-app-stack-のデプロイ) と同じ考え方ですが、ソースから実行する EC2
スタックを対象とします（UI には SSM ポートフォワードで到達; ALB/Cognito なし）。クローン済みの
リポジトリと、**エージェントのシェルで使える AWS 認証情報**（`aws sts get-caller-identity` が
成功すること）が必要です。このプロンプトを貼り付けてください（2 つの空欄を埋める）:

```text
deploy/DEPLOYMENT.md（「Run on a single EC2 host」）に従って、このリポジトリの単一 EC2 ホストの
app-stack（deploy/cloudformation-ec2.yaml）を私の AWS アカウントにデプロイしてください。

ターゲットの Aurora DSQL クラスター: <DSQL cluster ARN or endpoint>
ソースデータベース: <RDS/Aurora identifier — or "I'll enter it in the UI later">

手順:
1. deploy/DEPLOYMENT.md（「Run on a single EC2 host」）と deploy/cloudformation-ec2.yaml の
   パラメータを読む。
2. 可能な限り、尋ねずに（読み取り専用で）発見する: DSQL の ARN/エンドポイントからリージョンを
   導出する; ソース DB の VpcId を見つける; HostSubnetId = その VPC の NAT-egress プライベート
   サブネット（ルートテーブルに 0.0.0.0/0 -> NAT ゲートウェイがある）を、CDC を実行するなら MSK と
   同じ場所で選ぶ; そのサブネットの CIDR を MskEgressCidr 用に読む; ソース DB の
   SourceDbSecurityGroupId とそのポート（SourceDbPort: MySQL は 3306、PostgreSQL は 5432）を
   見つける; DsqlClusterArn を確認する。
3. 解決した全パラメータセットと、正確な `aws cloudformation deploy` コマンドを私に見せ、何かを
   作成する前に私の承認を待つ。本当に推測できないことだけを尋ねる — 主に: CDC を実行するかどうか
   （サブネットの選択と MskEgressCidr に影響する）、SourceMode git（デフォルト; 公開リポジトリを
   クローンする）か s3 か、そして AI assist（Amazon Bedrock）を有効にするかどうか。
4. 私の OK が出たらデプロイする — テンプレートは --s3-bucket でステージングする（CloudFormation の
   51,200 バイトのインライン上限を超えるため）。そのバケットは名前の末尾にランダムなサフィックスを
   付け、先に `aws s3api head-bucket --expected-bucket-owner` でこのアカウントの所有であることを
   確認する（違えば止まる）; --capabilities CAPABILITY_IAM CAPABILITY_NAMED_IAM を
   使う; スタック名は dsql-migration-toolkit-ec2 にする（dsql-cdc- または mysql-dsql-cdc- で始めてはいけない）。
   CREATE_COMPLETE を待ってから、SSM ポートフォワードで UI に到達する方法を私に伝える。

ガードレール: リージョンは 1 つだけ（DSQL クラスターのもの）; 作成する前に read/describe する;
既存のリソースを変更・削除しない; すべてを本番として扱う; 曖昧な点があるか、ステップが失敗したら、
止まって尋ねる。
```

**承認する前に、解決されたパラメータを確認してください** — エージェントがあなたの認証情報で実行
する AWS の操作は、あなたの責任です。後で解体するには、エージェントに *「`dsql-migration-toolkit-ec2`
スタックを削除して」* と伝えれば、[Teardown](#6-teardown) に従います。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

#### オプション B — 推奨: AWS Console (ガイド付きフォーム)

テンプレートをアップロードしてガイド付きフォームを入力します（`VpcId` / `HostSubnetId` は
ネイティブピッカー。Console がテンプレートをステージングするため、S3 バケットは不要）。手順は
[オプション B — AWS Console](#2-app-stack-のデプロイ) と同じです — このテンプレートを選び、上記の
EC2 パラメータを入力し、スタック名を `dsql-migration-toolkit-ec2` にするだけです。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

#### オプション C — AWS CLI

`aws cloudformation deploy` 1 回:

```bash
# --- ご自身の環境 (ここを編集) -----------------------------------------------
export AWS_REGION=us-east-1
export ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
export VPC_ID=vpc-0a1b2c3d4e5f6a7b8
# HostSubnetId: VPC_ID 内の NAT-egress プライベートサブネット、MSK と同じ場所
export HOST_SUBNET_ID=subnet-0123456789abcdef0
export DSQL_CLUSTER_ARN=arn:aws:dsql:us-east-1:123456789012:cluster/f0a1b2c3d4e5f6a7b8c9d0e1f2
export SOURCE_DB_SG=sg-0a1b2c3d4e5f6a7b8
# -----------------------------------------------------------------------------

# ホストサブネットの CIDR — ホストの MSK への egress 範囲（下記 MskEgressCidr）と、
# CDC の場合はホストを 9098 で許可するのに使用（「ホストを MSK 9098 に許可」を参照）:
export HOST_SUBNET_CIDR=$(aws ec2 describe-subnets --subnet-ids "$HOST_SUBNET_ID" \
  --region "$AWS_REGION" --query 'Subnets[0].CidrBlock' --output text)

# このテンプレートは CloudFormation のインラインアップロード上限(51,200 バイト)を超えて
# いるため、CLI がステージング用の S3 バケットを必要とします。一度だけ作成するか、既存の
# バケットがあれば再利用してください（TEMPLATE_BUCKET をその名前にし、"s3 mb" は飛ばします）。
# ランダムなサフィックスがあれば、別の AWS アカウントがその名前を先に作成することはできません。
export TEMPLATE_BUCKET=mysql-dsql-migrator-templates-$ACCOUNT-$(openssl rand -hex 4)
aws s3 mb "s3://$TEMPLATE_BUCKET" --region "$AWS_REGION"
# このアカウントがバケットを所有していなければ失敗します。失敗したら下のデプロイを実行しないでください。
aws s3api head-bucket --bucket "$TEMPLATE_BUCKET" --expected-bucket-owner "$ACCOUNT"
```

デプロイは `head-bucket` の確認をもう一度行い、それが成功したときだけ実行されます:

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
    # デフォルトの SourceMode=git は公開リポジトリをクローンします（認証情報不要）。ホストが
    # リポジトリに到達できない場合は追加:  SourceMode=s3 SourceS3Uri=s3://$TEMPLATE_BUCKET/dsql-src.tar.gz
    # （ホストはこのアカウントが所有するバケットからのみダウンロードします）
```

初回起動は約 3〜4 分: ホストが 443 経由で Python 3.12 + wheel をインストールし、
`uv sync --extra cdc-external`（インプロセスシードに必要な `kafka-python` + MSK IAM 署名機を含む）
を実行してからサービスを開始します。進捗はホストの `/var/log/dsql-migrator-userdata.log` にあります
（root だけが読めるので `sudo` で見てください）。

> [!IMPORTANT]
> **ホストは設定とコードを初回起動時にしか取り込みません。** インスタンスが最初に起動するとき、
> 起動スクリプトがアプリの設定を `/etc/dsql-migrator.env` に書き込み、ソースを取得します。
> 後から下記のパラメータのいずれかを変えるスタック更新は、その変更を適用しないままホストを再起動します:
> アプリは初回起動時の設定とコードのまま戻る一方、スタックの IAM ポリシーと出力は新しい値に従います。
>
> - `AppPort`、`EnableActivityLogCloudWatch`、`BedrockModelId`、`BedrockRegion`、
>   `SourceSecretArn`、`DsqlClusterArn` はこのファイルの行です（`DSQL_MIGRATOR_APP_PORT`、
>   `DSQL_MIGRATOR_ACTIVITY_LOG_STDOUT`、`BEDROCK_MODEL_ID`、`BEDROCK_REGION`、
>   `DSQL_MIGRATOR_SOURCE_SECRET_ARN`、`DSQL_MIGRATOR_DSQL_CLUSTER_ARN`）。
>   スタック更新の後、ホストへの SSM セッションを開き、ファイルを開かずにその行を置き換えてください。
>   このファイルにはアプリのクッキー署名シークレットも入っているため、エディタや `cat` で開くと
>   シークレットが画面に表示され、Session Manager がセッションログを残していればログにも残ります。
>   その後、アプリを再起動してください。たとえば `DSQL_MIGRATOR_ACTIVITY_LOG_STDOUT` なら:
>
>   ```bash
>   sudo sed -i '/^DSQL_MIGRATOR_ACTIVITY_LOG_STDOUT=/d' /etc/dsql-migrator.env
>   echo 'DSQL_MIGRATOR_ACTIVITY_LOG_STDOUT=true' | sudo tee -a /etc/dsql-migrator.env >/dev/null
>   sudo systemctl restart dsql-migrator
>   ```
>
> - `SourceMode`、`SourceS3Uri`、`SourceRepoUrl`、`SourceRepoRef` は初回起動時にしか読まれません:
>   後から変えても、ホスト上では何も変わりません。
> - そのためホストは初回起動時のバージョンで動きます。新しいバージョン（たとえば S3 バケットの所有者確認を含む
>   もの）を動かすには、そのバージョンで新しいスタックをデプロイしてください（またはインスタンスを置き換えます）。
>   ホストが CDC インフラをデプロイした場合は、先に ECS Fargate のセキュリティの注記にある
>   *このアカウントで以前のバージョンを実行した場合は?* に従ってください: その確認はホストにも当てはまります。
>
> `EnableAiAssist`、`BedrockModelArns`、`SourceDbSecurityGroupId`、`SourceDbCidr`、
> `SourceDbPort`、`HttpsEgressCidr`、`MskEgressCidr` は更新時に反映され（IAM ポリシーとセキュリティグループのルールを設定するため）、
> `InstanceType` も再起動を伴って反映されます。
> `StateVolumeSizeGiB` を大きくするとボリュームは大きくなりますが、ファイルシステムはそのままです:
> ホストで `sudo xfs_growfs /var/lib/dsql-migrator` を実行してください。
> 更新を実行する前に変更セットを確認してください:
> AWS が新しい Amazon Linux 2023 イメージを公開すると、それ以降のどの更新でもインスタンスが置き換えられます（テンプレートは常に最新のイメージを使います）。
> スタック更新による置き換えはテストされていないため、移行の実行中には実行しないでください。
> 再起動や置き換えは、進行中の Full Load や Validation を停止させます。

> [!WARNING]
> **以前のテンプレートで作成したホストは、2 つの点を手動で修正する必要があります。** 起動スクリプトは
> インスタンスが最初に起動したときにしか実行されないため、修正したスクリプトが届くのはこのテンプレートで
> 起動したホストだけです: ホストをそのまま残すスタック更新は、ホストを停止して起動し直すだけで、
> スクリプトを再び実行しません。そのようなホストは状態ボリュームをデバイス名で指定しており
> （`grep ' /var/lib/dsql-migrator ' /etc/fstab` が `/dev/` で始まる行を出力します）、起動ログには
> クッキー署名シークレットが入っています
> （`sudo grep -c STORAGE_SECRET= /var/log/dsql-migrator-userdata.log` が `1` を出力します）。
> 自分のマシンで実行するコマンドを除き、コマンドはすべてホストへの SSM セッションで実行してください。
>
> **ホストが次に停止して起動する前に（このテンプレートへのスタック更新でそうなります）、状態ボリュームを
> UUID で指定してください。** NVMe のデバイス名は起動時にデバイスが応答した順に付くため、起動のたびに
> 変わることがあります。そうなると `/etc/fstab` が別のデバイスを指してボリュームがマウントされず、
> ボリュームを待たないアプリは状態を開けずに 5 秒ごとに再起動します。ボリュームをファイルシステムの
> UUID で指定し、ボリュームがマウントされてからでないとアプリが起動しないようにしてください
> （何も再起動しません）:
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
> 最後のコマンドはボリュームの行を出力し、その行は `UUID=` で始まるようになっています。
> `findmnt /var/lib/dsql-migrator` が何も出力しない場合、ボリュームは今マウントされていません:
> `sudo systemctl restart dsql-migrator` がボリュームをマウントしてから、アプリを起動します。
>
> **起動ログからクッキー署名シークレットを削除してください。** スクリプトは実行した各コマンドを
> `/var/log/dsql-migrator-userdata.log` にトレースしており、シークレットを読んだコマンドはその値とともに
> 記録され、ローカルユーザーなら誰でもこのログを読めました。その行を削除し、ログを root だけが読めるように
> してください（何も再起動しません）:
>
> ```bash
> sudo sed -i '/STORAGE_SECRET=/d' /var/log/dsql-migrator-userdata.log
> sudo chmod 600 /var/log/dsql-migrator-userdata.log
> ```
>
> **その後、進行中の移行がないとき（移行を始める前か、Cut over の後）にシークレットをローテーションして
> ください。** このシークレットは UI のセッションクッキーに署名するだけですが（データベースや AWS の
> 認証情報ではありません）、ログやそのコピーを読んだ人は、シークレットが変わるまでそのクッキーを偽造
> できます。新しい値にすると、すべてのブラウザが新しいセッションで始まり、アプリが古いセッションに保存
> した進捗は復元されません: Evaluation の結果、Schema Conversion の選択と DDL の編集、Data Migration
> の選択（中断した Full Load は再開できません）、そして CDC と Cut over が記録した内容です。移行済みの
> データ、Aurora DSQL、デプロイ済みの CDC パイプラインには影響しません。自分のマシンか AWS CloudShell で
> （ホストのロールはシークレットを読むことしかできません）、シークレットに新しい値を設定してください。
> 次のコマンドは新しい値をパイプで渡し、コマンドラインには載せません（コマンドラインは、
> コマンドの実行中、そのマシンの他のプログラムからも読めます）:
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
> ホストは初回起動時にシークレットを `/etc/dsql-migrator.env` にコピーしています。ホストで新しい値を
> そこに書き込み、アプリを再起動してください（再起動すると、進行中の Full Load や Validation は停止します）:
>
> ```bash
> SECRET_ARN=arn:aws:secretsmanager:us-east-1:123456789012:secret:StorageSecret-a1B2c3D4e5F6-GhIjKl  # 上で出力された値
> AWS_REGION=us-east-1  # スタックのリージョン
> S=$(aws secretsmanager get-secret-value --secret-id "$SECRET_ARN" --region "$AWS_REGION" \
>   --query SecretString --output text) &&
>   sudo sed -i '/^DSQL_MIGRATOR_STORAGE_SECRET=/d' /etc/dsql-migrator.env &&
>   printf 'DSQL_MIGRATOR_STORAGE_SECRET=%s\n' "$S" | sudo tee -a /etc/dsql-migrator.env >/dev/null &&
>   unset S && sudo systemctl restart dsql-migrator
> ```

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 4. UI に接続する (SSM ポートフォワード)

スタックは `HostInstanceId` とすぐ実行できる `SsmPortForwardCommand` を出力します:

```bash
INSTANCE_ID=$(aws cloudformation describe-stacks --stack-name dsql-migration-toolkit-ec2 \
  --region "$AWS_REGION" --query "Stacks[0].Outputs[?OutputKey=='HostInstanceId'].OutputValue" --output text)

aws ssm start-session --target "$INSTANCE_ID" \
  --document-name AWS-StartPortForwardingSession \
  --parameters '{"portNumber":["8080"],"localPortNumber":["8080"]}' \
  --region "$AWS_REGION"
```

`http://localhost:8080` を開くとツールの UI が表示されます（同じガイド付きワークフロー）。SSM Run
Command で `systemctl is-active dsql-migrator.service` と `journalctl -u dsql-migrator` を使って
サービスの状態を確認してください。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 5. ホストを MSK 9098 に許可 (CDC のみ)

CDC ではホストが Kafka をインプロセスでシードするため、MSK Serverless 9098 に到達する必要があります
— cdc-stack の `HostSubnetCidr` パラメータがホストを許可します（コネクタ SG のイングレスを追加）。
**この EC2 ホストでは自動です:** ホストが起動時に自分のサブネット CIDR を導出し、UI で **CDC
インフラをデプロイ**するとツールがその値を渡します — 設定するものはありません。（cdc-stack をツール
外で自分でデプロイする場合のみ `HostSubnetCidr` を手動で渡します。）いずれの場合も、ホストが MSK に
到達できないと **Start CDC はコネクタを作成する前に明確に失敗**します（`CdcDeployError`）— 静かな
ギャップは発生しません。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 6. Teardown

このガイドの以前のバージョンで作成したアプリスタックの名前は `mysql-dsql-migrator`(シングル EC2
ホストでは `mysql-dsql-migrator-ec2`)のままです: CloudFormation はスタック名を変更できません。
更新と解体のコマンドでは、ご自身のスタック名を使ってください。

CDC をデプロイした場合は、**ホストが稼働しているうちに先に**削除してください — **Data Migration**
ステップで **Delete all CDC infrastructure** を使います。この削除はホスト上のアプリから実行される
ため、先にホストを削除すると cdc-stack を手動（`aws cloudformation delete-stack`）で削除することに
なります。その後、EC2 ホストを解体します:

```bash
# この名前のスタックがあるときだけ削除します: なければ describe-stacks が失敗します。この確認が
# ないと、名前が違っても delete-stack とその待機 (wait) コマンドは何も削除せずに成功します。
aws cloudformation describe-stacks --stack-name dsql-migration-toolkit-ec2 --region "$AWS_REGION" >/dev/null \
  && aws cloudformation delete-stack --stack-name dsql-migration-toolkit-ec2 --region "$AWS_REGION" \
  && aws cloudformation wait stack-delete-complete --stack-name dsql-migration-toolkit-ec2 --region "$AWS_REGION"
```

> [!WARNING]
> 状態 EBS ボリュームは設計上 **`DeletionPolicy: Retain`** のため、**スタック削除後も残ります** —
> 保持したくない場合は手動で削除してください（`aws:cloudformation:stack-name` タグで検索）。

CDC をデプロイした場合、アプリはプラグインバケットも作成しています:
`mysql-dsql-migrator-plugins-<account>-<region>-an`、または以前のバージョンが作成した名前の
`mysql-dsql-migrator-plugins-<account>-<region>`（そのバケットがあるデプロイは引き続きそれを使用し、
me-south-1 と me-central-1 は常にこの名前を使用します）。どのスタックも所有しないためこのバケットも残り、
整理するものもありません: デプロイがアップロードしたすべての CDC プラグインファイル
（`cdc-plugins/<hash>/<file>`、それぞれ最大約 31 MiB）を保持します。このアカウントとリージョンにある
ツールのすべてのデプロイがこのバケットを使用するため、どのデプロイももう使用していない状態になったら、
クリーンな状態にするために削除してください。元に戻せません。ツールは次に必要になったときバケットを
作り直し、別のアカウントが所有するバケットは決して使用しません。両方のコマンドを実行してください:
各コマンドは、バケットが存在しこのアカウントが所有している場合にだけそのバケットを削除し、そうでなければ
`head-bucket` の確認が失敗し（404 または 403）、何も削除されません:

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

## 環境変数

すべての設定は UI で行え、妥当な既定値があります。ほとんどの利用者は変更不要です。

環境変数で設定します（config ファイルなし、認証情報は永続化されない）。Fargate では ECS
タスク定義で指定します。下記の Full Load / Validation のパラメータのうち 5 つ（`FULL_LOAD_TABLE_PARALLELISM`、
`FULL_LOAD_BATCH_PARALLELISM`、`FULL_LOAD_BATCH_ROWS`、`FULL_LOAD_READER_SHARDS`、`VALIDATE_MAX_WORKERS`）は、
サイドバーの **Settings**（Full Load・Validation タブ）から**実行時に**調整することも可能です（再デプロイ
不要、再起動でリセット）。

| 変数 | 既定値 | 説明 |
| --- | --- | --- |
| `DSQL_MIGRATOR_APP_HOST` | `127.0.0.1` | UI がバインドするホスト/インターフェース。 |
| `DSQL_MIGRATOR_APP_PORT` | `8080` | UI がリッスンするポート。 |
| `DSQL_MIGRATOR_AWS_REGION` | _(未設定)_ | boto3 クライアント用の AWS リージョン。 |
| `DSQL_MIGRATOR_AWS_PROFILE` | _(未設定)_ | 任意のグローバル AWS 名前付きプロファイル。未設定時は標準チェーンにフォールバック。プロファイル名（非機密）のみ保存。 |
| `DSQL_MIGRATOR_JOB_STATE_PATH` | `job_state.sqlite` | Full Load ジョブのスナップショット（状態、テーブルごとの進捗、ウォーターマーク）— 再起動後の再開用。 |
| `DSQL_MIGRATOR_ACTIVITY_LOG_PATH` | `migration_activity.log` | 構造化アクティビティログ（イベントごとに UTC タイムスタンプ付きの JSON 1 行）。UI からダウンロード可、サイズ上限・ローテーション（約 20 MB × バックアップ 4 個）。 |
| `DSQL_MIGRATOR_SESSION_STATE_PATH` | `session_state.sqlite` | セッションごとの非機密のワークベンチ状態 — 再接続したブラウザが再開。`DSQL_MIGRATOR_STORAGE_SECRET` と併用。ローカルディスク — Fargate デプロイは下記の durable な S3 ストアを使用。 |
| `DSQL_MIGRATOR_SESSION_STATE_BUCKET` | _(未設定)_ | セッションスナップショット用の durable な S3 ストア — プロセス内再起動だけでなく Fargate のタスク置換（再デプロイ）を越えて再開が保持される。Fargate デプロイが管理対象プラグインバケットに自動設定（設定不要）: バケットの以前の名前 `mysql-dsql-migrator-plugins-<account>-<region>` を指定し、アプリはそれを管理バケットとして読む: 新しいデプロイでは `mysql-dsql-migrator-plugins-<account>-<region>-an`、以前の名前のバケットがあるデプロイではそのバケット（上記の *管理バケットの所有権* セキュリティ注記を参照）。ローカルは未設定で上記 SQLite パスを使用。`DSQL_MIGRATOR_JOB_STATE_BUCKET` は Full Load のジョブスナップショットについて同じ役割。それ以外の名前は指定どおりに使用。どちらのバケットへのリクエストも、この ID 自身の AWS アカウントをバケットの想定所有者として指定するため、別のアカウントが所有するバケットは決して使用しない: アプリが使用できるバケットがなければ状態を保存も復元もせず、アプリがすべての画面の上にその拒否を表示し、アクティビティログに記録。 |
| `DSQL_MIGRATOR_FULL_LOAD_TABLE_PARALLELISM` | `4`（≤16） | 並行してロードするテーブル（または大きなテーブルの部分）の数（それぞれワーカープロセス 1 つ）。大規模な実行ではタスクの vCPU 数（最大 16）に設定。 |
| `DSQL_MIGRATOR_FULL_LOAD_BATCH_PARALLELISM` | `8`（≤32） | テーブル（または部分）あたりの処理中の `INSERT … ON CONFLICT` バッチ数の上限（その中で、読み取るキー範囲あたり最大 2、この値のほうが小さくない限り最低 4）、実行あたり最大 128: Aurora DSQL はテーブルの 1 つのキー範囲を進行中のバッチ数にかかわらず約 20,000 rows/s（2026 年 10 月、Aurora DSQL の 2026 年 11 月のストレージアップグレードより前の測定です。AWS によると、このアップグレードで書き込みスループットが上がります）で書き込むため、それ以上のバッチはコミットレイテンシと Aurora DSQL のコンピュートコストを増やすだけ。 |
| `DSQL_MIGRATOR_FULL_LOAD_BATCH_ROWS` | `2000`（≤3000） | バッチ書き込みあたりの行数。DSQL のトランザクションごとの 3000 行制限で上限。 |
| `DSQL_MIGRATOR_FULL_LOAD_PREFETCH` | `1`（オン） | 先読み prefetch キュー（リーダースレッドが bounded キューを満たす間に書き込みが進行）。オンのままに。A/B ベンチで pre-prefetch 経路を再現する場合のみ `0`。 |
| `DSQL_MIGRATOR_FULL_LOAD_READER_SHARDS` | `0`（自動、≤32） | `FULL_LOAD_TABLE_PARALLELISM` が 1 より大きいとき、整数の先頭キー列を持つ大きなテーブルを読み書きする主キー区間の数: `0` = 推定 5,000,000 行から 2,500,000 行ごとに 1 区間、最大 32；`1` = オフ；`2`–`32` = その数ちょうど。PostgreSQL: 区間は 1 つのスナップショットを共有。MySQL: 1 つのリーダーセッションが 1 つのスナップショットから読む。別々のスナップショットで読む部分には、binlog の開始位置からの Full load + CDC で 2 以上を明示的に指定する必要がある。マニュアル §3.8 / §7.2 参照。 |
| `DSQL_MIGRATOR_FULL_LOAD_SHARD_MIN_ROWS` | `1000000` | 分割対象になる最小の推定行数（自動の場合はさらに 5,000,000 行が必要）；小さいテーブルは単一リーダー。 |
| `DSQL_MIGRATOR_VALIDATE_MAX_WORKERS` | `4`（≤32） | Validation で並行して比較するテーブル数。`1` = 逐次。 |
| `DSQL_MIGRATOR_LOG_LEVEL` | `INFO` | 起動時のログレベル。`DEBUG` は失敗イベントに stacktrace（コールスタックのみ）を追加。実行時に **Settings → Activity log**（*Log level*）からも変更可。 |
| `DSQL_MIGRATOR_ACTIVITY_LOG_STDOUT` | `false` | アクティビティログイベントを標準出力にもミラーリング（ECS では → CloudWatch、EC2 ホストでは → journald）。実行時に **Settings → Activity log**（ECS では *Mirror to CloudWatch Logs*、EC2 ホストでは *Mirror to the system journal*）から切り替え可。 |
| `BEDROCK_MODEL_ID` | `global.anthropic.claude-sonnet-5` | AI アシスト用の Bedrock モデル / 推論プロファイル ID。常に `global.*` プロファイル — 全ての商用リージョンから呼び出せます（`us.*` は us-east-1/us-east-2/us-west-2 でのみ解決）。 |
| `BEDROCK_REGION` | _(未設定)_ | Amazon Bedrock 呼び出し用のリージョン。 |

AI アシストは既定でオフです。UI からオンにできます。UI には設定済みのモデルに最小限の呼び出しを
行い（Bedrock がそのモデルを利用不可として拒否した場合、またはモデルの契約以外の理由で拒否した場合は
フォールバックモデルも試し、応答すると Connect が警告付きでそのモデルを選択します）、失敗時に対処
可能な原因を表示する **Verify AI access** プリフライトチェックもあります。
各モデルは AWS アカウントで 1 回有効化されている必要があります — AWS Marketplace の権限を持つ人が
モデルの契約（agreement）を承諾します（マニュアル
[第 2 章](../docs/manual/ja/02-evaluation-and-schema-conversion.md)）。
チューニングの詳細はマニュアル
[パフォーマンスとチューニング](../docs/manual/ja/07-performance-and-tuning.md) を参照。

> **注記** — CDC のスケーリングはここでは設定しません（自動で決定されます）。コネクタの各種パラメータ
> （テーブルごとのトピックパーティション数、シンクの `tasks.max`、MSK Connect の MCU）は
> cdc-stack デプロイ時にキャプチャ対象テーブル数から自動導出されます。高度な上書き
> （`DSQL_MIGRATOR_CDC_TOPIC_PARTITIONS` / `_SINK_TASKS_MAX` / `_MCU_COUNT`）については
> マニュアル [§7.2 — CDC](../docs/manual/ja/07-performance-and-tuning.md) を参照してください。

## 付録 — 自前のイメージをビルドする (ECS Fargate 専用; 制限されたネットワークのみ)

> [!NOTE]
> **これは ECS Fargate デプロイにのみ該当します** — 単一 EC2 ホストモードはソースから実行され、
> コンテナイメージを使用しないため、このセクションは一切不要です。
>
> **さらに Fargate デプロイでもほとんどはスキップします。** イメージは ECR Public に
> 公開されており、CloudFormation がデフォルトでそれを取得するため、何もビルドしません。
> ネットワークが ECR Public に到達できない場合にのみ、自前のイメージをビルドしてください
> （その結果を `ContainerImageUri` として渡します）。以下の Option A または B を選んで
> ください。どちらも ECR リポジトリを作成し、`deploy/Dockerfile` を `linux/amd64` 向けに
> ビルドし、ECR にプッシュして、イメージ URI を出力します。

### Option A — ローカルビルド (Docker 互換のランタイムが必要)

```bash
export AWS_REGION=us-east-1
# タグはデフォルトでプロジェクトバージョン:
deploy/build_and_push.sh
# または明示的なタグを固定:
deploy/build_and_push.sh 0.1.0
```

<!-- markdownlint-disable-next-line -->
実行中の `docker` デーモンが必要です（Docker Desktop、または `brew install colima
docker && colima start`）。

### Option B — AWS CodeBuild でのクラウドビルド (ローカル Docker 不要)

ビルドインフラを一度デプロイし（ECR リポジトリ + S3 ソースバケット + CodeBuild
プロジェクト）、次にヘルパーを実行してソースを zip し、アップロードし、ビルドを開始します:

```bash
export AWS_REGION=us-east-1

# 一度だけ: ビルドインフラをプロビジョニング。
aws cloudformation deploy \
  --template-file deploy/codebuild.yaml \
  --stack-name mysql-dsql-migrator-build \
  --capabilities CAPABILITY_IAM \
  --region "$AWS_REGION"

# 各ビルド: ソースを zip + アップロードし、CodeBuild を実行し、待機し、イメージ URI を出力。
# タグはデフォルトでプロジェクトバージョン:
deploy/build_in_codebuild.sh
# または明示的なタグを固定:
deploy/build_in_codebuild.sh 0.1.0
```

CodeBuild はマネージドな（特権付きの）環境で Docker を実行するため、ご自身のマシンには
AWS CLI だけがあれば済みます。イメージは `linux/amd64` 向けにビルドされ、同じ ECR
リポジトリにプッシュされます。

> [!TIP]
> デプロイの再現性のため、リリースごとにイミュータブルなタグ（またはイメージダイジェスト）
> を使用してください。
