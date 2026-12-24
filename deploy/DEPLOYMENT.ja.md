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
  VPC 内の単一タスク **ECS Fargate** サービスが **HTTPS ALB** の背後で動作し、イメージは **ECR**
  から取得するため、データ経路は AWS 内にとどまります（ノート PC を経由しません）。ALB は既定で
  **`internal`** で、**Cognito**（OIDC）ログインは公開時のみ使う opt-in の追加機能です。
- **[単一 EC2 ホストで実行](#単一-ec2-ホストで実行-ソースからlambda-free)** — アプリを
  **ソースから**（`git` + `uv` + **systemd** サービス）実行し、**SSM ポートフォワード**で接続します
  （ALB もインバウンドルールもなし）。状態は保持型 EBS ボリューム、CDC は**インプロセスで**シード
  （オフセットシーダー Lambda なし）。アカウントが**コンテナ/ECR** や **AWS Lambda** を使えない場合。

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

コマンド 1 つでスタックを作成します。このリポジトリの v0.1.603 以降のチェックアウトで実行してください。

```bash
uv run dsql-migration-toolkit deploy --dsql "<クラスター ARN>" --source "<RDS 識別子>"
```

残りの値は、この 2 つからすべて見つけます。それぞれの値とその出どころ、作成するリソースを先に表示し、何かを
作成する前に確認を求めます。デプロイは数分で終わり、最後にアプリの URL を表示します。イメージは
**ECR Public** に公開されたものを取得するため、ビルドは不要です。

### 1. 前提条件

- **このリポジトリと [`uv`](https://docs.astral.sh/uv/)** — コマンドを実行するマシンに必要です。
- **AWS 認証情報** — CloudFormation でスタックのリソース（IAM ロール、ECS、ALB、セキュリティグループ、
  Secrets Manager シークレット、CloudWatch Logs、公開アクセスでは Cognito）を作成し、ツールの S3 バケットを
  作成し、RDS、VPC、Aurora DSQL、ACM のリソースを読み取れる権限が必要です。自己署名のテスト証明書を使う場合は、
  ACM へインポートする権限と `openssl` も必要です。
- **ソースと同じリージョンの Aurora DSQL クラスター**
- **このアカウントが所有する VPC** — ソースに到達でき、2 つのアベイラビリティーゾーンのサブネットから
  インターネットへ出られる必要があります。指定しなければソースの VPC を使います。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 2. app-stack のデプロイ

`--dsql` にはクラスターの ARN、エンドポイント、識別子のいずれかを、`--source` には RDS または Aurora の
インスタンスかクラスターの識別子またはエンドポイントを指定します。ソースが RDS にない場合は、場所を直接
指定してください。

```bash
uv run dsql-migration-toolkit deploy --dsql "<クラスター ARN>" \
  --vpc-id "<VPC ID>" --source-cidr 10.20.0.0/16 --source-port 3306
```

**自動で見つける値**

| 値 | どこから見つけるか | 自分で決めるには |
| --- | --- | --- |
| リージョン | クラスターの ARN またはエンドポイント | クラスターの識別子だけを渡すときは `--region`（なければプロファイルのリージョン） |
| VPC、ソースのセキュリティグループとポート | ソースデータベース | `--source` の代わりに `--vpc-id`、`--source-cidr`、`--source-port` |
| 2 つのアベイラビリティーゾーンのサブネット | VPC のルートテーブル。外部へ出られるプライベートサブネットを使い、なければパブリックサブネットを使ってタスクにパブリック IP を付けます。プライベートサブネットがあっても、アドレス不足などで使えないときは先に確認します | `--subnets`、`--alb-subnets` |
| アプリを開ける範囲 | `internal` の ALB。VPC 自身のアドレス範囲にだけ開きます | `--allow-cidr`、`--public` |

**確認を求めること**

- **HTTPS 証明書。** `--certificate` で ACM 証明書を指定するか `--self-signed` を付ければ、尋ねません。どちらも
  なければ、ブラウザが警告する自己署名の**テスト**証明書を提案し、以前に作成したものがあれば再利用します。
- **どれを使うか。** 同等ではない候補が複数あるときは、一覧を表示して選んでもらいます。黙って選ぶことは
  ありません。
- **実行してよいか。** 変更内容を表示したあと、最後に確認します。

**よく使うオプション**（すべての一覧は `deploy --help`）

| オプション | 動作 |
| --- | --- |
| `--dry-run` | 値と変更内容を表示するだけで、何も適用しません。ツールの S3 バケットと、その中のテンプレートは残ることがあります。 |
| `--allow-cidr 10.0.0.0/8` | アプリを開けるアドレス範囲を 1 つ指定します。VPN や Direct Connect で接続する場合は、その範囲を指定してください。 |
| `--ai` | [AI アシスト](REFERENCE.ja.md#ai-支援変換の有効化-オプション) を有効にします。 |
| `--set ContainerCpu=4096 --set ContainerMemory=8192` | その他の [テンプレートパラメータ](REFERENCE.ja.md#パラメータリファレンス) を設定します。この例は、実運用の Full Load 向けの [タスクサイズ](REFERENCE.ja.md#タスクのサイジング--containercpu--containermemory) です。 |
| `--stack-name` | デフォルトは `dsql-migration-toolkit`。小文字で、最大 28 文字。 |
| `--profile` | 使用する AWS プロファイル。 |

#### アプリを開く

ALB はデフォルトで `internal` なので、表示された URL は VPC 内から、または `--allow-cidr` に指定した範囲の VPN や
Direct Connect 経由で開いてください。ソースは、アプリのサブネットからの接続をソースのポートで受け付ける必要が
あります。このコマンドはソースのセキュリティグループを変更しません。

ツールは **Connect** 画面から始まり、ソースの認証情報はそこで入力します。その後は
[**ユーザーマニュアル**](../docs/manual/ja/README.md) に従ってください（[セットアップ](../docs/manual/ja/01-setup.md)
から）。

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
- デプロイ済みのスタックは、internal と公開を切り替えられません。新しい `--stack-name` でもう 1 つデプロイして
  ください。

#### オプションをファイルに保存する

`--config` なしで初めてデプロイすると、そのときの入力を `./deploy.toml` に保存します（ファイルがすでにあれば
そのまま残します）。シークレットは含まれず、git の対象からも外れています。自分で書く場合もオプション名をそのまま
使い、テンプレートパラメータは `[set]` に入れます。

```toml
dsql = "arn:aws:dsql:us-east-1:123456789012:cluster/f0a1b2c3d4e5f6a7b8c9d0e1f2"
source = "my-aurora-cluster"
self-signed = true
allow-cidr = "10.0.0.0/8"

[set]
ContainerCpu = 4096
ContainerMemory = 8192
```

```bash
uv run dsql-migration-toolkit deploy --config deploy.toml
```

ファイルは指定したときだけ読み込まれ、コマンドラインのオプションがファイルより優先されます。

#### スクリプトや AI エージェントから実行する

`--yes` が代わりに答えるのは、最後の実行確認だけです。ほかに尋ねる必要が生じたときは停止し、候補と指定すべき
オプションを示します。そのため、`--certificate` か `--self-signed` を一緒に指定してください。終了コードは、成功
（dry run を含む）が 0、失敗が 1、コマンドラインの誤りが 2 です。

AI コーディングエージェントに長いプロンプトは不要です。まず `deploy --dry-run` を実行して結果を見せ、同意を得て
からデプロイするように指示してください。

#### デプロイした後

```bash
uv run dsql-migration-toolkit status
uv run dsql-migration-toolkit deploy
uv run dsql-migration-toolkit destroy
```

`status` はスタックの状態、イメージ、URL を表示します。`deploy` をもう一度実行すると
[更新](#新しいイメージバージョンへの更新) し、`destroy` はスタックを [削除](#teardown) します。`--stack-name` と
`--region` を指定しなければ、デフォルトのスタック名とプロファイルのリージョンを使います。

同じテンプレートを Console や AWS CLI から自分でデプロイするには、[手動でデプロイする](REFERENCE.ja.md#手動でデプロイする-console-または-aws-cli)を参照してください。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 新しいイメージバージョンへの更新

チェックアウトを最新にして、`deploy` をもう一度実行します。

```bash
git pull
uv run dsql-migration-toolkit deploy
```

イメージはチェックアウトのバージョンに変わります。指定しなかったパラメータは現在の値のままなので、`--dsql` と
`--source` は不要です。変更内容を表示し、置き換えや削除になるものに印を付けてから、確認を求めます。`--yes` を
付けた場合、サインインユーザーやロードバランサーを置き換えたり削除したりする更新は、適用せずに停止します。
EC2 ホストを置き換える更新は成功しないため、常に拒否します ([単一 EC2 ホスト](#単一-ec2-ホストで実行-ソースからlambda-free)を参照)。
**実行中のジョブを先に終えるか停止してください。** 更新でアプリが再起動することがあります。

設定を変えるときは、`deploy --set ContainerCpu=4096 --set ContainerMemory=8192` のように変えるものだけを指定します。
自前のイメージで動いているスタックは、`--set ContainerImageUri=<イメージ URI>` で別のイメージを指定するまで、
そのイメージを使い続けます。

このガイドの以前のバージョンで作成したアプリスタックの名前は `mysql-dsql-migrator`(シングル EC2
ホストでは `mysql-dsql-migrator-ec2`)のままです: CloudFormation はスタック名を変更できません。
更新と解体のコマンドでは、ご自身のスタック名を使ってください。

コントロールプレーンは 1 つのタスクなので、短い中断は正常です。データ、Aurora DSQL クラスター、CDC インフラは
そのままで、同じブラウザで開き直すと元のステップに戻ります。データベースの認証情報だけは Connect で入力し直して
ください。以前のバージョンに戻す前に、[更新後に残るものとロールバック](REFERENCE.ja.md#手動での更新残るものロールバック)を確認してください。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### AI アシストを有効にする (オプション)

```bash
uv run dsql-migration-toolkit deploy --ai
```

AI アシストは、ご自身の AWS 認証情報を使って Amazon Bedrock だけで動作します。AWS Marketplace の権限を持つ人が
モデルの契約をアカウントごとに 1 回承諾したら、アプリで AI を有効にし、**Verify AI access** を実行します。モデルの
一覧と承諾の手順は[リファレンス](REFERENCE.ja.md#ai-支援変換の有効化-オプション)にあります。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### Teardown

残って課金され続けるものがないように、次の順序で削除します。

1. **CDC インフラ** (デプロイした場合)。最もコストがかかります。アプリが動いている間に、**Start over (右上) →
   Delete all CDC infrastructure** で削除します (15–25 分)。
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
| サービスが `runningCount=1` に達しない | イメージの取得に失敗（`ContainerImageUri`、実行ロール、ECR egress/VPC エンドポイントを確認）— ECS サービスイベントを参照。 |
| タスクがイメージの取得で停止 / egress なし（プライベートサブネット、NAT なし） | NAT ゲートウェイまたは VPC エンドポイント（ecr.api, ecr.dkr, S3 gateway, logs, secretsmanager, sts）を追加するか、テストではパブリックサブネットの `ServiceSubnetIds` に `AssignPublicIp=ENABLED` を設定。 |
| タスクが `exec format error` で停止 | イメージのアーキテクチャ不一致。`build_and_push.sh` はタスクのデフォルト X86_64 に合わせて `linux/amd64` をビルドします。タスクが ARM64/Graviton で動作する場合にのみ `IMAGE_PLATFORM=linux/arm64` を設定。 |
| ビルド時に `docker: command not found` | ローカルのコンテナランタイムがない。インストールする（Option A: `brew install colima docker && colima start`）か、Option B（CodeBuild）でローカル Docker なしにクラウドでビルド。 |
| ターゲットグループが unhealthy / 502 | アプリが `0.0.0.0:AppPort` でリッスンしていない、またはヘルスチェックパス `/` が失敗している — コンテナログを確認。 |
| ALB からの 504 / タイムアウト | タスク SG が ALB SG からのインバウンドを許可していない、またはタスクが egress のないサブネットにある。 |
| Cognito リダイレクトループ / 401 | `AppDomainName` は証明書および Cognito コールバック `https://AppDomainName/oauth2/idpresponse` と一致する必要がある。ユーザーが未作成/未確認。 |
| アプリがソース DB に到達できない | ソース DB の SG がタスク SG から `SourceDbPort` のインバウンドを許可する必要がある。`SourceDbSecurityGroupId`/`SourceDbCidr` を確認。 |
| DSQL 認証エラー | `DsqlClusterArn` のスコープ、リージョン（`DSQL_MIGRATOR_AWS_REGION`）、タスクロールの `dsql:DbConnect`。 |
| AI オン時の Bedrock エラー | `BedrockModelArns` のスコープ、アカウントでのモデル有効化（契約の承諾、[リファレンス](REFERENCE.ja.md#ai-支援変換の有効化-オプション)）、Bedrock エンドポイントへの egress。 |
| AI の応答が *the configured model is not enabled for this AWS account yet* で拒否される（最初は Verify AI access が合格していた場合がある） | モデルの 1 回限りの AWS Marketplace の契約が承諾されていません。バックグラウンドのサブスクリプションを試行している間は最初の呼び出しが成功しましたが、タスクロールが（設計上）サブスクライブできないため失敗しました。AWS Marketplace の権限を持つ人が契約を承諾し（Bedrock コンソール、または `list-foundation-model-agreement-offers` + `create-foundation-model-agreement`、[リファレンス](REFERENCE.ja.md#ai-支援変換の有効化-オプション)）、約 2 分待ってから Verify AI access を再実行してください。タスクロールの変更は不要です。 |
| 失敗の診断にさらに詳細が必要 | **Settings → Activity log**（サイドバーのフッターの歯車）でログレベルを `DEBUG` に設定して、アクティビティログの失敗イベントに Python スタックトレースを追加。「Mirror to CloudWatch Logs」をトグルして耐久性のあるコピーを取得。再デプロイ不要。 |

---

<br>

## 単一 EC2 ホストで実行 (ソースから、Lambda-free)

**コンテナ/ECR や AWS Lambda を使えないアカウント**向けです。同じコントロールプレーンアプリが、
VPC 内の **EC2 ホスト 1 台でソースのまま**、**systemd サービス**として動作します — イメージビルドも
ECR も ALB もありません。UI には **SSM ポートフォワード**で接続します（ホストには
インバウンドルールがありません）。状態（Full Load ジョブ / セッション）は**保持型 EBS ボリューム**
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

- **このリポジトリ、[`uv`](https://docs.astral.sh/uv/)、AWS CLI と Session Manager プラグイン** — ご自身の
  マシンに必要です。UI はこのプラグインで開きます
  （[インストール手順](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html)）。
- **AWS 認証情報** — CloudFormation でスタックのリソース（IAM ロール、EC2 インスタンス、EBS ボリューム、
  セキュリティグループ、Secrets Manager シークレット）を作成し、ツールの S3 バケットを作成し、RDS、VPC、
  Aurora DSQL のリソースを読み取れる権限が必要です。
- **インターネットへ出られるサブネット** — ソースと同じ VPC（CDC を使う場合は MSK とも同じ VPC）に必要です。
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

このリポジトリの v0.1.603 以降のチェックアウトで実行してください。

```bash
uv run dsql-migration-toolkit deploy --target ec2 --dsql "<クラスター ARN>" --source "<RDS 識別子>"
```

動作は [ECS Fargate のデプロイ](#2-app-stack-のデプロイ) と同じです。リージョン、VPC、セキュリティグループ、
ポートを見つけ、値と変更内容を表示し、何かを作成する前に確認を求めます。違いは次のとおりです。

- サブネットは 1 つだけ選びます。外部へ出られるプライベートサブネットを使い、なければホストにパブリック IP を
  付けるパブリックサブネットを使います。別のサブネットは `--subnets` で指定します。
- ロードバランサーがないため、証明書、`--public`、`--allow-cidr` もありません。
- デフォルトのスタック名は `dsql-migration-toolkit-ec2` です。`status` と `destroy` には `--stack-name` でこの
  名前を指定してください。
- 自分で用意した tarball を実行するには `--set SourceMode=s3 --set SourceS3Uri=s3://<bucket>/<key>` を、CDC で
  ホストから MSK への egress を絞るには `--set MskEgressCidr=<CIDR>` を使います。

最後に、[UI を開く](#4-ui-に接続する-ssm-ポートフォワード) ためのポートフォワードコマンドを表示します。
初回起動は約 3〜4 分かかります: ホストが 443 経由で Python 3.12 と wheel をインストールし、
`uv sync --extra cdc-external`（インプロセスシードに必要な `kafka-python` と MSK IAM 署名機を含む）
を実行してからサービスを開始します。進捗はホストの `/var/log/dsql-migrator-userdata.log` にあります
（root だけが読めるので `sudo` で見てください）。

`--set` に使うパラメータと、Console や AWS CLI からのデプロイは[リファレンス](REFERENCE.ja.md#パラメータと手動デプロイ)にあります。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 3. ホストの更新

変えるものだけを指定して、`deploy` をもう一度実行します。ほかの値はそのままです。

```bash
uv run dsql-migration-toolkit deploy --target ec2 --set InstanceType=t3.xlarge
```

- **アプリを新しいバージョンにはしません。** ホストは最初の起動時にだけアプリをインストールします。新しい
  バージョンにするには、別の `--stack-name` で新しいスタックをデプロイし (このホストに保存されたセッションは
  引き継がれません)、このスタックを `destroy` で削除します。
- **ホストを置き換えることになる更新は、適用前に停止します。** AWS が新しい Amazon Linux イメージを公開した後の
  更新がこれに当たります。新しいホストが状態ボリュームを接続できないためです。
- **一部の設定はホスト側でも変更が必要です。** [更新で変わるもの](REFERENCE.ja.md#更新がホストで変えるもの)を参照してください。
- **実行中のジョブを先に終えるか停止してください。** 更新でホストが再起動することがあります。

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 4. UI に接続する (SSM ポートフォワード)

`deploy` は終了時に、すぐ実行できるポートフォワードコマンドを表示し、
`status --stack-name dsql-migration-toolkit-ec2` がそれをもう一度表示します。手動の場合は、スタック出力の `HostInstanceId` と、同じ
コマンドである `SsmPortForwardCommand` を使います:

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

### 5. Teardown

CDC インフラをデプロイした場合は、**ホストが動いている間に**先に削除します: **Start over (右上) → Delete all
CDC infrastructure**。その後:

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
| 自前のイメージのビルド | [付録 — 自前のイメージをビルドする (ECS Fargate 専用; 制限されたネットワークのみ)](REFERENCE.ja.md#付録--自前のイメージをビルドする-ecs-fargate-専用-制限されたネットワークのみ) |
