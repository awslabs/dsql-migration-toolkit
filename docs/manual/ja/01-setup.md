# 1. セットアップ

[ユーザーマニュアル](README.md) › 1. セットアップ

_言語: [English](../en/01-setup.md) | [한국어](../ko/01-setup.md) | **日本語**_

この章では、ツールを起動してブラウザで開き、ソースデータベースと Aurora DSQL クラスターに接続します。

すでにブラウザでツールを開いている場合は、[§1.5](#15-ソースとターゲットへの接続) に進んでください。まず試してみたい場合は、ローカルで実行します ([§1.2](#12-ツールをローカルで実行する))。

どこで実行しても、ツールの機能と画面は同じです。次の表で、3 つの実行場所を比較します。

| 実行場所 | 向いている用途 | 開き方 | 状態の保存先 |
|---|---|---|---|
| **[ローカル](#12-ツールをローカルで実行する)** | 評価と、比較的小規模な移行 | `http://127.0.0.1:8080` | 自分のマシン上のファイル |
| **[ECS Fargate](#13-ツールを-aws-上で実行する-ecs-fargate)** | 本番の移行。通常はこれを選びます。 | `http://localhost:8080`。Session Manager 経由で開きます。オプションでロードバランサーも使えます。 | Amazon S3。タスクが置き換わっても残ります。 |
| **[単一の EC2 ホスト](#14-単一-ec2-ホストで実行する-ソースから)** | コンテナまたは Amazon ECR を使えないアカウントの場合 | `http://localhost:8080`。Session Manager 経由で開きます。 | EBS ボリューム。ホストを置き換えても残ります。 |

**トピック**

- [1.1 前提条件](#11-前提条件)
- [1.2 ツールをローカルで実行する](#12-ツールをローカルで実行する)
- [1.3 ツールを AWS 上で実行する (ECS Fargate)](#13-ツールを-aws-上で実行する-ecs-fargate)
- [1.4 単一 EC2 ホストで実行する (ソースから)](#14-単一-ec2-ホストで実行する-ソースから)
- [1.5 ソースとターゲットへの接続](#15-ソースとターゲットへの接続)
- [1.6 CDC のためのソース準備](#16-cdc-のためのソース準備)

## 1.1 前提条件

### ソースデータベース

ツールからネットワーク経由で接続できる、Amazon RDS または Aurora のデータベースが必要です。次のバージョンは、移行の全工程を通してテスト済みです。

| ソース | バージョン |
|---|---|
| RDS for MySQL | 5.7、8.0、8.4 |
| Aurora MySQL | 5.7 (バージョン 2)、8.0 (バージョン 3)、8.4 |
| RDS for PostgreSQL、Aurora PostgreSQL | 13 から 18 |

- MySQL 5.7 は標準サポートが終了しているため、RDS 延長サポートの料金がかかることがあります。
- PostgreSQL のほかのメジャーバージョンも、ツールは拒否しません。ただし、テストはしていません。

CDC を使わない場合、**ソースのユーザーに必要なのは読み取り権限だけです。** PostgreSQL のテーブルに行レベルセキュリティが設定されている場合は、そのユーザーがすべての行を読み取れることも必要です ([第 0 章](00-before-you-begin.md))。

CDC を使う場合、ツールはソースで次の文も実行します。

- **MySQL の Full load + CDC で、`gtid_mode` が `ON` でない場合:** `FLUSH BINARY LOGS` を 1 回実行します。`RELOAD` 権限が必要です。データは書き込まず、テーブルもロックしません。
- **PostgreSQL の CDC:** 論理レプリケーションスロットと、移行するテーブルだけを含む publication を作成します。どちらも、CDC インフラを削除するときに削除します。
- **PostgreSQL の CDC で、必要な場合のみ:** キーを変更したテーブルに `REPLICA IDENTITY FULL` を設定します。また、Full Load の後に選択したテーブルを publication に追加します。

### ターゲットクラスター

Aurora DSQL クラスターが必要です。ツールはクラスターを作成しません。作成方法は、[Aurora DSQL の開始方法](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/getting-started.html) を参照してください。

- **リージョン。** ソース、クラスター、ツールは、同じ AWS リージョンに置く必要があります。クロスリージョンの移行はサポートしていません。
- **アクセス。** Aurora DSQL にパスワードはありません。ツールは、AWS アイデンティティから作成した有効期間の短いトークンでサインインします。そのため、このアイデンティティには、クラスターへの接続を許可しておく必要があります。
- **バージョン。** 一般提供 (GA) バージョンの `MVR.2025.1` (PostgreSQL 16) を使ってください。

> [!WARNING]
> PostgreSQL 18 のプレビュー (`MVR.2026.1`) は試用だけにとどめ、移行先にはしないでください。このプレビューは、エフェメラルクラスターでしか動作しません。エフェメラルクラスターにはバックアップもポイントインタイムリカバリもなく、クラスターとデータは 7 日以内に削除されます。

### ローカルで実行する場合

- Python 3.10 以降と [`uv`](https://docs.astral.sh/uv/)。
- 自分のマシンから、ソースと Aurora DSQL の両方に接続できるネットワーク。ソースがプライベートサブネットにある場合は、VPN または SSM のポートフォワードが必要です。
- AWS 認証情報。環境変数、`~/.aws`、名前付きプロファイルのいずれかに設定します。必要な権限は次の表のとおりです。

| 権限 | 用途 |
|---|---|
| `dsql:DbConnectAdmin` | 既定のユーザーである `admin` として Aurora DSQL に接続する |
| `dsql:DbConnect` | ほかのデータベースユーザーとして Aurora DSQL に接続する |
| `dsql:GetCluster` | クラスターの名前を表示する。CDC インフラをデプロイする |
| `secretsmanager:GetSecretValue`、`rds:DescribeDBInstances`、`rds:DescribeDBClusters` | ソースのユーザー名とパスワードを AWS Secrets Manager から読み取る (任意)。RDS または Aurora のエンドポイントでは、3 つとも必要です。`localhost` のトンネルでは、最初の 1 つだけが必要です。 |
| `bedrock:InvokeModel` と `bedrock:InvokeModelWithResponseStream` | AI アシストを使う (任意)。両方とも必要です。 |
| [FAQ の Q29](11-customer-faq.md#f-切り替えロールバック運用) にある CDC 用の権限 | CDC インフラをデプロイ、開始、削除する。CDC を使う移行にだけ必要です。 |

### AWS 上で実行する場合

デプロイガイドの前提条件を参照してください。[ECS Fargate](../../../deploy/DEPLOYMENT.ja.md#1-前提条件) と [単一の EC2 ホスト](../../../deploy/DEPLOYMENT.ja.md#単一-ec2-ホストで実行-ソースから) で異なります。

## 1.2 ツールをローカルで実行する

すべてのデータが自分のマシンとそのネットワークを通ります。そのため、評価や比較的小規模な移行に使ってください。

**ツールをローカルで実行するには**

1. リポジトリを取得し、依存関係をインストールします。

   ```bash
   git clone --filter=blob:none https://github.com/awslabs/dsql-migration-toolkit.git
   cd dsql-migration-toolkit
   uv sync
   ```

2. Web UI を起動します。

   ```bash
   uv run dsql-migration-toolkit ui
   ```

3. ブラウザで `http://127.0.0.1:8080` を開きます。最初に **Connect** 画面が表示されます ([§1.5](#15-ソースとターゲットへの接続))。

ツールが応答するのは、`127.0.0.1` と `localhost` で開いたときだけです。**Invalid host header** と表示される場合は、リバースプロキシ経由など、別の名前で開いています。`DSQL_MIGRATOR_ALLOWED_HOSTS` にその名前を設定し、ツールを再起動してください。

### Connect フォームをファイルから入力する

接続情報を毎回入力したくない場合は、リポジトリのルートに `.env` という名前のファイルを作り、1 行に 1 つずつ `KEY=value` の形式で書きます。変更したら、ツールを再起動してください。

| 接続先 | キー |
|---|---|
| ソース | `DB_HOST`、`DB_PORT`、`DB_USER`、`DB_PASSWORD`、`DB_REQUIRE_TLS` (`true`) |
| Aurora DSQL | `TARGET_ENDPOINT`、`TARGET_REGION`、`TARGET_USERNAME` |

このファイルは Git の管理対象外です。パスワードが平文で入るため、ローカルでの作業だけに使ってください。**Password** フィールドは空で表示されます。空のままにすると、`DB_HOST` のホストに `DB_PASSWORD` を使います。

> [!TIP]
> 再起動の後も同じセッションに戻れるようにするには、`DSQL_MIGRATOR_STORAGE_SECRET` も一度設定しておきます。デプロイガイドの [ローカルで実行](../../../deploy/DEPLOYMENT.ja.md#ローカルで実行) を参照してください。

## 1.3 ツールを AWS 上で実行する (ECS Fargate)

コマンド 1 つで、ソースの VPC にツールをデプロイできます。ツールは 1 つの ECS Fargate タスクとして動作します。もう 1 つのコマンドで、自分のマシンからツールを開きます。すべてのオプション、更新、削除については、[デプロイガイド](../../../deploy/DEPLOYMENT.ja.md) を参照してください。

### デプロイする前に

- **自分のマシンに [Session Manager プラグイン](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html) をインストールしてください。** 既定では、AWS Systems Manager Session Manager 経由でアプリを開くため、VPN、ドメイン、証明書は不要です。代わりにロードバランサーを使う場合は、[アプリの開き方](../../../deploy/DEPLOYMENT.ja.md#最初に決めること-アプリの開き方) を参照してください。
- **自分のアカウントが所有する VPC とサブネットを使ってください。** AWS RAM で別のアカウントから共有されたサブネットはサポートしていません。共有サブネットを使うと、CDC がネットワークインターフェイスを作成するときに `AccessDenied` で失敗します。

### デプロイする

**ツールをデプロイするには**

1. リポジトリのクローン (v0.1.623 以降) で、次のコマンドを実行します。

   ```bash
   uv run dsql-migration-toolkit deploy --dsql "<クラスター ARN>" --source "<RDS 識別子>"
   ```

   リージョン、VPC、サブネット、セキュリティグループ、ポートは、コマンドが見つけます。使用する値と変更の内容は、すべて表示されます。`--dsql` や `--source` を省くと、リージョンにあるものの一覧から選べます。

2. 変更を確認して承認します。承認するまで、何もデプロイされません。デプロイには数分かかります。

3. [ソースでアプリからの接続を許可します](../../../deploy/DEPLOYMENT.ja.md#ソースでアプリからの接続を許可する)。すでに許可されているかどうかはコマンドが表示し、足りなければルールを追加するコマンドも表示します。ソースのセキュリティグループは変更しません。

4. アプリを開き、[§1.5](#15-ソースとターゲットへの接続) に進みます。

   ```bash
   uv run dsql-migration-toolkit open
   ```

   アプリを使っている間は、このコマンドを実行したままにしてください。Full Load と CDC は AWS で動作するため、コマンドを止めても続きます。アプリに戻るには、もう一度実行します。

アプリを更新するには、クローンを最新にしてから `deploy` をもう一度実行します。`status` はアプリが動いているかどうかを表示し、`destroy` はアプリを削除します。

### アプリを開ける人を制限する

> [!IMPORTANT]
> アプリ自体にサインイン機能はありません。既定では、アプリのタスクに対する `ssm:StartSession` を IAM で許可されている人なら、誰でもアプリを開けます。アプリを使うだけの人には、[このポリシー](../../../deploy/DEPLOYMENT.ja.md#アプリを開ける人) を付与してください。これより広いポリシーでは、アプリのコンテナの root シェルも開けます。

| 目的 | 追加するオプション |
|---|---|
| VPN または Direct Connect 経由で、URL からアプリを開く | `--access load-balancer --allow-cidr <範囲>`。`--allow-cidr` を省くと、VPC 自身のアドレス範囲になります。範囲内にいる人なら、誰でもアプリを開けます。 |
| Amazon Cognito のサインインを付けて、インターネットから開く | `--public --certificate <ARN> --admin-email <メールアドレス>`。独自ドメインを使う場合は `--domain <名前>` も付けます。自分のネットワークに限定するには、`--allow-cidr` を追加します。 |
| プライベートロードバランサーで、サインインを必須にする | `--access load-balancer --set EnableCognitoAuth=true --admin-email <メールアドレス>`。ロードバランサーが Cognito を呼び出すため、そのサブネットには NAT ゲートウェイへのルートが必要です。 |

### 本番の移行に向けた設定

- **タスクはプライベートサブネットで実行してください。** NAT ゲートウェイを使えるサブネットが必要です。そのようなサブネットが見つかれば、コマンドが自動で選びます。見つからない場合は、パブリックサブネットを使い、タスクにパブリック IP アドレスを付けます。
- **アクティビティログを CloudWatch に残してください。** `--set EnableActivityLogCloudWatch=true` を付けます。**Settings → Activity log** のスイッチでもオンにできますが、アプリを再起動すると、デプロイ時の値に戻ります。
- **負荷に合わせて、タスクのサイズを決めてください。** [タスクのサイジング](../../../deploy/REFERENCE.ja.md#タスクのサイジング--containercpu--containermemory) を参照してください。

タスクが置き換わっても、作業内容は残ります。ただし、実行中の Full Load は中断されます。**Retry unfinished tables** を選択すると、完了していない各テーブルを最初からロードし直します ([§6.3](06-limitations.md#63-aws-にデプロイする場合の制限))。

## 1.4 単一 EC2 ホストで実行する (ソースから)

コンテナを使えないアカウント向けの方法です。ソースの VPC にある 1 台の EC2 ホストに、ツールをソースコードからインストールして実行します。アプリは、ECS Fargate と同じく Session Manager 経由で開きます。

自分のマシンに、[Session Manager プラグイン](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html) が必要です。ホストのサブネットは、インターネットに出られる必要があります。

**ツールを EC2 ホストにデプロイするには**

1. リポジトリのクローン (v0.1.623 以降) で、次のコマンドを実行します。

   ```bash
   uv run dsql-migration-toolkit deploy --target ec2 --dsql "<クラスター ARN>" --source "<RDS 識別子>"
   ```

2. 変更を確認して承認します。コマンドは、ホストがアプリをインストールするまで数分間待ちます。

3. まだ許可されていないと表示された場合は、[ソースでホストのサブネットからの接続を許可します](../../../deploy/DEPLOYMENT.ja.md#ソースでアプリからの接続を許可する)。

4. `uv run dsql-migration-toolkit open` を実行し、[§1.5](#15-ソースとターゲットへの接続) に進みます。アプリを使っている間は、実行したままにしてください。

ホストを更新または削除する方法は、[デプロイガイド](../../../deploy/DEPLOYMENT.ja.md#単一-ec2-ホストで実行-ソースから) を参照してください。

## 1.5 ソースとターゲットへの接続

ツールを開くと、**Connect** 画面が表示されます。ここで両方のデータベースの情報を入力し、それぞれの接続をテストします。

**接続するには**

1. **Source engine** で、**MySQL** または **PostgreSQL** を選択します。`--source` を付けて AWS にデプロイしたツールでは、そのソースのエンジン、ホスト、ポートが入力済みです。
2. **Source (RDS / Aurora)** の各フィールドに入力します。[ソースのフィールド](#ソースのフィールド) を参照してください。
3. (任意) **AWS profile (optional)** で、Aurora DSQL、Secrets Manager、Amazon Bedrock に使う AWS アイデンティティを選択します。このセクションは、ツールが AWS プロファイルを見つけた場合にだけ表示されます。後で別のプロファイルを選んだ場合は、画面に未テストと表示された接続をもう一度テストします。
4. **Test source connection** を選択します。テストに失敗した場合は、確認する点がメッセージに表示されます。ドライバーの元のメッセージは **Details** にあります。
5. **Target (Aurora DSQL)** の各フィールドに入力します。[ターゲットのフィールド](#ターゲットのフィールド) を参照してください。
6. **Test target connection** を選択します。
7. 両方のテストに成功したら、**Next: Evaluation** を選択します ([第 2 章](02-evaluation-and-schema-conversion.md))。ツールを再起動した後は、このボタンで作業中だったステップに戻れます。

Full load + CDC を使う予定なら、Full Load を開始する前にソースの準備も済ませてください ([§1.6](#16-cdc-のためのソース準備))。

### ソースのフィールド

| フィールド | 入力する内容 |
|---|---|
| **Host** | データベースのエンドポイント。CDC を使う場合は、ライターを指定します。 |
| **Port** | 既定値は、MySQL では `3306`、PostgreSQL では `5432` です。 |
| **Require TLS** | **オン:** TLS でのみ接続します。**オフ** (既定値): ソースが対応していれば TLS を使い、対応していなければ暗号化せずに接続します。サーバー証明書は検証しません。CDC には、次の Start CDC から適用されます。 |
| **Database** | **MySQL:** 空のままにすると、すべてのデータベースを評価します。1 つだけ指定することもできます。**PostgreSQL:** 移行するデータベースを 1 つ指定します。スキーマ名ではありません。空の場合は、ユーザーの既定のデータベースになります。 |
| **Authentication** | **Username & password** または **AWS Secrets Manager**。ソースのシークレットを指定してデプロイしたツールでは、後者が最初から選択されています。ソースの IAM 認証はサポートしていません。 |

**AWS Secrets Manager** を選んだ場合は、`username` と `password` を含むシークレットの ARN または名前を入力します。ホストとポートは、シークレットからは取得しません。ホストには、ツールが使う AWS アカウントにある RDS または Aurora の DB インスタンスかクラスターのエンドポイントを入力します。トンネルを使う場合は `localhost` も使えます。ツールは、シークレットのパスワードをほかの場所には送りません。別の AWS アカウントにあるソースや RDS Proxy を経由するソースなど、それ以外のソースでは、代わりにユーザー名とパスワードを入力してください。AWS にデプロイしたツールが読み取れるのは、スタックの `SourceSecretArn` パラメータに指定したシークレットだけです。このパラメータは、`--set SourceSecretArn=<シークレット ARN>` を付けてデプロイすると設定できます。

この画面に戻ると、**Password** フィールドは空です。ツールはパスワードをブラウザに送り返しません。ホスト、ポート、ユーザー名が同じなら、空のままでも、前に入力したパスワードを使います。

### ターゲットのフィールド

| フィールド | 入力する内容 |
|---|---|
| **Cluster endpoint** | Aurora DSQL クラスターのエンドポイント。AWS にデプロイしたツールは、デプロイ時に指定したクラスターにだけ接続できます。 |
| **AWS region** | エンドポイントから自動で入力されます。 |
| **Database** | 常に `postgres` です。変更できません。 |
| **Username** | 既定値は `admin` です。パスワードはありません。 |

ツールは、接続する前にクラスターの証明書とホスト名を検証します。ネットワークのプロキシが TLS トラフィックを検査している場合、接続テストは証明書のエラーで失敗します。プロキシの CA 証明書を含むファイルを [`SSL_CERT_FILE`](../../../deploy/REFERENCE.ja.md#環境変数) に指定し、ツールを再起動してください。

### 認証情報の取り扱い

入力した認証情報は、そのセッションの間だけメモリに保持されます。ディスク、ログ、レポート、ジョブの状態に書き込まれることはありません。再起動した後は、もう一度入力してください。

## 1.6 CDC のためのソース準備

この準備が必要なのは、CDC を使う移行だけです。**Full Load を開始する前に** 済ませてください。ツールは CDC を開始する前にほとんどの設定を確認し、足りないものを 1 つずつ示します。

RDS と Aurora では、サーバー変数をカスタム **パラメータグループ** で変更します。既定のパラメータグループは編集できないためです。binlog の保持期間は、ストアドプロシージャで設定します。

- [MySQL ソース](#mysql-ソース)
- [PostgreSQL ソース](#postgresql-ソース)

### MySQL ソース

**MySQL ソースを準備するには**

1. バイナリログを有効にします。
   - **RDS for MySQL:** 自動バックアップを有効にし、保持期間を 0 より大きくします。
   - **Aurora MySQL:** 手順 2 で有効になります。

2. 次のパラメータを設定します。Aurora MySQL では、DB *クラスター* パラメータグループを使います。

   | パラメータ | 値 | 補足 |
   |---|---|---|
   | `binlog_format` | `ROW` | Aurora MySQL の既定値は `OFF` です。 |
   | `binlog_row_image` | `FULL` | これが既定値です。変更されていないことを確認してください。 |
   | `binlog_row_value_options` | 空 | MySQL 8.0 以降。`PARTIAL_JSON` を設定すると、JSON の部分更新が記録されます。CDC は部分更新を適用できません。 |

3. 変更を反映します。
   - **別のパラメータグループをアタッチした場合:** ソースを再起動します。Aurora MySQL では、ライターを再起動します。
   - **Aurora MySQL で `binlog_format` を変更した場合:** ライターを再起動します。
   - **`binlog_row_value_options` を空にした場合:** ソースを再起動するか、アプリケーションの接続プールの接続をすべて張り直します。変更前から開いている接続は、JSON の部分更新を記録し続けます。CDC では、その更新がエラーなしで失われます。

4. バイナリログを 7 日間保持します。

   ```sql
   CALL mysql.rds_set_configuration('binlog retention hours', 168);
   ```

   [binlog の保持期間を選ぶ](#binlog-の保持期間を選ぶ) を参照してください。

5. 移行専用のユーザーを作成します。管理者ユーザーは使わないでください。

   ```sql
   CREATE USER 'migrator'@'%' IDENTIFIED BY '<password>';
   GRANT SELECT, REPLICATION CLIENT, REPLICATION SLAVE, RELOAD, LOCK TABLES
     ON *.* TO 'migrator'@'%';
   ```

   MySQL 8.0.19 以降で、アプリケーションが XA トランザクションを使っている場合は、`XA_RECOVER_ADMIN` も付与します。

6. (推奨) GTID を使うかどうかを、この時点で決めます。[GTID を使うかどうかを決める](#gtid-を使うかどうかを決める) を参照してください。

手順 1 と 2 の設定に誤りがあると、CDC を開始できません。ユーザーに `SELECT`、`REPLICATION CLIENT`、`REPLICATION SLAVE` のいずれかがない場合も同じです。

#### binlog の保持期間を選ぶ

CDC は、Full Load が記録した位置から始まります。この位置を **ウォーターマーク** と呼びます。CDC を開始する時点で、この位置のバイナリログがソースに残っている必要があります。保持期間を設定しない場合、Aurora MySQL は通常 1 日以内にログを削除し、RDS for MySQL はログを保持しません。

- **必要な長さ。** Full Load、CDC インフラのデプロイ (通常は 2–5 分ですが、20 分を見込んでください)、CDC が追いつくまでの時間を、すべてカバーする期間にします。
- **最大値。** RDS for MySQL では 168 時間 (7 日)、Aurora MySQL では 2160 時間 (90 日) です。
- **ツールは警告するだけです。** 警告が出るのは、保持期間が未設定の場合と、24 時間未満の場合です。Full Load にかかる時間は、ツールにはわかりません。
- **ソースのストレージ使用量に注意してください。** 切り替えの後は、保持期間を再び短くします。

#### GTID を使うかどうかを決める

`gtid_mode` は Full Load の前に設定し、切り替えまで変更しないでください。後から `ON` にすると、それより前に記録した開始位置からは CDC を開始できません。最後の実行が `ON` にする前だった CDC インフラでも、CDC を開始できません ([§6.2](06-limitations.md#mysql-の-gtid_mode))。

- **`gtid_mode=ON` の場合 (推奨):** バイナリログファイルの異なるレプリカにフェイルオーバーしても、CDC を続けられます。`enforce_gtid_consistency=ON` も設定してください。
- **それ以外の値の場合:** CDC は動作します。ただし、Full load + CDC の実行では `FLUSH BINARY LOGS` を 1 回実行するため、`RELOAD` 権限が必要です ([§3.5](03-full-load.md#35-ウォーターマーク--cdc-への橋渡し))。
- **enhanced binlog を使う Aurora MySQL の場合:** Full load + CDC の実行には、`gtid_mode=ON` が必要です。`ON` にしない場合は、enhanced binlog を無効にしてください。どちらの変更でも、ライターの再起動が必要です。

### PostgreSQL ソース

**PostgreSQL ソースを準備するには**

1. カスタムパラメータグループで、`rds.logical_replication` を `1` に設定します。Aurora PostgreSQL では、DB *クラスター* パラメータグループを使います。

2. ソースを再起動します。Aurora PostgreSQL では、ライターを再起動します。再起動すると、`SHOW wal_level;` が `logical` を返します。

3. 移行専用のユーザーを作成します。管理者ユーザーは使わないでください。次の権限が必要です。
   - レプリケーションスロットを作成する権限。`GRANT rds_replication TO migrator;` で付与します。
   - 移行するすべてのテーブルに対する `SELECT`。
   - データベースに対する `CREATE` と、移行するテーブルの所有権。PostgreSQL で publication を作成するには、両方が必要です。テーブルの所有者でなくても、所有するロールのメンバーであれば十分です。

   ソースの `scram_iterations` が 100,000 を超える場合は、値を下げてからユーザーのパスワードを設定します。そうしないと、CDC はログインできません。PostgreSQL の既定値は 4,096 です。

4. 移行するすべてのテーブルに、使用可能な `REPLICA IDENTITY` があることを確認します。[REPLICA IDENTITY を確認する](#replica-identity-を確認する) を参照してください。

5. **Connect** 画面では、ライターのエンドポイントを使います。スタンバイは CDC に使えません。

どれか 1 つでも欠けていると、CDC を使う移行は先に進めません。ソースには、空いているレプリケーションスロットと WAL sender も必要です。空きがない場合、ツールは警告します。`max_replication_slots` または `max_wal_senders` が 0 の場合は、処理を止めます。どちらのパラメータも、変更には再起動が必要です。

#### REPLICA IDENTITY を確認する

PostgreSQL が `UPDATE` と `DELETE` を複製するには、`REPLICA IDENTITY` が必要です。通常の主キーを持つテーブルなら、既定の設定のままで動作します。パーティション化されたテーブルでは、すべてのパーティションに必要です。使用可能な設定は次の表のとおりです。

| 設定 | 使用できる条件 |
|---|---|
| `DEFAULT` | `DEFERRABLE` ではない有効な主キーがある。 |
| `USING INDEX` | 指定した一意インデックスが有効である。 |
| `FULL` | どのテーブルでも使用できる。ただし、PostgreSQL 18 で生成列を持つテーブルは例外。 |

設定を変更するには、`ALTER TABLE <table> REPLICA IDENTITY FULL;` を実行します。使用可能な設定のないテーブルがあると、Full Load は、ソースに変更を加える前に停止します。そのまま続けると、そのテーブルに対する `UPDATE` と `DELETE` が、ソースですべて失敗するようになるためです。

#### レプリケーションスロットを監視する

PostgreSQL では、保持期間を設定する必要はありません。Full load + CDC では、ツールが Full Load の開始時にレプリケーションスロットを作成し、CDC に必要な WAL をこのスロットが保持します。`max_slot_wal_keep_size` が `-1` でない場合は、保持できる WAL の量がこの値で制限されるため、ツールが警告します。

> [!WARNING]
> どこからも読み取られないスロットには WAL がたまり続け、ソースのディスクがいっぱいになることがあります。Full Load から切り替えまで、ソースの空きストレージを監視してください。

CDC インフラをデプロイしていなくても、Full Load はスロットを作成します。CDC に進まない場合は、スロットを削除してください。

- **最初からやり直す場合:** **Start over** を選択します。ダイアログで、スロットと publication を削除できます。
- **セッションを残して Full load only で進める場合:** Data Migration ページに表示される文を、ソースで実行します。

ツールに `wal_status='lost'` と表示された場合は、PostgreSQL がスロットを無効化しており、Start CDC はブロックされます。Full load + CDC では、次の手順で復旧します。

1. スタックのコネクタを以前に開始したことがある場合は、**Delete CDC infrastructure** を選択し、CDC インフラをデプロイし直します。
2. **Drop & reload** で Full Load を再実行します。

それ以外の場合は、[§4.3](04-cdc-and-dsql-constraints.md) を参照してください。

---

| ← 前へ | 次へ → |
| :--- | ---: |
| [0. はじめる前に](00-before-you-begin.md) | [2. Evaluation と Schema Conversion](02-evaluation-and-schema-conversion.md) |
