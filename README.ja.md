# Aurora DSQL Migration Toolkit

_言語: [English](README.md) | [한국어](README.ko.md) | **日本語**_

Amazon RDS / Aurora の **MySQL** または **PostgreSQL** を、分散型の PostgreSQL 互換データベースである
**Amazon Aurora DSQL** へ移行する Web ツールです。スキーマを評価し、機械的に変換できるものを自動で
変換し、データをロードし、必要なら同期を続け（CDC）、結果を検証します。ご自身の作業が必要な箇所は
明確に示します。

> **最初にお読みください:** 計画のポイントは[**カスタマー FAQ**](docs/manual/ja/11-customer-faq.md)、
> 各ステップの手順は[**ユーザーマニュアル**](docs/manual/ja/README.md)にあります。

## 仕組み

`Connect → Evaluation → Schema Conversion → Data Migration → Validation → Cut over`

| ステップ | 内容 |
| --- | --- |
| Connect | ソースとターゲットの接続情報を入力します。認証情報はメモリにのみ保持します。 |
| 1. Evaluation | ソースの全オブジェクトを分類（`AUTO` / `MANUAL` / `UNSUPPORTED`）し、工数を見積もります。 |
| 2. Schema Conversion | ソースと変換後の DDL を並べて表示し、承認したものを適用します。 |
| 3. Data Migration | 一貫したスナップショットを再開可能な **Full Load** でロードし、必要なら **CDC**（継続的レプリケーション）へ続けます。 |
| 4. Validation | 行数、チェックサム、主キーを比較し、差異を報告します。 |
| 5. Cut over | アプリケーション切り替えのランブックです。切り替え自体はご自身で行います。 |

**実測した速度であり、保証値ではありません。** 16 vCPU の Fargate タスクで Aurora `db.r8g.16xlarge`
のソースから Full Load を実行したときの速度は、150M 行の PostgreSQL テーブル 1 個で約 205,000 行/秒、20M 行の MySQL
テーブル 16 個の並列ロードで約 193,000 行/秒でした（[測定条件と結果](docs/manual/ja/12-performance-test-results.md)）。

<details>
<summary><b>スクリーンショット</b></summary>

<img src="docs/images/demo-ui.png" alt="ツールの UI — ガイド付き 5 ステップの移行ワークフロー" width="720">

</details>

## アーキテクチャ

<p align="center">
  <img src="docs/images/architecture-aws-simple.png" alt="アーキテクチャ図" width="720">
</p>

- **アプリはお客様の AWS アカウント（またはご自身のマシン）で**、1 つの Python プロセスとして動きます。
- **CDC は別の任意のスタックです。** Amazon MSK Connect 上で Debezium と本プロジェクトの
  [Aurora DSQL シンクコネクタ](connectors/dsql-sink)が動き、Full Load のスナップショットの終点から
  引き継ぐため、変更は失われません。
- **AI アシスト（Amazon Bedrock）は既定でオフです。** 有効にすると、スキーマ、DDL、クエリプラン、エラーを
  使用します。ツールは、エラーを送る前に行の値を取り除きます
  （[参照できる情報](docs/manual/ja/09-query-validation.md#95-ai-dba--アプリ全体のアシスタント)）。

> [AWS の全体図](docs/images/architecture-aws.png) ·
> [使用する AWS サービス](deploy/REFERENCE.ja.md#使用する-aws-サービス)

## 前提条件

- **[`uv`](https://docs.astral.sh/uv/)**（実行にもデプロイにも必要）と Python 3.10 以降。
- **AWS 認証情報:** シェルに設定します。`dsql:DbConnect` 権限（`admin` ユーザーは
  `dsql:DbConnectAdmin`）が必要です。デプロイには
  [追加の権限](deploy/DEPLOYMENT.ja.md#1-前提条件)が必要です。
- **ソース:** RDS / Aurora MySQL 5.7、8.0、8.4 または RDS / Aurora PostgreSQL 13–18 と、読み取り専用
  ユーザー。ツールを実行する場所からネットワークで到達できる必要があります。CDC には
  レプリケーション権限も必要で、MySQL の Full load + CDC 実行には、ソースが `gtid_mode=ON` でない限り
  `RELOAD` も必要です（[§1.6](docs/manual/ja/01-setup.md#16-cdc-のためのソース準備)）。
- **ターゲット:** ソースと**同じ AWS リージョン**にある既存の Aurora DSQL クラスター。ツールは
  クラスターを作成しないため、先に
  [作成](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/getting-started.html)してください。

> 完全なチェックリスト: [§1.1](docs/manual/ja/01-setup.md#11-前提条件)。

## クイックスタート

| | **ローカル** | **ECS Fargate** | **EC2（ソースから）** |
|---|---|---|---|
| 適した用途 | 評価、小規模な移行 | 本番・大規模な移行 | コンテナ/ECR 不可 |
| セットアップ | `uv sync` + 実行 | コマンド 1 つ、イメージのビルド不要 | コマンド 1 つ、イメージなし |
| データ経路 | ご自身のマシンを経由 | AWS 内にとどまる | AWS 内にとどまる |
| ガイド | 下記 | [ECS Fargate へのデプロイ](deploy/DEPLOYMENT.ja.md#ecs-fargate-にデプロイ) | [単一 EC2 ホストで実行](deploy/DEPLOYMENT.ja.md#単一-ec2-ホストで実行-ソースから) |

ローカルでは次のように実行します。

```bash
git clone --filter=blob:none https://github.com/awslabs/dsql-migration-toolkit.git
cd dsql-migration-toolkit
uv sync
uv run dsql-migration-toolkit ui
```

`http://127.0.0.1:8080` を開き、**Connect** から始めてください（オプションは
[§1.2](docs/manual/ja/01-setup.md#12-ツールをローカルで実行する)）。

ご自身の AWS アカウントにデプロイするには（v0.1.623 以降）、実行する場所を選びます。どちらのコマンドも VPC、
サブネット、ポートを見つけ、作成するものを表示してから確認を求めます。`--dsql` や `--source` を
省くと、リージョンにあるものの一覧から選べます。

**ECS Fargate**（デフォルト、実際の移行に推奨）:

```bash
uv run dsql-migration-toolkit deploy --dsql "<クラスター ARN>" --source "<RDS 識別子>"
uv run dsql-migration-toolkit open
```

`open` は、AWS Systems Manager Session Manager 経由でアプリを `http://localhost:8080` に開きます。VPN、ドメイン、
証明書、インバウンドルールは不要です。
[Session Manager プラグイン](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html)が
必要です。チームで使う場合は、代わりに[ロードバランサー](deploy/DEPLOYMENT.ja.md#最初に決めること-アプリの開き方)も選べます。

**単一の EC2 ホスト**（コンテナ/ECR を使えない場合）も、同じ方法で開きます:

```bash
uv run dsql-migration-toolkit deploy --target ec2 --dsql "<クラスター ARN>" --source "<RDS 識別子>"
```

ソースのセキュリティグループで、アプリからの接続を許可する必要があります。コマンドがこれを確認し、ルールがなければ
[ルールを追加するコマンド](deploy/DEPLOYMENT.ja.md#ソースでアプリからの接続を許可する) を表示します。

## 最初に知っておくこと

- **ソースの行と列は変更しません。** CDC がソースで実行するのは、監査される次のステートメントだけです
  （[§3.1](docs/manual/ja/03-full-load.md#31-全体像)）。
  - PostgreSQL では、レプリケーションスロットと publication を作成し、場合によってはその publication を
    変更します。キーを変更したテーブルには `REPLICA IDENTITY FULL` も設定し、この設定は移行後も残ります。
  - MySQL では、Full load + CDC の実行が `FLUSH BINARY LOGS` を実行します。
- **PostgreSQL から CDC を使う予定なら、最初から Full load + CDC を選んでください。** Full Load のみの
  実行後に CDC を開始すると、テーブルをもう一度コピーします。
- **トリガーとルーチンは移行しません。** Evaluation がそれぞれを一覧し、ご自身で作り直す方法を示します。
  トリガーはデータの
  ロード後に（CDC マイグレーションなら切り替え時に）作成する。
- **CDC は DDL を複製しません。** ソースのスキーマ変更は Aurora DSQL にご自身で反映します。
- **このツールは変更をソースへ書き戻しません。** 切り替えの後に、Aurora DSQL に書き込んだデータを
  持ったまま元に戻れるようにするには、[**dsql-fallback-replicator**](https://github.com/awslabs/dsql-fallback-replicator)
  を検討してください。Aurora DSQL の変更を元のデータベースのクローンへ複製する、別のオープンソース
  プロジェクトです。切り替えの数日前に準備し、本ツールの CDC を止めてからその複製を開始します。
- **Aurora DSQL の制約がそのまま適用されます。** トランザクションあたり最大 3,000 行、1 値あたり約 1 MiB
  などです（[第 6 章](docs/manual/ja/06-limitations.md)）。

## ドキュメント

- [**ユーザーマニュアル**](docs/manual/ja/README.md): 各ステップの手順、性能の実測結果、制限事項、FAQ
- [**デプロイガイド**](deploy/DEPLOYMENT.ja.md): アプリの開き方、更新、AI アシスト、削除、
  [環境変数](deploy/REFERENCE.ja.md#環境変数)
- [**変更履歴**](CHANGELOG.ja.md)

## 質問とバグの報告

[GitHub Issues](https://github.com/awslabs/dsql-migration-toolkit/issues) をご利用ください。セキュリティの
問題は Issue に書かず、[`SECURITY.md`](SECURITY.md) の手順に従ってください。

## ライセンス

**Apache License 2.0** です（[`LICENSE`](LICENSE)、[`NOTICE`](NOTICE)）。`connectors/plugins/` に
同梱したコネクタのアーティファクトはサードパーティ製です（[`THIRD-PARTY-NOTICES.md`](THIRD-PARTY-NOTICES.md)）。
そのうち MySQL Connector/J は Universal FOSS Exception 付きの GPL-2.0 のため、再配布の前にご確認ください。
