# 付録: パフォーマンステスト結果

[ユーザーマニュアル](README.md) › 付録: パフォーマンステスト結果

_言語: [English](../en/12-performance-test-results.md) | [한국어](../ko/12-performance-test-results.md) | **日本語**_

この付録では、Full Load と CDC の速度の実測値と、各実行で速度を制限した要因を示します。自分の移行の見積もりに使ってください。**性能を保証するものではありません。** ソース、スキーマ、ハードウェア、Aurora DSQL クラスターが違えば、数値も変わります。

Full Load の実行は 2026 年 10 月、CDC の実行は 2026 年 7 月に測定しました。CDC には、当時の sink プラグインを使いました。どちらも、Aurora DSQL の 2026 年 11 月のストレージアップグレードより前の値です。ツールは、ソースと同じ VPC 内の Amazon ECS で、AWS Fargate を使って実行しました。

この付録に出てくる設定を変更する方法は、[§7.2](07-performance-and-tuning.md#72-並列度のチューニング) を参照してください。

**トピック**

- [ひと目でわかる結果](#ひと目でわかる結果)
- [Full Load](#full-load)
- [CDC のスループット](#cdc-のスループット)
- [測定の再現](#測定の再現)

## ひと目でわかる結果

*全体* は、実行の開始から終了までの平均です。*定常* は、速度が落ちる最初と最後を除いた値です。

| 16 vCPU での Full Load | ソース | 全体 | 定常 |
|---|---|---|---|
| 20M 行のテーブル 16 個 | PostgreSQL | 約 336,000 rows/s | 約 600,000 rows/s |
| 20M 行のテーブル 16 個 | MySQL | 約 193,000 rows/s | 約 226,000 rows/s |
| 150M 行のテーブル 1 個 | PostgreSQL | 約 205,000 rows/s | 約 280,000 rows/s |
| 150M 行のテーブル 1 個、1 つのセッションで読み取り (既定) | MySQL | 未測定 | 約 55,500 rows/s |
| 150M 行のテーブル 1 個、Full load + CDC、*Reader shards per large table* は 16 | MySQL | 約 164,000 rows/s | 約 226,000 rows/s |

| CDC (MySQL ソース) | 速度 |
|---|---|
| *Sink compute (MCU)* 4 (既定) | 約 21,000 rows/s |
| *Sink compute (MCU)* 8 | 約 26,000 rows/s |

## Full Load

### テスト環境

| 項目 | 値 |
|---|---|
| タスク | ECS Fargate、16 vCPU、メモリ 120 GB |
| ソース | Aurora MySQL と Aurora PostgreSQL、`db.r8g.16xlarge` |
| ターゲット | `ap-northeast-2` の Aurora DSQL |
| *Tables in parallel* | 16 |
| *Reader shards per large table* | 自動 (実行に別の記載がある場合を除く) |
| *Batches per table* と *Rows per batch* | 8 と 2000 (既定) |

### 所要時間と制限要因

| 実行 | 行数 | 所要時間 | 速度を制限した要因 |
|---|---|---|---|
| PostgreSQL、16 テーブル | 320M | 15 分 53 秒 | Aurora DSQL。タスクが使ったのは約 3.5 コアです。 |
| PostgreSQL、1 テーブルを 32 のキー範囲に分け、16 プロセスで読み取り | 150M | 12 分 12 秒 | Aurora DSQL |
| MySQL、16 テーブル | 320M | 27 分 | タスクの CPU。16 vCPU をすべて使い切りました。 |
| MySQL、1 テーブル、Full load only、1 つのセッションで読み取り | 150M のうち 75M | 25 分で停止 | 1 つの CPU コア |
| MySQL、1 テーブル、Full load + CDC、16 の部分に分けて読み取り | 150M | 15 分 12 秒 | タスクの CPU。Aurora DSQL では、以前のコピーの削除もまだ続いていました。 |

### 結果からわかること

- **複数のテーブルを同時にロードしてください。** MySQL の行の読み取りと変換には、テーブルまたは部分ごとに約 1 CPU コアを使います。*Tables in parallel* は、タスクの vCPU 数 (最大 16) に設定します。PostgreSQL のロードは、値をそのままコピーするため、CPU をあまり使いません。
- **大きなテーブルの分割は、ツールに任せてください。** 主キーの先頭の列が整数であれば、既定で分割します。Aurora DSQL が 1 つのキー範囲に書き込む速度は、進行中のバッチの数にかかわらず、約 20,000 rows/s でした。これは 2026 年 10 月の測定で、2026 年 11 月のストレージアップグレードより前の値です。AWS は、このアップグレードで書き込みスループットが上がり、主キーが常に増えるテーブルで最も効果が大きいと説明しています。
- **巨大な MySQL テーブルが 1 つある場合は、分割して読み取ってください。** 既定では、1 つのセッションがテーブルを読み取るため、速度は 1 コア分に限られます。**Full load + CDC** で、開始位置が binlog の位置であれば、*Reader shards per large table* を設定して複数のコアで読み取れます。コピーが一貫した状態になるのは、CDC が変更を再生した後です ([§3.8](03-full-load.md#38-並列ロード))。
- **最初の 1 分でロードの速度を判断しないでください。** Aurora DSQL は、新しいテーブルを 1 つのパーティションで始め、大きくなるにつれて分割します。
- **速度は実行ごとに変わります。** 同じ MySQL のロードでも、Fargate のホストによって最大約 1.8 倍の差がありました。
- **以前のコピーが、次のロードを遅くすることがあります。** 75M 行のテーブルを削除した後、Aurora DSQL のバックグラウンド処理は 1 時間以上続きました。

次の表は、150M 行のテーブルを分割した効果です。キー範囲が 1 つの場合と比べています。

| ソース | 複数のキー範囲に分けたときの速度 |
|---|---|
| PostgreSQL | 全体で約 10 倍 |
| MySQL、分割して読み取り | 全体で約 8 倍 |
| MySQL、1 つのセッションで読み取り | 定常で 2.8 倍 |

## CDC のスループット

CDC では、変更はソースコネクタから Amazon MSK を経由して sink コネクタに届き、sink コネクタが Aurora DSQL に書き込みます。

### テスト環境

| 項目 | 値 |
|---|---|
| ソースコネクタ | MSK Connect 上の Debezium for MySQL、4 MCU |
| sink コネクタ | 4 または 8 MCU、タスク数は 4〜8 |
| ワークロード | 4 つの ECS タスクが、1 つのソーステーブルに合計約 20,000 rows/s で挿入 |
| 測定方法 | CloudWatch の MSK Connect メトリクス。Aurora DSQL の行数と照合 |

現在のツールは、ソースコネクタを 2 MCU でデプロイします。

### 結果

| *Sink compute (MCU)* | 速度 | sink の CPU 使用率 |
|---|---|---|
| 4 | 約 21,000 rows/s | 約 80% |
| 8 | 約 26,000 rows/s | 約 34% |

- **sink の CPU 使用率が高い場合は、*Sink compute (MCU)* を上げてください。** ソースコネクタの CPU には余裕がありました ([§7.2](07-performance-and-tuning.md#sink-のコンピュート))。
- **その次に制限になるのは、ソースです。** binlog を読むリーダーは 1 つだけです。2 vCPU のソースは CPU 使用率が 93% に達し、インスタンスを大きくするまで CDC の速度を制限しました。ソースコネクタ自体は、約 31,000 records/s まで達しました。
- **Aurora DSQL が原因だと判断する前に、書き込みの競合を確認してください。** これらの実行では、Aurora DSQL の `OccConflicts` メトリクスは 0 のままでした。
- **ソースが再起動しても、操作は不要です。** CDC は、binlog の最後の位置からギャップなしで再開しました ([§7.2](07-performance-and-tuning.md#ソースが再起動したとき))。

## 測定の再現

[`deploy/run_measure_on_fargate.sh`](../../../deploy/run_measure_on_fargate.sh) は、MySQL ソースからの Full Load を測定します。デプロイ済みのアプリのネットワーク設定を使って、1 回限りの Fargate タスクを起動します。

> [!WARNING]
> 測定では、ターゲットのテーブルを削除して作り直します。**本番以外のターゲットでのみ** 実行してください。

### 始める前に

- **テーブルを登録します。** スクリプトが受け付けるのは、`scripts/_e2e_tables.py` にあるスキーマだけです。自分のスキーマ、テーブル、主キーをこのファイルに追加します。
- **イメージをビルドします。** 変更したファイルを含める必要があります ([`deploy/build_in_codebuild.sh`](../../../deploy/build_in_codebuild.sh))。
- **テスト用のタスク定義を登録します。** アプリのタスク定義をコピーし、2 か所を変更します。イメージを自分のものにし、コンテナの `entryPoint` を `["/bin/sh","-c"]` にします。この `entryPoint` がないと、タスクは測定を実行できません。このリビジョンを、アプリのサービスにデプロイしないでください。前述の実行を再現する場合は、タスクに 16 vCPU と 120 GB のメモリも割り当てます。
- **ソースのユーザー名とパスワードを、AWS Secrets Manager に保存します。** `username` と `password` を持つ JSON にします。アプリのタスクロールは、`mysql-dsql-migrator/cdc/*` という名前のシークレットを読み取れます。スタックの `SourceSecretArn` も読み取れます。`DB_SECRET_ID` を省略すると、スクリプトはこのシークレットを使います。

### Full Load を測定する

**Fargate で Full Load を測定するには**

1. Aurora DSQL にあるテーブルの以前のコピーを削除します。`sys.jobs` に、submitted または processing のジョブがなくなるまで待ちます。
2. スクリプトを実行します。

   ```bash
   AWS_REGION=<region> APP_STACK=<app-stack> TASK_DEF=<test-task-definition> \
   DB_HOST=<source-host> DB_PORT=3306 DB_SECRET_ID=<secret-arn> \
   TARGET_ENDPOINT=<dsql-cluster-endpoint> \
   MEASURE_SCHEMA=<schema> MEASURE_TABLES="<table> <table>" \
   TABLE_PARALLELISM=16 VARIANTS=auto \
   deploy/run_measure_on_fargate.sh
   ```

   `VARIANTS=auto` では、既定の設定を測定します。`VARIANTS=shard16` では、大きなテーブルをそれぞれ 16 のキー範囲に分けて読み取ります。
3. `perf-runs/auto-in-vpc.json` のレポートを読みます。テーブルごとの速度、時間ごとの速度、再試行、書き込み時間、インデックスの構築が終わった時刻がわかります。

スクリプトは、タスクの中で [`scripts/measure_performance.py`](../../../scripts/measure_performance.py) を起動します。スクリプトが対応していない測定では、同じ接続用の変数を設定して、`measure_performance.py full-load --yes` を直接実行します。次の指定を追加してください。

| 測定の対象 | 追加する指定 |
|---|---|
| PostgreSQL ソース | 環境変数 `PERF_SOURCE_ENGINE=postgres` と `DB_NAME=<database>` |
| Full load + CDC で、MySQL テーブルを分割して読み取る場合 | `--cdc-mode --reader-shards 16 --table-parallelism 16` |
| ロードの前に、Aurora DSQL のバックグラウンドジョブの終了を待つ場合 | `--wait-sys-jobs` |

### CDC を測定する

**CDC を測定するには**

1. CDC インフラをデプロイし、CDC を開始します。
2. ソースに、一定の速度で行を挿入します。
3. CloudWatch で、`AWS/KafkaConnect` のメトリクスを開きます。名前が `-debezium-source` で終わるコネクタの `SourceRecordWriteRate` と、`-dsql-sink` で終わるコネクタの `SinkRecordSendRate` を読みます。
4. これらの値を、同じ時間内に Aurora DSQL の `COUNT(*)` が増えた速さと比べます。

---

| ← 前へ | 次へ → |
| :--- | ---: |
| [11. お客様向け FAQ](11-customer-faq.md) | [13. テーブルと列の除外](13-excluding-tables-and-columns.md) |
