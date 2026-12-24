# 6. 制限事項

_言語: [English](../en/06-limitations.md) | [한국어](../ko/06-limitations.md) | **日本語**_

> **前へ:** [5. Validation](05-validation.md)

計画時に必ず考慮すべき、**実際に強制される**制限です。ほとんどは Aurora DSQL 自体に由来します(分散型であり、水平方向にスケールしない機能を意図的に除外しているため)。一部はツールのデプロイ方法に由来します。いずれも実行時に突然現れるものではありません。ツールが **Evaluation** でこれらをフラグ付けし、処理できるものは処理し、処理できないものは**明示的に**(loudly)失敗させます。

---

## 6.1 Aurora DSQL の機能制限(スキーマがこれらに適合している必要があります)

> **スキーマ設計における結論:** 大きな blob と非常に高精度な数値は、 DSQL に依存する*前に*、データベースの外(アプリケーション)へ移してください。また、カスケードのファンアウトは DSQL のトランザクションあたりの制限内に収めてください。どのオブジェクトにこの対応が必要かは、Evaluation が正確に教えてくれます。

以下は Aurora DSQL がサポートしない、または上限を設けている項目です。ただし、最初の項目の主キーはこのツールの要件です。Evaluation が各項目をフラグ付けし (括弧内が finding)、対処方法は [§2.4](02-evaluation-and-schema-conversion.md#24-検出結果リファレンス) にあります。

**マイグレーションをブロックするもの** (**Unsupported**)

| Aurora DSQL | どうなるか、何をするか |
|---|---|
| 主キー: このツールの要件です。Aurora DSQL は主キーのないテーブルも作成できます (`NO_PRIMARY_KEY`) | 主キーのないテーブルは移行できません。Full Load は主キーでページを読み、CDC はキーで変更を適用するためです。 |
| スケジュールイベント、ユーザー定義の集約関数・ウィンドウ関数がありません。SQL・PL/pgSQL 以外の言語では関数・プロシージャを作成できません (`EVENT_UNSUPPORTED`、PostgreSQL ソースでは `PROC_PLPGSQL`) | 移行されません。イベントのスケジュールはデータベースの外で実行し (EventBridge Scheduler/Lambda)、集約関数・ウィンドウ関数は組み込みの関数を使うクエリかアプリケーションで計算し、ほかの言語 (C、PL/Perl、PL/Python など) で書かれたルーチンは PL/pgSQL で書き直すか、そのロジックをアプリケーションへ移してください。 |
| 行レベルセキュリティなし (PostgreSQL ソース、`PG_ROW_LEVEL_SECURITY`) | カットオーバー後はテーブルを読み書きできるすべてのロールがすべての行に到達するため、各ポリシーの条件をアプリケーションで強制してください。移行ユーザーはポリシーを回避できる必要があり (スーパーユーザー、`BYPASSRLS`、またはテーブル所有者 — `FORCE ROW LEVEL SECURITY` の場合を除く)、そうでなければ一部の行だけをコピーするのではなく、そのテーブルが拒否されます (前提条件チェック `ROW_SECURITY`)。 |
| テーブルあたり最大 255 列、データベースあたりテーブル 1,000、スキーマ 1,000、ビュー 5,000 (`TOO_MANY_COLUMNS`、`TABLE_COUNT_LIMIT`、`SCHEMA_COUNT_LIMIT`、`VIEW_COUNT_LIMIT`) | これらを超えると `CREATE` が失敗します (列は `54011`、データベースの制限は `54000`)。データベース単位の数にはターゲットクラスターに既にあるものも含まれ、どれか 1 つでも超えると準備度スコアは **Blocked** になります。 |
| 主キー・インデックスの列数は最大 8 (MySQL ソースは 16; `TOO_MANY_KEY_COLUMNS`) | それより広い主キーは拒否され (error `54011`)、データは一切ロードされません。それより広いインデックスは変換後の DDL から外され、Schema Conversion の注記でその名前が示されます。そのためテーブルはそのインデックスなしでロードされ、それに頼っていたクエリはスキャンになり、`UNIQUE` インデックスなら一意性は強制されません。**Review needed** としてフラグ付けされます。 |

**カットオーバー後に動作が変わるもの** (**Review needed**)

| Aurora DSQL | どうなるか、何をするか |
|---|---|
| トリガー、ストアドプロシージャ、関数はサポートされますが移行されません (`TRIGGER_UNSUPPORTED`、`PROC_PLPGSQL`) | ツールはどれも作成しないため、作り直すまで、ターゲットではそれらが行っていた処理を何も行いません: トリガーは PL/pgSQL のトリガー関数で、ルーチンは SQL か PL/pgSQL で作り直してください (MySQL のものは書き直しが必要です。Aurora DSQL の PL/pgSQL には `EXCEPTION` ブロック、明示的なカーソル、`RAISE LOG`/`DEBUG` がありません)。トリガーはデータのロードが終わってから、CDC マイグレーションならカットオーバー時に作成します ([§4.4](04-cdc-and-dsql-constraints.md#44-sink-がデータパスで-dsql-の制約を処理する方法))。Aurora DSQL には `TRUNCATE` がないため、`TRUNCATE` で起動する PostgreSQL のトリガーは文レベルの `DELETE` トリガーとして作り直し、`DELETE` トリガーはすべての `DELETE` で起動するので、テーブルを空にする削除のときだけ動作するようにします ([§2.4](02-evaluation-and-schema-conversion.md#24-検出結果リファレンス))。ソースで無効になっている、またはレプリカ専用の PostgreSQL トリガーは、作り直す必要はありません。 |
| ソースの `CHECK` 制約 (`CHECK_CONSTRAINT_DROPPED`) | 変換されず (例: MySQL の `CHECK`、8.0.16+)、DDL から削除されます。DSQL 互換の `CHECK` を再追加するか、ルールをアプリケーションで強制してください。enum 用に生成する `CHECK … IN (...)` は影響を受けませんが、後からソースの enum に追加された値は、その `CHECK` を置き換えるまで `23514` でデッドレターされます ([§4.2](04-cdc-and-dsql-constraints.md#cdc-中のソーススキーマドリフトの検出と対処))。 |
| `EXCLUDE` 制約、`WITHOUT OVERLAPS` キー、`PERIOD` なし (PostgreSQL ソース、`PG_EXCLUSION_CONSTRAINT`、`PG_TEMPORAL_KEY`、`PG_FK_PERIOD`) | Aurora DSQL にはどれもないため、カットオーバー後はそのような規則に反する行が受け付けられます。`EXCLUDE` 制約と `FOREIGN KEY … PERIOD` は作成されず、`WITHOUT OVERLAPS` キーは通常のキーとして作成されて完全な重複だけを拒否します。規則はアプリケーションで強制する(同時の書き込みがともに更新する行で競合するようにします)か、設計を変更してください。`WITHOUT OVERLAPS` 主キーを持つ大きなテーブルをロードする前に、ソースでそのキーカラムに btree インデックスを追加してください。 |
| 遅延可能な一意キーなし (PostgreSQL ソース、`PG_DEFERRABLE_KEY`) | Aurora DSQL は遅延可能な一意キーをサポートしないため、キーは即時に検査されます。2 つの行に一時的に同じキー値を持たせる書き込み (値の入れ替え、番号の振り直し) は、ソースでは受け付けられていても失敗することがあります。CDC を使う場合、`DEFERRABLE` の主キーは `REPLICA IDENTITY` にもなりません。`REPLICA IDENTITY DEFAULT` のテーブルは、キーを `NOT DEFERRABLE` で作り直すかテーブルを `REPLICA IDENTITY FULL` に設定するまで、CDC の前提条件チェックがそのテーブルを失敗と判定します。 |
| シーケンスと identity 列は `bigint` (`PG_STANDALONE_SEQUENCE`、`NON_KEY_SEQUENCE`) | シーケンスは常に `bigint` で `CACHE` は 1 または 65536 以上、identity は `bigint` 列にのみ許可されます (適用後に列の型は変更できません)。どの列にも所有されていないシーケンスは作成されず、キーでない `serial`/identity 列は値の生成を失います。保持する方法は [§2.4](02-evaluation-and-schema-conversion.md#24-検出結果リファレンス) にあります (列は、適用前にターゲット DDL で `bigint … AS IDENTITY` と宣言します)。 |
| テーブルの継承なし (PostgreSQL ソース) | PostgreSQL の継承 (`INHERITS`) の親テーブルとそれぞれの子テーブルは別々のテーブルとして、選択したものだけが移行されます。Full Load と Validation は CDC がキャプチャするものと同じく親テーブル自身の行だけを読むため、すべての行が子テーブルにある親 (パーティショニング目的の継承) は 1 行もロードせず、子テーブルには独自の主キーが必要です (PostgreSQL は主キーを継承しません)。前提条件チェックはそのような親テーブルごとに警告し、Start CDC はそのスナップショットを拒否します (*CDC cannot snapshot a table that has inheritance child tables*、[§4.3](04-cdc-and-dsql-constraints.md))。CDC only では親テーブルの選択を外し (それぞれの子テーブルは引き続き別々のテーブルとして移行されます)、Full load + CDC では CDC がスナップショットなしで Full Load のスナップショット地点から始まります。 |
| 空間型と PostgreSQL 専用型 (`SPATIAL_TYPE`、`PG_UNSUPPORTED_TYPE`) | MySQL ソースの空間列は `bytea` になります (元の WKB は保存されます)。PostgreSQL で Aurora DSQL に相当のない型は、値を保つ代替型を受け取り (配列 → `jsonb`、`money` → `numeric(23,4)`、geometric・enum などそれ以外 → `text`)、**Review needed** と評価されます: データは移行され、アプリケーションが合わせます ([§2.3](02-evaluation-and-schema-conversion.md#23-型マッピング-リファレンス))。domain は **Review needed** です: 先に Aurora DSQL で作成してください。代替型のない composite 型、Aurora DSQL にない型を基にした domain、pgvector は **Unsupported** のままです。 |
| FULLTEXT・SPATIAL インデックス (`UNSUPPORTED_INDEX_TYPE`) | 出力されず **Review needed** としてフラグ付けされます。テーブルとデータは移行されますが、そのインデックスが担っていた検索はデータベースの外 (例: Amazon OpenSearch Service) へ移す必要があります。 |

**サイズ・数の上限**

| Aurora DSQL | どうなるか、何をするか |
|---|---|
| 値は列あたり 1 MiB、行あたり 2 MiB、書き込みトランザクションあたり 10 MiB (`OVERSIZED_LOB`) | 1 つの列の値が **1 MiB** を超えると保存できません: `54000 ERROR: maximum column size exceeded` (クォータのページの表現です。拒否された値は `54000 datatype limit greater than 1048576 bytes not supported for <type>` と報告され、列ではなく型を示します) (`json` と `jsonb` は Aurora DSQL による圧縮後のサイズに上限が適用されるため、圧縮して 1 MiB 未満になる大きなドキュメントは保存されます。[サポートされるデータ型](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-postgresql-compatibility-supported-data-types.html)。`text` も同じように制限され (実測: JSON 形式の 1.5 MiB の `text` 値は保存され、ランダムな文字の 1.05 MiB は保存されません)、`bytea` は元のサイズで制限されます)。**行** が **2 MiB** を超えても保存できません (`maximum row size exceeded`。[Aurora DSQL のクォータ](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/CHAP_quotas.html))。上限を超える値は行単位で **隔離** (quarantine) され (Full Load はエラーログ、CDC は **DLQ**)、Kafka のメッセージ上限を超えうる列は **キャプチャ時に除外** する必要があります。バイナリ/ドキュメント列 (MySQL の `MEDIUMBLOB`/`LONGBLOB`/`MEDIUMTEXT`/`LONGTEXT`/`JSON`、PostgreSQL の `bytea`/`json`/`jsonb`) は `OVERSIZED_LOB` として LOSS、長さ制限のない PostgreSQL の `text`/`varchar` は RECOMMENDATION としてフラグ付けされます。 |
| テーブルあたり最大 24 インデックス: PK も数に含まれるためセカンダリは 23 (MySQL ソースは 64; `TOO_MANY_INDEXES`) | Schema Conversion は 23 個を残して残りを外し、その注記で外したインデックスの名前を示します。そのためテーブルはそれらのインデックスなしでロードされ、それらに頼っていたクエリはスキャンになります。計画段階で **Review needed** としてフラグ付けされるので、適用する前に残すインデックスを選んでください。 |
| キーの合計サイズは最大 1 KiB (主キーごと、インデックスごと) | DDL ではなく **`INSERT`/`UPDATE` 時の値** に対して検査されるため、実際のキーが長すぎる行のみが失敗します (error `54000` `key size too large`)。*宣言された* 幅がこれを超えうる場合は変換が警告し (`utf8mb4` は 1 文字 4 バイトで計算)、該当キーと最悪ケースのサイズを明示しますが、ブロックはしません。 |

**設計上の違い** (ツールが処理します)

| Aurora DSQL | どうなるか、何をするか |
|---|---|
| 外部キーは強制され、ランタイムのコストがあります (`PG_FK_NOT_ENFORCED`、`PG_FK_PERIOD`) | 関連するテーブルへの DML は **追加の読み取り** を発生させ、並行する競合は再試行可能な `40001` になり、`CASCADE`/`SET NULL`/`SET DEFAULT` アクションは **3000 行/トランザクション** 制限に算入されます (3000 行を超えるカスケードは失敗します)。子側のカーディナリティが無制限になりうる場合は `NO ACTION`/`RESTRICT` を優先してください。ツールはロード後にキーを `NOT VALID` で適用します ([外部キー](02-evaluation-and-schema-conversion.md#外部キー))。代わりにキーを取り除いて (`preserve_foreign_keys=False`) 整合性をアプリで強制することもできます。PostgreSQL のキーは `MATCH FULL` と `DEFERRABLE` / `INITIALLY DEFERRED` を保持し、`NOT ENFORCED` で宣言された PostgreSQL 18 のキーは、Aurora DSQL が強制してしまうため作成されません。`FOREIGN KEY … PERIOD` も作成されません。 |
| ネイティブパーティショニングなし (`PARTITIONED_TABLE`、推奨のみ) | Aurora DSQL がデータを自動的に分散するため、Schema Conversion はパーティショニングを削除し、パーティションは 1 つのテーブルになります (CDC 中はカットオーバーまでパーティション保守を停止)。 |
| `TRUNCATE` なし、トランザクションあたり 1 DDL、楽観的並行性制御、IAM トークン認証 (パスワードなし、短命トークン) | ツールがすべて処理します: `TRUNCATE` の代わりに DROP+再作成、単一 DDL 単位、必要な箇所すべてで `40001` リトライ、IAM トークンの自動発行・更新 (CDC シンクも含む)。 |

---

## 6.2 移行プロセスの制限

### 開始位置、リージョン、ソースの前提条件

- **新しい CDC の開始位置には、まず新しい CDC トピックが必要です。** この章が CDC により新しい開始位置を与えるために **Drop & reload で Re-run Full Load**(または **Re-run all tables**)、またはより新しい **Manual** の開始位置を案内している箇所はすべて、このマイグレーションの CDC スタックがストリーミングしたことのある間 — Start の後に停止した、コネクタがそのまま残っている、または CloudFormation が Start をロールバックした間 — その開始位置は **拒否されます**。先に **Delete CDC infrastructure** して再デプロイし、次に再実行 (または Manual の位置)、次に **Start CDC** です ([第 3 章 §3.5](03-full-load.md#35-ウォーターマーク--cdc-への橋渡し))。そうしなければ、そのスタックの sink が新しい開始位置より古い変更を再ロードしたテーブルの上に再適用します。

  | | 動作 |
  |---|---|
  | **Full load + CDC** | Full Load ステップがその再実行を拒否します。 |
  | **MySQL ソース** | Start CDC がマイグレーションの種類にかかわらず、スタックが最後に開始した位置より新しい開始位置を拒否するため、**Full load only** を経由しても回避できません。 |
  | **Full load only** | Full load only には CDC ステップがないため、それを経由している場合は、先にマイグレーションの種類を切り替えてから、CDC ステップで削除して再デプロイしてください。 |
  | **PostgreSQL ソース** | PostgreSQL ソースの Start CDC にはこの拒否はありません: スタック自身のレプリケーションスロットから続け、Full load only の実行はそのスロットをそのまま残すため、スタックの source connector がストリーミングしていれば CDC は停止した位置から続き、sink が適用していなかった変更を CDC トピックがまだ保持している間だけギャップがなく、再ロードしたテーブルは収束します。そうでなければ Debezium が先に選択したすべてのテーブルをスナップショットするため、再ロードの後、そのスナップショットの前にソースで削除された行はターゲットに残り、Validation が EXTRA の行として報告します。 |
  | **Reload specific tables**、**Retry unfinished tables** | 元の開始位置を維持するため、この拒否は適用されません (CDC のストリーミング中は、すべての Full Load と同じく Stop CDC を待ちます)。 |

  Manual の位置は新しい開始位置です: CDC が停止した位置とその位置の間の変更は新しいスタックでも複製されないため、以下の各対処方法が述べるとおり、それらのテーブルを再ロードまたは修正し、CHECKSUM で検証してください。

- **単一リージョン — クロスリージョン移行はできません。** ツールは DSQL が利用可能などのリージョンでも動作しますが、**ソースとターゲットは同一リージョンになければならず**、オプションの CDC パイプラインは単一のリージョン / VPC で実行されます。クロスリージョンは未対応です。

- **CDC にはソース側の前提条件があります(エンジン別)。** 前提条件ゲートは、これらが満たされるまで **CDC をブロック**します。**Full Load のみの場合はこれらは一切不要です。** 設定方法: [§1.6](01-setup.md#16-cdc-のためのソース準備)。
  - **MySQL**: バイナリログが **ROW 形式かつ完全な行イメージ**(full row image)で有効になっており(`binlog_format=ROW`、`binlog_row_image=FULL`)、**レプリケーション権限** を持つユーザーが必要です(ソースが `gtid_mode=ON` でない限り Full load + CDC の実行には `RELOAD` も必要)。また、Full Load のウォーターマーク(watermark)時点のログが CDC 開始時まで残るように、**binlog の保持期間を延長**する必要があります(Aurora MySQL はデフォルトで 24 時間しか binlog を保持しません)。
  - **PostgreSQL**: `wal_level=logical`、**レプリケーション権限を持つユーザー**、standby/reader ではなくクラスターの **WRITER** であるソース、そして複製対象の各テーブル(パーティション化されたテーブルではすべてのパーティション)で使用可能な **`REPLICA IDENTITY`**: `DEFAULT` には `DEFERRABLE` でない有効な主キーが必要で、`USING INDEX` には有効な一意インデックスが必要で、`FULL` はどのテーブルでも動作しますが、PostgreSQL 18 で生成列を持つテーブルは例外です(PostgreSQL 18 は、publication が公開しない生成列を identity に含む公開テーブルの `UPDATE`/`DELETE` を拒否し、CDC の publication は生成列を公開しないため、そこでは `FULL` も、生成列を含むキーも使えません)。ない場合は CDC の前提条件チェックがそのテーブルを失敗と判定し、Full Load はソースで何も変更する前に停止します。これらの拒否はどれも、その原因を解消する方法を、実行する文とともに示します。ツールが作成する **論理レプリケーションスロット** が、保持期間ではなく WAL を固定します — `wal_status` を監視してください、非アクティブなスロットはソースのディスクを埋め尽くす可能性があります。

- **CDC がストリーミングできるのは、名前から使える Kafka のトピック名を作れるテーブルだけです。** CDC はキャプチャするテーブルごとに、そのデータベース (MySQL) またはスキーマ (PostgreSQL) とテーブルの名前から Kafka のトピック名を作りますが、Kafka がトピック名に許すのは ASCII の英字、数字、`.`、`_`、`-` だけです。データベース、スキーマ、またはテーブルの名前にそれ以外の文字 (`$`、空白、`%`、`:`、カンマ、日本語などの非 ASCII 文字) を含むテーブルと、`app.v2_users` と `app_v2.users`、または `shop.orders.v2` と `shop.orders_v2` のように名前が `.` と `_` の違いだけの 2 つのテーブル (Kafka は名前がその違いだけの 2 つのトピックを許さないため、どちらか一方だけをキャプチャしてください) はキャプチャできません。Evaluation はそのようなテーブルを示します (`CDC_TOPIC_NAME`、助言のみ)。Deploy CDC infrastructure、Start CDC、Retry CDC は、何かをアップロードまたは作成する前にそのようなテーブルを拒否し (*Table names CDC cannot stream*。テーブルを示し、空白やゼロ幅スペースのような見えない文字はコードポイントで書きます: `<U+0020>`、`<U+200B>`)、Full load + CDC では Full Load ステップがロードの前に警告しますが、ロードは止めません。MySQL の `shop`.`orders.v2` や PostgreSQL の `app."orders.v2"` のようにテーブル名の中に `.` を含むテーブルは、バージョン 0.1.589 以降がデプロイした CDC インフラでは問題ありません。それより前のバージョンがデプロイした CDC インフラはそのようなテーブルをストリーミングできないため、そこでは CDC インフラを削除 (**Delete CDC infrastructure**) して再デプロイするまで、Start CDC と Retry CDC がそのテーブルを拒否します (その代償は [第 13 章](13-excluding-tables-and-columns.md#集合がロックされる理由)の「削除後に再び CDC を開始する」を参照)。データベースまたはスキーマの名前の中の `.` は、どのステップでもサポートされません: ツールは修飾された名前の最初の `.` を区切りとみなすため、Schema Conversion と Full Load はそのような名前を誤った位置で分割し、Evaluation はそのようなデータベースまたはスキーマのテーブルとビューをそれぞれ **Unsupported** (`DOTTED_SCHEMA_NAME`) として報告します。その場合 CDC は、別のデータベースまたはスキーマのテーブルでも、修飾された名前がそれらのテーブルのいずれかと同じなら拒否します (データベース `shop` のテーブル `orders.v2` とデータベース `shop.orders` のテーブル `v2` はどちらも `shop.orders.v2` です)。ソースでそのデータベースまたはスキーマの名前を変更するか、そのテーブルとビューを移行から外してください ([§2.4](02-evaluation-and-schema-conversion.md#24-検出結果リファレンス))。それ以外のそのようなテーブルは、Full load + CDC では、ロードしてから CDC を開始する前に選択を外してください ([第 13 章](13-excluding-tables-and-columns.md)の「Full Load 後にテーブル集合を変更する (Full load + CDC)」を参照): ロードされたまま Aurora DSQL に残り、CDC と Validation はスキップします。CDC only では、Deploy CDC infrastructure の前に選択を外してください。その後、書き込みが止まってから Full load only の移行でコピーするか、移行の前にソースで名前を変更してください。ロードが別々のスナップショットで読む部分に分けた MySQL テーブルは、リーダー 1 つでロードし直した後でなければ選択を外せません (下の「容量とコスト」を参照)。以前の Start CDC がクラスターに残したトピックも衝突します (たとえば Start over の前に使っていたテーブル集合のトピック): その場合、Start CDC はコネクタを作成する前に失敗します。External の経路 (PostgreSQL ソース、または EC2 ホストの MySQL) ではトピックを示してすぐに失敗し、Lambda の経路 (ECS Fargate またはローカルで実行する MySQL) では Start がロールバックされ、バージョン 0.1.589 以降がデプロイした CDC インフラではそのアクティビティログがトピックを示します。そのトピックのないクラスターにするには、Delete CDC infrastructure して再デプロイしてください。

- **CDC は名前が 63 バイトを超える MySQL のテーブルをストリーミングしません。** Aurora DSQL は 63 バイトを超える名前を 63 バイトに切り詰めて保存するため、CDC シンクはそのようなテーブルに書き込む値を検査できません: 列が正確に保持できない値が、デッドレターにならずに変わったまま保存されます。そのため Deploy CDC infrastructure、Start CDC、Retry CDC は、データベース、テーブル、または CDC が送る列の名前がそのようなキャプチャ対象のテーブルを、何かを作成する前に拒否します (*Names over 63 bytes CDC cannot stream*)。キャプチャから除外した列や STORED の生成列は数えません。Evaluation と Schema Conversion はロードの前にそのことを示します (`IDENTIFIER_LENGTH`)。CDC を使うには、ソースで名前を 63 バイト以下に短くするか、そのテーブルを CDC から外して (上の、使えるトピック名にならない名前と同じように) 名前を変える必要のない Full load only で移行してください。

- **バージョン 0.1.580 以前が最初に開始した CDC スタックは、選択したテーブルと名前が大文字小文字だけ異なるテーブルもキャプチャします。** そのようなスタックは選択した名前を大文字小文字を区別せずに照合するため、`shop.users` を選択すると `shop.Users` もキャプチャし、そのテーブルの変更をシンクが読まない専用の Kafka トピックに送ります。MySQL では `lower_case_table_names` が 0 のときにそうなり、そのテーブルは名前が大文字小文字だけ異なるデータベースにあることもあります (たとえば `SHOP.users`)。PostgreSQL では引用符で囲んだ大文字小文字混在の名前が対象で、ソースコネクタがテーブルのスナップショットを自分で取る場合 (CDC only、Full load only の後の CDC、または **Re-snapshot every table instead**) にだけそうなります: そのときコネクタはそのテーブルのすべての行も読み、そのテーブルを publication に追加します (後から作成したテーブルは、コネクタが次に再起動したとき)。そのようなテーブルに replica identity がない間 (たとえば主キーがない)、ソースでのそのテーブルへの `UPDATE` と `DELETE` はすべて失敗するため、主キーか `REPLICA IDENTITY FULL` を与えてください。コネクタのデータベースユーザーがそのテーブルの所有者でなければ、代わりにソースコネクタが失敗します。そのようなスタックは Delete CDC infrastructure するまでこの動作を続け、以降のバージョンが最初に開始したスタックは選択したテーブルだけを正確にキャプチャします。

- **PostgreSQL ソース、リキーされたテーブル:** CDC がリキーするテーブル — Schema Conversion の **Composite key**、またはソースの主キー外の列を加えるように編集したターゲットキー — には、Start 時点だけでなく **CDC の実行中ずっと、テーブルとすべてのパーティションに `REPLICA IDENTITY FULL`** が必要です(後から作成したパーティションは `DEFAULT` で始まります)。FULL 未満では、そのテーブルの `DELETE` がエラーもデッドレターもなく Aurora DSQL に行を残すことがあり、追加されたキー列を変更する `UPDATE` はデッドレターになり、古い行が残ります。前提条件チェックが Start をブロックします。PostgreSQL 18 で生成列を持つリキーされたテーブルは FULL を維持できないため(その `UPDATE`/`DELETE` がソースで失敗します。上記参照)、前提条件チェック、Full Load、そして Full Load の後に選択したテーブルのロードが書き込みの前に拒否します: Schema Conversion でそのテーブルを **Keep source PK** に戻してください(そのようなテーブルには、下記の CDC モニターの通知も FULL の代わりにその対処法を示します: その後テーブルをリロードするか、CDC only では **Start over** でもう一度移行します)。Data Migration、Validation または Cut over ステップが開いている間、ツールは最大 2 分ごとにこれを読み直します: CDC モニターに赤い通知が表示され、再び FULL になりテーブルが CHECKSUM で一致するまで Cut over は保留されます ([§5.6](05-validation.md#56-リキーされた-postgresql-テーブルとカットオーバー) を参照)。アプリの再起動後は、再確認にソースのパスワードが再び必要です(Connect ステップで再接続)。2 回の再確認の間に下がって元に戻った場合は検出されないため、FULL を維持し続けてください。

### 主キーの変更と一意の値

- **主キーの変更と、行の間で移る一意の値(両方のエンジン)。** 主キーの `UPDATE` は古いキーの delete と新しいキーの insert として CDC に届き、パーティションが 2 つ以上あるトピック(キャプチャ対象テーブルが 8 個未満の場合や、大きなテーブルに 2 または 4 が割り当てられた場合)では別々のパーティションに届いて、どちらの順序でも適用され得ます。ある行から別の行へ渡される一意の値(別のアカウントに移したメールアドレス)も同様です。主キー以外に一意インデックスがあるテーブルでは、そのとき insert が古い行とぶつかり、Aurora DSQL はこれを即座に拒否します(`23505`)。
  - **このバージョンがデプロイした CDC インフラ**(シンクプラグイン v53 以降): シンクはその変更とそのパーティション上の以降の変更をすべて、もう一方の行の変更が適用されるまで最大 **5 分** **保留** し、その間ほかのパーティションは流れ続け、そのテーブルの Stream lag が待機を示します。リキーされていないテーブルでは、その変更を完全に置き換える同じ行の後の変更がある場合は、その変更は代わりにスキップされます。
  - **それでもデッドレターになる場合**(*a unique constraint rejected the row*、インデックス名付き): 値を空ける変更が 5 分以上遅れている場合(長いキャッチアップ中にパーティション間のラグが大きく開いたとき); ターゲットがストリームの外ですでにその値を持っている場合; 変更どうしが互いを待つ場合(複数の行を渡っていく一意の値、または `DEFERRABLE` な一意制約のもとで一意の値を入れ替えた PostgreSQL のトランザクション); 再起動やストリームの再読み込みで再生された行の古い変更が、その行の後の変更がすでに書いた値とぶつかる場合; またはリキーされた (Composite key) テーブルで、その行自身の後の変更がすでに競合を無意味にしていた場合(ターゲットは最終的に正しくなりますが、その変更は 5 分待った後にデッドレターになります)。

  どの場合も Cut over はそのテーブルが CHECKSUM で一致するまで保留します(一致すると CDC ステップはそのテーブルを *Verified by CHECKSUM* と表示します)。**対処:** Stop CDC、Full Load ステップでそのテーブルを **Drop & reload** でリロード(CDC only: Aurora DSQL 上で行を手作業で修正)、Start CDC、その後に検証。ソースがその `UNIQUE` インデックスを削除または緩和した場合も同じデッドレターになります(CDC は DDL を複製しません): Aurora DSQL でもそのインデックスを削除し、Full load + CDC では、リロードがインデックスを作り直さないよう先に Step 1(Evaluation)を再実行してください。

- **以前のバージョンがデプロイした CDC インフラ上のリキーされたテーブル** は、変更レコードを引き続き複合キーでキー付けします(Start CDC のログがそう伝えます)。その場合、先頭キー列の `UPDATE` — または行を別の先頭値で delete してから再 insert すること — は古いキーの delete と新しいキーの insert として複製され、どちらの順序でも適用され得ます。insert が先に来るとデッドレターになり(*a unique constraint rejected the row*)、delete が行を削除するため、テーブルをリロードするまでその行は欠けます(以前のバージョンがデプロイした CDC インフラでは、一意の競合はすべて上記の待機なしに即座にデッドレターになります)。Cut over はそのテーブルが CHECKSUM で一致するまで保留します。これらのテーブルをソースの主キーでキー付けし、待機の動作を得るには、 CDC インフラを削除(**Delete CDC infrastructure**)して再デプロイしてください。これによりストリームの位置も削除されます: MySQL では Start CDC が Full Load のウォーターマークから binlog を読み直し(CDC only: ソースの現在位置から開始するため、Aurora DSQL が最後に適用した変更より後の変更は複製されません)、PostgreSQL ではレプリケーションスロットが削除されるため次の Start がすべてのテーブルを再度読み込み(Full load + CDC: Start CDC のダイアログが提示すれば **「Re-snapshot every table instead」** を選択)、その間にソースが削除した行は Aurora DSQL に残ります。 [第 13 章](13-excluding-tables-and-columns.md#集合がロックされる理由)の「削除後に再び CDC を開始する」と「CDC only のスタックを削除する代償」を参照してください。

### CDC 中のソーススキーマ変更

- **CDC が複製するのはデータであり、DDL ではありません。** CDC 中にソースで発生したスキーマ変更は DSQL に**伝播されません** — 対応する変更を Aurora DSQL に自分で行う必要があります:

  | ソースの変更 | Aurora DSQL で行うこと |
  |---|---|
  | 列の追加・名前変更 | **Fix target schema…** |
  | NULL を許可するようになった列 | `ALTER … DROP NOT NULL` |
  | 型・キーの変更 | CDC を停止した状態でテーブルを作り直す(**Replace** + **Drop & reload**。CDC only には別の修復方法があります)。 |

  CDC のストリーミング中は Schema Conversion の Apply が Replace を含めてブロックされます ([第 4 章 §4.2](04-cdc-and-dsql-constraints.md#42-cdc-は-スキーマ-ではなく-データ-を複製する--重要) を参照)。一部の変更はデッドレターなしに CDC が書き込む値を変えるため(nullable 列の削除、型の拡張、テーブルの名前変更など)、 CDC モニター・Validation・Cut over のステップが開いている間、ツールはキャプチャ対象テーブルの定義を最大 5 分に 1 回読み直し、Step 1 のインベントリと異なれば Cut over を保留します ([§5.7](05-validation.md#57-ソーススキーマの変更とカットオーバー) を参照)。この再確認で見えないもの:

  - 2 回の読み取りの間に元に戻された変更、または CDC モニター・Validation・Cut over のページがどれも開いていない間の変更(次に開いたときに見えます);
  - 形が同じ `DROP TABLE` + `CREATE TABLE`(MySQL には比較できる安定したテーブル識別子がありません)、または値が追加された PostgreSQL の enum(`ALTER TYPE … ADD VALUE`);
  - デフォルト・コメント・照合順序・インデックス・生成列の式(比較しません);
  - ツールがそのテーブルを初めて確認した時点ですでに Step 1 のインベントリに入っていた変更(CDC 実行前の Step 1 再実行は基準になります);
  - アプリの再起動後、Connect ステップでソースを再接続するまでのすべて(パスワードはメモリ上にしかありません); また、範囲の限られた読み取りで終わらない非常に大きな MySQL 5.7 のカタログでは、CDC モニターと Cut over が読み取りの失敗を報告します。

- **PostgreSQL: CDC 停止中の DDL。** `pgoutput` には DDL が含まれないため、その DDL を再生するものはありません。上のソーススキーマの再確認は、変わったキーや NULL ルールを次の読み取りで報告しますが、CDC が続きから進むときにバックログがすでにテーブルの*現在の*キーと NULL ルールで適用されている可能性、つまりその変更がそれ以前の変更にもすでに有効だったかのように扱われた可能性は知らせられません。ストリーミング中の変更と同じフォローアップを Aurora DSQL で行い、Cut over の前にそのテーブルを CHECKSUM で検証してください。

- **ソースの `TRUNCATE` は CDC で適用されません。** Aurora DSQL には `TRUNCATE` がないため、CDC はそのイベントをデッドレターにし、CDC ステップにテーブル名を表示します。余分な行を削除し（Full Load + CDC は Drop & reload、CDC only は手動削除）、そのテーブルが CHECKSUM で一致するまで Cut over は保留されます（[第 4 章 §4.2](04-cdc-and-dsql-constraints.md#42-cdc-は-スキーマ-ではなく-データ-を複製する--重要) を参照）。 MySQL の `ALTER TABLE … TRUNCATE PARTITION` / `DROP PARTITION` — および PostgreSQL でのパーティションの drop・detach・truncate や、行を持つパーティションの attach — は変更イベントを一切生成せず、余分な (または欠けた) 行は Validation でしか確認できません。カットオーバーまでパーティションの保守を止めてください。

- **MySQL: CDC 開始位置と、その位置を使う Start との間のスキーマ変更はストリームを壊します。** 以前の binlog 位置から始まる Start — Full Load のウォーターマークまたは Manual の binlog 開始位置からの初回 Start、そして **Delete CDC infrastructure** と再デプロイ後の初回 Start(**元の**ウォーターマークから読み直します) — は、テーブルの**現在の**定義に対して binlog を再生し、各行の値を位置の順に列へ対応付けます。その間の列の追加・削除・名前変更は Start のたびにコネクタを停止させ(CDC ステップが原因を示します — Start CDC のエラーで、または開始後に停止した場合はそのコネクタの Pipeline health 行で、[§4.6](04-cdc-and-dsql-constraints.md#パイプラインの健全性と-change-flow))、列数が変わらない変更(長さや DECIMAL の精度以外の型の変更、列順の変更、削除した列を別の列で置き換えること、文字セットの変換)は**エラーを一切出さずに**ずれた値や NULL を書き込みます。
  - **事前チェック。** Full Load のウォーターマークと、Manual 位置の **Fetch current position** は、キャプチャ対象テーブルごとの短いフィンガープリント(列の順序、型、NULL 規則、文字セット、主キー)を記録します。そのような Start の前に、Start CDC はテーブルをこれと比較し、変更されたテーブルを 1 つずつ挙げて**拒否**します(ソース接続が必要なので、それが理由で拒否された場合は Connect ステップでソース接続を再テストしてください)。開始位置にフィンガープリントがない場合 — 以前のバージョンのツールが記録した位置、手入力した位置、定義を読めなかった位置 — は**警告**のみです。`CHAR`、`VARCHAR`、 `VARBINARY` 列の長さの変更や、同じスケールでの `DECIMAL` の精度の変更は同じようにデコードされるため、拒否しません。ソーススキーマの再確認 ([§4.2](04-cdc-and-dsql-constraints.md#デッドレターにならない変更-ソーススキーマの再確認))は引き続きこれを報告し、Aurora DSQL の列を広げる必要がある場合があります。整数型の拡張や `ENUM` 値の追加は引き続き拒否されます。
  - **チェックで分からないもの。** CDC がキャプチャ**しない**テーブルの列名変更、そしてコネクタ作成中やタスクの自動再起動前の変更(以前の位置から開始した実行は Stop CDC までその危険にさらされます)。ソーススキーマの再確認は型の変更と置き換えられた列を報告し、Cut over を保留しますが、列順の変更と文字セットの変換はどちらのチェックでも見えないため、そのような変更の後は CHECKSUM で検証してください。
  - **再度の Start、Retry CDC、Debezium の「recovery mode」は決して役に立ちません** — 同じ行を再生するだけです。開始位置を変更の後へ移してください:
    - CDC を Stop します。ストリーミングしたことのあるスタック (Stop CDC 後の再起動、または実行の途中で停止したコネクタ)では、先に **Delete CDC infrastructure** して再デプロイしてください: 新しい空のトピックが得られ、それまでは Full Load ステップが新しい開始位置を、 Start CDC がより新しい開始位置を拒否します。
    - ステップ 1 の Evaluation を再実行し、Schema Conversion で変更されたテーブルを更新して、再ロードが新しい定義でテーブルを作成・読み取りするようにします(DDL を編集した、またはキー戦略を選んだテーブルはその編集が残るため、やり直すかリセットしてください。削除・名前変更された列は、先に Aurora DSQL で削除するか、そのテーブルを Replace で再適用する必要があります)。
    - **Full load + CDC:** **「Drop & reload」で Re-run Full Load** を実行します(既定の *Append* は既存の行を残すため、その間の UPDATE/DELETE が失われます)。新しい実行のウォーターマークは変更より後で、新しいスタックでの (またはスタックの初回の) Start CDC がそこから開始します。**CDC only:** 再実行する Full Load がないため、変更されたテーブルを Aurora DSQL で更新してから **Manual**、**Fetch current position**、 **Use this start point** を選び、Start CDC してください。その位置より前にキャプチャ対象テーブルで起きた変更は複製されないため、「Drop & reload」で再ロードするか(Full load + CDC)Aurora DSQL 上で修正し(CDC only)、CHECKSUM で検証してください。再ロードすると CDC の開始位置が Automatic に戻るため、Start CDC の前に Manual を選び直してください(取得した位置は保持されます)。
  - **Stop CDC 後の再起動は別です。** 記録された位置から続行し、**記録されたスキーマ履歴を再生**するため、CDC 停止中の DDL はストリーミング中の変更と同じく順番に適用され、同じフォローアップが必要です ([第 4 章 §4.2](04-cdc-and-dsql-constraints.md#42-cdc-は-スキーマ-ではなく-データ-を複製する--重要))。その履歴が失われていれば Start はそう示して失敗します。コネクタがまだ残っていれば Stop CDC(または **Clean up leftover connector**)で先に削除してください — 残っているコネクタへの Start や Retry CDC はそのスナップショットモードを維持するため、同じように失敗します。その後、次の Start が同じチェックの後に履歴を再構築します。このチェックはテーブルを元の開始位置と比較するため、Stop の前に行った変更でもその Start を拒否します。

### MySQL の `gtid_mode`

- **MySQL で `gtid_mode=ON` の場合: CDC は開始位置の GTID セットの次から開始します。** Debezium は、ソースの `gtid_mode` がちょうど `ON` のときだけ GTID で位置を決めます: そのときは開始位置とともに記録された GTID セットにないすべてのトランザクションをストリーミングし、開始位置の binlog `file:position` は無視します(`OFF`、`OFF_PERMISSIVE`、`ON_PERMISSIVE` では `file:position` を使います)。したがって `ON` のソースでは GTID セットこそが開始位置であり、Start CDC はまず `gtid_mode` を読み — Start ダイアログで、そして何かを変更する前にもう一度(ここで拒否すると Start は *Start CDC blocked: …* で失敗し、 CDC ステップが失敗した Start の下に、対処法を含む通知全体を表示します) — 使えない開始位置は拒否します:

  | 開始位置 | 対処 |
  |---|---|
  | **GTID セットがない**(手入力した位置、またはバージョン 0.1.565 以前が保存した Manual の開始位置 — GTID セットなしで復元されます): MySQL が保持中のバイナリログ全体をもう一度送り、開始位置より前の変更を再適用してしまう | **Fetch current position** は位置と GTID セットを一緒に記録します。手入力した位置なら、ソースがちょうどその位置で実行済みだった GTID セット(たとえばダンプが記録したもの)も入力してください。0.1.565 以前が保存した Manual の位置は取得し直す必要があります。 |
  | **`gtid_mode` が `ON` でないときに記録された開始位置**(そこから、または GTID セットのない開始位置から開始したスタックの Stop CDC 後の再起動、および最後の開始が `gtid_mode` が `ON` でないときだったスタックのすべての開始を含む) | 次の項目を参照してください。 |
  | **ソースが実行していない GTID セット**(別のサーバーから読んだ、または誤って入力した)、**またはソースがそれ以降のバイナリログをすでにパージしたセット** | CDC に新しい開始位置を与えてください — **「Drop & reload」で Re-run Full Load**、または **Manual** → **Fetch current position** → **Use this start point**(この場合、2 つの位置の間のキャプチャ対象テーブルの変更はレプリケートされないため、「Drop & reload」で再ロードし — CDC only: Aurora DSQL 上で修正し — CHECKSUM で検証してください) — 保持期間が切れたのが原因なら、先に binlog の保持期間を延ばしてください。GTID セットをソースと照合するチェック自体が失敗した場合(接続が切れた、読み取りがタイムアウトした)は、開始位置に問題があるとはわかっていません: ツールからソースに接続できることを確認してから、もう一度 Start CDC を実行してください。 |
  | **`gtid_mode` を読めない**(このセッションにソース接続がない — パスワードはメモリにのみ保持されるため、アプリを再起動すると消えます — または読み取りに失敗した) | Connect ステップでソース接続をテストし直してから、もう一度 Start CDC を実行してください。 |

  Manual カードで **Fetch current position** の後に位置を編集すると — 位置を空のままにしたり誤って入力したりした場合も — 取得した GTID セットは破棄され(取得した位置で読んだものなので)、GTID セットを編集すると記録されたテーブル定義が破棄されるため、上記の開始位置チェックは警告だけになります。入力する GTID セットは MySQL の GTID セットでなければなりません(`<server UUID>:<interval>` をカンマ区切り、たとえば `3E11FA47-71CA-11E1-9E33-C80AA9429562:1-100`): Start CDC はそれ以外のテキスト — 一緒にコピーされた引用符や `SET` 文など — をすべての `gtid_mode` で拒否します。

- **MySQL: `gtid_mode` は Full Load の前に決め、カットオーバーまで維持してください。** `gtid_mode` が `ON` でないときに記録された開始位置では、ソースが `ON` になった後に CDC を開始できません: MySQL は GTID なしで書かれた変更を GTID では送れないため、その変更でコネクタを停止させるか、エラーなしでスキップします。その開始位置を保つには、カットオーバーまで `gtid_mode` を `ON_PERMISSIVE` に戻すか(CDC は `file:position` でストリーミングします)、CDC に新しい開始位置を与えてください — Stop CDC 後の再起動(ストリーミングしたことのあるスタック)では、先に **Delete CDC infrastructure** して再デプロイした後に: **「Drop & reload」で Re-run Full Load**、または **Manual** → **Fetch current position** → **Use this start point** の後、その間に変更されたテーブルを「Drop & reload」で再ロードし(CDC only: Aurora DSQL 上で修正)、Start CDC して CHECKSUM で検証します。新しいスタックにはコミット済みオフセットがないため、CDC は開始位置からちょうど開始します — 保持している開始位置が記録されたときすでに `gtid_mode` が `ON` で、その後も `ON` のままなら、その位置から、そうでなければ上記のとおり新しい開始位置から。
  - **Start CDC が拒否するもの。** そのような開始位置からの開始、そしてそこから、または GTID セットのない開始位置から開始したスタックの Stop CDC 後の再起動(`file:position` でストリーミングしたため、続きに使える GTID セットがない)— セッションにもう開始位置がなくても(接続したスタック、リセットしたセッション)同じです。Start CDC はソースコネクタを開始するたびにソースの `gtid_mode` を CDC スタックに記録し(Stop CDC はその記録を保持します)、`ON` のソースでは、最後の開始が `gtid_mode` が `ON` でないときだったスタックの開始をすべて拒否します — Stop CDC 後の再起動だけでなく、新しい開始位置も拒否します。そのスタックはその開始から `file:position` でストリーミングしたため、コミット済みオフセットの GTID セットはそこで進まなくなっているからです。
  - **CDC のストリーミング中は `gtid_mode` を変更しないでください。** コネクタの次の自動再起動で反映されてコネクタを停止させたり、エラーなしで変更をスキップしたりすることがあり、ツールはそれを防げません: 先に Stop CDC してください。
  - **以前のバージョン。** バージョン 0.1.566 以前が最後に開始したスタックには記録がなく(ある開始がモードを読むまで)、0.1.565 以前が記録した開始位置にはモードが記録されていません: そのようなソースはカットオーバーまで `ON` 以外のままにするか、新しいスタックで (先に Delete CDC infrastructure して再デプロイ)CDC に新しい開始位置を与えてください。
- **MySQL で `gtid_mode=ON` の場合: バージョン 0.1.565 以前が開始したパイプライン。** これらのバージョンは Debezium が開始の基準にする GTID セットを空にしていたため、`gtid_mode=ON` のソースでは MySQL が、すべての Start とコネクタのすべての自動再起動のたびに、保持中のバイナリログ全体を送り直していました。書き込みは収束しましたが(sink は冪等)、古い値が再適用され、一意キーの衝突はデッドレターになることがあり、保持されたログのどこかに — 開始位置より前であっても — 解析できない DDL があるとすべての Start が停止しました。実行中のパイプラインは **Stop CDC** → **Start CDC** を一度行うまでその動作を続け、その後は停止した位置から続行します: Stop の時点で sink が適用していなかった変更は CDC トピックから届くため、ギャップがないのはトピックがまだその変更を保持している間だけです ([§4.3](04-cdc-and-dsql-constraints.md#43-ギャップのない-full-load--cdc-ハンドオフ))。Manual の位置(CDC only を含む)から開始したパイプラインは、その Start が *the source has purged binary logs CDC's GTID set does not cover* で失敗することがあります: Stop CDC の後、カットオーバーまでソースの `gtid_mode` を `ON_PERMISSIVE` に変更し(RDS と Aurora ではパラメータグループの変更)、Start CDC を行ってください — 停止した位置から `file:position` で、 CDC が停止した時点で sink が適用していなかった変更を CDC トピックがまだ保持している間は欠落なく再開します(binlog の保持期間も切れていた場合、その Start は代わりに失敗します)。または、メッセージのとおり CDC に新しい開始位置を与えてください: このスタックはストリーミングしたため、先に **Delete CDC infrastructure** して再デプロイし、次にすべてのテーブルについて **「Drop & reload」で Re-run Full Load** (CDC only: **Manual** → **Fetch current position** → **Use this start point** の後、その間に変更されたテーブルを Aurora DSQL 上で修正)、その後 Start CDC して CHECKSUM で検証します。以前のバージョンで `gtid_mode=ON` のソースに対して実行したパイプラインは、カットオーバーの前に CHECKSUM で検証してください。

### CDC が解析できない MySQL の DDL 文

- **MySQL: Debezium が解析できない DDL 文は、ソースサーバーのどこで実行されても CDC を停止させます。** Debezium は binary log のすべての DDL 文を自身の MySQL 文法で解析します — キャプチャ対象だけでなくサーバー上のすべてのデータベースとテーブルについて、ストアドルーチン・トリガー・ビュー・アカウントの文も含めて — 何かをフィルタリングする前にです。そしてツールの設定では、解析できない文をスキップせずに停止します。ソースコネクタはその文の直前で停止し、その位置は文を越えて進めません: Retry CDC も、Stop CDC 後の Start CDC も、再びその文で停止します。CDC ステップが原因を示します — Start CDC のエラーで、または開始後であればそのコネクタの Pipeline health 行とエラー通知で ([§4.6](04-cdc-and-dsql-constraints.md#パイプラインの健全性と-change-flow)) — そして引用符で囲まれた値を隠したうえで、その文の先頭部分を表示します。CDC を停止させるのは開始位置以降の文だけです。
  - **解決方法。** CDC を Stop してから **Delete CDC infrastructure** して再デプロイしてください: スタックはストリーミングしたため、新しい開始位置には新しい空のトピックが必要です (それまでは Full Load ステップが新しい開始位置を、Start CDC がより新しい開始位置を拒否します)。その後、その文より後の開始位置を CDC に与えてください: すべてのテーブルについて **「Drop & reload」で Re-run Full Load** を実行する(Full load + CDC。その文がキャプチャ対象テーブルを変更した場合は、先にステップ 1 の Evaluation と Schema Conversion を再実行)か、**Manual** → **Fetch current position** → **Use this start point** を選びます。その場合、CDC が停止した位置とその位置の間の変更は複製されないため、それらのテーブルを「Drop & reload」で再ロードし(CDC only: Aurora DSQL 上で修正)、CHECKSUM で検証してください。再ロードすると開始位置が Automatic に戻るため、新しいスタックで **Start CDC** する前に Manual を選び直してください。コネクタログの *binlog reader near position* を開始位置として使わないでください: それは失敗した文が始まる位置です。
  - **開始位置を移しても解決しない場合。** あるテーブルの定義自体が文法のサポートしない構文を使っていると、ソースからスキーマを構築するすべての Start(初回の Start、新しい開始位置からの Start、失われたスキーマ履歴を再構築する Start)は開始位置にかかわらずその定義を読む途中で停止します: ソースでその定義を変更してから Stop CDC と Start CDC を行うか、そのサーバーは Full load only で移行してください。繰り返し実行される文(スキーマ移行ツール、スケジュールされたジョブ)は、実行されるたびに CDC を停止させます。
  - **スキップのオプションはありません。** ツールは CDC が解析できない文をスキップする方法を提供しません: スキップした文は、その後の行がエラーなしで誤った列に書き込まれる原因になり得ます。PostgreSQL ソースは影響を受けません: その変更ストリームには DDL が含まれません。

### 外部キー

- **カスケードする外部キー動作は CDC で複製されません。** サーバー側の `ON DELETE/UPDATE CASCADE` (および `SET NULL`/`SET DEFAULT`)アクションはソースエンジンの*内部*で発生し、変更ストリームに捕捉されない場合があるため、CDC は適用できません — ソースがカスケードした子行がターゲットに残されます(MySQL ソースの場合、InnoDB が binlog に書き込まないまま実行します)。ツールは外部キーを DSQL 上で **カットオーバー時** に(レプリケーション中は決してしません)再作成します: キーはそれでもすぐに追加されますが(`NOT VALID`)、それらの孤立した行で Aurora DSQL の **ロード済みの行の検証が失敗** します — カットオーバー画面がそのキーを示し、行数を数えて一覧し、MySQL ソースでは **I've cut over** はキーが検証されるまで、またはその検査なしでカットオーバーすると選ぶまで待ちます — そして **Validation の孤立チェック** も報告するため、暗黙のうちに乖離することはありません。 Evaluation はそうしたテーブルを **MANUAL** としてフラグします。自動アクションはアプリケーション内の明示的な子行の文で置き換え、乖離を確実に捕捉できるよう **最終カットオーバー比較の前にソースの書き込みを静止(quiesce)させてください**。
- **Aurora DSQL が検証できなかった外部キーは `NOT VALID` のまま残ります。** キーは配置済みで、すべての新規書き込みに強制されます: 存在しない親を指す挿入やキーを変える更新は拒否され(`23503`)、まだ参照されている親行の削除やキー変更も拒否されます(`NO ACTION` / `RESTRICT`。`CASCADE` と `SET NULL` は通常どおり動作します)。既存の行は再検査されません: そうした行のキー以外の列の更新、削除、既存の親を指すようにすることはできますが、削除して再挿入する形の保存は新しい孤立行と同じく拒否されます。行を修正し(トランザクションあたり最大 3,000 行ずつ)、**Validate again** が成功するまで、キーは証明されません。

### 容量とコスト

- **1 つの CDC パイプラインがキャプチャできるテーブルの数には上限があります: 一般的な名前なら約 80〜160 個です。** CloudFormation はパラメータの値 1 つを 4,096 バイトに制限し、CDC スタックはキャプチャするテーブル(テーブルのリストとシンクのトピックのリスト)をパラメータで受け取るため、1 つのパイプラインがキャプチャできるのは最大で約 4,097 ÷ (L + 11) 個のテーブルです。L は修飾されたテーブル名(MySQL では `database.table`、PostgreSQL では `schema.table`)の平均バイト長です: 15 バイトの名前なら約 155 個、 20 なら 130 個、30 なら 100 個、40 なら 80 個です。Evaluation は 1,000 個のテーブルまで許可し、 Full load only にはこのような上限はありません。
  - **Deploy CDC infrastructure と Start CDC は、これより大きなキャプチャを拒否します。** 何かをアップロードまたは作成する前に拒否します(*Too many tables for one CDC pipeline*。パラメータとそのサイズを示します)。Deploy をクリックするまで、デプロイのフォームはパラメータが最悪の場合に収まらない可能性があるときに警告します(*Possibly too many tables for one CDC pipeline*)。
  - **Full load + CDC では Full Load を止めません。** ロードの前に Full Load ステップが警告し(*Too many tables for one CDC pipeline*、または *Possibly too many tables for one CDC pipeline*)、選択したテーブルのうち約何個を 1 つのパイプラインがキャプチャするかを示します。それでもすべてのテーブルをロードし、CDC を開始する前に、CDC がキャプチャする必要のないテーブルの選択を外せます([第 13 章](13-excluding-tables-and-columns.md)の「Full Load 後にテーブル集合を変更する (Full load + CDC)」を参照): それらのテーブルはロードされたまま Aurora DSQL に残り、CDC と Validation はそれらをスキップします。ロードが別々のスナップショットで読む部分に分けた MySQL テーブル (*Reader shards per large table* に 2 以上を明示的に指定、[§3.8](03-full-load.md#38-並列ロード)) は例外です: リーダー 1 つでロードし直す(Drop & reload)まで選択を外せません。
  - それ以外の場合は、この CDC パイプラインでキャプチャするテーブルを減らす(テーブル一覧で選択を外す)か、 Full load only を使用してください。
- **MySQL: 分割して読んだテーブルは CDC が再生して初めて一貫します。** *Reader shards per large table* に 2 以上を明示的に指定すると、binlog の開始位置からの Full load + CDC のロードは大きな MySQL テーブルを主キー区間に分け、区間ごとに自身のスナップショットで読みます([§3.8](03-full-load.md#38-並列ロード))。Full Load の開始位置から開始した CDC がそのテーブルを再生するまでは、読み取り中にキーが変わった行が Aurora DSQL に 2 つあるか 1 つもないことがあり、2 つの区間にまたがるトランザクションは半分だけ反映されていることがあります — 行数は等しいまま: ROW_COUNT の検証はこれに気づかず、CHECKSUM は気づきます。そのため、そのようなテーブルをその再生なしに残す経路(選択を外す、Full load only、より後の開始位置からの Start CDC)は、テーブルをリーダー 1 つでロードし直す(Drop & reload: Append はそれらの行をそのまま残します) まですべて拒否されます。Full load only とより後の開始位置は、CHECKSUM モードの Validation がそのテーブルの一致を確かめた場合にも許可されます。選択を外すには CDC を開始する前のロードし直しが必要です: CDC の最初の Start からテーブルの集合は固定されます。既定ではどのテーブルもこのようには読まれず、Full load only の実行のテーブルも、先頭のキー列を含まないユニークキーを持つテーブルもこのようには読まれません: それらは 1 つのリーダーセッションが 1 つのスナップショットから読みます。
- **CDC はデプロイされている間は課金対象です。** ストリーミングパイプライン (MSK Serverless + MSK Connect、および作成した場合は NAT ゲートウェイ)は、実行されている間ずっとコストが発生します。Cut over 後は cdc-stack を削除してください。Full Load のみを実行する場合、ストリーミングインフラはプロビジョニングされません。

### Aurora DSQL が保持できない値

- **ターゲット列が正確に保持できない値は、変換せずに拒否します。** 対象は次のとおりです:
  - `boolean` 列に入る 0 または 1 以外の数値(`2` を保持する MySQL の `TINYINT(1)`、または CDC で整数型に変更された PostgreSQL の `boolean`);
  - `numeric(p,s)` 列が保持するより多い小数桁;
  - 整数列に入る小数。

  通常は、Step 1 の後でソースの型が広げられたか、Schema Conversion でより狭い型を選んだときに起こります。 Full Load はそのテーブルを停止します(テーブル全体の失敗)。CDC はその行をデッドレターにしてバナーを表示します。以前のバージョンのツールでデプロイした CDC インフラは、削除して再デプロイするまで変わった値を書き込み続けます。Schema Conversion で値を保持できる型を列に指定して(**Replace** で再適用)リロードするか、ソースデータをクリーンアップしてください。精度なしの `numeric` ターゲット(Schema Conversion が警告する Aurora DSQL の既定値 `numeric(18,6)`)は、設計どおり PostgreSQL の制約なし `numeric` を引き続き小数 6 桁に丸めます。確認しない対象: `numeric` 列に入る `FLOAT`/`DOUBLE` の値。

- **以前のバージョンがデプロイした CDC インフラでの 1582-10-15 より前の日時と MySQL の 0–99 年。** Full Load は `DATETIME`、`timestamp`、`timestamptz`、`DATE`、`date` をそのまま保存します。MySQL が文書化している最小値 `1000-01-01` や、.NET の `DateTime.MinValue` と Go のゼロ値 `time.Time` が書き込む `0001-01-01` も同じで、CDC もシンクプラグイン v54 からはそうします。
  - 以前のシンクは 1582-10-15 より前の `DATETIME`・`timestamp`・`timestamptz` の値をユリウス暦で数日ずらして書き込み(`1000-01-01` を `0999-12-27` に、`0001-01-01` を `0001-01-03` に)、グレゴリオ暦への改暦で飛ばされた 10 日間(1582-10-05〜1582-10-14)の `DATE`・`date` の値を 10 日後の日付で書き込みました(`1582-10-10` を `1582-10-20` に)。以前の MySQL ソースは `DATETIME`・`DATE` の 0–99 年を 2000–2069 年または 1970–1999 年として読みました(`0001-01-01` を `2001-01-01` に)。デッドレターにはならず ROW_COUNT も一致したままなので、CHECKSUM でしか分かりません。**Delete CDC infrastructure** して再デプロイし、そのようなテーブルを再ロード (Drop & reload)してから CHECKSUM で検証してください。
  - ただし PostgreSQL ソースでは、Debezium のスナップショットがコピーする行(すべての CDC only の Start、再スナップショット、Manual の開始点。 [§4.3](04-cdc-and-dsql-constraints.md))はシンクに届く前に JDBC で読み取られるため、シンクプラグインに関係なく、 1582-10-05〜1582-10-14 の `date` や `timestamp` は 10 日後の値になり、BC の値は紀元前(BC)の表示を失います (`0044-03-15 BC` が `0044-03-15` に)。1582-10-15 より前の `timestamptz` はユリウス暦で読まれて数日ずれます(`1000-01-01` は 5 日後、`0001-01-01` は 2 日前)。そのようなテーブルは **Full load + CDC** で移行し (スロットの引き継ぎはスナップショットを取りません)、CHECKSUM で検証してください。
- **MySQL のゼロの日付と不正な日付。** MySQL は Aurora DSQL に値のない日付を保存できます: ゼロの日付 `0000-00-00`、月や日がゼロの日付(`2024-00-15`)、ゼロの `TIMESTAMP`、そして `ALLOW_INVALID_DATES` ではその月にない日(`2024-02-31`)です。`sql_mode` に strict モード、`NO_ZERO_DATE` または `NO_ZERO_IN_DATE` がないか、列の `DEFAULT` がゼロの日付であると、こうした値が入ります。Evaluation の `ZERO_DATES` 項目 ([第 2 章 §2.1](02-evaluation-and-schema-conversion.md))が日付列と、それを持つ行を数えるテーブルごとのクエリを示します。Full Load はこうした値を、同梱の CDC コネクタ(Debezium)がバイナリログを読んで書き込むとおりに書き込むため、どちらの経路が書いた行でも同じになります:
  - `DATE` または `DATETIME` 列のゼロの日付(年・月・日のいずれかがゼロ)は、列が NULL を許せば NULL になり、 `NOT NULL` の列では列の `DEFAULT` が日付ならその値(`CURRENT_TIMESTAMP` などの式は除く)、そうでなければ `1970-01-01`(`DATETIME` では `1970-01-01 00:00:00`)になります;
  - ゼロの `TIMESTAMP` は、列が NULL を許すかどうかに関係なく `1970-01-01 00:00:00` UTC になります;
  - その月にない日は `1970-01-01`(`1970-01-01 00:00:00`)になります。Debezium が読めない日付の代わりに入れる値です(同梱のコネクタはその代わりにそこで停止します。下記)。

  こうした値があったテーブルには、列ごとの件数と何になったかを記した WARNING 行がアクティビティログに 1 行残ります(値は残しません)。Validation はソースの値を同じように置き換えてからチェックサムを計算するため、こうした値だけが異なるテーブルは一致し、それ以外の違いはそのまま表れます。引き継がれないもの:

  - **CDC はその月にない日で停止します。** ソースコネクタは、そうした日付を持つ行のバイナリログの変更を読めません — 移行するテーブルだけでなく、バイナリログが記録するすべてのテーブルで — そのためその変更で停止し、再起動のたびに同じ変更でまた停止します。そうした行の修正そのものがそうした変更であるため、CDC の開始位置が記録される前に修正してください: **Full load + CDC** では Full Load の前、**CDC only** では **Start CDC** の前です。その位置の後に修正した場合は、**Start CDC** の前に CDC により新しい開始位置を与えてください("Drop & reload" で **Re-run Full Load**)。CDC がすでにそこで停止した場合は、より新しい開始位置からしか続行できません(この節の最初の項目)。
  - **そうした日付を持つ主キー。** Full Load はキー列の値を保存されたままにします: 固定の日付(`1970-01-01` または列の `DEFAULT`)として書き込むと、そうしたキーを持つ行が 1 つのキーに重なるためです — 互いのキー、またはその日付を持つ行のキーに。Aurora DSQL は保存された値を拒否するため(`22008`)、そうした行は隔離され、Validation がその違いを報告します。CDC はそうした行の変更を固定の日付のキーで書き込むため、そのキーを持つ行を上書きまたは削除することがあります。Full Load の前にソースでそうしたキーを修正してください。
  - **そうした列にかかる一意キー。** Full Load は一意キーの列の値も保存されたままにします: 固定の日付として書き込むと、異なるゼロの日付や不正な日付が 1 つの値に、または別の行が持つ値になり、ロードがその重複で失敗するためです。Aurora DSQL は保存された値を拒否するため(`22008`)、そうした行は隔離され、Validation がその違いを報告します。CDC はそうした行の変更を固定の日付で書き込み、別の行がその値を持つ場合はデッドレターにします (`23505`)。先にソースでそうした値を修正してください。
  - **アプリケーションの SQL。** Aurora DSQL は `INSERT`、`UPDATE`、`WHERE` のそうした日付を拒否し(`22008`)、そうした日付との比較が見つけていた行 — 論理削除の慣用句 `deleted_at = '0000-00-00 00:00:00'`、または `deleted_at = 0`(MySQL は日付と比較される数値 0 をゼロ日付として読みます。Aurora DSQL は日付を数値と比較しません、`42883`) — は、上記のとおり今は NULL、列の `DEFAULT` または `1970-01-01` を持ちます。カットオーバーの前に、そうした日付を書き込むコードを変更し、代わりに `IS NULL` やその値と比較してください。そうした日付と比較するビューは Schema Conversion が報告し(その `CREATE VIEW` は失敗します)、そうした文は Query Converter が報告します。

### PostgreSQL 固有の事項

- **PostgreSQL: CDC はほとんどの拡張機能の型を運びません。** 同梱の CDC コネクタ(Debezium)は、拡張機能(extension)が定義する型を名前だけで識別し、知っているのは 6 つです: `citext`、`hstore`、`ltree`、 `isbn`、PostGIS の `geometry` と `geography`(およびそれらの配列)。それ以外の拡張機能の型の列は、すべての変更イベントから除かれます。たとえば pgvector の `vector`、`halfvec`、`sparsevec`、 `cube`、`seg`、`lquery`、`isbn` 以外の `isn` の型です。CDC が挿入した行はその列に NULL(またはその `DEFAULT`) を受け取り、更新はその列をそのまま残し、デッドレターは生じません。その列が Aurora DSQL で `DEFAULT` のない `NOT NULL` なら、代わりに Aurora DSQL は CDC がそのテーブルに書き込むすべての挿入と更新を拒否します(`23502`、デッドレター化)。Full Load はその列を運ぶため、CDC で届いた行だけが異なり (CDC only ではスナップショットの行も)、Validation の CHECKSUM がそれを示します。Evaluation (`CDC_UNCARRYABLE_COLUMN`)はよく使われる拡張機能のそうした列を示し、CDC の前提条件チェック (*Every column's type can be carried by CDC*)はソースのカタログを読んでそのすべてを見つけます。 CDC が運べない組み込み型と同じです ([§4.2](04-cdc-and-dsql-constraints.md#cdc-中のソーススキーマドリフトの検出と対処))。CDC をデプロイする前に決めてください: 列を除外する([第 13 章](13-excluding-tables-and-columns.md))、ソースで CDC が運ぶ型(`text`) に変える、テーブルを外して Full load only で移行する、または差異を受け入れ、カットオーバーの前にそのテーブルへの書き込みを止めて **Drop & reload** で再ロードする、のいずれかです。そうした型(または CDC が運べない他の型)の主キー列はさらに深刻です: CDC はその列を各変更のキーからも除くため、テーブルの変更を残りのキー列だけで適用し、DELETE はそれらを共有するターゲットの行をすべて削除します。キー列は除外できないため、CDC の前提条件チェックがそのようなテーブルの移行を止めます(**Full load + CDC** では Full Load の前から): テーブルを外して Full load only で移行するか、ソースでキー列を CDC が運ぶ型に変えてください。Schema Conversion でその列を含まない主キーに変えたテーブルは止めません: CDC はそのテーブルの変更をそのキーで適用し、その列は同じ型の他の列と同じように扱います(ただし、ソースの主キー列は除外できません)。
- **PostgreSQL: ネットワークアドレスの列をストリーミングできるのは、バージョン 0.1.592 以降がデプロイした CDC インフラだけです。** `inet`、`cidr`、`macaddr`、`macaddr8` の列は Aurora DSQL でも型を保ち、そうした値を Aurora DSQL がこれらの型として受け付ける形で書き込めるのはシンクプラグイン v58 以降だけです。それより前のバージョンがデプロイした CDC インフラでは、Start CDC と Retry CDC がそうした列を持つテーブルを拒否し (*This CDC infrastructure cannot stream network-address columns*、テーブル名を示します)、Full load + CDC では Full Load ステップがロードの前に警告しますが、ロードは止めません。拒否されたテーブルは、CDC インフラを削除 (**Delete CDC infrastructure**) して再デプロイするか (その代償は [第 13 章](13-excluding-tables-and-columns.md#集合がロックされる理由)の「削除後に再び CDC を開始する」を参照。ロードの前ならストリームの位置は失われません)、CDC から外し、書き込みが止まってから Full load only の移行でコピーしてください。Fix target schema は、ソースが追加したこれらの型の列を保留し、代わりに `text` として追加する文を示します。数えるのは CDC が送る列だけです: キャプチャから除外した列や STORED の生成列は数えません。テーブルは、Start CDC と Retry CDC が開始の前に読み取る Aurora DSQL の列の型で判定します: ツールが Aurora DSQL でそのテーブルをまだ読み取っていなければ、Start CDC のセクションは拒否せず、警告だけを表示します (*Start CDC will check network-address columns*)。その場合は Start CDC がその読み取りで判定し、Start CDC がテーブルを拒否しない限り再デプロイは必要ありません。その読み取りに失敗すると、Start CDC は何も変更せずにそうしたテーブルで止まります (*Could not check network-address columns on Aurora DSQL*): Aurora DSQL を読み取れるようになったら、もう一度実行してください。バージョン 0.1.591 以前がそうした列を `text` として作成したテーブルは、**Drop & reload** がその列を本来の型にしてテーブルを作り直すまでは、どのプラグインでもストリーミングできます。ただし `inet` の主キーは例外です。
- **PostgreSQL: `text` として保存した `inet` の主キーには、バージョン 0.1.602 以降がデプロイした CDC インフラ (シンクプラグイン v60) が必要です。** それより古いインフラは、Full Load が `1.2.3.4/32` と書いたホストアドレスを `1.2.3.4` と書くため、更新では行がもう 1 行でき、削除ではその行が残ったままになります。キーを `inet` にしてテーブルを作り直すか、**Delete CDC infrastructure** して再デプロイしてください。型が `inet` に対するドメインであるキーには、前者しか効きません。再デプロイの後、以前の CDC の実行や別のツールが行を `1.2.3.4` として書いたテーブルは、CDC を開始する前に **Drop & reload** で再ロードしてください: CDC は `1.2.3.4/32` を探すようになり、そうした行を見つけられません。**CDC only** には再ロードするための Full Load ステップがなく、以前の Full load + CDC の実行が残したレプリケーションスロットから続ける場合を除いて、最初の開始時にすべての行をもう一度コピーします。そのため、キーが別の形で保存されている行は、更新されたときだけでなく、開始した時点で 1 行ずつ増えます。
  - 別のツールが `pg_dump` や `COPY` のようにキーを `1.2.3.4` と書いた場合で、CDC がネットマスクを付けて書くときは、CDC を開始する前に、ネットマスクを付けてテーブルをロードし直すか、そうしたキーをネットマスク付きの値に書き換えてください。CDC がすべての行をコピーする場合は、開始する前にテーブルを空にするだけで十分です。
  - このツールの Full Load が行を書いた場合で、CDC がネットマスクなしで書くとき (古い CDC インフラ、または `inet` に対するドメイン) は、先に上記の方法で対処してください。テーブルを作り直して再ロードするには、マイグレーションの種類を Full load + CDC に切り替えます。

  そうしたキーは Start CDC が知らせます。
- **PostgreSQL 17/18 ソース — バージョン固有のエッジ 4 点（いずれも移行を止めません）。** PG 13–18 をサポートします。17・18 では次の 4 点に注意してください:
  - **`interval` の `infinity`/`-infinity`**（PG17 で新規）: Aurora DSQL の `interval` 入力はこれらの値を拒否します。そのため *無限* の `interval` を持つ行は Full Load 中に **隔離（quarantine）** され（隔離カウントに表示）、Validation で count/checksum の不一致として表面化します。ただし CDC はこれを暗黙のうちに **0** の interval（`00:00:00`）として運び、CHECKSUM 検証でしか分かりません。有限の interval は影響を受けず、`date`/`timestamp`/`timestamptz` の `infinity`/`-infinity` も同様です: Full Load と CDC（シンクプラグイン v54 以降、ストリーミングでもスナップショットでも）のどちらも `infinity` として保存します。 **対処:** 無限の `interval` の行は、その列を移行する前、または CDC を開始する前にリモデリング（例: 有限のセンチネル値）してください。以前のバージョンがデプロイした CDC インフラでは、**Delete CDC infrastructure** して再デプロイし、タスクが停止していなくても、そのようなテーブルを再ロード（Drop & reload、または次の Start が提示する再スナップショット）してから CHECKSUM で検証してください。
  - **VIRTUAL 生成列**（PG18 の既定の種類）: Aurora DSQL は `GENERATED ALWAYS AS (expr) STORED` をサポートし値を自ら維持するため、STORED 列は **保持**されます（書き込みでその列を省けばよく、Full Load と CDC シンクはそうします）。**VIRTUAL** 列は通常の列として作成され **MANUAL/LOSS** として表示されます: Full Load がソースの計算値を実体化するのでターゲットは最初は正しいものの、その後は何も維持せず、VIRTUAL 列は論理レプリケーション自体ができないため CDC も運びません。 **対処:** カットオーバー前にアプリケーションで再計算してください。**apply の前に** 決めてください: DSQL は列から式を DROP できますが ADD はできません。
  - **`NOT NULL … NOT VALID`**（PG18 で新規）: その列には制約より前の NULL が残っていることがあり、ソースはそれらの行を検査していません: Aurora DSQL では `NOT NULL` なしで作成されるため Full Load はそれらの行をロードし、**MANUAL/LOSS** (`PG_NOT_NULL_NOT_VALID`) としてフラグが立ちます。カットオーバー後はターゲットがその列の NULL を受け付け、Aurora DSQL は後からその列に `NOT NULL` を追加できません。 **対処:** 規則を保つには、Schema Conversion がそのテーブルを適用する前に、ソースでそれらの行に値を入れて `ALTER TABLE … VALIDATE CONSTRAINT` を実行し、Evaluation を再実行してください。
  - **CDC コネクタのカバレッジ**: 同梱の Debezium PostgreSQL コネクタ自体のテスト対象は PG16 までですが、CDC は PG17/18 でもエンドツーエンドでテスト済みです。 **対処:** PG18 では `idle_replication_slot_timeout` が `0`（無効）であることも確認し、アイドル期間に CDC スロットが自動的に無効化されないようにしてください。

---

## 6.3 デプロイの制限(AWS ホスト形態)

- **単一タスクのコントロールプレーン。** ツールは**単一の** ECS Fargate タスクとしてデプロイされ、1 を超えて増やすべきではありません。AWS ホスト形態のデプロイでは、 **ジョブ / セッションの状態はどちらもマネージド S3 バケット**(`jobs/` + `sessions/` プレフィックス)に durable に保持されるため、タスクが置き換わっても(デプロイ、クラッシュ) 進行を失わず**再開**します — 再開は最後に記録された状態遷移地点に戻り、進行中だった正確なバッチではありません。単一タスクの上限は状態の durability ではなく、**単一ライターのオーケストレーション**(CDC デプロイの調整とインメモリのセッション状態)によるものです。エフェメラルストレージ上のローカル SQLite はローカル開発時のフォールバックにすぎません。
- **組み込みのアプリ認証はありません。** アプリは ALB の**オプションの Cognito** ゲートに依存します。インターネットに公開するデプロイでは Cognito を有効にしてください — デプロイテンプレートは、Cognito なしでインターネットに公開する安全でない組み合わせをブロックします。
- **認証情報はセッションごと、かつメモリ内のみです。** 決して永続化されず、再起動するとソース / ターゲットの接続情報を再入力する必要があります。

---

**次へ:** [7. Performance and tuning →](07-performance-and-tuning.md)
