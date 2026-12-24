# 9. Query Converter と AI DBA

_言語: [English](../en/09-query-validation.md) | [한국어](../ko/09-query-validation.md) | **日本語**_

> **前へ:** [8. テストと検証](08-testing-and-verification.md)

スキーマとデータを移行するだけでは終わりではありません。アプリケーションの **クエリ**も Aurora DSQL で動作する必要があり、しかも*快適に*動作しなければなりません。 **Query Converter**（サイドバーにある任意のツール）は、ソースのクエリ 1 つを Aurora DSQL に変換し、ターゲットで読み取り専用でテストし、そして AI 補助を有効にすると **AI DBA** が DSQL 向けに効率的に書き換え、その改善を証明する場所です。

この章ではそのワークフローを扱います。ソースには決して書き込まず、ターゲットに DML を実行することもありません。

---

## 9.1 クエリを変換する

ソース向けに書かれた文を貼り付けると、スキーマ変換と同じ決定論優先（deterministic-first）エンジンを使って Aurora DSQL（PostgreSQL）へ変換し、次のように分類します。Convert ステップは入力をソースの方言（Connect で選んだ **MySQL** または **PostgreSQL**）としてパースします。

- **AUTO** — 決定論的に変換完了。すぐにテストできます。
- **MANUAL** — 変換はされましたが、確認が必要です（DSQL で注意点のあるイディオム）。

また、MySQL のイディオムを**書き換え**、DSQL で問題となるものを**フラグ**します。例: `ON DUPLICATE KEY UPDATE` → `INSERT ... ON CONFLICT DO UPDATE`(MANUAL — 競合ターゲットは自分で確認)、 `JSON_UNQUOTE(JSON_EXTRACT(...))` → `JSON_EXTRACT_PATH_TEXT`、MySQL の `HAVING` エイリアス参照のインライン化、そして行ロック: `SELECT ... FOR UPDATE` はそのまま残し、Aurora DSQL はクエリが返した行だけをコミット時に検査するため、アプリケーションは SQLSTATE 40001 でトランザクションを再試行し、確認してから挿入する処理（check-then-insert）には一意キーが必要になる（MySQL のギャップロックはもう他のトランザクションの挿入を止めない）という注記を付けます。Aurora DSQL がサポートしない `FOR SHARE`（`LOCK IN SHARE MODE`）と `FOR NO KEY UPDATE` は `FOR UPDATE` になります。`SKIP LOCKED` と `NOWAIT` はそのまま残してフラグを付けます。何もロックされないため、`SKIP LOCKED` はスキップする行がなくワーカーが同じ行を受け取り、`NOWAIT` は失敗することがないからです。そして Aurora DSQL が書かれたままでは拒否するロック（集計、`GROUP BY`、`DISTINCT`、ウィンドウ関数または `UNION` と一緒に使うもの、または外部結合で `OF` なしに使うもの）には、代わりに使う書き方を添えてフラグを付けます。Aurora DSQL にないテーブルロック（`LOCK TABLES`、PostgreSQL の `LOCK`）、`DECLARE ... CURSOR`、アドバイザリーロックの呼び出し（`pg_advisory_lock()`）は、書かれたまま残し、代わりにすべきことを添えてフラグを付けます。MySQL では引用符なしで使えても PostgreSQL が予約している名前（`user`、`end`、`offset`、`do` など）は、引用符で囲んで小文字で書きます（`"user"`。ソースが `user` と書く列に Schema Conversion が付ける名前です）。Evaluation を実行済みなら、Evaluation が一覧にしたテーブルとその列はソースの表記どおりに書き、結果の列はクエリが付けた名前をそのまま保ちます（`SELECT user` は `SELECT "User" AS user` になります）。`AS` の後のラベルは書かれたまま残ります。`SET time_zone = '+09:00'` は `SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE` になります（タイムゾーン名なら `SET TIME ZONE 'Asia/Seoul'`）。書き換えられないもの（指すタイムゾーンを Evaluation が判別できなかった場合の `SYSTEM` や `DEFAULT`、`SET GLOBAL`、式）には、代わりに書く文を添えてフラグを付けます。トランザクション内で設定するものにもフラグを付けます。トランザクションがロールバックされるか 40001 で失敗すると Aurora DSQL はその設定を取り消すため、タイムゾーンはトランザクションの外で、新しい接続ごとに設定してください。Aurora DSQL が拒否する `COMMIT AND CHAIN` と `ROLLBACK AND CHAIN`（`WORK` 付きも）は `COMMIT; BEGIN`、`ROLLBACK; BEGIN` になり、ソースのチェーンと同じく次のトランザクションを開始します。何も変えない `AND NO CHAIN` と MySQL の `NO RELEASE` は省き、接続も閉じる MySQL の `RELEASE` にはフラグを付けます。ストアドプログラムの本体の中の `COMMIT` と `ROLLBACK` は書かれたまま残ります。MySQL のセッション `SET` は、Aurora DSQL に同じ設定があれば書き換えます: `SET NAMES utf8mb4`（`utf8`、`SET CHARACTER SET` も）は `SET client_encoding = 'UTF8'` に、`SET [SESSION] TRANSACTION ISOLATION LEVEL REPEATABLE READ`（`SET transaction_isolation = 'REPEATABLE-READ'` も）は `SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ` になります。それ以外の MySQL の設定は書かれたまま残し、代わりにすべきことを添えてフラグを付けます。Aurora DSQL には `sql_mode`、`autocommit`、`foreign_key_checks`、`unique_checks` などの MySQL システム変数がなく、すべてのトランザクションを `REPEATABLE READ` で実行し、サーバー全体の設定（`SET GLOBAL`）もありません。複数の設定をまとめて指定する `SET`（`SET NAMES utf8mb4, time_zone = '+00:00'`）は設定ごとに 1 つの `SET` に分けられ、それぞれ個別に書き換えられるかフラグが付きます。ストアドプログラムの本体の中のものは書かれたまま残り、設定ごとに個別に実行する文を添えてフラグが付きます。MySQL のビット演算子（`^`、`|`、`&`、`<<`、`>>`、`~`）は、Aurora DSQL が別の読み方をする箇所で括弧で囲まれ、MySQL の読み方が保たれます（`2 * 3 ^ 1` は `2 * (3 # 1)` になります）。Aurora DSQL が拒否する連続した比較（`x = y < z`）や、より大きな式の中の `!`（`!x = y`）も MySQL の読み方が保たれます: 内側の比較または `!` は括弧で囲まれるか、もう一方のオペランドが数値なら整数にキャストされます（Evaluation が列の型を読み取った後は、`x = y < z` は `CAST(x = y AS INT) < z` になります）。それより前は、型が分からない値と比べた比較式にフラグを付けます。ビット演算は MySQL と同じく 64 ビットで計算するように書きます: `1 << 40` は `CAST(1 AS BIGINT) << 40` になり、`BIGINT UNSIGNED` や `DECIMAL` のオペランドは `BIGINT` にキャストされ、`FLOAT` や `DOUBLE` のオペランドにはフラグが付きます。Aurora DSQL の `BIGINT` は符号付きなので、最上位ビットが立った結果は負の数になります（`~0` は MySQL では 18446744073709551615、Aurora DSQL では -1）。そのため `~`、負のオペランド、符号を反転したシフト量（`1 << -n`）には、MySQL の数になる式を添えてフラグを付けます。次のものはデータによって変わり、フラグが付かないので、自分で確認してください: `|`、`^`、`>>` に使われた負の数を持つ列、列の値を最上位ビットまで動かすシフト、負または 64 以上になりうるシフト量、9223372036854775808 以上の値を持つ `BIGINT UNSIGNED` や `DECIMAL` の列（この場合、文は範囲外エラーで失敗します）。MySQL のビット値リテラルや 16 進リテラル（`b'101'`、`x'1F'`、`0x1F`）は Aurora DSQL が拒否するビット文字列になるため、代わりに書く数値または `bytea` 文字列を添えてフラグを付けます。`REGEXP_LIKE(s, p, 'i')` は `s ~* p` になりますが、この演算子が大文字小文字を無視するのは A から Z の文字だけです: ほかの文字を含むパターンにはフラグを付け、MySQL がほかの文字を同一視して一致させていた値（パターン `strasse` に対する `Straße`）は一致しなくなります。MySQL が条件として評価する数値（`WHERE qty`、`NOT qty` または `!qty`、`qty AND …`、`qty IS TRUE`、`IF(qty, …)`）は、Evaluation が列の型を読み取った後は `qty <> 0` と書かれます。Aurora DSQL で boolean になる `TINYINT(1)` 列はそのまま残し（Schema Conversion で型を変更した場合はその型として読みます）、型が分からない列や数値でない値（文字列、日付、JSON）には、代わりに書く条件を添えてフラグを付けます。MySQL 5.7 は条件として単独で書かれた小数を丸めますが（`WHERE v` は 0.4 で偽）、MySQL 8.0 と Aurora DSQL は丸めないため、MySQL 5.7 のソースでは Evaluation を実行した後、そのような条件にフラグを付けます。MySQL の `CREATE PROCEDURE`、`CREATE FUNCTION`、`CREATE TRIGGER`、`CREATE EVENT` にはフラグを付けます。ルーチンやトリガーは PL/pgSQL で書き直し、本体の文はここで 1 つずつ変換してください。これらの指摘はすべて **MANUAL** に分類されます。アプリケーションコード全体のアンチパターンスキャン（単調増加キー — `AUTO_INCREMENT`、 serial / `IDENTITY` — と未対応関数）は [第 2 章](02-evaluation-and-schema-conversion.md) を参照してください。

どちらのソースでも、`CREATE INDEX` は Aurora DSQL が受け付ける唯一の形 `CREATE INDEX ASYNC` として書き、始まるジョブについての注記を付けます（`CALL sys.wait_for_job('<job id>')` で待てます）。Aurora DSQL が拒否し、インデックスに不要な部分は省きます: pg_dump の `USING btree`、`ASC` / `DESC`、`CONCURRENTLY`、`COLLATE "C"`、演算子クラス、`WITH (...)`、`TABLESPACE`、`ON ONLY`、MySQL の `USING BTREE`、`ALGORITHM`、`LOCK`。Aurora DSQL が別の方法で作る、または拒否するインデックスには、すべきことを添えてフラグを付けます: 別のインデックス方式、9 列以上のキー、インデックスにできない型のキー（Evaluation が列の型を読み取った後）、MySQL のプレフィックスキー、`FULLTEXT` / `SPATIAL`、スキーマ付きのインデックス名、C 以外のキーの照合順序。ストアドプログラムの本体の中の `CREATE INDEX` は書かれたまま残ります。

> **PostgreSQL ソース。** Convert は **MySQL** のイディオムをトランスパイルするため、上記の書き換え (`ON DUPLICATE KEY UPDATE`、`JSON_UNQUOTE`/`JSON_EXTRACT`、MySQL の `HAVING` エイリアスのインライン化) は PostgreSQL ソースには当てはまりません — PostgreSQL ソースではアプリケーション SQL が既に PostgreSQL であり、 Aurora DSQL でほぼそのまま（PG → DSQL はほぼ同一の方言で）実行されるため、ほとんどのクエリが既に有効な DSQL です。エンジン中立な **Test on target** と **AI DBA** へそのまま進んでください。Convert は PostgreSQL クエリの行ロックにも上記と同じようにフラグを付けます: 楽観的並行性制御のもとでの `FOR UPDATE`、そして `FOR UPDATE` に書き換えられる `FOR SHARE` / `FOR NO KEY UPDATE` です。`COMMIT AND CHAIN` / `ROLLBACK AND CHAIN`（`END AND CHAIN` / `ABORT AND CHAIN` も）は MySQL と同じく `COMMIT; BEGIN` / `ROLLBACK; BEGIN` と書かれます。Aurora DSQL が拒否する `SET` や `BEGIN`（セッションが設定できないパラメータ、たとえば `session_replication_role` や `work_mem`、すべての `SET TRANSACTION`、`REPEATABLE READ` 以外の分離レベル）と、そのようなパラメータの `set_config()` は、書かれたまま残し、代わりにすべきことを添えてフラグを付けます。文字列リテラルは書かれたまま残ります。エスケープ文字列（`E'...'`）と Unicode エスケープ文字列（`U&'...'`）は、`LIKE`・`ILIKE`・`SIMILAR TO` の `ESCAPE` 文字として使われる場合も、次の行の `'...'` に続けて書かれた場合も（2 つの部分の間に `--` コメントがあっても。改行も残ります: PostgreSQL は続きの部分も同じエスケープ文字列として読みます）そのままコピーされ、次の行に続く通常の文字列と `N'...'`・`B'...'`・`X'...'` 文字列は PostgreSQL が読む 1 つの文字列（`'2024-01-'` と `'01'` は `'2024-01-01'`）になります。ルーチンの本体の外でドル引用符で囲まれた文字列は、同じ値の通常の引用符付き文字列になります。`CREATE FUNCTION`、`CREATE PROCEDURE`、`CREATE TRIGGER` は書かれたまま残し、Aurora DSQL が拒否する種類には代わりにすべきことを添えてフラグを付けます。ビット文字列（`B'...'`、`X'...'`）は、Aurora DSQL にビット型がないためフラグが付きます: ビットをテキスト（`'10101'`）または数値で書いてください。Unicode エスケープ識別子（`U&"..."`）は手動レビューとしてフラグが付くので、エスケープではなく実際の文字で名前を書いてください。

元の SQL と変換後の SQL を並べて表示するため、何が変わったのかを正確に確認できます。

---

## 9.2 ターゲットでテストする（読み取り専用）

変換された **SELECT** については、**Test on target** が検証済みの DSQL ターゲット上で `EXPLAIN` を使って計画を立てます。クエリは計画されるだけで**実行はされない**ため、行は読み取られません。**EXPLAIN ANALYZE** トグルをオンにすると、（読み取り専用の）クエリを実際に実行し、実測の所要時間・行数、そして Aurora DSQL の文単位の **DPU コスト見積もり**を取得します。

テストできるものとできないもの:

- **SELECT** → `EXPLAIN`（計画のみ）または `EXPLAIN ANALYZE`（読み取り専用で実行）。
- **DDL** → トランザクション内でドライランし、**ロールバック**します（コミットしません）。
- **DML**（INSERT/UPDATE/DELETE） → ターゲットに対して**決して実行しません**。

判定には、DSQL が文を受け入れたかどうか、受け入れなかった場合は正確なエラー（SQLSTATE 付き）、取得したクエリプラン、そして ANALYZE の場合は DPU コストが表示されます。

**どのスキーマでテストされるか。** スキーマ修飾のないテーブル名（`FROM orders`）はセッションの `search_path` でスキーマに解決されます。**MySQL** ソースでは — データベースがすなわちスキーマであるため — ツールは接続先データベースと同名の DSQL スキーマを自然な既定として使います。**PostgreSQL** ソースでは 1 つのデータベースが複数のスキーマを保持し、テーブルはスキーマ修飾されるため（例: `public.orders`）、同名データベースの既定は通常解決されません — **Test against schema** ピッカーで実際のターゲットスキーマ（例: `public`）を選んでください。`relation "…" does not exist`（SQLSTATE **42P01**）は、そのテーブルがテスト対象スキーマに無いことを意味するだけです — 正しいスキーマを選んで再テストしてください。

> **DSQL プランの読み方:** Aurora DSQL は*分散型*の PostgreSQL 互換エンジンであるため、プランの読み方が少し異なります — §9.4 を参照してください。

---

## 9.3 AI DBA でクエリをチューニングする

**AI 補助が有効になっている**場合（Connect 画面。既定ではオフ）、**Tune with AI DBA** ボタンが表示されます。ただし、変換された SELECT が **Test on target を通過した後にのみ** 表示されます。AI が推測ではなく根拠に基づいた助言を行うには、このクエリの実際の実行プランが必要なため、先にテストすることが必須です。テストを **EXPLAIN ANALYZE** をオンにして実行して **DPU ベースライン**を取得すると、ボタンに現在のコスト（例: *now ≈ 0.03 DPU*）が表示され、その後 AI が書き換えでどれだけ節約できるかを証明できます。

このボタンをクリックすると、アプリ全体の常設 AI パネルが開き、そのスコープがこのクエリに設定されます。これは**このクエリの実際の EXPLAIN プランと DPU**、および Aurora DSQL の実行モデルに根拠を置いています。AI は次を行います。

- 書き換えたクエリをコードブロックで提案し、
- **何を変更し、なぜ DSQL でより安価なのか**（どのスキャンタイプ（scan type）またはフィルター層（filter layer）が改善され、なぜストレージからコンピュートへ移動するバイト数が減るのか）を説明し、
- クエリの**結果を同一に保ちます** — 高速化のためにセマンティクスを変えてはならないと指示されています。

DSQL に当てはまらない素の PostgreSQL チューニング助言（`VACUUM`/`REINDEX`、fillfactor、プランナー GUC、「`cost=` の数値を下げる」といった推論）からは、意図的に*遠ざけられて*います。

### 証明する: 書き換えを再テストする

各書き換え提案の下には **Test rewrite on target** アクションがあります。ツールは応答から正確な SELECT を抽出し、`EXPLAIN ANALYZE` を使ってターゲット上で読み取り専用で再実行し、測定した**変更前後の DPU** を同じチャットに戻します。そのため **AI は実際の改善幅を報告** します（書き換えが効果なしなら正直にそう述べます）。証拠はモデルの説明文ではなく、実測の DPU です。

> **助言のみ。** 自動適用されるものは何もありません。書き換えを自分でエディターにコピーし直し、 Convert / Test を再実行します — これが人によるレビュー（human-review）ゲートです。AI 補助はオプトインのままで、コントロールプレーン上にあり、データパスには決して触れません。

### AI DBA でクエリをレビュー / 修正する

Tune（*コスト*の観点）とは別に、**Review with AI DBA** ボタンがあります — ターゲットが変換文を*拒否*した場合は **Fix with AI DBA** に切り替わります。これは*正しさ*のアクションで、変換が正しいか、拒否された場合はなぜ拒否されたか（正確なエラー + SQLSTATE に基づく）とどう直すかを AI に尋ねます。Tune と違い**合格したテストは不要**なので、変換がおかしく見えたり Test on target が失敗した瞬間に使えます。Tune と同様に助言のみです。

---

## 9.4 DSQL のクエリチューニングが PostgreSQL と異なる理由

Aurora DSQL はワイヤプロトコル上は PostgreSQL 互換ですが、*分散型*エンジンとしてクエリを実行するため、クエリを効率化する方法がいくつか変わります。AI DBA はこれらの事実に根拠を置いており、自分でプランを読むときにも知っておくと役立ちます。

- **主キーが*すなわち*テーブルです。** すべてのテーブルは主キーで編成された B-tree であり、別個の heap は存在しません。述語に使える有効なインデックスのないテーブルは、**Full Scan** （「Seq Scan」ではありません）で読み取られます。主キーに対する範囲/等価フィルターは物理的にシーケンシャルで本質的に安価なため、**主キーの選択は PostgreSQL よりもはるかに重要です**。
- **コンピュートとストレージは分離されています。** ストレージからコンピュートへ移動するすべての行がレイテンシーと **DPU**（Distributed Processing Unit — DSQL のコスト単位。 `EXPLAIN ANALYZE VERBOSE` に表示され、PostgreSQL の `cost=` の数値は目標ではありません）を発生させます。移動するバイト数を減らすように**フィルターを押し下げること**が主要なてこです。
- **3 つのフィルター層（良い順）:** (1) *Index Condition* — インデックスキー列に対する等価/範囲述語。(2) *Storage Filter* — 非キー列をインデックスの `INCLUDE` 句に追加し、ストレージが転送前にフィルターする。(3) *Query Processor Filter* — トップレベルの `Filter:` 行として表示され、フィルターされていないすべてのデータが既にネットワークを越えている状態（最悪）。述語を 3 → 2 → 1 の方向へ移動させてください。
- **スキャンタイプ（安い順で最後が最良）:** **Full Scan**（PK またはインデックスを追加）→ **Index Scan**（`Storage Lookup` ノードはカバリングインデックスが不完全であることを意味します — 不足している列を `INCLUDE` に追加）→ **Index Only Scan**（理想的）。

AI DBA が提案する DSQL に適した一般的な書き換え: `SELECT *` の代わりに必要な列だけを射影する。先頭ワイルドカードの `LIKE '%x%'` を避ける（インデックスを使えません）。オプティマイザーが結合をまたいで推論できない**冗長な結合述語（redundant join predicate）を**追加する。 `ORDER BY … LIMIT` には **CTE の遅延マテリアライゼーション（late materialization）を**使う。インデックスをカバリングにするために `INCLUDE` 列を追加する。そして、ホットパーティションを生み出す単調増加キー（auto-increment、serial / `IDENTITY` / シーケンスの `nextval`、タイムスタンプ）よりも、ランダムに分布するキー（UUID）を優先する。

---

## 9.5 AI DBA — アプリ全体のアシスタント

上の **Tune** / **Review** アクションが開くのは、**すべての**ステップに存在する同じアシスタント — **AI DBA** パネル（ヘッダーの **AI DBA** ボタン）です。Connect で有効化するあの Bedrock 専用 AI 補助（**既定でオフ**）を、常設のセッションベース右サイドパネルとして提供するもので、会話とスコープはステップ間の移動・ブラウザの再読み込み・アプリ再起動を越えて保持されます。

単なるチャットボットではない理由:

- **この移行について何でも質問できる。** 一般チャットモードが、一般的なドキュメントではなく実際の実行データに基づいて回答します。
- **読み取り専用の診断ツール。** 回答のため、モデルは移行の実状態を取得するツールを呼びます — 行の値も認証情報も決して見ません。**Full Load** の失敗（どのテーブルがなぜ失敗したか）の診断、**CDC がストリーミングしない / CDC デプロイが失敗した**理由の説明と **DLQ トリアージ**（テーブル・SQLSTATE 別のデッドレターサンプル）、**前提条件の判定**（何が CDC をブロックし、どう直すか）、**Validation** の不一致の説明、**ターゲット DSQL** カタログ（テーブル・スキーマ・行数）の読み取りができます。
- **ステップ横断のコンテキスト。** 主要な操作が活動フィードとしてパネルにミラーされ、**ライブ Full Load 進捗カードが固定され、別画面に移っても更新され続け**、直近の操作が各回答の根拠になります。
- **「What's next?」ブリーフィング。** ヘッダーのアクションが、ツールに基づいて次にやるべきことと今の最大リスクを示します。
- **スコープ付きディープリンク。** Cut over を除く各ステップに「これについて聞く」のワンクリック導線があります — Full Load の失敗テーブル別/隔離別ヘルプ、CDC のドリフト + DLQ トリアージ、Validation の「この不一致を説明」。

**安全性（すべての AI 補助と同じモデル）:** 既定でオフ; Bedrock 専用（API キー入力なし）; ツールは厳密に読み取り専用で、**スキーマ / ステータス / DDL / プラン メタデータのみを見て、Full Load・CDC の行データや認証情報は決して見ません**; 提案は利用者の明示的な操作なしには適用されません。権限モデルと有効化方法は [§2.1](02-evaluation-and-schema-conversion.md) を参照してください。

---

## 9.6 次に読むべき場所

- **データパスのチューニング（並列度）:** [第 7 章 — パフォーマンスとチューニング](07-performance-and-tuning.md)。
- **結論とカットオーバー:** [第 10 章 — 結論](10-conclusion.md)。
- **よくある質問:** [第 11 章 — お客様向け FAQ](11-customer-faq.md)。

---

**次へ:** [10. 結論 →](10-conclusion.md)
