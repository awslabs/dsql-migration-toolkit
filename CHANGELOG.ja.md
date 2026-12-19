# 変更履歴 (Changelog)

_言語: [English](CHANGELOG.md) | [한국어](CHANGELOG.ko.md) | **日本語**_

このプロジェクトの主要な変更点はすべてここに記録されます。本プロジェクトは
[セマンティックバージョニング(semver)](https://semver.org/)に従います(バグ修正はパッチリリース)。

## v0.1.594

Query Converter を通してもクエリの意味がより多く保たれるようにし、ビュー、PostgreSQL の domain、ルーチン、トリガーの判定を正したリリースです。Query Converter は、PostgreSQL が予約している MySQL の名前 (`user`、`end`、`offset` など) を引用符で囲み、PostgreSQL の `E'...'` や `U&'...'` の文字列を書かれたまま残し、MySQL の `SET time_zone` を `SET TIME ZONE` と書き、`savepoint` という名前のセーブポイントの `RELEASE` と `ROLLBACK TO` を保ち、算術やよく使う関数が外部結合を内部結合にするときに行ロックを拒否されると示すことはなくなりました。MySQL のビューは列のリストを保ち、持ちえない行ロックでフラグされることはなくなり、PostgreSQL のビューの `FOR SHARE` や `FOR NO KEY UPDATE` は `FOR UPDATE` と書きます。別の domain を基にした PostgreSQL の domain は、最終的に基にしている型で判定され、domain の列は基本型のサイズの確認を受け、Validation は整数型を基にした domain のキーを reconcile します。長さのない PostgreSQL の `varchar` は `text` として作成されます。SQL や PL/pgSQL 以外の言語で書かれた PostgreSQL のルーチンは **Unsupported** になり、`TRUNCATE` で発火するトリガーには `DELETE` のトリガーにする方法を示します。ECS Fargate のアプリスタックはイメージのみの更新で適用でき、CDC インフラは再デプロイ不要です。

### 変更

- **長さのない PostgreSQL の `character varying` は `text` として作成されるようになりました。** PostgreSQL は 2 つを同じように扱いますが、Aurora DSQL はそうした `varchar` の値を 65,535 バイトに、`text` の値を 1 MiB に制限するため、その間の大きさの値は、ソースにあるにもかかわらず Full Load では隔離され、CDC ではデッドレターになっていました。今は Schema Conversion がその列を `text` として作成し、そうした列の名前を示す注記をテーブルごとに 1 つ付けます (推奨であり、テーブルの判定は変わりません)。クエリから見て違いはありませんが、型を読み返すツール (`information_schema`、ORM のスキーマダンプ) は `text` と報告し、その列を `RETURN QUERY` で `character varying` の結果として返す PL/pgSQL の関数には `::varchar` のキャストが必要です。Evaluation の `OVERSIZED_LOB` はそうした列に *created as text* と 1 MiB の上限を示し (以前は 65,535 バイトとしていました)、Fix target schema もそうした列を `text` として追加し、その注記を情報として表示します。長さを宣言した列 (`varchar(20)`)、配列、長さのない `bpchar`、長さのない `varchar` を基にした domain は変わりません。 PostgreSQL 13、16、18 のソースから、ツールの Evaluation、Schema Conversion、Apply でライブでテストしました: 長さのない `varchar` は `text` として作成されて 200 KB の値を受け入れ、`varchar(20)` は型を保ち、PostgreSQL 16 のソースからの Full Load はそうした列の 200 KB の値をロードしました。Aurora DSQL では、長さのない `varchar` は 67,200 バイトのランダムな値を拒否しました (54000)。
- **`dsql_migrator` を import するプログラム向けの新しい公開名** (既存のシグネチャはそのまま動作します。削除された名前はアップグレードの注意にあります):
  - `dsql_migrator.core.query_converter`: `CODE_TIME_ZONE`。また `QueryConverter` は省略可能なキーワード引数 `server_settings` (Evaluation が読み取るソースのサーバー設定) を受け取り、これをもとに `SET time_zone = SYSTEM` や `DEFAULT` を、それが指すタイムゾーンとして書きます。`dsql_migrator.core.source_time_zone`: `SourceZone.set_statement()` と `SourceZone.set_clause()`。`dsql_migrator.core.pg_names`: `PG_RESERVED_WORDS` と `pg_quote_if_needed(name)`。
  - `dsql_migrator.core.converter`: PostgreSQL のビューのテキストを、各 `FOR SHARE` / `FOR NO KEY UPDATE` を `FOR UPDATE` と書いた形で、書き換えた句とともに返す `pg_view_lock_rewrite(definition)`、そして `pg_view_lock_note(clause)`。`dsql_migrator.core.assessor_postgres`: `PgViewRowLockRule`。
  - `dsql_migrator.core.models.ColumnDef.inner_domains` (列自身の domain の下にある domain、最も内側から) と `ColumnDef.domain_not_null`。どちらも空なら保存するペイロードには含めません。`dsql_migrator.core.converter_postgres`: `pg_value_limit_type(column)` と `pg_is_unbounded_varchar(pg_type)`。`dsql_migrator.core.prerequisites`: `value_limit_type(column, applied="")`。`dsql_migrator.core.assessor`: `pg_not_null_domain_sentence(names)`。`dsql_migrator.core.column_exclusion` には拒否の理由 `B5` (*NOT NULL domain*) とともに `not_null_domain_blocks(column, applied="")` と `ExclusionContext.applied_types` があり、`dsql_migrator.ui.data_migration.lob_exclusion_candidates` は省略可能なキーワード専用引数 `offerable` (既定は `True`。`False` なら、NOT NULL の domain の列を含めて、測定する列を返します) と `applied` (テーブルごとの適用済みの変換) を受け取り、`dsql_migrator.core.cdc_schema_evolve.AddColumnStep` には `informational` があります。
  - `dsql_migrator.core.assessor`: `trigger_finding_parts(trigger, *, is_postgres)` と `truncate_trigger_finding_texts()`。AI DBA の `list_unsupported_objects` ツールに `triggers_without_dsql_form` が加わり、`get_source_object_detail` はルーチンやトリガーの `unsupported_kind` を返します。

### 修正

- **`savepoint` という名前のセーブポイントの `RELEASE` と `ROLLBACK TO` が保たれるようになりました。** PostgreSQL の `RELEASE savepoint` は、Aurora DSQL では構文エラーになる `RELEASE AS savepoint` になっていました。さらに悪いことに、`ROLLBACK [WORK | TRANSACTION] TO savepoint` とその引用符付きの形 (PostgreSQL の `ROLLBACK TO "savepoint"`、MySQL の ``ROLLBACK TO `savepoint` ``) はただの `ROLLBACK` になり、セーブポイントに戻る代わりにトランザクション全体を取り消していました。いずれも Automatic と判定されていました。今は、貼り付けたブロックの中でも `RELEASE SAVEPOINT savepoint` と `ROLLBACK TO savepoint` (引用符で囲まれていたなら `ROLLBACK TO "savepoint"`) と書かれ、Automatic です。v0.1.593 は `ROLLBACK TO [SAVEPOINT]` がもともとそのまま通ると述べていましたが、そのとおりだったのは他の名前の場合です。 ライブでテストしました: `savepoint` という名前のセーブポイントを含む MySQL と PostgreSQL のブロックを Query Converter が変換した結果は Aurora DSQL で実行され、`ROLLBACK TO savepoint` の後にはセーブポイントより前に挿入した行だけが残りました。
- **PostgreSQL のエスケープ文字列の値が Query Converter で変わらなくなりました。** `E'a\\b'` (3 文字の `a\b`) は `e'a\b'` (`a` とバックスペース) と書かれ、Automatic と判定されていました: パス、正規表現 (`E'^\\d+$'`)、`LIKE` のパターンは別の行に一致し、`INSERT` は別のデータを書き込み、`E'\\'` は終わらない文字列になりました。今は `E'...'` の文字列を書かれたとおりに残します (`E'it\'s'` も同様です。以前は同じ値の `e'it''s'` と書いていました)。Unicode エスケープの文字列 (`UESCAPE` の有無にかかわらず `U&'d\0061t'`) も同じです: 以前は `U & '...'`、つまり列 `u` と文字列として書かれ、Automatic と判定されながら Aurora DSQL で失敗し、`UESCAPE` があるとまったく読めませんでした。同じように誤って読んでいた Unicode エスケープの識別子 (`U&"d\0061t"`) は Review needed になり、名前をその文字で書くよう示します。**Test rewrite on target** が AI DBA のチャットに返す内容には、実行したクエリがリテラルを書かれたままにして示されます。 ライブでテストしました: `E'a\\b'`、`E'it\'s'`、`E'C:\\dir'`、`E'^\\d+$'`、`E'\\x4142'::bytea` と `U&'...'` (`UESCAPE` 付きも) を Query Converter が変換した結果は Aurora DSQL で実行され、ソースと同じ値になりました。Aurora DSQL では `standard_conforming_strings` がオンで、変更は拒否されます (0A000)。
- **Query Converter は、PostgreSQL が予約している MySQL の名前 (`user`、`end`、`offset`、`do`、`only`、`session_user` など) を引用符で囲むようになりました。** そうした名前はそのまま Automatic で変換されていました。すると Aurora DSQL は構文エラー (42601) として拒否するか、`user`、`session_user`、`current_schema` なら SQL の関数として読みました: `SELECT user FROM accounts` は列の代わりにロールの名前を返し、**Test on target** もそれを通していました。MySQL のソースで、PostgreSQL が予約していて MySQL は予約していない語の、引用符のないテーブル、列、別名、`WITH` の名前は、列のリスト、`USING`、`FOR UPDATE OF`、ドットの後でも、小文字で引用符で囲んで書くようになりました (`"user"`。ソースが `user` と綴る列に Schema Conversion が付ける名前です)。Evaluation を実行した後は、Evaluation が一覧にしたテーブルの列は、その名前がその列だけを指しうる箇所ではソースの綴りのまま書き、結果の列は、MySQL がラベルを付けるとおりにクエリが付けた名前を保ちます (列 `User` に対する `SELECT user` は `SELECT "User" AS user` になります)。Aurora DSQL が書かれたまま受け付ける `AS` の後のラベル (`SELECT id AS user`) はそのまま残し、大文字を含む名前は `MIXED_CASE_NAME` の注記を保ちます。`ROW_LOCK_REFUSED` の注記が示す `OF` のリストも、そうした名前を引用符で囲みます (`OF "end"`)。選択リストにある MySQL 5.7 の名前 `intersect`、`except`、`lateral` は別のクエリとして Automatic で変換されていました (`SELECT id, intersect FROM t` は `SELECT id INTERSECT SELECT * FROM t` になりました) が、Review needed になり、注記はバッククォートで囲んで書くよう示します。PostgreSQL のソースは変わりません。 ライブでテストしました: 列 `user`、`end`、`offset`、`do`、`ORDER BY` の別名 `user`、テーブルの別名 `do`、`FOR UPDATE` 付きのテーブルの別名 `end`、`WITH user`、`UPDATE … SET user` を含む MySQL のクエリを Query Converter が変換した結果は Aurora DSQL で実行されました。Aurora DSQL では、引用符のない `SELECT user FROM t` は列ではなくロールの名前を返します。
- **MySQL の `SET time_zone` を Aurora DSQL の `SET TIME ZONE` と書くようになりました。** `SET time_zone = '+09:00'` (と `SET SESSION`、`SET LOCAL`、`@@time_zone`、`@@session.time_zone`、バッククォートで囲んだ名前や大文字の名前、`:=`) はそのまま Automatic で変換され、`time_zone` パラメータのない Aurora DSQL で失敗していました (42704)。mysqldump の綴りである `SET TIME_ZONE` には、誤った `MIXED_CASE_NAME` の注記も付いていました。
  - 固定のオフセットは `SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE` と書くようになりました (`'+9:00'` は桁を補います)。PostgreSQL は `SET TIME ZONE '+09:00'` を POSIX のタイムゾーン、つまり UTC-09:00 として読むためです。UTC やゼロのオフセットは `SET TIME ZONE 'UTC'` です。タイムゾーンの名前は `SET TIME ZONE 'Asia/Seoul'` で、tzdata がリンクとして定義している名前は、Schema Conversion がソースのタイムゾーンを書くのと同じくリンク先のタイムゾーンとして書き (`US/Eastern` は `America/New_York`)、tzdata の `posix/` のコピーはそのタイムゾーン自体として書きます。これらは Automatic で、コメントと、貼り付けたブロックの中の位置を保ちます。MySQL の `SET LOCAL time_zone` はセッションのタイムゾーンを設定するため、トランザクションの終わりまでしか続かない PostgreSQL の `SET LOCAL` として書くことはありません。
  - 書かれたまま残し、新しいコード `TIME_ZONE` で Review needed と判定して、それぞれ書くべき文を示すもの: 指すタイムゾーンがわからない `SYSTEM` や `DEFAULT`、変数やその他の式、範囲外のオフセット、tzdata にない名前 (`'foo'`)、`SET GLOBAL`、`PERSIST`、`PERSIST_ONLY`、`@@global.time_zone` (Aurora DSQL にはサーバー全体の設定がないため、アプリケーションが新しい接続ごとにタイムゾーンを設定します)、そして他の変数も設定する `SET` です。Evaluation がソースのサーバー設定を読み取った後は、`SYSTEM` はサーバーのタイムゾーンが UTC ならそのタイムゾーンとして、`DEFAULT` はグローバルな `time_zone` として書きます。
  - 貼り付けたブロックのトランザクションの中の `SET time_zone` は引き続き `SET TIME ZONE` と書きますが、Review needed の注記が付くようになりました: MySQL はトランザクションがロールバックされてもタイムゾーンを保ちますが、Aurora DSQL は PostgreSQL と同じく、コミットされないトランザクション (`ROLLBACK`、または 40001 で失敗した `COMMIT`) の中の `SET` を取り消すため、タイムゾーンはトランザクションの外で、新しい接続ごとに設定してください。

  ライブでテストしました: `SET time_zone = '+09:00'`、`'-05:30'`、`'Asia/Seoul'`、`'posix/Asia/Seoul'` と `SET @@session.time_zone = 'UTC'` を Query Converter が変換した結果は Aurora DSQL で実行され、ソースが指定したタイムゾーンを設定しました。Aurora DSQL は `SET TIME ZONE 'posix/Asia/Seoul'` と `'foo'` を拒否し (22023)、`'foo'` は `TIME_ZONE` でフラグされました。
- **結合を内部結合にする `WHERE` の条件が算術やよく使う関数を通る場合に、Query Converter が外部結合の MySQL の行ロックを拒否されると示すことはなくなりました** (v0.1.593 の既知の問題)。NULL になる側にかけた `b.x + 1 = 2`、`ABS(b.x) = 1`、`LOWER(b.s) = 'a'`、`LENGTH(b.s) > 0`、`SUBSTR(b.s, 1, 1) = 'A'`、`YEAR(b.d) = 2026`、`ROUND(b.x, 1) = 1`、`MOD(b.x, 2) = 1`、`b.x / 2 = 1`、`b.x DIV 2 = 1`、`CONCAT(b.s, 'x') = 'Ax'`、`(b.x = 1) IS TRUE`、`b.flag IS FALSE` のような条件は、一致する行がないときにその側が受け取る NULL の行では決して真にならないため、PostgreSQL は、したがって Aurora DSQL も、その結合を内部結合として計画し、ロックを書かれたまま実行します。内部結合の `ON` にあるそうした条件 (`JOIN v c ON c.k = b.x + 1`) も同じです。そうしたクエリは代わりに使う書き方とともに `ROW_LOCK_REFUSED` の注記を受けていましたが、今は `ROW_LOCK_OCC` を受けます。`COALESCE`、`IFNULL`、`NULLIF`、`CASE`、`IF`、`GREATEST`、`LEAST`、`CONCAT_WS`、`<=>`、`IS NULL`、`IS NOT TRUE` は、Aurora DSQL と同じく引き続き結合を外部結合のままにしてロックは拒否され、外部結合自身の `ON` にあるそうした条件も同じです。変換後の SQL は変わりません。
  - **NULL になる側にかける一部のロックは、PostgreSQL の規則が、したがって Aurora DSQL が拒否するにもかかわらず、実行できると示されていました。今は代わりに使う書き方とともに `ROW_LOCK_REFUSED` を受けます:** `= ALL (SELECT …)` や `<> ALL (SELECT …)`、または `NOT (… = ANY (SELECT …))` を含む条件、`b.x = 1 IS NULL` のように括弧なしで `IS NULL` や `IS NOT` の判定の前に書いた比較 (MySQL も Aurora DSQL も `(b.x = 1) IS NULL` と読みます)、そして `b.x = NULL`、`b.x IN (NULL)`、`b.x BETWEEN NULL AND 2`、`b.x = 10 / 0` のような、`NULL` やゼロ除算の値との比較 (PostgreSQL は結合を判定する前に NULL に畳み込みます) です。

  ライブでテストしました: 行ロックと外部結合を含む MySQL のクエリ 112 個 (ツール自身のテストのクエリ) を Query Converter で変換し、Aurora DSQL で実行しました。判定 (書かれたままでは拒否されるかどうか) は 106 個で Aurora DSQL と一致し、実行できると判定したもので拒否されたものはありませんでした。Aurora DSQL が実行した 4 個は拒否されると判定し (`TRIM`、`REGEXP`、`DATE_ADD`、相関する `EXISTS` を通る条件で、既知の問題にあります)、2 個は別の理由で失敗しました (42804、整数を `IS NOT TRUE` で判定。その 1 つは `IS NOT` の既知の問題です)。
- **MySQL のビューが、持ちえない行ロックでフラグされることはなくなりました。** ビューの中にロック句のように読める文字列や列名 (`select 'wait for update'`、`'lock in share mode'`、`for update` という名前の列) があると、そのビューは Review needed (`VIEW_UNSUPPORTED_SQL`) になり、存在しないロックを保つよう示されていました。MySQL はどの深さでも行ロックを外してビューを保存するため、Evaluation は MySQL のビューの中でロックを探さなくなり、そうしたビューは Automatic です。ビューの他の検出結果 (`LAST_INSERT_ID()`、トリガーやルーチンの呼び出し) は変わりません。 ライブでテストしました: MySQL 5.7、8.0、8.4 は、`FOR UPDATE` や `LOCK IN SHARE MODE` を付けて書いたビューを (最上位、派生テーブル、`IN` のサブクエリ、`WITH` の中で) ロックなしで保存し、MySQL 8.0 のソースから、ツールの Evaluation、Schema Conversion、Apply で、ロックのように見えるテキストを含むビューとロックなしで保存されたビューは Automatic と判定され、Aurora DSQL に作成されました。
- **MySQL のビューの列のリストが保持されるようになりました。** `CREATE VIEW v (a, b) AS SELECT id, x FROM t` は、Aurora DSQL では列が `id` と `x` のビューになり、Automatic と判定されていました: ビュー自身の列名によるクエリは失敗し (42703)、その名前でそのビューを読むビューの Apply も失敗しました。今はリストを MySQL が宣言したとおりに、ビューの名前の後、`WITH (…)` のオプションの前に書きます (`CREATE VIEW "d"."v" ("a", "b") AS …`)。ツールが作成するすべての列と同じく、各名前は綴りのまま引用符で囲みます。最初の 63 バイトが同じ 2 つの名前を持つリストは、Aurora DSQL が 1 つの名前に切り詰めてしまうため (42701)、そのビューは Review needed (Evaluation では `VIEW_NOT_CONVERTED`) になり、ビューのターゲットの DDL で名前を変えるよう示します。 MySQL 8.0 のソースから、ツールの Evaluation、Schema Conversion、Apply でライブでテストしました: 列のリストを持つビュー (名前に `Mixed Name` と `user` を含む) は Aurora DSQL に作成されて宣言された名前で照会でき、あるビューの `check_option` と別のビューの `security_invoker` も保たれました。
- **定義に `FOR SHARE` や `FOR NO KEY UPDATE` がある PostgreSQL のビューは `FOR UPDATE` で変換され、Review needed と判定されるようになりました** (`VIEW_ROW_LOCK_REWRITTEN`、Evaluation と Schema Conversion で。v0.1.593 の既知の問題)。以前は書かれたままコピーされ、Automatic と判定されていました: Aurora DSQL はそのビューを作成しますが、そのビューからの `SELECT` はすべて失敗します (0A000)。そうした句は、サブクエリの中にあっても、それぞれ `OF` のリストと `NOWAIT` や `SKIP LOCKED` を保ったまま `FOR UPDATE` と書きます。Aurora DSQL が実行する `FOR KEY SHARE` と `FOR UPDATE` はそのまま残し、定義の残りは引き続き PostgreSQL が保存したとおりにコピーします。注記は、Query Converter の注記と同じく `FOR UPDATE` で何が変わるかを示します: `FOR SHARE` では、同じ行をビューを通して読む 2 つのトランザクションが競合するようになり、その行を外部キーで参照する行の同時の挿入や更新も競合します (同じキーの行が存在することだけが重要なら、代わりにビューのターゲットの DDL に `FOR KEY SHARE` と書いてください)。`FOR NO KEY UPDATE` では、別のトランザクションがその行に対して行う `FOR KEY SHARE` とも競合するようになり、その行を参照する外部キーについて Aurora DSQL がコミット時に行う確認もこれに含まれます。`NOWAIT` や `SKIP LOCKED` があれば、Aurora DSQL では何も変えないことが加わります。 PostgreSQL 13、16、18 のソースから、ツールの Evaluation、Schema Conversion、Apply でライブでテストしました: `FOR SHARE` と `FOR NO KEY UPDATE` を含むビュー (`OF` のリスト、`NOWAIT`、`SKIP LOCKED`、2 つの句、サブクエリの中) は Review needed と判定されて `FOR UPDATE` と書かれ、`FOR KEY SHARE` のビューと `SUBSTRING(… FOR …)` を含むビューは Automatic で書かれたままコピーされ、8 つのビューすべてが Aurora DSQL で行を返しました。Aurora DSQL では、`FOR NO KEY UPDATE` を書かれたまま残したビューはすべての `SELECT` が失敗します (0A000)。
- **PostgreSQL の domain の列は、Aurora DSQL の 1 MiB の値の上限について、基本型で確認されるようになりました。** `text`、`bytea`、`json`、`jsonb` を基にした domain には、`OVERSIZED_LOB` の検出結果も、Schema Conversion の注記も、Data Migration の除外のポップアップでの提示も、サイズの確認もなかったため、1 MiB を超える値は、隔離された行やデッドレターになった行としてしか現れませんでした。今はその 4 つをすべて受け、基本型の列と同じく判定され、domain とともに表示されます (`body (app.big_text, a domain over text, limit 1 MiB)`)。`json` や `jsonb` を基にした domain はテキストとして測定し、長さのない `varchar` を基にした domain は 65,535 バイトの上限を保ちます。Schema Conversion の注記も、`OVERSIZED_LOB` の検出結果と同じく、各列をその上限とともに示すようになりました。以前はすべての列を 1 MiB としており、4,096 バイトまでしか入らない長さのない `bpchar` も同じでした。自身の domain、またはそれが基にしている domain が `NOT NULL` の列は、前提条件のサイズの確認で測定しますが、除外の候補には示さず、その除外は拒否されます (*NOT NULL domain*): 入力した `exclude` の規則はブロックされたと表示されて保存されず、その列について保存されたエントリは、データが動く前にロードの開始を止めます。除外は domain の NOT NULL ではなく列自身の NOT NULL を外すため、すべての行が失敗するからです (23502)。`OVERSIZED_LOB` の検出結果、Schema Conversion の注記、サイズの確認の助言もそう示し、Schema Conversion のターゲット DDL で列の型を domain の基になっている型に変えると除外できることも示します: 除外の候補、拒否、サイズの確認の助言は適用済みの DDL に従います。 ライブでテストしました: Aurora DSQL は、`text` や `bytea` を基にした domain で 1 MiB を超える値を拒否しました (54000)。PostgreSQL 13、16、18 のソースから、ツールで、domain が `NOT NULL` の列は除外の候補に示されず、サイズチェックでは測定され、同じテーブルのそうでない列は候補に示されました。
- **最終的に基にしている型を Aurora DSQL がサポートしていれば、別の domain を基にした PostgreSQL の domain は Unsupported ではなく Review needed になりました。** Evaluation は domain の基本型を 1 段階しか読まなかったため、`app.work_email` (`app.email` を基にした domain で、`app.email` は `text` を基にした domain) の列は、ツールが読めない型 (Unsupported) とされ、Schema Conversion はその列にかかるインデックスを省き、Full Load は domain が最終的に `jsonb` や `interval` に至る列をネイティブに読んだため、JSON の `null` が SQL の NULL になり、月が日になりました。今は Evaluation がソースからチェーン全体を 16 段階まで読みます: 検出結果はそれを示し (*a domain over app.email, itself a domain over text*)、`CREATE SCHEMA IF NOT EXISTS` と `CREATE DOMAIN` の文を内側から示すか、列を domain が基にしている型に変更し、すべての domain の CHECK を加え直すよう示します。キー、インデックス、Full Load はその型に従います。Aurora DSQL にない型 (`money` など) を基にしたチェーンは引き続き Unsupported で、ツールが知っている型までたどれないチェーン (enum を基にしたもの、または 16 段階より深いもの) も同じで、列の型を変更するよう示します。 PostgreSQL 13、16、18 のソースから、ツールの Evaluation、Schema Conversion、Apply でライブでテストしました: 2 段と 3 段の domain のチェーン (CHECK のある `varchar(20)` の domain を基にしたもの、`jsonb` を基にしたもの、`text` を基にした `NOT NULL` の domain を基にしたもの) は最後まで読み取られ、domain を内側から作成した後でテーブルが適用され、内側の domain の CHECK は外側の domain を通しても適用され (23514)、`NOT NULL` の domain は NULL を拒否しました (23502)。PostgreSQL 16 のソースからの Full Load は、`jsonb` と `interval` を基にした 2 段の domain の列で JSON の `null` と月数 (`1 mon`、`2 mons 3 days`) を保ち、CHECKSUM の Validation は一致しました。
- **主キーが整数型を基にした PostgreSQL の domain であるテーブルで、Validation がキーを reconcile するようになり、** 不一致があれば欠けているキーと余分なキーを一覧にします。以前はそうしたテーブルを reconcile せず、レポートは対象外としていました。他の型を基にした domain は、引き続き行数とチェックサムだけで比較します。 PostgreSQL 16 のソースからライブでテストしました: `bigint` を基にした domain をキーとするテーブルの行を 1 つ Aurora DSQL で削除した後、Validation は不一致と欠けているキーを報告しました。
- **SQL や PL/pgSQL 以外の言語で書かれた PostgreSQL の関数やプロシージャは Unsupported (`PROC_PLPGSQL`、作業量は Significant) になり、その言語を示します。** PL/Perl、PL/Python、PL/v8、C、`internal` のルーチンは、PL/pgSQL のルーチンと同じく Review needed (作業量は Medium) と判定され、そのまま作り直すよう示されていましたが、Aurora DSQL は関数とプロシージャを `LANGUAGE sql` と `LANGUAGE plpgsql` でしか作成せず、他の言語は拒否するため、準備度スコアは移行を実際より良く見せていました。今は Evaluation が各ルーチンの言語を読み取ります: そうしたルーチンには *This LANGUAGE plperl function has no Aurora DSQL form* が付き、PL/pgSQL で (単一のクエリなら `LANGUAGE sql` で) 書き直し、その言語自体を必要とするロジック (C のライブラリ、Python や Perl のモジュール) はアプリケーションに移すよう示します。集約関数とウィンドウ関数の判定は以前と同じです。 PostgreSQL 13、16、18 のソースからライブでテストしました: `LANGUAGE internal` の関数は Unsupported (Significant)、SQL と PL/pgSQL の関数は Review needed (Medium) と判定され、集約関数は以前と同じに判定されました。
- **`TRUNCATE` で発火する PostgreSQL のトリガーには、置き換える方法を示すようになりました (`TRIGGER_UNSUPPORTED`、Review needed、作業量は Medium)。** 以前は他のトリガーと同じく判定され (作業量は Simple)、定義から作り直すよう示され、`TRUNCATE` のトリガーには Aurora DSQL での形がないという一言が最後に添えられるだけでしたが、Aurora DSQL には `TRUNCATE` がなく、そうしたトリガーを拒否します。今は Evaluation が各トリガーの `TRUNCATE` のイベントを、単独でも他のイベントと一緒でも読み取ります。`TRUNCATE` を拒否するだけのトリガーは置き換えが不要です。それ以外では、検出結果はそのロジックを同じタイミングの文レベルの `DELETE` トリガーに入れるよう示します (他のイベントでも発火するトリガーは、`OR TRUNCATE` なしでそれらのイベントについて作り直します): アプリケーションは 1 つのトランザクションで最大 3,000 行ずつ `DELETE` で行を削除するため、トリガーはバッチごとに 1 回発火し、`DELETE` はテーブルの行レベルの `DELETE` トリガーも発火させ、トリガーは他のすべての `DELETE` でも発火するため、そのロジックはテーブルを空にする削除だけで動くようにする (`AFTER` トリガーなら、テーブルが空になったかどうかを確認できます) か、アプリケーションから実行します。 ライブでテストしました: Aurora DSQL は `AFTER TRUNCATE` と `AFTER INSERT OR TRUNCATE` のトリガーを拒否し (0A000、*TRUNCATE triggers not supported*)、文レベルの `BEFORE DELETE` のトリガーは作成しました。PostgreSQL 13、16、18 のソースから、2 つの `TRUNCATE` のトリガーは Review needed (Medium)、行レベルのトリガーは Review needed (Simple) と判定されました。
- **他の PostgreSQL のトリガーの助言が、そのトリガー関数を示すようになりました。** 以前は、関数が PL/pgSQL でないトリガーは Aurora DSQL での形がないと述べていました。今は、Evaluation がその関数を言語のために Unsupported と判定するなら、まずトリガー関数を PL/pgSQL で書き直すよう示し、PostgreSQL の組み込みのトリガー関数 (`suppress_redundant_updates_trigger()` など) は Aurora DSQL にあるものの、一覧にないそれ以外の関数 (拡張の関数、またはこの移行に含まれないスキーマの関数) は存在しないと示します: PL/pgSQL で書いて先に作成するか、そのロジックをアプリケーションに移してください。 ライブでテストしました: `tsvector_update_trigger()` と `suppress_redundant_updates_trigger()` は Aurora DSQL にあります。
- **Schema Conversion の注記と変換レポートは、これらのルーチンとトリガーを Evaluation と同じく判定して表現し、生成した DDL の上の *Some source objects are not migrated* のバナーと AI DBA も同じです** (AI DBA による変換の要約、その `list_unsupported_objects` ツール、オブジェクトを作り直すときに伝える内容)。バナーは、定義から作り直すトリガーとは別に *TRUNCATE trigger(s)* を、そして *routine(s) with no Aurora DSQL form* (集約関数やウィンドウ関数、または別の言語で書かれたルーチン) を数え、それぞれどうするかを示します。

### 既知の問題

- **引き続き以前のバージョンから: Aurora DSQL で `text` として保存した PostgreSQL の `inet` の主キーは、CDC と組み合わせて使えません** (v0.1.592 の既知の問題)。ツールは Full load + CDC でこれを警告しますが (v0.1.593 から)、そうしたキーを変更はしません: キーは `inet` のままにし、以前のバージョンがそのキーを `text` として作成したテーブルは作り直してください (**Drop & reload** がこのバージョンの DDL で作成します)。CDC がそのテーブルをストリーミングするなら、バージョン 0.1.592 以降がデプロイした CDC インフラで行ってください。
- **Query Converter は、Aurora DSQL が実行する外部結合の MySQL の行ロックを、引き続き拒否されると示すことがあります。** 結合を内部結合にする `WHERE` の条件が、`TRIM(b.s) = 'a'`、`b.s REGEXP '^A'`、`DATE_ADD(b.d, INTERVAL 1 DAY) > …` のようにツールが数えない関数を通る場合や、相関のある `EXISTS` を通る場合です。そうしたクエリは代わりに使う書き方とともに `ROW_LOCK_REFUSED` の注記を受けます。どちらでも SQL は書かれたままなので、NULL になる側の条件が NULL でない値でしか真にならないなら、その注記は無視してください。
- **Evaluation を実行する前は (または Evaluation が一覧にしないテーブル、あるいはその名前が複数の列を指しうる箇所では)、ソースが大文字を含めて綴る予約語は小文字で書かれます。** 列 `User` に対する `SELECT user` は `SELECT "user"` と書かれ、Aurora DSQL はそれを拒否します (42703。以前は何も示さずにロールの名前を返していました)。先に Evaluation を実行するか、スキーマの綴りのとおりに名前を引用符で囲んでください。
- **Query Converter は、MySQL の `x = y IS NOT NULL` (または `IS NOT TRUE`、`IS NOT FALSE`) を引き続き `x = NOT y IS NULL` と書き、Automatic と判定します。** Aurora DSQL はそれを MySQL の `(x = y) IS NOT NULL` ではなく `x = (NOT (y IS NULL))` と読み、`t.x > 1 IS NOT FALSE` は失敗する `t.x > NOT 1 IS FALSE` になります。比較を括弧で囲んでください: `(x = y) IS NOT NULL`。
- **`ROLLBACK AND CHAIN` は引き続き `ROLLBACK` と書かれ、Automatic と判定されるため、** その後に新しいトランザクションは始まりません: 続く `BEGIN` を自分で書いてください。
- **他の MySQL のセッションの `SET` (`sql_mode`、`NAMES`、`autocommit`、`foreign_key_checks`) は、引き続きそのまま Automatic で変換されます。** Aurora DSQL には `sql_mode`、`autocommit`、`foreign_key_checks` の設定がなく、MySQL の文字セットの名前 (`utf8mb4`) も知らず、大文字の形 (`SET SQL_MODE`) には誤った `MIXED_CASE_NAME` の注記が付きます。アプリケーションの接続時の設定からこれらを外してください。
- **長さのない `varchar` を基にした PostgreSQL の domain は、Aurora DSQL では `varchar` の 65,535 バイトの上限を保ちます。** domain はソースと同じように作成されるためです。値がそれより長くなりうるなら、Aurora DSQL ではその domain を `text` を基にして作成してください。
- **Data Migration ステップの PostgreSQL の CDC の前提条件チェックは、ソースのカタログを domain の 1 段階までしか読みません。** CDC が運べない型を基にした別の domain の上に作られた domain の列にはフラグを付けません。チェーン全体を読む Evaluation の CDC の確認は、フラグを付けます。
- **PostgreSQL の `LIKE … ESCAPE E'\\'` と、次の行に続く `E'...'` の文字列は、引き続き Query Converter が読めません** (以前と同じく Review needed)。

### ドキュメント

- **マニュアルがこれらの変更に合わせて更新されました:** [§9.1](docs/manual/ja/09-query-validation.md#91-クエリを変換する) は、PostgreSQL が予約している MySQL の名前を引用符で囲むこと (Evaluation を実行した後はソースの綴りのまま、結果の列は名前を保って)、`SET time_zone` をどう書き、いつフラグを付けるか、そして PostgreSQL の文字列リテラルは書かれたまま残し、Unicode エスケープの識別子にはフラグを付けることを説明します。第 2 章では、ビューの項目が、MySQL のビューの列のリストが保持されることと、PostgreSQL のビューの `FOR SHARE` や `FOR NO KEY UPDATE` が `FOR UPDATE` と書かれることを説明し、要約の表と型マッピング ([§2.3](docs/manual/ja/02-evaluation-and-schema-conversion.md#23-型マッピング-リファレンス)) には長さのない `varchar` (`text` として作成) の行があり、domain の行は、別の domain を基にした domain が最終的に基にしている型で判定され (domain は内側から作成します)、基本型のサイズの確認を受けることを説明します。[§2.4](docs/manual/ja/02-evaluation-and-schema-conversion.md#24-検出結果リファレンス) には `VIEW_ROW_LOCK_REWRITTEN`、別の言語で書かれたルーチン、`TRUNCATE` のトリガーの行が加わってその domain の行はチェーンを示し、*ソースのタイムゾーンとサーバー設定* は固定のオフセットの `INTERVAL` の形を示します。第 5 章は、整数型を基にした domain のキーも reconcile することを説明します。[§6.1](docs/manual/ja/06-limitations.md#61-aurora-dsql-の機能制限スキーマがこれらに適合している必要があります) と FAQ の Q20 は別の言語で書かれたルーチンと `TRUNCATE` のトリガーを、FAQ の Q19 は長さのない `varchar` を示します。第 13 章の §13.4 は *NOT NULL domain* の拒否を挙げ、[§13.5](docs/manual/ja/13-excluding-tables-and-columns.md#135-特大-lob-の候補と-check-sizes) は、候補に大きな型を基にした domain が含まれ、キーの列と domain が `NOT NULL` の列は (ターゲット DDL が別の型を与えない限り) 除かれることを説明し、§4.5 と FAQ の Q24 がそこにリンクするようになりました。
- 英語・韓国語・日本語のいずれも同様です。

### アップグレードの注意

- **アプリスタック (ECS Fargate): イメージのみの更新で十分です。`ContainerImageUri` を 0.1.594 のイメージに設定してください。** `deploy/cloudformation.yaml` は既定のイメージ以外は変わらず、IAM の変更もありません。実行中のジョブは先に終えるか止めてください: タスクの置き換えでジョブは終了します。 このリリースのイメージで ECS Fargate 上でライブでテストしました: MySQL 8.0 のソースから Evaluation、Schema Conversion、Apply、Full Load と、テーブルを削除して再ロードする 2 回目の Full Load、厳密な CHECKSUM の Validation を、PostgreSQL 17 のソースから、ネットワーク型を含めて同じステップと、ロード済みの行に追記する 2 回目の Full Load (すべての行をスキップ)、厳密な CHECKSUM の Validation を実行しました。
- **単一 EC2 ホスト: 何もする必要はありません。** `deploy/cloudformation-ec2.yaml` は変わりません。ホストは最初の起動時に取得したコードを使い続けるため、このリリースが動くのは、このリリースで起動したホストだけです。
- **CDC インフラ: 再デプロイは不要です。** sink プラグインは引き続き v58 で、CDC スタックのテンプレートは変わりません。
- **Evaluation と Schema Conversion をもう一度実行してください。** 保存済みのセッションは復元のときにこのバージョンの規則で判定し直されるため、MySQL のビューのロックのようなテキスト、PostgreSQL のビューのロック、1 段階の domain のサイズの確認はすぐに反映されますが、ルーチンの言語、トリガーの `TRUNCATE` のイベント、domain のチェーン、domain が `NOT NULL` かどうかはソースから読み取るため、Evaluation をもう一度実行してから現れます (それまでは、別の domain を基にした domain は引き続き Unsupported で、domain が `NOT NULL` の列は引き続き除外の候補に示されます)。MySQL のビューの列のリストと、`text` として作成する長さのない PostgreSQL の `varchar` は、Schema Conversion をもう一度実行すると DDL に現れます。
- **このリリースで DDL が変わるものは、以前のバージョンが適用したものを適用し直してください。** Apply は **Replace existing objects** を選ばない限り、Aurora DSQL にすでにあるオブジェクトをそのままにします。以前のバージョンが適用した、列のリストのある MySQL のビューは、選択リストの列名のままです: そのビューを読むビューと一緒に選び、**Replace existing objects** で適用してください。以前のバージョンが適用した、`FOR SHARE` や `FOR NO KEY UPDATE` のある PostgreSQL のビューは、Aurora DSQL で引き続きすべての `SELECT` が失敗します: **Replace existing objects** でもう一度適用してください。以前のバージョンが長さのない `varchar` で作成したテーブルは、テーブルを作り直すまで (**Drop & reload**、または **Replace existing objects** を選んだ Apply) それを保ちます。それまでは、Schema Conversion をもう一度実行した後なら、サイズの確認と除外のポップアップはそうした列を `text` (1 MiB) として扱いますが、Aurora DSQL のテーブルは引き続き `varchar` (65,535 バイト) なので、確認に頼る前にテーブルを作り直してください。
- **`dsql_migrator` を import するプログラム:**
  - v0.1.593 の `VIEW_LOCK_REWRITTEN_NOTE` と `view_lock_refused_note` は、`dsql_migrator.core.mysql_view_sql` と `dsql_migrator.core.converter` から削除されました: 実際の MySQL のビューがそこに至ることはありませんでした。`rewrite_unsupported_lock_strength` と `row_lock_refusal` は残ります。
  - Query Converter は、PostgreSQL が予約している MySQL の名前を引用符で囲んで書き (`"user"`)、PostgreSQL の `E'...'` の文字列を書かれたまま残し (`E'it\'s'` は `E'it\'s'` のままです。以前は同じ値の `e'it''s'` でした)、MySQL の `SET time_zone` を `SET TIME ZONE …` と書くか新しいコード `TIME_ZONE` でフラグを付け、結合を内部結合にする上記の条件には `ROW_LOCK_REFUSED` ではなく `ROW_LOCK_OCC` を (そして `ALL`、`IS`、`NULL` のものには `ROW_LOCK_OCC` ではなく `ROW_LOCK_REFUSED` を) 返します。選択リストに引用符のない `intersect`、`except`、`lateral` を含む MySQL のクエリは、パースエラーになります。
- **移行すべきものはなく、v0.1.593 に戻すこともできます。** v0.1.593 は同じ Full Load の記録、保存済みのセッション、バケットを読みます。このバージョンが保存したセッションは `inner_domains` と `domain_not_null` を除いて復元される (アプリのログがそのフィールドの名前を記録します) ため、v0.1.593 は別の domain を基にした domain をこのバージョンが読み取った型で判定し、そこで Evaluation をもう一度実行して再び Unsupported と判定するまでは、列自身の domain の `CREATE DOMAIN` の文だけを示す Review needed とします。別の言語で書かれたルーチンには集約関数の文言を示し、`TRUNCATE` のトリガーを他のトリガーと同じく判定し、長さのない `varchar` を `varchar` として作成し、新しい注記や拒否はどれも示しません。

## v0.1.593

ツールが書き出す SQL を、現在の Aurora DSQL が実行できるものに合わせたリリースです。Query Converter の行ロックの注記は Aurora DSQL の楽観的並行性制御に従います: `SELECT ... FOR UPDATE` は、どんな `WHERE` 句でも、結合をまたいでもそのまま残し、Aurora DSQL が拒否する `FOR SHARE` (MySQL の `LOCK IN SHARE MODE`) と `FOR NO KEY UPDATE` は `FOR UPDATE` と書きます。`SAVEPOINT` と `RELEASE SAVEPOINT` は Query Converter をそのまま通ります。PostgreSQL の domain の列は **Unsupported** ではなく **Review needed** (先に Aurora DSQL で domain を作成します) になり、その列にかかるインデックスも作成されます。`WITH CHECK OPTION` の付いた MySQL のビューは、Automatic と判定されながら適用に失敗する DDL にはならなくなり、ビューのチェックオプションと `SQL SECURITY INVOKER` (PostgreSQL ではそのオプション) は保持されます。PostgreSQL のソースの Full load + CDC は、`inet` の主キーが Aurora DSQL で `text` なら警告します。Cut over のロールバックの通知は、再ポイントする前にポイントインタイムリカバリを有効にするよう示します。ECS Fargate のアプリスタックはイメージのみの更新で適用でき、CDC インフラは再デプロイ不要です。

### 変更

- **Query Converter の行ロックの注記が Aurora DSQL の楽観的並行性制御に従うようになりました。** 以前は、すべての `SELECT ... FOR UPDATE` を Aurora DSQL にはもうない規則 (`FOR UPDATE` は、主キー全体の等値条件を持つ 1 つのテーブルだけ) でフラグし、Aurora DSQL が拒否する `FOR SHARE` と MySQL の `LOCK IN SHARE MODE` を Automatic として変換し、括弧で囲んだクエリや `UNION` にかかるロックは見ていませんでした。今は、ロック句ごとに Review needed の注記が 1 つ付きます。
  - `FOR UPDATE` と `FOR KEY SHARE` はそのまま残します (`ROW_LOCK_OCC`)。Aurora DSQL はロックを取らないため、何も待ちません: コミット時に選択した行を検査し、競合する変更が先にコミットされていればトランザクションを SQLSTATE 40001 で失敗させるため (`FOR KEY SHARE` では、その行の削除、キー列の変更、`FOR UPDATE` だけが競合します)、アプリケーションがトランザクション全体を再試行します。MySQL のソースでは、クエリが返した行だけを検査することが注記に加わります: MySQL のギャップロックはもう他のトランザクションの挿入を止めないため、確認してから挿入する処理 (check-then-insert) には、一意キーか、両方のトランザクションが `FOR UPDATE` で選択する行が必要です。
  - `FOR SHARE`、`LOCK IN SHARE MODE`、`FOR NO KEY UPDATE` は `FOR UPDATE` と書き (`ROW_LOCK_REWRITTEN`)、それで何が変わるかを注記が示します。`FOR SHARE` と `LOCK IN SHARE MODE` では、同じ行をこのように選択する 2 つのトランザクションが競合するようになり、その行を外部キーで参照する行の同時の挿入や更新も競合します。同じキーの行が存在することだけが重要なら、代わりに `FOR KEY SHARE` と書いてください。`FOR NO KEY UPDATE` では、別のトランザクションがその行に対して行う `FOR KEY SHARE` とも競合するようになり、その行を外部キーで参照する行を挿入または更新するときに Aurora DSQL がコミット時に行う確認もこれに含まれます。
  - `SKIP LOCKED` (`SKIP_LOCKED`) と `NOWAIT` はそのまま残し、コミットの前には何もロックされないため、どちらも何の効果もないことを注記が示します: `SKIP LOCKED` は、この方法でキューから行を取るすべてのワーカーに同じ行を渡し、`FOR UPDATE` と組み合わせると、最初にコミットしたワーカー以外はすべて 40001 で失敗します (代わりにワーカーごとに別々のキーを割り当ててください)。`NOWAIT` は失敗することがありません。`OF` のリストはそのまま残します。
  - MySQL のソースでは、PostgreSQL の規則が、したがって Aurora DSQL が書かれたままでは拒否するロックに、代わりに使う書き方を添えてフラグを付け、SQL はそのままにします (`ROW_LOCK_REFUSED`): `UNION`、`INTERSECT`、`EXCEPT` の中のロック、集約、`GROUP BY`、`HAVING`、`DISTINCT`、ウィンドウ関数と一緒に使うロック、それらや `UNION`、外部結合を持つ派生テーブルの上に `OF` のリストなしでかけるロック、そして外部結合の NULL になる側にかけるロック (`OF` のリストがないか、その側を指定したもの) です。ただし、`WHERE` の条件がその結合を内部結合にする場合は拒否されません (`NOT` は PostgreSQL が読むとおりに読みます: `NOT (b.x = 1 AND a.y = 2)` は内部結合にしません)。括弧で囲んだ結合は、(MySQL がビューの結合を書くように) どれだけ深く入れ子になっていても、その中の派生テーブルとともに判定します。注記は、実行できる `OF` のリストを示す (`WITH` のクエリは含めません。PostgreSQL はそれを拒否し、`OF` のリストがなければそれをロックしません) か、行をサブクエリまたは別の `SELECT ... FOR UPDATE` でロックするよう示します。

  Aurora DSQL で文そのものを実行して検証しました: キーではない `WHERE`、結合、`OF` のリストと一緒に使う `FOR UPDATE` は実行でき、`FOR KEY SHARE` も実行できました。`FOR SHARE` と `FOR NO KEY UPDATE` は拒否されました (0A000)。2 つのセッションで、`SKIP LOCKED` はもう一方のセッションが `FOR UPDATE` で選択した行を返し、`NOWAIT` はエラーなしにその行を返し、2 番目にコミットしたトランザクションが 40001 を受け取りました。集約、`GROUP BY`、`DISTINCT`、ウィンドウ関数、`UNION`、集約する派生テーブル、`LEFT JOIN` を `OF` なしで使う形は拒否され (0A000)、注記が示す書き方 (サブクエリの中のロック、`OF` のリスト) は実行できました。続いて、行ロックのある MySQL のクエリ 35 個を Query Converter で変換して Aurora DSQL で実行しました: 書かれたままで拒否されるかどうかのツールの判定は 34 個で Aurora DSQL と一致し、その中には `WHERE` の条件が内部結合にする `LEFT JOIN`、`AND` にかけた `NOT`、二重の括弧の中の結合、括弧で囲んだ結合の中の派生テーブル、`WITH` のクエリがあります。残りの 1 つは既知の問題にあります。
- **AI DBA にも同じ規則を伝えます。** AI DBA に伝える Aurora DSQL の説明に、上記の行ロックとセーブポイントが加わりました: `SAVEPOINT`、`RELEASE SAVEPOINT`、`ROLLBACK TO SAVEPOINT` はサポートされますが、`ROLLBACK TO SAVEPOINT` では 40001 は解消されないため、トランザクション全体を再試行します。
- **Aurora DSQL が domain の基本型をサポートしていれば、PostgreSQL の domain の列は Unsupported ではなく Review needed (`PG_UNSUPPORTED_TYPE`、`MANUAL`) になりました。** 以前は Unsupported で、注記はその `CREATE` が拒否されることと、Aurora DSQL が `CREATE DOMAIN` をサポートすることを同時に述べ、その列にかかるインデックスはすべてスキップしていました。ツールは引き続き domain を作成しません: 列は domain を型として保ち、検出結果 (作業量は Simple、同じテーブルに型が変わる列があれば Medium) は、適用する前にソースの定義 (psql の `\dD+` で確認できます) で各 domain を Aurora DSQL に作成する (Aurora DSQL にまだないスキーマの domain は `CREATE SCHEMA IF NOT EXISTS` の後に作成します。Apply はスキーマをそのテーブルとともに作成するため、それより前にはそのスキーマでの `CREATE DOMAIN` が失敗します) か、列を domain の基本型に変更してその CHECK を列に加えるよう示します。示す例には、その domain 自身の基本型が入ります。domain にかかるキーとインデックスは、その基本型で判定します: `text` を基にした domain にかかるインデックスは作成されるようになり、`bytea`、`json`、`jsonb`、`interval`、`time with time zone` を基にした domain にかかるインデックスは引き続き作成されず、そうした列は主キーにも入れられません (`BYTEA_KEY`。注記が domain の名前を示すようになりました。または `PG_UNINDEXABLE_COLUMN`)。基本型は長さとともに読み取るため (`varchar(20)` を基にした domain)、そうしたキーに誤ったキーのサイズの注記は付かず、複合キーの先頭の列にもなれます。Evaluation の CDC の確認も Start CDC 自身の確認と同じくその長さの基本型で判定し、Full Load は `bigint` や `integer` を基にした domain をキーとする大きなテーブルを、`bigint` をキーとするテーブルと同じようにキーの範囲に分けて読み取ります。引き続き **Unsupported** で、その理由を示すのは、Aurora DSQL にない型を基にした domain (`money`、`cube`、`citext`、`oid` など。Schema Conversion で列の型を変更してください)、65535 を超える `varchar(n)` や 4096 を超える `char(n)` を基にした domain (Aurora DSQL がそうした列と同じく拒否します。列を `text` に変更してください)、そしてツールが 1 段階しか読まない、別の domain を基にした domain (内側の domain の基本型を Aurora DSQL がサポートしているなら、適用する前に両方を作成してください) です。Aurora DSQL に `CREATE TYPE` がないという説明が付くのは、enum、composite、range の型だけになりました。Aurora DSQL で文そのものを実行して検証しました: `CHECK`、`NOT NULL`、`DEFAULT`、名前付きの制約を持つ domain と、別の domain を基にした domain は作成でき、その制約が適用されました (23514)。domain 型の主キー、domain 型の行への `INSERT … ON CONFLICT DO UPDATE`、`text` を基にした domain への一意インデックスは動作しました。`jsonb` や `bytea` を基にした domain へのインデックスと、`bytea` を基にした domain の主キーは、基本型と同じく拒否されました (0A000)。PostgreSQL 16 のソースから、ツールの Evaluation、Schema Conversion、Apply でも検証しました: domain の列を持つテーブルは、`CREATE SCHEMA IF NOT EXISTS` と `CREATE DOMAIN` の説明とともに Review needed と判定され、クラスターにまだないスキーマでの `CREATE DOMAIN` は失敗し (3F000)、スキーマと domain を作成した後はテーブルが適用されて列は domain を保ち、domain が拒否する値は拒否されました (23514)。`varchar(70000)` と `char(5000)` を基にした domain は Unsupported と判定され、Aurora DSQL はその domain の作成を拒否しました (54000)。
- **`dsql_migrator` を import するプログラム向けの新しい公開ヘルパー** (既存のシグネチャはそのまま動作します。名前が変わった Query Converter のコードはアップグレードの注意にあります):
  - `dsql_migrator.core.mysql_view_sql` (`dsql_migrator.core.converter` からも import できます): `rewrite_unsupported_lock_strength(lock)`、`VIEW_LOCK_REWRITTEN_NOTE`、`view_check_option_note(kind, *, over_view=False)`、型のインデックスと Aurora DSQL がそのビューを通して書き込めないビューを返す `mysql_view_index(tables, views=(), zone=None)`、Aurora DSQL が MySQL の行ロックを書かれたままでは拒否する理由を返す (拒否しなければ `None`) `row_lock_refusal(lock)`、そして `view_lock_refused_note(refusal, *, rewritten=False)`。`SchemaConverter.convert_view` は省略可能なキーワード専用引数 `read_only_views` を、`pg_view_ddl` は省略可能なキーワード専用引数 `options` (既定は `()`) を受け取ります。`dsql_migrator.core.models.ViewDef.options` は PostgreSQL のビューのオプションを保持します (空なら保存するペイロードには含めません)。
  - `dsql_migrator.core.converter_postgres`: `pg_domain_verdict(column)` (`creatable`、`base_unsupported`、`base_unknown`)、`pg_storage_type(column)`、`pg_domain_base_clause(column)`、`pg_domain_reason(column)`。
  - `dsql_migrator.core.cdc`: `CDC_INET_TEXT_KEY_HEADER`、`inet_text_key_warning(entries, *, before_load=False, text_in="target")`、`network_type_reload_sentence(tables, *, sink_plugin=None, opening=False, inet_keyed=())`。`dsql_migrator.core.target_introspector.target_column_types(columns, *, connection_factory)` は、指定した列の型を読み取ります。
  - `dsql_migrator.ui.data_migration`: `pre_load_inet_text_key_warning`、`cdc_pre_load_inet_text_key_warning`、`cdc_inet_text_key_tables`。`cdc_pre_load_network_type_warning` は省略可能なキーワード専用引数 `inventory` を受け取ります。
  - `dsql_migrator.core.query_converter`: `CODE_TABLE_LOCK`、`CODE_ADVISORY_LOCK`、`CODE_DECLARE_CURSOR`。

### 修正

- **`WITH CASCADED CHECK OPTION` または `WITH LOCAL CHECK OPTION` の付いた MySQL のビューが、Automatic と判定されながら適用に失敗する DDL にはならなくなりました。** その定義を生のコマンドとして読んでいたため、変換は `CREATE VIEW … AS CREATE ALGORITHM=…` と書いていました。今は、Aurora DSQL が変換したビューを通して書き込める場合、つまり `FROM` にテーブルが 1 つで、結合も `WITH` もなく、テーブルからそのまま読む列が 1 つ以上あり、`DISTINCT`、`GROUP BY`、`HAVING`、`LIMIT`、集合演算、集約、ウィンドウ関数がなければ、チェックオプションを `WITH (check_option=cascaded)` (または `local`。何も付かない `WITH CHECK OPTION` は MySQL と同じく `cascaded`) として保持します。それ以外のビューと、Aurora DSQL が通して書き込めないビューを読むビューでは、チェックオプションを省いて Review needed の注記 (`VIEW_NOT_CONVERTED`) を付けます: そのビューは Aurora DSQL では読み取り専用になるため、アプリケーションがビューのテーブルに直接書き込み、規則も自分で確認します。ツールがクエリとして読めない定義を持つ MySQL のビュー (MySQL の `TABLE t` など) は、Automatic と判定された壊れた DDL ではなく、変換できなかったことを示すプレースホルダー (`VIEW_NOT_CONVERTED`) になります。MySQL 8.0 のソースから、ツールの Evaluation、Schema Conversion、Apply で検証しました: `WITH CASCADED CHECK OPTION`、`WITH LOCAL CHECK OPTION`、何も付かない `WITH CHECK OPTION` の付いたビューと、そうしたビューの上の cascaded のビューは、チェックオプションとともに Aurora DSQL に作成され、それぞれのビューを通してその `WHERE` (または内側のビューの `WHERE`) に反する挿入は拒否され (44000)、守る挿入は成功しました。`WITH CHECK OPTION` の付いた結合のビューは注記を受けてチェックオプションなしに適用され、これまでどおり読めます。
- **ビューの `SQL SECURITY INVOKER` と、PostgreSQL のビューのオプションが保持されるようになりました。** MySQL の `SQL SECURITY INVOKER` は注記なしに省かれていたため、Aurora DSQL ではビューが所有者の権限でテーブルを読んでいました。今は `security_invoker=TRUE` になります (Aurora DSQL のビューは既定で所有者の権限で読むため、`SQL SECURITY DEFINER` は何も加えません)。PostgreSQL のビューは、ソースが返すビューの定義がクエリだけなので、`check_option`、`security_invoker`、`security_barrier` を失っていました。今は Evaluation がそれらをソースのカタログから読み取り (スキーマごとにクエリ 1 つ)、Schema Conversion が `WITH (…)` として書き、ソースのペインにも表示します。Aurora DSQL で文そのものを実行して検証しました: `WITH (check_option=cascaded)` と `local`、末尾に付ける `WITH CASCADED CHECK OPTION` と `WITH LOCAL CHECK OPTION`、`security_invoker`、`security_barrier` は受け付けられてビューのオプションに残り、ビューの `WHERE` に反するビュー経由の挿入は拒否され (44000)、結合のビューや通常の列がないビューのチェックオプションは拒否されました (0A000、*WITH CHECK OPTION is supported only on automatically updatable views*)。MySQL 8.0 と PostgreSQL 16 のソースから、ツールでも検証しました: MySQL の `SQL SECURITY INVOKER` のビューは Aurora DSQL に `security_invoker=true` で (チェックオプションがあったビューは `check_option` とともに) 作成され、PostgreSQL のビューは `check_option` (`cascaded` と `local`)、`security_invoker`、`security_barrier` を保ち、チェックオプションに反する挿入は拒否されました (44000)。
- **`SAVEPOINT` と `RELEASE [SAVEPOINT]` が Query Converter をそのまま通るようになりました。** 以前は `SAVEPOINT AS sp1` と `RELEASE AS sp1` になって Automatic と判定され (MySQL のソースでキーワードを大文字で書くと、誤った `MIXED_CASE_NAME` の注記とともに Review needed)、`RELEASE SAVEPOINT sp1` はまったく読めず、貼り付けた `BEGIN; … COMMIT` のブロックの中でも同じでした。今は、`ROLLBACK TO [SAVEPOINT]` がもともとそうだったように、`SAVEPOINT sp1` と `RELEASE SAVEPOINT sp1` と書かれ、Automatic です。MySQL はセーブポイントの名前を大文字小文字を区別せずに比べるため、MySQL のソースでは 3 つの文のすべてでセーブポイントの名前を小文字で書き (``SAVEPOINT `Sp1` `` は `SAVEPOINT "sp1"` になり、後の `RELEASE SAVEPOINT sp1` と同じセーブポイントです)、PostgreSQL が予約している名前 (`end`、`user`、`do` など) は引用符で囲みます。PostgreSQL のソースは PostgreSQL の規則のままです。Aurora DSQL で検証しました: `SAVEPOINT`、`SAVEPOINT` の有無にかかわらず `RELEASE`、`ROLLBACK [WORK | TRANSACTION] TO [SAVEPOINT]`、引用符で囲んだ名前は受け付けられ、`ROLLBACK TO SAVEPOINT` はセーブポイントの後の挿入を取り消しました。MySQL の `SAVEPOINT Sp_One`、`ROLLBACK TO SAVEPOINT sp_one`、`ROLLBACK TO sp_ONE`、`RELEASE SAVEPOINT SP_ONE` と、空白を含むバッククォートの名前を Query Converter が変換した結果も、Aurora DSQL で 1 つのトランザクションとして実行でき、セーブポイントまで取り消した挿入は残りませんでした。
- **Query Converter は、Aurora DSQL にまったくないロックにフラグを付け、書かれたまま残します。** MySQL の `LOCK TABLES` と `UNLOCK TABLES`、PostgreSQL の `DECLARE ... CURSOR`、PostgreSQL のアドバイザリーロックの呼び出し (`pg_advisory_lock()`、`pg_try_advisory_xact_lock()` など) は Automatic で変換され、PostgreSQL の `LOCK t` はクエリ `LOCK AS t` になり、`LOCK TABLE t READ`、`LOCK TABLE … IN … MODE`、MySQL のカーソルは読めませんでした。今は貼り付けたブロックの中でも、それぞれに Review needed の注記が付きます: テーブルロック (`TABLE_LOCK`) には、その文を外し、トランザクションが頼る行 (またはそうしたトランザクションがすべて選択する見張り用の行) を `FOR UPDATE` で選択して 40001 で再試行するよう示す注記が、カーソル (`DECLARE_CURSOR`) には、そのクエリを単独で実行し、大きな結果はキーでページに分けて読むよう示す注記が、アドバイザリーロック (`ADVISORY_LOCK`) には、見張り用の行を `FOR UPDATE` で選択するか、一意キーによって 1 つのセッションだけがコミットできる行を挿入するよう示す注記が付きます。Aurora DSQL がサポートする SQL には `LOCK` も `DECLARE` もなく、アドバイザリーロックもありません。`lock` という名前の列は以前と同じく読みます。
- **PostgreSQL のソースの Full load + CDC は、`inet` の主キーが Aurora DSQL で `text` なら警告するようになりました** (*An inet primary key is stored as text on Aurora DSQL*)。Full Load はそうしたキーのホストアドレスを `1.2.3.4/32` と、CDC は `1.2.3.4` と書き込むため、CDC は Full Load が書いた行を見つけられません: 更新ではその行の 2 つ目のコピーが入り、削除ではその行が残りますが、それを示すものがありませんでした。ロードの前には、選択したテーブルのキーが Aurora DSQL または Schema Conversion の DDL で `text` なら、Full Load ステップが警告します。ロードの後には、ツールが最後に読み取った Aurora DSQL と Schema Conversion の DDL が一致する場合に Start CDC のセクションが警告し、Start CDC のダイアログはその時点の Aurora DSQL でキー列の型を読み取ります。警告は、Schema Conversion の DDL でキーを `inet` のままにし、バージョン 0.1.592 以降がデプロイした CDC インフラで **Drop & reload** によりロードする (ロードの後なら、Full Load ステップでそのテーブルを **Drop & reload** で再ロードする) よう示します。どの sink プラグインでも出る警告で、何も止めません。Full Load の行がない CDC のみの移行では警告しません。
- **sink プラグイン v58 より古い (またはプラグインがわからない) CDC インフラでの、ネットワークアドレスの確認の 2 つの抜け:**
  - Full load + CDC のロードの前、Full Load ステップはテーブルを今 Aurora DSQL にある列だけで判定していました。以前のバージョンが `inet`、`cidr`、`macaddr`、`macaddr8` の列を `text` として作成したテーブルには触れていませんでしたが、**Drop & reload**、または **Replace existing objects** を選んだ Apply は、Schema Conversion の DDL からそのテーブルをネットワークアドレスの型で作り直し、そのスタックでは Start CDC がそのテーブルを拒否します。警告はそうしたテーブルを示し、作り直さずにロードするよう示すようになりました。ただし、そこで `inet` の主キーが `text` のテーブルは例外です: そのままでは CDC がロードした行を見つけられないため、警告は、そのテーブルには `inet` のキーの警告が求める **Drop & reload** が必要で、ロードの前に CDC インフラをデプロイし直す必要があると示します。
  - ソースで *名前が変わったように見える (looks renamed)* 列についての Fix target schema の注記は、新しい列をそのネットワークアドレスの型で追加する文を示していましたが、それはそうしたスタックでまさに修正が保留する列です。今は `ALTER TABLE … ADD COLUMN … text` を示し、その理由を述べます。
- **キー列の検出結果 (`TOO_MANY_KEY_COLUMNS`) が、Aurora DSQL のエラー 54011 をドキュメントどおりに引用するようになりました: *more than 8 column keys in an index are not supported*** (以前は *… column keys are not allowed*)。実機で検証: 9 列の主キーはまさにこのメッセージを受け取ります。
- **Cut over の *Keep the source as your rollback anchor* の通知が、再ポイントする前に Aurora DSQL クラスターのポイントインタイムリカバリ (point-in-time recovery) を有効にする** (既定では無効で、復旧できる期間は有効にした時点から始まります) か、AWS Backup でクラスターをバックアップするよう示すようになりました: 復元すると新しいエンドポイントを持つ新しいクラスターが作成されるため、Aurora DSQL 上の誤った変更は元に戻せますが、ソースへ戻れるわけではありません。

### 既知の問題

- **引き続き以前のバージョンから: Aurora DSQL で `text` として保存した PostgreSQL の `inet` の主キーは、CDC と組み合わせて使えません** (v0.1.592 の既知の問題)。ツールは Full load + CDC でこれを警告するようになりましたが (修正を参照)、そうしたキーを変更はしません: キーは `inet` のままにし、以前のバージョンがそのキーを `text` として作成したテーブルは作り直してください (**Drop & reload** がこのバージョンの DDL で作成します)。CDC がそのテーブルをストリーミングするなら、バージョン 0.1.592 以降がデプロイした CDC インフラで行ってください。
- **定義に `FOR SHARE` や `FOR NO KEY UPDATE` がある PostgreSQL のビューは、引き続き書かれたまま変換され、Automatic と判定されます。** Aurora DSQL はそのビューを作成しますが、そのビューからの `SELECT` はすべて失敗するため (0A000)、適用する前にビューのターゲットの DDL でロックを `FOR UPDATE` に変えてください (同じキーの行が存在することだけが重要なら `FOR KEY SHARE` に)。
- **Query Converter は、Aurora DSQL が実行する外部結合の MySQL の行ロックを、拒否されると示すことがあります。** NULL になる側にかけた `WHERE` の条件は結合を内部結合にしてロックを認めますが、ツールがそれを見分けるのは列そのものにかけた条件 (`WHERE b.x = 1`) だけで、算術や関数を通した条件 (`WHERE b.x + 1 = 2`) では見分けません: そうしたクエリは、Aurora DSQL が書かれたまま実行するにもかかわらず (実機で検証)、代わりに使う書き方とともに `ROW_LOCK_REFUSED` の注記を受けます。どちらでも SQL は書かれたままなので、NULL になる側にかけた `WHERE` の条件が NULL でない値でしか真にならないなら、その注記は無視してください。

### ドキュメント

- **マニュアルがこれらの変更に合わせて更新されました:** [§9.1](docs/manual/ja/09-query-validation.md#91-クエリを変換する) は、PostgreSQL のソースのクエリも含めて行ロックの注記と、テーブルロック・カーソル・アドバイザリーロックの注記を説明します。[§2.4](docs/manual/ja/02-evaluation-and-schema-conversion.md#24-検出結果リファレンス) には domain の列の行が加わりました。第 2 章のビューの項目は、ビューのチェックオプションと `SQL SECURITY INVOKER` (PostgreSQL ではそのオプション) が保持されること、MySQL のチェックオプションが省かれる場合、そして MySQL はビューを保存するときに行ロックを外すため、Aurora DSQL には行ロックが届かないことを説明します。型マッピング ([§2.3](docs/manual/ja/02-evaluation-and-schema-conversion.md#23-型マッピング-リファレンス)) には domain の行 (*As on the source*、Review needed。Aurora DSQL にそのスキーマがなければスキーマから作成します) と、Aurora DSQL にない型 (または長すぎる `varchar(n)`/`char(n)`) を基にした domain の新しい行があり、第 2 章の要約の表と Aurora DSQL がインデックスを作成できない列についての段落、第 0 章、第 6 章、第 8 章、FAQ もこれに合わせました。§2.3 の `inet` の行と第 6 章の [PostgreSQL 固有の事項](docs/manual/ja/06-limitations.md#postgresql-固有の事項) は、`inet` のキーの警告を示します。
- **Cut over と準備:** [§10.3](docs/manual/ja/10-conclusion.md#103-カットオーバー-アプリケーションを-dsql-へ切り替える) のロールバックのアンカーと FAQ の Q28 は、再ポイントする前にポイントインタイムリカバリを有効にするよう示し、§10.3 の導入と 2 つのランブックには、ツールが移行しないもう 1 つのものとして、アプリケーションが呼び出す関数とプロシージャが加わりました (ルーチンは呼び出し側より前ならいつでも、トリガーの関数はそのトリガーより前に)。[§1.1](docs/manual/ja/01-setup.md#11-前提条件) は、Aurora DSQL の一般提供 (GA) バージョン (PostgreSQL 16、`MVR.2025.1`) のクラスターを使うよう示します: PostgreSQL 18 のプレビュー (`MVR.2026.1`) はエフェメラル (ephemeral) クラスターでしか動かず、そのクラスターにはバックアップもポイントインタイムリカバリもなく、7 日以内にデータとともに削除されるため、試行にだけ使い、マイグレーションのターゲットには使いません。
- **Aurora DSQL がテーブルの 1 つのキー範囲に書き込む毎秒約 20,000 行という数値に、それが出てくるすべての箇所で測定時期を示しました:** 第 3 章、第 7 章、第 11 章、第 12 章、README の `DSQL_MIGRATOR_FULL_LOAD_BATCH_PARALLELISM` の行、そして Settings > Full Load (実行中のバッチについての通知と *Reader shards per large table* のヘルプ) です。この数値は 2026 年 10 月、AWS が書き込みのスループットを高めるとしている Aurora DSQL の 2026 年 11 月のストレージのアップグレードの前に測定したものです。
- **以前のバージョンがネットワークアドレスの列を `text` として作成したテーブルについての v0.1.592 のアップグレードの注意で、`inet` の主キーを例外として示しました** (既知の問題を参照)。
- 英語・韓国語・日本語のいずれも同様です。

### アップグレードの注意

- **アプリスタック (ECS Fargate): イメージのみの更新で十分です。`ContainerImageUri` を 0.1.593 のイメージに設定してください。** `deploy/cloudformation.yaml` は既定のイメージ以外は変わらず、IAM の変更もありません。実行中のジョブは先に終えるか止めてください: タスクの置き換えでジョブは終了します。
- **単一 EC2 ホスト: 何もする必要はありません。** `deploy/cloudformation-ec2.yaml` は変わりません。ホストは最初の起動時に取得したコードを使い続けるため、このリリースが動くのは、このリリースで起動したホストだけです。
- **CDC インフラ: 再デプロイは不要です。** sink プラグインは引き続き v58 で、CDC スタックのテンプレートは変わりません。
- **Evaluation と Schema Conversion をもう一度実行してください。** 保存済みのセッションは復元のときにこのバージョンの規則で判定し直されるため、domain の判定と MySQL のビューの注記はすぐに変わりますが、PostgreSQL のビューのオプションと domain の基本型の長さはソースから読み取るため、Evaluation をもう一度実行してから表示されます。Apply は **Replace existing objects** を選ばない限り、Aurora DSQL にすでにあるオブジェクトをそのままにするため、以前のバージョンが適用したビューやテーブルは、適用したときの DDL のままです (オプションのない PostgreSQL のビュー、domain の列に作成されるようになったインデックスのないテーブル)。とくに `SQL SECURITY INVOKER` の MySQL のビューは、単独で選んで **Replace existing objects** で適用してください: 以前のバージョンが適用したそのビューは、そのテーブルを所有者の権限で読み取ります。
- **列が使う PostgreSQL の domain は、そのテーブルを適用する前に、それぞれ Aurora DSQL で作成してください** (定義はソースからコピーしてください。psql の `\dD+` で確認できます): domain がそこにできるまで、そのテーブルの `CREATE TABLE` は失敗します。Aurora DSQL にまだないスキーマの domain は、先にスキーマを作成してください (`CREATE SCHEMA IF NOT EXISTS`)。
- **`dsql_migrator` を import するプログラム: Query Converter のコード `FOR_UPDATE_MULTI_TABLE`、`FOR_UPDATE_NO_EQUALITY_PREDICATE`、`FOR_UPDATE_VERIFY_PK` は、その定数 (`CODE_FOR_UPDATE_MULTI_TABLE`、`CODE_FOR_UPDATE_NO_EQUALITY`、`CODE_FOR_UPDATE_VERIFY_PK`) とともに削除されました。** 代わりに `ROW_LOCK_OCC`、`ROW_LOCK_REWRITTEN`、`SKIP_LOCKED`、`ROW_LOCK_REFUSED` (`dsql_migrator.core.query_converter` の `CODE_ROW_LOCK_OCC`、`CODE_ROW_LOCK_REWRITTEN`、`CODE_SKIP_LOCKED`、`CODE_ROW_LOCK_REFUSED`) を使います。
- **Query Converter は MySQL のセーブポイントの名前を小文字で書きます。** 引用符で囲んだ名前と PostgreSQL が予約している名前は引用符で囲みます: ``SAVEPOINT `Sp1` `` は `SAVEPOINT "sp1"` になり、Aurora DSQL では引用符なしの `sp1` や `Sp1` と同じセーブポイントを指します。
- **移行すべきものはなく、v0.1.592 に戻すこともできます。** v0.1.592 は同じ Full Load の記録、保存済みのセッション、バケットを読みます。このバージョンが保存したセッションは保存されたとおりに復元され、PostgreSQL のビューのオプションだけが除かれます (アプリのログがそのフィールドの名前を記録します)。v0.1.592 は domain の列を再び Unsupported と判定し、チェックオプションのある MySQL のビューを適用に失敗する DDL に変換し、`FOR SHARE` と `LOCK IN SHARE MODE` をそのままにし、新しい警告はどれも表示しません。

## v0.1.592

Aurora DSQL が新たにサポートした機能に合わせたリリースです。Aurora DSQL がトリガーと SQL・PL/pgSQL の関数・プロシージャを実行できるようになったため、Evaluation はトリガーとルーチンを **Unsupported** ではなく **Review needed** と判定します。ツールは引き続きこれらを移行せず、各検出結果が手作業で作り直す方法を示します: トリガーを作成するのはデータのロードが終わった後、CDC ならカットオーバーのときです。PostgreSQL の `inet`、`cidr`、`macaddr`、`macaddr8` の列は Aurora DSQL でも型を保つようになり、このバージョンがデプロイした CDC インフラ (sink プラグイン v58) がそれらをストリーミングします。Evaluation と Apply は、データベースあたり 1,000 スキーマという Aurora DSQL の新しい上限を使います (以前は 10)。ほかに、CDC が `text` の列に書き込んだ `inet` のホストアドレスで起きていた誤った CHECKSUM の不一致と、ソースのトリガーが行った処理を CDC は複製しないという AI DBA の誤った説明を修正しました。ECS Fargate のアプリスタックはイメージのみの更新で適用でき、CDC インフラで Delete CDC infrastructure と再デプロイが必要なのは、PostgreSQL のネットワークアドレスの列をストリーミングする場合だけです。

### 変更

- **トリガー (`TRIGGER_UNSUPPORTED`) と関数・ストアドプロシージャ (`PROC_PLPGSQL`) は、Unsupported ではなく Review needed (`MANUAL`) になりました。ルール ID は変わりません。** Aurora DSQL は、PL/pgSQL のトリガー関数によるトリガーと、SQL・PL/pgSQL の関数・プロシージャ (`CALL` と `DO` を含む) をサポートしています。ECS Fargate 上で PostgreSQL ソースを使って検証しました: PL/pgSQL のトリガー 1 つと関数 2 つが Review needed と判定され、Aurora DSQL にはどれも作成されませんでした。ツールは引き続きこれらを移行しないため、各検出結果がすべきことを示し、そのオブジェクトに対する Schema Conversion の注記も同じことを述べます。
  - MySQL のトリガーやルーチンは PL/pgSQL で書き直します (`SET NEW.col = …` は `NEW.col := …` と `RETURN NEW` に、`SIGNAL` は `RAISE EXCEPTION` に、カーソルのループは `FOR … IN` のクエリループになります)。PostgreSQL のものはその定義 (`pg_get_triggerdef()`、`pg_get_functiondef()`) から作り直し、たいていはそのまま動作します。
  - Aurora DSQL の PL/pgSQL には、`EXCEPTION` ブロック、明示的なカーソルとカーソルの `FOR` ループ、`RAISE LOG`/`DEBUG`、システム予約のエラーコードがないため、それらが必要なロジックはアプリケーションに移します。3,000 行を超えて書き込むプロシージャは、分割して `COMMIT` する必要があります。これができるのは、明示的なトランザクションブロックの中ではなく、トップレベルで `CALL` したときだけです。ルーチンは、何かが呼び出す前に作成してください。
  - トリガーをターゲットに作成するのは、データのロードが終わった後、CDC の移行なら最終ドレインの後のカットオーバーのときにしてください。Full Load と CDC がコピーする行には、ソースのトリガーが行った処理がすでに反映されているため (MySQL の行ベースの binlog と PostgreSQL のロジカルデコーディングは、トリガーが変更した行も運びます)、それらが書き込んでいる間にトリガーがあると同じ処理がもう一度行われ、トリガー自身の書き込みも各バッチの 3,000 行のトランザクションに算入されます。**Drop & reload**、または Schema Conversion の Replace はテーブルのトリガーも削除するため、その後で作り直してください。

  作業量の判定は次のとおりになりました。

  | オブジェクト | MySQL のソース | PostgreSQL のソース |
  |---|---|---|
  | トリガー | Medium | Simple (トリガー関数は別に判定) |
  | 関数、ストアドプロシージャ | Significant | Medium |

  移行準備度のスコアが上がり、これらのオブジェクトのために判定が **Unsupported objects** にとどまることはなくなりました。たとえば、問題のないテーブル 50 個と MySQL のトリガー 5 個は 91 点 (*Unsupported objects*) でしたが、今は 96 点 (*Ready*) です。PostgreSQL のトリガーとその関数が作業量の重みに加える値は 14 ではなく 4 になりました。引き続き **Unsupported** なのは、MySQL のスケジュールイベント (`EVENT_UNSUPPORTED`。推奨事項に、イベントの本体を PL/pgSQL のプロシージャとして作り直して `CALL` する Lambda 関数という方法が加わりました) と、PostgreSQL で Aurora DSQL が扱えないユーザー定義の集約関数とウィンドウ関数 (`PROC_PLPGSQL`。クエリかアプリケーションで計算するという専用の推奨事項が付きます) です。
- **Schema Conversion、AI DBA、アプリケーションコードのスキャンも同じことを述べます。** 生成した DDL の上のバナーは *Some source objects are not migrated* (引き続き warning) になり、ソースのエンジンに合わせて作り直す方法を示します。ボタンは **Ask AI DBA how to re-create these** になり、最初の質問もエンジンに合わせます (PostgreSQL のソースではイベントについて尋ねません)。変換レポートの *Objects not migrated* の表は、トリガー、ルーチン、イベントの *What to do* を埋めるようになり、JSON ではそうしたオブジェクトごとに `classification` (`MANUAL` または `UNSUPPORTED`。`format_version` は 1 のまま) が付きます。Unsupported のものが 1 つもなければ、*Needs attention* の一覧はそれらを修正するものではなく確認するものとして数えます。AI パネルの変換のバーは *Converted*、*Re-create by hand*、*Not supported* に分かれます。AI DBA に伝える Aurora DSQL の説明、`TRIGGER_OR_ROUTINE_USAGE` の推奨事項、Data Migration のテーブル選択のツールチップもこれに合わせました。
- **MySQL の `ON UPDATE CURRENT_TIMESTAMP` に対する推奨事項 (`ON_UPDATE_TIMESTAMP`、引き続き Review needed、Simple) が、`BEFORE UPDATE` トリガー (`NEW.col := CURRENT_TIMESTAMP`) を示すようになりました。** このトリガーはロードの後 (CDC ならカットオーバーのとき) に作成します: それより前に作成すると、CDC が適用する更新のたびに、コピーした値のタイムスタンプが付け直されます。Evaluation と Schema Conversion のどちらも同じです。
- **PostgreSQL の `inet`、`cidr`、`macaddr`、`macaddr8` の列は Aurora DSQL でも型を保ち、Automatic と判定されるようになりました。** 以前は `text` になり、`PG_UNSUPPORTED_TYPE` の検出結果 (Review needed、Medium) が付いていました。ターゲットでもその演算子、関数、インデックスが使え、キー、DEFAULT (`'10.0.0.0/8'::cidr` など)、部分インデックスの条件式もそのまま移ります。そうした列にかかるキーやインデックスは型の固定長で見積もるため、キーのサイズに関する注記は付きません。CDC の実行中にソースがこれらの型の列を追加すると、Fix target schema はその型のまま追加します。これらの型の配列は引き続き `jsonb` です。Full Load はターゲットの型にかかわらず 4 つの型をテキストとして読み取るため、Aurora DSQL が各値をその列の型として解釈し、以前のバージョンがそうした列を `text` として作成したテーブルは以前とまったく同じようにロードされます。Full Load が Aurora DSQL にすでにある行を確かめるとき (既存の行をスキップするときや、コミットの応答がなかったバッチを再試行するとき) は `inet` と `cidr` のキーを値として比較するため、キーが本来の型で保存された行も見つけます。`PG_UNSUPPORTED_TYPE` のリスクの説明は、ネットワークの演算子ではなく幾何の演算子を例に挙げるようになりました。ECS Fargate 上で PostgreSQL ソースを使って検証しました: 列は Aurora DSQL に元の型で作成され、Full Load はすべての行をロードし、ロード済みの行に対してもう一度実行した Full Load は (`inet` をキーとするテーブルも含め) すべての行をスキップし、CHECKSUM Validation は一致しました。
- **このバージョンがデプロイした CDC インフラの sink プラグインは v58 で、これらの列をストリーミングします。** そうした値を型を指定せずに送るため、Aurora DSQL がそれを列の型として解釈します。v57 は `varchar` として送っており、Aurora DSQL はこれらの型に対してそれを拒否するため (42804、そうしたキーによる削除なら 42883)、そうした列の変更をすべて、スキーマドリフトのバナーとともにデッドレターにしていました。`text` の列、MySQL のテーブル、そのほかのすべての値は以前と同じように書き込みます。型の不一致のエラー (42804 または 42883) でも、sink は次のバッチでそのテーブルの列の型を読み直すようになりました。存在しない列やテーブルでは、すでにそうしていました。ECS Fargate 上で PostgreSQL ソースを使って検証しました: `inet` をキーとするテーブルと 4 つの型をすべて持つテーブルへの insert、すべてのネットワーク列の update、主キーの変更、delete と再 insert が dead letter なしでストリーミングされ、CHECKSUM Validation は一致しました。以前のバージョンがデプロイした CDC インフラでは:
  - Start CDC と Retry CDC は、何かを変更する前に、そうした列を持つテーブルを拒否します (*This CDC infrastructure cannot stream network-address columns*。テーブルとデプロイ済みのプラグインを示します)。テーブルは、ツールが読み取った Aurora DSQL の列の型で判定するため、`text` として作成したテーブルが拒否されることはなく、数えるのは CDC が送る列だけです (キャプチャーから除外した列と STORED の生成列は数えません)。Start CDC は開始の直前にターゲットのネットワークアドレスの列も一度読み取ります (PostgreSQL のソースのみ)。そのため PostgreSQL のソースでは、ツールが Aurora DSQL で読み取っていないテーブルを DDL だけで拒否することはありません。Start CDC のセクションは警告 (*Start CDC will check network-address columns*) を表示するだけで、判定はこの読み取りが行います。Start CDC がそれを読み取れなければ、最後に読み取ったカタログでテーブルを判定し、そのカタログにないテーブルがあれば何も変更せずに止まります (*Could not check network-address columns on Aurora DSQL*: Aurora DSQL を読み取れるようになったら Start CDC をもう一度実行してください)。
  - Full load + CDC では、まだ再デプロイしてもストリームの位置を失わないロードの前に、Full Load ステップが警告します。ロードは止めません。
  - Fix target schema は、ソースが追加したそうした列を保留し、代わりに `text` として追加する文を示します。
  - CDC ステップの古いプラグインに関する案内に、そのスタックではこれらの列をストリーミングできないことが加わります。
- **`dsql_migrator` を import するプログラム向けの新しい公開ヘルパー** (既存のシグネチャはそのまま動作します):
  - `dsql_migrator.core.dsql_limits.DSQL_MAX_SCHEMAS_PER_DATABASE` (1000)。assessor と schema applier がこの値を使います。
  - `dsql_migrator.core.assessor`: Evaluation と Schema Conversion が共有するテキストである `trigger_finding_texts(*, is_postgres)`、`routine_finding_texts(noun, *, is_postgres)`、`routine_finding_parts(routine, *, is_postgres)`、`unsupported_routine_finding_texts(kind)`、`event_finding_texts()`、`routine_noun(routine)`、`TRIGGER_TIMING`、`ON_UPDATE_TRIGGER_ADVICE`。`TriggerRule` と `ProcedureRule` は、省略可能なキーワード専用引数 `is_postgres` を受け取ります (既定は `False` で、MySQL の文言と判定)。
  - `dsql_migrator.core.models.ObjectRef.unsupported_kind`: Aurora DSQL が扱えない PostgreSQL のルーチンなら `aggregate` または `window function`、それ以外は `None` (保存するペイロードには含めません)。`dsql_migrator.core.conversion_report.NotMigratedRecord.classification` (既定は `UNSUPPORTED`)。
  - `dsql_migrator.core.cdc`: `NETWORK_TYPE_MIN_PLUGIN_VERSION` (`v58`)、`NETWORK_COLUMN_TYPES`、`is_network_column_type`、`plugin_streams_network_types`、`network_type_plugin_refusal(tables, *, sink_plugin=None)`、`network_type_unconfirmed_notice(tables, *, sink_plugin=None)`、`network_type_unread_refusal(tables, *, sink_plugin=None, error=None)`、`deployed_sink_plugin_sentence`、`CDC_NETWORK_TYPE_REDEPLOY`、`CDC_NETWORK_TYPE_REMEDY`。`dsql_migrator.core.cdc_schema_evolve.plan_target_fix` は省略可能なキーワード専用引数 `hold_network_types` (既定は `False`) を受け取り、`HELD_NETWORK_PLUGIN` が新しい保留の理由です。`dsql_migrator.core.target_introspector.target_network_columns(*, connection_factory)` は、ターゲットのネットワークアドレスの列を読み取ります。
  - `dsql_migrator.ui.data_migration`: `live_target_column_types_of(target_inventory)`、`ExclusionInputs.live_column_types` (最後のフィールドで、既定は `None`)、`DataMigrationState.live_target_column_types()`、`pre_load_network_type_warning`、`cdc_pre_load_network_type_warning`。`dsql_migrator.ui.schema_conversion`: `not_migrated_notice(inventory, *, is_postgres)` と `not_migrated_seed_question(source_engine)`。`generate_ddl_event_data` には `unsupported_routines` が加わり、`routines` はそれを数えなくなりました。`dsql_migrator.ui.ai_tools.unsupported_objects_note(*, is_postgres)`。AI DBA の `list_unsupported_objects` は `routines_without_dsql_form` も返します。

### 修正

- **Aurora DSQL はデータベースあたり 1,000 スキーマまで許すようになり、Evaluation と Apply がこの上限を使います (以前は 10)。** Evaluation の `SCHEMA_COUNT_LIMIT` の blocker は、移行が作成するスキーマとターゲットのクラスターにすでにあるスキーマを合わせて 1,000 を超えるときだけ出るため、データベースが 11 から 1,000 個の MySQL のソース (データベースごとにスキーマ 1 つ) は **Blocked** にならず、`MULTIPLE_DATABASES` の注記だけを受け取ります。この blocker はサービスの新しいメッセージ (*creating more than 1000 schemas is not allowed*) を引用し、クラスターにすでにあるスキーマは最大 10 個だけ示し (*… and 990 more*)、複数データベースの注記もデータベースを最大 10 個だけ示し、どちらも 3 桁区切りを使います (*1,001 schemas*)。上限に達したときの Apply のエラーは、ターゲットにはすでに 1,000 スキーマがあると示し、Apply は以前のメッセージと同じく新しいメッセージもその上限として認識します。エラーから SQLSTATE が失われた場合も同じです。
- **CDC が `text` の列に書き込んだ PostgreSQL の `inet` のホストアドレスについて、Validation が CHECKSUM の不一致を報告しなくなりました。** Full Load はそうした値を `1.2.3.4/32` と、CDC は `1.2.3.4` と書き込みます。Validation は両側を `inet` として読むようになりました。ソースと、Aurora DSQL の `inet` の列では、比較は変わりません。
- **これらのオブジェクトの作り直しを手伝う AI DBA が、ソースのトリガーが行った処理を CDC は複製しない、と言わなくなりました。** CDC は複製します: ソースのトリガーが変更した行は binlog とロジカルデコーディングのストリームに含まれるため、ロードの前にターゲットに作成したトリガーは同じ処理をもう一度行います。InnoDB のカスケード (CDC からは見えません) とイベントに触れるのは MySQL のソースのプロンプトだけで、PostgreSQL のソースのプロンプトは MySQL に言及しません。
- **Data Migration のテーブル選択のツールチップが、Schema Conversion がトリガーとルーチンを作成する、と言わなくなりました。** Schema Conversion が作成するのはビューで、トリガーとルーチンは手作業で作り直し、トリガーはロードの後に (CDC マイグレーションならカットオーバー時に) 作成します。

### 既知の問題

- **以前のバージョンから: Aurora DSQL で `text` として保存した PostgreSQL の `inet` の主キーは、CDC と組み合わせて使えません。** このバージョンより前は、すべての `inet` の列を `text` として作成しており、今も Schema Conversion で `text` に変更できます。Full Load はホストアドレスを `1.2.3.4/32` と、CDC は `1.2.3.4` と書き込むため、CDC は Full Load が書いた行を見つけられません: 更新ではその行の 2 つ目のコピーが入り、削除ではその行が残ります。そうしたキーは `inet` のままにしてください。以前のバージョンが `text` として作成したテーブルを `inet` に移すには、テーブルを作り直してください (**Drop & reload** がこのバージョンの DDL で作成します)。CDC がそのテーブルをストリーミングするなら、このバージョンがデプロイした CDC インフラで行ってください。

### ドキュメント

- **マニュアルが、Aurora DSQL が新たにサポートしたものと、ツールが引き続き移行しないものを説明するようになりました:** トリガーとルーチンは Review needed で、手作業で作り直し、ルーチンは呼び出し元より先に、トリガーはデータのロードが終わった後 (CDC マイグレーションならカットオーバー時) に作成します ([§2.4](docs/manual/ja/02-evaluation-and-schema-conversion.md#24-検出結果リファレンス)、および第 0 章、第 6 章、第 8 章から第 11 章、README)。[§4.4](docs/manual/ja/04-cdc-and-dsql-constraints.md#44-sink-がデータパスで-dsql-の制約を処理する方法) には CDC でのトリガーの行が加わりました: 最終ドレインの後のカットオーバーで作り直すか、何も書き込まないうちに作成して、それまで無効にしておきます (`ALTER TABLE … DISABLE TRIGGER`)。[§10.3](docs/manual/ja/10-conclusion.md#103-カットオーバー-アプリケーションを-dsql-へ切り替える) のカットオーバーのランブックには、Cut over ステップが示さない作業が加わりました: 再ポイントする前にトリガーを作り直します。CDC なら最終ドレインの後に (または無効にして作成しておいたトリガーを有効にし)、トリガーも削除する Drop & reload の後にも作り直します。FAQ は、Evaluation が MySQL のイベントはフラグするものの、`pg_cron` のような PostgreSQL のスケジューラーが実行するジョブはフラグしないこと (`pg_cron` 自体は、移行するデータベースにインストールされている場合に、インストール済みの拡張機能として示されるだけです) と、PostgreSQL の集約関数やウィンドウ関数は Unsupported であることを説明します。型マッピング ([§2.3](docs/manual/ja/02-evaluation-and-schema-conversion.md#23-型マッピング-リファレンス)) は 4 つのネットワークアドレスの型を保ち、上の `inet` のキーに関する注意を載せています。第 4 章と第 6 章 ([PostgreSQL 固有の事項](docs/manual/ja/06-limitations.md#postgresql-固有の事項)) は、どの CDC インフラがそれらをストリーミングするかと、Start CDC がテーブルをどう判定するか (開始の前に読み取る Aurora DSQL の列の型で、CDC が送る列だけを数えます) を説明し、[第 13 章](docs/manual/ja/13-excluding-tables-and-columns.md) は CDC がキャプチャできないほかのテーブルと並べてその拒否を示し、第 2 章と第 6 章の上限の行は 1,000 スキーマになりました。ツールが `text` に対応付ける型の一覧からは、ネットワークの型と `inet` がすべて外れました。英語・韓国語・日本語のいずれも同様です。sink コネクタの README は、プラグイン v58 がこれらの列を書き込む方法を説明します。

### アップグレードの注意

- **アプリスタック (ECS Fargate): イメージのみの更新で十分です。`ContainerImageUri` を 0.1.592 のイメージに設定してください。** `deploy/cloudformation.yaml` は既定のイメージ以外は変わらず、IAM の変更もありません。実行中のジョブは先に終えるか止めてください: タスクの置き換えでジョブは終了します。
- **単一 EC2 ホスト: 何もする必要はありません。** `deploy/cloudformation-ec2.yaml` は変わりません。ホストは最初の起動時に取得したコードを使い続けるため、このリリースが動くのは、このリリースで起動したホストだけです。
- **CDC インフラ: PostgreSQL のソースが本来の型の `inet`、`cidr`、`macaddr`、`macaddr8` の列をストリーミングしないなら、再デプロイは不要です。** CDC スタックのテンプレートと Debezium のプラグインは変わりません。以前のバージョンがデプロイした CDC インフラは、その sink プラグインのままで (Start CDC が新しいプラグインを登録することはありません)、MySQL も含めて、ほかのすべてのテーブルを以前どおりにストリーミングします。そうした列をストリーミングするには、**Delete CDC infrastructure** を実行し、このバージョンでもう一度デプロイしてください。sink プラグイン v58 が登録されます。Full load + CDC でロードの前に行えば、ストリームの位置は失われません。Full Load または Start CDC がレプリケーションスロットを作成した後なら、teardown がスロットとパブリケーションを削除し、次の Start CDC がそれらを作り直します。それが Full Load のスロットだった場合は、Start CDC のダイアログで *Re-snapshot every table instead* を選ぶか、Full Load を Drop & reload で再実行してください (マニュアルの第 13 章、*削除後に再び CDC を開始する*)。それまでは、Start CDC と Retry CDC がそうしたテーブルを拒否し、Full load + CDC はロードの前に警告します。
- **以前のバージョンがそうした列を `text` として作成したテーブルは、そのまま動作します (`inet` の主キーは除く。既知の問題を参照):** Full Load は以前どおりにロードし、CDC はどの sink プラグインでもストリーミングします。Schema Conversion はその列に本来の型を生成するようになり、Apply は **Replace existing objects** を選ばない限り既存のテーブルをそのままにします。Replace または Drop & reload はテーブルを本来の型で作り直します: 以前のバージョンがデプロイした CDC インフラでは、その後 Start CDC がそのテーブルを拒否するため、先に再デプロイするか、今のままにしておくなら Schema Conversion でその列を `text` に変更してください (キーなら既知の問題を参照)。
- **保存済みのセッションは、復元のときにこのバージョンの規則で判定し直されるため、** 復元した Evaluation には新しい判定とスコアが表示されます。以前のバージョンが保存したセッションの PostgreSQL の集約関数やウィンドウ関数は、Evaluation をもう一度実行するまで関数 (Review needed) として判定されます。以前のバージョンはルーチンの種類を記録していなかったためです。
- **移行すべきものはなく、v0.1.591 に戻すこともできます。** v0.1.591 は同じ Full Load の記録、保存済みのセッション、バケットを読みます。このバージョンが保存したセッションは保存されたとおりに復元され、PostgreSQL の集約関数やウィンドウ関数を含むセッションだけが、v0.1.591 が知らないフィールド 1 つ (そのルーチンの `unsupported_kind`。アプリのログがその名前を記録します) を除いて復元されます。トリガーとルーチンは再び Unsupported と判定されます。ネットワークアドレスの列は再び `text` に変換され、以前のバージョンがデプロイした CDC インフラでもそうしたテーブルを拒否しないため、その sink がそのテーブルの変更をすべてデッドレターにします。

## v0.1.591

Schema Conversion の機能リリースです。**Generate DDL for selected** の後、**Export report: HTML / JSON** で変換レポートをダウンロードできます。生成した各テーブルとビューを変換がどう扱うかを、ツールが適用する DDL から読み取って記録します。ほかに、編集した DDL から列の DEFAULT を読み取る表示用の処理、ダウンロードのエラーメッセージ 1 つの文言、復元した PostgreSQL のセッションで AI DBA が読む変換後の DDL を修正しました。ECS Fargate のアプリスタックはイメージのみの更新で適用でき、CDC インフラは再デプロイ不要です。

### 追加

- **Schema Conversion で、生成したテーブルとビューの変換レポートをダウンロードできるようになりました。*Generate DDL for selected* の後、*Generated DDL* の行の *Expand all* の横にある *Export report: HTML / JSON* です。** レポートは Apply が実行し Full Load がデータを入れる DDL から読み取るため、あなたが編集した DDL と、あなたが選んだ主キー戦略に従います。テーブルごとに次を示します。
  - ソースとターゲットの名前、そして作成されない場合はその理由
  - 主キー、キーの値の生成方法、そしてその戦略をあなたが選んだかどうか
  - 各列のソースと Aurora DSQL での型、NULL 許容、デフォルト、デフォルトが破棄された理由、通常の列になる生成列、MySQL の `ON UPDATE CURRENT_TIMESTAMP` (引き継がれません)、テキストの比較方法を変える照合順序、そして Data Migration で選んだ列の除外 (エクスポートした時点の状態)
  - 各インデックスと、作成されないインデックスの理由、各外部キーとそのアクション、そしてロード後に追加されるか、除外されるか、作成されないか、CHECK 制約とそのほかの制約
  - 画面の **Conversion warnings** と **Recommendations** に分け、画面と同じ方法で判定した注記、そして DDL

  続いて、ビューと、ソース全体のうち移行されないオブジェクトが並びます: トリガー、ルーチン、イベント、そして PostgreSQL では拡張機能、どの列にも所有されていないシーケンス、行レベルセキュリティ、データベースの照合順序です。ヘッダーは Apply がどこまで進んだかを示します: まだ適用していない、このセッションで適用済み (オブジェクトごとの結果 (作成・スキップ・失敗) と、その後 DDL が変わったかどうか)、アプリの再起動前に適用済み (オブジェクトごとの結果は残りません)、または Schema Conversion をスキップ、のいずれかです。HTML は単独で開ける 1 つのファイルで、概要の件数、*Needs attention* の一覧、検索とフィルターのバー、テーブルごとに折りたたんだセクションがあります。JSON (`format` `dsql-migration-toolkit/schema-conversion-report`、`format_version` 1) は同じ事実をツール向けに保持します: 存在しないキーは null、false または空を意味し、`exists_on_target` がないのはツールが把握していないときだけです。ファイル名は `schema_conversion_report_<database またはホスト>_<YYYYMMDD-HHMMSS>.html` (または `.json`) です。レポートは進行状況の通知を表示したままバックグラウンドで作成され、データベースを呼び出さず、ソースにもターゲットにも何も変更を加えず、AI の出力、認証情報、行データを含みません。適用の実行中はボタンを使えないため、レポートには適用の結果が含まれます。ファイルはページの既存の接続でブラウザに届くため、新しいルート、ポート、設定はありません。MySQL と PostgreSQL のソースが対象です。
- **`dsql_migrator` を import するプログラム向けの新しい公開ヘルパー** (既存のシグネチャはそのまま動作します):
  - 新しいモジュール: `dsql_migrator.core.conversion_report` には、レポートのレコードと `table_record`、`view_record`、`foreign_key_statement_facts`、そしてレコードを iterable で受け取って 1 つずつ描画する `render_report_json` / `render_report_html` があります。`dsql_migrator.ui.schema_conversion_report` (NiceGUI を import しません) には、`ConversionReportInputs` と、`ReportDownload` を返す `conversion_report_download(inputs, fmt)` (`fmt` は `html` または `json`) があります。
  - `dsql_migrator.core.converter`: `parse_target_column_texts(create_ddl)` は CREATE TABLE の各列を書かれたとおりに読み取ります。型、NOT NULL、インラインのキー、デフォルト、identity 句、生成式、照合順序、CHECK と、テーブルの CHECK を保持し (`TargetTableText`、`TargetColumnText`、`TargetCheckText`)、DDL を読み取れなければ `None` です。`secondary_index_plan(table, *, is_postgres=False, reserved_secondary=0, index_names=None)` はソースのインデックスごとに `IndexPlan` を返し、そこには `CREATE INDEX ASYNC` 文か、文がない理由の `IndexSkip` (`EXPRESSION_INDEX`、`FULLTEXT_OR_SPATIAL`、`MORE_THAN_8_COLUMNS`、`UNINDEXABLE_COLUMN`、`UNCARRIABLE_UNIQUE_PREDICATE`、`OVER_INDEX_LIMIT`) が入ります。`loss_severity(notes)` は、画面のキャプションと同じく損失の注記だけでテーブルを判定します。`collation_changes_behaviour(column, *, is_postgres)` は、2 つの照合順序の注記が共有する規則です。`split_conversion_notes` は `dsql_migrator.ui.schema_conversion` からここに移り、元のモジュールも引き続き再エクスポートします。
  - `dsql_migrator.core.ddl_text`: `primary_key_strategy_from_ddl(table, target_ddl)` は DDL が表す主キー戦略を返し (当てはまる戦略がなければ `None` で、編集した DDL が生成キーをどの戦略も作らない形 (`uuid` キーや `DEFAULT` のあるキーなど) で宣言している場合も同じです。`CONVERT_TO_UUID` は返しません)、`PRIMARY_KEY_STRATEGY_LABELS` は選択画面のタイルのタイトルです。どちらも `dsql_migrator.ui.schema_conversion_apply` からも import できます。
  - `dsql_migrator.ui.schema_conversion_apply`: `ObjectApplyResult.ddl_digest` は、オブジェクトを適用したときの DDL のダイジェストで (既定値 `""`、結果の等価比較とハッシュには含まれません)、`apply_unit_digest(ddls)` がこれを計算します。
  - `dsql_migrator.ui.evaluation`: `report_filename_stem` は省略可能なキーワード専用引数 `prefix` を取り (既定値は `compatibility_assessment` なので、Evaluation のファイル名は変わりません)、`report_identity_lines(result, *, exported_at)` は、エクスポートする 2 つのレポートがどちらも先頭に置く Source、Target、Assessed、Exported、Tool version の行を返します。
  - `dsql_migrator.ui.schema_conversion`: `effective_table_notes` は、保存されたスクリプトの主キー戦略に合わせて画面が注記を差し替えた後のテーブルの注記を返し、`build_schema_conversion_screen` は省略可能なキーワード専用引数 `data_migration_state` を取ります。
  - `dsql_migrator.core.assessor.PG_EXTENSION_UNSUPPORTED_RULE_ID` と `PG_DATABASE_COLLATION_RULE_ID`、そして変換レポートが共有する Evaluation の HTML レポートのスタイルシート `dsql_migrator.core.assessment_report.REPORT_BASE_CSS` (Evaluation のレポートは変わりません)。

### 変更

- **内部の変更で、動作は変わりません:** セカンダリインデックスの DDL とテーブルごとのインデックスの上限は 1 つのインデックス計画 (`secondary_index_plan`) から、2 つの照合順序の注記は `collation_changes_behaviour` から、Schema Conversion 画面の注記の差し替え、キャプションの判定、主キー戦略のタイルは上記の共有ヘルパーから得るようになりました。生成される DDL、注記、Evaluation のレポートは変わらず、テストのコーパスで v0.1.590 の出力と照合して固定しています。

### 修正

- **編集した DDL に書かれたとおりに読み取る列の DEFAULT が、その後ろの句まで取り込まなくなりました。** Data Migration の列の除外に関する注記がこのテキストを引用します (*DEFAULT … is dropped for the migration and restored at Cut over* と、omit-only のエントリの *Aurora DSQL fills its DEFAULT …*)。`id INT DEFAULT 0 PRIMARY KEY` はデフォルト `0 PRIMARY KEY` と読み取られ、`ARRAY[1, 2]` の中のカンマはデフォルトを `ARRAY[1` で切り、インラインの外部キーの `ON DELETE SET DEFAULT ON UPDATE CASCADE` の `SET DEFAULT` は列の DEFAULT (`ON UPDATE CASCADE`) と読み取られていました。表示だけの問題です: Apply、除外のオーバーレイ、Cut over はこのテキストを使っていません。ツールが生成する DDL にはこうした形がないため、影響を受けたのは DDL を編集したテーブルだけです。
- **Evaluation のレポートのダウンロード (`dsql_migrator.ui.evaluation`) の形式チェックが、3 つの形式すべてを示すようになりました: `(use 'json', 'text', or 'html')`。** 以前は、HTML のエクスポートが加わってからも長く `(use 'json' or 'text')` と示していました。この文言は評価レポートのレンダラーのもので、レンダラーがこのチェックより先に未知の形式を拒否するため、画面にも `assessment_download` にも以前の文言が表示されたことはありません。
- **AI DBA がテーブルやビューの変換後の DDL を参照するとき、復元した PostgreSQL のセッションには、Schema Conversion と同じように PostgreSQL の規則を使うようになりました。** PostgreSQL のソースを記録しているもののそのアドレスを記録していないスナップショット (v0.1.413 以前が保存したもの) から復元したセッションでは、ソースにもう一度接続するまで、この参照がソースを MySQL とみなしていたため、AI DBA は Apply が実行しない DDL をもとに回答していました: `text[]` の列は Apply が `JSONB` にするのに `TEXT[]` のまま、`int4range` の列は Apply が `TEXT` にするのに `INT4RANGE` のままで、ソースの DDL は MySQL のバッククォートの形でした。影響は AI DBA の回答だけです: 画面、Apply、Full Load はすでにセッションのエンジンを読んでいました。

### ドキュメント

- **マニュアルの第 2 章が変換レポートを説明するようになりました:** 新しい小節 [変換レポートをダウンロードする](docs/manual/ja/02-evaluation-and-schema-conversion.md#変換レポートをダウンロードする) が、レポートが記録するもの、ヘッダーの適用状態の意味、JSON の最上位のキー、ファイル名を説明し、*確認・編集・適用* がボタンを挙げ、§2.1 のエクスポートの項目がこの小節を指します。英語・韓国語・日本語のいずれも同様です。

### アップグレードの注意

- **アプリスタック (ECS Fargate): イメージのみの更新で十分です。`ContainerImageUri` を 0.1.591 のイメージに設定してください。** `deploy/cloudformation.yaml` は既定のイメージ以外は変わらず、IAM の変更もありません。実行中のジョブは先に終えるか止めてください: タスクの置き換えでジョブは終了します。
- **単一 EC2 ホスト: 何もする必要はありません。** `deploy/cloudformation-ec2.yaml` は変わりません。ホストは最初の起動時に取得したコードを使い続けるため、変換レポートがあるのはこのリリースで起動したホストだけです。
- **CDC インフラストラクチャ: 再デプロイは不要です。** sink プラグインは引き続き v57 で、CDC スタックのテンプレートは変わりません。
- **移行すべきものはなく、v0.1.590 に戻しても安全です。** このバージョンは v0.1.590 と同じ Full Load の記録、保存済みのセッション、バケットを読み書きし、同じ設定を受け付けます。新しく加えたものは保存しません。v0.1.590 の Schema Conversion には *Export report* のボタンがありません。

## v0.1.590

名前の変更と、S3 バケットの拒否メッセージを改めたリリースです。ディストリビューション名とコマンド名は `dsql-migration-toolkit` になり、アプリのタイトルは *Aurora DSQL Migration Toolkit* になりました。`mysql-dsql-migrator` コマンドは引き続き動作し、AWS リソースの名前は一切変わらないため、既存のスタック、保存済みのセッション、CDC パイプラインでは何もする必要はありません。管理バケットまたは状態用 S3 バケットの拒否は、それぞれのケースに合った対処を示すようになりました。ECS Fargate のアプリスタックはイメージのみの更新で適用でき、CDC インフラは再デプロイ不要です。

### 変更

- **ディストリビューション名とコマンド名が `dsql-migration-toolkit` になりました (以前は `mysql-dsql-migrator`)。アプリは `uv run dsql-migration-toolkit ui` で起動します。** `mysql-dsql-migrator` コマンドは同じプログラムの 2 つ目の名前として恒久的に残るため、スクリプト、シェルのエイリアス、単一 EC2 ホストの systemd ユニット (引き続き `mysql-dsql-migrator ui` を実行します) は変更不要です。どちらの名前で実行しても、`--version` と `--help` は `dsql-migration-toolkit` と表示するようになりました。コンテナイメージの ENTRYPOINT は `dsql-migration-toolkit` になりました。コマンド (`ui` など) だけを上書きする ECS タスクはこれまでどおり動作します。Python パッケージは `dsql_migrator` のままなので、名前の変更はこれを import するプログラムに影響しません。
- **アプリのヘッダーとブラウザのタブのタイトルが *Aurora DSQL Migration Toolkit* になりました** (以前は *Aurora DSQL Migration Tool* と *DSQL Migration Tool*)。README、マニュアル、デプロイガイド、`NOTICE`、`THIRD-PARTY-NOTICES.md` も同じ名前を使います。
- **変わらないもの: すべての AWS リソースの名前。** コンテナイメージのリポジトリ (`public.ecr.aws/z0q0i9j0/mysql-dsql-migrator`)、管理バケット (`mysql-dsql-migrator-plugins-<account>-<region>`、新しいバケットには `-an` が付きます)、CDC のソースシークレット (`mysql-dsql-migrator/cdc/<stack>/source`)、CDC のメトリクス名前空間 `MysqlDsqlMigrator/CDC`、アプリのロググループ (`/ecs/<stack>-mysql-dsql-migrator`)、デプロイガイドの例のスタック名、`DSQL_MIGRATOR_` の設定は名前が変わりません。
- **内部の変更で、動作は変わりません: オフセットシーダーのビルドを `deploy/cdc-stack/lambda/requirements.lock` が固定します。** このファイルは `connectors/plugins/offset-seeder-lambda.zip` が同梱する 10 個のディストリビューションの正確なバージョン (kafka-python 3.0.10 と aws-msk-iam-sasl-signer-python 1.0.2、および署名ライブラリの依存関係) で、テストはクローンのたびに、コミット済みの zip と `THIRD-PARTY-NOTICES.md` をこのファイルと照合します。zip は変わりません。
- **`dsql_migrator.core.s3_provision.state_bucket` は必須のキーワード専用引数 `setting` を取るようになりました:** バケットの名前を決める設定 (`DSQL_MIGRATOR_JOB_STATE_BUCKET` など) で、バケットが拒否されると、拒否メッセージはオペレーターにこの設定を変えるよう示します。これを渡さない呼び出しは `TypeError` を送出します。拒否メッセージの対処のために新しく加わったもの: `dsql_migrator.core.s3_ownership` に `Remedy` (拒否がオペレーターに示す対処) と `DELETE_OR_SUPPORT` (以前のバージョンが示した唯一の対処で、引き続き既定値) が加わり、`OwnedBucket`、`not_owned_message`、`already_exists_message` は省略可能なキーワード専用引数 `remedy` を取り、`OwnedBucket` には `remedy` プロパティが加わりました。`dsql_migrator.core.s3_provision` には、管理バケットの以前の名前が拒否されたときの対処を返す `managed_bucket_remedy(name, owner, region)` が加わりました (ほかの名前では `None`)。

### 修正

- **管理バケットまたは状態用バケットの拒否が、それぞれのケースで何をすべきかを示すようになりました。** v0.1.587 から v0.1.589 までは、拒否したバケットに「If the bucket is yours in another AWS account, empty and delete it there (S3 cannot rename a bucket), then retry; otherwise, contact AWS Support」という 1 つの対処だけを示していましたが、v0.1.589 の `-an` バケット以降、これが当てはまるのはツールにほかの名前がない場所だけです。現在は次のとおりです。
  - **me-south-1 と me-central-1 で**、管理バケットの名前のバケットをほかのアカウントが所有している場合: 拒否メッセージはまず、そのリージョンには S3 アカウントリージョナル名前空間がないため、ツールにはそこで使えるほかの名前がないことを示し、そのうえで上記の対処を示します。
  - **`DSQL_MIGRATOR_JOB_STATE_BUCKET` または `DSQL_MIGRATOR_SESSION_STATE_BUCKET` を独自のバケット名に設定し**、そのバケットをほかのアカウントが所有している場合: その設定を自分のアカウントが所有するバケットに向けるか、ツールが管理バケットとして読む `mysql-dsql-migrator-plugins-<account>-<region>` (ECS Fargate テンプレートが設定する値) に設定してから、アプリを再起動するよう示します。ツールがその名前を決めた、あるいは CDC がそのバケットから実行された可能性がある、とはもう言いません。
  - **使える管理バケットがない場合** (v0.1.589 より古いアプリスタックのテンプレート、SCP、またはアクセス許可の境界のために、この ID が `-an` バケットを作成できず、以前の名前はほかのアカウントのものか、それも作成できない場合): 対処は 1 つだけです。この ID に、`s3:x-amz-bucket-namespace` が `account-regional` であるリクエストに対する `-an` の名前への `s3:CreateBucket` と、そのバケットへの `s3:ListBucket` を許可するよう示し、このバージョンのアプリスタックのテンプレートがこれらを付与します。その中に含まれる以前の名前の拒否は、上記の対処も、ほかのアカウントが取得できる名前である以前の名前のバケットを自分で作成する、という対処も、もう付け加えません。
  - **既存のデプロイが使い続けてきた以前の名前のバケットが、アプリの実行中に拒否された場合** (所有者がバケットを削除し、ほかのアカウントがその名前を作成した場合): 再試行するよう示し (ジョブとセッションの状態は次の保存時に再試行します)、ツールは `-an` バケットに移ります。拒否されたバケットの中身はそこにコピーされません。この ID が `-an` の名前を使えない場合 (イメージのみを更新したアプリスタックは、以前の名前だけを許可する古いテンプレートのままです) は、再試行だけでは両方の名前が拒否されるため、拒否メッセージは S3 の応答とともにそのことを示し、先にその名前を許可するよう示します。

### ドキュメント

- **README、マニュアル、デプロイガイドは、アプリを `uv run dsql-migration-toolkit ui` で起動します。** README とマニュアルの [§1.2](docs/manual/ja/01-setup.md#12-ツールをローカルで実行する) は、以前のコマンドも引き続き動作することを示します。英語、韓国語、日本語のすべてで同じです。AWS リソース (管理バケット、CDC シークレット、ロググループ、イメージのリポジトリ、スタック名) を指す文は、その実際の名前のままです。

### アップグレードの注意

- **アプリスタック (ECS Fargate): イメージのみの更新で十分です。`ContainerImageUri` を 0.1.590 のイメージに設定してください。** `deploy/cloudformation.yaml` は既定のイメージ以外は変わらず、IAM の変更もなく、イメージは同じリポジトリにあります。実行中のジョブは先に終えるか止めてください: タスクの置き換えでジョブは終了します。
- **単一 EC2 ホスト: 何もする必要はありません。** `deploy/cloudformation-ec2.yaml` はコメントだけが変わり、ホストのユーザーデータは変わりません。このリリースで起動したホストや、スタックの更新で置き換えられたホスト (リポジトリをもう一度クローンします) は `dsql-migration-toolkit` をインストールし、その systemd ユニットは、このリリースが残す `mysql-dsql-migrator ui` を引き続き実行します。ホストは最初の起動時に取得したコードを使い続けます。実際のホストではテストしていません。
- **CDC インフラストラクチャ: 再デプロイは不要です。** sink プラグインは引き続き v57 で、CDC スタックのテンプレートは変わりません。
- **ローカル実行 (リポジトリの `.venv`): `uv run` だけでなく、`uv sync` を一度実行してください。** `uv sync` は、インストール済みの `mysql-dsql-migrator` ディストリビューションを `dsql-migration-toolkit` に置き換えます。一方 `uv run` は `dsql-migration-toolkit` を以前のディストリビューションの隣にインストールするため、次の `uv sync` が以前のディストリビューションを削除するときに `mysql-dsql-migrator` コマンドも削除します。`uv sync --reinstall-package dsql-migration-toolkit` を実行すると、このコマンドは戻ります。**独自の仮想環境** (`uv sync` はこれに手を付けません): プロジェクトをその仮想環境にインストールし直してください。`pip uninstall mysql-dsql-migrator` のあとに `pip install -e .` を実行するか、`uv sync --active` を実行します (`uv.lock` にないパッケージも削除します)。それまでは、このリリースより前にインストールした仮想環境には `mysql-dsql-migrator` コマンドしかなく、インストールした時点のバージョンを表示します。名前の変更は、`dsql_migrator` を import するプログラムに影響しません。
- **移行すべきものはなく、v0.1.589 に戻しても安全です。** このバージョンは v0.1.589 と同じ Full Load の記録、保存済みのセッション、バケットを読み書きし、同じ設定を受け付けます。v0.1.589 は、以前のタイトルと拒否メッセージを再び表示します。

## v0.1.589

管理 S3 バケットの強化を伴う、CDC の機能リリースです。このバージョンがデプロイした CDC インフラ (sink プラグイン v57) は、テーブル名に `.` を含むテーブルをストリーミングし、その sink は Debezium のトゥームストーンを適用しなくなりました。Evaluation は、Kafka のトピック名のために CDC がストリーミングできないテーブルを示すようになりました。まだ管理バケットのないアカウントとリージョンでは、ツールは管理バケットを、あなたのアカウントの S3 アカウントリージョナル名前空間に、ほかのどのアカウントも作成できない `mysql-dsql-migrator-plugins-<account>-<region>-an` として作成するようになりました (me-south-1 と me-central-1 は以前の名前のままです)。以前の名前のバケットがすでにあるアカウントとリージョンは、引き続きそのバケットを使います。ECS Fargate のアプリスタックを、このリリースのテンプレート (その IAM ロールが新しい名前を許可します) と 0.1.589 のイメージで更新してください。CDC インフラに Delete CDC infrastructure と新しいデプロイが必要なのは、そのようなテーブルをストリーミングする場合か、新しい sink とオフセットシーダーを使う場合だけです。残りは、CDC モニター、Start CDC、Validation の修正、2 つの見た目の変更、ドキュメント、そして内部リファクタリングです。

### セキュリティ

- **新しい管理バケットは `mysql-dsql-migrator-plugins-<account>-<region>-an` になり、あなたのアカウントだけがその名前のバケットを作成できる、あなたのアカウントの S3 アカウントリージョナル名前空間に置かれます。** v0.1.587 と v0.1.588 は、別の AWS アカウントが所有する以前の名前 `mysql-dsql-migrator-plugins-<account>-<region>` のバケットを拒否しますが、あなたのアカウント ID を知っている人なら誰でもその名前を先に作成して、ツールが使えるバケットをなくすことができます (v0.1.587 の既知の問題)。ツールは、`-an` バケットがあればそれを使うようになりました。なければ、以前の名前のバケットが存在し、あなたのアカウントが所有している間は、そのバケットとその中の状態を引き続き使う (何もコピーも移動もしません) ため、既存のデプロイは自分のバケットを使い続けます。それもなければ `-an` バケットを作成し、これは別のアカウントが以前の名前を持っている場合も同じです。この ID が `-an` バケットを作成できず (このバージョンより古いアプリスタックのテンプレート、またはそれを禁止する SCP やアクセス許可の境界)、以前の名前のバケットも存在しない場合にだけ、以前のバージョンと同じく以前の名前でバケットを作成し、アクティビティログに警告を記録します。アカウントリージョナル名前空間のない me-south-1 と me-central-1 は、以前の名前のままです。Deploy CDC infrastructure、Start CDC、Retry CDC、そして ECS Fargate では、ジョブとセッションの状態と、列の除外が削除する DEFAULT の記録も、すべて同じバケットを使い、アクティビティログの *S3 bucket in use* エントリがそのバケットとその理由を示します。アプリが動作するアカウントとリージョンの以前の名前に設定した `DSQL_MIGRATOR_JOB_STATE_BUCKET` または `DSQL_MIGRATOR_SESSION_STATE_BUCKET` は (ECS Fargate のテンプレートはそう設定します)、管理バケットを意味します。それ以外の値は指定どおりに使われます。バケットへのリクエストは、作成を除いてすべて、引き続きあなたのアカウントをバケットの想定所有者として指定します。ツールのバケットのコードのプローブ (デプロイのないリージョンで、us-east-1 も含めて、アカウントリージョナル名前空間に `-an` バケットを作成し、別のアカウントを想定所有者として指定したリクエストは拒否されました) と、名前空間の条件の IAM ポリシーシミュレーションで、ライブでテストしました。ECS Fargate 上で v0.1.588 のテンプレートのまま (イメージだけを更新した場合と同じく) 実行した MySQL と PostgreSQL の CDC は、既存の以前の名前のバケットを使い続けました。このリリースのテンプレートとイメージに更新したあとも、ECS Fargate のアプリは既存の以前の名前のバケットを使い続け (*S3 bucket in use* のエントリにそう記録されます)、`-an` バケットは作成しませんでした。
- **アプリのテンプレートの IAM ロールは、管理バケットの両方の名前を許可するようになり、`-an` の名前を作成できるのは、あなたのアカウントの S3 アカウントリージョナル名前空間の中だけです。** `deploy/cloudformation.yaml` (タスクロール、CDC デプロイロール) と `deploy/cloudformation-ec2.yaml` (ホストロール、CDC デプロイロール) では、`s3:CreateBucket` 以外のバケットに対するすべての許可が `-an` の名前と以前の名前を示し、どちらにも引き続き `s3:ResourceAccount` = あなたのアカウント ID の条件が付きます (v0.1.588)。`-an` の名前に対する `s3:CreateBucket` には `s3:x-amz-bucket-namespace` = `account-regional` が必要です。以前の名前に対する `s3:CreateBucket` は、古いバージョンのアプリ、me-south-1 と me-central-1、そしてどちらのバケットもまだない場所で `-an` の名前を作成できない ID のために、その条件なしで残ります。ECS Fargate のテンプレートのジョブとセッションの状態の設定は以前の名前のままで、このバージョンはそれを管理バケットとして読み、古いイメージは以前どおりに使います。CDC スタックのテンプレート (`deploy/cdc-stack/cdc-stack.yaml`) はコメントだけの変更です。

### 追加

- **このバージョンがデプロイした CDC インフラ (sink プラグイン v57) では、MySQL の `shop`.`orders.v2` や PostgreSQL の `app."orders.v2"` のように、テーブル名に `.` を含むテーブルを CDC がストリーミングするようになりました。** Start CDC はそのようなテーブルのキャプチャのエントリを、各 `.` をエスケープして書くため、`shop.orders_v2` や `shop.ordersXv2` のような、選択していない似た名前のテーブルはキャプチャされません (MySQL では、名前に `.` を含むデータベースのテーブルは引き続きキャプチャされることがあります: 既知の問題を参照)。sink は、ほかのすべてのステップと同じく修飾された名前を最初の `.` で区切って読み、データベース (MySQL) またはスキーマ (PostgreSQL) の名前に `.` を含む変更や、ソースのテーブルを示さない変更は、分割した名前から読んだテーブルに書き込む代わりにデッドレターにします。そのようなテーブルのデッドレター、Stream lag、適用された操作、値変換の失敗は、そのテーブル自身の名前で表示されます。以前のバージョンがデプロイした CDC インフラでは、インフラを削除して再デプロイするまで (アップグレードの注意を参照)、Start CDC と Retry CDC は何かを変更する前にそのようなテーブルを拒否し (*Table names CDC cannot stream*。そのインフラの sink プラグインを示します)、Full load + CDC では Full Load ステップがロードの前に警告します。どの CDC インフラでも引き続き拒否されるのは、`shop.orders.v2` と `shop.orders_v2` のように名前が `.` と `_` の違いだけの 2 つのテーブル (どちらか一方をキャプチャしてください)、Kafka がトピック名に許さない文字、そして、どのステップもサポートしない、名前に `.` を含むデータベースまたはスキーマのテーブル (Evaluation はそれを Unsupported、`DOTTED_SCHEMA_NAME` として報告します) と、修飾された名前がそのいずれかのテーブルと同じになる別の場所のテーブル (データベース `shop` のテーブル `orders.v2` とデータベース `shop.orders` のテーブル `v2` はどちらも `shop.orders.v2` です) です。最後の 2 つは、Data Migration が Evaluation のレポートから取得します。レポートがない場合は sink が最後の防御となり、そのような変更をデッドレターにします。ECS Fargate 上の MySQL と PostgreSQL のソースで、ライブでテストしました (insert、update、主キーの変更、delete と再 insert。選択していない似た名前のテーブルはキャプチャされず、CHECKSUM の Validation は一致しました)。
- **Evaluation は、Kafka のトピック名のために CDC がストリーミングできない各テーブルに `CDC_TOPIC_NAME` (Recommended、助言のみ) を報告するようになりました:** その名前に ASCII の英字、数字、`.`、`_`、`-` 以外の文字を含むか、別のテーブルの名前と `.` と `_` の違いだけである場合です (CDC はその 2 つのどちらか一方だけをストリーミングできます)。以前は Evaluation は何も示さず、そのようなテーブルを示したのは Data Migration ステップだけでした: Full Load ステップの警告と、Deploy CDC infrastructure、Start CDC、Retry CDC での拒否です。この検出結果は工数を加えず、テーブルの分類も変えません。Full load only の移行には影響しません。Evaluation はこのバージョンがデプロイした CDC インフラと同じように名前を判定するため、テーブル名の中の `.` には検出結果が付きませんが、以前のバージョンがデプロイした CDC インフラはそのようなテーブルを拒否します。名前に `.` を含むデータベースまたはスキーマのテーブルには `DOTTED_SCHEMA_NAME` の検出結果だけが付き、ほかのどのテーブルとも、`.` と `_` の違いだけの対としては数えられません。MySQL と PostgreSQL のソースが対象です。

### 変更

- **このバージョンがデプロイした CDC インフラでは、sink は削除の後に続く Debezium のトゥームストーンを適用しなくなりました: その前の削除イベント (op=d) が削除そのものです。** 各ソースの削除は、Aurora DSQL で `DELETE` を 1 回実行するようになりました。リキーされていないテーブルでは、以前は何も変えない 2 回目の `DELETE` を実行していました。`DeletesApplied` の数え方は同じで、`d (tombstone)` と示すデッドレターはなくなります。トゥームストーンは、sink がテーブルを Kafka のトピック名から取得する唯一のレコードで、テーブル名の中の `.` はそれを曖昧にします。失われるものはありません: どちらのソースコネクタもすべての削除イベントを出力し、データのトピックはコンパクションされません。MySQL と PostgreSQL のソースでライブでテストしました (`DeletesApplied` はソースの削除数と一致しました)。以前のバージョンがデプロイした CDC インフラは、削除して再デプロイするまで以前の sink のままです。
- **Schema Conversion の REPLACE の確認は、削除するものを、*This cannot be undone* という見出しの警告の通知で示すようになりました。** 以前は装飾のない赤い文字でした。タイトル、文言、赤い確認ボタンは変わりません。サイドバーの現在の項目のハイライトはアプリ標準の薄い青になり、CDC ステップのカタログドリフトの通知とスキーマドリフトのバナーは標準の通知の余白になりました。変わるのは見た目だけです。
- **動作を変えない内部リファクタリング:** 大きなモジュールの分割 (変換器、アセッサー、AI DBA のプロンプト、CDC のデプロイヤー、PostgreSQL のスロットのコード、スキーマアプライヤー、Schema Conversion の適用のコード、Data Migration の画面など)、重複したルールの統合、そして CDC の sink のリトライのコードの集約 (引き続き sink プラグイン v57)。移動した名前は以前のモジュールから引き続きインポートできますが、列の除外のオーバーレイと Cut over の DEFAULT の復元は例外で、これらは `dsql_migrator.core.schema_applier` から `dsql_migrator.core.exclusion_overlay` に移り、そこからだけインポートできます: `apply_exclusion_overlay`、`build_overlay_statements`、`ddl_column_facts`、`OverlayStatement`、`OverlayOutcome`、`OverlayRefusedError` と `OverlayVerifyError` (引き続き `SchemaApplyError` のサブクラス)、`restore_column_default`、`restore_default_statement`、`RestoreOutcome`、`is_single_sql_expression` です。
- **管理バケットのため、`dsql_migrator.core.s3_provision.plugin_bucket_name` は削除されました:** `earlier_plugin_bucket_name(account_id, region)` はそれが返していた名前を、`regional_plugin_bucket_name(account_id, region)` は `-an` の名前を、`managed_bucket_name(s3_client, account_id, region)` はツールが使うバケット (なければ作成します) を返します。`ensure_plugin_bucket` と `ensure_and_upload_plugins` のシグネチャは変わらず、そのバケットを使うようになったため、`-an` のバケットを返すことがあります。
- **省略可能なキーワード専用引数が加わりました:** `dsql_migrator.core.cdc.topic_name_refusal` と `topic_name_refused_tables` は `sink_plugin` と `dotted_schema_tables` を取り (既定の `None` は最も古い sink プラグインとして判定するため、テーブル名の中の `.` は新しい文言で引き続き拒否されます)、`dsql_migrator.core.cdc_value_conversion.parse_value_conversion_failure` と `MskConnectController.value_conversion_failures` は `tables` を取ります。

### 修正

- **Deploy CDC infrastructure の後に管理バケットが削除されていても、Start CDC と Retry CDC は止まらなくなりました:** cdc-stack テンプレートをステージングする前に、Deploy CDC infrastructure と同じくアプリ自身の ID で管理バケットを選び、なければ作成します (me-south-1 と me-central-1 以外では、削除されたバケットが以前の名前だった場合も `-an` バケットです)。以前のバージョンは止まって、CDC インフラを削除して再デプロイするよう示していましたが、そうするとストリームが到達した位置が失われます。
- **CDC モニターは、まだ sink のメトリクスを公開していないテーブルに、別のデータベースまたはスキーマにある同じ名前のテーブルの Stream lag と適用された操作を表示しなくなりました** (`orders` という名前で公開されているテーブルが `b.orders` だけのとき、`a.orders` に `b.orders` のものを表示していました)。そのようなテーブルは、自身のメトリクスが届くまで行数の値を表示します。
- **Validation の孤立チェック (Full Load や Cut over が外部キーを追加する前にも実行されます) と、単一列のキーでのターゲットの正確な行数のカウントは、Aurora DSQL が読み取りのカーソルと異なる方法でキーを比較するときに、同じページを延々と読み続けなくなりました:** ほかのページ単位の読み取りがすでにそうしていたように、エラー (*A keyset page of the target did not move past the key it was read after*) で止まるため、そのテーブルは比較されず、その外部キーは追加されません。
- **このバージョンがデプロイした CDC インフラでは、Kafka がトピックを拒否したためにロールバックされた Start CDC は、そのトピックと対処方法をアクティビティログに示すようになりました** (*Kafka refused to create the CDC topic …*。CDC インフラを削除して再デプロイしてください)。Kafka は、許さない名前と、以前の Start CDC がクラスターに残したトピックと `.` と `_` の違いだけの名前を拒否します。以前は、スタックのイベントが CloudWatch のログストリームを見るよう示すだけでした。これは Lambda の経路 (ECS Fargate またはローカルで実行する MySQL) の話で、External の経路 (PostgreSQL ソース、または単一 EC2 ホストの MySQL) はすでにトピックを示していました。

### 既知の問題

- **S3 アカウントリージョナル名前空間のない me-south-1 と me-central-1 では、v0.1.587 の既知の問題が残ります:** 別のアカウントが以前の名前のバケットを持っている間、ツールはそこで使えるバケットがありません。そのバケットが自分の別のアカウントにあるものなら、そのアカウントで空にしてから削除してください。そうでなければ、AWS サポートに問い合わせてください。ほかのリージョンでも、別のアカウントが以前の名前を持っている間に、SCP やアクセス許可の境界が `-an` バケットの作成を禁止している場合は同じです。エラーは両方のバケットと、許可すべき権限を示します。
- **MySQL では、このバージョンがデプロイした CDC インフラで、テーブル名に `.` を含むテーブルは、名前に `.` を含むデータベースのテーブルと同じテーブル ID を持ち (`shop` のテーブル `orders.v2` と `shop.orders` のテーブル `v2`)、両方が存在するとソースコネクタは両方をキャプチャします。** Evaluation がそのデータベースを見つけた場合、Deploy CDC infrastructure、Start CDC、Retry CDC はそのキャプチャを拒否します。Evaluation がそれを読まなかった場合 (Connect 画面でデータベースを設定すると、そのデータベースだけを読みます)、sink はもう一方のテーブルの変更をデッドレターにし、それらはキャプチャしたテーブルのデッドレターとして表示されます。それらがテーブルに書き込まれることはありません。

### ドキュメント

- **マニュアルが、テーブル名に `.` を含むテーブルのストリーミングを説明するようになりました:** [§6.2](docs/manual/ja/06-limitations.md#62-移行プロセスの制限) は、どの CDC インフラがそれをストリーミングするか、何が引き続き拒否されるか、そして Lambda の経路でロールバックされた Start が拒否されたトピックを示すことを説明し、[§2.4](docs/manual/ja/02-evaluation-and-schema-conversion.md#24-検出結果リファレンス) は `CDC_TOPIC_NAME` を一覧し、第 13 章の CDC がストリーミングできない名前の行も同じ範囲に合わせ、第 4 章の sink の表はトゥームストーンを挙げなくなりました。英語・韓国語・日本語のいずれも同様です。sink コネクタの README は、トゥームストーンを適用するとは書かなくなりました。
- **デプロイガイドの [セキュリティに関する注記](deploy/DEPLOYMENT.ja.md#セキュリティに関する注記) が `-an` バケットを示すようになりました:** *管理バケットの所有権* は、デプロイがどのバケットを使うかを示し、v0.1.587 の既知の問題の文言を削除しました。*このアカウントで以前のバージョンを実行した場合は?* は以前の名前だけに当てはまります。両方の teardown (ECS Fargate と単一 EC2 ホスト) は名前ごとに所有者を確認した削除を 1 回ずつ実行し、ロールバックの注記は、古いイメージには `-an` バケットが見えないことを示します。マニュアルの [Q31](docs/manual/ja/11-customer-faq.md) と README の状態バケットの設定は、両方の名前を示します。英語・韓国語・日本語のいずれも同様です。cdc-stack の README の手動デプロイは、アプリが使うバケットにテンプレートをステージングします。
- **README、マニュアル、scripts の README、コネクタの README のすべてのシェルのコードブロックが、対話型の zsh (macOS の既定のシェル) に貼り付けても、bash に貼り付けた場合と同じように動作するようになりました。** v0.1.587 がデプロイガイドで行ったのと同じです。対話型の zsh では、行末の `#` コメントが引数としてコマンドに渡っていました: `deploy/build_in_codebuild.sh` は `#` をイメージタグとして受け取り、マニュアルのセットアップのブロックは、コメント行の中のバッククォートで囲んだ `aws cloudformation deploy` をコマンドとして実行していました。

### アップグレードの注意

- **アプリスタック (ECS Fargate): このリリースの `deploy/cloudformation.yaml` でスタックを更新し、`ContainerImageUri` を 0.1.589 のイメージに設定してください** (公開イメージ、このテンプレートの新しいデフォルト、または独自ビルド)。`aws cloudformation deploy` は渡さなかったパラメータをすべて維持するため、設定するまでスタックは以前のイメージのままです。v0.1.588 のテンプレートからの更新で変わるのは、タスクロール、CDC デプロイロール、タスク定義だけです。実行中のジョブは先に完了させるか停止してください: タスクが置き換わるとジョブは終了します。以前のバージョンが開始したデプロイは以前の名前のバケットを持ち、保存済みのセッションと Full Load の記録とともに、そのバケットを使い続けます。別のアカウントが以前の名前を持っているために v0.1.587 や v0.1.588 でバケットのなかったデプロイは、`-an` バケットを得ます。イメージだけを更新すると、以前の名前だけを許可する以前の IAM ポリシーが残ります: その場合アプリは、既存の以前の名前のバケットは使い続けますが、ないバケットは以前の名前で作成し (アクティビティログに警告が記録されます)、別のアカウントがその名前を持っている間はバケットがありません。
- **単一 EC2 ホスト: このリリースの `deploy/cloudformation-ec2.yaml` へのスタック更新で変わるのは IAM だけで、ホストロールと CDC デプロイロールに `-an` の名前を許可します。** ホストは再起動されません。ただし、より新しい Amazon Linux 2023 イメージによって更新がホストを置き換える場合は別です (その結果は v0.1.587 の注意にあります)。実際のホストではテストしていません。ホストは最初の起動時に取得したコードを使い続けるため、このリリースが動くのは、ガイドの [単一 EC2 ホストの注記](deploy/DEPLOYMENT.ja.md#3-デプロイ) にあるとおり、このリリースで起動したホストだけです。そのようなホストは、このアカウントとリージョンに以前の名前のバケットがすでにあれば、それを使います。
- **CDC インフラ: テーブル名に `.` を含むテーブルをストリーミングしたい場合を除き、再デプロイは不要です。** 以前のバージョンがデプロイした CDC インフラは、その sink プラグインとオフセットシーダーのままで (Start CDC が新しいものを登録することはありません)、Start CDC と Retry CDC は、ほかのすべてのテーブルについて v0.1.588 と同じパラメータを送るため、実行中のパイプラインは変わりません。そのようなテーブルをストリーミングし、トゥームストーンのスキップと、シーダーによるトピック名の表示を得るには、**Delete CDC infrastructure** を実行し、このバージョンでもう一度デプロイしてください。これによりストリームの位置は失われます: MySQL では、その後 Automatic の Start CDC は Full Load の開始位置 (その binlog がまだ存在している必要があります) または Manual で指定した開始位置から再び開始し、CDC only ではソースの現在位置から開始するため、Aurora DSQL が最後に適用した変更より後の変更は複製されません。PostgreSQL では、teardown がレプリケーションスロットとパブリケーションを削除し、次の Start CDC がそれらを再び作成します。その Start に何が必要かは Delete の確認が示します (マニュアルの第 13 章、*削除後に再び CDC を開始する* と *CDC only のスタックを削除する代償*)。Debezium のプラグインは変わりません。
- **移行作業はありません。ECS Fargate で v0.1.588 に戻すには、`ContainerImageUri` だけを変更し、このリリースのテンプレートはそのまま使ってください。このテンプレートは v0.1.588 が必要とするものを許可します。** 古いイメージは以前のバケット名しか知りません: 管理バケットが `-an` のデプロイ (アクティビティログの *S3 bucket in use* エントリが示します) では、以前の名前のバケットを作成して使うため、再接続するすべてのブラウザが新しく開始し、中断された Full Load は再開できず、古いイメージが保存したものは、再びロールフォワードした後には見えません。単一 EC2 ホストやローカルでの実行では、古いバージョンの Start CDC は以前のバケットが存在しないために止まり、CDC インフラを削除するよう案内します: そうしないでください。ストリームの位置が失われます。代わりにこのバージョンを実行してください。テーブル名に `.` を含むテーブルをストリーミングしている間は戻さないでください: v0.1.588 はそのテーブルの Start CDC と Retry CDC を拒否し、そのデッドレターを別の名前で表示します (Stop CDC は引き続き動作します)。v0.1.586 以前には戻さないでください (理由は v0.1.587 の注意にあります)。

## v0.1.588

セキュリティ強化リリースで、v0.1.587 のバケット所有者チェックを多層的に補強します: デプロイテンプレートの IAM ロールは、別の AWS アカウントが所有する、管理バケットの名前のバケットを拒否するようになりました。変わるのは IAM ポリシーとイメージのバージョンだけで、適用するにはアプリスタックをテンプレートごと更新します(イメージだけの更新では以前のポリシーが残ります)。

### セキュリティ

- **管理バケット `mysql-dsql-migrator-plugins-<account>-<region>` に対するすべての IAM 権限に `s3:ResourceAccount` = 自分のアカウント ID の条件が付き、リクエストが何を指定していても、別のアカウントが所有するその名前のバケットに対しては S3 がロールを拒否します。** v0.1.587 から、アプリが送るすべてのリクエストは自分のアカウントをバケットの想定所有者として指定しています。この条件はそうしないリクエストも拒否し、AWS サービスがこれらのロールの認証情報で行う読み取り(cdc-stack テンプレート、コネクタのプラグイン、オフセットシーダーのコード)もその対象です。適用先は、アプリスタックのタスクロールと CDC デプロイロール(`deploy/cloudformation.yaml`)、単一 EC2 ホストのホストロールと CDC デプロイロール、および `SourceMode=s3` でホストロールがソースの tarball を読む権限(`deploy/cloudformation-ec2.yaml`)、CDC スタックのコネクタロール(`deploy/cdc-stack/cdc-stack.yaml`)です。`s3:CreateBucket` は条件のない独立したステートメントに移りました: 別のアカウントが所有する名前でバケットを作成することは、ポリシーに関係なく失敗します。

### ドキュメント

- **デプロイガイドの[セキュリティに関する注記](deploy/DEPLOYMENT.ja.md#セキュリティに関する注記)のうち *管理バケットの所有権* に IAM 条件が加わりました**(英語、韓国語、日本語)。

### アップグレードの注意

- **アプリスタック(ECS Fargate): このリリースの `deploy/cloudformation.yaml` でスタックを更新し、`ContainerImageUri` を 0.1.588 のイメージに設定してください**(公開イメージ、このテンプレートの新しいデフォルト、または独自ビルド)。`aws cloudformation deploy` は渡さなかったパラメータをすべて維持するため、設定するまでスタックは以前のイメージのままです。v0.1.587 のテンプレートからの更新で変わるのは、タスクロール、CDC デプロイロール、タスク定義だけです。実行中のジョブは先に完了させるか停止してください: タスクが置き換わるとジョブは終了します。イメージだけを更新すると以前の IAM ポリシーが残り、その場合も v0.1.587 でアプリに入った所有者チェックは引き続き適用されます。
- **単一 EC2 ホスト: このリリースの `deploy/cloudformation-ec2.yaml` でスタックを更新すると、ホストロールと CDC デプロイロールに条件が付き、**ホストは再起動されません。ただし、より新しい Amazon Linux 2023 イメージがあると、更新がホストを置き換えることがあります(その結果は v0.1.587 の注意にあります)。実際のホストではテストしていません。ホストは最初の起動時に取得したコードを使い続けるため、CDC スタックのコネクタロールに条件が付くのは、このリリースで起動したホストからだけです。
- **CDC インフラ: 再デプロイは不要です。** 0.1.588 のアプリで次に Start CDC を実行すると、アプリに同梱されたテンプレートで CDC スタックが更新され、コネクタロールに条件が付きます。それまではコネクタロールは以前の権限のままで、アプリは引き続き、別のアカウントが所有するバケットには何もアップロードしません。シンクプラグインは引き続き v56 です。
- **移行作業はありません。v0.1.587 に戻すとアプリの所有者チェックは維持されますが、そのテンプレートには IAM 条件がありません。** v0.1.586 以前には戻さないでください(理由は v0.1.587 の注意にあります)。

## v0.1.587

セキュリティリリースです。アプリは、自身が管理する S3 バケット `mysql-dsql-migrator-plugins-<account>-<region>` を、あなたのアカウントが所有している場合にだけ使うようになりました。以前のバージョンは、別の AWS アカウントが所有するその名前のバケットを使うことがありました。また、デプロイガイドのテンプレートバケットには、ランダムなサフィックスと所有者の確認が加わりました。アップグレードの注意にある確認を行ってから、すべてのデプロイとローカルのチェックアウトを更新してください: ECS Fargate のアプリスタックはイメージのみの更新で修正され、単一の EC2 ホストに修正が届くのは、このリリースで起動した場合だけです。残りは、`.env` の引用符の扱いの修正、`DB_PORT` による起動時の停止の修正、AI Assist の文言の修正、そして内部リファクタリングです。

### セキュリティ

- **アプリは、管理バケットと同じ名前のバケットを、別の AWS アカウントが所有している場合には使わなくなりました。** この名前はアカウント ID とリージョンから決まるため、あなたのアカウント ID を知っている人なら誰でも、あなたのアカウントにその名前のバケットがない間 (ツールが最初に作成する前、またはあなたが削除した後) に、その人自身のアカウントにその名前のバケットを作成し、バケットポリシーであなたの IAM アイデンティティにアクセスを許可できました。以前のバージョンはそのバケットを、CDC のコネクタプラグイン、オフセットシーダー Lambda、cdc-stack テンプレートに使い、ECS Fargate では、ジョブとセッションの状態と、列の除外が削除する DEFAULT の記録にも使っていました (ECS Fargate のアプリスタックはどれもこのバケットを使っていました。ローカルでの実行や単一の EC2 ホストは、状態バケットの設定がこのバケットを指定していない限り、CDC のデプロイと開始にだけ使っていました)。バケットの所有者はこれらを読むことができ (保存された状態にパスワードは含まれません)、使われる前に書き換えることもできました: コネクタは、ソースのシークレットを読み、Aurora DSQL クラスターに `admin` として接続できるロールで動作します。テンプレートはデプロイする側の権限 (IAM ロールと Lambda 関数を作成できるアプリスタックの CDC デプロイロール、またはローカルで実行した場合はあなた自身の権限) でデプロイされるため、書き換えられたテンプレートは、あなたのアカウントへのさらなるアクセス権を持つロールや関数を作成できました。そして、復元された状態が、Full Load が適用する DDL と Cut over が復元する DEFAULT の元になります。
- **アプリがバケットに送るリクエストは、バケットの作成を除いてすべて、あなたのアカウントをバケットの想定所有者として指定するようになりました。別のアカウントが所有するバケットに対しては、S3 がそのリクエストを拒否します。** その場合、Deploy CDC infrastructure は何かをアップロードしたりスタックを作成したりする前に止まり、Start CDC は何かを変更する前に止まって、それぞれバケット名と対処方法を示すエラーを表示します。ジョブとセッションの状態ストアは、そのバケットに何も保存せず、そこから何も復元しません。そのことは、すべての画面の上に表示されるエラー通知とアクティビティログが示します。また ECS Fargate では、除外した列を持つテーブルを含む Full Load は開始されません。`DSQL_MIGRATOR_JOB_STATE_BUCKET` または `DSQL_MIGRATOR_SESSION_STATE_BUCKET` で指定したバケットも、あなたのバケットが削除された後、アプリの実行中に別のアカウントが作成したバケットも同様です。
- **デプロイガイドのテンプレートバケットの名前にランダムなサフィックスが付き、そのバケットからのデプロイはすべて、同じコマンドの中で所有者を確認した後にだけ実行されるようになりました** (`aws s3api head-bucket --expected-bucket-owner … && …`)。英語・韓国語・日本語のいずれも同様です。ガイドはこれまでこのバケットを `mysql-dsql-migrator-templates-<account>-<region>` と名付け、`aws s3 mb` が失敗してもそれを隠していたため、あなたにアクセスを許可するバケットポリシーがあれば、別のアカウントがその名前のバケットに置いたテンプレートが、あなたの認証情報と、ガイドのデプロイが付与する IAM の機能 (capabilities) でデプロイされることがありました。ガイドにあるプラグインバケットの teardown も、同じように所有者を確認します。
- **`SourceMode=s3` の単一の EC2 ホストでは、起動スクリプトがソースの tarball を、あなたのアカウントが所有するバケットからだけダウンロードするようになりました** (所有者を確認できない `aws s3 cp` ではなく、`aws s3api get-object --expected-bucket-owner` を使います)。ホストロールには、そのオブジェクト 1 つに対する `s3:GetObject` が付与されるようになり (ガイドの例ではこの許可が必要です)、`SourceS3Uri` は `s3://bucket/key` 形式の URI である必要があります。

### 修正

- **ローカルの `.env` にある引用符で囲んだ値は、引用符を除いて読まれるようになりました:** 引用符で囲んだ `DB_PASSWORD` は引用符を含んだまま試されて拒否され、引用符で囲んだ `DB_PORT` は無視されていました。値の前後を囲む、同じ種類の一重引用符または二重引用符の 1 組が取り除かれ (実際に同じ引用符で始まり、同じ引用符で終わる値には、もう 1 組の引用符が必要です)、`KEY=""` は未設定とみなされます。環境変数は以前どおりに読まれます。
- **`.env` または環境変数の `DB_PORT` が `²` のような値でも、アプリは起動時に停止しなくなりました:** ポートとみなすのは ASCII の数字だけになったため、v0.1.586 が 3307 と読んでいた `３３０７` のような全角数字は、今は無視されます。
- **Connect 画面の AI Assist の説明は、GO/HOLD の判定付きのカットオーバーの repoint レシピを約束しなくなりました。** これは、v0.1.479 で削除された *Ask AI DBA about cut over* のチャットが提供していたものです。変わったのは文言だけです。

### 変更

- **動作を変えない内部リファクタリング:** 不要なコードの削除 (一度も呼ばれなかった AI レポートのコードと、削除された *Ask AI DBA about cut over* のチャットのプロンプトを含む)。`dsql_migrator.core` をインポートするプログラムでは、次のものが使えなくなりました: `AiAssessment*` クラス、`AssessmentStrategist` の `generate`・`try_generate`・`*_object_guidance` メソッド、`build_assessment_prompt`、`build_object_guidance_prompt`、`build_cutover_chat_system`、`load_ai_assist_config`、`MAX_SUGGESTION_CHARS`、`ENV_BEDROCK_*` 定数、そして `render_html_report` の `ai_report` 引数です (`BEDROCK_MODEL_ID` と `BEDROCK_REGION` の設定は引き続き機能します)。
- **バケットの所有者の確認のため、`dsql_migrator.core.s3_provision.upload_plugin` は必須のキーワード専用引数 `expected_owner` を取るようになりました** (呼び出し元自身の AWS アカウント ID)。これを渡さない呼び出しは `TypeError` を送出します。

### 既知の問題

- **別のアカウントが管理バケットと同じ名前のバケットを持っている間、ツールはあなたのアカウントとリージョンでその名前を使えず、別の名前にする設定もありません。** そのバケットが自分の別のアカウントにあるものなら、そのアカウントで空にしてから削除してください。そうでなければ、AWS サポートに問い合わせてください。

### ドキュメント

- **デプロイガイドの [セキュリティに関する注記](deploy/DEPLOYMENT.ja.md#セキュリティに関する注記) に、*管理バケットの所有権* と *このアカウントで以前のバージョンを実行した場合は?* が加わりました。** 英語・韓国語・日本語のいずれも同様です。
- **デプロイガイド (英語・韓国語・日本語) と cdc-stack の README のすべてのシェルのコードブロックが、対話型の zsh (macOS の既定のシェル) に貼り付けても、bash に貼り付けた場合と同じように動作するようになりました。** 対話型の zsh では、既定で `#` 以降がコメントとして扱われないため、AWS CLI のデプロイの環境を設定するブロックは、コメントアウトされた行から `deploy/create_test_cert.sh` (自己署名証明書を ACM にインポートします) を実行していました。そのブロックを zsh に貼り付けたことがある場合は、その証明書を何も使っていなければ削除してください。
- **cdc-stack の README の手動デプロイが、所有者の確認を経て、テンプレートをプラグインバケットにステージングするようになりました** (以前の記載のままでは、テンプレートが CloudFormation のインラインの上限である 51,200 バイトを超えていました)。
- **マニュアルの [§9.5](docs/manual/ja/09-query-validation.md#95-ai-dba--アプリ全体のアシスタント) は Cut over の GO / HOLD のディープリンクを挙げなくなり、README の Evaluation の行は、アプリが一度も作成しなかったレポートである *AI 戦略提案* ではなく、*項目ごとの AI DBA の助言* と示すようになりました。** 英語・韓国語・日本語のいずれも同様です。

### アップグレードの注意

- **更新する前に、以前のバージョンが別のアカウントの所有するバケットを使っていなかったかを確認してください** (ECS Fargate では、更新したアプリが最初の起動時に、プラグインバケットがなければ作成するため、確認の結果が変わります)。確認は、ガイドの [セキュリティに関する注記](deploy/DEPLOYMENT.ja.md#セキュリティに関する注記) にある *このアカウントで以前のバージョンを実行した場合は?* に従って行ってください。管理者として、ツールを使ったリージョンごとに、`mysql-dsql-migrator-plugins-<account>-<region>` と、ガイドの以前の版の AWS CLI のデプロイ (ECS Fargate と単一の EC2 ホスト) が作成したテンプレートバケット `mysql-dsql-migrator-templates-<account>-<region>` について、`aws s3api head-bucket --bucket <name> --expected-bucket-owner <account>` を実行してください。403 は、別のアカウントがそのバケットを所有していることを意味します。200 や 404 だけでは、その名前が安全だとは言えません: 別のアカウントがその名前を持っていて、その後削除した可能性があります (200 や 404 で安全と言えるのはどういう場合かは、ガイドが示します)。安全だと確認できない名前については、そこから来たものを信頼せず、ガイドに従ってください: CDC インフラを削除し、スタックのリソース (とりわけ IAM ロールと Lambda 関数) と CloudTrail の履歴を確認し、ソースデータベースの認証情報をローテーションし、ターゲットを確認し (スキーマと DEFAULT は Schema Conversion の出力と照合し、データは CHECKSUM の Validation で確認します)、自分のアカウントが所有するバケットから、このバージョンでもう一度デプロイしてください。
- **アプリスタック (ECS Fargate): イメージのみの更新で修正が適用されます。`ContainerImageUri` を 0.1.587 のイメージに設定してください** (このテンプレートの新しい既定値である公開イメージ、または自分でビルドしたイメージ)。`aws cloudformation deploy` は渡さなかったパラメータをすべてそのまま保つため、このリリースのテンプレートを使っても、イメージを設定するまでスタックは古いイメージのままです。`deploy/cloudformation.yaml` はその既定値以外は変わらず、IAM の変更もありません: アプリはアカウント ID を `sts:GetCallerIdentity` で取得し、これには権限が要りません。アプリはジョブとセッションの状態のために起動時にもこれを行うようになったため、VPC エンドポイント経由でしか AWS に到達しないタスクには `sts` のエンドポイントが必要です (ガイドのトラブルシューティングの一覧にも挙がっています)。ガイドの AWS CLI での更新で、`$TEMPLATE_BUCKET` を自分のアカウントが所有していないとわかった場合は、ガイドに示すとおり新しいバケットからデプロイし、古いバケットからデプロイしたスタックは最初の項目のとおりに扱ってください。実行中のジョブは先に終えるか止めてください: タスクの置き換えでジョブは終了します。
- **単一の EC2 ホスト: ホストはコードを初回起動時に取り込むため、修正が届くのはこのリリースで起動したホストだけです。** まず上の確認を行い、その後、ガイドの [単一 EC2 ホストの注記](deploy/DEPLOYMENT.ja.md#3-デプロイ) のとおり、このリリースで新しいスタックをデプロイしてください (新しいスタックは、新しい空の状態ボリュームで始まります)。変更された `deploy/cloudformation-ec2.yaml` へのスタック更新は、ホストを停止して起動し直し、進行中の Full Load や Validation を終了させ、ホストを古いコードのままにします。ただし、より新しい Amazon Linux 2023 イメージによって更新がホストを置き換える場合は別です (ホストの起動から数週間経っていればその可能性が高く、テストはしていません): 新しいホストは `SourceRepoRef` (既定は `main`) または `SourceS3Uri` からコードを取得し直し、状態ボリュームを引き継ぎます。どの更新の前にも、v0.1.579 より前のバージョンで起動したホストでは、状態ボリュームを UUID で指定してください (その節の警告を参照)。また、スタックの `SourceS3Uri` が空か、バケット名が小文字の `s3://bucket/key` 形式の URI でない限り、`SourceMode=git` でも更新は失敗します (`SourceMode=s3` ではそのような URI が必須です)。上の確認で安全と言えないバケットから `SourceMode=s3` で起動したホストは、その tarball を root として実行しました: そのホストは信頼しないでください。
- **CDC インフラストラクチャ: このリリースのための再デプロイは不要です。** sink プラグインは引き続き v56 で、CDC スタックのテンプレートは変わりません。再デプロイは、上の確認で安全と言えない CDC インフラだけにしてください。
- **別のアカウントにあるバケットを指す `DSQL_MIGRATOR_JOB_STATE_BUCKET` や `DSQL_MIGRATOR_SESSION_STATE_BUCKET` は、自分が管理するバケットであっても、使われなくなりました:** アプリが動作するアカウントにあるバケットを指定してください。
- **ローカルの `.env` で引用符で囲んだ `DSQL_MIGRATOR_STORAGE_SECRET` は引用符が外れて読まれるようになったため、アップグレード後の最初の起動ではセッションが復元されません。** セッションを保つには、引用符をもう 1 組加えてください (`'"…"'` は、v0.1.586 が使っていた `"…"` として読まれます)。`DSQL_MIGRATOR_STORAGE_SECRET=""` は未設定とみなされるようになりました: 値を設定するまで、セッションは復元されません。
- **移行すべきものはありません。v0.1.586 以前には戻さないでください:** それらのバージョンは、管理バケットと同じ名前のバケットを、誰が所有しているかを確認せずに使うため、戻すとこの問題が再び生じます。(v0.1.586 は同じ Full Load の記録と保存済みのセッションを読み書きしますが、ローカルの `.env` の引用符で囲んだ値は引用符を含めたまま読みます。)

## v0.1.586

新機能のないメンテナンスリリースです。AI DBA の失敗メッセージと Schema Conversion の 2 つの文言は、アプリが一度も提示したことのない、承認対象の AI の変換提案について述べなくなりました: 各メッセージは何が失敗したかと次に何をすべきかを示すようになり、拒否されたリクエストのメッセージは、AI DBA に必要な Amazon Bedrock の権限を 2 つとも示します。README の AI アシストの行は、AI DBA が何をするかを示すようになりました。残りは動作を変えない内部リファクタリングです。

### 修正

- **AI DBA の失敗メッセージは、承認対象の AI の変換提案について述べなくなりました: 各メッセージは何が失敗したかと次に何をすべきかを示すようになり、拒否されたリクエストのメッセージは、AI DBA に必要な Amazon Bedrock の権限を 2 つとも示します。** これらは、**What's next?** を含むすべてのチャットで、AI DBA パネルに表示される *AI reply unavailable* の通知の本文です。各メッセージは *The deterministic workflow is unaffected.* と示し (以前は、そのうち 4 つが *The deterministic conversion result and its MANUAL/UNSUPPORTED flag are kept.* と示していました)、続けて何をすべきかを案内するようになりました:
  - 拒否されたリクエスト: 設定したモデルに対する `bedrock:InvokeModel` と `bedrock:InvokeModelWithResponseStream` を付与するか、AWS の認証情報またはセッションの有効期限が切れている場合は再認証し、その後 Connect 画面で **Verify AI access** を実行して AI Assist をオンに戻すよう案内します (以前は `bedrock:InvokeModel` だけを挙げていましたが、AI DBA は一部の応答をストリーミングし、それには 2 つ目の権限が必要です。**Verify AI access** は `bedrock:InvokeModel` だけを確認するため、ストリーミングの権限がなくても成功します)。
  - スロットリングされたリクエスト: *Ask again later.* と示します (以前は *Retry later to get an AI suggestion.* と示していました)。
  - Bedrock が応答しなかったリクエスト: もう一度質問し、失敗が続く場合は Bedrock のエンドポイントへの接続を確認するよう案内します (以前は、タイムアウトの場合でも、Bedrock が *could not be reached (network error)* だと示していました)。
  - それ以外の失敗したリクエスト: もう一度質問し、失敗が続く場合は Connect 画面で **Verify AI access** を実行して、設定したモデルとリージョンを確認するよう案内します (以前は *The workflow continues without an AI suggestion.* と示していました)。
  - 空の応答: 応答が *came back empty* だったことを伝え、もう一度質問するか、質問を言い換えるよう案内します (以前は、応答が *could not be parsed* だったことと、*the deterministic result above is complete and authoritative* であることを示していました)。

  リクエストが拒否された後は AI Assist が *Unavailable* と表示され、拒否のメッセージは、Connect 画面の *AI Assist unavailable* の通知、AI DBA パネルの質問の入力欄の下、そして **What's next?** が出す通知にも表示されます。変わったのは文言だけです: どの失敗にどのメッセージが表示されるかと、どの失敗が AI Assist を利用不可とするかは、以前と同じです。マニュアルとデプロイガイドが引用している、AWS Marketplace の契約がないモデルについてのメッセージは変わらず、**Verify AI access** が報告する内容も変わりません。
- **Schema Conversion の 2 つの文言が AI の提案に言及しなくなりました: *Apply generated DDL to target* カードの適用範囲を示す行と、Generate DDL for selected と並んでいる Reset all ボタンのツールチップです。** カードの適用範囲を示す行は *Applies the <n> objects from the Generated DDL list above, with your edits (including DDL adopted from AI DBA with "Use as target DDL") — not the whole schema.* になり (以前は、編集内容を挙げる代わりに *(plus any approved AI suggestions)* と示していました)、**Reset all** のツールチップは *Discard the generated DDL, your edits (including DDL adopted from AI DBA) and the apply results, and start fresh.* になりました (以前は *AI suggestions* を挙げていました)。変わったのは文言だけです: カードは以前と同じオブジェクトを適用し、**Reset all** は以前と同じものを消去して、AI DBA の会話はそのまま残します。

### 変更

- **動作を変えない内部リファクタリング:** 不要なコードの削除 (使われていなかった AI の提案・レビュー・適用のコードを含む)、複数の箇所がそれぞれ記述していたロジックを 1 か所で定義 (隔離された行のメッセージ、Full Load の列のルール、Validation の CDC のチェック、Start CDC と Deploy CDC infrastructure が送るテーブルとトピックのパラメータなど)、そして大きなモジュールを分割 (Cut over や Full Load の外部キーの処理などを独立したモジュールに移動)。

### ドキュメント

- **README の AI アシストの行が、英語・韓国語・日本語のいずれでも、AI DBA が何をするかを示すようになりました:** AI アシストを有効にすると、Amazon Bedrock がすべてのステップの AI DBA パネルを動かし、変換とクエリチューニングの助言、**What's next?** のブリーフィング、Full Load の失敗・CDC のデッドレター・Validation の不一致の診断を行います。以前は、Bedrock が変換案の提示、CDC の準備状況の評価、DLQ のトリアージを行うと書いていました。AI DBA がしていたことで、なくなるものはありません: この行が挙げていた CDC の準備状況の評価は一度も表示されたことがなく、デッドレターは引き続き AI DBA の CDC デッドレターのチャットで診断されます。行のそれ以外の部分は変わりません。

### アップグレードの注意

- **アプリスタック: イメージのみの更新で十分です。** `deploy/cloudformation.yaml` は既定のイメージ以外は変わらず、IAM の変更もありません。実行中のジョブは先に終えるか止めてください: タスクの置き換えでジョブは終了します。
- **CDC インフラストラクチャ: 再デプロイは不要です。** sink プラグインは引き続き v56 で、CDC スタックのテンプレートは変わりません。
- **移行すべきものはなく、v0.1.585 に戻しても安全です。** このバージョンは v0.1.585 と同じ Full Load の記録と保存済みのセッションを読み書きし、同じ設定を受け付けるため、どちらのバージョンも、もう一方が書き込んだものを読めます。v0.1.585 は、以前の AI DBA の失敗メッセージと Schema Conversion の文言を再び表示します。

## v0.1.585

新機能のないメンテナンスリリースです。Full Load は終了時にトレースバック付きの誤った警告を記録しなくなり、効果のなかった `DSQL_MIGRATOR_STAGING_BUCKET` 設定は読まれなくなりました。残りは動作を変えない内部リファクタリングです。

### 修正

- **Full Load は終了時に `ValueError` のトレースバック付きで *Full Load final progress drain could not apply a message; continuing* を記録しなくなりました。** ロードの終了時に生存確認のハートビートがまだキューに残っていると、進捗キューを最後に処理する段階がそれを認識できず、アプリのログにこの WARNING を記録していました。行数とジョブの状態は正しく、誤っていたのは警告だけです。

### 変更

- **`DSQL_MIGRATOR_STAGING_BUCKET` は読まれなくなりました。** この設定にはもともと効果がありませんでした: Full Load は S3 やローカルファイルのステージングなしに、行を Aurora DSQL へ直接ストリーミングします。これを設定しているデプロイでは削除してかまいませんし、残しておいても何も変わりません。README からも、この設定と S3 / ローカル CSV のステージング経路の説明を削除しました。
- **動作を変えない内部リファクタリング:** 不要なコードの削除 (使われていなかった CSV エクスポート経路を含む)、変換器がチェックする Aurora DSQL の型の上限を 1 か所で定義、読み取り専用のソース接続を作るビルダーと PostgreSQL のレプリケーションスロット・パブリケーションの書き込み用のビルダーをそれぞれ 1 つに統合、MySQL のビュー・クエリ式の変換器を独立したモジュールに分離、そして CDC sink の CloudWatch メトリクスをアプリの読み取り側と IAM の許可に固定するテストを追加。CloudFormation テンプレートはコメントのみの変更です。

### アップグレードの注意

- **アプリスタック: イメージのみの更新で十分です。** `deploy/cloudformation.yaml` は既定のイメージとコメント以外は変わらず、IAM の変更もありません。実行中のジョブは先に終えるか止めてください: タスクの置き換えでジョブは終了します。
- **CDC インフラストラクチャ: 再デプロイは不要です。** sink プラグインは引き続き v56 で、CDC スタックのテンプレートはコメントのみの変更です。
- **移行すべきものはなく、v0.1.584 に戻しても安全です。** このバージョンは v0.1.584 と同じ Full Load の記録と保存済みのセッションを読み書きし、同じ設定を受け付けます (v0.1.584 は `DSQL_MIGRATOR_STAGING_BUCKET` を読みますが、何にも使いません)。

## v0.1.584

CDC は、Aurora DSQL が保存できる 1 MiB を超える `text` の値をデッドレターにしなくなりました: sink プラグイン v56 が 1 MiB を超える値を書き込む前に拒否するのは `bytea` の場合だけになり、`text` と JSON の値は、Full Load がすでにそうしていたように Aurora DSQL に送ります。Aurora DSQL はそれらを圧縮後のサイズで制限します。Aurora DSQL 自身がその上限を超える値を拒否したときのデッドレターには、v28 (v0.1.313) 以降のすべての sink プラグインで特大サイズの値の対処 (**Exclude column…**) が示されるようになり、v56 では、どの列かが行からわかるときにその列名を示します。既存の CDC スタックが v56 を得るには Delete CDC infrastructure の後に Deploy CDC infrastructure するしかなく、このリリースは、1 MiB を超えるテキストの値を持つテーブルがある移行にはそれを推奨します: それまでは、スタックの sink は 1 MiB を超える `text` の値をすべてデッドレターにし続けるため、CDC はそのような行の変更を失います。マニュアルは、Aurora DSQL が各型をどのように制限するかを示すようになりました。

### 修正

- **CDC は、Aurora DSQL が保存する 1 MiB を超える `text` の値を適用するようになりました。以前は sink がそれをデッドレターにしていました** (sink プラグイン v56)。Aurora DSQL は `text` の値を、`json` や `jsonb` の値と同じく、圧縮後の保存サイズで制限するため、それより大きくても圧縮して 1 MiB 未満になる値は保存されます。v55 までの sink (v0.1.583 とそれ以前のリリース) は、UTF-8 で 1 MiB を超える `text` の値を書き込む前にすべて拒否し、特大サイズの値としてデッドレターにしていました。そのような値をそのまま送って Aurora DSQL に判断させる Full Load はそれを保存していましたが、CDC ではその変更が失われていました: 行は Aurora DSQL 上で変更前のまま (insert の場合は存在しないまま) になり、そのためテーブルは CHECKSUM でソースと一致しなくなり、そのデッドレターは行をそのままでは保存できないと示し、CDC ステップは列の除外を提示していました。MySQL の `MEDIUMTEXT` や `LONGTEXT` の列、または PostgreSQL の `text` の列は、そのような値を保持できます。sink は、1 MiB を超える値を書き込む前に拒否するのを `bytea` の場合だけにし (Aurora DSQL は `bytea` を元のサイズで制限するためです)、`text`、`json`、`jsonb` の値は Full Load と同じように送るようになりました。Aurora DSQL はそれを保存するか拒否します (`54000 datatype limit greater than 1048576 bytes not supported for <type>`)。拒否された値はその変更バッチを失敗させ、バッチはロールバックされて 1 トランザクションに 1 行ずつ再生されます (拒否された JSON の値のバッチもすでにそうなっていました)。そしてその値自身の行だけが、特大サイズの値としてデッドレターになります。Aurora DSQL のテストクラスターでの実測: JSON 形式の 1.5 MiB のテキストは保存され (圧縮後は約 0.77 MiB)、ランダムな文字の 1.05 MiB は拒否され、`bytea` としての 1.5 MiB のゼロバイトも拒否されました。`INSERT … ON CONFLICT DO UPDATE` でも通常の `UPDATE` でも同じです。Aurora DSQL の[サポートされるデータ型](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-postgresql-compatibility-supported-data-types.html)のページは、圧縮後のサイズの規則を `json` と `jsonb` についてだけ記載しており、`text` については実測です。ECS Fargate 上で、Full load + CDC の Aurora MySQL から、v56 を実行する新しい CDC スタックで検証しました: 1,572,870 バイトの JSON 形式の `text` の値への update は適用され (その MD5 はソースのものと一致しました)、1,101,004 バイトのランダムな `text` の値への update は列名を示す特大サイズの値としてデッドレターになり、その行の次の変更は適用されました。
- **Aurora DSQL 自身が値ごとの 1 MiB 上限を超える値を拒否したときのデッドレターに、v28 (v0.1.313) 以降のすべての sink プラグインで、特大サイズの値の対処が示されるようになりました。** Aurora DSQL はそのような値を `SQLSTATE 54000` と *datatype limit greater than 1048576 bytes not supported for <type>* で拒否し、v28 以降の sink プラグインは `json` や `jsonb` の値について (v56 では `text` の値についても) それをその SQLSTATE とともにデッドレターにしますが、アプリはそのレコードをほかの `54000` と同じように扱っていました: CDC ステップの dead-letter queue カードはそれに **Exclude column…** を提示せず、Cut over の *CDC dead-letter check* はテーブルを保留しながら、それを *a value over Aurora DSQL's per-value limit* として挙げず、そのような値は決して保存できないこと (再ロードする前に、その列を除外するかソースの値を縮めること) を手順の中で示していませんでした。今はカードが **Exclude column…** を提示し、チェックがその値と対処を示します。sink 自身が書き込む前に拒否した場合にすでにそうしていたのと同じです。また、CDC の AI DBA チャットはそのレコードを特大サイズの値として数えます。そのようなレコードについて、レコード一覧の SQLSTATE 列とダウンロードの `error_code` は、sink 自身の拒否と同じく `OVERSIZED_VALUE` と示すようになりました。その理由には `sqlstate=54000` と Aurora DSQL のメッセージが残り、それ以外の `54000` (トランザクション、行、キーのサイズ、`varchar` の 65,535 バイトの上限) は以前どおり扱われます。アプリはこれをデッドレターから読み取るため、再デプロイは不要で、古い sink を実行しているスタックにも v28 以降であれば適用されます (それより古い sink のデッドレターには `sqlstate=` タグがありません)。
- **Aurora DSQL の拒否によるデッドレターは、行の値のうち該当しうるものがちょうど 1 つのとき、その列名を示すようになりました** (sink プラグイン v56)。そのため **Exclude column…** は、sink 自身の拒否の場合と同じく、その列のルールを記録します。Aurora DSQL のメッセージは型だけを示します。sink は、行の値のうちその型を持ち (`json` や `jsonb` の場合は任意の JSON の値) 1 MiB を超えるものがちょうど 1 つのときに *Value for column '<name>' (<type>, <n> bytes sent) exceeds DSQL's 1048576-byte limit as stored* を加え、それ以外の場合は列名を示しません。テーブルのデッドレターの一部が列名を示し、ほかが示さない場合 (古い sink のもの、またはそのような値を複数持つ行)、dead-letter queue カードは *Dropped over DSQL's 1 MiB per-value limit — column <name>; for <n> row(s) the column could not be determined. This row cannot be stored as-is and is never retried.* と示し、**Exclude column…** は名前の示された各列のルールを記録し、ルールを変更できるときは、*Oversized-LOB candidates* セクションをそのテーブルに絞り込んだ状態で Exclude tables & columns を開くため、残りを選べます。テーブルのどのデッドレターも列名を示さない場合は、同じようにそのセクションを開き、ルールは記録しません。

### ドキュメント

- **マニュアルの [§4.5](docs/manual/ja/04-cdc-and-dsql-constraints.md#45-値ごとの-1-mib-上限および-dlq) と [§6.1](docs/manual/ja/06-limitations.md#61-aurora-dsql-の機能制限スキーマがこれらに適合している必要があります) は、Aurora DSQL が各型をどのように制限するかと、CDC の sink が 1 MiB を超える値を書き込む前に拒否するのは `bytea` の場合だけであることを示すようになりました**: `bytea` の値は元のサイズで、`text`、`json`、`jsonb` の値は Aurora DSQL による圧縮後のサイズで制限されるため、それより大きくても圧縮して 1 MiB 未満になる値は保存されます (`text` については実測で、§6.1 がその測定を示します: JSON 形式の 1.5 MiB の `text` 値は保存され、ランダムな文字の 1.05 MiB は保存されません)。§4.5 の 1 MiB – 8 MiB の行は、`text` や JSON の値は Full Load と同じく Aurora DSQL に送られ、Aurora DSQL が拒否したものは特大サイズの値としてデッドレターになり、列を特定できればその列名も示されることを示すようになりました。また、値がまだ特大サイズのままの `UPDATE` の行は、sink が `bytea` の値を書き込む前に拒否し、Aurora DSQL が `text` や JSON の値を拒否すると示すようになりました。§6.1 の 1 MiB の行は、拒否された値に対して Aurora DSQL が返すメッセージ `54000 datatype limit greater than 1048576 bytes not supported for <type>` も引用するようになりました。このメッセージは列ではなく型を示します。どちらのセクションも、英語・韓国語・日本語のすべてで変わります。

### アップグレードの注意

- **アプリスタック: イメージのみの更新で十分です。** `deploy/cloudformation.yaml` は既定のイメージ以外は変わらず、IAM の変更もなく、CDC スタックのテンプレートも変わりません。実行中のジョブは先に終えるか止めてください: タスクの置き換えでジョブは終了します。
- **CDC インフラ: sink プラグイン v56 には、Delete CDC infrastructure の後に Deploy CDC infrastructure が必要で、1 MiB を超えるテキストの値を持つテーブルがある移行 (たとえば MySQL の `MEDIUMTEXT` や `LONGTEXT` の列、または PostgreSQL の `text` の列にある場合) にはこれを推奨します。** スタックをもう一度デプロイするまで、その sink は 1 MiB を超える `text` の値を、Aurora DSQL が保存できるかどうかにかかわらず書き込む前にすべて拒否し続けるため、CDC はそれらの行の変更を失い続けます。Start CDC はプラグインを登録し直さないため、0.1.583 でデプロイした CDC スタックは v55 の sink のまま (それより古いスタックはそれぞれの sink のまま) で、CDC ステップはそのスタックに、ほかの古いスタックと同じく、そのプラグインと v56 を示す警告 *This CDC infrastructure runs an older sink plugin* を表示するようになりました。この警告は何もブロックせず、スタックをもう一度デプロイするまで表示され続けます。
- **CDC インフラを削除すると失われるもの。** 削除するとスタックのストリーム位置と CDC トピックが失われ、PostgreSQL ではレプリケーションスロットと publication も失われるため、新しいスタックの CDC には再び開始点が必要です (経路は v0.1.568 のアップグレードの注意にあり、[§13.7](docs/manual/ja/13-excluding-tables-and-columns.md#137-後から除外設定を変更する) の「削除後に再び CDC を開始する」が詳細を補います)。
- **そのような値のないパイプラインでは、v56 を急ぐ必要はなく**、Cut over までスタックをそのままにしておけます: v55 は v56 と同じ行をデッドレターにし、違いは、拒否された JSON の値のデッドレターに列名がないことだけです。また、上で述べた Aurora DSQL 自身の拒否の扱いは再デプロイ不要です。別の理由でスタックを削除するときに再デプロイしてください。このリリースのほかの変更は再デプロイ不要です。
- **再デプロイするまで、`text` の変更がデッドレターになった行はひとりでには修復されません。** MySQL では、その行の以降の update はすべてその値を運ぶため、値が 1 MiB を超えている間はそれらもデッドレターになります。PostgreSQL では、その値に触れない以降の update は、その値なしで適用されることがあります。値を 1 MiB 未満にする update は行を修復し、テーブルの再ロードでも修復されます。デッドレターは列名を示し (*Value for column '<name>' exceeds DSQL's 1048576-byte limit…*)、CDC ステップはそれに **Exclude column…** を提示します。`text` の列では、そのようなデッドレターに **Exclude column…** を使う前に v56 で再デプロイしてください: Aurora DSQL は圧縮して 1 MiB 未満になる値を保存し、列の除外やソースの値の縮小がまだ必要なのは、Aurora DSQL が拒否する値だけです。
- **`text` の変更がデッドレターになったテーブルを再確認してください。** CDC ステップの dead-letter queue カードがそれらを一覧します (*Dropped over DSQL's 1 MiB per-value limit — column <name>.*)。スタックを削除するとそのデッドレターのログも失われるため、削除する前に確認してください。名前の示された列が `text` の列であるテーブルは、それらの行の変更が欠けています。`bytea` の列のデッドレターはそのままです: v56 もその値を拒否します。CDC が v56 で動作するようになったら、そのような各テーブルを CHECKSUM モード (Fast sweep はオフ) で検証し、一致しないものは再ロード (**Drop & reload**) してください: Full Load は Aurora DSQL に判断させるため、圧縮して 1 MiB 未満になる値を保存します。Cut over の *CDC dead-letter check* は、最後のデッドレターより後に開始した CHECKSUM が一致するまでこれらのテーブルを保留し、その手順は列を除外するかソースの値を縮めるよう示します: `text` の列ではまず再ロードし、Aurora DSQL がそれでも値を拒否する列だけを除外してください。
- **移行すべきものはなく、v0.1.583 に戻しても安全です。** このバージョンは v0.1.583 と同じ Full Load の記録と保存済みのセッションを読み書きし、同じ設定を受け付けるため、どちらのバージョンも、もう一方が書き込んだものを読めます。v56 でデプロイした CDC スタックは v0.1.583 でも v56 の sink のままで、v0.1.583 はほかのスタックと同じようにそれを開始、停止、削除し、そのスタックにはプラグインの警告を表示しません (その警告は、v0.1.583 自身の v55 より古いプラグインに対してだけ表示されます)。v0.1.583 は、Aurora DSQL 自身の拒否によるデッドレターを再び通常の `SQLSTATE 54000` のレコードとして表示し、v56 が列名を示していても dead-letter queue カードに **Exclude column…** はありません。また、ほかのデッドレターと同じく、そのレコードは引き続き Cut over を保留します。

## v0.1.583

Aurora DSQL が生成列への値を含むことを理由にテーブルの変更を拒否すると、sink プラグイン v55 はしばらくの間そのテーブルの変更を 1 トランザクションに 1 行ずつ適用し、ほかのテーブルのバッチ適用を続けます。また、公開できなかった CloudWatch のメトリクスについての警告は、sink が出力するメトリクスを示すようになりました。既存の CDC スタックが v55 を得るには Delete CDC infrastructure の後に Deploy CDC infrastructure するしかありませんが、このリリースにそれを必要とするものはありません: v54 も同じ行を適用し、同じ行をデッドレターにします。マニュアルの値ごとの 1 MiB 上限は、`json` と `jsonb` には Aurora DSQL による圧縮後のサイズに上限が適用されると示すようになりました。

### 修正

- **Aurora DSQL が生成列への値を含むことを理由にテーブルの変更を拒否したとき (`SQLSTATE 428C9`)、sink はそのテーブルの以降の変更を 1 トランザクションに 1 行ずつ適用し、ほかのすべてのテーブルのバッチ適用を続けるようになりました** (sink プラグイン v55)。ターゲットに列、テーブル、そのスキーマがない場合、キーや列の型が変わった場合、`NOT NULL` 列に値が来ない場合に、すでにそうしていたのと同じです。この場合 Aurora DSQL はそのテーブルのすべての insert と update を拒否しますが、sink はこの拒否をそれらの場合と同じようには扱っていなかったため、そのテーブルの insert か update を含む変更バッチはすべて失敗してロールバックされ、テーブルが修復されるまで、その中のほかのテーブルの行も含めて 1 トランザクションに 1 行ずつ再生されていました (コードから読み取ったもので、ライブでは確認していません)。テーブルは、その insert または update が 1 件適用された時点 (delete の適用は数えません)、または最後の拒否から 60 秒後に、バッチ適用に戻ります。どの行がどの理由でデッドレターになるかは変わりません: 各変更は引き続き Aurora DSQL で試され、その変更自身のステートメントが失敗したときにだけデッドレターになります。マニュアルの [§4.2](docs/manual/ja/04-cdc-and-dsql-constraints.md#cdc-中のソーススキーマドリフトの検出と対処) (*ドリフト中の遅延*) がこの場合を挙げるようになりました。英語・韓国語・日本語のいずれも同様です。
- **CloudWatch のメトリクスを公開できないときの sink の警告は、sink が出力するメトリクスを示すようになりました** (sink プラグイン v55): コネクタのロググループ `/msk-connect/<stack>-cdc` の *Could not emit CDC monitor metrics (InsertsApplied / UpdatesApplied / DeletesApplied / ReplicationLagMs; best-effort; replication unaffected)* です。以前は *net-rows / replication-lag* と示し、sink がもう出力していない net-rows のメトリクスを挙げていました (InsertsApplied、UpdatesApplied、DeletesApplied がそれに置き換わりました)。変わったのは文言だけです。

### ドキュメント

- **マニュアルの [§6.1](docs/manual/ja/06-limitations.md#61-aurora-dsql-の機能制限スキーマがこれらに適合している必要があります): 値ごとの 1 MiB 上限に、`json` と `jsonb` では Aurora DSQL による圧縮後のサイズに上限が適用されることが加わりました**。そのため、それより大きくても圧縮して 1 MiB 未満になるドキュメントは保存されます。また、Aurora DSQL のサポートされるデータ型のページへのリンクも加わりました。英語・韓国語・日本語のいずれも同様です。ロードはすでにこのように動作しており、変わりません: Full Load も CDC の sink も、1 MiB を超える `json` や `jsonb` の値 (MySQL の `JSON` ドキュメントを含みます) をそのまま送って Aurora DSQL に判断させ、一方 sink は 1 MiB を超える `text` や `bytea` の値を、書き込む前に引き続き拒否します。

### アップグレードの注意

- **アプリスタック: イメージのみの更新で十分です。** `deploy/cloudformation.yaml` は既定のイメージ以外は変わらず、IAM の変更もなく、CDC スタックのテンプレートも変わりません。実行中のジョブは先に終えるか止めてください: タスクの置き換えでジョブは終了します。
- **CDC インフラ: sink プラグイン v55 には、Delete CDC infrastructure の後に Deploy CDC infrastructure が必要ですが、急ぐ必要はありません。** Start CDC はプラグインを登録し直さないため、0.1.571–0.1.582 でデプロイした CDC スタックは v54 の sink のまま (それより古いスタックはそれぞれの sink のまま) で、CDC ステップはそのスタックに、v54 と v55 を示す警告 *This CDC infrastructure runs an older sink plugin* を表示するようになりました。この警告は何もブロックせず、スタックをもう一度デプロイするまで表示され続けます。v54 は引き続き正しく動作します: v55 と同じ行を適用し、同じ行をデッドレターにします。上の v55 の 2 つの変更は、テーブルの生成列に値が送られている間のスループットの改善 (どちらのプラグインでも、その遅れはテーブルを修復すれば終わります) と、ログの文言の修正です。そのため、すでに進行中のパイプラインは Cut over まで v54 のままでかまいません。別の理由でスタックを削除するときに再デプロイしてください。削除するとストリーム位置と CDC トピックが失われ、PostgreSQL ではレプリケーションスロットと publication も失われるため、新しいスタックの CDC には再び開始点が必要です (経路は v0.1.568 のアップグレードの注意にあり、[§13.7](docs/manual/ja/13-excluding-tables-and-columns.md#137-後から除外設定を変更する) の「削除後に再び CDC を開始する」が詳細を補います)。このリリースのほかの変更は再デプロイ不要です。
- **移行すべきものはなく、v0.1.582 に戻しても安全です。** このバージョンは v0.1.582 と同じ Full Load の記録と保存済みのセッションを読み書きし、同じ設定を受け付けるため、どちらのバージョンも、もう一方が書き込んだものを読めます。v55 でデプロイした CDC スタックは v0.1.582 でも v55 の sink のままで、v0.1.582 はほかのスタックと同じようにそれを開始、停止、削除し、そのスタックにはプラグインの警告を表示しません (その警告は、v0.1.582 自身の v54 より古いプラグインに対してだけ表示されます)。

## v0.1.582

ソースの接続テストは、ドライバーのエラーがソースのパスワードを繰り返すと、そのパスワードをマスクするようになりました。Start over と CDC の撤去バナーの Retry cleanup は、Stop CDC や Delete CDC infrastructure と同じように CDC を撤去するようになりました: PostgreSQL では、セッション自身の認証情報でレプリケーションスロットと publication を削除し、その認証情報はセッション自身のスタックとソースにだけ渡され、アクティビティログは各撤去がどう終わったかを記録します。v0.1.413 以前が保存したスナップショットから復元した PostgreSQL のセッションは、Cut over、外部キーのカード、Query Converter で MySQL として変換、カウント、表現されなくなり、サーバーが Aurora DSQL のセッションを終了させた Full Load のバッチは、分割されずに再試行されるようになりました (分割では正常な行が隔離されることがありました)。

### セキュリティ

- **Connect でソースの接続テストが失敗したとき、データベースドライバーのエラーがソースのパスワードを繰り返していれば、Connect が示す理由とアクティビティログが記録する理由の中で、そのパスワードは `***` に置き換えられるようになりました。** マスク処理は、ツールが一度も値を入れない接続設定を通じてパスワードを探していたため、Connect が実行する経路では、パスワードを入力した場合も Secrets Manager から読んだ場合も、何もマスクしていませんでした。パスワードを繰り返すドライバーのエラーはこれまで確認されていません。そのようなエラーにパスワードが表示されたことがあれば、アクティビティログにも残っている可能性があるため、そのパスワードを変更してください。

### 修正

- **Start over と CDC の撤去バナーの Retry cleanup は、CDC ステップの Stop CDC や Delete CDC infrastructure と同じように CDC を撤去するようになりました。** PostgreSQL のソースでは、Start over の **Delete all CDC infrastructure** と、失敗した削除 (Start over によるもの、または CDC ステップの Delete CDC infrastructure によるもの) に対するバナーの Retry cleanup が、Delete CDC infrastructure 自体がすでにそうしていたように、セッションが保持するソースのユーザー名とパスワードでレプリケーションスロットと publication を削除するようになりました。Start over はセッションを消去する前にそれらを読み、それらは撤去が終わるまでメモリ内にだけ保持されます。以前は Start over と Retry cleanup は認証情報を渡さなかったため、削除は保存されたシークレットを読めるかどうかに依存し、ソースの WAL を保持し続けるスロットを削除できなかったときも、そのことを永続的に示すものは何もありませんでした。アクティビティログは、各撤去がどう終わったか (完了、失敗、または完了したものの *LEFT BEHIND on the source* で、その後にソースに残っているものが続きます) を **Remove connectors, keep infrastructure** についても記録し、削除によるソース書き込み (スロットと publication の削除) も記録するようになりました。認証情報が渡されるのは、セッション自身の CDC スタック (名前を変更したものを含みます) とそのソースだけです: Start over が撤去するそれ以外の CDC スタックは、以前どおりそれぞれ自身のシークレットを読み、Retry cleanup は、撤去を開始したときのソース (同じホスト、ポート、データベース) にセッションが接続している間だけ認証情報を渡します。そのため、Start over の後の Retry は、そのソースに再接続すると認証情報を使い、別のソースに接続した後の Retry はスタック自身のシークレットを読みます。ECS Fargate 上で、CDC only の Aurora PostgreSQL から、Start over が実行するのと同じ方法 (認証情報を読み、その後セッションをリセット) で撤去して検証しました: レプリケーションスロットと publication は削除され、アクティビティログはその結果とソース書き込みを記録しました。
- **サーバーが Aurora DSQL のセッションを終了させた Full Load のバッチ (SQLSTATE `57P01`、`57P02`、`57P03`。サーバーのシャットダウン中や、まだ接続を受け付けていないときなど) は、分割されずに新しい接続で再試行されるようになり、正常な行を隔離しなくなりました。** このようなエラーは不正な行によるものとみなされていました: バッチはその行を特定するために半分ずつに分割され、1 行だけの半分がもう一度このエラーに遭遇すると (再起動がまだ続いている場合)、その正常な行は隔離され、ロードされませんでした。今はバッチは、切断された接続の後と同じように、バッチごとの再試行予算 (`DSQL_MIGRATOR_FULL_LOAD_OCC_MAX_ATTEMPTS`、既定は 20) の範囲で再試行します。予算を超えても続く場合は、行ではなくバッチが失敗して Retry unfinished tables の対象になり、キャンセルされたステートメント (`57014`) は引き続き再試行しません。ロード後のインデックスの処理も、このようなインデックスの作成を再試行するようになり (以前はそのインデックスをすぐに失敗にしていました)、再試行が失敗したインデックスは、それでも作成されている可能性があると示します。PostgreSQL のソースでは、以前の切断で接続が使えない状態になっていたために失敗した読み取りは、MySQL と同じように接続の切断として扱われるようになりました: `DSQL_MIGRATOR_FULL_LOAD_SOURCE_RETRY_ATTEMPTS` の範囲で読み直され、切断された接続として説明されます (以前はテーブルをすぐに失敗にしていました)。どちらの場合もコードから読み取ったもので、ライブでは確認していません。
- **CDC ステップの *Connector configuration (hand to cdc-stack)* にある *cdc-stack parameter file (JSON)* が、再キー化したテーブルのレコードキーを `MessageKeyColumns` に入れるようになりました。** このファイルは、キーを一度も渡さない、Start CDC の構築処理の 2 つ目のコピーで作られていたため、Schema Conversion で再キー化したテーブル (**Composite key**、編集したキー) では `MessageKeyColumns` と `SinkKeyColumns` をどちらも空のままにし、このファイルから手作業でデプロイした cdc-stack は、そのテーブルの変更レコードをソースの主キーだけでキー付けしていました。Start CDC は影響を受けていません。ファイルと Start CDC は、パラメータを 1 か所で構築するようになりました: ファイルはキーを、すべてのシンクプラグインが適用するルーティングである `MessageKeyColumns` に入れ、Start CDC は、そのパラメータを読むシンクプラグインのスタック (v51 以降。同梱のプラグインは v54) では、引き続きキーを `SinkKeyColumns` に移せます。
- **PostgreSQL の CDC で、Start over をクリックしたときにまだソースを読んでいた REPLICA IDENTITY の再チェックが、新しい移行で検出結果を開かなくなりました。** その結果は新しい移行に入り、そこでは弱い REPLICA IDENTITY の検出結果が、もう一度 Start over するまで Cut over を保留していました。また、古い読み取りが終わると、新しい移行の再チェックが同時に 2 回実行されることがありました。バックグラウンドの読み取りを開始できない再チェックが、タイムアウトするまで次の再チェックを待たせることもなくなりました。
- **Connect でソースまたはターゲットのユーザー名だけを変えた場合もその変更が保存されるようになり、CDC ステップが追跡する CDC コネクタの名前も保存されるようになりました。** セッションは、追跡している何かが変わったときに保存されますが、この 3 つは追跡されていなかったため、ほかに何も一緒に変わらなかった場合、再接続やタスクの置き換えで以前の値に戻っていました: Connect は古いユーザー名を事前入力し、CDC ステップは古いコネクタ名でパイプラインを判断していました。
- **PostgreSQL のソースを記録しているもののそのアドレスを記録していないスナップショット (v0.1.413 以前が保存したもの) から復元したセッションは、ソースにもう一度接続する前でも MySQL として変換されなくなり、保存や再起動をまたいで PostgreSQL のままになりました。** 以前は、再接続するまで:
  - Cut over は、外部キーの処理と、identity と外部キーの入力のために、MySQL のルールでスキーマを変換し (PostgreSQL の `timestamp` は `timestamptz` になりました)、Finish は、MySQL の CDC ストリームが壊しうる外部キーを Aurora DSQL が検証するのを待っていました。
  - Data Migration の外部キーのカードは外部キーを 0 個と数え、まだ適用すべきすべてのキーを隠していました。
  - Query Converter は、貼り付けた SQL を MySQL の方言で変換していました。
  - CDC ステップのコネクタ構成とその cdc-stack パラメータファイルは、MySQL のソースを記述していました。

  また、そのような復元の後の最初の保存でスナップショットからエンジンが失われていたため、その後の再起動ではセッションがどこでも MySQL として戻っていました。以前のバージョンですでに開き直したスナップショットは、そのバージョンの最初の保存でエンジンを失っており、復元されません: Connect でもう一度 PostgreSQL を選んでください。
- **同じ復元したセッションは、説明や対話の中でも MySQL ではなく PostgreSQL として扱われるようになりました:** すべてのページのジャーニーの図、Cut over のランブック、Full load only の次のステップ (Full Load のウォーターマークから CDC をストリーミングするという MySQL の経路を提示していました)、CDC ステップの start-point カード、Start CDC のそばの通知と最小権限ユーザーの注記、What's next?、そして *Paste a PostgreSQL statement* と示すようになった Query Converter です。アプリ全体の AI DBA チャットと、Schema Conversion、Full Load、CDC、Query Converter の AI DBA チャットは、PostgreSQL を前提に推論します。Evaluation のレポートのオブジェクトや検出結果についての AI DBA チャットは、そのレポートのエンジンで推論するようになり、レポートが接続中のソースとは別のソースを記述している場合も同様です。
- **アプリがジョブの記録を失った Schema Conversion の apply や Evaluation は、セッションの残りの間ずっと回り続けるのではなく、決着するようになりました。** そのステップは操作がロックされたまま進行中のままでした (Schema Conversion では再起動まで)。Schema Conversion はいま、その apply を失敗として表示します: *The apply job record was lost, so this screen cannot tell whether the apply finished. Objects it created are already on the target. Re-run the apply to finish the rest; with "Skip if exists" it leaves existing objects untouched.* Evaluation は、再起動後に表示するのと同じ状態に戻ります: レポートがあればそのレポート、なければ未開始の状態です。
- **Refresh source/target counts と、Full Load の前に行った CDC のデプロイのパーティションのサイジングは、読み取りが終わるとソースの接続を閉じるようになりました**。成功しても失敗しても同様です。以前はどちらも、プールされたソースへの接続をガベージコレクションまで開いたままにしていました。

### アップグレードの注意

- **アプリスタック: イメージのみの更新で十分です。** `deploy/cloudformation.yaml` は既定のイメージ以外は変わらず、IAM の変更もありません。シンクプラグインも変わらない (v54) ため、CDC インフラの再デプロイは不要です。実行中のジョブは先に終えるか止めてください: タスクの置き換えでジョブは終了します。
- **移行すべきものはなく、v0.1.581 に戻しても安全です。ただし、ソースのアドレスがないスナップショットから復元した PostgreSQL のセッションは例外です。** このバージョンは v0.1.581 と同じ Full Load の記録と保存済みのセッションを読み書きし、同じ設定を受け付けるため、どちらのバージョンも、もう一方が書き込んだものを読めます。v0.1.581 は、そのようなセッションを最初に保存するときに PostgreSQL のエンジンを失わせるため、再起動後はセッションが MySQL として戻ります: もう一度このバージョンに上げた後は、Connect でもう一度 PostgreSQL を選んでください。

## v0.1.581

最初の Start CDC をこのバージョンで実行する CDC スタックは、大文字小文字も区別して、選択したテーブルだけを正確にキャプチャします。以前のバージョンが開始したスタックは、Delete CDC infrastructure するまで、選択した `shop.users` と並ぶ `shop.Users` のように、名前が大文字小文字だけ異なる選択していないテーブルもキャプチャします。また、このバージョンがデプロイまたは開始した CDC スタックは、以前のバージョンでは開始できません: アップグレードの注意を読んでください。

### 修正

- **最初の Start CDC をこのバージョンで実行する CDC スタック (以前のバージョンがデプロイしたものの一度も開始していないスタックを含む) では、CDC は大文字小文字も区別して、選択したテーブルだけを正確にキャプチャするようになりました。** Debezium は `table.include.list` の各エントリを ASCII の大文字小文字を区別せずに照合するため、`shop.users` をキャプチャすると、選択していない `shop.Users` もキャプチャしていました。MySQL で `lower_case_table_names` が 0 の場合 (そのテーブルは、名前が大文字小文字だけ異なるデータベースの `SHOP.users` であることもあります)、その変更はシンクが読まない専用の Kafka トピックに送られていました (MSK Serverless は既定でトピックのレコードを 7 日間保持します)。PostgreSQL では、ソースコネクタがテーブルのスナップショットを自分で取る場合 (CDC only、Full load only の後の CDC、または **Re-snapshot every table instead**) に、引用符で囲んだ大文字小文字混在の名前のそのようなテーブルがキャプチャされていました: コネクタはそのテーブルのすべての行も読み、そのテーブルを publication に追加していました (後から作成したテーブルは、コネクタが次に再起動したとき)。そのテーブルに replica identity がない間、ソースのアプリケーションによるそのテーブルへの `UPDATE` と `DELETE` は失敗し、コネクタのデータベースユーザーがそのテーブルの所有者でなければ、代わりにソースコネクタが失敗していました。この以前のキャプチャは、同梱の Debezium 2.7.4 のコードから読み取ったもので、ライブでは確認していません。cdc-stack テンプレートに新しいパラメータ `ExactTableIncludeList` (既定は `false`) が加わり、`true` のとき各エントリの先頭に `(?-i)` を付けます。Start CDC はこれを、一度も開始していないスタックでだけ `true` に設定し、そのとき Start CDC のログは *The source connector captures exactly the selected tables, letter case included (ExactTableIncludeList): this stack has not been started before.* と示します。このバージョンが最初に開始した CDC スタックで、`lower_case_table_names` が 0 の Aurora MySQL 3 からと、CDC only の Aurora PostgreSQL 17 から、ECS Fargate 上で検証しました: Debezium は、選択したテーブルと名前が大文字小文字だけ異なる、選択していないテーブルをキャプチャせず、Kafka はそのテーブルのレコードを受け取らず、選択したテーブルはソースと一致しました。PostgreSQL では publication は選択したテーブルだけを保持し、主キーのないその大文字小文字違いのテーブルは、CDC のストリーミング中も `UPDATE` と `DELETE` を受け付け続けました。以前のバージョンが開始したスタックは以前の照合のままです: アップグレードの注意を参照してください。

### ドキュメント

- **マニュアルの [§6.2](docs/manual/ja/06-limitations.md#62-移行プロセスの制限) が、選択したテーブルと名前が大文字小文字だけ異なるテーブルもキャプチャするのはどの CDC スタックかを説明するようになりました。** それが MySQL と PostgreSQL で何を引き起こすか、そしてそのようなスタックは Delete CDC infrastructure するまでその動作を続けることも示します。英語・韓国語・日本語のいずれも同様です。

### アップグレードの注意

- **アプリスタック: イメージのみの更新で十分です。** `deploy/cloudformation.yaml` は既定のイメージ以外は変わらず、IAM の変更もありません。シンクプラグインも変わりません (v54)。cdc-stack テンプレートはイメージに含まれていて Start CDC がそれを送るため、CDC インフラの再デプロイは不要です。実行中のジョブは先に終えるか止めてください: タスクの置き換えでジョブは終了します。
- **以前のバージョンが開始した CDC スタックは、Delete CDC infrastructure するまで、選択した名前を大文字小文字を区別せずに照合し続けます。** 実行中のコネクタは更新されず、Stop CDC、Start CDC、Retry CDC もその照合を維持します。これが問題になるのは、選択していないテーブルの名前が、選択したテーブルの名前と大文字小文字だけ異なる場合だけです (MySQL では `lower_case_table_names` が 0 のとき、PostgreSQL ではソースコネクタがテーブルのスナップショットを自分で取る経路): PostgreSQL では、それまでの間、そのようなテーブルに主キーか `REPLICA IDENTITY FULL` を与えてください。Delete CDC infrastructure の後にもう一度デプロイしたスタックは正確にキャプチャしますが、古いスタックを削除すると、そのストリームの位置も削除されます ([§13.7](docs/manual/ja/13-excluding-tables-and-columns.md#137-後から除外設定を変更する) の「削除後に再び CDC を開始する」を参照)。
- **移行すべきものはなく、v0.1.580 に戻しても安全なのは、このバージョンがデプロイも開始もしていない CDC スタックだけです。** このバージョンの Deploy CDC infrastructure と Start CDC は、スタックに `ExactTableIncludeList` パラメータを与えますが、v0.1.580 以前のテンプレートはこのパラメータを宣言していないため、それらのバージョンからの Start CDC や Retry CDC はスタックの更新に失敗します (Stop CDC と Delete CDC infrastructure は引き続き動作します)。それ以外では、このバージョンは v0.1.580 と同じ Full Load の記録と保存済みのセッションを読み書きし、同じ設定を受け付けるため、どちらのバージョンも、もう一方が書き込んだものを読めます。

## v0.1.580

Fargate の性能測定スクリプトはソースのパスワードをタスクに送らなくなり、単一 EC2 ホストのガイドのシークレットのローテーションは新しいシークレットをどのコマンドラインにも載せなくなり、*Table names CDC cannot stream* の拒否は、名前に `.` を含むデータベースやスキーマのテーブルに Full load only でのコピーを勧めなくなりました。

### セキュリティ

- **`deploy/run_measure_on_fargate.sh` はソースのパスワードを測定タスクに送らなくなりました。** このスクリプトは `DB_PASSWORD` をコマンドラインに載せていたため、実行中にほかのローカルユーザーが `ps` で読めました。また、タスクの RunTask のオーバーライドにも入れていたため、タスクを参照できる人なら誰でも読めました。いまはタスクがソースの認証情報を Secrets Manager から自分で読みます: `DB_SECRET_ID` に、アプリのタスクロールが読める RDS 形式のシークレット (`username`、`password`)、たとえば `mysql-dsql-migrator/cdc/*` のシークレットを指定してください。未設定ならスタックの `SourceSecretArn` が使われ、どちらもなければ、スクリプトはタスクを開始する前にエラーで止まります。`DB_USER` の既定はシークレットのユーザー名になりました。`scripts/measure_performance.py` も `DB_PASSWORD` がなければ同じように `DB_SECRET_ID` を読むため、`.env` によるローカル実行は変わりません。以前のバージョンに渡したパスワードはそのタスクのオーバーライドとシェルの履歴に残っているので、どちらかが共有されていたならパスワードを変えてください。新しいコマンドは [第 12 章](docs/manual/ja/12-performance-test-results.md#測定の再現) にあります。
- **単一 EC2 ホストのガイドの自分のマシンでのシークレットのローテーションは、新しい cookie 署名シークレットを `aws secretsmanager put-secret-value --secret-string file:///dev/stdin` にパイプで渡すようになりました。** v0.1.579 のコマンドはその値を put-secret-value のコマンドラインに載せていたため、実行中にそのマシンのほかのプログラム (Linux では `ps` で、すべてのローカルユーザーのもの) が読めました。自分だけが使うマシンや AWS CloudShell でローテーションしたなら、ほかのユーザーには露出していません。共有のマシンでローテーションしたなら、新しいコマンドでもう一度ローテーションしてください ([デプロイガイド](deploy/DEPLOYMENT.ja.md#3-デプロイ)、英語・韓国語・日本語)。ホスト側のコマンドは変わりません。

### 修正

- **Full load + CDC のロード前の警告と *Table names CDC cannot stream* の拒否は、名前に `.` を含むデータベースやスキーマのテーブルに、Full load only でのコピーやロード後に選択を外す経路を勧めなくなりました。** そのようなテーブルはどのステップでもサポートされません (v0.1.579 の既知の問題の最後の文)。修飾名だけでは、そのようなテーブルとテーブル名の中に `.` を含むテーブルを区別できないため、拒否された名前に `.` が 2 つ以上あれば、拒否の文言は対処の前に一度だけ次を加えます: *A '.' inside a database or schema name is not supported at any step, so a table of such a database or schema cannot be copied in a Full load only migration either (Evaluation reports it Unsupported, DOTTED_SCHEMA_NAME): rename that database or schema at the source, or leave its tables out of the migration.* 警告の経路はいま *The Full Load can still load such a table (not one with a '.' inside its database or schema name)* と読み、マニュアルの [§6.2](docs/manual/ja/06-limitations.md#62-移行プロセスの制限) はその例外を経路より先に示します。変わったのは文言だけで、Deploy、Start、コネクタ、テンプレートの動作は変わりません。

### アップグレードの注意

- **アプリスタック: イメージのみの更新で十分です。** `deploy/cloudformation.yaml` は既定のイメージ以外は変わらず、IAM の変更もありません。シンクプラグインも変わらない (v54) ため、CDC インフラの再デプロイは不要です。実行中のジョブは先に終えるか止めてください: タスクの置き換えでジョブは終了します。
- **移行すべきものはなく、v0.1.579 に戻しても安全です。** このバージョンは v0.1.579 と同じ Full Load の記録と保存済みセッションを読み書きし、同じ設定を受け付けます。

## v0.1.579

単一の EC2 ホストでは、起動スクリプトが UI のクッキー署名シークレットを、ローカルユーザーなら誰でも読めたログに書き込まなくなり、状態ボリュームを、起動時のデバイス名の変更で壊れることのないファイルシステムの UUID で指定するようになりました。以前のテンプレートで起動したホストでは、デプロイガイドの新しい手順を手作業で行う必要があります。CDC はストリーミングできないテーブル名を事前に拒否するようになり (v0.1.578 の既知の問題)、Evaluation は名前に `.` を含むデータベースまたはスキーマのテーブルとビューを報告し、ECS Fargate のアプリスタックは 32 vCPU のタスクを受け付けるようになりました。

### セキュリティ

- **単一の EC2 ホストで、起動スクリプトが UI のクッキー署名シークレット (`DSQL_MIGRATOR_STORAGE_SECRET`) を `/var/log/dsql-migrator-userdata.log` に書き込まなくなりました。** スクリプトは実行する各コマンドをこのログにトレースする (`set -x`) ため、Secrets Manager からシークレットを読んだ行がその値とともにログに書き込まれ、このログはホストのローカルユーザーなら誰でも読めました。デプロイガイドは、初回起動の進捗を見る場所としてこのログを案内しています。単一 EC2 ホストのテンプレートは、以前のどのリビジョンでもこうなっていました。シークレットはトレースを止めて読むようになり、ログと、同じくシークレットを保持する `/etc/dsql-migrator.env` は、root だけが読める状態で作成されるようになりました (このファイルは以前、書き込まれた後にはじめて root だけが読めるようにしていました)。この修正は、シークレットをログとそのコピーに残さないためのものです: ホスト上のプロセスは、起動スクリプトと同じく、インスタンスのロールを通じて引き続きシークレットを読めます。ECS Fargate のアプリスタックは影響を受けません: ECS がシークレットをコンテナに注入します。
- **修正が届くのは、このテンプレートで起動したホストだけです。** 起動スクリプトはインスタンスが最初に起動したときにしか実行されず、ホストをそのまま残すスタック更新は、スクリプトを再び実行せずにホストを停止して起動し直します。以前に起動したホストでは `sudo grep -c STORAGE_SECRET= /var/log/dsql-migrator-userdata.log` が `1` を出力します: デプロイガイドの [単一 EC2 ホストのデプロイの節](deploy/DEPLOYMENT.ja.md#3-デプロイ) (英語・韓国語・日本語) にある新しい手順に従ってください。その行を削除してログを root だけが読めるようにし (何も再起動しません)、その後、進行中の移行がないとき (移行を始める前か、Cut over の後) に、自分のマシンか AWS CloudShell からシークレットに新しい値を設定し (`aws secretsmanager put-secret-value`。ホストのロールはシークレットを読むことしかできません)、ホストでその値を `/etc/dsql-migrator.env` に書き込んでアプリを再起動します。いずれもガイドにあるコマンドで行い、どのコマンドも値を表示しません。
- **シークレットのローテーションに伴う影響。** このシークレットは UI のセッションクッキーに署名するだけですが (データベースや AWS の認証情報ではありません)、ログやそのコピーを読んだ人は、シークレットが変わるまでそのクッキーを偽造できます。新しい値にすると、すべてのブラウザが新しいセッションで始まり、アプリが古いセッションに保存した進捗は復元されません: Evaluation のレポート、Schema Conversion の選択と DDL の編集、Data Migration の選択 (そのため、中断した Full Load は再開できません)、そして CDC と Cut over が記録した内容です。再起動すると、進行中の Full Load や Validation は停止します。移行済みのデータ、Aurora DSQL、デプロイ済みの CDC パイプラインには影響しません。

### 変更

- **ECS Fargate のアプリスタックが 32 vCPU のタスクを受け付けるようになりました:** `ContainerCpu` `32768` に `ContainerMemory` `61440`、`122880`、または `249856` MiB (60、120、または 244 GB) を組み合わせ、Linux プラットフォームバージョン 1.4.0 以降で動作します (サービスはすでにこれを使っています)。*Tables in parallel* の上限は引き続き 16 なので、16 vCPU を超えても、Full Load が同時にロードするテーブルや部分は増えません (32 vCPU のタスクはまだデプロイも測定もしていません)。既定は `512` / `1024` のままで、デプロイガイドの [タスクのサイジング](deploy/DEPLOYMENT.ja.md#タスクのサイジング--containercpu--containermemory) の表に新しいサイズを載せました。

### 修正

- **Deploy CDC infrastructure、Start CDC、Retry CDC は、何かをアップロードまたは作成する前に、CDC がストリーミングできない名前のキャプチャ対象テーブルを拒否するようになりました** (*Table names CDC cannot stream*。テーブルを示します)。これにより、v0.1.578 の既知の問題は事前の拒否に変わります。Full load + CDC では、Full Load ステップがロードの前に警告しますが、ロードは止めません。また、拒否は Start を送信する前に行われるため、テーブル集合が固定されることはありません。そのようなテーブルは CDC パイプラインから外し (そのまま Aurora DSQL に残り、CDC と Validation はスキップします)、書き込みが止まってから Full load only の移行でコピーするか、移行する前にソースで名前を変更してください。Full load + CDC では、そのテーブルをロードしてから、CDC を開始する前に選択を外すこともできます ([第 13 章](docs/manual/ja/13-excluding-tables-and-columns.md#full-load-後にテーブル集合を変更する-full-load--cdc))。ただし、名前に `.` を含むデータベースまたはスキーマのテーブルは除きます (既知の問題を参照)。拒否される名前は次の 3 種類です ([§6.2](docs/manual/ja/06-limitations.md#62-移行プロセスの制限)):
  - ASCII の英字、数字、`.`、`_`、`-` 以外の文字 (`$`、空白、`%`、`:`、カンマ、日本語などの非 ASCII 文字) を含む、データベース (MySQL)、スキーマ (PostgreSQL)、またはテーブルの名前。Kafka はテーブルのトピック名にそのような文字を許しません。以前は、インフラをデプロイした後に Start CDC が失敗し (Lambda のシード経路では Start がロールバックされ、External の経路では約 2 分のリトライの後に、原因を VPC、セキュリティグループ、または IAM とするエラーになりました)、カンマを含む名前や、末尾に空白文字がある PostgreSQL のテーブル名では失敗せず、CDC は開始したものの、そのテーブルを一度もストリーミングしませんでした (コードから読み取ったもので、ライブではテストしていません)。
  - それらの名前の中の `.`。v0.1.578 の既知の問題は、これを CDC が受け付ける文字に数えていました: Kafka はそのトピックを受け付けますが、CDC のシンクは修飾された名前のすべての `.` を、データベースまたはスキーマとテーブルの間の `.` として読むため、そのようなテーブルへの変更はそれぞれ失敗するか別のテーブルに書き込まれ、削除が別のテーブルの同じキーの行を削除することがありました (`public."public.orders"` での削除が、`public.orders` から同じキーの行を削除しました。シンクのコードから読み取ったもので、ライブではテストしていません)。
  - `app.v2_users` と `app_v2.users` のように、名前が `.` と `_` の違いだけのキャプチャ対象テーブル 2 つ: Kafka は 2 つ目のトピックを拒否するため、インフラをデプロイした後に Start CDC が失敗していました。どちらか一方だけをキャプチャしてください。
- **拒否のメッセージは、表示されない文字をコードポイントで書くようになりました**。たとえば空白は `<U+0020>`、ゼロ幅スペースは `<U+200B>` と書きます (空白類の文字、制御文字または書式文字、未割り当てまたは私用のコードポイント)。そのため、名前の末尾にある空白や、名前に含まれるタブが見えるようになります。
- **単一の EC2 ホストで、`/etc/fstab` が状態ボリュームを NVMe のデバイス名ではなくファイルシステムの UUID で指定し、アプリのサービスがそのマウントを必須とするようになりました** (`RequiresMountsFor`)。NVMe のデバイス名は起動時にデバイスが応答した順に付くため、インスタンスを起動するたびに変わることがあります: そのような起動の後、その行は別のデバイスを指してボリュームがマウントされず (`nofail` によってホストは起動しました)、アプリは状態を開けずに 5 秒ごとに再起動していました (テンプレートとコードから読み取ったもので、ライブでは確認していません)。今はホストは引き続き起動しますが、アプリはボリュームなしでは起動しません。これが届くのはこのテンプレートで起動したホストだけです: アップグレードの注意を参照してください。
- **Evaluation は、名前に `.` を含む MySQL のデータベースまたは PostgreSQL のスキーマにあるテーブルとビューを、それぞれ Unsupported (`DOTTED_SCHEMA_NAME`) として報告するようになりました**。以前は、ほかの検出結果が当てはまらない限り Automatic と判定していました ([§2.4](docs/manual/ja/02-evaluation-and-schema-conversion.md#24-検出結果リファレンス))。すべてのステップが修飾された名前の最初の `.` を区切りとみなすため、データベース `my.db` のテーブル `orders` はデータベース `my` のテーブル `db.orders` とみなされ、移行できません。検出結果は、MySQL ではデータベースの名前を変更する方法 (新しいデータベースを作成し、各テーブルのトリガーを先に削除してから `RENAME TABLE` でテーブルをそこに移し、そのビューとトリガーをそこで作り直します) を、PostgreSQL ではスキーマの名前を変更する方法 (`ALTER SCHEMA … RENAME TO …`) を示し、あるいはそのテーブルとビューを対象から外すよう伝えます。テーブル名だけに含まれる `.` はフラグ付けされません: Full Load はそのようなテーブルをロードし、CDC はそれを拒否します (上記)。この検出結果は Step 1 のカタログの読み取りから得られるため、復元したセッションや同じソースの再読み取りでは、Step 1 がフラグ付けしたテーブルとビューに残り、その後に追加したテーブルは Step 1 を再実行したときにフラグ付けされます。
- **External のシード経路 (PostgreSQL のすべての Start CDC と、単一の EC2 ホストの MySQL) では、Kafka が CDC のトピックの作成を拒否すると、Start CDC と Retry CDC がすぐに失敗するようになりました**。エラーはトピックと対処を示します: *Delete CDC infrastructure and deploy it again (its new cluster has no old topics)*。上記の名前は事前に拒否されるため、残るのは、以前の Start CDC がクラスターに残したトピックとの違いが `.` と `_` だけのトピックです。たとえば Start over の前に使っていたテーブル集合のトピックで、Start over は既定で CDC インフラを残します。以前は約 2 分のリトライの後にエラーになり、その原因を VPC、セキュリティグループ、または IAM としていました。`cdc-external` extra がない場合もすぐに失敗し、どちらの場合もコネクタは作成されません。Lambda のシード経路 (ECS Fargate またはローカルで実行する MySQL) では、そのような Start は引き続きロールバックされ、CloudWatch のログを指す案内だけが示されます。
- **Settings → Activity log のミラーの名前が、アプリの stdout の行き先を示すようになりました:** 単一の EC2 ホストでは *Mirror to the system journal* (journald、`journalctl -u dsql-migrator`)、ローカルでの実行では *Mirror to the console*、ECS では以前どおり *Mirror to CloudWatch Logs* です。以前は EC2 ホストでも *Mirror to CloudWatch Logs* と表示され、その通知、*Log level* の説明、*Download* のツールチップは CloudWatch Logs と ECS のタスクストレージを示していましたが、EC2 ホストでは systemd がサービスの stdout を journald に渡します。ECS 以外では、ミラーを無効にしたことを WARNING ではなく INFO で記録するようになりました。ログファイルはその場所に残るためです。ホストは初回起動時のコードで動くため、以前に起動したホストは古い表示のままです。
- **Full Load が部分に分けて読んだテーブルを 2 つ以上示す拒否のメッセージは、*so they cannot be deselected* と書くようになりました** (以前は *so them cannot be deselected*)。

### 既知の問題

- **データベース (MySQL) またはスキーマ (PostgreSQL) の名前の中の `.` は、どのステップでもサポートされません。** ツールは修飾された名前の最初の `.` を区切りとみなすため、Schema Conversion、Full Load、Validation は、そのテーブルとビューの名前を誤った位置で分割し (CDC はそれらを拒否します)、データベースの数など、Evaluation のデータベース単位の注記は `my.db` を `my` とみなします。Evaluation はそれらのテーブルとビューをそれぞれ報告するようになりました (`DOTTED_SCHEMA_NAME`): ソースでデータベースまたはスキーマの名前を変更するか、それらを移行の対象から外してください。Full load + CDC のロードの前に表示される *Table names CDC cannot stream* の警告は、Full Load がそのようなテーブルをロードできると引き続き示していますが、実際にはロードできません。

### ドキュメント

- **デプロイガイドの [単一 EC2 ホストのデプロイの節](deploy/DEPLOYMENT.ja.md#3-デプロイ) が、ホストは設定とコードを初回起動時にしか取り込まないことを説明するようになりました。** `AppPort`、`EnableActivityLogCloudWatch`、`BedrockModelId`、`BedrockRegion`、`SourceSecretArn`、`DsqlClusterArn` を変えるスタック更新は、その変更を適用しないままホストを再起動します: ガイドにあるコマンドで、ファイルを開かずに `/etc/dsql-migrator.env` のそのパラメータの行を置き換えてから (このファイルにはクッキー署名シークレットも入っているため、エディタや `cat` で開くとシークレットが画面に表示され、Session Manager がセッションログを残していればログにも残ります)、サービスを再起動してください。`SourceMode`、`SourceS3Uri`、`SourceRepoUrl`、`SourceRepoRef` は初回起動の後に変えても何も変わらず、`StateVolumeSizeGiB` を大きくした場合は `sudo xfs_growfs /var/lib/dsql-migrator` が必要です。また、AWS が新しい Amazon Linux 2023 イメージを公開すると、それ以降のどの更新でもインスタンスが置き換えられますが、これはテストしていません: 先に変更セットを確認してください。ガイドの単一 EC2 ホストのパラメータの表は `EnableActivityLogCloudWatch` を説明するようになり (そのミラーの出力先は、このホストでは CloudWatch ではなく journald です)、韓国語と日本語のガイドにあるこのホストのスタック名の警告と AI プロンプトは、英語のガイドと同じく `dsql-cdc-` と `mysql-dsql-cdc-` の両方を示すようになりました。
- **README とマニュアルの第 3 章、第 7 章、第 11 章、第 12 章が、*Tables in parallel* をタスクの vCPU 数 (上限の 16 まで) に設定するよう説明するようになりました** (16 を超える `DSQL_MIGRATOR_FULL_LOAD_TABLE_PARALLELISM` は拒否され、アプリは起動しません)。また第 3 章は、Full Load がタスクのすべての vCPU ではなく、最大 16 個の vCPU を使えると説明します。[パフォーマンスの付録](docs/manual/ja/12-performance-test-results.md) はその実行を、最大のタスクとは呼ばずに *16 vCPU での実行* と呼ぶようになり、デプロイガイドの `ContainerCpu` の行とサイジングの推奨も同じ上限を示します。CloudFormation の `ContainerMemory` の説明は、ガイドと同じく、Fargate が `ContainerCpu` `256` (512 MiB、1 GB、2 GB) と `32768` に組み合わせるメモリも示すようになりました。
- **マニュアルの [§6.2](docs/manual/ja/06-limitations.md#62-移行プロセスの制限) と [§13.7](docs/manual/ja/13-excluding-tables-and-columns.md#137-後から除外設定を変更する) が、CDC が拒否するテーブル名とその対処を説明し、[§2.4](docs/manual/ja/02-evaluation-and-schema-conversion.md#24-検出結果リファレンス) が `DOTTED_SCHEMA_NAME` を一覧するようになりました。** README の `DSQL_MIGRATOR_ACTIVITY_LOG_STDOUT` の行とマニュアルの第 7 章は、ECS と EC2 ホストそれぞれのミラーの切り替えの名前を示し、README は環境変数の表を、完全なリファレンスではなく主な環境変数と呼ぶようになりました。英語・韓国語・日本語のいずれも同様です。

### アップグレードの注意

- **アプリスタック (ECS Fargate): イメージのみの更新で十分です。** `deploy/cloudformation.yaml` は `ContainerCpu` パラメータの許可値と、`ContainerCpu` と `ContainerMemory` の説明 (と既定のイメージ) だけが変わり、IAM の変更はありません。シンクプラグインも変わらない (v54) ため、CDC インフラの再デプロイは不要です。実行中のジョブは先に終えるか止めてください: タスクの置き換えでジョブは終了します。
- **32 vCPU のタスクには、このテンプレートでのスタック更新が必要です。** `ContainerCpu` を `32768` に、`ContainerMemory` を `61440`、`122880`、`249856` のいずれかに、同じ更新で設定してください: 以前のテンプレートは `32768` を拒否し、Fargate が実行しない組み合わせでは、タスク定義の登録時に更新が失敗します。
- **単一の EC2 ホスト: スタック更新ではこのリリースの修正は適用されないため、以前に起動したホストではガイドのコマンドを実行してください。** スタックをこのテンプレートに更新すると、ホストは (起動スクリプトが変わったため) 停止して起動し直しますが、スクリプトは再び実行されないため、ホストは初回起動時の設定とコードのままです: シークレットの修正もボリュームの修正もそのホストには届かず、このリリースのアプリの変更が届くのも、このリリースで起動したホストだけです。AWS が新しい Amazon Linux 2023 イメージを公開した後は、更新は代わりにホストを置き換えますが、これはテストしていません。以前に起動したホストでは、ホストが次に停止して起動する前に (更新でそうなります) 状態ボリュームを UUID で指定し、その後、起動ログからシークレットを削除して、進行中の移行がないときにシークレットをローテーションしてください ([単一 EC2 ホストのデプロイの節](deploy/DEPLOYMENT.ja.md#3-デプロイ))。
- **CDC が今回から拒否する名前をキャプチャしている CDC パイプラインは、次の Start CDC または Retry CDC で拒否されます。** 以前のバージョンが開始したパイプラインは動き続けます (何もそれを止めません) が、テーブル集合は固定されているため、対処は Start over です (CDC only では、Delete CDC infrastructure し、そのテーブルの選択を外して、もう一度デプロイします)。これには、CDC が一度もストリーミングしなかった、カンマを含むキャプチャ対象の名前と末尾に空白文字がある PostgreSQL のテーブル名、そして中に `.` を含む名前が当てはまります。中に `.` を含む名前では、Start over するまで、削除によって、名前の最後の 2 つの部分が指すテーブル (`public."public.orders"` なら `public.orders`) の同じキーの行が削除されることがあり、デッドレターが誤ったテーブルを示すことがあります: そのテーブルを Validation で比較してください。最初の Start CDC がそのような名前で失敗した Full load + CDC の移行も、テーブル集合は固定されたままです: Start over してください。
- **`DOTTED_SCHEMA_NAME` を得るには Evaluation を再実行してください。** この検出結果は Step 1 のカタログの読み取りから得られるため、以前のバージョンが保存したセッションは、Evaluation を再実行するまで、そのようなデータベースまたはスキーマのテーブルとビューを以前と同じように判定します。
- **移行が必要なものはなく、その検出結果を除けば、v0.1.578 に戻しても安全です。** このバージョンは v0.1.578 と同じ Full Load の記録と保存済みのセッションを読み書きし、同じ設定を受け付けるため、どちらのバージョンも、もう一方が書き込んだものを読めます。v0.1.578 は復元した Evaluation のレポートを `DOTTED_SCHEMA_NAME` なしで判定し直すため、そこでは、この検出結果が付いていたテーブルとビューは、ほかの検出結果が当てはまらない限り再び Automatic になり、次に保存したときにこの検出結果は失われます: もう一度このバージョンに上げた後は、Evaluation を再実行してください。v0.1.577 以前から上げる場合は、v0.1.578 のアップグレードの注意も当てはまります。

## v0.1.578

Full Load はキー範囲あたりの進行中のバッチを減らし、これによって 80M 行のテーブルを同じ rows/s のまま、Aurora DSQL のコミットレイテンシとコンピュートコストを約半分にしてロードしました。また、MySQL のリーダーが行あたりに使う CPU は約 3 分の 1 減りました。Validation は `%` を含む名前を扱えるようになり (v0.1.577 の既知の問題)、`:` を含む名前は書かれたとおりにソースに届くようになり、MySQL 8.0 以降では推定行数を、既定で 1 日保持されるキャッシュではなく InnoDB から読むようになりました。

### 変更

- **進行中のバッチ数を、キー範囲あたり 4 ではなく 2 に制限し、*Batches per table* のほうが小さくない限り、テーブルまたは部分あたり最低 4 を保つようになりました**。上限は引き続き、テーブルまたは部分ごとに *Batches per table*、実行あたり 128 です。k ≥ 2 個のキー範囲で読むテーブルまたは部分の進行中のバッチは 4k ではなく最大 2k になり、1 つのキー範囲で読むものは以前どおり最大 4 です: 既定の *Batches per table* 8 では、キー範囲が 2 つまたは 3 つなら 8 ではなく 4 または 6 になり、1 つ、または 4 つ以上なら、それぞれ 4 または 8 のままです。*Batches per table* 32 で *Tables in parallel* が既定の 4 なら、キー範囲 4 つでは 16 ではなく 8、8 つでは 32 ではなく 16 になります。*Batches per table* が 1–3 なら以前どおりその数を保ち、進行中のバッチが減るところでは、実行が保持する Aurora DSQL の接続も減ります。16 vCPU / 120 GB の ECS Fargate タスク 1 つで、ソースが `db.r8g.16xlarge` の Aurora PostgreSQL 17、*Tables in parallel* が 16、*Batches per table* が 8 のときの実測では、31–32 個のキー範囲に分けてプロセスごとに 2 つずつ読んだ 80M 行のテーブルは、キー範囲あたり 2 のとき (2 回の実行で 150,400 と 152,700) も 4 のとき (150,000) と同じ約 150,000 rows/s でロードされ、2 のときは Aurora DSQL の平均コミットレイテンシ (1.4–1.6 秒対 2.8 秒) と `ComputeDPU` が約半分、行あたりの `TotalDPU` が約 5% 低く、どの実行でも OCC の競合はありませんでした ([§7.5](docs/manual/ja/07-performance-and-tuning.md#75-ライブインフラでの実測--71-と-72-の裏付け))。Settings → Full Load の通知は *Batches in flight are capped at 2 per key range (never fewer than 4 per table or part unless Batches per table is lower) and 128 per run* になり (以前は *Batches in flight are capped at 4 per key range and 128 per run*)、*Batches per table* の説明は *Row batches in flight: at most this many per table or part (within that, up to 2 per key range it is read in, never fewer than 4 unless this setting is lower), each on its own Aurora DSQL connection.* になりました。
- **一般的なテーブルで、MySQL の Full Load のリーダーが行あたりに使う CPU が約 3 分の 1 減りました**。リーダーは各ページの行を位置で変換し、よく使われる値の型には直接の経路を使います。ローカルで読み取り経路の CPU だけを測ったベンチマーク (PyMySQL がデコードした 11 列のテーブルの 100,000 行、7 回の中央値) では、1 行にかかる時間が 16.5 マイクロ秒から 10.9 マイクロ秒になりました。MySQL の Full Load は同時にロードするテーブルごとに約 1 コアを使い続けるため、CPU バウンドのロードは読み取りが速くなりますが、ドライバー自身のデコードと書き込みは変わらないため、開始から終了までで見た差はそれより小さくなります。書き込む行は変わりません。PostgreSQL ソースの行も同じ位置による経路を通ります (マイクロベンチマークでは、ツール自身の行あたりのコストが 2.1 マイクロ秒から 0.8 マイクロ秒に下がりました) が、PostgreSQL の Full Load はタスクの CPU ではなく Aurora DSQL に律速されます。

### 修正

- **MySQL 8.0 以降 (Aurora MySQL 3) では、ツールが読む推定行数を、MySQL がキャッシュするコピー (既定で 1 日、`information_schema_stats_expiry`) ではなく、InnoDB の統計から読むようになりました:** 対象は、Full Load の開始位置でのテーブルごとの行数、明示的な *Reader shards per large table* の値が `DSQL_MIGRATOR_FULL_LOAD_SHARD_MIN_ROWS` と比べる推定値、**Refresh source/target counts** (CDC モニターの *Source rows (est.)*)、そして Full Load の前に CDC インフラをデプロイした場合に、CDC のデプロイがトピックのパーティション数を決めるために読むテーブルごとのサイズです。以前は、そのコピーが取られた後に大きくなったテーブルは古い推定値のままでした: 自動の Reader shards では、今は 5,000,000 行を超えるテーブルを 1 つの区間で読み、その開始が遅れることがあり、明示的な値ではテーブルが分割されないままになることがあり、CDC のデプロイではそのテーブルにパーティションが 1 つだけ割り当てられ、1 つのシンクタスクでストリーミングされることがありました。その後に行を削除 (purge) したテーブルは、Refresh の後に *rows missing* と表示されることがありました。*Source rows (est.)* の列ヘッダーのツールチップも、そのことを説明しています。ツールは、それらの短いセッションのそれぞれで `SET SESSION information_schema_stats_expiry = 0` を 1 回送ります。権限は不要で、サーバーの設定には触れず、行は読みません。MySQL 5.7 (Aurora MySQL 2) と PostgreSQL には何も送らず、サーバーがその SET を拒否した場合は、以前どおりキャッシュされた推定値を使います ([§3.8](docs/manual/ja/03-full-load.md#38-並列ロード)、[§7.2](docs/manual/ja/07-performance-and-tuning.md#72-並列度のチューニング))。
- **名前に `%` を含むテーブル、列、キーを、Validation が扱えるようになりました**。これで v0.1.577 の既知の問題が解消されます。Aurora DSQL では、最初のページより後のすべてのページ (行数と reconcile のページ、CHECKSUM のページ、外部キーの孤立行のカウント。Validation でも Cut over でも) が、そのような名前の `%` をプレースホルダーとして読んでいました: `pct%off` と `a%sb` ではテーブルが失敗し、`x%%y` は `x%y` として送られていました。PostgreSQL ソースでは、最初のページも含めてすべての読み取りがそうでした。そのような名前は書かれたとおりにデータベースに届くようになり、それ以外のすべての名前のステートメントは変わりません。
- **名前の中の空白、記号、バックスラッシュの後、または名前の先頭に `:` があるテーブル、列、キー (`a :b`、`:b`、`a\:b`) が、書かれたとおりにソースに届くようになりました。** そのような名前を含む、ツールのすべてのステートメントが、その `:` をパラメータとして読んでいました: ステートメントが失敗するか (*A value is required for bind parameter 'b'*)、別のものを指していました (`:last` には読み取りのカーソルの値が入り、`a\:b` は `a:b` として送られていました)。そのため、そのようなテーブルの MySQL や PostgreSQL からの Full Load は失敗し、MySQL ソースでのその Validation と、そのテーブルに対する PostgreSQL の CDC のソース側の準備 (Full load + CDC の実行が作成するパブリケーション、後からテーブルをそこに追加すること、`REPLICA IDENTITY FULL`) も失敗していました。CDC モニターではそのテーブルのソースの high-water キーが空のままで、前提条件 *No value exceeds the Aurora DSQL per-value limit for its type* は未確定になっていました。Evaluation は、そのような名前の PostgreSQL のシーケンスのうち、作成またはリセットされてから一度も値を取り出していないものの次の値を読めず (その `CREATE SEQUENCE` にはプレースホルダーが残っていました)、そのような名前の有効な MySQL のロールがあると、ユーザーが一覧できないトリガー・イベント・ルーチンについて項目を出していませんでした。この前提条件は、名前にバッククォート (MySQL) や二重引用符 (PostgreSQL) を含むテーブルや列も計測するようになりました。以前はそれらを未確定のままにしていました。それ以外のすべての名前のステートメントは変わりません。

### 既知の問題

- **データベース (MySQL)、スキーマ (PostgreSQL)、またはテーブルの名前に ASCII の英字、数字、`.`、`_`、`-` 以外の文字 (`$`、空白、`%`、`:`、日本語などの非 ASCII 文字など) を含むテーブルは、CDC でストリーミングできません**。ツールはテーブルの Kafka トピックの名前をその名前から作りますが、Kafka はその名前を拒否するため、Start CDC が失敗します。そのようなテーブルは Start CDC の前に選択を外し (ロードされたまま Aurora DSQL に残り、CDC と Validation はスキップします)、書き込みが止まってから Full load only の移行でもう一度コピーするか、移行の前にソースで名前を変更してください。

### スクリプト

- **`scripts/measure_performance.py full-load --range-in-flight N` は、キー範囲あたりの上限だけを置き換えるようになりました** (このオプションが設定する `DSQL_MIGRATOR_FULL_LOAD_RANGE_IN_FLIGHT` 変数も同様です): `--batch-parallelism` のほうが小さくない限り、テーブルまたは部分は引き続き進行中のバッチを最低 4 に保つため、`--range-in-flight 1` では、1 つのキー範囲で読むテーブルの進行中のバッチが、以前の 1 ではなく 4 になります。指定しない場合はローダーの 2 です (使い方の説明にある A/B の例は `4` を設定するようになりました)。実行のログの行は適用された下限を示し、レポートの `in_flight` には `unit_floor` が加わりました。

### ドキュメント

- **README の `DSQL_MIGRATOR_FULL_LOAD_BATCH_PARALLELISM` の行、マニュアルの第 7 章、FAQ Q10 が、新しい進行中のバッチの上限を示すようになりました**。80M 行での実測は [§7.5](docs/manual/ja/07-performance-and-tuning.md#75-ライブインフラでの実測--71-と-72-の裏付け) にあります。[FAQ Q10](docs/manual/ja/11-customer-faq.md#b-full-load一括コピー) は、範囲外の値や整数でない値は無視されずに拒否されること、変更した環境変数は再起動 (Fargate では再デプロイ) の後にはじめて反映されること、Settings → Full Load での変更は再起動なしで次の実行に反映されることを説明するようになりました。マニュアルの §3.8 と §7.2 は、MySQL 8.0 以降ではキー範囲の分割と CDC のパーティションのサイジングに使う推定値を InnoDB から読むことを説明します。英語・韓国語・日本語のいずれも同様です。
- **デプロイ:** CloudFormation の `ContainerMemory` の説明に、`ContainerCpu` 8192 (4 GB 刻みで 16–60 GB) と 16384 (8 GB 刻みで 32–120 GB) で Fargate が許可するメモリも記載しました。デプロイガイドの [パラメータリファレンス](deploy/DEPLOYMENT.ja.md#パラメータリファレンス) (英語・韓国語・日本語) が `EnableActivityLogCloudWatch` を説明するようになり、その `ContainerMemory` の行は、テンプレートやサイジングの推奨と同じく、大きな `TEXT`/`BLOB` の値や並列度を上げる場合に 8192 MiB 以上を推奨します (以前は 4096)。
- **README の環境変数リファレンスが、そこに載っている変数のうち、Settings で実行時に調整できる 5 つを名前で示すようになりました** (以前は 4 つと書いていました)。英語・韓国語・日本語のいずれも同様です。また、`docs/README.md` は、クローンに含まれない開発者向けのフォルダーにリンクしなくなりました。

### アップグレードの注意

- **アプリスタック: イメージのみの更新で十分です。** `deploy/cloudformation.yaml` は `ContainerMemory` パラメータの説明 (と既定のイメージ) だけが変わり、IAM の変更はありません。シンクプラグインも変わらない (v54) ため、CDC インフラの再デプロイは不要です。実行中のジョブは先に終えるか止めてください: タスクの置き換えでジョブは終了します。
- **移行が必要なものはなく、v0.1.577 に戻しても安全です。** このバージョンは v0.1.577 と同じ Full Load の記録と保存済みのセッションを読み書きし、同じ設定を受け付けるため、どちらのバージョンも、もう一方が書き込んだものを読めます。v0.1.576 以前から上げる場合は、v0.1.577 のアップグレードの注意も当てはまります。

## v0.1.577

Full Load は、既定で大きなテーブルを主キーの区間に分けて読み書きし、進行中のバッチ数をそれ以上増やしても Aurora DSQL が速くならないところで制限し、Drop & reload するテーブルの二次インデックスを行より先に作成するようになりました。16 vCPU / 120 GB の ECS Fargate タスク 1 つで、ソースが `db.r8g.16xlarge` の Aurora MySQL と Aurora PostgreSQL、*Tables in parallel* が 16 (それ以外の設定はすべて既定) のとき、20M 行のテーブル 16 個は PostgreSQL から全体で約 336,000 rows/s、MySQL から約 193,000 rows/s (MySQL ではタスクの 16 vCPU が上限でした) でロードされ、150M 行の PostgreSQL テーブル 1 つは約 205,000 rows/s でロードされました。これは Aurora DSQL が 1 つのキー範囲で受け付ける約 20,000 rows/s の約 10 倍です ([§7.5](docs/manual/ja/07-performance-and-tuning.md#75-ライブインフラでの実測--71-と-72-の裏付け))。新しい既定によって再実行の動作が変わり、このバージョンが書き込む Full Load の記録の一部は以前のバージョンでは読めません: アップグレードの注意を読んでください。

### 変更

- **大きなテーブルを、既定で主キーの区間に分けて読み書きするようになりました。** *Reader shards per large table* (Settings → Full Load、`DSQL_MIGRATOR_FULL_LOAD_READER_SHARDS`) の既定は `0` (自動) になりました (以前は `1` で無効)。*Tables in parallel* が 1 より大きいとき、推定 5,000,000 行以上 (シャードの最小行数のほうが大きければその行数以上) で先頭の主キー列が整数のテーブルは、2,500,000 行ごとに 1 区間、最大 32 区間に分割されます (10M 行なら 4 区間)。区間の数は開始位置でのスキャン不要の推定値から決まり、分割のためにソースを追加で読むのはその列の `MIN` と `MAX` だけです。`1` は分割を無効にし、`2`–`32` (上限は 8 でした) はちょうどその数の区間になり、その値がそのまま使われるようになりました: 32 ÷ *Tables in parallel* という上限はなくなりました ([§3.8](docs/manual/ja/03-full-load.md#38-並列ロード))。
- **MySQL: 区間に分けたテーブルは、1 つのリーダーセッションが 1 つのスナップショットから読みます**。Full load only でも Full load + CDC でも、各区間を 1 ページずつ順番に読みます。ソース接続とワーカープロセスはテーブルごとに 1 つで、接続が切れると新しいスナップショットからテーブル全体を読み直し、部分に分けて読んだという印も付かないため、そのテーブルのチェックを外すことも、Full load only に切り替えることも、より後の CDC の開始位置から開始することも引き続きできます。2 以上を明示的に指定したときも、別々のスナップショットを使えないところでは同じように読みます。たとえば Full load only、binlog のファイルと位置のない開始位置、先頭のキー列を含まない一意キーを持つテーブルで、以前はそのようなテーブルをリーダー 1 つでキー範囲全体にわたって読んでいました。binlog の開始位置からの Full load + CDC での、別々のスナップショットで読む部分は変わりません。150M 行のテーブルでの実測では、1 セッションで定常約 55,500 rows/s (1 コアを使い切りました)、別々のスナップショットで読む 16 部分で全体約 164,000 rows/s でした。
- **PostgreSQL: 区間に分けたテーブルは、実行全体の推定行数に占めるそのテーブルの割合に応じた数のワーカープロセスが読みます** (区間の数と *Tables in parallel* が上限です)。各プロセスは 1 つの共有スナップショットから連続する区間のひとまとまりを読むため、複数の大きなテーブルが並行してロードされます (以前は明示的な値で区間ごとに 1 プロセスを使っていたため、1 つのテーブルがプール全体を占めることがありました)。プロセスが 1 つだけ割り当てられたテーブルは、自身のスナップショットから 1 つのセッションで区間を読みます。共有スナップショットを保持するセッションには、ソースの `idle_in_transaction_session_timeout` の 3 分の 1 ごと (5–60 秒。0 か読み取れない場合は 60 秒) に ping を送るため、1 分未満の上限でも ping の間にスナップショットが終わることはなくなりました。また、このセッションは実行の終わりではなく、そのスナップショットを読む最後のプロセスが戻った時点で閉じます。
- **進行中のバッチ数を、キー範囲あたり 4、実行あたり 128 に制限するようになりました** (加えて、テーブルまたは部分ごとに *Batches per table* までです)。10M 行のテーブルでの実測では、主キー順の流れ 1 つは進行中のバッチが 8 でも 32 でも約 20,000 rows/s で、進行中のバッチを増やしても、同じ rows/s のまま Aurora DSQL のコミットレイテンシ (8 で 0.7 秒、32 で 3 秒) とコンピュートコスト (`ComputeDPU`、約 4 倍) が上がるだけでした。そのため、1 つのキー範囲で読むテーブルの進行中のバッチは 8 ではなく 4 になり (そのようなテーブルでは、4 より大きい *Batches per table* は何も変えません)、実行が使う Aurora DSQL の接続は、多くても進行中のバッチ数に、実行中のテーブルまたは部分ごとに 1 つを足した数になります。Settings → Full Load の通知は *Batches in flight are capped at 4 per key range and 128 per run* になり (以前は *Connections ≈ tables in parallel × batches per table*)、*Tables in parallel*、*Batches per table*、*Reader shards per large table* の説明も同じ内容になりました。競合のリトライを使い切った後のヒントは、下げる設定の名前を示します (*Lower Tables in parallel or Batches per table and re-run*)。
- **読む行数の多いテーブル (またはテーブルの部分) から先に開始するようになりました** (*Tables in parallel* が 1 より大きい場合)。順序は開始位置でのスキャン不要の推定値で決まり、推定値のないテーブルが最初になり、区間に分けたテーブルはその部分あたりの行数で並びます。大きなテーブルが遅れて始まることはなくなりました (以前は、遅れて始まった大きなテーブルが最後に 1 つだけでロードされ、その間ほかのスロットは空いていました)。一度も ANALYZE されていない PostgreSQL のテーブル (ソースへのバルクロードの直後によくあります) は、そのファイルからサイズを求めます。これはカタログを 1 回読むだけで、テーブルへの権限は必要なく、ロックを待つのは最大 5 秒です。
- **テーブルのワーカーが使う CPU とメモリが大きく減りました。** 各バルク INSERT はバッチの形ごとに 1 回だけレンダリングされ、以前と同じバイトと値で送られます (マイクロベンチマークでは、2,000–3,000 行のバッチのレンダリングに使う CPU が 22–29 分の 1 になりました)。また、ローダーの接続は以前のステートメントのコピーを保持しなくなりました (100 バッチ後には接続あたり約 27 MiB になっていました)。
- **競合のリトライと、拒否された行を取り分ける分割は、同じ Aurora DSQL の接続で行うようになりました。** OCC の競合 (`40001`) やデータ・制約のエラーに当たったバッチは、新しい接続ではなく同じ接続でリトライまたは分割されます。新しい接続はそれぞれ TLS ハンドシェイクと認証を伴います (2,000 行のバッチに拒否される行が 1 つあると、新しい接続を 11–12 個開いていました)。切断された接続、期限切れのトークン、`XX000`、セッションを終わらせた可能性のあるエラーでは引き続き新しい接続を使い、どのエラーを何回リトライするかは変わりません。
- **ツールの Aurora DSQL の接続は、各プロセスで、アイデンティティとクラスターの組ごとに 1 つの IAM トークンを共有するようになりました**。トークンは接続ごとではなく 1 回だけ発行されます (同時に 32 回接続すると 32 個のトークンを発行していました)。トークンは、15 分の有効期限の 1 分前 (ホストがスリープした後に備えて壁時計でも判定します) か、Aurora DSQL が拒否した時点で置き換えられるため、認証情報を直した後の接続には新しい認証情報が使われます。
- **Drop & reload は、ロードの前にすべてのテーブルを 1 つの Aurora DSQL の接続で作り直すようになりました** (*Tables in parallel* が 1 より大きい場合。以前はテーブルごとに接続を 2 つ開き、それぞれが自身のトークンを使っていました)。テーブルまたは部分が *Tables in parallel* より多い場合、残りは 0.15 秒間隔ではなく一度にキューに入るため (1,000 個では 150 秒かかっていました)、最初の結果が早く表示されます。
- **MySQL: Full Load のリーダーセッションが `net_write_timeout = 600` を設定するようになりました**。CDC のカタログの読み取りも同様です。そのため、Aurora DSQL が遅い間にページの途中で止まったリーダーを、ソースは 60 秒で切断せずに最大 10 分待ちます。以前は切断の後、そのテーブルを先頭から読み直していました (部分に分けて読んだテーブルは失敗していました)。DBA にはそれらのセッションでこの値が見え、パラメータグループの値がそれより大きい場合も、それらのセッションでは 600 に下がります。
- **アクティビティログが、区間に分けた各テーブルの読み方を示すようになりました:** *read in K primary-key ranges by one reader session (one snapshot)*、*… sharing one snapshot*、*… by G readers sharing one snapshot* のいずれかです。また、G 個のプロセスが読む PostgreSQL のテーブルには、テーブル一覧でテーブル名の下に *read in G parts* と表示されます。実行単位の *every MySQL table is read with one reader* の行はなくなりました。
- **Drop & reload は、テーブルの二次インデックスを、どの行をロードするよりも前に、作り直した空のテーブルに作成するようになりました**。そして Aurora DSQL がそれらを構築するのを最大 10 分待ちます (*Waiting for Aurora DSQL to build the secondary indexes of N recreated table(s) before loading*)。その時点でまだ続いている構築は、ロードと並行して進みます。8.5M 行の MySQL に対する 25 個の二次インデックスでの実測では、再ロードとその構築は 512 秒で終わり、構築をロードの後に行った場合は 873 秒でした: インデックスのあるテーブルへの行のロードは遅くなりました (485 秒対 262 秒) が、構築は空のテーブルで 13–41 秒、ロードの後では 10–11 分かかりました ([§3.4](docs/manual/ja/03-full-load.md#34-バッチ化冪等並列数を制限したロード))。
- **ほかのテーブルのロード中に、インデックスのステートメントを実行しなくなりました。** 実行が行より先に手を付けられなかったインデックス (たとえば実行の途中で作り直すテーブルのもの) は、すべてのテーブルのデータがロードされた後に、1 テーブルずつ発行されます。以前は各テーブルのインデックスをそのテーブルの行の直後に発行しており、ほかのテーブルのバッチの実行中にスキーマを変えてしまうため、それらのバッチが `OC001` でリトライしていました。それより先に実行が終わった場合 (その段階での Stop、アプリの再起動、Aurora DSQL やその認証情報が応答しない場合)、データの欠落はありませんが、ステップは *Secondary indexes not created yet (N table(s))* とともに Failed のままになり、**Retry unfinished tables** はデータをロードし直さずに、足りないインデックスだけを発行します。
- **Data Migration ステップに、Aurora DSQL による二次インデックスの構築の状況が表示されるようになりました**。構築は次のステップに進んでもバックグラウンドで続きます (実行が構築を待つのは Drop & reload が行をロードする前だけなので、実行が完了を報告した時点でまだ構築が続いていることがあります): *Aurora DSQL is building secondary indexes: n of m built* と表示し、その後、最後の構築が終わった時刻とともに *Secondary indexes built: all m* を、または失敗した構築を表示します。失敗した `UNIQUE` の構築は制約の欠落として表示され (*UNIQUE index build failed: a constraint is missing*)、カットオーバーの前に行う対処が示されます。手作業で作成し直したインデックスは、有効になった時点で構築済みと表示されます。
- **主キー以外の `UNIQUE` インデックスが拒否した行は隔離されるようになりました**。PostgreSQL の `NULLS NOT DISTINCT` インデックスが繰り返しを許さない NULL も含みます。理由にはインデックスの名前を記録し (値は決して記録しません)、テーブルの残りはロードされます。以前の Drop & reload ではそのような行がロードされ、ロードの後にインデックスの構築が失敗していました。また、すでにそのインデックスがあるテーブルへのロードでは、リトライの後にテーブルが失敗していました (*exhausted N attempts due to concurrent unique violations*)。主キーがすでにターゲットにある行は、以前どおりスキップされます。
- **Evaluation の `TOO_MANY_INDEXES` と `TOO_MANY_KEY_COLUMNS` の項目、そして Schema Conversion のキー列、キーのサイズ、hash インデックスについての注記が、この順序を説明するようになりました:** インデックスは通常、行より先に空のテーブルにあり、インデックスには長すぎる値はその行の INSERT を失敗させます (隔離されるか、CDC ではデッドレターになります)。以前は、インデックスは Full Load がすべての行を書き込んだ後にしか作られないと説明していました。作成できなかったインデックスについてのコンテナのログの行は *Index creation failed (data is unaffected)* になりました (以前は *Post-load index creation failed*)。

### 修正

- **名前に `%` を含むテーブルと列を、Full Load がロードするようになりました。** 以前はそのような名前でロードが失敗するか (`pct%off`)、`%` が 1 つ少ない名前で Aurora DSQL に届き (`x%%y` が `x%y` として)、その行が未定義の列 (`42703`) として隔離されていました。Validation はまだそのような名前に対応していません (既知の問題を参照)。
- **MySQL 8.0 以降の `GEOMETRYCOLLECTION` 列を、ほかの空間型と同じように評価し、変換するようになりました。** MySQL 8.0 以降はこの型を `geomcollection` として報告しますが、どちらのステップもそれを認識していませんでした: Evaluation はその列について何の項目も出さない一方で、Schema Conversion はそのテーブルを変換できませんでした (UNSUPPORTED)。今は、ジオメトリの WKB を保持する `bytea` になり (`SPATIAL_TYPE`、MANUAL)、Full Load は CDC が届けるのと同じ形でそれを書き込みます。

### 既知の問題

- **名前、または列の名前に `%` を含むテーブルでは、Validation が失敗することがあります**。Full Load はそのようなテーブルをロードするようになりましたが、Validation のページ単位のステートメントは引き続き `%` をプレースホルダーとして読みます。そのようなテーブルは、カットオーバーの前に自分で比較してください。

### スクリプト

- **`scripts/measure_performance.py full-load` が、テーブルのワーカー自身の書き込み経路を数えるようになりました。** OCC のリトライ (`OC000` と `OC001` を分けて数えるようになりました) と `write_rtt_ms` (各 INSERT の実行時間) は、ワーカーから得た値です: 以前のバージョンのレポートは、どちらも測っていなかったため *OCC 0* と表示し、`write_rtt_ms` もありませんでした。それらの数値をこのバージョンのものと比べないでください。レポートには、分の境界にそろえた時間ウィンドウ、SQLSTATE ごとのリトライ、バッチと INSERT のレイテンシ、開いた接続・再接続・エラーの後も保持した接続の数、フェーズごとの時間、開始の順序、進行中のバッチの上限、各テーブルの区間と実行単位、インデックスの構築時間と開始から終了までの時間が加わりました。また、コマンドは実行の後、Aurora DSQL のインデックスの構築を最大 30 分待ちます (`--wait-index-builds 0` で待ちません)。
- **新しいオプション:** `--wait-sys-jobs` は実行の前に Aurora DSQL のバックグラウンドジョブ (たとえば以前のコピーの DROP) を待ち、`--cdc-mode` は CDC スタックなしで Full load + CDC の実行と同じようにロードし (開始位置を記録し、MySQL のテーブルを別々のスナップショットで読む部分に分けることがあります)、`--inventory-order`、`--range-in-flight`、`--in-flight-budget`、`--indexes-after-load` は 1 つのイメージで A/B 比較の各条件を設定します。`--reader-shards` を指定しない場合はローダーの既定 (自動) を意味するようになり、`--cdc-mode` なしでは MySQL のテーブルの区間を 1 つのセッションで読みます。`deploy/run_measure_on_fargate.sh` では、`off`、`on`、`keep`、`composite` のバリアントが `--reader-shards 1` を、`shardN` が `N` を、新しい `auto` のバリアントが `0` を渡し、使い方の説明に、スクリプトが必要とする `TARGET_ENDPOINT` を記載しました。
- **`scripts/release_gate.py --roundtrip` がバルクローダーでも行をロードするようになりました**: NULL、マルチバイトのテキスト、`pct%off` 列を含む 5 行をロードして値ごとに読み戻し、1 つでも一致しなければ失敗します。

### ドキュメント

- **マニュアルが、何をすべきかから始まるようになりました。** 英語・韓国語・日本語のいずれでも、各章は結論で始まり、表か短い箇条書きが続き、ユーザーに不要な実装の詳細は削除しました。CDC のためのソースの前提条件には専用の節ができ ([§1.6](docs/manual/ja/01-setup.md#16-cdc-のためのソース準備))、13.10 *0.1.561 からのアップグレード* は削除しました (v0.1.562 のアップグレードの注意には、その本文が残っています)。
- **Full Load のパフォーマンスとチューニングの記述が、新しい既定と上記の実測に従うようになりました:** 第 3 章と第 7 章、[パフォーマンスの付録](docs/manual/ja/12-performance-test-results.md) (16 vCPU での実行が以前の表を置き換えました。以前の表の *OCC 0* は何も測っていませんでした)、README の設定の行、デプロイガイドのタスクのサイジングです。
- **README、デプロイガイド、マニュアルが、Settings → *Activity log* (*Log level*、*Mirror to CloudWatch Logs*) と `EnableActivityLogCloudWatch` パラメータを示すようになりました。** また、有効な Fargate の CPU / メモリの組み合わせを示し (4096 MiB は `ContainerCpu` 512、1024、2048 で使え、4096 CPU にはメモリ 8 GB 以上が必要です)、同梱されない `.env.example` の代わりに、リポジトリのルートにある git 管理外の `.env` を説明します。

### アップグレードの注意

- **アプリスタック: イメージのみの更新で十分です。** `deploy/cloudformation.yaml` は既定のイメージだけが変わり、IAM の変更はありません。シンクプラグインも変わらない (v54) ため、CDC インフラの再デプロイは不要です。実行中のジョブは先に終えるか止めてください: タスクの置き換えでジョブは終了します。
- **再実行は新しい既定を使います。** 次の Full Load の実行やリトライでは、推定 5,000,000 行以上で先頭のキー列が整数のテーブルを主キーの区間に分けて読み (*Tables in parallel* が 1 より大きい場合)、進行中のバッチを区間あたり最大 4 に保ちます。以前のようにすべてのテーブルをリーダー 1 つで読むには、*Reader shards per large table* を `1` (または `DSQL_MIGRATOR_FULL_LOAD_READER_SHARDS=1`) に設定してください。自分で設定した値はそのまま使われるようになり (*Tables in parallel* 16 での `8` は 2 区間で読んでいましたが、今は 8 区間で読みます)、MySQL ソースの Full load only では、以前はテーブル全体をリーダー 1 つで読んでいたところを、今はテーブルの区間を 1 つのセッションで読みます。
- **実測した速度を得るには、より大きなタスクが必要です。** 既定のタスク (`ContainerCpu` 512) は評価用です。大規模な実行では、有効な `ContainerMemory` とともに 4–16 vCPU を割り当て、*Tables in parallel* をその vCPU 数に設定してください。本番トラフィックを処理しているソースでは 2〜4 から始めてください ([§7.2](docs/manual/ja/07-performance-and-tuning.md#72-並列度のチューニング))。
- **PostgreSQL: 既定で、大きなテーブルが複数のプロセスで同時に読まれることがあります。** それらのプロセスはエクスポートした 1 つのスナップショットを共有し、そのスナップショットは最後のプロセスが終わるまで保持されます。そのテーブルに対するソースの読み取り速度は最大で *Tables in parallel* 倍になります (リーダーは全体で引き続き最大 *Tables in parallel* 個で、これにスナップショットを保持するセッションが加わります)。本番トラフィックを処理しているソースでは、*Tables in parallel* を 2〜4 に保ち、ソースを観察してください ([§7.3](docs/manual/ja/07-performance-and-tuning.md#73-ソースへの負荷を最小化する))。
- **Drop & reload は、二次 `UNIQUE` インデックスに違反する行を隔離するようになりました**。そのため、ソースにそのような重複があるテーブルは、隔離された行を残して終わります (ソースで取り除くか、隔離を受け入れてください)。以前はそれらの行をロードし、インデックスは構築されないままでした。また、最初の行の前に、インデックスの構築を最大 10 分待ちます。
- **`GEOMETRYCOLLECTION` 列を持つ MySQL 8.0 以降のテーブルは、復元したセッションでも変換されるようになりました:** 以前のバージョンでターゲットに作成されなかった場合は、Schema Conversion で適用してからロードしてください ([§3.7](docs/manual/ja/03-full-load.md#37-再開可能性))。手で書いたそのテーブルのターゲット DDL はそのまま残ります。
- **v0.1.576 以前に戻すと、二次インデックスを持つテーブルを作り直した Full Load (たとえば Drop & reload) や、インデックスを作成し終えていないテーブルを残した Full Load は失われます。** その記録は今、それらの構築、またはまだ作成していないインデックスを保持しており、古いバージョンはそれを読めません: Fargate のアプリはその記録をスキップし (コンテナのログに *Ignoring unreadable job snapshot* と記録されます)、それとともにその Full Load の進捗、**Retry unfinished tables**、Start CDC に必要な開始位置も失われます。一方、ジョブをローカルの SQLite ファイルに保存するアプリ (単一の EC2 ホスト、またはローカルでの実行) は、そのファイルを別の場所に移すまで起動しません。古いバージョンは、`DSQL_MIGRATOR_FULL_LOAD_READER_SHARDS` が `0` または `8` より大きい場合も起動しません。保存済みのセッションには影響がなく、以前のバージョンの記録はこれまでどおりこのバージョンで読み込め、もう一度このバージョンに上げると (そのファイルを元の場所に戻した状態で)、記録は元のまま見つかります。

## v0.1.576

### セキュリティ

- **推移的依存関係の `certifi` CA バンドルを 2026.10.23 に上げ、Dependabot が配布 lockfile に対して挙げた `GHSA-6q48-6c7w-9gw2`(critical)を解消しました。** 2026.10.19 より前の certifi は `emSign ECC Root CA - G3` ルートを信頼しますが、その配下の中間 CA 8 つの秘密鍵が漏えいしていました(失効済み)。その鍵を持つ者は任意のホスト名に対して正当に見える証明書を発行できるため、経路上の攻撃者がこのバンドルを信頼するクライアントの TLS 通信を読み取ったり改ざんしたりできました。
- **このツールでは、このバンドルがアプリ自身の HTTPS 呼び出しを検証します:** AWS SDK(`botocore`)は certifi がインストールされていればそのバンドルを使い、`httpx` / NiceGUI も同様なので、アプリが行う AWS API 呼び出し(Secrets Manager、CloudFormation、MSK、S3、Bedrock、STS)がそのルートを信頼していました。悪用には漏えいした鍵とネットワーク経路上の位置の両方が必要なため実際の露出は低かったものの、公開イメージ内のライブラリに対する critical の勧告はそれでもパッチを出す価値があります。
- **lockfile のみの変更 — ファーストパーティのコード変更はありません。** シンクプラグインは変わらず(v54)、アプリスタックはイメージのみの更新で済みます。v0.1.575 の変更はすべてそのままこのリリースに含まれ、v0.1.574 以前から上げる場合は v0.1.575 のアップグレードノートがそのまま当てはまります。

## v0.1.575

### 追加

- **Evaluation がソースのサーバー設定を読み取り、Evaluation 画面の *Source server settings* に一覧するようになりました。** MySQL: `sql_mode`、`time_zone`、`explicit_defaults_for_timestamp`、`auto_increment_increment` を含む 12 個の GLOBAL 値と、パラメータグループの `init_connect` がアプリケーションのセッションに設定する `time_zone` と `sql_mode` です (`init_connect` の文そのものは保存しません)。PostgreSQL: 新しいセッションが受け取る `TimeZone` と、`ALTER DATABASE` / `ALTER ROLE` による各 `TimeZone` の既定値です。移行ユーザー自身の既定値はそれと分かるように示し、ソースの既定値とはみなしません。新しい権限は不要で、テーブルは読みません。PostgreSQL ソースでは、カタログを読むたびに (Evaluation と、Schema Conversion でのソースの再読み取り) 短い接続が 1 つ増えます。ダウンロードするレポートにはこの一覧は含まれません: 各項目が、判定する値を引用します。
- **MySQL の新しい項目 (MANUAL): `SQL_MODE`、`EXPLICIT_DEFAULTS_FOR_TIMESTAMP`、`AUTO_INCREMENT_STEP`。** `SQL_MODE` は、`ONLY_FULL_GROUP_BY` のないモード (ビューやクエリが、グループ化も集約もしない列を選択でき、Aurora DSQL はこれを `42803` で拒否します) と、`ANSI_QUOTES` / `PIPES_AS_CONCAT` (アプリケーションの SQL が Query Converter にとっては別の意味になります) をフラグ付けします。`init_connect` がアプリケーションのモードを設定している場合はそのモードを判定し、`REPLACE(@@sql_mode, 'ONLY_FULL_GROUP_BY', '')` のように計算するモードも対象です。ツールが評価できないモードは、アプリケーションのユーザーで `SELECT @@SESSION.sql_mode` を実行して確認できるよう、項目に示されます。`EXPLICIT_DEFAULTS_FOR_TIMESTAMP` (`OFF`) は、MySQL が NULL の書き込みを現在時刻に変え、Aurora DSQL がそれを拒否する (`23502`) `TIMESTAMP NOT NULL` 列を一覧します。`AUTO_INCREMENT_STEP` は、`AUTO_INCREMENT` キーを持つソースで 1 より大きい `auto_increment_increment` をフラグ付けします。Aurora DSQL ではそれらの identity 列は 1 ずつ増えます。
- **Aurora DSQL で通常のキーとして作成されるキーに対する、PostgreSQL の新しい項目 (MANUAL): `PG_DEFERRABLE_KEY` と `PG_TEMPORAL_KEY`。** `DEFERRABLE` の主キーや一意キーは Aurora DSQL では即時に検査されるため、キーの値を入れ替えたり番号を振り直したりするトランザクションや複数行の UPDATE は、Aurora DSQL では失敗することがあります。この項目は CDC についても警告します: `REPLICA IDENTITY DEFAULT` のままのテーブルの `DEFERRABLE` の主キーは、キーを `NOT DEFERRABLE` で作り直すかテーブルを `REPLICA IDENTITY FULL` に設定する (生成列を持つ PostgreSQL 18 では不可) まで、CDC の前提条件チェックで失敗と判定されます (Full load + CDC では Full Load の前に)。PostgreSQL 18 の `WITHOUT OVERLAPS` キーは、重なりを禁じる規則なしで同じ列に作成されます。そのような主キーについては、大きなテーブルをロードする前にソースでそのキーの列に btree インデックスを作るよう注記が勧め (ないと、Full Load と Validation の各ページがテーブルの残りをスキャンしてソートします)、インデックスができた後は、Schema Conversion がターゲット用に書き込むその重複を示して、テーブルのターゲットスクリプトから削除するよう伝えます。
- **Schema Conversion のソース DDL のペインが、このリリースで読み取るようになった PostgreSQL の句を、ソースが宣言するとおりに表示します:** `EXCLUDE`、`WITHOUT OVERLAPS`、`NULLS NOT DISTINCT`、`DEFERRABLE`、`MATCH FULL`、`NOT ENFORCED`、`PERIOD`、`NOT NULL ... NOT VALID` です。AI アシスタントもそれらを参照するため、アシスタントが書くターゲットのステートメントは、変換が保持するものを同じように保持します。

### 変更

- **時計のデフォルトがソースのタイムゾーンで計算されるようになり、Evaluation は UTC でないソースを判定します (`SOURCE_TIME_ZONE`、MANUAL)。** Full Load と CDC は MySQL の `DATETIME` や PostgreSQL の `timestamp` の壁時計をそのままコピーします (マニュアルには `DATETIME` を UTC として扱うと書かれていましたが、実際にそう扱われたことはありません)。しかし Aurora DSQL のセッションは別のタイムゾーンを設定しない限り UTC で動作するため、変換した時計のデフォルトでは、Asia/Seoul のソースで新しい行の時刻が移行した行より 9 時間遅れていました。ソースのタイムゾーン (MySQL の `time_zone` または `init_connect` が設定するもの、PostgreSQL の `TimeZone`) が UTC 以外の場合、MySQL の `DATETIME` / `DATE` / `TIME` 列と PostgreSQL の `timestamp` / `date` / `time` 列の時計のデフォルトは、そのタイムゾーンで書き込まれるようになりました (`now() AT TIME ZONE 'Asia/Seoul'`、固定オフセットなら `(now() AT TIME ZONE 'UTC') + INTERVAL '+09:00'`)。MySQL の `TIMESTAMP DEFAULT (CURDATE())` は、MySQL と同じく、そのタイムゾーンでその日が始まる時点を保存します。その他の `TIMESTAMP` / `timestamptz` のデフォルトと `UTC_TIMESTAMP()` は変わりません。`SOURCE_TIME_ZONE` は、そのタイムゾーンで書き込んだ列とビュー、書かれたまま引き継ぐ PostgreSQL の時計のデフォルトとビュー (時計の演算など)、そしてアプリケーション向けの `SET TIME ZONE` 文を示します。タイムゾーンを判別できない場合と、UTC の PostgreSQL ソースに独自のタイムゾーンが異なるロールがある場合は、アドバイザリー項目になります。
- **ソースのタイムゾーンが UTC 以外の場合、MySQL のビューは、Aurora DSQL のセッションがどのタイムゾーンで動作していても MySQL と同じ行を返すようになりました。** `NOW()`、`CURDATE()`、`CURTIME()`、`SYSDATE()` (翻訳されるようになりました) はそのタイムゾーンの時計を読み、`TIMESTAMP` 列とは、そのタイムゾーンで指す時点として比較されます。`FROM_UNIXTIME()` と、`TIMESTAMP` の日付・時刻・テキスト (`DATE()`、`HOUR()`、`DATE_FORMAT()` ...) も、別のビューを通した場合も含めて、そのタイムゾーンで読まれます。`TIMESTAMP` を `DATETIME` 列や日付文字列と比較する場合は、引き続きセッションのタイムゾーンに従います。PostgreSQL のビューは書かれたまま引き継ぎます。
- **tzdata がリンクとして定義する名前で指定されたソースのタイムゾーンは、リンク先のタイムゾーンとして書き込まれるようになりました** (`US/Eastern` は `America/New_York`、`Asia/Calcutta` は `Asia/Kolkata`、`Japan` は `Asia/Tokyo` として)。対象は時計のデフォルト、MySQL のビュー、`SET TIME ZONE` の助言で、MySQL のビューや Query Converter のステートメントの `CONVERT_TZ()` にリテラルで書かれたリンクの名前も同様です。そのため、変換した SQL は、ターゲットが古い名前を知っているかどうかに左右されません。`SOURCE_TIME_ZONE` はソース自身の名前を引用します。`CONVERT_TZ(..., 'CET')`、および `MET`、`EET`、`WET` は、そのタイムゾーンの夏時間を保つようになりました。以前は Aurora DSQL がこれらの名前を固定の略称として読んでいました (`CET` は 1 年中 +01:00)。
- **Full Load は、MySQL のゼロの日付や不正な日付を、行を隔離する代わりに同梱の CDC コネクタと同じ値で書き込むようになり、Validation もソースを同じように扱って比較します。** ゼロの日付 (`'0000-00-00'`、または年・月・日のいずれかがゼロ) は、列が NULL を許せば NULL、そうでなければ列のリテラルの DEFAULT か `1970-01-01` になります。その月にない日 (`ALLOW_INVALID_DATES` で保存された `'2020-02-31'`) は `1970-01-01` に、ゼロの `TIMESTAMP` は `1970-01-01 00:00:00` UTC になります。そうした値があった各テーブルには、列ごとの件数を記した WARNING 行がアクティビティログに 1 行残り、そうした値だけがソースと異なるテーブルは一致と判定されます。主キーや一意インデックスの列にあるそうした値は保存されたままになる (置き換えると、別々の行が 1 つのキーに重なるため) ので、その行は引き続き隔離され (`22008`)、Validation がそれを報告します: Full Load の前に、ソースでそれらの行を修正してください。新しい `ZERO_DATES` 項目 (MANUAL) は、`sql_mode` やゼロの DEFAULT によってそうした日付が入りうるソースをフラグ付けし、日付列、キーと一意キーの列、テーブルごとの件数を数えるクエリ、変更すべきアプリケーションの SQL (`deleted_at = '0000-00-00 00:00:00'`、`deleted_at = 0`) を示します。
- **CDC が運べない型の列を主キーに持つ PostgreSQL のテーブルは、CDC の前提条件チェック "Every column's type can be carried by CDC" で止められるようになりました** (`isn` の型、pgvector の `vector`、`tsvector` ...)。Full load + CDC ではその Full Load の前に止められ、Evaluation の `CDC_UNCARRYABLE_COLUMN` がその理由を伝えます。CDC はその列を各変更のキーから外していました: 複合キーでは、すべての DELETE が他のキー列を共有するターゲットの行をすべて削除し、何もデッドレターにならず、挿入と更新はデッドレターになっていました。そのようなテーブルは移行から外して別の Full load only の移行で移すか、ソースでその列の型を変えてください。Schema Conversion で主キーをその列を含まないものに変えたテーブルは止められません。
- **より新しいバージョンが保存したセッションは、破棄されずに、このバージョンが知らないフィールドを除いて復元されるようになりました** (たとえばイメージのロールバックの後)。ログには除いたフィールドの名前が記録され、その値は記録されません。v0.1.574 以前は、引き続きそのようなセッションを破棄します (アップグレードの注意を参照)。

### 修正

- **`sql_mode` に `ANSI_QUOTES` を含む MySQL ソースで、ビューが文字列定数に変換されなくなりました。** ツールの MySQL ソースのセッションはソースの GLOBAL の `sql_mode` を引き継いでいたため、`ANSI_QUOTES` ではビュー本体が二重引用符で囲んだ名前で読み取られ、変換はそれを文字列とみなしていました (`"orders"."id"` が `'orders'.'id'` になり、警告なしに AUTO と判定されていました)。また `SHOW GRANTS` を誤って読み (`SOURCE_VISIBILITY` が存在しないギャップを報告することがありました)、`PAD_CHAR_TO_FULL_LENGTH` によって Full Load と Validation のチェックサムで `CHAR` の値が空白で埋められていました。すべての MySQL ソースのセッションが `SET time_zone = '+00:00', sql_mode = 'ALLOW_INVALID_DATES'` を実行するようになりました (セッションの設定で、ソースには何も書き込みません)。`ALLOW_INVALID_DATES` により、その月にない日をキーに持つテーブルも読み取れます。
- **テーブルの `CREATE TABLE` を失敗させていた MySQL の時計のデフォルトが変換されるようになりました:** `DATETIME`、`TIMESTAMP`、`DATE`、`TIME`、`CHAR`、`VARCHAR`、`TEXT` 列の `DEFAULT (CURTIME())` と、`TIMESTAMP(n)`、`DATE`、`TIME` 列の `NOW(n)` / `CURRENT_TIMESTAMP(n)` です (`+ INTERVAL` の前にある場合も含みます)。`CHAR`、`VARCHAR`、`TEXT` 列の時計のデフォルトは、MySQL が保存するテキストを、MySQL の形式とソースのタイムゾーンで保存するようになりました。以前は時計を PostgreSQL のテキストとして UTC で保存しており、`VARCHAR(20)` には長すぎました。`DATETIME DEFAULT (CURRENT_TIMESTAMP + INTERVAL 30 DAY)` は、何の表示もなく失っていた interval を保つようになり、複合単位 (`HOUR_MINUTE`) や小数の量を使う時計の演算は、`CREATE TABLE` を失敗させたり別の意味で書き込まれたりする代わりに、注記とともに破棄されます。
- **日付をゼロの日付やその月にない日と比較する MySQL のビューや Query Converter のステートメントは、MANUAL になりました** (ビューでは `VIEW_NOT_CONVERTED`)。注記がそのリテラルを示します。以前は、Aurora DSQL が拒否する SQL のまま AUTO と判定していました (ビューの `CREATE VIEW` は適用時に `22008`、`deleted_at = 0` では `42883`)。対象は `=`、`<>`、`<`、`>`、`IN`、`BETWEEN`、`CASE`、`NULLIF`、`GREATEST` / `LEAST`、`DATE '...'` / `TIMESTAMP '...'` のリテラル、そして数値の 0 で、注記は `IS NULL` か、Full Load が書き込んだ値を使うよう勧めます。
- **別のビューを読む MySQL のビューが、そのビューの列の型で変換されるようになりました**。テーブルを読むビューと同じです: そのビューを通したバイナリ列の `LENGTH()`、`CHAR` 列の空白埋め、バイナリの `LIKE` はテーブルを読む場合と同じように変換され、Evaluation と Schema Conversion の MANUAL の注記が減ります。
- **1 列の `DATE` または `DATETIME` の主キーにその月にない日を持つ MySQL のテーブルを、Validation がページ単位で読み進めるようになりました。** 以前は最初のページからテーブルを読み直した後、WARNING とともにテーブル全体を 1 つのステートメントでチェックサムしていたため、大きなテーブルではジョブの無進捗の上限を超えることがありました。
- **主キーが整数でも UUID でもないテーブルや、主キーのないテーブルで、Full Load が隔離したすべての行を数えるようになりました。** そのようなテーブルの隔離行は、テーブルの件数でもエラーログとアクティビティログでも、すべて 1 行として数えられていたため、系統的なデータエラーのあるテーブルを止める隔離の上限 (1,000 行) が、そのようなテーブルを止めることはありませんでした。今は止めます。
- **PostgreSQL の外部キーが、`MATCH FULL`、`DEFERRABLE` / `INITIALLY DEFERRED`、遅延可能なキーの `RESTRICT`、そして `ON DELETE SET NULL (col, ...)` / `SET DEFAULT (col, ...)` の列リストを保持するようになりました。** 以前は `NOT DEFERRABLE MATCH SIMPLE` として、列リストなしで (v0.1.432 以降。それより前のバージョンは `NO ACTION` と書いていました) 作り直していたため、カットオーバー後は、親より先に子を書き込むトランザクションが拒否され、ソースが拒否する一部だけ NULL のキーが受け付けられ、親行を削除すると、ソースではリストにある列だけを設定するところ、すべてのキー列が設定されていました。孤立行のカウントは `MATCH FULL` のキーが一部だけ NULL の行を孤立行として扱うようになり、`FK_PRESERVED` と Schema Conversion の注記は保持した句を示し、複合の `MATCH FULL` キーの列を 1 つ除外すると、そのキーの検証が失敗し、その後の書き込みが拒否される (`23503`) と警告します。MySQL のキーは変わりません。
- **PostgreSQL 18 の `NOT ENFORCED` の外部キーは作成されなくなり、`FOREIGN KEY ... PERIOD` を持つデータベースを評価できるようになりました。** `NOT ENFORCED` のキーは Aurora DSQL で作成されてそこで強制され、ソースが受け付ける書き込みを拒否していました。今は `PG_FK_NOT_ENFORCED` に一覧され、対応は不要です。`PERIOD` のキーはデータベース全体の Evaluation を失敗させていました。Aurora DSQL には `PERIOD` がないため、そのようなキーは作成されず、強制されるキーは `PG_FK_PERIOD` (MANUAL) と判定されます: アプリケーションで強制してください。
- **パーティションテーブルを参照する PostgreSQL の外部キーは、親に対して 1 回だけ一覧され、作成されるようになりました。** PostgreSQL がパーティションごとに保持するコピーも `FK_PRESERVED` に一覧されて追加されていましたが、Aurora DSQL には作られることのないパーティションを対象としていたため、外部キーの適用でそれぞれ失敗していました。
- **PostgreSQL の `UNIQUE ... NULLS NOT DISTINCT` が保持され、`EXCLUDE` 制約のインデックスが、何も強制しない通常のインデックスとして作成されることはなくなりました。** `NULLS NOT DISTINCT` (PostgreSQL 15+) がなかったため、ターゲットは、ソースが拒否する NULL のキーを持つ行をいくつでも受け付けていました。そのようなインデックスの列を除外すると、NULL どうしが衝突する (`23505`) と警告するようになりました。Aurora DSQL が拒否する `EXCLUDE` 制約は `PG_EXCLUSION_CONSTRAINT` (MANUAL) と判定され、アプリケーションで強制するよう助言が付きます。そのインデックスがテーブルのインデックス上限に数えられることもなくなりました。
- **`NOT NULL` が `NOT VALID` で追加された PostgreSQL 18 の列は `NOT NULL` なしで作成されるため、その NULL の行は、Full Load のたびに隔離される代わりにロードされます** (`PG_NOT_NULL_NOT_VALID`、MANUAL)。Aurora DSQL は後から `NOT NULL` を追加できません: 規則を保つには、Schema Conversion がそのテーブルを適用する前に、ソースでそれらの行に値を入れて制約を `VALIDATE` し、Evaluation を再実行してください。
- **Evaluation の `CDC_UNCARRYABLE_COLUMN` と CDC の前提条件チェック "Every column's type can be carried by CDC" が、同梱の CDC コネクタが変更イベントから除く PostgreSQL の型を示すようになりました**。以前はそれらを運べるものとみなしていました (Evaluation では MANUAL の項目、チェックでは警告で、キー列は上記のとおりです)。対象は、`citext`、`hstore`、`ltree`、`isbn`、`geometry`、`geography` 以外の拡張機能の型 (pgvector の `vector` / `halfvec` / `sparsevec`、`cube`、`seg`、その他の `isn` の型、`lquery` / `ltxtquery`)、`pg_lsn`、`jsonpath`、`xid` / `xid8`、`reg*` 型、`txid_snapshot` / `pg_snapshot`、`cid` / `tid` / `aclitem`、multirange 型、独自に作成した composite 型と range 型、そしてこれらの配列とこれらに対するドメインです (チェックはこれらをカタログから読み取ります。Evaluation は、独自の composite 型の配列など、いくつかを見逃します)。CDC では、そのような列は CDC が挿入した各行で NULL (またはその DEFAULT) になり、更新では古い値のまま残り、何もデッドレターになりませんでした (DEFAULT のない `NOT NULL` の列では、すべての挿入と更新が `23502` で拒否されていました)。`PG_UNSUPPORTED_TYPE` は、Aurora DSQL での型にかかわらず、CDC がそのような列を運べないことを伝えるようになりました。
- **`jsonb` にリモデリングした pgvector の `vector` / `halfvec` 列が Validation を通るようになりました。** Validation はそのテキストを比較しており、ソースでは `[1,2,3]`、ターゲットでは `[1, 2, 3]` となるため、NULL でないすべての行が不一致になり、CHECKSUM が Cut over を保留していました。`PG_UNSUPPORTED_TYPE` は、`vector` / `halfvec` (`jsonb` または `text`) と `sparsevec` (`text`) を名前で示して助言するようになりました。pgvector が検索パスにないスキーマにある場合も同様で、以前はその場合にユーザー定義型向けの助言を出していました。

### アップグレードの注意

- **Evaluation を再実行してから、Schema Conversion を再実行してください。** 保存済みのセッションには、Evaluation を再実行するまで新しい設定も新しい項目も表示されません (`SQL_MODE`、`ZERO_DATES`、`EXPLICIT_DEFAULTS_FOR_TIMESTAMP`、`AUTO_INCREMENT_STEP`、`SOURCE_TIME_ZONE`。PostgreSQL ではさらに `PG_EXCLUSION_CONSTRAINT`、`PG_TEMPORAL_KEY`、`PG_DEFERRABLE_KEY`、`PG_FK_NOT_ENFORCED`、`PG_FK_PERIOD`、`PG_NOT_NULL_NOT_VALID` と、対象が広がった `CDC_UNCARRYABLE_COLUMN`)。それらが当てはまる場合は準備度スコアが下がることがあり、CDC の前提条件チェックが、以前は合格した PostgreSQL のテーブルを止めることがあります。`sql_mode` に `ANSI_QUOTES` を含む MySQL ソースは、保存されたビュー本体が二重引用符で囲んだ名前で読み取られているため、両方を再実行する必要があります。編集したターゲットスクリプトは、時計のデフォルトや外部キーも含めて、編集したテキストのまま残ります。
- **以前のバージョンが適用したターゲットには、そのとき作成したものがそのまま残ります。当てはまるものは手作業で修正してください。** `EXCLUDE` 制約の通常のインデックスを削除してください (テーブルのインデックス上限に引き続き数えられます)。ソースが `NULLS NOT DISTINCT` と宣言する一意インデックスについて、同じ NULL のキーを繰り返す行がターゲットにないかを確認し (そうした行があるとインデックスの作成が失敗します)、その後インデックスを作り直してください。`MATCH FULL` や `DEFERRABLE` の句、または `SET NULL (col)` / `SET DEFAULT (col)` の列リストが欠けている外部キーは削除してから、Data Migration ステップで *Apply foreign keys* をクリックしてください (CDC マイグレーションではカットオーバー時): 名前がすでに存在するキーは適用済みとみなされます。PostgreSQL 18 の `NOT ENFORCED` のキーは削除してください。Aurora DSQL はそのキーを強制し、ツールはもう自身のキーとして数えません。Schema Conversion が今は異なる形で書き込む時計のデフォルトはそれぞれ `ALTER TABLE ... ALTER COLUMN ... SET DEFAULT` で設定し直し、異なる形で書き込むようになったビューはそれぞれ適用し直してください: UTC でないソースでは、`SOURCE_TIME_ZONE` がそのタイムゾーンで書き込むと一覧する時計のデフォルトと、時計や `TIMESTAMP` を読む MySQL のビューが対象で、どのソースでも、`CHAR`、`VARCHAR`、`TEXT` 列や `+ INTERVAL` を伴う `DATETIME` 列の時計のデフォルトと、`CONVERT_TZ()` が `CET`、`MET`、`EET`、`WET` を指定するビューも対象です。
- **以前のバージョンがゼロの日付や不正な日付のために行を隔離した MySQL のテーブルは、再ロードしてください: アップグレードしても、それらの行はロードされません。** 主キーや一意インデックスの列にそうした日付を持つ行は、再び隔離されます。
- **UTC でないソースでは、アプリケーションが Aurora DSQL へのすべての接続で `SET TIME ZONE` を実行するか、SQL にタイムゾーンを明示するようにしてください。** `SOURCE_TIME_ZONE` がその文を示します (`SET TIME ZONE 'America/New_York'`、固定オフセットなら `SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE`)。Aurora DSQL のセッションは UTC で動作するため、これがないと、アプリケーション自身の `NOW()` と `CURRENT_DATE`、そして変換したビューで `DATETIME` と比較される `TIMESTAMP` が UTC に従います。
- **その月にない日を持つ MySQL の行は、移行するかどうかにかかわらずどのテーブルでも、その行への最初の変更で CDC を停止させます。その行を修正することも、そのような変更です。** CDC の開始位置が記録される前 (Full load + CDC では Full Load の前、CDC only では Start CDC の前) に、それらの行を修正してください。後で修正した場合は、Start CDC の前に Drop & reload を選んで Re-run Full Load してください。すでにそこで停止した CDC には、より新しい開始位置が必要です。
- **イメージを v0.1.574 以前にロールバックすると、このバージョンで Evaluation を実行した後に保存したセッションは破棄されます。** 対象は MySQL のすべてのセッションと、ソースの `TimeZone` または新しいキー・インデックス・列のフラグのいずれかを記録した PostgreSQL のセッションです。古いバージョンはそのセッションを新しく開始するため、その Evaluation、編集したターゲットスクリプト、除外ルール、Full Load のジョブや CDC スタックとの関連付けは失われ、次の保存で保存済みのセッションが上書きされます: そこで Evaluation と Schema Conversion を再実行してください。
- **アプリスタック: イメージのみの更新で十分です。** テンプレートは既定のイメージだけが変わり、IAM の変更はありません。シンクプラグインも変わらない (v54) ため、CDC インフラの再デプロイは不要です。実行中のジョブは先に終えるか止めてください。タスクの置き換えでジョブは終了します。

## v0.1.574

### 修正

- **MySQL の Full load + CDC マイグレーションが、CDC の開始位置でまだコミット中だったトランザクションを失わなくなりました。** Full Load はどのテーブルも読む前に CDC の開始位置を記録し、その後テーブルごとに自身のスナップショットで読み、CDC はその位置以降のすべての変更を再適用します。`gtid_mode=ON` でないソースではその位置は binlog のファイルと位置で、MySQL はトランザクションをコミットする前に binlog に書き込みます。その間に読んだ位置は、まだどのスナップショットにも見えないトランザクションをすでに含んでいたため、Full Load も CDC もそれをコピーせず、そのトランザクションは何の表示もなく失われていました (MySQL 8.0、8.4、Aurora MySQL 3 で再現)。Full load + CDC の実行は、位置を記録した直後、どのテーブルも読む前に `FLUSH BINARY LOGS` を実行するようになりました。MySQL は新しいファイルに切り替える前に、すでに binlog に入ったトランザクションがすべてコミットされるまで待ちます (通常は数ミリ秒で、その間は新しいコミットも待ちます)。テーブルはロックせず、データも書き込みません。binlog は新しいファイルに移り、FLUSH の実行はアクティビティログに記録されます。`gtid_mode=ON` の開始位置はもともと正確なため、FLUSH は実行しません。`gtid_mode=ON` を含むすべての Full load + CDC の実行は、その時点で準備状態の XA トランザクション (`XA RECOVER`) も最大 30 秒待ち (読み込みの開始後にコミットされるトランザクションはどちらにもコピーされないためです)、それでも残っていれば停止します。`XA_RECOVER_ADMIN` がない場合 (MySQL 8.0.19 以降) は警告を記録して続行します。Full load only の実行はどちらも行いません。
- **新しい前提条件: "CDC start point can be made exact"。** MySQL の Full load + CDC の実行ごとに確認します。`gtid_mode=ON` か `RELOAD` 権限があれば合格し、どちらもない場合、または `gtid_mode=ON` なしで enhanced binlog を使う Aurora MySQL では不合格になります (ツールはそこでは FLUSH に依存しません)。`RELOAD` がロール経由で付与されている可能性があり、通常の `SHOW GRANTS` では見えない場合は警告のみです。不合格の場合は開始位置を記録する Full Load の実行 (と *Reload specific tables*) を止め、Deploy と Start CDC は止めません。
- **Start CDC は、Automatic の開始位置がその待機なしで記録された場合に知らせます。** `gtid_mode=ON` でないソースで、Full load only の実行または以前のバージョンが記録した位置です。開始位置カードと Start CDC のダイアログは *This start point was recorded without waiting for in-flight commits* という警告とともに解決方法を示します: Full load + CDC で Drop & reload を選んで Full Load を再実行するか、CDC が追いついた後に CHECKSUM モードで検証します。カードとアクティビティログは、そのような位置をギャップなしとは呼ばなくなりました。Full load only の完了案内も同じことを伝え、Full Load の確認ダイアログは FLUSH を明記します。
- **開始位置を記録する前に終わった Full load + CDC の実行は、保留中のテーブルを残しません。** そのため *Retry unfinished tables* がそれらのテーブルを開始位置なしでロードすることはなくなりました。
- **CDC only の Full Load の再実行は、Full load only ではなく Full load + CDC で行うようになりました (MySQL)。** その Full Load が開始位置を正確にします。

### アップグレードの注意

- **`gtid_mode=ON` でないソースでの MySQL の Full load + CDC には `RELOAD` 権限が必要になりました** (RDS と Aurora で DB の作成時に作られる管理ユーザーは持っています)。ない場合は前提条件が不合格になり、実行はどのテーブルも読む前に停止します。`RELOAD` を付与するか、`gtid_mode=ON` に設定してください。
- **enhanced binlog を使う Aurora MySQL での Full load + CDC の実行には `gtid_mode=ON` が必要です** (または enhanced binlog を無効にします)。どちらもライターの再起動が必要です。
- **0.1.573 以前が `gtid_mode=ON` でないソースで記録した開始位置は、Start CDC で新しい警告を表示するようになりました。** すでにストリーミングしているスタックはそのまま続き、警告も表示しません。そのような位置から開始した場合は、CDC が追いついた後に CHECKSUM モードで検証し、そこで失われたトランザクションがないことを確認してください。
- **`scripts/run_full_load.py --watermark-out` は Full load + CDC として実行されるようになりました:** 同じ FLUSH、`RELOAD` の要件、拒否の条件が適用されます。また、リーダーシャードが 1 より大きい場合 (`DSQL_MIGRATOR_FULL_LOAD_READER_SHARDS`) は大きなテーブルを複数に分けて読むことがあり、その結果はそのウォーターマークから CDC が再適用して初めて一貫します。
- **`FLUSH BINARY LOGS` を行った Full load + CDC の実行の後は、書き込みのないソースでも Validation の *No source drift since snapshot* のチェックが警告することがあります:** FLUSH が binlog を新しいファイルに移したためです。このチェックは参考情報で、何も止めません。
- **アプリスタック: イメージのみの更新で十分です。** テンプレートは既定のイメージだけが変わり、IAM の変更はありません。シンクプラグインも変わらない (v54) ため、CDC インフラの再デプロイは不要です。実行中のジョブは先に終えるか止めてください。タスクの置き換えでジョブは終了します。

## v0.1.573

### 修正

- **デプロイしたアプリが 1 日に約 225 MB ずつ大きくならなくなり、1 GiB のタスクが数日ごとにメモリ不足になることもなくなりました。** アプリスタックのロードバランサーは各ノードから 15 秒ごとにクッキーなしで `/` を確認しており、確認のたびに新しいブラウザとして届くため、アプリはそのたびにセッションを丸ごと作り、そのセッションは再開のためメモリに残って解放されませんでした。誰も使っていなくても 1 日に約 225 MB 増え、既定の 1 GiB (`ContainerMemory=1024`) のタスクは数日ごとにメモリが尽きて ECS に置き換えられ、アプリのログには何も残りませんでした (そのたびに約 6 分間アクセスできず、実行中の Full Load は中断されました)。8 GiB では約 1 か月かかりました。ログには `The parent slot of the element has been deleted` のトレースバックも 1 分に何度も出ていました。ページはブラウザの websocket が接続したときにだけ作られるようになりました。ヘルスチェックは引き続き `200` を受け取り、何も残しません。ブラウザには以前と同じページが表示されます。ページの作成に失敗した場合は、空の画面ではなくエラーの案内が表示されます。
- **Connect: Port が選んだソースエンジンに従います。** PostgreSQL を選んでからページを再読み込みする (または 2 つ目のタブを開く) と、PostgreSQL のタイルは選ばれたまま Port だけが MySQL の 3306 に戻っていました。
- **イメージに macOS のフォルダーメタデータが含まれなくなりました:** 0.1.572 のイメージには `.DS_Store` ファイルが 3 つありました。

### アップグレードの注意

- **アプリスタック: イメージのみの更新で十分です。** 0.1.572 以降、テンプレートはコメント (と既定のイメージ) しか変わっておらず IAM の変更はありません。シンクプラグインも変わらない (v54) ため、CDC インフラの再デプロイは不要です。実行中のジョブは先に終えるか止めてください。タスクの置き換えでジョブは終了します。
- **0.1.572 以前のアプリは更新するまで大きくなり続けます。** 増えるのはプロセスのメモリだけで保存はされないため、再起動やタスクの置き換えで消えます。更新できるまでは、空いている時間にタスクを再起動すれば 1 GiB のタスクが上限に達しません。
- **ターゲットが healthy であることは、アプリが応答することしか示さなくなりました。** ヘルスチェックはページを作らなくなったため、ページの作成に失敗してもヘルスチェックは失敗しません。更新後はブラウザでアプリを開き、読み込まれることを確認してください。

## v0.1.572

### セキュリティ

- **推移的依存の `aiohttp` を 3.14.5 に更新**し (それが必要とする `yarl` も 1.25.1 に)、v0.1.571 の直後に
  Dependabot が配布 lockfile に対して挙げた 3 件の勧告を解消しました:
  - `GHSA-2g87-pp6c-29x5` — **high**。細工されたリクエストにより、aiohttp がメモリや CPU を過剰に、
    または際限なく使うことがありました。
  - `GHSA-5wr8-gcqf-gqf3` (CVE-2026-111064) — **high**。aiohttp のサーバーはリクエストの最初のバイトより
    前にはタイムアウトを適用しなかったため、アイドル接続を無期限に開いたままにできました。
  - `GHSA-494j-54xm-rwp3` (CVE-2026-111063) — low。クライアントの共有クッキージャーが `Secure` 属性を
    守らなかったため、そのようなクッキーが暗号化されていないリクエストで送られることがありました。
- **本プロジェクトでの実質的な露出は小さく、それでも適用しました。** `aiohttp` は NiceGUI と
  `python-socketio` の asyncio クライアント経由でのみ入ります。Web UI は aiohttp のサーバーではなく
  uvicorn が提供し、ツールは Socket.IO クライアント接続を開きません。配布イメージ内のライブラリに対する
  high の勧告は、到達可能性にかかわらずパッチを出す価値があります。
- lockfile のみの変更 — ファーストパーティのコード変更なし。シンクプラグインは変わらず (v54)、アプリの
  スタックはイメージのみの更新で済みます。全テスト通過、3.14.5 で UI を起動して Web スタックに影響が
  ないことを確認しました。

## v0.1.571

MySQL の `AUTO_INCREMENT` キーが既定で identity 列になり、Cut over は外部キーを数秒で追加して Aurora DSQL に検証させるようになり、sink プラグイン v54 は以前の sink が誤って (その多くは何の表示もなく) 書き込んでいた CDC の値を修正します。すでに進行中の移行では、このエントリの最後にあるアップグレードの注意の手順が必要です。

### Evaluation と Schema Conversion

- **準備度スコアが、ブロッカーを平均して覆い隠さなくなりました。** テーブルが 1,001 個あると最後の CREATE TABLE が適用時に失敗するのに、スコアは 100 (*Ready*) でした。データベース単位の制限 (テーブル 1,000 個、`public` を数えないスキーマ 10 個、またはビュー 5,000 個を超える場合。ターゲットにすでにあるものも数えます) は **Blocked** と表示して制限を明示するようになり、UNSUPPORTED のオブジェクトがあると成功を示すバンドは *Unsupported objects* になり、作業が必要なオブジェクトがある間はスコアが 99 以下にとどまります。
- **Evaluation が、Schema Conversion と Schema Apply が拒否または変更するものを報告するようになりました。** Schema Conversion 自身のチェックを使うため、2 つのステップの判断が食い違わなくなります: バイナリまたは `bytea` の主キー (`BYTEA_KEY`)、63 バイトを超える名前や切り詰めると衝突する名前 (`IDENTIFIER_LENGTH`、`NAME_COLLISION`)、制約のない PostgreSQL の `numeric` (`numeric(18,6)` として格納)、式インデックス、PostgreSQL の部分インデックスと btree 以外のインデックス (hash や BRIN のインデックスを btree にするものは助言にとどまります) と既定以外の照合順序、Aurora DSQL がインデックスにできない型に対するインデックス、変換が削除する DEFAULT (`DEFAULT_DROPPED`。MySQL のゼロ日付を含む)、MySQL の `TIME` 列 (`TIME_TYPE`)、そして大文字小文字が混在した名前を引用符なしのアプリケーション SQL が見つけられなくなる MySQL データベース (`MIXED_CASE_IDENTIFIERS`: 名前を引用符で囲むか、Schema Conversion の前にソースで名前を変えてください。ターゲットでは決して変えないでください)。
- **Aurora DSQL 上で別の種類のオブジェクトが占めている名前を、適用の前に報告します。** Aurora DSQL は 1 つのスキーマのテーブル・ビュー・インデックスを 1 つの名前空間に置くため、別の種類のオブジェクトがその名前を占めている間は、どちらの適用モードでもテーブルやビューを作成できません (以前の適用が残したものかもしれません)。Evaluation (*Names held on the target by another object*。エクスポートにも含まれます) と Schema Conversion (*Name held on the target by another object*) がそのオブジェクトを示し、解消の方法を伝えるようになりました。以前の Schema Conversion は、うまくいくはずのない Skip や Replace を提示していました。
- **ビューを、その変換が実際に行うことで判定するようになりました。** MySQL のビューには、8 つの関数名の一覧ではなく変換自身の注記 (`VIEW_NOT_CONVERTED`) が付きます。この一覧は、変換が翻訳する呼び出しをフラグ付けし、書かれたまま残す呼び出しを見逃していました。変換が型を変える列を読む PostgreSQL のビューは MANUAL (`VIEW_REMODELLED_COLUMN`) となり、変更前と変更後の型を示します。
- **PostgreSQL の行レベルセキュリティと独立したシーケンスを読み取るようになりました。** 行レベルセキュリティを持つテーブルは UNSUPPORTED (`PG_ROW_LEVEL_SECURITY`) です: Aurora DSQL にはこの機能がないため、指摘はアプリケーションで強制すべきポリシーを示し、ソースのユーザーがすべての行を読めるかどうかも伝えます。どの列にも所有されていないシーケンスは MANUAL の項目 (`PG_STANDALONE_SEQUENCE`) となり、それを引き継ぐ Aurora DSQL の `CREATE SEQUENCE` が付きます (次の値はシーケンス自体から読み、`RESTART` の後も同様です)。複数のテーブルが共有するシーケンスは、その呼び出し元を示します。失敗したカタログの読み取りは報告され (`PG_CATALOG_UNREAD`)、「なし」として読まれることはありません。
- **Evaluation は、CDC が失う、または拒否するものをフラグ付けします:** CDC が運べない PostgreSQL の列 (`CDC_UNCARRYABLE_COLUMN`。CDC ステップと同じ文言)、CDC が外す DEFAULT のない `NOT NULL` 列 (その場合、そのテーブルへの CDC のすべての insert と update が `23502` で拒否されます)、パーティションテーブルのパーティション保守 (パーティションの削除、TRUNCATE、切り離し、アタッチは変更イベントなしに行を変えるため、cut over まで止めてください)、そして期間を表す MySQL の `TIME` です。
- **指摘が、変換の実際の動作に従うようになりました。** Schema Conversion が型を変える PostgreSQL の enum・配列・`inet`・`money`・`xml`・範囲型・幾何型の列は、UNSUPPORTED ではなく MANUAL (元の型 → 新しい型) になり、`money` はすべての金額を保持できる `numeric(23,4)` になりました (`numeric(18,6)` は 10^12 以上の金額を拒否していました)。代わりになる型がない型は UNSUPPORTED のままです。FULLTEXT や SPATIAL のインデックスがあってもテーブルは UNSUPPORTED になりません: インデックスは出力されず (FULLTEXT のインデックスは、どの `MATCH … AGAINST` にも使われない btree になっていました)、失われる検索は MANUAL のギャップになります。何も値を生成しないキー (`BIGINT UNSIGNED`、複合キー) は、作業量に数えられるギャップです。`NO_PRIMARY_KEY` は、主キーを必要とするのは Aurora DSQL ではなくツールであることを伝え、昇格させる一意インデックスを示します。`OVERSIZED_LOB` は、大きな列が複数あるテーブルに対して Aurora DSQL の 2 MiB の行上限を示します。複数のデータベースにまたがる MySQL ソースは、MANUAL の作業ではなく助言です: Schema Conversion は各データベースをそれぞれのスキーマとして作成し (`db.table` は `schema.table` になります)、スキーマが 10 個を超える場合は代わりに *Blocked* の制限になります。
- **実行を取り消せるようになり、ソースの読み取りが軽くなりました。** **Cancel evaluation** は次のテーブルで読み取りを止め (Start over でも実行中のものが取り消されます)、実行中は 2 回目の Run を拒否し、失敗または取り消された再実行は前回のレポートを残します。進捗をテーブルごとに表示するため (*Reading the source catalog: n of N tables*)、大きなスキーマの読み取りが 15 分の無進捗上限で打ち切られなくなりました (以前は何も表示しない 1 つのステップでした)。ソースは autocommit で読み取り、ロック待ちは最大 5 秒に制限するため、PostgreSQL ソースが読み取りの間ずっと、ビューが読むすべてのテーブルに共有ロックを保持することはなくなり (MySQL ソースのメタデータロックも同様です)、タイムアウトした待機は明確なメッセージとともに実行を失敗させます。読み取り中に削除されて作り直されたテーブルやビューは、読み直すか報告し (`CATALOG_CHANGED_DURING_READ`)、何も言わずに抜け落ちることはありません。
- **不足している権限を報告します。** ソースが定義を返さなかったビューは MANUAL (`VIEW_DEFINITION_UNREADABLE`) となり、ユーザーが一覧できない MySQL のトリガー・イベント・ルーチンは `SOURCE_VISIBILITY` の項目になります。判定は、MySQL が適用するとおりの権限 (有効なロール、部分的な取り消し (partial revokes)、最も具体的なデータベース権限) で行います。
- **Evaluation は、このセッションでテストした接続でのみ実行されます。** 再起動の後はソースのパスワードが失われているため、実行は数分経ってからドライバのエラーで失敗していました。今は Connect で接続のテストが通るまで、Run は通知とともに無効になります。
- **オブジェクトが数千個あっても、オブジェクト一覧が速いままになりました。** 行の指摘は最初に開いたときに組み立て、各セクションは 1 ページに 50 オブジェクトを表示します (5,000 オブジェクトのレポートは描画に 25 秒かかっていましたが、今は 0.1 秒未満です)。名前の検索はルール ID にも一致し (`BYTEA_KEY` と入力すると、1 つの修正が当てはまるすべてのテーブルが一覧されます)、エクスポートには引き続きすべてのオブジェクトが載ります。
- **ステップが完了すると、各ステップのヘッダーに次のステップ名を示す Next ボタンが表示されるようになりました**。Re-run の隣にあり、ページの上部からそのステップを開けます。内容の下にある Next ボタンもそのまま残ります。
- **レポートが、何を対象にしたものかを示すようになりました。** すべてのエクスポートは、ソース (エンジンとアドレス。認証情報は含みません)、ターゲット、評価とエクスポートの日時、ツールのバージョン、準備度のバンドで始まります。ファイル名にはデータベースとエクスポートの日時が入り、テキストと HTML のエクスポートはオブジェクトを画面と同じ順序で一覧します。Connect が評価したものとは別のソースまたは Aurora DSQL クラスターを指しているときは、スコアがそのことを示します (*This report describes another source*、または *Readiness was assessed against another cluster*。後者では、データベース制限はそのクラスターのオブジェクトで数えられています)。更新はレポートに読み取ったソースを記録し直し、その実行中に完了した Evaluation を上書きすることはありません。
- **名前にドットを含む PostgreSQL のテーブル** (`orders.v2`、あるいは `public` 内の `public.orders`) を、そのテーブル自身の列の型、identity、外部キーで読み取るようになりました (以前は `timestamptz` を `timestamp` として扱い、identity も失っていました)。
- **MySQL の生成列は、指摘とソース DDL にその式を表示します** (以前の指摘は `SHOW CREATE TABLE` を見るよう案内していました)。ターゲットの列は PostgreSQL の式を追加するまで通常の列のままで、式を追加すると、どの移行タイプでも Full Load と CDC はその列を Aurora DSQL に任せます。
- **MySQL の `AUTO_INCREMENT` キーは、既定で値の生成を続けるようになりました**。PostgreSQL の serial や identity のキーはすでにそうなっていました。Full Load と CDC はソース自身の id を書き込み、identity の同期がシーケンスをそれらの先へ進めます。`AUTO_INCREMENT` と異なる点が 3 つあり、変換の注記がそれを伝えます: キーへの明示的な `NULL` または `0` (列を省くか `DEFAULT` と書いてください)、`LAST_INSERT_ID()` (`RETURNING` を使ってください)、そしてアプリケーションが指定する id で、これはカウンターを進めません。`TINYINT(1)` のキーは `boolean` ではなく `bigint` の identity になります。`BIGINT UNSIGNED`、整数以外、または複合のキーと、**Composite key** に切り替えたテーブルは値の生成を持たず、ギャップとして判定されます。**Keep source PK** はテーブルごとに保存されます。
- **PostgreSQL の生成されるキー:** `serial` のどの書き方 (`nextval` を囲むキャスト、遅延バインディングの形) でも identity を保ちます。シーケンスから値を得る `numeric` のキー (Oracle から移植したスキーマ) は、値の生成を失う代わりに `bigint` の identity になり、値が収まりえない場合にだけ損失と判定されます。書式化した `nextval` から値を得るテキストのキーは型を保ち、DEFAULT は削除されて注記に示されます (以前は Aurora DSQL が拒否するテキストの identity になっていました)。
- **Aurora DSQL 上の名前。** ビューは引用符付きの名前で作成し、衝突するインデックス名は `<table>_<index>` になります (アップグレードの注意を参照)。名前を変えたインデックスは、Schema Conversion、Full Load、主キーのピッカーで同じです。最初の 63 バイトが一致する名前のテーブルとビューは、作成もロードもされないプレースホルダーになります。スキーマ 10 個の制限では既存のスキーマを作成済みとして数え、**Replace** の確認は削除するすべてのテーブルを示します (以前は 63 バイトを超える名前が抜けていました)。
- **PostgreSQL のビュー、列の DEFAULT、生成式は、PostgreSQL が書いたとおりに Aurora DSQL へ届くようになりました。** SQL パーサーを通して書き直していたため、一部が黙って変わったり壊れたりしていました (`jsonb` のキーのキャストが式全体に移り、`date_part` と `CURRENT_TIME` は構文エラーになり、3 引数の `date_trunc` はタイムゾーンを失いました)。しかも、すべて *Automatic* と判定されていました。ビューに残る書き換えは変換された enum 型へのキャストだけで、これは text へのキャストになります (DEFAULT は、呼び出すものが Aurora DSQL にない場合は引き続き変更されます: 下の DEFAULT を参照)。ソースのペインには本来のテキストが表示されます。
- **ビューは、そのビューが読むビューの後に作成されるようになり**、**Replace** は読む側のビューを先に削除します (名前の順で後ろにあるビューを読むビューは、2 回目の適用まで失敗していました)。
- **インデックス:** PostgreSQL の部分インデックスは述語を保ちます (以前は述語が削除されたため、部分 UNIQUE インデックスがすべての行に対して一意性を強制していました)。Aurora DSQL がインデックスにできない型 (`json`、`jsonb`、`interval`、`timetz`) に対するインデックスは出力しなくなり、そのような型を含む主キーは UNSUPPORTED です (その CREATE TABLE は拒否されていました)。PostgreSQL の enum 列のインデックスは、UNIQUE のものも含めて抜け落ちなくなりました。
- **DEFAULT:** `uuid_generate_v4()` と、pgcrypto のスキーマ修飾付きの `gen_random_uuid()` は、同じバージョン 4 の UUID を返す組み込みの `gen_random_uuid()` になります (以前は CREATE TABLE が失敗していました)。ほかの `uuid-ossp` の生成関数と `pg_catalog` 以外の関数は、復元方法の注記とともに削除されます。`jsonb` になる列の配列の DEFAULT は、空なら `'[]'::jsonb` になり、それ以外は削除されます (以前は CREATE TABLE が失敗していました)。キャストの DEFAULT は型名全体で判定します (以前は `0::double precision` が削除されていました)。
- **MySQL のビューの関数を、MySQL が計算するとおりの形に書き換えるようになりました**。各形は MySQL 8.4 と PostgreSQL 17 で同じ行を使って確認しています: `YEAR()`、`HOUR()` などの日付部分は `EXTRACT`、`STDDEV` / `VARIANCE` は母集団の形 (以前は標本の形で書いていました)、`CAST(x AS CHAR)` は `text` (以前は `char(1)` でした)、`CAST(x AS UNSIGNED)` は `numeric(20)`、`CONCAT_WS` は NULL を飛ばす形、`GREATEST` / `LEAST` は NULL の引数に対して NULL を返す形、`LENGTH` はバイト数、`JSON_ARRAY` / `JSON_ARRAYAGG` は `JSON_BUILD_ARRAY` / `JSON_AGG`、`'+hh:mm'` オフセットの `CONVERT_TZ` はそのオフセットによる変換 (PostgreSQL は `'+09:00'` を 9 時間西の POSIX タイムゾーンとして読むため、`CONVERT_TZ(d, '+00:00', '+09:00')` は 18 時間ずれていました)、`DATE_FORMAT`、`STR_TO_DATE`、`FROM_UNIXTIME` の書式は指定子ごとの翻訳 (`TO_CHAR` / `TO_DATE`)、`NOW()`、`CURRENT_TIMESTAMP`、`CURTIME()` は MySQL と同じくセッションの時計をその精度に切り詰めたもの (`DATE_TRUNC('second', LOCALTIMESTAMP)`)、そしてリテラルのパスに対する `->>` です。ビューに保存された `SELECT` の修飾子 (`STRAIGHT_JOIN`、`HIGH_PRIORITY`、…) は省きます (以前はその CREATE VIEW が失敗していました)。全体の一覧は[第 2 章](docs/manual/ja/02-evaluation-and-schema-conversion.md)にあります。
- **忠実な形がないものは、Automatic と判定せずに報告します:** 翻訳されずに残る呼び出し (`FIND_IN_SET`、`SUBSTRING_INDEX`、`JSON_SET`、ストアド関数)、Aurora DSQL のパターンがない書式指定子 (`%U`、`%V`、…)、Aurora DSQL がたどれない JSON パス、比較や並べ替えに使う JSON 値、`FLOAT` の `MOD`、列に対する `STR_TO_DATE` (MySQL が NULL を返すところで Aurora DSQL はエラーを発生させます)。
- **MySQL のビューの数値は、MySQL が計算するとおりになります。** `/` は `numeric` による MySQL の正確な除算となり、MySQL が保つ小数桁 (切り捨て) を持ち、除数がゼロなら NULL になります。`%`、`MOD`、`DIV` も同様です。正確な値の `AVG` は、その `SUM` を `COUNT` で割る同じ除算です。`FLOAT` は倍精度で合計・乗算します。MySQL がそれを読むクエリにマージするビューは、そのクエリにすべての桁を渡し、MySQL が実体化するビュー (`ALGORITHM=TEMPTABLE`、またはグループ化・集約を行うか `DISTINCT` のビュー) だけが、出力を MySQL が表示するスケールで格納します。`TINYINT(1)` (Aurora DSQL では `boolean`) と比較は、算術と集約の中では数値になり (`SUM(qty > 2)` は行を数えます)、`TINYINT(1)` に書き込む数値 (`SET paid = 1`、`INSERT`) は対応する boolean になります。
- **MySQL のビューの文字列と日付は、MySQL が読むとおりになります。** MySQL が文字列にする `COALESCE`、`IFNULL`、`CASE`、`IF` は、置かれた場所に応じて読みます (算術では数値、日付関数では日付、表示される場所では MySQL のテキスト)。そのため `IFNULL(d, '')` が CREATE VIEW で失敗しなくなりました。`STR_TO_DATE` は書式に応じて `TIME`、`DATE`、`DATETIME` のいずれかになり、セッションのタイムゾーンで解析されます。型を判別できない列 (別のビューの列) は、文字列関数の中 (`x || ''`) と `LIKE` / `REGEXP` の下 (`CAST(x AS TEXT)`) ではテキストとして読みます。1 つの MySQL データベースから読み取ったビュー (Connect で **Database** を設定した MySQL ソース) は、Aurora DSQL 上でそのデータベースのテーブルを読みます: MySQL はビューが読むテーブルをデータベース名なしで保存するため、以前のビューは検索パスで見つかったテーブルを何でも読んでいました。
- **編集したターゲット DDL が、書いたとおりに適用されるようになりました。** ステートメントの上のコメントによって、そのステートメントが Schema Apply の拒否するものになることはなくなりました (以前はその後 Full Load が、編集で加えたインデックスのない生成 DDL にフォールバックしていました)。末尾の `--` コメントが外部キーのセクションが加える `;` を飲み込むことはなくなり、ステートメントは本当のセミコロンでだけ分割されます (リテラル、ドル引用符の本体、コメントの中では分割しません)。
- **主キーのピッカー**は、各テーブルの保存済み CREATE TABLE が使う方式の注記を表示し (以前は既定の方式の注記を表示し、identity の隣に *kept as a plain integer* などと出ていました)、**Composite key** の先頭列は、Aurora DSQL がインデックスにできる型で 1 KiB のキーに収まる場合にだけ提示します (長すぎる先頭列では、拒否のコメントがテーブル唯一の DDL として保存されていましたが、それは復元時に破棄されるようになりました)。

### Query Converter

- **ステートメントにも、ビューと同じ MySQL の式の書き換えを適用するようになりました**。Evaluation が読んだ列の型を使うため、両者が式について食い違うことはなくなります。翻訳できない呼び出し、Aurora DSQL のパターンがない日付の指定子、結果が異なることになる構文は MANUAL です (`UNTRANSLATED_CALL`、`UNMAPPED_DATE_FORMAT`、`MYSQL_SEMANTICS`)。
- **Aurora DSQL が別の形に畳み込む、または別の対象に結び付ける名前を、それぞれのスコープで読んだうえでフラグ付けします。** 新しい MANUAL の注記: 引用符なしで大文字小文字が混在したテーブル名や列名 (`MIXED_CASE_NAME`)、または同様の結果ラベル (畳み込まれて返ります。`MIXED_CASE_LABEL`)、大文字小文字だけが異なる別名 (`CASE_ONLY_ALIASES`)、使う場所では引用符で囲み、定義する場所では囲んでいない名前 (`QUOTE_MISMATCH`)、MySQL はその先まで読むのに Aurora DSQL がそこで止まる内側の別名 (`SHADOWED_ALIAS`)、そして列が大文字小文字の違いだけで一致しうる `NATURAL JOIN` (`NATURAL_JOIN_CASE`)。テーブルの別名、CTE の名前、選択リストの別名は、それを定義するスコープで解決するため、それ自体はフラグ付けされません。
- **MySQL 専用のステートメントは MANUAL とし、注記に Aurora DSQL の形を示します。** 対象は次のとおりです: 複数テーブルの `UPDATE … JOIN` や `DELETE t FROM … JOIN` (`MULTI_TABLE_DML`)、`DELETE` / `UPDATE … ORDER BY` / `LIMIT`、`INSERT IGNORE`、`REPLACE`、`PARTITION (p)` の指定 (`MYSQL_ONLY_DML`、`MYSQL_ONLY_SELECT`。パーティションの指定を省くとすべての行に触れることになります)、前の代入が変えた列を `SET` が読む `UPDATE` (MySQL は左から右へ代入します)、`GROUP BY … WITH ROLLUP` (`GROUP BY ROLLUP (…)` と書くので **Test on target** で確認してください。`WITH_ROLLUP`)、`@rn := @rn + 1` のようなユーザー変数 (`USER_VARIABLE`)、`EXPLAIN` / `DESCRIBE`、そして `SET_VAR`。一意キーをずらす `UPDATE … ORDER BY` には注記に 2 段階の書き換えが付き、`INSERT INTO t () VALUES ()` は `INSERT INTO t DEFAULT VALUES` になります。
- **MySQL だけを制御する修飾子とヒントは省きます:** `HIGH_PRIORITY`、`STRAIGHT_JOIN`、`SQL_SMALL_RESULT` / `SQL_BIG_RESULT` / `SQL_BUFFER_RESULT`、`SQL_NO_CACHE`、`LOW_PRIORITY`、`QUICK`、`DELAYED`、オプティマイザヒント (以前は列の別名として読まれるか、解析に失敗していました)。`SQL_CALC_FOUND_ROWS` は MANUAL です (`FOUND_ROWS()` には Aurora DSQL の形がありません)。`SQL_CACHE` は、MySQL 8 が列名として読む場所では書かれたまま残し、それ以外の場所では MySQL 5.7 の修飾子として報告します。
- **`HAVING` と `GROUP BY` を MySQL と同じように読むようになりました** (ビューでも同様です): `HAVING` の中の別名はその式に置き換えて書き、修飾のない `GROUP BY` の名前はまず `FROM` の列として扱い、`GROUP BY` も集約もない `HAVING` は MySQL と同じく行のフィルター (`WHERE`) とし、何もグループ化しない場所の `ANY_VALUE(x)` は `x` とします。MySQL が名前をどちらにも読みうる場合、そのステートメントは MANUAL となり、注記が両方の読み方を示します。
- **`SELECT … FROM DUAL` は `FROM` を外します** (Aurora DSQL には `dual` テーブルがありません)。一方、バッククォートで囲んだ `` `dual` `` は実在のテーブルなので `FROM` を残します。
- **コンバーターが入力によって失敗しなくなりました。** 予期しないエラーは MANUAL の結果になり、閉じていない文字列やバッククォートは解析エラーになります。以前はどちらも、Convert ボタンの処理から例外として漏れていました。

### Full Load

- **MySQL の `ENUM` や `SET` の主キー列を、MySQL がソートする順序でページ送りするようになりました。** MySQL は `ENUM` をメンバー番号で、`SET` をビットマスクで並べますが、カーソルはラベルをテキストとして比較していたため、ページ境界で行がエラーなしにスキップされていました。今は、`ENUM` で始まるキーはメンバーを 1 つずつ読み、後ろの位置の `ENUM` はカーソルのメンバーより後のメンバーで、`SET` は `CAST(col AS UNSIGNED)` で読みます。メンバーは各テーブルの開始時にライブのカタログから読み、正確に読めないメンバー一覧、一覧にない値、照合順序が等しいとみなす 2 つのメンバーがあると、行が欠けたままロードする代わりにテーブルを停止します ([§3.2](docs/manual/ja/03-full-load.md#32-ストリーミングエクスポート--テーブルサイズによらず一定のメモリ))。
- **PostgreSQL の複合キーは、主キーのインデックスで処理できる行値比較でページを進めるようになり**、ページがキーを先頭から読み直すことはなくなりました (2M 行に 32.8 秒かかり、250k 行ごとに前より遅くなっていましたが、今は 5.2 秒です)。
- **すべての MySQL ソースセッションが `REPEATABLE READ` で読み取るようになりました。** MySQL はそれより低い分離レベルでは `START TRANSACTION WITH CONSISTENT SNAPSHOT` を無視するため、`READ-COMMITTED` のソースでは、各テーブルの読み取り、開始点、Validation のテーブルごとの読み取りが 1 つの一貫したスナップショットになっていませんでした: 読み取り中にキーが変わった行は、行数が等しいまま 2 回コピーされるか、まったくコピーされませんでした。今はソースの設定にかかわらず、それぞれが 1 つのスナップショットになります (`READ-COMMITTED` のソースにとってのコストはアップグレードの注意に記載しています)。
- **MySQL の `FLOAT`、`TIME`、`BIT` のキー列。** 後ろに別のキー列が続く単精度の `FLOAT` キー列は、1 ページを超えるテーブルを、対処法 (ソースで `DOUBLE` または `DECIMAL` にするか、別の主キーにする) を示して停止するようになりました: MySQL はその値を有効数字 6 桁に丸めて返すため、カーソルはその値の残りの行を読み飛ばしていました (`(f FLOAT, n INT)` で 20 行中 10 行しか読みませんでした)。最後の (または唯一の) キー列である `FLOAT` は以前どおりロードされます: ページがカーソルと同じ値として読み取られる行から始まると、それらの行 (ロード済みの行か、Aurora DSQL が同じキーとして保持する行) は飛ばします。PostgreSQL の `real` キー列のカーソルはテキストとしてバインドし、PostgreSQL はそれを格納された値として読み取るため、そのようなキーも正確にページを進めます。後ろに別のキー列が続く `real` は、エラーなしにある値の残りの行を読み飛ばすことがありました。`TIME` キー (負の値を含む) と `BIT` キーは、MySQL が正確に比較する期間のテキストと整数としてバインドします。以前は負の `TIME` が 1 時間早い値で、`BIT` が文字列として送られていたため、そのようなテーブルが終わりなくループすることがありました。
- **稼働中の CDC ストリームと並行してロードを実行しなくなりました。** CDC のストリーミング中は、**Retry unfinished tables**、**Reload specific tables**、テーブルの **Reload** とその確認ダイアログが *Stop CDC first (CDC step → Stop CDC), reload, then Start CDC again* と示し、ダイアログは *Re-run anyway (CDC is live)* を提示しなくなりました。Start CDC、Stop CDC、Delete CDC infrastructure の実行中は、**Re-run all tables** と Start / Re-run Full Load を含むすべての Full Load の操作がその完了を待ち、Full Load の実行中は Start CDC が待ちます。sink と並行したロードはターゲットに欠けている行だけを挿入するため、コピー中にソースが削除した行が、CDC が削除を適用した後に戻ってくることがありました。これは COUNT か CHECKSUM でしか分からない余分な行です。
- **Full load + CDC で、大きな MySQL テーブルを並列の範囲に分けて読めるようになりました。** *Reader shards per large table* と *Tables in parallel* がどちらも 1 より大きいとき、実行に binlog の開始点があれば、先頭のキー列が整数の大きなテーブルは主キーの範囲に分割され、各範囲がそれぞれのスナップショットから読まれます: どの読み取りよりも前に取ったその開始点からの CDC がすべての変更を再生し、スナップショットの間に変わった行を正します。先頭列を含まない一意キー (`UNIQUE (email)` など) を持つテーブルはリーダー 1 つのままで、ソース接続が切れた範囲は読み直さずに失敗し (**Retry unfinished tables** がテーブルをもう一度ロードします)、アクティビティログとテーブル一覧がどのテーブルを分割して読んだかを示します。そのようなテーブルを CDC の再生から外すことになる経路は、リーダー 1 つでロードし直すまですべて拒否されます。また、そのテーブルをリーダー 1 つで読む Retry や Reload は、すべての **Re-run Full Load** や **Re-run all tables** と同様に、そのテーブルを削除してロードし直す (Append は提示しません) ため、分割して読んだ行が CDC の再生なしに残ることはありません ([§3.8](docs/manual/ja/03-full-load.md#38-並列ロード))。
- **Drop & reload は、再ロードしたテーブルの上のビューを保つようになりました。** そのテーブルを読むビューと、それらのビューを読むビューを、読む側から先に削除し、Schema Apply が実行したとおりに依存関係の順で作り直し (編集したビューとその補助ビューを含む)、作り直せなかったビューはログに記録します。再ロードが、同じ名前のテーブルを読む別のスキーマのビューを削除して作り直すことはなくなりました。
- **`interval` または `text` にリマップした MySQL の `TIME` を、CDC の sink と同じ形で書き込むようになりました** (`[-]HH:MM:SS[.f]`、時間は打ち切りません)。そのため、ツールが期間値に勧めるリマップが Validation を通り、ちょうど `24:00:00` の値はテーブルを失敗させずに `time` 列へ書き込まれます。
- **Full Load の記録が、ほかの実行に押し出されなくなりました。** すべての Evaluation と Validation の実行がロードと同じように保存され、アプリが再起動後も保持する完了済みジョブ 100 件に数えられていたため、それらが多くなると Full Load の記録と、Start CDC に必要な開始点が押し出されていました。今はそれらを保存しません。
- **Data Migration ステップが、更新のたびにスキーマ全体を変換しなくなりました。** その外部キーのカードは、1.5 秒ごとの Full Load のポーリングのたびにすべてのテーブルを変換してキーを数えていました (1,000 テーブルで約 2.9 秒)。今はスキーマ、選択、外部キーの選択肢、編集のいずれかが変わるまで、その数を保持します。

### CDC

- **Sink プラグイン v54** (入手するには Delete CDC infrastructure の後に Deploy CDC infrastructure します。アップグレードの注意を参照)。0.1.568–0.1.570 の sink (v53) は、次のように動作していました:
  - 最初の PostgreSQL の `timestamptz` の `infinity` でタスクを停止していたため、そのタスクが担当するすべてのテーブルが止まり、`timestamp` の `+infinity` を 294247 年として保存し、`-infinity` と `date` の infinity をデッドレターにしていました。今はこれらを、Full Load と同じく Aurora DSQL 自身の `infinity` / `-infinity` として、ストリーミングの行でもスナップショットの行でも同じように書き込みます。sink が変換できない値は、タスクを停止する代わりに、列名を示してその行だけをデッドレターにします。
  - 1582-10-15 より前の MySQL の `DATETIME` や PostgreSQL の `timestamp` / `timestamptz` を数日ずらして書き込み、1582-10-05 から 1582-10-14 までの日付を 10 日後の日付として書き込んでいましたが、デッドレターにはなりませんでした (キー列では update が 2 つ目の行を追加していました)。今はワーカーのタイムゾーンにかかわらず、タイムスタンプを UTC の先発グレゴリオ暦で、日付を日付としてバインドするため、正確な値で書き込まれます。
  - Schema Conversion で `text` や `varchar` にリマップした MySQL の `DATE` や PostgreSQL の `date` を、すべてタイムゾーンの接尾辞付き (`2024-01-01 +00`) で書き込んでいました。今は Full Load と同じく `2024-01-01` と書き込み、`text` にリマップした `DATE` キーの delete は、何にも一致しないままにする代わりにデッドレターになります (`42883`)。
  - 大きな JSON の値でコミットが止まることがありました: JSON の値 (MySQL の `JSON`、PostgreSQL の `json` / `jsonb`、`jsonb` として書き込む配列) を数バイトとして数えていたため、100 KiB の文書約 140 個の取得が Aurora DSQL の 10 MiB のメッセージ上限を超える 1 つのステートメントになり、際限なく再試行されてデッドレターにもならず、もっと小さな文書でも 3,000 行のチャンクが 10 MiB のトランザクション上限 (`54000`) を超えることがあり、その場合は 1 トランザクションに 1 行ずつ再生していました。今は JSON の値をそのサイズで、sink のトランザクションあたり 8 MiB のバイト予算に数えます。
  - Aurora DSQL が接続を開くことを拒否している間 (`28xxx`、`53300`、`53400`: IAM トークン、接続数の超過、接続レート)、すべての行をデッドレターにし、IAM トークンに署名できないとき (`08001`) はタスクを停止していました。今はどちらも新しく署名したトークンで再試行し、CDC ステップの stall の通知が最初の 3 つを示します。
  - PostgreSQL の `point` を `(x,y)` のテキストではなくバイト列として書き込み、2 のべき乗の float 配列要素を Full Load とは異なる桁で書き込んでいました。1 日の範囲外の MySQL の `TIME` を、列の型が変わったかのようにデッドレターにしていました。また、このバージョンの Schema Conversion が `bigint` の identity にする `numeric` キーの delete のたびに、テーブル全体をスキャンしていました。今は `point` とそのような要素を Full Load と同じように書き込み、1 日の範囲外の `TIME` は interval としてバインドし (`interval` にリマップした列には格納され、`time` 列では理由を明示して拒否されます)、そのようなキーは整数としてバインドするため、delete は主キーで処理されます。
- **MySQL の 0–99 年がそのまま保たれるようになりました** (CDC スタックのテンプレートが `enable.time.adjuster` を `false` に設定します。次の Start CDC で適用されます)。
- **文書化: PostgreSQL のスナップショットは、どの sink プラグインでも一部の古い日付をずらします。** Debezium のスナップショットがコピーする行 (すべての CDC only の Start、再スナップショット、Manual の開始点) は JDBC で読み取られるため、1582-10-05 から 1582-10-14 までの `date` や `timestamp` は 10 日後の値になり、BC の値は紀元前の表示を失い、1582-10-15 より前の `timestamptz` は数日ずれます。そのようなテーブルは Full load + CDC で移行し (そのスロットの引き継ぎはスナップショットを取りません)、CHECKSUM で検証してください。
- **文書化: CDC は PostgreSQL 17 以降の `interval` の `infinity` をゼロの interval として運びます** (`00:00:00`)。デッドレターにはならず (Full Load はその行を隔離します)、CHECKSUM でしか分かりません (マニュアルは、そのような値が変更されることはないと述べていました)。CDC を開始する前に、無限の interval を (たとえば有限のセンチネル値に) リモデリングしてください。
- **CloudFormation には長すぎるテーブル一覧を、最初に検出するようになりました。** **Deploy CDC infrastructure** と **Start CDC** は、テーブルごとの一覧が 4,096 バイトのパラメータ 1 つに収まらないキャプチャを、アップロードやスタックの呼び出しの前に拒否します (以前は遅れて素の `ValidationError` で失敗し、Full load + CDC ではロード全体の後になることもありました)。Deploy は、Full Load が記録した推定行数、それがなければクリックの時点で AWS の呼び出しより前に読み取るソース自身の推定値で、パーティションの計画を判定します。それまではフォームが *Possibly too many tables for one CDC pipeline* と警告します。Start CDC は自身が送る 2 つの一覧を判定し、Full load + CDC のロードの前には Full Load ステップが警告して、ロードしてからチェックを外す経路を示します ([第 6 章 §6.2](docs/manual/ja/06-limitations.md#62-移行プロセスの制限))。
- **生成列:** CDC は、適用 DDL が `GENERATED` にするすべての列を、キャプチャ、除外のプレビュー、デプロイ済みスタックのチェックで共通の 1 つのルールにより外し (以前は Schema Conversion で `GENERATED` にした列もキャプチャしていたため、そのテーブルのすべての変更が `428C9` でデッドレターになっていました)、編集で通常の列に戻した列はキャプチャします。それらの列が Aurora DSQL のテーブルが計算する列と異なる場合、Start CDC は列名を示して拒否します。生成列への書き込みが拒否された場合 (`428C9`) は独自のドリフト種別となり、`ALTER COLUMN … DROP EXPRESSION` による修復が示されます。
- **CDC が運べない PostgreSQL の列:** `box`、`circle`、`line`、`lseg`、`path`、`polygon`、`tsquery` (スカラーと配列) も NULL で届くため、示されるようになりました。CDC が外す DEFAULT のない `NOT NULL` 列は、拒否されるもの (すべての insert と update で `23502`) として報告され、適用前にその `NOT NULL` を外すことが対処法として示されます。キャプチャするすべてのテーブルについてソースコネクタを停止させる `NOT NULL` の `bit(n)[]` 列 (またはそれに対するドメイン) は、必須のチェック *Every column's type can be carried by CDC* の失敗になります。
- **MySQL: `binlog_row_value_options=PARTIAL_JSON` は *Binary log uses ROW format with full row image* を失敗させるようになりました。** その設定では MySQL が JSON の更新を CDC が適用できない差分として記録するため、それらの更新が失われていました (そして Validation は JSON をチェックサムから外します)。設定を空にしてから、ソースを再起動するか、アプリケーションのコネクションプールを入れ替えてください: 変更の前に開いた接続は部分的な更新を記録し続けます。
- **CDC モニターが、MySQL の `BIGINT UNSIGNED` をキーとするテーブル (Aurora DSQL では `numeric(20,0)`) の high-water マークを表示するようになりました**。以前は「–」と表示していました。

### Validation

- **複合主キーのテーブルを、ページ単位で数えてチェックサムするようになりました。** 以前は各側をテーブル全体の 1 つのステートメントで読んでいたため、大きなテーブルでは Aurora DSQL の 300 秒のトランザクション上限を超え、比較することができませんでした。今は各側が自分の行を自分のキー順に読み (Aurora DSQL では 1 ステートメントあたり最大 5,000 行)、合計を比較します。Aurora DSQL は行値比較をキーの最初の行から読むフィルターとしてしか処理しないため、Aurora DSQL では各ページがキーのプレフィックスごとに主キーの範囲を 1 つずつ読みます (`k0 = … AND k1 > …`、続いて `k0 > …`)。CHECKSUM モードでは、1 回のページ単位の読み取りで行数とチェックサムの両方が得られます ([§5.1](docs/manual/ja/05-validation.md#51-比較する対象))。
- **Aurora DSQL は、そこにある主キー (テーブルごとに読み取ります) でページを進めるようになりました**。そのため Schema Conversion で再キー化したテーブルは新しいキーで数えられます。ターゲットが一意に保たないキーでページを進めると、ページ境界で重複行を飛ばし、誤った MATCH を報告することがありました。
- **誤ってページを進めていたキーを、正確にページ送りするようになりました:** 単一列の MySQL の `ENUM` や `SET` のキー (チェックサムがテーブルの一部しか読んでいませんでした)、単一列の `FLOAT` / `real` のキー (各ページの最後のキーが丸められて返り、次のページがその行をもう一度読んでいたため、同一のデータで誤った MISMATCH になるか、同じ数の行が欠けているときに誤った ROW_COUNT の MATCH になりました)、そして MySQL の `TIME` と `BIT` のキー (単一列の `TIME` キーのチェックサムは終わらず、単一列の `BIT` キーは誤った MISMATCH を出していました)。Aurora DSQL と PostgreSQL ソースでは、ページの最後のキーをテキストで受け取り、列自身の型で読み戻すようになり、MySQL のカーソルは MySQL が比較するとおりにバインドします。
- **ページは、限られた時間のうちに安全側で失敗する (fail closed) ようになりました。** ソースの `COUNT(*)` をページより先に読み、それより多くの行を読んだページ、別の行数で終わるページ、カーソルの先へ進まないページはただちに止まります: その場合、PostgreSQL ソースのテーブルはエラーとなって一致にはならず、MySQL ソースのチェックサムは正確な 1 つのステートメントにフォールバックします (理由はログに残ります)。単精度の `FLOAT`、降順、プレフィックスの部分を持つ MySQL のキーは 1 つのステートメントでチェックサムし、そのステートメントは実行中に進捗を報告しません。
- **孤立チェックを外部キーごとに実行するようになりました。** 親テーブルが Aurora DSQL 上にないキーは未チェックとして報告され、判定を変えません。それ以外の失敗はそのテーブルだけを不一致とし、失敗したすべてのキーを示して、実行は続きます (以前は最初の失敗でレポートなしに実行全体が終わっていました)。比較は一致したが孤立チェックを実行できなかったテーブルは *orphan check could not run* と表示され、How to recover はそのテーブルに埋め戻すものを提示しません。
- **停止と切断されたセッション:** Stop は 1 ページ以内に効くようになりました (以前はテーブルが終わるのを待っていました)。サーバーが終了させたセッション (`57P01`–`57P03`) は再接続してステートメントを再実行します。Aurora DSQL のステートメントの上限 (`54000`、`53200`) は、スキャンをもう一度実行する (300 秒の待ちが 2 回) 代わりにすぐ報告します。主キーのないテーブルが 300 秒の上限に達すると、ヒントが表示されます。
- **MySQL の `TIME` を正確に比較するようになりました。** `TIME` は `TIME_FORMAT` でレンダリングし (`DATE_FORMAT` は `24:00:00` を翌日の `00:00:00` にしていました)、`interval` や `text` にリマップした `TIME` は、両側で符号付きのマイクロ秒として比較します。
- **PostgreSQL: 1 つのテーブルの読み取りの失敗が、その後のテーブルを失敗させなくなりました。** 各テーブルはそれぞれのセーブポイントの中で読み (以前はその後のすべてのテーブルが `25P02` で失敗していました)、接続が切れた場合は残りの各テーブルがそれぞれのエラーで失敗します。

### Cut over

- **外部キーを先に追加し、後で検証するようになりました。** 以前の処理は、各 `ADD CONSTRAINT … NOT VALID` の前にすべての子テーブルの孤立行を数えており、書き込み凍結の中ですべての子テーブルをスキャンしていました (15.5M 行の子テーブルに対するキー 15 個で 8〜28 分かかっていました)。今の **Apply foreign keys** は、親の一意インデックスが有効になった時点で、行を 1 行も読まずに各キーを `NOT VALID` で追加するため、キーは数秒で配置され、キーを破る新しい書き込みをすべて拒否します。その後、キーごとに `ALTER TABLE ASYNC … VALIDATE CONSTRAINT` を送信します。判定は Aurora DSQL のもの (`sys.jobs` のジョブと `pg_constraint.convalidated`) で、セッションとともに保持され、バックグラウンドで読み直されるため、再描画、Validation の再実行、アプリの再起動の後も残ります ([§10.3](docs/manual/ja/10-conclusion.md#103-カットオーバー-アプリケーションを-dsql-へ切り替える))。
- **検証に失敗したキーは `NOT VALID` のまま残り、** 画面に Aurora DSQL の詳細 (そこに引用されるキーの値は除きます)、キーを破る行の数、それらを一覧するクエリが表示されます。Aurora DSQL 上でトランザクションあたり最大 3,000 行ずつ修正してから、**Validate again** をクリックしてください。設計上、親の側が Aurora DSQL に完全にはないキー (除外した参照先の列、移行に含まれない親や子) は、引き続き追加の前に数えられ、キーを破る行があれば注記とともにスキップされます。Full load only では、Data Migration ステップの **Apply foreign keys** も同じように動作します。
- **I've cut over to DSQL が待つもの。** **Apply foreign keys** が追加するキーだけを対象に、それらが配置されるまで待ち、CDC を使う MySQL ソースでは、CDC が孤立行を残しうるキーが検証されるまで待ちます: `ON DELETE` または `ON UPDATE` が `CASCADE`、`SET NULL`、`SET DEFAULT` のキー (InnoDB はこれらを binlog に書き込まずに適用します)、または MySQL がより緩く一致させるテキスト列のキー (大文字小文字を区別しない照合順序、または `VARCHAR` の `utf8mb4_bin` のような PAD SPACE の照合順序) です。2 つの保留にはそれぞれ専用の選択肢 **Cut over without enforced foreign keys** と **Cut over without this check** があり、一方を解除してももう一方は解除されません。最新の Validation の後に読んだキーの状態だけを信頼し、CDC の開始、再ロード、Start CDC の **Remove foreign keys** は最後の適用結果を消去するため、最後のドレインの後にもう一度キーを適用してください。
- **キーを、Aurora DSQL が保存するとおりの名前で扱うようになりました。** 引用符なしの制約名は小文字で読み (`FK_Orders_Cust` は `fk_orders_cust`)、名前なしで追加したキーには PostgreSQL が付ける名前 (`orders_cid_fkey`) を使うため、もう一度適用すると、2 つ目のコピーを追加する代わりにそのキーを見つけます。
- **孤立行のカウントが、ページ単位で再開するようになりました。** このカウントは今、追加前に数えるキーの場合と、失敗した検証を説明する場合に実行され、切断された接続、競合 (`40001`)、終了したセッション、Aurora DSQL の 60 分の接続上限で中断したページだけを再実行します。以前は大きな子テーブル (約 25–33M 行を超えるもの) で数時間後に失敗していました。複合キーの子テーブルもページ単位で数えます。cut over では、キーごとのログ行は Validation の下に記録されます。
- **identity の同期が、移行したすべての identity テーブルに届くようになりました。** **Sync identity sequences** と最終の Validation は、最後の Validation が比較したテーブルだけを進めていたため、その実行から外したテーブル (**Objects to validate** でチップをオフにしたもの) は CDC が届けた id より小さいシーケンスのままで、アプリケーションの最初の insert が `23505` で失敗していました。同期が届かなかった移行済みの identity テーブルは *Identity sequences not synced — do not cut over yet* に名前が示され、完了とは表示されません。また、同期した各テーブルを進捗として数えるため、多数のテーブルの同期が 15 分の無進捗上限で打ち切られなくなりました。
- **identity シーケンスが後退したり、ソースのカウンターより下になったりすることはなくなりました。** すべての同期 (ロード後、Validation 中、cut over 時) は、ロード済みの行とソース自身の次の値 (MySQL の `AUTO_INCREMENT`、PostgreSQL のキーのシーケンス) の両方より先から再開し、identity がすでにある位置以下で再開することはありません。そのため、ソースまたは Aurora DSQL がすでに発行した id は、その後削除された行に発行したものも含めて、再び発行されません。ターゲットで identity でないキーには専用の通知 (*No identity on the target*) が表示され、アクティビティログの監査行は失敗と identity のないキーの数を記録します。
- **PostgreSQL の独立したシーケンスがランブックに入りました。** アプリケーションを再ポイントする前に、Cut over ステップがどの列にも所有されていない各シーケンスを *Before you repoint: move standalone sequences past the source* の下に、ソースで実行する読み取りと Aurora DSQL で実行する `setval` のステートメントとともに一覧します。承認行には、あなたに任されたシーケンスの数が記録されます。

### AI アシスタント

- **応答は、予告しただけのルックアップではなく回答で終わるようになりました。** Bedrock では、ターンの各ステップがルックアップか、回答ツールで届ける回答そのもののどちらかになったため、ターンがプレーンテキストの「let me check …」で止まり、その後に何も続かないということがなくなりました。そのような応答を言い回しから推測して聞き直し、ときには完全な回答まで捨てていた処理はなくなりました。ツールの選択を無視するモデルやプロキシの応答は、従来どおりプレーンテキストとして表示されます。
- **長い応答と中断された応答:**
  - 1 ターンに収まらない長さの応答は、もう一度短く求め直すか、ターンが *The reply was longer than the assistant can write in one turn. Ask for one part at a time.* と表示します。
  - ルックアップと並べて書かれた回答は、その後のルックアップが失敗しても、注記とともに残して表示します。
  - 最後のルックアップの結果とともに、手元の情報から回答するよう (残りについては Evaluation のエクスポートを案内するよう) モデルに伝えます。
  - 最後のコードブロックの途中で切れた応答には、**Use as target DDL** も **Test rewrite on target** も表示しません。以前はその前のブロック (多くの場合は現在の DDL か、書き換え前のクエリ) を使っていました。
- **応答は、質問したチャットにとどまるようになりました。** 応答のストリーミング中に別のオブジェクトのチャットを開いても、回答がそちらに移ることはなくなりました。その間にした質問 (チャットの最初の質問、または **What's next?**) はキューに入って 1 回だけ送られ、ブラウザのタブごとに専用の会話ウィンドウを保ち、Query Converter の各クエリと Schema Conversion の各注記はそれぞれ専用のチャットを開きます。
- **アシスタントに渡す情報は最新で、行の値を含みません。** Aurora DSQL についての事実を修正しました (主キーなしでもテーブルは作成できますが、ツールには主キーが必要です。生成されるキーは既定でキャッシュ付きの identity になります。部分インデックスと式インデックスは使えます。`json`、`jsonb`、`interval`、`timetz`、`bytea` はインデックスにできません。`numeric` の精度は 1000 までです)。デッドレターのサンプルと Bedrock に送るメッセージからは、キー、ステートメント、PostgreSQL が値をエコーした部分を取り除きます。ツールの結果は最大 12,000 文字までで、切り詰めたときは TRUNCATED と示します (以前は JSON の途中でも 4,000 文字で切っていました)。オブジェクトの一覧は正確な件数付きでページ送りし、アシスタントが読む変換済み DDL は、新たに既定で変換したものではなく、Schema Conversion が適用するもの (あなたの編集、インデックス名の変更、外部キーの選択) です。
- **Use as target DDL は、応答にあるこのオブジェクトの DDL を採用し、現在のターゲット DDL にマージするようになりました。** 以前はクエリしか探さなかったため、DDL を含む応答にはボタンが出ず、確認用の `SELECT` がテーブルの DDL として保存されることがありました。今はこのテーブルまたはビューを作成する最後の SQL ブロックを取り、その中からこのオブジェクトのステートメント (その CREATE、インデックス、外部キー) だけを取り出して、あなたの編集または生成されたスクリプトの対応するステートメントと置き換えます。それ以外は残り (修正した CREATE TABLE だけの応答でインデックスと外部キーが消えることはなくなりました)、通知が何を残し、何を取り込まなかったかを示します。ボタンは、クリックが成功しうる場合で、かつ適用の経路が作成するオブジェクトに対してだけ表示され、CREATE は PostgreSQL が解決するとおりにそのオブジェクトを指している必要があり、同じ応答を 2 回採用しても何も変わりません。
- **復旧の助言が、Full Load ステップで許される操作に従うようになりました:** CDC のストリーミング中や CDC の操作の実行中は、再試行や再ロードを提示しません (Stop CDC してから再試行または再ロードし、その後 Start CDC をもう一度実行します)。
- **無効になった AI アイコンが理由を示すようになりました:** AI Assist がオフになっているか、Bedrock がアクセスを拒否したかです (以前は AI Assist がオンのときでも *Enable AI Assist* と表示していました)。

### デプロイとドキュメント

- **アプリスタックのテンプレートのラベルとコメント:** `BedrockModelArns` と `BedrockModelId` のコンソールのラベルは、`BedrockModelArns` で絞り込まない限り IAM のスコープがすべての Anthropic のモデルであることを示すようになり (以前はモデル ID から導かれると述べていました)、コメントは、タスクの置き換えで未完了の主キー範囲が再実行されるとは述べなくなりました。
- **デプロイガイドの *Update to a new image version* のコマンドが、テンプレートに必要な `CAPABILITY_NAMED_IAM` を渡すようになりました** (記載されていたコマンドは失敗していました)。ガイド、FAQ、マニュアルは、タスクの置き換えで保たれるもの (管理対象の S3 バケットにあるセッションの状態と Full Load の記録) と保たれないもの (認証情報と実行中のジョブ) を説明します。AI Assist は、すべての `anthropic.` のモデルに対する `bedrock:InvokeModel` と `bedrock:InvokeModelWithResponseStream` を付与するものとして文書化しました。
- **デプロイしたアプリで、セッションの保存がページを止めなくなりました。** S3 のセッションストアは、ページ移動と AI のターンのたびに UI のイベントループ上で保存し、アップロードのたびに待っていました。今は保存を 1 つのバックグラウンドの書き込み処理に渡し (セッションごとに最新のものが優先されます)、アプリの停止時にフラッシュします。タイムアウトしたフラッシュは、書き込めなかったセッションを示します。
- **マニュアルの訂正:** `numeric` の精度は 1000 までです (38 と記載していました)。Aurora DSQL に相当する型がない PostgreSQL の型には、警告付きで代わりの型が使われます (使われないと記載していました)。パーティションテーブルは Schema Conversion が処理する推奨事項です (MANUAL と記載していました)。Full Load の再開の単位はテーブルであり、中断したテーブルは先頭から再ロードされます。

### 既知の問題

- **分割して読んだ MySQL テーブルが CHECKSUM の対象外の列でまだ異なっていても、CHECKSUM の一致でそのテーブルの拒否が終わることがあります** (`FLOAT`、`DOUBLE`、`JSON` の列)。そのようなテーブルは、CDC の再生から外す前 (Full load only、またはより後の開始点) に、リーダー 1 つでロードし直してください。

### アップグレードの注意

- **アプリスタック: イメージのみの更新で十分です。** `deploy/cloudformation.yaml` は 0.1.570 以降、コンソールのラベルとコメントしか変わっていないため、スタックの `ContainerImageUri` を更新し、テンプレートはそのままにしてください。IAM の変更はありません。実行中のジョブは先に完了させるか停止してください: タスクの置き換えでそれらは終了し (その後 **Retry unfinished tables** が中断したテーブルを先頭から再ロードします)、ソースとターゲットの接続を Connect でもう一度テストする必要があります。Evaluation も今はそれを待ちます。
- **CDC インフラ: sink プラグイン v54 には、Delete CDC infrastructure の後に Deploy CDC infrastructure が必要です。** Start CDC はプラグインを登録し直さないため、0.1.568–0.1.570 でデプロイした CDC スタックは v53 の sink のまま (それより古いスタックはそれぞれの sink のまま) で、CDC ステップがそのことを表示するようになりました (*This CDC infrastructure runs an older sink plugin*)。スタックを再デプロイするまで、その sink には上の CDC の v54 の一覧にある欠陥がすべて残ります: たとえば、PostgreSQL の `timestamptz` の `infinity` でタスクを停止し、1582-10-15 より前のタイムスタンプ、グレゴリオ暦への改暦で飛ばされた 10 日間の日付、リマップした `DATE` をデッドレターなしに誤って書き込み、大きな JSON の値でコミットが止まったまま戻らなくなることがあり、Aurora DSQL が接続を拒否している間はすべての行をデッドレターにします。
- **CDC スタックのテンプレートも変わりましたが、再デプロイは不要です:** MySQL ソースのコネクタは `DATETIME` や `DATE` の 0–99 年をそのまま保つようになりました (Debezium はこれを 2000–2069 年または 1970–1999 年として読んでいたため、`0001-01-01` が `2001-01-01` として届いていました)。Start CDC はバンドルされたテンプレートを送るため、次の Start CDC で適用されます。ストリーミング中のスタックは、停止して再び開始するまで以前の設定のままです。
- **CDC インフラを削除することの代償。** 削除するとストリーム位置と CDC トピックが失われ、PostgreSQL ではレプリケーションスロットと publication も失われるため、新しいスタックの CDC には再び開始点が必要です: **Drop & reload** を選んで Re-run Full Load し、次に Start CDC してください。MySQL では代わりに、ソースが binlog をまだ保持している間なら、新しいスタックでの Start CDC が Full Load の開始点から binlog を読み直せます (それ以降のすべての変更が再生されます。両方の経路の詳細は v0.1.568 のアップグレードの注意にあります)。
- **以前のバージョンがロード、ストリーミング、または検証したテーブルを再確認してください。** 次の各テーブルを CHECKSUM モード (Fast sweep はオフ) でもう一度検証し、一致しないものは再ロード (**Drop & reload**) してください:
  - 上の CDC の v54 の一覧にある値を以前の sink が書き込んだテーブル、または CDC が 0–99 年の MySQL の `DATETIME` や `DATE` を書き込んだテーブル (そのようなテーブルでも ROW_COUNT は一致します): CDC が v54 の sink と新しいテンプレートで動作するようになってから確認してください。
  - MySQL の `ENUM` や `SET` の主キー列を持つテーブル: Full Load はページ境界でエラーなしに行をスキップしていました (`(status ENUM, id)` で 30,000 行中 10,000 行しか読みませんでした)。再試行でも再ロードでも同じでした。
  - ポリシーが行を絞り込むユーザーでロードした、行レベルセキュリティを持つ PostgreSQL のテーブル: そのユーザーが見えた行しか持たず、Validation も同じ部分集合を比較していました (下に記載のとおり、ポリシーが適用されないユーザーで検証してください)。
  - 単一列の MySQL の `FLOAT` (または PostgreSQL の `real`) をキーとするテーブル: 誤った ROW_COUNT の MATCH になることがありました。
  - 主キーに、後ろに別のキー列が続く `real` 列を持つ PostgreSQL テーブル: Full Load がエラーなしにページ境界で行を読み飛ばしていた可能性があります。
  - Schema Conversion で再キー化したテーブル (**Composite key**、編集したキー): ターゲットに重複行があっても、以前の Validation は一致と判定することがありました。
  - Full load only が、書き込み中の `READ-COMMITTED` の MySQL ソースからロードしたテーブル: キーが変わった行が、行数は等しいまま 2 回コピーされたか、まったくコピーされなかった可能性があります。
- **注意が必要な動作の変更:**
  - **MySQL の `AUTO_INCREMENT` キーは、既定で identity 列になります。** `bigint` に収まる単一列の整数キーは `bigint GENERATED BY DEFAULT AS IDENTITY (CACHE 65536)` (**Server-generated (IDENTITY)**) として作成されるため、キーを省いた insert も cut over の後にそのまま動きます。以前は、何も値を埋めない通常の整数のままでした。以前の形を保つには、そのテーブルで **Keep source PK** を選んでください (`AUTO_INCREMENT` と異なる点は上の Schema Conversion に記載しています)。以前のバージョンが通常の整数として適用したテーブルは、作り直すまでそのままで、Validation と Cut over がそれらを示します (*No identity on the target*)。Schema Conversion は今それらを identity 付きで表示するため、**Replace** や Full Load の **Drop & reload** はそれらを identity として作成します: アプリケーションが id を指定する場合は、先にそのようなテーブルで **Keep source PK** を選んでください。
  - **サーバーの `transaction_isolation` にかかわらず、すべての MySQL ソースセッションは `REPEATABLE READ` で読み取ります** (理由は上の Full Load に記載しています)。`READ-COMMITTED` のソースでは、Full Load が読む、または Validation が比較する各テーブルが、`REPEATABLE READ` のソースと同じく、終わるまで InnoDB の read view を 1 つ保持するようになったため、書き込みの多いソースでは大きなテーブルを読む間 History List Length が増えます。この設定はセッション単位で、権限は不要です。
  - **Cut over は外部キーを先に追加し、Aurora DSQL に検証させます** (上の Cut over を参照)。**Apply foreign keys** は、先にすべての子テーブルの孤立行を数える代わりに、各キーを数秒で `NOT VALID` として追加し、その後ロード済みの行を Aurora DSQL に検証させます。検証に失敗したキーはそのまま残ります。**I've cut over to DSQL** はキーの検証ではなく配置を待ちますが、MySQL の CDC ストリームが孤立行を残しうるキーは例外で、検証されるまで (または **Cut over without this check** を選ぶまで) 待ちます。以前のバージョンが追加したキーは Aurora DSQL のカタログから読み取ります: 検証済みのキーは検証済みと表示され、それ以外のキーには **Validate again** が表示されます。
  - **稼働中の CDC ストリームと並行してロードは実行されません。** CDC のストリーミング中は **Retry unfinished tables**、**Reload specific tables**、テーブルの **Reload** が無効になり (Stop CDC してから再ロードし、その後 Start CDC をもう一度実行します)、Start CDC、Stop CDC、Delete CDC infrastructure の実行中はすべての Full Load の操作が待ち、Full Load の実行中は Start CDC が待ちます (上の Full Load を参照)。
  - **CDC は、CloudFormation には大きすぎるキャプチャを、何かをアップロードする前に拒否します。** CDC スタックが受け取るテーブルごとの一覧はそれぞれ最大 4,096 バイトのパラメータ 1 つで、一般的な名前のテーブルで約 80–160 個にあたり、**Deploy CDC infrastructure** と **Start CDC** はそれより大きいキャプチャを拒否します (上の CDC を参照)。Full Load は保留されません: ステップが警告し、すべてのテーブルをロードしてから、CDC の開始前に CDC が必要としないテーブルのチェックを外せます。
  - **ビューは、テーブルと同じく名前を引用符で囲んで作成されるようになりました**。そのため大文字小文字が混在したビュー名は Aurora DSQL でもその大文字小文字を保ち (`V_Orders` は `v_orders` に畳み込まれていました)、アプリケーションの SQL ではその名前を引用符で囲む必要があります。同じスキーマの別のリレーションが名前を占めているインデックス (たとえば複数のテーブルにある `user_id` という名前のインデックス) は `<table>_<index>` として作成されます。以前のバージョンが古い名前で作成したものは、そのオブジェクトを作り直すまで残り、以前のバージョンがビューに書き込んだ本体も同様です: Skip の適用は古い名前を注記し、**Replace**、またはビューが読むテーブルの Full Load の **Drop & reload** は、古いコピーを削除して、このバージョンの変換で (ビューは引用符付きで) オブジェクトを作成します。置き換えや再ロードの前に、アプリケーションの SQL で大文字小文字が混在したビュー名を引用符で囲んでください。
  - **PostgreSQL: 行レベルセキュリティがツールの読み取りを絞り込まなくなりました。** すべてのソースセッションが `row_security = off` を設定するため、ポリシーがソースのユーザーから行を隠すテーブルは、見える行だけをコピーして検証する代わりに、Full Load と Validation で失敗するようになりました (`42501`、ヒント付き)。新しい必須の前提条件 *Source user reads every row (row-level security)* がそれを先に示します。ポリシーが適用されないユーザー (`BYPASSRLS`、スーパーユーザー、または行レベルセキュリティを強制しないテーブルの所有者) を使ってください。
  - **MySQL で *Reader shards per large table* (既定は 1 でオフ) と *Tables in parallel* がどちらも 1 より大きい場合:** Full load + CDC の実行は、大きなテーブルを並列の主キー範囲で、それぞれ専用のスナップショットから読み、その間に変わった行を Full Load の開始点からの CDC が正すことを前提とするようになりました (上の Full Load を参照)。そのようなテーブルをリーダー 1 つでロードし直すまで、そのテーブルのチェックを外すこと、Full load only への切り替え、より後の開始点からの CDC の開始は拒否されます (後の 2 つは、Fast sweep をオフにした CHECKSUM の Validation でそのテーブルが一致した時点でも解除されます。既知の問題を参照)。Full load only は引き続きすべての MySQL テーブルをリーダー 1 つで読みます。
- **より厳しい判定と新しい保留が生じます:**
  - Evaluation のスコアはブロッカーを平均して覆い隠さなくなり (データベースの制限では *Blocked*、作業が必要なものがある間は最大 99)、復元したレポートも採点し直されます。
  - 必須の前提条件は、MySQL の `binlog_row_value_options=PARTIAL_JSON` と PostgreSQL の `NOT NULL` の `bit(n)[]` 列でも失敗するようになりました。
  - Schema Conversion がキャプチャから外す生成列が、Aurora DSQL のテーブルが計算する列と異なる場合、Start CDC は拒否します。
  - Full Load は、正確にページを進められないテーブルを、行が欠けたままロードする代わりに対処法とともに停止します。
- **保存済みのセッション。** 新しく保存するフィールドは空の間は省くため、それらを使わないセッション (または Full Load の記録) は 0.1.570 でも引き続き読み込めます。それらを使うセッションは 0.1.570 では読み込めず、新しいセッションとして始まります: 生成列を持つ MySQL ソースのセッション、接続中のものとは別のソースの Evaluation レポートを持つセッション、このバージョンの **Apply foreign keys** で配置した外部キーを持つセッション、孤立チェックを実行できなかったか未チェックのキーを残した Validation を持つセッションです。0.1.570 は、分割して読んだテーブルを含む Full Load の記録もスキップするため、Start CDC に必要な開始点も失われます。そのような移行の途中でイメージをロールバックしないでください。

## v0.1.570

### セキュリティ

- **推移的依存の `multidict` を 6.9.1 に更新**し、v0.1.569 の後に Dependabot が配布 lockfile に対して
  挙げた勧告を解消しました: `GHSA-54p9-h82j-f925` — medium。`CIMultiDict` / `MultiDict` の items-view の
  和集合と差集合が参照をリークするため、これらの演算を繰り返すとメモリが増えました。
- **v0.1.569 の `urllib3` 2.8.0 は `GHSA-8988-9cw3-xx77` も解消します** — high、そのリリースの後に公開
  された勧告です: HTTPS プロキシの TLS 設定が無視または上書きされることがありました。このバージョンも
  2.8.0 を維持します。
- **本プロジェクトでの実質的な露出は小さく、それでも適用しました。** `multidict` は `aiohttp` 経由でのみ
  入り、ツール自身のコードは multidict の items view を組み合わせません。ツールは AWS の呼び出しに HTTPS
  プロキシを設定しません (環境に設定されたプロキシには botocore が従います)。
- lockfile のみの変更 — ファーストパーティのコード変更なし。シンクプラグインは変わらない (v53) ため、
  CDC インフラの再デプロイは不要です。全テスト通過、6.9.1 で UI を起動して Web スタックに影響がないことを
  確認しました。

## v0.1.569

### セキュリティ

- **推移的依存の `urllib3` を 2.8.0 に更新**し、Dependabot が配布 lockfile に対して挙げた 2 件の勧告を
  解消しました:
  - `GHSA-vxq7-64xx-v4gw` — **high**。`HTTPResponse.stream()` と `read_chunked()` が長さに上限のない
    chunk-size 行をメモリにため込むため、細工した chunked 応答を送るサーバーがクライアントのメモリを
    枯渇させることができました。
  - `GHSA-gh4c-6fx4-qh6g` — medium。Deflate のコンテンツエンコーディングを使った chunked 応答を
    ストリーミングすると、無限ループに陥ることがありました。
- **本プロジェクトでの実質的な露出は小さく、それでも適用しました。** `urllib3` は botocore 経由で入るため、
  ツール自身の外向き HTTP は AWS エンドポイントにのみ向かい、どちらの勧告も悪意のある chunked 応答を
  送るサーバーを必要とします。CDC の offset-seeder Lambda は `urllib3` のコードを含みません (ZIP には
  パッケージのメタデータだけがあり、関数は Lambda ランタイムのコピーを import します)。ただし
  **公開イメージ内の**ライブラリに対する high 勧告は、到達可能性に関わらずパッチを出す価値があります。
- lockfile のみの変更 — ファーストパーティのコード変更なし。シンクプラグインは変わらない (v53) ため、
  CDC インフラの再デプロイは不要です。全テスト通過、2.8.0 で UI を起動して Web スタックに影響がないことを
  確認しました。

## v0.1.568

### 修正

- **主キー以外に一意インデックスがあるテーブルで主キーを変更すると、その行を失う代わりに、値を空ける変更を待つようになりました** (sink プラグイン v53)。Debezium はその UPDATE を古いキーの delete と新しいキーの insert として複製し、両者は別々のパーティションを通ることがあります: insert が先に届くと Aurora DSQL がもう一方の一意インデックスで拒否し (`SQLSTATE 23505`)、sink がその変更をデッドレターにし、その後 delete が行を削除していました。ある行から別の行へ渡される一意の値 (別のアカウントに移したメールアドレス) も同じ拒否に当たることがあり、同じように扱います。今は sink がその変更とそのパーティションの以降の変更を、値を空ける変更が適用されるまで最大 5 分間保留し、その間ほかのパーティションは流れ続け、そのテーブルの Stream lag が待機を示します。待機より長く続く競合は従来どおり、インデックス名付きでデッドレターになり、その行はテーブルを再ロードするまで欠けたままか古いままになることがあります (Cut over はそのテーブルが CHECKSUM で一致するまで保留します。[第 4 章 §4.4](docs/manual/ja/04-cdc-and-dsql-constraints.md#44-sink-がデータパスで-dsql-の制約を処理する方法))。
- **ストリーミングしたことのある CDC スタックには、新しい開始点を与えなくなりました。** Stop CDC は sink をドレインせずに削除するため、Re-run Full Load (または MySQL でより新しい Manual の開始点) の後、そのスタックの sink は何の表示もなく古い変更をより新しい行の上に適用し、ソースはその間の変更をスキップしていました。今は CDC スタックがストリーミングしたか、CloudFormation がその Start をロールバックした場合、Full Load ステップ (Full load + CDC) は Delete CDC infrastructure して再デプロイするまで Re-run Full Load と Re-run all tables を拒否し (その後 Drop & reload を選んで Re-run Full Load、次に Start CDC)、MySQL では Start CDC がスタックが最後に開始した位置より新しい開始点を拒否します。MySQL では、CloudFormation がロールバックした Start もその Start 自身の開始点からなら再試行できますが、その Start がどの開始点から始めたかをツールが判別できない場合 (たとえばアプリの再起動後、スタックのイベントにそれが示されていないとき)、Start CDC は Delete CDC infrastructure して再デプロイするまで、そのスタックでのすべての開始点を拒否します。そのようなスタックでの PostgreSQL の拒否も、再スナップショット (そこでは Debezium がスキップします) ではなく同じ経路を案内し、Retry unfinished tables と Reload specific tables は元の開始点を維持するため影響を受けません ([第 6 章](docs/manual/ja/06-limitations.md#62-移行プロセスの制限))。
- **Validation の How to recover カードが、ストリーミングしたことのある CDC スタックで Full Load を再実行するよう案内しなくなりました。** 縮まらない差分に対して、カードは Stop CDC してから Full Load を再実行し (既定は Append)、CDC を再び開始するよう示し、それをギャップレスと呼んでいました。今は移行タイプと CDC スタックの状態に合った手順を示します: ストリーミングしたことのある (または状態をまだ読み取っていない) スタックでは、先に Delete CDC infrastructure して再デプロイし、CDC が続く場合、再実行では Drop & reload を選びます。
- **CDC は、保証できないギャップレスな開始や再開を約束しなくなりました。** Full Load のウォーターマークから始まる CDC はその後の変更しか運ばないため、Append の実行が残した行はそのままです: ターゲットにすでに行があった Full Load の後は、開始点のカード、Start CDC のダイアログ、Start のアクティビティログの行が *Gapless only if this Full Load did not append* と示し、Drop & reload での再実行を案内します。Full Load の確認ダイアログは、CDC に新しい開始点を与える実行では Append を推奨 (recommended) と呼ばなくなりました (既定は Append のままです)。Stop CDC の後の再開は、Stop が sink をドレインしないため、sink が適用していなかった変更を CDC トピックがまだ保持している間 (MSK での保持期間) だけギャップレスと案内します。
- **PostgreSQL 18: 生成列を持つテーブルを REPLICA IDENTITY FULL のまま公開しなくなりました。** そのようなテーブルが publication に入ると、PostgreSQL 18 はソースでそのテーブルのすべての UPDATE と DELETE を失敗させますが、ツールはそこでも FULL を使えると判定していました。今はそのようなテーブルを公開する前に拒否し、そこで有効な対処法 (DEFERRABLE でなく生成列を含まない主キーと REPLICA IDENTITY DEFAULT) を示します。すべての PostgreSQL のバージョンで、DEFERRABLE な主キーは使える identity がない理由として明示するようになりました (以前は主キーがないという拒否のように読めました)。
- **PostgreSQL: Full Load は、何かを書き込む前に、別のパイプラインがストリーミングしているか別のデータベースに属している同名のレプリケーションスロットを拒否します。** スロット名は CDC スタック名から決まるため、1 つのソースクラスタの 2 つの移行が同じ CDC スタック名を使うと、スロットを共有します。以前のバージョンはそのようなスロットを削除しようとしましたが、今は拒否のメッセージが対処法を示します。このデータベースで使用中でない同名のスロットは、引き続きこのスタックの以前のスロットとして置き換えるため、1 つのソースクラスタの移行ごとに別々の CDC スタック名を付けてください。最初の Start CDC は Full Load の開始点にもうないスロットを拒否します (そのまま開始すると、その間の変更をスキップしていました)。再利用する publication は、スロットを作成する前にパーティションテーブルをルートテーブルとして公開するよう設定するようになりました (以前は後から設定していたため、その間のパーティションテーブルの変更が複製されませんでした)。
- **PostgreSQL: 継承 (INHERITS) の子テーブルを持つテーブルは自身の行だけを移行し、CDC はその子テーブルを公開しなくなりました。** Full Load は子テーブルの行もそのテーブルにコピーしており、CDC はそれらの行を更新も削除もしませんでした。また CDC の publication はそのテーブルを ONLY なしで列挙していたため子テーブルも公開し、使える REPLICA IDENTITY のない子テーブル (PostgreSQL は親の主キーを継承させません) の UPDATE や DELETE がソースで失敗していました。今はすべての移行タイプで Full Load、CDC、Validation がそのテーブル自身の行だけを読み、publication はそのテーブルを ONLY で列挙します。各子テーブルは選択すると独立したテーブルとして移行され (前提条件チェックの警告が示します。すべての行が子テーブルにある親は 1 行もロードしません)、そのようなテーブルをスナップショットする Start CDC は拒否されます。
- **ソースのスキーマ変更ではないデッドレターを、スキーマ変更として報告しなくなりました。** 一意制約の競合 (`23505`)、存在しないターゲットテーブル (`42P01`)、sink がバインドできない値 (`07006`) の案内は "CDC does not replicate DDL. Apply the matching change to the target schema" で始まらなくなり、一意制約の競合の説明は考えられる原因とインデックス名を示します。テーブルの最後のデッドレターの後に開始した CHECKSUM 比較が一致すると、CDC ステップはそれらのデッドレター (ソースの TRUNCATE のものも) を未解決のエラーではなく *Verified by CHECKSUM* と表示します。
- **Deploy CDC infrastructure は、アップロードしたとおりのプラグインファイルを登録します。** ファイルは、同じアカウントとリージョンでデプロイするすべてのツールのバージョンが共有する固定の名前で保存されていたため、スタックが登録する前に別のデプロイがファイルを置き換えることがありました。今は各ファイルを内容から決まる名前で保存し、1 回のリクエストでアップロードするため、中断したアップロードが見えないまま課金されるパーツをバケットに残さなくなりました。
- **Deploy・Delete CDC infrastructure:** Deploy の直前に入力したスタック名のサフィックスを先に保存します (確認ダイアログが以前のスタック名を示すことがありました)。削除後に Redeploy CDC infrastructure を押すと CDC のサブステップが開いたままになり (以前は Full Load が開いていました)、*CDC infrastructure deleted* (または *CDC connectors removed*) の通知は、そのスタックを再デプロイまたは Start したときと Start over で消えます。PostgreSQL では、Delete のダイアログが、teardown がソースでそのスタックのレプリケーションスロットと publication も削除することを示します。
- **Full Load:** Reload specific tables や Retry unfinished tables では、確認ダイアログの要約とデータのあるテーブルの数がチェックしたテーブルに従い、PostgreSQL の Full load + CDC の実行では "the source is accessed read only" の代わりに、実行がソースに書き込むもの (CDC の publication、レプリケーションスロットなど) を示します。作成中に接続が切れたインデックスは、`XX000` のときと同様に、失敗ではなく未確認 (テーブルを確認) と表示します。
- **Connect:** デプロイが Aurora DSQL のエンドポイントを事前入力すると、ターゲットのリージョンもそのエンドポイントから入力します (リージョンを入力するまで Test target connection が失敗していました)。
- **Start CDC:** 拒否された Start は、原因と対処法の全体を CDC ステップとアクティビティログに残します (ジョブのエラーは最初の行しか示しません)。
- **Validation (PostgreSQL):** ソースの変更の行は、比較に失敗したように見える代わりに、PostgreSQL ソースではスナップショット以降の変更を判定しないことを示すようになりました (誰も書き込まなくても WAL の位置が進むためです)。

### アップグレードの注意

- **Sink プラグイン v53。** 以前のバージョンでデプロイした CDC スタックは、**Delete CDC infrastructure** してから再デプロイするまで、そのような主キーの変更をすぐにデッドレターにする以前の sink を使います (Start CDC はプラグインを置き換えません。このリリースのほかの変更は再デプロイ不要です)。スタックを削除するとストリーム位置と CDC トピックが失われ、PostgreSQL ではレプリケーションスロットも失われるため、Full load + CDC では CDC に新しい開始点を与えてください: Drop & reload を選んで Re-run Full Load し、次に新しいスタックで Start CDC してください。MySQL では代わりに、ソースが binlog をまだ保持している間なら、Start CDC が Full Load のウォーターマークまたは Manual の開始点から binlog を読み直せます (もう保持していなければ Start CDC が警告します)。その場合はそれ以降のすべての変更が再生され、ほかに一意インデックスがあるテーブルでは再生された変更がデッドレターになることがあり、Cut over はそのテーブルが CHECKSUM で一致するまで保留します。CDC only では、新しいスタックの Start CDC は、MySQL では Manual の開始点を与えない限りソースの現在の位置から始まるため、Aurora DSQL が最後に適用した変更より後の変更は複製されず、PostgreSQL ではすべてのテーブルを再びスナップショットするため、その間にソースで削除された行は Aurora DSQL に残ります ([第 6 章](docs/manual/ja/06-limitations.md#62-移行プロセスの制限))。
- **プラグインファイル**は内容 (ハッシュ) で決まるキー (`cdc-plugins/<hash>/<file>`) に保存されるようになったため、次の Deploy CDC infrastructure でもう一度アップロードされます。どのスタックも所有しないプラグインバケットは、デプロイがアップロードしたすべてのバージョンを保持し、デプロイガイドの teardown の順序がこのバケットも扱うようになりました。
- **PostgreSQL:** 以前のバージョンがロードした、継承の子テーブルを持つテーブルは Aurora DSQL に子テーブルの行も持っているため、Validation がそれらを EXTRA の行として報告するようになります: そのテーブルを Reload specific tables で Drop & reload して再ロードしてください。以前のバージョンがそのようなテーブルに作成した publication は、Delete CDC infrastructure で削除されるまで子テーブルを公開し続けます。
- このバージョンでは、アプリスタックのテンプレートや IAM の変更は不要です (CDC スタックのテンプレートも変わりません)。このバージョンで保存したセッションは、0.1.567 でも読み込めます。

## v0.1.567

### 修正

- **GTID が有効な MySQL ソースで、このバージョンで開始したスタックなら、Start CDC は進まなくなった GTID セットからの続行を拒否します。** Debezium がオフセットの GTID セットを進めるのは、`gtid_mode` がちょうど `ON` のときだけです。各 Start は、開始時の `gtid_mode` を CDC スタックに記録するようになりました (新しいスタックパラメータ `StartGtidMode`。Stop 後も保持)。`gtid_mode=ON` のソースでは、このバージョンが記録した最後の Start が `gtid_mode` が `ON` 以外のときに行われたスタックの再開や新しい開始点を、Start CDC が対処法とともに拒否します。最後の Start が `ON` だったスタックは GTID で再開します (0.1.566 はその一部を拒否していました)。この記録は、CDC のストリーミング中の `gtid_mode` の変更 (先に Stop CDC してください) も、失敗してロールバックされた Start (スタックはその前の Start の記録を保持します) もわかりません ([第 6 章](docs/manual/ja/06-limitations.md#62-移行プロセスの制限))。`gtid_mode` を読めない場合、スタックの最初の Start と、この記録を持つスタックのすべての Start は、Connect でソース接続をテストするまで拒否されます。
- **クラスタの別の場所でスキーマが変わった後も、CDC sink が正常な行をデッドレターにしなくなりました** (sink プラグイン v52)。Aurora DSQL は、ステートメントの実行中にもスキーマ競合 (OC001、`SQLSTATE 40001`) を返すことがあります (例: 非同期のインデックス作成が終わったとき)。sink は中断されたトランザクションで再試行し、`25P02` で失敗してその行をデッドレターにしていました。今は再試行のたびにクリーンなトランザクションから始めます。
- **Aurora DSQL の一時的な "server unavailable" (`SQLSTATE XX000`) を再試行します。** CDC sink はこのエラーで正常な行をデッドレターにし、Full Load は正常な行を隔離していました。今は両方とも既存の再試行予算の範囲で再試行します。状態が予算より長く続くと、sink は待ってから自動的に再開し、Full Load はバッチを失敗にして、Retry unfinished tables が再ロードします。作成要求に `XX000` が返ったインデックスは、「なし」ではなく「未確認」(テーブルを確認) と表示します。sink 停止の通知は、このケースとグループから外れた sink コンシューマーを区別して案内します。
- **PostgreSQL: Full Load は、UPDATE や DELETE がソースで失敗することになるテーブルを publication に入れません。** ソースへの最初の書き込みの前に、CDC の publication に入れるすべてのテーブルを Full Load 後に追加するテーブルと同じ規則で確認し、1 つでも該当すればソースを何も変更しません。CDC の前提条件チェック REPLICA_IDENTITY も、ソースの実際のカタログを同じ方法で確認します。すべての REPLICA IDENTITY の拒否は、原因に合った対処法を示すようになりました。
- **Deploy CDC infrastructure は、サイズが同じでも変更されたプラグインファイルをアップロードします。** アップロードの要否を SHA-256 で比較するようになりました。
- **AI Assist:** モデルを切り替えた後に届いた応答が新しいモデルの状態を変えなくなり、AI Assist がオフの間は Verify AI access もオフのままになります。
- **ログ:** 一時的な sink のエラーが、コネクタのログに行の値を残さなくなりました。

### アップグレードの注意

- **Sink プラグイン v52。** 以前のバージョンでデプロイした CDC スタックは、**Delete CDC infrastructure** してから再デプロイするまで以前の sink を使います (Start CDC はプラグインを置き換えません)。CDC インフラを削除するとオフセットが失われるため、その後の CDC には新しい開始点が必要です。アップグレード後の最初のデプロイでは、プラグインファイルをもう一度アップロードします。
- **`StartGtidMode`** は次の Start CDC から適用され、再デプロイは不要です (Start がバンドルされたテンプレートを送ります)。0.1.566 以前に開始したスタックは、このバージョンでの最初の Start まで、その Start を含めて従来どおりに判定され、その Start がモードを記録します: そのようなスタックが `gtid_mode` が `ON` 以外のときにストリーミングしていた場合は、cut over までソースを `ON` 以外のままにするか、CDC に新しい開始点を与えてください。このバージョンでデプロイまたは Start した CDC スタックを、以前のバージョンから Start しないでください: スタックの更新が失敗します (Stop と Delete CDC infrastructure はそのまま動作します)。
- アプリを再起動した後は、MySQL ソースで Start CDC する前に Connect でソース接続をテストしてください。

## v0.1.566

### 修正

- **GTID が有効な MySQL ソースの CDC が開始点から始まるようになりました。** `gtid_mode=ON` のソースでは、CDC テンプレートの GTID 全除外の設定により、Debezium が Start と再起動のたびに Full Load の時点ではなく、ソースが保持する binlog 全体を最初から読んでいました。古い変更が再適用され、その履歴のどこかに解析できない DDL が 1 つでもあると、すべての Start が失敗していました (ライブで発見)。今は Debezium が開始点の GTID セットの次から始めます。守れない開始点は Start CDC が対処法とともに拒否します: `gtid_mode=ON` なのに GTID セットがない開始点、開始点以降に `gtid_mode` が変わった場合、パージ済みの binlog をカバーしない GTID セット、形式が誤った Manual のセット。GTID のないソースは従来どおり binlog の file:position で位置を決めます。
- **Start CDC が失敗したとき、原因を表示します。** CloudFormation のエラーだけではなく、失敗したコネクタのログから原因を表示します (例: binlog に解析できない DDL がある)。
- **Amazon Bedrock のモデル契約による拒否をそのまま伝えます。** 新しい AWS アカウントでは、サードパーティモデルの最初の呼び出しが AWS Marketplace のサブスクリプションの準備中に成功し、その後拒否されることがあります。Verify AI access は、実際に行った呼び出し以上のことを保証しなくなりました。AWS Marketplace に言及する拒否は、アカウントでモデル契約を一度承諾するよう案内し、このツールの IAM の変更は不要だと伝えます。別の画面で記録された拒否も Connect に表示されます。
- **復元したセッションで Prerequisites を再実行すると、結果が折りたたまれずに表示されたままになります** (すべての移行タイプ)。Full Load が完了した Full load + CDC は、そのまま CDC に進みます。
- **Deploy CDC infrastructure のダイアログが、デプロイ前に外部キーを削除するよう求めなくなりました。** Remove foreign keys は、デプロイ後に表示される Start CDC のダイアログにあります。

### アップグレードの注意

- CDC インフラの再デプロイは不要です: Start CDC が修正済みのテンプレートを送り、sink プラグインは変わりません (v51)。
- 0.1.565 以前に保存した Manual の CDC 開始点は、セッションを復元すると GTID セットが外れます。`gtid_mode=ON` のソースでは、**Fetch current position** で開始点を入力し直してください。
- Bedrock のモデル契約の修正は 0.1.566 以降に含まれます (以前のイメージに固定しているワークショップは、このバージョンに上げられます)。

## v0.1.565

Full load + CDC で Full Load の後、CDC を初めて開始するまでテーブルの集合を変更できるようになりました。Start over も全体の再ロードも不要です。詳細: [Full Load 後のテーブル集合の変更 (Full load + CDC)](docs/manual/ja/13-excluding-tables-and-columns.md)。

### 変更

- **Full Load 後のテーブルの選択解除。** 選択を外したテーブルは Aurora DSQL にそのまま残り、キャプチャ・ロード・検証の対象から外れます。CDC は Full Load のテーブルのうち、まだ選択されているものだけをキャプチャするようになりました (以前は選択に関係なく、Full Load がロードしたすべてのテーブルをキャプチャしていました)。選択を外したテーブルだけの失敗は、もうステップを止めません。
- **Full Load になかったテーブルの選択。** Retry unfinished tables がそのテーブルをロードし、CDC は Full Load の開始点から他のテーブルと一緒にキャプチャします。CDC が隙間なくキャプチャできない場合、ロードは理由と対処法を示して拒否します。
  - **PostgreSQL:** ソースの CDC の publication にテーブルを追加し、すでに開いていたトランザクションの終了を待ってからコピーします。publication に入れるとソースでそのテーブルの UPDATE/DELETE が失敗する場合、つまり使える REPLICA IDENTITY がない場合は先に拒否します (再キー化テーブルはすでに REPLICA IDENTITY FULL である必要があり、ツールは設定しません)。
  - **MySQL:** テーブル定義が、Full Load が開始点で記録した定義と一致している必要があります。
- CDC を一度でも開始していれば (その後停止していても)、テーブル集合はこれまでどおり固定されます。Full load only は変わりません。
- 誤解を招く 2 つのロック文言を修正しました。インフラ配備中のロックは、追加したテーブルが 1 パーティションでストリーミングされると述べていました。CDC only の空のキャプチャの案内は、そこではロックされているテーブル一覧を指していました。

### アップグレードの注意

- **MySQL:** テーブルを追加するには、このバージョンで Full Load を実行する必要があります。Full Load がロードしないテーブルの開始点の定義も記録するようになったためです。以前のバージョンの Full Load の後では、Retry がそのテーブルを拒否し、Re-run all tables を案内します。
- **PostgreSQL:** テーブルの追加はソースへの新しい書き込みです (ツール自身の publication への `ALTER PUBLICATION ... ADD TABLE`)。ソースのユーザーがそのテーブルと publication を所有している必要があります。
- sink プラグインは v51 のままです。CDC インフラの再デプロイは不要です。

## v0.1.564

CDC とソースのスキーマ変更 (DDL) の扱いを全体にわたって強化しました。CDC が適用できない変更は、黙って通過せず、検出・説明され、Cut over が保留されるようになりました。詳細: [CDC はスキーマではなくデータを複製する](docs/manual/ja/04-cdc-and-dsql-constraints.md)、[CDC のデッドレターと cut over](docs/manual/ja/05-validation.md)。

### 追加

- **デッドレターの後、Cut over は証明を待ちます。** CDC 移行では、変更がデッドレターになった (またはドリフトが検出された) テーブルは、その後に開始した CHECKSUM 比較で一致し、DLQ を最後まで読んだ結果がある必要があります。Validation がこの CHECKSUM を自動で実行します。読み取りに失敗すると Check again 付きで保留されます。
- **CDC の実行中にソースを再確認します:** キャプチャ中のテーブル定義 (行を拒否しないテーブル・列の削除/名前変更、型・NULL ルール・キーの変更) と、PostgreSQL の再キー化テーブルの REPLICA IDENTITY。各検出結果は対処方法とともに表示され、解決と再検証まで Cut over を保留します。
- **スキーマを作り直す MySQL CDC の開始は事前に確認します:** Stop 後の再開は記録されたスキーマ履歴を再生 (`schema_only`) し、それ以外の開始はキャプチャ対象テーブルの列を開始地点の記録と比較して、違えば対処方法とともに拒否します。失敗の繰り返しや、古い行を位置で誤解釈することがなくなります。
- **DDL が原因で CDC が止まると原因を表示します** (解析できない DDL、スキーマ履歴の再生失敗)。CDC の状態行に手順が表示されます。
- **Full load only は Full Load 後もテーブル構成を変更できます** (CDC スタックがなく、実行中の処理がない場合)。Start over は不要です。

### 変更

- **Aurora DSQL の列に正確に収まらない値は変更せず拒否します:** boolean への 0/1 以外の数値、numeric(p,s) への超過した小数桁、整数列への小数は、true として保存したり丸めたりせず、デッドレター (CDC) または隔離 (Full Load) します。
- **発生しうるすべての拒否に正しいドリフト種別と DSQL で使える対処を付けました** (キー変更 42P10、CHECK/ENUM 23514、NULL ルール変更 23502、値が収まらない 22001/22003)。「Fix target schema」はキー列を追加せず、名前が変わった列には追加ではなく名前変更を提案し、除外ルールに一致する列は追加しません。
- **再キー化 (Composite key) テーブルの DELETE と先頭列の変更が正確に複製されるようになりました。** 変更レコードをソース PK でキー付けし、sink が複合キーで書き込みます。レコードキーに代替値が入っても (PostgreSQL で REPLICA IDENTITY が FULL 未満のとき、ライブで確認) DELETE が行を取りこぼさず、先頭列の変更は順序が入れ替わりうる 2 つのレコードではなく、1 回の削除 + 挿入として順番どおりに適用されます。FULL 未満でそのような UPDATE が古いイメージなしで届いた場合は、Aurora DSQL のソースキー一意インデックスが有効になった後、そのキーを持つ行を置き換えます (ライブ確認で発見、従来はデッドレター)。
- **MySQL ソースの TRUNCATE もデッドレターにして表示します** (PostgreSQL と同じ。以前は黙ってスキップ)。
- **MySQL で Stop CDC の後の Start CDC が失敗しなくなりました。** VPC 内のトピック準備が既存トピックごとに CreateTopics を再送して MSK Serverless のスロットリングに当たり、同梱の Kafka クライアントが待たずに失敗してスタック更新がロールバックしていました。今は存在しないトピックだけを作成し、スロットリングは待ってから再試行します (ライブ検証中に発見)。
- **ドリフト中のテーブルが他のテーブルを遅くしなくなりました** (そのテーブルだけ一定時間 1 行ずつ処理)。
- **MySQL の JSON 列も大きな値の候補になりました** (LONGTEXT と同じ: Evaluation、Schema Conversion の注記、除外の提案、Check sizes)。
- Exclude tables & columns: Result は Review all の警告を繰り返さず件数だけを表示します。Start Full Load と Deploy CDC infrastructure のダイアログを広げ、ステートメントに "(DSQL)" を付け、Deploy ダイアログはキャプチャリストが除外列と同じ場合は 1 回だけ表示します。

### アップグレードの注意

- sink プラグインは **v51** になり、offset-seeder Lambda も修正しました。デプロイ済みの cdc-stack は、**Delete CDC infrastructure の後に再度 Deploy** するまで v50 と以前の seeder のまま動作します (MySQL で Stop の後の Start が引き続き失敗することがあります)。TRUNCATE のキャプチャと新しい開始モードは次の Start CDC から適用されます。
- 新たに保留されることがあります: デッドレターやドリフトのあったテーブルでは Cut over が CHECKSUM を待つことがあり、Full Load は以前丸めていた値を隔離することがあります。MySQL の JSON 列は Evaluation で MANUAL として数えられます (スコアが下がることがありますが、新たにブロックされるものはありません)。
- Aurora MySQL と Aurora PostgreSQL (ソウル) の実環境で検証しました: 新しいデッドレター種別と Aurora DSQL の実際の SQLSTATE、カタログと REPLICA IDENTITY の再確認、再キー化テーブルの DELETE と先頭列の UPDATE (REPLICA IDENTITY FULL・DEFAULT)、MySQL の開始点チェックとスキーマ履歴からの再開、Stop 後の Start、DDL による停止の診断。

## v0.1.563

### 修正

- **検証されていない接続では前提条件チェック (prerequisite checks) を実行しなくなりました。** アプリの再起動・再デプロイ後 (ソースのパスワードはメモリにのみ保持されます) や接続情報の編集後は、Connect ステップで接続を再テストするまで、"Check … prerequisites" ボタンと PostgreSQL のギャップレス (gapless) 経路ボタン 2 つが無効になり、黄色の "Reconnect first" 通知が表示されます。
- **ソースに接続できないときに誤解を招くソースの結果を出さなくなりました。** 失敗になるのは "Source database is reachable" だけで、ソースを必要とする他のチェックは失敗や合格ではなく "Not checked" と表示され、そのセクションも緑色で表示されなくなりました。

## v0.1.562

列とテーブルの除外を作り直しました。除外した列は Aurora DSQL に **NULL** として移行されるようになり (0.1.561 ではターゲットの DEFAULT が入りました)、1 つのルールポップアップで選び、Full Load、Start CDC、Validation、Cut over がすべて同じ方法で適用します。詳しい手引き: [テーブルと列の除外](docs/manual/ja/13-excluding-tables-and-columns.md)。

### 追加

- **Exclude tables & columns**: すべてのマイグレーションタイプで使えるルールポップアップをテーブル一覧の下に追加しました (テーブル・列・ソースのデータ型による `exclude` / `include`、ライブプレビュー、ワンクリックの修正候補)。2 つの「Oversized LOB columns」カードを置き換えます。
- **Change & reload**: Full Load の後でも Start over なしで除外列を変更できます。除外列が変わるテーブルだけを、テーブル名を示した確認のうえで削除して再ロードします。
- **Validation** が除外列が Aurora DSQL 上で NULL であることを証明し、**Cut over** がオーバーレイで削除した DEFAULT を復元します (NOT NULL は元に戻せないまま削除された状態で残ります)。
- データを移す前に止めるチェック: ターゲットのテーブルに無いソース列 (42703)、適用できなくなった保存済みの除外設定、4,096 バイトを超える CDC キャプチャリスト。

### 変更

- テーブルの最初の行を書く前に、各除外列を DEFAULT なしの nullable に変更し (オーバーレイ台帳に記録)、Start CDC も同じ変更を適用します。既に行を持つテーブルは、確認のうえで削除して再ロードするか、失敗として止めます。
- 主キー、外部キーが参照する列、計算列は除外できなくなりました。隔離・デッドレターの「Exclude column」操作、CDC ステップ、Start / Deploy ダイアログはすべて同じルールを通るか、それを表示します。

### 修正

- CDC キャプチャリストが選んだ列だけを正確に除外します (名前の中の `$`、`.`、カンマ、大文字小文字だけが違う組)。スタックにアタッチした新しいセッションがその除外設定を引き継ぎます。DEFAULT や CHECK に「generated」を含む列を Drop & reload が失わなくなりました。MySQL の Manual CDC 開始位置が実際にシードされます。MySQL 8 の式・空文字・BINARY のデフォルトが引き継がれます。読み取り中に切れたソース接続を読み直します。cdc-stack が 172.31.0.0/20 にポート 9098 を開かなくなりました。ほかにロックのメッセージ、外部キーの範囲、いくつかの状態表示を修正しました。

### アップグレード時の注意

- CDC の再デプロイは不要です。次の Start CDC が 0.1.561 のスタックから 9098 のルールを削除し、そうしたスタックは再デプロイするまで 0.1.561 のキャプチャリストの照合を維持します。
- 既に行が書き込まれた可能性がある 0.1.561 セッションの除外設定は omit-only (ターゲットの DEFAULT) のまま残ります。Change & reload で変換してください。
- 0.1.561 にダウングレードするとセッションは新しく始まります。先に Cut over で削除された DEFAULT を復元してください。
- ライブでは未検証: 圧縮したキャプチャリスト形式、キャプチャリストのエスケープの大部分、PostgreSQL のオーバーレイと CDC 側、S3 ベースの台帳。

## v0.1.561

### 追加

- **green でないすべての cut-over readiness 項目に「Explain with AI」を追加しました。** 「Cut-over readiness」で `Failed` または `Heads-up` の項目に、「Tables needing attention」の失敗テーブルと同じボタンが表示されます。チャットはその項目の名前、状態、画面に表示された説明文そのものを根拠とし、ラン全体の cut-over 準備状態 (amber の項目でも cut-over が止まっている場合があるため、チップの色を go/no-go として示しません)、移行が意図的に落とした行、ラン全体の集計値を受け取ります。項目ごとに会話を分けて保持し、全テーブルが一致したランで amber の項目を直すべき不一致として扱わないよう専用の枠組みを使います。`Passed` と `N/A` の項目にはボタンはありません — 診断する対象がなく、そこにまでボタンを置くと注意が必要な項目の合図が薄れるためです。AI Assist がオンのときのみ表示されます。

### 変更

- **「Source rows (est.)」が推定値の根拠と時点を示すようになりました。** テーブル別の移行ステータスはソースをスキャンなしのカタログ推定値として読みます (稼働中の本番ソースに `COUNT(*)` を実行することはなく、正確に数えるのはターゲット側のみです)。しかしターゲットと数字が異なる理由が画面のどこにも説明されていませんでした。PostgreSQL ソースでは各値にカーソルを合わせると、統計が最後に更新された時刻 (ANALYZE または VACUUM) が表示されます。パーティションテーブルは最も更新の古いパーティションが基準で、一度も ANALYZE されていないパーティションがあるとその行は推定値から抜けるため「不明」と表示します。統計のまだないテーブルはダッシュではなく **not analyzed** と表示されます。Aurora PostgreSQL 17 での実測: `users` は統計が 4 日前のものだったため実際の 108 行が 100 と表示され、`inventory` はその後の書き込みより前の ANALYZE に基づくため 66 行が 62 と表示され、小さなテーブル 3 つは一度も ANALYZE されていませんでした。列ヘッダーのツールチップもソースエンジンに合わせた文言になりました。以前は PostgreSQL でも MySQL の `information_schema`/InnoDB サンプリングしか説明していませんでしたが、PostgreSQL ではこの値はプランナーの `pg_class.reltuples` です。時刻はテーブル別の `pg_stat_get_last_*_time()` 統計関数から読みます (スキャンなし)。パーティションテーブルごとにビュー全体が再評価される `pg_stat_all_tables` ビューは使いません。ソース接続で最後に読むため、失敗しても行数に影響せず、その後のレプリケーションスロットの読み取りも止めません。ソースを読めないときは空にして、古い時刻が代替値に付かないようにしました。MySQL のツールチップには MySQL 8.0 の `information_schema_stats_expiry` キャッシュ (既定 24 時間) も明記し、プラットフォームで異なる autovacuum のしきい値は記載していません。MySQL は InnoDB の統計時刻を `mysql.innodb_table_stats` に保持しますが、最小権限の移行ユーザーは通常これを読めないため、MySQL ソースでは時刻なしで推定値のみを表示します。
- この更新がソースに `COUNT(*)` を実行すると誤って記していたコードコメント 3 か所を修正しました。

## v0.1.560

ライブの PostgreSQL CDC 実行をレビューして見つかった 4 件です。テーブル単位の AI ボタンがクリックしたテーブルを無視し、identity シーケンスの再同期がアプリケーションに重複キーを渡しうる状態で、レプリケーションスロットのパネルが古い値をライブとして表示し破壊的な対処を勧め、デッドレターの案内が CDC 実行中はツール自身が封じている復旧手順を指示していました。

### 修正

- **失敗テーブル 1 件の「Explain with AI」が全テーブルについて回答していました。** 「Tables needing attention」のテーブル単位ボタンは正しい単一テーブルの facts を渡していましたが、このチャットにはラン全体用のツール (`get_validation_summary`, `list_validation_mismatches`) も渡されます。これらはテーブル引数を取らず検証済みの全テーブルを返し、システムプロンプトはそのツールの使用を指示しながら、クリックされたテーブル名を挙げることも、他テーブルの報告を禁じることもしていませんでした。`scope="table"` は言い回しの名詞を選ぶだけだったため、テーブル単位の回答とラン全体の回答が実質同じになっていました。失敗テーブル 7 件の状況でライブ確認しました。プロンプトが対象を**明示**し回答をそのテーブルに限定するようになり、ラン全体のツール出力は文脈としてのみ許可されます (テーブル固有の原因とパイプライン全体の原因を見分けるため)。この制限はツールを渡す段落の**前**に置き、ツール使用の例外ではなくその使い方を規定するようにしました。新しい引数を省略すればプロンプトはバイト単位で従来と同一なので、ラン全体の呼び出し側が影響を受けないことが証明されます。

  見た目だけの問題ではありませんでした。あるテーブルの実際の値の相違が、**他テーブルの所見から導いた推論で説明され見過ごされました。**

- **validation 後の identity シーケンス再同期は、ターゲットが遅れている場合に延期 (DEFER) します。** この同期は各シーケンスをターゲットの `MAX(pk) + 1` に設定し、その正当性の根拠は文書化された前提ひとつ — 「CDC がドレインされソースが凍結された後」に実行される、という点です。それを誰も確認していませんでした。ライブ確認: writer が書き続け CDC が停止した状態の実行が **SUCCESS** として記録され、「cut-over 後のアプリの最初の insert は衝突しえない」と断言しつつ、`orders` を `RESTART WITH 521` に進めていました — `521, 522, 523, 524` をターゲット欠落として並べた、まさに同じレポートの中で。アプリの最初の insert は、まだ配信されていない CDC の行と衝突します。7 つのうち 4 つのシーケンスが、ソースが既に使った id に着地していました。証拠は既に計算済みで、ただ参照されていませんでした。

  現在はレポート自身がターゲットの遅れを証明する場合にスキップし、該当テーブルと解消条件を挙げた WARNING として記録します。Cut over が同期を再実行するため、延期で失うものはありません。

  「遅れている」の判定は「ランが不一致だった」ではなく、意図的に狭い**陽性の証拠**のみを使います。チェックサムのみの相違 (行数が同じで欠落なし) では `MAX(pk)` は正しいので、そこでは同期が引き続き実行されます — スキップすれば実際の安全装置を失います。次の 2 つの信号のいずれかで十分です: `missing_on_target > 0` (reconciliation が走った場合の正確な信号) または `source_row_count > target_row_count` (ROW_COUNT モードも網羅)。

- **レプリケーションスロットのパネルが古い読み取り値をライブ状態として表示し、破壊的な対処を示していました。** スロットは source/target の行数を更新したときにしか読まれませんが、パネルは CDC の 5 秒周期ごとに再描画され、読み取り時刻もなく、Stop/Start CDC でリセットもされませんでした。ライブ確認: CDC 停止中に行数を更新して `active=False` が記録され、Start CDC 後も実際のスロットは `active=True` で保持 WAL 15 MB をドレイン中だったのに、パネルは「Replication slot has no consumer」と表示し続けました。パイプラインの開始・停止時にスナップショットを破棄するようになり (別の状態で読んだ値は、もう存在しない、あるいはまだ存在しなかった consumer を表すため)、パネルはスロットを読んだ時刻と再読み取りの方法を表示します。

  案内文そのものも誤りでした。「Resume CDC, or delete the CDC infrastructure to drop the slot」は 2 つの対処を同格の選択肢として示していましたが、後者はスロットと共に、そのスロットがターゲットのために保持しているすべての変更を削除します — 再起動すれば再生されるはずのバックログそのもので、後から復旧できません。Start CDC を先に案内し、削除は CDC 実行を放棄する場合に限り、何が失われるかと併せて示すようにしました。

- **デッドレターの案内が、CDC 実行中はツールが拒否する復旧手順を指示していました。** 「Confirm the effect of these drops in Validation」は、欠落行は reload で直り、余剰行はテーブルを「drop して reload」する必要があると述べていましたが、このカードはシンクがストリーミング中のときにしか表示されず、まさにその状態で Full Load は drop-and-recreate の選択肢を一切提示せず、再実行はライブパイプラインと衝突すると警告します。2 つの画面が互いに矛盾していました。どちらの復旧にも先に Stop CDC が必要であること、そしてその選択肢が表示されない理由を明記するようにしました。

## v0.1.559

v0.1.558 で入れた修正がライブ再検証では効いていないことが判明し、二段上にあった真の原因を修正しました。原因の特定にライブ検証が二度必要だった事案なので、仕組みを以下にすべて記します。

### 修正 — 静かな CDC データ破損、その残りすべて (プラグイン v48 → v50)

- **CDC が書き込んだ NULL がソース列の DEFAULT 値としてターゲットに保存され、v0.1.558 の修正では防げませんでした。** v48 のシンクプラグインが登録され RUNNING の状態でも、`n int DEFAULT 7` に NULL を書き込む CDC の insert/update は Aurora DSQL には `7` として到着しました。原因は Kafka の `JsonConverter` です。`replace.null.with.default` が true のとき **双方向ともに** null をフィールドスキーマの既定値へ置き換え、その true がデフォルト値です。

  ```java
  シリアル化   convertToJson:    if (value == null)
                                  if (schema.defaultValue() != null && replaceNullWithDefault())
                                    return convertToJson(schema, schema.defaultValue());
  逆シリアル化 convertToConnect: if (jsonValue.isNull())
                                  if (schema.defaultValue() != null && replaceNullWithDefault())
                                    return schema.defaultValue();
  ```

  いずれも connect-json 3.7.0 のバイトコードで確認し、ライブの MSK Connect ワーカーのログにも `Kafka version: 3.7.0` とフラグが `true` で出ていました。Debezium はこのフィールド既定値をソース列の `DEFAULT` 句から埋めるため、`DEFAULT <x>` と宣言された列では NULL を書く CDC の insert/update がすべて `<x>` に変わりました。するとシンクはソースが NULL の箇所に既定値を忠実に書き込みます。エラーもデッドレターもログもありません。検出できたのは Validation の CHECKSUM だけでした。**PostgreSQL 固有ではなく、MySQL も同様に影響を受けていました。**

  両方のワーカー設定で `key.converter.replace.null.with.default=false` と `value.converter.replace.null.with.default=false` を固定します。

- **関わる層は三つあり、どれも省けません。** 先の二度の試みが見落としたのはまさにここです。
  1. **ソースワーカーのコンバータ** — シリアル化経路が置き換えるため、既定値はすでに送信 JSON に焼き込まれ、NULL はソースコネクタを出てすらいませんでした。シンクのみの固定では直らないことをライブで確認しました。「ソースコネクタはシリアル化しかしないので送信データは無傷」という判断が誤りでした。Struct のスロットを読めば本物の null が返りますが、その後 `convertToJson` が**出ていく途中で**既定値を戻します。
  2. **シンクワーカーのコンバータ** — さもなければ送信された null が入ってくる途中で既定値に戻ります。
  3. **シンク jar の読み取り** (v0.1.558 の `getWithoutDefault`) — さもなければ `Struct.get(Field)` が読み取り時点で三度目の置き換えを行います。

  実際の jar でオフライン検証しました。フラグが `true` なら `getWithoutDefault` は**すでに**既定値を返すため v48 の変更だけでは無効です。`false` なら `getWithoutDefault` は null を、`get(Field)` は依然として既定値を返すため、フラグ修正後は v48 の変更が必須です。

- KEY コンバータも同じ理由で固定します。再キー化されたテーブルのキースキーマは同じソース既定値を持つため、追加されたキー列を含まない DELETE の before-image が、実際には null の値を non-NULL に**捏造**されていました。固定すればキーは忠実に渡ります。ただしこれで得られないこともライブで確認しました。再キー化されたテーブルを `REPLICA IDENTITY DEFAULT` に切り替えると、DELETE はシンクに到達せずログ一行もなく上流で破棄されます。つまりシンクの null キーガードはこの経路では働く機会がなく、その構成を**ブロックする事前チェック**が実際の保護です。

- シンク ZIP の内容は v48 とバイト単位で同一ですが、プラグインバージョンを上げます。`PluginVersion` はカスタム名を持つ不変リソース `AWS::KafkaConnect::WorkerConfiguration` の名前を決めるため、名前衝突なしに置き換えられる唯一の手段がバージョン更新です。他のプラグインバージョン更新と同様に、**稼働中の CDC スタックには Delete + Deploy infrastructure が必要です。**

## v0.1.558

同じ稼働中の PostgreSQL 17.7 → MSK → Aurora DSQL パイプラインから得た 5 件です。2 件は静かな CDC データ破損、1 件はテーブルを恒久的に検証不能にする問題、2 件は測定値と反対の内容を運用者に示していた画面です。

### 修正 — 静かな CDC データ破損（プラグイン v47 → v48）

- **シンクがソースが NULL を保持している位置に列の DEFAULT を書き込んでいました — 両方のソースエンジンで。** `Struct.get(Field)` は null スロットをスキーマの既定値に**置き換え**（connect-api 3.7.0 のバイトコードで確認）、Debezium の `TableSchemaBuilder` はその既定値を**ソース列自身の `DEFAULT` 句**から設定します。そのため DEFAULT を持つ nullable 列への CDC 書き込み NULL はすべて既定値として着地していました — 実機で再現: 列が `IS NULL` の行が既定値を保持して Aurora DSQL に到着し、エラーもデッドレターもログも一切なく、対照は正常でした（明示値は伝わり、省略時はソース自身の既定値）。Validation の CHECKSUM だけが捕捉し得ました。フィールド値は今後**そのまま**（`getWithoutDefault`）読まれます。Debezium シンクにとって正しい読み方である理由: レコードとスキーマは常に同じスキーマバージョン由来なので、null スロットはソース値が本当に NULL だという意味であり、しかも Debezium は値が既定値と**等しくても**実値を入れるため、動いていたものが壊れません。**PostgreSQL 限定の修正ではありません: MySQL も同様に誤っており、その挙動も変わります。**
- **同じ置換が、キーを付け替えたテーブルで null キーの DELETE ガードを発火不能にしていました。** 付け替えたテーブルの**キースキーマにも**ソース既定値が載り、ソースコネクタは null キー要素で中断しません（`Failed to properly convert key value` を記録して継続）— そのため `Struct.get` が before-image に無かったキー要素を**捏造**しました。`requireNoNullKeyComponent` は**決して発火できず**、DELETE は架空のキーで送られ **0 行**に適用されて確認応答されました — ソース行は消え、ターゲットの複製は永久に残ります。スロットをそのまま読めば NULL が復元され、**既存の**ガードが実行可能な対処（`run ALTER TABLE <t> REPLICA IDENTITY FULL`）と共に発火します。新しいガードは追加していません — それが小さい変更で、易しい問いでした。
- 既存の cdc-stack には **Delete + Deploy CDC infrastructure** が必要です — `Start CDC` はプラグインを再登録しません。

### 修正 — そもそも検証できなかったテーブル

- **PostgreSQL の `point`・`polygon`・`money` 列 1 つがテーブル全体のチェックサムを恒久的に失敗させていました。** `_checksum_kind` が PostgreSQL の列を **MySQL の空間型名の集合**で分類しており、MySQL の集合には `point` と `polygon` が含まれます — PostgreSQL も全く別の型に同じ名前を使います。その結果 PG の `point` が `binary` 種別に落ちて `encode(col, 'hex')` を描画し、これはソースの `point` にも text のターゲットにも存在しません: 実際の `run_validation` で `csum=None, ERROR=UndefinedFunction` として測定されました。`money` は同型で描画が違うだけ — ターゲットは numeric なので分岐は正しいものの、`round(money, integer)` も存在しません。Full Load は両方正しく移行するので**データはあるのに検証だけ不能**であり、カットオーバーのゲートは errored なテーブルで（正しく）ブロックするため、**恒久的な行き止まり**となって運用者を Fast sweep や ROW_COUNT へ押しやりました — 比較していない列について clean を報告できる唯一の経路です。空間型の分岐は MySQL 専用になり、解決できなかった PG のターゲット型は MySQL の型表ではなく Schema Conversion 自身の置換から導出され、numeric の分岐は `(col)::numeric` へキャストします（本物の numeric には no-op）。稼働中の PostgreSQL 17.11 と稼働中の DSQL で測定: ソース `('(1,2)'::point)::text` → `(1,2)`、ターゲット `('(1,2)'::text)::text` → 同一バイト、`money` は両方 `12.340000`。**MySQL ソースの移行で描画される SQL はバイト同一です** — キャストは PG ソースのフラグで制御しています。「等価」より「不変」のほうが守るのが安い性質だからです。

### 修正 — 自らの測定値と矛盾していた画面

- **CDC モニタが、生きた変更ストリームの上にも、完全に停止したシンクの上にも、最強の全クリアを描画していました。** idle の判定と停止検出はどちらも**同じ 0.1 rec/s のしきい値**に依存し同じ帯域で盲目になり、しかも配備済みの 5 分ハートビートがそこでソースレートの実際の床になるため、しきい値を下げることもできません。実機測定: 72 秒で変更 6 件 → ソース 0.06 rec/s のとき、UI は緑の *"No changes flowing — pipeline idle"* と *"Caught up — no replication lag"* を、**そのレートを表示する自分のゲージの真上に**描画しました。さらに悪いことに、ソースは生成し続けているのにシンクが**何も**適用していない全面的な複製停止も同じ帯域に入り、同一の緑を描画しました。カットオーバーの時期を判断するときに読むまさにその表示です。各行は今後**測定値と排除できないこと**を述べ（*"At or below the idle floor (0.06 rec/s in, 0.00 rec/s out) — up to ~6 changes/min is indistinguishable from drained"*）、ラグのカードは *"Caught up"* ではなく *"No replication-lag datapoint in the recent window — the sink reports lag only while it is applying"*、トーンは緑ではなく中立、ツールチップも idle を排出の証拠として提示しません。0.03 rec/s（= 実際の変更ストリーム）に *"pipeline idle"* を断定していたテストがそれ自体欠陥であり、今は正直な文言と**停止したシンク**のケースを固定します。
- **Stop CDC は *"You can stop and restart as often as you like"* と述べていましたが、PostgreSQL では保持されたレプリケーションスロットが停止中ずっとソースの WAL を固定します。** コネクタ設定は意図的に `slot.drop.on.stop=false` です — それが位置が生き残る**理由**です — しかし非アクティブなスロットも `restart_lsn` 以降のすべての WAL セグメントを保持し、PostgreSQL の既定 `max_slot_wal_keep_size = -1`（稼働ソースで測定）ではサーバ側の回収が**まったくありません**。スロットの健全性を警告していた唯一の場所は、まさにこの状態で到達不能でした — CDC が**ストリーミング中のみ**描画されるためです。ダイアログは今後、PG 限定の段落でスロット・無制限の保持・それを解放する唯一の操作（Delete CDC infrastructure）を明示し、誘い文句は *"Restart as often as you like — but do not LEAVE it stopped."* に限定されます。MySQL の文言はバイト同一です: binlog の保持はソース自身の方針であり、このツールが握るスロットではありません。スロットの読み取りは**固定している WAL のバイト数**も報告します — すでに `restart_lsn` を読んで使っていなかった**既存の `SELECT` 1 回**の中で計算し、**恣意的なしきい値なしに**事実としてのみ提示します。ストリームが生きている間に保持バイトが増えるのは正常で、絶対的な警報線は推測を上限のように提示することになります。

### 修正 — データ損失を「問題なし」と述べていた事前チェック

- **CDC の列チェックが `bit`/`bit varying` の 3 つの宣言形を "carries fine" と述べていましたが、事実ではありません。** `bit`/`varbit` を**配列要素の場合のみ**問題とみなし、コメントはスカラーの bit/varbit が「正常に複製される」と断言していました。配布済みシンクに対する実機測定の結果、**4 つの幅の帯域のうち 3 つでデータが失われます**: **長さ未指定**（`atttypmod = -1`、Debezium は 2147483647 ビットと報告）または **65535 超**は、ターゲットが格納できない幅なのでシンクが拒否し**行全体がデッドレター**。**幅 ≤ 1**（素の `bit`、`bit(1)`、`bit varying(1)`）は Debezium が 1 ビット列を Connect の BOOLEAN にマッピングするため、ソースと Full Load が `1`/`0` を描画する位置に `true`/`false` として到着。**`bit varying(n)` の 2..65535** は Bits ペイロードに値ごとの長さが無いため、`n` より短い値が先頭にゼロを得ます。正確なのは n ≥ 2 の `bit(n)` だけです。**いずれもシンク側ではどのプラグインバージョンでも修正できません** — ワイヤは本物の PostgreSQL `boolean` と区別できない素のブール値を運び、バイト列には長さがありません — だからこそ事前チェックである必要があります。上限は Java ソースを読むテストでシンクの `MAX_STORABLE_BIT_LENGTH` に固定し、両者がずれないようにしました。旧挙動を**固定していたテスト**は削除しました。
- **同じチェックがテーブル全損を過大に主張していました。** *"EVERY insert, update and delete on this table dead-letters … nothing reaches the target"* と述べていましたが、実機では問題の列を NULL のままにする行は**正常に着地**します — シンクの変換器は非 NULL 値にしか到達しません。今後は *"every insert, update and delete that POPULATES this column"* と述べ、必ずしもテーブル全体ではないことを明示するので、過大な阻害文言を根拠にテーブルをキャプチャ対象から丸ごと外す事態を防げます。（*"for the jsonb target column"* も、ターゲットが text であるスカラーには誤りでした。）

## v0.1.557

稼働中の PostgreSQL 17.7 -> MSK -> Aurora DSQL パイプラインを実際に動かし、各発見を敵対的に検証して見つけた 8 件です。うち 5 件は **false MATCH** の経路 — データが違うのに Validation が同一と報告する — であり、カットオーバーのゲートはその判定を読みます。

### 修正 — Validation が異なるデータを MATCH と報告し得ました

- **Validation が両端を Step-1 Evaluation の列リストで描画していたため、Step-1 以降にソースへ追加された列をどちらの端も比較していませんでした。** ツール自身の `run_validation` と実際のカットオーバーゲートで測定: ソースの `b` 列がインベントリに無いと、ソースとターゲットのチェックサムがともに `987905485956210544` → `matched=True`、`release=clean` となり、ターゲットの `b` は全て NULL でした。CDC 中はツール自身のドリフト復旧案内を辿ると到達し、**Full Load のみ**の実行ではデッドレターもバナーも一切ありません。Validation は今後ソースの現在の列集合を読み、比較が一度も見ていない列があればその名前を示してテーブルを **`unverified`** と判定します — 決して `matched` にはしません。この読み取りに**追加コストはありません**: numeric スケールのゲートが既にテーブルごとに発行していたカタログ読み取り 1 回が両方の検査を担います（読み取り回数を数えるテストで固定）。逆方向（カタログが返さないインベントリ列）は**意図的に報告しません**: 権限でフィルタされた MySQL の `information_schema` は部分集合を返し、ソースの `DROP COLUMN` と区別できないため、報告すると誤警報になります。その方向は既に自力で fail-closed です。
- **チェックサムの numeric `to_char` マスクが `10^65` でオーバーフローして `####` になり、同符号の大きな値がすべて同一にハッシュされていました。** 等しい値が**一つも無い**2 つのテーブルがともに `1731913885547001690` でした。コンバータが `numeric(80,0)`/`numeric(100,10)` をそのまま通し（クランプは精度 1000 超でのみ発動）、Aurora DSQL がその桁を正確に格納するため到達します。マスクは撤去し、`round(col, s)::text` がスケールを固定して `numeric_out` がどの精度でも正確な桁を出します。114 組のスイープ（`NaN`、±`18446744073709551615`、`10^63..10^66`、64/65/66 ナイン × スケール 0/2/4/6/30/**-2**）で旧描画と 31 組が異なり、**そのすべてが `|round(v,s)| >= 10^65`** — 変わったのは false MATCH の帯だけです。末尾ゼロのパディングは保たれ（`round(0.5,6)::text` → `0.500000`、両エンジンで同一）、追加スキャンなしで約 4〜6 倍高速です。MySQL ソースはもとより影響を受けません（`DECIMAL` は 65 で上限）。
- **チェックサムが両端を Step-1 の宣言スケールに丸めていたため、ソース列のスケールが増えると必ず等しくなりました。** ソース `numeric(12,4)` の 1.2345 に対しターゲット `numeric(12,2)` の 1.23 が両端とも `2173333018188135561` — 3 行中 2 行が異なるのに MATCH、エラーもデッドレターもなく、CDC 無しの Full Load 経路だけで到達します。描画スケールは今後ソース型の新鮮な読み取りから取ります。意図的な丸めはそのままなので、ツール自身がクランプしたターゲットスケールは引き続き等しく比較されます。
- **`extra_float_digits` だけが PostgreSQL ソースセッションで固定されておらず、チェックサムがローダ自身の劣化した式を再利用していたため、その損失が MATCH と報告されました。** float 配列は `CAST(to_jsonb(col) AS text)` で読みます。ソースが下げられた値を継承すると（RDS/Aurora は -15..3 を許容、パラメータグループで設定可能）流入時に切り捨てられます。`-5` で測定: `12345.6789012345` → `12345.6789`。今後は `3` に固定します。正の値はすべて PostgreSQL の最短往復出力を選ぶので、ターゲット側の設定に関わらず一致します。
- **float 列が CHECKSUM から完全に除外されていた**ため、float の相違が見えませんでした。今後は PostgreSQL ソースについて、両エンジンで同一であることを測定した描画で比較します。これが `NaN`/`±Infinity` の破損を**検出可能**にします: Kafka Connect 自身の `JsonConverter` が正しいワイヤ文字列 `"NaN"` をシンクが見る前に `0.0` に変えるため、いかなるシンクの変更でも復元できません — 誠実な対処は復元できる振りではなく fail closed です。`-0.0` は依然検出不能で、そのように文書化しました: `to_jsonb` が両エンジンで符号付きゼロをともに `0` と描画し、Aurora DSQL は格納された `-0.0` を `0` に正規化するため、ここで不一致を出せば恒久的な誤りになります。

### 修正 — 静かな CDC 障害

- **キャプチャ対象テーブルへのソース `TRUNCATE` がどこにも複製されず、どこにも現れませんでした。** Debezium の `skipped.operations` は既定が `t` で（配布 jar のフィールド説明から直接確認）、cdc-stack はそのキーを設定したことがありません。前後に対照 INSERT を置いて測定: 対照は両方ターゲットに到達し、TRUNCATE は**レコードを一切生成せず**（当該分の poll/write レート 0、ログ 0 行）、テーブルはソース 1 行対ターゲット 10 行で終わりました。テンプレートは今後 PostgreSQL ソースで truncate を発行し、シンクは TRUNCATE を**名指し**してデッドレターにします: Aurora DSQL に `TRUNCATE` は無く正しい適用が存在せず、ターゲットは切り捨てられた行を保持し続け、復旧は **Drop & reload** です（upsert のみの reload はソースに無い行を除去できません）。シンクの分岐が無いとイベントは delete 経路に落ち *"Cannot build DELETE ... no primary key"* としてデッドレターになっていました — 見当違いのことで大声を上げる形です。**MySQL は変更しておらず、これは不在ではなく既知のギャップです**: MySQL プラグインは `debezium-connector-binlog-2.7.4.Final.jar` を同梱し、そのバイトコードが同じ既定値で truncate 発行をゲートするため、MySQL ソースも同じように盲目です。その経路は稼働中の MySQL ソースで未検証のため、ブロックはバイト同一のまま残しテストで柵を設けました。
- **ソースコネクタの列単位の値変換失敗が、その列を静かに NULL として届けていました。** `NaN` を保持する `numeric` と `bit(n)[]` 列がそれぞれ列名を含む ERROR を記録し、空で到着しました。行は**到着し**、デッドレターは無く、CHECKSUM だけが見られました。モニタは今後それらの行を読み、テーブル・列・型を名指しします。意図的に**デッドレターではなく**、**スキーマドリフトの種類でもありません**: これらの行はターゲット上にあり、隔離として数えるとカットオーバー判断が依拠する数値が膨らむからです。実際に採取したログ 33,812 件で検証 — ERROR 18 行が 6 つの異なる列に解析され、2 つのパーサは証明可能に排他で、2 つの読み取りは各自の位置を保つため互いの未確認行を飛ばせず、レコードは (テーブル, 列, 型) のみを保持するのでいかなる値も UI や永続ログに届きません。
- **ADD COLUMN ドリフトに対してツールが推奨していた復旧はそれを修復できず、その replace 変種は治した列を破壊しました。** テーブル単位の Reload はドリフト前の列しかコピーせず、`SKIP_EXISTING` は既存行を書き直さないため、デッドレターになった UPDATE は Reload では**到達不能**でした。案内は今後、何が何を実際に修復するのかを正確に述べ、replace は変換に無い列をターゲットが保持している場合、運用者が手で追加した列を静かに落とす代わりに**拒否**します。**意図的に追加しなかったもの**: オプトインの上書き reload モード — Aurora DSQL の複数行 `INSERT ... ON CONFLICT`（衝突しない行を静かにスキップする）をホットパスに載せ、より小さな欠陥を直すために最悪の欠陥クラスを賭けることになり、`Drop & reload` が既にデッドレターの UPDATE を修復します。Full Load のローダはバイト同一です: 再開は依然未完了の PK レンジのみを再実行し、実際の読み込み中キャンセルで稼働検証しました。

### 追加

- **CDC が運べない列を名指しする事前チェック** — 課金されるインフラが作られる前に。PostgreSQL ソースでは `interval[]`、`varbit[]`、`money[]`、`xml[]`、`point[]`、`name[]`、`tsvector` はすべての変更イベントから落ち、`bit(n)[]` は変換が失敗し、`timetz[]`・精度指定のない `numeric[]`・`bytea[]` は行全体をデッドレターにします。いずれも Full Load は正しく投入するので、相違は CDC で到着した行にのみ存在します。意図的に非ブロッキングの WARN です: FAIL にすると、それらの列を正しく運ぶ Full Load まで止め、UI には解消手段がありません。多次元配列はチェックせず文書化しました — `attndims` は*宣言上*の次元数に過ぎず PostgreSQL は双方向とも強制しないため、実際の 2-D 値を見逃しつつ 1-D のみの列で誤発火します。
- シンクプラグイン **v46 → v47**。既存の cdc-stack には **Delete + Deploy CDC infrastructure** が必要です: `Start CDC` はプラグインを再登録せず、`skipped.operations` の変更がいずれにせよソースコネクタを置き換えるため、両者は同じ 1 回の再配備です。

## v0.1.556

### 修正

- **長さ指定のない PostgreSQL `bit varying` 列が CDC シンクタスクを即座に落とし得ており、デッドレターキューは構造上それを捕捉できませんでした — コネクタは RUNNING を報告するのに複製は停止します。** この種の列は `atttypmod = -1` のため、Debezium の `Bits` スキーマには実際の列幅ではない `length` が載ります。シンクはビット文字列を**その宣言長まで**先頭ゼロで詰めるので、`String.repeat` に数ギガバイトの配列を要求し、JVM が `OutOfMemoryError: Requested array size exceeds VM limit` を投げました。`OutOfMemoryError` は `Exception` ではなく **`Error`** なので、`errors.tolerance=all` とデッドレターキューはこれを**見られません**: タスクは *"will not recover until manually restarted"* と共に死に、そのタスクが担当していた Kafka パーティションの消費がすべて止まり、複製が停止しました。2026-09-27 に Aurora PostgreSQL 17.7 ソースで実観測し、コネクタの MCU を上げても一部パーティションだけが進み OOM は再発し続けました。シンクは今後、Aurora DSQL が文書化する `character varying` の上限（65535 バイト）を超える宣言長を、**列の型と対処方法を明示したデッドレター**として拒否します — それより長いビット文字列は変換後のターゲット列にいかなる場合も格納できないため、ターゲットが受け入れる値を拒否することはなく、回復もスキップもできない `Error` が通常のデッドレターになります。負の宣言長も同様に拒否します。該当列に明示的な幅を与える（`bit varying(n)`）、キャプチャから除外する、あるいはそのテーブルは Full Load のみで移行してください。**v0.1.555 が生んだ欠陥ではありません** — このコードはそれより前から存在し、v0.1.555 の配列対応がテスト中に `varbit` 列をこの経路の前に置いただけです。ガードを外すとテストが失敗するのではなく**テスト JVM が同一のメッセージで死ぬ**テストで固定しました。
- **プラグイン `v45` → `v46`。** 既に配備済みの cdc-stack は取り込みません: `Start CDC` はプラグインを再登録しないため、既存パイプラインには **Delete CDC infrastructure** の後に **Deploy CDC infrastructure** が必要です。

### 既知の制約（ライブ実測により v0.1.555 の記述を訂正）

稼働中の PostgreSQL 17.7 → MSK → Aurora DSQL パイプラインで確認しました。いずれも**行は到着しデッドレターも発生しない**ため、Validation の CHECKSUM だけが差分を明らかにします:

- **多次元配列は静かに NULL へ平坦化されます。** ソースの `int[][]` `{{1,2},{3,4}}`（`to_jsonb` は `[[1, 2], [3, 4]]`）が `[null, null]` として到着します。
- **`NaN` 要素が 1 つあると numeric 配列全体が失われます。** `numeric[]` はもちろん `numeric(p,s)[]` でも `NaN` があるとソースコネクタの配列読み取りが失敗し（`Failed to read value of array`）、列は NULL で到着します。v0.1.555 はこれを未検証として単なる `null` 要素と推定していましたが、実際はより悪いものです。
- **`bit(n)[]` は「スキーマが生成されない型」とは別グループです。** フィールドは存在し、ソースコネクタの*変換*が失敗して（`Failed to properly convert data value ... Failed to read value of array`）列は NULL で到着します。v0.1.555 は `interval[]`/`varbit[]`/`money[]`/`xml[]`/`point[]`/`name[]` と同列に記載しましたが、機構が異なります。
- 真に複製不能な 6 型は**確認済み**です: `interval[]`、`varbit[]`、`money[]`、`xml[]`、`point[]`、`name[]` はそれぞれ `No converter found for column ... The column will not be part of change events for that table` を記録し NULL で到着します。（`tsvector` も同様。）
- **ソースに列を追加すると、そのテーブルの複製が完全に停止します** — ターゲットにその列ができるまで。シンクは after-image の全フィールドを INSERT に列挙するため、DSQL テーブルに無い列がソースにあると、そのテーブルの**すべての**変更が `42703` でデッドレターになります。順序が重要です: 追加はターゲットから、削除はソースから。
- 正常動作を確認（対応不要）: 範囲外の時刻ガードは BC 日付・西暦 10000 以降・`±infinity` に対し問題の値を明示して正しく発火し、`inet[]`・`uuid[]`・`text[]` は正確に複製され、問題のある配列列がすべて NULL の行は正常に到着します（ガードは列単位ではなく**値単位**）。

## v0.1.555

### 修正

- **PostgreSQL CDC が配列カラムを Full Load が投入したものと異なる形で、静かに書き込んでいました — すべての時刻・JSON・浮動小数点の要素型で。** v0.1.547 のシンク（プラグイン v44）は配列カラムを `jsonb` としてバインドし dead-letter を止めた点は正しかったのですが、各**要素**をその **Java クラス**でレンダリングしており、しかも名前ベースの型変換より**前の raw な Debezium 値**の上で動作します。配備済みの `time.precision.mode=adaptive_time_microseconds` では `timestamp[]` の要素はエポックマイクロ秒の `Long`、`date[]` はエポック日数、`time[]` は午前 0 時からのマイクロ秒として届くため、いずれも「数値である」分岐に入り、PostgreSQL の `to_jsonb` が引用符付き ISO 文字列を書く位置に**裸の JSON 数値**が書かれていました。稼働中の PostgreSQL 17.11 での実測: `["2026-01-02T03:04:05.678"]` に対し `[1767322445678000]`、`["2026-01-02"]` に対し `[20455]`、`["03:04:05.678"]` に対し `[11045678000]`。`timestamptz[]` は `to_jsonb` の `+00:00` の位置に Debezium の `Z` を書き、`json[]`/`jsonb[]` は文書を埋め込まず**文字列として引用**し、`float8[]`/`float4[]` は Java の `toString` の桁を書いていました（PostgreSQL が `[1]`・平文の桁を書くところに `[1.0]`・`[1.0E30]`）。これらはすべて Aurora DSQL が受け入れる有効な `jsonb` なので書き込みは**成功**し、どこにも現れませんでした — 見つけられるのは Validation の CHECKSUM だけで、その時点でターゲットには既に誤ったバイト列が入っています。シンクは今後、要素の Debezium **論理型**で分岐するため時刻・JSON のケースは正確にレンダリングされ、浮動小数点レンダラは PostgreSQL の最短往復・非科学表記を再現します（ファズ検証: `float8`/`float4` 46,340 件中 46,340 件がコンパイル済みシンク経由でバイト一致、期待値は PostgreSQL が算出。配列ケースも 31 件中 31 件がバイト一致で、期待値は手書きせず PostgreSQL が算出）。
- **変更イベントから `to_jsonb` のテキストを復元できない要素型は、近似せず PostgreSQL の型名を示して dead-letter します。** dead-letter は回復可能ですが、利用者に見えない誤った値は回復できません。`timetz[]` — Debezium の `ZonedTime` は既に UTC へ正規化し、`to_jsonb` が保持するオフセットを捨てています（実測 `["03:04:05.678+09"]`、セッションの `TimeZone` に影響されない）。精度・スケール未宣言の `numeric[]` — Debezium がシンクに届く前に末尾のゼロを削るため、`to_jsonb` が出力する表示スケールが既に失われています（PostgreSQL は `1.50`、イベントは `1.5`）。`numeric(p,s)` と宣言すれば正確に複製されます。`bytea[]` — 表記が**ソース**の `bytea_output` 設定に依存し、イベントはそれを運びません。年 0001–9999 の範囲外の `date`/`timestamp`/`timestamptz` — Debezium は `infinity` を通常のエポック値として符号化するため、本当に遠い未来の日付と区別できません。そして午前 0 時からのマイクロ秒表現を持たない `time '24:00:00'`。
- **プラグイン `v44` → `v45`。** 既に配備済みの cdc-stack はこの変更を取り込みません: `Start CDC` はプラグインを再登録しないため、既存パイプラインには **Delete CDC infrastructure** の後に **Deploy CDC infrastructure** が必要です。MySQL ソースは影響を受けず、それは証明可能です — 配列の分岐は PostgreSQL ソースコネクタで制御され、MySQL の値変換器は配列スキーマをまったく生成しません。

### 既知の制約（今回文書化。新たに生じたものではありません）

- `interval[]`、`varbit[]`、`bit(n)[]`、`money[]`、`xml[]`、`point[]`、`name[]` は **PostgreSQL CDC ではそもそも複製できません**: Debezium PostgreSQL コネクタがスキーマを生成しないため、シンクが見る前にフィールドが変更イベントから失われます。Schema Conversion は引き続き `jsonb` にマッピングし Full Load も投入するので、CDC 経由で届いた行ではそのカラムが NULL になります。
- 多次元配列（`int[][]`）は PostgreSQL が `integer[]` として報告し、Debezium が 1 次元に平坦化して、本物の NULL と区別できない `null` 要素を送ります。次元数はソース側でしか分かりません。
- `oid[]` は `to_jsonb` が `["42"]`（引用符付き文字列）と書きますが、名前のない 64 ビット整数配列として届くため `int8[]` と区別できません。
- Full Load のソースセッションは `extra_float_digits` を固定しないため、既定値より低く設定されたソースではシンクが今後正確に再現する `float8` のテキストがずれます。

## v0.1.554

### 修正

- **PostgreSQL ソースでは、パブリケーション／レプリケーションスロットの前提チェックがすべての `Full load + CDC` セッションで死んでいました — 6 つの判定状態がすべて 1 つの SKIP に潰れていました。** ゲート `provisions_replication` がプロビジョニングの*構成*だけから導出されており（`_pg_cdc_handoff_stack(...) is not None`）、セッション中ずっと真のままだったため、ロードが終わった後も「この実行が両オブジェクトを作る」と主張し続けました — `Full load only` を実行した後にタイルを切り替えて CDC を追加する利用者にとっては、**決して作られない**ものを主張していたことになります。抑制されていた状態のうち 2 つは再スナップショットでも**修復できません**: 選択済みテーブルを欠くパブリケーション、そして INSERT/UPDATE/DELETE の一部だけに絞られたパブリケーションです。これはまさに、コネクタが RUNNING と報告しながら当該テーブル・変更種別を何も複製しない状態で、チェック自身の対処文が「目に見える失敗より悪い」と呼ぶ障害モードです。抑制はまた `_render_gapless_choice` を到達不能にしていました（そのトリガーが再スナップショットで解決可能な FAIL であるため）。ゲートは今後、**整合点をまだ通過していないこと**（watermark がないこと）も要求します: watermark があるということはロードが既に決着したという意味なので、その行はソースに対して判定されなければなりません。watermark のないセッションは意図的に SKIP のままです — その状態では「ロードはこれから来る」と「二度と来ない」を区別できず、推測するとツール自身が推奨するロード**中**の CDC インフラ配備フローを再び阻害します（v0.1.509/510 の回帰）。
- **記録済みのレプリケーションスロットがソースから消えている `snapshot.mode=never` の開始が、再スナップショットで補われると告げる非ブロッキングな WARN と判定されていました — 実際には補われず、Full Load 以降の変更が静かに失われます。** この状態は何も異常がなくても到達します: CDC の撤去はスロットを削除し、保持しすぎたスロットは PostgreSQL が `wal_status='lost'` で無効化します。watermark にスロット名が残っているため開始は `never` で構成されますが、`never` はスナップショットを**しません** — そのため Debezium は**現在**の WAL 位置に代替スロットを作成してそこから配信し、Full Load の整合点からその瞬間までの全変更を RUNNING と報告しながらスキップします。この行は今後、何がスキップされるかを明示し、実際の 2 つの経路（`Full load + CDC` で Full Load を再実行して新しい整合点を作る／選択した全テーブルを再スナップショットする）を提示するブロッキング FAIL となり、`pg_replication_objects_blocker` が Start で既に拒否している内容と一致します。実際に再スナップショットする開始には従来の WARN（再スナップショットの案内込み）を残します。
- **支出前の Deploy プローブが、遅れた拒否の代償が最も大きい状態を飛ばしていました。** `pg_objects_required_before_deploy` は watermark にスロット名が記録されていると False を返していました。この実行が作ったスロットはまだ存在するはず、という前提です。上の修正と合わせると、まさにその前提が崩れる地点です: 利用者は約 5 分・課金対象の MSK Serverless 作成を支払ってから、Start でようやく拒否に遭っていました。プローブは今後、ロードが整合点に到達した**すべての**実行で、どのタイルが選択されていても実行されます。watermark のない新規セッションは依然プローブしません — それがロード中の配備フローであり、阻害すると上記の回帰になります。残存する露出は当該関数の docstring に記録しました。

## v0.1.553

### 修正

- **PostgreSQL ソースで、2 つの画面が実際には RE-SNAPSHOT する CDC 開始を「RESUME する」と伝えていました。** `snapshot.mode` は、この実行の Full Load ウォーターマークに**記録された**レプリケーションスロットで決まります(`pg_snapshot_mode`)。ソース上に偶然残っているスロットでは決まりません。そのため両方の画面が、実際には選択したすべてのテーブルをストリーミングパイプライン経由で読み直す(バルクローダーより概ね一桁遅い)状態でも、ギャップのないハンドオフを約束していました。(1) 移行タイプタイルの「こういうときに選ぶ」文はカード上で最後までエンジン非対応のまま残っていた文字列で、*「すでにロード済みのターゲットにストリーミングを再開/接続するときに選択」*と書かれていました — MySQL では真ですが(ウォーターマークの binlog 座標からコネクタをシードする)、PostgreSQL でスロットが記録されていない「ロード済みのターゲット」は、このモードが担えない唯一のケースです。この文はタイル上で**推奨**を行う唯一の文なので、blurb と要件注記がすでに述べている内容を繰り返すのではなく、代替手段(「Full load + CDC」で再ロードする方がこのモードの再スナップショットより速い)を示します。MySQL の文言はバイト単位で同一で、他の 2 つのタイルは両エンジンで変更ありません。(2) 前提条件の行「CDC's publication and replication slot exist on the source」の PASS は *"replication slot "x" is present, so CDC can resume from it"* で終わっていましたが、これはプローブが**見つけた**スロットに基づく文でした。今はどちらが起きるかを明示します: `snapshot.mode=never` ならそのスロットから resume してどのテーブルも読み直さず、`snapshot.mode=initial` なら既にストリーミング済みのパイプラインは MSK にコミット済みのオフセットから継続し、初回開始では選択したすべてのテーブルを先にスナップショットする — そのコストと、いずれの場合も失われるものはない点を添えて示します。評価は警告ではなく PASS のままです。ソース側に欠けているものも修正すべきものもなく、原因別の説明と対処は既に CDC 開始カード(純粋な検査とは異なりコミット済みオフセットを参照できる画面)にあるためです。単独の CDC-only 開始を警告しない Deploy ダイアログの基準とも一致します。
- **同じ前提条件の行が、オブジェクトを作成するモードにおいて偽になりうる事実を断定していました: "Full Load creates the publication and replication slot at the snapshot LSN for this run, so they must not exist beforehand."** `Full load + CDC` タイルではこの行がまさにその説明文で SKIP されます — しかし**そのタイルでも Full Load を一切実行せずに Start CDC に到達できます**(Start をロードでゲートする処理はありません)。そうしたセッションでは、実行されなかったロードを断定していることになります。さらに「事前に存在してはならない」は正常経路でも要件ではありませんでした: ロードはテーブル集合が一致する publication を**再利用**し、同名の古いレプリケーションスロットを**削除**します。この行は意図的に SKIP のままです — ウォーターマークがなければ「ロードはこれから来る」と「ロードは来ない」を区別できず、その推測でゲートするとツール自身が推奨する「ロード**中**に CDC インフラをデプロイする」フローを再び塞いでしまいます(v0.1.509/510 の回帰)。変更したのは主張です: 条件(「ロードが実行されるまでは不在が想定される状態」)を述べ、ロードを飛ばす経路のゲートとして Start CDC を明示します。
- **先行課金となる Deploy ゲート周辺のコメントが「publication の不在がブロックする」と主張していました。** v0.1.507 以降そうではありません: `snapshot.mode=initial` ではコネクタ設定が `publication.autocreate.mode=filtered` を導出し、コネクタ自身の DB ユーザーが publication を作成するため、publication 不在 + スロット不在は**ブロックしません** — `pg_objects_required_before_deploy` が True を返すすべての状態でそうであり、「運用者が MSK Serverless の費用を払い Start CDC が拒否する」と書かれていた `Full load only` 完了後に combined へ切り替えたケースも含みます。コメントは今、このプローブが実際に何に反応するのか(存在するが使用できないオブジェクト、または `never` モードの開始が再開しようとする不在スロット)を述べ、検討の上あえてゲートしなかった残存リスクも記録します: ロード開始前にデプロイする combined セッションはプローブされないため、以前の実行が残した同名の古い publication に支出後に遭遇し、その時は Full Load 自身が正しい対処法とともに拒否します。動作の変更はありません。

## v0.1.552

### 修正

- **CDC インフラの削除が完全に失敗していました: `AttributeError: 'SecretValue' object has no attribute 'strip'`。** ティアダウンはレプリケーションスロットを削除するためにセッション自身のソース資格情報を読みます — IAM 付与を必要としない唯一の資格情報経路です — しかし `session.source_password` は `SecretValue` であり、この型の存在理由はまさに **`str` のように振る舞わないこと**です(`reveal()` のみを公開し、資格情報が誤ってログ行に補間されないようにする — Property 7)。それを str として扱ったため即座に例外が発生し、削除全体が「CloudFormation コンソールからスタックを削除する必要があるかもしれません」で失敗しました。cdc-stack は残り、**レプリケーションスロットもソースの WAL を固定し続けた**ままです — その資格情報経路が防ぐために追加された、まさにその結果です。ライブで報告されました。
- **…そして最初の不具合が隠していた、同じ系統の 2 つめ。** `_drop_pg_source_replication` が平文の `str` パスワードを `build_pg_source_write_engine` に渡していましたが、この関数は `SecretValue` を受け取り `reveal()` を呼びます — つまり報告されたエラーだけを直せば、`'SecretValue' has no attribute 'strip'` が 1 行後の `'str' has no attribute 'reveal'` に変わり、ティアダウンは同じように完全に失敗していたはずです。両方をまとめて修正し、テストは両端が共有する契約として**ラッパー**(生の文字列ではなく)を固定し、マスクされた `repr`/`str` まで検証して Property 7 がレビューではなく構造として成立するようにしました。
- **PostgreSQL の ARRAY カラムを持つテーブルへのすべての insert・update を CDC が失っていました — シンクの修正(プラグイン `v44`)。** v0.1.550 はこの損失を可視化し測定可能にしました。今回が実際の修正です。Debezium は配列を**論理名のない** `SchemaBuilder.array(...)` スキーマの `java.util.List` として渡すため、名前ベースのコンバータはそのまま通し、`setObject` が pgjdbc にマップ不能な型を渡していました(SQLSTATE 07006、恒久)。現在、配列は Schema Conversion が作成するターゲットカラムに合わせて `jsonb` としてバインドされ、そのレンダリングは PostgreSQL 自身の `to_jsonb` テキストと**バイト単位で一致**します — JSON 配列、順序どおり、NULL 要素は `null`、文字列はエスケープ、数値と真偽値はそのまま。Full Load はソース側で SQL により変換するため(`CAST(to_jsonb(col) AS text)`)、DSQL にすでにあるバイト列が**まさに** `to_jsonb` の出力であり、他の方法でレンダリングすれば Validation のチェックサムがすべての CDC 書き込み行で不一致になります。`to_jsonb` のテキストを正確に再現できない要素型(bytea、ネストした配列、複合型)は**例外を投げます**: 型を明示したデッドレターは回復可能ですが、チェックサムを通過する誤った値はそうではありません。MySQL は影響を受けず、それは証明できます — 値コンバータが配列スキーマをまったく出さず、分岐自体もソースコネクタでゲートされています。

  **稼働中の cdc-stack がこれを取り込むには `Delete + Deploy CDC infrastructure` が必要です** — Start CDC だけではプラグインは再登録されません。それまでは v0.1.550 の分類された 07006 バナーが損失を可視化し、修正されたチェックサムがそれを測定します。またこの修正は遡及しません: すでにデッドレター化された行は再送されないため、影響を受けたテーブルは Full Load を再実行して(冪等な `INSERT … ON CONFLICT`)値を最新化する必要があります。

### 追加

- **配列不具合の根本原因を防ぐガード: プラグイン ZIP を再ビルドせずに Java を変更して出荷すること。** デプロイされるシンクはコミットされた ZIP であってソースツリーではなく、両者が一致するかを誰も確認していませんでした — そのため v0.1.541 が Schema Conversion に配列→jsonb の置換を教え、コネクタは変更せず、すべてのテストを通過しながらシンクはその結果を静かにデッドレター化できました。現在、ZIP のコンパイル済みクラスが持つべき各挙動のマーカーを検証し、失敗メッセージが正確な復旧手順を示します(`mvn -B -ntp package`、再 zip、`PLUGIN_VERSION` の更新)。以前の ZIP に対して実行し `STALE for: pg array -> jsonb` を出すことで検証しました。再コンパイルではなくマーカーで検査するのは意図的です: テストスイートに Maven ツールチェーンを要求すると、これらの ZIP をコミットしている理由である「clone した直後にデプロイできる」原則が崩れます。

## v0.1.551

### 修正

- **Quarantined Records テーブルの「Records per page」が 5 秒以内に 10 に戻っていました。** このテーブルは約 5 秒の CDC ポーリング refreshable の中にあるため、再構築された `ui.table` がビルド時にハードコードされた値を復元していました — さらに `on_pagination_change` が**まったく無かった**ので、ブラウザ側の選択が Python に届いてすらいませんでした。現在はページ・ページサイズ・ソート・フィルタ文字列が refreshable の**外側**のホルダーに置かれ、変更時に書き戻されます。Full Load の進捗テーブルがすでに行っていたのと同じ形です。Quasar はソートを同じイベントで送るため、Time / Table / SQLSTATE のクリックが戻っていたのも同じ原因で、併せて修正されました。保存されたページはクランプします(レコード一覧は増え、フィルタもかかるので、保存された 3 ページ目が末尾を越えて空のテーブルになり戻る手段がなくなりえました)。Quasar の「All」(`rowsPerPage` 0)も 0 除算しません。フィルタは `bind_value` の**後**にシードします — NiceGUI の逆方向バインディングが初期同期で優先されるため、コンストラクタに渡した値はバインド時に消されます。そのため**稼働中**のデッドレターキューにフィルタを入力すること(このボックスが存在する唯一の状況)が次のティックで消えていました。
- **Reason 列がデッドレターメッセージを、役に立ち始めるところで切っていました。** Quasar は `wrap-cells` がないとすべてのセルを 1 行に保ってクリップします。そのため、ドライバのテキスト・PK・操作・失敗した SQL テンプレートを含む理由が `ON CONFLICT` 句の識別子の途中で切られていました — 失敗したカラムを名指しするまさにその部分です。現在は `wrap-cells` を設定します(Full Load の進捗テーブルはすでに設定済みでした)。
- **アクティビティログがデッドレターの理由を 500 文字で匿名の「…」に切っていました。** その上限には実際の理由があります — このファイルはサイズ上限とローテーションバックアップを持つ NDJSON で、1 イベントは 1 行でなければならないため、無限の補間(GTID セット全体、文全体を含むドライバメッセージ)が無限のフィールドを書いてはいけません。しかし 500 文字は、最も完全であるべき種類のエントリを切っていました。現実的なデッドレター行がそのまま収まる 2000 文字に引き上げ、切り詰めた場合は素の「…」ではなく**どれだけ落としたか**を明示します(`… [+N chars truncated]`)— 完全なメッセージと切られたメッセージを区別できない読者は、すべてを疑わなければならなくなるからです。トレードオフは明示的です: 1 行あたりの予算が増えるとローテーションセグメントごとに保持されるイベント数は減ります。

### 変更

- **エラーログのダウンロードが NDJSON から単一の JSON ドキュメントになりました。** NDJSON は 1 行 1 オブジェクトで、ログパイプラインには適していますが、運用者がこのファイルで実際に行うこと — 開く、または `json.load` / `jq` に渡す — には適していません。NDJSON は有効な JSON ではないため、どちらも失敗します。ファイルは `{schema, source, stack, exported_at, record_count, records: [...]}` になり、各レコードは NDJSON が出力していたものと**同じモデル**です: 追加・削除・変形されたフィールドはないので、ディスクに新たに到達するものはなく、資格情報を含まない保証も変わりません(Property 7 — テーブル / SQLSTATE / 理由 / PK / `?` プレースホルダの SQL テンプレート、行の値は決して含まない)。エンベロープはどちら側が生成したレコードかと、どの cdc-stack かを含むので、「CDC error log」という名前を中身から検証できます。CDC と Full Load のボタンは同時に切り替えました — 同じステップにある隣接した 2 つのダウンロードが別々の形式であるのは不要な差異です。

## v0.1.550

### 修正

- **PostgreSQL の配列カラム 1 つのために、そのテーブルへのすべての書き込みが静かに失われ、それを可視化できる唯一の検出器も壊れていました。** ライブの Aurora PostgreSQL 17.7 → DSQL 実行で発見: CDC ワークロードが `products.price` を 5 行更新したのに新しい価格が 1 つもターゲットに到達せず、それでいてテーブルは `src=15 tgt=15 missing=0 extra=0` と読め、コネクタは両方 `RUNNING`、DLQ バッジも静かでした。確認された連鎖: v0.1.541 がソースの `<t>[]` を **jsonb** に置換し始めた(DSQL に配列型はない)一方でコネクタを変更しなかったため、シンクが配列を**初めて**受け取ることになりました。Debezium は**論理名のない** `SchemaBuilder.array(...)` スキーマで `java.util.ArrayList` を渡し、シンクの型コンバータはそのような値をそのまま通し、`ps.setObject` が pgjdbc にマップ不能な型を渡してドライバが **SQLSTATE 07006** を発生させます — 恒久エラーとして正しく分類されるため、レコードはデッドレター化されオフセットはその先にコミットされます。after-image には常に配列カラムが含まれるので、`price` だけを変えた UPDATE も一緒に死にます。**Full Load は影響を受けず**、その非対称性がシンクだけが誤っている証拠です: ローダーはソース側で SQL により変換するため(`CAST(to_jsonb(col) AS text)`)、文字列しかバインドされません。MySQL は到達すらできません(値コンバータが配列スキーマを出さない)。本リリースはまだシンクを修正しません(新しいコネクタプラグインが必要)— 損失を**可視化し測定可能に**します。それが、運用者が対処できるギャップと、見ることさえできないギャップの違いです。
- **CHECKSUM が正しく移行された配列テーブルの全行を誤って不一致にし、本物の損失をノイズの中に隠していました。** `_pg_checksum_expr` は両端を 1 つの式でレンダリングしますが、配列カラムは `"col"::text` に落ちました — ソースでは `{audio,wireless,anc}`、jsonb ターゲットでは `["audio", "wireless", "anc"]` です。そのため Validation は損失の有無に関わらず MISMATCH を報告し、「あのテーブルは常に不一致」という認識が本物の失われた UPDATE を恒久的に再び沈黙させていたでしょう。現在は `to_jsonb(col)::text` でレンダリングします — `to_jsonb` は jsonb 入力に対して冪等なので両端に通用し、実際のソースと実際の DSQL ターゲットでライブ検証しました(両側とも `["audio", "wireless", "anc"]`)。適用ターゲット型が読み戻せなかった場合にも発動します — DSQL に配列型はないので、そのカラムはどちらにせよ jsonb です。jsonb 以外への意図的な remap は依然として優先され、本物のソース `jsonb`・`json`・すべてのスカラーはそのままです。
- **07006 が分類されたデッドレター種別になり、専用のバナーを持ちます。** 未分類では通常の poison row としてレンダリングされていました: バナーなし、対処なし、50 件未満では琥珀色のバッジすらなし。バナーは **error** トーンです(デザインシステムは `warning` を「実在するが非ブロッキング」に使います — これはそのテーブルに対する確実かつ進行中の全行損失です)。ソースの DDL 変更だと主張せず、配列という原因を挙げ、**行数では見えない**ことと Validation を実行することを明言し、今日有効な唯一の対処(そのテーブルの Full Load 再実行)を示します。
- **unique-violation のデッドレターがもう「ターゲットテーブルが存在しない」と主張しません。** `unique-conflict` が missing-table のヘッダーを共有していたため、23505 が「Target table missing — rows are being lost」としてレンダリングされていました — 両方とも誤りです(テーブルは存在し、行は*失われうる*だけ)。バナーは現在 3 分岐(確実な損失 / 起こりうる損失 / ソース変更)なので、各種別が真であるヘッダーを持ちます。既存の不具合で、本リリースでいずれ必要だった分岐によって併せて修正されました。

## v0.1.549

### 修正

- **CDC が PostgreSQL のパーティションテーブルへの変更をすべて静かに破棄していました。** 実際の Aurora PostgreSQL 17.7 → DSQL 実行で発見: CDC ワークロードは通常のテーブル 7 つで約 60 秒以内に収束したのに(`users` 108=108、`orders` 508=508、`order_items` 1514=1514 …)、パーティションテーブル `order_events` はソースで 7 行増え、ターゲットには **0 行**でした — コネクタは両方 `RUNNING`、DLQ も空だったので、唯一のシグナルは Validation だけでした。メカニズムは PostgreSQL 17.11 で生の pgoutput ストリームをデコードして再現しました: ツール自身の `create_publication` はすでに `publish_via_partition_root = true` を設定しますが、それは Full Load が publication をプロビジョニングする**ギャップなし経路でのみ**実行されます。**`Full Load のみ` → CDC** の開始、および **CDC-only** の開始では実効 `snapshot.mode` が `initial` で、それが `publication.autocreate.mode=filtered` を導出し — **Debezium** が publication を作成します。出荷されている 2.7.4 プラグインは属性なしの `CREATE PUBLICATION … FOR TABLE …;` を発行し、この属性を公開していないため、publication は PostgreSQL の既定値 `publish_via_partition_root = false` で作られます。その既定値では pgoutput はすべての変更を**リーフ**パーティション名で発行しますが、`table.include.list` は畳み込まれた**親**を指します(DSQL にパーティショニングはないため Full Load がリーフを 1 つのテーブルに畳みます) — そして Debezium の include フィルターはアンカーされた完全一致なので、各変更は除外されて破棄され、オフセットは前進し、誰も文句を言いません。現在はすべての PostgreSQL CDC 開始が、コネクタを作成しうる更新より**前に** publication をパーティションルート基準で発行するようにします: 不在なら属性付きで作成、存在するが false ならその場で `ALTER`(`DROP` なし — レプリケーションスロットとその位置は生き残り、すでに接続済みの walsender が新しい命名をそのまま受け取ります)、すでに true なら読み取り 1 回で書き込みなし(ギャップなし経路はそのまま)。**この修復は遡及しません**: 修復前にコミットされた変更はリーフ名でデコードされ続けるため、影響を受けたテーブルは Full Load を再実行して(冪等な `INSERT … ON CONFLICT`)取りこぼしを回復する必要があります。
- **…そして coverage チェックがその状態を行き止まりにしていました。** `pg_publication_tables` は `publish_via_partition_root` が false のとき、登録されたパーティション親をリーフに**展開する**ビューです。そのためプリフライトがキャプチャ対象の(畳まれた)親をリーフ名と比較して「missing」と判定し、次の Start をブロックしていました — Start 自身が修復する状態なのに。現在は公開されているリーフをパーティションルートへロールアップしてから(`pg_partition_root` を使うので多段のパーティションツリーもターゲットが実際に持つテーブルまで上がります)coverage を判定し、`create_publication` のメンバーシップ突き合わせが依存する生のリーダーはそのままにしています。本当に存在しないテーブルは引き続きブロックします。
- **この修復が Start を失敗させることはありません。** ソースの資格情報は永続化されない(Property 7)ため復元されたセッションには正当に存在しないことがあり、CDC ユーザーが publication の所有者でない場合もあります。どちらの場合も、結果と 1 つの手動ステートメント(`ALTER PUBLICATION "<name>" SET (publish_via_partition_root = true);`)を明示する警告を残し、パーティションのないすべてのテーブルで正常に動くマイグレーションを拒否しません — スロット削除についてティアダウンが使っているのと同じ契約です。MySQL ソースは完全に沈黙します: publication が存在せず、バイナリログは常に親テーブル名を記録するため、MySQL にはそもそもこの問題がありません。

### セキュリティ

- 監査対象のソース書き込み allowlist に `ALTER PUBLICATION` を追加します。`_assert_allowed` で末尾を厳密に `SET (publish_via_partition_root = true)` に制限します — `ALTER TABLE` が `REPLICA IDENTITY FULL` に対してすでに受けているのと同じ扱いです。`SET TABLE`、`DROP TABLE`、`OWNER TO`、`RENAME` に化けることはできません。

## v0.1.548

### 修正

- **MSK ブローカーのウォームアップリトライが使い捨てのプローブだけを守っていたため、作成直後のクラスターで Start CDC が依然として失敗していました。** `await_kafka_bootstrap` は admin クライアントを作って**即座に閉じ**、「ウォーム」なクラスターを `ensure_topics` に渡していました — ところがそこで**最初からブートストラップし直し**、リトライがありませんでした。kafka-python のすべてのクライアントは 1 つのブートストラップ経路(`kafka/net/manager.py`)を共有するため、部分的にしか準備できていないクラスターはプローブを受け入れて次のクライアントを拒否しえます。実際の PostgreSQL Start CDC で観測されました: 待機がすでに「成功」した**後**に `KafkaTimeoutError: Unable to bootstrap from boot-…:9098`。現在はリトライが各 Kafka ステップ自体を包むため(`with_bootstrap_retry`)、トピック作成・オフセット読み取り・オフセット書き込みがそれぞれ準備前のクラスターに耐えられ、プローブは削除しました。他に問題がないことも事後に検証済みです: ブローカーがウォームになった後は、アプリと同じサブネット・セキュリティグループ・タスクロールで同じコードが 0.17 秒でブートストラップしました。
- **シード失敗メッセージが、正常な設定を監査するよう利用者を誘導していました。** 汎用ハンドラーが**あらゆる**シード例外に対して「アプリは cdc-stack VPC 内で動作し、MSK ポート 9098 で許可され、data-plane kafka-cluster IAM を保持していなければならない」と断言していたため — ウォームアップの競合が、すべて正常だった VPC・セキュリティグループ・IAM ポリシーの 1 時間の監査を生みました。現在は真実かつ安価なことから述べます(コネクタは作成されておらず、インフラは変わっておらず、Start CDC は単に再試行できます)。実際によくある原因(クラスターはブローカーが SASL/IAM ハンドシェイクを受け付ける前に ACTIVE を報告する)を明示し、3 つの経路条件は**同じ形で失敗し続ける場合の次の容疑者**として残します。待機を使い切る経路は元から正しく処理しており、変更していません — 約 14 分待った後は、実際に経路が有力な原因です。
- **シード自身の進行状況が CloudWatch にまったく残っていませんでした。** 注入された UI アクティビティログにのみ記録していたため、Start 失敗後にアプリのロググループにはシードに関する行が 1 つもありませんでした — ライブ障害の診断には、セキュリティグループ・サブネット・DNS・IAM を手で照会する必要がありました。現在はすべてのシード行がモジュールロガーにも送られます。資格情報が混入しえません: これらのメッセージはブートストラップホスト、ステップ名、例外の型のみを含みます(Property 7)。

## v0.1.547

### 変更

- **「Deploy CDC infrastructure」ダイアログの通知を 7 個から 3 個に削減しました。** 報告されたケース(`Full Load のみ`実行後の PostgreSQL、NAT 作成、ルーティングされた VPC、強制された外部キー 6 件)で計測: **7 ボックス / 532 語 → 3 ボックス / 335 語**。行動を要する情報は一切失っていません。変更点: (1) Deploy を無効化する 4 つの条件を**最上部**に引き上げ、`Deploy is blocked` の 1 ボックスに統合しました — 従来はソース順にレンダリングされ、最後に発火する 2 つが info トーンのコストボックスの*下*に置かれていました。つまり無効化されたボタンの説明が、スクロールするダイアログの最後にありました。各項目は生のブロッカー文字列が持たない結果の一文(「would create a billable MSK Serverless cluster that Start CDC could never use」)をそのまま保持します。(2) 時間あたりの見積りと再スナップショットの開示を **Cost and how long it runs** の 1 ボックスに統合 — 同じ判断であり、後者が前者を黙って限定していました。(3) 利用者**自身の**作業 2 件(ターゲットの外部キー削除、ソースのインバウンドルール開放)を **Before the connectors can run** の 1 ボックスに統合 — どちらも省略すると同じ形で失敗します(コネクタが作成され、課金され、RUNNING に到達しない)。(4) Network、subnet overlap、VPC 不一致、MSK シードの案内を **What this deploy creates in your VPC** の 1 ボックスに統合 — いずれも利用者に行動を求めません。メカニズムの説明 2 段落は**このダイアログからのみ**削除しました。どちらも利用者が直前に通過した画面にそのまま存在するからです: 外部キーの根拠(順序のない子行、SQLSTATE 23503、静かな dead-letter)は CDC が実際に*拒否される*場所で引き続きレンダリングされ、レプリケーションスロットの説明は start-point カードと前提条件の行に残ります。テストがダイアログを 3 ボックス(ブロッカーを含めて 4 ボックス)に**上限**設定したので、次の追加は付け足しではなく統合が必要になります — レビューが警告していたが何も強制していなかった累積増加です。
- **PostgreSQL では CDC の開始点の選択肢を提供しなくなりました。もともと選択肢ではなかったからです。** 「Manual — re-snapshot from scratch (initial)」は選択ではなく罠でした: 状態空間全体を実行すると、結果が変わるのは 1 つの状態群だけです。ウォーターマークがない場合、および `Full Load のみ`のウォーターマークの場合、**どちらのモードも** `snapshot.mode=initial` になります。`DONE` に到達しなかった `Full load + CDC` のジョブはスロットが抑制されるため、そこでも両方 `initial` です。スロットを記録した完了済みロードだけが異なり — そこでは Manual がギャップのない再開を捨てて、すべての行を**ストリーミング**パイプラインで再コピーし(本リポジトリの計測ではバルクローダーの約 103K rows/s に対して約 19〜26K rows/s)、スナップショットはまだ存在する行しか報告しないためロード後に削除された行を消すこともできません。`Full load + CDC` として再実行するほうがあらゆる軸で優れており、開示文がそう述べています。MySQL のラジオは変更していません: そこでは Manual が実際の GTID / binlog 座標を提供し、GTID のみのウォーターマークに対する文書化された対処です。再スナップショットの**機能**は変わりません — publication 不在時の脱出ボタンが引き続き記録します。

### 修正

- **削除したラジオが覆い隠していた誤ったブロック。** Start CDC の準備判定が `is_pg and mode == "manual"` を読んでいたため、PostgreSQL の CDC-only 開始 — あるいはアプリ再起動でジョブレコードを失った PostgreSQL セッション — が Automatic では「Set the CDC start point above first.」とともに無効化され、Manual でのみ有効化されていました。両モードが同一のコネクタ設定を生成するにもかかわらずです。対処は発見不可能なラジオのクリックであり、1 画面上の start-point カードは同じ状態をすでに「Ready」と表示していました。現在は実効スナップショットモードで判定するため、PostgreSQL は構造的に準備完了です。
- **start-point カードが、コネクタは再スナップショットに設定されている状態でギャップなしと主張しえました。** 開示は `not wm_usable and mode == "auto"`、確認行は `mode == "manual"` でゲートされていたため、スロットが**あり**かつ脱出ボタンが再スナップショットに切り替えた唯一の状態 — セッション復元が読み戻す状態 — でギャップなしの行が表示されていました。現在はどちらもコネクタ設定が導出されるのと同じ原因でキーイングするため、両者が食い違うことはありません。

## v0.1.546

### 修正

- **ドロップ行のギャップを一度受け入れると、以降のすべての Full Load が自分のギャップを黙って受け入れていました。** "Accept quarantined rows & continue" が立てるフラグを**実行時**に読んでいたため、3 行のギャップを受け入れてから **Re-run Full Load** を押した利用者は — 見たこともなく同意したこともないギャップについて — 「Full Load complete — with an accepted gap … you accepted that gap, so the next step is unblocked」という緑の結果を受け取っていました。フラグはギャップの**サイズ**でのみスコープされており(受け入れた数以下のギャップだけ自動受け入れ)、それでは不十分です: **別の** 3 行でも**別のテーブル**の 3 行でも件数は同じであり、同意の対象は数ではなく特定の行でした。再実行する最も一般的な理由に対しても逆向きです — 問題のソース値を直した後、利用者はギャップが消えたかどうかを**見る**必要があるのに、引き継がれた受け入れがまさにそれを隠します。現在、新しい実行は受け入れをクリアした状態で始まります。以前の外部キー適用結果を破棄するのと同じ「新しいロードは前回の結果を無効にする」ブロックで処理するため、利用者は目の前の実行について再度尋ねられます。**リトライ**は維持します: ギャップが既に受け入れられた同じ実行の未完了作業を仕上げるものなので、そこで再度尋ねるのは無意味なクリックです。

## v0.1.545

### 修正

- **needle のない connector 障害は、課金される待ち時間をすべて費やした後に状態だけを報告していました。** `_connector_failure_message` は worker ログの tail を取得して既知シグネチャ表と照合し、**何も一致しなければ tail を破棄して** `<connector> entered FAILED state.` だけを返していました — connector 作成の待ち(connector ごとに `connector_timeout_seconds` = 45 分)を耐え抜いた利用者が、何かを知るために MSK Connect のロググループを自分で開く必要がありました。現在は最後のログ行をそのまま繰り返します。これはどの needle よりも一般的です: 誤った原因を断定できず、まだ needle のないすべての障害モードを覆います。TIMEOUT の経路でも維持されます — 唯一のタスクが起動中に死んだ connector は予算が尽きるまで `CREATING` に留まり状態自体が何も語らないため、まさにその経路で最も重要です。抜粋は長さが制限され(Java のスタックトレースは無限です)、通知とダウンロード可能なアクティビティログに届く前に資格情報のマスキングを通ります(Property 7)。connector のパスワードは Kafka Connect がマスクする別個の `database.password` 設定なので、既知の漏洩ではなく多層防御です。
- **ツールが代わりに追加できない唯一のファイアウォールルールについて、誰も触れていませんでした。** cdc-stack は**自身の** connector セキュリティグループにしかルールを追加できません — ソース向きのルールは EGRESS であり、テンプレート自身のコメントも「ルートテーブル + ソース SG のインバウンドルールが実際の到達可能性を決める」と認めています。利用者のデータベース側の逆方向 INBOUND ルールは利用者の担当であり、それが無いと両方の connector が作成され、課金され、そして単に RUNNING に到達しません — セキュリティグループについて学ぶ最も高価な方法です。現在 Deploy ダイアログは、ソース**自身の**セキュリティグループ id とポートを埋めてそのルールを明示します。ダイアログが既に行っている `DescribeDBInstances` のレスポンスから取るので、追加の API 呼び出しも追加の IAM もありません(そのレスポンスを取得して VPC id 以外を捨てていました)。`info` のトーンで Deploy を**ブロックしません**: そのルールは VPC 全体のルールで既に満たされていることが多く、ツールは顧客リソースを読まずには証明できず、誤ったブロックの方が悪い欠陥です。
- **「consistent」バッジが同じ行の「12m behind」の隣に並びえました。** `replication_lag_ms` は自らを「MAX(pk) の先端フォールバックより**優先される**正確な Stream lag シグナル」と文書化し、`consistency` の docstring も既に「ストリームの high-water (PK) / 時間ベースの lag シグナルを組み合わせる」と主張していましたが、`stream_caught_up` は `pk_gap` だけを読んでいました。そのため測定された 12 分の遅延が緑で表示され、単一の整数 PK を持たないテーブルには先端シグナルがまったくありませんでした。現在は時間ベースの lag を先に読み、PK ギャップはフォールバックとしてのみ使います。閾値は 30 秒です(ライブストリームは常にわずかに遅れており、connector チップが既に使う `lag_warn_seconds` と揃えて、テーブル単位の判定とパイプラインチップが矛盾しないようにしました)。等しい行数ももはやこれを上書きしません: UPDATE のみのワークロードは件数を変えず、insert/delete のペアは 0 に相殺されるため、ターゲットはサイズが同じで内容が古い状態になりえます — カットオーバーの判断が決して緑と読んではならない、まさにその状態です。lag が `None` の場合は依然としてアイドル/追いついた状態であり、決して「遅れている」ではありません。
- **モニタリングの凡例がライブメトリクスを go/no-go に変えていました。** 「Stream lag」が `「caught up」= ターゲットは最新(カットオーバーして安全)` と説明しており — ツールがそうした唯一の箇所です — これは到達可能な 1 つの状態で誤りです: 初期スナップショットがまだ**到達していない**テーブルには lag のデータポイントが無いため「caught up」と読めますが、その変更は 1 つも届いていません。Consistency の凡例にも対になる欠落がありました — 緑でなければ調査せよとだけ説明し、緑がスナップショットの到達を証明しないことは書かれていませんでした。現在は両方がその点を述べ、実際にカットオーバーをゲートする権威(Validation の厳密な比較)を指します。レンダリング全体を駆動せずに安全性の主張をテストで固定できるよう、モジュール定数として保持します。
- **Validation がターゲットの余剰行の原因を 1 つに断定し、再スナップショットする開始ではそれが誤った原因でした。** 通知のヘッダーは「適用されなかった delete」と述べ、本文は `REPLICA IDENTITY` と DLQ へ誘導していました。その原因は実在しますが、同じ兆候にはここでより起こりやすい無害な原因があります: 再開すべきレプリケーションスロットを持たない CDC 開始は再スナップショットし、新しいスナップショットはまだ存在する行のみを報告するため — Full Load と CDC 開始の間にソースで削除された行は delete としてストリーミングされたことがありません。v0.1.544 が開始時点でこれを開示し、Step 4 で現れるのですが、この通知だけを読んだ利用者は存在しない `REPLICA IDENTITY` のバグを探し回ることになります。現在は両方の原因を挙げ、どちらかを見分ける手段としてアクティビティログを案内します。対処法は変わらず、両方の原因に有効です。

### 変更しなかったもの(調査のうえ意図的にそのままにした)

- **Kafka のトピック retention は MSK Serverless の既定値のままです。** レビューで、設定されていない `retention.ms`/`retention.bytes` が大規模な再スナップショットで行を静かに失いうると指摘されました。MSK のドキュメントで検証し、主張どおりとしては却下しました: `retention.bytes` はパーティションごとに**最も古い**バイトを切り詰めるため、容量だけでは何も失われず、文書化されたパーティションごとの上限(ingress 5 MBps 対 egress 10 MBps)から sink が構造的に追い越されることはありません — 損失には sink が 7 日またはパーティションあたり 250 GiB 以上遅れる必要があり、その結果は Validation の厳密な比較とカットオーバーのゲートが既にリリースを阻止します。`retention.ms=-1` の固定は設計したうえで破棄しました。その修正自身の失敗モードの方が悪いからです: MSK Serverless はその値を `--alter` の例でしか文書化しておらず `CreateTopics` 時点での受理は推論であり、拒否されればトピック作成のカスタムリソースが失敗して**すべての利用者の Start CDC をハードブロック**します(v0.1.438 の `lc_numeric` リグレッションと同じ形)。さらに `PLUGIN_VERSION` の更新が必要で、既存の cdc-stack はすべて Delete + Deploy が必要になり、ライブの MSK 実行でゲートする必要があります。推論のまま出荷する代わりに、分析が繰り返されないようここに記録します。

## v0.1.544

### 修正

- **`Full Load のみ`を実行した後に CDC へ進む PostgreSQL の利用者に、ツールがソース全体を再読み込みしようとしていることが一切伝わっていませんでした。** `Full Load のみ`はレプリケーションスロットを記録せず、PostgreSQL の論理スロットは過去の位置に作成できません — そのため後から CDC を開始すると `snapshot.mode=initial` + `publication.autocreate.mode=filtered` で動作します: connector が自前の publication とスロットを作成し、選択したすべてのテーブルを再スナップショットしてからストリーミングを開始します。無損失で正当な経路ですが、ソースをもう一度読み込み、すべての行が再び MSK を通って DSQL に入り、ロード後にソースで削除された行はターゲットに残ります。ツールには既に良い説明があったのですが、たった 1 つの再評価がその説明すべてを同時に無効化していました。`cdc_start_resnapshots` は(選択ではなく)導出される値なので、有効なボタンの横に赤い FAIL が並ばないよう publication の不在を `INFO, required=False` に再評価したところ — その同じ再評価が remediation 文字列を空にし、`resnapshot_resolvable_failures` を `[]` にし(「どちらの道もソーステーブルを再読み込みします」の分岐がまったくレンダリングされない)、Start ダイアログの「ソーステーブルを再度読み込むコスト」の分岐も通らなくなりました。残ったのは緑のバッジの下に折りたたまれた INFO 1 行、しかも利用者がそれを選んだかのような文面だけでした。現在は: その前提条件の行は **WARN** になり(依然 `required=False` なので `can_proceed` は true、何もブロックしません — WARN であることでセクションが自動展開され、実際に読まれます)、コストと対処の両方を含みます。同じ開示が **Deploy CDC infrastructure ダイアログの時間あたりコスト見積りの直下**、つまりキャンセルがまだ安価な最後の地点に表示されます。そして Start ダイアログの「Ready to start CDC」通知は、先に走るスナップショット段階に触れずに connector が「数分で」ストリーミングを開始するとは言わなくなりました。これらすべてが `pg_snapshot_mode` 自体に固定された 1 つの述語から導出されるため、開示が説明対象の connector 設定とずれることはありません。
- **再スナップショットするその経路で、4 か所が「ギャップなし」と断言していました。** start-point カードのホバーヘルプは無条件に「Automatic は Full Load スナップショットが終わった場所から正確に再開します(ギャップなし、重複なし)」と述べていました — カード上で Automatic に付いた唯一の説明文なので、利用者がモデルを形成するまさにその瞬間に誤ったモデルを教えていました。テーブルセットのグリフはそのセットが「引き継ぎをギャップなしにするもの」と述べ、エンジン判定なしに `full_load_ran` だけでゲートされていました。恒久的なアクティビティログの記録は、ウォーターマークがあれば常に「(gapless from the Full Load watermark)」を付け、`slot_name` を参照しませんでした — 沈黙より悪いことです。Step 4 でソースにもう存在しない行が見えるはずで、それを説明できる唯一の永続的な記録がその行だからです(現在は削除行の残留を記録します)。さらに、この経路の PostgreSQL 利用者が*必ず*最初に出会う no-report の Deploy ブロックは、MySQL の仕組みである「ソースのバイナリログ」を確認せよと告げていました — 次の分岐がすでにエンジン別に分かれている同じ関数の中で。
- **start-point カードがその下のボタンと矛盾していました。** スロットのない PostgreSQL Automatic では、カードは有効な青い「Start CDC」の真上に琥珀色の「Action needed」バッジを表示し(ボタン自身の準備判定は WAL LSN で通ります)、**あらかじめ選択された**既定値を "Automatic — needs a Full Load slot (unavailable)" と表示し、再スナップショットを *Manual* の動作として提示していました — そのため既定値をそのままにすることが「私はそれを選んでいない」と読めましたが、それこそが Automatic の動作です。カードのコードコメントには既に「スロットなしで Automatic を選ぶのは行き止まりではない」と書かれていました。現在その開始点は**解決済み**として扱われ、ラベルは Automatic が何をするかを明示し、通知は原因別の対処とともにコストを伝えます。connector 設定プレビュー — その中の params ファイルは `PgSnapshotMode: initial` / `PgPublicationAutocreateMode: filtered`、つまりツール自身の機械可読な言葉で再スナップショットを出力します — も、この経路で early-return により消えることはなくなりました。MySQL では常に表示されていたので、PostgreSQL の経路が別のアプリのように見えていた箇所も 1 つ閉じられました。
- **1 つのメッセージが 3 つの異なる原因をすべて「スロットなし」に帰し、そのうち 2 つは対処まで誤っていました。** `_cdc_watermark` は `DONE` に達しなかったロードの `slot_name` を意図的に取り除くため、取り除かれたウォーターマークでは「そもそも作成していない」と「まだ採用していない」を区別できません — その結果、単に失敗しただけのロードの利用者は「スロットが記録されていない」と告げられ、ロード全体をやり直すよう案内されました。失敗したテーブルを再試行すれば十分なのに(ジョブが `DONE` になればスロットは自動的に回復します)。利用可能なスロットがあるのに Manual を選んだ利用者も、スロットがないと告げられていました。現在、原因は**生の job** から読み取られ、ケースごとに固有の対処を持ちます: `no_slot` → 「Full load + CDC」でやり直す、`unfinished_load` → 失敗したテーブルを再試行する、`manual` → Automatic に戻す、`no_watermark` → ここでは何も読み込んでいないので「再度」読むという主張自体をしない。どの文面も Full Load との所要時間の等価性を述べません — 再スナップショットはバルクローダーではなくストリーミングパイプラインを通り、本リポジトリ自身の計測がその 2 つを 1 桁の差に置いています。
- **ターゲットの外部キー前提条件が、MSK の支出が承認された*後*にしか確認されていませんでした。** `Full Load のみ`の実行は設計上、外部キーを適用して検証します。それこそが、後から CDC に切り替えたセッションが強制された FK をターゲットに持ったまま到達する経路です — ところがそのゲートは Start CDC ダイアログとワーカーのバックストップにしかありませんでした。そのため利用者は MSK Serverless クラスターの費用を支払った後に "Remove the target's foreign keys before streaming" で拒否され、クラスターはアイドル状態で課金され続けました。現在は同じプローブが Deploy ダイアログでも**順序に関する警告**として実行されます(Deploy は有効のまま — 行き止まりではないからです: このマイグレーションが作成した FK には Start ダイアログにワンクリックの削除があり、カットオーバーが再作成します)。
- **AI アシスタントの CDC 診断が、すべてのセッションで、毎回の呼び出しで死んでいました。** `get_cdc_pipeline_diagnostics` がペイロードを `_dm.cdc_start_mode()` ではなく `_dm.cdc_start_mode` で構築していたため、`json.dumps` が `Object of type method is not JSON serializable` を投げ、このツールの catch-all がそれを `{"status": "error", "message": "tool lookup failed"}` に変えていました。テストダブルがすべて属性バッグで、存在しない名前が `None` に解決されるため誰も気づきませんでした。回帰テストは**実際の** `DataMigrationState` で駆動し、ツールが `ok` を返すことを確認するので、今後シリアライズできないフィールドが追加された場合はツールが静かに死ぬ代わりにビルドが失敗します。

### ドキュメント

- マニュアル §4.3 の引き継ぎ解説(「Debezium はスナップショット後の最初の変更からストリーミングを開始します — 「今」からでもなく、データを再読み込みするのでもありません」)は `Full load + CDC` の実行にのみ当てはまります。現在はその範囲を明示し、`Full Load のみ` → CDC の挙動を指し示します。§10.1 のエンジンを区別しない「CDC only … 新規の Full Load なし」の行に PostgreSQL の注意を追加しました。`README.ko.md` と `README.ja.md` には `README.md` が持つエンジン別の段落が欠けていたため、韓国語・日本語の「概要」はウォーターマークが両経路をギャップなく繋ぐとだけ主張していました。3 言語すべてを更新しました。

## v0.1.543

### 修正

- **CDC の VpcId 自動入力はマネージドデプロイではそもそも動作できず、その理由も示していませんでした。** この機能は **ソース** データベース自身の `DBSubnetGroup` から VPC を導出しますが、アプリスタックのタスクロールには `rds:Describe*` が **一切** ありませんでした(IAM simulate: `rds:DescribeDBInstances` → `implicitDeny`、両デプロイテンプレートに記載なし)。読み取りは AccessDenied で失敗し例外は破棄され、フィールドは空のままで、「ツールが試みてすらいない」状態と区別できませんでした。RDS 権限を持つラップトップの資格情報では **動作する** ため、権限の欠落が機能の後退のように見えていました。現在は両テンプレートが `rds:DescribeDBInstances` と `rds:DescribeDBClusters` を付与します — 後者が重要なのは、Aurora ソースが **クラスター** エンドポイントで与えられ、writer メンバーをクラスターから解決するためです — 読み取り専用で、ソースはこのスタックが所有するリソースではなく運用者が入力する任意のエンドポイントなので `Resource: "*"` です。**これはテンプレート変更です: image-only のスタック更新では自動入力は壊れたままです**(v0.1.503 の PG-CDC 権限と同じ罠) — アプリスタックには full-template 更新が必要です。
- **そして失敗はもう静かではありません。** 導出が何も生まなかった **理由** を記録し、VpcId フィールドに琥珀色で表示します: AccessDenied なら欠けている 2 つのアクションを名指しし、アプリスタックを更新する(または VPC を自分で入力する)よう案内します。RDS ではないソース(EC2 上の自己管理 PostgreSQL、またはクロスアカウントのエンドポイント)なら、権限のせいにせず導出元の `DBSubnetGroup` が無いと述べます。自動入力は常に進行を妨げず、フィールドはいつでも編集できます。

## v0.1.542

### 修正

- **Data Migration ステップ全体がエラー境界に落ちていました(「Data Migration could not be displayed」、TypeError)。** `_render_cdc_live_monitoring` は 2 つのフック(CDC が Aurora DSQL の値上限超過で落とした行のアプリ内リカバリ)を **呼び出し側** とそれが描画する dead-letter パネルには受け取っていたのに、**その間にある自身のシグネチャ** には受け取っていなかったため、描画のたびに `TypeError: _render_cdc_live_monitoring() got an unexpected keyword argument 'lob_candidates_for'` が発生していました。現在はシグネチャが両方を受け取り、必要なパネルへ渡します。
- **4,401 のテストがこれを通していたため、この種類を静的に検査します。** キーワード引数の不一致は呼び出しが **実行されたときだけ** 発生します — `test_no_undefined_globals` が作られた NameError の種類と同じで、この描画経路を実際の配線で実行するテストがありませんでした。新しい検査はパッケージの全モジュールを解析し、パッケージ内 import を解決して、自分たちの関数に渡されるキーワードのうち関数が受け取らないものを報告します。意図的に保守的で(`**kwargs` を持つ関数、`**spread` 呼び出し、モジュール内で再束縛された名前はスキップ)、失敗は常に実際の TypeError です。報告されたバグで検証: 修正を戻すと `line 447: _render_cdc_live_monitoring(...) does not accept keyword 'lob_candidates_for'` を正確に指摘します。最初の版は **モジュール内だけ** を見ていたため、まさにそのバグを見逃しました(呼び出し側と定義が別モジュール) — そのため import 解決を含めています。

### 変更

- **Full Load の「finished with issues」要約が、すぐ上のパネルを繰り返さなくなりました。** 影響を受けたテーブルが **1 つ** で他に問題がない場合、同じ件数と同じテーブル名を再び述べ、「上に一覧されています」と付け足し、同じ 3 つの対処がパネルに **ボタン** として並んでいるのに(AI Assist / Exclude column & reload / Reload)散文で言い直していました — すぐ下に「Accept quarantined rows & continue」まであるのに、1 つの事実に対して箱が 2 つでした。現在、判定はパネルが言えないことだけを含む 1 行です(ギャップを閉じるか受け入れるまで Validation が不足を報告し、カットオーバーはブロックされたままです)。集計は集計すべきものができた時点で戻ります: 2 つ目の影響テーブル、失敗、または実際の行数不一致。また「N without a source count to compare」(Rows 列の「—」、つまり事前見積もりが無い)が恒久的な損失と同じ文に溶接されていて欠陥がさらにあるように読めていましたが、現在は判定の **後に** 独立した `info` 行として出ます。

## v0.1.541

### 修正

- **ツール自身が推奨したリモデルであり、ローダーも既に対応していたのに、Schema Apply が `datatype text[] not supported` で失敗していました。** Evaluation は DSQL 非対応の PostgreSQL 型を UNSUPPORTED とし対象も示していました(配列 → `jsonb`、`numrange` → `text`、`money` → `numeric`、`inet`/`xml`/`bit`/幾何/`tsvector` → `text`)が、Schema Conversion は「v1 は自動置換しない」という理由でソース型をそのまま出力していました — そのため `CREATE TABLE` は必ず拒否され、そうした列 1 つがテーブル全体とそのインデックスまで失敗させていました。現在はコンバーターが自ら推奨する置換を実際に適用し、UNSUPPORTED の行き止まりではなく MANUAL の型変更として報告します。安全な根拠は、`_pg_read_expression` が存在して以来データ経路がすでにこれらの対象へ読み込んでいたことです: 配列は `to_jsonb`、`money` は `numeric` キャスト、その他はテキストキャスト。実際の Aurora DSQL クラスターで一通り検証 — 変換後の `products` DDL が適用され、ツール自身の SELECT 式で読んだ行が `tags` は jsonb 配列、`price_band` は `'[300,400)'` として挿入されます。
- **そうした列のインデックスは黙って失われていましたが、置換先がインデックス可能なら一緒に残ります。** インデックスのフィルターが「列の型が非対応」を基準にしていたため、`inet` や幾何型の列のインデックスが警告なしに消えていました — ツールが text で保存せよと推奨したその列で。現在は **置換後** の型を基準にします: `text`/`numeric` はインデックス可能なのでインデックスが出力され、`json`/`jsonb`/`bytea` は DSQL のデータ型ページで「Index support: No」なので配列のインデックスは引き続きスキップされます(スキップされたインデックスの案内には名前が残ります)。MySQL の空間型は従来の bytea 扱いを維持します — 置換は PostgreSQL 専用です。
- **identity 列を持つテーブルでは、適用済み DDL のパーサー 3 つがすべて空を返していました。** sqlglot は identity の `CACHE` オプションを解析できず(だからこの句は生テキストとして注入されます)`sqlglot.parse_one` が例外を投げ、`parse_target_column_types`・`parse_target_primary_key`・`parse_target_generated_columns` がそれぞれ空にフォールバックしていました。PostgreSQL の identity キーが identity ターゲットを既定とした瞬間(v0.1.534)にこれが **通常の** ケースになり、結果はコード自身のコメントが警告していたとおりです: Full Load の値変換が **ソース** 型にフォールバックし、リモデルされた列の値がソース型で送られて Aurora DSQL が不透明なドライバーエラーで拒否しました。利用者が DDL エディタで行った型の差し替えも同じ理由で無視されていました。現在は 3 つすべてが解析前に identity 句を除去します。

## v0.1.540

### 修正

- **Schema Conversion の画面を開いた時点で「Nothing was generated」が出て Generate が既に無効、「Reset all」を求められていました — v0.1.539 が取り除こうとしたまさにその行き止まりが、反対側から再現したものです。** あのリリースは **コミット** 経路が変換結果のない選択を記録しないようにしましたが、`session_persistence` は `generated_node_ids` を **復元** もします。そのため以前保存された範囲が新しく開いた画面で復活し、再イントロスペクションされたインベントリではノード id が一致せず何も解決しません。結果として画面は DDL が 1 つもない状態で「生成済み」モードに閉じ込められていました。現在は変換結果のないコミット済み範囲を「未生成」へ自己修復するため「Generate DDL for selected」が再び有効になり、バナーは実際に起きたこと(「このセッションに保存されたオブジェクトはソースと一致しなくなりました」)と何をすればよいかを述べます — もう「Reset all」へ誘導しません。

## v0.1.539

### 修正

- **何も変換しなかった Generate がボタンを「Reset all」の後ろにロックし、チェックミス 1 つでセッション全体をリセットする必要がありました。** オブジェクトブラウザーでスキーマ行だけをチェックするとテーブル/ビューのプレビューは出ませんが、チェックした範囲がそのまま「生成済みの範囲」としてコミットされていました — その結果、画面が生成済みモードに切り替わり「Generate DDL for selected」が無効化され、「新しい選択で生成するには Reset all を」と案内されます。DDL が 1 つも出ていない試行に対してです。現在は変換結果がない Generate を **失敗** として扱い範囲を変更しないので、オブジェクトをチェックして Generate をもう一度押せば済みます。
- **それを伝えるメッセージが普通のグレー文字で、まったく目に入りませんでした。** 「No tables or views were selected」が `inline_hint(tone="neutral")` だったため、何もしなかった Generate が「目に見えることを何もしなかった」ように見えていました。進行を妨げる要対応事項なので、プロジェクトのデザインシステムでは `error` に当たり、現在は赤い通知として表示され、最も多い原因(スキーマ行のチェックはその中のオブジェクトを選択しない)まで説明します。
- **「Start over」が RESET を入力してももう 1 打鍵しないと有効になりませんでした。** 確認ゲートが生の DOM `input`/`keyup` イベントで動きフィールドの値を読んでいましたが、Quasar がまだ同期していないため R-E-S-E-T を打ち終えてもサーバーは「RESE」を保持しており、ボタンは無効のままでした。スペースを押すとイベントがもう 1 回発生し、その時点で「RESET」が届いて `.strip()` で一致 — ボタンがランダムに解除されるように見えた理由です。現在はゲートが値をペイロードに持つモデル同期ハンドラーで動き、クリック時に再検証します(RESET で有効化した後に別の値へ編集した場合はリセットしません)。
- **「Start over」後にシークレット ARN と DSQL エンドポイントが再表示され、「リセットされていない」ように見えていました。** リセットはセッション自身のシークレット id とターゲット設定を実際に消します。再び見えている値はアプリスタックの `SourceSecretArn` / `DsqlClusterArn` が attestation 環境変数経由で **最後のフォールバック** として入ったもので、実のところこのデプロイで使える唯一の値です。現在は各フィールドが出所を示し、別の値にすると失敗する理由を説明します(別のシークレットはタスクロールが読めず、Aurora DSQL の IAM トークンは 1 クラスター向けに発行されます)。運用者が別の値を自分で入力した場合は何も表示しません — そのときは既存の「別クラスター」警告が正しいメッセージです。

## v0.1.538

### 修正

- **複合キー戦略を選ぶと琥珀色の通知が 2 つ出るため、利用者自身が選んだ選択がテーブルの問題のように読めていました。** 隣の「Server-generated (IDENTITY)」タイルの同じ性質の通知はすでに `info` だったため、選択 UI 内部でも一貫していませんでした。プロジェクトの重大度ルール(想定内・任意のものは `info`、琥珀色は実際の問題)に従い、2 つを分けました。「複合キーでアプリケーションが変わる点」は `info` です — 運用者がいま選んだことの帰結だからです(クエリ・結合・upsert が完全な複合キーを使う、元のキーの一意性はツールが作る UNIQUE インデックスで保たれる、CDC はすべてのキー列をキャプチャに残す)。先頭列の不変性は性質が異なるため **琥珀色を維持** します: ツールが検証できない **前提条件** であり、破ると行が静かに、かつ取り消せない形で失われます — 現在は問題の報告ではなく確認の依頼として読めます(「Confirm that 'user_id' is never UPDATEd on the source … The tool cannot verify this, and getting it wrong loses rows」)。

## v0.1.537

### 修正

- **PostgreSQL の enum 列はそもそも移行できず、指摘文はその理由さえ言えていませんでした。** `format_type` はユーザー定義型の名前しか返さず、`pg_type.typtype` は一度も読まれていなかったため、`ecommerce.order_status` は composite や domain と区別できませんでした。そのためメッセージは 3 種類すべてを並べ("a PostgreSQL enum -> text; a composite type -> separate columns or jsonb")実際の理由を述べず、列を作り直すために必要な唯一の情報である許容値も示せませんでした。一方 Schema Conversion は enum 型をそのまま出力し、Aurora DSQL には `CREATE TYPE` がないため(ライブ検証: `CREATE TYPE ... AS ENUM` → `CREATE TYPE not supported`)`CREATE TABLE` 全体が適用時に拒否されていました。現在は型の **種類** と enum の **ラベル** をイントロスペクションし(既存の結合に 2 列追加)、enum 列は MySQL の `ENUM` が従来受けてきたものと同じ変換を受けます: 同じ値集合に対する `CHECK` を伴う `text`、そして捨てられていた `DEFAULT` も素のテキストリテラルとして引き継がれます。実際の Aurora DSQL クラスターで一通り検証: 変換後の DDL が適用され、`DEFAULT` が入り、有効なラベルは挿入でき、無効な値は `CHECK` が拒否します。移行を妨げるものが無くなったため UNSUPPORTED の格付けも解除されます。
- **「enum」は型名ではなく種類であり、文面がそれに従います。** PostgreSQL に `enum` という型は存在しません — `CREATE TABLE t (c enum)` は `type "enum" does not exist` で失敗し、`pg_type` にもその行はありません — したがって「user-defined ENUMERATED type(`CREATE TYPE ... AS ENUM`)」と述べることはできても、`enum` を型として提示してはいけません。現在は種類ごとに実際の理由を述べます: enum・composite・range は `CREATE TYPE` が無いためターゲットに存在できません。また risk 行の「Aurora DSQL has no CREATE TYPE, so a user-defined type cannot be created there」という文は実際にユーザー定義型が関わるときだけ付くので、組み込みの非対応型(`inet`、`money` など)には影響しません。
- **DOMAIN 列が UNSUPPORTED と報告されていましたが、これは誤りです — Aurora DSQL は `CREATE DOMAIN` に対応しています。** ライブ検証: domain が作成され、列の型として使え、範囲外の値はその `CHECK` が拒否します。現在はその事実を述べ、実際のギャップを示します(コンバーターがまだ domain の DDL を出力しないため、ターゲットに先に domain を作るか、列を domain の基底型に変えて `CHECK` を列側に付け直す必要があります)。
- **両エンジンの enum 変換ノートが「非対応」ではなく「何が起きたか」から始まり、同じ内容を述べます。** 2 つの経路が同じことをするようになったからです: 値のドメインは `CHECK` で保持され、実際に変わる 2 点を明示します — 並び順と比較が TEXT になること(enum は **宣言順** で並び、アルファベット順ではないため、この列の `ORDER BY` や範囲条件が変わります)、そして値の追加が `ALTER TYPE ... ADD VALUE` ではなく `ALTER TABLE ... DROP/ADD CONSTRAINT` になることです。

## v0.1.536

### 修正

- **PostgreSQL の `STORED` 生成列が「Aurora DSQL には対応物がない」という理由で破棄されていました。DSQL にはあります。** 実クラスターで検証: `GENERATED ALWAYS AS (expr) STORED` は受理され、`INSERT` で値が計算され(3 × 2.50 → 7.50)`UPDATE` で再計算され(→ 10.00)、`pg_attribute.attgenerated` は `'s'`、値を明示した `INSERT` は拒否されます — PostgreSQL と同じです。`VIRTUAL` は syntax error です(PostgreSQL 17 にも存在しません)。それでもツールは句を捨てて通常の列を作り、Evaluation・Schema Conversion(2 箇所)・AI grounding(2 箇所)・3 言語のマニュアルで「アプリケーションで値を計算してください」と案内していました — 不要な作業であり、**apply 後は取り消せません**(DSQL は列から式を `DROP` できますが `ADD` はできません)。現在は式を再出力するため、ターゲットが値を計算し続けます: ドリフトも再実装も不要です。`VIRTUAL`、式が取得できなかった列(MySQL ソースはすべて — イントロスペクションが `GENERATION_EXPRESSION` を読まない)、主キーに含まれる生成列は、それぞれの理由を明示したうえで従来どおり通常の列になります。
- **句は RAW テキストとして注入します — sqlglot が実際の `pg_get_expr` 出力を壊すためです。** 再パース・再レンダリングされる DDL ビルダー経由で出力すると、正しく見えたまま PostgreSQL が実際に保存した内容を静かに壊します。計測: `(tags #>> '{a,b}'::text[])` → `CAST(tags #>> '{a,b}' AS TEXT[])`、`((tags -> 'a') ->> 'b'::text)` → `operator does not exist: text ->> unknown`、`date_part('year'::text, d)` → `EXTRACT(CAST('year' AS TEXT) FROM d)`、`((name IS NOT NULL))::integer` → `ParseError` で **テーブル全体** が中断し他のすべての列も巻き込まれます。現在は 4 つの形すべてがバイト単位で保持されます(identity の `CACHE` 句と同じ手法)。
- **Full Load がターゲットの計算列を除外します — 保持を安全にする核心です。** DSQL は生成列に値を与える書き込みを拒否し(SQLSTATE `428C9`)これは恒久エラーなので、句を保持したままだと全バッチが失敗し全行が隔離されます — 再現結果は 64 行が 127 文になり、0 行ロード・64 行恒久破棄でした。その列は 1 つの `TableDef` フィルターで keyset `SELECT`、`INSERT` 列リスト、`ON CONFLICT DO UPDATE SET` リストからまとめて外れます。どの列かは主キーと同様に **2 つのシグナル** で決めます: 今回の実行がターゲットを再作成する場合は適用済み DDL、既存ターゲットへ append する場合は **ライブカタログ** — 旧ビルド(句を削っていた)・顧客自身の DDL・編集後に戻したスクリプトで作られたターゲットは、今回の変換が GENERATED と言っても実際には通常の列であり得ます。そこで DDL を信じると全行に NULL が静かに書かれます。カタログが読めない場合は UNKNOWN とし、推測せずロードを拒否します。生成列がまったくないテーブルは追加の往復なしで従来の経路を通ります。
- **CDC は保持された生成列をストリームから除外します**(`column.exclude.list`)。同じ理由でシンクの書き込みが拒否され dead-letter になるためです。PostgreSQL 17 以前は生成列をそもそも publish しないためそこでは保険であり、publication が publish を選べる PostgreSQL 18 で実効的になります。
- **`pg_attribute.attgenerated` を読んだうえで boolean に畳んで捨てていたため、サポートされる種類が未サポートのように見えていました。** `ColumnDef.generated_kind`('STORED'/'VIRTUAL')がこれを保持します — `identity_generation` と同じ修正 — またソース DDL パネルは `STORED` をハードコードせず実際の種類を描画するので、PG18 の `VIRTUAL` 列が DSQL が受け付ける種類として誤表示されることはありません。
- **MySQL の生成列の指摘が、自ら投げた問いに答えるようになりました。** 「**ターゲットが対応していれば** PostgreSQL の GENERATED 列として作り直す」は次のようになります: DSQL は `STORED` に対応していますが、MySQL の式は運べません(イントロスペクションが `information_schema.COLUMNS.GENERATION_EXPRESSION` を読まないため) — したがって適用前に DDL エディタで自分で入れ直す(PostgreSQL 構文に翻訳)か、アプリケーションで計算し、後から式は追加できないので apply の前に決めてください。

## v0.1.535

### 修正

- **Aurora DSQL の許容を超える長さで宣言された PostgreSQL の `varchar`/`char` が、適用時に `CREATE TABLE` 全体を失敗させ、事前の警告が一切ありませんでした。** DSQL は宣言長を `varchar` 65535 バイト、`char` 4096 バイトに制限します(ライブ検証: `VARCHAR(65536)` → `Datatype limit greater than 65535 bytes not supported for varchar`)。PostgreSQL は約 1 GB まで許容し、`dsql_lint` も診断を返さないためリンターでも検出できませんでした。該当列は `text` に変換します — 上限に切り詰めるとソースが正当に保持している値を拒否してしまうため、`text` のほうがソースの範囲をより多く保てます — そして失われるものを警告します: 長さ制限はもう強制されず、固定長列は空白パディングの意味も失います。新しい Evaluation の指摘(`PG_CHARACTER_LENGTH`)が同じ内容を伝えるので、運用者が適用時に初めて気づくことはありません。
- **値サイズの上限をすべての型について一律 1 MiB と報告し、長さ無制限の `varchar` の余裕を 16 倍過大に伝えていました。** 現在は型ごとの数値を使います。Aurora DSQL「Supported data types」に基づき、圧縮されない値でライブ再検証済みです: `text`/`bytea`/`json`/`jsonb` 1 MiB、`varchar` 65,535 バイト、`char` 4,096 バイト。圧縮の例外範囲も正しくしました — DSQL は文字型と json 型を圧縮しますが `bytea` は**圧縮せず**、キー列も圧縮しません — したがって `bytea` の指摘が存在しない余裕を示唆しなくなりました。
- **値サイズのプローブが `json`/`jsonb` 列を計測できず、計測できていない列を緑の PASS の中に入れて報告していました。** `octet_length` に json/jsonb のオーバーロードは無く(`function octet_length(jsonb) does not exist`)その文が失敗し、PostgreSQL は失敗した文の後トランザクションを中断状態にするため、**その後のすべての列も失敗**しました — プローブ自身の「1 列の失敗で他の列を失わない」という説明と正反対です。さらに計測されなかった列は「超過なし」として PASS に並べられていました。現在は json/jsonb を `octet_length(col::text)` で計測し、失敗ごとにロールバックしてステートメントタイムアウトを再適用し(`SET LOCAL` はロールバックされたトランザクションに紐づいていたため)残りの列を計測し続け、計測できなかった列は未確定として報告します — そのような列が 1 つでもあれば PASS ではなく INFO に下がります。
- **パーティションテーブルについて Evaluation と Schema Conversion が異なる答えを返していました。** Evaluation は「Manual partitioning is not used by Aurora DSQL」「手動パーティショニングを削除せよ」として MANUAL・MEDIUM と採点し、コンバーターは同じ事実を損失 0 件の RECOMMENDATION として採点し、きれいなターゲット DDL を生成していました。Evaluation の文面は PostgreSQL ソースに対して二重に誤りでした: MySQL の語彙を使い、かつ「手動パーティショニングを削除せよ」は運用者が**行ってはならない**作業です(本ツールはソースを読むだけです)。ターゲット側でも作業は不要です(コンバーターは `PARTITION BY` を出力せず、パーティションを 1 つのテーブルにまとめます)。現在はコンバーター自身のエンジン別メッセージをそのまま用いるため、両者が再び乖離することはありません。
- **collation の指摘が Aurora DSQL に存在しない 3 つの対処を推奨していました。** いずれも実クラスターで検証: DSQL は `C`/`POSIX`/`default` の collation のみを受け付け(`unicode` と `ucs_basic` は `pg_collation` に載っていますが使用時に `provided collation is not supported` で拒否)「ターゲットが対応する `COLLATE` 句で明示的にソートする」は不可能で、`unaccent()` も無く、DSQL は `LC_CTYPE=C` で動作するため `lower()`/`upper()` は ASCII のみを畳みます — `lower('JOSÉ')` は `'josÉ'` — したがって推奨されていた `lower(col)` による正規化はアクセント付きデータに効きません。現在は実際に可能な方法(アプリケーションが正規化済みのソート・照合キーを保存する)を案内し、完全に欠けていた半分も開示します: `ILIKE` と `~*` は非 ASCII テキストで大文字小文字を無視した一致をしなくなるため、結果の**順序だけでなくどの行が返るか**が変わります。
- **MySQL の oversized-LOB の指摘は、ツールができることを宿題として残していました。** 「1 MiB を超える値が無いか確認する」は、それを計測する Data Migration の事前チェックを指すようになり、PostgreSQL 側(v0.1.531)と揃いました。

## v0.1.534

### 修正

- **PostgreSQL の identity / `serial` 主キーが値生成を黙って失い、既定のタイルは「何も変わらない」と述べていました。** ソース列は `id integer GENERATED BY DEFAULT AS IDENTITY` ですが、既定の変換は `"id" INT NOT NULL` を出力していました。Aurora DSQL の identity 列は `bigint` でなければならず `CACHE` の明示も必要です(ドキュメントに記載があり、`dsql_lint` も `integer GENERATED ... AS IDENTITY` を拒否します)。したがって列の型をそのまま保つことと値生成を保つことは同時に成立せず、それでもツールはアプリケーションを壊す側(型)を既定にしていました。さらに既定タイル「Keep source PK」は "Target key stays (id), exactly as on the source. **Nothing in the application changes**" と説明する一方、その隣の変換警告は、アプリケーションが「挿入ごとに値を供給しなければならず、DB による生成に依存していたコードは失敗または衝突する」と述べていました。現在、PostgreSQL ソースは適用可能な場所で `Server-generated (IDENTITY)` を既定とし、ターゲットが引き続きキーを生成します。Keep タイルはソースがキーを生成するテーブルで「アプリ変更なし」と約束しなくなり、Evaluation の指摘も不要な作業を指示する代わりに既定の挙動を説明します。**MySQL ソースは意図的に変更していません** — `AUTO_INCREMENT` は identity 列とは別の機構なので、identity への変換は Schema Conversion での明示的な選択のままです(拡張が実際にコストを伴う唯一のエンジンでもあります: `bigint unsigned` は `numeric(20,0)` にマップされ、identity は `bigint` でなければならないため、2^63-1 を超える値は読み込みに失敗します)。
- **選択 UI が、実際に出力される戦略とは別の戦略を表示しうる状態でした。** 選択 UI は保存済み(編集済み)ターゲット DDL から状態を導出し、「保存なし」を Keep と解釈していましたが、それは Keep が唯一の既定だった間だけ正しい解釈です。現在はコンバーターと同じテーブル単位・エンジン単位の既定を解決するため、選択されたタイルが隣の DDL パネルと一致します。同じ理由で「Keep source PK」はオーバーライドを消すのではなく自身のスクリプトを保存します — 既定が identity のソースでは、消去は運用者が今まさに選ばなかった戦略を返す動作でした。
- **複合主キーに `IDENTITY_WITH_CACHE` を適用すると、選択 UI が提示すらしない identity が出力されていました。** 適用可否の規則(生成列と同一の単一列主キー)が UI の非公開ヘルパーにあり、コンバーターは戦略を無条件に適用していたため、同じテーブルについて両者が食い違う可能性がありました。現在は共有された 1 つの述語を用い、複合キーに対する明示的な要求は理由付きで素の整数にフォールバックします。

## v0.1.533

### 修正

- **DSQL が対応していない型へキャストする列 DEFAULT がそのまま出力され、DEFAULT について何も言及されないまま `CREATE TABLE` 全体が適用時に失敗していました。** PostgreSQL の enum 列は `DEFAULT CAST('image' AS ecommerce.media_type)`(または `'image'::ecommerce.media_type` の表記)を持ちます。列そのものは `text` に置き換えられ、Evaluation もそう案内しますが、DEFAULT 内のキャストはその修正後も残り、Aurora DSQL に存在しない型を指すため、テーブルは依然 `type "ecommerce.media_type" does not exist` で拒否されます。現在は DEFAULT を出力せず、元の式を引用した理由を返すので、運用者は DDL で素のリテラルとして入れ直すか、適用後に `ALTER TABLE` で追加できます。`nextval('s'::regclass)` とその他の式専用カタログキャスト(`regtype`、`regproc`、`oid` など)は除外され、シーケンスの DEFAULT は引き続きシーケンスの理由として説明されます。
- **「通常のテーブルとして作り直してください」と言いながら、作り直す元を示していませんでした。** PostgreSQL のマテリアライズドビューは Aurora DSQL では非対応で、推奨は再実装ですが、イントロスペクションがリレーションの名前だけを取得していたため `ViewDef.definition` は空で、HTML 評価レポートを書き出した後ではソースに戻って問い合わせを確認することもできませんでした。`pg_get_viewdef()` はそのリレーションを既に見つけている同じカタログ問い合わせの 1 列なので、定義クエリを読み取って指摘に引用します(1 行に正規化し、600 文字で打ち切って残りをソースで読む方法を案内)。外部テーブルにはこの記述は付きません — その形はクエリではなく外部サーバーだからです。
- **Evaluation と Schema Conversion が、そのタイルがまったく表示されないテーブルにまで「'Server-generated (IDENTITY)' 戦略を選んでください」と案内していました。** 選択 UI は生成列と同一の単一列主キーにのみ IDENTITY を提示するため、serial 列を含む複合キー(例: `order_events PRIMARY KEY (id, occurred_at)`)では 3 か所すべてが画面に存在しないコントロールを指し、理由も示していませんでした。現在は実際に提示される場合のみ戦略名を挙げ、そうでなければ主キーが複合であることを述べ、その構成列を列挙し、運用者が実際に取れる対処(アプリケーションから値を供給する、または適用後にターゲットへ IDENTITY を追加する)を示します。

## v0.1.532

### 修正

- **描画されたソース DDL が identity 句を隠していたため、最も大きく変わる列が「変化なし」に見えていました。** PostgreSQL の identity 列は `pg_attrdef` の既定値を**持たない**ため、レンダラーの `DEFAULT` 分岐では代替できず、`id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY` が単に `"id" integer NOT NULL` として描画されていました — 変換後のターゲットとバイト単位で同一です。ソースとターゲットを並べて比較するオペレーターは、**値生成が移行後に残らない**まさにその列で差分を見られませんでした。`AUTO_INCREMENT` の finding が警告しているのは正にそれです。(MySQL のレンダラーは同じ理由で常に `AUTO_INCREMENT` を出力してきました。)現在は句を表示し、どの綴りかも示します: `pg_attribute.attidentity` は既に読まれていたのに boolean へ畳まれ、`GENERATED ALWAYS`(`OVERRIDING SYSTEM VALUE` の無い明示的 `INSERT` 値を**拒否**)か `GENERATED BY DEFAULT`(受理)かを捨てていました。
- **生成列の式をカタログからフラグとしてのみ読んでいたため、ツールがオペレーターに「読みに行け」と言ったまさにそれを見せられませんでした。** パネルは `/* GENERATED column - expression not captured */` を出力する一方、`GENERATED_COLUMN` の finding は "read the generating expression from the source, since it is not carried over" と述べていました — ツール内からは不可能でした。`attgenerated` は列が生成列**であること**しか示しません。式は `pg_attrdef` にあり追加権限も不要なので、現在は併せて選択して描画します: `line_total numeric(12,2) GENERATED ALWAYS AS (((quantity)::numeric * unit_price)) STORED`。ターゲット DDL へは決して出力しません — Aurora DSQL に生成列は無いため — オペレーターが何を再実装すべきか見るためのものです。ライブの PostgreSQL 17 でエンドツーエンドに確認しました。

## v0.1.531

### 修正

- **PostgreSQL のパーティションテーブルで CDC が何も複製していませんでした — 無言で。** ツールはパーティションの親を 1 つのターゲットテーブルに畳むため、Debezium の `table.include.list` は**親**を指します。しかし PostgreSQL の publication の既定値は `publish_via_partition_root = false` です: パーティションの親を指定した publication は**リーフに展開**され、すべての変更を**リーフの**リレーション名で発行します。ライブの PostgreSQL 17 で確認 — `pubviaroot` が `f` で、`pg_publication_tables` が `order_events` ではなく `order_events_2026q3`/`_2026q4` を返しました。したがってすべての変更が include-list で除外され破棄されました: コネクターは動きスロットは進むのに、行は 1 つも届きません。現在は publication を `WITH (publish_via_partition_root = true)` で作成し、これは第 2 の症状も同時に解決します — 再利用時の reconcile が `pg_publication_tables` と比較するため、要求した親の名前と一致し得ず、パーティションソースの再実行をすべて拒否していました。
- **`numeric` の精度を 38 でクランプしていましたが、Aurora DSQL にはもうその上限がありません — 桁が無言で失われていました。** `_DSQL_NUMERIC_MAX_PRECISION = 38` / `_MAX_SCALE = 37` はコード作成時にサービスが強制していた上限です(コメントがその "precision 39 must be between 1 and 38" エラーを引用)。現在 DSQL は**最大精度 1000、スケール −1000..1000、既定 `numeric(18,6)`** を文書化しています — ライブで再確認: `numeric(1000,1000)` は受理、`numeric(1001,0)` は "NUMERIC precision 1001 must be between 1 and 1000" で拒否、整数部 500 桁 + 小数部 500 桁の値が **EXACT** で往復。定数が 38 の間、`numeric(40,10)` は `numeric(38,10)` に狭められ DSQL が保存できた桁を失い、警告は存在しない最大値を断言し、`NUMERIC_PRECISION` の Evaluation ルールはその列を **UNSUPPORTED**(「移行前に再設計が必要」)と格付けしていました。MySQL が許す最大の `DECIMAL(65,30)` も現在はそのまま変換されるため、MySQL ソースではクランプが一切発動しません。上限は 3 つの定数にあり、テストはその定数を参照するので、次のサービス変更で直す箇所は 1 つです。
- **パーティションテーブルの変換ノートが PostgreSQL のオペレーターに MySQL の話をしていました。** "the source table uses MySQL native partitioning" と述べ、`PARTITION (p1)`・`DROP/TRUNCATE PARTITION` の確認を求めていましたが、PostgreSQL に無い構文です。PostgreSQL のパーティショニングは宣言的で、各パーティションは `ATTACH`/`DETACH` するか削除する**別テーブル**であり、範囲アーカイブは通常そうします。現在はノートがエンジンを認識し、MySQL の文言では表現できなかった PostgreSQL 固有の帰結も明示します: **リーフにのみ**存在するインデックス・`CHECK`・既定値は引き継がれません(畳まれたテーブルは親の定義を取ります)。
- **oversized-LOB のノートが PostgreSQL 経路でまだ宿題を残していました。** v0.1.528 は Evaluation の finding と MySQL の変換ノートを新しい前提チェックに向けましたが、PG ソースで実際に使われる PostgreSQL のノートは依然 *"Check the largest values now"* でした。文字列がソース行で分割されており、当初の検索が見落としました。現在は両方のノートがその問いに答えるチェックを指します。
- **ユーザーマニュアルの 3 箇所がツールと矛盾していました。** `06-limitations.md` は PostgreSQL ソースの `ENUM` 型が「`text` に変換される」と述べていましたが事実ではありません — `ENUM` はユーザー定義 TYPE で、列は UNSUPPORTED として示され、オペレーターが自分でリモデルする必要があります(同じファイルが 2 行後にそう述べています)。`02-evaluation-and-schema-conversion.md` と `11-customer-faq.md` は PostgreSQL ソースが列の DEFAULT を**出力しない**と述べていましたが、v0.1.433 から引き継いでおり、今回の実行では 6 種類が出力されました。古い `38` も 2 章にわたる 5 箇所にコピーされていました。

## v0.1.530

### 修正

- **空の Aurora DSQL ターゲットがオブジェクトを保持していると報告されていました — 実際は DSQL 自身のカタログでした。** Evaluation レポートのターゲット要約が、何も入っていないクラスターについて *"Target catalog: 1 schemas, 3 tables, 4 views"* と表示していました。`SYSTEM_SCHEMAS` は PostgreSQL のシステムスキーマ(`pg_catalog`、`information_schema`、`pg_toast`)を除外していましたが **`sys`** を除外しておらず、これは Aurora DSQL 自身のカタログです(`iam_identity`、`job`、`address_map`、`jobs`/`roles`/`unique_constraint_violations` ビューなど)。ライブクラスターで確認: PostgreSQL 由来でないスキーマは空の `public` と `sys` のみで、`sys` のテーブル 3 個・ビュー 4 個がレポートの示していた数と正確に一致します。そのため空のターゲットが Evaluation の要約と Schema Conversion のオブジェクトブラウザーで占有されているように見え、DSQL の内部オブジェクトが `target_existing_table_names`(ターゲットにテーブルがあればそのソーステーブルを移行可能とみなす)へ流れ込んでいました。`sys` は DSQL が所有する名前であり(すべてのクラスターに既に存在するためユーザースキーマは取得できません)、MySQL のソース introspector も自身の `sys` を除外するため、これが対称的な規則です。1 つのリストが 4 つの呼び出し箇所すべてを駆動します — カタログのブラウズ、名前によるリレーション/列の参照 2 箇所、Query Playground のスキーマ一覧 — したがってブラウズのみ除外して `relation_exists` が DSQL 内部の名前に `True` を返す事態は起こり得ません。

## v0.1.529

### 修正

- **再描画が Connect 画面のオペレーター選択 4 件を巻き戻し、復元されたセッションが判断 2 件を失っていました。** NiceGUI は描画ごとに画面を再構築するため、リテラルで初期値を与えるウィジェットはオペレーターの選択を無言で破棄します — Connect を離れて戻るだけで十分でした。
  - **ソースエンジン(MySQL / PostgreSQL)が巻き戻りました。** `on_engine_change` は誰も見ないビルダーローカルの dict のみを変更し、タイルは `source_config.source_type` から再シードしていました。**別の**エンジンで既に検証済みの config がセッションにある場合、新たに選んだ PostgreSQL は次の再構築で消え、そのエンジンの host/port/database が一緒に戻り、ワークフローのラッチは一方向なので Schema Conversion は誤った dialect に対して開いたままでした。本プロジェクトはまさにその障害を経験済みです(「PostgreSQL ソースを MySQL dialect で変換し、適用した」)。現在は選択をセッションに記録し、**ライブ config より先に**参照します。テスト成功時にクリアします(その時点で config が真実だからです)。
  - **Authentication の選択が username/password に戻りました** — 選んだシークレットはセッションに残っているのにです。ラジオの初期値がハードコードのリテラルでした。現在は記録されたシークレット参照から導出します。
  - **Secrets Manager の ARN 入力欄が空で戻りました。** これを併せて直さないとラジオの修正は有害でした(次のテストが空のシークレット id を解決して失敗)。現在はセッションの参照を優先し、デプロイが付与した ARN は初回の既定値として保持します。
  - **パスワード欄がセッションのパスワードよりデプロイの `.env` 既定値を優先していました。** 他のすべてのソース欄は既にセッションを優先しているのにこれだけ違い、別の DB に向け直した後の再構築フォームは新しい host・username の隣に**既定**パスワードを表示していました — 食い違った資格情報の組で、次のテストがそれで動作中のインメモリのパスワードを上書きしました。
  - **Secrets Manager の参照を永続化します。** 復元されたセッションが参照とともに認証**方式**も維持します。資格情報ではなく(パスワードは永続化しません)、CDC のデプロイ/削除がこの値で「ツールが削除してよいシークレットか」を判断します。
  - **「隔離された行を受け入れて続行」の判断を永続化します**(承認したギャップサイズを含む)。以前はメモリ上のみで、復元されたセッションはその判断が無かったかのように戻りました: パネルが "complete — with an accepted gap" から amber の警告へ後退し、再実行で `FullLoadIncompleteError` となり Data Migration が FAILED になり、**受容パスが行う identity シーケンス同期をスキップ**しました。

## v0.1.528

### 追加

- **oversized-LOB の finding が「確認せよ」と指示していたことを実際に確認する前提チェックを追加しました。** Evaluation は長さ制限のない `text`/`bytea`/`jsonb` 列をすべて示し *"Check the largest value in each column. If any exceeds 1 MiB…"* と述べますが、ツールにはそれを確認する手段がありませんでした — `pg_column_size`・`octet_length`・`MAX(LENGTH(...))` がコードのどこにも無く、その警告の背後にある唯一の具体的事実(実際に問題になるのか?)は Full Load が行を隔離した後にしか分かりませんでした。現在は Data Migration の前提チェックがテーブル単位・リスク列単位でプローブし、**すでに** Aurora DSQL の 1 MiB 値制限を超える値があるかを報告します。行データを読む唯一の前提チェックなので 3 通りに制限しています: `EXISTS (SELECT 1 … WHERE octet_length(col) > :limit)` によりエンジンは**最初の**違反行で停止でき、ステートメントごとのタイムアウトにより違反の**不在の証明**が顧客ソースの無制限スキャンになるのを防ぎ、列ごとに別ステートメントなので 1 列の失敗が他を失いません。タイムアウトや読み取り失敗は **"not determined"** として報告し、決して合格とはしません — 検証できない上限を検証済みのように見せることが、まさにこのチェックが取り除こうとしている偽の安心だからです。このチェックは**ブロックしません**(`required=False`): 超過値はオペレーターの判断であり(S3 へ移して参照を保存、値の縮小、列の除外、隔離の受容)、推奨文がそのすべてを名指しします。測定値は非圧縮のバイト長、つまり上限であり、その旨も明示します(DSQL の制限は text/json では圧縮後サイズに適用)。リスク列は Evaluation の finding と除外ピッカーを駆動するのと同じヘルパーから来るため 3 つの表面が乖離できず、オペレーターが既に除外した列は尋ねません。Evaluation の finding と Schema Conversion のノートも、宿題を残さずこのチェックを指すようになりました。

## v0.1.527

### 修正

- **MySQL の ENUM 列が許容値を失うと報告していましたが、本ツール自身のマニュアルはそうではないと述べています。** finding は *"the allowed-value constraint is lost when the column is mapped to text"* と述べ、*"Re-enforce the allowed values in the application layer"* を SIMPLE の工数で指示していました。しかしコンバーターは `"status" TEXT CHECK ("status" IN ('new','paid','shipped'))` を**無条件に**出力し、ユーザーマニュアルは 3 言語すべてでまさにそのマッピングを文書化しつつ、失われるのは **ordering** だと明記しています(`06-limitations.md` は生成される ENUM の `CHECK` が実際に保持される制約だとわざわざ述べています)。つまり Evaluation は Schema Conversion が既に行った作業をアプリ側の工数として見積もらせ、実際の損失には触れず、本当にドメインを失う SET(多値がカンマ連結の text になり `CHECK` が無い)を同じ文の下で同じ問題として記述していました。現在は ENUM と SET を分離します: ENUM の節は値が保持され、壊れるのは ordering と MySQL の空文字列による無効値センチネルであることを述べ、SET の節は `CHECK` の欠如と多値セマンティクスの損失を述べ、アプリ側での強制は SET にのみ求めます。*"(or with a CHECK constraint if supported)"* という保留表現も削除しました — DSQL は `CHECK` をサポートし、ツールは既にそれに依存しています。
- **CHECK 制約の finding が、見せもしない式を判断せよと要求していました。** 名前だけを列挙していましたが、MySQL は名前の無い `CHECK` を `<table>_chk_N` と自動命名するため、容易に移植できる `amount > 0` と移植不能な `json_valid(payload)` が区別できませんでした — にもかかわらず推奨文は「式が Aurora DSQL と互換か」を判断し工数を見積もれと述べていました。`CheckConstraintDef.expression` は両方の introspector が埋め、その docstring は表示用に保持すると述べ、Schema Conversion は既に出力しています。現在は各制約を `name: CHECK (expression)` で描画し、6 件までを詳述して残りは名前と件数で要約し、助言に移植可能／不可能な例を併記します。
- **ビューのリンティング finding が内部の enum トークンを出力し、存在しないレポートへ誘導していました。** risk は `PESSIMISTIC_LOCK` / `UNSUPPORTED_FUNCTION` を示していましたが — オペレーターのビュー本文には存在せず検索もできない文字列です — 推奨文は *"see the application anti-pattern report for the exact locations"* と述べていました。しかしリンターの唯一の呼び出し元はこのルールであり、そのようなレポートを生成するページ・エクスポート・CLI コマンド・文書化された手順は**存在しません**。現在はオペレーター自身のマッチテキストと行番号を示し(`SLEEP (line 1)`、`FOR UPDATE (line 1)`)、計算されながら破棄されていたリンターのマッチ別推奨を併せて伝えます。

## v0.1.526

### 修正

- **PostgreSQL の非キーシーケンス列が、カットオーバー時のアプリケーション障害であるにもかかわらず、後で片付けるデータ品質項目として報告されていました。** finding は対象列すべてについて *"an INSERT that omits it writes NULL instead of the next number"* と述べ、既にロード済みの行には影響しないと安心させていました。しかし `serial` は `NOT NULL DEFAULT nextval(...)` に展開され、`GENERATED AS IDENTITY` は NOT NULL を含意します — ライブの PostgreSQL カタログと本ツール自身の introspector の両方で確認 — つまり支配的なケースではターゲット列はデフォルト無しの NOT NULL であり、省略した INSERT は**拒否**されます(not-null 違反、SQLSTATE 23502)。ツール自身が生成した DDL と省略 INSERT を実際に実行すると**0 行**でした。nullability で分岐する Schema Conversion は同じ列について既に "REJECTED on Aurora DSQL" と述べていました。現在は finding が列を nullability で分け、各列の機構(`serial` / `GENERATED AS IDENTITY`)を明示し、実際の結果をそれぞれ述べ、NOT NULL のケースは**カットオーバー前に**対処すべきと述べます。この risk 文は AI ストラテジストのプロンプトへそのままコピーされるため、誤った結果が生成されるマイグレーション計画にまで伝播していました。**既存のテストが誤った結果を固定**していました(NOT NULL 列を作った上で文中に `"writes NULL"` を要求) — v0.1.438 の `lc_numeric` 回帰と同じ形です。
- **インデックス上限の finding が、本ツールのパイプラインでは発生し得ない失敗を予告していました。** Full Load が全行を書いた後に超過インデックスが *"fails with error 54000"* と述べていましたが、v0.1.433 以降 Schema Conversion は DSQL の予算でインデックス一覧を切り詰め、省いたものを名指しします。つまりロードは**成功**し、ターゲットにそれらのインデックスだけが無い状態になります。2 つのステップが正反対の結果を述べ、静かな側が現実だったため、オペレーターはどのインデックスを残すか選ぶ代わりに、ロード後の失敗と再実行の判断に備えていました。現在は省略・成功・結果(クエリがスキャンにフォールバック)を明示します。
- **未サポートの列型のために削除された PostgreSQL のセカンダリインデックスが、どこにも記録されませんでした。** スキップ自体は意図的でテスト済みです(失敗確実な `CREATE INDEX ASYNC` を出しても適用時に失敗するだけ)。問題は**どちらのステップも何も言わなかったこと** — オペレーターは案内どおり `inet` を `text` にリモデルしても、そのインデックスが一緒に消えたことを知る手段がありませんでした。同じ関数のすぐ隣の `bytea` スキップは名前まで報告します。現在は各インデックスと該当列・型を明示し、列のリモデルだけでは不十分だと述べます。
- **名前が同じでテーブルが異なる PostgreSQL トリガーが区別できない行になっていました。** トリガー名はテーブルごとにのみ一意(`pg_trigger` は `(tgrelid, tgname)` でキー付け)ですが、コレクターが `tgname` のみを選択していたため、慣例的な `set_updated_at` が 12 テーブルにあると同一の finding が 12 件出て、どのテーブルのロジックを再実装すべきかはどこにもなく、findings のバケットがオブジェクト名でキー付けされるため重複行それぞれが他の行の concerns まで繰り返していました。現在は収集される名前がテーブルを含みます — ルーチンコレクターがオーバーロードのために既に識別引数を含めているのと同じ方式です。

## v0.1.525

### 修正

- **未サポート型の finding が、列の型を別のテーブルのように読める形で示し、既に計算済みのガイダンスを捨てていました。** PostgreSQL ソースで `orders` の finding が *"Column(s) status (ecommerce.order_status) use PostgreSQL types Aurora DSQL does not support…"* と表示していました。ユーザー定義 enum の型名はスキーマ修飾され、本ツールは他のあらゆる箇所で `schema.table` 形式を使うため、オペレーターは `ecommerce.order_status` を**別のテーブル**への参照と読み、なぜ `orders` の finding に出てくるのかと尋ねました。現在は種別を明示します: *"1 column(s) … : column "status" of type ecommerce.order_status"*。推奨文のほうがより問題でした: ルールは列ごとに `unsupported_dsql_reason` を呼び、**その型に対する忠実なリモデル先**を受け取っていながら破棄し、オペレーターが自分の列と突き合わせる必要のある 8 個のマッピング一覧に置き換えていました — 一方 Schema Conversion は同じ関数・同じ列について正確に述べていました。現在は列ごとの理由をそのまま伝えるため、2 つのステップが乖離できません。列数の多いテーブルは先頭 6 列を詳述し、残りは件数と名前で要約します — 1 つの finding が UI カード・テキストレポート・HTML レポートの 3 か所に描画されるため、長さが有界である必要があります。この文言を固定するテストは以前は 1 つもありませんでした。

## v0.1.524

### 修正

- **ターゲット DSQL クラスターを変更しても、すべての画面が以前のクラスターのカタログを表示し続け、それを根拠に判断までしていました。** ターゲットカタログは Evaluation が一度読み取ってその結果に保存し、Connect 画面のターゲット無効化は Next ボタンを再ロックするだけなので、クラスターを切り替えた後も Schema Conversion のオブジェクトブラウザーはクラスター A のスキーマをそのまま描画していました — どのクラスターを表示しているかは画面のどこにも書かれていません。表示を超える影響が 2 つありました。**Data Migration はそのカタログからロードの範囲を決めます**(ターゲットに既にあるテーブルをマイグレーション対象とみなし、それが CDC のキャプチャ一覧と Validation の範囲も決めます)。そのため、クラスター A のカタログが**接続中のクラスターに存在しないテーブルに GO を出し** — その後ロードは誰も作成していないリレーションに INSERT — 逆方向なら選択を A の部分集合へ**無言で狭めて**いました。さらに Evaluation の **「No conflicts on the target」という緑のオールクリア**は偽でした: 競合は A に対して計算されるため、接続中のクラスターがまさに作成しようとしているテーブルを既に保持している可能性があります。現在は評価結果がターゲットカタログを**どのエンドポイントから読んだか**を記録し、すべての消費者が**使用時点で**その刻印を確認します — Connect ではできません(`set_target` は接続テストの*前*に走り、キー入力ごとの無効化が正常なカタログを壊してはならず、復元されたセッションスナップショットは Connect イベント無しで不一致のペアを作り直します)。Data Migration は**フェイルクローズ**で今回のセッションで DDL を生成したテーブルのみを提示し、Schema Conversion はカタログを保留して**派生した存在チェッカーを破棄**し(以前は古いクラスターを基準に "exists on target" を答え続けていました)、両方のエンドポイントを名指しする notice とラベル付きの更新ボタンを表示します。Evaluation はカウントと偽のオールクリアの代わりに "out of date" notice を表示します。両方の「Refresh」操作は刻印を打ち直すので、更新が実際に状態を解消します。刻印は永続化され、復元されたセッションでも不一致を検出します。刻印の無い結果(本リリース以前に書かれたもの)は信頼されるため、既存セッションの挙動は変わりません。

### 既知の問題

- **ターゲットクラスターを変更しても、ステップ完了状態と以前の Validation 判定はリセットされません。** クラスター A にスキーマを適用していると Schema Conversion は `DONE`、前提チェックのレポートは all-PASS のまま残り、空のクラスター B に対して "Start migration" が有効なままです(Full Load の確認ダイアログは今もライブターゲットを調べてテーブルが無いことを警告します)。さらに重大なことに、クラスター A で得た `ValidationReport` が依然としてカットオーバーのランブックを解放します — `ValidationReport` はターゲット識別子を持たないため、現時点では陳腐化を検出できません。修正されるまでは、ターゲットクラスターを変更した後に Validation を再実行してください。

## v0.1.523

### 修正

- **誤った Aurora DSQL エンドポイントが、オペレーターの編集できないロールを指す IAM エラーで失敗していました。** Connect 画面に 2 つ目のクラスターのエンドポイントを入力すると — ソース 2 つをターゲット 2 つでテストする際の当然の操作です — *"not authorized to perform: dsql:DbConnectAdmin … confirm your AWS identity has dsql:DbConnectAdmin on this cluster"* が返っていました。事実ですが、マネージドなデプロイでは行き止まりです: DSQL は IAM トークン認証で、タスクロールの `dsql:DbConnect`/`DbConnectAdmin` の **Resource はアプリスタックの `DsqlClusterArn` パラメーターから生成**され、デプロイ時に固定された**クラスター ARN 1 つ**ですが、Connect 画面はあらゆるエンドポイントを受け付けます。手で広げることもできないため、実行可能な対処はそのメッセージが一度も触れないスタックパラメーターだけであり、アプリは自身のロールを読めないため触れることもできませんでした。現在は両方のデプロイテンプレートが付与された ARN を `DSQL_MIGRATOR_DSQL_CLUSTER_ARN` で明示するため(v0.1.520 の `DSQL_MIGRATOR_SOURCE_SECRET_ARN` および `DSQL_MIGRATOR_CDC_MSK_ACCESS` と同じ方式)、ツールは: 実際に使えるクラスターのエンドポイントをターゲット欄にあらかじめ入れ(**最後のフォールバック**なので、進行中セッションのターゲットと設定済み既定値が優先)、入力されたエンドポイントが別のクラスターなら**ラウンドトリップ前に警告**し、拒否された場合は IAM ではなくそのクラスターのエンドポイントと `DsqlClusterArn` パラメーターを名指しします。ワイルドカード付与(`cluster/*`)は名指しできる単一エンドポイントが無いため、従来の IAM/リージョンの文言を維持します — その場合は実際に到達できるはずだからです。非マネージドな実行(ラップトップ、手組みのホスト)には標識が無く、動作は変わりません。

## v0.1.522

### 修正

- **CDC マイグレーションでは、ストリームが実際に運んだ内容がアクティビティログに一切残っていませんでした。** `start CDC connectors` と `validation started` の間にデータパスの行が 0 件でした: テーブル別の Inserts/Updates/Deletes は sink の CloudWatch メトリクスからプロセスメモリに読み込まれ画面にのみ描画され — 永続化もログもされず — カットオーバー承認の根拠の半分がブラウザタブと共に消えていました。現在は**スロットルされたロールアップ**が累積のテーブル別カウントを記録し(変化時のみ、最大 10 分あたり 1 行、活動量の多いテーブル優先 + 明示的な `+N more` で 500 文字の detail 上限による無言の切り詰めを防止)、さらに **Stop 時に最終累積 1 行**を追加します — Stop がコネクターとその CloudWatch ディメンションを削除するため、それらのメトリクスが存在する最後の瞬間です。連続的な進捗をログファイルから除外する当初の設計判断は維持されます: レプリケーション遅延は画面のみに残り、スロットルのマーカーはマイグレーション状態に置くので Start over が一緒に消去します。
- **隔離レコード数が無言で不完全になり得ました。そしてこの数字こそカットオーバー判断が依拠する値です。** 見えない境界が 2 つありました。デッドレターの読み取り位置がプロセスメモリにしか無く、Fargate タスクの置換やアプリ再起動後に再構築されたコントローラーはカーソル無しで開始し、カーソル無しの初回読み取りはブラインドな 6 時間ウィンドウより過去を見られません — それより古いものは、当該モジュール自身の言葉で「決して拾えない」イベントです。現在はカーソルを**セッションスナップショットに永続化**します。また CloudWatch の読み取りが 100 件上限の単一ページのみで `nextToken` を追わず残りを無言で捨てていました — 現在は**ページネーションを追います**(ページ上限付き)。いずれかの境界が適用された場合、カウントは総数ではなく下限として報告されます: DLQ バッジが `at least N quarantined` になり、どの境界かと完全な記録の在処を伝える warning notice が付き、**永続ログ 1 行**が残るので、アクティビティログのみを読むレビュアーにもその数が最小値であることが伝わります。

## v0.1.521

### 修正

- **アクティビティログが「カットオーバーして安全」と言えてしまう状態でした。** ワークショップ 1 回の完走ログを監査し、**コードが保証していないことを断言する 6 箇所**を特定しました — ログはオペレーターが変更チケットに添付する成果物であり、6 件すべてが「安心」として読めるため、最も重要な欠陥クラスです。(1) **判定が自らの証拠を過大に述べていました。** fast sweep がカウント一致テーブルのチェックサムをスキップした場合(11 個中 10 個が `COUNT(*)` のみで比較)も、`0 missing / 0 extra` が 11 個中 reconcile 可能な 1 個しかカバーしていない場合も、`CHECKSUM verdict: MATCH — 11/11 table(s) matched … ready for cut-over` がそのまま出力されていました。(2) **オペレーターがマイグレーションから除外した列が判定行に現れませんでした** — v0.1.491 はテキスト/JSON レポートと準備パネルにのみ開示し、ログには無かったため、ターゲットにデータが無い列の上に `MATCH` が成立しました。現在は両方に長さを制限した `NOT covered:` 節を付け、**Validation の判定とジャーニーを閉じるカットオーバー承認行の両方**に記録します。(3) **PostgreSQL CDC インフラ削除がソースに WAL を固定するレプリケーションスロットを残しても `delete CDC infrastructure (success)` と記録されていました** — クリーンアップは意図的に非致命的なため、生き残ったスロット(コード自身のコメントが "production hazard" と呼ぶもの: ソースディスクが埋まるまで WAL を固定)は、次のライフサイクル操作が消去するインメモリのデプロイログにしか残りませんでした。現在はライフサイクル行が残存物を名指しする WARNING になり、teardown のソース書き込みも作成と同等に永続監査されます。(4) **監査対象のソース書き込みがすべて実行の *前* に記録されていました** — 作成されなかったパブリケーション、拡張されなかった `REPLICA IDENTITY`、削除されなかったスロットが事実として残りました。現在は文の実行後に記録し、失敗は `FAILED:` 行を別に残します — 飲み込まれていた補償 `DROP PUBLICATION` を含みます(孤立したパブリケーションがソースに残っているのにクリーンアップ済みと言っていました)。(5) **`foreign keys: none in scope`** が、オペレーターが**すべての外部キーを取り除いた場合**(`preserve_foreign_keys=False`、参照整合性をアプリの責務にする文書化されたオプトアウト)にも、カウントが読むスキーマ状態が単に無い場合にも出力されていました。現在は 2 つのゼロがそれぞれ何であるかを述べます。(6) **外部キーパスが、強制されていない制約の上に SUCCESS を記録していました** — orphan でスキップされた FK、および stop 要求が到達しなかった制約(15 FK のスキーマが `3 applied, 0 skipped, 0 failed.` をクリーンなパスとして記録) — さらに終了まで何も記録しなかったため、途中で強制終了されたパスはターゲットに既に制約が付いていても証跡を残しませんでした。現在は STARTED 行で開始し、強制されていない件数を名指しする WARNING で閉じます。

## v0.1.520

### 修正

- **「Access denied reading the secret」がオペレーターを編集できない IAM ロールへ誘導していました。** マネージドなデプロイで Secrets Manager 認証を選ぶと *"The AWS identity needs secretsmanager:GetSecretValue"* で失敗しました — 事実ですが行き止まりです: タスクロールの読み取り権限は**アプリスタックの `SourceSecretArn` パラメーターから生成**されるため、デプロイ時に固定された**たった 1 つのシークレット**だけを対象にしますが、Connect 画面は入力されたあらゆる ARN を受け付けます。そのパラメーターを空のまま(既定値)にすると**読めるシークレットが 1 つもなく**、アプリは自身のロールを読めないためそれを伝えることもできませんでした。デプロイテンプレートが付与された ARN を `DSQL_MIGRATOR_SOURCE_SECRET_ARN` で明示するようになり(`DSQL_MIGRATOR_CDC_MSK_ACCESS` と同じ方式)、ツールは: 実際に使える唯一の ARN をシークレット入力欄にあらかじめ入れ; ARN を入力する**前に**付与されたシークレットが無いことを先に伝え; 拒否された場合は IAM ではなく実行可能な対処 — スタックパラメーターの設定、またはユーザー名/パスワードの利用 — を名指しします。付与されたシークレットが要求されたものと同じ場合は IAM/KMS の助言を維持します(カスタマー管理キーのポリシーが通常の原因)。シークレット**名**のみの入力や Secrets Manager の 6 文字サフィックスが無い ARN も付与された ARN と一致するため、メッセージが自己矛盾することはありません。非マネージドな実行(ラップトップ、手組みのホスト)にはこの標識が無く、従来の文言を維持します。

## v0.1.519

### 修正

- **AI DBA が Debezium コネクターを手で編集するよう案内していましたが、この UI では不可能で、そもそも不要です。** 隔離された超過行について尋ねると `"column.exclude.list": "ecommerce.product_media.content"` と「コネクターを再起動してください」と答えていました — オペレーターが AWS コンソールでしか実行できない助言であり、対象は**このツールが所有する設定**です: マイグレーションの LOB 除外からツール自身が `column.exclude.list` を書きます。CDC のグラウンディングはその事実を知らず、**超過値の隔離クラス自体をまったく知りませんでした**(22P02 / 22001 / 23505 / 23502 のみ列挙し、1 MiB 上限は無し) — そのため超過行をリトライ可能として扱っていました。現在はグラウンディングがそのクラスと**恒久性**を明示し、コネクター設定の手編集を**禁止**し、代わりに**アプリ内のコントロール**を名指しし、順序付きのランブックを含みます。

  さらに、リポジトリが事実として記録していた前提を訂正します: `ColumnExcludeList` はコネクター作成時に**固定されません**。Start CDC が毎パス再送します(実際のパラメータビルダーを実行して確認 — `submit_update` に到達し、古い値を持つスタックに対して `config_changed` が True)。つまり新しい除外は**稼働中**のパイプラインに cdc スタックの再デプロイ無しで届きます。

### 追加

- **CDC のデッドレター画面から、DSQL の 1 MiB 値上限で捨てられた行を復旧できるようになりました。** 読み取り専用だったため、Full Load でその上限に当たったオペレーターはアプリ内で修復でき("Exclude column & reload")、ストリームで当たったオペレーターは修復できませんでした — 上記の AI 助言が埋めていたのはまさにその空白です。現在 DLQ パネルは影響テーブルごとに 1 枚のアンバーカードを、捨てられた行の PK とともに表示し **Exclude column…** アクションを提供します。そして**アプリ内の解決策がある唯一の隔離クラスにのみ**描画されます(重複キーやドリフト拒否にその解決策を提示するのは嘘になります)。

  ピッカーは正確な列を事前チェックします。これは CDC 経路が Full Load より**うまくできる**点です: シンクが問題の列を**名前で**述べます(`Value for column 'content' exceeds …`)。Full Load はドライバーメッセージしかなく、それは**型**を述べるため、ピッカーは型トークンから候補を推論するしかありません。

  Full Load のようなワンクリック「除外して再ロード」には**していません**。順序が重要で、2 つのステップは別のボタンだからです: **(1) Stop CDC** — コネクターは現在の列セットで既にオフセットをコミットしており、ライブシンク中の再ロードは **APPEND モードに強制**されるため、ターゲット上の既存行が古い列セットを保持します; (2) 列を除外; (3) DROP を選んでテーブルを再ロード; (4) Start CDC を再実行 — 新しいキャプチャ設定が再送されます。ダイアログは原子的に実行できる 1 ステップのみを行い、残りを順序どおり明示します。アクション自体は**既存のガードを尊重**します — CDC ストリーミング中はボタンが理由とともに**無効表示**され、隠されません。

## v0.1.518

### 修正

- **CDC のデッドレターレコードがどの DML が捨てられたかを示さず、復旧できませんでした(シンクプラグイン v43)。** CDC は**状態**を複製するため、隔離された INSERT / UPDATE はソースの**現在の行**を読み直せば収束します — 中間の値は不要です。隔離された DELETE は逆です: 行はソースから消えているため、**どのソースクエリでもターゲットがまだ保持していることを明らかにできません**。ターゲット側で削除する必要があります。この 2 つは正反対の対処であり、それを区別できる唯一の手がかりである操作種別が、シンクのローカル変数に読まれるだけで**ログに出ていませんでした**(オペレーターがシンクログ 2,705 行を検索して 0 件)。現在、隔離理由に `| op: d` / `c/r` / `u` / `d (tombstone)` が載り、書き込み前のサイズガードは解析済みイベントを渡すので、**他の何からも推測できない経路**でも op が残ります(試行自体がないため SQL も描画されません)。**既存の cdc スタックには Delete + Deploy CDC infrastructure が必要です** — v42 の NULL キー削除ガードと同時に出荷されるため、**再デプロイ 1 回で両方**適用されます。
- **レコードの構造化フィールドが空で、情報は自由テキストの中にありました。** CDC の隔離表面はシンクの CloudWatch ログ行を解析していますが、**すでに一致させた値を捨てて**いました。現在は実フィールドに昇格します: 失敗した行の **PK**(テキストに `| pk: id=1` としてあり、そのため顧客はツール自身の JSON を正規表現で抜く必要がありました)、**op**、そして **Kafka の topic/partition/offset** — 隔離された DELETE ではこれが元レコードへの唯一の経路です(その行がまだ存在するのは DLQ トピックだけです)。`chunk_id` は**意図的に None** です: 双方向で CDC と Full Load を分ける唯一の判別子なので、埋めると DLQ カードが空になり、すべての隔離が Full Load のエラーログに流れ込みます。
- **SQLSTATE が無い隔離に安定したクラスが付きました。** 書き込み前のサイズガードは `DataException` を投げるためサーバーエラーが無く、報告する SQLSTATE も存在しません — そのため `error_code` が null で、UI は散文を照合するしかありませんでした。現在は `OVERSIZED_VALUE` を報告します。**意図的に 5 文字の SQLSTATE 形ではありません**: ソーススキーマドリフトのバナーが `error_code` で分岐するため、合成コードがその SQLSTATE のどれかと誤認されてはならないからです。実際の SQLSTATE があれば常にそちらが勝ちます。
- **Java ロガーの接尾辞がオペレーター向けフィールドに漏れていました。** MSK Connect ワーカーの log4j レイアウトが全行に `(dev.dsqlmigrator.connect.DsqlSinkTask:759)` を付け、その設定は AWS 管理なので発生源では止められません。ここで除去します — **直前の PK を食べずに**。
- **サイズ超過の理由が「リトライすればよい」と読めなくなりました。** 現在はこの行はそのままでは保存できず、**リトライされない**と明記します。シンクの分類がすでにそれを保証しています: 一時エラーの分岐は隔離に到達しないため、`Quarantined record to DLQ` 行の存在自体が恒久的な破棄の証拠です。

### 変更

- **DLQ パネルが Validation を指し、盲点を明示します。** デッドレターレコードは「行が捨てられた」ことだけを述べ、ターゲットへの影響をテーブル単位・PK 単位で示すのは Validation だけですが、**2 つの表面はまったく連携していませんでした**(Validation はデッドレターレコードを読まず、「既知のギャップ」承認を満たす隔離カウントは Full Load 専用なので、CDC の隔離がそれを満たすことはありえません)。現在はどの Validation 結果がどの復旧を意味するかを述べます — **欠落**行は捨てられた insert でリロードが直し、**余分**な行は捨てられた delete でリロードでは**直せません** — そして盲点を開示します: 捨てられた UPDATE は行数を変えないため、**既定の行数モードではまったく見えず**、CHECKSUM でも json と浮動小数点の列はスキップされます。

## v0.1.517

### 修正

- **PostgreSQL のインフラ削除が自身のレプリケーションスロットを削除できず、その後、手動削除に必要な認証情報を消していました。** 実際の teardown で観測: `WARNING: could not drop the PostgreSQL replication slot '…': Access denied reading the secret` — そして**1 秒後**に `Source-credentials secret … scheduled for deletion`。3 つの欠陥が重なっていました:
  - 削除が**シークレットの読み取りだけ**で認証しており、アプリ自身のアイデンティティには `mysql-dsql-migrator/cdc/*` に対する `secretsmanager:GetSecretValue` が**ありません**(TaskRole のポリシーは Create・Put・Describe・Restore・**Delete** を与えますが Get はありません)。ツールはオペレーターが接続時に入力したソースパスワードを**すでにメモリに保持**しているため、現在はそれを**最初に**使います — IAM は一切不要です。復元されたセッションのために `GetSecretValue` もそのプレフィックスに追加しました(**テンプレート変更** — 既存のアプリスタックはイメージ更新だけでは足りず、full-template 更新が必要です)。
  - "Tool-managed source secret absent" は**誤診**でした: `resolve_source_secret` は AccessDenied を含むあらゆる失敗を 1 つの例外にまとめ、呼び出し側がそれを「無い」と呼んでいました。ログ自身がそのシークレットを削除して存在を証明しています。現在は実際に何が起きたかを報告します。
  - シークレットの削除が**無条件**だったため、WAL を固定しているスロットを削除できる唯一の保存された認証情報が、「それを使ってください」と案内した直後に破棄されていました。削除が失敗した場合は現在シークレットを**保持**し、理由と「スロットを消した後に自分で削除してください」を残します。

  これが重要な理由: 残されたロジカルスロットは**ソース障害クラス**の危険です。コネクターが消えるとスロットは inactive になり `restart_lsn` が固定され、WAL がソースの書き込み速度そのままで蓄積します。よくある `max_slot_wal_keep_size=-1`(PostgreSQL の既定値で、本ツールはハンドオフギャップの観点から PASS を付けます)が、まさに**無制限**のケースです。

- **新しい必須 CDC チェックが何もブロックしていませんでした: ゲートが許可リストで、リストが更新されていなかったのです。** `cdc_prerequisite_block_reason` は意図的に `report.can_proceed` を見ませんが(それは Full Load 固有の事項も含むため)、その区別を**チェック ID の許可リスト 3 件**で実装していました — そのためブロックするチェックを追加するには 2 か所を直す必要があり、2 つ目の修正が**2 度**漏れました。v0.1.516 の `REPLICA_IDENTITY_COVERS_KEY` は静かに失われる DELETE を詳細に診断しながら、**Deploy CDC infrastructure と Start CDC は赤い FAIL の隣で有効なまま**で、別の箇所のコメントはそれを "the authoritative gate … the two can never disagree" と断言していました。23 のチェック ID を全数監査した結果、これは**13 メンバーを持つクラス欠陥**であり、最悪は `REPLICA_IDENTITY` = `nothing` です: そのまま進めると**本番ソースに書き込み障害を装填**します(そのテーブルの全 UPDATE/DELETE が publisher でエラー)。ツールの唯一の別のバックストップは、古い identity インデックス、パーティションのリーフ、そしてコネクター autocreate 経路の全体を見落とします。

  現在ゲートは**拒否リスト**です: すべての `required` FAIL がブロックし、文書化された例外は 1 つ(`TARGET_SCHEMA_READY` — その改善手順は画面外の Schema Conversion を指し、Deploy カードはその DDL を適用する Full Load と MSK 作成が重なるよう意図的に Prerequisites の隣にあります)。許可リストは**静かに**失敗し、拒否リストは**騒がしく**失敗します。監査により、過剰ブロックが偶然起きえないことも確認しました: CDC を止めるべきでない状態はすべて既に `required=False` と採点されており、そのフラグが「助言」を担っています。`TABLE_PRIMARY_KEY` は**意図的に例外ではありません** — 自身の改善手順が CDC を指し、シンクはキーの無いテーブルの全レコードを DLQ に送り、パネルは既にそれについて "CDC: Blocked" を描画しながら両ボタンは有効でした。現在はテストが**すべてのチェック ID をゲートに通す**ので、次のブロックするチェックは記憶ではなく存在によって強制されます。無効化されたボタンのツールチップも、失敗したチェック・テーブル・改善手順を名前で述べます。

### 変更

- **CDC 削除の所要時間見積もりがエンジンを認識し、1 か所から来るようになりました。** 従来は UI・ドキュメントの**8 か所**にそれぞれ書かれ、同じ操作について値が食い違っており(「~15–25 分」「最大 ~20 分」「~15–45 分」「~45 分」)、そのすべてが**エンジン非依存**でした — いずれも待ち時間の原因を in-VPC オフセットシーダー Lambda のネットワークインターフェースに帰していました。その Lambda は **PostgreSQL スタックには存在しえません**: CloudFormation の条件が `IsMySqlSource` **かつ** `SeedMode=Lambda` を要求し、PostgreSQL は external-seed 経路に固定されます。テンプレート自身の計測記録では Lambda の ENI 回収が **18 分 30 秒**、MSK Serverless は **93 秒**、他のリソースは 1 分未満です — その結果、20 分と案内された場所で実際の PostgreSQL teardown は **2 分 07 秒**で完了しました。現在、見積もりは `cdc_teardown_estimate()` から得られ、スタックに実際にその Lambda があるかで決まり(external-seed で配備された MySQL スタックも短い値になります)、理由の説明は ENI が実在するときのみそれを指し、UI のどこにもハードコードされた見積もりが入らないようテストが禁止します。
- 削除タイルの「後で CDC を再デプロイすると ~45 分」という文言も同じドリフトで古くなっていました — インフラ作成は ~5 分 + Start CDC のパスです。

## v0.1.516

### 修正

- **リキーされたテーブルの DELETE が PostgreSQL ソースで静かに失われ、前提チェックはソースを「準備完了」と報告していました。** Aurora PostgreSQL 17.7 で実測: 削除した `orders` の 1 行が DSQL ターゲットに残り — エラーも DLQ 記録もログもなく — 同じトランザクションで削除された子 `order_items` の行は正しく伝播しました。**その対比こそが診断です。** Schema Conversion のテーブル単位 **Composite key** オプションがターゲット主キーに高カーディナリティ列を前置すると(DSQL のホットパーティション対策)、コネクターはそのターゲットキーでキーイングされます(`message.key.columns=ecommerce\.orders:user_id,id`)。`REPLICA IDENTITY DEFAULT` では PostgreSQL は DELETE の before イメージを**ソース**主キー `(id)` に限定するため `user_id` が NULL で届き、シンクは `WHERE "user_id" = NULL AND "id" = ?` を生成し、三値論理で何も一致せず DELETE は 0 行に適用されます。INSERT と UPDATE は影響を受けません(after イメージが全列を持ちます)。MySQL は到達不能です — そこでは `binlog_row_image=FULL` が**ブロックする必須**前提チェックです。

  ツールは既に identity を自ら広げていました — ただし **Full Load がレプリケーションスロットをプロビジョニングする経路でのみ**です。**Full load only を終えて CDC へ続ける場合**(v0.1.510 が意図的に開いた経路)、CDC-only 開始、プロビジョニング後の identity リセット、そして**パーティションテーブル**(親への `ALTER TABLE` は既存パーティションに伝播しないのに PostgreSQL は**リーフ**の identity をログします)はいずれも identity が DEFAULT のままストリーミングに到達します。それらの経路の唯一のガードは "The tool sets REPLICA IDENTITY FULL on them during Full Load" と書かれた**非ブロッキング**の注記であり — したがって Full Load を**実際に実行した**オペレーターは処理済みだと合理的に結論しました。

  現在は必須前提チェック `REPLICA_IDENTITY_COVERS_KEY` がソースの実際の `relreplident` を読み、実行すべき正確な文(`ALTER TABLE … REPLICA IDENTITY FULL`)とともにテーブル単位で開始をブロックします。欠けている列を名指しし、**DEFAULT では不十分**だと明示します — identity が設定されているかだけを問い DEFAULT を正しく受け入れる既存の REPLICA_IDENTITY チェックとは**意図的に分離**しました。親ではなくパーティション**リーフ**を採点するので、ツール自身の ALTER では直せないケースも覆い、広げが実行されたと信じる代わりにカタログを検証するので、すべての経路が同じゲートを通ります。リキーされていないテーブル、またはソース主キーを単に並べ替えただけの場合は何も出力しません。
- **シンクが適用できない削除を受け入れなくなりました(シンクプラグイン v42)。** キーに NULL 成分がある場合は拒否します — 他の使用不能レコードと同様に DLQ へ送り、該当列と実行すべき `ALTER TABLE` をメッセージに含めます — 静かに 0 行を削除する代わりに。影響行数はそもそも検査されていなかったため、レコードは確認済みとされオフセットがコミットされ、`DeletesApplied` はむしろ増加して、モニターでは削除が流れているのに実際には何も削除されていませんでした。トゥームストーンも同様にガードします。**この半分は既存の cdc スタックに Delete + Deploy CDC infrastructure が必要です**(Start CDC だけではプラグインは再登録されません)。それまでは上記の前提チェックがその環境を守ります。

### 変更

- **リキーされたテーブルの leading キー列は、アプリケーションが決して UPDATE しない列でなければならず、ピッカーが実際のコストまで述べるようになりました。** 従来の文言は "'<col>' must be immutable (DSQL keys cannot change after creation)" でしたが — これは ALTER に関する**ターゲット側の規則**として読まれ、本当に重要なコストが見えていませんでした。Debezium はキー列の変更を**旧キーの DELETE + 新キーの INSERT** として複製します。2 つのレコードはキーが異なるため**別のトピックパーティション・別のシンクタスク**へ行き、その間に順序保証はなく、両方のキー形式が共存する間は**元の主キーに対する UNIQUE インデックス**が INSERT を拒否します(SQLSTATE 23505)。シンクは 23505 を恒久エラーとして扱うため、INSERT はオフセットがコミットされたまま DLQ へ送られ、その後 DELETE が届くと**行がターゲットから消えます**。これは**両方のソースエンジン**に該当し、どのソース設定でも防げません — `REPLICA IDENTITY FULL` も役に立ちません — したがって唯一の防御は行の生涯にわたり値が固定された列を選ぶことであり、通知が例とともにそれを述べます。
- **SQLSTATE 23505 が匿名の poison row ではなく分類されて表示されます。** 独自の種類(`unique-conflict`)を持ち、ソースのスキーマ変更ではないため "source schema change" バナーからは除外されます。ラベルは**原因を断定しません** — どの unique インデックスでも 23505 は発生し、外部由来の重複も含むため — 代わりに本文が、分類されない DLQ エントリでは言えないことを述べます: **行がターゲットから欠落している可能性**と、何を確認すべきか。
- **Validation が機能しえない復旧策を提示しなくなりました。** ターゲットにあってソースに無い行 — DELETE が適用されなかった署名 — が非隔離の分岐ひとつに落ち、「Re-run Full Load + CDC to backfill the gap … Full Load は冪等(INSERT ... ON CONFLICT)なので **missing 行だけを埋めます**」という案内を受けていました。まさにその理由で**余分な行は消せません**: そのまま従えばフルリロードを経て同一の不一致に到達します。現在は余分な行に専用の案内が出ます — 件数、リロードで解消しない理由、有力な原因(ソースの REPLICA IDENTITY が DEFAULT のリキーされたテーブル、リキーされた leading キー列の UPDATE)、そして実際に効く対処(Full Load を再実行し、そのテーブルを **DROP** を選ぶ)。missing 行の分岐と恒久隔離の分岐は変更ありません。
- CDC カードのリキー注記が警告になり、ツールが処理済みだという含みを排除しました: 広げは**その実行がスロットもプロビジョニングする場合にのみ** Full Load 中に起きると明示し、ソースを実際に検証する前提チェックを指します。

## v0.1.515

### 修正

- **PostgreSQL の再スナップショット開始が `snapshot.mode=initial` + `publication.autocreate.mode=disabled` で構成されうる状態で、この組み合わせはコネクターを確定的に殺します。** `initial` は「Debezium が自身のスロットを作成してスナップショットする」意味でパブリケーションを必要とし、`disabled` は「Debezium はパブリケーションを作成できない」意味です。Aurora PostgreSQL 17.7 で実測: Debezium ソースタスクが最初の接触で `Publication autocreation is disabled, please create one and restart the connector` により死亡(デプロイ開始から 13 分)、その後 CloudFormation が cdc スタック全体をロールバックし、**6 分前に RUNNING に達していた sink コネクターまで破棄**しました。コネクター 2 つ(各 2 MCU)と MSK Serverless を約 14 分課金して、得られたのはロールバックだけです。

  2 つの値は**独立したセッション状態**で、「常に両方を設定する」という規律だけで一致が保たれていました — その規律は既に 3 つの呼び出し箇所に書き込まれていたにもかかわらず守られませんでした。スナップショット側だけを設定する書き手が 2 つありました: CDC カードの Automatic/Manual ラジオと、セッション復元(autocreate フラグはそもそも永続化されておらず、アプリ再起動やタブ再オープンで静かに "disabled" に戻ります — さらにその時点では 2 つの救済策も消えます。脱出ボタンと 2 経路の分岐は前提チェックが失敗中のときにしか描画されないためです)。コネクター設定の呼び出し箇所 3 つのうち 2 つはこの値を**まったく渡しておらず**、設定**プレビューが実際のデプロイと食い違う**ことがありました。

  書き手ごとではなく**構造的に**修正しました: `publication.autocreate.mode` はもはやどこでもパラメーターではありません。スナップショットモードから**導出**されます(`pg_publication_autocreate_mode`: `initial` → `filtered`、`never` → `disabled`)。独立した状態は削除し、テストが到達可能なすべての (ウォーターマーク, 開始モード) 入力を列挙して、致命的な組み合わせ — およびその鏡像である `never` + `filtered`(要求されていないソース書き込みで、これも到達可能でした) — が**表現不可能**であることを断言します。
- **まさにこの組み合わせを捕まえるために存在するゲートが、構造的にそれを見られませんでした。** `pg_replication_objects_blocker` の `connector_autocreates_publication` は自ら「コネクターの実際の設定のミラー」と文書化していますが、**開始モードから再導出した**値を渡されていました。したがって設定とは偶然しか一致しません: ゲートは "manual" を「autocreate する」と読み、設定は誰も設定していない別のフラグを読んでいました。すべての表面 — 前提チェックの採点、Deploy ダイアログ、Start ダイアログ、ワーカーのバックストップ — が通過させました。現在はすべてが、設定ビルダーが使う**同じ純粋関数**を通して実効スナップショットモードを読みます。
- **前提チェックの再採点が開始モードだけを見ており、2 番目のケースを誤採点していました。** "manual" は `snapshot.mode=initial` に至る 2 つの経路のうちの 1 つに過ぎません: ウォーターマークにスロットが無い CDC-only 開始もそこに至ります。存在しないスロットから再開するかのように採点され、コネクターが実際にこれから作るパブリケーションの不在で FAIL になりました — 隣の(いまや正しい)ゲートと画面が矛盾する状態でした。
- **アプリ内 CDC オフセットシードが作成直後の MSK クラスターで失敗し、誤った対象を指していました。** MSK Serverless クラスターは ACTIVE を報告し、ブートストラップエンドポイントも解決しますが、その時点でブローカーは SASL/IAM ハンドシェイクを完了していません。シードは kafka-python の 30 秒ブートストラップタイムアウトで**一度だけ**試行し、リトライがありませんでした: 実測では CREATE_COMPLETE の 62 秒後に失敗し、約 11 分後の同一のリトライが何も再設定せずに成功しました。メッセージは 3 つの静的前提(VPC 内、9098 インバウンド、データプレーン IAM)を列挙していたため、オペレーターはすべて既に正しいサブネット・セキュリティグループ・IAM を監査しました。現在は最初の Kafka 呼び出しの**前に**ブローカーを待ち(上限あり、最悪約 14 分、停止と見えないよう進捗ログを出力)、その待機を使い切った場合にのみそれらの前提に言及します — それだけ待った後なら warm-up ではなく**経路**が原因である可能性が高いと明示します。

### 変更

- **本リポジトリが記録していた Debezium に関する記述を訂正しました。** `publication.autocreate.mode=filtered` は既存のパブリケーションをそのままにし**ません**: 同梱プラグイン(debezium-connector-postgres-2.7.4)は FILTERED を特別扱いし、パブリケーションが既に存在する場合 `ALTER PUBLICATION <name> SET TABLE <table.include.list>` を発行します。実務上は限定的です — 名前は常にツール由来で、新しいテーブル一覧はちょうどキャプチャ対象なので、それを作成したのと同じ DB ユーザーで**ツール自身のパブリケーションをツール自身の意図どおりに**書き換えます — それでもソースへの書き込みであり、逆のことを書いたその注記は設計の根拠でした。その注記が正当化していた保守的な採点(テーブルを取りこぼした既存パブリケーションには再スナップショット経路を提案しない)は**意図的に維持**します。その ALTER をここでライブ検証していないからです。
- CDC 開始位置ラジオの古い注記が「使用可能なウォーターマークが無い場合 Automatic を無効化する」と述べていました。そのようなコードは存在したことがありません(dict から構築した Quasar ラジオにオプション単位の無効化はありません)。誘導はラベルとその下の通知が行います。

## v0.1.514

### 修正

- **「Re-snapshot every table」を選んでも Deploy ダイアログがその決定を無視し、継続が再び行き止まりになっていました。** その経路を選ぶと前提チェックが `Can proceed` に変わり、失敗行が推奨へ格下げされます — ところが次に Deploy CDC infrastructure が赤いパネルで遮断し、「the connector is configured with publication.autocreate.mode=disabled … the Debezium task would die immediately」と主張しました。この記述は**その経路については誤り**です(まさに**コネクターの DB ユーザー**がパブリケーションを作る経路です)。そのうえで「start the migration over as Full load + CDC」と案内し、オペレーターが下したばかりの選択を無意味にしていました。判定関数は最初から正しかったのです: v0.1.509 が Deploy ダイアログにこのゲートを付けた際、プローブを `[], None` で、`force_initial` を渡さずに呼んでいたため、**知らされていない決定**を空のテーブル一覧と存在しないウォーターマークに対して採点していました。呼び出し側ではなく**根本**で修正しました: 現在は 1 つの共有ゲートが 3 つの入力すべてを、コネクター設定ビルダー自身が使う関数(`_cdc_tables_for_config`、`_cdc_resume_signal`)から導出し、それらのオブジェクトでゲートする**すべての表面**(Deploy ダイアログ、Start ダイアログ、ワーカーのバックストップ)がそれを通ります。`pg_replication_objects_blocker` の契約は `build_pg_source_config` の 2 つの判断を**正確にミラーする**ことであり、ミラーが**一箇所**にあって初めて検証可能です: 同じ欠陥が**2 つ目の表面で再出荷されたのはこれで 2 度目**です(v0.1.507 が Start 経路を修正し、v0.1.509 が Deploy で復活させました)。現在はテストが **AST で**、他のどの関数も生のプローブを**参照すらしない**ことを断言します — 呼び出し構文ではなく**参照**を数えるのは意図的です: このバグはプローブを `run.io_bound` に**値として**渡していたため、呼び出し文字列の検索では見えませんでした。
- **Start ダイアログがパブリケーションのカバレッジを、キャプチャ対象ではなくソースの全テーブルに対して採点していました。** 上記の統合作業中に発見しました: インベントリ全体を渡していたため、このマイグレーションが複製するテーブルを正確に含むパブリケーションでも、同じ DB 内の**無関係な隣のテーブル**が原因でカバレッジ不足として報告されえました。

### 変更

- **前提チェック結果テーブルのセルが折り返され、最も長い改善手順が読めるようになりました。** 「Detail / remediation」は圧倒的に最も広い列で(PostgreSQL のレプリケーションオブジェクト検査の失敗は detail + remediation で約 800 文字)、Quasar の QTable は指示しない限り全セルを**1 行**に保ちます(`q-table--no-wrap` を付与し、これが各セルに `white-space: nowrap` を伝えます)。実ブラウザで 1304px のカードで計測: セル幅 4656px、`.q-table__middle` が横スクロール(scrollWidth 5082) — そのため行は "The connector does n…" と切れ、残りは横スクロールバーの裏にありました。オペレーターが最も必要とする案内が最も見えなかったのです。折り返し後はセル 1092px、横スクロールバー無し、行の高さは 48px → 112px です: 高さはページをスクロールできるので、隠れた改善手順と引き換えるに足るコストです。v0.1.505 が per-table ステータスカードに施したのと同じ修正で、デザインシステムに**2 つの仕組みとそれぞれの適用基準**を記録しました。
- **Deploy ダイアログの MSK シード注記が 1 行になりました。** 3 文のうち 2 文は設計上の根拠でした — タスクのサブネットではなく VPC 範囲全体を許可する理由、そしてアプリがクラスター上でできることは依然 `kafka-cluster` IAM で制限されること。どちらも真ですが**判断材料ではなく**、課金される確認ダイアログを正当化で埋めると、**実際に判断に使うパネル**(コスト見積とネットワーク計画)が見つけにくくなります。現在は範囲・VPC・ポート・目的だけを述べます。

## v0.1.513

### 変更

- **CDC 前提チェック下のガイダンスが、1 つの問題を 4 重に言う代わりに 1 つの決定ブロックになりました。** PostgreSQL の「Full load only → CDC only」継続では、チェックの下に 7 つが縦に積まれ、**パブリケーションが無い**という単一の事実が下に降りる途中で **4 つ**の異なる重大度を帯びていました — 赤い `Blocked` バッジ、Source Configuration の赤い "1 failed" バッジ、アンバーの「ギャップ無しのハンドオフはもう不可能」通知、赤い "Resolve the failed prerequisite(s)" の行。その間に青い情報パネル 2 枚が挟まっており、「これは深刻なのか、読み物なのか」に答えがありませんでした。さらに、**選択肢が 2 つである**という点に到達するまで散文 11 行ほどを読む必要がありました。現在は 1 つのアンバーボックスが状況を**一度だけ**述べ、2 つの経路を**そのボックスの中に対等に**収めます — それぞれが自分のボタンと「何を残すか」の 1 行要約を持ち、コストと仕組みは "What this does, and what it costs" の下に折り畳まれるので、導出が必要な人だけがそれを読みます。(本リポジトリはこの失敗様式を既に一度記録していました — `stale_error_notice` の「3 つの判定が同時にあり、どれが真かユーザーには分からない」。)
- **推奨経路が、指示文ではなくツールが実行するボタンになりました。** 従来は「上でマイグレーションタイプを変えて Full Load をもう一度実行してください」とだけ書かれており、画面上で**唯一**クリックできるアクションは明示的に推奨し**ない**経路に付いていました — 視覚的な誘導と述べられた助言が逆を向いていたのです。現在は "Start over as Full load + CDC" が**主ボタン**です: マイグレーションタイプを切り替え、新しいタイプの前提チェック(読み取り専用・数秒)を再実行し、Full Load を開きます。遷移は**再採点されたレポートが実際に進行可能なときだけ**行います — ブロックの理由は、オペレーターが離れることになるそのパネル上にあるからです。
- **実行ガードの行が、自分の解決策の下で判定を言い直しません。** 読む順序が逆転しており(「こう直してください」→「直す必要があります」)、既に判定を担っている 2 つのバッジと重複していました。経路の選択が画面にあるときは、空になった主アクション枠の意味だけを述べます: "Pick one of the two routes above to continue."
- **ブロックされた前提チェックが、何をブロックしているのか名前を言います。** Full Load、課金される約 5 分の CDC インフラデプロイ、Start CDC のすべてが「run」しうる画面で "before running" は曖昧でした。現在は CDC では "before deploying the CDC infrastructure or starting CDC"(その失敗が最初に止めるもの、かつ**費用がかかる**ものがデプロイだからです)、ロードでは "before running the Full Load" と読めます。
- **「Full load only」タイルが、PostgreSQL ソースがこの選択で何を諦めるのかを開示します。** v0.1.511 はこれを反対側から扱いました(「Full load + CDC」タイルに CDC フェーズは後から開始できると明記)が、安価で追加インフラ不要のこのタイルだけを読むオペレーターには、これが**ギャップ無しの CDC ハンドオフを恒久的に手放す唯一の選択**であることを知る手立てが依然ありませんでした — 報告者はまさにその理由でこれを選びました。現在はタイル自身が、決定が行われるその場所でそう述べます: ロード中に WAL を保持するものは無く、レプリケーションスロットは過去の位置に作れないため、後から CDC を追加するには全テーブルの再スナップショット、または「Full load + CDC」でのやり直しが必要です。MySQL は影響を受けません — CDC-only の開始はウォーターマークの binlog 座標をコネクターに与えるので、binlog が保持されている限りハンドオフはギャップ無しのままです。

### 修正

- **前提チェックパネルの再スナップショット経路が決定を半分しか記録せず、ジョブが課金後に死んでいました。** その経路の文言は、コネクターがこのロードに無かったパブリケーションを作ると約束しますが、ボタン(v0.1.510)は開始モード("manual"、すなわち `snapshot.mode=initial`)だけを記録し、`publication.autocreate.mode=filtered` は**記録していませんでした**。半分の決定がすべてのゲートを開けました: 再採点されたチェックが通り、課金される約 5 分のインフラデプロイが許可され、Start CDC ダイアログ(自身のプローブが `force_initial` をミラーするため異議を唱えません)がコネクター 2 つを作成し、その後 Debezium タスクが "Publication autocreation is disabled" で死にました。Start CDC ダイアログの同じ回避手段は**常に両方のノブ**を設定していました — こちらも同様になりました。推奨経路はさらに両方を**クリア**するため、再スナップショットを選んだ後に考えを変えたオペレーターが `snapshot.mode=initial` + `autocreate=filtered` を、**スナップショット地点でツールが作ったスロットからストリーミングすることが全目的であるその実行**に持ち込むことはありません。

## v0.1.512

### 修正

- **復元されたセッションが PostgreSQL ソースに対して MySQL のスキーマコンバーターを構築していました。** Data Migration 画面のエンジン読み取り 2 か所が、ソースエンジンを `source_config` から MySQL フォールバック付きで取得していましたが、**復元されたセッション**（再接続、タスク置換）はエンジンを `source_config` **無しで**記録します — つまり、まさに**再接続したオペレーターに対してだけ**フォールバックしており、それが見過ごされていた理由です。計測された帰結: PostgreSQL の `timestamp` が `TIMESTAMP` ではなく `TIMESTAMPTZ` に変換され（タイムゾーンの意味が変わります）、`bit(1)` が `SMALLINT` になり、PostgreSQL の変換警告が**すべて失われます** — 配列・range の「Aurora DSQL 非対応」注記や 1 MiB の値上限の警告を含めて。

  本リリースで**動作は変わりません**。それは仮定ではなく確認しました: これらの呼び出し箇所が実際に消費する 2 つの値 — CDC の複合リキー列と外部キーの所有権、そして recreate 開示のためのターゲット主キー — は、`bytea` キー・キー無し・複合キー・外部キーを持つテーブルを含む **9 通りの主キー形状すべて**で両コンバーターにおいて同一でした。それでも修正する価値があるのは、その一致が**偶然**だからです: エンジンの差がリキーの判断に届いた瞬間、CDC のレコードキーが誤り、シンクが**誤った列で upsert** します — 静かに。現在は両方の読み取りが、他のすべての PostgreSQL 対応箇所と同様に `session_source_type` を使い、異なる理由で正しい 2 つの規則ではなく、**すべてのエンジン読み取りに 1 つの規則**が適用されます。

## v0.1.511

### 変更

- **継続のガイダンスが、再スナップショットではなく「Full load + CDC でやり直す」を先に推奨します。** どちらの経路もソーステーブルを全て読み直すため、**再読み取りは違いではありません**。ただしロードをやり直すと (a) ストリーミングパイプラインではなくツールのバルクローダーを使い、(b) ロードの**前に**レプリケーションスロットを作るのでスナップショット地点以降がすべてストリーミングされ、(c) 各ターゲットテーブルを先に **DROP** できます — これが最初のロード以降にソースで削除された行を消す**唯一の**方法です。再スナップショット経路はそれらの行をターゲットに永久に残します。同じコストで結果が厳密に良いため、そちらを推奨に上げ、再スナップショットは「ロードのやり直しが受け入れられない場合」の第 2 候補としました。
- **「CDC only」タイルが、PostgreSQL では不可能な 2 つを約束しなくなりました。** 従来の文言は "start from a prior watermark or an external start position" でしたが、前者はそのウォーターマークが Full-load-+-CDC が作った**スロットを持つ場合のみ**真であり、後者は**そもそも存在しません** — `_cdc_resume_signal` は PostgreSQL ではオペレーターの開始 override を**破棄**します。Debezium PostgreSQL はレプリケーションスロットのコミット位置からのみ再開し、任意の WAL LSN を開始点として指定できないためです。タイルを**無効化しなかったのは意図的**です: 以前の実行がスロットを記録していれば CDC-only は有効かつギャップ無しであり、ウォーターマークを含むジョブ状態は永続化され起動時に再読み込みされるため**後のセッションからも見えます** — そして無効化すれば再スナップショットによる継続も失われます。「Full load + CDC」タイルには、それだけが提供するものを明記しました: スロットはロード前に作られ、CDC フェーズは後から開始できます。この文言は Data Migration ステップの**バナーとしても再描画**されるため、誤った節はタイルではなくそのステップの**すべての画面の上**に出ていました。

### 修正

- **タイルを「Full load + CDC」に切り替えた後に CDC インフラをデプロイしても、ロードがプロビジョニングしていないクラスターに課金されなくなりました。** ロードが完了した Full-load-only の後にタイプを切り替えると、存在の前提条件が SKIP に再採点され（detail は「Full Load がこの実行で作成する」）、オブジェクトがまだ無いのにゲートが Deploy を開放していました。MSK Serverless が作成され、Start CDC が拒否しました。現在はコストゲートがタイルではなく**ウォーターマーク**を見ます — 新規の結合実行にはウォーターマークが無いので推奨フロー（ロード前のインフラデプロイ）はそのまま、ロードがプロビジョニングした実行はスロットを持ち、**スロット無しで完了したロード**こそが遮断すべき状態です。本リリースが推奨する経路にあった罠なので重要です。
- **復元されたセッションが PostgreSQL のオペレーターに MySQL のタイル意味論を表示していました。** マイグレーションタイプのセレクターがエンジンを `source_config` から MySQL フォールバック付きで読み、再接続されたセッションはエンジンを `source_config` **無しで**記録します — つまり上記のエンジン別文言のすべてが、**まさに再接続したオペレーターに対してだけ**無効化されていました。現在は他のすべての PostgreSQL 対応箇所と同様に `session_source_type` を使います。

## v0.1.510

### 修正

- **PostgreSQL の「Full load only」の後に CDC へ続けることがまったくできませんでした — ロスレスな経路が死んだ状態で出荷され、その後そこへ至るボタンが 2 つとも無効化されました。** v0.1.507 は「Re-snapshot every table instead」を追加し、パブリケーションの無い CDC-only 開始でもロスレスに進められるようにしましたが、Start-CDC のワーカーバックストップが何かを作成する直前に同じ blocker を呼び、その blocker が**意図に関係なく**パブリケーションの不在を拒否していました。そのためボタンが Start を有効化し、ジョブが "Start CDC blocked" で raise していました。続く v0.1.509 は失敗した前提条件で Deploy を（正しく）無効化し、再スナップショットの決定を記録できる唯一の場所はそのボタンの**背後にある**ダイアログでした — 経路が 1 つも残りませんでした。現在 blocker はコネクタの 2 つの意図を明示的に受け取り、`build_pg_source_config` をそのまま反映します: `publication.autocreate.mode=filtered` はパブリケーションの不在を、`snapshot.mode=initial` はスロットの不在を免除します。**存在するが**テーブルを取りこぼす、または publish リストを狭めたパブリケーションは引き続きブロックします — Debezium の `filtered` は既存のパブリケーションを変更しません。
- **未完了の Full Load のウォーターマークがギャップの無い再開地点として扱われ、ロードされなかったテーブルを黙って欠落させていました。** 誰も報告しておらず、この連鎖で最も深刻な欠陥です。ウォーターマークは**最初のテーブルがロードされる前に**付与されるため、FAILED や部分実行でも成功した実行とバイト単位で同一のウォーターマーク（同じ LSN、同じスロット名）が残り、CDC 開始経路のどこもジョブの status を読んでいませんでした。その結果 CDC 開始が `snapshot.mode=never` を選び、ロードされなかったテーブルはベースラインもバックフィルも得られず、ターゲットから**恒久的に欠落**しました。タイプを「CDC only」に切り替えると「失敗したテーブルを先に再試行してください」というヒントさえ消えます（そのサブステップが無くなるため）。現在は `DONE` でないジョブではスロットを抑制して全体の再スナップショット（ロスレス）へ回し、**自己修復**します — 再試行が元のウォーターマークを引き継ぐため、ロードが完了すればギャップの無い再開が戻ります。
- **無効化されたレプリケーションスロットが usable と採点され**、回復可能な再スナップショットが死んだ Debezium タスクに変わっていました。現在は両方のプローブが `wal_status='lost'` を拒否します。PostgreSQL 16.15 でライブ確認: `max_slot_wal_keep_size=0` と十分な変更でスロットが `wal_status=lost` に達する間、ソースはコミットを続けました — つまり超過したスロットは**無効化された選択肢**であり、ソースの障害ではありません。

### 追加

- **継続の手段が、失敗した前提条件の行の隣で提示されます** — 無効化されたボタンの背後のダイアログではなく。「Re-snapshot every table」が決定を記録し、（読み取り専用・数秒の）チェックを再実行するため、**1 つの再採点されたレポートがすべてのゲートを一度に**解除します。有効な主ボタンの隣に赤い FAIL が残りません。再スナップショットが実際に修復する失敗にのみ提示し、メッセージ文字列の一致ではなく明示的なフラグで判別します。文言は実際のコストを 2 つとも開示します: ソーステーブルを再度読むこと、そしてロードと CDC 開始の間に**削除された**行はスナップショットにもストリームにも無いためターゲットに残り、Validation が extra row として報告すること。

これで PostgreSQL でも「Full Load を終えてから CDC へ続ける」が 2 つの経路で機能し、その違いは発見するものではなく**明示**されます。再読み取り無しのギャップ無しはロードの**前に**決める必要があり — 論理レプリケーションスロットは過去の位置に作成も巻き戻しもできません — ツールはその決定をすでに「Full load + CDC」タイプとして実装しており、その CDC フェーズは後から開始できます。Full-load-only の実行後に残るロスレスな経路は再スナップショットです。MySQL はすべてのモードで影響を受けません（binlog は消費者無しで履歴を保持）。

## v0.1.509

### 修正

- **「Deploy CDC infrastructure」が失敗した CDC 前提条件を無視し、誰も使えないクラスターの課金が始まっていました。** v0.1.508 で追加した行（"CDC's publication and replication slot exist on the source"）は `required` で `can_proceed=False` にし、その対処文自体が "Fix this BEFORE deploying the CDC infrastructure — MSK Serverless and both connectors are billed from creation" と述べています。しかしデプロイのゲートが見ていたのは 2 つだけ — レポートの存在と、エンジンの変更ストリームチェックの合格。そのため対処文が指すボタンは有効なままでした: MSK Serverless クラスターが作成されて課金が始まり（毎時約 $1.4〜2.0）、v0.1.507 以降正しくゲートされている Start CDC が拒否して、決して使えないクラスターだけが残りました。現在はゲートがその行の FAIL もブロックします — 変更ストリームチェックと**同格**として。どちらも「このソースではストリーミングがまったく成立しない」を意味し、どちらも費用を払う前に分かっていなければなりません。

  `can_proceed` 全体にはあえて**広げていません**。それでは Full Load ガードが既に担当しているテーブル単位の失敗まで取り込んでしまいます。代わりにその行の**採点**が線を引いており、その設計はすでに正しかったのです: **スロット**の欠落は WARN（その開始は再スナップショットするため、正確性ではなく再読み取りのコスト）、読み取れなかった事実は INFO、そしてオブジェクトが無いのが正常な「Full load + CDC」では行全体が SKIP。5 つの状態すべてを実行し、ゲートがちょうど 1 つでのみ発動することを確認しました。
- **無効化されたボタンが解決の道筋を示します。** ツールチップと通知が、失敗した行の detail と remediation をそのまま含むため、**Re-snapshot every table instead** がどこにあるかを含む経路が、前提条件の表に戻らずに見えます。チェックが実行済みでそのうち 1 つが失敗した後は、通知の見出しも「Run the CDC prerequisite checks first」と言わなくなります。

## v0.1.508

### 追加

- **CDC のパブリケーションとレプリケーションスロットが実際に存在するかを見る前提条件の行。** 「Source user can create the CDC publication」は**権限**を確認するため、オブジェクトが無くても緑で通過していました — これが「前提条件は緑なのに確定的にデプロイが失敗する」の原因です。両者は別の問いで対処も異なります（権限付与 vs. ロード実行／再スナップショット）。現在は並んだ別の行です。存在だけでなく**カバレッジも採点**します: 選択テーブルを取りこぼしたパブリケーション、INSERT/UPDATE/DELETE を狭めたパブリケーションは **FAIL** — いずれもコネクタが RUNNING のまま、該当テーブルまたは該当変更種別を一切複製しない状態になります。**スロット**の欠落は WARN です。その開始は再スナップショットするため、正確性ではなく再読み取りのコストだけが生じます。読み取れなかった事実は UNKNOWN のままで、何もゲートしません。

  この行はマイグレーションタイプではなく、**プロビジョニングを行う当人の判定**でゲートします: 「Full load + CDC」ではオブジェクトが**無いのが正常**（Full Load が作ります）なので、そのモードでは SKIP となり、ギャップの無い唯一の経路を決してブロックしません。

### 変更

- **「CDC only」の実行でソースにストリーミングする対象が無い場合、CDC インフラのデプロイを拒否します** — 約 5 分の課金対象 MSK Serverless 作成の**後**ではなく**前**に。意図的に非対称です: 「Full load + CDC」はそのままにします。ロードの前にインフラをデプロイするのはツール自身が推奨する流れであり、その時点でオブジェクトが無いのは正常だからです。誰も行き詰まりません — Start 側のチェックはこの判定を記憶せず**再度問い合わせる**ので、その間にプロビジョニングすれば単に解除されます。
- **Full-load-only の PostgreSQL 実行が、ツール自身の声で壊れた経路を推奨しなくなりました。** ロード後の案内は「CDC only」に設定するよう促し、「この Full Load のウォーターマークから既にロード済みのターゲットへストリーミング（再スナップショット無し）」と述べていましたが、PostgreSQL では**両方とも誤り**で、しかもワンクリックのジャンプリンクまで提供していました。現在はスロットが作られていないこと、ギャップの無いハンドオフにはスロットがロードの**前に**存在する必要があること、そして誠実な 2 つの経路のコストを説明します。MySQL の文言は変更なく、依然として正しいままです。
- **「CDC only」タイルが、パブリケーションを用意してくれるかのように示唆しなくなりました。** PostgreSQL の要件は、パブリケーションとスロットが**既に存在している必要があり**このモードは作らないと述べ、「Full load + CDC」タイルはスナップショット地点でツールが作ると述べます。Full-load-only の前提条件**プレビュー**にも記載しました — そのレポートが、ギャップの無い選択が可能な最後の瞬間です。
- **FAILED コネクタのトラブルシューティング行が CloudWatch のロググループ名を示します** — UI のどこにもレンダリングされていなかったリンクを約束する代わりに。
- README と cdc-stack テンプレートが、ギャップの無いハンドオフをソース非依存に説明しなくなりました。仕組みはエンジンごとに異なり、ソース非依存の文言が誤っていたのはまさに PostgreSQL 側です。

## v0.1.507

### 修正

- **PostgreSQL で「Full load only」の後に「CDC only」を開始すると Debezium タスクが即死し、しかもツールは先にインフラの費用を払わせていました。** CDC のパブリケーションとレプリケーションスロットを作るのは 1 つだけ — Full Load のプロビジョニング段階 — で、しかもその実行が CDC 計画の一部である場合のみです。Full-load-only の実行はどちらも作らないため、コネクタは存在しないオブジェクトを指してデプロイされ、ソースタスクが "Publication autocreation is disabled" で死んでいました。ツールはこれを検出していましたが**警告のみ**だったため、課金対象の MSK Serverless クラスターと 2 つのコネクタが先に作成されていました。現在は Start CDC がソースを**問い合わせ**（権限不要のカタログ読み取り）、支出の前にブロックします — Start ダイアログで、さらに何かを作成する直前のワーカースレッドでもう一度。2 番目のチェックは、ダイアログなしでジョブを投入する「Retry CDC」をカバーします。「カタログが無いと言った」ときにのみ閉じ、「問い合わせられなかった」ときには閉じません。
- **その背後にあった、より悪質で静かなバグ: ツールは自分が作ったことのないレプリケーションスロットからの再開を設定していました。** `snapshot.mode` をウォーターマークの WAL LSN **のみ**から選んでおり、Full-load-only のウォーターマークは LSN を持ちスロットを持ちません — つまり CDC-only の開始が `snapshot.mode=never`、すなわち位置不明のスロットからの再開として構成されていました。今日の派手なタスク死だけがそれを防いでいました: もしオブジェクトが存在していたら（手動作成、または以前のセッションの残存）コネクタは起動し、ロード以降のすべての変更を黙って飛ばしていたはずで、既定の ROW_COUNT 検証ではそれを検出できません。現在は座標ではなく**記録されたスロット**からモードを選びます。記録されたスロットが無ければ `initial` です。
- **開始位置カードが、存在しないスロットでギャップ無しを約束していました。** UI でも同じ根本原因 — LSN のみを検査していたため、Full-load-only のウォーターマークが "Automatic -- gapless from the replication slot (recommended)"、緑の Ready バッジ、緑のチェック "Start point set" を表示していました。現在は記録されたスロットも要求します。（すぐ隣に既に記録されている MySQL の GTID-only の事後分析と同じ形のバグです。）
- **PostgreSQL のコネクタ障害を CloudWatch 任せにせず診断します。** 既存のログシグネチャはすべて MySQL/MSK 系だったため、PostgreSQL のタスク死は内容の無い "<connector> entered FAILED state." だけを出し、オペレーターは MSK Connect のロググループを自分で開く必要がありました。PostgreSQL のシグネチャを 2 つ追加し、FAILED だけでなく**タイムアウト**でもワーカーログを参照します — MSK Connect はタスクレベルの状態も最後のタスク例外も公開しないため、起動時に唯一のタスクが死んだコネクタは、そうでなければ予算が尽きるまで CREATING に留まり、原因はツールのどこにも見えません。

### 変更

- **オブジェクトが無い場合、ブロックは行き止まりではなくワンクリックの出口を提示します。** 「Re-snapshot every table instead」を押すと、Debezium が自分のスロットを作成し、選択されたテーブルをスナップショットしてからそのスロットからストリーミングします — スナップショットとストリームの間に窓が無いので失われるものが無く、ターゲットへのロードは冪等なので行を再読み取りしても安全です。パブリケーションも無い場合は、**コネクタ**のデータベースユーザーがキャプチャ対象のテーブルだけを含むパブリケーションを作成します。ツール自身は依然としてソースに書き込みません。コストはソーステーブルを再度読むことです。

  「ギャップを受け入れて今からストリーミングする」オプションは**意図的にありません**。窓は Full Load の**開始**から開くため、ロード全体とすべての検討時間を含み、ツールは何行がどのテーブルで影響を受けるかを伝えられず、既定の検証モードはその結果を clean と認定します。評価できない同意は同意ではなく、ただのクリックです。

PostgreSQL ソースでのギャップ無しは、ロードの**前**に行う決定です。「Full load + CDC」はスナップショット地点にスロットを作るため、ギャップも再読み取りもありません。Full-load-only の実行後はその選択肢が失われます — 論理レプリケーションスロットは過去の位置に作成することも巻き戻すこともできません（PostgreSQL 16・18 で実測: 関数に LSN 引数が無く、CREATE_REPLICATION_SLOT は拒否し、slot_advance は前進のみ、START_REPLICATION は黙ってクランプします） — したがって残るギャップ無しの経路は再スナップショットです。MySQL はすべてのモードで影響を受けません。binlog は消費者無しで履歴を保持するため、プロビジョニングが不要です。

## v0.1.506

### 修正

- **PostgreSQL の「Deploy CDC infrastructure」ログに、MySQL のアーティファクトが重要であるかのように表示されなくなりました。** アップロード段階がすべてのデプロイで同梱 4 アーティファクトをすべて送っていたため、PostgreSQL の実行でもログが `cdc-plugins/debezium-mysql-plugin.zip: already up to date` と `offset-seeder-lambda.zip` で始まっていました。どちらも PostgreSQL の cdc-stack は参照できません（`DebeziumSourcePlugin` は `IsMySqlSource` 条件付き、`DeploySeederFunction` は `IsMySqlSource` を AND しています）。現在この段階はエンジンを認識します — PostgreSQL デプロイは PostgreSQL ソースプラグインと共通の DSQL シンクを、MySQL デプロイは MySQL ソースプラグイン・シンク・オフセットシーダー Lambda をアップロードし、何をアップロードしないのかとその理由を 1 行で述べます。副次的効果として、初回の PostgreSQL デプロイは使えない 31.3 MiB の MySQL プラグインを、初回の MySQL デプロイは 21.2 MiB の PostgreSQL プラグインを、もう転送しません。
- **アップロード結果は、実際にアップロードしたアーティファクトのみを名前として返します。** スキップされたオブジェクトのキーは空で返るため、cdc-stack のパラメータがバケットに存在しないオブジェクトを指すことがなくなりました。これが PostgreSQL スタックでテンプレートの `Fn::Equals [LambdaSeederS3Key, ""]` を真のまま保ち、パラメータのパッチ処理はエンジンを知る必要がありません。

エンジンは、デプロイがこれから送信する CloudFormation パラメータ（`EngineType`）から導出し、呼び出し側が渡すことはありません。そのためアップロードした集合が作成されるスタックと食い違うことはあり得ません。エンジンが不明な場合はすべてをアップロードする側に倒します — 推測を誤った場合の失敗形態が「ファイルの無いプラグイン」だからです。

## v0.1.505

### 修正

- **Per-table migration status テーブルに、カード内の水平スクロールバーが出なくなりました。** Quasar はすべてのテーブルヘッダーとセルに `white-space: nowrap` を設定するため、11 列のテーブルの複数単語ヘッダー（"Source rows (est.)"）と長い `schema.table` 名がテーブルをカードより広く固定し、内側の領域がスクロールし始めていました。現在はヘッダーとテーブル名の列が折り返せます。両方が必要でした — ヘッダーの折り返しを許可すると幅の大半を取り戻せますが、`nowrap` が有効なままでは名前列の `word-break` は何もしません（折り返しが禁じられている場所では改行機会を使えません）。その 1 点を欠くと、名前列は全幅に固定されたまま、試したすべての幅でスクロールバーが残りました。数値列は `nowrap` を維持します。桁区切りの数値にはそもそも改行機会が無く、分割されると読みにくいためです。アプリが実際にレンダリングする columns・rows・セルスロットを使って実ブラウザで計測しました: 1100px のカードで水平オーバーフロー 59px → 0、1000px で 159px → 0、850px で 309px → 0、どの幅でも切り詰められたセルはありません。おおよそ 820px より狭いカードでは数値列が折り返しでは縮められない下限に達し、そこではデータを隠すよりスクロールバーを出すほうを選びます。

## v0.1.504

### 修正

- **Fargate デプロイで PostgreSQL CDC が依然として開始できませんでした — アプリが自分の IP アドレスを誤って読んでいました。** v0.1.503 は、cdc-stack が MSK ポート 9098 で許可すべきネットワークを、UDP ソケットをリンクローカルアドレスへ `connect()` してカーネルがバインドしたアドレスを読み取ることで解決していました。`awsvpc` の ECS タスクではそれは**誤ったインターフェース**です — タスクには ECS メタデータ/認証情報エンドポイント用の別のリンクローカルインターフェースがあり、**そこで** on-link であることがまさにそれを選択させます。その結果アプリは ENI のプライベート IP ではなく `169.254.172.2` を報告しました。「不明」ではなく、**形式だけ正しい誤った答え**を返していたのです。その帰結は 1 つではなく 2 つの誤った拒否でした: デプロイダイアログが「このアプリのネットワークインターフェースが vpc-… に見つかりません」と表示してブロックする一方、同じダイアログの Network パネルはその VPC を正しく説明しており、Start CDC も**同様に**拒否しました — だからこそ `DSQL_MIGRATOR_CDC_HOST_SUBNET_CIDR` を設定しても回避できませんでした。つまり Fargate では PostgreSQL CDC を開始できるサポート構成が**存在しませんでした**。現在アプリは ECS 上で動作している場合は ECS タスクメタデータエンドポイントに自分の ENI アドレスを問い合わせ、さらに重要なことに、**VPC のネットワークインターフェースが持ち得ないアドレス**(リンクローカル・ループバック・マルチキャスト・予約)をそのまま使わず**拒否**します。不明な答えは正直に「不明」になりました。Start CDC はさらに、明示的に設定された `DSQL_MIGRATOR_CDC_HOST_SUBNET_CIDR` を自前のアドレス判定より優先します。その値を設定したオペレーターは、このホストのネットワークを保証しているからです。

### 変更

- **ネットワークが解決できない場合、デプロイをブロックせず警告し、どのステップが失敗したかを伝えます。** 4 つの異なる原因 — 自分のアドレスが不明、`ec2:DescribeNetworkInterfaces` の拒否やスロットリング、入力した VPC にそのアドレスを持つインターフェースが無い、アドレスが VPC の CIDR ブロック外 — がすべて**同一のメッセージ**を表示し、その唯一の助言(「このアプリが動作している VPC に CDC インフラをデプロイしてください」)は、すでにその VPC 内にあるアプリに対しては循環論法でした。現在はそれぞれが独自のメッセージと独自の対処方法を持ち、デプロイはブロックされません: cdc-stack の 9098 イングレスは既定が空の CIDR ルールなので、それ無しでデプロイし、後から cdc-stack の `ConnectorSecurityGroup` に TCP 9098 のインバウンドルールを追加するのは**機能する経路**です — 一方ブロックは経路をまったく残しませんでした。デプロイの**テンプレート自体**が MSK に到達できないと宣言している場合は、引き続きブロックします。セキュリティグループのルールでは、欠けている egress ルールやタスクロールのポリシーを作れないからです。
- **ネットワークの解決が黙して行われることは無くなりました。** `core/ec2_metadata.py` にはロガーが一切なく、3 か所で理由を飲み込んでいたため、この診断には使い捨ての Fargate タスクが必要でした。解決したアドレス、破棄したアドレス、失敗した AWS ルックアップをログに残します — 諦める場合は `WARNING` なので、デプロイ時の既定 `INFO` レベルでも見えます。

アプリコードのみの変更: 既存スタックはイメージ(`ContainerImageUri`)のみで、完全なテンプレート更新は不要です。

## v0.1.503

### 修正

- **Fargate デプロイでは PostgreSQL CDC をまったく開始できませんでした。** PostgreSQL の cdc-stack は常に `SeedMode=External` で作成されます。つまり MySQL が使う VPC 内シーダー Lambda ではなく**アプリ自身**が、MSK Serverless の IAM エンドポイント(ポート 9098)経由で CDC Kafka トピックを作成し開始オフセットをシードします。ところが Fargate のアプリスタックはそのどちらも与えていませんでした — タスクのセキュリティグループは明示的な egress リスト(443 + 5432)を宣言しており既定の allow-all を打ち消すため 9098 は送信元で拒否され、タスクロールにはデータプレーンの `kafka-cluster` 権限が一切ありませんでした。cdc-stack 側の対応する ingress 規則は既に存在していたものの一度も有効化されず、その条件となる `HostSubnetCidr` が EC2 ホストの user-data からのみ設定され、Fargate では構造的に空だったためです。利用者に見える症状は、**MSK Serverless クラスターが既に作成され課金が始まった後**の `KafkaTimeoutError` でした。現在はアプリスタックが `MskEgress` 規則(専用の `MskEgressCidr` パラメータ — `HttpsEgressCidr` を再利用しないのは意図的です。あちらは NAT/PrivateLink の範囲に絞るよう案内する値ですが、MSK のブートストラップは CDC VPC 内部に解決されます)と `cdc-external-seed` タスクロールポリシーを同梱し、アプリは自身のアドレスを含む **VPC CIDR ブロック**を cdc-stack の許可ネットワークとして登録します — タスクのサブネットではなく VPC ブロックである理由は、単一タスクがサブネットの**リスト**に配置され、置き換え時に別のサブネットへ着地し得るため、サブネット単位の規則では黙って古くなるからです。**既存の Fargate スタックは完全なテンプレート更新**(`--template-file deploy/cloudformation.yaml`)**が必要です** — イメージのみの `ContainerImageUri` 上書きでは不十分で、タスクロールの権限にコードによる代替はありません。MySQL はすべてのデプロイで変更なし、VPC 内 EC2 デプロイも影響を受けません。
- **シードできない CDC インフラのデプロイを、クラスターの費用を払う前に拒否します。** 以前は MSK Serverless を含む cdc-stack 全体を作成し(5〜20 分、課金対象)、その後で Start CDC が生の `KafkaTimeoutError` で失敗していました。現在はデプロイダイアログが支出の前にデプロイの能力とスタックが許可するネットワークを確認し、対処方法を明示して Deploy を無効化し、クリック時に再確認します(ダイアログを開いた時点で成功した EC2 describe が、その後スロットルされ得るため) — そのため失敗が確定した構成ではソースシークレットの upsert すら作成しません。この半分は純粋なアプリコードなので、**既にデプロイ済みのスタックでも即座に効きます**: テンプレート更新なしでも 20 分後ではなく数秒で拒否されます。Start CDC も同様に拒否します。従来の "Start PostgreSQL CDC from inside the VPC" 警告は削除しました — Fargate では事実と異なり(タスクは cdc-stack の VPC 内にあります。単に許可されておらず IAM が無かっただけです)、正しく整備されたスタックでも表示され、警告しただけで確定的な失敗へ進んでいました。エンジンには fail-open のバックストップを 1 つだけ残しています — シード時点で**確実な場合にのみ**拒否します(デプロイ済みスタックがこのホストの属さないネットワークを許可している場合)。これはローカル設定が何も語らない**採用(adopt)済みスタック**もカバーします。
- **CDC の `VpcId` をソースデータベースから導出し、不一致はデプロイ前に警告します。** VPC は、ツールがソースのセキュリティグループを読む際に使う**まさに同じ** `DescribeDBInstances` レスポンスから得られるため、追加の API 呼び出しも追加の IAM もありません。**空の場合にのみ**埋め — オペレーターが入力した値は決して上書きせず — 黙って置き換える代わりに出所も表示します。ソースの VPC ではない値を入力すると警告し(ブロックはしません: ピアリング、Transit Gateway、PrivateLink は正当です)、何を確認すべきかを伝えます — MSK デプロイの 20 分後に判明して片付けるべきスタックだけが残る、という事態の代わりに。全体を通して best-effort です: 非 RDS ホスト、クロスアカウントのエンドポイント、`rds:DescribeDBInstances` 権限の欠如では、推測せず空欄のまま沈黙します。

### セキュリティ

- 新しいタスクロールの `kafka-cluster` 権限は、シードの create/describe 権限よりも狭くスコープしています: `ReadData`/`WriteData` は `-debezium-source-offsets` トピック**のみ**に限定されます。シードが読み書きする唯一のトピックだからです。より広い `topic/<family>/*/*` の形では、ALB の背後で常時稼働するこのロールが、アカウント内の**すべての** cdc-stack の複製された行データ全体を読めてしまいます。コンシューマーグループのアクションは一切付与しません — シードは `consumer.assign()` を使い、どのグループにも参加しません。

## v0.1.502

### 変更

- **PostgreSQL ソースでは MySQL の binlog/GTID チェックを一切表示しなくなりました。** モード対称性の規則(弱いモードにあって強いモードに無いチェック id は見落としのように読める)を満たすため SKIP 行として残しており、v0.1.498 で文言を "Not applicable for this MODE"(「CDC では適用される」と読める)から "...for this source ENGINE" に修正しました。しかし対称性は**1 つのエンジンの 2 つのモード**についてのものであり、PostgreSQL の**両モードから**無くなった今も成立します。残っていたのは、PostgreSQL のオペレーターの画面上にある別エンジンの要件 — 適用され得ない 3 行が、適用される 9 行の隣に — でした。保持リスクの PostgreSQL 版は独自のチェック(`SLOT_WAL_RETENTION`)なので、失われるものはありません。MySQL は変更ありません。

## v0.1.501

### 修正

- **「Accept quarantined rows & continue」が 1 秒ほどで取り消され、進む道が無くなっていました。** Full Load パネルは "complete — with an accepted gap"、表は `Done · 3 dropped` を示す一方、サイドバーは Data Migration **Failed** で Validation はロックされたままでした。承諾は実際に適用されており — その後**ライブポーリングがジョブの状態をその上に書き戻していました**。ジョブは終局的に FAILED(行は実際に破棄された)であり、承諾は**セッション**に記録されたオペレーターの判断なので、ジョブの状態では表現できません。ポーリングは refresh ごとに再武装し `mapped` を無条件に書いていたため、判断は約 1 秒後に取り消され、`set_error` が "Migration failed" バナーを再記録し、この段階を読む Validation のゲートは閉じたままでした。行き止まりです — 再実行しても同じ行が再び隔離されるため、脱出手段は Start over だけでした。現在はポーリングが書き込みの**前に**承諾を反映し、不完全性が**隔離のみ**である場合にゲートするので、実際に再試行可能な失敗が古いフラグで通過することはありません。v0.1.350 からの不具合で、デプロイ済みのすべてのバージョンに存在します。

## v0.1.500

v0.1.499 の監査で判定が保留だった 6 件を、実際の PostgreSQL 16 で再検証して修正しました。すべてミューテーション検証済みです。

### 修正

- **空白パディングされた `CHAR(n)` キーのために、冪等な再開がテーブル全体を書き直していました。** PostgreSQL は `bpchar` を**出力時**にパディングしますが、MySQL の `CHAR` ソース値は**トリムされて**到着します(MySQL は取得時に末尾の空白を除去)。サーバーは bpchar を空白非依存で比較するため、自身の `WHERE (code) IN (%s)` は保存された行に**一致します** — ところが Python 側の集合比較は `'AB        '` と `'AB'` を見てキーが存在しないと判断しました。ライブ確認: verbatim 比較は存在する 2 つのキーの**どちらにも**一致しませんでした。現在は SELECT 自身が報告する型で正規化するため新しい配線は不要で、末尾の空白がデータである text/varchar のキーには手を付けません。
- **psycopg のクライアント側エラーを接続断のように再試行していました。** SQLSTATE なしの分岐が psycopg モジュール由来のすべてを一時的として扱っていましたが、psycopg は適合できない値やレンダリングできない文に対して SQLSTATE なしの `ProgrammingError`/`DataError` を出します。ツールのバグではなく**実際のソースデータ**から到達可能です: `0x00` バイトを含む MySQL TEXT 列が `DataError("PostgreSQL text fields cannot contain NUL (0x00) bytes")` を出すため、バッチは再試行予算をバックオフ付きで使い切ってから不透明なメッセージで失敗していました(即座に失敗する代わりに)。**接続レベル**のエラーに絞り、両者の共通基底である `DatabaseError` は**意図的に除外**しました(含めるとまさにその 2 つが再び入ります)。
- **パーティションのソーステーブルに行数の見積もりがまったくありませんでした。** パーティションの**親**の `pg_class.reltuples` は 0/-1 です(行はパーティションにある) — そして移行が選択するのはまさにその親なので、最も大きい可能性が高いテーブルが数時間、進捗の分母も ETA もないまま走りました。現在は `pg_partition_tree` で**リーフ**を合計し、依然カタログのみを読みます。`COALESCE` ではなく `FILTER` を使うので、解析済みのリーフが無い場合は確信のある誤った 0 に崩れず unknown のままです。
- **「Indexes not created」が制約の欠落についてオペレーターを安心させていました。** `CREATE INDEX` の失敗は意図的にテーブルの失敗ではありません(データは完全) — しかし「データは失われておらず再実行は不要」はデータについては真で、**制約については偽**です: UNIQUE インデックスの失敗は、ソースが禁じる重複をターゲットが受け入れるようになることを意味し、COMPOSITE_KEY テーブルの post-load パスは**そのインデックスだけ**を含み得ます。一意性の情報を(それを知る唯一の場所である)DDL から運び、通知を分岐させ、**カットオーバーの前に**作成すべきだと警告します。
- **共有スナップショットのアンカーがロード中に死に、スナップショットまで持ち去り得ました。** シャード化された PostgreSQL の読み取りは、すべてのシャードが `SET TRANSACTION SNAPSHOT` できるよう接続を 1 本 `idle in transaction` で固定します — そしてプールが有界なので最後のシャードはその id を数時間後にインポートし得ます。アイドルタイムアウトや `idle_in_transaction_session_timeout` がトランザクションを終わらせると、以降のシャードは**自分のスナップショット**を読み、テーブルはどの単一時点についても一貫せず、何も報告されません。現在は親が既に回しているループから 1 分ごとにアンカーへ ping し、アンカーを失った場合はシャードを分岐させる代わりに停止します。
- **隔離の安全上限がシャード数だけ掛け算されていました。** `MAX_QUARANTINE_RECORDS` は importer ごとに適用され、シャード化されたテーブルは**プロセスごとに** importer を作るため、K 個のシャードが安全網が働く前に K × 1000 行を落とし得ました。共有カウンターには IPC が必要なので、代わりに 1 つの予算をそのテーブルのシャードに分配します。

## v0.1.499

Full Load の監査 — 読むのではなく、実際の PostgreSQL 16 で実行して確認しました。データを失う・壊す・誤って報告する不具合 8 件、報告の不具合 4 件、そして誤ったデータベースの罠 1 件。すべての修正はミューテーション検証済みです(不具合を再導入して新しいテストが失敗することを確認)。

### 修正

- **ソース接続断のリトライが、書いていない行をスキップしたうえで成功と報告していました。** 再開の単位がバッチの**序数**でした: `index <= high-water` が「この PK 範囲はコミット済み」を意味するのはバッチ *i* が同じ行を指すときだけで、リトライは**意図的に新しいスナップショット**を開きます(死んだスナップショットを引き継ぐと 2 つの時点を継ぎ合わせることになると docstring 自身が説明し、冪等なロードが既に書いた行をスキップするのでコストは再読み込み I/O だけだと約束しています)。序数スキップがその約束を破りました — 書き直さず、**件数で**スキップします。再現: バッチ 0–2(ids 1–6)がコミットされた後にアプリケーションが id=1 を削除すると、再読み込みのバッチ 3 が `[8, 9]` になり **7 番の行が永久に未ロード**のまま `failures=0`/DONE と報告されます。`_iter_batches` はペイロードのバイト予算でも境界を決めるため、**既にロード済みの 1 行のサイズを変えるだけの UPDATE でも**十分です(挿入も削除も不要)。現在は再読み込みの前にウォーターマークを破棄し、**共有 PostgreSQL スナップショットを再オープンするシャード**のみ例外として保持します(そこでは行の順序が実際に安定するため)。
- **`Exclude column & reload` がシャード化されたテーブルでは何もしていませんでした。** シャードワーカーは `migrate_table` を経由しないため、オペレーターの LOB 除外を適用していませんでした: 列はそのまま読み書きされ、1 MiB を超える値は拒否されて**行全体が再び隔離**されます — 行を残して列を落とすという意図の正反対で、隔離の上限を超えるとロードが中断します。つまりシャード化されるほど大きいテーブルでのみ、復旧手段が無効でした。
- **PostgreSQL の DOMAIN が忠実な読み取りを回避していました。** `format_type` はドメインをその**名前**で報告するためテキストキャスト規則(json/jsonb/interval)に一致せず、しかし PostgreSQL は結果を**基底型の OID** で記述するので psycopg が基底型のローダーを適用し、このキャストが防ぐはずの損失がそのまま起きました。ライブ確認: jsonb のドメインは JSON リテラル `null` を SQL NULL に、interval のドメインは `2 years 3 mons` を `820 days` に変え、いずれも無言で、テーブルは DONE と報告されました。
- **ツール自身のリモデル助言が、データ経路上で実装されていませんでした。** DSQL 非対応の PG 型を何に変えるべきか正確に案内し、ローダーは適用済み DDL の型まで解析するのに、`PostgresValueConverter` がそれを破棄していたため、すべての値が**ソースの型で**到着していました。ライブ確認: `money` -> numeric は 22P02 で拒否(psycopg が `'$12.34'` を返す)、`text[]` -> jsonb は 22P02 で拒否、そして **`bit` -> bytea は `'10101010'` の ASCII バイトを無言で保存**(`0xAA` ではなく)。現在は読み取りが適用済みのターゲット型に従い(テキスト系ターゲットは正規のソーステキスト、money は numeric へキャスト、配列は `to_jsonb`)、**bit -> bytea の助言は撤回**しました(ローダーが忠実に生成できないため)。
- **PostgreSQL が問題なく保存する日付/時刻の値が、ワーカー全体を落とし得ました。** `infinity`、9999 年超、BC の日付は `datetime` へロードしようとすると `psycopg.DataError` を出します — それも**ストリーミングカーソルの外**へ出るため行単位の隔離ではなく、ワーカーが死んでテーブルが失敗し、ドライバのメッセージ("timestamp too large (after year 10K)")は列を示しません。現在これらの列はテキストとして読み、PostgreSQL 16 で 3 例すべてが忠実に処理されました。
- **identity シーケンスの同期が、接続断時に自らの結果まで破棄していました。** 全テーブルにわたり接続を 1 本、再接続なしで保持していました(post-load パスの中で唯一)。このパスは数時間かかり得るロードの**最後**に走るので、短命な DSQL IAM トークンが最も死んでいやすい時点です。実際のバックエンド終了で計測: 関数が **raise** し、6 テーブルのうち 5 つが `nextval=1`/`max(id)=11` のまま残り、既に記録済みの成功まで捨てられました。現在はテーブルごとに再接続し、得た結果を保持します。別途、失敗した `SELECT MAX` を無言の no-op として飲み込んでおり(同じログが「カットオーバー後の最初の INSERT は衝突し得ない」と約束する間、そのテーブルはログから消えていました)、`sql.Identifier(*name.split("."))` が**すべての**ドットで分割していたため、名前にドットを含むテーブルは存在しないリレーションを指していました。
- **1 つの例外が、Stop と liveness を運ぶスレッドを殺していました。** Full Load の進捗ドレインのループ本体が無防備で、`handle.update()` はメッセージごとにジョブストアへ書き込みます。死んだ後はユーザーの Stop がワーカーに届かず(`cancel_event` はそこだけで設定される)、健全な実行が 900 秒のストール監視に「応答しない接続」の名目で回収されました — `drain.join(timeout=5)` は何も気づかないまま。
- **送った行より少なく保存した plain INSERT を「skipped」と数えていました。** NONE モードには `ON CONFLICT` 句がないので、衝突する相手そのものが存在しません: 不足分は失われた行であり、それこそがこのモードが排除するための事象です。現在はバッチを明確に失敗させます。
- **隔離された行が再開時に消え、失敗したシャードが兄弟シャードの記録を破棄していました。** `import_rows` が呼び出しごとに隔離シンクを消去していたため、既にコミット済みのバッチをスキップした試行は `quarantined=0` を報告しました — テーブルは SUCCESS として記録され、どの主キーもエラーログに届かず、Validation のゲートが発動しませんでした。現在は再開した試行に記録を引き継ぎ、主キーで重複排除します。別途、行単位の証拠の記録が「全シャード正常」分岐にあったため、1 つの FAILED シャードが他のすべてのシャードの隔離記録とインデックス失敗を捨てていました。
- **`Accept quarantined rows` が範囲のない sticky フラグでした。** 3 行のギャップに同意すると、以降すべての実行のギャップを大きさもテーブルも問わず自動承諾していました — 数千行を落としたロードが、誰も同意していない成功として完了し、バナーは依然「そのギャップを承諾した」と言っていました。承諾した行数を記録し、より大きいギャップは再同意を求めます。
- **不明な行数見積もりを 0 として報告しなくなりました。** PostgreSQL 14+ は ANALYZE されていないテーブルに `reltuples = -1` を報告し、`autovacuum_analyze_threshold` の既定値は 50 なので、ロード直後のテーブルだけでなく**すべての PostgreSQL 小規模テーブル**が該当します。ダイアレクトは意図的に `None` を返すのに `or 0` がその区別を捨て、パネルが「5 / 0」— ソースより先に進んだターゲット — と読めていました。
- **隔離の案内が、機能し得ない復旧策だけを示していました。** 3 つの面すべてが「ソースの値を直す」でしたが、読み取り専用ソースでは不可能で、値が正当に 1 MiB を超える場合(よくある原因)は原理的に不可能です。現在はツール自身の答えである `Exclude column & reload` も併記します。シャード経路のテーブル単位ログは FAILURE の原因である隔離に触れない裸の行("12 rows newly loaded")で、現在は単一経路と同じ文言を共有します。
- **テーブル 0 件の評価は、空のスキーマに点数を付ける代わりに警告します。** 移行対象テーブルが 0 件であることは、ほぼ常に発見ではなく**誤ったデータベース**です。PostgreSQL で最も起きやすく(接続ごとに 1 データベース、しかも Aurora は常に空の `postgres` を実データベースの隣に用意します)、データベースとスキーマの名前が同じときが最悪です。現在は DATABASE/スキーマの混同を指摘し、サーバー上の他のデータベースを列挙します。

### 内部

- 有界メモリを**実測**し、長らくの O(rows) 疑惑を反証しました: 保持メモリは 4k/20k/40k 行で平坦(約 0.05 bytes/row、10M 行換算で約 0.5 MB)、トレースのピークは行数ではなく 1 ページ × プリフェッチ深さに追従し、`SKIP_EXISTING` のキー集合はバッチごとに再構築されます。OCC リトライ、待機のタイムアウト、ロック順序も点検し、健全であることを確認しました。
- 本リリースで**私が新しく書いたアサート 3 件が当初は無意味(vacuous)**で、ミューテーション検証で捕まえました: モジュール全体の文字列カウントがパラメータの既定値まで数えており、関数全体の検索が隣接する呼び出しに一致し、`inspect.getsource` の grep が出力ではなく**説明コメント**に一致していました。3 件とも、実際のコードを動かしてその出力をアサートするテストに置き換えました。

## v0.1.498

ひとつの形を共有する 5 件の不具合です — **一度、早すぎるタイミングで**読んだ値を、その後も現在値であるかのように使い続けるパターン。最初の 1 件が判明した後に同じパターンで洗い出して 4 件を追加で発見し、5 件目は v0.1.491 で片方だけ修正して双子を見落としていたバグの鏡像です。

### 修正

- **Schema Conversion が PostgreSQL ソースを MySQL の方言で変換し、そのまま適用していました。** 画面がソースエンジンをページビルダー内で一度だけ読むのですが、`build_page` は**接続前**のページロード時に全画面を構築し、その後そのビルダーへ再入しません(サイドバーは返された content コーラブルのみ再呼び出し)。そのため通常の初回セッションの流れで PostgreSQL ユーザーには、`Source (MySQL)` パネル、バッククォートの `AUTO_INCREMENT` ソース DDL、自分の DB に存在しないキー機構を告げる主キータイル、そして — ツールの外へ出る部分 — **Apply が DSQL へ書き込む MySQL コンバーターの対象 DDL** が渡っていました。復旧手段はブラウザのハードリフレッシュのみで、それを促すものは何もありませんでした。
  - 実際の PostgreSQL 16 で確認: PG の式デフォルトが文字列リテラルとして再引用され、`DEFAULT 'pending'::text` はリテラル 15 文字のテキストになり、`DEFAULT now()` は `DEFAULT 'now()'` になります — これは PostgreSQL が **`CREATE TABLE` 時点の定数に凍結**するため、カットオーバー後に挿入される全行が移行時刻を持ちます。どちらも黙って通ります: エラーも警告もなく、Validation も捕捉できません(移行済みの行を比較し、将来のデフォルトは見ないため)。PG 固有の警告 3 種(配列/`inet` 非対応、1 MiB の値上限)も同時に消えていました。
  - エンジンとコンバーターをレンダー/アクション時点で解決し、エンジンが実際に変わったときのみコンバーターを再構築し、変換メモもコンバーターでキーイングします — 最後のキーがないとラベルだけが正しくなり、Apply は MySQL 方言の DDL を書き続けます(気づきにくい方の半分)。注入されたコンバーター(テスト)は依然として優先され、再構築されません。v0.1.491 でこのバグ種をすでに修正済みの `query_playground` のクリック時解決と同じ形です — 対象へ書き込**まない**画面でだけ修正されていました。
- **AI DBA の一般チャットが、パネルを最初に開いた時点の事実で回答していました。** パネルがスコープ全体にわたり streamer をキャッシュするため、Connect 画面で開くとエンジン名・現在のステップ・移行ファクト要約・Bedrock 設定がセッション終了まで凍結されます: PostgreSQL 移行に MySQL 向けの助言(binlog、`AUTO_INCREMENT`)、上のチップが例えば `Validation` なのに「Current step: Connect」でファクトなし、モデルを切り替えても以前のモデルが回答。グラウンディングを**送信時**に解決するようにしました。`_refresh_model_line` はまさに同じ理由で開くたびにモデルを読み直して**表示**していましたが、**回答**も同じになりました。
- **Start over が CDC ソースシークレットの CMK を黙って破棄していました。** デプロイ設定なので画面ビルド時に state へ一度だけ載ります — ところが `reset_in_place` は(ビルダーが捕捉したクロージャを生かすため意図的に)**同一**オブジェクトに対して `__init__` を再実行するので、値は消え、再供給するビルダーは残っていません。以降の CDC デプロイは運用者の CMK ではなくアカウント既定の `aws/secretsmanager` キーでシークレットを作成し、UI の通知はありません — シークレットの暗号化キーを監査するまで見えません。隣の行の `cdc_deploy_role_arn` はすでに保持されていましたが、その双子は漏れていました。
- **Start over の後、CDC がアクティビティイベントを一切投稿しなくなっていました。** 重複排除マーカーがモジュールレベルの dict 内で `id(migration_state)` によりキーイングされ、「Start over は migration state を再作成する」という前提が付いていました — 再作成はせず、同じオブジェクトをその場でリセットするため id は変わらず、古いマーカーが生き残りました。そのため新しい CDC 実行は「CDC streaming started」もスキーマドリフトも DLQ の増加も通知せず、アシスタントもアクティビティフィードもストリームの開始やレコードの dead-letter を知ることができませんでした。マーカーを **state 上**へ移し、`__init__` が自動的にクリアするようにしました(セッション・ストリームごとに 1 エントリ漏れていたモジュール dict も併せて削除)。
- **Full-load-only の事前チェックが PostgreSQL ソースに別エンジンのチェックを並べていました。** Full Load 分岐がエンジン分岐なしに MySQL の `BINLOG_ROW_FORMAT`/`BINLOG_RETENTION`/`GTID_MODE` を追加していたため、PG のレポートが MySQL のものと完全に同一でした。CDC チェックを SKIP として残す目的は、CDC へ切り替える際に追加で何が必要かを先に示すことです — つまりこれは*別のエンジンの*要件を先に示し、運用者自身の 6 項目(`wal_level`、レプリケーションロール、スロット余裕、WAL 保持、writer、REPLICA IDENTITY)を隠していました(その 6 項目は CDC モードでのみ生成)。今はその 6 項目が先に表示され、MySQL の行は "for this mode" ではなく **"Not applicable for this source engine"** と表示します("this mode" は「CDC に切り替えれば適用される」と読めますが、PostgreSQL にはどのモードでもバイナリログがありません)。CDC モードの文言も併せて修正しました。v0.1.491 の D-1 修正の鏡像です — あのときは 2 つの*モード*を揃えましたが、エンジン適合性には手を付けていませんでした。

さらに、PostgreSQL ソースの **CDC** 事前チェックゲートのレビューで見つかった 10 件 — いずれも実際の PostgreSQL 16 で再現してから修正しました:

- **カタログを 1 つ読めないだけで以降のチェックが黙って無効化され、レポートは「続行可能」と言っていました。** プローブの約 13 文が 1 つのコネクション、すなわち 1 つのトランザクションを共有します: 失敗を rollback せずに飲み込むとトランザクションが abort 状態で残り、**以降**のすべての文が `25P02` で失敗して同様に `None` になります。返却オブジェクトは依然 `PostgresCdcFacts`(None ではない)なので、ブロッキングの "readiness could not be verified" FAIL は作動できず、各チェックは自ら非ブロッキングの INFO へ下がります。`pg_class` の権限を剥奪して計測: **修正前は 9 個中 3 個、修正後は 9 個中 9 個**が残りました。REPLICA IDENTITY が `nothing` で正しくブロックされていたレポートが、何も検証されないまま続行可能へ反転していました。現在は各文を分離し、CDC 上の重要な事実を**1 つも**読めなかった facts はプローブが何も返さなかった場合と同様にブロッキング FAIL へ回します。
- **パーティションテーブルがゲートを通過した後、ソースの書き込みを壊していました。** 移行はパーティションの親を選択しますが(子はインベントリから除外)、親に対する publication は**リーフへ展開**され、PostgreSQL は*リーフの* identity を強制・記録します。ライブ確認: 親が `REPLICA IDENTITY FULL` でリーフの 1 つが `NOTHING` の場合、親経由の `UPDATE` は依然失敗し — リーフ名を示して — 親への `ALTER TABLE` は伝播しません。現在はパーティションを基準に判定し、該当パーティションを名指しします。
- **インデックスが DROP された `REPLICA IDENTITY USING INDEX` が利用可能として読まれていました。** PostgreSQL はそのインデックスが消えても `relreplident` を戻しません: テーブルは `'i'` を報告し続けながら厳密に `NOTHING` と同じ挙動になるため、publish された時点から全ての `UPDATE`/`DELETE` が拒否されます。現在は `pg_index.indisreplident` を参照します。主キーでない identity インデックスは新規の WARN です — before-image がそのインデックスの列のみを運ぶため、ターゲットが upsert するキーが NULL で届きます。
- **UNLOGGED テーブルが publication 全体を中断**させ、生のドライバエラーになっていました。現在はテーブル単位で検出し、名前を示します(`TABLE_REPLICABLE`)。
- **ソースユーザーが publication を CREATE できるかを誰も確認していませんでした。** データベースの CREATE 権限と公開対象テーブル全ての所有権が必要で、どちらもゲートが既に確認している REPLICATION 権限ではありません。そのため正しく権限付与された最小権限ユーザーが通過し、Full Load 完了後に CDC の第一段階で失敗していました(`PUBLICATION_PRIVILEGE`)。
- **不明な事実を確信のある緑として表示しなくなりました。** `is_in_recovery` と 2 つの権限フラグが `False` を既定値としていたため、読み取りに失敗したソースが*必須*チェックで "Source accepts writes (pg_is_in_recovery=false)" を出していました — スロットが存在し得るかを決める唯一の事実での fail-open です。現在は三状態です。
- **`max_replication_slots`/`max_wal_senders` が 0 の場合はブロックします。** 設定された 0 はプールが満杯なのとは異なります: 解放できるものが無いので従来の WARN の「未使用スロットを削除」は成立せず、Full Load も同じスロットでスナップショットを取るため実行自体が開始できません。
- **walsender 枯渇の警告が、ツールが推奨する構成では機能していませんでした。** `pg_monitor` の外では `pg_stat_activity` が他バックエンドの `backend_type` を隠すため、カウントが 0 で返り WARN が決して発火しませんでした。見えない場合は不明として報告します。
- **CDC のみの開始時に、publication とスロットが既に存在する必要があることを警告します** — 作成は Full Load が行い、コネクタは `publication.autocreate.mode=disabled` で動作します。
- **パネルが計測値を捨てなくなりました。** `remediation or detail` でレンダーしていたため、すべての FAIL/WARN 行が観測値を失い — WAL 保持の行は現在値を示さずに上限を上げるよう指示していました。`SLOT_WAL_RETENTION` も CDC 専用の集合から漏れており、CDC ハンドオフのチェックが "Full load + CDC" と表示されていました。

### 内部

- Schema Conversion の不具合の回帰テストは**実際の画面を構築してレンダーします**。そのビルダーへの既存参照 10 件はすべて `inspect.getsource` の文字列アサートで、だからこそ PostgreSQL 経路を狙ったリリースが続く間、その経路が到達不能なまま CI は green でいられました — バグのある行も正しいヘルパーを*言及*しており、読む**タイミング**だけが誤っていたためです。
- 事前チェックのスイートがモード対称性のルールを**エンジンごとに**ひとつのテストで固定するので、この種のバグが新しい分岐から 3 度目に再発することはありません。
- 検証中にテストのバグ 2 件を発見・修正: 重複排除の分離行がキーがタプルの dict から素の job id を pop していて何にもマッチしておらず、v0.1.491 の D-1 テストはあるチェック id が Full Load に*存在しない*ことを主張し、2 行上で自ら主張したルールと矛盾していました。
- PostgreSQL CDC プローブとその本番呼び出し元には**テストが 1 つもありませんでした** — プローブを `return None` に置き換えても全スイートが通り、`REPLICA_IDENTITY`/`SOURCE_IS_WRITER` を非ブロッキングに変えても、プローブに渡すテーブル名を削っても同様でした。すべてのチェックの正しさが、誰も検証していない事実の上に載っていました。3 つとも固定し、新しいアサートはすべてミューテーション検証しています — 不具合を再導入してテストが失敗することを確認しました。

## v0.1.497

0.1.496 のレビューが 7 件を挙げました。6 件は実在し、ここで修正しています。1 件は本リポの検証には
当てはまらない方法論上の警告でした。**項目 1 は私の誤りです — 択一として提示された 2 つの対処を両方
適用しました。**

### 修正

- **本当に超過する列が「Ready」と読まれなくなり、2 つのエンジンが再び一致します。** R-5 は「等級の引き下げ
  **または** CHECK によるフィルタ」を択一で示しましたが、0.1.495 が前者、0.1.496 が後者を採り**両方**が
  入りました。偽陽性が消えた後では引き下げは何も得ておらず、むしろ有害でした: 1,114,112 バイトを保持する
  `bytea` が `AUTO` / **100「Ready」**と読まれる一方、同一の MySQL `longblob` は `MANUAL` / **57
  「Moderate effort」** — 取り消せない唯一の DSQL 制限が、エンジンによって正反対に評価されていました。
  - 巻き戻すのではなく、**型が宣言する内容で分割**して復元しました: `bytea`/`json`/`jsonb` は **LOSS**
    (その型を選ぶこと自体が大きな値を格納する意図であり、MySQL の集合の全構成員も意図的に大きな型です)、
    長さ制限のない `text`/`varchar` は **RECOMMENDATION** のまま(PostgreSQL では普通の短い文字列の慣用的な
    書き方)。先に両方を測定しました — 単純な巻き戻しは普通の `text` 列を持つ 18 テーブルのスキーマを再び
    テーブルごとの手作業にしており、それが 0.1.495 の引き下げの理由でした。現在 `bytea` は両エンジンで 57、
    普通の `text` 18 テーブルは 100「Ready」です。
- **0.1.496 の CHECK 述語にあった 2 つの穴 — どちらも本当のリスクを隠していました。** 実際の PostgreSQL で
  確認:
  - 解析ツリーの**どこでも** `EQ` ノードを探したため、`status = ANY (ARRAY['a','b']) OR body IS NOT NULL`
    が `status` を除外し(OR なので別の枝で満たせます)、`NOT (other = ANY (...))` が `other` を除外して
    いました(否定なのでそれ以外すべてを許します)。現在は**最上位の AND 連言**のみが列を制限します。
  - **`NOT VALID`** の CHECK を制限として扱っていました。その制約は**既に保存されている行を検査しません**
    ので、制約追加前に書かれた数 MB の値はそのまま残り、Full Load はまさにその行を読みます。フラグは取得
    すらされていませんでしたが、現在は `CheckConstraintDef.not_valid` が SQLAlchemy の `dialect_options`
    から反映します。
- **エンジン配線の呼び出し元にテストができ、残りの呼び出し元が復元セッションを尊重します。** レンダラの
  `source_type` 引数を削除しても**スイート全体が緑**でした(実測: 4009 通過) — 0.1.495 の変更ログが挙げた
  3 つの変異はすべて `_models.py` を狙っており、この 2 つ目のリンクではなかったので、その主張は範囲を
  過大に述べていました。また `session_source_type` はセッションベースの呼び出し元のうち 2 箇所にしか
  届いていませんでした — ウォーターマークパネル、`_cdc_source_type`、Schema Conversion の `_src_type` は
  依然 `source_config` を直接読み、復元ヒントを無視していました。最後のものが最も重大でした: 再開時に PG の
  インベントリを MySQL の方言で変換し、PK ピッカーに AUTO_INCREMENT を復活させていました。現在はいずれかが
  生の読み取りに戻るとテストが失敗します。
- **Evaluation が主キーでないシーケンス列を報告します**(`NON_KEY_SEQUENCE`)。Schema Conversion はその列が
  identity も default もなく対象に着地すると警告するのに Evaluation は沈黙していました — 0.1.496 が**キー
  列**について閉じたのと同じ矛盾が、1 列隣にありました。助言ではなく LOSS として等級付け: キーには
  Schema Conversion で選択肢がありますが、非キー列では生成が単に失われます。
- **集約関数 1 つが、そのスキーマの全ルーチン本文を空にしなくなりました。** `pg_get_functiondef` は集約・
  ウィンドウルーチンに対して `WrongObjectType` を投げ、そのエラーが**トランザクションを中断**します — そのため
  集約 1 つが同じ接続の**それ以降すべて**のオブジェクト詳細照会も失敗させ、各々に「削除されたか権限がない
  可能性がある」という偽の理由を付けていました。ライブで確認: 集約を先に尋ねると隣の健全な関数の本文が
  `None` になり、新しい接続では正常に返りました。現在は照会を `prokind IN ('f','p')` に限定します。レビューは
  集約についての症状のみを報告しましたが、トランザクション中断の影響範囲はより広いものでした。
- **スキーマ修飾された引数型がオーバーロードを相互一致させなくなりました。** 最後のドット片の判定が名前全体
  から計算されていたため、`app.f(b geo.point)` の末尾は `point)` で、それは `app.f(a geo.point)` の末尾でも
  ありました。一方のオーバーロードを尋ねると他方が返り、0.1.495 の「シグネチャを与えれば厳密に一致する」と
  いう主張はこの場合偽でした。現在は両側ともシグネチャを外して比較します。
- **ドリフトの JSON が、比較対象がないのに `"drifted": false` と言わなくなりました。** `drifted` を
  nullable にするのではなく `determinable` の兄弟フィールドを追加したので、`drifted` を bool として読む
  既存の利用者はそのまま動作し、真実を求める側には読むフィールドができました。すでにそれを符号化している
  `basis` から導出します。
- **マニュアルの `OVERSIZED_LOB` の等級が 3 言語すべてで再び正確になりました** — CHECK で限定された列は
  そもそもフラグ付けされない点も含みます。

### 当てはまらないこと

- レビューは `/tmp` のコピーで実行する変異チェックは無効だと警告しました(pytest がインストール済みパッケージを
  import するため)。一般には正しいのですが、ここで起きたことではありません: これらのチェックは `src/` 配下の
  ファイルを**その場で**変異させ(editable インストールなので、その編集が実行されます)、後でバックアップから
  復元します。決定的な証拠は変異が**失敗した**ことです — 反映されていない変異は通ります。予想に反して
  **通った** 2 件はそのまま受け入れず調査し、どちらもチェック自身の誤りでした(1 つは無意味な断言、1 つは
  一致しなかった文字列)。

## v0.1.496

ワークショップの Evaluation が実際の PostgreSQL スキーマで見つけた不正確 2 件です。

### 修正

- **CHECK でリテラル集合に限定された `text` 列を 1 MiB リスクとして報告しなくなりました。**
  `products.status`、`orders.status`、`product_media.media_type` — いずれも CHECK で 3〜5 個の短い値に
  限定 — がすべて「no length limit … can exceed 1 MiB」と報告されていました。2 つの点で誤りです: 記述自体が
  偽であり(そのような列は超過値を保持できません)、さらに**本物を埋もれさせます** — 同じテーブルの
  `content`(実際に 1,114,112 バイトを保持する `bytea`)が同じ等級で並んでいました。
  - **ツールはすでに答えを持っていました。** 同じレポートでその CHECK 式を読み、**表示**しています(破棄
    CHECK のノートが名前と式を引用)。LOB ルールだけが型しか見ていませんでした。新しいプローブなしに、
    Evaluation・Schema Conversion・UI の除外提示が 1 つのテーブル対応述語を共有するので、CHECK で限定された
    列は**除外候補としても提示されません**(除外しても得るものなく列を捨てるだけです)。
  - パターンマッチではなく sqlglot で解析します: PostgreSQL は `IN (...)` を `= ANY (ARRAY[…::text])` に
    書き換えて保存するため、保存形はユーザーが書いたものではありません。列に言及するだけの CHECK
    (`notes <> ''`)は何も限定せず、正しく無視されます。`length(col) <= n` の CHECK も限定しますが
    **意図的に主張していません** — 「十分小さいか」は 1 MiB 上限に対してバイト対文字の判断を要するため、
    そのような列は引き続き報告されます(安全側)。
  - 本件の**重大度**の半分は v0.1.495 で既に修正済みです(`RECOMMENDATION` に再調整 → `text` のみの
    スキーマの準備度が 57 ではなく 100「Ready」に復帰)。今回は**偽の記述そのもの**を直します。
- **Evaluation が「誰が主キーを生成するか」を述べます — 速くできる、という話だけでなく。**
  キーが `AUTO_INCREMENT` / `GENERATED AS IDENTITY` のソースについて、Evaluation はそのキーが
  「converts cleanly and **works as-is**」とし、すべてを「optional, for throughput only」と表現していました。
  **既定の変換では対象列は identity のない普通の integer** なので、アプリケーションが毎 INSERT で値を
  供給しなければなりません — アプリのコード変更であり、Schema Conversion はそれを述べているのに
  (「IMPORTANT: Aurora DSQL will NOT auto-generate this key」)go/no-go の成果物は述べていませんでした。
  2 つのステップが同じキーについて食い違っていました。
  - **エンジン非依存**: MySQL のルールも同じ文言だったので、MySQL の移行も同様に情報不足でした。
  - 依然として失敗ではなく**助言**として較正されています — これが欠陥のように読まれないようにした
    v0.1.151 の訂正は維持されます。スループットの半分は明示的に任意のままで、追加したのは**運用者が下す
    必要のある決定**です。

### 検討し、変更しなかったこと

- identity 列は `bigint` でなければならないという DSQL の規則は実在しますが**条件付きで、すでに処理済み**
  です: 運用者が Server-generated (IDENTITY) 戦略を選んだ場合にのみ適用され、そのときコンバータが
  `integer` を `BIGINT` に自ら広げます(実行で確認)。既定(Keep)では identity を作らないので `integer` が
  正しいです。直すものはなく、推奨文がその拡張に言及するようになったので選択が情報に基づきます。
- identity の CACHE 制約(1 または 65536 以上)はユーザーが違反しうる経路がありません: コンバータは常に
  `CACHE 65536` を出力します。

## v0.1.495

v0.1.491〜493 の検証で、受理 26 件のうち 20 件の解決が確認され、**修正自体が生んだ欠陥 14 件**が
見つかりました。すべてここで修正しています。2 件は出荷済み挙動の自己誘発リグレッションで、1 件は
v0.1.493 の変更を正当化するために私が使った論理が**同じ変更の別の部分を自ら反駁する**ケースです。

### 修正

- **拡張が作成したスキーマが、利用者のオブジェクトを一緒に持ち去らなくなりました。** v0.1.493 は
  オブジェクト単位フィルタの上に「belt-and-braces」としてスキーマ単位の除外を加えましたが、それは
  オブジェクト単位より**厳密に粗い**ものです: スキーマはコンテナなので、PostGIS の `tiger_data` や
  pg_cron の `cron` を除外すると利用者がその中に置いたものまで除外されます — そして実際に置きます
  (TIGER ローダーのテーブルがそこに住みます)。そのテーブルは Evaluation から消え、Full Load の一覧にも
  載らず、Validation はそれを静かに除いた集合について MATCH を報告し、そのいずれも説明されませんでした。
  削除しました。オブジェクト単位の `deptype='e'` フィルタが、すでにそのスキーマから拡張の**自分の**
  オブジェクトだけを空にし、利用者のものは残します。
  - 同じコミットは `classid` が必須である根拠として**「欠落は過剰報告より厳密に悪い」**を挙げました。
    その論理がこのレイヤーを反駁するので、現在は `list_schemas` がフィルタし**ない**ことをテストが断言します。
- **PostgreSQL のルーチン本文が常に空ではなくなりました。** ルーチン名に識別引数を入れた(オーバーロード
  区別のため)ことで定義照会が壊れました — 依然 `proname = :name` で照合するため `order_count()` が
  `order_count` と等しくなりえません。すべての PG 関数・プロシージャが AI オブジェクト詳細ツールで空の
  本文を返し、**偽の理由**(オブジェクトが削除された/権限がない)を併記していました。`.` 分解は 2 つ目
  の理由でも誤りです: スキーマ修飾された引数型(`app.f(a app.hstore)`)は 3 片です。現在は名前が到着しうる
  4 通りの表現すべてに照合するので、シグネチャで指定したオーバーロードは自分の本文を返します。
- **AI オブジェクト詳細ツールで自然な名前が再び動きます。** 同じ根本原因です: 完全名か最後のドット片しか
  照合せず、`order_count` — 運用者やモデルが実際に言う形 — が、Evaluation が今まさに列挙した
  オブジェクトについて `not_found` を返していました。シグネチャを与えれば厳密に照合されるので、あるオーバー
  ロードが別のものに解決されることはありません。
- **Validation の再チェックが stall として回収されなくなりました。** v0.1.491 の liveness 修正は
  チェックサムのヘルパは覆いましたが、この兄弟経路は覆っていませんでした: 再チェックが `on_page` を渡さない
  ため Validator の page フックが無効になり、ウォッチドッグが 900 秒でジョブを失敗させていました —
  読み取り専用の比較を **Full Load の文言**(「the load appears to have stalled」)で報告し、比較自体は
  完了していました。大きな不一致テーブル 1 つを再チェックすることが、まさにこのボタンの用途です。
  **エンジン非依存: MySQL ソースも影響を受けていました。**
- **主キーでない `GENERATED AS IDENTITY` 列が、値生成を静かに失わなくなりました。** v0.1.492 の修正は
  `nextval(` の DEFAULT を鍵にしていましたが、PG の identity 列には**`pg_attrdef` の DEFAULT が
  そもそもありません** — そのため旧来の `serial` 綴りだけが覆われ、PG10+ の**推奨**綴りは沈黙したままでした。
  現在は `attidentity` を鍵列だけでなく全列について記録します(新しい `ColumnDef.identity`)。
- **`OVERSIZED_LOB` はテーブルごとの手作業ではなく助言です。** `text` を PG の集合に加えた結果、ルールが
  ほぼすべての実スキーマで発火しました — `text` が PostgreSQL の慣用的な文字列型だからです。どの値も
  1 MiB に近いという証拠なしに、列に長さ制限がないという事実だけで普通のスキーマが「Moderate effort」と
  読まれていました。兄弟ルールと同じ `RECOMMENDATION` に再調整しました。これは v0.1.493 が拡張オブジェクトに
  対して直した「使えない信号」を、1 リリース後に別の場所で再現したものです。
- **貼り付け用の `ALTER TABLE … ADD CONSTRAINT … CHECK` が識別子を引用します。** それが破棄された CHECK を
  復活させる唯一のツール内経路なので、大文字小文字や空白を含む名前では**救済策そのものが構文エラー**でした —
  隣の `CREATE TABLE` は正しく引用しているのに。
- **Schema Conversion の主キーピッカーがソースの言葉で話します。** v0.1.491 はコンバータの警告と Evaluation
  は直しましたが、実際に決定が行われるピッカーは直していませんでした: PostgreSQL の運用者に AUTO_INCREMENT を
  案内し、「代替なし」のヒントも MySQL の用語で不在を説明していました。
- **ドリフトの詳細文がエンジンに合っています。** 要約行は v0.1.491 でエンジン中立にしましたが、PG の運用者が
  サインオフレポートで読む詳細はそうではなく、そのデータベースに存在しない 2 つの座標で判定を説明していました。
  現在は WAL LSN からドリフトを**意図的に**計算しない理由を述べます。
- **特大 LOB の事前チェックが提示と食い違えません。** 逆方向マップが PG 型知識の 2 つ目の手作りコピーで、
  すでに `bpchar`・裸の `varchar` を欠き、長さ修飾子を落としていました — そのため上限付きの
  `character varying(50)` が `text` バケットに入り、確定すると全行でその列を NULL にするダイアログで
  事前チェックされうる状態でした。現在は両方が `is_pg_oversized_lob_type` 1 つでゲートされます。
- **復元されたセッションがエンジンを保ちます。** 新しい PG 対応の呼び出し元が `source_config` だけを読んで
  いましたが、座標のないスナップショットはそれを `None` のままにします — そのため復元直後、ロード前の LOB
  パネルが text/bytea だらけのスキーマに「特大 LOB 列なし」と主張し、事前チェックが空になり、ウォーターマーク
  パネルが MySQL の行を付けていました。現在は `session_source_type` ヘルパ 1 つが復元ヒントを参照します —
  `ui/connect.py` がすでにしていたように。

### 追加

- **Aurora DSQL と異なるソースデータベースの照合順序に findings 1 件**(`PG_DATABASE_COLLATION`)。
  v0.1.491 の列単位の取得は `default` という名前の照合順序を意図的に無視します — それは照合順序ではなく
  「このデータベースの既定」です — そのため**最も普通のケース**が隠れていました: ストックの RDS/Aurora
  PostgreSQL ではすべての text 列が `en_US.utf8` を継承するのに、DSQL は `C` で動きます。ライブクラスタで
  実測: DSQL は `datcollate = 'C'` なので `'Bob' < 'alice'` が TRUE、`ORDER BY` は `A, B, a, b` を返し、
  同じクエリが `en_US.utf8` では FALSE と `a, A, b, B` になります。行数とチェックサムはすべて一致したまま、
  並び順と範囲述語がカットオーバー後に変わります。過大に言わない文言にしています: 等価性と UNIQUE の強制は
  変わりません。

### テスト

- **隔離復旧ボタンを支えるあの 1 行に、ようやく本物のテストがあります。** 唯一のガードが `source_type`
  キーワードが**現れるか**だけを見る AST 断言で(ハードコードされた `SourceType.MYSQL` でも通る)、しかも
  リグレッションしうる呼び出し元とは別の場所を守っていました。私はそのヘルパがクロージャなので振る舞い
  テストは不可能だと記録しましたが、誠実な解決はクロージャであることをやめることでした。現在はモジュール
  レベルの `make_lob_candidates_for(inventory, session)` ファクトリで、テストは出荷される本文を駆動します。
  配線がリグレッションしうる 3 通りすべてで失敗します。
- 共有の PostgreSQL テストダブルに `.first()` を追加しました。これがないと単一値のカタログプローブが自分の
  best-effort `except` に落ちて `None` を返すため、プローブのテストが**誤った理由で**通っていたはずです。

### 変更なし (報告されたが現状が正しい)

- CDC スロット状態修正の「このランにスロットなし」分岐が実行中のアプリでは到達不能という指摘 — その
  docstring がすでに防御的専用と明記しているので、直すものはありません。
- `is_pg_oversized_lob_type` が裸の `character`/`char` を無制限として扱うという指摘は到達不能です:
  PostgreSQL の `format_type` は修飾子のない char を常に `character(1)` と描画します。この 2 つの綴りは
  死文なので削除し、理由を記録しました。

## v0.1.494

### セキュリティ

- **推移的依存の `anyio` を 4.14.2 に更新**し、Dependabot が配布 lockfile に対して挙げた 2 件の勧告を
  解消しました:
  - `CVE-2026-63374` / `GHSA-82r6-8w77-94w6` — **critical** (CVSS 4.0 スコア 9.3)。`TLSStream` が
    ホスト名を IDNA 2003 でエンコードしていたため、**国際化**ドメインへの接続が乗っ取られた場合に、その
    名前の IDNA-2003 表記で取得した証明書が正当に検証されうる — TLS 証明書のなりすまし。
  - `CVE-2026-64847` / `GHSA-5p39-cfhj-2xmp` — medium (6.8)。anyio のプロセスプールワーカーは、
    排出されないパイプに `stderr` をつないだまま起動するため、ワーカーが `stderr` に十分書くとパイプが
    埋まり、待機中の呼び出しが停止します。
- **本プロジェクトでの実質的な露出は小さく、それでも適用しました。** `anyio` は NiceGUI/Starlette/uvicorn の
  Web スタックと `httpx` の下にのみ入ります。ツール自身の外向き TLS は botocore/urllib3 で AWS
  エンドポイントへ、pymysql/psycopg でソース DB へ向かい、いずれも `anyio` の `TLSStream` を使わず、
  AWS・DB のエンドポイントは ASCII ホスト名で接続し、anyio のプロセスプールも使いません。ただし
  **公開イメージ内の**ライブラリに対する critical 勧告は、到達可能性に関わらずパッチを出す価値があります。
- lockfile のみの変更 — ファーストパーティのコード変更なし。全テスト通過、4.14.2 で UI を起動して Web
  スタックに影響がないことを確認しました。

## v0.1.493

PostgreSQL の照会が拡張(extension)の関数をユーザーのオブジェクトとして報告する、という修正要求を
検証しました。確認され、報告より悪い状態でした — **拡張が持つテーブルがマイグレーション対象になり、
その行が実際にターゲットへロードされていました。** またノートが提案したトリガー向けの修正は**無動作**で、
別の方法に置き換えています。

### 修正

- **インストール済みの拡張 1 つが Evaluation の判定を壊さなくなりました。** `_pg_collect_routines` が
  スキーマのみで絞り込んでいたため、拡張が提供するすべての関数が収集され `UNSUPPORTED / SIGNIFICANT` と
  評価されていました — 利用者が書いてもおらず再実装もできない C 関数について「LANGUAGE SQL 関数として
  再実装せよ」と案内していたわけです。教科書どおりの `CREATE EXTENSION pgcrypto;`(`SCHEMA` 句なし →
  ツールが常に走査する `public`)を、**テーブル 1 個・ユーザー関数 0 個**のデータベースで実測: オブジェクト
  37 個 / UNSUPPORTED 36 件 / 準備度 **2/100「Significant effort」**。拡張だけ無い同じスキーマでは
  オブジェクト 1 個 / UNSUPPORTED 0 件 / **57/100**。
  - 警告もなく、下流で除外する由来情報もありませんでした: `ObjectRef` にそのフィールドが無く、
    `pg_depend`/`pg_extension`/`deptype` はパッケージの**どこにも**ありませんでした。
  - その架空の件数は Evaluation に留まりません: 同じ `inventory.routines` が Schema Conversion の
    オブジェクトツリーと「N 個のストアドルーチンは下に表示されません」通知、N 個の架空の変換警告、そして
    AI ブリーフィングへ流れます — そこでは「必ず尊重し決して矛盾してはならない権威ある事実」として
    渡されます。
- **拡張のテーブル・ビューがマイグレーションされなくなりました。** 最も影響が大きく、ノートには無い部分です:
  `get_table_names`/`get_view_names` に拡張フィルタが無いため、PostGIS の
  `spatial_ref_sys`/`geometry_columns`、pg_partman の `part_config` などが普通のテーブルとして到着し、
  既定の選択が*全*テーブルであるため Full Load が**その行をターゲットに書き込み**、本体が C 関数を呼ぶ
  ビューが Schema Apply に渡って失敗し、Validation は利用者が作ってもいないオブジェクトを比較していました。
  `_pg_apply_partitioning` がパーティションの子を除去するのと同じやり方で、エンリッチ時に除去します。
- **拡張が作成したスキーマを利用者のものとして扱わなくなりました。** `list_schemas` が本物のシステム
  スキーマだけを除外していたため、PostGIS の `topology`/`tiger`/`tiger_data` や pg_cron の `cron` が
  ユーザースキーマとして数えられ、その中身すべてがマイグレーションに流れ込んでいました。
- **拡張所有のトリガー・マテリアライズドビュー・外部テーブルが偽の findings を出さなくなりました。**
  `NOT tgisinternal` では防げません: それは**システム生成**の制約トリガーだけを表すので、拡張がインストール
  スクリプトで作ったトリガーは利用者のものとして読まれます。
- **オーバーロード関数をレポートで区別できます。** 名前が `proname` だけから作られ署名を捨てていたため、
  PostgreSQL のオーバーロードは互いに区別できない行になり、findings がオブジェクト名でまとめられるため
  重複行ごとに兄弟の懸念が繰り返され、オーバーロード 3 個が **9 個**の表の行として描画されていました。
  現在は名前が識別引数を含みます(`crypt(text, text)`)。追加の権限は不要で、引数なしのルーチンは
  `sync_all()` と描画されます。

### 追加

- **インストール済みの拡張ごとに findings 1 件** (`PG_EXTENSION_UNSUPPORTED`、MANUAL/MEDIUM)。上記の
  フィルタリングを誠実にするための対です: Aurora DSQL はユーザー拡張を提供しないので、`crypt()`、
  `ST_Contains()`、`uuid_generate_v4()` を呼ぶアプリケーション SQL には実際の非互換があります。従来その
  事実は技術的には存在したものの使えず(76 行)、その行を消すだけなら**使えない信号を、信号なしに**
  変えていたでしょう。現在はどの拡張かと何をすべきかを拡張ごとに 1 行で述べ、リスク文が「拡張のオブジェクトは
  このマイグレーションから除外した」と明記するので、誰もそれを探し回りません。

### 訂正 (ノートのトリガー向け修正は何もしません)

- ノートは `classid` だけを差し替える共有 `pg_depend` 断片を 1 つ提案しました。**トリガーには無動作です**:
  拡張がインストールスクリプトで作ったトリガーは拡張のメンバーとして記録され**ません** — 目的に合わせて
  作った拡張で検証し、その `pg_depend` 行は `'a'`→自分のテーブルと `'n'`→自分の関数だけでした — よって
  `pg_trigger` をキーにした判定は常に false です。トリガーの**テーブル**をキーにする必要があります。
  トリガーの*関数*をキーにすると逆方向に誤ります: contrib `moddatetime` を呼ぶ**本物のユーザートリガー**が
  レポートから静かに消えます。そこで共有断片を `(classid, oid 式)` でパラメータ化し、トリガーのクエリが
  `pg_trigger` に**言及しない**ことをテストで断言しています — ノート版を適用すると失敗します。
- `classid` は飾りではなく必須です: `pg_depend.objid` は「任意の OID 列を参照する」ため、オブジェクトは
  `(classid, objid)` の**組**で識別され、OID はカタログ間で一意ではありません。省くと本物のユーザー
  オブジェクトを静かに落とす恐れがあり、これは過剰報告より明確に悪いことです。
- フィルタはオブジェクト単位なので、拡張のスキーマに**住んでいるだけ**のユーザー関数は依然として報告されます
  (ライブ確認)。`deptype='e'` は `pg_dump` が引くのと同じ線なので、ツールの「利用者のオブジェクト」の概念が
  pg_dump と一致します。

## v0.1.492

PostgreSQL ソースで 1 MiB を超える `text`/`bytea` が三つのゲートすべてで沈黙し、隔離後の復旧ボタンが
消えるという修正要求を検証しました。すべて確認され、同じ根本原因の事例をもう 1 件見つけました。
**ノート自身の結論の 1 つは逆で、ここで訂正しています。**

### 修正

- **PostgreSQL のマイグレーションが隔離後の復旧ボタンを取り戻しました。** 「Exclude column & reload」の
  候補リストが `lob_exclusion_candidates(inventory)` を `source_type` なしで呼び、MySQL の既定値に落ちて
  `mediumtext`/`longblob` を PostgreSQL インベントリの `text`/`bytea` に照合していました — 何も一致せず、
  レンダラの「候補なし → 死んだボタンは出さない」early return が、すべての PostgreSQL ソースでツール内の
  唯一の前進経路を隠していました。この関数の他の 2 つの呼び出し元はエンジンを渡しており、あとから追加された
  この呼び出し元だけが受け取っていませんでした。
  - **失われたのはデータではなく復旧経路です。** 超過値自体はどちらにせよ大きく報告されます(行単位の隔離、
    アンバーの完全性バナー、Validation の不足分)。PostgreSQL の利用者に無かったのは**解決手段**です:
    ロード後は事前除外パネルがロックされ、その文言が *Start over* を指しますが、それは Evaluation と
    Schema Conversion(手動/AI で編集した DDL を含む)と CDC の入力を破棄します。さらにテーブル単位のバナーは
    「ソースの値を直して再ロードせよ」と案内しますが、読み取り専用のソースでは不可能です。
  - PostgreSQL は MySQL より**この危険にさらされています**: `text`/`bytea` は**既定で無制限**で、MySQL の
    利用者は `mediumtext`/`longblob` を意図的に選ぶ必要があります。
  - 呼び出し元に対する AST アサーションで固定しました。振る舞いテストでは到達できません — そのヘルパは
    画面ビルダ内のクロージャで、このボタンを扱う既存テストはすべてそれをラムダで注入します。欠陥が生き残った
    理由はまさにそれです(うち 1 つは、この欠陥が突く「空 → ボタンなし」分岐まで固定しています)。
- **Evaluation と Schema Conversion が PostgreSQL の特大列について沈黙しなくなりました。** マニュアルはこの
  処理のシグナルとして Evaluation の `OVERSIZED_LOB` フラグを明示し PostgreSQL にも言及していますが、
  ルールは発火できませんでした: PostgreSQL のルールセットから除外されており、単に登録しても常に 0 件です —
  ルールは MySQL の型**名**を照合しますが、PostgreSQL のインベントリは `format_type` の綴りを保持するためです。
  Schema Conversion も対応物を抑制していました — そのエンジン分岐タプルで `_pg_*` の対が無い唯一の項目が
  oversized-LOB でした。`PgOversizedLobRule` と `_pg_oversized_lob_warning` を追加し、両方が `core.assessor`
  に置いた 1 つの述語を読むようにしたので、Evaluation・Schema Conversion・UI の除外提案がリスク列について
  食い違うことはありません。
  - これは DSQL の制限のうち**再ロードでは取り消せない**唯一のものです — 値が入りません。だから go/no-go の
    段階での沈黙が問題でした。
- **`json` / `jsonb` が対象に入り、無制限の `varchar` も併せて入りました。** 下記参照: これらを除外していた
  根拠が誤りでした。
- **除外ダイアログが PostgreSQL ソースで正しい列を事前チェックします。** 隔離理由は DSQL の*型*を述べ、
  PostgreSQL → DSQL はこれらの型について恒等なので、MySQL のマップ(`mediumblob`→`bytea`)は何も当てられず、
  ダイアログは何も選択されない状態で開いていました。MySQL のマップに統合せず PostgreSQL のマップを別に
  持たせています: MySQL にも独自の `text` 型があり、今日このヘルパには到達できないものの、統合するとその
  除外が**正しさの前提**になってしまうためです。`jsonb` の理由が `json` の項目にも一致していた点も直しました。
- **マニュアルが「キャプチャ時の除外は Evaluation の `OVERSIZED_LOB` フラグが駆動する」と述べなくなりました。**
  `column.exclude.list` を追跡すると、**どちらのエンジンでも**そのような依存はありません: 除外は同じ型集合を
  読む Data Migration / CDC ステップのオプトインカードです。3 言語すべてで直しました(`DsqlSinkTask` の
  Javadoc に同じ文がありますが意図的に残しています — コメント 1 つのためにコネクタのソースを変えると
  `PLUGIN_VERSION` のバンプと稼働中 CDC スタックの Delete + Deploy サイクルが必要になります)。
- **復元・再取得された PostgreSQL セッションが「MySQL to Aurora DSQL」という題のレポートを出力しなくなりました。**
  ノートの根本原因(呼び出し元が渡さないエンジン既定値)を全数スイープして見つけました: `EvaluationResult` を
  組み直す 4 箇所が `source_type` を落としていたため、Schema Conversion で Generate を押す、いずれかの
  Refresh ボタンを押す、アプリを再起動してセッションを復元する — いずれでも Step-1 の成果物の題が誤りでした。
  その場で組み直す 3 箇所は `dataclasses.replace` を使うようにしたので、次にフィールドが追加されても同じことは
  起きません。

### 訂正 (ノートの結論が逆でした)

- **`json`/`jsonb` は 1 MiB の上限を免れません。** ノートはコードがこれらを除外したのが正しく、マニュアルの方が
  緩い記述だとし、根拠は測定値でした: 1,117,396 文字の text 値の `pg_column_size` が 4400、つまり圧縮された、と。
  その観測は事実ですが何も決めません:
  - DSQL は `json`/`jsonb` **だけでなく** `text`/`varchar`/`bpchar` も自動圧縮します。したがって圧縮は判別基準に
    なりません。圧縮が `json` を外す根拠なら `text` も同様に外すことになり、集合は空になります。
  - ドキュメントは 1 MiB の上限を `bytea`・`text`・`json`・`jsonb` に置き、`json`/`jsonb` についてはその上限が
    **圧縮後**のサイズに適用されると明記しています — 上限を取り除いたのではなく移したのです。
  - これは v0.1.468 が 1 リリースを費やして戻したのと同じ誤りです: 圧縮のプローブは文書化されたクォータに
    勝てません。ノートのとおりにすれば 3 言語の顧客向けドキュメントを緩めていたでしょう。
  つまりコードのコメントが誤りで、マニュアルが正しかったのです。集合は現在 `{text, bytea, json, jsonb}` に
  無制限の `character varying`(長さを見るので `varchar(50)` は対象外)を加えたもので、訂正した根拠をその隣に
  記録しました。

### 把握しているが変更しないこと

- CDC シンクの書き込み前 1 MiB ガードは **raw** のバイト長を測りますが、`json`/`jsonb` と `text` の文書化された
  上限は**圧縮後**のサイズ基準です。その間にある圧縮しやすいドキュメントは、DSQL なら受け付けたはずでも
  dead-letter されます。静かではありません(DLQ の深さ、Validation の欠落数)。閉じるには DSQL に裁定させる —
  書き込んでみて `54000` で dead-letter する — 必要があり、これは `PLUGIN_VERSION` のバンプと Delete + Deploy の
  インフラサイクルを要する意図的なコネクタ設計変更なので、ここに折り込まず独立した判断として残します。

## v0.1.491

PostgreSQL ソース経路の監査で 17 件が報告されました。17 件すべてをコードに対して再検証したうえで、
各件を独立した懐疑者 3 名が攻撃しました(読み取りは正しいか / 実際に再現するか / 提案された修正は妥当か)。
**16 件が成立し以下で修正、1 件は反証されたため現在の挙動を固定しました。** 監査自身の結論 3 件は
誤りだったため、そのまま実装せずここで訂正しています。

### 修正

- **マイグレーションから除外した列が Validation レポートから抜け落ちなくなりました。** `run_validation` は
  Validator が走る**前に**除外列を各 `TableDef` から取り除きます — 対象にデータがない列は全行で不一致に
  なるため、比較を正しくしているのはまさにこの除去です。しかし `checksum_excluded_columns` はその
  **すでに切り落とされた**リストから計算されるため、除外した列は比較にも「比較しなかった列」の開示にも
  現れませんでした: レポートは対象にその列のデータが一切ないという痕跡もなく
  `Data identical: yes (N/N tables matched)` とだけ出力していました。現在は除外情報が完了済みレポートに
  記録され(`TableValidationResult.migration_excluded_columns`)、テキスト/JSON レポートと準備状況パネルに
  明記されます。
  - **エンジン非依存 — MySQL も同様に影響を受けていました。** `_apply_column_exclusions` にエンジン分岐は
    ありません。
  - 判定は意図的に変えません: 列をスキップするのは正しく、沈黙だけが誤りでした。すべてのモードで報告し、
    理由と対処が FLOAT/JSON のケースと異なるため「比較しなかった」ではなく「対象にデータがない」と表現します。
- **長い CHECKSUM 検証が正常でも回収されなくなりました。** `_target_checksum` は `on_page` liveness フックを
  受け取りながら keyset ループへ渡しておらず、`_source_checksum_for` には引数自体がありませんでした — そのため
  単一列 PK のテーブル(大半)ではスキャン中**どちら側も**ウォッチドッグを叩きませんでした。その区間は他の文が
  一切挟まらないランの最長区間であり、`set_page_hook` が防ぐために存在する状況そのものです。
  - この件の素直なテストは無意味です: 隣の行数ヘルパーはすでにフックを渡しているため、「validate() 中に
    フックが鳴ったか」は欠陥がそのままでも通ります(修正を戻して確認 — それでも通過)。回帰テストは 2 つの
    チェックサムヘルパーを直接駆動します。
- **Schema Conversion は警告するのに Evaluation が黙っていた PostgreSQL の 3 条件を解消しました。** v1 の
  ルールセットが「MySQL 固有」として除外していましたが、ここで重要な区別はルールが MySQL の**型文字列**を
  読むか**構造フィールド**を読むかです:
  - `numeric(40,10)` が Evaluation で AUTO と読まれていました — Schema Conversion の `clamp_pg_numeric` が
    黙って丸めるにもかかわらず。`_DECIMAL_BASES` にはすでに `numeric` があり、共有ルールは元から PostgreSQL でも
    正しかったので、単に登録します。
  - PostgreSQL の**生成列**が Evaluation で「互換」と読まれていました — コンバータはそれが通常列になり最初の
    書き込みからドリフトすると警告するにもかかわらず。除外リストの docstring にも載っていませんでした。
  - **serial / identity** キーは Schema Conversion ではホットパーティションの推奨を受けますが Evaluation では
    受けていませんでした。
  - 後者 2 件は共有の MySQL クラスではなく PG 文言のルールにしました — そのテキストは「MySQL generated
    columns」「AUTO_INCREMENT」と言うので、リストに足すだけの修正では PostgreSQL の利用者の前に MySQL の機能を
    出すことになります。
- **主キーでない `serial` / identity 列がシーケンス DEFAULT を黙って失わなくなりました。**
  `pg_column_default_sql` は「主キー戦略が管理する」という前提であらゆる `nextval(...)` を警告なく捨てて
  いました — その前提はキー列にしか当てはまりません。PG のエンリッチが `auto_increment_column` を**主キーにのみ**
  設定するからです。それ以外のシーケンス列は identity も DEFAULT もなく対象に着地し、何も告げられないため、
  その列を省いた最初の INSERT は次の番号ではなく NULL を書きます。`auto_increment_column` ではなく**主キー基準**で
  判定するので、エンリッチされていないインベントリが自分のキー列について誤った文言の警告を出すことはありません。
- **CHECK 破棄の注意書きが式と再追加用の文を示すようになりました。** 従来の文面は式が「Evaluation に表示される」と
  していましたが事実ではなく(Evaluation は制約**名**のみ列挙します)、PostgreSQL の利用者に「MySQL の CHECK 式」の
  話をしていました。式は最初から取得済み(`CheckConstraintDef.expression`)で、どこにも表示されていなかっただけです。
  現在は各制約を式とともに出力し、そのまま実行できる
  `ALTER TABLE … ADD CONSTRAINT … CHECK (…) NOT VALID` を添えます。
  - CHECK を自動的に再出力することは**意図的に行いません**: DSQL は CHECK をサポートしますが、ソースの式が DSQL が
    受け付けない関数を使う可能性があり、制約の移送は(外部キーと同様に)独自の設計とライブ検証を要するロード後
    パイプラインです — 文言修正の副作用として入れるものではありません。
- **PostgreSQL CDC が WAL 保持を確認します — MySQL の binlog 保持チェックの対応物です。** CDC は Full Load の
  スナップショット時点に作成したスロットから再開し、有限の `max_slot_wal_keep_size` はソースがその WAL を破棄して
  スロットを無効化することを許します — MySQL のチェックが捕まえようとするものと**同じ**静かな Full Load→CDC の
  空白でありながら、まったく確認されていませんでした。同じ較正で WARN のみです(`-1` = 無制限 = PASS、不明 =
  INFO)。単位付き文字列を返す `SHOW` ではなく `pg_settings` から読みます。
  - `BINLOG_RETENTION` も PostgreSQL CDC モードに SKIP として戻ります: **弱い** Full Load レポートには SKIP として
    ありながら、強い方には無かったためです。
- **レプリケーションスロットの状態パネルがスタック名のドリフトで消えなくなりました。** モニタは可変のスタック名から
  スロット名を再導出していましたが、他のすべての PostgreSQL 経路(`dispatch_source_config`、
  `_drop_pg_source_replication`)は記録済み/デプロイ済みの名前を優先します — その理由はコメントにあります。
  導出名にはスタック名のハッシュが入るため、attach/rename/restore の後は存在しないスロットを読み、生きている正常な
  スロットについて WAL 圧力パネル全体が静かに消えていました。現在は phase プローブがすでに行っている同じ describe から
  デプロイ済みの `PgSlotName` を読みます。
- **Query Playground がソースエンジンの方言で解析します。** MySQL パーサをハードコードしていました。PostgreSQL の
  マイグレーションではこれは見た目の問題ではありません: `"user_name" || '@' || domain` は MySQL として解析すると
  `'user_name' OR '@' OR domain`、つまり**別のクエリ**になるのに AUTO(「レビュー不要」)と表示され、Test ボタンは
  それを実際の対象で実行します。PostgreSQL 専用構文(`@>`、`::jsonb`)は逆に解析に失敗して `OTHER` に落ち、
  テストすらできませんでした。MySQL 専用の書き換え(`ON DUPLICATE KEY UPDATE`、`JSON_UNQUOTE`)は PostgreSQL
  ソースではスキップし、解析エラーは正しいエンジン名を告げます。
- **PostgreSQL の事前チェック 4 件が正しい見出しに入ります。** `_PREREQ_CATEGORY_BY_CHECK` が(当時)18 個の
  チェック id のうち 12 個しかマップせず、参照は「Schema & Tables」にフォールバックするため、`wal_level`・
  レプリケーションロール・スロットの余裕・writer チェック — いずれもサーバ設定/権限 — がテーブル単位の準備状況として
  分類され、PostgreSQL CDC のランでは「Source Configuration」がほぼ空でした。ゲーティングはカテゴリに依存しないため
  機能上の問題はありませんでした。現在はマップが enum を網羅しているかをテストが断言します — チェック 5 件が静かに
  漏れた経路がそれです。
- **主キー戦略の案内が PostgreSQL の利用者に AUTO_INCREMENT の話をしません。** 共有の DSQL 制約フェーズは
  PostgreSQL ソースでも走り(エンリッチが serial/identity キーに `auto_increment_column` を設定)、そのため 3 つの
  戦略メッセージすべてがそのデータベースに存在しない MySQL の機能に言及していました。MySQL の文字列はバイト単位で
  同一に保たれます — コミット済みの変換スナップショットが固定しています。
- **ウォーターマークパネルが推測せず、判明しているエンジンを信頼します。** `bool(watermark.wal_lsn)` でエンジンを
  推論していましたが、PostgreSQL の Full-Load-only での LSN 読み取りは best-effort(権限がなければ `None`)なので、
  LSN が空で返った PostgreSQL のランは MySQL の binlog/GTID/server-UUID 行を描画し、binlog が存在しないソースに
  ついて「unavailable binlog coordinate」と報告していました。
- **PostgreSQL 列の非デフォルト COLLATE を取得して開示します。** `_reflect_tables` が `collation=None` を
  ハードコードし(SQLAlchemy が提供しません)MySQL のエンリッチャだけが埋めていたため、PostgreSQL ソースでは
  collation 警告が発火しえませんでした。大文字小文字/アクセントを無視する collation の列が DSQL の既定 collation の
  下に置かれ、`=`、`LIKE`、`ORDER BY`、UNIQUE の意味が変わるのに行数とチェックサムはすべて一致します。MySQL の
  `_ci` 接尾辞と違い PostgreSQL の `collname` は任意の名前で文字列から感度を読み取れないため、非デフォルトの
  collation はすべて報告します。
- **テキストレポートが比較対象がないのに「Drifted: no」と言わなくなりました。** 比較可能な座標がないとき
  `drifted` の既定値は `False` で、レポートはそれをカットオーバー前の書き込み凍結が保たれたか確認するたった 1 行に
  無条件の全面合格として出力していました — そしてそれが**すべての** PostgreSQL のランの状態です(共有スナップショットを
  守るため MySQL のプローブを意図的にスキップします)。現在は UI がすでにそうしているのと同じく `basis` から判定可能性を
  導出し、判定不能のメッセージはエンジン中立です。
  - 監査が提案した修正 — WAL LSN を読み前進をドリフトとみなす — は**実装しておらず**、すべきでもありません:
    アイドルな PostgreSQL ソースは自ら LSN を前進させるため(autovacuum、checkpoint、`wal_level=logical` の記録)、
    誰も書いていないソースにドリフトを報告します。既存のレポートを正直にすることが正しい修正であり、真の
    PostgreSQL ドリフト信号には静止状態で安全な座標が必要です。
- **適用後の対象型が分からないときも `timetz` がオフセット非依存のまま保たれます。** `timetz` の分岐が
  `if applied:` の内側にあったため、適用型を解決できなかったテーブルは両側とも生の `::text` レンダリングに
  落ちていました。CDC シンクは `timetz` を UTC 正規化して保存し(Debezium `ZonedTime`)Full Load はソースの
  オフセットを保持するため、CDC が書いた行すべてが誤 MISMATCH になりました — 正しいデータに対する阻害的な
  カットオーバー判定です。適用型は依然として優先されるので、`timetz` から意図的に remap した場合は尊重されます。
  - 監査が述べた原因(再接続が `target_type` を空にする)は誤りで、そうならないことを確認しました: Validation が
    読む時点で変換状態オブジェクトは必ず存在し、セッション復元はそれを再水和します。到達しうる経路は DDL 節が
    解析できない PK 戦略です。

### 変更なし (報告されたが現在の挙動が正しい)

- **`jsonb` はチェックサムに残ります。** 監査は `jsonb` を `json` とともに除外するよう求めました。そうしては
  いけません: PostgreSQL は `jsonb` を分解して保存し読み取り時に `jsonb_out` で再直列化するため、誰がその行を
  書いたかに関わらず — CDC シンクの compact 形式を含め — 両端が同じ正規テキストを出します。`json` はバイトを
  そのまま保持するので、エンジン間でバイト同一の形式がありません。チェックを広げれば、顧客が実際に使う型を
  唯一の値レベル検証から外すことになります。この区別はすでにテストが固定しており、再び「修正」されないよう根拠を
  その隣に記録しました。

## v0.1.490

### 修正

- **CDC の撤去が、より新しいデプロイのソース資格情報を削除できなくなりました。** 撤去はスタックを 30 秒ごとに
  ポーリングしますが UI は 5 秒ごとに再プローブするため、スタックが消えたあと最大 ~30 秒間は UI が既に新しい
  デプロイを提供でき、そのデプロイの `ensure_source_secret` が**同じ決定論的なシークレット名**に upsert します。
  すると走り続けていた cleanup が**そのシークレット**を削除予約し(7 日の復旧ウィンドウ)、デプロイは成功しても
  数分後の Start CDC で Debezium ソースが資格情報を読めず失敗します — 表面上は一般的な
  「&lt;connector&gt; entered FAILED state」で、自己修復もありません(Start パスはシークレットを再 upsert せず、
  コネクタは名前で読みます)。現在 cleanup は**撤去開始以降に書かれていない**シークレットだけを削除します。
  - **所有ではなく freshness です。** ここではタグや ARN では区別できません — 競合する upsert が**同じツール、
    同じスタック名**から来るため、どんな所有マーカーも両側で一致します。「私が撤去を始めたあとに書かれたか」だけが
    両者を分けます。
  - **安全側に倒れます。** 最終更新時刻が読めない場合はシークレットをそのまま残し、ログにそう記します —
    cleanup をスキップしても運用者が消せるシークレットが残るだけですが、誤って消すと**起動できず理由も告げない**
    パイプラインになります。タイムスタンプを渡さない既存の呼び出し側は**追加の API 呼び出しなし**で従来の挙動を
    保ちます。
  - 実装の**前に**、このガードが静かに fail-open しないことを確認しました: `secretsmanager:DescribeSecret` が
    稼働中の TaskRole 2 つとも **allowed** です(us-east-1 の `mysql-dsql-migrator`、ap-northeast-2 の
    `mysql-dsql-migrator-seoul` に対する `iam simulate-principal-policy`)。どちらのスタックも古い
    テンプレートリビジョンから作成されているため、これは重要な確認でした。

## v0.1.489

### 修正

- **テーブルピッカーが「すでに実行中の削除を開始せよ」と言わなくなりました。** `cdc_infra_prep_state` が
  **すべての**非安定スタック status を `"ready"` に畳み込むため、撤去中のスタックが CDC インフラの節に到達し、
  その対処として「delete the CDC infrastructure on the CDC step first」という**従えない**案内が表示され、
  やがて ~15〜25 分後に何の説明もなく解除されていました。このロックの前提もそこでは成り立ちません — ロックが
  存在する理由はスタックが各テーブルの**不変な Kafka トピックのパーティション数を所有**しているからで、
  消えつつあるスタックは何も所有していません。`DELETE_IN_PROGRESS` リテラル(および進行中の delete ジョブ)に
  限定し、**「あらゆる撤去」には一般化していません**: Stop CDC は MSK・トピック・そのパーティション計画を
  残す UPDATE なので、そこで解除するとテーブルを追加したあと永久に 1 パーティションで流れることになります —
  このロックが防いでいるまさにその害です。
- **特大 LOB 除外パネルが理由なしで凍結できなくなりました。** `lob_exclusion_lock` の phase タプルに
  `"unstable"`(すべての非安定 status の phase)が無かったため「ロックされていない、理由なし」を返していました
  が、パネルの呼び出し側はそれを選択ロックと OR で結合するので、カードは依然ロックされたまま**何の説明もなく**
  描画されていました。隣接するコメントがまさにそれを「起きてはならないこと」として述べており、同モジュールの
  兄弟集合には既に `"unstable"` が含まれていました。2 か所を修正しました: タプルが今回の事例を閉じ、呼び出し側が
  選択ロックの理由へフォールバックすることで、**次の**寄与者がこのクラスを再び開けないようにしました。

## v0.1.488

### 追加

- **オペレータが停止した実行が終端行を書くようになりました。** `_finalize_run` がキャンセルされた実行で
  黙って return していたため、監査ログには `run started` だけが残っていました — 直近 2 リリースが異常終了に
  ついて閉じたのと**同じ形**の空白ですが、よりによってオペレータは何が起きたか知っていて 6 週間後に読む人は
  知らないケースです。`run stopped` を `WARNING` で記録し(壊れたものはなく、ロード済みテーブルは保持されます
  が、部分的なターゲットは誰かが対処すべき事実です)、何個中何個がロードされたか、再実行が残りだけを埋めることを
  述べます。
- **停止 / キャンセルの要求自体も記録します。** どちらの停止も協調的なので、クリックから実行終了まで数分
  かかりえます。要求の行がないと、オペレータの停止と、その瞬間たまたま実行を終わらせたクラッシュを区別でき
  ません。Full Load は `stop requested`、Validation は `cancel requested` を記録します(スキップされた
  テーブルについては判定が生成されず、検証は読み取り専用なのでターゲットは変わっていないことも併記)。どちらも
  **クリックハンドラ**にあり、0.5 秒ごとに走るポーリングヘルパーにはありません。
- **stall watchdog が回収したジョブを監査します。** watchdog は沈黙のタイムアウト後に RUNNING のジョブを
  `FAILED` に反転させますが、**イベントを 1 つも残していませんでした** — 応答のないソース/ターゲットのために
  回収された実行が `run started` だけを残し、それを見ていたオペレータもいません。`core` は活動ログを import
  してはならないため、reaper は注入されたリスナーで各回収を知らせ、アプリがそれを `job stalled` 行に
  つなぎます(`SYSTEM` — watchdog は検証ジョブも回収します)。リスナーが例外を投げても回収自体は決して
  壊れません。
- **活動ログ自身の記録設定の変更を記録します。** `activity log level changed`、
  `activity log mirror changed` — 2 つの実行を比較する人が、静かな方が**そう設定されていた**のか単に暇だった
  のかを区別できます。CloudWatch ミラーを**切る**のは `WARNING` です(ECS ではそのミラーがタスク置き換えを
  越えて記録を生かす手段です)。そしてこの行は**ハンドラ削除の前に**発行されます — 後で記録すると、いま削除した
  シンクが唯一運べなかったイベントになり、CloudWatch のコピーが何の説明もなく終わってしまいます。

## v0.1.487

### 修正

- **テーブルループ内での実行レベルの中断も終端行を書くようになりました。** v0.1.484 はループ**以前**の区間
  だけを囲んでおり、残るケースを私は「マルチプロセス relay の経路」と説明しました — その説明は**推論であり、
  誤りでした。** 実際の失敗を追跡すると、同じプロセスの 1 フレーム内側でした:
  `run_full_load` → `_migrate_tables_in_parallel` → `recreate` → `SchemaApplyError`。置き換え対象の
  テーブルをまだ参照しているターゲットの外部キーがあるとき、ループ自身の実行レベル DROP+再作成の事前パスで
  raise します。この raise は `_finalize_run` をスキップするため、終端行が 1 つも書かれませんでした —
  前回の修正が無くそうとしていた、まさにその「ぶら下がった `run started`」です。現在は bracket がループまで
  覆いますが、**何も完了していない場合**に限定します。テーブルが既にロードされていれば、テーブルごとの
  `load table` 行と `_finalize_run` の `run incomplete` が既に事情を伝えるため、実行レベルの行をもう 1 つ
  残すのはこのログがこれまで取り除いてきた重複報告になります。
  - **推論ではなく実際の失敗を再現して検証しました** — ライブの Aurora MySQL ソースと Aurora DSQL
    ターゲットに、ブロックする外部キーを意図的に再作成して再現し、行が現れ、ブロックしている制約の名前を
    記し、1 行も書き込まれていないことを述べ、`FAILURE` の 1 行であることを確認しました。

## v0.1.486

### 修正

- **`DeletesApplied` が 1 件のソース DELETE を 2 と数えていました。** Debezium は同じ削除行に対して `op=d`
  エンベロープと**トゥームストーン**の**両方**を送ります(`tombstones.on.delete` は既定で on)。シンクの
  applied-ops カウンタは「delete か?」だけを見ていたため、それぞれで加算していました。ライブ実測
  (`ecommerce.order_items`): ソースで挿入 3 / 更新 1 / 削除 1 なのに `InsertsApplied 3`、
  `UpdatesApplied 1`、`DeletesApplied 2` と報告されました。これはメトリクス自身の定義(「適用した delete
  の数」)と矛盾します — トゥームストーンは新たに適用するものがなく(同じキーへの冪等な DELETE で、行は
  1 つだけ削除される) — ソースの DML 数との比較も壊れ、**delete だけがちょうど 2 倍**に見えていました。
  ツールの per-table migration status 表にも 2 倍の値がそのまま表示されていました。
  - `ChangeEvent` がトゥームストーンのフラグを持ち(キーのみで値が null の経路でのみ設定)、`recordOps` が
    それをスキップします。**適用経路は不変です** — トゥームストーンを適用から外すとキーのみのケースとログ
    コンパクションの契約が壊れるため、従来どおり適用し、計数だけを変更しました。`recordOps` は適用の**後**に
    走るので順序に影響はなく、トゥームストーンは `source.ts_ms` を持たず lag のゲートが既にスキップして
    いたため `ReplicationLagMs` にも影響しません。
  - `sourceTsMs == 0` をプロキシに使う方法は採りませんでした — コード自身のコメントが述べるとおり `op=d`
    エンベロープも `ts_ms` を欠くことがあり、その判定では実際の delete を静かに取りこぼします。
  - コネクタプラグインの `PLUGIN_VERSION` は `v41` です。シンク ZIP の内容が変わったため、稼働中の
    cdc-stack がこれを取り込むには **Delete + Deploy infrastructure** が必要です — Start CDC だけでは
    プラグインは再登録されません。

## v0.1.485

### 変更

- **ログレベルを上げると実際にトラブルシューティングの役に立つようになりました。** Settings タブのレベル
  切り替えは元から**適用はされていました** — 変えるものがほとんど無かっただけです。していたのは例外を渡した
  失敗イベントにスタックトレースを付けることだけで、**61 か所の呼び出しのうち 3 か所**しか例外を渡して
  いませんでした。そのため参加者がスキーマ適用・CDC デプロイ・外部キーのパスで詰まって DEBUG に変えても、
  ログは**1 バイトも**変わりませんでした。2 点を変更しました:
  - **切り替えがデータパスのロガーも上げます。** 「何が移動している最中に壊れたか」に答えるトレースは
    **既に存在していました** — keyset エクスポートのページごと、インポートのバッチごとに DEBUG 1 行で、
    テーブル、進行中の PK 範囲、試行/挿入/スキップ行数、conflict モード、OCC リトライ回数を記録します。
    ところがこれは `dsql_migrator` パッケージロガーに付いており、**起動時**の
    `DSQL_MIGRATOR_LOG_LEVEL` でしか設定できないため、ワークショップ参加者には有効化できませんでした。
    今は 1 つの切り替えが両方を動かします。これらの行はコンテナログ(stdout → ECS の CloudWatch Logs)に
    出力され、ダウンロード可能なアクティビティファイルは監査記録のまま保たれます。
  - **さらに 6 か所の失敗地点が例外を転送します。** これで実際に失敗が起きる場所で DEBUG がスタック
    トレースを付けます: CDC ライフサイクルのラッパー(デプロイ/開始/停止/撤去の失敗 — 運用者が最も詰まり
    やすい操作で、例外を手にしながら捨てていました)、identity シーケンス同期 2 か所、外部キー適用の失敗
    3 か所。
  - タブの説明も、DEBUG が何を有効にしその行がどこへ出るかを述べるよう変更しました(以前: 「DEBUG adds
    failure stacktraces to the activity log」)。

### セキュリティ

- **自然キーの主キー値が DEBUG トレースに現れなくなりました。** エクスポート/インポートのトレースは進行中の
  PK **範囲**を記します。以前は環境変数と再起動でしか到達できなかったため、docstring 自身が自然キーの主キーを
  「運用者のリスク」と書いていましたが、Settings の切り替えがワンクリックでこれを有効にする今、メール
  アドレスや口座番号の範囲がクリック 1 回の距離に置かれることになります。範囲も隔離された行の主キーと**同じ
  withholding 規則**を使います: 代理キー(整数/bool/UUID)は表示、それ以外は `<withheld>`。

## v0.1.484

### 追加

- **テーブルループに入る前に終了した実行が、終端の監査行を書くようになりました。** ウォーターマークの取得から
  CDC のレプリケーションスロット、ビュー / 外部キーの事前ドロップまでを囲み、失敗時に `run failed`
  (`FAILURE`)を記録します — 理由を示し、**1 行も書き込まれていない**ことを併記した上で、例外はそのまま
  再送出します。1 セッション中にライブで 3 回再現しました: DROP+再作成を妨げたターゲットの外部キー、そして
  `wal_level` が `replica` だったため作成できなかった PostgreSQL のレプリケーションスロット(2 回)。
  いずれも名前を挙げられる原因があり、全チャンクが `PENDING` のままで、アクティビティログには
  `run started` だけがあり終端行は皆無でした。理由は `log_activity` が最初の行に縮小するため、ドライバの
  メッセージが行の値を持ち込むことはできません(Property 7)。
  - **範囲 — ギャップ全体ではないので明記します:** これは**インプロセス**の pre-loop 区間を覆います。
    マルチプロセスのテーブルワーカーから relay された失敗は別経路で、依然として実行レベルの行を残しません。
    上記の MySQL 外部キーの事例はその経路でジョブに伝えられました。

## v0.1.483

### セキュリティ

- **隔離された行の主キーの値がログに残らなくなりました。** ローダーがすべてのキー列を `!r` で描画していた
  ため(`core/batched_import.py`)、自然キーの主キー — メールアドレス、口座番号、個人識別番号 — が
  ダウンロード可能なエラーログ、アクティビティログ、そしてその CloudWatch ミラーに**そのまま**書かれて
  いました。すぐ次の行ではドライバの行値ダンプを同じレコードに入れないよう注意している、まさにその関数の中で
  の Property 7 違反でした。列**名**は常に残し(無ければ行を特定できません)、**値**は代理キー
  (整数/bool/UUID)のみ表示し、それ以外は `col=<withheld>` とします。CDC 側が dead-letter レコードの
  主キーに既に適用していた規則です。
- **生のドライバメッセージが行の値をログに持ち込めなくなりました。** 複数の呼び出し箇所が例外をそのまま
  補間しており(`detail=f"Apply failed: {exc}"`)、psycopg の `str(exc)` はサーバーの `DETAIL:` /
  `Failing row contains (...)` 行 — 問題となった行の列の値 — を保持します。現在 `log_activity` は
  すべての `detail` を**最初の行だけ**に縮小し(実行可能なメッセージがある場所)、空白を畳んで 1 イベントが
  1 行に収まるようにし、長さを制限します。呼び出し側ごとではなく**中央で**強制するため、将来の呼び出し箇所が
  これを復活させることはできません。
- **失敗したジョブの永続化エラーが、docstring がずっと主張してきたとおり redact されます。**
  `JobManager._mark_failed` が `f"{type(exc).__name__}: {exc}"` を保存した後レコードをジョブストアに
  永続化していたため、行値ダンプを含む生のテキストがプロセスより長く残っていました。現在は最初の行だけです。

### 追加

- **カットオーバーの承認ログが、何を承認したのか — 参照整合性の状態 — を記録します。** アクティビティログ
  だけを読んでも、Cut over 画面が存在する理由であるその問いに答えられませんでした: ターゲットは外部キーが
  強制された状態で本番に切り替わったのか? 放棄のクリックは**何も記録せず**、承認行は外部キーに言及せず、
  適用行の**不在**は 4 つの状況(スキーマに外部キーが無い/適用済み/未実行/放棄)と区別できませんでした。
  現在は「cut over acknowledged」がその 4 つのどれかを(適用/未適用の数、orphan によるスキップ数と失敗数を
  含めて)記し、identity シーケンスを進めたかどうかも併記します。「外部キーなしでカットオーバー」の選択は
  独立した `WARNING` 行です — その画面で**後から再構成できない唯一の判断**です。
- **Start CDC が resume point を記録します。** 監査 detail がスタック名だけだったため、ダウンロードした
  ログでは CDC が開始されたことは分かっても**どこからか**は分かりませんでした — コネクタ自身のオフセットは
  消費され、deploy ログはアクションごとの一時的な記録です。現在は Full Load のウォーターマーク行と**同じ
  優先順位**で座標を記します(GTID → `binlog file:pos` → WAL LSN)。同じログの 2 行が 2 通りに表記される
  ことがなくなります。開始モード、強制初期スナップショット、レプリケーションから除外された列数も併記します。
  ウォーターマークが無い場合はその事実を**明示**します — ソースの**現在位置**から始まるため、それ以前に
  書かれた変更はレプリケートされないと。座標の不在はそれを示唆するだけで、読み手が気づかなければならない
  ケースだからです。
- **オブジェクト単位の「Apply to target」ボタンが、何を適用したかを記録します。** 一括パスは全オブジェクトを
  記録していたのに、このボタンは `run_schema_apply` に結果コールバックを渡していませんでした — しかも
  これは**編集されたオブジェクトを強制 REPLACE** してテーブルを drop・再作成する経路です。最も破壊的な
  単一オブジェクト操作が、記録を残さない唯一の操作でした。現在は両経路が 1 つのロガーを共有するため、
  どちらのボタンでも同じ行が残ります。
- **`ActivityStatus.WARNING`** — 既存 4 状態に欠けていた、較正された中間です。失敗はしていないが日常的でも
  ないイベント(不変条件の放棄、オペレータによる停止、ログシンクの無効化)のためのものです。`INFO` は読み手が
  見つけるべきまさにその行を埋めてしまい、`FAILURE` は何かが壊れたと主張します。`logging.WARNING` に
  マップされます。

### 変更

- **アクティビティログのタブは DEBUG と INFO のみを提供します。** 失敗以外のすべての監査イベントが `INFO`
  なので、`WARNING` や `ERROR` を選ぶことはノイズを絞ることではなく**監査記録を捨てること**でしかありません
  でした。そのタブでオペレータが望むことではありません。
- **カットオーバーの外部キーパスがカットオーバーのイベントとして記録されます。** 共有の監査行が実行場所で
  パラメータ化されます。カットオーバーでは `validation` カテゴリ、`apply foreign keys (cut-over)` という
  アクション名で残り、detail にも明記します。CDC マイグレーションではこのパスは**カットオーバーでのみ**
  実行されるため(ロード後のパスは no-op)、マーカー無しで `full_load` に記録すると repoint 直前の最も
  重要な事実がロード中に起きたことのように読めていました — 同じ画面の identity シーケンス同期は既に
  `validation` に `(cut-over)` として記録していたにもかかわらず。パスごとの行は依然として正確に 1 つで、
  カテゴリとラベルだけが変わります。

## v0.1.482

### 修正

- **Start over が直前に書き込んだマルチスタック CDC 撤去キューを消してしまい、複数スタックの撤去でも
  1 つ目が終わった時点で課金停止を宣言していました。** キューを書く唯一のコードがセッションリセットと
  **同じ同期ハンドラ**で実行されます(ダイアログが CDC 撤去を呼び、続けてリセット)。そのため 1 つの
  イベント内で書かれて消されていました — 毎回です。結果として
  `teardown_queue_progress`・`next_unfinished_teardown`・`advance_cdc_teardown` は本番では
  デッドコードで、キューを手で設定するテストからのみ到達可能でした。バナーは「1 of 3」を言ったことがなく、
  次のスタックへ進むこともなく、完了通知は追跡中のスタック 1 つだけを挙げていました — 残りはまだ削除中で
  MSK / NAT の課金も続いている間に。現在はキューと完了記録がリセットを越えて保持されます。両フィールドの
  docstring は元々「保持される」と主張していました。
- **CDC 撤去が事前チェックを、ひいては Full Load をブロックしなくなりました。** ゲートが
  `DELETE_IN_PROGRESS` をライブなコネクタ操作と一緒に扱い、「A migration operation is in progress」と
  説明していました。事前チェックのレポートが無いと `full_load_run_guard_reason` がロード開始を拒否するため、
  ~15〜45 分の撤去が**誤った理由**の裏で静かにメインフローを止め、スタックが消えると何の説明もなく解除されて
  いました。現在はインフラ作成が既に除外されていたのと**まったく同じ理由**で撤去も除外します: 何もストリーム
  しておらず、コネクタも存在せず、ロードも走っていないので、その時間はまさにチェックを再実行するための時間
  です。ゲートの両側に修正が必要でした — status と、`kind="delete"` のために
  `cdc_streaming_started` が True を返すセッション内 delete ジョブです。**Stop CDC
  (`UPDATE_IN_PROGRESS`)は引き続きブロックします**: MSK・トピック・不変のパーティション計画をそのまま
  残すため、実際にライブなパイプライン操作です。
- **Prerequisites が削除中・失敗した cdc-stack を緑で塗らなくなりました。** この画面の "ready" 状態は
  **すべての**非安定 CloudFormation status を 1 つに畳み込みます(安定は `CREATE_COMPLETE` /
  `UPDATE_COMPLETE` / `UPDATE_ROLLBACK_COMPLETE` / `IMPORT_COMPLETE` のみ)。そのため撤去中のスタックや
  `ROLLBACK_COMPLETE` / `CREATE_FAILED` / `DELETE_FAILED` で止まったスタックが、緑の success ボックスと
  positive な "Ready" バッジで「already deployed, so there is nothing to provision here」と案内されて
  いました — 1 つ下のサブステップの CDC カードは同じ状態を読んで「CDC infrastructure is being deleted」と
  正しく言っているのに。1 つの画面が自分自身と矛盾していたわけです。現在はバッジ・トーン・文言を CDC カードが
  使うのと**同じ純粋ヘルパー**で raw status から作り、status が自力で変わりうる間は再ポーリングします。
  畳み込み自体は変えていないのでデプロイフォームも隠したままです(同名の削除中スタックへの `CreateStack` は
  どうせ拒否されます)。Delete ボタンは追加していません — 1 つ下のサブステップに既にあります。
- **正常に進行中の削除を失敗と診断しなくなりました。** 「leftover infrastructure needs cleanup」パネル
  2 か所とアプリ全体の撤去バナーが、in-flight な status(`DELETE_IN_PROGRESS`、
  `ROLLBACK_IN_PROGRESS`、`UPDATE_ROLLBACK_IN_PROGRESS`)を失敗として扱っていました — 本当に詰まって
  いるものと同じ「アタッチ不可」バケットを共有しているためです。パネルは「a previous teardown did not
  finish」と述べ、CloudFormation コンソールでの `Retain resources` を勧めていましたが、それは削除が
  まさにきれいに取り除こうとしている MSK / NAT リソースを放置せよという意味で、コストを止めるという目的と
  正反対です。バナーは単に動作中の撤去を「CDC teardown failed — action needed」と言っていました。現在は
  2 つのケースを分け、進行中のものは error ではなく warning の重大度で「進行中」と説明します。
- **撤去失敗バナーが `DELETE_FAILED` を断定せず、観測した status を報告します。** すべての失敗撤去に対して
  その status を明示しており、ジョブがタイムアウトした場合や再起動後にスタックが `ROLLBACK_COMPLETE` の
  状態で整合された場合まで含まれていました — コンソールに出たことのない status を探させていたわけです。
  現在は観測した status をそのまま出し、読めていない場合は「最後に報告された状態は完了した削除ではない」と
  だけ述べます。
- **CDC デプロイ失敗時に、既に手元にあった CloudFormation の理由を報告します。** 通知は `job_error` を
  「再起動で中断されたジョブか」を判定するためだけに読み、2 回目の Delete を勧める汎用文で置き換えて
  いました — そのためクォータ、egress の無いサブネット、IAM の不足といった**名前を挙げられる**理由で失敗した
  スタックにも定型文が表示されていました。現在は実際の原因を付け加えます。
- **ジョブ記録が失われても poll が永久に止まりません。** Full Load と Validation の poller は再描画時にのみ
  再武装する one-shot チェーンなので、`except JobNotFoundError: return` がセッションの残り全体でチェーンを
  殺していました: ロードカードはスピナー付きで「In progress」のまま、外部キーカードはカウンタで固まり、
  Validation は解消しえない Cancel ボタンとともに IN_PROGRESS に座っていました — `session_persistence` の
  整合は再起動時にしか走りません。現在は(外部キーのパスが動作中なら)再武装するか、終端として整合して
  フル refresh を 1 回行います。CDC デプロイ poller の「ジョブ喪失」経路も、空になる領域だけを refresh
  するのではなくカード全体を refresh してスタックを再プローブします。AST テストがこのクラス全体を固定
  します: one-shot poller の `JobNotFoundError` ハンドラは bare return できません。
- **AI パネルのチャット tick を deactivate ではなく cancel します。** nicegui のタイマーループは `active` を
  コールバックを呼ぶかの判断にしか使わず、ループ自体は `cancel()` が実行されるまで起き続けます。3 つの終了
  経路すべてが deactivate のみだったため、チャットターンごとに 8.33 Hz の asyncio タスクが 1 つ蓄積し、
  それぞれがクロージャで返答全体を保持していました — UI を提供するまさにその イベントループ上で、会話が
  生きている限り。

### 備考

- 「bare repeating `ui.timer` のクラッシュ」という報告は**調査の結果、反証**されたため何も変更していません。
  前提(nicegui の `Timer._run_in_loop` がループ外でスロットコンテキストを取得する)は `nicegui/timer.py`
  については事実ですが、`ui.timer` が実際に生成するのは **element サブクラス**で、こちらは
  `_handle_delete()` で cancel し、`_should_stop()` に `is_deleted` を含みます。アンカーが破棄されると
  タイマーはキャンセルされるので次の tick も例外もありません(固定された nicegui 版で実ブラウザにより
  約 58,000 回の create/destroy サイクルを回して確認)。調査ではむしろ逆の危険が判明しました —
  `_run_in_loop` は例外を捕まえてポーリングを続けるが one-shot チェーンはそうではない — それが上記の
  「ジョブ喪失」修正です。

## v0.1.481

### 追加

- **Reload specific tables — 正常に完了したテーブルを範囲を絞って再ロードできます。** テーブルごとの
  「Reload」ボタンは隔離(quarantine)カードにしかなく、破棄行なしでロードされたテーブルには範囲を絞った
  操作が一切ありませんでした。しかも一度ロードするとテーブルピッカーはロックされます(「Use 'Start over'
  to migrate a different set of tables」)。そのため 1 つのテーブルのスキーマを再適用したあと(REPLACE は
  drop して再作成するので、そのテーブルは**空**になります)、残る選択肢は全テーブルの「Re-run Full Load」
  (ソース全体の再読み込み)か、評価・変換の編集・CDC 入力まで捨てる Start over だけでした。完了した実行に
  **「Reload specific tables…」** を追加しました。リトライ経路と同じ確認チェックリストを、ロード済み
  テーブルの範囲で開き、**何もチェックされていない状態**で始めます(「specific」と書かれたボタンが全体の
  再ロードを準備してはいけません)。エンジンは既にこの範囲実行に対応しており — 隔離 Reload と同じ経路で、
  実行の**元の watermark を維持**するため後続の CDC 開始も引き続き gapless です — 今回の変更は欠けていた
  入口を補うだけです。CDC がストリーミング中のとき、および接続が未検証のときは無効化され、理由は
  ツールチップに表示されます。

### 修正

- **ターゲットテーブルが消えた状況を、独立した、より高い重大度として報告します。** CDC シンクが書き込む
  テーブルが消えると(ライブストリーム中の Schema Conversion REPLACE、またはツール外の `DROP`)、DSQL は
  `42P01` を返しますが、これはシンクの transient 判定(`40001` / `08*` / `57*` / null ステート)に
  該当しません。つまり permanent として扱われ、そのテーブルの全イベントがオフセットのコミットとともに
  dead-letter に送られ、リトライも再生もありません。ところが `42P01` はドリフトマップに無く、**最も
  破壊的な失敗が最も静かでした** — バナーも出ず、レコード 50 件未満では DLQ バッジすら amber になりません。
  `42P01` / `3F000` を新しい `MISSING_TABLE` 種別にマッピングしました。唯一の**ターゲット側**の種別であり、
  error トーン(描画されている間に実際に行が失われているので「注意してください」は誤った重大度)、
  当てはまらないソース変更の文言ではなく専用ヘッダー(「Target table missing — rows are being lost」)、
  そして固有の復旧案内を持ちます: ストリームはこれを癒せないので、CDC を止め、テーブルの存在を確認し、
  そのテーブルだけ再ロードし、Validation でギャップの解消を証明する、という案内です。`add-column` の
  「Fix target schema…」はここには出ません — `ALTER … ADD COLUMN` では存在しないテーブルは直せません。
- **再起動後、Schema Conversion が CDC について沈黙しなくなりました。** CDC ストリーミング中のスキーマ
  適用をブロックするガードは `cdc_controller` / `cdc_stack_phase` を読みますが、**どちらもスナップショットに
  保存されません** — 保存されるのは `cdc_connector_names` だけで、3 つとも Data Migration の CDC サブ
  ステップの描画時にしか書かれません。そのため UI 再起動後にそのまま Schema Conversion へ来た運用者は、
  AWS 上でパイプラインがまだ動いているのに**何も表示されず**、破壊的な REPLACE が一般的な確認だけで
  進んでいました。この「記録はあるが今セッションでは未確認」という状態を表示します(「CDC may still be
  streaming — this session hasn't checked」) — 危険、実行すべき確認、そして CDC を既に撤去済みなら
  この通知は古い、という点まで併せて伝えます。**ブロックではなく警告**にしたのは意図的です。ツール外での
  撤去によって残ったコネクタ名が運用者を永久に閉じ込めかねないためです(実際に、12 時間前に削除された
  スタックに対して「CDC is streaming」と警告した例があります)。AWS 呼び出しは追加していません — この画面は
  refresh ごとに再描画されます。

## v0.1.480

### 修正

- **Schema Conversion の編集がスナップショットに保存されず、タスク再起動で静かに戻る可能性がありました。**
  `capture_session_snapshot` は当初から `edited_target_ddls`・`preserve_foreign_keys`・
  `ticked_node_ids` を記録していましたが、スナップショットを**書くかどうか**を判断する dirty-check
  (`session_signature`)がこの 3 つを一切見ていませんでした。そのため編集だけの変更では署名が変わらず、
  保存自体がスキップされていました。テーブルごとの主キー選択はこの DDL 以外に保存先がないため、
  サーバー生成(IDENTITY)キーの選択や外部キー保存の解除が Fargate タスク置き換えで失われていました
  (他の状態が偶然一緒に変わらなかった場合)。カットオーバーの "Sync identity sequences" はその DDL から
  導出されるため、ランブックからその項目ごと消えていました。署名に 3 つ分の軽量な項を追加しました
  (キー名 + ペアの hash。DDL 本文は入れないため、ポーリングごとのコストは dict 走査にとどまり、大きな
  インベントリが refresh ごとに再シリアライズされることもありません)。
  - 同じ症状について報告された診断(再起動でカットオーバーのゲートが数える評価/変換状態が空になる)は
    **原因ではなく**、その部分も変更していません。スナップショットはインベントリ・編集済み DDL・外部キー
    保存フラグを実際に復元し、本物の capture → JSON → 復元を新しい状態オブジェクトに適用しても
    カットオーバーの 2 つのカウントは保たれます。これを固定するテストを新規に追加しました(従来は
    これを確認するテストがありませんでした)。
- **カットオーバーのランブックが空のまま描画され「もう何もすることがない」ように読めていました。**
  2 つのゲートのカウントは、本当に適用するものがない場合と、ステップ 1/2 のスキーマ入力がこのセッションに
  ない場合の**両方**で 0 になり、0 だとその操作が隠れます。つまり参照整合性を強制するかどうかを決める
  画面で「完了」と「判断できない」が同じ見た目でした。この 2 つの 0 を区別します。ランブックは欠けている
  入力と復旧方法を示す警告を表示し、完了ゲートは新しい `"unknown"` を返して "I've cut over" をソフト
  ブロックします(既存の「外部キーなしでカットオーバー」オプトアウトで通過できるため、行き止まりには
  なりません)。カウント関数自体は変更していません — 外部キーがないスキーマや既定の整数 PK 戦略で 0 に
  なるのは正しく、そのまま固定されています。ターゲットカタログの probe は追加していません。このカウントは
  ソースインベントリと変換選択から FK パスが**実際に生成する**数と一致しなければならず、
  `pg_constraint` の読み取りではそれを再構成できないうえ、この画面は refresh ごとに再描画されるため
  ターゲットをスキャンしてはいけません。
- **カットオーバーの "I have frozen source writes and CDC has drained to zero lag" のチェックが
  勝手に外れなくなりました。** ゲートの記憶がレンダーのローカル変数だけで、チェックボックスに値が
  束縛されていなかったため、あらゆる `refresh()` — 外部キー適用の完了時の refresh、実行中の再クリック時の
  refresh を含む — でチェックが外れた状態で再描画され、ボタンも再び無効化されていました。しかもそれは
  画面自身が勧める再試行の経路(「orphan 行を解決してから Apply foreign keys をもう一度 — 冪等です」)
  でした。外部キーを適用してもソースの凍結は解けないので、その申告は後からでも依然として真です。現在は
  `ValidationState` にラッチされ、後からチェックを外せばボタンは再び無効化されます。スナップショットには
  **意図的に保存しません** — 書き込みが凍結されているという主張が数時間後に復元されたセッションまで
  生き残ってはいけません — そして状態が古くなり得るすべての契機(新しい検証結果、再実行、ターゲット
  スキーマの REPLACE、Start over)で解除されます。
- **Bedrock プリフライトのフォールバックモデルが、まさにそれを用意した状況で一度も到達していませんでした。**
  フォールバックは `MODEL_NOT_ENABLED` のときだけ試されていましたが、Bedrock は「このアカウントでは
  利用できないモデル」を `AccessDeniedException` で返します。そのためチェーンがスキップされ、運用者には
  すでに正しい `bedrock:InvokeModel` 権限を直すよう促す誤った案内が表示されていました(実測:
  `global.` プロファイルはアカウントで拒否され、同じ資格情報で別モデルは正常応答)。認可の判定が曖昧な
  拒否コード(`AccessDeniedException` / `AccessDenied` / `UnauthorizedException`)はフォールバックまで
  進みます。資格情報系の拒否(期限切れトークン、署名不正)は別のモデルでは解決しないため、従来どおり
  即座に返します。分類は依然としてエラー**コード**のみで、メッセージ本文は読みません(Property 7)。
  2 つのケースは**結果**で区別します。フォールバックが応答すれば、設定されたモデルはアカウントに未付与か、
  このデプロイの `BedrockModelArns` の範囲外です(メッセージに両方を明示)。フォールバックも拒否された
  場合は、判定は設定されたモデルの元の `ACCESS_DENIED` 理由のままです。
  - **併せて:** フォールバックで通ったプリフライトは、そのモデルを実際に採用します。従来は成功と報告し
    ながら拒否されたモデルを設定に残していたため、実際の呼び出しはすべて失敗していました — 動くモデルが
    あることを証明しただけで、誰もそれを使いませんでした。ステータス行・トースト・ドロップダウンがすべて
    置き換えを示し、検証状態は未検証に戻るので、緑を装うことはありません。
  - `deploy/cloudformation.yaml` の運用者向け IAM コメントと `.kiro` 仕様のエラーマッピングも同じ誤った
    前提を述べていたため、あわせて修正しました。

### 削除

- `target_lag_seconds`(MSK Connect コントローラ)を削除しました。export されていましたが、アプリ内に
  呼び出し箇所がありませんでした。テーブルごとの "Stream lag" は `ReplicationLagMs`、ヘッドラインは
  コネクタ状態の `lag_seconds` を使うため、この関数がしていたのは「ターゲットの `max(ts)` から遅延を
  計算する経路がどこかにある」という誤解を読み手に残すことだけでした。テスト 5 件も併せて削除しました
  (誰も実行しないコードの振る舞いを保証していました)。

## v0.1.479

### 削除

- **Cut over ステップの「Ask AI DBA about cut over」セクションを削除しました。** その文言は
  「grounded on your real validation, CDC and identity-sync state」として GO/HOLD の判定と repoint
  レシピを約束しており、その根拠自体は存在していました（ターゲット座標、直近の検証結果の
  matched/missing/extra、移行パス、ソースのドリフト、identity-sync の結果と `23505` のリスク）。
  しかし**外部キーの状態**は一度も含まれていませんでした — この画面で GO/HOLD を実際に決める事実で
  あり、カットオーバーは CDC 移行が先送りした外部キーを適用する、まさにその段階です。それを知らない
  まま、カットオーバーについて権威があるように聞こえる回答をするのは、提供しないより悪いので、
  補完ではなく削除を選びました。
  - 孤立したコードは残していません: `cutover_ai_facts`（根拠の生成）と
    `AssessmentStrategist.stream_cutover_chat`（その唯一の入口）も削除し、
    `build_cutover_screen` で未使用になった AI パラメータ 3 つと `app.py` が渡していた引数も整理
    しました。読む人だけが悩む死んだコードは節約ではありません。
  - Cut over ステップは引き続き**アクティビティフィード**に記録します（`ai_post_event`）。消えたのは
    チャットだけです。
  - AI アシスタントは他の場所ではそのまま動作します — Evaluation、Schema Conversion、隔離の説明、
    CDC/DLQ の画面は変更していません。

### テスト

- 3896 件成功。ボタンの存在を固定していたテストを、その逆に置き換えました — セクションと**両方の
  根拠ヘルパー**が消えたままであることを要求するので、半分だけ配線された状態で戻ってくることは
  できません — またコメント行を除外し、削除理由を記したコメントに引っかからないようにしました。
  ミューテーション 3 件すべて検出: セクションの復活、各ヘルパーを死んだコードとして残す場合。

## v0.1.478

### 変更

- **Start CDC を妨げる外部キーの削除が Start CDC ダイアログ内で完結し、ダイアログは閉じなくなりました。**
  以前は **Remove foreign keys** を押すと削除後にダイアログが閉じ、「reopen Start CDC to continue」と
  案内していました — 2 クリックで済む作業が 4 クリックになり、直前に計算したプリフライト結果
  （バイナリログの再開プローブ、接続チェック）を捨てることになります。現在はブロックの通知が
  *「N foreign key(s) removed — ready to start」* に置き換わり、**その場で Start CDC が有効化**され、
  次のクリックが本来やりたかったクリックになります。
  - **部分的な失敗**では Start は**ロックされたまま**で、どの状態かを伝えます（「N removed, M
    failed」）。残った外部キーは、シンクが順序の狂った子行を恒久的かつ静かにデッドレター化
    （`23503`）する原因になるため、これを軽い警告にはできません。
  - **Cancel** は削除が行われていた場合に CDC カードを更新します: 担当者が引き返しても削除は実際に
    起きており、以前はダイアログが閉じることでその更新が暗黙に行われていました。

- **`0.1.477` を 3 つのレジストリに公開・デプロイ**し、`ContainerImageUri` のデフォルトを repoint
  しました。
  - `mysql-dsql-migrator`（us-east-1）: `app:58` -> `app:59`、1/1、ALB ターゲット `healthy`。
  - `mysql-dsql-migrator-seoul`（ap-northeast-2）: `app:104` -> `app:105`。

### テスト

- 3899 件成功（+2）。新しいテストはソースを grep せず、NiceGUI のダブルで**実際のダイアログを動かし**
  Remove をクリックします: ダイアログが閉じないこと、Start が有効になること、部分的失敗では無効の
  ままであることを確認します。ミューテーション 4 件すべて検出。grep では不十分でした — この変更中に
  Cancel の修正が**別のダイアログ**（`_open_cdc_infra_dialog`、ボタン行が同一）に入り、
  undefined-globals ガードだけがそれを検出しました。

## v0.1.477

### 修正

- **CDC インフラのデプロイが、約 4 分の処理に対して 15〜20 分を案内しなくなりました。**
  「Stack creation submitted — this provisions MSK (~15-20 min)」は、テンプレートが *provisioned*
  MSK クラスタを作成していた時代の値です。MSK Serverless では実際の実行 2 回が **3 分 34 秒**、
  **4 分 7 秒**で完了しました（後者は実際のアクティビティログの
  `deploy CDC infrastructure … completed in 4m 7s` の行）。3〜5 倍の過大見積もりは無害な余裕では
  ありません: 担当者は画面を離れ、次に **Start CDC** を押す必要があるデプロイが待機状態のまま
  残ります。進捗ラベルと投入ログは *usually ~5 min* と表示します — リージョンや VPC によっては
  もっとかかるため、約束ではなく典型値です。
  - 同じ古い数値は担当者が読む他の 2 箇所にもありました（Prerequisites の「まず配置します」の案内、
    Start over のプロビジョニングバナー）。デプロイログだけ直しても、驚きの場所が移るだけです。その
    数値が担当者に見える文言へ再び入ると失敗するスイープテストを追加しました。
  - 削除の見積もり（`~15–45 min`、ネイティブな ENI デタッチが支配的）はそのままにしています —
    計測値がなく、無い数値を作って入れることが、まさにここで正している誤りです。

### 変更

- **`0.1.476` を 3 つのレジストリに公開・デプロイし、`ContainerImageUri` のデフォルトを repoint
  しました。** `0.1.476` はロードモードの監査行（APPEND と REPLACE、および新しい `retry started`）を
  含む最初のイメージです。
  - `mysql-dsql-migrator`（us-east-1）: `app:57` -> `app:58`、1/1、ALB ターゲット `healthy`。
  - `mysql-dsql-migrator-seoul`（ap-northeast-2）: `app:103` -> `app:104`、同じイメージ。

### テスト

- 3897 件成功（+2）。ミューテーション 3 件すべて検出: ステージラベル・投入ログ・他の担当者可視文言で
  古い数値を戻すもの。

## v0.1.476

### 追加

- **アクティビティログが、ロードが APPEND だったか REPLACE だったかを記録します。**
  `run started` は「7 table(s) selected」だけで、この実行の最も重大な選択を欠いていました:
  **replace** は対象テーブルを DROP して再作成し（外部キーも一緒に消えます）、**append** は既存の
  行をすべて残して不足分のみ挿入します。後から監査証跡を読む人には、どちらが起きたのか分かりません
  でした。現在は実行ごとにモードを明記し、選択はテーブル単位なので混在した実行もそのように報告します
  （「REPLACE for 1 of 3 (ecommerce.b) … APPEND for the rest」）。
- **リトライに run レベルの行がそもそも付きました。** `run_full_load_retry` はウォーターマークと除外
  列だけを残し、実行を開く行がありませんでした — そのため最も一般的な単一テーブルの replace、つまり
  テーブル単位の **Reload** と **「Exclude column & reload」**（そのテーブルの replace を強制）が、
  その行が追加されたのではなく破棄して再ロードされたという記録をまったく残していませんでした。新規
  実行と区別できるよう `retry started` と名付け、再実行したテーブルとそのモードを記載します。

### 変更

- **`0.1.475` を 3 つのレジストリに公開し、稼働中のアプリスタック 2 つへデプロイし、
  `ContainerImageUri` のデフォルトを repoint しました。** 以前のデフォルトは `0.1.472` で、
  Schema Conversion の REPLACE における外部キーの事前削除（v0.1.471）と v0.1.474〜475 の
  アクティビティログ・CDC の修正より前です。各ビルドの前に release gate を通しています。
  - `mysql-dsql-migrator`（us-east-1）: `app:56` -> `app:57`、1/1、ALB ターゲット `healthy`。
  - `mysql-dsql-migrator-seoul`（ap-northeast-2）: `app:102` -> `app:103`、1/1、
    4096 CPU / 8192 MiB と Cognito ユーザープール（ユーザーを含む）はそのまま。

### テスト

- 3895 件成功（+2）。ミューテーション 5 件を検証。1 回目で**1 件を見逃しました** — 「この選択に含まれる
  テーブルか?」のフィルタを外し、別の実行で残った replace 対象が判定を汚染するミューテーション。
  アサーションが「APPEND」だけを見ており、部分 replace の文言にも「APPEND for the rest」が含まれて
  いたためです。「REPLACE」の**不在**を要求するように厳しくしました。

## v0.1.475

### 修正

- **コネクタの読み取り失敗が「存在しない」と読まれなくなりました — v0.1.474 のクリア処理がその場合を
  悪化させたため、これを是正します。** `list_connectors()` はすべてのエラーを `[]` に畳み込みます
  （設計上の fail-closed）。そのため `kafkaconnect:ListConnectors` 権限のないタスクは、削除された
  スタックとまったく同じに見えます。v0.1.474 は空の一覧で記憶済みのコネクタ名を消し始めましたが、
  これはスタックが本当に無い場合には正しく、**権限エラーでは誤り**です: 生きて streaming している
  パイプラインを「無い」と報告します。2 つの嘘のうちこちらの方が危険です。何も streaming していないと
  信じた担当者が CDC の入力を編集したり **Apply foreign keys** を押したりしかねず、シンクが順序の
  狂った子行を流している最中に適用すると、その行はデッドレター化されます（`23503`）— ツール自身が
  警告している危険です。
  - `list_connectors_checked()` が `(読み取り成功, コネクタ一覧)` を返します。両方のディスカバリ分岐
    は**成功した空の読み取りのときだけ**消し、失敗した読み取りでは最後に判明していた名前をそのまま
    残します — **不明であり、どちらとも断定しません** — そして失敗をログに残します。
  - 新しいメソッドを持たないコントローラ（注入されたダブルなど）は成功した読み取りとして扱うため、
    これまで消していた動作が静かに止まることはありません。

| | v0.1.474 以前 | v0.1.474 | 現在 |
|---|---|---|---|
| スタックが実際に削除済み | *streaming* と報告 ❌ | *absent* ✅ | *absent* ✅ |
| `ListConnectors` 権限なし | *streaming*（偶然正しい） | *absent* と報告 ❌ | *不明*、名前を保持 ✅ |

### テスト

- 3893 件成功（+3）。ミューテーション 4 件を検証。1 回目で**1 件を見逃しました** — コントローラの
  失敗を成功に戻すミューテーション。すべてのテストが自前のダブルだけを使っており、実際の
  `MskConnectController` のエラー経路にカバレッジが皆無だったためです。実コントローラに対する
  テストを追加し、現在は検出されます。

## v0.1.474

### 修正

- **コネクタ一覧が空のときに fail-OPEN しなくなり、「CDC is streaming」がコネクタより長生きできなく
  なりました。** ディスカバリは MSK Connect のコントローラを保存した後、ライブの一覧が空だと*名前を
  書かずに*戻っていました — ところが `cdc_pipeline_live` は
  `コントローラあり AND cdc_connector_names` なので、**残っていた名前で真のまま**でした。再起動後、
  その名前はセッションスナップショットから、AWS の確認なしに復元されます（ガードは最後の UI 操作が
  delete/stop でないことだけなので、コンソールでスタックを削除すると残ります）。実際の観測: **Schema
  Conversion** 画面が 12 時間前に `DELETE_COMPLETE` になったスタックについて *「CDC is streaming to
  the target — the schema is already applied」* と警告する一方、**同じディスカバリ**由来の Data
  Migration パネルは *「No cdc-stack is deployed yet」*、チップは `CDC: NOT_STARTED` でした。その
  警告は自身の AWS 呼び出しを持たないため、他の何も訂正できませんでした。空の一覧は名前と
  running-names の両方を消すようになりました。コントローラは後の配置に必要なので保持します。
- **アクティビティログが、誰も変化を見ていないコネクタを `running` として記録していました。**
  `_log_cdc_connector_transitions` は「last-seen 状態からの変化のみ記録する」と宣言していますが、
  その基準値が初期化されないため、セッションの**最初の観測**が遷移として扱われていました。実際、
  新しいページ描画が 12 時間前に削除されたスタックのコネクタ 2 つを
  `SUCCESS [cdc] connector … running` として書き込みました。アクティビティログは**監査証跡**なので、
  調査はその誤った主張から始まってしまいます。現在は最初の観測は静かに基準値を設定するだけで、その後の
  本物の遷移はこれまで通り記録されます。
- **1 回の外部キーパスが、互いに矛盾する監査行を 2 つ生成していました。** パス内部の無条件 `INFO` と
  呼び出し側の条件付き `SUCCESS` が同じ事象に 0.3 ms 差で記録され、アクション名・ステータス・文言
  （`orphan rows` と `orphaned rows`、大文字小文字、句点）が食い違っていました。現在はパスが出す 1 行
  です — これは意図的な選択で、「内部を削除する」という一見自明な方向ではありません: **カットオーバー**
  のアクションはそのパスを直接呼び、自身のログを持たないため、行を呼び出し側へ移すとカットオーバーの
  唯一の記録が静かに消えます（実際のログでは相方のない `foreign keys applied` 1 行として確認）。残った
  行は呼び出し側の名前と SUCCESS/FAILURE ステータスを引き継ぎ、同じパスがカットオーバーでも走るため
  「post-load」は外しました。
- **「migration type selected」が選んだ型で分類されます。** カテゴリが `full_load` に固定されていた
  ため、**CDC only** を選んでも `[full_load]` として記録されていました — 領域でログを絞ると、CDC
  移行を定義するその決定が隠れてしまいます。

### 変更

- **Generated DDL の遅延外部キーペインが 2 行の高さになり、拡大ボタンが付きました。** DDL 比較ペインの
  クラスを再利用して `min-height: 8rem` の下限を継いでいたため、`ALTER TABLE … ADD CONSTRAINT`
  2 行が 30 行の `CREATE TABLE` と同じ高さの箱で描画されていました — Schema Apply が実行すらしない
  セクションがパネルを占有していたことになります。制約が 1 つでも 20 でも同じ高さで、超えればスクロール
  し、全体はクリック 1 回で開けます。

### テスト

- 3890 件成功（+8）。4 つの修正にわたりミューテーション 15 件すべて検出 — 名前を消さずに戻る、名前だけ
  消して古い running-names を残す、最初の観測を再びログする、基準値を記録せずにシードする、呼び出し側の
  重複行を戻す、`orphaned rows` 表記を戻す、など。既存テスト 2 件が欠陥を期待値として固定していた
  （最初の観測がログされる、ラッパーがログする）ため、あわせて修正しました。

### 未解決の項目

- 誤った `running` の 2 行は記録されなくなりましたが、**その状態の出所は確定できていません**。
  `connector_states` の生成元はライブの `list_connectors` フィルタ 1 つだけで、結果が空ならロガーは
  そのまま戻るため、現在のコードでは新しいプロセスからその行は生成できません。推測で埋めていません。
- ~~`list_connectors()` がすべてのエラーを飲み込むため「存在しない」と「権限がない」が区別
  できません。~~ **v0.1.475 で修正** — 今回のリリースのクリア処理がその場合をかえって悪化させたため、
  修正が必要でした（下記参照）。

## v0.1.473

### 変更

- **`0.1.472` を 3 つのレジストリすべてに公開し、稼働中のアプリスタック 2 つへデプロイし、
  `ContainerImageUri` のデフォルトをそのタグに repoint しました。** それ以前は新規に `git clone`
  して配置するとデフォルトが `0.1.469` で、これは Schema Conversion の REPLACE 修正（外部キーの
  事前削除 v0.1.471、古い applier の無効化 v0.1.472）より前のイメージです。各ビルドの前に実
  クラスタに対して release gate を通しています。今回のリリースにアプリコードの変更はありません。
  - ECR Public + us-east-1 プライベート + ap-northeast-2 プライベートすべてが `0.1.472`。
  - `mysql-dsql-migrator`（us-east-1）: タスク定義 `app:55` -> `app:56`、1/1 稼働、ALB ターゲット
    `healthy`。
  - `mysql-dsql-migrator-seoul`（ap-northeast-2）: `app:101` -> `app:102`、1/1 稼働、
    4096 CPU / 8192 MiB と Cognito ユーザープール（およびそのユーザー）はそのまま。
  - どちらの更新もイメージのみ（`--use-previous-template`、26 個のうち 1 つだけ上書き、残りは
    `UsePreviousValue`、リストは各稼働スタック自身のパラメータから生成）。

## v0.1.472

### 修正

- **同じセッションでの 2 回目の適用が、置き換えではなく `relation "x" already exists` で失敗して
  いました。** applier は *「このオブジェクトは既に存在するか?」* を、生成時に**一度だけ**取得した
  名前のスナップショットから答えます。そして画面は、オブジェクト単位のクリックごとにターゲットの
  カタログ全体を再走査しないよう、その applier をセッション中ずっとキャッシュします。しかし適用
  自体がターゲットを変更するため、いま書き込んだオブジェクトについてそのスナップショットは誤りに
  なります。空のターゲットに適用し、画面を離れずに再び REPLACE で適用すると、古いスナップショットは
  依然としてテーブルを「存在しない」と報告するため `DROP` が飛ばされ、すべてのオブジェクトが
  `CREATE` で失敗します。エラーには実際の対処である **「Refresh target」** を示す手がかりが一切
  なく、それだけが解消手段でした。現在は、ターゲットに実際に書き込んだ適用の後にキャッシュされた
  applier を破棄し、次の適用が再走査します。
  - CREATED が 1 つでもあったときだけ無効化します。すべてスキップされた実行は何も変えていないので
    スナップショットは依然として真であり、そこで再走査するのはこのキャッシュが避けようとしている
    まさにそのコストです。
  - 両方の適用経路に適用されます — 一括実行と、クリックごとにターゲットを変更するオブジェクト単位の
    **「Apply to target」** ボタン。
  - v0.1.471 の外部キー事前削除を検証中に発見しました。最初のハーネス実行が `already exists` で
    6/6 失敗しましたが、それはハーネスが applier を 1 つ再利用していたためでした — UI が
    キャッシュするものと同じ形であり、その実行を合格ではなく**無効**として報告した理由です。

### ライブ検証

- 実際の Aurora DSQL クラスタに対して（ローカル MySQL ソース、テーブル 2 個）: 空のターゲットに対して
  作った applier 1 つが両方を作成し、それを**再利用**して REPLACE すると両方が
  `relation "..." already exists` で失敗し、**新しく作った** applier は両方をきれいに置き換えました。
  欠陥と修正のどちらも推論ではなく実証です。

### テスト

- 3886 件成功（+2）。ミューテーション 5 件すべて検出: まったく無効化しない、どちらかの適用経路から
  削除、結果を記録した**後**に無効化（その間のレンダーが古いスナップショットを再キャッシュしうる）、
  無条件に無効化。

## v0.1.471

### 修正

- **Schema Conversion の破壊的な REPLACE が、この移行自身の外部キーが参照するテーブルを再作成
  できませんでした。** ライブ報告: 保存された外部キー 6 個を適用した状態で主キー 2 つを編集し、
  7 オブジェクトすべてを Replace で再適用すると *created: 6, failed: 1* —
  `ecommerce.products.fk_products_category` がまだ依存しているため `ecommerce.categories` を
  再作成できませんでした。この適用はまさにその理由で選択対象の**ビュー**は事前に削除しますが
  **外部キー**は削除せず、Full Load の「drop & reload」経路は常に事前削除していました。両方の
  破壊的経路が一致しました。事前削除は**同じ純粋なセレクタ**
  （`foreign_keys_blocking_replace`）を使うため、この移行自身の変換に属し、親が再作成される制約
  だけが対象です — 手作業で作られた制約は決して削除されません — 各削除は冪等で、アクティビティ
  ログに記録されます。
  - **事前削除はビューの事前削除の隣、`run_schema_apply` の中にあります。** 一括呼び出し側だけに
    配線したときは、オブジェクト単位の **「Apply to target」** ボタンが同じ失敗をそのまま再現し
    ました — 編集されたオブジェクトはグローバル SKIP モードでも REPLACE が強制されるため、キー
    編集の直後はそちらの方が自然な経路です。
  - 事前削除の失敗は**報告**されます（ロガー + アクティビティログ）。黙って飛ばすと、担当者には
    再作成の失敗と「再実行してください」という案内だけが残り、報告されない同じ理由で再び失敗
    します。
  - セレクタは「preserve foreign keys」トグルを読まなくなりました。トグルを外すと生成される
    FK DDL が空になるだけでターゲットからは何も消えないため、制約がまだ生きていて依然としてブロック
    しているまさにそのときに、事前削除が何も選択しませんでした。
  - ジョブの liveness を記録します。このパス全体が最初のオブジェクト単位コールバックより前に走る
    ため、外部キーの多いスキーマでは 900 秒の stall ウィンドウに対して沈黙でした。
- **失敗時の文言が、ツールが直前に作った制約を「作っていない」と断定していました。** リロード経路
  が自身の制約を事前削除することを根拠に *「This migration did not create it, so the tool will
  not remove it」* と述べていましたが、この経路では一度も成り立たない前提です。現在は知り得る
  ことだけを述べ、永続記録の 200 文字の detail が文の途中で切れて**対処**が失われない程度に
  短くなっています。
- **REPLACE が整合性を失わせた後も、後続 2 ステップが「適用済み」と主張し続けていました。** DSQL
  はテーブルとともに外部キーを削除しますが判定を消す処理がなく、Data Migration は緑の
  *「N applied — 参照整合性がターゲットに適用されています」* を Apply ボタンなしで表示し、
  カットオーバーの完了ゲートは何も適用されていない状態でブロックをやめていました。現在は
  confirmed REPLACE がテーブルを再作成すると両方を消します。判断基準は*テーブルが置き換えられる*
  ことで、事前削除が何を削除したかではありません — セレクタは親側のみを見るため、**子**テーブル
  の置き換えはペアを 0 個生成しながら自身の外部キーを破壊します。
- **REPLACE の確認ダイアログが、削除する外部キーを明示します。** それらの制約は担当者が**選択して
  いない**テーブル上にあるため、選択項目だけを列挙するダイアログは確認が承認する範囲を小さく
  見せていました（Property 12）。そして後から何も復元しません。
- **ツールが外部キーを自動再作成するという主張をさらに 3 箇所削除しました** — Full Load の事前削除
  のアクティビティ detail、適用ヒントのフォールバック、`validator` の docstring。v0.1.461 以降
  そのような動作はなく、明示的な「Apply foreign keys」アクションです。

### テスト

- 3884 件成功（+11）、新規の `tests/test_schema_conversion_apply.py` を含む。ミューテーション
  7 件すべて検出 — `run_schema_apply` から seam を削除、未確認の REPLACE で実行、seam の失敗が
  適用を失敗させる、ダイアログの明示を削除、`proceed_without_foreign_keys` の残留、所有権の断定
  の復活、事前削除の失敗を再び無音化（最後の 1 件は 1 回目でアサーションの欠落を露出させました）。
- 画面のソースを grep していた構造テストは削除しました — 一括経路だけで通ってしまい、オブジェクト
  単位の回帰が隠れた経路がまさにそれです。

### 未検証の項目

- ~~ライブでの通し検証はまだです。~~ **ライブ検証済み** — 実際の Aurora DSQL クラスタに対して
  （ローカル MySQL ソース、テーブル 6 個 / 保存された外部キー 5 個）。5 個すべてを適用した状態で
  全オブジェクトを confirmed REPLACE すると **`failed: 0`**、一方で事前削除なしの*同一の*適用は
  `fkdb.categories` で *「the foreign key fkdb.products.fk_products_category still depends on
  it」* として失敗しました — 報告された失敗をネガティブコントロールとして再現したので、この合格に
  意味があります。事前削除はこの移行が所有する 5 個だけを正確に削除し、確認文はその 5 個が担当者が
  選択していないテーブル上にあることをすべて明示しました。スクラッチのスキーマとコンテナは
  撤去済みです。
- 既存の問題で範囲外: REPLACE は置き換えられた以前の実行の**他の**情報を無効化しないため、上部の
  Full Load パネルは依然として「complete — N 個すべてのテーブルがソースの全行をロード」と読めます。

## v0.1.470

### 変更

- **`0.1.469` を 3 つのレジストリすべてに公開し、`ContainerImageUri` のデフォルトをそのタグに
  repoint しました。** それ以前は新規に `git clone` して配置するとデフォルトが `0.1.465` で、
  このイメージにはコネクタプラグイン **v39**（撤回した型ごとの値ガード）が含まれ、外部キー
  カードの修正は 1 つも入っていません。`0.1.469` にはプラグイン **v40**（文書化された列あたり
  一律 1 MiB）と v0.1.467〜469 の進捗・中断パス・カットオーバーの修正が入っています。各ビルドの
  前に実クラスタに対して release gate を通しています。今回のリリースにアプリコードの変更は
  ありません。
  - ECR Public + us-east-1 プライベート + ap-northeast-2 プライベートすべてが `0.1.469`。
  - 稼働中のアプリスタック 2 つはこの変更では**更新されません** — 明示的にスタック更新を
    実行するまで `0.1.465` を動かし続けます。

## v0.1.469

### 修正

- **中断された外部キーのパスが、自分を正常完了として報告していました。** 「Stop applying」は
  エンジンのループを `break` するため、到達しなかった外部キーはどのバケットにも入りません —
  6 個中 2 個で止めると `(2, 0, 0)` が返ります。カードはそのバケットだけでトーンと文言を決めて
  いたので、制約 4 個が存在しない状態で**緑**の *「Foreign keys: 2 applied — 参照整合性が
  ターゲットに適用されています」* を表示し、Apply ボタンを引っ込めていました。結果を消す処理が
  ないため、その画面が行き止まりで **Start over** しか出口がありませんでした。v0.1.461 から
  存在し、v0.1.467 が可視化しただけです（それ以前は手動リロードしないと更新されなかった）。
  カードは残数を導出し（`合計 − applied − skipped − failed`）、それをトーンと文言に反映し
  （*「2 of 6 applied … 4 were NOT reached」*）、**Apply アクションを残して再開できる**ように
  なりました。同じ判定は**死んだ**パスも捕まえます — `_apply_foreign_keys` が例外を飲み込んで
  `(0, 0, 0)` を返す場合、以前は緑の「0 applied」になっていました。
  - カウントのプロバイダは、結果が存在しても 0 を返しません — カードが必要とする**分母**、
    すなわちこの実行の合計を報告します。0 にすると、まさに必要な分岐で修正が無効化されます。
  - また fail-OPEN しません。そのカウントは助言的で（プロバイダが例外を飲み込んで 0 を返し、
    CDC 実行では設計上 0）、合計が得られない場合はパス自身が progress に載せる合計へフォール
    バックします — さもなければ元の偽の緑が戻り「2 of 0 applied」と表示されます。
- **中断後に再開したパスは、見えず止められませんでした。** `_fk_apply_running()` は結果がある間
  False を返し、それを消す処理がなかったため、上記で Apply ボタンを残したことが初めて再開経路を
  露出させ、新しいジョブが全期間にわたり*実行中でない*と報告しました — 古い要約の再描画、スピナーと
  FK ごとの進捗なし、「Stop applying」なし（その分岐がキャンセルを持つ）、ポーリングの再武装なし、
  そして有効なままのボタンから**2 つ目の同時パス**を投入可能（新しいジョブ ID が先のジョブを追跡
  不能にする）。アクションは投入の**前**に前回の結果を消すようになりました（順序が重要です —
  投入後に消すと、速いワーカーの新しい結果を消してしまいます）。
- **テーブルを置き換える再ロードが、古い「N applied」を残さなくなりました。** DSQL はテーブルと
  ともにその外部キーを削除しますが、結果を消す処理がなかったため、ツール自身の復旧案内
  （「Exclude column & reload」= そのテーブルの置き換えを強制）に従った後も、カードは存在しない
  制約について整合性が確保されていると主張していました。新規ロードは無条件に消し、リトライは
  実際にテーブルを置き換えるときだけ消します（追記のみのリトライでは制約はそのまま有効）。
- **カットオーバーが「ロードの最後に自動で適用された」と言わなくなりました。** Full-Load-only の
  文言が、このスキーマの外部キーは *「were applied automatically at the end of the load」* と
  断定していましたが、v0.1.461 以降それは事実ではありません — アクションを一度も実行していない人、
  あるいは中断した人に、整合性はすでに確保されていると伝えていたことになります。現在は明示的な
  **「Apply foreign keys」** アクションを名指しし、未実行・途中中断・一部スキップ / 失敗の場合は
  整合性が**確保されていない**と明言します。
- **カットオーバーの「Apply foreign keys」が同時に 2 つのパスを開始できなくなりました。** ジョブを
  投入した後、何も報告していませんでした — スピナーもカウントもなく、外部キーごとに
  O(子行数) の孤児事前チェックを行うパスです。実スキーマではクリックが効かなかったと判断して
  再度押すことになり、その都度フルパスのコストがかかります。現在はジョブを記録し、実行中は
  2 つ目の開始を拒否し、外部キーごとの進捗を publish します。

### テスト

- 3872 件成功（+13）。2 ラウンドにわたりミューテーション 18 件すべて検出 — バケットだけでトーンを
  決める、中断時にアクションを引っ込める、分母のフォールバックを外す、result-clear の削除または
  投入後への移動、追記のみのリトライで結果を消す、カットオーバーのガード / 進捗レポーターの削除、
  カットオーバーのジョブ ID の残留（そのセッションの以降すべてのクリックを拒否してしまう）など。

### 未検証 / 未実装

- カットオーバーには、外部キーが**実際に**適用されているかの真実の情報源が依然としてありません。
  誤った断定は削除し、冪等な適用は提供していますが、実状態の確認にはターゲットのカタログ照会が
  必要なため、別の変更として残します。
- カットオーバー画面にはポーリングタイマーがないため、新しい進捗はリアルタイムではなく更新時に
  表示されます。
- v0.1.464 の値サイズガードは依然として**ライブ未検証**です（MSK パイプラインが必要）。

## v0.1.468

### 修正

- **Aurora DSQL が `text` 値を 1 MiB で制限しないという v0.1.464・v0.1.467 の主張を撤回しました。
  制限します — 主張は誤りで、文書に明記された上限をすべて復元しました。**
  [Aurora DSQL のクォータのページ](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/CHAP_quotas.html)
  が明確に規定しており、**すべての型に適用**されます: *インデックスに含まれない列 1 つの最大サイズ
  — 1 MiB — `54000` — `ERROR: maximum column size exceeded`*（行は 2 MiB、書き込みトランザクション
  は 10 MiB、プロトコルメッセージは 10 MiB で `08P01 FATAL: invalid message length`）。
  - **どこで誤ったか。** ライブのプローブが `text` 列に `"x" * n` を挿入して `length(t)` を
    読み戻し、2 / 4 / 6 / 8 / 9.5 MiB で成功したため、文書の 1 MiB は text には適用されないと
    判断しました。問題はペイロードでした。PostgreSQL の TOAST は**圧縮**し、1 文字の繰り返しは
    ほぼゼロに縮み、上限は**保存後**のサイズに掛かります — プローブは一度も上限に近づいておらず、
    `length()` は論理サイズを報告し続けていました。ちょうど 10 MiB で接続が切れたのも、
    トランザクション上限ではなく**メッセージサイズ**の上限でした。そもそも文書化されたクォータを
    プローブで覆すべきではなく、そのプローブは測定対象（`length` ではなく `pg_column_size`）も
    データ（繰り返しではなく非圧縮性）も誤っていました。
  - **復元した内容:** CDC sink の書き込み前ガードは再びすべての型に対して一律 1 MiB です
    （`PLUGIN_VERSION` v39 → **v40**、成果物を再ビルド）。マニュアル・UI 文字列・README の
    91 箇所も 1 MiB に戻しました。
  - **残した内容:** 制限事項の表（en/ko/ja）はクォータのページを引用し、数値を正確に記載します —
    インデックスに含まれない**列**あたり 1 MiB、**行**あたり 2 MiB、書き込みトランザクション
    あたり 10 MiB。これまで記載のなかった行の上限も含みます。
  - **v39 が出荷されていた間の影響（イメージ 0.1.464 / 0.1.465）:** 1〜8 MiB のテキスト値が
    書き込み前にデッドレター化されずに DSQL へ渡され、DSQL が拒否（`54000`）した後に sink が
    結局デッドレター化していました。結果は同じで経路が遅いだけで、超過行ごとに書き込み試行が
    1 回無駄になっていました。**どちらのバージョンでもデータの損失や誤った破棄はありません。**
- **`scripts/cdc_dlq_demo.py` は実際には一度も DLQ を発生させていませんでした**（ローカル
  スクリプト）。特大の `full_description` が読める文句を繰り返しており、コメントには「重要なのは
  サイズであって非圧縮性ではない」と書かれていました — しかし上限は保存バイトに掛かるため、
  1.2 MiB の繰り返しテキストはその下まで圧縮され、行は通常どおりレプリケートされていました。
  現在は印字可能な ASCII 全体から生成し、デフォルトは 1.6 MiB（圧縮後およそ 1.39 MiB）、
  `--desc-mib` は論理サイズではなく**圧縮後**のサイズで検証します。

### 影響なし

- v0.1.467 の「Apply foreign keys」進捗の修正（FK ごとの報告、ページレンダー時点の固定値ではなく
  プロバイダ、FK ジョブ実行中のポーリング）はこの上限とは無関係で、出荷どおり有効です。

## v0.1.467

### 修正

- **「Apply foreign keys」がパス全体を通じて `0 of N done` のままで、すべての制約がすでに
  ターゲットに入った後もスピナーが回り続けていました。** ワークショップからの報告: カードは
  正しく表示され、110 秒ポーリングしても一切変化せず、手動でページを再読み込みして初めて
  「6 applied」になりました — 明示的なアクションを導入して解消しようとした「固まったように
  見えるのでもう一度押す」が、実スキーマでは数分間そのまま残っていたことになります。原因は
  3 つです。
  - **FK ごとの進捗が一度も publish されていませんでした。** アクションは送信前の
    `(0, total)` と `finally` の `(total, total)` だけを書いていました。パスは `on_progress`
    レポーターを受け取り、FK が確定するたびに 1 回呼ぶようになりました。既存の `heartbeat` を
    使わないのは意図的です — v0.1.456 以降、孤児カウントのページごと・インデックスのポーリング
    ごとに発火するため FK あたり何度も呼ばれ、数えても意味のない数字になります。
  - **カードの入力値がページレンダー時点で凍結していました。** カードはステップの
    `@ui.refreshable` ライブ領域の中で描画されますが、`running`/`progress`/`applied`/`pending`
    が呼び出し側で評価された *値* として渡されていたため、領域を refresh してもボタンを押す前の
    状態を描き直していました。現在はプロバイダとして渡し、refresh ごとに読み直します。完了が
    表示されなかった本当の原因はカウンターではなくこれです。
  - **ポーリングを再武装する箇所がありませんでした。** 再武装が *ロード* ジョブに紐づいており、
    FK パスはロードが終端状態になってから始まる別ジョブです。現在はどちらかが生きている間
    ポーリングし、FK ジョブ実行中はその領域だけを refresh します（代替は 1.5 秒ごとのページ全体
    再構築でした）。全体 refresh は FK が終わった最初の tick で 1 回だけ行います。
  - `(total, total)` を強制していた `finally` は削除しました。**Stop applying** で中断された
    パスを完了として報告しており、カードはジョブ実行中しか progress を読まないため表示もされて
    いませんでした。現在はエンジンが確定した FK 数を報告するので、中断されたパスは実際の部分
    カウントを表示します。
- **Aurora DSQL が 1 値あたり一律 ~1 MiB を上限とすると述べていた 91 箇所を修正しました**
  （マニュアル・UI・README）。2026-09-19 実測: それが当てはまるのは `bytea` のみで、`text` 値は
  9.5 MiB まで正常に保存され、書き込みトランザクションあたり 10 MiB が実質的な上限です。
  v0.1.464 で sink と制限事項表は修正しましたが、同じ主張が他に約 60 箇所ありました —
  MySQL/PostgreSQL の型表（`TEXT` 行の「~1 MiB 超の値は拒否」）、CDC の 3 帯域 DLQ 表
  （1–8 MiB の値はすべてデッドレターと書かれていたが、この帯域のテキストは通常どおり適用される）、
  テストシナリオ表、顧客 FAQ Q24。3 言語すべて。CHANGELOG は歴史的記録として触れていません。

### テスト

- 3856 件成功（+9）。ミューテーション 8 件すべて検出: FK ごとの報告の削除、最終カウントを total に
  強制（Stop の誤報）、レポーター例外の伝播、ラッパーの段階的縮退からレポーターを落とす、ロード
  だけでポーリングを再武装、呼び出し側を固定値に戻す、`_call_or` のフォールバック削除、FK ジョブ
  実行中にポーリングが全体 refresh の分岐へ落ちる。

### 未検証の項目

- v0.1.464 の型ごとの値サイズガードは依然として **ライブ未検証** です — MSK パイプラインが必要で、
  それ以降立てていません。ユニット + ミューテーションのみです。
- ローカルの `scripts/cdc_dlq_demo.py` は、特大値による DLQ をもう発生させられません。1.2 MiB の
  `longtext` は通常どおりレプリケートされ、`product_media` の唯一の blob はキャプチャ時に除外され
  ます。docstring にその旨と、確実なトリガーはスキーマドリフトであることを記載しました。

## v0.1.466

### 変更

- **`0.1.465` を 3 つのレジストリすべてに公開し、稼働中のアプリスタック 2 つへデプロイし、
  `ContainerImageUri` のデフォルトをそのタグに repoint しました。** 上記 v0.1.465 の記載は
  `0.1.464` の公開についてですが、実際に出荷され現在本番で動いているのは `0.1.465` で、同じ
  CDC の値サイズガード修正とそのリリース自身のメタデータを含みます。新しいタグを公開したのは
  意図的な判断です。Seoul スタックは自身の ap-northeast-2 プライベート ECR から pull するため
  いずれにせよビルドが必要で、現在のツリーを古いタグでビルドすると、タグは `0.1.464` なのに UI は
  `0.1.465` と表示するイメージになります（表示されるバージョンは `pyproject.toml` ではなく
  インストール済みパッケージのメタデータ由来）— このリポジトリが以前にはまった、まさにその
  タグ / バージョンの乖離です。
  - ECR Public + us-east-1 プライベート + ap-northeast-2 プライベートすべてが `0.1.465`。
    各ビルドの前に実クラスタに対して release gate を通しています。
  - `mysql-dsql-migrator`（us-east-1）: タスク定義 `app:53` -> `app:54`、イメージ
    `0.1.463` -> `0.1.465`、1/1 稼働、ALB ターゲット `healthy`。
  - `mysql-dsql-migrator-seoul`（ap-northeast-2）: `app:99` -> `app:100`、同じイメージ更新、
    1/1 稼働、4096 CPU / 8192 MiB と Cognito ユーザープール（ユーザーを含む）はそのまま。
  - どちらの更新もイメージのみ（`--use-previous-template`、26 個のパラメータのうち 1 つだけ
    上書きし、残りは `UsePreviousValue`）で、スタックイベント上もタスク定義と ECS サービス
    だけが変更されています — ロードバランサー、リスナー、セキュリティグループ、ユーザープールは
    触れていません。

## v0.1.465

### 変更

- **コンテナイメージを `0.1.464` として公開し、`ContainerImageUri` のデフォルトを
  repoint しました**（`deploy/cloudformation.yaml` ->
  `public.ecr.aws/z0q0i9j0/mysql-dsql-migrator:0.1.464`）。これにより、新規に `git clone`
  して配置すると、DSQL が受け付ける `text` 値をまだデッドレターに送るビルドではなく、CDC の
  値サイズガード修正（v0.1.464）を含むイメージを取得します。ECR Public と us-east-1 の
  プライベート ECR に公開し、事前に実クラスタに対して release gate を通しています。
  アプリコードの変更はありません。

## v0.1.464

### 修正

- **CDC が Aurora DSQL は受け付ける `text` 値をデッドレターに送り、行を恒久的に失っていました。**
  シンクの書き込み前サイズガードが、すべての `String` と `byte[]` に一律 1 MiB の上限を適用して
  いたため、2 MiB の `longtext` 行がターゲットではなく DLQ に送られていました。実クラスタでの
  実測（2026-09-19）では、`text` 値は **1 / 2 / 4 / 6 / 8 / 8.5 / 9 / 9.5 MiB のいずれでもその
  まま保存**され、失敗するのは 10 MiB のときだけです（書き込みトランザクションあたりの上限で、
  このときサーバーはエラーを返さず接続を切断します）。一方 `bytea` は 1048576 バイトを超えると
  拒否します（`ProgramLimitExceeded: datatype limit greater than 1048576 bytes not supported
  for bytea`、SQLSTATE 54000）。この一律の上限は text も実際にそう振る舞っていた 2026 年 6 月の
  計測に合わせたもので、その後 DSQL が上限を引き上げたのにガードは見直されていませんでした。
  - **落ちた行そのものより大きな問題:** Full Load はサイズを事前チェックせず実際の DSQL エラー
    に反応するため、2 MiB の `longtext` を**正常に移行**する一方で、CDC は同じ値をデッドレターに
    送っていました。結果として Full Load + CDC の移行はまさにその列で静かに乖離し、後から
    Validation が差分を報告してもその理由を説明できませんでした。
  - ガードは型ごとになりました。`byte[]` は 1 MiB（DSQL の実際の `bytea` 上限）、`String` は
    チャンクのバイト予算で、8 MiB のリテラルを二重に置く代わりに `MAX_BATCH_BYTES` **そのもの**
    として宣言し、片方を調整してもう片方が取り残されないようにしています。
    `binary.handling.mode=bytes` であるため Java の型が妥当な判別基準になります（blob は
    `byte[]`、text/json は `String` として届く）。
  - デッドレターの理由に**実測サイズと超えた上限**を含めます（`body (2097152 bytes >
    1048576)`）。以前は列名だけだったため、境界付近の値か 9 MiB の値か、どちらの上限に触れたのか
    が分かりませんでした。
  - プラグイン成果物を再ビルドし、`PLUGIN_VERSION` を v38 -> v39 に。稼働中の cdc-stack は
    インフラを Delete + Deploy するまで現在のプラグインを保持します。
- **ハーネススクリプト 3 本が、数週間にわたり import で失敗していました**（うち 1 本は
  コミット済みで文書化されたエントリポイントの `scripts/run_full_load.py`。残りの
  `run_fullload_resume_harness.py` と `verify_fullload_edgecases.py` はローカル専用）。
  `scripts/run_full_load.py`、`scripts/run_fullload_resume_harness.py`、
  `scripts/verify_fullload_edgecases.py` が、v0.1.346-351 のリファクタリングで
  `_full_load_engine` に分割された非公開サブモジュール
  `dsql_migrator.ui.data_migration._engine` を import していました。実行すると必ず
  `ModuleNotFoundError` になり、`run_full_load.py` は `scripts/README.md` に記載された
  エントリポイントです。4 箇所すべてを、再エクスポートが安定面である**パッケージ**経路に
  変更しました。
- **大きな LOB の選択画面が、2 つの型に同じ上限があるかのように書かれていました。** blob と text
  の列を並べつつ「DSQL の 1 MiB の値上限を超えうる列」と表示しており、誤ったチェックボックスへ
  誘導していました。現在は型ごとの実際の上限を明記します。マニュアルの制限事項表（en/ko/ja）も
  同様に修正しました。

### ライブ検証

- **レビュー項目 5 を現行ビルドで通しで再検証しました**（当時は大きな列を先に除外していたため
  隔離が発生せず、確認できなかった項目）。1.5 MiB の `longblob` 行 3 件を持つ実際の MySQL
  ソースを実際のソウルのクラスタへロードすると、DSQL はその 3 件だけを拒否し（54000）、収まる
  2 件はロードされ（ターゲットの `COUNT(*)` で確認）、その拒否が**チャンクに残る
  `rows_quarantined=3`** になりました。このジョブを**エラーログが空の状態**、つまりセッションが
  復元された状態のままレンダリングしても、メモリ上のメッセージではなくその永続的なカウントを
  根拠に **"Exclude column & reload"** が提供され続けます。ユニットテストはダブルでこの部分を
  覆いますが、「実際の DSQL の拒否がチャンクのカウントになる」という前段はダブルでは証明でき
  ません — 今回のセッションで見つかった欠陥がすべて座っていた、まさにその継ぎ目です。

### テスト

- Python 3847 件成功（+41）、Java 107 件成功（+6）。ミューテーション 9 件すべて検出: `String` に
  一律 1 MiB の上限を復活（まさにこのバグ — 2 MiB text のケースが検出）、`bytea` を String の
  上限まで緩める、デッドレター理由からサイズ/上限を削除、String の上限をチャンク予算から切り
  離す、壊れた `_engine` import 経路の復活。
- `tests/test_scripts_imports_resolve.py` を新規追加: `scripts/` のハーネスが import する
  すべての `dsql_migrator` 名を静的に解決します（スクリプトは実行しないので DB には接続しま
  せん）。`tests/test_no_undefined_globals.py` は `dsql_migrator` パッケージのみを走査し、
  `scripts/` はその外なので、この欠陥は検出できませんでした。

## v0.1.463

### 修正 (Fixed)

- **ブロッカー: 「Apply foreign keys」が Full Load の実行結果を破壊し、CDC への引き継ぎを妨げていた問題を修正。** アクションが `migration_state.job_id = job_manager.submit(...)` で投入されていました — 再試行の経路からコピーしたもので、そこでは新しいジョブが**正当にロードそのもの**です。ここでは Full Load パネルが FK ジョブを読むようになり、**ツール自身が実行しろと促したアクションを実行した瞬間**に: テーブルごとの結果が「No data available」になり、「7/7 tables settled」が 0/0 になり、緑の完了サマリが消え、**export watermark** が「the consistency point is captured when the migration starts」に置き換わりました。続いて CDC が「No usable Full Load watermark in this session」と報告し、CDC と参照整合性のどちらかを諦める状況になりました。ページの再読み込みでも復旧しませんでした。今はアクションが自分のジョブスロット(`fk_apply_job_id`)を使い、ロードのスロットには触れません。
  - データは一切危険にさらされていません — パネルと CDC のシードが読む**ジョブ記録だけ**が隠れていました。
- **未適用の外部キーの通知を `error` から `warning` に変更。** この通知は緑の「Full Load complete」の直下に描画され、そこの赤いカードは「自分のロードが失敗した」と読まれます — ワークショップ参加者が実際にそう読みました。ロードは成功しており、外部キーは次の必須ステップで、それがこのデザインシステムにおける `warning` の意味です。
- **実行中の進捗表示と停止手段を追加。** 以前はクリックしても確認ダイアログもスピナーも件数もなく、終わるまで何も表示されませんでした — カード自身が各制約が「子テーブル全体を読む」と警告しているにもかかわらず。実際のスキーマではオペレーターは固まったと判断して再度クリックします。今は「Applying foreign keys — N of M done」をスピナーとともに表示し「Stop applying」ボタンを提供し、実行中は開始ボタンを下げます。
- **Schema Conversion が外部キーを自動であるかのように説明しなくなりました。** 3 か所の通知が「(re)created at the end of Full Load」/「post-load ALTER TABLE … ADD CONSTRAINT pass」と述べ、ツールが自動で行うことのように読めていました。3 か所すべてが **「Apply foreign keys」** ボタンを明示し、明示的なステップであることとその理由(orphan 事前チェックが全子テーブルを読む)を述べます。

### テスト

- 3806 パス。ミューテーション 5 種すべて検出: ロードのジョブスロットの再上書き(アクション側と setter 側の両方)、error トーンの復元、実行中状態の削除、通知からボタン名の削除。

## v0.1.462

### 修正 (Fixed)

- **v0.1.461 の「Apply foreign keys」アクションが誤った形を保存しており、クリック後の次の描画で Data Migration ステップが `TypeError` になる問題を修正。** `_apply_foreign_keys` は**失敗件数(int)のみ**を返していました(ロードがサマリの 1 節に必要だったのはそれだけ)が、新しいアクションはそれをステップが描画する `(applied, skipped, failed)` のトリプルとして保存し、レンダラーが `list(<int>)` を呼んでいました。v0.1.461 が自動適用を削除したため、そのボタンは Step 3 で参照整合性に到達する**唯一の経路**です — つまり使った瞬間に壊れるステップを出荷しかけました。今は完全なトリプルを返します(アクションが唯一の呼び出し元です)。
  - **ユニットスイートではなくライブ検証が見つけました。** 実際のソウルのソース + DSQL ターゲットに対する Fargate 実行で `result=0` なのに制約が 3 つ実際に作られているという矛盾が手がかりでした。各部品にはユニットテストがありましたが、**継ぎ目にはありませんでした** — そこで `test_the_fk_action_result_renders` がアクションが*保存した*値をレンダラーまで運ぶようにし、int に戻すと 2 つのテストが失敗します。

### ライブ検証 (ソウル Fargate、実際の Aurora MySQL + Aurora DSQL)

v0.1.461 の新しいフローの end-to-end:

| 確認 | 結果 |
| --- | --- |
| ロードが完了し制約を**作らない** | PASS |
| ステップが未適用の件数を通知される | PASS (2/2) |
| アクションが適用し、制約がターゲットに実際に存在 | PASS (`(2, 0, 0)`) |

## v0.1.461

### 変更 (Changed)

- **外部キーをロードの最後の処理として自動適用するのをやめ、Data Migration ステップの明示的な「Apply foreign keys」アクションで適用するようにしました。** 各外部キーをゲートする orphan 事前チェックは子テーブル全体を読み、それが**すべての行が既に書き込まれた後**に走っていました — そのためロードするものが何も残っていない状態で「Full Load」が数分間未完了のままでした。このスキーマ(外部キー 15 個、子 15.46M 行)での実測: **直列 28.0 分、測定した並行度で 6.9 分**。今は**データが完了した時点で**ロードが完了として報告されます。
  - これにより 2 つのマイグレーション種別が 1 つのフローになります: CDC マイグレーションは元々カットオーバーのボタンで外部キーを適用してきました(シンクが順不同の行を流している間に FK があると違反を dead-letter します — SQLSTATE 23503)。Full Load 専用の経路だけが例外でした。
  - orphan 事前チェック自体は変更なく、依然として必須です。DSQL 自身の `ALTER TABLE ASYNC ... VALIDATE CONSTRAINT` では代替できません — **失敗が観測できない**ためです(ライブ確認: 実際に orphan があるのに `convalidated` が 240 秒間 false のままで「実行中」と区別できず、`sys.jobs` に行が最後まで現れず、同期 `VALIDATE CONSTRAINT` は `FeatureNotSupported`)。
  - **この方式が引き受けるリスクはクリックを忘れることで、3 重に防御します:** 実行サマリが未適用の件数と取るべき対応を明記し、ステップには静かなボタンではなく `error` トーンの通知(「N foreign key(s) not yet applied — 適用するまで参照整合性は確保されません」)を表示し、カットオーバーのランブックがマイグレーション種別に関係なく未適用の外部キーに対して同じアクションを既に提示します。
- **orphan 事前ゲートのファンアウトを 16 にしました — 選んだのではなく測定した値です。** 同じ FK 15 個に対するライブスイープ: 直列 1680.5 秒 | 8 並列 461.2 秒(3.64 倍) | **16 並列 414.0 秒(4.06 倍)** | 24 並列 415.7 秒(4.04 倍)。16 で飽和し 24 はわずかに悪化します — ボトルネックはクライアントの並行性ではなく anti-join を実行するクラスタです。すべてのアームが 15 個すべてを適用し、失敗は 0 でした。

### 既知の残件

Data Migration ステップで外部キーを適用しても、カットオーバーのランブックが同じアクションを提示するのは抑制されません(2 つの画面が別々の状態を保持しています)。再適用自体は安全ですが(重複した `ADD CONSTRAINT` は SQLSTATE 42710 として成功扱い)、orphan 事前チェックのコストを再度支払います。

## v0.1.460

### 変更 (Changed)

- **外部キーパスの orphan 事前ゲートを並行実行(上限 8)にしました — FK ごとの直列処理ではなくなりました。** v0.1.459 の 27 倍のクエリ改善後も FK 15 個・子 15.5M 行のスキーマで **end-to-end 28.0 分**かかっており、それがパスのコストのすべてです — `ADD CONSTRAINT ... NOT VALID` の DDL 自体は 0.18 秒でした。DDL は**直列のまま**(DSQL はトランザクションごとに DDL 1 つ)で、読み取りのみをファンアウトし、各ワーカーが自分の短命な接続を使います。
  - FK ごとに接続を開くのではなく上限を設けた理由: このパスは CDC マイグレーションでは**カットオーバー中**に、ドレイン中のシンクと並行して、稼働中のクラスタで実行されます。
  - 純粋な最適化です: 事前ゲートが失敗または欠落した場合は既存の直列チェックにフォールバックするため、判定とそのエラー処理は変わりません。失敗は例外として記録され、**決して「orphan 0」としては記録されません** — 0 と報告すれば違反行の上に制約を付けてしまいます。

### end-to-end の実測 (このスキーマ: テーブル 11 個、FK 15 個、子 15.46M 行)

| 外部キーパス | 実時間 | 適用 |
| --- | --- | --- |
| anti-join、直列 (v0.1.459) | **1680.5 秒 / 28.01 分** | 15/15 |
| anti-join、8 並列の事前ゲート (v0.1.460) | **472.9 秒 / 7.88 分** | 15/15 |

並行性のゲインは **3.55 倍**。1 つのビルド・1 回の実行で両方を測定し、どちらも 15 個すべてを適用しました。

手法についての注記 — これが一度結論を覆したため記録します: 直列パスについて最初に引用した 6 分は**1 ページのレイテンシからの外挿**で、実際より 4.5 倍楽観的でした。ページ単位の計測は累積オーバーヘッドと keyset が深くなるほど増えるコストを無視します。その投影値では 8 並列の実行(7.7 分)は退行のように見え、revert しかけました。end-to-end の A/B だけが 3.55 倍の改善であることを示しました。**投影値は実測ではありません。**

### 事前ゲートを削除できない理由(ライブ計測)

Aurora DSQL は `ADD CONSTRAINT ... NOT VALID` のみを受け付け、これは新規書き込みを強制しますが既存行は検査しません(両方確認済み: 不正な INSERT は `ForeignKeyViolation`、既存の orphan は受理)。自然な発想は `ALTER TABLE ASYNC ... VALIDATE CONSTRAINT` で DSQL にサーバー側検証させ、ツール側のスキャンをなくすことです。計測の上で**却下しました** — 失敗が観測できないためです:

| 観測点 | 実際に orphan があるとき |
| --- | --- |
| `pg_constraint.convalidated` | 240 秒間 `false` — 「実行中」と区別できない |
| `sys.jobs` | VALIDATE の行が**最後まで現れない** |
| 同期 `VALIDATE CONSTRAINT` | `FeatureNotSupported` — 同期的な判定手段がない |
| 対照: 成功ケース | 3M 行の子で 330 秒後に `convalidated` が `true` に |

成功は観測でき、失敗は観測できません。事前ゲートを外すと違反行を含む制約が何の合図もなく未検証のまま残り、遅い検査より悪い結果になります — したがってツール自身のカウントが判定として残り、並行性がレバーです。

レバーではないと計測で排除したもの(推測ではありません): ページサイズ(5 千〜25 万で行あたりの時間が同一、50 万は DSQL の 300 秒トランザクション上限を超過)、`array_agg` の keyset 境界のトリック(単体で 0.21 秒/ページ、`max()` に uuid のオーバーロードが実際に存在しない)、DISTINCT キーの anti-join(カーディナリティの高い FK で **5 倍遅い**)、semi-join して差し引く方式(**6 倍遅い**)。

## v0.1.459

### 変更 (Changed)

- **外部キーパスの orphan 事前ゲートが約 27 倍高速化しました — 結果は完全に同一です。** ページングされた orphan カウントが `COUNT(*) FILTER (WHERE ... NOT EXISTS ...)` を使っており、この形は相関サブクエリを**行ごとのスカラー式**として評価させます。そのため 2 つのテーブルを一括で突き合わせる代わりに、子行ごとに親テーブルを 1 回ずつ参照していました。今はページを `MATERIALIZED` CTE に固定して 2 回読みます — 1 回は `LEFT JOIN` の anti-join でカウント、1 回は keyset 境界用です。ウィンドウは依然**フィルタされず**、それが `FILTER` が守ろうとしていた正しさの性質です(フィルタされたウィンドウは PK 範囲を飛ばして過少カウントします)。
  - 実際の ap-northeast-2 クラスタで 3M 行の子の 10 万行ウィンドウを測定: **行あたり 0.59ms → 0.022ms**。FK 15 個の 8.5M 行スキーマ(子行の合計 15.5M 行をスキャン)では直列パスが **end-to-end 28.0 分**と実測されました(ページ単位の外挿では約 6 分でしたが、下記の注記を参照)。3 つの候補形式すべてが既存クエリと `(orphan_count, last_pk, row_count)` が完全に一致しました。
  - これはカットオーバー直前のゲートなので、コストが最も痛い場所に落ちていました: Full Load のマイグレーションでは Step 3 の終わりをブロックし、CDC のマイグレーションでは**カットオーバー中**に — ソースを既に凍結した後に — 実行されます。同じページングクエリが Validation の任意の orphan チェックも支えているため、同様に高速化します。
  - 推測ではなく先に測定で排除しました: ページサイズはレバーでは**なく**(5 千〜25 万で行あたりの時間が同一、50 万は DSQL の 300 秒トランザクション上限を超過)、`array_agg` の keyset 境界のトリックでもありません(それ単体ではページあたり 0.21 秒)。`max()` に uuid のオーバーロードが実際に存在しないため `array_agg` は維持します。

## v0.1.458

### 修正 (Fixed)

- **v0.1.456 が外部キーパスに入れた生存報告のレベルが誤っており、正常な実行が依然 reap され得た問題を修正。** パスは**外部キーごと**に 1 回報告していましたが、時間を費やしているのはそこではありません: orphan 事前ゲートは大きな子テーブルを 5000 行ページで走査し、3M 行なら約 600 ラウンドトリップかかるため、**外部キー 1 つ**でパスが数分沈黙しました。事前ゲートは**ページごと**に報告するようになりました — Validation のバウンドされたスキャンと同じ形です。
  - **ユニットスイートではなくライブ検証が見つけました。** 外部キーを保持した(15 個)11 テーブル・8.5M 行の実際の Full Load をソウルの Fargate で意図的に短い 90 秒のストール監視下で実行したところ、パスの途中で reap されました。計測が位置を正確に示しました: `_apply_foreign_keys` が +411.0 秒に開始、最後の生存報告が +412.3 秒、その後パスは戻らず。v0.1.456 を生んだレビューはこのコストを既に指摘しており("each orphan pre-gate pages the child at 5000 rows per round trip")、修正が報告を 1 階層上に置いていただけでした。

### テスト

- 3795 パス。ミューテーション 2 種すべて検出: ページごとの報告の削除、パスが事前ゲートへハートビートを渡さないようにする。

## v0.1.457

v0.1.453 で始めた洗い出しの完了です: **正当なユーザー操作が下から書き換えてしまう識別子でキー付けされた状態**。v0.1.453 は job id 問題の Full Load 側半分を修正し、今回は CDC 側半分と残りを修正します。

### 修正 (Fixed)

- **Full Load の再試行が、記録済みの CDC dead-letter をすべて読めなくしていた問題を修正。** `cdc_error_log_key` が `migration_state.job_id` をライブで返しており、再試行(「Retry unfinished tables」やテーブル単位の「Reload」— どちらも CDC ストリーミング**中でも**サポート)がそれを置き換えます。そのため CDC のあらゆる画面がストリーミング中に再キー化されました: DLQ カードが灰色の「0 quarantined / No records quarantined」に落ち、Download と Ask-AI-DBA ボタンが消え、テーブル単位の整合性バッジが「consistent」に反転し、スキーマドリフトのバナーが消えました — レコードは前の job id の下にそのまま存在するのに。キーはマイグレーション状態の生存期間中**固定**されるようになりました(Start over は新しい状態を作るので、固定がマイグレーションを越えて残ることはありません)。CDC 専用セッション向けのスタック単位フォールバックは変更ありません。
- **再試行後に DLQ カードの「the Full Load also set N rows aside」相互参照が消えていた問題を修正** — 系譜を解決せず素のキーを読んでいたため、カットオーバー直前に見る同じ画面の 2 つの半分が食い違っていました。今は系譜を解決し、AI DBA の `list_failed_full_load_tables` も同様です(再試行が再実行しなかったテーブルについてモデルに `"error": ""` を渡していた一方、隣の画面は理由を表示していました)。
- **CDC dead-letter が controller の再構築ごとに永続的なアクティビティログへ再書き込みされていた問題を修正。** 唯一の重複排除が controller のインメモリカーソルであり、controller は Start over・アプリ再起動・新しいブラウザセッションごとに再構築されます — そのため再構築ごとに 6 時間のブラインド look-back 窓を読み直し、すべてのレコードを再監査記録していました。隔離 N 件が 2N、3N 行になり、ログでは「パイプラインは何行落としたか?」に答えられなくなっていました。読み取りカーソルはセッション側に置かれ(再構築された controller は前回の位置から継続)、永続書き込みはレコード識別子単位で冪等になりました。
- **`_CDC_ANNOUNCED` が両方向に誤っていた問題を修正。** 再試行がキーを変えたため、すべての CDC イベントが AI フィードに再度アナウンスされ(ストリームが 2 回始まったように見える)、スタック由来のフォールバックキーはマイグレーション間で**同一**なので、Start over 後の新しい CDC 専用セッションは古いマーカーを引き継ぎ**何も**アナウンスしませんでした。今は固定キーに加えてマイグレーション状態の identity でもキー付けします。
- **AWS プロファイルやターゲットリージョンが変わってもキャッシュされた MSK Connect controller が無効化されなかった問題を修正。** そのため CDC 監視は古い identity を読み続けました: コネクタのヘルス、DLQ 深さ、テーブル単位の CDC 列が古いまま/空のまま(読み取りは fail closed)で、オペレーターが適用したばかりのプロファイル修正が何の効果もないように見えました。読み取り専用の画面に限られますが(Deploy/Start/Stop はクリック時にクライアントを構築)、静かに誤っていました。今は `(region, aws_profile)` が変わると破棄し、直接注入された controller は破棄せず現在の identity を採用します。
- **controller の DLQ 読み取りカーソルがロググループ単位でなかった問題を修正。** 別の CDC スタックにアタッチすると前のパイプラインのカーソルを再利用し、採用したパイプラインの以前の dead-letter がまったく表面化しませんでした — 隔離された行があるパイプラインの DLQ カードが「0 quarantined」と表示されました。カーソルと seen-id 集合はロググループ単位になりました。
- **再試行がロードを完了した後、再試行したテーブルのみ identity シーケンスが進んでいた問題を修正。** 最初の試行は不完全だったため何も同期せず(設計どおり)、再試行は自分の部分集合に絞っていました — そのため**最初の試行で成功した全テーブル**は、行がすでにその値を占めている状態で DSQL シーケンスが開始値に留まり、カットオーバー後の最初のアプリケーション INSERT が、オペレーターが疑う理由のないテーブルで重複キーで失敗し得ました。今は再試行が完了した実行のロードした全テーブルを同期します。

### 変更 (Changed)

- マルチプロセスのシャーディング規則が純粋な predicate(`_sharding_is_consistent` / `_table_may_shard`)になり、**振る舞いで**検証されます。以前のガードはソーステキスト `"_shardable_ok = bool(migrator._inputs.cdc_coexisting)"` を検証していましたが、これが拡張された条件(`... or _shared_snapshot`)の**接頭辞**として残ったため、通り続けながら何も守っていませんでした。さらにその上のコメントはコードがすでに捨てた不変条件を主張し続けていました(PostgreSQL の非 CDC REPLACE は今や 1 つの exported snapshot で安全にシャーディングされます)。振る舞いの変更はなく、規則を 1 か所で述べています。

### テスト

- 3793 パス。ミューテーション 5 種すべて検出。うち 1 つは当初**生き残りました** — controller identity のテストがミュータントと等価な経路しか通っていなかったため — そこで文書化した契約を実際に検証するようテストを強化しました。

## v0.1.456

ストール監視は生存時計を 900 秒更新しなかったジョブを失敗扱いにしますが、実際にその時計を更新していたのは Full Load の progress drain だけでした — そのため長時間かかる作業のほとんどが実行中ずっと沈黙し、**完全に正常なのに** reap されていました。そうした区間 9 個と、その背後にあったブロッキング待ち欠陥 2 件をまとめて閉じました。

設計メモ: 生存報告は**実際の作業単位の境界**(完了したページ・オブジェクト・テーブル・外部キー、または意図的な待機の 1 スライス)でのみ行い、バックグラウンドタイマーは使いません。タイマーが独りで刻むと、本当に固まったジョブでも生存が記録されてしまい、それは監視が捕まえるべき対象そのものです。この鏡像が v0.1.454 の逆方向の修正です: 純粋に診断目的の読み取りは生存を記録しては**いけません**。

### 修正 (Fixed)

- **15 分を超える検証がストール失敗として報告されていた問題を修正。** 進捗が UI 状態にのみ送られジョブには届かなかったため、テーブルごとの正確な `COUNT(*)` + MD5 チェックサムと後続の identity resync を含む実行全体が 1 つの沈黙区間でした。reap は取り消せない(`_mark_done` は FAILED を上書きしません)ため、オペレーターは赤い「Failed」バッジの下に緑の MATCH レポートを見ながら Cut over が開かない状態になりました。今はテーブル単位と**バウンドされたページ単位**の両方で報告します: 1000 万行の CHECKSUM テーブル 1 つが数千回のページ往復であり、それだけで窓を超えるため、6 つのページングスキャン(ソース/ターゲットのカウント、両方のチェックサム、PK reconcile ストリーム、orphan カウント)が新設の `Validator.set_page_hook` シームでページごとに報告します。
- **Full Load の後処理テール全体が沈黙していた問題を修正** — ビュー再作成、外部キーパス、identity resync がすべて progress drain の join 後に走ります。このテールは上限がありません: 構築中の親インデックスごとに最大 300 秒(そうした親が 4 つなら 1200 秒)に加え、FK ごとに O(行) の orphan 事前ゲート。そのため完全に成功したロードが FAILED と表示され、Validation まで閉じられました。今は外部キーごと、および構築中インデックスのポーリングごとに報告し、**停止要求にも従います**(Stop を押してもパスの残りを走り続けていた問題)。
- **Full Load の事前 DDL パスも沈黙していた問題を修正** — 「drop & reload」対象テーブルを直列に DROP+再作成し、各テーブルで新しい DSQL 接続と DDL が必要で、これが生存を担う drain スレッドの開始**前**に走ります。数百テーブルあると 1 行もロードしないうちに窓を超えました。今は再作成したテーブルごとに報告します。
- **意図的にスロットルされた Full Load が「応答なし」として reap されていた問題を修正。** ソース負荷 governor の一時停止が pause/resume の**遷移時のみ**生存を報告していたため、持続的な一時停止 — `max_source_threads_running` ガードの存在理由そのもの — が死んだワーカーと区別できませんでした。今は in-process 経路とシャード経路の両方で待機スライスごとに報告し、drain の一時停止リーダー数を乱さない生存専用マーカーを使います。
- **Full Load の生存報告が時間ではなく行数ベースだった問題を修正。** 10,000 行たまってから flush していましたが、これは 10,000 行が常に窓内に収まるという前提でした — 幅の広い/LOB の大きい行では偽であり(値が DSQL の約 1 MiB 上限に近いとバッチは 8 行程度に制限)、総行数が 10,000 行**未満**のテーブルではテーブル途中の flush が一切なく、沈黙区間がテーブルロード全体でした。今は 30 秒の時間下限でも flush します。
- **Schema Conversion apply、Evaluation、カットオーバーの「Apply foreign keys」ジョブも生存を報告していなかった問題を修正。** それぞれ別の形で上限がありません — DDL 文ごとに新しい IAM トークン/TLS の DSQL 接続、非常に大きなスキーマのテーブル単位ソースリフレクション、Full Load の FK パスと同じ O(行) の orphan 事前ゲート。3 つすべてがオブジェクト/フェーズ/FK の境界で報告します。
- **固まった書き込みバッチ 1 つが Stop を永久にブロックし得た問題を修正。** DSQL 接続は `connect_timeout` のみを設定し、ソケット read タイムアウトも keepalive もありませんでした — そのため文の実行中にソケットがブラックホール化すると(NAT/ENI アイドルタイムアウト、ENI の消失)`cursor.execute` が OS 既定値まで待ち、drain が完了せず、スレッドプールはワーカープロセスと違って終了させられません。今は PostgreSQL ソースエンジンが既に行っているのと同じく TCP keepalive と `tcp_user_timeout` を有効にします。`statement_timeout` ではなく keepalive を選んだのは意図的です: keepalive は転送中のデータがないときだけ探査するため、正常だが遅い文(大きな keyset チェックサムページ)を打ち切らずに**死んだ**ピアを検出し、既存の再接続/OCC リトライへ渡します。**実際の DSQL クラスタでライブ検証済み** — サポートされない接続オプションは、ユニットスイートが緑のまま全接続を壊します(v0.1.438 はそうして出荷されました)。
- バッチ drain の `wait(FIRST_COMPLETED)` が 1 つの中断不能なブロックではなく短いバウンド待ちの連続になりました。バッチが完了するまで戻らない点は変わらないので、bounded-parallelism の保証はそのままです。

### テスト

- 3786 パス。ミューテーション 5 種すべて検出: heartbeat プリミティブの無効化、validation のページシーム削除、ページャーがフックを呼ばないようにする、FK パスの FK ごとの報告削除、governor のスライスごとの報告の無効化。

## v0.1.455

### 修正 (Fixed)

- **v0.1.454 のキャンセル teardown がワーカーを 1 つも終了できていなかった問題を修正。** `pool.shutdown(wait=False, cancel_futures=True)` を先に呼び、その後で `pool._processes` を読んで固まった子プロセスを終了しようとしていましたが、CPython の `Executor.shutdown` は最後に `self._processes = None` を**無条件で**(どちらの `wait` でも)設定します。そのためループは空のマッピングを回っていました。Stop 自体は依然すぐ戻りましたが(同じ shutdown がマネージャースレッドを片付ける副作用による)、ワーカープロセスは生き続けており、それぞれソース接続を保持し、ユーザーがロードを止めた後も進行中のバッチを 1 つコミットし得ました。子プロセスは shutdown の**前**に取得するようにしました。
  - ユニットテストがこれを隠していました: 手書きのプールダブルが `shutdown` 後も `_processes` を保持していたため、何も終了しない teardown が成功として報告されていました。ダブルを CPython と同じ挙動にし、さらに固まった子プロセスを持つ**実物**の `ProcessPoolExecutor` を動かして本当に死んだかを検証するテストを追加しました — このファイルでダブルやソーステキストの検証が実際の欠陥を覆い隠した 3 度目です。

## v0.1.454

テストの盲点 — 停止した時計や、テスト自身が注入した値を検証する形のために、あるバグの種類を**構造的に**検出できなかった箇所 — を掘って見つけた欠陥 4 件です。同じ方法で調べた 2 領域は動作が正常(CLEAN)で、欠けていた検証だけを追加しました。

### 修正 (Fixed)

- **ワーカーが固まると Stop が完了しなかった問題を修正。** スライスされたキャンセル待ちは猶予期間の満了を正しく検出して待機を放棄しますが、`break` が `with ProcessPoolExecutor(...)` の外へそのまま抜け、その `__exit__` が `shutdown(wait=True)` を呼ぶため、**実行中のすべての作業が終わるまで**戻りません。つまり猶予期間がまさに諦めたそのワーカーでブロックしていました(`future.cancel()` は既に実行中のタスクを止められません)。結果としてジョブは RUNNING のまま、UI は「finishing the current batch」を表示し続け、ログは既にプールを破棄したと主張していました。放棄パスで作業の受け付けを止めてワーカープロセスを終了させるようにしたので、続く `shutdown` は即座に戻ります。既存のテストは `inspect.getsource` の部分文字列だけを検証し待機を実行しなかったため、このブロックを通していました。
- **診断目的のメモリサンプルが「進捗」として数えられ、固まった Full Load が決して回収されなかった問題を修正。** メモリ圧迫サンプラーが進行中テーブル名を `handle.update`(**書き込み**パス)経由で読み、`JobManager.apply_update` はストール監視の生存時計である `last_progress_at` を無条件に更新します。そのためワーカーが固まりメモリだけが増える Full Load は、行数が凍結したまま RUNNING に無期限に留まり、終了手段もありませんでした。`JobHandle` に生存時計に触れない読み取り `snapshot()` を追加し、サンプラーはそれを使います。
- **Validator の再接続バジェットが再接続自体を保護していなかった問題を修正。** `_ReconnectingCursor.execute` のリトライ `try:` が `_live()`(DSQL 接続ファクトリ)と `.cursor()` の**後**から始まっていました。そのため、このバジェットが自らの存在理由として記している失敗 — 「新規接続が一時的に DSQL の新規接続レート制限に当たる」 — が 4 回中 1 回、3.0 秒の予算のうち 0.5 秒だけで抜け出ていました。そのテーブルは生のドライバメッセージとともにエラーとして報告され、リトライが吸収すべき一時的な事象でカットオーバーのゲートが閉じていました。
- **上限のないソースリトライのバックオフが、健全なジョブを「stalled」と誤判定させ得た問題を修正。** `base * 2**(attempt-1)` にクランプがなく(同リポジトリの `core/occ.py` にはあります)、どちらの待機ループも生存を報告していませんでした。そのためリトライ予算を上げると 900 秒のストール窓より長い待機が生じ、監視は**意図的に待っている**ジョブを失敗扱いし、ツール自身が選んだ待機を「応答しないソース/ターゲット接続」のせいにしました。遅延に上限を設け(`_SOURCE_RETRY_MAX_DELAY_SECONDS`、ストール窓より小さく)、待機スライスごとに明示的なハートビートを送ります — 子プロセスからは進捗キュー経由(`_HEARTBEAT`)で送り、drain がそれをジョブ状態を一切変えない生存スタンプに変換します。

### テスト

- 4 件すべてに回帰テストを追加し、ミューテーションで確認しました(7 種すべて検出): プールの teardown を戻す、teardown を待機させる、サンプラーを書き込みパスに戻す、バックオフのクランプを外す、ハートビートを外す、再接続をリトライの外に戻す、`snapshot()` が生存時計を更新するようにする。
- CLEAN と判定された 2 領域(動作は正常、カバレッジのみ欠如)にガードを追加しました:
  - CDC の deploy/delete 待機のデッドラインは**実際に発火します**(決して落ち着かないフェイクで検証)。ただし両方の待機がポーリングごとにハートビートを送り、ストール監視を意図的に無効化するため、**デッドラインが固まった待機を終わらせられる唯一の仕組み**です — にもかかわらず `_monotonic_deadline`/`_deadline_passed` には直接のテストがなく、符号や単位の誤りが「終わらないジョブ」としてグリーンで出荷され得ました。
  - `SourceLoadGovernor` の TTL キャッシュは**実際に失効します**。唯一の TTL テストが時計を凍結していたため、「窓の内側でキャッシュ」と「永久にキャッシュ」を区別できませんでした — ミューテーションで確認: 永久キャッシュのミュータントでもそのテストは通ります。

## v0.1.453

### 修正 (Fixed)

- **FK パスがすべての外部キーについて「インデックスはまだ構築中 … waited 0.0s」を記録していた問題を修正。** 経過時間タイマーが最初のカタログ照会の**前**に開始しており、その照会は DSQL のラウンドトリップ(IAM トークン + TLS)であるため、照会自体のレイテンシが報告される待機時間に入り、一度も待っていない場合でも 0 になりませんでした。呼び出し側はその値が非ゼロであることをログの条件にしているため、通常の実行でも FK ごとに 1 行出力され — 0.0 秒待ったのに「まだ構築中」という自己矛盾であり、このログを導入した目的(通常実行では静かであること)の正反対でした。実際の FK 6 個の実行では 6 行のうち 5 行が誤りでした。タイマーは**ポーリング待ちのみ**を測るようになりました: まず照会し、状態が `building` でなければ正確に `0.0` で即座に返します。本物の待機(同じ実行の 32.6 秒)は引き続き記録されます。
  - このヘルパーの既存テストはすべて `monotonic=lambda: 0.0`(**停止した時計**)を注入し、呼び出し側のテストはヘルパー自体を `("valid", 0.0)` にモンキーパッチしていたため、実際のタイマーが一度も動いていませんでした。新しいテストは実際に動かします。
- **上記の修正を敵対的にレビューする過程で、同じパスに加えた堅牢化:**
  - 待機中の一時的なカタログ読み取り失敗が待機を中断しなくなりました。`unique_index_state` はあらゆる例外を飲み込んで `None` を返しますが、ループ条件(`while state == "building"`)がそれを「もう構築中ではない」と解釈していました — そのため 1 回の失敗で 300 秒の待機がポーリング 1 回で終わり、`ADD CONSTRAINT` が待っていたはずのインデックス構築と競合しました。不明な読み取りはスキップし(構築中であったことは既に分かっている)、最後に判明した状態を保持するため、失敗理由が汎用的な「手動で適用してください」に劣化しません。
  - 詰まった親インデックスは、参照する外部キーごとではなくパスごとに**一度だけ**待機します。待機は FK 単位ですがインデックスは共有されるため、1 つの親を参照する FK が N 個あると 300 秒の予算を N 倍消費し、ほぼ同一のログを N 行出力し、ポーリングごとに新しい DSQL 接続を開いていました。
  - ログがオペレーターに Python のリテラルを表示しなくなりました(「then it was None」)。各状態は外部キーにとって何を意味するかを示す文で描画されます。
  - ヘルパーの戻り値アノテーションが `Optional[str]` でしたが、実際の戻り値は 3 か所すべて `(state, waited_seconds)` のタプルでした。
- **再試行が、再実行しなかったテーブルの隔離理由を消し、そのテーブルの復旧アクションまで一緒に失わせていた問題を修正。** エラーログは job id でキー付けされますが、再試行は**新しい** job id で動作し(job manager が id の再利用を拒否します)、再試行のシードは再実行しないチャンクを隔離行**カウントとともに**引き継ぎます。そのためそれらのテーブルはドロップ行カウントだけがあり理由のない状態で描画され、v0.1.452 の「Exclude column & reload」はまさにそのレコードを条件にしているため、**その機能が必要なテーブルでボタンが消えました** — 大容量 LOB のテーブル 1 つを直すと他が取り残され、Start over しか残りませんでした。`MigrationJob` が `table_error_job_ids`(テーブル → そのレコードを所有する job id)を持ち、再試行時に設定します: 再実行したテーブルは意図的に除外して白紙の状態にし、それ以外は実際に記録した job id を保持し、再試行を繰り返しても系譜が合成されます。親リンクではなく自己完結型にしたため、先祖の参照が不要で job のプルーニングにも耐えます。エラーログは append-only のままで、ストレージの Protocol も変更していません。
- **「N row(s) quarantined and ACCEPTED」の監査行が再試行で過少カウントしていた問題を修正。** 再試行が再実行しなかったテーブルの分だけ少なく数え、オペレーターが恒久的な削除に同意する量を実際より小さく示していました。同じ系譜にまたがって数えるようになりました。
- **復旧アクションがエラーログに一切依存しなくなりました。** 隔離パネルは永続的なチャンク単位の `rows_quarantined` も条件にするため、インメモリのエラーログが失われた復元セッションでもカードを丸ごと隠さず「Exclude column & reload」を提供します。

## v0.1.452

### 追加 (Added)

- **やり直さずに大容量 LOB の隔離から復旧: 隔離カードの「Exclude column & reload」。** Aurora DSQL の 1 値あたり約 1 MiB の上限を超えた値は dead-letter 処理され、テーブルは隔離行を残したまま `DONE` で終わりますが、**Oversized LOB columns (optional exclusion)** のチェックボックスはロードを一度実行するとロックされます — そのため問題の列を除外する手段はセッション全体を破棄する **Start over** だけでした。今後は隔離カードから直接復旧できます: そのテーブルの LOB 列を一覧するピッカーを開き、隔離理由に示された DSQL 型とソース型が一致する列をあらかじめチェックし(`bytea` -> `mediumblob`/`longblob`、`text` -> `mediumtext`/`longtext`)、確認すると除外を記録してそのテーブルだけを drop・再作成して再ロードします。確認ダイアログには影響を明記します: その列は全行で NULL になり、除外はマイグレーション全体(CDC キャプチャを含む)に適用され、テーブルは drop して再作成されます。
- 除外列の集合がすでに CDC パイプラインに焼き付いている場合(シンクがストリーミング中、または CDC スタックが `infra` / `running` / `provisioning` / `partial` / `unstable`)や、検証済みの接続がない場合は、ボタンを**隠さずに無効化し、理由をツールチップで**示します — コントロールが黙って消えると機能がないものとして読まれ、本当に必要なのはその理由だからです。除外できる LOB 列がないテーブルではまったく描画しません。

### 修正 (Fixed)

- **import の抜けが、描画された画面のランタイム `NameError` として出荷されないようにしました。** `tests/test_no_undefined_globals.py` がパッケージの全モジュールを import し、各関数のバイトコードから `LOAD_GLOBAL` の名前を走査して、モジュールのグローバルにも組み込みにも解決しない名前があれば失敗します。v0.1.448 を落としたのはこの種の欠陥であり、モジュールの import が成功することは呼び出し箇所の名前が解決することを意味しません。

## v0.1.451

### 修正 (Fixed)

- **Full Load の確認ダイアログがまったく開かないことがある問題を修正(`UnboundLocalError`)。**
  append/drop のラジオは、プローブしたテーブルに行があり**かつ** CDC がストリーミング中でない場合にのみ
  作成されます(シンクがストリーミング中は replace が無効)が、その変更ハンドラは「行がある」というより
  緩い条件で接続されていました。そのため CDC ストリーミング中かつプローブしたテーブルに既にターゲット行が
  ある組み合わせでは `reload_choice` が束縛されず、ダイアログの**構築自体**が例外を投げて表示されません
  でした。テーブル単位の **Reload** と **Retry unfinished tables** から到達可能な経路です。現在は
  ハンドラのガードがラジオの作成条件と厳密に一致します。

## v0.1.450

### 修正 (Fixed)

- **Drop & reload がツール自身が作成した外部キーにブロックされ、ビューのせいだと誤診する問題を修正。**
  DSQL は `order_items` の外部キーが `orders` を参照している間 `DROP TABLE orders` を拒否しますが、
  `Full load only` の実行がまさにその FK を積載後パスで作成します — そのため後から **Drop & reload** を
  選ぶと、ツールが作った状態にツールが阻まれていました。現在は再作成パスが先に削除し、既存の積載後パスが
  作り直します。依存**ビュー**パスが既に用いていた pre-drop/recreate の対と同じ構造です。この移行の変換が
  所有し、かつ**親が置換対象**である FK のみを扱います(apply パスと同じ `foreign_key_ddls` から導出するため、
  手作業で作られた制約は決して削除されず、カタログ読み取りも不要)。置換されるテーブルに**付いている** FK は
  `DROP TABLE` が一緒に持っていくため対応不要です。削除はそれぞれアクティビティログに記録され、制約名と
  「積載後パスが再作成する」旨を併記します。
- **失敗メッセージが原因を誤って示し、実行不可能な指示を出していた問題を修正。**
  `dependent_objects_hint` は `view|materialized view … depends on` のみを解析していたため、DSQL の実際の
  DETAIL(`constraint fk_order_items_orders on table order_items depends on table orders`)がフォール
  バックに落ち、「usually a view」とビューを指し「object browser で依存オブジェクトを選択せよ」と案内して
  いました — 外部キーは object browser の項目ではないため実行不可能で、ユーザーはその画面から抜け出せません
  でした。現在は制約名とそのテーブルを明示し、実際に可能な操作(自分で削除する、または Append を選ぶ)を
  提示します。解析できないフォールバックもビューだと断定せず、2 つの原因とそれぞれの対処を併記します。

## v0.1.449

### 修正 (Fixed)

- **BLOCKER: 0.1.448 で Data Migration ステップが全く描画できなかった問題を修正。** 同リリースは
  `ui/data_migration/__init__.py` に `lob_exclusion_lock(...)` の呼び出しを追加しましたがヘルパーを
  インポートしておらず、描画ごとに `NameError: name 'lob_exclusion_lock' is not defined` が発生し、
  Full Load 画面には "Data Migration could not be displayed" しか表示されませんでした。存在しない
  グローバル名は関数が**実行された**ときに初めて raise されるため、モジュールのインポートは正常で、
  イメージが 3 つのレジストリと 2 つのライブアプリスタックに到達するまで誰も気づきませんでした。
  0.1.448 は使用せず、0.1.449 に上げるか 0.1.447 に留まってください。

### 追加 (Added)

- **この欠陥を通してしまった種類全体を防ぐガード** (`tests/test_no_undefined_globals.py`)。各モジュールを
  インポートした後、すべての関数のバイトコードから `LOAD_GLOBAL`(モジュールレベル/組み込み名を読む
  opcode)を走査し、各名前が実際に解決されることを検証します。インポートされていないヘルパーの呼び出しを
  **すべてのモジュール**で(ネストした関数や内包表記も含めて)検出し、NiceGUI のダブルも描画も新しい依存も
  必要としません。実際の欠陥で検証済み — インポートを外すと
  `build_data_migration_screen.<locals>.content: lob_exclusion_lock` で失敗します。関数内インポート
  (本リポジトリが意図的に用いる遅延インポート)は `LOAD_FAST` にコンパイルされるため影響しません。
  - 0.1.448 の変更を守るはずだった回帰テストは `inspect.getsource` を使っており、ソース**テキスト**を
    読むためインポートが無くても通っていました。現在はモジュール名前空間経由で名前を解決します。2 リリースで
    **2 度目**の「ヘルパーは検証したが呼び出し側は検証していない」テストであり(v0.1.446 のコミットメッセージが
    1 度目を記録)、そのため今回は変更ごとではなくパッケージ全体に機械的に適用される検査を追加しました。

## v0.1.448

### 修正 (Fixed)

- **外部キーのインデックス待機が痕跡を残さず、v0.1.446 の修正を現場で検証できない問題を修正。**
  `_wait_for_referenced_unique_index` は参照先の一意インデックスがビルド中の間ポーリングしていましたが、
  ログを 1 行も残していませんでした(アクティビティエントリもロガー呼び出しもなし)。そのため成功した実行で
  「待機が FK を抑えてインデックスの準備を待った」のか「競合に勝っただけ」なのかを区別できませんでした —
  最後のテーブル積載と FK パスの間隔はどちらでも約 5.4 秒で、アクティビティログも CloudWatch もその区間が
  空でした。実際に待機が発生した場合は、経過時間と何を待ったかを示す INFO を 1 件記録します。インデックスが
  すでに valid だった通常のケースでは何も記録しないため、通常実行にノイズは増えません。失敗詳細にも経過
  待機時間を含めたので、オペレーターは「インデックスのビルドが遅い、少し後に再試行」と「そのような
  インデックスが存在しない」を区別できます — 両者は同じ SQLSTATE を返します。
- **Full Load 画面で凍結された oversized-LOB チェックボックスが理由を説明します。** この画面は
  `lock_reason=None` を渡しており、パネルは `if locked and lock_reason` のときのみ文言を描画するため、
  ボックスは**説明なしで**凍結されていました — そのパネル自身の注釈が禁じる「静かに凍結されたボックスは
  バグとして読まれる」状態です。テーブルピッカーの文言もこの状況をカバーしません: 「別の**テーブル
  セット**を移行するには Start over」としか言わず、列の除外を忘れたユーザーが変えたいのは**列**なので、
  自分の状況に当てはまる案内として読めません(出口は同じなのに)。現在はこのケースのために既に書かれていた
  LOB 専用の `lob_exclusion_lock` の文言を使用します — 除外列がこの移行に固定されること、今変更すると
  積載済みの行と CDC が取得する内容が食い違う理由、そして変更するには 'Start over' であることを説明します。

## v0.1.447

### 変更 (Changed)

- **ソースを単一の MySQL データベースにスコープした際、そのデータベース名がターゲットで失われる問題を修正。**
  Connect で `Database` を指定するとインベントリ名が**非修飾**(`orders`)のままとなり、変換が
  `CREATE SCHEMA` を出さずテーブルが DSQL の既定 `public` スキーマに作成されていました。cluster-wide モード
  (`Database` 空)は常に修飾するため(`ecommerce.orders`)、**同じソースがフィールド 1 つで異なるターゲット
  レイアウトを生成**し — そのフィールドの説明は名前ではなく**範囲**を述べています — 差異を知らせる場所も
  ありませんでした。現在は単一 DB モードも修飾するため、MySQL の `ecommerce.orders` が DSQL の
  `ecommerce.orders` になります。これにより 4 つが同時に解決します。
  - `ecommerce.orders` で問い合わせるアプリケーションが cut over 後もそのまま動作します(従来は
    `public.orders` に書き換える必要がありました)。
  - データベースを 2 つ移行しても衝突しません — 従来は両方が `public` に入り、同名テーブルが互いを
    上書きしていました。
  - **単一 DB モードの CDC が構造的に破綻していました。** Java シンクは常にターゲットを
    `<ソース db>.<テーブル>` として導出します(`DebeziumEvents.resolveTable`、その注釈自体がスキーマを
    落とすと「ストリーミング変更が静かに `public` へ流れ、1 つのテーブルが 2 つのスキーマに分裂する」と
    警告しています)が、コントロールプレーンは非修飾名を渡していました: Debezium の
    `table.include.list` は何にもマッチせず、`SinkTopics` は Debezium が書かないトピック名を指し、流れた
    レコードは `public.orders` しか無いターゲットに `ecommerce.orders` として書かれていました。既存の
    E2E/ソークはすべて修飾名で実行されており、この経路は一度もカバーされていませんでした。
  - 外部キーの**親**も子と一緒に修飾されます。子だけを修飾すると `ecommerce.orders` が裸の `customers` を
    参照し、これはターゲットの既定 `"$user", public` search_path で解決されるため、orphan 事前チェックが
    42P01 を出して**すべての外部キーがスキップされる**か、以前の非修飾実行のテーブルが残るクラスタでは
    古い `public.customers` に静かに結び付き、死んだデータに対して整合性を強制していました。
- **この変更前に保存されたセッションも復元できます。** 古いスナップショットは非修飾名を保持しているため、
  復元時に選択が解決できず(`TableSelectionError`)、オブジェクト単位の変換編集が孤立し、Validation
  レポートが存在しないテーブルを指していました。現在は復元時に非修飾名を現在の修飾規則へ引き上げます
  (インベントリ + FK の親、選択、編集済み DDL、Validation レポート)。すでに修飾済みのスナップショットと
  ソース DB が記録されていないスナップショットは変更しません。古いビルドが `public` に作成したテーブルは
  **意図的に整理しません** — その配置が欠陥であり、保存する価値のある状態ではないためです。

## v0.1.446

### 修正 (Fixed)

- **積載後の外部キーパスが `CREATE INDEX ASYNC` と競合し、複合主キーの親を参照する外部キーを静かに
  取りこぼす問題を修正。** Full Load が**再作成**する必要のあるテーブル(複合 PK の再キーが代表例)は
  セカンダリインデックスを積載**後**に `CREATE INDEX ASYNC` で作成しますが、この文は DSQL が
  バックグラウンドでビルドする間に即座に返ります。FK パスは数秒後に実行され一切待たなかったため、親の
  単一列一意性がその非同期インデックスにのみ依存する FK は `SQLSTATE 42830`(*there is no unique
  constraint matching given keys for referenced table*)で失敗しました。競合状態のため同じ手順が
  ある実行では成功し次の実行では FK を失いました(観測: `6 applied, 0 failed` → `5 applied, 1 failed`、
  最後のテーブル積載と失敗の間は 5.3 秒)。データ損失はありませんが、参照整合性が欠けたまま
  マイグレーションが「成功」で終わっていました。現在は制約を追加する前に参照先の UNIQUE インデックスが
  valid になるまで待機します。
  - DSQL は必要なインデックスが**無い**場合と**まだビルド中**の場合で同じ 42830 を投げるため、
    `pg_index.indisvalid` で両者を区別します(新 `unique_index_state()`、ライブ検証: ビルド中は
    `indisvalid=false`、完了で true)。**building** は待機(テーブルサイズに比例するため余裕を持たせつつ
    上限あり)、**absent** は待つ意味がないため即座に返し、ビルドが止まった場合は上限で諦めて実行を
    ぶら下げません。
- **適用できなかった外部キーの理由を記録します。** オペレーターがダウンロードして runbook に貼る成果物で
  あるアクティビティログには「could not be created automatically; apply it manually」という固定文言のみが
  残り、実際の例外はモジュールロガーにしか行きませんでした(CloudWatch にも警告 1 行のみ、ドライバー
  メッセージなし)。現在は SQLSTATE、ドライバー自身のメッセージ、オペレーター視点の原因(インデックス
  ビルド中 vs 一意インデックスが存在しない)、そして再実行すべき `ALTER TABLE … ADD CONSTRAINT` 文を
  そのまま含めます。
- **外部キーが欠けているのに `run completed` がクリーンな SUCCESS に見える問題を修正。** 要約には
  「N table(s) loaded」しかなく、その行だけを見る人は欠落を見落としていました(この失敗が参加者の
  ミスと誤解された経路)。失敗があれば「N foreign key(s) NOT applied」を付記し、正常実行の文言は
  そのまま維持します。

## v0.1.445

### 修正 (Fixed)

- **v0.1.444 の CDC 外部キーゲートが本来の対象フローで発動せず fail-OPEN になっていた問題を修正。**
  ターゲット照会の非修飾(bare)名の分岐が `pg_table_is_visible(c.oid)` でフィルタしていましたが、これは
  接続の `search_path` に依存し、ツールの DSQL 接続は既定の `"$user", public` を使います(search_path を
  設定するのは Query Playground のみ)。そのためターゲットのテーブルが他のスキーマにあると `[]` として
  読み戻され — このリーダーは `[]` を「カタログを読み、このテーブルには本当に無い」と文書化しています —
  ゲートはクリーンなターゲットと判断し、外部キーが強制されたままストリーミングを開始していました。
  元の静かなデータ損失欠陥がそのまま残っていたことになります(順序が入れ替わった子行が
  `SQLSTATE 23503` で恒久的にデッドレター)。ライブで確認: 同じテーブルが修飾名では
  `['fk_child_parent']`、非修飾名では `[]` を返し、ゲートがブロックから通過へ反転しました。現在は非修飾
  名を**すべてのユーザースキーマ**で解決するため(システムスキーマを除外 — 本モジュールが既に用いる
  idiom)セッション状態に依存せず、同名が**複数**のユーザースキーマで制約を持つ場合は推測やマージを
  せず `None`(曖昧 → ブロック)を返します。制約が本当に無いテーブルは引き続き `[]` なので、通常の
  CDC 開始は妨げられません。
  - 兄弟のリーダー(`target_primary_key_columns`、`target_primary_keys`、
    `target_required_columns_without_default`)も同じ `pg_table_is_visible` idiom を使いますが、同じ形では
    影響を受けません: ミスは `None`(不明)に落ち、「無い」と積極的に主張しません。ただし search_path
    外の非修飾名では情報を失うため、これらの呼び出し元が Full Load の recreate/append 判断を左右する
    ことを踏まえ、修正リリースでは変更せず別の後続課題として記録しました。

## v0.1.444

### 修正 (Fixed)

- **`Full load only` 実行が残した外部キーにより後続の CDC が行を静かに捨てる問題を修正。**
  Full Load の積載後パスは 3 つの CDC シグナルのいずれも設定されていない場合に保存済み外部キーを適用し
  VALIDATE まで行いますが、`Full load only` 実行ではその 3 つすべてが未設定です — 積載時点では CDC が
  後続するか分からないためです。その後同じセッションを `CDC only` に切り替えてストリーミングを開始すると、
  シンクは複数タスクにまたがり親子順序の保証なく変更レコードを適用するため、子行が親より先に到着して
  `SQLSTATE 23503` で拒否され、**恒久的にデッドレター**されます。23503 はシンクの一時的エラー集合に
  含まれないため再試行がなく、タスクは生き続けオフセットだけが進みます。つまり何も大きく失敗しないまま
  行が失われ、競合状態なので同じ手順で通過(`Quarantined 0`)することも失うこともありました。ツール自身が
  文書化したモデル(「Aurora DSQL では cut over でのみ再作成し、レプリケーション中は決して作らない」)にも
  正面から矛盾していました。現在は CDC 開始時にターゲットを先に検査し、強制された外部キーがある間は
  拒否します。
  - Start CDC ダイアログがイベントループ外でターゲットの `pg_constraint` を読み、何がブロックしているかを
    正確に名指しし理由を説明して Start を無効化します。
  - **Remove foreign keys** 操作はこのマイグレーションの変換が生成した制約のみを削除します
    (`(テーブル, 制約名)` のペアで照合 — ユーザーが作成しツールが復元できない制約には決して触れません)。
    各削除をアクティビティログに記録し、ストリームがドレインした後に cut over の既存の冪等な
    「Apply foreign keys」ステップが再作成します。
  - 何かが作成される直前のジョブ本体で同じ検査を繰り返すため、ダイアログを経由しない **Retry CDC**
    経路もカバーされます。
  - 検出は **fail closed** です: カタログが読めない場合はブロック扱いにします — 読めなかったターゲットを
    「外部キーなし」と報告すると、このゲートが存在するまさにその状況で門が開いてしまうためです。

## v0.1.443

### 変更 (Changed)

- **複合キー警告の重大度を一つに統一。** v0.1.442 で古い "Not yet supported with CDC." の記述を
  修正しましたが、その代わりに安心させる表現(「CDC handles this automatically」)を入れたため、
  ヘッダーが命令形である(「Queries must use the new composite key after cutover」)橙色の警告
  ボックス内で不自然に読め、ユーザーが実際に取るべき行動が薄まっていました。現在は同じ事実を
  それが含意する義務として記述します — 変更レコードは複合キーでキーイングされるため、キー列を
  一つでもキャプチャから除外するとそのテーブルのレプリケーションが停止します。トーンは `info`
  ではなく `warning` を維持します: IDENTITY オプションの助言的な案内(「ギャップと緩い順序を
  想定せよ」)とは異なり、複合キーの選択は**必須**のアプリケーション変更と DSQL のハードな不変性
  制約を生じさせ、どちらを無視しても cutover 後にアプリケーションが壊れます。

## v0.1.442

### 修正 (Fixed)

- **複合キー警告の「CDC 未対応」表記を修正。** Schema Conversion で「Composite key」を選ぶと警告の末尾に
  "Not yet supported with CDC." が付いていました。このオプションが入った v0.1.64 当時は事実でしたが、その後
  複合キー CDC が実装されました — `composite_key_columns_for_cdc()` が Debezium に対しターゲットの複合キーで
  各変更レコードをキーイングするよう指示する(`message.key.columns`)ため、シンクの `ON CONFLICT`/`DELETE` は
  シンクを変更せずに一致します。現在は実際の制約を案内します: column exclude list でキー列をキャプチャから
  外さない限り自動的に動作します(CDC 開始時に既にゲートしている唯一の前提条件)。
- **Amazon Bedrock がすべてのリクエストを拒否している状況で AI Assist が動作しているかのように表示される問題を修正。**
  アプリは AI の*意図*のみをモデル化し、*能力*を保持していませんでした。`ai_assist.enabled`(オプトイン)は
  永続化・復元される一方、Bedrock 事前チェックの成否は Connect カード内のページローカルな dict にしか
  ありませんでした。すべての AI アフォーダンスとジャーニーヘッダーの図が設定値のみを読むため、復元された
  セッションは緑の「AI assist: On」チップと有効な AI ボタンを表示しながら、実際の応答は
  「access to Amazon Bedrock InvokeModel was denied」で失敗していました。AI の能力をセッション状態
  (`ai_verified`)として保持し、単一の情報源 `ai_availability()` を UI 全体が参照します。
  - ヘッダーチップが正直な 3 状態になります — 事前チェック通過後のみ緑の **「AI assist: On」**、
    有効だが未検証なら中立の **「AI assist: On (unverified)」**、拒否が観測されたら橙の
    **「AI assist: unavailable」**(ソース/ターゲットノードが復元済み・未検証エンドポイントに用いる
    "reconnect" と同じ意味)。
  - 実際の `ACCESS_DENIED` 応答を破棄せず**記録**するため、最初の失敗直後にヘッダーと各ステップの AI
    ボタンが自己修正され、各ステップのアフォーダンスは失敗しかしない操作を提示する代わりに理由付きで
    無効化されます。一時的な失敗(スロットル/ネットワーク)は意図的にラッチしません。
  - トグル・Bedrock モデル・リージョン、**および AWS プロファイル**を変更すると以前の検証結果が無効化
    されるため、`bedrock:InvokeModel` 権限のないプロファイルに切り替えても緑の「Verified」バッジは残りません。
- **復元されたセッションが AWS の認証情報アイデンティティを黙って変更しないように修正。** `aws_profile`
  (認証情報ではなくプロファイル*名*)はスナップショットに含まれないのに `ai_assist.enabled=True` は
  含まれていたため、名前付きプロファイルで AI が動いていたセッションが復元後は環境認証情報チェーンで
  Bedrock を呼び出していました — 上記 AccessDenied の最有力の原因です。現在は永続化し、最初に復元し、
  変更検知シグネチャにも含めます。
- **AI Assist をオフにすると即座に保存されます。** Connect 画面のどの操作もスナップショットフックを
  呼んでいなかったため、AI をオフにして画面遷移せずリロードすると古い AI-ON スナップショットが再適用され、
  黙って再有効化されていました。
- **画面を離れて戻るだけで「Verified」バッジが消える問題を修正。** 事前チェックの結果が Connect の
  レンダーごとに再生成されるクロージャにありましたが、セッション上に置くことで検証状態が保持されます。

## v0.1.441

### 追加 (Added)

- **Full Load:「Reader shards per large table」を Settings のノブとして公開(従来は env のみ)。** 大きな
  単一整数-PK テーブルは per-row 型変換で CPU-bound な**単一リーダー**が読み、1 コア付近で頭打ち →
  1 つの巨大テーブルが支配する移行が単一コア速度に縛られていました。Reader レンジ・シャーディング(K 個の
  リーダーが互いに素な PK スライスを並列読み)は既にありましたが `DSQL_MIGRATOR_FULL_LOAD_READER_SHARDS`
  の env でしか設定できず、ブラウザの operator には見えませんでした。今は Settings の「Full Load」グループに
  Tables in parallel / Batches per table / Rows per batch と並べて公開(既定 `1`=off、範囲 1–8)。8M 行
  ロードで **K=4 のとき ~3.8×** を実測。単一整数-PK かつシャード最小行数以上のテーブルのみ適用;ソース読み取り
  同時実行が増加(総ソースリーダー = tables-in-parallel × この値)、ソース接続上限で clamp;次回 Full Load
  実行から反映。

## v0.1.440

### 変更 (Changed)

- **文言をソース中立に整理。** MySQL に加え PostgreSQL ソースも移行するようになったため、ソースが
  MySQL 専用であるかのように読めるユーザー向け文言を中立化しました:CloudFormation パラメータの
  ラベル/説明(例:"Source MySQL port" → "Source DB port [MySQL は 3306 / PostgreSQL は 5432]"、
  "MySQL source (optional)" → "source (MySQL/PostgreSQL, optional)")、CLI `--help` の説明、
  カットオーバー UI 文言("… ソースデータベースを DSQL へ")、CDC ソースシークレットの説明、各種
  コメント/docstring。正しい MySQL 固有の記述はそのまま残します(MySQL→PostgreSQL の Query
  Converter、binlog/GTID の CDC スタブ、MySQL-JDBC のエラーシグネチャ、MySQL の grant 名、
  source-aware 条件分岐の MySQL ブランチ)。デプロイ済みリソース名(プラグインバケット、CDC
  シークレット名、アプリ/ビルドの CloudFormation スタック、ECR イメージ repo)、`mysql-dsql-migrator`
  CLI コマンド、Python 配布パッケージ名は意図的に変更していません — これらの改名は稼働中のデプロイを
  壊す協調的な移行になるため延期します。

## v0.1.439

### 変更 (Changed)

- **CDC スタック命名をソース中立(`dsql-cdc-`)に、後方互換を維持。** CDC CloudFormation スタックの
  接頭辞が `mysql-dsql-cdc-` でしたが、PostgreSQL ソースも移行する now では誤解を招きます。正規の
  接頭辞を `dsql-cdc-`(既定スタック名 `dsql-cdc-stack`)にし、レガシーの `mysql-dsql-cdc-` 接頭辞も
  引き続き完全に受け入れるため **既存デプロイはそのまま動作**します:スタック名検証が両方の接頭辞を
  受理、アカウント全体の CDC スタック discovery が両方に一致(デプロイ済みの `mysql-dsql-cdc-*`
  スタックを引き続き検出し adopt を提案 — 孤立しない)、保存済みセッション名はそのまま復元、アプリ
  スタックと EC2 ホストの `CdcDeployRole` IAM ポリシーが全リソース ARN を両系統でスコープ。新規
  スタックは中立の接頭辞で作成され、suffix のみの UI フィールドも `dsql-cdc-` を表示します。

### 修正 (Fixed)

- **開発/E2E ハーネス:`scripts/compare_rows.py` が PostgreSQL ソースに対応**(`SOURCE_TYPE=postgres`)
  — 従来は MySQL 専用(PyMySQL + `constraint_name='PRIMARY'` の PK 検出 + バッククォート引用)で、
  PG ソースのカットオーバー確認が "SOURCE MISSING" を誤報していました。今は psycopg で接続し、PK を
  移植性のある標準 SQL(`constraint_type='PRIMARY KEY'`、両エンジンで正しい)で検出し、識別子を
  エンジン別に引用します。この過程で判明した潜在バグ 2 件も修正:`.env` の値が明示的な環境変数を
  上書きしていた問題(今は os.environ 優先、他のハーネスと一致)と、ソースパスワードがその優先順位を
  迂回していた問題。`scripts/cdc_consistency_check.py` も修正を継承し、PG ソースにバッククォート引用を
  行いません。(ハーネス限定 — 出荷される dialect-aware Validation が常に権威ある PG カットオーバー
  判定であり、影響なし。)

## v0.1.438

### 修正 (Fixed)

- **リグレッション:DSQL ターゲット接続が完全に失敗(`lc_numeric` 非対応)。** v0.1.435 で
  Validation チェックサムの小数点をロケール非依存にするため、Aurora DSQL 接続の startup
  オプションに `-c lc_numeric=C` を追加しましたが、**DSQL は `lc_numeric` を startup/セッション
  パラメータとして拒否します**(`FATAL: setting configuration parameter "lc_numeric" not
  supported`)。そのため稼働中クラスタに対しツールの*すべての* DSQL 接続が失敗しました — Test
  target connection、Full Load、Validation、Cut over すべて。ユニットスイートはインメモリの DSQL
  ダブルが接続オプションを検証しないため見逃し、ライブ接続 E2E プローブで発見しました。当該
  オプションを削除しました(TimeZone / DateStyle / IntervalStyle は維持 — DSQL は受け入れ、ライブ
  検証済み)。また不要でもありました:チェックサムの数値マスクは既にリテラル `.` を使用(`to_char`
  のロケール依存 `D` ではない)しており、ソースとターゲットは小数点で一致します。PostgreSQL
  *ソース*接続は引き続き `lc_numeric=C` を固定します(実際の PostgreSQL は対応)。

## v0.1.437

### 修正 (Fixed)

- **カットオーバー:失敗の表面化とゲーティングの修正(MySQL・PostgreSQL ソース)**(レビューで発見 —
  identity/シーケンス sync と FK 適用の*メカニズム自体*は正しくエンジン間一貫、稼働中の PostgreSQL 16
  で検証済み。以下はカットオーバー画面が実態と異なり「準備完了/完了」と読めてしまうのを防ぐ修正):
  - **失敗した identity シーケンス sync が緑の「advance 不要」と表示されなくなりました。** "Sync
    identity sequences" 手順での接続/トークン/カタログ失敗が空の結果に飲み込まれ成功と表示され、
    カットオーバー後の duplicate-key 衝突につながる false-ready でした。今は赤い「do not cut over
    yet」通知として表面化します(読めないテーブルも黙ってスキップせず報告)。
  - **カットオーバー準備ゲートが record-reconciliation の警告を消費するように。** record reconcile が
    要求されたがどのテーブルでも実行されなかった(全て非整数/複合 PK)既定の row-count 実行が clean
    「cut over 準備完了」と表示されていましたが、CHECKSUM での再実行を促す soft-block になりました
    (全行を値比較する CHECKSUM モードは clean のまま)。
  - **カットオーバーの "Apply foreign keys" が CDC ドレイン確認を要求するように。** CDC 移行では、
    ソース書き込みの凍結とストリームのドレインを確認するまでボタンは無効 — ストリーム中に強制 FK を
    適用すると順序外のシンク書き込みが dead-letter になります(`SQLSTATE 23503`)。
  - **"I've cut over to DSQL" が遅延 FK 適用にゲートされるように。** 保持 FK が保留中の CDC 移行では
    最終確認が soft-block(「強制 FK なしで進む」opt-out あり)になり、FK 強制が黙って欠落したまま
    ターゲットが live とマークされないようにします。Full-Load カットオーバーもロード中に skip/失敗した
    FK を表面化/再提示します。
  - 小さな修正:古い「identity sync 失敗」通知が新しい validation 実行後も残らない;"Sync identity
    sequences" ボタンが pending 件数を表示し、advance 対象がなければ非表示(FK ボタンと対称);
    validation 実行中に失敗した自動 identity-sync が結果パネルにも表面化(アクティビティログだけでなく);
    AI アシスタントのカットオーバー facts が実際に advance されたシーケンス数を報告(従来は常に「0
    tables」)。

## v0.1.436

### 修正 (Fixed)

- **CDC パイプラインの修正(MySQL・PostgreSQL ソース)**(Debezium ソース設定 + カスタム Java DSQL
  シンク + コントロールプレーンのレビューで発見 — パイプラインの中核(冪等 upsert・型変換・
  transient/DLQ 分類・delete/tombstone・gapless ハンドオフ)は既に堅牢でエンジン間一貫):
  - **PostgreSQL の CDC start が非 in-VPC ホストでトピック/オフセット設定を暗黙にスキップ**して
    いた問題。PG cdc-stack は常に `SeedMode=External` で作成されるのに Start はホストの seed-mode
    設定を渡していたため、External でないホストでは in-process のトピック/オフセット準備がスキップ
    され PG CDC がストリーミングされませんでした。Start が SeedMode を**ソースエンジン**
    (PostgreSQL ⇒ External)から導出(インフラと一致)し、ホストが MSK に到達できない場合は明示的に
    警告します。
  - **PostgreSQL の再キー付けテーブル(`COMPOSITE_KEY` 変換)が DELETE を暗黙に失う**問題。再キーが
    非 PK 列を先頭に付加すると、PG `REPLICA IDENTITY DEFAULT` は DELETE の before-image にソース PK
    のみを載せるため、シンクが再キーの delete を構築できず失われていました。該当テーブルのみ
    publication 作成時に `REPLICA IDENTITY FULL` を設定(その文のみを厳密に allowlist)し、事前に
    通知します。MySQL は binlog の before-image が全行なので影響なし。
  - **PostgreSQL の未変更 TOAST 非文字列値(例:`numeric`)の UPDATE がターゲットを placeholder で
    上書き**していた問題。PG ソースコネクタで Debezium `ReselectColumnsPostProcessor` を有効化し、
    unavailable な値を PK で再取得してから after-image を発行します(本物の `SET col = NULL` は保持;
    シンクは変更なし)。
  - **DSQL シンクが行数だけでなくバイトで書き込みトランザクションを制限**するように。幅広/JSON 主体の
    3000 行チャンクが DSQL の 10 MiB/トランザクション上限を超えて遅い 1 行/トランザクションの
    フォールバックに崩れる可能性がありましたが、~8 MiB 超過時にもチャンクを分割(Full Load と同様)。
    (適用には **cdc-stack の Delete + Deploy** が必要 — MSK Connect のカスタムプラグインは不変。
    同梱シンクプラグインを再ビルドし `PLUGIN_VERSION` を v38 に更新。)
  - **MySQL の "Start CDC" ボタン(automatic モード)が seedable な binlog file:position を要求**
    するように(任意の座標ではなく)。GTID のみの watermark は Manual/`REPLICATION CLIENT` 付与へ
    誘導し、seed できない start を防ぎます。

## v0.1.435

### 修正 (Fixed)

- **Validation(Step 4)の修正(MySQL・PostgreSQL ソース)**(チェックサム/count/reconcile/orphan
  SQL を稼働中の PostgreSQL 16 で再現したレビューで発見 — チェックサムの値レンダリング整合と orphan
  MATCH-SIMPLE の意味論は既に堅牢でエンジン間一貫):
  - **レコード reconcile が要求されたがどのテーブルにも適用されなかった row-count 実行が、"レコード
    検証済みのクリーンパス"として誤報されなくなりました。** reconcile は単一整数 PK でのみ実行され、
    all-UUID / all-複合 PK スキーマ(PG で一般的)は全テーブルでスキップされるのに、レポートは
    "reconciliation turned off" と表示し cut-over 判定が緑のままで、既定の row-count モードでは
    件数一致・行内容相違の乖離が **サイレントな false match** としてカットオーバーを許可し得ました。
    今は "off" / "実行済み" / "要求されたが全件不適格" を区別し、row-count モードの最後のケースは判定を
    警告に格下げ("件数は一致するがレコード未検証 — CHECKSUM モードで再実行")。CHECKSUM モードは全行を
    値比較するため、正直な注記付きで緑を維持。
  - **orphan/FK プリゲートが単一整数 PK の子に対して keyset ページング**(COUNT/checksum と同様)に
    なり、大規模な子で ~300s の単一トランザクション上限リスクを解消。無制限の単一スキャンは複合/欠落
    PK のフォールバックとしてのみ残ります。ページ集計は PK ウィンドウ全体を走査しつつ orphan 述語を
    FILTER で適用するため、境界が非 orphan 行の上でも前進します(稼働中の PG16 で検証)。
  - **ダウンロード用テキストレポートが row-count モード(既定)で "Data identical" を過大主張しなく
    なりました** — "Row counts match" と表示し、"Data identical" は CHECKSUM モード専用(UI と一致)。
    reconcile できなかったテーブルも脚注で開示。
  - **チェックサムの numeric レンダリングが locale 非依存に** — `to_char` マスクが locale 依存の
    小数点(`D`)を使っており、DSQL 接続の `lc_numeric` がソースと異なると潜在的 false-mismatch でした
    が、リテラル `.` を使用。DSQL ターゲット接続も `DateStyle`/`IntervalStyle`/`lc_numeric` を
    (TimeZone だけでなく)ソースと同様に固定し、DATE/INTERVAL/NUMERIC のチェックサムテキストが
    role/エンジンの既定値に関係なく同一にレンダリングされます。

## v0.1.434

### 修正 (Fixed)

- **Full Load データパスの修正(MySQL・PostgreSQL ソース)**(keyset リーダー + バッチローダーを
  実際に実行したレビューで発見 — 中核の keyset・バッチ適用層は既に堅牢でエンジン間一貫。以下は残りの
  問題):
  - **PostgreSQL `interval`/`jsonb` 主キー:keyset ページングが行をサイレントにスキップ/重複。**
    keyset `ORDER BY` が同名の text-cast SELECT エイリアス(テキスト順)に解決される一方、`WHERE`
    境界はネイティブ型で比較 → 順序不一致でページがずれていました。`ORDER BY` が各主キー参照を
    テーブル修飾してネイティブ列を強制(境界と一致)。稼働中の PostgreSQL 16 で実証:旧コードは
    interval-PK 4 行中 2 行のみ返却、修正後は 4 行すべてを正確に 1 回ずつ返却。
  - **PostgreSQL のシャード「Drop & reload」(REPLACE)ロードがセカンダリインデックスを一切作成
    しない。** マルチプロセスのシャードパス(PG shared-snapshot)が空のターゲットを再作成する際に
    インデックス DDL を破棄し、シャードロードはロード後のインデックスパスを実行しないため、リーダー
    シャードで再ロードした大規模 PG テーブルがサイレントにインデックスなしになっていました。テーブルの
    全シャード成功後に bounded `create_indexes` パスで一度だけ作成(非シャードパスと同一の
    `CREATE INDEX ASYNC`/リトライ)。
  - **バッチバイト上限がマルチバイトテキストを過小計上**(CJK/絵文字):バッチサイズをコードポイント
    数で推定(UTF-8 バイトではない)していたため、テキスト主体のバッチが DSQL の 10 MiB/トランザク
    ション上限を超える可能性がありました。UTF-8 バイトで計上し、上限未満で flush するように。
  - **インプロセスの source-drop リトライが最初から再書き込み。** ソース読み取りが raise した際
    (ロード中の Aurora フェイルオーバー等)に resume ウォーターマークが保存されず、リトライがコミット
    済みバッチを再書き込みしていました。raise 経路でも完了プレフィックスのウォーターマークを保存
    — ソース再読み取りは依然 fail-safe、冗長な再書き込み(OCC/往復)のみ削減。

## v0.1.433

### 修正 (Fixed)

- **Schema Conversion: MySQL・PostgreSQL ソースの生成 DDL / DEFAULT 値の不具合**(コンバータを
  実際に実行し、生成 DDL を sqlglot・Aurora DSQL `dsql_lint`・稼働中の PostgreSQL 16 で検証した
  レビューで発見)。型の*スペル*は既に正しく、以下の DEFAULT / identity / interval の問題 — 多くは
  **適用時に拒否**または**サイレントな損失**で、Schema Conversion の警告なし — を修正:
  - **PostgreSQL `interval(N)`** が解析不能な `INTERVAL 6` として出力(DSQL が適用時に拒否)されて
    いた問題 — fields 修飾だけでなくすべての interval で精度修飾子を除去するよう変更 → `INTERVAL`。
  - **MySQL `BIT` 列の `b'…'`/`x'…'`/`0x…` DEFAULT** が整数列にビット文字列リテラルとして出力され
    DSQL が拒否 — リテラルを整数値に解析(`b'101'`→`5`、`0xff`→`255`)。
  - **PostgreSQL `serial`/`IDENTITY` 主キー**の自動生成がサイレントに失われていた問題(PG パスが
    identity 列を設定せず PK 戦略が未適用)— `enrich` が `nextval(…)`/`attidentity` の PK 列を
    フラグするようになり、IDENTITY/UUID/KEEP 戦略(およびホットパーティション推奨)が MySQL 同様に
    適用されます。
  - **MySQL のゼロ/整数の時刻デフォルト**(`'0000-00-00'`、`'0000-00-00 00:00:00'`、date/timestamp
    列の `DEFAULT 0`)が DSQL 拒否 DDL を出力 — MANUAL 警告とともにドロップ。
  - **MySQL `BINARY`/`VARBINARY` の hex デフォルト**(`0x…`)が `bytea` デフォルトとして拒否 —
    バイト同一の `'\x…'` リテラルとして出力(bytea 上のビット文字列は警告付きでドロップ)。
  - **PostgreSQL ソースが列 DEFAULT をすべてドロップ**(MySQL は保持)していた不整合+サイレント損失 —
    `build_pg_source_ddl` がソースのデフォルトを保持(`read="postgres"` 再解析が DSQL 有効 SQL に
    正規化、例:`now()`→`CURRENT_TIMESTAMP`)、生成列と identity `nextval` は除外。
  - **セカンダリインデックス 24 個超**で全て出力され、24 個目以降の `CREATE INDEX ASYNC` が適用時に
    失敗(54000)していた問題 — 超過分を**省略**し警告に名前を列挙(>8 キー列の省略ポリシーと一貫)。
  - **生成された `COMPOSITE_KEY` ユニークインデックス名の 63 バイト超**(DSQL がサイレントに切り詰め)を
    識別子長警告に含めるようにしました。
  - **MySQL `UTC_DATE()` デフォルト**がセッションタイムゾーン依存の式にマップ(非 UTC セッションで
    off-by-one)されていた問題 — instant ベース(`(now() AT TIME ZONE 'UTC')::date`)に変更。

## v0.1.432

### 修正 (Fixed)

- **外部キーの参照アクションのエッジケース**(FK 再作成パスのクロスエンジンレビューで発見 — 中核の
  `ADD CONSTRAINT ... NOT VALID` パスは MySQL・PostgreSQL ソース間で一貫しています。以下は残りの
  エッジ):
  - **PostgreSQL 15+ の列リスト参照アクション**(`ON DELETE SET NULL (col)` / `SET DEFAULT (col)`)が
    暗黙のうちに `NO ACTION` へ格下げされていた問題 — 括弧内の列サブセットが許可アクション判定を
    通らず脱落していました。Aurora DSQL / PostgreSQL-16 が表現できないそのサブセットを除去し、基本
    アクション(`SET NULL` / `SET DEFAULT`)を出力するようになりました。
  - **`RESTRICT` がソースエンジンに関係なく同一にレンダリングされるようになりました。** MySQL ソースは
    `RESTRICT` を復元できず(`SHOW CREATE TABLE` が省略 → 既に `NO ACTION` に見える)、PostgreSQL
    ソースは保持していたため、論理的に同一の FK がソースによって異なっていました。両エンジンとも
    `RESTRICT` を `NO ACTION` に正規化します(`NOT VALID` の DSQL ターゲットでは機能的に等価:即時
    チェック vs 遅延チェック)。
  - **カットオーバーの「保留中の外部キー」件数が過大計上しなくなりました。** すべてのソース FK を
    数えていました(UNSUPPORTED に変換され適用されないテーブルの FK を含む)が、apply パスが反復する
    のと同じレンダリング済み `ADD CONSTRAINT` DDL を数えるようになり、実際に作成される数と一致します。

## v0.1.431

### 修正 (Fixed)

- **MySQL ソースのイントロスペクションのエッジケース**(PG に適用したのと同じレビューを MySQL
  パスにも実施 — MySQL パスは既に堅牢で、残った軽微な問題のみ修正):
  - **通常列 + 式キーパートが混在した複合インデックス**(MySQL 8.0.13+、例:
    `UNIQUE KEY (tenant_id, (lower(email)))`)**が、暗黙のうちに通常列だけのより狭い
    インデックスとして出力**されていた問題 — UNIQUE では一意性の意味が変わる(async ビルド失敗の
    可能性)。SQLAlchemy が反映時に式キーパートを落とすため、`enrich_index_types` が反映された列数と
    `information_schema.STATISTICS` の実際のキーパート数を比較し、そのようなインデックスを式
    インデックスとしてフラグ付け(警告し、誤った狭い制約として出力しない)。
  - **テーブル/DB スコープの SELECT 権限で非ブロッキング通知。** 権限チェックは 'SELECT' トークンが
    あれば通過していたが、`SHOW FULL TABLES` / `SHOW SCHEMAS` は権限フィルタされるため、スコープ外の
    テーブル/DB がインベントリから暗黙的に欠落していました。新しい非ブロッキング
    `SELECT_GRANT_SCOPE` チェックが、SELECT がスコープ限定(`*.*` でない)のときに警告し、移行対象の
    すべてを閲覧できるか確認するよう促します。
  - **MySQL 8.0 のロール経由でのみ付与された SELECT が Full Load をハードブロックしなくなりました** —
    plain `SHOW GRANTS` はロールの権限を展開できないため、誤った「SELECT なし」失敗ではなく
    非ブロッキング警告へダウングレード。
  - **`SHOW CREATE` できないビューが 1 つあると全体のイントロスペクションが中断していた問題** —
    失敗したビューはスキップ(ベストエフォート)し、残りのインベントリは正常に組み立てられます。
  - **63 バイトの識別子長警告が、テーブル名・スキーマ名も検査するようになりました**(列/インデックス名
    だけでなく) — Aurora DSQL / PostgreSQL は 63 バイトを超える識別子を切り詰めるため(暗黙の衝突の
    可能性)。

## v0.1.430

### 修正 (Fixed)

- **PostgreSQL のイントロスペクションがスキーマオブジェクトを暗黙のうちに欠落/誤読しなくなりました。**
  PostgreSQL 17/18 の検証を機に行ったレビューで、PG ソースのイントロスペクションの欠陥群(いずれも
  以前は **サイレント** — エラーも警告もなく誤った/不完全な `SourceInventory`)を発見し修正しました:
  - **`pgapp`/`pgdata` のような user スキーマが暗黙的にスキップされていた問題。** `_user_schemas` が
    SQLAlchemy の `get_schema_names()`(フィルタ `nspname NOT LIKE 'pg_%'`、`_` が **エスケープされず**
    任意の1文字にマッチ)に依存し、`pg`+1文字で始まるスキーマがすべて欠落してそのテーブルが
    イントロスペクション/移行から漏れていました。新しい `SourceDialect.list_schemas` フックで PG
    ダイアレクトが `pg_namespace` を **エスケープした** アンダースコアで直接列挙し、真のシステム/temp
    スキーマのみ除外します。
  - **`enrich` が対象スキーマを無視 → スキーマ間の列汚染。** `pg_attribute` 読み取りが反映中のスキーマに
    スコープされておらず、同名テーブルを持つ複数スキーマのソースで **別スキーマの** 列型/生成列フラグを
    取り込むことがありました(last-wins)。反映スキーマにスコープするよう修正。
  - **トリガー/関数/プロシージャが一切収集されない**(PG `enrich` が常に空を返す)→ ソースに存在しても
    Evaluation が「トリガー 0 / ルーチン 0」と報告。`pg_trigger` / `pg_proc` から読み取り、
    TriggerRule/ProcedureRule が表示するようになりました。
  - **宣言的パーティションテーブルの二重移行** — `get_table_names` が親 **と** 全パーティション子を独立
    テーブルとして返す。親を partitioned とフラグ付け(PartitionedTableRule 発火)し、子は除去(親の
    スキャンが既にその行を返す)して、パーティションデータが二重表現されないようにしました。
  - **マテリアライズドビュー・外部テーブルが暗黙的に欠落**(relkind `m`/`f`、`get_table_names`・
    `get_view_names` のいずれにも無し)。`ViewDef.unsupported_kind` + 新 `UnsupportedRelationRule` で
    **UNSUPPORTED** として表面化(DSQL にはどちらも無い)し、インベントリから消えないようにしました。
    `convert_view` もマテリアライズドビューを通常ビューへ格下げしません。
  - **部分(partial)・非btreeインデックスの暗黙的な劣化** — partial UNIQUE が **FULL** unique になり
    (正当なデータを拒否/async ビルド失敗の可能性)、GIN/GiST/BRIN/hash が btree として出力。`IndexDef`
    が述語(`where`)とアクセスメソッド(`method`)を保持し、Schema Conversion が暗黙変更ではなく
    MANUAL/LOSS 警告を出します。
  - **スキーマ間 FK が子スキーマへ誤って修飾** — 親が search_path 上で可視だと SQLAlchemy が
    `referred_schema=None` を返す。`pg_constraint.confrelid` から参照スキーマを解決(search_path 非依存)
    するようにしました。
  - **`probe_grants` が role メンバーシップ経由の SELECT を見落とし** → 誤った「SELECT なし」で
    Full Load をブロック。`pg_has_role` で実効権限を確認するようにしました。

## v0.1.429

### 修正 (Fixed)

- **PostgreSQL 18 の VIRTUAL 生成列を検出・表示するようになりました(以前は無通知)。**
  `PostgresSourceDialect.enrich` は `pg_attribute.attgenerated == 's'`(STORED)のときだけ列を
  生成列として表示していました。PostgreSQL 18 は VIRTUAL 生成列を追加し、キーワードなしの
  `GENERATED ALWAYS AS (expr)` の **既定** の種類を VIRTUAL にしました — そのため PG18 ソースで
  最も一般的な生成列の形(`attgenerated = 'v'`)が通常の列として分類され、Schema Conversion は
  MANUAL/LOSS 警告を **まったく** 出さず、列は通常列として作成・Full Load で実体化され、その後は
  何も維持しない(かつ CDC が複製しない)という通知がありませんでした。enrich が `'s'` と `'v'` の
  両方を生成列として扱うようになり、既存の `_pg_generated_column_warning` が VIRTUAL 列でも STORED
  と同様に発火します。警告文言も両方の種類を含むよう一般化し、CDC が生成列を維持しないこと
  (VIRTUAL 列は論理レプリケーション自体ができないこと)を明記します。PostgreSQL 18 ソースのみに
  影響(13–17 には STORED 生成列のみ)。

### ドキュメント (Documentation)

- **マニュアル: PostgreSQL 17/18 ソースのサポート。** `00-before-you-begin` が PG **13–18** の
  サポートを明記し、`06-limitations §6.2` が互換性監査で判明した PG17/18 固有のエッジ 3 点を
  文書化します:PostgreSQL-16 互換の DSQL ターゲットで `interval` の `infinity`/`-infinity`
  (PG17 で新規)は Full Load が隔離し Validation が検出;PG18 の VIRTUAL 生成列;同梱の Debezium
  PostgreSQL コネクタのテスト対象が PG16 までであること(17/18 の CDC はベストエフォート — エンド
  ツーエンドで検証し、PG18 では `idle_replication_slot_timeout=0` を確認)。

## v0.1.428

### 追加 (Added)

- **Full Load が Start/Reload の前に、選択したターゲットテーブルが存在しない場合に警告するように
  なりました。** 従来の事前プローブはターゲットテーブルに**行があるか**(Drop-vs-Append 選択用)
  だけを確認し、**存在しない**テーブルを空テーブルと同一視していました — そのため DSQL で削除された
  (または Schema Conversion 未適用で作成されていない)テーブルが表面化せず、append ロードがテーブル
  ごとに失敗し、その後 CDC を開始するとそのテーブルは CDC が埋められない standing gap になりました。
  確認ダイアログは専用の存在プローブ(`tables_present`)を実行し、**今回の実行で(再)作成されない**
  存在しないテーブル(append モードかつ再作成候補でない)について名前とともに警告し、対処法を案内
  します:Schema Conversion を適用するか、「Drop & reload」を選んで適用済み変換から(再)作成。
  非ブロッキング(Drop & reload/再作成候補の実行はそのまま作成)で、ターゲットを読めなかった場合は
  警告を省略します。

## v0.1.427

### 修正 (Fixed)

- **MySQL の Full Load + CDC 移行で、外部キー(FK)が Full Load 終了時に作成されなくなり、意図どおり
  cut over まで遅延されるようになりました。** ロード後の FK 適用パスは `cdc_coexisting`(MySQL の
  コネクタ先行 / SKIP_EXISTING)と `cdc_stack_name`(PostgreSQL のスロットハンドオフ)の2つの信号
  だけでゲートされていました。MySQL の **Full Load 先行 → binlog ウォーターマーク ハンドオフ**
  (「Automatic」CDC 開始位置、CDC はロードの *後* に開始)では、ロード終了時にどちらの信号も立って
  いないため FK が即座に作成・enforce され、CDC ストリーミング開始後に親行がまだ届いていない子行が
  すべて dead-letter(DLQ)に送られていました(`SQLSTATE 23503`、例: `order_items`/`inventory`
  → `products`)。ソース非依存の新しい `is_cdc_migration` 入力(`migration_type ==
  FULL_LOAD_AND_CDC` から導出)が **すべての** CDC 移行で FK 遅延を強制するようになり、外部キーは
  ストリームが排出された後の cut over でのみ作成されます。

## v0.1.427

### 修正 (Fixed)

- **セッション復元後、ライブ接続がないのに Full Load の Reload/Retry がクリックできた問題を修正。**
  これらの操作はソースを再読み込みしてターゲットに書き込むため、ライブで検証済みの接続(特に復元
  されないインメモリのソースパスワード、Property 7)が必要です。ゲートは `has_source()`/
  `has_target()`(設定の有無)に依存していましたが、v0.1.414 以降は復元がソース設定を再構築する
  (よって `has_source()` は True)一方で **未検証・パスワードなし** のまま残すため、ゲートが機能
  しなくなり、テーブル別の **Reload** ボタンにはそもそもゲートがありませんでした。クリックしても
  接続時に失敗するだけでした。現在はリカバリボタンとテーブル別 Reload の両方を **検証状態**
  (`connection_ready()` — 今セッションでライブにテスト済み)でゲートし、Connect ステップでソース・
  ターゲットを再検証するまで「先に再接続」のヒントを表示します。

## v0.1.426

### 修正 (Fixed)

- **「CDC infrastructure teardown in progress」バナーが、スタックが実際に削除されたら消える
  ようになりました。** このバナーは削除ジョブのステータスのみに依存し、「スタックは消えたか」の
  自己修復チェックは *失敗* 経路でのみ実行されていました — そのため、スタックが既に削除された後に
  削除ジョブがハングすると(スタック後のクリーンアップスレッドが詰まる、または長時間開いたタブの
  self-poll チェーンが切れる)、存在しないスタックの上に「Deleting…(~15–45 分)」バナーが残り続け
  ました。実行中のバナーもスロットル(~30 秒)された best-effort のライブチェックを行い、スタックが
  確定的に存在しない場合はテアダウンを完了扱いにして、閉じられる「CDC infrastructure deleted」
  通知に置き換え、マーカーをクリアします。

## v0.1.425

### 変更 (Changed)

- **「Start CDC」の所要時間見積もりを実態に合わせて短縮しました(~5 分、従来 ~20–26 分)。**
  開始段階で支配的な 2 ステージ(`stack_connectors`、`connectors_running`)がそれぞれ 13 分と
  見積もられていましたが、これは旧 source→sink 2 パスの名残です。現在は source と sink が並列
  デプロイされ実測 ~5 分で完了するため、各ステージを ~3 分に下げ、「provisioning」通知も
  「10–20 分」ではなく ~5 分と表示するようにしました。

## v0.1.424

### 修正 (Fixed)

- **「Start over」がデプロイ済みスタックで CDC を壊さないようにしました。** CDC デプロイロール
  ARN(デプロイの `DSQL_MIGRATOR_CDC_DEPLOY_ROLE_ARN` 環境変数 — ECS タスクが
  CloudFormation/MSK のために assume する `CdcDeployRole`)は画面ビルド時に一度だけ設定されますが、
  Start over のインプレースリセットが状態の `__init__` を再実行して消去し、ビルダーは再実行されない
  ため、Start over 後はすべての CDC 操作(読み取り専用の状態プローブ含む)が
  `cloudformation:DescribeStacks` 権限を持たない素のタスクロールにフォールバックし、`AccessDenied`
  (「CDC state not determined yet」として表示)で失敗していました。リセットが既にセッション
  バインディングや進行中のテアダウンマーカーを保持するのと同様に、デプロイロール ARN も Start over
  をまたいで保持するようにしました — これはセッション状態ではなくデプロイ構成だからです。

## v0.1.423

### 変更 (Changed)

- **CDC インフラのデプロイ所要時間の見積もりを UI 文言でも引き下げました**(デプロイダイアログ、
  インフラ入力パネル、「バックグラウンドでデプロイ中」通知、再デプロイ注記、開始トースト)。~10〜15 /
  ~15〜20 分から ~5 分へ、v0.1.422 および実測の ~2〜5 分に合わせました。MSK Connect の**コネクタ起動**
  (~10〜20 分)と MSK の**削除**(~15〜25 分の ENI 回収、最大 ~20 分)の見積もりは実際に正確なため変更しません。

## v0.1.422

### 変更 (Changed)

- **CDC インフラのデプロイ所要時間の見積もりを引き下げました**(CDC パイプラインの進捗表示)。
  `stack_create`(MSK Serverless)ステージのヒントは 9 分でしたが、最近のライブデプロイはインフラ作成
  全体を ~2〜5 分(CREATE_COMPLETE は ~2 分で観測)で完了するため、ステージヒントが待ち時間を過大表示
  していました。~5 分に引き下げ。あくまで目安であり、遅い AWS 実行はヒントを超過するだけで誤解は招きません。

## v0.1.421

### 修正 (Fixed)

- **CDC ステップ: CDC 状態プローブの失敗時に「CDC state not determined yet」で無言のまま
  行き詰まらないようにしました。** ライブ CDC 状態を読む読み取り専用の `describe_stacks`
  プローブは、想定外の AWS エラー(期限切れ・権限不足の資格情報、`cloudformation:DescribeStacks`
  の欠如、リージョン誤り、スロットリング)で例外を送出しますが、呼び出し側がそれを黙って握り
  つぶしていました — その結果カードは「未確定」のまま、誤解を招く「セッションが復元された」
  メッセージと Deploy/Start アクションなしの状態になり、ターゲットを再検証しても同じ失敗
  プローブが再実行されるだけでした。今回プローブは失敗を記録・ログ出力し、通知が実際の原因
  (プローブの**失敗** vs まだ**未実行**)を区別して AWS エラーを表示し、**「Re-check CDC state」**
  ボタンでその場でプローブを再実行できるため、画面を離れずに復旧できます。

## v0.1.420

### 修正 (Fixed)

- **Schema Conversion:「Apply all … to target」ボタンが DDL 生成前は無効になりました。**
  カード内の一括適用ボタンは適用の実行中のみ無効化され、「Generate DDL for selected」を実行済み
  かどうかでは制御されていなかったため、DDL 生成前（および生成スコープをクリアする Start over の
  後）でもクリックできました。レビュー済みの DDL ができるまで「先に DDL を生成してください」の
  ヒント付きで無効のままとなり、ハンドラーにもガードを追加して未レビューのスコープを適用できない
  ようにしました。（サイドバーの Run は従来の ticked スコープ動作を維持します。）

## v0.1.419

### 修正 (Fixed)

- **AI DBA が「Let me pull the details…」で止まり回答しない問題を修正。** ツールを使うターン
  （例: ヘッダーの **「What's next?」** ブリーフィング）で、モデルが実際のツール呼び出しなしに
  「調べます」という前置きだけでターンを終えると、ツールループがその前置きを回答全体として
  返していました。ツール指示で前置きだけのターン終了を禁止し、ツールループがこの punt を検出して
  一度だけ nudge し、実際にツールを呼んで回答させるようにしました — これによりブリーフィングは
  宙ぶらりんの「Let me check…」ではなくツールに基づく実際の回答を返します。ツール不要の通常回答は
  影響なし（追加ラウンドなし）。

## v0.1.418

### 修正 (Fixed)

- **PostgreSQL ソース整合性の総点検 — ソースが PostgreSQL のときにまだ MySQL のように
  動作/表示していた 14 か所を修正しました。** リポジトリ全体の監査の結果、データ経路は
  既にエンジン別に分岐していましたが、UI テキスト・ガイダンス・一部の挙動が MySQL 専用のまま
  でした。主な内容:
  - **機能バグ 2 件:** (1) PostgreSQL の列 **DEFAULT** が変換 DDL から警告なく落ちていた →
    落ちる既定値ごとに MANUAL 変換警告（serial/identity の `nextval` は MySQL の
    `AUTO_INCREMENT` と同様にスキップ); (2) **PostgreSQL 単独 CDC**（Manual 再スナップショット）が
    開始できなかった（カードは "Ready" でも Start CDC ボタンが無効）→ ボタンがカードの PG ゲートを反映。
  - **Schema Conversion のソースパネル**が PostgreSQL ソースを PG 構文（二重引用符の識別子、正確な
    PG 型、`CREATE INDEX`、`AUTO_INCREMENT` なし）で描画し、PG **ビュー**を MySQL で崩さず PostgreSQL
    方言でパース/整形; CDC の**スキーマドリフト "Fix target schema…（ADD COLUMN）"** リカバリが
    PG 列を読み PG 型をマッピング（従来はエラー）。
  - **Full Load のウォーターマークパネル**が PG ソースで binlog/GTID を "unavailable" と表示する
    代わりに、取得した **WAL LSN**/レプリケーションスロット/パブリケーションを表示; 統合前提チェック
    パネルが PG の CDC 専用チェック（wal_level、replica identity など）を "Full Load: Blocked" と
    誤表示しない。
  - **Evaluation:** 複数**スキーマ**の PostgreSQL ソースを MySQL 統合ガイダンス付きで
    「N 個のデータベースにまたがる」と表示しない（DSQL はスキーマをサポートし、ツールが自動移行）;
    エクスポートした HTML レポートのタイトルが実際のソースエンジン基準; 共有のインデックス/キー上限
    ルールが MySQL の 64/16 上限や `sys.schema_unused_indexes` を挙げない。
  - **テキスト/ガイダンス:** 特大 LOB 除外が PostgreSQL の `text`/`bytea` も検出（MySQL の LOB 型
    だけでなく）; 検証のドリフト判定、CDC/パラメータ/シンクのプレビュー、復元された PG セッションの
    Connect ポート既定値、各種ツールチップ/文言がエンジン認識型またはエンジン中立型に。
    （AI DBA のプロンプトは v0.1.415 で既にソース認識型。）

## v0.1.417

### 変更 (Changed)

- **設定: 「Diagnostics」タブと「Activity log」タブを 1 つの「Activity log」タブに統合し、
  「Mirror to stdout」を「Mirror to CloudWatch Logs」に改名しました。** ログレベル、
  CloudWatch ミラー、ダウンロードはすべて 1 つのアクティビティ/監査ログに関するもの
  （どれだけ記録し、どこへストリーミングし、どう取得するか）なので、2 つのタブに分けず
  1 つのタブにまとめました。ミラーのトグルは不透明な「stdout」の仕組みではなく宛先
  （「CloudWatch Logs」）で命名し、説明に詳細（コンテナの stdout へストリーミング → ECS の
  awslogs ドライバーが CloudWatch へ転送 → タスク置換後も残る永続コピー）を残しました。
  マニュアル §7.2 も併せて更新。

## v0.1.416

### 追加 (Added)

- **「Start over」が活動ログに `session reset` エントリを記録するようになりました。**
  リセットはセッションのワークベンチ・保存されたスナップショット・AI パネルの会話を
  消去し、CDC のテアダウンを引き起こすこともあります(それ自体は別途ログされます)が、
  リセット操作そのものはこれまで痕跡を残しませんでした。プロセス全体の永続的な活動/
  監査ログは、リセットが起きた事実を残すためにリセットでは意図的にクリアされません。
  発生時刻とともに `[system] session reset (success)` の行が表示されるようになりました。

## v0.1.415

### 修正 (Fixed)

- **AI DBA が移行のソースエンジン(MySQL か PostgreSQL か)を認識し、正しい方言で
  回答するようになりました。** これまではすべての AI DBA プロンプトが「MySQL」を
  ハードコードしていたため、PostgreSQL ソースの移行では誤った文脈で動作していました —
  ソースが PostgreSQL でも MySQL の binlog、`AUTO_INCREMENT`、MySQL 構文について
  話していました。すべてのプロンプト(オブジェクト/スキーマ/クエリチャット、検証・
  フルロード・CDC・カットオーバー・接続エラーの各アシスタント、バッチ評価)が、
  セッションのソースタイプから取得した実際のソースエンジンでパラメータ化されました。
  CDC/検証/カットオーバーの復旧ガイダンスもソース固有の詳細を選択します(PostgreSQL
  論理レプリケーション vs MySQL binlog、`SERIAL`/`IDENTITY` シーケンス vs
  `AUTO_INCREMENT`、ロールバック方向)。ターゲットは常に Amazon Aurora DSQL(PostgreSQL
  互換)として説明されるため、変換・再実装 SQL は引き続き DSQL の PostgreSQL 方言で
  記述されます。

## v0.1.414

### 変更 (Changed)

- **`0.1.414` を 3 つのレジストリすべてに公開し、`ContainerImageUri` デフォルトを
  `0.1.413 → 0.1.414` に更新**しました。デプロイ済みの両アプリスタック(us-east-1
  `mysql-dsql-migrator`、Seoul `mysql-dsql-migrator-seoul`)を `0.1.414` に更新。
- **ソース接続エンドポイントが、再接続 / インスタンス再起動後も保持されるようになりました。**
  復元時、Connect フォームがソースの **host / port / database / username** を事前入力します
  (従来はソースのエンジン種別のみ復元され、これらは空でした) — ターゲット接続が既に復元される
  のと同じ方式です。**パスワードのみ**再入力で、パスワードは決して永続化されず(Property 7)、
  ソースは再テストまで**未検証**のままなので、ナビゲーションゲートは引き続きライブ再確認を要求
  します。`SourceConnectionConfig` は設計上シリアライズ安全(パスワードはメモリ内 `SecretValue`
  にのみ存在)なので、この非機密の座標を保存するのはターゲットと同じ考え方です。古いスナップ
  ショット(ソース座標なし)は従来のエンジンヒントのみの復元にフォールバックします。

## v0.1.413

### 変更 (Changed)

- **`0.1.413` を 3 つのレジストリすべてに公開し、`ContainerImageUri` デフォルトを
  `0.1.412 → 0.1.413` に更新**しました。デプロイ済みの両アプリスタック(us-east-1
  `mysql-dsql-migrator`、Seoul `mysql-dsql-migrator-seoul`)を `0.1.413` に更新。
- **Evaluation の AI DBA が、未サポートのストアドプロシージャ/関数/トリガー/イベントの実際の
  ソース本文をオンデマンドで読めるようになりました。** 名前だけの一般ガイダンスではなく、具体的な
  アプリ側の再実装を提案します。メモリ内の読み取り専用ソース接続で定義を取得します — MySQL
  `SHOW CREATE …`、PostgreSQL `pg_get_functiondef`/`pg_get_triggerdef` — サイズ上限、インジェクション
  安全(MySQL 識別子の許可リスト、PostgreSQL バインドパラメータ)、ソース未接続時は名前/種別に
  フォールバック。
- **AI DBA ツールを PostgreSQL ソース対応に:** `get_full_load_status` が MySQL の binlog/GTID
  フィールドに加えて PostgreSQL の WAL-LSN ウォーターマークも返し、エンジン固有のツール説明を
  中立化して、PostgreSQL 移行でモデルが MySQL ソースと決めつけないようにしました。

### 修正 (Fixed)

- **"What's next?" が、間に別の質問を挟んだ後に再実行されるようになりました。** コンポーザーの
  フォローアップはパネルを "readiness" スコープに保つため、scope-id の重複排除が再質問を抑制して
  いました。直前がブリーフィングという真の連続クリックのみスキップし、それ以外のクリックでは毎回
  再実行します。

## v0.1.412

### 変更 (Changed)

- **Connect で Bedrock のモデル/リージョン設定と "Verify AI access" ボタンが、"Enable AI
  Assist" をオンにするまで無効化されるようになりました。** AI Assist がオフのときアプリは
  Bedrock を呼び出さないため、モデル設定やアクセスの事前チェックは無意味でした。今後はスイッチが
  唯一のゲートとなり、Bedrock セクションはトグルに従属して表示されます(スイッチを入れると
  コントロールが即座に再有効化されます)。
- **Connect の AI Assist 説明文を現在のアシスタントに合わせて更新**しました:移行全体にわたる
  Bedrock ベースの AI DBA — MANUAL/UNSUPPORTED オブジェクトへのオブジェクト別ガイダンスと変換
  提案、クエリ Lint・検証の支援、カットオーバーの repoint レシピと GO/HOLD 判定、そして全ステップ
  で使える AI チャット(従来は「オブジェクト別ガイダンス、変換提案、AI チャット」のみの説明)。
- **AI Assist セクションのバッジが、クリーンな "Verify AI access" 成功で green "Verified" に**
  変わり、編集(モデル/リージョン/トグル)で "Optional" に戻ります — Connect の接続 Verified
  バッジと同様。
- **Connect の "Model ID" が、サポートされる Anthropic モデルのドロップダウン**
  (`SUPPORTED_BEDROCK_MODELS`、`BedrockModelId` でシード)になり、自由入力の「タイプミス/誤った
  id → `MODEL_NOT_ENABLED`」の罠を排除しました。キュレーション外のデプロイ値は追加オプションとして
  保持され、リストが CFN `BedrockModelId` の AllowedValues と一致することを検証するテストがあります。
- **`0.1.412` イメージを 3 つのレジストリすべてに公開し、`ContainerImageUri` デフォルトを
  `0.1.411 → 0.1.412` に更新**しました。デプロイ済みの両アプリスタックを `0.1.412` に更新:
  us-east-1(`mysql-dsql-migrator`)と Seoul(`mysql-dsql-migrator-seoul`)。

### 修正 (Fixed)

- **Start over で AI DBA チャットがリセットされるようになりました。** 永続 AI パネルがセッションの
  会話オブジェクトを参照でキャプチャしていましたが、Start over がそれを新しいオブジェクトに置換して
  いたため、パネルは古いトランスクリプトを表示し続け(かつ追記し)ていました。今後は Start over が
  会話をその場で(in place)リセットし、パネルの描画済みトランスクリプトも消去するので、新しい旅は
  空の AI DBA チャットで始まります。

## v0.1.411

### 変更 (Changed)

- **`0.1.411` イメージを 3 つのレジストリすべてに公開し、`deploy/cloudformation.yaml` の
  `ContainerImageUri` デフォルトを `0.1.409 → 0.1.411` に更新**しました。新規に `git clone`
  してデプロイすると、FK 注記の Alert ボックス(v0.1.410)と advisory-only の Evaluation 分類
  修正(v0.1.411)を含むイメージを取得します。デプロイ済みの Seoul スタック
  (`mysql-dsql-migrator-seoul`、ap-northeast-2)も `0.1.411` イメージに更新しました。

### 修正 (Fixed)

- **Evaluation のレポート / チャート / サマリーが "Review needed" テーブルを過剰にカウントする
  問題を修正しました。** 検出結果が助言のみ(保持される外部キー、または AUTO_INCREMENT の
  スループット注記 — `RECOMMENDATION` だが `MANUAL` 分類を持つ)のテーブルが assessor で
  `MANUAL` に集計され、item 分類から派生するすべて(エクスポートした HTML/JSON/テキストレポート、
  チャート、難易度サマリー、移行スコア)で **Review needed** と表示される一方、画面上のオブジェクト
  一覧は正しく **Recommended** と表示していました — 例:レポート 7 件 vs 一覧 5 件。今後は検出
  結果がすべて助言のオブジェクトは **AUTO** に分類されます(助言を既に除外していた effort ルールと
  同様)。これによりすべての画面が一致し、助言は引き続き `RECOMMENDED` concern として表示されます
  (何も暗黙的に互換とマークしません)。

## v0.1.410

### 変更 (Changed)

- **"Preserve foreign keys" トグルの外部キー遅延の注記を、薄いキャプションテキストではなく
  Alert ボックス(`render_notice`、info トーン)で表示するようにしました** — デザインシステムに
  合わせています(状態/案内メッセージは、先頭アイコンと太字ヘッダーを持つ枠付き通知ボックスに
  すべきで、薄い色のテキストにはしません)。文言は同じ:外部キーは Schema Apply ではなく
  Full Load の後(CDC はカットオーバー時)に設計上作成されます。

## v0.1.409

### 変更 (Changed)

- **`0.1.409` イメージを 3 つのレジストリすべてに公開し、`deploy/cloudformation.yaml` の
  `ContainerImageUri` デフォルトを `0.1.406 → 0.1.409` に更新**しました。新規に `git clone`
  してデプロイすると、Bedrock プロバイダースコープ(v0.1.407)、外部キーの可読性(v0.1.408)、
  preserve トグルの永続化(v0.1.409)を含むイメージを取得します。デプロイ済みの Seoul スタック
  (`mysql-dsql-migrator-seoul`、ap-northeast-2)も `0.1.409` イメージに更新しました。

### 修正 (Fixed)

- **"Preserve foreign keys" の選択が、再接続 / インスタンス再起動後も保持されるようになりました。**
  セッションスナップショットに永続化されておらず、復元時に暗黙的に「保持がデフォルト」に戻って
  いたため、外部キーを**削除(strip)**する選択をしたユーザーでも、クラッシュや Fargate タスク
  置換の後にロード後 / カットオーバーの FK パスで外部キーが再作成される可能性がありました。今後は
  このトグルも他の(非機密)ワークベンチ状態と一緒に保存・復元されます(古いスナップショットは
  preserve=True で復元、従来動作と同じ)。遅延外部キー自体は既にクラッシュ耐性がありました:
  FK `ADD CONSTRAINT` DDL は永続化されたソースインベントリから再導出され冪等に適用されるため、
  クラッシュ/再起動後に再開し FK パスが再実行されます。(注: ソース資格情報は決して永続化しない
  ため(Property 7)、セッションスナップショットが完全に失われた場合はスキーマを Connect 再接続 +
  Evaluation 再実行で復元する必要があり、自動的には読み直せません。)

## v0.1.408

### 変更 (Changed)

- **Schema Conversion で遅延適用される外部キーを分かりやすくしました(遅延適用の設計自体は
  変更なし)。** 従来は生成ターゲット DDL が、ロード後の `ALTER TABLE … ADD CONSTRAINT …
  FOREIGN KEY … NOT VALID` 行を編集可能な `CREATE` 文と混在表示していたため、適用後に
  ターゲットへ外部キーが 1 つも無いと「なぜ FK が消えた?」と読めていました。今後は:
  - 編集用ターゲット DDL ボックス(および差分)は `CREATE SCHEMA/TABLE/INDEX` 文のみを
    表示し、外部キーは独立した読み取り専用の **"Foreign keys — applied after Full Load,
    not at Schema Apply"** セクションに表示されます(編集時に再結合するため保存 DDL は
    完全なまま保たれ、ロード後の FK パスがそのまま受け取ります);
  - **"Preserve foreign keys"** トグルのキャプションと適用結果の info 通知が、外部キーは
    Schema Apply ではなく Full Load 後(CDC はカットオーバー時)に(再)作成されると明示します;
  - **Full Load のみ**の実行は、アクティビティログに `apply foreign keys` ステップ
    (`N applied, S skipped, F failed`)を記録し、CDC カットオーバーの "Apply foreign keys"
    アクションと同様に、ロード終了時に外部キーが(再)作成される様子が見えるようになりました。

## v0.1.407

### 変更 (Changed)

- **Bedrock `InvokeModel` の IAM スコープを、デプロイ時の単一 `BedrockModelId` ではなく
  プロバイダー全体(すべての Anthropic モデル)に広げました。** これにより運用者はポリシーを
  広げるための再デプロイなしに、Connect フォームの Model ID を別の Anthropic モデルへ切り替え
  られます。`BedrockModelArns` の上書きがない場合、タスクロールの
  `bedrock:InvokeModel`/`InvokeModelWithResponseStream` は
  `inference-profile/*.anthropic.*`(このアカウント、全リージョン)と
  `foundation-model/anthropic.*`(全リージョン)にスコープされます。プロバイダーは
  `anthropic.` に固定され — 非 Anthropic / 画像 / Marketplace モデルは呼び出せず、blanket `*`
  でもありません — アプリは Anthropic Messages ボディのみを使うためです。`BedrockModelId` は
  UI が最初に開く既定値になり(引き続きアカウントのアクセスでゲートされます)、
  `BedrockModelArns` でスコープを狭めたり非 Anthropic モデルを許可したりできます。**注意:**
  これはアカウントレベルの Bedrock モデルアクセスを回避しません — 各モデルはアカウント/リージョン
  で有効化されている必要があり、そうでなければ呼び出しは `AccessDenied` ではなく
  `MODEL_NOT_ENABLED` で失敗します。

## v0.1.406

### 変更 (Changed)

- **`0.1.406` イメージを 3 つのレジストリすべてに公開し、`deploy/cloudformation.yaml` の
  `ContainerImageUri` デフォルト**を `public.ecr.aws/z0q0i9j0/mysql-dsql-migrator:0.1.406`
  に更新しました。新規に `git clone` してデプロイすると、以下の Schema Apply 外部キー修正を
  含むイメージを取得します。デプロイ済みの Seoul スタック(`mysql-dsql-migrator-seoul`、
  ap-northeast-2)も `0.1.406` イメージに更新しました。

### 修正 (Fixed)

- **外部キーを保持したテーブルを編集しても Schema Apply が拒否しなくなりました。**
  Schema Conversion でテーブルのターゲット DDL を編集(例: 主キーの変更)して Apply を
  押すと、編集したテーブルだけが `SchemaApplyError: target DDL must be a CREATE
  TABLE/VIEW/MATERIALIZED VIEW/INDEX statement` で失敗していました。編集 DDL 経路
  (`override_apply_objects`)が編集済みスクリプトを分割してすべての文を適用しており、
  そこにはプレビューが描画するロード後の `ALTER TABLE … ADD CONSTRAINT … FOREIGN KEY …
  NOT VALID` 文が含まれ、アプライヤの CREATE 専用パーサがこれを拒否していました。今後は、
  非編集経路(`build_apply_objects`)が `foreign_key_ddls` を除外するのと同様に、編集経路も
  その FK `ALTER` を Schema Apply 単位から除外します。外部キーは引き続きロード後の FK パス
  (`applied_table_conversions` 由来)で(再)作成され、編集から FK 行を削除すればそのまま
  削除されます。外部キー保持(v0.1.400)とともに混入したリグレッションです。

## v0.1.405

### 変更 (Changed)

- **コンテナイメージを `0.1.404` として全レジストリに再公開し、`deploy/cloudformation.yaml` の
  `ContainerImageUri` デフォルト**を `public.ecr.aws/z0q0i9j0/mysql-dsql-migrator:0.1.404` に
  更新しました。新規デプロイは PostgreSQL Full Load + CDC + 外部キー修正(v0.1.401–404)を含む
  イメージを取得します。ECR Public および us-east-1 / ap-northeast-2 のプライベート ECR に公開。

## v0.1.404

### 修正 (Fixed)

- **PostgreSQL の Full Load ウォーターマークでも Start CDC が有効になります。** Start CDC の準備判定が
  `CdcResumePoint.has_coordinates()`(MySQL の GTID / binlog `file:position`)のみに依存していました。
  PostgreSQL の Full Load は **WAL LSN** を記録し binlog/GTID を持たないため、判定が false のままとなり、
  開始点カードには LSN が設定済みと表示される(カードは PostgreSQL の `can_resume_from_lsn()` を使用)
  にもかかわらず **Start CDC** ボタンが「Set the CDC start point above first」で無効化されていました。
  判定は両方の座標タイプを受け入れるようになり、ギャップレスな PostgreSQL Full Load → CDC ハンドオフを
  開始できます。MySQL は変わりません。

## v0.1.403

### 修正 (Fixed)

- **Data Migration → CDC ステップが PostgreSQL ソースでクラッシュしなくなりました。** PostgreSQL の
  Full Load 後、CDC ソース設定カードのレンダリングで `config.start_gtid`(および
  `start_binlog_file`/`start_binlog_pos`)にアクセスしていましたが、これらは `PostgresSourceConfig`
  に存在しない MySQL の GTID/binlog フィールドのため `AttributeError` が発生し、ステップがエラーカード
  (「An unexpected error occurred while rendering this step」)に置き換わっていました。これらの
  MySQL 専用フィールドは防御的に(`getattr` で)読み取るようになり、代わりに PostgreSQL の開始点(論理
  レプリケーションの `slot.name` / `publication.name`)を表示します。MySQL は変わりません。

## v0.1.402

### 修正 (Fixed)

- **PostgreSQL の Full Load + CDC マイグレーションで UI から CDC インフラをデプロイできるように
  なりました。**「Deploy CDC infrastructure」/ Start CDC のゲートが MySQL の `BINLOG_ROW_FORMAT`
  事前チェック(ソースの変更ストリームチェック)の合格を要求していましたが、PostgreSQL の事前チェック
  レポートには binlog チェックが存在しません(対応するのは `WAL_LEVEL_LOGICAL`、すなわち
  `wal_level=logical`)。そのためゲートが常に発火し、すべての PostgreSQL ソースで **Deploy CDC
  infrastructure** ボタンが無効化されていました。ゲートはレポートが持つエンジン固有の変更ストリーム
  チェック(MySQL は `BINLOG_ROW_FORMAT`、PostgreSQL は `WAL_LEVEL_LOGICAL`)で判定するようになり、
  メッセージもエンジン中立になりました。MySQL の挙動は変わりません。

## v0.1.401

### 修正 (Fixed)

- **PostgreSQL Full Load + CDC で初期 Full Load の終了時に外部キーを適用していた問題を修正**
  (この場合、後続の CDC ストリームが FK 違反を dead-letter 処理 — SQLSTATE 23503)。ロード後の
  FK 適用は**すべての** CDC マイグレーションで cut over へ延期されるべきですが、延期の判定が
  `cdc_coexisting`(ロード中に CDC が live である MySQL のシグナルで、ロード中は `True`)だけに
  依存していました。PostgreSQL は **Full-Load 優先**の gapless ハンドオフ(CDC はロードの*後*に開始)
  を使うため、初期 PG ロード中は `cdc_coexisting` が `False` となり、外部キーが早すぎるタイミングで
  適用されていました。延期判定が `cdc_stack_name`(PostgreSQL の Full Load + CDC 実行でのみ設定)
  でもトリガーされるようになり、PG CDC の外部キーも MySQL と同様に cut-over 適用を待ちます。MySQL の
  挙動は変わらず、PostgreSQL の **Full-Load のみ**のマイグレーションは引き続きロード終了時に外部キーを
  適用します。

## v0.1.400

### 追加 (Added)

- **Aurora DSQL が enforced な外部キーをサポート**(2026-08-27 発表)したため、本ツールは外部
  キーを削除する代わりに**保持**します。Schema Conversion は各ソース FK をロード後に実行する
  `ALTER TABLE … ADD CONSTRAINT … FOREIGN KEY` 文(`TableConversion.foreign_key_ddls`)として
  レンダリングし — 並行・テーブル横断のバルクロードが順序に依存しないよう `CREATE TABLE` からは
  除外します — アプリケーション層で整合性を強制する場合向けの削除オプション
  (`SchemaConvertOptions.preserve_foreign_keys=False`)も用意します。
- **Full Load は保持した外部キーをデータロード後の実行単位(run-level)の後処理パスとして適用**
  します。各 `ADD CONSTRAINT … NOT VALID` は OCC(40001)リトライと再接続を備えた単一 DDL の
  autocommit トランザクションとして実行されます(新規 `schema_applier.apply_foreign_key`、重複
  許容)。DSQL は `NOT VALID` の `ADD CONSTRAINT` のみを受け付け(既存行をスキャンせずにすべての
  新規書き込みを即座に強制)、ロード済みの行はその後、非同期の
  `ALTER TABLE ASYNC … VALIDATE CONSTRAINT`(`schema_applier.validate_foreign_key`)で確認され
  ます。**orphan 事前ゲート**(Validation の orphan クエリを再利用)が、子行が存在しない親を参照する
  外部キーを — 実行可能な FK ごとの activity-log エントリとともに — スキップし、`ALTER` が不透明
  に失敗しないようにします。事前ゲートのカウント自体が OCC リトライ安全(OCC-retry-safe)であり、
  cut over 時のライブ CDC sink による一時的なシリアライゼーション失敗(OC001/40001)を事前チェック
  の失敗と誤認しません。また共有の事前ゲートプローブはパス途中の接続断でも残りの外部キーをすべて
  失敗させる代わりに再接続します。レンダリングされた各 FK DDL は**制約名(constraint name)で**
  メタデータと対応付けられるため、Schema Conversion のターゲットスクリプトで外部キー行を削除・並べ替え
  ても、事前ゲートと `VALIDATE` が実際に追加される制約を正しく対象にします。
  **CDC マイグレーション**では適用が**cut over へ延期(deferred)**され
  ます(sink が順不同の行をストリーミングしている間は外部キーが存在してはなりません — FK 違反を
  dead-letter 処理、SQLSTATE 23503)。
- **Schema Conversion に「Preserve foreign keys」トグル**(既定でオン)が追加され、オフにすると
  変換と Full Load から外部キーを削除します。**ターゲットプレビューに外部キー DDL が表示**される
  ようになり、編集後のターゲットスクリプト再パーサが編集済みの `ADD CONSTRAINT … FOREIGN KEY`
  を保持します。
- **Cut over ランブックに「Apply foreign keys」アクションが追加**されました(CDC マイグレーション
  向け)。最終ドレイン後(かつ repoint 前)に Aurora DSQL 上で延期された外部キーを orphan ゲート
  かつ冪等(idempotent)に再作成し、適用/スキップ(orphan 行)/失敗の件数を報告します。

### 変更 (Changed)

- **Evaluation の外部キー所見が advisory(推奨、必要な作業量なし)に**なりました。従来の MANUAL
  「サポートされていません — 削除してください」ギャップではなく、ランタイム上の注意事項(参照
  される/参照する側テーブルの DML での追加読み取り、リトライ可能な 40001 の競合、そして 3000 行
  トランザクション上限に算入される `CASCADE` / `SET NULL` / `SET DEFAULT`)を併せて示します。
  ルール id `FK_UNSUPPORTED` → `FK_PRESERVED`。
- **CDC 中の cascade 所見 + バナー**は(依然として実在する)警告を維持しつつ文言を見直しました:
  複製されないソース cascade は、サイレントな divergence ではなく、**cut over の FK 適用時点での
  ブロッキング orphan** として表面化します(Validation の orphan チェックが捕捉)。
- いまや誤りとなった「Aurora DSQL には外部キーがない / アプリケーション層で強制する」という
  ガイダンスを converter、assessor、validator および AI grounding 定数の全体で修正しました。
  クエリリンタは `FOREIGN KEY` をアンチパターンとしてフラグしなくなりました
  (`FOREIGN_KEY_DEPENDENCY` は後方互換のため保持しますが、もはや emit されません)。また
  `CLAUDE.md` の Aurora DSQL ドメイン制約セクションも更新しました。

## v0.1.399

### 変更 (Changed)

- **ECR Public イメージを `0.1.398` で再公開し、`ContainerImageUri` の既定値をそこへ repoint**
  しました。これにより fresh-clone の既定デプロイがエンジン中立 UI(`0.1.398` のヘッダー変更 +
  PostgreSQL ソース対応の文言)を使用します。Seoul デモスタックも `0.1.398` に更新しました。

## v0.1.398

### 変更 (Changed)

- **PostgreSQL ソース向けのエンジン中立 UI。** アプリのヘッダーが **Aurora DSQL Migration Tool**
  になり(旧 "MySQL to Aurora DSQL Migration Tool")、残っていた MySQL 専用の UI 文言をソース対応に
  し、PostgreSQL ソースで MySQL 文言が表示されないようにしました: CDC の移行タイプ要件と最小権限
  セットアップ(PostgreSQL 論理レプリケーション — `CREATE ROLE … REPLICATION` + `pgoutput`
  publication — と、MySQL binlog ROW モード + `REPLICATION` 権限)、CDC コネクタ /「型変換」ラベル、
  **Cut over** ランブック、**Schema Conversion** のソースペイン(ラベルと構文ハイライトがソース
  エンジンに追従)。ソースの **Port** フィールドは既にエンジン別の既定値(3306 / 5432)でした。
  (Query Converter は変換エンジンが MySQL 専用のため当面据え置き。)

## v0.1.397

### 変更 (Changed)

- **ECR Public イメージを `0.1.396` で再公開し、`ContainerImageUri` の既定値をそこへ
  repoint** しました。これにより fresh-clone の既定デプロイが PostgreSQL 対応イメージを使用
  します(既定値は以前、PostgreSQL ソース対応より前の `0.1.393` のままでした)。
- **README(en/ko/ja)が PostgreSQL をサポート対象ソースとして全体的に記載**します — はじめに、
  ワークフロー、前提条件(RDS/Aurora PostgreSQL 13–16)、クイックスタート、AWS サービス / CDC の
  注記 — さらに「simple architecture」図が MySQL / PostgreSQL ソースと `binlog / WAL (CDC)` の
  経路を示します。

## v0.1.396

### 追加 (Added)

- **PostgreSQL がマイグレーションのソースとしてサポートされました(RDS / Aurora PostgreSQL →
  Aurora DSQL)。** Connect 画面にソースエンジン選択(MySQL / PostgreSQL)が追加され、PostgreSQL
  ソースはソース方言アダプタ(`core/source_dialect`)を通じて全工程(Evaluation、Schema
  Conversion、Full Load、Validation、CDC)を実行します。PostgreSQL → DSQL はほぼ同一
  (どちらも PostgreSQL-16 ワイヤ)であり、Schema Conversion は型をそのまま渡し、DSQL 非対応の
  型(配列、geometric / network / xml / money / bit / range / tsvector / enum / composite /
  domain)を忠実なリモデル先とともにフラグします。Full Load は keyset でストリーミングし
  (シャーディング REPLACE 読み取りは共有 exported スナップショットを使用)、Validation は
  PostgreSQL-16 のチェックサムレンダラを両端で再利用します。実際の Aurora PostgreSQL で
  end-to-end 検証済み(Full Load + Validation、CHECKSUM バイト単位で同一)。
- **PostgreSQL CDC(Debezium `pgoutput` → MSK → DSQL sink)。** 論理レプリケーションスロット +
  publication のライフサイクル、WAL 保持ヘルスの表示、gapless な Full-Load → CDC ハンドオフ、
  型付きバインド(uuid / timetz-UTC / interval / timestamptz / jsonb / bytea / numeric)および
  TOAST partial-upsert。専用の Debezium-PostgreSQL コネクタプラグインが MySQL 用と併せて提供
  されます。

### 修正 (Fixed)

- **最新の MySQL ソースで `BIGINT UNSIGNED` が CHECKSUM 検証で誤った不一致を出さなくなりました。**
  DSQL ターゲットのチェックサムが PostgreSQL の無制約 `numeric` scale-6 ルールを括弧なしのすべての
  型に適用していましたが、MySQL 8.0.19+ / 8.4 / Aurora MySQL 3 は `BIGINT UNSIGNED` を括弧なしの
  `bigint unsigned`(`numeric(20,0)`、整数)で報告します。ターゲット側は `.000000` を得る一方、
  変更されていない MySQL ソース側は scale 0 で描画されるため、データがバイト単位で同一でも該当行が
  すべて食い違っていました。scale-6 ルールは本物の PostgreSQL ソースにのみ適用されるようになりました
  (MySQL 5.7 の `bigint(20) unsigned` は影響を受けません)。
- **宣言された精度のない PostgreSQL `numeric`/`decimal`(bare)に Schema Conversion 警告が表示され
  ます。** Aurora DSQL はそのような列を既定の `numeric(18,6)` で格納し、小数 6 桁を超える値を丸め
  ますが、これは従来サイレントで(38/37 を超える*宣言済み*精度のみをフラグ)、Validation は scale 6
  で比較するため損失が見逃される可能性がありました。変換は列名と `numeric(18,6)` の上限を明示します。

## v0.1.395

### 修正 (Fixed)

- **幅の広いテーブル(> 約 100 列)のチェックサム検証をサポート。** 行ごとのチェックサムトークンは
  `MD5(CONCAT_WS('|', <レンダリングした全列>))` でしたが、Aurora DSQL / PostgreSQL は関数呼び出しの
  引数を **100 個**に制限する(`FUNC_MAX_ARGS`)ため、チェックサム対象列が 100 以上のテーブルは
  **ターゲット**側で *"cannot pass more than 100 arguments to a function"* となり CHECKSUM 検証が
  失敗していました(テーブルは最大 255 列までサポートされるにもかかわらず)。トークンは **MD5 を入れ子**に
  するようになりました: ≤ 96 列のグループごとにハッシュし、そのグループハッシュをさらにハッシュします。
  **両エンジンで同一に**適用されるため、同じデータは引き続き同じ値にハッシュされます。上限内のテーブルは
  従来のフラットな SQL をそのまま出力します(狭いテーブルの再チェックサムなし)。実際の **Aurora DSQL**
  クラスターで検証済み: フラットな 200 引数の `concat_ws` はエラー、入れ子形式は成功します。

## v0.1.394

### 変更 (Changed)

- **アプリイメージを `0.1.393` として再公開し、デフォルトをそれに向け直しました。** `0.1.393`
  イメージ(MySQL 8.4 + 5.7 ソース互換性の修正)を ECR Public(`z0q0i9j0`)と両プライベート
  ECR(us-east-1、ap-northeast-2)へプッシュし、`cloudformation.yaml` の `ContainerImageUri`
  デフォルトを `0.1.390 → 0.1.393` に向け直して、新規 `git clone` デプロイが 8.4/5.7 対応
  ビルドを取得するようにしました。

## v0.1.393

### 修正 (Fixed)

- **MySQL 5.7 ソース: 時刻関数のデフォルトが文字列リテラルとして誤って出力されていた問題。**
  コンバーターは *式* デフォルトと *リテラル* デフォルトを MySQL の `DEFAULT_GENERATED`
  `EXTRA` フラグで判別しますが、このフラグは **MySQL 8.0.13+ にのみ**存在します。**5.7**
  ソースではフラグが無いため、`CURRENT_TIMESTAMP` / `CURRENT_TIMESTAMP(6)` のような時刻関数
  デフォルトがリテラル扱いで引用符付き(`DEFAULT 'CURRENT_TIMESTAMP(6)'`)になり、ターゲットの
  `CREATE` が *"invalid input syntax for type timestamp"* で失敗していました。イントロスペクション
  がフラグ非在時でも `datetime`/`timestamp` 列の時刻関数デフォルト(`CURRENT_TIMESTAMP[(n)]`、
  `NOW()`、`LOCALTIME[STAMP]`、`UTC_TIMESTAMP`)を式デフォルトとして認識するようになりました
  — **時刻型の列に限定**するため実際の文字列リテラルが誤分類されることはなく、8.0+ は従来の
  フラグを引き続き使用します。実際の **MySQL 5.7.44** ソースで E2E 検証済み(`DATETIME(6)` /
  `TIMESTAMP` 列の Full Load が正しく作成・ロードされ、ウォーターマークは `0.1.392` で追加した
  `SHOW MASTER STATUS` フォールバックで取得)。

## v0.1.392

### 修正 (Fixed)

- **MySQL 8.4 ソース: binlog ウォーターマーク取得(ギャップレスな Full Load → CDC ハンドオフ)。**
  `SHOW MASTER STATUS` は **MySQL 8.4 で削除**されたため、Aurora/MySQL 8.4 ソースでは
  ウォーターマークが binlog `file:position` を空で取得し、ギャップレスな Full Load → CDC
  ハンドオフが暗黙に壊れていました(CDC がウォーターマークから再開できず、現在時点から開始して
  データギャップの恐れ)。ウォーターマーク取得、CDC の **「Fetch current position」** 操作、
  バリデーターの binlog ドリフト読み取りが、いずれも **`SHOW BINARY LOG STATUS`**(MySQL
  8.2+、8.4 を含む)を発行し、新形式を認識しない ≤ 8.0.x サーバーでは **`SHOW MASTER STATUS`
  にフォールバック**するようになりました — バージョン判定なしで 8.0.x〜8.4+ を単一経路で処理。
  実際の **Aurora MySQL 8.4.7** クラスターで E2E 検証済み(Full Load + ウォーターマークが実座標を返す)。

## v0.1.391

### 変更 (Changed)

- **`0.1.390` アプリイメージを再公開し、デフォルトをそれに向け直しました。** `0.1.390` イメージ(CDC
  applied-ops のウィンドウ修正 + `0.1.388/389` の AI 信頼性修正)を ECR Public(`z0q0i9j0`)と
  private ECR 2つ(us-east-1、ap-northeast-2)へプッシュし、`cloudformation.yaml` の
  `ContainerImageUri` デフォルトを `0.1.387 → 0.1.390` に更新して、新規の git-clone デプロイが
  これを取得するようにしました。

## v0.1.390

### 修正 (Fixed)

- **CDC のテーブル別 Inserts/Updates/Deletes が、Full Load ウォーターマーク以降に適用された
  イベントのみをカウントするようになりました(以前の CDC 実行を除外)。** 「Changes since Full
  Load」列はシンクの `InsertsApplied`/`UpdatesApplied`/`DeletesApplied` CloudWatch メトリクスを
  **固定14日のトレーリングウィンドウ**で合算していたため、ワークロードなしで Full Load 直後に CDC
  を開始しても非ゼロが表示されていました — 同じスタックで実行した**以前のデモ/テスト CDC 実行**が
  ウィンドウ内に残っていたためです。CDC 開始時に applied-ops ウィンドウを **Full Load ウォーター
  マーク**に固定し(`cdc_ops_window_start`、再接続後も保持。CDC-only/手動は CDC 開始時刻に
  フォールバック)、ポールがその時点からメトリクスを読むようにしたので、クリーンな gapless 実行は
  実際の変更トラフィックが流れるまで正しく 0 と表示されます。

## v0.1.389

### 修正 (Fixed)

- **推論の多いターン(ヘッダーの「What's next?」ブリーフィング、Query Converter の「Tune」など)で
  AI DBA が「AI reply unavailable / 解析不可」で失敗する問題を修正しました。** Claude 5 モデルは
  既定で extended thinking を行い、thinking トークンが `max_tokens` に計上されるため、マルチツール/
  重いターンで予算を thinking に使い切って回答テキストが出ないことがありました。上限引き上げ
  (v0.1.382)では頻度が下がるだけでした。これらの回答はグラウンデッド(ツール結果+システム
  コンテキストが事実を担う)で簡潔なため、すべての AI-DBA 生成で extended thinking を**無効化**
  (chat/tool-chat/guidance ボディに `thinking: {type: disabled}`)しました。予算全体が回答に使われ、
  空 thinking の失敗が起こり得なくなります。

## v0.1.388

### 変更 (Changed)

- **`0.1.387` アプリイメージを再公開し、デフォルトをそれに向け直しました。** `0.1.387` イメージ(LOB
  パネルのスコープ修正 + `0.1.385/386` の前提条件対応)を ECR Public(`z0q0i9j0`)と private ECR 2つ
  (us-east-1、ap-northeast-2)へプッシュし、`cloudformation.yaml` の `ContainerImageUri` デフォルトを
  `0.1.384 → 0.1.387` に更新して、新規の git-clone デプロイがこれを取得するようにしました。(既に
  デプロイ済みのスタックを新イメージへ更新するのは、別途明示的に確認する手順です。)

## v0.1.387

### 修正 (Fixed)

- **「Oversized LOB columns」パネルが、選択したスキーマ/テーブルの列だけを表示するようになりました
  (全スキーマではなく)。** Schema Conversion でスキーマを 1 つ選んでも Data Migration のピッカーが
  事前チェックされるだけで、`migration_state.selection` はピッカーを操作するまで空の「= 全て」既定値
  のままです。その生の選択でフィルタしていたパネルは全スキーマの LOB 列を列挙していました。パネルは
  (ロードが使うのと同じ)**実効選択**でフィルタするようになりました — 新しい純粋ヘルパー
  `scope_lob_candidates`。実効選択が渡された場合は厳密にフィルタし(空 = 移行対象なし = 候補なし)、
  それを解決できない呼び出し元(CDC 専用パネル)向けにレガシーの生選択フォールバックを維持します。

## v0.1.386

### 追加 (Added)

- **CDC 前提条件にソースの binlog 保持期間チェックを追加** — 新しい `BINLOG_RETENTION` チェック
  （CDC モードのみ、Full Load では SKIP）。CDC は Full Load スナップショット時点で取得した binlog
  file:position / GTID ウォーターマークから再開するため、CDC 開始前にソースの binlog が削除されると
  引き継ぎに静かなデータギャップが生じます。本チェックは RDS の `binlog retention hours`
  （`mysql.rds_configuration` から読み取り。未設定 = 積極的な削除）を読み、self-managed のフォール
  バック（`binlog_expire_logs_seconds` / `expire_logs_days`、`0` = 自動削除無効 = 安全）にも対応します。
  24h 未満なら **WARN**（非ブロッキング、Property 14）+ 対処（`CALL mysql.rds_set_configuration('binlog
  retention hours', 168)`）、判定不能なら INFO。RDS CDC の典型的な落とし穴を塞ぎます。Full Load の
  ソースチェック（到達性 + SELECT 権限 + テーブルごとの PK）は変更なし — 追加不要です。

## v0.1.385

### 変更 (Changed)

- **アプリイメージを `0.1.384` で再公開し、デフォルトをそれに向け直しました。** `0.1.384` イメージ
  （AI DBA 診断ツール + トークン予算の修正 + Query Converter スキーマセレクター）を ECR Public
  （`z0q0i9j0`）と private ECR 2つ（us-east-1、ap-northeast-2）へプッシュし、`cloudformation.yaml`
  の `ContainerImageUri` デフォルトを `0.1.382 → 0.1.384` に更新しました。これにより新規の
  git-clone デプロイも古いイメージではなく修正済みイメージを取得します。（既にデプロイ済みの
  スタックを新イメージへ更新するのは、別途明示的に確認する手順です。）

## v0.1.384

### 追加 (Added)

- **AI DBA が Full Load / CDC の失敗を診断できるようになりました（ステータス報告にとどまらず）。**
  読み取り専用ツールを3つ追加（`ui/ai_tools.py`）: `get_cdc_pipeline_diagnostics` は「なぜ CDC が
  ストリーミングしていないか / なぜデプロイが失敗したか」をキャッシュ状態から回答します（CFN
  スタックのフェーズ、コネクタ別 RUNNING/FAILED、確定した sink stall、失敗したデプロイステージ +
  デプロイログの診断済みエラー末尾、Full Load→CDC ウォーターマーク引き継ぎ）。
  `get_prerequisite_verdicts` は Full Load/CDC の前提条件（binlog・GTID・MSK・IAM・PK など）を
  PASS/FAIL/WARN + remediation + `can_proceed` で返します。`list_cdc_dlq_samples` は (テーブル,
  SQLSTATE) ごとの実際の DLQ エラーメッセージのサンプルを返します。`get_full_load_status` /
  `list_failed_full_load_tables` にもテーブル別の `rows_skipped` / `rows_quarantined` / `attempts`
  詳細が加わりました。すべてキャッシュ/ローカル（質問ごとの追加 AWS 呼び出しなし）で、認証情報・
  行データなし — 失敗行の PK 値は意図的に除外（Property 7）。

## v0.1.383

### 変更 (Changed)

- **AI DBA の読み取り専用ツールを `ui/app.py` から専用モジュール `ui/ai_tools.py` に切り出し
  ました。** ツールスキーマ、システムプロンプトのヒント、約400行の `_ai_tool_execute` 本体が
  1つのモジュールにまとまり、`build_ai_tool_executor(...)` ファクトリがページのストア + Full
  Load レート/ETA ヘルパーを受け取って executor を返します（ファクトリなので app のグローバルを
  import する必要がなく、循環 import を回避）。挙動を保つ移動（ツールロジックは不変）で、
  `build_page` は配線のみ。クロージャでは不可能だった executor の単体テストが可能になりました
  （新規 `tests/test_ai_tools.py`）。Full Load / CDC の失敗診断ツールを綺麗に追加する土台です。

## v0.1.382

### 修正 (Fixed)

- **推論の多いターン（例: Query Converter の「Tune with AI DBA」）で AI DBA の応答が「AI reply
  unavailable / 解析不可」で失敗する問題を修正しました。** 現在のモデル（Claude 5 系）は
  extended thinking を使い、thinking トークンが `max_tokens` に計上されます。チャット/ガイダンスの
  上限が 1536 と小さく、1 ターンで予算を thinking に使い切って回答テキストなしで停止し
  （`stop_reason=max_tokens`）、解析不可として表示されていました。生成予算を十分（8192）に
  引き上げ、thinking と完全な回答の両方が収まるようにしました。回答の簡潔さは引き続き
  `_RESPONSE_STYLE` が制御するため、通常の回答が長くなることはありません。

### 変更 (Changed)

- **トークン予算を画面/機能ごとではなく、呼び出しの形（call shape）ごとに設定します。** AI DBA が
  1 つの常設パネルになったため、すべての対話ターン（object guidance、グラウンデッドチャット、
  ツール呼び出しチャット、CDC エラーチャット）が単一の `_CHAT_MAX_TOKENS` を共有します — チャット
  予算を 1 か所で調整でき、画面ごとに同期する上限はありません。残る予算は形が実際に異なるものだけ
  です: 一回限りの assessment レポートと、権限プローブ（`max_tokens=1`、出力は無視）。内部変更です。

## v0.1.381

### 変更 (Changed)

- **Query Converter の「Test on target」が、スキーマ修飾のないテーブルを正しいスキーマで解決し、
  スキーマを選べるようになりました。** `SELECT ... FROM "orders"` のような変換済みクエリが
  デフォルトの `public` search_path でテストされ、`<database>` 名のスキーマに移行されたテーブルが
  `relation "orders" does not exist (SQLSTATE 42P01)` で失敗していました。今回テストはスキーマを
  堅牢に解決します — 接続中のソースデータベース（MySQL DB は同名の PG スキーマにマップ）が
  ターゲットに存在すればそれを、なくてターゲットのユーザースキーマが 1 つだけならそれを使います。
  さらに任意の **「Test against schema」** セレクター（ターゲットのユーザースキーマ一覧を
  バックグラウンドで取得し、推論したスキーマを既定値に）を追加し、テーブルが別のスキーマに移行
  された場合に対象を切り替えられます。`42P01` の拒否時には、生のエラーの後に、どのスキーマで
  テストしたかと解決方法を示す実行可能なヒントを表示します。スキーマを最初から必須にはせず
  （Convert には不要）、推論しつつオーバーライドとしてのみ提示します。

## v0.1.380

### 変更 (Changed)

- **AI DBA パネルをマウスのドラッグでリサイズできるようになり、デフォルト幅も狭くなりました。**
  パネル左端をドラッグすると任意の幅に調整できます。その端に**常時表示されるグリップ**（ホバーで
  強調）があり、ドラッグ可能であることが分かります（`ew-resize` カーソル付き）。指定した幅は記憶され、
  その後ブラウザのウィンドウサイズが変わっても上書きされません。自動（デフォルト）幅はビューポートの
  40% → 30% に縮小し、初回表示時に Tool UI を押しのける量を減らしました（可読性のため引き続き
  360–660px の範囲に制限）。ドラッグで決めた幅はウィンドウサイズにのみ合わせて制限されます
  （Tool UI に最低 200px を確保）。UI のみの変更です。

- **移行概要ダイアグラムを3つの独立したカード**（Source → Migration Tool → Target）に再設計しました。
  従来の統合単一パネルを置き換え、カードは**中立的なグレーの枠線・ヘッダーバンド**とグレーの破線
  コネクタで接続されます。ソース/ターゲットのカードはエンジン情報に加えて、エンドポイントを
  クリップボードへコピー可能な「コードラベル」として、その他の項目を Endpoint → Instance type →
  Region の順で1行表示します。青くアクセントされた Migration Tool カードには歯車タイル、
  「Convert · Load · Validate」のヘッダータグライン、現在のステージが表示されます。ダイアグラム下の
  ジャーニーステッパーは細く縮小しました。デザインシステムに再利用可能な `render_status_pill`
  （Cloudscape StatusIndicator）を tinted ステータスバッジの単一ソースとして追加しました。UI のみで、
  ダイアグラムのデータ導出ロジック（`build_migration_diagram`）は変更ありません。

- **各ステップの重複するステータスバッジを削除** — Evaluation・Schema Conversion 画面では共有の
  ステップヘッダーが既にステータスを示すため、下部の重複バッジを削除しました。Data Migration の
  ステータスは段階別（Full Load / CDC）で意味が異なるため残しています。Data Migration の
  オプションカードの文言もわずかに明確化しました。

## v0.1.378

### Security

- **DSQL シンクコネクタプラグインを PostgreSQL JDBC（pgjdbc）42.7.11 → 42.7.12 で再ビルド**し、
  新たに公開された Dependabot アラート（pgjdbc の silent channel-binding 認証ダウングレード、
  CVE-2026-54291、42.7.4–42.7.11 に影響 — 直前の 42.7.11 も範囲内だった）を解消。シンク jar のみ変更
  （`PLUGIN_VERSION` v34 → v35）で、Debezium プラグインとオフセットシーダー zip は変更なし。実際の
  リスクは低い（ダウングレードには MITM と `channelBinding` への依存が必要で、シンクは信頼された
  Aurora DSQL に TLS で接続）。正式な再ビルドフローで対応 — Dependabot のマニフェストのみの PR は
  コミット済みの shaded jar を 42.7.11 のままにしてしまう。新しいプラグインの反映には cdc-stack の
  再デプロイ（Delete + Deploy インフラ）が必要。

## v0.1.377

### Security

- **DSQL シンクコネクタプラグインを PostgreSQL JDBC（pgjdbc）42.7.3 → 42.7.11 で再ビルド**し、
  最後の Dependabot アラート（pgjdbc SCRAM 認証の CPU 枯渇 DoS、CVE-2026-42198）を解消。シンク
  jar のみ変更（`PLUGIN_VERSION` v33 → v34）で、Debezium プラグインとオフセットシーダー zip は
  変更なし。実際のリスクは低い（DoS には悪意ある PostgreSQL サーバーが必要で、シンクは信頼された
  Aurora DSQL にのみ接続）が、アラート面をクリーンにするため引き上げ。新しいプラグインの反映には
  cdc-stack の再デプロイ（Delete + Deploy インフラ）が必要 — 実行中のスタックはそれまで現在の
  プラグインを維持。

## v0.1.376

### Security

- **Dependabot アラート解消のため、推移的な Web スタック依存関係 2 つを引き上げ**（どちらも
  NiceGUI / FastAPI が取り込むもので first-party ではない）: **aiohttp 3.14.1 → 3.14.3**
  （HTTP 応答パーサの OOB read CVE-2026-69244 と WebSocket 関連の medium 2 件を修正）、
  **starlette 1.3.0 → 1.6.0**（`request.form()` の DoS CVE-2026-54283 を修正）。どちらも
  NiceGUI/FastAPI の許容範囲内で、テストはグリーンを維持。コネクタの pgjdbc SCRAM-DoS アラートは
  sink jar の再ビルドが必要で、悪意ある PostgreSQL サーバーを要する（信頼された Aurora DSQL
  ターゲットでは該当しない）ため別途対応。

## v0.1.375

### Fixed

- **コミットされた `offset-seeder-lambda.zip` からメンテナのローカルビルドパス（`/Users/<user>/...`）を除去。**
  vendoring されたパッケージの `.dist-info/RECORD` マニフェストがビルドマシンの絶対 `.pyc`
  キャッシュパスを含み、個人ハンドルが配布アーティファクトに埋め込まれていました。該当する
  マニフェスト行のみを削除（10 個の RECORD、457 行）— すべてのパッケージファイルと Lambda
  ソース（`seeder.py`, `cfnresponse.py`）は byte-identical なので、Lambda の動作は変わりません。
  `PLUGIN_VERSION` の更新なし（immutable な MSK Connect プラグインは未変更）。

## v0.1.374

### Changed

- **Fargate `ContainerImageUri` の既定値を新しく公開した `:0.1.373` ECR Public イメージに変更**
  （従来は `:0.1.358`）— 既定デプロイが現在のビルドを pull します。イメージはまだ個人アカウントの
  ECR Public（alias `z0q0i9j0`）に暫定的にホストされています（`cloudformation.yaml` のコメントに
  明記）— AWS Labs / チーム所有のアカウントへ移行予定。

## v0.1.373

AWS Labs（`github.com/awslabs/dsql-migration-toolkit`）でのオープンソース公開に向けた
公開準備の整理。

### Removed

- **EC2 ソース実行テンプレート（`cloudformation-ec2.yaml`）から内部専用の「一時的な GitLab SSH」
  clone 経路を削除**: `DeployKeySsmParam` パラメータ、`HasDeployKey` 条件、read-deploy-key IAM
  ポリシー、ポート 22 の `GitSshEgress` ルール、user-data の SSH デプロイキー分岐。内部 Git
  ホストから clone するための公開前スキャフォールディングで、公開ユーザーには無意味でした。
  ソース取得は公開 HTTPS `git clone`（既定）または S3 ソース tarball（制限ネットワーク / 自分の
  ローカルコピー）のみとなり — デプロイキーもポート 22 の egress もありません。

### Changed

- **EC2 テンプレートの `SourceRepoUrl` 既定値が公開リポジトリを指すようになりました**
  （`https://github.com/awslabs/dsql-migration-toolkit.git`）— 個人 fork の代わりに。
- **`cloudformation.yaml` の最上位 description を訂正** — イメージのビルド・プッシュを前提条件と
  呼ばなくなり（`ContainerImageUri` の既定値が公開 ECR Public イメージのためビルド不要）、
  job/セッション状態が ephemeral ではなくマネージド S3 バケットに保持され、タスク置換を越えて
  durable であることを明記しました。
- **README** のタイトルを "DSQL Migration Toolkit" に変更（将来の非 MySQL ソースに備えてリポジトリ
  はソース中立;現在のツールは MySQL → DSQL の移行）し、Quick Start の `git clone` が実際の公開
  URL を使うようにしました。pip パッケージと CLI は `mysql-dsql-migrator` のまま維持します。
- **`THIRD-PARTY-NOTICES.md` がバンドルされた 3 つのプラグインアーティファクトをすべて列挙**する
  ようになりました — 従来は Debezium の jar のみでした。カスタム DSQL シンクプラグインの shaded
  依存関係（PostgreSQL JDBC / pgjdbc 42.7.3 BSD-2-Clause;AWS SDK for Java 2.x 2.31.0
  Apache-2.0;推移的な Netty / Reactive Streams）と、オフセットシーダー Lambda に vendoring された
  Python パッケージ（boto3, botocore, s3transfer, jmespath, python-dateutil, six, urllib3,
  click, kafka-python, aws-msk-iam-sasl-signer-python）を追加しました。
- **`pyproject.toml`** に `[project.urls]`（Homepage / Repository / Issues → awslabs リポジトリ）と
  `authors` 項目を追加しました。
- 付随: `.gitignore` の「意図的にコミット」注記の補完（`offset-seeder-lambda.zip` の欠落）と
  stale な PNG パスの訂正;テストフィクスチャのデータに使われていた個人ハンドルの一般化;
  顧客向けセットアップマニュアル（EN/KO/JA）から内部の「Property 7」スペック参照を削除。

## v0.1.372

### Changed

- **「これらの設定は永続的ではありません」の注記を Settings モーダルの最下部へ移動**（チューニング
  タブの下）。タイトルとタブの間のバナーではヘッダーと競合していましたが、末尾のフッター注記に
  移しても注意事項は伝わります — 値はアプリ全体に適用され、再デプロイなしで反映され、再起動時に
  デプロイ時の既定値へ戻ります（固定するには `DSQL_MIGRATOR_*` 環境変数を設定）— タブを下へ
  押し下げません。

## v0.1.371

### Changed

- **「Start over」とバージョンラベルをヘッダーから左ドロワーのフッターへ移動**（Settings の下）。
  「Start over」は破壊的な操作（CDC インフラも削除し得る）なので、誤クリックを招いていた「AI DBA」
  ボタンのすぐ隣から外しました。いまは「Settings」行と同じリスト行（アイコン +「Start over」+
  「Reset this session」キャプション）として表示され、確認ダイアログは引き続き影響全体を明示します。
  ヘッダーには AI コントロール（「What's next?」/「AI DBA」）のみが残ります。
- **AI DBA サイドパネルの幅をレスポンシブに** — 固定 660px ではなく、ブラウザ幅の約 40%（最小
  360px、最大 660px）にクランプし、リサイズのたびに再計算します。狭いブラウザで 660px がツール UI を
  圧迫していた問題を解消しました。広い画面では快適な 660px を維持し、狭いウィンドウではパネルが比例
  して縮み、移行 UI が使いやすいままになります。

## v0.1.370

**AI DBA が移行全体をカバーするようになりました** — Evaluation だけでなくすべてのステップで、
一貫して・必要なときだけ動作し・ツールで裏付けられた 1 つのアシスタントに拡張しました。

### Added

- **全ステップへの AI 配線。** CDC にデッドレターキュー/スキーマドリフト診断チャット、`get_cdc_status`
  ツール(ストリーミング/遅延/DLQ 深さ + 汚染テーブル + SQLSTATE/検出ドリフト)、CDC アクティビティ
  イベント(ストリーミング開始、ドリフト検出、DLQ 増加、シンク停止)を追加。Cut over には裏付けのある
  再ポイント手順 /「今カットオーバーして安全か?」の GO-HOLD チャット(接続文字列変換、IAM トークン
  発行/更新、sslmode、OCC リトライ、シーケンスのタイミング、ロールバックの非対称性)を追加。Full Load
  には失敗テーブルごと・隔離(quarantine)ごとの AI 支援、Validation の不一致チャットと Schema
  Conversion の警告ごとチャットにツールを接続しました。
- **読み取り専用ツールを 6 種追加**(合計 15 種): `get_source_object_detail`、
  `list_unsupported_objects`、`list_failed_full_load_tables`、`get_cdc_status`、
  `list_validation_mismatches`、`get_schema_apply_result` — アシスタントが件数だけでなく、
  ブロックしている具体的なオブジェクト/テーブル名を指し示します。スキーマ/件数/判定のみを扱い、
  行の値や認証情報は決して渡しません(プロパティ 7)。
- **再実装ガイド** — DSQL が変換できないトリガー/ストアドルーチン/スケジュールイベントについて、
  必要時の「AI DBA に再実装方法を聞く」操作が各オブジェクト名を挙げ、種類ごとの経路(アプリケーション
  ロジック、または外部スケジューラ)を提示します。
- **変換チャットの「Use as target DDL」フッター** — AI が提案した DDL ブロック(denylist 検証済み)を
  編集可能なターゲットへそのまま採用 → Apply まで、チャット内で流れを閉じます。
- **リアルタイム Full Load モニターカード**を AI パネルに固定(完了/失敗テーブル + 失敗名 + 秒間行数 +
  ETA) — 他ステップへ移動しても更新され続けます。スキーマ Apply の要約イベント(作成/スキップ/失敗)も
  表示します。
- **「What's next?」ブリーフィング**をヘッダーに追加 — 次にすべきことと最上位リスク(CDC DLQ/ドリフト/
  停止、カットオーバー前に CDC が埋められない standing gap を含む)をツールの裏付けで先回りして案内します。

### Changed

- アシスタント名をどこでも **「AI DBA」** に統一し(ヘッダー・パネル・すべてのチャットスコープ)、
  アクセントのカラーパレットをデザインシステムの単一の情報源に移しました。
- **すべての AI は必要なときだけ、ステップ間で一貫して動作します** — 唯一自動発火していた AI ターンを
  削除し(Generate はチャットを自動で開かず、詳細はバナーからワンクリック)、明示的なクリックなしに
  モデル呼び出しが発生するステップはなくなりました。
- 画面から投入されず到達不能だった Step 2 の承認/却下「AI 提案」レビュー UI を削除しました。AI-DDL の
  経路はチャットの「Use as target DDL」フローです。

### Fixed

- **コスト安全:** セッション途中に Connect 画面で AI Assist をオフにすると、パネルが即座に無効化される
  ようになりました — 入力欄が閉じ、以降どのモデルターンも発火しません。
- **プロパティ 7:** 失敗した Full Load テーブルのエラーメッセージを、新しい
  `list_failed_full_load_tables` AI ツールが中継する前にサニタイズ(`safe_error_message` — ドライバの
  `DETAIL: Failing row contains (...)` 行を除去)するようにし、テーブル単位の失敗が行のカラム値を
  モデルへ漏らすことがないようにしました。
- **入力欄がロックされなくなりました** — ストリーミング応答中に別ステップへ移動しても(ストリーミング
  タイマーを永続パネルに固定)、オブジェクトスコープのチャットを復元した再起動後でも(一般アシスタントへ
  フォールバック)正常です。
- **Query Converter「Test rewrite on target」:** データを変更する CTE を決して実行しません
  (`WITH … (DELETE/INSERT/UPDATE) …` は拒否 — 再テストは EXPLAIN ANALYZE で走るため、ターゲットへの
  書き込みが起こり得ました)。ソースの `search_path` を適用して非修飾名の書き換えが誤って却下されない
  ようにし、注意書き(行集合の同値ではなくコスト/実行可能性のみを証明、提案インデックスは作成されない)を
  添えます。
- Schema Conversion の警告ごとの AI アイコンが、一般的な「このテーブルの変換を説明して」ではなく、
  まさにその警告をチャットの質問として投入するようになりました。

## v0.1.369

### Fixed

- **アプリ再起動で中断された Evaluation が「Starting evaluation… 0%」で無限に回り続ける問題を
  修正しました。** 再起動でステップは ``IN_PROGRESS`` に復元されますが、バックグラウンドジョブは
  生き残らないため、ポーリングに進めるものがありませんでした。ジョブが失われた古い ``IN_PROGRESS``
  ステップを ``NOT_STARTED`` に戻し(「再起動で中断されました — もう一度実行してください」の穏やかな
  案内つき)、スピナーを止めて Run ボタンを復帰させます。Evaluation は読み取り専用なので失われたものは
  ありません。

## v0.1.368

AI アシスタントが、オブジェクト単位の Q&A から**マイグレーションを理解するエージェント型ヘルパー**へ拡張されました。

### Added

- **ツールを使う AI(インプロセスの関数呼び出し。MCP サーバーではありません)。** 一般チャットと
  各オブジェクト/所見チャットが、読み取り専用・機密情報なしのツールを呼び出し、マイグレーションの
  実データから回答します:変換済みテーブル一覧、オブジェクトの変換 DSQL DDL、分類別の評価オブジェクト、
  検証結果、Full Load/CDC 状況、さらに**ターゲット DSQL のライブ読み取り**(存在するテーブル/スキーマ/
  行数)。結果は Markdown の表・コードで描画。ツールはスキーマ/件数/判定のみを返し、行の値や資格情報は
  一切返しません(Property 7)。
- **アクティビティフィード。** 主要な操作がパネルに決定的なタイムラインイベントとして反映されます:
  評価(自動/要確認/非対応の内訳バーの可視化つき)、スキーマ生成+適用、Full Load 開始、検証、Cut over、
  接続テスト、ステップ遷移。折りたたみ時の再オープンタブに未読件数バッジを表示します。
- **接続エラーの AI ヘルプ。** 失敗した接続テストを自動記録し、入力された実際の値に基づいて診断する
  「Ask AI to help fix this」ワンクリックを提供します。
- Evaluation の**所見ごとの AI ガイドアイコン**、ストリーミング返信の**停止ボタン**、入力欄下の**接続モデルチップ**。

### Changed

- **本物のチャット UI:** 広い複数行入力欄(Enter 送信、Shift+Enter 改行。貼り付け用の上限を 1000→4000)、
  全幅の返信、幅を広げたパネル、文字数カウンター、アクティビティチップと分布バーのデザインシステム化
  (`ui/design.py` を単一のソースに)。
- **コンテキストに基づき、一般論にしない。** すべてのチャットが決定的なクロスステップ・コンテキスト
  (source/target の座標・バージョン、マイグレーション種別、評価/スキーマ適用/Full Load/CDC/検証の状態、
  接続モデル)と共通の応答スタイル指示でグラウンディングされます:与えられた事実/ツールから、走査しやすい
  Markdown で答え、教科書的な一般論は避ける。オブジェクト単位のチャットも、拒否せずツールで
  マイグレーション全体の質問に答えられるようになりました。
- **永続化される会話。** AI の会話がブラウザ更新だけでなく、**予期しないアプリ再起動/クラッシュでも**
  維持されます(セッションスナップショットに直近メッセージ上限つきで保存)。「Start over」では従来どおり消去します。

### Fixed

- バックグラウンドのジョブスレッドから post されたアクティビティイベントが、リアルタイムで描画される
  ようになりました(以前は黙って欠落)。UI ループのドレインタイマーで処理。復元されて開いたパネルで
  入力欄が無効のままになる問題も解消。

## v0.1.367

### Changed

- **AI パネルの入力欄を、単一行のフィールドから広い複数行のチャットボックスにしました。** フォローアップは
  貼り付けた DDL/SQL スニペットや数文であることが多いため、入力欄を自動拡張するテキストエリアにしました:
  最初は数行の高さで始まり、入力に応じて広がり、長い貼り付けはボックス内でスクロールするよう上限を設けて
  送信ボタンが画面外へ押し出されないようにしています。Enter で送信し、**Shift+Enter** で改行を挿入します
  (改行の抑制はクライアント側で行うため、単に Enter を押しても余分な空行は残りません)。
- **AI の返信がパネルの全幅を使うようになり、返信ごとに繰り返されていた ✨ アバターアイコンを削除しました。**
  返信ごとのアバター列は横幅を消費してすべての返信を狭めていたため、各返信を全幅のカードで描画するように
  しました。これにより長いガイダンス(およびコードブロック)をより広く読めます。

## v0.1.366

### Changed

- **旧来の画面別 AI チャットドロワーを廃止しました — 常駐パネルが唯一の AI チャット面になりました。** すべての
  画面がアプリ全体のパネルへディープリンクする(v0.1.361/365)ようになり、`ai_chat_drawer.build_chat_drawer`
  へのフォールバックは本番では死にコードだったため、5 画面すべてから削除し、`build_chat_drawer` ダイアログ
  ビルダーを削除しました(そのモジュールにはパネルが再利用する純粋・画面非依存のヘルパー — マークダウンの
  セグメント化、`ChatStreamer` 契約、ガードレール定数 — のみを残します)。以前はドロワーの有無だけで
  ゲートされていた 2 画面(Schema Conversion、Query Converter)は、AI アシスト有効かどうかで明示的に
  ゲートするようになり、AI がオフのセッションでこれら経由でパネルが開くことはありません。ユーザー向けの
  挙動変更はありません(アプリは既にどこでもパネルを使用していました)。

## v0.1.365

### Changed

- **残り 4 つの AI チャット(Schema Conversion、Query Converter、Validation、Full Load)がすべて常駐 AI
  パネルで開くようになり、Evaluation の冒頭バナーを削除し、「1 会話あたり 10 回まで」の上限をなくしました。**
  各画面のオブジェクト/テーブル/トピック別の AI ボタンがアプリ全体のパネルへディープリンク(`open_ai_scope`)
  し、会話が全行程で継続します — パネルが未配線の場合(例: テスト)のみ従来の画面別ドロワーへフォールバック
  するため、既存テストの挙動は変わりません。冗長だった Evaluation の説明段落(「Analyze the source against
  the target … The report can be downloaded.」)は削除しました — ジャーニーヘッダー、「Ready to evaluate」
  カード、そしてレポート自体が既にその内容を伝えています。
- **ガードレールの再設計: 恣意的な会話ターン上限(`MAX_CHAT_TURNS = 10`)を削除しました。** 関連性の
  ガードレールはドメイン限定の system プロンプト(すべてのチャットがこの MySQL→Aurora DSQL マイグレーションに
  固定され、無関係な話題は丁寧に断って本題へ戻す)のみとなり、コストはターン数ではなくコンテキストで
  bound されます: strategist が各リクエストのトランスクリプトを文字数バジェットにトリムするため、会話が
  どれだけ長くてもターンあたりのコストは bounded です。メッセージごとの入力長上限と単一実行中ターンの
  ロックは維持され、返信は advisory・認証情報を含みません(Property 7)。(denied-topics のハードレイヤーで
  ある Amazon Bedrock Guardrails は任意の将来強化策として残します。)

## v0.1.364

### Added

- **AI パネルをヘッダーから開いて「このマイグレーションについて何でも」質問できるようになりました(画面の
  オブジェクトボタンからだけでなく) — マイグレーション限定のガードレール付き。** オブジェクトスコープなしで
  パネルを開くと、現在のステップ(`MigrationContext`)にグラウンディングされた GENERAL アシスタントが有効に
  なり、入力欄をすぐ使えます。その system プロンプトはオブジェクト別チャットと同じガードレールを持ちます:
  MySQL→Aurora DSQL マイグレーション(スキーマ変換、データ移行/CDC、検証、カットオーバー、DSQL の挙動)に
  固定し、無関係な質問は 1 文で丁寧に断って本題へ戻します。認証情報を含まず(Property 7)、ターン/長さの上限
  付き。general streamer は再構築可能なので、ブラウザ更新後も入力欄が使えます(画面別スコープのライブ
  streamer は再構築できず、その画面から開き直すまで無効)。画面ディープリンクは general スコープより優先
  されます。

## v0.1.363

### Changed

- **AI パネルが折りたたまれているとき、右端に見える「展開」タブが表示され、ヘッダーのコントロールが「閉じる」
  ではなく「隠す」として読めるようになりました。** パネルが閉じていて AI が有効な場合、右端に小さな固定の
  `AI` タブが表示され、再度開く方法が明確になります(ヘッダーボタンだけでなく)。パネルが開いている間はこの
  タブは隠れます。ヘッダーの解除コントロールは X ではなく右に折りたたむ chevron(ツールチップ「Hide the AI
  assistant」)です — パネルは隠れるだけで会話は保持され、タブまたはヘッダーボタンで呼び戻せます。

## v0.1.362

### Changed

- **ヘッダーの AI パネルトグルが、単なるアイコンではなくラベル付きの「AI assistant」ボタンになりました。**
  これによりサイドパネルを開閉するボタンであることが明確になります(`auto_awesome` アイコンだけでは何をする
  ものか分かりませんでした)。「Start over」ボタンと同じ体裁で、ツールチップも「Open or close the AI
  assistant panel」と明確になりました。

## v0.1.361

### Added

- **常駐 AI アシスタントパネルがアプリシェルに配線され、Evaluation 画面の AI ガイダンスがこのパネルで
  開くようになりました。** AI 体験刷新の 2 番目の増分: `build_workflow_sidebar` がパネルを 1 度だけ構築し
  (コンテンツ更新をまたいで残る右ドロワー)、いつでも開閉できる常駐の `auto_awesome` **ヘッダートグル**を
  追加し、基準コンテキストチップ(「今どこにいるか」)を表示します。パネルのハンドルは `app.py` に返され、
  画面の AI ボタンとステップごとの `MigrationContext` をパネルへルーティングします。Evaluation の
  オブジェクトごとの「AI ガイダンス」はパネルへディープリンク(`open_scope`)し、会話が全行程で保持されます。
  パネルが未配線の場合(例: テスト)は従来の画面別ドロワーへ丁寧にフォールバックするため、他画面の挙動・
  テストは今回まだ変わりません。Schema Conversion、Query Converter、Validation、Full Load は引き続き
  画面別ドロワーを開き、それらの移行と旧ドロワーの廃止は次の増分です。

## v0.1.360

### Added

- **(内部用、まだユーザー非表示)全行程で常駐する AI アシスタントパネルの基盤。** AI 体験刷新の最初の増分
  (画面ごとに別々に開き毎回リセットされていた 5 つのチャット → 全行程で常駐し会話が保持されるパネル 1 つ):
  セッション基盤の会話モデル(`SessionConnectionState.ai_conversation` の `AiConversation`/`AiScope`/
  `MigrationContext`)と `ui/ai_panel.py` コンポーネント — セッションからレンダリングする Cloudscape 風の
  右ドロワー(そのためトランスクリプトと開閉状態が、開閉・ステップ移動・ブラウザ更新をまたいで保持)、
  返信のストリーミング、`open_scope` による対象ごとのディープリンク(スコープ変更時に区切り線、ストリーマーは
  現在スコープのターンのみでグラウンディングし、全トランスクリプトはスクロールバックとして保持)。認証情報を
  含まない(Property 7)、advisory・決定的優先。まだシェル/画面には配線されておらず(ヘッダートグル・右ドロワー・
  5 画面の移行・旧ドロワーの廃止は後続)、本リリースでのユーザー向け挙動変更はなし。

## v0.1.359

### Changed

- **fresh-clone のデフォルトイメージを `0.1.344` → `0.1.358` に更新しました。** `deploy/cloudformation.yaml`
  の `ContainerImageUri` デフォルトが、再パブリッシュした public イメージ
  (`public.ecr.aws/z0q0i9j0/mysql-dsql-migrator:0.1.358`)を指すようになり、`git clone` してデプロイすると
  古いビルドではなく現在のビルドを取得します。`0.1.358` イメージは 3 つのレジストリ(public `z0q0i9j0`、
  private `us-east-1`、private `ap-northeast-2`)すべてにパブリッシュし、稼働中の Seoul スタック
  (`mysql-dsql-migrator-seoul`)もこのイメージに更新しました。ドリフトガード(app patch − default patch、
  0–20 に収める)は現在 1 です。

## v0.1.358

### Changed

- **Full Load のソース負荷スロットル(v0.1.357)が、実行時に調整できる Settings ノブになり、一時停止状態が
  進捗キャプションに表示されるようになりました。** オプトインの governor を Fargate で実際に使えるように
  する追随対応です(Fargate はコンテナの環境変数がデプロイ時に固定され、アプリは Web UI からのみアクセス
  可能):
  - **Settings タブのノブ。** `full_load_max_source_threads_running` が実行時チューニングノブ(Settings →
    Full Load)になり、オペレーターがブラウザから有効化/調整/無効化できます — Fargate で唯一の設定経路 —
    そして他の Full Load ノブと同様に、次の Full Load 実行 /「Retry failed tables」から適用されます(再
    デプロイ不要)。整数ノブの仕組みに合わせるため、フィールドを `Optional[int]`(未設定=off)から **0 = off**
    の `int`(デフォルト 0)へ変更しました。env キーは変わらず、0/未設定はどちらも「スロットルなし」です。
    範囲は 0–10000。
  - **進捗キャプションのヒント。** governor があるテーブルの読み取りを一時停止している間、Full Load の進捗
    キャプションに「— paused on source load (N table(s): source Threads_running over the configured
    ceiling)」が付きます。これにより、意図的なスロットルがハングと誤認されることがありません。ワーカーが
    pause/resume の遷移を進捗ドレインへ報告し(テーブル名のみ — Property 7)、ドレインがジョブにテーブル単位の
    一時停止リーダー数(`MigrationJob.throttled_tables`、追加・デフォルト値付き)を保持します。この数は既存の
    インメモリのジョブスナップショットに乗り、durable なジョブシグネチャを変えないため、スロットルの振動が
    追加の S3 書き込みを引き起こしません。

## v0.1.357

### Added

- **オプトインの Full Load ソース負荷スロットル(`full_load_max_source_threads_running`、未設定 = OFF)**
  (パフォーマンス/安定性 + マイグレーションツールレビューより。gh-ost `--max-load` 方式)。従来の Full Load は
  静的なリーダー上限(`full_load_table_parallelism` × `full_load_reader_shards` ×
  `full_load_batch_parallelism`、最大 ~128 同時リーダー)でしかソース読み取り負荷を制限できず、健全だが負荷の
  かかった本番ソースに対する先制的(proactive)なバックオフはありませんでした。この上限を設定すると、各リーダーは
  次のページを取得する前に、ソースのグローバル `Threads_running` が上限を超えている間は一時停止(PAUSE)し、値が
  下がると再開します(協調的キャンセルと同じページ間ポイントでポーリングする、Stop に即応するスライス待機 —
  ページ途中では止まりません)。マイグレーション自身のリーダーも `Threads_running` に含まれるため、実質的に
  ソースのアクティブクエリ同時実行数を上限付近に抑え、稼働中のソースを保護します。**一時停止のみ**(ロードを
  失敗させない)、**fail-open**(`SHOW GLOBAL STATUS` の読み取り失敗は「スロットルしない」として扱う →
  ステータス読み取りの失敗がマイグレーションを止めない)、そして指標は TTL キャッシュ(~2 秒)されるため、多数の
  リーダーがあっても追加のステータスクエリの負荷はごくわずかです。デフォルト未設定 → スロットルなし、オーバー
  ヘッドゼロ。重要: アプリケーションの定常状態の `Threads_running` に、マイグレーションに使わせたい余裕を加えた
  値より高く設定してください — 低すぎると読み取りが停止します。一時停止/再開の状態はログに記録されます(停止時は
  WARNING、再開時は INFO)。UI への表示は governor の `on_state_change` フック経由の今後の対応です。設定キー:
  `DSQL_MIGRATOR_FULL_LOAD_MAX_SOURCE_THREADS_RUNNING`。

## v0.1.356

### Changed

- **再開された(append / CDC 併存 / シャード)Full Load が、行数に比例して増える per-batch 再開状態を
  保持しなくなり、代わりにシャードごとのコンパクトな high-water だけを保持します**(パフォーマンス/安定性
  レビューより)。バッチローダーのインプロセス・ソース切断リトライは、*一時的な*再開ジョブ(テーブル/シャード
  リーダーごとに生成、永続化しない)で、リトライ時に既にコミット済みの keyset 範囲をスキップします。
  SKIP_EXISTING パスではこのジョブが 1 行目から渡され、ローダーはバッチごとに `_BatchOutcome` を 1 つ保持し、
  `ChunkState` を 1 つ append していました。そのため十億行の非シャードテーブルは数十万個のオブジェクトを蓄積し
  (× テーブル並列度)、メモリ圧迫ロガーが警告する静かな Fargate OOM の一因となっていました。バッチは keyset
  順に流れる(バッチ `index` が安定した PK 範囲に対応)ため、完了した*連続*プレフィックスはそのインデックスまでの
  全範囲がコミット済みであることを意味します。したがってリトライに必要な再開ポイントは、**シャードごとの**最高
  連続完了バッチインデックス、つまりバッチごとのオブジェクトではなくシャードごとの int 1 つだけです。ローダーは
  (非再開パスが既に行っていたように)outcome をランニング集計に fold し、コンパクトな `_BatchResumeTracker`
  (新規 `MigrationJob.resume_batch_watermark`)を前進させます。スキップしたバッチ数は id リストではなく単一の
  カウンターです。順序が前後した完了は小さなリオーダーバッファが吸収し、FAILED バッチはそのシャードを*シール*
  (frontier を固定しバッファを破棄)して、シャード途中の失敗がメモリを再び増やせないようにします。リトライは
  frontier 以降を冪等に再実行します。再開は従来と同じ対象へ収束し、唯一の挙動変化はギャップ*以降*に完了した
  バッチが個別にスキップされず再開時に再実行される点です(`INSERT ... ON CONFLICT` により冪等)。永続化・UI 表示・
  再起動を跨いで残る**テーブル**単位の durable ジョブは変更されず、新フィールドは additive・デフォルト値付きなので
  既に永続化されたジョブスナップショットもそのままデシリアライズできます。

## v0.1.355

### Changed

- **検証(Validation)の CHECKSUM が、テーブル全体を一度に `SELECT SUM(...)` でスキャンするのではなく、
  keyset PK ページ単位で計算されるようになりました。これにより大規模テーブルでも Aurora DSQL で実際に
  チェックサムを算出できます**(パフォーマンス/安定性レビューより)。テーブル単位のチェックサムは検証パスに
  最後まで残っていた無制限フルスキャンでした(行数比較と PK 突合(reconcile)は既に keyset ページング済み)。
  大きなテーブルに対する単一の `SELECT SUM(md5-prefix) FROM table` は DSQL のハードなトランザクション
  ~300 秒制限を超えるため、チェックサムが完了せず、大規模テーブルの CHECKSUM モード検証は事実上不可能でした。
  そこで行単位のチェックサムトークンを切り出し(`_mysql_row_token` / `_pg_row_token` — テーブル全体の
  チェックサム・行差分サンプル・新しいページビルダーが共有し、互いにずれないようにした)、単一列 PK の場合は
  両エンジンが `WHERE pk > :last ORDER BY pk LIMIT N` のページごとにトークンを合算し、ページ単位の部分和を
  Python 側で累積します。トークンは行単位で `SUM` は順序非依存であり、単一列 PK が行を互いに重ならず漏れなく
  覆うページに分割するため、累積合計は全体テーブルのチェックサムと厳密に一致しつつ、各ステートメントは 300 秒
  制限を十分に下回り、メモリは 1 ページに固定されます。DSQL 側は v0.1.353 の再接続プロキシと連携します
  (~1 時間の接続寿命制限に達したページは最後の PK から再実行)。MySQL 側も同様にページングし、両エンジンが同じ方式
  (整数の合計を返す)で累積するため(ページングした側と全体スキャンした側を突き合わせることがない)、制限のない単一の
  `SUM` ステートメントは実行されません。ソース側のページングは検証がテーブルごとに既に開いている
  `START TRANSACTION WITH CONSISTENT SNAPSHOT` の中で行われるため、ページングしてもソースチェックサムが見る
  スナップショットは変わりません。複合/欠落 PK は全体テーブルの単一スキャンフォールバックを維持します(複合 PK の
  `COUNT(*)` と同様に文書化された残存事項であり、MySQL にはステートメント制限がないためフォールバックは安全)。

## v0.1.354

### Changed

- **Full Load のリーダーシャーディングが、単一整数 PK だけでなく、先頭列が整数の複合 PK テーブルも
  並列化するようになりました**(マイグレーションツールのアーキテクチャレビューより。敵対的な設計・
  検証を経て範囲を確定)。従来は単一整数 PK のみ range シャーディング可能で、例えば `(tenant_id, id)`
  複合 PK の大規模テーブルは単一スレッドでロードされ、数十億行スケール方針と矛盾していました。
  `shardable_int_pk` を `shardable_leading_int_pk` に一般化:先頭 PK 列が整数なら単一・複合の両方で
  その先頭列でシャーディングし、`keyset_stream` は複合キーにも先頭列の範囲境界(`>= :lo AND < :hi`)を
  適用します(既存の 5.7 安全な字句順 disjunction カーソルと AND。カーソルは変更なし)。正しさは証明
  可能で、敵対的に検証済み:整数列は collation を持たないため MIN/MAX 算術境界が MySQL の数値順で
  厳密増加し、K 個のシャード範囲は互いに素かつ全体を被覆します。境界は先頭値のみに適用されるため、
  同じ先頭値の行はすべて 1 つのシャードに co-locate します(複合キーがシャード間で分割されない)。
  境界計算はスキャン不要のまま(先頭列の `MIN`/`MAX` 1 回)。非整数の先頭列(文字列/UUID/decimal/
  時刻/binary)は意図的に単一リーダーのまま:これらの順序は collation 依存で(大文字小文字/アクセント
  無視の collation はバイト順 ≠ ソート順。設計検証で文字列/タイムスタンプの境界方式に実際の
  overlap/gap/クラッシュの危険を発見)、単一リーダーのフォールバックは常に正しい(並列にならないだけ)。
  単一整数 PK の動作は不変。

## v0.1.353

### Fixed

- **検証(Validation)が、ターゲット DSQL 接続が寿命切れになると再接続して再開するようになり、テーブルを
  恒久的に error として扱いカットオーバーをブロックしなくなりました**(パフォーマンス/安定性レビューで
  発見)。Aurora DSQL は最大接続継続時間(約1時間)で接続を強制切断します。検証は比較単位ごとにターゲット
  接続を1つ開き(並列パスはテーブルごと、直列パスは全体で1つ)、その単位の count + checksum + keyset PK
  reconcile + orphan 読み取り全体で再利用し、再接続がありませんでした。そのため検証が約1時間を超えると
  (数十億行テーブル1つの keyset count/reconcile、または直列モードの複数テーブル実行)接続ドロップに
  当たってそのテーブルが error として記録され、reconcile は再接続なしで再起動するため、そのテーブルは
  二度と通過できず、カットオーバーゲートをブロックしていました。これは write パスで既に堅牢化済みの
  老朽接続クラス(`schema_applier._run_ddls_reconnecting`、バッチローダーのプール、v0.1.344)と同じで、
  検証 read パスに欠けていたものです。今後はターゲット接続を透過的な再接続プロキシで包みます:接続レベルの
  一時エラー(SQLSTATE class 08 / no-SQLSTATE、`is_transient_connection_error`)で死んだ接続を破棄して
  再接続し(短命の IAM トークンを再発行、回数制限付きリトライ + 短いバックオフ)、実行中の文を再実行します。
  すべてのターゲット読み取りは読み取り専用/冪等で、keyset ページャは自身の `WHERE pk > :last` 境界を
  持つため、ページ途中でドロップしても再スキャンではなく最後の PK から再開します。実際のクエリ/制約エラーは
  そのまま伝播します。

### Changed

- **data_migration パッケージのレイアウトを一貫かつ正直に整理(動作変更なし)、アーキテクチャ
  レビューの反映。** このパッケージはハイブリッド(CDC は `_cdc_*` のフィーチャスライス、残りは
  レイヤ)で、2つの名前が誤解を招いていました。一貫した正直な規約へ改名:
  `ui/data_migration/_engine.py` → **`_full_load_engine.py`**(Full Load バックエンドエンジン。
  `_full_load_ui.py` と対称)、`ui/data_migration/_status.py` → **`_cdc_status.py`**(ほぼ全て
  CDC なのに generic 名がそれを隠していた)。すべての importer(src+テスト)を更新;private
  サブモジュールのため re-export シムなし。意図したレイアウトをパッケージ `__init__` docstring に
  文書化 — CDC はより大きなサブシステムなので正当に多くのファイルにまたがり
  (`_cdc_ui`/`_cdc_monitoring`/`_cdc_state`/`_cdc_status` + `core/cdc*`)、Full Load はタイトな
  パイプライン(`_full_load_engine`/`_full_load_ui` + `core/exporter`/`batched_import`)、
  `_models`/`_state` は Full Load → CDC の watermark ハンドオフで結合された共有レイヤ — つまり
  ファイル数は強制的な対称性ではなく本質的な複雑さに従います。`full_load_error_*` リーダーと
  `_current_job` は意図的に `_cdc_status` から移動しませんでした:FL/CDC のエラーログビューが
  `is_cdc_error_record` を共有するため(移動すると凝集が壊れ、CDC 述語が FL モジュールへ引き込まれる)、
  また `_current_job` の主な利用者は `_cdc_status` 自身だからです — 代わりにモジュール docstring が
  この範囲を正直に明示します。

## v0.1.351

### Changed

- **保守性リファクタリング(動作変更なし)、リファクタリング機会バックログの反映。**
  `ui/data_migration/_cdc_ui.py`(5415 → 3695行)を2ステップで3モジュールに分割: (1) 純粋な
  CDC 状態/フェーズ述語(`cdc_streaming_started`、`cdc_pipeline_live`、`cdc_monitoring_visible`、
  `cdc_teardown_badge`、`cdc_infra_deploy_in_flight`、`_cdc_is_streaming`、
  `_CDC_POLL_INTERVAL_SECONDS`)→ 新 `_cdc_state.py`;続いて (2) 約1600行のストリーミング後の
  モニタリング/DLQ/ステータスのレンダーパネル(`_render_migration_table_status`、
  `_render_cdc_live_monitoring`、`_render_cdc_dlq_panel` + サブパネル、スキーマドリフトバナー、
  `lob_exclusion_lock`、CDC ハンドリングパネル等)→ 新 `_cdc_monitoring.py`(述語は `_cdc_ui` では
  なく `_cdc_state` から import)。述語の分割を先に行う必要がありました — そうすることで
  `_cdc_ui` ↔ `_cdc_monitoring` の循環 import を生む back-edge が解消されます。`_cdc_ui.py` が
  移動したすべての名前を re-export するため、すべての利用側/テストの import はそのまま解決します。
  全体を通して単方向(`_cdc_state` → `_status`;`_cdc_monitoring` →
  `_cdc_state`/`_models`/`_status`/`core`/`ui`)。動作変更なし。

## v0.1.350

### Changed

- **保守性リファクタリング(動作変更なし)、リファクタリング機会バックログの反映。**
  `ui/data_migration/__init__.py`(5386 → 3384行)から、Full Load レンダークラスターを新しい兄弟
  モジュール `ui/data_migration/_full_load_ui.py` へ分離 — watermark・load-status レンダラー、
  約830行の `_render_full_load_step`、セル/ツールチップフォーマッター、quarantine ヘルパー、
  progress/completeness/error-log レンダラー(および小さな `format_selected_workloads` 見出し)。
  既存の `_cdc_ui.py` 分割方式に倣い、パッケージ `__init__` の末尾で re-export するため、`dm.<name>`
  とすべての利用側/テストの import はそのまま解決します。単方向(新モジュールは `_engine`/`_models`/
  `_status`/`_cdc_ui` + 共有 `core`/`ui` のみ import、`__init__` への逆参照なし)。移動した probe が
  新しい名前空間で `DsqlConnector`/`tables_with_rows`/`target_primary_keys` を参照するため、テスト
  1件の monkeypatch 対象を新モジュールへ変更しました。動作変更なし。

## v0.1.349

### Changed

- **保守性リファクタリング(動作変更なし)、リファクタリング機会バックログの反映。**
  `ui/schema_conversion.py`(5077 → 3977行)から、NiceGUI 非依存のスキーマ適用エンジンを新モジュール
  `ui/schema_conversion_apply.py` へ分離: 適用コントラクト(`ApplyMode`/`ApplyObject`/`SchemaApplier`
  プロトコル)、OCC リトライのオーケストレーション(`run_schema_apply` +
  `build_apply_objects`/複合・恒等変換ファミリ)、AI 支援の変換ユニットビルダー、
  `split_sql_statements`、および `DsqlSchemaApplier` アダプタ + `default_applier_factory`。これは
  NiceGUI 依存のない純粋なドメイン/適用ロジック(ファイル中で最も単体テストされている部分)で、
  画面ビルダーとレンダーヘルパーは残ります。単方向(新モジュールは stdlib + `core.*` +
  `ui.ai_assist` のみ import、逆参照なし)。`schema_conversion.py` が移動したすべての名前を
  re-export するため、すべての利用側/テストの import はそのまま解決します。動作変更なし。

## v0.1.348

### Changed

- **保守性リファクタリング(動作変更なし)、リファクタリング機会レビューの反映。**
  `core/cdc_deployer.py`(2196 → 1450行)から、状態を持つ AWS/CloudFormation ラッパーを
  新モジュール `core/cdc_stack_deployer.py` へ分離: `CdcStackDeployer` クラス、その
  `CdcStackDiscovery`/`CdcDeployError` データ型、`build_cdc_stack_deployer` ファクトリ、および
  それらが使う `_stack_absent_error`/`_parse_unsupported_azs`(+`_UNSUPPORTED_AZ_RE`)ヘルパー。
  `run_cdc_*` デプロイのオーケストレーション(`_StageDriver`、ステージシーダー、
  `_wait_stack_settles`、コネクタログ診断)は `cdc_deployer.py` に残り、ラッパーを単方向に
  依存します(新モジュールはオーケストレーションを一切 import しません)。移動したすべての名前を
  `cdc_deployer.py` が re-export するため、すべての UI/テストの import
  (`from dsql_migrator.core.cdc_deployer import CdcStackDeployer`、`build_cdc_stack_deployer`
  など)はそのまま解決します。動作変更なし。

## v0.1.347

### Changed

- **保守性リファクタリング(動作変更なし)、リファクタリング機会レビューの反映。**
  `ui/workflow.py`(2213 → 1703行)から Start-over 確認ダイアログと CDC-teardown/lifecycle
  バナー UI を新モジュール `ui/start_over.py` へ分離: `_start_over_cdc_warning`、
  `_open_start_over_dialog`、`_cdc_teardown_banner_copy`、`_render_cdc_teardown_banner`
  (およびそれらが使う `_TEARDOWN_BANNER_POLL_SECONDS` 定数)。これらは自己完結的な
  teardown-safety UI の関心事で、各関数が NiceGUI `ui` モジュールとコールバックを明示的な
  引数として受け取るため、新モジュールは `workflow.py` への逆依存を持ちません(単方向で
  `build_workflow_sidebar` が import)。`workflow.py` がこれらを re-export するので、
  `from dsql_migrator.ui.workflow import _start_over_cdc_warning`(テストで使用)はそのまま
  解決します。`_render_reconnect_banner` は core の notice ヘルパーに依存するため意図的に
  残しました。動作変更なし。

## v0.1.346

### Changed

- **保守性リファクタリング(動作変更なし)、リファクタリング機会レビューの反映。** 安全で
  動作を保存する構造変更2件:
  - `core/validator.py`(2066 → 1528行)から純粋なクロスエンジン SQL ビルダーを新モジュール
    `core/validation_sql.py` へ分離 — checksum/PK-token/keyset-page ビルダー、`_checksum_kind`・
    quoting ヘルパー、`build_orphan_count_sql`、`integer_pk_column`/`single_pk_column`。これらは
    接続/スレッド/実行状態に触れない純粋な `TableDef`/`ColumnDef` → SQL 関数で、最も独立して
    テストされるロジックを見つけやすくします。`validator.py` がこれらを re-export するため、
    `from dsql_migrator.core.validator import build_mysql_checksum_sql` などすべての利用側/テスト
    の import はそのまま解決します。
  - 2つの遅延 S3 クライアントビルダー(`JobStore._s3`、`SessionStateStore._s3`)が、
    `boto3.Session(profile) or boto3.Session()` の選択を再実装する代わりに、共有の
    `aws_session.build_session` ファクトリ経由で構築するようになりました。他のすべての AWS
    クライアントと同じ単一の認証情報コンテキストを共有します。動作は同一です。

## v0.1.345

### Changed

- **既定の `ContainerImageUri` が、再パブリッシュしたばかりの `0.1.344` ECR Public イメージを
  指すようになりました**(以前は `0.1.338`)。`0.1.344` イメージを3つのレジストリ(ECR Public
  `z0q0i9j0`、およびプライベートの us-east-1 / ap-northeast-2 リポジトリ)すべてに再パブリッシュ
  したため、新規 `git clone` デプロイは、ロード後インデックス作成の修正と Validation レビューの
  修正(0.1.340–0.1.344)が組み込まれた最新ビルドを取得します(従来の `0.1.338` 既定値ではなく)。
  パッチごとの再パブリッシュは不要で(ドリフトガードは数パッチの遅れを許容)、今回は動作修正の
  まとまりの後に既定値を更新するものです。

## v0.1.344

### Fixed

- **ロード後のインデックス作成が、寿命切れ/切断された DSQL 接続から復旧するようになり、残りの
  インデックスをすべて誤って失敗と報告しなくなりました**(接続 / UI 配線レビューで発見)。
  大規模テーブルの Full Load は Aurora DSQL の最大接続継続時間(約60分)を超えることがあり、
  その後 DSQL はプールの接続を SQLSTATE なしで強制切断します。`_create_indexes` は
  `CREATE INDEX ASYNC` ループ全体で接続を1つだけ lease し、各 DDL を既定の述語(SQLSTATE 40001
  のみ)の OCC リトライで包んでいたため、ループ途中の接続ドロップは (1) リトライされず初回試行で
  そのまま伝播し、(2) per-index ハンドラがそれを飲み込んだうえで残りのすべての DDL に対して
  **同じ死んだ接続を再利用し続け**ました。その結果、データは完全で再接続すれば作成できたはずの
  インデックスであっても、そのテーブルの二次インデックスがすべて失敗と報告されました(データ損失は
  ないが、運用者が手動でインデックスを再作成する必要があった)。今後はループがリトライ単位の**内側**で
  毎回新しい接続を lease し、一時的な接続ドロップをリトライ対象として扱います
  (`retryable=_is_retryable_load_error`) — データ経路(`_execute_insert`)と同一 —
  ので、切断/老朽化した接続は破棄され、インデックスは新しい接続で作成されます。本当に不正な
  インデックス DDL(例: DSQL の24インデックス上限)は従来どおり隔離・表面化されます。

## v0.1.343

### Fixed

- **検証(Validation)が、値比較しなかった列を開示するようになり、docstring の過大主張を
  修正しました**(Validation レビューで発見)。FLOAT/DOUBLE・JSON 列にはバイト同一のクロス
  エンジンのテキスト形式がないため CHECKSUM はこれらを除外します。したがって**非キー**の
  float/double/json 値だけに限定された差異は、どのモードでも検出されません(インプレースの値編集は
  行数を変えず、reconcile は主キーの存在のみ比較)。従来の docstring は CHECKSUM 一致が
  「データそのものが等しい」ことを意味し、float の等価性が「行数比較と reconciliation でカバー
  される」(非キー列では誤り)と主張し、運用者への開示もありませんでした。今後はテーブルごとに
  除外列を記録し(`TableValidationResult.checksum_excluded_columns`)、テキストレポートと
  カットオーバー準備パネルに表示するので、「Data identical」の結果は「これらを除く全列を値比較
  した」と読めます。除外自体は変更ありません(健全なバイト同一のクロスエンジン float/JSON 比較は
  存在しません)。

## v0.1.342

### Fixed

- **検証(Validation)の CHECKSUM が、Schema-Conversion のターゲット型リマップを誤不一致にせず
  尊重するようになりました**(Validation レビューで発見)。列ごとのチェックサムのレンダリングが
  ソース型基準だったため、ツール自身が推奨する非既定のリマップ(例: 0/1 以外の値のため
  `TINYINT(1)` を `smallint` のまま維持)を適用した後は、ソースが `'true'/'false'`、`smallint`
  ターゲットが `'0'/'1'` としてレンダリングされ、**正しく移行された列の全行が CHECKSUM モードで
  false MISMATCH** していました(カットオーバーを妨げうる誤警告)。今後は Validator が
  Schema-Conversion の結果から適用済みターゲット型(コンバーター語彙)を解決し、値が実際に格納
  された形で各列をレンダリングします。適用型が不明な場合(再接続後など)はソース由来のマッピングに
  フォールバックします。空間/BIT のソースベース処理は変更ありません。

## v0.1.341

### Fixed

- **検証(Validation)が非常に大きなターゲットテーブルでも動作するようになりました — ターゲット
  行数を単一の `COUNT(*)` ではなく bounded な方法で数えます**(Validation レビューで発見)。
  Aurora DSQL には 300 秒のハードなトランザクション制限がありますが、検証はテーブルごとに
  (すべてのモードで)`SELECT COUNT(*)` を 1 回 — 単一トランザクションの全表スキャン — 実行して
  いたため、数分ぶんの行を超えると `transaction age limit of 300s exceeded` で失敗し、大きな
  テーブルは MATCH になり得ませんでした。UUID/`varchar` PK(Aurora DSQL の推奨形状)では特に
  深刻で、keyset reconcile もスキップされるため確認する経路が皆無でした。今後はターゲット count を、
  整数 PK なら keyset reconcile が既にストリーミングした正確な総数から再利用し、**任意の単一列 PK**
  (int/uuid/varchar/binary)なら直接 keyset ページングします(各ページは 300 秒未満の bounded な
  文、メモリは 1 ページ)。複合/欠落 PK は引き続き `COUNT(*)`(文書化された残存ギャップ)。ソース
  count は変更なし(watermark スナップショット/ライブ)。注: CHECKSUM モードの全表チェックサム
  スキャンは別の未解決の残存項目(フォローアップ)で、既定の ROW_COUNT+reconcile 経路は完全に
  bounded になりましたが、CHECKSUM モードは非常に大きなテーブルでまだタイムアウトし得ます。

## v0.1.340

### Fixed

- **検証(Validation)が CHECKSUM モードで nullable boolean(`TINYINT(1)`)列の NULL を
  誤って扱わなくなりました**(Validation レビューで発見)。MySQL 側のチェックサムが NULL の
  boolean を `'true'` としてレンダリングしていました(`NULL = 0` は UNKNOWN なので `CASE` が
  `ELSE` に落ちる)が、ターゲットは NULL の boolean を SQL NULL(共有の `~N` センチネル)として
  レンダリングします。このため (a) 正しく移行された NULL→NULL 行を **false MISMATCH**(正しい
  データへの誤警告でクリーンなカットオーバーを妨げうる)し、(b) ソース NULL 対ターゲット TRUE の
  行を **false MATCH**(実際の値破損を隠蔽 — CHECKSUM モードが存在するまさにそのケースの健全性の
  穴)していました。今後は MySQL レンダーが NULL の boolean に SQL NULL を返し(`IS NULL` ガード)、
  他のすべての型と同じセンチネルに流れて両エンジンが一致します。

## v0.1.339

### Changed

- **アプリのコンテナイメージを `0.1.338` で private ECR(us-east-1 および ap-northeast-2)と
  ECR Public に再パブリッシュし、CloudFormation `ContainerImageUri` のデフォルトを
  `0.1.338` に更新しました**(以前は `0.1.334`)。これにより新規 `git clone` デプロイは、
  4 リリース遅れのデフォルトではなく v0.1.335–338 の修正(スキーマ変換の警告 + bytea-in-key、
  ZEROFILL チェックサム、`BIT(1)`/`BIT(64)` CDC シンク)を含むイメージを pull します。
  アプリケーションのコード変更はありません。

## v0.1.338

### Fixed

- **CDC が 2^63 以上の `BIT(64)` 値を破損しなくなりました**(`BIT(1)` 修正でそれらの行が
  複製されるようになった直後、厄介なスキーマ CDC E2E で発見)。シンクの `bitsToLong` が
  Debezium のリトルエンディアン `Bits` バイトを**符号付き** `long` に累積していたため、
  `BIT(64)` 値が 2^63 以上だと負にラップ(`2^64-1` → `-1`)し、Full Load が正しい符号なし
  値を格納する一方で `numeric(20,0)` 列に `-1` が入っていました — 静かな CDC 値破損。
  今後は `BigInteger` に累積し、`BIT(≤63)`(整数列)は `Long`、`Long.MAX_VALUE` を超える
  `BIT(64)`(numeric 列)は `BigDecimal` を返します。DSQL シンクプラグインを再ビルド
  (`PLUGIN_VERSION` v32→v33)。

## v0.1.337

### Fixed

- **`BIT(1)` 列を持つテーブルの行が CDC で丸ごと失われなくなりました**(実クラスターに
  対する厄介なスキーマ CDC E2E で発見)。Debezium は MySQL `BIT(1)` を(論理スキーマ名の
  ない)素の Kafka boolean としてシリアライズしますが、スキーマコンバーターは `BIT(n)` を
  DSQL 整数(smallint)にマップするため、シンクが boolean を smallint 列にバインドしようとして
  当該テーブルの**すべて**の変更イベントを DLQ に隔離していました(`SQLSTATE 42804 column
  "b1" is of type smallint but expression is of type boolean`)— 静かな CDC データ損失。
  今後は `DsqlSinkTask` が、対象列が整数型のとき(`ParameterMetaData` で判定)boolean バインドを
  `0`/`1` に強制変換します(既存の `TINYINT(1)`→boolean 変換の対称)。Full Load と CDC が
  一致します。DSQL シンクプラグインを再ビルド(`PLUGIN_VERSION` v31→v32)。新プラグイン反映には
  CDC インフラの Delete+Deploy(または新規デプロイ)が必要です。

## v0.1.336

### Fixed

- **検証(Validation)が MySQL `INT ZEROFILL` 列を誤って不一致(false-mismatch)と
  判定しなくなりました。** 列ごとの CHECKSUM がソースの ZEROFILL 整数を
  `CAST(col AS CHAR)` でレンダリングし ZEROFILL の表示パディング(例: `00042`)が
  付いていましたが、移行先は素の整数(`42`)を保持するため、正しく移行された
  ZEROFILL 列がデータ不一致として報告されていました。今後はソース側を素の数値
  (`col + 0`、表示属性を除去)でレンダリングし、移行先と一致します。実際の Aurora
  DSQL クラスターに対する厄介なスキーマ変換 E2E で発見。

## v0.1.335

_コンバーターの出力を実際の Aurora DSQL クラスターに、包括的な「厄介なスキーマ」
(BINARY/VARBINARY/空間キー、PK なし、複合/8 列超/255 列超、予約語・Unicode・63 バイト超の
識別子、CHECK、生成列、式インデックス、コメント、パーティション、照合順序)で適用して
発見したスキーマ変換の忠実性修正。_

### Fixed

- **キーに使われた `bytea` 列を、黙って通さず明確に警告するようになりました。** DSQL は
  どのキーでも `bytea` 列を拒否します(「datatype bytea is not supported in a key」、実機確認)。
  BINARY/VARBINARY の主キー(→ `bytea`)は `CREATE TABLE` を失敗させ、`bytea`(または geometry)
  列の二次/空間インデックスはロード後の `CREATE INDEX ASYNC` を失敗させますが、コンバーターは
  それをそのまま出力し、唯一出していた注記(1 KiB キーサイズ推奨)は「The DDL itself applies
  fine」と誤って断言していました。今後は `bytea` **主キー**を UNSUPPORTED として報告し
  (text/uuid/hash に置き換えて移行)、`bytea` **二次インデックス**は失敗する文を出す代わりに
  **スキップ**して報告し、空間インデックスの注記は geometry 列の SPATIAL インデックスが作成不可・
  未発行であることを正確に伝え、誤解を招くキーサイズ注記は `bytea` キーでは抑制します。
- **主キーのないテーブルを正確に説明します。** Aurora DSQL は実際には主キーのない
  `CREATE TABLE` を**受け入れます**(実機確認)。そのため警告は DSQL が主キーを「必須」と
  するとは述べず、本当の阻害要因を説明します — 本ツールの Full Load は主キー keyset で
  行を読み、CDC は主キーで複製するため、PK のないテーブルは移行できません(引き続き
  UNSUPPORTED、まず主キーを追加)。

### Added

- **スキーマ変換が、これまで黙って失われていた 4 点を警告するようになりました。** 変換画面が
  きれいに見えたまま何かを静かに失うことがなくなります:
  - **63 バイト超・衝突する識別子** — MySQL は 64 文字の名前を許可しますが、PostgreSQL・DSQL は
    63 バイトに切り詰めます。先頭 63 バイトが同じ 2 つの列名は衝突し、`CREATE TABLE` が拒否
    されます(「column specified more than once」) — UNSUPPORTED として報告。切り詰められるだけの
    単一の 63 バイト超の名前は推奨(recommendation)。
  - **ソースの CHECK 制約** — DSQL は CHECK をサポートしますが、コンバーターは任意の MySQL
    CHECK 式を再発行しないため、変換画面では注記なしにドロップされていました(Evaluation のみ表示)。
    今後は変換画面でも警告。
  - **関数/式インデックス**(`KEY ((LOWER(email)))`) — リフレクションは通常の列キー部分のみ
    保持するため、全て式のインデックスは注記なしに丸ごとドロップされていました。今後は警告
    (ロード後に DSQL の式インデックスとして再作成)。
  - **テーブル/列の COMMENT** — ソースから取得し、ドロップされることを報告(表示上のもの。
    必要なら `COMMENT ON` で再追加)。

## v0.1.334

_複数の CDC レビュー修正を 1 つのパッチにまとめています（ECR Public イメージはこのバッチに対して一度再公開）。_

### 修正 (Fixed)

- **通常の CDC ポイズン行が誤って「source schema change detected」バナーを表示していました。**
  `classify_schema_drift` はすべての class-22 SQLSTATE（`22001` 文字列超過、`22003` 数値範囲外、`22007` 不正な
  datetime、`22P02` 不正なテキスト）を `TYPE_CHANGE` ドリフトにマッピングしていましたが、これらはソース DDL 変更なしに
  通常の不正データが発生させる値単位（per-value）の拒否です。そのため 1 つの超過/範囲外の隔離行が「ソースが列の型を変更
  した」と報告され、実際の問題ではないスキーマ調整へオペレーターを誘導していました。ドリフト分類は 3 つの構造的
  （structural）SQLSTATE（行の列セット / 列の宣言型で決まり、ソース DDL 変更が生じさせる）に限定されました:
  `42703` → ADD COLUMN、`23502` → DROP COLUMN、`42804`（datatype_mismatch）→ TYPE CHANGE。class-22 の値エラーは
  通常の隔離のままです（DLQ 深さには引き続き計上、ドリフトとしては表示しない）。

- **すべての CDC ステータスポーリングが CloudWatch メトリックのディメンションを約 5 回再探索し、約 5 秒ごとに `ListMetrics` を再ページングしていました。**
  `applied_ops_by_table`（op メトリック 3 つ）と `replication_lag_by_table`/`replication_lag_series`（同じ
  `ReplicationLagMs` メトリックを 2 回）が、ポーリングごとにそれぞれ bounded な `ListMetrics` ページネーションを
  実行していました — 新しいテーブルが放出を開始したときだけ変わるデータに対して tick あたり 5 回の探索で、CloudWatch の
  コスト/レイテンシがポーリング速度に比例して増加し、スロットリング（モニターの空白化）のリスクがありました。
  `_list_metric_dimensions` は `(stack, metric)` ごとに短い TTL でメモ化されるようになり、ポーリング内のパスと
  ポーリング間の再探索をウィンドウあたりメトリックごとに 1 回のページネーションに削減します。ライブの `GetMetricData`
  データ読み取りはキャッシュされないため、数値は最新のままです。

- **遅延/ヘッドレス attach 時に DLQ ビューが既存の隔離を取りこぼしていました。** 最初の CloudWatch DLQ 読み取りが
  直近 1 時間しか遡らなかったため、オペレーターが UI を開く前にそれより長く dead-letter し続けていた CDC 実行
  （例: ヘッドレスの `run_e2e_migration.py` ストリーム）は、以前の隔離を静かに省略し — カーソルが前進すると二度と
  取得できませんでした。最初の読み取りの遡り期間を広げ（`_DLQ_INITIAL_LOOKBACK_SECONDS`）、現実的な late-attach の
  バックログを捕捉するようにしました。以降のポーリングは引き続きカーソルから増分読み取りします（各読み取りは `limit`
  で上限があるため、毎ポーリングで履歴を再スキャンしません）。

- **「Start CDC」クリックが UI イベントループ上でブロッキングな AWS/ファイル処理を実行し、Fargate の全ブラウザセッションをフリーズさせていました。**
  Start-CDC の確認ハンドラが、デプロイロールの `AssumeRole`（deployer ビルド）、STS `GetCallerIdentity`、約 50 KiB の
  テンプレート読み取り、config ロードを、全セッションを担う単一の asyncio ループ上で同期的に実行していたため、クリックが
  ラウンドトリップの間すべてのセッションを停止させていました（STS スロットリング時はさらに長く）。これらの設定はすべて
  投入されたバックグラウンドジョブ本体（ワーカースレッド）で実行されるようになり、兄弟のインフラデプロイ経路と同じに
  なりました。イベントループは純粋な params の構築とジョブ投入のみを行います。

- **CDC モニターが約 5 秒のポーリングごとに（上限のない）DLQ エラーログ全体を 4〜5 回再スキャンしていました。**
  深さバッジ、テーブル別チップ、ドリフトバナー、レコード一覧がそれぞれ `cdc_dlq_records` を呼び出し、append-only の
  エラーログ全体をコピーしたうえでレコードごとの CDC/Full-Load 判定を再実行していました — tick あたり 4〜5 回繰り返される
  O(records) の処理で、ログが最も大きくなるドリフト多発時に無制限に増加していました（プロジェクトの bounded-work 方針の
  正反対）。`cdc_dlq_records` はログの append-only レコード数（新しい O(1) の `ErrorLogStore.count`）でメモ化される
  ようになり、新しいレコードが実際に到着したときだけコピー+フィルタを実行します。数が変わらなければキャッシュされた
  ビューを返し、リセットは数を 0 に落としてキャッシュを無効化します。

- **コネクタ CREATE_FAILED のロールバックが、診断された原因ではなく不透明なメッセージを表面化していました。**
  コネクタ失敗時にスタックがロールバックし、コネクタパスの待機が（実名で診断する）コネクタ別 RUNNING 待機に到達する前に
  例外を送出します — したがってその待機自体のロールバック診断が原因を表面化する唯一の機会です。ところが合成された
  `"<src> + <sink>"` という擬似名が渡され、どの CloudWatch ログストリームにもマッチせず（`connector_log_tail` は
  ストリームを部分一致で照合）、worker-log 診断がこの主要な失敗経路で常に死んでいたため、オペレーターは不透明な
  「Stack operation ended in 'UPDATE_ROLLBACK_COMPLETE'」だけを受け取っていました。待機は実際のコネクタ名のリストを
  受け取り、それぞれの worker log をスキャンするようになったので、既知の失敗（ソース到達不可、アクセス拒否、
  パーティションクォータ枯渇、プラグインのパッケージング不具合）が実行可能なガイダンスとして表面化します。

- **CDC が MySQL `TIME(1–6)` 値のサブ秒精度を失っていました（Full Load ↔ CDC の不一致）。**
  シンクの `DebeziumTypeConverter.microsToTime` は値を `java.sql.Time.valueOf(LocalTime)` で構築していましたが、
  `java.sql.Time` は時/分/秒しか保持しません — JDK の契約上サブ秒フィールドを破棄します — そのため CDC で適用された
  小数 `TIME` は切り捨てられて格納され（ソース `12:34:56.789012` → `12:34:56`）、一方 Full Load 経路（Python
  `datetime.time(microsecond=…)`）はマイクロ秒を保持していました。2 つの書き込み経路が食い違い、小数 `TIME` の行ごとに
  Validation が不一致を検出していました。コンバータは `java.time.LocalTime` を返すようになり、pgjdbc がそれを
  `time`/`time(n)` カラムに完全なマイクロ秒精度でバインドします（タイムゾーン非依存）。DSQL シンク jar を再ビルドし、
  コネクタプラグインの `PLUGIN_VERSION` を `v31` に更新します（`PLUGIN_VERSION` の更新は CDC インフラの
  Delete + Deploy で反映されます）。

- **CDC のコスト見積もりが MSK Connect を約 3 倍過小評価していました。** `estimate_cdc_hourly_cost` が
  「コネクタ 2 個 × 1 MCU」（$0.22/hr）の固定値を仮定していましたが、デフォルトは 2（ソース）+ 4（シンク）= 6 MCU を
  デプロイするため、MSK Connect を約 3 倍、時間あたり全体を約 30〜40% 過小評価していました — ツールのコスト意識原則の
  正反対です。MSK Connect の構成要素は実際のソース + シンクの MCU 数 × MCU あたり単価から算出されるようになり、実際の
  デプロイ（およびシンクのリサイズ）を反映します。

- **CDC のデッドレター注記がデザインシステムの notice ではなく loose red text で描画されていました。** 「シンクが
  停止している間は 0 件が想定される」（停止したシンクは隔離すべきレコードに到達しないため、0 の深さは何も失われていない
  証拠ではない）という注記が素の `text-red-700` ラベルでしたが、`render_notice(tone="warning", …)` を使うようになり、
  ボックス + 琥珀色の枠 + 先頭アイコンが重大度を伝えます（デザインシステム準拠）。

- **CDC デプロイロールのセッションが認証情報を自動更新するようになり、長時間のデプロイが途中で期限切れにならなくなりました（H5 の根本予防）。**
  `build_assumed_role_session` は静的な 1 時間の `sts:AssumeRole` 認証情報を返していましたが、デプロイヤは 1 時間を
  超えうる操作全体（コネクタの RUNNING 待ちは各最大 45 分、AZ リトライの delete + recreate は 1 時間超）に対して単一の
  セッションを再利用するため、認証情報が途中で期限切れになり、すべての CloudFormation 読み取りが `ExpiredToken` を
  送出していました（v0.1.333 の fail-fast が表面化するケース）。本番経路は期限前に `AssumeRole` を再実行する botocore
  `RefreshableCredentials`（ベース ID からチェーン）を構築し、長時間の操作に有効な認証情報を供給し続けます。注入された
  `session_factory` のテスト経路は静的（botocore 非依存）のままで、ユニットテストの契約を保持します。この更新経路は
  botocore の内部を使うためオフラインでの end-to-end 検証ができません — 依存する前にライブの 1 時間超のデプロイで
  検証してください。デプロイヤの fail-fast は、いかなる期限切れも引き続きクリーンに表面化します。

## v0.1.333

### 修正 (Fixed)

- **1 時間の assumed-role 認証情報を超過した CDC のデプロイ/開始が、誤った「Stack operation timed out.」を報告し、課金対象の作りかけスタックを放置していました。**
  デプロイヤは操作全体に対して単一の `sts:AssumeRole` セッション（静的な 1 時間の認証情報）を使いますが、1 回の実行が
  1 時間を超えることがあります（コネクタの RUNNING 待ちは各最大 45 分、AZ リトライの delete + MSK 再作成は 1 時間超）。
  認証情報が期限切れになると、すべての CloudFormation 読み取りが `ExpiredToken` を送出し、`stack_status` がそれを
  `None` に握り潰し、スタック確定待ちがその `None` を「一時的なので継続ポーリング」と解釈して — スタックが実際には
  `CREATE_COMPLETE` に到達していても — タイムアウト全体を消費した後に誤ったタイムアウトを報告していました。待機処理は
  ステータスを raising プローブ（`stack_status_checked`）で読み取り、終端的（terminal）な認証情報/認可エラーでは
  実行可能な原因（「認証情報が期限切れの可能性 … スタック操作は AWS でまだ実行中の可能性があるためコンソールを確認して
  再試行」）とともに直ちに失敗し、一方で数回の一時的な読み取りブリップは引き続き許容します — コネクタの RUNNING 待ちの
  既存処理と同じ方式です。`stack_status` は他の呼び出し元のために best-effort の握り潰しを維持します。（根本的な予防 —
  長時間の操作が途中で期限切れにならないようデプロイロールの refreshable 認証情報 — は後続作業として追跡します。）

## v0.1.332

### 修正 (Fixed)

- **マイグレーションが 500 を超えるテーブルを追跡すると、CDC のレプリケーション遅延（lag）モニターが全体的に空白になっていました。**
  `applied_ops_by_table` は CloudWatch の `GetMetricData` クエリを ≤500 クエリ/リクエスト（API 上限）に
  バッチ化しますが、`replication_lag_by_table` と `replication_lag_series` はバッチ化せず単一呼び出しを行っていました。
  500 を超えるとその呼び出しが `ValidationError` を送出し、両メソッドの広い `except` がそれを `{}`/`[]` に握り潰して、
  テーブル別「Stream lag」列と「Stream lag over time」トレンドチャートを *パイプライン全体* について（超過分だけでなく）
  空白にし、オペレーターがレプリケーション遅延のシグナルが全く無い状態でカットオーバーを判断することになっていました。
  両 lag メソッドとも ≤500 クエリのリクエストにバッチ化し、バッチ間でマージ（テーブル別の現在遅延は id で、トレンドは
  タイムスタンプバケットの MAX で）するようになり、`applied_ops_by_table` と同様に lag 表示が大規模テーブルセットに
  スケールします。

## v0.1.331

### 修正 (Fixed)

- **「Fix target schema…」の ADD COLUMN ドリフト復旧が静かに no-op になっていました（主要ケースの復旧が到達不能）。**
  DLQ ログパーサーが dead-letter レコードを *bare* テーブル名（`orders`）でキー付けしていましたが、ドリフト復旧の
  `information_schema` 読み取りには db 修飾の `db.table` が必要です — bare 名は `schema='orders', name=''` に分割され
  0 行にマッチするため、`plan_add_columns` が空のプランを生成し、ダイアログは「ターゲットには既に全ソース列がある」と
  報告する一方、欠落した列は決して追加されず、そのテーブルは dead-letter され続けていました。`_table_from_topic` が
  db 修飾の `db.table`（トピックの末尾 2 セグメント）を返すようになり、これにより DLQ のテーブル別表示が CloudWatch
  モニターの `Table` ディメンション、コネクタの `table.include.list`、ターゲットのスキーマ修飾テーブル（すべて既に
  `db.table`）と一致します。復旧ダイアログもガードします: ソース列の読み取りが空の場合、誤った「既に最新」ではなく明示的な
  「could not read source columns for '<table>'」エラーを報告します。

## v0.1.330

### 修正 (Fixed)

- **シード不能なウォーターマーク（GTID のみ）が、復旧すべきオフセットが無いのに `snapshot.mode=recovery` を選択していました — CDC 起動が壊れる問題。**
  `build_source_config` はウォーターマークに binlog ファイル *または* GTID があれば `recovery` を選んでいましたが、ギャップレス・
  ハンドオフは seeder が書き込む `connect-offsets` エントリから再開し、seeder は binlog の `file`+`pos` が**両方**揃った時のみ
  それを書き込みます（`CdcResumePoint.can_seed_offset`）。GTID はあるが binlog 座標が無いウォーターマーク（`SHOW MASTER STATUS`
  が制限され〔`REPLICATION CLIENT` 無し〕、`@@GLOBAL.gtid_executed` は読める場合に到達）は、seeder がスキップされたのに
  `recovery` が選ばれ、ソースタスクが起動時に失敗する（復旧対象が無い）か、静かに *現在* の binlog から再開して Full Load 期間中の
  全変更を失っていました。モード選択は seeder と同じ `can_seed_offset()` 前提条件を使うようになりました: シード不能な
  ウォーターマークは `schema_only` にフォールバックします（コネクタはクリーンに起動）。そのようなウォーターマークでは元々
  Full Load からのギャップレスは不可能であり、UI が別途それを提示します。

## v0.1.329

### 修正 (Fixed)

- **CDC のギャップレス・ハンドオフのオフセットシードが再開位置で行をスキップし、サイレントなデータ損失を起こす可能性がありました。**
  read-modify-write シード（本番経路: no-clobber ガードのためにコネクタのライブオフセットを読み取り、その後 `file`/`pos`
  を Full Load ウォーターマークで上書きする）が、ライブオフセットの `row`/`event` スキップカウンタをそのまま残していました。
  ウォーターマーク位置は常にイベント境界（`row=0`/`event=0`）ですが、ライブオフセットは（コネクタが複数行イベントの途中で
  停止した場合）その旧位置でのみ意味を持つ非ゼロの `row`/`event` を持ち得るため、それをウォーターマーク位置へ引き継ぐと
  Debezium が再開後の最初のイベントでその数だけ行/イベントをスキップしていました — Full Load にも CDC にも存在しない行です。
  アプリ側ビルダー（`core/cdc_offset_seed.build_source_offset`）と VPC 内 Lambda のコピー
  （`deploy/cdc-stack/lambda/seeder._build_source_offset`）の両方が、位置を上書きする際に `row`/`event` を `0` に
  リセットするようになりました（`server_id` はスキップカウンタではなくソース識別子なので維持）。offset-seeder Lambda zip を
  再ビルドし、コネクタプラグインの `PLUGIN_VERSION` を `v30` に更新します（`PLUGIN_VERSION` の更新は CDC インフラの
  Delete + Deploy で反映されます）。

## v0.1.328

### 修正 (Fixed)

- **Full Load 中のソース切断リトライが、巨大テーブルの既にロード済みバッチをすべて再ストリーム・再プローブして
  いました(バッチ単位 resume が休眠).** `import_rows` は resume job で既にコミット済みの keyset 範囲をスキップ
  できますが、ワーカーがそれを渡していなかったため、in-process リトライ(例: 10億行の途中での Aurora フェイル
  オーバー)がテーブル全体をやり直していました。各ワーカーがソース切断リトライ間でテーブル別(シャード別)の
  resume job を再利用し、リトライは直前の試行でコミットしたバッチをスキップします。**安全な箇所のみ**に配線:
  append/`SKIP_EXISTING` 経路とシャード経路(リトライ時にターゲットを再作成しないためコミット行が残る)。単一
  テーブルの replace/`NONE` 経路は依然として保留(リトライが空のターゲットを再作成するため、スキップするとデータ
  損失)。in-process 限定 — 全体の "Retry failed tables" は依然として再作成・再開します。あわせて resume が重複
  プレフィックスで支払う `SKIP_EXISTING` の再プローブの無駄も解消します。

## v0.1.327

### 修正 (Fixed)

- **Full Load がテーブル全体のロード中、バッチごとに outcome オブジェクトを保持していました.** インポータは
  バッチごとに `_BatchOutcome`(10億行なら ~50万オブジェクト)を蓄積し、最後にのみ集計していました。各バッチが
  解決するたびに running 集計へ畳み込むようにし、行数に関係なくローダのメモリを上限内に保ちます。バッチ単位の
  リストは job が渡された場合(バッチ単位 resume / 小規模テーブル)のみ保持し、バッチごとの chunk 状態を従来
  どおり upsert します。報告される結果の合計は変わりません。

## v0.1.326

### 修正 (Fixed)

- **Full Load ワーカーペイロード + 進捗精度(マルチプロセス経路).** Full Load レビューのフォローアップ 2件:
  - *ワーカー投入ごとに SourceInventory 全体 + 全テーブルの変換 DDL を pickle しており、O(tables²) の
    シリアライズ/IPC でした.* ワーカーは 1 テーブルのみを移行するため、inputs をそのテーブルの変換 + 空の
    インベントリ(ワーカー経路では未読)にスリム化し、数千テーブルの移行を O(tables) にしました。
  - *投入時にすべてのテーブルを IN_PROGRESS とマーク*していたため、境界のあるワーカープールでは大規模実行が
    実際に動作中の数よりはるかに多くのテーブルを「進行中」と表示し、テーブルごとの経過/ETA を過大にして
    いました。ワーカーがテーブルを実際に開始したときにシグナルを送り、親がその時点で chunk を IN_PROGRESS に
    します(テーブルのシャード間で冪等)。開始シグナルが失われても最初のライブ進捗メッセージが補います。

## v0.1.325

### 修正 (Fixed)

- **Full Load レビュー修正(正確性・効率性・メモリ上限).** Full Load データ経路レビューのフォローアップ:
  - *NONE モード(クリーンロード)のバッチが再試行時に誤って隔離され得ました.* plain INSERT がコミットされた
    のに ack が一時的な切断で失われると、OCC 再実行が 23505 に当たり、既に存在するバッチ全体を二分割・隔離
    (幻のデータ損失)していました。NONE モードの 23505 は SELECT-existing + insert-missing で冪等に回復します。
  - *体系的なデータエラーが無制限に隔離され得ました.* 列全体の失敗(例: すべての値が DSQL の 1 MiB 上限超過)が
    各バッチを単一行まで分割し、行ごとに隔離レコードを無制限に追加していました。保持レコードを上限で打ち切り、
    上限超過後はロードを明示的に失敗させ、根本原因を修正させます(テーブルの大半を静かに落としません)。
  - *複合 PK keyset のエクスポートがページごとにフルスキャンに退化し得ました.* row-value カーソル
    `(a, b) > (?, ?)` は MySQL 8.0.14+ でのみ PK インデックスを使います。5.7 互換ソース(RDS MySQL 5.7 /
    Aurora MySQL 2)ではページごとにフルスキャン(O(n²))でした。カーソルは全バージョンでインデックスを使う
    明示的な展開 `(a > ?) OR (a = ? AND b > ?) OR ...` になりました(バインドパラメータ同一、辞書順で等価)。
  - *SKIP_EXISTING がバッチごとに INSERT 文を再構築していました.* 主要な append/resume/CDC 共存経路が、他の
    モードと同様にキャッシュされた文を再利用するようになりました(バッチごとの ~4万プレースホルダ再構築を除去)。

## v0.1.324

### 修正 (Fixed)

- **プール接続の作成中の一時的な接続失敗が、プールを恒久的に縮小させ Full Load 全体をデッドロックさせ得ました。**
  `_ConnectionPool.lease` はキューからスロットトークンを取り出した後、それを補充する try/finally の**外**で
  接続を作成していたため、factory の例外(バースト時の DSQL 新規接続レート制限、IAM トークン mint の一時
  障害)がスロットを恒久的に失っていました。接続失敗は transient に分類され再試行されるため、障害が繰り返される
  とすべてのスロットが枯渇し、次の lease のタイムアウトなしの `get()` が永久にブロック → すべてのワーカー
  スレッドがエラーも進捗もなく wedge。作成失敗時に例外を再スローする前にスロットを補充するようにし、OCC
  再試行が再び lease して新しい接続を作成します。作成失敗パスのテストを追加。
- **ECR Public のデフォルトイメージタグを `0.1.303` → `0.1.314` に更新**(実際に公開されている最新
  ビルド)し、新規顧客のデフォルト CloudFormation デプロイが 21 リリース古いビルドを取得しないようにしました。

## v0.1.323

### 修正 (Fixed)

- **設定ミスの DSQL エンドポイント(解決できないホスト)が失敗するまで OCC 予算全体を再試行していました。**
  Schema Applier が SQLSTATE のない connect エラーをすべて transient として分類(バッチローダーと共有する
  分類器)していたため、タイプミスや削除済みのクラスタエンドポイントがテーブルごとに再試行予算を使い切って
  から表面化していました。明確な永続的ホスト解決失敗のシグネチャ(getaddrinfo NXDOMAIN: "could not
  translate host name"、"name or service not known" など)では即座に失敗し、一時的な DNS blip("temporary
  failure in name resolution")や refused connect(再起動中のクラスタ)は引き続き再試行します。applier に
  限定 — 共有の接続分類器は変更していません。

## v0.1.322

### 修正 (Fixed)

- **数値/真偽値/NULL のように見える文字列カラムの DEFAULT が引用符なしで出力され、ターゲットで値が静かに変わっていました。**
  `_quote_default_literal` はリテラルの「形」だけで引用符の要否を決めていましたが、
  `information_schema.COLUMN_DEFAULT` は文字列 default を引用符なしで返します。そのため
  default が `'00000'`・`'007'`・`'NULL'`・`'TRUE'` のような文字列である `VARCHAR`/`CHAR`/`TEXT`
  (ENUM/SET を含む) カラムが、裸の `DEFAULT 00000` / `DEFAULT NULL` / `DEFAULT TRUE` に変換されていました。
  DDL は正常に適用されますが、PostgreSQL/DSQL は `00000` を整数 0 → テキスト `'0'` に、4文字の文字列
  `'NULL'` を SQL NULL に、`'TRUE'` を `'true'` に格納します。カットオーバー後にそのカラムを省略した
  すべての INSERT が、エラーなしで誤った default を受け取っていました。引用符の要否はリテラルの形ではなく
  マッピング後の(文字型)ターゲット型で判定するようになりました。文字型ターゲットは常にリテラルを
  シングルクォートします。数値/日付/真偽値ターゲットは変更ありません(数値は引き続き裸で出力)。
- **Schema Conversion レビュー修正(正確性・安全性・効率性).** Schema Conversion 経路(コンバータ・
  適用器・UI)を集中的にレビューし、以下を修正しました:
  - *リテラル default 内のバックスラッシュが MySQL 再パースで再解釈されていた.* `_quote_default_literal`
    が引用符しか二重化せず、`C:\tmp` が `C:<TAB>mp` になり、バックスラッシュで終わる値はテーブル全体の
    パースを中断させていました。バックスラッシュも二重化するようにしました。
  - *破壊的 REPLACE がオブジェクトを静かに失う可能性があった.* DSQL は各 DDL を即時コミットするため、
    コミット済みの `DROP` の後に `CREATE` が失敗するとオブジェクトが失われたまま一般的な "apply failed"
    として報告されていました。適用器は "dropped but not recreated" を明示的に表面化します。
  - *一時的な接続失敗が接続オープン中のみ再試行され、実行中は再試行されなかった.* REPLACE /
    `recreate_table` / drop 経路は、実行中の一時的エラーに対して冪等ユニット全体を再接続・再実行する
    ようになりました(接続オープンだけではありません。40001 は引き続き文単位で吸収)。
  - *引用符なしの大文字小文字混在名の破壊的 REPLACE が誤った relation を drop していた.* DSQL は引用符
    なしの `CREATE TABLE Orders` を `orders` に畳み込みます。存在キーと `DROP` も畳み込むようにしたため、
    REPLACE はサーバーが実際に作成した relation を対象にします。
  - *UNSUPPORTED オブジェクト + 承認済み AI SCHEMA 提案が二重に適用・報告されていた.* apply ユニットを
    オブジェクト名で重複排除するようにしました(AI/編集ユニットが優先)。
  - *スキーマ全体の変換が毎レンダー(0.5 秒の apply ポーリング含む)で再計算されていた.* ソース
    インベントリ単位でメモ化し、インベントリごとに最大 1 回だけ実行するようにしました。
  - *インライン "Apply to target" のクリックごとに適用器を再生成し、ターゲットカタログ全体を再ブラウズ
    していた.* ターゲット接続ごとに適用器を再利用し、"Refresh target" で無効化します。
  - *"Refresh target" 後に per-object 存在チェッカーが古くなっていた.* ターゲットスナップショットが
    変わるたびに再構築するようにしました(明示的に注入されたチェッカーは引き続き尊重)。
  - *default のない列でも型を再パースしていた.* `_resolve_column_default` が default のない列で早期
    リターンし、無駄な sqlglot パースをスキップします。

## v0.1.321

### 修正 (Fixed)

- **隔離された行の値が CloudWatch Logs に到達し得ました。sink がそれを除去します。**
  DSQL sink は DLQ 隔離理由を `SQLException.getMessage()` から組み立てていましたが、pgjdbc は
  それを `ServerErrorMessage.toString()` から作り、そこにサーバーの `DETAIL` フィールドが
  付加されます。not-null 違反では DETAIL は**失敗した行そのもの**
  (`Failing row contains (42, alice@example.com, …)`)、unique 違反では衝突したキー値です。
  この理由は `log.warn` されるため、コネクターの CloudWatch ロググループに入っていました —
  その行が他には存在しない場所です。Kafka DLQ レコードは元から問題ではなく (その値がすでに行
  そのものです)、今も未加工の例外を受け取ります。

  `DsqlSinkTask.safeCauseMessage()` が cause チェーンを辿り、サーバーエラーについては
  **primary メッセージのみ**を採り、サーバーが制約名を返した場合はそれ (値ではなく識別子) を
  付けます。クライアント側の失敗 (接続切断、トークン失効) はサーバーメッセージを持たないため
  そのまま通します。ユニットテスト 2 本で固定し、うち 1 本は**未加工のドライバーメッセージが
  実際に行を漏らす**という前提まで検証します — pgjdbc が DETAIL を付加しなくなり、このガードが
  デッドコードになればテストが失敗します。

  以前のコメントが過剰に主張していたため、正確に記します:この対処は露出を**限定する**もので、
  なくすものではありません。一部の SQLSTATE ではサーバーが問題のリテラルを primary メッセージ
  自体に入れます (`22P02: invalid input syntax for type integer: "abc"`)。つまり最大 1 個の値は
  依然として現れ得ますが、失敗した行の全体がログに到達することはなくなりました。

  同じ変更で、その強い誤った主張を含んでいた 2 か所のコメントを訂正しました:隔離理由を組み立てる
  箇所の Javadoc と、`core/cdc_dlq.py` の `parse_dlq_log_message` の docstring です。

  **デプロイ**: sink jar の変更なので `PLUGIN_VERSION` を `v29` に上げました。MSK Connect の
  カスタムプラグインは immutable なので、既存の CDC デプロイに反映するには
  **Delete CDC infra → Deploy CDC infra** が必要です (Start CDC だけではプラグインは再登録
  されません)。

## v0.1.320

### 修正 (Fixed)

- **CDC デプロイロールからアカウント管理者になれる経路を閉じました。**
  `iam:AttachRolePolicy` が `role/mysql-dsql-cdc-*` に対して**どのポリシーを付けるかの制約なし**
  で許可されており、同じロールが `iam:CreateRole`・`iam:PassRole` (Lambda 向け)・
  `lambda:CreateFunction`/`InvokeFunction` も保持していました。これは完全な権限昇格の連鎖です:
  `mysql-dsql-cdc-<任意>` ロールを作成し、**`AdministratorAccess` をアタッチ**し、このロールが
  作成できる Lambda に PassRole して呼び出す。Attach/Detach は独立したステートメントに分離し、
  `iam:PolicyARN` が `AWSLambdaVPCAccessExecutionRole`
  (`deploy/cdc-stack/cdc-stack.yaml` にある**唯一の** `ManagedPolicyArns` の値) である場合に
  条件付けました。`iam:SimulateCustomPolicy` で検証:当該ポリシーのアタッチは **allowed**、
  `AdministratorAccess` と `PowerUserAccess` は **implicitDeny**、`iam:CreateRole` は影響なし。

  居心地は悪いですが明記します:この経路はスコープ作業**以前から**存在し、**v0.1.319 は
  それに対するスキャナーのシグナルを消しました** — ワイルドカードをスコープした時点で
  `CKV_AWS_109`(「permissions management without constraints」) が発火しなくなり、昇格経路は
  残っていました。どのルールも捕まえてくれないため、条件をテストで固定しました。
  意図的に残した残件:`iam:PutRolePolicy` は依然として `mysql-dsql-cdc-*` ロールに任意内容の
  インラインポリシーを書けます。IAM にはポリシー内容の条件がなく (`iam:PermissionsBoundary`
  のみ)、両スタックにまたがる boundary の導入が必要なため分離しました。

- **すべての cdc-stack デプロイで拒否されていた読み取り権限 2 つを追加しました。**
  ライブスタックの CloudTrail に、`ec2:DescribeSecurityGroupRules`
  (`AWS::EC2::SecurityGroupIngress`/`Egress` リソースごとに 1 回) と
  `ec2:DescribeNetworkAcls` が `Client.UnauthorizedOperation` として、
  `cloudformation.amazonaws.com` の呼び出しで、create と delete の双方に残っていました。
  そもそも一度も許可されていませんでした。CloudFormation が `Authorize*` の応答で代替する
  ためデプロイは成功しますが、顧客の trail に AccessDenied が蓄積し、その文書化されていない
  寛容さに依存することになります。どちらも読み取り専用でリソースレベルの形式がないため、
  `Ec2NetworkReads` ステートメントに含めました。

- **CDC ワークロードジェネレーターが、埋め込むスキーマ名を検証します。**
  `scripts/cdc_workload_customers_sample_new.py` は `--schema` (または
  `CDC_WORKLOAD_SCHEMA`) を受け取り、`_q()` ヘルパー経由ですべての文に埋め込みます。
  v0.1.315 のスイープがこのファイルを見落としたのは、スイープが **`execute()` 呼び出し位置の
  f-string** だけを grep しており、このスクリプトはヘルパーで先に SQL を組み立てるためです —
  正しいスイープは構文ではなく**データの流れ**を追うべきという教訓です。行の値はすでに
  バインドされており、スキーマ・テーブル・PK 列の識別子が
  `_common.validate_identifier()` を通るようになりました。

### 変更 (Changed)

- 上記 v0.1.319 の記述 2 点を訂正しました:ワイルドカードステートメントは **CDC デプロイ
  ロールで 8 個 → 6 個** (タスクロールの読み取り専用 4 個を含めれば 12 個 → 10 個、そちらは
  変更なし) であり、12 個 → 6 個ではありません。また ALB の不正ヘッダー破棄属性が満たすルールは
  **`CKV_AWS_131`** で、`CKV_AWS_103` ではありません — 後者はリスナーの TLS バージョン検査で、
  `SslPolicy` が満たします。テンプレートのコメントにも同じ誤記がありました。

### ドキュメント (Docs)

- VPC とサブネットはデプロイ先のアカウントが所有している必要があります:RAM で共有された
  (クロスアカウントの) サブネットは**サポートしません**。v0.1.319 でデプロイロールの EC2 権限を
  `${AWS::AccountId}` のリソースにスコープしたため、共有サブネットにコネクタのネットワーク
  インターフェイスを作成すると `AccessDenied` で失敗します (他アカウント所有のサブネット ARN で
  シミュレーションして確認)。`deploy/DEPLOYMENT.md` と 3 言語のマニュアル §1 に明記しました。

## v0.1.319

### 変更 (Changed)

- **権限の強い CDC デプロイロールが、EC2 ネットワークの書き込みを `Resource: "*"` で保持
  しなくなりました。** コンテンツセキュリティレビューがこのロールの無制約な書き込み・権限管理
  アクセスを指摘し (`CKV_AWS_111` / `CKV_AWS_109`)、テンプレートのコメントには EC2 の
  create/delete には「ARN レベルの条件がない」と書かれていました。**そのコメントが誤りでした。**
  AWS のマシンリーダブルな service reference には該当する 28 アクションすべてにリソースタイプが
  記載されています。そこで cdc-stack が実際に作成・操作する 9 タイプ — `security-group`、
  `security-group-rule`、`subnet`、`route-table`、`vpc`、`natgateway`、`elastic-ip`、
  `vpc-endpoint`、`network-interface` — のこのアカウント・リージョンの ARN に固定しました。
  リソースレベルの形式が本当に存在しない `ec2:Describe*` の 10 個は読み取り専用の別ステートメント
  に分離し、ARN を受け取る `ec2:DescribeVpcAttribute` はスコープ済みの書き込み側に残しました。

  同じ点検からさらに 2 箇所を絞りました:カスタムプラグインとワーカー設定の
  `kafkaconnect:Delete`/`Describe` が `"*"` ではなく
  `custom-plugin|worker-configuration/mysql-dsql-cdc-*/*` を対象にし (**create** アクションと、
  CFN ハンドラーが create 中に行うタグ付けだけは一致させる ARN が存在しません)、
  `cloudwatch:DescribeAlarms` はアラームの書き込みが既に使っていた `alarm:mysql-dsql-cdc-*`
  ファミリーを対象にします。

  推測ではなく検証しました:`iam:SimulateCustomPolicy` の結果、EC2 の 28 アクションすべてが
  自身が作成するタイプの ARN に対して **allowed**、別アカウント・別リージョン・別リソースタイプ
  (`ec2:DeleteVpc`、`ec2:RunInstances`)・cdc ファミリー外のプラグイン・他者のアラームに対しては
  **implicitDeny** でした。このロールのワイルドカードステートメントは 8 個 → **6 個**に減り
  (タスクロールの読み取り専用 4 個を含めれば 12 個 → 10 個、そちらは変更なし)、残る
  6 個は「この API にリソースレベルの形式が存在しない」理由とともに**明示的な allowlist として
  テストで固定**したため、新しい `"*"` ステートメントが入るとスイートが失敗します。
  `cloudformation.yaml` と `cloudformation-ec2.yaml` は同じロールを付与するので、両者が乖離
  しないことを確認するテストも追加しました。

  特定の VPC / サブネット ARN は依然として固定できません — VPC はこのロールが作られたあとに
  オペレーターが cdc-stack のパラメーターとして指定するため、ロール作成時点で可能な最も狭い形式が
  アカウント+リージョン+タイプです。意図的に除外したタイプ (`ipam-pool`、`ipv4pool-ec2`、
  `ipv6pool-ec2`、`internet-gateway`、`vpn-gateway`) は、このスタックが決して渡さない
  パラメーターでのみ評価されます。`cdc-stack.yaml` でそれらを使う場合はここに ARN を追加する
  必要があり、さもなければデプロイは `AccessDenied` で失敗します。

## v0.1.318

### 変更 (Changed)

- **CDC 前提条件プローブが、照会する変数名を SQL 文に埋め込まずバインドします。**
  `SHOW GLOBAL VARIABLES WHERE Variable_name IN (...)` が `_CDC_VARIABLES` を文字列
  フォーマットしてリストを作っていました。このリストに外部入力が届くことはありません
  (モジュール定数) が、これらの名前は**値**であり、スキーマ名やテーブル名 (そもそもバインド
  パラメーターにできない) とは違って値は単純にバインドできます。これでバインドするように
  なり、文のテキストはプレーンなリテラルのままです。`_CDC_VARIABLES` の要素数と
  プレースホルダー数が一致することをテストで固定したため、変数を追加したときにクエリから
  静かに漏れることはありません。動作の変更はありません (同じ 4 変数を読みます)。

## v0.1.317

### 変更 (Changed)

- **クラウドビルドスタックが ECR リポジトリを KMS で暗号化し、ECR Public への publish 権限を
  リポジトリ 1 つにスコープします。** `deploy/codebuild.yaml` に対するコンテンツセキュリティ
  レビューの指摘のうち、議論ではなく実際に修正できた 2 件です。リポジトリは ECR の既定値
  AES256 のままでしたが、`KmsKey` を指定せず `EncryptionType: KMS` とすれば AWS 管理キー
  `aws/ecr` が使われるため、作成する CMK も月額費用もありません。また `ecr-public:*` の
  publish ステートメントが `Resource: "*"` でしたが、これらのアクションはリポジトリ ARN を
  受け取ります — すぐ隣のプライベート `ecr:` ブロックにある同名のアクションはすでにスコープ済み
  でした。これでリリースビルドはリリースイメージのみを push できます。アカウント全体に残るのは
  ログイントークン API (`ecr:GetAuthorizationToken`、`ecr-public:GetAuthorizationToken`、
  `sts:GetServiceBearerToken`) だけで、これらにはリソースレベルの形式が存在せず、そのトークンで
  **何ができるか**は上記のスコープ済み権限が決めます。`tests/test_deployment_artifacts.py` が
  両方を固定し、スコープなしで残ってよいアクションの集合まで検証します。

  **既存のビルドスタックの更新は失敗します** — 当方の都合ではなく CloudFormation の仕様です:
  `EncryptionConfiguration` は immutable なので、名前が固定されたリポジトリを置き換えようと
  します。ビルドスタックを削除して再デプロイしてください — 状態を持たず
  (`EmptyOnDelete: true`)、次のビルドがイメージを再 push します。アプリスタックと
  `ContainerImageUri` は影響を受けません。ECR Public リポジトリはプライベートリポジトリと同じ
  名前である必要があり、これは `buildspec.yml` が既に文書化している規約です
  (`public.ecr.aws/<alias>/mysql-dsql-migrator`)。

## v0.1.316

### 変更 (Changed)

- **`hashlib.md5` の 2 か所の呼び出しで `usedforsecurity=False` を渡します。** どちらも S3 の
  **non-multipart ETag** を比較しており、その ETag はオブジェクトの MD5 そのものです — つまり
  このダイジェストはセキュリティのプリミティブではなくプロトコル上の要件です
  (`core/s3_provision.py` の `_local_md5` は、connector プラグインがすでにアップロード済みかを
  判定して再アップロードを省くために使います)。このフラグで意図を明示することで、FIPS 有効な
  インタープリターでも動作し、コンテンツセキュリティレビューがすべての `hashlib.md5` 呼び出しに
  対して上げる high の finding も解消されます。ダイジェスト値は変わらないため (同一であることを
  確認済み)、既存オブジェクトに対するアップロードスキップの判定も同じままです。

## v0.1.315

### 変更 (Changed)

- **コンテンツセキュリティレビュー対応の堅牢化:ALB が不正な形式の HTTP ヘッダーを破棄し、
  HTTPS リスナーが TLS 1.3 ポリシーを明示します。** どちらも静かな AWS の既定値でした。ALB は
  既定で無効なヘッダーフィールドをそのままターゲットへ転送します — これは ALB とアプリが
  「1 つのリクエストがどこで終わるか」を食い違って解釈する HTTP desync / リクエスト
  スマグリングの経路です。また `SslPolicy` を指定しない HTTPS リスナーは
  `ELBSecurityPolicy-2016-08` を継承し、TLS 1.0/1.1 まで交渉します。`deploy/cloudformation.yaml`
  はロードバランサーに `routing.http.drop_invalid_header_fields.enabled=true`、リスナーに
  `SslPolicy: ELBSecurityPolicy-TLS13-1-2-2021-06` を設定します(このポリシーは TLS 1.2 を
  フォールバックとして残すため、通常のブラウザーはそのまま接続できます)。アプリ自体は変更なし、
  ワークベンチは通常のブラウザー + WebSocket ヘッダーしか送らないためユーザーから見える変化は
  なく、既存スタックは次回の更新で両方を取り込みます。普段は表に出ない設定で、外されても誰も
  気づかないため `tests/test_deployment_artifacts.py` で固定しました。

- **コマンドラインスクリプトが、SQL に埋め込む識別子をすべて検証します。** スキーマ・テーブル・
  列の名前はバインドパラメーターとして渡せないため、`scripts/compare_rows.py`、
  `scripts/cdc_consistency_check.py`、`scripts/verify_conversion_on_dsql.py` は
  ``... FROM `{schema}`.`{table}` `` (最後のスクリプトでは `DROP`/`CREATE SCHEMA "{scratch}"`
  も) を文字列補間で組み立てる必要があり、その名前をコマンドラインの `--table` / `--schema` /
  `--scratch-schema` から受け取ります。補間されるすべての名前 (`information_schema` から読み戻す
  PK 列・ターゲットスキーマ、ソースからリフレクションしたテーブル名を含む) が、共有の
  `_common.validate_identifier()` の許可リストを通るようになりました — `[A-Za-z_][A-Za-z0-9_]*`
  で、MySQL/PostgreSQL 自体が受け付ける範囲より意図的に厳しく、SQL を発行する前に例外を
  投げます。PK の**値**はもともとパラメーターとしてバインドしており、そのままです。出荷される
  アプリ自体には影響しません — アプリのソース参照は introspector のバインド済みクエリを使います。

### ドキュメント (Docs)

- CDC の章 (§4.3) の断定的な表現を緩めました (3 言語すべて):ギャップのない Full Load → CDC
  ハンドオフを「変更の取りこぼしも重複もないことを**保証する**」ではなく「**ないように設計
  された**」と記述します — 仕組みは変わらず、すべてのソースに対して結果を約束しない表現に
  改めただけです。

## v0.1.314

### 追加 (Added)

- **スキーマドリフトとして検出したソースの `ADD COLUMN` を、DLQ パネルからターゲットへ適用
  できるようになりました — 実行する DDL を先に提示して承認を得ます。** `v0.1.313` は**検出**
  までで、どの列が欠けているかを突き止めて `ALTER TABLE` を手で書くのは担当者の作業でした。
  「Source schema change detected」バンドの `add-column` 項目に **Fix target schema…**
  アクションが付きます:ソースとターゲットの列一覧を読み、欠けている列ごとに
  `ALTER TABLE ... ADD COLUMN` を 1 文ずつ、スキーマ変換と**同じ MySQL→DSQL 型マッピング**で
  レンダリングし、確認ダイアログにそのまま表示します。そのダイアログを承認するまで何も適用
  されません(Property 6 — ツールが自らターゲットスキーマを変更することは依然ありません)。
  Aurora DSQL は 1 トランザクション内の 2 つの DDL を拒否するため
  (`multiple ddl statements not supported in a transaction`、ライブで確認済み)、各文は
  **個別のトランザクション**で実行します。

  意図的な制約:各列は **NULL 許容・デフォルトなし**で追加します — 行が存在するテーブルへ
  デフォルトなしの `NOT NULL` は拒否され、デフォルトを捏造すれば CDC が既に適用した行に
  データを作り出すことになるためです。したがって既存行は backfill するまで NULL として
  読まれます。コンバーターがマップできないソース型は**スキップして名前を提示**し(近似は
  しません)、損失のあるマッピング(例:空間型 → `bytea`)はダイアログに警告を表示します。
  このアクションは `add-column` **のみ**に提供されます — ソースの `DROP COLUMN` や非互換な
  型変更はターゲットのデータを書き換え/破壊し得るため、引き続き alert-only です。DDL の適用は
  既にデッドレターされた行を再生しないので、ダイアログと通知の両方で per-table Reload による
  backfill を案内します。

## v0.1.313

### 追加 (Added)

- **CDC がソースのスキーマ変更(DDL)を検出して可視化する — 不透明に増え続ける DLQ 件数の
  まま放置しない。** CDC は DDL を伝播しない: ソースが `ALTER TABLE` を実行しても
  ターゲットは変わらず、新スキーマで書かれた最初の行が Aurora DSQL に拒否されて DLQ に
  隔離される。sink は各隔離ログ行の先頭に `sqlstate=<state>` を付与し、コントロールプレーンが
  その SQLSTATE をドリフト種別に分類する — `42703` → ソースが列を**追加**(ターゲットに無い)、
  `23502` → ソースが列を**削除**(ターゲットは依然 NOT NULL で要求)、`42804` / `22xxx` クラス
  → 列の**型が非互換に変更**。DLQ パネルに「ソースのスキーマ変更を検出」バナーが追加され、
  影響を受けたテーブル・変更内容・手動ランブック(ターゲットスキーマに同じ変更を適用し、
  テーブル単位の Reload で隔離された行を backfill。削除/型変更は先に CDC を停止)を案内する。
  **検出のみ** — ツールはターゲットを自動で ALTER しない(Property 6、暗黙のスキーマ変更禁止)。
  ドリフト SQLSTATE を持たない通常の poison 行はドリフトとして可視化しない。`PLUGIN_VERSION`
  が `v28` に上がる(sink jar 変更、`sqlstate=` プレフィックス)。Debezium/シーダーの成果物は
  不変で、正常なストリームではバナーは表示されない。

## v0.1.312

### 修正 (Fixed)

- **「CDC teardown failed」バナーが、スタックが実際に削除された後も残り続ける問題を修正。**
  `DELETE_FAILED` の teardown(例: コネクタのセキュリティグループを掴んだままの Lambda ENI の
  残留)は、バックグラウンドジョブの記録とキャッシュされたスタック状態の両方を「失敗」に固定し、
  このバナーは self-poll しません — そのため運用者が out of band でクリーンアップを完了しても
  (ブロックしていたリソースを終了、CLI/コンソールで削除を再実行)、一部のビューではバナーを消す
  方法がなく永遠に残っていました。バナーの getter は「失敗」を表示しようとするたびに read-only の
  `DescribeStacks` チェックを 1 回行い(復元セッションの再検証通知が使うものと同じ probe を再利用)、
  **CloudFormation がスタックは存在しないと確定した場合にのみ**マーカーを整理し、dismiss 可能な
  「CDC インフラを削除しました」完了通知を表示します。スタックがまだ存在する(どの状態でも、
  `DELETE_FAILED` を含む)場合や、曖昧/エラーの応答の場合は失敗バナーをそのまま残すため、実際に
  まだ課金中の失敗を決して隠しません。
## v0.1.311

### 修正 (Fixed)

- **`SeedMode=External` の CDC 経路が実際に CloudFormation にデプロイされ、EC2 ホストが
  エンドツーエンドで配線されるようになりました。** v0.1.307/v0.1.310 の 2 つのギャップ:
  (1) `run_cdc_start` が `SeedMode` パラメータに小文字の `"external"` を送っていましたが、
  テンプレートの大文字小文字を区別する `AllowedValues` `["Lambda","External"]` により
  CloudFormation が拒否します(単体テストは検証をスキップする fake deployer のため見逃されて
  いた)— 現在は `"External"` を送ります。(2) CDC の**インフラ作成**パスが `SeedMode`/
  `HostSubnetCidr` を渡していなかったため、EC2 ホストから UI でデプロイしてもスタックが Lambda
  モードで作成され(シーダー Lambda を作ってから最初の Start で削除)、MSK の 9098 ポートも
  開きませんでした。現在は `build_cdc_infra_params` が作成時に両方を出力し(小文字の config 値を
  テンプレートの大文字トークンにマッピング)、値は EC2 の user-data がホスト自身のサブネットから
  自動解決する新しい `DSQL_MIGRATOR_CDC_HOST_SUBNET_CIDR` 設定キーから取得します。結果として、
  Lambda を使わないホストでは「CDC インフラのデプロイ」が `SeedMode=External` スタック
  (シーダー Lambda なし)を作成し、ホストを 9098 で admit します;Fargate/ローカルは既定の
  Lambda・ingress なし(変更なし)。

## v0.1.310

### 変更 (Changed)

- **「EC2 + MSK のみ」デプロイモードがソースから直接実行するようになりました — Docker・ECR
  なし。** コンテナレジストリを使えない顧客のために、`deploy/cloudformation-ec2.yaml` は
  コンテナイメージを pull しなくなりました。代わりにホストが `git` + `uv` をインストールし、
  アプリのソースを取得して `uv sync --extra cdc-external` を実行し、`systemd` サービス
  (`dsql-migrator.service`)としてアプリを起動します — 接続方法(SSM ポートフォワード)、
  保持される EBS の状態、`SeedMode=External` は同じです。ソースの取得は新しい `SourceMode`
  パラメータで選択します: `git`(既定 — 公開リポジトリを HTTPS で `git clone`、または SSM の
  読み取り専用デプロイキー(`DeployKeySsmParam`)で内部 Git ホストへ SSH で clone。この
  キー関連の IAM 権限・ポート 22 の egress はリポジトリが公開されると自動的に消えます)または
  `s3`(ソース tarball を `SourceS3Uri` から取得して展開 — リポジトリ公開前にローカルの作業
  コピーを実行する簡単な方法)。`ContainerImageUri` パラメータとすべての Docker 手順は削除
  されました。Fargate アプリスタック(`deploy/cloudformation.yaml`)は変更なしで、引き続き
  イメージベースであり、Dockerfile は `--extra cdc-external` を維持します
  (`SeedMode=External` でなければ inert)。

## v0.1.309

### 修正 (Fixed)

- **CDC スタックがデプロイできなかった問題** — `Template error: YAML aliases are not allowed
  in CloudFormation templates`。v0.1.307 のシンクコネクタ分割で、Lambda/External の 2 バリアントが
  本体を共有するために YAML アンカー/エイリアス(`&DsqlSinkProps` / `*DsqlSinkProps`)を使って
  いました。PyYAML はアンカーを正しく解決するため構造の単体テストは通っていましたが、
  **CloudFormation はアンカー/エイリアスを拒否する**ため、実際の `create-change-set`/デプロイが
  ブロックされていました。共有本体を 2 つのバリアントにそのまま複製し(違いは External が
  `CdcStartPrepResource` 依存を省く点のみ)、2 つの本体がバイト単位で同一であることをテストで
  強制し、さらにすべてのデプロイテンプレートの原文を走査して YAML アンカー/エイリアスを拒否する
  ガードを追加して、このデプロイブロッカーが再発しないようにしました。

## v0.1.308

### 追加 (Added)

- **AWS Lambda を使えない顧客向けの「EC2 + MSK のみ」デプロイモード** — v0.1.307 の
  `SeedMode=External` 機構の上に構築。新しいデプロイテンプレート
  `deploy/cloudformation-ec2.yaml` が、コントロールプレーン全体(Web UI + Full Load エンジン +
  インプロセス CDC シード)を **CDC VPC 内の単一 EC2 インスタンス**で実行し、**SSM ポート
  フォワード**で接続します — ALB・ACM 証明書・Cognito は不要です。状態(job/session の SQLite)は
  Fargate が使う S3 ストアではなく**保持される EBS ボリューム**に置くため、インスタンス置換後も
  残ります。このホストは VPC 内にあるため MSK に直接到達でき、**「ホストがモードである」**:
  EC2 ホストの user-data が `DSQL_MIGRATOR_CDC_SEED_MODE=external`(新しい設定キー)を設定して
  Lambda なしで CDC を実行し、既存の Fargate/ローカルのデプロイはこれを設定しないため、そのまま
  VPC 内シーダー Lambda を使います(変更なし)。補助要素: Start CDC に接続された新しい
  `DSQL_MIGRATOR_CDC_SEED_MODE` 設定キー(既定 `lambda`);ホストを 9098 でサブネット CIDR により
  MSK に許可する CDC スタックの追加・条件付き `HostSubnetCidr` パラメータ(空の既定値 → ルールなし、
  既存デプロイは変更なし);コンテナイメージに `cdc-external` extra(`kafka-python` + MSK IAM SASL
  署名者、いずれも pure-Python で `SeedMode=External` 以外では inert)を同梱。Fargate アプリ
  スタック・Lambda 既定モード・`PLUGIN_VERSION` はすべて変更なし。

## v0.1.307

### 追加 (Added)

- **CDC スタックに `SeedMode` を追加 — Lambda を使わない(「EC2 + MSK のみ」)CDC Kafka 準備の
  オプトイン方式。** ギャップレスな Full Load → CDC ハンドオフでは、コネクタ作成前に VPC 内で
  Kafka 準備の 3 ステップ(compact オフセットトピック + テーブル別データトピック + DLQ トピックの
  事前作成、connect-offsets レコードのシード)が必要です。現在は VPC 内シーダー Lambda がこれを
  行います。新しい `SeedMode` パラメータ(既定値 `Lambda` = 従来の動作、変更なし)に `External`
  モードを追加し、このモードではデプロイするアプリが MSK IAM ブートストラップ経由でコネクタ作成前に
  準備を**インプロセスで**実行します — つまり AWS Lambda を使えない顧客が VPC 内ホストから CDC を
  実行できます。`External` モードではシーダー Lambda・ロール・`CdcStartPrepResource` カスタム
  リソースを作成せず、`CdcStartPrepResource` への依存を持たないシンクコネクタのバリアントを選択
  します。2 つのシンクバリアントは YAML アンカーで本体を共有するため、互いにドリフトしません。
  インプロセス Kafka クライアント(`kafka-python` + MSK IAM SASL 署名者)は**オプションの extra**
  (`pip install ".[cdc-external]"`)であり、既定のインストールとコンテナイメージは変わりません。
  **すべて既定値の背後にあります:** `SeedMode=Lambda`(既定)ではアプリ側シードは実行されず
  `SeedMode` も送信されず、デプロイされるリソースの集合は従来と同一です — 本リリースは機構を追加
  するだけです。実際のホストがポート 9098 でクラスタに到達できるようにするセキュリティグループ /
  IAM / VPC 同一配置の設定は、EC2 ホストと共に別途対応します。`PLUGIN_VERSION` は変更なし
  (コネクタ/シーダーのアーティファクトは無変更)。

## v0.1.306

### 内部 (Internal)

- **CDC の Kafka 準備段階における純粋な判定ロジックを、アプリ側の単一正本モジュールに抽出**
  しました(`core/cdc_kafka_prep.py`)。これは近く追加予定の Lambda を使わない最小デプロイ
  オプション(「EC2 + MSK のみ」)の土台です。VPC 内オフセットシーダー Lambda
  (`deploy/cdc-stack/lambda/seeder.py`)は、純粋なヘルパー 3 種(`parse_partitions_map`、
  `binlog_seq`、`offset_already_at_or_past`)とトピック整形の判定をインラインで重複保持して
  きましたが、これらにアプリ側で単体テスト付きの単一正本(`TopicSpec` / `plan_topics()`
  プランナーを含む)ができ、オフセットレコードビルダーは `core/cdc_offset_seed.py` から
  re-export します(ビルダーの正本はそのまま)。この変更は**アプリ側のみ**です — Lambda の
  ソース、コミット済みのコネクタ/シーダー ZIP、`PLUGIN_VERSION` は一切変更しないため、
  **既存のデプロイはすべて同一に動作**します。ドリフトガードのテストが Lambda のインライン
  コピーが正本モジュールと双方向で同一挙動であることを検証し、新しいパッケージングガードが
  コミット済みオフセットシーダー ZIP が現在のディスク上の Lambda ソースを含んでいることを
  検証します。

## v0.1.305

### 追加

- **アクティビティログ(activity log)を ECS で CloudWatch Logs に送れるようになりました。**
  新しいデプロイパラメータ `EnableActivityLogCloudWatch`(既定 off)で有効化します。
  アクティビティログはタスクの一時(ephemeral)`/tmp` 上のローテーションファイルなので、
  Fargate タスクが置き換わる(再デプロイ・クラッシュ・リバランス)と失われます。これを
  有効にすると、アプリは各イベントを JSON 行として stdout にもミラーし、コンテナの
  `awslogs` ドライバがそれをスタック既存の CloudWatch ロググループ
  (`/ecs/<stack>-mysql-dsql-migrator`)へ転送します — タスク置き換えでも残る、耐久性
  のある検索可能なコピーです。追加の IAM やロググループは不要です(タスクはすでに
  CloudWatch へロギング)。ローカルのローテーションファイルとアプリの Diagnostics パネルの
  ランタイムトグルは変わりません。本変更は、そのミラーをデプロイ時点から有効化できるように
  したものです(ランタイムトグルは再起動でリセットされます)。

## v0.1.304

### 修正

- **CDC シンクがサイズ超過の行を隔離(dead-letter)する際に停止する問題を修正しました。**
  シンクは DSQL の 1 MiB 値上限を超えて拒否された変更イベントを隔離しますが、そのレコード
  自体が 1 MiB を超えています。ところが DLQ の Kafka トピックが Kafka Connect によって
  ブローカー既定値(~1 MiB)で自動作成されていたため、DLQ への produce が
  `RecordTooLargeException` で失敗し、シンクの**タスクが停止**しました
  (`Stopped — a task is not running`)— poison 行を適用も隔離もできない状態です。その後、
  同じパーティションの後続イベントがすべて滞留しました。(ライブで
  `product_media.full_description` の上限超過行 1 件がシンク全体を止めることを確認。)

  offset-seeder カスタムリソース(`CdcStartPrepResource`)が、**シンクの DLQ トピックを**
  データトピックと同じ `max.message.bytes`(既定 4 MiB、MSK Serverless 最大 8 MiB)で
  **事前作成**するようになりました。これにより 1〜4 MiB の隔離レコードの受け皿ができ、
  シンクは poison 行だけを隔離してストリーミングを継続します。seeder の `CreateTopic` IAM
  スコープも DLQ トピック名を含むよう拡張しました(DLQ 名は Debezium の topic prefix 配下
  ではないため)。反映には CDC コネクターの再デプロイ(plugin `v27`)が必要です。すでに稼働
  中のスタックは、既存の DLQ トピックの `max.message.bytes` を直接引き上げることで即時に
  復旧できます。

## v0.1.303

### 追加

- **CDC の DLQ 隔離ログに、失敗した行の主キー(primary key)を記録するようにしました。**
  移行担当者が poison イベントの元になったソース行を正確に特定して修正できるようにする
  ためです。これが重要なのは、**隔離されたイベントは自動では再試行されない**からです —
  sink は該当の Kafka オフセットを再消費せず、Debezium も発行済みの binlog イベントを
  再送しないため、誰かがソース側でその行を再度変更する(例:サイズ超過の LOB を縮めて
  `UPDATE` → 新しい binlog イベントが発生)まで、その行は恒久的に脇へ退けられたままに
  なります。ログ中の Kafka オフセットからソース行を逆引きすることはできませんが、主キーなら
  可能です。(隔離されたイベントより*後*のイベントは複製され続けます — permanent 失敗は
  poison 行だけを隔離し、オフセットはその先へ進みます。)

  Property 7(ログ/レポートに機微な行の値を出さない)を守るため、PK の**カラム名は常に**
  表示し、PK の**値はサロゲートキー(整数・UUID)の場合のみ**表示します。機微になり得る
  自然キーの値(例:メールアドレスやアカウント番号の PK)は `email=<withheld>` として伏せます。
  複合キーはカラムごとに判断します。PK は既存の隔離理由の文字列内に載って流れる(既存の SQL
  テンプレートと同じ方式)ため、DLQ パネルと永続的なアクティビティログにリーダー側の変更なしで
  表示されます。反映には CDC コネクターの再デプロイ(plugin `v26`)が必要です。

## v0.1.302

### 修正

- **CDC の DLQ 件数 /「隔離されたレコード(Quarantined records)」表示が、実際にはデッド
  レターキューに poison レコードが書き込まれていても、常に 0(空)と表示されていた問題を
  修正しました。** Fargate タスクロールはコネクターのワーカーログ
  (`logs:DescribeLogStreams` + `logs:GetLogEvents`)は読めましたが、DLQ の読み取り
  (`MskConnectController.dlq_errors`)は同じ `/msk-connect/<cdc-stack>-cdc` ロググループ
  に対して `logs:FilterLogEvents` を使用しており、その action が付与されていませんでした。
  実行時にこの呼び出しは `AccessDenied` を受け取り、リーダーがそれを握りつぶすため
  (`except Exception: return []`、設計上の fail-closed)、UI は CloudWatch の実際の内容に
  関係なく DLQ 件数を 0 と報告していました。ライブの Seoul デプロイに対して IAM ポリシー
  シミュレーションで確認済みです:`/msk-connect/mysql-dsql-cdc-stack-cdc` に対する
  `logs:FilterLogEvents` は `implicitDeny`、既に付与済みの 2 つの action は `allowed`
  でした。

  デプロイテンプレートの `ReadConnectorWorkerLogs` ステートメントに
  `logs:FilterLogEvents` を追加しました。リソース範囲(`/msk-connect/mysql-dsql-cdc-*:*`)
  は既に CDC ロググループを含んでいるため、ARN パターンは変更せず、不足していた action の
  みを追加しました。既存のデプロイに反映するにはスタックの更新が必要です。

## v0.1.301

### 修正

- **「Sink stalled」警告が、正常なパイプラインで書き込みバーストが終わった直後に誤検知として
  出る問題を修正しました。** `0.1.296` で追加したシグナルはソースとシンクのレートを**1 回の
  ポーリング**で比較していましたが、どちらも CloudWatch のトレーリングウィンドウ平均です:
  バーストが終わった瞬間、ソースは残余（および Debezium のハートビート — idle のしきい値が
  `0` ではなく `0.1` である理由）を保持する一方、シンクは適用するものがなく正当に静かになります。
  この過渡状態は本当の停止と区別できず、正常にレプリケーションしているパイプラインに赤い
  「changes are NOT reaching DSQL」警告と、永続アクティビティログの `FAILURE` 行を残していました
  （CDC のデモ負荷を生成中に実際に観測 — ターゲットの行数は増え続けており、
  `Commit of offsets timed out` は一度も出ていませんでした）。

  現在は、乖離が**連続 3 回のポーリング**（CDC ポーリング ~5 秒で約 10〜15 秒）続いた場合にのみ
  報告します。`sink_stalled` はポーリングごとの観測として残り、UI とアクティビティログは新しい
  `sink_stall_confirmed` を基準に動作します。検知能力は変わりません — 追い出されたコンシューマーは
  自力で復帰しないため本当の停止は恒久的であり、数ポーリング待つコストはありません。シンクが何かを
  送信した時点でカウントはリセットされ、レートが unknown になった場合もリセットされます
  （読み取れないメトリクスはデータ障害ではなく監視の障害です）。

## v0.1.300

### 変更

- **アプリスタックの既定イメージを `0.1.299` に更新**し、3 つのレジストリ(ECR Public および
  private の `us-east-1` / `ap-northeast-2`)すべてに発行しました。`0.1.298` と `0.1.299` は
  `deploy/cloudformation.yaml` のみの変更だったためイメージがビルドされておらず、既定値は
  `0.1.297` を指したままでした — コードは同一ですが、デプロイされるタグがプロジェクトバージョンより
  2 リリース遅れた状態でした。タグをリリースと一致させておけば、「実際にどのコードが動いているのか」を
  疑う必要がなくなります。本プロジェクトでは既に 2 度この問題で時間を費やしています(ソウルの
  スタックが 27 リリース遅れ、UI の表示バージョンが 7 リリース遅れ)。

## v0.1.299

### 修正

- **Cognito ログインが `/oauth2/idpresponse` で説明のない `500` として失敗していました: ALB に
  アウトバウンド HTTPS がなく、OIDC のトークン交換を完了できませんでした。**
  `EnableCognitoAuth=true` の場合、ALB は自身の ENI から Cognito ホスト UI
  (`/oauth2/token`、`/oauth2/userInfo`) を直接呼び出します。しかし ALB のセキュリティグループに
  `SecurityGroupEgress` を **1 つでも**宣言すると既定の allow-all egress が置き換えられるため、
  テンプレートに「ALB → タスクのアプリポート」のみを定義していた結果、ログインはコールバックまで
  進んだ後 `500 Internal Server Error` で失敗し、**アプリログは一切残りませんでした** — リクエストが
  アプリに到達すらしないためです。(初回の実 Cognito デプロイで「新しいパスワードの設定」段階で発生)
  テンプレートに `AlbHttpsEgress` ルール(443 → `HttpsEgressCidr`)を追加し、Cognito 有効時のみ作成
  します — 認証なしの ALB にアウトバウンド接続は不要です。テストで固定しました。

## v0.1.298

### 変更

- **アプリスタックの既定イメージを `0.1.297` に更新しました**(従来は `0.1.287`、10 リリース遅れ)。
  `ContainerImageUri` は公開済みの ECR Public イメージを既定値とするため通常のデプロイにビルドは
  不要ですが、その分、既定値が古いままだとこの値を上書きしなかった利用者に古いコードが黙って
  デプロイされます — `0.1.288` 以降のすべての修正が欠けた状態で。

## v0.1.297

### 修正

- **CDC シンクの CloudWatch モニターが、オフセットコミットの経路で実行されなくなりました — 観測するだけの
  はずのコミットをタイムアウトさせうる状態でした。** Kafka Connect は `SinkTask.flush()` をオフセット
  コミットの*内側*で呼び出し、そのコミットを `offset.flush.timeout.ms` で制限しますが、シンクはそこで
  テーブル別メトリクスを**同期的に** emit していました。`PutMetricData` はネットワーク呼び出しであり —
  初回呼び出しでは認証情報とエンドポイントの解決も行われ、cdc-stack ではモニタリング用 VPC エンドポイント
  なしで NAT ゲートウェイを経由します — CloudWatch が遅いとコミットの予算を使い切り、繰り返される
  `Commit of offsets timed out` として現れることがありました。ベストエフォートのモニターがレプリケーションを
  劣化させるという、まさに逆転した状況です。現在 `flush()` はそのウィンドウを単一のデーモンスレッドに渡し、
  即座に返ります。同時に実行中の emission は最大 1 つなので、遅い CloudWatch がウィンドウを溜め込むことは
  なく、スキップされても損失はありません — 各カウンターはアトミックに read-and-clear されるため、スキップ
  された分は次のウィンドウに繰り越されます。`stop()` は最後のウィンドウを従来どおりインラインで emit します
  (teardown はコミット経路ではなく、その値はデーモンスレッドと共に失われるため)。emission が再びインラインに
  戻ると失敗する Java テストで固定しました。

  `PLUGIN_VERSION` → `v25`(シンク jar を再ビルド。Debezium プラグインと seeder zip は変更なし)。v24 の
  worker-config 変更も併せて含まれるため、**CDC インフラの Delete + Deploy** 1 回で両方が反映されます。

## v0.1.296

### 修正

- **停止した CDC シンクを正常として描画せず、報告するようになりました。** ソースが変更を生成しているのに
  シンクが何も適用していない状態で、3 つのパネルがそれぞれ「正常」を主張していました — テスターがターゲットの
  行数を直接照会しないとレプリケーション停止に気づけなかった、まさにその原因です:
  - **Pipeline health** が "Streaming — changes are flowing" と表示していました。この判定は `idle` から
    来ており、`idle` は 2 つのレートの*どちらか*が 0 でなければ False になるため、ソース側のレートだけで
    正常と読まれていました。実はこの乖離はすでに画面上にありました(2 本のバー、"Source poll 5.00 rec/s" /
    "Sink send 0.00 rec/s") — その差を解釈するコードがなかっただけです。新しい `sink_stalled` シグナルが
    これを明示します: "Sink stalled — changes are NOT reaching DSQL"。さらに、この状況でもコネクタが
    `RUNNING` と報告されうること、シンクログで繰り返される `Commit of offsets timed out` を確認すること、
    送信レートが回復するまで切り替えないことを述べた error 通知を併せて表示します。`idle` は意図的に
    変更していません — cut-over の「drained」判定を担うため、この状況では False であり続ける必要があります。
  - **Stream lag** が緑色の "Caught up — no replication lag in the recent window." を表示していました。
    シンクは適用中のみ `ReplicationLagMs` を emit するため、*死んだ*シンクはデータポイントを生成せず、
    最も強い all-clear を受けていました。同じ入力が現在は "No lag data because the sink is applying
    nothing — this is a stall, not being caught up." と描画されます。
  - **Dead-letter queue** が depth 0 で緑の success バンドを表示していました。停止したシンクは隔離すべき
    レコードに到達すらしないため、0 は「何も失われていない」ではなく「何も試行されていない」を意味します —
    トーンを下げ、停止中は 0 が想定される値であることを明示します。

  停止は永続的なアクティビティログのイベントも記録します(`sink stalled` FAILURE に両方のレートを含め、
  復旧時に `sink recovered` SUCCESS)。数秒間隔のポーリングがログを溢れさせないよう、**状態遷移時のみ**
  記録します。新しい AWS 呼び出しはありません — すべて既に読み取っているメトリクスから導出されます。

## v0.1.295

### 修正

- **CDC シンクが `RUNNING` と報告しながら恒久的に停止する問題を修正しました: コンシューマーの
  poll/session タイムアウトを Kafka のデフォルトのままにせず、遅い DSQL 適用に合わせて設定します。**
  テスターが Start CDC の ~15〜20 分後にレプリケーションが完全に停止するのを観測しました — DSQL の行が
  まったく増えないのにコネクタは `RUNNING` で、ログには `Commit of offsets timed out` だけが繰り返され
  ていました。根本原因: シンクは 1 回の `SinkTask.put()` に最大 `SinkMaxPollRecords`(3000)件を受け取り、
  チャンク内のいずれかの行が permanent な SQL エラーになると、コネクタは意図的にそのチャンクを**行単位で、
  それぞれ 1 つの DSQL トランザクションとして**再適用します(poison 行を隔離し、正常な行は反映するため)。
  ラウンドトリップ ~50 ms ならその 1 回の呼び出しが ~450 秒になり、Kafka の `max.poll.interval.ms` の
  デフォルト 300000(5 分)を超えます。するとグループコーディネーターが**コンシューマーを追い出して**
  パーティションを回収するため、以降オフセットをコミットできません。シンクは `errors.tolerance=all` で
  動作し、Connect はコミット失敗を*警告するだけ*なので、タスクは死にません: コネクタは `RUNNING` のまま
  レプリケーションが死んだ状態で `Commit of offsets timed out` を繰り返します。シンクの worker config が
  `consumer.max.poll.interval.ms=900000`、`consumer.session.timeout.ms=60000`、
  `consumer.heartbeat.interval.ms=20000`、`offset.flush.timeout.ms=120000` を設定するようになりました
  (Connect の 5 秒というデフォルトも厳しすぎました — コミット経路がタスクの `flush()` を呼び、そこで
  モニターメトリクスを NAT ゲートウェイ経由で CloudWatch に送信します)。4 つはすべて cdc-stack の
  パラメータとして公開し、静かに退行しないようテストで固定しました。

  以前はテンプレートが、MSK Connect では `consumer.*` のチューニングができないと結論づけていました。それは
  per-*connector* の `.override.` 形式にのみ当てはまります(MSK Connect は
  `connector.client.config.override.policy` を除外)。**worker** レベルの許可リストには
  `consumer.max.poll.interval.ms`、`consumer.session.timeout.ms`、
  `consumer.heartbeat.interval.ms` が明示的に含まれます。逆のことを書いていた 2 か所のコメントを修正しました。

  `PLUGIN_VERSION` を**アーティファクト変更なしで** `v24` に上げます: `SinkWorkerConfiguration` は
  プラグインバージョンを名前に含む不変リソースであり、新しい設定がデプロイ済みスタックに届くには新しい
  トークンが必要です — つまりこの修正は Start CDC だけでは反映されず、**CDC インフラの Delete + Deploy**
  が必要です。マニュアル §7.2 に各タイムアウト値、Kafka のデフォルトと異なる理由、そして
  `SinkMaxPollRecords` を下げればスループットを損なわずに 1 回の `put()` に上限を与えられることを記載しました。

## v0.1.294

### 修正

- **1 KiB のキーサイズ上限を宣言された列幅から見積もって警告し、バイト見積もりがすべての文字列列を
  255 バイトとして数えないように修正しました。** Aurora DSQL は主キー — および各セカンダリインデックス
  — を**合計 1 KiB** に制限します(error 54000 `key size too large`)。8 列の上限と異なり、この制限は
  DDL ではなく **`INSERT`/`UPDATE` 時の値**に対して適用されるため、`varchar(2000)` のキーは正常に作成され、
  値が実際に長すぎる行でのみ失敗します。2 つの問題がありました:
  - これについて何も警告していませんでした。宣言された幅では収まりようがないキーが、移行中に行単位で
    発見されていました — PK の値が大きすぎると Full Load でその行が隔離され(CDC では dead-letter)、
    インデックスの値が大きすぎるとロード後の `CREATE INDEX ASYNC` が失敗します。Schema Conversion が、
    リスクのある各キーと最悪ケースのサイズを明示する **MANUAL の推奨**注記を出すようになりました。
    ブロックはしません — 宣言が広くても実際の値が短ければ問題なく移行できるため、変換を拒否すると誤検知に
    なります。
  - 見積もり側が **Aurora DSQL が文書化していない 255 バイトの列ごとのキー上限**を仮定していました
    (実際には `varchar` を 65,535 バイト、`char` を 4,096 バイトまでインデックス可能)。この仮定は
    両方向に誤りでした: 幅の広い単一列を過小に数え(`varchar(2000)` のキーが 255 点となり、複合キー
    ピッカーが収まりえないキーを許可)、幅の狭い列が複数ある場合を過大に数えていました
    (5 × `varchar(10)` が 1,275 点となり、~200 バイトを超ええないキーが却下)。現在は**宣言長 × 1 文字
    4 バイト**(utf8mb4 の最悪ケース)を用い、長さのない `text` は上限全体にフォールバックします。同じ
    存在しない 255 バイト制限を根拠にしていた prefix インデックスの警告も、文書化された 1 KiB の上限と
    エラーコードを引用するよう修正しました。

## v0.1.293

### 修正

- **Aurora DSQL の 8 列というキー制限を超えるキーを、Evaluation と Schema Conversion で検出するように
  なりました — 適用時(インデックスの場合は Full Load が全行を書き込んだ後)に失敗するのではなく。**
  MySQL はインデックスあたり最大 16 列を許可しますが、DSQL は **8** 列です
  (error 54011 `more than 8 column keys are not allowed`)。これを検査する箇所がありませんでした:
  8 列という定数はオプションの複合キーピッカーの検証内にのみ存在していたため、9〜16 列のキーを持つ
  ソースは Evaluation を問題なく通過し、変換も問題なく完了した後に失敗していました — 幅の広い
  **主キー**は `CREATE TABLE` が拒否されて何も移行されず、幅の広い**セカンダリインデックス**は
  ロード後の `CREATE INDEX ASYNC` で失敗しました。つまり数時間のロードが終わった最悪のタイミングです。
  今回から:
  - Evaluation に `TOO_MANY_KEY_COLUMNS` ルールを追加 — 主キーが超過する場合は **UNSUPPORTED**
    (データを一切ロードできない)、セカンダリインデックスのみ超過する場合は **MANUAL** — 該当する各キーの
    列数、発生するエラー、そして*いつ*失敗するかを明示します。
  - Schema Conversion が対応する注記を表示し、ロード後に必ず失敗する DDL を出力する代わりに、幅の広い
    `CREATE INDEX ASYNC` を**省略**します。これにより適用スクリプトは成功しうるものになり、どの
    インデックスが除外されたかが利用者に伝わります。
  - テーブルあたり 24 インデックスの上限判定が、実際に出力されるインデックスのみを数えるようになりました。
    省略された幅の広いインデックスのせいで生の数だけが超過しているテーブルについて、適用スクリプトが
    到達しえない超過を警告しなくなります。

  マニュアル §6.1(3 言語)に両方の制限を記載しました — 8 列のキー上限と、同様に未記載だった
  テーブルあたり 24 インデックスの上限。

## v0.1.292

### 変更

- **デプロイガイドと CloudFormation パラメータが Fargate タスクのサイジング方法を示すようになりました。
  デフォルト値の意味を OOM kill で知る状況を解消します。** `ContainerCpu` / `ContainerMemory` の
  デフォルト(`512` / `1024` MiB)は評価用のサイズですが、デプロイ時にそれを伝える箇所がなく、
  さらに `ContainerMemory` は Fargate の **ハードリミット** です — 超えるとカーネルがアプリログを
  残さずにタスクを終了させます。テンプレートのパラメータ説明(およびコンソールのラベル)が、メモリが
  ハードリミットであることと各サイズがどのワークロードに適するかを明示し、`DEPLOYMENT.md`
  (+ `.ko` / `.ja`)に有効な CPU↔メモリの組み合わせ表とワークロード別の推奨を含む**タスクサイジング**
  セクションを追加しました: 評価用は 0.5–1 vCPU / 1 GiB、実際の Full Load は 2–4 vCPU / ≥ 2 GiB、
  大きな LOB のロードや並列度の引き上げ時は ≥ 8 GiB。マニュアル §7.2
  (`07-performance-and-tuning`、3 言語)も控えめだったメモリの記述を同じ OOM を意識した案内に置き換え、
  そのセクションへリンクします。サイズ変更は再デプロイです — Fargate は実行中タスクのメモリを
  スケールしません。

## v0.1.291

### 追加

- **Full Load がコンテナのメモリ圧迫をログに記録するようになり、ECS Fargate の OOM kill を無言で
  見逃さず診断できるようになりました。** あるテスターが Full Load 中に OOM kill に遭遇しました:メモリが
  安定していた後、約 1 分でタスクのハード制限まで急上昇し、カーネルがタスクを kill しましたが、**アプリ
  ログが一切ありませんでした**(OOM kill は graceful shutdown ではない)。CloudWatch メトリクスのスパイクと
  ELB「Request timed out」だけが残りました。マルチプロセスロードのメモリは cgroup 全体(親 + すべての
  ワーカープロセス)であり、ワーカーごとの read-ahead キューと in-flight 書き込みバッチが広い/大きな LOB
  行に当たると制限まで上昇し得ますが、何も計測されていませんでした。今後は親の progress-drain スレッドが
  コンテナのメモリ cgroup(`/sys/fs/cgroup/memory.current` + `memory.max`、cgroup v2、v1 フォールバック;
  Fargate 外(ローカル/macOS)では静かな no-op — 新規依存なし)をサンプリングします:新しいメモリ
  high-water ごとに `INFO`(実行のピークを常に記録)、使用量が制限の約 80% を超えると `WARNING`(現在
  ロード中のテーブル名 + 対処:`full_load_table_parallelism`/`full_load_batch_parallelism` を下げる、大きな
  LOB カラムを除外する、メモリを増やして再デプロイ)を出します。80% の超過は **永続的なアクティビティログ**
  (`[full_load] memory pressure` イベント)にも記録され、UI のアクティビティタイムラインとダウンロード
  レポートに表示され、**タスクが死んでも残ります** — OOM kill はアプリと CloudWatch ワーカーログを一緒に
  消しますが、アクティビティログは永続します。値は出力しません(Property 7);WARNING はメモリが約 70% を
  下回った後にのみ再アームされ、しきい値付近を漂う実行がログを氾濫させません。

### 変更

- **CDC インフラのデプロイで誤った VpcId を入力したとき、リージョンへ誤誘導せず、VPC ID を指すメッセージを
  返すようになりました。** VpcId はツールが推論できない唯一の値なので入力ミスがよくある間違いで、既に
  プリフライトのネットワーク診断(VpcId から subnet を解決)が課金対象の CloudFormation 作成の前に早期に
  捕捉します。しかし、存在しない VPC と実在するが subnet のない VPC が同じ「No subnets found in VPC 'X'.
  Ensure the VPC is in the same region…」という文言を出しており、VPC が存在する前提で、単に id を打ち間違えた
  ユーザーを誤った方向へ導いていました。今後 `diagnose_cdc_network` は両者を区別します:VpcId が subnet を
  1 つも見つけられない場合、VPC の存在を確認(`describe_vpcs`)し、「VPC 'X' was not found in this account and
  region — check the VPC ID (a typo is the usual cause)…」または「VPC 'X' exists but has no subnets. Add
  subnets (in >=2 AZs…)」のいずれかを返します。本当に不確実な照会(`describe_vpcs` の権限エラー/スロットル)は
  「存在する」として扱い、無関係な API 障害が「VPC が見つからない」に化けないようにします — その場合は
  real-VPC メッセージへ進み、ブロッキングの submit 経路が API エラー自体を表示します。(プリフライトゲート、
  デプロイ時の失敗表面化、`ROLLBACK_COMPLETE` の削除→再デプロイ復旧は既に備わっており、今回は最も一般的な
  誤 VpcId のメッセージを精緻化するだけです。)

### 変更

- **CDC インフラのデプロイ所要時間の見積もりを実測に合わせて「~15-20分」から「~10-15分」に修正しました。**
  繰り返しの実デプロイで `infra` 作成全体(MSK Serverless のプロビジョニングが支配的)が ~10 分で完了して
  いましたが、デプロイ確認ダイアログ・prerequisite/オーバーラップ案内・プロビジョニングバナー・再デプロイ
  プロンプトがすべて ~15-20 分と表記しており、実際より待ち時間が長く読めていました。今後はオペレーター向けの
  文言をすべて ~10-15 分にし、ステージ別の進捗 ETA モデル
  (`_CDC_STAGE_ETA_SECONDS["infra"]["stack_create"]`)を 18 分から 9 分に下げて、ステージヒントと合計 ETA が
  ダイアログと一致するようにしました。依然として概算(AWS のプロビジョニングはアカウント・リージョン・時間帯で
  変動)なので、遅い実行はヒントを超過するだけで誤表示にはなりません。ティアダウン(削除)の見積もり(~15-25分、
  独自の実測根拠がある別経路)は変更していません。

### 修正

- **Full Load が特定の除外セットで既にデータを読み込んだ後は、oversized-LOB の除外を編集できないように
  なりました — `full_load_only` → `cdc_only` 経路の静かな split-brain を塞ぎます。** この除外は Full Load と
  CDC が共有するマイグレーション全体の単一選択です。Full Load 画面では読み込み後に正しくロックされます
  (`selection_lock_reason` の `has_job or status is DONE`)。しかし `full_load_only` のマイグレーションが
  ある列を除外して完了し(その列は `NULL` で読み込まれる)、オペレーターがレプリケーションを追加しようと
  マイグレーションタイプを `cdc_only` に切り替えると — full-load-only 完了後にツール自身が勧める経路 —
  カードが CDC ステップの場所へ移り、そのロック(`lob_exclusion_lock`)は CDC ストリーミング/インフラ
  デプロイ状態しか確認せず、「Full Load が既にこのセットでコミットした」条件が**ありませんでした**。その
  ため、デプロイ前のウィンドウでオペレーターがその列の**除外を解除**でき、すると CDC はスナップショット
  以降に変更された行についてその列を埋める一方、既に読み込まれた行は `NULL` のまま残り(静かな部分
  データ)、あるいは逆に、読み込まれた列に**除外を追加**すると CDC がその更新を破棄してターゲットが陳腐化
  しました。今後 `lob_exclusion_lock` は `full_load_committed` シグナル(`FULL_LOAD` ステップが `DONE`、
  または job が存在 — どちらもタイプ切り替えを越えて維持される)を受け取り、読み込みがコミットされていれば
  **両方向**でカードをロックし、唯一の正しい再スコープとして *Start over* を案内します(CDC スタックの削除
  では解除されません — 読み込みは実際にこのセットで実行された)。何も読み込んでいない純粋な `cdc_only`
  実行は影響を受けず(デプロイまで編集可能)、単一の `full_load_and_cdc` 実行も元々影響を受けません(カードは
  Full Load 画面に残りロックされる)。コミット済み読み込みロックの回帰テストを追加しました。

### 変更

- **デプロイテンプレートのデフォルト `ContainerImageUri` を現行リリースに更新しました
  (`public.ecr.aws/z0q0i9j0/mysql-dsql-migrator:0.1.287`)。** デフォルトが公開イメージより数リリース遅れて
  いたため、override なしで新規に `aws cloudformation deploy` すると古いアプリを pull していました。現在
  公開されている ECR Public タグを指すようになりました。

## v0.1.286

### 追加

- **アクティビティログが、Full Load のデータ経路だけでなく、すべてのステージにわたって旅程の重要な決定と
  判定を記録するようになりました。** ダウンロードした `migration_activity.log` が何を記録しているか監査した
  ところ、マイグレーションを*証明し締めくくる*ステージがほとんど欠けていました — ログは読み込みは記録して
  いましたが、結果が検証されたか、オペレーターが承認したかは残していませんでした。4 つのギャップを埋めます:
  - **Validation の判定(ステップ 4)。** 検証の実行が `[validation] validation started` イベント(モード +
    テーブル数)と `[validation] validation completed` 判定 — `MATCH`/`MISMATCH`、モード(ROW_COUNT vs
    CHECKSUM)、一致/不一致のテーブル数(reconcile 時は errored/missing/extra を含む)、失敗テーブル、
    cut-over 可否 — を記録するようになりました。クリーンな一致は `SUCCESS`、不一致は `FAILURE` で記録し、
    no-go がはっきり分かります。以前は identity-sync のみが記録され、判定自体は UI にしかありませんでした。
  - **Cut-over の確認(ステップ 5)。**「I've cut over」のクリックが、オペレーターが承認した release 状態を示す
    `[validation] cut over acknowledged` イベントを記録するようになりました — クリーンな一致、または明示的に
    ACCEPT したギャップ(恒久的に削除された行を承知の上で移行)。マイグレーションの結論は以前は記録されて
    いませんでした。
  - **Schema apply の実行サマリー(ステップ 2)。** 既存のオブジェクト単位の行に加えて、
    `[schema_conversion] schema apply started` と `schema apply completed` にロールアップ — 「N of M object(s)
    applied (C created, S skipped), F failed」 — を記録します(Full Load の run started/completed のブラケットと
    同じ)。
  - **Assessment の開始 + migration type。** Evaluation が `STARTED`「run assessment」イベントを記録するように
    なり(以前は成功/失敗のみ)、migration-type の選択(Full Load only / CDC only / both)が選択された時点で
    `[full_load] migration type selected` として記録されます — 実際の変更時のみで、リフレッシュでは再記録され
    ません。

  すべてのイベントは値を含みません(カウント・モード・テーブル名のみ、行の値はなし — Property 7)。

### 追加

- **Full Load のウォーターマーク(ギャップレスな CDC ハンドオフの整合点)がアクティビティログに記録される
  ようになりました。** ウォーターマークはスナップショットが反映する正確なソース位置 — 後の CDC キャッチ
  アップが再開する座標 — を固定しますが、これまではメモリ上の job レコードにのみ保存されていたため、
  ダウンロードした `migration_activity.log`(変更チケットに添付する成果物)には、マイグレーションがどの
  ソース時点をキャプチャしたかの記録がありませんでした。今後 Full Load はスナップショット直後に
  `[full_load] watermark captured` イベントを `INFO` で記録します:GTID があれば GTID(なければ
  `binlog_file:position`、それもなければバイナリログが off/制限時の「no coordinate available」)、
  スナップショットの UTC タイムスタンプ、カウントされたテーブル数、そしてそのカウントが近似の
  `information_schema` 推定かどうか。再実行も再開した元のウォーターマークを記録するため、再実行をまたいで
  監査証跡が完全になります。イベントはログ位置とタイムスタンプのみを含みます — 行の値はありません(Property 7)。

### 追加

- **除外された大きな LOB カラムがアクティビティログに記録されるようになりました — 意図的なデータ省略は
  マイグレーションの監査証跡に残すべきです。**「Oversized LOB columns」カードでカラムをチェックすると、
  そのカラムのデータは Full Load から除外されますが(ターゲットには `NULL` で到着)、アクティビティログには
  何も書き込まれず、ダウンロードした `migration_activity.log` だけではどのカラムが意図的に除外されたか
  分かりませんでした — ログは変更チケットに添付する成果物であるため、ガバナンス上の欠落です。行単位の
  quarantine は既にログ記録されており、カラム単位の除外も記録されるようになりました。Full Load の実行
  (および再実行は再実行したテーブルに範囲を限定)が、除外されたカラムごとに `[full_load] column excluded`
  イベントを `INFO` で(想定された、ユーザーが選択した省略 — 障害ではない)記録し、`table.column` を挙げて
  そのカラムがターゲットで `NULL` のままになることを明記します。該当テーブルの `load table` 行にも反映され
  ます — 例:`15 rows newly loaded (1 column excluded: content)`。イベントはカラム名のみを含みます(行の値は
  なし — Property 7)。

### 変更

- **DSQL ターゲット側の Full Load 失敗も、生のドライバーメッセージだけでなく「次に何をすべきか」を説明するようになりました(監査で発見 U6)。**
  テーブルごとの失敗経路はソース側のヒント(接続断、too-many-connections)しか付加しておらず、*ターゲット* エラー —
  楽観的同時実行の再試行予算の枯渇(`40001`)、テーブルあたりの構造的制限(`54000`、例: インデックス 24 超過)、
  制約/データ拒否(`23xxx`/`22xxx`) — は、エラーログ・アクティビティログ・インラインのテーブルメッセージに生の
  ドライバー文言として表示されていました。新しい `target_error_hint` が SQLSTATE を基準に(無い場合はすでに値が
  除去されたメッセージテキストにフォールバック)、ソース経路と同じ「何が起きたか / どう対応するか」の案内を付加します
  — 例:「OCC 再試行が枯渇 → 並列度/バッチサイズを下げて再実行、ロードは冪等」。行の値は一切表示しません(Property 7)。
- **`KEEP_INTEGER` 主キーの推奨が、cut-over 後に DSQL がキーを自動生成しないことを警告するようになりました(監査で発見 U5)。**
  `AUTO_INCREMENT` カラムの整数キーを維持すると変換はきれいに済みますが、Aurora DSQL はその上に identity/default を
  置きません — したがって DB がキーを生成してくれることを前提としたアプリケーションは、cut-over 後の insert で失敗
  または衝突します。Schema Conversion のメッセージがこれを明確に伝え、DSQL にキーを埋めさせたい場合は
  「Server-generated (IDENTITY)」戦略を案内します(従来はスループットの注記のみ)。

## v0.1.282

### 修正

- **ソースの `CHECK` 制約が黙って削除されなくなり、Evaluation で表面化されるようになりました(監査で発見)。**
  introspector が CHECK 制約を反映していなかったため、DSQL 関連の特徴が CHECK だけのテーブルが
  `AUTO`/「互換性の問題なし」と分類され、制約がターゲットで失われていました。今後は CHECK 制約を反映し
  (`TableDef.check_constraints`、SQLAlchemy の `get_check_constraints` 経由)、新しい
  `CHECK_CONSTRAINT_DROPPED` 評価ルールがそのテーブルを `MANUAL` としてフラグし、制約名を挙げて、ターゲット
  への手動再作成(式が DSQL 互換の場合)またはアプリケーション層での強制を推奨します。変換器は任意の CHECK
  式を自動変換しません(MySQL の式は DSQL と異なる関数/演算子を使う可能性があり、無条件のコピーは不正な DDL
  のリスク) — 目的は完全性です:ソース制約を表面化せずに削除しないこと(Property 8)。

## v0.1.281

### 修正

- **スキーマ変換の正確性修正(監査 C11, U1, U2, U3)。**
  - *C11 — `TIMESTAMP DEFAULT CURRENT_TIMESTAMP` のタイムゾーン.* MySQL `TIMESTAMP` は DSQL
    `timestamptz` にマッピングされますが、`CURRENT_TIMESTAMP` の既定値が `now() AT TIME ZONE 'UTC'`
    (naive)で包まれ、timestamptz 列がセッション TimeZone で再解釈して、既定値による挿入がオフセット分
    ずれていました。naive-UTC ラッパーは今後 DATETIME → plain `timestamp` ターゲットにのみ適用し、
    timestamptz は素の instant を保ちます。
  - *U1 — `TINYINT(1) UNSIGNED` の誤ラベル.* Evaluation が「boolean にマッピング」と表示(発生しない
    0/1 ロード失敗を警告)していましたが、変換器は `smallint` にマッピングします。assessor が unsigned
    形を除外し、変換器と一致させました。
  - *U2 — `TIME` の範囲.* MySQL `TIME` は継続時間(−838:59:59..838:59:59)、DSQL `time` は時刻です。
    範囲外の値は事前シグナルなくロード中に行単位で失敗していました。Schema Conversion が事前に警告する
    ようになりました(継続時間を格納する列は interval/text に再マッピング)。ENUM/BIT/YEAR と同じパターン。
  - *U3 — COMPOSITE_KEY での 24 インデックス上限の off-by-one.* インデックス上限の警告が COMPOSITE_KEY
    が追加する UNIQUE インデックスを無視していたため、ソースインデックス 23 個を composite key で変換すると
    25 個(> 24)になるのに事前チェックを通過し、ロード後に追加の CREATE INDEX ASYNC が失敗していました。
    変換で追加されるインデックスを数えるようにしました。

## v0.1.280

### 修正

- **CDC オフセットシーダーが、binlog ファイル名のロールオーバーで先行したコネクタを巻き戻さなくなりました
  (監査 C9)。** すでにウォーターマーク以上に先行したコネクタの再シードをスキップする no-clobber ガードが、
  binlog ファイル名を辞書順で比較していました。MySQL の binlog サフィックスはゼロ埋めですがロールオーバーで
  桁が増え(`mysql-bin.999999` → `mysql-bin.1000000`)、そこで文字列比較が反転し(`'1000000' < '999999'`)、
  先行したコネクタを遅れていると誤判定して再デプロイ時に巻き戻し、既にストリーミング済みの変更を再生して
  いました。今後は解析した数値の binlog シーケンスで比較します(解析不能なサフィックスのみ辞書順に
  フォールバック)。オフセットシーダー Lambda zip を再ビルドし `PLUGIN_VERSION` を `v23` に上げました
  (`PLUGIN_VERSION` の更新は CDC インフラの削除 + 再デプロイで反映されます)。

### 備考

- 監査 C10(composite-key の再キーイングで leading 列を変更すると行が重複しうる)はコード変更不要:
  composite-key 戦略は既に元の主キーに UNIQUE インデックスを発行するため、変更を伴う更新は静かな重複ではなく
  unique 違反 / DLQ イベントとして表面化し、不変性の要件は opt-in 時点で既に警告されています。

## v0.1.279

### 修正

- **Full Load のバッチ byte-cap が、サイズの偏ったバッチでも守られるようになりました(監査 C7/P1)。**
  単一の書き込みトランザクションが DSQL の 10 MiB 制限を超えないようバッチを分割します。従来の分割器は各
  バッチの**最初の行だけ**をサンプリングし、その外挿値が予算以下ならバッチの残り行の行単位バイトチェックを
  スキップしていました — そのため最初の行が小さく(空/NULL テキスト)後続行が大きい(BLOB/JSON)バッチが
  上限を大きく超えていました。下流の再帰分割で回復はされていましたが、公表された上限は黙って未適用でした。
  分割器は実際の累積バイト合計を保持し(各行を一度だけ推定して加算)、次の行が予算を超える時点で即座に
  flush します。単一の過大な行は引き続き自身のバッチを形成します。メモリはバッチ 1 つ単位で bounded を維持。

## v0.1.278

### 修正

- **検証の健全性:「match」なのに実際は異なるデータを通してしまう複数の経路を、閉じるか明示しました(監査 C1〜C6, U4)。**
  - *checksum トークン衝突(C4).* 各列の値を `|` セパレータで連結する前にエスケープ(`~`→`~~`, `|`→`~|`)し、
    `|` を含む値が列境界を越えて区切りをずらせないようにしました(`CONCAT_WS('|','a|','b')` と
    `CONCAT_WS('|','a','|b')` が両方 `a||b` になっていた問題)。NULL センチネルは偽造不能な `~N`
    (エスケープ済みの実値では決して生成できない)にし、旧 literal-`<NULL>` 対 SQL NULL の衝突を閉じました。
    エスケープは両エンジンでバイト一致し backslash-free です(以前 backslash 方式が MySQL/PG 間で食い違った)。
  - *DATETIME タイムゾーン(C3).* plain `timestamp`(DATETIME)の checksum 項を `AT TIME ZONE 'UTC'` なしで
    直接レンダーするようにしました — `timestamp without time zone` ではそれは no-op ではなく(セッション
    TimeZone を介して変換され wall-clock がずれる)、シフトを起こしていました。`timestamptz` は引き続き使用します。
    DSQL 接続に `TimeZone=UTC` も固定し、比較がセッション既定値に依存しないようにしました。
  - *正直なラベル/明示(C5, C1/C2, C6, U4).* readiness チェックは ROW_COUNT モードでは「Row counts match」
    (値は未比較)、CHECKSUM モードでのみ「Data identical」と表示し、後者では FLOAT/DOUBLE・JSON が値比較
    されないことを明示します。PK reconcile チェックは「No missing or extra records」に改名(値の同一性ではなく
    キー集合の検証)、composite/非整数 PK の脚注は ROW_COUNT モードで「row count only」と表示(旧「count/checksum」
    の過大表現を是正)。

## v0.1.277

### 修正

- **`FLOAT UNSIGNED` / `FLOAT(M,D) UNSIGNED` 列がテーブル全体の変換を中断させなくなりました。**
  sqlglot の MySQL ダイアレクトは `float unsigned` を単独の型として解析できず、それを含むテーブルが
  「自動変換できません」プレースホルダ(CREATE TABLE なし)に落ちていました — なのに Evaluation は依然
  AUTO/互換と評価し、運用者が診断できない矛盾でした(監査 B1)。近似数値型で unsigned は表現できず保存上の
  意味も持たないため、除去して `real` にマッピングします — `DOUBLE UNSIGNED` と同じ扱いです。整数の
  `UNSIGNED`(範囲拡張)と `DECIMAL UNSIGNED` は変更しません。
- **MySQL のプレフィックスインデックス(`KEY (col(N))`)が、黙って全列インデックスになりロード後に失敗する
  代わりに表面化されるようになりました。** Aurora DSQL にはプレフィックスインデックスの等価物がないため
  変換器は列全体をインデックスしますが、値が DSQL の約 255 バイトのインデックスキー上限を超える可変長列は、
  テーブルとデータが既にロードされた**後で** `CREATE INDEX ASYNC` が失敗し、事前のシグナルがありませんでした
  (監査 B2)。今後はソースからプレフィックス長を反映し(`IndexDef.prefix_lengths`)、Schema Conversion が
  インデックスと列を挙げた警告を表示するので、運用者は値が収まるか確認するか — 境界のある部分文字列の式
  インデックスに置き換えるか — をロード前に行えます。インデックス DDL は引き続き発行されます(警告は助言)。

## v0.1.276

### 修正

- **Full Load が、torn read を照合できないテーブルをリーダーシャーディングしなくなりました — 本番経路の
  クロスシャード torn-read データ損失の窓を閉じました。** リーダーシャーディングは大きなテーブルの読み取りを
  K 個の互いに素な PK 範囲に分割して並行ストリーミングし、各シャードが独立したタイミングで
  `START TRANSACTION WITH CONSISTENT SNAPSHOT` を開きます。ロード中にソースへ書き込みが起きると、複数行の
  ソーストランザクションがシャード間で裂かれることがあります(ある行はシャード A のスナップショットに、その
  兄弟行はまだシャード B にない)。これは CDC ストリームがスナップショット後の書き込みを照合する場合にのみ
  安全です。クリーンな **replace**(plain INSERT、CDC なし)や **非 CDC の append** には照合するものが
  ないため、単一リーダーで読む必要があります(スナップショット 1 つ = 1 時点のカット)。単一プロセス経路は
  replace のみガードし、非 CDC append のシャーディングは依然許可しており、さらに深刻なことに
  **マルチプロセス経路(テーブル並列度 > 1 のときの本番デフォルト)**は純粋に「単一整数 PK がある」だけで
  シャーディングを決め、replace/CDC 状態も `full_load_reader_shards` のオフスイッチ/上限も無視して replace と
  非 CDC append をそのままシャーディングしていました(監査 D1 + C12)。今後は両経路とも **CDC-coexisting の
  ときだけ**シャーディングし、マルチプロセスプランナはシャード数をワーカープール予算ではなく(ソース接続の
  上限でクランプした)`full_load_reader_shards` から導出します。シャーディングしないロードは変更なし。

## v0.1.275

### 修正

- **失敗した identity シーケンス同期が、成功として報告されなくなりました。** カットオーバー前に、ツールは各
  `GENERATED BY DEFAULT AS IDENTITY` シーケンスを移行済みの行の先へ進め(`RESTART WITH max+1`)、
  アプリケーションの最初の insert が重複キーに当たらないようにします。この `ALTER` は DSQL の楽観的並行性下の
  DDL であり(40001 / concurrent-DDL を送出しうる)、IAM トークンもセッション中に失効しうるのに、失敗が
  `except: pass` で握りつぶされ「このテーブルにはサーバ生成キーがない」と区別できなくなっていたため、
  カットオーバーのランブックが緑色の *"Done — no server-generated key needed advancing."* で描画していました。
  すると運用者が遅れたシーケンスの上にアプリを再ポイントし、同期が防ごうとしていた当の重複キー障害に
  遭遇しえました(監査 D2)。`sync_identity_sequences` は今後テーブルごとに区別された結果を返します —
  `int`(進めた)/ `None`(何もしない)/ `str`(`RESTART` **失敗**、値を含まない理由付き) — 新しい
  `partition_identity_sync` ヘルパーが分類します。すべての呼び出し元(カットオーバーボタン、検証の自動同期、
  Full Load / accept-quarantine のロード後同期)が失敗を表面化します:ランブックは成功行の代わりに
  **error** 通知("Identity sequence sync failed — do not cut over yet"、リトライ / 手動 `RESTART WITH`
  の対処付き)を表示し、アクティビティログに `FAILURE` で記録します。identity-sync のセットアップ例外
  メッセージも値を含まないサニタイザを通します(Property 7、v0.1.274 と一貫)。

## v0.1.274

### 修正

- **Full Load のエラーログが、失敗した行の列値をディスクに書き込まなくなりました (Property 7)。**
  ドライバ(psycopg)エラーの `str()` はサーバの `DETAIL:` / `Failing row contains (...)` 行を保持し、
  この行には問題となった行の列値(重複メール、トークンなど)が含まれます。この生テキストが quarantine
  レコード、テーブル単位の失敗メッセージ、永続 NDJSON アクティビティログ、そして(ミラーされる)
  CloudWatch にそのまま保存されていました。今後はすべてのロード失敗箇所(quarantine レコード、バッチ結果の
  `first_error`、テーブル単位の失敗ハンドラ)で単一行のサニタイザ(`safe_error_message`)を通します —
  実行可能な主メッセージ(`duplicate key value violates unique constraint "…"`)と SQLSTATE は保持し、
  値を含む `DETAIL` 行を除去します。従来の `" ".join(str(exc).split())` では不十分でした — DETAIL 行を
  1 行に折りたたむだけで値はそのまま残っていました。DEBUG 専用のアクティビティログのスタックトレースも
  同様に修正 — (値を含まない)スタックフレームと `Type: 先頭行` の末尾のみを保持し、`format_exception` の
  値を含むメッセージ行を除きます。

## v0.1.273

### 変更

- **特大 LOB 除外は、CDC インフラのデプロイ後にロックされる際、黙って固まるのではなく理由を説明するように
  なりました。** 以前は cdc-stack が存在すると(Stop CDC でスタックと MSK のコミット済みオフセットが保持
  される場合を含む)、除外チェックボックスがメッセージなしで無効化され、CDC を停止した運用者には理由のない
  凍結ボックスがバグのように見えていました。ロック自体は正しく、維持されます:すでにストリーミングした
  パイプラインで除外列を変更すると(再開オフセットは Stop 後も残るため)、移行済みの行と以降に処理される行が
  食い違うため、除外はインフラの存続期間中は固定されます。ボックスはその理由と唯一の安全な対処 — CDC
  インフラを削除して新しい構成で再デプロイ — を明示するようになり、これはテーブルピッカーが同じスタック
  フェーズでロックする方法と一致します。この説明は neutral トーンで表示されます(デプロイ済みパイプラインは
  想定内の状態であり警告ではありません)。CDC 開始点とテーブル選択の挙動は変更されていません。

## v0.1.272

### 追加

- **特大 LOB 列の除外がマイグレーション全体に適用されるようになりました — CDC だけでなく Full Load も
  この選択に従います。** 値が Aurora DSQL の 1 値あたり約 1 MiB 制限を超えうる MySQL の
  `mediumtext`/`longtext`/`mediumblob`/`longblob` 列を外すオプトインの「特大 LOB 列」コントロールは、
  これまで CDC キャプチャ(Debezium `column.exclude.list`)にのみ反映されていました。今後は単一の
  マイグレーション全体の選択になります。チェックした列は Full Load の INSERT 列リストと CDC キャプチャの
  **両方**から外れるため、ギャップレスなハンドオフをまたいで 2 つのデータ経路が食い違うことがありません
  (片方だけで外すと、暗黙の部分データが残ります)。Full Load を含むマイグレーションでは、このカードが
  Full Load 画面の**テーブル選択の直後・前提チェックの直前**に表示されるようになり、その列を運ぶロードの
  前に除外できます。CDC のみの場合はカードを CDC サブフローに残します(`column.exclude.list` プレビュー
  付き)。除外はストリーミング前に実効テーブルから列を落とすことで適用されます — エクスポーターの
  `SELECT` リストとインポーターの `INSERT` リストはどちらもそこから導出されるため — ソースからその列を
  読むことも、ターゲットへ書くこともありません。ターゲットのスキーマは引き続きその列を保持し(適用済み
  DDL から再作成)、既定値/NULL を取ります。**主キー列は決して除外されず**、**ロード可能性の前提チェックは
  除外後の列集合を評価します**。ターゲットで `NOT NULL` かつ既定値のない列を除外すると、ロード中に各バッチが
  失敗する代わりに、事前ゲートが正しく失敗します(もう埋められないため)。カードは**ロードがコミットされるまで
  編集可能**です(テーブルピッカーと同じ時点でのみロックされます — Full Load 開始、CDC ストリーミング、または
  CDC インフラのデプロイ時 — 読み取り専用チェックが実行されただけではロックされません)。チェック通過後に除外を
  変更すると、Run ボタンが「前提チェックを再実行してください」と新しく除外された列を挙げてブロックするため、
  古い合格状態のままチェックされていない列集合でロードが始まることはありません(テーブルピッカーと同じ非対称の
  ガード — 除外の解除は決してブロックしません)。既定の挙動は変わりません — チェックしない限り何も除外されず、
  特大の単一値は引き続き行単位で隔離(quarantine)されます。

### 修正

- **「Start Full Load」確認ダイアログが最初のクリックで開くようになりました。** 以前はダイアログ要素の
  生成と開く操作が 1 回のクライアント更新にまとめられ、Quasar の `QDialog` が開くアニメーションに必要な
  `false→true` の遷移を検知できず、最初のクリックが無視され、2 回目のクリック(要素が既に登録済み)でのみ
  表示されていました。開く操作を 1 tick 遅延させ、最初のクリックでダイアログが表示されるようにしました。
- **「Change migration type」ジャンプリンクが、他のナビゲーションボタン(Back / Next / Continue)と
  同じアウトライン枠線を持つようになりました** — 以前は flat スタイルで枠線がありませんでした。
- **「Start Full Load」直前のターゲットプローブが大幅に高速化しました(DSQL 接続数の削減)。** 選択した各
  テーブルの実際の主キーをテーブルごとに別々の接続で読んでいたため、N テーブルの選択で N+1 個の接続を開いて
  いました — DSQL の接続は毎回 IAM トークンの生成と(リージョン間の)TLS ハンドシェイク(1 個あたり約 1 秒)を
  伴い、これが確認ダイアログの表示に数秒かかっていた原因でした。主キーは全テーブルを**単一接続**で読むように
  なり(新しい `target_primary_keys`)、テーブル数に関係なくプローブを 2 接続に削減しました。ソウルリージョンの
  7 テーブルのスキーマで実測:主キー読み取りが約 9.5 秒 → 約 2.8 秒に短縮。

## v0.1.271

### 変更

- **カットオーバー前の identity シーケンス同期が、レンダー時の自動実行ではなく、Cut-over ランブックの明示的な
  「Sync identity sequences」ボタンになりました。** v0.1.270 はこの同期を Cut-over 画面のレンダーの
  side-effect として実行していました — ページを見るだけでクリックなしにターゲットへ
  `ALTER TABLE … RESTART WITH` が発行されており、これは good design ではなく(閲覧が書き込みを引き起こす)、
  「カットオーバーはオペレーターの明示的な行為」というこのステップの原則にも反します。ランブックは repoint
  ステップの直前に **「Sync identity sequences」** ボタンを表示するようになり、オペレーターが最終ドレイン/
  リロード後、repoint 前にクリックします。すべての identity キーを現在のターゲット `MAX(pk)` の先まで前進させ
  (冪等、何度クリックしても安全)、クリックが UI をブロックしないようバックグラウンドで実行し、結果(どのシーケンス
  が前進したか、または「前進が不要だった」)を表示します。これにより v0.1.270 が狙った安全網 — ランブックに
  到達してボタンを 1 回押せば、最後の Validation 以降に CDC が配信した行までカバーし、再検証を覚えておく必要が
  ない — を維持しつつ、レンダー時のターゲット書き込みを削除しました。(v0.1.270 はデプロイされておらず、本バージョン
  がこれを置き換えます。)

## v0.1.270

### 修正

- **Cut-over ランブックが開くときに identity シーケンスを最後にもう一度再同期し、クリーンなカットオーバーが
  「先に再検証する」ことを覚えているかどうかに依存しなくなりました。** Validation はすでに
  `GENERATED BY DEFAULT AS IDENTITY` シーケンスを現在の `MAX(pk)` の先まで再同期しますが(v0.1.266)、
  それは最終 CDC ドレイン後にオペレーターが検証を実行した場合のみです。その最後の検証の*後に* CDC が配信した
  行があると、シーケンスが遅れたまま残り、カットオーバー後のアプリの最初の INSERT が衝突(重複キー、
  SQLSTATE 23505)します — count/checksum は一致するため、カットオーバー後にのみ顕在化する静かな失敗です。
  Cut-over ステップは、ランブックが開く時点(release が clean または accepted)で best-effort の identity
  シーケンス再同期を実行するようになりました — オペレーターがアプリを repoint する直前、そしてターゲットの
  `MAX(pk)` が最終確定する、ツールが制御する最後のポイントです。verdict ごとに 1 回実行(再検証で再武装)され、
  検証済みのテーブルに対してバックグラウンドで現在の `MAX(pk)` を基準に行います。ターゲットカタログの
  `is_identity` により identity でないテーブルはスキップします。ランブックに到達するだけで十分になり、
  Validation を再実行する必要はありません。(「I've cut over」確認時に同期する案の代わりに選択 — その時点では
  アプリがすでにライブのため、最初の衝突を防ぐには遅すぎます。)

## v0.1.269

### 修正

- **隔離(quarantine)ギャップの受け入れ時にも identity シーケンスを同期するようになりました — v0.1.268 が
  「ロード後に受け入れる」フローに残した穴を塞ぎます。** v0.1.268 はロードが*すでに受け入れ済みの状態で実行*
  されたときにシーケンスを同期しましたが、実際のワークショップのフローは逆です:まずロードが実行され(まだ何も
  受け入れていない → `_finalize_run` は incomplete と見なして同期をスキップ)、その後ユーザーが
  **「Accept quarantined rows & continue」** をクリックしますが、このボタンはステップを完了扱いにして CDC を
  解除するだけで、同期をまったくトリガーしませんでした。その結果 `GENERATED BY DEFAULT AS IDENTITY` キーが
  `nextval` = 1 のまま、すでに移行済みの id が存在し、カットオーバー後のアプリの最初の INSERT が衝突(重複
  キー、SQLSTATE 23505)しました — 0.1.268 でも実イベントで再現。受け入れアクションはマイグレーション範囲全体
  に対してバックグラウンドで identity シーケンス同期を投入し、現在のターゲット `MAX(pk)` を基準に合わせます
  (隔離された行は恒久的に破棄されるため最終値)。ターゲットカタログの `is_identity` により identity でない
  テーブルはスキップします。ロード時の同期(クリーン/ロード時受け入れ)と検証時の再同期(v0.1.266)と併せて、
  ロードを完了するすべての経路でシーケンスが前進するようになりました。

## v0.1.268

### 修正

- **隔離(quarantine)を受け入れた Full Load の後にも identity シーケンスを同期するようになりました(完全に
  クリーンなロードのときだけ行っていたのを改善)。** ロード後の identity シーケンス同期(=`GENERATED BY
  DEFAULT AS IDENTITY` キーをロード済みの `MAX(pk)` の先まで前進)は、完全クリーンな完了パスでのみ実行されて
  いました。1 行でも隔離されると — 恒久的に破棄、例: DSQL の 1 値あたり約 1 MiB 制限超過 — 実行は「隔離受け入れ」
  パスで完了しますが、このパスが**同期せずに**戻るため、シーケンスが開始値(`nextval` = 1)のままになっていました。
  その結果、カットオーバー後にアプリの最初の自動 INSERT が移行済みの id と衝突し、重複キー(SQLSTATE 23505)で
  失敗しました。隔離された行は恒久的に破棄され、後から埋められることはないため、現在の `MAX(pk)` が最終値であり、
  それを基準に同期するのが正しい動作です — 同期ゲートを「完全クリーン」ではなく `real_failed == 0`(隔離受け入れを
  含む)に緩和しました。本当の部分失敗(`real_failed > 0`)は引き続き同期をスキップします(後続のリトライが行を
  追加し得るため)。これは v0.1.266 の「検証時の再同期」を補完します:以前はギャップを受け入れたロードが検証を
  スキップして直接カットオーバーするとそのセーフティネットを失っていましたが、今はロード時点で同期が実行されます。

## v0.1.267

### 修正

- **`bigint unsigned` の AUTO_INCREMENT キーをサーバー生成 IDENTITY に変換する際、範囲が狭まることを
  警告するようになりました(暗黙的に処理しない)。** Aurora DSQL の identity 列は `bigint` である必要が
  ありますが、`bigint unsigned` は全範囲 `0..2^64-1` を保持するため `numeric(20,0)` にマップされます —
  したがって identity にすると `bigint` の `0..2^63-1` に狭まります。新規生成される id には影響しませんが、
  *既存の*ソース値が 2^63-1(9223372036854775807)を超える場合は収まらず、その行が Full Load で数値範囲
  超過エラー(SQLSTATE 22003)で失敗します — ロード時まで顕在化しない実質的な失敗です。変換は正確なしきい値と
  安全な代替(ソース PK を維持、または UUID キーを使用)を明記する個別の LOSS 警告を出すようになり、スループット
  の助言と混ざらず Schema Conversion の「gaps」セクションに表示されます。無損失の拡張(`int`/`bigint`/
  `int unsigned` → `bigint`)は変更なくこの警告を出さず、ソース PK を維持すれば `bigint unsigned` は全範囲を
  持つ `numeric(20,0)` のままです。

## v0.1.266

### 修正

- **Identity(AUTO_INCREMENT)シーケンスを検証(Validation)時に再同期し、Full Load + CDC
  マイグレーションでカットオーバー後に発生し得た重複キー問題を防ぎます。** `GENERATED BY DEFAULT AS
  IDENTITY` キーの場合、Full Load と CDC の両方が*明示的な* id を挿入しますが、明示的な id は identity
  シーケンスを前進させません。Full Load はロード完了時点でシーケンスを同期済みですが、その後 CDC が挿入を
  続けるため、カットオーバー時点ではシーケンスが実際の `MAX(pk)` より再び遅れ、カットオーバー後のアプリの
  最初の自動 INSERT が重複キー(SQLSTATE 23505)で失敗し得ました。これは最悪の失敗形態でした — 行数・
  チェックサムは一致するため Validation はクリーンに通過し、ソースが凍結されたカットオーバー後にのみ顕在化
  します。今後は全体検証の実行時に、すべての identity テーブルに対して冪等な `ALTER TABLE … ALTER COLUMN
  … RESTART WITH max(pk)+1` を再実行します(ターゲットカタログの `is_identity` で判定するため、identity
  でないテーブルには触れません)。検証は CDC ドレイン後、カットオーバー直前にオペレーターが通る手順であり、
  そのときがターゲット `MAX(pk)` が最終確定する時点です。シーケンスが前進した場合、結果画面に「Identity
  sequences advanced for cut-over」の通知と新しい `RESTART WITH` 値を表示し、CDC カットオーバー
  ランブックの最後の「再検証」手順もこの動作を明記します。比較自体は読み取り専用のままで、シーケンスの前進は
  レポートを失敗させない別個の(報告される)ターゲット書き込みです。

## v0.1.265

### 追加

- **Schema Conversion の主キーピッカーが AUTO_INCREMENT テーブルに「Server-generated (IDENTITY)」
  タイルを提供するようになりました。** コンバーターには既に identity 戦略(`BIGINT ... GENERATED BY
  DEFAULT AS IDENTITY (CACHE 65536)`)が end-to-end で実装されており — Full Load 後の identity
  シーケンス同期まで含む — ただしターゲット DDL を手動編集しないと到達できませんでした。単一カラムの
  AUTO_INCREMENT キーの場合、ピッカーに 3 つ目のタイルが表示され、ワンクリックでこの戦略を適用します。キーに
  ギャップ・緩い順序が生じる(各 DSQL ノードが独自の値ブロックを引く)旨の注意書きを併記し、Full Load は
  引き続きソースの id を保持します。これは AUTO_INCREMENT の最も忠実な移植であり、データ経路をそのまま維持
  します(`BY DEFAULT` によりローダーがソースの id を挿入可能)。タイルは適用可能な場合(単一カラムの
  AUTO_INCREMENT キー)にのみ表示され、選択は複合キーの選択と同じ編集済み DDL フィールドに保存されるため、
  別途の状態を持たずに再開(resume)安全です。
- UUID はピッカータイルとして**提供しません**: UUID 戦略はキーカラムを `uuid` に再型付けしますが、本ツールの
  Full Load はソースの整数 id からそのカラムを埋められない(int→uuid の挿入が失敗)ため、ここで露出すると
  データマイグレーションを壊れたロードに誘導してしまいます。スキーマのみ/グリーンフィールド用途では、手動 DDL
  編集を通じて引き続き利用できます。

## v0.1.264

### 変更

- **Validation の「Validating」カードに「Migration type」の行を表示しなくなりました。** 検証はソースと
  ターゲットを比較する純粋な処理で — エンジン(`validator.validate`)はマイグレーションタイプを引数に取らず、
  データがどの経路(Full Load / CDC)で入ってきても同一に動作します — タイプがこの画面の動作を変えることは
  ありませんでした。さらにセッションは最後に選んだタイプしか記録しないため、Full Load → CDC only の順で
  進めた場合「CDC only」だけが表示され、実際に何が移行されたかを誤って伝えていました。マイグレーション
  タイプは Data Migration ステップと上部のバナーで既に伝えているため、ここでは削除しました。(カットオーバー
  ランブックとドリフト判定は引き続き CDC 使用の有無で分岐し、そのロジックは変更していません。)

## v0.1.263

### 変更

- **Validation 結果画面のセクション間に小さく表示されていた、不要なキャプションを 2 つ削除しました。** (1)
  「For a definitive zero-loss verdict, quiesce the source first」アラートをギャップ復旧カードから
  削除しました — スナップショット以降にソースが変化したか、およびソースの書き込みを止めて CDC をドレインして
  から再検証するという案内は、専用の「Source changes since the comparison」セクションが既に扱っているため、
  復旧カードにも載せるのはセクション間の重複でした。(2) オプションブロック下部の「Changing options applies
  on the next run — use Re-run (top right) to apply them.」の行を削除しました — オプションブロックは
  明らかに実行前の設定エリアで、Re-run ボタンは常に右上に表示されています。(3) 検証結果の下の「Completed in
  Xs」実行時間キャプションを削除しました。実行中に表示されるグレーの「Options apply to the next run.」の
  注記は残します — 実行中にトグルが無効である理由を説明するためです。

## v0.1.262

### 修正

- **Validation のテーブル別結果表の Result 列が常にダッシュ(—)で表示されていた問題を修正し、各行に
  match / mismatch / ERROR バッジが表示されるようになりました。** Result 列は失敗行を上に並べるため整数キー
  (`result_sort`)でソートしますが、色付きバッジのスロットがその列のフィールド値 — つまり整数 — を
  `{text, color}` バッジペイロードであるかのように読んでいました。整数には `.text` がないため、すべての行が
  「—」プレースホルダーにフォールバックしていました。Result には行から直接バッジペイロードを読む専用の
  セルスロットが用意され、列は引き続き `result_sort` でソートします(失敗・エラー行は今も先頭にソート)。
  行数(row-count)とチェックサム列は変更していません。

## v0.1.261

### 変更

- **Cut-over readiness カードが同じ説明を 3 回繰り返さなくなりました。** ギャップが完全に説明された
  場合、カードのリードインが既に「下の Heads-up 項目はすべてマイグレーションが報告した削除行」と
  述べているのに、「Data identical」と「No mismatched records」チェックがそれぞれ「…is exactly the
  N rows dropped during the migration — already reported, not new data loss」という末尾を再度付けて
  いました。現在はリードインがカバーする場合 (完全説明) はチェックごとの末尾を省略し、各チェックには
  数値の事実のみを残します。部分的に説明されたランにはリードインがないため、チェックが末尾を保持して
  原因を自ら伝えます。セクション間の繰り返し (判定、テーブル別など) はそのまま — その冗長性は各
  セクションを独立して読めるようにするためです。

## v0.1.260

### 変更

- **「まずソースを停止する」注意書きが、恒久的ギャップで clean match を約束しなくなりました。**
  この注意書き (ライブのソースドリフト時に表示) は両方の復旧分岐に共通で適用されますが、末尾の
  「re-validate — a clean match then truly means no data was lost」は、未説明でロード可能な
  ギャップでのみ真です。完全に説明されたギャップでは、それらの行が恒久的な Aurora DSQL 制限を超え、
  何をしても欠落したままなので、凍結して再検証しても clean match には到達できません — この約束は同じ
  カードの「これらの行はそのまま保存できない — 値を縮小するか受け入れる」と矛盾していました。現在、
  末尾は分岐対応です: 完全説明 →「再検証して他にドリフトした行がないか確認 — 説明済みギャップは値を
  縮小するか受け入れるまで残る」; 未説明 → 従来の clean-match 文言 (そちらでは正しい目標)。ドリフト
  ゲート自体は変更ありません。

## v0.1.259

### 変更

- **復旧セクションのタイトルとアイコンが、acceptable なギャップの内容と一致するようになりました。**
  v0.1.258 はセクション本文をギャップが完全に説明済みかで分岐しましたが、見出しはレンチアイコンの
  「How to recover」のままでした。完全に説明されたギャップでは行をそもそも保存できず、受け入れが正当な
  最終選択であるため、「recover」・レンチが決定を修理のように見せ、判定バナーおよびセクション本文
  (「shrink the value or accept the gap」) と矛盾していました。現在、完全説明ケースは Cut over
  ステップと同一の見出し・アイコン「Acknowledge the known gap」/ fact_check を使い、2 つの画面が同じ
  語彙で話します。本当に未説明の (ロード可能な) ギャップは、1 テーブルが説明済みで別テーブルが実損失の
  mixed ケースを含め、「How to recover」とレンチを維持します。

## v0.1.258

### 修正

- **「How to recover」セクションが、acceptable (完全に説明済み) なギャップを誤った修正へ誘導して
  いました。** 欠落行すべてがマイグレーションが既に報告した削除行 — 恒久的な Aurora DSQL 制限
  (例: ~1 MiB の値上限) 超過 — の場合、Full Load を再実行しても再び隔離されるのに、recovery
  セクションは「Re-run Full Load + CDC to backfill the gap. Full Load は欠落行のみ埋める」と
  Stop CDC → reload → 再開のランブックを描画していました。これらの行については事実と異なり、真上の
  判定バナーとも矛盾していました。現在はギャップが完全に説明済みかで分岐します: 恒久隔離ギャップには
  「これらの行はそのまま保存できない」と伝え、2 つの実際の経路 — ソース値を上限未満に縮小 (例: 大きな
  オブジェクトを Amazon S3 へ移動) してから reload、またはギャップを受け入れて進む — を示し、reload
  ランブックは省きます。本当に未説明の (ロード可能な) ギャップは、1 テーブルが説明済みで別テーブルが
  実損失である mixed ケースを含め、従来の reload ランブックをそのまま受け取ります。
- **判定バナー本文も「reload で完全一致」という含意を持っていました。** 現在は「reload だけでは
  解決しない — DSQL が元の値を保存できないため」を先に述べてからソース値の縮小またはギャップ受け入れを
  案内し、recovery セクションおよび Cut over ステップと整合します。

## v0.1.257

### 変更

- **Validation の復旧セクションの「まずソースを停止する」注意書きが、実際にドリフトがある場合のみ
  表示されるようになりました。**「How to recover」は no-go セクションで、残っている問題は説明されない
  実際の不一致であり、修正は順序化された Full Load 再ロード手順です。ソースを止めるという助言がこの
  画面に適切なのは、ライブドリフトによって不一致の一部が in-flight である可能性がある場合
  (再ロードが動く標的を追いかねない場合) だけです。この通知はドリフトがなくても `info` として無条件に
  描画され、具体的なギャップを修正する画面に一般的なカットオーバーの余談を添えていました。その
  フォールバックを削除します。ドリフトがない場合の停止案内はソース変更セクションと Cut over ステップが
  既にcarrying しているため、これは助言ではなく重複を取り除くものです。

## v0.1.256

### 変更

- **Validation の判定が、acceptable なギャップを「blocked」と呼ばなくなりました。** すべての差分が
  マイグレーションが既に報告した削除行と正確に一致する場合、ツールはこの状態を *acceptable*
  (ギャップ承認後カットオーバー可能) と分類しますが、黄色い判定ヘッダーは「Cut-over blocked only
  by rows dropped during the migration」と表示していました。「blocked」は赤レベルの「完全停止」を
  意味する語で、ツール自身のゲートと矛盾し、実際の赤い「Not ready」判定より深刻に読め、同じ状態を
  「Every difference is explained」と呼ぶ Cut over ステップとも食い違っていました。現在ヘッダーは
  決定を明示します —「Every difference is explained — accept the gap or fix the source and
  reload」— Cut over ステップと揃え、2 つの画面が同じ状況として読めます。緑の「Ready for
  cut-over」と赤の「Not ready for cut-over」ヘッダーは変更ありません。
- **Cut-over readiness パネルが、判定と結び付けるリードイン 1 行で始まります。** v0.1.255 以降、
  このパネルは最後 (証拠の後) に描画されるため、「Heads-up」の行が新しい弱い信号のように読める
  可能性がありました。すべての差分が既知の削除行である場合、パネルは「Same conclusion as the
  verdict above — nothing unexplained. Each 'Heads-up' item below is the same rows the
  migration already reported dropping, not a new problem.」で始まります。(未説明の差分がない場合
  のみ表示)

## v0.1.255

### 変更

- **Validation のセクション順序が、要約ではなく根拠を先に示すようになりました。** no-go の際、
  「How to recover」と「Cut-over readiness」チェックリストが、その判定の根拠となる比較結果より*上*に
  表示され、修正方法と要約が「なぜ」より先に来ていました。判定 (上部バナー) とその復旧案内は
  見出しの回答として一緒に残しつつ、根拠から要約される readiness チェックリストはその後ろに移動
  します: 判定 → 復旧方法 → 注意が必要なテーブル → テーブル別結果 → orphan レコード → ソース変更 →
  **cut-over readiness** → エクスポート。上から下へ読むと「カットオーバーできるか?」「何をすべきか?」
  「なぜ?」、そして最終集計、の順になります。

## v0.1.254

### 修正

- **Full Load 後の Validation/Cut over ステップで、マイグレーションタイプのバナーが「CDC only」と
  表示されていました。** バナーは「one journey」ヘッダーに従い全ステップに表示されていましたが、
  セッションのマイグレーションタイプは 1 つだけです — そのため案内された経路 (Full load only を
  実行後「CDC only」に切り替えて既存のターゲットへストリーミング) をたどると、以降のステップで
  「Migration type: CDC only」と「no Full Load in this session」という説明が表示され、直前に行った
  ことと矛盾するのに、その画面では訂正のしようがありませんでした。現在バナーはセレクタのある
  Data Migration ステップにのみ表示され、そこではラベルが常に現在の状態と一致します (Full Load
  実行中は Full load only、切り替え後は CDC only)。ステップ進捗表示は引き続き全ステップで連続性を
  提供します。

## v0.1.253

### 修正

- **CDC 削除中の seeder ENI 待機区間で、ログが依然として約 18 分間空白でした。** v0.1.251 で
  レポート機能を追加しましたが、インターフェース数が*変化したときのみ*記録していたため、実測された
  ティアダウンでは「MskCluster DELETE_COMPLETE」(02:46) → 何もなし → 「Seeder network
  interfaces released.」(03:05) となりました。操作者は終わってから状況を知ることになり、この機能が
  解消しようとしていた「停止して見える」症状がそのまま残っていました。現在は数が変わらなくても
  約 2 分ごとに再報告し、経過時間を併記します (「Waiting for AWS to reclaim 2 seeder network
  interfaces — 6 min so far」)。そのため回収に時間がかかっても進行中であることが分かります。
  その間隔内の高頻度ポーリングは 1 行のみに留まるため、スタックイベントが埋もれることはありません。

## v0.1.252

### 修正

- **CDC インフラを削除しても、パイプラインがまだストリーミング中のように見えていました。**
  「Delete CDC infrastructure」を押すと削除が始まりますが、CloudFormation はコネクタを即座に
  削除しないため、約 20 分の削除中ずっと検出は両コネクタを RUNNING と報告し続けました。その結果、
  カード本文は「Deleting infrastructure」なのに隣に緑色の **「Streaming」** バッジが並び、
  Live status パネルとその中の dead-letter queue、テーブル別マイグレーション状況の表までが画面に
  残り、解体中のパイプラインのレプリケーション数値を表示していました。現在は操作者が要求した
  ティアダウンが、あと 1〜2 分だけ真であるコネクタ状態より優先されます: バッジは「Deleting…」
  (MSK を残す Stop CDC は「Stopping…」) となり、3 つの監視ビューはティアダウン完了まで非表示に
  なります。3 つは 1 つの表示条件を共有するため食い違うことがなく、Start CDC 実行中は引き続き
  表示されます — そのランプアップ時が最も必要な時点です。

## v0.1.251

### 追加

- **CDC インフラ削除時に seeder ネットワークインターフェースの回収状況を deploy log に表示します。**
  削除で最も時間がかかる区間は、MSK クラスターが消える前に AWS が VPC 内 offset-seeder Lambda の
  ENI を解放する時間 (約 15-20 分) で、その間 CloudFormation はイベントを出さないため、ログが停止
  したように見えていました。現在は削除待機中にその ENI を読み取り専用でポーリングし、変化時のみ
  ログ出力します — 残っている間は「Waiting for AWS to reclaim N seeder network interface(s)…」、
  すべて解放されると「Seeder network interfaces released.」— そのため静かな区間でも何を待っているかが
  分かります。このためアプリスタックの CDC deploy role に `ec2:DescribeNetworkInterfaces`
  (読み取り専用) を追加しました。CDC インフラの再デプロイは不要です。

## v0.1.250

### 修正

- **CDC インフラ削除で、超過し続ける正確な ETA を表示していました。** ステージ進捗カードが「est.
  ~5 min remaining」と表示していましたが、削除は MSK クラスターが消える前に AWS が VPC 内 seeder
  Lambda の ENI を回収する時間に左右されます — 予測不可能で、実測では推定を大きく超えます — その
  ため 4 倍短いカウントダウンが停止した UI のように見えていました。現在、削除はステージ別 ETA
  ヒントなしで正直な上限 (「can take up to ~20 min」) を表示します。タイミングが安定している他の操作は
  カウントダウンを維持します。

## v0.1.249

### 変更

- **テーブル別 Consistency 列: それを埋める Refresh ボタンと結び付けました。** Consistency 判定は
  source/target の行数と high-water PK から計算され、それらは明示的な「Refresh source/target
  counts」操作 (意図的に自動ポーリングしない、ソースをスキャンする COUNT(*)) からのみ得られます。
  ボタンを押すまで各行の Consistency は「refresh to check」と表示され、これは利用者が自分で結び
  付ける必要のあるボタンを指していました。現在は表の上の info 通知が、最初の読み取り前にはその
  リンクを明示し (「Consistency 列は『Refresh source/target counts』を押すまで『refresh to check』と
  表示されます」)、読み取り後はその案内を外します。列とボタンを残す価値があるか検討しました:
  この列は Validation の厳密な検査とは異なるリアルタイムのカットオーバー信号であり、それを埋めるのが
  このボタンです — 2 つは 1 つの機能なので両方を残し、その関係を削除せずに明示しました。

## v0.1.248

### 修正

- **CDC ステップの見た目: 「Live status」セクションと折りたたみパネルに枠線がありませんでした。**
  CDC 開始前、「Live status」は空のチャートと「コネクタが検出されると表示されます」というむき出しの
  グレーの行の上に枠線のない見出しとして描画され、周囲の枠付きカードと調和しない空白でした。現在は
  CDC が開始されるまでセクション全体を非表示にし (テーブル別表と同様)、表示後もまだ起動中の状態の
  案内は適切な枠付き info 通知として表示します。また、折りたたみパネル (Connector configuration、
  cdc-stack パラメータファイル、Delete CDC infrastructure、Infrastructure inputs、デプロイログ
  など) に枠線がなく、カードセクションの隣でスタイルのない見出しのように見えていましたが、現在は
  design system の単一の `EXPANSION_PANEL_CLASSES` 枠線トークンを共有します。

## v0.1.247

### 修正

- **CDC インフラの作成中も migration type を切り替えられていました。** 作成処理はコネクタを作らず
  何もストリーミングしないという理由で除外されていましたが、それは「選択が自由」ということとは
  違います: これは課金対象の Amazon MSK クラスターをプロビジョニングする約 15-20 分の処理であり、
  進捗表示と「Delete CDC infrastructure」の操作はどちらも CDC サブステップにあります —
  「Full load only」に切り替えるとそのサブステップ自体が消えるため、アカウント内でクラスターが
  作成され続けているのに、進捗も完了通知も削除手段も画面に無い状態になります。ツール内部も
  一貫していませんでした: oversized-LOB 除外は既にインフラ作成中はロックされます。現在はその処理の
  実行中はタイプがロックされ、コストと操作の場所を示し、処理が終われば再び解放されます
  (アイドル状態のインフラは依然として利用者が引き受けるトレードオフです)。
- **CDC ステップの「Per-table migration status」テーブルが CDC 開始前に表示されていました。**
  CDC サブステップが表示されると同時に — インフラ作成中もずっと — 現れていましたが、その時点では
  コネクタが無いため CDC の全列 (Stream lag、Quarantined、Inserts/Updates/Deletes、Consistency) が
  必然的に空であり、「CDC が動作中で何も複製していない」と読めてしまいました。現在は CDC が実際に
  開始された後に表示され (上のライブステータスパネルと同じ基準)、コネクタが約 10-20 分の起動を
  終えた後ではなく Start CDC を押した時点から表示されます。情報の欠落はありません:
  Full Load 独自のテーブル別表は Full Load ステップに残ります。

## v0.1.246

### 修正

- **「Accept quarantined rows & continue」をクリックした後も、赤い「Migration failed」バナーが
  残っていました。** 隔離行の受け入れは、操作者がまさにそのエラーを解決する行為です — Full Load が
  DONE になり、当該ステップは「Full Load complete — with an accepted gap」を表示します — にも
  かかわらず、生の `FullLoadIncompleteError` がその上に固定されたままでした。1 つの画面が 3 つの
  判定 (失敗 / ギャップを受け入れた完了 / DONE) を同時に示し、操作者が既に対処した事柄を再び問題として
  提示し、たった今従った「'Accept quarantined rows & continue' を選択してください」という指示まで
  含んでいました。現在はギャップを受け入れるとバナーが消え、マイグレーションタイプを切り替えても
  非表示のままです (解決済みのエラーは前のタイプからの引き継ぎ情報でもありません)。情報の欠落は
  ありません: 受け入れ通知が既に削除された行数、対象テーブル、Validation が依然ギャップを報告する
  ことを伝えており、エラーログには削除されたすべての行が主キー付きで残ります。受け入れ前のバナーは
  変わりません — その時点では実際の失敗であり、明確に示す必要があります。

## v0.1.245

### 追加

- **Full Load 完了後の「次は CDC?」通知にジャンプリンクを追加しました。** 通知は「上の migration
  type を変更してください」と伝えていましたが、Full Load が終わった時点でそのセレクタは長いページの
  最上部にあり、通常は画面外です — 通知が求める唯一の操作を、利用者自身が探しに行く必要がありました。
  現在は「Change migration type」リンクがセレクタまで直接スクロールし、一時的に枠線を表示するため、
  到着時にどのコントロールかが明確です。文言も方向を示す代わりにリンクを指すようにしました。
  純粋にナビゲーションのみです: タイプは引き続きタイルを意図的にクリックして変更します。

## v0.1.244

### 修正

- **「Generate DDL for selected」がターゲットの存在を古いスナップショットで判定していました。**
  各 diff の「'x' already exists on the target — SKIP または REPLACE (破壊的) を選択」という警告が、
  キャッシュされたターゲットインベントリから回答されていました。このキャッシュは SQL を発行せず、
  Evaluation のブラウズか手動の「Refresh target」ボタンでしか更新されません。そのためターゲットを
  空にした後も、既に存在しないオブジェクトについて警告が出て、理由もなく破壊的な選択へ誘導して
  いました。逆のケースはさらに深刻で、スナップショット以降に作成されたオブジェクトには警告が一切
  出ず、予期しない SKIP が発生していました。現在は Generate がまずターゲットカタログを読み直します —
  読み取り専用、UI スレッド外、かつ静かに (トースト表示や二重レンダリングなし) — そのため利用者が
  更新手順を覚えておく必要なく、すべての判定が実際のターゲットを反映します。読み直しが失敗しても
  生成は妨げません: DDL diff は生成され、実際の適用パスはライブブラウズで存在を独立に再確認するため、
  古い判定が実際の DDL の処理を誤らせたことはありません。

## v0.1.243

### 修正

- **CDC ステップのテーブル別「Quarantined」列が、まだ Full Load の隔離行を集計していました。**
  v0.1.241 で dead-letter カード、v0.1.242 で Full Load ログをフィルタしましたが、この列が
  漏れていたため、1 つの画面が同じセッションについて矛盾する 2 つの数値を表示していました:
  カードは「0 quarantined」なのに、その真上の列は 3 でした。現在はカードと同じフィルタを共有する
  ため、両者は常に一致します。Full Load のアクティビティログのテーブル別失敗理由も併せて
  フィルタしました — そのままでは dead-letter された行の理由が FULL_LOAD のログ行で特定テーブルの
  理由として記録され得ました。共有エラーログを直接読む残りの箇所もすべて監査しました:
  フィルタしていない 2 箇所はフィルタ自身に直接供給する読み取りであり、隔離カウンターは Full Load
  の書き込み側のみが生成するメッセージ接頭辞を使うため既に安全でした。

## v0.1.242

### 修正

- **Full Load のエラーログが、dead-letter された CDC の行を Full Load の失敗として集計していました。**
  v0.1.241 の鏡像で、方向が逆です: Full Load が実行されたセッションでは CDC がその job id の下に
  記録するため、フィルタなしで読むと Full Load の隔離 3 件と dead-letter 2 件が合わさって
  「Download Full Load error log (5 errors)」となり、ファイルに CDC の行が混入していました。
  カットオーバー時点では実際には 3 行を失ったのに「Full Load が 5 行を失った」と読めてしまいます。
  テーブル別の失敗理由にも同じ欠陥がありました — テーブルごとに最後のメッセージだけを保持するため、
  dead-letter された行が、Full Load が正常にロードしたテーブルの「理由」を提供し得ました。現在は
  Full Load の表示 (件数、テーブル別の行と理由、隔離リスト、ダウンロードのラベル*および*ファイル
  内容) が自身のレコードのみを報告するため、2 つの画面がエラーログを正確に分割します:
  Full Load + CDC が全体と一致し、欠落も二重計上もありません。

## v0.1.241

### 修正

- **CDC の dead-letter queue カードが、Full Load の隔離行を DLQ レコードとして集計していました。**
  DLQ パネルのエラーログキーは Full Load が実行されたセッションではその job id になるため、2 つの
  ソースが 1 つのキーを共有し、バッチローダーが隔離した行が「Dead-letter queue (poison records)」に
  現れていました — ストリームに入ったことがなく、コネクタが存在する数時間前に隔離された行について
  「DLQ に隔離され、パイプラインは動作を続けている」と説明しながらです。Full Load に DLQ は
  ありません。特に有害なのは、大きな LOB 列を除外した直後の利用者です: 0 でない隔離件数を見て除外が
  失敗したと判断しますが、CDC の隔離が 0 であることこそ除外が機能した証拠です。現在はすべての DLQ
  表示 — 件数バッジ、テーブル別チップ、レコード表、ダウンロードのラベル*および*ファイル内容 — が
  CDC 由来のレコードのみを報告し、単一のフィルタを通すため件数とその下の行が食い違うことはありません。
  Full Load の隔離行は隠しません: ターゲットに到達しなかった行はカットオーバーの判断で依然として
  重要なため、パネルが Full Load セクションを指す中立的な 1 行で相互参照します。

## v0.1.240

### 修正

- **Stop CDC またはインフラ削除の後も、Data Migration バッジが「CDC: IN_PROGRESS」のままでした。**
  コネクタを検出すると CDC ワークフローのステップを NOT_STARTED → IN_PROGRESS に昇格させていましたが、
  戻す経路がなかったため、コネクタが消えた後もバッジは CDC が実行中だと示していました — ワークフローは
  永続化されるため、セッションを復元するたびにその古い値が再び現れていました。現在はステップの状態が
  コネクタの実際の有無を双方向で追跡します: 削除時は NOT_STARTED に下がり、これが正確な停止状態です
  (ストリーミング中のものはなく、Start CDC が再び提供されます)。CDC には依然として終端の DONE が
  ありません — 明示的な Stop/Delete によってのみ終了する継続的レプリケーションだからです。他の経路が
  記録した FAILED は、通常の探索処理で書き換えずそのまま残します。

## v0.1.239

### 修正

- **CDC インフラの削除に約 24 分かかり、そのほとんどが MSK クラスターを削除*しない*時間でした。**
  2 つの IAM ロールが、クラスターレベルの MSK 権限のスコープを
  `Fn::GetAtt: [MskCluster, Arn]` で指定していました。CloudFormation はこれを依存関係として読み、
  逆順で削除するため、クラスターは自分を参照するすべてのロールを待つ必要がありました —
  offset-seeder のロールも含まれますが、この seeder は VPC 内 Lambda であり、AWS が ENI を回収する
  のに約 15-20 分かかります。実測では、クラスター自身の削除 (93 秒) が始まる前に seeder で
  18 分 30 秒待機し、その間 UI は「Deleting infrastructure」を表示し続けていました。削除時点でそれらの
  ポリシーは一切必要ありません — コネクタは既に消えており、IAM は呼び出し時にのみ評価されます —
  そのため現在はロールがクラスター ARN を名前から構成します (`Fn::Sub`、AWS が付与する UUID
  サフィックスはワイルドカード)。権限は同一ですが、クラスターと seeder が並行して削除されます。
  作成順序は変わりません — コネクタは引き続きクラスターに `DependsOn` します。
- **削除が終わった瞬間、CDC カードがすぐにデプロイフォームを再提示していました。** 課金対象の MSK
  クラスターが削除されるのを 20 分待った利用者が求める答えは「削除されました」であり、たった今
  取り除いたものを再構築しようとするかのような 20 行の BYO-VPC フォームではありません。現在は
  カードが削除完了 (および課金停止、マイグレーションのデータには影響なし) を先に伝え、再構築は
  コストを明記した明示的なオプトイン (約 15-20 分、課金対象) として提供します。初回デプロイは
  ゲートしません (その場合フォームが次のステップです)。2 回目の削除では以前の回答を再利用せず、
  改めて確認します。

## v0.1.238

### 修正

- **oversized-LOB 除外のチェックボックスが、選択が既に確定した後もクリック可能なままでした。**
  ロックがまったくありませんでした — チェックは反応し状態も実際に変わりますが、
  `column.exclude.list` はインフラ作成時に cdc-stack の `ColumnExcludeList` パラメータに
  焼き込まれ、Start CDC 時にソースコネクタへ渡されるため、それ以降の変更は黙って破棄される一方で
  チェックボックスは反映されたように見えていました。現在はチェックボックスを実際に無効化します —
  グレー表示とクリック遮断を同時に行うため見た目と挙動が一致します。一時的な 2 つのケースでは、
  操作者がまだ選択中である可能性があるため理由と対処法も示します: インフラ作成中はスタックと共に
  送信済み、CDC 開始後はコネクタへ渡済み (変更するには Stop CDC)。インフラがデプロイ済みの状態では
  文言なしでロックします — CDC 実行の通常の状態であり、グレー表示のチェックボックスだけで選択が
  閉じたことが伝わるためです。
- **アプリ再起動後、CDC パイプラインのカードが空になり新規デプロイフォームを提示していました。**
  カードが「まだ調査していない」と「スタックが存在しない」を同じ状態として扱っていました。実際の
  CDC 状態を読む読み取り専用 AWS プローブはターゲットリージョンを必要とし、ない場合は黙って
  返ります。また復元されたセッションは再検証まで以前の接続を信頼しません — そのため実際の
  パイプラインがストリーミング中でも状態が不明となり、カードは重複した (課金対象の) MSK
  クラスターの作成を促していました。現在は 2 つの状態を区別し、状態が本当に判明していない場合は
  その事実と「実行中のパイプラインには影響がない」ことを示し、復旧方法 (ターゲット接続の再検証)
  を案内します。

## v0.1.237

### 修正

- **CDC コネクタの作成中でも移行タイプを切り替えられていました。** 切り替えると少し後にコネクタが
  現れてすぐにロックされていました。既存のロック条件 2 つはいずれも進行中のコネクタ開始を捉え
  られません — コネクタがまだ作成されていないため検出済みコネクタのチェックは空で、スタック
  フェーズもまだ `running` ではなく、CDC only プランでは `full_load` ステップも `IN_PROGRESS`
  ではありません。開始点とテーブル集合は Start CDC を押した時点で確定するため、現在はその時点で
  選択がロックされます — テーブルピッカーがすでに使用している `cdc_streaming_started` シグナルを
  そのまま利用します。インフラ作成中は意図的にロックしません: `create_stack` は MSK・
  ネットワーキング・プラグインのみを作成しコネクタは作らないため、15〜20 分の間は何も確定せず
  ストリーミングもなく、プランを変更できるべきです。併せて修正した点: ロックの説明が job manager
  なしで別途再計算されており、新しい条件でロックされた際にタイルが無効化される一方で理由が
  表示されませんでした。現在は無効状態と説明が 1 回の評価から得られ、食い違うことはありません。

## v0.1.236

### 修正

- **Start / Re-run Full Load ボタンが 2 回押さないと反応しないように見えていました。** CDC を
  含むプランでは Data Migration 画面の描画から約 0.05 秒後にアカウント全体の CDC 探索が実行され、
  ワーカースレッドで AWS を読み取り、完了時に画面全体を無条件で再描画していました。このときすべての
  ウィジェットが再生成されるため、描画と再描画の間に押されたクリックは既に存在しない要素に届き、
  黙って失われていました。現在は探索結果が実際に変化した場合のみ再描画します — 再訪時は通常同じ
  スタックとコネクタが見つかるため、再描画には意味がありませんでした。実際に変化した場合は今も
  再描画するので、MSK の重複防止の案内は判明した時点で表示されます。Full load only は元々
  影響を受けていません (探索が実行されないため)。
- **復元した CDC only セッションで、CDC を実行したことがないのに「CDC: DONE」と表示されて
  いました。** バッジのステータスは、すべての移行タイプが共有する単一の `full_load` ワークフロー
  ステップから来ており、ワークフローはまるごと保存・復元されるため、以前 Full Load を完了した
  セッションが「CDC」というラベルにその Full Load の DONE を付けて戻ってきていました。ある段階の
  名前に別の段階の値を付けるのは、v0.1.231 でラベルによって置き換えようとした曖昧な「DONE」より
  悪いことです。現在 CDC only は独立して管理される `cdc` ステップを読み、NOT_STARTED と
  IN_PROGRESS の間を移動します — 継続的レプリケーションには完了の概念がなく、明示的な
  Stop/Delete でのみ終了するため、これが CDC の実際の挙動です。表示のみの変更で、`full_load`
  ステップは引き続き Validation のゲートです。
- **CDC ステップに CDC インフラのカードが 2 回表示されていました。** v0.1.235 でそこに準備
  セクションの呼び出しを追加しましたが、そのステップのライフサイクルカードがスタックがないときに
  同じ BYO-VPC デプロイフォーム (または adopt の選択) をすでに描画するため、同一のフォームが
  2 回現れていました。準備セクションは*追加*のエントリポイントであり — 15〜20 分かかる MSK の
  作成を Full Load と重ねるために Prerequisites で提供されます — 重ねる Full Load がない
  CDC only では引き続き抑制されます。

## v0.1.235

### 変更

- **CDC only では、CDC インフラのカードが Prerequisites ではなく CDC ステップに表示されます。**
  Prerequisites に置いていた理由は 15〜20 分かかる MSK の作成を Full Load と重ねるためですが、
  Full Load がない CDC only には当てはまりません。そのままでは 1 つの連続した作業が 2 つの
  セクションに分断され、利用者は Prerequisites でプロビジョニングした後、別のセクションで
  Start CDC を探す必要がありました。現在は開始点の決定より前に配置されます — スタックなしでは
  後続の処理を実行できないためです。Full load + CDC は変更ありません: Prerequisites の配置と、
  その理由であるオーバーラップを維持します。カードは移行タイプごとに正確に 1 か所にのみ表示され、
  両方に表示されることはありません — 課金が発生するデプロイフォームが 2 度表示されては
  ならないためです。

## v0.1.234

### 修正

- **CDC インフラを操作した直後に CDC セクションが折りたたまれ、次の操作が隠れていました。**
  インフラカードは Prerequisites の下部にあるため cdc-stack のデプロイ・削除はそこで行われますが、
  CDC セクションはアクティブなサブステップが `cdc` のときにしか開かず、それを移す処理がありません
  でした。該当したのは 2 つのケースです — **CDC only でインフラが準備済みの状態**:
  「CDC infrastructure is ready」は Prerequisites 内に表示される一方、Start CDC は折りたたまれた
  CDC セクションの中にありました。**削除を送信した直後**: 操作中にもかかわらず画面が
  Prerequisites に戻っていました。CDC 実行中のケースを扱う既存の固定処理はありましたが、
  コネクタの存在を条件としていたため、まだコネクタがないこの 2 ケースを取りこぼしていました。
  現在はインフラの作成・削除が進行中のとき、および CDC only でインフラが準備済みのときも CDC
  セクションに固定します。Full load + CDC は準備状態だけでは切り替えません — 完了した Full Load
  は結果を画面に残し「Continue to CDC」で進む設計であり、ここで切り替えるとスナップショットの
  行数とウォーターマークが視界から消えてしまいます。
- **準備完了の通知が CDC only の利用者に「Full Load の後」にストリーミングを開始するよう案内して
  いました。** その計画に Full Load は存在しないため、未充足の前提条件のように読めていました。
  現在は CDC ステップの Start CDC を指します。

## v0.1.233

### 追加

- **Full Load の事前チェックが、ソースで埋められない target の NOT NULL 列を、ロード中では
  なくロード前に検出します。** Full Load は INSERT の列リストをソーステーブルから作るため、
  target にのみ存在する列 (例: Schema Conversion で target DDL を編集して追加した列) は INSERT
  に含まれません。その列が nullable、DEFAULT あり、または identity なら問題ありません (ライブ
  クラスターで確認: ロードが NULL / デフォルトで埋めます)。しかし DEFAULT のない `NOT NULL` 列
  の場合は致命的です — 入れる値がなく、target に一部データが投入された後に not-null 違反で失敗
  します。新しいチェック `TARGET_COLUMNS_LOADABLE` (必須) は target の値必須列からソース列を
  引いた残りにのみ失敗します — ソースにも存在する列は INSERT が埋めるため対象外です。target
  テーブルが存在しない、または読み取れない場合は `TARGET_SCHEMA_READY` に委ね通過させ、同じ
  原因を二重に報告しません。

## v0.1.232

### 追加

- **設定したモデルがアカウントで利用できない場合、AI assist が Claude Sonnet 4.6 に
  フォールバックします。** Bedrock の `global.` 推論プロファイルがリージョンで `ACTIVE` で
  あることは、そのアカウントが呼び出せることを意味しません。モデルアクセス権はアカウント単位で
  付与されるため、新規アカウントでは `global.anthropic.claude-sonnet-5` が有効に見えていても
  model-not-enabled エラーになります。その場合「Verify AI access」は行き止まりとなり、モデル
  ID を手で書き換えるしかありませんでした。現在は事前チェックがフォールバックモデルで再試行し、
  実際に応答したモデルと、選択したモデルを復旧する方法を併せて通知します。意図的に狭く適用します
  — 再試行は model-not-enabled の失敗時のみ発動します。IAM 権限不足、スロットリング、接続
  エラーは呼び出し側やネットワークの問題であり、別のモデルで再試行してもレイテンシが増えて本当の
  原因が埋もれるだけです。フォールバックで成功した場合は緑の成功ではなく警告として表示します —
  通常の成功のように見えると、選択したモデルが動作していると誤解させてしまいます。

## v0.1.231

### 修正

- **移行タイプを切り替えると "Success" ヘッダーの横に赤い "Migration failed" バナーが残って
  いました。** 行が隔離された Full Load の後に CDC only を選択すると、判定が 3 つ同時に表示され
  ました — ヘッダーは `Success`、ステータスは `DONE`、バナーは依然として `Migration failed`。
  ユーザーは「成功したのか」を判断できませんでした。バナーが最後のエラーメッセージだけを見て
  描画され、タイプを切り替えてもそれを消す経路がなかったためです。ただしこのメッセージは無用な
  ノイズではありません — ターゲットで実際に欠落している行を伝えており、CDC は以降の変更を
  ストリーミングするだけで Full Load の欠落を埋めないため、CDC を開始しようとする人が必ず知って
  おくべき事実です。そのため、別の移行タイプで記録されたエラーは削除せず error から warning に
  下げ、前の作業から引き継がれた状況であることを示して対処方法 (Full Load の再実行) も併せて
  案内します。出自が不明なエラー (古いセッションから復元されたもの) は静かに緩和せず error の
  まま維持します。

### 変更

- **Data Migration のステータスバッジが、どの段階のステータスかを併記します。** たとえば単なる
  `DONE` ではなく `Full Load: DONE` と表示します。すべての移行タイプが 1 つの内部ステップを
  共有するため、Full Load を終えた後に CDC only へ切り替えると CDC が完了したかのように読めて
  いました。Full load + CDC では実際の進行に従い、パイプラインが本当にストリーミングしている
  ときにのみ `CDC` になります。

## v0.1.230

### 修正

- **v0.1.229 を既存スタックに適用できませんでした。** ALB に名前を付けると (Cognito ログイン
  の修正) ALB が置き換えられ、CloudFormation の置き換えは「新規作成 → 参照の切り替え →
  旧リソース削除」の順で進みます。ターゲットグループには名前がなく変更点もなかったため
  **再利用**され、新しいリスナーが旧 ALB がまだ保持しているグループをアタッチしようとしました。
  ELBv2 はターゲットグループを 1 つのロードバランサーにしか関連付けられないため
  `The following target groups cannot be associated with more than one load balancer`
  (`ServiceLimitExceeded`) で失敗しロールバックしました — 新規デプロイは動くものの、既存
  スタックはすべて旧リリースに取り残される状態でした。ターゲットグループに
  `${AWS::StackName}-tg` という名前を設定しました。この属性も create-only なので同じ更新で
  ターゲットグループも置き換えられ、新しいリスナーはどのロードバランサーも保持していない
  グループをアタッチします。実際のスタックをアップグレードして検証しました — 変更セットに
  `TargetGroup` が現れ (以前は含まれていませんでした)、3 秒で失敗していたリスナーが成功し、
  スタックは `UPDATE_COMPLETE` に到達しました。一時的な対処ではなく構造的な修正です — 今後
  ALB が置き換わる変更 (同じく create-only の `AlbScheme` の変更など) はすべて同じ問題に
  ぶつかっていたはずです。ただしターゲットグループに固定名が付くため、以降そのグループの
  create-only 属性 (`AppPort`、`VpcId`、`TargetType`) を変更すると置き換えではなく
  `DuplicateTargetGroupName` で失敗します — 名前を付けた ALB で既に受け入れているものと同じ
  トレードオフです。

## v0.1.229

### 修正

- **選択したプライマリキーをすでに持つ空のターゲットを「キーを適用するため」に再作成して
  いました。** Schema Conversion で複合キーを選び Apply all to target を実行した直後、最初の
  Full Load の確認ダイアログが、まさにそのキーで作成されたテーブルに対して
  `1 empty table will be recreated to apply the chosen primary key` と表示していました。
  矛盾しているうえに不要な DROP+CREATE が実行されます (DSQL はトランザクションあたり DDL が
  1 文なので、テーブルごとに別のラウンドトリップになります)。ダイアログの表示とエンジンの
  昇格判定がどちらも適用済み DDL と**ソース**キーのみを比較し、ターゲットの実際のキーを
  読んでいませんでした — すぐ下の append パスはすでに読んでいたにもかかわらずです。現在は
  両方がターゲットの実際のプライマリキーを確認し、すでに一致していれば再作成をスキップします。
  キーはダイアログが開く前に実行されるプローブが同時に読むため、描画パスにターゲットへの
  問い合わせは追加されません。意図的に非対称です — 確実に一致する場合のみスキップし、キーを
  読めない場合は「安全」ではなく「不明」として再作成します。

- **Cognito ログインがまったく成功しませんでした — ALB とアプリクライアントでコールバック
  URL の大文字小文字が食い違っていました。** `EnableCognitoAuth=true` でデプロイすると
  サインインが常に失敗し、ホスト型 UI が `Client is not enabled for OAuth2.0 flows.` を
  返していました。`AllowedOAuthFlowsUserPoolClient` は終始 `true` だったにもかかわらずです。
  ALB に名前を指定しないと CloudFormation が大文字小文字混在の名前
  (`mysql--LoadB-u9DQdeKlckt9`) を生成し、`DNSName` がその表記をそのまま継承します。
  アプリクライアントの `CallbackURLs` は `GetAtt DNSName` から作られるため、同じく混在した
  ままになります。しかし ALB は OAuth `redirect_uri` のホストを小文字に変換して送信し、
  Cognito は 2 つの文字列を厳密に比較します。`/oauth2/authorize` はこの不一致を許容するため、
  ログイン画面は表示されて送信だけが失敗し、初回サインインでは「パスワードは変更されたのに
  エラーになる」ように見えました — リダイレクトが拒否された時点で、パスワード変更はすでに
  適用されていたからです。ALB は `${AWS::StackName}-alb` という名前になり、DNS 名が
  (小文字の) スタック名に従うので両者が一致します。

### 追加

- **スタックが最初の Cognito ログインユーザーを作成します。** ユーザープールは
  `AllowAdminCreateUserOnly` を設定するため、ユーザーが存在しないと
  `EnableCognitoAuth=true` のデプロイは成功しても誰もサインインできないアプリを返して
  いました。新しい必須パラメータ `CognitoAdminEmail` がそのユーザーを作成し、Cognito が
  仮パスワードをメールで送信します。未指定の場合はテンプレートの `Rules` アサーションが
  デプロイ前に拒否します。ユーザーを追加できるようにプール ID も出力し
  (`CognitoUserPoolId`)、`CognitoHostedUiDomain` はプレフィックスだけでなく完全な
  サインイン URL になりました。

### 変更

- **デプロイガイドにスタック名の制約を明記しました。** ALB 名はスタック名から派生するため、
  スタック名は小文字で 28 文字以内にする必要があります。これを超えると約 2 分の
  ロールバックの後に
  `The load balancer name '<スタック名>-alb' cannot be longer than '32' characters` で
  失敗し、大文字が混在すると上記のとおり Cognito ログインが壊れます。

## v0.1.228

### 修正

- **再構成されたソース DDL が文字列 DEFAULT を引用符なしで描画し、無効な SQL になっていた問題。**
  `information_schema.COLUMN_DEFAULT` は値を引用符なしで格納しており、それをそのまま出力していたため、
  MySQL が `DEFAULT 'pending'` と表示するカラムが `DEFAULT pending` になっていました。このペインには
  **Copy Source DDL** ボタンがあるため、渡されたテキストは実行できませんでした — MySQL は引用符なしの
  `pending` をカラム参照として解釈します。初回公開リリースから存在していた問題です。

  引用の判断は `default_is_expression` によるようになりました — コンバータが使用するものと同じシグナルです。
  MySQL の `DEFAULT_GENERATED` フラグ由来で、リテラル文字列 `'CURRENT_TIMESTAMP'` と同名の関数呼び出しを
  区別できる唯一の根拠です(値の形状からは判別不可能)。値に含まれる引用符もエスケープします。ライブソースで
  検証済み: 再構成された `ecommerce.orders` DDL が MySQL で実行でき、カラムが同一にラウンドトリップします。

## v0.1.227

### 修正

- **Schema Conversion 画面が、Evaluation で既に指摘済みの事項について沈黙していた問題。** ワークショップで
  `AUTO_INCREMENT` として報告され、収集されるすべてのフィールドとすべての assessor ルールを変換結果と
  照合したところ、同じ形の**9 件**が見つかりました — Evaluation では問題を伝え、変換画面ではクリーンに
  見える状態です。

  再構成された**ソース DDL** が、ターゲットで再現できないものを表示するようになりました:
  `AUTO_INCREMENT`、`ON UPDATE CURRENT_TIMESTAMP`、`COLLATE`、`FULLTEXT`/`SPATIAL` インデックス種別、
  および生成カラムとネイティブパーティショニングのマーカー(いずれも boolean のみ収集されるため、構文を
  捏造せず注記のみ)。通常のテーブルは以前とまったく同じに描画されます。

  **変換の注記**が、まったく通知のなかった 6 ルールをカバーします:

  - **FULLTEXT / SPATIAL インデックス** → 同一カラムへの通常の `CREATE INDEX ASYNC` として出力され、
    通常インデックスと DDL が同一になります。インデックスは作成されますが `MATCH … AGAINST` は使用できません。
    Evaluation は UNSUPPORTED / SIGNIFICANT と評価します。
  - **ネイティブパーティショニング** → 正しく除去されますが(DSQL は主キーで分散)、パーティション範囲の SQL と
    `DROP`/`TRUNCATE PARTITION` によるアーカイブは引き継がれません。
  - **255 カラム上限**、**24 インデックス上限**(主キーを含む) → ハード上限のため *apply で拒否*されます。
    インデックスはテーブル作成成功後に失敗し、ターゲットが部分的にインデックス化された状態で残ります。
  - **大容量 LOB/TEXT** → DDL は問題なく、~1 MiB 上限がマイグレーション中に**行単位で**作用し、超過値は
    恒久的に破棄されます。
  - **生成カラム** → 通常カラムになります。Full Load がソースの計算済み値をコピーするためターゲットは当初
    正しく、値を供給しない最初の書き込みから乖離します。
  - **大文字小文字を区別しない collation** → DSQL は区別するため equality、`LIKE`、`ORDER BY`、`UNIQUE` の
    挙動が変わる一方、行数とチェックサムは一致し続けます。`_ci` のみ報告し、`_cs`/`_bin` は既にターゲットと
    同じです。
  - **`ON UPDATE CURRENT_TIMESTAMP`** → `DEFAULT` は維持されますが `UPDATE` 時に値を更新するものがなく、
    `updated_at` が挿入時点で固定されます。

  生成される DDL は一切変わっていません — 注記です。上限と型集合は assessor から取得し、両エンジンを同一
  テーブルに対して実行してルールが発火したのに変換の注記がなければ失敗するテストを追加したため、将来の
  ルールが同じ空白へ退行することはありません。

## v0.1.226

### 修正

- **Schema Conversion のツリーが、Evaluation レポートで既に命名済みのオブジェクトを別名で表示していた問題。**
  Evaluation は **Stored procedures** と **Functions** として列挙するのに(`KIND_LABELS`)、オブジェクト
  ブラウザは両方を単一の **Routines (n)** ノードにまとめていました — 同じオブジェクトが次の画面では別名で
  現れ、一方の画面の一覧を他方と突き合わせる手段がありませんでした。ワークショップで発見されました。

  現在はツリーがこれらを分割し、見出しを `assessor.KIND_LABELS` から取得します — Evaluation の一覧、UI の
  チャート軸、HTML エクスポートが既に共有しているマッピングです。ここでラベルをハードコードしていたことが
  両者が乖離した原因でした。introspector は当初から `PROCEDURE` と `FUNCTION` を区別していたため、ツリーは
  すでに持っていた情報を捨てていたことになります。MySQL がいずれとも報告しないルーチンは、名前付きの種類に
  断定せず引き続き **Routines** にまとめられます。

  ノード ID は変更ありません(種類に関わらず `routine:<name>`): 選択の解決時にパースされ、チェック済み／生成
  対象の集合がレンダー間でこれを介して保持されるため、種類ごとにキーを変えると復元された選択と DDL 生成範囲が
  静かに無効化されます。

## v0.1.225

### 修正

- **"Generate DDL for selected" を押すとオブジェクトブラウザが初期状態まで折り畳まれていた問題。**
  スキーマを展開してテーブルを見つけてチェックし、生成するとツリーが閉じてしまい、まさに作業していた行が
  見えなくなっていました。ツリーは各レンダー(Generate、apply、進捗ポーリング)ごとに再構築され、NiceGUI は
  開閉状態をクライアント側に保持するため、Python 側で復元しないものは折り畳み状態に戻ります。チェック済みの
  集合はすでにレンダー間で保持されていましたが、展開状態が欠けていた残り半分でした。現在はソース・ターゲット
  両方のブラウザペインがこれを記録し復元します。"Clear" は生成された DDL、編集、AI 提案を引き続き破棄します
  が、どこまで辿ったかは分析結果ではないため保持します。

## v0.1.224

### 修正

- **キャッシュ付き identity 主キーが Full Load 後にシーケンスを進めておらず、カットオーバー後の
  アプリケーションの最初の INSERT が重複キーで失敗していた問題。** コンバータの identity 戦略は
  `GENERATED BY DEFAULT AS IDENTITY` を出力し、`BY DEFAULT` はまさに Full Load がソース自身のキー値を
  書き込めるようにする部分です。しかし**明示的に指定された値はシーケンスを進めません。** そのため
  ロード後もシーケンスは開始位置に留まり、それらの値はすでに使われている状態でした。

  実際の `ap-northeast-2` クラスタで再現しました: id 1〜3 をロードした後、id を指定しない INSERT で
  `duplicate key value violates unique constraint` が発生します。

  これはマイグレーション障害として最悪の形でした。行数とチェックサムが**一致**するため Validation は
  クリーンに通過し、カットオーバー後 — ソースを停止させ、ロールバックが容易でなくなった時点で — 初めて
  現れます。

  現在は Full Load がロードした行より先へ各ターゲット identity シーケンスを進め
  (`ALTER TABLE … ALTER COLUMN … RESTART WITH max(pk)+1`、これもライブ検証済み)、アクティビティログに
  記録します。**完全に終了した**ロードの後にのみ実行されます — `MAX(pk)` がシーケンスが超えるべき値である
  ため、部分的なロードで同期するとまだ到着していない行との衝突が残る可能性があります。ロードを完了させる
  再試行は同期を実行します。プレーンな整数キー(`KEEP_INTEGER` 既定)のテーブルにはシーケンスがないため
  変更せず、空のテーブルも同様です — NULL の `MAX(pk)` から再開するとシーケンスを後退させてしまいます。
  この手順が失敗してもロードは失敗扱いにしませんが、未修正のシーケンスはカットオーバー後の障害であるため、
  正確な手動コマンドとともに FAILURE として記録します。

## v0.1.223

### 変更

- **CloudFormation テンプレートの既定アプリイメージを `0.1.222` に更新**しました（従来は `0.1.209`、
  13 リリース遅れ）。これは新規に `git clone` したユーザーがデプロイする際の既定値であるため、放置すると
  新しいデプロイが静かに古いアプリを起動します — 0.1.218〜0.1.222 の Start CDC 再開修正や
  validation / cut-over の修正を欠いた状態で。

## v0.1.222

### 修正

- **複数スタックを対象とする Start over の teardown が最初のスタックのみを表示し、残りが削除中でも
  沈黙していた問題。** v0.1.214 で Start over が発見された**すべての** cdc-stack を削除するようにしましたが、
  durable な teardown マーカーはスロットが 1 つで、最初のジョブだけがそれを取得します — そのためバナーは
  スタック 1 のみを追跡し、それが終わった瞬間に消え、残りは削除中で MSK / NAT の課金も続いているのに画面には
  何も表示されませんでした。現在バナーは起動されたすべての teardown のキューを追跡します: 追跡中のスタックが
  完了すると次の未完了スタックへ進み、複数が待機中ならどれかを示します
  (*"Deleting 'cdc-b' (2 of 3; the rest follow)"* — そして最後のスタックでは *"(3 of 3, the last one)"*、
  オペレータが待つかどうかを判断する箇所であるため)。

- **完了した teardown がページ更新後に痕跡を残さなかった問題。** 完了は `ui.notify` トーストのみで通知され、
  これは `ui.timer` に依存しページとともに消えます — 15〜45 分かかり、意図的に離席できるよう設計された操作で
  ありながら、*「完了した」*と*「そもそも実行されていない」*を区別する手段がありませんでした。現在バナーは
  結果を durable に表示し（**"CDC infrastructure deleted — MSK / NAT billing has stopped"**、すべての
  スタック名を含む）、オペレータが **✕** ボタンで閉じるまで保持します。自動的に消えることはなく、進行中の
  teardown がある場合は古い完了通知より優先されます。

## v0.1.221

### 修正

- **残る差分が DSQL に格納できない行だけの場合に cut-over へ到達できなかった問題 — ゲート自身の文言は
  可能だと約束していたにもかかわらず。** メッセージは *"Cut over only when Validation reports a clean
  MATCH (**or every difference is explained**)"* と述べていましたが、ゲートは単純一致である
  `ready_for_cutover` を検査していました。"explained" の経路はどこにも存在しませんでした。そのため唯一の
  検出が恒久的に隔離された行（DSQL の 1 値あたり約 1 MiB 上限超過）であるマイグレーションはワークフローを
  完了できず、再ロードでも修正できませんでした — DSQL がその値をまったく格納できないためです。この
  ステップはオペレータの判断ではなく設計上到達不能でした。

  約束された経路を明示的なサインオフとして実装しました: すべての差分がマイグレーションが既に報告した
  ドロップ行と正確に一致する場合、ステップは **"Accept the N-row gap and continue to cut-over"** を
  提示し、テーブル、行数、そして再ロードでは変わらないという事実を併せて示します。受諾するとランブックが
  解放され、代替手段（ソース値を修正して Validation を再実行し完全一致にする）も併記されます。

  **自動解放はしません** — それらの行は実際にターゲットに存在せず、これはオペレータの判断です — そして
  受諾後もランブックは完全一致のように読まれないよう **"Cutting over with an accepted gap"** で
  始まります。最も重要な瞬間にサインオフが静かに忘れられないように。

  サインオフは不足分が**すべて**説明される場合にのみ提示されます。未説明の不一致、比較すらできなかった
  テーブル、あるいは説明済みテーブル 1 つが真に誤ったテーブルと並ぶ場合はいずれも cut-over を閉じたまま
  にし、受諾が後続のより悪い実行へ引き継がれることはありません。

## v0.1.220

### 修正

- **Validation がマイグレーションで既にドロップした行を未説明の失敗として報告し、同一画面上で自己矛盾して
  いた問題。** あるテーブルが隔離された行数とちょうど同じだけ不足している状況で、パネルは
  **Not ready for cut-over — "1 of 8 table(s) did not pass. Review the failing checks"** と、
  それらの行を数える赤い **Failed** チェック 2 件を表示していました — すぐ下のテーブル別項目は
  *"Fully explained: 3 rows were permanently dropped … this deficit is expected, not new data
  loss."* と述べていたにもかかわらずです。レビュー担当者は、既に発見・報告され Full Load ステップで明示的に
  受諾された欠陥の調査へ追い込まれていました。

  テーブル別モデルはこれを既に把握していましたが（`deficit_explained_by_quarantine`）、集約する箇所が
  なく、サマリと準備状況チェックがそれを参照していませんでした。現在は参照します:

  - **判定**が実際に残っているものを述べます — *"Cut-over blocked only by rows dropped during the
    migration … Nothing unexplained"* — そして実際の選択肢 2 つを提示します: ソース値を修正して再ロード、
    または意図的にギャップを受諾。
  - **準備状況チェック**が原因を文中に示し、**Failed** から **Heads-up** に下がります。

  意図的に**合格とは報告しません**: それらの行は実際にターゲットに存在しないため、cut-over はツールが
  通すものではなくオペレータが下す判断として残ります。

  緩和は不足分が**すべて**説明される場合にのみ適用されます。1 行ドロップして 3 行不足のテーブルは強い失敗の
  まま、説明済みテーブル 1 つが真に不一致のテーブルと並ぶ実行も赤のままです — 既知の損失の背後に実際の損失を
  隠すことは、この帰属ロジックが決して生んではならない結果です。

## v0.1.219

### 修正

- **Validation の進行中パネルで Cancel ボタンのツールチップがラベルとして描画されていた問題。** 文全体 —
  *"Stop the comparison. Tables not yet started are skipped; the ones already running finish
  first. Read-only, so nothing is left half-changed."* — がボタンのキャプションになり、ボタンが
  パネル全体に広がって、実際の動作を示す文字列（"Cancel validation"）が消えていました。

  原因: NiceGUI の `Element.tooltip()` はツールチップを作成した後、チェーン用に **`self`**（所有
  エレメント）を返します — ツールチップは返しません。そのため戻り値を受けて `set_text()` で実行中／
  停止中の文言を切り替えるコードは、実際には**ボタンの**テキストを書き換えていました。現在はボタンの
  コンテキスト内で `ui.tooltip()` からハンドルを取得します（こちらはツールチップ要素を返します）。
  テキストはその場で入れ替わるため、ポーリングがホバー中のツールチップを破棄することはありません。

  これがテストで見えなかったのは、NiceGUI のダブルが `Element.tooltip()` をツールチップオブジェクトを
  返すものとしてモデル化していたためです — 実際の API とは正反対です。その結果、誤った呼び出しが
  テストでは正しく見え、画面では壊れていました。現在はダブルが実際の戻り値を反映し、回帰テストが
  ツールチップの文言がボタンテキストとして現れないことを検証します。バグを再導入して確認: テスト 3 件が
  失敗します。

## v0.1.218

### 修正

- **Full Load のジョブ記録が失われた状態で Stop 後の Start CDC が無効 — 実際には完全に再開できるのに。**
  ボタンの準備条件が開始位置（Full Load ウォーターマークまたは手動入力の座標）を要求していましたが、
  ウォーターマークは Full Load の**ジョブ記録**から読まれます。そのためアプリ再起動後（ジョブ記録が削除済み）
  や CDC のみのセッションでは存在せず、Start CDC が *"Set the CDC start point above first"* と共に
  無効化されていました。

  実際には何も失われていません。CDC の停止はコネクタ 2 つだけを削除します: ソースコネクタのオフセット
  トピックはインスタンスごとの UUID トピックではなく固定名（`<stack>-debezium-source-offsets`）に
  ピン留めされているため Stop を越えて残り、次の Start で seeder がそのオフセットを読み、ウォーターマーク
  以降であれば再シードを*スキップ*します。停止したまさにその位置からストリーミングが再開されます。つまり
  ゲートはバックエンドが既に対応している再開を阻んでおり、オペレータを binlog 座標の手入力や Full Load
  全体の再実行へ追い込んでいました — コネクタが保持し続けていた位置を取り戻すために。

  現在はスタックにコミット済みの再開オフセットがある場合も Start CDC が解除されます。シグナルは
  `MskBootstrapServers` が空で `DeploySink=true` の組み合わせで、これは曖昧ではありません: インフラ作成は
  `DeploySink=false` に固定し、`true` にするのは Start CDC のみ、Stop は*ブートストラップのみ*を上書き
  します（他は `UsePreviousValue` で引き継ぎ）— したがってその組み合わせは「開始して停止した」経路のみで
  到達します。一度もストリーミングしていないスタックは引き続き開始位置を要求し、これが初回開始がソースの
  現在の binlog から始まって Full Load 期間全体を静かに失うことを防ぎます。

- **再起動を再起動として表現します。** パネルが初回開始の文言（"…begins streaming"）を表示し、開始位置
  カードは **Action needed** バッジと *"Automatic — needs a Full Load watermark (unavailable)"* を
  提示していました — その下のボタンは有効で正常に動作するのに。再開時に選ぶ開始位置は存在しないため
  （位置はそのカードが設定できないオフセットトピックにある）、現在は再開の事実を示します:
  *"Resuming from the last streamed position"*。

- **Stop CDC ダイアログがストリーム位置の保持を明記します。** 従来は MSK とプラグインが保持されるので
  "so you can restart with Start CDC" とだけ述べており、**インフラ**は語っても**位置**は語らないため
  オペレータに推測を委ねていました。その合理的な推測（コネクタを削除すれば位置も失われる）は誤りで、
  それに基づいて行動すると再ロードのコストが生じます。現在は Start CDC が停止したまさにその位置から続き、
  ギャップも再適用も、Full Load や開始位置の再入力も不要であることを明記し、停止／再起動を自由に
  繰り返せると案内します。

## v0.1.217

### 変更

- **Activity log タブの Download ボタンをフルサイズの主要アクションに戻しました。** 前リリースでは共有の
  フォーム行を通していましたが、それだとボタンが右側の**コントロールスロット**に入ります — 数値入力の
  サイズに合わせられ、入力の**列**が揃うよう右寄せされたスロットであり、ボタン 1 つには意味がありません。
  結果として小さなボタンが右端に取り残され、説明がその下に回り込んでいました。このタブはフィールド群では
  なくアクションなので、説明のあるセクションの下にアクションを置く形にし、単なる動詞ではなく対象を明示
  しました（"Download activity log"）。

- **Settings ヘッダーの注意文をグレーの微細テキストから info 通知に昇格しました。** これは必要です —
  実際のミスを防ぎます: 値を調整して離れたオペレータはそれが保持されると想定しますが、再起動（本人が
  開始していない Fargate タスク置換を含む）が起きると静かにデプロイ時の既定値へ戻り、次の実行が理由の
  分からないまま異なる挙動になります。タイトル下のキャプションでは定型文として読まれ、読み飛ばされて
  いました。現在は結果を先に述べ（"These settings are not permanent"）、永続的な代替手段（デプロイで
  `DSQL_MIGRATOR_*` 環境変数を設定）を示します。

- **Start CDC が正常系で同じ重みの通知を 2 つ積み重ねなくなりました。** "Ready to start CDC" の下に
  "This table set is now fixed" というヘッダーの全幅の青いボックスがもう 1 つあり、初回開始という通常の
  状態で通知が 2 つになっていました。そしてオペレータが実際に探す 1 行（**どの**テーブルがストリーミング
  されるか）が MSK パーティション会計の段落の中に埋もれていました。現在はテーブル一覧はチェックグリフ横の
  プレーンテキストです — 検証可能な事実なので**可視のまま**にし — 不変性の根拠と範囲変更の方法は info
  ツールチップへ移しました（多くても一度必要な背景知識）。再開始の警告（amber）はそのままです: 繰り返しの
  start/stop は回収されない MSK 容量を実際に消費するため、あちらは本物の警告です。

## v0.1.216

### 変更

- **Settings ダイアログがタブ切り替えでサイズ変更しなくなりました。** パネルコンテナが min/max の高さ
  範囲を使っていたため各タブの自然な高さになり（Full Load はノブ 3 個、Validation は 1 個）、切り替える
  たびにカードが伸縮していました。中央寄せダイアログは中心を基準に配置されるため**タブストリップ自体が
  ポインタの下で動き**、タブをクリックして進むたびにパネル全体が跳ねていました。現在は最も高いパネルに
  合わせた固定高さなのでストリップが固定され、内容だけが変わります（ビューポート上限と内部スクロールは
  維持 — 小さな画面でもダイアログが画面外へ押し出されません）。

- **タブ順をマイグレーションの流れに合わせました: Full Load → CDC → Validation。** CDC は Full Load と
  対（どちらもデータ移動のスループット）、Validation は事後の検証です。CDC が最後だったのは、そのノブが
  後から追加されたからにすぎません。順序は config レジストリの性質で、タブストリップはそれに従います。

- **"Sink compute (MCU)" に 1 行では収まらないガイダンスを info ツールチップとして追加しました:**
  いつ上げるか（ソースは追いついているのにシンクが遅れているとき — **ソース**の MCU を上げても無意味）、
  コスト（各段階でコネクタが稼働する間ずっと課金、8 が MSK Connect API の上限）、いつ反映されるか
  （次の Start CDC。リサイズのみを目的に再実行するのは安全 — コネクタ容量は in-place 更新なので
  レプリケーションのギャップも MSK パーティションクォータのコストもありません）。可視のラベル・説明・
  許容値は変わらないため、ホバー専用への逆行ではなく深さの追加です。

- **Activity log タブが他のタブと統一されました。** 段落の下にボタンが置かれた形で、別種の画面のように
  見えていました。現在は同じフォーム行（ラベル + 説明 + コントロール）で、行がすでに何であるかを述べて
  いるためボタンは "Download" に縮めました。ツールチップには、ECS ではこのファイルが一時的なタスク
  ストレージ上にあること、永続的な CloudWatch のコピーは Diagnostics → Mirror to stdout であることを
  記載しました。

## v0.1.215

### 変更

- **Settings にチューニングカテゴリごとのタブ — Full Load、Validation、CDC — を用意しました。**
  以前は "Performance" タブ 1 つにすべてが入っていました。"Performance" はオペレータが考える区分では
  ありません — Full Load を変えたい、あるいは CDC シンクを変えたいという目的で来ます。統合パネルは他の
  グループを読み飛ばさせ、各グループの反映タイミング文言（「次の実行」vs「次の Start CDC」）が一覧の
  途中に置かれて、直後のフィールドへの注記のように読まれていました。現在は各タブが自身の反映タイミングで
  始まり、Full Load のコネクション積算の注意は該当タブのみに表示します（Validation・CDC の単一フィールドの
  横では意味がありません）。タブ一覧は config レジストリから導出されるため、新しいグループにノブを追加すれば
  タブも自動的に増えます。

- **すべての設定コントロールが AWS スタイル（Cloudscape）のフォームフィールドになりました: 可視ラベル、
  説明、許容値を示す constraint テキスト。** 以前は各ノブを 1 行に収めるため説明を**ホバー専用**の info
  グリフの背後に隠しており、フォームを一目で読めず（何をする値か知るには 5 つのフィールドを順にホバーする
  必要がありました）、ホバーのないタッチ環境ではアクセスすらできませんでした。コントロールは右揃えにして
  入力列がパネル下方に整列し、constraint は monospace で描画して許容値がデータとして読めます。インライン
  スタイリングではなく `ui/design.py` の `form_field`（単一のソース）として追加しました。

- **Diagnostics タブも同じフォーム行を使用します。** フローティングラベル付き select の隣に素の switch が
  並び、1 つのフォームではなく無関係なウィジェット 2 つとして読まれていました。現在は双方がラベルと説明を
  持ちます（stdout ミラーが CloudWatch に届く経路であることも含みます — ログファイル自体は一時的な
  タスクストレージ上にあります）。

- **モーダルのヘッダーはもう "changes apply to the next run" と述べません** — これは Full Load /
  Validation のノブにのみ当てはまります。現在はダイアログ全体で真であることのみを示します: デプロイ時
  パラメータではなく、再起動で値がリセットされます。

## v0.1.214

### 修正

- **アカウントに cdc-stack が 2 つ以上あるとき、Start over が "Delete all CDC infrastructure" を
  提示して何も削除しなかった問題。** 提示側は発見されたすべてのスタックを数えていましたが、teardown は
  名前を*1 つだけ*解決し、発見されたスタックがちょうど 1 つのときにのみ採用していました — 複数ある場合は
  このセッション自身のスタック名にフォールバックしますが、その分岐はプローブがその名前を**見つけられ
  なかったときにのみ**到達します。そのため削除は対象を見つけられず成功として報告し、オペレータはツール上に
  それを指すものが何もない状態で MSK / NAT の課金を払い続けました。現在は提示・ダイアログの一覧・teardown が
  1 つのリゾルバを共有し、**すべての**スタックを処理します。共有される source 資格情報シークレットの
  クリーンアップは 1 回だけです（スタック外で作成されるため、スタックごとに削除を再スケジュールすると
  追加スタック分だけ失敗します）。

- **Start over の teardown タイルが削除対象の cdc-stack 名を表示します。** "Delete all CDC
  infrastructure" は*何を*削除するのか述べていませんでした。スタックに所有者タグがないため、アカウントには
  別のウィンドウが使用中のパイプラインが存在しうるうえツールには判別できないので、オペレータが安全に
  答えられる唯一の手がかりが名前です。タイル上部の notice には名前がありましたが、そこでは削除対象では
  なく質問の背景として読まれます。現在は破壊的な 2 つのタイル双方が名前を（複数なら件数も）示し、文言全体が
  複数形に切り替わります。

- **Start CDC のヒントが、すでにロックされている段階でテーブルを選ぶよう促していた問題。**
  "Pick all your tables before you start … Choosing everything you need up front keeps this
  smooth" はカード phase が `infra` のときにのみ描画され、これはプローブされた
  `cdc_stack_phase` が `infra` であることを要求します — まさに `selection_lock_reason` が
  テーブルピッカーを凍結する条件です（このボタンに到達しうるすべてのマイグレーションタイプで）。
  チェックボックスが無効なのにヒントがそれを指していました。

  現在は事実と**実際に有効な**解決策を状況別に示します: Full Load 後は **Start over** のみが範囲を
  変更します（Full Load のロック節が優先し、cdc-stack の削除では解除され*ません* — 本修正の最初の草案は
  オペレータを ~45 分の teardown に送り、それでもピッカーは同じくロックされたままでした）。CDC only の
  セッションではインフラの削除と再デプロイが実際に機能します。Full Load 後の文言には集合が固定される
  **理由**も含めました — スナップショットと一致することがギャップレスな引き継ぎの前提です。

## v0.1.213

### 追加

- **CDC シンクのコンピュートを UI から調整可能に — Settings → Performance → CDC →
  "Sink compute (MCU)"。** マニュアルは以前から、シンクが追いつかない場合は（ソースではなく）
  `SinkMcuCount` を上げるよう案内してきました。シンクがパイプラインの CPU バウンドな半分であり、
  シングルタスクの Debezium ソースは CPU に余裕があるためです。ところがアプリはそのパラメータを
  **一度も送っていませんでした** — `grep SinkMcuCount src/` は 0 件で、すべてのデプロイが静かに
  テンプレート既定値を使い、`submit_update` が `UsePreviousValue` としてそれを引き継いでいました。
  マニュアルの助言を実行する唯一の方法が CloudFormation コンソールでスタックパラメータを直接
  編集することであり、「コア機能はすべてブラウザから到達可能」という原則に反していました。
  今後は 3 つの経路すべてで `SinkMcuCount` を渡します（インフラ作成、Start CDC、および読み取り
  専用のパラメータプレビュー — プレビューが実際のデプロイと異なる値を示さないように）。

  提供値は 1 / 2 / 4 / 8 のみで、数値入力ではなくドロップダウンで描画します。これは MSK Connect
  API の `mcuCount` の有効値（ワーカーあたり最大 8）であり、数値フィールドなら 3 も受け付けて
  しまい、課金の始まった Start CDC の数分後に CloudFormation が拒否します。保存前にこの集合で
  厳密に検証します。

  ツールの既定値は意図的にテンプレートと同一（4）です。異なる値だと、このパラメータを送る前に
  デプロイされたスタックでは実際の設定変更として読まれ、次の Start CDC で RUNNING な
  コネクタ 2 つを不必要に再作成し、回収されない MSK パーティションクォータを消費します。

### 変更

- **Settings → Performance フォームをセクションに分割し、各セクションが自身の反映タイミングを
  明示します。** 従来はすべてを "applies to the next run" と表示していましたが、これは
  Full Load / Validation のノブにのみ当てはまります（ローダーと検証器が実行ごとに
  `load_config()` を呼ぶ）。CDC のノブは CloudFormation パラメータなので読み直す主体がなく、
  すでにストリーミング中のシンクは Start CDC がコネクタを更新するまで現在の容量を保ちます。
  そのため CDC セクションは "applies to the next Start CDC" と表示し、確認トーストも各ノブの
  実際のタイミングを繰り返します。グルーピングを config レジストリへ移したことで潜在的な
  描画バグも解消しました: 以前のループはタプルを走査しつつグループが変わるたびにヘッダを
  出していたため、あるグループのノブが連続していないと 2 つのヘッダに分割されていました。

- **マニュアル §7（パフォーマンスとチューニング）にシンク MCU 変更の反映タイミングを記載**
  しました。シンクのリサイズだけのために Start CDC を再実行しても安全である点も含みます:
  コネクタの `Capacity` は in-place 更新なので、シンクは再作成ではなくリサイズされます —
  テーブル集合の変更と違い、パーティションクォータのコストもレプリケーションのギャップも
  ありません。

## v0.1.212

### Fixed

- **gapless な開始が不可能なウォーターマークにも「Automatic — gapless from Full Load」を提示していました。**
  このオプションは「再開座標が 1 つでもあるか」で判定されていましたが、ハンドオフは MSK の
  `connect-offsets` に binlog の **file:position** をキーとするレコードをシードする方式です — in-VPC の
  シーダーはそれが無いウォーターマークを拒否し、`build_watermark_params` は全て空の値を返すため、
  テンプレートはシーダーをスキップし、コネクタはソースの **現在** の binlog から開始します。したがって
  GTID のみの場合「gapless (recommended)」と *Ready* が表示される一方、Full Load 中のすべての変更が静かに
  失われ、Validation まで、あるいはカットオーバー後まで気づかれませんでした。

  これは理論上の話ではありません: 2 つの座標は独立に劣化する別々のクエリから得られます —
  `SHOW MASTER STATUS` は `REPLICATION CLIENT` 権限を必要とし (RDS/Aurora ではしばしば制限される)、
  `@@GLOBAL.gtid_executed` は通常のグローバル読み取りです。Automatic は `can_seed_offset()` で判定するように
  なり、GTID のみのケースには独自の文言を使います — 「needs a Full Handle watermark」とは言わず
  (ウォーターマークは存在する)、欠けている binlog 位置とその結果、そして対処法 (`REPLICATION CLIENT` を
  付与して Full Load を再実行) を明示します。
- **CDC ステップは、別のテーブルをストリーミングしているパイプラインにも Attach を提示していました。**
  v0.1.211 はプランレベルのバナーを保護しましたが、このパネルは別の描画経路であり、検査が一切ありません
  でした。同じスコープ検査で Attach を提示しないようになりました。

### Changed

- **アタッチが安全でない場合は、デプロイを進むべき道として提示します。** デプロイフォームは
  「Deploy a separate CDC pipeline instead」という名前で警告の三角形の背後に折りたたまれていました —
  そのため候補が不一致のとき、運用者は押してはいけない目立つ青い Attach ボタンを見て、正しい操作は
  危険なものに見え、しかも **隠れて** いました。アタッチ可能な候補が無い場合は展開状態で
  「Deploy a CDC pipeline for this table set」というタイトル、警告グリフなしで表示されます。アタッチが
  **有効** な場合は折りたたみと警告を維持します — 2 つ目の MSK クラスタは高価で、意図される場合が稀だからです。

### Tests

- UI の gapless の主張が、シーダーが実際にデプロイされるかどうかと一致することを、ウォーターマークの 4 つの
  形すべてについて検証する不変条件テストを含みます。変異 4 件を検出。当初 1 件が通過しました —
  `can_seed_offset()` を `has_coordinates()` に戻す変異 — 他のすべてのテストがフラグを事前計算して渡すため、
  配線が未検証でした。

## v0.1.211

### Fixed

- **異なるテーブル集合をストリーミングしている CDC パイプラインにも「Attach」を提示していました。**
  アタッチはセッションを稼働中のパイプラインに向け、そのパイプラインがストリーミング中であるため
  Data Migration を `DONE` に昇格させ Validation を解放します。実アカウントで確認: あるスタックが
  `ecommerce_demo.*` の 11 テーブルを複製している一方、セッションは直前に `ecommerce.*` の 8 テーブルを
  投入していました。アタッチしていれば移行完了と報告してカットオーバーへ進めさせながら、**このセッションが
  投入したすべてのテーブルには CDC が一切付かず**、ウォーターマーク以降のソース変更をすべて静かに失って
  いました。

  候補パイプラインがこのセッションの投入テーブルを複製していない場合はアタッチを提示せず、どのテーブルが
  カバーされないかを正確に示す通知と、2 つの進め方 (このテーブル集合向けに CDC をデプロイする、または選択を
  そのパイプラインに合わせる)、そしてアイドルのインフラが課金され続けている旨を表示します。意図的に非対称
  です: パイプラインが選択より **広い** 場合は不一致ではありません — 別のテーブル集合を並行して扱っている
  可能性があり、このセッションが所有するものは何もカバーされずに残りません。また、テーブル集合を読み取れない
  候補はアタッチ可能なままにします — 未調査のスタックをブロックすると 2 つ目の高価な MSK クラスタのデプロイへ
  誘導してしまい、それはまさにこのバナーが防ごうとしているものです。

### Changed

- **Start over が、稼働中の CDC パイプラインをこのセッションのものだと示唆しなくなりました。** スタック名を
  明示し、以前のセッションが残したものか、同じアカウントを見る別のウィンドウが使用中である可能性を明確に
  述べます — スタックに所有者タグが無いため、ツールには判別できません。「Leave CDC untouched」は、他の何かが
  そのパイプラインを使っている場合の正しい選択として説明され、先延ばしのようには読めません。

## v0.1.210

### Fixed

- **Start over が、別の名前でデプロイされた cdc-stack の削除を提案しませんでした。** CDC は一切ないと
  報告した直後、CDC ステップへ移動すると `mysql-dsql-cdc-stack-0729-new` への *アタッチ* を尋ねました —
  アカウントに実在するスタックについて 2 つのプロンプトが矛盾していたのです。Start over の 2 つのシグナル
  (`cdc_stack_phase`、`cdc_connector_names`) は **この** セッションが対象とする名前に限定されるため、
  以前のセッションがデプロイしたスタックやカスタムのサフィックスを持つスタックは見えていませんでした —
  そして沈黙していた方が、MSK / NAT の課金を止められたはずのプロンプトです。Start over も検出済みの
  スタックを参照するようになり、削除対象は提案した **まさにその** スタックとして解決されます (提案だけを
  検出一覧に合わせると、削除を提案した後に存在しない名前を対象にし、静かに何もせずインフラの課金を
  残すことになります)。検出されたスタックが複数ある場合は提案はしますが選択はしません — それぞれが別の
  パイプラインである可能性があるため、どれを削除するかは CDC ステップで運用者が決めます。

### Deployment

- `0.1.209` を ECR Public に公開し、テンプレートの `ContainerImageUri` 既定値をそこに向けました。既定値は
  `0.1.188` まで遅れており (21 リリース遅れ)、これは新規に `git clone` した利用者がデプロイするイメージ
  であるため、これを強制するガードテストが再び通過します。ソウルの Fargate スタックも同じビルドに更新しました
  (change set: TaskDefinition と Service のみ、24 個のパラメータはすべて保持)。

## v0.1.209

### Fixed

- **破棄された行ごとに「Reload」ボタンがありましたが、Reload はテーブル全体に作用します。** 3 行が
  破棄されるとカードが 3 枚でき、それぞれの Reload が完全に同じ動作をしながら、その行だけを処理するように
  見えていました。破棄された行は **テーブルごとに 1 枚のカードへグループ化** され、Reload も 1 つになりました。

### Changed

- **1 つのテーブルの破棄行を、カード 1 枚ずつではなくコンパクトに表示します。** カードごとにテーブル名と
  同じ理由を繰り返していたため、3 行の破棄がほぼ同一のボックス 3 枚で画面を埋めていました。テーブルごとの
  1 枚のカードがテーブル名と理由を 1 度だけ述べ、件数を表示し (「3 rows dropped」)、主キーを monospace の
  チップとして列挙します — 件数が増えても読める形です。チップが 12 個を超えると「+N more」で省略され、
  件数バッジは常に実際の合計を報告し、完全な一覧はダウンロード可能なエラーログにあります。1 つのテーブル内で
  理由が実際に異なる場合はすべて保持します — 重複排除が 2 つ目の原因を隠してはならないため — 主キーを
  解析できないメッセージも消えずに理由を残します。

### Tests

- 変異 6 件を検出 — グループ化の削除、異なる 2 つの理由を 1 つに潰す、チップ上限の削除、件数バッジが実際の
  合計ではなく省略後の数を報告するケースを含みます。

## v0.1.208

### Fixed

- **複数行が破棄されたのに、一覧には 1 行しか表示されませんでした。** 件数は「3 rows permanently
  dropped」なのに下の一覧はちょうど 1 件 — パネルが `latest_messages()` から構築されており、この関数は
  **テーブルごと** に 1 メッセージしか保持しないため(最後の書き込みが勝つ)、N 行破棄したテーブルが 1 行
  しか列挙されず、同じ画面の 2 つの数値が食い違っていました。破棄された各行がそれぞれの主キーとともに
  表示されます — 主キーが各エントリの実行可能な部分 (ソースを検索する際に使う値) だからです。行ごとの
  レコードを渡さない呼び出し元 (旧来の呼び出し箇所、またはインメモリログが失われた復元セッション) には、
  何も出さない代わりにテーブル単位の表示を維持します。

### Changed

- **ギャップ受け入れ時に、ほぼ同一の緑のボックスが 2 つ出なくなりました。** 確認通知が、すぐ上の完全性
  バナーが既に述べている内容 (件数、テーブル、次のステップの解放、Validation がギャップを報告すること) を
  繰り返していました。今はバナーに無い事実だけを載せた 1 行 — ソース値を修正してテーブルをリロードすれば
  ギャップは閉じられる — と、クリックを認識するチェックマークで表示します。
- **エラーログのダウンロードを受け入れボタンの直下から移しました。**「Accept quarantined rows &
  continue」のすぐ下にあると、その決定の副次的な選択肢のように読めましたが、実際には同じ行ごとの情報を
  持ち帰る手段にすぎません。今はそれが直列化する詳細のそばに配置されます。
- **ウォーターマークのテーブルごとの件数が周囲のパネルと調和します。** Quasar の既定の展開ヘッダー
  (灰色の全幅バーと大きな先行グリフ) は平坦なパネルを横切る重い帯であり、件数の行は上の座標とは異なる
  配置を使っていました。今は両方がラベル + monospace 値の同じ形を使い、ヘッダーもフィールドラベルと
  同じサイズです。
- **「Workloads to migrate」の下の常設の説明文を削除しました。** その 3 つの主張はいずれも、読み手に
  とってより有用な場所で既に述べられています: ピッカーの説明文が選択の出所を伝え (すぐ上にバッジで列挙)、
  Export watermark パネルが約束ではなく実際の座標を示し、確認ダイアログがコミットの瞬間にソースは
  読み取り専用であることを明示します。

## v0.1.207

### Changed

- **ギャップ受け入れの操作が、それが実行する判定の下に移動しました。** 隔離パネル内で描画されており、この
  パネルは完全性バナーより *前* に来ます — そのため運用者は、判断の対象である結論を読む前に決定を求められて
  いました。順序は、行ごとの詳細 → 判定 → 判定が説明した操作 → ダウンロード になりました。
- **「Data errors」の見出しと件数を削除しました。** エラーがある場合、既に上にテーブル・主キー・理由と
  ともに全件が列挙されているため、件数を繰り返す見出しは同じ事実の 4 回目でした。無い場合は
  「No data errors recorded.」の上にセクションヘッダーを描き、不在を主張するブロックになっていました。
  このセクション固有の価値はダウンロードなので、ボタンのみを残しました。
- **ダウンロードボタンの名前を、ファイル形式ではなく読み手基準に変更しました。**「Download error log
  (NDJSON)」は誰も尋ねていない形式を前面に出し、Full Load と CDC の両方にダウンロードがあるのに、
  どちらのエラーなのかを伝えていませんでした。今は「Download Full Load error log (3 errors)」/
  「Download CDC error log (N errors)」と表示し、形式と 1 行あたりの内容はツールチップに移しました。

### Fixed

- **「Accept quarantined rows & continue」ボタンが無反応に見えていました。** クリックは **動作していました** —
  ステップを完了にし、次のステップを解放し、activity log にも記録します — しかし描画経路が受け入れフラグを
  誰も読んでいなかったため (次の投入実行時のみ消費される)、パネルとボタンが同一のまま再描画されていました。
  ボタンは緑の「Gap accepted — Full Load marked complete」通知に **置き換わり**、今何が可能になったかも
  伝えます — 2 度目に押しても同じく見えないクリックを誘う操作要素は残しません。
- **受け入れたギャップが依然として問題として報告されていました。** amber の「Full Load finished with
  issues」バナーが緑の確認通知の直下に残り、運用者が明示的な判断で解決したまさにそのことを再び問題として
  提示していました。今は「Full Load complete — with an accepted gap」と表示し、破棄された行を明示して
  Validation を指し示します — ただし全行が投入されたとは決して主張しません (事実ではないため)。**本物の
  失敗** がある実行はフラグが設定されていても警告を維持するため、ギャップの受け入れがリトライ可能な作業を
  覆い隠すことはありません。

### Changed

- **Snapshot row counts をウォーターマークのパネルに調和させました。** パネルの *下* に全幅の展開として
  ぶら下がり、枠付きの `ui.table` を包んで独自のソート可能なヘッダーまで備えていました — 画面の他のどこでも
  使っていないスタイルの 2 つ目の視覚的コンテナでした。テーブルごとに 1 つの値なので、今はパネル内の
  ラベル付き行として上部の座標と同じ形で表示し、右寄せの monospace と桁区切りで数値が揃い一目で比較できます。
  リストが長くなり得るため既定の折りたたみは維持します。

### Tests

- 変異 6 件を検出。当初 1 件が通過しました — 描画呼び出しから
  `quarantine_accepted=migration_state.accept_quarantined_rows` を削除する変異 — 他のすべてのテストが
  フラグを直接渡すため **配線** が未検証でした。今セッションで state→render の配線の穴がすり抜けたのは
  3 度目なので、2 つの描画呼び出しを covering する構造的な断言を追加しました。

## v0.1.206

### Changed

- **同じ破棄を 8 か所で告知していたのを整理しました。** 3 行の隔離が、要約チップ、行の Status バッジ、
  Attempts セル、セクションヘッダー、行ごとのカード、完全性バナー、data-error の件数、そして赤い
  「Load failed」ボックスの 8 か所で報告されていました。各ボックスが 1 つの役割だけを担います:
  - **Attempts** セルは繰り返しません — 同じ行の Status バッジが既に「3 dropped」チップ (ホバーで説明) を
    持っており、1 つのテーブル行で同じ事実を 2 度述べていました (その他のエラーは引き続き
    `1 · 3 errors`);
  - 隔離セクションの **件数ヘッダー** を削除しました。このセクションは他のどこにもない行ごとの詳細
    (どの行か、なぜか、Reload) を示し、判定はバナーが担います;
  - 隔離が **唯一** の不完全性である場合、赤い **「Load failed」** ボックスを抑制します。バナーの内容を
    例外クラス名とともに赤で繰り返し、amber の「残りは投入された」という枠組みと矛盾していました。
    決して投入できない行だけの実行に「failed」は過剰です。本物の失敗は原文のまま引き続き表示されます。
- **Export watermark が統計テーブルの下に移動し、コンパクトになりました。** 区切り線とテーブルごとの
  進捗の間にあり、進捗テーブル (および完了した実行では完全性判定と隔離の詳細) を静的な参照データの下に
  押し下げていました。一度読む出自情報なので、ライブ詳細の後に配置しつつ、refreshable 領域の **外側** で
  描画を維持し、~1.5 秒のポーリングが行数の展開を折りたたまないようにしています。4 つの固定座標は、
  4 行のために「Field」「Value」ヘッダーまで備えたソート可能な 2 列の `ui.table` でしたが、1 つの枠付き
  パネル内のラベル付き monospace 行になり、識別用のサマリーはヘッダー行に、利用不可の座標は欠損値のように
  見えないよう淡色にしました。テーブルごとのスナップショット件数は本来的に表形式なので、折りたたみ
  テーブルとして維持します。

### Tests

- 変異 4 件を検出。当初 1 件が通過しました: 描画順序の断言が `src.index("_live_detail()")` を使っており、
  これは `def` の行に先にマッチするため、2 つの呼び出しを入れ替えても通過していました。今は AST で
  **呼び出し** の行番号を比較し、実際に入れ替えて検証しました。

## v0.1.205

### Fixed

- **隔離のヘッダーが行数ではなくテーブル数を数えていました。** すぐ下のバナーが「3 rows permanently
  dropped」と言っているのにヘッダーは「Quarantined rows (1)」と表示され、同じ画面の 2 つのボックスが
  同じ数値について食い違っていました。ヘッダーが数えていたリストは *テーブル* ごとに 1 エントリ
  (そのテーブルの最新メッセージ) です。行数とテーブル数を分けて報告するようになりました:
  *「3 rows permanently dropped across 1 table — the rest of each table loaded」*。

### Changed

- **破棄された行が、1 行の生ログではなくラベル付きの 3 つの事実として読めます。** 以前は生のログテキスト
  (`quarantined row pk[id=3]: datatype limit greater than 1048576 bytes not supported for bytea`)
  で表示され、テーブル名は上のバッジに、主キーは文中に埋もれていました。今は amber のカードで表示します:
  テーブル名を目立つテキストで、**主キーを独立した monospace チップとして** (ソースを検索する際に使う
  実行可能な手がかりであるため)、「dropped」バッジ、そしてその下に冗長な `quarantined row pk[...]` の
  接頭を除いた技術的な理由。解析できないメッセージは加工せずそのまま表示します。
- **Attempts 列がその数値の意味を伝えます。** `1 · 3 err` はリトライ回数のように読め、それが *ターゲットが
  永久に保持しない行数* であるという手がかりが皆無でした。恒久的に隔離された行は
  `1 · 3 rows dropped`、それ以外は `1 · 3 errors` と表示します。
- **「Accept quarantined rows & continue」の横の重複した説明文を削除しました。** 完全性バナーの対処案内と
  同じ内容 (ソース値を修正して当該テーブルを Reload するか、ギャップを受け入れる) であり、同じ画面に同じ
  助言が 2 度出ていました。バナーは判定と対処を併せて示すため、バナー側を残します。

### Tests

- 変異 5 件を検出 — テーブル数ヘッダーの復元、難解な `err` 表記の復元、不正な形式のメッセージから誤った
  主キーを取り出すケースを含みます。

## v0.1.204

### Fixed

- **復元されたセッションで「Accept quarantined rows & continue」ボタンが消えていました — 完全な行き詰まり。**
  Full Load は `FullLoadIncompleteError` で終わり、そのメッセージは運用者にまさにそのボタンを使うよう案内
  しますが、アプリ再起動後はボタンが描画されませんでした。quarantine-only の判定が **インメモリ** の
  `ErrorLogStore` の行を数えていたため、再起動でカウントが 0 になり判定が `False` になっていました。他の
  復旧経路もありません — 恒久的に拒否された値はリトライしても投入されません — 残るのは「Start over」だけ
  でした。カウントは **ジョブの chunk** から取得するようになり (ジョブストアは永続的)、旧バージョンが
  書いたジョブでも動くようエラーログのスキャンにフォールバックします。未完了テーブルがある場合に
  override を保留するガードは変更ありません。

### Added

- **失敗が永続的な activity log に診断情報を残すようになりました。** activity log はセッションより長く残る
  記録ですが、失敗エントリの 3 種類はそれだけではトラブルシューティングできませんでした:
  - **隔離された各行** はインメモリのエラーログにのみ記録されており、再起動後は *どの* 行が失われたのか
    分からず、件数だけが残っていました。破棄された各行が主キー、拒否理由、そしてテーブルの残りは正常に
    投入された旨を記録します。共有ヘルパー経由で 3 つの投入経路 (in-process、シャードワーカー、単一
    テーブルワーカー) すべてに配線しました — シャードされるテーブルは大きいテーブルであり、手作業で
    確認される可能性が最も低いケースです。
  - **「1 of 8 table(s) did not fully load」** は件数であって診断ではありませんでした。実行サマリーが
    影響を受けたテーブルとその理由を明示し、重複を除いて 8 件に制限 (「+N more」表記) することで、大規模な
    実行がローテーションログを溢れさせないようにしました。
  - **「connector X failed」** は原因を示していませんでした。他のコネクタの状態 (パイプラインのどちら側が
    壊れたか)、DLQ の深さ、テーブルごとのエラー数、そしてスタックトレースを見るための CloudWatch
    ロググループへのポインタを含めます。ポーリングがまだ診断情報を集めていない場合は穏やかに縮退し、
    実際に読み取っていない DLQ の深さを報告することはありません。

### Tests

- 変異 6 件を検出。当初 1 件が通過しており、今はカバーしました: コネクタの遷移が `detail=None` を渡す変異 —
  他のすべてのテストが詳細生成関数を直接呼んでいたため **配線** が未検証でした。先に復元セッションの
  テーブル選択バグを出荷したのと同じ種類の穴です。

## v0.1.203

### Added

- **Full Load のテーブルで、行が破棄されたテーブルを明示します。** 隔離が発生したテーブルも `DONE` で
  終わるため、Status バッジはクリーンなテーブルと **同一** でした — 唯一の手がかりはテーブル全体の下にある
  黄色いパネル 1 つで、それは *どの行* かを示さず、スクロールすると見えなくなります(該当行が別のページに
  ある場合すらあります)。2 つのマーカーを追加し、どちらも amber 色で、ホバー時に自ら説明します:
  - 行の `Done` バッジの隣に置く輪郭線の **「N dropped」** バッジ — ツールチップが何が起きたか、残りの行は
    正常に投入されたこと(失敗ではなく `DONE`)、ギャップを閉じる方法(ソース値を修正し当該テーブルを
    Reload)を説明します;
  - テーブル上部のステータス要約に置く **「Dropped: N rows」** チップ — スクロールする前に `Done: 8` と
    同じ視野で損失が見えるように。報告された実行が完璧に見えた、まさにその要約です。

  どちらも実際に破棄があった場合にのみ描画され、クリーンな実行では変化ありません。

### Tests

- 要約チップ(有無・複数形)、行ごとのツールチップ、そして Quasar スロットテンプレートの契約検査を網羅
  しました — テンプレートが読むすべての `props.row.*` キーは行マッピングが提供しなければなりません。最後の
  項目が重要な理由: スロットのキーが誤っていると **実行時には空白で描画されるのにスイートは通過** します。
  キー名を変更する変異が検出されるようになりました。変異 4 件を検出。

## v0.1.202

### Added

- **Validation がターゲットの不足分を、移行が破棄した行に帰属させます。** 行が隔離されたテーブル
  (DSQL が保存できない値) はターゲットが不足するため、Validation は単に `MISMATCH` /「investigate」と
  報告し、マニュアルは運用者に *「不足分を Full Load エラーログ / CDC DLQ と照合せよ」* と案内していました —
  ツールが既に持っていた情報なのに。Validation には隔離に関する知識が **一切** ありませんでした。今は:
  - 不足分が破棄された行数と **正確に** 一致する場合、*「Fully explained: N rows were permanently
    dropped during the migration … this deficit is expected, not new data loss」* と表示されます;
  - 不足分が **より多い** 場合は *「Partly explained: … but N more are missing and are NOT accounted
    for」* と表示され、調査が必要な箇所を正確に指し示します。正確な一致を要求することが安全装置です:
    4 行不足で 1 行破棄なら 3 行が未解明であり、それを「想定内」と呼ぶことこそ、本物の損失がこの検査を
    すり抜ける経路です。
  - 判定は意図的に依然として **失敗** です。それらの行は実際に存在しないため、この帰属はギャップを解明する
    ものであって免除するものではありません — 隔離がテーブルを `matched` に反転させ、失われたデータの上で
    カットオーバーを解放することはありません。
  - アプリ再起動後はテーブルごとの件数が失われるため (永続化されない)、不足分を推測せず未解明として
    報告します。

  件数は Full Load ジョブの chunk (`quarantined_rows_by_table`) から流れ、完成したレポートに一度だけ
  付与されます。これによりソースとターゲットの比較は 2 つのデータベースのみの純粋関数として保たれます。

### Docs

- マニュアル §4.5 に、Full Load が隔離した行への以後の変更を CDC がどう扱うかを記載しました: `DELETE` は
  0 行に一致してサイレントに適用され (正常 — 意図した最終状態が既に成立しており、エラー扱いは冪等性を
  壊す)、値を 1 MiB 未満に縮める `UPDATE` は sink の upsert によって **ギャップを修復** し、依然として
  超過する `UPDATE` は DLQ に再隔離されます。2 つの帰結も明記: ギャップは自ら知らせない (報告するのは
  Validation) こと、0 行の delete は通常の再生と区別できないこと (冪等性のための意図的なトレードオフ)。
- マニュアル §5 の手作業による照合の指示を、新しい帰属の説明に置き換えました (en/ko/ja)。

## v0.1.201

### Fixed

- **行を永久に破棄した Full Load が、依然として「全てのソース行を投入した」と報告していました。**
  実際の実行で報告: 「Quarantined rows (1) — these rows were permanently dropped」の黄色いボックスの
  すぐ下に「Full Load complete — All 8 tables loaded every source row」の緑のボックスがあり、当該
  テーブル自体は `12 / 15` と表示されていました。原因は 2 つで、いずれも修正しました:
  - テーブル単位の `complete` 判定が投入数とソース推定値の比較のみで破棄を認識できず、推定値の 20%
    サンプリング許容差(`information_schema` の値はサンプリング由来で双方向にずれるため存在)が 15 行
    テーブルの 3 行不足を静かに吸収していました。隔離された行は推定ノイズではなく**確定した**損失なので、
    基準値の比較より**先に**判定を失敗させます — 推定値が全く無い場合でも検出されます。
  - その件数が判定まで到達していませんでした: `ChunkState`/`FullLoadTableRow` に隔離フィールドが無く、
    実行単位のサマリーが**構造的に**認識できませんでした。エンジンは既に破棄をエラーログに記録し不完全な
    投入として扱っていたので、chunk にも件数を記録し、完全性サマリーがそれを読むようにしました。
- **破棄された行が、想定内の推定値のずれとして報告され得ました。** 基準値が近似の場合、件数の差は
  (正当に)「counts differ from the pre-load estimate … This is expected」という穏やかな情報通知として
  表示されます。隔離された行はそこに属し得ないため(サンプリング推定値では書き込めなかった行を説明できない)、
  常に「Full Load finished with issues」として表示され、テーブル名と件数が明示され、別個の row-count
  mismatch として二重報告されません。
- **対処の案内が、該当しないコントロールを指さなくなりました。** 隔離が発生したテーブルは `DONE` で終わる
  ためリトライ対象ではないのに、バナーは失敗が無くても「Retry the failed tables」と案内していました。今は
  ソース値を修正してそのテーブルを Reload する(またはギャップを受け入れる)よう案内し、実際に失敗した
  テーブルがある場合にのみリトライに言及します。

## v0.1.200

### Fixed

- **Prerequisites のガードメッセージが右寄せで表示されていました。** 事前チェック後にテーブルを追加すると
  「Re-run the prerequisite checks — … was added to the selection after the checks ran…」が右端に
  張り付いて表示されていました。この行は本来 primary の「Continue」ボタンだけを収めるため
  `justify-end` になっており(デザインシステム上、primary アクションは右)、そのボタンを**置き換える**
  ガード文がその配置を継承していたのです。ボタンがある場合にのみ右寄せし、メッセージは左寄せするように
  なりました — 説明対象の内容の横で文章として読めます。Data Migration・Schema Conversion・Validation の
  他の `justify-end` 行も確認しましたが、いずれもボタンのみを収めており同じ欠陥はありませんでした。

## v0.1.199

### Fixed

- **復元されたセッションでは、依然として全てのターゲットテーブルが事前チェックされていました。**
  v0.1.198 は既定値を `generated_node_ids` に紐づけていましたが、このフィールドは「Generate DDL for
  selected」を押さないと設定されません — そのため、それを押さずに Apply したセッション(またはその後
  Clear を押したセッション)はこのフィールドが空のまま復元され、そのまま「ターゲット上の全テーブル」
  フォールバックに落ちて全てを再選択していました。「Start over」で直ったように見えたのは、新しい
  セッションが generated ids を再構築するからにすぎません。既定値は Schema Conversion 自身の apply と
  同じ方法(`_selected_apply_names`)で手順 2 の範囲を解決するようになりました: コミット済みの
  generated ids があればそれ、**無ければ ticked ids** — どちらも永続化されるため再起動に耐えます。
  ターゲット既存へのフォールバックは、どちらも不明な場合にのみ使われます。

### Tests

- 欠けていた配線の検証を追加しました: 呼び出し元から `ticked_node_ids` を削除する変異が全テストを通過して
  しまい、これがまさにこのバグが出荷された経路です — 純粋なヘルパーは正しくテストもあったのに、UI は依然と
  して過剰にチェックしていました。新しいテストは画面の `default_migration_selection(...)` 呼び出しを解析し、
  ticked の範囲を渡していなければ失敗します。変異 3 件を検出(ticked フォールバックの削除、generated より
  ticked を優先、呼び出し元の配線解除)。

## v0.1.198

### Fixed

- **「Tables to migrate」が Schema Conversion で選んだ項目ではなく、全テーブルをチェックしていました。**
  既定値が「ターゲットに既に存在するすべてのテーブル」だったため、以前の実行から残っているテーブルを持つ
  ターゲットではそれらを黙って全て再選択し、意図的な手順 2 の選択を破棄していました — 実際のセッションで
  3 つ選んだのに 11 個がチェックされていると報告されました。しかも要求より**多く**移行する方向の既定値で、
  長時間実行される投入では誤った方向です。

  事前チェックは、このセッションの Schema Conversion の選択があればそれになり、このセッションで何も
  生成していない場合(再接続、またはスキーマが外部で適用された場合)にのみターゲット既存の集合へ
  フォールバックします — その場合は手順 2 の選択が本当に不明で、空の既定値では説明もなく 0 件チェックの
  画面になってしまうためです。4 箇所の呼び出し元が `default_migration_selection()` ヘルパーを共有するので、
  互いに食い違うことはありません。
- **ピッカーの説明文が、実際にチェックされたものではなく既定値を説明していました。** 常に
  「Pre-selected: N table(s) already on the target」と表示されていましたが、既定値が Schema Conversion に
  従うようになった時点で事実ではなくなりました。今は実際の事前チェック数を全体に対して示し、その集合の
  出所を明示します(「selected in Schema Conversion」対「already on the target」)。2 つの集合が異なるかで
  判定するため、再接続したユーザーにこのセッションで行っていない手順 2 の選択だと伝えることはありません。

## v0.1.197

### Fixed

- **スキーマ適用中にアプリを再起動すると、そのステップが永久にスピンし続けていました。** 実際の
  セッションで報告: 「Applying converted DDL to the target...」の実行中に UI を再起動し、再接続後も
  スピナーが止まらず Apply コントロールがロックされたままでした。適用は in-process で走り、その job id は
  意図的に永続化されないため、再起動は作業を停止させると同時に**ハンドルも失います** — ステップは
  スナップショットから `IN_PROGRESS` として復元され(スピナーを描画)、状態を確定させるポーリングタイマーは
  job id が無いと即座に return していました。結果、これを解除できるものが何もありませんでした。

  生きた適用ハンドルの無い再接続では、ステップを `FAILED` に調整し(`DONE` ではありません: 完了を証明する
  レポートが無く、実際に完了していないため)、何が起きたかを説明します — 再起動前に作成されたオブジェクトは
  すでにターゲットにあり、「Skip if exists」で再実行すれば既存オブジェクトに触れずに残りを完了できます。
  job id を保持している**本当に進行中**の適用はそのままにします。ステップ 4(Validation)には既にあった
  この調整が、ステップ 2 には無かったのです。

### Changed

- **一括 Apply が、上の Generated DDL 一覧に対する操作として読めるようになりました。** このカードは一覧の
  下にあり、タイトルが文字通り「Apply to target」— 各行の個別ボタンと同じ 3 語 — だったため別機能のように
  見え、説明文が「…in the Generated DDL list above」で 2 度も上を指し示す必要がありました。カードの
  タイトルは「Apply generated DDL to target」になり、本文がライブな件数で範囲を明示し(「Applies the 7
  objects from the Generated DDL list above」)、ボタンも何を適用するかを名指しします
  (「Apply all 7 generated objects to target」— 範囲が曖昧だった「Apply all to target (7)」を置き換え)。
  範囲が 1 オブジェクトのときは個別適用の案内文を省略します — ボタンが既に行うことを指示するだけなので。

### Docs

- `CLAUDE.md`: UI が**表示する**バージョンは `pyproject.toml` ではなくインストール済みパッケージの
  メタデータ(`importlib.metadata`)由来であることを記録しました — editable インストールはコード編集を
  即座に反映しますがバージョンは更新しないため、バージョン更新後は再起動前に **`uv sync`**
  (`uv lock` だけでは不十分)が必要です。これでローカル UI が 6 リリース遅れていました。

## v0.1.196

### Fixed

- **ターゲットの主キー照会が、実際の Aurora DSQL では全テーブルの全カラムを返していました。**
  v0.1.192 で追加した `target_primary_key_columns()` は `pg_index.indkey` 全体を unnest して
  いましたが、実際のキーは先頭の `indnkeyatts` 個のみで、残りはインデックスの非キー stored/included
  カラムです。DSQL ではこれは例外ではありません: すべての primary index がテーブルの残りのカラムを
  ペイロードとして保持しており、11 テーブルのスキーマで `indnatts` が最大 14 に対し `indnkeyatts` は
  全て 1 で、この関数は `information_schema.key_column_usage` と **11 件中 11 件**で不一致でした。

  結果は v0.1.192 の意図と正反対でした: 全カラムのリストが適用済みの複合キーと一致することはないため、
  データがあるターゲットへのキー変更を伴う append は**すべて拒否**され、ありえない「実際の主キー」が
  メッセージに引用される状態でした。unnest を `indnkeyatts` で制限して修正し、同じクラスタで再検証して
  11/11 一致、存在しないテーブルは引き続き `None` を返します。

  ライブクラスタ(`ap-northeast-2`)に対し**読み取り専用**で検証: `unnest … WITH ORDINALITY`、
  `JOIN LATERAL`、`pg_index.indisprimary/indkey/indnkeyatts`、`pg_table_is_visible`、
  `pg_attribute` はいずれも DSQL で動作し、`indkey` が `'2 1'` の実在する 2 キーインデックスが
  カラムを**インデックス順**で返すことを確認しました — 複合キー戦略が依拠する保証そのものです。

### Tests

- `_PkCursor` のダブルが、あらかじめ用意した主キーをそのまま返すのではなく、クエリのキーカラム制限を
  実際に反映するようになりました。つまり statement に `indnkeyatts` が無ければ stored カラムまで返し、
  ライブクラスタの形状を再現します。新規テスト 2 件(ペイロード除外、複合キーの順序維持とペイロード除去)は
  制限を外すと失敗します。以前の fake では、実在する全テーブルで誤っている関数のまま 2394 件すべてが
  通過していました。

## v0.1.195

### Tests

- **Full Load の確認ダイアログを実際に開いて検証します。** v0.1.194 の開示は純粋なヘルパーと
  クロージャの構造的検査でのみ覆われていました — ダイアログが Start ハンドラ内で遅延生成されるためです。
  今は実際に駆動します: NiceGUI の `context.client`(Context インスタンスの読み取り専用プロパティ)と
  ダイアログ直前の `run.io_bound` によるターゲット照会をパッチし、捕捉した Start ハンドラを await して
  レンダーされたテキストとボタンラベルを断言します — テーブル名と「データは失われない」旨を含む通知、
  および再作成が無い場合の従来の「Confirm and start」経路。2 つの変異(通知の削除、ボタン名の未変更)は
  ソーステキストではなくレンダー結果で検出されます。

## v0.1.194

### Fixed

- **Full Load の確認ダイアログが、スキーマを再作成するテーブルを開示するようになりました。**
  v0.1.193 は適用済み PK がソースと異なる場合に空のターゲットを再作成しますが、その判断は確認
  ダイアログの**後**にエンジン内部で行われていました。そのためダイアログは「Confirm and start」と
  しか表示せず、テーブルがドロップ・再作成されることに一切触れていませんでした。失われるものは
  ありませんが(ターゲットは空で、DDL も Schema Conversion で承認済み)、Schema Conversion の外で
  ターゲットテーブルに加えた手動の変更は置き換えられるため、実行前に伝える必要があります。ダイアログは
  該当テーブルを情報通知として列挙し、ボタンを「Recreate and load」と表示します。**データがある**
  テーブルは影響を受けず、従来の Append / Drop & reload の選択(破壊的なラベルと赤いボタン)に従います。

### Added

- `schema_recreate_tables()` — 投入が PK を再作成する空のターゲットを返す純粋なヘルパー。ダイアログと
  エンジンが同じ集合を参照するようにします。

### Tests

- 開示ヘルパー(空のターゲットのキー変更、データ保有テーブルの除外、変換やインベントリが無い場合の沈黙)と、
  その一覧がパラメータとしてダイアログに渡されクロージャに捕捉されることの構造的検査を網羅しました。最後の
  テストが存在する理由: この開示を当初ダイアログのクロージャ内で `conv_state`/`inventory` を読むように
  書いており、そのスコープに存在しない名前だったため、**Start のクリックごとに `NameError`** が発生する
  一方でスイートは全て通過していたはずです(ダイアログを開くテストが無いため)。その欠陥の復元を含む
  4 個の変異が検出されました。

## v0.1.193

### Fixed

- **変更された primary key を、ターゲットの現状の形に append するのではなく、スキーマを作り直して
  反映します。** v0.1.192 は「衝突するものが無い」という理由で空のターゲットへの投入を許可しましたが、
  行の衝突については正しくても本質を外していました: PK の変更は**スキーマ**の変更であり、append では
  既存テーブルにキーを後付けできません。そのため元の単一カラムキーを保持したままの空のターゲットは
  すべての行を受け入れて成功と報告していました — ホットパーティションを避けるために Composite key
  戦略を選んだユーザーが、旧来の方式でキーが張られたテーブルを得て、しかもデータが投入済みのため
  破壊的な再投入しか修正手段がない状態です。誤った形でデータを黙って投入することは、拒否するより
  悪いことです。

  適用済み DDL が異なるキーを要求し、ターゲットが**空**の場合は replace 経路に昇格します: 適用済み
  DDL からターゲットを作り直し(失われるものはありません)、plain `INSERT` で投入するため、選んだキーが
  構造的に保証されます。**データがある**ターゲットは v0.1.192 と同じです — 実際のキーに基づいて判定し、
  不一致なら拒否します(そこでの `DROP` はユーザーが同意していないデータを破壊するため)。拒否メッセージは
  実際に利用可能な手段を示すようになりました: 通常は `Drop & reload`、sink がストリーミング中は
  テーブルの再作成が不可能なため「まず CDC を停止する」と案内します。
- **シャード化された投入が誤ったカラムで skip フィルタをかけていました。** シャーディングは*ソース*の
  PK を基準に決まるため、単一整数 `id` を持つテーブルは*ターゲット*キーが複合 `(leading, id)` でも
  シャード化されます — ところがシャードワーカーは `key_columns` をまったく渡していませんでした。
  importer がソースキーにフォールバックし、`(leading, id)` でキーが張られたターゲットに対して
  `WHERE (id) IN (…)` でフィルタしたため、`id` 単独ではターゲット上で一意ではなく、**別の行に一致して
  書き込まれていないソース行をスキップし得る**状態でした。シャード閾値(既定 100 万行)以上のテーブルのみが
  該当し、これは手作業で検証される可能性が最も低い投入です。シャードワーカーはターゲットキーを渡すように
  なり、キーが同一の場合はソースキーのフォールバックを維持します。

### Tests

- 空のターゲットのスキーマ再作成(旧キーを持つ場合を含む)、CDC 共存時の append とその区別された拒否
  文言、シャードワーカーの 2 つのキー経路を網羅しました。再作成昇格の削除、データ保有ターゲットへの適用
  (破壊的)、稼働中の sink 下での適用、シャードキーの欠落を含む 6 個の変異が検出されました。

## v0.1.192

### Fixed

- **推奨方式である Composite key 戦略を適用したテーブルを、空のターゲットに投入できませんでした。**
  Schema Conversion で「Composite key」(ツール自身がホットパーティション対策として推奨する方式)を
  選んで適用し、最初の Full Load を実行すると、*"configured with a changed primary key … Load it
  fresh (Drop & reload)"* でそのテーブルが失敗しました。ガードは append であれば「ターゲットは
  まだ元のキーを持っているはず」と仮定していましたが、Schema Conversion が複合キーを適用済みで、
  ターゲットは実際にそのキーを持っていました。安全な投入を危険と誤判定して拒否していたのです。

  さらに、エラーが指示する解決策には到達できませんでした。「Drop & reload」の選択肢はすでにデータを
  持つテーブルにしか描画されず、replace 集合もまさにその集合から*導出*されるため — 空のターゲットでは
  選ぶ手段がありませんでした。**Full load + CDC** はより深刻で、この場合 append 経路が強制される
  (DROP は稼働中の sink と競合する)ため、そもそも経路が存在しませんでした。

  Full Load は仮定せず、稼働中のターゲットに対してキーを解決するようになりました: **空のターゲット**
  は適用済みキーで投入し(競合する行が存在せず、ソースキーで一意な行はそれを含む複合キーでも一意)、
  **データがあるターゲット**はカタログから読んだ*実際の* PK と比較し、一致すればそれを使います。
  ターゲットが本当に異なるキーを持つ場合(実際のキーをメッセージに明示)、またはキーがまったく読めない
  場合は依然として拒否します(「不明」を安全とは扱いません)。ターゲットキーがソースキーと同じテーブルは
  影響を受けず、ターゲットへの問い合わせも発生しません。

### Added

- `target_primary_key_columns()` — ターゲットテーブルの実際の PK カラムをキー順で返す読み取り専用の
  カタログ照会(スキーマ名・テーブル名はバインドパラメータとして渡します)。「判定不能」は `None` で、
  呼び出し側はこれを安全ではないものとして扱う必要があります。

### Tests

- append のキー判定の全分岐(空のターゲット、Full load + CDC、一致するデータ保有ターゲット、旧キーを
  持つターゲット、読み取れないキー、そしてターゲットを照会しないことを断言するキー一致経路)と、新しい
  照会のキー順序・非修飾名の解決・インジェクション安全性・不明経路を網羅しました。旧来の一括拒否の復元や
  不明なキーを一致として扱う変異を含む 8 個の変異が、それぞれ検出されました。

## v0.1.191

### Fixed

- **Data Migration のテーブル選択が早すぎるタイミングでロックされ、しかも解除手段が行き止まりでした。**
  前提条件チェックが実行された瞬間にロックされていましたが — チェックは*プレビュー*であって確定では
  ないため、いかなるマイグレーションも始まる前に対象範囲が固定されてしまいました。さらにロックの
  ツールチップは「移行するテーブルを変えるにはチェックを再実行してください」と案内するのに、再実行は
  同じ集合を再び固定するため、Start over 以外に抜け道がありませんでした。選択は、実際に取り消せない
  何かにコミットされるまで編集可能なままとなり、各ロックはその原因と解除方法を説明します:
  - この集合で Full Load が実行済み(解除: Start over);
  - CDC がストリーミング中で、ソースコネクタのテーブル一覧が固定されている(解除: CDC を停止);
  - CDC インフラがデプロイ済み、またはデプロイ中 — 各テーブルの Kafka トピックのパーティションは
    トピック作成時に確定するため、その後に追加されたテーブルは永久に単一パーティションでストリーミング
    されます(解除: CDC インフラを削除)。このロックは MSK 作成が Full Load と重なる ~15-20 分の
    区間を守り、以前は無防備でした。
- **チェック後に追加されたテーブルが、Full Load 全体を静かに失敗させ得ました。** 前提条件レポートは
  それがカバーした選択より長く残ります(何も消去せず、選択も編集可能になったため)。その後に追加された
  テーブルはターゲットスキーマの検査を受けておらず、1 テーブルの失敗がジョブ全体を失敗させます。Run
  ボタンは未検査のテーブル名とともにブロックされ、Prerequisites パネルにも対応する通知が表示され、
  チェックを再実行するまで維持されます。テーブルの削除はギャップとは見なしません — その場合レポートは
  上位集合であり、選択されたままのものはすべて検査済みだからです。

### Tests

- これまでカバレッジが皆無だったテーブル選択ロックにテストを追加しました: すべてのコミット状態での
  純粋な `selection_lock_reason`(レポートのみの場合は編集可能; 実行中/完了した Full Load、稼働中の
  CDC、デプロイ済み/デプロイ中の CDC インフラによるロック; Full-load-only の実行が無関係な CDC
  スタックで凍結されないようスコープ)、原因ごとの理由を載せたレンダー済みロックツールチップ、そして
  非対称な `prereq_scope_gap`(削除は問題なし、追加はブロック)。すべてのテストを変異テストで確認 —
  旧来の早すぎるロックの再導入を含む 9 個の変異が、それぞれ検出されました。

## v0.1.190

### Fixed

- **Edit モードの Copy ボタンが編集前の DDL をコピーしていました。** エディタのヘッダーが
  エディタ構築時点の DDL 文字列を捕捉していたため、修正を入力した後に「Copy Target DDL」が元の
  DDL を返し(肯定的な「コピーしました」トーストとともに)、一方「Apply to target」は編集版を
  送っていました。同じボタン行が互いに食い違っていたのです。`_render_copy_ddl_button` はクリック
  時に読み取るコール可能オブジェクトを受け取るようになり、エディタのヘッダーは編集バッファを読む
  ものを渡します。ブラウザで確認済み: 入力後にコピーすると編集版が得られます。

### Tests

- **コードレビューが変異テストで見つけた 5 つの穴を塞ぎました** — テストがレンダー結果ではなく
  `inspect.getsource(...)` の部分文字列を検査し、`_NotesUi`/`_DdlPaneUi` のダブルが
  `props()`/`classes()`/`on_click` を捨てていたため、回帰してもスイートが緑のままだった挙動です。
  それぞれ変異を再実行して捕捉を確認しました:
  - 変換ノートの色調反転(本物の `LOSS` を落ち着いた sky-blue に、任意の推奨を中立グレーに —
    このシリーズが修正しようとした重大度の反転);
  - 推奨バッジを `negative` に(赤い助言);
  - `dialog.open()` の削除 / レンダーガードの反転 / 拡大ハンドラでの raise(拡大機能全体が無動作);
  - `current` を生成 DDL に戻す(保存した編集が表示から消える一方 Apply は編集版を送る);
  - インラインの `.ddl-pane` 高さルールの削除(比較ペインが CodeMirror の 256px 既定に戻る)。
  `_NotesUi` と `_DdlPaneUi` のダブルはカードとバッジの対応、エディタのクラス、ボタンのクリック、
  ダイアログの開閉を記録するようになり、ソーステキストではなく実際のレンダーを検証します。

## v0.1.189

### Changed

- **公開されている ECR Public の既定値が `0.1.188` を指すようになりました。** 2 つのリージョンの
  ECR(`ap-northeast-2`、`us-east-1`)と ECR Public のいずれも `0.1.188` を保持しており、新規
  デプロイが使用する匿名 pull の経路まで確認済みです。

## v0.1.188

### Fixed

- **Schema Conversion のノートカードが Evaluation の検出結果と同じスタイルになりました。** 各変換
  警告と推奨事項が色指定のない `border` を使っており、Tailwind の既定値であるほぼ黒で描画されて
  いました — このアプリのカードではなく枠線付きの表のセルのように読め、任意の推奨事項に、
  Evaluation が `UNSUPPORTED` の項目に引くよりも濃い線を引いていました。現在は両画面が同じ色付き
  サーフェスと対応する `*-200` のボーダーを使います — 実際のギャップは中立的なグレー、助言は
  落ち着いた sky トーン(Evaluation が使うのと同じ組み合わせ)で、`rounded-md` の角丸と余白も
  同一です。2 つの画面を結び付けるテストを追加したので、一方のスタイルを変えるともう一方が
  取り残されたことが明らかになります。

## v0.1.187

### Changed

- **公開されている ECR Public の既定値が `0.1.186` を指すようになりました。** 新規に clone した
  利用者がイメージをビルドせずに、コードエディタによる DDL 比較と揃えられた Bedrock の既定値で
  デプロイできます。2 つのリージョンの ECR(`ap-northeast-2`、`us-east-1`)と ECR Public のいずれも
  `0.1.186` を保持しています。

## v0.1.186

### Changed

- **拡大した DDL が画面全体を覆うのではなく、内容に合わせたサイズのダイアログとして本文の上に
  開くようになりました。** 最大化は 1440x900 のディスプレイを覆いながら、実際には **最大でも
  約 1060x800** しか必要としないパネルを表示していました(実際のソースで測定した最長行は 144 文字、
  最長の DDL は 29 行)。加えて背後のページが見えなくなることで、比較画面が置かれていた文脈も
  失われていました。現在ダイアログの幅は `min(1100px, 92vw)` で、高さは DDL に応じて
  `min(44rem, 74vh)` まで伸びます — 29 行のオブジェクトは 679px、4 行のものは 160px、いずれも
  切れません。これを可能にしているのがラッパーの `height: auto` です — これがないと CodeMirror は
  256px に固定され、長さに関係なくすべての DDL が同じ高さになります。

## v0.1.185

### Added

- **各 DDL ペインを全画面に拡大できるようになりました。** 比較画面は左右分割なので各ペインは
  ウィンドウの半分しか使えず、実際のソースで測定したところ **18 テーブルのうち 14 件がその幅に
  収まらない行** を持ち、4 件はペインの高さを超えていました。どちらもスクロールはできますが、
  144 文字の `CHECK` 制約を半分の幅の覗き窓から読むことが、まさに運用者がここで確認する代わりに
  DDL をエディタにコピーして持ち出す理由になります。各ペインのコピーボタンの隣にある拡大アイコンが
  その DDL を最大化ダイアログで開きます — 全幅、約 82vh の高さ、同じ方言のハイライト、読み取り
  専用。ペインを高くするのではなく全画面にした理由は、制約が **幅** だからです。オプトインなので、
  すでに収まっているオブジェクトでは既定の 2 ペイン表示は変わりません。Edit モードには意図的に
  設けていません — ダイアログは読み取り専用であり、編集中のエディタの横に置くと、閉じると破棄される
  コピーへの編集を誘発します。

## v0.1.184

### Fixed

- **DDL エディタがどちら側を編集しているのかを示すようになりました。** **Edit** を押すと 2 つの
  ヘッダーバンドが両方消え、名前のないコードボックスだけが残っていました — ソースペインは設計上
  読み取り専用なので、source 対 target が主眼の画面において「今どちらを変更しているのか」は
  当然の疑問でした。現在はエディタが読み取り専用の比較と **同じ `Target — Aurora DSQL` ヘッダー
  バンド** をコピーボタンとともに備え、`Editing` バッジもそのバンド上のタイトルの隣に移動しました。
  表示するのはターゲットのヘッダーのみ(全幅)です — ソースは画面上になく混同する対象ではなく、
  併記するとソースも編集できるという誤解を与えます。ヘッダーは共有ヘルパー 1 つになったため、
  2 つのモードがずれることはありません。
- **エディタが比較ペインと同じ扱いになりました。** 従来は汎用の `SQL` としてハイライトされ折り返しが
  有効だったため、隣のペイン(`PostgreSQL`、折り返しなし)と同じ DDL が異なって読めていました。
  現在はどちらもターゲットの方言を使い、1 つの論理行を 1 行に保ちます。

## v0.1.183

### Changed

- **Schema Conversion の DDL 比較が、両側とも本物のコードエディタになりました。** 従来は 2 つの
  DDL を行単位で揃えて見せる手作りの diff テーブルでしたが、行が長くなると崩れました —
  `break-all` で折り返すためトークンの途中で切れ、`ENUM` のリストが `'cancel` / `led')` と 2 行に
  分割され、1 つの論理行が複数行を占めることで、そのテーブルが本来提供しようとしていた左右の
  整列がかえって崩れていました。現在は各ペインが NiceGUI 内蔵の CodeMirror であり、テーブルには
  なかったものも併せて得られます — **方言ごとの本物の SQL ハイライト**(左が MySQL、右が
  PostgreSQL なので、バッククォート識別子と二重引用符識別子がそれぞれ正しく字句解析される)、
  行番号、コードの折りたたみ、そしてきれいな行としてコピーできるテキスト選択。長い行は 1 行のまま
  保たれ、Markdown のコードフェンスのように水平スクロールします。
  - 手放したのは行単位の対応付けです。各ペインが 1 行目から始まるため、変更された行が対応する行の
    横に物理的に並ぶことはありません。このペインは 1 つのオブジェクトの DDL を保持し、下の変換
    ノートが既に何が変わったか(削除された外部キー、async インデックス、再マップされた型)を明示
    しているため、その対応は行位置から推測するのではなく言葉で述べられます。
  - ペインは `readonly` ではなく `disable` です。NiceGUI の CodeMirror には readonly prop が
    なく、渡しても静かに無視されるため、比較画面が編集可能なまま残っていました — 利用者が入力しても
    次の再描画で消える一方、**Apply to target** は編集前の DDL をそのまま送っていました。編集は
    引き続き **Edit** ボタンの背後の専用モードで行い、Apply はそのバッファを送ります。いずれも
    ブラウザで端から端まで検証しました。
  - 旧ビューの diff エンジン(`diff_ddl_lines`、`DiffRow`、`DiffKind`、セルレンダラーと `DIFF_*`
    デザイントークン)は他の呼び出し元がなく削除しました — 差し引き 139 行の削減。

## v0.1.182

### Changed

- **公開されている ECR Public の既定値が `0.1.181` を指すようになりました。** 新規に clone した
  利用者がイメージをビルドせずに、揃えられた Bedrock の既定値と Sonnet 5 でデプロイできます。
  2 つのリージョンの ECR(`ap-northeast-2`、`us-east-1`)と ECR Public のいずれも `0.1.181` を
  保持しています。

## v0.1.181

### Fixed

- **既定の設定でデプロイすると AI Assist が `AccessDenied` で失敗していました。** CloudFormation
  テンプレートの `BedrockModelId` の既定値は `us.anthropic.claude-sonnet-4-6` でしたが、アプリ
  自身の既定値は `global.anthropic.claude-sonnet-4-6` でした。タスクロールの
  `bedrock:InvokeModel` のスコープはテンプレートの値から **導出** されますが、Connect フォームの
  Model ID を空にするとアプリは *自身の* 既定値で呼び出します — そのため既定のデプロイはポリシーが
  許可していないプロファイルを呼び出し、「Verify AI access」は 2 つの既定値のずれを IAM ポリシーの
  不備のように見せる権限エラーを返していました。2 つがずれ得ないこと、および既定値が
  `AllowedValues` に含まれることをテストで固定しました。
- **AI Assist を有効にすると `BEDROCK_MODEL_ID` がフォームに反映されなくなっていました。**
  prefill が設定 *全体* をまだ手を付けていない `AiAssistConfig()` と比較していたため、Enable
  スイッチを入れるだけで不一致となり、以降のすべての描画で seed が静かにスキップされていました —
  IAM はデプロイ時の値でスコープされているのに、アプリは組み込みの既定値を使う状態になります。現在は
  フィールドごとに判定します。モデル ID は組み込み既定値のままのとき、リージョンは未設定のときのみ
  seed し、利用者が入力した値は決して上書きしません。

### Changed

- **既定モデルが Claude Sonnet 5**(`global.anthropic.claude-sonnet-5`)になり、Opus 5 も併せて
  提供します。実際に検証しました — プロファイルは `ACTIVE` で `ap-northeast-2` から呼び出しに成功し、
  テンプレートが導出する IAM スコープ(`inference-profile/global.anthropic.claude-sonnet-5` と
  `foundation-model/anthropic.claude-sonnet-5`)は実在するモデルに解決されます。
- **提供するのは `global.` の推論プロファイルのみになりました。** `us.` 系は `us-east-1` /
  `us-east-2` / `us-west-2` からのみ解決され、それ以外では失敗しますが、`global.` はその 3
  リージョンでも動作します — `us-east-1`、`us-west-2`、`ap-northeast-2` で確認済みです。選択肢と
  いうより罠であり、そもそもテンプレートの既定値がアプリとずれた原因も geo プレフィックスが 2 つ
  あったことでした。リポジトリのどこにも `us.` のモデル ID は残っておらず、デプロイガイド・
  マニュアル(EN/KO/JA)と README も併せて更新しました。

## v0.1.180

### Fixed

- **同じ画面で 1 つのオブジェクト種別が 2 通りに呼ばれることがなくなりました。** 上部の集計は
  `3 Routines` と表示される一方、下の一覧とチャートはまさに同じオブジェクトを
  **Stored procedures** と **Functions** に分けていました — 存在しない見出しの件数を数えさせて
  いたことになります。MySQL は実際に両方を `information_schema.ROUTINES` にまとめるため、
  インベントリのフィールド名は正確です。アセスメント側が分けるのは DSQL が両者を異なる扱いに
  するためです(`LANGUAGE SQL` の関数は残せるが plpgsql は不可)。現在は集計が一覧の語彙を使い
  ます — `2 Stored procedures · 1 Functions`。サブタイプが本当に不明な場合のみ `Routines` と
  表示し、件数が 0 の種別はタイルを作りません。
- **チャートの軸が生の enum 値を表示していました。** UI のチャートと HTML エクスポートの
  チャートはいずれも棒を `PROCEDURE` / `FUNCTION` と表示し、すぐ下の一覧の見出しは
  `Stored procedures` でした — 同じ不一致が 1 行下にあったわけです。ラベルのマップを UI から
  `core/assessor.py`(`KIND_LABELS`)へ移動し、一覧の見出し・2 つのチャート・集計がすべて
  単一の出所を参照します。UI がコピーではなく同一オブジェクトを保持することもテストで固定
  しました。

## v0.1.179

### Changed

- **公開されている ECR Public の既定値が `0.1.178` を指すようになりました。** これは新規に
  `git clone` した利用者が何もビルドせずにデプロイする対象のイメージですが、11 リリースにわたり
  `0.1.167` に固定されていました — つまり新規デプロイには `0.1.168` 以降の Evaluation の改善が
  一切含まれていませんでした。2 つのリージョンの ECR(`ap-northeast-2`、`us-east-1`)と
  ECR Public のいずれも `0.1.178` を保持しています。

## v0.1.178

### Changed

- **折りたたまれたオブジェクト行が、単一の代表バッジの代わりにカテゴリごとのラベル付きバッジを
  持つようになりました。** 代表バッジは最も重い分類のみを述べ、残りについては沈黙していたため、
  `Unsupported` と表示された行が 6 件の検出結果を隠し、そのうち 4 件は単なる要レビュー、1 件は
  任意の助言というケースがありました — 大部分がブロックされていないのに、オブジェクト全体が
  ブロックされているように見えていました。現在は各行が
  `1 Unsupported · 4 Review needed · 1 Recommended` を色付きバッジで示します(赤、琥珀、そして
  助言がカード内で使う落ち着いた info-blue)。数字だけにせずラベルを保つため、重大度が色のみに
  依存しません — そうでなければモノクロのスクリーンショットや色覚多様性のある読者はチャートの
  凡例を参照する必要があります。先頭のバッジは従来の代表バッジが示していた分類なので、行は
  引き続き重いものから読め、これに置き換わった灰色の要約行はなくなりました。

### Fixed

- **クラスターレベルの項目が `concerns` 導入前のスタイルで描画されていました。**
  `Database / cluster-level` の行(複数のソースデータベース、テーブル数の上限)が **Risk** /
  **Recommendation** の段落をそのまま表示する一方、隣接するすべてのテーブルはラベル付きカードの
  スタイルを使っており、一覧の 1 行だけが別のアプリのように見えていました。原因はスタイルでは
  なくデータでした — インベントリレベルのチェックは `concerns` を設定する集約を経由せずに
  `AssessmentItem` を直接構築し、そのフィールドを空のままにしていました。現在は自身の検出結果を
  concern として持つため、他のテーブルと同じカテゴリバッジ・縦線・Risk/Recommendation パネルを
  備えます。テキストと HTML のエクスポートも同じリストを描画するため、併せて改善されます。
  `AUTO` オブジェクトのみが concern を持たないことを許されるというレポート全体の不変条件も
  テストで固定しました。

## v0.1.177

### Changed

- **折りたたまれたオブジェクト行が、バッジが隠していた検出結果の内訳を示すようになりました。**
  ヘッダーバッジは *代表* となる分類のみを述べ、残りについては何も語りません。実際のソースで
  測定したところ、18 テーブルのうち 16 件が 1 つのバッジの背後に混在した構成(多くは本物の
  ギャップ + `AUTO_INCREMENT` の推奨事項)を持ち、`Unsupported` と表示された行が 6 件の検出結果を
  隠し、そのうち 4 件は単なる要レビュー、1 件は任意の助言というケースもありました。大部分が
  ブロックされていないのに、オブジェクト全体がブロックされているように見えていました。現在は
  各行に `1 Unsupported · 3 Review needed · 1 Recommended` が付きます — すぐ上の種別グループ
  見出しが既に使っている `N Label · M Label` と同じ形式で、助言の項目はカード内のバッジと同じ語
  である `Recommended` として数えます。バッジをそのまま繰り返すだけになる場合(代表分類の単一
  項目、または問題のないオブジェクト)は表示しません。
- **オブジェクト単位の工数バッジが折りたたみ行から削除されました。** このバッジはオブジェクト
  全体を説明するものですが、行は現在その検出結果を要約しており、`SIMPLE` 1 件と `SIGNIFICANT`
  1 件を平均しても有用な数値にはなりません。各検出結果は展開すれば引き続き自身の見積もりを持ち、
  スキーマ全体の分布は一覧の上のサマリーにそのまま残ります。

## v0.1.176

### Changed

- **工数(effort)バッジがすべての箇所で同じニュートラルなアウトラインで描画されるようになりました。**
  従来はサマリー行のみが緑/琥珀/赤のランプでレベルごとに色付けされ、オブジェクト行と検出結果
  カードは同じ値をグレーで描いていました — 1 つの値に 2 つの表現があったことになります。さらに
  このランプは誤ったシグナルです。この画面でランプは *互換性* を意味し(チャート、分類バッジ、
  Risk/Recommendation パネルがすべて使用)、工数は重大度ではなく時間の順序尺度です。色を付けると
  その意味が薄まり、オブジェクト行で衝突します — 琥珀色の `Review needed` の隣に琥珀色の
  `effort: MEDIUM`、赤の `Unsupported` の隣に赤の `effort: SIGNIFICANT` が並んでいました。現在は
  3 つの箇所が 1 つの定数を共有するため、色は互換性専用として残り、再び分かれることはありません。

## v0.1.175

### Changed

- **工数(effort)サマリーがレポートヘッダーからオブジェクト一覧の横へ移動しました。** 従来は分類行
  の直下、つまり分類で分割されるチャートの上にありました — チャートが何も語らないサマリーが、
  チャートの根拠となるサマリーと並んでいたことになります。さらに悪いのは、2 つの行が同じ見た目
  なのに合計が一致しなかった点です(`SIMPLE 1 · MEDIUM 3 · SIGNIFICANT 2` = 6 に対しオブジェクトは
  8 件)。必須の作業がないオブジェクト — すべて `AUTO`、または v0.1.174 以降は推奨事項のみを持つ
  オブジェクト — は工数の見積もりを持たず、どのバケットにも入らないためです。すべてのオブジェクトを
  合算する分類行の隣で読まれると、別の問いであるというよりオブジェクトが欠落しているように見えて
  いました。工数は一覧を扱うための道具なので、現在はその一覧と工数フィルターの横に置かれ、
  「(*n* of *m* objects need work)」と自ら説明します。作業が必要なオブジェクトがない場合は
  まったく表示されません。ヘッダーには分類の件数のみが残り、チャートと文言が正確に一致します。

## v0.1.174

### Changed

- **オブジェクトの検出結果が優先度順に並ぶようになりました — 実際のギャップが先、助言が最後。**
  従来の重大度のみによる並び替えは 2 つを混在させていました。助言である `AUTO_INCREMENT` も
  分類は `MANUAL` であるため、単にルールの宣言順という理由で本物の `MANUAL` ギャップより上に
  置かれ、テーブルを展開した利用者は実際に対処すべき外部キーより先に任意のスループット助言を
  目にしていました。現在はギャップがすべての推奨事項より前に来て、ギャップ同士は重大度順
  (`UNSUPPORTED` → `MANUAL`)を保ちます。リストは上から下へ「今すぐ対処すべきもの」から
  「任意で調整できるもの」へと読めます。副次的な効果も有用です — 行ヘッダーの代表ルールは、
  ギャップを持つオブジェクトでは常にギャップになるため、推奨事項がオブジェクトの見出しのように
  表示されることがなくなります。検出結果が助言 1 件のみのオブジェクトは、引き続きそれを報告
  します。画面・テキストエクスポート・HTML エクスポートは同じリストを描画するため、3 か所が
  同時に並び替わります。

## v0.1.173

### Changed

- **Evaluation が推奨事項と実際の変換ギャップを区別するようになりました。** `Classification` は
  「どれだけ作業が必要か」に答えますが「実際に何かが間違っているか」には答えず、この 2 つが混在して
  いたため助言が欠陥のように見えていました。各検出結果は **note kind** を併せて持つようになりました
  — `LOSS`(移行できなかった、または意味が変わった)または `RECOMMENDATION`(変換は完全かつ正確で、
  無視した場合に失われるのは性能であって正確性ではない)。`AUTO_INCREMENT` がその推奨事項です —
  このキーは問題なく変換され、UUID/ランダムキーやキャッシュ付き identity への変更は挿入スループットを
  得るための選択です。
  - enum は `ConversionNoteKind` で、`core/converter.py` から `core/models.py` へ移動し **両方** の
    アセスメントが共有します。v0.1.151 での導入時は converter 専用であり、まさにそれが理由で
    Schema Conversion だけがこの区別を持ち、Evaluation は `AUTO_INCREMENT` キーをリスクと呼び続けて
    いました — 2 つの画面が同じキーについて 20 リリースにわたり矛盾していたのです。1 つの enum を
    共有することで、この種のずれは一度修正されるだけでなく構造的に起こり得なくなります。
    `core.converter` が再エクスポートするため、既存の import はそのまま動作します。
  - **推奨事項がオブジェクトの推定工数を膨らませなくなりました。** 工数は「これを移行するために自分が
    どれだけ作業する必要があるか」に答えるものであり、任意のスループット助言は移行が要求する作業では
    ありません。外部キーの回避だけが必要なテーブル(`SIMPLE`、2 時間未満)が、`AUTO_INCREMENT` キーも
    持つという理由だけで `MEDIUM`(2〜6 時間)と報告されており、MySQL のテーブルは大半がそのキーを
    持つため、最も一般的なテーブル形状の見積もりが膨らんでいました。実際の 7 テーブルのスキーマで
    測定したところ、2 つが `MEDIUM` から `SIMPLE` に戻りました。検出結果が *すべて* 助言である
    オブジェクトは、工数をまったく持たなくなります。助言を採用した場合のコストは引き続き表示される
    ため("effort if you take it")、判断に必要な情報は保たれます。
  - 助言の検出結果は落ち着いた info-blue で描画されます — `RECOMMENDED` バッジ、`Risk` ではなく
    `Note` のラベル — 画面、テキストエクスポート(`[RECOMMENDED]`)、HTML エクスポート(緑/琥珀/赤の
    重大度ランプの外にある info-blue のセル)のすべてに適用されます。検出結果の既定値は `LOSS` なので
    他のすべてのルールは変更されず、この変更より前に保存されたレポートも以前とまったく同じように
    描画されます。

### Fixed

- **KO マニュアルの壊れたリンクをさらに 3 件修正。** `ko/11-customer-faq.md` が依然として
  `10-conclusion.md` を英語のアンカーで参照しており、v0.1.166 で 16 件を修正した際に漏れていたもの
  です。これで `docs/manual/` 内のすべての章間アンカーが正しく解決します。

## v0.1.172

### Fixed

- **Evaluation が `AUTO_INCREMENT` キーを欠陥として提示しなくなりました。** 従来は琥珀色の
  **Risk** 見出しの下に *"AUTO_INCREMENT column 'id' produces monotonic keys that cause hot
  partitions in Aurora DSQL"* と表示されていましたが、このキーは問題なく変換され正しく動作します
  — 失われるものはなく、クエリの結果が変わることもありません。UUID/ランダムキーやキャッシュ付き
  identity への変更は **挿入スループット** を得るための選択です(DSQL は行を主キー順に格納する
  ため、単調増加キーは書き込みを 1 つのパーティションに集中させます)。現在はテーブルについて
  事実であることから述べ("converts cleanly and works as-is")、変更が任意であることを明示します
  — Schema Conversion が v0.1.151 で既に適用した修正
  (`ConversionNoteKind.RECOMMENDATION`)と同じ方針であり、当時このルールが漏れていたため
  2 つの画面が同じキーについて矛盾したことを述べていました。

## v0.1.171

### Changed

- **互換性チャートがオブジェクト種別を件数の多い順に並べるようになりました。** 従来の
  「問題の割合」順は、`UNSUPPORTED` のトリガー 1 件をテーブル 200 件より上に置くため、短い棒が
  長い棒の上に浮いた状態になっていました — 優先順位としてよりも、チャートが壊れているように
  読めていました。現在は棒が長さ順に下がっていき(`TABLE`、`PROCEDURE`、…)、各棒は引き続き
  自身の赤いセグメントと「*n*% need attention」の説明を持つため、重大度のシグナルは失われて
  いません。HTML エクスポートも同じ集計から作られるため同一の順序になり、2 つの順序がずれない
  ようテストで固定しました。
- **Evaluation の各項目が問題と対処法を明確に分かれた 2 つのブロックとして表示します。** 従来は
  リスクが素の 1 文で、対処法はその下に小さな矢印だけを添えた薄い 1 文だったため、2 つが 1 つの
  段落のように読め、対処法を読み飛ばしやすくなっていました。現在はそれぞれが独自の色付きパネル上に
  グリフとラベルを伴って配置されます — 琥珀色の **Risk**、緑の **Recommendation** で、アプリ全体
  の琥珀=注意 / 緑=解決というトーンに合わせています。テキストと HTML のエクスポートは以前から
  両者をラベル付けしていた(`Risk:` / `Fix:`、およびそれぞれの表の列)ため、今回の変更で画面が
  エクスポートの水準に追いつきました。

## v0.1.170

### Changed

- **Evaluation のチャートが工数(effort)ではなく互換性(classification)で棒を分けるようになり、
  エクスポートされるレポートも画面に追従します。** この棒は分類サマリーと Auto-converted /
  Review needed / Unsupported のバッジが並ぶ一覧のすぐ上にあるのに、棒自体は Simple / Medium /
  Significant actions に分かれていました — 1 つの図に 2 つの語彙が混在しており、「スキーマのうち
  実際に移行できるのはどれくらいか」に答えるには両者を頭の中で変換する必要がありました。現在は
  3 つの分類がその順で積み上がるため、棒は左から右へ「自力で移行できる」から「移行できない」へと
  読め、オブジェクト種別ごとの行は最も詰まっているものから並びます。HTML エクスポートも同じ集計・
  同じラベル・同じ色を使い、見出しを **Compatibility by object kind** に揃え、棒ごとの説明は
  「*n*% need attention」(自動変換されないもの全体)になりました。工数は変更なく、専用のサマリー
  バッジ・フィルター・オブジェクトごとの表示で引き続き報告されます。
- **Evaluation を展開した際、各項目が 1 本のインデント縦線の後ろに枠付きカードとして表示されます。**
  従来は項目が平坦な区切り線だけで分かれていたため、オブジェクトを 2 つ展開するとブロックが混ざり、
  どの項目がどのオブジェクトのものか分かりにくくなっていました。縦線 + カードは Schema Conversion
  のオブジェクトツリーと同じ包含関係の表現です。
- **HTML レポートが各項目に独立した表の行を割り当てます。** 以前の版はリスクの一覧を 1 つのセルに、
  対処法の一覧を別のセルに入れており、依然としてリストの順番を数えて対応付ける必要がありました。
  現在は各項目が自身の rule id・分類・工数を持つ 1 行になり、オブジェクトと種別のセルがそのグループ
  をまたいで結合されます。フィルターはグループ全体をまとめて隠し、件数表示は従来どおりオブジェクト
  数を数えます。

## v0.1.169

### Changed

- **Evaluation が各リスクをそれぞれの対処法とともに項目別に表示するようになりました。** 1 つの
  オブジェクトが互いに独立した複数のルールに該当することはよくあります — 外部キー、
  `AUTO_INCREMENT` キー、大文字小文字を区別しない collation、`ENUM` 列、`ON UPDATE` タイム
  スタンプは、それぞれ別個の判断であり対処法も別々です。従来はすべてのルールの文面が 1 つの
  **Risk** 段落と 1 つの **Recommendation** 段落に連結されていたため、報告すべき内容が最も多い
  ときにこそ読めなくなり、*n* 番目のリスクと *n* 番目の対処法を対応付ける作業が読み手に委ねられて
  いました。現在は該当したルールごとに独立したブロックとして表示され、それぞれの rule id・分類・
  工数を伴います — Evaluation 画面、テキストエクスポート、HTML レポート(2 つの列が整列した
  リストになります)のすべてに適用されます。項目ごとの分類バッジも付くため、1 件が
  `UNSUPPORTED` で残りが `MANUAL` という状況が可視化されます — 行ヘッダーは最も重い分類のみを
  表示するため、これまでは隠れていました。連結された `risk`/`recommendation` 文字列は後方互換と
  フラットなエクスポートのために引き続き設定され、この変更より前に保存されたレポートはそれらを
  レンダリングします。

## v0.1.168

### Changed

- **公開されている ECR Public の既定値が `0.1.167` を指すようになりました。** 新規の
  CloudFormation デプロイが取得するイメージなので、出荷バージョンに追随する必要があります —
  v0.1.166/v0.1.167 の列 `DEFAULT` の保持と DDL 拒否の修正 3 件が含まれており、これらがないと
  新しいデプロイはクラスターが拒否するスキーマを生成する(あるいは適用はされるがすべての
  デフォルト値が失われたスキーマになる)ことに静かになります。

## v0.1.167

### Fixed

- **`ON UPDATE CURRENT_TIMESTAMP` により生成された `CREATE TABLE` が失敗する問題を修正しました。**
  v0.1.166 で列のデフォルト値を出力し始めましたが、SQLAlchemy の MySQL リフレクションは
  `ON UPDATE` 句をデフォルト値の *中に* 折り込みます —
  `datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP` は
  `"CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"` という 1 つの文字列として返されます —
  そのためそのまま出力され、ターゲットが *`syntax error at or near "ON"`* で拒否しました。
  最も一般的な監査列において、デフォルト値の欠落が変換失敗に変わっていたことになります。
  根本原因をソース側で修正しました: 列のデフォルト値は
  **`information_schema.COLUMN_DEFAULT`** から読み取るようになり、`ON UPDATE` の部分は `EXTRA` に
  残って `auto_update_timestamp` がすでに読み取っています(そして assessor がすでに MANUAL として
  報告しています — DSQL には `ON UPDATE` 句もトリガーもありません)。
- **同じリフレクション経路が引き起こしていた欠陥 2 件。** MySQL 8 は *式* のデフォルト値を括弧付きで
  報告するため、`DEFAULT (uuid())` は `"(uuid())"` として到着しリテラルと誤認されていました。また
  `bit(1) DEFAULT b'1'` はリフレクションの正規表現によって **黙って破棄** されていました。
  `information_schema` は両方とも正確に報告します。式かリテラルかの判定は、引用符からの推測ではなく
  MySQL 自身の `DEFAULT_GENERATED` フラグが決定するようになりました — 推測ではリテラル文字列
  `'CURRENT_TIMESTAMP'` と関数呼び出しを区別できませんでした。
- **identity 戦略で `bigint unsigned AUTO_INCREMENT` キーが失敗する問題を修正しました。** 符号なし
  整数キーは範囲を保つため `DECIMAL(20,0)` にマップされますが、DSQL の identity 列は `BIGINT` で
  なければなりません — そのため参照スキーマの 11 テーブルのうち 6 つが *`identity column type must
  be bigint`* で拒否されていました。現在は狭い整数型とともに `DECIMAL` も拡張します。DSQL の
  identity シーケンスはいずれにせよ BIGINT の範囲なので、生成可能な値が失われることはありません。
- **`DATETIME` の `CURRENT_TIMESTAMP` デフォルトを UTC に固定します。** `DATETIME` はタイムゾーン
  なしの `timestamp` にマップされ、ローダーは移行行を意図的に naive UTC に正規化します。裸の
  `CURRENT_TIMESTAMP` デフォルトはセッションの `TimeZone` に従うため、カットオーバー後に
  アプリケーションが書き込んだ行が移行済みの行と数時間ずれる可能性がありました。

### Changed

- **サポートするインベントリの形は 1 つ、ヒューリスティックはなし。** コンバーターは
  `introspector.enrich_columns` が生成する形(引用符なしの値 + `DEFAULT_GENERATED` フラグ)のみを
  読み取ります。すべての MySQL ソースはこの補完を無条件に通過します。引用符ベースのフォール
  バックは推測に委ねるのではなく削除しました。検証スクリプトも補完を行うようになりました —
  それがないとアプリが決して通らないコードパスを試すことになり、実際にそこだけで存在する失敗を
  報告していました。
- **まれなリテラル/ターゲットの不一致には意図的に専用分岐を設けていません。** 整数ターゲットへの
  ビット文字列デフォルト、`bytea` への バイナリデフォルト、MySQL の `0000-00-00` ゼロ日付 —
  実際のスキーマには 1 つもなく、それぞれ誰も遭遇しないケースのためにコードパスとテストを増やし
  ます。一般規則に流すことで、拒否が起きた場合は変換時に静かでない形で明らかになります。
- **マニュアルにデフォルト値の扱いを記載しました**(EN/KO/JA) — 第 2 章の「変換が行うこと」の
  一覧にデフォルト値が欠けており、第 4 章の制約表には DSQL がデフォルト値を *サポートする* 一方
  `ON UPDATE CURRENT_TIMESTAMP` は再現不可であることを記録しました。

### Added

- **`scripts/verify_conversion_on_dsql.py` を配布対象に含めました**(`scripts/*` の無視ルールで
  除外されていました)。`scripts/README.md` に顧客向けの読み取り専用チェックとして記載しました:
  自分のスキーマを変換し、移行の *前に* Aurora DSQL が何を拒否するかを確認できます。合成マトリクス
  は上記のすべてのデフォルト形式を含む 53 ケースに増えました。

## v0.1.166

### Fixed

- **スキーマ変換で列の `DEFAULT` 値が黙って失われる問題を修正しました。** Aurora DSQL は列の
  デフォルト値をサポートしています(`DEFAULT default_expr` は文書化された `CREATE TABLE` の
  文法に含まれ、リテラル・式・`CURRENT_TIMESTAMP`/`now()`・`gen_random_uuid()`・
  `NOT NULL DEFAULT` を実クラスターで確認済み) — コンバーターがそれを出力していなかっただけ
  です: `ColumnDef.default` は introspector が設定していましたが、読む箇所がありませんでした。
  移行済みの行には影響しません(ローダーが明示的な値を書き込むため)が、カットオーバー後に
  **アプリケーション** が書き込む行は違います: MySQL はデフォルト値を持つ `NOT NULL` 列を省略
  した `INSERT` を受け付けますが、ターゲットは同じ `INSERT` を not-null 違反で拒否します。
  参照スキーマでデフォルト値を持つ 22 列は **すべて** `NOT NULL` だったため、例外的な事例では
  ありません。現在はデフォルト値が引き継がれ、単純な受け渡しでは誤りとなる 3 つを変換します:
  `tinyint(1) DEFAULT '1'` は `DEFAULT TRUE` へ(boolean に `DEFAULT 1` は DSQL でエラー)、
  `AUTO_INCREMENT` 列にはデフォルトを付けず(identity 列の DEFAULT は拒否される)、generated
  列にも付けません(値が計算されるため)。本当に翻訳できないデフォルト(MySQL の `UUID()`、
  0/1 以外の `tinyint(1)` デフォルト)は **警告付きで** 破棄し、カットオーバー後にどうなるかを
  明記します — 従来は何も報告されませんでした。
- **Identity 主キーが Aurora DSQL に拒否される DDL を生成する問題を修正しました。** 2 つの
  別個の欠陥で、いずれも `IDENTITY_WITH_CACHE` 戦略で発生し、テストが生成された DDL の
  *テキスト* を検証するため見えていませんでした:
  - `CACHE 100` — DSQL は `CACHE` の明示を要求し、`1` または `>= 65536` のみを受け付けます
    (*"CACHE (100) must be greater than or equal to 65536 or equal to 1"*)。現在は 65536 で、
    これは許容される最小のキャッシュ値であり、この戦略の目的にも合致します。
  - `INT` の identity 列 — DSQL のシーケンスは BIGINT 専用であり(*"datatype integer not
    supported, identity column type must be bigint"*)、MySQL の `int AUTO_INCREMENT` は
    最も一般的な主キーなので、典型的なテーブルが壊れていました。狭い整数の identity 列は
    `BIGINT` に拡張されます(可逆)。
- **Aurora DSQL の精度上限を超える `DECIMAL` が適用できない問題を修正しました。** MySQL は
  `DECIMAL(65,30)` まで許容しますが、DSQL は精度 38・スケール 37 が上限です。現在は仕様を
  クランプし — 範囲が失われるため警告付きで — 精度が縮小された場合は過大なスケールも一緒に
  縮小します(`scale > precision` はそれ自体がエラー)。

### Added

- **`scripts/verify_conversion_on_dsql.py`** — コンバーターの出力を実際の Aurora DSQL
  クラスターに適用し、クラスターが拒否したものを報告します。欠けていたのはまさにこの検証です:
  単体テストは生成された DDL テキストを検証するため(スナップショットが壊れた `CACHE 100` を
  そのまま固定していました)、E2E は上記の形状をどれも含まない手作りのスキーマ 1 つしか実行
  しません。MySQL 方言の *ロングテール* 49 ケース(`SET`、`BIT`、空間型、広い `DECIMAL`、
  引用符付き/空/負のリテラルデフォルト、generated 列など)を網羅し、任意で実際のソース
  スキーマの全テーブルも対象にします — 3 つの欠陥のうち 2 つが非デフォルト戦略でのみ到達
  可能だったため、すべての主キー戦略について実行します。ソースは読み取り専用で、ターゲットでは
  スクラッチスキーマにテーブルを作成して削除します。失敗時は非ゼロで終了するため、リリースの
  ゲートとして使えます。

## v0.1.165

### Fixed

- **公開されている ECR Public イメージ — 新規デプロイが実際に取得するもの — が 130 リリース分
  古いままでした。** `deploy/cloudformation.yaml` は `ContainerImageUri` の既定値を
  `public.ecr.aws/.../mysql-dsql-migrator:<タグ>` にしており、通常のデプロイでイメージビルドを
  不要にしていますが、アプリが `0.1.164` の時点でもそのタグは `0.1.34`(2026-07-02)のままでした。
  テンプレートからデプロイした人は 7 月 2 日のビルドを受け取っていました — Query Converter への
  改名、Settings ダイアログ、CDC セキュリティグループの修正など、それ以降のすべてが欠けた状態で。
  ECR Public への公開はビルドスクリプトに `PUBLIC_IMAGE_URI=…` を渡すオプトインの追加手順であり
  抜け落ちやすく、その結果を検証する仕組みもありませんでした。現在は `0.1.164` を公開し既定値も
  それを指しており、既定値が出荷バージョンと同じ major.minor ラインにあり、パッチ 20 個以内に
  収まっていることを検証するテストを追加しました — 失敗メッセージには再公開コマンドも含まれます。
  既定値が `latest` ではなく固定の数値タグであることも検証するため、「同じテンプレート」の
  再デプロイが静かに別のイメージを使うことはありません。

## v0.1.164

### Changed

- **サイドバーのフッターが単一の「Settings」項目になり、クリックするとタブ付きダイアログが開きます。**
  Performance tuning、Diagnostics、アクティビティログのダウンロードは、これまでインラインの
  展開パネル 2 つとボタンとしてサイドバーに置かれていました — 9 個の入力フィールドが幅約 16rem の
  サイドバー列に押し込められ、1 つのパネルを開くと他が押しのけられていました。3 つはいずれも同種の
  もの(アプリ全体のランタイム設定で、移行フローの一部ではない)なので、1 つの歯車項目の背後に
  まとめました。ダイアログはそれらを **Performance / Diagnostics / Activity log** タブに分類します —
  ここに来る目的は 3 つすべてを読むことではなく、1 つを変更することだからです。本体は一度だけ
  構築されるため入力途中の値は閉じて再度開いても保持され、ダイアログは persistent で明示的な
  閉じるボタンがあるため外側のクリックで失われません。各パネルには上限(`max-height` + スクロール)
  がありますが共通の高さには揃えません — コントロールが 2 つだけのパネルが画面いっぱいの空白を
  生むことはありません。余裕ができた分、文言も「live, app-wide」の注意を 3 回繰り返す代わりに、
  各セクションが実際に何に影響するかを説明するようにしました。

## v0.1.163

### Changed

- **Query Converter の SQL エディタを右下隅のドラッグでリサイズできるようになりました。** 長い文を
  固定サイズのボックス内でスクロールする必要がなくなります。そのため Quasar の `autogrow` を外し
  ました — 入力イベントごとに textarea のインライン高さをコンテンツ高さに書き換えるため、入力した
  瞬間に手動ドラッグが打ち消されていました。両者は共存できません。エディタは従来と同じ高さで開始し、
  `max-height` により非常に大きな貼り付けでも Convert ボタンが画面外に押し出されることはなく、
  入力中もドラッグしたサイズが保持されます(実ブラウザで検証)。リサイズグリップもフィールドの隅まで
  引き出す必要がありました — Quasar がフィールド内容を左右 12px 内側に寄せるため、ブラウザが描く
  グリップが角丸ボーダーの下に隠れ、半分に切れて表示されていました。

## v0.1.162

### Changed

- **「Query validation」ツールの名称を「Query Converter」に変更しました。** 旧名称は
  *Validation* を再利用していましたが、これはステップ 4 固有の名称であり、まったく別の作業 —
  **移行済みデータ** を正確な `COUNT(*)`、チェックサム、テーブルごとの PK 再照合で比較する作業 —
  を指します。そのため任意の補助ツールがワークフローのステップの繰り返しのように読めていました。
  さらに、副次的な操作を画面名にしていました: 変換はこの画面が常に実行する唯一の操作であり
  (ターゲットテストには検証済みのターゲット接続が必要で、AI レビューと AI DBA チューニングは
  その上でさらに選択する機能です)、現在はタイトルが中心的な操作を示します。ステップ 2 の
  **Schema Conversion** と対になります — あちらはスキーマ、こちらはクエリです。キャプションは
  引き続き *「Convert & test app queries」* なので、タイトルを狭めても何も隠れません。マニュアルは
  3 言語すべて更新しました。章のファイル名は多数の箇所からリンクされているため変更せず、コードは
  `query_playground` というモジュール名を維持したうえで、2 つの表記が別の画面と誤解されないよう
  当該モジュールの docstring に明記しました。

## v0.1.161

### Fixed

- **バックグラウンドジョブの実行中にツールチップが点滅して読めない問題を修正しました。** Quasar の
  ツールチップは付与先要素の *子* であるため、領域を再描画するとポインタが乗っている要素が破棄され
  ます — Quasar はツールチップを閉じ、再ホバーするまで開きません。サブ秒間隔のポーリング 2 箇所が
  毎ティック無条件に全体を再描画しており、ツールチップが毎秒 2〜3 回再生成されていました:
  - **Validation の「Cancel validation」**(0.5 秒ポーリング)。実行中に実際に変化するのは進捗
    ラベル、進捗バー、キャンセル/停止状態の 3 点だけなので、パネルは一度だけ構築し、ポーリングは
    その 3 点をその場で更新(`set_text` / `set_enabled` / `set_value`)して自身のタイマーを再設定
    します — Connect ステップが Next ボタンを制御する方式と同じです。終了状態になれば画面全体が
    結果ビューに変わるため、そのときは従来どおり再描画します。
  - **Query playground の「Test on target」**(0.4 秒ポーリング)。プロービング分岐ではティック間に
    変化するものがないため(スピナーと固定テキスト)、プローブの完了を待ち、判定を描画する必要が
    生じた時点でちょうど 1 回だけ再描画します。
  `render_notice` がヘッダー/本文のラベルを返すようにし、ポーリング領域が文言をその場で差し替え
  られるようにしました。静的な通知を描画する既存の呼び出し側には影響ありません。

### Notes

- より遅いポーリングには同じパターンが残っています — Full Load の進捗(1.5 秒)と CDC モニタリング
  (5 秒)。それらの間隔では影響がはるかに小さいため、別の変更として残しています。

## v0.1.160

### Fixed

- **ソース変更チェックが RDS MySQL で機能するようになりました — 従来は常に「unavailable」でした。**
  drift を GTID のみで判定していましたが、RDS MySQL 8.0 では GTID を有効化できません — そのため
  本ツールの主要サポートソースでは毎回 *「could not be determined (GTID unavailable)」* と表示され、
  このセクションは自らの問いに一度も答えられませんでした。ウォーターマークはすでに binlog
  `file:position` を記録しており(CDC もそこから再開します)、必要な座標を収集しながら使っていない
  状態でした。現在は両側に GTID があれば GTID で、なければ binlog `file:position` で判定し、
  どちらを使ったかをレポートに記録します。比較は順序ではなく同一性を検査します — これによりログ
  ローテーションでも正しく動作し(position は新しいファイルごとにリセットされるため、後のファイルが
  より小さい値を持ち得ます)、座標が後退した場合(ソースの復元、`RESET MASTER`)も正常ではなく
  「変更あり」として扱います。

### Changed

- **セクションが生の事実を並べるのではなく、マイグレーション種別を通して解釈します。** ソースが
  変化し続けるのは CDC が稼働中の正常な定常状態ですが、パネルは種別に関係なく「ソースがスナップ
  ショット以降に前進した」と表示し、問題のように読めていました。現在は CDC がある場合は `info`
  (「正常 — CDC が複製中です。最終確認の前にラグをゼロまでドレインしてください」)、CDC がない場合は
  `warning` として、それらの行がターゲットに **存在せず** 今カットオーバーすると失われることを明確に
  伝えます。変更がなければ `success`、判定不能なら警告せず `info` です。
- **見出しと詳細表示を平易にしました。** 「Drift since snapshot」は 2 語とも専門用語でした —
  「drift」はレプリケーション用語、「snapshot」はウォーターマークの内部名称です — そのため
  セクション名を **「Source changes since the comparison」** に変更しました。生の座標は折りたたんだ
  「Technical detail」ブロックに移し(その値から「どれだけ遅れているか」は読み取れません — GTID は
  距離ではありません)、実際に判定を生んだ座標を先頭に示し、GTID が無効な場合はその *理由* まで
  明記します — 「unavailable」2 行を最上部に置いて実際の根拠を埋もれさせていた従来の表示を改めました。

## v0.1.159

### Changed

- **Validation の「Objects to validate」ショートカットが他のオブジェクト選択画面と揃いました。**
  Schema Conversion と Data Migration は「Select all」/「Unselect all」を同じ扱い —
  肯定的な操作は primary + `done_all`、解除する操作は grey + `remove_done` — で描画して
  いますが、Validation の「Include all」/「Exclude all」には色もアイコンもなく、それらの画面と
  並べると別のアプリのように見えていました。現在は共通の規約に従い、3 つの画面が再びずれない
  よう他画面のソースと突き合わせて検証するテストを追加しました。有効化の条件は変更していません —
  実行中は両方とも無効で、各ボタンは実際に何かを変更できるときにのみ有効になります。

## v0.1.158

### Changed

- **「Cancel validation」が何を待っているかを表示するようになりました。** キャンセルは協調的
  (cooperative)で、ポーリング箇所は 2 つだけです — 各テーブルの開始前と、PK 再照合中の数千行ごと。
  そのため大きなテーブルで既に実行中の `COUNT(*)` やチェックサムには中断点がなく、完了まで実行され
  (数分)、並行して比較中の他のテーブルも同様です。画面には「Stopping…」だけが表示され、その隣には
  「Comparison in progress — safe to leave running」パネルがそのまま残っていたため、実際には
  正常に終了処理中のキャンセルが、無視されたクリックのように見えていました。現在ラベルは
  *「Stopping… waiting for the in-flight table comparisons to finish.」* と表示され、パネルは
  終了処理の説明(何がスキップされるか、実行中のクエリを中断できない理由、部分レポートは生成され
  ないこと)に切り替わり、ボタンは「Stopping…」に改名せず本来の名前を保ちます — 改名すると
  ステータスラベルと重複し、どの操作を要求したのかを示す表示が失われるためです。進捗バーは
  キャンセル中は非表示にします。テーブルの *完了* 数を追跡するため、「Cancelling」表示と矛盾して
  進み続けてしまうからです。動作自体は変更していません — 新しい停止メカニズムではなく正直な
  フィードバックであり、検証は一貫して読み取り専用です。

## v0.1.157

### Fixed

- **CDC start を押した瞬間に — まだデータが流れる前に — Data Migration が「Success」と表示される
  問題を修正しました。** このステップ(およびステッパーヘッダーと画面内ステータスチップのバッジ)は
  CDC がライブになると Done に昇格し、Validation も同時に解放されます。しかしその昇格判定を、CDC の
  *入力* をロックするのと同じシグナルに紐づけていました — そのシグナルは意図的に Start を押した
  瞬間に発火し(開始位置・テーブルセットを編集できなくするため)、コネクタが MSK Connect 上で
  起動している間(約 10〜20 分、まだ 1 行もターゲットに到達していない)も点灯したままです。そのため
  start の途中でヘッダーが Success と表示されていました。昇格は別のより狭いシグナル — コネクタが
  実際に検出された、または cdc-stack のフェーズが `running` — を使うようになり、「Success」は
  データが実際に流れていることを意味します。入力ロックのラッチは変更なし(従来どおり Start 時点で
  発火)、Full Load が完了すれば以前どおりステップは Done になります。

## v0.1.156

### Fixed

- **CDC テンプレート内のアポストロフィ 1 文字が原因で CDC デプロイが毎回失敗し、失敗した
  スタックは手動クリーンアップが必要な状態で残っていました。** `ConnectorSecurityGroup` の
  インライン HTTPS egress ルールの説明で、S3 への到達経路を "via the *customer's* own NAT"
  と記述していました。EC2 はセキュリティグループの **ルール** 説明に `a-zA-Z0-9` と
  `. _-:/()#,@[]+=&;{}!$*` のみを許可し、アポストロフィは含まれません。さらにこの文字集合は、
  同じテンプレートの `Parameters` やリソース説明で許可される自由記述より狭いため、文章としては
  まったく不自然に見えませんでした。その結果(`mysql-dsql-cdc-stack-0729` で確認)
  `ConnectorSecurityGroup CREATE_FAILED - Invalid rule description` でスタックがロールバック
  され、さらにそのロールバック自体が `ROLLBACK_FAILED` になりました — `CustomPlugin` の 2 つが
  まだ `CREATING` 状態で、MSK Connect はその状態のプラグイン削除を拒否するためです。つまり
  1 文字が、単純な再試行ではなく手動でのスタック整理を招きました。該当の文言を修正し、
  テンプレート内のすべてのセキュリティグループルール説明(インラインルールと独立した
  `AWS::EC2::SecurityGroup{Ingress,Egress}` リソースの両方)を EC2 の文字集合と 255 文字制限
  に対して検証するテストを 2 つ追加したので、次の同種のミスはデプロイに到達できません。

## v0.1.155

### Fixed

- **VPC ID を入力する前に「Deploy CDC infrastructure」が準備完了のように見えることがなくなりました。**
  VpcId は本ツールが推論できない唯一のデプロイ入力値です — サブネット/NAT、プラグイン用 S3 バケット、
  DSQL クラスター ARN、ソースホストとその認証情報シークレットはすべてデプロイ時に解決されます — が、
  検証が送信パスにしかありませんでした。そのためボタンは有効に見え、クリックすると確認ダイアログが開いて
  VPC ネットワーク診断とコスト見積もりまで実行し、最後に Deploy を押した後でようやく
  *「Enter your VPC ID.」* のトーストが表示されていました。現在はフィールドが入力されるまでボタンは
  無効で、不足しているものを 1 行のヒントで示し、ID を入力するとすぐに有効になります。
  フォームを再描画するのではなくボタンの状態をその場で更新するため、入力中のフィールドがカーソルの
  下で作り直されることはなく、最初の Deploy クリックが飲み込まれることもありません — ID を入力した
  後のユーザーの次の操作は Deploy のクリックであり、まだ無効なボタンを押してもそのクリックは静かに
  失われるからです。空白だけが残ったフィールドも送信パスの検証とまったく同じく空として扱い、
  前提条件チェック未達が依然として優先されるため、ブロック理由は常に 1 つだけ表示されます。

### Changed

- **サイドバーの Connect 項目が実際の接続状態を表示します。** 従来のアイコンは Connect が選択中の
  ビューかどうかだけを反映していたため、アプリの再起動で認証情報が失われたセッション(認証情報は
  決して永続化しません — Property 7)が正常なセッションとまったく同じに見え、何かを実行する前に
  Connect をやり直す必要があることを示す手がかりがありませんでした。現在はアイコンが接続状態を
  表します: ソースとターゲットの両方が検証済みなら緑のリンクと「Connected」、復元された進捗が
  再検証を必要とする場合は琥珀色の切れたリンクと「Reconnect to resume」、新しいセッションが
  まだ接続していないだけなら中立的なグレーのリンクです。赤ではなく琥珀色なのは意図的です —
  データは無傷で認証情報を再入力すれば解決するため、デザインシステムの重大度基準では進行を
  妨げるエラーではなく回復可能な警告であり、同じ状態を説明する既存の琥珀色の再接続バナーや
  ダイアグラムのバッジとも一致します。アイコンはそのバナーと同じシグナルで駆動されるため、
  両者が食い違うことはありません。

## v0.1.154

### Fixed

- **Full load + CDC の実行が完了した後に「Deploy CDC infrastructure」がブロックされる問題を修正
  しました。** v0.1.145 で追加した CDC 前提条件ゲートは CDC モードのレポートを要求していましたが、
  そのレポートはプロセスメモリ内にのみ存在します — 意図的に永続化せず、Full Load の開始時にクリア
  されます。そのため通常のフロー(CDC 前提条件を実行 → ロード完了 → デプロイ)で、たった今実行した
  チェックについて *"Run the CDC prerequisite checks first"* が表示されていました。今後はゲートが、
  ロード開始時に記録される durable なシグナルも受け入れます: Full Load は CDC の上位集合チェックが
  合格して初めて **開始できる** からです。レポートが存在して **失敗** している場合は依然として
  ブロックされ(ライブなシグナル)、Full-load-only の合格では CDC ゲートは免除されず、一度も
  チェックしていないセッションも依然としてブロックされます。CDC ライフサイクルのゲート 2 か所
  (Deploy infrastructure と Start CDC)の両方に適用しました。

## v0.1.153

### Fixed

- **「Stop Full Load」が永久に停止することがあり、その間ほぼ完了しているかのように表示していました。**
  実際に観測: 画面が *"Stopping… finishing the current batch."* のまま進捗せず — ジョブは
  `RUNNING`、ワーカープロセス 4 個は CPU 0% でアイドル、行数も変化なし。遅い終了ではなくデッドロック
  でした: progress drain が消費を止めるとワーカーが IPC キューを埋め、ブロッキングする `queue.put`
  の中で停止し、**その地点ではキャンセルイベントを確認するコードに到達できません** — したがって
  キャンセルは観測されえませんでした。親は timeout なしの `as_completed(futures)` で待機していました。
  3 つの修正で各リンクを断ちました:
  - ワーカーの progress は `put_nowait` で送り、キューが満杯なら破棄します。progress はテレメトリ
    であり — カウンタは次の flush が再累積するデルタで、確定した合計はワーカーの戻り値から得られます —
    メッセージを失っても進捗バーが少し古くなるだけです。ブロッキングは liveness を失いました。
  - クリーンアップの sentinel も非ブロッキングに。`finally` 経路で満杯のキューは、ジョブを片付ける
    はずの teardown 自体を停止させ得ました。
  - 親はキャンセル後、限定された猶予時間の間スライスで待機します。ワーカーが時間内に終了しなければ
    待機をやめてプールを破棄し、未完了のテーブルを再試行可能として記録します(ロードは冪等)。
- **停止メッセージが実際より大げさに表現しなくなりました。**「Stopping… finishing the current batch」は
  ツールが守れない約束のように読めました。今後は実行中のバッチを待っていると伝え、応答しないワーカーは
  猶予時間後に破棄され該当テーブルが再試行可能になることをツールチップで説明します。

## v0.1.152

### Fixed

- **Full Load 進捗テーブルの「Records per page」設定が保持されるようになりました。** ロード実行中、
  テーブルごとの進捗テーブルは約 1.5 秒のポーリングごとに再構築されますが、その再構築で保持されて
  いたのは *ページ* だけで、rows-per-page は 10 にハードコードされていました。そのため値を増やしても
  次のポーリングで元に戻り、設定が効かないように見え、選択値が戻ることでテーブルが自ら更新し続けて
  いるように見えていました。今後はポーリングを跨いで保持されるホルダーが `rowsPerPage` も保持し、
  Quasar の「All」オプション(`0`)にも対応します。テーブルが縮んだ場合もページはクランプされ、空の
  ページに取り残されることはありません。

## v0.1.151

### Fixed

- **顧客提供のサブネットでの CDC teardown が、課金対象の MSK クラスタを取り残さなくなりました。**
  offset-seeder Lambda は S3 への HTTPS PUT で CloudFormation に応答するため、カスタムリソースが
  削除される時点でもコネクタのセキュリティグループが 443 を許可している必要があります。まさにこの
  ために当該ルールをセキュリティグループの **インライン** ルールにしていました(インラインルールは
  Lambda の ENI が SG を参照している間は削除できない)が、それがスタックが自前のネットワークを
  所有する場合に限定されていました。BYO-subnet のデプロイでは SG が *standalone* の
  `ConnectorHttpsEgress` リソースに依存し、CloudFormation はこれをカスタムリソースと **並行して**
  削除します。`mysql-dsql-cdc-stack-0727` で実際に観測: seeder の `Delete` が実行される前に送信
  ルールが消え、応答が 3 回(各 5 分)タイムアウトしてスタックが `DELETE_FAILED` となり、
  **ACTIVE な MSK Serverless クラスタが課金**され続けていました。今後はインラインルールを
  **両方のネットワークモード**で作成し、競合を再発させうる冗長な standalone リソースは削除しました。

## v0.1.150

### Fixed

- **半分削除された CDC スタックが「Attach」の対象として提示されなくなり、静かに消えることも
  なくなりました。** teardown が `DELETE_FAILED` で終わった後、Data Migration ステップは
  **「Attach to &lt;stack&gt; (DELETE_FAILED)」** ボタンを魅力的に表示していました。そのような
  スタックへの attach は機能しません(リソースが一部消えているためストリーミング不可)。さらに
  そのボタンは本当に重要な事実を隠していました — 残存する **Amazon MSK / NAT が課金され続けて
  いる**のに、それを追跡するセッションが無いという点です。今後は検出したスタックを状態で分類します:
  失敗/ロールバック/削除中のスタックは課金リスクを明示して削除の完了を促す **error** 通知として
  表示され、attach ボタンは **ありません**。正常なスタックのみが attach 対象です。
  - 画面横断の teardown バナーが、*スタック*が壊れたままなのに *ジョブ*が終わったからといって
    自ら消えることはなくなりました。`DELETE_FAILED` の結果や、アプリ再起動で失われたジョブ記録は、
    従来はマーカーを消してバナーを完全に隠していました。今後は最後に確認したスタックの状態も参照
    するため、残存する課金対象のインフラは見え続け、対処できます。

- **ビューの source DDL が 1 行に続かず、整形して表示されるようになりました。** MySQL の
  `SHOW CREATE VIEW` は定義全体を 1 行で返し、先頭にサーバーのメタデータ(`ALGORITHM=`、
  `DEFINER=`、`SQL SECURITY`)が付きますが、それをそのまま表示していました — 読めないテキストの
  塊であり、ターゲット側は pretty-print されるため左右の差分で揃うことがありませんでした。今後は
  ソースを sqlglot の MySQL ダイアレクトで再レンダリングし、サーバーメタデータを除去します
  (変換には無関係で、`DEFINER=\`user\`@\`host\`` を往復させると backtick が double quote に
  変わり、無効な MySQL がユーザーに表示されます)。解析できない定義はそのまま表示します — まさに
  原文を見る必要がある場合です。
- **スキーマ適用の実行中はオブジェクトブラウザがロックされます。** 適用ワーカーは開始時に固定の
  オブジェクト一覧を受け取るため、実行中に選択し直しても実際に書き込まれる内容は変わらず、画面が
  ターゲットとずれるだけでした。さらに悪いことに、実行中に「Generate DDL」や「Reset all」を押すと、
  進行中の適用が実行している DDL が差し替えられたり破棄されたりします。今後は適用中、ツリー、
  一括選択ボタン、フィルター、ソースの再取得、Generate、Reset のすべてが説明付きで無効化されます。

### Changed

- **オブジェクトブラウザの左右パネルが同じ位置から始まるようになりました。**「Select all」/
  「Unselect all」を **Source (MySQL)** のヘッダー行(再取得ボタンの隣)へ移し、primary key の凡例を
  ツリーの下へ移動しました。どちらもソースツリーの上にあったためソースツリーが下に押し下げられ、
  ターゲットツリーはフィルターの直後から始まっていたので、左右の比較が明らかにずれて見えていました。

- **「drop & replace」の失敗時に、データベースの危険なヒントを繰り返す代わりに解決方法を示します。**
  ビューが参照しているテーブルを置き換えようとすると、ドライバの生のエラー(`cannot drop table …
  because other objects depend on it … HINT: Use DROP ... CASCADE`)がそのまま表示されていました。
  このヒントはここでは誤った助言です — CASCADE は、本ツールが再作成できないかもしれないビューを
  黙って削除します。適用処理はテーブルを再作成する前に **選択範囲内の** ビューを事前に DROP する
  ため、妨げているビューは単に選択されていなかっただけです(通常は以前の適用で作成されたもの)。
  今後は失敗メッセージが妨げているビューの名前を示し、オブジェクトブラウザでそのビューも選択して
  再実行するよう案内し(そうすれば事前パスが先に DROP し、そのビュー自身の適用単位が再作成します)、
  `DROP ... CASCADE` は避けるよう明示します。依存関係の失敗は OCC リトライも行いません — 依存関係は
  一時的な競合ではなく確定した状態です。

### Changed

- **Schema Conversion が推奨事項と実際の変換上の欠落を分けて表示するようになりました。**
  従来はすべてが **「Conversion warnings」** の下に同じ黄色の `MANUAL` バッジで並び、性能上の
  推奨が欠陥のように見えていました: 維持された `AUTO_INCREMENT` キーは完全に変換され正しく動作し、
  UUID/ランダムキーやキャッシュされた identity への変更は DSQL のパーティショニングに向けた
  *性能* の提案であって、修正すべき問題ではありません。それが「外部キー制約が DDL から削除されま
  した」(実際に何かを失った項目)のすぐ隣に並んでいました。今後、変換ノートは `kind`
  (`LOSS` / `RECOMMENDATION`)を持ち、UI は 2 つのセクションに分けます:
  **Conversion warnings**(引き継げなかった、または意味が変わったもの — MANUAL/UNSUPPORTED の
  重大度を維持)と **Recommendations**(落ち着いた info ブルーの `RECOMMENDED` バッジと、変換は
  完了しているという説明文)。オブジェクトのヘッダーでも別々に数えるため、推奨だけのテーブルが
  「Review needed · 1 warning」と読めてしまうことはありません。
  - ノートの既定値は `LOSS`(これまでのすべてのノートの意味)なので、AUTO_INCREMENT キーの
    ノートのみが `RECOMMENDATION` を明示します。composite key のノートは `LOSS` のままです —
    アプリケーションがキーとするものが実際に変わるためです。
  - AUTO_INCREMENT の文言を「hot partitions を引き起こす」から始めるのではなく、何が起きたか
    (「整数キーは維持され、きれいに変換された」)から始めるよう書き直しました。リスクを失敗の
    ように記述していたためです。
- **Primary key の選択 UI が segmented control から AWS スタイルのタイルになりました。**
  Keep source PK と Composite key は継続的な影響を持つ設計上の決定であるため(composite key は
  すべてのクエリ・結合・upsert を変え、DSQL のキーは作成後に変更できません)、各選択肢が
  トレードオフを説明する Cloudscape「Tiles」カードを持ちます — AWS が結果を伴う選択に用いる
  パターンであり、segmented control はビューの切り替え用です。このスタイルの単一の情報源として
  `ui/design.py` に `radio_tiles` を追加しました。
- **source/target の DDL 差分が AWS Console のコードサーフェス方式になりました。** 従来は変更された
  すべての行を濃い赤/緑で塗りつぶしていましたが、MySQL→DSQL の異種変換はほぼ全行を書き換えるため、
  パネル全体が塗られていました。レビュー面ではなくエラーレポートのように読め、濃い背景が
  monospace のテキストと競合していました。今後コード領域は **ニュートラル**(白い面、控えめな
  ヘッダー)で、変更は狭い **`+` / `−` ステータスガター**とごくわずかな行の陰影(`-50` 系の
  40% アルファ)が伝えます。色が唯一の signal ではなくなったため、モノクロのスクリーンショットでも、
  色覚特性のある読者にも差分が読めます。実際に変わった側だけを示すので、書き換えられた行は 2 つの
  派手なブロックではなく 1 つの before/after のペアになります。関連トークンは単一の情報源として
  `ui/design.py`(`CODE_*` / `DIFF_*`)へ移しました。
- **「Recommendations」の説明が固定テキストからツールチップになりました。**「修正すべき問題では
  なく任意のチューニング提案」という文言は、見出し横のヘルプグリフに移りました — `RECOMMENDED`
  バッジと見出しが既にその意味を伝えており、このブロックはオブジェクトごとに繰り返されるためです。

## v0.1.149

### Fixed

- **Evaluation ステップが、ユーザーが選んでいない移行タイプを表示する問題を修正しました。**
  Migration plan ステップの廃止(v0.1.147)に伴い、ジャーニーヘッダーの移行タイプバナーが
  すべてのステップで描画されるようになりましたが、`migration_type` は full-load-only が
  *既定値* であるため常に値を返します。その結果、選択の機会は 3 ステップ先にあるのに、最初の
  ステップから「Migration type: Full load only」と説明文が表示され、手を付けていない既定値を
  確定した決定のように見せていました。(廃止されたステップでは選択が先だったため起こり得ません
  でした。)今後はセッションがタイプを **明示的に選択したか** を追跡し、バナーはその時点以降のみ
  表示されます — それ以前のステップは進捗ステッパーのみを表示します。
  - すでに選択されているタイルを再度クリックすることも選択として記録されます。タイプには
    既定値があるため「Full load only」のクリックが確定操作そのものですが、従来のセレクタは
    「変更なし」で早期リターンしており、そのユーザーにはバナーが一切表示されませんでした。
    サブステップのリセットは実際の変更時のみ行うので、確定だけの場合は画面は変わりません。
  - このフラグは永続化されるため、すでに選択済みのセッションは再接続後もバナーを維持し、
    未選択のセッションに選択が捏造されることはありません。以前のスナップショットは「未選択」
    として復元され、これが安全な方向です。

## v0.1.148

### Changed

- **実行中のバックグラウンド操作を伝える notice に、アニメーションするスピナーと「In progress」
  バッジが表示されるようになりました。** 画面横断の CDC バナー(「'<stack>' をバックグラウンドで
  削除中(約 15〜45 分)…」)には静的な info アイコンしかなく、15〜45 分かかる teardown が停止して
  いるのか動いているのか区別できない、反応のないメッセージのように見えていました。
  `render_notice` に `busy` フラグを追加し、静的なグリフをトーン色のスピナーに置き換えて、
  ヘッダーの横に **In progress** バッジを固定します。実行中の teardown/stop バナーと、
  Data Migration の Prerequisites サブステップにある CDC インフラのデプロイ notice の両方が
  これを使用します。**失敗した** teardown は静的なままで Retry/Dismiss アクションを維持します —
  そこにスピナーを出すと、まだ作業が進んでいるという誤った印象を与えるためです。

## v0.1.147

### Changed

- **ワークフローが 5 ステップになりました: 「Migration plan」ステップを廃止しました。**
  `Connect → Evaluation → Schema Conversion → Data Migration → Validation → Cut over`。
  このステップは「CDC を含めるか?」という 1 つの問いを、**情報が最も少ない時点で**尋ねていました:
  その答えはその後 3 ステップの間、誰も使わず、(例えば CDC が決して複製できないカスケードする
  外部キーを検出する) Evaluation はまだ実行されてもいませんでした。さらに Data Migration が
  すでに持っている決定を重複させていました: 同じ CDC の選択がそこに 3 方向の移行タイプセレクタと
  して存在し、ロックもされていなかったため、タイプを 2 回決める構造でした。このステップが担って
  いたことはすべて、実際に対処できる場所へ移しました:
  - **移行タイプ**は Data Migration で、互換性レポートで状況を把握した後に選択します。
  - **CDC インフラのデプロイ**は Data Migration の Prerequisites サブステップで提供されます
    (v0.1.146)。ここは依然として Full Load より前なので、約 15〜20 分の MSK 作成が Evaluation
    より前に前倒しされる代わりに、スナップショットと並行して進みます。
  - Connect は今後まっすぐ **Evaluation** へ進み、重複していた「Include CDC?」コントロールは
    削除されました。
- **移行タイプのバナーがすべてのステップに表示されるようになりました。** 廃止されたステップは
  このバナーを抑制しなければならなかった唯一の画面でした(2 択の「Include CDC?」コントロールが
  3 値のバナーと矛盾して見えたため)。これでジャーニーヘッダーがようやくどこでも同一になります。
- **「Start over」が、取り残された CDC インフラをより多くのケースで警告します。** この警告は
  移行タイプが**引き続き** CDC モードを指していることを要求していましたが、これは抜け穴でした:
  タイプは自由に切り替えられるため、MSK をデプロイした後に Full-load-only に戻した人は警告を
  受けられず、課金され続けるクラスタを黙って残せてしまいました。今後は入力済みのインフラ値 —
  または新しいセッションが決して再発見できない既定以外のスタック名 — だけで十分です。

### Fixed

- **読み取れない保存済みセッションがページを壊さなくなりました。** SQLite セッションストアが
  ペイロードをエラー処理なしでパースしており、`SessionSnapshot` と `WorkflowState` はどちらも
  `extra="forbid"` であるため — より新しいビルドが書いた(あるいは以降削除されたフィールドを含む)
  スナップショットはページのビルドで例外となり、復元された進捗を失うだけでなくツール全体を
  使えなくしていました。今後は警告を記録して新規に開始し、S3 ストアと同じ挙動になります。

### Compatibility

- `WorkflowStep.MIGRATION_PLAN` と `WorkflowState.migration_plan` は **後方互換のためだけに
  維持**されます(既存の `data_migration` エイリアスと同様)。フィールドを削除すると、それを含む
  既存のスナップショットはすべて検証に失敗します。リファレンスのセッションストアにある 19 件の
  スナップショットはすべてそのまま読み込めます。
- 廃止されたステップに**留まっていたセッション**は、復元時に Evaluation へリダイレクトされます
  (19 件のうち 8 件が該当)。従来のように静かに Connect 画面へ戻ることはありません。
- プレゼンテーション資料(`docs/tech-talk-*`、`docs/full-load-cdc-slides-*`)はリポジトリから
  削除されました。`docs/` にはユーザーマニュアルと UI スクリーンショットのみが残ります。
- README/デプロイ文書のスクリーンショットは **静的な PNG**(`docs/demo-ui.png`)になり、5 ステップの
  UI で再撮影しました。以前のアニメーション GIF は、廃止された 6 ステップのサイドバーと古い
  バージョンチップがフレームに焼き付いていました。

## v0.1.146

### Added / Changed

- **CDC インフラを Data Migration ステップからデプロイできるようになり、約 15〜20 分の MSK 作成が
  Full Load と並行して進みます。** これまでデプロイフォームは CDC サブステップ内にのみ存在し、
  Full Load + CDC のマイグレーションではその地点はスナップショットが**完了した後**にしか到達
  しません。そのため待ち時間が直列化していました: ロードが終わってから約 15〜20 分のプロビジョニングが
  始まっていたのです。今後は **Prerequisites** サブステップの下部で提供され(依然として Full Load より
  前)、デプロイはバックグラウンドで進むのでスナップショットを今すぐ開始してよいことを明示的に案内します。
  CDC サブステップ内のフォームも維持されます(何もデプロイしていない状態で CDC に到達するセッションは
  引き続き可能です)。
  - マイグレーションタイプのタイルではなく Prerequisites が適切なアンカーです: チェックの実行こそが
    確定したテーブルセットを固定・ロックし、コネクタのテーブル一覧とトピックのパーティション計画は
    どちらもそれを必要とします。
  - このセクションは状況に応じて変化します: 未デプロイ → フォーム、デプロイ中 → ライブ進捗と
    「今すぐ Full Load を開始」、既にデプロイ済み → 短い「準備完了、ここでの作業なし」、別名で発見 →
    2 つ目の MSK クラスタに課金せず attach。アカウント全体の検出が報告するまでは **何も**
    レンダリングしないため、重複クラスタのガードが揃う前に新規デプロイフォームが現れることはありません。
- **前提条件チェックが、実際にカバーしたテーブルセットを記録するようになりました。** レポートが
  存在した時点でピッカーはロックされるため、そのセットがマイグレーション範囲そのものです。しかし
  ユーザーがピッカーを触らなかった場合は既定値によって暗示されるだけで、保存された選択は空でした。
  すると、それを読むすべての箇所が「テーブルなし」と解釈していました: Full Load の watermark が
  存在する前に開始した CDC デプロイでは、コネクタのテーブル一覧が空になり、トピックのパーティション
  計画が一律になっていました。
- **進行中の CDC インフラデプロイが、すべての画面から見えるようになりました。** これはユーザーが
  席を離れてよい唯一の CDC 操作ですが、画面横断バナーは stop/delete のみを対象としていました —
  そのため Data Migration を離れると、まだ実行中かどうかを知る手段がなく、ユーザーがそれを待って
  しまう可能性がありました。今後はバナーが実行中のデプロイも報告し、Full Load がブロックされない
  ことを改めて伝えます。
- **Evaluation の CDC 固有の外部キー指摘を、CDC を選択する場所で表示します。** アセスメントは
  自動の `ON DELETE`/`ON UPDATE` アクションを持つ外部キーを既に検出しています: MySQL はこれを
  InnoDB 内部で子行に適用するためバイナリログには残らず、CDC は認識できず、DSQL(外部キーなし)は
  再実行もできません — 子行がターゲットに黙って残されます。この指摘の推奨は「CDC を開始する前に」で
  始まるにもかかわらず、ユーザーが CDC を使うかどうかを知る**前**に読む Evaluation レポートにしか
  現れませんでした。今後は CDC マイグレーションタイプを選択すると、影響を受けるテーブルをその場で
  提示します。

### Fixed

- **CDC インフラデプロイの進捗見積もりが、実際より短く表示されなくなりました。**
  `ensure_bucket` と `upload_plugins` の各ステージは約 43 MiB のコネクタプラグインをアップロード
  するのに見積もりが無く、デプロイ中のユーザーにとって唯一の手がかりである合計 ETA が、コールド
  スタート時に約 1 分ほど短く表示されていました。

## v0.1.145

### Fixed

- **Full Load のみを実行した後に CDC を追加する際、CDC 前提条件チェックが省略される問題を
  修正しました。** 前提条件レポートは意図的に永続化していないため、一度ロードを実行した後は
  レポートが無くても実行ガードがそれを免除します — 再接続したユーザーが完了済みの Full Load を
  再実行できるようにするための仕組みです。しかしこの免除が **実際にゲートを通過させたモードに
  限定されていなかった**ため、「まず Full Load のみ、後で CDC を追加」の経路で Full Load の合格が
  **CDC** モードにまで継承されていました: Prerequisites が「完了」として折りたたまれ、
  **バイナリログ形式が一度も検証されないまま** CDC サブステップが開きました。`STATEMENT`/`MIXED`
  形式、あるいは `binlog_row_image=FULL` でないソースは決してストリーミングできないため、この問題は
  課金対象のコネクタ作成から約 26 分後に、診断不能な失敗としてのみ判明していました。今後はゲートを
  通過させたモードを記録(および永続化)し、異なるチェックが必要な切り替えではそのチェックを要求します。
  以前のスナップショットにはこのフィールドが無いため従来の緩やかな動作が維持され、再接続が強制的に
  ブロックされることはありません。
- **サイドバーの Data Migration 実行ガードが画面内のガードと一致するようになりました。** モードを
  渡さずにガードを呼び出していたため暗黙的に Full Load が既定値となり、CDC マイグレーションタイプでは
  サイドバーの Run ボタンが有効に見える一方、画面内のボタンは(CDC の上位集合で正しくゲートされて)
  無効という状態でした。今後は両方が選択されたマイグレーションタイプからモードを導出します。

### Added

- **Deploy CDC infrastructure と Start CDC に独自の前提条件ゲートを追加しました。** この 2 つの
  アクションはこれまで、サブステップの順序(Prerequisites → Full Load → CDC)によってチェックが
  先に実行されることを保証されていました — マイグレーションタイプを早い段階で選ぶからこそ成立する
  暗黙の保証です。今後は両方とも、CDC モードのチェックが実行され **`BINLOG_ROW_FORMAT` が合格**
  していることを明示的に要求し、課金対象のインフラが作成される前に何を修正すべきか(RDS では
  パラメータグループの変更と再起動)を説明します。このゲートは無関係な必須失敗(例: テーブル単位の
  ターゲットスキーマチェック)を意図的に無視します — それは Full Load ガードが既に報告するため、
  1 つの問題を二重に通知しません。
- **Start CDC が、スナップショット時点のバイナリログが既に削除されている場合に警告します。**
  watermark は Full Load の **開始**時に取得されるため、長いロード時間 + 約 15〜20 分のインフラ作成 +
  コネクタ作成のすべてが経過した後に Debezium がその位置を読みます。その間にソースが当該ログを
  削除していた場合、ギャップのない引き継ぎは不可能で、正しい復旧方法は新しいスナップショットのみです。
  今後はコネクタ作成前に読み取り専用の `SHOW BINARY LOGS` を 1 回実行し、失われたログ、まだ保持されて
  いる最も古いログ、保持期間を延ばすコマンドを併せて示します — 約 26 分後に診断不能な
  `CREATE_FAILED`(MySQL エラー 1236)で失敗する代わりに。これは **ブロックではなく警告**であり
  (ギャップを承知の上で開始することは意図的な選択になり得ます)、判断できない場合は静かに通過します —
  watermark が無い、手動開始位置を使用している、当該ステートメント/権限が利用できない場合です。

## v0.1.144

### Fixed

- **CDC インフラのデプロイが「CDC ストリーミング中」に化けなくなりました。** 約 15〜20 分かかる
  インフラデプロイ(`create_stack`: MSK Serverless、ネットワーク、プラグイン、IAM)は
  **コネクタを作成しません** — テンプレートが両コネクタを `HasBootstrapServers` 条件に置き、
  インフラパスはその値を空のままにするためです。つまりデプロイ中は何もストリーミングされません。
  ところが「CDC はストリーミング中か?」の判定が、実行中の **すべての** CDC ライフサイクル
  ジョブをインフラデプロイまで含めて数えていたため、(例えば Migration plan ステップで)
  デプロイを開始してから Data Migration を開くと、パイプラインが稼働しているかのように
  振る舞いました:
  - **Data Migration が `Success` に昇格**し、**1 行もロードされていない状態で Validation が
    解除**されました。この昇格は元に戻らないため、誤った状態が **永続化**され再起動後も残りました。
  - **Start Full Load が無効化**され「CDC がストリーミング中 — まず CDC を停止してください」という
    誤解を招くツールチップが表示され、テーブルピッカーも凍結されました。
  - **「Drop & reload」の再実行が黙って append になりました**: ライブ sink がターゲットに書き込む
    間は DROP が抑止されるため、再ロードが古い行を更新せずスキップしました(「新規 0 件 + 既存 N 件」)。
  - Schema Conversion ステップで **スキーマ適用がブロック**されました。Data Migration(CDC を
    停止できる唯一の場所)はそのステップを前提条件としてロックされているため、行き止まりになります。
  今後は `kind="infra"` のジョブを除外します。**コネクタレベル**の操作(Start / Stop / Delete CDC)、
  または実際にストリーミング中のパイプラインのみを対象とします。検出済みコネクタとスタック phase
  `running` は引き続き優先されるため、CDC ライブ時の安全ガードはすべて変わりません。
- **インフラデプロイ中ずっと前提条件の「Check」ボタンが無効化される問題を修正しました。**
  独立した 2 つ目の経路がありました: パネルが CloudFormation の `*_IN_PROGRESS` すべてを
  実行中のマイグレーション操作として扱っていたため、`CREATE_IN_PROGRESS` の間、約 15〜20 分に
  わたって読み取り専用チェックが使えませんでした — まさにチェックを実行すべきタイミングです。
  `create_stack` を使うのは初回デプロイのみ(Start / Stop CDC は `update_stack` →
  `UPDATE_IN_PROGRESS`)なので、`CREATE_IN_PROGRESS` は「インフラのプロビジョニング中、
  ストリーミングはまだなし」と認識され、チェックはそのまま使えます。`UPDATE_IN_PROGRESS` /
  `DELETE_IN_PROGRESS` は引き続き実行中の操作として数えます。

この 2 つの修正により、約 15〜20 分の MSK 作成が Full Load の後に直列化されるのではなく
**並行**して進みます — スナップショットのロード中にデプロイがバックグラウンドで実行されます。

## v0.1.143

### Fixed

- **ロード後のインデックス作成失敗が、完全にロードされたテーブルを失敗扱いにしなくなりました。**
  セカンダリインデックスは全行を書き込んだ**後**に `CREATE INDEX ASYNC` で作成されますが、その
  エラーが import の外へ伝播していたため、**データが完全にロードされた**テーブルが `FAILED` と
  なっていました。その結果、欠落が何もないテーブルのために **Validation ゲートがブロック**されて
  いました。再実行しても解決しません — 主な原因(DSQL の 24 インデックス上限)は一時的なエラーでは
  ないため、毎回同じ箇所で失敗します。
  - インデックスの失敗を**分離**します:データロードは成功として報告され(`failures=0`、全行が
    存在)、失敗は `BatchedImportResult.index_failures` として別途返されます。
  - **1つ失敗しても残りは作成を続けます。** 各 DDL を独立して試行するため、残りのインデックスが
    作成されます(従来は最初の失敗でループが中断していました)。
  - Full Load の結果に **info** トーンのブロックとして表示します — *"Indexes not created (N) —
    the data loaded completely"*。データの欠落ではないため、失敗一覧や隔離行とは分けています。
    エラーログにはどのインデックスがなぜ失敗したか、そして再実行が不要であることが記録されます。
  - マルチプロセスのロード経路にも適用され、ワーカーモードによって動作が変わりません。

## v0.1.142

### Added

- **Evaluation が Aurora DSQL のテーブルあたりインデックス上限を検査します**
  (`TOO_MANY_INDEXES`)。DSQL はテーブルあたり **24 インデックス**まで許可し(MySQL は 64)、
  **主キーのインデックスがこの上限に含まれます** — 実クラスタで検証しました(PK を持つテーブルで
  24 本目の `CREATE INDEX` が失敗し、そのとき `pg_indexes` が PK を含む 24 行を示しました)。
  したがって移行後のテーブルが持てる **セカンダリインデックスは最大 23 本**で、ソースから
  読み取ったインデックス一覧をこの値と比較します。
  - 計画段階で検出する理由:そうしないと最悪のタイミングで判明します。セカンダリインデックスは
    **ロード後**の `CREATE INDEX ASYNC` で作成されるため、上限超過は **Full Load が全行を
    書き終えた後**に初めて発生します — 数時間のロードが失敗テーブルで終わり、再実行しても
    解決しません(上限は一時的なエラーではありません)。
  - **MANUAL** に分類:未使用・冗長なインデックスは多いため、通常はいくつか削除すれば解決します
    (検出内容が `sys.schema_unused_indexes` を案内)。メッセージには両方の本数、正確なエラー
    コード(`54000`)、そしていつ発生する問題かが含まれます。

- **Evaluation が CDC で複製できない cascade 外部キーを検出します**(`FK_CASCADE_CDC_GAP`)。
  MySQL は `ON DELETE/UPDATE CASCADE`(および `SET NULL`/`SET DEFAULT`)を **InnoDB エンジン
  内部で**実行するため、その結果として変更された子行がバイナリログに記録されません — cascade
  動作がトリガーを起動しないのと同じ理由です。Debezium はバイナリログを読むためこれを認識できず、
  Aurora DSQL は外部キーを持たないため cascade を代行することもできません。結果として子行が
  **エラーも警告もなく**ターゲットに残ります。(MySQL バグ #32506 — コード修正なしで「文書化された
  動作」として終結。本ツール固有ではなく、binlog ベースの CDC ツール全般の制限です。)
  - 参照アクションをイントロスペクション時に取得します(`ForeignKeyDef.on_delete`/`on_update`)。
    ソースのリフレクションが既に返す情報を読むため、追加のソースクエリはありません。
  - **MANUAL** に分類(UNSUPPORTED ではない):テーブル自体は問題なく移行できますが、cascade を
    アプリケーションへ移す必要があります — DSQL には外部キーがないため、いずれ必要な作業です。
    検出内容には具体的なアクション、CDC が取りこぼす理由、そして暫定的な安全網(Validation の
    orphan レコードチェックと、最終比較前のソース書き込み停止)が含まれます。
  - `RESTRICT`/`NO ACTION` は検出**しません**:親の変更を拒否するだけで、記録されない子行の
    書き込みを生じさせないためです。

## v0.1.141

### Fixed

- **CDC ライフサイクル操作が、アクティビティログに「started」だけでなく結果まで記録するように
  なりました。** Deploy infrastructure / Start CDC / Stop CDC / Delete infrastructure は
  それぞれ数分〜数十分かかりますが、送信時点のみ記録され、成功・失敗・所要時間が残りませんでした。
  そのためカットオーバー時に最も重要な問い — *Stop は本当に成功したのか、いつ?* — に監査ログで
  答えられませんでした。コネクタ状態の遷移が唯一の代理指標でしたが、それは UI のポーラーが
  書き込むため、運用者が別画面にいる間に完了した操作はまったく記録されませんでした
  (Start CDC の所要時間をログから復元するには後続のポーリング行から推測する必要がありました)。
  - 各ライフサイクルジョブの本体をラップし、**ジョブスレッドから**結果を記録します(UI の表示
    状態とは無関係):経過時間付きの `success`、経過時間とエラー付きの `failure`、協調的な
    キャンセルは `info`(`run_cdc_*` はキャンセル時に正常復帰するため、例外ではなくジョブ
    ハンドルが「中断」と「完了」を区別します)。
  - 失敗は再スローされるため、JobManager がジョブを `FAILED` とする動作は変わりません。
  - `core` のデプロイヤは変更していません — `core` は意図的にアクティビティログに依存しないため、
    ロギングは UI 層に置きます(Full Load と同じパターン)。
  - 既知の制限:操作中にプロセスが停止した場合、そのジョブには `started` 行のみが残ります
    (再起動時に JobManager が `FAILED` に整合させますが、アクティビティイベントは残しません)。

## v0.1.140

### Fixed

- **失敗したソース読み取りが、再試行の待機中も MySQL 接続を保持し続ける問題を修正。** ソースの
  行ストリームはジェネレータで、自身の `finally` でエンジンを dispose するため、放棄された
  ストリームは close されるか GC されるまで接続を保持します — そして例外を投げたフレームが
  その参照を保持します。そのため v0.1.139 の再試行は、死んだ接続を開いたままフェイルオーバーの
  バックオフ(最大60秒)を待ち切り、その後で読み直すためにもう1本開いていました。16テーブル ×
  8シャードでは、**昇格したばかりの Aurora ライターが最も脆弱な瞬間にソース接続数が2倍**になり、
  `1040 Too many connections` のリスクがありました(その場合テーブルはそのまま失敗します)。
  - `migrate_table` がロード失敗時に自身の作成した行ストリームを閉じるため、例外が抜けるときに
    接続が解放されます。
  - 再試行のバックオフ待機を `except` ブロックの**外**へ移動し、待機前に traceback(および
    失敗した試行のフレームとジェネレータ)が破棄されるようにしました。
  - 実コードパスで検証:待機が始まる**前**に接続が dispose されます。

### Added

- **ソースの `Too many connections` も再試行し、専用の案内を表示します。** MySQL 1040/1203 は
  自己誘発的かつ自然に解消するため(フェイルオーバー時に全リーダーが同時に再接続し、他の
  リーダーが終わればスロットが空きます)transient として分類します。ただし案内は
  フェイルオーバーとは異なります — 待つことが解決策ではないため、
  `FULL_LOAD_TABLE_PARALLELISM`/`FULL_LOAD_READER_SHARDS` とソースの `max_connections` を
  示します。
- **reader shard 数が clamp された場合にそれを通知します。** 同時ソースリーダーは32に制限され
  (`table_parallelism × reader_shards`)、この上限が設定値を下げたときに変更前後の値と理由を
  ログに残します。従来は静かに少ないリーダーでロードするため、設定が無効に見えていました。

## v0.1.139

### Added

- **Full Load がソース Aurora のフェイルオーバーに耐えるようになりました。** ライター昇格
  (パッチ適用、インスタンス置換、AZ イベント)は開いている MySQL 接続をすべて閉じるため、
  数時間かかるロードは必ず遭遇します。従来は進行中のテーブルが単に失敗し、誰かが Re-run を
  押すまで待つだけでした。今後はそのテーブルを**自動的に再読み込み**します(既定3回、15秒 →
  30秒 → 60秒のバックオフ — 昇格したライターへ DNS が切り替わる時間を確保)。
  - 再試行は、死んだ読み取りを最後の主キーから**再開せず、新しい consistent snapshot で
    テーブルを最初から読み直します**。再開すると異なる2つの MySQL スナップショットが1つの
    テーブルに混在し、どの単一時点にも対応しなくなります。gapless な Full Load → CDC の
    引き継ぎは、各テーブルが実行のウォーターマーク時点で一貫していることに依存します。既に
    書き込まれた行は冪等なロードがスキップするため、再試行のコストは再読み込み I/O のみで、
    行が重複することはありません。(リーダーシャーディング使用時は各シャードが自前の
    スナップショットを持つため、該当シャードのみ読み直しでコストがさらに減ります。)
  - **接続レベル**の失敗のみ再試行します(MySQL 2013/2006/2003/2002/2055/1053/1077/1079/1927
    およびソケットタイムアウト)。データ/スキーマエラーは従来どおり即座に失敗します — 再試行
    しても同じ失敗までの遅延が増えるだけです。
  - 単一プロセス経路だけでなく**マルチプロセスのロード経路(大規模時の既定)にも適用**され、
    ワーカーモードによって実行の挙動が変わりません。再試行時にはターゲットが空にされたばかり
    という前提を正しく解除するため、失敗した試行が既に書き込んだ行と再読み込みが衝突しません。
  - バックオフ待機中でもユーザーの **Stop** が即座に反映されます(待機終了後ではなく)。
  - 調整可能:`DSQL_MIGRATOR_FULL_LOAD_SOURCE_RETRY_ATTEMPTS`(1 = 無効、従来の挙動)、
    `DSQL_MIGRATOR_FULL_LOAD_SOURCE_RETRY_BACKOFF_SECONDS`。

### Changed

- **ソース接続の切断が自ら説明するようになりました。** 再試行を使い切った場合、テーブルの
  エラーが `OperationalError: (2013, 'Lost connection to MySQL server during query')` という
  素のドライバ文言だけで表示されることはなくなりました。これは通常 Aurora のフェイルオーバー
  であること、ソースは変更されていないこと(ロードは読み取りのみ)、ロードは冪等で主キー順に
  再開するため再実行が安全であること(不足分のみを埋める)が併記されます。

## v0.1.138

### Fixed

- **完全にロードされた Full Load テーブルが、ソース推定値の過大計上により未完了と報告される
  問題を修正。** テーブルごとの `Progress` と完了判定が、ウォーターマークのスキャン不要な
  `information_schema` 件数を分母/比較対象にしていました。この推定値は InnoDB のインデックス
  サンプリング由来で**両方向に**誤差が出るため、過大計上が起きるとローダーが完全に読み切った
  テーブルが **「91%」と表示され mismatched として集計**され、実際には失われていない行の損失を
  示唆していました。
  - `DONE` のテーブルは定義上**100%**になりました:エクスポートは PK キーセットでテーブルを
    読み切るまでストリーミングするため、完了そのものが完全性の証拠であり、推定値との一致に
    依存しません。
  - `complete` は、不足分が推定値のサンプリング許容範囲を超えない限り、完了したテーブルに
    `True` を返します。よって本当に途中で切れたロードは引き続き検出され、数パーセントの差異は
    検出されなくなります。
  - 推定値より**多く**ロードされた場合(よくある過小計上)は、100% の上限で隠れることなく、
    Rows のツールチップにパーセントとともに正常であることが明示されます。

### Changed

- **Full Load 表でソースの数値が近似値であることを明示。** 列見出しが **Rows (target / source
  est.)** になり、サンプリング誤差、ターゲットがソースを上回るのが正常である理由、完了した
  テーブルが 100% なのは2つの数値が一致したからではなくローダーが読み切ったからである、という
  説明を含む ⓘ ツールチップを追加しました。正確な比較は引き続き Validation(ステップ4)です。

- **CDC ステータス表が正常なテーブルを「target ahead」と誤検出する問題を修正。** この画面の
  Source rows はスキャン不要な `information_schema` の**推定値**です(大規模な本番ソースに
  `COUNT(*)` フルスキャンを行わないため)が、consistency 判定がそこから正確なターゲット
  `COUNT(*)` を引き、その差を異常として扱っていました。InnoDB はこの推定値をインデックス
  サンプリングから求めるため数パーセント*少なく*数えることが多く、まったく正常なターゲットが
  推定値を上回ります — 実際の11テーブル構成で**8テーブルが amber の「target ahead」バッジ**を
  表示し、quarantined は 0、ストリームもすべて caught up でした。
  - `"target ahead"` 判定を**削除**しました。ターゲットが推定ソース件数を上回るのは正常です。
  - 判定は実際に正確で低コストなシグナルに依拠します:DLQ、時間ベースの `ReplicationLagMs`、
    `MAX(pk)` の先端位置。*推定値*に対する不足は、サンプリング許容範囲を超えた場合にのみ
    「rows missing」に昇格するため、実際のデータ損失は報告され、統計ノイズは報告されません。
  - 等値の主張は**正確な**ソース件数の場合のみ許可されます(`counts_comparable`)。`in_sync` は
    ソースが推定値のとき、誤った偽陰性ではなく「判定不能」を返します。

### Changed

- **CDC 表で Source rows が近似値であることを明示。** 列見出しが **Source rows (est.)** になり、
  サンプリング誤差を説明し正確な比較は Validation(ステップ4)へ案内する ⓘ ツールチップを
  追加しました。セルごとに繰り返していた `(est.)` の接尾辞は削除(まれな *exact* の場合のみ
  表示)。Consistency のツールチップと「How to read this table」凡例も、緑は「異常なし」であって
  厳密な一致の証明ではないと明記します。

## v0.1.137

### Added

- **Fast sweep で「行数のみ検証」となったテーブルも、その場で深く再検証できるようになりました。**
  従来はその脚注が*「Fast sweep をオフにして全体を再実行」*と案内するだけでした。今後は
  **Deep-check N count-only table(s)** ボタンが表示され、対象テーブルのみを今回の実行が
  スキップしたチェックサム / レコード reconciliation で再比較し、既存レポートにマージします —
  v0.1.136 が失敗テーブルに導入したのと同じテーブル単位の仕組みです。合格テーブルの中で
  再検証が本当に有用な唯一のケースです(行単位の同一性が証明されていないため)。
  - 無意味になる場合はボタンを出しません:`ROW_COUNT` モードで reconciliation なしの場合は
    実行できる深い検査が存在せず、同じ行数比較を繰り返すだけなので、従来の正直な
    「Fast sweep をオフにして再実行」という案内をそのまま表示します。
  - それ以外の合格テーブルには再検証ボタンは付きません — 検査が増える箇所(失敗テーブル、
    または count-only の fast-sweep テーブル)にのみ表示されます。

## v0.1.136

### Added

- **Validation で全体を再実行せず、個別テーブルだけ再検証できるようになりました。** 行数や
  チェックサムが不一致のテーブルは「Tables needing attention」の各項目に **Re-check** ボタンが
  付きます(失敗が複数なら **Re-check all N tables** も)。該当テーブルのみを再比較し、結果を
  既存レポートに**マージ**するため、他テーブルの判定と全体のカットオーバー可否はそのまま保たれ、
  自動的に更新されます — 最後の失敗テーブルを直せば、数時間かかる全体再実行なしで判定が
  「Ready for cut-over」に変わります。
  - 再検証は**元の実行時のオプション**(比較モード、reconciliation、orphan チェック)をレポート
    自身から復元して使うため、マージ後のレポートが自己矛盾しません。再接続で復元された
    レポートも再検証できます。Fast sweep は再検証では**強制的にオフ** — 既に差異があると
    分かっているテーブルなので、チェックサム/reconciliation こそ実行すべき検査です。
  - 時点が混在することを明示します:**「N table(s) re-checked at &lt;時刻&gt; — newer than the rest
    of this run」**(対象テーブルを列挙)。判定が2つの時点を併せて反映するためで、この表示は
    再接続後も維持されます。
  - 再検証は完了済みステップの上で動作します(ステップは **Done** のまま、レポートも表示され続け)、
    該当行にのみ「Re-checking…」のインライン表示が出ます。validation ジョブ枠を1つだけ共有する
    ため、再検証中は「Re-run validation」が無効化され、その逆も同様です — 全体再実行が再検証
    ジョブを孤立させたり、マージ対象のレポートを消したりすることはありません。
  - 再検証を開始できない場合(例:レポート作成後に短命な DSQL ターゲットトークンが失効)は
    **「Could not re-check those tables」**という独自の通知で知らせ、既存レポートには手を
    付けません — 「Validation failed」として表示されることはありません。

## v0.1.135

### Fixed

- **CDC 後に JSON 列が原因で Validation が「data differs」を誤報する問題を修正。** MySQL `JSON` は
  Postgres `json` 列にマップされ、チェックサムは生テキストを比較していました。MySQL は空白入りの
  正規形(`{"k": "v"}`)、CDC で書かれた行は Debezium のコンパクト形(`{"k":"v"}`)— 論理的には同じ
  でもテキストが異なり、JSON を持つ CDC 書き込み行が失敗していました(Full Load 行は一致)。JSON は
  チェックサムから除外(FLOAT/DOUBLE と同様)し、行数とその他の列は引き続き検証します。
  `customers`/`products`/`suppliers` の誤検出の原因でした。

### Changed(チェックサムのクロスエンジン堅牢化)

- **ソース MySQL セッションを UTC に固定**(`SET time_zone='+00:00'` — 接続テスト/イントロスペクション/
  validation/Full Load ストリームの全ソースエンジン)。MySQL `TIMESTAMP` は UTC 格納だがセッション
  タイムゾーンで読み出されるため、UTC 以外だとターゲットの UTC レンダリングとチェックサムでズレる
  可能性がありました。(`DATETIME` はウォールクロックで影響なし。)
- **Validation がマイグレーション除外列をスキップ**(例:CDC の oversized-LOB 除外):ターゲットに
  書かれていない列はチェックサムから外し、常に「差分あり」にならないようにします(PK は除外しない)。

## v0.1.134

### Changed

- **CDC ストリーミング中に適用できないアクションを、ツールチップ警告だけでなく視覚的に無効化
  (グレーアウト):**
  - **Start / Re-run Full Load** を CDC 実行中は**無効化**(従来は警告のみでクリック可能だった)
    — 実行するとストリームと衝突するため。ツールチップ/ヒントで「先に Stop CDC」を案内。
  - **CDC start point** はロック状態でしたがロックされているように見えなかったため、ラジオ選択と
    手動 GTID/binlog 入力を**明確にグレーアウト(淡色 + not-allowed カーソル)**し、「Locked」
    バッジと一致させました。

## v0.1.133

### Changed

- **Inserts / Updates / Deletes セルを色付きの数値のみ表示** — 先頭のアイコン(＋ / 鉛筆 / −)
  を削除しました(列ヘッダー + 緑/青/赤の色で既に区別可能)。ヘッダーの ⓘ ツールチップも
  1 文に簡潔化しました。

## v0.1.132

### Changed

- **テーブル別 CDC モニターに Inserts / Updates / Deletes 列を個別に分離**(DMS スタイル)し、
  従来の単一「Changes since Full Load」セルを置き換えました。各列は CDC がストリーミングを
  開始して以降の**累積カウンター**で、色分け(緑 insert / 青 update / 赤 delete)されます。

### Fixed

- **I/U/D カウントが表示されたり消えたりするちらつきを修正。** applied-ops 読み取りは
  ベストエフォートのため、1 回のポールが空/失敗(CloudWatch スロットル・タイムアウト、
  テーブルが一時的に空)だと保存値を空マップで上書きして列が空白になっていました。カウントは
  累積(単調増加)なので、空でない読み取りは直近値に**マージ**し、空の読み取りでは**上書きしない**
  ようにして、カウンターが保持され増加のみするようにしました。
- **テーブルヘッダーの ⓘ ツールチップ(Stream lag・Consistency など)がホバー中に閉じる問題を
  修正。** 従来は ~5 秒ごとのポールでテーブル全体が再描画され、ツールチップが消えていました。
  今後はテーブル要素とヘッダーツールチップを**一度だけ**生成し、行データのみを**その場で**入れ替える
  ため、読んでいる間に閉じません。
- **Stream lag / Consistency の説明をより分かりやすく**改善(ヘッダーツールチップと凡例の両方、
  硬いメトリクス定義ではなく平易な表現に)。

## v0.1.131

### Fixed

- **ドレイン済みパイプラインのセッション復元後に Stream lag パネルが消える問題を修正。**
  ライブのラグ推移はメモリ上のローリングバッファで永続化されないため、再接続時は CloudWatch
  `ReplicationLagMs` から再シードします — しかしこのメトリクスはイベント駆動で、ソースを停止
  (caught up)すると直近のデータポイントが無く、チャートは 2 点以上を必要とするため
  **パネル全体が非表示**になり、再接続後にストリームラグの表示が一切出ませんでした。今後は
  CDC が稼働中でも描画する推移が無い場合に **「Caught up — no replication lag in the recent
  window」** の行を表示し、メトリクスが常に存在するようにしました。完全に隠すのは
  ストリーミング開始前のみです。

## v0.1.130

### Changed

- **Validation 画面のテキストを整理。** 5 行のイントロを 1 文に短縮し、3 つのステータス通知
  (No export watermark / CDC still streaming / Comparison in progress)はヘッダーを残しつつ
  本文をそれぞれ要点 1 行に削減しました。これにより、3 つが同時に表示される状態(watermark
  なし + CDC 稼働中 + 実行中)でもテキストの壁になりません。通知ボックス自体は実際の条件付き
  状態を伝えるため残し、簡潔にしただけです。

## v0.1.129

### Changed

- **パイプラインがドレインすると Change flow が「idle」と表示されるように — ソースコネクタの
  ハートビート床を吸収。** ソース(Debezium)コネクタは完全には静かになりません —
  `heartbeat.interval.ms=300000`(5 分)が定期的にハートビートを送出するため、
  `SourceRecordPollRate` は 0 ではなく小さな床(CloudWatch 平均で ~0.03/s)に留まります。
  従来の idle しきい値が `0.01/s` だったため、このハートビート残量でソースを止めた後も
  change-flow が「streaming」と表示されていました。しきい値を `0.1/s` に引き上げ — ハート
  ビート床より上、実際の変更トラフィック(通常 ≥1/s)よりははるかに下。判定は依然として
  **source-poll・sink-send の両方**がしきい値未満であることを要求するため、stall(ソースは
  生成中だがシンクが送出できない)は idle と誤分類されず、正しく「streaming」のままです。

## v0.1.128

### Fixed

- **パイプラインがドレインした後、Stream lag が最後の値で固まる問題を修正。**
  `ReplicationLagMs` はイベント駆動のメトリクス(シンクが変更を適用したときだけデータポイントを
  送出)のため、カットオーバーのためにソースを停止(quiesce)するとパイプラインは送出を止めます。
  ところが reader は 15 分ウィンドウ内に残る最後のデータポイントを「現在の」ラグとして返し続けて
  いたため、source-poll / sink-send のレートはすでに idle(0)に落ちているのに、Stream lag の
  チャート/列が最大 ~15 分間、例: 1068 ms のまま平坦に留まっていました。最新データポイントが
  鮮度カットオフ(~3 分)より古い場合は「無し」として扱うようにしたので、ドレインした
  パイプラインは **caught up** と読み取られ、ソースが静かになった直後にチャートが 0 に落ちます。
  reader 側の修正(シンクの再デプロイ不要)。

### Changed

- **Data Migration / CDC 画面の整理: 常時表示の長い説明をホバー ⓘ ツールチップに移動(冗長な
  ものは削除)。** 常時表示の説明文は画面に慣れるとノイズになるため、ガイダンスはホバーに移し、
  画面をすっきりさせました:
  - **Stream lag** チャートのキャプション → タイトル横の ⓘ(タイトル + `lag (ms)` 軸が基本を
    伝える)。
  - **Tables to migrate** — 「なぜテーブルのみ(ビュー/トリガー/ルーチン除外)」の段落 →
    タイトルの ⓘ;「Locked — 前提条件チェックを再実行…」の行 → ロックアイコンのツールチップに
    統合; 事前選択の説明は `Pre-selected: N table(s) already on the target — untick any to skip.`
    に短縮。
  - **CDC start point** — 「ストリーミング開始地点 / Automatic はギャップレス」の段落 →
    タイトルの ⓘ;「CDC has started — locked…」の行 → **Locked** バッジのツールチップに統合。
  - **Stop CDC** — 「コネクタがストリーミング中… Stop はコネクタのみ削除…」の常時段落を削除
    (ストリーミング状況は live status で、影響は Stop 確認ダイアログに既に明記)、ボタンには
    短い安心用ツールチップのみ。
  - **Change flow** — 「変更がまだ流れているか / カットオーバー時に idle に落ちるのを見る」段落と
    「CloudWatch, ~last few min」の出典表記 → 「Change flow」ヘッダーの ⓘ 一つに統合し、状態行 +
    source/sink レートゲージのみを残す。

## v0.1.127

### Changed

- **テーブル別 CDC モニターが DMS スタイルの変更内訳(I/U/D)を表示するようになりました。**
  「Net rows since Full Load」列を **「Changes since Full Load」** に置き換え —
  テーブルごとに 3 つのライブカウンター: **insert**(緑 `add`)・**update**(青 `edit`)・
  **delete**(赤 `remove`)。これにより UPDATE トラフィックが初めて可視化されます。従来の
  net-rows 値は insert − delete のみを合算し update を無視していたため、update 主体の
  テーブルがアイドルに見えていました。依然としてスキャン不要(`COUNT(*)` なし):DSQL シンクは
  単一の `NetRowsApplied` に代えて CloudWatch メトリクスを 3 つ — `InsertsApplied` /
  `UpdatesApplied` / `DeletesApplied`(名前空間 `MysqlDsqlMigrator/CDC`、ディメンション
  `Stack` + `Table`)— を送出し、コントロールプレーンがウィンドウ単位でそれぞれ合算します。
  net rows は必要に応じて(insert − delete)で引き続き導出できます。再ビルドされたシンク
  プラグインが必要なため(`PLUGIN_VERSION` v21 → v22)、反映するには CDC インフラの
  **Delete + Deploy** が必要です。

## v0.1.126

### Changed

- **CDC ライブステータスの調整(可読性向上・ノイズ削減):**
  - **Change flow** のレートゲージが Pipeline health カードからはみ出す問題を修正(固定幅バー +
    内側パディング)。レート単位を `/s` ではなく **`rec/s`**(秒あたりの変更イベントレコード数 —
    `SourceRecordPollRate` / `SinkRecordSendRate`)と明示。
  - **Connectors** に状態の色付きバッジ(緑の "Running" など)を復活させ、一目で分かるように
    (コンパクトな 1 行レイアウトは維持)。
  - **「CDC behavior & limits」** 参照セクションを **既定で折りたたみ** に — 情報のみで長文のため、
    毎回展開して表示するとノイズになる。
  - **「Runs on … cdc-stack」** のオリエンテーションバナーは **cdc-stack のデプロイ前のみ** 表示
    (デプロイ済み/判定中は非表示) — 毎回の繰り返しや再接続時のちらつきを防止。

## v0.1.125

### Fixed

- **すでに稼働中の CDC パイプラインに再接続したとき、CDC のテーブル別ステータス表示(とライブ
  メトリクス)が空になる問題を修正。** テーブル別の集合(net rows・stream lag・ライブ lag チャートの
  メトリクス読み取り範囲でもある)が **Full Load ジョブのチャンクからのみ** 導出されていたため、
  Full Load ジョブのないセッション(稼働中パイプラインへの再接続、または CDC のみの実行)では、
  パイプラインが実際にストリーミング中でも空のテーブル + lag/チャートなしと表示されていました。
  ジョブがない場合は **ライブスタックの構成から reconcile されたテーブル** にフォールバックします。

## v0.1.124

### Changed

- **Stream lag チャートがライブの in-place 時系列になりました**(従来は 5 秒ポーリングごとに
  丸ごと再描画され、ちらついていました)。チャート要素を保持したまま in-place で更新するため、
  CloudWatch のグラフのように線が途切れず伸びます。**x=時間軸、y=lag(ms)**。データはハイブリッドな
  ローリング時系列 — CloudWatch の 1 分履歴でシード(リロードでも保持)し、以降は約 5 秒ごとの
  ポーリングで現在の最大 lag を追記(追いついたら 0)、約 15 分に上限。Live status 上部の専用
  「Stream lag」パネルに移動。
- **Change flow(source poll / sink send)をビジュアル化** — プレーンテキストの代わりに**同一
  スケールのバーゲージ 2 本**にし、sink が source に追いついているか(バーが揃う)/遅れているかを
  一目で把握できます。
- **Full Load と CDC の統計テーブルのステータスバッジを統一** — どちらも同じ**アウトラインチップ +
  title-case** ラベルに。(Full Load の「Status」バッジはソリッド・大文字でしたが、CDC テーブルの
  アウトラインスタイルおよびデザインシステムの規約に合わせました。)
- **Live status の「Connectors」一覧をミニマルに** — コネクタごとに 1 行(ステータスアイコン +
  役割名 + 淡色の詳細。生のコネクタ id はホバーのツールチップへ)にし、従来の 2 行(id + アウトラインバッジ)
  表記を置き換え。

## v0.1.123

### Added

- **Stream lag の推移折れ線チャート — CDC「Pipeline health」カードに追加。** テーブル別の
  「Stream lag」列は *現在* のラグしか示さず、ストリームが追いついているのか遅れているのか
  (まさにカットオーバー判断の問い)が分かりませんでした。このチャートは sink の
  `ReplicationLagMs` メトリクスから **直近約 15 分の 1 分バケットごとの全テーブル最大ラグ**
  (秒)を描画します — ゼロ付近で平坦なら追いついている(カットオーバー安全)、右肩上がりなら
  パイプラインが遅れています。テーブル別読み取りが既に取得している CloudWatch データポイント
  を再利用し(追加状態なし・リロードでも保持)、アプリ内蔵の ECharts を使います(新規依存なし)。
  解像度は約 1 分(CloudWatch の Period)なので、リアルタイムではなく傾向表示です。

## v0.1.122

### Fixed

- **CloudFormation の削除失敗が、CDC インフラを黙って放置しなくなりました。** in-VPC の
  seeder Lambda の CloudFormation レスポンス PUT が、1 回失敗しても諦めずに **リトライ**
  するようになりました(上限あり、約 4 回)。従来は teardown 中に PUT が 1 回失敗すると
  CloudFormation がレスポンスを受け取れず、自身の約 1 時間のカスタムリソースタイムアウトを
  待ち、結果として cdc-stack 全体が `DELETE_FAILED` に陥って MSK/NAT の課金が残っていました。
  リトライにより、ENI/ルートが落ち着くまでの一時的な S3 ゲートウェイ egress の瞬断を乗り
  切ります。(新規デプロイの CDC インフラに適用。`PLUGIN_VERSION` を v21 に更新。)

### Added

- **teardown バナーが `DELETE_FAILED` から復旧します。** CDC teardown が CloudFormation
  `DELETE_FAILED` で終わると、永続バナーが「進行中」から **「CDC teardown 失敗 — 要対応」**
  (エラー表示)状態に切り替わり、ワンクリックの **Retry cleanup**(スタックしたリソースを
  retain して削除を再実行し、MSK/NAT まで片付ける)と **Dismiss** を提供します。Start over
  でセッションがリセットされた後でもリトライは動作します — 必要な region/デプロイロール/
  プロファイルを durable な teardown マーカーに一緒に保存します。

## v0.1.121

### Fixed

- **CDC インフラの削除(teardown)が、完了するまで画面に表示され続けます。** Start over で
  「Delete all CDC infrastructure」(または「Remove connectors, keep infrastructure」)を
  選ぶと、セッションはすぐにリセットされ Connect 画面に戻り、teardown はバックグラウンドで
  進行します。従来は進行中である表示がまったくなく、MSK/NAT がまだ課金中なのか、インフラが
  すでに削除済みなのか判断できませんでした。今後は **すべての画面(Connect を含む)** の上部に
  永続バナー(「CDC infrastructure teardown in progress…」)が表示され、teardown が完了すると
  自動的に消えます。CDC ステップの Delete/Stop ボタンから開始した teardown も対象なので、
  別のステップに移動しても表示が消えることはありません。
- **Start over が進行中の CDC teardown と競合しなくなりました。** stop/delete の実行中は
  reset がすでにブロックされていましたが、Start over → delete の直後、CloudFormation スタックが
  まだ `DELETE_IN_PROGRESS` に変わる前の短いウィンドウで 2 回目の reset が通り抜け、重複した
  teardown を起こす可能性がありました。セッションのリセットを生き延びる durable な teardown
  マーカーがこのウィンドウを塞ぎます。

### Changed

- CDC インフラのデプロイまたは Start CDC ジョブが実行中のとき、Start over が(黙って進める
  代わりに)**警告** するようになりました。その作業は再検出(re-discover)可能で、ブロックすると
  スタックした実行からの脱出を妨げてしまうため、reset は引き続き許可しつつ、バックグラウンドで
  実行され続けることを伝えます。

## v0.1.120

### Changed

- **CDC Start が、ソースとシンクのコネクタを 1 回の並列パスで作成する**ようになり、コネクタ
  作成の実時間をおよそ半分にします。従来は直列の 2 パスでした — ソースコネクタを作成し、
  RUNNING を待ち(Debezium がテーブルごとのトピックを自動作成)、その後シンクを作成 — トピックが
  存在しないうちにシンクが起動すると empty-partition-assignment レースに陥るためです。cdc-stack の
  start-prep カスタムリソース(汎用化した seeder Lambda)が、毎回の start で**テーブルごとのシンク
  トピックを事前作成**するようになりました — ツールが既に算出する決定的な名前
  `<prefix>.<db>.<table>` とパーティション数で — その結果、両コネクタは互いにではなく事前作成済み
  トピックにのみ依存し、並行してデプロイされます。seeder は引き続き gapless な Full-Load
  ハンドオフ(ウォーターマークあり)のときだけ connect-offsets レコードを seed し、トピックの
  事前作成は無条件なので CDC-only の start でも恩恵を受けます。Start の進捗は source-then-sink の
  6 ステップから単一の "Waiting for connectors (source + sink)" ステップに集約され、コネクタ個別の
  状態はライブチップに残ります。

## v0.1.119

### Fixed

- **シャード分割された単一の大きなテーブルが、FAILED とされず正常にロードされるようになりました。**
  PK レンジのシャードワーカーは結果を `rows_skipped=result.rows_skipped` で構築していましたが、
  `BatchedImportResult` にその属性はありません（`conflicts` があります）。各シャードが return 時に
  `AttributeError` を発生させ、捕捉されて `rows_loaded=0` の `FAILED` として報告 → 大きな単一
  テーブル（エンジンがコアごとに 1 シャードへ分割）が**全行ロード済みでも FAILED** と表示されて
  いました。影響はシャード経路のみで、非シャードのテーブルは `rows_skipped = result.conflicts` を
  正しくマッピングするため、マルチテーブルのロード（テーブルごとに 1 ワーカー、非シャード）は
  無影響でした。シャードワーカーも `rows_skipped` を `conflicts` からマッピングするようにしました。
- **シャードテーブルの失敗時、失敗した全シャードの status/rows/message をエラーログに記録**します
  （メッセージを持つシャードだけではなく）― "one or more shards failed" が常に診断可能になります
  （以前はメッセージなしで失敗したシャードは原因が残りませんでした）。

## v0.1.118

### Fixed

- **`measure_performance` ハーネスが、失敗した実行でテーブル/シャード/バッチ単位のエラー
  レコードをダンプするようになりました。** シャード分割されたテーブルは、いずれかのシャードが
  失敗すると `FAILED` になりますが、シャードの実際の理由はエラーログにのみ記録され、perf 実行は
  "one or more shards failed" とだけ出力して原因がありませんでした。今は `FAILURE REASON` と
  ともに各 `DATA ERRORS` 項目（テーブル/チャンク・コード・メッセージ）を出力し、大きな単一
  テーブルロードの終盤の単一シャード失敗まで、ログだけで診断できます。

## v0.1.117

### Fixed

- **DSQL の「クラスターあたりスキーマ 10 個」制限が、実用的なエラーとして表示されるようになりました。**
  ターゲットクラスターが既に 10 個の上限に達している場合、マイグレーション用スキーマの
  `CREATE SCHEMA` が `program_limit_exceeded`（SQLSTATE 54000、"more than 10 schemas not
  allowed"）で失敗します ― `IF NOT EXISTS` があっても、DSQL は存在チェックより先に上限を
  チェックするためです。これはハード制限（再試行しても解消しない）なので、即座に明確な
  メッセージへ翻訳し、未使用スキーマの削除（`DROP SCHEMA ... CASCADE`）または別クラスターの
  使用を案内します（不透明なドライバエラーの代わりに）。OCC/一時エラーの再試行経路には
  意図的に載せていません。
- **`measure_performance` ハーネスがジョブの失敗理由を出力します。** `run_full_load` の外へ
  伝播した失敗（例：上記の pre-pass スキーマ/DDL エラー ― テーブルワーカーが動く前）は
  JobManager が捕捉した例外としてのみ保持され、実行は `status=FAILED` で全テーブル `PENDING`・
  理由なしと表示されていました。今は `FAILURE REASON: <例外>` を残し、失敗した perf 実行を
  ログだけで診断できます。

## v0.1.116

### Fixed

- **すべての replace テーブルを、並列データロード開始前に一度、順次 DROP+recreate** するように
  変更し、最大並列時のスタートアップ DDL ストームを解消しました。従来は各テーブルワーカーが自身の
  プロセス内でターゲットを recreate していたため、高い table-parallelism では全ワーカーが同時に
  共有スキーマカタログへ `CREATE SCHEMA`/`DROP`/`CREATE` を発行していました。DSQL はトランザクション
  あたり 1 つの DDL を楽観的並行性で処理するため、この同時カタログ書き込みが OC001
  (`SQLSTATE 40001`、"schema has been updated by another transaction")で競合し、DDL 再試行の予算を
  使い切って 1 行もロードする前にテーブルを失敗させることがありました。メタデータのみの
  DROP+recreate を既存の pre-pass で(シャード分割済みだけでなく)**すべて**の replace テーブルに
  対して実行し、ワーカーは既に空のターゲットへ DDL を再実行せずにロードします(ロード後の
  `CREATE INDEX ASYNC` DDL は適用済みの変換から導出)。最大並列の Full Load がカタログを競合させず
  決定的に開始します。

## v0.1.115

### Fixed

- **テーブルごとの DROP+recreate 接続が、一時的な接続失敗時に再試行されるようになりました。**
  接続ストームでテーブルが失敗する最後のギャップを塞ぎます。最大並列の Full Load
  (table-parallelism 16、テーブル 20 個)では、キューで待機する 4 テーブルは先頭 16 個が
  完了して初めて開始しますが、その 16 個はほぼ同時に終わるため、4 個が一斉に新しい DSQL
  接続を開き、DSQL の毎秒約 100 新規接続の上限を超えます。`recreate_table`(および
  `schema_applier` の他の DDL 接続経路)はこの接続を**いかなる再試行でも包まずに**開いて
  いたため、発生した `ConnectionTimeout: connection timeout expired` が**バッチが 1 つも
  実行される前に 0 行でテーブル全体を失敗**させていました(OCC 再試行も give-up ログも
  なし — 以前の修正が強化したバッチループの外側での失敗)。接続の open を、バッチローダの
  プールが既に使うのと同じ一時的接続再試行で包み、ストームを乗り切ります。
- 一時的接続の分類器を `core/target_connection.py`(`is_transient_connection_error`)へ移動し、
  **すべて**の DSQL 接続/実行経路が単一の定義を共有します(バッチローダのプール lease と
  DDL 接続の両方)。`batched_import` には後方互換のエイリアスを残しています。

## v0.1.114

### Changed

- **OCC/接続リトライループがリトライと give-up をログ出力する**ようになり、バッチ
  失敗をタイミング推論ではなくログで直接診断できます。`with_occ_retry` は無音でしたが、
  各リトライを DEBUG(attempt N/max、エラー型 + SQLSTATE、バックオフ遅延)で、予算
  枯渇時に WARNING(**リトライ回数、総経過時間、最後のエラー + SQLSTATE**)で記録します。
  この WARNING が *「リトライ予算が小さすぎた」* vs *「一時的ストームが予算より長かった」*
  vs *「リトライ不可のエラーだった」* を区別する直接的証拠です — 例:
  `occ-retry gave up after 30 attempts over 131.4s; last=ConnectionTimeout
  sqlstate=None`。純粋に追加のログであり、リトライ動作自体は変更なし。

## v0.1.113

### Changed

- **Full Load のバッチごとのリトライ予算をより忍耐強く(10 → 20)し、オペレーターが
  調整可能にしました** — バッチがより長い一時的な DSQL 接続ストームを乗り切り、
  テーブル失敗にならないように。この予算(`occ_max_attempts`)は OCC(`40001`)競合と
  v0.1.110/112 で追加した一時的接続リトライで共有されます。高並列度でのロード遷移時
  (多数のテーブルが同時に完了 → 再接続のバースト)にストームが従来の 10 回(~20秒)
  予算を超えて枯渇すると、エラーが正しくリトライ対象に分類されていてもテーブルが
  `ConnectionTimeout` で失敗しました。デフォルトを 20(指数バックオフで ~70 秒の
  リトライ)に引き上げ — 大規模ロードは数時間実行され、こうしたブリップに必ず遭遇
  します — `DSQL_MIGRATOR_FULL_LOAD_OCC_MAX_ATTEMPTS`(1–100)として公開しました。
  各リトライは依然として新しい接続で冪等バッチを再実行するため、忍耐が増すだけで
  重複は発生しません。

## v0.1.112

### Fixed

- **Full Load が、既知のメッセージシグネチャだけでなく SQLSTATE の無い接続エラーを
  すべてリトライするようになりました。** v0.1.110 で SQLSTATE の無い接続ドロップを
  リトライするようにしましたが、libpq/OpenSSL のメッセージ部分文字列リストで照合して
  いました。高並列の接続ストーム(多数のテーブルが同時に完了し数百の同時接続)では
  DSQL はドロップを様々な形で返します — "SSL error: unexpected eof"、"Network is
  unreachable"、そして **"connection timeout expired"** — リストに無いメッセージは
  恒久的失敗としてすり抜けていました(512 接続の 1TB 実行が `connection timeout
  expired` でテーブルを失った)。分類器は **`sqlstate=None` の psycopg
  `OperationalError`/`InterfaceError` をすべて**一時的な接続エラーとして扱うように
  なり(実データ/制約エラーは常に SQLSTATE を持つ)、例外の型でゲートするため、ツール
  自身の SQLSTATE 無し構造エラーは引き続きリトライしません。メッセージシグネチャ
  リストは型情報が失われたラップ済みエラー用のフォールバックとしてのみ残します。

## v0.1.111

### Fixed

- **DSQL 接続を IPv4 に固定し、IPv4 専用ネットワークで再接続がエンドポイントの到達
  不能な IPv6 アドレスで失敗しないようにしました。** Aurora DSQL のエンドポイントは
  デュアルスタック(A + AAAA レコード)です。IPv4 専用 VPC(例: IPv6 egress の無い
  ECS タスク)では、libpq が再接続を IPv6(AAAA)アドレスに向けると *"connection to
  server at … failed: Network is unreachable"* で失敗します。通常は表面化しませんが、
  一時的な DSQL イベント(例: 瞬間的な `XX000 server unavailable`)で再接続が一斉に
  発生すると、IPv4 は問題なく到達可能でも IPv6 の試行が実行中の Full Load を失敗させ
  ます(実測: in-VPC の 1TB ロードが DSQL ブリップ直後に IPv6 `Network is
  unreachable` でテーブルを失った)。`DsqlConnector.connect` がエンドポイントの IPv4
  アドレスを解決し `hostaddr` として渡す(DNS 名は TLS SNI / 証明書検証のため `host`
  に維持)ようになり、すべての接続・再接続が到達可能なアドレスファミリーに留まります。
  IPv4 が無い場合は従来の host ベース解決にフォールバック(IPv6 専用環境は影響なし)。
  Full Load・Validation・プローブなどすべての DSQL 接続に適用されます。

## v0.1.110

### Fixed

- **Full Load が、SQLSTATE を伴わないクエリ実行中の接続ドロップ(TLS 切断など)で
  テーブル全体を失敗させず復旧するようになりました。** バッチローダーは一時的な接続
  ドロップを新しい接続で冪等バッチを再実行してリトライする設計ですが、
  `_is_transient_connection_error` はサーバーが報告した **SQLSTATE クラス `08`** の
  ドロップしか認識していませんでした。TLS ソケットがクエリ実行中に切断されると
  サーバーはエラーコードを送れず、psycopg は `sqlstate=None` の `OperationalError` と
  *"SSL error: unexpected eof while reading"* / *"server closed the connection
  unexpectedly"* のようなメッセージのみを投げます。これらが**恒久的エラーと誤分類**
  され → リトライされず → バッチ(およびテーブル全体)が失敗していました。特に高い
  書き込み並列度で顕著(同時接続が多いほど DSQL がピーク時に一部接続を切断):
  in-VPC の 1TB ロードを `table_parallelism=16 × batch_parallelism=32`(512 接続)で
  実行したところ、完了間際に 16/20 テーブルが `SSL error: unexpected eof` で失われ
  ました。分類器が **SQLSTATE の無い接続喪失エラー**(libpq/OpenSSL のドロップ
  シグネチャで一致)も一時的として扱い、再接続・リトライするようになりました — CDC
  sink の一時的再接続に対応する Full Load 版です。SQLSTATE を持つ実データ/制約
  エラーや、接続ドロップでない SQLSTATE 無し構造エラーは影響なし(引き続き表面化し、
  無限リトライしません)。

## v0.1.109

### Changed

- **CDC のテーブル別ステータスの「How to read this table」を格段にスキャンしやすくし、
  分かりにくい列はその場で自己説明するようにしました。** 従来の凡例は小さなグレーの
  箇条書きの塊で、列名が説明文の中に埋もれ、consistency の色は文字でしか説明されて
  いませんでした。今回、薄いボーダーのパネルの**定義行(definition rows)**になり、各
  用語がテーブルヘッダーと一致するため対応が一目で分かります。また Consistency の項目は
  色を文字で書く代わりに、テーブルセルと**同じ色の実際のバッジチップ**(`consistent` /
  `replicating…` / `rows missing` / `data quarantined`)をそのまま表示します。さらに、
  意味が自明でない 3 つの列ヘッダー(**Net rows since Full Load**、**Stream lag**、
  **Consistency**)に一行説明の **ⓘ ツールチップ**を追加し、ヘルプを視線のある場所に
  置きました。凡例レイアウト用の再利用コンポーネント `definition_row` をデザイン
  システム(単一の情報源)に追加しました。

## v0.1.108

### Fixed

- **負荷が少数のテーブルに集中する(skewed)CDC ワークロードで、ホットテーブルが
  単一の sink タスクに直列化される問題を修正 — Kafka トピックのパーティションを
  テーブルサイズに比例して割り当てます。** 従来のスケーリング既定値はパーティションを
  均等に分散しており、これは書き込み負荷がテーブル間で均等だと仮定します。テーブル数が
  多い(sink 並列度の上限以上)と**トピックあたり 1 パーティション**に縮退し、1
  パーティションのトピックは最大 1 つの sink タスクしか消費できません。そのため
  少数のホットテーブルが書き込みの大半を担う場合(例: 9 個中 4 個のテーブルだけを
  叩く sysbench)、各ホットテーブルが単一タスクでしか処理されず、残りはアイドルになり
  純粋なスループット損失が生じていました(DSQL はほぼアイドル)。今回、スキャン不要の
  テーブル別行数見積り(Full Load ウォーターマークの値、または Full Load 前に CDC
  インフラをデプロイした場合は `information_schema` からの即時見積り)を読み取り、
  大きいテーブルに Debezium `topic.creation` グループでより多くのパーティションを
  付与します(ホットテーブルは 2 または 4。単一テーブルは同時 DSQL upsert の競合で
  効果が頭打ちになる 4 が上限)。これによりホットテーブルが複数タスクで並列に
  ストリーミングされます。負荷が均等な場合は何もせず(no-op)、サイズシグナルが無い
  場合や `DSQL_MIGRATOR_CDC_TOPIC_PARTITIONS` オーバーライドが設定されている場合は
  従来の均等既定値にフォールバックします。パーティション数はトピック作成時に固定される
  ため CDC インフラのデプロイ時点で決定され、順序には影響しません(Debezium は各
  レコードを主キーでキーイングするため、同じキーは常に同じパーティション)。有効化には
  CDC インフラの再デプロイが必要です(既存トピックのパーティション数は変更不可)。

## v0.1.107

### Changed

- **Evaluation の「Objects by importance」フィルターを、分かりにくい単一コントロール
  から、カテゴリーベースの明確な 2 つのドロップダウンに変更しました。** 以前の
  セグメントコントロールは、派生的な「Needs attention」区分と分類ごとの値を 1 つの
  軸に混在させており曖昧でした（例:「Needs attention」と「Review needed」）。これを
  AWS コンソール風のフィルタードロップダウン 2 つ — **Classification**（Automatic /
  Review needed / Unsupported）と **Estimated manual effort**（Simple / Medium /
  Significant）— に置き換えました。これはサマリーバッジがすでに示している色分け
  カテゴリーと同じです。2 つのフィルターは AND で結合され、いずれかのフィルターが
  有効なときは **Clear filters** リンクが表示されます。ドロップダウンが Cloudscape
  の「filtering」スタイルに一致するよう、再利用可能な `filter_select` / `filter_bar`
  をデザインシステム（単一の情報源）に追加しました。

## v0.1.106

### Fixed

- **MSK Serverless が自動選択されたサブネットのアベイラビリティーゾーンを拒否した
  場合に、CDC インフラのデプロイが自己修復するようになりました。** MSK Serverless
  はリージョン内の一部の AZ のみをサポートし、それを一覧取得する API がありません。
  そのためデプロイが AZ ごとに NAT イグレスのサブネットを 1 つずつ自動選択する際、
  サポートされない AZ（例: `ap-northeast-2d`）のサブネットを選んでしまうことがあり、
  その場合 `MskCluster` が
  `CREATE_FAILED … unsupported availability zones: [ap-northeast-2d]` で失敗し、
  スタック全体がロールバックされます。デプロイヤーはこの特定の失敗を検知して
  スタックイベントから拒否された AZ を解析し、ロールバックされたスタックを削除した
  うえで、その AZ を除外してコネクタサブネットを再選択し、作成を自動的に再試行します
  （無限ループを防ぐため回数制限あり）。サポートされない AZ を除外した結果、NAT
  イグレスの AZ が 2 つ未満になった場合は、繰り返さずに除外された AZ を明示した
  明確なメッセージで停止します。新たな入力は不要で、ユーザーは引き続き VpcId のみを
  指定します。

## v0.1.105

### Added

- **正確な時間ベースの CDC レプリケーションラグ — 不正確な `MAX(pk)`「Stream lag」を置き換え。**
  従来のテーブルごとの「Stream lag (newest)」は両側の `MAX(pk)` を比較していました: PK 単位の数
  (時間ではない)で、insert のみを反映(UPDATE/DELETE の遅延は見えない)し、単一整数 PK でのみ動作
  しました。DSQL シンクが各変更の**ソースコミット時刻**(Debezium `source.ts_ms`)を読み、テーブル
  ごとの **`ReplicationLagMs`** CloudWatch メトリクス = 適用時刻 − ソースコミット時刻(オフセット
  コミット窓ごとの最悪ラグ、ミリ秒)を送信するようになりました。移行モニターの **「Stream lag」**
  列が実際の時間値(「8.5s behind」「2m 10s behind」「caught up」)をライブかつスキャン不要で表示
  します — PK 型に依存せず、最新の insert だけでなく update/delete の遅延も反映します。時間
  メトリクスが利用できない場合(旧プラグイン)やカウント未更新時のみ、従来の `MAX(pk)` リーディング
  エッジチェック(「N behind (PK)」)にフォールバックします。送信は完全に best-effort(レプリケーション
  に影響なし)で、v18 のメトリクス配管/IAM(`cloudwatch:PutMetricData`、`metrics.stack`)を再利用 —
  新規 IAM なし。
- 反映するには、再ビルドされたコネクタプラグイン(`PLUGIN_VERSION` → `v19`)と CDC の再デプロイが
  必要です。それまでは列は `MAX(pk)` フォールバックを使用します。

## v0.1.104

### Fixed

- **Query Playground の「Test on target」が、修飾なしのテーブル名を解決できるようになりました
  （`relation "orders" does not exist` (42P01) の失敗を修正）。** MySQL データベースに対して書かれた
  クエリはテーブル名を修飾なしで使います（`SELECT * FROM orders`）が、移行では各 MySQL データベースを
  同名の PostgreSQL **スキーマ**（`ecommerce_demo`）にマッピングするため、DSQL 上ではテーブルはその
  スキーマに存在します — プローブが動作していたデフォルトの `public` search_path には無いので、修飾なし
  参照はすべて拒否されていました。プローブは `EXPLAIN`／ドライラン の前に `search_path` をソース
  データベースのスキーマ（次に `public`）へ設定するようになり、MySQL の実行コンテキストを再現して、
  変換後のクエリが移行済みテーブルに対して検証されます。ソース接続でデータベースが指定されていない
  場合は影響なし（search_path はそのまま）。

## v0.1.103

### Fixed

- **再実行中に別のステップへ移動して戻ったときに Validation が「In progress」で固まり、「Re-run
  validation」ボタンがロックされる問題を修正。** Re-run をクリックした後、実行中に画面を離れると
  (例: Data Migration ステップへ移動して Stop CDC)、ステップを `DONE` に切り替える poll タイマーが
  ページとともに破棄されます。そのため実行がバックグラウンドで完了した後に Validation へ戻ると、
  ステップは**コンテンツ描画内で** `DONE` に調整されますが、これはワークフローシェル(ステップ
  ヘッダーのバッジ + Re-run ボタン)が既に古い「In progress」状態を描画した後で、シェルは再描画され
  ません。今回、コンテンツ内の調整が永続ステータスを変更するたびに(実行中離脱ケースおよび v0.1.102
  の再接続ケース)、**ワンショットのリフレッシュを予約してシェルを再描画**するようにしました → 完了
  レポートが表示され Re-run ボタンが有効になります。(次の描画は `DONE`/`NOT_STARTED` を見るため
  ループしません。)

## v0.1.102

### Fixed

- **再接続後に Validation が「In progress」で固まり、「Re-run validation」ボタンが永久にロックされる
  問題を修正。** 検証が終わる直前にブラウザが再接続した場合(または実行中にセッションが保存された
  場合)、ステップが `IN_PROGRESS` として復元されると同時に完了レポートも復元されますが、検証ジョブ
  ID は永続化されないため、それを `DONE` に切り替えるライブジョブが存在しません。content 内の `DONE`
  への調整は**遅すぎ**(シェルが既に古い「In progress」バッジ + 無効な Re-run ボタンを描画した後で、
  シェルは再描画されない)、完了レポートが「In progress」ヘッダーの下に表示され Re-run が永久ロックの
  まま残っていました。セッション復元時に、**IN_PROGRESS だが完了レポートがある**場合(レポートの存在は
  実行完了の証拠)、**シェル描画の前に**ステップを `DONE` に調整するようにしました → 完了結果が表示され
  Re-run ボタンが有効になります。実際に実行中のランはレポートを持たない(実行開始時にクリアされる)
  ため、ライブランを隠すことはありません。

## v0.1.101

### Fixed

- **CDC インフラを削除した後、再接続したセッションで古い「Infrastructure deleted」ログに固まらず、
  再び「Deploy CDC infrastructure」アクションが表示されるようになりました。** 再接続時、セッション
  復元が**完了済み**の CDC ライフサイクルジョブのリンクを再適用し(終了した削除のステージログが
  描画され続ける)、テアダウン前の**古いコネクタ名**を復元していた(カードがパイプラインを誤分類)
  ため、再デプロイの導線が出ませんでした。最後の CDC 操作が**テアダウン(`delete`/`stop`)**の場合、
  復元時にその**完了ジョブのリンクと古いコネクタ名の両方をスキップ**するようにし、カードは新しい
  読み取り専用の AWS フェーズプローブで駆動されます: **absent → Deploy CDC infrastructure**、
  **infra → Start CDC**。スタック識別子は引き続き復元され(プローブがどのスタックを見るか分かる)、
  進行中のテアダウンは古いジョブではなくプローブのライブなスタック状態で反映されます。

## v0.1.100

### Added

- **永続的な S3 ジョブストア — 中断された Full Load とテーブルごとの移行モニターが Fargate の
  再デプロイでも失われなくなりました。** JobManager のジョブ状態はタスクの**エフェメラルな
  `/tmp`** の SQLite ファイルにあったため、アプリ再デプロイ(ECS タスク置換)で消えていました:
  中断された Full Load は resume できず、Full Load ジョブに紐づくテーブルごとのモニターが
  **再デプロイ後に空**になっていました(S3 セッションストアは `job_id` のリンクだけを保持し、
  ジョブ本体は保持しない)。新しい `S3JobStore` は各ジョブのスナップショットをツールの**管理型
  プラグインバケット**(セッションストアと同じバケット、自動プロビジョニング — 追加設定なし)の
  `jobs/` プレフィックスに JSON オブジェクトとして保存し、タスク置換をまたいでジョブ/resume 状態が
  残ります。Fargate では `DSQL_MIGRATOR_JOB_STATE_BUCKET` → 管理型バケットに接続; ローカル開発は
  従来の SQLite ストアを維持(どちらも `JobStore` プロトコルを満たすため JobManager は不変)。
- **スケール安全な書き込み(PUT ストームなし)。** Full Load のドレインは progress tick ごとに
  保存しますが、ローカル SQLite では安価でも大きなテーブルでは S3 を氾濫させます。resume には
  chunk/ジョブの**状態遷移だけ**が重要なので(非 `DONE` chunk は丸ごと再実行、サブ chunk の進捗は
  表示専用で中断された chunk は reload 時に `FAILED` に調整)、`S3JobStore` は状態シグネチャが
  変わったときに即 PUT し、純粋な進捗の書き込みは 5 秒あたり最大 1 回に throttle します — 行数に
  関係なく PUT を状態遷移数程度に抑制。best-effort(S3 エラーがライブ移行を壊すことはない)、新規
  IAM なし(タスクロールの既存のバケット `/*` 権限が `jobs/` プレフィックスをカバー)。テンプレート
  +コードのみの変更でコネクタ/プラグインの変更はなし — 次回のアプリ再デプロイで反映。

## v0.1.99

### Fixed

- **テーブルごとの正味行数モニターが、cluster モードだけでなく single-database モードでも
  動作するようになりました。** DSQL シンクは `NetRowsApplied` メトリクスの `Table` ディメンションを
  常に**スキーマ修飾**（`db.table`、例: `ecommerce_demo.orders`）で送信しますが、single-database
  モードではツールがテーブルを**修飾なし**の名前（`orders`）で扱うため、モニターの厳密ディメンション
  CloudWatch 照会が外れ、「Full Load 以降の正味行数」列が静かに `COUNT(*)` ベースの値にフォール
  バックしていました。reader は、当該スタックについてシンクが実際に送信した `Table` ディメンション値を
  `ListMetrics` で発見し、要求されたテーブルを厳密名で、なければ**曖昧でない修飾なし**のテーブル名で
  マッチするようになりました — これにより修飾スキームを仮定せずに cluster（すでに修飾済み）と
  single-database（修飾なし）の両方でスキャン不要の列が動作します。修飾なし名が曖昧な場合（2 つの
  スキーマに同じテーブル名）は、誤った帰属を避けるためスキップします（そのテーブルは COUNT に
  フォールバック）。アプリのタスクロールに `cloudwatch:ListMetrics` を付与します（リソースレベルの
  スコープがないため Resource `*`）。reader + IAM の変更のみでコネクタ／プラグインの変更はありません:
  デプロイするとロールが更新され reader が反映されます — プラグインの再ビルドや CDC の再デプロイは不要。

## v0.1.98

### Added

- **テーブルごとの「Full Load 以降の正味行数」を `COUNT(*)` なしで表示するようになりました —
  ソーススキャンではなくシンクのメトリクスから取得します。** DSQL シンクコネクタがテーブルごとの
  `NetRowsApplied` CloudWatch メトリクス（名前空間 `MysqlDsqlMigrator/CDC`、ディメンション
  `Stack` + `Table`）を送信します。コミットごとに insert − delete を記録するため（insert は +1、
  update は 0、delete は −1）、このメトリクスを合計すると、CDC がストリーミングを開始してから各
  テーブルに適用した正味行数になります。テーブルごとの移行ステータスモニターが既存の約 5 秒間隔の
  CDC ポーリングでこの値を読み取ってそのまま表示するため、「Full Load 以降の正味行数」列はソース／
  ターゲットに対する `COUNT(*)` を一切必要とせず、軽量で（数十億行になりうる）ソースを決してスキャン
  しません。CDC がストリーミング中は、テーブルごとの表もそのポーリング周期で再描画されるようになった
  ため（保存済みメトリクスを読むだけでネットワーク呼び出しなし）、「Refresh source/target counts」を
  クリックしたときにしか更新されなかった以前と異なり、列が**ライブで**更新されます（そのボタンは
  引き続き正確なソース／ターゲットの `COUNT(*)` を実行し、それらの列は従来どおりです）。シンクでの
  メトリクス送信は完全に best-effort であり（メトリクスの失敗がレプリケーションやオフセットコミットに
  影響することはありません）、メトリクスが利用できない場合（旧バージョンのプラグイン、またはシンクが
  まだ送信していない場合）は従来の `ターゲット − Full Load` の値にフォールバックします。この値はライブの
  進捗モニターであり、最終的な整合性判定ではありません: Kafka Connect が適用済みのバッチを再配信すると
  （at-least-once）わずかに過大カウントされる場合があるため、正確なソース対ターゲットの判定は引き続き
  Validation（ステップ 4）です。
- 反映するには、再ビルドされたコネクタプラグイン（`PLUGIN_VERSION` → `v18`）と CDC の再デプロイが
  必要です。それまではモニターは `COUNT(*)` ベースのフォールバックを使用します。テンプレート変更で、
  シンクのコネクタ実行ロールに名前空間条件でスコープした `cloudwatch:PutMetricData` を付与し、アプリの
  タスクロールの `cloudwatch:GetMetricData`（v0.1.97 で追加）がそれを読み戻します。

## v0.1.97

### Fixed

- **ライブ CDC パイプラインヘルスのスループットが実際に表示されるようになりました。** UI は
  change-flow パネルでコネクタの `AWS/KafkaConnect` CloudWatch メトリクス（`SinkRecordSendRate`、
  `SourceRecordPollRate`、running/errored タスク数）を読みますが、アプリのタスクロールに
  `cloudwatch:GetMetricData` が付与されていなかったため、すべての読み取りが `AccessDenied` で失敗し
  best-effort で握り潰され、スループットが空/unknown のままでした。`cloudwatch:GetMetricData`
  （Resource `*` — この API はリソースレベルのスコープ不可）を付与し、実際の send/poll レートが
  表示されるようにしました。**ソーススキャン不要**の軽量な CDC アクティビティ信号であり、次に追加する
  テーブル別 net-rows カスタムメトリクスの読み取り準備も整います。テンプレートの IAM 変更のみ —
  デプロイでロールを更新（イメージの再ビルドは不要）。

## v0.1.96

### Fixed

- **CDC の開始/停止が `kafkaconnect:ListConnectors` の `AccessDeniedException` で失敗しなくなりました。**
  CDC デプロイロールは `ListConnectors` をコネクタ ARN（`connector/mysql-dsql-cdc-*/*`）にスコープして
  いましたが、`ListConnectors` は **アカウントレベル** の list 操作で `.../v1/connectors` に対して認可される
  ため、ARN スコープでは何の権限も付与されていませんでした。デプロイヤーは 2-pass の Start CDC（および
  Stop）中にソース/シンクの状態を読むためコネクタを list しますが、その読み取りが AccessDenied で阻まれ、
  操作がエラー（"could not read … state"）で終了していました。v0.1.86 でコネクタ状態の読み取りが（静かに
  `None` を返す代わりに）例外を投げるようになったことで顕在化しました。`ListConnectors` は独立した文で
  `Resource: "*"` に付与し（タスクロールの discovery 権限と同じ）、他のコネクタ操作は `mysql-dsql-cdc-*`
  ファミリーにスコープしたままにしました。ロール更新のためアプリスタックのデプロイが必要（イメージの再ビルドは不要）。

## v0.1.95

### Fixed

- **スナップショットのシリアライズエラーが UI を壊さないよう S3 セッションストアを強化。**
  `S3SessionStateStore.save()` で `model_dump_json()` のシリアライズが、「呼び出し元に例外を決して
  投げない」ことを保証する `try`/`except` のすぐ外で実行されていたため、(通常は起きないが理論上あり得る)
  シリアライズ失敗がすり抜けて、セッション状態を保存するライブ UI リクエストを壊す可能性がありました。
  シリアライズをガード内に移動し、あらゆる場合にベストエフォート契約を守るようにしました — 通常経路の
  挙動は変わりません。(v0.1.93 変更の自己敵対的レビューで発見。)

## v0.1.94

### Fixed

- **CDC 停止がもう誤った「Stack operation timed out」を報告しません。** Stop CDC は
  `MskBootstrapServers` を空にしてコネクタを削除しますが、以前は in-VPC のオフセット seeder
  Lambda まで削除しており、その Lambda の Hyperplane ENI 回収に約 20〜40 分かかって、コントロール
  プレーンの 10 分の停止待ちを大きく超えていました。その結果、コネクタはすでに削除済み(= CDC は
  実際に停止)なのに停止が失敗と報告され、スタックは数分後に自力で `UPDATE_COMPLETE` に到達して
  いました。cdc-stack テンプレートは新しい `DeploySeederFunction` 条件(seeder キー + ウォーター
  マークのみに依存し、`MskBootstrapServers` とは無関係)により**停止中も seeder Lambda(+ ロール)を
  維持**し、停止時には高速な `OffsetSeedResource` invoker のみを削除します。これにより停止時の
  クリーンアップはコネクタ 2 個 + invoker(いずれも高速)だけになり、タイムアウト内で収束します。
  VPC-Lambda の ENI 撤去はスタック全体の削除時(そちらのタイムアウトは既に許容)にのみ発生します。
  更新後のテンプレートがデプロイされてから — つまり次回の Start CDC から — 有効になります。

## v0.1.93

### Added

- **再デプロイを越えて保持される durable なセッション再開(S3 ベースのセッションストア)。** 再接続した
  ブラウザが、セッションごとのワークベンチ(ワークフロー進捗・Step-1 Evaluation 結果・Schema Conversion
  の選択・CDC 開始点/アタッチしたスタック)を Evaluation の再実行なしに再開します。このスナップショットは
  従来コンテナの**エフェメラル**ディスク上のローカル SQLite ファイルにあったため、Fargate の**タスク置換**
  (あらゆる再デプロイ)で消え、デプロイのたびに Evaluation をやり直す必要がありました。新しい
  `S3SessionStateStore`(既存の `SessionStateStore` プロトコル実装)が、各非機密スナップショットをツール管理の
  プラグインバケット(`mysql-dsql-migrator-plugins-<account>-<region>`、自動プロビジョニング — 新しい
  パラメータや顧客設定は不要)の `sessions/` プレフィックスに書き込むため、再デプロイを越えて保持されます。
  Fargate デプロイでは新しい `DSQL_MIGRATOR_SESSION_STATE_BUCKET`(テンプレートが管理バケットを指定)で
  自動選択され、ローカル開発は SQLite パスのまま。非機密の状態のみ保存(Property 7 — ソース DB パスワードは
  Connect で再入力);永続化はベストエフォート(一時的な S3 エラーはログのみ・UI を壊さない)。タスクロールに
  セッション削除/prune 用の `s3:DeleteObject` を追加。

## v0.1.92

### Fixed

- **既存の CDC パイプラインをアタッチすると、テーブルセットも reconcile され、CDC ステップが
  「テーブル未選択」ではなく実際に稼働中のパイプラインを反映するようになりました。** セッションが
  既存の cdc-stack にアタッチ(「Attach to &lt;stack&gt;」、例: セッションリセット後)した場合や、
  パイプラインがセッション外で開始された場合、セッションには Full Load ウォーターマークもセッション内の
  テーブル選択もないため、パイプラインが実際に複製中でも CDC ステップは
  「Select at least one table before starting CDC」を表示し、空のセットから設定プレビューを作り、
  テーブル別ステータスを表示できませんでした。今後は描画時のスタックプローブがライブスタックの
  `TableIncludeList`(ソースコネクタの `table.include.list` = 各テーブル名)を読み取ってセッションに
  reconcile し、`_cdc_tables_for_config` がそれを(セッション内のウォーターマーク/選択の次の)最終
  フォールバックとして使用します。これにより adopt/セッション外パイプラインもどのテーブルを複製中か
  正確に解決し、「テーブル選択」警告が消え、設定プレビュー・テーブル別ステータスが実態と一致します。
  一方、通常のセッション内 Full Load → Start CDC フローは変わりません。別のスタックを再 adopt すると
  以前の reconcile セットはクリアされ、新しいプローブが再度埋めます。

## v0.1.91

### Fixed

- **CDC「Deploy log」がライフサイクルジョブ実行中に数秒ごとに勝手に閉じる問題を修正。** ライブ
  CDC パネルは新しいデプロイログ行とコネクタ状態をストリーミングするため ~5 秒ごとに再描画され
  ます。「Deploy log」展開パネルの開閉状態がパネル描画関数の**ローカル変数**に保持されていたため、
  全体の再描画のたびに折りたたまれた状態で作り直され、Start/Stop/Deploy を見るために開いたログが
  数秒後に自分で閉じていました。開閉状態を**セッションスコープのマイグレーション状態**に保持する
  ようにし、あらゆるレベルの再描画(内側の refreshable と外側のパネルポーリング)を通じて維持され、
  ユーザーが閉じるまで開いたままになります。

## v0.1.90

### Fixed

- **Schema Conversion ステップの「CDC 実行中のためスキーマを適用できない」ブロックが、行き止まり
  ではなく実行可能な案内になりました。** CDC パイプラインがすでにターゲットへストリーミングして
  いる場合、スキーマ変換の適用は(正しく)ブロックされます — シンクがそれらのテーブルへ書き込んで
  おり、DDL は複製されないため、REPLACE はそれらを drop・破損させる恐れがあるからです。以前は
  この案内が Apply クリック時に一瞬表示されるトーストだけで「まず CDC を停止せよ」と伝えるのみ
  でしたが、CDC を停止できる唯一の場所である Data Migration は Schema Conversion を前提条件と
  してロックされているため、その画面から先へ進む手段がありませんでした。今後 Schema Conversion
  は、CDC が稼働中のときステップ上部に**常時表示の警告通知**を出します — ターゲットスキーマは
  (CDC がストリーミング中なので)**すでに適用済み**であることを説明し、安全な唯一の経路である
  **「Skip conversion & continue to Data Migration」**(スキーマ変換をスキップして Data
  Migration へ進む)を提示します。このボタンは前進すると同時に Data Migration のロックを解除し、
  スキーマを本当に変更する必要がある場合はそこで CDC を停止できます。Apply 時のトーストも同じ
  実行可能な案内(続行するには Skip、スキーマを変えるには Data Migration で CDC 停止)を含むよう
  になりました。

## v0.1.89

### Fixed

- **「既存の CDC インフラにアタッチ」バナーが、実際に CDC を選ぶ Migration Plan ステップにも表示される
  ようになった。** v0.1.88 でバナーを追加したが、**Data Migration ステップのマイグレーションタイプ
  セレクタにのみ**あった。**Migration Plan** ステップは別画面(「CDC を含める? — はい、同期を保つ」を
  答える)で、そこではバナーが出ず、keep-in-sync を選んでも既存パイプラインがあるのに依然として
  「CDC インフラをデプロイ」フロー(および「already exists」エラー)に落ちていた。現在は Migration Plan
  の CDC インフラセクションが、別のスタック名で既存の `mysql-dsql-cdc-*` パイプラインを検出すると
  **「Attach to &lt;スタック&gt;」**バナーを表示する(そのステップで既に走る phase probe が検出結果も
  埋める)。そこでアタッチするとセッションがそのスタックを対象にし、次の probe がデプロイ済みと認識して
  「CDC infrastructure ready」を表示する。Data Migration 側の表示も維持される。

## v0.1.88

### Added

- **既存の CDC インフラを、CDC ステップの奥ではなく Migration Plan の段階で提示するようになった。**
  前リリースでアカウント全体の CDC 検出と「既存にアタッチ」の選択を追加したが、その導線は**アクティブな
  CDC サブステップ内でのみ**描画され、セッションリセット後はそこに到達しづらかった(先行ステップを先に
  通過する必要がある)。現在は、**プランに CDC が含まれた瞬間**に、マイグレーションタイプ選択の隣へ
  バナーが表示され、既存の `mysql-dsql-cdc-*` パイプラインを名前とともに **「Attach to &lt;スタック&gt;」**
  アクションで示す。CDC サブステップまで行って重複デプロイのリスクに直面することなく、その場でアタッチ
  できる。検出はプラン時点で既に走っており(プランに CDC が含まれるかでゲート)、本変更はその結果を
  ユーザーのいる場所に出すだけ。アタッチは read/attach-only で、意図的な2つ目のパイプライン(別のスタック
  名サフィックス)のデプロイは引き続き CDC ステップから可能 — つまり選択であり、ハードブロックではない。

## v0.1.87

### Added

- **CDC 画面が既存の CDC インフラを検出して「アタッチ」を提案するようになった — やみくもに再デプロイ
  しない。** ツールはマイグレーションが使う CDC スタック名をセッション状態にのみ保持しており、単一
  タスクのアプリ再起動(ECS/Fargate のタスク置き換え)でそれが失われると、再接続したセッションは
  **別名で既に CDC が稼働していても**デフォルトの「CDC インフラをデプロイ」フローに落ち、2つ目の
  (課金される)Amazon MSK クラスタを作るリスクがあった。CDC ステップはアカウント内の
  `mysql-dsql-cdc-*` スタックを走査し、セッションが対象としていないスタックがあれば主アクション
  **「&lt;スタック&gt;にアタッチ」**として提示する(新規デプロイは expansion 内に控えめに)。
  アタッチするとパイプラインの**ライブ状態を AWS から再導出**(running/provisioning/infra)するため、
  稼働中ならそのまま監視ビューに着地する。スタックやコネクタを一切変更せず、最初からやり直すには
  **Stop CDC**(コネクタのみ削除・MSK は維持)または **Delete CDC infrastructure** の明示的な経路を使う。
  アカウント範囲の走査には CDC デプロイロールに `cloudformation:ListStacks` が必要(アプリスタックに
  追加)。走査はベストエフォートで、権限が無ければ何も表示しないだけ。

## v0.1.86

### Fixed

- **コネクタの状態を読めないときに CDC が黙って停止せず、原因を表面化するようになった。** CDC 開始時、
  ツールはソースコネクタが `RUNNING` になるのを待ってからシンクコネクタを要求する。その待機がコネクタ
  状態を読むヘルパーで**あらゆるエラー**(認証情報の失効、スロットリング、一時的なネットワーク障害)を
  `None` に握りつぶしていた。これは「まだ作成中」と区別できないため、読み取り失敗時に「creating…」を
  延々とログするだけで、シンクは要求されず、エラーも表示されなかった(デプロイが停止したように見える)。
  復旧にはアプリのタスク再起動が必要で、Fargate ではこれが進行中のセッションを消去し、全ワークフロー
  ステップをやり直す羽目になった。現在は状態読み取りのエラーが**伝播**し、`RUNNING` 待機は一時的な
  読み取り失敗を数回だけ許容してから**実際の原因とともに失敗**し、回復不能な認証/認可エラーには
  「Start CDC を再試行」のヒントとともに**即座に失敗**する。コネクタが本当に存在しない場合は引き続き
  `None` として読まれる(変更なし)ため、通常のプロビジョニング中ポーリングには影響しない。

## v0.1.85

### Fixed

- **CDC のデプロイが失敗: CDC デプロイ用ロールに CloudWatch アラーム権限が欠けていた。** v0.1.84 で
  CDC スタックにコネクタごとの CloudWatch アラーム(`ErroredTaskCount`)を追加したが、アプリの
  `cdc-deploy` ロールに `cloudwatch:PutMetricAlarm` / `DeleteAlarms` / `DescribeAlarms` を付与して
  いなかった。そのため CDC 開始時にアラーム作成で `AccessDenied` となって失敗し、CDC スタックが
  ロールバック(ロールバックも `cloudwatch:DeleteAlarms` で失敗)して、コネクタが1つも作成されなかった。
  ロールは CDC スタック系列のアラーム ARN にスコープされたアラーム権限を持つようになった。**app-stack を
  再デプロイして権限を反映してから CDC 開始を再試行**すればよい(新しいイメージのビルドは不要 — IAM のみの
  テンプレート変更)。

## v0.1.84

### Fixed

- **CDC シンクが一時的な DSQL 接続エラーで停止せず自己回復(コネクタ再ビルド、`PLUGIN_VERSION` v17)。**
  一時的な失敗(OCC 再試行予算の枯渇、または DSQL の1時間アイドルクローズ・IAM トークン失効・MSK
  Connect ワーカー再生成による接続切断)の際、シンクは通常の `ConnectException` を再スローしていたが、
  Kafka Connect の `WorkerSinkTask` はこれを**致命的**とみなしてタスクを停止し、オフセットは前進せず、
  人手でコネクタを再起動するまで CDC が停止していた。これらの一時的ケースでは `RetriableException` を
  スローするようになり、`WorkerSinkTask` がそれを捕捉して同じバッチを再配信(一時停止して再試行)する
  ため、再接続を経てパイプラインが自己回復する。適用は冪等なので同じオフセットの再生は安全。一時/恒久の
  分類は変更なく、本物の poison 行は引き続き DLQ に送られる。
- **低トラフィックなソースでの gapless 再開: Debezium ソースコネクタに `heartbeat.interval.ms` を追加。**
  Debezium はレコードを送出したときのみコミット済み binlog オフセットを前進させる。キャプチャ対象テーブルが
  アイドルで他テーブルが binlog を更新している場合、コミット済みオフセットがライブ binlog ヘッドから遅れ、
  その後ソース binlog 保持期間がその位置を越えて削除(purge)すると、再起動時に再開できなくなる(ギャップ
  → 強制的な再 Full Load)。定期的なハートビートがオフセットを前進させ続ける。`heartbeat.action.query`
  は意図的に設定しない — 読み取り専用ソースへの書き込みになるため。MySQL ではハートビートレコードの送出で
  十分である。

### Added

- **CloudWatch アラームで失敗した CDC コネクタを自動検知。** 各コネクタ(Debezium ソース、DSQL シンク)に
  `AWS/KafkaConnect` の `ErroredTaskCount` メトリクスに対するアラームを追加し、人がコンソールを見て
  いなくても errored タスクが可視化される — 従来は復旧が完全に誰かが FAILED コネクタに気づくことに依存し、
  その空白がソース binlog 保持期間を超える可能性があった。アラームは常に作成される(CloudWatch で確認可能)。
  新しい任意パラメータ `AlarmNotificationTopicArn` に SNS トピック ARN を指定すると通知も受け取れる。デプロイに
  SNS の配線は不要(デフォルトは空)。

## v0.1.83

### Fixed

- **米国以外のリージョンでも AI アシストが動作: デフォルトの Bedrock モデルをリージョン非依存の
  `global.*` プロファイルに変更。** コードレベルのデフォルトモデル id が
  `us.anthropic.claude-sonnet-4-6`(米国ジオ限定のクロスリージョン推論プロファイル)で、非米国
  リージョンからは `InvokeModel` が拒否していた。例えば ap-northeast-2(ソウル)にデプロイして
  AI アシストを有効化し、モデル id を空のままにする(自然な経路)と失敗していた。デフォルトは
  `global.anthropic.claude-sonnet-4-6`(全ての商用リージョンから呼び出し可能)になり、
  CloudFormation テンプレートの推奨と一致する。`BEDROCK_MODEL_ID` で上書き可能。(リージョン
  移植性監査で発見 — デプロイテンプレート・リージョン解析・STS/トークンリージョン・S3
  エンドポイント/LocationConstraint は既にリージョン正常で、このコードデフォルトのみ米国固定だった。)

## v0.1.82

### Fixed

- **AI アシスト: 期限切れ/無効な AWS 認証情報が実行可能なメッセージを返すようになった。**
  セッション期限切れや署名エラー(`ExpiredTokenException`、`InvalidSignatureException`、
  `InvalidClientTokenId` など)が汎用的な「unavailable」/「unknown」に誤分類され、再認証のヒントも
  なく「AI なしで続行」とだけ案内していた。これらは提案経路と「Verify AI access」経路の両方で
  `ACCESS_DENIED` に分類され、両メッセージとも認証情報/セッション期限切れ時は再認証するよう案内する
  ようになった。
- **クラスタ全体のスキーマ調査: クロススキーマ外部キーの参照先がスキーマ修飾されるようになった。**
  クラスタ全体(複数スキーマ)を調査する際、テーブル名は `schema.table` に修飾されるのに外部キーの
  参照テーブルは未修飾のままで、後続の孤児チェック/DDL クエリが親を search_path(または別スキーマの
  同名テーブル)で誤って解決していた。FK の参照先は FK 自身の `referred_schema`(同一スキーマ FK は
  調査中のスキーマ)で修飾され、テーブル名の修飾方法と一致するようになった。

### Changed

- **AI アシストの堅牢化。** Bedrock クライアントに接続/読み取りタイムアウト(10秒/60秒)を設定し、
  接続がハングしても「AI is writing…」/「Verifying…」状態が無限に回り続けないようにした(停止した
  ソケットは分類されたネットワーク/タイムアウトエラーとして表面化)。「Verify AI access」は
  クライアント*構築*中のエラー(例: リージョン解決不可)も捕捉し、例外を UI に流さず実行可能な結果
  として報告する。接続画面の常設 AI ステータス行は、灰色のプレーンテキストではなくデザインシステムの
  パレットで深刻度を示す。
- **ソース概要: リーダーではなく Aurora ライターのインスタンスクラスを表示。** Aurora クラスタ
  エンドポイントのソースメタデータ取得が、任意のメンバーではなく `DescribeDBClusters`
  (`IsClusterWriter`)でライターを解決するようにし、ライター/リーダーのサイズが非対称な構成で
  ソース容量を誤表示しないようにした(ベストエフォート。失敗時は先頭メンバーにフォールバック)。
- **スキーマ適用: `CREATE SCHEMA` が重複レースを self-heal。** スキーマ作成時の `42P07` を
  テーブル/ビュー/インデックス経路と同様に `CREATED`(スキーマは存在)として吸収し、誤った `FAILED`
  ではなく収束するようにした。

## v0.1.81

### Fixed

- **Evaluation: `TINYINT(1)`・`BIT(n)`・`YEAR` が「完全に自動互換」と報告されなくなった。**
  互換性アセッサにこの3つの型のルールがなく、これらの列だけを持つテーブルが `AUTO`/`COMPATIBLE`
  (リスクゼロ)に分類されていた — スキーマコンバータは3つとも意味の変わる*別の* DSQL 型
  (`MANUAL`)にマッピングし、特に `TINYINT(1)` の値が `{0,1}` 以外だと Full Load が中断されるにも
  かかわらず。つまり Evaluation がロードで失敗しうるテーブルを「完全互換・リスクゼロ」と表示し、
  アセッサ自身の「暗黙に互換扱いしない」保証と矛盾していた。新しい `TINYINT_BOOLEAN`/`BIT_TYPE`/
  `YEAR_TYPE` ルールが、コンバータの分類に合わせて各々を具体的なリスクとともに `MANUAL` として
  表面化する。

### Changed

- **Evaluation: 空間(spatial)列が `UNSUPPORTED` ではなく `MANUAL` に分類される。** 空間型
  (`GEOMETRY`、`POINT`、`POLYGON` など)は「型を置換または列を再設計」という推奨とともに
  `UNSUPPORTED` に分類され、テーブルがブロックされたように見えていた。しかしコンバータは既に各空間列を
  `bytea` に自動置換(生の WKB バイトを Full Load・CDC 全体で保持)するため、テーブルは移行できる。
  新しい `SPATIAL_TYPE` ルールがこれを `MANUAL`(生の `bytea` で十分か確認。空間演算子/インデックスは
  失われる)に再分類し、既に移行できるテーブルの再設計へユーザーを誘導しないようにした。

## v0.1.80

### Changed

- **UI: ステータス表示をアドホックなグリフ/色ではなくデザインシステムのパレットで統一。**
  Data Migration・Evaluation 画面全体のデザインシステム統一パス:
  - Full Load の「CDC ストリーミング中」警告カードと CDC 整合性 / ストリーム遅延カラムから、
    リテラルの `✓`/`✗`/`⚠` グリフを削除(該当グリフを持たないフォントで豆腐(tofu)ボックスに
    化けるリスク)。深刻度は既存の色付き通知ボックス / ステータスバッジが伝え、ヘルステーブルの
    凡例はグリフではなく色付きバッジを説明する文言に変更。
  - ビジー状態のボタン(Fetch current position、Start CDC、Apply to target)は、デザイン
    システムが禁止する Quasar の `loading` prop ではなく、ボタンの無効化 + ラベル差し替え
    (例:「Applying…」)で進行状態を示すようにした。
  - 警告/破壊的な合図は orange ではなくデザインシステムの amber を使用(Stop CDC ボタン、
    スコアゲージ、労力/競合バッジ)。
  - 描画されないデッドコードの `_format_complete_cell` ヘルパーを削除。

## v0.1.79

### Fixed

- **アプリシェル: ステップ描画のクラッシュが青い info ではなく赤い error 通知で表示される
  ようになった。** トップレベルの「ステップを表示できません」フォールバックが
  `render_notice(tone="negative")` を呼んでいたが、`negative` は定義済みの通知トーンでは
  ないため、実際にはアプリ内で最も警戒すべき状態(未処理の描画例外)であるにもかかわらず、
  静かに穏やかな青い `info` スタイルにフォールバックしていた。深刻度に合わせて
  `tone="error"`(赤)を使用するようになった。

### Housekeeping

- オープンソース公開のための衛生対応: 内部セッションのハンドオフノートと、発表資料内の
  内部作成者/リポジトリ識別子を削除し、コネクタのソース・CloudFormation テンプレート・
  CDC read-model 内の内部(未公開)設計/仕様ドキュメントへのダングリング参照をインライン
  要約に置き換えた。`CONTRIBUTING.md`、`CODE_OF_CONDUCT.md`、`SECURITY.md` を追加した。

## v0.1.78

### Fixed

- **スキーマ変換: `DOUBLE(M,D)` が有効な DSQL DDL を生成するようになった。** MySQL の
  `DOUBLE(M,D)` カラム(例: `DOUBLE(10,2)`)が型マッパーをすり抜けていた(sqlglot はこれを
  `DOUBLE` 種別としてパースするが、`UDOUBLE`/`FLOAT` の特別扱いはいずれも見逃す)。その結果、
  2 引数の `FLOAT(10, 2)` としてレンダリングされた。PostgreSQL/DSQL の `double precision` は
  引数を取らないため、これは構文エラーとなり、適用時にテーブル**全体**の `CREATE TABLE` を
  失敗させた。`DOUBLE(M,D)` は(表示用の `(M,D)` 指定はストレージ上の意味を持たないため)既存の
  `FLOAT(M,D) -> real` と同様に、単純な `double precision` にマッピングされるようになった。
- **検証: 大きな `BIGINT UNSIGNED` / `DECIMAL` 値が誤ったチェックサム不一致を生じなくなった。**
  PostgreSQL 側の `to_char` 数値マスクは整数桁を 18 桁分しか用意していなかったが、MySQL 側は
  `CAST(... AS DECIMAL(65, scale))` でレンダリングし、`BIGINT UNSIGNED` は `numeric(20, 0)`
  として格納される。約 10^18 以上の整数(例: `18446744073709551615`)はマスクを溢れ、`to_char`
  が桁の代わりにオーバーフロー表示(`####...`)を出力したため、バイト単位で同一の値が
  **チェックサム不一致**として報告され、誤ってカットオーバーをブロックしうる状態だった。マスクは
  `DECIMAL(65,0)` の全 65 桁の整数範囲をカバーするようになった。

## v0.1.77

### Fixed

- **CDC がソースの再起動を手動介入なしで乗り切る。** ソースの RDS/Aurora インスタンスが再起動すると
  (メンテナンスパッチ、フェイルオーバー、インスタンスクラス変更)、Debezium ソースコネクタが retriable な
  binlog エラーに遭遇して 1 回再起動し、その再起動が "Error reading MySQL variables: Communications link
  failure"(ソースがまだ起動中)で失敗するが、`errors.retry.timeout` が既定値 `0`(再試行なし)のため
  Kafka Connect が **タスクを永久に停止**("will not recover until manually restarted")させていました —
  サイレントストール(`SourceRecordWriteRate=0`)で、Stop/Start でしか回復できませんでした。ソースコネクタも
  シンクと同様に `errors.retry.timeout=600000`(10 分)+ `errors.retry.delay.max.ms=60000` を設定し、
  再起動ウィンドウの間ずっと再試行し、ソースが復帰するとコミット済み binlog オフセットから gapless に再開します
  (人手不要)。2026-07-08 のソース 2→8 vCPU スケールアップ再起動で観測・修正。

### Changed

- **CDC: シンクの MCU をソースと分離して個別に指定 (`SinkMcuCount`)。** 行ごとの往復が除去された後、
  シンクは CPU バウンドになり(プラグイン v16: 4 MCU で CPU ~80% / ~21,000 rows/s)、一方シングルタスクの
  ソースは CPU に余裕があります。新しい `SinkMcuCount` CFn パラメータ(既定 4)でシンクを独立してスケール
  でき、`ConnectorMcuCount` はソースのみに適用されるようになりました。測定: シンク 4→8 MCU でスループット
  ~21,000 → ~26,200 rows/s、CPU 80% → ~34%。

## v0.1.76

### Changed

- **CDC シンク: パラメータメタデータをステートメントごとに 1 回のみ取得 (プラグイン `v16`) —
  シンクスループット約 9.7 倍。** `bind()` がすべての変更イベントで `getParameterMetaData()` を
  呼び出しており、pgjdbc ではこれがサーバー側の Parse/Describe 往復であるため、シンクは**適用行ごとに
  読み取り専用トランザクションを 1 つ**発行していました — DSQL の `ReadOnlyTransactions` メトリクスが
  ~115,000/分（書き込みレートの約 60 倍）である一方、`OccConflicts` は一貫して 0 であることで確認。
  つまり真の上限はサーバー側の書き込み競合ではなく、この隠れた往復であり、v13/v15 のバッチ化の利得の
  大半を打ち消していました。メタデータは同一 SQL ならすべての行で同一なので、prepared statement ごとに
  1 回だけ取得して `bind()` に渡すようにしました。測定 DSQL 適用レートは ~1,925 → **~18,672 rows/s**
  (8 パーティション/タスク) に上昇。読み取り専用トランザクションは約 150 倍減少、シンク CPU は
  10% → ~65%。シンク JAR の変更のみ (`PLUGIN_VERSION` → `v16`)。

## v0.1.75

### Changed

- **CDC シンク: マルチ行 INSERT リライト (プラグイン `v15`) — シンクスループット +30%。** シンクの
  JDBC URL で pgjdbc `reWriteBatchedInserts=true` を有効化し、単一行 `INSERT` のバッチを 1 つの
  マルチ行 `INSERT ... VALUES (..),(..) ON CONFLICT ..` 文にまとめます — N 回の execute 往復が
  1 回に。DSQL はレイテンシバウンドなので、これにより測定シンクスループットが ~1,500 → ~1,925 rows/s
  (8 パーティション/タスク) に向上し、DSQL 適用レートでクロスチェックしました。リライトを安全にする
  ため、`applyChunkBatched` はまず各同一 SQL ランをプライマリキーごとの最終行に dedup します
  (last-write-wins — 冪等・順序保持)。これがないと、リライトされたマルチ行 `ON CONFLICT` が重複する
  競合キーを拒否します ("cannot affect row a second time")。シンク JAR の変更のみ
  (`PLUGIN_VERSION` → `v15`)。

## v0.1.74

### Changed

- **CDC コネクタのスケーリングをハードコードではなく推論。** ツールはテーブルごとのトピックパーティション数、
  シンク `tasks.max`、MSK Connect MCU 数を、キャプチャ対象テーブル数から計算し
  (`compute_cdc_scaling_defaults`)、cdc-stack 作成時に渡します。総シンク並列度 (`パーティション × テーブル`)
  が上限 8 に達する最小のトピックあたりパーティション数を選びます — 例: テーブル 1 個 → パーティション 8、
  4 個 → 各 2、≥8 個 → 各 1 — シンクが DSQL 書き込みレイテンシバウンドで、その点を超えるとサブリニアにしか
  増えないためです。パーティション数は不可逆 (トピックのパーティションは増やすことのみ可能) なので作成時に
  設定します。以前は `topic.creation.default.partitions` が `4` にハードコードされていましたが、現在は
  `TopicDefaultPartitions` CFn パラメータです。上級者は `DSQL_MIGRATOR_CDC_TOPIC_PARTITIONS`、
  `DSQL_MIGRATOR_CDC_SINK_TASKS_MAX`、`DSQL_MIGRATOR_CDC_MCU_COUNT` で推論を上書きできます。
  マニュアル §7.2 (CDC) にモデルを文書化。

## v0.1.73

### Changed

- **CDC ソースのスループットチューニング (プラグイン `v14`)。** v0.1.72 のシンクバッチ化の後、
  ボトルネックが Debezium ソースへ移りました(~2,000 rec/s、CPU ~12% — binlog パースではなく
  produce/キューバウンド)。ソースパイプラインのノブを CFn パラメータとして公開し、再デプロイで
  広げられるようにしました: `SourceMaxBatchSize`(8192)と `SourceMaxQueueSize`(32768)は
  ストリーミング反復あたりに排出する binlog イベント数を増やし、`SourceProducerBatchSize`
  (256 KiB)・`SourceProducerLingerMs`(20)・`SourceProducerCompression`(`lz4`)は Kafka の
  produce バッチを拡大・圧縮します。producer ノブは**ソースワーカー設定**に `producer.*` として
  設定します — MSK Connect はコネクタ単位の `.override.` キーを拒否するためです — したがって
  不変のワーカー設定は `PLUGIN_VERSION` を `v14` に更新して名前を差し替えます(コネクタ JAR の
  変更なし)。

## v0.1.72

### Changed

- **CDC シンクのスループット: バッチ適用 (プラグイン `v13`)。** DSQL シンクコネクタは、
  同一 SQL にレンダリングされる*連続した*変更イベントの最大ランを、行ごとの
  `executeUpdate()` ではなく 1 回の JDBC `executeBatch()` にまとめて適用するようになりました。
  DSQL はレイテンシバウンドです — 各ステートメントが分散ラウンドトリップであり、シンクタスクは
  CPU ~5% / ~550 rec/s で観測されました(計算ではなくラウンドトリップに律速)。行ごとの
  ラウンドトリップをバッチ送信に畳むことがスループットの主要なレバーです。**適用順序は
  保持されます**: 連続する同一 SQL イベントのみがまとめられるため、同一 PK に対する upsert の
  後の delete も到着順に適用され、テーブル/カラムセット/種別が変わるとランが分割されます。
  poison-row の隔離、OCC リトライ、冪等な再適用は変更されません(恒久的失敗時は引き続き
  行単位の適用にフォールバック)。`PLUGIN_VERSION` を `v13` に更新。
- **CDC シンクの `consumer.max.poll.records` のデフォルトを 3000 に変更。** 新しい
  `SinkMaxPollRecords` CFn パラメータ(デフォルト 3000、シンクワーカー設定に指定)。Kafka の
  デフォルト(500)が 1 回の `put()` 呼び出しに届くレコード数 — つまり 1 つの ≤3000 行 DSQL
  トランザクションにバッチできる数 — を制限し、バッチ適用が埋まりきりませんでした。
  トランザクション上限に合わせることで 1 回のポーリングが 1 回のラウンドトリップを満たします。
- **大規模ソース向けに CDC スループットのデフォルトを引き上げ:** `ConnectorMcuCount` 4、
  `SinkTasksMax` 4、テーブルごとの `topic.creation.default.partitions` 4 に設定し、シンクが
  データトピックを 4 パーティションにわたり並列に消費できるようにしました(実効シンク並列度は
  パーティション数で制限)。アプリスタックは 8/16 vCPU のタスクサイズも許可するようになりました。

### Fixed

- **CDC: 非 GTID ソースが file:position モードへ確実にフォールバック。** Debezium にすべての
  GTID を除外(`gtid.source.excludes=.*`)し、GTID 不在時に DML をフィルタしない
  (`gtid.source.filter.dml.events=false`)よう指示することで、`gtid_mode=OFF` のソース
  (GTID を有効化できない RDS MySQL など)が 0 件ではなく binlog file:position で変更を
  キャプチャします。

### UI

- **Start CDC の即時フィードバック:** デプロイ要求の処理中にボタンが無反応に見えていたのを、
  クリック時にローディング状態とトーストを表示するように変更。
- **中断された CDC ステージに FAILED アイコンを表示:** ジョブ終了後も進行中スピナーのまま
  だったのを、失敗アイコンで表示。

## v0.1.71

### Fixed

- **CDC: `SnapshotMode` が実際に CloudFormation テンプレートに伝達されるよう修正。**
  v0.1.70 で Python は正しいモードを計算していたが、CFn テンプレートに
  `snapshot.mode: recovery` がハードコード。`SnapshotMode` パラメータを追加し、
  Start CDC 時に新テンプレートも渡して既存スタックでも新パラメータを認識。
  "Could not find existing redo log information" 失敗の実際の原因を修正。

- **CDC: ソース DB ポートがセッションから実際の値を読み取るよう修正。** 以前は常に
  3306 デフォルト使用、非標準ポートでコネクタータイムアウト失敗を引き起こした。

## v0.1.70

### Fixed

- **CDC: 新しいコネクターに `snapshot.mode=schema_only` を正しく適用。** 以前は
  `recovery` にハードコードされ、schema-history トピックが存在しない場合に "Could not
  find existing redo log information" エラーで失敗。実際の Full Load ウォーターマーク
  （binlog 座標付き）がある場合のみ `recovery` を使用し、それ以外（手動開始、セッション
  リセット、CDC-only）はすべて `schema_only`。

- **CDC: デプロイ前のサブネット NAT egress 事前検証。** MSK Connect はプライベート IP
  のみ割り当てるため、NAT なしのサブネットでは Secrets Manager にアクセス不可。ユーザー
  入力および自動検出サブネットの両方をデプロイ前に検証。他スタック削除による NAT 消失の
  レースコンディションも防止。

- **CDC: deploy/start 中に prerequisites ボタンを無効化。** CDC スタック操作中も
  Check ボタンがロックされるように改善。

## v0.1.69

### Added

- **CDC: Manualモードに「Fetch current position」ボタン追加。** Full Loadウォーターマークが
  ない CDC-only フローで、ソースMySQLに `SHOW MASTER STATUS` を実行し現在の
  GTID/binlog位置を自動入力するボタンを追加。ユーザーがソースで手動SQLを実行して
  コピー＆ペーストする必要がなくなりました。

## v0.1.68

### Changed

- **Full Load: マルチプロセス並列化（GILバイパス）。** テーブルを
  `ProcessPoolExecutor`で別OSプロセスにロードし、各テーブル（またはシャード）が
  独自のGIL+CPUコアを使用。単一整数PKの大規模テーブルは自動的にPKレンジシャード分割。
  ECS Fargate 8 vCPUでの測定結果：
  - 4テーブル混合（tp=8）: **34,800 rows/s**、CPU 561%
  - 単一3360万行テーブルシャード（tp=8）: **51,000 rows/s**、CPU 777%
  - 200GBテーブル推定: **約2.5時間**（従来約46時間、**18倍高速化**）

## v0.1.67

### Changed

- **Full Load単一テーブルスループット最適化（GIL対応）。** GIL保持時間と
  ネットワークラウンドトリップを削減する5つの変更を複合適用：
  1. MySQLキーセットページサイズを1,000→5,000行に拡大 — ソースラウンドトリップ5倍削減。
  2. `build_insert_statement` SQLテンプレートをバッチshape別にキャッシュ — バッチ
     あたり約40,000オブジェクト割り当てを排除。
  3. `_iter_batches`バイト推定をlazy化 — バッチ先頭行のみサンプリング、
     `_estimate_row_bytes`呼び出し90%以上削減。
  4. `_flatten_params`をリスト内包表記に変換（CPythonで約40%高速化）。
  5. `convert_row`パススルー高速パス — 型変換不要な列はfrozenset参照のみ。

### Fixed

- **"Retry unfinished tables"ボタンに即時フィードバック追加。**
- **Schema Conversion個別"Apply to target"が既存テーブル検出後Replace/Skip
  ダイアログ表示。**
- **"Keep integer PK" → "Keep source PK"** ラベル修正。
- **"Apply converted to target" → "Apply all to target"** ラベル修正。

## v0.1.66

### Changed

- **Migration overviewダイアグラムを単一の統合パネルに再設計。** これまで3つに
  分かれていたボーダー付きカード（Source / Migration Tool / Aurora DSQL）を、
  1つの共有サーフェス内のボーダーなしカラムセグメントに統合。ステータス表示は
  ボーダー付きチップバッジの代わりに軽量なドット＋テキストパターン（Cloudscape
  「StatusIndicator」）を使用し、フローコネクタは破線矢印＋プレーンテキスト
  キャプションに簡素化。全体的なクロームを大幅に削減しつつ、すべての情報
  （endpoint、engine、region、connection state）は保持。デザインシステム
  （`ui/design.py`）に再利用可能な `render_status_dot` コンポーネントを追加。

## v0.1.65

### Changed

- **既に存在する単一オブジェクトを適用する際、黙ってスキップせず、どう扱うかを尋ねるように
  なりました。** スキーマ変換(ステップ2)で、ターゲットに既に存在するテーブル(かつ DDL を
  編集していない場合)に対してオブジェクト単位の **Apply to target** を押すと、以前は単に
  `SKIPPED` と報告してターゲットを変更しませんでした — 気づきにくく、そのボタンから判断を
  変える手段もありませんでした。今後は **Replace / Skip / Cancel** ダイアログを開き、適用の
  その瞬間に明示的に選べるようにします。これは選択を**元に戻す**ときに特に重要です — 例:
  複合キーにしたテーブルを整数キーに戻す場合、SKIP では既存の複合キーテーブルがそのまま
  残りますが、Replace は新しい DDL でドロップして再作成します。(オブジェクトの DDL を編集
  した場合や、グローバル REPLACE モードの場合は、従来の破壊的置換の確認フローを通ります。)
- **オブジェクト単位の Apply to target ボタンが、処理中であることを示すようになりました。**
  適用の実行中(少し時間のかかるターゲットへの往復、または確認ダイアログの待機)、ボタンは
  無効化されたローディングスピナー状態に変わり、適用が完了すると元に戻ります — 遅い適用が
  もはや反応のないクリックのように見えることはありません。適用が失敗しても、この状態は常に
  解除されます。

## v0.1.64

### Added

- **テーブル単位で選択できる複合主キー(書き込みホットパーティションの解消)。**
  Aurora DSQL は主キー順に行を格納するため、単調増加する `AUTO_INCREMENT` キーは
  すべての挿入を 1 つのパーティションに集中させ(書き込みホットパーティション)、
  スループットの上限を作ります。Schema Conversion(ステップ 2)にテーブル単位の
  **主キー**選択が追加されました:整数キーを維持(既定、変更なし)するか、選んだ
  高カーディナリティ列を先頭に付けた**複合キー**(例:`(customer_id, id)`)に切り替えて
  書き込みを複数パーティションに分散します。ソース MySQL スキーマは決して変更せず、
  DSQL ターゲットキーのみが変わります。先頭列の候補は NOT NULL かつ既存キーに含まれない
  列のみを提示し、結果を DSQL のキー制限(列 8 個以下、1 KiB 以下)に照らして検証し、
  元のキーの一意性を保つために `CREATE UNIQUE INDEX ASYNC` を生成します。選択時に
  影響を明示します:カットオーバー後はアプリケーションのクエリ・結合・アップサートが
  新しい複合キーを使う必要があり、先頭列は不変でなければなりません。
  - **Full Load** は複合キーテーブルを正しくロードします:冪等な `INSERT ... ON
    CONFLICT` が**ターゲット**主キーで動作するようになり(従来は常にソースキーを使用)、
    キーが変わってもターゲット制約と食い違いません。ターゲットキーが異なる既存テーブルへの
    追記(append)は明確なメッセージで拒否されます(新しいキーを適用するため先に再ロード)。
  - **CDC** はコネクタ/プラグインの変更なしで複合キーテーブルをレプリケートします:
    Debezium ソースを `message.key.columns` で再キー化し、各変更レコードのキーが
    ターゲットの複合キーに一致するようにするため、シンクの冪等なアップサート/削除が
    そのまま適用されます。複合キー列を LOB 除外対象にも選んだ場合のみ(キー生成のために
    必ずキャプチャが必要)、CDC 開始を実行可能なメッセージ付きで停止します。

## v0.1.63

### Changed

- **Full Load が大きなテーブルを複数の並行リーダーで読み込めます(reader range
  sharding)。** 単一の keyset リーダーは CPU バウンド(行ごとの型変換)で 1 コア
  付近が上限になるため、大きなテーブルの読み込みを K 個の互いに素な主キー範囲に
  分割して並行ストリーミングし、すべてを 1 つの書き込みプールに供給します。既定で
  無効(`DSQL_MIGRATOR_FULL_LOAD_READER_SHARDS=1`)。単一の**整数**PK かつ推定行数が
  `DSQL_MIGRATOR_FULL_LOAD_SHARD_MIN_ROWS`(既定 1,000,000)以上のテーブルにのみ
  適用され、複合/非整数 PK や小さいテーブルは常に単一リーダーです。ソースリーダー
  総数(`table_parallelism × shards`)が安全な上限を超えないよう制限されます。単一の
  一貫スナップショットを保つ必要があるクリーンな置換ロード(plain INSERT、CDC なし)
  にはシャーディングを適用せず、watermark + 冪等な再ロードによりシャードごとの
  スナップショット時刻差が安全な既存データ/CDC 経路にのみ適用します。再開・OCC 処理・
  書き込み側の動作に変更はありません。

## v0.1.62

### Changed

- **Full Load が書き込みプールに先行して読み込みます(bounded prefetch キュー)。**
  ソースリーダーが専用のバックグラウンドスレッドで bounded キューを満たすため、
  page N+1 の読み込みが page N の書き込みと重なります(従来は読み書きが直列)。
  キュー上限を書き込み並列度の約2倍に抑えているためメモリは引き続き bounded で、
  ロード順序は不変(バッチは固定 PK 範囲にマッピング)、停止/キャンセル時には
  リーダースレッドを join するのでスレッドリークもありません。既定で有効。計測用の
  seam(`DSQL_MIGRATOR_FULL_LOAD_PREFETCH=0`)で無効化すると従来経路を再現でき、
  A/B ベンチマークが可能です。ロードの正確性・再開動作に変更はありません。

## v0.1.61

### Changed

- **Full Load の進捗テーブルを簡素化。** 9 列 → 6 列に減らし、一目で読めて折り返しが
  なくなりました:「Rows on target」と「Source rows」を **Rows (target / source)** の
  1 列に統合し、大きな数値は省略表記(`1.18M / 33.6M`)、正確な数値と new/already-there の
  内訳はホバーのツールチップに移動しました。**Errors** 列は **Attempts** に統合し(例:
  `5 · 1 err`)、冗長な **Complete** 列は削除しました(Status + Progress ですでに分かる)。
  **Time** ヘッダーも折り返さなくなりました。小さい数値は桁区切り付きで全桁表示されます。

## v0.1.60

### Changed

- **Full Load の実行中は前提条件チェックを再実行できないように。** 以前はロード中に
  Prerequisites ステップへ戻って「Check」を押せました。チェックは読み取り専用で実行中の
  ジョブには触れない(新しい結果は *次回* の実行にのみ適用)ため無害でしたが、無意味で
  紛らわしいものでした — 新たに失敗したチェックがロード実行中に赤い「ブロック」判定を
  表示し、ソースに不要な読み取り負荷を追加していました。今は Full Load が IN_PROGRESS の
  間は Check ボタンが無効になり、チェックは次回の実行に適用され実行中のロードには影響しない、
  という短い注記が表示されます — migration-type セレクターが実行中にロックされるのと同じ
  方式です。チェックを再実行するにはロードを停止してください。

## v0.1.59

### Changed

- **Full Load の「Failure details」をすっきりさせ、長いエラーでもボタンがずれないように。**
  各失敗行の行内「Reload」ボタンを削除しました — 再試行は下部の単一の
  「Retry unfinished tables」チェックリストだけで制御されるようになり、競合する 2 つの
  コントロールではなく一貫した 1 つの方法になります。各失敗行は安定したレイアウト(左に
  テーブル名 + 折り返すエラーメッセージ、右に「AI Assist」アクションを固定)になり、長い
  エラーメッセージがボタンを 2 行目に押し出したり、行ごとに整列が崩れる問題が解消されました。
  隔離(quarantine)行は独自の「Reload」を維持します(隔離されたテーブルは「未完了」ではなく
  DONE なので、再試行チェックリストの対象外)。

## v0.1.58

### Fixed

- **ロード実行中に Full Load の進捗テーブルが 1 ページ目に戻らないように。** テーブル
  ごとの進捗テーブルは約 1.5 秒ごとに更新され、そのたびに一から再構築されていたため、
  2 ページ目以降に移動しても次のティックで 1 ページ目に戻っていました。選択したページが
  更新をまたいで保持されるようになりました(テーブルが縮小しても空のページに取り残され
  ないよう範囲を補正)。

## v0.1.57

### Fixed

- **失敗した実行が PENDING のまま残したテーブルを再試行できるように(以前は取り残されて
  いた)。** Full Load が一部のテーブルを試行する前に失敗で終わると、それらは `FAILED`
  ではなく `PENDING` のまま残り、復旧 UI が `FAILED` チャンクだけを見ていたため「Retry」
  操作が表示されず、唯一の脱出手段が全体の「Re-run Full Load」だけでした。復旧は
  **未完了** のテーブル全体(FAILED または PENDING)を対象にするようになりました:
  終了した実行に未完了テーブルがあれば再試行の行が表示され、ボタンは
  「Retry unfinished tables (N)」と表示され、チェックリストが各テーブルを理由とともに
  示します(エラーメッセージ、または PENDING テーブルは「Not loaded yet — the previous
  run ended first.」)。すでにロード済み(DONE)のテーブルは保持され、不要に再実行され
  ません。(v0.1.56 のクラッシュの復旧経路です — 更新後、「Retry unfinished tables」を
  押して PENDING のテーブルを続けてロードしてください。)

## v0.1.56

### Fixed

- **「Drop & reload」が `SchemaApplier` の TypeError で実行全体をクラッシュさせる問題
  を修正。** 依存ビューをドロップ/再作成する必要があるテーブルに Drop & reload を選ぶと
  `TypeError: SchemaApplier.__init__() missing 1 required positional argument:
  'introspector'` が発生し、Full Load 全体が中断され、テーブルごとの進捗ビューが消えて
  「Migration failed」だけが表示されていました。依存ビューの pre-drop/recreate は
  `SchemaApplier` を誤って構築せず、introspector 不要の DDL ヘルパー(`drop_object` /
  `recreate_table`)を使うようになり、クリーンリロードが成功します。さらに、オプション
  であるビューの pre-drop/recreate パスは防御的になり、そこで予期しない失敗が起きても
  ログを残してスキップし、実行を失敗させません — ビュー処理の問題が二度と Full Load の
  進捗を消さないようにしました(本当にドロップできないテーブルは、従来どおり通常の
  テーブル単位の失敗として表示され対応できます)。
- **CDC が稼働中かつ実行可能な状態のとき、Full Load ステップがエラーになる問題を修正。**
  CDC がストリーミング中で Start/Re-run ボタンが有効な特定のケースで Full Load ステップ
  のレンダーが壊れていた `NameError`(古い `cdc_live` 参照)を修正しました。

## v0.1.55

### Changed

- **「Retry failed tables」で、再試行する失敗テーブルを選べるようになりました。**
  再試行ダイアログが各失敗テーブルをチェックボックス(すべて事前チェック済み)と失敗
  理由とともに一覧表示するので、まだ再試行の準備ができていないテーブル(例: まだ直して
  いないソース値、未解決の依存関係)のチェックを外し、残りだけを再試行できます。確認
  するとチェックされたサブセットだけを再試行し、「すでにデータあり」の読み取り専用
  プローブと Append/Drop の選択もそのサブセットにスコープされます。何もチェックされて
  いないと確認ボタンは無効になります。すべて再試行(最も一般的なケース)は従来どおり:
  すべてチェックしたまま確認します。テーブル単位の「Reload」ショートカットも従来どおり
  です。

## v0.1.54

### Changed

- **「Retry failed tables」とテーブル単位の「Reload」も、Start と同じ Drop vs Append
  の選択を提供するようになりました。** 以前は初回の Start Full Load でのみ選択でき、
  リトライはその選択を黙って再利用していたため、append で失敗した後にクリーンな
  リロードへ切り替えるには全体の Start over しかありませんでした。今はリトライと
  Reload も同じ読み取り専用プローブ(リトライ対象のテーブルのみ)を実行し、同じ確認
  ダイアログを開くので、リトライ時にも **Append** または **Drop & reload** を選べます。
- **Drop & reload の選択肢が「編集したスキーマが反映される」ことを明示します。**
  ダイアログに、drop & reload は各テーブルを **適用済みの Schema Conversion(変換画面
  で加えた編集を含む)** から再作成し、ロード後にセカンダリインデックスを再構築する、
  という説明を追加しました。スキーマ変更がクリーンリロードに反映されることが明確に
  なります(元々反映されていましたが、可視化しました)。

## v0.1.53

### Fixed

- **Full Load で、既にデータがあるテーブルに対して Drop か Append を選べるようになり、
  リトライもその選択を保持します。** 以前は、選択したターゲットテーブルに既に行がある
  場合ツールが勝手に判断し(初回実行で DROP+recreate)、**リトライは黙って append に
  戻り**、stale なデータの上に「0 new + N already there」と報告していました — 失敗した
  ロードが実際には何も更新していないのに、きれいに終わったように見えていました。今は
  Start Full Load ダイアログが実行ごとに一度尋ねます: **Append**(既存行を保持し、不足
  している行だけをロード — 冪等、デフォルト)または **Drop & reload**(各テーブルをまず
  DROP+recreate してクリーンにロード)。この選択は保存され、**リトライとテーブル単位の
  Reload も同じ挙動に従います**。
- **ビューがテーブルに依存していても「Drop & reload」が失敗しなくなりました。** 依存
  ビュー(例: `customer_order_summary`)が `DROP TABLE` を `DependentObjectsStillExist`
  でブロックし、古い行が残っていた問題を、drop パスが依存ビューを先にドロップし(ビューは
  並列ロードされる複数テーブルにまたがりうるため実行レベルの事前パス)、**ロード後に
  再作成** するようにしました。これによりクリーンなリロードが成功し、ビューも保持されます
  — 大雑把な `DROP … CASCADE` なしで。CDC ストリーミング中は抑制されます(DROP がライブ
  sink と競合するため)。

## v0.1.52

### Added

- **Full Load の失敗テーブルごとに AI Assist。** Full Load の「Failure details」
  リストの各テーブルに、「Reload」の隣に「AI Assist」ボタンが追加されました。押すと
  AI チャットドロワーが開き、その失敗の原因と対処方法を説明します — 実際のエラー
  テキスト(例: 依存ビューによる `DependentObjectsStillExist` のドロップ競合、または
  一時的な `InternalError_: server unavailable`)だけでなく、**この移行の状況**も
  理解します: 移行タイプ(Full Load のみ vs Full Load + CDC)、そのテーブルが既存
  ターゲットの DROP+再作成だったか、CDC がすでにストリーミング中か。そのため汎用的な
  回答ではなく、この移行に即した案内を行い、正しいリカバリ(スキーマ依存関係の修正、
  ソース値の修正、または一時的エラーなら Reload)を指し示します。オプトイン —
  Connect で AI Assist を有効にした場合のみ有効になり、無効時はそこへ誘導する
  無効化ボタンが表示されます。既存のチャットドロワー / Bedrock スタックを再利用
  します(新しい認証情報パスなし)。

## v0.1.51

### Fixed

- **再接続したセッションで「Check」を押しても Prerequisites セクションが閉じない
  ように。** アプリ再起動後は前提条件チェックを(再)実行する必要がある場合が
  あります。ところが Prerequisites セクションを展開して Check を押すと即座に
  閉じていました — クリックが再レンダーを引き起こすのに、セクションは「アクティブ」
  なサブステップのときだけ開いた状態で、再接続後はアクティブなステップがより後の
  ステップになるためです。今は、このセクションが対応の必要な状態である間(チェック
  実行中、または実行をまだブロックしている間)は展開されたままになり、実行中の
  スピナーと結果が表示され続けます。

## v0.1.50

### Changed

- **Schema Conversion の object browser を「Tables to migrate」と同じスタイルに統一。**
  ステップ 2 のソース/ターゲットブラウザが、ステップ 3 のテーブルピッカーと同じ
  見た目になりました: 白背景・枠線付きのスクロールパネルと、コネクタ線のない
  ツリー。各ソーステーブルのリーフに同じ主キーインジケーターが付きます(あれば緑の
  チェック、なければ琥珀色の警告 — Aurora DSQL は主キーが必須)。フィルターの下に
  凡例もあります。ビュー/トリガー/ルーチンには主キーインジケーターは付きません
  (主キーの概念がないため)。選択および DDL 生成の動作は変更ありません。

## v0.1.49

### Fixed

- **「Tables to migrate」のフィルターが動作するようになり、主キーアイコンに凡例を
  追加。** テーブルツリー上部の名前フィルター入力欄は表示されるものの、ツリーに
  バインドされておらず、入力しても何も絞り込まれませんでした。今はツリーのフィルター
  に接続され、入力すると一致するテーブルリーフだけに絞り込まれます。また、ヘッダーの
  下に各テーブルのアイコンを説明する小さな凡例を追加しました: 緑のチェックは主キー
  あり、琥珀色の警告は主キーなし(Aurora DSQL は主キーが必須)を意味します。

## v0.1.48

### Changed

- **「Tables to migrate」ピッカー: スキーマツリーに戻し、モダンなスタイルは維持。**
  フラットなデータテーブル(v0.1.47)を、スキーマ → Tables → リーフの
  object browser ツリーに戻しました。ただし同じ AWS/Cloudscape スタイルで包んで
  います — 名前フィルター、Select all / Unselect all、そして白背景・枠線付き
  スクロールパネル上のリアルタイムな「N / M 件選択」カウンター。各テーブルリーフ
  には主キーのインジケーターが小さく付きます(あれば緑のチェック、なければ琥珀色
  の警告 — Aurora DSQL は主キーが必須)。テーブルビューにあった他のメタデータ列
  (カラム数・インデックス・ターゲットバッジ)は、ツリーを軽く保つために削除しま
  した。主キー表示はクライアント側の Quasar スロットなので、ノードごとの追加負荷は
  ありません。選択の動作とロック(淡色化・操作不可)状態は変更ありません。

## v0.1.47

### Changed

- **「Tables to migrate」(移行するテーブル)ピッカーをコンパクトな AWS コンソール
  (Cloudscape)データテーブルに刷新。** ステップ 3 のテーブルピッカーは、スキーマ
  → Tables → テーブルリーフと続き、各階層にチェックボックスがあるツリーでした。
  今はチェックボックス列が 1 つ、テーブルごとに 1 行のソート可能なデータテーブルに
  なり、一目でより多くの情報が分かります: スキーマ、カラム数、主キーの有無(あれば
  緑のチェック、なければ琥珀色の警告 — DSQL は主キーが必須)、セカンダリインデックス
  数、そして「exists」/「new」のターゲット状態チップ。上部には名前フィルターと
  リアルタイムの「N / M 件選択」カウンターがあります。チェックボックスは減り、情報
  密度は上がりましたが、選択の動作は同じです — 選択したセットがそのまま Full Load /
  CDC / 前提条件チェックの対象になり、チェック実行後や CDC 稼働中はピッカーは
  引き続きロックされます(淡色化・操作不可)。

## v0.1.46

### Changed

- **アプリ再起動後の「前提条件を再実行」メッセージを分かりやすく改善。** データ
  移行の前提条件(prerequisite)をすでにクリアしていたものの、まだ Full Load を
  開始していない状態でアプリが再起動すると、初回ユーザーに表示されるのと同じ
  そっけない「まず前提条件チェックを実行してください」という文言で実行がブロック
  され、まるで進捗が失われたかのように見えていました。チェックは依然として再実行
  が必要ですが(読み取り専用であり、再接続時にソース接続が張り直されるため古い
  結果は信頼できません)、メッセージが状況を正しく説明するようになりました:
  「再接続しました — 前提条件チェックを再実行すると続きから再開できます。読み取り
  専用で短時間です。進捗は失われていませんが、チェック結果はアプリ再起動をまたいで
  は保持されません。」実際の初回ユーザーには従来どおりの文言が表示されます。
  (チェック合格後にのみ到達できる、永続化されたアクティブサブステップで両者を
  区別します。)

## v0.1.45

### Changed

- **パフォーマンスチューニングのコントロールをコンパクトな AWS コンソール
  (Cloudscape)フォーム風に刷新。** サイドバーの「Performance tuning」パネルは、
  数値入力を 4 つ並べるだけではなくなりました。まず運用上の注意事項を示す 1 行の
  info Alert(次回実行から適用、ライブ・アプリ全体、再起動でリセット、接続数 ≈
  テーブル数 × バッチ数)を表示し、その下にノブを「Full Load」/「Validation」の
  セクション見出しでまとめてフォームフィールドとして配置します。各ノブは 1 行で
  表示されます — ラベル、長い説明をツールチップに収めた info アイコン、許容範囲、
  範囲が制限された数値入力 — 狭いサイドバーでもパネルが窮屈にならないようにして
  います。ノブのメタデータ(グループ / ラベル / 説明 / 範囲)はすべて `config.py`
  にあり、UI と検証メッセージが単一の情報源を共有します。ノブの動作自体は変更
  ありません。

## v0.1.44

### Fixed

- **「Start Full Load」を二重クリックしても確認ダイアログが 2 つ開かないように。** 確認ダイアログを
  開く前に、どのターゲットテーブルに既にデータがあるかを調べる約 1〜2 秒の読み取り専用プローブが実行
  されます。素早く 2 回クリックするとダイアログが 2 回開いていました。今後はプローブ実行中の 2 回目の
  クリックを無視し(再入ガード)、クリックしたボタンは無効化され「Checking…」(砂時計)に変わり、
  ダイアログが開くと元に戻ります。初回の Start ボタンと終了後の Re-run ボタンの両方に適用されます。

## v0.1.43

### Changed

- **デプロイログのタイムスタンプに `UTC` タイムゾーンを表示。** CDC のデプロイ/削除ログの各行が
  `HH:MM:SS UTC - …` と表示されます(以前はタイムゾーンなしの `HH:MM:SS - …`)。曖昧さがなくなり、
  ダウンロードされるアクティビティログ・CloudWatch・CloudFormation イベント(すべて UTC)と一致します。

## v0.1.42

### Fixed

- **CDC スタック名フィールドの配置を修正。** 固定の `mysql-dsql-cdc-` プレフィックスを、別の左ラベル
  としてではなく Quasar の `prefix` prop で入力欄の**内側**(入力テキストと同じベースライン、金額の前の
  `$` のように)にレンダリングするようにしました。以前は別ラベルが入力欄自身のラベルと揃わずズレて
  いました。生成される完全なスタック名を示す 1 行のヘルプも追加しました。

## v0.1.41

### Changed

- **CDC スタック名フィールドをサフィックス専用にし、カスタム名が黙って拒否されないように。** 必須の
  `mysql-dsql-cdc-` プレフィックスは読み取り専用の固定アドオンとして表示され、ユーザーはサフィックスのみを
  入力します(例: `orders` → `mysql-dsql-cdc-orders`)。以前はプレフィックスなしの名前(例: `abcde`)を
  入力すると拒否されて `mysql-dsql-cdc-stack` に戻り警告が出ましたが — プレフィックスはデプロイロールの
  IAM スコープ上必須のため紛らわしいものでした。今後 `abcde` はそのまま有効な `mysql-dsql-cdc-abcde` に
  なり、文字規則に違反するサフィックスのみが拒否されます。

## v0.1.40

### Changed

- **「Start over」が CDC をプローブする間「Checking…」状態を表示。** Start over を開くと、CDC の
  stop/delete タイルを出すかどうかを判断するため、約 1〜2 秒の読み取り専用 AWS プローブが実行されます。
  今後はその間ボタンが無効化され、ラベル/アイコンが「Checking…」(砂時計)に切り替わり、ダイアログが
  開くと元に戻ります — 進行状態を可視化しつつ二重オープンも防ぎます。(アプリの慣例に合わせたラベル/
  アイコンの差し替え方式で、flat ボタンで枠のアーティファクトを生じる Quasar の `loading` prop は
  使用しません。)

## v0.1.39

### Fixed

- **CDC インフラがすでに存在しないのに Start over が「CDC 課金継続」と警告する問題を修正。** ライブ
  プローブが CDC インフラの不在を確認した場合(例: スタックの削除を終えた直後)、Start over ダイアログ
  は「リセットしても CDC インフラは削除されません — MSK/NAT の課金が継続します」という注意を表示
  しなくなりました。すでに撤去されたインフラについて誤解を与える文言でした。プローブが不確実な場合は
  (安全のためのヘッジとして)引き続き表示され、CDC が実際にデプロイされている場合は当然 stop/delete
  タイルの経路が代わりに表示されます。

## v0.1.38

### Changed

- **CDC カードがテアダウン中に「削除中」であることを明確に表示。** cdc-stack が
  `DELETE_IN_PROGRESS` の間、パイプラインカードは以前は曖昧な「Busy」/「cdc-stack needs cleanup —
  現在の操作の完了を待ってください」と表示されていました。今後は **「Deleting…」** バッジと安心できる
  通知 — *「CDC インフラを削除中です(約 15〜25 分 — VPC 内 Lambda のネットワークインターフェイスの
  detach に時間がかかります)。完了すると MSK / NAT の課金が停止します」* — を表示し続け、ポーリングを
  継続して完了時に自動的に「Not deployed」へ切り替わります。落ち着いたが行き詰まったスタック
  (`ROLLBACK_COMPLETE` / `DELETE_FAILED`)は引き続き「クリーンアップが必要 — 削除して再デプロイ」の
  案内を表示します。(新しい純粋ヘルパー `cdc_unstable_message` がバッジと通知を一元的に決定。)

## v0.1.37

### Fixed

- **「Start over」が進行中の CDC 削除と競合しないように。** Start over で CDC パイプラインの
  stop/delete を選ぶと、CloudFormation スタックは約 15〜25 分間 `DELETE_IN_PROGRESS` になりますが、
  その間ヘッダーの「Start over」ボタンはクリック可能なままで、リセットがすでにセッションを消去して
  いたため、2 回目の試行では進行中の削除を認識できませんでした(紛らわしく、カスタムスタック名の場合は
  MSK/NAT の課金が孤立するリスク)。今後は **CDC の stop/delete が実際に進行中の間は Start over を
  ブロック**します: ダイアログは削除が進行中であることを説明し、Close のみを提供します(RESET なし)。
  検出は狭く — ライブの `*_IN_PROGRESS` スタックステータス、または PENDING/RUNNING の stop/delete
  ジョブ — なので、落ち着いたが行き詰まったスタック(`ROLLBACK_COMPLETE` / `DELETE_FAILED`)は引き続き
  リセットして片付けられます。`run_cdc_delete` の already-deleting バックストップは変更ありません。

## v0.1.36

### Added

- **UI からの実行時パフォーマンスチューニング。** サイドバーフッターに **Performance tuning**
  コントロール(Diagnostics の隣)を追加し、Full Load / Validation の並列度 4 つ
  (`FULL_LOAD_TABLE_PARALLELISM`、`FULL_LOAD_BATCH_PARALLELISM`、`FULL_LOAD_BATCH_ROWS`、
  `VALIDATE_MAX_WORKERS`)を**再デプロイ・再起動なしで実行間に**再調整できます — ローダーと
  バリデータは実行ごとに設定を読み直すため、ここで設定した値が次の Full Load / Validation に
  反映されます。各フィールドは config と同じ上限で制限され(単一の情報源)、アプリ全体(単一タスク)に
  適用され、再起動でデプロイ/起動時の値にリセットされます。永続化したい値はタスク定義の
  `environment` に、実験にはこのコントロールを。

## v0.1.35

### Fixed

- **US 以外のリージョン(例: ソウル / ap-northeast-2)でも AI アシストをデプロイ可能に。**
  `BedrockModelId` デプロイパラメータが `us.` 推論プロファイルのみを許可し、タスクロールの
  `bedrock:InvokeModel` スコープを `"us."` で分割して US メンバーリージョン(us-east-1/2,
  us-west-2)にハードコードしていたため、US 外では AI を有効化できませんでした(`us.` 以外の ID は
  パラメータ検証で拒否され、派生した IAM スコープも他リージョンでは不正)。パラメータは `global.`
  プロファイル(全リージョンで利用可)も提供するようになり、foundation-model ID は `"anthropic."`
  で分割(すべての `us.`/`global.`/`apac.` プロファイル ID に存在)、foundation-model ARN は
  メンバーリージョンを列挙する代わりに**リージョン非依存(`*`、正確なモデル ID)** でスコープします。
  引き続き最小権限 — `*` はリージョンフィールドのみ、モデル ID は正確なまま。
- **CDC デプロイがデフォルトでソース DB への `0.0.0.0/0` egress を開かないように。** CDC インフラ
  デプロイ時にソース DB のセキュリティグループを自動検出(RDS `DescribeDBInstances`、読み取り専用)
  し、コネクタのソース向け egress をその SG にスコープします。ベストエフォート — 非 RDS ホストや
  権限不足の場合は空のまま(ドキュメント化されたフォールバック)。
- **CDC シンクのログ修正 + 未使用のインメモリ S3 CSV export の削除。** DLQ なしで恒久的に拒否された
  レコードは "logged and skipped" ではなく**タスクを失敗させる**(実際の動作)という文言に修正し、
  到達不能な「ファイル全体をメモリに載せる」S3 CSV export パスを削除(実際のパスはページ単位の
  ストリーミング)。

### Changed

- **デフォルトのコンテナイメージを `0.1.34` に更新。** app-stack のデフォルト `ContainerImageUri`
  が `0.1.31` を指したままで、新規デプロイが古いイメージを実行していた問題を修正。

### Docs

- **日本語マニュアル・ドキュメント**を追加し、マニュアル/README/デプロイガイド/変更履歴全体に
  英語 / 한국어 / 日本語 の 3 言語スイッチャーを追加。
- **韓国語マニュアルの自然さ改善**(文・用語の統一)、テスト章の書き直し、パフォーマンス章に実測例を追加。
- **アーキテクチャ図を PNG** として README に埋め込み(完全なトポロジーはクリックで拡大)、編集可能な
  `.drawio` ソースは共有しないように変更。
- **デプロイガイド**: AWS CLI 例に AI アシストをインラインで設定(`EnableAiAssist`/`BedrockRegion`/
  `BedrockModelId`)、Apache-2.0 `LICENSE` の著作権行を記入、内部作業ドキュメントをリポジトリから削除。

## v0.1.34

### Added

- **Query Playground の AI DBA クエリチューニング。** 変換された `SELECT` が
  「Test on target」を通過すると、新しい **Tune with AI DBA** アクションで共有 AI
  チャットドロワーが開き、Aurora DSQL の効率性に合わせてクエリを書き換えます。書き換えは、
  そのクエリの実際に取得された EXPLAIN プランと DPU コスト、および Aurora DSQL 自身の
  実行モデル(主キーが *そのまま* テーブルであること、3 つのフィルタ層を通したフィルタ
  プッシュダウン、`Full Scan` と `Index`/`Index Only Scan` の違い、コスト単位としての
  DPU)に基づいています。何を・なぜ変更したのか、そしてなぜ DSQL で安価になるのかを説明し、
  DSQL に当てはまらない素の PostgreSQL 向けチューニング助言からは明示的に遠ざけられます。
  各書き換え提案には **Test rewrite on target** アクションがあり、ターゲット上で読み取り
  専用として再実行し、AI が同じチャット内で実測した前後の DPU 改善を報告します。オプトイン
  (AI はデフォルトでオフ)であり、助言のみ — 何も自動適用はされず、改善の証拠はモデルの
  文章ではなく実測 DPU です。

## v0.1.33

### Fixed

- **「Start over」が、どの手順にいても、配備済みの CDC パイプラインの解体を確実に提案する
  ようになりました。** リセットダイアログは、検出された CDC 配備から stop/delete の選択肢を
  表示するかどうかを決めますが、その検出は CDC 手順を開いたときにしか更新されませんでした —
  そのため別の手順から(または再接続したセッションから)やり直すと、実際には CDC が配備されて
  いても、解体アクションのない受動的な「リセットしても CDC インフラは削除されません」という
  警告に後退することがありました。Start over は開いたときに読み取り専用の AWS プローブを実行
  するようになり、実際の配備状態を反映します。
- **解体は、稼働中のものだけでなく、任意の状態の CDC リソースに対して提案されます。** 失敗
  している/まだプロビジョニング中のコネクタ、スタックしたまたはロールバックされた cdc-stack、
  あるいはインフラのみのスタック(コネクタがまだ無い MSK クラスター + NAT)は、いずれも課金され
  続けますが、常に解体の対象として提案されるわけではありませんでした。いまや健全性ではなく存在
  そのものが提案を駆動し、CDC 手順(スタックしている/不安定なスタックに対して既に Delete を提供
  している)と挙動を合わせています。
- **カスタムの cdc-stack 名が Start over の警告に明示されます。** カスタムのスタック名で CDC を
  配備した場合(CDC 手順の「Advanced — CDC stack name」、例えば 2 つ目の並行マイグレーション用)、
  新しいセッションではそれを再発見できません(デフォルト名に戻ります)。警告が正確なスタック名を
  示すようになったので、(ツール内でも AWS コンソールでも)何を削除すればよいかを正確に把握できます。
- **CDC インフラの削除が、操作の途中にあるスタックに対して失敗確定の削除を送信しなくなりました。**
  CloudFormation の操作がまだ実行中の場合、削除がそれと競合して不透明に失敗することがありました。
  Delete は、操作が進行中のときは明確な「待って再試行してください」というメッセージで停止し(そして、
  すでに削除が進行中の場合は単にその完了を待ちます)、一方で安定・失敗・ロールバック済みのスタックは
  従来どおり削除します。

## v0.1.32

### Fixed

- **Validation のチェックサムが、NULL を含む行で誤って不一致になることがなくなりました。** 行単位の
  チェックサムは、NULL に対して `'\0'`(NUL)センチネルを使って列を連結していましたが、そのバイトは
  エンジンごとに異なって表現されます(MySQL では単一の NUL、PostgreSQL の
  `standard_conforming_strings`(DSQL のデフォルト)では 2 文字の文字列 `0x5C30`)。そのため NULL を
  含む行はソースとターゲットで異なるハッシュになり、誤った差分として報告されていました。センチネルは
  いまやプレーンテキストの `<NULL>` になり(PG のテキストで無効な NUL も回避)、同一のデータは両エンジン
  で同一にハッシュされます。
- **Validation のチェックサムが、バイナリ列と BIT 列で一致するようになりました。** MySQL は
  `BINARY`/`VARBINARY`/`BLOB`(および空間型)を生バイトとして表現する一方、ターゲット側は 16 進数を
  使い、`BIT` は生ビット対整数で比較されていました — どちらも、格納データが同一であってもエンジン間の
  不一致が必ず発生していました。いまやバイナリ列は両側で小文字の 16 進数としてハッシュされ(MySQL の
  `LOWER(HEX(…))` が PG の `encode(…, 'hex')` と一致)、`BIT(n)` はその整数値として比較されます
  (`CAST(… AS UNSIGNED)` 対 `::text`)。
- **範囲外の MySQL `TIME` 値が、ターゲット列を破損させる代わりに明示的に失敗するようになりました。**
  MySQL の `TIME` は `-838:59:59..838:59:59` の範囲を持ちますが、DSQL の `time` 列は
  `00:00:00..23:59:59.999999` しか保持できません。その範囲外の値には `time` 表現が無く、静かに
  interval(または time ではないテキストセル)としてバインドされ、列を破損させていました。Full Load は
  いまや、対象の列と値を明示し修正方法(Schema Conversion でターゲット型を `interval`/`text` に再マップ
  するか、ソース値を制限する)を示す明確な `ValueConversionError` を発生させ、既存の `TINYINT(1)` 範囲
  外ガードと同様に振る舞います — データが静かに壊されることは決してありません。

## v0.1.31

### Fixed

- **CDC のみの実行中に Validation に到達できるようになりました(もう「Complete Data Migration first」
  ではありません)。** Data Migration 手順は、完了した Full Load を経てのみ DONE に到達していたため、
  CDC のみのプラン — またはローカルで Full Load を一度も実行しなかった再接続セッション — では、CDC が
  ターゲットへ実際にレプリケートしているにもかかわらず Validation が永久にロックされたままでした。CDC が
  ストリーミング中のとき、Data Migration 手順は下流のゲーティングにおいて DONE として扱われるように
  なりました(新しい純粋関数 `data_migration_step_after_cdc`。昇格のみを行い、終端の DONE/FAILED を
  降格させることは決してありません)。

### Known issues

- **再接続した CDC のみのセッションで、オブジェクトブラウザが依然として「すべて選択」(ロック)を表示する
  ことがあります。** CDC が稼働中でも、このセッションに Full Load のウォーターマーク(watermark)も
  ローカルで確定したテーブル選択も無い場合(例: Connect から新規に開始した後に再接続)、ツールはローカルの
  状態から実際にストリーミングされているテーブル集合を解決できず、ロックされたブラウザは target-existing の
  デフォルトに後退します。これを完全に修正するには、CDC ステータスの検出中に、配備済みコネクタの実際の
  テーブル集合(`describe_connector`)をイベントループの外で読み取る必要があります — フォローアップとして
  追跡中です。(v0.1.30 で、ウォーターマーク/選択が既知である一般的なケースはすでに修正済みです。)

## v0.1.30

### Fixed

- **Data Migration のオブジェクトブラウザが、CDC 稼働中に「すべて選択」を表示しなくなりました。**
  ピッカーがロックされている(CDC ストリーミング中)とき、再接続すると汎用の「ターゲット上のすべて」という
  デフォルトに後退し、すべてのテーブルにチェックが付いていました — CDC が実際にレプリケートしている内容を
  誤って表示していました(しかもフリーズしているため修正もできません)。ロックされたブラウザは、いまや
  target-existing のデフォルトではなく、実際にストリーミングされている集合(CDC コネクタのテーブル集合、
  Full Load のウォーターマーク/確定した選択に基づく)を反映します。
- **Schema Conversion の「Apply to target」が、CDC 実行中はブロックされるようになりました。** 稼働中の
  CDC の最中にスキーマを適用すること — 特に、テーブルを DROP して再作成する破壊的な REPLACE — は、シンクが
  能動的に書き込んでいるテーブルを破損または切り詰め(Debezium は DDL を伝播しません)、データ損失/パイプ
  ライン破損のリスクがあります。一括適用とオブジェクト単位のインライン適用のいずれも、いまや警告とともに
  停止し、まず CDC を停止するよう操作者に伝えます。(アプリから注入された CDC ステータスのプローブで
  ガードされます。利用できない場合、適用は影響を受けません。)

## v0.1.29

### Added / Changed

- **Schema Conversion: ソースおよびターゲットの DDL をワンクリックでコピー。** 各 DDL ブロックに
  クリップボードへのコピーアイコンが追加されました — 横並びのソース/ターゲット差分(各サイドのヘッダー
  バー内)と、編集不可のビュー/トリガー/ルーチンのプレビュー(各「Source DDL」/「Target DDL」ラベルの隣)の
  両方で。コピーは肯定的なトースト表示で確認され、ブラウザのクリップボードが利用できない場合(例: 非 HTTPS)は
  「ブロックから選択してコピー」という落ち着いた案内に後退します。

## v0.1.28

### Fixed

- **CDC の解体が、offset-seeder Lambda の残存 ENI によってブロックされた `DELETE_FAILED` スタックを
  自動で回復します。** offset-seeder は VPC 内で実行されます(そうする必要があります — MSK Serverless の
  ブートストラップは VPC プライベートなので、VPC の外にあるものはギャップの無い seed レコードを生成できません)。
  そして VPC Lambda は AWS 管理のハイパープレーン ENI を残し、AWS はそれを非同期にのみ回収します(数分から
  数十分)。それらが残っている間は、コネクタのサブネット/セキュリティグループの削除が失敗し、スタック全体が
  `DELETE_FAILED` に陥ります — 従来はこれが行き止まりで、CLI から ENI を手動で削除し delete-stack を再実行する
  必要があり(このセッションで繰り返し発生)、その間 MSK/NAT は課金され続けました。`run_cdc_delete` はいまや
  `DELETE_FAILED` を検出し、失敗したサブネット/SG を固定している残存の *デタッチ済み*(`available`)ENI を削除
  し、削除を再発行(依然としてスタックしているものは保持)して解体を完了させます。使用中の(まだ回収中の)ENI は
  そのままにされ、全工程を通じてベストエフォートです。(これは offset-seeder ENI の既知の問題に対する現実的な
  解決策です。Lambda を VPC の外に移せないため、ツールが解体を自己修復するようになりました。)

## v0.1.27

### Fixed

- **CDC の配備が、行き止まりになる代わりに、動けなくなった `UPDATE_ROLLBACK_FAILED` の cdc-stack を自動で
  回復します。** コネクタの `UpdateConnector` が失敗すると、コネクタが RUNNING でない状態のまま残り、そのうえ
  CloudFormation 自身のロールバックもそのリソース上で失敗し(「only valid for RUNNING」)、スタックが
  `UPDATE_ROLLBACK_FAILED` に留まります — この状態からはそれ以上の更新を送信できません(従来は CLI から手動で
  `continue-update-rollback` が必要でした)。`discover_stack` はいまやその状態を検出し、スタックしたリソースを
  スキップしながらロールバックを継続するため、スタックは `UPDATE_ROLLBACK_COMPLETE` に戻り、次の Start/Retry が
  進行します。ベストエフォート: 回復呼び出し自体がエラーになった場合は、通常の「安定した状態ではありません」という
  エラーが表面化します。

## v0.1.26

### Fixed

- **CDC UI: 「テーブルが選択されていません」ガードを表面化し、再試行が Prerequisites に戻ってしまうのを
  止めます。** v0.1.25 のバックエンドガードに続き、CDC 手順はいまや明確な「少なくとも 1 つのテーブルを選択して
  ください」という通知を表示し(設定プレビューがクラッシュしたり、数分後にコネクタ作成で配備が失敗したりする
  代わりに)、Start CDC もジョブを送信する前に同じメッセージでブロックします。早期の「インフラをプロビジョニング
  する」配備は、まだコネクタを作成しないため、空の選択を依然として許可します(`build_sink_config(..., allow_empty=True)`) —
  `SinkTopics` は Start CDC 時に埋められます。
- **コネクタが配備された後、再試行/再描画で CDC サブ手順が Prerequisites に折りたたまれることがなくなりました。**
  アクティブなサブ手順のリゾルバには「cdc」を永続化する場所が無かったため、あらゆる再描画(CDC の再試行、再接続)は
  full_load/prerequisites に後退し、ユーザーを稼働中の CDC ビューから引き離していました。プランに CDC が含まれ、
  コネクタが存在する場合、CDC サブ手順はいまやピン留めされ永続化されます。

## v0.1.25

### Fixed

- **CDC の開始が、テーブルが選択されていないときに、壊れたシンクを配備する代わりに即座に失敗するようになりました。**
  `build_sink_config` はテーブルリストが空だと例外を投げます: Kafka Connect のシンクは空でないトピックリストを
  必要とするため、空の選択は `SinkTopics=""` を生成し、MSK Connect は配備開始から数分後に `POST /connectors` で
  不透明な HTTP 400 を返してコネクタを拒否していました(v0.1.24 のノートを参照)。このガードは、それを、遅く課金の
  発生する配備が試みられる前の早期で実行可能なエラー(「少なくとも 1 つのテーブルを選択してください」)に変えます。
  (*ソース* 側の設定は変更ありません — 空の `table.include.list` はそこでは有効で「すべてのテーブル」を意味します。)

## v0.1.24

### Fixed

- **CDC コネクタの配備: コネクタが実際に RUNNING に到達するよう、CdcDeployRole / タスクロールの IAM を完成させ
  ました。** MSK Connect コネクタの作成は一連の権限を必要とし、それらが少しずつ欠けていて、追加するまではそのたびに
  コネクタの CREATE が失敗していました(または UI がスタックしていました)。稼働中の cdc-stack に対してエンドツー
  エンドで検証済み — Debezium ソースコネクタがいまや RUNNING に到達します。追加した権限:
  - **CdcDeployRole** に `ec2:CreateNetworkInterface` / `DescribeNetworkInterfaces` / `DeleteNetworkInterface` —
    MSK Connect はコネクタの ENI を *呼び出し元の* 資格情報で配置します(CloudTrail で確認: `CreateNetworkInterface` は
    `kafkaconnect.amazonaws.com` によって呼び出されるが、権限付与は配備ロールに対して行われる)。コネクタの
    ServiceExecutionRole でも MSK Connect のサービスリンクロールでもありません。(cdc-stack の
    `ConnectorExecutionRole` に誤って追加された ENI 付与は削除しました — サービス実行ロールには不要です。)
  - CdcDeployRole に CloudWatch Logs の *delivery* アクション(`logs:CreateLogDelivery`、`ListLogDeliveries`、
    `PutResourcePolicy`、…) — コネクタは CloudWatch のワーカーログ配信を有効化し、これは配備ロールを使って
    vended-logs delivery API 経由で設定されます。これらが無いとコネクタは `InvalidInput.WorkerLogsError` で FAILED になり、
    ワーカーログは一切書き込まれませんでした。
  - CdcDeployRole に `kafkaconnect:DescribeConnectorOperation` / `ListConnectorOperations` を、`connector/*` と
    `connector-operation/*` の **両方の** ARN 形状にスコープして付与 — UpdateConnector は非同期であり、そのポーリングは
    どちらの ARN に対しても権限付与され得ます。両方が無いと CDC の再試行がスタックをロールバックさせていました。
  - **タスクロール** そのものに `kafkaconnect:ListConnectors` / `DescribeConnector` — アプリはコネクタの状態を
    ポーリングして CDC UI を駆動します(そしてソースパスからシンクパスへ進めます)。これが無いと AccessDenied が
    静かに握り潰され、実際には RUNNING のコネクタが永遠に「creating…」と表示されていました。
- **DSQL シンクコネクタが RUNNING に到達 — source→MSK→sink→DSQL の完全なパイプラインがエンドツーエンドで検証
  されました。** IAM/インフラが完成した後、シンクは `POST /connectors` で HTTP 400 で失敗していました。根本原因は
  **空の `SinkTopics`** パラメータでした(Kafka Connect のシンクは `topics`/`topics.regex` を必要とするため、空の値は
  登録時に拒否されます)。`SinkTopics` が空だったのは、2 パスの Start がそれを埋めなかったためです(下記の UI 既知の
  問題を参照)。それを `<TopicPrefix>.<db>.<table>` に設定すると、シンクコネクタが作成され稼働します。

### Known issues

- **UI: 「Retry CDC」が配備を実行せずにビューを Prerequisites にリセットすることがあり、** source→sink の 2 パスが
  長いスタックのクリーンアップの後に再開されず、テーブル選択をスキップした Start は `SinkTopics`/`TableIncludeList` を
  空のまま残します(ソースはそれを許容し — すべてのテーブルをキャプチャ — しますが、その後シンクは `POST /connectors` で
  HTTP 400 で失敗します)。フォローアップの UX/ガードレール対応では、テーブルが選択されていないときに CDC の開始を
  ブロックし、空のトピック状態をコネクタ作成時ではなく配備前に表面化すべきです。
  _更新: 空テーブルでの開始はいまやブロックされ、再試行時に CDC ビューが保持されます(v0.1.26)。長いクリーンアップの後の
  2 パス再開が残りの部分です。_

## v0.1.23

### Added / Changed

- **「CDC を開始する前に」という通知が、より親しみやすく、より適切なタイミングになりました。** いまや、どのテーブルが
  ストリーミングされるかを Start ボタンのすぐそばで表示します(例: 「Will stream 3 tables: …」)。そのため「選択を確定して
  ください」を、ユーザーに上へスクロールさせる代わりに、ひと目で確認できます。MSK 容量に関する注意は、新規配備後の最初の
  開始(ハッピーパス — 警報なし)では落ち着いた info のヒントとして表示され、コネクタが実際に以前に存在したことがある場合
  (以前の start/stop、または復元された実行)にのみ warning に昇格します。それは、繰り返しの作成/削除が MSK の返却され
  ない容量を実際に消費し始める時点だからです。文言も「partition quota … exhaust … force a full teardown」ではなく、平易な
  言葉(「MSK の限られた容量であり、再び解放されることはありません」)にしました。

## v0.1.22

### Fixed

- **CDC コネクタの配備が「Access denied for operation 'AWS::KafkaConnect::Connector'」で失敗しなくなりました。**
  `kafkaconnect:CreateConnector` はリソースレベルのサポートがありません(作成時点でコネクタの ARN は存在しません)が、
  CdcDeployRole はそれを `connector/mysql-dsql-cdc-*` の ARN にスコープしていたため、DebeziumSourceConnector の CREATE が
  拒否されていました。それ(および作成時の `TagResource`)は、いまや兄弟の CreateCustomPlugin / CreateWorkerConfiguration と
  同様に `Resource: "*"` に付与されます。他のコネクタ操作はスコープされたままです。
- **CDC コネクタの配備が「not authorized to perform ec2:CreateNetworkInterface」で失敗しなくなりました。** MSK Connect は
  コネクタの ServiceExecutionRole を assume してコネクタのサブネットに ENI を配置しますが、そのロール(cdc-stack の
  `ConnectorExecutionRole`)には EC2 ネットワークインターフェイスの権限がありませんでした。MSK Connect の `EC2NetworkAccess`
  セット(`ec2:CreateNetworkInterface` / `DescribeNetworkInterfaces` / `DeleteNetworkInterface` + attach/detach/permission、
  `Resource: "*"`)を追加し、コネクタが自身の ENI を作成/クリーンアップできるようにしました。(この 2 つは潜在的でした —
  それ以前の CDC の失敗はコネクタの CREATE 段階より前で止まっていたため、コネクタは実際に一度も作成されたことがなかった
  のです。)

### Added / Changed

- **Full-load-only の実行が完了した後、Full Load 手順が CDC を提案するようになりました。** Full-load-only のマイグレーション
  には CDC フェーズがない(「Continue to CDC」ボタンがない)ため、完了時に info の通知が継続的レプリケーションの追加方法を
  説明します: マイグレーションタイプを「CDC only」に変更する(この Full Load のウォーターマークから、すでにロード済みの
  ターゲットへストリーミングし、再スナップショットはしません)。CDC インフラをまず配備する必要があるかもしれない点も添えます。

## v0.1.21

### Added / Changed

- **Migration Plan は、3 択のマイグレーションタイプのタイル一式の代わりに、単一の「Include CDC?」という質問を尋ねる
  ようになりました。** この手順の唯一の永続的な効果は、CDC ストリーミングインフラ(MSK、約 15〜20 分)を早期にプロビジョニング
  するかどうかなので、コミットメントを誇張するのではなく、まさにそれ(Yes / No)を尋ねます — タイプは Data Migration で
  自由に変更でき、Full Load は常に実行されます。No → `FULL_LOAD_ONLY`、Yes → `FULL_LOAD_AND_CDC`。より細かい Full Load + CDC
  対 CDC のみの選択は Data Migration 手順に残ります(Yes を再選択しても CDC のみの選択を上書きしなくなりました)。基盤となる
  `migration_type` の enum、サブ手順、prerequisite、セッションのスナップショットは変更されていません。
- **「Migration type:」バナーは Migration Plan 手順では非表示になりました**(それ以降のすべての手順では連続性のために引き続き
  表示されます)。プラン手順では「Include CDC?」コントロールが真実の源であるため、2 値の決定の上に 3 値のバナー(「Full load +
  CDC」)があるのは冗長で、矛盾しているように読めました。

## v0.1.20

### Fixed

- **Aurora DSQL への接続が、IPv4 のみの Fargate タスクでタイムアウトしなくなりました。** DSQL クラスターのエンドポイントは
  デュアルスタックです(DNS は A レコードと AAAA レコードの両方を返します)が、IPv4 のみのサブネット/ENI(IPv6 CIDR なし、
  IPv6 SG の egress なし)上の Fargate タスクは IPv6 アドレスへの経路を持ちません。glibc は AAAA を先に返すことがあり、
  ドライバ(psycopg/libpq)は到達不能な IPv6 上で `connect_timeout` までブロックし、IPv4:5432 は到達可能であるにもかかわらず、
  UI には「Connection failed: connection timeout expired」として表面化していました。コンテナイメージはいまや、すべての外向き
  名前解決で IPv4 を優先するようになったため(`/etc/gai.conf`: `precedence ::ffff:0:0/96 100`)、`getaddrinfo` は到達可能な
  IPv4 アドレスを先に返し、接続は成功します。本物のデュアルスタックタスクでも無害です(単に IPv4 が先に試されるだけです)。
- **CDC のソースシークレットの再プロビジョニングが、解体後に AccessDenied で失敗しなくなりました。** タスクロールの
  `provision-cdc-source-secret` ポリシーには `secretsmanager:RestoreSecret` が欠けていましたが、upsert は、以前の解体が削除を
  スケジュール(復旧ウィンドウ)した同名のシークレットを、新しい値を書き込む前に復元します。削除後の CDC ソースシークレットの
  再プロビジョニングがいまや成功します。このアクションは `mysql-dsql-migrator/cdc/*` のプレフィックスにスコープされたままです。

### Added / Changed

- **デプロイガイド + スタック詳細フォームの明確化。** 「Specify stack details」は、いまや必須フィールドの表と自己署名証明書の
  1 行コマンドで始まります。デスクトップブラウザのアクセス用の組み合わせ(`AlbScheme=internet-facing` + パブリックな
  `AlbSubnetIds` + `AllowedIngressCidr=<your-ip>/32`)が明記され、`HttpsEgressCidr` は「`0.0.0.0/0` のデフォルトを維持する」
  (PrivateLink のときのみ絞る)と文書化されました。`ServiceSubnetIds` のガイダンスには、VPC にプライベート/NAT サブネットが
  ない場合は ALB のサブネット + `AssignPublicIp=ENABLED` を再利用できると記載しています。

## v0.1.19

### Fixed

- **Validation が、完了した実行を「in progress」(その後リフレッシュすると「not started」)と表示しなくなりました。**
  IN_PROGRESS→DONE への切り替えは Validation 画面でのみ動作するポーリングタイマーによって駆動されるため、実行の途中で
  別の画面へ移動する(例: Data Migration へ)と、ジョブが終了した後も手順が IN_PROGRESS のままスタックし、その後、
  孤立したステータスの照合が完了レポートを「not started」として破棄していました。いまや、実行が実際に終了した
  (レポートが存在する)のに手順が古い IN_PROGRESS で稼働中のジョブが無い場合、**DONE** に照合し、レポートを表示します。

### Added / Changed

- **CDC ライフサイクル + コネクタの状態遷移のアクティビティログ記録。** コントロールプレーンのアクション(CDC インフラの
  deploy / start / stop / delete)およびコネクタの RUNNING/FAILED の遷移は、いまや個別のマイルストーンとしてアクティビティログに
  追記されます(重複排除あり。連続的なラグ/スループットはログではなく、ライブパネルに残ります)。
- **Cut over: 「Steps to cut over」の 1〜6 のランブックが大きくなり、読みやすくなりました**(重要なガイダンスが小さすぎ
  ました) — cut-over のランブックのみにスコープしています。
- **デプロイガイド: 完全な解体順序。** Teardown セクションはいまや、完全な廃止シーケンスを列挙します — コストのかかる
  **cdc-stack** を最初に削除し(「Start over → Delete all CDC infrastructure」経由、または手動の `delete-stack`)、次に
  app-stack、その次に build-stack、そして `mysql-dsql-*` のスタック / Route 53 レコード / ビルドバケットが残っていないことを
  検証します — リソースやコストが後に残らないようにするためです。

## v0.1.18

### Fixed

- **Full Load の再実行が、「Full load + CDC」パターンであっても、CDC が開始する前であれば確定したテーブルを DROP +
  再作成するようになりました。** DROP + 再作成は、パターンが Full-load-+-CDC であるときは常に無効化されていました(そのため、
  CDC 開始前の「Re-run all tables」は、新規にリロードする代わりに冪等にマージし、以前の行を「すでにそこにある」ものとして
  残していました)。この抑制は、いまや CDC が **実際にストリーミングしているか** に応じてゲートされます: CDC 開始前の再実行は
  確定したテーブルを DROP + 再作成し(クリーンなリロード)、能動的にストリーミングしている CDC パイプラインのみが、稼働中の
  シンクとの競合を避けるために安全な冪等の `SKIP_EXISTING` ロード(DROP なし)を強制します。Start-Full-Load の確認は、DROP が
  実際に行われるとき(CDC が稼働中でない)にのみ「will be DROPPED」警告を表示します。(DROP なしのリロードでは行が重複することは
  決してありません — それは `INSERT ... ON CONFLICT (PK) DO NOTHING` です — が、ソースから削除された行が残る可能性があります。
  クリーンなリロードはその曖昧さを取り除きます。)

## v0.1.17

### Fixed

- **「Start / Re-run Full Load」の確認ダイアログが、数秒後に消えなくなりました。** それは定期的に再描画されるコンテンツの
  内部に構築され、ワンショットのフラグ経由で開かれていたため、約 1.5 秒ごとの進捗ポーリングの再描画が、表示された直後に
  それを破棄していました。いまやオンデマンドでトップレベルのクライアントコンテキストで作成・オープンされるため、
  Confirm または Cancel するまで表示されたままになります。

## v0.1.16

### Fixed

- **Full Load の再実行が、カスタマイズされたターゲットスキーマを元に戻さなくなりました。** オブジェクト単位の
  **編集されたターゲット DDL**(例: `TINYINT(1)` → `smallint` の再マップ)は、いまや永続的なセッションのスナップショットに
  永続化され、再接続/再起動時に復元されます。以前は編集がメモリ上にのみ存在していたため、再起動後に「Re-run all tables」を
  実行すると、決定論的な変換からテーブルを再作成し(例: `smallint` を `boolean` に戻す)、範囲外の値が再びロードに失敗して
  いました。再実行の DROP + 再作成は、いまやカスタマイズされた DDL を使用します。

> 注: 復元はセッション ID で照合されるため、再起動をまたいでセッション(とその編集)を安定させるには
> `DSQL_MIGRATOR_STORAGE_SECRET` を設定してください。コンテナの再配備は新しい一時ストレージを使用するため、
> 再配備後は編集を再適用してください。

## v0.1.15

### Fixed

- **Schema Conversion: 「Apply to target」が、いまや REPLACE の確認を確実に表示します。** 確認ダイアログはオブジェクト単位の
  エディタの(ネストされた)スロット内に構築されていたため、ページオーバーレイとして描画されないことがしばしばあり — ボタンが
  無反応に見えていました。いまやトップレベルのクライアントコンテキストで作成され、常に表示されます。
- **Schema Conversion: 遅い適用が「parent slot deleted」でクラッシュしなくなりました。** await 後の UI フィードバック
  (notify / refresh)は、いまや元のクライアントに再入し、ベストエフォートであるため、遅い適用の最中に破棄されたスロットが
  例外を発生させることはありません。
- **UI のバージョン(右上)が、実際にリリースされたバージョンを反映します。** `__version__` は、ハードコードされた値ではなく、
  インストール済みパッケージのメタデータから読み取られるため、ビルドされた各イメージがその真のバージョンを表示します。

### Added / Changed

- **Schema Conversion & Data Migration: Select all / Unselect all** を両方のオブジェクトブラウザに追加し、素早い一括選択を
  可能にしました。
- **Schema Conversion: 「Generate DDL for selected」が生成後にロックされ**、「Reset all」の後に再度有効になるため、再生成が
  常に明白になります(2 度目のクリックが、同じスコープを静かに再実行することがなくなりました)。
- **Data Migration: より明確な事前選択のキャプション** — いくつのテーブルがなぜ(すでにターゲット上に存在するため)事前選択
  されているかを、Select all / Unselect all コントロールとともに示します。
- **隔離(quarantine)された行は、テーブルの失敗として扱われるのではなく、再フレーミングされます。** ロードは成功したが、DSQL の
  ハード制限が拒否した行(例: 値あたり約 1 MiB の制限を超える値)を恒久的にドロップせざるを得なかったテーブルは「Done — quarantined」
  (アンバー)として表示され、実際の再試行可能な失敗(赤)とは区別されます。
- **テーブル単位の Reload。** ちょうど 1 つのテーブルに対して Full Load を再実行します(DONE のものでも) — 例: 過大なソース値を
  修正して、以前に隔離された行がロードされるようにした後 — 他のテーブルはそのまま維持します。
- **隔離された行を受け入れて続行(CDC のオーバーライド)。** Full Load が、恒久的に隔離された行のためだけに未完了である場合、その
  ギャップを承知したうえで、再実行せずに CDC のブロックを解除できます。ギャップは依然として Validation で報告されます。再試行可能な
  実際の失敗は依然としてブロックします(オーバーライドが復旧可能な失敗を隠すことは決してできません)。

## v0.1.14

### Fixed

- **Schema Conversion: 編集が、いまや REPLACE 経由で確実に適用されます(以前はまだスキップされることがありました)。**
  v0.1.13 は自動 REPLACE を、古かったり利用できなかったりする可能性のある UI 側の存在チェックにゲートしていたため、編集された
  オブジェクトが依然として「SKIPPED — already existed; left unchanged」として戻ってくることがありました。編集されたオブジェクトの
  適用は、いまや常に REPLACE の確認を経由します(REPLACE の `DROP ... IF EXISTS` は、まだ存在しないオブジェクトも安全に扱います)ので、
  確認すると編集が反映されます。
- **Schema Conversion: 適用が、開いていた Generated-DDL パネルを折りたたまなくなりました。** 適用後の再描画は、いまやすべてを
  折りたたむ代わりに、各展開の開/閉の状態をオブジェクトごとに保持します。

### Notes

- UI の修正。`:0.1.14` イメージで出荷されます。

## v0.1.13

### Changed

- **Schema Conversion: すでに存在する編集済みオブジェクトの適用が、静かにスキップする代わりに、いまや REPLACE(確認付き)を
  使用します。** 以前は、変換された DDL を編集(例: 列の型を再マップ)してデフォルトの SKIP モードで「Apply to target」をクリックしても、
  すでに存在するターゲットオブジェクトは手つかずのまま残され — 編集が静かに反映されず、唯一のフィードバックは短い SKIPPED トーストのみ
  だったため、「何も起きなかった」ように見えていました。オブジェクト単位の適用は、いまや既存オブジェクトへの編集を検出し、それを
  REPLACE の確認ダイアログ(「DROP して再作成 …」)経由でルーティングするため、確認すると変更が実際に反映されます。編集されていない
  既存オブジェクトは依然としてスキップされ(冪等)、まだ存在しない編集済みオブジェクトは通常どおり作成されます。

### Notes

- UI/挙動の変更。`:0.1.13` イメージで出荷されます。

## v0.1.12

### Changed

- **DSQL がサポートしないソース列は、いまや `bytea` として保存されます — ブロックされたり静かに NULL 化されたりすることは
  決してなく — Full Load と CDC の両方にわたって。** MySQL の空間列(geometry/point/…)を持つテーブルは、以前は Schema Conversion で
  全体が失敗していました(UNSUPPORTED の読み取り専用コメントのプレースホルダー)。いまや:
  - **Schema Conversion** は空間列を `bytea` にマップし、実際の編集可能な `CREATE TABLE` を生成します(MANUAL に分類され、
    「生バイト(WKB)として保存」のノート付き)。それを `text`(WKT)に編集する、列をドロップする、または `bytea` のまま保つことが
    依然として可能です。
  - **Full Load** は列を `ST_AsBinary(col)` 経由で読み取ります → WKB バイト → `bytea`。
  - **CDC**: カスタムの DSQL シンクが Debezium の geometry 論理型(`io.debezium.data.geometry.Geometry`/`Geography`/`Point`)を
    その WKB バイトに変換します → `bytea` — Full Load が書き込むのと **同じバイト**です(FL/CDC の一致。SRID は両方の経路で
    ドロップされ、プレーンな WKB)。予期しない形状はそのままバインドされるため、DLQ へと明示的に失敗します — 静かに NULL 化される
    ことは決してありません。
  - 共有の write contract(`converter.DSQL_WRITE_CONTRACT_CASES`)が geometry → `bytea` を記録するため、Full Load(Python)と
    CDC(Java)の書き込み経路が歩調を合わせたままになります。

### Notes

- CDC の geometry 処理が稼働中のパイプラインに反映されるには、DSQL シンクコネクタのプラグインを再ビルド/再公開する必要があり、
  次のイメージ + プラグインのビルドで出荷されます。

## v0.1.11

### Changed

- **Full Load の値変換が、いまや適用されたターゲットスキーマに従います。** 値変換器は以前、各列のターゲット型を *ソース* の
  MySQL 型から再導出していたため、Schema Conversion で再マップされた列(例: `TINYINT(1)` → `boolean` ではなく `smallint`)は無視され、
  0/1 でない値がテーブル全体を失敗させていました。Full Load はいまや、各値を *適用された* ターゲット型(変換/編集された DDL から
  パースされる)に合わせて変換するため、`smallint`/`integer` に再マップされた列は 0/1 でない値を整数としてロードします。本物の
  boolean 列は影響を受けません。
- **fresh/replace の再ロードが、カスタム再マップされたターゲットスキーマを保存します。** fresh-load の再作成ステップは、いまや
  決定論的な再導出ではなく、適用された(編集された)DDL から DROP + 再作成するため、フルの再ロード時にユーザーの再マップが静かに
  上書きされることはありません。

### Fixed

- boolean の値変換の競合メッセージが、いまやユーザーに、Schema Conversion で列のターゲット型を `smallint`/`integer` に再マップし
  (いまや有効)、テーブルを再試行するよう案内します(ソース側の変更のみを提案していたのから改善しました)。

### Notes

- 新しいコンテナイメージはまだ公開されていません(v0.1.10 とバッチにしています)。ローカルでは UI を再起動して取り込んでください。
  ECS では次のイメージビルドで出荷されます。

## v0.1.10

### Fixed

- **Schema Conversion のプレビュー: 自動変換できないオブジェクトは「Unsupported」とラベル付けされ、「Apply to target」ボタンを
  表示しません。** 特定のプレースホルダー(例: MySQL の空間型)を持つテーブルは、以前は単に「N warning(s)」として表示され、編集可能な
  ままで、Apply ボタンが提供されていました(押しても no-op / SKIP)。プレビューはいまや、(1) オブジェクトのヘッダーに変換の重大度
  (「Unsupported」/「Review needed」)を表面化し、(2) 汎用の未変換ノートだけでなく、**すべての** 非 `CREATE` プレースホルダーを未自動変換
  として扱います: 読み取り専用で、再設計の理由と AI 提案のオプションとともに表示され、適用の対象として提供されることは決してありません。
  これは、適用の経路でそのようなオブジェクトを既に SKIP する v0.1.9 を補完します。

## v0.1.9

### Fixed

- **Schema Conversion: 自動変換できないテーブルは、いまや FAILED ではなく SKIPPED になります。** 変換器が自動変換できなかった
  テーブル(例: MySQL の空間/geometry 列を持つもの。Aurora DSQL には対応する型がありません)を適用すると、変換器がそれに対して
  (`CREATE` ではなく)コメントのプレースホルダーを出力するため、紛らわしい `SchemaApplyError: target DDL must be a CREATE
  TABLE/VIEW/MATERIALIZED VIEW/INDEX statement` が発生していました。そのようなテーブルは、いまや再設計の理由(その評価に一致)とともに
  **SKIPPED** として報告され、適用器に送られることは決してありません。他の選択されたテーブルは通常どおり適用されます。

## v0.1.8

### Fixed

- **CDC の offset-seeder(ギャップの無い Full Load → CDC の引き継ぎ)が、いまや配備できます。** CDC が Full Load のウォーターマーク
  (`SeedOffset`)とともに配備されると、cdc-stack は VPC 内の offset-seeder Lambda とその独自の IAM ロールを作成し、それはカスタム
  リソースによって呼び出されます。assume された `CdcDeployRole` にはこれを行う権限が欠けていたため、配備は `AccessDenied` で失敗して
  ロールバックしていました。`CdcDeployRole` に追加:
  - `function:mysql-dsql-cdc-*` に対する `lambda:*` のライフサイクル(`CreateFunction`/`DeleteFunction`/`InvokeFunction`/…);
  - IAM ロール管理のスコープを `*-ConnectorExecutionRole-*` から `role/mysql-dsql-cdc-*` に拡大し、自動命名される offset-seeder
    ロールもカバーするようにしました;
  - `lambda.amazonaws.com` への `iam:PassRole`(MSK Connect に加えて)。
- **CDC インフラ: MSK Serverless クラスターの作成。** MSK Serverless クラスターの作成は呼び出し元の資格情報で VPC を検証するため、
  assume された `CdcDeployRole` は `ec2:DescribeVpcAttribute`(および `ec2:DescribeAvailabilityZones`)も必要とします。これらが無いと
  配備は `You are not authorized to perform DescribeVpcAttribute` で失敗し、ロールバックしていました。
- **CDC インフラ: コネクタロールの作成 + ロールバックのクリーンアップ。** `logs:DescribeLogGroups`(CloudFormation が `!GetAtt` の
  ために LogGroup の `Arn` を解決する際に呼び出します)にはリソースレベルのサポートが無いため、いまやコネクタのロググループに
  固定されるのではなく、アカウント/リージョンのロググループにスコープされた独自のステートメントになりました。そして MSK Serverless
  クラスターの削除には `kafka:DeleteCluster` が必要です(`DeleteClusterV2` は存在しません) — これが無いとロールバック/解体が
  クラスターを孤立させたままにしていました。
- **不要になった Glue Schema Registry の権限を削除** しました: パイプラインは(v0.1.5 以降)組み込みの JSON コンバータを使用し、Glue
  レジストリを作成しないため、`glue:*` の付与は未使用でした。

### Notes

- デプロイテンプレートのみ(app-stack の IAM)。**コンテナイメージの変更はありません** — 公開されている `:0.1.7` イメージは変更されず、
  デフォルトのままです。

## v0.1.7

### Fixed

- **CDC インフラが、いまや配備されます(cdc-stack)。** assume された `CdcDeployRole` 経由での cdc-stack の配備が、IAM 権限の不足と
  テンプレートのバグにより失敗してロールバックしていました。修正:
  - `CdcDeployRole` の IAM: 特大のテンプレートをプラグインバケットにステージング(`s3:PutObject`/`GetObject`);MSK Connect の
    プラグイン + ワーカー設定のタグ権限(`kafkaconnect:TagResource`/`ListTagsForResource`/`UntagResource`)を、作成アクション
    (リソースレベルのサポートが無い)に対して `Resource: "*"` で付与;そして VPC エンドポイントの権限(`ec2:CreateVpcEndpoint`、…)。
  - `cdc-stack.yaml`: 無効な `!GetAtt ConnectorS3Endpoint.PrefixListId`(`AWS::EC2::VPCEndpoint` にはそのような属性がありません)を
    削除し、EC2 の 256 文字未満 / 制限された文字セットのルールを満たすためにセキュリティグループのルールの説明を短縮しました。

### Changed

- デフォルトの `ContainerImageUri` → 公開されている `:0.1.7` イメージ。

> 注: CDC の **インフラ** 経路はエンドツーエンドで検証済みです。コネクタの開始(「Start CDC」)と offset-seeder
> (ウォーターマーク/ギャップの無い引き継ぎ)の経路は別途強化中です。

## v0.1.6

### Fixed

- **CDC インフラの配備が、公開イメージで動作します。** 「Deploy CDC infrastructure」が実行時に読み取る cdc-stack の
  CloudFormation テンプレート(`deploy/cdc-stack/cdc-stack.yaml`)がコンテナイメージにバンドルされていなかったため
  (Dockerfile がそれをコピーせず、`.dockerignore` が `deploy/` を除外していた)、クリーンなイメージは「Could not read the
  cdc-stack template」で失敗していました。いまやテンプレートはイメージにバンドルされています。

### Changed

- デフォルトの `ContainerImageUri` を公開されている `:0.1.6` イメージに引き上げました(新規の配備が CDC テンプレートの修正を含むように)。

## v0.1.5

### Changed

- **CDC の配備コスト見積もりが、月あたりではなく時間あたりで表示されます**。これは、ツールが CDC パイプラインを(カットオーバー期間の間)
  一時的に使用することに合わせたものです。そして、パイプラインが使用しない **Glue が** 列挙されたコストドライバーから **削除** されました。

## v0.1.4

### Fixed

- **Schema Conversion が、サポートされない空間型で空白にならなくなりました。** MySQL の空間型(`POINT`、`LINESTRING`、`POLYGON`、…)を
  使用するテーブルは、以前は Schema Conversion 手順全体を中断させる `sqlglot` の `ParseError` を発生させていました。この失敗はいまや
  テーブルごとに分離されます: 影響を受けたテーブルは明確な理由(空間列を名指し)とともに `UNSUPPORTED` に分類され、残りのテーブルは
  引き続き変換されます。
- **Migration plan 手順の「Deploy CDC infrastructure」ボタンが、いまや機能します。** クリックは静かな no-op でした。非同期の
  confirm-dialog/deploy ハンドラが `await` なしで呼び出されていた(コルーチンが await されることがなかった)ためです。ハンドラは
  いまや await されるため、確認ダイアログが開き、配備が開始します。

### Changed

- **app-stack のネットワークガードレール。** `AllowedIngressCidr` のガイダンスが明確化され(インターネット向けの ALB → 自分の
  パブリック IP を `x.x.x.x/32` として設定)、`SourceDbSecurityGroupId` / `SourceDbCidr` のうち少なくとも一方を必須とする新しい
  `SourceReachabilityRequired` ルールにより、タスクが常にソース DB への egress を持つようにしました(配備後の静かな「ソースに接続
  できない」を防止)。
- **AI 支援モデルの選択。** `BedrockModelId` は、いまや Anthropic のキュレーションされたドロップダウンになり、タスクロールの
  `bedrock:InvokeModel` のスコープは選択されたモデルから自動的に導出されます。`BedrockModelArns` は任意のオーバーライドになります。
- **`CertificateArn` のテスト経路を文書化しました。** デプロイガイド(EN/KO)が整理されました: より明確な任意のセクション、そして
  パブリック IP / テスト証明書の前提条件が前面に表面化されました。

## v0.1.3

- 以前に公開されたベースライン(ECR Public イメージ `:0.1.3`)。
