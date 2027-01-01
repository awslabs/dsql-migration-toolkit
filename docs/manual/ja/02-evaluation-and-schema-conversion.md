# 2. Evaluation と Schema Conversion

[ユーザーマニュアル](README.md) › 2. Evaluation と Schema Conversion

_言語: [English](../en/02-evaluation-and-schema-conversion.md) | [한국어](../ko/02-evaluation-and-schema-conversion.md) | **日本語**_

Evaluation は、ソースデータベースのうち何が Aurora DSQL に移行でき、何が移行できないかを報告します。オブジェクトごとに必要な作業量も示します。続いて Schema Conversion が Aurora DSQL の DDL を生成します。DDL は編集でき、ターゲットに適用できます。どちらも、データを移行する前に実行してください。

```
Connect → [ 1. Evaluation → 2. Schema Conversion ] → 3. Data Migration → 4. Validation → 5. Cut over
```

どちらのステップも、ソースは読み取るだけです。ターゲットが変わるのは、DDL を適用したときだけです。手順は MySQL ソースでも PostgreSQL ソースでも同じです。違いがある場合は、注記や表で示します。

**トピック**

- [2.1 Evaluation — 互換性の評価](#21-evaluation--互換性の評価)
- [2.2 Schema Conversion — DSQL DDL の生成・適用](#22-schema-conversion--dsql-ddl-の生成適用)
- [2.3 型マッピング (リファレンス)](#23-型マッピング-リファレンス)
- [2.4 検出結果リファレンス](#24-検出結果リファレンス)
- [2.5 AI アシスト (オプション)](#25-ai-アシスト-オプション)

## 2.1 Evaluation — 互換性の評価

Evaluation は、ソースのスキーマとターゲットの既存オブジェクトを読み取り、互換性レポートを表示します。ソースにもターゲットにも変更を加えません。テーブルのスキャンも行いません。

ソースで読み取る範囲は、エンジンによって異なります。

- **MySQL**: **Connect** で指定したデータベース。空欄にした場合は、すべてのデータベース。
- **PostgreSQL**: 接続先データベースの、システムスキーマを除くすべてのスキーマ。

タイムゾーンなど、アプリケーションの動作に影響するサーバー設定も読み取ります。読み取った設定は、Evaluation 画面のソースオブジェクト数の下にある **Source server settings** に表示されます。MySQL では、`0000-00-00` のようなゼロの日付をソースが保持できるかどうかは `sql_mode` で決まります。Aurora DSQL には、これに相当する値がありません (`ZERO_DATES`、[§6.2](06-limitations.md#62-移行プロセスの制限))。

**評価を実行するには**

1. 移行ユーザーに [§1.1](01-setup.md#11-前提条件) の権限を付与します。
2. **Evaluation** ステップを開きます。最初の評価は自動で始まります。実行が失敗した場合やキャンセルした場合は **Run evaluation** を、新しいレポートを作る場合は **Re-run evaluation** を選択します。
3. [レポートを読み](#レポートを読む)、必要な対応を行います ([レポートの活用方法](#レポートの活用方法))。

実行を止めるには、**Cancel evaluation** を選択します。読み取り中のテーブルが終わった時点で停止します。Evaluation を再実行した場合、新しい実行が成功するまでは前回のレポートが画面に残ります。

### オブジェクトの分類

分類は、そのオブジェクトにどの程度の作業が必要かを表します。画面にはラベルが表示されます。エクスポートしたレポートには、括弧内の値が表示されます。

| 分類 | 意味 | 必要な作業 |
|---|---|---|
| **Automatic** (`AUTO`) | 何もしなくても変換されます。 | ありません。 |
| **Review needed** (`MANUAL`) | 変換されますが、失われるものや動作が変わるものがあります。`ENUM` 列がその例です。 | 検出結果ごとに対応を決めます。 |
| **Unsupported** (`UNSUPPORTED`) | そのままでは移行できません。主キーのないテーブルやスケジュールイベントがその例です。 | 移行する前に、ソースを変更するか、データベースの外で作り直します。 |

トリガー、関数、プロシージャも、通常は **Review needed** になります。ただし、ツールはこれらを移行しません。ターゲットに自分で作り直してください。

1 つのオブジェクトに複数の検出結果が付くことがあります。その場合は、すべてがオブジェクトの下に一覧表示されます。オブジェクトの分類は、その中で最も重いものになります。検出結果がないオブジェクトは **Automatic** です。

検出結果には **Recommended** の注記もあります。これは Aurora DSQL でうまく運用するための助言で、対応しなくても変換は正しく行われます。注記は、オブジェクトの分類、工数、準備度スコアに影響しません。

### レポートを読む

レポートは次の部分で構成されます。

| レポートの部分 | 内容 |
|---|---|
| **Migration readiness** | オブジェクトごとの作業量を表す 0〜100 のスコアと、そのラベルである *バンド*。 |
| **Compatibility by object kind** | オブジェクトの種類ごとの、**Automatic**、**Review needed**、**Unsupported** の数。 |
| **Findings** | 検出結果ごとの、該当するオブジェクトの数。検出結果を選択すると、そのオブジェクトだけが一覧に表示されます。 |
| **Objects by importance (most critical first)** | 種類別にまとめたすべてのオブジェクト。展開すると、検出結果と工数が表示されます。 |
| **Classification** と **Estimated manual effort** のフィルター、検索ボックス | 条件に一致するオブジェクトだけを表示します。検索ボックスには、オブジェクト名またはルール ID を入力します。 |
| **Target analysis (Aurora DSQL)** | **Objects already exist on target** と **Names held on the target by another object**。既存のオブジェクトをスキップするか置き換えるかは、適用時に選びます。 |
| **Export:** の **HTML**、**JSON**、**Text** | すべてのオブジェクトとターゲット分析を含むファイル。サーバー設定と AI の出力は含まれません。 |

オブジェクトを展開すると、次の内容が表示されます。

- 検出結果ごとの **Risk** と **Recommendation**。助言の場合は、**Risk** の代わりに **Note** が表示されます。
- 工数。**Simple (< 2h)**、**Medium (2–6h)**、**Significant (> 6h)** のいずれかです。

エクスポートしたファイルが扱うのは互換性です。各オブジェクトがどう変換されるかは、[変換レポート](#変換レポートをダウンロードする) で確認できます。

**Evaluation では確認できないもの。** アプリケーションやそのドライバーは、`SET sql_mode` や `SET TIME ZONE` などで、自分のセッションの設定を変更できます。こうした設定は自分で確認してください。

#### 準備度スコア

スコアは、所要時間の見積もりではなく、作業の優先順位付けと計画に使ってください。スコアが 100 なら、すべてのオブジェクトが自動で変換されます。確認や作業が必要なオブジェクトが 1 つでもあれば、スコアは 100 未満になります。

そのようなオブジェクトには、重みが付きます。Simple は 1、Medium は 3、Significant は 7 です。見積もりのない **Unsupported** のオブジェクトは Significant として数えます。スコアは、この重みの合計を最悪の場合と比べた値です。最悪の場合とは、すべてのオブジェクトが Significant であることを指します。

たとえば、10 個のオブジェクトのうち 1 個が Medium で、残りが **Automatic** だとします。合計は 3、最悪の場合は 70 なので、スコアは 96 です。

バンドは、通常はスコアで決まります。ただし、次の表の最初の 2 つは例外です。

| バンド | 条件 |
|---|---|
| **Blocked** (赤) | ターゲットデータベースが、テーブル 1,000 個、スキーマ 1,000 個、ビュー 5,000 個のいずれかの上限を超える場合。スコアは関係ありません。ターゲットの既存オブジェクトも数に含まれます。 |
| **Unsupported objects** (黄) | **Unsupported** のオブジェクトが 1 つ以上あり、スコアが 70 以上の場合。 |
| **Ready** (緑) | スコアが 90 以上で、**Unsupported** がない場合。 |
| **Low effort** (緑) | スコアが 70〜89 で、**Unsupported** がない場合。 |
| **Moderate effort** (黄) | スコアが 45〜69 の場合。 |
| **Significant effort** (黄) | スコアが 1〜44 の場合。 |
| **High effort** (赤) | スコアが 0 の場合。 |

### レポートの活用方法

バンドが **Blocked** の場合は、まずデータベースの上限の問題を解決してください。その後、次の順に進めます。

1. **Unsupported** (`UNSUPPORTED`) の項目をすべて解決します。これらは移行を妨げます。ソースを変更するか、データベースの外で作り直す計画を立ててください。
2. **Review needed** (`MANUAL`) の項目について、それぞれ対応を決めます。違いを受け入れるか、Schema Conversion でターゲット DDL を変更するか、切り替えの前にアプリケーションを変更します。トリガーとルーチンは、ターゲットに自分で作り直す計画を立ててください。
3. レポートに `OVERSIZED_LOB` がある場合は、変更を加える前に、該当する大きなテキスト列、バイナリ (LOB) 列、JSON 列のサイズを確認します。Data Migration の前提条件チェックまたは **Check sizes** を使います ([§13.5](13-excluding-tables-and-columns.md#135-特大-lob-の候補と-check-sizes))。

1 MiB の上限を超える値があった場合は、次のどちらかを行います。なければ、この検出結果への対応は不要です。

- その内容を Amazon S3 などの外部ストレージに移します。
- その列を除外します。ツールは、除外した列に NULL を書き込みます。

検出結果ごとの対処は [§2.4](#24-検出結果リファレンス) にあります。

> [!TIP]
> 1 つの修正が多くのオブジェクトに当てはまることがよくあります。該当するオブジェクトを一覧表示するには、**Findings** で検出結果を選択します。

## 2.2 Schema Conversion — DSQL DDL の生成・適用

**スキーマを変換するには**

1. **Object browser** では、最初はすべてのオブジェクトが選択されています。ターゲットに作成しないものの選択を外します。
2. **Preserve foreign keys** をオンのままにするか、オフにします ([外部キー](#外部キー))。
3. **Generate DDL for selected** を選択します。
4. テーブルごとに主キー戦略を選びます ([主キー戦略を選ぶ](#主キー戦略を選ぶ))。Aurora DSQL にテーブルを作成した後は、キーを変更できません。
5. 各オブジェクトの DDL と **Conversion warnings** を確認します。検出結果で求められている箇所は、DDL を編集します。
6. DDL を適用します ([確認・編集・適用](#確認編集適用))。

次の操作もできます。

- **選択からやり直すには**、**Reset all** を選択します。生成した DDL と編集内容は破棄されます。
- **ターゲットのテーブルがすでにある場合は**、**Skip conversion & continue to Data Migration** を選択します。この場合、Data Migration は、ターゲットにテーブルがあるものだけをロードします。
- **一部のテーブルや列のデータを移行しない場合は**、Data Migration の **Exclude tables & columns...** を使います ([第 13 章](13-excluding-tables-and-columns.md))。除外した列も Aurora DSQL には作成されます。ツールが書き込む行では、その列はすべて NULL になります。

### 変換で自動的に行われること

MySQL のスキーマは、Aurora DSQL が受け付ける PostgreSQL の構文に変換されます。PostgreSQL のスキーマは、ほぼそのまま保たれます。列の型については [§2.3](#23-型マッピング-リファレンス) を参照してください。

**両方のエンジンに共通:**

| スキーマの要素 | 変換の結果 |
|---|---|
| 既定値 | 引き継がれます。Aurora DSQL に相当するものがない既定値は破棄され、報告されます (`DEFAULT_DROPPED`)。 |
| `CURRENT_TIMESTAMP` など、現在時刻を読む既定値 | ソースのタイムゾーンで書き込まれます ([ソースのタイムゾーンとサーバー設定](#ソースのタイムゾーンとサーバー設定))。 |
| インデックス | 行をロードする前に、テーブルと一緒に作成されます。構築はバックグラウンドで行われます。 |
| 外部キー | 保持され、ロードの後に適用されます ([外部キー](#外部キー))。 |
| `CHECK` 制約 | 引き継がれません (`CHECK_CONSTRAINT_DROPPED`)。 |
| パーティショニング | 削除されます。パーティションは 1 つのテーブルにまとまります。 |
| 名前 | 引用符で囲み、元の綴りのまま保たれます (`MIXED_CASE_IDENTIFIERS`)。 |
| トリガー、ルーチン、イベント | 移行されません。 |

**MySQL のみ:**

| スキーマの要素 | 変換の結果 |
|---|---|
| 複数のデータベース | 1 つの Aurora DSQL データベースの中で、それぞれが 1 つのスキーマになります。 |
| `ON UPDATE CURRENT_TIMESTAMP` | 引き継がれません。 |
| 生成列 | 通常の列になります。値はコピーされますが、切り替え後は計算されません。 |
| FULLTEXT インデックスと SPATIAL インデックス | 作成されません。 |
| 現在時刻を読むビュー | ソースのタイムゾーンの時刻を読みます。 |

**PostgreSQL のみ:**

| スキーマの要素 | 変換の結果 |
|---|---|
| `STORED` 生成列 | 保持され、Aurora DSQL が値を計算します。書き込みではこの列を省く必要があります。Full Load と CDC もこの列を省きます。 |
| `VIRTUAL` 生成列 | 通常の列になります。値はコピーされますが、切り替え後は計算されません。 |
| GIN インデックスと GiST インデックス | btree インデックスになります。元と同じ検索には使えなくなります。 |
| `UNIQUE … NULLS NOT DISTINCT` インデックス | `NULLS NOT DISTINCT` を保持します。 |

#### MySQL の生成列を Aurora DSQL でも計算させる

適用する前に、変換した式を `GENERATED ALWAYS AS (…) STORED` としてターゲット DDL に追加します。後からは追加できません。Aurora DSQL は、生成列を通常の列に変えることはできますが、既存の列を生成列にすることはできません。

#### ビュー

フラグが付いたビューは、適用する前にソースと並べて比較してください。

**MySQL のビュー** は、MySQL の日付、文字列、数値、JSON の動作も含めて変換されます。

- ツールが再現できないビュー (`VIEW_NOT_CONVERTED`) や、結果が変わるビューにはフラグが付きます。
- 列リスト、チェックオプション、`SQL SECURITY INVOKER` は保持されます。
- Aurora DSQL がそのビューを通して書き込めない場合は、`WITH CHECK OPTION` が省かれ、ビューにフラグが付きます。結合、`GROUP BY`、`DISTINCT`、集約を含むビューや、そのようなビューを読むビューが該当します。これらのビューは、Aurora DSQL では読み取り専用になります。

**PostgreSQL のビュー** は、PostgreSQL が保存している定義のままコピーされます。

- `check_option`、`security_invoker`、`security_barrier` の各オプションは保持されます。
- `FOR SHARE` と `FOR NO KEY UPDATE` は `FOR UPDATE` になります (`VIEW_ROW_LOCK_REWRITTEN`)。
- 型が変わった列を読むビューにはフラグが付きます (`VIEW_REMODELLED_COLUMN`)。
- `COLLATE "en_US"` のように、Aurora DSQL にない照合順序を使うビューにはフラグが付きます (`VIEW_UNSUPPORTED_SQL`)。適用する前に、ターゲット DDL から `COLLATE` を削除してください。

### 主キー戦略を選ぶ

適用する前に、各テーブルのカードで **Primary key** の戦略を選びます。後からキーを変えるには、CDC を停止し、**Replace** を使ってテーブルを再ロードする必要があります ([最終状態](#最終状態))。

戦略を選び直すと、テーブルの DDL が生成し直されます。その DDL を編集していた場合、ツールは編集を破棄する前に確認を求めます。

| 戦略 | Aurora DSQL でキーを生成するもの | 選べる条件 |
|---|---|---|
| **Server-generated (IDENTITY)** | Aurora DSQL | ソースが値を生成する、1 列のキー。キーが `bigint` に収まる場合は、これが既定です。 |
| **Keep source PK** | なし | 常に選べます。上記以外のキーでは、これが既定です。 |
| **Composite key** | なし | キーの先頭に置ける、値の種類が多い列がテーブルにある場合。 |

#### Server-generated (IDENTITY)

MySQL の `AUTO_INCREMENT` キーと、PostgreSQL の `serial` キーまたは identity キーのための戦略です。キーは、キャッシュ付きの `bigint` identity になります。Full Load はソースの ID をそのまま保ちます。新しい ID には欠番が生じ、順序も厳密ではありません。

**このキーを参照する `numeric` 列または `boolean` 列も `bigint` になります。** Aurora DSQL は、`numeric` 列や `boolean` 列から `bigint` 列への外部キーを拒否します。MySQL の `BIGINT UNSIGNED` 列と `TINYINT(1)` 列、PostgreSQL の `numeric` 列が該当します。

- 変わる列は、カードと **Conversion warnings** に表示されます。値が 9,223,372,036,854,775,807 を超える行はロードされません。
- このキーを参照するテーブルも、もう一度適用します。Aurora DSQL にすでに存在する場合は **Replace** を使います。**Replace** はテーブルの行を削除します。すでにロードしたテーブルでは、代わりに **Reload specific tables** で **Drop & reload** を選択します。
- 編集した DDL は、ツールが変更しません。カードに表示された列を、DDL で `bigint` に変更します。

外部キーの型が一致しない場合、前提条件チェックが失敗し、ロードは開始されません。Aurora DSQL に外部キーが不要な場合は、型を変える代わりに **Preserve foreign keys** をオフにします。この設定は、すべての外部キーに適用されます。

Full Load ですでにロードしたテーブルについては、前提条件チェックは警告するだけです。DDL で型を修正します。その後、**Reload specific tables** で **Drop & reload** を選択し、テーブルをロードし直します。**Full load + CDC** では、CDC を開始する前に行います。

**CDC only** では、前提条件チェックは Aurora DSQL にある型を調べ、警告するだけです。この場合、**Replace** は使わないでください。テーブルの行が削除されますが、CDC only には、ロードし直すための Full Load ステップがありません。移行タイプを **Full load + CDC** に切り替え、**Drop & reload** でテーブルをロードします。

Full Load が完了した後と切り替え時に、ツールは各 identity をロード済みの ID より先に進めます。そのため、切り替え後にアプリケーションが最初に行う挿入は、既存の ID と衝突しません ([§3.4](03-full-load.md#34-バッチ化冪等並列数を制限したロード)、[§10.4](10-cut-over.md#シーケンスを進める))。

**MySQL ソースでは**、次の 3 つの挿入方法がこれまでどおりには動作しません。アプリケーションを変更してください。

- キーに明示的に `NULL` や `0` を指定しても、ID は生成されません。
- `LAST_INSERT_ID()` はありません。代わりに `RETURNING` を使います。
- アプリケーションが自分で ID を指定しても、identity は進みません。

#### Keep source PK

キーの型は変わらず、Aurora DSQL では値が生成されません。ソースがキーを生成していた場合は、アプリケーションが挿入のたびに値を指定する必要があります。

MySQL の `BIGINT UNSIGNED` の `AUTO_INCREMENT` キーでも、これが既定です。`bigint` ではすべての値を保持できないためです。

#### Composite key

**Leading column (high-cardinality)** で選んだ列が、キーの先頭に入ります。たとえば、キー `id` は `(customer_id, id)` になります。これにより、書き込みがパーティションに分散します ([§7.1](07-performance-and-tuning.md#主キー戦略--ホットパーティションの回避))。

- アプリケーションのクエリ、結合、upsert では、キーの全列を使う必要があります。元のキーの一意性は、UNIQUE インデックスで保たれます。
- 値が決して変わらない列を選んでください。ツールはこれを確認できません。
- CDC を使う場合は、キーの列を除外しないでください。

### 外部キー

Aurora DSQL は外部キーを強制します。ツールは、既定で外部キーを保持します (**Preserve foreign keys**)。**Schema Apply の直後にターゲットに外部キーがないのは正常です。** ツールは、データのロードが終わった後に外部キーを適用します。ロード中は子の行が親の行より先に届くことがあり、強制された外部キーがあると拒否されるためです。

各テーブルの外部キーは、読み取り専用のペイン **Foreign keys — applied by a separate action, not at Schema Apply** に表示されます。

**適用するタイミング:**

- **Full load only**: ロードが終わった後、Data Migration ステップで **Apply foreign keys** を実行します。ロードの一部として自動で適用されることはありません。
- **CDC**: Cut over ステップで、最終ドレインの後、アプリケーションの接続先を変更する前に適用します ([§10.4](10-cut-over.md#外部キーを適用する))。この操作は再実行しても安全です。

**先に追加し、後で検証する。** ツールは各キーを `NOT VALID` として追加します。Aurora DSQL が受け付けるのは、この形だけです。追加は、子テーブルのサイズにかかわらず数秒で終わります。この時点から、新しい書き込みはすべて検査されます。続いて Aurora DSQL が、ロード済みの行をバックグラウンドで検証します。

**追加する前に数えるキー。** 次の 2 つの場合、ツールは親の行がない子の行をあらかじめ数えます。

- 外部キーが参照する列が除外されている場合。
- 親テーブルまたは子テーブルが移行の対象でない場合。

該当する行が見つかると、そのキーはスキップされます。理由と行数は注記に表示されます。

**検証が失敗したとき。** ロード済みの行の一部が、Aurora DSQL にない親の行を参照しています。キーは `NOT VALID` のまま残り、違反する新しい書き込みを引き続き拒否します。該当する行を修正するには、次のようにします。
1. キーに違反する行の数を確認し、画面に表示されたクエリを実行して該当する行を一覧表示します。
2. Aurora DSQL で行を修正します。1 トランザクションあたり最大 3,000 行です。不足している親の行を追加するか、既存の親または NULL を参照するように変更するか、行を削除します。
3. **Validate again** を選択します。

#### 外部キーに関する考慮事項

- **コスト。** 外部キーを強制すると、関係するテーブルへの書き込みのたびに読み取りが増えます。書き込みの多いテーブルは、先にベンチマークを行ってください。競合が起きると、エラー `40001` が返ります。アプリケーションでトランザクションを再試行してください。
- **カスケード。** `CASCADE`、`SET NULL`、`SET DEFAULT` のアクションで変更される行も、1 トランザクションあたり 3,000 行の上限に数えられます。これを超えると失敗します。親が持つ子の行の数に上限がない場合は、`NO ACTION` または `RESTRICT` を使ってください。
- **自分で追加・名前変更したキー。** 編集した DDL のキーも、ほかのキーと同じように適用され、検証されます。Aurora DSQL は、引用符のない名前を小文字で保存します。たとえば `FK_Orders_Cust` は `fk_orders_cust` になります。
- **PostgreSQL ソース。** 宣言されている句は保持されます。`MATCH FULL`、`DEFERRABLE`、`ON DELETE SET NULL (…)` の列リストなどです。
- **PostgreSQL 18 ソース。** `NOT ENFORCED` または `PERIOD` を付けて宣言されたキーは作成されません (`PG_FK_NOT_ENFORCED`、`PG_FK_PERIOD`)。
- **整合性をアプリケーションで強制する場合は、** **Preserve foreign keys** をオフにします。ツールは外部キーを作成しなくなります。ただし、Validation は孤児行 (親の行がない子の行) を引き続き検査します。この選択は、再接続しても保持されます。

#### CDC での MySQL のカスケード

MySQL のカスケードによる子の行の変更は、CDC では複製されません。そのため、ターゲットに孤児行や古い子の行が残ることがあります (`FK_CASCADE_CDC_GAP`、**Review needed**)。

対象になるのは、`CASCADE`、`SET NULL`、`SET DEFAULT` を指定した `ON DELETE` と `ON UPDATE` です。MySQL はこれらのアクションをエンジン内部で実行し、子の行の変更をバイナリログに書き込みません。次のどちらかを行ってください。

- アクションを、子の行を変更する明示的な文に置き換えます。
- 最後の比較の前に、ソースへの書き込みを止めます。

#### 切り替えを保留させるキー

MySQL ソースで CDC を使う場合、**I've cut over to DSQL** は、次のキーが検証されるまで待ちます。この検査なしで切り替えることを選んだ場合は待ちません ([§10.4](10-cut-over.md#外部キーを適用する))。

- 前述のカスケードアクションを持つキー。
- MySQL のほうが Aurora DSQL よりも緩く一致を判定するテキスト列のキー。大文字と小文字を区別しない照合順序や、末尾の空白を無視する PAD SPACE の照合順序を持つ列が該当します。`VARCHAR` に `utf8mb4_bin` を使っている場合がその例です。

### 確認・編集・適用

DDL を生成すると、画面に次の内容が表示されます。

- **各オブジェクト:** 開くと、ソースの DDL と Aurora DSQL の DDL が並んで表示され、変更箇所が強調表示されます。**Conversion warnings** と **Recommendations** も表示されます。
- **長い一覧:** テーブルとビューは、1 ページに 50 個ずつ表示されます。**Expand all on this page** を選択すると、そのページのオブジェクトがすべて開きます。オブジェクトを探すには、フィルターに名前または状態を入力します。たとえば、*Review needed* や *failed* と入力します。フィルターを使っても、適用されるオブジェクトは変わりません。
- **Export report:** の **HTML** / **JSON**: **Expand all** の横にあります。[変換レポート](#変換レポートをダウンロードする) をダウンロードします。

CDC がターゲットに書き込んでいる間は適用できません ([最終状態](#最終状態))。

**ターゲット DDL を編集するには**

1. オブジェクトの **Edit** を選択し、ターゲット DDL を変更します。たとえば、`TINYINT(1)` 列は `boolean` になります。0 と 1 以外の数値を保持している場合は、`smallint` に変更します。
2. **Done** を選択します。編集を破棄するには、**Reset to generated** を選択します。

AI アシストをオンにしていれば、AI DBA が変更の下書きを作成できます ([§2.5](#25-ai-アシスト-オプション))。

**生成したすべてのオブジェクトを適用するには**

1. **Apply generated DDL to target** カードの **When an object already exists on the target** で、既存のオブジェクトの扱いを選びます。
   - **Skip if the object already exists** (既定) は、既存のオブジェクトをそのまま残します。
   - **Replace existing objects (destructive)** は、既存のオブジェクトを削除して作り直します。
2. **Apply all N generated objects to target** を選択します。
3. 置き換えを選んだ場合は、削除されるオブジェクトの一覧を確認し、**Confirm replace** を選択します。
4. **Apply results** を確認します。適用の実行中から、各オブジェクトが作成、スキップ、失敗のどれになったかが表示されます。結果が 50 件を超えると、失敗したオブジェクトが先に表示されます。失敗したオブジェクトの DDL を修正し、**Retry failed (N)** を選択します。

**オブジェクトを 1 つだけ適用するには**、そのオブジェクトの **Apply to target** を選択します。すでに存在する場合は、**Replace**、**Skip**、**Cancel** のどれにするかを確認されます。DDL を変更した後にテーブルを再適用するには、**Replace** を使います。

> [!WARNING]
> Replace は、テーブルの行を削除します。置き換えるテーブルとビューのトリガーも削除します。

確認画面には、削除されるトリガーが一覧表示されます。それぞれの `CREATE TRIGGER` もコピーできます。これらは、データのロードが終わった後に実行してください。CDC を使う移行では、切り替え時に、最終ドレインの後で実行します。

**名前に大文字を含むビューを v0.1.570 以前で作成した場合は**、小文字の名前のコピーも存在することがあります。たとえば、`shop."V_Orders"` のほかに `shop.v_orders` があります。Replace はこのコピーを削除し、作り直しません。一覧に表示されたコピーのトリガーでは、`ON` の後にビュー本来の名前を書いてください。

### 変換レポートをダウンロードする

**Generate DDL for selected** の後、生成した各テーブルとビューがどう変換されるかをまとめたレポートをダウンロードできます。レポートには、DDL の編集内容と主キーの選択も反映されます。

**Generated DDL** の行にある **Export report:** で、**HTML** または **JSON** を選択します。HTML は読んだり共有したりするためのもので、JSON はツールで処理するためのものです。適用の実行中はボタンを使えません。

レポートには次の内容が含まれます。

- **テーブルごと:** ソースとターゲットの名前、DDL、**Conversion warnings**、**Recommendations**。テーブルが作成されない場合は、その理由。
- **主キー:** 値の生成方法と、その戦略を自分で選んだかどうか。
- **列:** ソースとターゲットそれぞれの型、NULL 許容、既定値と、既定値が破棄された理由。生成列が生成列のまま残るかどうかと、比較の動作が変わる照合順序も示します。MySQL の `ON UPDATE CURRENT_TIMESTAMP` は、引き継がれないものとして記載されます。
- **インデックス:** 各インデックスと、作成されない場合の理由。
- **外部キー:** 各キーとそのアクション、ロードの後に追加されるかどうか、作成されない場合の理由。
- ソースの **CHECK 制約**。
- **ビュー:** 生成した各ビュー。
- **移行されないオブジェクト (ソース全体が対象):** トリガー、ルーチン、イベント。PostgreSQL では、拡張機能、独立したシーケンス、行レベルセキュリティ、データベースの照合順序も含みます。
- **Data Migration で除外した列** ([第 13 章](13-excluding-tables-and-columns.md)): 生成したテーブルのものは、エクスポート時点の状態で一覧表示されます。ほかのテーブルのものは件数で示されます。

レポートのヘッダーは、適用がどこまで進んだかを示します。

| ヘッダー | 意味 |
|---|---|
| **Not applied yet** (`NOT_APPLIED`) | レポートの内容は、これから Apply が実行する DDL です。 |
| **Applied in this session** (`APPLIED`) | 各オブジェクトの結果 (作成、スキップ、失敗) が表示されます。**changed since applied** は、適用した後に DDL が変わったことを示します。 |
| **Applied before the app restarted** (`APPLIED_BEFORE_RESTART`) | このステップは適用済みです。オブジェクトごとの結果は、再起動すると残りません。 |
| **Schema Conversion was skipped** (`STEP_SKIPPED`) | **Skip conversion & continue to Data Migration** を選びました。レポートの内容は、ツールが適用するはずだった DDL です。 |

**スキップ** (skipped) されたオブジェクトは、Apply が変更しなかったオブジェクトです。レポートには、次のどちらかの理由が示されます。
- ターゲットにすでに存在していた。この場合、レポートが説明するのはツールの DDL であり、既存のオブジェクトではありません。
- Apply が DDL を実行しなかった。ツールが作成しないテーブルや、確認しなかった Replace が該当します。

**適用する前のレポートも**、すでに存在するオブジェクトについてはツールの DDL を説明します。**Skip if the object already exists** を選んでいる場合、すべてのオブジェクトを適用しても、既存のオブジェクトはそのまま残ります。DDL を編集したオブジェクトは、そのオブジェクトの **Apply to target** を使うと、確認の後に置き換えられます。

**JSON の最上位のキー** は次のとおりです。

- レポートに関するもの: `format`、`format_version`、`metadata`、`source`、`target`、`options`、`apply`、`scope`、`summary`。
- オブジェクトに関するもの: `tables`、`views`、`additional_views`、`not_migrated`、`column_exclusions`。`additional_views` には、編集した DDL が作成するビューが入ります。
- 存在しないキーは null、false または空を意味します。例外は `exists_on_target` です。このキーがない場合は、ツールが把握していないことを意味します。

レポートは、AI の出力、認証情報、行データを含みません。ファイル名は `schema_conversion_report_<database>_<YYYYMMDD-HHMMSS>.html` (または `.json`) です。ソースのデータベース名 (またはホスト名) と、UTC のエクスポート時刻が入ります。

### 最終状態

Schema Conversion が終わると、ターゲットのスキーマは確定します。Full Load はこのスキーマに行を書き込み、CDC は行の変更を反映します。その後にソースで行ったスキーマの変更は、CDC では**反映されません**。

- **CDC の実行中にソースのスキーマを変更した場合は**、対応する変更を Aurora DSQL に自分で行います。CDC の実行中は Apply と **Replace** がブロックされるため、ここでは再適用できません。どのブラウザーから開始したものでも、Full Load がそのテーブルに書き込んでいる間は **Replace** がブロックされます。
- **型やキーを変更するには**、CDC を停止し、ここで **Replace** を使ってから、テーブルを **Drop & reload** します ([§4.2](04-cdc-and-dsql-constraints.md#42-cdc-は-スキーマ-ではなく-データ-を複製する--重要))。

### アプリケーションのクエリを確認する

Schema Conversion が変換するのはスキーマだけです。アプリケーションが送る SQL は変換しません。ソースのクエリを変換したり、ターゲットで読み取り専用でテストしたりするには、サイドバーの **Query Converter** を使います ([第 9 章](09-query-validation.md))。AI アシストをオンにしていれば、クエリのチューニングもできます。

どちらのエンジンでも、`SELECT … FOR UPDATE` 文を確認してください。Aurora DSQL は楽観的同時実行制御を使うため、動作が変わります。

## 2.3 型マッピング (リファレンス)

次の表は、ソースの列の型ごとに、Schema Conversion がどの型を使うかを示します。ソースエンジンの節を参照してください: [MySQL](#mysql--aurora-dsql) または [PostgreSQL](#postgresql--aurora-dsql)。

**分類** の列は、エクスポートしたレポートの分類です。AUTO は **Automatic**、MANUAL は **Review needed**、UNSUPPORTED は **Unsupported** を表します ([§2.1](#オブジェクトの分類))。その後に、検出結果のルール ID が続きます。

キー、インデックス、列、値のサイズの上限については、[§6.1](06-limitations.md#61-aurora-dsql-の機能制限スキーマがこれらに適合している必要があります) を参照してください。

### MySQL → Aurora DSQL

Full Load と CDC は、どの値も同じように格納します。CDC は MySQL のすべての型に対応しています。

**値が新しい型に収まらない場合**、Full Load はそのテーブルを失敗にします。CDC はその行を *dead letter* にします。つまり、その変更を取り分けて、ターゲットには書き込みません。`2` を保持する `TINYINT(1)` や、負の `TIME` がその例です。

MySQL の表示幅 (`INT(11)`) と `ZEROFILL` は、数値の表示方法を変えるだけなので削除されます。

#### 整数型

<!-- type-map: mysql -->
| MySQL の型 | Aurora DSQL の型 | 分類 | 知っておくべきこと |
|---|---|---|---|
| `TINYINT`, `TINYINT UNSIGNED` | `smallint` | AUTO | PostgreSQL には 1 バイトの整数型がありません。 |
| `TINYINT(1)` (`BOOL`, `BOOLEAN`) | `boolean` | MANUAL `TINYINT_BOOLEAN` | `0` と `1` は `false` と `true` になります。それ以外の値は拒否されます。**Server-generated (IDENTITY)** のキーである列と、そのキーを参照する列は、代わりに `bigint` になり、数値をそのまま保ちます。`TINYINT(1) UNSIGNED` は通常の `smallint` です。 |
| `SMALLINT` | `smallint` | AUTO | |
| `SMALLINT UNSIGNED`, `MEDIUMINT`, `MEDIUMINT UNSIGNED`, `INT` (`INTEGER`) | `integer` | AUTO | すべての値が収まるように、必要に応じて大きい型になります。 |
| `INT UNSIGNED`, `BIGINT` | `bigint` | AUTO | |
| `BIGINT UNSIGNED` | `numeric(20,0)` | AUTO | 18,446,744,073,709,551,615 までのすべての値を保持できます。 |
| `BIT(n)` | `smallint`、`integer`、`bigint`、`numeric(20,0)` のいずれか | MANUAL `BIT_TYPE` | すべての値を保持できる最小の型になります。後述の「ビット列」を参照してください。 |

**0 と 1 以外の数値を保持する `TINYINT(1)` 列。** 適用する前に、列の型を `smallint` に変更してください。変更後は、`WHERE flag` のように列を条件として評価するクエリには `flag <> 0` が必要です。Query Converter を使うと、そのように書き換えられます。

**ビット列。** ターゲットには、ビットが表す数値が格納されます。たとえば `b'101'` は `5` です。ビット演算子や `b'…'` リテラルを使うクエリは、[Query Converter](09-query-validation.md#mysql-ビット演算子とリテラル) で変換してください。型は長さで決まります。`BIT(15)` までは `smallint`、`BIT(31)` までは `integer`、`BIT(63)` までは `bigint`、`BIT(64)` は `numeric(20,0)` です。アプリケーションが `BIT(1)` 列をフラグとして使う場合は、適用する前に型を `boolean` に変更できます。

**自動増分キー。**

- 単独で主キーになっている `AUTO_INCREMENT` 列は、`bigint GENERATED BY DEFAULT AS IDENTITY` になります。値は引き続き Aurora DSQL が生成します。
- 複合キーに含まれる `AUTO_INCREMENT` 列は、型は変わりませんが、値が生成されなくなります。アプリケーションが値を指定する必要があります。
- `BIGINT UNSIGNED` のキーは `numeric(20,0)` になり、同じく値が生成されません。代わりに **Server-generated (IDENTITY)** を選ぶこともできます。その場合、キーと、そのキーを参照する列は `bigint` になり、キーが 9,223,372,036,854,775,807 を超える行はロードされません。

[主キー戦略を選ぶ](#主キー戦略を選ぶ) を参照してください。

#### 固定小数点と浮動小数点

<!-- type-map: mysql -->
| MySQL の型 | Aurora DSQL の型 | 分類 | 知っておくべきこと |
|---|---|---|---|
| `DECIMAL(p,s)`, `DECIMAL(p,s) UNSIGNED` (`NUMERIC`, `DEC`, `FIXED`) | `numeric(p,s)` | AUTO | 精度とスケールは保たれます。`UNSIGNED` は削除されるため、ターゲットは負の値も受け付けます。 |
| `FLOAT`, `FLOAT(M,D)`, `FLOAT UNSIGNED` | `real` | AUTO | 値は正確にコピーされます。`(M,D)` と `UNSIGNED` は削除されます。そのため、新しい値は小数点以下 `D` 桁に丸められず、負の値も受け付けられます。 |
| `DOUBLE`, `DOUBLE(M,D)`, `DOUBLE UNSIGNED` (`REAL`, `DOUBLE PRECISION`) | `double precision` | AUTO | `FLOAT` と同じです。 |

**`numeric` に変更した `FLOAT`。** 8 桁以上の数は、末尾の桁が変わることがあります。たとえば、`123456792` は `123456790` として格納されます。正確な数を保つには、代わりに `double precision` に変更してください。

#### 日付と時刻

<!-- type-map: mysql -->
| MySQL の型 | Aurora DSQL の型 | 分類 | 知っておくべきこと |
|---|---|---|---|
| `DATE` | `date` | AUTO | 後述の「ゼロの日付と無効な日付」を参照してください。 |
| `DATETIME`, `DATETIME(fsp)` | `timestamp` | AUTO | 日付と時刻はそのままで、タイムゾーンの変換は行われません。小数秒は保たれます。 |
| `TIMESTAMP`, `TIMESTAMP(fsp)` | `timestamptz` | AUTO | 同じ時点を UTC で格納します。小数秒は保たれます。 |
| `TIME`, `TIME(fsp)` | `time` | MANUAL `TIME_TYPE` | Aurora DSQL の `time` は 1 日の中の時刻です。`00:00:00` より小さい値と `24:00:00` より大きい値は拒否されます。 |
| `YEAR` | `smallint` | MANUAL `YEAR_TYPE` | 年の数値 (`2024`) として格納されます。`0000` は `0` として格納されます。 |

**ゼロの日付と無効な日付。** `0000-00-00` や `2024-02-30` に相当する値は、Aurora DSQL にはありません。これは `DATE`、`DATETIME`、`TIMESTAMP` に当てはまります。ソースがこのような日付を保持できる場合は、Full Load と CDC が代わりに何を書き込むかを `ZERO_DATES` の検出結果で確認できます。

**期間を保持する `TIME` 列。** MySQL の `TIME` は `-838:59:59` から `838:59:59` までの値を保持できます。期間を保持している列は、ロードする前に型を `interval` に変更してください。キーやインデックスで使っている列は、代わりに `text` に変更します。

#### 文字列、バイナリ、構造化

<!-- type-map: mysql -->
| MySQL の型 | Aurora DSQL の型 | 分類 | 知っておくべきこと |
|---|---|---|---|
| `CHAR(n)` | `char(n)` | AUTO | |
| `VARCHAR(n)` | `varchar(n)` | AUTO | |
| `TINYTEXT`, `TEXT` | `text` | AUTO | |
| `MEDIUMTEXT`, `LONGTEXT` | `text` | MANUAL `OVERSIZED_LOB` | 圧縮後のサイズが 1 MiB を超える値は格納できません。 |
| `BINARY(n)`, `VARBINARY(n)`, `TINYBLOB`, `BLOB` | `bytea` | AUTO | バイト列は正確にコピーされます。 |
| `MEDIUMBLOB`, `LONGBLOB` | `bytea` | MANUAL `OVERSIZED_LOB` | 1 MiB を超える値は格納できません。Aurora DSQL は `bytea` を圧縮しません。 |
| `ENUM('a','b',…)` | `text` (値の CHECK 付き) | MANUAL `ENUM_SET_TYPE` | 使用できる値は CHECK で引き続き制限されます。並べ替えと比較は、宣言順ではなくアルファベット順になります。MySQL のエラー値である空文字列 (`''`) は拒否されます。 |
| `SET('a','b',…)` | `text` | MANUAL `ENUM_SET_TYPE` | メンバーをカンマで区切った文字列 (`'a,b'`) として格納されます。CHECK は付かないため、使用できる値は制限されなくなります。 |
| `JSON` | `json` | MANUAL `OVERSIZED_LOB` | JSON テキストは変わりません。圧縮後のサイズが 1 MiB を超えるドキュメントは格納できません。 |

**サイズが大きすぎる値。** 1 MiB の上限を超える値があると、Full Load はその行を *隔離* します。つまり、その行をロードせずに報告します。CDC はその行を dead letter にします。Data Migration の前提条件チェックを使うと、ロードする前にこのような値を見つけられます。

**大文字と小文字を区別しない照合順序。** 値はすべて正確に移行されます。ただし、Aurora DSQL はテキストを比較するときに大文字と小文字を区別します。たとえば、`bob` があると `Bob` を拒否していた `UNIQUE` 列は、両方を受け付けるようになります。

MySQL のテキスト列のほとんどは、このような照合順序を使っています。MySQL 8 の既定も `utf8mb4_0900_ai_ci` です。Evaluation は、該当するテーブルを MANUAL に分類します。`_bin` と `_cs` の照合順序はもともと大文字と小文字を区別するため、フラグは付きません。

この検出結果 (`CI_COLLATION`) は、次の結果が変わる可能性があることを示します。
- `=`、`LIKE`、`ORDER BY`、`UNIQUE`。
- `REGEXP`、`RLIKE`、`REGEXP_REPLACE` と、一致タイプを指定しない `REGEXP_LIKE`。

#### その他

<!-- type-map: mysql -->
| MySQL の型 | Aurora DSQL の型 | 分類 | 知っておくべきこと |
|---|---|---|---|
| `GEOMETRY`, `POINT`, `LINESTRING`, `POLYGON`, `MULTIPOINT`, `MULTILINESTRING`, `MULTIPOLYGON`, `GEOMETRYCOLLECTION` | `bytea` | MANUAL `SPATIAL_TYPE` | WKB のバイト列として保たれます。SRID は含まれません。空間関数と `SPATIAL` インデックスは使えません。 |

**Aurora DSQL がインデックスを作れない列。** `bytea` 列と `interval` 列は、主キーやインデックスに含められません (`BYTEA_KEY`)。`BINARY`、`VARBINARY`、`BLOB`、空間型の列は `bytea` になります。

- このような列を含む **主キー** があると、テーブルは UNSUPPORTED になります。
- このような列を含む **インデックス** は作成されません。

列が 16 バイトの値を保持する `BINARY(16)` または `VARBINARY(16)` の場合は、`uuid` に変更してください。

**バイナリの UUID を `uuid` として格納するには**、Schema Conversion で列の型を変更します。この列を参照する列も、すべて変更してください。

- **インデックス。** ツールが作成しなかったインデックスには、変換ノートに表示されるステートメントを追加します。
- **既定値。** `UUID_TO_BIN(UUID())` の代わりに `DEFAULT gen_random_uuid()` を使います。
- **バイトの順序。** バイトの順序は変わりません。そのため、`UUID_TO_BIN(x, 1)` で格納した値は、`x` とは異なる UUID として読み取られます。
- **ほかの長さ。** 16 バイトではない値は拒否されます。

### PostgreSQL → Aurora DSQL

ほとんどの型はそのまま保たれます。Aurora DSQL にない型は、次のどちらかの扱いになります。

- **MANUAL**: 同じデータを保持できる型に変わります。アプリケーションを新しい型に合わせる必要があります。
- **UNSUPPORTED**: ツールが選べる代わりの型がないため、列の型は元のまま残ります。適用する前に、Schema Conversion で型を変更してください。

**表の「CDC」欄。** CDC で複製する場合だけ確認してください。Full Load は、変換した列の値をすべて移行します。「CDC」欄は、CDC の結果が Full Load と異なる型を示します。Evaluation は、該当する列を `CDC_UNCARRYABLE_COLUMN` として報告します。

| CDC | 動作 |
|---|---|
| — | CDC も Full Load と同じように値を移行します。 |
| *NULL で届く* | CDC は列の値を受け取りません。挿入では、NULL または列の既定値が書き込まれます。更新では、古い値が残ります。列が `NOT NULL` で既定値がない場合、これらの変更は失敗します。 |
| *dead letter になる* | その列に値を設定する変更はすべて取り分けられ、ターゲットに届きません。 |

*NULL で届く* 列の差異を検出できる検証方法は、CHECKSUM だけです。回避方法は、[第 4 章](04-cdc-and-dsql-constraints.md) と [§6.2](06-limitations.md#62-移行プロセスの制限) を参照してください。

#### 整数型

<!-- type-map: postgres -->
| PostgreSQL の型 | Aurora DSQL の型 | 分類 | CDC | 知っておくべきこと |
|---|---|---|---|---|
| `smallint`, `integer`, `bigint` (`int2`, `int4`, `int8`) | `smallint`, `integer`, `bigint` | AUTO | — | 同じ型です。 |

**serial 列と identity 列。** `smallserial`、`serial`、`bigserial` の列と identity 列を指します。

- **単独で主キーになっている場合**、列は `bigint GENERATED BY DEFAULT AS IDENTITY` になります。値は引き続き Aurora DSQL が生成します ([主キー戦略を選ぶ](#主キー戦略を選ぶ))。
- **複合キーに含まれる場合や、キー以外の列の場合**、シーケンスは引き継がれません。アプリケーションが値を指定する必要があります。Evaluation は、キー以外の列を `NON_KEY_SEQUENCE` として報告します。

#### 固定小数点と浮動小数点

<!-- type-map: postgres -->
| PostgreSQL の型 | Aurora DSQL の型 | 分類 | CDC | 知っておくべきこと |
|---|---|---|---|---|
| `numeric(p,s)` (`decimal(p,s)`) | `numeric(p,s)` | AUTO | — | 精度とスケールは保たれます。精度の上限は 1000 です。 |
| `numeric` (`decimal`)、精度の指定なし | `numeric` | MANUAL `PG_UNCONSTRAINED_NUMERIC` | — | Aurora DSQL は `numeric(18,6)` として格納します。後述の「精度の指定がない数値」を参照してください。 |
| `real`, `double precision` (`float4`, `float8`) | `real`, `double precision` | AUTO | — | 同じ型です。 |
| `money` | `numeric(23,4)` | MANUAL `PG_UNSUPPORTED_TYPE` | — | 金額は正確に保たれます。通貨の書式設定と `money` の演算は、アプリケーションで行います。CDC では、ソースの `lc_monetary` の設定によっては CDC が停止します。[`money` の値](06-limitations.md#money-の値) を参照してください。 |

**精度の指定がない数値。** `numeric(18,6)` では、小数点以下 6 桁を超える部分が丸められます。整数部が 12 桁を超える値は収まりません。このような値を保持する列には、適用する前に `numeric(p,s)` を明示的に指定してください。

#### 日付と時刻

<!-- type-map: postgres -->
| PostgreSQL の型 | Aurora DSQL の型 | 分類 | CDC | 知っておくべきこと |
|---|---|---|---|---|
| `date`, `time without time zone`, `timestamp without time zone`, `timestamp with time zone` (`time`, `timestamp`, `timestamptz`) | `date`, `time`, `timestamp`, `timestamptz` | AUTO | — | 型も精度も同じです。 |
| `time with time zone` (`timetz`) | `timetz` | AUTO | — | 主キーやインデックスに含められません (`PG_UNINDEXABLE_COLUMN`)。CDC を使う場合は、後述の「`24:00:00+00` の `timetz` 値」を参照してください。 |
| `interval`、フィールドや精度の指定の有無を問わない (`interval day to second`, `interval(3)`) | `interval` | AUTO | — | フィールドは保たれます。精度は宣言から削除されますが、値は変わりません。主キーやインデックスに含められません (`PG_UNINDEXABLE_COLUMN`)。 |

**`24:00:00+00` の `timetz` 値。** Full Load はこの値をそのままコピーしますが、CDC は `00:00:00+00` を書き込みます。Validation は 2 つの値を等しいとみなすため、この違いを報告しません。CDC がすべての変更を適用した後、切り替えの前に、Aurora DSQL で該当する行を更新してください。

#### 文字列、バイナリ、構造化

<!-- type-map: postgres -->
| PostgreSQL の型 | Aurora DSQL の型 | 分類 | CDC | 知っておくべきこと |
|---|---|---|---|---|
| `character varying(n)`, `character(n)`, `text` (`varchar(n)`, `char(n)`) | `varchar(n)`, `char(n)`, `text` | AUTO | — | 同じ型です。`text` 列については、Evaluation がサイズの確認を勧めます (`OVERSIZED_LOB`)。 |
| `character varying` (`varchar`)、長さの指定なし | `text` | AUTO | — | PostgreSQL はこの 2 つを同じように扱います。Aurora DSQL では `text` のほうが長い値を保持できます。Evaluation はサイズの確認を勧めます (`OVERSIZED_LOB`)。 |
| `character varying(n)` で n が 65535 を超えるもの、`character(n)` で n が 4096 を超えるもの | `text` | MANUAL `PG_CHARACTER_LENGTH` | — | Aurora DSQL は、このような長さの宣言を拒否します。アプリケーションが長さの制限に依存している場合は、`CHECK (length(col) <= n)` を追加してください。 |
| `bytea` | `bytea` | MANUAL `OVERSIZED_LOB` | — | バイト列は正確にコピーされます。1 MiB を超える値は格納できません。Aurora DSQL は `bytea` を圧縮しません。主キーやインデックスに含められません (`BYTEA_KEY`)。 |
| `boolean`, `uuid` (`bool`) | `boolean`, `uuid` | AUTO | — | 同じ型です。 |
| `json`, `jsonb` | `json`, `jsonb` | MANUAL `OVERSIZED_LOB` | — | 圧縮後のサイズが 1 MiB を超えるドキュメントは格納できません。主キーやインデックスに含められません (`PG_UNINDEXABLE_COLUMN`)。 |
| `xml` | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | — | ドキュメントのテキストは保たれます。`xpath()` などの XML 関数は使えなくなります。 |

**値のサイズ。** Aurora DSQL の 1 つの値は、`varchar` では最大 65,535 バイト、`char` では最大 4,096 バイト、`text` では最大 1 MiB です。

**長さの指定がない `varchar` を返す関数。** 列は `text` になっています。この列を `RETURN QUERY` で `varchar` として返す PL/pgSQL 関数には、`::varchar` のキャストが必要です。

#### ユーザー定義の型

<!-- type-map: postgres -->
| PostgreSQL の型 | Aurora DSQL の型 | 分類 | CDC | 知っておくべきこと |
|---|---|---|---|---|
| ユーザー定義の enum (`CREATE TYPE … AS ENUM`) | `text` (値の CHECK 付き) | MANUAL `PG_UNSUPPORTED_TYPE` | — | 使用できる値は CHECK で引き続き制限されます。既定値はテキストとして保たれます。並べ替えは、enum の順序ではなくアルファベット順になります。 |
| 複合型 (`CREATE TYPE … AS (…)`) | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | NULL で届く | 列を `text` に変更してください。Full Load は、`(1,abc)` のような値のテキスト形式をコピーします。 |
| ドメイン (`CREATE DOMAIN`) | ソースと同じ | MANUAL `PG_UNSUPPORTED_TYPE` | — | ツールはドメインを作成しません。自分でドメインを作成するか、列をその基本型に変更してください。[ドメイン](#ドメイン) を参照してください。サイズの確認 (`OVERSIZED_LOB`) は基本型に従います。 |
| Aurora DSQL にない型に基づくドメイン (`CREATE DOMAIN … AS money`) | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | — | 列の型を変更してください。たとえば、`money` に基づくドメインなら `numeric(23,4)`、それ以外なら `text` にします。[ドメイン](#ドメイン) を参照してください。 |

##### ドメイン

**ドメインを残すには**、適用する前に Aurora DSQL でドメインを作成します。

1. ソースで `\dD+` を実行し、定義をコピーします。
2. ドメインのスキーマがまだ Aurora DSQL にない場合は、`CREATE SCHEMA IF NOT EXISTS` を実行します。
3. ドメインを作成します。

**代わりに基本型を使うには**、Schema Conversion で列を基本型に変更し、ドメインの CHECK を追加します。

次の場合は、さらに注意が必要です。

- **別のドメインに基づくドメイン** は、最終的に基になっている型で分類されます。内側のドメインから順に作成するか、列をその型に変更してすべてのドメインの CHECK を追加し直します。
- **長さの指定がない `character varying` に基づくドメイン** は、`text` に基づくドメインとして作成してください。Aurora DSQL では、`varchar` の値は最大 65,535 バイト、`text` の値は最大 1 MiB です。
- **65535 を超える `varchar(n)` や 4096 を超える `char(n)` に基づくドメイン** は、Aurora DSQL が拒否するため UNSUPPORTED になります。列を `text` に変更してください。
- **サイズの確認。** 適用した後、Data Migration のサイズの確認では、Aurora DSQL 上のドメインの基本型の上限が使われます。
- **CDC** は、列を基本型として扱います。`cube` など、*NULL で届く* 型に基づくドメインも NULL で届きます。
- **CDC と、内側のドメインの `NOT NULL`。** 別のドメインに基づくドメインを残す場合に関係します。Evaluation は、内側のドメインで宣言された `NOT NULL` を認識しません。Data Migration の CDC チェック (*Every column's type can be carried by CDC*) は、適用した DDL を読むため、これを認識します。

#### 範囲型と幾何型

<!-- type-map: postgres -->
| PostgreSQL の型 | Aurora DSQL の型 | 分類 | CDC | 知っておくべきこと |
|---|---|---|---|---|
| `int4range`, `int8range`, `numrange`, `tsrange`, `tstzrange`, `daterange` | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | — | テキスト形式 (`[1,5)`) で保たれます。範囲演算子 (`@>`、`&&`) と関数 (`lower()`、`upper()`) は使えなくなります。 |
| `int4multirange`, `int8multirange`, `nummultirange`, `tsmultirange`, `tstzmultirange`, `datemultirange` | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | NULL で届く | 範囲型と同じです (テキスト形式は `{[1,3),[5,7)}`)。 |
| ユーザー定義の範囲型 (`CREATE TYPE … AS RANGE`) | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | NULL で届く | 列を `text` に変更してください。 |
| `point` | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | — | テキスト形式 (`(1,2)`) で保たれます。幾何演算子は使えなくなります。 |
| `line`, `lseg`, `box`, `path`, `polygon`, `circle` | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | NULL で届く | `point` と同じです。 |

#### ネットワークアドレス、ビット列、全文検索

<!-- type-map: postgres -->
| PostgreSQL の型 | Aurora DSQL の型 | 分類 | CDC | 知っておくべきこと |
|---|---|---|---|---|
| `inet`, `cidr`, `macaddr`, `macaddr8` | `inet`, `cidr`, `macaddr`, `macaddr8` | AUTO | — | 同じ型です。演算子、関数、インデックスもそのまま使えます。`inet` のキー列は `inet` のままにしてください。CDC を使う場合は、[CDC でのネットワークアドレス](#cdc-でのネットワークアドレス) を参照してください。 |
| `bit(n)` (`bit`), `bit varying(n)` (`varbit(n)`), `bit varying` (`varbit`) | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | — | ビット列 (`'10101010'`) として保たれます。ビット演算子は使えなくなります。 |
| `tsvector`, `tsquery` | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | NULL で届く | 全文検索の演算子とインデックスは使えなくなります。 |

##### CDC でのネットワークアドレス

ネットワークアドレスの列を CDC で複製するには、バージョン 0.1.592 以降でデプロイした CDC インフラが必要です。

**Aurora DSQL で `text` として格納した `inet` の主キーには、より新しいインフラが必要です。** バージョン 0.1.602 以降でデプロイしたインフラが必要で、キーの型が `inet` に基づくドメインの場合は 0.1.612 以降が必要です。それより古いインフラの場合、更新では同じ行がもう 1 行挿入され、削除では行が残ったままになります。

バージョン 0.1.591 以前は、`inet` のキーを `text` として作成していました。このようなキーがあると、Start CDC が知らせます (*An inet primary key is stored as text on Aurora DSQL*)。

このようなキーを修正するには、次のどちらかを行います。詳しい手順は [PostgreSQL 固有の事項](06-limitations.md#postgresql-固有の事項) にあります。

- キーを `inet` にしてテーブルを作り直します ([最終状態](#最終状態))。
- CDC インフラを削除し、もう一度デプロイします。

#### 配列

<!-- type-map: postgres -->
| PostgreSQL の型 | Aurora DSQL の型 | 分類 | CDC | 知っておくべきこと |
|---|---|---|---|---|
| `integer[]`, `text[]` などの配列 | `jsonb` | MANUAL `PG_UNSUPPORTED_TYPE` | — | JSON 配列として格納されます。`{1,2}` は `[1, 2]` になります。配列の演算子と添字は、JSON のものに置き換えてください。CDC では、[`UPDATE` が変更しない大きな値](06-limitations.md#update-が変更しない大きな値)を保つために、ソースの設定が必要な配列の型があります。 |
| `numeric[]` (精度の指定なし), `time with time zone[]`, `bytea[]` | `jsonb` | MANUAL `PG_UNSUPPORTED_TYPE` | dead letter になる | ほかの配列と同じです。 |
| `interval[]`, `money[]`, `xml[]`, `point[]`, `bit(n)[]`, `bit varying(n)[]` | `jsonb` | MANUAL `PG_UNSUPPORTED_TYPE` | NULL で届く | ほかの配列と同じです。 |

CDC の列と、以下の CDC についての説明は、`jsonb` の場合の動作です。Schema Conversion で配列を `text` に変更すると、CDC は Full Load と同じように書き込みます (CDC プラグイン v63 以降)。

- **キーとしての配列。** 主キーに配列の列を使うテーブルは、適用に失敗します (`PG_UNINDEXABLE_COLUMN`)。列を `text` に変更すると適用できます。
- **CDC で NULL で届くそのほかの配列。** *NULL で届く* と示したほかの型の配列と、ドメインの配列が該当します。Evaluation はドメインの配列を報告しませんが、Data Migration の CDC チェックは報告します。
- **CDC でのビット列の配列。** `bit(n)[]` 列と `bit varying(n)[]` 列、およびこれらに基づくドメインの列では、挿入でも更新でも NULL が書き込まれます。列の既定値は使われません。列が `NOT NULL` の場合、このような変更はすべて失敗します。
- **CDC での配列の中の配列。** テキスト、`uuid`、`inet` の値の配列の場合、CDC はその行を dead letter にします。数値や日付などのほかの型では、内側の配列が null で届きます。

#### システム型と拡張機能の型

<!-- type-map: postgres -->
| PostgreSQL の型 | Aurora DSQL の型 | 分類 | CDC | 知っておくべきこと |
|---|---|---|---|---|
| `"char"`, `name`, `oid` | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | — | PostgreSQL のシステム型です。列をそれぞれ `char(1)`、`varchar(63)`、`bigint` に変更してください。 |
| `jsonpath`, `pg_lsn`, `xid`, `regclass` (および `regtype`, `regproc`, …) | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | NULL で届く | PostgreSQL のシステム型です。列を `text` に変更してください。 |
| 拡張機能の型: `citext`, `ltree`, PostGIS の `geometry` と `geography` | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | — | Aurora DSQL には拡張機能がありません。列を `text` に変更すると、Full Load が値のテキスト形式をコピーします。変更後の `citext` 列は、大文字と小文字を区別して比較されます。CDC では、`geometry` と `geography` の[`UPDATE` が変更しない大きな値](06-limitations.md#update-が変更しない大きな値)を保つために、ソースの設定が必要です。 |
| 拡張機能の型: `hstore` | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | — | 列を `text` に変更すると、値のテキスト形式 (`"color"=>"red"`) が保たれます。または `jsonb` に変更すると、値は JSON (`{"color": "red"}`) として格納されます。 |
| 拡張機能の型: pgvector の `vector`, `halfvec`, `sparsevec` と、`cube` | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | NULL で届く | 列を `jsonb` または `text` に変更してください (`sparsevec` は `text`)。どの型を選んでも、CDC では移行できません。 |

#### 照合順序とインデックスを作れない列

**照合順序。** 値はすべて正確に移行されます。ただし、Aurora DSQL はテキストを `C` 照合順序だけで比較します。そのため、移行後はテキストの並び順や比較の結果が変わることがあります。Evaluation は次のものを報告します。

- 別の照合順序を持つ列 (`PG_COLLATION_DROPPED`)。
- 既定の照合順序が `C` でないデータベース (`PG_DATABASE_COLLATION`)。

**Aurora DSQL がインデックスを作れない列。** `bytea`、`json`、`jsonb`、`interval`、`time with time zone` の列、これらに基づくドメイン、配列が該当します (`BYTEA_KEY`、`PG_UNINDEXABLE_COLUMN`)。

- このような列を使う **主キー** があると、テーブルは適用に失敗します。
- このような列を含む **インデックス** は作成されません。

## 2.4 検出結果リファレンス

レポートに表示されたルール ID で検出結果を探してください。表には、よく出る検出結果をまとめています。画面では、関係するオブジェクトと値、助言の全文も確認できます。

各エンジンの表は、検出結果の影響別に分かれています。

| グループ | レポートでの分類 |
|---|---|
| 移行を妨げるもの | **Unsupported** |
| データが変更または拒否されるもの | **Review needed** |
| 切り替えの前にアプリケーションの変更が必要なもの | **Review needed** |

次の検出結果は、別の場所で説明しています。

- **Recommended** の注記と、レポートが不完全であることを示す検出結果は、[助言、および不完全なレポート](#助言および不完全なレポート) にあります。
- `SOURCE_TIME_ZONE`、`SQL_MODE`、`EXPLICIT_DEFAULTS_FOR_TIMESTAMP`、`AUTO_INCREMENT_STEP` は、[ソースのタイムゾーンとサーバー設定](#ソースのタイムゾーンとサーバー設定) にあります。

### よくある検出結果と対処

まず [両方のエンジン](#両方のエンジン) を読み、次に [MySQL のみ](#mysql-のみ) または [PostgreSQL のみ](#postgresql-のみ) を読んでください。

#### 両方のエンジン

**移行を妨げるもの** (Unsupported)

| 検出結果 | 対処 |
|---|---|
| 主キーがない (`NO_PRIMARY_KEY`) | ソースで主キーを追加します。主キーに昇格できる一意キーがあれば、検出結果に示されます。 |
| スケジュールイベント (`EVENT_UNSUPPORTED`) | 移行されません。スケジュールをデータベースの外に移します。たとえば、Amazon EventBridge Scheduler から、イベントの SQL を実行する AWS Lambda 関数を起動できます。 |
| PostgreSQL のマテリアライズドビューと外部テーブル (`PG_UNSUPPORTED_RELATION`) | 移行されません。マテリアライズドビューは、ジョブで更新するテーブルとして作り直します。外部テーブルのデータへのアクセスは、アプリケーションに移します。 |
| Aurora DSQL がインデックスを作れない列の主キー (`BYTEA_KEY`、`PG_UNINDEXABLE_COLUMN`) | MySQL の `BINARY(16)` のキーは `uuid` に変更します ([手順](#その他))。ほかの型の場合は、ソースでテーブルのキーを変更します。たとえば、値のテキスト形式やハッシュをキーにします。該当する型は [§2.3](#23-型マッピング-リファレンス) にあります。このような列のインデックスについては、表の後の説明を参照してください。 |
| Aurora DSQL のデータベースの上限の超過 (`TABLE_COUNT_LIMIT`、`SCHEMA_COUNT_LIMIT`、`VIEW_COUNT_LIMIT`) | 既存のオブジェクトを含めて、ターゲットのテーブルが 1,000 個、スキーマが 1,000 個、ビューが 5,000 個のいずれかを超えます。移行を複数のクラスターに分けてください。 |
| テーブルの上限の超過 (`TOO_MANY_COLUMNS`、`TOO_MANY_KEY_COLUMNS`) | 列が 255 個を超えているか、主キーの列が 8 個を超えています。ソースで変更してください。 |
| MySQL で、63 バイトを超え、互いに衝突する名前 (`IDENTIFIER_LENGTH`、`NAME_COLLISION`) | 名前の先頭 63 バイトが同じです。ソースで名前を変更してください。このような列が 2 つあると、テーブルは適用に失敗します。このようなテーブルまたはビューが 2 つあると、どちらも作成されません。 |
| データベース名またはスキーマ名に含まれる `.` (`DOTTED_SCHEMA_NAME`) | その中のテーブルとビューは、どれも移行できません。ソースでデータベースまたはスキーマの名前を `.` を含まないものに変更するか、そのテーブルとビューを移行の対象から外します。手順は表の後にあります。 |

**Aurora DSQL がインデックスを作れない列のインデックス** は、Unsupported ではなく **Review needed** です。インデックスは作成されません。`UNIQUE` インデックスだった場合、Aurora DSQL では一意性が強制されなくなります。

**名前に `.` を含むデータベースまたはスキーマの名前を変更するには**

- **MySQL** はデータベースの名前を変更できないため、中身を移します。新しいデータベースを作成し、テーブルのトリガーを先に削除してから、`RENAME TABLE` で各テーブルを移します。その後、新しいデータベースにビューとトリガーを作り直します。
- **PostgreSQL** では、`ALTER SCHEMA … RENAME TO …` を実行します。

**データが変更または拒否されるもの** (Review needed)

| 検出結果 | 対処 |
|---|---|
| 1 MiB の上限を超える値 (`OVERSIZED_LOB`) | ロードする前にサイズを確認します ([レポートの活用方法](#レポートの活用方法) の手順 3)。このような値がある行を、Full Load は隔離し、CDC は dead letter にします。 |
| Aurora DSQL にない型が変わる (`PG_UNSUPPORTED_TYPE`、`ENUM_SET_TYPE`、`BIT_TYPE`、`YEAR_TYPE`、`SPATIAL_TYPE`、`PG_CHARACTER_LENGTH`) | データは別の型で移行されます。たとえば、配列は `jsonb` になります。アプリケーションを [§2.3](#23-型マッピング-リファレンス) の型に合わせてください。 |
| テキストの比較が変わる (`CI_COLLATION`、`PG_COLLATION_DROPPED`、`PG_DATABASE_COLLATION`) | Aurora DSQL はテキストをバイト単位で比較します (`C` 照合順序)。ソースの照合順序に依存するクエリとキーを確認してください。MySQL については、[大文字と小文字を区別しない照合順序](#文字列バイナリ構造化) を参照してください。 |

**切り替えの前にアプリケーションの変更が必要なもの** (Review needed)

| 検出結果 | 対処 |
|---|---|
| 破棄された既定値 (`DEFAULT_DROPPED`) | 列を省略した `INSERT` では NULL が格納されます。`NOT NULL` の列では拒否されます。アプリケーションで値を設定するか、適用した後に既定値を追加してください。 |
| MySQL の `ON UPDATE CURRENT_TIMESTAMP` (`ON_UPDATE_TIMESTAMP`) | 行を更新しても、タイムスタンプは更新されなくなります。アプリケーションで設定するか、トリガーを使ってください。表の後の説明を参照してください。 |
| 通常の列になる生成列 (`GENERATED_COLUMN`) | 切り替え後は値が計算されません。アプリケーションで計算するか、適用する前に式を追加し直してください ([変換で自動的に行われること](#変換で自動的に行われること))。 |
| ソースの `CHECK` 制約 (`CHECK_CONSTRAINT_DROPPED`) | 引き継がれません。Aurora DSQL が受け付けるものは、ロードの後に、変換の注記にある文で追加し直してください。または、アプリケーションでルールを強制します。 |
| ツールが再現できないビュー (`VIEW_NOT_CONVERTED`、`VIEW_UNSUPPORTED_SQL`、`VIEW_REMODELLED_COLUMN`) | 変換したままでは、適用に失敗するか、結果が変わります。適用する前にターゲット DDL を編集するか、ロードの後に作り直してください。 |
| トリガー、ストアドプロシージャ、関数 (`TRIGGER_UNSUPPORTED`、`PROC_PLPGSQL`) | 移行されません。必要なものをターゲットに作り直してください ([トリガーとルーチン](#トリガーとルーチン))。 |
| 全文検索、空間、GIN、GiST のインデックス (`UNSUPPORTED_INDEX_TYPE`、`PG_INDEX_NOT_PRESERVED`) | これらの検索は、Amazon OpenSearch Service など、データベースの外に移してください。 |
| 式インデックス (`EXPRESSION_INDEX`) | ロードの後に `CREATE INDEX ASYNC` で作り直してください。 |
| インデックスが多すぎる (`TOO_MANY_INDEXES`) | セカンダリインデックスは、1 テーブルあたり 23 個までにしてください。 |

**トリガーでタイムスタンプを更新するには**、列を設定する `BEFORE UPDATE` トリガーを作成します (`NEW.col := CURRENT_TIMESTAMP`)。このトリガーは、データのロードが終わった後に作成してください。CDC を使う移行では、切り替え時に作成します。それより早く作成すると、コピーした値が上書きされます。

#### MySQL のみ

**データが変更または拒否されるもの** (Review needed)

| 検出結果 | 対処 |
|---|---|
| `TINYINT(1)` が `boolean` になる (`TINYINT_BOOLEAN`) | 0 と 1 以外の値は拒否されます。列がほかの数値を保持している場合は、適用する前にターゲットの型を `smallint` に変更してください。 |
| 期間に使われている `TIME` (`TIME_TYPE`) | 00:00:00 より小さい値と 24:00:00 より大きい値は拒否されます。期間を保持する列は、ロードする前にターゲットの型を `interval` に変更してください。 |
| ゼロの日付または無効な日付 (`ZERO_DATES`) | Full Load と CDC は、代わりに NULL、列の既定値、または `1970-01-01` を書き込みます ([§6.2](06-limitations.md#62-移行プロセスの制限))。検出結果にあるクエリで該当する日付を数え、ロードする前にソースで修正してください。 |

**切り替えの前にアプリケーションの変更が必要なもの** (Review needed)

| 検出結果 | 対処 |
|---|---|
| 大文字と小文字が混在する名前 (`MIXED_CASE_IDENTIFIERS`) | Aurora DSQL は、引用符のない名前を小文字として読みます。そのため、引用符のない `CustomerId` では何も見つかりません。アプリケーションの SQL で名前を引用符で囲むか、表の後の説明を参照してください。 |
| CDC での外部キーのカスケードアクション (`FK_CASCADE_CDC_GAP`) | CDC は MySQL のカスケードを複製しません。[CDC での MySQL のカスケード](#cdc-での-mysql-のカスケード) を参照してください。 |

**引用符を使わず、小文字の名前にするには**、Schema Conversion の前にソースで名前を変更します。切り替えの前に、ターゲットで名前を変更しないでください。

#### PostgreSQL のみ

**移行を妨げるもの** (Unsupported)

| 検出結果 | 対処 |
|---|---|
| 行レベルセキュリティ (`PG_ROW_LEVEL_SECURITY`) | すべての行を読み取れるユーザーで移行し、ポリシーはアプリケーションで強制します。表の後の説明を参照してください。 |
| 代わりの型がない列の型 (`PG_UNSUPPORTED_TYPE`) | 適用する前に、列のターゲットの型を `text` などに変更します。それぞれに使う型は [§2.3](#postgresql--aurora-dsql) にあります。 |
| ユーザー定義の集約関数またはウィンドウ関数 (`PROC_PLPGSQL`) | Aurora DSQL にはありません。組み込み関数を使うクエリか、アプリケーションで値を計算してください。 |
| SQL と PL/pgSQL 以外の言語で書かれたルーチン (`PROC_PLPGSQL`) | Aurora DSQL は、C、`internal`、PL/Perl、PL/Python、PL/v8 など、ほかの言語を拒否します。ルーチンを PL/pgSQL で書き直すか、ロジックをアプリケーションに移してください。 |

**行レベルセキュリティ。** 切り替え後は、テーブルにアクセスできるすべてのロールが、すべての行にアクセスできます。アプリケーションで代わりに強制すべきポリシーは、検出結果に一覧表示されます。

移行中は、移行ユーザーがすべての行を読み取れる必要があります。読み取れない場合、ロードはそのテーブルで停止します。すべての行を読み取れるのは、次のいずれかのユーザーです。

- スーパーユーザー。
- `BYPASSRLS` を持つロール。
- テーブルの所有者。ただし、テーブルが `FORCE ROW LEVEL SECURITY` でない場合に限ります。

**データが変更または拒否されるもの** (Review needed)

| 検出結果 | 対処 |
|---|---|
| 精度の指定がない `numeric` (`PG_UNCONSTRAINED_NUMERIC`) | `numeric(18,6)` として格納されます。小数点以下が 6 桁を超える値や、整数部が 12 桁を超える値がある場合は、適用する前に列に `numeric(p,s)` を明示的に指定してください。 |
| CDC が対応していない列 (`CDC_UNCARRYABLE_COLUMN`) | CDC では、値が NULL または別の値で届くか、行が dead letter になります。CDC をデプロイする前に、ソースで列の型を変更するか、列を除外するか、そのテーブルを Full load only で移行してください。 |

**切り替えの前にアプリケーションの変更が必要なもの** (Review needed)

| 検出結果 | 対処 |
|---|---|
| キーではない `serial` 列または identity 列 (`NON_KEY_SEQUENCE`) | ターゲットでは値が生成されません。アプリケーションで値を指定するか、値の生成を残します。表の後の説明を参照してください。 |
| どの列にも所有されていないシーケンス (`PG_STANDALONE_SEQUENCE`) | 切り替えの前に、検出結果にある文で作成します。ツールはシーケンスを同期しないため、切り替え時に、ソースの最後の値より先に進めてください ([§10.4](10-cut-over.md#シーケンスを進める))。 |
| ドメインの列 (`PG_UNSUPPORTED_TYPE`) | 適用する前に各ドメインを Aurora DSQL で作成するか、列を基本型に変更してください ([ドメイン](#ドメイン))。 |
| Aurora DSQL が宣言どおりに強制できないルール (`PG_EXCLUSION_CONSTRAINT`、`PG_TEMPORAL_KEY`、`PG_FK_PERIOD`) | `EXCLUDE` 制約、`WITHOUT OVERLAPS` のキー、`FOREIGN KEY … PERIOD` は、切り替え後は強制されません。アプリケーションでルールを強制するか、設計を変更してください。 |
| `DEFERRABLE` の主キーまたは一意キー (`PG_DEFERRABLE_KEY`) | Aurora DSQL はキーを即座に検査し、検査を遅延できません。CDC を使う場合、主キーはソースでの変更が必要になることがあります。表の後の説明を参照してください。 |
| インストール済みの拡張機能 (`PG_EXTENSION_UNSUPPORTED`) | Aurora DSQL には拡張機能がありません。アプリケーションでの呼び出しを置き換えてください。`gen_random_uuid()` は組み込みです。 |
| `FOR SHARE` または `FOR NO KEY UPDATE` を含むビュー (`VIEW_ROW_LOCK_REWRITTEN`) | `FOR UPDATE` で作成されます。`40001` が返ったら、トランザクション全体を再試行してください。`FOR SHARE` の目的が行とそのキーを保つことだけなら、ビューのターゲット DDL に `FOR KEY SHARE` と書いてください。 |
| `TRUNCATE` で起動するトリガー、またはソースで無効もしくはレプリカ専用のトリガー (`TRIGGER_UNSUPPORTED`) | 書き直すか、作成しないでください。[トリガーとルーチン](#トリガーとルーチン) を参照してください。 |

**キーではない `serial` 列または identity 列。** 列を省略した `INSERT` は拒否されます (`23502`)。列が NULL を許容する場合は、NULL が格納されます。値の生成を残すには、次のようにします。

1. 適用する前に、ターゲット DDL で列を `bigint GENERATED BY DEFAULT AS IDENTITY` と宣言します。型は後から変更できません。
2. 切り替えの前に、ロード済みの値より先から identity を再開させます。

**`DEFERRABLE` の主キーまたは一意キー** (`PG_DEFERRABLE_KEY`)。

- **アプリケーションでは、** 2 つの行のキーが一時的に同じ値になる書き込みは失敗します。キーの入れ替えや番号の振り直しがその例です。
- **CDC では、** `DEFERRABLE` の主キーを `REPLICA IDENTITY` にできません。`REPLICA IDENTITY DEFAULT` のままのテーブルは、前提条件チェックに失敗します。ソースでキーを `NOT DEFERRABLE` として作り直すか、`REPLICA IDENTITY FULL` を設定してください。

**`WITHOUT OVERLAPS` の主キーを持つ大きなテーブルをロードする前に**、ソースでそのキー列に btree インデックスを追加してください。

#### トリガーとルーチン

Aurora DSQL は、PL/pgSQL のトリガー関数を使うトリガーと、SQL および PL/pgSQL の関数とプロシージャをサポートしています。ツールはこれらを移行しません。

**トリガーとルーチンを作り直すには**

1. MySQL のトリガーやルーチンは、PL/pgSQL で書き直します。PostgreSQL のものは、通常は定義からそのまま作り直せます。
2. `EXCEPTION` ブロック、明示的なカーソル、`RAISE LOG`/`DEBUG` が必要なロジックは、アプリケーションに移します。Aurora DSQL の PL/pgSQL には、これらがありません。`FOR … IN` のクエリループは使えます。
3. ルーチンは、それを呼び出すものより先に作成します。
4. トリガーはデータのロードが終わった後に作成します。CDC を使う移行では、切り替え時に、最終ドレインの後で作成します。コピーした行には、ソースのトリガーの処理結果がすでに含まれています。トリガーを早く作成すると、同じ処理がもう一度行われます ([§4.4](04-cdc-and-dsql-constraints.md#44-sink-がデータパスで-dsql-の制約を処理する方法))。

**Drop & reload** と、Schema Conversion の **Replace** は、テーブルのトリガーを削除します。確認画面にはトリガーとその定義が表示されるので、後で作り直せます。

**`TRUNCATE` で起動する PostgreSQL のトリガー。** Aurora DSQL には `TRUNCATE` がなく、このようなトリガーは拒否されます。

- `TRUNCATE` を拒否するだけのトリガーは、作り直す必要はありません。
- ほかのイベントでも起動するトリガーは、`OR TRUNCATE` を外します。
- ロジックを残すには、同じタイミング (`BEFORE` または `AFTER`) の、文レベルの `DELETE` トリガー (`FOR EACH STATEMENT`) に移します。

`DELETE` トリガーの動作は、`TRUNCATE` トリガーとまったく同じではありません。

- アプリケーションは 1 トランザクションあたり最大 3,000 行ずつ削除するため、トリガーはバッチごとに 1 回起動します。
- `DELETE` では、テーブルの行レベルの `DELETE` トリガーも起動します。`TRUNCATE` では起動しませんでした。
- トリガーは、ほかのすべての `DELETE` でも起動します。テーブルを空にする削除のときだけロジックが動くようにしてください。たとえば、`AFTER` トリガーなら、テーブルが空になったかどうかを確認できます。または、アプリケーションでテーブルを空にする処理から、そのロジックを実行します。

**ソースで無効、またはレプリカ専用になっている PostgreSQL のトリガー。** 作成しないでください。ソースでも、アプリケーションの書き込みでは起動しません。

- レプリカ専用のトリガー (`ENABLE REPLICA TRIGGER`) は、Aurora DSQL では起動しません。
- 無効なトリガーを後で使うために残すには、データのロードが終わった後に作成します (CDC を使う移行では切り替え時)。トリガーは有効な状態で作成されるため、直後に `ALTER TABLE … DISABLE TRIGGER` を実行してください。
- `TRUNCATE` でも起動するトリガーは作成できません。

#### 助言、および不完全なレポート

**助言のみ** (Recommended)。CDC での対応が書かれている行を除き、移行のために必要な作業はありません。

| 検出結果 | 内容 |
|---|---|
| `AUTO_INCREMENT` | キーは引き続き Aurora DSQL が生成します ([主キー戦略を選ぶ](#主キー戦略を選ぶ))。Aurora DSQL で値が生成されない場合、この検出結果は **Review needed** になります。 |
| `FK_PRESERVED` | 外部キーは保持され、ロードの後に適用されます ([外部キー](#外部キー))。 |
| `PARTITIONED_TABLE` | パーティションは 1 つのテーブルにまとまります。データは失われません。CDC を使う場合は、切り替えまでパーティションのメンテナンス (drop、truncate、detach、attach) を止めてください。CDC はこれらの操作を反映できません。 |
| `CDC_TOPIC_NAME` | テーブルの名前が原因で、CDC はこのテーブルをストリーミングできません。表の後の説明を参照してください。 |
| `MULTIPLE_DATABASES` (MySQL) | データベースごとに 1 つのスキーマになります。アプリケーションでスキーマ修飾名を使うか、`search_path` を設定してください。 |
| `NAME_COLLISION` (インデックス) | 同じスキーマの別のテーブル、ビュー、インデックスと名前が重なるインデックスは、`<table>_<index>` という名前で作成されます。 |
| `PG_FK_NOT_ENFORCED` (PostgreSQL 18) | ソースで強制されていないキーなので、作成されません。Aurora DSQL で強制することもできます。表の後の説明を参照してください。 |

**`NOT ENFORCED` のキーを Aurora DSQL で強制するには**、そのキーの `ALTER TABLE … ADD CONSTRAINT … NOT VALID` をテーブルのターゲット DDL に追加します。`PERIOD` を付けて宣言されたキーでは、この方法は使えません。

**CDC がストリーミングできないテーブル名。** Full load only の移行には影響しません。この検出結果は、次のどちらかを意味します。

- 名前に、ASCII の英字、数字、`.`、`_`、`-` 以外の文字が含まれています。
- 別のテーブルとの名前の違いが、`.` と `_` だけです。CDC は、2 つのうち一方しかストリーミングできません。

ソースでテーブルの名前を変更してください。または、テーブルを CDC パイプラインから外し、そのテーブルへの書き込みが止まってから Full load only の移行でコピーします ([§6.2](06-limitations.md#62-移行プロセスの制限))。

**レポートが不完全なときは**、レポートにそのことが表示されます。Evaluation が確認できなかったオブジェクトは、評価も移行も行われません。

| 検出結果 | 原因 | 対処 |
|---|---|---|
| `SOURCE_VISIBILITY` (MySQL) | 移行ユーザーに `TRIGGER`、`EVENT`、`SHOW_ROUTINE` のいずれかの権限がなく、該当するオブジェクトを一覧できません。 | 不足している権限を付与するか、管理者としてオブジェクトを確認してください。`TRIGGER` と `EVENT` は、オブジェクトの変更も許可する権限です。 |
| `VIEW_DEFINITION_UNREADABLE` (MySQL) | 移行ユーザーに `SHOW VIEW` 権限がありません。 | 権限を付与するか、管理者としてビューを確認してください。 |
| `PG_CATALOG_UNREAD` (PostgreSQL) | カタログの読み取りに失敗しました。 | 不足している権限を付与するか、Evaluation を再実行してください。 |
| `CATALOG_CHANGED_DURING_READ` (両方) | Evaluation がカタログを読んでいる間に、テーブルがなくなりました。 | Evaluation を再実行してください。 |

### ソースのタイムゾーンとサーバー設定

ソースが UTC で動作している場合は、この節のタイムゾーンに関する説明を読み飛ばせます。

Aurora DSQL のセッションは、別のタイムゾーンを設定しない限り UTC で動作します。一方、ソースの `DATETIME` 列 (PostgreSQL では `timestamp`) は、書き込んだときの現地時刻をそのまま保持します。たとえば、ソウルの正午に、ソースは `12:00` を書き込みますが、Aurora DSQL の `now()` は `03:00` を返します。

ソースのタイムゾーンが UTC でない場合、Evaluation は `SOURCE_TIME_ZONE` (**Review needed**) を報告し、該当する列とビューを示します。

**ツールが行うこと。** Schema Conversion は、現在時刻を読む既定値と MySQL のビューに、ソースのタイムゾーンを書き込みます。

- `DATETIME` (`timestamp`) の既定値は、`DEFAULT (now() AT TIME ZONE 'Asia/Seoul')` になります。
- MySQL のビューの `NOW()` は、そのタイムゾーンの時刻を読みます。
- PostgreSQL のビューは、タイムゾーンを追加せずにそのままコピーされます。現在時刻を読むビューは検出結果に一覧表示されるので、確認してください。

**自分で行うこと。** アプリケーションがセッションのタイムゾーンに依存しているかどうかを確認します。上記のような列に `NOW()` や `CURRENT_DATE` を書き込む場合や、列の値と比較する場合は、依存しています。その場合は、次のどちらかを行ってください。

- Aurora DSQL への新しい接続ごとに `SET TIME ZONE 'Asia/Seoul'` を実行します。固定オフセットの場合は `SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE` を実行します。`'+09:00'` だけを書かないでください。PostgreSQL は、これを UTC より西のオフセットとして読みます。
- アプリケーションの SQL にタイムゾーンを明示します。

Cut over ステップでも、*Before you repoint: set the session time zone* の下にこの文が表示されます。

**Evaluation がタイムゾーンを判別できない場合は**、助言の項目にそのことが表示され、変換は UTC を前提とします。ソースが UTC でない場合は、Schema Conversion で該当する既定値を編集し、アプリケーションでタイムゾーンを設定してください。

MySQL ソースでは、行をロードした後にこれらの既定値を変更することもできます。方法は Cut over ステップに表示されます (`ALTER TABLE … ALTER COLUMN … SET DEFAULT`。行は変わりません)。

**どのタイムゾーンを読むか。** Evaluation は、アプリケーションのセッションが既定で使うタイムゾーンを読み取ります。

- **MySQL**: GLOBAL の `time_zone`。パラメータグループの `init_connect` で設定している場合は、そのタイムゾーン。
- **PostgreSQL**: 既定の `TimeZone`。`ALTER DATABASE` や `ALTER ROLE` の既定値を含みますが、移行ユーザー自身の既定値は含みません。

**そのほかの MySQL の設定。** 次の設定は、それぞれデータベースレベルの **Review needed** の項目になります。

| ソースの設定 | 検出結果 | Aurora DSQL での意味 |
|---|---|---|
| `ONLY_FULL_GROUP_BY` を含まない `sql_mode` | `SQL_MODE` | `GROUP BY` と集計関数の外で使えるのは、主キー全体が `GROUP BY` に含まれるテーブルの列だけです。それ以外の列を使うビューやクエリは、Aurora DSQL が拒否します (`42803`)。そのようなビューには Evaluation が、クエリには Query Converter がフラグを付けます。 |
| `ANSI_QUOTES` または `PIPES_AS_CONCAT` を含む `sql_mode` | `SQL_MODE` | Query Converter に貼り付ける SQL の意味が変わります。 |
| `explicit_defaults_for_timestamp=OFF` | `EXPLICIT_DEFAULTS_FOR_TIMESTAMP` | MySQL では、`NOT NULL` の `TIMESTAMP` 列に NULL を書き込むと、現在時刻が格納されます。Aurora DSQL は、この書き込みを拒否します。アプリケーションで時刻を書き込むか、`INSERT` で列を省略してください。 |
| 1 より大きい `auto_increment_increment` | `AUTO_INCREMENT_STEP` | Aurora DSQL の identity は 1 ずつ増えます。書き込み元ごとにキー範囲を分けるなど、増分に依存するロジックはアプリケーションに移してください。 |

ソースがゼロの日付を保持できる `sql_mode` は、`ZERO_DATES` として報告されます ([MySQL のみ](#mysql-のみ))。

## 2.5 AI アシスト (オプション)

AI アシストは、変換のうち人の判断が必要な部分を支援します。既定ではオフです。Amazon Bedrock だけで動作し、ツールの AWS 認証情報を使います。呼び出すたびに Bedrock の料金がかかり、応答までに多少の時間がかかります。

- AI アシストを使わなくても、作業の流れは同じです。
- AI アシストが書いた内容は、自分で適用するまでターゲットに反映されません。
- AI アシストが見るのは、スキーマ、DDL、エラーです。ツールは、エラーを送る前に行の値を取り除きます ([§9.5](09-query-validation.md#95-ai-dba--アプリ全体のアシスタント))。

### AI アシストを使える場所

| 場所 | 選択するもの | 動作 |
|---|---|---|
| Evaluation | 検出結果の横にある **Ask AI about this finding** アイコン | その検出結果について **AI DBA** パネルを開きます。 |
| Schema Conversion | 変換の警告の横にある AI アイコン、または **Ask AI DBA about converting this object** | そのオブジェクトについて AI DBA を開きます。回答に DDL が含まれる場合は、**Use as target DDL** でオブジェクトのターゲット DDL にコピーできます。ほかの編集と同じように、確認してから適用してください。 |
| Schema Conversion | **Ask AI DBA how to re-create these** | トリガー、ルーチン、イベントのそれぞれについて、作り直す方法を示します。 |

**AI アシストをオンにするには**

1. ツールの AWS 認証情報に、モデルに対する `bedrock:InvokeModel` と `bedrock:InvokeModelWithResponseStream` を許可します。AWS にホストしたデプロイでは、スタックで有効にします ([AI アシストを有効にする手順](../../../deploy/REFERENCE.ja.md#ai-アシスト変換の有効化-オプション))。
2. **Connect** 画面で **AI Assist** を展開し、**Enable AI Assist** をオンにします。API キーの入力欄はありません。
3. モデルまたはリージョンを変更するには、**Bedrock settings** を開きます。既定のモデルは `global.anthropic.claude-sonnet-5` です。
4. **Verify AI access** を選択します。この認証情報でモデルを呼び出して確認します。

Bedrock がモデルを利用不可として拒否した場合や、モデルの契約以外の理由でアクセスを拒否した場合、このチェックはフォールバックモデルを試します。フォールバックモデルが応答すると、Model ID がそのモデルに切り替わり、両方のモデル名を示す警告が表示されます。

#### モデルがアカウントで有効になっていない場合

Bedrock の Anthropic モデルを使うには、AWS アカウントごとに 1 回、AWS Marketplace の契約が必要です。契約がない場合、AI DBA パネルと Connect の AI Assist のステータスに *the configured model is not enabled for this AWS account yet* と表示されます。初回利用フォームが未提出の場合は、代わりに *not enabled or not available* と表示されることがあります。

**モデルを有効にするには**

1. AWS Marketplace の権限を持つ人が、Amazon Bedrock コンソールでモデルの契約に同意します。フォームを求められた場合は提出します。コマンドは [リファレンス](../../../deploy/REFERENCE.ja.md#ai-アシスト変換の有効化-オプション) にあります。
2. 約 2 分待ってから、**Verify AI access** を再実行します。

新しいアカウントでは、契約がなくても、最大で約 15 分間は呼び出しが成功することがあります。この間に **Verify AI access** が成功しても、後で呼び出しが失敗するようになる可能性があります。

---

| ← 前へ | 次へ → |
| :--- | ---: |
| [1. セットアップ](01-setup.md) | [3. Full Load の仕組み](03-full-load.md) |
