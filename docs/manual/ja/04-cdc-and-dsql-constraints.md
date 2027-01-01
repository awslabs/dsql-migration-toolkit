# 4. CDC の動作と DSQL 制約の処理方法

[ユーザーマニュアル](README.md) › 4. CDC の動作と DSQL 制約の処理方法

_言語: [English](../en/04-cdc-and-dsql-constraints.md) | [한국어](../ko/04-cdc-and-dsql-constraints.md) | **日本語**_

**CDC (変更データキャプチャ)** は、Full Load の後にソースで発生したすべての挿入、更新、削除を Aurora DSQL にストリーミングします。使うかどうかは選択できます。

- **CDC を使う場合:** データベースが大きい、または書き込みが多いときです。最小限のダウンタイムで切り替えられます。
- **Full Load だけを使う場合:** 書き込みを短時間止められるときです。

CDC から列を外す方法は、[13.8 CDC キャプチャリスト](13-excluding-tables-and-columns.md#138-cdc-キャプチャリスト) を参照してください。

**トピック**

- [このページで使う用語](#このページで使う用語)
- [4.1 パイプライン](#41-パイプライン)
- [4.2 CDC は *スキーマ* ではなく *データ* を複製する — 重要](#42-cdc-は-スキーマ-ではなく-データ-を複製する--重要)
- [4.3 Full Load から CDC へのギャップのない引き継ぎ](#43-full-load-から-cdc-へのギャップのない引き継ぎ)
- [4.4 sink がデータパスで DSQL の制約を処理する方法](#44-sink-がデータパスで-dsql-の制約を処理する方法)
- [4.5 値ごとの 1 MiB 上限、および DLQ](#45-値ごとの-1-mib-上限および-dlq)
- [4.6 CDC 進捗のモニタリング (マイグレーションモニター)](#46-cdc-進捗のモニタリング-マイグレーションモニター)

## このページで使う用語

- **Full load + CDC** と **CDC only:** CDC を使う 2 つの移行タイプです。**CDC only** には Full Load ステップがありません。
- **sink:** 変更を Aurora DSQL に書き込むコネクタです。
- **dead letter:** sink が、適用できない変更を取り分けて、ほかの変更の処理を続けることです。取り分けた変更は dead-letter queue (**DLQ**) に送られます。
- **ウォーターマーク:** CDC を開始する、ソースの変更ログ上の位置です。
- **Stream lag:** Aurora DSQL がソースからどれだけ遅れているかを、時間で表したものです。
- **Drop & reload:** Full Load の選択肢の 1 つです。ターゲットのテーブルを削除して作り直し、すべての行をロードします。
- **CHECKSUM:** Validation の **Row count + checksum** モードです。行数だけでなく値も比較します。
- **リキーされたテーブル:** Aurora DSQL の主キーに、ソースの主キーにない列を含むテーブルです。Schema Conversion で **Composite key** を選ぶと、リキーされます。
- **`42703` や `23505` など:** Aurora DSQL が返すエラーコード (SQLSTATE) です。

## 4.1 パイプライン

<p align="center">
  <img src="../../images/architecture-cdc-pipeline.png" alt="CDC パイプライン: ソース変更ログ（MySQL binlog / PostgreSQL の論理レプリケーションスロット経由の WAL）→ Debezium ソースコネクタ → Amazon MSK（PK でキー付けしたテーブルごとのトピック + DLQ）→ カスタム DSQL sink コネクタ → Aurora DSQL" width="900">
</p>

変更は 3 つの部分を通ります。ツールがこれらをお使いの AWS アカウントにデプロイし、監視します。

1. **ソースコネクタ** が、ソースの変更ログを読み取ります。実体は Debezium で、MSK Connect 上で動作します。
   - **MySQL:** 変更ログはバイナリログ (binlog) です。
   - **PostgreSQL:** 変更ログは write-ahead log (WAL) です。論理レプリケーションスロットを通して読み取ります。
2. **Amazon MSK** (Kafka) が、変更を保管します。テーブルごとに **トピック** があり、同じ行の変更は順序が保たれます。
3. **sink コネクタ** が、変更を Aurora DSQL に適用します。これも MSK Connect 上で動作します。

書き込みの競合 (`SQLSTATE 40001`) が起きた **トランザクション** は、sink が再試行します。Aurora DSQL が恒久的に拒否する行は、**dead letter** になります。dead letter は CDC ステップで確認できます ([§4.5](#dlq-を調べる))。

### ツールがソースに書き込むもの

ソースは読み取り専用のままです。例外は次のとおりです。

- **PostgreSQL:** ツールは、論理レプリケーションスロットと、移行対象のテーブルだけを含む publication を作成します。どちらも、CDC インフラを削除すると、ツールが削除します。
- **PostgreSQL の一部の場合:** ツールは、リキーされたテーブルに `REPLICA IDENTITY FULL` を設定します。また、Full Load の後に選択したテーブルを追加する場合などに、ツールが作成した publication を変更します。`REPLICA IDENTITY` の設定は、CDC インフラを削除した後も残ります。
- **`gtid_mode=ON` でない MySQL:** Full load + CDC の実行では、開始位置を記録した直後に `FLUSH BINARY LOGS` を 1 回実行します ([§3.5](03-full-load.md#35-ウォーターマーク--cdc-への橋渡し))。

## 4.2 CDC は *スキーマ* ではなく *データ* を複製する — 重要

CDC が複製するのは行の変更で、DDL ではありません。ソースの `ALTER TABLE`、`CREATE`、`DROP` は、Aurora DSQL に届きません。CDC の実行中にソースのスキーマを変更した場合は、対応する変更を Aurora DSQL に自分で適用してください。

両方の定義が一致するまで、Aurora DSQL が受け取れない行は dead letter になります。この行が再試行されることはありません。該当するテーブルがある間、Cut over はロックされたままです。ロックを解除するには、そのテーブルの最後の dead letter より後に開始した CHECKSUM に合格する必要があります ([§5.5](05-validation.md#55-cdc-の-dead-letter-と切り替え))。

> [!TIP]
> NULL を許容する列を追加するときは、ソースに追加する **前に** Aurora DSQL に追加してください。この順序なら安全で、dead letter は発生しません。

**ソースのスキーマ変更に対処するには**

1. CDC ステップで、**Source schema change detected** バナー、または **Source schema changed on N captured table(s)** の通知を読みます。各行に、テーブルと変更の内容が表示されます。
2. Aurora DSQL でテーブルの定義を修復します。
   - **列の追加または名前変更:** **Fix target schema…** を選択し、文を確認してから **Apply N statement(s)** を選択します。その後、Validation がこの列を比較できるように、Step 1 (Evaluation) を再実行します。
   - **それ以外の変更:** 先に Step 1 を再実行します。次に、修復が必要かどうかと、その方法を [後述の表](#cdc-中のソーススキーマドリフトの検出と対処) で確認します。テーブルの作り直しや列の削除が必要な場合は、手順 3 で CDC を停止するまで待ちます。
3. テーブルの行を最新の状態にします。すでに取り分けられた行は、後から適用されることはありません。
   - **Full load + CDC:** 下の **CDC を停止してテーブルをロードし直すには** に従います。
   - **CDC only:** [行を手作業で修正します](#cdc-only-でテーブルを修復する)。
4. 赤い通知がまだ表示されている場合は、**Check again** を選択します。
5. テーブルを CHECKSUM で検証します。

手順 2 の代わりに、ソースの変更を元に戻すこともできます。

**CDC を停止してテーブルをロードし直すには** (Full load + CDC)

1. [CDC が追いつく](#46-cdc-進捗のモニタリング-マイグレーションモニター)まで待ち、**Stop CDC** を選択します。CDC の停止中は、移行対象のテーブルに DDL を実行しないでください。
2. テーブルの作り直しや列の削除が必要な場合は、ここで行います。
3. **Drop & reload** でテーブルをロードし直します。
4. **Start CDC** を選択します。

> [!WARNING]
> CDC がストリーミングしている間は、修復に Schema Conversion を使わないでください。Apply は **Replace** も含めてブロックされます。Replace はテーブルをロード済みの行ごと削除します。行を戻せるのは **Drop & reload** だけです。

### CDC 中のソーススキーマドリフトの検出と対処

dead letter からソースの構造の変更がわかると、CDC ステップに **Source schema change detected** バナーが表示されます。ツールが自分の判断でターゲットのデータを削除したり書き換えたりすることはありません。

バナーのコードを、次の表で探してください。

| バナーの行 | コード | Aurora DSQL での対処 |
|---|---|---|
| *Column added or renamed at the source* (列の追加または名前変更) | `42703` | [**Fix target schema…**](#fix-target-schema) を選択します。 |
| *A NOT NULL column got no value* (NOT NULL の列に値が来ない) | `23502` | [列、または列の `NOT NULL` を削除します](#not-null-の列に値がない場合)。 |
| *A NULL sent for a NOT NULL column* (NOT NULL の列に NULL が来た) | `23502` | [列の `NOT NULL` を削除します](#not-null-の列に値がない場合)。 |
| *A column's type does not accept the value* (列の型が値を受け付けない) | `42804` (削除では `42883`) | ソースで型が変わった場合は、[テーブルを作り直します](#テーブルを作り直す)。Schema Conversion で選んだ型の場合は、[型を変更した列](#型を変更した列) を参照してください。 |
| *A value does not fit its column* (値が列に収まらない) | `22001`、`22003`、または sink による拒否 | [値を保持できる型](#列が保持できない値) でテーブルを作り直します。 |
| *A CHECK constraint rejected the row* (CHECK 制約による拒否) | `23514` | [`CHECK` を置き換えます](#enum-に値が追加された場合)。 |
| *The key no longer matches the Aurora DSQL primary key* (キーの不一致) | `42P10` | [キーを元に戻すか、テーブルを作り直します](#主キーが変わった場合)。 |

#### テーブルを作り直す

次の変更は、Aurora DSQL ではその場で行えません。テーブルを作り直してください。

- 列の型の変更。
- 主キーの変更。
- 列を `NOT NULL` にする変更。

**テーブルを作り直すには** (Full load + CDC)

1. [CDC が追いつく](#46-cdc-進捗のモニタリング-マイグレーションモニター)まで待ち、**Stop CDC** を選択します。
2. Schema Conversion で新しい定義を確認し、**Replace** で適用します。
3. **Drop & reload** でテーブルをロードします。
4. **Start CDC** を選択します。

CDC only の場合は、[CDC only でテーブルを修復する](#cdc-only-でテーブルを修復する) を参照してください。

#### NOT NULL の列に値がない場合

コードは `23502` です。対処は原因によって異なります。

| 原因 | Aurora DSQL での対処 |
|---|---|
| ソースで列が削除された | `DROP COLUMN` を実行してから、**Drop & reload** を行います。 |
| 除外設定によって列が送られない | `ALTER COLUMN … DROP NOT NULL` を実行します。 |
| PostgreSQL: 大きな値を変更しない更新だった | `ALTER COLUMN … DROP NOT NULL` を実行します。 |
| ソースの列が NULL を許容するようになった | `ALTER COLUMN … DROP NOT NULL` を実行します。 |

- `NOT NULL` は、後から付け直せません。
- 列が削除された場合は、ロードし直す前に `DROP COLUMN` を実行してください。ターゲットにその列が残っている間、**Drop & reload** は実行を拒否します。
- 主キーの列は削除できません。代わりにテーブルを作り直してください。

#### enum に値が追加された場合

MySQL の `ENUM` と PostgreSQL の enum は、どちらも `CHECK` 付きの `text` として格納されます。ソースで値が追加されると、`CHECK` がその値を拒否します (`23514`)。新しい値を含む `CHECK` に置き換えてください。制約の名前はバナーに表示されます。

たとえば `refunded` を許可するには、次の文を 1 つずつ別のトランザクションで実行します。

```sql
ALTER TABLE orders DROP CONSTRAINT orders_status_check;
ALTER TABLE orders ADD CONSTRAINT orders_status_check
  CHECK (status IN ('new', 'paid', 'refunded')) NOT VALID;
```

#### 主キーが変わった場合

コードは `42P10` です。ソースの主キーが変わったか、別のキーでテーブルを適用し直したことが原因です。修復するまで、そのテーブルの挿入と更新はすべて dead letter になります。

- **Full load + CDC:** [テーブルを作り直す](#テーブルを作り直す) か、キーを元に戻してテーブルをロードし直します。**リキーされたテーブル** を作り直す場合は、Start CDC の前に **Delete CDC infrastructure** と再デプロイも必要です。
- **CDC only:** **Start over** を使うか、キーを元に戻して [行を手作業で修正します](#cdc-only-でテーブルを修復する)。

#### Fix target schema

**Fix target schema…** は、実行する文をそのまま表示し、承認したときだけ実行します。実行すると、そのテーブルの CDC が再開します。

- **新しい列** は、NULL を許容し、DEFAULT を持たない列として追加されます。**ENUM** の列は、`CHECK` のない `text` として追加されます。`CHECK` を追加する文は、ダイアログの警告に表示されます。
- **名前が変わった列** は、変更が名前変更と判断できる場合に、値を保ったまま名前が変更されます。たとえば、Step 1 のインベントリの同じ位置に、同じ型で古い名前の列がある場合です。その列が、`text` として格納する配列や `bit varying` のように、[CDC がテキストとして送る PostgreSQL の列](06-limitations.md#cdc-が-full-load-と異なる形で書き込む列) の場合は、Step 1 を再実行してから、**Stop CDC**、**Start CDC** の順に選択します。それまで、新しい値は dead letter になるか、異なる形または NULL で書き込まれます。
- **ツールが名前変更と判断できない場合** は、新しい列として提示され、古い列についての警告が付きます。ダイアログの推測が間違っている場合は、キャンセルして手作業で変更してください。

ダイアログは次の列を追加しません。代わりに、どうすればよいかを表示します。

- 生成列。
- Aurora DSQL が保持できない型の列。PostgreSQL の配列を手動で `text` として追加した場合は、Step 1 を再実行してから、**Stop CDC**、**Start CDC** の順に選択します。
- 除外設定の対象になっている列 ([§13.8](13-excluding-tables-and-columns.md#138-cdc-キャプチャリスト))。キャプチャリストを変更するまで、この列を含む行は dead letter になります。

**主キーまたは CDC キーの列** の名前変更、削除、変更にも、ダイアログは手を加えません。テーブルを作り直す手順を表示します。

#### CDC only でテーブルを修復する

CDC only には、ロードし直すための Full Load ステップがありません。この章で **Drop & reload** と書かれている箇所では、代わりに次のどちらかを行ってください。

- Aurora DSQL で **テーブルを手作業で修正します**。1 トランザクションあたり最大 3,000 行です。
- **Start over** で、テーブルをもう一度移行します。

**該当する行を見つけるには、** dead-letter queue のカードを使います。各レコードの主キーが表示されます。ただし、キーの値が表示されるのは、整数か UUID の場合だけです。キーの値が表示されないテーブルでは、Start over を使ってください。

**列の型を手作業で変更するには**

1. 新しい型の列を追加します。
2. 値を新しい列にコピーします。
3. 古い列を削除します。
4. 新しい列の名前を変更します。

#### バナーに表示されるそのほかの拒否

バナーには、次の表の拒否も表示されます。バナーの行の下に表示される通知は、移行タイプによって異なります。

- **Full load + CDC:** *Stop CDC and reload these tables*
- **CDC only:** *Stop CDC and repair these tables*

| 拒否の内容 | 対処 |
|---|---|
| ターゲットのテーブルが存在しない (`42P01`) | Schema Conversion でテーブルを適用し直し、ロードし直します。CDC only では **Start over** を使います。 |
| 一意キーの競合 (`23505`) | テーブルをロードし直すか、修復します。バナーの行に示された一意インデックスがソースで削除されている場合は、Aurora DSQL でも削除します ([§4.4](#主キー以外の一意インデックス))。 |
| sink が送れない値 (`07006`) | テーブルをロードし直すか、修復します。 |

CDC only でテーブルがなくなった場合に **Start over** が必要なのは、削除の前に適用された行も失われているためです。それらの行は、どの dead letter にも記録されていません。

#### バナーに表示されない dead letter

次の dead letter は、dead-letter queue のカードだけに表示されます。

- Aurora DSQL には大きすぎる値 ([§4.5](#45-値ごとの-1-mib-上限および-dlq))。
- sink が変換できない値。Aurora DSQL で `jsonb` として格納する、PostgreSQL の `timetz[]`、`bytea[]`、精度を指定していない `numeric[]` の列がその例です。
- MySQL または PostgreSQL で、ソースの主キーが削除された後に届いた、キーのない変更。ソーススキーマの再確認が "primary key changed at the source" として報告します。
- そのほかの拒否。たとえば `22P02`、`22007`、`22008`、`22021`、`23503`、`54000` です。

CDC が複製できない列は、Evaluation が事前に `CDC_UNCARRYABLE_COLUMN` として示します。`interval[]`、`money[]`、`tsvector`、pgvector の `vector` など、NULL として届く列も示します ([§6.2](06-limitations.md#62-移行プロセスの制限))。配列の場合は、Schema Conversion で `text` を選びます。CDC は、その配列を Full Load と同じように書き込みます (CDC プラグイン v63 以降)。

#### 列が保持できない値

後述する 3 つの場合を除き、CDC が値を丸めたり変えたりして列に収めることはありません。その行を dead letter にし、**Rows set aside: a value does not fit its Aurora DSQL column** バナーにテーブルと列を表示します。

よくあるのは次の場合です。

- **`boolean` の列に来た、0 と 1 以外の数値。** MySQL の `TINYINT(1)` は、ソースで `ALTER` を実行していなくても、このような数値を保持できます。
- **小数点以下の桁数が、列で保持できる桁数より多い数値。**
- **長すぎる文字列** (`22001`)、または **範囲外の数値** (`22003`)。

ソースの型が広げられた場合や、Schema Conversion で狭い型を選んだ場合にも起こります。

**対処:** 値を保持できる型で [テーブルを作り直します](#テーブルを作り直す)。たとえば `TINYINT(1)` には `smallint` を使います。

> [!NOTE]
> 次の 3 つの場合は、dead letter にならずに値が変わります。
>
> - 小数点以下の桁数がより少ない `numeric` の列に入る `FLOAT` または `DOUBLE` の値。
> - 精度を指定せずに宣言した PostgreSQL の `numeric`。`numeric(18,6)` として格納されます。
> - 値の一部しか保持できない型を自分で選んだ場合。`date` の列に入る日付と時刻や、`real` の列に入る数値がその例です。

バナーの行には、該当する列が最大 6 つ表示されます。バージョン 0.1.600 より前 (sink プラグイン v59 より前) にデプロイした CDC インフラでは、`22001` と `22003` の列名は表示されません。

#### ソースの TRUNCATE

`TRUNCATE` は複製されません。そのため、ソースで削除した行がターゲットに残ります。`TRUNCATE` は dead letter になり、CDC ステップに **Source TRUNCATE was not replicated** と表示されます。その後の変更は引き続きストリーミングされます。ただし、そのテーブルが CHECKSUM に合格するまで、Cut over はロックされたままです。

**TRUNCATE したテーブルを修復するには**

1. **Stop CDC** を選択します。
2. 余分な行を取り除きます。
   - **Full load + CDC:** **Drop & reload** でテーブルをロードし直します。**Append** では行を取り除けません。
   - **CDC only:** ソースにもう存在しない行を削除します。1 トランザクションあたり最大 3,000 行です。
3. **Start CDC** を選択し、テーブルを CHECKSUM で検証します。

単一列の整数キーを持つテーブルでは、Validation の **Reconcile every record** で余分な行を見つけられます。余分な行の数と、キーのサンプルが表示されます。

ステージングテーブルのように、アプリケーションが定期的に TRUNCATE するテーブルで、データが不要な場合は、移行の対象から外してください。

#### パーティションのメンテナンス

**パーティションのメンテナンスは、切り替えまで止めてください。** パーティションを操作する文の中には、変更イベントを残さずに行を変えるものがあります。CDC は何も報告しません。余分な行や不足している行は、Validation でしか確認できません。

- **MySQL:** `TRUNCATE PARTITION` と `DROP PARTITION`。
- **PostgreSQL:** パーティションの削除、デタッチ、truncate。すでに行があるパーティションのアタッチも該当します。

このような文をすでに実行した場合は、`TRUNCATE` と同じ手順でテーブルを修復してください。

#### 定義が一致しない間は適用が遅くなる

テーブルの定義が一致しない間、sink はそのテーブルの変更を 1 トランザクションに 1 行ずつ適用します。そのため、ほかのテーブルも含めて Stream lag が増えることがあります。次の場合に起こります。

- 列またはテーブルがない。
- キーまたは型が変わった。
- `NOT NULL` の列に値がない。
- 生成列に値が送られた。

修復すると、バッチでの適用に戻ります。戻るまでの時間は、最後の拒否から最長 60 秒です。一意制約や `CHECK` の違反のように値が拒否された場合は、その値を含むバッチだけが遅くなります。

### dead letter にならない変更: ソーススキーマの再確認

ソースの変更の中には、拒否が起きないものがあります。この場合、dead letter もバナーも表示されません。

| ソースの変更 | Aurora DSQL への影響 |
|---|---|
| 列の削除 (ターゲットの列が NULL を許容するか、DEFAULT を持つ場合) | 新しい行には NULL または DEFAULT が入ります。更新された行には古い値が残ります。 |
| より広い `VARCHAR` や整数型への変更 (ターゲットが引き続き受け入れる場合) | 値はそのまま保たれます。 |
| `FLOAT` または `DOUBLE` への変更 (ターゲットが `numeric(p,s)` の場合) | 小数点以下の桁数がより多い値は丸められます。 |
| テーブルの削除、名前変更、別のスキーマへの移動 | ターゲットのテーブルが更新されなくなります。 |
| PostgreSQL: 生成列、または `tsvector` のように CDC が変換できない型の列 | その列の値は届きません。 |
| NULL の可否、または主キーの変更 | まだ行が拒否されていなくても、定義が異なっています。 |

このような変更を見つけるため、ツールはキャプチャ対象のテーブルの定義をソースから読み直し、Step 1 (Evaluation) のインベントリと比較します。

- **タイミング:** 多くても 5 分に 1 回です。CDC モニター、Validation、Cut over のいずれかを開いている間だけ行います。テーブルのデータは読みません。
- **比較するもの:** テーブルの有無、列名、型、NULL の可否、主キーです。
- **比較しないもの:** 除外した列、CDC がキャプチャしない生成列、既定値、コメント、照合順序、インデックスです。

違いがあると、CDC ステップに表示され ([§4.6](#ソーススキーマの再確認))、そのテーブルが原因で Cut over が保留されます。保留を解除するには、[変更に対処](#42-cdc-は-スキーマ-ではなく-データ-を複製する--重要) してから、CHECKSUM に合格してください ([§5.7](05-validation.md#57-ソーススキーマの変更と切り替え))。

> [!NOTE]
> **Fix target schema…** が追加した列は、定義の一部として扱われます。名前を変更した列は、定義の一部として扱われません。名前変更の後は、Step 1 を再実行してください。

#### 名前変更または削除されたテーブル

CDC がキャプチャするのは、デプロイしたときのテーブル名です。そのため、このようなテーブルをその場で修復することはできません。次のどちらかを選んでください。

- **名前を変更した場合:** ソースで元の名前に戻すか、**Start over** で新しい名前のテーブルとして移行します。
- **意図して削除した場合:** Step 1 を再実行します。その後、Cut over で、削除を了承するかどうかの確認を求められます。

その後の変更の扱いは、エンジンによって異なります。

- **MySQL:** 古い名前でテーブルを作り直すと、その変更は同じターゲットのテーブルに流れ込みます。
- **PostgreSQL:** 名前を変更したテーブルの変更が古いターゲットに届くのは、コネクタが再起動するまでです。

## 4.3 Full Load から CDC へのギャップのない引き継ぎ

**Full load + CDC** では、Full Load が行をコピーし、CDC が Full Load の開始以降のすべての変更を適用します。変更が漏れることも、重複することもありません。

### 仕組み

1. **Full Load が、開始時にウォーターマークを記録します** ([§3.5](03-full-load.md#35-ウォーターマーク--cdc-への橋渡し))。
   - **MySQL:** binlog の `file:position`、GTID セット、ソースの `gtid_mode`。
   - **PostgreSQL:** Full Load が作成するレプリケーションスロットの位置。
2. **CDC が、そのウォーターマークから始まります。** 読み取るのはそれより後の変更だけで、行をもう一度読むことはありません。
3. **すべての変更は、主キーで適用されます。** 同じ変更が 2 回届いても、結果は 1 行のままです。

このウォーターマークが、**Automatic** の開始位置です。MySQL では、代わりに **Manual** の開始位置を選べます。

### CDC を開始する前に

**両方のエンジン**

- **Full Load を完了させてください。** 完了するまで、CDC ステップには *Start CDC waits for the Full Load to finish* と表示されます。逆に、CDC がストリーミングしている間、Full Load ステップは何も実行しません。
- **Full Load の後にテーブル集合を変更する場合** は、[§13.7](13-excluding-tables-and-columns.md) を参照してください。

**MySQL: binlog を残してください。** CDC を開始するときに、ウォーターマークの位置の binlog が残っている必要があります。保持期間を設定していない場合、Aurora MySQL は通常 1 日以内に binlog を削除し、RDS for MySQL は binlog を保持しません。保持期間は Full Load の前に設定してください ([§1.6](01-setup.md#16-cdc-のためのソース準備))。

binlog がすでにない場合は、**Re-run Full Load** を **Drop & reload** で実行し、新しいウォーターマークを記録します。ストリーミングしたことのあるスタックでは、先に CDC インフラを削除して再デプロイしてください。

**PostgreSQL: スロットを監視してください。** ソースには `wal_level=logical` が必要です。スロットは CDC がまだ必要とする WAL を保持します。そのため、使われていないスロットがあると、ソースのディスクがいっぱいになることがあります。スロットが大きく遅れて `wal_status='lost'` になると、Start CDC はブロックされます。

#### Full Load が Append で実行された場合

**対処:** Start CDC の前に、**Re-run Full Load** を **Drop & reload** で実行します。CDC only の場合は、その実行の間だけ移行タイプを Full load + CDC に切り替えます。

**理由:** 既定の *Append* は、ターゲットにすでにあった行をそのまま残します。その行がソースと違っていれば、違いも残ります。

**画面の表示:**

- Full Load のダイアログが事前に警告します。*CDC from this run's new start point needs 'Drop & reload' …* と表示されます。
- その後、開始位置のカードに *Gapless only if this Full Load did not append* と表示されます。この通知は Start CDC をブロックしません。Append しなかったコピーの後にも表示されることがあります。Drop & reload の後に消えます。

### CDC を開始する

先にインフラをデプロイし、その後でコネクタを開始します。デプロイでは、MSK Serverless クラスター、VPC 内のネットワーク、コネクタのプラグイン、IAM ロールが作成されます。

> [!IMPORTANT]
> CDC インフラは、デプロイしてから削除するまで課金されます。CDC を停止している間も同じです。デプロイのダイアログに見積もりが表示されます。

**CDC インフラをデプロイするには**

1. Data Migration ステップで、CDC の前提条件チェックを実行します。
2. チェックの下にある **CDC streaming infrastructure** を開くか、CDC ステップを開きます。Full load + CDC では、Full Load の実行中にもデプロイできます。
3. VPC ID を入力し、ほかの値を確認します。
4. **Deploy CDC infrastructure** を選択し、通知とコストを確認します。ダイアログに **Start CDC when …** のチェックボックスがあり、CDC を自分で開始したい場合は、選択を解除します。
5. **Deploy** を選択します。通常は 2–5 分で終わりますが、20 分は見込んでおいてください。CDC が始まるまでは、何もストリーミングされません。

> [!TIP]
> Full load + CDC では、Full Load を開始するときにインフラをデプロイしてください。ロードが終わった時点で、インフラの準備ができています。CDC を開始するまでの費用は、CDC の実行中のおよそ半分です。

**Full Load の後に CDC を自動で開始するには** (Full load + CDC)

1. Start Full Load のダイアログで、**Start CDC when the load is done** を選択したまま確定します。
2. インフラがまだデプロイされておらず、ツールが VPC を把握している場合は、デプロイのダイアログが開きます。値を確認し、**Deploy** を選択します。開かない場合は、上の手順でデプロイします。
3. この後は、ブラウザを閉じてもかまいません。すべてのテーブルのロードが終わり、インフラの準備ができると、CDC が始まります。

ツールは、先に Start CDC のダイアログと同じチェックを行います。チェックが 1 つでも失敗または警告になると、CDC は始まりません。CDC ステップとアクティビティログに *CDC did not start by itself* と理由が表示されるので、原因を解消してから、自分で CDC を開始してください。CDC が始まる前にアプリが再起動した場合も、自分で開始してください。ツールはこの選択を保存しません。

**CDC を自分で開始するには**

1. Full Load が完了したら、ページヘッダーの **Continue to CDC** を選択します。CDC を開始するまで、ヘッダーには *Full Load done - CDC not started* と表示されます。
2. **CDC start point** カードで、**Automatic** のままにします。
3. **Ready to start CDC** の下に表示されるテーブルを確認し、**Start CDC** を選択します。
4. ダイアログで、赤い通知をすべて解消します。たとえば、この移行の外部キーがすでに Aurora DSQL にある場合は、**Remove foreign keys** を選択します。外部キーは Cut over で追加し直します。
5. **Start CDC** を選択します。コネクタの開始には、通常 5–6 分かかります。
6. ヘッダーに *CDC is streaming* と表示されるまで待ち、その後は **Stream lag** を確認します ([§4.6](#46-cdc-進捗のモニタリング-マイグレーションモニター))。開始した直後に *CDC state not read yet* と表示されるのは正常です。Amazon CloudWatch がコネクタの状態を報告するまで数分かかります。後でコネクタが失敗した場合は、ヘッダーに *CDC stopped - action needed* と表示されます。

**Start の後にコネクタが 1 つしかない場合は、** **Retry CDC** を選択し、足りないコネクタを作成します。何度も失敗する場合は、**Clean up leftover connector** を選択してから、もう一度開始します。

#### CDC インフラが別のソースを読み取っている場合

CDC インフラは、デプロイしたときに接続していたソースを読み取ります。CDC ステップに *Source of this pipeline* と表示されます。現在、別のソースに接続している場合、**Start CDC** と **Retry CDC** はブロックされ、そのスタックをアタッチするボタンも表示されません。

| 画面の表示 | 対処 |
|---|---|
| *This CDC infrastructure reads a different source database*。エンジン、ポート、または PostgreSQL のデータベースが違います。 | このパイプラインを使うには、Connect ステップでそのソースに接続します。現在のソースのまま進めるには、通知の下に別の CDC スタック名を入力して **Use this name** を選択し、2 つ目のパイプラインをデプロイします。 |
| *Check that this CDC infrastructure reads your source database*。ホスト名だけが違います。 | ライターエンドポイントとクラスターエンドポイントのように、2 つの名前が同じデータベースを指す場合は、**Both names are the same database** を選択します。そうでない場合は、上の行と同じ対処をします。 |

#### CDC スタック名を別の移行が使っている場合

どのセッションも、同じ CDC スタック名を最初に提案します。そのため、別の Aurora DSQL クラスターへの移行が、すでにその名前のスタックを使っていることがあります。ツールは、このセッションからそのスタックを開始、停止、変更、削除しません。

| 画面の表示 | 対処 |
|---|---|
| *The CDC stack … belongs to another migration* | この移行では、通知の下に別の CDC スタック名を入力して **Use this name** を選択し、インフラをデプロイします。既存のスタックを操作するには、Connect ステップでそのクラスターに接続します。 |
| *Test the target connection first: the CDC stack … writes to another cluster* | Connect ステップで **Test target connection** を選択してから、もう一度試します。 |

#### 別のセッションが CDC を開始した場合

パイプラインを開始していないセッションには、その履歴がありません。その場合でも、ツールはターゲットに書き込んでいるパイプラインを見つけ、そのパイプラインが書き込むテーブルを保護します。

| 画面の表示 | 対処 |
|---|---|
| Full Load のダイアログ、または **Change & reload** の *A CDC pipeline is writing to these tables now*。どの移行タイプでも、これらのテーブルの Start、Retry、Reload はブロックされます。Schema Conversion の **Replace** もブロックされます。 | パイプラインを開始したセッションで **Stop CDC** を選択します。そのセッションがない場合は、移行タイプを **Full load + CDC** に変更し、メッセージに表示されたスタックをアタッチしてから、CDC ステップで **Stop CDC** を選択します。スタックの最後の更新が失敗したと表示された場合は、先にメッセージのコマンドでその更新を元に戻します。このセッションではスタックをアタッチできないと表示された場合は、[新しいセッションを使います](#このセッションでアタッチできないパイプラインを停止する)。 |
| Data Migration ステップの *The load did not start*。ツールはロードの開始時にもう一度確認し、その時点でパイプラインが実行中でした。 | 何も読み書きしていないため、前回のロードとその検証結果は引き続き有効です。上記の手順でパイプラインを停止してから、ロードをもう一度開始します。 |
| *The tool could not check whether a running CDC pipeline writes to these tables*。ツールがこのリージョンの CloudFormation を読み取れないか、CDC スタックの最後の更新が失敗したため CDC が実行中か判断できません。 | そのまま続行できます。このクラスターで CDC を使用している場合は、先に CDC が停止していることを確認してください。 |

##### このセッションでアタッチできないパイプラインを停止する

別のソースを読み取るスタック、別の Aurora DSQL クラスターに書き込むスタック、選択したテーブルの一部しかストリーミングしないスタックは、このセッションにアタッチできません。アタッチするために選択を減らさないでください。一度アタッチすると、テーブル一覧がそのテーブルでロックされます。代わりに、新しいセッションからパイプラインを停止します。

1. ブラウザのプライベートウィンドウでツールを開きます。新しいセッションが始まり、元のセッションの選択はそのまま残ります。
2. スタックが読み取るソースと、スタックが書き込むターゲットに接続します。
3. Evaluation を実行します。実行するまで、Data Migration にスタックは表示されません。
4. Data Migration で **Full load + CDC** を選択します。テーブルは選択せずに、スタックをアタッチします。
5. CDC ステップで **Stop CDC** を選択します。

##### セッションがパイプラインから取り込むテーブル

CDC を含む移行タイプでは、Full Load の記録もテーブルの選択もないセッションは、パイプラインがストリーミングするテーブルを自動で選択します。Validation と Cut over も、それらのテーブルだけを対象にします。この選択は、スタックをアタッチしたとき、またはこのセッションで使う名前のスタックが現在のターゲットに書き込んでいるときに行われます。テーブル一覧には、どのスタックから取り込んだ選択かが表示されます。

ほかのテーブルを移行するには、その CDC インフラをほかの移行が使っていないことを確認してから、CDC ステップで削除します。削除すると、Schema Conversion で変換したテーブルがもう一度選択されます。続ける前に、前提条件チェックをもう一度実行してください。このセッションの Data Migration がすでに完了している場合は、代わりに **Start over** を選択します。

#### Manual の開始位置を使う (MySQL)

手順 2 で **Manual** を選択します。次に **Fetch current position** を選択するか、位置を入力し、**Use this start point** を選択します。

> [!NOTE]
> バージョン 0.1.565 以前で保存した Manual の開始位置には、GTID セットが残っていません。`gtid_mode=ON` のソースでは、ちょうどその位置で実行済みだった GTID セットを入力してください。または、もう一度 **Fetch current position** を選択してください。この場合、開始位置は現在の位置に移ります。

### Full load only の後に CDC を開始する

Full load only で実行した後からでも、変更を失わずに CDC を開始できます。先に次の点を確認してください。

- **以前のロードの行が残っているテーブルに Append した場合:** **Re-run Full Load** を **Drop & reload** で実行します。
- **`gtid_mode=ON` でない MySQL:** ウォーターマークを記録した瞬間にコミット中だったトランザクションが、漏れることがあります。CDC が追いついたら、**Row count + checksum** で検証してください。正確な開始位置が必要な場合は、Full load + CDC として Full Load をもう一度実行します。

Start CDC の動作は、エンジンによって異なります。

- **PostgreSQL:** ソースコネクタが自分のスロットを作成し、**先に、選択したすべてのテーブルのスナップショットを取り直します**。そのため、ソースをもう一度読み取ります。過去の位置にスロットを作ることはできないためです。
- **MySQL:** CDC はウォーターマークから始まります。もう一度読み取ることはありません。

**MySQL で、ストリーミングしたことのあるスタックを使う場合、** Start CDC はより新しい開始位置を拒否します。次のようにしてください。

1. 移行タイプを CDC only に変更します。
2. CDC ステップで CDC インフラを削除し、もう一度デプロイします。
3. CDC を開始します。

移行タイプの選び方は、[第 0 章](00-before-you-begin.md#移行タイプを選ぶ) を参照してください。

### 再開始

**Stop CDC** は、2 つのコネクタを削除します。MSK、ネットワーク、記録済みの位置は残ります。そのため、次の Start はその位置から続きます。行をもう一度読むことはありません。

**CDC を停止して再開始するには**

1. CDC ステップで **Stop CDC** を選択し、確認します。
2. テーブルの再ロードなど、CDC の停止が必要な作業を行います。
3. カードに **Ready to resume CDC** と表示されたら、**Start CDC** を選択し、ダイアログでも **Start CDC** を選択します。

> [!WARNING]
> CDC を長く停止したままにしないでください。sink がまだ適用していない変更は、MSK のトピックにしかありません。そのため、変更が漏れずに再開始できるのは、トピックがその変更を保持している間だけです。トピックは変更を 30 日間保持します。0.1.618 以前でデプロイしたスタックが保持するのは、7 日間、パーティションあたり最大 250 GiB です。Start CDC はこの点を確認しません。
>
> sink が 7 日を超えて動いていなかった場合、次の Start は、保持されている変更をすべてもう一度適用することがあります。CDC が追いついたら、**Row count + checksum** で検証してください。

次の点にも注意してください。

- **PostgreSQL:** CDC の停止中も、スロットがソースに WAL を保持させます。ソースのディスク使用量が増えます。
- **MySQL:** 再開始するときに、記録済みの位置の binlog が残っている必要があります。
- **再開始を何度も行う場合:** 再開始のたびに MSK のパーティション容量が消費され、解放されません。回数が多くなると、CDC インフラの削除と再デプロイが必要になることがあります。
- **主キーの[新しい型に値が収まりきらない](06-limitations.md#新しい型に値が収まりきらない主キー)テーブルと、主キーの型が保持する秒の小数桁数が 6 桁より少ないテーブル:** 開始した後、sink が、そのテーブルの以前の変更を最大 300 万件まで先に読み直すことがあります。テストでは、100 万件に 22 秒かかりました。その間、そのテーブルの新しい変更は待機し、**Stream lag** は更新されません。

#### 次の Start が行うこと

Stop CDC の後、または CloudFormation が Start をロールバックした後、次の Start は記録済みの位置から続きます。PostgreSQL では、スロットの位置です。適用されていない変更をトピックが保持していれば、何もする必要はありません。

次の状況では動作が異なります。

| 状況 | Start CDC の動作 | 必要な操作 |
|---|---|---|
| トピックの保持期間が過ぎた | 期限が切れた変更を、エラーなしで飛ばします。 | 下の手順で、新しいトピックに移します。 |
| MySQL: ストリーミングしたことのあるスタックで、より新しい開始位置を使う | 拒否します。*This CDC stack cannot start from a newer start point* と表示されます。 | 下の手順で、新しいトピックに移します。 |
| MySQL: 新しい開始位置での最初の Start | キャプチャ対象のテーブルが、その位置以降に変わっていないかを確認します ([第 6 章](06-limitations.md))。行をもう一度読むことはありません。 | なし。 |
| PostgreSQL: ソースコネクタが最初のスナップショットを完了していない | 選択したすべてのテーブルのスナップショットを取り直します。 | なし。 |

**新しいトピックに移すには**

1. Manual の開始位置を使う場合と、MySQL で CDC only を使う場合は、先に [CDC を新しい開始位置に移す](06-limitations.md#cdc-を新しい開始位置に移す) を読みます。
2. **Delete CDC infrastructure** を選択し、もう一度デプロイします。新しいスタックのトピックは空です。
3. **Full load + CDC** では、**Re-run Full Load** を **Drop & reload** で実行します。**CDC only** では、この手順は不要です。
4. **Start CDC** を選択します。PostgreSQL の CDC only では、選択したすべてのテーブルのスナップショットを取ります。

### Start CDC がブロックされるとき (PostgreSQL ソース)

Start CDC は、コネクタを作成する前に、publication、レプリケーションスロット、継承の子テーブルを確認します。表示されたメッセージを次から探してください。

**次の場合は、後述の手順だけで解決します。**

- *Replication slot invalidated*
- *CDC's replication slot is not at this Full Load's start point*
- publication またはスロットがない
- publication に、選択したテーブルが含まれていない

**次の場合は、先に別の操作が必要です。**

| 表示される内容 | 先に行うこと | その後 |
|---|---|---|
| *CDC's publication does not publish every change type* | ソースで、publication の所有者として `ALTER PUBLICATION … SET (publish = 'insert, update, delete')` を実行します。 | 後述の手順に従います。その間に漏れた変更は、この手順でしか取り戻せません。 |
| 同じ名前のスロットが別のデータベースのものであるか、論理 `pgoutput` スロットではない | そのスロットを削除するか、この移行に専用の CDC スタック名を付けます。 | 後述の手順に従います。CDC only では、代わりに CDC をもう一度開始します。 |
| *CDC cannot snapshot a table that has inheritance child tables* | Full load + CDC: なし。CDC only: 移行タイプを Full load + CDC に切り替えます。 | 後述の手順に従います。テーブルの選択をまだ変更できる場合は、親テーブルのチェックを外しても解決します。 |

**次のメッセージは、Start CDC をブロックしません。** *CDC's publication and replication slot could not be checked* と表示された場合、上の確認は実行されていません。Connect ステップでソースの接続をテストしてから、Start CDC をもう一度開いてください。

**手順:** スタックのコネクタを開始したことがあるかどうかで異なります。CloudFormation がロールバックした Start も、開始したことがあるものとして扱います。

**一度も開始していない場合**

- **Full load + CDC:** **Re-run Full Load** を **Drop & reload** で実行します。これにより、スロットが作り直されます。次に **Start CDC** を選択します。
- **CDC only:** 先に移行タイプを Full load + CDC に切り替え、同じ操作を行います。
- **Full Load を再実行したくない場合:** Start CDC のダイアログで **Re-snapshot every table instead** を選択します。この選択肢が表示されるのは、スナップショットを取り直す Start が確認に合格する場合だけです。合格しない場合は、*Re-snapshot every table is not offered here: a Start that re-snapshots is refused too.* と表示されます。上のどちらかの方法を使ってください。

**以前に開始したことがある場合:** どの sink も適用していない変更が、CDC のトピックに残っている可能性があります。そのため、スナップショットの取り直しは選べません。

- **Full load + CDC:** **Delete CDC infrastructure** を選択してもう一度デプロイし、**Re-run Full Load** を **Drop & reload** で実行します。次に **Start CDC** を選択します。
- **CDC only:** **Delete CDC infrastructure** を選択してもう一度デプロイし、**Start CDC** を選択します。選択したすべてのテーブルのスナップショットが取られます。その間にソースで削除された行は Aurora DSQL に残り、Validation が EXTRA の行として報告します。

**記録されたスナップショットの取り直しを取り消すには** (*Manual re-snapshots instead of resuming from this load's slot* と表示されている場合)、開始位置のカードで **Resume from the Full Load's slot instead** を選択します。

> [!IMPORTANT]
> 同じ AWS アカウントとリージョンで複数の移行を行う場合は、移行ごとに異なる CDC スタック名を付けてください。PostgreSQL では、スロットの名前も CDC スタック名から決まります。

### そのほかの Start CDC のメッセージ

次のメッセージが表示された場合、Start CDC は何も変更せずに止まります。

| メッセージ | 対処 |
|---|---|
| *A table needs a Kafka topic with one partition* | [新しい型に値が収まりきらない主キー](06-limitations.md#新しい型に値が収まりきらない主キー) を持つテーブルのトピックに、パーティションが 2 つ以上あります。CDC インフラをデプロイした後に、型を変更したか、テーブルを追加した場合です。**Delete CDC infrastructure** を選択し、もう一度デプロイします。または、Schema Conversion で列を変換後の型に戻して適用し、**Drop & reload** でテーブルをロードし直します。 |
| *The column types on Aurora DSQL could not be read* | もう一度 **Start CDC** を選択します。再び失敗する場合は、Connect ステップでターゲットへの接続をテストします。 |
| *The MySQL version of the source could not be read* | Connect ステップでソースへの接続をテストしてから、もう一度 **Start CDC** を選択します。 |
| *Too many key columns to send as text* (PostgreSQL) | Aurora DSQL で `text` として格納する `bit varying`、`numeric`、`money`、配列の主キーの列が多すぎて、列名が CDC の設定に収まりません。Schema Conversion で一部の列の型を変更して、テーブルを作り直します。または、**Start over** を使い、このようなテーブルを減らして移行します。 |

## 4.4 sink がデータパスで DSQL の制約を処理する方法

Aurora DSQL の制約のほとんどは、sink が代わりに処理します。次の表に、利用者が気づく可能性のある動作をまとめます。

| Aurora DSQL の制約 | sink の動作 |
|---|---|
| **IAM 認証 (パスワードなし)** | 有効期間の短いトークンで接続し、期限が切れる前に更新します。 |
| **書き込みの競合 (`SQLSTATE 40001`)** | **トランザクション** 全体を、間隔を延ばしながら最大 10 回再試行します。その後も試行を続けます。 |
| **一時的な状態 (`XX000`、"server unavailable")** | Aurora DSQL が応答するまで、同じように再試行します。この行は **dead letter になりません**。 |
| **1 トランザクションあたり最大 3,000 行、10 MiB** | 変更を小さなトランザクションに分割します。 |
| **接続の切断または拒否** | 新しいトークンで再接続し、同じ変更をもう一度適用します。dead letter は発生しません。 |
| **一意インデックス** | 競合する変更を最大 5 分間保留します。[次のセクション](#主キー以外の一意インデックス) を参照してください。 |

`XX000` が続くと、CDC ステップに、sink が変更を適用していないと表示されます。ストリームは自動的に再開します。このエラーが繰り返し発生する場合は、AWS サポートに問い合わせてください。

### 主キー以外の一意インデックス

通常、ここで行うことはありません。sink が待つ間に、競合は解消します。

Aurora DSQL は、一意インデックスをその場で検査します。そのため、別の行がまだ同じ値を持っていると、変更を拒否することがあります (`23505`)。原因になるソースの変更は、次の 2 つです。

- **主キーの `UPDATE`。** CDC は、これを削除と挿入として複製します。どちらが先に届くかは決まっていません。
- **ある行から別の行に移る一意の値。** たとえば、あるユーザーが手放したメールアドレスを、別のユーザーが使う場合です。

**sink の動作。** 値を空ける変更が適用されるまで、拒否された変更と、同じパーティションにあるそれ以降の変更を保留します。ほかのパーティションでは適用が続きます。待っている時間は、そのテーブルの Stream lag に表れます。

**待つ時間。** 最大 5 分です。5 分は、保留された変更ごとに数えます。Aurora DSQL の障害で待機が中断した場合は、さらに長くなります。それを過ぎると、変更は dead letter になります。*a unique constraint rejected the row* と表示され、インデックス名が付きます。

**変更をスキップする場合。** リキーされていないテーブルでは、同じ行の後の変更が保留中の変更を完全に置き換える場合、sink は保留中の変更をスキップします。後の変更が適用されるまで、その行には以前の値が残ります。リキーされた (Composite key) テーブルでは、何もスキップしません。

同じ一意の値を待っている変更は、それでも dead letter になることがあります。該当する場合と修復方法は、[§6.2](06-limitations.md#62-移行プロセスの制限) にあります。

### 外部キー (切り替え時、ドレインの後に適用)

**CDC がストリーミングしている間、Aurora DSQL に外部キーがあってはいけません。** 異なるテーブルの変更は、親、子の順に届くとは限りません。外部キーがあると、子の行が拒否されます (`23503`)。外部キーを削除するまで、Start CDC はブロックされます。

**外部キーは、切り替えのときに追加します。** 最後の変更が適用された後に行ってください。

1. 各キーは、すぐに `NOT VALID` として追加されます。この時点から、新しい書き込みがすべて検査されます。
2. その後、Aurora DSQL がロード済みの行をバックグラウンドで検証します ([第 2 章](02-evaluation-and-schema-conversion.md))。

> [!IMPORTANT]
> **MySQL:** `ON DELETE` や `ON UPDATE` のアクションによる子の行の変更は、binlog に記録されません。そのため、Aurora DSQL には届かず、検証が失敗することがあります。**I've cut over to DSQL** は、このようなキーが検証されるまで待ちます。検証なしで切り替えることを選んだ場合は待ちません。

### トリガーとルーチン

**トリガーは、切り替えのときに作成してください。** 最後の変更が適用された後に行います。ツールは、トリガーもルーチンも作成しません。

CDC が書き込む変更には、ソースのトリガーが行った処理がすでに含まれています。CDC のストリーミング中に同じトリガーが Aurora DSQL でも動くと、同じ処理が 2 回行われます。トリガーによる書き込みも、1 トランザクションあたり 3,000 行の上限に数えられます。

- **トリガーを事前に用意するには、** テーブルへの書き込みがない間に作成します。すぐに `ALTER TABLE … DISABLE TRIGGER …` で無効にし、切り替えのときに `ENABLE TRIGGER` で有効にします。
- **ルーチン** は、呼び出される前であれば、いつ作成してもかまいません。
- **ロードし直した後は、** テーブルのトリガーを作り直してください。**Drop & reload** と Schema Conversion の Replace は、トリガーも削除します。

CDC の書き込みで起動する有効なトリガーがあると、Start CDC のダイアログがそれぞれについて警告します (*N enabled triggers on tables CDC writes*)。トリガーを無効にする文も表示されます。Retry CDC ではダイアログが開かないため、警告はアクティビティログに書き込まれます。

### 古い CDC プラグインの CDC インフラ

ツールをアップグレードしても、CDC インフラは、デプロイしたときの CDC プラグイン (ソースコネクタと sink) を使い続けます。その場合、CDC ステップに *This CDC infrastructure runs older CDC plugins* と表示されます。

現在のプラグインにするには、**Delete CDC infrastructure** を選択し、もう一度デプロイします。以前のバージョンとの違いと、削除による影響は、[§6.2](06-limitations.md#以前のバージョンでデプロイした-cdc-インフラ) にあります。

#### PostgreSQL のネットワークアドレス

Aurora DSQL で `inet`、`cidr`、`macaddr`、`macaddr8` のいずれかになる列には、バージョン 0.1.592 以降 (sink プラグイン v58) でデプロイした CDC インフラが必要です。

それより古いスタックでは、Start CDC と Retry CDC がそのテーブルを拒否します (*This CDC infrastructure cannot stream network-address columns*)。Full load + CDC では、Full Load ステップがロードの前に警告します。

次の列には影響しません。

- `text` として格納した列。
- 除外設定の対象になっている列。
- STORED の生成列。

#### 型を変更した列

古い CDC プラグインの CDC インフラは、次の列に書き込めません。

| 列 | CDC プラグイン | dead letter になる変更 |
|---|---|---|
| Schema Conversion で型を `uuid`、`jsonb`、`date`、`numeric` などに変更したテキストの列 | v61 より前 | テーブルのすべての挿入と更新 |
| `TIME` や `INT` などの別の型から `text` に変更した主キーの列 | v61 より前 | すべての削除 |
| `text` に変更した MySQL の `FLOAT` または PostgreSQL の `real` の主キーの列 | v62 より前 | すべての削除 |
| `uuid` に変更した MySQL の `BINARY` または `VARBINARY` の列 | v62 より前 | その列に値があるすべての変更 |

CDC ステップに、該当する列が表示されます (*This CDC infrastructure cannot write a column whose type was changed*)。Full load + CDC では、ロードの前に Full Load ステップにも表示されます。Start CDC は選択できるままなので、先に次のいずれかを行ってください。

- **Delete CDC infrastructure** を選択し、もう一度デプロイします。
- Schema Conversion で列を変換後の型に戻し、**Drop & reload** でテーブルをロードし直します。主キーの `BINARY` または `VARBINARY` の列では、この方法は使えません。Aurora DSQL がキーの `bytea` を拒否するためです。

どのプラグインでも、変更した型の一部は、CDC が Full Load と異なる形で書き込みます。[§6.2](06-limitations.md#cdc-が-full-load-と異なる形で書き込む列) を参照してください。

## 4.5 値ごとの 1 MiB 上限、および DLQ

Aurora DSQL は、**1 MiB を超える単一の値** を拒否します。サイズの測り方は型によって異なります。

- **`bytea`:** 元のサイズで測ります。
- **`text`、`json`、`jsonb`:** Aurora DSQL が圧縮した後のサイズで測ります。そのため、1 MiB を超える値でも収まることがあります。

結果は、値のサイズと、その値を運ぶ変更イベント全体のサイズで決まります。

| サイズ | 結果 |
|---|---|
| **1 MiB 以下の値** | 適用されます。 |
| **1 MiB を超える `bytea` の値** | sink が **書き込む前に** 拒否し、行を dead letter にします。 |
| **1 MiB を超える `text` または JSON の値** | Full Load と同じように、Aurora DSQL に送られます。圧縮して 1 MiB 未満になれば格納されます。ならなければ、行は dead letter になります。 |
| **4 MiB を超える変更イベント** | ソースコネクタが停止し、**すべてのテーブルの CDC が止まります**。dead letter は発生しません。 |

サイズが原因で拒否された行は、特大の値として dead letter になります。ほかの変更は流れ続けます。

> [!WARNING]
> 変更イベントがこれほど大きくなる可能性のある列は、CDC インフラをデプロイする **前に** 除外してください。MySQL の `UPDATE` は、変更前と変更後の行を両方運びます。そのため、約 2 MiB の値でも、変更イベントが 4 MiB になることがあります。`REPLICA IDENTITY FULL` を設定した PostgreSQL のテーブルでも同じです。MySQL の `JSON` の値は、MySQL が出力するテキストのサイズで計算します。格納されている値より大きくなることがあります。

**大きな列を除外するには**

1. Data Migration ステップで、テーブル一覧の下にある **Exclude tables & columns...** を開きます。
2. *Oversized-LOB candidates* セクションを確認します。Evaluation が `OVERSIZED_LOB` として示した列が表示されます。
3. 列のルールを追加し、保存します。

キー列と、ドメインが `NOT NULL` の列は除外できません ([§13.5](13-excluding-tables-and-columns.md#135-特大-lob-の候補と-check-sizes))。

ツールが書き込む行では、除外した列は NULL になります。CDC の開始前から Aurora DSQL にあった行には値が残ります。そのような行は Validation が数えます。

### dead letter になる変更

sink が dead letter にする変更は、次の 2 種類です。

- **Aurora DSQL が恒久的に拒否する変更。** 特大の値、列の不足、型の不一致、`CHECK` や一意制約の違反がその例です。
- **列が正確に保持できない値** ([§4.2](#列が保持できない値))。

一時的な失敗は再試行され、dead letter にはなりません。

dead letter が **再試行されることはありません**。ストリームのほかの部分は続きます。sink が変更を適用することも dead letter にすることもできない場合は、その変更を飛ばさずにコネクタが停止します。

### DLQ を調べる

CDC ステップの **Dead-letter queue (poison records)** カードに、取り分けられた変更が表示されます。レコードの数は、カードの見出しに表示されます。

**dead letter を調べるには**

1. CDC ステップで **Dead-letter queue (poison records)** カードを開きます。更新アイコンを選択すると、最新のレコードが読み込まれます。
2. カードの上部にバナーがあれば読みます。原因と修復方法が表示されます ([§4.2](#cdc-中のソーススキーマドリフトの検出と対処))。
3. **By table** で、影響を受けたテーブルを確認します。
4. レコードの **Time**、**Table**、**SQLSTATE**、**Reason** を確認します。一覧には最新の 200 件が表示されます。絞り込むには、**Filter records** に入力します。
5. レコードを保存するには、**Download CDC error log** を選択します。ファイルは JSON です。
6. 各テーブルを修復し、CHECKSUM で検証します。

**カードに表示されるもの**

- **行の値は表示されません。** Reason には、値が `?` プレースホルダになった SQL 文が含まれます。認証情報は含まれません。
- **特大の値** には **Exclude column…** ボタンがあります。除外ルールを用意するボタンで、ルールを変更できるときに適用されます。

**カードの表示が完全でない場合**

- **アプリの再起動後** は、レコードの一覧が空になります。テーブルごとの件数は残り、Cut over はこの件数を使います ([§5.5](05-validation.md#55-cdc-の-dead-letter-と切り替え))。
- **dead letter が 10,000 件を超えると**、一覧とダウンロードファイルに含まれるのは最新の 10,000 件だけになります。件数にはすべてのレコードが含まれます。
- **"This count is a minimum, not a total"** は、ツールがログ全体を読み取れなかったことを示します。

いずれの場合も、完全な記録は CloudWatch のロググループ `/msk-connect/<stack>-cdc` にあります。sink は、すべての dead letter をここにも書き込み、ロググループは記録を 30 日間保持します。

### Full Load が隔離した行に対する、その後の変更

Full Load も、行を取り分ける (**隔離する**) ことがあります。その行はソースにあり、Aurora DSQL にはありません。後でその行が変更されると、次のようになります。

| ソースの変更 | Aurora DSQL での結果 |
|---|---|
| `DELETE` | 削除する行がありません。どちらの側にも行がなく、正しい状態です。 |
| 値が十分に小さくなる `UPDATE` | 行が挿入されます。不足は解消します。 |
| 値がまだ大きすぎる `UPDATE` | 行は dead letter になります。不足は残りますが、確認できます。 |
| 変更なし | 不足は残り、CDC は何も報告しません。確認できるのは **Validation** だけです。 |

**切り替えの前に不足を解消するには**

1. ソースで値を修正します。
2. **Stop CDC** を選択します。
3. テーブルを **ロードし直します**。
4. **Start CDC** を選択します。

列を除外する方法もあります。

## 4.6 CDC 進捗のモニタリング (マイグレーションモニター)

CDC の実行中、Data Migration ステップにライブモニターが表示されます。モニターは自動で更新され、ソースで `COUNT(*)` を実行することはありません。2 つの行数の列を更新するには、**Refresh source/target counts** を選択します。

| 列 | 意味 |
|---|---|
| **Full Load rows** | Full Load がロードした行数。 |
| **Inserts**、**Updates**、**Deletes** | CDC がストリーミングを始めてから適用した変更の数。 |
| **Source rows (est.)** | ソースのカタログから得た推定値。 |
| **Target rows** | Aurora DSQL の正確な行数。 |
| **Stream lag** | ターゲットがソースから遅れている時間。 |
| **Quarantined** | dead letter になった変更の数。 |
| **Consistency** | テーブルの全体的な状態。次の表を参照してください。 |

| Consistency | 意味 |
|---|---|
| *consistent* (緑) | 問題は見つかっていません。一致を証明するものではありません。 |
| *replicating…* (黄) | ターゲットはまだ追いついていません。 |
| *rows missing* (赤) | 最新の行は届いていますが、それより前の行の一部がありません。 |
| *data quarantined* (赤) | dead letter になった変更があります。 |
| *refresh to check* | 行数をまだ読み取っていないか、読み取った後に変更が適用されています。**Refresh source/target counts** を選択してください。 |
| *validate to check* | ラグを読み取れないか、sink が停止していました。確認できるのは Validation だけです。 |

ソースとターゲットの一致を証明できるのは、Validation だけです。

### Stream lag — 行数ではなく実時間の指標

**Stream lag** は、ソースでコミットされてから Aurora DSQL に適用されるまでの時間です。sink がこの値を報告するのは、変更を適用している間だけです。最も大きい遅れの推移は、グラフで確認できます。sink が何も適用していないときは、グラフの線がそこで止まります。ゼロには下がりません。

| Stream lag | 意味 |
|---|---|
| `8.5s behind`、`2m 10s behind` | 最新の変更が適用されるまでにかかった時間。 |
| `caught up` | 最新の変更が 1 秒未満で適用されたか、最後に行数を更新したときに両側の最大の主キーが同じでした。 |
| `no change applied for 9 min (last one was 2.5s late)` | その後、このテーブルに適用された変更はありません。待っている変更がないか、sink が停止しています。 |
| `N behind (PK)` | 最後に行数を更新したとき、Aurora DSQL の最大の主キーがソースより N だけ遅れていました。単一列の整数キーのテーブルだけで使えます。 |
| `—` | ツールは、適用された変更をまだ確認していません。 |
| `unknown` | ツールがラグを読み取れません。ツールの IAM ロールに `cloudwatch:ListMetrics` と `cloudwatch:GetMetricData` の権限があることを確認してください。 |

- **`caught up` だけでは、追いついた証拠になりません。** 最初のスナップショットがまだそのテーブルに達していない場合にも表示されます。証拠になるのは Validation だけです。
- **sink が一意インデックスのために保留している変更** は、待っている間、そのテーブルの遅れとして数えられます。

次の 2 つが両方とも当てはまれば、**CDC は追いついています**。

- Stream lag が数秒以内か、`no change applied` が 5 分以上続いている。
- **Pipeline health** に両方のコネクタが実行中と表示され、sink が停止したという表示がない。

**切り替えの前に**

1. ソースへの書き込みを止めます。
2. 最後の書き込みから少なくとも 5 分待ちます。sink は、変更をこの時間まで保留することがあります。
3. **Refresh source/target counts** を選択します。遅れているテーブルがないことと、**Pipeline health** に sink が停止したという表示がないことを確認します。
4. [切り替えの手順](10-cut-over.md#103-cdc-を使って切り替える) に従います。

### パイプラインの健全性と change flow

**Pipeline health** カードには、各コネクタの状態と 2 つの速度が表示されます。ソースコネクタの読み取り速度と、sink の書き込み速度です。**Change flow** の行の意味は次のとおりです。

| Change flow | 意味 |
|---|---|
| *Streaming — changes are flowing* | CDC は正常に動作しています。 |
| *At or below the idle floor* | トラフィックがほとんどないか、まったくありません。すべての変更が適用されたことを示すものではありません。 |
| **Sink stalled — changes are NOT reaching DSQL** | ソースに変更があった時間が合計で約 3 分になりますが、sink は何も適用していません。切り替えないでください。 |

sink の停止中にソースの変更がなくなると (書き込みを止めた場合など)、通知は **The sink had stopped applying changes, and nothing shows that it resumed** に変わります。まだ待っている変更があるかもしれません。

1. **Refresh source/target counts** を選択します。
2. すべてのテーブルを **Row count + checksum** で検証します。すべて一致すれば、待っている変更はなく、通知も消えます。
3. 一致しないテーブルがある場合は、**Stop CDC** を選択し、次に **Start CDC** を選択します。

sink が止まっている場合は、CloudWatch のロググループ `/msk-connect/<stack>-cdc` で sink コネクタのログを開き、繰り返し出力されている行を探します。

**`Commit of offsets timed out`** は、sink がストリーム上の位置を見失ったことを示します。**Stop CDC** を選択し、次に **Start CDC** を選択します。

**`DSQL apply failed (transient sqlstate=…)`** には、コードが含まれています。次の表でコードを探してください。

| コード | 意味 | 対処 |
|---|---|---|
| `XX000` | Aurora DSQL の一時的な状態です。 | 待ちます。sink は自動的に再開します。長く続く場合は、AWS サポートに問い合わせます。 |
| `08xxx`、`57xxx`、`null` | sink がクラスターに到達できません。 | [接続を確認します](#sink-から-aurora-dsql-への接続を確認する)。 |
| `28xxx` | Aurora DSQL が IAM トークンを拒否しました。 | コネクタの IAM ロールに、接続の権限がまだあることを確認します。 |
| `53300` | クラスターで開いている接続が多すぎます。 | ほかの場所のアイドル接続を閉じるか、クォータを引き上げます。 |
| `53400` | 接続を開く速度が速すぎます。 | 待つか、ほかの場所で開く接続を減らします。 |
| `40001` | ほかの何かが、Aurora DSQL の同じ行に書き込んでいます。 | 切り替えまで止めます。 |

#### sink から Aurora DSQL への接続を確認する

1. クラスターがまだ存在することを確認します。
2. コネクタのサブネットから、ポート 5432 でクラスターのエンドポイントに到達できることを確認します。確認するのは、セキュリティグループと、NAT ゲートウェイまたは Aurora DSQL の VPC エンドポイントおよびその DNS です。
3. コネクタの IAM ロールに、接続の権限がまだあることを確認します。

接続できるようになると、sink は再開します。

#### コネクタが停止した場合

停止したコネクタの行は赤くなります。**Retry CDC** では再起動できません。

1. 原因を確認します。ツールが原因を認識できる場合は、行に *Stopped —* と原因が表示され、エラー通知に対処が示されます。認識できない場合は、*Stopped — a task is not running. Restart required.* と表示されます。詳細は、前述のロググループにあります。
2. 原因を解消します。
3. **Stop CDC** を選択し、次に **Start CDC** を選択します。それまで、原因は Start CDC カードに表示され続けます。

**Column values are arriving empty** の通知が表示された場合、ソースコネクタは、示された列の値を変換できず、NULL を送っています。行は適用されているため、dead letter は発生しません。通知に従ってください。

### リキーされた PostgreSQL テーブル: REPLICA IDENTITY の再確認

このセクションは、CDC が **リキーする** PostgreSQL のテーブルだけに当てはまります。Aurora DSQL の複合キーに、ソースの主キーにない列を追加したテーブルです。ソースのテーブルとすべてのパーティションに、`REPLICA IDENTITY` **FULL** が必要です。

> [!WARNING]
> FULL でない場合、`DELETE` を実行した行が、エラーも dead letter もなく Aurora DSQL に残ることがあります。追加した列だけを変更する `UPDATE` は dead letter になり (*a unique constraint rejected the row*)、古い行が残ります。

CDC の実行中、ツールは `REPLICA IDENTITY` を読み直します。読み直すのは、多くても 2 分に 1 回です。状況に応じて、次の通知を表示します。

**Deletes on re-keyed tables can be lost** (赤)

- **意味:** テーブルまたはパーティションのどれかが FULL ではありません。Cut over は保留されます。
- **対処:** 後述の手順に従います。

**REPLICA IDENTITY is FULL again** (黄)

- **意味:** 設定は修正されましたが、それより前の削除が漏れている可能性があります。
- **対処:** CHECKSUM を実行します。Cut over は、修正の後に開始した CHECKSUM の一致を待ちます ([§5.6](05-validation.md#56-リキーされた-postgresql-テーブルと切り替え))。

**REPLICA IDENTITY was below FULL on re-keyed tables** (黄)

- **意味:** 上と同じ状態で、CDC がもうリキーしていないテーブルに表示されます。**Keep source PK** に戻して CDC を再デプロイしたか、ソースの主キーが複合キーを含むようになった場合です。
- **対処:** 上と同じように、CHECKSUM を実行します。

**Can't re-check REPLICA IDENTITY on the source**

- **意味:** アプリの再起動によってソースのパスワードがなくなったか、前回の読み取りが失敗しました。
- **対処:** Connect ステップで再接続するか、次に読み取るまで 2 分待ちます。その間、テーブルは FULL のままにしてください。

**FULL でないテーブルを修復するには**

1. ソースで、テーブルと各パーティションに対して次の文を実行します。

   ```sql
   ALTER TABLE orders REPLICA IDENTITY FULL;
   ```

   パーティションは、この設定を引き継ぎません。新しいパーティションは `DEFAULT` で始まります。
2. CDC ステップで **Check again** を選択します。
3. Validation を実行します。このテーブルは CHECKSUM で比較されます。
4. テーブルに違いがある場合は、行を修復します。
   - **Full load + CDC:** CDC が追いつくまで待ち、**Stop CDC** を選択します。**Drop & reload** でテーブルをロードし直し、**Start CDC** を選択します。
   - **CDC only:** Aurora DSQL の余分な行を手作業で削除します。
5. 行を修復した場合は、テーブルをもう一度検証します。

**PostgreSQL 18:** 生成列を持つテーブルでは、通知に FULL の代わりに **Keep source PK** が示されます ([第 6 章](06-limitations.md))。

### ソーススキーマの再確認

CDC の実行中、ツールはキャプチャ対象のテーブルの定義を、Step 1 のインベントリと比較します ([§4.2](#dead-letter-にならない変更-ソーススキーマの再確認))。状況に応じて、次の通知を dead-letter queue のカードの隣に表示します。

**Source schema changed on N captured table(s)** (赤)

- **意味:** テーブルごとに 1 行で、変更の内容と行への影響が表示されます。Cut over は保留されます。dead letter のバナーがすでに報告している変更は、バナーだけに表示されます。
- **対処:** [ソースのスキーマ変更に対処する手順](#42-cdc-は-スキーマ-ではなく-データ-を複製する--重要) に従い、**Check again** を選択します。

**The source schema changed while CDC ran** (黄)

- **意味:** 定義は再び一致していますが、その間に書き込まれた値が異なる可能性があります。
- **対処:** CHECKSUM を実行します。Cut over は、その時点より後に開始した CHECKSUM の一致を待ちます ([§5.7](05-validation.md#57-ソーススキーマの変更と切り替え))。

**Can't re-check the source schema**

- **意味:** アプリの再起動によってソースのパスワードがなくなったか、前回の読み取りが失敗したか、テーブルが 1 つも見つかりませんでした。
- **対処:** Connect ステップで同じデータベースに再接続するか、次に読み取るまで 5 分待ちます。その間、移行対象のテーブルに DDL を実行しないでください。

Step 1 のインベントリにもうないテーブルは比較できません。Cut over ステップで **Continue without this check** を選択し、確認済みであることを示してください。

---

| ← 前へ | 次へ → |
| :--- | ---: |
| [3. Full Load の仕組み](03-full-load.md) | [5. Validation の仕組み](05-validation.md) |
