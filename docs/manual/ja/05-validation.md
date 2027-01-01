# 5. Validation の仕組み

[ユーザーマニュアル](README.md) › 5. Validation の仕組み

_言語: [English](../en/05-validation.md) | [한국어](../ko/05-validation.md) | **日本語**_

> **除外した列** については、値を比較する代わりに、NULL であることを確認します。[13.9 Validation と Cut over](13-excluding-tables-and-columns.md#139-validation-と-cut-over) を参照してください。

Validation は、移行した Aurora DSQL の各テーブルをソースのテーブルと比較し、切り替えてよいかどうかを示します。Full Load の後に実行してください。CDC を使う場合は、ストリームが追いついてから実行します。さらに、切り替え直前の最後の確認として、もう一度実行します。

**トピック**

- [Validation を実行する](#validation-を実行する)
- [判定を読む](#判定を読む)
- [5.1 比較する対象](#51-比較する対象)
- [5.2 ライブソースのドリフト](#52-ライブソースのドリフト)
- [5.3 孤児行の検査](#53-孤児行の検査)
- [5.4 不一致を調査して修復する](#54-不一致を調査して修復する)
- [5.5 CDC の dead letter と切り替え](#55-cdc-の-dead-letter-と切り替え)
- [5.6 リキーされた PostgreSQL テーブルと切り替え](#56-リキーされた-postgresql-テーブルと切り替え)
- [5.7 ソーススキーマの変更と切り替え](#57-ソーススキーマの変更と切り替え)

## Validation を実行する

### 始める前に

- **Data Migration** ステップを完了させます。
- **Connect** 画面で、ソースとターゲットの接続をテストします。アプリを再起動した場合は、もう一度テストしてください。
- 最後の確認では、先にソースへの書き込みを止めます。CDC を使う場合は、その後にストリームをドレインします。ソースの最後の書き込みから少なくとも 5 分待ち、遅れているテーブルがないことと、sink が停止していないことを確認してください ([§10.3](10-cut-over.md#103-cdc-を使って切り替える))。

### 検証を開始して結果を確認する

**Validation を実行するには**

1. **Validation** ステップを開きます。
2. **Objects to validate** で、すべてのテーブルを選択したままにします。対象から外すテーブルがある場合は、そのテーブルを選択してオフにします。テーブルが 20 個を超える場合は、先に **Show the N tables** を開きます。
3. **Comparison mode** で、**Row count** (既定) または **Row count + checksum** を選択します。切り替え前の確認では、**Row count + checksum** を選択してください。値の変化を検出できるのは、チェックサムだけです。
4. **Reconcile every record** は、オン (既定) のままにします。必要に応じて、**Check for orphan records** ([§5.3](#53-孤児行の検査)) と **Fast sweep** ([§5.1](#51-比較する対象)) をオンにします。この 2 つは、既定ではオフです。
5. **Start validation** を選択します。比較はバックグラウンドで実行されます。どちらのデータベースの行も変更しません。
6. ページの先頭にある判定を読み、次に **Tables needing attention** を確認します。レポートは、比較が終わるとすぐに表示されます。**Cut over** は、identity シーケンスの更新も終わると開きます。
7. テーブルを修正した場合は、その横の **Re-check** を選択します。そのテーブルだけを比較し直し、レポートを更新します。
8. **Export report** で **JSON** または **Text** を選択し、切り替えを判断した記録として結果を保存します。レポートには主キーの値が含まれますが、それ以外の行の値は含まれません。

**Cancel validation** を選択すると、レポートを作らずに実行を中止します。実行中の文は、終わるまで続きます。[非常に大きなテーブル](#非常に大きなテーブル) では、時間がかかることがあります。

> [!NOTE]
> 比較の後、ツールは Aurora DSQL の identity シーケンスを、移行した行より先の値まで進めます。**Stop updating** を選択すると、この更新だけが止まり、レポートは残ります。*Identity sequence sync failed — do not cut over yet* という通知、または更新が終わらなかったという通知が表示された場合は、Validation をもう一度実行してください。そのまま切り替えると、アプリケーションの最初の挿入でキーが重複することがあります。もう一度失敗した場合は、通知に示された各シーケンスを `ALTER TABLE … ALTER COLUMN … RESTART WITH` で進めてください。

**コマンドラインから確認する (任意)。** 読み取り専用のスクリプトが 2 つあります。違いが見つかると、0 以外のコードで終了します ([`scripts/README.md`](../../../scripts/README.md))。どちらも値は比較しません。切り替えの判断には Validation ステップを使ってください。

- `scripts/compare_rows.py` は行数を比較します。`--watch N` を付けると、CDC が追いつくまでの間、N 秒ごとに確認を繰り返します。
- `scripts/cdc_consistency_check.py` は、欠けている主キーと余分な主キーをすべて表示します。対象は、キーが単一の整数列であるテーブルです。

## 判定を読む

ページの先頭には、次のいずれかの判定が表示されます。ページヘッダーとサイドバーには、*Match* や *3 tables differ* のように短く表示されます。

| 判定 | 意味 | 対処 |
|---|---|---|
| **Ready for cut-over** | 実行した検査では、すべてのテーブルが一致しています。 | 判定に付いた注記を読み、**Cut over** に進みます。 |
| **Row counts match - run Row count + checksum before you cut over** | 行数だけを比較したため、値の変化は検出されません。 | **Row count + checksum** でもう一度実行します。判定に **Fast sweep** が示された場合は、それもオフにします。 |
| **Matched in the last session** または **Row counts matched in the last session** | 比較の後にアプリが再起動されました。 | このまま続けられます。確実にするには、Validation をもう一度実行します。 |
| **Row counts match, but records are unverified** | キーが単一の整数列であるテーブルが 1 つもないため、レコードを突き合わせていません。 | **Row count + checksum** でもう一度実行します。Cut over は、その結果を待ちます。 |
| **Tables match — cut over waits until the identity sequences are updated** | 比較は終わり、シーケンスを更新しています。 | 待ちます。 |
| **Tables match — update the identity sequences before you cut over** または **… are not updated yet** | シーケンスの更新が止められたか、失敗したか、実行されていません。 | Validation をもう一度実行するか、**Cut over** で **Sync identity sequences** を選択します。 |
| **Tables match — cut over waits until the result covers every migrated table** | 後から選択したテーブルに、まだ結果がありません。 | そのテーブルをロードして Validation をもう一度実行するか、**Objects to validate** でオフにします。 |
| **Tables match — cut over waits …** または **is held …** (CDC の変更、REPLICA IDENTITY、ソースのスキーマのいずれかが示される) | テーブルは一致していますが、CDC が変更を取りこぼした可能性があります。 | **Re-check N table(s) with CHECKSUM** が表示されていれば選択します。[§5.5](#55-cdc-の-dead-letter-と切り替え)、[§5.6](#56-リキーされた-postgresql-テーブルと切り替え)、[§5.7](#57-ソーススキーマの変更と切り替え) を参照してください。 |
| **Tables may have changed after they were validated — cut over waits** または **A Full Load is running — cut over waits until it finishes** | 比較の後に、テーブルがロードし直されたか、Schema Conversion で **Replace** が実行されました。 | ロードが実行中の場合は、終わるまで待ちます。ロードが完了していないテーブルや、**Replace** で作り直されたテーブルは、先にロードします (**Retry unfinished tables** または **Reload specific tables**)。その後、対象のテーブルを **Re-check** します。最後の Full Load の記録が失われたというメッセージの場合は、新しい Full Load を開始し、その後で Validation を再実行します。 |
| **The missing rows are explained — accept the gap or fix the source and reload** | 欠けているのは、ロードで格納できなかった行だけです。そのテーブルのほかの行の値が同じかどうかは、確認されていません。 | [欠けている行](#欠けている行) を参照してください。 |
| **Not ready for cut-over** | 合格しなかったテーブルがあるか、孤児行が見つかりました。 | [§5.4](#54-不一致を調査して修復する) を参照してください。 |
| **Not ready for cut-over - N tables could not be compared** | 違いは見つかっていませんが、比較が完了していません。 | 各テーブルに示された原因を解消し、**Re-check** を選択します。 |

**Per-table results** で **Match** 以外になったテーブルには、次のいずれかの結果が表示されます。

| 結果 | 意味 | 対処 |
|---|---|---|
| **Differs** | 行数、チェックサム、主キーのいずれかが異なるか、除外した列に値があります。 | [§5.4](#54-不一致を調査して修復する) を参照してください。除外した列については、[§13.9](13-excluding-tables-and-columns.md#139-validation-と-cut-over) を参照してください。 |
| **Missing rows explained** | 欠けている行は、ロードで格納できなかった行だけです。 | [欠けている行](#欠けている行) を参照してください。 |
| **Orphan check could not run** | データは一致しましたが、孤児行の検査が失敗しました。 | [§5.3](#53-孤児行の検査) を参照してください。 |
| **Could not be compared** | テーブルを比較できませんでした。ほかのテーブルには影響しません。 | メッセージに示された原因を解消し、**Re-check** を選択します。 |

**Cut over** ステップにランブックが表示されるのは、すべてのテーブルが合格し、孤児行がなく、比較の後に変わったテーブルがなく、§5.5〜§5.7 の CDC の確認にも問題がない場合だけです。例外は 2 つあり、どちらも Cut over ステップでの判断が必要です。1 つは、理由がわかっている不足を受け入れる場合です。もう 1 つは、CDC の確認を [省略して続ける](#continue-without-this-check-で続ける) 場合です。

新しい Full Load を開始すると、最後の結果は消去されます。ロードの後に Validation をもう一度実行してください。再試行や一部のテーブルのロードし直しでは結果が残るので、そのテーブルだけを **Re-check** します。

Full load + CDC では、Full Load の後、CDC を開始する前に選択を外したテーブルは検証されません。最後のレポートがその変更より古い場合は、Validation をもう一度実行してください。

## 5.1 比較する対象

Validation は、実行した時点で両側の行を数えます。行数は正確な値です。

| 検査 | 見つかるもの | 見つからないもの | コスト |
|---|---|---|---|
| **Row count** | 行数の違い。 | 値の変化。余分な行で件数が相殺された、行の欠落。 | 最も低い |
| **Checksum** | 比較した列のあらゆる違い。 | 対象外の列の違い。 | すべての行を読む |
| **Reconcile every record** | ターゲットに欠けている主キーと、余分にある主キー。 | キー以外の列の値の変化。 | すべてのキーを読む |

Validation が比較するのは行で、インデックスは比較しません。結果が一致しても、一意インデックスがすべてそろっているとは限りません。一意インデックスは **Cut over** 画面で確認されます ([§10.4](10-cut-over.md#一意インデックスを確認する))。

### チェックサムの対象外の列

一部の型は、文字列に変換した結果が 2 つのエンジンで同じになりません。このような列は、レポートの **Some columns were not value-compared** に表示されます。

| ソース | 対象外の型 |
|---|---|
| MySQL | `FLOAT`、`DOUBLE`、`JSON` |
| MySQL で、ターゲットの型を変更した場合 | `json`、`jsonb`、`interval`、浮動小数点型に変更したテキスト、`ENUM`、`SET` の列。浮動小数点型に変更した数値の列。整数型または `boolean` 以外の型に変更した `FLOAT` と `DOUBLE` の列。`jsonb`、`text`、`varchar`、`char` 以外の型に変更した `JSON` の列 |
| PostgreSQL | `json` (`jsonb` と浮動小数点型は比較します) |
| PostgreSQL で、ターゲットの型を変更した場合 | `json` に変更した列。浮動小数点型に変更した `money` の列。`numeric`、`boolean`、浮動小数点型に変更した `bit(n)` の列 (n が 2 以上)。数値型に変更した `bit varying(n)` の列 |

`uuid` から `bytea` への変更のように、共通の文字列形式がないほかの変更も、レポートに表示されます。

このような列の値が異なっていても、どの検査でも見つかりません。値が重要な場合は、別の方法で比較してください。

### 型を変更した列

チェックサムは、新しい型が格納する値を比較します。たとえば、テキストの `007` は数値の `7` と一致します。テキストは、Aurora DSQL と同じ方法で読み取ります。`date` 列に入る `Jan 2, 2024` と `01/02/2024` は、どちらも 2024 年 1 月 2 日です。

次の場合は、違いとして表示されます。

- **新しい型で値が短くなった場合。** たとえば、数値の小数点以下の桁が減る場合や、`date` 列で時刻がなくなる場合です。
- **`jsonb` に変更した MySQL の `JSON` 列に、`-0.0` か、`1e15` や `1e-20` のように MySQL が指数で出力する数値がある場合。** `jsonb` は、このような数値を異なる形で出力します。格納された値は正しいことがあります。

**一部の行のテキストを MySQL が返さなかった、とレポートに表示された場合、** そのテーブルは比較されていません。ソースの `max_allowed_packet` を 64 MB などに増やしてから、**Re-check** を選択します。MySQL 5.7 の既定値は 4 MB です。

### 突き合わせの対象外のテーブル

**Reconcile の対象は、単一の整数列の主キーです** (整数型の上に定義した PostgreSQL のドメインも含みます)。MySQL の `TINYINT(1)` のキーは、Aurora DSQL では boolean になりますが、これも対象です。`text`、`varchar`、`char` に変更した整数のキーは対象外です。`uuid` に変更した単一列の MySQL の `BINARY(16)` のキーも対象です。

複合キーや整数以外のキーを持つテーブルでは、**Missing** と **Extra** に *n/a* と表示されます。この場合も行数は比較します。チェックサムのモードを選んでいれば、チェックサムも比較します。

### 行数だけで比較するテーブル

**Fast sweep** を使うと、大きな移行の検証が速くなります。行数が一致したテーブルでは、チェックサムの計算も突き合わせも行いません。そのことはレポートに表示されます。このようなテーブルを詳しく検査するには、**Deep-check N count-only table(s)** を選択します。

CDC が変更を取りこぼした可能性のあるテーブルは、どのモードを選んでも必ず CHECKSUM で比較します。該当するテーブルは、実行前にオプションの欄に表示されます。

### 非常に大きなテーブル

Validation は通常、テーブルを小さなページに分けて読みます。次の場合は異なります。

- **MySQL ソースで、1 つの長い文になる場合。** キーに、降順の部分またはプレフィックスの部分があると、チェックサムを 1 つの文で読みます。ページの内容を信頼できない場合も同じです。文の実行中は、進捗が表示されません。非常に大きなテーブルでは、15 分の無進捗上限によって実行が終了することがあります。
- **型を変更した MySQL のテキスト列。** この列があるテーブルのチェックサムには、2 倍以上の時間がかかることがあります。ほとんどのテキストが `Jan 2, 2024` のような形式の場合がその例です。
- **PostgreSQL ソースで、ページの内容を信頼できない場合。** 結果は **Could not be compared** になります。一致とは判定しません。
- **Aurora DSQL に主キーのないテーブル。** ツールは、このようなテーブルを移行しません。検証の対象にした場合、行数が非常に多いと、Aurora DSQL の 5 分のトランザクション上限を超えて **Could not be compared** になることがあります。

## 5.2 ライブソースのドリフト

**Source changes since the comparison** は、Full Load の開始位置 (*ウォーターマーク*) より後にソースが変更されたかどうかを示します。レポートには、その時刻が **As-of (consistency point)** として表示されます。

| 結果 | 対処 |
|---|---|
| **No source changes since the snapshot** | 対処は不要です。 |
| **Source has advanced since the snapshot — expected with CDC** | 切り替えの前に、ソースへの書き込みを止め、CDC をドレインしてから、Validation をもう一度実行します。 |
| **Source has advanced since the snapshot — not replicated now** | CDC を使う移行ですが、CDC が動いていません。CDC を開始するか修復し、追いつくまで待ってから、Validation をもう一度実行します。 |
| **Source has advanced since the snapshot** | ツールがまだ CDC の状態を読み取っていません。Data Migration ステップを開いてから戻ります。 |
| **Source has advanced since the snapshot — not replicated** | ソースへの書き込みを止め、**Row count + checksum** で Validation をもう一度実行します。違いのあるテーブルがあれば、**Drop & reload** で Full Load をもう一度実行します。 |
| **Could not tell whether the source changed** | ソースへの書き込みを止め、Validation をもう一度実行します。 |
| **Compared against the live source (no snapshot)** | 比較の基準になる開始位置がありませんでした。CDC only では正常です。ソースへの書き込みを止め、Validation をもう一度実行します。 |

- **MySQL ソース:** ソースの現在の GTID を、開始位置の GTID と比較します。GTID がない場合は、binlog の位置を比較します。
- **PostgreSQL ソース:** 結果は常に **Could not tell whether the source changed** です。

## 5.3 孤児行の検査

*孤児行* とは、外部キーに対応する親の行がない子の行です。次の場合は、**Check for orphan records** を選択してください。

- **外部キーを保持する場合。** 孤児行があると、追加した外部キーに対する Aurora DSQL の検証が失敗します ([外部キー](02-evaluation-and-schema-conversion.md#外部キー))。この検査はその **早期警告** になります。書き込みを止める前に、リハーサルで実行してください。
- **外部キーを取り除いた場合。** データが今も外部キーの関係を守っているかどうかがわかります。

検査では、外部キーに対応する親がない行を数えます。外部キーに NULL がある行は数えません。ただし、`MATCH FULL` のキーで除外するのは、すべての列が NULL の行だけです。結果は **Orphan records** セクションに表示されます。

| 結果 | 影響 | 対処 |
|---|---|---|
| 孤児行が見つかった | Not ready for cut-over になります。**Cut-over readiness** の **No orphan rows** の行が不合格になります。 | ソースで行を直します。[孤児行を直す](#孤児行を直す) を参照してください。 |
| **N foreign key(s) not checked** | 判定には影響しません。親テーブルが Aurora DSQL にありません。 | 親テーブルを移行します。Aurora DSQL に外部キーが不要な場合は、Schema Conversion で **Preserve foreign keys** をオフにします。この設定は、すべての外部キーに適用されます。 |
| **The orphan check could not run** | テーブルは一致とみなされません。行数とチェックサムは表示されたままです。 | **Orphan records** に示された原因を解消して **Re-check** を選択するか、**Check for orphan records** をオフにしてもう一度実行します。 |

検査が失敗する例として、外部キー列の型が親のキーと合わなくなった場合があります。データが一致していれば、テーブルの結果は **Orphan check could not run** になり、**Cut-over readiness** の **Orphan check ran** の行が不合格になります。ロードし直しても解決しません。**How to recover** にも、埋め戻すものがないと表示されます。

### 孤児行を直す

ロードし直すと、同じ孤児行がもう一度コピーされます。そのため、ソースで直してください。

**孤児行を直すには**

1. CDC が実行中の場合は、追いつくのを待ってから **Re-run validation** を選択します。子の行が親の行より先に届くことがあるためです。孤児行が残っている場合だけ、次の手順に進みます。
2. ソースで子の行を直すか、親の行を追加します。
3. その変更を Aurora DSQL に反映させます。CDC を使う場合は、CDC が反映します。Full load only の場合は、Full Load ステップで **Reload specific tables** を選択し、変更したテーブルを選びます。行を変更または削除した場合は、**Drop & reload** を選択します。
4. **Re-run validation** を選択します。一致したテーブルには **Re-check** がありません。

ほかのテーブルにも違いがある場合は、そのテーブルを先に修復してください ([§5.4](#54-不一致を調査して修復する))。親の行が Aurora DSQL にない場合も、孤児行になります。ロードで親の行を格納できなかった場合は、子の行を変更せず、親テーブルの不足を解消してください ([欠けている行](#欠けている行))。

MySQL ソースで CDC を使う場合は、Aurora DSQL だけに孤児行があることがあります。`ON DELETE` や `ON UPDATE` の動作による変更を、CDC は伝えないためです。その場合は、[子のテーブルをロードし直してください](#テーブルを-1-つロードし直す)。

Aurora DSQL に外部キーが不要な場合は、Schema Conversion で **Preserve foreign keys** をオフにします。この設定は、すべての外部キーに適用されます。次に、**Check for orphan records** をオフにしてから、Validation をもう一度実行してください。この検査は、**Preserve foreign keys** がオフでも、ソースの外部キーを調べます。

## 5.4 不一致を調査して修復する

**Tables needing attention** には、テーブルごとの理由が表示されます。突き合わせを行ったテーブルでは、主キーの例も表示されます。

**経験則:** 想定してよい違いは 3 つです。CDC がまだ追いついていない場合、Full load only の実行後にソースが変更された場合、ロードで格納できない行があった場合です。それ以外の違いは異常です。切り替えの前に修復してください。

### 欠けている行

ターゲットの行が少ない場合、原因は次のいずれかです。

- **ロードの後にソースが変更された。** [§5.2](#52-ライブソースのドリフト) を確認してください。CDC を使う場合は、ストリームが追いつくのを待ってから **Re-check** を選択します。
- **ロードで格納できない行があった。** たとえば、Aurora DSQL の 1 MiB の上限を超える値がある場合です。テーブルには *Fully explained: N rows were permanently dropped during the migration* と表示されます。行が実際に欠けているため、結果は一致ではなく **Missing rows explained** です。
- **そのほかの原因。** テーブルには *Partly explained* と表示されるか、説明が表示されません。[How to recover カードの手順](#how-to-recover-カードの手順) で修復してください。

**理由がすべてわかっている不足を解消するには**、次のどちらかを行います。

- ソースの値を上限より小さくしてから、テーブルをロードし直します。値を直さずにロードし直しても、解消しません。
- **Cut over** ステップで **Accept the N-row gap and continue to cut-over** を選択します。その行は Aurora DSQL に存在しないままになります。Validation を新しく実行したとき、または **Re-check** で不足の内容が変わったときは、もう一度確認を求められます。欠けている行の子の行が親のないまま残る場合は、このステップに表示されます。その場合、ロード済みの行に対する Aurora DSQL の外部キーの検証は失敗します。

行が欠けている間、チェックサムは必ず異なります。そのため、そのテーブルのほかの行の値が同じかどうかは、チェックサムでは確認できません。

アプリを再起動すると、格納できなかった行の数の記録が失われ、不足は理由のわからないものとして報告されます。**Full Load error log** と照らし合わせてください。

### 余分な行

CDC の実行中に **ターゲットの行のほうが多い** 場合は、通常、ソースの `DELETE` がまだ適用されていません。ストリームが追いつくのを待ってから、**Re-check** を選択してください。

それでも行が残る場合は、削除が失われています。または、Full Load から、新しいスナップショットを取った CDC の開始までの間に、ソースで行が削除されています。このとき **How to recover** には、*The target holds rows the source does not — a delete never landed* と表示されます。CDC の実行中は、見出しが *If the extra rows stay, a delete never landed* になります。Append では行を消せません。[そのテーブルをロードし直してください](#テーブルを-1-つロードし直す)。

### 行数が同じでチェックサムが異なる場合

値の異なる行があります。**Drop & reload** で [テーブルをロードし直してください](#テーブルを-1-つロードし直す)。Append では、変更された行は直りません。

Aurora DSQL にトリガーがあるテーブルでは、CHECKSUM の差異の原因がトリガーのことがあります。コピーした行を、トリガーが変更した可能性があります。テーブルの行数が一致していれば、Validation は Aurora DSQL にあるそのテーブルのトリガーを表示します。

**トリガーが変更したテーブルを修復するには**

1. **Drop & reload** で [テーブルをロードし直します](#テーブルを-1-つロードし直す)。トリガーも削除されます。
2. Validation をもう一度実行します。
3. ロードの後で、トリガーを作り直します。CDC を使う場合は、切り替えのとき、最後のドレインの後に作り直してください。

アプリの再起動後に復元されたレポートでは、そのテーブルを **Re-check** するまで、トリガーは表示されません。

### テーブルを 1 つロードし直す

この方法では、CDC の元の開始位置が維持されます。そのため、ロードの後に CDC を続けられます。

> [!WARNING]
> **Drop & reload** は、Aurora DSQL にあるテーブルの行を、トリガーと外部キーとともに削除し、テーブルをコピーし直します。

**テーブルを 1 つロードし直すには**

1. CDC が実行中の場合は、追いつくのを待ってから **Stop CDC** を選択します。
2. **CDC only** の場合は、移行タイプを **Full load + CDC** に切り替えます。CDC only には Full Load ステップがありません。
3. Full Load ステップに **Retry unfinished tables** が表示されていれば、先に選択します。**Reload specific tables** は、未完了のテーブルがなくなると表示されます。
4. **Reload specific tables** を選択し、テーブルを選んで、**Drop & reload** を選択します。**Full load only** の場合は、Validation ステップの **Reload these tables…** からも同じダイアログを開けます。違いのあるテーブルが選択された状態で開きます。
5. CDC を使う場合は、**Start CDC** を選択し、追いつくのを待ちます。
6. Validation ステップで **Re-check** を選択します。

CDC only で、このセッションに Full Load の記録がない場合は、ロードし直せるテーブルがありません。[How to recover カードの手順](#how-to-recover-カードの手順) にある CDC の手順を使ってください。

### How to recover カードの手順

理由のわからない不一致があると、結果に **How to recover** カードが表示されます。カードには、移行タイプに合った手順が示されます。次の 2 つは、ロードし直すだけでは解決しないため、別の手順が表示されます。

- **比較できなかったテーブル:** 原因を解消してから **Re-check** を選択します。
- **孤児行:** [孤児行を直す](#孤児行を直す) を参照してください。

**Full load only**

- **行が欠けている場合:** カードは *Re-run Full Load to backfill the gap* です。Full Load をもう一度実行し、**Re-run validation** を選択します。
- **値が異なる場合:** カードは *Reload with Drop & reload — a backfill cannot repair a changed row* です。[そのテーブルをロードし直します](#テーブルを-1-つロードし直す)。行が欠けているテーブルがあれば、一緒にロードし直してください。

**Full load + CDC または CDC only**

カードの手順では、選択したすべてのテーブルを、新しい開始位置からロードし直します。その前に、次のことを確認してください。

- **遅延が原因かどうか:** CDC がまだ適用していない変更が、違いの原因になることがあります。CDC が追いつくのを待って **Re-check** を選択してください。CDC が動いていない間にソースが変更された場合は、先に CDC を開始します。
- **テーブルの数:** 違いのあるテーブルが少ない場合は、代わりに [そのテーブルだけをロードし直してください](#テーブルを-1-つロードし直す)。

それでも多くのテーブルに違いが残る場合は、カードの手順に従います。

1. CDC が実行中の場合は、**Stop CDC** を選択します。
2. **Delete CDC infrastructure** を選択し、もう一度デプロイします。
3. CDC only の場合は、移行タイプを **Full load + CDC** にします。
4. **Re-run Full Load** を **Drop & reload** で実行します。失敗したテーブルがある場合、ボタンは **Re-run all tables** です。Append を選ぶと、新しい開始位置より古い行が残ってしまいます。
5. **Start CDC** を選択します。CDC は、新しい Full Load の開始位置から始まります。
6. **Re-run validation** を選択します。

CDC スタックがまだ一度もストリーミングしていなければ、カードに手順 1 と 2 は表示されません。Start を CloudFormation がロールバックしたスタックは、ストリーミングしたものとして扱われます。アプリの再起動後は、Data Migration ステップが CDC の状態を読み取るまで、すべての手順が表示されます。

> [!IMPORTANT]
> ストリーミングしたことのあるスタックでは、手順 2 を省かないでください。新しい開始位置で Full Load を実行した後にそのスタックを再開しても、**ギャップのない継続にはなりません**。ツールは、そのようなロードを拒否します ([§3.5](03-full-load.md#新しい開始位置には新しい-cdc-トピックが必要です))。

## 5.5 CDC の dead letter と切り替え

*dead letter* とは、Aurora DSQL が拒否し、CDC が取り分けた変更です。CDC が **再試行することはありません**。その行は、後の更新で行全体が書き直されるまで、欠けたままか、古い値のままです。`DELETE` が失われると、余分な行が残ります。`UPDATE` の取りこぼしは、行数ではわかりません。

このセクションは、**Full load + CDC** と **CDC only** に当てはまります。同じセッションで先に CDC を実行していれば、**Full load only** にも当てはまります。

### Cut over が開く条件

次の両方を満たすと、Cut over が開きます。

- **dead letter のあるすべてのテーブルが、CHECKSUM で一致している。** 比較は、そのテーブルの最新の dead letter から 1 分を超えて経過した後に開始したものに限ります。
- **最新の検証の後に、ツールが CDC の dead letter ログをすべて読み取っている。** ログは CloudWatch Logs にあります。Full Load のウォーターマークまでさかのぼって残っている必要があります。CDC only では、CDC の開始までです。

どちらも、通常は何もする必要がありません。Validation は、dead letter のあるテーブルを自動的に CHECKSUM で比較します。ログは、Validation ステップまたは Cut over ステップを開いている間に、ツールが自動で読み取ります。頻度は最大で 1 分に 1 回です。

検証の後に dead letter が発生すると、判定は *Tables match — cut over waits for a CHECKSUM re-check of N table(s)* になります。**Re-check N table(s) with CHECKSUM** を選択してください。

一意インデックスのために待機している変更は、まだ dead letter ではありません ([§4.4](04-cdc-and-dsql-constraints.md#44-sink-がデータパスで-dsql-の制約を処理する方法))。最後の検証の前に、ソースの最後の書き込みから少なくとも 5 分待つのは、このためです。

テーブルごとの dead letter の件数は、アプリを再起動しても残ります。Data Migration ステップのレコードの一覧は残りません。

### Cut over がログを確認できない場合

Cut over は、ランブックの代わりに次のいずれかの通知を表示します。

| 通知 | 原因 | 対処 |
|---|---|---|
| **Can't read the CDC dead-letter queue** | 多くの場合、アプリの AWS アイデンティティに `logs:FilterLogEvents` がありません。デプロイされたタスクロールで読めるのは、`dsql-cdc-*` または `mysql-dsql-cdc-*` という名前のスタックだけです。 | タスクロールまたはローカルの AWS プロファイルに権限を追加し、**Check again** を選択します。 |
| 同じ通知に *The log group … does not exist* と表示される | CDC インフラと一緒にログが削除されました。 | すべてのテーブルを **Row count + checksum** で検証してから、**Continue without this check** を選択します。 |
| **The CDC dead-letter queue was only partly read** | ログが大きく、1 回では読み切れません。 | 最後まで読み終わるまで、**Check again** を選択します。終わらない場合は、**Continue without this check** を使います。 |
| **Part of the CDC dead-letter history can't be confirmed** | アタッチしたときに CDC がすでに実行中だったか、以前のバージョンがセッションを保存しました。 | **Fast sweep** をオフにして、すべてのテーブルを **Row count + checksum** で検証します。その後、通知は自動で消えます。 |

### Continue without this check で続ける

**Continue without this check** を選択すると、確認が済んでいないまま Cut over が開きます。この判断は、アクティビティログに記録されます。§5.6 と §5.7 の確認でも、同じボタンを使います。

- 対象になるのは、レポートにないテーブル、受け入れた不足があるテーブル、ツールが確認できない dead letter ログです。
- ボタンは、修正や再確認の必要なテーブルが残っていないときだけ表示されます。不一致を無視して進むことはできません。
- 新しい dead letter、新たに FULL でなくなったテーブル、新しいスキーマ変更のいずれかが見つかると、Cut over は再び閉じます。Validation を新しく実行したときも閉じます。
- dead letter ログを読めない間、ツールは新しい dead letter に気付けません。アプリケーションを切り替える前に、別の方法でストリームを確認してください。

dead letter のあるテーブルが再確認のたびにエラーで失敗する場合は、**Objects to validate** でオフにし、Validation をもう一度実行してください。その後、ボタンが表示されます。失敗したのが孤児行の検査だけの場合は、そちらを直してください ([§5.3](#53-孤児行の検査))。

dead letter のあるテーブルに [チェックサムの対象外の列](#チェックサムの対象外の列) がある場合、Cut over はその列も警告します。この警告があっても先に進めます。

### 違いが見つかった dead letter のテーブルを修復する

**Full load + CDC または Full load only:** ソースのスキーマが変わった場合は、先に Step 1 (Evaluation) をもう一度実行します。その後、[テーブルをロードし直します](#テーブルを-1-つロードし直す)。

**CDC only:**

- **拒否された行:** Aurora DSQL の行を手作業で直してから、**Re-check** を選択します。dead-letter queue のカードには、各レコードの主キーと Kafka オフセットが表示されます。ただし、キーの値が表示されるのは、整数か UUID の場合だけです。キーの値が表示されないテーブルでは、**Start over** を使ってください。
- **ソースの `TRUNCATE`:** この dead letter は、どの行も示しません。**Stop CDC** を選択し、ソースにもうない行を削除します (1 トランザクションあたり最大 3,000 行)。次に **Start CDC** を選択し、その後 **Re-check** を選択します ([§4.2](04-cdc-and-dsql-constraints.md#42-cdc-は-スキーマ-ではなく-データ-を複製する--重要))。

## 5.6 リキーされた PostgreSQL テーブルと切り替え

このセクションは、CDC を使う PostgreSQL ソースの **リキーされた** テーブルだけに当てはまります。リキーされたテーブルとは、Aurora DSQL の複合キーに、ソースの主キーにない列を追加したテーブルです。

このようなテーブルとそのすべてのパーティションには、ソースで `REPLICA IDENTITY` **FULL** が必要です。FULL でない場合、`DELETE` を実行した行が、エラーも dead letter もなく Aurora DSQL に残ることがあります。`ALTER TABLE … REPLICA IDENTITY DEFAULT` や `USING INDEX` を実行したときや、パーティションを追加したときに起こります。

CDC の実行中、ツールはこの設定を読み直し、FULL でなくなるたびに記録します。記録はアプリを再起動しても残り、**Start over** でだけ消えます。Validation は、記録のあるテーブルを自動的に CHECKSUM で比較します。

| 状態 | 対処 |
|---|---|
| FULL でないテーブルがある。Cut over は保留され、どのチェックサムでも解除されない。 | テーブルとそのパーティションを FULL に設定します ([§4.6](04-cdc-and-dsql-constraints.md#リキーされた-postgresql-テーブル-replica-identity-の再確認))。 |
| 再び FULL になった。Cut over は CHECKSUM の一致を待つ。 | 1 分を超えて待ってから、**Re-check N table(s) with CHECKSUM** を選択します。 |
| テーブルがレポートにない。 | テーブルを対象に含めて Validation をもう一度実行するか、[この確認を省略して続けます](#continue-without-this-check-で続ける)。 |
| テーブルに、受け入れた不足がある。 | ソースの行を直して **Drop & reload** でロードし直すか、[この確認を省略して続けます](#continue-without-this-check-で続ける)。 |

Cut over は、開く前に設定をもう一度読み取ります。ソースを読めず、FULL でないと記録されたテーブルもない場合は、警告を表示して開きます。**Connect** ステップでソースに接続し直すか、読み取りに失敗した後であれば **Check again** を選択してください。どちらもできない場合は、ソースで FULL になっていることを自分で確認してください。

**FULL に戻した後の比較で違いが見つかった場合:** Full load + CDC では、[テーブルをロードし直します](#テーブルを-1-つロードし直す)。CDC only では、Aurora DSQL の余分な行を手作業で削除し、**Re-check** を選択します。

## 5.7 ソーススキーマの変更と切り替え

このセクションは、**Full load + CDC** と **CDC only** に当てはまります。ソースのエンジンは問いません。同じセッションで先に CDC を実行していれば、**Full load only** にも当てはまります。

ソースの DDL の中には、dead letter を発生させずに、CDC が書き込む内容を変えるものがあります。NULL を許容する列の削除、型の拡大、テーブルの名前変更がその例です ([§4.2](04-cdc-and-dsql-constraints.md#dead-letter-にならない変更-ソーススキーマの再確認))。CDC の実行中、ツールはソースのテーブルを Step 1 (Evaluation) のインベントリと比較し、違いを記録します ([§4.6](04-cdc-and-dsql-constraints.md#ソーススキーマの再確認))。記録はアプリを再起動しても残り、**Start over** でだけ消えます。

### 保留された Cut over を解除する

定義が異なる間、判定は *Tables match — cut over is held: the source schema changed on N table(s)* です。どのチェックサムでも解除されません。比較には古い定義を使うため、実際には違いがあっても一致することがあるからです。たとえば、`TINYINT(1)` を `INT` に広げた列は、引き続き true か false として比較されます。

列が追加または削除された場合や、テーブルが見つからない場合は、テーブルの結果が **Could not be compared** になることもあります。

**Cut over の保留を解除するには**

1. ソースと Step 1 のインベントリを、再び一致させます。次のどちらかを行います。
   - ソースの変更を元に戻します。
   - Step 1 (Evaluation) をもう一度実行します。列が追加された場合や名前が変わった場合は、先に **Fix target schema…** で Aurora DSQL の列を変更します。
2. **Check again** を選択するか、ツールがソースを読み直すのを待ちます。
3. 1 分を超えて待ってから、Validation ステップで **Re-check N table(s) with CHECKSUM** を選択します。

Step 1 を実行し直して、キャプチャ対象のテーブルの定義が変わった場合も、手順 3 が必要です。CDC がそれより前に書き込んだ値が、異なっている可能性があるためです。Cut over は、開く前にソースの定義をもう一度読み取ります。

### 確認できないテーブルとソース

- **レポートにないテーブル:** ソースで削除または名前変更されたテーブルや、受け入れた不足があるテーブルも同じです。[この確認を省略して続けてください](#continue-without-this-check-で続ける)。
- **読めないソース:** Step 1 のインベントリがない場合も同じです。記録された変更がなければ、Cut over は警告を表示して開きます。**Connect** ステップでソースに接続し直すか、読み取りに失敗した後であれば **Check again** を選択してください。どちらもできない場合は、CDC の実行中に、移行対象のテーブルに DDL が実行されていないことを確認してください。

**CHECKSUM で違いが見つかった場合:** Full load + CDC では、[テーブルをロードし直します](#テーブルを-1-つロードし直す)。CDC only では、Aurora DSQL の行を手作業で直し、**Re-check** を選択します。

---

| ← 前へ | 次へ → |
| :--- | ---: |
| [4. CDC の動作と DSQL 制約の処理方法](04-cdc-and-dsql-constraints.md) | [6. 制限事項](06-limitations.md) |
