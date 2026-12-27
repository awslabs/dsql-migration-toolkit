# Aurora DSQL Migration Toolkit — ユーザーマニュアル (日本語)

_言語: [English](../en/README.md) | [한국어](../ko/README.md) | **日本語**_

Aurora DSQL Migration Toolkit は、Amazon RDS または Aurora の **MySQL または PostgreSQL** データベースを **Amazon Aurora DSQL** に移行する Web ツールです。スキーマの確認と変換、データのコピー、ソースとターゲットの比較を行い、アプリケーションの切り替えまで案内します。このマニュアルは、移行を担当するデータベースエンジニアを対象としています。Aurora DSQL の知識は前提としていません。

**まず [はじめる前に](00-before-you-begin.md) を読んでください。** 最初に知っておくことと決めておくことのチェックリストです。ツールをまだ動かしていない場合、ローカルで実行するには [セットアップ](01-setup.md) を、AWS で実行するには [デプロイガイド](../../../deploy/DEPLOYMENT.ja.md) を参照してください。アーキテクチャについては、[トップレベルの README](../../../README.ja.md) を参照してください。

**トピック**

- [移行の流れ](#移行の流れ)
- [章の一覧](#章の一覧)
- [Aurora DSQL と MySQL・PostgreSQL の違い](#aurora-dsql-と-mysqlpostgresql-の違い)
- [ツールがソースで変更するもの](#ツールがソースで変更するもの)
- [表記について](#表記について)

## 移行の流れ

最初に **Connect** 画面でソースとターゲットを入力します。その後、5 つのステップを順に進めます。

1. **Evaluation**: そのまま移行できるもの、判断が必要なもの、移行を妨げるものを調べます。
2. **Schema Conversion**: 変換されたテーブル定義を確認し、Aurora DSQL に適用します。
3. **Data Migration**: **Full Load** で行をコピーします。オプションの **変更データキャプチャ (CDC)** を使うと、アプリケーションがソースに書き込み続けている間も、Aurora DSQL を最新の状態に保てます。
4. **Validation**: ソースと Aurora DSQL を比較します。
5. **Cut over**: アプリケーションを Aurora DSQL に切り替えます。ツールは手順を示し、切り替えは自分で行います。

## 章の一覧

次の表は、目的別に章をまとめたものです。

**移行を計画して実行する**

| 章 | 内容 |
|---|---|
| [0. はじめる前に](00-before-you-begin.md) | 最初に読むチェックリストと、移行タイプの選び方 |
| [1. セットアップ](01-setup.md) | ツールの実行、ソースとターゲットへの接続、CDC のためのソースの準備 |
| [2. Evaluation と Schema Conversion](02-evaluation-and-schema-conversion.md) | レポートの読み方、スキーマの変換、データ型と検出結果のリファレンス |
| [3. Full Load](03-full-load.md) | 行のコピー、再ロード、ロードできなかった行の修正 |
| [4. CDC と DSQL の制約](04-cdc-and-dsql-constraints.md) | CDC の開始、監視、停止。dead letter とソーススキーマの変更への対処 |
| [5. Validation](05-validation.md) | ソースとターゲットの比較、判定の読み方、不一致の修復 |
| [10. 切り替え (Cut over)](10-cut-over.md) | 切り替えの準備、アプリケーションの切り替え、ロールバック |

**必要なことを調べる**

| 章 | 内容 |
|---|---|
| [6. 制限事項](06-limitations.md) | Aurora DSQL、移行、デプロイの制限と、それぞれの対処 |
| [7. パフォーマンスとチューニング](07-performance-and-tuning.md) | ロード、Validation、CDC の高速化と、ソースへの負荷の抑え方 |
| [8. テストと検証](08-testing-and-verification.md) | データに起こりうる問題と、それを確認する場所 |
| [9. Query Converter と AI DBA](09-query-validation.md) | オプション: ソースのクエリを 1 つずつ Aurora DSQL 向けに変換し、テストして、AI でチューニングする方法 |
| [11. お客様向け FAQ](11-customer-faq.md) | よくある質問への短い回答 |
| [12. パフォーマンステスト結果](12-performance-test-results.md) | Full Load と CDC のスループットの実測値 |
| [13. テーブルと列の除外](13-excluding-tables-and-columns.md) | テーブルや列を移行の対象から外す方法 |

## Aurora DSQL と MySQL・PostgreSQL の違い

Aurora DSQL は、PostgreSQL と互換性のある分散データベースです。Aurora MySQL や Aurora PostgreSQL を、そのまま置き換えられるものではありません。MySQL ソースでは、データ型と SQL の変換が必要です。PostgreSQL ソースでは変更が少なくて済みますが、同じ制限が当てはまります。主な違いは次の表のとおりです。

| 項目 | Aurora DSQL の場合 |
|---|---|
| サインイン | AWS Identity and Access Management (IAM) の、有効期間の短いトークンを使います。パスワードはありません。 |
| 同時書き込み | 楽観的同時実行制御です。競合したトランザクションは `40001` で失敗し、アプリケーションが再試行します。 |
| サイズの上限 | 1 トランザクションあたり 3,000 行、1 つの値あたり 1 MiB です。 |
| 外部キー | サポートしています。ツールが移行します。 |
| トリガー、関数、プロシージャ | サポートしています。ツールは移行しないので、自分で作り直します。 |
| PL/pgSQL | `EXCEPTION` ブロックと明示的なカーソルは使えません。 |
| スケジュールイベント | サポートしていません。 |

すべての制限は、[第 6 章](06-limitations.md) を参照してください。

## ツールがソースで変更するもの

ツールがソースのデータに書き込むことはありません。**Full load only** の移行は、ソースを読み取るだけです。CDC では、ソースでいくつかの文を実行します。MySQL では、`FLUSH BINARY LOGS` を 1 回実行することがあり、`RELOAD` 権限が必要です。PostgreSQL では、レプリケーションスロットと publication を作成し、`REPLICA IDENTITY` を変更することもあります。

詳細は [§1.1](01-setup.md#11-前提条件) を参照してください。

## 表記について

- **Start Full Load** のような **太字** は、画面のラベルです。
- *斜体* は、画面に表示されるメッセージや長めのテキストです。
- `コード` は、入力する内容、またはデータベースや AWS での名前です。
- §10.3 のような表記は、セクション番号です。最初の数字が章を表します。
- 「ソース」は、移行元の MySQL または PostgreSQL データベースです。「ターゲット」は、移行先の Aurora DSQL クラスターです。
