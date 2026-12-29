# 9. The Query Converter and the AI DBA

[User Manual](README.md) › 9. The Query Converter and the AI DBA

_Language: **English** | [한국어](../ko/09-query-validation.md) | [日本語](../ja/09-query-validation.md)_

The **Query Converter** converts one application query at a time from your source to Aurora
DSQL, and tests it on the target. With AI assist on, the **AI DBA** can also review the
conversion and suggest a cheaper query. The tool is optional. After you verify both connections
on **Connect**, open it under **Optional tools** in the sidebar.

Converting and testing never connect to the source, and never run an `INSERT`, `UPDATE` or
`DELETE` on the target.

**Topics**

- [9.1 Convert a query](#91-convert-a-query)
- [9.2 Test on target (read-only)](#92-test-on-target-read-only)
- [9.3 Tune a query with the AI DBA](#93-tune-a-query-with-the-ai-dba)
- [9.4 Why DSQL query tuning is different from PostgreSQL](#94-why-dsql-query-tuning-is-different-from-postgresql)
- [9.5 The AI DBA — your app-wide assistant](#95-the-ai-dba--your-app-wide-assistant)
- [9.6 Where to go next](#96-where-to-go-next)

## 9.1 Convert a query

The converter reads your statement in the source's dialect
(**MySQL** or **PostgreSQL**, as chosen on Connect) and writes it for Aurora DSQL.

**To convert a query**

1. Run Evaluation first ([Chapter 2](02-evaluation-and-schema-conversion.md)). The converter then
   knows your column types, your primary keys and the spelling of your names, and checks more of
   each statement. If you changed the type of a column in Schema Conversion, it reads the column as
   its new type. If you changed a primary key there, it uses the new key.
2. Open **Query Converter** and paste one statement into the **MySQL SQL** or
   **PostgreSQL SQL** box.
3. Choose **Convert**. The original and the converted statement appear side by side.
4. Read the result under them:

   | Result | What it means | What you do |
   |---|---|---|
   | **Converted cleanly** (`AUTO`) | The statement is ready to test. A note, if any, is for information. | Test it ([9.2](#92-test-on-target-read-only)). |
   | **Manual review** (`MANUAL`) | Something behaves differently on Aurora DSQL, or cannot be converted. | Read each note. It says what to check or write instead. |

The rest of this section lists common statements and what happens to them. *Flagged* means that
the result is **Manual review** and a note says what to do. Start with the part for your source:

- **MySQL**: [common rewrites](#mysql-common-rewrites), [session settings](#mysql-session-settings),
  [conditions and comparisons](#mysql-conditions-and-comparisons) and
  [bit operators](#mysql-bit-operators-and-literals).
- **PostgreSQL**: [what is flagged](#postgresql-source).
- **Both**: [locks and cursors](#locks-and-cursors-both-sources), [transactions](#transactions-both-sources)
  and [indexes](#create-index-both-sources).

### MySQL: common rewrites

The table lists common MySQL syntax and its Aurora DSQL form.

| MySQL | Aurora DSQL | What you do |
|---|---|---|
| `ON DUPLICATE KEY UPDATE` | `INSERT ... ON CONFLICT DO UPDATE`, flagged | Add the conflict target: the primary key or unique key columns. |
| `JSON_UNQUOTE(JSON_EXTRACT(...))` | An expression with `JSON_EXTRACT_PATH_TEXT` | Nothing. |
| `HAVING`, or an `ORDER BY` expression such as `ORDER BY n IS NULL`, that names a `SELECT` alias | The alias is replaced by its expression | Nothing. |
| `REGEXP_LIKE(s, p, 'i')` | `s ~* p`, which ignores case for the letters A to Z only | A pattern with any other letter is flagged. Check your data too: the value `Straße` no longer matches the pattern `strasse`. |
| `SUBSTRING(s, -4)` | The last 4 characters, as on MySQL | Nothing. A computed position that can be 0 or negative, such as `LOCATE('@', s)`, is flagged: test it first. |
| A character set before a string (`_utf8mb4'x'`, `N'x'`) | Left out. Aurora DSQL stores UTF-8. | Nothing. It is flagged where leaving it out would change the value. |
| `COLLATE utf8mb4_bin`, `COLLATE utf8mb4_unicode_ci` | Left out. A case-insensitive collation is flagged. | For a case-insensitive comparison or order, use `LOWER()` on both sides. |
| `GROUP BY a, b WITH ROLLUP` | `GROUP BY ROLLUP (a, b)`, flagged | Check the result. Add an `ORDER BY` if the order of the rows matters. Write a column that is outside the `GROUP BY` as `ANY_VALUE(...)`. |
| A column of a joined table that is outside the `GROUP BY`, such as `u.name` in `SELECT o.id, u.name ... GROUP BY o.id` | Flagged: Aurora DSQL refuses it (`42803`) | Add the column to the `GROUP BY`, or write `ANY_VALUE(...)`. |
| After Evaluation: a column that is outside the `GROUP BY` when another column of its table is in it, such as `name` in `SELECT name, COUNT(*) FROM users GROUP BY country` | Flagged: Aurora DSQL refuses it (`42803`) unless the whole primary key of the table is in the `GROUP BY`. A derived table, a CTE, or a view has no primary key. | If each group has one value of the column, add the column to the `GROUP BY`. If not, write `ANY_VALUE(name)`. |
| A column beside an aggregate in a query with no `GROUP BY`, such as `SELECT id, COUNT(*) FROM orders WHERE id = 5` | Flagged: Aurora DSQL refuses it (`42803`) | Write `ANY_VALUE(id)`. If the column is in the `ORDER BY`, leave the `ORDER BY` out: the query returns one row. |
| `SELECT DISTINCT` with an `ORDER BY` column that is not selected | Flagged: Aurora DSQL refuses it (`42P10`) | Sort by a selected column, or sort in an outer query. |
| After Evaluation: `CAST(s AS SIGNED)`, `CAST(s AS DECIMAL(10,2))` of a text column | An expression that reads the number the text starts with, as MySQL does: `'12abc'` is 12, and `'abc'` is 0 | Nothing. For an `ENUM` or `SET` column, the cast is flagged. |
| `CAST(x AS DECIMAL)` | `CAST(x AS DECIMAL(10,0))`: a whole number, as on MySQL (`DECIMAL(10,0)`). After Evaluation, a value that is already a whole number, such as a `BIGINT` column, stays `CAST(x AS DECIMAL)`. | Check for values of more than 10 digits. MySQL returns 9999999999 for them. On Aurora DSQL, `DECIMAL(10,0)` makes the statement fail (`22003`), and `DECIMAL` returns all the digits. |
| After Evaluation: a text function or a pattern match, such as `LEFT`, `RIGHT`, `REPLACE` or `REGEXP`, of a `BLOB`, `BINARY` or `VARBINARY` column | Flagged: Aurora DSQL has the function for text only (`42883`) | For the first n bytes, write `SUBSTRING(x FROM 1 FOR n)`. If the bytes are text, decode them first with `CONVERT_FROM(x, 'UTF8')`. |
| After Evaluation: `MIN` or `MAX` of a `BLOB`, `BINARY` or `VARBINARY` column, or such a column used as a number (`SUM(b)`, `b + 1`, `CAST(b AS SIGNED)`) | Flagged: Aurora DSQL refuses it (`42883`, `42846`) | For `MAX(b)`, write `MAX(ENCODE(b, 'hex'))`. If the bytes are the text of a number, write `CAST(CONVERT_FROM(b, 'UTF8') AS NUMERIC)`. |
| After Evaluation: `CONCAT` or `GROUP_CONCAT` of a `BLOB`, `BINARY` or `VARBINARY` column with text | The bytes are decoded as UTF-8 text with `CONVERT_FROM`, flagged | Check that the column holds only text. Any other bytes make the statement fail. |
| After Evaluation: `BIN_TO_UUID(uid)`, `UUID_TO_BIN(?)` or `UUID_TO_BIN(UUID())` for a `BINARY(16)` column that you changed to `uuid` | `CAST(uid AS TEXT)`, `CAST(? AS UUID)` or `GEN_RANDOM_UUID()` | Bind a value for the column as the text of the UUID, not as 16 bytes. |
| After Evaluation: `HEX(uid)`, `UNHEX(?)`, or a second argument of 1, such as `BIN_TO_UUID(uid, 1)`, for such a column | Flagged | Write the UUID as text of 36 characters. The note says how. |
| After Evaluation: `'0000-00-00'`, or a date that does not exist, written to a date column | Flagged: Aurora DSQL refuses it (`22008`) | Write `NULL` or a real date. See [Zero and invalid MySQL dates](06-limitations.md#zero-and-invalid-mysql-dates). |
| `MATCH ... AGAINST` | Flagged. Aurora DSQL has no full-text search. | Move the search outside the database, for example to Amazon OpenSearch Service. |
| `CREATE PROCEDURE`, `CREATE FUNCTION`, `CREATE TRIGGER`, `CREATE EVENT` | Flagged | Write a routine or a trigger again in PL/pgSQL. Convert the statements of its body here one by one. |

A `COMMIT`, `ROLLBACK`, `SET` or `CREATE INDEX` in a stored program's body is left as written.

**Names**

- A name that PostgreSQL reserves, such as `user`, `end`, `offset` or `do`, is quoted in lower
  case: `"user"`. Schema Conversion gives the column the same name.
- After Evaluation, the names of your tables and columns are written as the source spells them.
  The result column keeps the name in your query: for a column `User`, `SELECT user` becomes
  `SELECT "User" AS user`.
- A label after `AS` stays as written.

**Parameters**

- `?` and `:name` stay as written.
- If the converted statement takes its `?` values in another order, it is flagged, and the note
  gives the order. For example, `LIMIT ?, ?` becomes `LIMIT ? OFFSET ?`: bind the row count first,
  then the offset.
- If the converted statement uses a value more than once, as it does for `GREATEST(a, ?)`, bind that
  value each time. The note says which value.

### MySQL: session settings

The table lists the `SET` statements that have an Aurora DSQL form.

| MySQL | Aurora DSQL |
|---|---|
| `SET NAMES utf8mb4` (or `utf8`), `SET CHARACTER SET` with the same names | `SET client_encoding = 'UTF8'` |
| `SET time_zone = '+09:00'` | `SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE` |
| `SET time_zone = 'Asia/Seoul'` | `SET TIME ZONE 'Asia/Seoul'` |
| `SET [SESSION] TRANSACTION ISOLATION LEVEL REPEATABLE READ`, `SET transaction_isolation = 'REPEATABLE-READ'` | `SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ` |

A `SET` of several settings, such as `SET NAMES utf8mb4, time_zone = '+00:00'`, becomes one
`SET` per setting. Each is converted or flagged on its own. In a stored program's body it stays as
one statement, flagged with the statement to run for each setting.

These are left as written and flagged:

- **Other MySQL settings.** Aurora DSQL has no `sql_mode`, `autocommit`, `foreign_key_checks`,
  `unique_checks` or other MySQL system variable.
- **Another character set**, such as `latin1`. Have the client send UTF-8.
- **Another isolation level.** Aurora DSQL runs every transaction at `REPEATABLE READ`.
- **`SET GLOBAL`.** Aurora DSQL has no server-wide settings.
- **A time zone that the converter cannot tell**: an expression, or `SYSTEM` or `DEFAULT` when
  Evaluation could not read the zone.

A time zone set inside a transaction is converted and flagged. Aurora DSQL undoes it when the
transaction rolls back or fails with SQLSTATE 40001. Set the zone outside a transaction, on every
new connection.

### MySQL: conditions and comparisons

MySQL accepts a number as a condition, and Aurora DSQL does not. After Evaluation, the converter
writes the test for you: `WHERE qty` becomes `WHERE qty <> 0`. The same applies to `NOT qty`,
`!qty`, `qty AND …`, `qty IS TRUE` and `IF(qty, …)`.

- **A `TINYINT(1)` column** is a boolean on Aurora DSQL, so it is left as it is. If it is or references
  an identity key, it is a `bigint` there and gets the test.
- **A column of unknown type, or a value that is not a number** (a string, a date or JSON), is
  flagged with the test to write.
- **A fraction that is the whole condition, on a MySQL 5.7 source,** is flagged after Evaluation.
  MySQL 5.7 rounds it, so `WHERE v` is false there for 0.4. MySQL 8.0 and Aurora DSQL do not round it.

Aurora DSQL refuses a chain of comparisons (`x = y < z`) and a `!` inside a larger expression
(`!x = y`). The converter keeps MySQL's meaning with parentheses or a cast. After Evaluation, `x = y < z`
becomes `CAST(x = y AS INT) < z`. Before it, a comparison beside a value of unknown type is flagged.

MySQL also reads text as a number, and Aurora DSQL does not. After Evaluation, the Query Converter flags
each place where a text column is used as a number, such as `name = 5`, `meta_value + 1` and
`SUM(amount)`. Without a change, the statement fails (`42883`, `42804` or `22P02`).

- **To compare the text with a whole number**, write the number as text: `name = '5'`.
- **To calculate with the text**, write `CAST(amount AS NUMERIC)`. If some values are not numbers, use the
  `CASE` expression in the note.
- **An `ENUM` or `SET` column** has a number of its own in MySQL: the position of the value in the list.
  Compare the column with the value itself, and store the value itself, such as `status = 'paid'`. This
  also applies when you changed the type of the column in Schema Conversion.
- **A date or a time that is used as a number** is flagged too, such as `created > 20240101`, `NOW() + 0`
  and `CAST(day AS UNSIGNED)`. Write the date as text: `created > '2024-01-01'`. If you need the number,
  write `CAST(TO_CHAR(created, 'YYYYMMDDHH24MISS') AS NUMERIC)`.

A number column that is compared with a quoted number, such as `points = '3'`, runs unchanged.

### MySQL: bit operators and literals

- **Order.** MySQL's bit operators (`^`, `|`, `&`, `<<`, `>>`, `~`) are put in parentheses where
  Aurora DSQL would read them in another order: `2 * 3 ^ 1` becomes `2 * (3 # 1)`.
- **Size.** Bit operators are computed over 64 bits, as on MySQL: `1 << 40` becomes
  `CAST(1 AS BIGINT) << 40`. A `BIGINT UNSIGNED` or `DECIMAL` operand is cast to `BIGINT`. A
  `FLOAT` or `DOUBLE` operand is flagged.
- **Sign.** Aurora DSQL's `BIGINT` is signed, so a result with its top bit set is negative. For
  example, `~0` is 18446744073709551615 on MySQL and -1 on Aurora DSQL. `~`, a negative operand and
  a negated shift count (`1 << -n`) are flagged with the expression that gives MySQL's number.
- **Literals.** Aurora DSQL has no bit type. After Evaluation, a bit-value or hexadecimal literal
  (`b'101'`, `x'1F'`, `0x1F`) beside a number becomes a number: for a `BIT(1)` column,
  `active = b'1'` becomes `active = 1`. Beside a `BINARY`, `VARBINARY` or `BLOB` column it becomes a
  `bytea` string. Any other one is flagged, and the note gives the number or the `bytea` string to
  write instead.

> [!IMPORTANT]
> Some cases depend on your data and are **not flagged**. Check these yourself:
>
> - `|`, `^` or `>>` on a column that holds negative numbers.
> - A shift that moves a column's value into the top bit.
> - A shift count that can be negative or 64 or more.
> - A bit operator on a `BIGINT UNSIGNED` or `DECIMAL` column that holds 9223372036854775808 or
>   more. The statement fails with an out-of-range error.

### PostgreSQL source

Most PostgreSQL queries already run on Aurora DSQL, so you can often go straight to
[Test on target](#92-test-on-target-read-only). A statement that needs no change is returned exactly
as you wrote it. The table lists what the converter flags or rewrites.

| PostgreSQL | What happens | What you do |
|---|---|---|
| `SET` or `set_config()` of a parameter that a session cannot set, such as `session_replication_role` or `work_mem` | Flagged | Usually leave it out. The note says what to do. |
| Any `SET TRANSACTION`, or `BEGIN` with an isolation level other than `REPEATABLE READ` | Flagged | Leave the isolation level out. |
| A bit string (`B'...'`, `X'...'`) | Flagged: Aurora DSQL has no bit type | Write the bits as text (`'10101'`) or as the number. |
| `COLLATE` with a collation other than `C`, `POSIX` or `default` | Flagged: Aurora DSQL does not have the collation. A `CREATE TABLE` or `ADD COLUMN` leaves it out. | Remove it. Text is then compared and sorted by code point. |
| A Unicode escape identifier (`U&"..."`) | Flagged, not converted | Write the name with its characters. |
| `CREATE FUNCTION`, `CREATE PROCEDURE`, `CREATE TRIGGER` | Kept as written. A kind that Aurora DSQL refuses is flagged. | Follow the note. |

When something in a statement changes, the converter writes the whole statement again, so its
spacing and letter case can change too. String literals keep their value, but some are written
differently:

- An escape string (`E'...'`, `U&'...'`) is copied unchanged, also after `ESCAPE` in a `LIKE`,
  `ILIKE` or `SIMILAR TO`. If it continues in a `'...'` on the next line, the line break and any
  comment between the parts stay.
- Any other string that continues on the next line becomes one string: `'2024-01-'` then `'01'`
  becomes `'2024-01-01'`.
- A dollar-quoted string outside a routine's body becomes a plain quoted string.

If a literal, a parameter or a function call comes out different, the statement is flagged. Compare
the two statements, and correct the converted one before you use it.

If the converter cannot read a single `SELECT` or DDL statement, **Test on target** can still send
it as written. It plans a `SELECT` without running it.

### Locks and cursors (both sources)

Aurora DSQL takes no locks, so nothing waits. When a transaction commits, Aurora DSQL checks the
rows that it wrote or selected `FOR UPDATE`. If another transaction changed one of them first, the
commit fails with SQLSTATE 40001, and your application must retry the transaction. All of these
statements are flagged.

| Your statement | What happens | What you do |
|---|---|---|
| `SELECT ... FOR UPDATE` | Kept | Retry the transaction on SQLSTATE 40001. For a check-then-insert, add a unique key: only returned rows are checked, and no gap lock stops another insert. |
| `FOR SHARE`, `LOCK IN SHARE MODE`, `FOR NO KEY UPDATE` | Becomes `FOR UPDATE` | Expect more conflicts, and retry them. |
| `SKIP LOCKED` | Kept, but it skips nothing | Change how your workers divide the work. They get the same rows. |
| `NOWAIT` | Kept, but it never fails | Do not rely on its error. |
| A row lock with an aggregate, `GROUP BY`, `DISTINCT`, a window function or `UNION`, or with an outer join and no `OF` | Kept, but Aurora DSQL refuses it | Use the rewrite in the note. |
| `LOCK TABLES`, `LOCK`, `pg_advisory_lock()` | Kept, but it fails | Follow the note. |
| `DECLARE ... CURSOR` | Kept, but it fails | Run the query on its own, and read a large result in pages by key. |

### Transactions (both sources)

- `COMMIT AND CHAIN` becomes `COMMIT; BEGIN`, and `ROLLBACK AND CHAIN` becomes `ROLLBACK; BEGIN`.
  `WORK` changes nothing. PostgreSQL's `END AND CHAIN` and `ABORT AND CHAIN` are written the same way.
- `AND NO CHAIN` and MySQL's `NO RELEASE` are left out, because they change nothing.
- MySQL's `RELEASE`, which also closes the connection, is left out and flagged. Close the
  connection in the application.

### CREATE INDEX (both sources)

`CREATE INDEX` becomes `CREATE INDEX ASYNC`, the only form that Aurora DSQL takes. The statement
returns a job ID at once, and the index builds in the background. To wait for it, run
`CALL sys.wait_for_job('<job id>')`.

These parts are left out, because Aurora DSQL refuses them and the index does not need them:

- **PostgreSQL**: `USING btree`, `ASC` / `DESC`, `CONCURRENTLY`, `COLLATE "C"`, an operator class,
  `WITH (...)`, `TABLESPACE` and `ON ONLY`.
- **MySQL**: `USING BTREE`, `ALGORITHM` and `LOCK`.

These are flagged:

- An index method other than B-tree, or a `FULLTEXT` or `SPATIAL` index.
- More than 8 key columns.
- A key column of a type that Aurora DSQL cannot index. This check needs Evaluation.
- A MySQL prefix key.
- A schema in the index name.
- A key collation other than C.

## 9.2 Test on target (read-only)

**Test on target** checks whether Aurora DSQL accepts the converted statement. What it does
depends on the statement:

| Statement | What the test does |
|---|---|
| `SELECT` | Plans the query with `EXPLAIN`. The query does not run. |
| `SELECT`, with **Run EXPLAIN ANALYZE (+ DPU cost)** on | Runs the query. Shows real timings, row counts and the cost in DPU (Distributed Processing Units, the unit Aurora DSQL bills). |
| DDL | Runs the statement in a transaction that is always rolled back. |
| `INSERT`, `UPDATE`, `DELETE`, and other statements such as `SET` | Not tested. |

> [!WARNING]
> `EXPLAIN ANALYZE` runs the query on the target and uses DPUs. If the `SELECT` calls a function
> that changes data, such as `nextval()` or your own function, the change is kept. Leave the option
> off for such a query.

**To test a query**

1. Convert the query.
2. If the query names a table without its schema (`FROM orders`), check **Test against schema**
   ([Choose the schema](#choose-the-schema)).
3. For real timings and the DPU cost, turn on **Run EXPLAIN ANALYZE (+ DPU cost)**.
4. Choose **Test on target**, and read the result:
   - **Runs on Aurora DSQL**: the query plan follows. [9.4](#94-why-dsql-query-tuning-is-different-from-postgresql)
     explains how to read it.
   - **Aurora DSQL rejected the statement**: the error and its SQLSTATE follow.
   - **Could not connect to Aurora DSQL**: the statement was not tested.

### Choose the schema

**Test against schema** lists the target schemas that hold tables. The test looks for a table
without a schema name there, and then in `public`.

- **MySQL source**: the default is the schema with the name of the connected database, where Schema
  Conversion creates your tables. You rarely need to change it.
- **PostgreSQL source**: select the schema that holds your tables, such as `public`. The default is
  the database name, or the only schema if the target has one.

SQLSTATE **42P01** (`relation "…" does not exist`) means that the table is not in the tested schema.
Select the right schema and test again. If the table is in no schema, apply Schema Conversion first.

## 9.3 Tune a query with the AI DBA

The AI DBA suggests a cheaper query and measures the saving on your target. It needs AI assist,
which is off by default. To turn it on, see [§2.5](02-evaluation-and-schema-conversion.md#25-ai-assist-optional).

**To tune a query**

1. Convert a `SELECT`. Then choose **Test on target** with **Run EXPLAIN ANALYZE (+ DPU cost)** on.
   Without that option, there is no cost to compare with.
2. When the test passes, choose **Tune with AI DBA**. The button shows the current cost, for example
   *now ≈ 0.03 DPU*. The **AI DBA** panel opens with a rewritten query, what changed, and why it
   costs less.
3. Under the reply, choose **Test rewrite on target**. The tool runs the rewrite with
   `EXPLAIN ANALYZE`, and the AI DBA reports the DPU before and after. If the rewrite did not help, ask
   for another.
4. Check that the rewrite returns the same rows as the original. The AI DBA is told to keep the
   results the same, but the test measures only the cost.
5. Copy the rewrite into your application. To test it again here, paste it into the editor.

The AI DBA can also suggest an index. **Test rewrite on target** does not create it, so the measured
cost is without the index.

### Review or fix a query with the AI DBA

These buttons ask whether the conversion is correct. You do not need a passed test.

- **Review with AI DBA** asks whether the converted statement is right.
- **Fix with AI DBA** replaces it when the target rejects the statement. It explains the error and
  suggests a rewrite.

Nothing that the AI DBA suggests is applied for you.

## 9.4 Why DSQL query tuning is different from PostgreSQL

Aurora DSQL keeps compute and storage apart. Every row that storage sends to compute adds latency
and DPU cost, so a fast query is one that **moves little data**. Compare the DPU figure from
`EXPLAIN ANALYZE`, not the `cost=` number.

### Read the plan

The place where a filter runs decides how much data moves. The table lists the places from best to
worst.

| In the plan | What it means | How to improve it |
|---|---|---|
| `Index Cond` | Storage reads only the matching key range. | This is the goal. |
| `Filters` under a storage node | Storage reads the rows, but sends only those that match. | Make the column an index key. |
| `Filter` at the top of a scan | Rows cross to compute before this condition is checked. | Add the column to an index, as a key or in `INCLUDE`. |

The scan type shows how the table is read:

| Scan | What it means | How to improve it |
|---|---|---|
| **Index Only Scan** | The index holds every column that the query needs. | This is the best type. With no `Index Cond`, it still reads the whole index: add an index for the filter. |
| **Index Scan** | A **Storage Lookup** node fetches the missing columns from the table. | Add those columns to the index's `INCLUDE`. |
| **Full Scan** | The whole table is read. Most often, the table has no primary key. | Add an index for the filter. |

A table is stored in the order of its primary key, and the primary key holds every column. A filter
on the leading primary key columns is therefore cheap, and the choice of primary key matters more
than in PostgreSQL.

### Common ways to reduce the cost

- Select only the columns that you need, not `SELECT *`.
- Avoid `LIKE '%x%'`, which cannot use an index. A prefix match (`LIKE 'x%'`) can.
- Add `INCLUDE` columns so that an index covers the query.
- In a join, repeat a filter on the second table when you know that it applies there too.
- For `ORDER BY … LIMIT`, find the rows with indexed columns first in a CTE, and then join back for
  the other columns.
- Prefer random keys, such as UUIDs. Keys that only increase, such as `AUTO_INCREMENT`, `IDENTITY`,
  sequences or timestamps, send every insert to the same place.

PostgreSQL maintenance such as `VACUUM`, `REINDEX` or `fillfactor` does not apply. Aurora DSQL runs
`ANALYZE` in the background. If the row estimates in a plan are far from the real counts, run
`ANALYZE` on the table yourself.

## 9.5 The AI DBA — your app-wide assistant

The same **AI DBA** panel is available on every screen when AI assist is on
([§2.5](02-evaluation-and-schema-conversion.md#25-ai-assist-optional)). Open it with **AI DBA** in
the page header, and ask anything about your migration. It answers from the current state.

| To get | Choose |
|---|---|
| What to do next, and the top risks | **What's next?** in the page header |
| Help with one finding, failed table, CDC error or mismatch | The AI button beside it, such as **Ask AI DBA** or **Explain with AI**. Every step except Cut over has one. |

The AI DBA can look up:

- which Full Load tables failed, and why
- why CDC is not streaming, or why its deployment failed
- the errors of the changes that CDC could not apply, by table and SQLSTATE
- which prerequisites block you, and how to fix them
- why Validation reports a mismatch
- the tables, columns and row counts on the target

The panel also lists your recent actions and shows the progress of a running Full Load. Your
conversation stays when you change steps, refresh the browser or restart the app. After a refresh or
a restart, open a chat about one query or table again from its own button. Until then, the panel
continues as the general chat.

**What the AI DBA can see and do**

- It runs only on Amazon Bedrock, with the tool's AWS credentials. There is no API key.
- Its lookups are read-only. They return schema, status, DDL and errors, never credentials.
- An error can quote the value that Aurora DSQL refused. You see that value on the screen, but the
  tool removes it before it sends the error to the AI DBA.
- From Validation, it also receives up to five missing and five extra keys of a table that does not
  match. These keys are always integers.
- From the Query Converter, it also receives your query, its plan and its error. If the query
  contains sensitive values, replace them first.
- It never applies a change by itself.

## 9.6 Where to go next

- To load data faster: [Chapter 7 — Performance and tuning](07-performance-and-tuning.md).
- To finish the migration and cut over: [Chapter 10 — Cut over](10-cut-over.md).
- For common questions: [Chapter 11 — Customer FAQ](11-customer-faq.md).

---

| ← Previous | Next → |
| :--- | ---: |
| [8. Testing and verification](08-testing-and-verification.md) | [10. Cut over](10-cut-over.md) |
