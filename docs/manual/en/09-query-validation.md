# 9. The Query Converter and the AI DBA

_Language: **English** | [한국어](../ko/09-query-validation.md) | [日本語](../ja/09-query-validation.md)_

> **Prev:** [8. Testing and verification](08-testing-and-verification.md)

Migrating the schema and the data is only part of the story — your application's
**queries** have to run on Aurora DSQL too, and run *well*. The **Query Converter** (an
optional tool in the sidebar) is where you convert a single query from your source to Aurora
DSQL, test it read-only on the target, and — with AI assist on — have an **AI DBA** rewrite
it for DSQL efficiency and prove the improvement.

This chapter covers that workflow. It never writes to the source, and it never executes
DML against the target.

---

## 9.1 Convert a query

Paste a statement written for the source and the tool converts it to Aurora DSQL (PostgreSQL)
with the same deterministic-first engine used for schema conversion — the Convert step
parses the input in the source's dialect (**MySQL** or **PostgreSQL**, as chosen on
Connect) — then classifies it:

- **AUTO** — converted deterministically; ready to test.
- **MANUAL** — converted, but review it (an idiom that has a caveat on DSQL).

It also **rewrites** MySQL idioms and **flags** ones that matter on DSQL — e.g.
`ON DUPLICATE KEY UPDATE` → `INSERT ... ON CONFLICT DO UPDATE` (MANUAL — you confirm the
conflict target), `JSON_UNQUOTE(JSON_EXTRACT(...))` → `JSON_EXTRACT_PATH_TEXT`, MySQL
`HAVING`-alias references inlined, and row locks: `SELECT ... FOR UPDATE` is kept, with a
note that Aurora DSQL checks only the rows the query returned, at commit, so the application
retries the transaction on SQLSTATE 40001, and a check-then-insert needs a unique key
(MySQL's gap locks no longer block the other transaction's insert); `FOR SHARE`
(`LOCK IN SHARE MODE`) and `FOR NO KEY UPDATE`, which Aurora DSQL does not support, become
`FOR UPDATE`; `SKIP LOCKED` and `NOWAIT` are kept and flagged, because nothing is locked:
`SKIP LOCKED` skips nothing, so workers get the same rows, and `NOWAIT` never fails; and a
lock that Aurora DSQL refuses as written (with an aggregate, `GROUP BY`, `DISTINCT`, a window
function or `UNION`, or with an outer join and no `OF`) is flagged with the rewrite to use.
A table lock (`LOCK TABLES`, or PostgreSQL's `LOCK`), a `DECLARE ... CURSOR` and a call to
an advisory lock (`pg_advisory_lock()`), none of which Aurora DSQL has, are kept as written
and flagged with what to do instead.
A name MySQL takes unquoted but PostgreSQL reserves (`user`, `end`, `offset`, `do`, …) is
quoted, in lower case (`"user"`, the name Schema Conversion gives a column the source spells
`user`). Once Evaluation has run, a table it lists and a column of one are written as the
source spells them, and a result column keeps the name the query gives it (`SELECT user` becomes
`SELECT "User" AS user`). A label after `AS` stays as written.
`SET time_zone = '+09:00'` becomes `SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE` (a zone
name: `SET TIME ZONE 'Asia/Seoul'`); one it cannot write (`SYSTEM` or `DEFAULT` when Evaluation
could not tell the zone it names, `SET GLOBAL`, an expression) is flagged with the statement
to write. One set inside a transaction is flagged too: Aurora DSQL undoes it when the
transaction rolls back or fails with 40001, so set the zone outside the transaction, on every
new connection.
`COMMIT AND CHAIN` and `ROLLBACK AND CHAIN` (with or without `WORK`), which Aurora DSQL
refuses, become `COMMIT; BEGIN` and `ROLLBACK; BEGIN`, which start the next transaction as
the source's chain does. `AND NO CHAIN` and MySQL's `NO RELEASE` are left out, since they
change nothing, and MySQL's `RELEASE`, which also closes the connection, is flagged. A
`COMMIT` or `ROLLBACK` in a stored program's body is left as written.
MySQL's session `SET`s are written where Aurora DSQL has the setting: `SET NAMES utf8mb4`
(or `utf8`, or `SET CHARACTER SET`) becomes `SET client_encoding = 'UTF8'`, and
`SET [SESSION] TRANSACTION ISOLATION LEVEL REPEATABLE READ` (or
`SET transaction_isolation = 'REPEATABLE-READ'`) becomes
`SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ`. Any other
MySQL setting is left as written and flagged with what to do instead: Aurora DSQL has no
`sql_mode`, `autocommit`, `foreign_key_checks`, `unique_checks` or other MySQL system
variable, runs every transaction at `REPEATABLE READ`, and has no server-wide (`SET GLOBAL`)
settings. A `SET` of several settings (`SET NAMES utf8mb4, time_zone = '+00:00'`) becomes one
`SET` per setting, each converted or flagged on its own. One in a stored program's body is
left as written, flagged with the statement to run for each setting.
MySQL's bit operators (`^`, `|`, `&`, `<<`, `>>`, `~`) are put in parentheses where Aurora
DSQL would read them otherwise, so they keep MySQL's reading (`2 * 3 ^ 1` becomes
`2 * (3 # 1)`). A chain of comparisons (`x = y < z`) or a `!` inside a larger expression
(`!x = y`), which Aurora DSQL refuses, keeps MySQL's reading too: the inner comparison or `!`
is put in parentheses, or cast to an integer where the other operand is a number
(`x = y < z` becomes `CAST(x = y AS INT) < z` once Evaluation has read the columns' types).
Before that, a comparison beside a value of unknown type is flagged.
Bit operators are computed over 64 bits, as on MySQL: `1 << 40` becomes
`CAST(1 AS BIGINT) << 40`, a `BIGINT UNSIGNED` or `DECIMAL` operand is cast to `BIGINT`, and a
`FLOAT` or `DOUBLE` one is flagged.
Aurora DSQL's `BIGINT` is signed, so a result with its top bit set is negative there (`~0` is
18446744073709551615 on MySQL, -1 on Aurora DSQL): `~`, a negative operand and a negated shift
count (`1 << -n`) are flagged with the expression that gives MySQL's number. Check these yourself, since they depend on the data
and are not flagged: a column that holds negative numbers under `|`, `^` or `>>`, a shift that
moves a column's value into the top bit, a shift count that can be negative or 64 or more,
and a `BIGINT UNSIGNED` or `DECIMAL` column that holds 9223372036854775808 or more, where the
statement fails with an out-of-range error. A MySQL bit-value or hexadecimal literal (`b'101'`, `x'1F'`, `0x1F`) becomes a bit
string, which Aurora DSQL refuses, so it is flagged with the number or the `bytea` string to
write instead. `REGEXP_LIKE(s, p, 'i')` becomes `s ~* p`, which ignores case for the letters A to
Z only: a pattern with any other letter is flagged, and a value MySQL matches by folding another
letter (`Straße` for the pattern `strasse`) no longer matches.
A number MySQL tests as a condition (`WHERE qty`, `NOT qty` or `!qty`, `qty AND …`,
`qty IS TRUE`, `IF(qty, …)`) is written `qty <> 0` once Evaluation has read the column's type; a
`TINYINT(1)` column, a boolean on Aurora DSQL, is left as it is (unless Schema Conversion
changed its type: it is then read as that type), and a column of unknown type or a value
that is not a number (a string, a date, JSON) is flagged with the test to write. MySQL 5.7 rounds
a fraction that stands alone as the condition (`WHERE v` is false there for 0.4), which MySQL 8.0
and Aurora DSQL do not, so on a MySQL 5.7 source such a condition is flagged once Evaluation has
run.
A MySQL `CREATE PROCEDURE`, `CREATE FUNCTION`, `CREATE TRIGGER` or `CREATE EVENT` is flagged:
write a routine or a trigger again in PL/pgSQL, and convert the statements of its body here one
by one.
Every such finding is classified **MANUAL**. For the broader application-code anti-pattern
scan (monotonic keys — `AUTO_INCREMENT`, serial / `IDENTITY` — and unsupported functions) see
[Chapter 2](02-evaluation-and-schema-conversion.md).

From either source, a `CREATE INDEX` is written `CREATE INDEX ASYNC`, the only form Aurora DSQL takes, with a note on the job it starts (`CALL sys.wait_for_job('<job id>')` waits for it). The parts Aurora DSQL refuses and the index does not need are left out: pg_dump's `USING btree`, `ASC` / `DESC`, `CONCURRENTLY`, `COLLATE "C"`, an operator class, `WITH (...)`, `TABLESPACE`, `ON ONLY`, and MySQL's `USING BTREE`, `ALGORITHM` and `LOCK`. An index Aurora DSQL builds another way or refuses is flagged with what to do: another method, more than 8 key columns, a key of a type it cannot index (once Evaluation has read the columns' types), a MySQL prefix key, `FULLTEXT` / `SPATIAL`, a schema in the index name, or a key collation other than C. A `CREATE INDEX` inside a stored program's body is left as written.

> **PostgreSQL source.** Convert transpiles **MySQL** idioms, so the rewrites above
> (`ON DUPLICATE KEY UPDATE`, `JSON_UNQUOTE`/`JSON_EXTRACT`, MySQL `HAVING`-alias
> inlining) don't apply to a PostgreSQL source — there, application SQL is already
> PostgreSQL and runs on Aurora DSQL near-identically (PG → DSQL is a near-identity
> dialect), so most queries are already valid DSQL. Skip straight to **Test on target**
> and the **AI DBA**, which are engine-neutral. Convert still flags a PostgreSQL query's row
> locks the same way (above): `FOR UPDATE` under optimistic concurrency, and `FOR SHARE` /
> `FOR NO KEY UPDATE` rewritten to `FOR UPDATE`. `COMMIT AND CHAIN` / `ROLLBACK AND CHAIN`
> (and `END AND CHAIN` / `ABORT AND CHAIN`) are written `COMMIT; BEGIN` / `ROLLBACK; BEGIN`,
> as for MySQL. A `SET` or `BEGIN` Aurora DSQL refuses (a parameter it does not let a session
> set, such as `session_replication_role` or `work_mem`, any `SET TRANSACTION`, an isolation
> level other than `REPEATABLE READ`), or a `set_config()` of such a parameter, is kept as
> written and flagged with what to do instead. String literals are kept as written: an escape
> string (`E'...'`) or a Unicode escape string (`U&'...'`) is copied unchanged, also as the
> `ESCAPE` character of a `LIKE`, `ILIKE` or `SIMILAR TO` and when it is continued in a
> `'...'` on the next line, a `--` comment between the parts included (the line break is
> kept: PostgreSQL reads the continued part as part of the same escape string); a plain,
> `N'...'`, `B'...'` or `X'...'` string continued on the next line becomes the one string
> PostgreSQL reads (`'2024-01-'` then `'01'` is `'2024-01-01'`), and a dollar-quoted string
> outside a routine's body becomes a plain quoted one with the same value. A `CREATE FUNCTION`,
> `CREATE PROCEDURE` or `CREATE TRIGGER` is kept as written, and one of a kind Aurora DSQL
> refuses is flagged with what to do instead. A bit string (`B'...'`, `X'...'`) is
> flagged, because Aurora DSQL has no bit type: write the bits as text (`'10101'`) or as the
> number. A Unicode escape identifier (`U&"..."`) is flagged for manual review: write the name
> with its characters instead.

The original and the converted SQL are shown side by side so you can see exactly what
changed.

---

## 9.2 Test on target (read-only)

For a converted **SELECT**, **Test on target** plans it on your verified DSQL target with
`EXPLAIN` — the query is planned but **not executed**, so no rows are read. Turn on the
**EXPLAIN ANALYZE** toggle to actually run the (read-only) query and capture real timings,
row counts, and Aurora DSQL's per-statement **DPU cost estimate**.

What can and can't be tested:

- **SELECT** → `EXPLAIN` (plan only) or `EXPLAIN ANALYZE` (executes read-only).
- **DDL** → a dry run inside a transaction that is **rolled back** (never committed).
- **DML** (INSERT/UPDATE/DELETE) → **never executed** against the target.

The verdict shows whether DSQL accepted the statement, the exact error (with SQLSTATE) if
it didn't, the captured query plan, and — with ANALYZE — the DPU cost.

**Which schema is tested.** An unqualified table name (`FROM orders`) resolves against a
schema via the session `search_path`. For a **MySQL** source — where a database *is* a
schema — the tool defaults to the connected database's same-named DSQL schema, the natural
default. For a **PostgreSQL** source a database holds many schemas and tables are
schema-qualified (e.g. `public.orders`), so the same-named-database default usually won't
resolve — use the **Test against schema** picker to select the actual target schema (e.g.
`public`). A `relation "…" does not exist` (SQLSTATE **42P01**) simply means the table
isn't in the tested schema — pick the right one and re-test.

> **Reading a DSQL plan:** Aurora DSQL is a *distributed* PostgreSQL-compatible engine, so
> its plans read a little differently — see §9.4.

---

## 9.3 Tune a query with the AI DBA

When **AI assist is enabled** (Connect screen; off by default), a **Tune with AI DBA**
button appears — but only after a converted SELECT has **passed Test on target**. The AI
needs the query's real execution plan to give grounded advice instead of guesses, so
testing first is required. Run the test with **EXPLAIN ANALYZE** on so a **DPU baseline**
is captured; the button then shows the current cost (e.g. *now ≈ 0.03 DPU*) and the AI can
later prove how much a rewrite saves.

Clicking it opens the persistent app-wide AI panel and sets its scope to this query,
grounded on **this query's real EXPLAIN plan and DPU** plus Aurora DSQL's execution model.
The AI:

- proposes a rewritten query in a code block,
- explains **what it changed and why it is cheaper on DSQL** (which scan type or filter
  layer improved, and why fewer bytes cross from storage to compute), and
- keeps the query's **results identical** — it is told never to change semantics to make a
  query faster.

It is deliberately steered *away* from vanilla-PostgreSQL tuning advice that does not
apply to DSQL (no `VACUUM`/`REINDEX`, fillfactor, planner GUCs, or "lower the `cost=`
number" reasoning).

### Prove it: re-test the rewrite

Under each proposed rewrite there is a **Test rewrite on target** action. The tool
extracts the exact SELECT from the reply, re-runs it read-only on the target with
`EXPLAIN ANALYZE`, and feeds the measured **before/after DPU** back into the same chat —
so the **AI reports the actual improvement** (and says so honestly if the rewrite didn't
help). The measured DPU, not the model's prose, is the proof.

> **Advisory only.** Nothing is auto-applied. You copy the rewrite back into the editor
> and re-run Convert / Test yourself — the human-review gate. AI assist stays opt-in, on
> the control plane, and never touches the data path.

### Review or fix a query with the AI DBA

Separately from **Tune** (which is about *cost*), a **Review with AI DBA** button —
relabelled **Fix with AI DBA** when the target *rejected* the converted statement — is a
*correctness* action: it asks the AI whether the conversion is right and, on a rejection,
why DSQL refused it (grounded on the exact error + SQLSTATE) and how to rewrite it. Unlike
Tune, it needs **no passed test** — reach for it the moment a conversion looks wrong or a
Test on target fails. It is advisory only, same as Tune.

---

## 9.4 Why DSQL query tuning is different from PostgreSQL

Aurora DSQL is PostgreSQL-compatible on the wire, but it executes queries as a
*distributed* engine, so a few facts change how you make a query efficient. The AI DBA is
grounded on these; they are also useful to know when reading a plan yourself.

- **The primary key *is* the table.** Every table is a B-tree organized by its primary key
  — there is no separate heap. A table with no usable index for the predicate is read with
  a **Full Scan** (not a "Seq Scan"). Range/equality filters on the primary key are
  physically sequential and inherently cheap, so **primary key choice matters far more
  than in PostgreSQL**.
- **Compute and storage are separated.** Every row that crosses from storage to compute
  costs latency and **DPU** (Distributed Processing Unit — DSQL's cost unit, shown in
  `EXPLAIN ANALYZE VERBOSE`; the PostgreSQL `cost=` number is not the goal). **Pushing
  filters down** so fewer bytes move is the main lever.
- **Three filter layers, best to worst:** (1) *Index Condition* — an equality/range
  predicate on an indexed key column; (2) *Storage Filter* — a non-key column added to an
  index `INCLUDE` clause so storage filters before transfer; (3) *Query Processor Filter*
  — shown as a top-level `Filter:` line, where all unfiltered data has already crossed the
  network. Move predicates 3 → 2 → 1.
- **Scan types, cheapest last:** **Full Scan** (add a PK or an index) → **Index Scan** (a
  `Storage Lookup` node means an incomplete covering index — add the missing columns to
  `INCLUDE`) → **Index Only Scan** (ideal).

Common DSQL-appropriate rewrites the AI DBA will suggest: project only the columns you
need instead of `SELECT *`; avoid a leading-wildcard `LIKE '%x%'` (it can't use an index);
add a **redundant join predicate** the optimizer can't infer across a join; use **CTE late
materialization** for `ORDER BY … LIMIT`; add `INCLUDE` columns to make an index covering;
and prefer randomly-distributed keys (UUID) over monotonic ones (auto-increment, serial /
`IDENTITY` / sequence `nextval`, timestamps) that create hot partitions.

---

## 9.5 The AI DBA — your app-wide assistant

The **Tune** / **Review** actions above open the same assistant that lives on **every**
step: the **AI DBA** panel (header **AI DBA** button). It's the same Bedrock-only AI
assist you enable on Connect (**off by default**), surfaced as a persistent,
session-backed right-side panel — its conversation and scope survive moving between steps,
a browser refresh, and even an app restart.

What makes it more than a chatbot:

- **Ask anything about *this* migration.** A general chat mode answers grounded on your
  actual run, not generic docs.
- **Read-only diagnostic tools.** To answer, the model calls tools that pull the
  migration's real state — never row values, never credentials. It can diagnose a **Full
  Load** failure (which tables failed and why), explain **why CDC isn't streaming** or
  **why a CDC deploy failed** and triage the **DLQ** (sample dead-lettered records by
  table + SQLSTATE), report **prerequisite verdicts** (what's blocking CDC and how to fix
  it), explain a **Validation** mismatch, and read the **target DSQL** catalog (tables,
  schema, row counts).
- **Cross-step context.** Major actions mirror into the panel as an activity feed, a
  **live Full Load progress card stays pinned and keeps updating** while you work
  elsewhere, and recent actions ground each answer.
- **"What's next?" briefing.** A header action gives a tool-grounded read of what to do
  next and the top risks right now.
- **Scoped deep-links.** Every step except Cut over offers a one-click "ask about this"
  into the panel — per-failed-table / per-quarantine help on Full Load, drift + DLQ triage
  on CDC, and "Explain this mismatch" on Validation.

**Safety — the same model as all AI assist:** off by default; Bedrock-only (no API-key
entry); the tools are strictly read-only and see **schema / status / DDL / plan metadata —
never Full Load or CDC row data, never credentials**; nothing it suggests is applied
without your explicit action. See [§2.1](02-evaluation-and-schema-conversion.md) for the
permission model and how to enable it.

---

## 9.6 Where to go next

- **Tuning the data path (parallelism):**
  [Chapter 7 — Performance and tuning](07-performance-and-tuning.md).
- **Conclusion and cut-over:** [Chapter 10 — Conclusion](10-conclusion.md).
- **Common questions:** [Chapter 11 — Customer FAQ](11-customer-faq.md).

---

**Next:** [10. Conclusion →](10-conclusion.md)
