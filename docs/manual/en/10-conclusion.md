# 10. Conclusion

_Language: **English** | [한국어](../ko/10-conclusion.md) | [日本語](../ja/10-conclusion.md)_

> **Prev:** [9. The Query Converter and the AI DBA](09-query-validation.md)

You've now seen the whole journey: connect, plan, **evaluate**, **convert the schema**,
**Full Load**, optionally **CDC**, **validate**, and **cut over**. This chapter ties it
together — which path to choose, a recommended end-to-end flow, the cut-over runbook, and
where to go next.

---

## 10.1 Which path do I need?

| Your situation | Use |
|---|---|
| One-shot migration; a short maintenance freeze is acceptable | **Full Load only** (no streaming infrastructure, no ongoing cost). |
| Large-scale / continuous; need **near-zero-downtime** cut-over | **Full Load + CDC** (gapless handoff keeps DSQL live until you switch over). |
| Target already loaded; you only need to attach or resume streaming | **CDC only** (stream into an already-loaded target — e.g. resume CDC from a prior watermark, or feed a target loaded out of band — with no fresh Full Load). |

On **PostgreSQL** the gapless handoff has to be chosen *before* the load. The replication
slot that retains WAL cannot be created at a past position, so **Full Load + CDC** creates
it at the snapshot point; after a **Full Load only** run that option is gone, and a later
CDC start re-snapshots every captured table instead — still lossless, but it reads the
source a second time and streams every row through MSK (on a CDC stack whose connectors
were started before, Start CDC instead continues from that stack's own slot if its source
connector streamed (otherwise Debezium snapshots every selected table first): gapless only
while the CDC topics still retain what the sink had not applied). On MySQL the binary log
retains history with no consumer, so a later CDC start on a CDC stack that has never
streamed starts from the watermark with no re-read. On one that has streamed, Start CDC
refuses that newer start point: set the migration type to CDC only, then on its CDC step
Delete CDC infrastructure and deploy it again before Start CDC (Full load only has no CDC
step; [Chapter 3 §3.5](03-full-load.md#35-the-watermark--the-bridge-to-cdc)). Either way
CDC starts from the watermark and carries only the changes after it, so if that Full load
only run appended to rows an earlier load left on the target, first Re-run Full Load
choosing **Drop & reload**. On a source not running `gtid_mode=ON` that watermark is a
binlog position recorded without waiting for in-flight commits: validate in CHECKSUM mode
once CDC has caught up, or, for an exact start point, re-run the Full Load through Full
load + CDC ([Chapter 3 §3.5](03-full-load.md#35-the-watermark--the-bridge-to-cdc)).

CDC adds real moving parts (MSK, MSK Connect, the sink connector) and **ongoing cost while
deployed**. Reach for it only when you genuinely need continuous replication; otherwise
Full Load alone is simpler and cheaper.

---

## 10.2 A recommended end-to-end flow

1. **Connect** to source (read-only) and target (DSQL, IAM-token).
2. **Evaluation** — read the compatibility report. Resolve every **UNSUPPORTED** item (no
   primary key, scheduled events, PostgreSQL types with no DSQL equivalent) and decide
   each **MANUAL** item (triggers and routines to re-create by hand, a trigger only after
   the data load, at cut over for a CDC migration; cascade FKs that CDC can't replicate,
   spatial types, FULLTEXT/SPATIAL indexes, `ENUM`/`SET`, oversized LOB/JSON columns —
   check their sizes first, etc.). *Don't skip this* — it's what turns "the load failed mysteriously" into
   "I knew that object needed changing." It is also where you learn whether CDC is viable
   at all: a source cascade (`ON DELETE/UPDATE CASCADE`) never reaches the binary log, so
   CDC can't replicate it — the orphaned child rows it leaves then fail Aurora DSQL's
   validation of that foreign key at cut over, which holds the cut over until they are
   fixed (and the Validation orphan check reports them).
3. **Schema Conversion** — review the source-vs-converted DDL and apply it to DSQL.
4. **Data Migration** — choose the migration type (**Full Load only**, **CDC only**, or
   **Full Load + CDC**) now that the report tells you what you are dealing with. Run the
   prerequisite checks, then **Full Load** bulk-copies the rows and captures the watermark
   (check the error log: quarantined rows are expected, e.g. oversized values, or
   actionable). For a CDC type, deploy the streaming infrastructure from the Prerequisites
   sub-step **before** starting the load, so its ~15–20 min create overlaps the snapshot;
   then start **CDC** from that watermark and watch the target converge.
5. **Validation** — run row-count + checksum (+ reconcile before cut-over). The verdict is
   **MATCH** only when every difference is explained (drift, intentional quarantine,
   not-yet-converged CDC). For a CDC migration, tables with dead-lettered CDC changes are
   also compared by CHECKSUM automatically.
6. **Cut over** — once Validation is a clean MATCH (and, for CDC, the dead-letter check in
   [§5.5](05-validation.md#55-cdc-dead-letters-and-cut-over) and the source schema
   re-check in [§5.7](05-validation.md#57-source-schema-changes-and-cut-over) clear),
   switch your application to DSQL. This is the one step the tool does not perform for
   you; follow the tailored runbook (§10.3 below).

---

## 10.3 The cut-over: switching your application to DSQL

"Cut over" is the final workflow step and the moment your application stops using the
source database and starts using Aurora DSQL. It is the one step the tool does **not** do
for you — it proves the target is correct and gives you a gapless replication stream, but
*when* and *how* you repoint your application is an operational decision only you can
make. The UI shows the matching runbook on the **Cut over** step once Validation is a
clean MATCH (and, for CDC, the dead-letter check in
[§5.5](05-validation.md#55-cdc-dead-letters-and-cut-over) and the source schema re-check
in [§5.7](05-validation.md#57-source-schema-changes-and-cut-over) clear); below is the
same guidance for each path.

### Full Load only (a short maintenance freeze)

Use this when a brief write-freeze is acceptable. There is no streaming, so the freeze
lasts the length of the load + validation.

1. **Freeze writes on the source** — put the application in maintenance / read-only mode
   so no new rows are written to the source. (The tool keeps the source read-only; *your
   application* is what must stop writing.)
2. **Re-run Full Load choosing "Drop & reload"** if the source took writes since the
   snapshot (the default *Append* only adds missing rows and applies no update or delete
   made since), then validate with CHECKSUM. A reload drops a table's foreign keys with
   it: click **Apply foreign keys** again on the Data Migration step (or on Cut over) —
   each key is added at once and enforces every new write, and Aurora DSQL validates the
   rows already loaded in the background. A reload drops the table's triggers too, and its
   dialog lists them with their `CREATE TRIGGER`: re-create them after the reload.
3. **Validation** — confirm a clean **MATCH** (the go/no-go gate). On a PostgreSQL source,
   a sequence no column owns (Evaluation's `PG_STANDALONE_SEQUENCE`) is then yours to move
   past the source's final value: the Cut over step lists each one under *Before you
   repoint: move standalone sequences past the source*, with the read to run on the source
   (`SELECT last_value, is_called FROM <seq>`) and the statement to run on Aurora DSQL
   with the two values it returns (`SELECT setval('<seq>', <last_value>, <is_called>)`).
4. **Repoint the application** to the DSQL endpoint (PostgreSQL wire, IAM-token auth — no
   password). Smoke-test the critical read/write paths.
   - **Create the triggers before you repoint.** The tool migrates no trigger or routine.
     The Cut over step lists each one Evaluation found under *Before you repoint: re-create
     triggers and routines*, functions and procedures first, with its grade and
     Evaluation's advice: create the triggers on Aurora DSQL now that the load is done (with
     any a reload in step 2 dropped). Also create the functions and procedures the
     application calls (a routine any time before its callers, a trigger's function before
     its trigger). **Check Aurora DSQL** reads Aurora DSQL's catalog and changes nothing. It
     is there whether or not Evaluation found a trigger, because you may have disabled one of
     your own for the load. It says which of them exist there under the same name (one
     re-created under another name reads *not found under this name*, and the triggers or
     routines under a name not on the list are shown below it so you can find it) and
     which triggers are disabled, with the `ALTER TABLE … ENABLE TRIGGER …` of each,
     including the ones you disabled when the Full Load dialog warned. Run that statement for each one you
     disabled for the load. A PostgreSQL trigger that is disabled or replica-only on the
     source is listed apart and gets no `ENABLE TRIGGER`: leave it out, or keep it disabled.
   - **Set the session time zone.** When Evaluation reported `SOURCE_TIME_ZONE`, *Before
     you repoint: set the session time zone* gives the statement
     (`SET TIME ZONE 'Asia/Seoul'`) the application runs on every new Aurora DSQL
     connection; when Evaluation could not tell the zone, it says to run `SET TIME ZONE`
     with the zone the application's sessions use and, where the conversion wrote a clock
     default as `(now() AT TIME ZONE 'UTC')`, how to change it to that zone on Aurora DSQL
     (`ALTER TABLE … ALTER COLUMN … SET DEFAULT`, which keeps the loaded rows).
5. **Lift the freeze** — the application is now live on DSQL.

### Full Load + CDC (near-zero-downtime)

CDC keeps DSQL converging while the application keeps writing to the source, so the
freeze shrinks to just the final drain + smoke test.

1. **Let CDC catch up** until replication lag is at/near zero.
2. **Freeze writes on the source** (brief read-only / maintenance mode).
3. **Wait for the final drain** — let CDC apply the last in-flight changes until lag is
   zero again, and at least 5 minutes after the last source write: a change waiting on a
   unique index is held that long before it is applied or dead-lettered, and its lag can
   take a minute or two to show. The source and DSQL now hold the same rows.
4. **Re-run Validation** for the final go/no-go; cut over only on a clean MATCH. Tables
   with dead-lettered CDC changes are compared by CHECKSUM automatically, and before it
   opens Cut over re-reads the dead-letter queue
   ([§5.5](05-validation.md#55-cdc-dead-letters-and-cut-over)), the captured tables'
   definitions on the source
   ([§5.7](05-validation.md#57-source-schema-changes-and-cut-over)) and, on a PostgreSQL
   source with re-keyed tables, their REPLICA IDENTITY
   ([§5.6](05-validation.md#56-re-keyed-postgresql-tables-and-cut-over)).
   - **Identity sequences are advanced for you.** The final validation, and the *Sync
     identity sequences* action on Cut over, advance the sequence of every identity /
     `AUTO_INCREMENT` key the migration loaded past the rows CDC delivered, so the
     application's first insert after cut-over can't collide with a migrated id (`23505`).
     A migrated identity table the action did not reach is named in a red notice (run it
     again), never shown as done.
   - **A PostgreSQL sequence no column owns is yours to move.** Evaluation lists each one
     (`PG_STANDALONE_SEQUENCE`), and the Cut over step names it under *Before you repoint:
     move standalone sequences past the source*, with the read to run on the source and
     the `setval` statement to run on Aurora DSQL, as in step 3 of Full Load only above.
     The acknowledgement line in the activity log records how many were left to you.
5. **Apply foreign keys, then repoint the application** to the DSQL endpoint and
   smoke-test. Tick the drained attestation on Cut over and click **Apply foreign keys**:
   each key is added at once (`NOT VALID`, seconds) and enforces every new write from then
   on; Aurora DSQL then validates the rows already loaded in the background, and the step
   shows how many keys it validated, with any failure's details, the rows that break it
   and **Validate again**.
   - **I've cut over** waits for the keys to be in place, not for that check — except, for
     a MySQL source, a key with an `ON DELETE` / `ON UPDATE` action or on a text column
     MySQL matches more loosely (a case-insensitive collation, or a PAD SPACE one such as
     `utf8mb4_bin` on a `VARCHAR`), which CDC can leave orphans behind for: Finish waits
     until those have validated, or until you choose to cut over without that check.
   - A CDC start or restart clears the last apply (the stream needs the keys gone), as
     does Start CDC's **Remove foreign keys**, so apply the keys again after the final
     drain. Keys not in place and keys not validated are two separate holds, each with its
     own choice.
   - **Re-create the triggers before you repoint.** The tool migrates no trigger or
     routine. Create the triggers the Cut over step lists under *Before you repoint:
     re-create triggers and routines* (as in step 4 of Full Load only above) on Aurora DSQL
     after the final drain, or `ENABLE TRIGGER` the ones you created disabled (and the ones
     you disabled when the Full Load or Start CDC dialog warned)
     ([§4.4](04-cdc-and-dsql-constraints.md#44-how-the-sink-handles-dsqls-constraints-in-the-data-path)).
     A trigger that exists while CDC writes does again what the copied rows already hold.
     Also create the functions and procedures the application calls (a routine any time
     before its callers, a trigger's function before its trigger). **Check Aurora DSQL**
     works as in step 4 of Full Load only above.
   - **Set the session time zone.** When Evaluation reported `SOURCE_TIME_ZONE`, *Before
     you repoint: set the session time zone* gives the statement
     (`SET TIME ZONE 'Asia/Seoul'`) the application runs on every new Aurora DSQL
     connection; when Evaluation could not tell the zone, it says to run `SET TIME ZONE`
     with the zone the application's sessions use and, where the conversion wrote a clock
     default as `(now() AT TIME ZONE 'UTC')`, how to change it to that zone on Aurora DSQL
     (`ALTER TABLE … ALTER COLUMN … SET DEFAULT`, which keeps the loaded rows).
6. **Tear the CDC pipeline down LAST** — click **Start over (top right)** → *Delete all
   CDC infrastructure*. It ends replication, stops MSK / MSK Connect / NAT cost, and
   clears the old stack (a future fresh Full Load or CDC needs it removed before it can
   deploy).

### Rollback anchor

Decide your rollback rule *before* you cut over. Until you've signed off on DSQL, keep the
source **frozen (read-only), not dropped**. Before you repoint, rollback is trivial — the
source is untouched and still authoritative. After the application writes to DSQL, those
new rows live **only** on DSQL (this tool replicates the source → DSQL, **not** the
reverse), so rolling back then means reconciling them yourself first. Turn on
point-in-time recovery for the Aurora DSQL cluster before you repoint (it is off by
default, and its recovery window starts when you turn it on), or back the cluster up with
AWS Backup: a restore creates a new cluster with a new endpoint, so it undoes a bad change
on Aurora DSQL, but it does not take you back to the source.

---

## 10.4 Principles the tool follows (so you can trust the verdicts)

- **Source is read-only.** The tool never writes your source's data; beyond reads it runs
  only what CDC needs ([§1.1](01-setup.md#11-prerequisites)): on MySQL, the
  `FLUSH BINARY LOGS` a Full load + CDC run issues when the source does not run
  `gtid_mode=ON`; on PostgreSQL, the replication slot and publication it creates for CDC
  and drops at teardown (adding a table selected after the Full Load to that
  publication), and `REPLICA IDENTITY FULL` on a table whose CDC key changed.
- **Loud over silent.** It refuses to corrupt data quietly — a value it can't represent
  stops the table visibly; an incomplete load is never reported as success.
- **Idempotent and resumable.** Re-running a Full Load batch or replaying CDC never
  creates duplicates, and an interrupted load resumes only the unfinished work (**Retry
  unfinished tables**). A fresh copy is a **Drop & reload**: a re-run's default *Append*
  only adds the missing rows.
- **Sound validation.** A "match" is reported only when the evidence (counts, checksums,
  PK sets) supports it.
- **Credentials stay in memory.** Never written to disk, logs, reports, or job state.
- **AI is advisory only.** Optional Bedrock suggestions are review-only and never touch
  the data path.

---

## 10.5 Where to go next

- **Common questions:** [Chapter 11 — Customer FAQ](11-customer-faq.md).
- **Run a migration:** start at [Chapter 1 — Set up](01-setup.md).
- **Architecture & AWS services:** the [top-level README](../../../README.md).
- **Deploying on AWS:** [`deploy/DEPLOYMENT.md`](../../../deploy/DEPLOYMENT.md).
- **The custom DSQL sink connector:**
  [`connectors/dsql-sink/`](../../../connectors/dsql-sink).

Migrating from Aurora MySQL to Aurora DSQL is a **heterogeneous** move — a different
engine with different rules, not a version upgrade. This tool's job is to make those
differences explicit up front (Evaluation), handle them deterministically where it can
(Schema Conversion, Full Load, CDC), and prove the result (Validation) — so your cut-over
is a decision backed by evidence, not a leap of faith.
