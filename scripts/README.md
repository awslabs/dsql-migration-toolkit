# Command-line scripts — run and verify a Full Load / CDC migration

_Language: **English** | [한국어](README.ko.md)_

These helper scripts let you drive a **Full Load** and independently **verify**
the result from the command line — using the tool's own engine, without opening
the web UI. The source MySQL is accessed **read-only** — except that `run_full_load.py
--watermark-out` runs a Full load + CDC one, which issues `FLUSH BINARY LOGS` right after the
watermark unless the source runs `gtid_mode=ON` (see below).

| Script | What it does | Writes to DSQL? |
|---|---|---|
| [`run_full_load.py`](run_full_load.py) | **Runs a Full Load** for your schema/tables: keyset-streamed export from MySQL → batched idempotent load into Aurora DSQL (the tool's own bulk loader). | Yes (target only). Needs `--yes`; prints a plan otherwise. |
| [`compare_rows.py`](compare_rows.py) | **Row-count check:** do source vs target counts (and PK min/max) match, per table? | No — read-only. |
| [`cdc_consistency_check.py`](cdc_consistency_check.py) | **Zero-data-loss check:** loads the full primary-key set from both sides and names the exact PKs **missing on target** (lost rows) and **extra on target** (a source delete not yet applied). | No — read-only. |
| [`verify_conversion_on_dsql.py`](verify_conversion_on_dsql.py) | **Will my schema convert?** Converts every table in your MySQL schema and applies the generated DDL to your Aurora DSQL cluster, reporting anything the cluster rejects — before you migrate. Also sweeps a built-in matrix of MySQL types/defaults. | Creates and drops tables in a **scratch schema** on the target; touches nothing else. Source is read-only. |

The two verification scripts are **read-only on both sides**, print a per-table
report, and **exit `0` only when everything matches / is consistent** (non-zero
otherwise) — so you can gate a shell script on them.

> These are optional, standalone utilities — the migration tool's own
> **Validation** step (Chapter 5 of the manual) is the authoritative go/no-go and
> also runs checksums + full reconciliation. These scripts are a convenient way to
> spot-check from the command line.

---

## 1. Prerequisites

- **Python 3.10+** and this repo's dependencies. From the repo root:
  ```bash
  python -m venv .venv && .venv/bin/pip install -e .
  ```
- **Connection settings via environment / `.env`** (a git-ignored `.env` file in the
  repo root, one `KEY=value` per line). Both scripts read:

  | Variable | For | Notes |
  |---|---|---|
  | `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD` | source **MySQL** | read-only connection (plus `RELOAD` for `--watermark-out` unless the source runs `gtid_mode=ON`) |
  | `DB_REQUIRE_TLS` | source **MySQL** | optional: `true` refuses an unencrypted connection |
  | `TARGET_ENDPOINT` | target **Aurora DSQL** | e.g. `your-cluster-id.dsql.<region>.on.aws` |
  | `TARGET_REGION` | DSQL | optional — auto-derived from the endpoint |
  | `TARGET_DATABASE`, `TARGET_USERNAME` | DSQL | default `postgres` / `admin` |

  The DSQL side authenticates with a short-lived **IAM token** (no password); make
  sure your AWS credentials can connect to the cluster.

- **Tables need a single-column integer primary key** for the per-PK check
  (`cdc_consistency_check.py`). Row-count compare works for any table.

Load your `.env` into the shell first:
```bash
set -a; source .env; set +a
```

---

## 2. `run_full_load.py` — run a Full Load from the CLI

Loads your source tables into Aurora DSQL using the tool's own bulk loader.
**Plan first (no writes), then re-run with `--yes`.**

```bash
# 1) Plan — see what WOULD load (introspects the source read-only; no writes)
.venv/bin/python scripts/run_full_load.py --schema sales --tables orders customers

# 2) Load those tables (idempotent; target tables must already exist)
.venv/bin/python scripts/run_full_load.py --schema sales --tables orders customers --yes

# Fresh load of ALL tables in the schema (DROP+recreate target) + save a watermark
.venv/bin/python scripts/run_full_load.py --schema sales --clean --yes \
    --watermark-out sales_watermark.json
```

- `--schema` (required): the source MySQL database to load from.
- `--tables …` (optional): specific tables; **omit to load every table** in the schema.
- **Default mode is idempotent** (`INSERT ... ON CONFLICT DO NOTHING`) — safe to
  re-run, never duplicates. The target tables must exist first (create them via the
  tool's Schema Conversion step, or use `--clean`).
- `--clean`: DROP + recreate each target table from the converted DDL before
  loading (DSQL has no TRUNCATE). **⚠️ DESTRUCTIVE** — discards existing target
  data for those tables; use for a fresh load.
- `--watermark-out <file>`: save the captured binlog/GTID watermark, so CDC can
  later start gaplessly from exactly that point. This makes the run a **Full load + CDC**
  one: unless the source runs `gtid_mode=ON` it issues `FLUSH BINARY LOGS` right after
  recording the watermark (needs `RELOAD`; the binlog moves to a new file), so the
  position covers no transaction still committing; it stops before reading any table on
  Aurora MySQL with enhanced binlog without `gtid_mode=ON`, or while an XA transaction
  stays prepared; and a large table may be read by several reader shards, which only
  CDC's replay from the watermark makes consistent (manual §3.5).

Memory stays bounded to one page per table regardless of table size (keyset
streaming), so it is safe for very large tables. Exit `0` when every
table loaded; non-zero if any table failed or a row was quarantined (permanently
rejected, e.g. a value over DSQL's ~1 MiB per-value limit).

After loading, verify with the read-only checks below.

---

## 3. `compare_rows.py` — quick row-count check

Point it at **your own tables** with `-t schema.table` (repeatable). A table name
without a schema defaults to the `cdc_demo` schema, so always qualify it.

```bash
# One or more tables
.venv/bin/python scripts/compare_rows.py -t sales.orders -t sales.customers

# Re-check every 10s until they match (useful while CDC catches up); Ctrl-C to stop
.venv/bin/python scripts/compare_rows.py -t sales.orders --watch 10
```

For each table it prints `SOURCE` vs `TARGET` counts and `MATCH` / `DIFFER (Δ=…)`,
plus the PK min..max range on a mismatch. `COUNT MATCH, PK RANGE DIFFERS` means the
counts agree but the PK range does not: writes may still be running, or the source and
target sort the key differently (a text key sorts by the source's collation there and
by C collation on Aurora DSQL), so the range can differ for good. Once writes stop, run
`cdc_consistency_check.py` for a key-by-key answer. Exit `0` = all match.

**When to use:** right after Full Load (expect counts equal), or during CDC to
watch the target converge.

---

## 4. `cdc_consistency_check.py` — zero-data-loss reconciliation

Stronger than counts: it compares the **full set of primary keys** on both sides.

```bash
# Check specific tables (unqualified names + --schema)
.venv/bin/python scripts/cdc_consistency_check.py --schema sales --tables orders customers payments

# Machine-readable output
.venv/bin/python scripts/cdc_consistency_check.py --schema sales --tables orders --json
```

> **Defaults are the tool's internal sample schema** (`customers_sample_new`, 11
> tables). Always pass `--schema` + `--tables` for **your** database, or set
> `CDC_WORKLOAD_SCHEMA` for the schema.

Per table it reports `source_count` / `target_count`, **`missing_on_target`**
(rows that did not arrive) and **`extra_on_target`** (a source delete not yet
replicated), with sample PKs. The verdict is **`ZERO DATA LOSS`** only when every
table has `missing == 0` and `extra == 0`.

**When to use:** after the source has stopped changing and CDC has drained — the
pre-cut-over proof that nothing was lost.

### Optional: op-log cross-check
If you drive changes with a script that records an op-log (JSONL of
`{ts, op, table, pk}`), pass `--op-log <file>` to pin any lost INSERT / stale
DELETE to the exact operations, independent of the count comparison.

---

## 5. A typical flow

```bash
set -a; source .env; set +a

# Full Load (plan first, then run) — fresh load of the whole schema
# plan
.venv/bin/python scripts/run_full_load.py --schema sales --clean
# run
.venv/bin/python scripts/run_full_load.py --schema sales --clean --yes

# After Full Load: counts should match
.venv/bin/python scripts/compare_rows.py -t sales.orders -t sales.customers

# During CDC: watch the target catch up
.venv/bin/python scripts/compare_rows.py -t sales.orders --watch 10

# Before cut-over (source frozen, CDC drained): prove zero data loss
.venv/bin/python scripts/cdc_consistency_check.py --schema sales --tables orders customers payments
```

These scripts cover a CLI-driven Full Load and read-only verification; for
checksums, full reconciliation, and drift attribution use the tool's built-in
**Validation** step (Chapter 5 of the manual).

The end-to-end test harness `run_pg_cdc_e2e.py` (a PostgreSQL source with CDC) does
not stop at `--timeout`: it logs once that the Full Load is still running and waits
for it to end; press Ctrl-C to stop the harness.
