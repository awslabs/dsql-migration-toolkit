# Custom DSQL Sink Connector

> **STATUS: implemented + offline unit-tested + plugin jar builds.**
> The connector logic is complete and verified at the unit/build level
> (`mvn test` → the offline unit tests pass; `mvn package` → shaded MSK Connect plugin jar).
> Before a production deploy, validate the runtime characteristics on a live
> MSK Connect + Aurora DSQL environment: IAM token rotation, OCC `40001`
> throughput under contention, ≤3,000-row batching / 1-hour reconnect, and
> effectively-once delivery, deploying to an account via `deploy/cdc-stack`.

## Why a custom connector (and why Java)

A stock managed JDBC sink cannot authenticate with DSQL's short-lived IAM tokens
and has no DSQL-specific handling of OCC conflicts (`SQLSTATE 40001`) or of a row
DSQL rejects (this connector sends it to the DLQ while the rest of its chunk still
lands). This connector applies Debezium change events to Aurora DSQL while
handling DSQL's constraints directly:

- **IAM short-lived tokens (~15 min)** — auto-refresh + reconnect before the
  1-hour connection timeout (`DsqlIamTokenProvider`).
- **OCC `40001`** — the conflicting **transaction** (one chunk of ≤3,000
  changes, or one row in the record-by-record fallback) is re-run with
  exponential backoff + full jitter (`OccRetry`), mirroring the Python
  `core/occ.py` policy. Each re-run starts on a clean transaction: what the
  failed attempt wrote is rolled back first, because Aurora DSQL can report
  `40001` while a statement runs (`OC001`: a schema change elsewhere on the
  cluster, such as an asynchronous index build finishing), not only at commit.
  At most once per offset commit, and only when there were any, the task logs
  how many transactions Aurora DSQL asked it to retry since the last one, by
  SQLSTATE (`40001`, `XX000`; counts only).
- **Server unavailable `XX000`** — Aurora DSQL's temporary service condition is
  retried exactly like a `40001` (`OccRetry.retriesInProcess`: the same
  `occ.max.retries` budget, the failed attempt rolled back first, backoff +
  jitter, the same session). If it outlasts the budget, the task drops its
  connection and throws a `RetriableException`, so Kafka Connect redelivers the
  batch: it is never dead-lettered. A COMMIT that fails with `XX000` may have
  committed; the PK-keyed upsert/delete re-run is idempotent per key, though a
  secondary `UNIQUE` index can reject (`23505`) an image the landed chunk already
  replaced: on a table that is not re-keyed that image is skipped when a later
  change of the same row in the batch replaces it; otherwise it is held like
  any unique conflict (below) and, unless the look-ahead finds that later
  change, dead-lettered after the wait, as the landed chunk already replaced it.
  The exception Connect logs on a redelivery carries the SQLSTATE and
  exception classes only (pgjdbc renders a failed batch entry with its bound
  values).
- **Unique conflict `23505` (plugin v53)** — Debezium replicates an `UPDATE` of
  the primary key as a delete of the old key and an insert of the new key; the
  two are keyed differently, so they can land on different partitions and apply
  in either order, and Aurora DSQL checks a unique index at once (only foreign
  keys can be deferred). So an insert or update a unique index besides the
  primary key rejects is not dead-lettered at once: on a table that is not
  re-keyed it is skipped when a later change of the same row on the same
  partition in the batch replaces it entirely (a plain delete, or an upsert of
  the same column set: a PostgreSQL image missing an unchanged TOASTed value
  never replaces a full one), and otherwise its partition is held — the task writes
  nothing at or after it on that partition (the tail is fetched again); on a
  table that is not re-keyed it first reads the partition's next batch without
  applying it, and a later change of the same row there that replaces it the
  same way makes it moot (a primary-key change and its reversal, or an older
  image replayed after a restart): the hold ends and the change is skipped;
  otherwise — and at once for a move or a re-keyed table, which never skips — it
  asks Connect to rewind the partition to it (`SinkTaskContext.offset`) and pause it,
  caps the committed offset at it (`preCommit`), and tries it alone at the end of
  each put (500 ms, doubling to 10 s, with `context.timeout` bounding an idle
  poll) while every other partition keeps applying. A skip is not remembered,
  for an insert and an update alike: a change skipped in its put is not held
  or dead-lettered and never holds the committed offset back, and Connect's
  redelivery of its put runs it again with the rest of the batch — skipped
  again while it still conflicts, or written once its conflict has cleared,
  its replacement then applied over it. In Connect's redelivery of a put that
  made a hold, the skipped change's replacement can sit in that hold's tail
  (skipped unparsed): it is looked for there too, so the redelivery skips the
  change again instead of dead-lettering it. A hold ends when its change
  applies, is dead-lettered, or is replaced (look-ahead); the partition is
  rewound past it and resumed only when the put returns normally, so Connect's
  redelivery of a put that threw never writes the partition's later records
  ahead of the held change, and the committed offset never passes it. A
  transient failure while trying a held change (a dropped connection, or an
  `XX000` / `40001` past its retries) does not fail the put: the hold stays,
  every hold's next try waits 500 ms, doubling to 10 s while the tries keep
  failing, and the task logs a WARN that starts like Connect's retry line
  (`DSQL apply failed (transient sqlstate=…)`), at most once a minute while
  they do. While it waits, the held change counts as `ReplicationLagMs` on
  its table (when held, on each failed try and at each offset commit; no op is
  counted until it applies). A conflict that outlasts 5 minutes — from its first
  rejection or from the task's last transient failure, whichever is later, so an
  Aurora DSQL outage this task sees does not use up the wait (one that only
  another sink task sees, such as the task carrying the freeing change, does not
  restart it) — is dead-lettered with its real reason (a value the
  target already holds, a freeing change further behind, or a replayed older
  image whose newer image is more than one batch behind on its own partition).
  The 5 minutes apply per held change: conflicts on one partition are waited out
  one after another, so K of them delay it by about K × 5 minutes. A rebalance
  drops the hold after its capped commit, and the partition's next owner reads the
  change again. Known limit (documented, not fixed; v52 dead-lettered both
  changes at once): a skipped change leaves its row's values on the target
  until its replacement applies, so a change of another row that needs a value
  the skipped change would have freed waits for that replacement, and is
  dead-lettered after its 5 minutes when the replacement sits in its held tail
  (between the two on one partition: a unique value passed along several rows)
  or itself waits for a value the waiting change's row holds (a cycle across
  partitions: both are dead-lettered). Never silent: the dead letter is in the
  DLQ, whose cut-over gate holds the table until a CHECKSUM, the commit never
  passes it before it is dead-lettered, and a reload of the table repairs it.
  Not held: deletes, `delete.enabled=false`,
  and the composite-key cause of a re-keyed table (an `UPDATE` of its leading
  key column whose old key is unknown). The cool-down is never armed by it.
  Plugin v52 and earlier dead-letter the change at once.
- **A failed parameter describe** — each statement's parameters are described
  (`getParameterMetaData`) so values bind by their target type. A `40001` or
  `XX000` there is retried like any other; any other failure falls back to plain
  binding. Inside an already-open transaction (a re-keyed table's move, whose
  upsert follows its delete, or any statement group after a chunk's first) the
  failed describe aborts the transaction and the execute fails only with
  `25P02`, so the dead letter carries the describe's own SQLSTATE instead (in
  practice `42703`, a column the target lacks): the row gets its drift
  classification and arms the table's cool-down.
- **`inet` values held as text (plugin v60)** — Full Load writes an `inet` column into
  a `text` column with PostgreSQL's cast, which spells a host with its netmask
  (`192.0.2.1/32`); Debezium sends it without one, so with such a primary key an
  update inserted a second row and a delete removed none. The CDC stack's PostgreSQL
  source sends the source type of `inet` columns (`datatype.propagate.source.type`,
  a parameter of the row schema; the key's columns are looked up there; since plugin v62
  also of `hstore`, `bit` and `char(n)` columns), and the
  sink adds the `/32` or `/128`. An `inet` column stores the same value either way.
  The type of a domain over `inet` comes from this project's
  [source value converter](../source-converters/README.md) (plugin v63). An event without the
  parameter (infrastructure deployed before v60) binds exactly as before.
- **Binding by the column's type (plugin v61; network addresses since v58)** — Debezium
  sends every source character column as a plain string, and Schema Conversion lets the
  operator give such a column another type on Aurora DSQL (`uuid`, `jsonb`, a date, a
  number). PostgreSQL's `inet`, `cidr`, `macaddr` and `macaddr8` values arrive as strings
  too. The driver binds a string as `varchar`, which Aurora DSQL rejects for any column but
  a `text`, `varchar` or `char` one (`42804` on an insert or update, `42883` on a delete's
  key compare). Before any write, the task reads the table's column types (the same bounded
  `information_schema.columns` read per table, cached 10 minutes, that the value-fit guard
  uses; for a delete's table too, so no read runs inside a write transaction) and binds a
  string for any other column untyped (`setObject(i, s, Types.OTHER)`), so Aurora DSQL
  parses it as the column's type, the way Full Load's text reaches it.
  The other way round, a key of another type held in a `text`, `varchar` or `char` column
  (a `TIME` or an integer key) takes inserts, whose value Aurora DSQL casts, but not a
  delete's compare: the delete sends the key's text (`DebeziumTypeConverter.keyText`), the
  one Full Load stores. A `time with time zone` or an interval in words keeps its own type,
  because its text is not certain.
  A table whose column types cannot be read binds each value by its own type. A `42804` or
  `42883` drops the table's cached types, as a missing column, table or schema does, so a
  column whose type changed after the read (an `ADD COLUMN` applied while CDC runs, or a
  recreated table) is read again on the next batch.
- **Text for a `numeric` column (plugin v61)** — sent untyped, text with more decimal places
  than the column keeps would be rounded with no error, so the value-fit guard judges the
  number the text spells and dead-letters the row, naming the column, as Full Load refuses it.
- **Values Full Load writes as another text (plugin v61)** — in a `text`, `varchar` or `char`
  column, a value is written as the text Full Load writes, and a key is looked up by it. A MySQL
  `TIMESTAMP` is `2024-01-02 03:04:05`, without the `+00` that Aurora DSQL would add, and a MySQL
  `BIT(1)` is `0` or `1`, not `false` or `true`. A PostgreSQL `geometry` or `geography` value is
  PostGIS's own text (upper-case hex). In a `bytea` column it stays bytes, as a MySQL spatial
  value does.
- **Unchanged large values (PostgreSQL; arrays and `hstore` since plugin v61)** — an `UPDATE`
  that leaves a large value unchanged reaches the sink with Debezium's placeholder in its
  place. Such a column is left out of the upsert, so Aurora DSQL keeps its value: text, JSON
  and `bytea`; `text[]`, `varchar[]`, `json[]`, `jsonb[]`, `uuid[]`, `integer[]`, `bigint[]`
  and `date[]`; and `hstore`. For any other array and for PostGIS values Debezium sends NULL,
  which the sink cannot tell from an `UPDATE` to NULL. An `UPDATE` of the primary key inserts a
  new row, where a column that is left out is NULL; the source connector looks up all of these
  again first, except `bytea` and `uuid[]`. Since plugin v63 it also looks up every array that it
  sends as text (see below). Debezium 2.7.4 cannot look a row up by a primary key with a
  `timestamp`, `date`, `time` or `bit` column, a `numeric` without a precision, or a column whose
  name or type name needs quotes or a schema, so in such a table every one of these columns is
  left out.
- **PostgreSQL column names outside ASCII (plugin v62)** — Debezium 2.7.4 makes one character of
  each UTF-8 byte of a column name in a change (`é` arrives as `U+FFC3 U+FFA9`). The task puts
  the name together again. Before v62 every insert and update of such a table was refused
  (`42703`). A key column with such a name is missing from the record key, which the sink cannot
  repair, so the prerequisite check blocks that table.
- **A failure of the PostgreSQL driver (plugin v62)** — an unchecked exception of the driver
  (while a statement runs, in a rollback, or in `Connection.isValid`) says that the
  connection's state is unknown, so the task drops the connection and runs the work once more
  on a new one. A chunk that fails again is applied row by row, and a row that fails again is
  dead-lettered with SQLSTATE `HY000` and the exception's class. Before v62 such an exception
  ended the task, and the task ended again after a restart.
- **Text for a `bytea` column (plugin v62)** — the task decodes the text by `bytea`'s input
  rules (`\x` and pairs of hexadecimal digits, or the escape form) and sends bytes
  (`ByteaText`). Text that is not valid there is dead-lettered, naming the column.
- **A MySQL binary value for a `uuid` column (plugin v62)** — a `BINARY`, `VARBINARY` or `BLOB`
  value of 16 bytes is written as the `uuid` that holds those bytes in that order, for a key and
  a delete too. A value of another length is dead-lettered, naming the column. Before v62 every
  such value was sent as `bytea` and refused (`42804`).
- **MySQL labels (plugin v62)** — Debezium sends an `ENUM` or `SET` label as the column's
  statement spells it, with a comma, a backslash and a line break escaped (`a\,b`). The task
  writes the label itself (`MySqlText`). An escape that MySQL keeps in a label (`\%`, `\_`) is not
  changed. After an `ALTER TABLE` in a session with `NO_BACKSLASH_ESCAPES` while CDC runs, a label
  with a backslash is stored changed (`C:\new` as `C:`, a line break and `ew`), or dead-lettered
  when the column's CHECK constraint refuses it, until the source connector reads the table's
  definition again. The event does not tell the two sessions apart.
- **MySQL JSON (plugin v62; MySQL's own text since v63)** — the
  [source value converter](../source-converters/README.md) sends a document in the text that MySQL
  prints, and the task adds the space after each comma and colon. The rest of this item is about an
  event without the converter: the task writes a double with
  a fraction by its shortest digits (`0.0005`, for which Debezium sends all 61 decimals of the
  double). Everything else is written as Debezium sends it, which is not MySQL's text for a
  `BINARY` or `BIT` value (`"AQI="`, in MySQL `"base64:type15:AQI="`), a date or time whose
  fraction of a second ends in a zero (`"03:04:05"`, in MySQL `"03:04:05.000000"`), a whole
  double (`10000000` and `100000000000000000000`, in MySQL `10000000.0` and `1e20`) and an
  escaped control character (`\u001F`, in MySQL `\u001f`). A document can also hold a
  `DECIMAL`, which looks the same and must not change. So a double below 0.001 is rewritten only
  when it has more than 30 decimals, as nearly all have, and one from 10,000,000 up only when it
  has 16 or more: a double from about 137 billion (2^37) up has fewer and keeps all its digits,
  as do some smaller ones. Of the `DECIMAL` values with 16 decimals, fewer than one in 10^11 has
  the digits of a double and is rewritten too.
- **Other values in Full Load's form (plugin v62)** — a float for a `numeric` column is its
  shortest decimal (`123456.7`), and a boolean or a one-bit value for a `numeric`, `real` or
  `double precision` column is `1` or `0`. From PostgreSQL, a `bit(n)` for an integer column is
  the number its bits mean; and in a `text`, `varchar` or `char` column an `hstore` is its own
  text (`"a"=>"1"`, `HstoreText`), a `bit(1)` is `0` or `1`, and a `char(n)` has no padding in
  `text` and `varchar`. The last three need the source type that the CDC stack sends since v62, and
  since v63 also for a domain over `hstore`, `bit(1)` or `char(n)`: without it they are written as
  Debezium sends them. For an array of text
  inside an array, Debezium sends the name of a Java object (`[Ljava.lang.String;@23355756`), so an
  array whose elements all look like that is dead-lettered.
- **PostgreSQL values in their own text (plugin v63)** — for a `bit varying`, an array, `money` and a
  `numeric` without a precision that a `text`, `varchar` or `char` column holds, the
  [source value converter](../source-converters/README.md) sends what Debezium's own form drops: the
  length of the bit string (`B'010'`, not `10`), PostgreSQL's text of the array (`{1,2}`, not
  `[1, 2]`), the sign and the commas of `money` (`$1,234.50`), and the zeros at the end of the number
  (`1.50`), `NaN` and the infinities. The task writes them as Full Load does. A key is looked up by
  the same text, so an `UPDATE` of `1.5` to `1.50` changes the key there. An empty bit string for an
  integer column is dead-lettered; before v63 it ended the task. Debezium's own forms are read as
  before.
- **A PostgreSQL `interval` for a `time` column (plugin v63)** — an interval from 00:00:00 to 24:00:00
  is written as that time. Any other one, such as `1 day` or `-1 hour`, is dead-lettered, as Full Load
  quarantines it. Before v63 every interval was dead-lettered there.
- **A key that its column rounds (plugin v63)** — Aurora DSQL rounds a value when it inserts a row,
  and never when it compares one. So the task rounds the key of a delete as the insert does
  (`ValueFit.stored`): a date and time for a `date`, a time or timestamp with fewer digits of the
  second, a number for a `real`, and a float for a `numeric(p,s)`. A number out of a `real`'s range
  is refused (`22003`). Two source rows can then have one stored key. The task remembers which source
  row wrote each stored key last, and skips a delete of a row that another source row has written
  since. It keeps 1,000,000 such keys in memory (about 100 bytes each), for all such tables of the
  task together. With more keys than that, an `UPDATE` that moves rows onto each other's keys can lose
  rows, so validate the tables after it. Such a table needs a topic with one partition. A `numeric`
  key without a precision is not rounded: a delete whose key has more than 6 decimals finds no row.
- **Reading those keys back after a start (plugin v63)** — after a start or a rebalance, the task
  reads the table's earlier changes again, up to 3,000,000 of them, at the first delete, change of a
  key, or key that its column rounds. It writes and reports nothing of them. Meanwhile the table's new
  changes wait, and the task commits no offset for any of its tables. The log has one INFO line at the
  start (`its key can keep less than the source's`) and one at the end (`is read back to offset`). A
  change does not say how many digits of a second the source keeps, so a key column that keeps fewer
  than six counts as one that rounds. The exception is a timestamp of at most three digits in a column
  that keeps three or more.
- **Verified TLS (plugin v61)** — the connection to Aurora DSQL verifies the cluster's
  certificate and host name (`sslmode=verify-full`) against the Java runtime's trust store.
- **The column a `22001` / `22003` refused (plugin v59)** — Aurora DSQL's
  "numeric field overflow", "integer out of range" and "value too long for type
  character varying(n)" name no column (and report only the first of several).
  The dead letter of such a row now names each column that cannot hold its
  value (the first six, as many as the banner shows, which also keeps ` | pk:`
  inside the 2,000 characters the control plane keeps), right after the server's
  message and before ` | pk:`, in the Full Load's note format
  (`[column: "amount" numeric(18,6)]`), which the CDC step's schema-drift
  banner lists. `ValueRange` is a port of `core/value_range.py`;
  both evaluate the same verdict table (`value_range_contract.tsv`, kept
  byte-identical in `src/test/resources/` and `tests/fixtures/`). The column
  types come from one `information_schema.columns` read per table, run only on
  this dead-letter path after the row's rollback and cached 30 s, so a table
  recreated wider is not named with its old type (60 s after a failed read);
  it is tried once and fails open (no note, the row is
  dead-lettered as before). A delete and any other SQLSTATE get no note. Since
  plugin v60 every column is judged for either SQLSTATE, so a row with a number out
  of range and a string too long names both, and a column whose name holds a `|` is
  left out without costing the others their note (v59 judged only the kind the
  SQLSTATE is about, and wrote no note at all for such a name).
- **Names over 63 bytes (plugin v60)** — Aurora DSQL stores a database, table or
  column name over 63 bytes cut to 63 (on a character boundary). It cuts one written
  in a statement the same way, but pgjdbc sends a bound name whole, so the sink's
  catalog reads found nothing for such a table or column and its values went
  unchecked. Every catalog lookup (the value-fit guard, the untyped bind, the
  source-key index and the dead-letter note) now uses the stored form
  (`ValueRange.storedName`); the statements it writes keep the full names.
- **≤ 3,000 rows / transaction** — small idempotent batches (`Batches` +
  `DsqlSinkTask`).
- **PK-keyed idempotent upsert/delete** — `INSERT ... ON CONFLICT (pk) DO
  UPDATE` for Debezium `c/r/u`, `DELETE` for `d` (`DsqlDialect`). A tombstone
  is skipped: the `d` before it already applied the source DELETE.

**Java is a consequence of the runtime, not a preference.** The CDC runtime is
managed **MSK Connect** = managed **Apache Kafka Connect**, whose connector
plugins are JVM (`SinkConnector`/`SinkTask`) classes packaged as JVM jars. There
is no Python connector plugin on this runtime, so choosing the managed Kafka
Connect runtime dictates a JVM/Java connector. The token-generation, OCC-retry,
and DSQL-dialect logic is
therefore mirrored from the Python `core/` into this Java subproject — a small,
bounded cross-language duplication that is the price of the managed runtime.

## Relationship to the Python control plane

The Python tool (control plane) builds this connector's config
(`CdcPipelineOrchestrator.build_sink_config`), gives the source connector the start
position from the Full Load watermark (gapless), monitors status, and surfaces DLQ/task
errors — it does **not** run this connector in-process. This connector is the
**data plane**, run by managed MSK Connect.

## File map

| File | Purpose |
|---|---|
| `pom.xml` | Maven build; Kafka Connect (provided) + PostgreSQL JDBC + AWS SDK v2 `dsql` + JUnit 5; shaded uber-jar for the MSK Connect custom plugin |
| `DsqlSinkConnector.java` | `SinkConnector` entrypoint; creates the CDC topics (`TopicPrep.java`), then distributes config to tasks |
| `TopicPrep.java` | Creates the per-table topics and the DLQ topic that are missing (`prepare.topics*` settings; absent = nothing). `prepare.topics.config.<name>` is a Kafka setting of these topics, such as `retention.ms`. `connectors/source-converters` holds the same file |
| `DsqlSinkConnectorConfig.java` | Connector config: `dsql.cluster.endpoint`/`dsql.region`/`dsql.database`/`dsql.username`/`delete.enabled`/`batch.size`/`occ.*`/`metrics.*`/`target.key.columns` (re-keyed tables keyed on the source primary key, with the composite key the sink writes each by — the cdc-stack `SinkKeyColumns` parameter; absent = none) |
| `DsqlSinkTask.java` | `SinkTask`: parse → batch (≤3,000) → OCC/`XX000`-retried upsert/delete → commit; IAM-token reconnect; a unique conflict (`23505`) held on its partition, for up to 5 min per held change (restarted after a transient failure of that task), until the earlier change that frees the value applies, released only when a put returns normally and counted as its table's lag meanwhile; failures re-thrown for the Connect DLQ |
| `DebeziumEvents.java` | Maps a Debezium envelope `SinkRecord` to a `ChangeEvent` (record key = PK; `c/r/u`→upsert, `d`→delete; the target table is `source` db/schema + table, read back at its first '.', so a table name may hold a '.' but a change whose database or schema name holds one, or that has no `source.table`, is dead-lettered). A table listed in `target.key.columns` whose record is keyed on the SOURCE primary key is written by its composite key instead: an `UPDATE` of a composite-key column becomes delete-old + insert-new in one transaction, and a delete uses the exact composite key of its before-image (or the source key once its unique index is valid). `DsqlSinkTask` skips every tombstone before parsing |
| `ChangeEvent.java` | Parsed change event (table, delete flag, columns/values, pk columns/values) |
| `ValueFit.java` | The pre-write value-fit guard (a value its Aurora DSQL column would silently change, such as a number other than 0/1 for a boolean, a decimal or fraction the column would round, or a MySQL `TIME` or PostgreSQL `interval` outside 00:00:00 to 24:00:00 for a `time`, is dead-lettered before any write) and the per-table column-type cache it shares with binding: a column that is neither a number, a boolean nor a time is never refused, and a string binds untyped for every column but a character one (`Kind.CHARACTER`). `stored` gives a key as its column rounds it |
| `ValueRange.java` | Which columns of a row refused with `22001` / `22003` cannot hold their value (mirrors `core/value_range.py`), the catalog read it judges by, and the dead-letter note naming them |
| `DsqlDialect.java` | Pure DSQL SQL builders: identifier quoting, `INSERT ... ON CONFLICT` upsert, `DELETE` |
| `Batches.java` | Partitions events into ≤`batch.size` chunks (rows weighted: a move counts 2) |
| `SourceKeyIndex.java` | Per-task cache of whether a re-keyed table's unique index on its source key is valid (one `pg_index` read per table; 10 min when valid, 60 s otherwise), so a delete is keyed on the source key only when that is a single-row lookup |
| `OccRetry.java` | Re-runs a transaction (a chunk, or one row) that failed with a `40001` conflict or Aurora DSQL's `XX000` server unavailable, with backoff + jitter (mirrors `core/occ.py`), rolling back the failed attempt first (the step between attempts receives the retried error, which the task counts by SQLSTATE); injectable sleeper/jitter for tests |
| `DsqlIamTokenProvider.java` | DSQL IAM token cache + refresh policy (mirrors `core/target_connection.py`); injectable token source + clock for tests |
| `AwsDsqlTokenSource.java` | The only class touching the AWS SDK: `DsqlUtilities` admin/non-admin token generation |
| `src/test/java/...` | JUnit 5 tests: dialect SQL, OCC retry (incl. a `40001` or `XX000` raised while a statement runs or at COMMIT, against a double with PostgreSQL's aborted-transaction semantics; a COMMIT that landed re-runs to the same rows for every write shape), the unique-conflict hold (`DsqlSinkUniqueHoldTest`: a primary-key change across partitions, per-key order, a genuine conflict's dead letter, redelivery, rebalance; `DsqlSinkHoldRedeliveryTest`: a put that ends a hold and then fails, redelivered and crashed under `ConnectSinkLoop`, a model of Kafka Connect 3.7's `WorkerSinkTask` loop, and a skipped change that such a redelivery runs again — skipped again, or written once its conflict has cleared — and never dead-letters; `DsqlSinkHoldBudgetAndLagTest`: an outage longer than the wait, a held change's tries backing off and logged while Aurora DSQL does not answer, the held change's lag; `DsqlSinkSupersededSkipTest`: the skip of a replaced change, in the batch or one poll further, and its known limit, another row's change it strands dead-lettered after its wait), the retry summary (`DsqlSinkRetrySummaryTest`), a failed describe inside a move (`MoveDescribeCauseTest`), a string for a network-address column bound untyped on every write path (`DsqlSinkNetworkTypeBindTest`), a column whose type was changed in Schema Conversion (`DsqlSinkEditedTypeBindTest`), an `inet` value and key spelled as Full Load does (`DebeziumEventsInetTest`), a key that its column rounds (`DsqlSinkRoundedKeyTest`), the value-range rules against the shared verdict table (`ValueRangeTest`) and the column a `22001` / `22003` dead letter names (`DsqlSinkUnfitColumnNoteTest`), batch partition, Debezium parse, token refresh |

## Build and test

```bash
# Requires JDK 17+ and Maven.
# runs the offline unit tests (no AWS/DSQL needed)
mvn -B -ntp test
# produces target/dsql-sink-connector-*.jar (shaded)
mvn -B -ntp package
```

The shaded jar is the MSK Connect custom plugin artifact (uploaded to S3 by
`deploy/cdc-stack`).

## What the offline tests cover (and what they don't)

Covered without AWS/DSQL: DSQL dialect SQL generation (upsert/delete), OCC
`40001` / `XX000` transaction-retry policy (each attempt rolled back before the next),
≤3,000-row batch partitioning, Debezium envelope → upsert/delete parsing,
the unique-conflict hold through Connect's own redelivery, rebalance and a crash
(modelled, not a real worker), and the IAM-token refresh trigger.

**Not** covered here (requires live MSK Connect + Aurora DSQL validation):
real IAM token rotation across >15 min / >1 h inside an MSK Connect
worker, OCC throughput/conflict rate under target parallelism, and
at-least-once + idempotent → effectively-once convergence under a real change
stream. Tune `batch.size` / `tasks.max` / partition count / key distribution
from the spike results before production deploy.

## Per-record apply logging (debug only — NOT implemented)

> **Status: design note, intentionally not built.** The sink does **not** log
> per-record applies today. Besides `reportOrThrow`'s DLQ/dropped-record lines
> (WARN/ERROR), the only lines that name one change are a unique-index hold's:
> INFO when it starts and when it ends or its partition is revoked, WARN when
> one outlasts its wait or a try of it fails transiently. Its other lines are per
> table or per task, for example a table's drift cool-down starting and ending
> (INFO), a failed read of a table's Aurora DSQL column types or unique indexes
> (WARN), a failed rollback or metrics emit (WARN) and, at most once per offset
> commit, how many transactions Aurora DSQL asked it to retry (INFO). None of
> these carries a row value. This section is the recipe for adding it *when a specific CDC
> data-consistency bug needs row-level tracing on the target side* — so it can be
> turned on deliberately rather than carried as always-on overhead. Until then,
> use the Python-side row-consistency tools, which need no connector change:
> `scripts/cdc_consistency_check.py` (source↔DSQL reconciliation + the exact PKs
> missing on the target), Step 4 Validation's row-level diff
> (`DSQL_MIGRATOR_VALIDATE_ROW_DIFF_SAMPLE_SIZE`), and the Full Load data-path
> trace (`DSQL_MIGRATOR_LOG_LEVEL=DEBUG`).

**Why a connector-config gate, not a log level.** MSK Connect (managed Kafka
Connect) exposes **no** dynamic `/admin/loggers` REST endpoint, and its worker
`connect-log4j.properties` is not operator-editable, so you **cannot** raise the
sink's log4j level after deploy. The only externally controllable switch is a
**connector-config property**, toggled by editing the `DsqlSinkConnector`
`ConnectorConfiguration` block in `deploy/cdc-stack/cdc-stack.yaml` and running
`update_stack` (the same path that already sets `delete.enabled`).

**One-time change (requires a rebuild + redeploy):**

1. Add a config key in `DsqlSinkConnectorConfig.java` next to `DELETE_ENABLED`:
   ```java
   public static final String APPLY_LOG_ENABLED = "apply.log.enabled";
   // in CONFIG_DEF:
   .define(APPLY_LOG_ENABLED, Type.BOOLEAN, false, Importance.LOW,
           "Dev-only: log table+op+PK+outcome per applied record. Default false.")
   ```
2. Read it in `DsqlSinkTask.start(...)` into a `boolean applyLog` field, and emit
   the line in `executeOne(...)` (DsqlSinkTask.java:272) **after** `ps.executeUpdate()`:
   ```java
   int n = ps.executeUpdate();
   if (applyLog) {                              // INFO so it shows under MSK Connect's default level
     log.info("apply table={} op={} pk={} rows={}",
              event.table(), event.isDelete() ? "delete" : "upsert",
              event.pkValues(), n);             // PK + op + outcome ONLY
   }
   ```
3. Rebuild + redeploy the plugin: `mvn -B -ntp package` → re-zip
   `connectors/plugins/dsql-sink-plugin.zip` → bump `PLUGIN_VERSION` in
   `src/dsql_migrator/core/s3_provision.py` (MSK Connect plugins/worker-configs are
   immutable, custom-named; the version token forces a clean replacement) → deploy.

**After that one-time change, toggling needs NO rebuild** — flip the config in
`cdc-stack.yaml` and `update_stack`:
```yaml
# DsqlSinkConnector → ConnectorConfiguration (next to delete.enabled)
apply.log.enabled: "true"    # turn on for a debugging window
# ...set back to "false" and update_stack again when done
```

**Constraints to respect (Property 7 + cost):**
- Log **table + op + PK + outcome only — never `event.values()`/`event.columns()`**
  (row payload can contain PII). PK itself can be sensitive for natural keys, so
  this stays default-off and dev-gated.
- `op` is **`upsert` or `delete` only** — Debezium `c/r/u` all collapse to an
  idempotent upsert, so insert-vs-update is not distinguishable here.
- A per-record line at CDC throughput inflates the CloudWatch log group
  (`ConnectorLogGroup`) and ingestion cost; keep it on only for a short window,
  and prefer a per-`put()` summary tally if steady-state observability is wanted.
- Lines land in CloudWatch Logs (`ConnectorLogGroupName` stack output), and with
  `tasks.max > 1` they interleave across tasks — key any analysis on table+PK.
