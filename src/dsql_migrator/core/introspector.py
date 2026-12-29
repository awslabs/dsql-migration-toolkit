# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Read-only source introspection for MySQL and PostgreSQL (RDS/Aurora).

The :class:`SourceIntrospector` connects to a source database (MySQL or
PostgreSQL) via SQLAlchemy and extracts schema/object metadata into a
:class:`~dsql_migrator.core.models.SourceInventory`. It implements two
guarantees from the design:

- Read-only source (Property 1 / Requirement 1.5): a SQLAlchemy guard rejects
  any write or DDL statement before it reaches the database, so introspection
  and connection checks can never mutate the source.
- Credential confidentiality (Property 7 / Requirement 1.4 / 9.2): the password
  reaches the engine only through the caller's engine factory, at connect time, is
  never stored on this class, and is redacted from a connection test's failure
  message (the caller passes it to :meth:`SourceIntrospector.test_connection`).

The MySQL-specific enrichment (triggers, routines, AUTO_INCREMENT, collation)
runs against ``information_schema`` only when connected to a MySQL dialect; the
table/column/PK/index/FK structure is collected via dialect-agnostic SQLAlchemy
reflection.
"""

from __future__ import annotations

import logging
import re
from typing import TYPE_CHECKING, Callable, Optional, Protocol, Sequence

from sqlalchemy import create_engine, event, inspect, text
from sqlalchemy.exc import NoSuchTableError
from sqlalchemy.engine import Engine
from sqlalchemy.engine.url import URL

from dsql_migrator.config import SecretValue, SourcePassword
from dsql_migrator.core.models import (
    CheckConstraintDef,
    ColumnDef,
    ConnectionResult,
    ForeignKeyDef,
    IndexDef,
    ObjectRef,
    ObjectType,
    SourceConnectionConfig,
    SourceInventory,
    SourceType,
    TableDef,
    ViewDef,
)

if TYPE_CHECKING:
    from dsql_migrator.core.catalog_postgres import PgCatalogFacts
    from dsql_migrator.core.source_dialect import SourceDialect

MYSQL_DRIVER = "mysql+pymysql"

# Bounded TCP connect timeout (seconds) for the source MySQL engine. Without it,
# an unreachable host makes the driver's connect block for the OS default (tens
# of seconds to minutes), which hangs introspection/validation and makes the UI
# spin with no way to interrupt the blocked connect. A few seconds fails fast and
# surfaces a clear error instead. PyMySQL's connect kwarg is ``connect_timeout``.
SOURCE_CONNECT_TIMEOUT_SECONDS = 10

# Bounded per-socket read/write timeout (seconds) for a Full Load source stream.
# ``connect_timeout`` only bounds the initial TCP connect; once connected, a
# server/network stall mid-read (e.g. a large table's keyset page that never
# returns) leaves PyMySQL blocked in ``recv`` forever, so the table never
# fails OR completes and the job hangs in RUNNING. A read/write timeout makes a
# stalled read raise instead, so the table is marked FAILED and becomes
# retryable. It is NOT applied to the shared default (introspection/validation),
# whose legitimately long single queries -- exact ``COUNT(*)`` / checksums over a
# whole table -- must not be killed by a per-socket read timeout; it is opt-in
# for the Full Load keyset stream, which returns a bounded page well within it.
SOURCE_READ_TIMEOUT_SECONDS = 300

# MySQL client/server error codes that mean "this connection is gone", not "your
# query was wrong". An Aurora MySQL failover (writer promotion during a patch,
# instance replacement, or an AZ event) closes every open connection, so a Full
# Load reading a large table mid-stream sees one of these:
#   2013 CR_SERVER_LOST            -- lost connection during the query
#   2006 CR_SERVER_GONE_ERROR      -- server closed the connection before the query
#   2003 CR_CONN_HOST_ERROR        -- can't connect (endpoint still re-pointing)
#   2002 CR_CONNECTION_ERROR       -- socket-level connect failure
#   2055 CR_SERVER_LOST_EXTENDED   -- lost connection, with a system error detail
#   1053 ER_SERVER_SHUTDOWN        -- server shutting down (promotion in progress)
#   1077/1079                      -- normal/aborted shutdown in progress
#   1927 ER_CONNECTION_KILLED      -- the connection was killed (failover fencing)
# These are all recoverable by RE-READING the table from a fresh connection.
#   1040 ER_CON_COUNT_ERROR       -- too many connections (see below)
#   1203 ER_TOO_MANY_USER_CONNECTIONS
# 1040/1203 are included because they are also SELF-INFLICTED and self-clearing: a
# failover makes every reader reconnect at once, and a high table x shard fan-out can
# briefly exceed the source's max_connections. Backing off and re-reading is exactly
# the right response -- the connections drain as other readers finish.
MYSQL_TRANSIENT_ERROR_CODES = frozenset(
    {2013, 2006, 2003, 2002, 2055, 1053, 1077, 1079, 1927, 1040, 1203}
)

# Lowercase message substrings for the same conditions, as a fallback when the
# numeric code was lost (SQLAlchemy/PyMySQL wrapping, or a socket timeout raised as
# a plain OSError). Deliberately NOT generic words like "error" -- each of these is
# specific to a connection that died, never to a bad query or a data problem.
MYSQL_TRANSIENT_SIGNATURES = (
    "lost connection",
    "server has gone away",
    "server closed the connection",
    "connection was killed",
    "can't connect to mysql server",
    "broken pipe",
    "connection reset",
    "connection aborted",
    "server shutdown in progress",
    "too many connections",
    "read timed out",
    "timed out",
)

_LOGGER = logging.getLogger(__name__)


def _mysql_source_transient(exc: BaseException) -> bool:
    """True for a source-MySQL failure that a fresh connection can recover from.

    MySQL-specific classifier behind ``MySQLSourceDialect.is_transient_error``; the
    engine-dispatching public entry point is :func:`is_source_transient_error` below.

    The Full Load's source read is the one place this matters: an Aurora failover
    (or any connection drop / stall) kills the in-flight read of a large table.
    Such a table is NOT broken -- re-reading it from a new connection succeeds -- so
    it is worth an automatic retry, whereas a genuine data/schema error (a bad type,
    a missing column) would fail identically forever and must surface immediately.

    Classification, in order: the MySQL error CODE carried by the driver exception
    (checked first because it is unambiguous), then a socket timeout type, then a
    message-signature fallback for a wrapped error whose code was lost. Anything
    unrecognized is treated as NON-transient, so a real error is never retried into
    a delay loop.
    """
    import socket

    # Lazy: the source_dialect package imports this module's MySQL helpers.
    from dsql_migrator.core.source_dialect.base import error_candidates

    # A DBAPI error wrapped by SQLAlchemy keeps the driver exception on .orig.
    candidates = error_candidates(exc)
    # SQLAlchemy raises PendingRollbackError on a connection an EARLIER error invalidated;
    # it is recoverable exactly when that earlier error (its context) was. Only this type
    # looks behind itself: any other error raised while handling a drop stays non-transient.
    if type(exc).__name__ == "PendingRollbackError" and exc.__context__ is not None:
        return _mysql_source_transient(exc.__context__)

    for candidate in candidates:
        # PyMySQL raises OperationalError(code, message) -- the code is args[0].
        args = getattr(candidate, "args", ()) or ()
        if args and isinstance(args[0], int) and args[0] in MYSQL_TRANSIENT_ERROR_CODES:
            return True
        # A stalled read hits the socket read_timeout (or the OS), which surfaces as
        # a timeout rather than a MySQL error code.
        if isinstance(candidate, (socket.timeout, TimeoutError)):
            return True

    message = str(exc).lower()
    return any(sig in message for sig in MYSQL_TRANSIENT_SIGNATURES)


# Operator-facing explanation for a source connection that dropped mid-load. The
# raw driver text ("OperationalError: (2013, 'Lost connection to MySQL server
# during query')") tells the user nothing about what to do, and this case is
# EXPECTED on Aurora (failover during a multi-hour load), so it gets a concrete
# next step and an explicit safety reassurance instead. ``{engine}`` is filled with
# the source dialect's display name so a PostgreSQL migration never reads "MySQL".
SOURCE_CONNECTION_LOST_HINT_TEMPLATE = (
    "The source {engine} connection dropped mid-read. On Aurora this is usually a "
    "failover (writer promotion during patching, an instance replacement, or an AZ "
    "event) — the database itself is fine. Nothing on the source was changed (the "
    "load only reads it), and re-running is safe: the load is idempotent and "
    "resumes by primary key, so it fills only what is missing and never duplicates "
    "rows."
)

# Operator-facing explanation for a PostgreSQL read refused under ``row_security = off``
# (see ``source_dialect.postgres._PG_ROW_SECURITY_OFF``). The driver text names the table
# and the policy mechanism but not what to do, and the refusal is deliberate: without it
# the same read would have returned only the rows the policies show this user.
SOURCE_ROW_SECURITY_HINT = (
    "Row-level security is enabled on this source table and the source user is subject to "
    "its policies, so the read was refused rather than copying or comparing only the rows "
    "they show this user (the tool reads with row_security = off, as pg_dump does). Run "
    "the migration as a role that reads every row -- a superuser, a role with BYPASSRLS, "
    "or the table's owner when the table is not FORCE ROW LEVEL SECURITY -- or untick the "
    "table. Nothing on the source was changed."
)


# Codes that specifically mean the SOURCE ran out of connection slots, which needs
# different advice from a failover: fewer concurrent readers, not "wait and re-run".
_MYSQL_TOO_MANY_CONNECTIONS_CODES = frozenset({1040, 1203})

SOURCE_TOO_MANY_CONNECTIONS_HINT_TEMPLATE = (
    "The source {engine} refused a new connection because it is at its connection "
    "limit. Full Load opens one source reader per table (times the reader shards "
    "per table), so a high parallelism can exhaust a small instance's "
    "max_connections. Lower DSQL_MIGRATOR_FULL_LOAD_TABLE_PARALLELISM (and/or "
    "FULL_LOAD_READER_SHARDS), or raise the source's max_connections, then re-run — "
    "the load is idempotent and fills only what is missing."
)


def _mysql_too_many_connections(exc: BaseException) -> bool:
    """True when ``exc`` is the source MySQL refusing a connection for lack of slots.

    MySQL-specific predicate behind ``MySQLSourceDialect.is_too_many_connections``.
    """
    # Lazy: the source_dialect package imports this module's MySQL helpers.
    from dsql_migrator.core.source_dialect.base import error_candidates

    for candidate in error_candidates(exc):
        args = getattr(candidate, "args", ()) or ()
        if (
            args
            and isinstance(args[0], int)
            and args[0] in _MYSQL_TOO_MANY_CONNECTIONS_CODES
        ):
            return True
    return "too many connections" in str(exc).lower()


def is_source_transient_error(
    exc: BaseException, source_type: SourceType = SourceType.MYSQL
) -> bool:
    """True for a source failure a fresh connection can recover from, per engine.

    Dispatches to the source dialect's classifier so the recoverable shapes are the
    right ones for the engine: MySQL numeric driver codes, PostgreSQL SQLSTATE classes
    (on ``.sqlstate``). A MySQL-only classifier silently never fires for psycopg, so a
    PostgreSQL failover would go un-retried without this dispatch. Defaults to MySQL so
    existing callers are unchanged. Anything unrecognized is NON-transient.
    """
    from dsql_migrator.core.source_dialect import dialect_for

    return dialect_for(source_type).is_transient_error(exc)


def source_error_hint(
    exc: BaseException, source_type: SourceType = SourceType.MYSQL
) -> Optional[str]:
    """Return an actionable operator hint for ``exc``, or ``None`` if there is none.

    Keeps the "what happened / what to do next" phrasing next to the classifier that
    recognizes the condition, so every surface (per-table error log, activity log,
    the UI notice) explains a source failure the same way, worded for the SOURCE engine
    (the dialect's display name fills the template — a PostgreSQL migration never reads
    "MySQL"). Connection EXHAUSTION gets its own hint: it is also transient, but waiting
    is not the fix -- the operator needs to reduce reader concurrency or raise the limit.
    """
    from dsql_migrator.core.source_dialect import dialect_for

    dialect = dialect_for(source_type)
    engine = dialect.engine_display_name
    if dialect.is_row_security_refusal(exc):
        return SOURCE_ROW_SECURITY_HINT
    if dialect.is_too_many_connections(exc):
        return SOURCE_TOO_MANY_CONNECTIONS_HINT_TEMPLATE.format(engine=engine)
    if dialect.is_transient_error(exc):
        return SOURCE_CONNECTION_LOST_HINT_TEMPLATE.format(engine=engine)
    return None


# Run by the driver on every new MySQL source session, before anything else (PyMySQL's
# ``init_command``): one SET, two session pins. Applied to every source engine (connection
# test, introspection, validation, Full Load stream, CDC reads, prerequisite probes) since
# they share :func:`source_engine_kwargs`. Session values only: nothing on the source is
# written, and no privilege is needed.
#
# ``time_zone = '+00:00'``: MySQL TIMESTAMP is stored in UTC but read/rendered in the
# session's time_zone, so a non-UTC server/client default would make TIMESTAMP columns drift
# versus the target's UTC rendering -- both in the Full Load loader's reads and the
# validation checksum (which renders TIMESTAMP via DATE_FORMAT while the PG side uses AT
# TIME ZONE 'UTC'). DATETIME is a wall-clock and unaffected; this makes TIMESTAMP
# deterministic regardless of the server/client zone.
#
# ``sql_mode = 'ALLOW_INVALID_DATES'`` (G148, G154): a session otherwise inherits the
# parameter group's sql_mode, and some of its flags change what the tool READS. Under
# ANSI_QUOTES, SHOW CREATE re-prints a view's body with double-quoted identifiers (MySQL
# prints it again from the parsed view in the session's mode), which the converter -- like
# MySQL's default mode -- reads as string literals: ``"orders"."id"`` came out as
# ``'orders'.'id'``, a view returning constants, with no warning. SHOW GRANTS quotes database
# names the same way, which the listing-privilege check does not parse.
# PAD_CHAR_TO_FULL_LENGTH pads every CHAR value read (Full Load wrote the padding;
# Validation's CAST(col AS CHAR) rendered it against the target's unpadded text),
# PIPES_AS_CONCAT and NO_BACKSLASH_ESCAPES change how SQL text parses. Every statement the
# tool runs on a MySQL source -- the catalog reads and SHOW CREATE, keyset pages, checksums,
# CDC start-point and drift reads, the probes -- is written for MySQL's default parsing
# (backtick identifiers, single-quoted literals without a backslash, no ``||``, no GROUP BY);
# this mode has no parsing flag, so every read means what it was written to mean whatever
# the parameter group says. SQLAlchemy's MySQL dialect reads the session's sql_mode after
# this runs, so its own identifier quoting and escaping follow it too.
#
# The date flags do govern one read: a date the statement names. A keyset cursor or a page
# boundary is a stored key bound back, and MySQL 8.0+ refuses a date literal naming a day
# the month does not have ('2020-02-31', stored under ALLOW_INVALID_DATES) with error 1525
# unless the session allows it -- the empty mode G148 pinned failed every read of a table
# whose page ended on one (G154). ALLOW_INVALID_DATES alone lets such a cursor and a zero
# date ('0000-00-00', which NO_ZERO_DATE would refuse) bind, as stored; every other read --
# the per-column renders, the checksums, the count queries, the catalog -- was measured
# identical to the empty mode on MySQL 5.7.44, 8.0.46 and 8.4.11. It governs writes too,
# which the tool never makes.
_MYSQL_SESSION_INIT_COMMAND = "SET time_zone = '+00:00', sql_mode = 'ALLOW_INVALID_DATES'"

# How long the MySQL server waits to write more of a result to a session that has stopped
# reading it before it drops the connection (``net_write_timeout``, 60 s by default). The
# Full Load reader takes a keyset page row by row, and while Aurora DSQL is slow its batch
# queue fills and it stops reading in mid-page: past 60 s the source dropped it, and the
# table was read again from the start (a MySQL table read in parts failed). A session value
# like the pins above, set in the same SET on the engines that opt into per-socket timeouts
# (see :func:`source_engine_kwargs`); the pins themselves are unchanged.
_MYSQL_STREAM_NET_WRITE_TIMEOUT_SECONDS = 600
_MYSQL_STREAM_SESSION_INIT_COMMAND = (
    f"{_MYSQL_SESSION_INIT_COMMAND}, "
    f"net_write_timeout = {_MYSQL_STREAM_NET_WRITE_TIMEOUT_SECONDS}"
)


def source_engine_kwargs(
    *, read_timeout_seconds: Optional[int] = None
) -> dict[str, object]:
    """Return the ``create_engine`` kwargs shared by every source MySQL engine.

    Centralizes the engine settings so the connection test, introspection, and
    validation all build the source engine identically: ``pool_pre_ping``, a
    bounded ``connect_timeout`` (so an unreachable host fails fast instead of
    hanging) and the session pins of :data:`_MYSQL_SESSION_INIT_COMMAND` (UTC, and a
    ``sql_mode`` with no parsing flag: ``ALLOW_INVALID_DATES`` only). Exposed (and pure)
    so it can be asserted in a unit test without opening a connection.

    ``read_timeout_seconds`` (opt-in) additionally bounds each socket read/write
    so a connected-but-stalled stream raises instead of blocking forever, and lets the
    server wait :data:`_MYSQL_STREAM_NET_WRITE_TIMEOUT_SECONDS` for a reader that pauses
    in mid-result (:data:`_MYSQL_STREAM_SESSION_INIT_COMMAND`). It is used by the Full Load
    source stream (whose reads return a bounded keyset page) and the short CDC catalog
    reads; the default ``None`` keeps introspection/validation free to run a single long
    query (exact counts/checksums) without a per-read deadline.
    """
    connect_args: dict[str, object] = {
        "connect_timeout": SOURCE_CONNECT_TIMEOUT_SECONDS,
        "init_command": _MYSQL_SESSION_INIT_COMMAND,
    }
    if read_timeout_seconds is not None:
        # PyMySQL applies these per socket operation, not to the whole query.
        connect_args["read_timeout"] = read_timeout_seconds
        connect_args["write_timeout"] = read_timeout_seconds
        connect_args["init_command"] = _MYSQL_STREAM_SESSION_INIT_COMMAND
    return {
        "pool_pre_ping": True,
        "connect_args": connect_args,
    }


# MySQL server schemas that are never part of a user's migratable inventory.
# When no specific database is selected, introspection assesses every other
# (user) schema on the cluster.
MYSQL_SYSTEM_SCHEMAS = frozenset(
    {"information_schema", "mysql", "performance_schema", "sys"}
)

# Leading keywords that indicate a write (DML), DDL, DCL, or locking statement.
# Any statement starting with one of these is refused on the read-only source.
_WRITE_OR_DDL_KEYWORDS = frozenset(
    {
        "INSERT",
        "UPDATE",
        "DELETE",
        "REPLACE",
        "MERGE",
        "LOAD",
        "IMPORT",
        "CREATE",
        "ALTER",
        "DROP",
        "TRUNCATE",
        "RENAME",
        "GRANT",
        "REVOKE",
        "CALL",
        "DO",
        "LOCK",
        "UNLOCK",
        # Server administration the tool never runs on a source. The one exception,
        # FLUSH BINARY LOGS for the CDC start-point fence (G147), goes through
        # core/mysql_start_point_fence.py's own engine, never through a guarded one.
        "FLUSH",
        "PURGE",
        "RESET",
        "KILL",
    }
)


class ReadOnlySourceError(RuntimeError):
    """Raised when a write or DDL statement is attempted on the read-only source."""


class _Connection(Protocol):
    """Minimal connection contract used by the enrichment helpers.

    Only ``execute`` is required, which keeps the enrichment functions easy to
    unit test with a lightweight fake connection.
    """

    def execute(self, statement: object, parameters: object = ...) -> object: ...


def _strip_leading_noise(sql: str) -> str:
    """Remove leading whitespace, comments, and opening parentheses from ``sql``."""
    text_value = sql.lstrip()
    changed = True
    while changed and text_value:
        changed = False
        if text_value.startswith("/*"):
            end = text_value.find("*/")
            text_value = "" if end == -1 else text_value[end + 2 :].lstrip()
            changed = True
        elif text_value.startswith("--") or text_value.startswith("#"):
            newline = text_value.find("\n")
            text_value = "" if newline == -1 else text_value[newline + 1 :].lstrip()
            changed = True
        elif text_value.startswith("("):
            text_value = text_value[1:].lstrip()
            changed = True
    return text_value


def _first_keyword(sql: str) -> str:
    """Return the upper-cased first keyword of a SQL statement, or ``""``."""
    cleaned = _strip_leading_noise(sql)
    if not cleaned:
        return ""
    token = cleaned.split(None, 1)[0]
    return token.strip("(`\"';").upper()


def is_write_or_ddl(sql: str) -> bool:
    """Return ``True`` if ``sql`` is a write, DDL, DCL, or locking statement.

    Read statements (``SELECT``, ``SHOW``, ``DESCRIBE``, ``EXPLAIN``, ``SET``,
    transaction control, ``PRAGMA``, etc.) return ``False``.
    """
    return _first_keyword(sql) in _WRITE_OR_DDL_KEYWORDS


def install_read_only_guard(engine: Engine) -> None:
    """Attach a guard that refuses any write/DDL statement on ``engine``."""

    @event.listens_for(engine, "before_cursor_execute")
    def _guard(  # noqa: ANN001 - SQLAlchemy event signature
        conn, cursor, statement, parameters, context, executemany
    ) -> None:
        if is_write_or_ddl(statement):
            raise ReadOnlySourceError(
                f"refused non-read statement on read-only source: "
                f"{_first_keyword(statement)}"
            )


def install_session_setup(engine: Engine, statements: "Sequence[str]") -> None:
    """Run ``statements`` on every new DBAPI connection of ``engine``, before it is used.

    The source dialect's :attr:`~dsql_migrator.core.source_dialect.base.SourceDialect.
    session_setup_sql` (PostgreSQL: ``SET row_security = off``; MySQL: ``SET SESSION
    TRANSACTION ISOLATION LEVEL REPEATABLE READ``). A ``connect`` listener, so
    it covers every connection the pool ever opens -- each shard reader, and the fresh one
    ``pool_pre_ping`` makes after a dropped connection -- not just the first. The
    statements are COMMITTED: the driver opens a transaction around them, and a SET made
    inside a transaction that is later rolled back (the pool rolls back every connection it
    takes back) is undone with it. A failure propagates: a session that could not be set
    up must not be used as if it had been. No-op for an empty list.
    """
    pending = tuple(statements)
    if not pending:
        return

    def _set_up(dbapi_connection, _connection_record) -> None:  # noqa: ANN001 - SQLAlchemy
        cursor = dbapi_connection.cursor()
        try:
            for statement in pending:
                cursor.execute(statement)
        finally:
            cursor.close()
        dbapi_connection.commit()

    # Recorded on the listener so a test can see what a built engine will send.
    _set_up.session_setup_sql = pending  # type: ignore[attr-defined]
    # insert=True: before SQLAlchemy's own first-connect initialisation, as the SQLAlchemy
    # recipe for per-connection session settings does. The MySQL pin depends on it: that
    # initialisation reads the session's isolation level as the dialect's default, which the
    # pool sets again on a connection given back after an AUTOCOMMIT use -- read before the
    # pin, it would be the source's READ COMMITTED and undo the pin on the next checkout.
    event.listen(engine, "connect", _set_up, insert=True)


def source_url(conn: SourceConnectionConfig, password: Optional[SecretValue]) -> URL:
    """The source URL of every engine the tool builds. ``require_tls`` travels in it, so an
    engine built from another engine's URL (PostgreSQL's TimeZone probe) requires TLS too.
    A session's password (:class:`SourcePassword`) is refused for another server than its
    own."""
    from dsql_migrator.core.secrets import same_server
    from dsql_migrator.core.source_dialect import dialect_for

    dialect = dialect_for(conn.source_type)
    if isinstance(password, SourcePassword) and not same_server(
        password.server, (conn.host, conn.port)
    ):
        raise ValueError(SOURCE_CHANGED)
    if password is not None and conn.source_type is SourceType.MYSQL:
        try:
            password.reveal().encode("latin-1")  # as PyMySQL sends it
        except UnicodeEncodeError:
            # The driver's own error shows that character of the password.
            raise ValueError(_NOT_LATIN_1) from None
    return URL.create(
        dialect.driver_scheme,
        username=conn.username,
        password=password.reveal() if password is not None else None,
        host=conn.host,
        port=conn.port,
        database=conn.database,
        query=dialect.require_tls_query if conn.require_tls else {},
    )


# How PyMySQL and libpq say that the server offers no TLS and TLS was required.
_TLS_NOT_OFFERED = (
    "ssl is required but the server doesn't support it",
    "server does not support ssl, but ssl was required",
)
SOURCE_TLS_NOT_OFFERED = (
    "the source server does not offer TLS, and Require TLS is on, so the tool did not log "
    "in. Enable TLS on the source, or turn Require TLS off to connect without encryption."
)
SOURCE_CHANGED = (
    "the source connection was changed while this was starting, so the source was not read. "
    "Try again."
)
_NOT_LATIN_1 = (
    "the password has a character that the MySQL driver cannot send. Use a password with "
    "Latin-1 characters only."
)
# libpq checks the certificate under sslmode=require when it finds a root CA file.
PG_ROOT_CERT_REFUSED = (
    "the source's TLS certificate was checked against the CA file on the machine that runs "
    "this tool (~/.postgresql/root.crt, or the file PGSSLROOTCERT names) and refused. Add "
    "the source's CA certificate to that file, or remove the file."
)


def build_source_engine(
    conn: SourceConnectionConfig,
    password: Optional[SecretValue] = None,
    *,
    read_timeout_seconds: Optional[int] = None,
) -> Engine:
    """Build a read-only source engine: the shared builder of guarded source engines.

    Every guarded source engine is built here except PostgreSQL's TimeZone probe, named
    with the other exceptions below. The driver scheme and engine kwargs come from the
    source dialect selected by ``conn.source_type`` (default MySQL); the shared kwargs
    (``pool_pre_ping`` and a bounded connect timeout) make an unreachable source fail fast
    instead of hanging a connection test, introspection or Validation. Every engine built
    here gets the read-only guard (Property 1) and the dialect's per-session settings
    (:func:`install_session_setup`: PostgreSQL's ``row_security = off``, MySQL's
    REPEATABLE READ pin), so a future session setting or engine argument cannot reach one
    read path and miss another.

    ``password`` is revealed only here, when the engine is built, and is never stored on
    the connection config (Property 7); without one the URL carries no password.
    ``hide_parameters``: the text of an error, which is logged, would hold the key values that a
    page of rows is read from.
    ``read_timeout_seconds`` (opt-in) bounds each socket read/write so a
    connected-but-stalled stream raises instead of blocking forever: the Full Load source
    stream passes it (bounded keyset pages); introspection and Validation leave it
    ``None``, since their single long queries must not be killed by a per-read deadline.

    The deliberate exceptions build their own engines and never come through here: the
    two source-WRITE engines, which have no guard
    (:func:`~dsql_migrator.core.cdc_pg_slot.build_pg_source_write_engine` for the
    PostgreSQL CDC slot and publication, and
    :func:`~dsql_migrator.core.mysql_start_point_fence.build_fence_engine` for the MySQL
    start-point fence), and PostgreSQL's TimeZone probe
    (``source_dialect.postgres._settings_probe_engine``), which has the guard but no
    session setup, since it reads the server's own default.

    ``dialect_for`` is imported lazily to avoid an import cycle (``source_dialect`` imports
    this module's MySQL helpers).
    """
    from dsql_migrator.core.source_dialect import dialect_for

    dialect = dialect_for(conn.source_type)
    url = source_url(conn, password)
    engine = create_engine(
        url,
        hide_parameters=True,
        **dialect.engine_kwargs(read_timeout_seconds=read_timeout_seconds),
    )
    install_read_only_guard(engine)
    install_session_setup(engine, dialect.session_setup_sql)
    return engine


# The default engine factory of the introspector, the exporter, the watermark capture and
# the Validator: a guarded engine that sends no password. A caller that has one passes an
# engine factory that injects it (``ui.connect.make_source_engine_factory``).
_default_engine_factory = build_source_engine


def _sanitize_message(message: str, secret: Optional[str]) -> str:
    """Redact a plaintext secret from an error message (Property 7)."""
    if secret:
        message = message.replace(secret, "***")
    return message


def _default_to_str(default: object) -> Optional[str]:
    """Normalize a reflected column default into a string or ``None``."""
    if default is None:
        return None
    return str(default)


def _reflected_foreign_keys(
    inspector: object, table_name: str, schema: Optional[str], is_postgres: bool
) -> "list[dict]":
    """``Inspector.get_foreign_keys`` for one table -- or, for a PostgreSQL table whose keys
    SQLAlchemy cannot parse, the same keys read from the catalog (G163, K16).

    SQLAlchemy 2.0's PostgreSQL dialect parses every key of the table out of
    ``pg_get_constraintdef`` with a regular expression that cannot read a PostgreSQL 18
    ``FOREIGN KEY (a, PERIOD p) REFERENCES t (id, PERIOD v)``; ``re.search`` returns None and
    ``.groups()`` raises AttributeError, which failed the whole Evaluation of such a database
    (no other table could be read either). A catalog error is not caught: only the parse."""
    try:
        return inspector.get_foreign_keys(table_name, schema=schema)  # type: ignore[attr-defined]
    except (AttributeError, TypeError):
        if not is_postgres or schema is None:
            raise
        from dsql_migrator.core.source_dialect.postgres import pg_foreign_keys_from_catalog

        return pg_foreign_keys_from_catalog(
            inspector.bind, schema, table_name  # type: ignore[attr-defined]
        )


def _reflect_tables(
    inspector: object,
    schema: Optional[str] = None,
    on_table: Optional[Callable[[], None]] = None,
    *,
    names: "Optional[Sequence[str]]" = None,
    vanished: "Optional[list[str]]" = None,
) -> list[TableDef]:
    """Collect table/column/PK/index/FK structure via SQLAlchemy reflection.

    ``schema`` selects the database/schema to reflect; ``None`` uses the
    connection's default schema (single-database mode). Names are returned
    unqualified either way -- the caller (``_assemble_inventory`` via ``_qualify``)
    qualifies them, in BOTH modes. ``on_table`` is called after each table (several
    catalog round trips): progress and liveness for a long read, and where a stop lands.
    """
    tables: list[TableDef] = []
    is_postgres = getattr(getattr(inspector, "dialect", None), "name", None) == "postgresql"
    listed = (
        names if names is not None else inspector.get_table_names(schema=schema)  # type: ignore[attr-defined]
    )
    for table_name in listed:
        try:
            reflected_columns = inspector.get_columns(table_name, schema=schema)  # type: ignore[attr-defined]
        except NoSuchTableError:
            # Gone since the schema was listed: dropped for good (a pg_repack or gh-ost
            # work table), or mid-replace (DROP + CREATE AS, a rename swap). Recorded in
            # ``vanished`` so the caller can look again and report what stays gone,
            # rather than fail a read that may have run for minutes -- or drop the table
            # from the migration without a word.
            if vanished is not None:
                vanished.append(table_name)
            if on_table is not None:
                on_table()
            continue
        columns = [
            ColumnDef(
                name=column["name"],
                mysql_type=str(column["type"]),
                nullable=bool(column.get("nullable", True)),
                default=_default_to_str(column.get("default")),
                collation=None,
                # MySQL column COMMENT (dropped on conversion; captured to warn).
                comment=(column.get("comment") or None),
            )
            for column in reflected_columns
        ]

        pk_constraint = inspector.get_pk_constraint(table_name, schema=schema)  # type: ignore[attr-defined]
        primary_key = list(pk_constraint.get("constrained_columns") or [])

        indexes: list[IndexDef] = []
        expression_indexes: list[str] = []
        for index in inspector.get_indexes(table_name, schema=schema):  # type: ignore[attr-defined]
            raw_columns = index.get("column_names", [])
            index_columns = [c for c in raw_columns if c]
            index_name = index.get("name")
            # A MySQL 8 functional/expression index (``KEY ((LOWER(email)))``) reflects
            # its expression key-part(s) as None, and an ALL-expression index reflects
            # with an EMPTY column_names list (SQLAlchemy drops the parts it cannot name).
            # Either way it loses key columns; note it so the converter can warn it was
            # not carried over rather than let it vanish silently below.
            if index_name and (not index_columns or any(c is None for c in raw_columns)):
                expression_indexes.append(str(index_name))
            # MySQL prefix-index lengths (``KEY (col(N))``) live under the reflected
            # index's dialect_options["mysql_length"] = {column: N}. Carry them so the
            # converter can warn that DSQL indexes the FULL column (no prefix support).
            dialect_options = index.get("dialect_options") or {}
            prefix_lengths = {
                str(col): int(length)
                for col, length in (dialect_options.get("mysql_length") or {}).items()
                if col in index_columns
            }
            # PostgreSQL partial-index predicate and access method (SQLAlchemy exposes
            # both under dialect_options). A PARTIAL index (postgresql_where) is carried
            # with its predicate, which Aurora DSQL accepts (CREATE INDEX ASYNC ... WHERE);
            # a non-btree method (postgresql_using) has no Aurora DSQL equivalent. Both
            # must be read so the converter keeps the predicate, or warns when it cannot,
            # and warns about the method rather than emit a plain btree/full index
            # silently. Absent (None) on a MySQL index / a normal index.
            pg_where = dialect_options.get("postgresql_where")
            pg_using = dialect_options.get("postgresql_using")
            if index_name and index_columns:
                indexes.append(
                    IndexDef(
                        name=index_name,
                        columns=index_columns,
                        unique=bool(index.get("unique")),
                        prefix_lengths=prefix_lengths,
                        where=str(pg_where) if pg_where else None,
                        method=str(pg_using) if pg_using else None,
                        # PostgreSQL 15+ UNIQUE ... NULLS NOT DISTINCT, an index or the
                        # one backing a UNIQUE constraint. SQLAlchemy reads it from
                        # pg_index.indnullsnotdistinct only on 15+ (PostgreSQL 13 and 14
                        # have no such column) and sets the key only when it is true.
                        nulls_not_distinct=bool(
                            dialect_options.get("postgresql_nulls_not_distinct")
                        ),
                    )
                )

        foreign_keys: list[ForeignKeyDef] = []
        for fk in _reflected_foreign_keys(inspector, table_name, schema, is_postgres):
            constrained = list(fk.get("constrained_columns") or [])
            referred_table = fk.get("referred_table")
            referred_columns = list(fk.get("referred_columns") or [])
            if not (constrained and referred_table and referred_columns):
                continue
            fk_name = fk.get("name") or f"{table_name}_{'_'.join(constrained)}_fkey"
            # Qualify the referenced table the same way the caller qualifies table
            # names in cluster-wide mode (``schema.table``): use the FK's own
            # referred_schema for a cross-schema FK, else the schema being
            # reflected (a same-schema FK). In single-database mode ``schema`` is None
            # here (the connection's default database is reflected), so a same-database
            # parent stays bare at this point and ``_qualify`` prefixes it with the
            # database afterwards -- keeping it aligned with the child's name, which is
            # what makes the orphan-check/DDL resolve the real parent instead of falling
            # back to the target's search_path.
            referred_schema = fk.get("referred_schema") or schema
            referenced_table = (
                f"{referred_schema}.{referred_table}"
                if referred_schema
                else referred_table
            )
            # Referential actions (ON DELETE / ON UPDATE). SQLAlchemy's MySQL
            # dialect parses these out of SHOW CREATE TABLE into ``options`` and
            # OMITS the key when the action is the default NO ACTION, so a missing
            # key simply means "no automatic child-row change". Captured because a
            # CASCADE / SET NULL / SET DEFAULT is performed inside InnoDB and is
            # therefore absent from the binary log -- so CDC cannot replicate it
            # (see ForeignKeyDef.has_cascade_action).
            options = fk.get("options") or {}
            # A PostgreSQL key's DEFERRABLE / INITIALLY DEFERRED / MATCH FULL (G152), which
            # SQLAlchemy's PostgreSQL dialect parses out of pg_get_constraintdef into the
            # same ``options`` (``deferrable`` True, ``initially`` "DEFERRED", ``match``
            # "FULL"; absent for the defaults). Read for a PostgreSQL source only: a MySQL
            # foreign key is never deferrable and InnoDB ignores MATCH.
            timing = options if is_postgres else {}
            foreign_keys.append(
                ForeignKeyDef(
                    name=fk_name,
                    columns=constrained,
                    referenced_table=referenced_table,
                    referenced_columns=referred_columns,
                    on_delete=(options.get("ondelete") or None),
                    on_update=(options.get("onupdate") or None),
                    deferrable=timing.get("deferrable") is True,
                    initially_deferred=str(timing.get("initially") or "").upper() == "DEFERRED",
                    match_full=str(timing.get("match") or "").upper() == "FULL",
                    # A PostgreSQL 18 FOREIGN KEY ... PERIOD, read from the catalog when
                    # SQLAlchemy cannot parse it (G163).
                    period=bool(fk.get("period")) if is_postgres else False,
                )
            )

        # CHECK constraints (MySQL 8.0.16+). DSQL supports CHECK, but the converter does
        # not re-emit an arbitrary source expression (it may use MySQL-only functions);
        # reflecting them lets the assessor SURFACE the table (MANUAL) rather than
        # silently dropping a source-enforced constraint (Property 8 completeness).
        check_constraints: list[CheckConstraintDef] = []
        try:
            for ck in inspector.get_check_constraints(table_name, schema=schema):  # type: ignore[attr-defined]
                ck_name = ck.get("name")
                if not ck_name:
                    continue
                check_constraints.append(
                    CheckConstraintDef(
                        name=str(ck_name),
                        expression=str(ck.get("sqltext") or ""),
                        # PostgreSQL NOT VALID, surfaced by SQLAlchemy under
                        # dialect_options. Absent for MySQL -> False.
                        not_valid=bool(
                            (ck.get("dialect_options") or {}).get("not_valid", False)
                        ),
                    )
                )
        except Exception as exc:  # noqa: BLE001 - reflection of checks is best-effort
            # An older MySQL (< 8.0.16) or a dialect quirk: absence of CHECK reflection
            # must never fail the whole introspection -- but a lock wait that timed out
            # (pg_get_constraintdef locks the table) is no quirk: losing the table's
            # CHECKs silently is worse than the clear lock error.
            if _is_lock_timeout(exc):
                raise
            check_constraints = []

        # MySQL table COMMENT (dropped on conversion; captured to warn). Best-effort:
        # a dialect without table-comment reflection must not fail introspection.
        table_comment: Optional[str] = None
        try:
            table_comment = (
                inspector.get_table_comment(table_name, schema=schema).get("text")  # type: ignore[attr-defined]
                or None
            )
        except Exception as exc:  # noqa: BLE001 - table-comment reflection is best-effort
            if _is_lock_timeout(exc):
                raise
            table_comment = None

        tables.append(
            TableDef(
                name=table_name,
                columns=columns,
                primary_key=primary_key,
                indexes=indexes,
                foreign_keys=foreign_keys,
                check_constraints=check_constraints,
                auto_increment_column=None,
                expression_indexes=expression_indexes,
                comment=table_comment,
            )
        )
        if on_table is not None:
            on_table()
    return tables


def _reflect_views(
    inspector: object,
    schema: Optional[str] = None,
    *,
    names: "Optional[Sequence[str]]" = None,
    vanished: "Optional[list[str]]" = None,
) -> list[ViewDef]:
    """Collect view names and definitions via SQLAlchemy reflection.

    The per-view ``get_view_definition`` is best-effort: a single view that cannot
    be ``SHOW CREATE``'d (an invalid/broken view whose underlying table was dropped,
    or a privilege error on that one view) must NOT abort the entire inventory. Such
    a view is SKIPPED with an empty definition -- its name is still carried so the
    operator can see it exists -- mirroring the best-effort try/except used for
    CHECK-constraint and table-comment reflection above. The read-only guard sentinel
    is never masked (Property 1): a ``ReadOnlySourceError`` is re-raised.
    """
    views: list[ViewDef] = []
    listed = (
        names if names is not None else inspector.get_view_names(schema=schema)  # type: ignore[attr-defined]
    )
    for view_name in listed:
        try:
            definition = inspector.get_view_definition(view_name, schema=schema) or ""  # type: ignore[attr-defined]
        except NoSuchTableError:
            # Gone since the schema was listed (dropped or mid-replace): like a table, not
            # a view whose definition cannot be read.
            if vanished is not None:
                vanished.append(view_name)
            continue
        except ReadOnlySourceError:
            # Never swallow the read-only guard sentinel -- it means a write/DDL was
            # attempted on the source, which must surface, not be silently skipped.
            raise
        except Exception as exc:  # noqa: BLE001 - one bad/broken view must not abort the inventory
            # ...but a lock wait that timed out (pg_get_viewdef locks every relation the
            # view reads) leaves a healthy view graded "unreadable": raise the lock error.
            if _is_lock_timeout(exc):
                raise
            definition = ""
        views.append(ViewDef(name=view_name, definition=definition))
    return views


def collect_triggers(connection: _Connection, database: str) -> list[ObjectRef]:
    """Read trigger names from ``information_schema`` (MySQL, read-only)."""
    rows = connection.execute(
        text(
            "SELECT TRIGGER_NAME FROM information_schema.TRIGGERS "
            "WHERE TRIGGER_SCHEMA = :db ORDER BY TRIGGER_NAME"
        ),
        {"db": database},
    )
    return [ObjectRef(name=row[0], object_type=ObjectType.TRIGGER) for row in rows]


def collect_routines(connection: _Connection, database: str) -> list[ObjectRef]:
    """Read stored procedure/function names from ``information_schema``.

    Distinguishes ``PROCEDURE`` and ``FUNCTION`` via ``ROUTINE_TYPE`` so the
    assessment can categorize them separately (an unknown type falls back to the
    generic ``ROUTINE``).
    """
    rows = connection.execute(
        text(
            "SELECT ROUTINE_NAME, ROUTINE_TYPE FROM information_schema.ROUTINES "
            "WHERE ROUTINE_SCHEMA = :db ORDER BY ROUTINE_NAME"
        ),
        {"db": database},
    )
    type_by_value = {
        "PROCEDURE": ObjectType.PROCEDURE,
        "FUNCTION": ObjectType.FUNCTION,
    }
    return [
        ObjectRef(
            name=row[0],
            object_type=type_by_value.get(
                str(row[1]).upper() if row[1] is not None else "", ObjectType.ROUTINE
            ),
        )
        for row in rows
    ]


def collect_events(connection: _Connection, database: str) -> list[ObjectRef]:
    """Read scheduled EVENT names from ``information_schema`` (MySQL, read-only).

    Aurora DSQL has no event scheduler, so events have no migration target and
    are surfaced for reimplementation (e.g. EventBridge Scheduler + Lambda).
    """
    rows = connection.execute(
        text(
            "SELECT EVENT_NAME FROM information_schema.EVENTS "
            "WHERE EVENT_SCHEMA = :db ORDER BY EVENT_NAME"
        ),
        {"db": database},
    )
    return [ObjectRef(name=row[0], object_type=ObjectType.EVENT) for row in rows]


def enrich_columns(
    connection: _Connection, database: str, tables: list[TableDef]
) -> None:
    """Enrich tables in place with collation and AUTO_INCREMENT metadata.

    Uses ``information_schema.COLUMNS`` (MySQL, read-only) to fill each column's
    ``collation`` and ``default``, mark generated (``VIRTUAL/STORED GENERATED``) and
    ``ON UPDATE CURRENT_TIMESTAMP`` columns from ``EXTRA``, and set the table's
    ``auto_increment_column``.
    """
    rows = connection.execute(
        text(
            "SELECT TABLE_NAME, COLUMN_NAME, COLLATION_NAME, EXTRA, COLUMN_TYPE, "
            # GENERATION_EXPRESSION (5.7+): a generated column's own expression, so the
            # operator no longer has to read it with SHOW CREATE TABLE.
            "COLUMN_DEFAULT, GENERATION_EXPRESSION "
            "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = :db"
        ),
        {"db": database},
    )

    collation_by_column: dict[tuple[str, str], Optional[str]] = {}
    extra_by_column: dict[tuple[str, str], str] = {}
    column_type_by_column: dict[tuple[str, str], str] = {}
    default_by_column: dict[tuple[str, str], Optional[str]] = {}
    auto_increment_by_table: dict[str, str] = {}
    expression_by_column: dict[tuple[str, str], str] = {}
    for row in rows:
        table_name, column_name, collation_name, extra, column_type, column_default = row[:6]
        if len(row) > 6 and row[6]:
            expression_by_column[(table_name, column_name)] = str(row[6])
        collation_by_column[(table_name, column_name)] = collation_name
        extra_text = str(extra).lower() if extra else ""
        extra_by_column[(table_name, column_name)] = extra_text
        if column_type:
            column_type_by_column[(table_name, column_name)] = str(column_type)
        default_by_column[(table_name, column_name)] = (
            None if column_default is None else str(column_default)
        )
        if "auto_increment" in extra_text:
            auto_increment_by_table[table_name] = column_name

    for table in tables:
        for column in table.columns:
            # Prefer MySQL's COLUMN_TYPE over SQLAlchemy's str(type): the latter is
            # LOSSY -- it drops the ``unsigned`` flag and the display width, so an
            # ``int unsigned`` reflects as ``INTEGER`` and ``tinyint(1)`` as
            # ``TINYINT``. That under-sizes the target type (an unsigned column
            # overflows the signed mapping: "smallint out of range") and loses the
            # TINYINT(1)->boolean convention. COLUMN_TYPE preserves both.
            column_type = column_type_by_column.get((table.name, column.name))
            if column_type:
                column.mysql_type = column_type
            collation = collation_by_column.get((table.name, column.name))
            if collation is not None:
                column.collation = collation
            # Prefer MySQL's COLUMN_DEFAULT over SQLAlchemy's reflected default, for
            # the same reason COLUMN_TYPE is preferred above: the reflected value comes
            # from a regex over SHOW CREATE TABLE and is lossy in ways that matter.
            # Measured against a real MySQL 8:
            #   * `datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP`
            #     reflects as ONE string, "CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"
            #     -- emitting that verbatim is a target syntax error. COLUMN_DEFAULT
            #     holds just "CURRENT_TIMESTAMP" (the ON UPDATE half stays in EXTRA,
            #     which is where ``auto_update_timestamp`` already reads it).
            #   * `bit(1) DEFAULT b'1'` reflects as None -- SILENTLY LOST -- while
            #     COLUMN_DEFAULT holds "b'1'".
            #   * `varchar DEFAULT 'a\'b'` reflects TRUNCATED at the backslash;
            #     COLUMN_DEFAULT holds the real value.
            #   * a MySQL 8 expression default reflects parenthesized ("(uuid())");
            #     COLUMN_DEFAULT holds "uuid()".
            # COLUMN_DEFAULT is UNQUOTED (a literal 0 is "0", not "'0'"), so the
            # literal-vs-expression decision now uses EXTRA's DEFAULT_GENERATED flag
            # rather than the presence of quotes -- see ``default_is_expression``.
            if (table.name, column.name) in default_by_column:
                column.default = default_by_column[(table.name, column.name)]
            extra_text = extra_by_column.get((table.name, column.name), "")
            # "VIRTUAL GENERATED"/"STORED GENERATED" mark a computed column;
            # "DEFAULT_GENERATED" (expression default) is intentionally excluded.
            if "virtual generated" in extra_text or "stored generated" in extra_text:
                column.generated = True
                # The kind decides what CDC carries (a STORED value is in the row; a
                # VIRTUAL one is computed on read), so it is kept, as for PostgreSQL.
                column.generated_kind = (
                    "STORED" if "stored generated" in extra_text else "VIRTUAL"
                )
                expression = expression_by_column.get((table.name, column.name))
                if expression:
                    from dsql_migrator.core.converter import _mysql_print_unescape

                    # MySQL 8 prints it through String::print, one escape layer deep
                    # (_utf8mb4\'$.email\'), as it does an expression DEFAULT: undone,
                    # as SHOW CREATE TABLE writes it (text not print-escaped is kept).
                    column.mysql_generated_expression = (
                        _mysql_print_unescape(expression) or expression
                    )
            if "on update" in extra_text:
                column.auto_update_timestamp = True
            # MySQL flags an EXPRESSION default (as opposed to a literal) with
            # DEFAULT_GENERATED in EXTRA. That is the authoritative signal now that the
            # default value itself arrives unquoted from COLUMN_DEFAULT: without it a
            # literal string "uuid()" and the function call uuid() are indistinguishable.
            # CURRENT_TIMESTAMP on a datetime/timestamp column also carries this flag.
            if "default_generated" in extra_text:
                column.default_is_expression = True
            elif column.default and (column.mysql_type or "").strip().lower().startswith(
                ("timestamp", "datetime")
            ):
                # MySQL < 8.0.13 (e.g. 5.7) has NO DEFAULT_GENERATED flag in EXTRA, so a
                # temporal FUNCTION default arrives in COLUMN_DEFAULT looking like a bare
                # token (e.g. "CURRENT_TIMESTAMP", "CURRENT_TIMESTAMP(6)"). On a
                # datetime/timestamp column such a value can ONLY be the function -- MySQL
                # rejects a same-text string literal there -- so classify it as an
                # expression default (else the converter quotes it and the target CREATE
                # fails with "invalid input syntax for type timestamp"). Scoped to temporal
                # columns so a genuine VARCHAR literal is never misclassified; 8.0+ keeps
                # using the authoritative DEFAULT_GENERATED flag above.
                _canon = column.default.strip().upper().replace(" ", "")
                if _canon in (
                    "CURRENT_TIMESTAMP", "NOW()", "LOCALTIME", "LOCALTIMESTAMP",
                    "UTC_TIMESTAMP", "UTC_TIMESTAMP()",
                ) or _canon.startswith((
                    "CURRENT_TIMESTAMP(", "NOW(", "LOCALTIME(", "LOCALTIMESTAMP(",
                    "UTC_TIMESTAMP(",
                )):
                    column.default_is_expression = True
        if table.name in auto_increment_by_table:
            table.auto_increment_column = auto_increment_by_table[table.name]
    # A BINARY/VARBINARY default information_schema may have cut at a 0x00 byte is read
    # in full from SHOW CREATE TABLE (only for those tables) -- see the helper.
    _restore_cut_binary_defaults(connection, database, tables)


def enrich_index_types(
    connection: _Connection, database: str, tables: list[TableDef]
) -> None:
    """Enrich each index in place with its MySQL ``INDEX_TYPE`` (read-only).

    Uses ``information_schema.STATISTICS`` to record an index's type (e.g.
    ``BTREE``, ``FULLTEXT``, ``SPATIAL``) so the assessor can flag index types
    that Aurora DSQL does not support. ``STATISTICS`` has one row per indexed
    column; the index type is constant per index, so the last value wins.

    ``STATISTICS`` also has one row per *key-part*, and on MySQL 8.0.13+ a
    functional/expression key-part is its own row (``EXPRESSION`` set,
    ``COLUMN_NAME`` NULL). SQLAlchemy's ``get_indexes`` reflects only the plain
    column key-parts (an expression part parses to nothing and is DROPPED), so a
    MIXED index like ``KEY (tenant_id, (lower(email)))`` reflects with just
    ``columns=['tenant_id']`` -- narrower than reality. Emitting that as-is would
    produce a WRONG index (for a UNIQUE index it silently changes the uniqueness
    semantics). The all-expression case reflects with NO columns and is already
    flagged at reflection time; the mixed case is caught HERE by comparing the
    reflected column count against the true key-part count: when the reflected
    index has fewer columns than STATISTICS rows for that index, an expression
    key-part was dropped, so it is treated exactly like an all-expression index --
    added to ``expression_indexes`` (so ``_expression_index_warning`` fires) and
    thereby NOT emitted as a narrower constraint by the converter. On 5.7 there are
    no functional key-parts, so the counts always match and behavior is unchanged.
    """
    rows = connection.execute(
        text(
            "SELECT TABLE_NAME, INDEX_NAME, INDEX_TYPE "
            "FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = :db"
        ),
        {"db": database},
    )
    type_by_index: dict[tuple[str, str], Optional[str]] = {}
    keypart_count_by_index: dict[tuple[str, str], int] = {}
    for table_name, index_name, index_type in rows:
        key = (table_name, index_name)
        type_by_index[key] = index_type
        # Each STATISTICS row is one key-part (a plain column OR a functional
        # expression part on 8.0.13+), so counting rows gives the true key-part count.
        keypart_count_by_index[key] = keypart_count_by_index.get(key, 0) + 1

    for table in tables:
        for index in table.indexes:
            key = (table.name, index.name)
            index_type = type_by_index.get(key)
            if index_type is not None:
                index.index_type = str(index_type)
            # A reflected index with fewer columns than its true key-part count lost
            # an expression key-part (SQLAlchemy dropped it). Treat it like an
            # all-expression index: flag it and let the converter skip emitting the
            # narrower (possibly UNIQUE) index that would change the semantics.
            true_keyparts = keypart_count_by_index.get(key)
            if (
                true_keyparts is not None
                and len(index.columns) < true_keyparts
                and index.name not in table.expression_indexes
            ):
                table.expression_indexes.append(index.name)


def enrich_partitions(
    connection: _Connection, database: str, tables: list[TableDef]
) -> None:
    """Mark tables that use MySQL native partitioning (read-only).

    Uses ``information_schema.PARTITIONS`` (MySQL, read-only): a table is
    partitioned when it has at least one row with a non-null ``PARTITION_NAME``.
    """
    rows = connection.execute(
        text(
            "SELECT DISTINCT TABLE_NAME FROM information_schema.PARTITIONS "
            "WHERE TABLE_SCHEMA = :db AND PARTITION_NAME IS NOT NULL"
        ),
        {"db": database},
    )
    partitioned_tables = {row[0] for row in rows}
    for table in tables:
        if table.name in partitioned_tables:
            table.partitioned = True


def _user_schemas(
    inspector: object,
    system_schemas: frozenset[str],
    *,
    connection: object = None,
    dialect: "Optional[SourceDialect]" = None,
) -> list[str]:
    """Return non-system schema names on the cluster, in catalog order.

    ``system_schemas`` (the source dialect's engine-internal schemas) are excluded.
    The dialect may supply its own listing via ``list_schemas`` (PostgreSQL does, because
    SQLAlchemy's ``get_schema_names()`` drops user schemas named like ``pgapp``); when it
    returns ``None`` we fall back to the SQLAlchemy inspector.
    """
    names = None
    if dialect is not None and connection is not None:
        names = dialect.list_schemas(connection)
    if names is None:
        names = inspector.get_schema_names()  # type: ignore[attr-defined]
    return [name for name in names if name not in system_schemas]


def _qualify(schema: str, *object_lists: list) -> None:
    """Prefix each object's ``name`` -- and any FK parent -- with ``schema.`` in place.

    A table's ``foreign_keys[].referenced_table`` MUST be qualified together with the
    table's own name. Qualifying only ``name`` leaves a child ``ecommerce.orders`` whose
    FK still points at a bare ``customers``, and every consumer then resolves that parent
    through the target's default search_path (``"$user", public``): the FK pass
    raises 42P01 so the FK is skipped entirely, or -- worse, on a cluster still holding
    tables from an earlier bare-name run -- it silently resolves to a STALE
    ``public.customers`` and installs an FK enforcing integrity against dead data.

    Only a bare parent is prefixed: a cross-schema FK already carries its own
    ``referred_schema`` (see ``_reflect_tables``), so it must be left alone.
    """
    for objects in object_lists:
        for obj in objects:
            obj.name = f"{schema}.{obj.name}"
            for fk in getattr(obj, "foreign_keys", None) or ():
                parent = getattr(fk, "referenced_table", None)
                if parent and "." not in parent:
                    fk.referenced_table = f"{schema}.{parent}"


def _assemble_inventory(
    inspector: object,
    connection: _Connection,
    database: Optional[str],
    *,
    dialect: "SourceDialect",
    progress: Optional[Callable[[int, int], None]] = None,
    vanished_out: "Optional[list[str]]" = None,
    dotted_out: "Optional[list[str]]" = None,
) -> SourceInventory:
    """Assemble a :class:`SourceInventory` from one or all schemas.

    ``vanished_out`` collects the (qualified) tables and views that were listed but gone
    when read, and still gone when looked for again: not in the inventory, and reported
    so (dropped at that moment, or replaced by a statement still running).

    ``dotted_out`` collects the databases (MySQL) or schemas (PostgreSQL) read whose name
    holds a '.' and that hold a table or view, as named on the source: Evaluation reports
    those tables and views (:func:`~dsql_migrator.core.assessor.dotted_schema_findings`).

    For an engine whose ``database`` IS a schema (MySQL, ``dialect.database_is_schema``):
    when ``database`` is set, that single schema is reflected and its names are qualified
    with the database (single-database mode); when empty/``None``, every non-system schema
    is reflected, also ``schema.object``-qualified (cluster-wide mode). Both modes qualify,
    so the target always gets a ``CREATE SCHEMA`` and the database name survives the
    migration (a bare name would land in DSQL's default ``public``). For an engine whose schemas live
    INSIDE the connection database (PostgreSQL, ``database_is_schema`` False), every
    non-system schema of the connected database is reflected + qualified regardless (so a
    non-``public`` schema is never silently dropped). Structural reflection is
    dialect-agnostic; the ``dialect`` supplies the system schemas + engine enrichment.

    ``progress(tables_read, tables_total)`` is called after each table and after each
    schema's enrichment: the read is long on a large or remote source (several round trips
    per table), and the caller turns it into liveness, a visible count and stop points.
    """
    if database and dialect.database_is_schema:
        # Single-database mode (MySQL): reflect the connection's default schema, then
        # qualify every name with the selected database. Qualifying matters on the TARGET:
        # a bare name has no schema, so the conversion emits no CREATE SCHEMA and the
        # table lands in DSQL's default ``public`` -- losing the database name, colliding
        # any two source databases that share a table name, breaking an application that
        # queries ``ecommerce.orders``, and disagreeing with the CDC sink, which always
        # derives its target as ``<source db>.<table>`` (DebeziumEvents.resolveTable).
        # Cluster-wide mode has always qualified; this makes the two modes consistent.
        # ``enrich_db`` is the selected database.
        plans: list[tuple[Optional[str], str, bool]] = [(None, database, True)]
    else:
        # Reflect every non-system schema and qualify names. This is MySQL's cluster-wide
        # mode (blank database) AND the only mode for PostgreSQL (whose one connected
        # database holds many schemas -- public, app, ... -- all of which must migrate).
        plans = [
            (schema, schema, True)
            for schema in _user_schemas(
                inspector, dialect.system_schemas, connection=connection, dialect=dialect
            )
        ]

    all_tables: list[TableDef] = []
    all_views: list[ViewDef] = []
    all_triggers: list[ObjectRef] = []
    all_routines: list[ObjectRef] = []
    all_events: list[ObjectRef] = []

    read = [0]
    total = (
        sum(
            len(inspector.get_table_names(schema=reflect_schema))  # type: ignore[attr-defined]
            for reflect_schema, _, _ in plans
        )
        if progress is not None
        else 0
    )

    def _one_table() -> None:
        read[0] += 1
        progress(read[0], total)  # type: ignore[misc]  # only installed with progress

    for reflect_schema, enrich_db, qualify in plans:
        on_table = _one_table if progress is not None else None
        gone_tables: list[str] = []
        gone_views: list[str] = []
        # Read first: a partition child dropped mid-read (retention) is no lost table.
        partitions = dialect.partition_children(connection, reflect_schema or enrich_db)
        tables = _reflect_tables(inspector, schema=reflect_schema, on_table=on_table,
                                 vanished=gone_tables)
        views = _reflect_views(inspector, schema=reflect_schema, vanished=gone_views)
        if gone_tables or gone_views:
            # Look once more, with a fresh inspector (the first one caches its listings):
            # a relation replaced mid-read is back, and is read like any other -- as what
            # it is NOW (a table replaced by a same-named view is read as the view, once).
            fresh = inspect(connection)
            try:
                now_tables = set(fresh.get_table_names(schema=reflect_schema))  # type: ignore[attr-defined]
                now_views = set(fresh.get_view_names(schema=reflect_schema))  # type: ignore[attr-defined]
            except ReadOnlySourceError:
                raise
            except Exception:  # noqa: BLE001 - unlisted: look again as the same kind
                now_tables, now_views = set(gone_tables), set(gone_views)
            have = {t.name for t in tables} | {v.name for v in views}
            gone = [name for name in dict.fromkeys((*gone_tables, *gone_views)) if name not in have]
            as_tables = [name for name in gone if name in now_tables]
            as_views = [name for name in gone if name in now_views and name not in now_tables]
            still: list[str] = [n for n in gone if n not in now_tables and n not in now_views]
            tables.extend(
                _reflect_tables(fresh, schema=reflect_schema, names=as_tables, vanished=still)
            )
            views.extend(
                _reflect_views(fresh, schema=reflect_schema, names=as_views, vanished=still)
            )
            if vanished_out is not None:
                vanished_out.extend(
                    f"{enrich_db}.{name}" if qualify else name
                    for name in still
                    if name not in partitions
                )
        # Engine-specific enrichment (columns/indexes/partitions in place + stored
        # triggers/routines/events). No-ops for a dialect/connection without it.
        triggers, routines, events = dialect.enrich(
            connection, enrich_db, tables, views
        )
        if progress is not None:
            progress(read[0], total)
        # Relations with no plain-table/plain-view migration target that structural
        # reflection misses entirely (PostgreSQL materialized views + foreign tables,
        # relkinds 'm'/'f'). Carried as flagged views so Evaluation surfaces them
        # instead of dropping them; empty for engines/connections without them.
        views.extend(dialect.extra_relations(connection, enrich_db))

        if qualify:
            _qualify(enrich_db, tables, views, triggers, routines, events)
            # Every step splits a qualified name at its first '.', and the qualified names
            # alone cannot tell this case (my.db.orders: database my.db, table orders) from
            # a '.' inside a table name (shop.a.b: database shop, table a.b).
            if dotted_out is not None and "." in enrich_db and (tables or views):
                dotted_out.append(enrich_db)

        all_tables.extend(tables)
        all_views.extend(views)
        all_triggers.extend(triggers)
        all_routines.extend(routines)
        all_events.extend(events)

    return SourceInventory(
        tables=all_tables,
        views=all_views,
        triggers=all_triggers,
        routines=all_routines,
        events=all_events,
        # Database-scoped, so read once rather than per schema. The extension's own
        # objects were filtered out above; this is what keeps the fact reportable.
        extensions=dialect.list_extensions(connection),
        database_collation=dialect.database_collation(connection),
        sibling_databases=dialect.sibling_databases(connection),
        # Server-scoped too (G148): what an application session gets by default, which
        # Evaluation grades and the Evaluation screen shows. Best effort (empty on failure).
        server_settings=dialect.server_settings(connection),
    )


# How long one catalog read waits for a lock another session holds (an ALTER TABLE).
INTROSPECTION_LOCK_TIMEOUT_SECONDS = 5


class SourceLockTimeoutError(RuntimeError):
    """The source catalog read waited too long for a lock another session holds."""

    def __init__(self) -> None:
        super().__init__(
            "Could not read the source catalog: another session holds a lock on a table "
            "or view it reads (for example a running ALTER TABLE). Nothing was changed; "
            "run the evaluation again once that session finishes."
        )


def _limit_lock_waits(connection: object) -> None:
    """Bound this session's lock waits (a SET: no write, and accepted by RDS Proxy)."""
    name = getattr(getattr(connection, "dialect", None), "name", None)
    if name == "postgresql":
        statement = f"SET lock_timeout = '{INTROSPECTION_LOCK_TIMEOUT_SECONDS}s'"
    elif name == "mysql":
        statement = f"SET SESSION lock_wait_timeout = {INTROSPECTION_LOCK_TIMEOUT_SECONDS}"
    else:
        return
    connection.execute(text(statement))  # type: ignore[attr-defined]


def _is_lock_timeout(exc: BaseException) -> bool:
    """A PostgreSQL ``lock_not_available`` (55P03) or MySQL lock-wait timeout (1205)."""
    for candidate in (exc, getattr(exc, "orig", None)):
        if candidate is None:
            continue
        if getattr(candidate, "sqlstate", None) == "55P03":
            return True
        args = getattr(candidate, "args", ())
        if args and args[0] == 1205:
            return True
    return False


class SourceIntrospector:
    """Connects to a source database (MySQL or PostgreSQL) and extracts its inventory (read-only)."""

    def __init__(
        self,
        engine_factory: Optional[Callable[[SourceConnectionConfig], Engine]] = None,
    ) -> None:
        """Create an introspector.

        ``engine_factory`` builds a read-only-guarded SQLAlchemy engine for a
        connection config. The default targets MySQL via PyMySQL; tests may
        inject a factory to supply an alternative engine.
        """
        self._engine_factory = engine_factory or _default_engine_factory
        # The tables and views the last introspect() listed but found gone, twice (see
        # _assemble_inventory): read by Evaluation to say so, never persisted.
        self.last_vanished: list[str] = []
        # The databases (MySQL) or schemas (PostgreSQL) the last introspect() read whose
        # name holds a '.' (see _assemble_inventory): read by Evaluation, never persisted.
        self.last_dotted_schemas: list[str] = []

    def test_connection(
        self,
        conn: SourceConnectionConfig,
        *,
        redact: Optional[SecretValue] = None,
    ) -> ConnectionResult:
        """Validate connectivity and return a success/failure result.

        Implements Requirement 1.1. On failure the reason is returned with the
        plaintext credential redacted (Requirement 1.4 / 9.2 / Property 7).

        ``redact`` is the password the engine factory connects with. The caller passes
        it because only the caller holds it: the factory keeps the password in its own
        closure and ``conn`` never carries it, so without ``redact`` a driver error that
        echoes the credential would reach the operator verbatim. The value is used for
        the redaction only and is never stored on this instance.
        """
        from dsql_migrator.core.source_dialect import dialect_for

        dialect = dialect_for(conn.source_type)
        engine: Optional[Engine] = None
        try:
            engine = self._engine_factory(conn)
            with engine.connect() as connection:
                connection.execute(text("SELECT 1"))
                # Read source version metadata read-only so the UI can show the
                # source engine (e.g. Aurora MySQL / PostgreSQL version) on the
                # overview diagram. The dialect probes each version best-effort, so
                # a failure here never fails the connection test.
                versions = dialect.probe_versions(connection)
            return ConnectionResult(
                success=True,
                detail="Connection successful.",
                server_version=versions.server_version,
                engine_version=versions.engine_version,
                aurora_version=versions.aurora_version,
            )
        except Exception as exc:  # noqa: BLE001 - surfaced as a failure reason
            message = _sanitize_message(
                str(exc), redact.reveal() if redact is not None else None
            )
            reason = message or exc.__class__.__name__
            if conn.require_tls and any(t in reason.lower() for t in _TLS_NOT_OFFERED):
                reason = SOURCE_TLS_NOT_OFFERED
            elif (
                conn.require_tls
                and conn.source_type is SourceType.POSTGRES
                and "certificate verify failed" in reason.lower()
            ):
                reason = PG_ROOT_CERT_REFUSED
            return ConnectionResult(
                success=False,
                detail=f"Connection failed: {reason}",
            )
        finally:
            if engine is not None:
                engine.dispose()

    def introspect(
        self,
        conn: SourceConnectionConfig,
        *,
        progress: Optional[Callable[[int, int], None]] = None,
    ) -> SourceInventory:
        """Extract the source inventory (Requirements 1.2, 1.3).

        When ``conn.database`` is set, only that database/schema is reflected; when it
        is empty/``None``, the entire cluster is assessed (every non-system schema).
        Either way each object name is qualified as ``schema.object``, so names stay
        unique across databases AND the target keeps the source's schema layout instead
        of collapsing into DSQL's default ``public``. Tables/columns/PK/indexes/FK are collected via SQLAlchemy
        reflection; on MySQL, ``information_schema`` is queried per schema to
        enrich triggers, routines, AUTO_INCREMENT, and collation. All access is
        read-only (Property 1).

        The connection is AUTOCOMMIT: in one implicit transaction a PostgreSQL source held
        the share locks of every table a view reads (``pg_get_viewdef``), and a MySQL
        source its metadata locks, until the whole read ended -- minutes on a large
        schema, blocking the application's DDL -- and one failed statement poisoned the
        rest (25P02). A catalog read gains no consistency from one transaction anyway.
        It also waits at most :data:`INTROSPECTION_LOCK_TIMEOUT_SECONDS` for a lock: a
        catalog read of a table under a running ``ALTER TABLE`` otherwise waits for it
        (MySQL's default ``lock_wait_timeout`` is a year), silently, until the watchdog.
        ``progress`` is :func:`_assemble_inventory`'s.
        """
        from dsql_migrator.core.source_dialect import dialect_for

        dialect = dialect_for(conn.source_type)
        engine = self._engine_factory(conn)
        try:
            with engine.connect() as connection:
                connection = connection.execution_options(isolation_level="AUTOCOMMIT")
                _limit_lock_waits(connection)
                inspector = inspect(connection)
                vanished: list[str] = []
                self.last_vanished = vanished
                dotted: list[str] = []
                self.last_dotted_schemas = dotted
                try:
                    return _assemble_inventory(
                        inspector,
                        connection,
                        conn.database,
                        dialect=dialect,
                        progress=progress,
                        vanished_out=vanished,
                        dotted_out=dotted,
                    )
                except Exception as exc:
                    if _is_lock_timeout(exc):
                        raise SourceLockTimeoutError() from exc
                    raise
        finally:
            engine.dispose()

    def listing_gaps(
        self, conn: SourceConnectionConfig, databases: "list[str]"
    ) -> list[str]:
        """What the source user's privileges keep out of the inventory (one line per object
        kind), from the source dialect; ``[]`` when nothing is, or when it cannot be told.
        Read only (a ``SHOW GRANTS``); a failure is never an evaluation failure."""
        from dsql_migrator.core.source_dialect import dialect_for

        dialect = dialect_for(conn.source_type)
        try:
            engine = self._engine_factory(conn)
        except Exception:  # noqa: BLE001 - best effort
            return []
        try:
            with engine.connect() as connection:
                connection = connection.execution_options(isolation_level="AUTOCOMMIT")
                wanted = list(databases)
                if not conn.database and dialect.database_is_schema:
                    # Cluster-wide: every database the read reflected, not only those
                    # holding a table or view -- one holding just routines or events the
                    # user cannot list would otherwise never be named.
                    for schema in _user_schemas(
                        inspect(connection),
                        dialect.system_schemas,
                        connection=connection,
                        dialect=dialect,
                    ):
                        if schema not in wanted:
                            wanted.append(schema)
                if not wanted:
                    return []
                return list(dialect.listing_gaps(connection, wanted))
        except Exception:  # noqa: BLE001 - best effort
            return []
        finally:
            engine.dispose()

    def source_catalog(self, conn: SourceConnectionConfig) -> "Optional[PgCatalogFacts]":
        """Catalog facts the inventory does not carry, from the source dialect: for
        PostgreSQL, row-level security and standalone sequences
        (:class:`~dsql_migrator.core.catalog_postgres.PgCatalogFacts`).

        Read only, in autocommit, waiting at most
        :data:`INTROSPECTION_LOCK_TIMEOUT_SECONDS` for a lock (reading a sequence's value
        locks the sequence briefly). ``None`` when the engine has no such facts -- or when
        the source could not be read at all, which a PostgreSQL caller must report as
        "not checked", never as "nothing found".
        """
        from dsql_migrator.core.source_dialect import dialect_for

        dialect = dialect_for(conn.source_type)
        try:
            engine = self._engine_factory(conn)
        except Exception:  # noqa: BLE001 - unread; the caller says so
            return None
        try:
            with engine.connect() as connection:
                connection = connection.execution_options(isolation_level="AUTOCOMMIT")
                _limit_lock_waits(connection)
                return dialect.read_source_catalog(connection)
        except Exception:  # noqa: BLE001 - unread; the caller says so
            return None
        finally:
            engine.dispose()

    def fetch_object_definition(
        self,
        conn: SourceConnectionConfig,
        object_name: str,
        object_type: ObjectType,
    ) -> Optional[str]:
        """Fetch the CREATE definition (body) of a routine / trigger / event, read-only.

        Introspection captures only the NAME and kind of stored procedures, functions,
        triggers and events -- never their body (unlike views, whose definition IS
        collected) -- so a per-object AI question about one of these otherwise has no
        source code to reason over. This runs the engine's definition query ON DEMAND
        through the read-only-guarded engine and returns the raw definition text --
        MySQL ``SHOW CREATE {PROCEDURE|FUNCTION|TRIGGER|EVENT}``, or PostgreSQL
        ``pg_get_functiondef`` / ``pg_get_triggerdef`` from the catalog. Best-effort:
        returns ``None`` on any failure (missing privilege, dropped object, no core
        equivalent) so the caller falls back to name-only guidance. Read-only
        (Property 1); the source password is injected by the engine factory and never
        stored. The engine kind follows ``conn.source_type`` (the factory selects the
        MySQL vs PostgreSQL driver from it).
        """
        source_type = getattr(conn, "source_type", SourceType.MYSQL)
        ident = None
        if source_type is SourceType.MYSQL:
            ident = _quote_mysql_identifier(object_name)
            if ident is None:
                return None
        engine = self._engine_factory(conn)
        try:
            with engine.connect() as connection:
                if source_type is SourceType.POSTGRES:
                    return _pg_object_definition(connection, object_name, object_type)
                if ident is not None:
                    return _mysql_object_definition(connection, ident, object_type)
                return None
        except Exception:  # noqa: BLE001 - best-effort; caller falls back to name-only
            return None
        finally:
            engine.dispose()


_SHOW_CREATE_ESCAPES = {
    "0": "\0", "'": "'", '"': '"', "b": "\b", "n": "\n", "r": "\r", "t": "\t",
    "Z": "\x1a", "\\": "\\",
}


def _binary_default_may_be_cut(column: ColumnDef) -> bool:
    """Whether information_schema may have reported this BINARY/VARBINARY literal default
    short: MySQL 8 hex-encodes it only up to its FIRST 0x00 byte (live 8.0.42: BINARY(4)
    0x61006200 and 'ab' read ``0x61``/``0x6162``; VARBINARY 0x0100 reads ``0x01``). A
    full-width BINARY value is already exact. Only that MySQL 8 ``0x..`` form is
    restored: MySQL 5.7 reports raw bytes, and its SHOW CREATE TABLE replaces bytes that
    are not valid utf8 with ``?``, so neither is trusted (the converter decides)."""
    if column.default is None or column.default_is_expression:
        return False
    words = (column.mysql_type or "").strip().lower().split("(", 1)[0].split()
    base = words[0] if words else ""
    hex_form = re.fullmatch(r"(?i)0x((?:[0-9a-f]{2})*)", column.default)
    if base not in ("binary", "varbinary") or hex_form is None:
        return False
    if base == "varbinary":
        return True
    width = re.search(r"\(\s*(\d+)\s*\)", column.mysql_type or "")
    return len(hex_form.group(1)) < 2 * (int(width.group(1)) if width else 1)


def _binary_default_from_create(create_sql: str, column: ColumnDef) -> Optional[bytes]:
    """The exact bytes of ``column``'s DEFAULT as MySQL 8 SHOW CREATE TABLE prints it -- a
    ``0x..`` hex literal, or a quoted string with MySQL escapes (printed only when the
    bytes are valid utf8, so they re-encode exactly) -- or ``None``. The column name may
    be backtick-quoted, double-quoted (ANSI_QUOTES) or bare (sql_quote_show_create=OFF).
    Split on newlines only: MySQL escapes ``\\n`` inside a literal, while other line
    separators Python's splitlines() knows (form feed, U+2028, ...) stay raw in it."""
    prefixes = (
        "`" + column.name.replace("`", "``") + "` ",
        '"' + column.name.replace('"', '""') + '" ',
        column.name + " ",
    )
    for line in create_sql.split("\n"):
        stripped = line.lstrip()
        prefix = next((p for p in prefixes if stripped.startswith(p)), None)
        if prefix is None:
            continue
        match = re.search(
            r"\sDEFAULT\s+(0x[0-9A-Fa-f]*|'((?:[^'\\]|\\.|'')*)')", stripped[len(prefix) - 1:]
        )
        if match is None:
            return None
        if match.group(2) is None:
            return bytes.fromhex(match.group(1)[2:])
        text_value = re.sub(
            r"\\(.)|''",
            lambda m: "'" if m.group(0) == "''" else _SHOW_CREATE_ESCAPES.get(m.group(1), m.group(1)),
            match.group(2),
        )
        try:
            return text_value.encode("utf-8")
        except UnicodeEncodeError:
            return None
    return None


def _quote_mysql_name(name: str) -> str:
    """Backtick-quote one MySQL identifier part (backticks doubled), escaping ``:`` so a
    SQLAlchemy ``text()`` never reads it as a bind parameter."""
    return ("`" + name.replace("`", "``") + "`").replace(":", "\\:")


def _restore_cut_binary_defaults(
    connection: _Connection, database: str, tables: list[TableDef]
) -> None:
    """Replace a BINARY/VARBINARY literal default information_schema may have cut short
    (:func:`_binary_default_may_be_cut`) with its full value from SHOW CREATE TABLE.

    The restored value is written as ``x'..'`` -- a form information_schema never reports
    for MySQL 8 -- so the converter can tell an exact value from a ``0x..`` one that may
    still be cut (and warn about it). Read-only, one statement per table that has such a
    default (rare), never per row. Best-effort: an unparsable clause, or a value that does
    not extend what information_schema reported, keeps the reported value; a statement
    error does too, but a lost connection propagates (swallowing it left the next
    enrichment step failing with an unrelated PendingRollbackError).
    """
    for table in tables:
        columns = [c for c in table.columns if _binary_default_may_be_cut(c)]
        if not columns:
            continue
        ident = f"{_quote_mysql_name(database)}.{_quote_mysql_name(table.name)}"
        try:
            row = connection.execute(text(f"SHOW CREATE TABLE {ident}")).first()
            create_sql = str(row[1]) if row is not None else ""
        except Exception as exc:  # noqa: BLE001 - keep the information_schema value
            if getattr(connection, "invalidated", False) or is_source_transient_error(exc):
                raise
            _LOGGER.debug("SHOW CREATE TABLE %s failed; keeping reported defaults", ident, exc_info=True)
            continue
        for column in columns:
            full = _binary_default_from_create(create_sql, column)
            if full is None:
                continue
            reported = re.fullmatch(r"(?i)0x((?:[0-9a-f]{2})*)", column.default or "")
            if reported is None or not full.hex().startswith(reported.group(1).lower()):
                continue  # not an extension of what information_schema showed: distrust
            column.default = "x'" + full.hex().upper() + "'"


def _quote_mysql_identifier(name: str) -> Optional[str]:
    """Backtick-quote a (optionally schema-qualified) identifier for ``SHOW CREATE``.

    Returns ``None`` for anything unsafe -- a backtick / quote / semicolon, or a part
    that is not a plain identifier ``[\\w$]+``. The name comes from introspection (not
    user input), so this is defense-in-depth, keeping the interpolated ``SHOW CREATE``
    statement injection-proof.
    """
    import re

    if not name or "`" in name or '"' in name or ";" in name:
        return None
    parts = name.split(".")
    if not 1 <= len(parts) <= 2 or any(not re.fullmatch(r"[\w$]+", p) for p in parts):
        return None
    return ".".join(f"`{p}`" for p in parts)


def _mysql_object_definition(connection, ident: str, object_type: ObjectType) -> Optional[str]:
    """Return the MySQL ``SHOW CREATE`` body for one routine / trigger / event.

    Each ``SHOW CREATE`` is wrapped so a wrong-kind guess (a ``ROUTINE`` that is really
    a FUNCTION, tried as a PROCEDURE first) yields ``None`` instead of raising.
    """
    def _show(kind: str, column: str) -> Optional[str]:
        try:
            row = connection.execute(text(f"SHOW CREATE {kind} {ident}")).mappings().first()
            return row.get(column) if row else None
        except Exception:  # noqa: BLE001 - wrong kind / missing object -> None
            return None

    if object_type is ObjectType.PROCEDURE:
        return _show("PROCEDURE", "Create Procedure")
    if object_type is ObjectType.FUNCTION:
        return _show("FUNCTION", "Create Function")
    if object_type is ObjectType.ROUTINE:
        return _show("PROCEDURE", "Create Procedure") or _show("FUNCTION", "Create Function")
    if object_type is ObjectType.TRIGGER:
        return _show("TRIGGER", "SQL Original Statement")
    if object_type is ObjectType.EVENT:
        return _show("EVENT", "Create Event")
    return None


def _pg_object_definition(connection, object_name: str, object_type: ObjectType) -> Optional[str]:
    """Return the PostgreSQL definition for one function / procedure / trigger.

    Uses parameterized catalog queries (``pg_get_functiondef`` / ``pg_get_triggerdef``)
    -- the identifier is BOUND, never interpolated, so this is injection-proof. The name
    may be schema-qualified (``schema.name``); unqualified matches by name across
    schemas (first match). ``EVENT`` has no core PostgreSQL equivalent (that is a MySQL
    scheduled event), so it returns ``None``.
    """
    parts = object_name.split(".")
    schema = parts[0] if len(parts) == 2 else None
    name = parts[-1]

    def _one(sql: str, **params) -> Optional[str]:
        try:
            row = connection.execute(text(sql), params).first()
            return row[0] if row and row[0] else None
        except Exception:  # noqa: BLE001 - missing object / privilege -> None
            return None

    if object_type in (ObjectType.PROCEDURE, ObjectType.FUNCTION, ObjectType.ROUTINE):
        # pg_get_functiondef covers both functions (prokind 'f') and procedures ('p').
        #
        # Matched against the SAME four renderings a name can arrive in, rather than by
        # splitting on "." and comparing ``proname``: the inventory now carries the identity
        # ARGUMENTS (``schema.name(a integer)``) so overloads are distinguishable, and the
        # old ``proname = :name`` could never match that -- every PostgreSQL routine's body
        # came back empty, with the caller blaming a dropped object or a missing privilege.
        # Dot-splitting is wrong for a second reason: a schema-qualified ARGUMENT type
        # (``app.f(a app.hstore)``) has three dots' worth of parts.
        #
        # Comparing the whole string also keeps an overload asked for BY SIGNATURE resolving
        # to its own body; truncating at "(" instead would return an arbitrary overload.
        # ``to_regprocedure`` is not usable here -- it raises on an identity-argument string
        # that carries argument names or IN/OUT modes, which these do.
        # ``prokind IN ('f','p')`` is REQUIRED, not an optimisation: pg_get_functiondef
        # RAISES ``WrongObjectType`` for an aggregate ('a') or window ('w') routine, and that
        # error ABORTS THE TRANSACTION -- so one aggregate in the schema made every
        # SUBSEQUENT object-detail lookup on the same connection fail too, each reported with
        # the false "the object may have been dropped or you may lack permission". Verified
        # live: asking for the aggregate first turned a healthy neighbouring function's body
        # into None, while a fresh connection returned it fine.
        sql = (
            "SELECT pg_get_functiondef(p.oid) FROM pg_proc p "
            "JOIN pg_namespace n ON n.oid = p.pronamespace "
            "WHERE p.prokind IN ('f', 'p') AND CAST(:full AS text) IN ("
            "  p.proname,"
            "  n.nspname || '.' || p.proname,"
            "  p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ')',"
            "  n.nspname || '.' || p.proname"
            "    || '(' || pg_get_function_identity_arguments(p.oid) || ')')"
            " ORDER BY p.oid LIMIT 1"
        )
        return _one(sql, full=object_name)
    if object_type is ObjectType.TRIGGER:
        sql = (
            "SELECT pg_get_triggerdef(t.oid) FROM pg_trigger t "
            "JOIN pg_class c ON c.oid = t.tgrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE t.tgname = :name AND NOT t.tgisinternal"
            + (" AND n.nspname = :schema" if schema else "")
            + " LIMIT 1"
        )
        return _one(sql, name=name, **({"schema": schema} if schema else {}))
    return None


__all__ = [
    "SourceIntrospector",
    "ReadOnlySourceError",
    "is_write_or_ddl",
    "install_read_only_guard",
    "build_source_engine",
    "collect_triggers",
    "collect_routines",
    "collect_events",
    "enrich_columns",
    "enrich_index_types",
    "enrich_partitions",
]
