# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Read-only prerequisite probes wired to a session's live connections.

The pure prerequisite check functions live in
:mod:`dsql_migrator.core.prerequisites`; they take already-gathered facts. This
module supplies those facts by adapting the session's configured source/target
connections into the read-only :class:`SourceProbe` / :class:`TargetProbe` /
:class:`MskProbe` surfaces the :class:`PrerequisiteChecker` consumes.

Every probe is **read-only** (Property 1): the source adapter runs only
``SELECT 1`` / ``SHOW GLOBAL VARIABLES`` and the dialect's engine-specific grant
probe, and the target adapter only validates connectivity and reads the catalog.
Probe methods are
defensive: any access error is turned into a "not satisfied" result (a failing
:class:`ConnectionResult`, empty grants/variables, or ``None`` existence) so the
corresponding check reports a ``FAIL`` with actionable remediation rather than
crashing the run. Credential/token values never appear in returned detail
strings (Property 7).

MSK availability is the cdc-stack state the page already read
(:class:`CdcStackMskProbe`), not a call of its own. MSK is NOT a blocking prerequisite
-- it is created by the cdc-stack deployed on the Data Migration step, and the
connectors at Start CDC -- so an unavailable result surfaces as a non-blocking
``INFO`` (see ``check_msk_available``), not a failure.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Callable, Optional, Sequence

from sqlalchemy import text

from dsql_migrator.config import SecretValue
from dsql_migrator.core.models import (
    ConnectionResult,
    SourceConnectionConfig,
    SourceType,
    TargetConnectionConfig,
)
from dsql_migrator.core.prerequisites import PrerequisiteChecker
from dsql_migrator.core.target_connection import DsqlConnector
from dsql_migrator.core.target_introspector import (
    TargetIntrospector,
    target_column_types,
    target_required_columns_without_default,
)
from dsql_migrator.ui.connect import make_source_engine_factory

if TYPE_CHECKING:
    from dsql_migrator.core.catalog_postgres import RowSecurityFacts


# MySQL global variables relevant to the CDC binlog/GTID/retention prerequisite
# checks. ``binlog_expire_logs_seconds`` / ``expire_logs_days`` are the self-managed
# binlog-retention signals (RDS retention is read separately from
# ``mysql.rds_configuration`` -- see ``variables``).
_CDC_VARIABLES = (
    "log_bin",
    "binlog_format",
    "binlog_row_image",
    "binlog_row_value_options",
    "gtid_mode",
    "binlog_expire_logs_seconds",
    "expire_logs_days",
)


class SessionSourceProbe:
    """Read-only :class:`SourceProbe` over a session's source connection (any engine)."""

    def __init__(
        self,
        source_config: SourceConnectionConfig,
        source_password: Optional[SecretValue],
    ) -> None:
        """Bind the probe to one session's source config + in-memory password."""
        self._config = source_config
        self._engine_factory = make_source_engine_factory(source_password)

    def reachable(self) -> ConnectionResult:
        """Return whether the source is reachable and login succeeds (SELECT 1)."""
        try:
            engine = self._engine_factory(self._config)
            with engine.connect() as connection:
                connection.execute(text("SELECT 1"))
            return ConnectionResult(success=True, detail="Connected to the source.")
        except Exception as exc:  # noqa: BLE001 - surfaced as a failing check
            return ConnectionResult(
                success=False, detail=f"Source connection failed: {type(exc).__name__}"
            )

    def grants(self) -> list[str]:
        """Return the source user's privilege grant lines (empty on error).

        Delegates to the source dialect so the grant surface is engine-correct: MySQL
        reads ``SHOW GRANTS``; PostgreSQL (no ``SHOW GRANTS``) derives it from superuser
        status / ``role_table_grants``. A single MySQL statement run against PostgreSQL
        would error to empty and falsely FAIL the privilege prerequisite, blocking the
        Full Load on a perfectly-privileged PG source.
        """
        from dsql_migrator.core.source_dialect import dialect_for

        dialect = dialect_for(self._config.source_type)
        try:
            engine = self._engine_factory(self._config)
            with engine.connect() as connection:
                return dialect.probe_grants(connection)
        except Exception:  # noqa: BLE001 - treated as "no grants visible"
            return []

    def value_size_engine(self) -> object:
        """An engine for :meth:`oversized_values` over several tables. The caller disposes it."""
        return self._engine_factory(self._config)

    def oversized_values(
        self,
        table_name: str,
        columns: "Sequence[str]",
        *,
        limit_bytes: int,
        timeout_seconds: float,
        limits: "Optional[Mapping[str, int]]" = None,
        column_types: "Optional[Mapping[str, str]]" = None,
        engine: "Optional[object]" = None,
        should_cancel: "Optional[Callable[[], bool]]" = None,
    ) -> "Optional[dict[str, bool]]":
        """Whether any value in each column exceeds ITS limit. Read-only.

        Answers the one question the oversized-LOB finding tells the operator to check and
        that nothing in the tool could answer: does a value ALREADY exceed Aurora DSQL's
        per-value limit, so rows will be quarantined?

        ``limits`` gives each column its OWN ceiling (they differ by type: text/bytea/json
        are 1 MiB but varchar is 65535 bytes and char 4096); ``limit_bytes`` is the
        fallback for a column not listed. ``column_types`` gives each column's source type,
        which decides HOW it can be measured (see :meth:`_measured_expression`).

        Bounded three ways, because this is the only prerequisite that reads row DATA:
        * ``EXISTS (SELECT 1 ... WHERE octet_length(col) > :limit)`` -- the engine may stop
          at the FIRST offending row, so a table that HAS one answers immediately.
        * a per-statement timeout, so proving the ABSENCE of an offender on a very large
          table cannot stall the gate; a timeout returns ``None`` ("not determined"),
          never a pass.
        * one statement per column, each in its OWN transaction: the implicit transaction
          is ended (rolled back, the cap re-applied) before the next column, whether the
          previous statement failed or not. A failure must end it -- on PostgreSQL a failed
          statement aborts the transaction, so the FIRST failing column used to make every
          later one fail with ``InFailedSqlTransaction`` and an unmeasured column was
          reported inside a green PASS. A success must end it too: on MySQL the implicit
          REPEATABLE READ transaction otherwise holds one read view across all of a table's
          columns (up to one timeout each), pinning purge on the customer's source.

        The engine is built for this call and DISPOSED when it returns, so the pool's
        connection to the source is closed rather than left to garbage collection. A
        caller measuring several tables passes its own ``engine`` (one per pass), which is
        never disposed here. ``should_cancel`` is checked before each column: a cancelled
        pass stops after the current column, and the rest are simply not measured.

        On PostgreSQL ``octet_length`` has no json/jsonb overload (verified: ``function
        octet_length(jsonb) does not exist``), which is exactly how that cascade started, so
        those are measured as ``octet_length(col::text)``. That cast is PostgreSQL-only: a
        MySQL JSON column is measured as plain ``OCTET_LENGTH(col)`` (its utf8mb4
        serialization), because ``::`` does not parse on MySQL and the failure would be
        swallowed into "not determined" for every JSON column.

        A PostgreSQL inheritance parent is measured ``FROM ONLY`` (G25), decided by the same
        live catalog read the Full Load makes
        (:func:`~dsql_migrator.core.source_dialect.postgres.pg_reads_own_rows_only`): only its
        own rows are migrated into its table, and each child table's are the child's.

        Measures the UNCOMPRESSED byte length, which is an upper bound: DSQL's limit
        applies to the compressed size for the character and json types (outside a key), so
        a highly compressible value may still fit. Over-reporting in that direction is the
        safe side, and the check's remediation says so.

        A column is OMITTED from the answer when it could not be measured, so the caller
        reports not-determined for it rather than a pass. ``None`` means nothing at all
        could be established (no engine, or the connection itself failed).
        """
        from sqlalchemy import bindparam

        from dsql_migrator.core.source_dialect import dialect_for

        if not columns:
            return {}
        # Identifiers cannot be bind parameters; the names come from the tool's own
        # introspected inventory (never from user text), and are quoted by the source
        # dialect, for the engine and for text(): an embedded quote doubled, a ':' reaching
        # the source as written.
        is_postgres = self._config.source_type is SourceType.POSTGRES
        dialect = dialect_for(self._config.source_type)
        qualified = dialect.text_table(table_name)
        quote = dialect.text_identifier

        answer: dict[str, bool] = {}
        owns_engine = engine is None
        if owns_engine:
            try:
                engine = self._engine_factory(self._config)
            except Exception:  # noqa: BLE001 - advisory read
                return None
        try:
            with engine.connect() as connection:
                self._apply_statement_timeout(connection, timeout_seconds, is_postgres)
                # A PostgreSQL inheritance parent is measured FROM ONLY: the Full Load and
                # CDC move only its own rows, so a child table's value is the child's to
                # report. The Full Load's own rule (the dialect's reads_own_rows_only, one
                # live catalog read on PostgreSQL, none on MySQL -- G25); if it fails,
                # nothing is measured (not determined, never a guess).
                if dialect.reads_own_rows_only(connection, table_name):
                    qualified = f"ONLY {qualified}"
                for index, name in enumerate(columns):
                    if should_cancel is not None and should_cancel():
                        break
                    # If the previous column's transaction cannot be ended (the rollback
                    # itself failed -- a dropped connection), STOP: the next statement
                    # could run on a fresh connection without the cap, an unbounded scan
                    # of the source. The remaining columns are simply not measured, which
                    # the caller reports as not-determined, never as a pass.
                    if index and not self._end_column_transaction(
                        connection, timeout_seconds, is_postgres
                    ):
                        break
                    measured = self._measured_expression(
                        quote(name),
                        (column_types or {}).get(name, ""),
                        is_postgres=is_postgres,
                    )
                    statement = text(
                        "SELECT EXISTS (SELECT 1 FROM "
                        + qualified
                        + f" WHERE {measured} > :limit)"
                    ).bindparams(
                        bindparam("limit", (limits or {}).get(name, limit_bytes))
                    )
                    try:
                        row = connection.execute(statement).first()
                    except Exception:  # noqa: BLE001 - one column's failure only
                        # The next iteration ends this (aborted, on PostgreSQL)
                        # transaction before measuring anything else.
                        continue
                    if row is not None:
                        answer[name] = bool(row[0])
        except Exception:  # noqa: BLE001 - advisory read; never break the gate
            return answer or None
        finally:
            if owns_engine:
                try:
                    engine.dispose()
                except Exception:  # noqa: BLE001 - best effort; the answer stands
                    pass
        return answer or None

    def _end_column_transaction(
        self, connection: object, timeout_seconds: float, is_postgres: bool
    ) -> bool:
        """End one column's implicit transaction and re-arm the cap for the next.

        ``SET LOCAL`` is scoped to the transaction being rolled back, so the cap has to be
        re-applied or the remaining columns would run unbounded. Returns False when the
        rollback itself fails, so the caller stops instead of measuring uncapped.
        """
        try:
            connection.rollback()  # type: ignore[attr-defined]
        except Exception:  # noqa: BLE001 - the connection is gone; stop measuring
            return False
        self._apply_statement_timeout(connection, timeout_seconds, is_postgres)
        return True

    @staticmethod
    def _measured_expression(quoted: str, column_type: str, *, is_postgres: bool) -> str:
        """The byte-length expression to measure a column of ``column_type`` with.

        PostgreSQL: ``octet_length`` accepts text and bytea but has NO json/jsonb overload,
        so a jsonb column raised ``function octet_length(jsonb) does not exist`` -- the
        failure that aborted the whole probe transaction. Casting to text measures the
        document's serialized bytes, which is what the value costs on the target.

        MySQL: plain ``OCTET_LENGTH(col)`` for every type, JSON included. On a JSON column
        it measures MySQL's utf8mb4 serialization of the document whatever the connection
        charset -- the spaced form the Full Load reads and writes, and in practice an upper
        bound for the compact form CDC writes. ``CAST(col AS CHAR)`` is avoided because it
        follows ``character_set_connection``, and the PostgreSQL ``::text`` cast does not
        parse on MySQL at all (error 1064), which the per-column handler would swallow into
        "not determined" forever. The engine is an explicit argument, never inferred from
        the spelling of a function name.
        """
        if not is_postgres:
            return f"OCTET_LENGTH({quoted})"
        base = (column_type or "").strip().lower().split("(", 1)[0].strip()
        if base in {"json", "jsonb"}:
            return f"octet_length({quoted}::text)"
        return f"octet_length({quoted})"

    @staticmethod
    def _apply_statement_timeout(
        connection: object, timeout_seconds: float, is_postgres: bool
    ) -> None:
        """Cap how long one size probe may run. Best-effort; a failure is not fatal.

        Without it, proving that a very large table holds NO oversized value is an
        unbounded sequential scan on the customer's production source -- exactly the scan
        this project avoids. The timeout turns that into an honest "not determined".
        """
        millis = max(1, int(timeout_seconds * 1000))
        try:
            if is_postgres:
                connection.execute(text(f"SET LOCAL statement_timeout = {millis}"))  # type: ignore[attr-defined]
            else:
                # MySQL's optimizer hint unit is milliseconds too, but the session
                # variable is the portable form across 5.7/8.x.
                connection.execute(  # type: ignore[attr-defined]
                    text(f"SET SESSION MAX_EXECUTION_TIME = {millis}")
                )
        except Exception:  # noqa: BLE001 - best effort; the probe still runs
            pass

    def variables(self) -> dict[str, str]:
        """Return the CDC-relevant source variables (empty on error).

        The ``SHOW GLOBAL VARIABLES`` names are BOUND, not formatted into the
        statement. Nothing external can reach this list either way (it is a module
        constant), but these are VALUES -- unlike a schema/table name, which cannot be
        a bind parameter at all -- so binding is possible here, and doing it keeps the
        statement text a plain literal. tests/test_prerequisite_probes.py pins the
        placeholder count to _CDC_VARIABLES, so adding a variable cannot silently drop
        it from the query. The RDS-only ``binlog retention hours`` is read separately
        from ``mysql.rds_configuration`` and folded into the SAME map under the
        synthetic key ``rds_binlog_retention_hours`` (``"0"`` = the RDS row exists but
        is unset -> RDS purges aggressively), so the pure check reads one dict.
        """
        params = {f"v{index}": name for index, name in enumerate(_CDC_VARIABLES)}
        placeholders = ", ".join(f":v{index}" for index in range(len(_CDC_VARIABLES)))
        result: dict[str, str] = {}
        try:
            engine = self._engine_factory(self._config)
            with engine.connect() as connection:
                rows = connection.execute(
                    text(
                        "SHOW GLOBAL VARIABLES WHERE Variable_name "
                        f"IN ({placeholders})"
                    ),
                    params,
                ).fetchall()
            result = {str(row[0]): str(row[1]) for row in rows if len(row) >= 2}
        except Exception:  # noqa: BLE001 - treated as "variables unknown"
            result = {}
        # RDS-specific binlog retention (best-effort, SEPARATE try so a non-RDS source
        # -- where mysql.rds_configuration does not exist -- never wipes the vars above).
        try:
            engine = self._engine_factory(self._config)
            with engine.connect() as connection:
                rrows = connection.execute(
                    text(
                        "SELECT value FROM mysql.rds_configuration "
                        "WHERE name = 'binlog retention hours'"
                    )
                ).fetchall()
            if rrows:  # the row exists => this IS an RDS source
                raw = rrows[0][0]
                # NULL/empty => retention unset => RDS purges aggressively => risk ("0").
                result["rds_binlog_retention_hours"] = (
                    str(raw).strip() if raw is not None and str(raw).strip() else "0"
                )
        except Exception:  # noqa: BLE001 - not RDS / no access -> key absent
            pass
        # Aurora MySQL enhanced binlog (a STATUS variable; absent elsewhere), folded in
        # under the synthetic key ``aurora_enhanced_binlog_status`` for the start-point
        # fence check (G147). Best-effort and separate, like the RDS retention read.
        try:
            engine = self._engine_factory(self._config)
            with engine.connect() as connection:
                erows = connection.execute(
                    text("SHOW GLOBAL STATUS LIKE 'aurora_enhanced_binlog'")
                ).fetchall()
            for erow in erows:
                if len(erow) >= 2 and str(erow[0]).strip().lower() == "aurora_enhanced_binlog":
                    result["aurora_enhanced_binlog_status"] = str(erow[1]).strip()
        except Exception:  # noqa: BLE001 - not Aurora / no access -> key absent
            pass
        return result

    def cdc_prerequisites(self, table_names, *, publication_name="", slot_name=""):
        """Return the PostgreSQL CDC readiness facts, or None for a MySQL source.

        Delegates to the source dialect (read-only), mirroring :meth:`grants`: only
        ``PostgresSourceDialect`` gathers the logical-replication facts; MySQL returns
        None (it uses the binlog/GTID variable checks). Any connection failure degrades
        to None so the checks report "unknown" rather than crashing the gate.
        """
        from dsql_migrator.core.source_dialect import dialect_for

        dialect = dialect_for(self._config.source_type)
        try:
            engine = self._engine_factory(self._config)
            with engine.connect() as connection:
                return dialect.probe_cdc_prerequisites(
                    connection,
                    list(table_names),
                    publication_name=publication_name,
                    slot_name=slot_name,
                )
        except Exception:  # noqa: BLE001 - treated as "facts unknown"
            return None

    def inheritance_children(
        self, table_names: Sequence[str]
    ) -> "Optional[dict[str, tuple]]":
        """PostgreSQL: ``{table: (child count, first child names)}`` for each of
        ``table_names`` that is a plain table with inheritance (INHERITS) child tables -- the
        catalog read the CDC prerequisite makes (``cdc_pg_slot.read_inheritance_children``),
        for Full load only, which reads such a parent ``FROM ONLY`` too (G25). Read-only, one
        catalog statement. ``None`` for a MySQL source, or when the read fails."""
        if self._config.source_type is not SourceType.POSTGRES:
            return None
        from dsql_migrator.core.cdc_pg_slot import read_inheritance_children

        try:
            engine = self._engine_factory(self._config)
            try:
                with engine.connect() as connection:
                    rows = read_inheritance_children(connection, list(table_names))
            finally:
                engine.dispose()
        except Exception:  # noqa: BLE001 - advisory read: no row, never a crash
            return None
        return {table: (count, sample) for table, count, sample in rows}

    def row_security(
        self, table_names: Sequence[str]
    ) -> "Optional[RowSecurityFacts]":
        """PostgreSQL: which of ``table_names`` have row-level security enabled, with their
        policies and whether the source login is exempt from them
        (:class:`~dsql_migrator.core.catalog_postgres.RowSecurityFacts`) -- the catalog read
        Evaluation makes, live and for this run's login. Read-only. ``None`` for a MySQL
        source, or when the read fails."""
        if self._config.source_type is not SourceType.POSTGRES:
            return None
        from dsql_migrator.core.catalog_postgres import RowSecurityFacts
        from dsql_migrator.core.introspector import _limit_lock_waits
        from dsql_migrator.core.source_dialect import dialect_for

        try:
            engine = self._engine_factory(self._config)
            try:
                with engine.connect() as connection:
                    # Bounded like Evaluation's read: deparsing a policy locks its table,
                    # so behind an ALTER TABLE or VACUUM FULL this waited (and "Run
                    # checks" spun) until the other session let go. A timeout is "not
                    # read": the row says so instead of hanging.
                    connection = connection.execution_options(isolation_level="AUTOCOMMIT")
                    _limit_lock_waits(connection)
                    facts = dialect_for(self._config.source_type).read_row_security(
                        connection
                    )
            finally:
                engine.dispose()
        except Exception:  # noqa: BLE001 - advisory read: no row, never a crash
            return None
        if facts is None:
            return None
        wanted = set(table_names)
        return RowSecurityFacts(
            login=facts.login,
            tables=tuple(table for table in facts.tables if table.table in wanted),
        )


class SessionTargetProbe:
    """Read-only :class:`TargetProbe` over a session's Aurora DSQL target."""

    def __init__(
        self,
        target_config: TargetConnectionConfig,
        *,
        aws_profile: Optional[str] = None,
    ) -> None:
        """Bind the probe to one session's target config + global AWS profile."""
        self._config = target_config
        self._connector = DsqlConnector(target_config, aws_profile=aws_profile)
        self._introspector = TargetIntrospector(
            connector_factory=lambda conn: DsqlConnector(conn, aws_profile=aws_profile)
        )
        self._browsed = False
        self._browse_ok = False

    def reachable(self) -> bool:
        """Return whether the DSQL endpoint accepts a connection (SELECT 1)."""
        return self._connector.test_connection().success

    def iam_auth(self) -> ConnectionResult:
        """Return whether an IAM-token connection + ``SELECT 1`` succeeds."""
        return self._connector.test_connection()

    def relation_exists(self, qualified_name: str) -> Optional[bool]:
        """Return whether the target relation exists (browse once, then lookup).

        The catalog is browsed lazily on first call and cached. ``None`` when it could not
        be read: the schema-ready check then fails and says so, not that the table is missing.
        """
        if not self._browsed:
            self._browsed = True
            try:
                self._introspector.browse(self._config)
                self._browse_ok = True
            except Exception:  # noqa: BLE001 - reported as "could not read"
                self._browse_ok = False
        if not self._browse_ok:
            return None
        return self._introspector.object_exists(qualified_name)

    def required_columns_without_default(
        self, qualified_names: Sequence[str]
    ) -> Mapping[str, Sequence[str]]:
        """Return each table's NOT NULL / no-default / non-identity columns on the target.

        Read live from the DSQL catalog (not the browsed inventory, which does not
        carry column defaults), in one catalog query. No entry for a table that was not read:
        ``{}`` on any error, which the columns check reports.
        """
        try:
            return target_required_columns_without_default(
                qualified_names, connection_factory=self._connector.connect
            )
        except Exception:  # noqa: BLE001 - "not read", which the check says
            return {}

    def column_types(
        self, columns: Mapping[str, Sequence[str]]
    ) -> Mapping[str, Mapping[str, str]]:
        """Return the types the target holds now, in one catalog query; ``{}`` on any error."""
        try:
            return target_column_types(columns, connection_factory=self._connector.connect)
        except Exception:  # noqa: BLE001 - the reachability rows report an unreadable target
            return {}


class CdcStackMskProbe:
    """:class:`MskProbe` over the cdc-stack state the page already read.

    No AWS call of its own: the app's role may not list MSK clusters, and any cluster of the
    Region would have answered for this pipeline. ``phase`` is the page's cached stack phase
    (``None``: not read, or the read failed). A stack that is changing (``"unstable"``) gives
    neither answer for certain, so it is ``None`` too. MSK is not a blocking prerequisite
    (see ``check_msk_available``).
    """

    def __init__(self, phase: Optional[str]) -> None:
        self._phase = phase

    def cluster_available(self) -> Optional[bool]:
        """Whether the stack is deployed: its MSK cluster is part of it."""
        return {"absent": False, "infra": True, "running": True}.get(self._phase or "")

    def connect_available(self) -> Optional[bool]:
        """Whether the stack has its connectors: Start CDC creates them."""
        return {"absent": False, "infra": False, "running": True}.get(self._phase or "")


def build_prerequisite_checker(
    *,
    source_config: SourceConnectionConfig,
    source_password: Optional[SecretValue],
    target_config: TargetConnectionConfig,
    aws_profile: Optional[str] = None,
    cdc_stack_phase: Optional[str] = None,
) -> PrerequisiteChecker:
    """Wire a :class:`PrerequisiteChecker` from a session's live connections.

    Builds read-only source/target probes from the configured connections and an
    MSK probe over ``cdc_stack_phase``, the cdc-stack state the page last read
    (:class:`CdcStackMskProbe`). All probes are read-only (Property 1) and never expose
    credential values (Property 7).
    """
    return PrerequisiteChecker(
        source_probe=SessionSourceProbe(source_config, source_password),
        target_probe=SessionTargetProbe(target_config, aws_profile=aws_profile),
        msk_probe=CdcStackMskProbe(cdc_stack_phase),
    )


__all__ = [
    "SessionSourceProbe",
    "SessionTargetProbe",
    "CdcStackMskProbe",
    "build_prerequisite_checker",
]
