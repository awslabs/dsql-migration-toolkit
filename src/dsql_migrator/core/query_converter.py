# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Query (DML) converter: MySQL -> Aurora DSQL (PostgreSQL 16) + row-lock notes.

This module implements the :class:`QueryConverter` component (design.md section
"4. Query Converter"). It transpiles MySQL DML/SELECT statements to the
PostgreSQL dialect with ``sqlglot`` and notes each row-locking clause in the parsed
AST under Aurora DSQL's optimistic concurrency (Requirements 4.1, 4.2, 4.3, 4.4).

What it does:

- **Transpile** (Requirement 4.1): MySQL DML/SELECT is rendered in the
  ``postgres`` dialect. ``sqlglot`` already maps many idioms (MySQL-only
  functions such as ``IFNULL`` -> ``COALESCE``, ``CONCAT`` -> ``||``, and the
  ``LIMIT offset, count`` form -> ``LIMIT count OFFSET offset``). The
  ``INSERT ... ON DUPLICATE KEY UPDATE`` idiom is rewritten to
  ``INSERT ... ON CONFLICT DO UPDATE SET`` with ``VALUES(col)`` references
  rewritten to ``EXCLUDED.col``.
- **PostgreSQL source:** a statement in which nothing has to change for Aurora DSQL is
  returned as the user wrote it. One a rewrite changes is written again from its parse, and
  flagged when a literal, a parameter or a function call did not come through (see
  :func:`_rewrite_difference_warning`).
- **Parameters:** ``?`` and ``:name`` are kept, for the driver the application uses. When the
  converted statement takes its ``?`` values in another order (``LIMIT ?, ?``) or one of them
  twice, a MANUAL note gives the order to bind them in (see
  :func:`_parameter_order_warning`).
- **Reserved names:** an unquoted MySQL name that PostgreSQL reserves (``user``, ``end``,
  ``offset``, ``do``, ...), which Aurora DSQL refuses unquoted or, for ``user``, reads as
  the SQL function, is written quoted: in lower case, or as the Evaluation inventory spells
  the column, which then keeps the name it is written with as its label (``"User" AS
  user``). A label after ``AS`` is left as written (see
  :func:`_quote_postgres_reserved_names`). A query that starts with ``FROM``, as sqlglot
  reads one after a name MySQL 5.7 takes and 8.0 reserves (``SELECT id, lateral FROM t``),
  is refused as a parse error.
- **Time zone:** MySQL's ``SET time_zone = ...``, which Aurora DSQL has no parameter for, is
  written as its ``SET TIME ZONE`` (a fixed offset as an INTERVAL); one the conversion cannot
  write -- ``SET GLOBAL``, a variable, a ``SYSTEM`` the Evaluation inventory does not tell --
  is left as written and flagged, and one inside a transaction is flagged too: Aurora DSQL
  undoes it if the transaction does not commit (see :func:`_rewrite_time_zone`).
- **Session settings:** MySQL's ``SET NAMES utf8mb4`` is written ``SET client_encoding =
  'UTF8'`` and ``SET [SESSION] TRANSACTION ISOLATION LEVEL REPEATABLE READ`` ``SET SESSION
  CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ``; a MySQL setting Aurora
  DSQL has no parameter for (``sql_mode``, ``autocommit``, ``foreign_key_checks``, another
  isolation level, ...) is left as written and flagged with what to do instead (see
  :func:`_rewrite_session_settings`). A SET of several settings, which Aurora DSQL's SET does
  not take, is written as one SET per setting, each converted or flagged on its own, also
  after a stored program's body; one in a body is the program's, and is left as written (see
  :func:`_split_settings`).
- **Chained transactions:** a chained ``COMMIT`` / ``ROLLBACK`` (``AND CHAIN``), which Aurora
  DSQL refuses, is written as two statements, ``COMMIT; BEGIN`` / ``ROLLBACK; BEGIN``, also
  after a stored program's body; one in a body is the program's, and is left as written (see
  :func:`_rewrite_transaction_chains`).
- **Row locks** (Requirement 4.2): Aurora DSQL runs ``SELECT ... FOR UPDATE`` (with
  any WHERE clause, across joins) and ``FOR KEY SHARE`` but takes no locks: it checks
  the selected rows at COMMIT and fails the transaction with SQLSTATE 40001 on a
  conflict. Each locking clause gets one MANUAL note that says so. ``FOR SHARE``
  (MySQL's ``LOCK IN SHARE MODE``) and ``FOR NO KEY UPDATE``, which Aurora DSQL
  refuses, are written ``FOR UPDATE``; ``SKIP LOCKED`` and ``NOWAIT``, which it accepts
  with no effect, are kept and noted; and a MySQL lock that PostgreSQL's own rules
  refuse as written (in a set operation, with an aggregate, over a derived table it
  would lock, on the nullable side of an outer join) is flagged with the rewrite to
  use (see :func:`_row_lock_warnings`). A table lock (MySQL's ``LOCK TABLES`` /
  ``UNLOCK TABLES``, PostgreSQL's ``LOCK``), a ``DECLARE ... CURSOR`` and a PostgreSQL
  advisory-lock call, none of which Aurora DSQL has, are kept as written with a MANUAL
  note on what to do instead (see :func:`_lock_statement_warnings`).
- **DDL column types:** a CREATE TABLE / ALTER TABLE column's type is written as Schema
  Conversion writes it, with that step's note where it gives one (MySQL's unsigned and
  3-byte integers, YEAR, BIT, ENUM, ... -- sqlglot wrote them under its own type names, which
  Aurora DSQL refuses; a PostgreSQL array column, which Aurora DSQL has no column type for,
  is jsonb). Only a table's column: a function's parameter or a SELECT's column definition
  list keeps its array, a value Aurora DSQL supports. A MySQL-only clause is left out where
  it has no meaning on Aurora DSQL (ENGINE, CHARSET, storage options) and flagged where it
  does (an index inside the table, ON UPDATE, MODIFY COLUMN; see :func:`_rewrite_mysql_ddl`
  and :func:`_rewrite_pg_ddl`). ALTER TABLE takes what Aurora DSQL's takes: an ADD COLUMN's
  constraint (NOT NULL, DEFAULT, ...) is flagged, and an ADD CONSTRAINT's CHECK or FOREIGN
  KEY is written NOT VALID (see :func:`_add_constraint_warnings`). A PostgreSQL serial or
  identity column is a bigint identity with its CACHE, as Schema Conversion writes a key.
- **Statements Aurora DSQL refuses:** a MERGE, a TRUNCATE, a temporary table, a table
  created from a query, a materialized view, a sequence without CACHE 1 or at least 65536 (see :func:`_refused_statement_warnings`), MySQL's DROP
  INDEX / PRIMARY KEY inside ALTER TABLE and ALTER COLUMN ... SET NOT NULL are left as written
  with a MANUAL note on what to write instead; MySQL's DROP FOREIGN KEY is written DROP
  CONSTRAINT.
- **CREATE INDEX:** every CREATE [UNIQUE] INDEX is written CREATE [UNIQUE] INDEX ASYNC, the
  only form Aurora DSQL takes (an ASYNC already there is kept: sqlglot read it as the index's
  name), without the parts Aurora DSQL refuses and its index does not need -- CONCURRENTLY,
  ON ONLY, USING btree, ASC / DESC, COLLATE, an operator class, WITH (...), TABLESPACE, and
  MySQL's USING BTREE / HASH, ALGORITHM and LOCK -- with one Automatic note on how the build
  runs. A non-btree method (written as a btree), more than 8 key columns, a MySQL prefix key
  part (written over the whole column), a MySQL FULLTEXT / SPATIAL index and an index name
  with a schema get a MANUAL note, in Schema Conversion's words where it has them (see
  :func:`_without_refused_index_parts` and :func:`_rewrite_create_index`).
- **No silent data loss** (Requirement 4.3 / Property 6): unparseable SQL, or an
  idiom that cannot be converted losslessly (such as ``ON DUPLICATE KEY UPDATE``
  whose conflict target columns are unknown), is never silently dropped. It is
  flagged for manual review and the original SQL is always returned.
- **Side-by-side pair** (Requirement 4.4): every result carries both the
  ``original_sql`` and the ``converted_sql`` (``None`` only when the statement
  could not be parsed/rendered at all) so the two can be compared. A PostgreSQL statement
  the converter could not read is still testable on the target as written when it is one
  SELECT (planned with EXPLAIN only) or one DDL (a rolled-back dry run): its kind is told
  from its tokens (see :func:`classify_as_written`).

Classification mapping: results and warnings reuse the shared
:class:`~dsql_migrator.core.models.Classification` enum to stay consistent with
the assessor and the schema converter's ``ConversionWarning``. The design's
``MANUAL_REVIEW`` status maps to :attr:`Classification.MANUAL` (a human must
review/complete the conversion); statements with no findings are
:attr:`Classification.AUTO`.

Security: input SQL is treated as untrusted (Requirement 9.4). It is only parsed
and transpiled with ``sqlglot``; it is never executed or evaluated.

This converter has no primary-key knowledge, and its row-lock notes need none: what
Aurora DSQL does with a locking clause -- check the selected rows at COMMIT -- does not
depend on the key the query filters by.
"""

from __future__ import annotations

import re
from collections import Counter
from enum import Enum
from typing import Any, Callable, Mapping, NamedTuple, Optional, Sequence

import sqlglot
from sqlglot import exp
from sqlglot.dialects.postgres import Postgres
from sqlglot.tokens import Token, TokenType
from pydantic import BaseModel, ConfigDict, Field

from dsql_migrator.core.models import Classification, SourceType
from dsql_migrator.core.mysql_view_sql import (
    _COMMA_JOIN,
    MYSQL_EXPRESSION_DIALECT,
    ROLLUP_NOTE,
    _IsAfterComparison,
    inline_having_aliases,
    mysql_bit_string_note,
    mysql_rounds_conditions,
    parenthesize_mysql_operators,
    rewrite_mysql_expressions,
    rewrite_unsupported_lock_strength,
    rewrite_with_rollup,
    row_lock_refusal,
    unquote_json_extracts,
)
from dsql_migrator.core.pg_names import PG_RESERVED_WORDS, pg_fold_unquoted
from dsql_migrator.core.source_time_zone import (
    UNREAD_ZONE,
    SourceZone,
    _is_tzdata_name,
    resolve_source_zone,
)

_POSTGRES = "postgres"


class StatementKind(str, Enum):
    """The category of a parsed SQL statement (drives what is safe to test-run).

    The Query Playground only ever probes the target non-destructively, and what
    "non-destructive" means depends on the statement:

    - ``SELECT`` -- a read; safe to validate against the live target with
      ``EXPLAIN`` (returns a plan, not data, and never writes).
    - ``DML`` -- ``INSERT`` / ``UPDATE`` / ``DELETE`` / ``REPLACE``; mutates data,
      so it is NEVER executed against the (production) target -- converted and
      analyzed only.
    - ``DDL`` -- ``CREATE`` / ``ALTER`` / ``DROP`` / ``TRUNCATE``; executable as a
      dry run inside a transaction that is always rolled back, so it proves the
      statement is accepted by DSQL without persisting anything.
    - ``OTHER`` -- anything else (e.g. ``SET``, ``SHOW``, transaction control such as
      ``BEGIN`` or ``SAVEPOINT``, or a statement that could not be parsed); not test-run.
    """

    SELECT = "SELECT"
    DML = "DML"
    DDL = "DDL"
    OTHER = "OTHER"


# sqlglot expression types that represent data-mutating DML and schema DDL. A MERGE writes
# too, and its WHEN MATCHED THEN DELETE is no Delete node: without it here, a MERGE whose
# USING is a subquery or a CTE read as a SELECT (it holds one), and Test on target's EXPLAIN
# ANALYZE ran its DELETE.
_DML_TYPES: tuple[type[exp.Expression], ...] = (
    exp.Insert,
    exp.Update,
    exp.Delete,
    exp.Merge,
)
_DDL_TYPES: tuple[type[exp.Expression], ...] = (
    exp.Create,
    exp.Alter,
    exp.Drop,
    exp.TruncateTable,
)


# Leading keywords used to classify a statement sqlglot could only parse as an
# opaque ``Command`` (unsupported-syntax fallback, e.g. MySQL ``REPLACE INTO``).
# Erring toward the mutating/DDL buckets here keeps such a statement OUT of the
# read-only test-run path.
_COMMAND_DML_KEYWORDS = frozenset({"REPLACE", "INSERT", "UPDATE", "DELETE", "MERGE", "LOAD"})
_COMMAND_DDL_KEYWORDS = frozenset(
    {"CREATE", "ALTER", "DROP", "TRUNCATE", "RENAME"}
)


def _classify_command(tree: exp.Command) -> StatementKind:
    """Classify an opaque ``Command`` by its leading keyword (conservative)."""
    keyword = (tree.name or "").strip().upper()
    if keyword in _COMMAND_DML_KEYWORDS:
        return StatementKind.DML
    if keyword in _COMMAND_DDL_KEYWORDS:
        return StatementKind.DDL
    return StatementKind.OTHER


def classify_statement(tree: exp.Expression) -> StatementKind:
    """Classify a parsed statement into a :class:`StatementKind`.

    Inspects only the parsed ``sqlglot`` AST (never executes anything). A
    top-level ``SELECT`` (including one wrapped in a CTE/``WITH`` or set
    operation, or a parenthesized subquery) is ``SELECT``; data-mutating verbs
    are ``DML``; schema verbs are ``DDL``; everything else is ``OTHER``. A
    statement sqlglot can only parse as an opaque ``Command`` (e.g. MySQL
    ``REPLACE INTO``) is classified by its leading keyword, erring toward
    DML/DDL so it is never sent down the read-only test-run path.
    """
    if isinstance(tree, _DML_TYPES):
        return StatementKind.DML
    if isinstance(tree, _DDL_TYPES):
        return StatementKind.DDL
    if isinstance(tree, exp.Command):
        return _classify_command(tree)
    if isinstance(tree, exp.Block):
        # Several statements, all sent to the target with the first: a SELECT only when
        # each one is (SELECT 1; CALL p() ran the CALL under the SELECT's EXPLAIN).
        kinds = {  # an empty statement (;;) is None
            classify_statement(statement) for statement in tree.expressions if statement
        }
        if kinds == {StatementKind.SELECT}:
            return StatementKind.SELECT
        return StatementKind.DML if StatementKind.DML in kinds else StatementKind.OTHER
    # A SELECT may be wrapped: WITH (cte) -> the inner Select, a UNION (SetOperation),
    # or a parenthesized subquery. Treat any statement that ultimately reads as
    # SELECT, but only when it is NOT a DML/DDL (guarded above).
    if isinstance(tree, (exp.Select, exp.Union, exp.Subquery)) or (
        tree.find(exp.Select) is not None and tree.find(*_DML_TYPES, *_DDL_TYPES) is None
    ):
        # A SELECT that writes is no read: a data-modifying CTE (WITH d AS (DELETE ...
        # RETURNING *) SELECT ...) is DML, and SELECT ... INTO creates a table, so it is
        # tested as DDL is, in a transaction rolled back. Read as a SELECT, Test on target's
        # EXPLAIN ANALYZE ran the DELETE, or created the table, on the target.
        if tree.find(*_DML_TYPES) is not None:
            return StatementKind.DML
        if any(_into_creates_table(into) for into in tree.find_all(exp.Into)):
            return StatementKind.DDL
        return StatementKind.SELECT
    return StatementKind.OTHER


def _into_creates_table(into: exp.Into) -> bool:
    """Whether ``SELECT ... INTO`` names a table, which it creates. MySQL's ``INTO @x`` sets
    a user variable and creates nothing: it stays a SELECT, as it was, and Aurora DSQL refuses
    the ``@x`` as a syntax error before EXPLAIN runs anything."""
    target = into.this
    return isinstance(target, exp.Table) and isinstance(target.this, exp.Identifier)


# Warning codes. Plain string constants (not an enum) keep the result model
# minimal while still letting callers/tests branch on the kind of finding.
CODE_PARSE_ERROR = "PARSE_ERROR"
CODE_RENDER_ERROR = "RENDER_ERROR"
CODE_ON_DUPLICATE_KEY_UPDATE = "ON_DUPLICATE_KEY_UPDATE"
# A row-locking clause Aurora DSQL runs under optimistic concurrency (FOR UPDATE, FOR KEY
# SHARE): checked at COMMIT, retried on 40001.
CODE_ROW_LOCK_OCC = "ROW_LOCK_OCC"
# FOR SHARE / LOCK IN SHARE MODE / FOR NO KEY UPDATE, which Aurora DSQL refuses, written
# FOR UPDATE.
CODE_ROW_LOCK_REWRITTEN = "ROW_LOCK_REWRITTEN"
# SKIP LOCKED, which Aurora DSQL accepts with nothing locked to skip.
CODE_SKIP_LOCKED = "SKIP_LOCKED"
# A MySQL row lock PostgreSQL's locking rules, and so Aurora DSQL, refuse as written.
CODE_ROW_LOCK_REFUSED = "ROW_LOCK_REFUSED"
# MySQL's LOCK TABLES / UNLOCK TABLES or PostgreSQL's LOCK: Aurora DSQL has no table locks.
CODE_TABLE_LOCK = "TABLE_LOCK"
# A call to PostgreSQL's pg_advisory_* / pg_try_advisory_*: Aurora DSQL has no advisory locks.
CODE_ADVISORY_LOCK = "ADVISORY_LOCK"
# DECLARE ... CURSOR: Aurora DSQL has no server-side cursors.
CODE_DECLARE_CURSOR = "DECLARE_CURSOR"
# JSON_UNQUOTE that wraps something other than JSON_EXTRACT (no direct PG
# equivalent), left as-is and flagged for manual review.
CODE_JSON_UNQUOTE_UNSUPPORTED = "JSON_UNQUOTE_UNSUPPORTED"
# An unquoted table/column name with upper-case ASCII letters (a MySQL source).
CODE_MIXED_CASE_NAME = "MIXED_CASE_NAME"
# An unquoted mixed-case select-list alias: the result column's label is folded.
CODE_MIXED_CASE_LABEL = "MIXED_CASE_LABEL"
# A name quoted in one place and not in another (`O`.id over orders O).
CODE_QUOTE_MISMATCH = "QUOTE_MISMATCH"
# Two unquoted table aliases that differ only by case, in one scope or nested ones.
CODE_CASE_ONLY_ALIASES = "CASE_ONLY_ALIASES"
# A qualified column MySQL reads from an outer alias, past an inner one of the same name
# that lacks the column -- where Aurora DSQL stops, and fails.
CODE_SHADOWED_ALIAS = "SHADOWED_ALIAS"
# A NATURAL JOIN of a source the statement defines and a table whose columns its labels may
# match only by case: MySQL joins on them, Aurora DSQL may not.
CODE_NATURAL_JOIN_CASE = "NATURAL_JOIN_CASE"
# MySQL's multi-table UPDATE / DELETE (UPDATE ... JOIN, DELETE t FROM ... JOIN).
CODE_MULTI_TABLE_DML = "MULTI_TABLE_DML"
# A MySQL-only DML clause Aurora DSQL has no syntax for: DELETE / UPDATE ... ORDER BY /
# LIMIT, the IGNORE modifier, REPLACE, a PARTITION (p) selection.
CODE_MYSQL_ONLY_DML = "MYSQL_ONLY_DML"
# A MySQL-only SELECT clause Aurora DSQL has no form for: SQL_CALC_FOUND_ROWS, a
# PARTITION (p) selection, MySQL 5.7's SQL_CACHE.
CODE_MYSQL_ONLY_SELECT = "MYSQL_ONLY_SELECT"
# MySQL's SET_VAR optimizer hint, left out: Aurora DSQL does not apply its setting.
CODE_OPTIMIZER_HINT = "OPTIMIZER_HINT"
# MySQL's GROUP BY ... WITH ROLLUP, written GROUP BY ROLLUP (...): check its result.
CODE_WITH_ROLLUP = "WITH_ROLLUP"
# A MySQL user variable (@x, @x := ...): Aurora DSQL has none.
CODE_USER_VARIABLE = "USER_VARIABLE"
# MySQL's EXPLAIN / DESCRIBE, which is written DESCRIBE: Aurora DSQL has no such statement.
CODE_EXPLAIN_STATEMENT = "EXPLAIN_STATEMENT"
# A MySQL SET time_zone the conversion cannot write as Aurora DSQL's SET TIME ZONE (SYSTEM,
# a variable, SET GLOBAL, ...): Aurora DSQL has no time_zone parameter.
CODE_TIME_ZONE = "TIME_ZONE"
# A MySQL session SET Aurora DSQL has no form for (sql_mode, autocommit, foreign_key_checks,
# another isolation level, ...), left as written.
CODE_SESSION_SETTING = "SESSION_SETTING"
# MySQL's COMMIT / ROLLBACK ... RELEASE, written without its RELEASE: Aurora DSQL has no
# option that closes the connection, so the application closes it.
CODE_CONNECTION_RELEASE = "CONNECTION_RELEASE"
# MySQL's SET NAMES utf8mb4 COLLATE x, written SET client_encoding = 'UTF8', has no COLLATE:
# Aurora DSQL compares text by its C collation. For information (Automatic), no action needed.
CODE_COLLATION_LEFT_OUT = "COLLATION_LEFT_OUT"
# A PostgreSQL source's COLLATE "en_US": Aurora DSQL has only C, POSIX and default.
CODE_COLLATION_REFUSED = "COLLATION_REFUSED"
# A MySQL call the conversion leaves as written (a MySQL-only or user function): it fails
# on Aurora DSQL unless the function exists there.
CODE_UNTRANSLATED_CALL = "UNTRANSLATED_CALL"
# A DATE_FORMAT / STR_TO_DATE specifier Aurora DSQL has no pattern for.
CODE_UNMAPPED_DATE_FORMAT = "UNMAPPED_DATE_FORMAT"
# A MySQL expression whose result Aurora DSQL computes differently (STR_TO_DATE on a value
# that does not match, a format read at run time, ...).
CODE_MYSQL_SEMANTICS = "MYSQL_SEMANTICS"
# A PostgreSQL source's bit string (B'101', X'1F'), or a MySQL bit-value or hexadecimal
# literal whose meaning the statement does not tell: Aurora DSQL has no bit type.
CODE_BIT_STRING = "BIT_STRING"
# A DDL column type written as Schema Conversion writes it, with that step's note: a MySQL
# TINYINT(1), BIT, YEAR, TIME, ENUM, SET or spatial column, a PostgreSQL array, range, money,
# xml, bit or geometric column, a PostgreSQL serial or identity (a bigint identity with CACHE).
CODE_COLUMN_TYPE = "COLUMN_TYPE"
# A MySQL-only CREATE / ALTER TABLE clause: AUTO_INCREMENT, an index inside CREATE TABLE, ON
# UPDATE, a COLLATE, DROP INDEX / FOREIGN KEY / PRIMARY KEY, a statement the converter could
# read only as written.
CODE_MYSQL_ONLY_DDL = "MYSQL_ONLY_DDL"
# A column change Aurora DSQL's ALTER TABLE has no form for: MySQL's MODIFY / CHANGE COLUMN,
# ALTER COLUMN ... TYPE / SET NOT NULL, an ADD COLUMN with a constraint (NOT NULL, DEFAULT, a
# serial's identity, ...).
CODE_ALTER_COLUMN = "ALTER_COLUMN"
# ALTER TABLE ... ADD CONSTRAINT as Aurora DSQL takes it: a CHECK or FOREIGN KEY only NOT VALID
# (added), a UNIQUE only over a unique index, a PRIMARY KEY only in CREATE TABLE.
CODE_ADD_CONSTRAINT = "ADD_CONSTRAINT"
# A MERGE: Aurora DSQL has none (0A000, unsupported statement type).
CODE_MERGE = "MERGE"
# A TRUNCATE: Aurora DSQL has none.
CODE_TRUNCATE = "TRUNCATE"
# A temporary table or view (CREATE TEMPORARY ..., SELECT ... INTO TEMP): Aurora DSQL has none.
CODE_TEMPORARY_TABLE = "TEMPORARY_TABLE"
# A sequence's CACHE Aurora DSQL refuses: none stated, or one between 2 and 65535.
CODE_SEQUENCE_CACHE = "SEQUENCE_CACHE"
# A table created from a query (CREATE TABLE ... AS, MySQL's CREATE TABLE ... SELECT, SELECT
# ... INTO a table): Aurora DSQL has none (0A000, "unsupported statement: CreateTableAs").
CODE_CREATE_TABLE_AS = "CREATE_TABLE_AS"
# A materialized view: Aurora DSQL has none (refused as CreateTableAs too).
CODE_MATERIALIZED_VIEW = "MATERIALIZED_VIEW"
# A stored program Aurora DSQL does not run as it is: a MySQL procedure or function (its body is
# MySQL's procedural SQL), a PostgreSQL aggregate, event trigger, TRUNCATE trigger or routine in
# a language other than SQL and PL/pgSQL.
CODE_STORED_PROGRAM = "STORED_PROGRAM"
# A PostgreSQL statement the converter could not read, which Test on target sends as written.
# For information (Automatic), no action needed.
CODE_TEST_AS_WRITTEN = "TEST_AS_WRITTEN"
# A CREATE [UNIQUE] INDEX written CREATE [UNIQUE] INDEX ASYNC, the only form Aurora DSQL takes,
# without the parts it refuses and does not need (CONCURRENTLY, USING btree, ASC / DESC, ...).
# For information (Automatic), no action needed.
CODE_INDEX_ASYNC = "INDEX_ASYNC"
# A CREATE INDEX Aurora DSQL builds another way, or refuses: a non-btree method written as a
# btree, more than 8 key columns, a MySQL prefix key part written over the whole column, a
# MySQL FULLTEXT / SPATIAL index, an index name with a schema.
CODE_INDEX_FORM = "INDEX_FORM"
# ? parameters the converted statement takes in another order than the source's, or twice.
CODE_PARAMETER_ORDER = "PARAMETER_ORDER"
# A PostgreSQL statement written again that lost or gained a literal, a parameter or a
# function call, which no rewrite of the converter asks for.
CODE_REWRITE_DIFFERENCE = "REWRITE_DIFFERENCE"

# sqlglot underlines the token a ParseError stops at with terminal escape codes
# (``c_cidr >\x1b[4m>=\x1b[0m c_inet``), which a notice shows as raw characters.
_ANSI_ESCAPE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")


def sqlglot_error_text(exc: BaseException) -> str:
    """``str(exc)`` without the terminal escape codes sqlglot puts in an error's text, for a
    message a user reads."""
    return _ANSI_ESCAPE.sub("", str(exc))

# Severity ordering used to derive the overall result classification from its
# warnings (higher value is more severe). Matches the assessor's convention.
_SEVERITY: dict[Classification, int] = {
    Classification.AUTO: 0,
    Classification.MANUAL: 1,
    Classification.UNSUPPORTED: 2,
}


class QueryWarning(BaseModel):
    """A structured finding about a single converted query.

    Mirrors the schema converter's ``ConversionWarning`` shape but is
    query-specific. ``code`` is one of the module ``CODE_*`` constants and lets
    callers branch on the kind of finding (row lock, unconvertible
    idiom, parse failure). ``classification`` reuses the shared
    :class:`Classification` enum (``MANUAL`` for the design's ``MANUAL_REVIEW``).
    """

    model_config = ConfigDict(extra="forbid")

    code: str = Field(min_length=1, description="Stable warning code (CODE_* constant).")
    classification: Classification = Field(
        description="Severity: MANUAL (review) or UNSUPPORTED (redesign)."
    )
    message: str = Field(min_length=1, description="Human-readable reason (English).")


class QueryConversionResult(BaseModel):
    """The converted form of one query plus its warnings (Requirement 4.4).

    ``converted_sql`` holds the PostgreSQL-dialect SQL alongside the unchanged
    ``original_sql`` so the two can be shown side by side. ``converted_sql`` is
    ``None`` only when the statement could not be parsed or rendered at all; in
    that case the original SQL is still returned and a warning explains why
    (Property 6: no silent data loss). ``classification`` is the most severe
    warning classification, or ``AUTO`` when there are no warnings.
    """

    model_config = ConfigDict(extra="forbid")

    original_sql: str = Field(min_length=1, description="The unmodified input SQL.")
    converted_sql: Optional[str] = Field(
        default=None,
        description="PostgreSQL-dialect SQL, or None when conversion was not possible.",
    )
    classification: Classification = Field(
        description="Overall classification: AUTO, MANUAL (review), or UNSUPPORTED."
    )
    statement_kind: StatementKind = Field(
        default=StatementKind.OTHER,
        description="Statement category (SELECT/DML/DDL/OTHER) for safe test-run.",
    )
    test_as_written: bool = Field(
        default=False,
        description=(
            "A PostgreSQL statement the converter could not read (converted_sql is None) "
            "that Test on target can still send unchanged: one SELECT (plan-only EXPLAIN) or "
            "DDL (dry run rolled back), its kind told from its tokens "
            "(classify_as_written)."
        ),
    )
    warnings: list[QueryWarning] = Field(default_factory=list)


# What may lead a statement tested as written, by kind (classify_as_written). An UPDATE
# after FOR or KEY is a row lock (FOR UPDATE, FOR NO KEY UPDATE), not DML.
_AS_WRITTEN_READS = frozenset(
    {TokenType.SELECT, TokenType.WITH, TokenType.VALUES, TokenType.TABLE}
)
_AS_WRITTEN_DDL = frozenset(
    {TokenType.CREATE, TokenType.ALTER, TokenType.DROP, TokenType.TRUNCATE}
)
_AS_WRITTEN_DML = frozenset(
    {TokenType.INSERT, TokenType.UPDATE, TokenType.DELETE, TokenType.MERGE}
)
_ROW_LOCK_BEFORE_UPDATE = frozenset({"FOR", "KEY"})


def classify_as_written(sql: str) -> StatementKind:
    """The :class:`StatementKind` of a PostgreSQL statement the converter could not parse,
    told from its tokens alone, conservatively, for Test on target to send it as written.
    sqlglot's PostgreSQL tokenizer reads a literal (``'...'``, ``E'...'``, ``$tag$...$tag$``),
    a quoted name and a comment (``--`` to the end of the line, a nested ``/* */``) where
    PostgreSQL does, so none is read as a keyword or a semicolon: one ``;`` between two
    tokens is two statements, which psycopg would send, and Aurora DSQL run, together.

    ``SELECT`` for one query (``SELECT`` / ``WITH`` / ``VALUES`` / ``TABLE``, or one in
    parentheses) with no INSERT / UPDATE / DELETE / MERGE anywhere (a data-modifying CTE is
    ``DML``; FOR UPDATE is a row lock); ``DDL`` for CREATE / ALTER / DROP / TRUNCATE;
    ``DML`` for a statement led by a data-changing verb. Anything else -- several statements,
    a text that does not tokenize, another verb (CALL, DO, SET, COPY, ...) -- is ``OTHER``,
    which is never run."""
    try:
        tokens = Postgres().tokenize(sql)
    except sqlglot.errors.SqlglotError:
        return StatementKind.OTHER
    while tokens and tokens[-1].token_type is TokenType.SEMICOLON:
        tokens.pop()
    if not tokens or any(token.token_type is TokenType.SEMICOLON for token in tokens):
        return StatementKind.OTHER
    lead = next(
        (token.token_type for token in tokens if token.token_type is not TokenType.L_PAREN),
        None,
    )
    writes = any(
        token.token_type in _AS_WRITTEN_DML
        and not (
            token.token_type is TokenType.UPDATE
            and index > 0
            and tokens[index - 1].text.upper() in _ROW_LOCK_BEFORE_UPDATE
        )
        for index, token in enumerate(tokens)
    )
    if lead in _AS_WRITTEN_READS:
        return StatementKind.DML if writes else StatementKind.SELECT
    if lead in _AS_WRITTEN_DDL and tokens[0].token_type is not TokenType.L_PAREN:
        return StatementKind.DDL
    if lead in _AS_WRITTEN_DML:
        return StatementKind.DML
    return StatementKind.OTHER


def _overall_classification(warnings: list[QueryWarning]) -> Classification:
    """Return the most severe classification among ``warnings`` (AUTO if none)."""
    if not warnings:
        return Classification.AUTO
    return max(warnings, key=lambda w: _SEVERITY[w.classification]).classification


def _rewrite_on_duplicate_key_update(tree: exp.Expression) -> Optional[QueryWarning]:
    """Rewrite ``ON DUPLICATE KEY UPDATE`` to a PostgreSQL ``ON CONFLICT`` form.

    MySQL's ``INSERT ... ON DUPLICATE KEY UPDATE col = VALUES(col)`` is rewritten
    in place to ``INSERT ... ON CONFLICT DO UPDATE SET col = EXCLUDED.col``. The
    PostgreSQL ``DO UPDATE`` form requires an explicit conflict target (the
    unique/primary-key columns), which cannot be inferred without schema
    metadata. Rather than silently emit a statement that may not match the
    intended key, this returns a ``MANUAL`` warning so the user supplies the
    conflict target (Property 6). Returns ``None`` when the statement has no
    ``ON DUPLICATE KEY UPDATE`` clause.
    """
    on_conflict = tree.find(exp.OnConflict)
    if on_conflict is None or not on_conflict.args.get("duplicate"):
        return None

    # Convert the MySQL "duplicate key" form into a PostgreSQL ON CONFLICT form.
    on_conflict.set("duplicate", False)
    on_conflict.set("action", exp.var("DO UPDATE"))

    # MySQL's VALUES(col) refers to the row proposed for insertion; the
    # PostgreSQL equivalent is EXCLUDED.col.
    for anonymous in list(on_conflict.find_all(exp.Anonymous)):
        if anonymous.name.upper() == "VALUES" and anonymous.expressions:
            column = anonymous.expressions[0]
            anonymous.replace(exp.column(column.name, table="EXCLUDED"))

    return QueryWarning(
        code=CODE_ON_DUPLICATE_KEY_UPDATE,
        classification=Classification.MANUAL,
        message=(
            "INSERT ... ON DUPLICATE KEY UPDATE was converted to "
            "INSERT ... ON CONFLICT DO UPDATE SET. PostgreSQL/DSQL requires an "
            "explicit conflict target (the unique/primary-key columns), which "
            "cannot be inferred here; add the conflict target and verify the "
            "rewrite."
        ),
    )


def _is_json_unquote(node: exp.Expression) -> bool:
    """Return ``True`` for a ``JSON_UNQUOTE(...)`` call (parsed as ``Anonymous``)."""
    return (
        isinstance(node, exp.Anonymous)
        and node.name.upper() == "JSON_UNQUOTE"
        and len(node.expressions) == 1
    )


def _rewrite_json_unquote(tree: exp.Expression) -> list[QueryWarning]:
    """Rewrite MySQL ``JSON_UNQUOTE`` to a DSQL-compatible form (Property 6).

    PostgreSQL/Aurora DSQL has no ``JSON_UNQUOTE`` function. The common MySQL idiom
    ``JSON_UNQUOTE(JSON_EXTRACT(col, '$.k'))`` means "extract the value as
    unquoted text", which is exactly PostgreSQL's scalar extraction
    (``JSON_EXTRACT_PATH_TEXT`` / the ``->>`` operator). sqlglot renders a bare
    ``JSON_EXTRACT`` as ``JSON_EXTRACT_PATH`` (returns ``json``, keeps quotes) and
    leaves ``JSON_UNQUOTE`` as an unknown function -- which the target rejects with
    ``function json_unquote(json) does not exist``. This rewrites the
    ``JSON_UNQUOTE(JSON_EXTRACT(...))`` pair in place to a single
    :class:`sqlglot.exp.JSONExtractScalar`, which the expression rewrite writes as MySQL
    reads it (``JSON_EXTRACT_PATH_TEXT(col, 'k', ...)``, a JSON null as ``'null'``) and runs
    on DSQL -- the converter's own rewrite (:func:`unquote_json_extracts`), which a view's
    ``->>`` gets too.

    A ``JSON_UNQUOTE`` wrapping anything else has no automatic equivalent, so it is
    left unchanged and flagged ``MANUAL`` rather than silently emitting SQL the
    target will reject (Property 6) -- one over a JSON_EXTRACT whose path Aurora DSQL
    cannot follow is reported by the expression rewrite, which names the path. Returns
    the warnings produced (empty when there was no ``JSON_UNQUOTE`` or every occurrence
    was rewritten cleanly).
    """
    unquote_json_extracts(tree)
    warnings: list[QueryWarning] = []
    for node in list(tree.find_all(exp.Anonymous)):
        if _is_json_unquote(node) and not isinstance(node.expressions[0], exp.JSONExtract):
            warnings.append(
                QueryWarning(
                    code=CODE_JSON_UNQUOTE_UNSUPPORTED,
                    classification=Classification.MANUAL,
                    message=(
                        "JSON_UNQUOTE has no Aurora DSQL (PostgreSQL) equivalent and "
                        "was left unchanged. It is auto-converted only in the common "
                        "JSON_UNQUOTE(JSON_EXTRACT(col, '$.key')) form (-> "
                        "JSON_EXTRACT_PATH_TEXT / the ->> operator); rewrite this "
                        "usage manually to extract JSON as text."
                    ),
                )
            )
    return warnings


def _inline_having_aliases(
    tree: exp.Expression,
    column_types: "Sequence[tuple[str, Sequence[tuple[str, str]]]]" = (),
    *,
    case_insensitive: bool = True,
) -> "list[QueryWarning]":
    """MySQL's HAVING written as a view's is (:func:`inline_having_aliases`), read as
    written: a bare GROUP BY name through the Evaluation inventory's columns
    (``column_types``), and a subquery's HAVING name MySQL reads from the enclosing query --
    or may, through t.* of a table the inventory lacks, or by a GROUP BY name guessed beside
    several sources -- flagged MANUAL."""
    return [
        QueryWarning(code=CODE_MYSQL_SEMANTICS, classification=Classification.MANUAL, message=text)
        for text in inline_having_aliases(
            tree, case_insensitive=case_insensitive, stored=False, column_types=column_types
        )
    ]


def _mysql_expression_warnings(
    untranslated: "Sequence[str]", misformatted: "Sequence[str]", issues: "Sequence[str]"
) -> "list[QueryWarning]":
    """The Query Converter's findings for what :func:`rewrite_mysql_expressions` could not
    write faithfully -- the same as a view's in Schema Conversion."""
    warnings: list[QueryWarning] = []
    if untranslated:
        one = len(untranslated) == 1
        warnings.append(QueryWarning(
            code=CODE_UNTRANSLATED_CALL,
            classification=Classification.MANUAL,
            message=(
                f"The statement calls {', '.join(f'{name}()' for name in untranslated)}, "
                "which the conversion does not translate (a MySQL-only or user-defined "
                f"function): it fails on Aurora DSQL unless {'it exists' if one else 'they exist'} "
                f"there. Rewrite {'it' if one else 'them'} before running it."
            ),
        ))
    if misformatted:
        one = sum(entry.count("%") for entry in misformatted) == 1
        warnings.append(QueryWarning(
            code=CODE_UNMAPPED_DATE_FORMAT,
            classification=Classification.MANUAL,
            message=(
                f"The statement formats a date with {', '.join(misformatted)}: "
                f"{'that MySQL format token has' if one else 'those MySQL format tokens have'} "
                "no Aurora DSQL (TO_CHAR / TO_TIMESTAMP) pattern (MySQL's week numbers other "
                f"than ISO's, and its 0-based day of week), so {'it is' if one else 'they are'} "
                "written as literal text -- rewrite the format before running it."
            ),
        ))
    for text in issues:
        warnings.append(QueryWarning(
            code=CODE_MYSQL_SEMANTICS, classification=Classification.MANUAL,
            message=text,
        ))
    return warnings


# Row locks (Requirement 4.2). Aurora DSQL takes no row locks: it checks a locking clause's
# rows at COMMIT (optimistic concurrency), so each clause gets one MANUAL note, its parts
# joined in this order: why it is refused as written (a MySQL source), what the clause does
# there, the phantom caveat (a MySQL source's FOR UPDATE / FOR SHARE), the transaction
# limits, then SKIP LOCKED or NOWAIT.
_ROW_LOCK_FOR_UPDATE = (
    "Aurora DSQL runs SELECT ... FOR UPDATE with any WHERE clause and across joins, but it "
    "takes no locks, so nothing waits: at COMMIT it checks the selected rows as if this "
    "transaction had written them, and the transaction fails with SQLSTATE 40001 (OC000) if "
    "another transaction changed one of those rows, or selected it FOR UPDATE or FOR KEY "
    "SHARE, and committed first. Keep the clause where the transaction relies on those rows "
    "staying as it read them, and have the application retry the whole transaction on 40001."
)
_ROW_LOCK_PHANTOM = (
    "It checks only the rows the query returned: a row that another transaction inserts, or "
    "changes so that it would match, does not conflict (MySQL's gap locks block such a "
    "write), so a check-then-insert needs a unique key or a row that both transactions select "
    "FOR UPDATE (such as a parent or counter row)."
)
_ROW_LOCK_KEY_SHARE = (
    "Aurora DSQL runs SELECT ... FOR KEY SHARE but takes no locks, so nothing waits: at "
    "COMMIT the transaction fails with SQLSTATE 40001 (OC000) if another transaction deleted "
    "one of the selected rows, changed one of its key columns (those of its primary key, or "
    "of another unique index that has no WHERE clause or expression), or selected it FOR "
    "UPDATE, and committed first; a change to its other columns does not conflict. Keep the "
    "clause where the transaction relies on those rows existing with the same key (for "
    "example a parent row it references), and have the application retry the whole "
    "transaction on 40001."
)
_ROW_LOCK_OCC_TAIL = (
    "Aurora DSQL takes no locks: it checks the selected rows at COMMIT and fails the "
    "transaction with SQLSTATE 40001 (OC000) if another transaction changed one of them and "
    "committed first, so have the application retry the whole transaction on 40001."
)
_ROW_LOCK_FOR_SHARE = (
    "Aurora DSQL does not support FOR SHARE (MySQL's LOCK IN SHARE MODE is the same lock), "
    "so the conversion writes FOR UPDATE: the transaction still commits only if none of the "
    "selected rows changed before its COMMIT. Unlike FOR SHARE, two transactions that select "
    "the same row this way now conflict, and so does a concurrent insert or update of a row "
    "whose foreign key references it, because Aurora DSQL checks a referenced row as FOR KEY "
    "SHARE at COMMIT. If the transaction relies only on the row existing with the same key "
    "(such as a parent row it references), write FOR KEY SHARE instead: it conflicts only "
    "with a delete, a change to the key columns (those of the primary key, or of another "
    "unique index that has no WHERE clause or expression) or a FOR UPDATE. "
    + _ROW_LOCK_OCC_TAIL
)
_ROW_LOCK_NO_KEY_UPDATE = (
    "Aurora DSQL does not support FOR NO KEY UPDATE, so the conversion writes FOR UPDATE, "
    "which checks the same rows and also conflicts with another transaction's FOR KEY SHARE "
    "of them, including the check Aurora DSQL makes at COMMIT for a foreign key that "
    "references the row: a concurrent insert or update of a referencing row now conflicts "
    "with this transaction. " + _ROW_LOCK_OCC_TAIL
)
# Live-probed: locking 3,001 rows FOR UPDATE / FOR KEY SHARE in a read-only transaction is
# accepted, so the locked rows are not said to count toward the 3,000-row limit.
_ROW_LOCK_LIMITS = "Aurora DSQL's transaction limits still apply."
# Live-probed: SKIP LOCKED and NOWAIT are accepted and change nothing -- a second session's
# SKIP LOCKED returned the row the first had selected FOR UPDATE, its NOWAIT returned it with
# no error, and the first transaction's COMMIT failed with 40001.
_ROW_LOCK_SKIP_LOCKED = (
    "Aurora DSQL accepts SKIP LOCKED but takes no row locks, so there is no locked row for it "
    "to skip: workers that claim rows from a queue this way select the same rows instead of "
    "different ones, and with FOR UPDATE all but the first of them to commit fail with "
    "SQLSTATE 40001. Redesign the queue so that workers do not claim the same rows (for "
    "example, give each worker its own range or hash bucket of keys), and retry on 40001."
)
_ROW_LOCK_NOWAIT = (
    "Aurora DSQL accepts NOWAIT, but it changes nothing, since nothing waits: the query does "
    "not fail when another transaction has selected the same row FOR UPDATE, and if the two "
    "conflict, the one that commits second fails with 40001 instead."
)


def _row_lock_warnings(tree: exp.Expression, *, is_postgres: bool) -> "list[QueryWarning]":
    """One MANUAL note per row-locking clause in ``tree`` (Requirement 4.2), on the tree
    about to be rendered -- every :class:`~sqlglot.exp.Lock`, a parenthesized query's and a
    set operation's too. ``FOR SHARE`` / ``LOCK IN SHARE MODE`` and ``FOR NO KEY UPDATE`` are
    written ``FOR UPDATE`` in place (:func:`rewrite_unsupported_lock_strength`); ``OF``,
    ``NOWAIT`` and ``SKIP LOCKED`` are kept (Aurora DSQL accepts them). A MySQL source's
    lock is also checked against PostgreSQL's locking rules (:func:`row_lock_refusal`).

    The code: ``ROW_LOCK_REFUSED`` for a refused lock, else ``SKIP_LOCKED``, else
    ``ROW_LOCK_REWRITTEN`` for a rewritten strength, else ``ROW_LOCK_OCC``."""
    warnings: list[QueryWarning] = []
    for lock in list(tree.find_all(exp.Lock)):
        refusal = None if is_postgres else row_lock_refusal(lock)
        key_share = not lock.args.get("update") and bool(lock.args.get("key"))
        was = rewrite_unsupported_lock_strength(lock)
        wait = lock.args.get("wait")
        parts = [refusal] if refusal else []
        if was == "FOR SHARE":
            parts.append(_ROW_LOCK_FOR_SHARE)
        elif was == "FOR NO KEY UPDATE":
            parts.append(_ROW_LOCK_NO_KEY_UPDATE)
        elif key_share:
            parts.append(_ROW_LOCK_KEY_SHARE)
        else:
            # A refused FOR UPDATE does not "run with any WHERE clause and across joins".
            parts.append(_ROW_LOCK_OCC_TAIL if refusal else _ROW_LOCK_FOR_UPDATE)
        if not is_postgres and not key_share and was != "FOR NO KEY UPDATE":
            parts.append(_ROW_LOCK_PHANTOM)  # MySQL's gap locks are what changes
        parts.append(_ROW_LOCK_LIMITS)
        if wait is False:
            parts.append(_ROW_LOCK_SKIP_LOCKED)
        elif wait is True:
            parts.append(_ROW_LOCK_NOWAIT)
        if refusal:
            code = CODE_ROW_LOCK_REFUSED
        elif wait is False:
            code = CODE_SKIP_LOCKED
        elif was:
            code = CODE_ROW_LOCK_REWRITTEN
        else:
            code = CODE_ROW_LOCK_OCC
        warnings.append(
            QueryWarning(code=code, classification=Classification.MANUAL, message=" ".join(parts))
        )
    return warnings


# The locks Aurora DSQL does not have at all (its supported SQL lists no LOCK and no
# DECLARE, and it has no advisory locks), each kept as written with a MANUAL note: the
# statement fails there, and the note says what does the job instead.
_TABLE_LOCK_NOTE = (
    "Aurora DSQL has no table locks and no LOCK statement, so this statement fails there. It "
    "takes no locks at all: at COMMIT it checks whether another transaction changed a row "
    "this one wrote or selected FOR UPDATE, and committed first, and then fails this one "
    "with SQLSTATE 40001 (optimistic concurrency). Leave the statement out; where the "
    "transaction relied on it to keep other writers off its rows, select those rows FOR "
    "UPDATE (or a guard row that every such transaction selects FOR UPDATE), and have the "
    "application retry the whole transaction on 40001."
)
_TABLE_UNLOCK_NOTE = (
    "Aurora DSQL has no table locks, so UNLOCK TABLES has nothing to release, and it fails "
    "there (it is not a PostgreSQL statement): leave it out, with the LOCK TABLES it ends."
)
_DECLARE_CURSOR_NOTE = (
    "Aurora DSQL does not support server-side cursors, so DECLARE ... CURSOR fails there, "
    "and so do the FETCH, MOVE and CLOSE statements that use the cursor. Convert the "
    "cursor's query on its own and run that instead, reading a large result in pages by key "
    "(WHERE key > the last key read ORDER BY key LIMIT n)."
)
_ADVISORY_LOCK_PREFIXES = ("pg_advisory_", "pg_try_advisory_")


def _advisory_lock_note(calls: "Sequence[str]") -> str:
    one = len(calls) == 1
    listed = ", ".join(f"{name}()" for name in calls)
    return (
        f"Aurora DSQL has no advisory locks, so the call{'' if one else 's'} to {listed} "
        f"{'fails' if one else 'fail'} there. It takes no locks at all: where the lock kept "
        "two sessions from doing the same work at once, have each transaction select one "
        "guard row FOR UPDATE (the one that commits second fails with SQLSTATE 40001, and the "
        "application retries it), or have the work insert a row whose unique key lets only "
        "one of them commit."
    )


def _lock_statement_warnings(tree: exp.Expression, *, is_postgres: bool) -> "list[QueryWarning]":
    """MANUAL notes on the locks Aurora DSQL does not have, which no row-lock clause carries
    (:func:`_row_lock_warnings`): a table lock (MySQL's ``LOCK TABLES`` / ``UNLOCK TABLES``,
    PostgreSQL's ``LOCK``), a ``DECLARE ... CURSOR`` (whose query, row lock and all, sqlglot
    keeps as text), and a PostgreSQL source's advisory-lock call. Each statement of a pasted
    block is looked at; each note is given once."""
    found: dict[str, str] = {}
    for command in tree.find_all(exp.Command):
        words = (command.name or "").split()
        head = words[0].upper() if words else ""
        if head == "LOCK":
            found.setdefault(_TABLE_LOCK_NOTE, CODE_TABLE_LOCK)
        elif head == "UNLOCK":
            found.setdefault(_TABLE_UNLOCK_NOTE, CODE_TABLE_LOCK)
        elif head == "DECLARE" and re.search(
            r"\bCURSOR\b", command.text("expression"), re.IGNORECASE
        ):
            found.setdefault(_DECLARE_CURSOR_NOTE, CODE_DECLARE_CURSOR)
    if is_postgres:
        calls = list(dict.fromkeys(
            (node.name or "").lower()
            for node in tree.find_all(exp.Anonymous)
            if (node.name or "").lower().startswith(_ADVISORY_LOCK_PREFIXES)
        ))
        if calls:
            found.setdefault(_advisory_lock_note(calls), CODE_ADVISORY_LOCK)
    return [
        QueryWarning(code=code, classification=Classification.MANUAL, message=message)
        for message, code in found.items()
    ]


def _bit_string_warnings(tree: exp.Expression, *, is_postgres: bool) -> "list[QueryWarning]":
    """The MANUAL note on a statement's bit strings, left as written: Aurora DSQL has no bit
    type and refuses a bit value (0A000, live). One note for the statement, its examples from
    the first one (a number up to 64 bits).

    A PostgreSQL source's (``B'101'``, ``X'1F'``, also continued on the next line): Schema
    Conversion makes a bit / bit varying column ``text`` holding its bits, so the note gives
    the bits as that text, and the number. A MySQL source's bit-value and hexadecimal literals
    are those the expression rewrite could not write by what they are compared with or stored
    in (:func:`mysql_bit_string_note`)."""
    if not is_postgres:
        message = mysql_bit_string_note(tree)
        return [] if message is None else [
            QueryWarning(code=CODE_BIT_STRING, classification=Classification.MANUAL, message=message)
        ]
    literals = list(tree.find_all(exp.BitString, exp.HexString))
    if not literals:
        return []
    shown = list(dict.fromkeys(node.sql(dialect=_POSTGRES) for node in literals))
    listed = f"{', '.join(shown[:3])}{' ...' if len(shown) > 3 else ''}"
    first = literals[0]
    try:
        bits = (
            first.name
            if isinstance(first, exp.BitString)
            else "".join(f"{int(digit, 16):04b}" for digit in first.name)
        )
        number: Optional[int] = int(bits, 2)
    except ValueError:  # no digit, or one PostgreSQL refuses too (a continued part's)
        bits, number = "", None
    example = (
        f" ('{bits}'), or as the number it is ({number})"
        if number is not None and len(bits) <= 64
        else ""
    )
    message = (
        f"{listed} {'is a bit string' if len(shown) == 1 else 'are bit strings'}, left as "
        "written: Aurora DSQL does not support the bit type and refuses a bit value (0A000). "
        "Schema Conversion makes a bit or bit varying column text holding its bits: write the "
        f"value as that text{example or ', or as the number it is'} where a number is "
        "meant."
    )
    return [
        QueryWarning(code=CODE_BIT_STRING, classification=Classification.MANUAL, message=message)
    ]


# ---------------------------------------------------------------------------------------
# DDL: the column types of a CREATE TABLE / ALTER TABLE, written as Schema Conversion writes
# them. sqlglot wrote MySQL's unsigned and 3-byte types under its own names (BIGINT UNSIGNED
# as UBIGINT, MEDIUMINT as itself), which Aurora DSQL refuses (42704), graded Automatic.
# ---------------------------------------------------------------------------------------

_DT = exp.DataType.Type
# ZEROFILL, display-only, makes a MySQL number UNSIGNED: the kind the mapping then widens.
_ZEROFILL_UNSIGNED = {
    _DT.TINYINT: _DT.UTINYINT,
    _DT.SMALLINT: _DT.USMALLINT,
    _DT.MEDIUMINT: _DT.UMEDIUMINT,
    _DT.INT: _DT.UINT,
    _DT.BIGINT: _DT.UBIGINT,
    _DT.DECIMAL: _DT.UDECIMAL,
    _DT.DOUBLE: _DT.UDOUBLE,
}
_MYSQL_TEXT_KINDS = frozenset({_DT.TINYTEXT, _DT.TEXT, _DT.MEDIUMTEXT, _DT.LONGTEXT})
# The MySQL integers an identity (a bigint on Aurora DSQL) holds every value of: TINYINT to
# BIGINT, and the unsigned ones up to INT UNSIGNED -- Schema Conversion's
# mysql_identity_is_lossless. Told from the source type, before the map: a TINYINT(1) key is
# an integer, not the boolean the map makes of a TINYINT(1).
_MYSQL_IDENTITY_KINDS = frozenset({
    _DT.TINYINT, _DT.UTINYINT, _DT.SMALLINT, _DT.USMALLINT, _DT.MEDIUMINT, _DT.UMEDIUMINT,
    _DT.INT, _DT.UINT, _DT.BIGINT,
})
# MySQL table options with no meaning on Aurora DSQL, left out: one storage engine, UTF-8 text,
# and an online-DDL hint (ALGORITHM=, LOCK=). Any other option sqlglot reads as a plain
# Property (KEY_BLOCK_SIZE=, STATS_PERSISTENT=, ...) is storage tuning too, and would be
# written as PostgreSQL's WITH (...) storage parameters, which Aurora DSQL refuses.
_MYSQL_STORAGE_OPTIONS = (
    exp.EngineProperty,
    exp.CharacterSetProperty,
    exp.RowFormatProperty,
    exp.AlgorithmProperty,
    exp.LockProperty,
)


def _is_mysql_storage_option(prop: exp.Expression) -> bool:
    return isinstance(prop, _MYSQL_STORAGE_OPTIONS) or type(prop) is exp.Property


def _ddl_warnings(code: str, notes: "Mapping[str, Sequence[str]]") -> "list[QueryWarning]":
    """One MANUAL warning per note, naming the columns it is about (``Column a: ...``,
    ``Columns a, b: ...``; none named, the note alone)."""
    warnings = []
    for note, names in notes.items():
        named = list(dict.fromkeys(name for name in names if name))
        label = f"Column{'s' if len(named) > 1 else ''} {', '.join(named)}: " if named else ""
        warnings.append(QueryWarning(
            code=code, classification=Classification.MANUAL, message=f"{label}{note}"
        ))
    return warnings


def _mysql_boolean_default(constraints: list) -> None:
    """A ``DEFAULT 0`` / ``DEFAULT 1`` of a TINYINT(1) made boolean written FALSE / TRUE, in
    place: Aurora DSQL refuses an integer default on a boolean column."""
    for constraint in constraints:
        kind = constraint.args.get("kind")
        value = kind.this if isinstance(kind, exp.DefaultColumnConstraint) else None
        if isinstance(value, exp.Literal) and value.this in ("0", "1"):
            kind.set("this", exp.true() if value.this == "1" else exp.false())


# sqlglot's kinds for MySQL-only types, which it writes under its own names (UINT, YEAR, ...).
_MYSQL_ONLY_KINDS = frozenset({
    _DT.UTINYINT, _DT.USMALLINT, _DT.UMEDIUMINT, _DT.UINT, _DT.UBIGINT, _DT.UDECIMAL,
    _DT.UDOUBLE, _DT.MEDIUMINT, _DT.YEAR, _DT.ENUM, _DT.SET, _DT.BIT, _DT.GEOMETRY,
})


def _mysql_target(kind: exp.DataType) -> "tuple[exp.DataType, Optional[str], tuple[str, ...]]":
    """Schema Conversion's type for the MySQL type ``kind``, its note (``None`` for none), and
    an ENUM's values (for its CHECK)."""
    # The schema converter's type map and notes; the converter imports this module.
    from dsql_migrator.core.converter import map_data_type, mysql_spatial_note

    if kind.this is _DT.GEOMETRY:
        note = mysql_spatial_note(kind.sql(dialect=MYSQL_EXPRESSION_DIALECT))
        return exp.DataType.build("BYTEA", dialect=_POSTGRES), note, ()
    mapping = map_data_type(kind)
    if mapping is None:
        return kind, None, ()
    return mapping.target, mapping.message, tuple(mapping.enum_values or ())


def _column_place(column_def: exp.ColumnDef) -> str:
    """Where a column definition stands: ``"table"`` in a CREATE TABLE, ``"add"`` an ALTER
    TABLE's ADD COLUMN, ``"modify"`` MySQL's MODIFY / CHANGE COLUMN, ``""`` anywhere else --
    a function's or procedure's parameter, its RETURNS TABLE column, a SELECT's column
    definition list (``AS x(id int, tags text[])``). Only a table's column takes a column
    type's rewrite and constraints: an array, say, is a value Aurora DSQL supports anywhere
    else."""
    parent = column_def.parent
    if (
        isinstance(parent, exp.Schema)
        and isinstance(parent.parent, exp.Create)
        and parent.arg_key == "this"
        and str(parent.parent.args.get("kind") or "").upper() == "TABLE"
    ):
        return "table"
    if isinstance(parent, exp.Alter) and column_def.arg_key == "actions":
        return "add"
    if isinstance(parent, exp.ModifyColumn):
        return "modify"
    return ""


# What Aurora DSQL's ADD COLUMN does not take: it adds a column's name and type only.
_ADD_COLUMN_REFUSED = (
    exp.NotNullColumnConstraint,
    exp.DefaultColumnConstraint,
    exp.CheckColumnConstraint,
    exp.PrimaryKeyColumnConstraint,
    exp.UniqueColumnConstraint,
    exp.Reference,
    exp.GeneratedAsIdentityColumnConstraint,
    exp.ComputedColumnConstraint,
)
_ADD_COLUMN_CONSTRAINT = (
    "Aurora DSQL's ADD COLUMN takes the column's name and type only, so it refuses this "
    "column's NOT NULL, DEFAULT, CHECK, key or generated value, left as written. Add the "
    "column bare, then: a default with ALTER TABLE ... ALTER COLUMN ... SET DEFAULT ..., "
    "which fills new rows (UPDATE the existing ones in batches of up to 3,000 rows per "
    "transaction); a CHECK or FOREIGN KEY with ALTER TABLE ... ADD CONSTRAINT ... NOT VALID; "
    "a UNIQUE with CREATE UNIQUE INDEX ASYNC. A NOT NULL, a PRIMARY KEY or an identity is "
    "declared only in the table's CREATE TABLE."
)


def _is_null_default(kind: Optional[exp.Expression]) -> bool:
    return isinstance(kind, exp.DefaultColumnConstraint) and isinstance(kind.this, exp.Null)


def _add_column_constraints(column_def: exp.ColumnDef, notes: "dict[str, list[str]]") -> None:
    """An ADD COLUMN's constraints, which Aurora DSQL's ADD COLUMN does not take, in place: a
    ``NULL`` or ``DEFAULT NULL`` left out (a new column is NULL without either, as MySQL's
    SHOW CREATE TABLE writes ``DEFAULT NULL`` on every nullable column), any other left as
    written with a note on how to add it."""
    kept, refused = [], False
    for constraint in column_def.args.get("constraints") or ():
        kind = constraint.args.get("kind")
        if _is_null_default(kind) or (
            isinstance(kind, exp.NotNullColumnConstraint) and kind.args.get("allow_null")
        ):
            continue
        refused = refused or isinstance(kind, _ADD_COLUMN_REFUSED)
        kept.append(constraint)
    column_def.set("constraints", kept)
    if refused:
        notes.setdefault(_ADD_COLUMN_CONSTRAINT, []).append(column_def.name)


# An ENUM that is no table's column (a function's parameter): text, with no CHECK to keep it
# to the ENUM's values.
_ENUM_OUTSIDE_A_TABLE = (
    "An ENUM here is text: Aurora DSQL has no ENUM type, and a CHECK limits only a table's "
    "column, so nothing keeps the value to the ENUM's list. It compares and sorts as text, "
    "not in the ENUM's declaration order."
)


def _mysql_column_type(
    column_def: exp.ColumnDef,
    type_notes: "dict[str, list[str]]",
    ddl_notes: "dict[str, list[str]]",
) -> None:
    """One MySQL column's type written as Schema Conversion writes it, in place (its
    :func:`~dsql_migrator.core.converter.map_data_type`), and the notes on it. What only a
    table's column takes follows its place (:func:`_column_place`): an ENUM's CHECK and an
    AUTO_INCREMENT's identity in CREATE TABLE, neither in an ADD COLUMN (which takes no
    constraint) or a function's parameter."""
    from dsql_migrator.core.cdc_schema_evolve import _ADDED_ENUM_WARNING
    from dsql_migrator.core.converter import _IDENTITY_CACHE_SIZE, _strip_column_collation

    kind = column_def.args.get("kind")
    if not isinstance(kind, exp.DataType):
        return
    name = column_def.name
    place = _column_place(column_def)
    constraints = list(column_def.args.get("constraints") or [])

    def is_a(constraint: exp.Expression, cls: type) -> bool:
        return isinstance(constraint.args.get("kind"), cls)

    if any(is_a(c, exp.ZeroFillColumnConstraint) for c in constraints):
        constraints = [c for c in constraints if not is_a(c, exp.ZeroFillColumnConstraint)]
        unsigned = _ZEROFILL_UNSIGNED.get(kind.this)
        if unsigned is not None:
            kind = exp.DataType(this=unsigned, expressions=[e.copy() for e in kind.expressions])
    # A column's CHARACTER SET: Aurora DSQL stores all text as UTF-8.
    constraints = [c for c in constraints if not is_a(c, exp.CharacterSetColumnConstraint)]
    auto_increment = any(is_a(c, exp.AutoIncrementColumnConstraint) for c in constraints)
    if kind.this is _DT.SERIAL:
        # BIGINT UNSIGNED NOT NULL AUTO_INCREMENT UNIQUE.
        kind, auto_increment = exp.DataType(this=_DT.UBIGINT), True
        constraints += [
            exp.ColumnConstraint(kind=exp.NotNullColumnConstraint()),
            exp.ColumnConstraint(kind=exp.UniqueColumnConstraint()),
        ]
    elif kind.this is _DT.BOOLEAN:
        kind = exp.DataType.build("TINYINT(1)", dialect=MYSQL_EXPRESSION_DIALECT)  # MySQL's BOOL
    elif kind.this in (_DT.DECIMAL, _DT.UDECIMAL) and not kind.expressions:
        kind = exp.DataType(  # MySQL's DECIMAL is DECIMAL(10, 0), not Aurora DSQL's (18, 6)
            this=kind.this,
            expressions=[exp.DataTypeParam(this=exp.Literal.number(n)) for n in (10, 0)],
        )
    elif kind.this in _MYSQL_TEXT_KINDS and kind.expressions:
        kind = exp.DataType(this=_DT.TEXT)  # TEXT(n): the smallest TEXT that holds n
    column_def.set("constraints", constraints)
    collation = _strip_column_collation(column_def)
    if collation is not None:
        ddl_notes.setdefault(collation, []).append(name)
    constraints = list(column_def.args.get("constraints") or [])

    # An identity, as Schema Conversion makes one: any integer but BIGINT UNSIGNED, told from
    # the source type (a TINYINT(1) key is no boolean), in CREATE TABLE only.
    identity = auto_increment and place != "add" and kind.this in _MYSQL_IDENTITY_KINDS
    if identity:
        target, note, enum_values = exp.DataType(this=_DT.BIGINT), None, ()
    else:
        target, note, enum_values = _mysql_target(kind)
    if enum_values and place == "add":
        note = _ADDED_ENUM_WARNING  # Schema Conversion's CHECK is a constraint ADD COLUMN refuses
    elif enum_values and place == "":
        note = _ENUM_OUTSIDE_A_TABLE
    elif enum_values:
        check = exp.column(column_def.this.copy()).isin(
            *(exp.Literal.string(value) for value in enum_values)
        )
        constraints.append(exp.ColumnConstraint(kind=exp.CheckColumnConstraint(this=check)))
    if note is not None:
        type_notes.setdefault(note, []).append(name)
    if target.this is _DT.BOOLEAN:
        _mysql_boolean_default(constraints)

    if auto_increment:
        constraints = [c for c in constraints if not is_a(c, exp.AutoIncrementColumnConstraint)]
        if identity:
            constraints.insert(0, exp.ColumnConstraint(kind=exp.var(
                f"GENERATED BY DEFAULT AS IDENTITY (CACHE {_IDENTITY_CACHE_SIZE})"
            )))
            ddl_notes.setdefault(
                "AUTO_INCREMENT is written BIGINT GENERATED BY DEFAULT AS IDENTITY (CACHE "
                f"{_IDENTITY_CACHE_SIZE}), as Schema Conversion writes a generated key: Aurora "
                "DSQL generates a value only through an identity on a bigint column, with its "
                "CACHE stated. With that cache the values are unique but not in insert order "
                "across connections, and gaps appear; CACHE 1 keeps them closer to that order, "
                "at a cost under concurrent inserts.",
                [],
            ).append(name)
        elif place == "add":
            ddl_notes.setdefault(
                "AUTO_INCREMENT is left out: Aurora DSQL generates a value only through an "
                "identity, which its ADD COLUMN does not take, so the new column's values are "
                "the application's to supply. For a generated key, declare it BIGINT GENERATED "
                f"BY DEFAULT AS IDENTITY (CACHE {_IDENTITY_CACHE_SIZE}) in the table's CREATE "
                "TABLE, as Schema Conversion does.",
                [],
            ).append(name)
        else:
            ddl_notes.setdefault(
                "AUTO_INCREMENT is left out: Aurora DSQL generates a value only through an "
                "identity on a bigint column, which cannot hold this column's range, so the "
                "application supplies the key on every insert. If its values stay below 2^63, "
                "declare it BIGINT GENERATED BY DEFAULT AS IDENTITY (CACHE "
                f"{_IDENTITY_CACHE_SIZE}) instead.",
                [],
            ).append(name)
    column_def.set("kind", target)
    column_def.set("constraints", constraints)


def _rewrite_mysql_ddl(tree: exp.Expression) -> "list[QueryWarning]":
    """A MySQL CREATE TABLE / ALTER TABLE written for Aurora DSQL, in place, with its notes:
    each column's type as Schema Conversion writes it (:func:`_mysql_column_type`; the same
    MANUAL note where that step gives one -- TINYINT(1), BIT, YEAR, TIME, ENUM, SET, a spatial
    type), AUTO_INCREMENT as an identity, ENGINE / CHARSET / ROW_FORMAT left out. What has no
    Aurora DSQL form is left as written and flagged: an index inside CREATE TABLE, ON UPDATE,
    INVISIBLE, MODIFY / CHANGE COLUMN, an ADD COLUMN's constraint
    (:func:`_add_column_constraints`), and a statement sqlglot could read only as written (a
    CREATE FULLTEXT / SPATIAL INDEX with Schema Conversion's note). An ADD CONSTRAINT is as
    Aurora DSQL takes it (:func:`_add_constraint_warnings`). A table's or a column's COMMENT
    is left out with a note, as Schema Conversion notes it."""
    from dsql_migrator.core.converter import _unsupported_index_type_message

    type_notes: dict[str, list[str]] = {}
    ddl_notes: dict[str, list[str]] = {}
    alter_notes: dict[str, list[str]] = {}
    index_notes: list[str] = []
    for column_def in list(tree.find_all(exp.ColumnDef)):
        _mysql_column_type(column_def, type_notes, ddl_notes)
        if _column_place(column_def) == "add":
            _add_column_constraints(column_def, alter_notes)
    # Any other type sqlglot would write under its own name -- a function's RETURNS, a
    # JSON_TABLE column (a CAST's is the expression rewrite's): Schema Conversion's too.
    for data_type in list(tree.find_all(exp.DataType)):
        if data_type.this in _MYSQL_ONLY_KINDS:
            target, note, enum_values = _mysql_target(data_type)
            if enum_values:
                note = _ENUM_OUTSIDE_A_TABLE  # no column of a table, so no CHECK
            owner = data_type.parent
            data_type.replace(target.copy())
            if note is not None:
                type_notes.setdefault(note, []).append(
                    owner.name if isinstance(owner, exp.JSONColumnDef) else ""
                )
    if isinstance(tree, exp.Alter):
        for option in list(tree.args.get("options") or ()):
            if _is_mysql_storage_option(option):
                option.pop()
        if not tree.args.get("options"):
            tree.set("options", None)
    for node in list(tree.find_all(
        exp.Properties, exp.IndexColumnConstraint, exp.UniqueColumnConstraint,
        exp.OnUpdateColumnConstraint, exp.InvisibleColumnConstraint, exp.ModifyColumn,
        exp.ColumnPosition, exp.AutoIncrementProperty, exp.IndexParameters, exp.Command,
        exp.CommentColumnConstraint,
    )):
        if isinstance(node, exp.Properties) and isinstance(node.parent, exp.Create):
            for prop in list(node.expressions):
                if _is_mysql_storage_option(prop):
                    prop.pop()
                elif isinstance(prop, exp.SchemaCommentProperty):
                    ddl_notes.setdefault(_MYSQL_COMMENT_LEFT_OUT, [])
                    prop.pop()
                elif isinstance(prop, exp.CollateProperty):
                    ddl_notes.setdefault(
                        f"The table's default collation ({prop.this.sql(dialect=_POSTGRES)}) is "
                        "left out: Aurora DSQL compares text in its C collation, so sort order "
                        "and case- or accent-insensitive equality may differ, which can affect "
                        "unique keys and ORDER BY.",
                        [],
                    )
                    prop.pop()
                elif isinstance(prop, exp.AutoIncrementProperty):
                    ddl_notes.setdefault(
                        f"The table's AUTO_INCREMENT={prop.this.sql(dialect=_POSTGRES)} is left "
                        "out: start the identity there with ALTER TABLE ... ALTER COLUMN <key> "
                        f"RESTART WITH {prop.this.sql(dialect=_POSTGRES)}.",
                        [],
                    )
                    prop.pop()
            if not node.expressions:
                node.pop()
        elif isinstance(node, exp.IndexColumnConstraint) or (
            isinstance(node, exp.UniqueColumnConstraint)
            and isinstance(node.this, exp.Schema)
            and node.this.this is not None
        ):
            ddl_notes.setdefault(
                "An index inside CREATE TABLE or ALTER TABLE (KEY, INDEX, a named UNIQUE KEY, "
                "FULLTEXT) is MySQL-only and left as written: Aurora DSQL creates an index with "
                "its own statement, CREATE INDEX ASYNC name ON t (columns) -- CREATE UNIQUE INDEX "
                "ASYNC for a UNIQUE KEY -- after the table. It has no FULLTEXT or SPATIAL index.",
                [],
            )
        elif isinstance(node, exp.OnUpdateColumnConstraint):
            ddl_notes.setdefault(
                "ON UPDATE is MySQL-only and left as written: Aurora DSQL has no column that "
                "changes itself on UPDATE. Set the column in each UPDATE (SET updated_at = "
                "CURRENT_TIMESTAMP), or with a trigger.",
                [],
            ).append(_owning_column(node))
        elif isinstance(node, exp.InvisibleColumnConstraint):
            ddl_notes.setdefault(
                "INVISIBLE is MySQL-only and left as written: Aurora DSQL has no invisible "
                "columns; remove it (SELECT * then returns the column).",
                [],
            ).append(_owning_column(node))
        elif isinstance(node, exp.CommentColumnConstraint):
            # sqlglot dropped it from the converted SQL without a word, graded Automatic.
            ddl_notes.setdefault(_MYSQL_COMMENT_LEFT_OUT, []).append(_owning_column(node))
            if isinstance(node.parent, exp.ColumnConstraint):
                node.parent.pop()
        elif isinstance(node, exp.ColumnPosition):
            # ADD COLUMN ... FIRST / AFTER c: Aurora DSQL adds a column at the end.
            ddl_notes.setdefault(
                "The position (FIRST / AFTER) is left out: Aurora DSQL adds a new column after the "
                "table's last one, so SELECT * returns it last.",
                [],
            ).append(_owning_column(node))
            node.pop()
        elif isinstance(node, exp.AutoIncrementProperty) and isinstance(node.parent, exp.Alter):
            value = node.this.sql(dialect=_POSTGRES)
            ddl_notes.setdefault(
                f"ALTER TABLE ... AUTO_INCREMENT={value} is MySQL-only and left as written: "
                "restart the key's identity there with ALTER TABLE ... ALTER COLUMN <key> "
                f"RESTART WITH {value}.",
                [],
            )
        elif isinstance(node, exp.IndexParameters) and isinstance(node.parent, exp.PrimaryKey):
            # PRIMARY KEY (id) USING BTREE: InnoDB's only index; Aurora DSQL's too.
            node.set("using", None)
        elif isinstance(node, exp.ModifyColumn):
            alter_notes.setdefault(
                "MySQL's ALTER TABLE ... MODIFY / CHANGE COLUMN has no Aurora DSQL form and is "
                "left as written (its type as Schema Conversion writes it): Aurora DSQL's ALTER "
                "TABLE cannot change a column's type or make it NOT NULL. A rename is ALTER "
                "TABLE t RENAME COLUMN a TO b, a default ALTER COLUMN c SET DEFAULT ...; for a "
                f"new type, {_NEW_COLUMN_TYPE}",
                [],
            ).append(node.this.name if isinstance(node.this, exp.ColumnDef) else "")
        elif (
            isinstance(node, exp.Command)
            and (node.name or "").strip().upper() in _COMMAND_DDL_KEYWORDS
            # A stored procedure or function has a note of its own (_stored_routine_warnings).
            and not _mysql_routines(_tokenized(node.sql(dialect=_POSTGRES), _MySqlQueryDialect))
        ):
            # Not a stored program's body's statement (_mark_statement_places): its CREATE
            # INDEX is left as written, and gets the note on a statement read only as written.
            index = _is_top_statement(node)
            fulltext = _fulltext_or_spatial_index(node) if index else ""
            if fulltext:
                index_notes.append(fulltext)
                continue
            ddl_notes.setdefault(
                # ASYNC is written in a CREATE INDEX, and the parts the converter cuts before
                # the parse (USING BTREE, a prefix length, ...) are out: its other notes say so.
                _UNREAD_MYSQL_INDEX_CLAUSES
                if index and _is_create_index_command(node)
                else "The converter could not read this statement's MySQL clauses, so it is "
                "left as written: write it for Aurora DSQL by hand (Schema Conversion, Step 2, "
                "converts the source's tables in full).",
                [],
            )
    for create in tree.find_all(exp.Create):
        index = create.this if str(create.args.get("kind") or "").upper() == "INDEX" else None
        name = index.this if isinstance(index, exp.Index) else None
        if isinstance(name, exp.Identifier) and not name.quoted and name.name.upper() == "ASYNC":
            # An index named async (MySQL's needs a name), which Aurora DSQL would read as its
            # ASYNC keyword, the index then named for its table and columns.
            name.set("this", name.name.lower())
            name.set("quoted", True)
    _mysql_drop_notes(tree, ddl_notes)
    _alter_column_notes(tree, alter_notes)
    return [
        *_ddl_warnings(CODE_COLUMN_TYPE, type_notes),
        *_ddl_warnings(CODE_MYSQL_ONLY_DDL, ddl_notes),
        *_ddl_warnings(CODE_ALTER_COLUMN, alter_notes),
        *_add_constraint_warnings(tree, is_postgres=False),
        *(
            [QueryWarning(
                code=CODE_INDEX_FORM,
                classification=Classification.MANUAL,
                message=_unsupported_index_type_message(
                    ", ".join(index_notes), "the statement is left as written and fails there"
                ),
            )]
            if index_notes
            else []
        ),
    ]


_UNREAD_MYSQL_INDEX_CLAUSES = (
    "The converter could not read this CREATE INDEX's MySQL clauses (such as COMMENT, VISIBLE "
    "or KEY_BLOCK_SIZE), so they are left as written, and Aurora DSQL refuses them: write the "
    "index for Aurora DSQL by hand without them (Schema Conversion, Step 2, converts the "
    "source's tables in full). The statement's other notes name what was changed."
)


def _is_create_index_command(command: exp.Command) -> bool:
    """Whether ``command`` is a CREATE [UNIQUE] INDEX sqlglot read only as written."""
    if (command.name or "").strip().upper() != "CREATE":
        return False
    words = _keywords(_tokenized(command.text("expression"), _MySqlQueryDialect))
    return words[:1] == ["INDEX"] or words[:2] == ["UNIQUE", "INDEX"]


def _fulltext_or_spatial_index(command: exp.Command) -> str:
    """``ft (FULLTEXT)`` for a MySQL ``CREATE FULLTEXT | SPATIAL INDEX ft ...`` sqlglot read only
    as written, as Schema Conversion names the index; ``""`` for any other statement."""
    if (command.name or "").strip().upper() != "CREATE":
        return ""
    tokens = _tokenized(command.text("expression"), _MySqlQueryDialect)
    words = _keywords(tokens)
    if len(words) > 2 and words[0] in ("FULLTEXT", "SPATIAL") and words[1] in ("INDEX", "KEY"):
        return f"{tokens[2].text} ({words[0]})"
    return ""


_DROP_INDEX = (
    "MySQL's ALTER TABLE ... DROP INDEX is left as written: Aurora DSQL drops an index with its "
    "own statement, DROP INDEX {name}, as an index belongs to the schema, not the table "
    "(Schema Conversion names it <table>_<index> where two tables in a schema have an index "
    "of that name)."
)
_DROP_FOREIGN_KEY = (
    "MySQL's DROP FOREIGN KEY is written DROP CONSTRAINT, as Aurora DSQL drops a foreign key: "
    "by its constraint name, which Schema Conversion keeps as the source spells it, so quote "
    "the name if it has upper-case letters."
)
_DROP_PRIMARY_KEY = (
    "MySQL's DROP PRIMARY KEY (or DROP INDEX `PRIMARY`) is left as written: Aurora DSQL cannot "
    "drop a table's primary key, which is declared in its CREATE TABLE. Create the table again "
    "with the key you want and copy the rows in (in batches of up to 3,000 rows per "
    "transaction)."
)


_RENAME_INDEX = (
    "MySQL's ALTER TABLE ... RENAME INDEX is left as written: an index on Aurora DSQL belongs to "
    "the schema, not the table. PostgreSQL renames one with ALTER INDEX {old} RENAME TO {new}, "
    "which Aurora DSQL's documentation does not list, so test it on the target; or drop the "
    "index (DROP INDEX {old}) and create it again under its new name with CREATE INDEX ASYNC. "
    "Schema Conversion names an index <table>_<index> where two tables in a schema have an "
    "index of that name."
)
_INDEX_VISIBILITY = (
    "MySQL's ALTER TABLE ... ALTER INDEX ... VISIBLE / INVISIBLE is left as written: Aurora DSQL "
    "has no invisible indexes, so every index is one its planner may use. VISIBLE has nothing to "
    "do there; for INVISIBLE, drop the index (DROP INDEX {name}) and create it again with CREATE "
    "INDEX ASYNC when it is wanted."
)


def _mysql_drop_notes(tree: exp.Expression, notes: "dict[str, list[str]]") -> None:
    """MySQL's ALTER TABLE ... DROP INDEX / DROP FOREIGN KEY / DROP PRIMARY KEY / RENAME INDEX
    / ALTER INDEX ... [IN]VISIBLE, each a PostgreSQL syntax error that passed as "Converted
    cleanly", with a note, in place: DROP FOREIGN KEY is written DROP CONSTRAINT; the others are
    left as written. An index is named in the table's schema, as Aurora DSQL names it. A DROP
    TRIGGER, which names no table in MySQL, is left as written with a note too."""
    for drop in tree.find_all(exp.Drop):
        if str(drop.args.get("kind") or "").upper() == "TRIGGER" and drop.this is not None:
            notes.setdefault(_DROP_TRIGGER.format(name=drop.this.sql(dialect=_POSTGRES)), [])
    for alter in tree.find_all(exp.Alter):
        db = alter.this.args.get("db") if isinstance(alter.this, exp.Table) else None

        def in_schema(name: exp.Expression) -> str:
            index = name.copy()
            if isinstance(index, exp.Identifier):
                index = exp.Table(this=index)
            if isinstance(index, exp.Table) and not index.args.get("db") and db is not None:
                index.set("db", db.copy())  # in the table's schema
            return index.sql(dialect=_POSTGRES)

        for action in alter.args.get("actions") or ():
            if isinstance(action, exp.DropPrimaryKey):
                notes.setdefault(_DROP_PRIMARY_KEY, [])
            elif isinstance(action, exp.RenameIndex):
                notes.setdefault(_RENAME_INDEX.format(
                    old=in_schema(action.this), new=action.args["to"].sql(dialect=_POSTGRES)
                ), [])
            elif isinstance(action, exp.AlterIndex):
                notes.setdefault(_INDEX_VISIBILITY.format(name=in_schema(action.this)), [])
            elif not isinstance(action, exp.Drop):
                continue
            elif str(action.args.get("kind") or "").upper() == "INDEX":
                notes.setdefault(_DROP_INDEX.format(name=in_schema(action.this)), [])
            elif str(action.args.get("kind") or "").upper() == "FOREIGN KEY":
                action.set("kind", "CONSTRAINT")
                notes.setdefault(_DROP_FOREIGN_KEY, [])


_DROP_TRIGGER = (
    "MySQL's DROP TRIGGER {name} is left as written, and fails on Aurora DSQL, where a trigger "
    "belongs to its table: write DROP TRIGGER <trigger> ON <table>, the schema, if any, before "
    "the table's name."
)
_DROP_INDEX_ON_TABLE = (
    "MySQL's DROP INDEX ... ON table is written without its ON table{options}: an index on "
    "Aurora DSQL belongs to the schema, not the table, so its DROP INDEX names the index alone, "
    "in the table's schema. Check the index's name: Schema Conversion names it <table>_<index> "
    "where two tables in a schema have an index of that name."
)


def _without_drop_index_table(sql: str, read: Any) -> "tuple[str, list[str]]":
    """Each MySQL ``DROP INDEX ix ON [db.]t [ALGORITHM [=] ...] [LOCK [=] ...]`` in ``sql``
    written ``DROP INDEX [db.]ix``, as Aurora DSQL drops an index, and the note for each: its ON
    table was a syntax error there, and passed as "Converted cleanly" (sqlglot read no ON db.t
    and no ALGORITHM / LOCK at all). ``DROP INDEX `PRIMARY` ON t``, the table's primary key, is
    left as written with its note."""
    if "DROP" not in sql.upper() or "INDEX" not in sql.upper():
        return sql, []
    tokens = _tokenized(sql, read)
    words = _keywords(tokens)
    notes: list[str] = []
    edits: list[tuple[int, int, str]] = []
    for start, end in _statement_spans(tokens):
        if (
            end - start < 5
            or words[start:start + 2] != ["DROP", "INDEX"]
            or tokens[start + 3].token_type is not TokenType.ON
        ):
            continue
        name, at, schema = tokens[start + 2], start + 5, None
        if at + 1 < end and tokens[at].token_type is TokenType.DOT:
            schema, at = tokens[start + 4], at + 2
        options = at < end
        while at < end and words[at] in ("ALGORITHM", "LOCK"):
            at += 2 if at + 1 < end and tokens[at + 1].token_type is TokenType.EQ else 1
            at += 1  # its value
        if at != end:
            continue  # more than the statement's index, table and options: as written
        if name.text.upper() == "PRIMARY":
            notes.append(_DROP_PRIMARY_KEY)
            continue
        written = sql[name.start:name.end + 1]
        if schema is not None:
            written = f"{sql[schema.start:schema.end + 1]}.{written}"
        edits.append((name.start, tokens[end - 1].end + 1, written))
        notes.append(_DROP_INDEX_ON_TABLE.format(
            options=" and its ALGORITHM / LOCK, which Aurora DSQL does not have" if options else ""
        ))
    for begin, stop, written in reversed(edits):
        sql = sql[:begin] + written + sql[stop:]
    return sql, notes


# Schema Conversion's note on a MySQL COMMENT (converter._comment_warning), for a statement.
_MYSQL_COMMENT_LEFT_OUT = (
    "COMMENT is left out: Aurora DSQL, as PostgreSQL, takes a comment only in its own "
    "statement. It is metadata only -- no data or constraint is affected -- so if you rely on "
    "it, add it again after this statement with COMMENT ON TABLE / COLUMN / FUNCTION ... IS "
    "'...'."
)

_NEW_COLUMN_TYPE = (
    "add a column of that type, copy the values into it (UPDATE in batches of up to 3,000 rows "
    "per transaction), then drop the old column and rename the new one."
)


def _owning_column(node: exp.Expression) -> str:
    """The name of the column a column constraint ``node`` belongs to, or ``""``."""
    column_def = node.find_ancestor(exp.ColumnDef)
    return column_def.name if column_def is not None else ""


_ALTER_COLUMN_TYPE = (
    "ALTER TABLE ... ALTER COLUMN ... TYPE has no Aurora DSQL form and is left as written: "
    "Aurora DSQL's ALTER TABLE cannot change a column's type. Instead, " + _NEW_COLUMN_TYPE
)
_SET_NOT_NULL = (
    "ALTER COLUMN ... SET NOT NULL has no Aurora DSQL form and is left as written: Aurora "
    "DSQL's ALTER TABLE has DROP NOT NULL but no SET NOT NULL, and a NOT NULL is declared only "
    "in the table's CREATE TABLE. To keep NULLs out of new writes, add a CHECK (column IS NOT "
    "NULL) with ALTER TABLE ... ADD CONSTRAINT ... NOT VALID, then check the rows already in "
    "the table with ALTER TABLE ASYNC ... VALIDATE CONSTRAINT ...; for a true NOT NULL, create "
    "the table again with it and copy the rows in (in batches of up to 3,000 rows per "
    "transaction)."
)


_UNREAD_ALTER_COLUMN = (
    "The converter could not read this ALTER COLUMN form, so the statement is left as written: "
    "test it on the target. Aurora DSQL's ALTER COLUMN takes SET DEFAULT, DROP DEFAULT, DROP NOT "
    "NULL, SET STORAGE, DROP EXPRESSION and an identity's forms (ADD GENERATED, SET GENERATED, "
    "RESTART, DROP IDENTITY)."
)


def _misread(node: exp.AlterColumn) -> bool:
    """Whether sqlglot read an ALTER COLUMN as none of its forms -- SET STATISTICS, SET
    STORAGE, SET COMPRESSION, SET (...), SET GENERATED, SET INCREMENT BY ... -- which it writes
    DROP DEFAULT, a change the statement never asked for, then the form itself after it."""
    return node.args.get("allow_null") is None and all(
        node.args.get(arg) is None or node.args.get(arg) is False
        for arg in ("dtype", "default", "comment", "visible", "drop")
    )


def _alter_column_notes(tree: exp.Expression, notes: "dict[str, list[str]]") -> None:
    """ALTER COLUMN ... TYPE and ... SET NOT NULL, which Aurora DSQL's ALTER TABLE does not
    have, each with its note (DROP NOT NULL, SET / DROP DEFAULT are Aurora DSQL's own)."""
    for node in tree.find_all(exp.AlterColumn):
        if node.args.get("dtype") is not None:
            notes.setdefault(_ALTER_COLUMN_TYPE, []).append(node.name)
        elif node.args.get("allow_null") is False and not node.args.get("drop"):
            notes.setdefault(_SET_NOT_NULL, []).append(node.name)


# PostgreSQL's serial types, and the integer each is.
_PG_SERIAL_TYPES = {
    "smallserial": "smallint", "serial2": "smallint",
    "serial": "integer", "serial4": "integer",
    "bigserial": "bigint", "serial8": "bigint",
}
_PG_IDENTITY_TYPES = {_DT.SMALLINT: "smallint", _DT.INT: "integer", _DT.BIGINT: "bigint"}


def _pg_serial(kind: exp.DataType) -> Optional[str]:
    """The serial type ``kind`` is, as PostgreSQL names it (``serial4``, sqlglot reads as a
    user-defined type, included), else ``None``."""
    if kind.this in (_DT.SMALLSERIAL, _DT.SERIAL, _DT.BIGSERIAL):
        return kind.this.value.lower()
    named = kind.args.get("kind") if kind.this is _DT.USERDEFINED else None
    name = named.name.lower() if isinstance(named, exp.Identifier) else ""
    return name if name in _PG_SERIAL_TYPES else None


def _identity_options(identity: exp.GeneratedAsIdentityColumnConstraint) -> "list[str]":
    """An identity's sequence options as PostgreSQL writes them, each one read: START WITH,
    INCREMENT BY, MINVALUE, MAXVALUE, CYCLE / NO CYCLE."""
    options = [
        f"{word} {identity.args[arg].sql(dialect=_POSTGRES)}"
        for arg, word in (
            ("start", "START WITH"), ("increment", "INCREMENT BY"),
            ("minvalue", "MINVALUE"), ("maxvalue", "MAXVALUE"),
        )
        if identity.args.get(arg) is not None
    ]
    cycle = identity.args.get("cycle")
    if cycle is not None:
        options.append("CYCLE" if cycle else "NO CYCLE")
    return options


def _pg_identity_column(column_def: exp.ColumnDef, notes: "dict[str, list[str]]") -> None:
    """A CREATE TABLE's serial or identity column written as Schema Conversion writes a
    generated key, in place, with a note: a bigint identity with its CACHE stated, which is
    the only one Aurora DSQL takes. ``serial`` was ``INT GENERATED BY DEFAULT AS IDENTITY``,
    and an identity kept its integer type and had no CACHE, each "Converted cleanly". An
    identity's ALWAYS and its options (START WITH, INCREMENT BY, ...) are kept."""
    from dsql_migrator.core.converter import _IDENTITY_CACHE_SIZE

    kind = column_def.args["kind"]
    constraints = list(column_def.args.get("constraints") or ())
    identity = next(
        (
            c for c in constraints
            if isinstance(c.args.get("kind"), exp.GeneratedAsIdentityColumnConstraint)
            and c.args["kind"].args.get("expression") is None
        ),
        None,
    )
    serial = _pg_serial(kind)
    source = _PG_SERIAL_TYPES[serial] if serial else _PG_IDENTITY_TYPES.get(kind.this)
    if source is None or (serial is None and identity is None):
        return
    # sqlglot cannot read an identity's CACHE, so the clause is written as text -- its
    # options too: sqlglot wrote a MINVALUE / MAXVALUE only beside a START, INCREMENT or CYCLE,
    # and ``MAXVALUE 100CYCLE``.
    always = identity is not None and identity.args["kind"].this is True
    head = f"GENERATED {'ALWAYS' if always else 'BY DEFAULT'} AS IDENTITY"
    options = _identity_options(identity.args["kind"]) if identity is not None else []
    written = f"{head} ({' '.join(options)})" if options else head
    clause = f"{head} ({' '.join([*options, f'CACHE {_IDENTITY_CACHE_SIZE}'])})"
    generated = exp.ColumnConstraint(kind=exp.var(clause))
    if identity is not None:
        constraints[constraints.index(identity)] = generated
    else:
        constraints.insert(0, generated)
    column_def.set("kind", exp.DataType(this=_DT.BIGINT))
    column_def.set("constraints", constraints)
    widened = "" if source == "bigint" else f", so the column is widened from {source} to bigint"
    notes.setdefault(
        f"{serial.upper() if serial else written} is written BIGINT {clause}, as "
        "Schema Conversion writes a generated key: Aurora DSQL generates a value only through "
        f"an identity on a bigint column, with its CACHE stated{widened}. With that cache the "
        "values are unique but not in insert order across connections, and gaps appear; CACHE "
        "1 keeps them closer to that order, at a cost under concurrent inserts.",
        [],
    ).append(column_def.name)


# An ALTER TABLE action's first word that adds a constraint, not a column (sqlglot's tokenizer
# reads PRIMARY KEY and FOREIGN KEY as one token).
_ADDED_CONSTRAINT_WORDS = frozenset(
    {"CONSTRAINT", "CHECK", "FOREIGN", "UNIQUE", "PRIMARY", "EXCLUDE"}
)
# What ends an added column's type: a constraint, which Aurora DSQL's ADD COLUMN refuses.
_COLUMN_CONSTRAINT_WORDS = frozenset(
    {"NOT", "NULL", "DEFAULT", "CHECK", "PRIMARY", "UNIQUE", "REFERENCES", "GENERATED",
     "CONSTRAINT"}
)
# A quoted name or a string, never read as a keyword.
_NO_KEYWORD_TOKENS = frozenset({
    TokenType.IDENTIFIER, TokenType.STRING, TokenType.NATIONAL_STRING, TokenType.RAW_STRING,
    TokenType.HEREDOC_STRING, TokenType.BYTE_STRING, TokenType.HEX_STRING, TokenType.BIT_STRING,
    TokenType.UNICODE_STRING,
})


def _tokenized(sql: str, read: Any) -> "list[Token]":
    """``sql``'s tokens in the ``read`` dialect, or none when it cannot be tokenized."""
    try:
        return read().tokenize(sql)
    except sqlglot.errors.SqlglotError:
        return []


def _keywords(tokens: "Sequence[Token]") -> "list[str]":
    """Each token's text upper-cased, a quoted name or a string blanked: never a keyword."""
    return [
        "" if token.token_type in _NO_KEYWORD_TOKENS else token.text.upper() for token in tokens
    ]


_UNREAD_COLUMN_TYPE = (
    "Aurora DSQL has no {type} column type, and the converter could read this ALTER TABLE only "
    "as written, so the type is left as written: make it {target}, as Schema Conversion does."
)


def _command_alter_column_notes(
    sql: str, type_notes: "dict[str, list[str]]", alter_notes: "dict[str, list[str]]"
) -> None:
    """The column changes of a PostgreSQL ALTER TABLE sqlglot read only as written, told from
    its tokens, as a statement it reads is noted (:func:`_rewrite_pg_ddl`): an ADD COLUMN's
    constraint or serial type (Aurora DSQL's ADD COLUMN takes a name and a type only), its type
    Aurora DSQL has no column of (an array: jsonb), an ALTER COLUMN ... TYPE or SET NOT NULL,
    and an ALTER COLUMN form Aurora DSQL does not list (SET STATISTICS, SET COMPRESSION, SET
    (...), RESET (...)). Only ADD CONSTRAINT was checked (:func:`_command_add_constraint_notes`),
    so each such statement was "Converted cleanly"."""
    from dsql_migrator.core.converter_postgres import substitute_pg_unsupported_type

    try:
        tokens = Postgres().tokenize(sql)
    except sqlglot.errors.SqlglotError:
        return
    words = [
        "" if token.token_type in _NO_KEYWORD_TOKENS else token.text.upper() for token in tokens
    ]
    if words[:2] != ["ALTER", "TABLE"]:
        return
    at = 2 + (2 if words[2:4] == ["IF", "EXISTS"] else 0)
    at += 1 if at < len(words) and words[at] == "ONLY" else 0
    at += 1  # the table's name, schema-qualified or not, and an inheritance *
    while at + 1 < len(tokens) and tokens[at].token_type is TokenType.DOT:
        at += 2
    at += 1 if at < len(tokens) and tokens[at].token_type is TokenType.STAR else 0
    actions, start, depth = [], at, 0
    for index in range(at, len(tokens)):
        depth += {TokenType.L_PAREN: 1, TokenType.R_PAREN: -1}.get(tokens[index].token_type, 0)
        if depth == 0 and tokens[index].token_type is TokenType.COMMA:
            actions.append((start, index))
            start = index + 1
    actions.append((start, len(tokens)))
    for first, end in actions:
        action = words[first:end]
        verb, second = (action + ["", ""])[:2]
        if verb == "ADD" and second.split(" ")[0] not in _ADDED_CONSTRAINT_WORDS:
            name = first + (2 if second == "COLUMN" else 1)
            name += 3 if words[name:name + 3] == ["IF", "NOT", "EXISTS"] else 0
            type_end, depth = name + 1, 0
            while type_end < end:
                depth += {TokenType.L_PAREN: 1, TokenType.R_PAREN: -1}.get(
                    tokens[type_end].token_type, 0
                )
                if depth == 0 and words[type_end].split(" ")[0] in _COLUMN_CONSTRAINT_WORDS:
                    break
                type_end += 1
            if name >= end or type_end == name + 1:
                continue
            column = tokens[name].text
            written = sql[tokens[name + 1].start:tokens[type_end - 1].end + 1]
            if type_end < end or written.lower() in _PG_SERIAL_TYPES:
                alter_notes.setdefault(_ADD_COLUMN_CONSTRAINT, []).append(column)
            # int[], int[3], int ARRAY, int ARRAY[3]: an array, any size.
            spelled = re.sub(
                r"\s*(?:\[\s*\d*\s*\]|\barray\b(?:\s*\[\s*\d*\s*\])?)\s*$", "[]",
                " ".join(written.lower().split()),
            )
            target, _note = substitute_pg_unsupported_type(spelled)
            if target is not None:
                type_notes.setdefault(
                    _UNREAD_COLUMN_TYPE.format(type=written, target=target), []
                ).append(column)
        elif verb == "ALTER" and second != "CONSTRAINT":
            name = first + (2 if second == "COLUMN" else 1)
            if name >= end:
                continue
            change = words[name + 1:end]  # after the column's name, which may be "type"
            if "TYPE" in change:
                alter_notes.setdefault(_ALTER_COLUMN_TYPE, []).append(tokens[name].text)
            elif change[:3] == ["SET", "NOT", "NULL"]:
                alter_notes.setdefault(_SET_NOT_NULL, []).append(tokens[name].text)
            elif change[:2] in (
                ["SET", "STATISTICS"], ["SET", "COMPRESSION"], ["SET", "("], ["RESET", "("]
            ):
                # Forms Aurora DSQL's ALTER COLUMN does not list (it lists SET STORAGE).
                alter_notes.setdefault(_UNREAD_ALTER_COLUMN, []).append(tokens[name].text)


def _rewrite_pg_ddl(tree: exp.Expression) -> "list[QueryWarning]":
    """A PostgreSQL CREATE TABLE / ALTER TABLE ADD COLUMN's column types Aurora DSQL lacks,
    written as Schema Conversion writes them, in place, each with that step's MANUAL note
    (:func:`~dsql_migrator.core.converter_postgres.substitute_pg_unsupported_type`): an array
    is jsonb, a range text, money numeric(23,4), xml / bit / tsvector / a geometric type text.
    A column's COLLATE of a collation Aurora DSQL lacks is left out, as there.
    An array is a column type Aurora DSQL refuses (0A000), not a value: in an expression, a
    cast (``x::int[]``), a function's parameter or result, or a SELECT's column definition
    list (``AS x(tags text[])``) it is supported and left alone (:func:`_column_place`). A
    CREATE TABLE's serial or identity column is a bigint identity with its CACHE
    (:func:`_pg_identity_column`). ALTER COLUMN ... TYPE / SET NOT NULL, which Aurora DSQL's
    ALTER TABLE does not have, an ADD COLUMN's constraints (a serial type's identity among
    them) and an ADD CONSTRAINT are flagged as for a MySQL source, also in an ALTER TABLE
    sqlglot read only as written (:func:`_command_alter_column_notes`)."""
    from dsql_migrator.core.converter import _strip_column_collation
    from dsql_migrator.core.converter_postgres import substitute_pg_unsupported_type

    type_notes: dict[str, list[str]] = {}
    alter_notes: dict[str, list[str]] = {}
    for column_def in list(tree.find_all(exp.ColumnDef)):
        place = _column_place(column_def)
        kind = column_def.args.get("kind")
        if place not in ("table", "add") or not isinstance(kind, exp.DataType):
            continue
        if any(
            isinstance(c.args.get("kind"), exp.CollateColumnConstraint)
            and _key_collation_changes_order(c.args["kind"].this, is_postgres=True)
            for c in column_def.args.get("constraints") or ()
        ):
            type_notes.setdefault(
                _strip_column_collation(column_def, engine="PostgreSQL"), []
            ).append(column_def.name)
        if place == "add":
            _add_column_constraints(column_def, alter_notes)
            if _pg_serial(kind) is not None:
                # sqlglot writes it INT GENERATED BY DEFAULT AS IDENTITY NOT NULL.
                alter_notes.setdefault(_ADD_COLUMN_CONSTRAINT, []).append(column_def.name)
        else:
            _pg_identity_column(column_def, type_notes)
            kind = column_def.args["kind"]
        written = kind.sql(dialect=_POSTGRES).lower()
        if kind.this is _DT.ARRAY:
            written = re.sub(r"\[\s*\d*\s*\]", "[]", written)  # int[3]: an array, any size
        target, note = substitute_pg_unsupported_type(written)
        if target is None or note is None:
            continue
        column_def.set("kind", exp.DataType.build(target, dialect=_POSTGRES))
        example = " (an empty array is '[]'::jsonb)" if target == "jsonb" else ""
        if any(
            isinstance(c.args.get("kind"), exp.DefaultColumnConstraint)
            and not _is_null_default(c.args.get("kind"))
            for c in column_def.args.get("constraints") or ()
        ):
            note += (
                f" Its DEFAULT is left as written: write it as a {target} value{example}."
                if place == "table"
                else " Its DEFAULT is left as written, and ADD COLUMN takes none: once the "
                f"column is added, set it with ALTER TABLE ... ALTER COLUMN {column_def.name} "
                f"SET DEFAULT ..., as a {target} value{example}."
            )
        type_notes.setdefault(note, []).append(column_def.name)
    _alter_column_notes(tree, alter_notes)
    for command in tree.find_all(exp.Command):
        if str(command.this or "").strip().upper() == "ALTER":
            _command_alter_column_notes(command.sql(dialect=_POSTGRES), type_notes, alter_notes)
    return [
        *_ddl_warnings(CODE_COLUMN_TYPE, type_notes),
        *_ddl_warnings(CODE_ALTER_COLUMN, alter_notes),
        *_add_constraint_warnings(tree, is_postgres=True),
    ]


# ALTER TABLE ... ADD CONSTRAINT as Aurora DSQL takes it (its ALTER TABLE lists ADD
# table_constraint NOT VALID, a CHECK or FOREIGN KEY, and ADD ... UNIQUE USING INDEX).
_NOT_VALID_ADDED = (
    "NOT VALID is added: Aurora DSQL adds a CHECK or FOREIGN KEY to an existing table only NOT "
    "VALID. The constraint then checks every new write, but not the rows already in the "
    "table: check those with ALTER TABLE ASYNC {table} VALIDATE CONSTRAINT {name}, which runs "
    "as a job (sys.jobs)."
)
_NOT_VALID_EACH = (
    "Aurora DSQL adds a CHECK or FOREIGN KEY to an existing table only NOT VALID, so this "
    "statement is refused as written: add each one with its own ALTER TABLE ... ADD "
    "CONSTRAINT ... NOT VALID, then check the rows already in the table with ALTER TABLE "
    "ASYNC ... VALIDATE CONSTRAINT ..., which runs as a job (sys.jobs)."
)
_ADD_PRIMARY_KEY = (
    "Aurora DSQL's ALTER TABLE cannot add a PRIMARY KEY, so this is left as written: a table's "
    "primary key is declared in its CREATE TABLE. Create the table again with the key and "
    "copy the rows in (in batches of up to 3,000 rows per transaction)."
)
_ADD_UNIQUE = (
    "Aurora DSQL's ALTER TABLE adds a UNIQUE constraint only over a unique index that is "
    "already built, so this is left as written: run CREATE UNIQUE INDEX ASYNC name ON table "
    "(columns), then, once it is built, ALTER TABLE table ADD CONSTRAINT name UNIQUE USING "
    "INDEX name."
)


def _add_constraint_warnings(
    tree: exp.Expression, *, is_postgres: bool
) -> "list[QueryWarning]":
    """ALTER TABLE ... ADD CONSTRAINT as Aurora DSQL takes it, in place, with a MANUAL note
    (both sources): one CHECK or FOREIGN KEY written without NOT VALID gets it, several are
    each their own statement; a PRIMARY KEY or a UNIQUE (not over an index) is left as
    written. Each passed as "Converted cleanly", and Aurora DSQL refused it. An index (MySQL's
    ADD INDEX, a named UNIQUE KEY) has its own note (:func:`_rewrite_mysql_ddl`). On a
    PostgreSQL source, an ALTER sqlglot read only as written is told from its tokens
    (:func:`_command_add_constraint_notes`)."""
    found: list[str] = []
    for alter in tree.find_all(exp.Alter):
        actions = list(alter.args.get("actions") or ())
        checks = []
        for action in actions:
            if not isinstance(action, exp.AddConstraint):
                continue
            for item in action.expressions:
                named = item if isinstance(item, exp.Constraint) else None
                for kind in item.expressions if named is not None else [item]:
                    if isinstance(kind, (exp.ForeignKey, exp.CheckColumnConstraint)):
                        checks.append((action, named))
                    elif isinstance(kind, (exp.PrimaryKey, exp.PrimaryKeyColumnConstraint)):
                        found.append(_ADD_PRIMARY_KEY)
                    elif isinstance(kind, exp.UniqueColumnConstraint) and not (
                        isinstance(kind.this, exp.Schema) and kind.this.this is not None
                    ):
                        found.append(_ADD_UNIQUE)
        # sqlglot reads one NOT VALID, at the statement's end: the last action's.
        last = actions[-1] if actions else None
        alone = (
            len(checks) == 1
            and checks[0][0] is last
            and isinstance(last, exp.AddConstraint)
            and len(last.expressions) == 1
        )
        if not checks or (alone and alter.args.get("not_valid")):
            continue
        if alone:
            alter.set("not_valid", True)
            named = checks[0][1]
            found.append(_NOT_VALID_ADDED.format(
                table=alter.this.sql(dialect=_POSTGRES),
                name=named.this.sql(dialect=_POSTGRES) if named is not None else "<its name>",
            ))
        else:
            found.append(_NOT_VALID_EACH)
    if is_postgres:
        # A MySQL one sqlglot could not read is flagged whole (_rewrite_mysql_ddl).
        for command in tree.find_all(exp.Command):
            if str(command.this or "").strip().upper() == "ALTER":
                found.extend(_command_add_constraint_notes(command.sql(dialect=_POSTGRES)))
    return [
        QueryWarning(code=CODE_ADD_CONSTRAINT, classification=Classification.MANUAL, message=m)
        for m in dict.fromkeys(found)
    ]


def _command_add_constraint_notes(sql: str) -> "list[str]":
    """The ADD CONSTRAINT notes of an ALTER TABLE sqlglot read only as written (an unnamed
    CHECK, several constraints NOT VALID), told from its tokens: a CHECK or FOREIGN KEY
    without a NOT VALID of its own, a PRIMARY KEY, a UNIQUE not USING INDEX."""
    try:
        tokens = Postgres().tokenize(sql)
    except sqlglot.errors.SqlglotError:
        return []
    words = [token.text.upper() for token in tokens]
    notes, checks, not_valid, depth = [], 0, 0, 0
    for index, token in enumerate(tokens):
        depth += {TokenType.L_PAREN: 1, TokenType.R_PAREN: -1}.get(token.token_type, 0)
        if depth or index + 1 >= len(words):
            continue
        if words[index] == "NOT" and words[index + 1] == "VALID":
            not_valid += 1
        if words[index] != "ADD":
            continue
        at = index + 3 if words[index + 1] == "CONSTRAINT" else index + 1
        # The first word: sqlglot's tokenizer reads PRIMARY KEY, FOREIGN KEY as one token.
        word = words[at].split()[0] if at < len(words) and words[at] else ""
        if word in ("CHECK", "FOREIGN"):
            checks += 1
        elif word == "PRIMARY":
            notes.append(_ADD_PRIMARY_KEY)
        elif word == "UNIQUE" and (words[at + 1] if at + 1 < len(words) else "") != "USING":
            notes.append(_ADD_UNIQUE)
    if checks > not_valid:
        notes.append(_NOT_VALID_EACH)
    return notes


# ---------------------------------------------------------------------------------------
# Statements Aurora DSQL refuses whole (both sources), each "Converted cleanly" before: its DML
# is INSERT, UPDATE and DELETE only; it has no TRUNCATE and no temporary tables; and it takes
# a sequence only with its CACHE stated, as 1 or at least 65536.
# ---------------------------------------------------------------------------------------

_MERGE_NOTE = (
    "Aurora DSQL has no MERGE, so this statement is left as written. When it matches on a "
    "primary key or a unique index, write it as INSERT ... ON CONFLICT (key) DO UPDATE SET "
    "...; otherwise as an UPDATE of the matched rows and an INSERT ... SELECT ... WHERE NOT "
    "EXISTS (...) of the others (and a DELETE for a WHEN MATCHED THEN DELETE), in one "
    "transaction."
)
_TRUNCATE_NOTE = (
    "Aurora DSQL has no TRUNCATE, so this statement is left as written: empty the table with "
    "DELETE FROM in batches of up to 3,000 rows per transaction, or drop it and create it "
    "again (DROP TABLE, then CREATE TABLE)."
)
_TEMPORARY_NOTE = (
    "Aurora DSQL has no temporary tables or views, so this statement is left as written: for "
    "a result used within one statement, use a CTE (WITH ...) or a subquery; otherwise create "
    "a regular table with a session-specific name and drop it when done."
)
_SEQUENCE_CACHE_NOTE = (
    "Aurora DSQL takes a sequence only with its CACHE stated, as 1 (one value at a time, in "
    "order) or at least 65536 (faster under concurrent inserts, but each session takes a "
    "block, so values arrive out of order with gaps), so this statement is left as written: "
    "give it CACHE 1 or CACHE 65536."
)
_CREATE_TABLE_AS_NOTE = (
    "Aurora DSQL creates no table from a query (CREATE TABLE ... AS, SELECT ... INTO), so this "
    "statement is left as written: create the table with CREATE TABLE and a primary key, then "
    "fill it with INSERT INTO ... SELECT ..., up to 3,000 rows per transaction."
)
_MATERIALIZED_VIEW_NOTE = (
    "Aurora DSQL has no materialized views, so this statement is left as written: use a view "
    "(CREATE VIEW), or a table filled with INSERT INTO ... SELECT ... that the application "
    "refreshes."
)
# The smallest CACHE above 1 Aurora DSQL takes (the one the tool writes for an identity).
_ACCEPTED_SEQUENCE_CACHE = 65536


def _refused_cache(cache: object) -> bool:
    """Whether a sequence's CACHE (``None`` when not stated) is one Aurora DSQL refuses."""
    if not isinstance(cache, exp.Literal) or cache.is_string:
        return cache is None
    try:
        value = int(cache.this)
    except ValueError:
        return False
    return value != 1 and value < _ACCEPTED_SEQUENCE_CACHE


def _create_head(words: "Sequence[str]") -> "tuple[bool, int]":
    """Whether a CREATE's ``words`` make it temporary, and where the kind of object it creates
    is named: CREATE [OR REPLACE] [GLOBAL | LOCAL] [TEMP | TEMPORARY] [UNLOGGED | RECURSIVE]
    kind. A TEMP anywhere else is a name (``CREATE SCHEMA temp``)."""
    at = 1 + (2 if list(words[1:3]) == ["OR", "REPLACE"] else 0)
    at += 1 if at < len(words) and words[at] in ("GLOBAL", "LOCAL") else 0
    temporary = at < len(words) and words[at] in ("TEMP", "TEMPORARY")
    at += 1 if temporary else 0
    at += 1 if at < len(words) and words[at] in ("UNLOGGED", "RECURSIVE") else 0
    return temporary, at


def _sequence_cache_refused(
    verb: str, tokens: "Sequence[Token]", words: "Sequence[str]", at: int
) -> bool:
    """Whether a CREATE / ALTER SEQUENCE read only as written, ``SEQUENCE`` at ``at``, states a
    CACHE Aurora DSQL refuses -- a CREATE SEQUENCE none -- read after the sequence's name (which
    may be "cache")."""
    at += 1
    if list(words[at:at + 3]) == ["IF", "NOT", "EXISTS"]:
        at += 3
    elif list(words[at:at + 2]) == ["IF", "EXISTS"]:
        at += 2
    at += 1  # the sequence's name, schema-qualified or not
    while at + 1 < len(tokens) and tokens[at].token_type is TokenType.DOT:
        at += 2
    for index in range(at, len(words) - 1):
        if words[index] == "CACHE":
            value = tokens[index + 1]
            return value.token_type is TokenType.NUMBER and _refused_cache(
                exp.Literal.number(value.text)
            )
    return verb == "CREATE"  # an ALTER SEQUENCE keeps its CACHE


def _runs_merge(verb: str, rest: str, read: Any) -> bool:
    """Whether an EXPLAIN or a PREPARE read only as written (``rest``, after its verb) holds a
    MERGE: EXPLAIN's statement after its options (``(ANALYZE, ...)``, ANALYZE, VERBOSE),
    PREPARE's after its AS."""
    tokens = _tokenized(rest, read)
    words = _keywords(tokens)
    explain = verb == "EXPLAIN"
    at, depth = (0 if explain else len(words)), 0
    for index, token in enumerate(tokens):
        depth += {TokenType.L_PAREN: 1, TokenType.R_PAREN: -1}.get(token.token_type, 0)
        if explain and index == 0 and depth == 0:
            break  # no (options)
        if depth == 0 and (explain or words[index] == "AS"):
            at = index + 1
            break
    while explain and at < len(words) and words[at] in ("ANALYZE", "ANALYSE", "VERBOSE"):
        at += 1
    return at < len(words) and words[at] == "MERGE"


def _refused_statement_warnings(tree: exp.Expression, read: Any) -> "list[QueryWarning]":
    """A MANUAL note for each statement Aurora DSQL refuses whole, left as written (both
    sources): a MERGE (anywhere, a WITH's, an EXPLAIN's and a PREPARE's included), a TRUNCATE,
    a temporary table or view (CREATE TEMPORARY ..., SELECT ... INTO TEMP, MySQL's DROP
    TEMPORARY TABLE), a CREATE SEQUENCE with no CACHE or one between 2 and 65535, an ALTER
    SEQUENCE ... CACHE of that range, a table created from a query (CREATE TABLE ... AS or
    ... SELECT, SELECT ... INTO a table), a materialized view, and a PostgreSQL source's stored
    program of a kind it has none of (:func:`_postgres_program_warnings`). A statement sqlglot
    read only as written is told from its
    tokens in the ``read`` dialect: TEMP only where CREATE's head says it, SEQUENCE only as the
    kind of object a CREATE or an ALTER names, never a name."""
    merge = tree.find(exp.Merge) is not None
    truncate = tree.find(exp.TruncateTable) is not None
    table_as = any(_into_creates_table(into) for into in tree.find_all(exp.Into))
    materialized = False
    temporary = any(into.args.get("temporary") for into in tree.find_all(exp.Into)) or any(
        drop.args.get("temporary") for drop in tree.find_all(exp.Drop)
    )
    sequence_cache = False
    for create in tree.find_all(exp.Create):
        properties = create.args.get("properties")
        temporary = temporary or any(
            isinstance(prop, exp.TemporaryProperty)
            for prop in (properties.expressions if properties is not None else ())
        )
        kind = str(create.args.get("kind") or "").upper()
        props = properties.expressions if properties is not None else ()
        if kind == "TABLE" and (
            isinstance(create.args.get("expression"), (exp.Query, exp.Values))
            or any(isinstance(prop, exp.ExecuteAsProperty) for prop in props)
        ):
            table_as = True
        if kind == "VIEW" and any(isinstance(prop, exp.MaterializedProperty) for prop in props):
            materialized = True
        if kind == "SEQUENCE":
            sequence = create.find(exp.SequenceProperties)
            if _refused_cache(sequence.args.get("cache") if sequence is not None else None):
                sequence_cache = True
    postgres = isinstance(read, type) and issubclass(read, Postgres)
    programs: list[str] = []
    for command in tree.find_all(exp.Command):
        # Its verb and the text after it (a comment before it is no word).
        verb = str(command.this or "").strip().upper()
        rest = command.text("expression")
        if verb in ("EXPLAIN", "PREPARE"):
            merge = merge or _runs_merge(verb, rest, read)
            continue
        merge = merge or verb == "MERGE"
        truncate = truncate or verb == "TRUNCATE"
        if verb not in ("CREATE", "ALTER"):
            continue
        tokens = _tokenized(f"{verb} {rest}", read)
        words = _keywords(tokens)
        temp, at = _create_head(words) if verb == "CREATE" else (False, 1)
        kind = words[at] if at < len(words) else ""
        temporary = temporary or (temp and kind in ("TABLE", "VIEW", "SEQUENCE"))
        materialized = materialized or (
            verb == "CREATE" and list(words[at:at + 2]) == ["MATERIALIZED", "VIEW"]
        )
        if kind == "SEQUENCE" and _sequence_cache_refused(verb, tokens, words, at):
            sequence_cache = True
        if postgres:
            programs.extend(_postgres_program_warnings(tokens))
    found = [
        *((True, note, CODE_STORED_PROGRAM) for note in dict.fromkeys(programs)),
        (merge, _MERGE_NOTE, CODE_MERGE),
        (truncate, _TRUNCATE_NOTE, CODE_TRUNCATE),
        (sequence_cache, _SEQUENCE_CACHE_NOTE, CODE_SEQUENCE_CACHE),
        (temporary, _TEMPORARY_NOTE, CODE_TEMPORARY_TABLE),
        (table_as, _CREATE_TABLE_AS_NOTE, CODE_CREATE_TABLE_AS),
        (materialized, _MATERIALIZED_VIEW_NOTE, CODE_MATERIALIZED_VIEW),
    ]
    return [
        QueryWarning(code=code, classification=Classification.MANUAL, message=note)
        for refused, note, code in found
        if refused
    ]


def _drop_from_dual(tree: exp.Expression) -> None:
    """``SELECT ... FROM DUAL`` without its FROM, in place: MySQL's DUAL is no table on
    Aurora DSQL (the converted SQL failed with 'relation "dual" does not exist'), and a
    PostgreSQL SELECT needs no FROM, WHERE included. Only a FROM that is DUAL alone, and
    never a backquoted `dual`: MySQL's keyword is never quoted, so that is a real table."""
    for select in tree.find_all(exp.Select):
        source = select.args.get("from_") or select.args.get("from")
        table = getattr(source, "this", None)
        if (
            isinstance(table, exp.Table)
            and _is_dual_keyword(table)
            and not table.alias
            and not select.args.get("joins")
        ):
            select.set("from_" if "from_" in select.args else "from", None)


def _is_dual_keyword(table: exp.Table) -> bool:
    """MySQL's DUAL: unqualified and unquoted (a backquoted `dual` is a real table)."""
    this = table.args.get("this")
    return (
        not table.args.get("db")
        and isinstance(this, exp.Identifier)
        and not this.quoted
        and this.name.lower() == "dual"
    )


def _key(identifier: object) -> str:
    """How PostgreSQL names ``identifier``: as written when quoted, folded when not -- so a
    backquoted `O` and an unquoted O are two names on Aurora DSQL."""
    if isinstance(identifier, exp.TableAlias):
        identifier = identifier.this
    if not isinstance(identifier, exp.Identifier):
        return ""
    name = identifier.name or ""
    return name if identifier.quoted else pg_fold_unquoted(name)


def _output_identifiers(
    query: Optional[exp.Expression], alias: Optional[exp.Expression]
) -> "list[exp.Identifier]":
    """The identifiers that name what a derived table or CTE puts out: its column list,
    else its select list's labels (an alias, or a column's own name)."""
    columns = [c for c in (getattr(alias, "columns", None) or []) if isinstance(c, exp.Identifier)]
    if columns:
        return columns
    while isinstance(query, (exp.SetOperation, exp.Subquery)):
        query = query.this  # a UNION's names are its first branch's
    if not isinstance(query, exp.Select):
        return []
    found: list[exp.Identifier] = []
    for projection in query.expressions:
        if isinstance(projection, exp.Alias):
            label = projection.args.get("alias")
        elif isinstance(projection, exp.Column):
            label = projection.args.get("this")
        else:
            label = None
        if isinstance(label, exp.Identifier):
            found.append(label)
    return found


def _with_of(query: exp.Expression) -> Optional[exp.With]:
    found = query.args.get("with_") or query.args.get("with")
    return found if isinstance(found, exp.With) else None


# The nodes a name's scope is decided at: a query level or a DML statement.
_SCOPE_NODES = (exp.Select, exp.SetOperation, exp.Update, exp.Delete, exp.Insert)


def _scope_of(node: exp.Expression) -> Optional[exp.Expression]:
    node = node.parent
    while node is not None and not isinstance(node, _SCOPE_NODES):
        node = node.parent
    return node


def _from_items(select: exp.Expression) -> "list[exp.Expression]":
    """The FROM items a query level or DML statement names (a Select's FROM and JOINs, an
    UPDATE / DELETE target and its joins, DELETE's USING), a parenthesised join's own
    items included."""
    items: list = []
    if isinstance(select, (exp.Update, exp.Delete)):
        items.append(select.this)
        for part in ("from_", "from"):
            source = select.args.get(part)
            if source is not None:
                items.append(getattr(source, "this", None))
        using = select.args.get("using")
        if isinstance(using, list):
            items.extend(using)
    elif isinstance(select, exp.Select):
        source = select.args.get("from_") or select.args.get("from")
        items.append(getattr(source, "this", None))
        items.extend(j.this for j in (select.args.get("joins") or []))
    out: list = []
    for item in items:
        if isinstance(item, exp.Expression):
            out.extend(_source_items(item))
    return out


def _is_join_container(item: Optional[exp.Expression]) -> bool:
    """A parenthesised join -- (b JOIN c) reads as Subquery(Table(b, joins=[...])),
    ((b JOIN c) JOIN d) as Subquery(Subquery(...), joins=[...]), and ((SELECT ...) x JOIN
    c), the form MySQL stores every join that starts with a derived table in, as
    Subquery(Subquery(..., alias=x, joins=[...])) -- not a derived table: no alias, and a
    table or an aliased derived table at the bottom (``((SELECT ...)) AS x`` is one)."""
    if not isinstance(item, exp.Subquery) or item.args.get("alias"):
        return False
    inner = item.this
    while isinstance(inner, exp.Subquery) and not inner.args.get("alias"):
        inner = inner.this
    return isinstance(inner, (exp.Table, exp.Subquery))


def _source_items(item: Optional[exp.Expression]) -> "list[exp.Expression]":
    """The sources one FROM entry brings into scope, in written order: a table, a derived
    table, a LATERAL, and a parenthesised join's own entries -- whose joins sqlglot hangs
    on its first entry, a table or a derived table alike."""
    out: list = []
    pending = [item] if isinstance(item, exp.Expression) else []
    while pending:
        current = pending.pop(0)
        joined = [j.this for j in (current.args.get("joins") or []) if j.this is not None]
        if _is_join_container(current):
            pending[:0] = [current.this] + joined
            continue
        out.append(current)
        pending[:0] = joined  # ((b JOIN c) JOIN d): c before d
    return out


class _Scopes:
    """The statement's own names, resolved per scope and memoized for one scan (a wide
    statement asked for them once per column made the scan quadratic)."""

    def __init__(
        self,
        tree: exp.Expression,
        table_columns: "Optional[Callable[[exp.Table], Optional[frozenset]]]" = None,
        table_spellings: "Optional[Callable[[exp.Table], Optional[frozenset]]]" = None,
    ) -> None:
        self.aliases = {_key(n) for n in tree.find_all(exp.TableAlias) if n.name}
        # A real table's columns as the source spells them (Schema Conversion keeps each so,
        # quoted), when the Query Converter has them.
        self._table_spellings = table_spellings
        self._ctes: dict = {}
        self._outputs: dict[int, Optional[set]] = {}
        self._labels: dict[int, set] = {}
        self._label_identifiers: dict[int, list] = {}
        self._items: dict[int, list] = {}
        self._outer: dict[int, Optional[exp.Expression]] = {}
        self._names: dict = {}
        self._bound: dict = {}
        self._operands: dict[int, tuple] = {}
        self._coalesced: dict = {}
        self._known: dict[int, Optional[frozenset]] = {}
        # A real table's columns from the Evaluation inventory, when there is one.
        self._table_columns = table_columns
        # Each node's enclosing scope, query level, and whether it sits in its query's
        # ORDER BY / GROUP BY / HAVING (None inside a window, which cannot name an alias)
        # -- in ONE top-down pass: walked up per column, a long AND/OR chain made the scan
        # quadratic in its depth. Also the join whose ON a node is in, and each scope's
        # NATURAL / USING joins.
        self._enclosing: dict[int, Optional[exp.Expression]] = {}
        self._query: dict[int, Optional[exp.Expression]] = {}
        self._clause: dict[int, Optional[bool]] = {}
        self._on: dict[int, exp.Join] = {}
        self._coalescing: dict[int, list] = {}
        stack: list = [(tree, None, None, False, None)]
        while stack:
            node, scope, query, clause, on = stack.pop()
            self._enclosing[id(node)] = scope
            self._query[id(node)] = query
            self._clause[id(node)] = clause
            if on is not None:
                self._on[id(node)] = on
            if isinstance(node, exp.Join) and (
                node.args.get("using") or (node.args.get("method") or "").upper() == "NATURAL"
            ):
                self._coalescing.setdefault(id(scope), []).append(node)
            child_scope = node if isinstance(node, _SCOPE_NODES) else scope
            child_query = node if isinstance(node, (exp.Select, exp.SetOperation)) else query
            if isinstance(node, exp.Select):
                child_clause: Optional[bool] = False
            elif isinstance(node, exp.Window) or clause is None:
                child_clause = None
            elif isinstance(node, (exp.Order, exp.Group, exp.Having)):
                child_clause = True
            else:
                child_clause = clause
            for child in node.iter_expressions():
                if isinstance(node, _SCOPE_NODES):
                    child_on = None  # a subquery in an ON sees its own FROM
                elif isinstance(node, exp.Join) and child.arg_key == "on":
                    child_on = node
                else:
                    child_on = on
                stack.append((child, child_scope, child_query, child_clause, child_on))

    def scope_of(self, node: exp.Expression) -> Optional[exp.Expression]:
        """The scope enclosing ``node`` (its query level or DML statement)."""
        if id(node) in self._enclosing:
            return self._enclosing[id(node)]
        return _scope_of(node)

    def in_alias_clause(self, column: exp.Column) -> bool:
        """In ORDER BY / GROUP BY / HAVING -- where a bare name may be a select-list alias
        -- and not in a window's ORDER BY, which cannot name one."""
        if id(column) in self._clause:
            return self._clause[id(column)] is True
        return _in_alias_clause(column)

    def on_of(self, node: exp.Expression) -> "Optional[exp.Join]":
        """The join whose ON ``node`` is in, in its own scope."""
        return self._on.get(id(node))

    def coalesced(self, scope: exp.Expression, key: str) -> list:
        """The joins of ``scope`` that may make ``key`` one column of two sources: a NATURAL
        join, or a USING that lists it, of the source that holds it for certain and one that
        may hold it unseen (a real table the inventory does not say lacks it, a ``*``). MySQL
        makes them one column whatever their case, Aurora DSQL only when they fold alike (an
        unquoted label folds, a real table's mixed-case column stays quoted), so the source
        that holds it for certain no longer decides what the name reads there. A join of
        other sources leaves the name to MySQL's ambiguity check. Memoized per scope and
        key."""
        memo = (id(scope), key)
        if memo not in self._coalesced:
            folded = pg_fold_unquoted(key)
            found: list = []
            for join in self._coalescing.get(id(scope), []):
                natural = (join.args.get("method") or "").upper() == "NATURAL"
                if not natural and all(
                    pg_fold_unquoted(_key(part)) != folded
                    for part in join.args.get("using") or []
                ):
                    continue
                items = [item for side in self.operands(join) for item in side]
                held = [_holds(self.source_outputs(item), key) for item in items]
                if any(h is True for h in held) and any(
                    h is None and not self.lacks(item, key) for h, item in zip(held, items)
                ):
                    found.append(join)
            self._coalesced[memo] = found
        return self._coalesced[memo]

    def operands(self, join: exp.Join) -> "tuple[list, list]":
        """:func:`_join_operands`, memoized."""
        if id(join) not in self._operands:
            self._operands[id(join)] = _join_operands(join)
        return self._operands[id(join)]

    def visible_ctes(self, node: exp.Expression) -> "dict[str, exp.CTE]":
        """The CTEs a name at ``node`` can refer to, by key, innermost first: every CTE of
        an enclosing WITH whose query ``node`` is in, and inside a CTE's own body only the
        CTEs before it (all of them in a WITH RECURSIVE). Memoized per scope, each scope's
        from its enclosing one's, so a deep UNION chain costs one walk."""
        anchor = node if isinstance(node, _SCOPE_NODES) else self.scope_of(node)
        if anchor is None:
            return {}
        if id(anchor) in self._ctes:
            return self._ctes[id(anchor)]
        visible: dict[str, exp.CTE] = {}
        own = _with_of(anchor)
        if own is not None:
            for cte in own.expressions:
                if isinstance(cte, exp.CTE):
                    visible.setdefault(_key(cte.args.get("alias")), cte)
        for key, cte in self._above(anchor).items():
            visible.setdefault(key, cte)
        self._ctes[id(anchor)] = visible
        return visible

    def _above(self, scope: exp.Expression) -> "dict[str, exp.CTE]":
        """What the scopes enclosing ``scope`` make visible to it (iterative: a UNION of
        thousands of branches nests that deep)."""
        chain: list = []
        node = scope
        while node is not None and ("above", id(node)) not in self._ctes:
            chain.append(node)
            node = self.scope_of(node)
        inherited = self._ctes[("above", id(node))] if node is not None else {}
        for current in reversed(chain):
            visible: dict[str, exp.CTE] = {}
            child, parent = current, current.parent
            through_with = False
            while parent is not None and not isinstance(parent, _SCOPE_NODES):
                if isinstance(parent, exp.With):
                    through_with = True
                    ctes = [c for c in parent.expressions if isinstance(c, exp.CTE)]
                    position = next((i for i, c in enumerate(ctes) if c is child), None)
                    allowed = (
                        ctes if position is None or parent.args.get("recursive") else ctes[:position]
                    )
                    for cte in allowed:
                        visible.setdefault(_key(cte.args.get("alias")), cte)
                child, parent = parent, parent.parent
            if parent is not None:
                own = _with_of(parent)
                if own is not None and not (through_with and child is own):
                    for cte in own.expressions:
                        if isinstance(cte, exp.CTE):
                            visible.setdefault(_key(cte.args.get("alias")), cte)
                for key, cte in inherited.items():
                    visible.setdefault(key, cte)
            self._ctes[("above", id(current))] = visible
            inherited = visible
        return self._ctes[("above", id(scope))]

    def outputs(self, query, alias) -> "Optional[set]":
        """The output keys of a derived table or CTE: its explicit labels, as an
        :class:`_OpenOutputs` when it also puts out a ``*`` (more columns, a real table's,
        unknown here)."""
        memo = id(alias) if alias is not None else id(query)
        if memo not in self._outputs:
            labels = {_key(i) for i in _output_identifiers(query, alias) if i.name}
            self._outputs[memo] = _OpenOutputs(labels) if _projects_star(query, alias) else labels
        return self._outputs[memo]

    def source_outputs(self, item: Optional[exp.Expression]) -> "Optional[set]":
        """The output keys of a FROM item the statement defines itself (a derived table, a
        LATERAL, or a table naming a visible CTE), or ``None`` for a real table (or one
        whose outputs are a real table's: a ``SELECT *``)."""
        if isinstance(item, exp.Lateral) and isinstance(item.this, exp.Subquery):
            return self.outputs(item.this.this, item.args.get("alias"))
        if isinstance(item, exp.Subquery) and not _is_join_container(item):
            return self.outputs(item.this, item.args.get("alias"))
        if isinstance(item, exp.Table) and not item.args.get("db") and item.name:
            cte = self.visible_ctes(item).get(_key(item.args.get("this")))
            if cte is not None:
                return self.outputs(cte.this, cte.args.get("alias"))
        return None

    def items(self, scope: exp.Expression) -> list:
        if id(scope) not in self._items:
            self._items[id(scope)] = _from_items(scope)
        return self._items[id(scope)]

    def labels(self, column: exp.Column) -> set:
        """The keys a bare ORDER BY / GROUP BY / HAVING name of ``column``'s query can mean:
        its select-list aliases, and for a set operation its first branch's labels."""
        node = self._query_of(column)
        if node is None:
            return set()
        if id(node) not in self._labels:
            self._labels[id(node)] = {_key(i) for i in self.label_identifiers(column)}
        return self._labels[id(node)]

    def label_identifiers(self, column: exp.Column) -> "list[exp.Identifier]":
        """The identifiers of :meth:`labels`: the label after each select-list AS, and for a
        set operation each of its first branch's labels (a column's own name among them)."""
        node = self._query_of(column)
        if node is None:
            return []
        if id(node) not in self._label_identifiers:
            if isinstance(node, exp.SetOperation):
                found = _output_identifiers(node, None)
            else:
                found = [
                    projection.args["alias"]
                    for projection in node.expressions
                    if isinstance(projection, exp.Alias)
                    and projection.alias
                    and isinstance(projection.args.get("alias"), exp.Identifier)
                ]
            self._label_identifiers[id(node)] = found
        return self._label_identifiers[id(node)]

    def _query_of(self, column: exp.Column) -> Optional[exp.Expression]:
        """The query level (a SELECT or a set operation) ``column`` is in."""
        if id(column) in self._query:
            return self._query[id(column)]
        node = column.parent
        while node is not None and not isinstance(node, (exp.Select, exp.SetOperation)):
            node = node.parent
        return node

    def qualified_source(self, column: exp.Column, qualifier: str) -> "tuple[bool, Optional[set]]":
        """``(found, outputs)`` for the FROM item ``qualifier`` names in the column's scope
        (its own query level or statement, then the enclosing ones a correlated reference
        reaches): ``outputs`` is the item's output keys when the statement defines it,
        ``None`` for a real table."""
        scope = self.scope_of(column)
        item = self.bound(scope, qualifier) if scope is not None else None
        if item is None:
            return False, None
        return True, self.source_outputs(item)

    def bound(
        self, scope: exp.Expression, name: str, *, written: bool = False
    ) -> "Optional[exp.Expression]":
        """The FROM item a qualifier ``name`` in ``scope`` reaches: the scope's own, else the
        nearest enclosing scope's (a correlated reference). ``written`` matches the name as
        MySQL does (as written, quoted or not), else as PostgreSQL keys it. Memoized per
        scope and name, each scope's from the one around it: walked per column, a UNION of
        thousands of branches reaching one outer alias was quadratic."""
        chain: list = []
        node: Optional[exp.Expression] = scope
        found = None
        while node is not None:
            memo = (id(node), written, name)
            if memo in self._bound:
                found = self._bound[memo]
                break
            chain.append(node)
            found = self._named(node, written).get(name)
            if found is not None:
                break
            node = self._enclosing_items_scope(node)
        for current in chain:
            self._bound[(id(current), written, name)] = found
        return found

    def mysql_chain(self, scope: exp.Expression, name: str, column: str) -> list:
        """The FROM items MySQL reads ``name.column`` through, the last the one it reads from.
        It resolves a qualified column by the qualifier and the column together, so from the
        nearest item of that written name it reads past each whose columns are known and lack
        ``column`` (SELECT ... FROM orders o WHERE EXISTS (SELECT 1 FROM customers o WHERE
        o.customer_id = ...): the outer o's) -- where Aurora DSQL stops."""
        chain: list = []
        item = self.bound(scope, name, written=True)
        while item is not None:
            chain.append(item)
            listed_in = self.scope_of(item)
            outer = self._enclosing_items_scope(listed_in) if listed_in is not None else None
            further = self.bound(outer, name, written=True) if outer is not None else None
            if further is None or not self.lacks(item, column):
                break
            item = further
        return chain

    def reading_items(self, scope: exp.Expression, items: list, column: str) -> list:
        """The FROM items MySQL reads a bare ``column`` from: ``items`` (its scope's own, or an
        ON's join operands), else -- when each lacks it for certain (:meth:`lacks`) -- the
        nearest enclosing scope's that do not all lack it (a correlated reference)."""
        node: Optional[exp.Expression] = scope
        while items and all(self.lacks(item, column) for item in items):
            node = self._enclosing_items_scope(node) if node is not None else None
            if node is None:
                break
            items = self.items(node)
        return items

    def lacks(self, item: exp.Expression, column: str) -> bool:
        """``item`` has no column ``column`` for certain: its columns are known
        (:meth:`columns`) and none is named so, whatever the case -- MySQL's column names have
        none."""
        known = self.columns(item)
        return known is not None and column.lower() not in known

    def spelled(self, item: exp.Expression) -> "Optional[frozenset]":
        """A real table's columns as the source spells them -- Aurora DSQL's names for them --
        from the Evaluation inventory; ``None`` when they are not known (a derived table, a
        CTE, a table the inventory lacks)."""
        if (
            self._table_spellings is None
            or not isinstance(item, exp.Table)
            or self.source_outputs(item) is not None
        ):
            return None
        return self._table_spellings(item)

    def columns(self, item: Optional[exp.Expression]) -> "Optional[frozenset]":
        """The columns ``item`` puts out, lower-cased, when they are known: a derived table's
        or CTE's outputs -- a ``*`` among them read as the columns of what it stars, when
        those are known too -- or a table's from the Evaluation inventory; else ``None``.
        Memoized."""
        if item is None:
            return None
        if id(item) not in self._known:
            self._known[id(item)] = None  # a body that stars itself (recursive) stays unknown
            outputs = self.source_outputs(item)
            if outputs is None:
                known = (
                    self._table_columns(item)
                    if isinstance(item, exp.Table) and self._table_columns is not None
                    else None
                )
            else:
                known = frozenset(key.lower() for key in outputs)
                if isinstance(outputs, _OpenOutputs):
                    starred = self._starred(item)
                    known = None if starred is None else known | starred
            self._known[id(item)] = known
        return self._known[id(item)]

    def _starred(self, item: exp.Expression) -> "Optional[frozenset]":
        """The columns the ``*`` / ``t.*`` of a derived table's, LATERAL's or CTE's first
        SELECT puts out -- every FROM item's, or the one ``t`` names -- when each is known."""
        if isinstance(item, exp.Lateral):
            query = item.this.this if isinstance(item.this, exp.Subquery) else None
        elif isinstance(item, exp.Subquery):
            query = item.this
        else:  # a table naming a CTE
            cte = self.visible_ctes(item).get(_key(item.args.get("this")))
            query = cte.this if cte is not None else None
        while isinstance(query, (exp.SetOperation, exp.Subquery)):
            query = query.this
        if not isinstance(query, exp.Select):
            return None
        found: set = set()
        for projection in query.expressions:
            if isinstance(projection, exp.Star):
                sources = self.items(query)
            elif isinstance(projection, exp.Column) and isinstance(projection.this, exp.Star):
                sources = [self._named(query, True).get(projection.table)]
            else:
                continue
            for source in sources:
                known = self.columns(source)
                if known is None:
                    return None
                found |= known
        return frozenset(found)

    def _named(self, scope: exp.Expression, written: bool) -> dict:
        """``scope``'s FROM items by the name a qualifier reaches them by (the first of a
        name wins, as in the scope's own list)."""
        memo = (id(scope), written)
        if memo not in self._names:
            named: dict = {}
            for item in self.items(scope):
                key = _written_name(item) if written else _item_key(item)
                if key:
                    named.setdefault(key, item)
            self._names[memo] = named
        return self._names[memo]

    def _enclosing_items_scope(self, scope: exp.Expression) -> "Optional[exp.Expression]":
        """The nearest scope around ``scope`` that lists FROM items: a UNION level lists none,
        so every branch of a long UNION steps straight to the query around it."""
        if id(scope) in self._outer:
            return self._outer[id(scope)]
        chain = [scope]
        node = self.scope_of(scope)
        while node is not None and not self.items(node):
            if id(node) in self._outer:
                node = self._outer[id(node)]
                break
            chain.append(node)
            node = self.scope_of(node)
        for current in chain:
            self._outer[id(current)] = node
        return node


class _OpenOutputs(set):
    """A derived table's / CTE's explicit labels when it also puts out ``*``: a name among
    them is its own (MySQL refuses a duplicate column there), any other may be a real
    table's column."""


def _holds(outputs: "Optional[set]", key: str) -> "Optional[bool]":
    """Whether a source puts out ``key``: True / False when known, None when it may (a
    real table, or a ``*`` beyond its explicit labels)."""
    if outputs is None:
        return None
    if key in outputs:
        return True
    return None if isinstance(outputs, _OpenOutputs) else False


def _own_name(sources: "list", key: str, *, relaxed: bool) -> bool:
    """``key`` is a name the statement's own sources put out: one of them holds it for
    certain and none of the others may hold it unseen -- or, ``relaxed``, one holds it for
    certain. Relaxed only where MySQL refuses an unqualified name two of ``sources`` hold
    ('Column ... is ambiguous'): a statement that runs there resolves it to that one, even
    beside a real table (the top-N-per-group idiom joined to the table it names)."""
    held = [_holds(o, key) for o in sources]
    return any(h is True for h in held) and (relaxed or all(h is not None for h in held))


def _is_comma_join(join: exp.Join) -> bool:
    """A comma join, which binds looser than JOIN -- as the parser marks it: sqlglot builds the
    same node for a JOIN with no ON, which MySQL nests left like any inner join (a JOIN b JOIN
    c ON <a's column> sees a) and the conversion writes as a CROSS JOIN, which binds so too."""
    return bool(join.meta.get(_COMMA_JOIN))


def _join_operands(join: exp.Join) -> "tuple[list, list]":
    """The FROM items ``join`` joins, as MySQL's join tree has them: on the left what is
    joined before it, back to the comma that starts its operand (the comma binds looser
    than JOIN: in a, b JOIN c the left one is b alone), on the right its own item -- a
    parenthesised join's items included. Listed per join, which MySQL bounds: it joins at
    most 61 tables."""
    holder = join.parent
    joins = list(holder.args.get("joins") or []) if holder is not None else []
    index = next((i for i, j in enumerate(joins) if j is join), None)
    right = _source_items(join.this)
    if index is None:
        return [], right
    start = index - 1
    while start >= 0 and not _is_comma_join(joins[start]):
        start -= 1
    if start >= 0:
        return [i for j in joins[start:index] for i in _source_items(j.this)], right
    if isinstance(holder, exp.Select):
        source = holder.args.get("from_") or holder.args.get("from")
        left = _source_items(getattr(source, "this", None))
    elif _is_join_container(holder):
        left = _source_items(holder.this)
    else:
        left = [holder]  # the entry the joins hang on, without them
    return left + [i for j in joins[:index] for i in _source_items(j.this)], right


def _projects_star(query: Optional[exp.Expression], alias: Optional[exp.Expression]) -> bool:
    """A derived table or CTE whose first branch puts out ``*`` / ``t.*`` and that names no
    columns of its own."""
    if [c for c in (getattr(alias, "columns", None) or []) if isinstance(c, exp.Identifier)]:
        return False
    while isinstance(query, (exp.SetOperation, exp.Subquery)):
        query = query.this
    return isinstance(query, exp.Select) and any(
        isinstance(p, exp.Star) or isinstance(p, exp.Column) and isinstance(p.this, exp.Star)
        for p in query.expressions
    )


def _item_key(item: Optional[exp.Expression]) -> str:
    """The key a FROM item is referenced by: its alias, else a table's name."""
    if item is None:
        return ""
    alias = item.args.get("alias")
    if isinstance(alias, exp.TableAlias) and alias.name:
        return _key(alias)
    if isinstance(item, exp.Table):
        return _key(item.args.get("this"))
    return ""


def _written_name(item: Optional[exp.Expression]) -> str:
    """The name MySQL references a FROM item by -- its alias, else a table's name -- as
    written, quoted or not: MySQL compares table aliases by case either way."""
    if item is None:
        return ""
    alias = item.args.get("alias")
    if isinstance(alias, exp.TableAlias) and alias.name:
        return alias.name
    if isinstance(item, exp.Table):
        return item.name
    return ""


def _in_alias_clause(column: exp.Column) -> bool:
    """A column in ORDER BY / GROUP BY / HAVING -- where a bare name may be a select-list
    alias -- and not in a window's ORDER BY, which cannot name one."""
    node = column.parent
    while node is not None and not isinstance(node, exp.Select):
        if isinstance(node, exp.Window):
            return False
        if isinstance(node, (exp.Order, exp.Group, exp.Having)):
            return True
        node = node.parent
    return False


def _is_assigned(column: exp.Column) -> bool:
    """``column`` is the whole value of an UPDATE's SET or an ON DUPLICATE KEY UPDATE
    assignment, where a bare DEFAULT is the keyword."""
    assignment = column.parent
    return (
        isinstance(assignment, exp.EQ)
        and column.arg_key == "expression"
        and isinstance(assignment.parent, (exp.Update, exp.OnConflict))
        and assignment.arg_key == "expressions"
    )


def _mixed_case_names(
    tree: exp.Expression,
    scopes: "Optional[_Scopes]" = None,
    mismatched: "Optional[list[str]]" = None,
    natural: "Optional[list[str]]" = None,
) -> "list[str]":
    """The table and column names the statement writes unquoted with upper-case ASCII
    letters, in order: see :func:`_mixed_case_name_warning`. ``mismatched`` collects the
    names quoted in one place and not in another (`O`.id over orders O), which Aurora DSQL
    no longer matches: see :func:`_quote_mismatch_warning`; ``natural`` the NATURAL JOINs a
    label may join only by case: see :func:`_natural_join_warning`."""
    # Only REFERENCES to a name the statement defines are skipped -- resolved in their own
    # scope, and matched as PostgreSQL names them (a backquoted `O` is not an unquoted O)
    # -- because they name the same thing where defined and where used: a qualifier naming
    # a FROM item's alias or a visible CTE, a table naming a visible CTE, a bare ORDER BY /
    # GROUP BY / HAVING name equal to its query's select alias, a derived table's or CTE's
    # own output column, a bare or USING name only the statement's own sources hold, and
    # DUAL -- and SET col = DEFAULT's keyword. The table that carries an alias, the column
    # inside an aliased expression and an INSERT's column list are real names.
    scopes = scopes or _Scopes(tree)
    names: list[str] = []

    def _mismatch(part) -> None:
        if mismatched is not None and isinstance(part, exp.Identifier) and part.name not in mismatched:
            mismatched.append(part.name)

    def _flag(part) -> None:
        if (
            isinstance(part, exp.Identifier)
            and not part.quoted
            and any("A" <= ch <= "Z" for ch in part.name)
            and part.name not in names
        ):
            names.append(part.name)

    # MySQL's DELETE t FROM ... lists the aliases it deletes from: names of the statement's
    # own (the statement is flagged as MySQL-only DML anyway).
    delete_targets = {
        id(t) for d in tree.find_all(exp.Delete) for t in (d.args.get("tables") or [])
    } | {
        id(d.this) for d in tree.find_all(exp.Delete)
        if isinstance(d.args.get("using"), list) and isinstance(d.this, exp.Table)
    }
    for table in tree.find_all(exp.Table):
        this = table.args.get("this")
        if _is_dual_keyword(table):
            continue
        if id(table) in delete_targets and _key(this) in scopes.aliases:
            continue
        if (
            not table.args.get("db")
            and isinstance(this, exp.Identifier)
            and _key(this) in scopes.visible_ctes(table)
        ):
            continue
        for part in (this, table.args.get("db"), table.args.get("catalog")):
            _flag(part)
    # An INSERT's column list names the target table's columns.
    for schema in tree.find_all(exp.Schema):
        if isinstance(schema.parent, exp.Insert):
            for part in schema.expressions:
                _flag(part)
    for join in tree.find_all(exp.Join):
        if natural is not None and (join.args.get("method") or "").upper() == "NATURAL":
            # MySQL's NATURAL JOIN matches common columns whatever their case, Aurora DSQL only
            # those spelled alike once folded: a label the statement writes (an unquoted one
            # folds) beside a table's column, which stays as the source spells it (quoted), may
            # be no common column there, and the join multiplies the rows. A label a table's
            # column matches only by case, where the inventory spells its columns; else one
            # the table may hold, in some case (a * over it, a table the inventory lacks).
            left, right = scopes.operands(join)
            for side, other in ((left, right), (right, left)):
                for partner in other:
                    outputs = scopes.source_outputs(partner)
                    if outputs is not None and not isinstance(outputs, _OpenOutputs):
                        continue  # labels the statement writes: they fold alike on both sides
                    spelled = scopes.spelled(partner)
                    by_case = (
                        {column.lower(): column for column in spelled} if spelled is not None else None
                    )
                    for item in side:
                        if any(
                            not scopes.lacks(partner, _key(label))
                            if by_case is None
                            else by_case.get(_key(label).lower(), _key(label)) != _key(label)
                            for label in _star_labels(item, scopes)
                        ):
                            first, second = (item, partner) if side is left else (partner, item)
                            shown = f"{_written_name(first)} NATURAL JOIN {_written_name(second)}"
                            if shown not in natural:
                                natural.append(shown)
        using = join.args.get("using") or []
        if not using:
            continue
        # The join's two operands as its join tree has them: in a, b JOIN c USING (k) the
        # left one is b alone. MySQL refuses a USING name two sources of one operand hold.
        left_items, right_items = scopes.operands(join)
        left = [scopes.source_outputs(i) for i in left_items]
        right = [scopes.source_outputs(i) for i in right_items]
        scope = scopes.scope_of(join)
        for part in using:
            key = _key(part)
            relaxed = scope is not None and all(
                other is join for other in scopes.coalesced(scope, key)
            )
            if (
                right
                and left
                and _own_name(right, key, relaxed=relaxed)
                and _own_name(left, key, relaxed=relaxed)
            ):
                continue  # only the statement's own outputs, on both sides
            _flag(part)
    for column in tree.find_all(exp.Column):
        qualifier = column.args.get("table")
        this = column.args.get("this")
        qualifier_key = (
            _key(qualifier)
            if isinstance(qualifier, exp.Identifier) and not column.args.get("db")
            else None
        )
        found, outputs = (
            scopes.qualified_source(column, qualifier_key)
            if qualifier_key is not None
            else (False, None)
        )
        if (
            qualifier_key is not None
            and not found
            and isinstance(qualifier, exp.Identifier)
            and qualifier.quoted
        ):
            # `O`.id over orders O: the alias folds to o, the quoted reference stays O.
            folded = pg_fold_unquoted(qualifier.name)
            if folded != qualifier.name and scopes.qualified_source(column, folded)[0]:
                _mismatch(qualifier)
                found, outputs = scopes.qualified_source(column, folded)
        # A qualifier naming a FROM item's alias, or a CTE, is the statement's own name --
        # and so is one naming an alias defined anywhere else in it (an INSERT row alias).
        if not (
            qualifier_key is not None
            and (
                (found and qualifier_key in scopes.aliases)
                or outputs is not None
                or qualifier_key in scopes.visible_ctes(column)
                or (not found and qualifier_key in scopes.aliases)
            )
        ):
            _flag(qualifier)
        _flag(column.args.get("db"))
        if isinstance(this, exp.Identifier):
            key = _key(this)
            if outputs is not None and key in outputs:
                continue  # a derived table's / CTE's own output column
            if (
                outputs is not None
                and this.quoted
                and pg_fold_unquoted(key) != key
                and pg_fold_unquoted(key) in outputs
            ):
                _mismatch(this)  # d.`UserId` over an unquoted output UserId (userid)
                continue
            if qualifier is None:
                if key in scopes.labels(column) and scopes.in_alias_clause(column):
                    continue
                if not this.quoted and key in ("utc_timestamp", "utc_date", "utc_time"):
                    continue  # MySQL's UTC clock written without parentheses
                if not this.quoted and key == "default" and _is_assigned(column):
                    continue  # SET col = DEFAULT: the keyword, on MySQL and PostgreSQL alike
                scope = scopes.scope_of(column)
                # What the name can mean: every FROM item, but in an ON only its join's
                # operands -- MySQL's ON sees no item joined after it. MySQL's ambiguity
                # check decides among them unless a NATURAL / USING join may make the name
                # one column with a real table's.
                on = scopes.on_of(column)
                if on is not None:
                    visible = [item for side in scopes.operands(on) for item in side]
                else:
                    visible = scopes.items(scope) if scope is not None else []
                sources = [scopes.source_outputs(i) for i in visible]
                relaxed = scope is not None and not scopes.coalesced(scope, key)
                if _own_name(sources, key, relaxed=relaxed):
                    continue  # only the statement's own outputs are in scope
                folded = pg_fold_unquoted(key)
                if this.quoted and folded != key and _own_name(sources, folded, relaxed=relaxed):
                    _mismatch(this)  # `UserId` over an unquoted derived output UserId
                    continue
        _flag(this)
    return names


def _mixed_case_name_warning(names: "Sequence[str]") -> "Optional[QueryWarning]":
    """MANUAL when the statement names a table or column unquoted with upper-case ASCII
    letters (``names``, from :func:`_mixed_case_names`). MySQL matched it whatever the
    case; Aurora DSQL folds an unquoted name to lower case while Schema Conversion keeps
    the source spelling (quoted), so the same SQL finds nothing after cut over. Quoting is
    not done for the operator: this converter does not know the schema, and "Orders"
    would break a table actually named orders."""
    if not names:
        return None
    return QueryWarning(
        code=CODE_MIXED_CASE_NAME,
        classification=Classification.MANUAL,
        message=(
            f"Name(s) {', '.join(names[:5])}{' ...' if len(names) > 5 else ''} are written "
            "unquoted with upper-case letters. Aurora DSQL folds an unquoted name to lower "
            "case, while Schema Conversion keeps each name as the source spells it (quoted), "
            "so this SQL finds nothing after cut over: quote each exactly as the schema "
            "spells it (\"CustomerId\"). Evaluation lists such names "
            "(MIXED_CASE_IDENTIFIERS)."
        ),
    )


def _star_labels(item: Optional[exp.Expression], scopes: "_Scopes") -> "list[exp.Identifier]":
    """The labels a ``*`` over FROM item ``item`` returns, when the statement defines it (a
    derived table or a CTE); a real table's columns are its schema's, already quoted."""
    if isinstance(item, exp.Lateral) and isinstance(item.this, exp.Subquery):
        return _output_identifiers(item.this.this, item.args.get("alias"))
    if isinstance(item, exp.Subquery) and not _is_join_container(item):
        return _output_identifiers(item.this, item.args.get("alias"))
    if isinstance(item, exp.Table) and not item.args.get("db") and item.name:
        cte = scopes.visible_ctes(item).get(_key(item.args.get("this")))
        if cte is not None:
            return _output_identifiers(cte.this, cte.args.get("alias"))
    return []


def _mixed_case_label_warning(
    tree: exp.Expression, flagged: "Sequence[str]" = (), scopes: "Optional[_Scopes]" = None
) -> "Optional[QueryWarning]":
    """MANUAL when a result column's label is written unquoted with upper-case ASCII
    letters: the query runs, but Aurora DSQL folds the label (id AS UserId comes back as
    userid where MySQL returned UserId), so a client reading columns by name misses it.
    Only the statement's own result (a derived table's alias never reaches the client),
    and not a name already ``flagged`` as a schema name: quoting that keeps its label."""
    query = tree
    while isinstance(query, (exp.SetOperation, exp.Subquery)):
        query = query.this  # a UNION's labels are its first branch's
    if not isinstance(query, exp.Select):
        return None
    scopes = scopes or _Scopes(tree)
    labels = []
    candidates: list = []
    for projection in query.expressions:
        if isinstance(projection, exp.Alias):
            candidates.append(projection.args.get("alias"))
        elif isinstance(projection, exp.Column) and isinstance(projection.this, exp.Star):
            # t.*: the labels of the derived table or CTE ``t`` names
            qualifier = _key(projection.args.get("table"))
            for item in _from_items(query):
                if _item_key(item) == qualifier:
                    candidates.extend(_star_labels(item, scopes))
        elif isinstance(projection, exp.Column):
            candidates.append(projection.args.get("this"))  # the column's own name labels it
        elif isinstance(projection, exp.Star):
            for item in _from_items(query):
                candidates.extend(_star_labels(item, scopes))
    for label in candidates:
        if (
            isinstance(label, exp.Identifier)
            and not label.quoted
            and any("A" <= ch <= "Z" for ch in label.name)
            and label.name not in labels
            and label.name not in flagged
        ):
            labels.append(label.name)
    if not labels:
        return None
    shown = ", ".join(labels[:5]) + (" ..." if len(labels) > 5 else "")
    return QueryWarning(
        code=CODE_MIXED_CASE_LABEL,
        classification=Classification.MANUAL,
        message=(
            f"Result column label(s) {shown} come back from Aurora DSQL in lower case "
            f"({', '.join(pg_fold_unquoted(name) for name in labels[:5])}): an "
            "unquoted label is folded, where MySQL kept its case. The query itself runs; a "
            "client that reads result columns by name (an ORM, dictionary rows) no longer "
            f"finds {labels[0]}. If yours does, label it quoted (AS \"{labels[0]}\") and "
            f"write every reference to that alias the same way (ORDER BY \"{labels[0]}\")."
        ),
    )


def _quote_mismatch_warning(names: "Sequence[str]") -> "Optional[QueryWarning]":
    """MANUAL when a name is quoted in one place and not in another (``names``, from
    :func:`_mixed_case_names`): MySQL matched them whatever the case, Aurora DSQL folds the
    unquoted spelling to lower case, so the two no longer name the same alias or column."""
    if not names:
        return None
    first = names[0]
    return QueryWarning(
        code=CODE_QUOTE_MISMATCH,
        classification=Classification.MANUAL,
        message=(
            f"{', '.join(names[:5])}{' ...' if len(names) > 5 else ''} "
            f"{'is' if len(names) == 1 else 'are'} quoted in one place and not in another: "
            "Aurora DSQL folds the unquoted spelling to lower case, so the two no longer name "
            f'the same alias or column ("{first}" is not {pg_fold_unquoted(first)}) and '
            "the statement fails. Write each the same way everywhere."
        ),
    )


def _natural_join_warning(joins: "Sequence[str]") -> "Optional[QueryWarning]":
    """MANUAL for a NATURAL JOIN (``joins``, from :func:`_mixed_case_names`) of a source the
    statement defines and a table whose column one of its labels matches only by case -- or
    may, where the table's columns are not known as the source spells them: MySQL joins on
    every column the two have in common whatever its case, Aurora DSQL only on names spelled
    alike -- the rows multiply there, with no error."""
    if not joins:
        return None
    return QueryWarning(
        code=CODE_NATURAL_JOIN_CASE,
        classification=Classification.MANUAL,
        message=(
            f"{', '.join(joins[:5])}{' ...' if len(joins) > 5 else ''}: MySQL's NATURAL JOIN "
            "joins on every column the two sides have in common, whatever its case; Aurora DSQL "
            "only on names spelled alike once an unquoted one is folded to lower case, and "
            "Schema Conversion keeps each table column as the source spells it (quoted). A "
            "label that differs from the table's column only by case (customerid beside "
            "CustomerId) is then no common column, so the join matches on fewer columns (on "
            "none left, it pairs every row with every other) and returns more rows, with no "
            "error: write the join with ON, naming each column as the schema spells it -- or "
            "label each column the join should match exactly as the schema spells it, quoted "
            "(AS \"CustomerId\"; unquoted, CustomerId folds to customerid)."
        ),
    )


def _case_only_alias_warning(
    tree: exp.Expression, scopes: "_Scopes", shadowed: "Optional[list[tuple[str, str]]]" = None
) -> "Optional[QueryWarning]":
    """MANUAL when table aliases that differ only by case (or quoting) meet where Aurora DSQL
    makes them one: two in one FROM ('table name specified more than once'), or a reference
    MySQL resolves to one and Aurora DSQL to the other -- (SELECT ... FROM orders O WHERE
    O.cid = o.cid) under FROM orders o: MySQL keeps table aliases apart by case, so o is
    the outer row; folded, the inner O captures it, and the correlated subquery compares a
    row with itself, returning other rows with no error. A quoted alias takes part as
    written: a backquoted `o` is what an unquoted O folds to. Aliases in scopes no
    reference crosses (a CTE body, an uncorrelated subquery) never meet. ``shadowed``
    collects the references Aurora DSQL reads from an inner item of their written name that
    lacks the column, where MySQL reads on to an outer one: see
    :func:`_shadowed_alias_warning`."""

    def shown(item: exp.Expression) -> str:
        alias = item.args.get("alias")
        aliased = isinstance(alias, exp.TableAlias) and alias.name
        named = alias.this if aliased else item.args.get("this")
        name = _written_name(item)
        return f"`{name}`" if isinstance(named, exp.Identifier) and named.quoted else name

    clashes: list[tuple[str, str]] = []

    def clash(first: exp.Expression, second: exp.Expression) -> None:
        pair = (shown(first), shown(second))
        if pair not in clashes and pair[::-1] not in clashes:
            clashes.append(pair)

    for node in tree.walk(bfs=True):
        if not isinstance(node, _SCOPE_NODES):
            continue
        seen: dict[str, exp.Expression] = {}
        for item in scopes.items(node):
            if not _written_name(item):
                continue
            other = seen.setdefault(_item_key(item), item)
            if _written_name(other) != _written_name(item):
                clash(other, item)
    for column in tree.find_all(exp.Column):
        qualifier = column.args.get("table")
        scope = scopes.scope_of(column)
        if (
            not isinstance(qualifier, exp.Identifier)
            or not qualifier.name
            or column.args.get("db") is not None
            or scope is None
            or isinstance(column.this, exp.Star)  # t.* names no column: the nearest t's, on each
        ):
            continue
        # Each engine's own reading of the qualifier: MySQL by the name as written, and with
        # the column (it reads past an item that lacks it), Aurora DSQL by its key (a quoted
        # name as written, an unquoted one folded) at the first item that has it.
        chain = scopes.mysql_chain(scope, qualifier.name, column.name)
        mysql_item = chain[-1] if chain else None
        postgres_item = scopes.bound(scope, _key(qualifier))
        if mysql_item is None or postgres_item is None or mysql_item is postgres_item:
            continue
        if any(item is postgres_item for item in chain[:-1]):
            # MySQL read past Aurora DSQL's item -- of the same written name, inside its own --
            # for lacking the column, where Aurora DSQL stops and fails. Any other pair is a
            # clash of two aliases.
            written = f"`{qualifier.name}`" if qualifier.quoted else qualifier.name
            # The error quotes the reference as PostgreSQL names it: an unquoted one folded.
            failing = f"{_key(qualifier)}.{_key(column.this) or column.name}"
            reference = (f"{written}.{column.name}", failing)
            if shadowed is not None and reference not in shadowed:
                shadowed.append(reference)
            continue
        clash(mysql_item, postgres_item)
    if not clashes:
        return None
    first, second = clashes[0]
    return QueryWarning(
        code=CODE_CASE_ONLY_ALIASES,
        classification=Classification.MANUAL,
        message=(
            f"Aliases {first} and {second} differ only by case or quoting. MySQL keeps table "
            "aliases apart by case, quoted or not, but Aurora DSQL folds an unquoted alias to "
            "lower case, so a reference MySQL reads as one of them reaches the other: a "
            "correlated subquery then compares a row with itself (other rows come back, with "
            "no error), and a self-join fails ('table name specified more than once'). Rename "
            "one of them."
        ),
    )


def _shadowed_alias_warning(references: "Sequence[tuple[str, str]]") -> "Optional[QueryWarning]":
    """MANUAL for the qualified columns (``references``, from :func:`_case_only_alias_warning`:
    each as written, and as Aurora DSQL names it) MySQL reads from an outer alias, past an
    inner one of that name without the column -- SELECT ... FROM orders o WHERE EXISTS
    (SELECT 1 FROM (SELECT order_id FROM payments) o WHERE o.order_id = o.id): Aurora DSQL
    stops at the inner one and fails."""
    if not references:
        return None
    return QueryWarning(
        code=CODE_SHADOWED_ALIAS,
        classification=Classification.MANUAL,
        message=(
            f"{', '.join(written for written, _ in references[:5])}"
            f"{' ...' if len(references) > 5 else ''}: an inner table of that alias has no such "
            "column, so MySQL reads it from the outer one -- it resolves a qualified column by "
            "the alias and the column together. Aurora DSQL stops at the inner table and fails "
            f"('column {references[0][1]} does not exist'). Give the inner table an alias of "
            "its own."
        ),
    )


# MySQL's DML modifiers, by the verb they follow (MySQL 8.4 takes DELETE's in any order).
# LOW_PRIORITY / HIGH_PRIORITY / QUICK only schedule MySQL's table-level locks (MyISAM,
# MEMORY) or tune its index upkeep, and MySQL 8 ignores DELAYED: Aurora DSQL has none of
# that, so the conversion leaves them out and the statement does what it did. IGNORE is
# no such modifier: see _ignore_warning.
_DML_MODIFIERS: "dict[str, frozenset[str]]" = {
    "INSERT": frozenset({"LOW_PRIORITY", "HIGH_PRIORITY", "DELAYED"}),
    "UPDATE": frozenset({"LOW_PRIORITY", "IGNORE"}),
    "DELETE": frozenset({"LOW_PRIORITY", "QUICK", "IGNORE"}),
}
# MySQL's SELECT modifiers, which it takes after any SELECT -- a subquery's too -- in any
# order among ALL / DISTINCT / DISTINCTROW: they only steer its optimizer (HIGH_PRIORITY,
# STRAIGHT_JOIN, SQL_SMALL_RESULT / SQL_BIG_RESULT), result buffering and query cache, so
# the conversion leaves them out and the query returns what it did. SQL_CALC_FOUND_ROWS
# goes too, for the same rows, but is reported: see _found_rows_warning. SQL_CACHE is none
# from MySQL 8.0 on: see _sql_cache_warning.
_SELECT_MODIFIERS = frozenset({
    "HIGH_PRIORITY", "STRAIGHT_JOIN", "SQL_SMALL_RESULT", "SQL_BIG_RESULT",
    "SQL_BUFFER_RESULT", "SQL_NO_CACHE", "SQL_CALC_FOUND_ROWS",
})
# A word before one of these is a column, not a modifier (SELECT SQL_NO_CACHE, id MySQL
# refuses; SELECT SQL_CACHE, id reads a column on 5.7 and 8.0 alike).
_COLUMN_FOLLOWERS = frozenset({
    TokenType.COMMA, TokenType.FROM, TokenType.ALIAS, TokenType.DOT, TokenType.R_PAREN,
})
_VERB_TOKENS = (TokenType.SELECT, TokenType.INSERT, TokenType.UPDATE, TokenType.DELETE)
# A statement with none of these words has no modifier to remove, and is not tokenized twice.
_MODIFIER_WORD = re.compile(
    r"\b(?:LOW_PRIORITY|HIGH_PRIORITY|DELAYED|QUICK|IGNORE|STRAIGHT_JOIN"
    r"|SQL_(?:SMALL_RESULT|BIG_RESULT|BUFFER_RESULT|NO_CACHE|CACHE|CALC_FOUND_ROWS))\b",
    re.IGNORECASE,
)


def _statements(tokens: "Sequence") -> "list[list]":
    """Each statement's tokens, in order: an input the Query Playground takes may hold several
    (sqlglot reads them as one block, leaving out the empty ones, as this does)."""
    statements: list = [[]]
    for token in tokens:
        if token.token_type is TokenType.SEMICOLON:
            statements.append([])
        else:
            statements[-1].append(token)
    return [statement for statement in statements if statement]


def _verb_index(tokens: "Sequence") -> "Optional[int]":
    """Where the statement's verb is among its tokens: the first, the first that is one
    after a leading EXPLAIN / DESCRIBE [ANALYZE | FORMAT = ...], and after a leading WITH
    the first outside its CTEs' parentheses (a CTE's name is never a verb, all reserved)."""
    if not tokens:
        return None
    start = 0
    if tokens[0].token_type in (TokenType.DESCRIBE, TokenType.DESC):
        verbs = [
            index
            for index, token in enumerate(tokens)
            if token.token_type in _VERB_TOKENS or token.token_type is TokenType.WITH
        ]
        if not verbs:
            return None
        start = verbs[0]
    if tokens[start].token_type is not TokenType.WITH:
        return start
    depth = 0
    for index in range(start, len(tokens)):
        token = tokens[index]
        if token.token_type is TokenType.L_PAREN:
            depth += 1
        elif token.token_type is TokenType.R_PAREN:
            depth -= 1
        elif depth == 0 and token.token_type in _VERB_TOKENS:
            return index
    return None


def _select_modifiers(tokens: "Sequence", start: int, *, mysql57: bool = False) -> list:
    """The modifier tokens among the options of the SELECT whose options begin at ``start``:
    in any order, among its ALL / DISTINCT / DISTINCTROW and an optimizer hint, as MySQL
    takes them -- unquoted, and not a column's name. A SQL_CACHE ends them, and is among
    them: MySQL 5.7's modifier, and from MySQL 8.0 on the first name of the select list --
    ``mysql57``: a statement only MySQL 5.7 reads, where it is one modifier among them."""
    found: list = []
    for position in range(start, len(tokens)):
        token = tokens[position]
        if token.token_type in (TokenType.HINT, TokenType.ALL, TokenType.DISTINCT):
            continue
        word = token.text.upper()
        if token.token_type not in (TokenType.VAR, TokenType.STRAIGHT_JOIN) or (
            word not in _SELECT_MODIFIERS and word != "SQL_CACHE"
        ):
            break
        following = tokens[position + 1] if position + 1 < len(tokens) else None
        if following is None or following.token_type in _COLUMN_FOLLOWERS:
            break
        found.append(token)
        if word == "SQL_CACHE" and not mysql57:
            break
    return found


def _without_dml_modifiers(
    sql: str, *, mysql57: bool = False
) -> "tuple[str, list[tuple[int, str, str]]]":
    """``sql`` without MySQL's DML and SELECT modifiers, and the modifiers found: ``(statement,
    verb, modifier)``, by the statement's place in the input, upper-case. sqlglot refuses
    DELETE / UPDATE IGNORE and INSERT LOW_PRIORITY, and reads UPDATE LOW_PRIORITY t as a
    table aliased t and SELECT HIGH_PRIORITY id as a column aliased id, so they go before
    parsing -- in each statement, after its verb (an EXPLAIN's too) and an optimizer hint,
    and after every SELECT. Unquoted there, each is always a modifier: MySQL reserves most,
    and reads QUICK after DELETE as one even before a table's name. INSERT IGNORE stays:
    sqlglot reads it -- and so does SQL_CACHE, found but left in: MySQL 8.0 reads a column
    of that name there; ``mysql57`` (the input is MySQL 5.7's) takes it out with the rest.
    The text is rebuilt once, from the slices between the modifiers."""
    if not _MODIFIER_WORD.search(sql):
        return sql, []
    try:
        tokens = MYSQL_EXPRESSION_DIALECT().tokenize(sql)
    except sqlglot.errors.TokenError:
        return sql, []  # parsing reports it
    found: list = []
    for statement, part in enumerate(_statements(tokens)):
        index = _verb_index(part)
        if index is not None:
            verb = part[index].text.upper()
            allowed = _DML_MODIFIERS.get(verb, frozenset())
            for token in part[index + 1 :]:
                if token.token_type is TokenType.HINT:
                    continue  # DELETE /*+ BKA(o) */ LOW_PRIORITY FROM ...
                word = token.token_type in (TokenType.VAR, TokenType.IGNORE)  # unquoted
                if not word or token.text.upper() not in allowed:
                    break
                found.append((statement, verb, token))
        for position, token in enumerate(part):
            if token.token_type is TokenType.SELECT:
                found.extend(
                    (statement, "SELECT", modifier)
                    for modifier in _select_modifiers(part, position + 1, mysql57=mysql57)
                )
    kept: list = []
    last = 0
    for token in sorted(
        (token for _s, _v, token in found if mysql57 or token.text.upper() != "SQL_CACHE"),
        key=lambda token: token.start,
    ):
        kept.append(sql[last : token.start])
        last = token.end + 1
    kept.append(sql[last:])
    return "".join(kept), [
        (statement, verb, token.text.upper()) for statement, verb, token in found
    ]


def _with_ignore(converted: str, statements: "Sequence[int]") -> str:
    """``converted`` with IGNORE back after the verb of each of ``statements`` (by place): an
    UPDATE / DELETE IGNORE is left as written, so the statement fails on Aurora DSQL until
    it is rewritten, instead of running with its errors no longer ignored. In one pass."""
    wanted = set(statements)
    tokens = sqlglot.Dialect.get_or_raise(_POSTGRES).tokenize(converted)
    pieces: list = []
    last = 0
    for statement, part in enumerate(_statements(tokens)):
        index = _verb_index(part) if statement in wanted else None
        if index is not None:
            end = part[index].end + 1
            pieces.append(f"{converted[last:end]} IGNORE")
            last = end
    pieces.append(converted[last:])
    return "".join(pieces)


def _found_rows_warning() -> QueryWarning:
    """MANUAL for MySQL's SELECT SQL_CALC_FOUND_ROWS, left out: the query returns the same
    rows, but the FOUND_ROWS() an application reads after it has no Aurora DSQL form."""
    return QueryWarning(
        code=CODE_MYSQL_ONLY_SELECT,
        classification=Classification.MANUAL,
        message=(
            "SQL_CALC_FOUND_ROWS is MySQL-only and left out: the query returns the same rows. "
            "The FOUND_ROWS() an application reads after it -- how many rows there would be "
            "without the LIMIT -- has no Aurora DSQL form: count them with a separate "
            "SELECT COUNT(*) over the same FROM and WHERE instead."
        ),
    )


def _sql_cache_warning(*, mysql57: bool = False) -> QueryWarning:
    """MANUAL for SQL_CACHE where MySQL 5.7 reads its query-cache modifier, left as written:
    MySQL 8.0 dropped the modifier and reads a column of that name there (SELECT sql_cache + 1
    adds 1 to it), and which of the two wrote the statement is not known here -- ``mysql57``:
    one MySQL 8.0 cannot read with a column there (SELECT SQL_CACHE * ...), so MySQL 5.7's,
    written without it."""
    if mysql57:
        message = (
            "SQL_CACHE right after SELECT is MySQL 5.7's query-cache modifier here: MySQL 8.0 and "
            "later (which dropped the modifier) cannot read the statement with a column of that "
            "name there, so it comes from MySQL 5.7. It is left out -- Aurora DSQL has no query "
            "cache, and the query returns the same rows."
        )
    else:
        message = (
            "SQL_CACHE right after SELECT is MySQL 5.7's query-cache modifier, and a column name "
            "on MySQL 8.0 and later (which dropped the modifier), so it is left as written. If "
            "the statement comes from MySQL 5.7, remove it: Aurora DSQL has no query cache, and "
            "reads a column sql_cache there. From MySQL 8.0 or later it is that column already."
        )
    return QueryWarning(
        code=CODE_MYSQL_ONLY_SELECT, classification=Classification.MANUAL, message=message
    )


def _drop_optimizer_hints(tree: exp.Expression) -> "list[str]":
    """The statement's MySQL optimizer hints (/*+ ... */) left out, in place -- they steer only
    MySQL's own planner and executor, PostgreSQL has no hint syntax (sqlglot writes none), and
    their content is no call or name of the statement -- and the SET_VAR ones among them, as
    MySQL writes them: the setting each made for the statement is not applied there."""
    settings: list[str] = []
    for hint in list(tree.find_all(exp.Hint)):
        written = hint.sql(dialect=MYSQL_EXPRESSION_DIALECT)
        for setting in re.findall(r"\bSET_VAR\s*\([^)]*\)", written, re.IGNORECASE):
            if setting not in settings:
                settings.append(setting)
        hint.pop()
    return settings


def _set_var_warning(settings: "Sequence[str]") -> "Optional[QueryWarning]":
    """MANUAL for MySQL's SET_VAR optimizer hints (``settings``, from
    :func:`_drop_optimizer_hints`), left out with the other hints: MySQL applied the variable
    to this statement alone; Aurora DSQL runs it under the session's settings."""
    if not settings:
        return None
    one = len(settings) == 1
    return QueryWarning(
        code=CODE_OPTIMIZER_HINT,
        classification=Classification.MANUAL,
        message=(
            f"The optimizer hint{'' if one else 's'} {', '.join(settings[:5])}"
            f"{' ...' if len(settings) > 5 else ''} {'is' if one else 'are'} left out: Aurora "
            f"DSQL takes no hints, and does not apply the setting{'' if one else 's'} MySQL made "
            "for this statement alone -- it runs under the session's settings there. Check that "
            f"it does what it should without {'it' if one else 'them'} (a check one turned off, "
            "such as foreign_key_checks, runs there)."
        ),
    )


def _ignore_warning(verb: str) -> QueryWarning:
    """MANUAL for MySQL's ``INSERT / UPDATE / DELETE IGNORE``, left as written: it turns the
    statement's errors into warnings and goes on, which Aurora DSQL has no form for -- and
    ON CONFLICT DO NOTHING covers only the duplicate keys, so it is no rewrite of it."""
    instead = {
        "INSERT": "For the duplicate rows, write INSERT ... ON CONFLICT DO NOTHING",
        "UPDATE": "Leave out the rows that would fail instead (a NOT EXISTS predicate for "
        "the duplicates)",
        "DELETE": "Leave out the rows that would fail instead (a NOT EXISTS predicate for the "
        "rows still referenced)",
    }[verb]
    return QueryWarning(
        code=CODE_MYSQL_ONLY_DML,
        classification=Classification.MANUAL,
        message=(
            f"{verb} IGNORE has no Aurora DSQL form and is left as written. MySQL's IGNORE "
            "turns the statement's errors into warnings and goes on: it skips a row that "
            "would duplicate a unique key or break a foreign key, cuts a value too long for "
            "its column and stores the type's default for a NULL in a NOT NULL column. Aurora "
            f"DSQL fails the whole statement on each. {instead}, and make sure the data hits "
            "none of the others, before running it."
        ),
    )


def _mysql_only_clause_warnings(tree: exp.Expression) -> "list[QueryWarning]":
    """MANUAL for the MySQL-only clauses of a DML statement Aurora DSQL's grammar lacks, left
    as written (a DML statement is never test-run, so nothing else would tell): REPLACE,
    INSERT IGNORE, DELETE / UPDATE ... ORDER BY / LIMIT -- the chunked delete a MySQL
    application runs -- and a PARTITION (p) selection, a SELECT's too. MySQL's INSERT INTO t
    () VALUES (), a row of defaults, is written INSERT INTO t DEFAULT VALUES (in place)."""
    warnings: list[QueryWarning] = []
    # One walk for every clause below: a long statement is walked once, not per clause.
    nodes = list(tree.find_all(exp.Command, exp.Insert, exp.Delete, exp.Update, exp.Table))
    inserts = [node for node in nodes if isinstance(node, exp.Insert)]
    if any(
        isinstance(node, exp.Command) and (node.name or "").strip().upper() == "REPLACE"
        for node in nodes
    ):
        warnings.append(QueryWarning(
            code=CODE_MYSQL_ONLY_DML,
            classification=Classification.MANUAL,
            message=(
                "REPLACE has no Aurora DSQL form and is left as written: MySQL deletes every "
                "row the new row's primary or unique key matches, then inserts it. The nearest "
                "is INSERT ... ON CONFLICT (<primary key>) DO UPDATE SET col = EXCLUDED.col for "
                "each column; it updates the row in place, so a column the statement leaves out "
                "keeps its value instead of taking its default, and a clash on another unique "
                "key still fails. Rewrite it before running it."
            ),
        ))
    if any(insert.args.get("ignore") for insert in inserts):
        warnings.append(_ignore_warning("INSERT"))
    for node in nodes:
        if not isinstance(node, (exp.Delete, exp.Update)) or not (
            node.args.get("order") or node.args.get("limit")
        ):
            continue
        verb = "DELETE" if isinstance(node, exp.Delete) else "UPDATE"
        written = " ... ".join(
            clause
            for clause, part in (("ORDER BY", "order"), ("LIMIT", "limit"))
            if node.args.get(part)
        )
        if node.args.get("limit"):
            remedy = (
                "Pick the rows by key in a subquery instead -- "
                f"{'DELETE FROM t' if verb == 'DELETE' else 'UPDATE t SET ...'} WHERE <primary "
                "key> IN (SELECT <primary key> FROM t WHERE ... ORDER BY ... LIMIT n) -- keeping n "
                "within Aurora DSQL's 3,000 rows per transaction."
            )
            if verb == "UPDATE":
                # The subquery picks MySQL's rows but not the order they change in.
                remedy += (
                    " That picks the rows but not the order they are updated in: if the SET "
                    "shifts a unique or primary key (SET pos = pos + 1 ... ORDER BY pos DESC), "
                    "it fails with a duplicate-key error. Shift such a key in two steps "
                    "instead: move those rows' keys out of range (SET pos = -(pos + 1) WHERE "
                    "<primary key> IN (...)), then into place (SET pos = -pos WHERE pos < 0)."
                )
        elif verb == "DELETE":
            remedy = "Without a LIMIT, the order does not change which rows are touched: remove it."
        else:
            # MySQL checks a unique key row by row, so the order decides whether a key shift
            # passes; PostgreSQL (and MySQL itself, unordered) refuses the duplicate midway.
            remedy = (
                "MySQL applies the order row by row, checking each unique key as it goes, so an "
                "UPDATE that shifts a unique or primary key (SET pos = pos + 1 ... ORDER BY pos "
                "DESC) depends on it: without it the statement fails with a duplicate-key error, "
                "on MySQL and PostgreSQL alike. Shift such a key in two steps instead: move the "
                "keys out of range (SET pos = -(pos + 1) WHERE ...), then into place (SET pos = "
                "-pos WHERE pos < 0). If the SET changes no unique or primary key column, "
                "removing the ORDER BY is enough."
            )
        found = QueryWarning(
            code=CODE_MYSQL_ONLY_DML,
            classification=Classification.MANUAL,
            message=(
                f"{verb} ... {written} is MySQL-only: Aurora DSQL's {verb} takes no ORDER BY or "
                f"LIMIT, so it is left as written. {remedy}"
            ),
        )
        if found not in warnings:
            warnings.append(found)
    partitions = [t for t in nodes if isinstance(t, exp.Table) and t.args.get("partition")]
    if partitions:
        dml = any(isinstance(node, _DML_TYPES) for node in nodes)
        named = ", ".join(dict.fromkeys(
            f"{t.name} {t.args['partition'].sql(dialect=MYSQL_EXPRESSION_DIALECT)}"
            for t in partitions
        ))
        warnings.append(QueryWarning(
            code=CODE_MYSQL_ONLY_DML if dml else CODE_MYSQL_ONLY_SELECT,
            classification=Classification.MANUAL,
            message=(
                f"{named} is MySQL-only and left as written: Aurora DSQL has no partitions. "
                "MySQL reads and changes only the rows of the partitions named (an INSERT takes "
                "only rows that belong in them), so leaving it out takes in the whole table: put "
                "the partitions' bounds -- what the table is partitioned by -- in the WHERE "
                "instead (for an INSERT, check that each row falls within them)."
            ),
        ))
    for insert in inserts:
        target, values = insert.this, insert.args.get("expression")
        if (
            not isinstance(values, exp.Values)
            or not values.expressions
            or any(row.expressions for row in values.expressions)
            or isinstance(target, exp.Schema) and target.expressions
        ):
            continue
        alias = values.args.get("alias")
        if len(values.expressions) == 1 and not (alias and insert.args.get("conflict")):
            # INSERT INTO t () VALUES (): a row of every column's default, PostgreSQL's
            # DEFAULT VALUES ('syntax error at or near ")"' as written) -- written where the
            # VALUES stood, so an ON CONFLICT clause follows it (sqlglot puts its own DEFAULT
            # VALUES after one). A row alias nothing reads goes with it.
            insert.set("this", target.this if isinstance(target, exp.Schema) else target)
            insert.set("expression", exp.var("DEFAULT VALUES"))
            continue
        if len(values.expressions) == 1:
            # ... AS new ON DUPLICATE KEY UPDATE v = new.v: the update reads the row alias.
            warnings.append(QueryWarning(
                code=CODE_MYSQL_ONLY_DML,
                classification=Classification.MANUAL,
                message=(
                    f"INSERT ... VALUES () AS {alias.name} -- a row of every column's default -- "
                    "has no Aurora DSQL form as written, and is left so: write INSERT INTO t "
                    "DEFAULT VALUES ON CONFLICT (<key>) DO UPDATE SET ..., with EXCLUDED.col for "
                    f"each {alias.name}.col the update reads."
                ),
            ))
            continue
        warnings.append(QueryWarning(
            code=CODE_MYSQL_ONLY_DML,
            classification=Classification.MANUAL,
            message=(
                "INSERT ... VALUES (), () -- rows of every column's default -- has no Aurora DSQL "
                "form as written, and DEFAULT VALUES inserts one row: name one column and give "
                "each row its default (INSERT INTO t (id) VALUES (DEFAULT), (DEFAULT)), or insert "
                "the rows one by one with INSERT INTO t DEFAULT VALUES."
            ),
        ))
    return warnings


def _mysql_only_dml_warning(tree: exp.Expression) -> "Optional[QueryWarning]":
    """MANUAL for MySQL's multi-table UPDATE / DELETE (``UPDATE a JOIN b ... SET a.x = ...``,
    ``UPDATE a, b ...``, ``DELETE a FROM a JOIN b ...``, ``DELETE FROM a USING a JOIN b``):
    PostgreSQL has none of these shapes, and a qualified SET target is refused. A
    single-table UPDATE's ``SET t.col`` naming its own target is written unqualified
    instead (rewritten in place)."""
    shapes: list[str] = []
    for update in tree.find_all(exp.Update):
        target = update.this
        if isinstance(target, exp.Table) and target.args.get("joins"):
            if "UPDATE ... JOIN" not in shapes:
                shapes.append("UPDATE ... JOIN")
            continue
        own = {_item_key(target)} if isinstance(target, exp.Table) else set()
        for assignment in update.expressions:
            column = assignment.this if isinstance(assignment, exp.EQ) else None
            if isinstance(column, exp.Column) and column.table and _key(column.args.get("table")) in own:
                # SET o.status = ... / SET db.orders.status = ...: the target's own column.
                for part in ("table", "db", "catalog"):
                    column.set(part, None)
    for delete in tree.find_all(exp.Delete):
        using = delete.args.get("using")
        target = delete.this
        if not isinstance(target, exp.Expression):
            # DELETE t WHERE ... (no FROM): neither engine's syntax.
            return QueryWarning(
                code=CODE_MULTI_TABLE_DML,
                classification=Classification.MANUAL,
                message=(
                    "DELETE without FROM is not MySQL's or PostgreSQL's syntax: write DELETE "
                    "FROM t WHERE ... before running the statement."
                ),
            )
        # DELETE t FROM ... lists its targets (MySQL's modifiers never get here: see
        # _without_dml_modifiers), as does DELETE FROM t USING ... t.
        if delete.args.get("tables") or (
            isinstance(using, list)
            and isinstance(target, exp.Table)
            and any(_item_key(i) == _item_key(target) for u in using for i in _source_items(u))
        ):
            if "DELETE t FROM ... JOIN" not in shapes:
                shapes.append("DELETE t FROM ... JOIN")
    if not shapes:
        return None
    return QueryWarning(
        code=CODE_MULTI_TABLE_DML,
        classification=Classification.MANUAL,
        message=(
            f"MySQL's multi-table {' / '.join(shapes)} has no PostgreSQL form as written: "
            "Aurora DSQL needs UPDATE t SET col = ... FROM other WHERE <join condition> "
            "(DELETE FROM t USING other WHERE <join condition>), with each SET target "
            "unqualified. Rewrite it before running it -- a DML statement is not test-run "
            "on the target."
        ),
    )


def _set_order_warning(tree: exp.Expression) -> "Optional[QueryWarning]":
    """MANUAL for a single-table UPDATE whose SET value reads a column an earlier assignment of
    the same SET changes: MySQL assigns a single-table UPDATE's SET left to right, so the value
    reads the new one (SET a = a + 1, b = a sets b to the new a); Aurora DSQL, as standard SQL,
    reads every column's old value. A multi-table UPDATE is MySQL-only DML already."""
    found: list[tuple[str, str]] = []
    for update in tree.find_all(exp.Update):
        target = update.this
        if not isinstance(target, exp.Table) or target.args.get("joins"):
            continue
        names = {_item_key(target), _key(target.args.get("this"))}
        assigned: set = set()
        for assignment in update.expressions:
            if not isinstance(assignment, exp.EQ) or not isinstance(assignment.this, exp.Column):
                continue
            value = assignment.expression
            for column in value.find_all(exp.Column) if isinstance(value, exp.Expression) else ():
                # The target's column: unqualified at the UPDATE's own level (a subquery's FROM
                # reads its own), else qualified with the target's name.
                qualifier = column.args.get("table")
                reads_target = (
                    column.find_ancestor(exp.Select, exp.Update) is update
                    if qualifier is None
                    else _key(qualifier) in names and not column.args.get("db")
                )
                pair = (assignment.this.name, column.name)
                if reads_target and column.name.lower() in assigned and pair not in found:
                    found.append(pair)
            assigned.add(assignment.this.name.lower())
    if not found:
        return None
    shown = ", ".join(f"{target} = ... {read}" for target, read in found[:5])
    return QueryWarning(
        code=CODE_MYSQL_SEMANTICS,
        classification=Classification.MANUAL,
        message=(
            f"SET {shown}{' ...' if len(found) > 5 else ''}: the value reads a column an earlier "
            "assignment of the same SET changes. MySQL assigns a single-table UPDATE's SET left "
            f"to right, so it reads the new {found[0][1]} there; Aurora DSQL reads every column's "
            "old value, so the statement writes other values, with no error. It is left as "
            "written: write the earlier assignment's expression in place of the column (SET a = "
            "a + 1, b = a + 1), or set the columns in two UPDATEs."
        ),
    )


# MySQL's scope keywords for a system variable (SET GLOBAL x, or @@global.x): the session's,
# and the server's -- its default for new sessions.
_SESSION_SCOPES = frozenset({"SESSION", "LOCAL"})
_SERVER_SCOPES = frozenset({"GLOBAL", "PERSIST", "PERSIST_ONLY"})
# The statement a time-zone note offers when it cannot name the zone.
_ANY_ZONE_SET = "SET TIME ZONE 'Area/City'"


def _is_time_zone_variable(variable: Optional[exp.Expression]) -> bool:
    """``variable`` names MySQL's ``time_zone`` (in any case, backquoted or not), unqualified
    or as a system variable (``@@time_zone``, ``@@session.time_zone``)."""
    if isinstance(variable, exp.Column):
        return not variable.table and variable.name.lower() == "time_zone"
    return isinstance(variable, exp.SessionParameter) and variable.name.lower() == "time_zone"


def _own_scope(item: exp.SetItem) -> str:
    """The scope a SET item's variable names itself, whatever scope keyword is before it:
    ``@@global.x``'s GLOBAL, the session's for ``@@x`` / ``@@session.x`` and for a user
    variable (``@x``, which has none); "" for a bare name, which takes the keyword's. MySQL
    refuses a keyword on one written with an at sign (SET GLOBAL @@x, 1064)."""
    assignment = item.this
    variable = assignment.this if isinstance(assignment, exp.EQ) else None
    if isinstance(variable, exp.SessionParameter):
        return variable.text("kind").upper() or "SESSION"
    return "SESSION" if isinstance(variable, exp.Parameter) else ""


def _set_items_with_scope(statement: exp.Set) -> "list[tuple[exp.SetItem, bool]]":
    """The SET's items, each with whether it sets the server's default (GLOBAL, PERSIST,
    PERSIST_ONLY, @@global. ..., SET GLOBAL TRANSACTION) rather than the session's value. As
    in MySQL, a scope keyword holds for the assignments after it that name none (SET GLOBAL
    sql_mode = '', time_zone = ...), not for a variable written with an at sign (see
    :func:`_own_scope`: SET GLOBAL sql_mode = '', @@time_zone = ... sets the session's
    zone)."""
    items: list[tuple[exp.SetItem, bool]] = []
    scope = "SESSION"
    for item in statement.expressions:
        if not isinstance(item, exp.SetItem):
            continue
        kind = item.text("kind").upper()
        if kind in _SESSION_SCOPES or kind in _SERVER_SCOPES:
            scope = kind
        own = _own_scope(item)
        items.append((item, (own or scope) in _SERVER_SCOPES or bool(item.args.get("global_"))))
    return items


def _replace_statement(
    tree: exp.Expression, statement: exp.Expression, command: exp.Command
) -> exp.Expression:
    """``statement`` replaced by ``command``, which keeps its comments: the tree, or
    ``command`` when the statement is the whole tree."""
    command.add_comments([c for node in statement.walk() for c in node.comments or ()])
    if statement is tree:
        return command
    statement.replace(command)
    return tree


def _as_variable(item: exp.SetItem) -> None:
    """The SET item's variable, a MySQL system variable sqlglot reads as a column, made a
    variable kept as it renders: neither the MIXED_CASE_NAME note nor the reserved-name
    quoting reads it then."""
    variable = item.this.this
    if isinstance(variable, exp.Column):
        variable.replace(exp.var(variable.sql(dialect=_POSTGRES)))


def _time_zone_assignment(statement: exp.Set) -> "Optional[tuple[exp.SetItem, bool]]":
    """The SET's last ``time_zone`` assignment -- MySQL applies them in order -- and whether it
    sets the server's default (see :func:`_set_items_with_scope`) rather than the session's
    zone."""
    found = None
    for item, server in _set_items_with_scope(statement):
        assignment = item.this
        if isinstance(assignment, exp.EQ) and _is_time_zone_variable(assignment.this):
            found = (item, server)
    return found


def _tzdata_zone(zone: SourceZone) -> SourceZone:
    """``zone``, or unknown for a name tzdata does not give: MySQL's time_zone takes any name
    its time zone tables hold, and Aurora DSQL refuses one tzdata lacks (22023)."""
    if zone.kind == "named" and not zone.link and not _is_tzdata_name(zone.zone):
        return UNREAD_ZONE
    return zone


def _session_zone(text: str) -> SourceZone:
    """The zone ``SET time_zone = 'text'`` gives a MySQL session, as :func:`resolve_source_zone`
    reads a time_zone: a fixed offset, UTC, or a zone name tzdata gives -- a link as the zone
    it links to (``US/Eastern`` is ``America/New_York``), tzdata's ``posix/`` copy of a zone
    as the zone itself; else unknown. Not a ``right/`` copy, which counts leap seconds: its
    clock is some seconds behind the zone's."""
    text = text.strip()
    if text[:6].lower() == "posix/" and _is_tzdata_name(text[6:]):
        text = text[6:]
    return _tzdata_zone(resolve_source_zone({"time_zone": text}, SourceType.MYSQL))


def _server_zone(settings: "Mapping[str, str]", word: str) -> SourceZone:
    """The zone ``time_zone = SYSTEM`` (the server's own, ``system_time_zone``) or ``DEFAULT``
    (its GLOBAL ``time_zone``) gives a session, from the settings Evaluation read; unknown when
    they were not read or do not tell it (SYSTEM is told only when the server reports UTC)."""
    read = {
        key: settings[key]
        for key in ("time_zone", "system_time_zone")
        if isinstance(settings.get(key), str)
    }
    if word == "SYSTEM":
        read["time_zone"] = "SYSTEM"
    if "time_zone" not in read:
        return UNREAD_ZONE
    return _tzdata_zone(resolve_source_zone(read, SourceType.MYSQL))


def _assigned_zone(
    value: Optional[exp.Expression], settings: "Mapping[str, str]"
) -> "tuple[SourceZone, bool]":
    """The zone ``time_zone = value`` gives the session -- unknown for an expression -- and
    whether ``value`` is SYSTEM or DEFAULT, the server's zone, which the statement does not
    name."""
    if isinstance(value, exp.Var) or (isinstance(value, exp.Literal) and value.is_string):
        text = value.name.strip()
        word = text.upper()
        if word == "SYSTEM" or (word == "DEFAULT" and isinstance(value, exp.Var)):
            return _server_zone(settings, word), True
        return _session_zone(text), False
    return UNREAD_ZONE, False


def _set_item_name(item: exp.Expression) -> str:
    """What a SET item sets, as MySQL writes it: ``sql_mode``, ``@x``, ``NAMES``."""
    assignment = item.this if isinstance(item, exp.SetItem) else None
    if isinstance(assignment, exp.EQ):
        return assignment.this.sql(dialect=MYSQL_EXPRESSION_DIALECT)
    return item.text("kind").upper() or item.sql(dialect=MYSQL_EXPRESSION_DIALECT)


def _time_zone_note(
    statement: exp.Set, item: exp.SetItem, server: bool, settings: "Mapping[str, str]"
) -> str:
    """Why ``item``, a time_zone assignment the conversion does not write, is left as written,
    and the statement to write instead."""
    value = item.this.expression
    if server:
        zone, _system = _assigned_zone(value, {})
        suggest = zone.set_statement() if zone.kind != "unknown" else _ANY_ZONE_SET
        return (
            "SET GLOBAL time_zone (or PERSIST) sets the MySQL server's default zone. Aurora "
            "DSQL has no server-wide setting: a session runs in UTC unless it sets its own "
            "zone. The statement is left as written and fails there (42704): leave it out, and "
            f"have the application run {suggest} on every new connection."
        )
    zone, system = _assigned_zone(value, settings)
    if system and zone.kind == "unknown":
        # Not Evaluation's SOURCE_TIME_ZONE: that is the zone a session starts in (init_connect's,
        # else the GLOBAL time_zone), which is neither SYSTEM's nor, with init_connect, DEFAULT's.
        read = any(isinstance(settings.get(key), str) for key in ("time_zone", "system_time_zone"))
        return (
            "time_zone = SYSTEM gives the session the MySQL server's own zone, its host's "
            "(@@system_time_zone), and DEFAULT the server's GLOBAL time_zone (@@GLOBAL.time_zone): "
            "the statement names neither. It is left as written and fails on Aurora DSQL "
            "(42704): write SET TIME ZONE with that zone ('Asia/Seoul', or INTERVAL '+09:00' HOUR "
            "TO MINUTE for a fixed offset), or SET TIME ZONE 'UTC' if it is UTC."
            + (
                ""
                if read
                else " Or run Evaluation, then convert again: from the settings it reads, SYSTEM "
                "is written SET TIME ZONE 'UTC' when the server's own zone is UTC, and DEFAULT as "
                "the GLOBAL time_zone."
            )
        )
    if zone.kind == "unknown":
        return (
            f"time_zone is set to {value.sql(dialect=MYSQL_EXPRESSION_DIALECT)}, which the "
            "conversion cannot read as a zone. Aurora DSQL's SET TIME ZONE takes a literal: SET "
            "TIME ZONE 'Asia/Seoul', or SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE for a "
            "fixed offset (not '+09:00' alone, which PostgreSQL reads as a POSIX zone, "
            "UTC-09:00). Left as written, the statement fails there (42704)."
        )
    others = ", ".join(
        dict.fromkeys(_set_item_name(other) for other in statement.expressions if other is not item)
    )
    return (
        f"This SET also sets {others}. Aurora DSQL has no time_zone parameter (42704) and its "
        f"SET takes one setting per statement: run {zone.set_statement()} as a statement of its "
        "own. The statement is left as written."
    )


# node.meta keys the parser sets on a COMMIT / ROLLBACK (see _SavepointStatements): its AND
# [NO] CHAIN (True for a chain), and MySQL's RELEASE.
_CHAIN = "dsql_migrator.chain"
_RELEASE = "dsql_migrator.release"
# And on a statement the parser itself reads as the form Aurora DSQL documents (ABORT as
# ROLLBACK, a trigger's EXECUTE PROCEDURE as EXECUTE FUNCTION): it is not left as written.
_REWRITTEN = "dsql_migrator.rewritten"
# node.meta keys on a statement: where the parser read it in the SQL (its first character),
# and its place there (_mark_statement_places).
_STATEMENT_AT = "dsql_migrator.statement_at"
_STATEMENT_PLACE = "dsql_migrator.statement_place"
# On a stored program's statement, where the SQL defines the program (its CREATE's first
# character), so each body's transaction is its own (_in_transaction); on a BEGIN [WORK] there,
# which MySQL reads as a BEGIN ... END block's, never as a transaction's, that it is a block's.
_STATEMENT_PROGRAM = "dsql_migrator.statement_program"
_BLOCK_BEGIN = "dsql_migrator.block_begin"
# On a command there that holds a START TRANSACTION in its text.
_OPENS_TRANSACTION = "dsql_migrator.opens_transaction"

_RELEASE_NOTE = (
    "MySQL's RELEASE also closes the connection after the COMMIT (or ROLLBACK). Aurora DSQL "
    "has no such option, so the statement is written without it: where the application "
    "relied on the server closing the connection, close it in the application."
)


def _rewrite_transaction_chains(
    tree: exp.Expression,
) -> "tuple[exp.Expression, list[QueryWarning], list[int]]":
    """A chained COMMIT / ROLLBACK (``AND CHAIN``), which Aurora DSQL refuses (0A000), written
    as the two statements it is -- ``COMMIT; BEGIN`` / ``ROLLBACK; BEGIN``: MySQL and
    PostgreSQL end the transaction and start a new one. ``AND NO CHAIN`` and MySQL's ``NO
    RELEASE`` change nothing and are left out; MySQL's ``RELEASE``, which also closes the
    connection, is left out with a MANUAL note (CODE_CONNECTION_RELEASE). A ``ROLLBACK TO`` a
    savepoint is never chained. Also one after a stored program's body, which sqlglot may read
    into the program (:func:`_flat_statements`); one in a body is the program's
    (:func:`_in_stored_program`), and is left as written -- its chain and RELEASE too, which
    sqlglot does not write for a ROLLBACK and never for RELEASE.

    Returns the tree (a single statement that becomes two is a block), the notes, and the
    place (as :func:`_statements` counts it in the input) of each statement a BEGIN now
    follows, so a later statement's place can be moved past it. Before the time zone's
    rewrite, so a SET after the new BEGIN is read as inside its transaction."""
    chained: list[int] = []
    notes: list[str] = []
    written: list[tuple[exp.Expression, list[exp.Expression]]] = []
    # Each place as _statements counts it: not an empty statement (``;;``) or a comment
    # between two ';' (_flat_statements leaves both out).
    for place, statement in enumerate(_flat_statements(tree)):
        if (
            not isinstance(statement, (exp.Commit, exp.Rollback))
            or statement.args.get("savepoint")
            or (statement is not tree and not isinstance(statement.parent, exp.Block))
        ):
            continue
        if _in_stored_program(statement):
            # What sqlglot would not write (a COMMIT's chain it does).
            option = (
                "RELEASE" if statement.meta.get(_RELEASE)
                else "AND CHAIN"
                if isinstance(statement, exp.Rollback) and statement.meta.get(_CHAIN)
                else None
            )
            if option is not None:
                command = exp.Command(
                    this="COMMIT" if isinstance(statement, exp.Commit) else "ROLLBACK",
                    expression=exp.Literal.string(option),
                )
                command.add_comments(statement.comments or [])
                written.append((statement, [_placed_as(command, statement)]))
            continue
        statement.set("chain", None)
        if statement.meta.pop(_RELEASE, False):
            notes.append(_RELEASE_NOTE)
        if not statement.meta.pop(_CHAIN, False):
            continue
        chained.append(place)
        written.append((statement, [statement, _placed_as(exp.Transaction(), statement)]))
    warnings = [
        QueryWarning(
            code=CODE_CONNECTION_RELEASE, classification=Classification.MANUAL, message=note
        )
        for note in dict.fromkeys(notes)
    ]
    return _spliced(tree, written), warnings, chained


def _placed_as(node: exp.Expression, statement: exp.Expression) -> exp.Expression:
    """``node``, written for ``statement``, marked with the place the SQL gives the statement
    (:func:`_mark_statement_places`), which the later rewrites read."""
    node.meta.update(
        (key, statement.meta[key])
        for key in (_STATEMENT_AT, _STATEMENT_PLACE, _STATEMENT_PROGRAM)
        if key in statement.meta
    )
    return node


def _spliced(
    tree: exp.Expression, written: "Sequence[tuple[exp.Expression, list[exp.Expression]]]"
) -> exp.Expression:
    """``tree`` with each statement of ``written`` replaced by the statements paired with it,
    in the block holding it (the input's, or a body sqlglot read it into after the program's
    END) -- each block rebuilt once, however many it replaces -- or, for the whole tree, a
    block of them."""
    if not written:
        return tree
    replaced = {id(statement): nodes for statement, nodes in written}
    if id(tree) in replaced:
        return exp.Block(expressions=replaced[id(tree)])
    blocks = {id(statement.parent): statement.parent for statement, _nodes in written}
    for block in blocks.values():
        block.set(
            "expressions",
            [new for node in block.expressions for new in replaced.get(id(node), [node])],
        )
    return tree


def _flat_statements(tree: exp.Expression) -> "list[exp.Expression]":
    """The statements of ``tree`` in order, each at its place as :func:`_statements` counts
    them in the SQL the tree renders: not an empty statement or a lone comment (as
    :func:`_rewrite_transaction_chains` counts), and a stored program sqlglot read with its
    body -- on a MySQL source, with the statements after its END too -- as the body's
    statements, the first in the program's own place."""
    found: list[exp.Expression] = []

    def add(node: Optional[exp.Expression]) -> None:
        if node is None or isinstance(node, exp.Semicolon):
            return
        if isinstance(node, exp.Block):
            for statement in node.expressions:
                add(statement)
            return
        body = node.args.get("expression") if isinstance(node, exp.Create) else None
        if not isinstance(body, exp.Block):
            found.append(node)
            return
        first, *rest = body.expressions or [None]
        if first is None or isinstance(first, exp.Semicolon):
            found.append(node)
        else:
            add(first)
        for statement in rest:
            add(statement)

    add(tree)
    return found


def _in_stored_program(statement: exp.Expression) -> bool:
    """Whether ``statement`` is a stored program's, by where the SQL places it
    (:func:`_mark_statement_places`): in a body. sqlglot reads a MySQL procedure's statements
    after its END into the procedure, and a trigger's body after its first statement as
    statements of their own, so the tree alone does not tell; one sqlglot read into a program
    the SQL does not place is the program's. After a body whose end the converter could not
    tell (``_UNREAD``) the SQL does not tell either, so there the statement is as sqlglot read
    it, as before v0.1.601: the program's when read into it, else one of its own, converted
    and noted as one."""
    place = statement.meta.get(_STATEMENT_PLACE)
    if statement.find_ancestor(exp.Create) is not None:
        return place != _TOP
    return place == _BODY


def _split_settings(tree: exp.Expression) -> "tuple[exp.Expression, list[int]]":
    """A MySQL SET of several settings written as one SET per setting, in order -- Aurora
    DSQL's SET takes one: ``SET NAMES utf8mb4, time_zone = '+00:00'`` is ``SET NAMES utf8mb4;
    SET time_zone = '+00:00'``, which the session-setting rewrites then convert or flag one by
    one. As in MySQL (see :func:`_set_items_with_scope`), a server scope keyword holds for the
    settings after it that name none: ``SET GLOBAL a = 1, b = 2`` is ``SET GLOBAL a = 1; SET
    GLOBAL b = 2``. Not on a variable written with an at sign, which names its own (see
    :func:`_own_scope`): ``SET GLOBAL a = 1, @@b = 2`` is ``SET GLOBAL a = 1; SET @@b = 2``.
    The statement's comments stay on the first SET. Only a statement of its own, also one
    after a stored program's body: a SET in a body is the program's
    (:func:`_in_stored_program`), and is left as it is.

    Returns the tree (a single statement that becomes several is a block) and, as
    :func:`_rewrite_transaction_chains` does, the place of the statement each added SET
    follows (:func:`_flat_statements`), so a later statement's place can be moved past it.
    Before the time zone's rewrite."""
    split: list[int] = []
    written: list[tuple[exp.Expression, list[exp.Expression]]] = []
    for place, statement in enumerate(_flat_statements(tree)):
        items = statement.expressions if isinstance(statement, exp.Set) else []
        if (
            len(items) < 2
            or not all(isinstance(item, exp.SetItem) for item in items)
            or (statement is not tree and not isinstance(statement.parent, exp.Block))
            or _in_stored_program(statement)
        ):
            continue
        singles: list[exp.Expression] = []
        scope = ""
        for item in items:
            one = item.copy()
            kind = item.text("kind").upper()
            if kind in _SESSION_SCOPES or kind in _SERVER_SCOPES:
                scope = kind
            elif not kind and scope in _SERVER_SCOPES and not _own_scope(item):
                one.set("kind", scope)
            singles.append(_placed_as(exp.Set(expressions=[one]), statement))
        singles[0].add_comments(statement.comments or [])
        split.extend([place] * (len(singles) - 1))
        written.append((statement, singles))
    return _spliced(tree, written), split


def _in_transaction(tree: exp.Expression) -> "set[int]":
    """The ids of the statements that run in a transaction their own run of statements opens:
    after a ``BEGIN`` / ``START TRANSACTION``, before the ``COMMIT`` or ``ROLLBACK`` that ends
    it (a ``ROLLBACK TO`` a savepoint does not; one with ``AND CHAIN`` starts the next). The
    input's statements are one run, also the ones after a stored program's body, which sqlglot
    may read into the program (:func:`_flat_statements`); each body's are a run of their own
    (:func:`_in_stored_program`, ``_STATEMENT_PROGRAM``), as they run when the program runs: a
    transaction the input or another body opens holds none of them, and one a body leaves
    open none after it. In a body a BEGIN [WORK] opens a BEGIN ... END block
    (``_BLOCK_BEGIN``), and a COMMIT or ROLLBACK is left as written, its chain too
    (:func:`_rewrite_transaction_chains`)."""
    inside: set[int] = set()
    open_: dict[object, bool] = {}
    for statement in _flat_statements(tree):
        body = _in_stored_program(statement)
        run = statement.meta.get(_STATEMENT_PROGRAM) if body else _TOP
        if isinstance(statement, exp.Transaction):
            if not (body and statement.meta.get(_BLOCK_BEGIN)):
                open_[run] = True
        elif isinstance(statement, (exp.Commit, exp.Rollback)) and not statement.args.get(
            "savepoint"
        ):
            open_[run] = bool(statement.meta.get(_CHAIN))
        elif body and isinstance(statement, exp.Command) and statement.this in (
            "COMMIT",
            "ROLLBACK",
        ):
            # A body's ROLLBACK AND CHAIN, or one with RELEASE, written as a command.
            open_[run] = statement.text("expression") == "AND CHAIN"
        elif statement.meta.get(_OPENS_TRANSACTION):
            open_[run] = True
        elif open_.get(run):
            inside.add(id(statement))
    return inside


def _transaction_zone_note(statement: str) -> str:
    """Why ``statement``, a SET TIME ZONE written in a transaction, is flagged: the zone does
    not last as MySQL's does."""
    return (
        f"{statement} is written inside a transaction. MySQL keeps a time_zone set there when "
        "the transaction rolls back; Aurora DSQL, as PostgreSQL does, undoes a SET made in a "
        "transaction that does not commit -- a ROLLBACK, or a COMMIT that fails with 40001 -- "
        "and the session goes back to its earlier zone (UTC unless it set one). Run "
        f"{statement} outside the transaction, on every new connection."
    )


def _rewrite_time_zone(
    tree: exp.Expression, settings: "Mapping[str, str]"
) -> "tuple[exp.Expression, list[QueryWarning]]":
    """MySQL's ``SET time_zone = ...`` written as Aurora DSQL's ``SET TIME ZONE``: Aurora DSQL
    has no ``time_zone`` parameter (42704). A session's fixed offset is written ``SET TIME
    ZONE INTERVAL '+09:00' HOUR TO MINUTE`` -- as a string, '+09:00' is read as a POSIX zone,
    UTC-09:00 -- and a zone name, or UTC, ``SET TIME ZONE 'Asia/Seoul'`` (as Schema Conversion
    writes the source's zone: a tzdata link as the zone it links to). MySQL's ``SET LOCAL``
    is the session's setting, so it is never written as PostgreSQL's, which lasts only for
    the transaction. ``SYSTEM`` and ``DEFAULT`` name the source server's zone: written as it,
    from the ``settings`` Evaluation read, when they tell it. One a block writes inside its
    transaction (after ``BEGIN``, before ``COMMIT``) is written too, with a MANUAL note: MySQL
    keeps the zone when the transaction rolls back, Aurora DSQL undoes it -- also when the
    COMMIT fails with 40001.

    The rest is left as written, with a MANUAL note (CODE_TIME_ZONE) giving the statement to
    write: a value the conversion cannot read (a variable, an expression, a zone tzdata does
    not name), the server's default (SET GLOBAL / PERSIST, @@global.), and a SET in a routine's
    body that sets other variables too (elsewhere, after a body too, :func:`_split_settings`
    has made one SET per setting). Returns the tree -- a SET that is the whole statement is
    replaced -- and the notes. First in the MySQL block, so no check reads the variable as a
    column."""
    notes: list[str] = []
    inside = _in_transaction(tree)
    for statement in list(tree.find_all(exp.Set)):
        found = _time_zone_assignment(statement)
        if found is None:
            continue
        item, server = found
        zone, _system = _assigned_zone(item.this.expression, settings)
        if not server and zone.kind != "unknown" and len(statement.expressions) == 1:
            if id(statement) in inside:
                notes.append(_transaction_zone_note(zone.set_statement()))
            command = exp.Command(
                this="SET TIME ZONE", expression=exp.Literal.string(zone.set_clause())
            )
            tree = _replace_statement(tree, statement, command)
            continue
        notes.append(_time_zone_note(statement, item, server, settings))
        # Left as written: the variable is MySQL's, not a column (TIME_ZONE, not
        # MIXED_CASE_NAME).
        _as_variable(item)
    warnings = [
        QueryWarning(code=CODE_TIME_ZONE, classification=Classification.MANUAL, message=note)
        for note in dict.fromkeys(notes)
    ]
    return tree, warnings


# The PostgreSQL parameters Aurora DSQL takes a session SET of (live-verified): a MySQL
# source's SET of one to a plain value is written as it is, with no note (client_encoding
# only to UTF-8, see :func:`_parameter_set`). Not statement_timeout, which Aurora DSQL
# refuses (0A000).
_DSQL_SESSION_PARAMETERS = frozenset(
    {
        "search_path",
        "application_name",
        "client_encoding",
        "datestyle",
        "intervalstyle",
        "extra_float_digits",
        "timezone",
    }
)
# MySQL's names of UTF-8 (its utf8 is utf8mb3): SET NAMES / CHARACTER SET with one is Aurora
# DSQL's client_encoding UTF8.
_MYSQL_UTF8 = frozenset({"utf8mb4", "utf8mb3", "utf8"})
# The statements a MySQL session SET is written as: (the command's head, the rest).
_CLIENT_ENCODING_UTF8 = ("SET", "client_encoding = 'UTF8'")
_SESSION_REPEATABLE_READ = (
    "SET SESSION CHARACTERISTICS AS TRANSACTION",
    "ISOLATION LEVEL REPEATABLE READ",
)
# MySQL's isolation-level and access-mode variables (tx_* are MySQL 5.7's names).
_ISOLATION_VARIABLES = frozenset({"transaction_isolation", "tx_isolation"})
_ACCESS_MODE_VARIABLES = frozenset({"transaction_read_only", "tx_read_only"})
_SERVER_SETTING = (
    "SET GLOBAL (or PERSIST) sets the MySQL server's default for new sessions; Aurora DSQL "
    "has no server-wide settings. "
)
_ONLY_REPEATABLE_READ = (
    "Aurora DSQL runs every transaction at REPEATABLE READ and refuses any other level "
    "(0A000): a transaction reads the data as of its start, and one that writes a row another "
    "transaction changed and committed first fails at COMMIT with 40001."
)
# What to do instead of a MySQL session setting left as written: by its variable's name, in
# lower case, or (in upper case) by family.
_SESSION_SETTING_ADVICE: dict[str, str] = {
    "sql_mode": (
        "Leave it out: Aurora DSQL has no SQL modes. It always refuses a value out of its "
        "column's range or too long for it, and zero dates, as MySQL's strict mode does, and "
        "enforces ONLY_FULL_GROUP_BY; its \"...\" quotes a name and || joins strings, as "
        "ANSI_QUOTES and PIPES_AS_CONCAT do. The Query Converter reads pasted SQL as MySQL's "
        "default mode does: convert a statement written for ANSI_QUOTES or PIPES_AS_CONCAT "
        "with `name` and CONCAT() instead."
    ),
    "autocommit": (
        "Leave it out. Aurora DSQL commits each statement run outside BEGIN ... COMMIT on its "
        "own, as autocommit = 1 does, and has no autocommit = 0 mode: where the application "
        "turns it off, open each transaction with BEGIN, or turn autocommit off in the driver, "
        "which sends the BEGIN (JDBC setAutoCommit(false), psycopg's autocommit = False)."
    ),
    "foreign_key_checks": (
        "Leave it out: Aurora DSQL checks every foreign key on each write and cannot turn that "
        "off for a session (it refuses session_replication_role, 0A000). Where the statement "
        "turned checks off, create a referenced table before the tables that reference it, "
        "drop the referencing tables first, and write parent rows before their children; for a "
        "bulk load, add the foreign keys after it (ALTER TABLE ... ADD CONSTRAINT ... NOT VALID, "
        "then ALTER TABLE ASYNC ... VALIDATE CONSTRAINT), as this tool's Full Load does."
    ),
    "unique_checks": (
        "Leave it out: Aurora DSQL checks every unique key on each write (a duplicate fails the "
        "statement, 23505) and cannot turn that off."
    ),
    "sql_safe_updates": (
        "Leave it out: Aurora DSQL has no such guard, and runs an UPDATE or DELETE whatever its "
        "WHERE, or with none."
    ),
    "completion_type": (
        "Leave it out: Aurora DSQL's COMMIT and ROLLBACK only end the transaction. Where it is "
        "CHAIN (1), write BEGIN after each COMMIT and ROLLBACK; where it is RELEASE (2), close "
        "the connection after each."
    ),
    "password": (
        "SET PASSWORD changes a MySQL account's password, and Aurora DSQL has none -- a "
        "connection authenticates with an IAM authentication token: leave it out."
    ),
    # character_set_* / collation_*
    "CHARSET": (
        "Aurora DSQL's one setting for the client's character set is client_encoding: for a "
        "client that sends MySQL's utf8mb4, run SET client_encoding = 'UTF8'; leave out the "
        "collation, Aurora DSQL compares text by its C collation."
    ),
    # SET NAMES / CHARACTER SET with a character set other than UTF-8, or DEFAULT
    "NAMES": (
        "Aurora DSQL stores text as UTF-8 and takes PostgreSQL's encoding names, not MySQL's: "
        "have the client send UTF-8 and run SET client_encoding = 'UTF8'."
    ),
    "READ COMMITTED": (
        f"{_ONLY_REPEATABLE_READ} Where the application relied on seeing rows others commit "
        "meanwhile, read them in a new transaction; retry a transaction that fails with 40001. "
        "Leave it out."
    ),
    "SERIALIZABLE": (
        f"{_ONLY_REPEATABLE_READ} At REPEATABLE READ it checks at COMMIT only the rows a "
        "transaction wrote or selected FOR UPDATE, so two transactions that each read what the "
        "other writes can both commit: select those rows FOR UPDATE to have them checked. Leave "
        "it out."
    ),
    # REPEATABLE READ set server-wide or with an access mode, or a level the SET does not name
    "REPEATABLE READ": "Leave it out: every Aurora DSQL transaction is REPEATABLE READ.",
    "ACCESS MODE": (
        "Leave it out: a read-only transaction only refuses writes, so the statements run the "
        "same without it."
    ),
    # A PostgreSQL source's BEGIN / SET ... TRANSACTION [NOT] DEFERRABLE
    "DEFERRABLE": (
        "Leave it out: it has an effect only on a SERIALIZABLE READ ONLY transaction, and every "
        "Aurora DSQL transaction is REPEATABLE READ."
    ),
    # SET ROLE / SET DEFAULT ROLE (a statement sqlglot keeps as a command)
    "ROLE": (
        "It turns on a MySQL account's roles, and Aurora DSQL has none of MySQL's accounts or "
        "roles: a connection's database role is the one its IAM authentication token is for. "
        "Leave it out, and grant that role what the statements need."
    ),
    "RESOURCE GROUP": (
        "It runs the session's threads in a MySQL resource group, and Aurora DSQL has none: it "
        "sizes its own compute. Leave it out."
    ),
    # A parameter Aurora DSQL takes, set to an expression or a variable
    "EXPRESSION": (
        "Aurora DSQL's SET takes a plain value (a string, a number or a word), not an "
        "expression or a variable: write the value itself."
    ),
}
# PostgreSQL parameters Aurora DSQL does not let a session set (0A000, live), and what to do
# instead (default_transaction_isolation's by the level, see :func:`_isolation_advice`).
_DSQL_REFUSED_PARAMETERS: dict[str, str] = {
    "statement_timeout": "Leave it out.",
    "default_transaction_isolation": "",
    "session_replication_role": (
        "Leave it out: Aurora DSQL checks every foreign key and fires every enabled trigger on "
        "each write, whatever the session sets. Write parent rows before their children, and "
        "turn off a trigger that must not fire with ALTER TABLE ... DISABLE TRIGGER, which "
        "holds for every session."
    ),
}


def _isolation_advice(level: str) -> str:
    """What to do instead of setting the isolation ``level`` ('' for one the SET does not
    name: DEFAULT, a variable)."""
    if level in ("READ COMMITTED", "READ UNCOMMITTED"):
        return _SESSION_SETTING_ADVICE["READ COMMITTED"]
    return _SESSION_SETTING_ADVICE["SERIALIZABLE" if level == "SERIALIZABLE" else "REPEATABLE READ"]


def _isolation_level(value: Optional[exp.Expression]) -> str:
    """The level ``transaction_isolation = value`` names ('REPEATABLE-READ' is REPEATABLE
    READ), or '' for a value that is not a string."""
    if isinstance(value, exp.Literal) and value.is_string:
        return " ".join(value.name.replace("-", " ").upper().split())
    return ""


# The parameters Aurora DSQL lets a session SET (its documentation's list, live): it refuses
# any other (0A000 "setting configuration parameter ... not supported"), with SET LOCAL and
# set_config() too. SET <another> TO DEFAULT it ran for work_mem (nothing to change) and refused
# for session_replication_role (42501). It takes a custom dotted name (myapp.tenant), under
# dsql. only this one (any other is 42602), and role only with SET LOCAL, in a transaction.
_DSQL_SETTABLE_PARAMETERS = _DSQL_SESSION_PARAMETERS | frozenset(
    {
        "enable_bitmapscan",
        "enable_hashjoin",
        "enable_indexonlyscan",
        "enable_indexscan",
        "enable_material",
        "enable_mergejoin",
        "enable_nestloop",
        "enable_seqscan",
        "dsql.enable_batched_nestloop",
    }
)
_DSQL_SETTABLE_LISTED = (
    "Aurora DSQL lets a session set only search_path, TimeZone, client_encoding, "
    "application_name, DateStyle, IntervalStyle, extra_float_digits, the planner's enable_* "
    "settings and a custom name of its own (myapp.x): leave it out."
)
_PG_ROLE_NOTE = (
    "{} is left as written, and fails on Aurora DSQL, which takes a role only as SET LOCAL ROLE "
    "inside a transaction (0A000): write SET LOCAL ROLE after each BEGIN, or connect as that "
    "role with its IAM authentication token."
)
_PG_AUTHORIZATION_NOTE = (
    "{} is left as written, and fails on Aurora DSQL (0A000): a session cannot change its user "
    "there. Connect as that role with its IAM authentication token instead."
)
# A list value of a SET sqlglot keeps as a command (SET name = a, b / SET name TO a, b).
_PG_LISTED_SET = re.compile(
    r'\s*(?:(?:LOCAL|SESSION)\s+)?("[^"]+"|[A-Za-z_][\w$.]*)\s*(?:=|TO\s)', re.I
)


def _transaction_modes(text: str) -> "list[str]":
    """PostgreSQL's transaction modes in ``text`` (ISOLATION LEVEL ..., READ ONLY / READ
    WRITE, [NOT] DEFERRABLE), in upper case, one per mode: commas between them are optional
    there."""
    words = text.upper().replace(",", " ").split()
    modes: list[str] = []
    while words:
        size = 1
        if words[:2] == ["ISOLATION", "LEVEL"]:
            size = 4 if words[2:3] in (["READ"], ["REPEATABLE"]) else 3
        elif words[:1] in (["READ"], ["NOT"]):
            size = 2
        modes.append(" ".join(words[:size]))
        words = words[size:]
    return modes


def _refused_mode_advice(mode: str) -> Optional[str]:
    """What to do instead of the transaction ``mode`` that Aurora DSQL refuses in BEGIN and SET
    SESSION CHARACTERISTICS (live: an isolation level other than REPEATABLE READ, [NOT]
    DEFERRABLE), or None for one it runs."""
    if mode.endswith("DEFERRABLE"):
        return _SESSION_SETTING_ADVICE["DEFERRABLE"]
    level = mode.removeprefix("ISOLATION LEVEL ")
    if level != mode and level != "REPEATABLE READ":
        return _isolation_advice(level)
    return None


def _postgres_session_settings(tree: exp.Expression) -> "list[QueryWarning]":
    """MANUAL notes (CODE_SESSION_SETTING) on a PostgreSQL source's SET or BEGIN that Aurora
    DSQL refuses (live), each left as written, with what to do instead: a SET of a parameter
    outside ``_DSQL_SETTABLE_PARAMETERS`` (a custom dotted name is taken), every SET
    TRANSACTION, an isolation level other than REPEATABLE READ or [NOT] DEFERRABLE in BEGIN or
    SET SESSION CHARACTERISTICS, SET ROLE but SET LOCAL ROLE, SET SESSION AUTHORIZATION and SET
    XML OPTION (xmloption; SET TIME ZONE, NAMES and SCHEMA set parameters Aurora DSQL takes);
    and set_config() of such a parameter, named as a string. sqlglot keeps a SET whose value
    is a list (SET search_path TO a, b) as a command, read here by its text when it is a
    statement (another statement's SET clause, ALTER TABLE ... SET (...), is no session
    setting). A SET in a CREATE FUNCTION's or PROCEDURE's header, which holds during each call,
    is judged as a session's. Aurora DSQL runs RESET, which is not flagged."""
    notes: list[str] = []

    def transaction(modes: "list[str]") -> None:
        # Refused whatever it sets: a note per mode, as for a MySQL source.
        head = (
            f"SET TRANSACTION {', '.join(modes)} is left as written, and fails on Aurora DSQL: "
            "it refuses every SET TRANSACTION (0A000). "
        )
        for mode in modes:
            if mode.startswith("READ "):
                notes.append(head + _SESSION_SETTING_ADVICE["ACCESS MODE"])
            elif mode == "ISOLATION LEVEL REPEATABLE READ":
                notes.append(head + _SESSION_SETTING_ADVICE["REPEATABLE READ"])
            else:
                notes.append(head + (_refused_mode_advice(mode) or "Leave it out."))

    def parameter(
        name: str, scope: str, value: Optional[exp.Expression], call: bool = False, written: str = ""
    ) -> None:
        # call: set_config(name, ...), which the note names; written: the SET's own form of
        # the name (SET XML OPTION).
        statement = f"set_config('{name}', ...)" if call else f"SET {written or name}"
        if name == "role":
            if scope != "LOCAL":
                notes.append(_PG_ROLE_NOTE.format(statement if call else "SET ROLE"))
            return
        if name == "session_authorization":
            notes.append(
                _PG_AUTHORIZATION_NOTE.format(statement if call else "SET SESSION AUTHORIZATION")
            )
            return
        if name in _DSQL_SETTABLE_PARAMETERS or ("." in name and not name.startswith("dsql.")):
            return
        if name in ("default_transaction_isolation", "transaction_isolation"):
            advice = _isolation_advice(_isolation_level(value))
        elif name in ("default_transaction_read_only", "transaction_read_only"):
            advice = _SESSION_SETTING_ADVICE["ACCESS MODE"]
        else:
            advice = _DSQL_REFUSED_PARAMETERS.get(name) or _DSQL_SETTABLE_LISTED
        default = isinstance(value, exp.Var) and value.name.upper() == "DEFAULT"
        if name.startswith("dsql."):
            why = f": Aurora DSQL has no {name} parameter (42602)"
        elif default and name == "session_replication_role":
            statement = f"SET {name} = DEFAULT"
            why = ", and fails on Aurora DSQL (42501 permission denied)"
        elif default:
            # Live: SET work_mem TO DEFAULT ran, with nothing to change.
            statement = f"SET {name} = DEFAULT"
            why = f": Aurora DSQL does not let a session change {name}, so it is not needed"
        else:
            why = f": Aurora DSQL does not let a session set {name} (0A000)"
        notes.append(f"{statement} is left as written{why}. {advice}")

    for statement in tree.find_all(exp.Set):
        for item in statement.expressions:
            if not isinstance(item, exp.SetItem):
                continue
            if item.text("kind").upper() == "TRANSACTION":
                transaction(_transaction_modes(", ".join(part.name for part in item.expressions)))
                continue
            assignment = item.this
            variable = assignment.this if isinstance(assignment, exp.EQ) else None
            if isinstance(variable, exp.Column):
                name = ".".join(part.name for part in variable.parts).lower()
                parameter(name, item.text("kind").upper(), assignment.expression)
    for call in tree.find_all(exp.Anonymous):
        # set_config(name, value, is_local), its name a string: as SET [LOCAL] name = value.
        named, value, local = (call.expressions + [None, None, None])[:3]
        if (
            (call.name or "").lower() == "set_config"
            and isinstance(named, exp.Literal)
            and named.is_string
        ):
            scope = "LOCAL" if isinstance(local, exp.Boolean) and local.this else ""
            parameter(named.name.lower(), scope, value, call=True)
    for command in tree.find_all(exp.Command):
        # A function's or procedure's header: SET name = value, for each call.
        if command.name.upper() != "CREATE":
            continue
        tokens = _tokenized(f"CREATE {command.text('expression')}", _PostgresQueryDialect)
        at = _stored_program_at(_keywords(tokens))
        if at is None or tokens[at].text.upper() not in ("FUNCTION", "PROCEDURE"):
            continue
        for name, token in _routine_header(tokens, at).settings:
            value = None
            if token is not None:
                quoted = token.token_type is TokenType.STRING
                value = exp.Literal.string(token.text) if quoted else exp.var(token.text)
            parameter(name, "", value)
    statements = tree.expressions if isinstance(tree, exp.Block) else [tree]
    for command in statements:
        if isinstance(command, exp.Command) and command.name.upper() == "DISCARD":
            notes.append(
                f"DISCARD {command.text('expression').strip().upper()} is left as written. The "
                "converter does not know that Aurora DSQL runs it: try it there first. RESET ALL, "
                "which Aurora DSQL runs, puts the session's settings back."
            )
            continue
        if not isinstance(command, exp.Command) or command.name.upper() != "SET":
            continue
        text = command.text("expression")
        words = text.upper().split()
        scope = ""
        if words[:1] == ["LOCAL"] or (
            words[:1] == ["SESSION"] and words[1:2] not in (["AUTHORIZATION"], ["CHARACTERISTICS"])
        ):
            scope, words = words[0], words[1:]
        if words[:2] == ["SESSION", "AUTHORIZATION"]:
            notes.append(_PG_AUTHORIZATION_NOTE.format("SET SESSION AUTHORIZATION"))
        elif words[:4] == ["SESSION", "CHARACTERISTICS", "AS", "TRANSACTION"]:
            modes = _transaction_modes(" ".join(words[4:]))
            head = (
                f"SET SESSION CHARACTERISTICS AS TRANSACTION {', '.join(modes)} is left as "
                "written, and fails on Aurora DSQL (0A000). "
            )
            notes.extend(head + found for found in map(_refused_mode_advice, modes) if found)
        elif words[:1] == ["TRANSACTION"]:
            transaction(_transaction_modes(" ".join(words[1:])))
        elif words[:1] == ["ROLE"]:
            parameter("role", scope, None)
        elif words[:2] == ["XML", "OPTION"]:
            parameter("xmloption", scope, None, written="XML OPTION")
        else:
            named = _PG_LISTED_SET.match(text)
            if named is not None:
                parameter(named.group(1).strip('"').lower(), scope, None)
    for begin in tree.find_all(exp.Transaction):
        modes = _transaction_modes(", ".join(str(mode) for mode in begin.args.get("modes") or []))
        refused_modes = {
            mode: advice for mode in modes if (advice := _refused_mode_advice(mode))
        }
        head = (
            f"BEGIN {', '.join(modes)} is left as written, and fails on Aurora DSQL (0A000): "
            f"write BEGIN without {', '.join(refused_modes)}. "
        )
        notes.extend(head + advice for advice in refused_modes.values())
    return [
        QueryWarning(code=CODE_SESSION_SETTING, classification=Classification.MANUAL, message=note)
        for note in dict.fromkeys(notes)
    ]


def _plain_set_value(value: Optional[exp.Expression]) -> bool:
    """PostgreSQL's SET reads ``value`` as a value -- a literal, a word (ON, DEFAULT), TRUE /
    FALSE, a signed number -- not an expression or a variable, a syntax error there."""
    if isinstance(value, exp.Neg):
        value = value.this
    return isinstance(value, (exp.Literal, exp.Var, exp.Boolean))


def _parameter_set(variable: exp.Expression, value: Optional[exp.Expression]) -> Optional[str]:
    """The SET of the Aurora DSQL parameter ``variable`` names (one of
    ``_DSQL_SESSION_PARAMETERS``) to ``value`` that Aurora DSQL runs for the session, or None:
    a value its SET does not read (an expression, a variable), or a client_encoding other than
    UTF-8 -- MySQL's UTF-8 names (utf8mb4, ...) written 'UTF8', as SET NAMES is, since Aurora
    DSQL refuses them (22023)."""
    if not _plain_set_value(value):
        return None
    if variable.name.lower() == "client_encoding":
        if value.name.lower() in _MYSQL_UTF8:
            return " ".join(_CLIENT_ENCODING_UTF8)
        return None
    return f"SET {variable.name} = {value.sql(dialect=_POSTGRES)}"


def _collate_note(collation: str, charset: str) -> str:
    """Why ``SET NAMES charset COLLATE collation``, written ``SET client_encoding = 'UTF8'``
    (or the statement a SET of several is told to run), has no COLLATE: Aurora DSQL has one
    collation. ``COLLATE DEFAULT`` is the character set's default collation."""
    named = (
        f"{charset.lower()}'s default collation" if collation.upper() == "DEFAULT" else collation
    )
    return (
        f"{' '.join(_CLIENT_ENCODING_UTF8)} has no COLLATE {collation}: Aurora DSQL compares and "
        f"sorts text by its C collation, by code point, so strings {named} finds equal (as a "
        "case-insensitive collation finds 'a' and 'A') may differ there. Evaluation's "
        "CI_COLLATION finding lists the columns this changes."
    )


def _command_setting_note(command: exp.Command) -> Optional[str]:
    """The note for a MySQL SET sqlglot keeps as a command that Aurora DSQL has no form for --
    ``SET PASSWORD FOR``, ``SET ROLE``, ``SET DEFAULT ROLE``, ``SET RESOURCE GROUP`` -- or
    None. The note never repeats the statement: a password is in it."""
    if command.name.upper() != "SET":
        return None
    words = command.text("expression").upper().split()
    if words[:1] == ["PASSWORD"]:
        return (
            "SET PASSWORD is left as written, and fails on Aurora DSQL. "
            + _SESSION_SETTING_ADVICE["password"]
        )
    for family in ("ROLE", "DEFAULT ROLE", "RESOURCE GROUP"):
        if words[: len(family.split())] == family.split():
            advice = _SESSION_SETTING_ADVICE[family if family == "RESOURCE GROUP" else "ROLE"]
            return f"SET {family} is left as written. {advice}"
    return None


def _rewrite_session_settings(
    tree: exp.Expression,
) -> "tuple[exp.Expression, list[QueryWarning]]":
    """MySQL's session SETs written as Aurora DSQL runs them, or flagged. ``SET NAMES`` / ``SET
    CHARACTER SET`` with UTF-8 (``utf8mb4``, ``utf8mb3``, ``utf8``) is written ``SET
    client_encoding = 'UTF8'`` -- a COLLATE other than a ``_bin`` one left out with an
    Automatic note -- and ``SET [SESSION] TRANSACTION ISOLATION LEVEL REPEATABLE READ``
    (``transaction_isolation = 'REPEATABLE-READ'``) ``SET SESSION CHARACTERISTICS AS
    TRANSACTION ISOLATION LEVEL REPEATABLE READ``: Aurora DSQL refuses every SET TRANSACTION
    (0A000) and runs every transaction at REPEATABLE READ. A PostgreSQL parameter Aurora DSQL
    takes (search_path, application_name, ...) set to a plain value is written as it is
    (client_encoding to MySQL's UTF-8 'UTF8', see :func:`_parameter_set`); the COLLATE note
    is CODE_COLLATION_LEFT_OUT's.

    Every other system variable -- sql_mode, autocommit, foreign_key_checks, another character
    set or isolation level, an access mode, SET GLOBAL / PERSIST, a parameter Aurora DSQL
    refuses or set to an expression, one Aurora DSQL has no parameter for -- is left as written
    with a MANUAL note (CODE_SESSION_SETTING) on what to do instead: the statement is never
    dropped. So is a SET of several in a routine's body (elsewhere, after a body too,
    :func:`_split_settings` has made one SET per setting: Aurora DSQL's SET takes one), with
    the statement to run for each it runs, and a SET sqlglot keeps as a command that Aurora
    DSQL has no form for (SET PASSWORD FOR, SET ROLE, SET RESOURCE GROUP). A user variable
    (@x) is USER_VARIABLE's, a time_zone :func:`_rewrite_time_zone`'s (which runs first, and
    leaves a variable), a qualified name (a trigger body's NEW.a) no system variable, and an
    unknown name a routine body sets (:func:`_in_stored_program`: not one after its END) most
    likely the routine's variable: each left as before. Each system variable is made a
    variable (:func:`_as_variable`), so no later check reads it as a column."""
    notes: list[tuple[str, Classification, str]] = []
    # Names Aurora DSQL has no parameter for, by whether they are set server-wide: what each
    # is shown as, whether Aurora DSQL refuses the SET for the name (42704) rather than as a
    # syntax error, and whether it is unqualified -- a routine's variable, maybe -- not @@x.
    unknown: dict[bool, list[tuple[str, bool, bool]]] = {False: [], True: []}

    def note(
        text: str,
        classification: Classification = Classification.MANUAL,
        code: str = CODE_SESSION_SETTING,
    ) -> None:
        notes.append((text, classification, code))

    for command in tree.find_all(exp.Command):
        command_note = _command_setting_note(command)
        if command_note is not None:
            note(command_note)

    for statement in list(tree.find_all(exp.Set)):
        single = len(statement.expressions) == 1
        # In a routine's body (CREATE PROCEDURE ... BEGIN ... END), not after it.
        routine = _in_stored_program(statement)
        shown = {id(item): _set_item_name(item) for item in statement.expressions}
        # The items Aurora DSQL runs: the statement to run for each, and the command a SET of
        # it alone is written as (None: as it is).
        runs: list[tuple[exp.SetItem, str, Optional[tuple[str, str]]]] = []
        # After the statement's own notes: the statement to run has no COLLATE.
        collations: list[str] = []
        for item, server in _set_items_with_scope(statement):
            prefix = _SERVER_SETTING if server else ""
            kind = item.text("kind").upper()
            # How MySQL writes a NAMES / CHARACTER SET / TRANSACTION item, as a statement.
            written = f"SET {item.sql(dialect=MYSQL_EXPRESSION_DIALECT)}"
            if kind in ("NAMES", "CHARACTER SET"):
                charset, collate = item.this, item.args.get("collate")
                # A word, a string or a backquoted name (SET NAMES `utf8mb4`): one to MySQL.
                if (
                    kind == "NAMES"
                    and isinstance(charset, exp.Var)
                    and charset.name.upper() == "DEFAULT"
                    and collate is None
                ):
                    # Aurora DSQL runs it (live): PostgreSQL's SET ... TO DEFAULT resets
                    # client_encoding to the session's starting value.
                    note(
                        f"{written} is left as written: Aurora DSQL runs it, but there it resets "
                        "client_encoding to the value the session started with, not to the "
                        "server's character_set_server as MySQL does. "
                        f"{_SESSION_SETTING_ADVICE['NAMES']}"
                    )
                    continue
                if not (
                    isinstance(charset, (exp.Var, exp.Literal, exp.Identifier))
                    and charset.name.lower() in _MYSQL_UTF8
                ):
                    note(
                        f"{written} is left as written: it does not run on Aurora DSQL as on "
                        f"MySQL. {_SESSION_SETTING_ADVICE['NAMES']}"
                    )
                    continue
                runs.append((item, " ".join(_CLIENT_ENCODING_UTF8), _CLIENT_ENCODING_UTF8))
                if collate is not None and not collate.name.lower().endswith("_bin"):
                    collations.append(_collate_note(collate.name, charset.name))
                continue
            if kind == "TRANSACTION":
                characteristics = [part.name.upper() for part in item.expressions]
                if not server and characteristics == ["ISOLATION LEVEL REPEATABLE READ"]:
                    runs.append(
                        (item, " ".join(_SESSION_REPEATABLE_READ), _SESSION_REPEATABLE_READ)
                    )
                    continue
                head = f"{prefix}{written} is left as written, and fails on Aurora DSQL. "
                levels = [
                    part.removeprefix("ISOLATION LEVEL ")
                    for part in characteristics
                    if part.startswith("ISOLATION LEVEL ")
                ]
                access = any(part.startswith("READ ") for part in characteristics)
                for level in levels or ([] if access else [""]):
                    # REPEATABLE READ with an access mode: the access mode's note says it all.
                    if level != "REPEATABLE READ" or server or not access:
                        note(head + _isolation_advice(level))
                if access:
                    note(head + _SESSION_SETTING_ADVICE["ACCESS MODE"])
                continue
            assignment = item.this
            variable = assignment.this if isinstance(assignment, exp.EQ) else None
            if not (
                isinstance(variable, exp.SessionParameter)
                or (isinstance(variable, exp.Column) and not variable.table)
            ) or _is_time_zone_variable(variable):
                continue
            name = variable.name.lower()
            plain = isinstance(variable, exp.Column)
            known = (
                name in _DSQL_SESSION_PARAMETERS
                or name in _DSQL_REFUSED_PARAMETERS
                or name in _ISOLATION_VARIABLES
                or name in _ACCESS_MODE_VARIABLES
                or name in _SESSION_SETTING_ADVICE
                or name.startswith(("character_set_", "collation_"))
            )
            if routine and plain and not server and not known:
                # Most likely a variable the routine DECLAREs: left as before.
                continue
            # PostgreSQL's grammar reads it as SET name = value, so Aurora DSQL refuses it for
            # the name (42704); @@x, SET GLOBAL x, a list or an expression is a syntax error.
            exact = (
                single
                and plain
                and kind in ("", *_SESSION_SCOPES)
                and _plain_set_value(assignment.expression)
            )
            _as_variable(item)
            variable_shown = shown[id(item)]
            if name in _DSQL_SESSION_PARAMETERS:
                value = assignment.expression
                to_run = _parameter_set(variable, value)
                if plain and not server and to_run is not None:
                    if name == "client_encoding":
                        runs.append((item, to_run, _CLIENT_ENCODING_UTF8))
                        continue
                    run = item.copy()
                    if kind == "LOCAL":
                        # MySQL's LOCAL is the session's; PostgreSQL's lasts for the transaction.
                        run.set("kind", "SESSION")
                        if single:
                            item.set("kind", "SESSION")
                    runs.append((item, f"SET {run.sql(dialect=_POSTGRES)}", None))
                    continue
                # Why Aurora DSQL does not run the value as written.
                problem = (
                    _SESSION_SETTING_ADVICE["EXPRESSION"]
                    if not _plain_set_value(value)
                    else _SESSION_SETTING_ADVICE["NAMES"]
                )
                if server:
                    # The parameter is Aurora DSQL's; the server-wide scope is the problem.
                    note(
                        f"{_SERVER_SETTING}Set {name} in each session instead"
                        + (f", with {to_run}." if to_run else f". {problem}")
                    )
                elif not plain:
                    note(
                        f"{variable_shown} is left as written, and fails on Aurora DSQL: its SET "
                        "names the parameter alone, without MySQL's @@. "
                        + (f"Run {to_run} instead." if to_run else problem)
                    )
                elif not _plain_set_value(value):
                    note(
                        f"{variable_shown} is left as written, and fails on Aurora DSQL. {problem}"
                    )
                else:
                    note(f"{written} is left as written. {problem}")
                continue
            if name in _ISOLATION_VARIABLES or name in _ACCESS_MODE_VARIABLES:
                level = _isolation_level(assignment.expression)
                if name in _ISOLATION_VARIABLES and level == "REPEATABLE READ" and not server:
                    runs.append(
                        (item, " ".join(_SESSION_REPEATABLE_READ), _SESSION_REPEATABLE_READ)
                    )
                    continue
                note(
                    f"{prefix}{variable_shown} is left as written, and fails on Aurora DSQL. "
                    + (
                        _isolation_advice(level)
                        if name in _ISOLATION_VARIABLES
                        else _SESSION_SETTING_ADVICE["ACCESS MODE"]
                    )
                )
                continue
            if name in _DSQL_REFUSED_PARAMETERS:
                # A PostgreSQL parameter: Aurora DSQL refuses it for any value.
                note(
                    f"{prefix}{variable_shown} is left as written: Aurora DSQL does not let a "
                    f"session set {name}{' (0A000)' if exact else ''}. "
                    + (
                        _DSQL_REFUSED_PARAMETERS[name]
                        or _isolation_advice(_isolation_level(assignment.expression))
                    )
                )
                continue
            advice = _SESSION_SETTING_ADVICE.get(
                "CHARSET" if name.startswith(("character_set_", "collation_")) else name
            )
            if advice is None:
                unknown[server].append((variable_shown, exact, plain))
                continue
            note(
                f"{prefix}{variable_shown} is left as written: Aurora DSQL has no {name} setting, "
                f"so the statement fails there{' (42704)' if exact else ''}. {advice}"
            )
        for item, statement_to_run, command in runs:
            if single and command is not None:
                tree = _replace_statement(
                    tree,
                    statement,
                    exp.Command(this=command[0], expression=exp.Literal.string(command[1])),
                )
            elif not single:
                others = ", ".join(
                    dict.fromkeys(
                        shown[id(other)] for other in statement.expressions if other is not item
                    )
                )
                note(
                    f"This SET also sets {others}. Aurora DSQL's SET takes one setting per "
                    f"statement: run {statement_to_run} as a statement of its own. The "
                    "statement is left as written."
                )
        for collation in collations:
            note(collation, Classification.AUTO, CODE_COLLATION_LEFT_OUT)
    for server, entries in unknown.items():
        if entries:
            note(_unknown_variables_note(entries, server))
    warnings = [
        QueryWarning(code=code, classification=classification, message=message)
        for message, classification, code in dict.fromkeys(notes)
    ]
    return tree, warnings


def _unknown_variables_note(entries: "list[tuple[str, bool, bool]]", server: bool) -> str:
    """The one note for the names a statement sets that Aurora DSQL has no parameter for --
    ``entries`` as :func:`_rewrite_session_settings` gathers them -- set server-wide or not. An
    unqualified one set for the session may be a stored routine's variable (SET v = v + 1,
    pasted from a routine's body), so the note says what to do for either."""
    names = list(dict.fromkeys(entry_shown for entry_shown, _exact, _plain in entries))
    listed = f"{', '.join(names[:5])}{' ...' if len(names) > 5 else ''}"
    one = len(names) == 1
    fails = "fails there" + (" (42704). " if all(exact for _s, exact, _p in entries) else ". ")
    leave = (
        "leave it out, or set the Aurora DSQL parameter that does the same, if there is one"
        if one
        else "leave them out, or set the Aurora DSQL parameters that do the same, if there are "
        "any"
    )
    if server or not any(plain for _s, _e, plain in entries):
        # SET GLOBAL x, @@x: MySQL system variables.
        return (
            (_SERVER_SETTING if server else "")
            + f"{listed} "
            + ("is a MySQL system variable" if one else "are MySQL system variables")
            + f" Aurora DSQL has no parameter for: the SET is left as written and {fails}"
            + leave[0].upper()
            + leave[1:]
            + "."
        )
    return (
        f"{listed} "
        + ("is not an Aurora DSQL parameter" if one else "are not Aurora DSQL parameters")
        + f": the SET is left as written and {fails}"
        + (
            f"If it is a MySQL system variable, {leave}; if it is a variable a stored routine "
            f"DECLAREs, assign it in the routine's PL/pgSQL body instead ({names[0]} := ...)."
            if one
            else f"If they are MySQL system variables, {leave}; if they are variables a stored "
            "routine DECLAREs, assign them in the routine's PL/pgSQL body instead (name := ...)."
        )
    )


def _user_variable_warning(tree: exp.Expression) -> "Optional[QueryWarning]":
    """MANUAL for MySQL's user variables (@rn, @rn := @rn + 1, SET @x = 1), which Aurora DSQL
    has no form for -- each written back as MySQL spells it (PostgreSQL's rendering, $rn, is
    neither engine's)."""
    names: list[str] = []
    for parameter in list(tree.find_all(exp.Parameter)):
        written = parameter.sql(dialect=MYSQL_EXPRESSION_DIALECT)
        if written not in names:
            names.append(written)
        parameter.replace(exp.var(written))
    if not names:
        return None
    shown = ", ".join(names[:5]) + (" ..." if len(names) > 5 else "")
    one = len(names) == 1
    return QueryWarning(
        code=CODE_USER_VARIABLE,
        classification=Classification.MANUAL,
        message=(
            f"{shown} {'is a MySQL user variable' if one else 'are MySQL user variables'}, and "
            f"Aurora DSQL has none: {'it is' if one else 'they are'} left as written, and the "
            "statement fails there. Number rows with ROW_NUMBER() OVER (ORDER BY ...) instead of "
            "a counter (@rn := @rn + 1 over an ordered scan; PARTITION BY for one count per "
            "group); compute any other value in a CTE, or pass it in as a bound parameter."
        ),
    )


def _explain_warning(tree: exp.Expression) -> "Optional[QueryWarning]":
    """MANUAL for MySQL's EXPLAIN / DESCRIBE (of a statement or a table), which the
    conversion writes DESCRIBE ...: Aurora DSQL has no such statement, so it fails there."""
    statements = tree.expressions if isinstance(tree, exp.Block) else [tree]
    if not any(isinstance(statement, exp.Describe) for statement in statements):
        return None
    return QueryWarning(
        code=CODE_EXPLAIN_STATEMENT,
        classification=Classification.MANUAL,
        message=(
            "EXPLAIN / DESCRIBE is written DESCRIBE ..., which Aurora DSQL has no statement for: "
            "its own is EXPLAIN [ANALYZE] <statement>, and shows its own plan. Convert the "
            "statement without the EXPLAIN and use Test on target for Aurora DSQL's plan; a "
            "table's columns are in information_schema.columns there."
        ),
    )


def _reserved_name_warning(names: "dict[str, list[str]]") -> "Optional[QueryWarning]":
    """MANUAL for the names PostgreSQL reserves that the statement writes with upper-case
    letters and the inventory did not spell (``names``: each as written, and as
    :func:`_quote_postgres_reserved_names` writes it, quoted): the spelling is a guess."""
    if not names:
        return None
    listed = ", ".join(
        "{} (written {})".format(name, " and ".join(f'"{form}"' for form in forms))
        for name, forms in list(names.items())[:5]
    )
    more, one = (" ..." if len(names) > 5 else ""), len(names) == 1
    return QueryWarning(
        code=CODE_MIXED_CASE_NAME,
        classification=Classification.MANUAL,
        message=(
            f"{listed}{more} {'is a reserved word' if one else 'are reserved words'} on Aurora "
            f"DSQL, so {'it is' if one else 'each is'} written quoted, and a quoted name matches "
            f"only its exact spelling: check that the schema spells {'it' if one else 'each'} so. "
            "Run Evaluation on the source (Step 1), and the converter writes a name of a table it "
            "lists as the schema spells it."
        ),
    )


def _named_table(ident: exp.Identifier, scopes: "_Scopes") -> Optional[exp.Table]:
    """The real table ``ident`` names -- as a table, or as the qualifier of a column over a
    table with no alias -- or ``None``: a column, an alias, a CTE, an index, a function."""
    parent = ident.parent
    if isinstance(parent, exp.Table) and ident.arg_key == "this":
        above = parent.parent
        if isinstance(above, exp.UserDefinedFunction) or (
            isinstance(above, exp.Drop)
            and str(above.args.get("kind") or "").upper() not in ("TABLE", "VIEW")
        ):
            return None
        own = not parent.args.get("db") and (
            _key(ident) in scopes.visible_ctes(parent)
            # MySQL's DELETE t FROM ..., which lists its targets by their aliases.
            or (isinstance(above, exp.Delete) and _key(ident) in scopes.aliases)
        )
        return None if own else parent
    if isinstance(parent, exp.Column) and ident.arg_key == "table":
        scope = scopes.scope_of(parent)
        item = scopes.bound(scope, _key(ident)) if scope is not None else None
        if (
            isinstance(item, exp.Table)
            and not item.alias
            and isinstance(item.this, exp.Identifier)
            and scopes.source_outputs(item) is None
        ):
            return item
        if item is None:
            # The table an INSERT writes, in its ON DUPLICATE KEY UPDATE, or a CREATE TABLE's
            # own, in a CHECK.
            holder = parent.find_ancestor(exp.Insert, exp.Create)
            target = holder.this if holder is not None else None
            target = target.this if isinstance(target, exp.Schema) else target
            if (
                isinstance(target, exp.Table)
                and isinstance(target.this, exp.Identifier)
                and _key(target.this) == _key(ident)
            ):
                return target
    return None


def _quote_postgres_reserved_names(
    tree: exp.Expression,
    table_spellings: "Optional[Callable[[exp.Table], Optional[frozenset]]]" = None,
    table_names: "Optional[Callable[[exp.Table], Optional[str]]]" = None,
    *,
    fold_tables: bool = False,
) -> "dict[str, list[str]]":
    """Each unquoted MySQL name PostgreSQL reserves (``_MYSQL_NAMES_POSTGRES_RESERVES``)
    written quoted, in place: as written, Aurora DSQL refused it (42601: SELECT end FROM t) or
    read it as the SQL function (SELECT user FROM accounts returned the role's name). It is
    written in lower case, the name Schema Conversion gives a column the source spells so --
    or, for a column ``table_spellings`` (the Evaluation inventory) spells otherwise, as it
    spells it, and for a reference to a quoted label as the label (:func:`_column_spelling`).
    A select-list column so respelled keeps the name it is written with as its label
    (SELECT user over a column User is SELECT "User" AS user): MySQL labels a column as the
    query writes it, and a client reading the result by name, or a reference to a derived
    table's output, still finds it. A label after AS (SELECT id AS user), which Aurora DSQL
    takes as written, is left so. MySQL only, and last of its passes: the checks before it
    read whether a name is quoted.

    A table's name, and a qualifier that names it, is written as the inventory spells the table
    (``table_names``); one the inventory lacks as the query writes it, since MySQL matches a
    table's name by case -- unless the server does not (``fold_tables``:
    lower_case_table_names is not 0), where it stores the name in lower case.

    Returns the names written with upper-case letters that the inventory did not spell, each
    with what it is written as, for :func:`_reserved_name_warning`."""
    found = [
        ident
        for ident in tree.find_all(exp.Identifier)
        if not ident.quoted
        and pg_fold_unquoted(ident.name) in _MYSQL_NAMES_POSTGRES_RESERVES
        and not (isinstance(ident.parent, exp.Alias) and ident.arg_key == "alias")
    ]
    if not found:
        return {}

    def columns(table: exp.Table) -> "Optional[frozenset]":
        known = table_spellings(table) if table_spellings is not None else None
        return None if known is None else frozenset(name.lower() for name in known)

    memo: dict = {}
    # The inventory's columns, lower-cased, tell which FROM item lacks a name (_Scopes.lacks).
    scopes = _Scopes(tree, columns, table_spellings)
    # Every spelling first: one name's is read through another's (a derived table's output).
    spelled = []
    guessed: "dict[str, list[str]]" = {}
    for ident in found:
        table, written = _named_table(ident, scopes), ident.name
        form = pg_fold_unquoted(written)
        if table is None:
            spelling = _column_spelling(ident, scopes, memo)
        else:
            spelling = table_names(table) if table_names is not None else None
            form = form if fold_tables else written
        if spelling is None and pg_fold_unquoted(written) != written:
            forms = guessed.setdefault(written, [])
            forms.extend([form] if form not in forms else [])
        spelled.append((ident, written, spelling, spelling or form))
    for ident, _written, _spelling, form in spelled:
        ident.set("this", form)
        ident.set("quoted", True)
    # Then the labels, once every name in a column is written (end.user: two of them).
    for ident, written, spelling, _form in spelled:
        column = ident.parent
        if (
            spelling is not None
            and spelling != written
            and isinstance(column, exp.Column)
            and ident.arg_key == "this"
            and isinstance(column.parent, exp.Select)
            and column.arg_key == "expressions"
        ):
            label = exp.to_identifier(written, quoted=pg_fold_unquoted(written) != written)
            column.replace(exp.alias_(column, label))
    return guessed


def _column_spelling(ident: exp.Identifier, scopes: "_Scopes", memo: dict) -> "Optional[str]":
    """How Aurora DSQL names the column ``ident`` names (MySQL's names have no case), when it
    can mean one spelling only: a column of a real table the Evaluation inventory lists, as
    the inventory spells it; a derived table's or CTE's output, as it puts it out; and in
    ORDER BY / GROUP BY / HAVING a select-list label, as PostgreSQL names it -- in a GROUP BY
    only when no FROM item may hold the name, as MySQL reads it there. A bare name no FROM
    item of its own query holds is read from the query around it (a correlated reference).
    Else ``None`` (a table the inventory lacks, a ``*``, a name two spellings may mean). An
    INSERT's column list, its ON CONFLICT's SET and EXCLUDED name its target's columns.
    Memoized."""
    if id(ident) in memo:
        return memo[id(ident)]
    memo[id(ident)] = None  # a CTE whose output reads itself stays unknown
    fold = pg_fold_unquoted(ident.name)
    parent = ident.parent
    items: "Optional[list]" = None
    spellings: set = set()
    if isinstance(parent, exp.Schema) and isinstance(parent.parent, exp.Insert):
        items = [parent.this] if ident.arg_key == "expressions" else None
    elif isinstance(parent, exp.Join) and ident.arg_key == "using":
        items = [item for side in scopes.operands(parent) for item in side]
    elif (
        isinstance(parent, exp.Column)
        and ident.arg_key == "this"
        and not parent.args.get("catalog")
    ):
        scope = scopes.scope_of(parent)
        qualifier = parent.args.get("table")
        db = parent.args.get("db")
        if isinstance(scope, exp.Insert):
            target = scope.this.this if isinstance(scope.this, exp.Schema) else scope.this
            if (
                qualifier is None
                or (db is None and _key(qualifier) == "excluded")
                or (
                    _key(qualifier) == _item_key(target)
                    and (db is None or _names_with_db(target, db))
                )
            ):
                items = [target]
        elif qualifier is not None:
            item = scopes.bound(scope, _key(qualifier)) if scope is not None else None
            if db is not None and not _names_with_db(item, db):
                item = None
            items = [item] if item is not None else None
        elif scope is not None:
            # What the name can mean: every FROM item, but in an ON only its join's operands.
            on = scopes.on_of(parent)
            if on is not None:
                visible = [item for side in scopes.operands(on) for item in side]
            else:
                visible = scopes.items(scope)
            # In ORDER BY / GROUP BY / HAVING a select-list label's, as PostgreSQL names it;
            # MySQL reads a GROUP BY name as a FROM item's column first.
            if scopes.in_alias_clause(parent):
                spellings = {
                    _output_spelling(label, scopes, memo)
                    for label in scopes.label_identifiers(parent)
                    if pg_fold_unquoted(label.name) == fold
                }
                if (
                    spellings
                    and _in_group_by(parent)
                    and not all(scopes.lacks(item, fold) for item in visible)
                ):
                    spellings = set()
            items = [] if spellings else scopes.reading_items(scope, visible, fold)
    for item in items or ():
        known = scopes.spelled(item)
        if known is not None:
            spellings.update(name for name in known if pg_fold_unquoted(name) == fold)
            continue
        outputs = scopes.source_outputs(item)
        if outputs is None:
            return None  # a real table the inventory lacks: it may hold the name, in any case
        labels = [
            label for label in _star_labels(item, scopes) if pg_fold_unquoted(label.name) == fold
        ]
        if not labels and isinstance(outputs, _OpenOutputs):
            return None  # its * may bring the name
        spellings.update(_output_spelling(label, scopes, memo) for label in labels)
    result = spellings.pop() if len(spellings) == 1 else None
    memo[id(ident)] = result
    return result


def _output_spelling(label: exp.Identifier, scopes: "_Scopes", memo: dict) -> str:
    """How Aurora DSQL names the output ``label`` names (a select-list label, a derived
    table's or CTE's output, a set operation's first branch's): as written when quoted; a
    column :func:`_quote_postgres_reserved_names` respells by the name it is written with,
    which it keeps as its label; else folded."""
    if label.quoted:
        return label.name
    if (
        isinstance(label.parent, exp.Column)
        and label.arg_key == "this"
        and _column_spelling(label, scopes, memo) is not None
    ):
        return label.name
    return pg_fold_unquoted(label.name)


def _names_with_db(item: Optional[exp.Expression], db: exp.Expression) -> bool:
    """``item`` is a table a ``db.table.column`` reference can name: by its own name, not an
    alias, in database ``db`` -- or in the session's, when the statement names none."""
    if not isinstance(item, exp.Table) or item.alias:
        return False
    own = item.args.get("db")
    return own is None or _key(own) == _key(db)


def _in_group_by(column: exp.Column) -> bool:
    """``column`` is in its query's GROUP BY (not its ORDER BY, HAVING or a window)."""
    node = column.parent
    while node is not None and not isinstance(
        node, (exp.Select, exp.SetOperation, exp.Order, exp.Having, exp.Window)
    ):
        if isinstance(node, exp.Group):
            return True
        node = node.parent
    return False


def table_column_names(tables: "Sequence") -> "tuple[tuple[str, tuple[str, ...]], ...]":
    """``((table, (column, ...)), ...)``: the Evaluation inventory's tables' columns as the
    source spells them -- Schema Conversion keeps each so, quoted, so they are Aurora DSQL's
    names -- where :func:`~dsql_migrator.core.mysql_view_sql.table_type_index` lower-cases them."""
    return tuple(
        (table.name, tuple(column.name for column in table.columns)) for table in tables or ()
    )


def _inventory_columns(
    column_types: "Sequence[tuple[str, Sequence]]", *, spelled: bool = False
) -> "Optional[Callable[[exp.Table], Optional[frozenset]]]":
    """A real table's columns (lower-cased) from the Evaluation inventory's column types, as
    :func:`_inventory_table` finds the table. ``spelled``: ``column_types`` lists each table's
    column names as the source spells them (:func:`table_column_names`), returned so."""
    return _inventory_table(
        column_types,
        lambda typed: frozenset(typed if spelled else (column for column, _type in typed)),
    )


def _inventory_table(
    column_types: "Sequence[tuple[str, Sequence]]", entry: "Callable[[Sequence], Any]"
) -> "Optional[Callable[[exp.Table], Any]]":
    """A real table's ``entry`` of its columns in the Evaluation inventory's ``column_types``:
    the table named as written (with its schema, else without), else in another case, when
    only one table can be meant; ``None`` when the inventory has no such table."""
    if not column_types:
        return None
    index: dict = {}

    def columns(table: exp.Table) -> Any:
        if not index:
            for name, typed in column_types:
                known = entry(typed)
                short = name.rsplit(".", 1)[-1]
                for kind, key in (("exact", name), ("folded", name.lower()), ("bare", short),
                                  ("bare folded", short.lower())):
                    index.setdefault((kind, key), []).append(known)
        db = table.args.get("db")
        name = f"{db.name}.{table.name}" if db is not None else table.name
        kinds = [("exact", name), ("folded", name.lower())]
        if db is None:
            kinds += [("bare", name), ("bare folded", name.lower())]
        for kind in kinds:
            found = index.get(kind) or []
            if found:
                return found[0] if len(found) == 1 else None
        return None

    return columns


# PostgreSQL's reserved words (pg_names): none is a name PostgreSQL takes unquoted where a
# savepoint is named, though MySQL takes several (end, user, do, only, offset) -- written
# unquoted, Aurora DSQL refuses the statement (42601).
_POSTGRES_RESERVED_WORDS = PG_RESERVED_WORDS

# The words of _POSTGRES_RESERVED_WORDS that MySQL takes as an unquoted name: those minus
# MySQL's reserved words (sqlglot's MySQL.Generator.RESERVED_KEYWORDS), plus window, lateral,
# except and intersect, which MySQL reserves only from 8.0. Not the whole list: sqlglot reads
# a MySQL keyword as a column at times (SET x = DEFAULT), and quoted it would be a name.
_MYSQL_NAMES_POSTGRES_RESERVES = frozenset(
    """
    analyse any array asymmetric authorization cast collation concurrently current_catalog
    current_role current_schema deferrable do end freeze full ilike initially isnull notnull
    offset only overlaps placing returning session_user similar some symmetric system_user
    tablesample user variadic verbose window lateral except intersect
    """.split()
)


class _SavepointStatements:
    """Parser mixin: ``SAVEPOINT name`` and ``RELEASE [SAVEPOINT] name`` read as the
    statements they are. sqlglot reads either as a column aliased by the name (``SAVEPOINT
    AS sp1``), and ``RELEASE SAVEPOINT sp1`` not at all; each is written as Aurora DSQL runs
    it, ``SAVEPOINT name`` / ``RELEASE SAVEPOINT name``. A statement that only starts with
    one of the words (a column named ``release``) is read as before. A table lock (``LOCK
    ...``, ``UNLOCK TABLES``) and a MySQL ``DECLARE ... CURSOR`` are kept as written
    (:meth:`_statement_as_written`), for the note that Aurora DSQL has neither.

    ``FOLD_SAVEPOINT_NAMES``: the source compares savepoint names regardless of case (MySQL),
    so each name -- a ``ROLLBACK TO``'s too -- is written in lower case, and a quoted
    ``Sp1`` and a later ``sp1`` stay one savepoint on Aurora DSQL. An unquoted name PostgreSQL
    reserves (MySQL's ``SAVEPOINT end``) is written quoted, in lower case: the same savepoint.

    A savepoint may be named ``savepoint``: the word is the optional keyword only when a name
    follows it, so ``RELEASE savepoint`` is ``RELEASE SAVEPOINT savepoint`` and ``ROLLBACK TO
    savepoint`` keeps its name (:meth:`_commit_or_rollback`).

    A COMMIT or ROLLBACK's ``AND [NO] CHAIN`` is kept in the statement's ``meta`` (``_CHAIN``)
    for :func:`_rewrite_transaction_chains`: sqlglot drops a ROLLBACK's.
    ``COMMIT_RELEASE_OPTION``: the source's COMMIT / ROLLBACK may end with ``[NO] RELEASE``
    (MySQL), kept as ``_RELEASE``.
    ``ABORT_IS_ROLLBACK``: ``ABORT [WORK | TRANSACTION] [AND [NO] CHAIN]`` is a ROLLBACK
    (PostgreSQL); sqlglot reads ``ABORT WORK`` as the column ``ABORT`` aliased ``WORK``.
    PostgreSQL's ``START TRANSACTION`` is a ``BEGIN``: sqlglot reads it as the column
    ``START`` aliased ``TRANSACTION`` (MySQL's tokenizer reads START as BEGIN, so a MySQL
    statement never gets here). One with a transaction mode is read as before, a parse
    error."""

    FOLD_SAVEPOINT_NAMES = False
    COMMIT_RELEASE_OPTION = False
    ABORT_IS_ROLLBACK = False

    def _name_follows(self) -> bool:
        """Whether a token other than the statement's end follows the current one (sqlglot's
        end-of-input token is falsy, not None)."""
        return bool(self._next) and self._next.token_type != TokenType.SEMICOLON

    def _at_statement_end(self) -> bool:
        """Whether the statement ends here (a ``;``, or the input's end)."""
        return not self._curr or self._curr.token_type == TokenType.SEMICOLON

    def _read_chain(self, statement: exp.Expression, start: int) -> None:
        """Keep the ``AND [NO] CHAIN`` among the tokens read from ``start`` in ``statement``'s
        meta: ``True`` for a chain. An AND with no CHAIN after it (``COMMIT AND``), which
        sqlglot reads as a chain, is refused."""
        read = self._tokens[start : self._index]
        if not any(token.token_type == TokenType.AND for token in read):
            return
        words = [token.text.upper() for token in read]
        if words[-1] != "CHAIN":
            self.raise_error("Expected AND CHAIN or AND NO CHAIN")
        statement.meta[_CHAIN] = words[-2] != "NO"

    def _parse_commit_or_rollback(self) -> "exp.Commit | exp.Rollback":
        """A COMMIT / ROLLBACK, its chain kept (:meth:`_read_chain`), and MySQL's ``[NO]
        RELEASE`` read (``COMMIT_RELEASE_OPTION``): ``RELEASE`` kept in the meta, ``NO
        RELEASE`` -- MySQL's default -- left out, either one's comments kept on the statement.
        MySQL refuses ``AND CHAIN RELEASE``, and so does this. A ``ROLLBACK TO`` a savepoint
        is read as before."""
        start = self._index
        statement = self._commit_or_rollback()
        if statement.args.get("savepoint") is not None:
            return statement
        self._read_chain(statement, start)
        if self.COMMIT_RELEASE_OPTION:
            before = self._index
            release = self._match_text_seq("RELEASE")
            if not (release or self._match_text_seq("NO", "RELEASE")):
                return statement
            if not self._at_statement_end():
                self._retreat(before)  # not the option: the rest is refused as before
                return statement
            if release:
                if statement.meta.get(_CHAIN):
                    self.raise_error(
                        "MySQL has no COMMIT / ROLLBACK with both AND CHAIN and RELEASE"
                    )
                statement.meta[_RELEASE] = True
            # The option's tokens are read after the statement was built: their comments too.
            read = self._tokens[before : self._index]
            statement.add_comments([comment for token in read for comment in token.comments or ()])
        return statement

    def _commit_or_rollback(self) -> "exp.Commit | exp.Rollback":
        """``ROLLBACK [WORK | TRANSACTION] TO savepoint`` as the rollback to the savepoint
        named ``savepoint``. sqlglot reads the word as the optional SAVEPOINT keyword whether
        or not a name follows (quoted, too), finds no name, and writes a plain ``ROLLBACK``,
        which rolls back the whole transaction."""
        if self._prev.token_type == TokenType.ROLLBACK:
            start = self._index
            self._match_texts(("TRANSACTION", "WORK"))
            if (
                self._match_text_seq("TO")
                and self._curr
                and self._curr.text.upper() == "SAVEPOINT"
                and not self._name_follows()
            ):
                return self.expression(exp.Rollback(savepoint=self._parse_id_var(any_token=True)))
            self._retreat(start)
        return super()._parse_commit_or_rollback()

    def _savepoint_name(self, name: exp.Identifier) -> exp.Identifier:
        """``name`` as Aurora DSQL is to read it (see the class)."""
        text = name.name.lower() if self.FOLD_SAVEPOINT_NAMES else name.name
        if not name.quoted and text.lower() in _POSTGRES_RESERVED_WORDS:
            return exp.to_identifier(text.lower(), quoted=True)
        return exp.to_identifier(text, quoted=name.quoted)

    def _statement_as_written(self, start: int) -> exp.Command:
        """The statement from token ``start`` to its end (a ``;``, or the input's), as
        written: a Command headed by its first word. For a statement Aurora DSQL does not
        have (:func:`_lock_statement_warnings` says so), which sqlglot would otherwise
        re-render as another one (PostgreSQL's ``LOCK t`` as the column alias ``LOCK AS t``)
        or not read at all (``LOCK TABLE t IN SHARE MODE``)."""
        while self._curr and self._curr.token_type != TokenType.SEMICOLON:
            self._advance()
        first, last = self._tokens[start], self._prev
        text = self._find_sql(first, last)
        # Up to the first word's end in the SQL (its quotes, too); a block label's colon.
        head = first.end - first.start + 1
        if self._tokens[start + 1 : start + 2] and self._tokens[start + 1].token_type is (
            TokenType.COLON
        ):
            head = self._tokens[start + 1].end - first.start + 1
        command = exp.Command(this=text[:head], expression=text[head:])
        # The comments before and after the statement: one inside it is in its text already.
        inside = self.sql[first.end + 1 : last.start]
        before, after = list(first.comments or ()), list(last.comments or ())
        if last is first:
            after = []
        while before and before[-1] in inside:
            before.pop()
        while after and after[0] in inside:
            after.pop(0)
        command.add_comments([*before, *after])
        return command

    def _lock_statement_start(self) -> bool:
        """Whether the statement here is a table lock (``LOCK [TABLE] ...``, ``UNLOCK
        TABLE[S]``) or a MySQL ``DECLARE ... CURSOR`` -- PostgreSQL's DECLARE is a command
        sqlglot keeps as written."""
        if self._curr is None:
            return False
        if self._curr.token_type == TokenType.LOCK:
            return True
        if self._curr.token_type != TokenType.VAR:
            return False
        word = self._curr.text.upper()
        rest: list[str] = []
        for token in self._tokens[self._index + 1 :]:
            if token.token_type == TokenType.SEMICOLON:
                break
            rest.append(token.text.upper())
        if word == "UNLOCK":
            return bool(rest) and rest[0] in ("TABLE", "TABLES")
        return word == "DECLARE" and "CURSOR" in rest

    def _parse_statement(self) -> "Optional[exp.Expression]":
        # Where the statement starts in the SQL (_STATEMENT_AT), a stored program body's own
        # statements too, for _mark_statement_places.
        first = self._curr
        statement = self._parse_one_statement()
        if statement is not None and first is not None:
            statement.meta[_STATEMENT_AT] = first.start
        return statement

    def _parse_one_statement(self) -> "Optional[exp.Expression]":
        start = self._index
        if self._lock_statement_start():
            return self._statement_as_written(start)
        word = self._curr.text.upper() if self._curr.token_type == TokenType.VAR else ""
        if word == "ABORT" and self.ABORT_IS_ROLLBACK:
            self._advance()
            self._match_texts(("TRANSACTION", "WORK"))
            if self._match(TokenType.AND):
                self._match_text_seq("NO")
                self._match_text_seq("CHAIN")
            if self._at_statement_end():
                rollback = exp.Rollback()
                rollback.meta[_REWRITTEN] = True
                self._read_chain(rollback, start + 1)
                read = self._tokens[start : self._index]
                rollback.add_comments(
                    [comment for token in read for comment in token.comments or ()]
                )
                return rollback
            self._retreat(start)
        if (
            word == "START"
            and self._next
            and self._next.token_type == TokenType.VAR
            and self._next.text.upper() == "TRANSACTION"
        ):
            self._advance(2)
            if self._at_statement_end():
                transaction = exp.Transaction()
                transaction.meta[_REWRITTEN] = True
                read = self._tokens[start : self._index]
                transaction.add_comments(
                    [comment for token in read for comment in token.comments or ()]
                )
                return transaction
            self._retreat(start)
        if word in ("SAVEPOINT", "RELEASE"):
            self._advance()
            following = self._curr.text.upper() if self._curr.token_type == TokenType.VAR else ""
            keyword = following == "SAVEPOINT" and self._name_follows()
            if word == "RELEASE" and keyword:
                self._advance()  # RELEASE [SAVEPOINT] name; alone, the word is the name
            name = self._parse_id_var(any_token=False)
            if name is not None and (not self._curr or self._curr.token_type == TokenType.SEMICOLON):
                written = self._savepoint_name(name).sql(dialect=_POSTGRES)
                command = exp.Command(
                    this="SAVEPOINT" if word == "SAVEPOINT" else "RELEASE SAVEPOINT",
                    expression=exp.Literal.string(written),
                )
                command.meta[_REWRITTEN] = word == "RELEASE" and not keyword
                read = self._tokens[start : self._index]
                command.add_comments([comment for token in read for comment in token.comments or ()])
                return command
            self._retreat(start)
        statement = super()._parse_statement()
        savepoint = statement.args.get("savepoint") if isinstance(statement, exp.Rollback) else None
        if isinstance(savepoint, exp.Identifier):
            statement.set("savepoint", self._savepoint_name(savepoint))
        if isinstance(statement, (exp.Commit, exp.Rollback, exp.Transaction)):
            self._drop_repeated_keyword_comments(statement, self._tokens[start])
            if self._tokens[start].text.upper() == "END":  # PostgreSQL's END is a COMMIT
                statement.meta[_REWRITTEN] = True
        return statement

    @staticmethod
    def _drop_repeated_keyword_comments(statement: exp.Expression, keyword) -> None:
        """sqlglot gives a COMMIT / ROLLBACK / BEGIN its keyword's comments twice when nothing
        follows the keyword (``COMMIT /* x */`` wrote ``COMMIT /* x */ /* x */``): the statement
        takes them, and so does the node built at that token. The second copy is dropped."""
        own = list(keyword.comments or ())
        comments = list(statement.comments or ())
        if own and comments[: len(own)] == own and comments[len(own) : 2 * len(own)] == own:
            statement.comments = comments[len(own) :]


# Where MySQL's grammar reads exactly one quoted string, not a run of them: a typed temporal
# literal (DATE '...', TIME '...', TIMESTAMP '...' -- sqlglot's MySQL tokenizer gives
# TIMESTAMP as TIMESTAMPTZ; DATETIME '...' is no literal in MySQL), a JSON path
# (col->'$.a', col->>'$.a'), a collation name (COLLATE '...') and an alias (AS '...'). A
# string after that one is the column's alias (SELECT attrs->>'$.color' 'color') or a syntax
# error, never more of it. The first two are operands, which the parser reads alone too.
# The temporal keywords are MySQL's only typed literals (see _MySqlQueryDialect.Parser._parse_type).
_TEMPORAL_LITERAL_TOKENS = (TokenType.DATE, TokenType.TIME, TokenType.TIMESTAMP, TokenType.TIMESTAMPTZ)
_ONE_STRING_OPERANDS = (*_TEMPORAL_LITERAL_TOKENS, TokenType.ARROW, TokenType.DARROW)
_ONE_STRING_TOKENS = (*_ONE_STRING_OPERANDS, TokenType.COLLATE, TokenType.ALIAS)


def _joined_adjacent_strings(tokens: list) -> list:
    """``tokens`` with each run of quoted strings next to each other made one string, as
    MySQL reads them -- with spaces, a line break or a comment between them or not:
    ``'2024-01-' '01'`` is ``'2024-01-01'``, and ``N'2024-01-' '01'`` is ``N'2024-01-01'``.
    sqlglot read the first as a CONCAT, written ``'2024-01-' || '01'``: text, so a comparison
    with a ``date`` column failed on Aurora DSQL (42883); and the second as a string aliased
    ``"01"``. A string after one MySQL reads alone (see :data:`_ONE_STRING_TOKENS`) is left
    alone too: MySQL reads ``attrs->>'$.color' 'color'`` as the path ``'$.color'`` and the
    alias ``color``. Joined, it was the path ``'$.colorcolor'``, graded Automatic; left alone,
    the parser reads the second as the alias (``_MySqlQueryDialect.Parser._parse_primary``)."""
    out: list = []
    for token in tokens:
        prev = out[-1] if out else None
        if (
            prev is not None
            and prev.token_type in (TokenType.STRING, TokenType.NATIONAL_STRING)
            and token.token_type is TokenType.STRING
            and not (len(out) > 1 and out[-2].token_type in _ONE_STRING_TOKENS)
        ):
            out[-1] = Token(
                prev.token_type, prev.text + token.text, prev.line, prev.col,
                prev.start, token.end, prev.comments + token.comments,
            )
            continue
        out.append(token)
    return out


# MySQL type words sqlglot reads as another type (in a CREATE TABLE or a CAST): MySQL's INT8 is
# a BIGINT (sqlglot: an 8-bit TINYINT, written smallint), REAL a DOUBLE (sqlglot: a 4-byte
# FLOAT), LONG a MEDIUMTEXT (sqlglot: a BIGINT); INT3 and MIDDLEINT are MEDIUMINT (sqlglot
# refused them). Each is a word MySQL reserves, so it never names a column unquoted.
_MYSQL_TYPE_WORDS = {
    "INT3": TokenType.MEDIUMINT,
    "MIDDLEINT": TokenType.MEDIUMINT,
    "INT8": TokenType.BIGINT,
    "REAL": TokenType.DOUBLE,
    "LONG": TokenType.MEDIUMTEXT,
}


# The words a statement of MySQL's procedural SQL starts with, which only a stored program's
# body holds (_MySqlQueryDialect.Parser._parse_one_statement).
_BODY_STATEMENTS = frozenset({
    "DECLARE", "IF", "ELSEIF", "ELSE", "CASE", "WHEN", "WHILE", "LOOP", "REPEAT", "UNTIL",
    "LEAVE", "ITERATE", "RETURN", "OPEN", "FETCH", "CLOSE", "SIGNAL", "RESIGNAL", "GET",
})


# node.meta key: where in the SQL a parameter bound by its position (?, psycopg's %s) is.
_BOUND_AT = "dsql_migrator.bound_at"


def _positional(parser: Any, parameter: exp.Placeholder) -> exp.Placeholder:
    """``parameter``, just read, with its place in the SQL when it is bound by position."""
    if parameter.args.get("this") is None:
        parameter.meta[_BOUND_AT] = parser._prev.start
    return parameter


def _question_mark(parser: Any) -> exp.Placeholder:
    """A ``?`` parameter, written ``?`` again: sqlglot writes a MySQL one as psycopg's ``%s``."""
    return _positional(parser, parser.expression(exp.Placeholder(jdbc=True)))


class _KeptParameters:
    """Generator mixin: a ``:name`` parameter is written so, for the driver the application
    uses; sqlglot writes psycopg's ``%(name)s``, which a PostgreSQL source may use itself
    (sqlglot reads that name as an identifier, this one as a string)."""

    def placeholder_sql(self, expression: exp.Placeholder) -> str:
        name = expression.args.get("this")
        return f":{name}" if isinstance(name, str) else super().placeholder_sql(expression)


class _MySqlOutputDialect(Postgres):
    """PostgreSQL as a MySQL source's converted statement is written."""

    class Generator(_KeptParameters, Postgres.Generator):
        pass


def _parameter_order_warning(
    tree: exp.Expression, bound: "Sequence[int]", write: Any
) -> "Optional[QueryWarning]":
    """The MANUAL note when the converted ``tree`` takes the parameters bound by position in
    another order than the source, or another number of times: ``LIMIT ?, ?`` is ``LIMIT ?
    OFFSET ?``, and ``GREATEST(a, ?)`` names its values twice. The application would bind the
    offset as the row count, with no error. ``bound``: their places in the SQL, in order."""
    parameters = [n for n in tree.find_all(exp.Placeholder) if _BOUND_AT in n.meta]
    for node in parameters:
        node.set("this", f"dsql_bind_{node.meta[_BOUND_AT]}_")
    try:
        written = tree.sql(dialect=write)
    finally:
        for node in parameters:
            node.set("this", None)
    number = {place: index for index, place in enumerate(bound, start=1)}
    order = [number[int(place)] for place in re.findall(r":dsql_bind_(\d+)_", written)]
    if order == list(number.values()):
        return None
    runs: list[list[int]] = []
    for value in order:
        if runs and value == runs[-1][1] + 1:
            runs[-1][1] = value
        else:
            runs.append([value, value])
    shown = ", ".join(
        str(first) if first == last else f"{first}, {last}" if last == first + 1
        else f"{first} to {last}"
        for first, last in runs
    )
    message = (
        "The converted statement takes its parameters in another order than yours. Bind your "
        f"values in this order: {shown}. (Each number is a value's place in your statement.)"
    )
    for offset in tree.find_all(exp.Offset):
        limit = offset.parent.args.get("limit") if offset.parent is not None else None
        after = [n.meta[_BOUND_AT] for n in offset.find_all(exp.Placeholder) if _BOUND_AT in n.meta]
        before = [
            n.meta[_BOUND_AT]
            for n in (limit.find_all(exp.Placeholder) if limit is not None else ())
            if _BOUND_AT in n.meta
        ]
        if after and before and after[0] < before[0]:
            message += " LIMIT ? OFFSET ? takes the row count first, then the offset."
            break
    counts = Counter(order)
    repeated = [str(value) for value in number.values() if counts[value] > 1]
    if repeated:
        one = len(repeated) == 1
        message += (
            f" Bind {'value' if one else 'values'} {', '.join(repeated)} each time: the "
            f"converted statement uses {'it' if one else 'them'} more than once."
        )
    unused = [str(value) for value in number.values() if not counts[value]]
    if unused:
        one = len(unused) == 1
        message += (
            f" Do not bind {'value' if one else 'values'} {', '.join(unused)}: the converted "
            f"statement does not use {'it' if one else 'them'}."
        )
    return QueryWarning(
        code=CODE_PARAMETER_ORDER, classification=Classification.MANUAL, message=message
    )


class _MySqlQueryDialect(MYSQL_EXPRESSION_DIALECT):
    """MySQL as the Query Converter reads it: :data:`MYSQL_EXPRESSION_DIALECT` (a view's
    semantics) plus the savepoint statements, their names folded to lower case, and quoted
    strings next to each other read as the one string MySQL reads (see
    :func:`_joined_adjacent_strings`; a view's stored text has them joined already).

    The tokenizer's settings are the base dialect's own, but for the type words MySQL reads
    otherwise than sqlglot (:data:`_MYSQL_TYPE_WORDS`). ``BYTE_STRING_ESCAPES`` is
    declared: sqlglot resets an undeclared tokenizer subclass's to its ``STRING_ESCAPES``
    (see :class:`_PostgresQueryDialect`). ``FLOAT UNSIGNED`` (``REAL UNSIGNED`` too, a
    DOUBLE) is read, as a ``FLOAT``: sqlglot refused it, and Schema Conversion makes it
    ``real``, unsigned-ness having no meaning on an approximate number."""

    class Tokenizer(MYSQL_EXPRESSION_DIALECT.tokenizer_class):
        BYTE_STRING_ESCAPES = MYSQL_EXPRESSION_DIALECT.tokenizer_class.BYTE_STRING_ESCAPES
        KEYWORDS = {**MYSQL_EXPRESSION_DIALECT.tokenizer_class.KEYWORDS, **_MYSQL_TYPE_WORDS}

        def tokenize(self, sql: str) -> list:
            return _joined_adjacent_strings(super().tokenize(sql))

    class Parser(_SavepointStatements, MYSQL_EXPRESSION_DIALECT.Parser):
        FOLD_SAVEPOINT_NAMES = True
        COMMIT_RELEASE_OPTION = True
        PLACEHOLDER_PARSERS = {
            **MYSQL_EXPRESSION_DIALECT.Parser.PLACEHOLDER_PARSERS,
            TokenType.PLACEHOLDER: _question_mark,
        }
        SIGNED_TO_UNSIGNED_TYPE_TOKEN = {
            **MYSQL_EXPRESSION_DIALECT.Parser.SIGNED_TO_UNSIGNED_TYPE_TOKEN,
            TokenType.FLOAT: TokenType.FLOAT,
        }
        # SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED, which sqlglot spells UNCOMITTED
        # and so refused: read, for the note that Aurora DSQL refuses the level.
        TRANSACTION_CHARACTERISTICS = {
            **MYSQL_EXPRESSION_DIALECT.Parser.TRANSACTION_CHARACTERISTICS,
            "ISOLATION": (
                *MYSQL_EXPRESSION_DIALECT.Parser.TRANSACTION_CHARACTERISTICS["ISOLATION"],
                ("LEVEL", "READ", "UNCOMMITTED"),
            ),
        }

        def _parse(self, parse_method: Any, raw_tokens: Any, sql: Optional[str] = None) -> Any:
            # Where the SQL holds a stored program (its definition and its body), by the start of
            # each token: _in_body reads it.
            self._body_tokens = {
                token.start
                for start, end, place in _span_places(raw_tokens, mysql=True)
                if place != _TOP
                for token in raw_tokens[start:end]
            }
            return super()._parse(parse_method, raw_tokens, sql)

        def _parse_property(self) -> Any:
            """A stored program's NOT DETERMINISTIC, MySQL's default, as DETERMINISTIC is read:
            sqlglot took it for the body, and dropped the body's first statement."""
            if self._match_text_seq("NOT", "DETERMINISTIC"):
                return self.expression(exp.StabilityProperty(this=exp.Literal.string("VOLATILE")))
            return super()._parse_property()

        def _parse_block(self) -> exp.Block:
            """A stored program's body whose first statement starts with a BEGIN of its own, or
            with START TRANSACTION, read with it: sqlglot takes a second BEGIN (its tokenizer
            reads START as one) as part of the body's, so ``BEGIN START TRANSACTION; SET
            time_zone = ...`` opened no transaction, and a nested block lost its BEGIN."""
            if not (
                self._prev.token_type is TokenType.BEGIN
                and self._curr
                and self._curr.token_type is TokenType.BEGIN
            ):
                return super()._parse_block()
            at: Optional[int] = self._index

            def statement(parser: "_MySqlQueryDialect.Parser") -> Optional[exp.Expression]:
                nonlocal at
                if at is not None:
                    parser._retreat(at)
                    at = None
                return parser._parse_statement()

            return self.expression(
                exp.Block(expressions=self._parse_batch_statements(parse_method=statement))
            )

        def _parse_batch_statements(self, *args: Any, **kwargs: Any) -> list:
            """In a stored program's body, the statements after an ELSE too: sqlglot stops at a
            statement that starts with one, and dropped it and the rest of the body."""
            found = super()._parse_batch_statements(*args, **kwargs)
            while self._curr and self._curr.token_type is TokenType.ELSE and self._in_body():
                found.append(self._parse_statement())
                kwargs["sep_first_statement"] = False
                found.extend(super()._parse_batch_statements(*args, **kwargs))
            return found

        def _in_body(self) -> bool:
            """Whether the current token is in a stored program (:func:`_span_places`)."""
            return self._curr.start in self._body_tokens

        def _parse_one_statement(self) -> "Optional[exp.Expression]":
            """In a stored program's body, a statement of MySQL's procedural SQL as written:
            DECLARE, IF, WHILE, SIGNAL, LEAVE, RETURN, ... (:data:`_BODY_STATEMENTS`), a labelled
            block or loop, a nested BEGIN ... END, and an END with a word after it (END IF, END
            label). sqlglot has no reading for one: it wrote ``LEAVE lbl`` as the column ``LEAVE
            AS lbl``, ``DECLARE x INT DEFAULT 0`` as ``DECLARE AS x``, and a body that starts with
            a label or a WHILE without its statements."""
            if self._curr and self._in_body() and not self._lock_statement_start():
                word = (
                    ""
                    if self._curr.token_type in _NO_KEYWORD_TOKENS
                    else self._curr.text.upper()
                )
                after = self._next.text.upper() if self._name_follows() else ""
                if word == "END" and not after:
                    # A block's, also right after BEGIN or an ELSE's one statement, where sqlglot
                    # read it as a column.
                    self._advance()
                    return exp.EndStatement()
                labelled = bool(self._next) and self._next.token_type is TokenType.COLON
                if (
                    labelled
                    or word in _BODY_STATEMENTS
                    or (word == "END" and after)
                    or (word == "BEGIN" and after not in ("", "WORK"))
                ):
                    return self._statement_as_written(self._index)
            return super()._parse_one_statement()

        def _parse_primary(self) -> "Optional[exp.Expression]":
            """The one string after a JSON path operator or a typed temporal literal's keyword
            (:data:`_ONE_STRING_OPERANDS`), not a CONCAT of it and the string after it, which
            MySQL reads as the column's alias (or refuses): ``attrs->>'$.color' 'color'`` is
            the path ``'$.color'`` aliased ``color``, ``DATE '2024-01-01' 'd'`` the date
            aliased ``d``. sqlglot joined the two: the path ``'$.color' || 'color'``, computed
            at run time (Review needed, the alias lost), and the literal a parse error."""
            if (
                self._prev is not None
                and self._prev.token_type in _ONE_STRING_OPERANDS
                and self._curr is not None
                and self._curr.token_type is TokenType.STRING
            ):
                self._advance()
                return self.PRIMARY_PARSERS[TokenType.STRING](self, self._prev)
            return super()._parse_primary()

        def _parse_type(
            self, parse_interval: bool = True, fallback_to_identifier: bool = False
        ) -> "Optional[exp.Expression]":
            """A type word before a string read as MySQL reads it. MySQL's only typed literals
            are ``DATE '...'``, ``TIME '...'`` and ``TIMESTAMP '...'``: any other type word
            there is a column (``SELECT text 'note'``: the column ``text`` aliased ``note``),
            and one with parentheses a call (``CHAR(65) 'c'``, ``DATE(created_at) 'day'``),
            the string its alias. sqlglot read each as the string cast to the type, graded
            Automatic: ``CAST('note' AS TEXT)``, the constant on every row, and ``CAST('day'
            AS DATE(CREATED_AT))``, which Aurora DSQL refuses. NULL, MySQL's ``BINARY``
            operator and an ``INTERVAL`` keep their own readings."""
            if not fallback_to_identifier and self._is_typed_literal_mysql_has_none():
                return self._parse_column()
            return super()._parse_type(
                parse_interval=parse_interval, fallback_to_identifier=fallback_to_identifier
            )

        def _is_typed_literal_mysql_has_none(self) -> bool:
            """Whether the tokens ahead are a type word, with its parentheses if any, then a
            string, other than a bare DATE / TIME / TIMESTAMP."""
            token, tokens = self._curr, self._tokens
            if (
                token is None
                or token.token_type not in self.TYPE_TOKENS
                or token.token_type in self.PRIMARY_PARSERS
                or token.token_type in (TokenType.BINARY, TokenType.INTERVAL)
            ):
                return False
            end = self._index + 1
            called = end < len(tokens) and tokens[end].token_type is TokenType.L_PAREN
            if called:
                depth = 0
                for end in range(end, len(tokens)):
                    kind = tokens[end].token_type
                    depth += (kind is TokenType.L_PAREN) - (kind is TokenType.R_PAREN)
                    if depth == 0:
                        break
                else:
                    return False
                end += 1
            return (
                end < len(tokens)
                and tokens[end].token_type is TokenType.STRING
                and (called or token.token_type not in _TEMPORAL_LITERAL_TOKENS)
            )

        def _parse_select(self, *args: Any, **kwargs: Any) -> "Optional[exp.Expression]":
            """No query that starts with FROM, which MySQL has none of (sqlglot reads DuckDB's
            FROM-first query in every dialect). Read as one, a name MySQL 5.7 takes unquoted
            and 8.0 reserves made another statement, graded Automatic: SELECT id, intersect
            FROM t was SELECT id INTERSECT SELECT * FROM t, and SELECT id, lateral FROM t a
            LATERAL over FROM t. Refused (a parse error, so Manual), naming the word."""
            if (
                kwargs.get("from_") is None
                and self._curr is not None
                and self._curr.token_type == TokenType.FROM
            ):
                word = self._prev.text if self._prev is not None else "FROM"
                self.raise_error(
                    f"MySQL has no query that starts with FROM: if {word} is a name, write it "
                    f"in backquotes (`{word}`)"
                )
            return super()._parse_select(*args, **kwargs)


_BYTE_STRING = Postgres.Parser.PRIMARY_PARSERS[TokenType.BYTE_STRING]
_UNICODE_STRING = Postgres.Parser.PRIMARY_PARSERS[TokenType.UNICODE_STRING]
_WRITTEN = "dsql_migrator.written"  # node.meta key: a literal's text as the source wrote it
_CALLED = "dsql_migrator.called"  # node.meta key: the names of the calls a node was read from
# PostgreSQL's string continuation (scan.l quotecontinue): between a closing quote and the
# next opening quote, only whitespace holding a line break, and -- comments. Each comment runs
# to its line break and each space is one step, so no text can be read in two ways: a run of
# hyphens or spaces that is not a gap is refused in linear time.
_STRING_CONTINUATION_GAP = re.compile(
    r"[ \t\f]*(?:--[^\n\r]*)?[\n\r](?:[ \t\n\r\f\v]|--[^\n\r]*[\n\r])*"
)
# The strings a '...' on the next line continues. An E'...' / U&'...' run is kept as written
# (the parser keeps its source text); every other is rendered from its joined text.
_KEPT_KINDS = (TokenType.BYTE_STRING, TokenType.UNICODE_STRING)
_CONTINUED_KINDS = (
    TokenType.STRING,
    TokenType.NATIONAL_STRING,
    TokenType.BIT_STRING,
    TokenType.HEX_STRING,
    *_KEPT_KINDS,
)
_LINE_COMMENT = re.compile(r"--[^\n\r]*")
# A number as PostgreSQL 16 reads one (scan.l): 0x / 0o / 0b digits, or a decimal one, with
# a single _ between digits (and after the prefix).
_PG16_NUMBER = re.compile(
    r"0[xX](?:_?[0-9A-Fa-f])+|0[oO](?:_?[0-7])+|0[bB](?:_?[01])+"
    r"|(?:\d(?:_?\d)*(?:\.(?:\d(?:_?\d)*)?)?|\.\d(?:_?\d)*)(?:[eE][-+]?\d(?:_?\d)*)?"
)
# The number PostgreSQL 14 and earlier read at the start of one.
_PG14_NUMBER = re.compile(r"(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?")


def _is_name_char(char: str) -> bool:
    """Whether ``char`` is one of a PostgreSQL name's (a letter, a digit, _, $ or a non-ASCII
    character)."""
    return bool(char) and (char.isalnum() or char in "_$" or ord(char) > 127)


def _pg16_number_error(sql: str, start: int) -> Optional[str]:
    """Why the number at ``start`` is not read, or None: one written with 0x / 0o / 0b or with
    _ between digits is a number in PostgreSQL 16 only. PostgreSQL 15 refuses it and 14 and
    earlier read a number and then a name (``SELECT 0o17`` is ``SELECT 0 AS o17``), as sqlglot
    did, graded Automatic: the wrong value (0x / 0b it wrote as a bit string). With a name
    right after it, PostgreSQL 15 and later refuse it: that keeps 14's reading, as before."""
    if sql[start - 1 : start] == ".":  # sqlglot reads .5 as a dot and 5
        start -= 1
    number = _PG16_NUMBER.match(sql, start)
    if number is None or _is_name_char(sql[number.end() : number.end() + 1]):
        return None
    text = number.group()
    if text[:2].lower() in ("0x", "0o", "0b"):
        value = str(int(text, 0))
    elif "_" in text:
        value = text.replace("_", "")
    else:
        return None
    head = _PG14_NUMBER.match(text).group()
    return (
        f"{text} is the number {value} in PostgreSQL 16, but PostgreSQL 15 refuses it and 14 "
        f"and earlier read it as {head} followed by {text[len(head):]}, so the converter does "
        f"not read it: write it as {value}."
    )


# Where a string, a comment or a quoted name starts, for _with_doubled_quotes: an E'...' string,
# and what may hold the characters of one.
_PG_TEXT_START = re.compile(
    r"""(?<![\w$])[eE]'|'|"|--[^\n\r]*|/\*|(?<![\w$])\$(?:[^\W\d]\w*)?\$"""
)
_ESCAPE_STRING_REST = re.compile(r"(?s)(?:[^'\\]|\\.|'')*'")  # after its opening quote
_COMMENT_EDGE = re.compile(r"/\*|\*/")


def _with_doubled_quotes(sql: str) -> str:
    """``sql`` with each ``\\'`` in a continued part of an ``E'...'`` string (the ``'...'`` on the
    next line) written ``''``, the same character there and as long, so every token keeps its
    place. sqlglot reads that part as a plain string, which ends at the ``\\'``, and refused
    the statement. The literal itself is still written from the source."""
    if "\\'" not in sql:
        return sql
    written: list[str] = []
    done = at = 0
    ends: "dict[str, bool]" = {}  # a dollar tag: whether it may still close
    while (start := _PG_TEXT_START.search(sql, at)) is not None:
        opening, at = start.group(), start.end()
        if opening in ("'", '"'):
            # A doubled quote is two strings to this scan, which end where the one does.
            close = sql.find(opening, at)
            if close < 0:
                break
            at = close + 1
        elif opening == "/*":
            depth = 1
            for edge in _COMMENT_EDGE.finditer(sql, at):
                depth += 1 if edge.group() == "/*" else -1
                if not depth:
                    at = edge.end()
                    break
            else:
                break
        elif opening[0] == "$":
            close = sql.find(opening, at) if ends.get(opening, True) else -1
            ends[opening] = close >= 0
            at = close + len(opening) if close >= 0 else at
        elif opening[0] in "eE":
            string = _ESCAPE_STRING_REST.match(sql, at)
            while string is not None:
                at = string.end()
                gap = _STRING_CONTINUATION_GAP.match(sql, at)
                if gap is None or sql[gap.end():gap.end() + 1] != "'":
                    break
                begin = gap.end() + 1
                string = _ESCAPE_STRING_REST.match(sql, begin)
                if string is not None:
                    part = re.sub(
                        r"(?s)\\(.)",
                        lambda pair: "''" if pair[1] == "'" else pair[0],
                        string.group(),
                    )
                    written += [sql[done:begin], part]
                    done = string.end()
    return "".join([*written, sql[done:]])


def _joined_string_continuations(sql: str, tokens: list) -> list:
    """``tokens`` with each string continued on the next line made one token, as PostgreSQL
    reads it: a ``'...'`` after a ``'...'``, ``N'...'``, ``B'...'``, ``X'...'``, ``E'...'`` or
    ``U&'...'`` with only spaces holding a line break (and ``--`` comments) between them.
    sqlglot read two plain strings as a CONCAT -- ``text``, so a comparison with a ``date``
    column failed on Aurora DSQL (42883) -- and refused one after any other kind.

    A plain, ``N'...'``, ``B'...'`` or ``X'...'`` run is one token of its kind, rendered from
    the parts' texts joined (``N'ab'`` then ``'cd'`` is ``N'abcd'``, PostgreSQL's
    ``character``); a ``--`` comment between the parts is written after it, as any comment
    is. An ``E'...'`` / ``U&'...'`` run keeps its kind and spans the whole run, so its literal
    is kept as written, line break and ``--`` comments included (the continued parts are read
    as part of the same escape string: ``E'\\x4'`` then ``'1'`` is two characters,
    ``E'\\x41'`` one); those comments are taken off the token, so they are not written a
    second time after it. Its token text, the parts' texts joined, is approximate, and nothing
    reads it. Not joined, so refused as before: a ``U&'...'`` run with a continued part that
    ends in a backslash of its own (PostgreSQL refuses it: an invalid Unicode escape), a
    ``$$...$$`` string, and an ``E'...'`` continuing a plain one."""
    out: list = []
    for token in tokens:
        prev = out[-1] if out else None
        if (
            prev is not None
            and prev.token_type in _CONTINUED_KINDS
            and token.token_type is TokenType.STRING
            and sql[token.start] == "'"
            and (prev.token_type is not TokenType.STRING or sql[prev.start] == "'")
        ):
            gap = sql[prev.end + 1 : token.start]
            kept = prev.token_type in _KEPT_KINDS
            part = sql[token.start + 1 : token.end]
            if _STRING_CONTINUATION_GAP.fullmatch(gap) and not (
                prev.token_type is TokenType.UNICODE_STRING
                and (len(part) - len(part.rstrip("\\"))) % 2
            ):
                comments = prev.comments + token.comments
                if kept:
                    # The gap's comments, in the literal's written text: sqlglot gave the one
                    # on prev's line to prev (the last of its comments), the others to token.
                    count = len(_LINE_COMMENT.findall(gap))
                    same_line = 1 if gap.lstrip(" \t\f").startswith("--") else 0
                    comments = (
                        prev.comments[: len(prev.comments) - same_line]
                        + token.comments[count - same_line :]
                    )
                out[-1] = Token(
                    prev.token_type, prev.text + token.text, prev.line, prev.col,
                    prev.start, token.end, comments,
                )
                continue
        out.append(token)
    return out


# The functions PostgreSQL gives a syntax of their own (CAST(x AS t), EXTRACT(y FROM x), ...),
# which sqlglot's own parsers read. JSON_OBJECT is one with a colon or VALUE only
# (_parse_json_object_call).
_PG_SYNTAX_FUNCTIONS = frozenset({
    "CAST", "EXTRACT", "NORMALIZE", "OVERLAY", "POSITION", "SUBSTRING", "TRIM", "XMLELEMENT",
    "XMLTABLE",
})
_JSON_ARROWS = (TokenType.ARROW, TokenType.DARROW)


# node.meta key on a PostgreSQL CREATE PROCEDURE's body (an exp.Block) the source wrote BEGIN
# ATOMIC ... END, the SQL-standard body (see _PostgresQueryDialect.Parser._parse_block).
_ATOMIC_BODY = "dsql_migrator.atomic_body"


class _InetContainsOrEquals(exp.Expression, exp.Binary, exp.Predicate):
    """PostgreSQL's ``a >>= b`` (a network contains or equals ``b``), which sqlglot did not
    read (``>`` then ``>=``)."""


class _InetContainedByOrEquals(exp.Expression, exp.Binary, exp.Predicate):
    """PostgreSQL's ``a <<= b`` (a network is contained by or equals ``b``)."""


# The two token pairs, written together, that are one PostgreSQL operator sqlglot has no token for.
_INET_OR_EQUALS = {
    (TokenType.GT, TokenType.GTE): _InetContainsOrEquals,
    (TokenType.LT, TokenType.LTE): _InetContainedByOrEquals,
}


class _PostgresQueryDialect(Postgres):
    """PostgreSQL as the Query Converter reads and writes it: the savepoint statements, their
    names kept as PostgreSQL reads them, and an escape string (``E'...'``) or a Unicode
    escape string (``U&'...'``, with or without ``UESCAPE``) written exactly as the source
    wrote it -- also as the escape character after ``ESCAPE`` and when continued on the next
    line. A string continued on the next line is read as PostgreSQL reads it (see
    :func:`_joined_string_continuations`), and so is a comparison followed by an IS test:
    ``x = y IS NOT NULL`` is ``NOT (x = y) IS NULL`` (:class:`_IsAfterComparison`; sqlglot
    read ``x = NOT y IS NULL``), and ``y IS NOT NULL IS NULL`` is ``(NOT y IS NULL) IS NULL``.

    A literal is kept as written because its decoded text is ambiguous: sqlglot decodes
    ``\\\\`` to ``\\`` and ``\\b`` / ``\\f`` / ``\\n`` ... to the characters, but keeps ``\\x41``
    / ``\\101`` / ``\\u0041`` raw, so ``E'\\\\x41'`` and ``E'\\x41'`` read the same; and its
    render never doubles a backslash again (``E'a\\\\b'``, the three characters ``a\\b``,
    came out ``e'a\\b'``, ``a`` and a backspace). sqlglot's PostgreSQL tokenizer reads
    ``U&'...'`` as the column ``u`` AND a string; this one reads it as the string.

    ``BYTE_STRING_ESCAPES`` is declared: sqlglot resets an undeclared tokenizer subclass's
    to its ``STRING_ESCAPES`` -- the backslash escape of an ``E'...'`` string lost,
    ``E'it\\'s'`` no longer read.

    A Unicode escape identifier (``U&"d\\0061t"``) is refused (a parse error, so Manual):
    sqlglot reads it as the column ``u`` AND a quoted name, which on Aurora DSQL reads
    another column, or fails. So is a number in a form only PostgreSQL 16 reads (``0x1F``,
    ``0o17``, ``0b101``, ``1_000``), its value named (see :func:`_pg16_number_error`)."""

    class Tokenizer(Postgres.Tokenizer):
        BYTE_STRING_ESCAPES = Postgres.Tokenizer.BYTE_STRING_ESCAPES
        UNICODE_STRINGS = [(prefix + "'", "'") for prefix in ("U&", "u&")]

        def tokenize(self, sql: str) -> list:
            tokens = super().tokenize(_with_doubled_quotes(sql))
            # U&"..." with nothing between the three parts, as PostgreSQL reads one (a
            # spaced u & "x" is the operator there too).
            for u, amp, name in zip(tokens, tokens[1:], tokens[2:]):
                if (
                    u.token_type is TokenType.VAR
                    and u.text in ("U", "u")
                    and amp.token_type is TokenType.AMP
                    and amp.start == u.end + 1
                    and name.token_type is TokenType.IDENTIFIER
                    and name.start == amp.end + 1
                ):
                    raise sqlglot.errors.TokenError(
                        f"{sql[u.start : name.end + 1]} is a Unicode escape identifier, which "
                        "the converter cannot read; write the name with its characters "
                        "instead."
                    )
            # PostgreSQL 16's number forms (0x1F, 0o17, 0b101, 1_000): sqlglot read 0x / 0b
            # as a bit string, and the others as a number and then an alias.
            for token in tokens:
                if (
                    token.token_type in (TokenType.HEX_STRING, TokenType.BIT_STRING)
                    and sql[token.start] == "0"
                ) or (
                    token.token_type is TokenType.NUMBER
                    and _is_name_char(sql[token.end + 1 : token.end + 2])
                ):
                    error = _pg16_number_error(sql, token.start)
                    if error is not None:
                        raise sqlglot.errors.TokenError(error)
            return _joined_string_continuations(sql, tokens)

    class Parser(_IsAfterComparison, _SavepointStatements, Postgres.Parser):
        ABORT_IS_ROLLBACK = True
        PLACEHOLDER_PARSERS = {
            **Postgres.Parser.PLACEHOLDER_PARSERS,
            TokenType.PLACEHOLDER: _question_mark,
            TokenType.MOD: lambda self: _positional(self, self._parse_query_parameter()),
        }
        # Every other call is kept with its name and its arguments. sqlglot reads one it knows as
        # its own function and writes that: to_hex(x) was HEX(x), date_bin lost the quotes of
        # its origin, date_trunc its time zone, date_part($1, x) was EXTRACT($1 FROM x).
        FUNCTIONS: "dict[str, Callable]" = {}
        FUNCTION_PARSERS = {
            name: parse
            for name, parse in Postgres.Parser.FUNCTION_PARSERS.items()
            if name in _PG_SYNTAX_FUNCTIONS
        }
        FUNCTION_PARSERS["JSON_OBJECT"] = lambda self: self._parse_json_object_call()
        # d -> key as the operator, whatever the key is: sqlglot wrote json_extract_path(d, key),
        # which takes json only, for a parameter, a column or a negative number.
        COLUMN_OPERATORS = {
            **Postgres.Parser.COLUMN_OPERATORS,
            TokenType.ARROW: lambda self, this, key: self.expression(
                exp.JSONExtract(this=this, expression=key)
            ),
            TokenType.DARROW: lambda self, this, key: self.expression(
                exp.JSONExtractScalar(this=this, expression=key)
            ),
        }

        def _parse_function_call(self, *args: Any, **kwargs: Any) -> Optional[exp.Expression]:
            """The call with its name as written in its meta (``_CALLED``), but for a CAST,
            which is also what ``::`` is written as. A quoted name keeps its case and its quotes,
            and its call its form: PostgreSQL itself writes ``"substring"(a, 1, 3)`` and
            ``"position"(a, b)``, which is POSITION(b IN a)."""
            name = self._curr.text.upper() if self._curr else ""
            if self._curr and self._curr.token_type is TokenType.IDENTIFIER:
                name = f'"{self._curr.text}"'
                kwargs["anonymous"] = True
            node = super()._parse_function_call(*args, **kwargs)
            if node is not None and name != "CAST":
                node.meta[_CALLED] = [*node.meta.get(_CALLED, ()), name]
            return node

        def _parse_unnest(self, with_alias: bool = True) -> Optional[exp.Unnest]:
            """The ``n`` of ``unnest(a) WITH ORDINALITY AS u(x, n)`` stays among the alias's
            columns, which sqlglot wrote without it after a LATERAL."""
            unnest = super()._parse_unnest(with_alias)
            if unnest is not None and isinstance(unnest.args.get("offset"), exp.Expression):
                unnest.args["alias"].append("columns", unnest.args["offset"])
                unnest.set("offset", True)
            return unnest

        def _parse_json_object_call(self) -> exp.Expression:
            """``json_object(keys, values)``, a call as any other, or the SQL/JSON form
            (``JSON_OBJECT('a': 1)``), as which sqlglot read the first one too."""
            start = self._index
            args = self._parse_function_args()
            if self._curr and self._curr.token_type is TokenType.R_PAREN:
                return self.expression(exp.Anonymous(this="JSON_OBJECT", expressions=args))
            self._retreat(start)
            return self._parse_json_object()

        def _parse_bitwise(self) -> Optional[exp.Expression]:
            """The network operators ``>>=`` / ``<<=``, at the level PostgreSQL gives an
            operator of its own (with ``<<`` / ``>>``): above a comparison, below ``+``. The
            minus of a JSON key is the key's: ``d -> -1 ->> 'a'`` is ``(d -> -1) ->> 'a'``,
            which sqlglot read as ``d -> -(1 ->> 'a')``."""
            if self._prev.token_type in _JSON_ARROWS and self._match(TokenType.DASH):
                return self.expression(exp.Neg(this=self._parse_column_reference()))
            this = super()._parse_bitwise()
            while (
                self._curr is not None
                and self._next is not None
                and self._next.start == self._curr.end + 1
                and (self._curr.token_type, self._next.token_type) in _INET_OR_EQUALS
            ):
                operator = _INET_OR_EQUALS[(self._curr.token_type, self._next.token_type)]
                self._advance(2)
                this = self.expression(operator(this=this, expression=super()._parse_bitwise()))
            return this

        def _parse_one_statement(self) -> Optional[exp.Expression]:
            """A CREATE FUNCTION, PROCEDURE or TRIGGER as written: it is PostgreSQL already.
            sqlglot wrote it over: a header with a SET lost its body's quotes (``AS $$ SELECT 1
            $$`` was ``AS  SELECT 1``), ``SECURITY DEFINER`` was ``SQL SECURITY DEFINER``, a
            ``RETURN x + 1`` body ``AS RETURN x + 1``. Only a trigger's older ``EXECUTE
            PROCEDURE f()`` is written ``EXECUTE FUNCTION f()``, the form Aurora DSQL documents.
            A CREATE PROCEDURE ... BEGIN ATOMIC whose header has neither SET nor SECURITY, which
            the render writes as the source did, is read for its statements' own notes.

            A ``DISCARD ALL``, which sqlglot read as the column ``DISCARD AS ALL``, too."""
            if self._name_follows() and self._curr.text.upper() == "DISCARD":
                return self._statement_as_written(self._index)
            tokens = self._tokens[self._index :]
            at = _stored_program_at(_keywords(tokens)) if tokens else None
            if at is None or tokens[at].text.upper() == "EVENT":
                return super()._parse_one_statement()
            words = _outer_keywords(tokens)
            atomic = _word_pair_at(words, "BEGIN", "ATOMIC")
            if (
                words[at] == "PROCEDURE"
                and atomic is not None
                # sqlglot's tokenizer reads LANGUAGE sql SECURITY as LANGUAGE and "sql SECURITY".
                and not {"SET", "SECURITY"} & set(" ".join(words[at + 2 : atomic]).split())
            ):
                return super()._parse_one_statement()
            command = self._statement_as_written(self._index)
            execute = _word_pair_at(words, "EXECUTE", "PROCEDURE") if words[at] == "TRIGGER" else None
            if execute is not None:
                word = tokens[execute + 1]
                start = word.start - tokens[0].start - len(command.name)
                text = command.text("expression")
                command.set(
                    "expression",
                    exp.Literal.string(f"{text[:start]}FUNCTION{text[start + len(word.text):]}"),
                )
                command.meta[_REWRITTEN] = True
            return command

        def _parse_block(self) -> exp.Block:
            """A CREATE PROCEDURE's SQL-standard body, ``BEGIN ATOMIC ... END``, read past its
            ATOMIC and marked (``_ATOMIC_BODY``) for the render to write it so. sqlglot read
            ATOMIC as a column and dropped the rest of the body's first statement with no note
            (PostgreSQL's ``BEGIN ATOMIC INSERT INTO tbl VALUES (a); ...`` lost the INSERT).
            The first statement is :meth:`_atomic_body_first_statement`'s; ATOMIC's comments
            go with it. (A CREATE FUNCTION never gets here: sqlglot reads one with such a body as
            a command, its text up to the first semicolon as written.)"""
            if not (
                self._prev.token_type is TokenType.BEGIN
                and self._curr.token_type is TokenType.VAR
                and self._curr.text.upper() == "ATOMIC"
            ):
                return super()._parse_block()
            atomic = self._curr
            self._advance()
            first = True

            def statement(parser: "_PostgresQueryDialect.Parser") -> Optional[exp.Expression]:
                nonlocal first
                if not first:
                    return parser._parse_statement()
                first = False
                read = parser._atomic_body_first_statement()
                if read is not None:
                    read.add_comments(atomic.comments, prepend=True)
                return read

            block = self.expression(
                exp.Block(expressions=self._parse_batch_statements(parse_method=statement))
            )
            block.meta[_ATOMIC_BODY] = True
            return block

        def _atomic_body_first_statement(self) -> Optional[exp.Expression]:
            """The first statement of a BEGIN ATOMIC body, after its ATOMIC, read to its end, as
            sqlglot requires of each later one: anything left is a parse error, never cut. A
            body of none (``BEGIN ATOMIC END``) is its END; a command (``CALL p()``) is its text,
            as the tokenizer reads one where a statement starts -- after ATOMIC it did not."""
            if self._curr.token_type is TokenType.END and not self._next:
                self._advance()
                return exp.EndStatement()
            if self._curr.token_type in self.dialect.tokenizer_class.COMMANDS:
                start = self._curr
                while self._curr:
                    self._advance()
                text = self._find_sql(start, self._prev)
                command = exp.Command(this=start.text.upper(), expression=text[len(start.text):])
                command.add_comments(self._prev.comments)
                command.meta[_STATEMENT_AT] = start.start
                return command
            statement = self._parse_statement()
            if self._curr:
                self.raise_error("Invalid expression / Unexpected token")
            return statement

        def _as_written(self, parse: Callable, token: "sqlglot.tokens.Token") -> exp.Expression:
            """The literal ``parse`` reads from ``token``, with its source text (through a
            ``UESCAPE '<c>'``) kept for the render."""
            node = parse(self, token)
            node.meta[_WRITTEN] = self._find_sql(token, self._prev)
            return node

        def _parse_escape(self, this: Optional[exp.Expression]) -> Optional[exp.Expression]:
            """LIKE / ILIKE / SIMILAR TO ... ESCAPE E'\\': sqlglot reads the escape character
            with ``_parse_string``, which takes no ``E'...'`` (a BYTE_STRING), so the query
            was refused. Kept as written, like any ``E'...'``."""
            if (
                self._curr is not None
                and self._curr.token_type is TokenType.ESCAPE
                and self._next is not None
                and self._next.token_type is TokenType.BYTE_STRING
            ):
                self._advance(2)
                return self.expression(
                    exp.Escape(this=this, expression=self._as_written(_BYTE_STRING, self._prev))
                )
            return super()._parse_escape(this)

        # sqlglot looks a literal's token up in three maps (BYTE_STRING in the numeric and
        # primary ones, UNICODE_STRING in the string and primary ones), each a copy made
        # when the class was created, so each map that holds the token type is overridden.
        NUMERIC_PARSERS = {
            **Postgres.Parser.NUMERIC_PARSERS,
            TokenType.BYTE_STRING: lambda self, token: self._as_written(_BYTE_STRING, token),
        }
        STRING_PARSERS = {
            **Postgres.Parser.STRING_PARSERS,
            TokenType.UNICODE_STRING: lambda self, token: self._as_written(_UNICODE_STRING, token),
        }
        PRIMARY_PARSERS = {
            **Postgres.Parser.PRIMARY_PARSERS,
            TokenType.BYTE_STRING: NUMERIC_PARSERS[TokenType.BYTE_STRING],
            TokenType.UNICODE_STRING: STRING_PARSERS[TokenType.UNICODE_STRING],
        }

    class Generator(_KeptParameters, Postgres.Generator):
        MULTI_ARG_DISTINCT = True  # string_agg(DISTINCT x, ',') as written, not a CASE
        TRANSFORMS = {
            **Postgres.Generator.TRANSFORMS,
            exp.CurrentTime: lambda *_: "CURRENT_TIME",  # sqlglot's CURRENT_TIME() is refused
            exp.JSONExtract: lambda self, e: self.binary(e, "->"),
            exp.JSONExtractScalar: lambda self, e: self.binary(e, "->>"),
            exp.Pow: lambda self, e: self.binary(e, "^"),  # POWER() is a call, read as one
            _InetContainsOrEquals: lambda self, e: self.binary(e, ">>="),
            _InetContainedByOrEquals: lambda self, e: self.binary(e, "<<="),
        }

        def normalize_func(self, name: str) -> str:
            """A quoted name as written: ``"Func"(a)`` calls another function than ``"FUNC"(a)``."""
            return name if name.startswith('"') else super().normalize_func(name)

        def create_sql(self, expression: exp.Create) -> str:
            """A CREATE PROCEDURE's ``BEGIN ATOMIC ... END`` body (``_ATOMIC_BODY``) written
            so, after the header: sqlglot wrote ``AS BEGIN``, which PostgreSQL refuses (AS
            takes the body as a string)."""
            body = expression.args.get("expression")
            if not (isinstance(body, exp.Block) and body.meta.get(_ATOMIC_BODY)):
                return super().create_sql(expression)
            header = expression.copy()
            header.set("expression", None)
            header.set("begin", None)
            return f"{super().create_sql(header)} BEGIN ATOMIC{self.sep()}{self.sql(body)}"

        # A kept literal goes through _replace_line_breaks as sqlglot's own string renders
        # do (escape_str): pretty mode indents every line of a nested expression, and a
        # newline inside the literal would get those spaces in its value.
        def bytestring_sql(self, expression: exp.ByteString) -> str:
            written = expression.meta.get(_WRITTEN)
            if isinstance(written, str):
                return self._replace_line_breaks(written)
            return super().bytestring_sql(expression)

        def unicodestring_sql(self, expression: exp.UnicodeString) -> str:
            written = expression.meta.get(_WRITTEN)
            if isinstance(written, str):
                return self._replace_line_breaks(written)
            return super().unicodestring_sql(expression)


_STRING_KINDS = (
    TokenType.STRING, TokenType.NATIONAL_STRING, TokenType.RAW_STRING, TokenType.HEREDOC_STRING,
    TokenType.BIT_STRING, TokenType.HEX_STRING,
)
_PSYCOPG_PARAMETER = re.compile(r"%(?:\(\w+\))?s\b")


def _values_and_calls(sql: str, tree: exp.Expression) -> "Counter[str]":
    """The literals and parameters of a PostgreSQL ``sql``, and the functions its parsed
    ``tree`` calls. An interval's unit is part of its literal (``INTERVAL '1' day`` is written
    ``INTERVAL '1 DAY'``)."""
    found = Counter(
        f"{name}()" for node in tree.walk() for name in node.meta.get(_CALLED, ())
    )
    tokens = _tokenized(sql, _PostgresQueryDialect)
    for before, token, after in zip([None, *tokens], tokens, [*tokens[1:], None]):
        kind, text = token.token_type, token.text
        last = before.token_type if before is not None else None
        if last is TokenType.COMMAND:
            continue  # a command's text, kept as written
        if kind in _STRING_KINDS:
            if last is TokenType.INTERVAL:
                unit = after.text.upper() if after is not None else ""
                text = f"{text} {unit}" if unit in Postgres.VALID_INTERVAL_UNITS else text
                text = text.upper()
            found[f"'{text}'"] += 1
        elif kind in _KEPT_KINDS:
            found[sql[token.start : token.end + 1]] += 1
        elif kind is TokenType.NUMBER and last is not TokenType.PARAMETER:
            found[f"0.{text}" if last is TokenType.DOT else text] += 1
        elif kind is TokenType.PLACEHOLDER:
            found["?"] += 1
        elif kind is TokenType.PARAMETER or (
            kind is TokenType.COLON and after is not None and after.token_type is TokenType.VAR
        ):
            found[text + (after.text if after is not None else "")] += 1
        elif kind is TokenType.MOD and (psycopg := _PSYCOPG_PARAMETER.match(sql, token.start)):
            found[psycopg.group()] += 1
    return found


def _name_after_number(sql: str) -> bool:
    """Whether a name follows a number of ``sql`` with nothing between them (``SELECT 1as x``):
    PostgreSQL 14 reads the two, and later versions and Aurora DSQL refuse the text."""
    return any(
        token.token_type is TokenType.NUMBER
        and _is_name_char(sql[token.end + 1 : token.end + 2])
        for token in _tokenized(sql, _PostgresQueryDialect)
    )


def _rewrite_difference_warning(
    sql: str, original: exp.Expression, written: str, converted: str
) -> "Optional[QueryWarning]":
    """The MANUAL note when a PostgreSQL statement does not keep its literals, parameters and
    function calls as sqlglot writes it: ``original`` is ``sql`` as parsed, ``written`` that
    tree's text before any rewrite, so nothing the converter changes on purpose is named.
    ``converted`` is the text after them: a rewrite may write a lost one itself (an identity's
    MINVALUE)."""

    def read(text: str, unread: exp.Expression) -> exp.Expression:
        """``text`` parsed, or ``unread`` where sqlglot cannot (an identity's CACHE)."""
        try:
            return sqlglot.parse_one(text, read=_PostgresQueryDialect)
        except sqlglot.errors.SqlglotError:
            return unread

    kept = read(written, original)
    source, before = _values_and_calls(sql, original), _values_and_calls(written, kept)
    lost, gained = source - before, before - source
    if lost or gained:
        after = _values_and_calls(converted, read(converted, kept))
        lost, gained = lost & (source - after), gained & (after - source)
    if not lost and not gained:
        return None
    sentences = [
        f"{', '.join(list(found)[:5])} {'is' if len(found) == 1 else 'are'} {what}."
        for found, what in ((lost, "missing"), (gained, "new"))
        if found
    ]
    return QueryWarning(
        code=CODE_REWRITE_DIFFERENCE,
        classification=Classification.MANUAL,
        message=(
            "The converter changed one part of this statement and had to write the rest again, "
            f"and the result differs from yours: {' '.join(sentences)} Compare the two "
            "statements, and correct the converted one before you use it."
        ),
    )


def _statement_spans(tokens: "Sequence[Token]") -> "list[tuple[int, int]]":
    """The ``[start, end)`` token ranges of the statements ``tokens`` hold, split on each
    semicolon outside parentheses (a block's ``BEGIN; ...; COMMIT`` is three)."""
    spans, start, depth = [], 0, 0
    for index, token in enumerate(tokens):
        if token.token_type is TokenType.L_PAREN:
            depth += 1
        elif token.token_type is TokenType.R_PAREN:
            depth = max(depth - 1, 0)
        elif token.token_type is TokenType.SEMICOLON and depth == 0:
            if index > start:
                spans.append((start, index))
            start = index + 1
    if start < len(tokens):
        spans.append((start, len(tokens)))
    return spans


def _create_index_at(tokens: "Sequence[Token]", start: int, end: int) -> Optional[int]:
    """Where the INDEX of the statement ``tokens[start:end]`` is when it is a CREATE [UNIQUE]
    INDEX, else ``None``."""
    at = start + (2 if end - start > 2 and tokens[start + 1].token_type is TokenType.UNIQUE else 1)
    if (
        at < end
        and tokens[start].token_type is TokenType.CREATE
        and tokens[at].token_type is TokenType.INDEX
    ):
        return at
    return None


# What a CREATE names whose body holds statements of its own, and the other objects it names
# first, which tell it is not one (CREATE INDEX trigger ON t (a) is an index).
_STORED_PROGRAMS = frozenset({"PROCEDURE", "FUNCTION", "TRIGGER", "EVENT"})
_CREATED_OBJECTS = frozenset({"INDEX", "TABLE", "VIEW", "SEQUENCE"})


def _stored_program_at(words: "Sequence[str]") -> Optional[int]:
    """Where a statement's keywords (:func:`_keywords`) name the kind of stored program it
    defines -- CREATE [OR REPLACE] [DEFINER = user] [AGGREGATE | CONSTRAINT] PROCEDURE /
    FUNCTION / TRIGGER / EVENT -- or ``None``. Only the statement's head tells: ``CREATE
    DATABASE function`` is a database."""
    if not words or words[0] != "CREATE":
        return None
    at = 3 if list(words[1:3]) == ["OR", "REPLACE"] else 1
    if list(words[at:at + 1]) == ["DEFINER"]:
        # Past the user's name, whose words are no kind: DEFINER = root@localhost.
        for index in range(at + 1, len(words)):
            if words[index] in _STORED_PROGRAMS:
                return index
            if words[index] in _CREATED_OBJECTS:
                return None
        return None
    at += 1 if list(words[at:at + 1]) in (["AGGREGATE"], ["CONSTRAINT"]) else 0
    return at if at < len(words) and words[at] in _STORED_PROGRAMS else None


def _defines_stored_program(words: "Sequence[str]") -> bool:
    """Whether a statement's keywords define a stored program (:func:`_stored_program_at`)."""
    return _stored_program_at(words) is not None


def _outer_keywords(tokens: "Sequence[Token]") -> "list[str]":
    """:func:`_keywords`, those in parentheses blanked too: a stored program's header without
    its parameters' names, types and defaults."""
    words, depth = _keywords(tokens), 0
    for index, token in enumerate(tokens):
        depth -= token.token_type is TokenType.R_PAREN
        if depth > 0:
            words[index] = ""
        depth += token.token_type is TokenType.L_PAREN
    return words


def _word_pair_at(words: "Sequence[str]", first: str, second: str) -> Optional[int]:
    """Where ``first`` followed by ``second`` is in ``words``, or ``None``."""
    pairs = zip(words, words[1:])
    return next((i for i, pair in enumerate(pairs) if pair == (first, second)), None)


class _RoutineHeader(NamedTuple):
    """What a PostgreSQL CREATE FUNCTION / PROCEDURE's header says (:func:`_routine_header`)."""

    language: str  # LANGUAGE's name in lower case, "" for none
    # Each SET name = value (or TO value): the parameter in lower case, and its first value.
    settings: "list[tuple[str, Optional[Token]]]"
    body: Optional[int]  # where a RETURN or BEGIN ATOMIC body starts, None for any other


def _routine_header(tokens: "Sequence[Token]", at: int) -> _RoutineHeader:
    """The LANGUAGE and SET clauses of the PostgreSQL function or procedure ``tokens`` define,
    its kind at ``at``. PostgreSQL takes them in any order, after an AS '...' body too, but
    before a RETURN or BEGIN ATOMIC one. A name is no clause: the routine's own, a parameter's
    (``f(language text)``) or a returned type's."""
    words = _outer_keywords(tokens)
    language, settings, body = "", [], None
    index = at + 2
    while index + 1 < len(tokens):
        word, before = words[index], tokens[index - 1]
        if word in ("RETURN", "BEGIN"):
            body = index
            break
        named = before.token_type is TokenType.DOT or words[index - 1] in ("RETURNS", "SETOF")
        if word == "LANGUAGE" and not named:
            # Its first word: sqlglot's tokenizer reads "sql SECURITY" as one token.
            language = (tokens[index + 1].text.lower().split() or [""])[0]
            index += 1
        elif word == "SET" and not named:
            end = index + 1
            while end + 2 < len(tokens) and tokens[end + 1].token_type is TokenType.DOT:
                end += 2
            name = "".join(token.text for token in tokens[index + 1 : end + 1]).lower()
            if end + 1 < len(tokens) and tokens[end + 1].text.upper() in ("=", "TO"):
                settings.append((name, tokens[end + 2] if end + 2 < len(tokens) else None))
            index = end
        index += 1
    return _RoutineHeader(language, settings, body)


def _postgres_program_warnings(tokens: "Sequence[Token]") -> "list[str]":
    """Why Aurora DSQL refuses the PostgreSQL CREATE AGGREGATE, CREATE EVENT TRIGGER, trigger on
    TRUNCATE, or function or procedure in a language other than SQL and PL/pgSQL that
    ``tokens`` are, with what to do instead: the texts Evaluation gives it. Empty for any
    other statement."""
    from dsql_migrator.core.assessor import (
        truncate_trigger_finding_texts,
        unsupported_routine_finding_texts,
    )

    words = _outer_keywords(tokens)
    aggregate = 3 if words[1:3] == ["OR", "REPLACE"] else 1
    if words[:1] == ["CREATE"] and words[aggregate : aggregate + 1] == ["AGGREGATE"]:
        return [" ".join(unsupported_routine_finding_texts("aggregate"))]
    at = _stored_program_at(words)
    if at is None:
        return []
    if words[at] == "EVENT":
        return [_EVENT_TRIGGER_NOTE]
    if words[at] == "TRIGGER":
        on = next((i for i in range(at + 2, len(words)) if words[i] == "ON"), len(words))
        events = range(at + 3, on)
        if any(words[i] == "TRUNCATE" and words[i - 1] in _TRIGGER_EVENT_BEFORE for i in events):
            return [" ".join(truncate_trigger_finding_texts())]
        return []
    language = _routine_header(tokens, at).language
    if language in ("", "sql", "plpgsql"):
        return []
    return [" ".join(unsupported_routine_finding_texts(f"LANGUAGE {language} {words[at].lower()}"))]


_EVENT_TRIGGER_NOTE = (
    "Aurora DSQL has no event triggers and refuses CREATE EVENT TRIGGER (0A000), so nothing "
    "there runs its function when a schema changes. Leave it out: run that logic in the script "
    "or pipeline that changes the schema."
)
# The words a trigger's event follows: BEFORE TRUNCATE, INSERT OR TRUNCATE. After OF or ON the
# word is a name.
_TRIGGER_EVENT_BEFORE = ("BEFORE", "AFTER", "OR")


def _mysql_routines(tokens: "Sequence[Token]") -> "list[str]":
    """The kinds of stored routine the MySQL statements of ``tokens`` define, each once:
    "stored procedure", "function". Not a loadable function (CREATE FUNCTION f RETURNS STRING
    SONAME 'lib.so'), which has no parameter list and no body: it is a C library's."""
    words = _keywords(tokens)
    found: list[str] = []
    for start, end in _statement_spans(tokens):
        at = _stored_program_at(words[start:end])
        kind = words[start + at] if at is not None else ""
        if kind not in ("PROCEDURE", "FUNCTION") or (
            "SONAME" in words[start:end]
            and all(token.token_type is not TokenType.L_PAREN for token in tokens[start:end])
        ):
            continue
        found.append("stored procedure" if kind == "PROCEDURE" else "function")
    return list(dict.fromkeys(found))


def _stored_routine_warnings(sql: str) -> "list[QueryWarning]":
    """A MANUAL note per kind of stored routine a MySQL source's ``sql`` defines, whether its
    body could be read or not: the converted statements of the body are still MySQL's
    procedural SQL (``CREATE PROCEDURE p() AS BEGIN ... END``), which Aurora DSQL does not run.
    What to do is Evaluation's advice for the routine."""
    if "CREATE" not in sql.upper():
        return []
    from dsql_migrator.core.assessor import routine_finding_texts

    return [
        QueryWarning(
            code=CODE_STORED_PROGRAM,
            classification=Classification.MANUAL,
            message=(
                f"Aurora DSQL does not run a MySQL {noun}: its body is written in MySQL's "
                f"procedural SQL. {routine_finding_texts(noun, is_postgres=False)[1]} To convert "
                "the SQL statements of its body, convert each one on its own here."
            ),
        )
        for noun in _mysql_routines(_tokenized(sql, _MySqlQueryDialect))
    ]


# A stored program body's compound statements on a MySQL source, by the word after END that
# closes each: IF ... END IF, LOOP / WHILE / REPEAT ... END LOOP / WHILE / REPEAT, and CASE ...
# END CASE (MySQL's CASE statement). BEGIN ... END and a CASE expression end with END alone. A
# PostgreSQL body (BEGIN ATOMIC) holds SQL statements only: there loop, while and repeat are
# names, and every CASE is an expression.
_COMPOUND_CLOSERS = frozenset({"IF", "LOOP", "WHILE", "REPEAT", "CASE"})
# A CASE expression among what a body opened (_program_end): it ends with END alone.
_CASE_EXPRESSION = "CASE expression"
# The words a BEGIN, CASE, IF, ... in a stored program's header follows as a name or an
# expression's word, not as its body's first word: SELECT begin, RETURN CASE ..., AS begin,
# ON begin (a table), SET search_path TO begin, ...
_BEFORE_A_NAME = frozenset({
    "SELECT", "FROM", "WHERE", "SET", "RETURN", "RETURNS", "AND", "OR", "NOT", "XOR", "BY",
    "ON", "AS", "TO", "INTO", "WHEN", "THEN", "ELSE", "LIKE", "IN", "IS", "JOIN", "DISTINCT",
    "VALUES", "UPDATE", "TABLE", "HAVING", "CALL", "DEFAULT", "BETWEEN", "USING", "LIMIT",
    "INTERVAL", "FOLLOWS", "PRECEDES", "LANGUAGE", "OF", "ALL", "ANY", "EXISTS",
})

# The words a one-statement body starts with (a stored program with no BEGIN ... END): once
# one has started the body, its header is over, so a later word (MySQL's bare alias
# ``MIN(x) begin``, ``RETURN CASE begin WHEN ...``) opens nothing. On PostgreSQL such a body is
# RETURN alone (SET there is a header clause, as in ``SET search_path = ... BEGIN ATOMIC``).
_ONE_STATEMENT_BODY = {
    True: frozenset({
        "SELECT", "SET", "RETURN", "CALL", "REPLACE", "WITH", "VALUES", "INSERT", "UPDATE",
        "DELETE", "SIGNAL", "RESIGNAL",
    }),
    False: frozenset({"RETURN"}),
}
# The words a trigger's event follows (BEFORE INSERT, AFTER UPDATE, INSERT OR DELETE, ...),
# where INSERT, UPDATE or DELETE is no statement.
_TRIGGER_EVENT_AFTER = frozenset({"BEFORE", "AFTER", "OR", "OF", "INSTEAD"})

# A statement's place (_span_places): a top-level one, the converter's to write as Aurora DSQL
# takes it; a stored program's (its definition, or its body's); or one after a program whose
# body's end the converter could not tell, which may be either.
_TOP, _BODY, _UNREAD = "top", "body", "unread"


def _opens_compound(tokens: "Sequence[Token]", words: "Sequence[str]", index: int, stop: int) -> bool:
    """Whether the IF, LOOP, WHILE or REPEAT at ``index`` (where a MySQL body's statement
    starts, its statement ending at ``stop``) opens a compound statement: a LOOP or WHILE
    does; a REPEAT not followed by a parenthesis (MySQL's REPEAT() function); an IF whose
    condition ends with THEN, outside parentheses and any CASE in it, before a WHEN, ELSE or
    END (CASE ... THEN IF(a, b, c) ELSE ... END holds MySQL's IF() function)."""
    word = words[index]
    if word in ("LOOP", "WHILE"):
        return True
    if word == "REPEAT":
        return index + 1 < stop and tokens[index + 1].token_type is not TokenType.L_PAREN
    if word != "IF":
        return False
    depth = cases = 0
    for later in range(index + 1, stop):
        kind = tokens[later].token_type
        if kind is TokenType.L_PAREN:
            depth += 1
        elif kind is TokenType.R_PAREN:
            depth -= 1
            if depth < 0:
                return False
        elif tokens[later - 1].token_type is TokenType.DOT:
            continue  # a column's name: NEW.end, t.then
        elif depth == 0:
            if words[later] == "CASE":
                cases += 1
            elif cases:
                if words[later] == "END":
                    cases -= 1
            elif words[later] == "THEN":
                return True
            elif words[later] in ("WHEN", "ELSE", "END"):
                return False
    return False


def _starts_body(tokens: "Sequence[Token]", words: "Sequence[str]", index: int) -> bool:
    """Whether the word at ``index``, outside parentheses in a stored program's header (its
    definition before the body's first word), can be its body's first word: not after a
    comma, an operator or a dot, nor after SELECT, RETURN, ... (:data:`_BEFORE_A_NAME`), where
    it is a name or an expression's word (MySQL's ``SELECT begin, end``)."""
    before = tokens[index - 1]
    if before.token_type in (TokenType.R_PAREN, TokenType.COLON, *_NO_KEYWORD_TOKENS):
        return True
    return re.fullmatch(r"\w+", before.text) is not None and words[index - 1] not in _BEFORE_A_NAME


def _handler_statement(
    tokens: "Sequence[Token]", words: "Sequence[str]", index: int, stop: int
) -> int:
    """Where the statement of the MySQL ``DECLARE ... HANDLER FOR <condition>, ...`` at
    ``index`` (its statement ending at ``stop``) starts, after its conditions: SQLSTATE
    [VALUE] 'xxxxx', NOT FOUND, an error number, SQLWARNING, a condition's name, ...; -1 for
    a DECLARE of anything else."""
    handler = next(
        (i for i in range(index + 1, stop - 1) if words[i] == "HANDLER" and words[i + 1] == "FOR"),
        None,
    )
    if handler is None:
        return -1
    at = handler + 2
    while at < stop:
        if words[at] == "SQLSTATE":
            at += 3 if words[at + 1:at + 2] == ["VALUE"] else 2
        elif words[at:at + 2] == ["NOT", "FOUND"]:
            at += 2
        else:
            at += 1
        if at < stop and tokens[at].token_type is TokenType.COMMA:
            at += 1
            continue
        return at
    return -1


def _program_end(
    tokens: "Sequence[Token]",
    words: "Sequence[str]",
    spans: "Sequence[tuple[int, int]]",
    first: int,
    *,
    mysql: bool,
) -> Optional[int]:
    """Where in ``spans`` (:func:`_statement_spans`) the stored program defined at
    ``spans[first]`` ends: the statement its body ends in. A body of one statement ends with
    the definition; a compound one goes on past the semicolons to the END that closes it:
    BEGIN ... END (MySQL's, PostgreSQL's BEGIN ATOMIC) and, on a MySQL source (``mysql``), IF
    ... END IF, CASE ... END CASE, LOOP / WHILE / REPEAT ... END LOOP / WHILE / REPEAT, with a
    label or not, each nested in another as deep as it goes; a CASE expression ends with END.
    ``None`` when the end cannot be told: an END that closes another kind of statement, or
    none, or no end before the SQL's.

    A BEGIN or a compound statement opens only outside parentheses, where a statement starts:
    the body's first word in the header, or a word after a semicolon, a label's colon, its
    block's BEGIN [ATOMIC], LOOP or REPEAT, an IF's or a CASE statement's THEN or ELSE, a
    WHILE's DO, or a handler's conditions. Anywhere else it is a name, as an END that closes
    no CASE expression is: ``f(begin date)``, ``SELECT begin, end FROM t``, ``SET end = 1``,
    PostgreSQL's ``CASE WHEN i > 0 THEN loop ELSE 0 END``."""
    start, end = spans[first]
    # Past the program's name, so neither a name (a function named loop) nor IF NOT EXISTS
    # opens anything.
    at = start + _stored_program_at(words[start:end]) + 1
    if words[at:at + 3] == ["IF", "NOT", "EXISTS"]:
        at += 3
    at += 1
    while at + 1 < end and tokens[at].token_type is TokenType.DOT:
        at += 2
    # What the body opened and has not closed, innermost last: BEGIN, IF, LOOP, WHILE,
    # REPEAT, CASE (MySQL's CASE statement) or a CASE expression.
    opened: list[str] = []
    for place in range(first, len(spans)):
        begin, stop = spans[place]
        # The header: the definition before its body's first word.
        header = place == first
        depth = 0
        index = at if header else begin
        # Where the next statement starts: this one's first word, after a semicolon.
        lead_at = -1 if header else begin
        while index < stop:
            word = words[index]
            kind = tokens[index].token_type
            if index > begin and tokens[index - 1].token_type is TokenType.DOT:
                index += 1  # a qualified name's part: NEW.end, t.begin
                continue
            inner = opened[-1] if opened else ""
            lead = depth == 0 and (
                index == lead_at or tokens[index - 1].token_type is TokenType.COLON
            )
            starts = lead or (header and depth == 0 and _starts_body(tokens, words, index))
            if kind is TokenType.L_PAREN:
                depth += 1
            elif kind is TokenType.R_PAREN:
                depth -= 1
            elif word == "END":
                closes = words[index + 1] if index + 1 < stop else ""
                if mysql and closes in _COMPOUND_CLOSERS:
                    if not opened or opened.pop() != closes:
                        return None
                    index += 2
                    continue
                if lead:
                    if inner != "BEGIN":
                        return None
                    opened.pop()
                elif inner == _CASE_EXPRESSION:
                    opened.pop()
            elif word == "BEGIN" and starts and not (
                # A call, begin(...), or a qualified name.
                index + 1 < len(tokens)
                and tokens[index + 1].token_type in (TokenType.L_PAREN, TokenType.DOT)
            ):
                opened.append(word)
                header = False
                lead_at = index + (2 if words[index + 1:index + 2] == ["ATOMIC"] else 1)
            elif word == "CASE":
                opened.append("CASE" if mysql and starts else _CASE_EXPRESSION)
                header = header and not (mysql and starts)
            elif (
                mysql
                and word in ("IF", "LOOP", "WHILE", "REPEAT")
                and starts
                and _opens_compound(tokens, words, index, stop)
            ):
                opened.append(word)
                header = False
                if word in ("LOOP", "REPEAT"):
                    lead_at = index + 1
            elif (
                header
                and starts
                and word in _ONE_STATEMENT_BODY[mysql]
                and words[index - 1] not in _TRIGGER_EVENT_AFTER
            ):
                header = False  # a one-statement body: nothing after this word opens a block
            elif depth == 0 and (
                (word in ("THEN", "ELSE") and inner in ("IF", "CASE"))
                or (word == "DO" and inner == "WHILE")
            ):
                lead_at = index + 1
            elif mysql and lead and word == "DECLARE":
                lead_at = _handler_statement(tokens, words, index, stop)
            index += 1
        if not opened:
            return place
    return None


def _span_places(tokens: "Sequence[Token]", *, mysql: bool) -> "list[tuple[int, int, str]]":
    """Each statement of ``tokens`` (its span, :func:`_statement_spans`) and its place:
    ``_TOP``; ``_BODY`` for a stored program's definition (:func:`_defines_stored_program`)
    and each statement of its body to the one it ends in (:func:`_program_end`, ``mysql``:
    whether the source is MySQL), which run when the program runs; ``_UNREAD`` for each
    statement after a program whose end the converter could not tell, which may be the
    body's or the next statements."""
    words = _keywords(tokens)
    spans = _statement_spans(tokens)
    places: list[tuple[int, int, str]] = []
    place = 0
    while place < len(spans):
        start, end = spans[place]
        if not _defines_stored_program(words[start:end]):
            places.append((start, end, _TOP))
            place += 1
            continue
        last = _program_end(tokens, words, spans, place, mysql=mysql)
        if last is None:
            places.append((start, end, _BODY))
            places.extend((begin, stop, _UNREAD) for begin, stop in spans[place + 1:])
            break
        places.extend((begin, stop, _BODY) for begin, stop in spans[place:last + 1])
        place = last + 1
    return places


def _index_statements(
    tokens: "Sequence[Token]", *, mysql: bool
) -> "list[tuple[int, int, int, str]]":
    """The ``(start, end, at, place)`` of each CREATE [UNIQUE] INDEX statement of ``tokens``
    (its span, its INDEX and its place, :func:`_span_places`), in order."""
    return [
        (start, end, at, place)
        for start, end, place in _span_places(tokens, mysql=mysql)
        if (at := _create_index_at(tokens, start, end)) is not None
    ]


def _create_index_statements(
    tokens: "Sequence[Token]", *, mysql: bool
) -> "list[tuple[int, int, int]]":
    """The ``(start, end, at)`` of each top-level CREATE [UNIQUE] INDEX statement of ``tokens``
    (:func:`_index_statements`), in order: the ones the converter writes as Aurora DSQL takes
    them. Not one in a stored program's body, which runs when the program runs and is left as
    written, nor one after a program whose body's end the converter could not tell
    (:func:`_program_end`), which is noted. :func:`_create_indexes_of` finds the same ones in
    the parsed statement."""
    return [
        (start, end, at)
        for start, end, at, place in _index_statements(tokens, mysql=mysql)
        if place == _TOP
    ]


def _mark_statement_places(tree: exp.Expression, sql: str, read: Any, *, mysql: bool) -> None:
    """Each CREATE, command, SET and transaction statement (BEGIN, COMMIT, ROLLBACK) of
    ``tree``, read from ``sql``, marked with its place (``_STATEMENT_PLACE``,
    :func:`_span_places`), by where the parser read it
    (``_STATEMENT_AT``). sqlglot puts a stored program body's statements in the program
    (a MySQL procedure's, and the statements after its END too) or after it (a program it read
    only as written), so the place comes from the SQL, not the tree. One not top-level is also
    marked with its program (``_STATEMENT_PROGRAM``; after a body whose end is not known, the
    program before it), a BEGIN [WORK] there as a block's (``_BLOCK_BEGIN``), as
    :func:`_program_end` reads it, and one kept as written that holds START TRANSACTION (an
    event's or a labelled block's first statement) as opening one (``_OPENS_TRANSACTION``). SQL that defines no stored program is left unmarked: each
    statement is top-level (:func:`_is_top_statement`)."""
    from bisect import bisect_right

    if "CREATE" not in sql.upper():
        return
    tokens = _tokenized(sql, read)
    places = _span_places(tokens, mysql=mysql)
    if all(place == _TOP for _start, _end, place in places):
        return
    starts = [tokens[start].start for start, _end, _place in places]
    words = _keywords(tokens)
    programs: list[Optional[int]] = []
    program: Optional[int] = None
    for start, end, place in places:
        if place != _TOP and _defines_stored_program(words[start:end]):
            program = tokens[start].start
        programs.append(None if place == _TOP else program)
    for node in tree.find_all(
        exp.Create, exp.Command, exp.Set, exp.Transaction, exp.Commit, exp.Rollback
    ):
        at = node.meta.get(_STATEMENT_AT)
        if not isinstance(at, int):
            continue
        index = max(bisect_right(starts, at) - 1, 0)
        node.meta[_STATEMENT_PLACE] = places[index][2]
        if programs[index] is None:
            continue
        node.meta[_STATEMENT_PROGRAM] = programs[index]
        if isinstance(node, exp.Command) and any(
            words[token:token + 2] == ["START", "TRANSACTION"]
            for token in range(places[index][0], places[index][1])
            if tokens[token].start >= at
        ):
            node.meta[_OPENS_TRANSACTION] = True
        if isinstance(node, exp.Transaction) and sql[at:at + 5].upper() == "BEGIN":
            node.meta[_BLOCK_BEGIN] = True


def _is_top_statement(node: exp.Expression) -> bool:
    """Whether ``node`` is a top-level statement (:func:`_mark_statement_places`); one never
    marked is."""
    return node.meta.get(_STATEMENT_PLACE, _TOP) == _TOP


def _create_indexes_of(tree: exp.Expression) -> "list[exp.Create]":
    """The parsed CREATE [UNIQUE] INDEX statements :func:`_create_index_statements` finds in
    the SQL, in order (:func:`_mark_statement_places`)."""
    found = [
        create
        for create in tree.find_all(exp.Create)
        if str(create.args.get("kind") or "").upper() == "INDEX"
        and isinstance(create.this, exp.Index)
        and _is_top_statement(create)
    ]
    return sorted(found, key=lambda create: create.meta.get(_STATEMENT_AT, 0))


def _index_label(tokens: "Sequence[Token]", words: "Sequence[str]", end: int, at: int) -> str:
    """A CREATE INDEX statement's index as the notes name it: its name (before ON, or MySQL's
    USING BTREE before it), or ``ON t`` for one without (``at``: its INDEX; ``end``: its end)."""
    head = at + 1
    while head + 1 < end and words[head] in ("CONCURRENTLY", "ASYNC") and words[head + 1] != "ON":
        head += 1
    if words[head:head + 3] == ["IF", "NOT", "EXISTS"]:
        head += 3
    on = next(
        (i for i in range(head, end) if tokens[i].token_type in (TokenType.ON, TokenType.USING)),
        end,
    )
    if on > head:
        return "".join(token.text for token in tokens[head:on])
    return f"ON {tokens[on + 1].text}" if on + 1 < end else "the index"


def _unread_index_notes(tokens: "Sequence[Token]", *, mysql: bool) -> "list[QueryWarning]":
    """The MANUAL notes on each CREATE INDEX after a stored program whose body's end the
    converter could not tell (:func:`_program_end`), left as written
    (:func:`_with_unread_indexes`): it may be the body's, which runs when the program runs, or
    the next statement, which Aurora DSQL refuses as written; and, when one names a schema
    (``CREATE INDEX s.ix``), the note a top-level one gets (:data:`_QUALIFIED_INDEX_NAME`)."""
    words = _keywords(tokens)
    unread: list[str] = []
    qualified = False
    for _start, end, at, place in _index_statements(tokens, mysql=mysql):
        if place == _UNREAD:
            unread.append(_index_label(tokens, words, end, at))
            on = next((i for i in range(at, end) if tokens[i].token_type is TokenType.ON), end)
            qualified = qualified or any(
                tokens[i].token_type is TokenType.DOT for i in range(at, on)
            )
    if not unread:
        return []
    statements, is_, it = (
        ("statement", "is", "it") if len(unread) == 1 else ("statements", "are", "each")
    )
    notes = [
        "The converter could not tell where the stored program's body ends, so the CREATE "
        f"INDEX {statements} for {', '.join(unread)} after its start {is_} left as written. In "
        "the body, an index is created when the program runs. After it, Aurora DSQL takes an "
        "index only as CREATE INDEX ASYNC, without CONCURRENTLY, USING, ASC / DESC, COLLATE, an "
        "operator class, WITH (...) or TABLESPACE (and from MySQL without ALGORITHM, LOCK or a "
        f"prefix length): write {it} so by hand."
    ]
    if qualified:
        notes.append(_QUALIFIED_INDEX_NAME)
    return [
        QueryWarning(code=CODE_INDEX_FORM, classification=Classification.MANUAL, message=note)
        for note in notes
    ]


# What a CREATE INDEX after a stored program whose body's end the converter could not tell is
# parsed as (_without_unread_indexes): a statement sqlglot reads in either dialect, whatever the
# one it stands for holds, for that one to be written again as the source wrote it.
_UNREAD_INDEX = "CREATE INDEX unread ON unread (unread)"


def _without_unread_indexes(sql: str, read: Any, *, mysql: bool) -> "tuple[str, list[str]]":
    """``sql`` with each CREATE [UNIQUE] INDEX statement after a stored program whose body's
    end the converter could not tell (``_UNREAD``, :func:`_index_statements`) parsed as
    :data:`_UNREAD_INDEX`, and those statements as the source wrote them, in order, for
    :func:`_with_unread_indexes` to write again: left as written, as their note says
    (:func:`_unread_index_notes`). Its CONCURRENTLY ASYNC, a name "concurrently" or s.ix, or an
    ON ONLY ... TABLESPACE sqlglot cannot read, was written otherwise or not at all."""
    if "INDEX" not in sql.upper():
        return sql, []
    tokens = _tokenized(sql, read)
    statements = [
        (tokens[start].start, tokens[end - 1].end + 1)
        for start, end, _at, place in _index_statements(tokens, mysql=mysql)
        if place == _UNREAD
    ]
    texts = [sql[begin:stop] for begin, stop in statements]
    for begin, stop in reversed(statements):
        sql = f"{sql[:begin]}{_UNREAD_INDEX}{sql[stop:]}"
    return sql, texts


def _with_unread_indexes(
    sql: str, places: "Sequence[str]", texts: "Sequence[str]", read: Any
) -> Optional[str]:
    """The converted ``sql`` with each CREATE [UNIQUE] INDEX statement after a stored program
    whose body's end the converter could not tell written as the source wrote it (``texts``,
    :func:`_without_unread_indexes`) in place of its :data:`_UNREAD_INDEX` -- ``places``: the
    place of each of the source's CREATE INDEX statements, in order -- or ``None`` when its
    CREATE INDEX statements are not the source's."""
    if not texts:
        return sql
    tokens = _tokenized(sql, Postgres) or _tokenized(sql, read)
    spans = [
        (start, end)
        for start, end in _statement_spans(tokens)
        if _create_index_at(tokens, start, end) is not None
    ]
    if len(spans) != len(places):
        return None
    unread = [span for span, place in zip(spans, places) if place == _UNREAD]
    if len(unread) != len(texts):
        return None
    for (start, end), text in reversed(list(zip(unread, texts))):
        sql = f"{sql[:tokens[start].start]}{text}{sql[tokens[end - 1].end + 1:]}"
    return sql


def _async_index_flags(
    sql: str, read: Any, *, is_postgres: bool = True
) -> "tuple[str, list[bool]]":
    """``sql`` without the ASYNC of each Aurora DSQL ``CREATE [UNIQUE] INDEX ASYNC`` in it,
    and whether each CREATE [UNIQUE] INDEX statement had it, in order -- one flag per
    statement, none had it included. sqlglot read ASYNC as the index's name, and wrote the
    form the converter's own notes give as ``CREATE INDEX ASYNC ON ix ON T(a)``. Every
    statement of a block is read (``BEGIN; CREATE INDEX ASYNC ...; COMMIT``), and the space
    before the word goes with it. A statement in a stored program's body
    (:func:`_index_statements`) keeps only its ASYNC; one after a program whose body's end the
    converter could not tell is parsed as a stand-in before this (:func:`_without_unread_indexes`).

    ASYNC is the keyword before an index's name, IF NOT EXISTS, or -- on a PostgreSQL source,
    as Aurora DSQL reads it, naming the index itself -- ON. A MySQL index needs a name, so
    there ``CREATE INDEX async ON t (a)`` names the index async, and is kept."""
    if "INDEX" not in sql.upper():
        return sql, []
    tokens = _tokenized(sql, read)
    flags: list[bool] = []
    cuts: list[tuple[int, int]] = []
    for _start, end, at, place in _index_statements(tokens, mysql=not is_postgres):
        if (
            is_postgres
            and place == _TOP
            and at + 1 < end
            and tokens[at + 1].text.upper() == "CONCURRENTLY"
        ):
            at += 1  # CREATE INDEX CONCURRENTLY ASYNC ix: ASYNC after it
        word = tokens[at + 1] if at + 1 < end else None
        after = tokens[at + 2] if at + 2 < end else None
        written = (
            word is not None
            and after is not None
            and word.token_type is TokenType.VAR
            and word.text.upper() == "ASYNC"
            and after.token_type is not TokenType.USING
            and (is_postgres or after.token_type is not TokenType.ON)
        )
        flags.append(written)
        if written:
            gap = sql[tokens[at].end + 1:word.start]
            cuts.append((tokens[at].end + 1 if gap.isspace() else word.start, word.end + 1))
    for begin, stop in reversed(cuts):
        sql = sql[:begin] + sql[stop:]
    return sql, flags


def _without_async_index(
    sql: str, read: Any, *, is_postgres: bool = True
) -> "tuple[str, list[bool]]":
    """:func:`_async_index_flags`, its flags only when a statement had ASYNC (an empty list
    when none had it), for the converted SQL to have it again (:func:`_with_async_index`)."""
    if "ASYNC" not in sql.upper():
        return sql, []
    sql, flags = _async_index_flags(sql, read, is_postgres=is_postgres)
    return sql, (flags if any(flags) else [])


def _with_async_index(sql: str, flags: "Sequence[bool]", read: Any) -> Optional[str]:
    """The converted ``sql`` with ASYNC written again after the INDEX of each CREATE [UNIQUE]
    INDEX statement ``flags`` marks (:func:`_without_async_index`), in order -- a block may mix
    CREATE INDEX ASYNC and a plain CREATE INDEX -- or ``None`` when its CREATE INDEX statements
    are not the source's, so ASYNC has no place to be written."""
    if not any(flags):
        return sql
    tokens = _tokenized(sql, Postgres) or _tokenized(sql, read)
    heads = [
        at
        for start, end in _statement_spans(tokens)
        if (at := _create_index_at(tokens, start, end)) is not None
    ]
    if len(heads) != len(flags):
        return None
    for at, flag in reversed(list(zip(heads, flags))):
        if flag:
            place = tokens[at].end + 1
            sql = f"{sql[:place]} ASYNC{sql[place:]}"
    return sql


class _IndexParts(NamedTuple):
    """What :func:`_without_refused_index_parts` read in a statement's CREATE INDEXes."""

    # The parts left out, by their label in the INDEX_ASYNC note (_INDEX_LEFT_OUT).
    removed: "list[str]"
    # Each CREATE [UNIQUE] INDEX statement's NULLS [NOT] DISTINCT, "" for none, in order.
    nulls: "list[str]"
    # Whether each is UNIQUE, in order.
    unique: "list[bool]"
    # Its MySQL prefix key parts, written over the whole column: ix(name(10)).
    prefixes: "list[str]"
    # Whether an index's name has a schema (CREATE INDEX s.ix ON ...).
    qualified: bool
    # Each PostgreSQL CREATE [UNIQUE] INDEX statement's name when it is a quoted "concurrently"
    # right after INDEX, which sqlglot reads as the CONCURRENTLY keyword, "" for any other,
    # in order.
    named_concurrently: "list[str]"


# The labels of what a CREATE INDEX is written without, in the order the note names them.
_INDEX_LEFT_OUT = (
    "CONCURRENTLY", "ONLY", "USING btree", "USING BTREE", "USING HASH", "ASC / DESC",
    "COLLATE", "the operator class", "WITH (...)", "TABLESPACE", "ALGORITHM", "LOCK",
)


def _without_refused_index_parts(
    sql: str, read: Any, *, is_postgres: bool
) -> "tuple[str, _IndexParts]":
    """``sql`` -- without its ASYNC (:func:`_async_index_flags`) -- with each CREATE [UNIQUE]
    INDEX statement's parts sqlglot cannot read, or reads wrongly, cut before the parse, and
    what they were. Aurora DSQL refuses each one, and its index needs none (LIVE: 0A000 for
    every one): on a PostgreSQL source CONCURRENTLY, ON ONLY and TABLESPACE; on a MySQL one
    USING BTREE / HASH (before ON or after the columns; InnoDB builds a btree for either) and
    ALGORITHM / LOCK. A PostgreSQL index named with a quoted "concurrently" right after INDEX
    (or after a CONCURRENTLY cut), which sqlglot reads as the keyword, is noted for
    :func:`_rewrite_create_index` to name it again. A MySQL prefix key part ``col(10)``, which
    sqlglot read as a call of ``col()``, is the whole column, as Schema Conversion writes it.
    A PostgreSQL ``NULLS [NOT] DISTINCT``, which Aurora DSQL takes but sqlglot reads only as
    written, is cut too, and written again after the render (:func:`_with_nulls_distinct`).
    Every statement of a block is read; the space before a cut part goes with it."""
    parts = _IndexParts(
        removed=[], nulls=[], unique=[], prefixes=[], qualified=False, named_concurrently=[]
    )
    if "INDEX" not in sql.upper():
        return sql, parts
    tokens = _tokenized(sql, read)
    words = _keywords(tokens)
    cuts: list[tuple[int, int]] = []
    qualified = False

    def cut(first: int, last: int, label: str = "") -> None:
        gap = sql[tokens[first - 1].end + 1:tokens[first].start]
        begin = tokens[first - 1].end + 1 if gap.isspace() else tokens[first].start
        cuts.append((begin, tokens[last].end + 1))
        if label:
            parts.removed.append(label)

    for start, end, at in _create_index_statements(tokens, mysql=not is_postgres):
        parts.unique.append(at > start + 1)
        head = at + 1
        if is_postgres and head < end and words[head] == "CONCURRENTLY":
            cut(head, head, "CONCURRENTLY")
            head += 1
        if is_postgres:
            named = head < end and tokens[head].token_type is TokenType.IDENTIFIER
            parts.named_concurrently.append(
                tokens[head].text if named and tokens[head].text.upper() == "CONCURRENTLY" else ""
            )
        # Each token's parenthesis depth (a parenthesis at its outside's), and where the table
        # (ON), the key columns and the WHERE are, outside any parentheses.
        depths: list[int] = []
        depth = 0
        for index in range(start, end):
            kind = tokens[index].token_type
            if kind is TokenType.R_PAREN:
                depth -= 1
            depths.append(depth)
            if kind is TokenType.L_PAREN:
                depth += 1
        top = [index for index in range(head, end) if depths[index - start] == 0]
        on = next((i for i in top if tokens[i].token_type is TokenType.ON), end)
        opened = next(
            (i for i in top if i > on and tokens[i].token_type is TokenType.L_PAREN), end
        )
        closed = next(
            (i for i in top if i > opened and tokens[i].token_type is TokenType.R_PAREN), end
        )
        where = next((i for i in top if i > closed and words[i] == "WHERE"), end)
        if on < end and any(tokens[i].token_type is TokenType.DOT for i in range(head, on)):
            qualified = True
        nulls = ""
        if is_postgres:
            if on + 1 < end and tokens[on + 1].token_type is TokenType.ONLY:
                cut(on + 1, on + 1, "ONLY")
            for index in (i for i in top if closed < i < where):
                if words[index:index + 3] == ["NULLS", "NOT", "DISTINCT"]:
                    cut(index, index + 2)
                    nulls = "NULLS NOT DISTINCT"
                elif words[index:index + 2] == ["NULLS", "DISTINCT"]:
                    cut(index, index + 1)
                    nulls = "NULLS DISTINCT"
                elif words[index] == "TABLESPACE" and index + 1 < where:
                    cut(index, index + 1, "TABLESPACE")
        else:
            for index in top:
                if words[index] == "USING" and words[index + 1:index + 2] in (["BTREE"], ["HASH"]):
                    cut(index, index + 1, f"USING {words[index + 1]}")
                elif index > closed and words[index] in ("ALGORITHM", "LOCK") and index + 1 < end:
                    value = index + (2 if tokens[index + 1].token_type is TokenType.EQ else 1)
                    if value < end:
                        cut(index, value, words[index])
            named = head + (3 if words[head:head + 3] == ["IF", "NOT", "EXISTS"] else 0)
            name = tokens[named].text if named < on else ""
            for index in range(opened + 1, closed - 3):
                # A key part col(10), right inside the columns' parentheses: MySQL takes an
                # expression only in parentheses of its own.
                if (
                    depths[index - start] == 1
                    and tokens[index - 1].token_type in (TokenType.L_PAREN, TokenType.COMMA)
                    and (
                        tokens[index].token_type is TokenType.IDENTIFIER
                        or re.fullmatch(r"\w+", tokens[index].text) is not None
                    )
                    and tokens[index + 1].token_type is TokenType.L_PAREN
                    and tokens[index + 2].token_type is TokenType.NUMBER
                    and tokens[index + 3].token_type is TokenType.R_PAREN
                ):
                    cuts.append((tokens[index].end + 1, tokens[index + 3].end + 1))
                    parts.prefixes.append(
                        f"{name}({tokens[index].text}({tokens[index + 2].text}))"
                    )
        parts.nulls.append(nulls)
    for begin, stop in sorted(cuts, reverse=True):
        sql = sql[:begin] + sql[stop:]
    return sql, parts._replace(qualified=qualified)


def _with_nulls_distinct(
    sql: str, nulls: "Sequence[str]", read: Any, taken: "Optional[Sequence[bool]]" = None
) -> Optional[str]:
    """The converted ``sql`` with each CREATE [UNIQUE] INDEX statement's NULLS [NOT] DISTINCT
    (:func:`_without_refused_index_parts`) written again where Aurora DSQL takes it, after the
    columns and INCLUDE, before the WHERE, in order -- or ``None`` when its CREATE INDEX
    statements are not the source's. ``taken``: which of its CREATE INDEX statements, in
    order, ``nulls`` is of -- the source's top-level ones (:func:`_index_statements`); without
    it, the top-level ones of ``sql``."""
    if not any(nulls):
        return sql
    tokens = _tokenized(sql, Postgres) or _tokenized(sql, read)
    mysql = read is _MySqlQueryDialect
    if taken is None:
        statements = _create_index_statements(tokens, mysql=mysql)
    else:
        every = [
            (start, end, at) for start, end, at, _place in _index_statements(tokens, mysql=mysql)
        ]
        if len(every) != len(taken):
            return None
        statements = [statement for statement, its in zip(every, taken) if its]
    places: list[int] = []
    for _start, end, at in statements:
        depth, last = 0, end - 1
        for index in range(at, end):
            kind = tokens[index].token_type
            depth += (kind is TokenType.L_PAREN) - (kind is TokenType.R_PAREN)
            if depth == 0 and kind is TokenType.WHERE:
                last = index - 1
                break
        places.append(tokens[last].end + 1)
    if len(places) != len(nulls):
        return None
    for place, written in reversed(list(zip(places, nulls))):
        if written:
            sql = f"{sql[:place]} {written}{sql[place:]}"
    return sql


class _IndexRewrite(NamedTuple):
    """What :func:`_rewrite_create_index` did to a statement's parsed CREATE INDEXes."""

    # The parts left out with nothing lost, by their labels in the INDEX_ASYNC note.
    removed: "list[str]"
    # Its MANUAL notes (INDEX_FORM).
    notes: "list[QueryWarning]"
    # Whether a key list that mixed ASC and DESC lost its directions: every key is ascending.
    mixed_directions: bool
    # How many Aurora DSQL refuses when the statement runs, before any build: more than 8
    # key columns (54011), or a key of a type it cannot index, as the key's operator class
    # or its column's type in the Evaluation inventory shows.
    refused: int
    # Whether a DESC key that sorted its NULLs last is written NULLS FIRST.
    nulls_turned: bool = False


# An operator class for a type Aurora DSQL cannot index (a jsonb key, LIVE: 0A000 "datatype
# jsonb is not supported in a key" when the statement runs), and that type.
_UNINDEXABLE_OPCLASS_TYPES = {
    "jsonb_ops": "jsonb",
    "jsonb_path_ops": "jsonb",
    "bytea_ops": "bytea",
    "interval_ops": "interval",
    "timetz_ops": "time with time zone",
}

# Said after the note on an index of a non-btree method written as a btree when the type of
# a key is not known (no Evaluation inventory, or an expression key): a gin index's key is
# most often one Aurora DSQL cannot index (LIVE: USING gin over a jsonb column, written as a
# btree, is refused, 0A000 "datatype jsonb is not supported in a key"), and a hash or brin
# one may be too (PostgreSQL builds either over a jsonb, an array or an interval).
_INDEX_KEY_TYPE_UNKNOWN = (
    " The btree is built only if Aurora DSQL can index the key's type, which the converter "
    "does not know here: it refuses a json, jsonb, interval, time with time zone or bytea key "
    "when the statement runs (0A000), and a gin index's key is most often jsonb or an array, "
    "which is jsonb there. Test on target shows whether it can."
)


def _index_collation_note(listed: str, *, unique: bool) -> str:
    """The MANUAL note on an index key's COLLATE that compares otherwise than Aurora DSQL's
    C (``listed``: ``ux (email COLLATE "und-x-icu-ks-level2")``, ...), left out: in Schema
    Conversion's words on a column's collation (:func:`_pg_collation_warning`)."""
    note = (
        f"Aurora DSQL refuses a COLLATE on an index key (0A000), so it is left out of {listed}, "
        "and the index follows Aurora DSQL's C collation instead, by code point: the data "
        "migrates exactly, but ORDER BY order changes on mixed-case or accented text."
    )
    if unique:
        note += (
            " A UNIQUE index compares its keys in C too: if the collation was case- or "
            "accent-INSENSITIVE, a UNIQUE index that rejected 'Bob' beside 'bob' will now "
            "accept both. Have the application store a normalised key column (folded at "
            "write time) and index that."
        )
    return note


def _key_holder(node: exp.Expression) -> exp.Expression:
    """The node under ``node`` (``node`` itself, or a parenthesis around a key) whose ``this``
    is the key without its parentheses: PostgreSQL reads a COLLATE inside them, ``(a COLLATE
    x)``, as the key's own collation, as it reads ``a COLLATE x``."""
    while isinstance(node.this, exp.Paren):
        node = node.this
    return node


def _unindexable_key_columns(
    typed: "Sequence[tuple[str, str]]", *, is_postgres: bool
) -> "dict[str, tuple[str, str]]":
    """``{column: (label, type)}`` of the ``typed`` columns (a table's Evaluation inventory
    entry: each lower-cased name and its source type) Aurora DSQL cannot index, as Schema
    Conversion judges a key's column (:func:`unkeyable_columns`): json, jsonb, interval, time
    with time zone and bytea, so a PostgreSQL array (jsonb there) and a MySQL BLOB / BINARY /
    spatial column (bytea there) too, with the type Aurora DSQL holds: labelled ``doc jsonb``,
    or ``tags integer[], now jsonb``. A type the entry only names (a user-defined one, whose
    kind it does not hold) is not judged."""
    from dsql_migrator.core.converter import _DSQL_UNINDEXABLE_BASES, unkeyable_columns
    from dsql_migrator.core.converter_postgres import normalize_pg_base_type
    from dsql_migrator.core.models import ColumnDef, TableDef

    types = {name: kind for name, kind in typed if name and kind}
    table = TableDef(
        name="t", columns=[ColumnDef(name=name, mysql_type=kind) for name, kind in types.items()]
    )
    found: dict[str, tuple[str, str]] = {}
    for name, target in unkeyable_columns(table, is_postgres=is_postgres).items():
        base = normalize_pg_base_type(target)
        unindexable = base in _DSQL_UNINDEXABLE_BASES or base == "bytea"
        if unindexable or base.split(" ", 1)[0] == "interval":
            source = types[name]
            same = normalize_pg_base_type(source) == base
            found[name] = (f"{name} {source}" + ("" if same else f", now {target}"), base)
    return found


def _unindexable_target_columns(
    typed: "Sequence[tuple[str, str]]",
) -> "dict[str, tuple[str, str]]":
    """:func:`_unindexable_key_columns` of a table Schema Conversion's edit gave its column
    types (each lower-cased name and the type the edit's CREATE TABLE gives it, as
    :func:`parse_target_column_types` spells it: ``jsonb``, ``timetz``, ...): the columns of a
    type Aurora DSQL cannot index, labelled ``doc jsonb``."""
    from dsql_migrator.core.converter import _DSQL_UNINDEXABLE_BASES

    found: dict[str, tuple[str, str]] = {}
    for name, kind in typed:
        base = (kind or "").strip().lower()
        if base in _DSQL_UNINDEXABLE_BASES or base == "bytea" or base.split(" ", 1)[0] == "interval":
            found[name] = (f"{name} {kind}", "time with time zone" if base == "timetz" else base)
    return found


def _rewrite_create_index(
    tree: exp.Expression,
    *,
    is_postgres: bool,
    named_concurrently: "Sequence[str]" = (),
    column_types: "Sequence[tuple[str, Sequence[tuple[str, str]]]]" = (),
    edited_column_types: "Sequence[tuple[str, Sequence[tuple[str, str]]]]" = (),
) -> _IndexRewrite:
    """Each parsed CREATE [UNIQUE] INDEX statement of ``tree`` (not one in a stored program's
    body, :func:`_create_indexes_of`) without the parts Aurora DSQL refuses and its index
    needs none of (LIVE: 0A000 for each), in place, by their labels in the INDEX_ASYNC note:
    CONCURRENTLY, USING btree, ASC / DESC (a DESC key's NULLS order turned round too, so the
    btree read backward is the order the source's was -- which a key list that mixed
    directions cannot be), COLLATE "C" / POSIX / default (Aurora DSQL compares in C only), an
    operator class and WITH (...); a key's parentheses are kept. A MANUAL note, in Schema
    Conversion's words where it gives one, for what it builds another way or refuses: a
    non-btree method (hash, brin, gist, gin, spgist, ...), left out, so a btree is built
    where the key's type can be indexed; any other COLLATE, left out, so the index orders and
    a UNIQUE one compares in C; more than 8 key columns, left as written (54011; INCLUDE does
    not count); a key of a type Aurora DSQL cannot index, whose index it refuses when the
    statement runs, as the key's operator class (jsonb_path_ops, ...) or its column's type in
    ``column_types`` (the Evaluation inventory's) shows -- for a table Schema Conversion's edit
    gave other types, the edit's (``edited_column_types``, by the inventory's table name),
    which the column has on Aurora DSQL. An index named concurrently, which
    sqlglot read as the keyword, keeps its name: a MySQL one (MySQL has no CONCURRENTLY), and
    a PostgreSQL one ``named_concurrently`` gives, in order, quoted."""
    from dsql_migrator.core.assessor import _MAX_KEY_COLUMNS
    from dsql_migrator.core.converter import (
        _BTREE_METHOD_LOST,
        _BTREE_METHOD_LOST_ADVICE,
        _BTREE_ONLY,
        _BTREE_SERVES_THE_SAME,
        _BTREE_SERVES_THE_SAME_METHODS,
        _JSON_EXPRESSION_INDEX_ADVICE,
    )

    removed: list[str] = []
    same: list[str] = []
    lost: list[str] = []
    # Whether a non-btree index written as a btree has a key whose type is not known.
    method_unknown = False
    wide: list[str] = []
    collated: list[str] = []
    collated_unique = False
    by_opclass: list[str] = []
    by_type: list[str] = []
    unindexable_types: set[str] = set()
    mixed = False
    nulls_turned = False
    refused = 0
    creates = _create_indexes_of(tree)
    names = list(named_concurrently) if len(named_concurrently) == len(creates) else []
    # Each table's inventory name and its columns' types.
    inventory = _inventory_table(
        [(name, (name, tuple(typed))) for name, typed in column_types], lambda entry: entry
    )
    edited = {name: tuple(typed) for name, typed in edited_column_types}
    for place, create in enumerate(creates):
        index = create.this
        if create.args.get("concurrently"):
            name = names[place] if names else ""
            if index.this is None and (name or not is_postgres):
                # CREATE INDEX "concurrently" ON t (a) names the index, as MySQL's CREATE INDEX
                # concurrently ON t (a) does.
                index.set("this", exp.to_identifier(name or "concurrently", quoted=True))
            else:
                removed.append("CONCURRENTLY")
            create.set("concurrently", False)
        table = index.args.get("table")
        label = index.name or (f"ON {table.sql(dialect=_POSTGRES)}" if table else "")
        params = index.args.get("params")
        if not isinstance(params, exp.IndexParameters):
            continue
        using = params.args.get("using")
        method = using.name.lower() if using is not None else ""
        if method and method != "btree_index":  # Aurora DSQL's own name for its btree
            params.set("using", None)
            if method == "btree":
                removed.append("USING btree")
        if params.args.get("with_storage"):
            params.set("with_storage", False)
            removed.append("WITH (...)")
        keys = params.args.get("columns") or []
        ordered = [key for key in keys if isinstance(key, exp.Ordered)]
        # Keys of both directions: the index read backward serves neither order.
        descending = {bool(key.args.get("desc")) for key in ordered}
        mixed = mixed or len(descending | ({False} if len(ordered) < len(keys) else set())) > 1
        # The table's columns and their types, when the Evaluation inventory has it: those
        # Schema Conversion's edit gave it, else the source's.
        entry = inventory(table) if inventory is not None and isinstance(table, exp.Table) else None
        typed = None if entry is None else edited.get(entry[0], entry[1])
        if entry is not None and entry[0] in edited:
            unkeyable = _unindexable_target_columns(typed)
        else:
            unkeyable = _unindexable_key_columns(typed, is_postgres=is_postgres) if typed else {}
        typed_names = {name for name, _type in typed or ()}
        refused_types: list[str] = []
        unknown = len(ordered) < len(keys)
        for key in ordered:
            if key.args.get("desc") is not None:
                if key.args["desc"]:
                    nulls_turned = nulls_turned or not key.args.get("nulls_first")
                    key.set("nulls_first", not key.args.get("nulls_first"))
                key.set("desc", None)
                removed.append("ASC / DESC")
            holder = _key_holder(key)
            by_its_opclass = False
            if isinstance(holder.this, exp.Opclass):
                opclass = holder.this
                holder.set("this", opclass.this)
                holder = _key_holder(holder)
                refused_type = _UNINDEXABLE_OPCLASS_TYPES.get(opclass.expression.name.lower())
                if refused_type:
                    by_its_opclass = True
                    refused_types.append(refused_type)
                    unindexable_types.add(refused_type)
                    by_opclass.append(
                        f"{label or 'the index'} ({opclass.sql(dialect=_POSTGRES)}, for "
                        f"{refused_type})"
                    )
                else:
                    removed.append("the operator class")
            if isinstance(holder.this, exp.Collate):
                collate = holder.this
                written = collate.sql(dialect=_POSTGRES)
                holder.set("this", collate.this)
                if _key_collation_changes_order(collate.expression, is_postgres=is_postgres):
                    collated.append(f"{label or 'the index'} ({written})")
                    collated_unique = collated_unique or bool(create.args.get("unique"))
                else:
                    removed.append("COLLATE")
            core = _key_holder(holder).this
            column = core.name.lower() if isinstance(core, exp.Column) and not core.table else ""
            if column in unkeyable and not by_its_opclass:
                listed, refused_type = unkeyable[column]
                refused_types.append(refused_type)
                unindexable_types.add(refused_type)
                by_type.append(f"{label or 'the index'} ({listed})")
            elif column not in typed_names:
                unknown = True
        if method and method not in ("btree", "btree_index") and not refused_types:
            # An index over a type Aurora DSQL cannot index is no btree either: it is refused.
            if method in _BTREE_SERVES_THE_SAME_METHODS:
                same.append(f"{label} ({using.name})")
            else:
                lost.append(f"{label} ({using.name})")
            method_unknown = method_unknown or unknown
        if len(keys) > _MAX_KEY_COLUMNS:
            wide.append(f"{label or 'the index'} ({len(keys)} key columns)")
        if refused_types or len(keys) > _MAX_KEY_COLUMNS:
            refused += 1
    notes: list[str] = []
    if same or lost:
        found = []
        if same:
            found.append(_BTREE_SERVES_THE_SAME.format(listed=", ".join(same)))
        if lost:
            found.append(_BTREE_METHOD_LOST.format(listed=", ".join(lost)))
        notes.append(
            _BTREE_ONLY + "; ".join(found) + "." + (_BTREE_METHOD_LOST_ADVICE if lost else "")
            + (_INDEX_KEY_TYPE_UNKNOWN if method_unknown else "")
        )
    if collated:
        notes.append(_index_collation_note(", ".join(collated), unique=collated_unique))
    if wide:
        fails, its = ("fails", "its") if len(wide) == 1 else ("fail", "their")
        notes.append(
            f"Aurora DSQL refuses an index of more than {_MAX_KEY_COLUMNS} key columns when the "
            f"statement runs (error 54011), so {', '.join(wide)} {fails} there: {its} key "
            f"columns are left as written. Keep at most {_MAX_KEY_COLUMNS} key columns, the "
            "most selective first. Columns in INCLUDE (...) do not count toward the limit."
        )
    if by_opclass or by_type:
        found = []
        if by_opclass:
            is_, its, fails = (
                ("is", "its", "it fails") if len(by_opclass) == 1 else ("are", "their", "they fail")
            )
            found.append(
                f"{', '.join(by_opclass)} {is_} over one, as {its} operator class shows, so "
                f"{fails} there"
            )
        if by_type:
            is_, fails = ("is", "it fails") if len(by_type) == 1 else ("are", "they fail")
            found.append(f"{', '.join(by_type)} {is_} over one, so {fails} there")
        notes.append(
            "Aurora DSQL cannot index json, jsonb, interval, time with time zone or bytea "
            "columns, and refuses such an index when the statement runs (0A000): "
            + "; ".join(found) + "."
            + (_JSON_EXPRESSION_INDEX_ADVICE if unindexable_types & {"json", "jsonb"} else "")
        )
    return _IndexRewrite(
        removed=removed,
        notes=[
            QueryWarning(code=CODE_INDEX_FORM, classification=Classification.MANUAL, message=note)
            for note in notes
        ],
        mixed_directions=mixed,
        refused=refused,
        nulls_turned=nulls_turned,
    )


# PostgreSQL's own collations that compare as Aurora DSQL's C does, by their exact names: the
# ones the PostgreSQL enricher leaves out of a column's (cl.collname NOT IN ...).
_PG_C_COLLATIONS = frozenset({"C", "POSIX", "default"})


def _key_collation_changes_order(collation: exp.Expression, *, is_postgres: bool) -> bool:
    """Whether a key's ``COLLATE`` compares otherwise than Aurora DSQL's C, as Schema
    Conversion judges a column's (:func:`collation_name_changes_behaviour`): a MySQL ``_ci``
    one; on a PostgreSQL source any but its own C, POSIX and default, with or without
    ``pg_catalog``, by the name PostgreSQL reads (:func:`_pg_name`). PostgreSQL's names are
    case-sensitive and it folds an unquoted one to lower case, so only a quoted "C" or
    "POSIX" names its own: a quoted "c", "posix" or "Default" -- and an unquoted C, POSIX or
    pg_catalog.C, which it reads as c or posix -- is a collation a user created, which may be
    case-insensitive (PostgreSQL 16 refuses an unquoted C where no collation c exists)."""
    from dsql_migrator.core.converter import collation_name_changes_behaviour

    if is_postgres:
        if isinstance(collation, exp.Column) and collation.table:
            schema = collation.args.get("table")
            if collation.args.get("db") or _pg_name(schema) != "pg_catalog":
                # A collation of another schema: never one of PostgreSQL's own.
                return collation_name_changes_behaviour(
                    collation.sql(dialect=_POSTGRES), is_postgres=True
                )
            collation = collation.this
        if _pg_name(collation) in _PG_C_COLLATIONS:
            return False
        return collation_name_changes_behaviour(collation.name, is_postgres=True)
    if isinstance(collation, exp.Column) and collation.table:
        if collation.table.lower() != "pg_catalog" or collation.args.get("db"):
            return collation_name_changes_behaviour(
                collation.sql(dialect=_POSTGRES), is_postgres=False
            )
        collation = collation.this
    return collation_name_changes_behaviour(collation.name, is_postgres=False)


def _pg_collation_warnings(tree: exp.Expression) -> "list[QueryWarning]":
    """The MANUAL note on a PostgreSQL statement's COLLATE of a collation Aurora DSQL does not
    have, left as written: the note its view gets in Schema Conversion."""
    from dsql_migrator.core.converter import pg_collation_note

    names = list(dict.fromkeys(
        node.expression.sql(dialect=_POSTGRES)
        for node in tree.find_all(exp.Collate)
        if _key_collation_changes_order(node.expression, is_postgres=True)
    ))
    return [QueryWarning(
        code=CODE_COLLATION_REFUSED,
        classification=Classification.MANUAL,
        message=pg_collation_note(names),
    )] if names else []


def _pg_name(name: Optional[exp.Expression]) -> str:
    """The name PostgreSQL reads for ``name`` (an identifier, or a bare word sqlglot read as
    a variable): a quoted one as written, an unquoted one folded to lower case."""
    if name is None:
        return ""
    if isinstance(name, exp.Identifier) and name.quoted:
        return name.name
    return pg_fold_unquoted(name.name)


# An index name with a schema (CREATE INDEX s.ix ON ...), which sqlglot read as another
# statement (CREATE INDEX s ON ix ON T(a)).
_QUALIFIED_INDEX_NAME = (
    "Aurora DSQL refuses a schema in an index's name, as PostgreSQL does (a syntax error, "
    "42601). An index is created in its table's schema: write the name alone, and the schema "
    "on the table, as in CREATE INDEX ASYNC ix ON s.t (a)."
)


# Said with ASC / DESC left out when a DESC key that sorted its NULLs last (PostgreSQL's DESC
# NULLS LAST, MySQL's DESC) is written NULLS FIRST, the order its btree read backward gives.
_NULLS_TURNED = " (a DESC NULLS LAST key is written NULLS FIRST)"


def _index_async_note(
    *,
    added: bool,
    removed: "Sequence[str]",
    unique: bool,
    mixed_directions: bool = False,
    builds: bool = True,
    nulls_turned: bool = False,
) -> QueryWarning:
    """The one Automatic note on the CREATE INDEXes of a statement written CREATE INDEX ASYNC:
    ASYNC ``added``, the parts ``removed`` (their labels, each once, in the order
    ``_INDEX_LEFT_OUT`` gives) -- ASC / DESC told apart when a key list had ``mixed_directions``,
    which an index of ascending keys no longer serves in index order, and with a clause when
    ``nulls_turned`` wrote a DESC NULLS LAST key NULLS FIRST -- how the build runs
    unless no index of it ``builds`` (Aurora DSQL refuses each when the statement runs), and --
    for a UNIQUE index ASYNC was added to -- that a duplicate fails the build, not the
    statement (LIVE: the job fails)."""
    sentences = []
    if added:
        sentences.append(
            "ASYNC is added: Aurora DSQL creates an index only with CREATE INDEX ASYNC."
        )
    listed = sorted(set(removed), key=_INDEX_LEFT_OUT.index)
    mixed_directions = mixed_directions and "ASC / DESC" in listed
    turned = _NULLS_TURNED if nulls_turned else ""
    if mixed_directions:
        listed.remove("ASC / DESC")
    elif turned and "ASC / DESC" in listed:
        listed[listed.index("ASC / DESC")] += turned
    if listed:
        them = "it" if len(listed) == 1 else "them"
        sentences.append(
            f"Left out: {', '.join(listed)}. Aurora DSQL refuses {them}, and its index works "
            f"the same without {them}."
        )
    if mixed_directions:
        sentences.append(
            f"ASC / DESC is left out{' too' if listed else ''}{turned}: Aurora DSQL refuses it "
            "and builds every key ascending, so an ORDER BY that mixes directions as the source "
            "index's keys did is no longer served in index order, and needs a sort."
        )
    if not builds:
        return QueryWarning(
            code=CODE_INDEX_ASYNC, classification=Classification.AUTO, message=" ".join(sentences)
        )
    # Text for the user, who runs it: the tool never calls sys.wait_for_job, which blocks
    # forever on an id it does not know.
    sentences.append(
        "The statement returns a job id at once, and the index builds in the background. "
        "Queries use the index once it is built. CALL "
        "sys.wait_for_job('<job id>') blocks until the build ends and returns "
        "succeeded true or false, and sys.jobs shows the job."
    )
    if unique:
        sentences.append(
            "If rows already repeat a key of a UNIQUE index, its build fails later, not the "
            "statement. The invalid index still refuses duplicates until you drop it."
        )
    return QueryWarning(
        code=CODE_INDEX_ASYNC, classification=Classification.AUTO, message=" ".join(sentences)
    )


def _without_sequence_no_cycle(sql: str, read: Any) -> str:
    """Each ``CREATE SEQUENCE`` of ``sql`` without its ``NO CYCLE``, which is the default:
    sqlglot read the NO as nothing and the CYCLE after it as the option, so ``CREATE SEQUENCE s
    NO CYCLE CACHE 65536`` was converted to ``... CACHE 65536 CYCLE`` -- a sequence that wraps
    round -- and graded Automatic. Every statement of a block is read."""
    if "CYCLE" not in sql.upper():
        return sql
    tokens = _tokenized(sql, read)
    words = [
        token.text.upper() if token.token_type not in _NO_KEYWORD_TOKENS else ""
        for token in tokens
    ]
    cuts: list[tuple[int, int]] = []
    for start, end in _statement_spans(tokens):
        head = [w for w in words[start:start + 3] if w not in ("TEMP", "TEMPORARY", "UNLOGGED")]
        if words[start] != "CREATE" or "SEQUENCE" not in head[:2]:
            continue
        for index in range(start + 1, end - 1):
            if words[index] == "NO" and words[index + 1] == "CYCLE":
                gap = sql[tokens[index - 1].end + 1:tokens[index].start]
                begin = tokens[index - 1].end + 1 if gap.isspace() else tokens[index].start
                cuts.append((begin, tokens[index + 1].end + 1))
    for begin, stop in reversed(cuts):
        sql = sql[:begin] + sql[stop:]
    return sql


def _as_written(result: QueryConversionResult) -> QueryConversionResult:
    """A PostgreSQL ``result`` with no converted SQL, its kind told from its tokens
    (:func:`classify_as_written`), and -- for one SELECT or DDL -- marked ``test_as_written``
    with an Automatic note saying how Test on target sends it."""
    kind = classify_as_written(result.original_sql)
    testable = kind in (StatementKind.SELECT, StatementKind.DDL)
    warnings = list(result.warnings)
    if testable:
        how = (
            "planned with EXPLAIN, which does not run it. EXPLAIN ANALYZE is not offered: it "
            "runs the statement, and the converter could not read it to tell it only reads"
            if kind is StatementKind.SELECT
            else "run inside a transaction that is rolled back, so nothing is kept"
        )
        warnings.append(QueryWarning(
            code=CODE_TEST_AS_WRITTEN,
            classification=Classification.AUTO,
            message=(
                "The statement is PostgreSQL, which Aurora DSQL reads, so Test on target can "
                f"still send it as written: {how}."
            ),
        ))
    return result.model_copy(
        update={"statement_kind": kind, "test_as_written": testable, "warnings": warnings}
    )


class QueryConverter:
    """Converts source DML/SELECT to DSQL PostgreSQL and notes its row locks.

    See the module docstring for the full contract (Requirements 4.1-4.4,
    Property 6). The converter is stateless.

    ``source_type`` selects the READ dialect, defaulting to MySQL (the original engine) --
    the same constructor shape as ``converter.SchemaConverter``. It is not cosmetic: read
    as MySQL, a PostgreSQL statement using ``||`` or a double-quoted identifier either
    fails to parse (so the screen refuses to convert or test it, naming the wrong engine)
    or -- worse -- parses to something ELSE, because MySQL reads ``||`` as OR and
    ``"x"`` as a string literal. That produced a silently DIFFERENT query labelled AUTO
    ("fully automatic, no review needed") which the Test button would then run against the
    real target.
    """

    def __init__(
        self,
        *,
        source_type: SourceType = SourceType.MYSQL,
        column_types: "Sequence[tuple[str, Sequence[tuple[str, str]]]]" = (),
        column_names: "Sequence[tuple[str, Sequence[str]]]" = (),
        server_settings: "Optional[Mapping[str, str]]" = None,
        edited_column_types: "Sequence[tuple[str, Sequence[tuple[str, str]]]]" = (),
        primary_keys: "Sequence[tuple[str, tuple[str, ...]]]" = (),
    ) -> None:
        self._source_type = source_type
        # The Evaluation inventory's column types (table_type_index entries), so a MySQL
        # expression is written by what its columns hold -- a BLOB's LENGTH its own bytes,
        # CONVERT(blob USING ...) its decoded text -- as a view's is.
        self._column_types = tuple(column_types)
        # Its columns as the source spells them (table_column_names), so a NATURAL JOIN's
        # label is matched to a table's column as Aurora DSQL matches it.
        self._column_names = tuple(column_names)
        # The source's server settings Evaluation read (SourceInventory.server_settings), so
        # a MySQL SET time_zone = SYSTEM / DEFAULT is written as the zone it names there.
        self._server_settings = dict(server_settings or {})
        # The column types of each table Schema Conversion's edit changed, as the edit gives
        # them (ui.query_playground.edited_column_types), so a CREATE INDEX key is judged by
        # the type the column has on Aurora DSQL, not its source type.
        self._edited_column_types = tuple(edited_column_types)
        # The primary key each table has on Aurora DSQL, and none for a view
        # (ui.query_playground.query_primary_keys): what a MySQL GROUP BY lets a query read.
        self._primary_keys = tuple(primary_keys)

    @property
    def _is_postgres(self) -> bool:
        return self._source_type is SourceType.POSTGRES

    def convert(self, sql: str, *, pretty: bool = False) -> QueryConversionResult:
        """:meth:`_convert`, which never raises: a statement nested deeper than the
        conversion walks (a generated expression of thousands of operators or parentheses)
        is flagged for manual review, as a view is -- and so is one the conversion fails on
        for any other reason (the Query Playground's Convert would show a raw error).

        A PostgreSQL statement it could not convert is still PostgreSQL, which Aurora DSQL
        reads: its kind is told from its tokens (:func:`classify_as_written`), and one
        SELECT or DDL is marked ``test_as_written`` for Test on target to send unchanged."""
        try:
            result = self._convert(sql, pretty=pretty)
        except RecursionError:
            result = self._manual_review(
                sql,
                CODE_RENDER_ERROR,
                "The statement is nested too deeply to convert (an expression of thousands of "
                "operators or parentheses); flag for manual review, or split the expression.",
            )
        except Exception as exc:  # noqa: BLE001 - any conversion failure -> manual, as a view's
            result = self._manual_review(
                sql,
                CODE_RENDER_ERROR,
                "The statement could not be converted automatically (the conversion failed: "
                f"{type(exc).__name__}); flag for manual review, and rewrite it for Aurora DSQL "
                "by hand.",
            )
        if self._is_postgres and result.converted_sql is None:
            result = _as_written(result)
        return result

    def _routine_body_warnings(self, tree: exp.Expression) -> "list[QueryWarning]":
        """What the converter says of the SQL a PostgreSQL routine kept as written holds: the
        first statement of its BEGIN ATOMIC body (the ones after it are statements of ``tree``)
        or the expression it RETURNs, converted on its own. One with a note is written as
        converted, in place (FOR SHARE as FOR UPDATE)."""
        notes: list[QueryWarning] = []
        for command in list(tree.find_all(exp.Command)):
            if command.name.upper() != "CREATE":
                continue
            text = f"{command.name}{command.text('expression')}"
            tokens = _tokenized(text, _PostgresQueryDialect)
            words = _keywords(tokens)
            at = _stored_program_at(words)
            if at is None or words[at] not in ("FUNCTION", "PROCEDURE"):
                continue
            body = _routine_header(tokens, at).body
            if body is None:
                continue
            returned = words[body] == "RETURN"
            first = body + (1 if returned else 2)
            if first >= len(tokens):
                continue
            start, select = tokens[first].start, "SELECT " if returned else ""
            result = self.convert(select + text[start:])
            if result.statement_kind not in (StatementKind.SELECT, StatementKind.DML):
                continue  # an empty body's END
            found = [w for w in result.warnings if w.code not in (CODE_PARSE_ERROR, CODE_TEST_AS_WRITTEN)]
            notes.extend(w for w in found if w not in notes)
            if found and result.converted_sql is not None:
                written = text[:start] + result.converted_sql.removeprefix(select)
                command.set("expression", exp.Literal.string(written[len(command.name):]))
        return notes

    def _convert(self, sql: str, *, pretty: bool = False) -> QueryConversionResult:
        """Convert one source statement and return the original/converted pair.

        Parses ``sql`` in the source dialect, rewrites ``ON DUPLICATE KEY UPDATE``,
        notes each row-locking clause (``FOR SHARE`` / ``FOR NO KEY UPDATE`` written ``FOR
        UPDATE``), and renders the result in the ``postgres`` dialect (a PostgreSQL source's
        ``E'...'`` / ``U&'...'`` strings as written, also as an ESCAPE character and when
        continued on the next line, see :class:`_PostgresQueryDialect`). A PostgreSQL
        statement no rewrite changes is returned as ``sql``, not rendered.
        ``pretty`` renders
        the converted SQL multi-line and indented (sqlglot pretty-print) so a long
        statement is readable in the UI;
        it changes only the formatting, never the semantics. Unparseable or
        unrenderable input is flagged for manual review with ``converted_sql=None``
        rather than being dropped silently (Property 6). The input is only
        parsed/transpiled, never executed (Requirement 9.4).

        The MySQL-only rewrites (``ON DUPLICATE KEY UPDATE`` -> ``ON CONFLICT``,
        ``JSON_UNQUOTE``, ``SET time_zone`` -> ``SET TIME ZONE``) are skipped for a
        PostgreSQL source: none of these constructs exists there, so running them could only
        misfire.
        """
        engine = "PostgreSQL" if self._is_postgres else "MySQL"
        read = _PostgresQueryDialect if self._is_postgres else _MySqlQueryDialect
        # Aurora DSQL's CREATE INDEX ASYNC, parsed without its ASYNC, which sqlglot reads as
        # the index's name, and written after the render in every CREATE INDEX statement, the
        # only form Aurora DSQL takes; and without the parts sqlglot cannot read that Aurora
        # DSQL refuses (CONCURRENTLY, MySQL's USING BTREE, ALGORITHM / LOCK, ...). Not one in a
        # stored program's body, which keeps only an ASYNC it had, nor one after a program
        # whose body's end the converter could not tell, which is parsed as a stand-in and
        # written again as the source wrote it (_without_unread_indexes): each statement's
        # place, in the order of the flags.
        mysql = not self._is_postgres
        source, unread_indexes = _without_unread_indexes(sql, read, mysql=mysql)
        source, async_flags = _async_index_flags(source, read, is_postgres=self._is_postgres)
        sql_tokens = _tokenized(sql, read) if async_flags else []
        places = [place for *_statement, place in _index_statements(sql_tokens, mysql=mysql)]
        source, index_parts = _without_refused_index_parts(
            source, read, is_postgres=self._is_postgres
        )
        async_index = [flag for flag, place in zip(async_flags, places) if place == _TOP]
        if index_parts.qualified:
            return self._manual_review(
                sql, CODE_INDEX_FORM, _QUALIFIED_INDEX_NAME, statement_kind=StatementKind.DDL
            )
        source = _without_sequence_no_cycle(source, read)
        # MySQL's DROP INDEX ix ON t, written as Aurora DSQL drops an index, before the parse:
        # sqlglot reads no ON db.t and no ALGORITHM / LOCK.
        source, drop_index_notes = (
            (source, []) if self._is_postgres else _without_drop_index_table(source, read)
        )
        # MySQL's LOW_PRIORITY / QUICK / IGNORE ... after the verb and HIGH_PRIORITY /
        # SQL_NO_CACHE ... after a SELECT, which sqlglot refuses or reads as a table or a
        # column: the parse is of the statement without them.
        parsed, modifiers = (
            (source, []) if self._is_postgres else _without_dml_modifiers(source)
        )
        mysql57 = False
        try:
            tree = sqlglot.parse_one(parsed, read=read)
        except (sqlglot.errors.ParseError, sqlglot.errors.TokenError) as exc:
            # A TokenError (an unterminated string or quote) used to escape to the caller.
            failed = self._manual_review(
                sql,
                CODE_PARSE_ERROR,
                f"Unable to parse the SQL as {engine}; flag for manual review: "
                f"{sqlglot_error_text(exc)}",
            )
            if mysql:
                routines = _stored_routine_warnings(sql)
                failed = failed.model_copy(update={"warnings": [*failed.warnings, *routines]})
            if not any(word == "SQL_CACHE" for _s, _verb, word in modifiers):
                return failed
            # A SQL_CACHE MySQL 8.0 cannot read as a column there (SELECT SQL_CACHE * ...): the
            # statement is MySQL 5.7's, read as 5.7 reads it -- its query-cache modifier.
            parsed, modifiers = _without_dml_modifiers(source, mysql57=True)
            try:
                tree = sqlglot.parse_one(parsed, read=read)
            except (sqlglot.errors.ParseError, sqlglot.errors.TokenError):
                return failed
            mysql57 = True
        ignored = [statement for statement, _verb, word in modifiers if word == "IGNORE"]

        if tree is None:
            return self._manual_review(
                sql,
                CODE_PARSE_ERROR,
                "The SQL parsed to an empty statement; flag for manual review.",
            )
        # Which statements are a stored program's, read from the SQL (sqlglot's tree does not
        # tell): the CREATE INDEX rewrite and the MySQL commands' notes go by it.
        _mark_statement_places(tree, parsed, read, mysql=mysql)

        # Classify BEFORE the in-place ON CONFLICT rewrite so the kind reflects
        # the source statement (the rewrite does not change the verb anyway).
        statement_kind = classify_statement(tree)
        if self._is_postgres and isinstance(tree, exp.Block):
            # One function or procedure with a BEGIN ATOMIC body is one DDL statement, however
            # many statements the body holds.
            tokens = _tokenized(sql, read)
            words = _keywords(tokens)
            spans = _span_places(tokens, mysql=False)
            if (
                all(place == _BODY for _start, _end, place in spans)
                and sum(_defines_stored_program(words[start:end]) for start, end, _ in spans) == 1
            ):
                statement_kind = StatementKind.DDL
        unread = (
            [node.name for node in tree.find_all(exp.AlterColumn) if _misread(node)]
            if self._is_postgres
            else []
        )
        if unread:
            # sqlglot wrote a DROP DEFAULT the statement never asked for: left as written.
            return self._manual_review(
                sql,
                CODE_ALTER_COLUMN,
                _ddl_warnings(CODE_ALTER_COLUMN, {_UNREAD_ALTER_COLUMN: unread})[0].message,
                statement_kind=statement_kind,
            )
        warnings: list[QueryWarning] = []
        having_warnings: list[QueryWarning] = []
        bound = sorted(
            n.meta[_BOUND_AT] for n in tree.find_all(exp.Placeholder) if _BOUND_AT in n.meta
        )
        # A PostgreSQL statement before any rewrite, to tell whether one changes it.
        original = tree.copy() if self._is_postgres else None
        # Both sources; before the time zone's rewrite reads which statements a transaction
        # holds. A statement after a new BEGIN is one place further on in the converted SQL.
        tree, chain_notes, chained = _rewrite_transaction_chains(tree)
        warnings.extend(chain_notes)
        ignored = [place + sum(1 for c in chained if c < place) for place in ignored]
        if self._is_postgres:
            # A SET or BEGIN Aurora DSQL refuses, left as written.
            warnings.extend(_postgres_session_settings(tree))
            # A DDL column type Aurora DSQL lacks (an array, ...), as Schema Conversion writes it.
            warnings.extend(_rewrite_pg_ddl(tree))

        if not self._is_postgres:
            warnings.extend(_stored_routine_warnings(sql))
            # One SET per setting, before any rewrite reads them; a statement after an added
            # SET is one place further on, as after a new BEGIN.
            tree, split = _split_settings(tree)
            ignored = [place + sum(1 for s in split if s < place) for place in ignored]
            # First: SET time_zone becomes a statement no later check reads as names.
            tree, zone_notes = _rewrite_time_zone(tree, self._server_settings)
            warnings.extend(zone_notes)
            # Then the other session SETs, also before any check reads their names.
            tree, setting_notes = _rewrite_session_settings(tree)
            warnings.extend(setting_notes)
            # Before anything reads a hint's content as calls or names.
            settings = _drop_optimizer_hints(tree)
            # On the SOURCE's names, before a rewrite adds its own (EXCLUDED.col).
            spellings = _inventory_columns(self._column_names, spelled=True)
            scopes = _Scopes(tree, _inventory_columns(self._column_types), spellings)
            mismatched: list[str] = []
            natural: list[str] = []
            shadowed: list[tuple[str, str]] = []
            mixed_names = _mixed_case_names(tree, scopes, mismatched, natural)
            mixed_label = _mixed_case_label_warning(tree, mixed_names, scopes)
            for found in (
                _quote_mismatch_warning(mismatched),
                _natural_join_warning(natural),
                _case_only_alias_warning(tree, scopes, shadowed),
                _shadowed_alias_warning(shadowed),
                _mysql_only_dml_warning(tree),
                _set_order_warning(tree),
                _explain_warning(tree),
                _set_var_warning(settings),
            ):
                if found is not None:
                    warnings.append(found)
            for verb in dict.fromkeys(verb for _s, verb, word in modifiers if word == "IGNORE"):
                warnings.append(_ignore_warning(verb))
            if any(word == "SQL_CALC_FOUND_ROWS" for _s, _verb, word in modifiers):
                warnings.append(_found_rows_warning())
            if any(word == "SQL_CACHE" for _s, _verb, word in modifiers):
                warnings.append(_sql_cache_warning(mysql57=mysql57))
            warnings.extend(_mysql_only_clause_warnings(tree))
            on_duplicate_warning = _rewrite_on_duplicate_key_update(tree)
            if on_duplicate_warning is not None:
                warnings.append(on_duplicate_warning)
            warnings.extend(_rewrite_json_unquote(tree))

            def inline_having() -> None:
                # MySQL-only: PostgreSQL's HAVING never names an output alias, so on a
                # PostgreSQL source a HAVING name matching one is a real column. Called by the
                # rewrite before it reads the conditions (HAVING c over COUNT(*) AS c is tested
                # as the COUNT(*)), on the statement without its FROM DUAL, whose sources the
                # inlining reads.
                _drop_from_dual(tree)
                having_warnings.extend(_inline_having_aliases(tree, self._column_types))

            # The MySQL expression semantics a view gets (Schema Conversion), so the two
            # steps never disagree on one: VARIANCE is the population one, CAST AS CHAR is
            # text, GREATEST is NULL for a NULL argument, NOW() whole seconds, ...
            untranslated, misformatted, issues = rewrite_mysql_expressions(
                tree,
                self._column_types,
                inline_having=inline_having,
                rounds_conditions=mysql_rounds_conditions(self._server_settings),
                primary_keys=self._primary_keys,
            )
            # JSON_UNQUOTE that is not over JSON_EXTRACT is reported by its own code above.
            untranslated = [name for name in untranslated if name.upper() != "JSON_UNQUOTE"]
            warnings.extend(_mysql_expression_warnings(untranslated, misformatted, issues))
            # A DDL's column types as Schema Conversion writes them, after the expression
            # rewrite, which reads a DEFAULT but must not read the CHECK an ENUM gets.
            warnings.extend(_rewrite_mysql_ddl(tree))
            warnings.extend(
                QueryWarning(
                    code=CODE_MYSQL_ONLY_DDL, classification=Classification.MANUAL, message=note
                )
                for note in dict.fromkeys(drop_index_notes)
            )
            names_at = len(warnings)
            if mixed_label is not None:
                warnings.append(mixed_label)
        if not self._is_postgres:
            # The HAVING inlined above, its notes in their place.
            warnings.extend(having_warnings)
            # After the HAVING is inlined: it reads the GROUP BY's own columns, and may copy
            # a user variable's assignment.
            if rewrite_with_rollup(tree):
                warnings.append(QueryWarning(
                    code=CODE_WITH_ROLLUP, classification=Classification.MANUAL, message=ROLLUP_NOTE
                ))
            variables = _user_variable_warning(tree)
            if variables is not None:
                warnings.append(variables)
            # After every check that reads whether a name is quoted (mixed case, a quote
            # mismatch, case-only aliases, the HAVING inlining).
            reserved = _quote_postgres_reserved_names(
                tree,
                spellings,
                _inventory_table(
                    [(name, (name.rsplit(".", 1)[-1],)) for name, _columns in self._column_names],
                    lambda names: names[0],
                ),
                fold_tables=self._server_settings.get("lower_case_table_names", "0") != "0",
            )
            # The names with upper-case letters: those left unquoted, and those just quoted
            # whose spelling the inventory did not tell.
            warnings[names_at:names_at] = [
                found
                for found in (
                    _mixed_case_name_warning([
                        name for name in mixed_names
                        if pg_fold_unquoted(name) not in _MYSQL_NAMES_POSTGRES_RESERVES
                    ]),
                    _reserved_name_warning(
                        {name: forms for name, forms in reserved.items() if name in mixed_names}
                    ),
                )
                if found is not None
            ]
            # After every rewrite: MySQL's !, its chained comparisons and its bit operators
            # in parentheses where PostgreSQL would read them otherwise.
            parenthesize_mysql_operators(tree)
        # Each CREATE INDEX as Aurora DSQL takes it, after the MySQL rewrites (an index named
        # async quoted), with a note on what it builds another way.
        index_rewrite = _rewrite_create_index(
            tree,
            is_postgres=self._is_postgres,
            named_concurrently=index_parts.named_concurrently,
            column_types=self._column_types,
            edited_column_types=self._edited_column_types,
        )
        warnings.extend(index_rewrite.notes)
        if _UNREAD in places:
            warnings.extend(_unread_index_notes(sql_tokens, mysql=mysql))
        if index_parts.prefixes:
            from dsql_migrator.core.converter import _prefix_index_message

            warnings.append(QueryWarning(
                code=CODE_INDEX_FORM,
                classification=Classification.MANUAL,
                message=_prefix_index_message(", ".join(index_parts.prefixes)),
            ))
        # A statement Aurora DSQL refuses whole: MERGE, TRUNCATE, a temporary table, a
        # sequence's CACHE.
        warnings.extend(_refused_statement_warnings(tree, read))
        # Last, on the converted tree PostgreSQL will read, and before the render, so a
        # rewritten lock strength reaches the converted SQL.
        warnings.extend(_row_lock_warnings(tree, is_postgres=self._is_postgres))
        warnings.extend(_lock_statement_warnings(tree, is_postgres=self._is_postgres))
        warnings.extend(_bit_string_warnings(tree, is_postgres=self._is_postgres))
        if self._is_postgres:
            # After the CREATE INDEX rewrite, which leaves out a key's own COLLATE.
            warnings.extend(_pg_collation_warnings(tree))
            warnings.extend(w for w in self._routine_body_warnings(tree) if w not in warnings)

        try:
            # A PostgreSQL source's own dialect writes its escape strings as it wrote them.
            write = read if self._is_postgres else _MySqlOutputDialect
            if original is not None:
                before, after = original.sql(dialect=write), tree.sql(dialect=write)
                if (
                    after == before
                    and all(async_index)
                    and not index_parts.removed
                    and not index_rewrite.removed
                    and not _name_after_number(sql)
                    and not any(
                        node.meta.get(_REWRITTEN) or _CHAIN in node.meta for node in original.walk()
                    )
                ):
                    # Nothing to change for Aurora DSQL: the source's own text, never sqlglot's
                    # rendering of it.
                    return QueryConversionResult(
                        original_sql=sql,
                        converted_sql=sql,
                        classification=_overall_classification(warnings),
                        statement_kind=statement_kind,
                        warnings=warnings,
                    )
                difference = _rewrite_difference_warning(parsed, original, before, after)
                if difference is not None:
                    warnings.append(difference)
            if bound:
                order_note = _parameter_order_warning(tree, bound, write)
                if order_note is not None:
                    warnings.append(order_note)
            # sqlglot pads a pretty TRUNCATE's table list with spaces ('TRUNCATE TABLE   t').
            pretty_ok = pretty and not isinstance(tree, exp.TruncateTable)
            converted_sql = tree.sql(dialect=write, pretty=pretty_ok)
            if ignored:
                converted_sql = _with_ignore(converted_sql, ignored)
        except sqlglot.errors.SqlglotError as exc:
            return self._manual_review(
                sql,
                CODE_RENDER_ERROR,
                "Parsed but could not be rendered for PostgreSQL/DSQL; flag for "
                f"manual review: {sqlglot_error_text(exc)}",
                statement_kind=statement_kind,
            )
        if async_flags:
            taken = [place == _TOP for place in places]
            written = _with_nulls_distinct(converted_sql, index_parts.nulls, read, taken)
            if written is not None:
                # ASYNC in each top-level CREATE INDEX; one in a body keeps its own.
                written = _with_async_index(
                    written, [its or flag for its, flag in zip(taken, async_flags)], read
                )
            if written is None:  # never silently a CREATE INDEX without its ASYNC
                return self._manual_review(
                    sql,
                    CODE_RENDER_ERROR,
                    "The converted SQL has no CREATE INDEX to write ASYNC in; flag for "
                    "manual review, and write it for Aurora DSQL by hand.",
                    statement_kind=statement_kind,
                )
            converted_sql = written
            removed = [*index_parts.removed, *index_rewrite.removed]
            if removed or not all(async_index):
                warnings.append(_index_async_note(
                    added=not all(async_index),
                    removed=removed,
                    unique=any(
                        unique and not had for unique, had in zip(index_parts.unique, async_index)
                    ),
                    mixed_directions=index_rewrite.mixed_directions,
                    builds=index_rewrite.refused < len(async_index),
                    nulls_turned=index_rewrite.nulls_turned,
                ))
        written = _with_unread_indexes(converted_sql, places, unread_indexes, read)
        if written is None:  # never a stand-in where the source's statement was
            return self._manual_review(
                sql,
                CODE_RENDER_ERROR,
                "The converted SQL does not have the source's CREATE INDEX statements; flag for "
                "manual review, and write them for Aurora DSQL by hand.",
                statement_kind=statement_kind,
            )
        converted_sql = written

        return QueryConversionResult(
            original_sql=sql,
            converted_sql=converted_sql,
            classification=_overall_classification(warnings),
            statement_kind=statement_kind,
            warnings=warnings,
        )

    @staticmethod
    def _manual_review(
        sql: str,
        code: str,
        message: str,
        statement_kind: StatementKind = StatementKind.OTHER,
    ) -> QueryConversionResult:
        """Build a ``MANUAL`` result with no converted SQL but the original kept."""
        return QueryConversionResult(
            original_sql=sql,
            converted_sql=None,
            classification=Classification.MANUAL,
            statement_kind=statement_kind,
            warnings=[
                QueryWarning(
                    code=code,
                    classification=Classification.MANUAL,
                    message=message,
                )
            ],
        )


__all__ = [
    "QueryWarning",
    "QueryConversionResult",
    "QueryConverter",
    "StatementKind",
    "classify_statement",
    "classify_as_written",
    "sqlglot_error_text",
    "table_column_names",
    "CODE_PARSE_ERROR",
    "CODE_RENDER_ERROR",
    "CODE_ON_DUPLICATE_KEY_UPDATE",
    "CODE_ROW_LOCK_OCC",
    "CODE_ROW_LOCK_REWRITTEN",
    "CODE_SKIP_LOCKED",
    "CODE_ROW_LOCK_REFUSED",
    "CODE_TABLE_LOCK",
    "CODE_ADVISORY_LOCK",
    "CODE_DECLARE_CURSOR",
    "CODE_JSON_UNQUOTE_UNSUPPORTED",
    "CODE_MIXED_CASE_NAME",
    "CODE_MIXED_CASE_LABEL",
    "CODE_QUOTE_MISMATCH",
    "CODE_CASE_ONLY_ALIASES",
    "CODE_SHADOWED_ALIAS",
    "CODE_NATURAL_JOIN_CASE",
    "CODE_MULTI_TABLE_DML",
    "CODE_MYSQL_ONLY_DML",
    "CODE_MYSQL_ONLY_SELECT",
    "CODE_OPTIMIZER_HINT",
    "CODE_WITH_ROLLUP",
    "CODE_USER_VARIABLE",
    "CODE_EXPLAIN_STATEMENT",
    "CODE_TIME_ZONE",
    "CODE_SESSION_SETTING",
    "CODE_CONNECTION_RELEASE",
    "CODE_COLLATION_LEFT_OUT",
    "CODE_COLLATION_REFUSED",
    "CODE_UNTRANSLATED_CALL",
    "CODE_UNMAPPED_DATE_FORMAT",
    "CODE_MYSQL_SEMANTICS",
    "CODE_BIT_STRING",
    "CODE_COLUMN_TYPE",
    "CODE_MYSQL_ONLY_DDL",
    "CODE_ALTER_COLUMN",
    "CODE_ADD_CONSTRAINT",
    "CODE_MERGE",
    "CODE_TRUNCATE",
    "CODE_TEMPORARY_TABLE",
    "CODE_SEQUENCE_CACHE",
    "CODE_CREATE_TABLE_AS",
    "CODE_MATERIALIZED_VIEW",
    "CODE_STORED_PROGRAM",
    "CODE_TEST_AS_WRITTEN",
    "CODE_INDEX_ASYNC",
    "CODE_INDEX_FORM",
    "CODE_PARAMETER_ORDER",
    "CODE_REWRITE_DIFFERENCE",
]
