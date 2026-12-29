# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The Schema Conversion report: what the conversion does with each generated object.

Every target fact is read from the DDL the tool applies (the applied chain Schema Apply
and Full Load run) and from the converter's own functions; the notes are the converter's
``ConversionWarning`` s, verbatim. Nothing here parses a note's prose, calls an AI model,
reads a credential or touches a database.

- :func:`table_record` / :func:`view_record` build one object's record. The caller (the
  Schema Conversion screen's report builder) resolves what only the UI layer knows -- the
  applied conversion, the effective notes, the index-name reader, the screen's MySQL
  default renderer, the apply result, existence on the target, the column exclusions --
  and passes it in: core imports no UI module.
- :func:`render_report_json` / :func:`render_report_html` take the records as iterables.
  Each record is rendered to one chunk and counted into a :class:`ReportSummary` as it
  arrives, then dropped, so memory holds the chunks, never every record at once. The
  header and the summary go first; the chunks are joined once at the end.

The JSON is compact (``format_version`` 1). A key whose value would be null, false or empty
is left out; every ``status`` (and ``state``) key is always present, and the few keys whose
``false`` / empty value says something are kept (``exists_on_target`` false: known to be
absent, so absent means unknown; a foreign key's ``enforced`` false; an excluded column's
empty ``overlay``).
Codes are UPPER_SNAKE and reuse the existing enum values (``Classification``,
``ConversionNoteKind``, ``PrimaryKeyStrategy``, ``IndexSkip``, the apply statuses and
modes). The HTML is one standalone file: every text is escaped, element ids are positional
(``t0001``, ``v0001``), and the one ``<script>`` holds no data.
"""

from __future__ import annotations

import functools
import html
import json
import re
from dataclasses import dataclass, fields, is_dataclass
from enum import Enum
from typing import Callable, ClassVar, Iterable, Mapping, Optional, Sequence

from sqlglot import exp
from sqlglot.errors import SqlglotError

from dsql_migrator.core.assessment_report import (
    REPORT_BASE_CSS,
    _CHART_CLASS_COLORS,
    _CLASS_CHART_LABELS,
    _HTML_ADVISORY_COLOR,
    _HTML_CLASS_COLOR,
)
from dsql_migrator.core.column_exclusion import (
    _FK_CHILD_COLUMNS_RE,
    _FK_MATCH_FULL_RE,
    _FK_NAME_RE,
    _FK_REFERENCES_RE,
    _IDENT,
    _unquote,
)
from dsql_migrator.core.converter import (
    ConversionWarning,
    IndexSkip,
    PrimaryKeyStrategy,
    TableConversion,
    TargetColumnText,
    TargetTableText,
    ViewConversion,
    _composite_unique_index_ddl,
    collation_changes_behaviour,
    default_primary_key_strategy,
    dropped_default_notes,
    is_name_collision_placeholder,
    loss_severity,
    parse_target_column_texts,
    parse_target_primary_key,
    secondary_index_plan,
    split_conversion_notes,
    unzoned_clock_default_columns,
    zoned_default_columns,
)
from dsql_migrator.core.ddl_text import (
    PRIMARY_KEY_STRATEGY_LABELS,
    primary_key_strategy_from_ddl,
    rekeyed_table,
)
from dsql_migrator.core.models import (
    Classification,
    ColumnDef,
    ConversionNoteKind,
    IndexDef,
    SourceType,
    TableDef,
)
from dsql_migrator.core.overlay_ledger import ddl_digest
from dsql_migrator.core.pg_names import pg_stored_name
from dsql_migrator.core.schema_applier import SchemaApplyError, parse_create_object
from dsql_migrator.core.source_time_zone import SourceZone, _sql_string
from dsql_migrator.core.sql_text import _mask_sql_literals

REPORT_FORMAT = "dsql-migration-toolkit/schema-conversion-report"
REPORT_FORMAT_VERSION = 1
# Aurora DSQL compares text in the C collation; a column with no COLLATE gets it.
TARGET_COLLATION = "C"
# What a NOT_APPLIED object that exists on the target is told under Skip mode.
SKIP_MODE_EXISTING_NOTE = (
    "Apply in Skip mode will leave the existing object as it is; this describes the "
    "tool's DDL, not that object."
)
# The same for an object whose DDL is a stored script: Apply all skips it, but its own Apply
# to target replaces an edited object whatever the mode (Skip would drop the edit), once the
# operator confirms the drop and recreate.
SKIP_MODE_EXISTING_EDITED_NOTE = (
    "Apply all in Skip mode will leave the existing object as it is, but this object's DDL "
    "is edited, so its own Apply to target replaces it (drops and recreates it, after you "
    "confirm). This describes the tool's DDL, not that object."
)
# The Needs attention section with nothing to list: it claims only what the list checks.
NOTHING_TO_ATTEND = (
    "Nothing to list: every table and view in scope is created, no table has a loss graded "
    "Review needed or Unsupported, no apply failed, nothing changed since it was applied, "
    "and no source object is left out. Each table below lists its own warnings."
)
NO_STORED_DEFAULT_REASON = "Your stored script declares no DEFAULT for this column."
NO_STORED_COLUMN_REASON = "Your stored script does not declare this column."
VIEW_NOT_CONVERTED_REASON = "Not auto-converted; reimplement manually."


# ---------------------------------------------------------------------------------------
# Codes
# ---------------------------------------------------------------------------------------


class TableStatus(str, Enum):
    """Whether the tool creates the table (or view)."""

    CONVERTED = "CONVERTED"
    NOT_CREATED = "NOT_CREATED"


class DdlSource(str, Enum):
    """Where an object's DDL comes from: the conversion, or the script stored for it."""

    GENERATED = "GENERATED"
    STORED_SCRIPT = "STORED_SCRIPT"


class FactsState(str, Enum):
    """Whether the target facts could be read from the CREATE TABLE."""

    READ = "READ"
    UNREADABLE = "UNREADABLE"


class DefaultStatus(str, Enum):
    """What becomes of a column's DEFAULT (:func:`_default_status`)."""

    NONE = "NONE"
    KEY_GENERATION = "KEY_GENERATION"
    CARRIED = "CARRIED"  # MySQL: carried (the texts are two dialects' spellings)
    KEPT = "KEPT"  # PostgreSQL: the same text
    REWRITTEN = "REWRITTEN"  # PostgreSQL: a different text
    SOURCE_TIME_ZONE = "SOURCE_TIME_ZONE"
    DROPPED = "DROPPED"
    ADDED = "ADDED"


class IndexStatus(str, Enum):
    CREATED_ASYNC = "CREATED_ASYNC"
    NOT_CREATED = "NOT_CREATED"


# An index the conversion would create that a stored script leaves out (beside IndexSkip).
NOT_IN_STORED_SCRIPT = "NOT_IN_STORED_SCRIPT"


class IndexChange(str, Enum):
    RENAMED = "RENAMED"
    PREDICATE_DROPPED = "PREDICATE_DROPPED"
    PREFIX_DROPPED = "PREFIX_DROPPED"
    METHOD_TO_BTREE = "METHOD_TO_BTREE"


class AddedIndexOrigin(str, Enum):
    COMPOSITE_KEY_UNIQUENESS = "COMPOSITE_KEY_UNIQUENESS"
    STORED_SCRIPT = "STORED_SCRIPT"


class ForeignKeyStatus(str, Enum):
    ADDED_AFTER_LOAD = "ADDED_AFTER_LOAD"
    STRIPPED = "STRIPPED"
    NOT_CREATED_NOT_ENFORCED = "NOT_CREATED_NOT_ENFORCED"
    NOT_CREATED_PERIOD = "NOT_CREATED_PERIOD"
    NOT_IN_STORED_SCRIPT = "NOT_IN_STORED_SCRIPT"
    ADDED_BY_STORED_SCRIPT = "ADDED_BY_STORED_SCRIPT"


class ConstraintOrigin(str, Enum):
    SOURCE = "SOURCE"
    TARGET = "TARGET"


class OtherConstraintKind(str, Enum):
    EXCLUDE = "EXCLUDE"
    WITHOUT_OVERLAPS = "WITHOUT_OVERLAPS"
    DEFERRABLE_KEY = "DEFERRABLE_KEY"


class OtherConstraintOnTarget(str, Enum):
    NOT_CREATED = "NOT_CREATED"
    ORDINARY_KEY = "ORDINARY_KEY"


class ApplyState(str, Enum):
    """The report-wide apply state (the header)."""

    NOT_APPLIED = "NOT_APPLIED"
    APPLIED = "APPLIED"
    APPLIED_BEFORE_RESTART = "APPLIED_BEFORE_RESTART"
    STEP_SKIPPED = "STEP_SKIPPED"


# An object's apply status: an ObjectApplyStatus value (CREATED / SKIPPED / FAILED), or this.
NOT_APPLIED = "NOT_APPLIED"
_APPLY_STATUSES = ("CREATED", "SKIPPED", "FAILED", NOT_APPLIED)


class NotMigratedKind(str, Enum):
    TRIGGER = "TRIGGER"
    ROUTINE = "ROUTINE"
    EVENT = "EVENT"
    EXTENSION = "EXTENSION"
    SEQUENCE = "SEQUENCE"
    ROW_LEVEL_SECURITY = "ROW_LEVEL_SECURITY"
    DATABASE_COLLATION = "DATABASE_COLLATION"


class NotMigratedFrom(str, Enum):
    CONVERSION = "CONVERSION"
    EVALUATION = "EVALUATION"


class ExclusionState(str, Enum):
    NONE = "NONE"
    SET = "SET"
    UNREADABLE = "UNREADABLE"


# ---------------------------------------------------------------------------------------
# Records. Field names are the JSON keys (a trailing "_" is dropped: ``from_``).
# ---------------------------------------------------------------------------------------


@dataclass(frozen=True)
class NoteRecord:
    classification: Classification
    kind: ConversionNoteKind
    message: str


@dataclass(frozen=True)
class GeneratedSource:
    kind: Optional[str] = None  # STORED | VIRTUAL
    expression: Optional[str] = None


@dataclass(frozen=True)
class ColumnSource:
    type: str
    nullable: bool = False
    not_null_not_valid: bool = False
    default: Optional[str] = None
    default_is_expression: bool = False
    auto_increment: bool = False
    identity: Optional[str] = None  # ALWAYS | BY DEFAULT
    generated: Optional[GeneratedSource] = None
    collation: Optional[str] = None
    on_update_current_timestamp: bool = False


@dataclass(frozen=True)
class ColumnTarget:
    type: str
    nullable: bool = False
    default: Optional[str] = None
    identity: Optional[str] = None
    generated: Optional[str] = None
    collation: Optional[str] = None
    checks: "tuple[str, ...]" = ()


@dataclass(frozen=True)
class DefaultFacts:
    status: DefaultStatus
    reason: Optional[str] = None
    session_zone_clock: bool = False  # PostgreSQL only


@dataclass(frozen=True)
class ColumnExclusion:
    """The column is excluded from the load; ``overlay`` is what the overlay drops for it
    (``DROP NOT NULL`` / ``DROP DEFAULT``), possibly nothing."""

    _KEEP: ClassVar[frozenset] = frozenset({"overlay"})
    overlay: "tuple[str, ...]" = ()


@dataclass(frozen=True)
class ColumnRecord:
    name: str
    source: ColumnSource
    target: Optional[ColumnTarget] = None  # absent: not in the target (or unreadable)
    type_changed: bool = False
    default: Optional[DefaultFacts] = None  # absent: the target facts are unreadable
    generated_became_ordinary: bool = False
    on_update_not_carried: bool = False
    collation_behaviour_changes: bool = False
    excluded: Optional[ColumnExclusion] = None
    notes: "tuple[NoteRecord, ...]" = ()

    @property
    def nullability_changed(self) -> bool:
        """The source refuses NULL (or a NOT VALID NOT NULL refuses new ones) and the
        target accepts it, or the other way round."""
        if self.target is None:
            return False
        source_refuses = not self.source.nullable or self.source.not_null_not_valid
        return source_refuses == self.target.nullable


@dataclass(frozen=True)
class AddedColumn:
    name: str
    target: ColumnTarget


@dataclass(frozen=True)
class PrimaryKeyRecord:
    source: "tuple[str, ...]" = ()
    target: "tuple[str, ...]" = ()
    generated_column: Optional[str] = None
    strategy: Optional[PrimaryKeyStrategy] = None
    default_strategy: Optional[PrimaryKeyStrategy] = None
    chosen: bool = False
    identity: Optional[str] = None


@dataclass(frozen=True)
class IndexRecord:
    source_name: str
    columns: "tuple[str, ...]"
    status: IndexStatus
    unique: bool = False
    method: Optional[str] = None
    where: Optional[str] = None
    skip: Optional[str] = None  # an IndexSkip value, or NOT_IN_STORED_SCRIPT
    changes: "tuple[IndexChange, ...]" = ()
    target_name: Optional[str] = None
    statement: Optional[str] = None


@dataclass(frozen=True)
class AddedIndex:
    origin: AddedIndexOrigin
    statement: str
    target_name: Optional[str] = None


@dataclass(frozen=True)
class ForeignKeySource:
    # ``enforced`` defaults to true, so its false (a NOT ENFORCED key) is kept.
    _KEEP: ClassVar[frozenset] = frozenset({"enforced"})
    on_delete: Optional[str] = None
    on_update: Optional[str] = None
    match_full: bool = False
    deferrable: bool = False
    initially_deferred: bool = False
    enforced: bool = True
    period: bool = False


@dataclass(frozen=True)
class ForeignKeyTarget:
    on_delete: str = "NO ACTION"
    on_update: str = "NO ACTION"
    match_full: bool = False
    deferrable: Optional[str] = None  # INITIALLY DEFERRED | INITIALLY IMMEDIATE


@dataclass(frozen=True)
class ForeignKeyRecord:
    status: ForeignKeyStatus
    name: Optional[str] = None
    columns: "tuple[str, ...]" = ()
    references: Optional[str] = None
    referenced_columns: "tuple[str, ...]" = ()
    source: Optional[ForeignKeySource] = None
    target: Optional[ForeignKeyTarget] = None
    statement: Optional[str] = None


@dataclass(frozen=True)
class CheckRecord:
    origin: ConstraintOrigin
    expression: str
    name: Optional[str] = None
    not_valid: bool = False
    on_target: bool = False


@dataclass(frozen=True)
class OtherConstraintRecord:
    kind: OtherConstraintKind
    name: str
    on_target: OtherConstraintOnTarget
    definition: Optional[str] = None


@dataclass(frozen=True)
class ObjectApply:
    """One object's apply result: ``status`` is an ``ObjectApplyStatus`` value or
    :data:`NOT_APPLIED`; ``changed_since_apply`` is True when the object's apply unit no
    longer has the digest its result recorded (it was edited after Apply)."""

    status: str = NOT_APPLIED
    detail: Optional[str] = None
    changed_since_apply: bool = False


@dataclass(frozen=True)
class TableDdl:
    create_table: str
    schema: "tuple[str, ...]" = ()
    indexes: "tuple[str, ...]" = ()
    foreign_keys: "tuple[str, ...]" = ()


@dataclass(frozen=True)
class TableRecord:
    _KEEP: ClassVar[frozenset] = frozenset({"exists_on_target"})
    source_name: str
    status: TableStatus
    severity: Classification
    apply: ObjectApply
    target_name: Optional[str] = None
    reason: Optional[str] = None
    ddl_source: DdlSource = DdlSource.GENERATED
    facts: Optional[FactsState] = None  # absent for a table the tool does not create
    exists_on_target: Optional[bool] = None  # absent: unknown (no current catalog)
    primary_key: Optional[PrimaryKeyRecord] = None
    columns: "tuple[ColumnRecord, ...]" = ()
    added_columns: "tuple[AddedColumn, ...]" = ()
    indexes: "tuple[IndexRecord, ...]" = ()
    added_indexes: "tuple[AddedIndex, ...]" = ()
    foreign_keys: "tuple[ForeignKeyRecord, ...]" = ()
    check_constraints: "tuple[CheckRecord, ...]" = ()
    other_constraints: "tuple[OtherConstraintRecord, ...]" = ()
    notes: "tuple[NoteRecord, ...]" = ()  # table-level only; column notes are on columns
    ddl: Optional[TableDdl] = None
    create_table_sha256: Optional[str] = None

    @property
    def all_notes(self) -> "list[NoteRecord]":
        return [*self.notes, *(n for c in self.columns for n in c.notes)]

    @property
    def has_changes(self) -> bool:
        """Whether the target differs from the source anywhere this record says."""
        if self.status is TableStatus.NOT_CREATED or self.facts is FactsState.UNREADABLE:
            return True
        if self.added_columns or self.added_indexes or self.other_constraints:
            return True
        if self.primary_key is not None and self.primary_key.chosen:
            return True
        for column in self.columns:
            if (
                column.target is None
                or column.type_changed
                or column.nullability_changed
                or column.generated_became_ordinary
                or column.on_update_not_carried
                or column.collation_behaviour_changes
                or column.excluded is not None
                or (column.default is not None and column.default.status in _CHANGED_DEFAULTS)
            ):
                return True
        if any(i.status is IndexStatus.NOT_CREATED or i.changes for i in self.indexes):
            return True
        if any(f.status is not ForeignKeyStatus.ADDED_AFTER_LOAD for f in self.foreign_keys):
            return True
        return any(not c.on_target for c in self.check_constraints)


@dataclass(frozen=True)
class ViewRecord:
    _KEEP: ClassVar[frozenset] = frozenset({"exists_on_target"})
    source_name: str
    status: TableStatus
    apply: ObjectApply
    target_name: Optional[str] = None
    reason: Optional[str] = None
    ddl_source: DdlSource = DdlSource.GENERATED
    exists_on_target: Optional[bool] = None
    notes: "tuple[NoteRecord, ...]" = ()
    ddl: Optional[str] = None


@dataclass(frozen=True)
class AdditionalView:
    """A helper view a stored script creates (not a source view)."""

    name: str
    ddl: str


@dataclass(frozen=True)
class NotMigratedRecord:
    """An object the tool does not create. ``classification`` is its grade where it comes
    from (Evaluation's, which Schema Conversion's note on it shares): MANUAL (Review
    needed, e.g. a trigger or routine to re-create by hand) or UNSUPPORTED (no Aurora DSQL
    form, e.g. an event), which is what blocks in the Needs attention list."""

    kind: NotMigratedKind
    name: str
    from_: NotMigratedFrom
    reason: Optional[str] = None
    action: Optional[str] = None
    classification: Classification = Classification.UNSUPPORTED


@dataclass(frozen=True)
class ExcludedColumn:
    _KEEP: ClassVar[frozenset] = frozenset({"overlay"})
    table: str
    column: str
    overlay: "tuple[str, ...]" = ()


@dataclass(frozen=True)
class ColumnExclusions:
    """The Data Migration column exclusions of the report's tables as of the export
    (``state`` NONE / SET / UNREADABLE: they could not be read, never "none").
    ``outside_scope`` counts the excluded columns of tables outside the report's scope
    (``None`` when there are none), so NONE never reads as "Data Migration has none"."""

    state: ExclusionState
    tables: "tuple[ExcludedColumn, ...]" = ()
    outside_scope: Optional[int] = None


@dataclass(frozen=True)
class ReportHeader:
    """What the report is of: the identity lines (``report_identity_lines``), the source's
    settings, the target, the current options and the apply state. Never a credential:
    ``connected`` is an endpoint."""

    source_type: SourceType
    identity: "Sequence[tuple[str, str]]" = ()
    source_zone: Optional[SourceZone] = None
    character_set_server: Optional[str] = None  # MySQL, when read
    collation_server: Optional[str] = None  # MySQL, when read
    database_collation: Optional[str] = None  # PostgreSQL
    connected: Optional[str] = None
    catalog_is_current: bool = False
    preserve_foreign_keys: bool = True
    apply_mode: str = "SKIP_IF_EXISTS"  # the current setting (not persisted)
    schema_conversion_skipped: bool = False
    apply_state: ApplyState = ApplyState.NOT_APPLIED
    source_tables: int = 0
    source_views: int = 0
    # PostgreSQL: whether Evaluation's findings (extensions, sequences, RLS, the database
    # collation) were available for the objects-not-migrated list.
    evaluation_findings: bool = True


_CHANGED_DEFAULTS = frozenset({
    DefaultStatus.DROPPED, DefaultStatus.SOURCE_TIME_ZONE, DefaultStatus.REWRITTEN,
    DefaultStatus.ADDED,
})


# ---------------------------------------------------------------------------------------
# JSON omission rule
# ---------------------------------------------------------------------------------------

_ALWAYS_KEPT = frozenset({"status", "state"})


def _omitted(key: str, value: object, keep: "frozenset[str]") -> bool:
    if value is None:
        return True
    if key in _ALWAYS_KEPT or key in keep:
        return False
    return value is False or value == "" or value == [] or value == {}


def _jsonable(value: object) -> object:
    """``value`` as JSON data under the omission rule: a dataclass becomes an object of its
    fields (a trailing ``_`` dropped from a name), an Enum its value."""
    if is_dataclass(value) and not isinstance(value, type):
        keep = getattr(type(value), "_KEEP", frozenset())
        out: dict[str, object] = {}
        for item in fields(value):
            key = item.name.rstrip("_")
            data = _jsonable(getattr(value, item.name))
            if not _omitted(key, data, keep):
                out[key] = data
        return out
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if isinstance(value, Mapping):
        out = {}
        for key, item in value.items():
            data = _jsonable(item)
            if not _omitted(str(key), data, frozenset()):
                out[str(key)] = data
        return out
    return value


def _dumps(value: object) -> str:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


# ---------------------------------------------------------------------------------------
# The type rule
# ---------------------------------------------------------------------------------------

# Integer types whose parameter is MySQL's display width, not part of the type (BIT(n) is
# a width that matters, so it is not here).
_DISPLAY_WIDTH_TYPES = frozenset(exp.DataType.INTEGER_TYPES - {exp.DataType.Type.BIT})
# Types whose parameter is a fractional-seconds precision; 6 is PostgreSQL's default, so a
# precision of 6 counts as unspecified.
_FRACTIONAL_SECONDS_TYPES = frozenset({
    exp.DataType.Type.TIME, exp.DataType.Type.TIMETZ, exp.DataType.Type.TIMESTAMP,
    exp.DataType.Type.TIMESTAMPTZ, exp.DataType.Type.TIMESTAMPLTZ,
    exp.DataType.Type.TIMESTAMPNTZ, exp.DataType.Type.DATETIME,
})


def _data_type_key(node: exp.Expression) -> object:
    """A parsed type's kind and parameters, compared across the two dialects."""
    if not isinstance(node, exp.DataType):
        return node.sql(dialect="postgres").lower()
    kind = node.this
    if not isinstance(kind, exp.DataType.Type):
        # INTERVAL DAY TO SECOND and the like: the type is its own rendering.
        return ("", node.sql(dialect="postgres").lower())
    params: tuple = ()
    if kind not in _DISPLAY_WIDTH_TYPES:
        params = tuple(_data_type_key(p) for p in node.expressions)
    if kind in _FRACTIONAL_SECONDS_TYPES and params == ("6",):
        params = ()
    return (kind.value, params)


@functools.lru_cache(maxsize=4096)
def _type_key(text: str, dialect: str) -> object:
    """:func:`_data_type_key` of ``text`` parsed in ``dialect``; ``None`` when sqlglot
    cannot read it (a user-defined type). Cached per distinct (text, dialect)."""
    try:
        return _data_type_key(exp.DataType.build(text, dialect=dialect))
    except (SqlglotError, ValueError):
        return None


def _type_changed(source_type: str, target_type: str, engine: SourceType) -> bool:
    """Whether the target column has a different type than the source column.

    Each side is parsed in its own dialect and compared by kind and parameters: MySQL's
    integer display width is ignored (``int(11)`` is ``INT``), and a time / timestamp
    precision of 6 counts as unspecified (PostgreSQL's ``timestamp(6) without time zone``
    is ``TIMESTAMP``). A rename between kinds counts (``datetime`` and ``datetime(6)`` are
    both ``TIMESTAMP`` on the target, so both changed). When either side cannot be parsed,
    the lowercased, whitespace-collapsed texts are compared. No type is rendered across
    dialects, so there is no second mapping table to keep in step with the converter."""
    dialect = "postgres" if engine is SourceType.POSTGRES else "mysql"
    source_key = _type_key(source_type, dialect)
    target_key = _type_key(target_type, "postgres")
    if source_key is None or target_key is None:
        return _collapsed(source_type).lower() != _collapsed(target_type).lower()
    return source_key != target_key


def _collapsed(text: Optional[str]) -> str:
    return " ".join((text or "").split())


# ---------------------------------------------------------------------------------------
# Defaults
# ---------------------------------------------------------------------------------------


def _default_status(
    column: ColumnDef,
    target: Optional[TargetColumnText],
    *,
    table: TableDef,
    is_postgres: bool,
    dropped_reason: Optional[str],
    session_zone_clock: bool,
    stored_script: bool,
    zone_literal: str = "",
) -> DefaultFacts:
    """What becomes of ``column``'s DEFAULT, first rule that holds:

    1. the table's generated key: KEY_GENERATION (the key line says how);
    2. a generated source column: NONE (its value is computed, never defaulted);
    3. a source default the target lacks: DROPPED, with the converter's note for it (on a
       stored-script table without one, that the script declares none);
    4. no source default, a target one: ADDED; neither: NONE;
    5. a default the conversion writes in the source's time zone: SOURCE_TIME_ZONE.
       ``zone_literal`` is the quoted zone for a column :func:`zoned_default_columns`
       names (else empty), and the target DEFAULT must write it: a stored script need not;
    6. otherwise MySQL CARRIED (the source text is MySQL's spelling, the target's
       PostgreSQL's, so the two are never compared), PostgreSQL KEPT when the
       whitespace-collapsed texts are equal, else REWRITTEN.

    A PostgreSQL identity outside the key counts as the column's default, on either side:
    the conversion drops it with a note. ``session_zone_clock`` (PostgreSQL) marks a carried
    clock default the target evaluates in the session's zone, not the source's."""
    if column.name == table.auto_increment_column:
        return DefaultFacts(DefaultStatus.KEY_GENERATION)
    if column.generated:
        return DefaultFacts(DefaultStatus.NONE)
    source_has = column.default is not None or column.identity
    target_has = target is not None and (
        target.default is not None or target.identity is not None
    )
    if source_has and not target_has:
        reason = dropped_reason
        if reason is None and stored_script:
            reason = NO_STORED_DEFAULT_REASON if target is not None else NO_STORED_COLUMN_REASON
        return DefaultFacts(DefaultStatus.DROPPED, reason=reason)
    if not source_has:
        return DefaultFacts(DefaultStatus.ADDED if target_has else DefaultStatus.NONE)
    if zone_literal and zone_literal in (target.default or ""):
        return DefaultFacts(DefaultStatus.SOURCE_TIME_ZONE)
    if not is_postgres:
        return DefaultFacts(DefaultStatus.CARRIED)
    same = _collapsed(column.default) == _collapsed(target.default if target else None)
    return DefaultFacts(
        DefaultStatus.KEPT if same else DefaultStatus.REWRITTEN,
        session_zone_clock=session_zone_clock,
    )


# ---------------------------------------------------------------------------------------
# Statement facts
# ---------------------------------------------------------------------------------------

_QUOTED_IDENTIFIER_RE = re.compile(r'"(?:[^"]|"")*"')


def _keyword_text(sql_text: str) -> str:
    """``sql_text`` with string literals, comments AND quoted identifiers blanked (same
    length, so offsets hold): a keyword search on it cannot match inside a name."""
    masked = _mask_sql_literals(sql_text)
    return _QUOTED_IDENTIFIER_RE.sub(lambda m: " " * len(m.group(0)), masked)


_FK_ACTION_RE = re.compile(
    r"\bON\s+(DELETE|UPDATE)\s+(NO\s+ACTION|RESTRICT|CASCADE|SET\s+NULL|SET\s+DEFAULT)\b"
    r"(\s*\([^()]*\))?",
    re.IGNORECASE,
)
_NOT_DEFERRABLE_RE = re.compile(r"\bNOT\s+DEFERRABLE\b", re.IGNORECASE)
_DEFERRABLE_RE = re.compile(r"\bDEFERRABLE\b", re.IGNORECASE)
_INITIALLY_RE = re.compile(r"\bINITIALLY\s+(DEFERRED|IMMEDIATE)\b", re.IGNORECASE)
_WHERE_RE = re.compile(r"\bWHERE\b", re.IGNORECASE)
_USING_RE = re.compile(r"\bUSING\b", re.IGNORECASE)


@dataclass(frozen=True)
class ForeignKeyStatementFacts:
    """What one applied ``ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY`` declares, read
    from the statement (:func:`foreign_key_statement_facts`)."""

    name: Optional[str]
    columns: "tuple[str, ...]"
    references: Optional[str]
    referenced_columns: "tuple[str, ...]"
    target: ForeignKeyTarget


def foreign_key_statement_facts(statement: str) -> ForeignKeyStatementFacts:
    """Read an applied foreign-key statement with the FK pass's own patterns.

    The constraint name, child columns and REFERENCES clause are read as the FK pass
    reads them (``core.column_exclusion``; a quoted name as written, an unquoted one
    folded). A one-part parent name is kept as written: unlike the pass's pairing, which
    resolves it against the migrated tables, the report lists every statement. ON DELETE /
    ON UPDATE / DEFERRABLE / MATCH FULL are read outside literals and quoted names; a
    missing action is NO ACTION, as PostgreSQL defaults it. Pure."""
    name_match = _FK_NAME_RE.search(statement)
    name = _unquote(name_match.group(1)) if name_match else None
    own = _FK_CHILD_COLUMNS_RE.search(statement)
    columns = (
        tuple(_unquote(c) for c in re.findall(_IDENT, own.group(1))) if own else ()
    )
    ref = _FK_REFERENCES_RE.search(statement)
    references: Optional[str] = None
    referenced: tuple[str, ...] = ()
    if ref:
        references = ".".join(_unquote(p) for p in re.findall(_IDENT, ref.group(1)))
        referenced = tuple(_unquote(c) for c in re.findall(_IDENT, ref.group(2)))
    start = ref.end() if ref else 0
    keywords = _keyword_text(statement)[start:]
    tail = statement[start:]
    actions = {"DELETE": "NO ACTION", "UPDATE": "NO ACTION"}
    for match in _FK_ACTION_RE.finditer(keywords):
        action = " ".join(match.group(2).upper().split())
        if match.group(3):
            action += " " + _collapsed(tail[match.start(3):match.end(3)])
        actions[match.group(1).upper()] = action
    deferrable: Optional[str] = None
    if not _NOT_DEFERRABLE_RE.search(keywords):
        initially = _INITIALLY_RE.search(keywords)
        timing = initially.group(1).upper() if initially else "IMMEDIATE"
        if _DEFERRABLE_RE.search(keywords) or timing == "DEFERRED":
            deferrable = f"INITIALLY {timing}"
    return ForeignKeyStatementFacts(
        name=name or None,
        columns=columns,
        references=references,
        referenced_columns=referenced,
        target=ForeignKeyTarget(
            on_delete=actions["DELETE"],
            on_update=actions["UPDATE"],
            match_full=_FK_MATCH_FULL_RE.search(keywords) is not None,
            deferrable=deferrable,
        ),
    )


def _index_changes(index: IndexDef, target_name: str, statement: str) -> "tuple[IndexChange, ...]":
    """How an applied ``CREATE INDEX ASYNC`` differs from its source index."""
    keywords = _keyword_text(statement)
    changes: list[IndexChange] = []
    if target_name != pg_stored_name(index.name):
        changes.append(IndexChange.RENAMED)
    if (index.where or "").strip() and not _WHERE_RE.search(keywords):
        changes.append(IndexChange.PREDICATE_DROPPED)
    if index.prefix_lengths:
        changes.append(IndexChange.PREFIX_DROPPED)
    method = (index.method or "").strip().lower()
    if method and method != "btree" and not _USING_RE.search(keywords):
        changes.append(IndexChange.METHOD_TO_BTREE)
    return tuple(changes)


def _created_name(ddl: Optional[str]) -> Optional[str]:
    try:
        return parse_create_object(ddl or "")[0]
    except SchemaApplyError:
        return None


# ---------------------------------------------------------------------------------------
# Records
# ---------------------------------------------------------------------------------------


def _note(note: ConversionWarning) -> NoteRecord:
    return NoteRecord(
        classification=note.classification,
        kind=getattr(note, "kind", None) or ConversionNoteKind.LOSS,
        message=note.message,
    )


def _object_apply(
    apply: Optional[ObjectApply],
    exists_on_target: Optional[bool],
    apply_mode: object,
    *,
    stored_script: bool = False,
) -> ObjectApply:
    """``apply`` as the record states it. A NOT_APPLIED object that exists on the target
    under Skip mode is told what Apply will do with it: Apply all leaves it as it is, and so
    does its own Apply to target -- unless its DDL is a stored script, which that button
    replaces (``_apply_should_replace``: an edit forces Replace, after a confirmation)."""
    if apply is not None and apply.status != NOT_APPLIED:
        return apply
    mode = str(getattr(apply_mode, "value", apply_mode))
    if exists_on_target is True and mode == "SKIP_IF_EXISTS":
        return ObjectApply(
            NOT_APPLIED,
            detail=SKIP_MODE_EXISTING_EDITED_NOTE if stored_script else SKIP_MODE_EXISTING_NOTE,
            changed_since_apply=bool(apply and apply.changed_since_apply),
        )
    return apply or ObjectApply()


def _column_source(
    column: ColumnDef, table: TableDef, render_default: Optional[Callable[[ColumnDef], str]]
) -> ColumnSource:
    default = column.default
    if default is not None and render_default is not None:
        default = render_default(column)
    generated = None
    if column.generated:
        generated = GeneratedSource(
            kind=column.generated_kind,
            expression=column.generated_expression or column.mysql_generated_expression,
        )
    return ColumnSource(
        type=column.mysql_type,
        nullable=column.nullable,
        not_null_not_valid=column.not_null_not_valid,
        default=default,
        default_is_expression=column.default_is_expression,
        auto_increment=column.name == table.auto_increment_column,
        identity=column.identity_generation if column.identity else None,
        generated=generated,
        collation=column.collation,
        on_update_current_timestamp=column.auto_update_timestamp,
    )


def _column_target(column: TargetColumnText, primary_key: "Sequence[str]") -> ColumnTarget:
    return ColumnTarget(
        type=column.type,
        nullable=not column.rejects_null(primary_key),
        default=column.default,
        identity=column.identity,
        generated=column.generated,
        collation=column.collation,
        checks=tuple(check.text for check in column.checks),
    )


def table_record(
    table: TableDef,
    applied: TableConversion,
    *,
    source_type: SourceType,
    notes: "Sequence[ConversionWarning]",
    index_name: "Callable[[str], Optional[str]]",
    render_source_default: "Optional[Callable[[ColumnDef], str]]",
    stored_script: bool = False,
    not_created_reason: Optional[str] = None,
    preserve_foreign_keys: bool = True,
    index_renames: "Optional[Mapping[str, str]]" = None,
    source_zone: Optional[SourceZone] = None,
    apply: Optional[ObjectApply] = None,
    apply_mode: object = "SKIP_IF_EXISTS",
    exists_on_target: Optional[bool] = None,
    excluded: "Optional[Mapping[str, Sequence[str]]]" = None,
) -> TableRecord:
    """The report record of one source table. Pure; reads only the DDL texts it is given.

    ``applied`` is the table's APPLIED conversion (``applied_table_conversions``: the
    stored script when there is one, the FK toggle applied) and ``notes`` its effective
    notes (``effective_table_notes``: the key-strategy swap done). ``stored_script`` is
    the caption's rule (an edit is stored and the conversion is no name-collision
    placeholder). ``not_created_reason`` is ``_table_manual_reason(applied)``: given, the
    tool does not create the table and only the source facts are listed.

    ``index_name`` reads the name a ``CREATE INDEX`` gives its index as the catalog stores
    it -- the index pass's own reader (``_stored_index_name``). ``render_source_default``
    renders a source DEFAULT for display: for MySQL the screen's ``_render_source_default``
    (information_schema stores a literal unquoted, so ``pending`` is ``'pending'``); for
    PostgreSQL ``None`` (the recorded text is PostgreSQL's own). Required, so a caller
    cannot forget the MySQL one.

    ``index_renames`` is the conversion's ``index_renames`` entry for the table,
    ``source_zone`` the zone the conversion writes clock defaults in (``resolve_source_zone``
    of the inventory's settings), ``apply`` the object's apply result, ``apply_mode`` the
    current Skip / Replace setting, ``exists_on_target`` the browsed catalog's answer
    (``None``: unknown) and ``excluded`` the Data Migration exclusions of this table
    (column -> the overlay's ``DROP NOT NULL`` / ``DROP DEFAULT``, possibly empty).
    """
    is_postgres = source_type is SourceType.POSTGRES
    source_names = {column.name for column in table.columns}
    column_notes: dict[str, list[NoteRecord]] = {}
    table_notes: list[NoteRecord] = []
    for note in notes:
        if note.column_name and note.column_name in source_names:
            column_notes.setdefault(note.column_name, []).append(_note(note))
        else:
            table_notes.append(_note(note))
    excluded = excluded or {}
    common = dict(
        source_name=table.name,
        severity=loss_severity(notes),
        apply=_object_apply(apply, exists_on_target, apply_mode, stored_script=stored_script),
        ddl_source=DdlSource.STORED_SCRIPT if stored_script else DdlSource.GENERATED,
        exists_on_target=exists_on_target,
        notes=tuple(table_notes),
    )

    def source_only_columns() -> "tuple[ColumnRecord, ...]":
        return tuple(
            ColumnRecord(
                name=column.name,
                source=_column_source(column, table, render_source_default),
                excluded=_exclusion(excluded, column.name),
                notes=tuple(column_notes.get(column.name, ())),
            )
            for column in table.columns
        )

    if not_created_reason is not None:
        return TableRecord(
            status=TableStatus.NOT_CREATED,
            reason=not_created_reason,
            primary_key=PrimaryKeyRecord(
                source=tuple(table.primary_key),
                generated_column=table.auto_increment_column,
            ),
            columns=source_only_columns(),
            **common,
        )

    ddl = applied.target_ddl
    text = parse_target_column_texts(ddl)
    target_key = tuple(parse_target_primary_key(ddl, for_exclusion=True))
    strategy = primary_key_strategy_from_ddl(table, ddl)
    default_strategy = (
        default_primary_key_strategy(table, is_postgres=is_postgres)
        if table.auto_increment_column
        else None
    )
    targets = {column.name: column for column in text.columns} if text else {}
    generated_key = targets.get(table.auto_increment_column or "")
    primary_key = PrimaryKeyRecord(
        source=tuple(table.primary_key),
        target=target_key,
        generated_column=table.auto_increment_column,
        strategy=strategy,
        default_strategy=default_strategy,
        chosen=strategy != default_strategy,
        identity=generated_key.identity if generated_key is not None else None,
    )
    statements = TableDdl(
        create_table=ddl,
        schema=tuple(applied.schema_ddls),
        indexes=tuple(applied.index_ddls),
        foreign_keys=tuple(applied.foreign_key_ddls),
    )
    applied_index_names = [index_name(statement) for statement in applied.index_ddls]
    indexes, added_indexes = _index_records(
        rekeyed_table(table, ddl, is_postgres=is_postgres) if stored_script else table,
        applied.index_ddls,
        applied_index_names,
        is_postgres=is_postgres,
        composite=strategy is PrimaryKeyStrategy.COMPOSITE_KEY,
        index_renames=index_renames,
        stored_script=stored_script,
    )
    foreign_keys = _foreign_key_records(
        table, applied.foreign_key_ddls,
        preserve_foreign_keys=preserve_foreign_keys, stored_script=stored_script,
    )
    target_index_names = {name for name in applied_index_names if name}
    other_constraints = _other_constraint_records(
        table, target_index_names, has_target_key=bool(target_key),
        index_renames=index_renames,
    )
    common_target = dict(
        target_name=_created_name(ddl),
        primary_key=primary_key,
        indexes=indexes,
        added_indexes=added_indexes,
        foreign_keys=foreign_keys,
        other_constraints=other_constraints,
        ddl=statements,
        create_table_sha256=ddl_digest(ddl),
    )
    if text is None:
        # Only the source columns: what the CREATE TABLE declares (its CHECKs too) is
        # unknown, and the DDL is shown instead.
        return TableRecord(
            status=TableStatus.CONVERTED,
            facts=FactsState.UNREADABLE,
            columns=source_only_columns(),
            **common_target,
            **common,
        )

    dropped = {
        column.name: message
        for column, message in dropped_default_notes(table, is_postgres=is_postgres)
    }
    zoned = set(zoned_default_columns(table, source_zone, is_postgres=is_postgres))
    # Every zoned rendering (SourceZone.clock_sql and the rest) quotes the zone.
    zone_literal = _sql_string(source_zone.zone) if zoned and source_zone is not None else ""
    unzoned = set(unzoned_clock_default_columns(table, source_zone)) if is_postgres else set()
    columns: list[ColumnRecord] = []
    for column in table.columns:
        found = targets.get(column.name)
        target = _column_target(found, target_key) if found is not None else None
        columns.append(ColumnRecord(
            name=column.name,
            source=_column_source(column, table, render_source_default),
            target=target,
            type_changed=(
                target is not None
                and _type_changed(column.mysql_type, target.type, source_type)
            ),
            default=_default_status(
                column, found, table=table, is_postgres=is_postgres,
                dropped_reason=dropped.get(column.name),
                session_zone_clock=column.name in unzoned,
                stored_script=stored_script,
                zone_literal=zone_literal if column.name in zoned else "",
            ),
            generated_became_ordinary=(
                column.generated and target is not None and target.generated is None
            ),
            on_update_not_carried=column.auto_update_timestamp,
            collation_behaviour_changes=(
                target is not None
                and collation_changes_behaviour(column, is_postgres=is_postgres)
            ),
            excluded=_exclusion(excluded, column.name),
            notes=tuple(column_notes.get(column.name, ())),
        ))
    added_columns = tuple(
        AddedColumn(name=found.name, target=_column_target(found, target_key))
        for found in text.columns
        if found.name not in source_names
    )
    return TableRecord(
        status=TableStatus.CONVERTED,
        facts=FactsState.READ,
        columns=tuple(columns),
        added_columns=added_columns,
        check_constraints=_check_records(table, text),
        **common_target,
        **common,
    )


def _exclusion(
    excluded: "Mapping[str, Sequence[str]]", column: str
) -> Optional[ColumnExclusion]:
    if column not in excluded:
        return None
    return ColumnExclusion(overlay=tuple(excluded[column] or ()))


def _index_records(
    table: TableDef,
    statements: "Sequence[str]",
    names: "Sequence[Optional[str]]",
    *,
    is_postgres: bool,
    composite: bool,
    index_renames: "Optional[Mapping[str, str]]",
    stored_script: bool,
) -> "tuple[tuple[IndexRecord, ...], tuple[AddedIndex, ...]]":
    """Each source index (its plan entry matched to an applied statement by the name it
    carries), then the applied statements no source index accounts for."""
    by_name: dict[str, int] = {}
    for position, name in enumerate(names):
        if name is not None:
            by_name.setdefault(name, position)
    used: set[int] = set()
    records: list[IndexRecord] = []
    plan = secondary_index_plan(
        table,
        is_postgres=is_postgres,
        reserved_secondary=1 if composite else 0,
        index_names=index_renames,
    )
    for entry in plan:
        index = entry.index
        common = dict(
            source_name=index.name,
            columns=tuple(index.columns),
            unique=index.unique,
            method=index.method,
            where=index.where,
        )
        position = by_name.get(pg_stored_name(entry.emitted_name))
        if position is not None and position not in used:
            used.add(position)
            target_name = names[position] or entry.emitted_name
            records.append(IndexRecord(
                status=IndexStatus.CREATED_ASYNC,
                target_name=target_name,
                statement=statements[position],
                changes=_index_changes(index, target_name, statements[position]),
                **common,
            ))
            continue
        skip = entry.skip.value if entry.skip is not None else None
        if skip is None and stored_script:
            skip = NOT_IN_STORED_SCRIPT
        records.append(IndexRecord(status=IndexStatus.NOT_CREATED, skip=skip, **common))
    composite_ddl = _composite_unique_index_ddl(table) if composite else None
    added = tuple(
        AddedIndex(
            origin=(
                AddedIndexOrigin.COMPOSITE_KEY_UNIQUENESS
                if statement == composite_ddl
                else AddedIndexOrigin.STORED_SCRIPT
            ),
            target_name=names[position],
            statement=statement,
        )
        for position, statement in enumerate(statements)
        if position not in used
    )
    return tuple(records), added


def _foreign_key_records(
    table: TableDef,
    statements: "Sequence[str]",
    *,
    preserve_foreign_keys: bool,
    stored_script: bool,
) -> "tuple[ForeignKeyRecord, ...]":
    """Each source foreign key, paired with its applied statement by constraint name, then
    the applied statements no source key accounts for (a stored script's own)."""
    facts = [foreign_key_statement_facts(statement) for statement in statements]
    by_name: dict[str, int] = {}
    for position, fact in enumerate(facts):
        if fact.name is not None:
            by_name.setdefault(fact.name, position)
    used: set[int] = set()
    records: list[ForeignKeyRecord] = []
    for fk in table.foreign_keys:
        source = ForeignKeySource(
            on_delete=fk.on_delete,
            on_update=fk.on_update,
            match_full=fk.match_full,
            deferrable=fk.is_deferrable,
            initially_deferred=fk.initially_deferred,
            enforced=fk.enforced,
            period=fk.period,
        )
        common = dict(name=fk.name, source=source)
        position = by_name.get(fk.name)
        if not fk.enforced:
            status = ForeignKeyStatus.NOT_CREATED_NOT_ENFORCED
        elif fk.period:
            status = ForeignKeyStatus.NOT_CREATED_PERIOD
        elif not preserve_foreign_keys:
            status = ForeignKeyStatus.STRIPPED
        elif position is None or position in used:
            status = (
                ForeignKeyStatus.NOT_IN_STORED_SCRIPT
                if stored_script
                else ForeignKeyStatus.STRIPPED
            )
        else:
            used.add(position)
            fact = facts[position]
            records.append(ForeignKeyRecord(
                status=ForeignKeyStatus.ADDED_AFTER_LOAD,
                columns=fact.columns or tuple(fk.columns),
                references=fact.references or fk.referenced_table,
                referenced_columns=fact.referenced_columns or tuple(fk.referenced_columns),
                target=fact.target,
                statement=statements[position],
                **common,
            ))
            continue
        records.append(ForeignKeyRecord(
            status=status,
            columns=tuple(fk.columns),
            references=fk.referenced_table,
            referenced_columns=tuple(fk.referenced_columns),
            **common,
        ))
    for position, fact in enumerate(facts):
        if position in used:
            continue
        records.append(ForeignKeyRecord(
            status=ForeignKeyStatus.ADDED_BY_STORED_SCRIPT,
            name=fact.name,
            columns=fact.columns,
            references=fact.references,
            referenced_columns=fact.referenced_columns,
            target=fact.target,
            statement=statements[position],
        ))
    return tuple(records)


def _check_records(table: TableDef, text: TargetTableText) -> "tuple[CheckRecord, ...]":
    """The source CHECKs, then the target's table-level CHECKs. A source CHECK is never
    re-emitted by the conversion; it is on the target when a target CHECK (inline or
    table-level) carries its name. A column's inline CHECKs are listed on the column."""
    target_names = {check.name for check in text.checks if check.name}
    target_names.update(
        check.name for column in text.columns for check in column.checks if check.name
    )
    records = [
        CheckRecord(
            origin=ConstraintOrigin.SOURCE,
            name=check.name,
            expression=check.expression,
            not_valid=check.not_valid,
            on_target=check.name in target_names,
        )
        for check in table.check_constraints
    ]
    records.extend(
        CheckRecord(
            origin=ConstraintOrigin.TARGET, name=check.name, expression=check.text,
            on_target=True,
        )
        for check in text.checks
    )
    return tuple(records)


def _other_constraint_records(
    table: TableDef,
    target_index_names: "set[str]",
    *,
    has_target_key: bool,
    index_renames: "Optional[Mapping[str, str]]",
) -> "tuple[OtherConstraintRecord, ...]":
    """The PostgreSQL rules Aurora DSQL cannot enforce: an EXCLUDE constraint is not
    created; a WITHOUT OVERLAPS or DEFERRABLE key is an ordinary key when the target has
    the key (the primary key, or its index among the applied ones), else not created."""
    renamed = index_renames or {}

    def on_target(primary: bool, index: Optional[str]) -> OtherConstraintOnTarget:
        if (primary and has_target_key) or (
            index and pg_stored_name(renamed.get(index, index)) in target_index_names
        ):
            return OtherConstraintOnTarget.ORDINARY_KEY
        return OtherConstraintOnTarget.NOT_CREATED

    records = [
        OtherConstraintRecord(
            kind=OtherConstraintKind.EXCLUDE, name=item.name,
            definition=item.definition, on_target=OtherConstraintOnTarget.NOT_CREATED,
        )
        for item in table.exclusion_constraints
    ]
    for kind, items in (
        (OtherConstraintKind.WITHOUT_OVERLAPS, table.temporal_keys),
        (OtherConstraintKind.DEFERRABLE_KEY, table.deferrable_keys),
    ):
        records.extend(
            OtherConstraintRecord(
                kind=kind, name=item.name, definition=item.definition,
                on_target=on_target(item.primary, item.index),
            )
            for item in items
        )
    return tuple(records)


def view_record(
    view: ViewConversion,
    *,
    applied_ddl: Optional[str],
    notes: "Optional[Sequence[ConversionWarning]]" = None,
    stored_script: bool = False,
    apply: Optional[ObjectApply] = None,
    apply_mode: object = "SKIP_IF_EXISTS",
    exists_on_target: Optional[bool] = None,
) -> ViewRecord:
    """The report record of one source view. ``applied_ddl`` is its ``applied_view_ddls``
    entry: an auto-converted view's DDL (its stored edit when there is one), ``None`` for a
    view the tool does not create. Such a view's reason is its name-collision placeholder
    text, else its first LOSS note, else that it needs reimplementing; a stored edit of it
    is never applied. ``notes`` default to the view conversion's own. Pure."""
    notes = list(view.warnings if notes is None else notes)
    created = bool(view.auto_converted and applied_ddl)
    common = dict(
        source_name=view.view,
        apply=_object_apply(
            apply, exists_on_target, apply_mode, stored_script=stored_script and created
        ),
        exists_on_target=exists_on_target,
        notes=tuple(_note(note) for note in notes),
    )
    if created:
        return ViewRecord(
            status=TableStatus.CONVERTED,
            target_name=_created_name(applied_ddl),
            ddl_source=DdlSource.STORED_SCRIPT if stored_script else DdlSource.GENERATED,
            ddl=applied_ddl,
            **common,
        )
    if is_name_collision_placeholder(view.target_ddl):
        reason = view.target_ddl.lstrip().lstrip("-").strip()
    else:
        losses = split_conversion_notes(notes)[0]
        reason = losses[0].message if losses else VIEW_NOT_CONVERTED_REASON
    return ViewRecord(status=TableStatus.NOT_CREATED, reason=reason, **common)


# ---------------------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------------------


# Statements the FK pass runs; what a stored script changed about the source's keys.
_FK_ADDED = frozenset({ForeignKeyStatus.ADDED_AFTER_LOAD, ForeignKeyStatus.ADDED_BY_STORED_SCRIPT})
_FK_BY_SCRIPT = frozenset({
    ForeignKeyStatus.NOT_IN_STORED_SCRIPT, ForeignKeyStatus.ADDED_BY_STORED_SCRIPT,
})


class ReportSummary:
    """The report's counts, added to one record at a time (:meth:`add_table`, ...).

    Foreign keys: ``added_after_load`` counts every statement the FK pass runs (the
    source's and a stored script's own), ``not_created`` every source key without one
    (NOT ENFORCED, PERIOD, or left out of a stored script), ``changed_by_script`` what a
    stored script left out or added. Notes: ``unsupported`` / ``review_needed`` are LOSS
    notes by classification, ``recommendations`` the RECOMMENDATION notes."""

    def __init__(self) -> None:
        self.tables = dict.fromkeys(
            ("in_scope", "converted", "not_created", "stored_script", "key_strategy_chosen"), 0
        )
        self.key_strategy = dict.fromkeys(
            ("IDENTITY_WITH_CACHE", "KEEP_INTEGER", "COMPOSITE_KEY", "NOT_APPLICABLE"), 0
        )
        self.columns = dict.fromkeys(
            ("total", "type_changed", "with_loss_notes", "nullability_changed"), 0
        )
        self.defaults = dict.fromkeys(("DROPPED", "SOURCE_TIME_ZONE", "REWRITTEN", "ADDED"), 0)
        self.column_flags = dict.fromkeys(
            ("generated_became_ordinary", "on_update_not_carried",
             "collation_behaviour_changes", "excluded"), 0
        )
        self.indexes = dict.fromkeys(("created_async", "not_created", "changed", "added"), 0)
        self.foreign_keys = dict.fromkeys(
            ("added_after_load", "stripped", "not_created", "changed_by_script"), 0
        )
        self.check_constraints = dict.fromkeys(("source_not_carried", "on_target"), 0)
        self.other_constraints_not_enforced = 0
        self.views = dict.fromkeys(("converted", "not_created"), 0)
        self.not_migrated = dict.fromkeys((kind.value for kind in NotMigratedKind), 0)
        self.notes = dict.fromkeys(("unsupported", "review_needed", "recommendations"), 0)
        self.apply = dict.fromkeys((*_APPLY_STATUSES, "CHANGED_SINCE_APPLY"), 0)

    def _add_notes(self, notes: "Iterable[NoteRecord]") -> None:
        for note in notes:
            if note.kind is ConversionNoteKind.RECOMMENDATION:
                self.notes["recommendations"] += 1
            elif note.classification is Classification.UNSUPPORTED:
                self.notes["unsupported"] += 1
            elif note.classification is Classification.MANUAL:
                self.notes["review_needed"] += 1

    def _add_apply(self, apply: ObjectApply) -> None:
        status = apply.status if apply.status in self.apply else NOT_APPLIED
        self.apply[status] += 1
        if apply.changed_since_apply:
            self.apply["CHANGED_SINCE_APPLY"] += 1

    def add_table(self, record: TableRecord) -> None:
        self.tables["in_scope"] += 1
        converted = record.status is TableStatus.CONVERTED
        self.tables["converted" if converted else "not_created"] += 1
        if record.ddl_source is DdlSource.STORED_SCRIPT:
            self.tables["stored_script"] += 1
        if converted and record.primary_key is not None:
            key = record.primary_key
            self.key_strategy[key.strategy.value if key.strategy else "NOT_APPLICABLE"] += 1
            self.tables["key_strategy_chosen"] += int(key.chosen)
        self._add_apply(record.apply)
        self._add_notes(record.all_notes)
        for column in record.columns:
            self.columns["total"] += 1
            self.columns["type_changed"] += int(column.type_changed)
            self.columns["nullability_changed"] += int(column.nullability_changed)
            self.columns["with_loss_notes"] += int(
                any(n.kind is not ConversionNoteKind.RECOMMENDATION for n in column.notes)
            )
            if column.default is not None and column.default.status.value in self.defaults:
                self.defaults[column.default.status.value] += 1
            self.column_flags["generated_became_ordinary"] += int(
                column.generated_became_ordinary
            )
            self.column_flags["on_update_not_carried"] += int(column.on_update_not_carried)
            self.column_flags["collation_behaviour_changes"] += int(
                column.collation_behaviour_changes
            )
            self.column_flags["excluded"] += int(column.excluded is not None)
        for index in record.indexes:
            created = index.status is IndexStatus.CREATED_ASYNC
            self.indexes["created_async" if created else "not_created"] += 1
            self.indexes["changed"] += int(created and bool(index.changes))
        self.indexes["added"] += len(record.added_indexes)
        for fk in record.foreign_keys:
            if fk.status in _FK_ADDED:
                self.foreign_keys["added_after_load"] += 1
            elif fk.status is ForeignKeyStatus.STRIPPED:
                self.foreign_keys["stripped"] += 1
            else:
                self.foreign_keys["not_created"] += 1
            if fk.status in _FK_BY_SCRIPT:
                self.foreign_keys["changed_by_script"] += 1
        for check in record.check_constraints:
            if check.origin is ConstraintOrigin.SOURCE and not check.on_target:
                self.check_constraints["source_not_carried"] += 1
            elif check.origin is ConstraintOrigin.TARGET:
                self.check_constraints["on_target"] += 1
        # The inline ones are on their columns.
        targets = [c.target for c in record.columns] + [a.target for a in record.added_columns]
        for target in targets:
            if target is not None:
                self.check_constraints["on_target"] += len(target.checks)
        self.other_constraints_not_enforced += len(record.other_constraints)

    def add_view(self, record: ViewRecord) -> None:
        converted = record.status is TableStatus.CONVERTED
        self.views["converted" if converted else "not_created"] += 1
        self._add_apply(record.apply)
        self._add_notes(record.notes)

    def add_not_migrated(self, record: NotMigratedRecord) -> None:
        self.not_migrated[record.kind.value] += 1

    def as_json(self) -> dict:
        return {
            "tables": {**self.tables, "key_strategy": dict(self.key_strategy)},
            "columns": {
                **self.columns,
                "defaults": dict(self.defaults),
                **self.column_flags,
            },
            "indexes": dict(self.indexes),
            "foreign_keys": dict(self.foreign_keys),
            "check_constraints": dict(self.check_constraints),
            "other_constraints_not_enforced": self.other_constraints_not_enforced,
            "views": dict(self.views),
            "not_migrated": dict(self.not_migrated),
            "notes": dict(self.notes),
        }


# ---------------------------------------------------------------------------------------
# JSON
# ---------------------------------------------------------------------------------------


def _metadata_key(label: str) -> str:
    """Evaluation's metadata key: the label in snake_case."""
    return re.sub(r"[^a-z0-9]+", "_", label.lower()).strip("_")


def _header_json(header: ReportHeader, summary: ReportSummary) -> dict:
    is_postgres = header.source_type is SourceType.POSTGRES
    zone = header.source_zone
    source: dict[str, object] = {"engine": header.source_type.value}
    if zone is not None:
        source["time_zone"] = {"kind": zone.kind, "zone": zone.zone, "setting": zone.setting}
    if is_postgres:
        source["database_collation"] = header.database_collation
    else:
        source["character_set_server"] = header.character_set_server
        source["collation_server"] = header.collation_server
    return {
        "format": REPORT_FORMAT,
        "format_version": REPORT_FORMAT_VERSION,
        "metadata": {_metadata_key(label): value for label, value in header.identity},
        "source": source,
        "target": {
            "collation": TARGET_COLLATION,
            "connected": header.connected,
            "catalog_is_current": header.catalog_is_current,
        },
        "options": {
            "preserve_foreign_keys": header.preserve_foreign_keys,
            "apply_mode": str(getattr(header.apply_mode, "value", header.apply_mode)),
            "schema_conversion_skipped": header.schema_conversion_skipped,
        },
        "apply": {"state": header.apply_state, "counts": dict(summary.apply)},
        "scope": {
            "tables": summary.tables["in_scope"],
            "source_tables": header.source_tables,
            "views": summary.views["converted"] + summary.views["not_created"],
            "source_views": header.source_views,
        },
        "summary": summary.as_json(),
    }


def render_report_json(
    header: ReportHeader,
    tables: "Iterable[TableRecord]",
    views: "Iterable[ViewRecord]" = (),
    *,
    additional_views: "Sequence[AdditionalView]" = (),
    not_migrated: "Sequence[NotMigratedRecord]" = (),
    column_exclusions: Optional[ColumnExclusions] = None,
) -> str:
    """The report as compact JSON (``format_version`` 1; the omission rule in the module
    docstring). ``tables`` / ``views`` may be generators: each record is dumped and counted
    as it arrives, then dropped; the header and summary go first and every piece is joined
    once. ``column_exclusions`` ``None`` leaves the section out (not read for this report)."""
    summary = ReportSummary()
    not_migrated = list(not_migrated)
    body: list[str] = []
    for key, records, add in (
        ("tables", tables, summary.add_table),
        ("views", views, summary.add_view),
    ):
        opened = False
        for record in records:
            add(record)
            body.append(("," if opened else f',"{key}":[') + _dumps(_jsonable(record)))
            opened = True
        if opened:
            body.append("]")
    for record in not_migrated:
        summary.add_not_migrated(record)
    for key, value in (
        ("additional_views", list(additional_views)),
        ("not_migrated", list(not_migrated)),
        ("column_exclusions", column_exclusions),
    ):
        data = _jsonable(value)
        if not _omitted(key, data, frozenset()):
            body.append(f',"{key}":' + _dumps(data))
    head = _dumps(_jsonable(_header_json(header, summary)))
    return "".join([head[:-1], *body, "}"])


# ---------------------------------------------------------------------------------------
# HTML
# ---------------------------------------------------------------------------------------


def _esc(value: object) -> str:
    return html.escape("" if value is None else str(value), quote=True)


_TONE_BACKGROUNDS = {
    "ok": _HTML_CLASS_COLOR[Classification.AUTO],
    "warn": _HTML_CLASS_COLOR[Classification.MANUAL],
    "bad": _HTML_CLASS_COLOR[Classification.UNSUPPORTED],
    "info": _HTML_ADVISORY_COLOR,
}
_SEVERITY_TONES = {
    Classification.AUTO: "ok",
    Classification.MANUAL: "warn",
    Classification.UNSUPPORTED: "bad",
}
_REPORT_CSS = (
    REPORT_BASE_CSS
    + "".join(f".{tone}{{background:{color};}}\n" for tone, color in _TONE_BACKGROUNDS.items())
    + ".c{display:inline-block;border-radius:3px;padding:0 6px;font-size:12px;}\n"
    ".tiles{display:flex;flex-wrap:wrap;gap:12px;margin:8px 0;}\n"
    ".tile{border:1px solid #ddd;border-left-width:4px;border-radius:4px;"
    "padding:8px 12px;min-width:12em;font-size:13px;}\n"
    ".tile b{display:block;font-size:20px;}\n"
    + "".join(
        f".tile-{tone}{{border-left-color:{_CHART_CLASS_COLORS[severity]};}}\n"
        for severity, tone in _SEVERITY_TONES.items()
    )
    + "details.obj{border:1px solid #ddd;border-radius:4px;margin:6px 0;padding:4px 8px;}\n"
    "details.obj>summary{cursor:pointer;font-size:13px;}\n"
    "details.obj h3{font-size:13px;}\n"
    ".muted{color:#666;}\n"
    "pre{white-space:pre-wrap;font-size:12px;background:#fafafa;border:1px solid #ddd;"
    "padding:8px;}\n"
    ".foot{color:#666;font-size:12px;margin-top:24px;}\n"
)
# The filter bar's behaviour. Constant: no report data is ever written into it (it reads
# the escaped data-name / data-flags attributes).
_REPORT_SCRIPT = (
    "<script>\n"
    "(function(){\n"
    "var q=document.getElementById('f-search'),s=document.getElementById('f-show'),"
    "c=document.getElementById('f-count');\n"
    "var items=document.querySelectorAll('#tables>details');\n"
    "function apply(){var t=(q.value||'').toLowerCase(),f=s.value,n=0;\n"
    "items.forEach(function(d){var ok=(!t||d.dataset.name.indexOf(t)>=0)&&"
    "(!f||(' '+d.dataset.flags+' ').indexOf(' '+f+' ')>=0);d.hidden=!ok;if(ok)n++;});\n"
    "c.textContent=n+' of '+items.length+' shown';}\n"
    "if(q){q.addEventListener('input',apply);s.addEventListener('change',apply);\n"
    "document.getElementById('f-expand').addEventListener('click',function(){"
    "items.forEach(function(d){if(!d.hidden)d.open=true;});});\n"
    "document.getElementById('f-collapse').addEventListener('click',function(){"
    "items.forEach(function(d){d.open=false;});});\n"
    "apply();}\n"
    "function reveal(){var d=document.getElementById(location.hash.slice(1));"
    "if(d&&d.tagName==='DETAILS')d.open=true;}\n"
    "window.addEventListener('hashchange',reveal);reveal();\n"
    "})();\n"
    "</script>\n"
)

_DEFAULT_LABELS = {
    DefaultStatus.KEY_GENERATION: ("key generation (see the key line)", ""),
    DefaultStatus.CARRIED: ("carried", ""),
    DefaultStatus.KEPT: ("kept", ""),
    DefaultStatus.REWRITTEN: ("rewritten", "info"),
    DefaultStatus.SOURCE_TIME_ZONE: ("written in the source time zone", "info"),
    DefaultStatus.DROPPED: ("dropped", "warn"),
    DefaultStatus.ADDED: ("added", "info"),
}
_SKIP_LABELS = {
    IndexSkip.EXPRESSION_INDEX.value: "an expression index (reflected without its expression)",
    IndexSkip.FULLTEXT_OR_SPATIAL.value: "FULLTEXT / SPATIAL: no Aurora DSQL equivalent",
    IndexSkip.MORE_THAN_8_COLUMNS.value: "more than 8 key columns",
    IndexSkip.UNINDEXABLE_COLUMN.value: "over a column Aurora DSQL cannot index",
    IndexSkip.UNCARRIABLE_UNIQUE_PREDICATE.value: (
        "a partial UNIQUE index whose predicate cannot be carried"
    ),
    IndexSkip.OVER_INDEX_LIMIT.value: "over the per-table index limit",
    NOT_IN_STORED_SCRIPT: "not in your stored script",
}
_CHANGE_LABELS = {
    IndexChange.RENAMED: "renamed",
    IndexChange.PREDICATE_DROPPED: "predicate dropped",
    IndexChange.PREFIX_DROPPED: "prefix dropped: indexes the full column",
    IndexChange.METHOD_TO_BTREE: "created as btree",
}
_ADDED_INDEX_LABELS = {
    AddedIndexOrigin.COMPOSITE_KEY_UNIQUENESS: "keeps the source key unique (composite key)",
    AddedIndexOrigin.STORED_SCRIPT: "added by your stored script",
}
_FK_LABELS = {
    ForeignKeyStatus.ADDED_AFTER_LOAD: ("Added after the data load", "ok"),
    ForeignKeyStatus.STRIPPED: ("Stripped", "warn"),
    ForeignKeyStatus.NOT_CREATED_NOT_ENFORCED: ("Not created: NOT ENFORCED on the source", "warn"),
    ForeignKeyStatus.NOT_CREATED_PERIOD: ("Not created: a PERIOD key", "warn"),
    ForeignKeyStatus.NOT_IN_STORED_SCRIPT: ("Not in your stored script", "warn"),
    ForeignKeyStatus.ADDED_BY_STORED_SCRIPT: ("Added by your stored script", "info"),
}
_OTHER_KIND_LABELS = {
    OtherConstraintKind.EXCLUDE: "EXCLUDE",
    OtherConstraintKind.WITHOUT_OVERLAPS: "WITHOUT OVERLAPS key",
    OtherConstraintKind.DEFERRABLE_KEY: "DEFERRABLE key",
}
_OTHER_ON_TARGET_LABELS = {
    OtherConstraintOnTarget.NOT_CREATED: ("not created", "warn"),
    OtherConstraintOnTarget.ORDINARY_KEY: ("an ordinary key", "info"),
}
_NOT_MIGRATED_LABELS = {
    NotMigratedKind.TRIGGER: "Trigger",
    NotMigratedKind.ROUTINE: "Routine",
    NotMigratedKind.EVENT: "Event",
    NotMigratedKind.EXTENSION: "Extension",
    NotMigratedKind.SEQUENCE: "Sequence",
    NotMigratedKind.ROW_LEVEL_SECURITY: "Row-level security",
    NotMigratedKind.DATABASE_COLLATION: "Database collation",
}
_STRATEGY_SUMMARY_LABELS = {
    **{strategy.value: label for strategy, label in PRIMARY_KEY_STRATEGY_LABELS.items()},
    # No generated key on the source, or a key a stored script declares in a form none of
    # the strategies produces (primary_key_strategy_from_ddl reads it as no strategy).
    "NOT_APPLICABLE": "with no key strategy",
}


def _chip(text: str, tone: str) -> str:
    return f'<span class="c {tone}">{_esc(text)}</span>'


def _plural(count: int, word: str) -> str:
    return f"{count:,} {word}{'' if count == 1 else 's'}"


def _severity_chip(severity: Classification) -> str:
    return _chip(_CLASS_CHART_LABELS[severity], _SEVERITY_TONES[severity])


def _note_chip(note: NoteRecord) -> str:
    if note.kind is ConversionNoteKind.RECOMMENDATION:
        return _chip("Recommended", "info")
    return _severity_chip(note.classification)


def _strategy_label(strategy: PrimaryKeyStrategy) -> str:
    return PRIMARY_KEY_STRATEGY_LABELS.get(strategy, strategy.value)


_NONE_HTML = '<span class="muted">none</span>'


def _text_or_none(text: Optional[str]) -> str:
    return _NONE_HTML if text is None else _esc(text)


def _rows(header: "Sequence[str]", rows: "Iterable[Sequence[str]]") -> str:
    """A table of pre-escaped cells, optional end tags left out. A cell may carry a class
    as a ``(class, html)`` pair."""
    out = ["<table><tr>" + "".join(f"<th>{_esc(h)}" for h in header)]
    for row in rows:
        cells = []
        for cell in row:
            if isinstance(cell, tuple):
                cells.append(f'<td class="{cell[0]}">{cell[1]}' if cell[0] else f"<td>{cell[1]}")
            else:
                cells.append(f"<td>{cell}")
        out.append("<tr>" + "".join(cells))
    out.append("</table>")
    return "\n".join(out)


def _caption(record: TableRecord) -> str:
    """The table's one-line caption, as the screen's expansion header writes it."""
    parts = [f"<b>{_esc(record.source_name)}</b>"]
    if record.target_name:
        parts[0] += f" → {_esc(record.target_name)}"
    if record.status is TableStatus.NOT_CREATED:
        parts.append(_chip("Not created", "bad"))
    elif record.facts is FactsState.UNREADABLE:
        parts.append(_chip("Target facts unreadable", "warn"))
    key = record.primary_key
    if key is not None and key.strategy is not None:
        parts.append(_esc(_strategy_label(key.strategy)))
    notes = record.all_notes
    losses = [n for n in notes if n.kind is not ConversionNoteKind.RECOMMENDATION]
    advice = len(notes) - len(losses)
    if losses:
        if record.severity is not Classification.AUTO:
            parts.append(_severity_chip(record.severity))
        parts.append(_plural(len(losses), "warning"))
    if advice:
        parts.append(_plural(advice, "recommendation"))
    if record.ddl_source is DdlSource.STORED_SCRIPT:
        parts.append("stored script")
    if record.exists_on_target is True:
        parts.append("exists on target")
    if record.apply.status != NOT_APPLIED:
        parts.append(f"applied: {_esc(record.apply.status)}")
    if record.apply.changed_since_apply:
        parts.append(_chip("changed since applied", "warn"))
    return " · ".join(parts)


def _key_line(record: TableRecord) -> str:
    key = record.primary_key
    if key is None or not key.source:
        line = "No primary key on the source."
        if key is not None and key.target:
            line += f" Target key: ({_esc(', '.join(key.target))})."
        return f"<p>{line}"
    line = f"Primary key: ({_esc(', '.join(key.source))})"
    if record.status is TableStatus.CONVERTED:
        line += f" → ({_esc(', '.join(key.target))})" if key.target else " → none"
    if key.generated_column:
        line += f"; generated column {_esc(key.generated_column)}"
    if key.strategy is not None:
        line += f": {_esc(_strategy_label(key.strategy))}"
        if key.chosen and key.default_strategy is not None:
            default = _strategy_label(key.default_strategy)
            line += f" (you chose it; the default is {_esc(default)})"
        elif key.chosen:
            line += " (you chose it)"
        else:
            line += " (the default)"
    elif key.default_strategy is not None:
        # A generated key the applied DDL declares in a form no strategy produces: a stored
        # script's own key (a uuid, a DEFAULT, a renamed column), never a strategy's label.
        default = _strategy_label(key.default_strategy)
        line += f": as your stored script declares it (the default is {_esc(default)})"
    if key.identity:
        line += f"; {_esc(key.identity)}"
    return f"<p>{line}."


def _nullability(nullable: bool, not_valid: bool = False) -> str:
    if not_valid:
        return "NOT NULL NOT VALID"
    return "NULL" if nullable else "NOT NULL"


def _column_cells(column: ColumnRecord, *, with_target: bool) -> list:
    source, target = column.source, column.target
    cells: list = [f"<b>{_esc(column.name)}</b>", _esc(source.type)]
    if with_target:
        if target is None:
            cells.append(("warn", "not in the target"))
        else:
            cells.append(("info" if column.type_changed else "", _esc(target.type)))
    null = _nullability(source.nullable, source.not_null_not_valid)
    if with_target and target is not None:
        null += f" → {_nullability(target.nullable)}"
    cells.append(("info" if column.nullability_changed else "", _esc(null)))
    default = _text_or_none(source.default)
    tone = ""
    if with_target and target is not None:
        default += f" → {_text_or_none(target.default)}"
    facts = column.default
    if facts is not None and facts.status in _DEFAULT_LABELS:
        label, tone = _DEFAULT_LABELS[facts.status]
        default += f" · {_esc(label)}"
        if facts.reason:
            default += f": {_esc(facts.reason)}"
        if facts.session_zone_clock:
            default += " · reads the clock in the session's time zone"
    cells.append((tone, default))
    generation = []
    if source.auto_increment:
        # MySQL's AUTO_INCREMENT has no default; a PostgreSQL serial / identity key does.
        plain = source.identity is None and not source.default
        generation.append("AUTO_INCREMENT" if plain else "the generated key")
    if source.identity:
        generation.append(f"IDENTITY {source.identity}")
    if source.generated is not None:
        generated_source = source.generated
        generation.append(" ".join(
            p for p in ("GENERATED", generated_source.kind, generated_source.expression) if p
        ))
    if source.on_update_current_timestamp:
        generation.append("ON UPDATE CURRENT_TIMESTAMP")
    generated = _esc("; ".join(generation))
    if with_target and target is not None:
        produced = [target.identity] if target.identity else []
        if target.generated:
            produced.append(f"GENERATED ALWAYS AS {target.generated} STORED")
        if column.generated_became_ordinary:
            produced.append("an ordinary column")
        if column.on_update_not_carried:
            produced.append("ON UPDATE not carried")
        if produced or generation:
            generated += " → " + _esc("; ".join(produced) or "none")
    tone = "warn" if column.generated_became_ordinary or column.on_update_not_carried else ""
    cells.append((tone, generated))
    collation = ""
    if source.collation or (target is not None and target.collation):
        collation = _esc(source.collation or "default")
        if with_target and target is not None:
            collation += f" → {_esc(target.collation or TARGET_COLLATION)}"
        if column.collation_behaviour_changes:
            collation += " · comparisons change"
    cells.append(("warn" if column.collation_behaviour_changes else "", collation))
    excluded = ""
    if column.excluded is not None:
        excluded = "excluded from the load"
        if column.excluded.overlay:
            excluded += ": " + _esc(", ".join(column.excluded.overlay))
    cells.append(excluded)
    cells.append("<br>".join(f"{_note_chip(n)} {_esc(n.message)}" for n in column.notes))
    if with_target and target is not None and target.checks:
        cells[-1] = "<br>".join(filter(None, [*(_esc(c) for c in target.checks), cells[-1]]))
    return cells


def _columns_html(record: TableRecord) -> str:
    with_target = record.facts is FactsState.READ
    header = ["Column", "Source type"]
    if with_target:
        header.append("Target type")
    header += [
        "Null (source → target)" if with_target else "Null",
        "Default (source → target · status)" if with_target else "Default",
        "Identity / generated", "Collation", "Excluded",
        "CHECKs and notes" if with_target else "Notes",
    ]
    return "<h3>Columns</h3>\n" + _rows(
        header, (_column_cells(column, with_target=with_target) for column in record.columns)
    )


def _table_body(record: TableRecord) -> "list[str]":
    out: list[str] = []
    if record.status is TableStatus.NOT_CREATED:
        out.append(f"<p>{_chip('Not created', 'bad')} {_esc(record.reason)}")
    elif record.facts is FactsState.UNREADABLE:
        out.append(
            f"<p>{_chip('Target facts unreadable', 'warn')} The target facts could not be "
            "read from this DDL: it is shown below, with the source columns."
        )
    if record.apply.detail:
        out.append(f'<p class="muted">Apply: {_esc(record.apply.detail)}')
    out.append(_key_line(record))
    if record.columns:
        out.append(_columns_html(record))
    if record.added_columns:
        out.append("<h3>Columns only in the target</h3>\n" + _rows(
            ["Column", "Target type", "Null", "Default"],
            (
                [f"<b>{_esc(a.name)}</b>", _esc(a.target.type),
                 _nullability(a.target.nullable), _esc(a.target.default or "")]
                for a in record.added_columns
            ),
        ))
    index_rows = []
    for index in record.indexes:
        detail = [x for x in (
            "unique" if index.unique else "", index.method or "",
            f"WHERE {index.where}" if index.where else "",
        ) if x]
        source = f"<b>{_esc(index.source_name)}</b>"
        if detail:
            source += f' <span class="muted">{_esc(", ".join(detail))}</span>'
        if index.status is IndexStatus.CREATED_ASYNC:
            status = _chip("Created (async)", "ok")
            if index.changes:
                status += " " + _esc(", ".join(_CHANGE_LABELS[c] for c in index.changes))
            tone = "info" if index.changes else ""
        else:
            status = _chip("Not created", "warn")
            if index.skip:
                status += " " + _esc(_SKIP_LABELS.get(index.skip, index.skip))
            tone = ""
        index_rows.append([
            source, _esc(", ".join(index.columns)), _esc(index.target_name or ""), (tone, status),
        ])
    for added in record.added_indexes:
        index_rows.append([
            '<span class="muted">none</span>', "", _esc(added.target_name or ""),
            ("info", _esc(_ADDED_INDEX_LABELS[added.origin])),
        ])
    if index_rows:
        out.append("<h3>Indexes</h3>\n" + _rows(
            ["Source", "Columns", "Target", "Status / reason / changes"], index_rows,
        ))
    if record.foreign_keys:
        out.append("<h3>Foreign keys</h3>\n" + _rows(
            ["Constraint", "Columns → parent", "Source actions", "Target actions", "Status",
             "Statement"],
            (_foreign_key_cells(fk) for fk in record.foreign_keys),
        ))
    if record.check_constraints:
        out.append("<h3>CHECK constraints</h3>\n" + _rows(
            ["Origin", "Name", "Expression", "On the target"],
            (
                [
                    "source" + (" (NOT VALID)" if c.not_valid else "")
                    if c.origin is ConstraintOrigin.SOURCE else "target",
                    _esc(c.name or ""), _esc(c.expression),
                    ("" if c.on_target else "warn", "yes" if c.on_target else "not carried"),
                ]
                for c in record.check_constraints
            ),
        ))
    if record.other_constraints:
        out.append("<h3>Other constraints</h3>\n" + _rows(
            ["Kind", "Name", "Definition", "On the target"],
            (
                [
                    _esc(_OTHER_KIND_LABELS[o.kind]), _esc(o.name), _esc(o.definition or ""),
                    (_OTHER_ON_TARGET_LABELS[o.on_target][1],
                     _esc(_OTHER_ON_TARGET_LABELS[o.on_target][0])),
                ]
                for o in record.other_constraints
            ),
        ))
    out.extend(_notes_html(record.notes))
    if record.ddl is not None:
        statements = [
            *record.ddl.schema, record.ddl.create_table, *record.ddl.indexes,
            *record.ddl.foreign_keys,
        ]
        opened = " open" if record.facts is FactsState.UNREADABLE else ""
        out.append(
            f"<details{opened}><summary>DDL</summary><pre>"
            + _esc(";\n\n".join(s.rstrip().rstrip(";") for s in statements) + ";")
            + "</pre></details>"
        )
    return out


def _foreign_key_cells(fk: ForeignKeyRecord) -> list:
    parent = f"{', '.join(fk.columns)} → {fk.references or ''}"
    if fk.referenced_columns:
        parent += f" ({', '.join(fk.referenced_columns)})"
    source = ""
    if fk.source is not None:
        s = fk.source
        source = "; ".join(x for x in (
            f"ON DELETE {s.on_delete}" if s.on_delete else "",
            f"ON UPDATE {s.on_update}" if s.on_update else "",
            "MATCH FULL" if s.match_full else "",
            ("DEFERRABLE INITIALLY " + ("DEFERRED" if s.initially_deferred else "IMMEDIATE"))
            if s.deferrable else "",
            "" if s.enforced else "NOT ENFORCED",
            "PERIOD" if s.period else "",
        ) if x)
    target = ""
    if fk.target is not None:
        t = fk.target
        target = "; ".join(x for x in (
            f"ON DELETE {t.on_delete}", f"ON UPDATE {t.on_update}",
            "MATCH FULL" if t.match_full else "",
            f"DEFERRABLE {t.deferrable}" if t.deferrable else "",
        ) if x)
    label, tone = _FK_LABELS[fk.status]
    return [
        f"<b>{_esc(fk.name or 'unnamed')}</b>", _esc(parent), _esc(source), _esc(target),
        (tone, _esc(label)), f"<code>{_esc(fk.statement)}</code>" if fk.statement else "",
    ]


def _notes_html(notes: "Sequence[NoteRecord]") -> "list[str]":
    """Table-level notes, split as the screen splits them."""
    out = []
    losses = [n for n in notes if n.kind is not ConversionNoteKind.RECOMMENDATION]
    advice = [n for n in notes if n.kind is ConversionNoteKind.RECOMMENDATION]
    for title, items in (("Conversion warnings", losses), ("Recommendations", advice)):
        if items:
            out.append(f"<h3>{title}</h3>\n<ul>" + "".join(
                f"<li>{_note_chip(n)} {_esc(n.message)}" for n in items
            ) + "</ul>")
    return out


def _table_html(record: TableRecord, position: int) -> str:
    flags = [
        flag for flag, present in (
            ("changes", record.has_changes),
            ("notes", bool(record.all_notes)),
            ("not-created", record.status is TableStatus.NOT_CREATED),
            ("stored", record.ddl_source is DdlSource.STORED_SCRIPT),
        ) if present
    ]
    opened = " open" if record.facts is FactsState.UNREADABLE else ""
    return "\n".join([
        f'<details class="obj" id="t{position:04d}" data-name="{_esc(record.source_name.lower())}"'
        f' data-flags="{" ".join(flags)}"{opened}>',
        f"<summary>{_caption(record)}</summary>",
        *_table_body(record),
        "</details>",
    ])


def _view_html(record: ViewRecord, position: int) -> str:
    parts = [f"<b>{_esc(record.source_name)}</b>"]
    if record.target_name:
        parts[0] += f" → {_esc(record.target_name)}"
    if record.status is TableStatus.NOT_CREATED:
        parts.append(_chip("Not created", "bad"))
    if record.notes:
        parts.append(_plural(len(record.notes), "note"))
    if record.ddl_source is DdlSource.STORED_SCRIPT:
        parts.append("stored script")
    if record.exists_on_target is True:
        parts.append("exists on target")
    if record.apply.status != NOT_APPLIED:
        parts.append(f"applied: {_esc(record.apply.status)}")
    if record.apply.changed_since_apply:
        parts.append(_chip("changed since applied", "warn"))
    body = []
    if record.reason:
        body.append(f"<p>{_chip('Not created', 'bad')} {_esc(record.reason)}")
    if record.apply.detail:
        body.append(f'<p class="muted">Apply: {_esc(record.apply.detail)}')
    body.extend(_notes_html(record.notes))
    if record.ddl:
        body.append(f"<details><summary>DDL</summary><pre>{_esc(record.ddl)}</pre></details>")
    return "\n".join([
        f'<details class="obj" id="v{position:04d}">',
        f"<summary>{' · '.join(parts)}</summary>",
        *body,
        "</details>",
    ])


def _apply_line(header: ReportHeader, summary: ReportSummary) -> str:
    if header.apply_state is ApplyState.STEP_SKIPPED:
        return (
            "Schema Conversion was skipped (the target schema was prepared outside the "
            "tool): this is the DDL the tool would apply"
        )
    if header.apply_state is ApplyState.APPLIED_BEFORE_RESTART:
        return "Applied before the app restarted: per-object results are not kept"
    if header.apply_state is ApplyState.APPLIED:
        counts = summary.apply
        line = (
            f"Applied in this session: {counts['CREATED']:,} created, "
            f"{counts['SKIPPED']:,} skipped, {counts['FAILED']:,} failed"
        )
        if counts[NOT_APPLIED]:
            line += f", {counts[NOT_APPLIED]:,} not applied"
        if counts["CHANGED_SINCE_APPLY"]:
            line += f"; {counts['CHANGED_SINCE_APPLY']:,} changed since applied"
        return line
    return "Not applied yet: this is the DDL Apply will run"


def _metadata_rows(
    header: ReportHeader, summary: ReportSummary, exclusions: Optional[ColumnExclusions]
) -> "list[tuple[str, str]]":
    is_postgres = header.source_type is SourceType.POSTGRES
    rows = list(header.identity)
    if header.connected:
        connected = header.connected
        if not header.catalog_is_current:
            connected += " (existence on target unknown: the browsed catalog is not current)"
        rows.append(("Connected target", connected))
    views = summary.views["converted"] + summary.views["not_created"]
    rows.append((
        "Scope",
        f"{summary.tables['in_scope']:,} of {header.source_tables:,} tables, "
        f"{views:,} of {header.source_views:,} views",
    ))
    rows.append((
        "Foreign keys",
        "Preserved: added after the data load (at cut over for a CDC migration)"
        if header.preserve_foreign_keys else "Stripped",
    ))
    chosen = summary.tables["key_strategy_chosen"]
    rows.append((
        "Primary keys",
        f"Per-table default; {_plural(chosen, 'table')} "
        f"{'uses' if chosen == 1 else 'use'} a key you chose",
    ))
    mode = str(getattr(header.apply_mode, "value", header.apply_mode))
    rows.append((
        "When an object already exists (current setting)",
        "Replace" if mode == "REPLACE" else "Skip",
    ))
    zone = header.source_zone
    if zone is not None:
        if zone.shifts:
            shown = zone.label
        elif zone.kind == "utc":
            shown = "UTC"
        else:
            shown = "Unknown (UTC assumed)"
        if zone.setting:
            shown += f" ({zone.setting})"
        rows.append(("Source time zone", shown))
    if is_postgres:
        if header.database_collation:
            rows.append((
                "Collation",
                f"Database collation {header.database_collation}; Aurora DSQL compares in "
                f"{TARGET_COLLATION}",
            ))
    elif header.character_set_server or header.collation_server:
        rows.append((
            "Character set and collation",
            " / ".join(x for x in (header.character_set_server, header.collation_server) if x),
        ))
    rows.append(("Apply", _apply_line(header, summary)))
    if exclusions is not None:
        state = {
            ExclusionState.NONE: "None set",
            ExclusionState.SET: _plural(len(exclusions.tables), "column"),
            ExclusionState.UNREADABLE: "Could not be read",
        }[exclusions.state]
        outside = _exclusions_outside_scope(exclusions)
        if outside and exclusions.state is ExclusionState.NONE:
            state = f"None on the generated tables; {outside}"
        elif outside:
            state += f"; {outside}"
        rows.append((
            "Column exclusions", f"{state} (as of this export; chosen in Data Migration)"
        ))
    if not is_postgres:
        rows.append((
            "Schemas", "Each MySQL database becomes an Aurora DSQL schema of the same name"
        ))
    return rows


def _exclusions_outside_scope(exclusions: ColumnExclusions) -> str:
    """The exclusions on tables outside the report's scope, as a phrase ("" for none)."""
    if exclusions.state is ExclusionState.UNREADABLE or not exclusions.outside_scope:
        return ""
    return f"{_plural(exclusions.outside_scope, 'column')} on other tables"


def _attention_item(
    record: "TableRecord | ViewRecord", anchor: str
) -> "Optional[tuple[bool, str]]":
    """What the Needs attention list says about one table or view: ``(blocking, item)``, or
    ``None`` when nothing does. Blocking: the tool does not create it, it has an Unsupported
    loss, or its apply failed. To review: a loss graded Review needed (the caption's amber
    chip), or a DDL changed since it was applied."""
    is_view = isinstance(record, ViewRecord)
    blocking: list[str] = []
    review: list[str] = []
    if not is_view and record.status is TableStatus.CONVERTED:
        if record.severity is Classification.UNSUPPORTED:
            blocking.append("has an Unsupported loss")
        elif record.severity is Classification.MANUAL:
            losses = sum(
                n.kind is not ConversionNoteKind.RECOMMENDATION for n in record.all_notes
            )
            review.append(f"Review needed: {_plural(losses, 'warning')}")
    if record.apply.status == "FAILED":
        detail = f": {_esc(record.apply.detail)}" if record.apply.detail else ""
        blocking.append(f"apply failed{detail}")
    if record.apply.changed_since_apply:
        review.append("changed since applied: the target has the DDL it was applied with")
    if record.status is TableStatus.NOT_CREATED:
        blocking.append(f"{'view ' if is_view else ''}not created. {_esc(record.reason)}")
    if not blocking and not review:
        return None
    return bool(blocking), f"<li>{anchor}: " + "; ".join([*blocking, *review])


def _glance(summary: ReportSummary, *, attention: int, blocking: bool) -> str:
    """The four tiles and the counts. ``attention`` is how many objects the Needs attention
    list names (its tile is red when one of them blocks, amber when all are to review)."""
    fk = summary.foreign_keys
    tiles = (
        (summary.columns["with_loss_notes"], "columns with loss notes", "warn"),
        (summary.defaults["DROPPED"], "dropped defaults", "warn"),
        (fk["stripped"] + fk["not_created"], "foreign keys stripped or not created", "warn"),
        (attention, "objects needing attention", "bad" if blocking else "warn"),
    )
    out = ['<div class="tiles">']
    out.extend(
        f'<div class="tile tile-{tone if count else "ok"}"><b>{count:,}</b>{_esc(label)}</div>'
        for count, label, tone in tiles
    )
    out.append("</div>")
    t, c, d, i = summary.tables, summary.columns, summary.defaults, summary.indexes
    flags, n = summary.column_flags, summary.notes
    strategies = ", ".join(
        f"{count:,} {_STRATEGY_SUMMARY_LABELS[key]}"
        for key, count in summary.key_strategy.items() if count
    )
    lines = [
        f"Tables: {t['in_scope']:,} in scope, {t['converted']:,} converted, "
        f"{t['not_created']:,} not created, {t['stored_script']:,} from a stored script",
        f"Primary keys: {strategies or 'none'}; {t['key_strategy_chosen']:,} chosen by you",
        f"Columns: {c['total']:,}; {c['type_changed']:,} change type, "
        f"{c['nullability_changed']:,} change nullability; defaults: "
        f"{d['SOURCE_TIME_ZONE']:,} written in the source time zone, {d['REWRITTEN']:,} "
        f"rewritten, {d['ADDED']:,} added",
        f"Generated columns that became ordinary: {flags['generated_became_ordinary']:,}; "
        f"ON UPDATE not carried: {flags['on_update_not_carried']:,}; collation changes "
        f"comparisons: {flags['collation_behaviour_changes']:,}; excluded from the load: "
        f"{flags['excluded']:,}",
        f"Indexes: {i['created_async']:,} created (async), {i['not_created']:,} not created, "
        f"{i['changed']:,} changed, {i['added']:,} added",
        f"Foreign keys: {fk['added_after_load']:,} added after the data load, "
        f"{fk['stripped']:,} stripped, {fk['not_created']:,} not created, "
        f"{fk['changed_by_script']:,} changed by a stored script",
        f"CHECK constraints: {summary.check_constraints['source_not_carried']:,} on the "
        f"source not carried, {summary.check_constraints['on_target']:,} on the target",
        f"Constraints the target does not enforce as the source does: "
        f"{summary.other_constraints_not_enforced:,}",
        f"Views: {summary.views['converted']:,} converted, "
        f"{summary.views['not_created']:,} not created",
        f"Notes: {n['unsupported']:,} unsupported, {n['review_needed']:,} review needed, "
        f"{n['recommendations']:,} recommendations",
    ]
    out.append("<ul>" + "".join(f"<li>{_esc(line)}" for line in lines) + "</ul>")
    return "\n".join(out)


def render_report_html(
    header: ReportHeader,
    tables: "Iterable[TableRecord]",
    views: "Iterable[ViewRecord]" = (),
    *,
    additional_views: "Sequence[AdditionalView]" = (),
    not_migrated: "Sequence[NotMigratedRecord]" = (),
    column_exclusions: Optional[ColumnExclusions] = None,
) -> str:
    """The report as one standalone HTML document (English).

    The stylesheet opens with the assessment report's (``REPORT_BASE_CSS``) and uses only
    its colours. Every text is escaped (``html.escape(quote=True)``), element ids are
    positional (``t0001``, ``v0001``), and the one script holds no data: it filters on the
    escaped ``data-name`` / ``data-flags`` attributes. Records are rendered one at a time as
    they arrive (``tables`` / ``views`` may be generators) and the pieces joined once."""
    summary = ReportSummary()
    not_migrated = list(not_migrated)
    # Needs attention: what blocks first (not created, an Unsupported loss, a failed apply,
    # an object not migrated that is Unsupported), then what to review (a Review needed
    # loss, a change since applied, objects not migrated that are all Review needed, such
    # as triggers and routines to re-create by hand); each object once, in report order.
    to_fix: list[str] = []
    to_review: list[str] = []

    def attend(record: "TableRecord | ViewRecord", anchor: str) -> None:
        item = _attention_item(record, anchor)
        if item is not None:
            (to_fix if item[0] else to_review).append(item[1])

    table_chunks: list[str] = []
    for position, record in enumerate(tables, start=1):
        summary.add_table(record)
        table_chunks.append(_table_html(record, position))
        attend(record, f'<a href="#t{position:04d}">{_esc(record.source_name)}</a>')
    view_chunks: list[str] = []
    for position, record in enumerate(views, start=1):
        summary.add_view(record)
        view_chunks.append(_view_html(record, position))
        attend(record, f'<a href="#v{position:04d}">{_esc(record.source_name)}</a>')
    for record in not_migrated:
        summary.add_not_migrated(record)
    # The tile counts objects: each table or view listed, and every object not migrated.
    needing_attention = len(to_fix) + len(to_review) + len(not_migrated)
    if not_migrated:
        blocks = any(r.classification is Classification.UNSUPPORTED for r in not_migrated)
        (to_fix if blocks else to_review).append(
            f'<li><a href="#not-migrated">{_plural(len(not_migrated), "object")} not migrated</a>'
        )
    attention = [*to_fix, *to_review]
    engine = "PostgreSQL" if header.source_type is SourceType.POSTGRES else "MySQL"
    title = f"{engine} to Aurora DSQL Schema Conversion Report"
    pieces = [
        "<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n",
        f"<title>{title}</title>\n<style>\n{_REPORT_CSS}</style>\n</head>\n<body>\n",
        f"<h1>{title}</h1>\n",
        '<table class="meta">' + "".join(
            f"<tr><th>{_esc(label)}<td>{_esc(value)}"
            for label, value in _metadata_rows(header, summary, column_exclusions)
        ) + "</table>\n",
        "<h2>At a glance</h2>\n",
        _glance(summary, attention=needing_attention, blocking=bool(to_fix)),
        "\n<h2>Needs attention</h2>\n",
        ("<ul>" + "".join(attention) + "</ul>\n") if attention
        else f"<p>{_esc(NOTHING_TO_ATTEND)}\n",
        f"<h2>Tables ({len(table_chunks):,})</h2>\n",
    ]
    if table_chunks:
        pieces.append(
            '<div class="filters">\n'
            '<label>Search <input id="f-search" type="search" placeholder="table name"></label>\n'
            '<label>Show <select id="f-show"><option value="">All'
            '<option value="changes">With changes<option value="notes">With notes'
            '<option value="not-created">Not created<option value="stored">Stored script'
            "</select></label>\n"
            '<button type="button" id="f-expand">Expand all</button>\n'
            '<button type="button" id="f-collapse">Collapse all</button>\n'
            '<span id="f-count" class="f-count"></span>\n</div>\n<div id="tables">\n'
        )
        for chunk in table_chunks:
            pieces.extend((chunk, "\n"))
        pieces.append("</div>\n")
    if view_chunks:
        pieces.append(f"<h2>Views ({len(view_chunks):,})</h2>\n")
        for chunk in view_chunks:
            pieces.extend((chunk, "\n"))
    if additional_views:
        pieces.append(
            "<h2>Helper views your stored scripts create</h2>\n"
            + "\n".join(
                f"<details class=\"obj\"><summary><b>{_esc(v.name)}</b></summary>"
                f"<pre>{_esc(v.ddl)}</pre></details>"
                for v in additional_views
            ) + "\n"
        )
    pieces.append('<h2 id="not-migrated">Objects not migrated</h2>\n'
                  "<p>Covers the whole source, not only the generated objects.\n")
    if header.source_type is SourceType.POSTGRES and not header.evaluation_findings:
        pieces.append(
            "<p>Evaluation's findings were not available, so extensions, standalone "
            "sequences, row-level security and the database collation are not listed.\n"
        )
    if not_migrated:
        pieces.append(_rows(
            ["Kind", "Name", "Why", "What to do"],
            (
                [_esc(_NOT_MIGRATED_LABELS[r.kind]), f"<b>{_esc(r.name)}</b>",
                 _esc(r.reason or ""), _esc(r.action or "")]
                for r in not_migrated
            ),
        ) + "\n")
    else:
        pieces.append("<p>None.\n")
    if column_exclusions is not None:
        pieces.append(
            "<h2>Column exclusions</h2>\n<p>As of this export; chosen in Data Migration.\n"
        )
        outside = _exclusions_outside_scope(column_exclusions)
        if column_exclusions.state is ExclusionState.UNREADABLE:
            pieces.append("<p>The column exclusions could not be read.\n")
        elif not column_exclusions.tables:
            pieces.append(
                f"<p>None on the generated tables; {_esc(outside)}.\n" if outside
                else "<p>None set.\n"
            )
        else:
            pieces.append(_rows(
                ["Table", "Column", "Overlay"],
                (
                    [_esc(e.table), f"<b>{_esc(e.column)}</b>", _esc(", ".join(e.overlay))]
                    for e in column_exclusions.tables
                ),
            ) + "\n")
            if outside:
                pieces.append(f"<p>Also excluded: {_esc(outside)}.\n")
    pieces.append(
        '<p class="foot">Deterministic: every target fact is read from the DDL above, the '
        "DDL Schema Apply and Full Load use. No AI output, credentials or row data.\n"
        + _REPORT_SCRIPT
        + "</body>\n</html>\n"
    )
    return "".join(pieces)


__all__ = [
    "AddedColumn", "AddedIndex", "AddedIndexOrigin", "AdditionalView", "ApplyState",
    "CheckRecord", "ColumnExclusion", "ColumnExclusions", "ColumnRecord", "ColumnSource",
    "ColumnTarget", "ConstraintOrigin", "DdlSource", "DefaultFacts", "DefaultStatus",
    "ExcludedColumn", "ExclusionState", "FactsState", "ForeignKeyRecord", "ForeignKeySource",
    "ForeignKeyStatementFacts", "ForeignKeyStatus", "ForeignKeyTarget", "GeneratedSource",
    "IndexChange", "IndexRecord", "IndexStatus", "NOTHING_TO_ATTEND", "NOT_APPLIED",
    "NOT_IN_STORED_SCRIPT", "NO_STORED_COLUMN_REASON", "NO_STORED_DEFAULT_REASON",
    "NoteRecord", "NotMigratedFrom", "NotMigratedKind", "NotMigratedRecord", "ObjectApply",
    "OtherConstraintKind", "OtherConstraintOnTarget", "OtherConstraintRecord",
    "PrimaryKeyRecord", "REPORT_FORMAT", "REPORT_FORMAT_VERSION", "ReportHeader",
    "ReportSummary", "SKIP_MODE_EXISTING_EDITED_NOTE", "SKIP_MODE_EXISTING_NOTE",
    "TARGET_COLLATION", "TableDdl", "TableRecord", "TableStatus", "VIEW_NOT_CONVERTED_REASON",
    "ViewRecord", "foreign_key_statement_facts", "render_report_html", "render_report_json",
    "table_record", "view_record",
]
