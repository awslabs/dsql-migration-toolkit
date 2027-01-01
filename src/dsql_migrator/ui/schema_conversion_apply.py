# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""NiceGUI-agnostic schema-apply engine (extracted from ``schema_conversion.py``).

The apply contracts (ApplyObject/SchemaApplier protocols; ``ApplyMode`` is
re-exported from :mod:`dsql_migrator.core.models`, so the screen and the core
applier share one enum), the OCC-retrying orchestration (``run_schema_apply`` +
``build_apply_objects`` family), the AI-candidate selector, and the DSQL applier
adapter. Pure domain/apply logic
with NO NiceGUI dependency (heavily unit-tested); the screen builder + render
helpers stay in ``schema_conversion.py``, which re-exports these names so every
consumer/test import resolves unchanged. One-directional: this module imports
only stdlib, ``core.*`` and the NiceGUI-free :mod:`dsql_migrator.ui.trigger_notices`
(never back from ``schema_conversion``).

The reading of the DDL TEXT itself -- splitting a script into statements, labelling one,
saying whose object it is, merging an edit back in, and what a stored DDL says about the
primary key chosen -- is :mod:`dsql_migrator.core.ddl_text` (AS-7), whose every name
(private ones too) this module re-exports below.
"""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass, field, replace
from enum import Enum
from types import MappingProxyType
from typing import Callable, Collection, Mapping, Optional, Protocol, Sequence

from dsql_migrator.core.converter import (
    PrimaryKeyStrategy,
    SchemaConversionResult,
    SchemaConvertOptions,
    SchemaConverter,
    TableConversion,
    is_name_collision_placeholder,
    rename_index_statements,
    unkeyable_columns,
    views_in_dependency_order,
)
from dsql_migrator.core.models import (
    ApplyMode,
    AssessmentReport,
    Classification,
    StepStatus,
    TableDef,
    TargetConnectionConfig,
)
from dsql_migrator.core.overlay_ledger import ddl_digest
from dsql_migrator.core.occ import (
    DEFAULT_BASE_DELAY_SECONDS,
    DEFAULT_MAX_ATTEMPTS,
    JitterFunc,
    SleepFunc,
    with_occ_retry,
)
from dsql_migrator.core.target_introspector import TargetTrigger
from dsql_migrator.ui.trigger_notices import replace_triggers_sentence
# The DDL-text reading split out to ``core/ddl_text.py`` (AS-7), re-exported from here --
# private names too -- so every ``from ...schema_conversion_apply import <name>`` (and
# ``schema_conversion``'s own re-export of it) resolves unchanged. This module calls the
# ones it needs through these names; a test patches the module whose code reads them.
from dsql_migrator.core.ddl_text import (  # noqa: F401
    PRIMARY_KEY_STRATEGY_LABELS,
    _ALTER_OR_DROP_LABEL_RE,
    _ANY_NAME,
    _ANY_NAME_PART,
    _CASE_OR_END_RE,
    _CLAUSE_START_RE,
    _CREATE_LABEL_RE,
    _CREATE_MODIFIERS,
    _CTE_HEAD,
    _CTE_HEAD_RE,
    _CTE_STATEMENT_RE,
    _DISTINCT_ON_RE,
    _FOREIGN_KEY_ROLE,
    _GOES_ON_RE,
    _GluedPiece,
    _IDENT_PART,
    _INDENT_RE,
    _INDEX_KIND,
    _INDEX_LABEL_RE,
    _KEPT_KEY_TYPE_RE,
    _KEY_DEFAULTS,
    _KEY_DEFAULT_STARTS,
    _KEYABLE_TYPES,
    _KIND_WORDS,
    _NON_SPACE_RE,
    _OPEN_HEAD_RE,
    _OWN_CREATE_RE,
    _OWN_DROP_RE,
    _OWN_FOREIGN_KEY_RE,
    _OWN_INDEX_RE,
    _OWN_SCHEMA_RE,
    _OWN_STATEMENT_HEAD_RE,
    _QUOTED_NAME_RE,
    _RELATION_NAME,
    _SCHEMA_KIND,
    _SQL_TOKEN_RE,
    _STATEMENT_START_RE,
    _TABLE_KIND,
    _TAKES_SET_RE,
    _UUID_BYTEA_DEFAULT_RE,
    _VIEW_KIND,
    _WORD_RE,
    _case_keywords,
    _column_clause,
    _column_list_elements,
    _declares_kept_key,
    _describe_ddl,
    _first_create_table,
    _is_foreign_key_ddl,
    _join_sql_statements,
    _key_definition,
    _leading_identifier,
    _match_read_alike,
    _names_object,
    _object_stored_parts,
    _statement_level,
    _stored_parts,
    bigint_references_from_ddl,
    bytea_notes_from_ddl,
    composite_leading_from_ddl,
    edited_statements,
    identity_from_ddl,
    is_object_scaffolding,
    join_target_ddl_fk_sections,
    merge_object_ddl,
    object_create_kind,
    object_statement_role,
    primary_key_strategy_from_ddl,
    rekeyed_table,
    script_column_types,
    split_glued_statements,
    split_sql_statements,
    split_target_ddl_fk_sections,
    statement_label,
    with_uuid_defaults,
)

# ---------------------------------------------------------------------------
# Apply contracts (NiceGUI-agnostic) -- the Task 15 Schema Applier seam
# ---------------------------------------------------------------------------


class ApplyOutcome(str, Enum):
    """The outcome of applying one object through a :class:`SchemaApplier`."""

    CREATED = "CREATED"
    SKIPPED = "SKIPPED"


@dataclass(frozen=True)
class NotedApplyOutcome:
    """An :class:`ApplyOutcome` with something the user has to know about it, which an
    applier returns instead of the bare outcome (e.g. a view kept under the lower-case
    name an earlier version gave it). The note replaces the generic result detail."""

    outcome: ApplyOutcome
    note: str


class ObjectApplyStatus(str, Enum):
    """Per-object apply result reported to the user (Requirement 10.7)."""

    CREATED = "CREATED"
    SKIPPED = "SKIPPED"
    FAILED = "FAILED"


# What the screen says for each result, and its tone (``design.STATE_TONES``). Most skips are
# what the user asked for: the object is on the target already. The screen warns only when the
# skipped object has an edit, because that edit may then not be on the target.
APPLY_STATUS_SHOWN: dict[ObjectApplyStatus, tuple[str, str]] = {
    ObjectApplyStatus.CREATED: ("Created", "ok"),
    ObjectApplyStatus.SKIPPED: ("Skipped", "neutral"),
    ObjectApplyStatus.FAILED: ("Failed", "bad"),
}


@dataclass(frozen=True)
class ObjectApplyResult:
    """The result of applying a single object: status plus an optional detail.

    ``ddl_digest`` is :func:`apply_unit_digest` of the statements this result is for (set
    by :func:`run_schema_apply` on every result, a unit with none included), so a reader
    can tell an object edited AFTER it was applied: an edit leaves the result in place,
    and the unit's digest then differs. It is not part of the result's value
    (``compare=False``): two results that say the same thing about an object are equal.

    ``nothing_dropped``: FAILED before the object's table was dropped, so what the target held
    is still there, with its rows. False also when that is not known.
    """

    object_name: str
    status: ObjectApplyStatus
    detail: str = ""
    ddl_digest: str = field(default="", compare=False)
    nothing_dropped: bool = field(default=False, compare=False)


@dataclass(frozen=True)
class StatementApplyResult:
    """The result of applying one DDL statement of an object (Requirement 10.7).

    An object (a table) is applied as several single DDL statements (its
    ``CREATE SCHEMA``/``CREATE TABLE`` plus ``CREATE INDEX ASYNC`` statements),
    so a per-statement result lets the screen report exactly which statement(s)
    failed -- e.g. the table was created but one index failed -- instead of
    surfacing only the first failing statement's message. ``label`` is a short
    human-readable description (e.g. ``TABLE categories``).
    """

    label: str
    status: ObjectApplyStatus
    detail: str = ""


def format_statement_summary(statements: Sequence[StatementApplyResult]) -> str:
    """Render per-statement results as one compact line for the apply detail.

    Each statement is shown as ``<label>: <result>``; a failure also appends its
    reason. Statements are joined with ``; `` so the object's per-statement
    outcome fits in a single detail cell/badge.
    """
    parts: list[str] = []
    for statement in statements:
        text = f"{statement.label}: {APPLY_STATUS_SHOWN[statement.status][0].lower()}"
        if statement.status is ObjectApplyStatus.FAILED and statement.detail:
            text += f" — {statement.detail}"
        parts.append(text)
    return "; ".join(parts)


def _apply_summary(results: Sequence[ObjectApplyResult]) -> tuple[bool, str]:
    """Roll a per-object apply result list into ``(any_failed, summary_detail)``.

    The run-level "schema apply completed" line: "N of M object(s) applied (C created,
    S skipped), F failed". ``any_failed`` drives the event's SUCCESS/FAILURE status so a
    run with any failure reads loud. Pure, so it is unit-tested without a screen harness.
    """
    created = sum(1 for r in results if r.status is ObjectApplyStatus.CREATED)
    skipped = sum(1 for r in results if r.status is ObjectApplyStatus.SKIPPED)
    failed = sum(1 for r in results if r.status is ObjectApplyStatus.FAILED)
    total = len(results)
    detail = (
        f"{created + skipped} of {total} object(s) applied "
        f"({created} created, {skipped} skipped), {failed} failed"
    )
    return failed > 0, detail


class ObjectApplyError(RuntimeError):
    """Raised when one or more statements of an object failed to apply.

    Carries the per-statement results so :func:`run_schema_apply` can report
    exactly which statement(s) failed (e.g. the table was created but an index
    failed), instead of surfacing only the first failing statement's message.
    """

    def __init__(
        self,
        object_name: str,
        statements: Sequence[StatementApplyResult],
        notes: Sequence[str] = (),
        *,
        nothing_dropped: bool = False,
    ) -> None:
        self.object_name = object_name
        self.statements: tuple[StatementApplyResult, ...] = tuple(statements)
        # See ObjectApplyResult.
        self.nothing_dropped = nothing_dropped
        # Notes of the statements that did not fail (an earlier version's copy) still have
        # to reach the operator: the summary shows only failures' details.
        summary = format_statement_summary(statements)
        super().__init__(
            " ".join([summary, *(note for note in notes if note not in summary)]).strip()
        )


def _clean_detail(detail: str) -> str:
    """Drop the core applier's ``Apply failed:`` prefix for the summary line.

    The per-statement summary already renders ``... : FAILED``, so the redundant
    prefix is stripped to keep the failure reason readable.
    """
    prefix = "Apply failed: "
    return detail[len(prefix):] if detail.startswith(prefix) else detail


@dataclass(frozen=True)
class ApplyObject:
    """One object to apply: its name and the ordered single DDL statements.

    Each entry in ``ddls`` is exactly one DDL statement (no terminator), so a
    statement is the boundary of one transaction when applied (Requirement 10.4 /
    Property 2). For a table the list is the ``CREATE TABLE`` followed by its
    ``CREATE INDEX ASYNC`` statements.
    """

    object_name: str
    ddls: tuple[str, ...]
    # When set, the object has no applicable CREATE DDL (e.g. a table the
    # converter could not auto-convert, like MySQL spatial types). It is reported
    # as SKIPPED with this reason and never sent to the applier.
    skip_reason: Optional[str] = None


# What a unit with no statements digests to: the sha256 of no text, never "" -- a result
# recorded with "" reads as "no digest", so a placeholder table Apply skipped would never
# show that a stored script has since given it a CREATE TABLE.
_EMPTY_UNIT_DIGEST = hashlib.sha256(b"").hexdigest()


def apply_unit_digest(ddls: Sequence[str]) -> str:
    """The digest of one apply unit's statements (:attr:`ApplyObject.ddls`), in order:
    :func:`~dsql_migrator.core.overlay_ledger.ddl_digest` of them joined by ``\\n;\\n``,
    and the sha256 of no text when there are none (a table Apply skips as having no CREATE
    DDL). Never empty, so a result always carries one. Recorded on each
    :class:`ObjectApplyResult`; comparing it with the digest of the object's current unit
    tells whether the DDL changed since the object was applied. Pure."""
    return ddl_digest("\n;\n".join(ddls)) or _EMPTY_UNIT_DIGEST


class TargetExistenceChecker(Protocol):
    """Reports whether an object already exists on the target (Requirement 10.3).

    Mirrors the design's ``TargetIntrospector.object_exists`` (design.md section
    9). Used only to *display* existence/conflict before applying; the apply
    decision itself is made by the :class:`SchemaApplier`.
    """

    def object_exists(self, object_name: str) -> bool:
        """Return ``True`` if ``object_name`` already exists on the target."""


class SchemaApplier(Protocol):
    """Applies one converted object's DDL to the target (design.md section 10).

    The implementation MUST apply each statement as a single DDL in its own
    transaction and idempotently retry an OC001 (``SQLSTATE 40001``) schema
    conflict (Requirements 10.4, 10.5 / Property 12). It returns
    :attr:`ApplyOutcome.CREATED` when the object was created/replaced and
    :attr:`ApplyOutcome.SKIPPED` when an existing object was left untouched under
    :attr:`ApplyMode.SKIP_IF_EXISTS`; it raises on failure. The applier accesses
    only the target and never the source (Requirement 10.8 / Property 1).
    """

    def apply_object(
        self, object_name: str, ddls: Sequence[str], on_conflict: ApplyMode
    ) -> "ApplyOutcome | NotedApplyOutcome":
        """Apply ``ddls`` for ``object_name`` honoring ``on_conflict``."""


# A factory that builds a :class:`SchemaApplier` for a configured target.
ApplierFactory = Callable[[TargetConnectionConfig], SchemaApplier]


# ---------------------------------------------------------------------------
# Reference Schema Applier (keeps Property 12 apply safety semantics)
# ---------------------------------------------------------------------------


class TargetDdlExecutor(Protocol):
    """Low-level target catalog/DDL operations the reference applier delegates to.

    This is the seam the real Task 15 target layer (``psycopg`` over DSQL) plugs
    into: ``object_exists`` reads the catalog, ``execute_ddl`` runs one DDL in
    its own (autocommit) transaction, and ``drop_object`` removes an object for a
    REPLACE. Every method touches only the target.
    """

    def object_exists(self, object_name: str) -> bool:
        """Return whether ``object_name`` exists on the target."""

    def execute_ddl(self, ddl: str) -> None:
        """Execute exactly one DDL statement in its own transaction."""

    def drop_object(self, object_name: str) -> None:
        """Drop ``object_name`` from the target (for a REPLACE)."""


class OccRetryingSchemaApplier:
    """Reference :class:`SchemaApplier` that keeps the apply path's safety rules.

    It delegates catalog/DDL work to an injected :class:`TargetDdlExecutor` and:

    - checks existence once per object and, under
      :attr:`ApplyMode.SKIP_IF_EXISTS`, returns :attr:`ApplyOutcome.SKIPPED`
      without writing anything (Requirement 10.3);
    - for :attr:`ApplyMode.REPLACE`, drops the existing object first
      (destructive; the caller must already have obtained explicit confirmation
      -- Requirement 10.6 / Property 12);
    - applies each statement individually so every statement runs as a single
      DDL in its own transaction (Requirement 10.4 / Property 2); and
    - wraps each target write with :func:`~dsql_migrator.core.occ.with_occ_retry`
      so an OC001 (``SQLSTATE 40001``) schema conflict is idempotently retried
      (Requirement 10.5 / Property 5).

    It never receives or touches a source connection, so the apply path cannot
    write to the source (Requirement 10.8 / Property 1).
    """

    def __init__(
        self,
        executor: TargetDdlExecutor,
        *,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        base_delay: float = DEFAULT_BASE_DELAY_SECONDS,
        sleep: Optional[SleepFunc] = None,
        jitter: Optional[JitterFunc] = None,
    ) -> None:
        """Build the applier around ``executor`` with an OCC-retry policy.

        ``sleep``/``jitter`` are forwarded to
        :func:`~dsql_migrator.core.occ.with_occ_retry` so tests can make retries
        deterministic and instant.
        """
        self._executor = executor
        retry_kwargs: dict[str, object] = {}
        if sleep is not None:
            retry_kwargs["sleep"] = sleep
        if jitter is not None:
            retry_kwargs["jitter"] = jitter
        retry = with_occ_retry(max_attempts, base_delay, **retry_kwargs)  # type: ignore[arg-type]
        self._execute = retry(self._executor.execute_ddl)
        self._drop = retry(self._executor.drop_object)

    def apply_object(
        self, object_name: str, ddls: Sequence[str], on_conflict: ApplyMode
    ) -> ApplyOutcome:
        """Apply ``ddls`` for ``object_name`` per :class:`SchemaApplier`."""
        if self._executor.object_exists(object_name):
            if on_conflict is ApplyMode.SKIP_IF_EXISTS:
                return ApplyOutcome.SKIPPED
            # REPLACE: destructive recreation. Confirmation is enforced upstream
            # (run_schema_apply) before this method is ever reached.
            self._drop(object_name)
        for ddl in ddls:
            self._execute(ddl)
        return ApplyOutcome.CREATED


# ---------------------------------------------------------------------------
# Apply orchestration (NiceGUI-agnostic)
# ---------------------------------------------------------------------------


def _is_applicable_target_ddl(target_ddl: str) -> bool:
    """Return True when the target DDL is an applicable ``CREATE`` statement.

    A converter that could not auto-convert an object emits a comment placeholder
    instead of a ``CREATE`` -- either the generic not-converted note (views,
    triggers, routines) or a specific reason (e.g. MySQL spatial columns Aurora
    DSQL has no type for). Such an object is shown read-only (no editable target,
    no Apply button) and surfaced for manual reimplementation; it is never sent to
    the applier.
    """
    return target_ddl.lstrip()[:6].upper() == "CREATE"


logger = logging.getLogger(__name__)


def _tree_leaf_ids(nodes: Sequence[dict]) -> list[str]:
    """Collect every leaf node id from a ``ui.tree`` node list (depth-first).

    A leaf is a node with no ``children`` -- i.e. an object (table / view /
    trigger / routine) rather than a schema or category grouping. Used by the
    source browser's "Select all" to tick exactly the selectable object leaves.
    """
    ids: list[str] = []
    for node in nodes:
        children = node.get("children")
        if children:
            ids.extend(_tree_leaf_ids(children))
        elif "id" in node:
            ids.append(str(node["id"]))
    return ids


def _safe_post_await_ui(client: object, action: Callable[[], None]) -> None:
    """Run a UI action after a slow ``await`` in the originating client's context.

    A slow ``await`` (e.g. ``run.io_bound`` for a per-object apply) can outlive the
    slot/element that triggered it: a page re-render or navigation deletes that slot,
    after which ``ui.notify`` / a refresh raise ``RuntimeError: The parent element
    this slot belongs to has been deleted``. Re-entering the captured client restores
    a valid context so the feedback still lands; a fully disconnected client is
    ignored so the background task never crashes (feedback is best-effort).
    """
    try:
        with client:  # type: ignore[attr-defined]
            action()
    except Exception:  # noqa: BLE001 - client/slot gone; UI feedback is best-effort
        logger.debug("Post-await UI update skipped: client context unavailable")


def _apply_should_replace(*, apply_mode: ApplyMode, edited: bool) -> bool:
    """Return True when applying an object must use REPLACE (drop + recreate).

    REPLACE is required when the global mode is REPLACE, OR when the user EDITED
    the object's target DDL: SKIP would leave an already-existing object untouched
    and silently drop the edit, so an edit can only reliably take effect via
    REPLACE. (REPLACE on an object that does not yet exist is a no-op DROP IF
    EXISTS followed by CREATE, so it is safe regardless of existence -- which also
    avoids depending on a possibly-stale UI existence check.)
    """
    return apply_mode is ApplyMode.REPLACE or edited


def _table_manual_reason(table: TableConversion) -> Optional[str]:
    """Return a reason when a table has no applicable CREATE DDL.

    The converter emits a comment placeholder (not a ``CREATE``) for a table it
    could not auto-convert -- e.g. MySQL spatial columns, which Aurora DSQL has no
    type for. Such a table must not be sent to the applier (which would reject
    the non-CREATE statement with a cryptic ``SchemaApplyError``); it is surfaced
    as SKIPPED with the redesign reason instead. Returns ``None`` for a normal,
    applicable table whose ``target_ddl`` is a ``CREATE`` statement.
    """
    if _is_applicable_target_ddl(table.target_ddl):
        return None
    if is_name_collision_placeholder(table.target_ddl):
        # Its own reason, not the first UNSUPPORTED warning: a table with, say, a bytea key
        # too was told to change the key -- after which it was still skipped, for the name.
        return table.target_ddl.lstrip("-").strip()
    for warning in table.warnings:
        if (
            warning.classification is Classification.UNSUPPORTED
            and warning.object_name == table.table
        ):
            return warning.message
    return table.target_ddl.lstrip("-").strip() or "Manual reimplementation required."


def build_apply_objects(result: SchemaConversionResult) -> list[ApplyObject]:
    """Flatten a conversion result into the per-object apply units.

    Each table :class:`ApplyObject` is its ``CREATE TABLE`` followed by its
    ``CREATE INDEX ASYNC`` statements; each auto-converted view is its
    ``CREATE VIEW`` (preceded by its schema), applied AFTER the tables it selects
    from. Each statement is applied as a single DDL in its own transaction
    (Property 2). A table the converter could not auto-convert (a comment
    placeholder, e.g. MySQL spatial types) carries a ``skip_reason`` so it is
    reported SKIPPED for manual reimplementation rather than sent to the applier.
    Views that could not be auto-converted (and triggers/routines) are surfaced
    for manual reimplementation instead of applied here.
    """
    objects: list[ApplyObject] = []
    for table in result.tables:
        reason = _table_manual_reason(table)
        if reason is not None:
            objects.append(
                ApplyObject(object_name=table.table, ddls=(), skip_reason=reason)
            )
        else:
            objects.append(
                ApplyObject(
                    object_name=table.table,
                    ddls=(*table.schema_ddls, table.target_ddl, *table.index_ddls),
                )
            )
    objects.extend(
        ApplyObject(
            object_name=view.view,
            ddls=(*view.schema_ddls, view.target_ddl),
        )
        # Each view after the views it reads: in catalog (name) order a view over a later
        # view failed, and only a second apply created it.
        for view in views_in_dependency_order(
            result.views, tables=[table.table for table in result.tables]
        )
        if view.auto_converted
    )
    return objects


def override_apply_objects(
    objects: Sequence[ApplyObject],
    edited_ddls: dict[str, str],
    *,
    conversion: Optional[SchemaConversionResult] = None,
) -> list[ApplyObject]:
    """Apply user edits to the deterministic apply units (Requirement 10.2/10.4).

    For each object with a user-edited target DDL in ``edited_ddls``, the edited
    script replaces the deterministic statements: it is split into single DDL
    statements so each is still applied in its own transaction (Property 2). A
    preserved foreign-key ``ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY`` in
    the edited script is EXCLUDED here -- exactly as :func:`build_apply_objects`
    omits ``foreign_key_ddls`` -- because a foreign key must NOT exist during the
    concurrent, cross-table bulk load and is (re)created by the post-load
    foreign-key pass instead. That pass is driven by :func:`applied_table_conversions`,
    which re-parses the SAME edited script, so removing an FK line from the edit
    drops it and keeping one applies it post-load; passing the ``ALTER`` on to
    Schema Apply would only be rejected by the applier's CREATE-only parser. An
    object with no edit, or whose edit contains no applicable CREATE statement,
    keeps its deterministic DDL (so an accidental blank -- or an edit reduced to
    only its FK line -- never silently applies nothing). Order is preserved.

    ``conversion`` (the result ``objects`` came from) makes this agree with
    :func:`applied_table_conversions`, which Full Load uses: an edit stored before the
    converter renamed a table's colliding indexes is applied under the new names, and
    a stored edit never replaces the placeholder of tables whose names share a stored
    form (no target DDL can separate them).

    An edit that does not ensure the object's own schema is applied after the object's
    generated schema ensure: a view edit holds only its CREATE VIEW (an AI reply's schema
    ensure is not taken, a hand-typed one rarely has it), so a view in a schema with no
    tables failed with "schema does not exist" -- as did one whose edit ensures only a
    helper view's schema, or ``"Reporting"`` for ``reporting``.
    """
    tables = {table.table: table for table in conversion.tables} if conversion else {}
    renames_by_table = conversion.index_renames if conversion else {}
    overridden: list[ApplyObject] = []
    for obj in objects:
        edited = edited_ddls.get(obj.object_name)
        table = tables.get(obj.object_name)
        if table is not None and is_name_collision_placeholder(table.target_ddl):
            edited = None
        if edited is not None:
            ddls = tuple(
                stmt
                for stmt in edited_statements(edited)
                if not _is_foreign_key_ddl(stmt)
            )
            renames = renames_by_table.get(obj.object_name)
            if ddls and renames:
                ddls = tuple(rename_index_statements(ddls, renames))
            if ddls:
                if not any(
                    _describe_ddl(ddl)[1] == _SCHEMA_KIND
                    and is_object_scaffolding(ddl, obj.object_name)
                    for ddl in ddls
                ):
                    ddls = (
                        *(ddl for ddl in obj.ddls if _describe_ddl(ddl)[1] == _SCHEMA_KIND),
                        *ddls,
                    )
                overridden.append(ApplyObject(object_name=obj.object_name, ddls=ddls))
                continue
        overridden.append(obj)
    return overridden


# ---------------------------------------------------------------------------
# AI-assisted conversion: candidate selection
# ---------------------------------------------------------------------------


def ai_candidate_object_names(assessment: AssessmentReport) -> list[str]:
    """Return the object names eligible for an AI suggestion (Requirement 11.5).

    Only objects the deterministic assessment flagged ``MANUAL`` or
    ``UNSUPPORTED`` are eligible; auto-convertible objects keep their
    deterministic result and never trigger an AI call (avoiding unnecessary
    cost/latency). Order follows the assessment and duplicates are removed.
    """
    flagged = {Classification.MANUAL, Classification.UNSUPPORTED}
    names: list[str] = []
    for item in assessment.items:
        if item.classification in flagged and item.object_name not in names:
            names.append(item.object_name)
    return names


def composite_leading_candidates(
    table: TableDef, *, is_postgres: bool = False, sized: bool = True
) -> list[str]:
    """Columns eligible to lead a composite primary key for ``table``.

    A valid leading column is NOT NULL, not already part of the primary key, of a type
    Aurora DSQL can index, and small enough for the key-byte limit (mirrors
    :func:`validate_composite_leading_column` so the picker never offers a choice that
    would then be rejected: an interval or time with time zone leader made a PRIMARY KEY
    the CREATE TABLE was refused for, and a varchar(255) one a key over 1 KiB, which
    stored the refusal's comment as the table's script). Order follows the table's column
    order so the dropdown reads like the source schema. ``sized=False`` skips the size
    check, which converts the table: what the picker renders for every table (whether the
    tile applies at all), the check itself running only when the choice is made.
    """
    from dsql_migrator.core.converter import oversized_composite_leaders

    unkeyable = unkeyable_columns(table, is_postgres=is_postgres)
    names = [
        column.name
        for column in table.columns
        if not column.nullable
        and column.name not in table.primary_key
        and column.name not in unkeyable
    ]
    if not sized:
        return names
    oversized = oversized_composite_leaders(table, names, is_postgres=is_postgres)
    return [name for name in names if name not in oversized]


def default_composite_leading(table: TableDef, *, is_postgres: bool = False) -> Optional[str]:
    """A sensible default leading column, or ``None`` when none is eligible.

    Picks the first eligible NOT-NULL non-PK column so selecting "Composite key"
    always yields a representable (valid) state without forcing the user to also
    pick a column in the same click. The user can refine it via the dropdown.
    """
    candidates = composite_leading_candidates(table, is_postgres=is_postgres)
    return candidates[0] if candidates else None


def build_composite_conversion(
    converter: SchemaConverter,
    table: TableDef,
    leading: str,
    *,
    index_names: "Optional[Mapping[str, str]]" = None,
    size_checked: bool = True,
    bigint_columns: "Collection[str]" = (),
) -> TableConversion:
    """Per-table conversion for ``table`` under a composite PK on ``leading``.

    Runs the converter with the COMPOSITE_KEY strategy; the result's rendered
    script (CREATE TABLE with the ``(leading, original_pk...)`` key + the UNIQUE
    INDEX ASYNC that preserves the original key's uniqueness) is what the picker
    bakes into ``edited_target_ddls`` -- the same field Full Load and Schema Apply
    already consume -- so the composite choice is resume-safe (snapshotted) with no
    separate persisted state. An invalid/too-large leading yields an UNSUPPORTED
    conversion (comment placeholder), which the picker detects and surfaces as an
    error rather than storing broken DDL.
    """
    return converter.convert_table(
        table,
        SchemaConvertOptions(
            primary_key_strategy=PrimaryKeyStrategy.COMPOSITE_KEY,
            composite_leading_column=leading,
        ),
        index_names=index_names,
        # The notes of a key already stored (hand-written, or sized more laxly before)
        # are its own whatever the estimate says now; only a NEW pick is refused.
        composite_size_checked=size_checked,
        bigint_columns=bigint_columns,
    )


def build_identity_conversion(
    converter: SchemaConverter,
    table: TableDef,
    *,
    index_names: "Optional[Mapping[str, str]]" = None,
    bigint_columns: "Collection[str]" = (),
) -> TableConversion:
    """Per-table conversion for ``table`` under a server-generated identity key.

    Runs the converter with the IDENTITY_WITH_CACHE strategy; the auto-increment
    column becomes ``BIGINT ... GENERATED BY DEFAULT AS IDENTITY (CACHE 65536)`` so
    DSQL fills the key server-side while spreading inserts across nodes (the cache
    hands each node its own value block, avoiding the monotonic-key hot partition).
    ``BY DEFAULT`` (not ``ALWAYS``) is deliberate: Full Load still inserts the
    source's own integer ids, and after the load the identity sequence is advanced
    past the max loaded value (see the Full Load engine's identity-sequence sync),
    so the app's subsequent inserts never collide. The rendered script is baked into
    ``edited_target_ddls`` -- the same field Full Load and Schema Apply consume -- so
    the choice is resume-safe (snapshotted) with no separate persisted state, exactly
    like the composite choice.
    """
    return converter.convert_table(
        table,
        SchemaConvertOptions(
            primary_key_strategy=PrimaryKeyStrategy.IDENTITY_WITH_CACHE,
        ),
        index_names=index_names,
        bigint_columns=bigint_columns,
    )


def build_keep_conversion(
    converter: SchemaConverter,
    table: TableDef,
    *,
    index_names: "Optional[Mapping[str, str]]" = None,
    bigint_columns: "Collection[str]" = (),
) -> TableConversion:
    """Per-table conversion for ``table`` with the source key kept as a plain integer.

    Needed because "Keep source PK" can no longer be expressed by CLEARING the stored
    DDL: the converter's default is now IDENTITY_WITH_CACHE (it preserves the source's
    value generation), so for a table with a generated key the no-override path yields
    an identity. Keep therefore has to be stored like the other two choices, which also
    makes it resume-safe and round-trippable the same way (``identity_from_ddl`` reports
    False on this script).
    """
    return converter.convert_table(
        table,
        SchemaConvertOptions(
            primary_key_strategy=PrimaryKeyStrategy.KEEP_INTEGER,
        ),
        index_names=index_names,
        bigint_columns=bigint_columns,
    )


def _classify_edited_table_conversion(
    deterministic: TableConversion, edited_script: str
) -> TableConversion:
    """Build a TableConversion from a user-edited target-DDL script.

    Splits the edited script and buckets statements by leading keyword
    (CREATE SCHEMA / CREATE TABLE / CREATE INDEX / ALTER TABLE ... ADD CONSTRAINT
    ... FOREIGN KEY) so the structured conversion mirrors what Schema Apply and the
    post-load foreign-key pass will apply. Anything missing falls back to the
    deterministic conversion (e.g. an edit that only changed the CREATE TABLE keeps
    the deterministic schema DDLs); indexes and foreign keys honor the edit exactly
    (removing one from the script drops it).
    """
    schema_ddls: list[str] = []
    create_ddl: Optional[str] = None
    index_ddls: list[str] = []
    foreign_key_ddls: list[str] = []
    for stmt in edited_statements(edited_script):
        head = stmt.upper().split("(", 1)[0]
        if head.startswith("CREATE SCHEMA"):
            schema_ddls.append(stmt)
        elif head.startswith("CREATE TABLE"):
            create_ddl = stmt
        elif head.startswith("CREATE") and "INDEX" in head:
            index_ddls.append(stmt)
        elif _is_foreign_key_ddl(stmt):
            # A preserved foreign key, applied as a post-load ADD CONSTRAINT
            # (excluded from Schema Apply by override_apply_objects -- same test).
            foreign_key_ddls.append(stmt)
    return TableConversion(
        table=deterministic.table,
        target_ddl=create_ddl or deterministic.target_ddl,
        schema_ddls=schema_ddls or list(deterministic.schema_ddls),
        index_ddls=index_ddls,
        foreign_key_ddls=foreign_key_ddls,
        preserved_foreign_keys=list(deterministic.preserved_foreign_keys),
        warnings=list(deterministic.warnings),
    )


def applied_table_conversions(
    result: SchemaConversionResult,
    edited_target_ddls: Mapping[str, str],
    *,
    preserve_foreign_keys: bool = True,
) -> dict[str, TableConversion]:
    """Per-table APPLIED conversion (honoring user edits), keyed by table name.

    For a table the user edited in Schema Conversion, the edited target DDL is
    parsed into a structured :class:`TableConversion`; otherwise the deterministic
    conversion is used unchanged. Full Load consumes this so it uses the SAME
    target schema the Schema Apply step applied -- driving value conversion off
    the applied column types and recreating a fresh-load target from the applied
    (not re-derived) DDL.

    ``preserve_foreign_keys`` is the single choke point for the Schema Conversion
    foreign-key toggle: when ``False`` the rendered FK DDL is dropped from EVERY
    conversion (whether it came from the deterministic result, a user edit, or a
    baked primary-key-strategy script), so Full Load never re-creates the foreign
    keys and referential integrity is left to the application. The FKs remain in
    ``preserved_foreign_keys`` as metadata (e.g. for the Validation orphan check).
    """
    conversions: dict[str, TableConversion] = {}
    for table in result.tables:
        edited = edited_target_ddls.get(table.table)
        if edited is not None and is_name_collision_placeholder(table.target_ddl):
            # No target DDL separates names that share a stored form (the load and CDC
            # write to the source name), so the placeholder stands.
            edited = None
        conv = (
            _classify_edited_table_conversion(table, edited)
            if edited is not None
            else table
        )
        renames = result.index_renames.get(table.table)
        if edited is not None and renames:
            # A script stored before the rename (a primary-key choice, an edit) still
            # names a colliding index by its source name; apply it under the new name.
            conv = conv.model_copy(
                update={"index_ddls": rename_index_statements(conv.index_ddls, renames)}
            )
        if not preserve_foreign_keys and conv.foreign_key_ddls:
            conv = conv.model_copy(update={"foreign_key_ddls": []})
        conversions[table.table] = conv
    return conversions


def applied_view_ddls(
    result: SchemaConversionResult,
    edited_target_ddls: Mapping[str, str],
) -> dict[str, str]:
    """Per-view APPLIED target CREATE-VIEW DDL (honoring user edits), by view name.

    Full Load's "drop & reload" path consumes this to pre-drop and recreate the
    views that depend on a replaced table (a dependent view otherwise blocks the
    table's DROP). Only **auto-converted** views are included -- a view that needs
    manual reimplementation has a comment-placeholder ``target_ddl`` (not runnable
    DDL), so recreating it would fail; those are skipped. A user-edited view uses
    its edited DDL, mirroring :func:`applied_table_conversions`.

    Every other CREATE VIEW of an edit -- a helper view it creates -- is here too, under
    the name it creates (a source view's own DDL keeps its name): Schema Apply created it,
    so it blocks a table's DROP like any view. A view over a helper over the reloaded table
    was otherwise not selected (it reads no reloaded table itself), nothing was pre-dropped,
    and the reload's DROP TABLE was refused (2BP01).
    """
    from dsql_migrator.core.schema_applier import SchemaApplyError, parse_create_object

    def created_view(statement: str) -> Optional[str]:
        # The view a statement creates, as the reload's pre-drop reads it (one part: public's).
        try:
            name, kind = parse_create_object(statement)
        except SchemaApplyError:
            return None
        if kind != _VIEW_KIND:
            return None
        return name if "." in name else f"public.{name}"

    ddls: dict[str, str] = {}
    helpers: dict[str, str] = {}
    for view in result.views:
        if not view.auto_converted:
            continue
        edited = edited_target_ddls.get(view.view)
        if edited is None:
            ddls[view.view] = view.target_ddl
            continue
        # As Schema Apply runs them: the edit's CREATE VIEWs, without their comments (a note
        # above one made the reload's pre-drop and re-create refuse the view). The one that
        # creates THIS view is its DDL, never a helper view the edit creates first.
        views = [
            (stmt, name) for stmt in edited_statements(edited) if (name := created_view(stmt))
        ]
        own = [
            stmt for stmt, _ in views
            if object_statement_role(stmt, view.view) == (_VIEW_KIND, "")
        ]
        ddls[view.view] = (own or [stmt for stmt, _ in views] or [view.target_ddl])[-1]
        for stmt, name in views:
            if stmt != ddls[view.view]:
                helpers[name] = stmt
    for name, stmt in helpers.items():
        ddls.setdefault(name, stmt)
    return ddls


# The detail of a table SKIP mode left as it was while it created an index of it.
_KEPT_TABLE_NEW_INDEXES = (
    "The table already existed and was left unchanged; its missing index(es) were created. "
    "A change to the table's own DDL needs Replace."
)


def _apply_success_detail(outcome: ApplyOutcome, mode: ApplyMode) -> str:
    """Explain a successful per-object apply outcome (Requirement 10.7).

    Makes CREATED vs SKIPPED unambiguous in the results view so the user can
    tell what actually happened to the target object:

    - ``SKIPPED`` -> the object already existed and was left untouched (never
      dropped or modified).
    - ``CREATED`` under :attr:`ApplyMode.SKIP_IF_EXISTS` -> the object did not
      exist and was created fresh; SKIP mode never drops or replaces anything.
    - ``CREATED`` under :attr:`ApplyMode.REPLACE` -> applied destructively; an
      existing object was dropped and recreated (or created new if absent).
    """
    if outcome is ApplyOutcome.SKIPPED:
        return "Already existed on the target; left unchanged (not modified)."
    if mode is ApplyMode.REPLACE:
        return (
            "Any existing object was dropped and recreated (created new if it did "
            "not exist)."
        )
    return (
        "Did not exist on the target; created new. Skip never drops or "
        "replaces an existing object."
    )


def _view_create_ddls(objects: Sequence[ApplyObject]) -> list[str]:
    """Return the ``CREATE VIEW`` DDL of every view in ``objects``, in order.

    A view apply unit is its ``CREATE SCHEMA``(s) followed by the ``CREATE VIEW``;
    only the latter identifies a relation that can block a table DROP, so the
    schema scaffolding is skipped. Statements that do not parse as a view are
    ignored, so a table/index (or a test placeholder) never enters the pre-drop.
    """
    view_ddls: list[str] = []
    for obj in objects:
        for ddl in obj.ddls:
            _, kind = _describe_ddl(ddl)
            if kind == _VIEW_KIND:
                view_ddls.append(ddl)
    return view_ddls


def replace_table_names(objects: Sequence[ApplyObject]) -> list[str]:
    """Return the names of the TABLES this apply set will recreate, in order. Pure.

    A REPLACE drops and recreates every selected object, so these are exactly the tables
    whose ``DROP TABLE`` an inbound foreign key can refuse. Feeds
    ``foreign_keys_blocking_replace`` to select the constraints to pre-drop -- the same
    selector the Full Load "drop & reload" path uses, so both paths agree on what is ours.
    Non-table statements (a view, an index, the schema scaffolding) are ignored.
    """
    return _replace_names(objects, _TABLE_KIND)


def replace_view_names(objects: Sequence[ApplyObject]) -> list[str]:
    """Return the names of the VIEWS this apply set will recreate, in order. Pure.

    A REPLACE drops every view of the set before any table (``_predrop_dependent_views``)
    and re-creates each with its own unit, and ``DROP VIEW`` takes the view's triggers with
    it: the REPLACE confirmation reads them with the tables' (:func:`replace_table_names`).
    A bare name is public's, where Aurora DSQL creates it, as the Full Load paths read it
    (:func:`~dsql_migrator.ui.trigger_notices.view_names`): a name without its schema is
    never read.
    """
    return list(dict.fromkeys(
        name if "." in name else f"public.{name}"
        for name in _replace_names(objects, _VIEW_KIND)
    ))


def tables_not_dropped(
    objects: Sequence[ApplyObject], results: "Sequence[ObjectApplyResult]"
) -> set[str]:
    """The TABLES of a REPLACE over ``objects`` that it left as they were. Pure."""
    kept = {result.object_name for result in results if result.nothing_dropped}
    return set(replace_table_names([obj for obj in objects if obj.object_name in kept]))


def _replace_names(objects: Sequence[ApplyObject], kind_wanted: str) -> list[str]:
    from dsql_migrator.core.schema_applier import (
        SchemaApplyError,
        parse_create_object,
    )

    # Kept once, in order, by a dict: a list ``not in`` grew with the square of the count.
    names: dict[str, None] = {}
    for obj in objects:
        for ddl in obj.ddls:
            try:
                # parse_create_object, NOT _describe_ddl: the latter returns a display
                # LABEL ("TABLE categories"), which would never match a conversion key.
                name, kind = parse_create_object(ddl)
            except SchemaApplyError:
                continue  # a placeholder / unparseable statement is not a table
            if kind == kind_wanted and name:
                names[name] = None
    return list(names)


def predrop_owned_foreign_keys(
    pairs: "Sequence[tuple[str, str]]",
    drop_fk: "Callable[[str, str], None]",
    on_dropped: "Optional[Callable[[str, str], None]]" = None,
    on_failed: "Optional[Callable[[str, str, BaseException], None]]" = None,
) -> list[tuple[str, str]]:
    """Drop the ``(child_table, constraint)`` foreign keys blocking a REPLACE.

    The counterpart of :func:`_predrop_dependent_views` for foreign keys, and of the Full
    Load reload path's ``predrop_blocking_foreign_keys``. Schema Conversion's REPLACE
    pre-dropped only VIEWS, so a table referenced by a foreign key THIS MIGRATION had just
    created (via "Apply foreign keys") failed to recreate -- and the failure text told the
    operator the constraint was not the tool's to remove. The two destructive paths now
    behave the same way.

    ``pairs`` must already be narrowed to this migration's own constraints
    (``foreign_keys_blocking_replace``), so a hand-made constraint is never touched. Each
    drop is idempotent (``DROP CONSTRAINT IF EXISTS``) and best-effort: an error is
    swallowed so the per-object apply still surfaces the real failure rather than this
    pre-pass masking it. Returns the pairs it dropped, for the caller to report.
    """
    dropped: list[tuple[str, str]] = []
    for table_name, constraint_name in pairs:
        try:
            drop_fk(table_name, constraint_name)
        except Exception as exc:  # noqa: BLE001 - never fail the apply over the pre-pass
            # REPORT it. Swallowing it silently left the operator with the recreate failure
            # and a hint telling them to re-run -- which would fail again for the same
            # unreported reason, forever. The per-object apply still surfaces its own error;
            # this says WHY the pre-drop that should have prevented it did not happen.
            logger.warning(
                "Could not pre-drop foreign key %s.%s before the replace",
                table_name, constraint_name, exc_info=True,
            )
            if on_failed is not None:
                try:
                    on_failed(table_name, constraint_name, exc)
                except Exception:  # noqa: BLE001 - reporting must not break the pre-pass
                    pass
            continue
        dropped.append((table_name, constraint_name))
        if on_dropped is not None:
            try:
                on_dropped(table_name, constraint_name)
            except Exception:  # noqa: BLE001 - reporting must not break the pre-pass
                pass
    return dropped


def _predrop_dependent_views(
    objects: Sequence[ApplyObject], applier: SchemaApplier
) -> None:
    """Drop the apply set's views before any table is recreated (REPLACE only).

    Clears the view->table dependency that makes a table ``DROP`` fail with
    "other objects depend on it" during a destructive REPLACE. Views are dropped
    in reverse create order (a view built on another view drops first), each via
    ``applier.drop`` (``DROP VIEW IF EXISTS`` -- idempotent). Each view is
    recreated by its own apply unit, so this only reorders the drop. A no-op when
    the applier has no ``drop`` seam (test doubles) or there are no views; a drop
    error is swallowed so the per-object apply still surfaces the real failure.
    """
    drop = getattr(applier, "drop", None)
    if not callable(drop):
        return
    for view_ddl in reversed(_view_create_ddls(objects)):
        try:
            drop(view_ddl)
        except Exception:  # noqa: BLE001 - best-effort; real failure surfaces per-object
            pass


class SchemaApplyRefusedError(RuntimeError):
    """An apply job that ended before it changed the target; its first line says why."""


def run_schema_apply(
    objects: Sequence[ApplyObject],
    *,
    applier: SchemaApplier,
    mode: ApplyMode,
    confirmed: bool,
    on_object_start: Optional[Callable[[str], None]] = None,
    on_object_result: Optional[Callable[[ObjectApplyResult], None]] = None,
    # Confirmed-REPLACE pre-pass for INBOUND FOREIGN KEYS, the sibling of the view pre-drop
    # below. It lives HERE, not at a call site, because run_schema_apply has two callers --
    # the bulk apply and the per-object "Apply to target" button -- and wiring it into only
    # the bulk one left the single-object REPLACE reproducing the exact failure this fixes
    # (an edited object forces REPLACE even in global SKIP mode). Injected rather than
    # imported so this module keeps no target-connection dependency and stays unit-testable.
    predrop_foreign_keys: Optional[Callable[[Sequence[ApplyObject]], None]] = None,
) -> list[ObjectApplyResult]:
    """Apply ``objects`` to the target and return a per-object result list.

    Property 12 safety semantics enforced here (the parts the UI owns):

    - A destructive :attr:`ApplyMode.REPLACE` is **never** applied unless
      ``confirmed`` is ``True``. When it is not confirmed, every object is
      reported ``SKIPPED`` with an explanatory detail and the applier is never
      invoked (Requirement 10.6).
    - Each object is delegated to ``applier.apply_object`` exactly once; the
      applier applies each statement as a single DDL and idempotently retries
      OC001 conflicts (Requirements 10.4, 10.5).
    - A failure for one object is captured as a ``FAILED`` result (with the error
      message) and does not abort the remaining objects (Requirement 10.7).

    The orchestration takes only the target-side ``applier`` and no source
    handle, so it cannot write to the source (Requirement 10.8 / Property 1).

    Progress callbacks (optional). ``on_object_start`` is invoked with the object
    name just before it is applied and ``on_object_result`` with each finished
    :class:`ObjectApplyResult`, so a caller (the background apply job) can stream
    live progress to the UI instead of only the final list. Both run on the apply
    worker thread; they must be thread-safe relative to any UI reader.
    """
    from dsql_migrator.core.schema_applier import drop_was_refused

    require_confirmation = mode is ApplyMode.REPLACE and not confirmed
    results: list[ObjectApplyResult] = []
    # Confirmed REPLACE pre-pass: a view that an earlier apply created selects
    # from a table, so dropping that table (to recreate it) fails with "other
    # objects depend on it". Drop the apply set's views first -- in reverse of
    # their create order, so a view depending on another view goes first -- to
    # clear the dependency without a blunt DROP ... CASCADE. Each view is
    # recreated by its own apply unit below, so this only reorders the drop and
    # stays idempotent (DROP ... IF EXISTS). Skipped unless the applier exposes a
    # drop seam (test doubles need not), so SKIP mode and unconfirmed REPLACE are
    # untouched.
    if mode is ApplyMode.REPLACE and not require_confirmation:
        # Foreign keys BEFORE views: a view blocking a table is independent of a constraint
        # blocking it, and doing the cheap ordered thing first keeps one pass per dependency
        # kind rather than interleaving them.
        if predrop_foreign_keys is not None:
            try:
                predrop_foreign_keys(objects)
            except Exception:  # noqa: BLE001 - advisory; per-object apply reports the truth
                logger.warning("Foreign-key pre-drop pass failed", exc_info=True)
        _predrop_dependent_views(objects, applier)
    for obj in objects:
        if on_object_start is not None:
            on_object_start(obj.object_name)
        if obj.skip_reason is not None:
            # No applicable CREATE DDL (e.g. a table the converter could not
            # auto-convert). Report it as SKIPPED with the redesign reason rather
            # than sending a non-CREATE statement to the applier.
            result = ObjectApplyResult(
                object_name=obj.object_name,
                status=ObjectApplyStatus.SKIPPED,
                detail=obj.skip_reason,
            )
        elif require_confirmation:
            result = ObjectApplyResult(
                object_name=obj.object_name,
                status=ObjectApplyStatus.SKIPPED,
                detail=(
                    "Replace is destructive and was not confirmed; the object "
                    "was not applied. Confirm it to recreate the object."
                ),
            )
        else:
            try:
                outcome = applier.apply_object(obj.object_name, obj.ddls, mode)
            except ObjectApplyError as exc:
                # Per-statement failure: surface exactly which statement(s) failed
                # (e.g. table created, one index failed) rather than only the first.
                result = ObjectApplyResult(
                    object_name=obj.object_name,
                    status=ObjectApplyStatus.FAILED,
                    detail=str(exc),
                    nothing_dropped=exc.nothing_dropped,
                )
            except Exception as exc:  # noqa: BLE001 - reported as a per-object failure
                result = ObjectApplyResult(
                    object_name=obj.object_name,
                    status=ObjectApplyStatus.FAILED,
                    detail=f"{type(exc).__name__}: {exc}",
                    nothing_dropped=drop_was_refused(exc),
                )
            else:
                note = None
                if isinstance(outcome, NotedApplyOutcome):
                    outcome, note = outcome.outcome, outcome.note
                status = (
                    ObjectApplyStatus.CREATED
                    if outcome is ApplyOutcome.CREATED
                    else ObjectApplyStatus.SKIPPED
                )
                result = ObjectApplyResult(
                    object_name=obj.object_name,
                    status=status,
                    detail=note or _apply_success_detail(outcome, mode),
                )
        # The one point every result leaves through, so each carries the digest of the
        # statements it is for (an edit made after this apply is then detectable).
        result = replace(result, ddl_digest=apply_unit_digest(obj.ddls))
        results.append(result)
        if on_object_result is not None:
            on_object_result(result)
    return results


def apply_progress_text(done: int, total: int) -> str:
    """Build the in-progress apply line shown next to the spinner.

    Renders ``Applying converted DDL to the target... (<done> of <total> objects)``
    when ``total`` is known (> 0) so the user sees how far the apply has
    progressed; otherwise it falls back to the indeterminate message.
    """
    if total > 0:
        noun = "object" if total == 1 else "objects"
        return (
            f"Applying converted DDL to the target... "
            f"({done} of {total} {noun})"
        )
    return "Applying converted DDL to the target..."


# No trigger to name: a REPLACE confirmation built without a trigger read says nothing about
# triggers (read-only, so the default is shared safely).
_NO_TRIGGERS: "Mapping[str, Sequence[TargetTrigger]]" = MappingProxyType({})


def replace_confirmation_message(
    existing_names: Sequence[str],
    foreign_keys: "Sequence[tuple[str, str]]" = (),
    *,
    triggers: "Optional[Mapping[str, Sequence[TargetTrigger]]]" = _NO_TRIGGERS,
    views: Sequence[str] = (),
    replaces_table: bool = True,
    view_copies: "Optional[Mapping[str, str]]" = None,
) -> str:
    """Build the body shown in the action-time REPLACE confirmation dialog.

    Lists the existing target objects a REPLACE will DROP and recreate so the
    user makes an informed decision at the moment of applying (Requirement 10.6 /
    Property 12), instead of a sticky checkbox set far from the action. When no
    existing object is known in scope (e.g. target introspection is unavailable)
    the message still warns that any existing object would be dropped.

    ``foreign_keys`` are the ``(child_table, constraint)`` constraints the apply will
    pre-drop to clear the way. They are disclosed because they sit on tables the operator
    did NOT select: the pre-drop happens on OTHER tables than the ones listed above, so
    without naming them the dialog understates what the confirmation authorises -- and
    nothing re-creates them afterwards (that is the explicit "Apply foreign keys" action).
    Defaulted, so a caller with nothing to disclose is unchanged.

    ``triggers`` (``{table or view: (TargetTrigger, ...)}``, the target's triggers on the
    tables and views the REPLACE drops, read just before the dialog opens) are disclosed
    too: ``DROP TABLE`` and ``DROP VIEW`` take them and nothing re-creates them
    (:func:`~dsql_migrator.ui.trigger_notices.replace_triggers_sentence`); ``views`` are the
    names among them that are views (:func:`replace_view_names`), with the lower-case
    copies the REPLACE drops with them (``view_copies``, ``{copy: view}``), which nothing
    re-creates. ``None`` means they could
    not be read, and the message then says any trigger on a replaced table (or view, or only
    a view when ``replaces_table`` is False) is dropped. Defaulted to none, so the message
    is unchanged without a read.
    """
    if existing_names:
        listed = ", ".join(sorted(existing_names))
        body = (
            f"Replace will drop and recreate these existing target objects: "
            f"{listed}. This is destructive and cannot be undone."
        )
    else:
        body = (
            "Replace will drop and recreate any target object that already exists. "
            "This is destructive and cannot be undone."
        )
    if foreign_keys:
        names = ", ".join(
            sorted(f"{table}.{constraint}" for table, constraint in foreign_keys)
        )
        one = len(list(foreign_keys)) == 1
        body = (
            f"{body} It will also drop the foreign "
            f"{'key' if one else 'keys'} {names} — on {'a table' if one else 'tables'} you "
            f"did not select — because {'it' if one else 'they'} would otherwise refuse the "
            f"recreate. Nothing re-creates {'it' if one else 'them'}: re-apply with "
            '"Apply foreign keys" after the next load.'
        )
    return body + replace_triggers_sentence(
        triggers, views=views, replaces_table=replaces_table, view_copies=view_copies
    )


def job_status_to_step_status(job_status: str) -> Optional[StepStatus]:
    """Map a :class:`JobManager` job status to the Schema Conversion step status.

    Returns ``DONE``/``FAILED`` for terminal job states and ``None`` while the
    job is still ``PENDING``/``RUNNING`` (the step stays ``IN_PROGRESS``).
    """
    if job_status == "DONE":
        return StepStatus.DONE
    if job_status == "FAILED":
        return StepStatus.FAILED
    return None


def schema_apply_is_complete(
    applicable_names: "Sequence[str]",
    results: "Optional[list[ObjectApplyResult]]",
) -> bool:
    """True when every applicable object has been applied to the target OK.

    "Applied OK" is CREATED **or** SKIPPED -- a table already present on the
    target is skipped, which is success (the schema is ready), not a no-op that
    blocks progress. Returns False if there are no applicable objects, if any
    applicable object has no result yet, or if any result FAILED. This is the
    condition that should mark Schema Conversion DONE (so "Next: Data Migration"
    unlocks) for the per-object inline apply path, matching the bulk apply, which
    becomes DONE on job completion regardless of created-vs-skipped counts.
    """
    if not applicable_names:
        return False
    by_name = {r.object_name: r.status for r in (results or [])}
    ok = {ObjectApplyStatus.CREATED, ObjectApplyStatus.SKIPPED}
    return all(by_name.get(name) in ok for name in applicable_names)


# A factory that builds a core per-statement applier for a target + AWS profile.
# Injectable so tests drive the adapter with a fake core applier (no AWS).
CoreApplierFactory = Callable[[TargetConnectionConfig, Optional[str]], object]


def _build_core_applier(
    target: TargetConnectionConfig, aws_profile: Optional[str]
) -> object:
    """Build the real core :class:`SchemaApplier` for ``target`` (Task 15).

    Browses the target catalog once for the pre-apply existence check and opens
    DSQL connections through a :class:`DsqlConnector` bound to the optional
    global AWS profile, so the apply path shares the single credential context
    used by every other AWS client (Requirements 9.5, 9.7). ``boto3``/``psycopg``
    stay lazily imported. This performs a live target browse and so must be
    invoked inside the background apply job, never on the UI thread.
    """
    from dsql_migrator.core.schema_applier import SchemaApplier as _CoreApplier
    from dsql_migrator.core.target_connection import DsqlConnector
    from dsql_migrator.core.target_introspector import TargetIntrospector

    def connector_factory(conn: TargetConnectionConfig) -> object:
        return DsqlConnector(conn, aws_profile=aws_profile)

    introspector = TargetIntrospector(connector_factory=connector_factory)
    introspector.browse(target)
    return _CoreApplier(
        introspector,
        connection_factory=DsqlConnector(target, aws_profile=aws_profile).connect,
    )


class DsqlSchemaApplier:
    """UI :class:`SchemaApplier` backed by the core per-statement applier.

    Adapts :class:`dsql_migrator.core.schema_applier.SchemaApplier` (which
    applies one DDL statement at a time with its own existence check, OCC retry,
    and single-DDL transactions -- Property 12) to the UI's per-object
    :class:`SchemaApplier` protocol. The core applier (and its live target
    browse) is built lazily on first apply, so constructing this performs no
    network call and the live work happens inside the background apply job.
    """

    def __init__(
        self,
        target: TargetConnectionConfig,
        *,
        aws_profile: Optional[str] = None,
        core_factory: Optional[CoreApplierFactory] = None,
    ) -> None:
        self._target = target
        self._aws_profile = aws_profile
        self._core_factory = core_factory or _build_core_applier
        self._core: Optional[object] = None
        self._converted_names: Optional[object] = None

    def set_converted_names(self, names: Optional[object]) -> None:
        """What the conversion emits (a core ``ConvertedNames``), passed to the core
        applier so a name an earlier version left on the target is told apart from the
        source's own object. Set before each apply run: a source refresh changes it."""
        self._converted_names = names
        self._sync_converted_names()

    def _ensure_core(self) -> object:
        if self._core is None:
            self._core = self._core_factory(self._target, self._aws_profile)
            self._sync_converted_names()
        return self._core

    def _sync_converted_names(self) -> None:
        setter = getattr(self._core, "set_converted_names", None)
        if callable(setter):
            setter(self._converted_names)

    def apply_object(
        self, object_name: str, ddls: Sequence[str], on_conflict: ApplyMode
    ) -> "ApplyOutcome | NotedApplyOutcome":
        """Apply each DDL of ``object_name`` via the core applier.

        Each statement is applied individually (single-DDL transactions) and its
        result is collected, so a failure reports exactly which statement(s)
        failed (e.g. the table was created but one index failed) instead of only
        the first failing statement. A failed structural statement
        (``CREATE SCHEMA``/``CREATE TABLE``) aborts the dependent index
        statements -- they would only cascade-fail -- while an index failure does
        not stop the remaining indexes. If any statement failed an
        :class:`ObjectApplyError` carrying the per-statement results is raised;
        otherwise the object is reported CREATED when any statement
        created/replaced an object, else SKIPPED. Confirmation is enforced
        upstream (``run_schema_apply`` never reaches here for an unconfirmed
        REPLACE), so the core applier is called with ``confirmed=True``. A statement result
        with a ``note`` (an earlier version's copy kept under another name) makes the
        outcome a :class:`NotedApplyOutcome`, and so does a table left as it was whose
        missing indexes were created: CREATED, but the table's own DDL was not applied.
        """
        from dsql_migrator.core.models import ApplyStatus

        try:
            core = self._ensure_core()
        except Exception as exc:
            # Reading the target's catalog failed (an expired login, a lost connection),
            # before any statement.
            raise ObjectApplyError(
                object_name, [], [f"{type(exc).__name__}: {exc}"], nothing_dropped=True
            ) from exc

        statements: list[StatementApplyResult] = []
        nothing_dropped = True
        notes: list[str] = []
        outcome = ApplyOutcome.SKIPPED
        kept_table = False
        created_kinds: list[str] = []
        prerequisite_failed = False
        for ddl in ddls:
            label, kind = _describe_ddl(ddl)
            if prerequisite_failed:
                statements.append(
                    StatementApplyResult(
                        label,
                        ObjectApplyStatus.FAILED,
                        "Not applied: a prerequisite statement failed.",
                    )
                )
                continue
            result = core.apply(ddl, on_conflict, confirmed=True)  # type: ignore[attr-defined]
            statements.append(
                StatementApplyResult(
                    label,
                    ObjectApplyStatus(result.status.value),
                    _clean_detail(result.detail),
                )
            )
            if kind != _SCHEMA_KIND:
                nothing_dropped = nothing_dropped and getattr(result, "drop_refused", False)
            if result.status is ApplyStatus.FAILED:
                if kind != _INDEX_KIND:
                    prerequisite_failed = True
                continue
            note = getattr(result, "note", "")
            if note:
                notes.append(_clean_detail(note))
            # A CREATE SCHEMA IF NOT EXISTS is always reported CREATED ("schema
            # ensured") even when the schema already existed, so it must not make
            # the object look CREATED. The verdict reflects the real object
            # (table/view) and its indexes only.
            if result.status is ApplyStatus.CREATED and kind != _SCHEMA_KIND:
                outcome = ApplyOutcome.CREATED
                created_kinds.append(kind)
            elif result.status is ApplyStatus.SKIPPED and kind == _TABLE_KIND:
                kept_table = True

        if any(s.status is ObjectApplyStatus.FAILED for s in statements):
            raise ObjectApplyError(
                object_name, statements, notes, nothing_dropped=nothing_dropped
            )
        if (
            on_conflict is ApplyMode.SKIP_IF_EXISTS
            and kept_table
            and created_kinds
            and set(created_kinds) == {_INDEX_KIND}
        ):
            notes.append(_KEPT_TABLE_NEW_INDEXES)
        if notes:
            return NotedApplyOutcome(outcome, " ".join(notes))
        return outcome

    def drop(self, target_ddl: str) -> None:
        """Drop the object ``target_ddl`` defines via the core applier.

        Used by the confirmed-REPLACE pre-pass to drop a dependent view before
        the table it selects from is recreated (so the table DROP is not blocked
        by the view). Delegates to the core applier's ``drop`` (``DROP <kind> IF
        EXISTS`` with OC001 retry); the core applier is built lazily on first
        use, exactly as in :meth:`apply_object`.
        """
        self._ensure_core().drop(target_ddl)  # type: ignore[attr-defined]


def default_applier_factory(aws_profile: Optional[str]) -> ApplierFactory:
    """Return an :data:`ApplierFactory` that applies converted DDL to DSQL.

    The returned factory builds a :class:`DsqlSchemaApplier` for a target
    connection, threading the optional global AWS profile into the DSQL
    connector. Used as the UI default so Schema Conversion can apply to the
    target out of the box; tests inject their own applier factory instead.
    """
    def factory(target: TargetConnectionConfig) -> SchemaApplier:
        return DsqlSchemaApplier(target, aws_profile=aws_profile)

    return factory
