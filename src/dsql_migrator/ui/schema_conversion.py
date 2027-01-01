# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Step 2 (Schema Conversion) screen of the four-step migration workflow.

This is the AWS Schema Conversion Tool-like (SCT-like) experience the design
maps to the Schema Conversion step (design.md "Schema Apply Design"). From the
source inventory produced by Step 1 (Evaluation) it lets the user:

1. browse source objects (schemas / tables / views) as a tree (Requirement 10.1),
2. select an object and compare its current source DDL against the converted
   target DDL side by side (Requirement 10.2),
3. when the same object already exists on the target, see the existence/conflict
   and choose SKIP or REPLACE, where the destructive REPLACE requires an
   explicit confirmation (Requirements 10.3, 10.6),
4. apply the converted DDL to the target DSQL and view a per-object result
   (CREATED / SKIPPED / FAILED + error) (Requirements 10.4, 10.7, Property 12).

Engine seams (Task 15 dependency). The Target Introspector and Schema Applier
(design.md sections 9-10, Task 15) are not implemented yet, so this screen is
written against two small, injectable :class:`typing.Protocol` seams consistent
with design.md: :class:`TargetExistenceChecker` (for the existence/conflict
display) and :class:`SchemaApplier` (for the apply path). A reference
:class:`OccRetryingSchemaApplier` that keeps the apply path's safety semantics
(single-DDL transaction per statement and OC001 idempotent retry via
:func:`~dsql_migrator.core.occ.with_occ_retry`) is provided so the apply
orchestration is complete and testable now; when Task 15 lands its real applier
can replace it through the same seam. When no applier is wired the screen surfaces
a clear status rather than silently breaking.

Safety (Property 12). The apply orchestration enforces the safety semantics it
owns: a destructive REPLACE is never applied without an explicit confirmation,
each statement is applied as a single DDL (one transaction each), and per-object
results are reported. The apply path takes only target-side collaborators and no
source handle, so it cannot write to the source (Property 1 / Requirement 10.8).

As with the Evaluation screen, the orchestration, tree assembly, DDL pairing,
conflict decision, and query-conversion assembly below are independent of
NiceGUI so they can be unit tested directly; only
:func:`build_schema_conversion_screen` and its render helpers touch NiceGUI.
"""

from __future__ import annotations

import asyncio
import difflib
import inspect
import logging
import re
import threading
import functools
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from enum import Enum
from typing import (
    Awaitable,
    Callable,
    Collection,
    Iterator,
    Mapping,
    Optional,
    Protocol,
    Sequence,
)

from dsql_migrator.core.ai_assistant import validate_suggested_sql
from dsql_migrator.core.assessment_strategist import (
    AssessmentStrategist,
    build_conversion_chat_system,
    build_reimplementation_chat_system,
    source_engine_word,
)
from dsql_migrator.core.converter import (
    ConversionWarning,
    PrimaryKeyStrategy,
    SchemaConversionResult,
    SchemaConverter,
    TableConversion,
    ViewConversion,
    _BIT_HEX_LITERAL_RE,
    _mysql_print_unescape,
    _mysql_source_base,
    columns_following_identity,
    default_identity_tables,
    default_primary_key_strategy,
    identity_strategy_applies,
    is_composite_key_placeholder,
    is_name_collision_placeholder,
    key_references,
    loss_severity,
    parse_target_primary_key,
    pg_view_ddl,
    rename_index_script,
    rename_index_statements,
    split_conversion_notes,  # re-exported: it moved to core
    validate_composite_leading_column,
    without_composite_placeholder,
)
from dsql_migrator.core.sql_text import sql_without_comments, terminated_sql_statement
from dsql_migrator.core.assessor import kind_label
from dsql_migrator.core.connection_errors import source_error_text
from dsql_migrator.core.prerequisites import foreign_key_types_match
from dsql_migrator.core.source_dialect import dialect_for
from dsql_migrator.core.source_time_zone import SourceZone, resolve_source_zone
from dsql_migrator.core.models import (
    AssessmentReport,
    Classification,
    ColumnDef,
    ForeignKeyDef,
    ObjectType,
    SourceInventory,
    SourceType,
    StepStatus,
    TableDef,
    TargetConnectionConfig,
    TargetInventory,
    ViewDef,
)
from dsql_migrator.core.occ import (
    DEFAULT_BASE_DELAY_SECONDS,
    DEFAULT_MAX_ATTEMPTS,
    JitterFunc,
    SleepFunc,
    with_occ_retry,
)
from dsql_migrator.core.job_manager import JobManager, JobNotFoundError, TargetInUseError
from dsql_migrator.core.activity_log import (
    ActivityCategory,
    ActivityStatus,
    log_activity,
)
from dsql_migrator.core.target_introspector import TargetTrigger, target_triggers
from dsql_migrator.ui.ai_assist import ai_is_usable
from dsql_migrator.ui.conversion_memo import INLINE_VIEWS, ConversionMemo, render_conversion_wait
from dsql_migrator.ui.design import (
    CODE_HEADER_CLASSES,
    CODE_HEADER_LABEL_CLASSES,
    CODE_SURFACE_CLASSES,
    CODE_THEME,
    CODE_TEXT_CLASSES,
    TREE_CHECKBOX_LABEL,
    TREE_LABEL_SLOT,
    aria_label,
    button_spinner,
    filter_bar,
    filter_input,
    inline_hint,
    radio_tiles,
    render_code,
    render_notice,
    render_state,
    render_tag,
)
from dsql_migrator.ui.evaluation import (
    OBJECTS_PER_PAGE,
    EvaluationStore,
    _utc_stamp,
    assessment_page,
    classification_label,
    render_classification,
    target_inventory_is_stale,
)
from dsql_migrator.ui.session import SessionStore
from dsql_migrator.ui.trigger_notices import (
    conflict_triggers_sentence,
    definitions_text,
    folded_view_copies,
    keep_view_copies,
    relations_text,
)
from dsql_migrator.ui.workflow import (
    WorkflowStep,
    get_status,
    with_status,
)

logger = logging.getLogger(__name__)

# The NiceGUI-agnostic apply engine was extracted to schema_conversion_apply.py for
# maintainability. Re-exported so this module's screen/render code, __all__, and every
# external/test import (`from dsql_migrator.ui.schema_conversion import run_schema_apply` ...)
# resolve unchanged.
from dsql_migrator.ui.schema_conversion_apply import (  # noqa: F401
    APPLY_STATUS_SHOWN,
    PRIMARY_KEY_STRATEGY_LABELS,
    ApplierFactory,
    ApplyMode,
    ApplyObject,
    ApplyOutcome,
    DsqlSchemaApplier,
    ObjectApplyError,
    ObjectApplyResult,
    ObjectApplyStatus,
    OccRetryingSchemaApplier,
    SchemaApplier,
    SchemaApplyRefusedError,
    StatementApplyResult,
    TargetDdlExecutor,
    TargetExistenceChecker,
    _FOREIGN_KEY_ROLE,
    _INDEX_KIND,
    _NO_TRIGGERS,
    _TABLE_KIND,
    _VIEW_KIND,
    _apply_should_replace,
    _apply_summary,
    _is_applicable_target_ddl,
    _safe_post_await_ui,
    _tree_leaf_ids,
    ai_candidate_object_names,
    applied_table_conversions,
    applied_view_ddls,
    apply_progress_text,
    bigint_references_from_ddl,
    bytea_notes_from_ddl,
    apply_unit_digest,
    build_apply_objects,
    build_composite_conversion,
    build_identity_conversion,
    build_keep_conversion,
    predrop_owned_foreign_keys,
    replace_table_names,
    replace_view_names,
    tables_not_dropped,
    composite_leading_candidates,
    composite_leading_from_ddl,
    default_applier_factory,
    default_composite_leading,
    edited_statements,
    format_statement_summary,
    identity_from_ddl,
    is_object_scaffolding,
    job_status_to_step_status,
    join_target_ddl_fk_sections,
    merge_object_ddl,
    object_create_kind,
    object_statement_role,
    override_apply_objects,
    primary_key_strategy_from_ddl,
    replace_confirmation_message,
    run_schema_apply,
    schema_apply_is_complete,
    script_column_types,
    split_glued_statements,
    split_sql_statements,
    split_target_ddl_fk_sections,
    statement_label,
    with_uuid_defaults,
)

# Tree node id prefixes, so a selected node maps back to a source object.
TABLE_PREFIX = "table:"
VIEW_PREFIX = "view:"
TRIGGER_PREFIX = "trigger:"
ROUTINE_PREFIX = "routine:"

# Text shown as the converted target DDL for a view the deterministic converter
# could not convert: it is re-created by hand, and the screen never fabricates a
# target DDL for it. (Triggers and routines get no preview at all: the tool does not
# migrate them, and the banner over the generated list says so.)
_NOT_AUTO_CONVERTED = (
    "-- Not auto-converted for Aurora DSQL. Reimplement this object manually."
)


# ---------------------------------------------------------------------------
# Object tree assembly (NiceGUI-agnostic)
# ---------------------------------------------------------------------------


def _node(node_id: str, label: str, children: Optional[list[dict]] = None) -> dict:
    """Build one ``ui.tree`` node ``{id, label, children}``."""
    node: dict = {"id": node_id, "label": label}
    if children is not None:
        node["children"] = children
    return node


def _object_label(name: str, *, exists_on_target: Optional[bool]) -> str:
    """Annotate an object label with its target existence/conflict, if known."""
    if exists_on_target is True:
        return f"{name}  —  exists on target"
    return name


def _split_schema(name: str, default_schema: str) -> tuple[str, str]:
    """Split a possibly-qualified ``schema.object`` name into (schema, object).

    Cluster-wide introspection qualifies names as ``database.object``; a plain
    (single-database) name has no dot and falls under ``default_schema``.
    """
    if "." in name:
        schema, _, obj = name.partition(".")
        return schema, obj
    return default_schema, name


def build_object_tree(
    inventory: SourceInventory,
    *,
    schema_label: str = "source",
    existing_objects: Sequence[str] = (),
) -> list[dict]:
    """Assemble the source object tree for ``ui.tree`` (Requirement 10.1).

    Objects are grouped by their database/schema (parsed from a qualified
    ``schema.object`` name, or ``schema_label`` when unqualified). Each schema
    node expands into Tables / Views / Triggers / Routines categories. Node ids
    keep the full (qualified) object name so a tick/selection maps back to the
    inventory; labels show the short object name. ``existing_objects`` lists
    object names already present on the target so tables/views can be annotated
    with their existence/conflict (Requirement 10.3).
    """
    existing = set(existing_objects)
    order: list[str] = []
    buckets: dict[str, dict[str, list[dict]]] = {}

    def bucket(schema: str) -> dict[str, list[dict]]:
        if schema not in buckets:
            buckets[schema] = {
                "tables": [],
                "views": [],
                "triggers": [],
                # Routines are split by KIND, not lumped under one "Routines" heading:
                # Evaluation reports them as "Stored procedures" / "Functions" (its
                # KIND_LABELS), so a single "Routines (n)" node made the same objects
                # appear under a different name on the next screen -- reported from a
                # workshop, where attendees could not match one screen's list to the
                # other's. The introspector already distinguishes PROCEDURE from FUNCTION
                # (see ObjectType), so the tree was discarding information it had.
                "procedures": [],
                "functions": [],
                "routines": [],
            }
            order.append(schema)
        return buckets[schema]

    for table in inventory.tables:
        schema, obj = _split_schema(table.name, schema_label)
        table_node = _node(
            f"{TABLE_PREFIX}{table.name}",
            _object_label(obj, exists_on_target=table.name in existing),
        )
        # Carry a primary-key flag + a "header": "table" hook so the source
        # browser's "header-table" Quasar slot can show a small PK indicator
        # beside each table leaf (the tool requires a primary key: Full Load pages by
        # it, CDC applies by it). Only table leaves get this; views/triggers/routines
        # have no PK concept.
        table_node["has_pk"] = bool(table.primary_key)
        table_node["header"] = "table"
        bucket(schema)["tables"].append(table_node)
    for view in inventory.views:
        schema, obj = _split_schema(view.name, schema_label)
        bucket(schema)["views"].append(
            _node(
                f"{VIEW_PREFIX}{view.name}",
                _object_label(obj, exists_on_target=view.name in existing),
            )
        )
    for trigger in inventory.triggers:
        schema, obj = _split_schema(trigger.name, schema_label)
        bucket(schema)["triggers"].append(_node(f"{TRIGGER_PREFIX}{trigger.name}", obj))
    for routine in inventory.routines:
        schema, obj = _split_schema(routine.name, schema_label)
        # The node ID keeps ROUTINE_PREFIX regardless of kind: it is parsed back by
        # _OBJECT_NODE_PREFIXES (and the ticked/generated sets persist across renders), so
        # only the DISPLAY grouping changes here. An untyped routine (the introspector's
        # fallback when ROUTINE_TYPE is neither) still lands in the generic bucket rather
        # than being forced into one of the two named ones.
        key = {
            ObjectType.PROCEDURE: "procedures",
            ObjectType.FUNCTION: "functions",
        }.get(routine.object_type, "routines")
        bucket(schema)[key].append(_node(f"{ROUTINE_PREFIX}{routine.name}", obj))

    schema_nodes: list[dict] = []
    for schema in order:
        b = buckets[schema]
        categories = [
            _node(f"category:tables:{schema}", f"Tables ({len(b['tables'])})", b["tables"]),
            _node(f"category:views:{schema}", f"Views ({len(b['views'])})", b["views"]),
        ]
        if b["triggers"]:
            categories.append(
                _node(
                    f"category:triggers:{schema}",
                    f"Triggers ({len(b['triggers'])})",
                    b["triggers"],
                )
            )
        # Headings come from the assessor's KIND_LABELS -- the SAME mapping the Evaluation
        # report, the UI chart axis and the HTML export use. Hard-coding them here is how
        # "Routines (n)" drifted from Evaluation's "Stored procedures" / "Functions" in the
        # first place, so the label is looked up rather than restated.
        for key, kind in (
            ("procedures", "PROCEDURE"),
            ("functions", "FUNCTION"),
            ("routines", "ROUTINE"),
        ):
            if b[key]:
                categories.append(
                    _node(
                        f"category:{key}:{schema}",
                        f"{kind_label(kind)} ({len(b[key])})",
                        b[key],
                    )
                )
        schema_nodes.append(_node(f"schema:{schema}", f"Schema: {schema}", categories))
    return schema_nodes


def generate_previews(
    node_ids: Sequence[str],
    inventory: SourceInventory,
    result: SchemaConversionResult,
    *,
    existence_checker: Optional[TargetExistenceChecker] = None,
    source_type: SourceType = SourceType.MYSQL,
    stored_ddl_of: "Optional[Callable[[str], Optional[str]]]" = None,
) -> list["DdlPreview"]:
    """Build DDL previews for the ticked table/view node ids (Requirement 10.2).

    Only object leaves (table/view nodes) are considered; schema/category ticks
    and trigger/routine ticks are ignored (the latter are not auto-converted).
    Each selected object is paired with its converted target DDL. Order follows
    ``node_ids``; unknown or non-previewable nodes are skipped. ``stored_ddl_of``
    gives a table's stored script: one the primary-key picker made for another strategy
    than the default brings that strategy's notes (:func:`effective_table_notes`).
    """
    previews: list[DdlPreview] = []
    following = (
        IdentityReferences(inventory.tables, stored_ddl_of, source_type=source_type).following()
        if stored_ddl_of is not None
        else {}
    )
    for node_id in node_ids:
        if node_id.startswith(TABLE_PREFIX) or node_id.startswith(VIEW_PREFIX):
            preview = preview_for_selection(
                node_id, inventory, result,
                existence_checker=existence_checker, source_type=source_type,
            )
            if preview is None:
                continue
            stored = stored_ddl_of(preview.object_name) if stored_ddl_of is not None else None
            if (
                stored
                and node_id.startswith(TABLE_PREFIX)
                and not is_name_collision_placeholder(preview.target_ddl)
            ):
                table = _find_table(inventory, preview.object_name)
                if table is not None:
                    preview = replace(preview, warnings=tuple(effective_table_notes(
                        table, preview.warnings, stored, source_type=source_type,
                        index_names=result.index_renames.get(table.name),
                        identity_columns=following.get(table.name, ()),
                        generated_ddl=preview.target_ddl,
                    )))
            previews.append(preview)
    return previews


def effective_table_notes(
    table: TableDef,
    notes: "Sequence[ConversionWarning]",
    stored: Optional[str],
    *,
    source_type: SourceType = SourceType.MYSQL,
    index_names: "Optional[Mapping[str, str]]" = None,
    identity_columns: "Collection[str]" = (),
    generated_ddl: str = "",
) -> list[ConversionWarning]:
    """The notes the screen shows for ``table``: ``notes`` (its conversion's) with the
    primary-key strategy's notes swapped for the strategy ``stored`` encodes
    (:func:`stored_strategy_notes`), or ``notes`` as they are when there is nothing to
    swap.

    ``stored`` is the table's stored script when it is a stored-script table (the
    caller's rule: an edit is stored for it, and its conversion is not a name-collision
    placeholder), else ``None``. :func:`generate_previews` shows these, and anything else
    that reports a table's notes must use them too: a stored script's own conversion
    (:func:`applied_table_conversions`) copies the DEFAULT conversion's notes, so after a
    Keep source PK pick it still says the key keeps its value generation. Cached like
    :func:`stored_strategy_notes`; makes no connection.

    ``identity_columns`` are the table's columns that reference an identity key now
    (:meth:`IdentityReferences.following`) and ``generated_ddl`` the conversion's DDL: a
    stored script that creates one as bigint, where the conversion did not, has its note.

    The note on a bytea key is judged by the types the stored script gives the columns
    (:func:`~dsql_migrator.core.ddl_text.bytea_notes_from_ddl`)."""
    swap = (
        stored_strategy_notes(
            table, stored, source_type=source_type, index_names=index_names,
            identity_columns=identity_columns, generated_ddl=generated_ddl,
        )
        if stored
        else None
    )
    kept = list(notes)
    if swap is not None:
        removed, added = swap
        kept = [w for w in notes if w not in removed] + added
    rekeyed = (
        bytea_notes_from_ddl(
            table, stored, is_postgres=source_type is SourceType.POSTGRES, index_names=index_names
        )
        if stored
        else None
    )
    if rekeyed is None:
        return kept
    bytea_key, current = rekeyed
    return [w for w in kept if w != bytea_key] + current


def stored_strategy_notes(
    table: TableDef,
    stored: str,
    *,
    source_type: SourceType = SourceType.MYSQL,
    index_names: "Optional[Mapping[str, str]]" = None,
    identity_columns: "Collection[str]" = (),
    generated_ddl: str = "",
) -> "Optional[tuple[list[ConversionWarning], list[ConversionWarning]]]":
    """``(the default strategy's own notes, the picked one's)`` when ``stored`` is the
    script the primary-key picker made for a strategy other than the table's default, or
    with other columns created as bigint for the identity keys they reference --
    ``None`` otherwise (nothing to swap).

    The picker stores only the script; the notes came from the whole-inventory default
    conversion, so after picking Server-generated for a ``bigint unsigned`` key the screen
    still said the key 'was kept as a plain integer' beside an identity DDL (and never the
    narrowing it costs), and after Keep source PK it still said the key keeps generating.
    The strategy is read from the stored CREATE TABLE (its key, and whether the generated
    column is an identity), whatever produced the script. Only the notes the two
    strategies' per-table conversions do NOT share are swapped, so every other note -- an
    index rename, a foreign-key choice, a name collision -- stays as the screen's own
    conversion has it. Cached by the table and script: the screen asks on every render."""
    swap = _stored_strategy_notes(
        table.model_dump_json(), stored, source_type,
        tuple(sorted((index_names or {}).items())),
        bigint_references_from_ddl(table, stored) & frozenset(identity_columns),
        bigint_references_from_ddl(table, generated_ddl),
    )
    return None if swap is None else (list(swap[0]), list(swap[1]))


# 1,024 entries, one per (table, stored script): only stored-script tables reach it (the
# screen, and anything reporting notes through effective_table_notes), and Aurora DSQL caps
# a database at 1,000 tables (core.assessor._MAX_TABLES_PER_DATABASE). More stored scripts
# than that only cost a recomputation (two convert_table calls each), never a wrong note.
@functools.lru_cache(maxsize=1024)
def _stored_strategy_notes(
    table_json: str,
    stored: str,
    source_type: SourceType,
    index_names: "tuple[tuple[str, str], ...]",
    bigint_columns: "frozenset[str]",
    generated_bigint_columns: "frozenset[str]",
) -> "Optional[tuple[tuple[ConversionWarning, ...], tuple[ConversionWarning, ...]]]":
    table = TableDef.model_validate_json(table_json)
    converter = SchemaConverter(source_type=source_type)
    names = dict(index_names) or None
    # The strategy the stored script ENCODES, read from its CREATE TABLE whatever its
    # layout or age (a script stored by an earlier version, or before an index rename,
    # renders differently today but keys the table the same way) -- by the one reader of
    # it (primary_key_strategy_from_ddl), so the notes and anything that names the
    # strategy agree. None: no strategy applies to the table, or the script declares its
    # generated key in a form none produces (a uuid, a DEFAULT): there is nothing to swap,
    # but for a table without a generated key whose columns follow an identity.
    strategy = primary_key_strategy_from_ddl(table, stored)
    default_strategy = default_primary_key_strategy(
        table, is_postgres=source_type is SourceType.POSTGRES
    )
    if strategy is None and not table.auto_increment_column:
        strategy = default_strategy
    if strategy is None:
        return None
    if strategy is PrimaryKeyStrategy.COMPOSITE_KEY:
        leading = composite_leading_from_ddl(table, stored)
        assert leading is not None  # what COMPOSITE_KEY was read from
        picked = build_composite_conversion(
            converter, table, leading, index_names=names, size_checked=False,
            bigint_columns=bigint_columns,
        )
        if is_composite_key_placeholder(picked.target_ddl):
            return None
    elif strategy is default_strategy:
        if bigint_columns == generated_bigint_columns:
            return None
        picked = converter.convert_table(
            table, index_names=names, bigint_columns=bigint_columns
        )
    else:
        build = (
            build_identity_conversion
            if strategy is PrimaryKeyStrategy.IDENTITY_WITH_CACHE
            else build_keep_conversion
        )
        picked = build(converter, table, index_names=names, bigint_columns=bigint_columns)
    default = converter.convert_table(
        table, index_names=names, bigint_columns=generated_bigint_columns
    )
    removed = tuple(w for w in default.warnings if w not in picked.warnings)
    added = tuple(w for w in picked.warnings if w not in default.warnings)
    if not removed and not added:
        return None
    return removed, added


class IdentityReferences:
    """Which foreign-key columns of a schema are created as bigint because the key they
    reference, directly or through another such column, is an identity under the stored
    scripts (``stored_ddl_of``; the conversion's default for a table without one)."""

    def __init__(
        self,
        tables: "Sequence[TableDef]",
        stored_ddl_of: "Callable[[str], Optional[str]]",
        *,
        source_type: SourceType,
    ) -> None:
        self._references = key_references(tables)
        self._stored_ddl_of = stored_ddl_of
        self._is_postgres = source_type is SourceType.POSTGRES
        # Only a referenced key can change another column's type.
        self._keys = [
            table
            for table in tables
            if (table.name, table.auto_increment_column) in self._references
        ]

    def following(
        self, chosen: "Optional[Mapping[str, bool]]" = None
    ) -> "dict[str, frozenset[str]]":
        """``{table: columns}`` now, with the keys in ``chosen`` taken as an identity or
        not whatever is stored for them."""
        identities = []
        for table in self._keys:
            is_identity = (chosen or {}).get(table.name)
            if is_identity is None:
                stored = self._stored_ddl_of(table.name)
                is_identity = (
                    _declares_identity(table.auto_increment_column or "", stored)
                    if stored is not None
                    else default_primary_key_strategy(table, is_postgres=self._is_postgres)
                    is PrimaryKeyStrategy.IDENTITY_WITH_CACHE
                )
            if is_identity:
                identities.append(table)
        return columns_following_identity(self._references, identities)

    def generated(self) -> "dict[str, frozenset[str]]":
        """``{table: columns}`` of the conversion with nothing stored."""
        return columns_following_identity(
            self._references, default_identity_tables(self._keys, is_postgres=self._is_postgres)
        )

    def of_key(self, table: TableDef) -> "list[tuple[str, str]]":
        """The ``(table, column)`` pairs that follow ``table``'s own key."""
        return [
            (name, column)
            for name, columns in sorted(
                columns_following_identity(self._references, [table]).items()
            )
            for column in sorted(columns)
        ]


@functools.lru_cache(maxsize=4096)
def _declares_identity(column: str, stored: str) -> bool:
    """:func:`identity_from_ddl`, cached: every render reads each stored script."""
    return identity_from_ddl(
        TableDef(
            name="t", columns=[ColumnDef(name=column, mysql_type="bigint")],
            primary_key=[column], auto_increment_column=column,
        ),
        stored,
    )


# Object-leaf node id prefixes (a tick on one maps back to a source object).
_OBJECT_NODE_PREFIXES = (TABLE_PREFIX, VIEW_PREFIX, TRIGGER_PREFIX, ROUTINE_PREFIX)


def selected_object_names(node_ids: Sequence[str]) -> set[str]:
    """Return the source object names referenced by the ticked ``node_ids``.

    Strips the leaf-node prefixes (table/view/trigger/routine) so the result is
    the set of (possibly qualified) object names the user selected; schema and
    category ticks are ignored. Used to scope AI assistance to exactly the
    objects the user generated DDL for, instead of every flagged object.
    """
    names: set[str] = set()
    for node_id in node_ids:
        for prefix in _OBJECT_NODE_PREFIXES:
            if node_id.startswith(prefix):
                names.add(node_id[len(prefix):])
                break
    return names


# Tree node id prefix for target-side (browse-only) objects.
TARGET_PREFIX = "tgt:"


def build_target_object_tree(target: Optional[TargetInventory]) -> list[dict]:
    """Assemble the target DSQL object tree for ``ui.tree`` (browse-only).

    Mirrors the target catalog discovered in Step 1 (Evaluation): each schema
    groups its Tables and Views. Returns an empty list when no target inventory
    is available (target not introspected), so the screen can show a hint.
    """
    if target is None:
        return []
    schema_nodes: list[dict] = []
    for schema in target.schemas:
        table_nodes = [
            _node(f"{TARGET_PREFIX}table:{schema.name}.{table.name}", table.name)
            for table in schema.tables
        ]
        view_nodes = [
            _node(f"{TARGET_PREFIX}view:{schema.name}.{view.name}", view.name)
            for view in schema.views
        ]
        categories = [
            _node(
                f"{TARGET_PREFIX}cat:tables:{schema.name}",
                f"Tables ({len(table_nodes)})",
                table_nodes,
            ),
            _node(
                f"{TARGET_PREFIX}cat:views:{schema.name}",
                f"Views ({len(view_nodes)})",
                view_nodes,
            ),
        ]
        schema_nodes.append(
            _node(f"{TARGET_PREFIX}schema:{schema.name}", f"Schema: {schema.name}", categories)
        )
    return schema_nodes


# ---------------------------------------------------------------------------
# DDL preview pairing (source DDL vs converted target DDL)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DdlPreview:
    """A side-by-side source/target DDL pair for one object (Requirement 10.2).

    ``exists_on_target`` is ``None`` when target introspection is unavailable, so
    the screen can distinguish "known to exist" from "existence unknown".
    """

    object_name: str
    source_ddl: str
    target_ddl: str
    warnings: tuple[ConversionWarning, ...] = ()
    exists_on_target: Optional[bool] = None
    # What another kind of object holding this name on the target is ("a view", "an index
    # on s.t"): neither apply mode can create the object until it is dropped.
    held_on_target: Optional[str] = None
    # What to do about it (the order Schema Apply gives; an earlier version's index copy
    # goes only after its table is applied).
    held_advice: Optional[str] = None
    # A view's lower-case copy an earlier version left on the target (SKIP creates the
    # quoted view beside it; REPLACE drops it).
    old_copy_on_target: Optional[str] = None


def _quote_mysql(name: str) -> str:
    """Backtick-quote a MySQL identifier for display (doubling any backtick): the MySQL
    source dialect's ``quote_identifier``."""
    return dialect_for(SourceType.MYSQL).quote_identifier(name)


def _quote_mysql_table(name: str) -> str:
    """Quote a (possibly ``schema.table``) MySQL name per part for display -- one backtick
    pair around both names a table literally called ``schema.table``: the MySQL source
    dialect's ``quote_table``."""
    return dialect_for(SourceType.MYSQL).quote_table(name)


# The one expression default MySQL writes WITHOUT parentheses in SHOW CREATE TABLE (and
# the only one MySQL 5.7 accepts): CURRENT_TIMESTAMP[(fsp)] -- information_schema reports
# NOW()/LOCALTIME/... as this spelling too. Only consulted AFTER default_is_expression.
_BARE_EXPRESSION_DEFAULT_RE = re.compile(r"current_timestamp(\(\d*\))?", re.IGNORECASE)
# information_schema reports a BIT default as ``b'101'`` and a BINARY/VARBINARY one as
# ``0x..`` hex; SHOW CREATE TABLE writes them bare (a quoted ``'b''1'''`` is a 4-byte string
# MySQL rejects for BIT(1)). Keyed on the column's type, never on the value alone.
_BARE_LITERAL_DEFAULT_BASES = frozenset({"bit", "binary", "varbinary"})
_TEMPORAL_FSP_RE = re.compile(r"(?:datetime|timestamp)\s*\((\d+)\)", re.IGNORECASE)
_MAYBE_CUT_BINARY_NOTE = (
    " /* information_schema stops a binary default at its first 0x00 byte and SHOW CREATE "
    "TABLE could not be read -- this may be cut short */"
)
_TRUNCATED_BINARY_NOTE = (
    " /* information_schema stops a binary default at its first 0x00 byte, and this "
    "one starts with it -- check SHOW CREATE TABLE */"
)


def _render_source_default(column: ColumnDef) -> str:
    """Render a column's DEFAULT the way MySQL itself writes it.

    ``information_schema.COLUMN_DEFAULT`` stores the value UNQUOTED, so emitting it raw
    produced ``DEFAULT pending`` where MySQL's own ``SHOW CREATE TABLE`` says
    ``DEFAULT 'pending'``. That made the reconstruction invalid SQL -- and this pane has a
    "Copy Source DDL" button, so what it hands over could not be run: MySQL reads a bare
    ``pending`` as a column reference. Present since the initial release.

    ``default_is_expression`` is the same signal the converter keys on
    (``_column_default_sql``): it comes from ``EXTRA``'s ``DEFAULT_GENERATED`` flag, which
    is the only thing that can tell the literal string ``'CURRENT_TIMESTAMP'`` from the
    function call ``CURRENT_TIMESTAMP``. Guessing from the value's shape cannot, which is
    why the flag exists -- so an expression is emitted verbatim and everything else is
    quoted as a string literal.

    Numeric and boolean-ish literals are quoted too, deliberately: MySQL accepts
    ``DEFAULT '0'`` for an int column and prints defaults quoted in SHOW CREATE TABLE, so
    quoting is faithful (this is display text, never executed against the target -- the
    converter owns the target's typed default). COLUMN_DEFAULT holds a literal's real
    value, so it is escaped as SHOW CREATE TABLE writes it (backslashes doubled, ``''``
    for a quote). The one per-type branch: a BIT / BINARY / VARBINARY default is a bit or
    hex literal and stays bare. That branch assumes the MySQL 8 information_schema
    (binary defaults hex-encoded); MySQL 5.7 reports them as raw bytes, so a 5.7
    VARBINARY default that happens to read like ``0x1F`` is shown as hex -- the
    converter makes the same reading, so display and conversion agree.

    A MySQL 8 expression default arrives from ``COLUMN_DEFAULT`` UNWRAPPED and with one
    extra ``String::print`` escape layer (``_utf8mb4\\'none\\'``, ``uuid()``). SHOW CREATE
    TABLE writes ``DEFAULT (_utf8mb4'none')`` / ``DEFAULT (uuid())`` -- the parentheses are
    required syntax -- so that layer is undone (the converter's own decoder) and the
    expression wrapped. Text that is not print-escaped (a bare quote) is kept verbatim.
    information_schema garbles a non-ASCII expression (``'café'`` reads ``cafÃ©``; the
    converter refuses such a value), so one is flagged rather than passed off as exact.
    """
    raw = column.default or ""
    if column.default_is_expression:
        if _BARE_EXPRESSION_DEFAULT_RE.fullmatch(raw):
            return raw
        expression = _mysql_print_unescape(raw) or raw
        rendered = f"({expression})"
        if not expression.isascii():
            rendered += (
                " /* non-ASCII default: information_schema may report it garbled -- "
                "check SHOW CREATE TABLE */"
            )
        return rendered
    base = _mysql_source_base(column.mysql_type)
    if base in ("binary", "varbinary"):
        # information_schema stops a binary default at its FIRST 0x00 byte (BINARY(16)
        # DEFAULT '' reads "0x"; BINARY(4) 'ab' reads "0x6162" though MySQL stores
        # 'ab\0\0'); the introspector restores the full value from SHOW CREATE TABLE and
        # writes it as x'..' (shown bare below). A 0x.. value that may still be cut is
        # mirrored from the converter (``_binary_default_sql``) and flagged: BINARY(n)
        # padded as MySQL pads it; a VARBINARY "0x" (a value starting with 0x00) cannot be
        # read, so it is shown as its known first byte.
        truncated = re.fullmatch(r"(?i)0x((?:[0-9a-f]{2})*)", raw)
        if truncated is not None:
            digits = truncated.group(1)
            width_match = re.search(r"\(\s*(\d+)\s*\)", column.mysql_type or "")
            width = int(width_match.group(1)) if width_match else 1
            if base == "varbinary" and not digits:
                return f"0x00{_TRUNCATED_BINARY_NOTE}"
            if base == "binary" and len(digits) < 2 * width:
                digits += "00" * (width - len(digits) // 2)
                return f"0x{digits}{_MAYBE_CUT_BINARY_NOTE}"
            if base == "varbinary":
                # Not restored (the introspector writes a restored value as x'..').
                return f"0x{digits}{_MAYBE_CUT_BINARY_NOTE}"
    if base in _BARE_LITERAL_DEFAULT_BASES and _BIT_HEX_LITERAL_RE.fullmatch(raw):
        return raw
    # SHOW CREATE TABLE's own escaping (append_unescaped): backslash first, then NUL /
    # LF / CR as \0 \n \r (a raw NUL makes the mysql client reject the statement).
    escaped = (
        raw.replace("\\", "\\\\").replace("\0", "\\0").replace("\n", "\\n")
        .replace("\r", "\\r").replace("'", "''")
    )
    return f"'{escaped}'"


def _quote_pg_ident(name: str) -> str:
    """Double-quote a PostgreSQL identifier for the display-only source renderer (doubling
    any double quote): the PostgreSQL source dialect's ``quote_identifier``."""
    return dialect_for(SourceType.POSTGRES).quote_identifier(name)


def _quote_pg_table(name: str) -> str:
    """Quote a (possibly ``schema.table``) PostgreSQL name per part for display -- split at
    the first '.' when both parts are non-empty: the PostgreSQL source dialect's
    ``quote_table``."""
    return dialect_for(SourceType.POSTGRES).quote_table(name)


def _pg_source_foreign_key_options(foreign_key: ForeignKeyDef) -> str:
    """A PostgreSQL foreign key's clauses after REFERENCES, as ``pg_get_constraintdef``
    prints them (MATCH FULL, ON UPDATE, ON DELETE, DEFERRABLE, INITIALLY DEFERRED, NOT
    ENFORCED; the defaults left out), for the source panel. The target's key keeps its
    MATCH FULL and DEFERRABLE / INITIALLY DEFERRED (G152) and an ON DELETE column list
    (G193), so the diff shows only what really changes. Display only."""
    parts = [" MATCH FULL"] if foreign_key.match_full else []
    for keyword, action in (("UPDATE", foreign_key.on_update), ("DELETE", foreign_key.on_delete)):
        # A PostgreSQL 15+ ``SET NULL (col, ...)`` keeps its column list as reflected: only
        # the action's words are keywords, a column name keeps its case.
        words, paren, column_list = str(action or "").partition("(")
        spelled = " ".join(words.upper().replace("_", " ").split())
        if spelled and spelled != "NO ACTION":
            parts.append(f" ON {keyword} {spelled}" + (f" ({column_list}" if paren else ""))
    if foreign_key.is_deferrable:
        parts.append(" DEFERRABLE")
    if foreign_key.initially_deferred:
        parts.append(" INITIALLY DEFERRED")
    if not foreign_key.enforced:
        parts.append(" NOT ENFORCED")
    return "".join(parts)


def _render_source_table_ddl_postgres(table: TableDef) -> str:
    """Reconstruct a readable PostgreSQL ``CREATE TABLE`` for ``table`` (display only).

    The PostgreSQL-source counterpart to the MySQL renderer below: identifiers are
    double-quoted, ``column.mysql_type`` already holds the EXACT PostgreSQL type, and
    DEFAULTs are emitted verbatim (a PG server default is valid PG). There is no
    ``AUTO_INCREMENT`` / ``ON UPDATE`` (MySQL-only), and secondary indexes are rendered
    as separate ``CREATE INDEX`` statements (PostgreSQL has no inline ``KEY``). Display
    only -- never executed (the applyable target DDL comes from the converter).
    """
    clauses: list[str] = []
    for column in table.columns:
        clause = f"  {_quote_pg_ident(column.name)} {column.mysql_type}"
        if not column.nullable:
            clause += " NOT NULL"
        elif column.not_null_not_valid:
            # PostgreSQL 18 (G167): read as nullable, since old rows may hold NULL.
            clause += " NOT NULL NOT VALID"
        if column.default is not None:
            clause += f" DEFAULT {column.default}"
        # The IDENTITY clause. Omitting it made this panel misrepresent the source on the
        # one column that matters most: an identity column has NO pg_attrdef default, so
        # the DEFAULT branch above cannot stand in for it, and `id integer GENERATED BY
        # DEFAULT AS IDENTITY PRIMARY KEY` rendered as plain `"id" integer NOT NULL` --
        # identical to the target, so the side-by-side diff showed NO change on the column
        # whose value generation does not survive. (The MySQL renderer has always emitted
        # AUTO_INCREMENT for exactly this reason.)
        if column.identity:
            spelling = column.identity_generation or "BY DEFAULT"
            clause += f" GENERATED {spelling} AS IDENTITY"
        if column.generated:
            # Show the EXPRESSION when introspection captured it. Printing only
            # "expression not captured" while Evaluation told the operator to read that
            # very expression from the source left them with no way to do either.
            expression = getattr(column, "generated_expression", None)
            clause += (
                f" GENERATED ALWAYS AS ({expression})"
                # The real kind, not a hardcoded STORED: on PG18 VIRTUAL is the DEFAULT
                # kind, and it is the one Aurora DSQL does NOT accept -- so mislabelling it
                # hides the single difference the side-by-side diff exists to show.
                + f" {column.generated_kind or 'STORED'}"
                if expression
                else "  /* GENERATED column - expression not captured */"
            )
        clauses.append(clause)
    # A WITHOUT OVERLAPS key and an EXCLUDE constraint (G151), and a DEFERRABLE key (G152),
    # are shown as the source defines them (pg_get_constraintdef): the clause is exactly what
    # the target loses. A key that is both has one definition, shown once.
    keys = [*table.temporal_keys, *table.deferrable_keys]
    defined_primary = next((key for key in keys if key.primary and key.definition), None)
    defined_unique: dict = {}
    for key in keys:
        if not key.primary and key.index and key.definition:
            defined_unique.setdefault(key.index, key)
    if defined_primary is not None:
        clauses.append(
            f"  CONSTRAINT {_quote_pg_ident(defined_primary.name)} "
            f"{defined_primary.definition}"
        )
    elif table.primary_key:
        pk_columns = ", ".join(_quote_pg_ident(name) for name in table.primary_key)
        clauses.append(f"  PRIMARY KEY ({pk_columns})")
    for key in defined_unique.values():
        clauses.append(f"  CONSTRAINT {_quote_pg_ident(key.name)} {key.definition}")
    for foreign_key in table.foreign_keys:
        names = [_quote_pg_ident(name) for name in foreign_key.columns]
        ref_names = [_quote_pg_ident(name) for name in foreign_key.referenced_columns]
        if foreign_key.period and names and ref_names:
            # A PostgreSQL 18 PERIOD key (G163): its last columns are the periods.
            names[-1], ref_names[-1] = f"PERIOD {names[-1]}", f"PERIOD {ref_names[-1]}"
        columns, ref_columns = ", ".join(names), ", ".join(ref_names)
        clauses.append(
            f"  CONSTRAINT {_quote_pg_ident(foreign_key.name)} FOREIGN KEY ({columns}) "
            f"REFERENCES {_quote_pg_table(foreign_key.referenced_table)} ({ref_columns})"
            + _pg_source_foreign_key_options(foreign_key)
        )
    for constraint in table.exclusion_constraints:
        clauses.append(
            f"  CONSTRAINT {_quote_pg_ident(constraint.name)} "
            + (constraint.definition or "EXCLUDE (...) /* definition not captured */")
        )
    body = ",\n".join(clauses)
    rendered = f"CREATE TABLE {_quote_pg_table(table.name)} (\n{body}\n)"
    for index in table.indexes:
        if index.name in defined_unique:
            continue  # the UNIQUE ... WITHOUT OVERLAPS / DEFERRABLE clause above
        unique = "UNIQUE " if index.unique else ""
        columns = ", ".join(_quote_pg_ident(name) for name in index.columns)
        method = (index.method or "").strip()
        # The access method and predicate as the source has them: without them a partial
        # UNIQUE read as a full one beside its carried predicate on the target side.
        using = f" USING {method}" if method and method.lower() != "btree" else ""
        nulls = " NULLS NOT DISTINCT" if index.unique and index.nulls_not_distinct else ""
        where = f" WHERE {index.where.strip()}" if (index.where or "").strip() else ""
        rendered += (
            f";\nCREATE {unique}INDEX {_quote_pg_ident(index.name)} "
            f"ON {_quote_pg_table(table.name)}{using} ({columns}){nulls}{where}"
        )
    if table.partitioned:
        rendered += "\n/* PARTITION BY ... - partitioned source table; clause not captured */"
    return rendered


def render_source_table_ddl(
    table: TableDef, *, source_type: SourceType = SourceType.MYSQL
) -> str:
    """Reconstruct a readable ``CREATE TABLE`` for ``table`` (display only).

    Dispatches on the SOURCE engine: a PostgreSQL source is rendered with
    double-quoted identifiers and its exact PG types (no MySQL backticks / ``KEY`` /
    ``AUTO_INCREMENT``); a MySQL source keeps the ``SHOW CREATE TABLE``-style rendering
    below.

    This mirrors a ``SHOW CREATE TABLE`` view (columns, primary key, secondary
    indexes, and foreign keys) so the source side of the diff shows exactly what
    DSQL conversion changes (e.g. async indexes, foreign keys applied after load). It is
    rendered text only and is never executed.

    ``AUTO_INCREMENT`` and ``ON UPDATE CURRENT_TIMESTAMP`` are included because both are
    behaviour the target CANNOT reproduce, and the whole point of showing the two DDLs
    side by side is to make what changes visible. Omitting them made the diff claim
    nothing was lost, while Evaluation had already flagged both (its ``AUTO_INCREMENT``
    recommendation and ``ON_UPDATE_TIMESTAMP`` MANUAL rule) -- so an operator who came
    here to see the consequence of that finding could not locate it. Both need
    application changes: inserts must supply the key value, and ``updated_at`` must be
    written explicitly (or by a BEFORE UPDATE trigger created after the load) since DSQL
    has no ON UPDATE clause.

    NOTE: this renderer is DISPLAY-ONLY and deliberately separate from
    ``converter._build_source_ddl``, whose output is *parsed* to produce the target. The
    clauses added here must never be added there: sqlglot transpiles MySQL
    ``AUTO_INCREMENT`` into ``GENERATED BY DEFAULT AS IDENTITY``, so emitting it on the
    conversion path would silently turn every default (``KEEP_INTEGER``) conversion into
    an identity column -- and an ``INT`` one, which Aurora DSQL rejects outright
    (identity must be BIGINT, and CACHE must be stated). That is why the two functions
    stay apart.
    """
    if source_type is SourceType.POSTGRES:
        return _render_source_table_ddl_postgres(table)
    clauses: list[str] = []
    for column in table.columns:
        clause = f"  {_quote_mysql(column.name)} {column.mysql_type}"
        # COLLATE is shown because a case-INSENSITIVE collation is a behaviour change the
        # target cannot reproduce (DSQL/PostgreSQL compares case-sensitively), and the
        # assessor already reports it via its CI_COLLATION rule. Without it the diff hid
        # the one detail that silently changes query results after cut-over.
        if column.collation:
            clause += f" COLLATE {column.collation}"
        # A generated column shows MySQL's own expression (GENERATION_EXPRESSION) and its
        # kind, right after the type as MySQL's grammar has it (NOT NULL follows); an
        # inventory read before that was captured only says so -- emitting invented
        # syntax would make the source DDL lie.
        if column.generated:
            expression = getattr(column, "mysql_generated_expression", None)
            clause += (
                f" GENERATED ALWAYS AS ({expression}) {column.generated_kind or 'STORED'}"
                + (
                    " /* non-ASCII expression: information_schema may report it garbled "
                    "-- check SHOW CREATE TABLE */"
                    if not expression.isascii()
                    else ""
                )
                if expression
                else "  /* GENERATED column - expression not captured */"
            )
        if not column.nullable:
            clause += " NOT NULL"
        if column.default is not None:
            clause += f" DEFAULT {_render_source_default(column)}"
        # MySQL's own SHOW CREATE TABLE order: DEFAULT then ON UPDATE, then the
        # AUTO_INCREMENT marker -- so the reconstruction reads like the real thing.
        if column.auto_update_timestamp:
            # MySQL requires the column's own fractional-seconds precision here
            # (``datetime(6) ... ON UPDATE CURRENT_TIMESTAMP(6)``); only the flag is kept.
            fsp = _TEMPORAL_FSP_RE.match(column.mysql_type or "")
            clause += " ON UPDATE CURRENT_TIMESTAMP" + (
                f"({fsp.group(1)})" if fsp and fsp.group(1) != "0" else ""
            )
        if table.auto_increment_column and column.name == table.auto_increment_column:
            clause += " AUTO_INCREMENT"
        clauses.append(clause)

    if table.primary_key:
        pk_columns = ", ".join(_quote_mysql(name) for name in table.primary_key)
        clauses.append(f"  PRIMARY KEY ({pk_columns})")

    for index in table.indexes:
        unique = "UNIQUE " if index.unique else ""
        columns = ", ".join(_quote_mysql(name) for name in index.columns)
        # FULLTEXT / SPATIAL are index KINDS Aurora DSQL has no equivalent for, so an index
        # rendered as a plain KEY understated what conversion drops. BTREE is MySQL's
        # default and adds nothing, so it is left off to keep the diff readable.
        kind = (index.index_type or "").strip().upper()
        prefix = f"{kind} " if kind in ("FULLTEXT", "SPATIAL") else unique
        clauses.append(f"  {prefix}KEY {_quote_mysql(index.name)} ({columns})")

    for foreign_key in table.foreign_keys:
        columns = ", ".join(_quote_mysql(name) for name in foreign_key.columns)
        ref_columns = ", ".join(
            _quote_mysql(name) for name in foreign_key.referenced_columns
        )
        clauses.append(
            f"  CONSTRAINT {_quote_mysql(foreign_key.name)} FOREIGN KEY ({columns}) "
            f"REFERENCES {_quote_mysql_table(foreign_key.referenced_table)} ({ref_columns})"
        )

    body = ",\n".join(clauses)
    rendered = f"CREATE TABLE {_quote_mysql_table(table.name)} (\n{body}\n)"
    # Native partitioning is table-level and, like a generated column, only the BOOLEAN is
    # captured -- the ``PARTITION BY`` clause itself is not. So it is noted rather than
    # reconstructed: DSQL has no user-visible partitioning (it partitions internally by
    # primary key), which the assessor reports via PARTITIONED_TABLE, and a diff that
    # showed no partitioning at all made a partitioned source look identical to a plain one.
    if table.partitioned:
        rendered += "\n/* PARTITION BY ... - partitioned source table; clause not captured */"
    return rendered


def render_target_ddl(conversion: TableConversion) -> str:
    """Join a table conversion's statements into one displayable target script.

    Any ``CREATE SCHEMA IF NOT EXISTS`` is shown first, then the ``CREATE
    TABLE``, then each ``CREATE INDEX ASYNC``, then each foreign-key
    ``ALTER TABLE ... ADD CONSTRAINT`` (applied after the data load / at cut over,
    not inside CREATE TABLE), each terminated with ``;`` and separated by a blank
    line so the single-DDL units are visually distinct.
    """
    statements = [
        *conversion.schema_ddls,
        conversion.target_ddl,
        *conversion.index_ddls,
        *conversion.foreign_key_ddls,
    ]
    return "\n\n".join(f"{statement.rstrip().rstrip(';')};" for statement in statements)


def build_table_preview(
    table: TableDef,
    conversion: TableConversion,
    *,
    exists_on_target: Optional[bool] = None,
    source_type: SourceType = SourceType.MYSQL,
) -> DdlPreview:
    """Build the source/target DDL preview for a converted table (Req 10.2)."""
    return DdlPreview(
        object_name=table.name,
        source_ddl=render_source_table_ddl(table, source_type=source_type),
        target_ddl=render_target_ddl(conversion),
        warnings=tuple(conversion.warnings),
        exists_on_target=exists_on_target,
    )


def render_source_view_ddl(
    view: ViewDef, *, source_type: SourceType = SourceType.MYSQL
) -> str:
    """Render a readable ``CREATE VIEW`` for the source side of the diff.

    Dispatches on the SOURCE engine so the pane's content matches its "Source —
    PostgreSQL"/"MySQL" label and highlight. A PostgreSQL view shows its TRUE source
    text: ``pg_get_viewdef`` output is already PostgreSQL and already laid out, so it is
    never re-rendered -- a sqlglot round trip changed it (a ``::text`` cast moved onto a
    whole jsonb ``->``, ``POSITION`` arguments swapped), and since the target used to be
    the same round trip, the diff showed identical mangled SQL on both sides. It is the
    converter's own verbatim ``CREATE VIEW`` (:func:`pg_view_ddl`), so the two panes
    differ only where the conversion rewrites the view (a cast to an enum it turns into
    text, a ``FOR SHARE`` or ``FOR NO KEY UPDATE`` it writes ``FOR UPDATE``): nothing is
    translated for a PostgreSQL view. A definition that already carries a ``CREATE``
    header is shown exactly as captured.

    MySQL's ``SHOW CREATE VIEW`` returns the whole definition on ONE line, prefixed
    with server metadata (``ALGORITHM=``, ``DEFINER=``, ``SQL SECURITY``). Shown raw it
    was an unreadable wall of text -- and unusable in the side-by-side diff, where the
    target side is pretty-printed, so a one-line source could never align with it.

    So the definition is re-rendered with sqlglot in MySQL dialect (``pretty=True``).
    The ``ALGORITHM``/``DEFINER``/``SQL SECURITY DEFINER`` prefix is stripped FIRST: it is
    server bookkeeping with no bearing on the conversion, and sqlglot mangles the
    ``DEFINER=`user`@`host`` backticks into double quotes when it round-trips them,
    which would show the user invalid MySQL. ``SQL SECURITY INVOKER`` stays, and so does a
    trailing ``WITH ... CHECK OPTION`` (which sqlglot cannot read, so it is put back after
    the formatted body): the conversion carries both, as Aurora DSQL view options. The
    original text is returned unchanged when it cannot be parsed: an unparseable
    definition is exactly the case where the user needs to see the source verbatim.
    """
    body = (view.definition or "").strip()
    if not body:
        return f"-- View definition unavailable for {view.name}."
    if source_type is SourceType.POSTGRES:
        if body.upper().startswith("CREATE"):
            return body
        return pg_view_ddl(view.name, body, options=view.options) or body
    try:
        import sqlglot

        # Drop the server metadata between CREATE and VIEW (ALGORITHM=..., DEFINER=...,
        # SQL SECURITY DEFINER) so what is shown is the view itself.
        stripped = re.sub(
            r"^CREATE\s+(?:ALGORITHM\s*=\s*\S+\s+|DEFINER\s*=\s*\S+\s+"
            r"|SQL\s+SECURITY\s+(\w+)\s+)+VIEW\b",
            lambda match: (
                "CREATE SQL SECURITY INVOKER VIEW"
                if (match.group(1) or "").upper() == "INVOKER"
                else "CREATE VIEW"
            ),
            body,
            count=1,
            flags=re.IGNORECASE,
        )
        # A definition that is only a SELECT body (some servers/introspection paths
        # return it without the CREATE prefix) must keep its CREATE VIEW header, or
        # the pretty-printed source would silently lose the object's identity.
        if not stripped.upper().startswith("CREATE"):
            stripped = f"CREATE VIEW {view.name} AS {stripped}"
        from dsql_migrator.core.converter import (
            _MYSQL_CHECK_OPTION_RE,
            MYSQL_EXPRESSION_DIALECT,
        )

        check = _MYSQL_CHECK_OPTION_RE.search(stripped)
        if check is not None:
            stripped = stripped[: check.start()]

        # Read and written back as the conversion reads MySQL: VAR_SAMP stays VAR_SAMP (not
        # VARIANCE, MySQL's population one), a CHAR(n) cast keeps its n, and a DATE_FORMAT
        # its format -- so the source pane, Copy and the AI chat show what MySQL computes.
        parsed = sqlglot.parse_one(stripped, read=MYSQL_EXPRESSION_DIALECT)
        if parsed is not None:
            pretty = parsed.sql(dialect=MYSQL_EXPRESSION_DIALECT, pretty=True).strip()
            if pretty:
                if check is not None:
                    pretty += "\n" + check.group(0).strip().rstrip(";").rstrip()
                return pretty
    except Exception:  # noqa: BLE001 - unparseable: show the source verbatim
        logger.debug("View %s could not be pretty-printed; showing raw", view.name)
    if body.upper().startswith("CREATE"):
        return body
    return f"CREATE VIEW {view.name} AS\n{body}"


def build_view_preview(
    view: ViewDef,
    conversion: Optional["ViewConversion"] = None,
    *,
    exists_on_target: Optional[bool] = None,
    source_type: SourceType = SourceType.MYSQL,
) -> DdlPreview:
    """Build the source/target DDL preview for a view (Req 10.2).

    When the view was auto-converted (``conversion`` present), the target side is
    its converted PostgreSQL ``CREATE VIEW`` (editable + applyable like a table).
    Without a conversion (or one that could not be auto-converted) the target is
    the not-auto-converted note for manual reimplementation.
    """
    if conversion is not None and (
        conversion.auto_converted or is_name_collision_placeholder(conversion.target_ddl)
    ):
        # A view sharing a stored name with a table or view keeps its placeholder: its
        # remedy is a source rename, not the "reimplement manually" note.
        target_ddl = conversion.target_ddl
    else:
        target_ddl = _NOT_AUTO_CONVERTED
    return DdlPreview(
        object_name=view.name,
        source_ddl=render_source_view_ddl(view, source_type=source_type),
        target_ddl=target_ddl,
        warnings=tuple(conversion.warnings) if conversion is not None else (),
        exists_on_target=exists_on_target,
    )


def preview_for_selection(
    node_id: Optional[str],
    inventory: SourceInventory,
    result: SchemaConversionResult,
    *,
    existence_checker: Optional[TargetExistenceChecker] = None,
    source_type: SourceType = SourceType.MYSQL,
) -> Optional[DdlPreview]:
    """Return the DDL preview for the selected tree ``node_id``, if any.

    Returns ``None`` for a category/schema node or an unknown selection. Tables
    are paired with their converted DDL; views show their definition with a
    not-auto-converted target note. Triggers/routines have no DDL preview (the tool
    does not migrate them; the conversion's notes say how to re-create each one).
    """
    if not node_id:
        return None

    if node_id.startswith(TABLE_PREFIX):
        name = node_id[len(TABLE_PREFIX):]
        table = _find_table(inventory, name)
        conversion = _find_conversion(result, name)
        if table is None or conversion is None:
            return None
        exists = _check_exists(existence_checker, name)
        return _with_held(
            build_table_preview(
                table, conversion, exists_on_target=exists, source_type=source_type
            ),
            existence_checker,
        )

    if node_id.startswith(VIEW_PREFIX):
        name = node_id[len(VIEW_PREFIX):]
        view = next((v for v in inventory.views if v.name == name), None)
        if view is None:
            return None
        conversion = _find_view_conversion(result, name)
        exists = _check_exists(existence_checker, name)
        return replace(
            _with_held(
                build_view_preview(
                    view, conversion, exists_on_target=exists, source_type=source_type
                ),
                existence_checker,
            ),
            old_copy_on_target=_check_old_copy(existence_checker, name),
        )

    return None


def _check_exists(
    existence_checker: Optional[TargetExistenceChecker], name: str
) -> Optional[bool]:
    """Return target existence for ``name`` or ``None`` when unavailable."""
    if existence_checker is None:
        return None
    return existence_checker.object_exists(name)


def _check_held(
    existence_checker: Optional[TargetExistenceChecker], name: str
) -> Optional[str]:
    """What another kind of object holding ``name`` is, if the checker can tell."""
    blocked_by = getattr(existence_checker, "blocked_by", None)
    return blocked_by(name) if callable(blocked_by) else None


def _with_held(
    preview: DdlPreview, existence_checker: Optional[TargetExistenceChecker]
) -> DdlPreview:
    """``preview`` with what holds its name on the target and what to do about it -- only
    when Schema Apply would create the object: a placeholder (a name-collision table, a
    view that is not converted) is never created, so freeing its name achieves nothing,
    or drops the table the operator built to replace a materialized view."""
    if not _is_applicable_target_ddl(preview.target_ddl):
        return preview
    held = _check_held(existence_checker, preview.object_name)
    if held is None:
        return preview
    advice = getattr(existence_checker, "held_advice", None)
    return replace(
        preview,
        held_on_target=held,
        held_advice=advice(preview.object_name) if callable(advice) else None,
    )


def _check_old_copy(
    existence_checker: Optional[TargetExistenceChecker], name: str
) -> Optional[str]:
    """A view's lower-case copy an earlier version left, if the checker can tell."""
    old_view_copy = getattr(existence_checker, "old_view_copy", None)
    return old_view_copy(name) if callable(old_view_copy) else None


def _find_table(inventory: SourceInventory, name: str) -> Optional[TableDef]:
    """Return the inventory table named ``name``, if present."""
    return next((table for table in inventory.tables if table.name == name), None)


def _find_conversion(
    result: SchemaConversionResult, name: str
) -> Optional[TableConversion]:
    """Return the table conversion named ``name``, if present."""
    return next((tc for tc in result.tables if tc.table == name), None)


def _find_view_conversion(
    result: SchemaConversionResult, name: str
) -> Optional["ViewConversion"]:
    """Return the view conversion named ``name``, if present."""
    return next((vc for vc in result.views if vc.view == name), None)


# ---------------------------------------------------------------------------
# Per-session schema-conversion state
# ---------------------------------------------------------------------------


@dataclass
class _ReportRequest:
    """One conversion report asked for (Export report: HTML / JSON) and not yet delivered:
    its format, what it is built from (the ``ConversionReportInputs`` copied at its click),
    the ongoing notification's text and the client its download goes to.

    ``after_download`` is set when a file was downloaded in that client after the click:
    a browser downloads one file per click without asking (Chrome then asks to allow
    "multiple files", or blocks them), so the report is offered in a dialog whose
    Download click saves it, never downloaded unasked."""

    fmt: str
    inputs: object
    message: str
    client: object
    after_download: bool = False


class SchemaConversionState:
    """Per-session inputs/outputs for the Schema Conversion screen.

    UI-thread fields (selection, apply mode, confirmation) are read
    and written only on the UI thread. ``apply_results``/``error`` are produced
    by a background apply worker and read by the UI poller, so they are guarded
    by a lock for the cross-thread handoff (mirroring the Evaluation screen).
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.selected_node_id: Optional[str] = None
        # Node ids currently ticked (checkboxes) in the source browser, and the
        # node ids committed for DDL generation by the "Generate DDL" button.
        # Generation is gated: previews render only for ``generated_node_ids``.
        self.ticked_node_ids: list[str] = []
        # Whether that selection is the user's: they ticked or unticked something, or it was
        # restored. Until then the screen selects everything when it opens; from then on an
        # empty selection is one they emptied, and it stays empty.
        self.selection_touched: bool = False
        self.generated_node_ids: Optional[list[str]] = None
        # Why the last Generate produced nothing, or None. A selection of SCHEMAS only
        # yields no table/view preview, and that used to be committed as the generated
        # scope anyway -- which locked the Generate button ("Reset all to generate a new
        # selection") after an attempt that had converted nothing, so the operator had to
        # reset to try again. A rejected Generate now leaves the scope untouched and
        # records the reason here for the screen to show.
        self.generate_error: Optional[str] = None
        # Which OBJECT-BROWSER tree nodes are expanded. The tree is rebuilt on every
        # render (Generate DDL, an apply), and NiceGUI's tree keeps
        # its open/closed state client-side -- so without restoring it the whole tree
        # snapped shut the moment the user pressed "Generate DDL for selected", hiding
        # the very tables they had just drilled into and ticked. Ticks were already
        # carried across; expansion was the missing half.
        self.expanded_node_ids: list[str] = []
        # Same, for the TARGET browser pane: it is what the operator compares against
        # while working, so a Generate/apply must not discard where they navigated to.
        self.target_expanded_node_ids: list[str] = []
        # Whether to PRESERVE source foreign keys (Aurora DSQL enforces them, so the
        # default is to re-create them after the data load / at cut over). Turning this
        # off strips FKs from the conversion and Full Load, leaving referential
        # integrity to the application. UI-only per-session choice.
        self.preserve_foreign_keys: bool = True
        # Per-object expansion open-state (qualified object name) so a re-render
        # after an inline apply preserves which Generated-DDL panels are open
        # instead of collapsing them all. Empty at first, so a long list is
        # scannable via each header's status summary before opening one.
        self.expanded_objects: set[str] = set()
        # The page each section (Tables, Views) of the Generated DDL list shows, and the text
        # that filters the list. UI-only; never persisted.
        self.list_pages: dict[str, int] = {}
        self.list_filter: str = ""
        # The object the next render of the list opens and shows, whatever its page (its
        # DDL just changed from elsewhere). One-shot; UI-thread only.
        self.object_to_show: Optional[str] = None
        self.apply_mode: ApplyMode = ApplyMode.SKIP_IF_EXISTS
        self.replace_confirmed: bool = False
        self.job_id: Optional[str] = None
        # The step's status, whether it was skipped, and the results before the last Apply all
        # or Retry failed: what a refused job (SchemaApplyRefusedError) leaves. Never persisted.
        self.before_apply: "Optional[tuple[StepStatus, bool, Optional[list[ObjectApplyResult]]]]" = None
        # The current screen's refresh callback, recorded by ``content`` on each
        # render so deferred handlers (the REPLACE confirm dialog, the bulk
        # runner shared with the sidebar) can re-render after they act, even
        # though they are created outside the active render. UI-thread only.
        self.refresh_view: Optional[Callable[[], None]] = None
        # Set when a bulk apply finishes having created at least one object, so
        # the screen auto-refreshes the target browser once to show the new
        # objects. One-shot: consumed (cleared) by ``content`` after scheduling
        # the refresh. UI-thread only.
        self.pending_target_refresh: bool = False
        # Per-object, user-edited target DDL keyed by object name. When present,
        # the edited script overrides the deterministic target DDL on apply, so
        # the user can apply the generated DDL as-is or after editing it.
        self.edited_target_ddls: dict[str, str] = {}
        self._apply_results: Optional[list[ObjectApplyResult]] = None
        self._error: Optional[str] = None
        # Live apply progress, written by the background apply worker and read by
        # the UI poller (so guarded by the same lock as the results handoff):
        # ``_apply_total`` is the object count of the running apply, ``_apply_done``
        # how many have finished, and ``_apply_current`` the object being applied.
        self._apply_total: int = 0
        self._apply_done: int = 0
        self._apply_current: Optional[str] = None
        # The conversion reports asked for and not yet delivered (Export report: HTML /
        # JSON), in click order: the first is being built and the next waits for it, so a
        # click on the other format during a build is kept, not lost. Read at render, so a
        # re-render draws a requested format's button busy and the other one usable. Start
        # over (reset_in_place re-runs __init__) gives a new list: a build running then
        # sees that and delivers nothing. UI-thread only; never persisted.
        self.report_requests: list[_ReportRequest] = []
        # The drawn Export report buttons' in-place update (the latest render's: see
        # _render_report_export's ``on_drawn``), with which a delivery redraws them from
        # report_requests instead of re-rendering the screen. A re-render replaces the
        # buttons, and NiceGUI drops a click on a replaced button that is still on its way
        # (its element is gone): a click on the other format just after a delivery was
        # lost. None until the row is drawn. UI-thread only; never persisted.
        self.report_buttons_view: Optional[Callable[..., bool]] = None
        # How many objects' "Apply to target" are running (each expansion has its own
        # button). The step is not IN_PROGRESS then (only Apply all sets that), so the
        # report buttons read this too: a report taken meanwhile would miss the object's
        # result and record the Replace that path sets for the apply as the current setting.
        # UI-thread only; never persisted.
        self.object_applies_in_progress: int = 0
        # The conversion every screen of this session reads. Start over re-runs __init__,
        # which drops it.
        self.conversion_memo = ConversionMemo()

    @property
    def report_formats(self) -> tuple[str, ...]:
        """The formats of :attr:`report_requests`, the one being built first."""
        return tuple(request.fmt for request in self.report_requests)

    @property
    def report_building(self) -> bool:
        """Whether a conversion report is being built (or waits for one that is)."""
        return bool(self.report_requests)

    def set_edited_target_ddl(self, object_name: str, ddl: str) -> None:
        """Record the user-edited target DDL for ``object_name``.

        A blank/whitespace-only edit clears the override (treated as "apply the
        generated DDL as-is") so the user can revert by emptying the field -- and so does
        the comment a refused composite key yields, which is no DDL to apply. A column changed
        from bytea to uuid has its DEFAULT written as one (:func:`with_uuid_defaults`).
        """
        ddl = with_uuid_defaults(without_composite_placeholder(ddl))
        if ddl.strip():
            self.edited_target_ddls[object_name] = ddl
        else:
            self.edited_target_ddls.pop(object_name, None)

    def get_edited_target_ddl(self, object_name: str) -> Optional[str]:
        """Return the user-edited target DDL for ``object_name``, if any."""
        return self.edited_target_ddls.get(object_name)

    def clear_edited_target_ddl(self, object_name: str) -> None:
        """Discard the edit for ``object_name`` (revert to generated DDL)."""
        self.edited_target_ddls.pop(object_name, None)

    def set_apply_results(self, results: list[ObjectApplyResult]) -> None:
        """Record a finished apply run's per-object results (clears any error)."""
        with self._lock:
            self._apply_results = list(results)
            self._error = None
            self._apply_current = None

    def start_apply(self, total: int) -> None:
        """Reset live progress for a new apply run of ``total`` objects.

        Called before the apply job is submitted so the UI poller can show
        ``done of total`` progress as objects finish.
        """
        with self._lock:
            self._apply_total = total
            self._apply_done = 0
            self._apply_current = None

    def begin_apply_object(self, object_name: str) -> None:
        """Mark ``object_name`` as the object currently being applied."""
        with self._lock:
            self._apply_current = object_name

    def record_apply_progress(self, result: ObjectApplyResult) -> None:
        """Upsert one finished object's result and advance the progress counter.

        Lets the apply results table fill in live while the run is still in progress,
        instead of appearing only at the end. The newest result is the last one.
        """
        with self._lock:
            by_name: dict[str, ObjectApplyResult] = {
                item.object_name: item for item in (self._apply_results or [])
            }
            by_name.pop(result.object_name, None)
            by_name[result.object_name] = result
            self._apply_results = list(by_name.values())
            self._apply_done += 1
            self._apply_current = None
            self._error = None

    @property
    def apply_total(self) -> int:
        """Total object count of the current/last apply run (0 if none)."""
        with self._lock:
            return self._apply_total

    @property
    def apply_done(self) -> int:
        """Number of objects finished in the current/last apply run."""
        with self._lock:
            return self._apply_done

    @property
    def apply_current(self) -> Optional[str]:
        """Name of the object currently being applied, if any."""
        with self._lock:
            return self._apply_current

    def set_error(self, message: str) -> None:
        """Record a failure message for display."""
        with self._lock:
            self._error = message

    @property
    def apply_results(self) -> Optional[list[ObjectApplyResult]]:
        """Return the last apply run's results, if any."""
        with self._lock:
            return None if self._apply_results is None else list(self._apply_results)

    def get_apply_result(self, object_name: str) -> Optional[ObjectApplyResult]:
        """Return the apply result for a specific object, or ``None``."""
        with self._lock:
            if self._apply_results is None:
                return None
            for item in self._apply_results:
                if item.object_name == object_name:
                    return item
            return None

    def merge_apply_results(self, results: list[ObjectApplyResult]) -> None:
        """Upsert per-object apply results without discarding the others.

        Used by the inline per-object Apply so applying one object updates only
        that object's result and keeps any results from earlier applies.
        """
        with self._lock:
            by_name: dict[str, ObjectApplyResult] = {
                item.object_name: item for item in (self._apply_results or [])
            }
            for item in results:
                by_name[item.object_name] = item
            self._apply_results = list(by_name.values())
            self._error = None

    @property
    def error(self) -> Optional[str]:
        """Return the last failure message, if any."""
        with self._lock:
            return self._error

    def clear_outputs(self) -> None:
        """Discard the previous apply results/error before a (re-)run."""
        with self._lock:
            self._apply_results = None
            self._error = None
            self._apply_total = 0
            self._apply_done = 0
            self._apply_current = None

    @property
    def chosen_node_ids(self) -> Optional[list[str]]:
        """The ticked objects when the user chose them: they changed the selection or
        generated DDL for it. ``None`` while it is the one the screen made by itself, which is
        not saved and decides nothing in a later step: it is made again from the source as it
        is then."""
        if self.selection_touched or self.generated_node_ids is not None:
            return list(self.ticked_node_ids)
        return None

    def reset_generation(self) -> None:
        """Discard a prior generation/apply so the next run starts fresh.

        Clears the committed generation scope (and a rejected Generate's
        message), the per-object edits (a DDL adopted from AI DBA with "Use as
        target DDL" is one), the apply job, results and progress, and the REPLACE
        confirmation -- returning the screen to a ready-to-generate state (used by
        the Reset all button), so it removes all prior analysis rather than only
        hiding the generated DDL list. The AI DBA conversation is not touched.
        """
        self.generated_node_ids = None
        self.generate_error = None
        self.list_pages.clear()
        self.list_filter = ""
        self.edited_target_ddls.clear()
        self.replace_confirmed = False
        self.job_id = None
        self.clear_outputs()


@dataclass
class SchemaConversionStore:
    """Process-memory map of session id to :class:`SchemaConversionState`.

    Mirrors :class:`~dsql_migrator.ui.evaluation.EvaluationStore`: each UI session
    sees only its own state and nothing is persisted to disk.
    """

    _states: dict[str, SchemaConversionState] = field(default_factory=dict)

    def get_or_create(self, session_id: str) -> SchemaConversionState:
        """Return the state for ``session_id``, creating an empty one if needed."""
        state = self._states.get(session_id)
        if state is None:
            state = SchemaConversionState()
            self._states[session_id] = state
        return state

    def get(self, session_id: str) -> Optional[SchemaConversionState]:
        """Return the state for ``session_id``, or ``None`` if absent."""
        return self._states.get(session_id)

    def clear(self, session_id: Optional[str]) -> None:
        """Remove the state for ``session_id`` (no-op if absent)."""
        if session_id is None:
            return
        self._states.pop(session_id, None)

    def reset_in_place(self, session_id: Optional[str]) -> None:
        """Reset the state WITHOUT replacing the object (no-op if absent).

        The workflow screen captures this state object in its builder closures at
        build time, so popping + recreating would orphan the captured reference.
        Re-initialising the SAME instance keeps every closure on the live object.
        """
        if session_id is None:
            return
        state = self._states.get(session_id)
        if state is not None:
            state.__init__()  # type: ignore[misc]  # re-run init on the same object


# ---------------------------------------------------------------------------
# NiceGUI screen
# ---------------------------------------------------------------------------

# How often the screen polls the background apply job (seconds).
_POLL_INTERVAL_SECONDS = 0.5

# When a live CDC pipeline is streaming into the target, applying schema
# conversion is blocked (the sink is actively writing the target tables and
# Debezium does not propagate DDL, so a REPLACE would drop/corrupt what CDC is
# replicating). The message is single-sourced here so the persistent notice on
# the page and the on-Apply toast say the same thing and stay in sync.
CDC_APPLY_UNVERIFIED_HEADER = "CDC may still be streaming — this session hasn't checked"
CDC_APPLY_UNVERIFIED_BODY = (
    "This migration has CDC connectors recorded, but nothing has read their live state "
    "since the app restarted, so the tool cannot tell you whether the pipeline is still "
    "running on AWS. Applying conversion here -- especially with Replace, which drops and "
    "recreates tables -- would corrupt what a live sink is writing, and its rows would be "
    "dead-lettered with no replay. Open Data Migration -> CDC first to check (and stop it "
    "if it is live). If CDC was already torn down, this notice is stale and you can "
    "continue."
)

CDC_APPLY_BLOCK_HEADER = "CDC is streaming to the target — the schema is already applied"
CDC_APPLY_BLOCK_BODY = (
    "A CDC pipeline is replicating live changes into the target right now, so "
    "its tables already exist. Applying conversion here — especially with Replace, "
    "which drops and recreates tables — would corrupt or truncate what the sink "
    "is writing (DDL is not replicated). Nothing needs converting: use \"Skip "
    "conversion & continue\" below to proceed. To change the schema, stop CDC "
    "in Data Migration first, then return here to apply."
)


def log_apply_object(result: "ObjectApplyResult") -> None:
    """Log one object's apply outcome (CREATED/SKIPPED = ok, FAILED = error).

    Module-level, and shared: the bulk path recorded every object here while the
    per-object "Apply to target" button -- the likeliest route straight after editing a
    DDL, and the one that forces a destructive REPLACE for an edited object -- passed no
    result callback at all, so that apply left NO trace of which object was created or
    replaced. Same action name and status calibration either way, so a reader cannot tell
    (or need to care) which button was used.
    """
    if result.status is ObjectApplyStatus.FAILED:
        activity_status = ActivityStatus.FAILURE
    elif result.status is ObjectApplyStatus.SKIPPED:
        activity_status = ActivityStatus.INFO
    else:
        activity_status = ActivityStatus.SUCCESS
    detail = result.status.value
    if result.detail:
        detail = f"{detail}: {result.detail}"
    log_activity(
        ActivityCategory.SCHEMA_CONVERSION,
        "apply object",
        status=activity_status,
        target=result.object_name,
        detail=detail,
    )


def _cdc_apply_is_blocked(cdc_active_check: Optional[Callable[[], bool]]) -> bool:
    """Best-effort: True when a live CDC pipeline must block applying schema.

    Wraps the injected ``cdc_active_check`` probe so a status read can never
    break the UI: returns ``False`` when no probe is wired (tests / when the
    data-migration state is not connected) and ``False`` if the probe raises.
    Shared by the persistent page notice and the on-Apply toast so both agree.
    """
    if cdc_active_check is None:
        return False
    try:
        return bool(cdc_active_check())
    except Exception:  # noqa: BLE001 - a status probe must never break the page
        return False


def _replace_trigger_read_note(tables: "Sequence[str]", views: "Sequence[str]") -> str:
    """Shown (an ongoing notification) while Apply all / Retry failed in REPLACE mode reads
    the target's triggers on the ``tables`` and ``views`` it drops before its confirmation
    opens: that read can take a few seconds."""
    dropped = relations_text(bool(tables), bool(views))
    return (
        f"Checking the target for triggers on the {dropped} this replace drops; the "
        "confirmation opens next"
    )


def _replaced_trigger_definitions(
    triggers: "Optional[Mapping[str, Sequence[TargetTrigger]]]",
) -> str:
    """The ``CREATE TRIGGER`` of every trigger a REPLACE's ``DROP TABLE`` takes
    (``{table: (TargetTrigger, ...)}``, as read just before its dialog), one per line;
    ``""`` when there are none or they could not be read (None)."""
    if not triggers:
        return ""
    return definitions_text(trigger for listed in triggers.values() for trigger in listed)


def _render_trigger_definitions(ui, definitions: str) -> None:
    """``definitions`` (:func:`_replaced_trigger_definitions`) in a REPLACE dialog, in the
    Full Load dialog's SQL box; nothing when empty."""
    if not definitions:
        return
    # Function-local: the data_migration package's __init__ imports this module at its top.
    from dsql_migrator.ui.data_migration._full_load_ui import _TRIGGER_CODE_CLASSES

    render_code(ui, definitions, language="sql").classes(_TRIGGER_CODE_CLASSES)


def build_schema_conversion_screen(
    store: SessionStore,
    session_id: str,
    *,
    job_manager: JobManager,
    eval_store: EvaluationStore,
    conv_store: SchemaConversionStore,
    converter: Optional[SchemaConverter] = None,
    applier_factory: Optional[ApplierFactory] = None,
    existence_checker: Optional[TargetExistenceChecker] = None,
    on_continue_to_data_migration: Optional[Callable[[], None]] = None,
    cdc_active_check: Optional[Callable[[], bool]] = None,
    cdc_unverified_check: Optional[Callable[[], bool]] = None,
    # Called when a CONFIRMED REPLACE is about to recreate target TABLES. DSQL drops a
    # table's foreign keys with the table, so every "N foreign keys applied" verdict the
    # other steps hold becomes false at that moment -- and nothing else clears it, so the
    # Data Migration card kept rendering a green "referential integrity is in place on the
    # target" with its Apply button withdrawn, and the cut-over finish gate stayed
    # un-blocked. Injected because this screen owns no data-migration/validation state.
    # Given the tables' names: a validation from before no longer describes them either. May
    # return what takes that note back for the tables that were not dropped after all.
    on_target_tables_replaced: Optional[
        Callable[[Sequence[str]], Optional[Callable[[Sequence[str]], None]]]
    ] = None,
    open_ai_scope: Optional[Callable[..., object]] = None,
    ai_post_event: Optional[Callable[..., object]] = None,
    ai_tools: "Optional[Sequence[Mapping[str, object]]]" = None,
    ai_tool_execute: "Optional[Callable[[str, Mapping[str, object]], str]]" = None,
    # The session's Data Migration state, for the conversion report's column exclusions
    # (as of the export). Injected because this screen owns no data-migration state, and
    # called on the UI thread: the store's get_or_create is not lock-guarded. None leaves
    # the report's exclusions section out.
    data_migration_state: Optional[Callable[[], object]] = None,
    # Reads the target's triggers on the tables and views a REPLACE drops (``{table or view:
    # (TargetTrigger, ...)}``) just before its confirmation opens: DROP TABLE and DROP VIEW
    # take them and nothing re-creates them, so the dialog names them. Blocking (run off the
    # event loop); raises when the target cannot be read. None reads the session's target
    # (with no target, nothing). Injected by tests.
    target_trigger_reader: Optional[
        Callable[[Sequence[str]], "Mapping[str, Sequence[TargetTrigger]]"]
    ] = None,
) -> tuple[Callable[[Callable[[], None]], None], Callable[[], None]]:
    """Build the Schema Conversion screen, returning ``(content_builder, runner)``.

    ``content_builder`` renders the SCT-like screen (object tree, DDL diff,
    SKIP/REPLACE choice, and per-object apply results) and is
    given the workflow shell's refresh callback. ``runner`` is invoked by the
    step's Run/Re-run button to apply the converted DDL to the target.

    The source inventory is taken from the Step 1 (Evaluation) result so the
    source is not re-introspected (Property 1). ``applier_factory`` builds the
    target :class:`SchemaApplier`; when it (or the target connection) is
    unavailable the runner surfaces a clear status instead of breaking. AI help
    is the per-object AI DBA chat (``open_ai_scope``): a per-warning icon and,
    for a not-auto-converted object, a per-object icon open a conversion chat; for an
    object with an editable target its "Use as target DDL" reply footer merges a fix
    into that target -> Apply (no separate approve/reject suggestion surface). Both
    returns plug into :func:`~dsql_migrator.ui.workflow.build_workflow_sidebar`.

    The Generated DDL row's "Export report: HTML / JSON" downloads the conversion report
    of the generated objects (:mod:`dsql_migrator.ui.schema_conversion_report`), built in
    a worker from the DDL Schema Apply and Full Load use; ``data_migration_state`` gives
    it the column exclusions. It also says which cdc-stack this session targets when a REPLACE
    looks for a CDC pipeline that writes to the tables it drops (it is then refused).

    Every REPLACE confirmation (Apply all and Retry failed in REPLACE mode, an object's
    Replace, its Replace / Skip choice) first reads the target's triggers on the tables and
    views it drops (``target_trigger_reader``) and names them with their ``CREATE TRIGGER``.
    """
    from nicegui import ui

    session = store.get_or_create(session_id)
    conv_state = conv_store.get_or_create(session_id)
    eval_state = eval_store.get_or_create(session_id)
    # Convert with the source engine's dialect (PostgreSQL vs the MySQL default). This feeds
    # the whole memoized preview/apply/result path, which is why falling back to MySQL was
    # the worst place to get it wrong: a PostgreSQL inventory converted with the MySQL
    # dialect renders backticked AUTO_INCREMENT source DDL, tells the primary-key picker to
    # say AUTO_INCREMENT, DROPS every PG-only warning (array/xml unsupported, the 1 MiB
    # per-value cap, numeric precision), and emits genuinely WRONG target DDL that Apply
    # then writes to DSQL -- a PG expression default is re-quoted as a string literal, so
    # `DEFAULT 'pending'::text` becomes the literal 15-character text and `DEFAULT now()`
    # becomes `DEFAULT 'now()'`, which PostgreSQL FREEZES to a constant at CREATE TABLE
    # time (every post-cutover row gets the same migration-time timestamp, silently).
    #
    # Both must therefore be resolved LAZILY, per render/action -- never bound once here.
    # Two independent things set the engine AFTER this builder has run:
    #   1. Connecting. ``build_page`` builds every screen at page load, before the user has
    #      connected anything, and nothing re-enters this builder afterwards (the sidebar
    #      re-invokes only the returned content callable). A value bound here would stay on
    #      the MySQL default for the entire page session -- the normal first-session flow.
    #   2. Restoring. ``apply_session_snapshot`` also runs after the builders, and a
    #      snapshot that carried no connection coordinates leaves ``source_config`` None
    #      while still knowing the engine (``session_source_type`` reads that hint).
    # Recovering needed a browser hard refresh, and nothing told the user to do that.
    # Same shape as ``query_playground.py``'s ``_query_converter`` (click-time resolve,
    # injected instance always wins).
    from dsql_migrator.ui.data_migration._cdc_live_writers import (
        CdcWriters,
        cdc_writers_refusal,
        read_cdc_writers,
        render_writers_unread,
        writers_route,
        writers_text,
    )
    from dsql_migrator.ui.data_migration._live_loads import (
        TablesInUse,
        in_use_by,
        tables_in_use,
        target_writes,
    )
    from dsql_migrator.ui.data_migration._models import MigrationType, session_source_type

    def _source_type() -> SourceType:
        """The session's CURRENT source engine, re-read on every call."""
        return session_source_type(session)

    # An INJECTED existence checker (tests) always wins and is never rebuilt. A DERIVED one
    # (built from the browsed target inventory) must be rebuilt when that snapshot changes --
    # a "Refresh target" replaces the inventory, and a checker bound once to the first
    # snapshot would answer existence from a stale catalog forever. ``_derived_checker_state``
    # remembers the snapshot the current derived checker was built from so it rebuilds only
    # on an actual change.
    existence_checker_injected = existence_checker is not None
    _derived_checker_state: dict[str, object] = {}

    # The target applier is reused across applies. A DsqlSchemaApplier browses the target
    # catalog once (lazily, on first apply) and caches it, so building a fresh one per inline
    # "Apply to target" click re-browses the whole catalog every time (N applies = N browses).
    # Cache it by target_config identity; a "Refresh target" clears it so a changed catalog is
    # re-browsed. (Snapshot staleness between applies matches the bulk-apply path, which also
    # browses once per run.)
    _applier_cache: dict[str, object] = {}

    def _inventory() -> Optional[SourceInventory]:
        result = eval_state.result
        return result.inventory if result is not None else None

    def _conversion(
        inventory: SourceInventory,
        preserve_foreign_keys: Optional[bool] = None,
        *,
        noted: bool = False,
    ) -> SchemaConversionResult:
        """The session's conversion of ``inventory``, under the foreign-key toggle unless the
        caller says otherwise. Converted once per inventory and live source engine (an
        INJECTED converter, for tests, always wins), and shared with the later steps.
        ``noted``: for a reader of the views' notes, which follow the stored primary keys.
        Another one does not wait until the views are judged by keys that have just changed."""
        memo, edits = conv_state.conversion_memo, conv_state.edited_target_ddls
        if not noted and memo.views_to_judge(inventory, _source_type(), edits):
            edits = {}
        return memo.conversion(
            inventory,
            _source_type(),
            preserve_foreign_keys=(
                conv_state.preserve_foreign_keys
                if preserve_foreign_keys is None
                else preserve_foreign_keys
            ),
            converter=converter,
            edits=edits,
        )

    def _prepare_apply() -> Optional[tuple[SchemaApplier, ApplyMode, bool]]:
        """Validate apply preconditions and return (applier, mode, confirmed).

        Returns ``None`` and records a clear, actionable error when the source
        inventory, target connection / applier, or a required REPLACE
        confirmation is missing (the same guards the bulk Run uses), so both the
        step's Run button and the per-object Apply button behave consistently.
        """
        inventory = _inventory()
        if inventory is None:
            conv_state.set_error(
                "Run Step 1 (Evaluation) first to introspect the source schema, "
                "then apply the conversion."
            )
            return None
        if not session.has_target():
            conv_state.set_error(
                "Target apply is unavailable: configure and test the target "
                "connection on the Connect screen, then apply the conversion."
            )
            return None
        if conv_state.apply_mode is ApplyMode.REPLACE and not conv_state.replace_confirmed:
            conv_state.set_error(
                "Replace is destructive. Confirm it before applying so "
                "existing target objects are recreated intentionally."
            )
            return None
        target_config = session.target_config
        assert target_config is not None  # guaranteed by has_target()
        # Reuse the applier for this target_config so a per-object inline apply does not
        # rebuild it (and re-browse the whole target catalog) on every click. Rebuilt only
        # when target_config identity changes; refresh_target clears the cache explicitly.
        if (
            _applier_cache.get("config") is not target_config
            or _applier_cache.get("applier") is None
        ):
            # Use the injected applier factory (tests) or the real DSQL-backed one
            # built for this session's global AWS profile.
            factory = applier_factory or default_applier_factory(session.aws_profile)
            _applier_cache["config"] = target_config
            _applier_cache["applier"] = factory(target_config)
        # What this conversion emits, for telling the source's own objects apart from what
        # an earlier version left under another name (a lower-case view, a source-named
        # index). Re-set every run: a source refresh changes it.
        set_names = getattr(_applier_cache["applier"], "set_converted_names", None)
        if callable(set_names):
            from dsql_migrator.core.schema_applier import converted_names

            set_names(
                converted_names(
                    (view.name for view in inventory.views),
                    _conversion(inventory).index_renames,
                    table_names=(table.name for table in inventory.tables),
                )
            )
        return (
            _applier_cache["applier"],  # type: ignore[return-value]
            conv_state.apply_mode,
            conv_state.replace_confirmed,
        )

    def _foreign_keys_to_predrop(
        objects: Sequence[ApplyObject],
    ) -> "list[tuple[str, str]]":
        """The ``(child_table, constraint)`` pairs a REPLACE of ``objects`` will drop. Pure.

        The SAME computation the pre-drop itself runs, so the confirmation dialog cannot
        disclose a different set from the one that is actually dropped. No target I/O.
        Returns ``[]`` on any error -- a disclosure failure must never stop the dialog from
        opening, and the pre-drop reports its own failures.
        """
        inventory = _inventory()
        if inventory is None:
            return []
        try:
            conversions = applied_table_conversions(
                _conversion(inventory, preserve_foreign_keys=True),
                conv_state.edited_target_ddls,
                preserve_foreign_keys=True,
            )
            # Function-local, as in _predrop_replace_blocking_foreign_keys: the
            # data_migration package's __init__ imports this module at its top.
            from dsql_migrator.ui.data_migration._foreign_keys import (
                foreign_keys_blocking_replace,
            )

            return foreign_keys_blocking_replace(
                conversions, replace_table_names(objects)
            )
        except Exception:  # noqa: BLE001 - disclosure is advisory
            return []

    def _invalidate_applier_cache_if_target_changed(
        results: "Sequence[ObjectApplyResult]",
    ) -> None:
        """Drop the cached applier when this run actually changed the target.

        The applier answers "does this object already exist?" from a name snapshot taken
        ONCE, when it is built (``_build_core_applier`` browses the catalog then), and it is
        cached for the whole session so a per-object click does not re-browse. But an apply
        CHANGES the target, which makes that snapshot wrong about the objects it just wrote:
        apply to an empty target, then apply again as REPLACE in the same session, and the
        stale snapshot still says "absent", so the DROP is skipped and every object fails with
        ``relation "x" already exists``. Nothing told the operator to press "Refresh target",
        which is what actually cleared it. (Reproduced live: six tables created, then the same
        REPLACE failed 6/6 that way.)

        Invalidated only when something was CREATED/replaced. A run that skipped everything
        changed nothing, so its snapshot is still true and the browse would be wasted -- which
        is the cost this cache exists to avoid.
        """
        if any(r.status is ObjectApplyStatus.CREATED for r in results):
            _applier_cache.clear()

    def _invalidate_applied_foreign_keys(
        tables: Sequence[str],
    ) -> Optional[Callable[[Sequence[str]], None]]:
        """Tell the other steps their foreign-key verdicts, and the validation of
        ``tables``, no longer describe the target.

        Fired on "a table is being replaced", NOT on "the pre-drop dropped something": the
        selector is parent-side only (``DROP TABLE`` takes a table's OWN constraints with
        it), so replacing a CHILD table destroys its foreign keys while producing no pair at
        all. Over-firing is the safe direction -- the worst case is a "not yet applied"
        prompt for constraints that are in fact still there, and re-applying one is a no-op.
        """
        if on_target_tables_replaced is None:
            return None
        try:
            return on_target_tables_replaced(tables)
        except Exception:  # noqa: BLE001 - advisory; never fail the apply over it
            logger.warning("Could not invalidate the applied-foreign-key state", exc_info=True)
            return None

    @contextmanager
    def _replacing(
        handle: object, objects: Sequence[ApplyObject], replaced: Sequence[str]
    ) -> Iterator[list[ObjectApplyResult]]:
        """Around the REPLACE of the tables ``replaced``: note them as re-created for the other
        steps and for every session. The caller puts the results in the list it is given.

        Noted before, because a table is empty from its DROP on, and again after: a validation
        started meanwhile may have read a table before its turn. A table that was not dropped
        (Aurora DSQL refused it, or the apply did not get that far) still has its rows, so the
        note is taken back for it: CDC would otherwise wait for a load that it does not need."""
        results: list[ObjectApplyResult] = []
        take_back = _invalidate_applied_foreign_keys(replaced) if replaced else None
        yield results
        if not replaced:
            return
        kept = tables_not_dropped(objects, results)
        if kept and take_back is not None:
            take_back(kept)
        mark = getattr(handle, "mark_dropped", None)
        if kept and callable(mark):
            mark(kept, dropped=False)
        _invalidate_applied_foreign_keys([table for table in replaced if table not in kept])

    def _predrop_replace_blocking_foreign_keys(
        objects: Sequence[ApplyObject], beat: Optional[Callable[[], None]] = None
    ) -> None:
        """Drop this migration's foreign keys that would refuse a REPLACE's DROP TABLE.

        Narrow: the selector is the SAME pure one the Full Load reload path uses
        (``foreign_keys_blocking_replace``), so only constraints from this migration's own
        conversion, whose PARENT table is in this apply set, are dropped -- a hand-made
        constraint is never touched. Each drop is idempotent (``DROP CONSTRAINT IF EXISTS``).
        A failure never fails the apply, but it IS reported (logger + activity log): silently
        swallowing it left the operator with the recreate failure plus a hint telling them to
        re-run, which would fail again for the same unreported reason.

        The conversion is always rendered with ``preserve_foreign_keys=True`` regardless of
        the current toggle. The question here is "what might THIS MIGRATION have put on the
        target", and unticking the toggle empties ``foreign_key_ddls`` without removing
        anything from the target -- so reading the toggle made the pre-drop select nothing
        precisely when constraints were still live and still blocking.

        ``beat`` stamps job liveness. One drop is a DSQL connect + DDL, and this whole pass
        runs BEFORE the first per-object callback, so on a schema with many foreign keys it
        was silence measured against the 900 s stall window -- the reap this apply path was
        already bitten by once.
        """
        # Function-local imports. The one from the foreign-key pass must stay here: importing
        # any dsql_migrator.ui.data_migration module first runs that package's __init__,
        # which imports this module at its top, so a module-level import would close that
        # cycle (loading this module first would then fail on its own TABLE_PREFIX).
        from dsql_migrator.core.schema_applier import drop_foreign_key
        from dsql_migrator.core.target_connection import DsqlConnector
        from dsql_migrator.ui.data_migration._foreign_keys import (
            foreign_keys_blocking_replace,
        )

        inventory = _inventory()
        target_config = session.target_config
        if inventory is None or target_config is None:
            return
        try:
            conversions = applied_table_conversions(
                _conversion(inventory, preserve_foreign_keys=True),
                conv_state.edited_target_ddls,
                preserve_foreign_keys=True,
            )
            pairs = foreign_keys_blocking_replace(
                conversions, replace_table_names(objects)
            )
        except Exception:  # noqa: BLE001 - advisory pre-pass; never break the apply
            return
        if not pairs:
            return
        connect = DsqlConnector(
            target_config, aws_profile=getattr(session, "aws_profile", None)
        ).connect

        def _log(table_name: str, constraint_name: str) -> None:
            log_activity(
                ActivityCategory.SCHEMA_CONVERSION,
                "foreign key removed for replace",
                status=ActivityStatus.INFO,
                target=f"{table_name}.{constraint_name}",
                detail=(
                    "dropped if present, so the referenced table can be recreated. "
                    "Nothing re-creates it automatically: re-apply after the next load "
                    'with "Apply foreign keys" on the Data Migration step (at cut over '
                    "for a CDC migration)."
                ),
            )

        def _log_failure(
            table_name: str, constraint_name: str, exc: BaseException
        ) -> None:
            log_activity(
                ActivityCategory.SCHEMA_CONVERSION,
                "foreign key not removed for replace",
                status=ActivityStatus.FAILURE,
                target=f"{table_name}.{constraint_name}",
                detail=(
                    f"could not drop it before recreating the referenced table: "
                    f"{type(exc).__name__}. The table's recreate will fail while this "
                    "constraint exists — drop it manually and re-run the apply."
                ),
            )

        def _drop(table_name: str, constraint_name: str) -> None:
            if callable(beat):
                beat()
            drop_foreign_key(table_name, constraint_name, connection_factory=connect)

        predrop_owned_foreign_keys(
            pairs, _drop, on_dropped=_log, on_failed=_log_failure
        )

    def _tables_in_use(tables: Sequence[str]) -> "Optional[TablesInUse]":
        """Why a REPLACE cannot drop ``tables`` now: a Full Load, of this or another browser
        session, or another REPLACE writes to one of them."""
        return tables_in_use(job_manager, session, tables, own_job_id=_own_load_id())

    def _own_load_id() -> Optional[str]:
        state = data_migration_state() if data_migration_state is not None else None
        return getattr(state, "job_id", None)

    def _say_tables_in_use(in_use: "TablesInUse") -> None:
        ui.notify(  # type: ignore[attr-defined]
            f"Nothing was dropped. {in_use.text}",
            type="warning", position="top", multi_line=True,
        )

    def _submit_apply(
        objects: list[ApplyObject],
        applier: SchemaApplier,
        mode: ApplyMode,
        confirmed: bool,
        *,
        merge: bool = False,
    ) -> None:
        """Apply ``objects`` to the target on a background job (Req 9.3).

        ``merge`` keeps the previous per-object results and upserts the new ones
        (used by "Retry failed" so a retry of a subset does not erase the rest of
        the table); the default replaces the results for a full apply run.
        """
        replaced = (
            replace_table_names(objects) if mode is ApplyMode.REPLACE and confirmed else []
        )
        in_use = _tables_in_use(replaced)
        if in_use is not None:
            _say_tables_in_use(in_use)
            return
        _before = session.workflow, session.schema_conversion_skipped, conv_state.apply_results
        status = get_status(session.workflow, WorkflowStep.SCHEMA_CONVERSION)
        if status is not StepStatus.IN_PROGRESS:
            conv_state.before_apply = (
                status, session.schema_conversion_skipped, conv_state.apply_results
            )
        # Applying converted DDL means the step is no longer "skipped".
        session.set_schema_conversion_skipped(False)
        if not merge:
            conv_state.clear_outputs()
        session.set_workflow(
            with_status(
                session.workflow, WorkflowStep.SCHEMA_CONVERSION, StepStatus.IN_PROGRESS
            )
        )
        migration_state = data_migration_state() if data_migration_state is not None else None

        def work(_handle: object) -> None:
            # The dialog's check again: a CDC pipeline can start while the confirmation is open.
            refusal = (
                cdc_writers_refusal(
                    session, migration_state, replaced, action="this replace drops"
                )
                if replaced and migration_state is not None
                else None
            )
            if refusal:
                _handle.mark_dropped(replaced, dropped=False)
                refusal = f"Nothing was dropped. {refusal}"
                log_activity(
                    ActivityCategory.SCHEMA_CONVERSION,
                    "schema apply refused",
                    status=ActivityStatus.FAILURE,
                    detail=refusal,
                )
                raise SchemaApplyRefusedError(refusal)

            def _beat_then(fn):
                """Wrap a per-object callback so it also reports job liveness."""
                def _wrapped(*args, **kwargs):
                    beat = getattr(_handle, "heartbeat", None)
                    if callable(beat):
                        beat()
                    return fn(*args, **kwargs)

                return _wrapped

            # Bracket the per-object stream with a run-level start/summary so the
            # downloadable log has a "42 of 45 applied, 3 failed" roll-up (mirroring
            # Full Load's run started/completed), not just an unbracketed list of
            # per-object lines the reader must tally by hand.
            log_activity(
                ActivityCategory.SCHEMA_CONVERSION,
                "schema apply started" if not merge else "schema apply retry started",
                status=ActivityStatus.STARTED,
                detail=f"applying {len(objects)} object(s) to the target",
            )
            if ai_post_event is not None:
                ai_post_event(
                    text=f"Started applying schema to DSQL: {len(objects)} objects",
                    status="started",
                )

            def _record_and_log(result: ObjectApplyResult) -> None:
                # Record live progress, then log the per-object outcome to the
                # downloadable activity log (CREATED/SKIPPED = ok, FAILED = error).
                conv_state.record_apply_progress(result)
                log_apply_object(result)

            # A confirmed REPLACE drops and recreates the selected tables, and DSQL refuses
            # DROP TABLE while ANOTHER table's foreign key still references it. The apply
            # already pre-drops the selection's VIEWS for exactly that reason, but not its
            # foreign keys -- so a table referenced by a constraint THIS MIGRATION had just
            # created (Data Migration -> "Apply foreign keys") failed to recreate. The
            # Full Load "drop & reload" path has always pre-dropped them; both destructive
            # paths now agree. run_schema_apply invokes this itself, under the same
            # confirmed-REPLACE gate as the view pre-drop, so the per-object "Apply to
            # target" button gets it too.
            # Any recreated table loses its OWN constraints as well (DROP TABLE takes them
            # with it), and that produces no pre-drop pair, so the invalidation is keyed on
            # "a table is being replaced", not on what the pre-drop dropped.
            with _replacing(_handle, objects, replaced) as results:
                results += run_schema_apply(
                    objects,
                    predrop_foreign_keys=lambda objs: _predrop_replace_blocking_foreign_keys(
                        objs, beat=getattr(_handle, "heartbeat", None)
                    ),
                    applier=applier,
                    mode=mode,
                    confirmed=confirmed,
                    # Each object is several serial DDL statements, each on a fresh
                    # IAM-token/TLS DSQL connection, so a few hundred objects crossed the
                    # 900 s stall window and the healthy apply was reaped as FAILED with the
                    # Full-Load-worded stall message while it kept creating objects. One
                    # object is a real unit of work, so stamp liveness here.
                    on_object_start=_beat_then(conv_state.begin_apply_object),
                    on_object_result=_beat_then(_record_and_log),
                )
            _invalidate_applier_cache_if_target_changed(results)
            if merge:
                conv_state.merge_apply_results(results)
            else:
                conv_state.set_apply_results(results)

            any_failed, summary_detail = _apply_summary(results)
            log_activity(
                ActivityCategory.SCHEMA_CONVERSION,
                "schema apply completed",
                # A failed object already logged its own FAILURE line; the summary is
                # FAILURE when any object failed so the run-level verdict is loud too.
                status=ActivityStatus.FAILURE if any_failed else ActivityStatus.SUCCESS,
                detail=summary_detail,
            )
            if ai_post_event is not None:
                # A VISUAL apply summary (kind="apply" -> a Created/Skipped/Failed bar
                # in the panel, mirroring the Generate conversion event); the text is
                # the plain grounding fallback and names any failed objects.
                _apply_data = apply_event_data(results)
                ai_post_event(
                    text=apply_event_summary(_apply_data),
                    status="error" if any_failed else "success",
                    kind="apply",
                    data=_apply_data,
                )

        # Before the job: it asks for CDC pipelines first, and the screen would show the
        # counts of the run before.
        conv_state.start_apply(len(objects))
        try:
            conv_state.job_id = job_manager.submit(
                work, writes=target_writes(session, replaced, replaces=True)
            )
        except TargetInUseError as refused:
            # A load took one of the tables since the check above.
            workflow, skipped, results = _before
            session.set_workflow(workflow)
            session.set_schema_conversion_skipped(skipped)
            if results is not None:
                conv_state.set_apply_results(results)
            _say_tables_in_use(
                in_use_by(refused.running, replaced, own_job_id=_own_load_id())
            )

    def _selected_apply_names() -> set[str]:
        """Object names in the user's current apply scope (Requirement 10.1/10.4).

        The apply must honor the same selection the user ticked and reviewed --
        only those objects are applied, never the whole source inventory. Uses
        the committed ``generated_node_ids`` when DDL has been generated (the
        reviewed scope), otherwise the live ``ticked_node_ids`` (the sidebar Run
        path, which is gated on at least one ticked object). Schema/category
        ticks contribute no object name, so an empty set means nothing is in
        scope and nothing is applied.
        """
        node_ids = (
            conv_state.generated_node_ids
            if conv_state.generated_node_ids is not None
            else conv_state.ticked_node_ids
        )
        return selected_object_names(node_ids)

    def _all_apply_objects(inventory: SourceInventory) -> list[ApplyObject]:
        """Build the selected scope's apply units: the deterministic conversion with edits.

        One unit per object, its target DDL the user's edit when there is one -- an
        AI DBA reply adopted with "Use as target DDL" is such an edit (the explicit
        human approval, Property 13), not a unit of its own. The result is
        restricted to the objects the user selected (see
        :func:`_selected_apply_names`) so a partial selection applies only those
        objects, mirroring the generated-DDL preview scope.
        """
        selected = _selected_apply_names()
        conversion = _conversion(inventory)
        objects = override_apply_objects(
            build_apply_objects(conversion),
            conv_state.edited_target_ddls,
            conversion=conversion,
        )
        # One apply unit per object (the deterministic conversion, overlaid with any
        # user edit from the "Use as target DDL" chat action) restricted to the current
        # selection.
        return [obj for obj in objects if obj.object_name in selected]

    def _refresh_view() -> None:
        """Re-render the screen via the refresh callback recorded by ``content``."""
        if conv_state.refresh_view is not None:
            conv_state.refresh_view()

    def _read_replaced_triggers(
        names: Sequence[str],
    ) -> "Mapping[str, Sequence[TargetTrigger]]":
        """``{table: (TargetTrigger, ...)}`` of the target's triggers on the tables (and
        views) ``names``, whatever their state. BLOCKING: ``target_trigger_reader`` when
        injected, else one catalog read over one connection to the session's target, signed
        with its AWS profile (:func:`target_triggers`); ``{}`` and no read without a target.
        Raises when the target cannot be read."""
        if target_trigger_reader is not None:
            return target_trigger_reader(names)
        target_config = session.target_config
        if target_config is None:
            return {}
        # Function-local, as in _predrop_replace_blocking_foreign_keys.
        from dsql_migrator.core.target_connection import DsqlConnector

        return target_triggers(
            names,
            connection_factory=DsqlConnector(
                target_config, aws_profile=getattr(session, "aws_profile", None)
            ).connect,
        )

    def _view_copies(views: Sequence[str]) -> "dict[str, str]":
        """``{copy: view}`` of the lower-case copies an earlier version may have left of
        ``views``, which a REPLACE of them drops too (:func:`folded_view_copies`). From the
        names alone, not the browsed snapshot, which can be missing or older than the copy:
        the drop looks the copy up live, and so does the trigger read."""
        inventory = _inventory()
        if not views or inventory is None:
            return {}
        return folded_view_copies(
            views,
            own_views=[view.name for view in inventory.views],
            tables=[table.name for table in inventory.tables],
        )

    async def _replaced_triggers(
        tables: Sequence[str], views: Sequence[str], copies: "Mapping[str, str]"
    ) -> "Optional[Mapping[str, Sequence[TargetTrigger]]]":
        """The target's triggers on the ``tables`` and ``views`` a REPLACE drops
        (:func:`replace_table_names`, :func:`replace_view_names`: ``DROP VIEW`` takes a
        view's triggers too), and on the ``copies`` of the views dropped with them
        (:func:`_view_copies`), in one read, now, off the event loop; None when they could not
        be read (unknown is not "no trigger"). Fresh, not the browsed snapshot: a trigger is
        usually added after it."""
        names = list(dict.fromkeys([*tables, *views, *copies]))
        if not names:
            return {}
        from nicegui import run as _run

        try:
            return keep_view_copies(
                await _run.io_bound(_read_replaced_triggers, names), copies
            )
        except Exception as exc:  # noqa: BLE001 - the dialog then says any trigger is dropped
            logger.warning(
                "Could not read the target's triggers for a REPLACE (%s)", type(exc).__name__
            )
            return None

    async def _cdc_writers(tables: Sequence[str]) -> "CdcWriters":
        """The CDC pipelines that write to ``tables`` now, read off the event loop: another
        session's too, which this session's own CDC state (``cdc_active_check``) does not
        know. Nothing without a table, or where the data migration state is not wired."""
        state = data_migration_state() if data_migration_state is not None else None
        if state is None or not tables:
            return CdcWriters()
        from nicegui import run as _run

        return await _run.io_bound(read_cdc_writers, session, state, list(tables))

    def _render_replace_block(
        writers: "CdcWriters", in_use: "Optional[TablesInUse]"
    ) -> None:
        """In a dialog: why its REPLACE is refused, or that the pipelines are unknown."""
        if in_use is not None:
            render_notice(ui, tone="error", header=in_use.header, body=in_use.text)
        if not writers.found and writers.read_ok:
            return
        state = data_migration_state()  # type: ignore[misc]  # wired: something was read
        if writers.found:
            render_notice(
                ui,
                tone="warning",
                header=CDC_APPLY_BLOCK_HEADER,
                body=(
                    f"{writers_text(writers.found)} {CDC_APPLY_BLOCK_BODY} "
                    f"{writers_route(state, writers.found)}"
                ),
            )
        else:
            render_writers_unread(ui, state)

    def _open_block_dialog(
        writers: "CdcWriters", in_use: "Optional[TablesInUse]" = None
    ) -> None:
        """The REPLACE dialog's place when a CDC pipeline or a Full Load writes to a table it
        would drop."""
        with ui.dialog() as dialog, ui.card().classes("gap-2").style("min-width: 360px"):
            ui.label("Replace is blocked").classes("text-lg font-semibold")
            _render_replace_block(writers, in_use)
            with ui.row().classes("justify-end w-full"):
                ui.button("Close", on_click=dialog.close).props("flat")
        dialog.open()

    def _open_replace_dialog(
        detail: str,
        on_confirm: Callable[[], object],
        definitions: str = "",
        *,
        writers: "CdcWriters" = CdcWriters(),
        in_use: "Optional[TablesInUse]" = None,
    ) -> None:
        """Open the action-time destructive-REPLACE confirmation dialog.

        Created in the click handler so the dialog attaches to the client layout
        (top-level) and survives the workflow shell's post-run refresh. ``Cancel``
        dismisses without applying; ``Confirm replace`` runs ``on_confirm`` (which
        may return an awaitable for the per-object path). This replaces the old
        sticky confirmation checkbox so a destructive apply is confirmed at the
        moment it runs, never left armed for an accidental later click.
        ``definitions`` -- the ``CREATE TRIGGER`` of each trigger its ``DROP TABLE``
        takes, which ``detail`` names -- are shown under the warning, to copy.
        ``writers`` with a pipeline found, or tables ``in_use``, opens the refusal instead.
        """
        from nicegui import context as _ctx

        # Build the dialog in the client's TOP-LEVEL context, not the (possibly
        # deeply-nested expansion/editor) slot the triggering button lives in: a
        # dialog created inside a nested/dynamic slot may never render as a page
        # overlay (the slot is detached on the next refresh), so the confirm dialog
        # would silently fail to appear. Re-entering the client guarantees it shows.
        dlg_client = _ctx.client

        def _build_dialog() -> None:
            if writers.found or in_use is not None:
                _open_block_dialog(writers, in_use)
                return
            with ui.dialog() as dialog, ui.card().classes("gap-2").style(
                "min-width: 360px"
            ):
                ui.label("Confirm replace").classes("text-lg font-semibold")
                # The irreversible impact, as a notice rather than loose red text; the
                # confirm button below stays color=negative.
                render_notice(ui, tone="warning", header="This cannot be undone", body=detail)
                _render_trigger_definitions(ui, definitions)
                _render_replace_block(writers, None)
                with ui.row().classes("justify-end gap-2 w-full"):
                    ui.button("Cancel", on_click=dialog.close).props("flat")

                    async def _confirm() -> None:
                        dialog.close()
                        result = on_confirm()
                        if inspect.isawaitable(result):
                            await result

                    ui.button("Confirm replace", on_click=_confirm).props(
                        "color=negative"
                    )
            dialog.open()

        with dlg_client:  # type: ignore[attr-defined]
            _build_dialog()

    def _open_conflict_dialog(
        object_name: str,
        on_replace: Callable[[], object],
        on_skip: Callable[[], object],
        *,
        old_copy: Optional[str] = None,
        triggers: "Optional[Mapping[str, Sequence[TargetTrigger]]]" = _NO_TRIGGERS,
        view_copies: "Optional[Mapping[str, str]]" = None,
        writers: "CdcWriters" = CdcWriters(),
        in_use: "Optional[TablesInUse]" = None,
    ) -> None:
        """Open the action-time REPLACE/SKIP choice dialog for one existing object.

        Shown when a per-object apply targets an object that already exists on the
        target and the global mode is SKIP (no edit forcing REPLACE): instead of
        silently skipping, the user picks explicitly. ``Replace`` drops and
        recreates (destructive); ``Skip`` leaves the target unchanged; ``Cancel``
        does nothing. This makes "apply to an existing object" a clear, per-action
        choice rather than a silent SKIP whose reason is easy to miss. Built in the
        client's top-level context for the same reason as the REPLACE dialog.
        ``triggers`` (the target's triggers on its table, None when they could not be
        read) are named as dropped by Replace, with their ``CREATE TRIGGER`` to copy;
        ``view_copies`` are the lower-case copies of a view among what they are on.
        ``writers`` with a pipeline found, or tables ``in_use``, disables Replace and says why.
        """
        from nicegui import context as _ctx

        dlg_client = _ctx.client

        def _build_dialog() -> None:
            with ui.dialog() as dialog, ui.card().classes("gap-2").style(
                "min-width: 380px"
            ):
                ui.label(f"'{object_name}' already exists on the target").classes(
                    "text-lg font-semibold"
                )
                ui.label(
                    "Choose how to apply it. Replace drops and recreates the object "
                    "(destructive — any data in it is lost)"
                    + (
                        f" and also drops {old_copy}, the lower-case copy an earlier "
                        "version left"
                        if old_copy
                        else ""
                    )
                    + "; Skip leaves the existing object unchanged."
                    + conflict_triggers_sentence(triggers, view_copies=view_copies)
                ).classes("text-sm text-gray-600")
                _render_trigger_definitions(ui, _replaced_trigger_definitions(triggers))
                _render_replace_block(writers, in_use)
                with ui.row().classes("justify-end gap-2 w-full"):
                    ui.button("Cancel", on_click=dialog.close).props("flat")

                    async def _do_skip() -> None:
                        dialog.close()
                        result = on_skip()
                        if inspect.isawaitable(result):
                            await result

                    async def _do_replace() -> None:
                        dialog.close()
                        result = on_replace()
                        if inspect.isawaitable(result):
                            await result

                    ui.button("Skip", on_click=_do_skip).props(
                        "outline no-caps color=grey-8"
                    )
                    replace_btn = ui.button("Replace", on_click=_do_replace).props(
                        "unelevated no-caps color=negative icon=find_replace"
                    )
                    if writers.found or in_use is not None:
                        replace_btn.disable()
            dialog.open()

        with dlg_client:  # type: ignore[attr-defined]
            _build_dialog()

    def _run_bulk_apply(
        only_names: Optional[set[str]] = None,
        *,
        merge: bool = False,
        objects: Optional[Sequence[ApplyObject]] = None,
    ) -> None:
        """Submit the converted-scope apply (the deterministic conversion with edits).

        ``only_names`` restricts the apply to those object names (used by "Retry
        failed"); ``None`` applies the full scope. ``merge`` upserts the results
        into the existing table instead of replacing it (also used by retry).
        ``objects`` -- the apply units a REPLACE confirmation disclosed, built at its
        click -- are applied as they are instead of the scope as it stands now: the
        selection can change while the dialog's trigger read runs, and a confirmed
        REPLACE must drop only what its dialog named.
        """
        prepared = _prepare_apply()
        if prepared is None:
            return
        applier, mode, confirmed = prepared
        if objects is None:
            inventory = _inventory()
            assert inventory is not None  # guaranteed by _prepare_apply()
            objects = _all_apply_objects(inventory)
            if only_names is not None:
                objects = [obj for obj in objects if obj.object_name in only_names]
        _submit_apply(list(objects), applier, mode, confirmed, merge=merge)

    def _cdc_blocks_apply() -> bool:
        """True (and warn) when a live CDC pipeline must block applying schema.

        Once CDC is streaming, the sink is actively writing the target tables and
        Debezium does not propagate DDL. Applying schema now -- especially a
        destructive REPLACE, which DROPs and recreates the table -- would corrupt
        or truncate what CDC is replicating (data loss / broken pipeline). So while
        CDC is live, block Apply and tell the operator what to do instead. Guarded
        by the injected ``cdc_active_check`` (best-effort; absent in tests / when
        the data-migration state is not wired, in which case apply is unaffected).
        The page already carries the persistent warning notice with the same
        guidance; this toast is the on-click echo for the operator who clicks Apply
        anyway, and it points to the two actionable paths (Skip / stop CDC).
        """
        active = _cdc_apply_is_blocked(cdc_active_check)
        if active:
            ui.notify(  # type: ignore[attr-defined]
                "CDC is streaming to the target — the schema is already applied. "
                "Applying it again could drop or corrupt the tables the sink is "
                "writing (DDL is not replicated). Use \"Skip conversion & "
                "continue\" to proceed, or stop CDC in Data Migration first to "
                "change the schema.",
                type="warning", position="top", timeout=8000,
            )
        return active

    # Re-entrancy guard for the REPLACE confirmation's trigger read (like the Full Load
    # dialog's ``_confirm_busy``): a second Run / Apply all / Retry failed click while the
    # read runs is dropped, so one click opens one dialog.
    _replace_read_busy = {"value": False}

    def _bulk_apply(
        only_names: Optional[set[str]] = None, *, merge: bool = False
    ) -> None:
        """Apply the converted scope; for REPLACE, confirm first (dialog).

        Shared by the step's sidebar Run button, the in-card "Apply all" button,
        and "Retry failed" (scoped via ``only_names``/``merge``). In SKIP mode it
        submits immediately. In REPLACE mode it opens the action-time confirmation
        dialog listing the existing target objects in scope that will be dropped,
        and the target's triggers their ``DROP TABLE`` takes (read first, off the
        event loop); only on confirm is the (one-shot) confirmation set and the apply
        submitted, then the view is refreshed to show progress.
        """
        if _cdc_blocks_apply():
            return
        if conv_state.apply_mode is ApplyMode.REPLACE:
            if _replace_read_busy["value"]:
                return  # an earlier click's trigger read is running; its dialog opens
            from nicegui import context as _ctx

            client = _ctx.client
            inventory = _inventory()
            existing = (
                _existing_object_names(inventory, existence_checker)
                if inventory is not None
                else []
            )
            # Scope the destructive list to the selected objects (and, for retry,
            # the failed subset) so the dialog names only what will be dropped.
            selected = _selected_apply_names()
            existing = [name for name in existing if name in selected]
            if only_names is not None:
                existing = [name for name in existing if name in only_names]
            # A REPLACE also drops the lower-case copy an earlier version left of a view
            # in scope: name it, or the dialog understates what is dropped.
            if inventory is not None:
                from dsql_migrator.core.converter import relation_clash_names

                clashing = relation_clash_names(inventory)
                for view in inventory.views:
                    in_scope = (
                        view.name in selected
                        and (only_names is None or view.name in only_names)
                        and _view_is_applied(view, clashing)
                    )
                    copy = _check_old_copy(existence_checker, view.name) if in_scope else None
                    if copy is not None:
                        existing.append(f"{copy} (the old copy of {view.name})")

            # The apply units in scope: what the REPLACE drops and recreates.
            scope = (
                [
                    obj
                    for obj in _all_apply_objects(inventory)
                    if only_names is None or obj.object_name in only_names
                ]
                if inventory is not None
                else []
            )
            # The tables and views it drops, named once per click: each is a parse of every
            # unit's DDL, on the event loop.
            tables, views = replace_table_names(scope), replace_view_names(scope)
            copies = _view_copies(views)

            def _confirmed() -> None:
                conv_state.replace_confirmed = True
                try:
                    # Exactly the units the dialog named, built at the click: the
                    # selection may have changed while the trigger read ran, and an
                    # object added meanwhile was never disclosed.
                    _run_bulk_apply(only_names, merge=merge, objects=scope)
                finally:
                    conv_state.replace_confirmed = False
                _refresh_view()

            # Name the foreign keys the pre-drop will remove. They live on tables the
            # operator did NOT select, so a dialog listing only the selection understated
            # what the confirmation authorises.
            _fk_pairs = _foreign_keys_to_predrop(scope)
            progress = None

            async def _open() -> None:
                try:
                    found, writers = await asyncio.gather(
                        _replaced_triggers(tables, views, copies), _cdc_writers(tables)
                    )
                finally:
                    _replace_read_busy["value"] = False
                    if progress is not None:
                        _safe_post_await_ui(client, progress.dismiss)
                # Through the client captured at the click: a client gone meanwhile gets
                # no dialog, and nothing is applied without its confirm.
                _safe_post_await_ui(
                    client,
                    lambda: _open_replace_dialog(
                        replace_confirmation_message(
                            existing, _fk_pairs, triggers=found, views=[*views, *copies],
                            replaces_table=bool(tables), view_copies=copies,
                        ),
                        _confirmed,
                        _replaced_trigger_definitions(found),
                        writers=writers,
                        in_use=_tables_in_use(tables),
                    ),
                )

            # Name the triggers the DROP TABLEs take, read fresh first. The callers are sync
            # (the sidebar Run, Apply all, Retry failed), so the read runs on a one-shot
            # timer in the CLIENT, not the clicked slot: the workflow's refresh after Run
            # cannot delete it. While it runs, an ongoing notification says so (a click
            # meanwhile is dropped), dismissed when the dialog opens.
            _replace_read_busy["value"] = True
            with client:  # type: ignore[attr-defined]
                if tables or views:
                    progress = ui.notification(
                        _replace_trigger_read_note(tables, views),
                        type="ongoing",
                        position="top",
                        spinner=True,
                        timeout=None,
                    )
                ui.timer(0.05, _open, once=True)
            return
        _run_bulk_apply(only_names, merge=merge)
        # SKIP submits immediately; refresh here so the in-progress panel and
        # poll timer appear. (REPLACE refreshes on confirm, above.) Callers must
        # NOT refresh again right after, or they would tear down the REPLACE
        # confirm dialog before the user can act.
        _refresh_view()

    def runner() -> None:
        """Apply the full converted scope (sidebar Run / in-card Apply all)."""
        _bulk_apply()

    def retry_failed() -> None:
        """Re-apply only the objects whose last apply result was FAILED.

        Uses the current (possibly edited) DDL for those objects, so the typical
        flow -- a FAILED object, fix its target DDL, retry -- works. Results are
        merged so the rest of the table is preserved. For REPLACE it confirms via
        the same dialog. A no-op when there are no failed objects.
        """
        results = conv_state.apply_results or []
        failed = {
            item.object_name
            for item in results
            if item.status is ObjectApplyStatus.FAILED
        }
        if not failed:
            return
        # _bulk_apply refreshes itself (SKIP) or on REPLACE confirm; do not
        # refresh here or the REPLACE confirm dialog would be torn down at once.
        _bulk_apply(failed, merge=True)

    def _mark_schema_done_if_complete() -> None:
        """Mark Schema Conversion DONE once every applicable object is applied OK.

        Mirrors the bulk-apply semantics (a finished apply with no failures is
        DONE) for the per-object inline "Apply to target" path, which otherwise
        never sets the step status. Only flips to DONE when ALL selected applicable
        objects have a non-FAILED result, so a partial one-by-one apply does not
        unlock early. Idempotent and safe to call after each inline apply.
        """
        inventory = _inventory()
        if inventory is None:
            return
        names = [obj.object_name for obj in _all_apply_objects(inventory)]
        if schema_apply_is_complete(names, conv_state.apply_results):
            session.set_workflow(  # type: ignore[attr-defined]
                with_status(
                    session.workflow,  # type: ignore[attr-defined]
                    WorkflowStep.SCHEMA_CONVERSION,
                    StepStatus.DONE,
                )
            )

    async def apply_object_inline(object_name: str) -> "Optional[ObjectApplyResult]":
        """Apply one generated object's DDL to the target inline (no page rebuild).

        Uses exactly the DDL the user reviewed for that object (deterministic or
        edited), applied with the current SKIP/REPLACE mode and confirmation. The
        apply runs off the event loop and the per-object result is stored so the
        editor can show an inline result while the rest of the page
        (expansion, scroll position) is preserved. Problems are surfaced via
        notifications rather than a page-level error render. Returns the result,
        or ``None`` when the apply could not be attempted.

        ``conv_state.object_applies_in_progress`` counts it for the whole call, set before
        its first await -- so also across the Replace its callers set around it -- and the
        conversion report waits for it as for Apply all.
        """
        conv_state.object_applies_in_progress += 1
        try:
            return await _apply_object_inline(object_name)
        finally:
            conv_state.object_applies_in_progress -= 1

    async def _apply_object_inline(object_name: str) -> "Optional[ObjectApplyResult]":
        from nicegui import context as _ctx
        from nicegui import run as _run

        # Capture the originating client BEFORE the slow apply await: the apply runs
        # off the event loop (io_bound) and can outlive the triggering slot, so any
        # post-await UI feedback must re-enter this client (see _safe_post_await_ui).
        client = _ctx.client

        prepared = _prepare_apply()
        if prepared is None:
            ui.notify(conv_state.error or "Cannot apply to target.", type="negative")
            return None
        applier, mode, confirmed = prepared
        inventory = _inventory()
        assert inventory is not None  # guaranteed by _prepare_apply()
        one = [
            obj
            for obj in _all_apply_objects(inventory)
            if obj.object_name == object_name
        ]
        if not one:
            ui.notify(
                f"'{object_name}' has no applicable target DDL (only tables and "
                "converted views are applied; a view that was not converted, a "
                "trigger or a routine is re-created by hand).",
                type="negative",
            )
            return None

        replaced = replace_table_names(one) if mode is ApplyMode.REPLACE and confirmed else []
        # The dialog's checks again: a CDC pipeline or a Full Load can start while it is open.
        writers = await _cdc_writers(replaced) if replaced else CdcWriters()
        if writers.found:
            _safe_post_await_ui(client, lambda: _open_block_dialog(writers))
            return None

        def _apply_one() -> "list[ObjectApplyResult]":
            # Held by the thread that drops the table, so until it has finished even when this
            # page is closed: a load confirmed meanwhile would lose the rows it had written.
            with job_manager.holding(
                target_writes(session, replaced, replaces=True)
            ) as handle, _replacing(handle, one, replaced) as results:
                # Applying converted DDL means the step is no longer "skipped".
                session.set_schema_conversion_skipped(False)
                results += run_schema_apply(
                    one, applier=applier, mode=mode, confirmed=confirmed,
                    # The single-object path forces REPLACE for any EDITED object even in
                    # global SKIP mode, so it is the likeliest route straight after a key edit
                    # -- and it reproduced the recreate failure verbatim until it was given
                    # the pre-drop too.
                    predrop_foreign_keys=_predrop_replace_blocking_foreign_keys,
                )
            return results

        try:
            results = await _run.io_bound(_apply_one)
        except TargetInUseError as refused:
            in_use = in_use_by(refused.running, replaced, own_job_id=_own_load_id())
            _safe_post_await_ui(client, lambda: _open_block_dialog(writers, in_use))
            return None
        _invalidate_applier_cache_if_target_changed(results)
        conv_state.merge_apply_results(results)
        # The same per-object audit line the bulk path writes. Without it this button --
        # which force-REPLACEs an edited object, dropping and recreating the table -- was
        # the one apply path that left no record of what it did.
        for _applied in results:
            log_apply_object(_applied)
        result = results[0] if results else None
        if result is not None:
            notify_type = {
                ObjectApplyStatus.CREATED: "positive",
                ObjectApplyStatus.SKIPPED: "info",
                ObjectApplyStatus.FAILED: "negative",
            }.get(result.status, "info")
            _safe_post_await_ui(
                client,
                lambda: ui.notify(
                    f"{object_name}: {APPLY_STATUS_SHOWN[result.status][0].lower()}"
                    + (f" — {result.detail}" if result.detail else ""),
                    type=notify_type,
                ),
            )
            # Mirror the bulk-apply path: when a per-object apply creates a target
            # object, request the one-shot target-browser refresh so the new object
            # appears in the Target (Aurora DSQL) tree without a manual refresh.
            if result.status is ObjectApplyStatus.CREATED:
                conv_state.pending_target_refresh = True
        # Once every applicable object is applied OK (created or already-present/
        # skipped), mark the step DONE so "Next: Data Migration" unlocks -- the
        # bulk path does this via job completion; the inline path needs it here.
        _mark_schema_done_if_complete()
        return result

    def _report_failure(exc: Exception) -> str:
        return (
            f"The conversion report could not be built ({type(exc).__name__}: {exc}). "
            "Nothing on the source or target was changed. Try again; the server log "
            "has the details."
        )

    async def export_conversion_report(
        fmt: str, on_queued: Optional[Callable[[Sequence[str]], None]] = None
    ) -> None:
        """Build the conversion report of the generated objects in ``fmt`` and download it.

        Only copies are taken here, on the UI thread, at the click (the scope, the stored
        scripts, the apply results: :class:`ConversionReportInputs`), plus the Data
        Migration state, whose store is not lock-guarded. The applied chain, the notes and
        the rendering all run in ``run.io_bound``, one report at a time: a click while
        another format builds is queued in ``conv_state.report_requests`` and built right
        after it (from the state at ITS click), so it is never lost; a click on a format
        already asked for (a double click) builds nothing more. ``on_queued`` (the
        render's buttons) is told the formats asked for, so the clicked button turns busy
        in place and the other one stays usable. Each delivery redraws the buttons from
        the queue in place (:func:`_redraw_report_buttons`), never re-rendering them. A report asked for before another file was
        downloaded in its tab is offered in a dialog instead (:func:`_deliver_report`).
        The loop keeps the queue it started on: Start over (a new list) stops it and
        nothing more is delivered. Reads the browsed catalog only: nothing on the source
        or target is touched.
        """
        from nicegui import context as _ctx

        # Imported here: the report module imports this one (TABLE_PREFIX, the note swap).
        from dsql_migrator.ui.schema_conversion_report import (
            ConversionReportInputs,
            _scope,
        )

        if fmt in conv_state.report_formats:
            # Being built or waiting its turn (a double click): it is built once.
            if on_queued is not None:
                on_queued(conv_state.report_formats)
            return
        client = _ctx.client
        status = get_status(session.workflow, WorkflowStep.SCHEMA_CONVERSION)
        result = eval_state.result
        scope = conv_state.generated_node_ids
        # Guards for a click a stale render let through. Each refreshes, because the
        # render's click handler has already disabled both buttons in place.
        if result is None or result.inventory is None or not scope:
            ui.notify(_REPORT_NEEDS_GENERATE, type="warning")
            _refresh_view()
            return
        if status is StepStatus.IN_PROGRESS:
            ui.notify(f"{_REPORT_WAIT_FOR_APPLY}.", type="info")
            _refresh_view()
            return
        if conv_state.object_applies_in_progress:
            # One object's Apply to target is running. No refresh here: a redraw would also
            # redraw that object's busy Apply button as idle. The click left both report
            # buttons disabled, and the apply's own closing refresh enables them.
            ui.notify(f"{_REPORT_WAIT_FOR_APPLY}.", type="info")
            return
        tables, views = _scope(scope)
        try:
            target_config = getattr(session, "target_config", None)
            inputs = ConversionReportInputs(
                evaluation_result=result,
                # Warm: this render drew the row.
                conversion=_conversion(result.inventory, noted=True),
                source_type=_source_type(),
                exported_at=_utc_stamp(),
                generated_node_ids=scope,
                edited_target_ddls=conv_state.edited_target_ddls,
                apply_results=conv_state.apply_results or (),
                preserve_foreign_keys=conv_state.preserve_foreign_keys,
                apply_mode=conv_state.apply_mode,
                step_done=status is StepStatus.DONE,
                schema_conversion_skipped=bool(session.schema_conversion_skipped),
                existence_checker=existence_checker,
                target_inventory_stale=target_inventory_is_stale(result, target_config),
                connected_endpoint=getattr(target_config, "cluster_endpoint", None) or None,
                data_migration_state=(
                    data_migration_state() if data_migration_state is not None else None
                ),
            )
        except Exception as exc:  # noqa: BLE001 - told to the operator, logged in full
            logger.exception("The Schema Conversion report could not be built")
            ui.notify(_report_failure(exc), type="negative")
            _refresh_view()  # the click disabled the buttons in place
            return
        if on_queued is not None:
            on_queued((*conv_state.report_formats, fmt))
        conv_state.report_requests.append(
            _ReportRequest(
                fmt=fmt,
                inputs=inputs,
                message=(
                    f"Preparing the {fmt.upper()} conversion report for {len(tables)} "
                    f"table(s) and {len(views)} view(s)"
                ),
                client=client,
            )
        )
        if len(conv_state.report_requests) > 1:
            return  # the build running now builds this one next
        # The list this loop serves. Start over re-runs the state's __init__, which gives
        # it a new list: the loop then stops and never touches the new one.
        queue = conv_state.report_requests
        try:
            while queue:
                request = queue[0]
                download = await _build_conversion_report(request)
                if conv_state.report_requests is not queue:
                    return  # Start over ran meanwhile: nothing of the old screen is delivered
                queue.pop(0)
                if download is not None:
                    _safe_post_await_ui(
                        request.client, functools.partial(_deliver_report, request, download)
                    )
                # Draws the delivered format's button usable again (and the next one busy).
                _safe_post_await_ui(request.client, _redraw_report_buttons)
        finally:
            if queue:  # cancelled (or Start over): what waits is not built
                queue.clear()
                if conv_state.report_requests is queue:
                    _safe_post_await_ui(client, _redraw_report_buttons)

    def _redraw_report_buttons() -> None:
        """Draw the Export report buttons from the queue in place: a delivered format's
        usable again, the next one's busy. Not a re-render, which replaces the buttons:
        NiceGUI drops a click on a replaced button still on its way, so a click on the
        other format just after a delivery was lost. While an apply runs both stay
        disabled (its closing refresh enables them). Re-renders only when the row is not
        drawn (never drawn, or gone with the screen)."""
        view = conv_state.report_buttons_view
        applying = (
            get_status(session.workflow, WorkflowStep.SCHEMA_CONVERSION)
            is StepStatus.IN_PROGRESS
            or conv_state.object_applies_in_progress > 0
        )
        if view is None or not view(conv_state.report_formats, all_disabled=applying):
            _refresh_view()

    def _downloaded_in(client: object) -> None:
        """A file was just downloaded in ``client``: every report still waiting for that
        client was asked for before it, so it is offered in a dialog when built."""
        for waiting in conv_state.report_requests:
            if waiting.client is client:
                waiting.after_download = True

    def _deliver_report(request: _ReportRequest, download: object) -> None:
        """Download ``download`` (the report ``request`` asked for) in the current client,
        or, when a file was downloaded there after the click, open a dialog whose Download
        click saves it: a browser downloads one file per click without asking."""
        if request.after_download:
            _offer_report_download(request, download)
            return
        ui.download.content(download.content, download.filename, download.media_type)
        ui.notify(f"Conversion report ready: {download.filename}", type="positive")
        _downloaded_in(request.client)

    def _offer_report_download(request: _ReportRequest, download: object) -> None:
        """The "<FMT> conversion report ready" dialog: Close drops the file, Download
        saves it. Built in the request's client's top-level context (the caller enters
        it) like the REPLACE dialog, and deleted once closed, so the file is freed."""
        with ui.dialog() as dialog, ui.card().classes("gap-2").style("min-width: 360px"):
            ui.label(f"{request.fmt.upper()} conversion report ready").classes(
                "text-lg font-semibold"
            )
            ui.label(
                f"{download.filename} is ready. Another report was downloaded after you "
                "asked for this one, and the browser downloads one file per click, so "
                "click Download to save it."
            ).classes("text-sm text-gray-600")
            with ui.row().classes("justify-end gap-2 w-full"):
                ui.button("Close", on_click=dialog.close).props("flat")

                def _save() -> None:
                    ui.download.content(
                        download.content, download.filename, download.media_type
                    )
                    _downloaded_in(request.client)
                    dialog.close()

                ui.button("Download", on_click=_save).props("color=primary icon=download")
        dialog.on_value_change(lambda event: None if event.value else dialog.delete())
        dialog.open()

    async def _build_conversion_report(request: _ReportRequest) -> Optional[object]:
        """Build ``request`` in the worker, with an ongoing notification in its client for
        the build, and return the download; a failure is told there and returns None."""
        from nicegui import run as _run

        from dsql_migrator.ui.schema_conversion_report import conversion_report_download

        progress: list = []
        _safe_post_await_ui(
            request.client,
            lambda: progress.append(
                ui.notification(
                    request.message,
                    type="ongoing",
                    position="top",
                    spinner=True,
                    timeout=None,
                )
            ),
        )
        try:
            return await _run.io_bound(conversion_report_download, request.inputs, request.fmt)
        except Exception as exc:  # noqa: BLE001 - told to the operator, logged in full
            logger.exception("The Schema Conversion report could not be built")
            failure = _report_failure(exc)
            _safe_post_await_ui(request.client, lambda: ui.notify(failure, type="negative"))
            return None
        finally:
            for handle in progress:
                _safe_post_await_ui(request.client, handle.dismiss)

    async def apply_object_confirmed(object_name: str) -> None:
        """Apply one object inline; for REPLACE, confirm via dialog first.

        In SKIP mode this is the inline per-object apply (no page rebuild). In
        REPLACE mode it opens the action-time confirmation dialog for just this
        object; on confirm it sets the one-shot confirmation, applies inline, and
        refreshes so the per-object result reflects the new state.
        """
        if _cdc_blocks_apply():
            return
        from nicegui import context as _ctx

        # Capture the client now so the post-apply refresh can re-enter a valid
        # context even if the triggering slot is torn down during the slow apply.
        client = _ctx.client
        edited = conv_state.get_edited_target_ddl(object_name) is not None
        # Whether the target's answer is known: no checker (no target snapshot, or one of
        # another endpoint) or a failed check leaves it unknown, which is not "missing".
        existence_known = existence_checker is not None
        try:
            exists = existence_checker is not None and existence_checker.object_exists(
                object_name
            )
        except Exception as exc:  # noqa: BLE001 - existence check must never break apply
            logger.debug("existence_checker failed for %s: %r", object_name, exc)
            exists = False
            existence_known = False

        def _object_units() -> "list[ApplyObject]":
            # This object's apply units: what its REPLACE drops (and pre-drops for).
            _inv = _inventory()
            if _inv is None:
                return []
            return [obj for obj in _all_apply_objects(_inv) if obj.object_name == object_name]

        # Applying an EDITED object that already exists requires REPLACE: SKIP would
        # skip it and silently drop the edit (the target keeps its old DDL). Route
        # such an apply through the REPLACE confirmation even when the global mode is
        # SKIP, so the user's change lands after they confirm the drop + recreate.
        if _apply_should_replace(apply_mode=conv_state.apply_mode, edited=edited):

            def _confirmed() -> object:
                async def _run() -> None:
                    prev_mode = conv_state.apply_mode
                    conv_state.apply_mode = ApplyMode.REPLACE
                    conv_state.replace_confirmed = True
                    try:
                        await apply_object_inline(object_name)
                    finally:
                        conv_state.replace_confirmed = False
                        conv_state.apply_mode = prev_mode
                    _safe_post_await_ui(client, _refresh_view)

                return _run()

            _one = _object_units()
            _tables, _views = replace_table_names(_one), replace_view_names(_one)
            # A REPLACE of a view also drops the lower-case copy an earlier version left.
            _copy = _check_old_copy(existence_checker, object_name)
            _copies = _view_copies(_views)
            # The triggers its DROP TABLE (or DROP VIEW) takes, read fresh: not for one the
            # target is known not to hold, but for one whose existence is unknown (DROP ... IF
            # EXISTS takes it, and its triggers, if it is there), or whose lower-case copy
            # may be there (the snapshot may be older than it, and the drop looks live).
            _read = exists or not existence_known or bool(_copies)
            found, writers = await asyncio.gather(
                _replaced_triggers(
                    _tables if _read else (), _views if _read else (),
                    _copies if _read else {},
                ),
                _cdc_writers(_tables),
            )
            detail = replace_confirmation_message(
                ([object_name] if exists else [])
                + ([f"{_copy} (the old copy of {object_name})"] if _copy else []),
                # The per-object path pre-drops too (the seam lives inside
                # run_schema_apply), so it must disclose the same set. Built from THIS
                # object's apply units.
                _foreign_keys_to_predrop(_one) if _one else (),
                triggers=found,
                views=[*_views, *_copies],
                replaces_table=bool(_tables),
                view_copies=_copies,
            )
            # Through the client captured before the read: the clicked slot may be gone.
            _safe_post_await_ui(
                client,
                lambda: _open_replace_dialog(
                    detail, _confirmed, _replaced_trigger_definitions(found),
                    writers=writers, in_use=_tables_in_use(_tables),
                ),
            )
            return
        # Global SKIP mode, unedited object that ALREADY EXISTS on the target: don't
        # silently skip (the user can't tell the apply did nothing, and can't reach
        # REPLACE from here). Ask explicitly whether to Replace (drop + recreate) or
        # Skip. This is the case where a user reverting a choice (e.g. composite -> keep
        # integer PK) expects the target to change but SKIP would leave it as-is.
        if exists:

            def _on_replace() -> object:
                async def _run() -> None:
                    prev_mode = conv_state.apply_mode
                    conv_state.apply_mode = ApplyMode.REPLACE
                    conv_state.replace_confirmed = True
                    try:
                        await apply_object_inline(object_name)
                    finally:
                        conv_state.replace_confirmed = False
                        conv_state.apply_mode = prev_mode
                    _safe_post_await_ui(client, _refresh_view)

                return _run()

            def _on_skip() -> object:
                async def _run() -> None:
                    await apply_object_inline(object_name)
                    _safe_post_await_ui(client, _refresh_view)

                return _run()

            # The triggers Replace's DROP TABLE (or DROP VIEW) takes, read fresh.
            _units = _object_units()
            _views = replace_view_names(_units)
            _copies = _view_copies(_views)
            _tables = replace_table_names(_units)
            found, writers = await asyncio.gather(
                _replaced_triggers(_tables, _views, _copies), _cdc_writers(_tables)
            )
            old_copy = _check_old_copy(existence_checker, object_name)
            # Through the client captured before the read: the clicked slot may be gone.
            _safe_post_await_ui(
                client,
                lambda: _open_conflict_dialog(
                    object_name, _on_replace, _on_skip, old_copy=old_copy, triggers=found,
                    view_copies=_copies, writers=writers, in_use=_tables_in_use(_tables),
                ),
            )
            return
        # Object does not exist yet: a plain CREATE, no conflict to resolve.
        await apply_object_inline(object_name)
        # SKIP mode applies inline (no page rebuild for scroll/expansion), but the
        # Apply results panel and the Target browser still need to reflect the new
        # state, so re-render once after the apply (mirrors the REPLACE path). Run it
        # in the captured client so a slot torn down during the slow apply can't crash.
        _safe_post_await_ui(client, _refresh_view)

    def content(refresh: Callable[[], None]) -> None:
        status = get_status(session.workflow, WorkflowStep.SCHEMA_CONVERSION)
        inventory = _inventory()
        # Record the live refresh callback so deferred handlers (the REPLACE
        # confirm dialog and the bulk runner shared with the sidebar Run) can
        # re-render the screen after they act.
        conv_state.refresh_view = refresh

        with ui.column().classes("w-full gap-3"):
            ui.label(
                "Browse the source objects, compare each object's source DDL with "
                "the converted target DDL, choose how to handle existing target "
                "objects, then apply the conversion."
            ).classes("text-sm text-gray-500")

            if inventory is None:
                render_notice(
                    ui,
                    tone="warning",
                    header="Run Step 1 first",
                    body=(
                        "No source inventory yet. Run Step 1 (Evaluation) to "
                        "introspect the source schema."
                    ),
                )
                return

            if render_conversion_wait(
                ui, refresh, conv_state, inventory, _source_type(), converter,
                conv_state.edited_target_ddls,
            ):
                return

            # "Skip conversion" path: when the target schema is already prepared
            # (conversion applied in a prior session or out of band), the user
            # can skip this step. Marking it Done unlocks Data Migration (which is
            # gated on this step being Done). No requirement that every source
            # table exist on the target -- Data Migration only loads the tables
            # that actually have a target table, so a partial schema is fine.
            def skip_schema_conversion() -> None:
                session.set_workflow(
                    with_status(
                        session.workflow,
                        WorkflowStep.SCHEMA_CONVERSION,
                        StepStatus.DONE,
                    )
                )
                session.set_schema_conversion_skipped(True)
                ui.notify(  # type: ignore[attr-defined]
                    "Schema Conversion skipped. Continue to Data Migration -- it "
                    "will load only the tables that already exist on the target.",
                    type="positive",
                )
                # Jump straight to Data Migration when a navigation hook is wired;
                # otherwise just refresh (the step is now unlocked).
                if on_continue_to_data_migration is not None:
                    on_continue_to_data_migration()
                else:
                    refresh()

            # When CDC is already streaming into the target, applying conversion is
            # blocked (the sink is writing the tables; DDL is not replicated). Make
            # the block a persistent, actionable notice at the top of the step --
            # not just the on-Apply toast -- because Data Migration (where CDC is
            # stopped) is prerequisite-locked behind this step, so the only path
            # forward is to Skip (the schema is already applied), which both
            # continues and unlocks Data Migration to stop CDC there if needed.
            cdc_active = _cdc_apply_is_blocked(cdc_active_check)
            # "There was a pipeline, and nothing has checked since this session began."
            # The block above cannot see a restored session's CDC (see
            # ``cdc_evidence_unverified``), so without this the screen is SILENT while the
            # stream runs. A warning, not a block: names left behind by an out-of-band
            # teardown would otherwise trap the operator forever.
            cdc_unverified = (
                not cdc_active and _cdc_apply_is_blocked(cdc_unverified_check)
            )
            # An apply that finished the step leaves nothing to skip; the two warnings stay.
            applied = status is StepStatus.DONE and not session.schema_conversion_skipped
            if cdc_active or cdc_unverified or not applied:
                with ui.card().classes("w-full"):
                    if cdc_active:
                        render_notice(
                            ui,
                            tone="warning",
                            header=CDC_APPLY_BLOCK_HEADER,
                            body=CDC_APPLY_BLOCK_BODY,
                        )
                    elif cdc_unverified:
                        render_notice(
                            ui,
                            tone="warning",
                            header=CDC_APPLY_UNVERIFIED_HEADER,
                            body=CDC_APPLY_UNVERIFIED_BODY,
                        )
                    else:
                        render_notice(
                            ui,
                            tone="info",
                            header="Schema already prepared?",
                            body=(
                                "If the target tables already exist (conversion applied "
                                "earlier or out of band), skip this step to unlock Data "
                                "Migration. Data Migration loads only the tables that "
                                "have a target table, so not every source table needs "
                                "to exist."
                            ),
                        )
                    ui.button(
                        "Skip conversion & continue to Data Migration",
                        on_click=skip_schema_conversion,
                        icon="skip_next",
                    ).props("outline")

            def get_conversion() -> SchemaConversionResult:
                return _conversion(inventory, noted=True)

            eval_result = eval_state.result
            # A catalog read from a DIFFERENT cluster must not be browsed as if it were
            # this one: nothing on this screen names the cluster it is showing, so the
            # operator had no cue at all. Kept as a pair so the notice can name both
            # endpoints -- silently emptying the panel would send them to the existing
            # "Run Step 1 (Evaluation)" empty state, which is the wrong advice (a target
            # refresh is enough).
            _stale_target = (
                (eval_result.target_endpoint, session.target_config.cluster_endpoint)
                if target_inventory_is_stale(
                    eval_result, getattr(session, "target_config", None)
                )
                else None
            )
            target_inventory = (
                eval_result.target_inventory
                if eval_result is not None and _stale_target is None
                else None
            )
            # Resolve the existence checker: prefer the explicitly injected one
            # (tests), otherwise build one from the target inventory (which is
            # available after Evaluation's target browse or a "Refresh target").
            # This enables the per-object Apply to detect existing tables and show
            # the Replace/Skip dialog.
            nonlocal existence_checker
            # Rebuild the DERIVED checker whenever the target snapshot changes (a refresh
            # replaces target_inventory); never touch an injected one. Binding only when
            # None left the checker pinned to the first snapshot, so existence verdicts went
            # stale after a "Refresh target".
            if (
                not existence_checker_injected
                and target_inventory is not None
                and (
                    _derived_checker_state.get("snapshot") is not target_inventory
                    or _derived_checker_state.get("inventory") is not inventory
                )
            ):
                # Keyed on the source inventory too: which names are views decides the
                # kind a target object must have to count.
                from dsql_migrator.core.schema_applier import converted_names

                existence_checker = _InventoryExistenceChecker(
                    target_inventory,
                    view_names=[view.name for view in inventory.views],
                    legacy_indexes=converted_names(
                        (), get_conversion().index_renames
                    ).legacy_indexes,
                )
                _derived_checker_state["snapshot"] = target_inventory
                _derived_checker_state["inventory"] = inventory
            elif not existence_checker_injected and target_inventory is None:
                # Explicitly DROP the derived checker. The branch above only ever
                # replaced it, so a stale/absent inventory left the nonlocal serving the
                # previous cluster's existence verdicts -- "exists on target" labels and
                # a Replace/Skip prompt for objects that are not on the connected
                # cluster at all.
                existence_checker = None
                _derived_checker_state["snapshot"] = None
            # AI candidates: the objects the assessment flagged MANUAL/UNSUPPORTED,
            # and only while AI is usable (_render_preview_expansion adds the objects
            # the conversion could not convert). AI help is the AI DBA chat, per object
            # rather than a separate section, and a reply becomes an object's target
            # DDL only through the chat's "Use as target DDL", as an edit.
            assessment = (
                eval_result.assessment if eval_result is not None else None
            )
            ai_candidates = (
                set(ai_candidate_object_names(assessment))
                if assessment is not None and ai_is_usable(session)
                else set()
            )
            async def refresh_source() -> None:
                """Re-introspect the source DB and refresh the source tree."""
                from nicegui import run as _run

                from dsql_migrator.ui.evaluation import (
                    _default_introspector_factory,
                    rebase_refresh,
                    session_source_label,
                    with_refreshed_catalogs,
                )

                if not session.has_source():
                    ui.notify(  # type: ignore[attr-defined]
                        "Source connection not configured.", type="negative"
                    )
                    return
                source_conn = session.source_config
                assert source_conn is not None
                # The result this refresh replaces, taken BEFORE the read: an Evaluation
                # (or a Start over) that lands while the catalog is read is newer, and the
                # step-aside below has to cover the whole read, not just the re-grade.
                old_result = eval_state.result
                if old_result is None:
                    ui.notify(  # type: ignore[attr-defined]
                        "Run Step 1 (Evaluation) first to introspect the schema.",
                        type="warning",
                    )
                    return
                # Of the config being read, now: another source tested on Connect while
                # the read runs must not lend its name to this inventory.
                source_label = session_source_label(session)
                introspector = _default_introspector_factory(session.source_password)
                try:
                    new_inventory = await _run.io_bound(
                        introspector.introspect, source_conn
                    )
                except Exception as exc:  # noqa: BLE001
                    ui.notify(  # type: ignore[attr-defined]
                        "Could not refresh source: "
                        + source_error_text(exc, source_conn, session.source_password),
                        type="negative",
                    )
                    return
                vanished = list(getattr(introspector, "last_vanished", None) or [])
                # The assessment and the name conflicts are recomputed from the re-read
                # inventory -- graded by the engine it was just read with -- off the event
                # loop (it scales with the schema); every other field is copied. Applied
                # only over the result it was computed from: an Evaluation that finished
                # while this ran is newer, and must not be overwritten. A target re-browse
                # that landed meanwhile (Generate's, the post-Apply one) is no reason to
                # throw this read away: it is applied over that.
                applied = await rebase_refresh(
                    eval_state,
                    old_result,
                    "inventory",
                    lambda base: _run.io_bound(
                        with_refreshed_catalogs,
                        base,
                        inventory=new_inventory,
                        target_inventory=base.target_inventory,
                        target_endpoint=base.target_endpoint,
                        source_type=source_conn.source_type,
                        vanished=vanished,
                        source_label=source_label,
                    ),
                )
                if not applied:
                    from dsql_migrator.ui.evaluation import refresh_stepped_aside_text

                    stepped_aside = refresh_stepped_aside_text(eval_state)
                    if stepped_aside:
                        ui.notify(stepped_aside, type="warning")  # type: ignore[attr-defined]
                    refresh()
                    return
                ui.notify("Source browser refreshed.", type="positive")  # type: ignore[attr-defined]
                refresh()

            async def refresh_target(*, announce: bool = True) -> None:
                """Re-introspect the target DSQL catalog and refresh the tree.

                ``announce=False`` is used when this runs as a STEP of another action
                (Generate re-browses first, so the diffs' "exists on target" verdicts are
                current): there the "Target browser refreshed." toast and the extra
                re-render are noise, because the caller renders once it has committed its
                own state. The manual refresh button keeps both.
                """
                from nicegui import run as _run

                from dsql_migrator.ui.evaluation import (
                    _default_target_browser_factory,
                    rebase_refresh,
                    with_refreshed_catalogs,
                )

                if not session.has_target():
                    ui.notify(  # type: ignore[attr-defined]
                        "Target connection not configured.", type="negative"
                    )
                    return
                target_conn = session.target_config
                assert target_conn is not None
                # Taken before the browse, so the step-aside covers the whole read.
                old_result = eval_state.result
                browser = _default_target_browser_factory(session.aws_profile)
                try:
                    new_target = await _run.io_bound(browser.browse, target_conn)
                except Exception as exc:  # noqa: BLE001
                    conv_state.pending_target_refresh = False
                    ui.notify(  # type: ignore[attr-defined]
                        f"Could not refresh target: {exc}", type="negative"
                    )
                    return
                if new_target is None:
                    # The screen was left or redrawn during the read, which cancels it (see
                    # rebase_refresh). A refresh after an Apply stays pending for the next draw.
                    raise asyncio.CancelledError
                # The target catalog just changed, so drop the cached applier (its browsed
                # existence snapshot is now stale) -- the next apply rebuilds and re-browses.
                _applier_cache.clear()
                # None: applied (or nothing to apply); text: stepped aside, say so ('' after
                # Start over, when there is nothing to speak of).
                stepped_aside: Optional[str] = None
                if old_result is not None:
                    # Never over a newer Evaluation that finished while this ran; over a
                    # source refresh that landed meanwhile, applied on top of it (so
                    # Generate's diffs never fall back to the older target catalog).
                    applied = await rebase_refresh(
                        eval_state,
                        old_result,
                        "target_inventory",
                        lambda base: _run.io_bound(
                            with_refreshed_catalogs,
                            base,
                            inventory=base.inventory,
                            target_inventory=new_target,
                            # Re-stamp: this catalog was just read from the CURRENT
                            # cluster, so without it the pair would stay flagged stale
                            # forever and the refresh would fix nothing.
                            target_endpoint=target_conn.cluster_endpoint,
                        ),
                    )
                    stepped_aside = None if applied else ""
                    if stepped_aside is not None:
                        from dsql_migrator.ui.evaluation import refresh_stepped_aside_text

                        stepped_aside = refresh_stepped_aside_text(eval_state) or ""
                conv_state.pending_target_refresh = False
                if announce:
                    if stepped_aside is None:
                        ui.notify("Target browser refreshed.", type="positive")  # type: ignore[attr-defined]
                    elif stepped_aside:
                        ui.notify(stepped_aside, type="warning")  # type: ignore[attr-defined]
                    refresh()

            # Shared AI chat drawer (same component/look as the Evaluation
            # screen), opened per object to chat about converting it. Advisory
            # only: the user reads/copies SQL and pastes it into the object's
            # editor (no auto-adopt, since a reply can contain several illustrative
            # SQL blocks that must not all be applied).
            # Per-object AI conversion help deep-links into the persistent app-wide
            # AI panel. None when the panel is not wired (open_ai_scope is None) or AI
            # is off, in which case the object row shows the disabled affordance.
            def open_conversion_chat(
                object_name: str,
                source_ddl: str,
                deterministic: str,
                note: "Optional[ConversionWarning]" = None,
            ) -> None:
                if open_ai_scope is None or not ai_is_usable(session):
                    return
                # The screen's one engine read (a restored session has no source_config).
                engine = source_engine_word(_source_type())

                def strategist_now() -> AssessmentStrategist:
                    # Resolved per SEND, not when the scope opens: the app-wide panel
                    # keeps this streamer while the scope stays open, so a strategist
                    # built here would keep answering -- and latching denials -- with the
                    # Bedrock model / region / AWS profile of THIS moment after the
                    # operator switched to a verified one.
                    return AssessmentStrategist(
                        session.ai_assist, aws_profile=session.aws_profile,
                        source_engine=engine,
                    )

                # An object no reply can become the target DDL of gets no footer button, so
                # the chat is told -- its answer says what to do instead.
                system = build_conversion_chat_system(
                    object_name, source_ddl, deterministic, source_engine=engine
                ) + conversion_chat_note(object_name, deterministic)

                def _conversion_streamer(messages, on_delta):
                    # With the shared read-only tools, the chat can look up the real
                    # source structure / converted DDL / target schema and answer
                    # wider-migration questions; without them it stays a plain chat.
                    if ai_tools is not None and ai_tool_execute is not None:
                        return strategist_now().tool_chat(
                            system, messages, on_delta,
                            tools=ai_tools, execute=ai_tool_execute,
                        )
                    return strategist_now().stream_chat(system, messages, on_delta)

                # A per-NOTE icon passes its warning -> a distinct scope + a question
                # about THAT specific issue (mirrors Evaluation's per-finding chat); the
                # object-level fallback (note None) keeps the whole-object walkthrough.
                if note is not None:
                    scope_id = f"schema_conversion:{object_name}:{_note_scope_key(note)}"
                    subtitle = _note_subtitle(object_name, note)
                    seed = _conversion_note_question(object_name, note)
                else:
                    scope_id = f"schema_conversion:{object_name}"
                    subtitle = f"{object_name}"
                    seed = (
                        f"How should I convert {object_name} to Aurora DSQL? "
                        "Walk me through the DDL changes."
                    )

                # "Use as target DDL" footer: closes the advisory loop chat-natively. One
                # click merges the reply's statements for THIS object into its current
                # target DDL (adopt_ddl_from_reply: denylist-checked, the rest of the script
                # kept), so an AI fix flows into the editor -> Apply instead of
                # hand-copying. Shown exactly when that yields a script -- the same check
                # as the click -- so the button never refuses what it offered. It IS the
                # explicit human approval (Property 13); nothing is written to the target
                # here -- Apply still does.
                def _adoption(md: str) -> DdlAdoption:
                    return adopt_ddl_from_reply(
                        md,
                        object_name,
                        deterministic,
                        conv_state.get_edited_target_ddl(object_name),
                        index_renames=_conversion(inventory).index_renames.get(object_name),
                    )

                def _footer_visible(md: str) -> bool:
                    return _adoption(md).script is not None

                def _use_as_target_ddl(md: str) -> None:
                    adoption = _adoption(md)
                    if adoption.script is None:
                        ui.notify(adoption.notice, type="warning")  # type: ignore[attr-defined]
                        return
                    conv_state.set_edited_target_ddl(object_name, adoption.script)
                    # The operator may have turned the page, or closed it, since they asked.
                    conv_state.object_to_show = object_name
                    ui.notify(adoption.notice, type="positive")  # type: ignore[attr-defined]
                    refresh()

                open_ai_scope(
                    scope_id=scope_id,
                    title="AI DBA",
                    subtitle=subtitle,
                    chip=f"Schema conversion · {object_name}",
                    seed_question=seed,
                    streamer=_conversion_streamer,
                    footer_label="Use as target DDL",
                    footer_visible=_footer_visible,
                    footer_action=_use_as_target_ddl,
                )

            # Opener for the "re-create the objects not migrated" chat, shown on the
            # banner listing the triggers/routines/events this tool does not migrate. It
            # deep-links AI DBA seeded to NAME each object (via list_unsupported_objects)
            # and say how to re-create each one on Aurora DSQL (PL/pgSQL for a trigger or
            # routine, an external scheduler for an event) -- turning the banner's bare
            # counts into actionable guidance. Requires the shared tools; when AI is off
            # (or the panel is not wired) no opener is passed and the banner has no button.
            def open_reimplementation_chat() -> None:
                if open_ai_scope is None or not ai_is_usable(session):
                    return
                # The screen's one engine read (a restored session has no source_config).
                engine = source_engine_word(_source_type())

                def strategist_now() -> AssessmentStrategist:
                    # Per SEND, like open_conversion_chat's (see there).
                    return AssessmentStrategist(
                        session.ai_assist, aws_profile=session.aws_profile,
                        source_engine=engine,
                    )

                system = build_reimplementation_chat_system(source_engine=engine)

                def _reimpl_streamer(messages, on_delta):
                    if ai_tools is not None and ai_tool_execute is not None:
                        return strategist_now().tool_chat(
                            system, messages, on_delta,
                            tools=ai_tools, execute=ai_tool_execute,
                        )
                    return strategist_now().stream_chat(system, messages, on_delta)

                open_ai_scope(
                    scope_id="schema_conversion:reimplement",
                    title="AI DBA",
                    subtitle="Re-create objects not migrated",
                    chip="Schema conversion · objects not migrated",
                    seed_question=not_migrated_seed_question(engine),
                    streamer=_reimpl_streamer,
                )

            with ui.card().classes("w-full"):
                _render_browser_and_preview(
                    ui,
                    inventory,
                    get_conversion,
                    conv_state,
                    existence_checker,
                    refresh,
                    target_inventory=target_inventory,
                    ai_candidates=ai_candidates,
                    on_apply_object=apply_object_confirmed,
                    cdc_only=(
                        data_migration_state is not None
                        and getattr(data_migration_state(), "migration_type", None)
                        is MigrationType.CDC_ONLY
                    ),
                    on_export_report=export_conversion_report,
                    on_refresh_source=refresh_source,
                    on_refresh_target=refresh_target,
                    on_sync_target=lambda: refresh_target(announce=False),
                    on_ai_chat=(
                        open_conversion_chat
                        if ai_is_usable(session)
                        else None
                    ),
                    on_reimplement_chat=(
                        open_reimplementation_chat
                        if ai_is_usable(session)
                        else None
                    ),
                    # Freeze the source selection while an apply is in flight: the
                    # worker already holds a fixed object list, so re-ticking cannot
                    # change what it writes and would only desynchronize the screen
                    # from the target.
                    apply_in_progress=status is StepStatus.IN_PROGRESS,
                    # Wire the AI activity feed so Generate posts its summary event
                    # (on_generate lives in this helper, not the builder scope).
                    ai_post_event=ai_post_event,
                    source_type=_source_type(),
                    stale_target=_stale_target,
                    select_all_at_first=status is StepStatus.NOT_STARTED,
                )

            def apply_all() -> None:
                # Co-located with the apply settings (mode/confirmation) so the
                # action lives where it is configured. Applies the full converted
                # scope -- identical to the step's Run button. ``runner`` (the
                # bulk apply) refreshes the view ITSELF: SKIP submits and refreshes
                # to show progress; REPLACE opens its confirm dialog and refreshes
                # on confirm. We must NOT refresh here, or it would tear down the
                # REPLACE confirm dialog the instant it opens.
                #
                # Defensive gate: this card applies the GENERATED, reviewed DDL, so it
                # is a no-op before "Generate DDL for selected" has been run (the button
                # is disabled then, but guard the handler too so it can never apply an
                # un-reviewed scope -- e.g. right after Start over clears the generated
                # scope). The sidebar Run keeps its own ticked-scope behavior.
                if conv_state.generated_node_ids is None:
                    ui.notify(  # type: ignore[attr-defined]
                        "Generate the DDL for your selected objects first "
                        "(\"Generate DDL for selected\" above).",
                        type="warning",
                    )
                    return
                runner()

            apply_count = len(_all_apply_objects(inventory))
            generated = conv_state.generated_node_ids is not None
            with ui.card().classes("w-full"):
                _render_apply_controls(
                    ui,
                    conv_state,
                    refresh,
                    on_apply_all=apply_all,
                    table_count=apply_count,
                    in_progress=status is StepStatus.IN_PROGRESS,
                    generated=generated,
                )

                error = conv_state.error
                if error and status is not StepStatus.IN_PROGRESS:
                    render_notice(
                        ui,
                        tone="error",
                        header="Schema apply failed",
                        body=error,
                    )

                def draw_results() -> None:
                    results = conv_state.apply_results
                    if results is not None:
                        _render_apply_results(
                            ui,
                            results,
                            on_retry_failed=retry_failed,
                            in_progress=status is StepStatus.IN_PROGRESS,
                            list_has_filter=generated and apply_count > OBJECTS_PER_PAGE,
                        )

                if status is StepStatus.IN_PROGRESS:
                    show_progress = _render_apply_progress(ui, conv_state, draw_results)
                    _install_poll_timer(
                        ui, job_manager, session, conv_state, refresh, show_progress
                    )
                else:
                    draw_results()

                if conv_state.apply_results is not None:
                    ui.label(  # type: ignore[attr-defined]
                        "Newly created objects are reflected in the Target "
                        "(Aurora DSQL) browser above; use its refresh icon to "
                        "refresh again."
                    ).classes("text-xs text-gray-500")
                    # Make the applied set's exclusion of foreign keys explicit, so a
                    # target with zero FKs right after Apply reads as "deferred by
                    # design" rather than "silently dropped". The FK ADD CONSTRAINTs
                    # are a post-load pass (Full Load end / CDC cut over), never part
                    # of Schema Apply (the concurrent bulk load has no
                    # parent-before-child ordering). Only meaningful while FKs are
                    # preserved; when stripped there is nothing deferred to explain.
                    if conv_state.preserve_foreign_keys:
                        render_notice(
                            ui,
                            tone="info",
                            header=(
                                "Foreign keys are applied by a separate action, not here"
                            ),
                            body=(
                                "Preserved foreign keys are intentionally NOT in this "
                                "apply. You apply them YOURSELF with the "
                                "\"Apply foreign keys\" button — on Data Migration once "
                                "the load finishes, or at cut over for a CDC migration. "
                                "Each key is then added at once and enforces every new "
                                "write, and Aurora DSQL validates the rows already loaded "
                                "in the background. A target with no foreign keys "
                                "immediately after Schema Apply is expected, not a failure."
                            ),
                        )

                # Auto-refresh the target browser once after a successful apply so
                # newly created objects appear without a manual refresh. refresh_target
                # clears the flag when its read has ended, and it runs on a one-shot
                # timer because it is async (a live target browse).
                if conv_state.pending_target_refresh and session.has_target():
                    ui.timer(  # type: ignore[attr-defined]
                        0.1, refresh_target, once=True, immediate=False
                    )

    return content, runner


def _render_apply_progress(
    ui: object, conv_state: SchemaConversionState, draw_results: Callable[[], None]
) -> Callable[[], None]:
    """Render the running apply: its count, bar, current object and results so far.

    Returns the update the poll makes, in place: re-rendering the step twice a second would
    close an editor the operator types in, and costs time for the whole app. The elements
    are created even before the worker has counted its objects, so there is always something
    to update. ``draw_results`` draws the results table, again each time an object finishes.
    """
    with ui.row().classes("items-center gap-2"):  # type: ignore[attr-defined]
        ui.spinner(size="sm")  # type: ignore[attr-defined]
        count_label = ui.label("").classes("text-sm text-gray-500")  # type: ignore[attr-defined]
    bar = (
        ui.linear_progress(value=0, show_value=False)  # type: ignore[attr-defined]
        .props("instant-feedback")
        .classes("w-full")
    )
    current_label = ui.label("").classes("text-xs text-gray-500")  # type: ignore[attr-defined]
    current_label.set_visibility(False)
    results_box = ui.column().classes("w-full")  # type: ignore[attr-defined]
    drawn: Optional[int] = None

    def update() -> None:
        nonlocal drawn
        done, total = conv_state.apply_done, conv_state.apply_total
        count_label.set_text(apply_progress_text(done, total))
        bar.set_visibility(total > 0)
        bar.set_value(done / total if total else 0)
        current = conv_state.apply_current
        if current is not None:  # None between two objects: the last one stays shown
            current_label.set_text(f"Currently applying: {current}")
            current_label.set_visibility(True)
        if done == drawn:
            return
        if drawn is not None:
            results_box.clear()  # type: ignore[attr-defined]
        drawn = done
        results_box.set_visibility(conv_state.apply_results is not None)  # type: ignore[attr-defined]
        with results_box:  # type: ignore[attr-defined]
            draw_results()

    update()
    return update


def _install_poll_timer(
    ui: object,
    job_manager: JobManager,
    session: object,
    conv_state: SchemaConversionState,
    refresh: Callable[[], None],
    show_progress: Callable[[], None] = lambda: None,
) -> None:
    """Poll the running apply job: ``show_progress`` while it runs, and finalize the step
    status when it ends."""
    job_id = conv_state.job_id
    if job_id is None:
        return

    def poll() -> None:
        try:
            job = job_manager.get_status(job_id)
        except JobNotFoundError:
            # The job manager no longer knows this job (its record was dropped). A bare return
            # here left the step IN_PROGRESS for the rest of the session -- spinner up, Apply
            # locked -- since only a restart triggers the reconcile in
            # ``session_persistence``. Settle it here as that reconcile does (Validation's
            # poll does the same): no record means the outcome is unknown, so FAILED with
            # the re-run advice, which re-enables the Apply controls; the apply is
            # idempotent per object, so re-running it is safe.
            conv_state.set_error(
                "The apply job record was lost, so this screen cannot tell whether the "
                "apply finished. Objects it created are already on the target. Re-run the "
                'apply to finish the rest; with "Skip if exists" it leaves existing objects '
                "untouched."
            )
            session.set_workflow(  # type: ignore[attr-defined]
                with_status(
                    session.workflow,  # type: ignore[attr-defined]
                    WorkflowStep.SCHEMA_CONVERSION,
                    StepStatus.FAILED,
                )
            )
            refresh()
            return
        mapped = job_status_to_step_status(job.status)
        if mapped is None:
            show_progress()
            return
        if mapped is StepStatus.FAILED:
            error = job_manager.get_error(job_id) or "Schema apply failed."
            reason = error.removeprefix(f"{SchemaApplyRefusedError.__name__}: ")
            if reason != error and conv_state.before_apply is not None:
                # The target did not change, so what the step had still holds: a Done step
                # keeps Data Migration open, where the refusal sends the user.
                mapped, skipped, results = conv_state.before_apply
                session.set_schema_conversion_skipped(skipped)  # type: ignore[attr-defined]
                if results is not None:
                    conv_state.set_apply_results(results)
                if mapped is not StepStatus.DONE:
                    reason += (
                        ' To open Data Migration, choose "Skip conversion & continue to Data '
                        'Migration" above.'
                    )
            conv_state.set_error(reason)
        elif mapped is StepStatus.DONE:
            # Request a one-shot target-browser refresh when the apply created at
            # least one object, so newly created objects show without the user
            # having to click the target refresh icon.
            results = conv_state.apply_results or []
            if any(item.status is ObjectApplyStatus.CREATED for item in results):
                conv_state.pending_target_refresh = True
        session.set_workflow(  # type: ignore[attr-defined]
            with_status(
                session.workflow,  # type: ignore[attr-defined]
                WorkflowStep.SCHEMA_CONVERSION,
                mapped,
            )
        )
        refresh()

    ui.timer(_POLL_INTERVAL_SECONDS, poll)  # type: ignore[attr-defined]


def _not_migrated_counts(inventory: SourceInventory) -> dict:
    """How many of each source object kind this tool does not migrate.

    ``triggers`` and ``routines`` are re-created by hand on Aurora DSQL, which supports
    triggers and SQL / PL/pgSQL functions and procedures. ``truncate_triggers`` (a
    PostgreSQL trigger that fires on TRUNCATE, marked by the collector) are re-created by
    hand too, as statement-level DELETE triggers: Aurora DSQL has no TRUNCATE.
    ``off_triggers`` (disabled or replica-only on a PostgreSQL source, whatever they fire
    on) are left out: they do nothing for the application there.
    ``unsupported_routines`` (a PostgreSQL aggregate, window function, or function or
    procedure in a language other than SQL or PL/pgSQL, marked by the collector) and
    ``events`` have no Aurora DSQL form. The three trigger counts are disjoint, and so are ``routines`` and ``unsupported_routines``."""
    off_triggers = sum(
        1 for trigger in inventory.triggers if getattr(trigger, "source_state", None)
    )
    truncate_triggers = sum(
        1 for trigger in inventory.triggers
        if getattr(trigger, "unsupported_kind", None)
        and not getattr(trigger, "source_state", None)
    )
    unsupported_routines = sum(
        1 for routine in inventory.routines if getattr(routine, "unsupported_kind", None)
    )
    return {
        "triggers": len(inventory.triggers) - truncate_triggers - off_triggers,
        "truncate_triggers": truncate_triggers,
        "off_triggers": off_triggers,
        "routines": len(inventory.routines) - unsupported_routines,
        "unsupported_routines": unsupported_routines,
        "events": len(inventory.events),
    }


def _not_migrated_parts(counts: dict) -> list[str]:
    """``counts`` (:func:`_not_migrated_counts`, or a stored event's data) as the
    "2 trigger(s), 1 stored routine(s)" phrases, zero counts left out."""
    parts: list[str] = []
    for key, noun in (
        ("triggers", "trigger(s)"),
        ("truncate_triggers", "TRUNCATE trigger(s)"),
        ("off_triggers", "disabled or replica-only trigger(s)"),
        ("routines", "stored routine(s)"),
        ("unsupported_routines", "routine(s) with no Aurora DSQL form"),
        ("events", "event(s)"),
    ):
        count = int(counts.get(key, 0) or 0)
        if count:
            parts.append(f"{count} {noun}")
    return parts


def _recreated_kinds(counts: dict) -> str:
    """"triggers and routines", "triggers" or "routines": the kinds in ``counts`` that
    are re-created by hand on Aurora DSQL ("" when there are none)."""
    return " and ".join(
        noun for noun in ("triggers", "routines") if int(counts.get(noun, 0) or 0)
    )


def not_migrated_notice(
    inventory: SourceInventory, *, is_postgres: bool
) -> Optional[tuple[str, str]]:
    """``(header, body)`` of the banner over the generated DDL naming the source objects
    this tool does not migrate (so they are not listed below it), or ``None`` when there
    are none.

    The body says what to do with each kind, in the words Evaluation's findings use: a
    trigger or routine is re-created by hand (a MySQL one rewritten in PL/pgSQL, a
    PostgreSQL one from its definition), a TRUNCATE trigger as a statement-level DELETE
    trigger that acts only on the deletes that empty the table (one that only refuses
    TRUNCATE needs none), any trigger only after the data load; a trigger that is disabled or
    replica-only on the source is left out; an aggregate or window
    function, a routine in a language other than SQL or PL/pgSQL, and an event have no
    Aurora DSQL form."""
    counts = _not_migrated_counts(inventory)
    parts = _not_migrated_parts(counts)
    if not parts:
        return None
    body = f"{', '.join(parts)} are not shown below: this tool does not migrate them."
    recreated = _recreated_kinds(counts)
    if recreated:
        body += (
            " Aurora DSQL supports triggers, and functions and procedures in SQL or "
            "PL/pgSQL, so "
            + (
                f"re-create the {recreated} on the target by hand from their definitions."
                if is_postgres
                else f"rewrite the {recreated} in PL/pgSQL and create them on the target "
                "by hand."
            )
        )
    if counts["truncate_triggers"]:
        body += (
            " Aurora DSQL has no TRUNCATE: put a TRUNCATE trigger's logic in a "
            "statement-level DELETE trigger that acts only on the deletes that empty the "
            "table (a DELETE trigger fires on every DELETE). A TRUNCATE trigger that also "
            "fires on other events is re-created for them without OR TRUNCATE; one that "
            "only refuses TRUNCATE needs no replacement."
        )
    if counts["triggers"] or counts["truncate_triggers"]:
        body += (
            " Create a trigger only after the data load (at cut over for a CDC "
            "migration): the copied rows already hold what the source trigger did, "
            "so a trigger created earlier applies it again."
        )
    if counts["off_triggers"]:
        body += (
            " Leave out a trigger that is disabled or replica-only on the source: it does not "
            "fire for the application there."
        )
    if counts["unsupported_routines"]:
        body += (
            " Aurora DSQL has no user-defined aggregates or window functions, and runs "
            "functions and procedures only in SQL or PL/pgSQL: compute an aggregate or "
            "window function in a query or the application, and rewrite a routine in "
            "another language in PL/pgSQL or move it to the application."
        )
    if counts["events"]:
        body += (
            " Aurora DSQL has no event scheduler: move the events to an external "
            "scheduler such as Amazon EventBridge Scheduler."
        )
    return "Some source objects are not migrated", body


def not_migrated_seed_question(source_engine: str) -> str:
    """The first question of the banner's "Ask AI DBA how to re-create these" chat: name
    each object this tool does not migrate and say how to re-create it on Aurora DSQL. A
    PostgreSQL source has no scheduled events, so it is not asked about them."""
    if source_engine == "PostgreSQL":
        return (
            "List every trigger and routine in my source that this tool does not "
            "migrate. For each one, give its name, briefly explain what it does, and "
            "how to re-create it on Aurora DSQL."
        )
    return (
        "List every trigger, stored routine, and scheduled event in my source that this "
        "tool does not migrate. For each one, give its name, briefly explain what it "
        "does, and how to re-create it on Aurora DSQL (rewritten in PL/pgSQL for a "
        "trigger or routine, an external scheduler for an event)."
    )


def generate_ddl_event_data(
    generated_node_ids: "Sequence[str]", inventory: SourceInventory
) -> dict:
    """Credential-free counts for the Generate-DDL AI activity event.

    ``converted`` = the table/view objects that got converted DDL; the rest are the
    source objects this tool does not migrate (:func:`_not_migrated_counts`, the same
    ones the on-screen banner names). Pure + deterministic so the AI feed's Generate
    event (text AND its visual breakdown) is unit-testable.
    """
    tables = sum(1 for nid in generated_node_ids if nid.startswith(TABLE_PREFIX))
    views = sum(1 for nid in generated_node_ids if nid.startswith(VIEW_PREFIX))
    return {
        "converted": tables + views,
        "tables": tables,
        "views": views,
        **_not_migrated_counts(inventory),
    }


def generate_ddl_summary(data: dict) -> str:
    """One-line text summary from :func:`generate_ddl_event_data` (the AI's grounding
    fallback for the visual conversion event)."""
    converted = int(data.get("converted", 0) or 0)
    text = (
        f"Schema conversion generated target DDL for {converted} object"
        + ("" if converted == 1 else "s")
        + " — a preview to review; NOT applied to Aurora DSQL yet (Apply creates them "
        "on the target)"
    )
    parts = _not_migrated_parts(data)
    if parts:
        advice: list[str] = []
        timing = ", a trigger only after the data load, at cut over for a CDC migration"
        recreated = _recreated_kinds(data)
        if recreated:
            advice.append(
                f"re-create the {recreated} on Aurora DSQL by hand"
                + (timing if data.get("triggers") else "")
            )
        if data.get("truncate_triggers"):
            advice.append(
                "TRUNCATE triggers have no Aurora DSQL form: put their logic in a "
                "statement-level DELETE trigger that acts only on the deletes that empty "
                "the table (it fires on every DELETE), re-create one that also fires on "
                "other events for them without OR TRUNCATE, and skip one that only refuses "
                "TRUNCATE"
            )
            if not data.get("triggers"):
                # The trigger timing is given once: here when no plain trigger gave it.
                advice.append(
                    "create a trigger only after the data load, at cut over for a CDC "
                    "migration"
                )
        if data.get("off_triggers"):
            advice.append(
                "leave out a trigger that is disabled or replica-only on the source"
            )
        if data.get("unsupported_routines"):
            advice.append(
                "aggregates, window functions and routines in other languages have no "
                "Aurora DSQL form"
            )
        if data.get("events"):
            advice.append("move events to an external scheduler")
        text += (
            ". Not migrated by this tool: " + ", ".join(parts)
            + " (" + "; ".join(advice) + ")"
        )
    return text


def apply_event_data(results: "Sequence[ObjectApplyResult]") -> dict:
    """Credential-free counts for the schema-apply AI activity event.

    Mirrors :func:`generate_ddl_event_data`: created / skipped / failed / total, plus
    the NAMES of the objects that failed (bounded; schema-only, never row data) so the
    AI feed can say WHICH ones. Pure + deterministic so the visual apply event is
    unit-testable.
    """
    created = sum(1 for r in results if r.status is ObjectApplyStatus.CREATED)
    skipped = sum(1 for r in results if r.status is ObjectApplyStatus.SKIPPED)
    failed = [r.object_name for r in results if r.status is ObjectApplyStatus.FAILED]
    return {
        "created": created,
        "skipped": skipped,
        "failed": len(failed),
        "total": len(results),
        "failed_objects": failed[:20],
    }


def apply_event_summary(data: dict) -> str:
    """One-line text summary from :func:`apply_event_data` (the AI's grounding line)."""
    created = int(data.get("created", 0) or 0)
    skipped = int(data.get("skipped", 0) or 0)
    failed = int(data.get("failed", 0) or 0)
    total = int(data.get("total", 0) or 0)
    text = (
        f"Applied schema to Aurora DSQL: {created + skipped} of {total} object"
        + ("" if total == 1 else "s")
        + f" applied ({created} created, {skipped} skipped)"
    )
    if failed:
        names = list(data.get("failed_objects") or [])
        listed = ", ".join(names[:5])
        more = f" and {len(names) - 5} more" if len(names) > 5 else ""
        text += f", {failed} FAILED"
        if listed:
            text += f" ({listed}{more})"
    return text


def heal_stale_generated_scope(
    conv_state: "SchemaConversionState",
    is_convertible: Callable[["Sequence[str]"], bool],
) -> bool:
    """Clear a committed DDL scope that converts nothing. Returns whether it healed.

    ``session_persistence`` restores ``generated_node_ids``, so a scope saved earlier can
    reappear on a freshly-opened screen and resolve to NOTHING against a re-introspected
    inventory (its node ids no longer match). That flipped the screen into "generated"
    mode -- Generate disabled, "use Reset all to generate a new selection" -- with no DDL
    anywhere: the same dead end the commit-path fix removed, reached from the other side.

    Healing it to not-generated is what re-enables the button, and the recorded reason is
    what tells the operator to tick objects instead of hunting for a reset.
    """
    scope = conv_state.generated_node_ids
    if scope is None or is_convertible(scope):
        return False
    conv_state.generated_node_ids = None
    conv_state.generate_error = (
        "The objects saved for this session no longer match the source, so there is "
        "nothing to convert. Tick table/view objects in the source browser -- ticking a "
        "SCHEMA row alone does not select its objects -- then click \"Generate DDL for "
        "selected\"."
    )
    return True


async def generate_selected_ddl(
    conv_state: "SchemaConversionState",
    refresh: Callable[[], None],
    *,
    sync_target: Optional[Callable[[], object]] = None,
    selection_is_convertible: Optional[Callable[[], bool]] = None,
) -> None:
    """Re-read the target catalog, then commit the ticked objects as the DDL scope.

    Backs the "Generate DDL for selected" button. The re-read is the fix for a stale
    verdict: each diff's "already exists on target" comes from the cached
    ``TargetInventory`` snapshot (:class:`_InventoryExistenceChecker` answers from memory
    and issues no SQL), and that snapshot is only filled by Evaluation's browse or the
    manual "Refresh target" button. So a target emptied since then still warned "'x'
    already exists on the target. Choose SKIP ... or REPLACE (destructive)" about objects
    that were gone, pushing the user toward a destructive choice for nothing. The reverse
    is worse: an object created since the snapshot drew NO warning, and the user met an
    unexpected SKIP.

    The re-read is read-only (``information_schema`` SELECTs) and happens off the UI
    thread inside ``sync_target``, so the freshest catalog backs every diff without the
    user having to remember a refresh step first -- inferring what can be inferred rather
    than asking.

    A refresh failure is deliberately NOT fatal: the generation still proceeds, because
    the DDL diff is the point and a stale existence verdict cannot misroute the actual
    apply (``_build_core_applier`` browses the target again and ``apply()`` decides from
    that live read).
    """
    if sync_target is not None:
        try:
            outcome = sync_target()
            if inspect.isawaitable(outcome):
                await outcome
        except Exception:  # noqa: BLE001 - advisory; never block generation
            logger.exception(
                "Target re-browse before Generate failed; "
                "using the cached target snapshot"
            )
    # A selection that converts NOTHING is a FAILED generate, so it must not become the
    # generated scope: committing it locked the button behind "Reset all" after an attempt
    # that produced no DDL, making the operator reset a session to correct a mis-tick.
    if selection_is_convertible is not None and not selection_is_convertible():
        conv_state.generate_error = (
            "No tables or views were selected, so there is nothing to convert. Tick "
            "table/view objects in the source browser -- ticking a SCHEMA row alone does "
            "not select its objects -- then click \"Generate DDL for selected\" again."
        )
        refresh()
        return
    conv_state.generate_error = None
    conv_state.generated_node_ids = list(conv_state.ticked_node_ids)
    refresh()


# The conversion report's buttons (the Generated DDL row) and the handler's messages.
_REPORT_HTML_TOOLTIP = (
    "Conversion report for the generated objects: every type, default, key, index and "
    "foreign-key decision, read from the DDL the tool applies (deterministic; no AI)."
)
_REPORT_JSON_TOOLTIP = "The same facts for tools (deterministic; no AI)."
_REPORT_WAIT_FOR_APPLY = (
    "Available when the apply finishes, so the report includes its results"
)
_REPORT_BUILDING = "Preparing the conversion report"
_REPORT_NEEDS_GENERATE = "Generate DDL first: the report describes the generated objects."


def _render_report_export(
    ui: object,
    on_export_report: Callable[..., Awaitable[None]],
    *,
    apply_in_progress: bool,
    requested: Sequence[str] = (),
    on_drawn: Optional[Callable[[Callable[..., bool]], None]] = None,
) -> None:
    """The Generated DDL row's "Export report: HTML JSON" buttons (Evaluation's export look).

    Disabled while an apply runs (the report would miss its results). A format asked for
    (``requested``: being built or waiting its turn, read from the state at render) is
    drawn busy -- disabled, with a spinner after its label (never the Quasar ``loading``,
    which swaps the label for a bare spinner) -- while the other format stays usable: a
    click on it during a build is queued, not lost. A click disables both buttons in
    place; the handler then hands back the formats asked for (``on_queued``), which turns
    the clicked one busy and the other usable again, or refreshes when it builds nothing.
    ``on_drawn`` is handed the same in-place update once the buttons are drawn, for a
    delivery to redraw them without replacing them (``all_disabled``: an apply runs); it
    returns False, drawing nothing, once the buttons are gone.
    """
    ui.label("Export report:").classes("text-sm text-gray-500")  # type: ignore[attr-defined]
    buttons: dict[str, tuple] = {}

    def _tooltip(idle: str, *, busy: bool, applying: bool) -> str:
        return _REPORT_WAIT_FOR_APPLY if applying else _REPORT_BUILDING if busy else idle

    def _show(formats: Sequence[str], *, all_disabled: bool = False) -> bool:
        if any(getattr(parts[0], "is_deleted", False) is True for parts in buttons.values()):
            return False
        for fmt, (button, spinner, tip, idle) in buttons.items():
            busy = fmt in formats
            spinner.set_visibility(busy)
            if busy or all_disabled:
                button.disable()
            else:
                button.enable()
            tip.set_text(_tooltip(idle, busy=busy, applying=all_disabled))
        return True

    async def _export(fmt: str) -> None:
        for parts in buttons.values():
            parts[0].disable()
        await on_export_report(fmt, on_queued=_show)

    for fmt, label, idle in (
        ("html", "HTML", _REPORT_HTML_TOOLTIP),
        ("json", "JSON", _REPORT_JSON_TOOLTIP),
    ):
        busy = fmt in requested
        button = ui.button(  # type: ignore[attr-defined]
            label, on_click=functools.partial(_export, fmt)
        ).props("dense outline")
        if apply_in_progress or busy:
            button.disable()
        with button:
            spinner = button_spinner(ui, visible=busy)
            # Its own element, so an in-place update (_show) sets its text with the state.
            tip = ui.tooltip(  # type: ignore[attr-defined]
                _tooltip(idle, busy=busy, applying=apply_in_progress)
            )
        buttons[fmt] = (button, spinner, tip, idle)
    if on_drawn is not None:
        on_drawn(_show)


def _render_browser_and_preview(
    ui: object,
    inventory: SourceInventory,
    result_provider: Callable[[], SchemaConversionResult],
    conv_state: SchemaConversionState,
    existence_checker: Optional[TargetExistenceChecker],
    refresh: Callable[[], None],
    *,
    target_inventory: Optional[TargetInventory] = None,
    ai_candidates: Optional[set[str]] = None,
    on_apply_object: Optional[Callable[[str], None]] = None,
    # Builds and downloads the conversion report in the format given ("html" / "json").
    # None leaves the Generated DDL row without the "Export report" buttons.
    on_export_report: Optional[Callable[..., Awaitable[None]]] = None,
    on_refresh_source: Optional[Callable[[], object]] = None,
    on_refresh_target: Optional[Callable[[], object]] = None,
    # Re-read the target catalog as a silent STEP of Generate (no toast, no extra
    # re-render) so each diff's "exists on target" verdict is current. Separate from
    # on_refresh_target, which is the user-facing button and announces itself.
    on_sync_target: Optional[Callable[[], object]] = None,
    on_ai_chat: Optional[Callable[..., None]] = None,
    on_reimplement_chat: Optional[Callable[[], None]] = None,
    apply_in_progress: bool = False,
    ai_post_event: Optional[Callable[..., object]] = None,
    source_type: SourceType = SourceType.MYSQL,
    # ``(assessed_endpoint, connected_endpoint)`` when the browsed target catalog belongs
    # to a DIFFERENT DSQL cluster than the one now connected, else None. Passed in rather
    # than derived here so this renderer stays free of session/eval-store coupling.
    stale_target: Optional[tuple] = None,
    # The migration type is CDC only: nothing loads a table again after a Replace.
    cdc_only: bool = False,
    # Select every object while the user has not selected or unselected any. The caller says
    # no once the step has run: what it applied (or skipped) is not this screen's to choose.
    select_all_at_first: bool = False,
) -> None:
    """Render side-by-side source/target browsers and the selected DDL diff.

    The two object browsers sit left (source MySQL) and right (target DSQL),
    each inside a fixed-height scroll area so an expanded tree never stretches
    the page. Selecting a source table/view shows its source DDL and the
    converted target DDL in a left/right comparison below. ``result_provider``
    lazily computes the deterministic conversion; it is invoked only when the
    user has generated DDL, so merely opening the screen runs no conversion.

    ``apply_in_progress`` freezes the source selection while a schema apply is
    running. The apply worker was handed a fixed object list when it started, so
    re-ticking mid-run cannot change what it does -- it would only desynchronize what
    the screen shows from what is actually being written to the target, and a
    "Generate DDL" during the run could swap the DDL under the in-flight apply. The
    tree, the bulk buttons and the filter are all disabled with an explanatory note.
    """
    existing = _existing_object_names(inventory, existence_checker)
    source_nodes = build_object_tree(
        inventory, schema_label="source", existing_objects=existing
    )
    target_nodes = build_target_object_tree(target_inventory)
    if (
        select_all_at_first
        and not conv_state.selection_touched
        and conv_state.generated_node_ids is None
        and conv_state.apply_results is None
    ):
        # Again on each redraw: "all" follows a refreshed source, or another one.
        conv_state.ticked_node_ids = _tree_leaf_ids(source_nodes)

    ui.label("Object browser").classes("text-lg font-semibold")  # type: ignore[attr-defined]
    ui.label(  # type: ignore[attr-defined]
        "All objects are selected at first. Untick the ones you do not want to convert, "
        "then click \"Generate DDL for selected\" to produce the source and target DDL."
    ).classes("text-sm text-gray-500")
    with ui.row().classes("w-full gap-4 items-stretch no-wrap"):  # type: ignore[attr-defined]
        # --- Source browser (checkboxes; selection drives DDL generation) -
        with ui.card().classes("w-1/2 min-w-0 !shadow-sm"):  # type: ignore[attr-defined]
            # Header row: title on the left, the bulk-selection actions and the
            # refresh next to it on the right. Keeping Select all / Unselect all up
            # here (rather than on their own row below) is what lets the source and
            # target panels start their filter box at the SAME y-position -- the two
            # sides read as one comparison instead of being visibly offset.
            def _sc_select_all() -> None:
                leaf_ids = _tree_leaf_ids(source_nodes)
                conv_state.selection_touched = True
                conv_state.ticked_node_ids = leaf_ids
                tree.tick(leaf_ids)

            def _sc_unselect_all() -> None:
                conv_state.selection_touched = True
                conv_state.ticked_node_ids = []
                tree.untick()

            with ui.row().classes("items-center justify-between w-full no-wrap"):  # type: ignore[attr-defined]
                ui.label(  # type: ignore[attr-defined]
                    f"Source ({'PostgreSQL' if source_type is SourceType.POSTGRES else 'MySQL'})"
                ).classes("text-sm font-semibold text-gray-900")
                with ui.row().classes("items-center gap-1 no-wrap"):  # type: ignore[attr-defined]
                    # Bulk selection: tick/untick every selectable object leaf at once
                    # (the per-object ticks still work for fine-grained picks).
                    # Programmatic tick/untick does not fire on_tick, so
                    # ticked_node_ids is kept in sync in the handlers above.
                    select_all_btn = ui.button(  # type: ignore[attr-defined]
                        "Select all", on_click=_sc_select_all
                    ).props("flat dense no-caps size=sm color=primary icon=done_all")
                    unselect_all_btn = ui.button(  # type: ignore[attr-defined]
                        "Unselect all", on_click=_sc_unselect_all
                    ).props("flat dense no-caps size=sm color=grey-7 icon=remove_done")
                    if apply_in_progress:
                        for _btn in (select_all_btn, unselect_all_btn):
                            _btn.props("disable")
                            _btn.tooltip(
                                "The selection is locked while the apply is running."
                            )
                    if on_refresh_source is not None:
                        refresh_btn = ui.button(on_click=on_refresh_source).props(  # type: ignore[attr-defined]
                            "flat dense round size=sm icon=refresh "
                            'aria-label="Refresh source objects"'
                        )
                        if apply_in_progress:
                            refresh_btn.props("disable")
                            refresh_btn.tooltip(
                                "Re-introspecting would change the objects the "
                                "running apply was started with."
                            )
                        else:
                            refresh_btn.tooltip("Refresh source objects")
            # Name filter: for large schemas (thousands of objects) typing here
            # narrows the q-tree to MATCHING nodes only, so the browser never has
            # to render an entire "Tables (N)" category at once. The full node set
            # stays in the tree (search still finds any object); only the rendered
            # DOM is bounded -- the key scalability lever for big schemas.
            src_filter = (
                ui.input(placeholder="Filter objects by name")  # type: ignore[attr-defined]
                .props("dense clearable outlined")
                .classes("w-full")
            )
            if apply_in_progress:
                src_filter.props("disable")
            with ui.scroll_area().classes(  # type: ignore[attr-defined]
                "w-full bg-white rounded-md border border-gray-200"
            ).style("height: 340px"):

                def on_tick(event: object) -> None:
                    value = getattr(event, "value", None)
                    conv_state.selection_touched = True
                    conv_state.ticked_node_ids = list(value) if value else []

                def on_expand(event: object) -> None:
                    # Record the open nodes so the next render can restore them. The
                    # tree is rebuilt on Generate / apply, and its open state
                    # lives client-side, so anything not restored here collapses.
                    value = getattr(event, "value", None)
                    conv_state.expanded_node_ids = list(value) if value else []

                tree = ui.tree(  # type: ignore[attr-defined]
                    source_nodes,
                    label_key="label",
                    node_key="id",
                    tick_strategy="leaf",
                    on_tick=on_tick,
                    on_expand=on_expand,
                )
                tree.props("no-connectors")  # type: ignore[attr-defined]
                src_filter.bind_value_to(tree, "filter")  # type: ignore[attr-defined]
                # A small PK indicator beside each table leaf (client-side Vue
                # template, so no per-node Python work): green check when the
                # table has a primary key, amber warning when it does not. Only
                # nodes with "header": "table" (table leaves) use this slot.
                tree.add_slot(  # type: ignore[attr-defined]
                    "header-table",
                    r"""
                    <div class="row items-center no-wrap" """
                    + TREE_CHECKBOX_LABEL
                    + r""">
                      <span class="text-body2">{{ props.node.label }}</span>
                      <q-icon v-if="props.node.has_pk" name="check_circle"
                              color="green-6" size="16px" class="q-ml-xs">
                        <q-tooltip>Table has a primary key</q-tooltip>
                      </q-icon>
                      <q-icon v-else name="warning" color="amber-7" size="16px" class="q-ml-xs">
                        <q-tooltip>No primary key — required to migrate to Aurora DSQL</q-tooltip>
                      </q-icon>
                    </div>
                    """,
                )
                tree.add_slot("default-header", TREE_LABEL_SLOT)  # type: ignore[attr-defined]
                # Start collapsed so a schema expands to reveal its tables; keep
                # the ticked set across refreshes (the tree is rebuilt on Generate).
                if conv_state.ticked_node_ids:
                    tree.tick(list(conv_state.ticked_node_ids))
                # Restore the OPEN nodes for the same reason. Pressing "Generate DDL for
                # selected" re-renders the screen, so without this the tree snapped back
                # to fully collapsed and hid the tables the user had just drilled into --
                # exactly the rows they were working with.
                if conv_state.expanded_node_ids:
                    tree.expand(list(conv_state.expanded_node_ids))
                if apply_in_progress:
                    # Freeze the selection: the apply worker was handed a fixed
                    # object list at start, so re-ticking cannot change what it
                    # writes -- it would only desynchronize the screen from the
                    # target.
                    #
                    # Quasar's q-tree has NO `disable` prop, so props("disable") is
                    # silently ignored and the tree stays fully clickable. Block it
                    # the way the Data Migration table picker already does:
                    # pointer-events-none stops the clicks, and the dimmed tree reads
                    # as "locked" rather than merely dead.
                    tree.classes("pointer-events-none opacity-70")  # type: ignore[attr-defined]
            # Legend for the per-table primary-key indicator shown beside each table
            # leaf (matches the Step 3 "Tables to migrate" browser). Only tables carry
            # it; views/triggers/routines have no PK concept. Kept BELOW the tree so
            # the source and target panels start their trees at the same y-position --
            # above the tree it pushed the source list down and the two sides no longer
            # lined up.
            with ui.row().classes(  # type: ignore[attr-defined]
                "items-center gap-3 w-full text-xs text-gray-500"
            ):
                with ui.row().classes("items-center gap-1 no-wrap"):  # type: ignore[attr-defined]
                    ui.icon("check_circle", color="green-6").classes("text-sm")  # type: ignore[attr-defined]
                    ui.label("Table has a primary key")  # type: ignore[attr-defined]
                with ui.row().classes("items-center gap-1 no-wrap"):  # type: ignore[attr-defined]
                    ui.icon("warning", color="amber-7").classes("text-sm")  # type: ignore[attr-defined]
                    ui.label("No primary key (required to migrate to Aurora DSQL)")  # type: ignore[attr-defined]
            if apply_in_progress:
                inline_hint(
                    ui,
                    "Selection is locked while the schema apply runs — it was "
                    "started with the objects listed above.",
                    tone="neutral",
                )

        # --- Target browser (browse-only: what already exists on DSQL) ----
        with ui.card().classes("w-1/2 min-w-0 !shadow-sm"):  # type: ignore[attr-defined]
            with ui.row().classes("items-center justify-between w-full no-wrap"):  # type: ignore[attr-defined]
                ui.label("Target (Aurora DSQL)").classes(  # type: ignore[attr-defined]
                    "text-sm font-semibold text-gray-900"
                )
                if on_refresh_target is not None:
                    ui.button(on_click=on_refresh_target).props(  # type: ignore[attr-defined]
                        "flat dense round size=sm icon=refresh "
                        'aria-label="Refresh target catalog"'
                    ).tooltip("Refresh target catalog")
            if target_nodes:
                tgt_filter = (
                    ui.input(placeholder="Filter objects by name")  # type: ignore[attr-defined]
                    .props("dense clearable outlined")
                    .classes("w-full")
                )
            with ui.scroll_area().classes(  # type: ignore[attr-defined]
                "w-full bg-white rounded-md border border-gray-200"
            ).style("height: 340px"):
                if target_nodes:

                    def on_target_expand(event: object) -> None:
                        value = getattr(event, "value", None)
                        conv_state.target_expanded_node_ids = (
                            list(value) if value else []
                        )

                    tgt_tree = ui.tree(  # type: ignore[attr-defined]
                        target_nodes,
                        label_key="label",
                        node_key="id",
                        on_expand=on_target_expand,
                    )
                    tgt_tree.props("no-connectors")  # type: ignore[attr-defined]
                    tgt_filter.bind_value_to(tgt_tree, "filter")  # type: ignore[attr-defined]
                    # Same rebuild-collapses-it problem as the source tree: this pane is
                    # for comparing against the target while working, so a Generate or an
                    # apply must not throw away where the operator had navigated to.
                    if conv_state.target_expanded_node_ids:
                        tgt_tree.expand(  # type: ignore[attr-defined]
                            list(conv_state.target_expanded_node_ids)
                        )
                elif stale_target is not None:
                    # NOT the generic empty state: "Run Step 1 (Evaluation)" is the wrong
                    # advice here (a target refresh is enough) and it hides the real
                    # reason. Naming both endpoints is the whole point -- nothing else on
                    # this screen says which cluster the panel is showing.
                    _old_ep, _new_ep = stale_target
                    render_notice(
                        ui,
                        tone="warning",
                        header="Target catalog is from a different cluster",
                        body=(
                            f"This catalog was read from {_old_ep}. The connected target "
                            f"is now {_new_ep}, so it is not shown. Refresh the target "
                            "catalog to browse the connected cluster."
                        ),
                    )
                    if on_refresh_target is not None:
                        ui.button(  # type: ignore[attr-defined]
                            "Refresh target catalog",
                            icon="refresh",
                            on_click=on_refresh_target,
                        ).props("outline dense")
                else:
                    ui.label(  # type: ignore[attr-defined]
                        "No target objects to browse yet. Run Step 1 "
                        "(Evaluation) to introspect the target catalog."
                    ).classes("text-sm text-gray-500")

    # --- Generate DDL for the ticked objects ------------------------------
    def _selection_is_convertible(node_ids: "Optional[Sequence[str]]" = None) -> bool:
        """Whether ``node_ids`` (default: the ticked nodes) yield a table/view preview."""
        ids = list(conv_state.ticked_node_ids if node_ids is None else node_ids)
        try:
            return bool(
                generate_previews(
                    ids,
                    inventory,
                    result_provider(),
                    existence_checker=existence_checker,
                    source_type=source_type,
                )
            )
        except Exception:  # noqa: BLE001 - never block Generate on the pre-check
            return True

    async def on_generate() -> None:
        await generate_selected_ddl(
            conv_state,
            refresh,
            sync_target=on_sync_target,
            selection_is_convertible=_selection_is_convertible,
        )
        # Mirror the generate action into the AI activity feed with a real summary:
        # how many objects got converted DDL AND which source objects this tool does
        # not migrate (the same triggers/routines/events the on-screen banner names)
        # -- so the assistant reflects the full outcome, not just a count. The
        # assistant can then be asked about it via its tools (list_converted_tables /
        # get_converted_ddl).
        if ai_post_event is not None and conv_state.generated_node_ids is not None:
            # ``inventory`` is this helper's own param (always present). Post a VISUAL
            # conversion event (kind="conversion" -> a Converted / Re-create by hand /
            # Not supported bar in the panel); the text is the plain grounding fallback.
            _data = generate_ddl_event_data(
                conv_state.generated_node_ids, inventory
            )
            ai_post_event(
                text=generate_ddl_summary(_data),
                status="success",
                kind="conversion",
                data=_data,
            )
            # The triggers/routines/events not migrated are surfaced in the event (its
            # bar segments + a note) and the on-screen banner. Explaining + re-creating
            # them is ON-DEMAND via the banner's "Ask AI DBA how to re-create these"
            # button -- matching every other step's on-demand AI pattern (no
            # auto-fired turn on a deterministic action).

    def on_clear() -> None:
        # Full reset: discard the generated DDL, the per-object edits (a DDL
        # adopted from AI DBA is one) and prior apply results so the screen is
        # ready for a fresh generate/run (see reset_generation).
        conv_state.reset_generation()
        refresh()

    def on_toggle_preserve_fk(value: object) -> None:
        # Aurora DSQL enforces FKs; toggling this changes whether the conversion
        # (and Full Load) re-creates them. A refresh shows the preview with or
        # without the FK DDL.
        conv_state.preserve_foreign_keys = bool(value)
        refresh()

    # A COMMITTED scope that converts nothing must not lock the screen either. The commit
    # path now refuses such a selection, but a scope RESTORED from a session snapshot
    # (session_persistence restores generated_node_ids) can still resolve to nothing --
    # e.g. against a re-introspected inventory whose node ids differ. That left the button
    # disabled behind "Reset all" on a freshly-opened screen, with nothing generated: the
    # very dead end this release set out to remove. Treat it as not-generated and say why,
    # so Generate stays usable.
    heal_stale_generated_scope(conv_state, _selection_is_convertible)

    # A rejected Generate, in RED: this is a blocking "action required", and as plain
    # gray text it was easy to miss entirely -- the operator saw a Generate that appeared
    # to do nothing.
    if conv_state.generate_error:
        render_notice(
            ui,
            tone="error",
            header="Nothing was generated",
            body=conv_state.generate_error,
        )
    with ui.row().classes("gap-2 items-center"):  # type: ignore[attr-defined]
        gen_btn = ui.button(  # type: ignore[attr-defined]
            "Generate DDL for selected", on_click=on_generate
        ).props("color=primary")
        fk_checkbox = ui.checkbox(  # type: ignore[attr-defined]
            "Preserve foreign keys",
            value=conv_state.preserve_foreign_keys,
            on_change=lambda e: on_toggle_preserve_fk(getattr(e, "value", e)),
        )
        fk_checkbox.props("dense").classes("text-sm")  # type: ignore[attr-defined]
        fk_checkbox.tooltip(  # type: ignore[attr-defined]
            "Aurora DSQL enforces foreign keys. On (default): the tool preserves them "
            "and re-creates them after the data load (at cut over for a CDC migration), "
            "with extra-read and 3000-row-cascade caveats. Off: strip them and enforce "
            "referential integrity in your application."
        )
        if apply_in_progress:
            fk_checkbox.disable()  # type: ignore[attr-defined]
            fk_checkbox.tooltip(  # type: ignore[attr-defined]
                "Wait for the apply to finish before changing foreign-key preservation."
            )
        if apply_in_progress:
            # Regenerating mid-apply would swap the DDL under the in-flight worker,
            # so the target could end up with statements the screen no longer shows.
            gen_btn.disable()  # type: ignore[attr-defined]
            gen_btn.tooltip(  # type: ignore[attr-defined]
                "Wait for the apply to finish — regenerating now would change the "
                "DDL the running apply is using."
            )
        elif conv_state.generated_node_ids is not None:
            # Lock re-generation until "Reset all": clicking Generate again would
            # silently re-run over the same committed scope with no visible change
            # (so it looks unresponsive). Disable it and require an explicit reset
            # to start a fresh generation, which makes the regeneration obvious.
            gen_btn.disable()  # type: ignore[attr-defined]
        if conv_state.generated_node_ids is not None:
            reset_btn = ui.button("Reset all", on_click=on_clear).props(  # type: ignore[attr-defined]
                "flat icon=restart_alt"
            )
            if apply_in_progress:
                # Reset discards the generated DDL the running apply is executing.
                reset_btn.disable()  # type: ignore[attr-defined]
                reset_btn.tooltip(  # type: ignore[attr-defined]
                    "Wait for the apply to finish — resetting now would discard the "
                    "DDL it is applying."
                )
            else:
                reset_btn.tooltip(  # type: ignore[attr-defined]
                    "Discard the generated DDL, your edits (including DDL adopted "
                    "from AI DBA) and the apply results, and start fresh."
                )
                ui.label(  # type: ignore[attr-defined]
                    'Generated below — use "Reset all" to generate a new selection.'
                ).classes("text-xs text-gray-500")

    # Make the deferred-FK behavior legible right at the toggle (not only in the
    # hover tooltip): the generated target DDL ends with post-load ADD CONSTRAINT
    # lines that Schema Apply deliberately does NOT run, so state plainly WHEN the
    # foreign keys appear -- otherwise the target having zero FKs right after Apply
    # reads as a bug ("why is the FK missing?") rather than the intended design.
    if conv_state.preserve_foreign_keys:
        render_notice(
            ui,
            tone="info",
            header=(
                "Foreign keys need a separate \"Apply foreign keys\" step after the load"
            ),
            body=(
                "They are NOT created at Schema Apply, and NOT automatically at the end of "
                "the load: you click \"Apply foreign keys\" on Data Migration once the "
                "load finishes (at cut over for a CDC migration). Deferring them is by "
                "design — the concurrent bulk load has no parent-before-child ordering. "
                "Applying takes seconds: each key is added at once and enforces every new "
                "write, and Aurora DSQL then validates the rows already loaded in the "
                "background."
            ),
        )

    # --- Generated DDL comparison (only after Generate) -------------------
    if conv_state.generated_node_ids is None:
        ui.label(  # type: ignore[attr-defined]
            "No DDL generated yet. Click \"Generate DDL for selected\" above."
        ).classes("text-sm text-gray-500")
        return

    conversion_result = result_provider()
    previews = generate_previews(
        conv_state.generated_node_ids,
        inventory,
        conversion_result,
        existence_checker=existence_checker,
        source_type=source_type,
        stored_ddl_of=conv_state.get_edited_target_ddl,
    )
    if not previews:
        # Unreachable in practice: a committed scope that converts nothing is healed to
        # None above (which re-enables Generate), and the commit path refuses one. Kept as
        # a belt-and-braces ACTION REQUIRED rather than gray text -- and without telling
        # the operator to "Reset all", which is exactly the dead end being removed.
        render_notice(
            ui,
            tone="error",
            header="Nothing was generated",
            body=(
                "No tables or views were selected, so there is nothing to convert. Tick "
                "table/view objects in the source browser -- ticking a SCHEMA row alone "
                "does not select its objects -- then click \"Generate DDL for selected\"."
            ),
        )
        return

    # Name the source objects this tool does not migrate (triggers, stored routines,
    # scheduled events): they are not listed below, and each needs re-creating by hand
    # on Aurora DSQL (a TRUNCATE trigger as a DELETE trigger), or has no Aurora DSQL form
    # (an event, an aggregate or window function, a routine in another language). Shown
    # at the top of the generated list.
    not_migrated = not_migrated_notice(
        inventory, is_postgres=source_type is SourceType.POSTGRES
    )
    if not_migrated is not None:
        header, body = not_migrated
        render_notice(ui, tone="warning", header=header, body=body)
        # The detailed object list (names + what to do) is delivered in the AI window
        # ON DEMAND -- the button below opens it (matching every step's on-demand AI
        # pattern; there is no auto-fired turn on Generate) -- so it is intentionally
        # NOT duplicated inline under the banner.
        # AI DBA names each trigger/routine/event (via list_unsupported_objects) and
        # says how to re-create it on Aurora DSQL. Shown only when AI assist is on.
        if on_reimplement_chat is not None:
            ui.button(  # type: ignore[attr-defined]
                "Ask AI DBA how to re-create these",
                icon="auto_awesome",
                on_click=lambda: on_reimplement_chat(),
            ).props("flat dense no-caps color=primary").classes("mt-1")

    # The generated objects by kind (Tables, then Views), so a mixed selection reads by
    # category instead of one flat list. previews only ever contain tables/views, so
    # anything that is not a known view name is a table.
    view_names = {view.name for view in inventory.views}
    sections = [
        ("Tables", [p for p in previews if p.object_name not in view_names]),
        ("Views", [p for p in previews if p.object_name in view_names]),
    ]
    paged = any(len(group) > OBJECTS_PER_PAGE for _section, group in sections)
    # Each section's rows on the page it shows: object name -> its expansion.
    rows_shown: "dict[str, dict[str, object]]" = {}
    expand_opens = True

    def sync_expand_button() -> None:
        nonlocal expand_opens
        names = {name for rows in rows_shown.values() for name in rows}
        expand_opens = not names or not names <= conv_state.expanded_objects
        expand_button.set_text(
            ("Expand all" if expand_opens else "Collapse all")
            + (" on this page" if paged else "")
        )

    def on_toggle_expand() -> None:
        # In place: a re-render would close an editor that is open in one of the rows.
        for rows in list(rows_shown.values()):
            for name, row in rows.items():
                if expand_opens:
                    conv_state.expanded_objects.add(name)
                else:
                    conv_state.expanded_objects.discard(name)
                row.set_value(expand_opens)  # type: ignore[attr-defined]
        sync_expand_button()

    with ui.row().classes("items-center gap-2 w-full no-wrap"):  # type: ignore[attr-defined]
        ui.label(f"Generated DDL ({len(previews):,} object(s))").classes(  # type: ignore[attr-defined]
            "text-md font-semibold"
        )
        ui.space()  # type: ignore[attr-defined]
        if on_export_report is not None:
            _render_report_export(
                ui,
                on_export_report,
                # Apply all (the step IN_PROGRESS) or one object's Apply to target.
                apply_in_progress=(
                    apply_in_progress or conv_state.object_applies_in_progress > 0
                ),
                requested=conv_state.report_formats,
                on_drawn=functools.partial(setattr, conv_state, "report_buttons_view"),
            )
        expand_button = ui.button(  # type: ignore[attr-defined]
            "Expand all on this page" if paged else "Expand all",
            on_click=on_toggle_expand,
        ).props("flat dense")
    candidates = ai_candidates or set()
    source_zone = resolve_source_zone(
        getattr(inventory, "server_settings", None) or {}, source_type
    )
    references = IdentityReferences(
        inventory.tables, conv_state.get_edited_target_ddl, source_type=source_type
    )
    following = references.following()
    source_tables = {table.name: table for table in inventory.tables}

    def _is_user_edit(name: str, stored: Optional[str]) -> bool:
        # The script a primary-key choice stored is generated, not edited.
        source_table = source_tables.get(name)
        if source_table is None:
            return stored is not None
        return has_user_edits(
            source_table, stored,
            identity_columns=following.get(source_table.name, ()),
            source_type=source_type, source_zone=source_zone,
            index_names=conversion_result.index_renames.get(source_table.name),
            preserve_foreign_keys=conv_state.preserve_foreign_keys,
        )

    def _caption(preview: DdlPreview, applied: Optional[ObjectApplyResult]) -> str:
        return _object_header_summary(
            preview,
            edited=(
                _is_user_edit(
                    preview.object_name,
                    conv_state.get_edited_target_ddl(preview.object_name),
                )
                and not is_name_collision_placeholder(preview.target_ddl)
            ),
            applied=applied,
        )

    def _render_preview_expansion(preview: DdlPreview) -> object:
        """One object's row. Its panel is built the first time the row opens: a panel is
        about 80 elements, and a collapsed one stays on the page."""
        name = preview.object_name
        built = False

        def build() -> None:
            nonlocal built
            if built:
                return
            built = True
            with expansion:  # type: ignore[attr-defined]
                _render_preview_panel(preview)

        def _on_expand_change(event: object) -> None:
            if getattr(event, "value", False):
                conv_state.expanded_objects.add(name)
                build()
            else:
                conv_state.expanded_objects.discard(name)

        expanded = name in conv_state.expanded_objects
        expansion = ui.expansion(  # type: ignore[attr-defined]
            name,
            caption=_caption(preview, conv_state.get_apply_result(name)) or None,
            value=expanded,
            on_value_change=_on_expand_change,
        ).classes("w-full").props("expand-separator")
        if expanded:
            build()
        return expansion

    def _render_preview_panel(preview: DdlPreview) -> None:
        source_table = source_tables.get(preview.object_name)

        def _on_reset() -> "Optional[Awaitable[None]]":
            # The key goes back to its default with the rest of the DDL, and the columns
            # that reference it follow.
            assert source_table is not None
            return _change_keys(
                ui, conv_state,
                lambda state: store_key_strategy(
                    state, source_table,
                    default_primary_key_strategy(
                        source_table, is_postgres=source_type is SourceType.POSTGRES
                    ),
                    tables=inventory.tables, source_type=source_type,
                    source_zone=source_zone, index_renames=conversion_result.index_renames,
                ),
                lambda _refused: refresh(),
                converted=len({name for name, _column in references.of_key(source_table)}),
                tables=inventory.tables, conversion=conversion_result,
                source_type=source_type, source_zone=source_zone,
            )

        def _on_edited() -> bool:
            """Whether the edit changed the notes of a view, which follow the primary keys of
            the tables it reads (or may have: many are checked in a worker): the screen is then
            drawn again."""
            if (
                conv_state.conversion_memo.views_to_judge(
                    inventory, source_type, conv_state.edited_target_ddls
                ) <= INLINE_VIEWS
                and result_provider().views == conversion_result.views
            ):
                return False
            refresh()
            return True

        # An object is an AI candidate when the assessment flagged it
        # MANUAL/UNSUPPORTED, OR the deterministic converter did not
        # produce a target DDL (views/triggers/routines/events/etc.).
        # So any "Not auto-converted" object also gets the AI conversion
        # button when AI assist is enabled.
        not_auto_converted = not _is_applicable_target_ddl(preview.target_ddl)
        # Per-table primary-key strategy picker (opt-in composite key), shown
        # above the DDL preview for an auto-converted TABLE only (views/other
        # objects have no primary-key hot-partition concern). Changing it bakes
        # the composite DDL into edited_target_ddls, so the preview below and
        # Full Load pick it up.
        if source_table is not None and not not_auto_converted:
            _render_pk_strategy_picker(
                ui,
                source_table,
                conv_state,
                refresh,
                source_type=source_type,
                # The re-conversion must emit the same (renamed) index names as the
                # whole-inventory conversion, or it would bring the collision back --
                # and the same clock defaults, in the source's time zone (G149).
                index_names=conversion_result.index_renames.get(source_table.name),
                source_zone=source_zone,
                tables=inventory.tables,
                conversion=conversion_result,
                references=references,
                identity_columns=following.get(source_table.name, ()),
                cdc_only=cdc_only,
            )
        _render_preview(
            ui,
            preview,
            conv_state,
            refresh,
            # Not for names that share a stored form: only a source rename helps.
            is_ai_candidate=(
                preview.object_name in candidates or not_auto_converted
            )
            and not is_name_collision_placeholder(preview.target_ddl),
            on_apply_object=on_apply_object,
            on_ai_chat=on_ai_chat,
            source_type=source_type,
            index_renames=conversion_result.index_renames.get(preview.object_name),
            is_user_edit=functools.partial(_is_user_edit, preview.object_name),
            on_reset=_on_reset if source_table is not None else None,
            on_edited=_on_edited,
        )

    def _matching(group: "list[DdlPreview]") -> "list[DdlPreview]":
        """The objects of ``group`` whose name or status line holds the filter's text."""
        needle = conv_state.list_filter.lower()
        if not needle:
            return group
        applied = {item.object_name: item for item in conv_state.apply_results or ()}
        return [
            p for p in group
            if needle in p.object_name.lower()
            or needle in _caption(p, applied.get(p.object_name)).lower()
        ]

    to_show, conv_state.object_to_show = conv_state.object_to_show, None
    for section, group in sections:
        if to_show not in [p.object_name for p in group]:
            continue
        names = [p.object_name for p in _matching(group)]
        if to_show not in names:
            conv_state.list_filter = ""
            names = [p.object_name for p in group]
        conv_state.list_pages[section] = names.index(to_show) // OBJECTS_PER_PAGE + 1
        conv_state.expanded_objects.add(to_show)

    def _render_section(section: str, group: "list[DdlPreview]") -> None:
        """One page of a section's rows, under a page control when it has more than one
        page. The page is kept in the session, so a re-render keeps it, and turning it
        redraws this section's rows only. As in Evaluation's list."""
        rows_box = ui.column().classes("w-full gap-1")  # type: ignore[attr-defined]
        # The page THIS tab shows: the stored one is the session's, which another tab may
        # already have turned to the page this one is asked for.
        shown_page = 0

        def turn(event: object) -> None:
            page = int(getattr(event, "value", None) or 1)
            if page == shown_page:
                return
            conv_state.list_pages[section] = page
            rows_box.clear()  # type: ignore[attr-defined]
            with rows_box:  # type: ignore[attr-defined]
                draw()
            sync_expand_button()

        def draw() -> None:
            nonlocal shown_page
            rows, page, pages = assessment_page(group, conv_state.list_pages.get(section, 1))
            shown_page = conv_state.list_pages[section] = page
            if pages > 1:
                first = (page - 1) * OBJECTS_PER_PAGE + 1
                with ui.row().classes("items-center gap-2 w-full no-wrap"):  # type: ignore[attr-defined]
                    inline_hint(
                        ui,
                        f"Showing {first:,} to {first + len(rows) - 1:,} of {len(group):,}.",
                    )
                    ui.space()  # type: ignore[attr-defined]
                    ui.pagination(  # type: ignore[attr-defined]
                        1, pages, direction_links=True, value=page, on_change=turn
                    ).props("max-pages=7 boundary-numbers")
            rows_shown[section] = {p.object_name: _render_preview_expansion(p) for p in rows}

        with rows_box:  # type: ignore[attr-defined]
            draw()

    def _render_list() -> None:
        rows_shown.clear()
        found = [(section, group, _matching(group)) for section, group in sections]
        if conv_state.list_filter:
            matches = sum(len(visible) for _section, _group, visible in found)
            with ui.row().classes("items-center gap-2"):  # type: ignore[attr-defined]
                inline_hint(
                    ui,
                    f"{matches:,} of {len(previews):,} objects match. The filter changes only "
                    "this list: Apply all still applies every generated object.",
                )
                ui.button("Clear filter", on_click=clear_filter).props(  # type: ignore[attr-defined]
                    "flat dense no-caps color=primary"
                )
        for section, group, visible in found:
            if not visible:
                continue
            of_all = "" if len(visible) == len(group) else f" of {len(group):,}"
            ui.label(f"{section} ({len(visible):,}{of_all})").classes(  # type: ignore[attr-defined]
                "text-sm font-semibold text-gray-700 mt-2"
            )
            _render_section(section, visible)
        sync_expand_button()

    def on_filter(event: object) -> None:
        conv_state.list_filter = (getattr(event, "value", None) or "").strip()
        conv_state.list_pages.clear()
        list_box.clear()  # type: ignore[attr-defined]
        with list_box:  # type: ignore[attr-defined]
            _render_list()

    def clear_filter() -> None:
        filter_box.set_value("")
        if conv_state.list_filter:  # set in another tab: this box was already empty
            on_filter(None)

    if len(previews) > OBJECTS_PER_PAGE or conv_state.list_filter:
        # Outside the list it redraws, so a redraw never re-creates the box under the cursor.
        with filter_bar(ui):
            filter_box = filter_input(
                ui,
                placeholder="Filter by object name or status",
                value=conv_state.list_filter,
                on_change=on_filter,
            )
    list_box = ui.column().classes("w-full gap-2")  # type: ignore[attr-defined]
    with list_box:
        _render_list()

    row = next((rows[to_show] for rows in rows_shown.values() if to_show in rows), None)
    if row is not None:
        # Only when the row's header line is out of view, and then clear of the app's header.
        row.style("scroll-margin-top: 5rem")  # type: ignore[attr-defined]
        ui.run_javascript(  # type: ignore[attr-defined]
            f"const el=document.getElementById('c{row.id}');"  # type: ignore[attr-defined]
            "const top=el?el.getBoundingClientRect().top:NaN;"
            "if(top<64||top>window.innerHeight-64)"
            "el.scrollIntoView({behavior:'smooth',block:'start'});"
        )


def _last_apply(applied: ObjectApplyResult) -> str:
    return f"last apply: {APPLY_STATUS_SHOWN[applied.status][0].lower()}"


def _object_header_summary(
    preview: DdlPreview,
    *,
    edited: bool,
    applied: Optional[ObjectApplyResult],
) -> str:
    """Build the one-line caption shown on a generated-object expansion header.

    Surfaces an object's at-a-glance status -- exists on target, conversion
    warning count, whether the target DDL was edited, and the last apply result
    -- so the user can scan the (collapsed) Generated DDL list and tell which
    objects need attention without opening each one. Returns an empty string
    when there is nothing noteworthy to show.
    """
    parts: list[str] = []
    if preview.exists_on_target is True:
        parts.append("exists on target")
    if preview.warnings:
        # Count the two kinds separately: a recommendation is not a warning, and
        # calling it one made a table whose ONLY note was throughput advice read as
        # "Review needed - 1 warning". Losses drive the severity label; advice is
        # reported on its own as "N recommendations".
        losses, recommendations = split_conversion_notes(preview.warnings)
        if losses:
            count = len(losses)
            warning_text = f"{count} warning{'s' if count != 1 else ''}"
            # Surface the severity (Unsupported > Review needed) so the user sees that
            # an object needs manual work, not merely that it has "N warnings". Graded
            # by loss_severity, the one rule anything else grading a table's notes (the
            # conversion report) uses, so the two cannot disagree about an object.
            severity = loss_severity(preview.warnings)
            if severity is Classification.AUTO:
                parts.append(warning_text)
            else:
                parts.append(f"{classification_label(severity.value)} · {warning_text}")
        if recommendations:
            n = len(recommendations)
            parts.append(f"{n} recommendation{'s' if n != 1 else ''}")
    if edited:
        parts.append("edited")
    if applied is not None:
        parts.append(_last_apply(applied))
    return " · ".join(parts)


_KEEP_PK = "KEEP"
_IDENTITY_PK = "IDENTITY"
_COMPOSITE_PK = "COMPOSITE"


def _generated_script(
    converter: SchemaConverter,
    table: TableDef,
    stored: Optional[str],
    *,
    index_names: "Optional[Mapping[str, str]]" = None,
    bigint_columns: "Collection[str]" = (),
) -> TableConversion:
    """The conversion the tool itself makes of ``table`` for the key strategy ``stored``
    encodes (the default one when nothing is stored)."""
    strategy = primary_key_strategy_from_ddl(table, stored) if stored is not None else None
    if strategy is PrimaryKeyStrategy.COMPOSITE_KEY:
        return build_composite_conversion(
            converter, table, composite_leading_from_ddl(table, stored or "") or "",
            index_names=index_names, size_checked=False, bigint_columns=bigint_columns,
        )
    if strategy is None:
        return converter.convert_table(
            table, index_names=index_names, bigint_columns=bigint_columns
        )
    build = (
        build_identity_conversion
        if strategy is PrimaryKeyStrategy.IDENTITY_WITH_CACHE
        else build_keep_conversion
    )
    return build(converter, table, index_names=index_names, bigint_columns=bigint_columns)


@functools.lru_cache(maxsize=1024)
def _generated_target_ddl(
    table_json: str,
    stored: Optional[str],
    source_type: SourceType,
    source_zone: "Optional[SourceZone]",
    index_names: "tuple[tuple[str, str], ...]",
    bigint_columns: "frozenset[str]",
) -> str:
    """:func:`_generated_script` as the target script to store. Cached: a change of many
    tables is made twice (:func:`_change_keys`)."""
    return render_target_ddl(
        _generated_script(
            SchemaConverter(source_type=source_type, source_zone=source_zone),
            TableDef.model_validate_json(table_json), stored,
            index_names=dict(index_names) or None, bigint_columns=bigint_columns,
        )
    )


def has_user_edits(
    table: TableDef,
    stored: Optional[str],
    *,
    identity_columns: "Collection[str]" = (),
    source_type: SourceType = SourceType.MYSQL,
    source_zone: "Optional[SourceZone]" = None,
    index_names: "Optional[Mapping[str, str]]" = None,
    preserve_foreign_keys: bool = True,
) -> bool:
    """Whether ``stored`` holds something the tool cannot generate again: a script the
    primary-key picker made (any strategy, any leading column, with the
    ``identity_columns`` that follow an identity key now) holds nothing of the user's. Nor
    does one that an earlier version made, which left a column that references the table's
    own identity key as it was. Cached: the screen asks on each render."""
    return stored is not None and _has_user_edits(
        table.model_dump_json(), stored, source_type, source_zone,
        tuple(sorted((index_names or {}).items())), preserve_foreign_keys,
        bigint_references_from_ddl(table, stored) & frozenset(identity_columns),
    )


@functools.lru_cache(maxsize=1024)
def _has_user_edits(
    table_json: str,
    stored: str,
    source_type: SourceType,
    source_zone: "Optional[SourceZone]",
    index_names: "tuple[tuple[str, str], ...]",
    preserve_foreign_keys: bool,
    bigint_columns: "frozenset[str]",
) -> bool:
    table = TableDef.model_validate_json(table_json)
    names = dict(index_names)
    converter = SchemaConverter(source_type=source_type, source_zone=source_zone)
    text = " ".join((rename_index_script(stored, names) if names else stored).split())

    def generates(conversion: TableConversion) -> bool:
        # Without the foreign keys too, when they are off: the editor then opens on that.
        scripts = [conversion]
        if not preserve_foreign_keys:
            scripts.append(conversion.model_copy(update={"foreign_key_ddls": []}))
        return any(text == " ".join(render_target_ddl(c).split()) for c in scripts)

    conversion = _generated_script(
        converter, table, stored, index_names=names or None, bigint_columns=bigint_columns,
    )
    if generates(conversion):
        return False
    others = [fk for fk in table.foreign_keys if fk.referenced_table != table.name]
    if len(others) == len(table.foreign_keys):
        return True
    # An earlier version left a column that references the table's own identity key as it
    # was, which is what the table without those keys converts to.
    earlier = _generated_script(
        converter, table.model_copy(update={"foreign_keys": others}), stored,
        index_names=names or None, bigint_columns=bigint_columns,
    )
    return not generates(conversion.model_copy(update={"target_ddl": earlier.target_ddl}))


def store_key_strategy(
    conv_state: SchemaConversionState,
    table: TableDef,
    strategy: PrimaryKeyStrategy,
    *,
    leading: Optional[str] = None,
    tables: "Sequence[TableDef]" = (),
    source_type: SourceType = SourceType.MYSQL,
    source_zone: "Optional[SourceZone]" = None,
    index_renames: "Optional[Mapping[str, Mapping[str, str]]]" = None,
) -> Optional[str]:
    """Store ``strategy`` for ``table``'s key, and bring the columns that reference the key
    into line with its type in every other table whose DDL the user has not edited.

    Aurora DSQL refuses a foreign key from a numeric column to a bigint one, and cannot
    change a column's type after the load, so a key that becomes an identity takes its
    referencing columns with it (and gives them back when it stops being one). A table the
    user edited is left as it is: the picker names its columns. The script the strategy
    generates is stored only when it differs from the table's conversion with nothing
    stored. Returns why a composite key was refused (nothing is stored then), else ``None``.
    """
    is_postgres = source_type is SourceType.POSTGRES
    tables = tables or [table]
    converter = SchemaConverter(source_type=source_type, source_zone=source_zone)
    references = IdentityReferences(
        tables, conv_state.get_edited_target_ddl, source_type=source_type
    )
    before = references.following()
    after = references.following(
        {table.name: strategy is PrimaryKeyStrategy.IDENTITY_WITH_CACHE}
    )
    generated = references.generated()
    renames = index_renames or {}
    none: "frozenset[str]" = frozenset()

    columns = after.get(table.name, none)
    if strategy is PrimaryKeyStrategy.COMPOSITE_KEY:
        conversion = build_composite_conversion(
            converter, table, leading or "", index_names=renames.get(table.name),
            bigint_columns=columns,
        )
        if is_composite_key_placeholder(conversion.target_ddl):
            # Never the comment a refused key yields: it would be the table's only DDL.
            return next(
                (w.message for w in conversion.warnings), "the composite key was refused"
            )
        conv_state.set_edited_target_ddl(table.name, render_target_ddl(conversion))
    elif strategy is default_primary_key_strategy(
        table, is_postgres=is_postgres
    ) and columns == generated.get(table.name, none):
        conv_state.clear_edited_target_ddl(table.name)
    else:
        build = (
            build_identity_conversion
            if strategy is PrimaryKeyStrategy.IDENTITY_WITH_CACHE
            else build_keep_conversion
        )
        conv_state.set_edited_target_ddl(
            table.name,
            render_target_ddl(
                build(
                    converter, table, index_names=renames.get(table.name),
                    bigint_columns=columns,
                )
            ),
        )

    align_identity_references(
        conv_state, [other for other in tables if other.name != table.name],
        references=references, before=before, source_type=source_type,
        source_zone=source_zone, index_renames=renames,
    )
    return None


def align_identity_references(
    conv_state: SchemaConversionState,
    tables: "Sequence[TableDef]",
    *,
    references: IdentityReferences,
    before: "Optional[Mapping[str, Collection[str]]]" = None,
    source_type: SourceType = SourceType.MYSQL,
    source_zone: "Optional[SourceZone]" = None,
    index_renames: "Optional[Mapping[str, Mapping[str, str]]]" = None,
) -> None:
    """Give each of ``tables`` whose DDL the user has not edited the bigint columns that the
    stored key choices ask for (``references``, over the whole schema), and no others.

    ``before``: the columns that followed a key when each stored script was made (default:
    the ones that follow now), to tell a script the tool made from an edited one. A script is
    stored only when it differs from the table's conversion with nothing stored."""
    is_postgres = source_type is SourceType.POSTGRES
    following = references.following()
    generated = references.generated()
    before = following if before is None else before
    renames = index_renames or {}
    none: "frozenset[str]" = frozenset()
    for table in tables:
        columns = following.get(table.name, none)
        default_columns = generated.get(table.name, none)
        stored = conv_state.get_edited_target_ddl(table.name)
        held = (
            default_columns if stored is None else bigint_references_from_ddl(table, stored)
        )
        if held == columns or has_user_edits(
            table, stored, identity_columns=before.get(table.name, none),
            source_type=source_type, source_zone=source_zone,
            index_names=renames.get(table.name),
            preserve_foreign_keys=conv_state.preserve_foreign_keys,
        ):
            continue
        if columns == default_columns and (
            stored is None
            or primary_key_strategy_from_ddl(table, stored)
            in (None, default_primary_key_strategy(table, is_postgres=is_postgres))
        ):
            conv_state.clear_edited_target_ddl(table.name)
            continue
        conv_state.set_edited_target_ddl(
            table.name,
            _generated_target_ddl(
                table.model_dump_json(), stored, source_type, source_zone,
                tuple(sorted((renames.get(table.name) or {}).items())), columns,
            ),
        )


# A change to a key converts the tables that reference it again, some milliseconds each.
# More than this many are converted in a worker first: the event loop serves the whole app.
_INLINE_CONVERSIONS = 20


def _change_keys(
    ui: object,
    conv_state: SchemaConversionState,
    change: "Callable[[SchemaConversionState], Optional[str]]",
    done: "Callable[[Optional[str]], None]",
    *,
    converted: int,
    tables: "Sequence[TableDef]",
    conversion: Optional[SchemaConversionResult],
    source_type: SourceType,
    source_zone: "Optional[SourceZone]",
) -> "Optional[Awaitable[None]]":
    """Make ``change`` in ``conv_state``, which converts ``converted`` tables again, and call
    ``done`` with its result: at once for a few tables, else in the returned awaitable (an
    event handler returns it), after a worker made the same change on a copy."""
    if converted <= _INLINE_CONVERSIONS:
        done(change(conv_state))
        return None

    async def in_worker_first() -> None:
        from nicegui import context as _ctx
        from nicegui import run as _run

        client = _ctx.client
        # Modal, so that nothing else changes these scripts meanwhile.
        with client:
            with ui.dialog().props("persistent") as dialog, ui.card():  # type: ignore[attr-defined]
                render_notice(
                    ui, tone="info", busy=True,
                    header=f"Generating the DDL of {converted} tables that reference this key",
                )
            dialog.open()
        try:
            await _run.io_bound(
                _warm_key_change, change, dict(conv_state.edited_target_ddls),
                conv_state.preserve_foreign_keys, tables, conversion, source_type, source_zone,
            )
            result = change(conv_state)
        finally:
            _safe_post_await_ui(client, dialog.close)
        _safe_post_await_ui(client, lambda: done(result))

    return in_worker_first()


def _warm_key_change(
    change: "Callable[[SchemaConversionState], Optional[str]]",
    scripts: "dict[str, str]",
    preserve_foreign_keys: bool,
    tables: "Sequence[TableDef]",
    conversion: Optional[SchemaConversionResult],
    source_type: SourceType,
    source_zone: "Optional[SourceZone]",
) -> None:
    """Make ``change`` on a copy of the stored ``scripts``, and read from each script it
    changes what the next render reads: the change and the render then find every conversion
    cached. Runs in a worker; the session's own state is not touched."""
    trial = SchemaConversionState()
    trial.edited_target_ddls = dict(scripts)
    trial.preserve_foreign_keys = preserve_foreign_keys
    change(trial)
    following = IdentityReferences(
        tables, trial.get_edited_target_ddl, source_type=source_type
    ).following()
    generated = {c.table: c.target_ddl for c in (conversion.tables if conversion else ())}
    for table in tables:
        stored = trial.get_edited_target_ddl(table.name)
        if stored is None or stored == scripts.get(table.name):
            continue
        shared = {
            "source_type": source_type,
            "index_names": conversion.index_renames.get(table.name) if conversion else None,
            "identity_columns": following.get(table.name, ()),
        }
        has_user_edits(
            table, stored, source_zone=source_zone,
            preserve_foreign_keys=preserve_foreign_keys, **shared,
        )
        stored_strategy_notes(
            table, stored, generated_ddl=generated.get(table.name, ""), **shared
        )


def _identity_eligible(table: TableDef) -> bool:
    """Return whether the "Server-generated (IDENTITY)" strategy applies to ``table``.

    Delegates to :func:`converter.identity_strategy_applies` -- the converter both
    APPLIES the strategy and now DEFAULTS to it, so the rule has to live with the
    converter; the picker owning a private copy is how the two surfaces came to
    disagree about the same table.
    """
    return identity_strategy_applies(table)


def _render_pk_strategy_picker(
    ui: object,
    table: TableDef,
    conv_state: SchemaConversionState,
    refresh: Callable[[], None],
    *,
    source_type: SourceType = SourceType.MYSQL,
    index_names: "Optional[Mapping[str, str]]" = None,
    source_zone: "Optional[SourceZone]" = None,
    tables: "Sequence[TableDef]" = (),
    conversion: Optional[SchemaConversionResult] = None,
    references: Optional[IdentityReferences] = None,
    identity_columns: "Collection[str]" = (),
    cdc_only: bool = False,
) -> None:
    """Per-table primary-key strategy picker (Keep / Server-generated / Composite).

    ``source_type`` selects the word for the SOURCE mechanism. The converter's warnings and
    Evaluation were made engine-correct earlier, but this PICKER -- where the operator
    actually makes the decision -- still named AUTO_INCREMENT to a PostgreSQL user whose
    database has no such thing, and its "no alternative applies" hint explained the absence
    in MySQL terms, so a PG user with a non-serial key could not tell why IDENTITY was
    withheld.

    Per table. The default is what the converter emits with nothing stored: Server-generated
    for a single-column generated key that bigint holds (a MySQL AUTO_INCREMENT key as well
    as a PostgreSQL serial / identity), Keep source PK otherwise. The tiles beyond Keep are
    each offered only when they apply to this table:

    * Server-generated (IDENTITY) -- for a single-column AUTO_INCREMENT key: the key
      becomes ``BIGINT ... GENERATED BY DEFAULT AS IDENTITY (CACHE 65536)``. ``BY
      DEFAULT`` means Full Load still inserts the source's own ids and the sequence is
      advanced past them afterwards (the Full Load engine's identity-sequence sync),
      so the data path is unchanged -- this is the faithful port of AUTO_INCREMENT.
    * Composite key -- prepends a high-cardinality column to the key, requiring the
      application to key on the full composite key.

    Every choice is stored by baking the chosen target script into
    ``conv_state.edited_target_ddls`` -- the same field Full Load and Schema Apply
    already consume and the session snapshot persists -- so the picker holds NO
    separate state and is resume-safe. The picker's rendered state is derived back out
    of that stored DDL (composite key columns / identity clause).

    UUID is deliberately NOT offered here: the converter's UUID strategy retypes the
    key column to ``uuid``, which the tool's Full Load cannot populate from the
    source's integer ids (an int->uuid insert fails), so it would steer a data
    migration into a broken load. It remains reachable via manual DDL edit for a
    schema-only / greenfield case.

    ``source_zone`` is the source's time zone the whole conversion wrote clock defaults in
    (G149): the stored script is re-converted with it, so it keeps those defaults.

    A key that becomes an identity is bigint, so the columns that reference it have to be
    too: a choice also re-generates the other ``tables`` whose DDL the user has not edited
    (:func:`store_key_strategy`), and the picker names the columns, and the ones left to
    the user. ``references`` and ``identity_columns`` (this table's columns that follow an
    identity key now) are the render's, computed once for all its tables; ``conversion`` is
    the whole inventory's.

    A choice that would discard the user's own edits of the table's DDL asks first.
    """
    # Only tables with a primary key can have a monotonic-key hot partition to fix.
    if not table.primary_key:
        return
    # The source mechanism's name. MySQL's strings stay byte-identical.
    _key_word = (
        "serial / identity" if source_type is SourceType.POSTGRES else "AUTO_INCREMENT"
    )
    # Unsized: whether the Composite tile applies at all. Sizing converts the table, which
    # every render of every generated table cannot afford (thousands of tables); it runs
    # for the dropdown of a composite table and when the tile is clicked.
    candidates = composite_leading_candidates(
        table, is_postgres=source_type is SourceType.POSTGRES, sized=False
    )
    identity_ok = _identity_eligible(table)
    # What this table gets with NOTHING stored. Not the same as identity_ok: a MySQL
    # `bigint unsigned` key is eligible for the tile (an operator may accept the
    # narrowing) but is NOT defaulted to it, because the widening to bigint could drop
    # an existing row. The picker has to render the strategy that is actually emitted.
    identity_by_default = (
        default_primary_key_strategy(
            table, is_postgres=source_type is SourceType.POSTGRES
        )
        is PrimaryKeyStrategy.IDENTITY_WITH_CACHE
    )
    name = table.name
    tables = tables or [table]
    if references is None:
        references = IdentityReferences(
            tables, conv_state.get_edited_target_ddl, source_type=source_type
        )
    following_key = references.of_key(table) if identity_ok else []
    stored = conv_state.get_edited_target_ddl(name)
    current_leading = (
        composite_leading_from_ddl(table, stored) if stored is not None else None
    )
    is_composite = current_leading is not None
    # Composite is checked first: it is the more structural rewrite (it changes the
    # key COLUMNS), and the two strategies are mutually exclusive in a stored DDL.
    is_identity = not is_composite and (
        # A stored script is the single source of truth for the picker's state; with
        # NOTHING stored the table takes the converter's DEFAULT, which is now
        # IDENTITY_WITH_CACHE wherever it applies (it preserves the source's value
        # generation). Reading "nothing stored" as Keep would show the operator a tile
        # that contradicts the DDL beside it.
        identity_from_ddl(table, stored) if stored is not None else identity_by_default
    )
    index_renames = conversion.index_renames if conversion is not None else {name: index_names or {}}

    def _change(
        change: "Callable[[SchemaConversionState], Optional[str]]", *, converted: int
    ) -> "Optional[Awaitable[None]]":
        def done(refused: Optional[str]) -> None:
            if refused is not None:
                ui.notify(refused, type="negative")  # type: ignore[attr-defined]
            refresh()  # a refused leader: the tiles and the dropdown go back to the stored one

        return _change_keys(
            ui, conv_state, change, done, converted=converted, tables=tables,
            conversion=conversion, source_type=source_type, source_zone=source_zone,
        )

    def _user_edited(edited_table: TableDef, columns: "Collection[str]") -> bool:
        return has_user_edits(
            edited_table, conv_state.get_edited_target_ddl(edited_table.name),
            identity_columns=columns, source_type=source_type, source_zone=source_zone,
            index_names=index_renames.get(edited_table.name),
            preserve_foreign_keys=conv_state.preserve_foreign_keys,
        )

    def _store(
        strategy: PrimaryKeyStrategy, leading: Optional[str] = None
    ) -> "Optional[Awaitable[None]]":
        """Store the choice and re-render -- after asking, when that discards the user's
        own edits of this table's DDL. What it returns, the event handler returns
        (:func:`_change_keys`)."""

        def store() -> "Optional[Awaitable[None]]":
            return _change(
                lambda state: store_key_strategy(
                    state, table, strategy, leading=leading, tables=tables,
                    source_type=source_type, source_zone=source_zone,
                    index_renames=index_renames,
                ),
                converted=len({t for t, _column in following_key}),
            )

        if not _user_edited(table, identity_columns):
            return store()
        _open_discard_edits_dialog(
            ui, name, PRIMARY_KEY_STRATEGY_LABELS[strategy], on_confirm=store,
            on_cancel=refresh,
        )
        return None

    def _select_strategy(choice: str) -> "Optional[Awaitable[None]]":
        """Apply a primary-key strategy choice (called with the tile's value)."""
        if choice == selected:
            return None  # the tile already chosen: nothing to change, and nothing to discard
        if choice == _IDENTITY_PK:
            return _store(PrimaryKeyStrategy.IDENTITY_WITH_CACHE)
        if choice == _KEEP_PK:
            return _store(PrimaryKeyStrategy.KEEP_INTEGER)
        leading = default_composite_leading(
            table, is_postgres=source_type is SourceType.POSTGRES
        )
        if leading is not None:
            return _store(PrimaryKeyStrategy.COMPOSITE_KEY, leading)
        ui.notify(  # type: ignore[attr-defined]
            "No NOT NULL column can lead a composite key here: with each one the "
            "key is estimated over Aurora DSQL's 1024-byte key limit.",
            type="negative",
        )
        refresh()
        return None

    def _select_leading(event: object) -> "Optional[Awaitable[None]]":
        leading = getattr(event, "value", None)
        if leading and leading != current_leading:
            return _store(PrimaryKeyStrategy.COMPOSITE_KEY, leading)
        return None

    def _align() -> "Optional[Awaitable[None]]":
        """Give the columns that reference an identity key its type, in the tables whose
        DDL the user has not edited."""
        return _change(
            lambda state: align_identity_references(
                state, tables,
                references=IdentityReferences(
                    tables, state.get_edited_target_ddl, source_type=source_type
                ),
                source_type=source_type, source_zone=source_zone, index_renames=index_renames,
            ),
            converted=len({t for t, _column in following_key}),
        )

    # Offer only the strategies that actually apply to this table (radio_tiles has a
    # single group-level lock, so a tile that cannot be used is not shown rather than
    # rendered dead). Keep is always present; Server-generated for an AUTO_INCREMENT
    # single-column key; Composite when a high-cardinality leading column exists. Each
    # title is PRIMARY_KEY_STRATEGY_LABELS', so whatever names a table's strategy later
    # (the conversion report) says what the operator chose it as.
    tiles: list[tuple[str, str, str, str]] = [
        (
            _KEEP_PK,
            "vpn_key",
            PRIMARY_KEY_STRATEGY_LABELS[PrimaryKeyStrategy.KEEP_INTEGER],
            f"Target key stays ({', '.join(table.primary_key)}), exactly as on "
            "the source. "
            + (
                # The source GENERATES this key, and keeping the column as-is is
                # precisely what drops that generator (DSQL can only generate into a
                # bigint identity). Saying "nothing changes" here contradicted the
                # conversion warning shown beside it -- on the DEFAULT choice.
                "The column type is unchanged, but DSQL will NOT fill it: the "
                "application must supply the value on every insert."
                if table.auto_increment_column
                else "Nothing in the application changes."
            ),
        )
    ]
    if identity_ok:
        tiles.append(
            (
                _IDENTITY_PK,
                "pin",
                PRIMARY_KEY_STRATEGY_LABELS[PrimaryKeyStrategy.IDENTITY_WITH_CACHE],
                "DSQL fills the integer key (GENERATED BY DEFAULT AS IDENTITY, "
                "CACHE 65536), spreading inserts across nodes. Faithful port of "
                f"{_key_word}: the loader keeps the source ids; gaps/loose order "
                "after."
                + (
                    " The columns that reference this key become bigint too: "
                    f"{_listing([f'{t}.{c}' for t, c in following_key], limit=5)}."
                    if following_key
                    else ""
                ),
            )
        )
    if candidates or is_composite:
        tiles.append(
            (
                _COMPOSITE_PK,
                "shuffle",
                PRIMARY_KEY_STRATEGY_LABELS[PrimaryKeyStrategy.COMPOSITE_KEY],
                "Prepend a high-cardinality column to spread writes across DSQL "
                "partitions. Higher insert throughput, but the application must "
                "key on the full composite key.",
            )
        )

    if is_composite:
        selected = _COMPOSITE_PK
    elif is_identity:
        selected = _IDENTITY_PK
    else:
        selected = _KEEP_PK

    with ui.card().classes("w-full !shadow-none border border-gray-200 bg-gray-50 p-3 gap-2"):  # type: ignore[attr-defined]
        ui.label("Primary key").classes("text-sm font-semibold text-gray-700")  # type: ignore[attr-defined]
        # Cloudscape "Tiles", not a segmented control: this is a decision with real
        # consequences (a composite/identity key changes what the application relies
        # on, and is immutable once created), so each option needs a sentence
        # explaining the trade-off. Shared with the Data Migration type picker via
        # ui/design.radio_tiles.
        radio_tiles(
            ui,
            tuple(tiles),
            label=f"Primary key of {table.name}",
            selected=selected,
            on_select=_select_strategy,
            # Only the Keep tile applies -- no alternative strategy fits this table --
            # so the group is muted (nothing to switch to).
            locked=len(tiles) == 1,
            compact=True,
        )
        if is_composite:
            # The leaders that fit, plus the stored one whatever it is (a hand-written or
            # earlier-sized key): a select whose value is not among its options raises.
            leaders = composite_leading_candidates(
                table, is_postgres=source_type is SourceType.POSTGRES
            )
            options: "list[str] | dict[str, str]" = list(leaders)
            if current_leading not in leaders:
                options = {
                    current_leading: f"{current_leading} (the stored key)",
                    **{leader: leader for leader in leaders},
                }
            ui.select(  # type: ignore[attr-defined]
                options,
                value=current_leading,
                label="Leading column (high-cardinality)",
                on_change=_select_leading,
            ).classes("w-full max-w-md").props("dense outlined")
            key_order = [current_leading, *table.primary_key]
            # INFO, not amber: this is what the operator just CHOSE, so it is a
            # consequence to plan for, not a problem with the conversion -- and the
            # sibling IDENTITY tile's equally-consequential note is already info. Amber
            # here read as "something is wrong with this table".
            render_notice(
                ui,
                tone="info",
                header="What changes for the application with a composite key",
                body=(
                    f"The target primary key becomes ({', '.join(key_order)}), which is "
                    "what spreads writes across DSQL partitions. Plan for three things. "
                    "The application's queries, joins and upserts must key on the FULL "
                    f"composite key. A UNIQUE index on the original key "
                    f"({', '.join(table.primary_key)}) is created for you, so its "
                    "uniqueness is preserved. And if you replicate this table with CDC, "
                    "keep every key column in capture: CDC builds the composite key from "
                    "each row's values, so excluding one of its columns stops replication "
                    "for this table."
                ),
            )
            # Its own notice: the leading column must be immutable, and the tool cannot check
            # it. How a source UPDATE of it replicates depends on the CDC infrastructure. One
            # deployed by this version (sink plugin v51 or later) keys the table's change
            # records on the SOURCE primary key (core.cdc.choose_rekey_routing), so Debezium
            # sends the UPDATE as ONE record and the sink applies it as delete-old +
            # insert-new in one transaction -- on PostgreSQL only under REPLICA IDENTITY FULL,
            # which the REPLICA_IDENTITY_COVERS_KEY prerequisite blocks Start on. One deployed
            # by an earlier version keys the records on the composite key, so the UPDATE is a
            # DELETE of the old key plus an INSERT of the new one: different keys, so
            # different topic partitions with no ordering between them. An insert that lands
            # first is rejected by the UNIQUE index over the original key (SQLSTATE 23505)
            # and dead-lettered, and the delete then removes the row -- on both engines (see
            # core.cdc.SchemaDriftKind.UNIQUE_CONFLICT).
            render_notice(
                ui,
                tone="warning",
                icon="key_off",
                header=(
                    f"Confirm that '{current_leading}' is never UPDATEd on the source"
                ),
                body=(
                    # Amber is deliberate even though this is an opt-in choice: unlike the
                    # note above, this is a PRECONDITION the tool cannot check, and
                    # violating it can lose rows on older CDC infrastructure. The wording
                    # asks for a confirmation rather than reporting a fault.
                    "The tool cannot verify this, so it is worth checking before you "
                    "apply. Pick a column whose value is fixed for the life of the row (a "
                    "tenant or customer id, a creation-date bucket). If the source UPDATEs "
                    f"'{current_leading}' while CDC runs, CDC infrastructure deployed by "
                    "this version replicates it in order: the old row is deleted and the new "
                    "one inserted in one transaction (a PostgreSQL source needs REPLICA "
                    "IDENTITY FULL for that, which Start checks). On CDC infrastructure "
                    "deployed by an earlier version it is a delete of the old key plus an "
                    "insert of the new one that can apply in either order, on both source "
                    "engines: an insert that lands first is dead-lettered, and the row can "
                    "disappear from the target. Aurora DSQL also cannot change a key value "
                    "after the row is created."
                ),
            )
        elif is_identity:
            render_notice(
                ui,
                tone="info",
                header="DSQL will generate the key; expect gaps and loose ordering",
                body=(
                    f"'{table.auto_increment_column}' becomes a cached identity "
                    "(BIGINT, CACHE 65536): each DSQL node draws its own block of "
                    "values, which spreads inserts but means the key is no longer "
                    "gap-free or strictly increasing. Fine when the id is just an "
                    "opaque surrogate; reconsider if the application relies on the "
                    "key being sequential (e.g. invoice/order numbers). Full Load "
                    "keeps the source ids and the sequence is advanced past them, so "
                    "the app's later inserts do not collide."
                ),
            )
            _render_following_columns(
                ui, table, following_key, conv_state, conversion,
                tables=tables, references=references, user_edited=_user_edited, align=_align,
                cdc_only=cdc_only,
            )
        elif not candidates and not identity_ok:
            # No alternative strategy applies to this table, so only Keep is offered --
            # say why the alternatives are absent, by the table's actual reasons.
            inline_hint(
                ui,
                "No alternative primary-key strategy applies: "
                + _no_alternative_reasons(table, source_type=source_type)
                + ".",
                tone="neutral",
            )


def _open_discard_edits_dialog(
    ui: object,
    object_name: str,
    choice: str,
    *,
    on_confirm: "Callable[[], Optional[Awaitable[None]]]",
    on_cancel: Callable[[], None],
) -> None:
    """Ask before a primary-key choice replaces a target DDL that holds the user's edits."""
    from nicegui import context as _ctx

    # At the client's top level, like the REPLACE dialog: one built in the tile's own slot
    # may never show. Persistent: closed only by a button, so Cancel puts the picker back.
    with _ctx.client:
        with ui.dialog().props("persistent") as dialog, ui.card().classes(  # type: ignore[attr-defined]
            "gap-2"
        ).style("min-width: 360px; max-width: 560px"):
            ui.label("Discard your DDL edits?").classes(  # type: ignore[attr-defined]
                "text-lg font-semibold"
            )
            render_notice(
                ui,
                tone="warning",
                header=f"Your edits to the target DDL of '{object_name}' will be lost",
                body=(
                    f"'{choice}' generates the DDL of this table again, without your changes. "
                    "To keep them, choose Cancel, copy the DDL, and make the changes again "
                    "after you choose the key."
                ),
            )

            def _answer(
                then: "Callable[[], Optional[Awaitable[None]]]",
            ) -> "Optional[Awaitable[None]]":
                dialog.close()
                return then()

            with ui.row().classes("justify-end gap-2 w-full"):  # type: ignore[attr-defined]
                ui.button("Cancel", on_click=lambda: _answer(on_cancel)).props(  # type: ignore[attr-defined]
                    "flat"
                )
                ui.button(  # type: ignore[attr-defined]
                    "Discard edits", on_click=lambda: _answer(on_confirm)
                ).props("color=negative")
        dialog.open()


# As the foreign key type check of a CDC only migration says (core.prerequisites).
_CDC_ONLY_NO_REPLACE = (
    "With CDC only, do not use Replace for a table that is already on Aurora DSQL: Replace "
    "deletes its rows, and CDC only has no Full Load step. Switch the migration type to Full "
    "load + CDC and load the table with Drop & reload."
)


def _render_following_columns(
    ui: object,
    table: TableDef,
    following: "Sequence[tuple[str, str]]",
    conv_state: SchemaConversionState,
    conversion: Optional[SchemaConversionResult],
    *,
    tables: "Sequence[TableDef]",
    references: IdentityReferences,
    user_edited: "Callable[[TableDef, Collection[str]], bool]",
    align: "Callable[[], Optional[Awaitable[None]]]",
    cdc_only: bool = False,
) -> None:
    """Name the columns that reference ``table``'s identity key: the ones created as bigint
    with it, and the ones a table's DDL still gives a type Aurora DSQL refuses a foreign key
    from. Of these, ``align`` changes the tables that ``user_edited`` tells are not edited (a
    key chosen in an earlier version, or typed in the DDL); the others are the user's. With
    the foreign keys off nothing is refused, and only the first are named. ``cdc_only``: a
    table that is already on the target is not replaced, because no load fills it again."""
    if not following:
        return
    wanted = {name for name, _column in following}
    generated = {
        c.table: c.target_ddl
        for c in (conversion.tables if conversion is not None else ())
        if c.table in wanted
    }
    bigint: list[str] = []
    refused: "dict[str, list[str]]" = {}
    for name, column in following:
        script = conv_state.get_edited_target_ddl(name) or generated.get(name, "")
        declared = script_column_types(script).get(column)
        if declared is None or foreign_key_types_match(declared, "bigint"):
            bigint.append(f"{name}.{column}")
        else:
            refused.setdefault(name, []).append(f"{name}.{column}")
    if bigint:
        render_notice(
            ui,
            tone="info",
            header="The columns that reference this key are bigint too",
            body=(
                f"{_listing(bigint, limit=20)}: "
                + (
                    "Aurora DSQL refuses a foreign key from a numeric column to a bigint one."
                    if conv_state.preserve_foreign_keys
                    else "they have the type of the key."
                )
                + " Apply these tables too"
                + (
                    f". {_CDC_ONLY_NO_REPLACE} " if cdc_only
                    else ", with Replace if they are already on Aurora DSQL. Replace deletes "
                    "their rows: for a table that is already loaded, use Reload specific tables "
                    "with Drop & reload on the Full Load step instead. "
                )
                + "Full Load refuses a row whose value is above 9223372036854775807, the bigint "
                "maximum."
            ),
        )
    if not refused or not conv_state.preserve_foreign_keys:
        return
    now = references.following()
    not_edited: list[str] = []
    edited: list[str] = []
    for other in tables:
        if other.name in refused:
            is_edited = user_edited(other, now.get(other.name, ()))
            (edited if is_edited else not_edited).extend(refused[other.name])
    why = (
        f"'{table.name}.{table.auto_increment_column}' is bigint, and Aurora DSQL refuses a "
        "foreign key to it from a column of another kind of type."
    )
    until = (
        _CDC_ONLY_NO_REPLACE if cdc_only
        else "A load that includes both tables does not start until the types match."
    )
    if not_edited:
        render_notice(
            ui,
            tone="error",
            header="Change these columns to bigint",
            body=(
                f"{_listing(not_edited, limit=20)}: {why} Choose Change to bigint: the tool "
                f"generates the DDL of these tables again. Then apply the tables. {until}"
            ),
        )
        ui.button("Change to bigint", on_click=align).props(  # type: ignore[attr-defined]
            "color=primary dense no-caps"
        )
    if edited:
        render_notice(
            ui,
            tone="error",
            header="Change these columns to bigint in the DDL that you edited",
            body=(
                f"{_listing(edited, limit=20)}: {why} The tool does not change a target DDL "
                "that you edited. Edit the DDL of each table, change the column to bigint, and "
                f"apply the table. {until}"
            ),
        )


def _no_alternative_reasons(table: TableDef, *, source_type: SourceType) -> str:
    """Why neither Server-generated nor Composite applies to ``table`` -- its actual
    reasons: a generated key that is not an integer, or part of a composite key; NOT NULL
    columns of types Aurora DSQL cannot index, or too large for its key."""
    from dsql_migrator.core.converter import unkeyable_columns

    is_postgres = source_type is SourceType.POSTGRES
    key_word = "serial / identity" if is_postgres else "AUTO_INCREMENT"
    generated = table.auto_increment_column
    if generated and table.primary_key == [generated]:
        declared = next((c.mysql_type for c in table.columns if c.name == generated), "")
        identity = (
            f"its {key_word} key '{generated}' is {declared}, not an integer (an Aurora "
            "DSQL identity is bigint)"
        )
    elif generated:
        identity = (
            f"its {key_word} column '{generated}' is part of a composite key (an identity "
            "is a single column)"
        )
    else:
        identity = f"this table has no single-column {key_word} key"
    eligible = [
        c.name for c in table.columns if not c.nullable and c.name not in table.primary_key
    ]
    if not eligible:
        return f"{identity}, and no NOT NULL non-key column to lead a composite key"
    # Shown only when no column passes the (unsized) candidate filter: every NOT NULL
    # non-key column is of a type Aurora DSQL cannot index.
    unkeyable = unkeyable_columns(table, is_postgres=is_postgres)
    parts = [
        f"{n} becomes {unkeyable[n]}, which Aurora DSQL cannot index"
        for n in eligible
        if n in unkeyable
    ]
    return (
        f"{identity}, and no NOT NULL non-key column can lead a composite key ("
        + "; ".join(parts)
        + ")"
    )


def _render_preview(
    ui: object,
    preview: DdlPreview,
    conv_state: SchemaConversionState,
    refresh: Callable[[], None],
    *,
    is_ai_candidate: bool = False,
    on_apply_object: Optional[Callable[[str], None]] = None,
    on_ai_chat: Optional[Callable[..., None]] = None,
    source_type: SourceType = SourceType.MYSQL,
    index_renames: "Optional[Mapping[str, str]]" = None,
    is_user_edit: "Optional[Callable[[Optional[str]], bool]]" = None,
    on_reset: "Optional[Callable[[], Optional[Awaitable[None]]]]" = None,
    on_edited: "Optional[Callable[[], bool]]" = None,
) -> None:
    """Render one object's source-vs-target DDL diff (Req 10.2, 11.5).

    For an auto-converted table the source and target DDL are shown as a
    side-by-side, change-highlighted diff (via the editable target), so the user
    sees exactly what the conversion changed. The target is editable (the edit is
    remembered per object and used on apply, and the diff re-computes against the
    edit). An object that is not auto-converted (a view or table the conversion could
    not convert) shows its source + a read-only not-converted note, plus (for an AI
    candidate) the per-object AI-chat icon so the user can re-create it with AI DBA --
    with no "Use as target DDL" footer: Schema Apply does not create such an object, so
    the chat says to create it on the target by hand.
    """
    if preview.held_on_target is not None:
        render_notice(
            ui,
            tone="error",
            header="Name held on the target by another object",
            body=(
                f"'{preview.object_name}' cannot be created in either apply mode: its name "
                f"is held on the target by {preview.held_on_target} (Aurora DSQL keeps a "
                "schema's tables, views and indexes in one namespace; an earlier apply may "
                "have left it). "
                + (preview.held_advice or "Drop or rename that object on the target, then apply.")
            ),
        )
    elif preview.exists_on_target is True and not is_name_collision_placeholder(
        preview.target_ddl
    ):
        render_notice(
            ui,
            tone="warning",
            header="Object already exists on target",
            body=(
                f"'{preview.object_name}' already exists on the target. Choose "
                "Skip to keep it or Replace (destructive) to recreate it."
            ),
        )
    if preview.old_copy_on_target is not None:
        # Not an ``elif``: an upgraded target usually holds both the quoted view and the
        # old copy, and a REPLACE drops the copy too.
        render_notice(
            ui,
            tone="info",
            header="An earlier version's copy of this view is on the target",
            body=(
                f"It is {preview.old_copy_on_target} (created without quotes, so stored in "
                f"lower case). Skip creates '{preview.object_name}' beside it; Replace also "
                "drops the old copy."
            ),
        )

    editable = _is_applicable_target_ddl(preview.target_ddl)
    with ui.column().classes("w-full gap-3"):  # type: ignore[attr-defined]
        if not editable:
            # Not auto-converted (view/trigger/routine): show the source + the
            # read-only not-converted target, plus (for an AI candidate) the AI-chat
            # icon to convert it with AI DBA.
            with ui.row().classes("items-center gap-1 w-full no-wrap"):  # type: ignore[attr-defined]
                ui.label(  # type: ignore[attr-defined]
                    f"Source DDL ({'PostgreSQL' if source_type is SourceType.POSTGRES else 'MySQL'})"
                ).classes("text-sm font-semibold text-gray-900")
                ui.space()  # type: ignore[attr-defined]
                _render_copy_ddl_button(ui, preview.source_ddl, label="Source DDL")
            render_code(ui, preview.source_ddl, language="sql").classes("w-full")
            with ui.row().classes("items-center gap-1 w-full no-wrap"):  # type: ignore[attr-defined]
                ui.label("Target DDL (Aurora DSQL)").classes(  # type: ignore[attr-defined]
                    "text-sm font-semibold text-gray-900"
                )
                ui.space()  # type: ignore[attr-defined]
                _render_copy_ddl_button(ui, preview.target_ddl, label="Target DDL")
            render_code(ui, preview.target_ddl, language="sql").classes("w-full")
            if is_ai_candidate:
                _render_generate_suggestion(
                    ui,
                    object_name=preview.object_name,
                    source_ddl=preview.source_ddl,
                    deterministic=preview.target_ddl,
                    on_ai_chat=on_ai_chat,
                )
        else:
            # Auto-converted: the source/target diff over the deterministic (editable)
            # conversion. AI guidance is a compact icon next to each conversion warning
            # below (mirrors Evaluation), not a separate toolbar button.
            _render_editable_target(
                ui,
                preview,
                conv_state,
                on_apply_object,
                source_type=source_type,
                index_renames=index_renames,
                is_user_edit=is_user_edit,
                on_reset=on_reset,
                on_edited=on_edited,
            )

    if preview.warnings:
        _render_conversion_warnings(
            ui,
            preview.warnings,
            on_ai_chat=on_ai_chat,
            # Names that share a stored form: only a source rename helps, so no AI help
            # (its "Use as target DDL" would store an edit every apply path ignores).
            ai_withheld=is_name_collision_placeholder(preview.target_ddl),
            object_name=preview.object_name,
            source_ddl=preview.source_ddl,
            deterministic_ddl=preview.target_ddl,
        )


# The fence languages a target DDL is read from: SQL, or none. A ```mysql block is the
# source shown for comparison; a ```text error or a ```diff never holds the DDL to adopt.
_SQL_FENCE_LANGUAGES = frozenset({"", "sql", "postgresql", "postgres", "pgsql", "psql", "plpgsql"})


def _reply_object_ddl(
    markdown: str, object_name: str, kind: Optional[str] = None
) -> "Optional[tuple[list[str], list[str]]]":
    """``(the object's statements, labels of the rest)`` from the LAST sql block of an AI
    reply that creates ``object_name`` (as ``kind`` -- TABLE / VIEW -- when given); ``None``
    when no block does.

    Fences are paired as the AI panel renders them, whatever their language, so the block
    is the one the user sees; one tagged other than SQL is never read (a ```mysql 'before'
    block, a ```text error message). Only the object's own statements are taken -- its
    CREATE, and for a table its indexes and foreign keys -- never a verification SELECT or
    another object's CREATE beside them, a statement that lost its ``;`` included
    (:func:`split_glued_statements`). Its schema ensure and its own DROP are no reason to
    refuse and go unmentioned: Schema Apply runs the generated schema ensure for an edit
    without one (:func:`override_apply_objects`; a table's current DDL keeps its own), and
    an edit applies in REPLACE mode, which drops the object."""
    import textwrap

    from dsql_migrator.ui.ai_chat_drawer import split_markdown_segments

    blocks = [
        # A fence in a list item is indented: stored as such, every line after the first
        # kept the item's indent in the editor.
        textwrap.dedent(body)
        for segment, body, language in split_markdown_segments(markdown or "")
        if segment == "code" and language.lower() in _SQL_FENCE_LANGUAGES
    ]
    for block in reversed(blocks):
        statements = [
            piece
            for statement in split_sql_statements(block)
            for piece in split_glued_statements(statement)
            if sql_without_comments(piece).strip()
        ]
        roles = [object_statement_role(statement, object_name) for statement in statements]
        created = [
            role[0]
            for role in roles
            if role is not None and role[0] in (_TABLE_KIND, _VIEW_KIND) and kind in (None, role[0])
        ]
        if not created:
            continue
        own_kind = created[-1]
        own: list[str] = []
        others: list[str] = []
        for statement, role in zip(statements, roles):
            if role is not None and (
                role[0] == own_kind
                or (own_kind == _TABLE_KIND and role[0] in (_INDEX_KIND, _FOREIGN_KEY_ROLE))
            ):
                own.append(statement)
            elif not is_object_scaffolding(statement, object_name):
                others.append(statement_label(statement))
        return own, list(dict.fromkeys(others))
    return None


def extract_ddl_from_reply(markdown: str, object_name: str) -> Optional[str]:
    """The target DDL an AI reply proposes for ``object_name``, or ``None``: the object's
    own statements from the last sql block that creates it (:func:`_reply_object_ddl`),
    one per paragraph. Pure."""
    found = _reply_object_ddl(markdown, object_name)
    if found is None:
        return None
    return "\n\n".join(terminated_sql_statement(statement) for statement in found[0])


@dataclass(frozen=True)
class DdlAdoption:
    """What "Use as target DDL" makes of one AI reply: the target-DDL script it stores
    (``None``: nothing to adopt) and what it tells the user."""

    script: Optional[str]
    notice: str


def adoption_blocker(object_name: str, deterministic: str) -> Optional[str]:
    """Why no reply can become ``object_name``'s target DDL, or ``None``.

    Adoption is offered only where the screen shows the target DDL to review, edit and
    reset, and an apply path runs it: never for a view the conversion could not convert (no
    apply path creates it, an edit included), a table it could not convert (shown
    read-only, with nothing to review), or a name-collision placeholder (only a source
    rename helps)."""
    if is_name_collision_placeholder(deterministic):
        return (
            f"{object_name} cannot be fixed in its target DDL: its name shares its first 63 "
            "bytes with another table or view. Shorten the names on the source."
        )
    if object_create_kind(deterministic, object_name) is None:
        return (
            f"{object_name} has no target DDL to set: the conversion could not convert it, "
            "so Schema Apply does not create it. Create it on the Aurora DSQL target yourself."
        )
    return None


def conversion_chat_note(object_name: str, deterministic: str) -> str:
    """What the conversion chat's grounding adds for an object no reply can become the
    target DDL of (:func:`adoption_blocker`), so the answer itself says what to do: there is
    no "Use as target DDL" button to say it. Empty for any other object."""
    if is_name_collision_placeholder(deterministic):
        return (
            "\n\nNo target DDL can create this object: its name shares its first 63 bytes "
            "with another table or view. Tell the user to shorten the names on the source."
        )
    if adoption_blocker(object_name, deterministic) is not None:
        return (
            "\n\nSchema Apply does not create this object (the conversion could not convert "
            "it), and this chat cannot set its target DDL. When you propose DDL for it, tell "
            "the user to run it on the Aurora DSQL target themselves."
        )
    return ""


def _listing(labels: Sequence[str], limit: int = 3) -> str:
    """``a, b and c`` -- past ``limit`` items, ``a, b, c and 2 more``."""
    if len(labels) > limit:
        return ", ".join(labels[:limit]) + f" and {len(labels) - limit} more"
    if len(labels) > 1:
        return ", ".join(labels[:-1]) + " and " + labels[-1]
    return labels[0] if labels else ""


def adopt_ddl_from_reply(
    markdown: str,
    object_name: str,
    deterministic: str,
    stored: Optional[str] = None,
    *,
    index_renames: "Optional[Mapping[str, str]]" = None,
) -> DdlAdoption:
    """What "Use as target DDL" makes of an AI reply for ``object_name``. Pure.

    The reply's statements for the object (:func:`_reply_object_ddl`) go into its current
    target DDL -- the ``stored`` edit, else the generated ``deterministic`` script -- each
    replacing the statement of the same kind and name, the rest kept
    (:func:`merge_object_ddl`); the notice names what was kept and what of the block was
    not taken. Untrusted model SQL, so each taken statement passes the denylist first. The
    footer is shown exactly when this yields a script, so a click never refuses what it was
    offered for."""
    from dsql_migrator.ui.ai_chat_drawer import ends_in_open_fence

    blocker = adoption_blocker(object_name, deterministic)
    if blocker is not None:
        return DdlAdoption(None, blocker)
    if ends_in_open_fence(markdown):
        # Cut inside its last block: that block is the DDL it meant, and it is incomplete. A
        # complete one before it is often the current DDL, shown first for comparison.
        return DdlAdoption(
            None,
            "This reply was cut inside its last code block, so the DDL it ends with is "
            f"incomplete: ask for {object_name}'s DDL again.",
        )
    found = _reply_object_ddl(
        markdown, object_name, object_create_kind(deterministic, object_name)
    )
    if found is None:
        return DdlAdoption(None, f"No SQL block in this reply creates {object_name}.")
    own, others = found
    # Applied under its new name, a colliding index is matched under it too.
    own = rename_index_statements(own, index_renames or {})
    for statement in own:
        verdict = validate_suggested_sql(sql_without_comments(statement))
        if not verdict.is_safe:
            return DdlAdoption(None, f"Can't adopt this SQL: {verdict.reason}")
    # The current target DDL as the apply paths run it: the edit under its renamed index
    # names, or the generated script when the edit holds no statement.
    current = deterministic
    if stored is not None and edited_statements(stored):
        current = rename_index_script(stored, index_renames or {})
    script, kept = merge_object_ddl(current, own, object_name)
    notice = f"Set as {object_name}'s target DDL"
    if kept:
        notice += f", keeping {_listing(kept)} from its current DDL"
    notice += " — review it and Apply."
    if others:
        notice += f" Not taken from the reply: {_listing(others)}."
    return DdlAdoption(script, notice)


def _note_scope_key(note: ConversionWarning) -> str:
    """A stable, short scope suffix identifying ONE conversion note on an object.

    The note kind, its column and a digest of its text (like Evaluation keys a finding by
    rule), so a per-note AI chat gets its own scope -- clicking a different warning re-seeds
    with that warning instead of re-focusing the first one's conversation. The digest tells
    apart two notes on one column (a dropped collation and a SET mapped to text) and a
    view's notes, which have no column.
    """
    import hashlib

    kind = getattr(getattr(note, "kind", None), "value", "") or "note"
    column = (getattr(note, "column_name", "") or "").strip()
    digest = hashlib.sha256((getattr(note, "message", "") or "").encode("utf-8")).hexdigest()[:10]
    return f"{kind}:{column}:{digest}" if column else f"{kind}:{digest}"


def _note_subtitle(object_name: str, note: ConversionWarning) -> str:
    """Panel subtitle for a per-note chat: object + the column (or note kind)."""
    column = (getattr(note, "column_name", "") or "").strip()
    if column:
        return f"{object_name} · {column}"
    kind = getattr(getattr(note, "kind", None), "value", "") or ""
    return f"{object_name} · {kind}" if kind else object_name


def _conversion_note_question(object_name: str, note: ConversionWarning) -> str:
    """Phrase a guidance request about ONE specific conversion note on an object.

    Embeds the note's actual message (and column) so the AI answers about THIS issue
    -- not the generic "walk me through converting this table" question.
    """
    message = (getattr(note, "message", "") or "").strip()
    column = (getattr(note, "column_name", "") or "").strip()
    where = f" on column {column}" if column else ""
    detail = f' The conversion flagged{where}: "{message}".' if message else where
    return (
        f"On {object_name}, migrating to Amazon Aurora DSQL,{detail} "
        "What does this mean, and exactly what should I do about it?"
    )


def _render_conversion_note_ai_icon(
    ui: object,
    on_ai_chat: Optional[Callable[..., None]],
    object_name: str,
    source_ddl: str,
    deterministic_ddl: str,
    note: Optional[ConversionWarning] = None,
) -> None:
    """Compact AI-guidance ICON next to a conversion note (mirrors Evaluation).

    Replaces the old labeled "AI guidance" toolbar button: one click opens the AI DBA
    panel scoped to converting THIS object. ``click.stop`` keeps the click from toggling
    an enclosing expansion. When AI is off (no ``on_ai_chat``) the icon is shown
    disabled with a hint so the affordance stays discoverable.
    """
    if on_ai_chat is not None and object_name:
        btn = ui.button(icon="auto_awesome")  # type: ignore[attr-defined]
        btn.props(
            "flat round dense size=sm color=indigo-6 "
            'aria-label="Ask AI DBA about this conversion"'
        )
        btn.on(  # type: ignore[attr-defined]
            "click.stop",
            # Pass THIS note so the chat is seeded with its specific issue, not the
            # generic "walk me through converting the table" question.
            lambda _e=None, _n=note: on_ai_chat(
                object_name, source_ddl, deterministic_ddl, _n
            ),
        )
        btn.tooltip(  # type: ignore[attr-defined]
            "Ask AI DBA about this issue" if note is not None
            else "Ask AI DBA about this conversion"
        )
    else:
        disabled = ui.button(icon="auto_awesome")  # type: ignore[attr-defined]
        disabled.props(
            "flat round dense size=sm color=grey-5 "
            'aria-label="Ask AI DBA about this conversion"'
        )
        disabled.disable()  # type: ignore[attr-defined]
        disabled.tooltip(  # type: ignore[attr-defined]
            "Enable AI Assist on the Connect screen to get conversion guidance."
        )


def _render_conversion_warnings(
    ui: object,
    warnings: Sequence[ConversionWarning],
    *,
    on_ai_chat: Optional[Callable[..., None]] = None,
    object_name: str = "",
    source_ddl: str = "",
    deterministic_ddl: str = "",
    ai_withheld: bool = False,
) -> None:
    """Render conversion notes as wrapping lists, split by kind.

    Two separate sections, because they are different claims:

    * **Conversion warnings** -- something could not be carried over or changed
      meaning (a dropped CHECK constraint, a dropped collation, an unmapped type). Keeps
      the severity (Review needed / Unsupported): the operator has to decide
      what to do.
    * **Recommendations** -- the conversion is complete and correct; this is advice
      for running well on DSQL (e.g. a kept AUTO_INCREMENT key works, but a
      UUID/random or cached-identity key spreads inserts). On a calm info-blue
      surface and tagged "Recommended", with no warning icon, so advice is
      not mistaken for a defect. Severity calibration per the design system: things
      that need no action are info, not warning.

    Each row is full-width: class and column, then the message in a flexible cell that wraps, so
    long messages are never cut off on the right (unlike fixed table columns).
    """
    losses, recommendations = split_conversion_notes(warnings)

    def _rows(notes, *, advisory=False) -> None:
        with ui.column().classes("w-full gap-2"):  # type: ignore[attr-defined]
            for note in notes:
                # Same card treatment the Evaluation findings use: a tinted surface with a
                # matching *-200 border, tone chosen by what the note IS. A bare ``border``
                # renders Tailwind's default near-black, which read as an outlined table
                # cell rather than as one of this app's notice cards -- and put a harder
                # line around a recommendation than Evaluation puts around an UNSUPPORTED
                # finding. Advisory notes take the calm sky tone they already use there.
                surface = (
                    "border-sky-200 bg-sky-50"
                    if advisory
                    else "border-gray-200 bg-gray-50"
                )
                with ui.row().classes(  # type: ignore[attr-defined]
                    "items-start gap-2 w-full no-wrap rounded-md border p-3 " + surface
                ):
                    render_classification(
                        ui, "RECOMMENDED" if advisory else note.classification.value
                    )
                    if note.column_name:
                        render_tag(ui, note.column_name)
                    ui.label(note.message).classes(  # type: ignore[attr-defined]
                        "text-sm flex-1 min-w-0 whitespace-normal break-words"
                    )
                    # Per-note AI-guidance icon on the right (mirrors Evaluation's
                    # per-finding icon) -- one click asks AI DBA about THIS note's issue.
                    # None at all when AI help is withheld: a disabled one reads as "AI
                    # is off" and sends the operator to Connect for nothing.
                    if not ai_withheld:
                        _render_conversion_note_ai_icon(
                            ui, on_ai_chat, object_name, source_ddl, deterministic_ddl,
                            note=note,
                        )

    if losses:
        ui.label("Conversion warnings").classes("text-sm font-semibold")  # type: ignore[attr-defined]
        _rows(losses)
    if recommendations:
        # The "these are optional, not problems" explanation lives in a tooltip on a
        # help glyph rather than as a standing line of text: the "Recommended" tags and
        # the section title already carry the message, so a permanent paragraph
        # restating it is noise on a screen that repeats this block per object.
        with ui.row().classes(  # type: ignore[attr-defined]
            "items-center gap-1 no-wrap" + (" mt-2" if losses else "")
        ):
            ui.label("Recommendations").classes("text-sm font-semibold")  # type: ignore[attr-defined]
            ui.icon("help_outline").classes(  # type: ignore[attr-defined]
                "text-gray-400 text-sm cursor-help"
            ).tooltip(
                "The conversion is complete — these are optional tuning suggestions "
                "for Aurora DSQL, not problems to fix."
            )
        _rows(recommendations, advisory=True)


def _render_copy_ddl_button(ui: object, text, *, label: str) -> None:
    """Render a small copy-to-clipboard icon button for a DDL block.

    ``label`` names what is copied (e.g. "Source DDL") so the confirmation toast
    and the button tooltip are specific. Mirrors the copy pattern used elsewhere
    (``ui.clipboard.write`` + a positive toast, with a graceful fallback when the
    browser clipboard is unavailable, e.g. non-HTTPS or denied permission).

    ``text`` may be a string OR a zero-arg callable read at click time. The editor
    header passes a callable: its DDL changes as the user types, and capturing the
    string at build time copied the pre-edit version while "Apply to target" sent the
    edited one -- copy and apply disagreeing on the same button row.
    """

    def _copy() -> None:
        value = text() if callable(text) else text
        try:
            ui.clipboard.write(value)  # type: ignore[attr-defined]
            ui.notify(f"{label} copied.", type="positive", position="top")  # type: ignore[attr-defined]
        except Exception:  # noqa: BLE001 - clipboard may be unavailable
            ui.notify(  # type: ignore[attr-defined]
                f"Select and copy the {label.lower()} from the block above.",
                type="info", position="top",
            )

    btn = ui.button(on_click=_copy).props(  # type: ignore[attr-defined]
        "flat dense round size=sm icon=content_copy color=grey-7 "
        + aria_label(f"Copy {label}")
    )
    btn.tooltip(f"Copy {label}")  # type: ignore[attr-defined]


# CodeMirror renders its own DOM, so its height cannot be set from the wrapper: a
# ``max-height`` there left ``.cm-editor`` at its default 256px and the taller pane was cut
# off mid-statement with no scrollbar. These rules target the editor and its scroller
# directly. Injected once per page (``ui.add_css`` de-duplicates by content).
_DDL_PANE_CSS = """
.ddl-pane .cm-editor { height: 100%; }
.ddl-pane .cm-scroller { max-height: 26rem; min-height: 8rem; overflow: auto; }
/* The WRAPPER needs the height too. Sizing only the scroller left the outer element at
   its 256px default, so a 540px scroller overflowed it and the dialog showed a tall blank
   band under a clipped editor -- the same trap as the pane, one element further out. */
/* Grows WITH the DDL up to a cap, instead of a fixed box: 29 lines is the longest real DDL
   measured and ~44rem holds it, while a 4-line object gets a small dialog rather than the
   same tall one. ``height: auto`` on the wrapper is what allows that -- CodeMirror falls
   back to a fixed 256px otherwise, which pinned a 29-line DDL to the same height as a
   4-line one. ``max-height`` (not ``height``) is then what keeps a huge DDL from running
   off the screen, and the vh term keeps a short window usable. */
.ddl-expanded { height: auto; max-height: min(44rem, 74vh); }
.ddl-expanded .cm-editor { height: auto; max-height: min(44rem, 74vh); }
.ddl-expanded .cm-scroller { max-height: min(44rem, 74vh); min-height: 6rem; overflow: auto; }
/* The deferred-foreign-key pane is COMPACT: two lines, then it scrolls. It used ``ddl-pane``,
   whose ``min-height: 8rem`` gave a two-statement ALTER list the same tall box as a 30-line
   CREATE TABLE -- so the section that Schema Apply does not even run dominated the panel.
   ``height: auto`` on the wrapper and the editor (CodeMirror otherwise falls back to a fixed
   256px and ignores the scroller bound -- the trap the panes above document), with min == max
   so the box is the same height whether there is one constraint or twenty. Deliberately a
   hair over two lines: the clipped third line is the signal that there is more to scroll. */
.ddl-fk-pane { height: auto; }
.ddl-fk-pane .cm-editor { height: auto; }
.ddl-fk-pane .cm-scroller { max-height: 3.25rem; min-height: 3.25rem; overflow: auto; }
"""


def _render_ddl_pane(
    ui: object,
    ddl: str,
    *,
    language: str,
    divider: bool,
) -> None:
    """Render one side of the DDL comparison in a real code editor.

    ``language`` is a CodeMirror language name (``"MySQL"`` / ``"PostgreSQL"``), so each
    side is highlighted in ITS OWN dialect -- backtick identifiers and MySQL types on the
    left, double-quoted identifiers and PostgreSQL types on the right.
    """
    classes = "w-1/2 min-w-0"
    if divider:
        classes += " border-r border-slate-200"
    with ui.element("div").classes(classes):  # type: ignore[attr-defined]
        # line_wrapping=False: one logical line stays one line and the editor scrolls
        # horizontally, the way a Markdown fence and every editor behave. The hand-rolled
        # view this replaces wrapped with ``break-all``, which split mid-token (an ENUM list
        # came out as ``'cancel`` / ``led')``) and turned one line into several rows.
        # ``disable``, NOT ``readonly``: NiceGUI's CodeMirror has no readonly prop, and
        # passing one is silently ignored -- the pane stayed editable, so a user could type
        # into this read-only comparison and see their change vanish on the next re-render
        # while "Apply to target" still sent the unedited DDL. ``disable`` reconfigures
        # CodeMirror's ``editable`` compartment, which actually blocks input (verified:
        # contenteditable=false and typing does nothing). Editing has its own mode, entered
        # with the Edit button, whose editor writes to the per-object buffer.
        #
        # The height has to land on CodeMirror's own scroller, not on the wrapper: a
        # ``max-height`` on the outer element left ``.cm-editor`` at its default 256px, so
        # the taller side was silently cut off mid-statement with no scrollbar to reveal it.
        # ``h-full`` makes both panes share the row's height so neither shows dead space,
        # and the min/max keep a one-line object readable without letting a large table run
        # off the page.
        ui.codemirror(  # type: ignore[attr-defined]
            ddl,
            language=language,
            theme=CODE_THEME,
            line_wrapping=False,
        ).classes("w-full h-full ddl-pane").props("disable")


def _render_expand_ddl_button(
    ui: object, ddl: str, *, title: str, language: str
) -> None:
    """Render an expand icon that opens the DDL full-screen in a maximized dialog.

    The comparison is a split view, so each pane gets half the window: measured against a
    real source, 14 of 18 tables had a line too long for that width and 4 exceeded the
    pane's height. Both scroll, but reading a 144-character CHECK constraint through a
    half-width porthole is the kind of friction that makes an operator copy the DDL out to
    an editor instead of reviewing it here.

    Full-screen because the pane's limit is WIDTH first: simply making the pane taller
    would address the smaller half of the problem. Opt-in, so the default screen keeps its
    two-pane comparison and nothing moves for the objects that already fit.
    """

    def _open() -> None:
        # Sized to the CONTENT, not to the screen. Measured across a real source, the widest
        # DDL line is 144 characters and the longest is 29 lines -- roughly 1060 x 800px at
        # this font -- so a maximized dialog covered a 1440x900 display to show a panel with
        # room to spare. The caps stay in viewport units so a small window still gets a
        # usable dialog, and the surrounding page remains visible as context.
        with ui.dialog() as dialog, ui.card().classes("gap-2").style(  # type: ignore[attr-defined]
            "width: min(1100px, 92vw); max-width: 92vw"
        ):
            with ui.row().classes("items-center gap-2 w-full no-wrap"):  # type: ignore[attr-defined]
                ui.label(title).classes("text-sm font-semibold")  # type: ignore[attr-defined]
                ui.space()  # type: ignore[attr-defined]
                _render_copy_ddl_button(ui, ddl, label=title)
                ui.button(on_click=dialog.close).props(  # type: ignore[attr-defined]
                    "flat dense round size=sm icon=close color=grey-7 aria-label=Close"
                ).tooltip("Close")
            # ``ddl-expanded`` (not ``ddl-pane``) so this editor fills the dialog instead
            # of inheriting the pane's 26rem cap -- the cap is the very thing being escaped.
            ui.codemirror(  # type: ignore[attr-defined]
                ddl,
                language=language,
                theme=CODE_THEME,
                line_wrapping=False,
            ).classes("w-full ddl-expanded").props("disable")
        dialog.open()

    btn = ui.button(on_click=_open).props(  # type: ignore[attr-defined]
        "flat dense round size=sm icon=open_in_full color=grey-7 "
        + aria_label(f"Expand {title}")
    )
    btn.tooltip(f"Expand {title}")  # type: ignore[attr-defined]


def _render_ddl_header(
    ui: object,
    *,
    icon: str,
    title: str,
    copy_ddl,  # str | Callable[[], str]: a callable is read at click time
    copy_label: str,
    width: str = "w-1/2",
    divider: bool = False,
    expand_language: Optional[str] = None,
    trailing: Optional[Callable[[], None]] = None,
) -> None:
    """Render one header band naming a DDL pane, with its copy button.

    Shared by the read-only comparison and the editor, so the editor is never an unlabeled
    box: on entering Edit the two headers used to disappear, leaving a bare code area with
    no indication that it is the TARGET being changed -- which matters because the source is
    read-only by design and editing the wrong side is a plausible misread.

    ``trailing`` renders extra content after the copy button (the editor uses it for its
    "Editing" state, keeping it on the same band as the title it qualifies).
    """
    classes = f"{width} items-center gap-2 px-3 py-1.5 no-wrap"
    if divider:
        classes += " border-r border-slate-200"
    with ui.row().classes(classes):  # type: ignore[attr-defined]
        ui.icon(icon, color="blue-grey-5").classes("text-sm")  # type: ignore[attr-defined]
        ui.label(title).classes(CODE_HEADER_LABEL_CLASSES)  # type: ignore[attr-defined]
        ui.space()  # type: ignore[attr-defined]
        _render_copy_ddl_button(ui, copy_ddl, label=copy_label)
        if expand_language is not None:
            _render_expand_ddl_button(
                ui, copy_ddl, title=title, language=expand_language
            )
        if trailing is not None:
            trailing()


def _render_ddl_diff(
    ui: object,
    source_ddl: str,
    target_ddl: str,
    *,
    source_type: SourceType = SourceType.MYSQL,
) -> None:
    """Render the Source vs Target DDL side by side, each in a code editor.

    Uses NiceGUI's bundled CodeMirror rather than a hand-built diff table. That table
    aligned the two sides line-for-line via ``difflib``, which reads well until a line is
    long: it wrapped with ``break-all`` and split mid-token, and every attempt to stop
    wrapping traded one defect for another -- a fixed-width cell let unwrapped text print
    on top of the other column, and a content-sized cell made the divider zig-zag because
    each row sized independently. An editor solves all of that as a matter of course, and
    brings what the table never had: real SQL syntax highlighting per dialect, line numbers,
    code folding, and text selection that copies clean lines.

    What is given up is the line-for-line alignment: each pane starts at line 1, so a
    changed line is no longer physically beside its counterpart. The panes are short DDL for
    ONE object, and the conversion notes below already name what changed (post-load foreign
    keys, async indexes, remapped types), so the pairing that mattered is stated in words
    rather than inferred from row positions.
    """
    ui.add_css(_DDL_PANE_CSS)  # type: ignore[attr-defined]
    # The source pane is highlighted in ITS OWN dialect: "PostgreSQL"/"MySQL" is both the
    # visible engine label and the CodeMirror language id (the target/DSQL pane below uses
    # the "PostgreSQL" id the same way), so a PostgreSQL source reads as PostgreSQL rather
    # than being mislabeled and mis-highlighted as MySQL.
    source_engine = "PostgreSQL" if source_type is SourceType.POSTGRES else "MySQL"
    # An AWS-Console code surface: a white, bordered panel with a quiet header bar naming
    # each side, then the two editors.
    with ui.column().classes(f"w-full gap-0 {CODE_SURFACE_CLASSES}"):  # type: ignore[attr-defined]
        with ui.row().classes(  # type: ignore[attr-defined]
            f"w-full gap-0 no-wrap {CODE_HEADER_CLASSES}"
        ):
            _render_ddl_header(
                ui,
                icon="storage",
                title=f"Source — {source_engine}",
                copy_ddl=source_ddl,
                copy_label="Source DDL",
                divider=True,
                expand_language=source_engine,
            )
            _render_ddl_header(
                ui,
                icon="cloud_queue",
                title="Target — Aurora DSQL",
                copy_ddl=target_ddl,
                copy_label="Target DDL",
                expand_language="PostgreSQL",
            )
        with ui.row().classes("w-full gap-0 no-wrap items-stretch"):  # type: ignore[attr-defined]
            _render_ddl_pane(ui, source_ddl, language=source_engine, divider=True)
            _render_ddl_pane(ui, target_ddl, language="PostgreSQL", divider=False)


def _render_fk_section(ui: object, fk_ddl: str) -> None:
    """Render the deferred foreign keys as a labeled, read-only section.

    The generated target script's foreign keys are post-load ``ALTER TABLE ...
    ADD CONSTRAINT`` statements that Schema Apply does NOT run (the concurrent,
    cross-table bulk load has no parent-before-child ordering); they are
    (re)created AFTER Full Load (at cut over for a CDC migration). Presenting them
    in their own read-only "applied after Full Load" section -- rather than
    intermixed in the editable box -- signals "this runs later, separately," which
    is why the target has no foreign keys immediately after Apply. A no-op when
    there are no foreign keys (e.g. FK preservation is off, or the table has none).
    """
    if not fk_ddl.strip():
        return
    render_notice(
        ui,
        tone="info",
        header="Foreign keys — applied by a separate action, not at Schema Apply",
        body=(
            "These ALTER TABLE … ADD CONSTRAINT statements are applied when YOU click "
            "\"Apply foreign keys\" — on Data Migration after the load finishes, or at cut "
            "over for a CDC migration. They are shown read-only here and are NOT part of "
            "this object's Schema Apply."
        ),
    )
    ui.add_css(_DDL_PANE_CSS)  # type: ignore[attr-defined]
    with ui.element("div").classes("w-full min-w-0"):  # type: ignore[attr-defined]
        # Expand sits WITH the compact pane, not instead of it: two lines is enough to see
        # what the section is, and the full list is one click away. (Unlike the editable
        # target, offering it here cannot invite edits into a discarded copy -- both this
        # pane and the dialog are read-only.)
        with ui.row().classes("items-center gap-1 w-full no-wrap"):  # type: ignore[attr-defined]
            ui.space()  # type: ignore[attr-defined]
            _render_expand_ddl_button(
                ui, fk_ddl, title="Foreign keys", language="PostgreSQL"
            )
        # ``disable`` (not ``readonly``) blocks input on NiceGUI's CodeMirror -- the
        # same read-only treatment as the source/target comparison panes. ``ddl-fk-pane``
        # (not ``ddl-pane``) keeps it two lines tall instead of inheriting the 8rem floor.
        ui.codemirror(  # type: ignore[attr-defined]
            fk_ddl,
            language="PostgreSQL",
            theme=CODE_THEME,
            line_wrapping=False,
        ).classes("w-full ddl-fk-pane").props("disable")


def _render_editable_target(
    ui: object,
    preview: DdlPreview,
    conv_state: SchemaConversionState,
    on_apply_object: Optional[Callable[[str], object]] = None,
    extra_actions: Optional[Callable[[], None]] = None,
    read_only_caption: Optional[str] = None,
    source_type: SourceType = SourceType.MYSQL,
    index_renames: "Optional[Mapping[str, str]]" = None,
    is_user_edit: "Optional[Callable[[Optional[str]], bool]]" = None,
    on_reset: "Optional[Callable[[], Optional[Awaitable[None]]]]" = None,
    on_edited: "Optional[Callable[[], bool]]" = None,
) -> None:
    """Render the source/target DDL diff with an inline Edit toggle.

    ``index_renames`` (the conversion's renames for this object): a stored edit that still
    names a colliding index by its source name is shown and copied renamed, exactly as
    Schema Apply and Full Load apply it -- the stored text itself is left as typed.

    The read-only view is a side-by-side, change-highlighted diff of the source
    DDL against the effective target DDL (the generated DDL, or the user's edit
    if any), so the user sees what the conversion changed before applying. The
    read-only/editor switch re-renders only a small local container (not the
    whole page), so toggling Edit/Done/Reset keeps the current expansion and page
    state intact. Edits are stored per object on :class:`SchemaConversionState`
    so apply uses exactly what the user approved. 'Apply to target' applies this
    single object's DDL; 'Reset to generated' discards the edit and re-renders
    inline -- or through ``on_reset``, for a table: its key choice, and the tables that
    reference the key, can change with it. ``is_user_edit`` tells the user's own edit from
    a script the primary-key picker stored (default: every stored script is one).
    ``on_edited``, called when the editor closes, returns whether it drew the screen again.
    """
    editor_box = ui.column().classes("w-full gap-2")  # type: ignore[attr-defined]

    def _as_applied(edited: Optional[str]) -> Optional[str]:
        if edited is None or not index_renames:
            return edited
        return rename_index_script(edited, index_renames)

    async def apply_click(button: object = None) -> None:
        if on_apply_object is None:
            return
        # Show the apply is running: disable the button and swap in a spinner +
        # "Applying…" label so a slow target round-trip (or a confirm dialog) never
        # looks like a dead click. Best-effort — a torn-down button must not raise.
        if button is not None:
            try:
                button.props("disable")  # type: ignore[attr-defined]
                button.set_text("Applying…")  # type: ignore[attr-defined]
            except Exception:  # noqa: BLE001 - button slot already gone
                logger.debug("Apply button busy-state skipped: slot already rebuilt")
        try:
            await on_apply_object(preview.object_name)
        finally:
            if button is not None:
                try:
                    button.props(remove="disable")  # type: ignore[attr-defined]
                    button.set_text("Apply to target")  # type: ignore[attr-defined]
                except Exception:  # noqa: BLE001 - button slot already gone
                    logger.debug("Apply button reset skipped: slot already rebuilt")
        # The apply handler may have already rebuilt this editor via a full
        # refresh (which deletes this slot), so re-render best-effort: a
        # torn-down editor_box must not raise "parent slot deleted".
        if getattr(editor_box, "is_deleted", False) is True:
            return
        try:
            close_editor()
        except Exception:  # noqa: BLE001 - editor already rebuilt by the refresh
            logger.debug("Inline editor re-render skipped: slot already rebuilt")

    def reset_click() -> "Optional[Awaitable[None]]":
        if on_reset is not None:
            return on_reset()
        conv_state.clear_edited_target_ddl(preview.object_name)
        render(editing=False)
        return None

    def close_editor() -> None:
        if on_edited is None or not on_edited():
            render(editing=False)

    drawn = False

    def render(*, editing: bool) -> None:
        nonlocal drawn
        if drawn:  # NiceGUI's clear() scans every binding of the process, empty box or not
            editor_box.clear()  # type: ignore[attr-defined]
        drawn = True
        stored = conv_state.get_edited_target_ddl(preview.object_name)
        edited = _as_applied(stored)
        current = edited if edited is not None else preview.target_ddl
        user_edited = is_user_edit(stored) if is_user_edit is not None else stored is not None
        # Present the deferred foreign keys in their OWN read-only section (see
        # _render_fk_section) instead of intermixed in the editable box, so a user
        # does not read the FK ALTERs as something Schema Apply will run. The editor
        # and diff show only the CREATE statements; the FK section is shown below.
        # The stored edited DDL is kept WHOLE by recombining on edit
        # (join_target_ddl_fk_sections), so the apply path and the post-load FK pass
        # are unaffected -- this is a presentation split only.
        create_ddl, fk_ddl = split_target_ddl_fk_sections(current)
        applied = conv_state.get_apply_result(preview.object_name)
        with editor_box:  # type: ignore[attr-defined]
            if not editing:
                # Read-only view: side-by-side change-highlighted diff with an
                # Edit toggle. The caption is shown only here; in editing mode
                # the "Editing" state suffices.
                if read_only_caption:
                    ui.label(read_only_caption).classes(  # type: ignore[attr-defined]
                        "text-xs text-gray-500"
                    )
                _render_ddl_diff(
                    ui, preview.source_ddl, create_ddl, source_type=source_type
                )
                _render_fk_section(ui, fk_ddl)
                ui.separator().classes("mt-1")  # type: ignore[attr-defined]
                with ui.row().classes("items-center gap-2 w-full no-wrap"):  # type: ignore[attr-defined]
                    ui.button(  # type: ignore[attr-defined]
                        "Edit", on_click=lambda: render(editing=True)
                    ).props("outline dense no-caps color=primary icon=edit")
                    if user_edited:
                        ui.button(  # type: ignore[attr-defined]
                            "Reset to generated", on_click=reset_click
                        ).props("flat dense no-caps color=grey-7 icon=restart_alt")
                    if extra_actions is not None:
                        ui.space()  # type: ignore[attr-defined]
                        extra_actions()
                    ui.space()  # type: ignore[attr-defined]
                    if user_edited:
                        # Be aware: what is applied is not what the tool generated.
                        render_state(ui, "Edited", tone="warning")
                    if on_apply_object is not None:
                        _apply_btn = ui.button(  # type: ignore[attr-defined]
                            "Apply to target"
                        ).props("unelevated dense no-caps color=primary icon=cloud_upload")
                        _apply_btn.on_click(lambda _e=None, b=_apply_btn: apply_click(b))
            else:
                # Editing view (CodeMirror). Edits update the per-object buffer.
                # The editor holds only the CREATE statements; the deferred FK block
                # (shown read-only below) is recombined back in on every keystroke so
                # the STORED target DDL stays whole and the post-load FK pass still
                # gets its ADD CONSTRAINTs.
                def on_edit(event: object) -> None:
                    conv_state.set_edited_target_ddl(
                        preview.object_name,
                        join_target_ddl_fk_sections(
                            getattr(event, "value", "") or "", fk_ddl
                        ),
                    )

                # SAME header band as the read-only comparison, so the editor is never an
                # unlabeled box. Entering Edit used to drop both headers, leaving a bare code
                # area with nothing saying it is the TARGET being changed -- and since the
                # source pane is read-only by design, mistaking one for the other is a
                # plausible misread. Only the target header shows here (full width): the
                # source is not on screen to be confused with, and repeating it would imply
                # it is editable too.
                ui.add_css(_DDL_PANE_CSS)  # type: ignore[attr-defined]
                with ui.column().classes(  # type: ignore[attr-defined]
                    f"w-full gap-0 {CODE_SURFACE_CLASSES}"
                ):
                    with ui.row().classes(  # type: ignore[attr-defined]
                        f"w-full gap-0 no-wrap {CODE_HEADER_CLASSES}"
                    ):
                        _render_ddl_header(
                            ui,
                            icon="cloud_queue",
                            title="Target — Aurora DSQL",
                            # A callable, read at click time, so Copy reflects the user's
                            # typing. on_edit writes each keystroke to the buffer; copying
                            # ``current`` (the string at build time) handed back the pre-edit
                            # DDL while Apply sent the edited one.
                            copy_ddl=lambda: (
                                _as_applied(conv_state.get_edited_target_ddl(preview.object_name))
                                or preview.target_ddl
                            ),
                            copy_label="Target DDL",
                            width="w-full",
                            # No expand here: the dialog is read-only, and offering it
                            # beside a live editor would invite edits into a copy that is
                            # discarded on close. In Edit the pane is already full width.
                            trailing=lambda: render_state(ui, "Editing", tone="active"),
                        )
                    ui.codemirror(  # type: ignore[attr-defined]
                        create_ddl,
                        language="PostgreSQL",
                        theme=CODE_THEME,
                        line_wrapping=False,
                        on_change=on_edit,
                    ).classes("w-full ddl-pane")
                _render_fk_section(ui, fk_ddl)
                with ui.row().classes("items-center gap-2 w-full no-wrap"):  # type: ignore[attr-defined]
                    ui.button(  # type: ignore[attr-defined]
                        "Done", on_click=close_editor
                    ).props("outline dense no-caps color=primary icon=check")
                    ui.button(  # type: ignore[attr-defined]
                        "Reset to generated", on_click=reset_click
                    ).props("flat dense no-caps color=grey-7 icon=restart_alt")
                    if extra_actions is not None:
                        ui.space()  # type: ignore[attr-defined]
                        extra_actions()
                    ui.space()  # type: ignore[attr-defined]
                    if on_apply_object is not None:
                        _apply_btn_edit = ui.button(  # type: ignore[attr-defined]
                            "Apply to target"
                        ).props("unelevated dense no-caps color=primary icon=cloud_upload")
                        _apply_btn_edit.on_click(
                            lambda _e=None, b=_apply_btn_edit: apply_click(b)
                        )
                    if extra_actions is not None:
                        extra_actions()

            # Inline apply result (set by the inline per-object Apply), so
            # the user sees the outcome without the page being rebuilt.
            if applied is not None:
                edit_skipped = user_edited and applied.status is ObjectApplyStatus.SKIPPED
                with ui.row().classes("items-center gap-2"):  # type: ignore[attr-defined]
                    render_state(
                        ui, _last_apply(applied).capitalize(),
                        tone="warning" if edit_skipped else APPLY_STATUS_SHOWN[applied.status][1],
                    )
                    if applied.detail:
                        ui.label(applied.detail).classes(  # type: ignore[attr-defined]
                            "text-xs text-gray-600"
                        )

    # Always open in read-only mode; a prior edit is shown (marked "Edited")
    # and the user clicks Edit to modify it again.
    render(editing=False)


def _render_generate_suggestion(
    ui: object,
    *,
    object_name: str,
    source_ddl: str,
    deterministic: str,
    on_ai_chat: Optional[Callable[..., None]] = None,
) -> None:
    """Render the per-object AI-guidance icon for a not-auto-converted object.

    Matches the Evaluation screen's AI button (flat, indigo ``auto_awesome``) and
    opens the SAME right chat drawer, scoped to converting THIS object, so the
    AI-assistance experience is identical across the app. The chat is advisory:
    Schema Apply does not create such an object, so it offers no "Use as target DDL"
    and says to create the object on the target by hand. When AI is off (no opener
    wired) the icon is shown disabled with a hint, so it stays discoverable.
    """
    if on_ai_chat is None:
        disabled = ui.button(icon="auto_awesome")  # type: ignore[attr-defined]
        disabled.props(
            "flat round dense size=sm color=grey-5 "
            'aria-label="Ask AI DBA about converting this object"'
        )
        disabled.disable()
        disabled.tooltip(  # type: ignore[attr-defined]
            "Enable AI-assisted conversion on the Connect screen (toggle it on, "
            "set the Bedrock model, and re-test the connection), then reopen this "
            "step to chat about converting this object."
        )
        return

    ui.button(  # type: ignore[attr-defined]
        icon="auto_awesome",
        on_click=lambda: on_ai_chat(object_name, source_ddl, deterministic),
    ).props(
        "flat round dense size=sm color=indigo-6 "
        'aria-label="Ask AI DBA about converting this object"'
    ).tooltip(
        "Ask AI DBA about converting this object"
    )


def _render_apply_controls(
    ui: object,
    conv_state: SchemaConversionState,
    refresh: Callable[[], None],
    *,
    on_apply_all: Optional[Callable[[], object]] = None,
    table_count: int = 0,
    in_progress: bool = False,
    generated: bool = True,
) -> None:
    """Render the apply-mode choice and the apply action (with REPLACE confirm).

    The apply action lives here, next to the setting it depends on (the
    SKIP/REPLACE mode), so the user configures and triggers the apply in one
    place instead of hunting for the step's Run button. ``on_apply_all`` runs the
    same selected-scope apply as Run (only the objects generated/selected above,
    each with its edit if it has one -- a DDL adopted from AI DBA with "Use as
    target DDL" is an edit, inside that count); in REPLACE mode it opens an
    action-time confirmation dialog (so confirmation happens at the moment of
    applying, not via a sticky checkbox). ``table_count`` shows how many objects are in that
    apply scope; ``in_progress`` disables the button while an apply job is running.
    ``generated`` is whether "Generate DDL for selected" has been run: this card
    applies the GENERATED, reviewed DDL, so before generation the action is disabled
    with a hint (clicking it would otherwise apply an un-reviewed scope, and after
    Start over -- which clears the generated scope -- it must not stay live).
    """
    # Title names the OBJECT of the action ("generated DDL"), not just the action, so
    # this card reads as the bulk action ON the list above rather than a separate
    # feature. It also stops colliding with the per-object "Apply to target" button
    # label -- the same three words for two different scopes, one card apart, is what
    # made the bulk action feel unrelated to the DDL it applies.
    ui.label("Apply generated DDL to target").classes(  # type: ignore[attr-defined]
        "text-lg font-semibold"
    )
    # Restate the scope with its COUNT. The count is the concrete tie back to the list:
    # it moves with the user's selection, so the two sections visibly describe the same
    # set -- which is what the old "...in the Generated DDL list above" pointer was
    # trying (and failing) to do with words alone. Before generation there IS no scope,
    # so say that instead of showing a misleading count of the merely-ticked objects.
    noun = "object" if table_count == 1 else "objects"
    if not generated:
        ui.label(  # type: ignore[attr-defined]
            "Generate the DDL first — click \"Generate DDL for selected\" above. "
            "This applies the generated, reviewed DDL, so it stays disabled "
            "until you generate."
        ).classes("text-sm text-gray-500")
    else:
        ui.label(  # type: ignore[attr-defined]
            f"Applies the {table_count} {noun} from the Generated DDL list above, with "
            "your edits (including DDL adopted from AI DBA with \"Use as target DDL\") "
            "— not the whole schema. Choose how to handle objects that already exist "
            "on the target, then apply."
        ).classes("text-sm text-gray-500")

    def on_mode_change(event: object) -> None:
        value = getattr(event, "value", None)
        conv_state.apply_mode = (
            ApplyMode.REPLACE if value == ApplyMode.REPLACE.value
            else ApplyMode.SKIP_IF_EXISTS
        )
        if conv_state.apply_mode is not ApplyMode.REPLACE:
            conv_state.replace_confirmed = False
        refresh()

    ui.select(  # type: ignore[attr-defined]
        {
            ApplyMode.SKIP_IF_EXISTS.value: "Skip if the object already exists",
            ApplyMode.REPLACE.value: "Replace existing objects (destructive)",
        },
        value=conv_state.apply_mode.value,
        label="When an object already exists on the target",
        on_change=on_mode_change,
    ).classes("w-full max-w-md")

    if conv_state.apply_mode is ApplyMode.REPLACE:
        render_notice(
            ui,
            tone="error",
            header="Replace is destructive",
            body=(
                "When you apply, you'll confirm which existing target objects will "
                "be dropped and recreated."
            ),
        )

    if on_apply_all is not None:
        with ui.row().classes("items-center gap-3 w-full"):  # type: ignore[attr-defined]
            # While applying, keep the button LABEL visible (disabled "Applying…")
            # instead of Quasar's ``loading`` prop, which replaces the label with a
            # bare spinner (an empty-looking spinning button). The dedicated
            # progress panel below already shows the spinner and "(N of M)" count.
            # Say WHAT is being applied, not just "all": "Apply all 7 generated
            # objects" is unambiguous about scope, where a bare "Apply all to target
            # (7)" reads as "everything on the source".
            if not generated:
                apply_label = "Apply generated DDL to target"
            elif in_progress:
                apply_label = "Applying…"
            else:
                apply_label = f"Apply all {table_count} generated {noun} to target"
            apply_button = ui.button(  # type: ignore[attr-defined]
                apply_label,
                on_click=on_apply_all,
            ).props("unelevated no-caps color=primary icon=cloud_upload")
            # Disabled until the DDL is generated (nothing reviewed to apply) or while an
            # apply is already running.
            if in_progress or not generated:
                apply_button.props("disable")  # type: ignore[attr-defined]
            if not generated:
                apply_button.tooltip(  # type: ignore[attr-defined]
                    "Generate the DDL for your selected objects first."
                )
        # The scope is now carried by the header + button label, so this line only adds
        # what neither says: the single-object alternative. Pointless when the scope IS
        # one object -- the button already applies exactly that -- so it is omitted
        # rather than telling the user to do what they are about to do. Also omitted
        # before generation, when there is no Generated DDL list to point at.
        if generated and table_count != 1:
            ui.label(  # type: ignore[attr-defined]
                "To apply just one object instead, use its \"Apply to target\" button "
                "in the Generated DDL list above."
            ).classes("text-xs text-gray-500")


def _render_apply_results(
    ui: object,
    results: Sequence[ObjectApplyResult],
    *,
    on_retry_failed: Optional[Callable[[], object]] = None,
    in_progress: bool = False,
    list_has_filter: bool = False,
) -> None:
    """Render the per-object apply results table (Requirement 10.7).

    When any object FAILED and ``on_retry_failed`` is provided, a "Retry failed"
    button re-applies just those objects (using their current/edited DDL), so a
    user can fix a failed object's DDL and retry without re-applying everything.
    The button is disabled while an apply job is running.

    Up to :data:`OBJECTS_PER_PAGE` results are listed in the order they were applied. More
    are listed failed ones first, then the newest first: one page of them during the run,
    which redraws the table each time an object finishes, and every page after it.
    ``list_has_filter``: the Generated DDL list is on the page, long enough for a filter.
    """
    ui.label("Apply results").classes("text-lg font-semibold")  # type: ignore[attr-defined]
    summary = _summarize_apply(results)
    with ui.row().classes("items-center gap-3 w-full no-wrap"):  # type: ignore[attr-defined]
        ui.label(  # type: ignore[attr-defined]
            f"Summary — created: {summary[ObjectApplyStatus.CREATED]}, "
            f"skipped: {summary[ObjectApplyStatus.SKIPPED]}, "
            f"failed: {summary[ObjectApplyStatus.FAILED]}"
        ).classes("text-sm text-gray-600")
        failed_count = summary[ObjectApplyStatus.FAILED]
        if on_retry_failed is not None and failed_count:
            ui.space()  # type: ignore[attr-defined]
            retry_button = ui.button(  # type: ignore[attr-defined]
                f"Retry failed ({failed_count})", on_click=on_retry_failed
            ).props("color=negative outline dense")
            if in_progress:
                retry_button.props("disable")  # type: ignore[attr-defined]

    table_options: dict = {}
    if len(results) > OBJECTS_PER_PAGE:
        total = len(results)
        # A stable sort: the newest first within each of the two groups.
        results = sorted(
            reversed(results), key=lambda item: item.status is not ObjectApplyStatus.FAILED
        )
        note = "Failed objects are listed first, then the newest."
        if in_progress:
            results = results[:OBJECTS_PER_PAGE]
            note = f"Showing {len(results):,} of {total:,} results. {note}"
        else:
            table_options["pagination"] = OBJECTS_PER_PAGE
        if failed_count and list_has_filter:
            note += ' To find the failed ones in the Generated DDL list, filter it by "failed".'
        inline_hint(ui, note)

    columns = [
        {"name": "object_name", "label": "Object", "field": "object_name", "align": "left"},
        {"name": "status", "label": "Result", "field": "status"},
        {"name": "detail", "label": "Detail", "field": "detail", "align": "left"},
    ]
    rows = [
        {
            "object_name": item.object_name,
            "status": APPLY_STATUS_SHOWN[item.status][0],
            "detail": item.detail,
        }
        for item in results
    ]
    ui.table(  # type: ignore[attr-defined]
        columns=columns, rows=rows, row_key="object_name", **table_options
    ).classes("w-full")


def _summarize_apply(
    results: Sequence[ObjectApplyResult],
) -> dict[ObjectApplyStatus, int]:
    """Count apply results per :class:`ObjectApplyStatus`."""
    summary = {status: 0 for status in ObjectApplyStatus}
    for item in results:
        summary[item.status] += 1
    return summary


class _InventoryExistenceChecker:
    """Existence checker backed by a previously browsed :class:`TargetInventory`.

    A lightweight adapter that answers ``object_exists`` from the in-memory
    target inventory (stored in the Evaluation result after Step 1 or a
    "Refresh target" action) without issuing any SQL. It decides as Schema Apply and
    Evaluation do (:class:`~dsql_migrator.core.target_introspector.TargetNames`): exact on
    stored names and by kind (``view_names``: the source's views). Case-insensitive and
    uncut, it named objects the apply never drops and left out a long-named table a
    confirmed REPLACE then dropped.
    """

    def __init__(
        self,
        target_inventory: object,
        *,
        view_names: "Sequence[str]" = (),
        legacy_indexes: "Optional[Mapping]" = None,
    ) -> None:
        from dsql_migrator.core.target_introspector import TargetNames

        self._names = TargetNames(
            target_inventory,  # type: ignore[arg-type]
            views=view_names,
            legacy_indexes=legacy_indexes,
        )

    def object_exists(self, object_name: str) -> bool:
        return self._names.exists(object_name)

    def blocked_by(self, object_name: str) -> Optional[str]:
        """What another kind of object holding the name is (both apply modes refuse it)."""
        return self._names.blocked_by(object_name)

    def held_advice(self, object_name: str) -> Optional[str]:
        """What to do about that object, in the order Schema Apply gives."""
        return self._names.held_advice(object_name)

    def old_view_copy(self, object_name: str) -> Optional[str]:
        """The lower-case copy of a view an earlier version left (a REPLACE drops it)."""
        return self._names.old_view_copy(object_name)


def _existing_object_names(
    inventory: SourceInventory,
    existence_checker: Optional[TargetExistenceChecker],
) -> list[str]:
    """Return the source table/view names that already exist on the target.

    Returns an empty list when target introspection is unavailable, so the tree
    simply omits existence annotations rather than guessing.
    """
    if existence_checker is None:
        return []
    from dsql_migrator.core.converter import relation_clash_names

    # A placeholder is never applied, so a REPLACE never drops what holds its name: listing
    # it would name an object the confirmed REPLACE leaves alone.
    clashing = relation_clash_names(inventory)
    names: list[str] = []
    for table in inventory.tables:
        if table.name not in clashing and existence_checker.object_exists(table.name):
            names.append(table.name)
    for view in inventory.views:
        if _view_is_applied(view, clashing) and existence_checker.object_exists(view.name):
            names.append(view.name)
    return names


def _view_is_applied(view: ViewDef, clashing: "frozenset[str]") -> bool:
    """Whether Schema Apply creates ``view`` at all: not a name-collision placeholder, its
    definition read, and not a PostgreSQL materialized view or foreign table (the same
    rule Evaluation's held names use)."""
    return (
        view.name not in clashing
        and bool((view.definition or "").strip())
        and not getattr(view, "unsupported_kind", None)
    )


__all__ = [
    "ApplyMode",
    "ApplyOutcome",
    "ObjectApplyStatus",
    "ObjectApplyResult",
    "StatementApplyResult",
    "ObjectApplyError",
    "format_statement_summary",
    "ApplyObject",
    "TargetExistenceChecker",
    "SchemaApplier",
    "ApplierFactory",
    "TargetDdlExecutor",
    "OccRetryingSchemaApplier",
    "DsqlSchemaApplier",
    "default_applier_factory",
    "applied_table_conversions",
    "build_apply_objects",
    "override_apply_objects",
    "selected_object_names",
    "ai_candidate_object_names",
    "run_schema_apply",
    "replace_confirmation_message",
    "job_status_to_step_status",
    "build_object_tree",
    "DdlPreview",
    "render_source_table_ddl",
    "render_target_ddl",
    "build_table_preview",
    "build_view_preview",
    "preview_for_selection",
    "split_sql_statements",
    "split_target_ddl_fk_sections",
    "join_target_ddl_fk_sections",
    "SchemaConversionState",
    "SchemaConversionStore",
    "build_schema_conversion_screen",
    "TABLE_PREFIX",
    "VIEW_PREFIX",
    "TRIGGER_PREFIX",
    "ROUTINE_PREFIX",
]
