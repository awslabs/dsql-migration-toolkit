# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The Schema Conversion report's builder: what the screen hands over, and the download.

NiceGUI-free, so it runs inside a ``run.io_bound`` worker and is tested without a UI.

- :class:`ConversionReportInputs` is what the screen takes on the UI thread when the
  operator asks for the report: references to immutable results (the Evaluation result,
  the screen's memoized conversion) and COPIES of the state the UI thread keeps changing
  (the stored scripts, the apply results, the generated scope). It does no work.
- :func:`conversion_report_download` builds the report from them in the worker: the
  applied chain Schema Apply and Full Load run (``applied_table_conversions`` /
  ``applied_view_ddls`` / ``override_apply_objects``), each table's effective notes, the
  apply state, existence on the target (the browsed catalog: no database call), the
  objects not migrated and the Data Migration column exclusions, then hands one record at
  a time to :mod:`dsql_migrator.core.conversion_report` to render.

Linear in the scope: every lookup is a dictionary built once; nothing here calls the
screen's ``_find_*`` helpers, ``generate_previews`` or ``get_apply_result``. The report
makes no connection, reads no row and holds no credential (the connected target is an
endpoint).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING, Iterator, Mapping, Optional, Sequence

from dsql_migrator.core import conversion_report as cr
from dsql_migrator.core.assessor import (
    PG_DATABASE_COLLATION_RULE_ID,
    PG_EXTENSION_UNSUPPORTED_RULE_ID,
    PG_ROW_LEVEL_SECURITY_RULE_ID,
    PG_STANDALONE_SEQUENCE_RULE_ID,
)
from dsql_migrator.core.converter import (
    SchemaConversionResult,
    TableConversion,
    _object_reimplementation_notes,
    is_name_collision_placeholder,
)
from dsql_migrator.core.models import SourceInventory, SourceType
from dsql_migrator.core.source_time_zone import resolve_source_zone
from dsql_migrator.ui.evaluation import (
    EvaluationResult,
    ReportDownload,
    _download_parts,
    report_filename_stem,
    report_identity_lines,
)
from dsql_migrator.ui.schema_conversion import (
    TABLE_PREFIX,
    VIEW_PREFIX,
    _render_source_default,
    IdentityReferences,
    effective_table_notes,
)
from dsql_migrator.ui.schema_conversion_apply import (
    ApplyMode,
    ApplyObject,
    ObjectApplyResult,
    TargetExistenceChecker,
    _table_manual_reason,
    applied_table_conversions,
    applied_view_ddls,
    apply_unit_digest,
    build_apply_objects,
    override_apply_objects,
)

if TYPE_CHECKING:
    from dsql_migrator.core.models import AssessmentReport

logger = logging.getLogger(__name__)

# The downloaded file is ``schema_conversion_report_<database>_<YYYYMMDD-HHMMSS>.<ext>``.
REPORT_FILENAME_PREFIX = "schema_conversion_report"
# The two formats the report is offered in (no text form).
REPORT_FORMATS = ("html", "json")

# Evaluation items that name a PostgreSQL object Schema Conversion does not create.
_EVALUATION_ITEM_KINDS = {
    PG_EXTENSION_UNSUPPORTED_RULE_ID: cr.NotMigratedKind.EXTENSION,
    PG_STANDALONE_SEQUENCE_RULE_ID: cr.NotMigratedKind.SEQUENCE,
    PG_DATABASE_COLLATION_RULE_ID: cr.NotMigratedKind.DATABASE_COLLATION,
}


@dataclass(frozen=True)
class ConversionReportInputs:
    """Everything the report is built from, taken on the UI thread (no work is done here).

    ``evaluation_result`` is the Evaluation result the screen converts (its inventory, the
    assessment the PostgreSQL objects-not-migrated list reads, the identity lines);
    ``conversion`` the screen's memoized conversion of that inventory (converted with the
    foreign-key toggle and the session's engine, ``source_type``). ``generated_node_ids``
    is the generated scope (``conv_state.generated_node_ids``), ``edited_target_ddls``
    the stored scripts and ``apply_results`` this session's apply results: the
    constructor copies all three, so the UI thread may go on changing its own.

    ``step_done`` says the Schema Conversion step is DONE, ``schema_conversion_skipped``
    that it was skipped. ``existence_checker`` is the screen's current checker (the browsed
    catalog; ``None`` when there is none) and ``target_inventory_stale`` whether that
    catalog was read from another cluster than ``connected_endpoint``: existence is then
    unknown. ``data_migration_state`` (resolved on the UI thread: the store's
    ``get_or_create`` is not lock-guarded) gives the column exclusions; ``None`` leaves
    that section out. ``exported_at`` is the export time (``_utc_stamp()``)."""

    evaluation_result: EvaluationResult
    conversion: SchemaConversionResult
    source_type: SourceType
    exported_at: str
    generated_node_ids: "Sequence[str]" = ()
    edited_target_ddls: "Mapping[str, str]" = field(default_factory=dict)
    apply_results: "Sequence[ObjectApplyResult]" = ()
    preserve_foreign_keys: bool = True
    apply_mode: ApplyMode = ApplyMode.SKIP_IF_EXISTS
    step_done: bool = False
    schema_conversion_skipped: bool = False
    existence_checker: Optional[TargetExistenceChecker] = None
    target_inventory_stale: bool = False
    connected_endpoint: Optional[str] = None
    data_migration_state: Optional[object] = None

    def __post_init__(self) -> None:
        # The snapshot: what the UI thread mutates is copied here, on the UI thread.
        object.__setattr__(self, "generated_node_ids", tuple(self.generated_node_ids or ()))
        object.__setattr__(
            self, "edited_target_ddls", MappingProxyType(dict(self.edited_target_ddls or {}))
        )
        object.__setattr__(self, "apply_results", tuple(self.apply_results or ()))

    @property
    def inventory(self) -> SourceInventory:
        return self.evaluation_result.inventory


def _scope(node_ids: "Sequence[str]") -> "tuple[list[str], list[str]]":
    """The generated scope's table and view names, in the screen's order, each once."""
    tables: dict[str, None] = {}
    views: dict[str, None] = {}
    for node_id in node_ids:
        if node_id.startswith(TABLE_PREFIX):
            tables.setdefault(node_id[len(TABLE_PREFIX):], None)
        elif node_id.startswith(VIEW_PREFIX):
            views.setdefault(node_id[len(VIEW_PREFIX):], None)
    return list(tables), list(views)


def _first_by(items, key) -> dict:
    """``items`` by ``key``, the first one winning (as the screen's linear lookups do)."""
    out: dict = {}
    for item in items:
        out.setdefault(key(item), item)
    return out


def _apply_state(inputs: ConversionReportInputs) -> cr.ApplyState:
    """The report-wide apply state. A skip is the step's latest word (an apply clears it),
    so it comes first; then this session's results; then a step DONE with none (the app
    restarted: per-object results are not kept)."""
    if inputs.schema_conversion_skipped:
        return cr.ApplyState.STEP_SKIPPED
    if inputs.apply_results:
        return cr.ApplyState.APPLIED
    if inputs.step_done:
        return cr.ApplyState.APPLIED_BEFORE_RESTART
    return cr.ApplyState.NOT_APPLIED


def _exists(checker: Optional[TargetExistenceChecker], name: str) -> Optional[bool]:
    """The browsed catalog's answer for ``name``; ``None`` (unknown) without a current
    catalog, or when the checker fails -- never a guessed "absent"."""
    if checker is None:
        return None
    try:
        return bool(checker.object_exists(name))
    except Exception as exc:  # noqa: BLE001 - existence is display-only
        logger.debug("conversion report: existence check failed for %s: %r", name, exc)
        return None


def _object_apply(
    result: Optional[ObjectApplyResult], unit: Optional[ApplyObject]
) -> Optional[cr.ObjectApply]:
    """``result`` as the report states it; ``changed_since_apply`` when the result recorded
    a digest and the object's apply unit no longer has it (edited after Apply)."""
    if result is None:
        return None
    current = apply_unit_digest(unit.ddls) if unit is not None else ""
    return cr.ObjectApply(
        status=getattr(result.status, "value", str(result.status)),
        detail=result.detail or None,
        changed_since_apply=bool(result.ddl_digest) and result.ddl_digest != current,
    )


def _not_migrated(
    inventory: SourceInventory,
    assessment: "Optional[AssessmentReport]",
    *,
    is_postgres: bool,
) -> "list[cr.NotMigratedRecord]":
    """The objects the tool does not create, over the WHOLE source (as the screen's banner).

    Triggers, routines and events are the conversion's own list (the one ``convert()``
    reports), each with its grade, its why and its what to do in the engine's wording (a
    trigger or routine is MANUAL, re-created by hand on Aurora DSQL, a PostgreSQL trigger
    that fires on TRUNCATE as a DELETE trigger; an event, or a PostgreSQL aggregate, window
    function, or routine in a language other than SQL or PL/pgSQL, UNSUPPORTED). For
    PostgreSQL, Evaluation's items for each extension, standalone sequence and the database
    collation, and each row-level-security concern on a table, are read from the assessment
    with their own grades -- never ``inventory.extensions``, which the extension item
    already stands for. The grade decides whether the report's Needs attention list counts
    the objects not migrated as blocking (an UNSUPPORTED one) or to review (all MANUAL)."""
    kinds = (
        [cr.NotMigratedKind.TRIGGER] * len(inventory.triggers)
        + [cr.NotMigratedKind.ROUTINE] * len(inventory.routines)
        + [cr.NotMigratedKind.EVENT] * len(inventory.events)
    )
    notes = _object_reimplementation_notes(inventory, is_postgres=is_postgres)
    records = [
        cr.NotMigratedRecord(
            kind, name, cr.NotMigratedFrom.CONVERSION, reason=why, action=action,
            classification=classification,
        )
        for kind, (name, classification, why, action) in zip(kinds, notes, strict=True)
    ]
    if not is_postgres or assessment is None:
        return records
    for item in assessment.items:
        kind = _EVALUATION_ITEM_KINDS.get(item.rule_id)
        if kind is not None:
            records.append(cr.NotMigratedRecord(
                kind, item.object_name, cr.NotMigratedFrom.EVALUATION,
                reason=item.risk or None, action=item.recommendation or None,
                classification=item.classification,
            ))
        concerns = [c for c in item.concerns if c.rule_id == PG_ROW_LEVEL_SECURITY_RULE_ID]
        if not concerns and not item.concerns and item.rule_id == PG_ROW_LEVEL_SECURITY_RULE_ID:
            concerns = [item]  # an item built without concerns is its own one finding
        records.extend(
            cr.NotMigratedRecord(
                cr.NotMigratedKind.ROW_LEVEL_SECURITY, item.object_name,
                cr.NotMigratedFrom.EVALUATION,
                reason=concern.risk or None, action=concern.recommendation or None,
                classification=concern.classification,
            )
            for concern in concerns
        )
    return records


class _UnreadableExclusions(Exception):
    """The exclusions, or what the overlay does to them, could not be read."""


def _column_exclusions(
    state: object,
    inventory: SourceInventory,
    applied: "Mapping[str, TableConversion]",
    tables: "Sequence[str]",
    *,
    preserve_foreign_keys: bool,
) -> "tuple[cr.ColumnExclusions, dict[str, dict[str, tuple[str, ...]]]]":
    """The Data Migration column exclusions of the report's tables, as of now, and per
    table ``{column: what the overlay drops for it}``.

    The excluded set is the one every path uses (``effective_lob_exclusions``' rule: the
    stored set minus key columns), judged against the same applied conversions as the
    report. It is computed here from the state's lock-guarded reads (the stored set, the CDC
    message keys) rather than by ``effective_lob_exclusions``, which also asks the state for
    its LIVE exclusion inputs: that runs the Data Migration screen's resolver, which reads
    the Schema Conversion state as it is NOW and may convert the whole inventory -- in this
    worker, for a result the report would discard. The excluded columns of tables outside
    ``tables`` are counted (``outside_scope``), so NONE is never read as "none at all".

    The overlay of a column is what ``build_overlay_statements`` runs for it on the applied
    DDL's facts: nothing for an omit-only (legacy) entry, a column Aurora DSQL computes,
    a column the DDL lacks or a table the tool does not create. Anything that cannot be
    read makes the section UNREADABLE, never NONE."""
    try:
        from dsql_migrator.core.column_exclusion import (
            build_exclusion_context,
            effective_exclusions,
        )
        from dsql_migrator.core.exclusion_overlay import (
            OverlayRefusedError,
            build_overlay_statements,
            ddl_column_facts,
        )

        stored = state.lob_exclusions()
        if inventory is None or not getattr(inventory, "tables", None):
            effective = {table: frozenset(cols) for table, cols in stored.items() if cols}
        else:
            message_keys_of = getattr(state, "cdc_message_key_columns", None)
            context = build_exclusion_context(
                inventory,
                applied,
                message_key_columns=message_keys_of() if callable(message_keys_of) else None,
                preserve_foreign_keys=preserve_foreign_keys,
                focus_tables=stored.keys(),
            )
            effective = dict(effective_exclusions(stored, context).columns)
        legacy_of = getattr(state, "legacy_exclusions", None)
        legacy = legacy_of() if callable(legacy_of) else {}
        in_scope = set(tables)
        outside = sum(len(cols) for table, cols in effective.items() if table not in in_scope)
        by_table: dict[str, dict[str, tuple[str, ...]]] = {}
        rows: list[cr.ExcludedColumn] = []
        for table in tables:
            columns = sorted(effective.get(table) or ())
            if not columns:
                continue
            conversion = applied.get(table)
            overlay: dict[str, tuple[str, ...]] = {column: () for column in columns}
            if conversion is not None and _table_manual_reason(conversion) is None:
                facts = ddl_column_facts(conversion.target_ddl, columns)
                if facts is None:
                    raise _UnreadableExclusions(f"{table}: the applied DDL cannot be read")
                omitted = frozenset(legacy.get(table, ()))
                live = {
                    column: found for column, found in facts.items()
                    if found is not None and not found.computed and column not in omitted
                }
                try:
                    statements = build_overlay_statements(table, live)
                except OverlayRefusedError as exc:
                    raise _UnreadableExclusions(str(exc)) from exc
                for statement in statements:
                    overlay[statement.column] = (*overlay[statement.column], statement.action)
            by_table[table] = overlay
            rows.extend(cr.ExcludedColumn(table, column, overlay[column]) for column in columns)
    except Exception as exc:  # noqa: BLE001 - the report states it could not be read
        logger.warning("conversion report: column exclusions unreadable: %r", exc)
        return cr.ColumnExclusions(cr.ExclusionState.UNREADABLE), {}
    state_code = cr.ExclusionState.SET if rows else cr.ExclusionState.NONE
    return cr.ColumnExclusions(state_code, tuple(rows), outside_scope=outside or None), by_table


def conversion_report_download(
    inputs: ConversionReportInputs, fmt: str = "html"
) -> ReportDownload:
    """Build the Schema Conversion report of ``inputs`` as an ``html`` or ``json`` download.

    Runs in a worker (``run.io_bound``): every step below is work the UI thread does not
    do. The tables and views are the generated scope's, in the screen's order; the objects
    not migrated cover the whole source. The file is named
    ``schema_conversion_report_<database>_<YYYYMMDD-HHMMSS>`` like Evaluation's export.
    Raises ``ValueError`` for another format; makes no connection."""
    normalized = (fmt or "").lower()
    if normalized not in REPORT_FORMATS:
        raise ValueError(f"unsupported report format: {fmt!r} (use 'html' or 'json')")
    # The index pass's own reader of the name a CREATE INDEX gives its index. Imported here:
    # the data-migration package imports this screen's modules, not the other way round.
    from dsql_migrator.ui.data_migration._foreign_keys import _stored_index_name

    result = inputs.evaluation_result
    inventory = result.inventory
    conversion = inputs.conversion
    source_type = inputs.source_type
    is_postgres = source_type is SourceType.POSTGRES
    preserve_fk = inputs.preserve_foreign_keys
    table_names, view_names = _scope(inputs.generated_node_ids)
    in_scope = {*table_names, *view_names}
    # Only the scope's stored scripts are parsed: the rest of the inventory is not reported.
    edits = {
        name: ddl for name, ddl in inputs.edited_target_ddls.items() if name in in_scope
    }
    tables = _first_by(inventory.tables, lambda t: t.name)
    deterministic = _first_by(conversion.tables, lambda c: c.table)
    view_conversions = _first_by(conversion.views, lambda v: v.view)
    table_names = [n for n in table_names if n in tables and n in deterministic]
    view_names = [n for n in view_names if n in view_conversions]

    applied = applied_table_conversions(conversion, edits, preserve_foreign_keys=preserve_fk)
    view_ddls = applied_view_ddls(conversion, edits)
    results = _first_by(inputs.apply_results, lambda r: r.object_name)
    units: dict[str, ApplyObject] = {}
    if results:
        units = _first_by(
            override_apply_objects(build_apply_objects(conversion), edits, conversion=conversion),
            lambda u: u.object_name,
        )
    checker = None if inputs.target_inventory_stale else inputs.existence_checker
    zone = resolve_source_zone(inventory.server_settings, source_type)
    exclusions: Optional[cr.ColumnExclusions] = None
    excluded: dict[str, dict[str, tuple[str, ...]]] = {}
    if inputs.data_migration_state is not None:
        exclusions, excluded = _column_exclusions(
            inputs.data_migration_state, inventory, applied, table_names,
            preserve_foreign_keys=preserve_fk,
        )
    assessment = getattr(result, "assessment", None)
    settings = inventory.server_settings or {}
    header = cr.ReportHeader(
        source_type=source_type,
        identity=report_identity_lines(result, exported_at=inputs.exported_at),
        source_zone=zone,
        character_set_server=None if is_postgres else settings.get("character_set_server"),
        collation_server=None if is_postgres else settings.get("collation_server"),
        database_collation=inventory.database_collation if is_postgres else None,
        connected=inputs.connected_endpoint,
        catalog_is_current=checker is not None,
        preserve_foreign_keys=preserve_fk,
        apply_mode=inputs.apply_mode,
        schema_conversion_skipped=inputs.schema_conversion_skipped,
        apply_state=_apply_state(inputs),
        source_tables=len(inventory.tables),
        source_views=len(inventory.views),
        evaluation_findings=assessment is not None,
    )

    following = IdentityReferences(
        inventory.tables, edits.get, source_type=source_type
    ).following()

    def table_records() -> "Iterator[cr.TableRecord]":
        # One record at a time: the renderer dumps and counts it, then drops it.
        for name in table_names:
            table = tables[name]
            generated = deterministic[name]
            stored = name in edits and not is_name_collision_placeholder(generated.target_ddl)
            renames = conversion.index_renames.get(name)
            notes = effective_table_notes(
                table, generated.warnings, edits[name] if stored else None,
                source_type=source_type, index_names=renames,
                identity_columns=following.get(name, ()),
                generated_ddl=generated.target_ddl,
            )
            yield cr.table_record(
                table,
                applied[name],
                source_type=source_type,
                notes=notes,
                index_name=_stored_index_name,
                render_source_default=None if is_postgres else _render_source_default,
                stored_script=stored,
                not_created_reason=_table_manual_reason(applied[name]),
                preserve_foreign_keys=preserve_fk,
                index_renames=renames,
                source_zone=zone,
                apply=_object_apply(results.get(name), units.get(name)),
                apply_mode=inputs.apply_mode,
                exists_on_target=_exists(checker, name),
                excluded=excluded.get(name),
            )

    def view_records() -> "Iterator[cr.ViewRecord]":
        for name in view_names:
            view = view_conversions[name]
            yield cr.view_record(
                view,
                applied_ddl=view_ddls.get(name) if view.auto_converted else None,
                stored_script=name in edits and view.auto_converted,
                apply=_object_apply(results.get(name), units.get(name)),
                apply_mode=inputs.apply_mode,
                exists_on_target=_exists(checker, name),
            )

    # A stored view script's helper views (a source view's own DDL keeps its name).
    additional = [
        cr.AdditionalView(name, ddl)
        for name, ddl in view_ddls.items()
        if name not in view_conversions
    ]
    render = cr.render_report_json if normalized == "json" else cr.render_report_html
    content = render(
        header,
        table_records(),
        view_records(),
        additional_views=additional,
        not_migrated=_not_migrated(inventory, assessment, is_postgres=is_postgres),
        column_exclusions=exclusions,
    )
    filename, media_type = _download_parts(
        report_filename_stem(result, inputs.exported_at, prefix=REPORT_FILENAME_PREFIX),
        normalized,
    )
    return ReportDownload(filename=filename, content=content, media_type=media_type)


__all__ = [
    "ConversionReportInputs",
    "REPORT_FILENAME_PREFIX",
    "REPORT_FORMATS",
    "conversion_report_download",
]
