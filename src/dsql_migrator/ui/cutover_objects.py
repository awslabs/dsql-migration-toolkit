# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The triggers and routines Cut over lists to re-create before the repoint (NiceGUI-free).

The tool migrates no trigger, function or procedure, so until the operator creates them on
Aurora DSQL nothing there does what they did. Evaluation's report lists each one with its
grade and advice; the Cut over runbook repeats that list, and its optional, read-only
**Check Aurora DSQL** says which exist there under the same name.

* :func:`cutover_source_objects` -- pure: Evaluation's trigger, function, procedure and
  routine items, one group per (kind, grade, effort, advice), functions and procedures
  first, the ones with no Aurora DSQL form (an aggregate or a window function) last.
* :func:`classify_target_objects` -- pure: each checked name's status on Aurora DSQL
  (``enabled`` / ``disabled`` / ``replica`` / ``missing`` for a trigger, ``found`` /
  ``missing`` for a routine), matched by name only, with the ``ENABLE TRIGGER`` of each
  matched trigger that does not fire, and of each other trigger that does not fire on a
  migrated table (``also_disabled``: the ones the operator disabled for the load or CDC).
  A PostgreSQL trigger the source has disabled or replica-only is left out, not re-created:
  its status is kept apart (``source_off``) and it gets no ``ENABLE TRIGGER``.
* :func:`has_objects_to_check` -- pure: whether there is anything to look up: a checked name,
  or a migrated table (a trigger the operator disabled on one for the load or CDC, whether
  or not Evaluation found a trigger).
* :func:`read_cutover_objects_check` -- the catalog reads (triggers, then routines when a name
  is checked) and the classification; never raises.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Collection, Iterable, Mapping, Optional

from dsql_migrator.core.assessor import (
    KIND_FUNCTION,
    KIND_PROCEDURE,
    KIND_ROUTINE,
    KIND_TRIGGER,
    SOURCE_OFF_TRIGGER_ADVICE,
    unsupported_routine_finding_texts,
)
from dsql_migrator.core.models import Classification, EffortLevel
from dsql_migrator.core.pg_names import pg_stored_name
from dsql_migrator.core.target_introspector import (
    TargetTrigger,
    target_routine_names,
    target_user_triggers,
)
from dsql_migrator.ui.trigger_notices import alter_trigger_statement

# Report item kinds (AssessmentItem.kind is the upper-case KIND_*), in the order the runbook
# lists them: a function before anything calls it (a trigger's function before its
# trigger), so functions and procedures come before triggers.
_TRIGGER = KIND_TRIGGER.upper()
_KIND_ORDER = {
    KIND_FUNCTION.upper(): 0,
    KIND_PROCEDURE.upper(): 1,
    KIND_ROUTINE.upper(): 2,
    _TRIGGER: 3,
}

# The advice an aggregate and a window function share (the two kinds give the same text):
# the only routines with no Aurora DSQL object to look for. Every other group is checked by
# name, an Unsupported LANGUAGE <x> function or procedure too: its advice is to rewrite it
# in PL/pgSQL under the same name.
_NO_DSQL_FORM = unsupported_routine_finding_texts("aggregate")[1]

# A name's status on Aurora DSQL (CutoverObjectsCheck.status).
STATUS_ENABLED = "enabled"  # a trigger in a state that fires ('O' or 'A')
STATUS_DISABLED = "disabled"  # a trigger that is disabled ('D')
STATUS_REPLICA = "replica"  # a replica-only trigger ('R'): never fires on Aurora DSQL
STATUS_FOUND = "found"  # a function or procedure of that name exists
STATUS_MISSING = "missing"  # nothing of that name exists


@dataclass(frozen=True)
class CutoverObjectGroup:
    """Evaluation's triggers, functions, procedures or routines that share one grade, effort
    and advice (``recommendation``, word for word), their names sorted."""

    kind: str  # AssessmentItem.kind: "TRIGGER", "FUNCTION", "PROCEDURE" or "ROUTINE"
    classification: Classification
    effort: Optional[EffortLevel]
    recommendation: str
    names: "tuple[str, ...]"

    @property
    def checked(self) -> bool:
        """Whether **Check Aurora DSQL** looks its names up: every group but an aggregate's or
        a window function's (:data:`_NO_DSQL_FORM`), which Aurora DSQL cannot create."""
        return not (
            self.classification is Classification.UNSUPPORTED
            and self.recommendation == _NO_DSQL_FORM
        )

    @property
    def source_off(self) -> bool:
        """Whether these are triggers that do not fire for the application on the source
        (disabled or replica-only there): looked up, but left out rather than re-created."""
        return self.kind == _TRIGGER and self.recommendation.startswith(
            SOURCE_OFF_TRIGGER_ADVICE
        )

    @property
    def to_create(self) -> bool:
        """Whether its names are to be on Aurora DSQL before the repoint."""
        return self.checked and not self.source_off


@dataclass(frozen=True)
class CutoverObjectsCheck:
    """What **Check Aurora DSQL** found, read at ``checked_at``.

    ``status`` maps ``(group kind, name)`` of each name to create to a ``STATUS_*`` (keyed by
    kind too: a MySQL trigger and a routine can share a name). ``source_off`` maps the
    triggers that do not fire for the application on the source the same way: only one that is
    enabled on Aurora DSQL is worth a look, and none gets an ENABLE. ``enable_statements``
    are the ``ALTER TABLE … ENABLE TRIGGER …;`` of the matched triggers that do not fire;
    ``also_disabled`` those of the other triggers that do not fire on the migrated tables.
    ``error`` is the first line of a failed read (``status`` then empty)."""

    checked_at: datetime
    status: "Mapping[tuple[str, str], str]"
    enable_statements: "tuple[str, ...]"
    also_disabled: "tuple[str, ...]"
    error: Optional[str] = None
    source_off: "Mapping[tuple[str, str], str]" = field(default_factory=dict)


def _group_order(group: CutoverObjectGroup) -> tuple:
    classifications = list(Classification)
    efforts = [None, *EffortLevel]
    return (
        not group.checked,
        _KIND_ORDER.get(group.kind, len(_KIND_ORDER)),
        classifications.index(group.classification),
        efforts.index(group.effort),
        group.recommendation,
    )


def _on_table_not_migrated(
    name: str, selected: "tuple[str, ...]", not_selected: "tuple[str, ...]"
) -> bool:
    # A PostgreSQL trigger is named schema.table.trigger. Matched on the "schema.table."
    # prefixes, never by splitting the name: a table (or trigger) name may hold a '.', so a
    # name that could be on a selected table too is kept.
    return name.startswith(not_selected) and not name.startswith(selected)


def cutover_source_objects(
    assessment: object,
    *,
    is_postgres: bool,
    selected_tables: "Optional[Collection[str]]" = None,
    inventory_tables: "Optional[Collection[str]]" = None,
) -> "tuple[CutoverObjectGroup, ...]":
    """Evaluation's trigger, function, procedure and routine items, one group per distinct
    (kind, classification, effort, recommendation), names sorted: functions, procedures and
    routines first, then triggers, then the groups with no Aurora DSQL form (an aggregate or
    a window function). ``()`` without a report.

    ``selected_tables`` (the recorded migration selection; empty or None is every table)
    leaves out a PostgreSQL trigger on one of the ``inventory_tables`` (Evaluation's) that is
    not selected. A trigger on anything else -- a view (its INSTEAD OF trigger: Schema
    Conversion creates the views whatever the selection) or a relation the inventory does
    not list -- is kept, as is every one when the inventory's tables are not given. A MySQL
    trigger's name carries no table, so every one is kept. Pure."""
    items = getattr(assessment, "items", None) or ()
    chosen = set(selected_tables or ())
    selected = tuple(f"{table}." for table in sorted(chosen))
    not_selected = (
        tuple(f"{table}." for table in sorted(set(inventory_tables or ()) - chosen))
        if chosen
        else ()
    )
    grouped: dict[tuple, set[str]] = {}
    for item in items:
        kind = str(item.kind).upper()
        if kind not in _KIND_ORDER:
            continue
        if is_postgres and not_selected and kind == _TRIGGER:
            if _on_table_not_migrated(item.object_name, selected, not_selected):
                continue
        key = (kind, item.classification, item.effort, item.recommendation)
        grouped.setdefault(key, set()).add(item.object_name)
    groups = [
        CutoverObjectGroup(
            kind=kind,
            classification=classification,
            effort=effort,
            recommendation=recommendation,
            names=tuple(sorted(names)),
        )
        for (kind, classification, effort, recommendation), names in grouped.items()
    ]
    return tuple(sorted(groups, key=_group_order))


def _schema_of(name: str) -> str:
    return name.partition(".")[0] if "." in name else ""


def _trigger_key(trigger: TargetTrigger) -> "tuple[str, str, str]":
    return (trigger.schema, trigger.table, trigger.name)


def _folded(schema: str, name: str) -> "tuple[str, str]":
    # A MySQL name compared ignoring case, in the form the catalog stores it (cut to 63
    # bytes: a 64-character MySQL name migrates shortened).
    return (pg_stored_name(schema).lower(), pg_stored_name(name).lower())


def _unique(statements: Iterable[str]) -> "tuple[str, ...]":
    return tuple(dict.fromkeys(statements))


def classify_target_objects(
    groups: "Iterable[CutoverObjectGroup]",
    triggers: "Iterable[TargetTrigger]",
    routines: "Iterable[tuple[str, str]]",
    *,
    is_postgres: bool,
    now: datetime,
    selected_tables: "Optional[Collection[str]]" = None,
) -> CutoverObjectsCheck:
    """Each checked name's status among the ``triggers`` and ``routines`` (``(schema, name)``)
    Aurora DSQL holds, matched by name only:

    - a MySQL trigger ``db.trg`` matches a trigger of that schema and name, ignoring case,
      on any table (the inventory has no table for it); several that match are ``enabled``
      when any one fires;
    - a PostgreSQL trigger ``schema.table.trg`` matches exactly ``schema.table.trg``, the
      name the collector built;
    - a MySQL routine ``db.name`` matches that schema and name ignoring case; a PostgreSQL
      routine ``schema.name(args)`` matches ``schema.name`` exactly (overloads share one
      answer).

    Each matched trigger that does not fire ('D' or 'R') gets its ``ENABLE TRIGGER``, also
    when another match of the same name fires; a plain ``ENABLE`` for a replica-only one too
    (``ENABLE REPLICA`` keeps it from ever firing on Aurora DSQL). Every other trigger that
    does not fire is in ``also_disabled``, only on the migrated tables when
    ``selected_tables`` names them (``schema.table``, compared in their stored form). A
    trigger of a ``source_off`` group is off on purpose: its status is kept apart and it gets
    no ``ENABLE``. Pure."""
    triggers = tuple(triggers)
    if is_postgres:
        by_name = {}
        for trigger in triggers:
            by_name.setdefault(f"{trigger.qualified_table}.{trigger.name}", []).append(trigger)
        routine_names = {f"{schema}.{name}" for schema, name in routines}
    else:
        by_name = {}
        for trigger in triggers:
            by_name.setdefault(_folded(trigger.schema, trigger.name), []).append(trigger)
        routine_names = {_folded(schema, name) for schema, name in routines}

    status: dict[tuple[str, str], str] = {}
    source_off: dict[tuple[str, str], str] = {}
    enable: list[str] = []
    matched: set[tuple[str, str, str]] = set()
    for group in groups:
        if not group.checked:
            continue
        for name in group.names:
            if group.kind == _TRIGGER:
                if is_postgres:
                    hits = by_name.get(name, [])
                else:
                    schema, _dot, trigger_name = name.partition(".")
                    hits = by_name.get(_folded(schema, trigger_name), [])
                matched.update(_trigger_key(trigger) for trigger in hits)
                # Every match that does not fire gets its ENABLE, whatever the name's status:
                # a MySQL name matched on several tables reads "enabled" when one fires, and
                # the others may be the ones disabled for the load or CDC.
                if not group.source_off:
                    enable.extend(
                        alter_trigger_statement(trigger, "ENABLE")
                        for trigger in hits
                        if not trigger.fires
                    )
                statuses = source_off if group.source_off else status
                if not hits:
                    statuses[(group.kind, name)] = STATUS_MISSING
                elif any(trigger.fires for trigger in hits):
                    statuses[(group.kind, name)] = STATUS_ENABLED
                else:
                    replica_only = all(trigger.enabled == "R" for trigger in hits)
                    statuses[(group.kind, name)] = (
                        STATUS_REPLICA if replica_only else STATUS_DISABLED
                    )
            else:
                if is_postgres:
                    found = name.split("(", 1)[0] in routine_names
                else:
                    schema, _dot, routine_name = name.partition(".")
                    found = _folded(schema, routine_name) in routine_names
                status[(group.kind, name)] = STATUS_FOUND if found else STATUS_MISSING

    selected = {
        (pg_stored_name(schema), pg_stored_name(table))
        for schema, dot, table in (str(name).partition(".") for name in selected_tables or ())
        if dot
    }
    also_disabled = [
        alter_trigger_statement(trigger, "ENABLE")
        for trigger in triggers
        if not trigger.fires
        and _trigger_key(trigger) not in matched
        and (not selected or (trigger.schema, trigger.table) in selected)
    ]
    return CutoverObjectsCheck(
        checked_at=now,
        status=status,
        enable_statements=_unique(enable),
        also_disabled=_unique(also_disabled),
        source_off=source_off,
    )


def has_objects_to_check(
    groups: "Iterable[CutoverObjectGroup]",
    *,
    selected_tables: "Optional[Collection[str]]" = None,
    inventory_tables: "Collection[str]" = (),
) -> bool:
    """Whether **Check Aurora DSQL** has anything to read: a checked group, or a migrated
    table (``selected_tables``, or ``inventory_tables`` when none is recorded). Pure."""
    return any(group.checked for group in groups) or bool(selected_tables or inventory_tables)


def _first_line(exc: BaseException) -> str:
    text = str(exc).strip().splitlines()
    return text[0] if text else type(exc).__name__


def read_cutover_objects_check(
    groups: "Iterable[CutoverObjectGroup]",
    *,
    connection_factory: Callable[[], Any],
    is_postgres: bool,
    selected_tables: "Optional[Collection[str]]" = None,
    inventory_tables: "Collection[str]" = (),
    now: Optional[datetime] = None,
) -> CutoverObjectsCheck:
    """**Check Aurora DSQL**: read the target's user triggers, then its routines (read-only,
    one connection each), and classify the checked groups (:func:`classify_target_objects`).

    The migrated tables are ``selected_tables`` (the recorded selection), or
    ``inventory_tables`` when none is recorded. Both reads bind one schema list: the checked
    names' schemas and the migrated tables' schemas, so a trigger disabled on a migrated
    table is found even where Evaluation listed no object; ``also_disabled`` keeps only the
    triggers on the migrated tables, never one on another table in a shared schema. With no
    checked group (none listed, or only aggregates and window functions) only the triggers
    are read, and with no migrated table either (:func:`has_objects_to_check`) nothing is
    and no connection is opened.

    Never raises: a failed read gives ``error`` (its first line) and an empty status."""
    stamp = now or datetime.now(timezone.utc)
    groups = tuple(groups)
    try:
        checked = [group for group in groups if group.checked]
        if not has_objects_to_check(
            groups, selected_tables=selected_tables, inventory_tables=inventory_tables
        ):
            return CutoverObjectsCheck(
                checked_at=stamp, status={}, enable_statements=(), also_disabled=()
            )
        migrated = [str(table) for table in selected_tables or inventory_tables]
        schemas = {_schema_of(name) for group in checked for name in group.names}
        schemas.update(_schema_of(table) for table in migrated)
        schemas.discard("")
        triggers = target_user_triggers(schemas, connection_factory=connection_factory)
        routines = (
            target_routine_names(schemas, connection_factory=connection_factory)
            if checked
            else ()
        )
        return classify_target_objects(
            groups,
            triggers,
            routines,
            is_postgres=is_postgres,
            now=stamp,
            selected_tables=migrated,
        )
    except Exception as exc:  # noqa: BLE001 - the check never raises; the screen says why
        return CutoverObjectsCheck(
            checked_at=stamp,
            status={},
            enable_statements=(),
            also_disabled=(),
            error=_first_line(exc),
        )


__all__ = [
    "STATUS_DISABLED",
    "STATUS_ENABLED",
    "STATUS_FOUND",
    "STATUS_MISSING",
    "STATUS_REPLICA",
    "CutoverObjectGroup",
    "CutoverObjectsCheck",
    "classify_target_objects",
    "cutover_source_objects",
    "has_objects_to_check",
    "read_cutover_objects_check",
]
