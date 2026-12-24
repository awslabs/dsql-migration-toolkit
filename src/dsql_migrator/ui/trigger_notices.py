# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The texts and DDL of the target-trigger warnings (NiceGUI-free).

Aurora DSQL runs triggers, so a trigger on a target table fires on the rows Full Load writes
and on the changes CDC applies (it does again what the copied rows already hold), and a
``DROP TABLE`` drops it with nothing to re-create it -- as a ``DROP VIEW`` does a trigger on a
view that a Replace or a Drop & reload re-creates. The Full Load, Start CDC and Replace
confirmations, the Full Load and CDC jobs' activity-log lines, the Cut over check and
Validation's line on a table whose CHECKSUM differs say so with the texts built here, from
the triggers :func:`~dsql_migrator.core.target_introspector.target_triggers` read.

Only an 'O' (enabled) or 'A' (always) trigger fires: an 'R' (replica only) one never does on
Aurora DSQL (a session cannot leave the 'origin' replication role, verified live), and a 'D'
one is disabled. :func:`firing_triggers` also keeps only the triggers on the events the
writer's statements fire (``TargetTrigger.fires_on_load`` / ``fires_on_cdc``): the load only
inserts, and the CDC sink upserts and deletes.

Imports no NiceGUI, so Schema Conversion and the Data Migration package both import it at
their top level without the package-init cycle a ``ui.data_migration`` import would close.
"""

from __future__ import annotations

import logging
from typing import Callable, Iterable, Mapping, Optional, Sequence

from dsql_migrator.core import batched_import
from dsql_migrator.core.pg_names import pg_fold_unquoted, pg_quote_if_needed, pg_stored_name
from dsql_migrator.core.target_introspector import TargetTrigger

_LOGGER = logging.getLogger(__name__)

# The most trigger names a sentence spells out before "and N more" (the statements and the
# definitions always hold every one).
_NAMES_SHOWN = 6

_VERBS = ("DISABLE", "ENABLE")
_WRITERS = ("load", "cdc")

# How a trigger that is not enabled is marked in a list of names.
_STATE_MARKS = {"D": " (disabled)", "R": " (replica only)"}

_ONE_AT_A_TIME = (
    "one statement at a time outside an explicit transaction (Aurora DSQL runs one DDL "
    "statement per transaction)"
)

# A dropped trigger is re-created from its definition, which carries no enable state.
DISABLED_RECREATED_SENTENCE = (
    "A disabled or replica-only trigger is created enabled from its definition: disable it "
    "again only if it was off for a reason other than this migration."
)


def _recreate_when(cdc_migration: bool) -> str:
    """When a trigger a load dropped (or one enabled again) is re-created: after the load,
    or for a CDC migration at cut over, after CDC's final drain (CDC's writes fire it too)."""
    return "at cut over, after CDC's final drain" if cdc_migration else "after the load"


def _row_limit() -> str:
    # Read when the text is built: Aurora DSQL's rows-per-transaction limit the batches and
    # the sink's chunks are held to.
    return f"{batched_import.MAX_BATCH_ROWS:,}"


def _unique(triggers: Iterable[TargetTrigger]) -> "tuple[TargetTrigger, ...]":
    """Each trigger once (two names asked for can be stored as one table), by schema, table
    and name."""
    seen: dict[tuple[str, str, str], TargetTrigger] = {}
    for trigger in triggers:
        seen.setdefault((trigger.schema, trigger.table, trigger.name), trigger)
    return tuple(seen[key] for key in sorted(seen))


def _check_writer(writer: str) -> None:
    if writer not in _WRITERS:
        raise ValueError(f"writer must be one of {_WRITERS}, not {writer!r}")


def relations_text(on_table: bool, on_view: bool) -> str:
    """``"tables"``, ``"views"`` or ``"tables and views"``: what a list of triggers sits on.
    A drop that re-creates a view (a Replace of it, or a Drop & reload of a table it reads)
    takes the view's triggers too."""
    if on_view:
        return "tables and views" if on_table else "views"
    return "tables"


def _split_on_views(
    dropped: Iterable[TargetTrigger], on_views: Iterable[TargetTrigger]
) -> "tuple[tuple[TargetTrigger, ...], bool, bool]":
    """Every trigger of ``dropped`` and ``on_views`` once, and whether one is on a table and
    one on a view."""
    views = _unique(on_views)
    unique = _unique((*dropped, *views))
    on_view = {(t.schema, t.table, t.name) for t in views}
    return (
        unique,
        any((t.schema, t.table, t.name) not in on_view for t in unique),
        bool(views),
    )


def view_names(view_ddls: Iterable[str]) -> "list[str]":
    """The ``schema.view`` each ``CREATE VIEW`` of ``view_ddls`` creates (a bare name is
    public's, where Aurora DSQL creates it), in order: the names whose triggers its
    ``DROP VIEW`` takes. A statement that creates no view is skipped."""
    from dsql_migrator.core.schema_applier import SchemaApplyError, parse_create_object

    names: dict[str, None] = {}
    for ddl in view_ddls:
        try:
            name, kind = parse_create_object(ddl)
        except SchemaApplyError:
            continue
        if kind != "VIEW" or not name:
            continue
        names.setdefault(name if "." in name else f"public.{name}", None)
    return list(names)


def _stored_parts(name: str) -> "Optional[tuple[str, str]]":
    """``schema.name`` as the catalog stores it (each part cut to 63 bytes); None for a bare
    name."""
    schema, _dot, relation = str(name).partition(".")
    if not (schema and relation):
        return None
    return pg_stored_name(schema), pg_stored_name(relation)


def folded_view_copies(
    views: Iterable[str], *, own_views: Iterable[str] = (), tables: Iterable[str] = ()
) -> "dict[str, str]":
    """``{copy: view}``: the lower-case name under which an earlier version, which created
    views unquoted, may have left a copy of each of ``views``. A drop of the view drops that
    copy too, and its triggers with it. Compared as the catalog stores the names; a name
    that is one of the source's own views (``own_views``) or one of the migration's
    ``tables`` is no copy, as is that of a view already in lower case. Pure: whether the
    copy is there is for the trigger read to say (:func:`keep_view_copies`)."""
    taken = {_stored_parts(name) for name in (*own_views, *tables)}
    copies: dict[str, str] = {}
    for view in views:
        stored = _stored_parts(view)
        if stored is None:
            continue
        folded = (pg_fold_unquoted(stored[0]), pg_fold_unquoted(stored[1]))
        if folded != stored and folded not in taken:
            copies.setdefault(".".join(folded), view)
    return copies


def keep_view_copies(
    found: "Mapping[str, Iterable[TargetTrigger]]", copies: "Mapping[str, str]"
) -> "Mapping[str, Iterable[TargetTrigger]]":
    """``found`` without the triggers under a name of ``copies``
    (:func:`folded_view_copies`) that are not on a view: a table of that name is not the
    view's copy, and the drop leaves it alone."""
    if not any(name in copies for name in found):
        return found
    kept: dict = {}
    for name, listed in found.items():
        if name in copies:
            listed = tuple(trigger for trigger in listed if trigger.relkind == "v")
            if not listed:
                continue
        kept[name] = listed
    return kept


def _copy_names_text(
    triggers: Iterable[TargetTrigger],
    view_copies: "Optional[Mapping[str, str]]",
    *,
    shown: int = _NAMES_SHOWN,
) -> str:
    """``app."V_a" for app.v_a, …``: the view's own name for each lower-case copy
    (``view_copies``: ``{copy: view}``) one of ``triggers`` is on, at most ``shown`` of them;
    ``""`` when none is."""
    copies = view_copies or {}
    pairs = []
    for copy in dict.fromkeys(trigger.qualified_table for trigger in triggers):
        stored = _stored_parts(copies[copy]) if copy in copies else None
        if stored is not None:
            own = ".".join(pg_quote_if_needed(part) for part in stored)
            pairs.append(f"{own} for {copy}")
    more = len(pairs) - shown
    return ", ".join(pairs[:shown]) + (f" and {more} more" if more > 0 else "")


def _copy_definition_sentence(
    triggers: Iterable[TargetTrigger], view_copies: "Optional[Mapping[str, str]]"
) -> str:
    """What a list of definitions adds when one of ``triggers`` is on a view's lower-case
    copy (``view_copies``: ``{copy: view}``): its CREATE TRIGGER names a relation nothing
    re-creates. ``""`` otherwise. Starts with a space."""
    listed = _copy_names_text(triggers, view_copies)
    if not listed:
        return ""
    return (
        " A definition on a view's lower-case copy, which an earlier version left, does not "
        "run as it is, because nothing re-creates the copy: after ON, write the view's own "
        f"name ({listed})."
    )


class ViewsDroppedWith:
    """The views a Drop & reload of some tables drops and re-creates with them, from the
    applied view DDLs (``{view: CREATE VIEW}``): each view that reads one of the tables, and
    each view over such a view (the reload's pre-drop selection,
    :func:`~dsql_migrator.core.column_exclusion.views_referencing`), by name
    (:func:`view_names`), less the names in ``exclude`` (the tables), and beside each the
    lower-case copy an earlier version may have left of it (:func:`folded_view_copies`;
    ``own_views`` are the source's views), which the same drop takes.

    Built on the event loop at no cost; its passes over the views run where it is first
    asked, off the event loop (:func:`read_triggers_with_views`): :meth:`names` reads each
    ``CREATE VIEW``'s name, and the first call scans every view body once into an index
    (:func:`~dsql_migrator.core.column_exclusion.view_reads_index`) that a later call only
    follows, so a dialog's re-render costs no pass over the views. Advisory: what cannot be
    resolved is no view (the tables' triggers are still listed)."""

    def __init__(
        self,
        view_ddls: "Mapping[str, str]",
        *,
        exclude: Iterable[str] = (),
        own_views: Iterable[str] = (),
    ):
        self._ddls = dict(view_ddls or {})
        self._exclude = frozenset(exclude)
        self._own_views = tuple(own_views)
        self._copies: "Optional[dict[str, str]]" = None
        self._named: "Optional[dict[str, str]]" = None
        self._index: "Optional[dict[str, list[str]]]" = None

    def _names_by_view(self) -> "dict[str, str]":
        if self._named is None:
            named: dict[str, str] = {}
            try:
                for view, ddl in self._ddls.items():
                    for name in view_names([ddl]):
                        if name not in self._exclude:
                            named[view] = name
            except Exception:  # noqa: BLE001 - advisory: no view
                _LOGGER.warning("Could not read the applied views' names", exc_info=True)
                named = {}
            self._named = named
        return self._named

    def names(self) -> "list[str]":
        """Every applied view's name, then the copies' (:meth:`copies`): what a trigger read
        asks for before any body is scanned. One pass over the views' heads."""
        return list(dict.fromkeys([*self._names_by_view().values(), *self.copies()]))

    def copies(self, views: "Optional[Iterable[str]]" = None) -> "dict[str, str]":
        """``{copy: view}`` of ``views``, or of every applied view
        (:func:`folded_view_copies`). Of the views a drop takes, not picked from every
        view's: two views whose names differ only in case share one copy."""
        named = self._names_by_view()
        if views is None and self._copies is not None:
            return self._copies
        found = folded_view_copies(
            named.values() if views is None else views,
            own_views=[*self._own_views, *self._ddls, *named.values()],
            tables=self._exclude,
        )
        if views is None:
            self._copies = found
        return found

    def __call__(self, tables: Iterable[str]) -> "list[str]":
        """The names of the views a drop of ``tables`` takes, then their copies'."""
        tables = frozenset(tables)
        named = self._names_by_view()
        if not named or not tables:
            return []
        from dsql_migrator.core.column_exclusion import view_reads_index, views_reading

        try:
            if self._index is None:
                self._index = view_reads_index(self._ddls)
            taken = views_reading(self._index, tables)
        except Exception:  # noqa: BLE001 - advisory: the tables' triggers still show
            _LOGGER.warning("Could not resolve the views a reload re-creates", exc_info=True)
            return []
        names = dict.fromkeys(named[view] for view in taken if view in named)
        return [*names, *self.copies(names)]


def views_dropped_with(view_ddls: "Mapping[str, str]", tables: Iterable[str]) -> "list[str]":
    """The views a Drop & reload of ``tables`` drops and re-creates, by name
    (:class:`ViewsDroppedWith` over the applied view DDLs ``view_ddls``, by view name)."""
    return ViewsDroppedWith(view_ddls)(tables)


def read_triggers_with_views(
    read: "Callable[[list[str]], object]",
    tables: Iterable[str],
    views: "Optional[ViewsDroppedWith]",
) -> object:
    """``read`` (ONE trigger read: ``{table or view: (TargetTrigger, ...)}``) over ``tables``
    and every applied view ``views`` names, kept to the tables and to the views a drop of
    ``tables`` takes (``views(tables)``). The views' names come from each ``CREATE VIEW``'s
    head; their bodies are scanned only when the read found a trigger on a view, which is
    rare, and the read stays one catalog query. Blocking: run it off the event loop. What
    ``read`` raises, or returns that is not a read (None: it failed), is passed on as is."""
    tables = list(tables)
    asked = set(tables)
    extra = [] if views is None else [name for name in views.names() if name not in asked]
    found = read([*tables, *extra])
    if not extra or not isinstance(found, dict):
        return found
    found = keep_view_copies(found, views.copies())
    if not any(found.get(v) for v in extra):
        return found
    taken = set(views(tables))
    return {name: listed for name, listed in found.items() if name in asked or name in taken}


def alter_trigger_statement(trigger: TargetTrigger, verb: str) -> str:
    """``ALTER TABLE <schema>.<table> <verb> TRIGGER <name>;``, each name quoted only where
    PostgreSQL needs it (an upper-case letter, a space, a reserved word). ``verb`` is
    ``"DISABLE"`` or ``"ENABLE"``. The one statement text every screen shows."""
    if verb not in _VERBS:
        raise ValueError(f"verb must be one of {_VERBS}, not {verb!r}")
    return (
        f"ALTER TABLE {pg_quote_if_needed(trigger.schema)}.{pg_quote_if_needed(trigger.table)} "
        f"{verb} TRIGGER {pg_quote_if_needed(trigger.name)};"
    )


def trigger_names_text(triggers: Iterable[TargetTrigger], *, shown: int = _NAMES_SHOWN) -> str:
    """``orders_audit on app.orders, … and legacy on app.items (disabled)``: at most
    ``shown`` (:data:`_NAMES_SHOWN`) names, then ``and N more``. A disabled or replica-only
    trigger is marked so."""
    return capped_names_text(
        [
            f"{trigger.name} on {trigger.qualified_table}{state_mark(trigger)}"
            for trigger in _unique(triggers)
        ],
        shown=shown,
    )


def state_mark(trigger: TargetTrigger) -> str:
    """`` (disabled)`` or `` (replica only)`` after a trigger that does not fire, else ``""``."""
    return _STATE_MARKS.get(trigger.enabled, "")


def capped_names_text(every: "Sequence[str]", *, shown: int = _NAMES_SHOWN) -> str:
    """``a, b and c``: at most ``shown`` of the names, then ``and N more``."""
    names = list(every[:shown])
    more = len(every) - len(names)
    if more:
        return f"{', '.join(names)} and {more} more"
    if len(names) <= 1:
        return "".join(names)
    return f"{', '.join(names[:-1])} and {names[-1]}"


def disable_statements(triggers: Iterable[TargetTrigger]) -> str:
    """The ``ALTER TABLE … DISABLE TRIGGER …;`` of every trigger, one per line (never
    capped)."""
    return "\n".join(alter_trigger_statement(trigger, "DISABLE") for trigger in _unique(triggers))


def definitions_text(triggers: Iterable[TargetTrigger]) -> str:
    """The ``CREATE TRIGGER`` of every trigger (its ``pg_get_triggerdef``), one per line, each
    ending in one ``;``."""
    lines = []
    for trigger in _unique(triggers):
        definition = trigger.definition.strip().rstrip(";").rstrip()
        if definition:
            lines.append(f"{definition};")
    return "\n".join(lines)


def firing_triggers(
    triggers: Iterable[TargetTrigger], *, writer: str
) -> "tuple[TargetTrigger, ...]":
    """The triggers the writer's statements fire: enabled ('O' or 'A'; never 'D' or 'R') on
    an event it writes -- INSERT for the load (``"load"``: a plain INSERT, never
    ``ON CONFLICT DO UPDATE``), INSERT, UPDATE or DELETE for the CDC sink (``"cdc"``: its
    upsert and its DELETE)."""
    _check_writer(writer)
    if writer == "load":
        return tuple(trigger for trigger in _unique(triggers) if trigger.fires_on_load)
    return tuple(trigger for trigger in _unique(triggers) if trigger.fires_on_cdc)


def _cdc_fired_by(firing: "tuple[TargetTrigger, ...]") -> "tuple[str, str]":
    """What the sink applies that fires ``firing``, and the parenthesis that says which of its
    statements fires which: ``("every change", " (its upsert fires the INSERT and the UPDATE
    triggers…)")``, or ``("every delete", "")`` when each of them fires only on DELETE."""
    if not any(trigger.fires_on_upsert for trigger in firing):
        return "every delete", ""
    deletes = (
        ", and a delete fires the DELETE ones"
        if any(trigger.fires_on_delete for trigger in firing)
        else ""
    )
    return "every change", f" (its upsert fires the INSERT and the UPDATE triggers{deletes})"


def firing_notice(
    triggers: Iterable[TargetTrigger], *, writer: str, cdc_migration: bool
) -> "Optional[tuple[str, str, str]]":
    """``(header, body, statements)`` of the warning about the triggers the load
    (``writer="load"``) or CDC (``"cdc"``) fires, with the DISABLE statement of each; None
    when none of ``triggers`` fires (:func:`firing_triggers`). ``cdc_migration`` (a Full
    load + CDC run) moves the load's re-enable to cut over; CDC's always is."""
    firing = firing_triggers(triggers, writer=writer)
    if not firing:
        return None
    one = len(firing) == 1
    names = trigger_names_text(firing)
    it, fires = ("it", "fires") if one else ("them", "fire")
    statement = "the statement" if one else "the statements"
    limit = _row_limit()
    if writer == "load":
        header = (
            "1 enabled trigger on a table this load writes"
            if one
            else f"{len(firing)} enabled triggers on tables this load writes"
        )
        enable_again = (
            f"Enable {it} again at cut over, after CDC's final drain: CDC's writes fire {it} too."
            if cdc_migration
            else f"Enable {it} again after the load (ALTER TABLE … ENABLE TRIGGER …)."
        )
        body = (
            f"{names} {fires} as the load writes each row. The copied rows already hold what "
            "the source's triggers did, so a trigger that fires on them does it again, and a "
            "row it changes no longer matches the source in Validation's CHECKSUM. "
            f"Its own writes count toward each batch's {limit}-row transaction, so a trigger "
            "that writes a row for each row can push a batch past that limit, and the load "
            "then splits the batch into smaller transactions (slower). "
            f"Disable {it} before you start: run {statement} below on Aurora DSQL, "
            f"{_ONE_AT_A_TIME}. {enable_again}"
        )
    else:
        header = (
            "1 enabled trigger on a table CDC writes"
            if one
            else f"{len(firing)} enabled triggers on tables CDC writes"
        )
        applied, which = _cdc_fired_by(firing)
        body = (
            f"{names} {fires} on {applied} the sink applies{which}. The changes CDC streams "
            "already hold what the source's triggers did, so a trigger that fires on them does "
            f"it again, and its own writes count toward each chunk's {limit}-row transaction. "
            f"Disable {it} before you start CDC: run {statement} below on Aurora DSQL, "
            f"{_ONE_AT_A_TIME}, and enable {it} again at cut over, after the final drain."
        )
    return header, body, disable_statements(firing)


def dropped_notice(
    dropped: Iterable[TargetTrigger],
    *,
    cdc_migration: bool,
    on_views: Iterable[TargetTrigger] = (),
    view_copies: "Optional[Mapping[str, str]]" = None,
) -> "Optional[tuple[str, str, str]]":
    """``(header, body, definitions)`` of the notice about the triggers this load drops with
    their tables (a Drop & reload or a recreate), and ``on_views`` with the views it drops
    and re-creates with them, whatever their state, with the ``CREATE TRIGGER`` of each;
    None when there are none. ``cdc_migration`` (a Full load + CDC run) moves the re-create
    to cut over. A definition on one of ``view_copies`` (:func:`folded_view_copies`) is said
    to need the view's own name."""
    unique, on_table, on_view = _split_on_views(dropped, on_views)
    if not unique:
        return None
    one = len(unique) == 1
    names = trigger_names_text(unique)
    when = _recreate_when(cdc_migration)
    if one:
        its = "its view" if on_view else "its table"
        header = f"1 trigger is dropped with {its}"
        body = (
            f"{names} is dropped when this load recreates {its}, and nothing re-creates "
            "it (its function is kept). Copy its definition below and run it on Aurora DSQL "
            f"{when}."
        )
    else:
        their = f"their {relations_text(on_table, on_view)}"
        header = f"{len(unique)} triggers are dropped with {their}"
        body = (
            f"{names} are dropped when this load recreates {their}, and nothing "
            "re-creates them (their functions are kept). Copy their definitions below and "
            f"run them on Aurora DSQL {when}."
        )
    if any(not trigger.fires for trigger in unique):
        body = f"{body} {DISABLED_RECREATED_SENTENCE}"
    body += _copy_definition_sentence(unique, view_copies)
    return header, body, definitions_text(unique)


def replace_triggers_sentence(
    triggers: "Optional[Mapping[str, Iterable[TargetTrigger]]]",
    *,
    views: Iterable[str] = (),
    replaces_table: bool = True,
    view_copies: "Optional[Mapping[str, str]]" = None,
) -> str:
    """What Schema Conversion's REPLACE confirmation adds about the triggers its
    ``DROP TABLE`` and ``DROP VIEW`` take: ``""`` when the replaced tables and views have
    none, the triggers (whatever their state) when ``triggers`` (``{table or view:
    (trigger, ...)}``) names some, and a generic sentence when the target's triggers could
    not be read (``None``), naming what is replaced: a table, a view (``replaces_table``
    False, ``views`` some) or either. ``views`` are the names among them that are views (the
    REPLACE re-creates them too, but not the copies of them, ``view_copies``:
    :func:`folded_view_copies`). Starts with a space."""
    views = frozenset(views)
    if triggers is None:
        if not views:
            replaced = "a replaced table"
        else:
            replaced = "a replaced table or view" if replaces_table else "a replaced view"
        return (
            f" Any trigger on {replaced} is dropped with it (the target's triggers "
            "could not be read)."
        )
    unique, on_table, on_view = _split_on_views(
        (trigger for name, listed in triggers.items() if name not in views for trigger in listed),
        (trigger for name, listed in triggers.items() if name in views for trigger in listed),
    )
    if not unique:
        return ""
    sentence = (
        f" It also drops the triggers on these {relations_text(on_table, on_view)}: "
        f"{trigger_names_text(unique)}. Their "
        "functions are kept, and nothing re-creates the triggers: copy their definitions below "
        "and run them after the data load (for a CDC migration, at cut over, after the final "
        "drain)."
    )
    if any(not trigger.fires for trigger in unique):
        sentence = f"{sentence} {DISABLED_RECREATED_SENTENCE}"
    return sentence + _copy_definition_sentence(unique, view_copies)


def conflict_triggers_sentence(
    triggers: "Optional[Mapping[str, Iterable[TargetTrigger]]]",
    *,
    view_copies: "Optional[Mapping[str, str]]" = None,
) -> str:
    """What Schema Conversion's Replace / Skip choice for one object that exists adds about
    the triggers Replace's ``DROP TABLE`` takes: ``""`` when its table has none, the triggers
    (whatever their state) when ``triggers`` (``{table: (trigger, ...)}``) names some, and a
    generic sentence when the target's triggers could not be read (``None``). A definition on
    one of ``view_copies`` (:func:`folded_view_copies`) is said to need the view's own name.
    Starts with a space."""
    if triggers is None:
        return " Any trigger on it is dropped with it (the target's triggers could not be read)."
    unique = _unique(trigger for listed in triggers.values() for trigger in listed)
    if not unique:
        return ""
    names = trigger_names_text(unique)
    if len(unique) == 1:
        sentence = (
            f" Replace also drops its trigger {names} (its function is kept), and nothing "
            "re-creates it: copy its definition below and run it after the data load (for a "
            "CDC migration, at cut over, after the final drain)."
        )
    else:
        sentence = (
            f" Replace also drops its triggers {names} (their functions are kept), and "
            "nothing re-creates them: copy their definitions below and run them after the "
            "data load (for a CDC migration, at cut over, after the final drain)."
        )
    if any(not trigger.fires for trigger in unique):
        sentence = f"{sentence} {DISABLED_RECREATED_SENTENCE}"
    return sentence + _copy_definition_sentence(unique, view_copies)


def _dropped_log_sentence(
    dropped: "tuple[TargetTrigger, ...]", *, when: str, shown: int, on_table: bool, on_view: bool
) -> str:
    """What the Full Load job's line says about the triggers on the tables (and the views)
    it drops and recreates: their names (no definition: those do not fit the line) and when
    to re-create them."""
    if len(dropped) == 1:
        return (
            f"1 trigger on a {'view' if on_view else 'table'} this load drops and recreates "
            "is dropped with it, and nothing re-creates it: "
            f"{trigger_names_text(dropped, shown=shown)}. Re-create it {when}."
        )
    return (
        f"{len(dropped)} triggers on {relations_text(on_table, on_view)} this load drops and "
        "recreates are dropped with them, and nothing re-creates them: "
        f"{trigger_names_text(dropped, shown=shown)}. Re-create them {when}."
    )


def trigger_log_detail(
    triggers: Iterable[TargetTrigger],
    *,
    writer: str,
    cdc_migration: bool,
    dropped: Iterable[TargetTrigger] = (),
    dropped_on_views: Iterable[TargetTrigger] = (),
    view_copies: "Optional[Mapping[str, str]]" = None,
) -> Optional[str]:
    """The one-line activity-log detail of the triggers the Full Load job (``"load"``) or
    the CDC job (``"cdc"``) fires (:func:`firing_triggers`), and, for the load, of the
    triggers ``dropped`` with the tables it drops and recreates, and ``dropped_on_views``
    with the views it drops and re-creates with them (whatever their state); naming at most
    :data:`_NAMES_SHOWN` in all (half each when the line has both). None when none fires
    and none is dropped. ``cdc_migration`` moves the load's re-enable and re-create to cut
    over; CDC's always is. A trigger on one of ``view_copies`` (:func:`folded_view_copies`)
    is said to need the view's own name."""
    firing = firing_triggers(triggers, writer=writer)
    lost, on_table, on_view = _split_on_views(dropped, dropped_on_views)
    if lost and writer != "load":
        raise ValueError("only the load drops tables")
    if not (firing or lost):
        return None
    shown = _NAMES_SHOWN // 2 if firing and lost else _NAMES_SHOWN
    one = len(firing) == 1
    names = trigger_names_text(firing, shown=shown)
    it, fires = ("it", "fires") if one else ("them", "fire")
    disable = f"Disable {it} (ALTER TABLE … DISABLE TRIGGER …, one statement at a time)"
    if writer == "load":
        when = _recreate_when(cdc_migration)
        sentences = []
        if firing:
            counted = (
                "1 enabled trigger on a table this load writes"
                if one
                else f"{len(firing)} enabled triggers on tables this load writes"
            )
            sentences.append(
                f"{counted} {fires} as the load writes each row: {names}. "
                f"{disable} and enable {it} again {when}."
            )
        if lost:
            sentences.append(
                _dropped_log_sentence(
                    lost, when=when, shown=shown, on_table=on_table, on_view=on_view
                )
            )
            on_copies = _copy_names_text(lost, view_copies, shown=shown)
            if on_copies:
                sentences.append(
                    "A view's lower-case copy, which an earlier version left, is not "
                    f"re-created: create its trigger on the view's own name ({on_copies})."
                )
        return " ".join(sentences)
    counted = (
        "1 enabled trigger on a table CDC writes"
        if one
        else f"{len(firing)} enabled triggers on tables CDC writes"
    )
    applied, _which = _cdc_fired_by(firing)
    return (
        f"{counted} {fires} on {applied} the sink applies: {names}. "
        f"{disable} and enable {it} at cut over, after the final drain."
    )


def checksum_trigger_reason(
    triggers: Iterable[TargetTrigger],
    *,
    cdc_migration: bool,
    cdc_only: bool = False,
    full_load_record: bool = True,
) -> Optional[str]:
    """What Validation adds to a table whose row counts match but CHECKSUM differs when
    Aurora DSQL has triggers on it (whatever their state): their names and what to do -- for
    a CDC migration (``cdc_migration``: Full load + CDC or CDC only) stop CDC first, reload
    the table with Drop & reload, re-run Validation, then re-create the triggers the reload
    drops (:func:`_recreate_when`). CDC only (``cdc_only``) has no Full Load step, so it
    switches the migration type to Full load + CDC first; without a Full Load record
    (``full_load_record``) it has no table to reload on its own (no Reload specific tables),
    so it follows the How to recover card above instead. A likely cause, not a verdict.
    None without a trigger."""
    unique = _unique(triggers)
    if not unique:
        return None
    cdc_migration = cdc_migration or cdc_only
    one = len(unique) == 1
    them, drops = ("the trigger", "it") if one else ("the triggers", "them")
    writers = "the load or CDC" if cdc_migration else "the load"
    when = _recreate_when(cdc_migration)
    if cdc_only and not full_load_record:
        remedy = (
            f"follow How to recover above (its Drop & reload drops {drops}), then "
            f"re-create {them} {when}"
        )
    else:
        reload = (
            "reload this table on the Full Load step (Reload specific tables, choosing "
            "Drop & reload)"
        )
        if cdc_only:
            reload = (
                "switch the migration type to Full load + CDC (CDC only has no Full Load "
                f"step), {reload}"
            )
        if cdc_migration:
            reload = f"stop CDC first, {reload} and start CDC again"
        remedy = (
            f"{reload}, re-run Validation, then re-create {them} {when} "
            f"(the reload drops {drops})"
        )
    return (
        f"{'Trigger' if one else 'Triggers'} on Aurora DSQL: {trigger_names_text(unique)}. "
        f"A trigger enabled while {writers} wrote may have changed the copied rows: "
        f"{remedy}."
    )


__all__ = [
    "DISABLED_RECREATED_SENTENCE",
    "ViewsDroppedWith",
    "alter_trigger_statement",
    "capped_names_text",
    "checksum_trigger_reason",
    "conflict_triggers_sentence",
    "definitions_text",
    "disable_statements",
    "dropped_notice",
    "firing_notice",
    "firing_triggers",
    "folded_view_copies",
    "keep_view_copies",
    "read_triggers_with_views",
    "relations_text",
    "replace_triggers_sentence",
    "state_mark",
    "trigger_log_detail",
    "trigger_names_text",
    "view_names",
    "views_dropped_with",
]
