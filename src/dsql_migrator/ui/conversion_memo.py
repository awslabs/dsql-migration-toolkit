# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""One session's schema conversion, converted once and read by every screen.

Converting a source schema takes seconds for hundreds of tables, and the screens after
Evaluation read the result on every render (Cut over also while it polls). The session's
Schema Conversion state holds one :class:`ConversionMemo`; Start over replaces it.

What the result depends on, and so what each lookup compares:

- the source inventory, by OBJECT: an Evaluation and a source refresh make a new one. It
  also holds the server settings and the time zone that the conversion reads;
- the source engine;
- the stored target DDL per object. A primary-key choice, a type edit and an AI DBA reply
  used as the target DDL are all stored there;
- the foreign-key toggle.

A stored DDL can change a table's primary key, and with it whether a MySQL view's GROUP BY
runs: a reader that shows the views' notes passes the stored DDL (``edits``).

The column exclusions are not an input: each reader applies them to the result.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from typing import Callable, Mapping, Optional

from dsql_migrator.core.converter import (
    SchemaConversionResult,
    SchemaConverter,
    TableConversion,
    TableKey,
    parse_target_column_names,
    parse_target_primary_key,
    primary_key_index,
    views_to_judge,
    without_foreign_keys,
)
from dsql_migrator.core.models import SourceInventory, SourceType
from dsql_migrator.ui.design import render_notice
from dsql_migrator.ui.schema_conversion_apply import (
    applied_table_conversions,
    applied_view_ddls,
)

_LOGGER = logging.getLogger(__name__)

# Up to this many source columns a render converts in place (a few hundred milliseconds on
# a small task): a "Preparing" notice would only flicker.
INLINE_CONVERSION_COLUMNS = 500
# A view's conversion costs about as much as this many table columns.
_COLUMNS_PER_VIEW = 20
# Up to this many views a render judges again in place after a primary key changed.
INLINE_VIEWS = 20

# How often a screen looks whether a conversion that another reader started has ended.
_CONVERSION_POLL_SECONDS = 0.25

# Why a step's Run button is off meanwhile.
CONVERSION_PREPARING_REASON = "Wait until the schema conversion is ready."


class ConversionMemo:
    """The last conversion of one session, and what the stored DDL makes of it.

    Read on the event loop and on job threads. An entry is one tuple swapped whole, so a
    reader never sees half of it; the lock only makes a second reader wait for a running
    conversion instead of starting another. The conversion objects are shared: a reader gets
    a fresh dict around them and must not change them.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        # (inventory, source_type, converter, result, error)
        self._converted: Optional[tuple] = None
        # (result, edits, their primary keys, the same with its views judged by those keys)
        self._judged: Optional[tuple] = None
        # (either of those, the same without its foreign keys)
        self._stripped: Optional[tuple] = None
        # (result, edits, preserve_foreign_keys, applied tables, applied view DDLs)
        self._applied: Optional[tuple] = None

    def _entry(self, inventory, source_type, converter) -> Optional[tuple]:
        entry = self._converted
        if (
            entry is not None
            and entry[0] is inventory
            and entry[1] == source_type
            and entry[2] is converter
        ):
            return entry
        return None

    def holds(
        self,
        inventory: SourceInventory,
        source_type: SourceType,
        converter: Optional[SchemaConverter] = None,
    ) -> bool:
        """Whether :meth:`conversion` answers for these inputs without converting."""
        return self._entry(inventory, source_type, converter) is not None

    def converting(self) -> bool:
        """Whether a conversion runs now, so that :meth:`conversion` may wait for it."""
        return self._lock.locked()

    def views_to_judge(
        self,
        inventory: SourceInventory,
        source_type: SourceType,
        edits: "Optional[Mapping[str, str]]",
    ) -> int:
        """How many views :meth:`conversion` converts again for ``edits``: those that read a
        table whose primary key they change. None before the first conversion, or where it
        failed."""
        converted = self._converted
        if converted is None or converted[3] is None:
            return 0
        if not edits or source_type is not SourceType.MYSQL or not inventory.views:
            return 0
        judged = self._judged
        if judged is not None and judged[1] == edits:
            return 0
        before = (
            judged[2] if judged is not None
            else primary_key_index(inventory.tables, inventory.views)
        )
        return len(views_to_judge(inventory.views, before, _edited_keys(inventory, dict(edits))))

    def _with_edited_keys(
        self,
        result: SchemaConversionResult,
        inventory: SourceInventory,
        edits: "Mapping[str, str]",
    ) -> SchemaConversionResult:
        def held() -> Optional[tuple]:
            judged = self._judged
            same = judged is not None and judged[0] is result and judged[1] == edits
            return judged if same else None

        entry = held()
        if entry is None:
            with self._lock:
                entry = held()
                if entry is None:
                    stored = dict(edits)  # a copy: a screen may store an edit while a job reads
                    keys = _edited_keys(inventory, stored)
                    last = self._judged
                    judged, before = (
                        (last[3], last[2]) if last is not None and last[0] is result else (result, None)
                    )
                    try:
                        judged = SchemaConverter(source_type=SourceType.MYSQL).with_primary_keys(
                            judged, inventory, keys, before
                        )
                    except Exception:  # noqa: BLE001 - only notes: the last ones stay
                        _LOGGER.exception("The views could not be judged by the edited primary keys")
                    entry = self._judged = (result, stored, keys, judged)
        return entry[3]

    def conversion(
        self,
        inventory: SourceInventory,
        source_type: SourceType,
        *,
        preserve_foreign_keys: bool = True,
        converter: Optional[SchemaConverter] = None,
        edits: "Optional[Mapping[str, str]]" = None,
    ) -> SchemaConversionResult:
        """The conversion of ``inventory``. ``converter`` is an injected one (tests). With
        ``edits`` (the stored DDL per object), each MySQL view has the notes the primary keys
        they give the tables call for; no DDL differs.

        Raises what the converter raised, also on a later read of the same inputs: a screen
        that waited for this conversion then meets the error where it reads the result.
        """
        entry = self._entry(inventory, source_type, converter)
        if entry is None:
            with self._lock:
                entry = self._entry(inventory, source_type, converter)
                if entry is None:
                    # Never two schemas in memory.
                    self._converted = self._stripped = self._judged = self._applied = None
                    result = error = None
                    try:
                        result = (converter or SchemaConverter(source_type=source_type)).convert(
                            inventory
                        )
                        # The first Data Migration render reads these of every table. They
                        # are kept per DDL, so parse them here: a large schema is in a worker.
                        for table in result.tables:
                            parse_target_column_names(table.target_ddl)
                            parse_target_primary_key(table.target_ddl)
                    except Exception as exc:  # noqa: BLE001 - raised to every reader below
                        _LOGGER.exception("The source schema could not be converted")
                        error = exc
                    entry = self._converted = (inventory, source_type, converter, result, error)
        if entry[4] is not None:
            raise entry[4].with_traceback(None)
        result = entry[3]
        if edits and source_type is SourceType.MYSQL and inventory.views:
            result = self._with_edited_keys(result, inventory, edits)
        if preserve_foreign_keys:
            return result
        stripped = self._stripped
        if stripped is None or stripped[0] is not result:
            stripped = self._stripped = (
                result, without_foreign_keys(result, inventory, source_type)
            )
        return stripped[1]

    def applied(
        self,
        inventory: SourceInventory,
        source_type: SourceType,
        edits: "Optional[Mapping[str, str]]",
        *,
        preserve_foreign_keys: bool = True,
    ) -> "tuple[SchemaConversionResult, dict[str, TableConversion], dict[str, str]]":
        """``(conversion, applied conversion per table, applied DDL per view)``: the
        conversion with the stored DDL (``edits``) and the foreign-key toggle."""
        result = self.conversion(inventory, source_type)
        edits = dict(edits or {})  # a copy: a screen may store an edit while a job reads
        preserve = bool(preserve_foreign_keys)
        entry = self._applied
        if (
            entry is None
            or entry[0] is not result
            or entry[1] != edits
            or entry[2] != preserve
        ):
            entry = self._applied = (
                result,
                edits,
                preserve,
                applied_table_conversions(result, edits, preserve_foreign_keys=preserve),
                applied_view_ddls(result, edits),
            )
        return result, dict(entry[3]), dict(entry[4])


def _edited_keys(inventory: SourceInventory, edits: "Mapping[str, str]") -> "dict[str, TableKey]":
    from dsql_migrator.ui.query_playground import query_primary_keys

    return {key.name: key for key in query_primary_keys(inventory.tables, inventory.views, edits)}


def conversion_memo(conv_state: object) -> ConversionMemo:
    """The session's memo, or an empty one for a stand-in state without it."""
    return getattr(conv_state, "conversion_memo", None) or ConversionMemo()


def conversion_pending(
    conv_state: object,
    inventory: Optional[SourceInventory],
    source_type: SourceType,
    converter: Optional[SchemaConverter] = None,
    edits: "Optional[Mapping[str, str]]" = None,
) -> bool:
    """Whether reading the session's conversion on the event loop would stop every page:
    it is not converted yet, and the schema is large or another conversion runs -- or, for a
    reader that passes ``edits``, they change the primary key that many views are judged by."""
    memo = getattr(conv_state, "conversion_memo", None)
    if memo is None or inventory is None:
        return False
    if memo.holds(inventory, source_type, converter):
        views = memo.views_to_judge(inventory, source_type, edits)
        return views > INLINE_VIEWS or views > 0 and memo.converting()
    if memo.converting():  # the read would wait for that conversion, of any size
        return True
    columns = sum(len(table.columns) for table in inventory.tables)
    return columns + _COLUMNS_PER_VIEW * len(inventory.views) > INLINE_CONVERSION_COLUMNS


def render_conversion_wait(
    ui,
    refresh: Callable[[], None],
    conv_state: object,
    inventory: Optional[SourceInventory],
    source_type: SourceType,
    converter: Optional[SchemaConverter] = None,
    edits: "Optional[Mapping[str, str]]" = None,
) -> bool:
    """Whether the screen has to wait for the session's first conversion, or, with ``edits``,
    for the views to be judged by the primary keys they changed.

    ``True``: a notice is drawn in the screen's place, the conversion runs in a worker, and
    ``refresh`` draws the screen when it is ready. ``False`` (converted already, or small
    enough to convert in place): the screen goes on."""
    if not conversion_pending(conv_state, inventory, source_type, converter, edits):
        return False
    memo = conv_state.conversion_memo
    if memo.holds(inventory, source_type, converter):
        doing = (
            f"The tool is checking {memo.views_to_judge(inventory, source_type, edits):,} views "
            "with a GROUP BY against the changed primary keys."
        )
    else:
        doing = (
            f"The tool is converting {len(inventory.tables):,} tables and "
            f"{len(inventory.views):,} views. For a large schema this can take a "
            "minute or more."
        )
    render_notice(
        ui,
        tone="info",
        busy=True,
        header="Preparing the schema conversion",
        body=(
            f"{doing} This screen shows its content when the conversion is ready. "
            "You can use the other steps meanwhile."
        ),
    )

    async def _convert() -> None:
        from nicegui import run

        # Wait here, not in a worker: every visit to a waiting screen would hold one of the
        # few workers until the running conversion ends.
        while memo.converting():
            await asyncio.sleep(_CONVERSION_POLL_SECONDS)
        try:
            await run.io_bound(
                memo.conversion, inventory, source_type, converter=converter, edits=edits
            )
        except Exception:  # noqa: BLE001 - kept in the memo: the screen meets it at its read
            pass
        # Leaving this screen deletes the timer: do not draw the next one again. (io_bound
        # returns when its task is canceled, so this line is reached then, too.)
        if getattr(timer, "is_deleted", False) is not True:
            refresh()

    timer = ui.timer(0.05, _convert, once=True)
    return True
