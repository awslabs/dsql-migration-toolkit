# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The UNIQUE indexes Cut over checks before the repoint (NiceGUI-free).

A UNIQUE index is a constraint of the source. Aurora DSQL accepts duplicates while one is
missing or still builds. One whose build failed is not valid: it refuses new duplicates, but
the loaded ones stay, no query uses it and ON CONFLICT on its columns fails (42P10; measured
on a live cluster, 2026-12-28). Validation compares rows, so it cannot tell. Cut
over reads the catalog itself instead of a Full Load's record of its builds: an index Schema
Conversion created is in no record.

:func:`read_cutover_index_check` reads the UNIQUE indexes of the migrated tables (the primary
keys' left out) and compares them with the ``CREATE UNIQUE INDEX`` statements of the applied
conversion. It never raises. A missing one is a warning, not an error: the user may have
dropped it on purpose.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, Optional, Sequence

from dsql_migrator.core.pg_names import pg_stored_name
from dsql_migrator.core.target_introspector import (
    INDEX_BUILDING,
    INDEX_VALID,
    target_unique_indexes,
)
from dsql_migrator.ui.data_migration._foreign_keys import _stored_index_name
from dsql_migrator.ui.data_migration._full_load_engine import _UNIQUE_INDEX_DDL_RE


@dataclass(frozen=True)
class CutoverIndexCheck:
    """What Aurora DSQL has of the UNIQUE indexes, read at ``checked_at``.

    ``valid`` counts the ones in place. The others are named ``schema.table.index``:
    ``building``, ``not_valid`` (its build ended without it) and ``missing`` (in the applied
    conversion, not on the table). ``statements`` create the last two again. ``error`` is the
    first line of a failed read; nothing else is set then."""

    checked_at: datetime
    valid: int = 0
    building: "tuple[str, ...]" = ()
    not_valid: "tuple[str, ...]" = ()
    missing: "tuple[str, ...]" = ()
    statements: "tuple[str, ...]" = ()
    error: Optional[str] = None

    @property
    def total(self) -> int:
        return self.valid + len(self.building) + len(self.not_valid) + len(self.missing)

    @property
    def settled(self) -> bool:
        """Whether reading again later cannot change it by itself: read, and none builds."""
        return self.error is None and not self.building


def _statement(ddl: str) -> str:
    return ddl.strip().rstrip(";") + ";"


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def read_cutover_index_check(
    inputs: "Callable[[], tuple[Sequence[str], Mapping[str, Sequence[str]]]]",
    *,
    connection_factory: Callable[[], Any],
    now: Optional[datetime] = None,
) -> CutoverIndexCheck:
    """Read the UNIQUE indexes of the migrated tables on Aurora DSQL and sort them (read-only,
    one connection). ``inputs`` gives the tables and each one's ``CREATE INDEX`` statements in
    the applied conversion; it is called here, off the event loop. Never raises."""
    stamp = now or datetime.now(timezone.utc)
    try:
        tables, index_ddls = inputs()
        found = target_unique_indexes(tables, connection_factory=connection_factory)
        valid = 0
        building: list[str] = []
        not_valid: list[str] = []
        missing: list[str] = []
        statements: list[str] = []
        for table in tables:
            on_target = found.get(table, {})
            ddl_of = {
                index: str(ddl)
                for ddl in index_ddls.get(table, ())
                if _UNIQUE_INDEX_DDL_RE.match(str(ddl)) and (index := _stored_index_name(ddl))
            }
            for index, state in on_target.items():
                name = f"{table}.{index}"
                if state == INDEX_VALID:
                    valid += 1
                elif state == INDEX_BUILDING:
                    building.append(name)
                else:
                    not_valid.append(name)
                    schema = pg_stored_name(table.partition(".")[0])
                    statements.append(f"DROP INDEX {_quoted(schema)}.{_quoted(index)};")
                    if index in ddl_of:
                        statements.append(_statement(ddl_of[index]))
            # A name with no schema is not read, so nothing is known of its indexes.
            for index, ddl in ddl_of.items() if "." in table else ():
                if index not in on_target:
                    missing.append(f"{table}.{index}")
                    statements.append(_statement(ddl))
        return CutoverIndexCheck(
            checked_at=stamp,
            valid=valid,
            building=tuple(sorted(building)),
            not_valid=tuple(sorted(not_valid)),
            missing=tuple(sorted(missing)),
            statements=tuple(statements),
        )
    except Exception as exc:  # noqa: BLE001 - the check never raises; the screen says why
        lines = str(exc).strip().splitlines()
        return CutoverIndexCheck(
            checked_at=stamp, error=lines[0] if lines else type(exc).__name__
        )


__all__ = ["CutoverIndexCheck", "read_cutover_index_check"]
