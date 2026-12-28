# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""PostgreSQL-source value conversion for Full Load.

Kept in its own module -- the twin of ``exporter_mysql.py``'s MySQL ``ValueConverter`` --
per the per-engine separation principle. A PostgreSQL source migrates to Aurora DSQL
(PostgreSQL-16 wire) via psycopg on BOTH ends, so value conversion is **pure
pass-through**: psycopg returns native Python types (``int``/``Decimal``/``float``/``str``/
``bool``/``bytes``/``uuid.UUID``/``date``/``time``/``datetime``/``timedelta``, and Python
``list`` for arrays) that bind straight back to the same PostgreSQL type on the DSQL
target with psycopg's default dumpers -- no conversion needed (unlike MySQL, which must
translate ``TINYINT(1)``->bool, ``BLOB``->bytea, ``DATETIME``->a naive wall clock, ``TIME``
timedelta->time, ``BIT`` bytes->int). The session is pinned to UTC
(``PostgresSourceDialect.engine_kwargs``) so ``timestamptz`` needs no normalization.

The types whose native psycopg round trip is NOT faithful -- ``json``/``jsonb`` (parsed to
a Python dict, losing a JSON literal ``null`` and paying a ``json.loads``/``json.dumps``
round trip), ``interval`` (loaded as a ``datetime.timedelta``, which collapses
months/years) and the date/time types, whose Python types cannot hold every value
PostgreSQL stores (``infinity``, a year past 9999, a ``time`` of ``24:00:00``) -- are
handled UPSTREAM on the READ, not here:
``PostgresSourceDialect.select_column_sql`` reads them via ``CAST(col AS text)`` so they
stream as their exact source text (a ``str``), which binds to the identical target column
as an unknown-typed literal (oid 0, the same path MySQL's JSON text uses) and the server
re-parses it. So by the time a value reaches this converter it is already a bind-ready
Python value, and the converter passes rows through unchanged.

The one exception is a number column whose target type was changed to ``boolean`` in Schema
Conversion: psycopg binds a 0/1 as ``smallint``, which Aurora DSQL refuses for a boolean
column (42804), so those columns' values become ``bool`` here.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Callable, Mapping, Optional, Sequence

from dsql_migrator.core.exporter_mysql import boolean_value
from dsql_migrator.core.models import TableDef


class PostgresValueConverter:
    """Pass-through value converter for a PostgreSQL source.

    Mirrors :class:`~dsql_migrator.core.exporter_mysql.ValueConverter`'s interface
    (``convert_row``/``row_converter``/``convert_value``) so the exporter uses either
    interchangeably via ``dialect.value_converter``. PostgreSQL->DSQL is psycopg-native on
    both ends, so no per-value translation is needed; json/jsonb is handled at the source
    connection (see the module docstring). ``target_types`` (column -> applied target type)
    names the number columns changed to ``boolean``, the only ones converted.
    """

    def __init__(
        self,
        table: TableDef,
        *,
        target_types: Optional[Mapping[str, str]] = None,
    ) -> None:
        self._table = table
        targets = target_types or {}
        self._boolean_columns = frozenset(
            column.name
            for column in table.columns
            if str(targets.get(column.name, "")).strip().lower() == "boolean"
            and (column.base_type or column.mysql_type).strip().lower() != "boolean"
        )

    def convert_value(self, column_name: str, value: object) -> object:
        """``value`` as it is (psycopg values bind natively to the DSQL target), except a
        number for a column changed to boolean. Text goes as it is: Aurora DSQL parses it."""
        if column_name in self._boolean_columns and isinstance(value, (int, float, Decimal)):
            return boolean_value(column_name, value)
        return value

    def convert_row(self, row: Mapping[str, object]) -> dict[str, object]:
        """A dict copy of ``row`` with the values :meth:`convert_value` gives."""
        if not self._boolean_columns:
            return dict(row)
        return {name: self.convert_value(name, value) for name, value in row.items()}

    def row_converter(
        self, names: Sequence[str]
    ) -> Callable[[Sequence[object]], dict[str, object]]:
        """The function :meth:`convert_row` is for a row whose values come in ``names``
        order (an SQLAlchemy ``Row``): the dict of ``names`` to its values (the keyset read's
        positional path, :func:`~dsql_migrator.core.exporter._page_reader`)."""
        names = tuple(names)
        if not self._boolean_columns.intersection(names):
            return lambda values: dict(zip(names, values))
        return lambda values: self.convert_row(dict(zip(names, values)))


__all__ = ["PostgresValueConverter"]
