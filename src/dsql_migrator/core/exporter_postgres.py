# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""PostgreSQL-source value conversion for Full Load.

Kept in its own module -- the twin of ``exporter_mysql.py``'s MySQL ``ValueConverter`` --
per the per-engine separation principle. A PostgreSQL source migrates to Aurora DSQL
(PostgreSQL-16 wire) via psycopg on BOTH ends, so a value **passes through** unless its
column's type was changed: psycopg returns native Python types (``int``/``Decimal``/``float``/``str``/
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
Python value.

A column whose target type was changed in Schema Conversion can need another Python value
(:func:`_value_function`): Aurora DSQL refuses a smallint for a boolean column and a boolean
for a number (42804), reads a bit string as a decimal number, and makes a ``numeric`` of 6
(``real``) or 15 digits of a floating-point number.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Callable, Mapping, Optional, Sequence

from dsql_migrator.core.exporter_mysql import boolean_value, shortest_decimal
from dsql_migrator.core.models import ColumnDef, TableDef

_INTEGER_TARGETS = frozenset(
    {"smallint", "int", "integer", "bigint", "int2", "int4", "int8",
     "smallserial", "serial", "bigserial"}
)
_NUMERIC_TARGETS = frozenset({"numeric", "decimal"})
_FLOAT_TARGETS = frozenset({"real", "double precision", "float", "float4", "float8"})


def _boolean(column_name: str, value: object) -> object:
    # Text goes as it is: Aurora DSQL parses it.
    return boolean_value(column_name, value) if isinstance(value, (int, float, Decimal)) else value


def _zero_or_one(_column_name: str, value: object) -> object:
    return int(value) if isinstance(value, bool) else value


def _bits_number(_column_name: str, value: object) -> object:
    """The number the bits mean (``'101'`` is 5). An empty ``bit varying`` means none, and goes
    as it is for Aurora DSQL to refuse."""
    return int(value, 2) if isinstance(value, str) and value else value


def _double_decimal(_column_name: str, value: object) -> object:
    """A ``double precision`` number for a ``numeric``."""
    return shortest_decimal(value) if isinstance(value, float) else value


def _real_decimal(_column_name: str, value: object) -> object:
    """A ``real`` for a ``numeric``: the digits PostgreSQL prints for it, which psycopg reads
    into the float whose ``repr`` has them (nine at most). The rule for a double would change
    some of them, because it judges a decimal by its distance to the next double."""
    return Decimal(repr(value)) if isinstance(value, float) else value


def _value_function(
    column: ColumnDef, target_type: Optional[str]
) -> Optional[Callable[[str, object], object]]:
    """What a value of ``column`` goes through for its applied ``target_type``, or ``None``
    for a value sent as psycopg returned it."""
    source = (column.base_type or column.mysql_type).split("(", 1)[0].strip().lower()
    target = str(target_type or "").split("(", 1)[0].strip().lower()
    if target == "boolean":
        return _boolean if source != "boolean" else None
    if source == "boolean" and target in _INTEGER_TARGETS | _NUMERIC_TARGETS | _FLOAT_TARGETS:
        return _zero_or_one
    if source in ("bit", "bit varying", "varbit") and target in _INTEGER_TARGETS:
        return _bits_number
    if source in _FLOAT_TARGETS and target in _NUMERIC_TARGETS:
        return _real_decimal if source in ("real", "float4") else _double_decimal
    return None


class PostgresValueConverter:
    """Value converter for a PostgreSQL source: a value passes through, except in a column
    whose target type was changed to one its psycopg value does not suit.

    Mirrors :class:`~dsql_migrator.core.exporter_mysql.ValueConverter`'s interface
    (``convert_row``/``row_converter``/``convert_value``) so the exporter uses either
    interchangeably via ``dialect.value_converter``; json/jsonb is handled at the source
    connection (see the module docstring). ``target_types`` maps a column to its applied
    target type.
    """

    def __init__(
        self,
        table: TableDef,
        *,
        target_types: Optional[Mapping[str, str]] = None,
    ) -> None:
        self._table = table
        targets = target_types or {}
        self._functions: dict[str, Callable[[str, object], object]] = {
            column.name: function
            for column in table.columns
            if (function := _value_function(column, targets.get(column.name))) is not None
        }

    def convert_value(self, column_name: str, value: object) -> object:
        """``value`` as Aurora DSQL takes it for the column's applied type; ``None`` stays."""
        function = self._functions.get(column_name)
        return value if function is None or value is None else function(column_name, value)

    def convert_row(self, row: Mapping[str, object]) -> dict[str, object]:
        """A dict copy of ``row`` with the values :meth:`convert_value` gives."""
        converted = dict(row)
        for name, function in self._functions.items():
            if (value := converted.get(name)) is not None:
                converted[name] = function(name, value)
        return converted

    def row_converter(
        self, names: Sequence[str]
    ) -> Callable[[Sequence[object]], dict[str, object]]:
        """The function :meth:`convert_row` is for a row whose values come in ``names``
        order (an SQLAlchemy ``Row``): the dict of ``names`` to its values (the keyset read's
        positional path, :func:`~dsql_migrator.core.exporter._page_reader`)."""
        names = tuple(names)
        visits = tuple(
            (position, name, self._functions[name])
            for position, name in enumerate(names)
            if name in self._functions
        )
        if not visits:
            return lambda values: dict(zip(names, values))

        def convert(values: Sequence[object]) -> dict[str, object]:
            row = dict(zip(names, values))
            for position, name, function in visits:
                value = values[position]
                if value is not None:
                    row[name] = function(name, value)
            return row

        return convert


__all__ = ["PostgresValueConverter"]
