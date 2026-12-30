# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Primary key columns whose type on Aurora DSQL keeps less of the source's value.

Aurora DSQL rounds such a value when it inserts a row, and never when it compares one. So the
sink has to round the key of a DELETE too (core.cdc ``SOURCE_TEXT_MIN_PLUGIN_VERSION``), and two
source rows whose keys round to one value are one row on Aurora DSQL, the one written last.

Schema Conversion gives no key such a type by itself, except a PostgreSQL numeric without a
precision. Aurora DSQL keeps 6 decimal places of it, which few keys go beyond, so it is not
reported here, and the sink does not round it. Pure.
"""

from __future__ import annotations

import re
from typing import Iterable, Mapping, NamedTuple, Optional, Sequence

from dsql_migrator.core.models import TableDef

# Number types with values that a real does not hold exactly.
_WIDER_THAN_REAL = frozenset({"int", "integer", "bigint", "decimal", "numeric", "double"})
_MAX_SECOND_DIGITS = 6
_MAX_REAL_BITS = 24
# How information_schema spells a type that the applied DDL gives by another name.
_CATALOG_NAMES = {
    "timestamp without time zone": "timestamp",
    "timestamp with time zone": "timestamptz",
    "time without time zone": "time",
    "numeric": "decimal",
}


class RoundedKey(NamedTuple):
    """A key column, its source type, and its type on Aurora DSQL (``timestamp(0)``)."""

    column: str
    source_type: str
    target_type: str


def rounded_keys(
    table: TableDef,
    applied_ddl: str,
    key_columns: "Iterable[str]" = (),
    live_types: "Optional[Mapping[str, str]]" = None,
) -> "list[RoundedKey]":
    """The columns of the key CDC applies a change to ``table`` by whose type on Aurora DSQL
    keeps less than the source's: the type in ``live_types`` (core.target_introspector
    ``target_column_types`` with the precision), else in ``applied_ddl``. ``key_columns``: the
    target key of a re-keyed table."""
    from dsql_migrator.core.converter import parse_target_declared_types
    from dsql_migrator.core.prerequisites_postgres import change_key_columns

    keys = change_key_columns(table, key_columns)
    held = parse_target_declared_types(applied_ddl) if keys and applied_ddl else {}
    held.update(live_types or {})
    return [
        RoundedKey(column.name, column.mysql_type, held[column.name])
        for column in table.columns
        if column.name in keys and column.name in held
        and _rounds(column.base_type or column.mysql_type, held[column.name])
    ]


def one_partition_tables(
    tables: "Sequence[TableDef]",
    applied_ddls: "Mapping[str, str]",
    message_key_columns: "Mapping[str, Iterable[str]]",
    live_types: "Optional[Mapping[str, Mapping[str, str]]]" = None,
) -> "list[str]":
    """The names of ``tables`` with a key of :func:`rounded_keys`. Two changes of one row on
    Aurora DSQL can have different source keys there, and Kafka keeps the order of different
    keys only within one partition."""
    return [
        table.name for table in tables
        if rounded_keys(
            table, applied_ddls.get(table.name) or "", message_key_columns.get(table.name) or (),
            (live_types or {}).get(table.name),
        )
    ]


def _rounds(source_type: str, target_type: str) -> bool:
    source, digits = _spelled(source_type)
    target, kept = _spelled(target_type)
    target = _CATALOG_NAMES.get(target, target)
    kind = source.partition(" ")[0]  # bigint unsigned, timestamp without time zone
    if target == "real" or (target == "float" and kept is not None and kept <= _MAX_REAL_BITS):
        return kind in _WIDER_THAN_REAL
    if target == "decimal":
        return kind in ("float", "double", "real")
    if kind in ("datetime", "timestamp"):
        if target == "date":
            return True
        keeps_seconds = target in ("timestamp", "timestamptz")
    else:
        keeps_seconds = target == "time" and source in ("time", "time without time zone")
    if digits is None:  # what the source keeps: MySQL no digits of a second, PostgreSQL all
        digits = _MAX_SECOND_DIGITS if "time zone" in source else 0
    return keeps_seconds and digits > (_MAX_SECOND_DIGITS if kept is None else kept)


def _spelled(declared: str) -> "tuple[str, Optional[int]]":
    """``(name without its modifier, the modifier's first number)`` of a column type."""
    text = declared.lower().removeprefix("pg_catalog.")
    modifier = re.search(r"\(\s*(\d+)", text)
    return " ".join(re.sub(r"\([^)]*\)", " ", text).split()), int(modifier[1]) if modifier else None
