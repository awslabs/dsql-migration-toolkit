# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""PostgreSQL's (and Aurora DSQL's) identifier rules: how an UNQUOTED name folds, which words
it reserves (so a name needs quoting), and how the catalog stores a name (cut to
NAMEDATALEN-1 bytes).

Standard library only, so any module -- the models, the converters, the assessor, CDC,
Schema Apply -- imports it at its top level. :mod:`dsql_migrator.core.target_introspector`
re-exports every name (the E2E harness and ``scripts/`` import them from there).
"""

from __future__ import annotations

from typing import Iterable


# PostgreSQL (and Aurora DSQL) stores an identifier cut to NAMEDATALEN-1 bytes.
_PG_NAME_MAX_BYTES = 63


def pg_fold_unquoted(name: str) -> str:
    """``name`` as PostgreSQL folds an UNQUOTED identifier: ASCII letters to lower case."""
    return "".join(ch.lower() if "A" <= ch <= "Z" else ch for ch in name)


# PostgreSQL 16's reserved and type/function-name key words: none is a name PostgreSQL takes
# unquoted where it wants a ColId (a savepoint's, an OF list's), though MySQL takes several
# (end, user, do, only, offset).
PG_RESERVED_WORDS = frozenset(
    """
    all analyse analyze and any array as asc asymmetric authorization binary both case cast
    check collate collation column concurrently constraint create cross current_catalog
    current_date current_role current_schema current_time current_timestamp current_user
    default deferrable desc distinct do else end except false fetch for foreign freeze from
    full grant group having ilike in initially inner intersect into is isnull join lateral
    leading left like limit localtime localtimestamp natural not notnull null offset on
    only or order outer overlaps placing primary references returning right select
    session_user similar some symmetric system_user table tablesample then to trailing true
    union unique user using variadic verbose when where window with
    """.split()
)

_PLAIN_NAME_START = "abcdefghijklmnopqrstuvwxyz_"
_PLAIN_NAME_CHARS = _PLAIN_NAME_START + "0123456789$"


def pg_quote_if_needed(name: str) -> str:
    """``name`` written so PostgreSQL reads exactly it: bare when it is a lower-case plain word
    PostgreSQL does not reserve, else double-quoted (``"end"``, ``"End"``)."""
    if (
        name
        and name[0] in _PLAIN_NAME_START
        and all(ch in _PLAIN_NAME_CHARS for ch in name)
        and name not in PG_RESERVED_WORDS
    ):
        return name
    return '"' + name.replace('"', '""') + '"'


def pg_stored_name(name: str) -> str:
    """``name`` as the catalog stores it: UTF-8 cut to 63 bytes on a character boundary
    (PostgreSQL's pg_mbcliplen). A DDL or DML naming the long form reaches this column."""
    raw = name.encode("utf-8")
    if len(raw) <= _PG_NAME_MAX_BYTES:
        return name
    return raw[:_PG_NAME_MAX_BYTES].decode("utf-8", errors="ignore")


def pg_stored_table(table: str) -> str:
    """``schema.table`` as the catalog stores it: each part cut (:func:`pg_stored_name`)."""
    return ".".join(pg_stored_name(part) for part in str(table).split(".", 1))


def pg_stored_names(names: Iterable[object]) -> "list[str]":
    """Each of ``names`` as the catalog stores it (:func:`pg_stored_name`), in order: what a
    column list of the source or of the target DDL is compared with one the catalog gave."""
    return [pg_stored_name(str(name)) for name in names]


__all__ = [
    "PG_RESERVED_WORDS",
    "pg_fold_unquoted",
    "pg_quote_if_needed",
    "pg_stored_name",
    "pg_stored_names",
    "pg_stored_table",
]
