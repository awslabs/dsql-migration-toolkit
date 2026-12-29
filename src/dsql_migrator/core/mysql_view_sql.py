# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""MySQL view and query SQL -> Aurora DSQL (PostgreSQL 16): the expression rewriter.

Schema Conversion converts a MySQL view's body with it: ``SchemaConverter.convert_view``
(which Evaluation's VIEW_NOT_CONVERTED rule also runs) calls :func:`_converted_mysql_view`.
The Query Converter reads and rewrites a MySQL statement with it
(:data:`MYSQL_EXPRESSION_DIALECT`, :func:`rewrite_mysql_expressions`). It holds:

- :class:`_MySqlViewDialect`, the sqlglot MySQL dialect a view or a query is read with;
- the column typing the rewrites consult (:class:`_ColumnTypes`, :func:`table_type_index`,
  :func:`mysql_type_index`, :func:`view_column_types`), and the primary keys a GROUP BY is
  judged by (:func:`primary_key_index`, :func:`_ungrouped_columns`);
- the call rewrites (:func:`_rewrite_mysql_calls`), the HAVING alias inlining
  (:func:`inline_having_aliases`) and the JSON extract unquoting
  (:func:`unquote_json_extracts`);
- the WITH ROLLUP rewrite (:func:`rewrite_with_rollup`) and the note on the bit-value and
  hexadecimal literals left (:func:`mysql_bit_string_note`), for a view and a query;
- the row-lock rewrite and check the Query Converter uses
  (:func:`rewrite_unsupported_lock_strength`, :func:`row_lock_refusal`);
- the view conversion itself (:func:`_converted_mysql_view`, cached), with the view's
  check option and SQL SECURITY INVOKER as Aurora DSQL view options
  (:func:`_mysql_view_writable_through`, :func:`view_check_option_note`; the views another
  view reads that Aurora DSQL cannot write through, :func:`mysql_view_index`).

It was split out of ``core/converter.py``, which re-exports every name defined here
(private ones too), so ``from dsql_migrator.core.converter import ...`` keeps resolving.
This module must not import the converter at its top level: the converter imports this
module, and a caller can import this module first. The names it needs from the converter
(``map_mysql_type``, ``collation_name_changes_behaviour``, ...) are imported where they are
called.
"""

from __future__ import annotations

import datetime
import decimal
import functools
import re
import uuid
from collections.abc import Collection, Iterable, Mapping, Sequence
from typing import Any, Callable, NamedTuple, Optional

import sqlglot
from sqlglot import exp
from sqlglot.dialects.mysql import MySQL as _SqlglotMySQL
from sqlglot.dialects.postgres import Postgres
from sqlglot.helper import seq_get
from sqlglot.tokens import TokenType

from dsql_migrator.core.models import TableDef, ViewDef
from dsql_migrator.core.mysql_zero_dates import dateless_kind
from dsql_migrator.core.pg_names import pg_quote_if_needed, pg_stored_name
from dsql_migrator.core.source_time_zone import SourceZone, written_zone_name

_POSTGRES = "postgres"


def _split_qualified(name: str) -> tuple[Optional[str], str]:
    """Split a possibly schema-qualified ``schema.object`` name.

    Returns ``(schema, object)`` for a qualified name (split on the first dot),
    or ``(None, name)`` when the name is unqualified. In MySQL a "schema" is a
    database; cluster-wide introspection qualifies names as ``database.table``,
    which must map to a PostgreSQL ``schema.table`` on Aurora DSQL rather than a
    single flat identifier.
    """
    schema, separator, obj = name.partition(".")
    if separator and schema and obj:
        return schema, obj
    return None, name


# Calls sqlglot parses into a typed node but writes for PostgreSQL under a name PostgreSQL
# does not have (YEAR(), SUBSTRING_INDEX(), JSON_KEYS(), ...) -- by the MySQL name they
# are reported under -- so the CREATE VIEW fails. The simple ones are rewritten instead
# (:func:`_rewrite_mysql_calls`).
def _node_names(**names: str) -> "dict[type, str]":
    """``{sqlglot node class: MySQL name}`` for the classes this sqlglot has."""
    return {getattr(exp, cls): name for cls, name in names.items() if hasattr(exp, cls)}


def _node_name(node: exp.Expression, names: "dict[type, str]") -> str:
    """``node``'s name in ``names``, by its class or one it is made from: sqlglot reads
    LOWER(HEX(x)) as a LowerHex, a Hex."""
    return next(names[cls] for cls in type(node).__mro__ if cls in names)


_UNTRANSLATED_MYSQL_NODES: "dict[type, str]" = _node_names(
    Week="WEEK",
    TimestampDiff="TIMESTAMPDIFF",
    Elt="ELT",
    SubstringIndex="SUBSTRING_INDEX",
    NumberToStr="FORMAT",
    Hex="HEX",
    Unhex="UNHEX",
    JSONKeys="JSON_KEYS",
    JSONType="JSON_TYPE",
    JSONObjectAgg="JSON_OBJECTAGG",
    JSONSet="JSON_SET",
    JSONRemove="JSON_REMOVE",
    JSONArrayAppend="JSON_ARRAY_APPEND",
    JSONArrayInsert="JSON_ARRAY_INSERT",
    JSONValue="JSON_VALUE",
    Soundex="SOUNDEX",
    ToBase64="TO_BASE64",
    FromBase64="FROM_BASE64",
    BitwiseCount="BIT_COUNT",
    Stuff="INSERT",
    SHA="SHA1",
    SHA2="SHA2",
    CurrentRole="CURRENT_ROLE",
    Collation="COLLATION",
    Compress="COMPRESS",
    StDistance="ST_DISTANCE",
)

# Calls MySQL has no built-in for that sqlglot reads as PostgreSQL's own (a user function
# date_trunc or to_char, written without its schema): the source's, unless this rewrite
# wrote the node (:data:`_PG_WRITTEN`).
_PG_ONLY_NODES: "dict[type, str]" = _node_names(
    DateTrunc="date_trunc",
    TimestampTrunc="date_trunc",
    ToChar="to_char",
    Translate="translate",
    ArrayToString="array_to_string",
)

# MySQL functions sqlglot leaves as written (Anonymous) that PostgreSQL / Aurora DSQL has
# under the same name AND meaning, by argument count (None: any). Not json_array /
# json_arrayagg: PostgreSQL's drop NULL elements (ABSENT ON NULL), MySQL's keep them --
# and not now(): MySQL's is a DATETIME of whole seconds, PostgreSQL's a timestamptz with
# microseconds. They are rewritten instead.
_PG_BUILTIN_ANONYMOUS: "dict[str, Optional[int]]" = {
    "octet_length": None,
    "regexp_substr": None,
    "regexp_instr": None,
    "regexp_count": None,
}
# The meta key marking a call :func:`_rewrite_mysql_calls` writes itself (PostgreSQL's own):
# by the node, not its name -- a MySQL user function named date_trunc or to_char is the
# source's, and still reported. Copies keep it.
_PG_WRITTEN = "pg_written"
# The meta key marking the ROUND that shows an exact value at MySQL's scale (``shown``) --
# "branches" on a CASE / IF whose branches are shown each.
_SHOWN = "mysql_shown"
# The meta key marking the ROUND that shows a COALESCE's value at the scale of its widest
# value (MySQL's IFNULL(price, 0) is 0.00): JSON writes the value itself, as MySQL does.
_WIDENED = "mysql_widened"
# The meta key marking a wall clock of the source's time zone the rewrite wrote (G149 /
# G157, :func:`_zone_clock`): the clock, FROM_UNIXTIME(), a TIMESTAMP read as MySQL reads it.
_ZONE_CLOCK = "zone_clock"
# The note for LENGTH of a value of a type that cannot be told, counted as x || ''.
_UNTYPED_TEXT_NOTE = (
    "LENGTH / CHAR_LENGTH reads a value whose type cannot be told here -- a column of another "
    "view, of a derived table or CTE that computes it, or (in the Query Converter) of a table "
    "Step 1 has not read: it counts the text of x || '' (text for every type, bytes kept "
    "bytes), MySQL's count for text, bytes, integers, decimals and dates, but not for a "
    "TINYINT(1) (a boolean on Aurora DSQL: 'true' / 'false'), a FLOAT (MySQL writes 6 "
    "significant digits), a TIMESTAMP (its text there carries the zone) or a DATETIME / TIME "
    "with fractional digits (trailing zeros dropped)."
)
# The meta key holding how many [0] steps a followed JSON path's value holds, its
# document's included (each step holds its value three times: _MAX_ZERO_STEPS).
_ZERO_STEPS = "mysql_zero_steps"
# The meta key holding ``(shown scale, digits kept)`` of a quotient (an AVG) written as
# MySQL's exact division.
_QUOTIENT_SCALE = "mysql_scale"
# The meta key marking the date subtraction written for DATEDIFF / TO_DAYS: a number of
# days, an integer on Aurora DSQL (date - date) as MySQL's is.
_DAY_COUNT = "mysql_day_count"
# The meta key holding how many GREATEST / LEAST nests a NULL test of the rewrite holds,
# each inside the one before.
_NEST_COPIES = "mysql_nest_copies"
# The meta key marking a join written with a comma (which binds looser than JOIN).
_COMMA_JOIN = "mysql_comma_join"
# The meta key marking an interval amount MySQL read as a number ('decimal' / 'double'):
# sqlglot makes INTERVAL 1.5 DAY's amount the string INTERVAL '1.5' DAY has, and MySQL
# counts the two differently.
_MYSQL_NUMBER = "mysql_number"


# The character-set introducers of text Aurora DSQL, which stores UTF-8, holds as written,
# and those of a character set ASCII text has other bytes in.
_UTF8_INTRODUCERS = frozenset({"_utf8mb4", "_utf8mb3", "_utf8", "_ascii"})
_WIDE_INTRODUCERS = frozenset({"_ucs2", "_utf16", "_utf16le", "_utf32"})
_FULL_TEXT_NOTE = (
    "MATCH ... AGAINST is MySQL's full-text search, which Aurora DSQL does not have, so it is "
    "left as written and fails there. Move the search outside the database (e.g. Amazon "
    "OpenSearch Service), or, for a small table, write it with LIKE."
)


def _position_note(positions: "Sequence[str]") -> str:
    """The note on a SUBSTRING's computed positions that can be 0 or negative."""
    shown = f"{', '.join(positions[:3])}{' ...' if len(positions) > 3 else ''}"
    return (
        f"SUBSTRING starts at a computed position ({shown}), which can be 0 or negative. MySQL "
        "then returns an empty string for 0, and counts a negative position from the end of the "
        "string. Aurora DSQL starts before the string and returns other text, with no error. "
        "Where the position can be below 1, test it first: CASE WHEN position < 1 THEN ... ELSE "
        "SUBSTRING(...) END."
    )


def _introducer_note(written: str) -> str:
    """The note on a character-set introducer left as written (``_binary 'x'``, ``_latin1
    'é'``, ``_utf8mb4 0x41``)."""
    return (
        f"{written} names the character set of its literal, which Aurora DSQL has no form for: "
        "it is left as written and fails there (42704). Aurora DSQL stores all text as UTF-8: "
        "write the text itself, without the character set, or a bytea string "
        "('\\x6162'::bytea) for a BINARY, VARBINARY or BLOB value."
    )


def _collate_note(names: "Sequence[str]") -> str:
    """The note on the case-insensitive collations (``names``) a COLLATE left out names."""
    one = len(names) == 1
    return (
        f"COLLATE {', '.join(names)} {'is' if one else 'are'} left out: Aurora DSQL has no MySQL "
        "collation and compares text by its C collation, by code point. 'a' and 'A', which "
        f"{'that collation finds' if one else 'those collations find'} equal, are different "
        "there, and A to Z sort before a to z. Where the statement needs a case-insensitive "
        "match or order, use LOWER(...) on both sides of the comparison and in the ORDER BY."
    )


def _literal_bytes(node: exp.Expression) -> Optional[bytes]:
    """The bytes of a bit-value or hexadecimal literal (``b'101'``, ``0x41``), of one after
    ``_binary``, or of ``_binary 'ab'`` -- ASCII only: other text's bytes are the client
    character set's -- else None."""
    if isinstance(node, exp.Introducer):
        value = node.args.get("expression")
        if str(node.this).lower() != "_binary":
            return None
        if isinstance(value, exp.Literal) and value.is_string:
            return value.name.encode() if value.name.isascii() else None
        return _literal_bytes(value) if isinstance(value, exp.Expression) else None
    try:
        if isinstance(node, exp.BitString):
            return int(node.name, 2).to_bytes(-(-len(node.name) // 8), "big")
        if isinstance(node, exp.HexString) and node.name:
            return bytes.fromhex(node.name.zfill(len(node.name) + len(node.name) % 2))
    except ValueError:  # no digit, or one MySQL refuses
        pass
    return None


def bit_string_literals(tree: exp.Expression) -> "list[exp.Expression]":
    """The bit-value and hexadecimal literals of ``tree``, but not one an introducer precedes
    (``_utf8mb4 0x41``): that is the introducer's to report."""
    return [
        node for node in tree.find_all(exp.BitString, exp.HexString)
        if not isinstance(node.parent, exp.Introducer)
    ]


def mysql_bit_string_note(tree: exp.Expression) -> Optional[str]:
    """The note on the bit-value and hexadecimal literals (``b'101'``, ``x'1F'``, ``0x1F``)
    left in a converted MySQL statement or view, which sqlglot writes as bit strings: Aurora
    DSQL has no bit type and refuses a bit value (0A000, live). MySQL reads one as a number
    where a number is meant (Schema Conversion makes a BIT column a number) and as a binary
    string elsewhere, so the note gives the number (up to 64 bits) and the bytea string of
    the first one. None when none is left."""
    literals = bit_string_literals(tree)
    if not literals:
        return None
    shown = list(dict.fromkeys(node.sql(dialect=_POSTGRES) for node in literals))
    listed = f"{', '.join(shown[:3])}{' ...' if len(shown) > 3 else ''}"
    one = len(shown) == 1
    first = _literal_bytes(literals[0])
    small = first is not None and len(first) <= 8
    number = f" ({int.from_bytes(first, 'big')})" if first is not None and small else ""
    kind = " or ".join(sorted(
        {"bit-value" if isinstance(n, exp.BitString) else "hexadecimal" for n in literals}
    ))
    as_number = (
        f"as the number{number} for a number (Schema Conversion makes a BIT column a number), or "
        if first is None or small
        else ""
    )
    as_bytea = f" ('\\x{first.hex().upper()}'::bytea)" if first is not None else ""
    held = next((_literal_bytes(node) for node in literals if node.meta.get(_MAY_BE_UUID)), None)
    as_uuid = (
        f" Beside a column that Schema Conversion changed to uuid, write '{uuid.UUID(bytes=held)}' instead."
        if held is not None
        else ""
    )
    return (
        f"{listed} {f'is a MySQL {kind} literal' if one else f'are MySQL {kind} literals'}, "
        f"written as {'a bit string' if one else 'bit strings'}: Aurora DSQL does not "
        "support the bit type and refuses a bit value (0A000). MySQL reads such a literal "
        "as a number where a number is meant and as a binary string elsewhere: write "
        f"{'it' if one else 'each'} {as_number}as a bytea string{as_bytea} for a BINARY, "
        f"VARBINARY or BLOB value.{as_uuid}"
    )


ROLLUP_NOTE = (
    "GROUP BY ... WITH ROLLUP is written GROUP BY ROLLUP (...), which returns the same rows: "
    "each group's, then a subtotal with NULL in each column it rolls up. Aurora DSQL accepts "
    "ROLLUP, but its documented GROUP BY lists only ALL and DISTINCT, so check the result before "
    "you rely on it. MySQL returns the rows in GROUP BY order, each subtotal after its group; if "
    "that order matters, add ORDER BY GROUPING(col), col for each grouped column in turn."
)


def rewrite_with_rollup(tree: exp.Expression) -> bool:
    """MySQL's GROUP BY a, b WITH ROLLUP written GROUP BY ROLLUP (a, b), in place -- the same
    rows on Aurora DSQL (each group's, then each subtotal with NULL in what it rolls up;
    live) -- and whether there was one, to report with :data:`ROLLUP_NOTE`. After the HAVING
    is inlined, which reads the GROUP BY's own columns."""
    rolled = False
    for group in tree.find_all(exp.Group):
        rollup = group.args.get("rollup") or []
        # WITH ROLLUP reads as an empty Rollup beside the GROUP BY's own expressions.
        if group.expressions and any(
            isinstance(r, exp.Rollup) and not r.expressions for r in rollup
        ):
            group.set("rollup", [exp.Rollup(expressions=list(group.expressions))])
            group.set("expressions", [])
            rolled = True
    return rolled


def _number_kind(node: exp.Expression) -> str:
    """'double' for a number literal MySQL reads as a DOUBLE (with an exponent), else
    'decimal'."""
    literal = node.this if isinstance(node, exp.Neg) else node
    return "double" if "e" in literal.name.lower() else "decimal"

# EXTRACT field of each MySQL date-part call (an integer on both engines). WEEKOFYEAR is
# the ISO week on both.
_EXTRACT_FIELDS: "dict[type, str]" = {
    exp.Year: "YEAR",
    exp.Month: "MONTH",
    exp.Day: "DAY",
    exp.DayOfMonth: "DAY",
    exp.DayOfYear: "DOY",
    exp.Quarter: "QUARTER",
    exp.Hour: "HOUR",
    exp.Minute: "MINUTE",
    **_node_names(WeekOfYear="WEEK"),
}
# MySQL calls that return an integer, whatever they read: the date parts (before they are
# written as EXTRACT) and the window ranks.
_INTEGER_NODES: "tuple[type, ...]" = (
    *_EXTRACT_FIELDS, exp.DayOfWeek, exp.Second, exp.Week,
    *_node_names(RowNumber="", Rank="", DenseRank="", Ntile=""),
)


def _raw_mysql_call(name: str):
    """A parser builder that keeps ``name(...)`` as MySQL wrote it (an Anonymous call), for
    :func:`_rewrite_mysql_calls` to translate from MySQL's own spelling."""
    return lambda args: exp.Anonymous(this=name, expressions=args)


def _from_unixtime(args: list) -> exp.Expression:
    """FROM_UNIXTIME(x) as sqlglot reads it; with a format, kept as MySQL wrote it."""
    if len(args) > 1:
        return exp.Anonymous(this="FROM_UNIXTIME", expressions=args)
    return exp.UnixToTime(this=seq_get(args, 0))


def _mysql_assignments(holder: exp.Expression) -> None:
    """An UPDATE's or an upsert's SET items as MySQL reads them, in place: SET col = a = b is
    col = (a = b) (col = a = 1 = 0 is col = ((a = 1) = 0)) -- sqlglot reads every equality
    (=, <>, <=>) left to right, ((col = a) = b), the target an operand there."""
    for item in list(holder.expressions or ()):
        spine: list = []
        target = item
        while isinstance(target, _EQUALITIES) and not (
            isinstance(target, exp.EQ) and isinstance(target.this, exp.Column)
        ):
            spine.append(target)
            target = target.this
        if spine and isinstance(target, exp.EQ) and isinstance(target.this, exp.Column):
            spine[-1].set("this", target.expression)  # (a = b), the value
            item.replace(target)
            target.set("expression", item)


# The meta key marking the NOT that an IS NOT test is read as (y IS NOT NULL is NOT (y IS
# NULL)), not one written before a value (NOT y IS NULL).
_IS_NOT = "is_not_test"
# The meta key marking the NOT that MySQL's ! is read as: !x is NOT x, of its own operand.
_BANG = "mysql_bang"
# The comparisons sqlglot's parser builds from its EQUALITY and COMPARISON maps (=, <>, <=>,
# >, >=, <, <=), each of which MySQL and PostgreSQL bind more tightly than IS.
_IS_COMPARISONS = (exp.EQ, exp.NEQ, exp.NullSafeEQ, exp.GT, exp.GTE, exp.LT, exp.LTE)
# Its COMPARISON map's, which sqlglot binds more tightly than its EQUALITY map's (=, <>, <=>).
_ORDER_COMPARISONS = (exp.GT, exp.GTE, exp.LT, exp.LTE)
# MySQL's bit operators by the level each binds on, | loosest, ~ as unary minus (above ^).
# PostgreSQL reads them all on one level, below + and -; a run of one level is read left to
# right on both.
_BIT_LEVELS = (
    (exp.BitwiseOr,), (exp.BitwiseAnd,), (exp.BitwiseLeftShift, exp.BitwiseRightShift),
    (exp.BitwiseXor,), (exp.BitwiseNot,),
)


def _is_assignment(node: exp.Expression) -> bool:
    """An UPDATE's or an upsert's SET item (ON DUPLICATE KEY UPDATE, ON CONFLICT), or a SET
    statement's: ``f = y IS NULL`` there assigns ``y IS NULL``."""
    parent = node.parent
    return (
        node.arg_key == "expressions" and isinstance(parent, (exp.Update, exp.OnConflict))
    ) or (node.arg_key == "this" and isinstance(parent, exp.SetItem))


def _regroup_is_tests(tree: exp.Expression) -> exp.Expression:
    """``tree`` with each comparison followed by an IS test read as MySQL and PostgreSQL
    read it, in place (the new top node returned): ``x = y IS NULL`` is ``(x = y) IS
    NULL``. sqlglot binds IS more tightly than a comparison and reads ``x = (y IS NULL)``,
    which a later rewrite took as written (``x = CAST(y IS NULL AS INT)`` once Evaluation
    has typed the columns), and ``x = y IS NOT NULL`` as ``x = NOT (y IS NULL)``, written
    ``x = NOT y IS NULL`` (42883 on Aurora DSQL). The comparison goes in parentheses under
    the IS test, written ``NOT (x = y) IS NULL``; under the first one of a chain of them
    (``x = y IS NULL IS NULL`` is ``((x = y) IS NULL) IS NULL``). Innermost first, so ``x = y
    = z IS NULL`` is ``((x = y) = z) IS NULL``. Not an assignment (:func:`_is_assignment`),
    and not through a NOT written before the value (``x = NOT y IS NULL``).

    Then an IS NOT test that is another IS test's operand goes in parentheses: ``y IS NOT
    NULL IS NULL`` (``x = y IS NOT NULL IS NULL`` too) is ``(y IS NOT NULL) IS NULL``,
    written ``(NOT y IS NULL) IS NULL``. sqlglot writes it ``NOT y IS NULL IS NULL``, which
    MySQL and PostgreSQL read as ``NOT ((y IS NULL) IS NULL)``, the opposite result."""
    for node in _innermost_first(tree, *_IS_COMPARISONS):
        if _is_assignment(node):
            continue
        holder = None  # the first IS test of the chain on the right
        test = node.expression
        while True:
            if isinstance(test, exp.Not) and test.meta.get(_IS_NOT):
                test = test.this
            if not isinstance(test, exp.Is):
                break
            holder, test = test, test.this
        if holder is None:
            continue
        right = node.expression
        if node is tree:
            tree = right.pop()  # the new top node, held by nothing
        else:
            node.replace(right)
        node.set("expression", holder.this)
        holder.set("this", exp.Paren(this=node))
    for test in list(tree.find_all(exp.Not)):
        if test.meta.get(_IS_NOT) and test.arg_key == "this" and isinstance(test.parent, exp.Is):
            paren = exp.Paren()
            test.replace(paren)
            paren.set("this", test)
    return tree


def _regroup_comparison_chains(tree: exp.Expression) -> exp.Expression:
    """``tree`` with each chain of comparisons read as MySQL reads it, in place (the new top
    node returned): MySQL's comparisons (=, <>, <=>, <, <=, >, >=) are one level, read left
    to right, so ``x = y < z`` is ``(x = y) < z`` and ``x = y < z < 1`` ``((x = y) < z) <
    1``. sqlglot binds < <= > >= more tightly than = <> <=> and read ``x = (y < z)``, which
    Aurora DSQL computed as written (``x = CAST(y < z AS INT)`` once Evaluation has typed the
    columns), other rows than MySQL's. Not an assignment's own ``=`` (:func:`_is_assignment`:
    ``SET qty = a < 1`` assigns ``a < 1``), and not a comparison in parentheses."""
    for node in list(tree.find_all(*_EQUALITIES)):
        right = node.expression
        if _is_assignment(node) or not isinstance(right, _ORDER_COMPARISONS):
            continue
        lowest = right  # the first comparison of the chain on the right
        while isinstance(lowest.this, _ORDER_COMPARISONS):
            lowest = lowest.this
        if node is tree:
            tree = right.pop()  # the new top node, held by nothing
        else:
            node.replace(right)
        node.set("expression", lowest.this)
        lowest.set("this", node)
    return tree


class _ComparisonChains:
    """Parser mixin, MySQL's: a chain of comparisons read as MySQL reads it, ``(x = y) < z``
    (:func:`_regroup_comparison_chains`). After the whole statement is read, as
    :class:`_IsAfterComparison`, and before its IS tests are regrouped (it comes after that
    mixin in a parser's bases): ``x = y < z IS TRUE`` is ``((x = y) < z) IS TRUE``, where
    the IS regroup alone put ``y < z`` in parentheses first."""

    def parse(self, raw_tokens: list, sql: str) -> list:
        return [
            None if tree is None else _regroup_comparison_chains(tree)
            for tree in super().parse(raw_tokens, sql)  # type: ignore[misc]
        ]


def parenthesize_mysql_operators(tree: exp.Expression) -> None:
    """``tree``, read with :data:`MYSQL_EXPRESSION_DIALECT`, with the operators PostgreSQL
    binds otherwise in parentheses, in place, so the PostgreSQL text reads as MySQL does:

    * a ``!`` (:data:`_BANG`) that is another operator's operand: ``(NOT y) IS NULL``, where
      PostgreSQL reads ``NOT y IS NULL`` as ``NOT (y IS NULL)``; an IS NOT test's NOT
      (:data:`_IS_NOT`) too: ``(NOT x IS NULL) < p``, where PostgreSQL reads ``NOT x IS NULL
      < p`` as ``NOT ((x IS NULL) < p)``;
    * a comparison that is another comparison's operand, not an assignment's: PostgreSQL's
      comparisons do not chain, and its IS NOT DISTINCT FROM (MySQL's ``<=>``) binds more
      loosely than ``=``, so ``(x IS NOT DISTINCT FROM y) = z``;
    * a bit operator (:data:`_BIT_LEVELS`) that is an operand of another level's, or of any
      other operator -- a CONCAT's argument too, written with ``||``, which PostgreSQL binds
      on their level: PostgreSQL reads ``4 | 1 & 2`` as ``(4 | 1) & 2``, ``2 * 3 # 1`` as
      ``(2 * 3) # 1`` and ``s || x | 1`` as ``(s || x) | 1``, MySQL ``4 | (1 & 2)``, ``2 * (3
      ^ 1)`` and ``CONCAT(s, x | 1)``;
    * a ``~`` or unary minus that is a ``~``'s operand: PostgreSQL reads ``~~`` as its LIKE
      operator and ``~-`` as an operator of its own, so ``~(~5)`` and ``~(-5)``.

    Not under AND / OR / XOR, another function's argument or parentheses, where both read
    alike."""

    def operator(node: Optional[exp.Expression]) -> bool:
        return isinstance(node, (exp.Binary, exp.Unary, exp.Predicate)) and not isinstance(
            node, (exp.Paren, exp.Connector, exp.Func)
        )

    def level(node: Optional[exp.Expression]) -> Optional[tuple]:
        return next((kinds for kinds in _BIT_LEVELS if isinstance(node, kinds)), None)

    bits = [kind for kinds in _BIT_LEVELS for kind in kinds]
    wrapped = []
    for node in tree.find_all(exp.Not, exp.Neg, *_IS_COMPARISONS, *bits):
        parent = node.parent
        if level(node) is not None and type(parent) is exp.Concat and not parent.args.get("coalesce"):
            wrapped.append(node)  # an operand of the || the CONCAT is written with
            continue
        if not operator(parent) or _is_assignment(parent):
            continue
        if isinstance(parent, exp.BitwiseNot) and isinstance(node, (exp.BitwiseNot, exp.Neg)):
            wrapped.append(node)
        elif isinstance(node, exp.Neg):
            continue
        elif isinstance(node, exp.Not):
            if (node.meta.get(_BANG) or node.meta.get(_IS_NOT)) and not isinstance(parent, exp.Not):
                wrapped.append(node)
        elif isinstance(node, _IS_COMPARISONS):
            if isinstance(parent, _IS_COMPARISONS):
                wrapped.append(node)
        elif level(node) is not level(parent):
            wrapped.append(node)
    for node in wrapped:
        paren = exp.Paren()
        node.replace(paren)
        paren.set("this", node)


def _parenthesize_calls(tree: exp.Expression) -> None:
    """The MySQL calls PostgreSQL has as an operator in parentheses, in place, where they are an
    operand it would read otherwise: ``100 * MOD(a, 7)`` is ``100 * (a % 7)``, not ``(100 * a) %
    7``. And where the value is the same, but no longer the one a GROUP BY names: ``-(a % 7)``,
    and ``'x' || (a || b)`` of CONCAT('x', CONCAT(a, b))."""
    wrapped = []
    for node in tree.find_all(exp.Mod, exp.Concat):
        parent = node.parent
        if isinstance(node, exp.Mod):
            # The % operator is never one of these without its own parentheses.
            if isinstance(parent, exp.Neg) or (
                isinstance(parent, (exp.Mul, exp.Div, exp.Mod)) and node.arg_key == "expression"
            ):
                wrapped.append(node)
        elif isinstance(parent, exp.Concat) and len(node.expressions) > 1 and node is not parent.expressions[0] and (
            not node.args.get("coalesce") and not parent.args.get("coalesce")
        ):
            wrapped.append(node)
    for node in wrapped:
        paren = exp.Paren()
        node.replace(paren)
        paren.set("this", node)


class _IsAfterComparison:
    """Parser mixin: a comparison followed by an IS test read as MySQL and PostgreSQL read it,
    ``(x = y) IS NULL`` (:func:`_regroup_is_tests`). After the whole statement is read, so
    an UPDATE's SET items are read as MySQL reads them first (:func:`_mysql_assignments`),
    and ``SET f = y IS NULL`` stays the assignment of ``y IS NULL``."""

    def _parse_is(self, this: Any) -> Any:
        test = super()._parse_is(this)  # type: ignore[misc]
        if isinstance(test, exp.Not) and isinstance(test.this, exp.Is):
            test.meta[_IS_NOT] = True
        return test

    def parse(self, raw_tokens: list, sql: str) -> list:
        return [
            None if tree is None else _regroup_is_tests(tree)
            for tree in super().parse(raw_tokens, sql)  # type: ignore[misc]
        ]


class _MySqlViewDialect(_SqlglotMySQL):
    """MySQL as the tool reads a view body or a query.

    * VARIANCE / VAR_POP and STD / STDDEV / STDDEV_POP are the POPULATION statistics MySQL
      computes, VAR_SAMP / STDDEV_SAMP the sample ones -- sqlglot reads VARIANCE and
      VAR_SAMP alike (and STDDEV as the sample one), which no later rewrite can tell apart.
    * DATE_FORMAT / STR_TO_DATE / FROM_UNIXTIME(x, fmt) keep the format MySQL wrote:
      sqlglot re-spells it in its own strftime tokens, which loses ``%%`` and maps tokens
      MySQL does not know.
    * ``CAST(x AS CHAR(n) CHARSET cs)`` keeps its length, which sqlglot drops.
    * An interval's number amount (INTERVAL 1.5 DAY) is marked as one: sqlglot reads it as
      the string of INTERVAL '1.5' DAY, which MySQL counts otherwise. And it is one interval:
      sqlglot read INTERVAL 1 DAY 'nx' as a sum of two, where MySQL's 'nx' is an alias.
    * A comma join is marked as one: sqlglot builds the same node for a JOIN without ON,
      which binds as JOIN does.
    * ``%`` / MOD bind as ``*`` and ``/`` do, left to right: sqlglot binds them as ``+``
      and ``-``, so ``a % 3 / 7`` read as ``a % (3 / 7)`` and ``a + b % c`` as ``(a + b) %
      c`` (MySQL stores a view's parentheses, so only a statement read otherwise).
    * ``TIMESTAMP '...'`` is a DATETIME, no time zone: sqlglot reads MySQL's TIMESTAMP as
      the zoned column type. One with a UTC offset ('... 10:00:00+05:00') is the session's
      wall clock at that instant.
    * ``j -> '$.a'`` is JSON_EXTRACT in a function's arguments too: MySQL has no lambdas,
      and sqlglot read it there as one -- written back as PostgreSQL's ``->``, a lookup
      of the key '$.a' (NULL on every row).
    * An UPDATE's or an upsert's ``SET col = a = b`` assigns ``(a = b)`` (``<>`` and ``<=>``
      too): sqlglot reads the equalities left to right, ``((col = a) = b)``, the target an
      operand there.
    * A comparison followed by an IS test is the IS test's operand: ``x = y IS NOT NULL`` is
      ``NOT ((x = y) IS NULL)`` (:class:`_IsAfterComparison`). sqlglot binds IS more
      tightly, ``x = (NOT (y IS NULL))``. An IS NOT test followed by another IS test is
      written in parentheses, ``(NOT y IS NULL) IS NULL``.
    * The comparisons are one level, left to right: ``x = y < z`` is ``(x = y) < z``
      (:class:`_ComparisonChains`). sqlglot binds ``<`` / ``>`` more tightly than ``=``,
      ``x = (y < z)``.
    * ``!`` binds more tightly than any binary operator, ``!x = y`` is ``(!x) = y``, and is
      marked (:data:`_BANG`): sqlglot read it as NOT, ``NOT (x = y)``. Two adjacent ``!!``
      are one ``!``, as MySQL's lexer reads them (``!!1`` is 0; ``! !1`` is 1).
    * The bit operators bind as MySQL binds them: ``^`` more tightly than ``*`` and ``/``
      (``2 * 3 ^ 1`` is ``2 * (3 ^ 1)``), and ``|``, ``&`` then ``<<`` / ``>>`` on three
      levels below ``+`` and ``-`` (``4 | 1 & 2`` is ``4 | (1 & 2)``). sqlglot read the five
      on one level, ``(2 * 3) ^ 1`` and ``(4 | 1) & 2``.
    * ``COLLATE`` binds more tightly than any binary operator, ``x COLLATE c * 2`` is
      ``(x COLLATE c) * 2``: sqlglot read ``c * 2`` as the collation.
    * ``MATCH a, b AGAINST (...)`` takes its columns without parentheses too, as MySQL stores
      a view's: sqlglot reads them only in parentheses.
    The Query Converter writes the comparisons, ``!`` and the bit operators in parentheses
    where PostgreSQL would read them otherwise (:func:`parenthesize_mysql_operators`).
    Written back as MySQL (the Schema Conversion source pane), each reads as it did -- ``!``
    written as NOT, which a view's stored text never holds (MySQL stores ``!x`` as
    ``(0 = x)``)."""

    class Parser(_IsAfterComparison, _ComparisonChains, _SqlglotMySQL.Parser):
        TERM = {
            token: node for token, node in _SqlglotMySQL.Parser.TERM.items()
            if token not in (TokenType.MOD, TokenType.COLLATE)
        }
        FACTOR = {**_SqlglotMySQL.Parser.FACTOR, TokenType.MOD: exp.Mod}
        EXPONENT = {TokenType.CARET: exp.BitwiseXor}
        UNARY_PARSERS = {
            **_SqlglotMySQL.Parser.UNARY_PARSERS,
            TokenType.NOT: lambda self: self._parse_not(),
        }
        LAMBDAS = {
            token: build for token, build in _SqlglotMySQL.Parser.LAMBDAS.items() if token != TokenType.ARROW
        }
        TYPE_LITERAL_PARSERS = {
            **_SqlglotMySQL.Parser.TYPE_LITERAL_PARSERS,
            exp.DataType.Type.TIMESTAMPTZ: lambda self, this, _: self.expression(exp.Cast(
                this=exp.Cast(this=this, to=exp.DataType.build("TIMESTAMPTZ"))
                if _DATETIME_OFFSET_RE.search(this.name) else this,
                to=exp.DataType.build("DATETIME"),
            )),
        }
        NO_PAREN_FUNCTION_PARSERS = {
            **_SqlglotMySQL.Parser.NO_PAREN_FUNCTION_PARSERS,
            "MATCH": lambda self: self._parse_mysql_match(),
        }
        FUNCTIONS = {
            **_SqlglotMySQL.Parser.FUNCTIONS,
            "VARIANCE": exp.VariancePop.from_arg_list,
            "VAR_POP": exp.VariancePop.from_arg_list,
            "VAR_SAMP": exp.Variance.from_arg_list,
            "STD": exp.StddevPop.from_arg_list,
            "STDDEV": exp.StddevPop.from_arg_list,
            "STDDEV_POP": exp.StddevPop.from_arg_list,
            "STDDEV_SAMP": exp.StddevSamp.from_arg_list,
            "DATE_FORMAT": _raw_mysql_call("DATE_FORMAT"),
            "STR_TO_DATE": _raw_mysql_call("STR_TO_DATE"),
            "FROM_UNIXTIME": _from_unixtime,
            # MySQL stores a view's DATEDIFF(a, b) as to_days(a) - to_days(b); sqlglot
            # reads TO_DAYS as a difference from '0000-01-01', a date Aurora DSQL rejects.
            "TO_DAYS": _raw_mysql_call("TO_DAYS"),
        }

        def _parse_mysql_match(self) -> Any:
            wrapped = self._match(TokenType.L_PAREN)
            columns = self._parse_csv(self._parse_column)
            if wrapped:
                self._match_r_paren()
            if not self._match_text_seq("AGAINST", "("):
                self.raise_error("Expected AGAINST (")
            against = self._parse_bitwise()
            modifier: list[str] = []  # IN BOOLEAN MODE, WITH QUERY EXPANSION, ...
            while self._curr is not None and self._curr.token_type != TokenType.R_PAREN:
                modifier.append(self._curr.text.upper())
                self._advance()
            self._match_r_paren()
            return self.expression(exp.MatchAgainst(
                this=against, expressions=columns, modifier=" ".join(modifier) or None
            ))

        def _parse_not(self) -> Any:
            # ! is a simple_expr's prefix, NOT a boolean expression's.
            if self._prev.text == "!":
                # MySQL's lexer reads two adjacent ! as one: !!x is !x (!!1 is 0), !!!!x !!x.
                if self._curr is not None and self._curr.text == "!" and self._curr.start == self._prev.end + 1:
                    self._advance()
                bang = self.expression(exp.Not(this=self._parse_unary()))
                bang.meta[_BANG] = True
                return bang
            return self.expression(exp.Not(this=self._parse_equality()))

        def _parse_unary(self) -> Any:
            this = super()._parse_unary()
            while this is not None and self._match(TokenType.COLLATE):
                name = self._parse_string() or self._parse_id_var(any_token=False)
                if isinstance(name, exp.Identifier) and not name.quoted:
                    name = exp.var(name.name)
                this = self.expression(exp.Collate(this=this, expression=name))  # none: a parse error
            return this

        def _parse_bitwise(self) -> Any:
            # | then & then << / >>, each read left to right (^ is EXPONENT's). MySQL has no
            # ?? operator, and its || is OR.
            this = self._parse_bitwise_and()
            while self._match(TokenType.PIPE):
                this = self.expression(exp.BitwiseOr(this=this, expression=self._parse_bitwise_and()))
            return this

        def _parse_bitwise_and(self) -> Any:
            this = self._parse_shift()
            while self._match(TokenType.AMP):
                this = self.expression(exp.BitwiseAnd(this=this, expression=self._parse_shift()))
            return this

        def _parse_shift(self) -> Any:
            this = self._parse_term()
            while True:
                if self._match_pair(TokenType.LT, TokenType.LT):
                    shift = exp.BitwiseLeftShift
                elif self._match_pair(TokenType.GT, TokenType.GT):
                    shift = exp.BitwiseRightShift
                else:
                    return this
                this = self.expression(shift(this=this, expression=self._parse_term()))

        def _parse_types(self, *args: Any, **kwargs: Any) -> Any:
            parsed = super()._parse_types(*args, **kwargs)
            self._mysql_last_type = parsed
            return parsed

        def _parse_interval(self, require_interval: bool = True) -> Any:
            # sqlglot's, but one interval: MySQL has no sum of them written INTERVAL 1 DAY
            # '2' HOUR or INTERVAL 1 DAY + 2 HOUR, so a string after the unit is an alias and
            # INTERVAL 1 DAY + 2 adds 2 (sqlglot read INTERVAL 'nx' and INTERVAL '2').
            index = self._index
            if not self._match(TokenType.INTERVAL) and require_interval:
                return None
            this = self._parse_primary() if self._match(TokenType.STRING, advance=False) else self._parse_term()
            if not this or (
                isinstance(this, exp.Column)
                and not this.table
                and not this.this.quoted
                and self._curr
                and self._curr.text.upper() not in self.dialect.VALID_INTERVAL_UNITS
            ):
                self._retreat(index)
                return None
            return self._parse_interval_span(this)

        def _parse_interval_span(self, this: Any) -> Any:
            number = _number_kind(this) if this is not None and this.is_number else None
            # MySQL's unit is the word after the amount, always: INTERVAL '3 days' DAY is 3
            # days (the string read by its leading integer), where sqlglot takes the unit
            # inside the string and reads the DAY after it as an alias.
            written = this if this is not None and this.is_string else None
            interval = super()._parse_interval_span(exp.Literal.string("0") if written is not None else this)
            if written is not None:
                interval.set("this", written)
            if number is not None and isinstance(interval.this, exp.Literal):
                interval.this.meta[_MYSQL_NUMBER] = number
            return interval

        def _parse_join(self, *args: Any, **kwargs: Any) -> Any:
            # A comma join, which binds looser than JOIN: sqlglot builds the same node for
            # it as for a JOIN without ON, which MySQL reads as JOIN.
            comma = self._curr is not None and self._curr.token_type == TokenType.COMMA
            join = super()._parse_join(*args, **kwargs)
            if comma and join is not None:
                join.meta[_COMMA_JOIN] = True
            return join

        def _parse_update(self) -> Any:
            update = super()._parse_update()
            _mysql_assignments(update)
            return update

        def _parse_on_conflict(self) -> Any:
            conflict = super()._parse_on_conflict()  # ON DUPLICATE KEY UPDATE's SET items
            if conflict is not None:
                _mysql_assignments(conflict)
            return conflict

        def _parse_convert(self, strict: bool, safe: Any = None) -> Any:
            # CONVERT(x USING cs) reads no type of its own: a CHAR(n) read earlier (a
            # JSON_TABLE column, another cast) is not its length.
            self._mysql_last_type = None
            return super()._parse_convert(strict, safe)

        def build_cast(self, strict: bool, **kwargs: Any) -> exp.Expression:
            # CAST(x AS CHAR(n) CHARSET cs): sqlglot replaces the CHAR(n) it just read
            # with a CHARACTER SET type and drops n -- MySQL's truncation to n characters.
            to = kwargs.get("to")
            last = getattr(self, "_mysql_last_type", None)
            if (
                isinstance(to, exp.DataType)
                and to.this == exp.DataType.Type.CHARACTER_SET
                and isinstance(last, exp.DataType)
                and last.this == exp.DataType.Type.CHAR
                and last.expressions
            ):
                to.set("expressions", [e.copy() for e in last.expressions])
            self._mysql_last_type = None
            return super().build_cast(strict, **kwargs)

    class Generator(_SqlglotMySQL.Generator):
        TRANSFORMS = {
            **_SqlglotMySQL.Generator.TRANSFORMS,
            exp.Variance: lambda self, e: self.func("VAR_SAMP", e.this),
            exp.VariancePop: lambda self, e: self.func("VAR_POP", e.this),
            exp.StddevPop: lambda self, e: self.func("STDDEV_POP", e.this),
            exp.StddevSamp: lambda self, e: self.func("STDDEV_SAMP", e.this),
        }

        def datatype_sql(self, expression: exp.DataType) -> str:
            if expression.this == exp.DataType.Type.CHARACTER_SET and expression.expressions:
                return (
                    f"CHAR({self.expressions(expression, flat=True)}) CHARACTER SET "
                    f"{self.sql(expression, 'kind')}"
                )
            return super().datatype_sql(expression)


def _as_integer(node: exp.Expression) -> exp.Expression:
    return exp.Cast(this=node, to=exp.DataType.build("INT"))


def _any_text(node: exp.Expression) -> exp.Expression:
    """``node || ''``: the text of a value of any type on Aurora DSQL (bytes kept bytes)."""
    if isinstance(node, (exp.Binary, exp.Unary, exp.Predicate)) and not isinstance(node, exp.Paren):
        node = exp.Paren(this=node)
    return exp.DPipe(this=node, expression=exp.Literal.string(""))


def _texted(node: exp.Expression) -> exp.Expression:
    """``node`` as text: a string literal already is, and a concatenation's parts are made
    text (``int || int`` has no operator)."""
    if isinstance(node, exp.Literal) and node.is_string:
        return node
    if isinstance(node, exp.Concat):
        node.set("expressions", [_texted(e) for e in node.expressions])
        return node
    return exp.Cast(this=node, to=exp.DataType.build("TEXT"))


def _innermost_first(tree: exp.Expression, *types: type) -> "list[exp.Expression]":
    """The nodes of ``types`` in ``tree``, each after the ones nested in it: a rewrite that
    copies its arguments then copies arguments already rewritten (outermost first, the
    inner node rewritten later sat in a copy no longer in the tree)."""
    return list(reversed(list(tree.find_all(*types))))


# A DATE_FORMAT / STR_TO_DATE specifier as MySQL writes it -> the PostgreSQL TO_CHAR /
# TO_DATE / TO_TIMESTAMP pattern, for the specifiers with a faithful one (English names,
# as MySQL's default lc_time_names). Checked against MySQL 8.4 and PostgreSQL 17.
_MYSQL_FORMAT_TO_PG: "dict[str, str]" = {
    "a": "Dy", "b": "Mon", "c": "FMMM", "D": "FMDDth", "d": "DD", "e": "FMDD", "f": "US",
    "H": "HH24", "h": "HH12", "I": "HH12", "i": "MI", "j": "DDD", "k": "FMHH24",
    "l": "FMHH12", "M": "FMMonth", "m": "MM", "p": "AM", "r": "HH12:MI:SS AM", "S": "SS",
    "s": "SS", "T": "HH24:MI:SS", "v": "IW", "W": "FMDay", "x": "IYYY", "Y": "YYYY",
    "y": "YY",
}
# Parsing (STR_TO_DATE), MySQL reads the unpadded numeric specifiers like the padded ones
# -- at most two digits -- where an FM field would read every digit that follows.
_MYSQL_PARSE_FORMAT_TO_PG: "dict[str, str]" = {
    **_MYSQL_FORMAT_TO_PG, "c": "MM", "e": "DD", "k": "HH24", "l": "HH12",
}
# MySQL's week numbers other than ISO's, the year for them, its 0-based day of week: no
# PostgreSQL pattern.
_MYSQL_FORMAT_NO_PG = frozenset("UuVXw")
# STR_TO_DATE returns a TIME for a format with only time specifiers (%f counts as one), a
# DATETIME for one with both, a DATE otherwise -- with microseconds when it reads %f
# (MySQL's own rule, get_date_time_result_type).
_MYSQL_TIME_SPECIFIERS = frozenset("HISThiklrsf")
_MYSQL_DATE_SPECIFIERS = frozenset("MVUXYWabcjmvuxyw")


def _mysql_format_specifiers(mysql_format: str) -> "list[str]":
    """The specifier letters of a MySQL format, in order (``%%`` is none)."""
    out: list[str] = []
    i = 0
    while i < len(mysql_format):
        if mysql_format[i] == "%" and i + 1 < len(mysql_format):
            if mysql_format[i + 1] != "%":
                out.append(mysql_format[i + 1])
            i += 2
            continue
        i += 1
    return out


def _mysql_format_to_pg(mysql_format: str, *, parsing: bool = False) -> "tuple[str, list[str]]":
    """``(PostgreSQL pattern, MySQL specifiers it cannot write)`` for a format MySQL wrote.

    Each specifier is mapped; ``%%`` is a ``%``, and a specifier MySQL does not know is the
    character itself, as MySQL prints it. A literal run holding a letter is double-quoted
    (a 'T' or a 'Date: ' is not read as a pattern), and two patterns side by side are kept
    apart with an empty ``""`` (``%d%a`` is DD then Dy, not DDD then y). Parsing
    (STR_TO_DATE), the unpadded numeric specifiers read at most two digits as in MySQL,
    and a ``%Y`` that a separator or the end follows reads as ``YY``, which reads all four
    digits there and two-digit years the way MySQL does (69 -> 2069, 70 -> 1970)."""
    table = _MYSQL_PARSE_FORMAT_TO_PG if parsing else _MYSQL_FORMAT_TO_PG
    out: list[str] = []
    unmapped: list[str] = []
    literal: list[str] = []
    last_pattern = False

    def flush() -> None:
        nonlocal last_pattern
        if literal:
            text = "".join(literal)
            if any(ch.isalpha() or ch in '"\\' for ch in text):
                text = '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'
            out.append(text)
            literal.clear()
            last_pattern = False

    i = 0
    while i < len(mysql_format):
        ch = mysql_format[i]
        if ch == "%" and i + 1 < len(mysql_format):
            spec = mysql_format[i + 1]
            i += 2
            if spec in table:
                flush()
                pattern = table[spec]
                if parsing and spec == "Y" and (
                    i >= len(mysql_format)
                    or not (mysql_format[i].isalnum() or mysql_format[i] == "%")
                ):
                    pattern = "YY"
                if last_pattern:
                    out.append('""')
                out.append(pattern)
                last_pattern = True
            elif spec in _MYSQL_FORMAT_NO_PG:
                # Written as the literal MySQL specifier, so the wrong text is visible, and
                # reported.
                literal.append(f"%{spec}")
                if f"%{spec}" not in unmapped:
                    unmapped.append(f"%{spec}")
            else:
                literal.append(spec)
            continue
        literal.append(ch)
        i += 1
    flush()
    return "".join(out), unmapped


def _pg_format(sqlglot_format: str) -> "tuple[str, list[str]]":
    """:func:`_mysql_format_to_pg` for a format sqlglot made itself (MONTHNAME's), in its
    strftime-like spelling."""
    respelled = (
        sqlglot_format.replace("%B", "%M").replace("%-d", "%e").replace("%A", "%W")
    )
    return _mysql_format_to_pg(respelled)


def _format_leaves(node: exp.Expression) -> "list[exp.Expression]":
    """The values a format expression can take: the branches of an IF / CASE (never their
    conditions), else the expression itself."""
    if isinstance(node, exp.Paren):
        return _format_leaves(node.this)
    if isinstance(node, exp.If):
        leaves = _format_leaves(node.args["true"])
        false = node.args.get("false")
        return leaves + (_format_leaves(false) if false is not None else [])
    if isinstance(node, exp.Case):
        leaves = [leaf for branch in node.args.get("ifs") or () for leaf in _format_leaves(branch.args["true"])]
        default = node.args.get("default")
        return leaves + (_format_leaves(default) if default is not None else [])
    return [node]


_UTC_OFFSET_RE = re.compile(r"^[+-]\d{1,2}:\d{2}$")
# A MySQL datetime literal's UTC offset (8.0.19+: '2024-01-31 10:00:00+05:00').
_DATETIME_OFFSET_RE = re.compile(r"\d:\d\d(?::\d\d(?:\.\d*)?)?[+-]\d\d:\d\d\s*$")
# UTC_DATE / UTC_TIMESTAMP / UTC_TIME, for the classes this sqlglot has.
_UTC_CLOCKS: "tuple[type, ...]" = tuple(_node_names(UtcDate="", UtcTimestamp="", UtcTime=""))
# NOW()'s synonyms as sqlglot reads them from a statement (a view stores each as now()).
_NOW_SYNONYMS: "tuple[type, ...]" = tuple(_node_names(Localtimestamp="", Localtime=""))

# A MySQL character set -> the PostgreSQL encoding its bytes decode from (MySQL's latin1
# is Windows-1252). A charset not listed is reported, never decoded as UTF-8.
_PG_ENCODINGS = {
    "utf8": "UTF8", "utf8mb3": "UTF8", "utf8mb4": "UTF8", "ascii": "UTF8",
    "latin1": "WIN1252", "latin2": "LATIN2", "cp1250": "WIN1250", "cp1251": "WIN1251",
    "cp1256": "WIN1256", "cp1257": "WIN1257", "koi8r": "KOI8R", "koi8u": "KOI8U",
    "greek": "ISO_8859_7", "hebrew": "ISO_8859_8", "latin5": "LATIN5", "latin7": "LATIN7",
    "euckr": "EUC_KR", "sjis": "SJIS", "cp932": "SJIS", "ujis": "EUC_JP",
    "eucjpms": "EUC_JP", "gbk": "GBK", "gb2312": "EUC_CN", "gb18030": "GB18030",
    "big5": "BIG5", "tis620": "WIN874",
}

_COMPARISONS = (exp.EQ, exp.NEQ, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.Like, exp.ILike, exp.In)
# MySQL's predicates, each an integer 0 / 1 there -- a boolean on Aurora DSQL.
_PREDICATES = (
    *_COMPARISONS, exp.NullSafeEQ, exp.NullSafeNEQ, exp.Between, exp.Is, exp.Not, exp.And, exp.Or,
    exp.Xor, exp.RegexpLike, exp.Exists,
)
# The numeric functions MySQL reads a string's number in.
_NUMERIC_FUNCTIONS = (exp.Abs, exp.Ceil, exp.Floor, exp.Sign, exp.Pow, exp.Sqrt, exp.Exp, exp.Ln, exp.Log)
_DATE_UNITS = frozenset({"DAY", "WEEK", "MONTH", "QUARTER", "YEAR"})
_NUMERIC_KINDS = frozenset({"integer", "decimal", "float4", "float8"})
_EXACT_KINDS = frozenset({"integer", "decimal"})
_FLOAT_KINDS = frozenset({"float4", "float8"})
_TEMPORAL_KINDS = frozenset({"date", "datetime", "timestamp", "time"})
# The kinds MySQL writes as text where a string is wanted (as_text): all but text and bytes.
_TEXTED_KINDS = _NUMERIC_KINDS | _TEMPORAL_KINDS | {"boolean", "char", "json", "other"}
# The kinds whose values order as their text's bytes do (Aurora DSQL's C collation): MySQL's
# BINARY x orders them as x itself. A number's digits do not (12 before 3).
_BYTE_ORDERED_KINDS = _TEMPORAL_KINDS | {"text", "char", "binary", "boolean"}
# The kinds known not to be text: a string compared with one is converted to it in MySQL.
_UNTEXTED_KINDS = _TEMPORAL_KINDS | {"boolean", "json", "binary", "other"}
# The nodes that are NULL exactly when an operand is, in MySQL and as written for Aurora
# DSQL alike -- a division and a modulo also when the divisor is 0 (:func:`_null_strict`).
_NULL_STRICT = (
    exp.Paren, exp.Neg, exp.Add, exp.Sub, exp.Mul, exp.Div, exp.Mod, exp.IntDiv, exp.Abs,
    exp.Round, exp.Trunc, exp.Floor, exp.Ceil, exp.Concat,
)
# The aggregates that read their argument as a number.
_NUMERIC_AGGREGATES = (
    exp.Sum, exp.Avg, exp.Min, exp.Max, exp.Stddev, exp.StddevPop, exp.StddevSamp, exp.Variance,
    exp.VariancePop,
)
# The operations that read their operands as numbers -- a TINYINT(1) there is its integer:
# arithmetic, the bit operators (~ too: Aurora DSQL has no ~ of a boolean), the numeric
# functions and aggregates.
_NUMERIC_OPERATIONS = (
    exp.Add, exp.Sub, exp.Mul, exp.Div, exp.Mod, exp.IntDiv, exp.Neg, exp.BitwiseAnd, exp.BitwiseOr,
    exp.BitwiseXor, exp.BitwiseLeftShift, exp.BitwiseRightShift, exp.BitwiseNot, exp.Abs, exp.Round,
    exp.Trunc, exp.Floor, exp.Ceil, exp.Sign, exp.Pow, exp.Sqrt, exp.Exp, exp.Ln, exp.Log,
    *_NUMERIC_AGGREGATES,
)
# MySQL's bit operators -- over integers an integer on Aurora DSQL too, 0 exactly where MySQL's
# is (written over 64 bits: "MySQL's bit operators" in _rewrite_mysql_calls).
_SHIFTS = (exp.BitwiseLeftShift, exp.BitwiseRightShift)
_BITWISE = (exp.BitwiseAnd, exp.BitwiseOr, exp.BitwiseXor, *_SHIFTS, exp.BitwiseNot)
_BIT_AGGREGATES = (exp.BitwiseAndAgg, exp.BitwiseOrAgg, exp.BitwiseXorAgg)
# The arguments Aurora DSQL's functions take as an integer, never a bigint.
_INTEGER_ARGUMENTS: "dict[type, tuple[str, ...]]" = {
    exp.Substring: ("start", "length"),
    exp.Left: ("expression",),
    exp.Right: ("expression",),
    exp.Pad: ("expression",),
    exp.Repeat: ("times",),
    exp.Space: ("this",),
    exp.Round: ("decimals",),
    exp.Trunc: ("decimals",),
    exp.Chr: ("expressions",),
    exp.StrPosition: ("position",),
    exp.TimeFromParts: ("hour", "min"),
    exp.RegexpInstr: ("position", "occurrence", "option"),
    exp.RegexpReplace: ("position", "occurrence"),
}


def _integer_arguments(node: exp.Expression) -> "list[exp.Expression]":
    """The arguments of ``node`` Aurora DSQL takes as an integer only."""
    if isinstance(node, exp.Anonymous):  # sqlglot has no node for it
        return node.expressions[2:4] if node.name.upper() == "REGEXP_SUBSTR" else []
    held = [node.args.get(key) for key in _INTEGER_ARGUMENTS.get(type(node), ())]
    held = [value for arg in held for value in (arg if isinstance(arg, list) else [arg])]
    return [value for value in held if isinstance(value, exp.Expression)]


# The values Aurora DSQL never computes as a boolean, each 0 where MySQL's is (a shift as
# _BITWISE says): arithmetic, the bit operators, the numeric functions and aggregates. Not
# MIN / MAX: of their argument's type (MAX(name) a string), a number only when it is one.
_NUMBER_OPERATIONS = tuple(cls for cls in _NUMERIC_OPERATIONS if cls not in (exp.Min, exp.Max))
# The calls that return text. Of a binary string they return bytes on MySQL, and fail on Aurora DSQL.
_TEXT_CALLS = (
    exp.DPipe, exp.Replace, exp.Left, exp.Right, exp.Pad, exp.Repeat, exp.Reverse, exp.SubstringIndex,
)
# The functions PostgreSQL has for text only: over a bytea they fail (42883). A TRIM with no
# character to trim is one, and so is REGEXP_SUBSTR, which sqlglot has no node for.
_NO_BYTES_CALLS = (
    exp.Left, exp.Right, exp.Replace, exp.Upper, exp.Lower, exp.Pad, exp.Repeat, exp.Reverse,
    exp.Trim, exp.Ascii, exp.RegexpLike, exp.RegexpReplace, exp.RegexpInstr, exp.Anonymous,
)
# What a left-deep chain of thousands of operators (a + b + c is ((a + b) + c)) is made of:
# the typing reads walk one in a loop, not a Python frame per operator.
_CHAINED = (exp.Add, exp.Sub, exp.Mul, exp.Div, exp.Mod)
# The equality operators, which sqlglot reads left to right as MySQL does ((a = b) = c).
_EQUALITIES = (exp.EQ, exp.NEQ, exp.NullSafeEQ, exp.NullSafeNEQ)
# What compares a value with others.
_COMPARED = (*_IS_COMPARISONS, exp.NullSafeNEQ, exp.In, exp.Between, exp.Nullif, exp.Case)
# MySQL's window functions that return a row's value of their argument.
_VALUE_WINDOW_FUNCTIONS = (exp.Lag, exp.Lead, exp.FirstValue, exp.LastValue, exp.NthValue)
# The nodes whose value has their argument's scale, and carries its quotient: -x, SUM, MIN /
# MAX, ANY_VALUE, ABS, NULLIF, a window, a window's row value.
_ARGUMENT_SCALED = (
    exp.Neg, exp.Sum, exp.Min, exp.Max, exp.AnyValue, exp.Abs, exp.Nullif, exp.Window, *_VALUE_WINDOW_FUNCTIONS,
)
# The deepest a typing read walks into an expression: a deeper one is of unknown kind, and
# reported -- each level is a Python frame (a chain of operators is walked in a loop).
_MAX_TYPED_DEPTH = 200
# How many GREATEST / LEAST nests may sit inside each other behind a node that is not
# NULL-strict (IFNULL, IF, CASE, a function): each such level copies the inner nest into
# its own NULL test, doubling it, so deeper ones are reported instead.
_NEST_COPY_LIMIT = 3
# MySQL's composite interval units, by their parts, leftmost first.
_COMPOSITE_UNITS: "dict[str, tuple[str, ...]]" = {
    "YEAR_MONTH": ("year", "month"),
    "DAY_HOUR": ("day", "hour"),
    "DAY_MINUTE": ("day", "hour", "minute"),
    "DAY_SECOND": ("day", "hour", "minute", "second"),
    "DAY_MICROSECOND": ("day", "hour", "minute", "second", "microsecond"),
    "HOUR_MINUTE": ("hour", "minute"),
    "HOUR_SECOND": ("hour", "minute", "second"),
    "HOUR_MICROSECOND": ("hour", "minute", "second", "microsecond"),
    "MINUTE_SECOND": ("minute", "second"),
    "MINUTE_MICROSECOND": ("minute", "second", "microsecond"),
    "SECOND_MICROSECOND": ("second", "microsecond"),
}


def _null_strict(node: exp.Expression) -> bool:
    """Whether ``node`` is NULL exactly when an operand is (arithmetic, ABS, ROUND, FLOOR,
    CONCAT, a cast to a number or text), as MySQL computes it and as Aurora DSQL computes
    what the conversion writes -- a division (NULLIF(divisor, 0)) also for a 0 divisor, and
    NULLIF(x, v) when x is v."""
    if isinstance(node, _NULL_STRICT):
        return True
    if isinstance(node, exp.Nullif):
        return isinstance(node.expression, exp.Literal)
    return isinstance(node, exp.Cast) and _pg_type_kind(node.args.get("to")) in (_NUMERIC_KINDS | {"text"})


def _mysql_quotient_digits(dividend: int, divisor: int) -> int:
    """The fraction digits MySQL's exact division computes with -- compares, multiplies and
    writes in JSON -- truncated, for operands of these fraction digits (do_div_mod): each
    rounded up to whole 9-digit words, plus div_precision_increment (4) less what that
    rounding added, in whole words. 9 for integers (2 / 3 is 0.666666666), and for 1.5 / 7
    too; 18 for 1.25 / 1.5 or a quotient divided again."""
    words1, words2 = 9 * -(-dividend // 9), 9 * -(-divisor // 9)
    increment = max(0, 4 - (words1 - dividend) - (words2 - divisor))
    return 9 * -(-(words1 + words2 + increment) // 9)


def _mysql_interval_parts(text: str, unit: str) -> Optional[str]:
    """A composite interval amount (INTERVAL '1 2' DAY_HOUR) as MySQL reads it, written as
    an Aurora DSQL interval: a '-' before it negates the whole, any characters but digits
    separate the parts, parts left out are the leftmost ('1:30' DAY_MINUTE is 1 hour 30
    minutes), and a microsecond part of fewer than 6 digits is a fraction ('1.5'
    SECOND_MICROSECOND is 1.5 seconds), of 6 or more a count. YEAR_MONTH is its months.
    None for more parts than the unit has, which MySQL reads as NULL."""
    names = _COMPOSITE_UNITS[unit]
    body = text.lstrip()
    negative = body.startswith("-")
    runs = re.findall(r"\d+", body[1:] if negative else body)
    if len(runs) > len(names):
        return None
    values = [0] * (len(names) - len(runs)) + [int(run) for run in runs]
    if names[-1] == "microsecond" and runs and len(runs[-1]) < 6:
        values[-1] *= 10 ** (6 - len(runs[-1]))
    sign = -1 if negative else 1
    if unit == "YEAR_MONTH":
        return str(sign * (values[0] * 12 + values[1]))
    return " ".join(f"{sign * value} {name}" for value, name in zip(values, names))


def _mysql_materializes(query: exp.Expression) -> bool:
    """Whether MySQL materializes a view, derived table or CTE body -- computes its rows
    into a temporary table, each output at its type's scale -- rather than merging it into
    the query that reads it, which then computes with every digit a quotient carries: a
    UNION, GROUP BY, HAVING, DISTINCT, LIMIT, an aggregate or window of its own, no table,
    or an output holding a subquery that is not constant -- one that reads this query's own
    row (MySQL 8.4's merge rule, checked with EXPLAIN; (SELECT MAX(x) FROM t) AS m merges)."""
    while isinstance(query, exp.Subquery):
        query = query.this
    if not isinstance(query, exp.Select):
        return True
    if any(query.args.get(key) for key in ("group", "having", "distinct", "limit", "offset")):
        return True
    if not (query.args.get("from") or query.args.get("from_")):
        return True
    for node in query.walk(prune=lambda n: n is not query and isinstance(n, exp.Query)):
        if isinstance(node, (exp.AggFunc, exp.Window)) or (
            isinstance(node, exp.Anonymous) and (node.name or "").upper() in _ANONYMOUS_AGGREGATES
        ):
            return True
    own = _select_sources(query)
    for projection in query.expressions:
        if projection.find(exp.Query) is None:
            continue
        for column in projection.find_all(exp.Column):
            scope = column.find_ancestor(exp.Select)
            while scope is not None and scope is not query:
                if not column.table or any(_binds(item, column) for item in _select_sources(scope)):
                    break  # read inside the subquery (an unqualified name: by its own FROM)
                scope = scope.find_ancestor(exp.Select)
            if scope is query and (not column.table or any(_binds(item, column) for item in own)):
                return True
    return False


class _QuotientType(str):
    """The MySQL type (decimal(65,4)) the rewrite gives a derived table's or a CTE's column
    computed by a quotient (an AVG): MySQL merges such a body into the query that reads it,
    which shows the quotient at this scale. A column passed through keeps its table's type,
    whose digits are its own."""


def _aggregated(node: exp.Expression) -> Optional[exp.Expression]:
    """The value an aggregate reads (a DISTINCT one's single value); any other node's own
    ``this`` -- None where that is no expression (an Anonymous call's name: JSON_ARRAYAGG(x)
    OVER (...))."""
    value = node.this
    if isinstance(value, exp.Distinct):
        return value.expressions[0] if len(value.expressions) == 1 else None
    return value if isinstance(value, exp.Expression) else None


def _scalar_projection(subquery: exp.Subquery) -> Optional[exp.Expression]:
    """The value a scalar subquery returns: its SELECT's one output."""
    query = subquery.this
    if isinstance(query, exp.Select) and len(query.expressions) == 1:
        return query.expressions[0].unalias()
    return None


def _unshown(node: exp.Expression) -> exp.Expression:
    """An output as it is computed, without the rounding that shows it: MySQL reads an
    alias's own value, every digit. A CASE / IF shown branch by branch is copied with its
    branches unrounded."""
    value = node
    while isinstance(value, exp.Paren):
        value = value.this
    if value.meta.get(_SHOWN) is True:
        return value.this
    if value.meta.get(_SHOWN) != "branches":
        return node
    copy = value.copy()
    copy.meta.pop(_SHOWN, None)
    if isinstance(copy, exp.If):
        holders = [(copy, "true"), (copy, "false")]
    else:
        holders = [(branch, "true") for branch in copy.args.get("ifs") or ()] + [(copy, "default")]
    for holder, key in holders:
        branch = holder.args.get(key)
        if branch is not None:
            holder.set(key, _unshown(branch))
    return copy


def _never_null(node: exp.Expression) -> bool:
    """A value that is never NULL: a literal (not NULL), or a COALESCE that ends in one."""
    if isinstance(node, exp.Neg):
        node = node.this
    if isinstance(node, exp.Coalesce):
        return _never_null((node.expressions or [node.this])[-1])
    return isinstance(node, exp.Literal)


def _integer_literal(node: Optional[exp.Expression]) -> Optional[int]:
    """The value of an integer literal (``2``, ``-1``, and ``-(1)`` as MySQL stores it),
    else None."""
    while isinstance(node, exp.Paren):
        node = node.this
    if isinstance(node, exp.Neg):
        value = _integer_literal(node.this)
        return -value if value is not None else None
    if isinstance(node, exp.Literal) and not node.is_string and re.fullmatch(r"\d+", node.name):
        return int(node.name)
    return None


# What a value MySQL tests as a condition, and Aurora DSQL refuses there, is named in its
# note -- by its kind (:func:`_mysql_kind`) where it is not a string.
_CONDITION_KIND_NAMES = {
    "date": "a DATE", "datetime": "a DATETIME", "timestamp": "a TIMESTAMP", "time": "a TIME",
    "json": "a JSON value", "binary": "a binary string",
}


def _shown_value(value: exp.Expression) -> str:
    """A value as a note names it: as Aurora DSQL is given it, cut at 60 characters."""
    shown = value.sql(dialect=_POSTGRES)
    return shown if len(shown) <= 60 else shown[:57] + "..."


# An ENUM's or a SET's type: its own, or the one the Query Converter reads a column by that Schema
# Conversion changed (``smallint enum``).
_MEMBER_TYPE = re.compile(r"^\s*(enum|set)\s*\(|\s(enum|set)$", re.IGNORECASE)


def _condition_value_note(name: str, kind: str, declared: Optional[str]) -> str:
    """The note on ``name``, a value MySQL reads as a number where it tests a condition and
    Aurora DSQL refuses there (a string, a date, JSON, bytes), of ``kind`` -- an ENUM or a
    SET by its ``declared`` type, which Aurora DSQL tests by its value where Schema Conversion
    changed it to a number or a boolean: what to write instead."""
    refused = "and Aurora DSQL refuses it (42804: it needs a boolean)."
    member = _MEMBER_TYPE.search(declared or "")
    if member and kind in (*_NUMERIC_KINDS, "boolean"):
        refused = (
            "even '0'. Schema Conversion changed the column's type, so Aurora DSQL tests the value "
            "itself: 0 is false."
        )
    if member and "enum" in member[0].lower():
        return (
            f"{name} (an ENUM) is tested as a condition. MySQL reads it as its position in the "
            f"list there, true for every value in the list, {refused} Write {name} IS NOT NULL."
        )
    if member:
        test = f"{name} <> ''" if kind in ("text", "char") else f"{name} IS NOT NULL"
        return (
            f"{name} (a SET) is tested as a condition. MySQL reads it as the number its members' "
            f"bits make there, true for any set that is not empty, {refused} Write {test}."
        )
    if kind in ("text", "char"):
        return (
            f"{name} (a string) is tested as a condition. MySQL reads it as a number there ('a' "
            f"is false, '1' true), {refused} Write the test you mean, for example {name} <> '', "
            f"{name} IS NOT NULL, or (CAST({name} AS NUMERIC) <> 0) where it always holds a number."
        )
    return (
        f"{name} ({_CONDITION_KIND_NAMES.get(kind, 'not a number')}) is tested as a condition. "
        f"MySQL reads it as a number there, {refused} Write the test you mean, for example "
        f"{name} IS NOT NULL."
    )


def _listed(names: "Sequence[str]") -> str:
    """The values a note names, five at most."""
    return ", ".join(names[:5]) + (" ..." if len(names) > 5 else "")


# The number a text starts with, as MySQL reads it: a whole one, and one with a fraction and an
# exponent. No capturing group: PostgreSQL's SUBSTRING(x, pattern) would return only that.
_LEADING_INTEGER = r"^[[:space:]]*[+-]?[0-9]+"
_LEADING_NUMBER = r"^[[:space:]]*[+-]?(?:[0-9]+[.]?[0-9]*|[.][0-9]+)(?:[eE][+-]?[0-9]+)?"


def _text_as_number_note(names: "Sequence[str]") -> str:
    """The note on the texts (``names``) MySQL reads as numbers: compared with a number, in
    arithmetic, a numeric function or an aggregate, or stored in a number column. The CASE is
    what a CAST of one to a number is written as."""
    one = len(names) == 1
    example = next((name for name in names if re.fullmatch(r'[\w."]+', name)), "x")
    return (
        f"{_listed(names)} {'is' if one else 'are'} text, and MySQL reads {'it' if one else 'each'} as "
        "a number here: '12abc' is 12, and 'abc' is 0. Aurora DSQL refuses that (42883, or 42804 for a "
        "value stored in a number column), or fails at the first value that is not a number (22P02). To "
        f"compare it with a whole number, write the number as text: {example} = '5'. Elsewhere, write "
        f"CAST({example} AS NUMERIC), or, where some values are not numbers, the number each starts "
        f"with, as MySQL reads it: CASE WHEN NOT {example} IS NULL THEN COALESCE(CAST(SUBSTRING("
        f"{example}, '{_LEADING_NUMBER}') AS NUMERIC), 0) END."
    )


def _member_as_number_note(names: "Sequence[str]", *, changed: bool = False) -> str:
    """The note on the ENUM and SET columns (``names``) a statement reads as numbers -- text on
    Aurora DSQL, or ``changed`` to another type in Schema Conversion."""
    one = len(names) == 1
    held = (
        f"Schema Conversion changed {'its' if one else 'their'} type, so Aurora DSQL reads the value itself "
        "there ('1' is 1, wherever it is in the list): the statement returns other rows, or fails."
        if changed else
        "Aurora DSQL stores the value as text and has no such number, so the statement fails."
    )
    return (
        f"{_listed(names)} {'is an ENUM or SET column' if one else 'are ENUM or SET columns'}, and MySQL "
        f"reads {'it' if one else 'each'} as a number here: an ENUM value's position in the list, or the "
        f"sum of a SET's member bits. {held} Compare it with the value itself ({names[0]} = 'value'), or "
        f"write the number you need for each value: CASE {names[0]} WHEN 'value' THEN 1 ... END."
    )


def _number_in_member_note(values: "Sequence[str]") -> str:
    """The note on the numbers (``values``) a statement stores in an ENUM or SET column."""
    one = len(values) == 1
    return (
        f"{_listed(values)} {'is a number' if one else 'are numbers'}, stored in an ENUM or SET column. "
        "MySQL stores the ENUM value at that position in the list (1 is the first value), or the SET "
        "members whose bits the number holds. Aurora DSQL stores the number itself, or refuses it. Write "
        "the value as a string instead."
    )


def _bytes_call_note(calls: "Sequence[str]") -> str:
    """The note on ``calls`` of a function Aurora DSQL has for text only, over bytes."""
    return (
        f"{_listed(calls)} {'reads' if len(calls) == 1 else 'read'} bytes (a BLOB, BINARY or VARBINARY "
        "value). Aurora DSQL has the function for text only, so the statement fails there (42883). For the "
        "first n bytes, write SUBSTRING(x FROM 1 FOR n). If the bytes are text, decode them first: "
        "CONVERT_FROM(x, 'UTF8'). Otherwise, do this step in the application."
    )


def _bytes_extreme_note(calls: "Sequence[str]") -> str:
    """The note on ``calls`` of MIN or MAX over bytes."""
    extreme = calls[0].partition("(")[0]
    return (
        f"{_listed(calls)} {'reads' if len(calls) == 1 else 'read'} bytes (a BLOB, BINARY or VARBINARY "
        "value). Aurora DSQL has no MIN or MAX of bytes, so the statement fails there (42883). Write "
        f"{extreme}(ENCODE(x, 'hex')) for {extreme}(x): it returns the hex text, which sorts as the bytes do."
    )


def _bytes_as_number_note(names: "Sequence[str]") -> str:
    """The note on the bytes (``names``) MySQL reads as numbers."""
    one = len(names) == 1
    return (
        f"{_listed(names)} {'holds' if one else 'hold'} bytes (a BLOB, BINARY or VARBINARY value), and MySQL "
        f"reads {'them' if one else 'each'} as a number here: '12abc' is 12. Aurora DSQL reads no number from "
        "bytes, so the statement fails there (42883, 42846 for a CAST, or 42804 for a value stored in a number "
        "column). If the bytes are the text of a number, decode them first: "
        f"CAST(CONVERT_FROM({names[0]}, 'UTF8') AS NUMERIC)."
    )


def _date_as_number_note(names: "Sequence[str]", example: str, kind: str) -> str:
    """The note on the dates and times (``names``) MySQL reads as numbers, and the numbers it
    stores as dates, with what to write for ``example``, of ``kind``."""
    number = (
        f"REPLACE(CAST({example} AS TEXT), ':', '')" if kind == "time"
        else f"TO_CHAR({example}, 'YYYYMMDD{'' if kind == 'date' else 'HH24MISS'}')"
    )
    text = {"date": "2024-01-31", "time": "10:30:00"}.get(kind, "2024-01-31 10:30:00")
    used = (
        "is a date or a time used as a number, or a number used as a date" if len(names) == 1
        else "are dates or times used as numbers, or numbers used as dates"
    )
    return (
        f"{_listed(names)} {used}. In MySQL, 2024-01-31 is the number 20240131, and 10:30:00 is 103000. "
        "Aurora DSQL has no such number: the statement fails (42883, 42846 for a CAST, or 42804 for a stored "
        "value), or returns another value (a date plus 1 is the next day). To compare or store a date or a "
        f"time, write it as text: '{text}'. If you need the number itself, write CAST({number} AS NUMERIC)."
    )


_GROUPED_BYTES = "GROUP_CONCAT joins bytes (a BLOB / BINARY value)"
_JOINED_BYTES = "CONCAT / CONCAT_WS joins bytes (a BLOB / BINARY value) with text"


def _decoded_note(joins: str) -> str:
    """The note on bytes written as the text they hold where ``joins`` joins them."""
    return (
        f"{joins}: MySQL returns the bytes, Aurora DSQL decodes them here as UTF-8 (CONVERT_FROM) "
        "-- bytes that are not valid UTF-8 (a NUL byte included) raise an error there, failing "
        "every query that reads such a value."
    )


def _decimal_cast_note(names: "Sequence[str]") -> str:
    """The note on the DECIMAL columns (``names``) of more than 10 whole digits in a CAST(... AS
    DECIMAL)."""
    return (
        "CAST(... AS DECIMAL) is DECIMAL(10,0) in MySQL, and is written so. "
        f"{_listed(names)} can hold more than 10 digits before the decimal point. For such a value, MySQL "
        "returns 9999999999, and the statement fails on Aurora DSQL (22003). If you have such values, give "
        f"the cast enough digits: CAST({names[0]} AS DECIMAL(38,0))."
    )


def _bytes_as_text_note(name: str) -> str:
    """The note on the text of ``name``, a BINARY or BLOB column Schema Conversion changed to a
    type MySQL does not have."""
    return (
        f"MySQL reads the bytes of {name} here. Schema Conversion changed the column to a type that does "
        "not hold bytes, and Aurora DSQL reads that type's text: for a uuid, 36 characters with hyphens "
        "instead of 16 bytes. A length, a part or a hash of it is another value. Check what the "
        "statement needs."
    )


# How the type of a BINARY or BLOB column Schema Conversion changed to uuid ends.
UUID_BYTES = " uuid binary"
# Marks a literal of 16 bytes left in a statement that reads such a column.
_MAY_BE_UUID = "may_be_uuid"
# COALESCE / IFNULL and NULLIF: one type for all their values.
_FIRST_KNOWN = (exp.Coalesce, exp.Nullif)


def _uuid_bytes_note(written_as: str, *, swapped: bool) -> str:
    """The note on ``written_as``, which reads or gives the bytes of a column changed to uuid
    in a form Aurora DSQL has not. ``swapped``: BIN_TO_UUID() / UUID_TO_BIN() with a second
    argument."""
    swap = (
        " The second argument swaps the parts of the UUID's time. The uuid column holds them swapped, "
        "so its text is not the UUID that MySQL shows here."
        if swapped
        else ""
    )
    return (
        f"{written_as}: Schema Conversion changed this column of bytes to uuid. Aurora DSQL reads and writes "
        "it as text: 36 characters with hyphens ('00112233-4455-6677-8899-aabbccddeeff'), which are the 16 "
        f"bytes in their order. Write the value in that form.{swap}"
    )


def _any_value_of(names: "Sequence[str]") -> str:
    """The ANY_VALUE() a note on the columns ``names`` advises."""
    column = next((name for name in names if not name.endswith("*")), None)
    return f"ANY_VALUE({column})" if column is not None else "ANY_VALUE() of each column you need"


def _ungrouped_note(names: "Sequence[str]") -> str:
    """The note on the columns (``names``) a query with a GROUP BY reads outside an
    aggregate, of a table with no column in the GROUP BY."""
    one = len(names) == 1
    return (
        f"{_listed(names)} {'is' if one else 'are'} read outside an aggregate, and no column of "
        f"{'its' if one else 'their'} table is in the GROUP BY. MySQL accepts that where a join on a key "
        "gives each group one value. Aurora DSQL refuses it (42803): outside the GROUP BY, it accepts only "
        "columns of a table whose whole primary key is in the GROUP BY. Add "
        f"{'it' if one else 'them'} to the GROUP BY, which returns the same rows where each group has one "
        f"value, or write {_any_value_of(names)}."
    )


def _partly_grouped_note(
    names: "Sequence[str]", why: str, primary_key: "Sequence[str]" = (), missing: "Sequence[str]" = ()
) -> str:
    """The note on the columns (``names``) a query reads outside an aggregate, of a table with
    other columns in the GROUP BY: not its whole ``primary_key`` (``why`` is _NOT_THE_KEY;
    ``missing``: what the GROUP BY lacks of a key it has a part of), or it has none, or a
    ROLLUP's subtotals have none."""
    one = len(names) == 1
    its = "its" if one else "their"
    it = f"{its} columns" if all(name.endswith("*") for name in names) else "it" if one else "them"
    outside = f"{_listed(names)} {'is' if one else 'are'} read outside an aggregate"
    value = _any_value_of(names)
    if why == _ROLLED_UP:
        return (
            f"{outside}, and {'is' if one else 'are'} not in the GROUP BY. Aurora DSQL refuses it (42803): "
            "ROLLUP also returns subtotals, which have no primary key, so it accepts only the columns in "
            f"the GROUP BY. Write {value}. Adding {it} to the GROUP BY returns more subtotals."
        )
    if why == _NOT_THE_KEY:
        refused = (
            f", and neither {'it' if one else 'they'} nor the whole primary key of {its} table on Aurora "
            f"DSQL ({', '.join(primary_key)}) {'is' if one else 'are'} in the GROUP BY. "
            "Aurora DSQL refuses it (42803)."
        )
        whole = (
            f" If the grouped columns already identify one row of the table, add only {_listed(missing)}."
            if missing else " Adding the primary key makes each row of the table a group."
        )
    else:
        refused = (
            f", and {'is' if one else 'are'} not in the GROUP BY. Aurora DSQL refuses it (42803): outside "
            "the GROUP BY, it accepts only columns of a table whose whole primary key is in the GROUP BY, "
            f"and {its} source (a derived table, a CTE, a view or a table without a primary key) has none."
        )
        whole = ""
    return (
        f"{outside}{refused} MySQL accepts it where a UNIQUE NOT NULL key in the GROUP BY or a value "
        "the WHERE clause fixes gives each group one value, or without ONLY_FULL_GROUP_BY. Add "
        f"{it} to the GROUP BY where each group has one value, or write {value}, which takes it from one of "
        f"the group's rows.{whole}"
    )


def _one_row_note(names: "Sequence[str]") -> str:
    """The note on the columns (``names``) a query with an aggregate and no GROUP BY reads
    outside an aggregate."""
    one = len(names) == 1
    return (
        f"{_listed(names)} {'is' if one else 'are'} read outside an aggregate, in a query with an aggregate "
        "and no GROUP BY, which returns one row. MySQL takes the value from one of the rows it read. Aurora "
        f"DSQL refuses it (42803). Write {_any_value_of(names)}, which takes it from one of the rows too. "
        "In an ORDER BY, leave it out: there is one row to sort."
    )


def _distinct_order_note(names: "Sequence[str]") -> str:
    """The note on the ORDER BY items (``names``) a SELECT DISTINCT does not select."""
    return (
        f"A SELECT DISTINCT sorts by {_listed(names)}, which {'is' if len(names) == 1 else 'are'} not in "
        "its select list. Aurora DSQL refuses that (42P10). Sort by a selected column, its alias or its "
        "position, or sort in an outer query: SELECT ... FROM (SELECT DISTINCT ...) d ORDER BY ..."
    )


def _bit_operand_note(name: str, kind: str) -> str:
    """The note on ``name``, an operand of a bit operator that is no integer: a DOUBLE
    (``double``) or a string, a date, JSON or bytes (``other``)."""
    if kind == "double":
        return (
            f"A bit operator reads {name}, a double precision number on Aurora DSQL, which has no "
            "bit operator for one (42883). MySQL rounds it to a whole number first. Write "
            f"CAST({name} AS BIGINT), and check a value that ends in .5: the two may round it apart."
        )
    return (
        f"A bit operator reads {name}, which is not a number. MySQL makes a number of it (MySQL 8.0 "
        "computes over a binary string's bytes), and Aurora DSQL has no bit operator for it "
        "(42883). Write "
        f"CAST({name} AS BIGINT) where it always holds a whole number."
    )


def _unsigned_bits_note(name: str) -> str:
    """The note on ``name``, a bit operator's result whose top bit is, or may be, set."""
    return (
        f"MySQL's bit operators return an unsigned 64-bit number, so {name} can be "
        "9223372036854775808 or more there. Aurora DSQL returns the negative number with the same "
        "bits (~5 is 18446744073709551610 on MySQL, -6 on Aurora DSQL). Where the number itself is "
        f"used, write MOD(CAST({name} AS DECIMAL(20)) + 18446744073709551616, "
        "18446744073709551616). Another bit operator and a test against 0 need no change."
    )


def _negative_count_note(shift: str, count: str) -> str:
    """The note on ``shift``, whose count (``count``) is a negated value."""
    return (
        f"{shift} shifts by {count}, which can be negative. MySQL returns 0 for a negative count "
        "or one of 64 or more, and Aurora DSQL shifts by the count modulo 64. Write "
        f"CASE WHEN {count} NOT BETWEEN 0 AND 63 THEN 0 ELSE {shift} END."
    )


def mysql_rounds_conditions(server_settings: "Mapping[str, str]") -> bool:
    """Whether the source (its settings as Evaluation read them) is MySQL 5.7 or Aurora MySQL
    2, which rounds a fraction tested as a condition. False when its version was not read."""
    return (server_settings.get("version") or "").startswith("5.")


def _rounded_condition_note(name: str, *, whole: bool) -> str:
    """The note on ``name``, a DECIMAL, FLOAT or DOUBLE a MySQL 5.7 source tests as a
    condition: ``whole``, or as one of the conditions an AND joins."""
    if whole:
        return (
            f"MySQL 5.7 rounds {name} when it stands alone as the condition, so a value between "
            "-0.5 and 0.5 is false there and true here. "
            f"Write ROUND({name}) <> 0 to keep 5.7's reading, or {name} <> 0 to accept MySQL 8.0's."
        )
    return (
        f"{name} is one of the conditions an AND joins. MySQL 5.7 rounds it where its optimizer "
        "leaves it as a condition of its own (beside a primary-key lookup or a constant), and "
        "not elsewhere, so a value between -0.5 and 0.5 (0.5 itself too for a FLOAT or DOUBLE) "
        "can be false there and is true here. Check the rows with such a value and write the "
        "test you mean."
    )


def _untyped_condition_note(names: "Sequence[str]") -> str:
    """The note on the columns of unknown type a Query Converter statement tests as a
    condition: a number there fails on Aurora DSQL, a boolean runs."""
    one = len(names) == 1
    shown = ", ".join(names[:5]) + (" ..." if len(names) > 5 else "")
    first = names[0]
    return (
        f"{shown} {'is' if one else 'are'} tested as {'a condition' if one else 'conditions'} "
        f"(WHERE {first}, NOT {first}, {first} IS TRUE), and Aurora DSQL needs a boolean there. "
        "A TINYINT(1) or BOOLEAN column is one on Aurora DSQL and runs as written. For any other "
        f"number, write ({first} <> 0), which is true exactly where MySQL's test is. The "
        "converter writes this itself for a column whose type Evaluation read."
    )


def _untyped_comparison_note(names: "Sequence[str]") -> str:
    """The note on the comparisons a Query Converter statement compares with a value of
    unknown type: with a number, Aurora DSQL refuses it (42883)."""
    one = len(names) == 1
    shown = ", ".join(names[:5]) + (" ..." if len(names) > 5 else "")
    return (
        f"{shown} {'is' if one else 'are'} compared with a value whose type is not known. MySQL "
        "reads a comparison as the number 0 or 1 there, and on Aurora DSQL it is a boolean, which "
        "cannot be compared with a number (42883). Run Evaluation first, and the converter casts "
        f"it where the other value is a number; or write CAST({names[0]} AS INT). Beside a "
        "TINYINT(1) or BOOLEAN column it runs as written."
    )


def _untyped_extreme_note(names: "Sequence[str]") -> str:
    """The note on the MIN / MAX of a column of unknown type a Query Converter statement
    tests as a condition: of the column's type, a number only when the column is one."""
    one = len(names) == 1
    shown = ", ".join(names[:5]) + (" ..." if len(names) > 5 else "")
    return (
        f"{shown} {'is' if one else 'are'} tested as {'a condition' if one else 'conditions'}, "
        "and Aurora DSQL needs a boolean there. MIN and MAX return their column's type: for a "
        f"number, write ({names[0]} <> 0), which is true exactly where MySQL's test is, and for "
        "a string or a date the test you mean. The converter writes this itself for a column "
        "whose type Evaluation read."
    )


@functools.lru_cache(maxsize=1024)
def _mysql_decimal_scale(mysql_type: Optional[str]) -> Optional[int]:
    """The scale of an exact MySQL column type -- an integer's 0, DECIMAL(p,s)'s s (a
    DECIMAL without one is DECIMAL(10,0)) -- else None."""
    kind = _mysql_kind(mysql_type)
    if kind == "integer":
        return 0
    if kind != "decimal":
        return None
    match = re.match(r"^\w+\s*\(\s*\d+\s*,\s*(\d+)\s*\)", (mysql_type or "").strip())
    return int(match.group(1)) if match else 0


def _mysql_whole_digits(mysql_type: Optional[str]) -> int:
    """The digits a DECIMAL(p,s) column holds before its decimal point, 0 for another type --
    and for a precision of 38 or more, which an edited or a computed column is given."""
    match = re.match(r"^(?:decimal|numeric|dec|fixed)\s*\(\s*(\d+)", (mysql_type or "").strip(), re.IGNORECASE)
    precision = int(match.group(1)) if match else 38
    return precision - (_mysql_decimal_scale(mysql_type) or 0) if precision < 38 else 0


@functools.lru_cache(maxsize=1024)
def _mysql_kind(mysql_type: Optional[str]) -> Optional[str]:
    """What a MySQL column type holds, as the rewrites tell values apart: binary, boolean
    (TINYINT(1), a boolean on Aurora DSQL -- an unsigned one is a smallint there, an
    integer), integer, decimal, float4 / float8 (REAL / DOUBLE PRECISION on Aurora DSQL),
    char (CHAR(n): blank-padded there), date, datetime, timestamp, time, json, else text. Also
    other: a column Schema Conversion changed to a type MySQL does not have (a uuid, a jsonb),
    of which the rewrites know only that it is not text."""
    if not mysql_type:
        return None
    kind = mysql_type.lower().strip()
    if re.match(r"^(?:tiny|medium|long)?blob\b|^(?:var)?binary\b", kind):
        return "binary"
    if re.match(r"^tinyint\s*\(\s*1\s*\)(?!.*\b(?:unsigned|zerofill)\b)", kind):
        return "boolean"
    if re.match(r"^(?:tiny|small|medium|big)?int\b|^integer\b|^bit\b|^year\b|^serial\b", kind):
        return "integer"
    if re.match(r"^(?:decimal|numeric|dec|fixed)\b", kind):
        return "decimal"
    if re.match(r"^(?:float|real)\b", kind):
        return "float4"
    if re.match(r"^double\b", kind):
        return "float8"
    if re.match(r"^char\b", kind):
        return "char"
    for name in ("datetime", "timestamp", "date", "time", "json", "other"):
        if re.match(rf"^{name}\b", kind):
            return name
    return "text"


def _pg_type_kind(to: object) -> Optional[str]:
    """The kind (see :func:`_mysql_kind`) of a cast's target type."""
    if not isinstance(to, exp.DataType):
        return None
    t = exp.DataType.Type
    kinds = {
        t.DATE: "date", t.TIMESTAMP: "datetime", t.DATETIME: "datetime",
        t.TIMESTAMPTZ: "timestamp", t.TIME: "time", t.BOOLEAN: "boolean",
        t.TINYINT: "integer", t.SMALLINT: "integer", t.INT: "integer", t.BIGINT: "integer",
        t.DECIMAL: "decimal", t.FLOAT: "float4", t.DOUBLE: "float8",
        t.VARBINARY: "binary", t.BINARY: "binary", t.JSON: "json", t.JSONB: "json",
        t.TEXT: "text", t.VARCHAR: "text", t.NVARCHAR: "text", t.CHAR: "text",
        t.CHARACTER_SET: "text", t.UBIGINT: "decimal",
    }
    return kinds.get(to.this)


def _cast_charset(to: object) -> str:
    """The character set a cast to text names, in lower case ("" for none), "binary" for a cast to
    bytes."""
    if not isinstance(to, exp.DataType):
        return ""
    if to.this in (exp.DataType.Type.BINARY, exp.DataType.Type.VARBINARY):
        return "binary"
    named = to.args.get("kind") or "" if to.this == exp.DataType.Type.CHARACTER_SET else ""
    return (named.name if isinstance(named, exp.Expression) else str(named)).lower()


def table_type_index(tables: "Iterable[TableDef]") -> "dict[str, tuple]":
    """``{name: (name, ((lower-cased column, type), ...))}`` -- one shared entry per table,
    which every view's cache key over it references (a copy per view held one table's whole
    column list once per view, for the life of the server). By the table's exact name: MySQL
    on Linux keeps `Docs` and `docs` apart, and so does Aurora DSQL (the names are quoted),
    and a stored view names each table in the case MySQL keeps it -- `docs` is never `Docs`
    left out of the inventory. Only a Query Converter statement is read in another case
    (:func:`_column_type_resolver`). A TINYINT(1) -- a boolean on Aurora DSQL -- that the
    default conversion makes bigint (``converter.default_bigint_columns``: an identity key, or
    a column that references one) is typed ``bigint``. A condition on it is then written
    ``id <> 0`` and a number written to it stays a number: Aurora DSQL refuses a boolean in a
    bigint column (42804)."""
    # Imported here: the converter imports this module back (tests/test_mysql_view_sql.py).
    from dsql_migrator.core.converter import default_bigint_columns

    tables = list(tables or ())
    bigint = default_bigint_columns(tables)

    def _type(table: "TableDef", column: object) -> str:
        declared = (column.mysql_type or "").lower()
        if _mysql_kind(declared) == "boolean" and column.name in bigint.get(table.name, ()):
            return "bigint"
        return declared

    return dict(
        (
            table.name,
            (
                table.name,
                tuple(
                    (column.name.lower(), _type(table, column)) for column in table.columns
                ),
            ),
        )
        for table in tables
    )


class TableKey(NamedTuple):
    """What a MySQL GROUP BY over a table or a view is judged by (:func:`primary_key_index`)."""

    name: str
    columns: "Optional[tuple[str, ...]]"  # its primary key on Aurora DSQL, () for none; None: cannot be told
    # Its columns (lower-case) that have another type there than :func:`map_mysql_type` gives
    # the source's: a bigint identity's INT. "" for one that cannot be told.
    retyped: "tuple[tuple[str, str], ...]" = ()
    view: str = ""  # a view's definition, which names its columns


def primary_key_index(
    tables: "Iterable[TableDef]", views: "Iterable[ViewDef]" = ()
) -> "dict[str, TableKey]":
    """``{name: TableKey}`` as Schema Conversion creates each table on Aurora DSQL: the source's
    key, whatever its generated column becomes, and none for a table without one or a view. The
    key of a table whose CREATE TABLE Aurora DSQL refuses for it (a bytea column in it, or more
    than 8 columns) is the user's to choose: not told. The other primary keys an edit gives a
    table are the caller's to put in."""
    from dsql_migrator.core.converter import _DSQL_MAX_PK_COLUMNS, bytea_key_parts, default_bigint_columns

    tables = list(tables or ())
    bigint = default_bigint_columns(tables)
    keys = {}
    for table in tables:
        refused = len(table.primary_key) > _DSQL_MAX_PK_COLUMNS or bytea_key_parts(table)[0]
        keys[table.name] = TableKey(
            table.name,
            None if refused else tuple(table.primary_key),
            tuple((column.lower(), "bigint") for column in sorted(bigint.get(table.name, ()))),
        )
    for view in views or ():
        keys.setdefault(view.name, TableKey(view.name, (), (), (view.definition or "").strip()))
    return keys


@functools.lru_cache(maxsize=1024)
def target_column_type(mysql_type: str) -> Optional[str]:
    """The type Schema Conversion gives a MySQL type by default, as sqlglot writes it:
    ``decimal(10, 2)``, ``varchar(9)``. None when it cannot be told."""
    from dsql_migrator.core.converter import map_mysql_type

    try:
        mapped = exp.DataType.build(map_mysql_type(mysql_type)[0], dialect=_POSTGRES)
    except (ValueError, sqlglot.errors.SqlglotError):
        return None
    return mapped.sql(dialect=_POSTGRES).lower()


@functools.lru_cache(maxsize=1024)
def _view_column_names(definition: str) -> "Optional[tuple[str, ...]]":
    """The columns (lower-case) of a MySQL view, by its definition: MySQL stores each output with
    its name. None when they cannot be told."""
    try:
        parsed = sqlglot.parse_one(definition, read=_MySqlViewDialect)
    except (sqlglot.errors.SqlglotError, RecursionError):
        return None
    listed: "Sequence[str]" = ()
    if isinstance(parsed, exp.Create):
        if isinstance(parsed.this, exp.Schema):
            listed = [column.name for column in parsed.this.expressions]
        parsed = parsed.expression
    names = listed or (parsed.named_selects if isinstance(parsed, exp.Query) else ())
    return tuple(name.lower() for name in names) if names and "*" not in names and all(names) else None


_MYSQL_QUALIFIED_NAME = re.compile(r"`((?:[^`]|``)+)`\s*\.\s*`((?:[^`]|``)+)`")
_MYSQL_QUOTED_NAME = re.compile(r"`((?:[^`]|``)+)`")


def _mysql_view_reads(name: str, definition: str, views: "Collection[str]") -> "set[str]":
    """The views of ``views`` (by name) a MySQL view's body names, as
    :func:`view_column_types` finds the tables it reads: `db`.`name`, and a bare `name` of
    the view's own schema. A column spelled like a view is a false read, which only orders
    (and only widens the cache key of a conversion given the read-only views it reads)."""
    schema, _ = _split_qualified(name)
    found = {
        key
        for db, bare in _MYSQL_QUALIFIED_NAME.findall(definition)
        if (key := f"{db.replace('``', '`')}.{bare.replace('``', '`')}") in views
    }
    if schema is not None:
        found.update(
            key
            for bare in _MYSQL_QUOTED_NAME.findall(definition)
            if (key := f"{schema}.{bare.replace('``', '`')}") in views
        )
    found.discard(name)
    return found


def mysql_type_index(
    tables: "Iterable[TableDef]",
    views: "Iterable[ViewDef]" = (),
    zone: "Optional[SourceZone]" = None,
) -> "dict[str, tuple]":
    """:func:`table_type_index`, plus an entry for each MySQL view another view reads (G188):
    its columns typed as its own conversion types them -- one it passes on as the column it
    reads, a computed one by what it computes -- so a view over a view reads a TIMESTAMP
    column, and writes the clock it meets (``zone``: the source's, as convert_view is given
    it), as a view over the table does. Each view is typed after the views it reads, by the
    cached conversion :meth:`SchemaConverter.convert_view` then reuses; one whose body does
    not convert, or whose columns cannot be told, gets no entry and is read untyped. The
    index of :func:`mysql_view_index`."""
    return mysql_view_index(tables, views, zone)[0]


def mysql_view_index(
    tables: "Iterable[TableDef]",
    views: "Iterable[ViewDef]" = (),
    zone: "Optional[SourceZone]" = None,
    rounds_conditions: bool = False,
) -> "tuple[dict[str, tuple], frozenset[str]]":
    """``(type index, read-only views)``: :func:`mysql_type_index`, and the names of the
    MySQL views another view reads that Aurora DSQL cannot write through -- the converted
    view fails :func:`_mysql_view_writable_through`, or the view it reads is one of these.
    PostgreSQL judges only the view it creates: a check option over such a view is
    accepted, and every write through it then fails, so its conversion leaves the option out
    with a note (:func:`view_check_option_note`). One walk, each view after the views it
    reads, for both, by the cached conversion the view itself gets (``rounds_conditions``:
    :func:`mysql_rounds_conditions`)."""
    tables, views = list(tables or ()), list(views or ())
    index = table_type_index(tables)
    keys = primary_key_index(tables, views)
    bodies = {
        view.name: (view.definition or "").strip()
        for view in views
        if not getattr(view, "unsupported_kind", None) and (view.definition or "").strip()
    }
    reads = {name: _mysql_view_reads(name, body, bodies) for name, body in bodies.items()}
    shifted = zone if zone is not None and zone.shifts else None
    done: set[str] = set()
    read_only: set[str] = set()
    for start in sorted(set().union(*reads.values()) if reads else ()):
        if start in done:
            continue
        # Depth first, each view after what it reads (MySQL refuses a cycle; a false read's
        # is broken where it closes).
        path, pending = [start], [iter(sorted(reads[start]))]
        while path:
            following = next(pending[-1], None)
            if following is not None:
                if following not in done and following not in path:
                    path.append(following)
                    pending.append(iter(sorted(reads[following])))
                continue
            name = path.pop()
            pending.pop()
            done.add(name)
            body = bodies[name]
            converted = _mysql_view_conversion(
                name,
                body,
                view_column_types(body, index, schema=_split_qualified(name)[0]),
                shifted,
                tuple(sorted(reads[name] & read_only)),
                rounds_conditions,
                view_primary_keys(body, keys, schema=_split_qualified(name)[0]),
            )
            if converted is not None and converted[4]:
                index[name] = (name, converted[4])
            # One whose body does not convert is the user's to rewrite: not judged.
            if converted is not None and not converted[5]:
                read_only.add(name)
    return index, frozenset(read_only)


def _type_source_items(entry: Optional[exp.Expression]) -> "list[exp.Expression]":
    """The sources one FROM entry brings into scope: a table and the tables it joins, a
    derived table, and a parenthesised join's own entries -- MySQL stores every JOIN as
    ``from (a join b on (...))``, nested ones as ``((a join b) join c)``, and one that
    starts with a derived table as ``((select ...) x join b on (...))``, sqlglot hanging b
    on x."""
    out: list = []
    pending = [entry] if isinstance(entry, exp.Expression) else []
    while pending:
        current = pending.pop(0)
        while isinstance(current, exp.Subquery) and not current.args.get("alias") and isinstance(
            current.this, (exp.Table, exp.Subquery)
        ):
            pending[:0] = [
                j.this for j in (current.args.get("joins") or []) if isinstance(j.this, exp.Expression)
            ]
            current = current.this
        out.append(current)
        if isinstance(current, (exp.Table, exp.Subquery)):
            pending.extend(
                j.this for j in (current.args.get("joins") or []) if isinstance(j.this, exp.Expression)
            )
    return out


def _select_sources(select: exp.Select) -> "list[exp.Expression]":
    from_ = select.args.get("from") or select.args.get("from_")
    entries = [from_.this] if from_ is not None and isinstance(from_.this, exp.Expression) else []
    entries += [join.this for join in select.args.get("joins") or () if isinstance(join.this, exp.Expression)]
    return [item for entry in entries for item in _type_source_items(entry)]


def _type_scope(node: exp.Expression) -> Optional[exp.Expression]:
    """The query a column reference is read in: its SELECT, UPDATE or DELETE -- or the
    INSERT whose ON DUPLICATE KEY UPDATE (ON CONFLICT) it sits in."""
    child, parent = node, node.parent
    while parent is not None:
        if isinstance(parent, (exp.Select, exp.Update, exp.Delete)):
            return parent
        if isinstance(parent, exp.Insert) and child is parent.args.get("conflict"):
            return parent
        child, parent = parent, parent.parent
    return None


def _scope_sources(scope: exp.Expression) -> "list[exp.Expression]":
    """The sources a :func:`_type_scope` query reads: a SELECT's FROM and JOINs, the
    table an UPDATE or DELETE writes with what it joins or reads (FROM / USING), the
    table an INSERT writes."""
    if isinstance(scope, exp.Select):
        return _select_sources(scope)
    if isinstance(scope, exp.Insert):
        target = scope.this.this if isinstance(scope.this, exp.Schema) else scope.this
        return [target] if isinstance(target, exp.Table) else []
    entries = [scope.this]
    from_ = scope.args.get("from") or scope.args.get("from_")
    if isinstance(from_, exp.From):
        entries.append(from_.this)
    using = scope.args.get("using")
    entries += using if isinstance(using, list) else []
    return [item for entry in entries if isinstance(entry, exp.Expression) for item in _type_source_items(entry)]


def _binds(
    item: exp.Expression,
    column: exp.Column,
    columns: "Optional[Callable[[exp.Expression], Optional[Mapping[str, object]]]]" = None,
) -> bool:
    """Whether MySQL reads ``column``'s qualifier as ``item`` (find_field_in_table_ref): it
    names the item -- its alias, or an unaliased table's name -- and a database the column
    is written with is the item's own: a derived table, a LATERAL or a CTE has none, so
    `db`.`t`.`col` never reads one. MySQL reads `db`.`alias`.`col` as an aliased table only
    when the table has the column (and stores it `alias`.`col` then): one the inventory
    (``columns``) says lacks it is a source further out."""
    if item.alias_or_name != column.table:
        return False
    db = column.args.get("db")
    if db is not None and (not isinstance(item, exp.Table) or _cte_named(item) is not None):
        return False
    own = item.args.get("db") if isinstance(item, exp.Table) else None
    if not (db is None or own is None or own.name == db.name):
        return False
    if db is not None and columns is not None and isinstance(item, exp.Table) and item.args.get("alias") is not None:
        held = columns(item)
        return held is None or column.name.lower() in held
    return True


def _cte_named(table: exp.Table) -> Optional[exp.CTE]:
    """The CTE of an enclosing WITH a table written without its schema reads: from the end
    of its own body, for a CTE that is not recursive -- inside that body, and in an earlier
    sibling's, the name is the real table."""
    if table.args.get("db") is not None:
        return None
    name = table.name.lower()
    node = table
    while node.parent is not None:
        parent = node.parent
        visible: list = []
        if isinstance(parent, exp.With) and isinstance(node, exp.CTE):
            visible = parent.expressions
            if not parent.args.get("recursive"):
                visible = visible[: next(i for i, cte in enumerate(visible) if cte is node)]
        else:
            with_ = parent.args.get("with") or parent.args.get("with_")
            if isinstance(with_, exp.With) and node is not with_:
                visible = with_.expressions
        found = next((cte for cte in visible if cte.alias.lower() == name), None)
        if found is not None:
            return found
        node = parent
    return None


# The MySQL type a computed column of each kind (see :func:`_mysql_kind`) is typed as.
_KIND_TYPES: "dict[str, str]" = {
    "binary": "blob", "boolean": "tinyint(1)", "integer": "bigint", "float4": "float",
    "float8": "double", "char": "char", "date": "date", "json": "json", "text": "text",
    "other": "other",
}


class _BodyHolder:
    """What :meth:`_ColumnTypes.projected` reads of a derived table -- its body and alias --
    for a view's body, which keeps its own parent (a Subquery around it would take it)."""

    def __init__(self, body: exp.Expression, alias: "Optional[exp.TableAlias]") -> None:
        self.this = body
        self.args = {"alias": alias}


class _TableNames:
    """The one table of ``names`` a table's name in a statement means: by its exact name -- with
    ``bare_names`` (a Query Converter statement) also in another case, and one written without
    its schema by its name alone, each when only one table can be meant."""

    def __init__(self, names: "Iterable[str]", *, bare_names: bool) -> None:
        self._names = frozenset(names)
        self._bare_names = bare_names
        self._folded: dict[str, list[str]] = {}
        self._bare: dict[str, list[str]] = {}
        self._bare_folded: dict[str, list[str]] = {}
        if bare_names:
            for table in self._names:
                self._folded.setdefault(table.lower(), []).append(table)
                short = table.rsplit(".", 1)[-1]
                self._bare.setdefault(short, []).append(table)
                self._bare_folded.setdefault(short.lower(), []).append(table)

    def find(self, key: str, *, bare: bool) -> Optional[str]:
        """The table ``key`` names, written without its schema (``bare``) or with it."""
        if key in self._names:
            return key
        owners = [self._folded.get(key.lower())]
        if bare:
            owners.append(self._bare.get(key) or self._bare_folded.get(key.lower()))
        return next((found[0] for found in owners if found and len(found) == 1), None)


class _ColumnTypes:
    """The resolver :func:`_column_type_resolver` returns: ``node -> MySQL type``.

    A derived table's or CTE's column is read off the body that defines it -- a computed
    one by :attr:`typed_by`, which the rewrite sets (by what the expression computes: a
    quotient a decimal of its scale)."""

    def __init__(
        self,
        column_types: "Sequence[tuple[str, Sequence[tuple[str, str]]]]",
        *,
        bare_names: bool,
        primary_keys: "Sequence[TableKey]" = (),
    ) -> None:
        self._types: dict[str, dict[str, str]] = {table: dict(columns) for table, columns in column_types}
        self._names = _TableNames(self._types, bare_names=bare_names)
        self._keys = {key.name: key for key in primary_keys}
        self._key_names = _TableNames(self._keys, bare_names=bare_names)
        # Per table reference and per derived table / CTE: a WITH above it, or a body's
        # select list, is read once however many columns ask.
        self._looked_up: dict[int, tuple] = {}
        self._projections: dict[int, tuple] = {}
        # Per (select, position): a computed column is typed once, however many readers
        # ask -- typing it asks about its body's own columns, and so on down a nest of
        # derived tables, which re-typed each level per reader (exponential in the depth).
        self._computed: dict[tuple, tuple] = {}
        self._typing: set = set()
        self.typed_by: "Optional[Callable[[exp.Expression], Optional[str]]]" = None
        self._scopes: dict[int, tuple] = {}
        # Per scope, the names its USING / NATURAL joins make one column (see _coalesced).
        self._joins: dict[int, tuple] = {}
        # Per node, the CTEs a table under it reads by name (see _cte).
        self._visible: dict[int, tuple] = {}

    def __call__(self, node: exp.Expression) -> Optional[str]:
        return self._typed(self._value(node))

    def _cte(self, table: exp.Table) -> Optional[exp.CTE]:
        """:func:`_cte_named`, what each node on the way up makes visible remembered: walked to
        the root per table, a UNION of thousands of branches -- which nests them that deep --
        made typing a statement quadratic in its length."""
        if table.args.get("db") is not None:
            return None
        path: list = []
        node: exp.Expression = table
        visible: dict = {}
        while node.parent is not None:
            cached = self._visible.get(id(node))
            if cached is not None and cached[0] is node:
                visible = cached[1]
                break
            path.append(node)
            node = node.parent
        for node in reversed(path):
            parent = node.parent
            own: list = []
            if isinstance(parent, exp.With) and isinstance(node, exp.CTE):
                own = parent.expressions
                if not parent.args.get("recursive"):
                    own = own[: next(i for i, cte in enumerate(own) if cte is node)]
            else:
                with_ = parent.args.get("with") or parent.args.get("with_")
                if isinstance(with_, exp.With) and node is not with_:
                    own = with_.expressions
            if own:
                inner: dict = {}
                for cte in own:
                    inner.setdefault(cte.alias.lower(), cte)
                for name, cte in visible.items():
                    inner.setdefault(name, cte)
                visible = inner
            self._visible[id(node)] = (node, visible)
        return visible.get(table.name.lower())

    def _table(self, key: str, *, bare: bool) -> "Optional[dict[str, str]]":
        """The inventory's columns of the table ``key`` names (:meth:`_TableNames.find`)."""
        name = self._names.find(key, bare=bare)
        return self._types[name] if name is not None else None

    def _key(self, source: exp.Expression) -> Optional[TableKey]:
        """The :func:`primary_key_index` entry of the table or view a FROM source names."""
        if not isinstance(source, exp.Table) or self._cte(source) is not None:
            return None
        db = source.args.get("db")
        name = self._key_names.find(
            f"{db.name}.{source.name}" if db is not None else source.name, bare=db is None
        )
        return self._keys[name] if name is not None else None

    def primary_key(self, source: exp.Expression) -> "Optional[tuple[str, ...]]":
        """The columns of the primary key a FROM source has on Aurora DSQL: none for a derived
        table, a CTE, a view or a table without one. ``None`` when it cannot be told (a table
        the inventory lacks)."""
        if isinstance(source, (exp.Subquery, exp.Lateral)):
            return () if isinstance(source.this, exp.Query) else None
        if not isinstance(source, exp.Table):
            return None
        if self._cte(source) is not None:
            return ()
        key = self._key(source)
        return key.columns if key is not None else None

    def column_names(self, source: exp.Expression) -> "Optional[Collection[str]]":
        """The columns (lower-case) a FROM source brings: :meth:`table_types`' or, for a view
        without types, those its definition names."""
        types = self.table_types(source)
        if types is not None:
            return types
        key = self._key(source)
        return _view_column_names(key.view) if key is not None and key.view else None

    def target_type(self, source: exp.Expression, column: str) -> Optional[str]:
        """The type a FROM source's ``column`` (lower-case) has on Aurora DSQL, as
        :func:`target_column_type` writes it. None when it cannot be told: also a number a derived
        table or a CTE passes on, whose table may have it as a bigint identity."""
        declared = (self.table_types(source) or {}).get(column)
        if not isinstance(declared, str):
            return None
        key = self._key(source)
        if key is not None:
            retyped = dict(key.retyped).get(column)
            return target_column_type(declared) if retyped is None else retyped or None
        if _mysql_kind(declared) in ("integer", "decimal", "boolean") and declared not in ("bigint", "bigint(20)"):
            return None
        return target_column_type(declared)

    def base_columns(self, source: exp.Expression) -> "Optional[Mapping[str, str]]":
        """The inventory's columns of the base table a FROM source names (None for a CTE, a
        derived table, or a table it lacks)."""
        if not isinstance(source, exp.Table) or self._cte(source) is not None:
            return None
        db = source.args.get("db")
        return self._table(f"{db.name}.{source.name}" if db is not None else source.name, bare=db is None)

    def table_types(self, source: Optional[exp.Expression]) -> "Optional[Mapping[str, object]]":
        """The columns a FROM source brings, by lower-cased name: a table's types, a derived
        table's or CTE's as :meth:`projected` reads them; None when they cannot be told
        (another view, a table the inventory lacks)."""
        if isinstance(source, (exp.Subquery, exp.Lateral)):
            return self.projected(source)
        if not isinstance(source, exp.Table):
            return None
        cached = self._looked_up.get(id(source))
        if cached is not None and cached[0] is source:
            return cached[1]
        cte = self._cte(source)
        if cte is not None:
            found: "Optional[Mapping[str, object]]" = self.projected(cte)
        else:
            found = self.base_columns(source)
        self._looked_up[id(source)] = (source, found)
        return found

    def projected(self, holder: exp.Expression) -> "Optional[Mapping[str, object]]":
        """A derived table's or CTE's columns, by the select list of the body that defines
        them: a bare column of a typed source its type, read in the body's own scope;
        ``SELECT *`` its sources' columns; a computed one the (select, position)
        :attr:`typed_by` types when asked. A UNION's where every branch agrees -- the list of
        them where they do not, of no type (:meth:`values_of` reads it) -- a recursive
        CTE's by its non-recursive SELECTs (MySQL types it by them). None when its columns
        cannot be told."""
        cached = self._projections.get(id(holder))
        if cached is not None and cached[0] is holder:
            return cached[1]
        self._projections[id(holder)] = (holder, None)  # a body that reads itself tells nothing
        branches: list = []
        pending = [holder.this]
        while pending:
            node = pending.pop()
            while isinstance(node, (exp.Subquery, exp.Paren)):
                node = node.this
            if isinstance(node, exp.SetOperation):
                pending += [node.expression, node.this]
            elif isinstance(node, exp.Select):
                branches.append(node)
            else:
                return None
        if isinstance(holder, exp.CTE) and isinstance(holder.parent, exp.With) and holder.parent.args.get("recursive"):
            leading = []
            for branch in branches:
                if any(self._cte(table) is holder for table in branch.find_all(exp.Table)):
                    break
                leading.append(branch)
            branches = leading
        outputs: list = []
        for branch in branches:
            output = self._select_columns(branch)
            if output is None:
                return None
            outputs.append(output)
        if not outputs:
            return None
        alias = holder.args.get("alias")
        names = (
            [column.name.lower() for column in alias.columns]
            if isinstance(alias, exp.TableAlias) and alias.columns
            else [name for name, _ in outputs[0]]
        )
        columns: dict[str, object] = {}
        for position, name in enumerate(names):
            values = [output[position][1] if position < len(output) else None for output in outputs]
            agreed = len(values) == 1 or all(isinstance(v, str) and v == values[0] for v in values)
            columns.setdefault(name, values[0] if agreed else values)
        self._projections[id(holder)] = (holder, columns)
        return columns

    def values_of(self, column: exp.Expression) -> "list[object]":
        """What a derived table's or CTE's ``column`` holds, a UNION's by branch: each a MySQL
        type, the expression that computes it, or None (not known)."""
        found: dict[object, object] = {}
        pending = [self._value(column)]
        while pending:
            value = pending.pop()
            if isinstance(value, list):
                if id(value) not in found:  # a nest of UNIONs reads each one once
                    found[id(value)] = value
                    pending += value
            elif isinstance(value, tuple):
                select, position = value
                known = position < len(select.expressions)
                found[id(select), position] = select.expressions[position].unalias() if known else None
            else:
                found[value] = value
        return [value for value in found.values() if not isinstance(value, list)]

    def forget(self) -> None:
        """Read the derived tables and CTEs again: a select list has been written anew."""
        for read in (self._looked_up, self._projections, self._computed):
            read.clear()

    def outputs(
        self, body: exp.Expression, names: "Sequence[str]" = ()
    ) -> "Optional[tuple[tuple[str, str], ...]]":
        """``((lower-cased column, MySQL type or ""), ...)`` of a view's ``body``, as
        :meth:`projected` reads a derived table's -- named ``names`` when the view lists its
        columns -- for a view that reads this one (G188). None when they cannot be told."""
        alias = (
            exp.TableAlias(this=exp.to_identifier("v"), columns=[exp.to_identifier(n) for n in names])
            if names
            else None
        )
        columns = self.projected(_BodyHolder(body, alias))
        if not columns:
            return None
        return tuple((name, self._typed(value) or "") for name, value in columns.items())

    def _select_columns(self, select: exp.Select) -> "Optional[list[tuple[str, object]]]":
        out: list = []
        for position, projection in enumerate(select.expressions):
            expression = projection.unalias()
            if isinstance(expression, exp.Star) or (
                isinstance(expression, exp.Column) and isinstance(expression.this, exp.Star)
            ):
                qualifier = expression.table if isinstance(expression, exp.Column) else ""
                for source in _select_sources(select):
                    if qualifier and source.alias_or_name != qualifier:
                        continue
                    columns = self.table_types(source)
                    if columns is None:
                        return None
                    out.extend(columns.items())
                continue
            value = self._value(expression) if isinstance(expression, exp.Column) else (select, position)
            out.append((projection.alias_or_name.lower(), value))
        return out

    def _typed(self, value: object) -> Optional[str]:
        if not isinstance(value, tuple):
            return value if isinstance(value, str) else None
        select, position = value
        key = (id(select), position)
        if self.typed_by is None or key in self._typing or position >= len(select.expressions):
            return None
        cached = self._computed.get(key)
        if cached is not None and cached[0] is select:
            return cached[1]
        self._typing.add(key)
        try:
            typed = self.typed_by(select.expressions[position].unalias())
        finally:
            self._typing.discard(key)
        self._computed[key] = (select, typed)
        return typed

    def _scope(self, node: exp.Expression) -> Optional[exp.Expression]:
        """:func:`_type_scope`, remembered for every node on the way up: a column deep in a
        long predicate (thousands of ORs) climbs only to the first node another column has
        climbed, so typing a statement stays linear in its size."""
        path: list = []
        child, parent = node, node.parent
        scope = None
        while parent is not None:
            hit = self._scopes.get(id(child))
            if hit is not None and hit[0] is child:
                scope = hit[1]
                break
            path.append(child)
            if isinstance(parent, (exp.Select, exp.Update, exp.Delete)) or (
                isinstance(parent, exp.Insert) and child is parent.args.get("conflict")
            ):
                scope = parent
                break
            child, parent = parent, parent.parent
        for climbed in path:
            self._scopes[id(climbed)] = (climbed, scope)
        return scope

    def _value(self, node: exp.Expression) -> object:
        if not isinstance(node, exp.Column):
            return None
        name = node.name.lower()
        qualifier = node.table
        db = node.args.get("db")
        scope = self._scope(node)
        while scope is not None:
            listed = _scope_sources(scope)
            if qualifier:
                # EXCLUDED (an upsert's VALUES(col), rewritten) is the row it inserts.
                excluded = isinstance(scope, exp.Insert) and qualifier.upper() == "EXCLUDED"
                for item in listed:
                    if excluded or (db is None and item.alias_or_name == qualifier):
                        found = self.table_types(item)
                    elif (
                        item.alias_or_name != qualifier
                        or not isinstance(item, exp.Table)
                        or item.args.get("alias") is not None
                        or self._cte(item) is not None
                    ):
                        continue
                    elif item.args.get("db") is None:
                        # `db`.`table`.`col` FROM table, in a Query Converter statement: the
                        # session's database, which MySQL takes `db` to be.
                        found = self._table(f"{db.name}.{item.name}", bare=False)
                    elif item.args["db"].name == db.name:
                        found = self.table_types(item)
                    else:
                        continue
                    return found.get(name) if found is not None else None
            elif listed:
                tables = [self.table_types(item) for item in listed]
                holders = [t for t in tables if t is not None and name in t]
                if len(holders) == 1:
                    return holders[0][name]
                if (
                    len(holders) > 1
                    and all(t is not None for t in tables)
                    and self._coalesced(scope, listed, name)
                ):
                    # MySQL's one column of a USING / NATURAL join: of the type its sources
                    # agree on.
                    typed = {self._typed(holder[name]) for holder in holders}
                    return typed.pop() if len(typed) == 1 else None
                if holders or any(t is None for t in tables):
                    return None
            scope = self._scope(scope)
        return None

    def _coalesced(self, scope: exp.Expression, listed: "list[exp.Expression]", name: str) -> bool:
        """Whether a USING join naming ``name``, or a NATURAL join, joins ``scope``'s sources
        (``listed``): MySQL reads the unqualified ``name`` as the one column it makes of the
        sources' columns of that name (t JOIN u USING (n) ... WHERE n). Read once per scope."""
        cached = self._joins.get(id(scope))
        if cached is None or cached[0] is not scope:
            natural, names, seen = False, set(), set()
            for item in listed:
                node = item.parent
                while node is not None and node is not scope:
                    if isinstance(node, exp.Join) and id(node) not in seen:
                        seen.add(id(node))
                        natural = natural or (node.args.get("method") or "").upper() == "NATURAL"
                        using = node.args.get("using")
                        names.update(
                            part.name.lower() for part in (using if isinstance(using, list) else ())
                            if isinstance(part, exp.Expression)
                        )
                    node = node.parent
            cached = (scope, natural, frozenset(names))
            self._joins[id(scope)] = cached
        return cached[1] or name in cached[2]


def _column_type_resolver(
    column_types: "Sequence[tuple[str, Sequence[tuple[str, str]]]]",
    *,
    bare_names: bool = False,
    primary_keys: "Sequence[TableKey]" = (),
) -> _ColumnTypes:
    """``node -> MySQL type`` of a column reference, read from ``column_types`` (``(table,
    ((column, type), ...))``, column names lower-cased): through its qualifier -- matched
    exactly, as MySQL (on Linux) and the quoted output both do -- to the source of its own
    or an enclosing query (a SELECT's FROM / JOIN, a parenthesised join included, the table
    an UPDATE / DELETE / ON DUPLICATE KEY UPDATE writes) that MySQL binds it to, and for an
    unqualified column the one source of its query that has it -- a USING / NATURAL join's
    column the type its sources agree on (:meth:`_ColumnTypes._coalesced`). A column written
    `db`.`table`.`col` is the unaliased table of that database -- in a Query Converter
    statement also one written without it (the session's) -- and one read through an alias
    has lost its database by now (:func:`_drop_alias_db`). A derived table's or a CTE's
    column takes the type of what its body selects (:meth:`_ColumnTypes.projected`). A table
    is found by its exact name -- a stored view keeps MySQL's case; ``bare_names`` (a Query
    Converter statement): also in another case, and one written without its schema by its
    name alone, when only one table can be meant. ``None`` when it cannot be told (another
    view's column, a table the inventory lacks). ``primary_keys`` are the entries of
    :func:`primary_key_index` that :meth:`_ColumnTypes.primary_key` answers from."""
    return _ColumnTypes(column_types, bare_names=bare_names, primary_keys=primary_keys)


def _drop_alias_db(
    select: exp.Expression,
    columns: "Optional[Callable[[exp.Expression], Optional[Mapping[str, object]]]]" = None,
) -> None:
    """MySQL stores a column read through an ALIASED table (a merged view's) as
    `db`.`alias`.`col`; PostgreSQL refuses that (the alias is no relation of the schema):
    written ``alias.col``. The column is bound as MySQL binds it (:func:`_binds`, with the
    inventory's ``columns``), to the nearest source of that name and database that can hold
    it, so an inner query's alias of another database's table -- or of a table without the
    column -- leaves an outer `db`.`table`.`col`, and PostgreSQL binds that one where MySQL
    does."""
    for column in list(select.find_all(exp.Column)):
        if column.args.get("db") is None or not column.table:
            continue
        scope = _type_scope(column)
        while scope is not None:
            bound = next((item for item in _scope_sources(scope) if _binds(item, column, columns)), None)
            if bound is not None:
                if bound.args.get("alias") is not None:
                    column.set("db", None)
                    column.set("catalog", None)
                break
            scope = _type_scope(scope)


# MySQL's JSON_ARRAYAGG: an aggregate sqlglot keeps as an anonymous call (JSON_AGG once
# written for PostgreSQL).
_ANONYMOUS_AGGREGATES = frozenset({"JSON_ARRAYAGG", "JSON_AGG"})
# Operators that bind tighter than any comparison, IS, IN, BETWEEN or LIKE on both engines.
_ARITHMETIC = (
    exp.Add, exp.Sub, exp.Mul, exp.Div, exp.IntDiv, exp.Mod, exp.DPipe, exp.BitwiseAnd,
    exp.BitwiseOr, exp.BitwiseXor, exp.BitwiseLeftShift, exp.BitwiseRightShift,
)


def _is_aggregate(node: exp.Expression) -> bool:
    """An aggregate call as MySQL counts one: ANY_VALUE, an aggregate to sqlglot, is none --
    MySQL computes it row by row (it only waives ONLY_FULL_GROUP_BY)."""
    return (isinstance(node, exp.AggFunc) and not isinstance(node, exp.AnyValue)) or (
        isinstance(node, exp.Anonymous) and (node.name or "").upper() in _ANONYMOUS_AGGREGATES
    )


def _is_window_function(node: exp.Expression) -> bool:
    """A window's own function (SUM(x) OVER ()), which makes no group -- an aggregate inside
    it (SUM(SUM(x)) OVER ()) does."""
    parent = node.parent
    while isinstance(parent, (exp.RespectNulls, exp.IgnoreNulls)):
        node, parent = parent, parent.parent
    return isinstance(parent, exp.Window) and node.arg_key == "this"


def _put(node: exp.Expression, expression: exp.Expression) -> None:
    """Replace ``node`` with ``expression``, parenthesised when both are operators: bare, the
    alias ``a + b AS s`` in ``HAVING s * 2 > 10`` read a + b * 2 -- arithmetic under a
    comparison excepted, which reads the same either way."""

    def operator(value: Optional[exp.Expression]) -> bool:
        # AND / OR and the JSON arrows are functions to sqlglot too.
        return isinstance(value, (exp.Binary, exp.Unary, exp.Predicate)) and not isinstance(
            value, (exp.Paren, exp.Exists)
        )

    parent = node.parent
    if operator(expression) and operator(parent) and not (
        isinstance(expression, _ARITHMETIC) and isinstance(parent, exp.Predicate)
    ):
        expression = exp.Paren(this=expression)
    node.replace(expression)


def _source_holds(
    column_types: "Sequence[tuple[str, Sequence[tuple[str, str]]]]" = (),
) -> "Callable[[exp.Expression, str], Optional[bool]]":
    """``(select, column) ->`` whether a FROM source of that select -- or that one source --
    has the (lower-cased) column: a derived table or a CTE by its outputs, a table by
    ``column_types`` (the Evaluation inventory's :func:`table_type_index` entries; a table
    found by its name as :func:`_column_type_resolver` finds a Query Converter statement's).
    ``None`` when it cannot be told -- a table the inventory lacks, a ``*`` output, a
    LATERAL."""
    # The inventory by name, indexed when a lookup first asks for a table, and a table's
    # columns when it is asked for: a statement without HAVING or ANY_VALUE asks for none,
    # however many tables the inventory has. A name in another case, or without its
    # schema, is the one table that has it ("" when more do).
    entries: dict[str, "Sequence[tuple[str, str]]"] = {}
    columns: dict[str, frozenset] = {}
    folded: dict[str, str] = {}
    bare: dict[str, str] = {}
    bare_folded: dict[str, str] = {}
    # Per source: a WITH above it is walked once, however many names ask.
    looked_up: dict[int, tuple] = {}

    def index() -> None:
        if entries or not column_types:
            return
        for table, listed in column_types:
            entries[table] = listed
            short = table.rsplit(".", 1)[-1]
            for names, name in ((folded, table.lower()), (bare, short), (bare_folded, short.lower())):
                names[name] = "" if name in names else table

    def one(owner: Optional[str]) -> "Optional[frozenset]":
        if not owner:
            return None
        if owner not in columns:
            columns[owner] = frozenset(name for name, _type in entries[owner])
        return columns[owner]

    def outputs(node: exp.Expression) -> "Optional[frozenset]":
        names = node.alias_column_names or (
            node.this.named_selects if isinstance(node.this, exp.Query) else []
        )
        return frozenset(name.lower() for name in names) if names and "*" not in names else None

    def source_columns(item: exp.Expression) -> "Optional[frozenset]":
        if isinstance(item, exp.Subquery):
            return outputs(item)
        if not isinstance(item, exp.Table):
            return None
        if _cte_named(item) is not None:
            node = item.parent
            while node is not None:
                with_ = node if isinstance(node, exp.With) else (
                    node.args.get("with_") or node.args.get("with")
                )
                for cte in with_.expressions if isinstance(with_, exp.With) else ():
                    if cte.alias.lower() == item.name.lower():
                        return outputs(cte)
                node = node.parent
            return None
        db = item.args.get("db")
        key = f"{db.name}.{item.name}" if db is not None else item.name
        index()
        found = one(key) if key in entries else one(folded.get(key.lower()))
        if found is None and db is None:
            found = one(bare.get(key) or bare_folded.get(key.lower()))
        return found

    def holds(scope: exp.Expression, name: str) -> Optional[bool]:
        unknown = False
        for item in _select_sources(scope) if isinstance(scope, exp.Select) else (scope,):
            cached = looked_up.get(id(item))
            if cached is None or cached[0] is not item:
                cached = looked_up[id(item)] = (item, source_columns(item))
            if cached[1] is None:
                unknown = True
            elif name in cached[1]:
                return True
        return None if unknown else False

    return holds


# The arguments of a query that hold its sources -- a derived table, a CTE's body, an UPDATE /
# DELETE target's joins -- rather than an expression.
_SOURCE_ARGS = frozenset({"from_", "from", "joins", "with_", "with", "this", "using", "tables"})


def _reading_query(
    column: exp.Column,
    holds: "Callable[[exp.Select, str], Optional[bool]]",
    scope: "Optional[exp.Select]" = None,
    outward: "Optional[Callable[[exp.Select], Optional[exp.Select]]]" = None,
) -> Optional[exp.Select]:
    """The query whose FROM a column reads, searched outward as MySQL binds it: a qualified
    one the nearest with a source of that name; an unqualified one the nearest with a FROM,
    past one whose sources all lack it (``holds``: :func:`_source_holds`) -- a FROM-less
    query has no columns, so (SELECT COUNT(total)) reads the enclosing query's. ``None``
    when no query has it. ``scope`` is the column's own query and ``outward`` a query's
    enclosing one, when the caller has them (a walk of the column's whole expression)."""
    name = column.name.lower()
    if scope is None:
        scope = column.find_ancestor(exp.Select)
    while scope is not None:
        sources = _select_sources(scope)
        if column.table:
            if any(item.alias_or_name == column.table for item in sources):
                return scope
        elif sources and holds(scope, name) is not False:
            return scope
        scope = scope.find_ancestor(exp.Select) if outward is None else outward(scope)
    return None


def _aggregated_in(
    node: exp.Expression, holds: "Callable[[exp.Select, str], Optional[bool]]"
) -> Optional[exp.Select]:
    """The query an aggregate call is computed in, by SQL's rule (MySQL's and PostgreSQL's
    alike): the innermost one whose FROM its columns read -- an enclosing query when it
    reads only that one's, SELECT (SELECT MAX(o.total) FROM p) FROM orders o -- else the one
    it is written in. ``None`` when a column's query cannot be told."""
    read: set = set()
    for column in node.find_all(exp.Column):
        query = _reading_query(column, holds)
        if query is None:
            return None
        read.add(id(query))
    written = node.find_ancestor(exp.Select)
    scope = written
    while scope is not None and id(scope) not in read:
        scope = scope.find_ancestor(exp.Select)
    return scope if scope is not None else written


def _one_group(
    select: exp.Select, holds: "Callable[[exp.Select, str], Optional[bool]]"
) -> Optional[bool]:
    """Whether SQL makes ``select`` one group: by an aggregate written at its own level, or
    one in a subquery computed in it (:func:`_aggregated_in`) -- a window's own function and
    ANY_VALUE make none. ``None`` when an aggregate's query cannot be told."""
    unknown = False
    for node in select.find_all(exp.AggFunc, exp.Anonymous):
        if not _is_aggregate(node) or _is_window_function(node):
            continue
        if node.find_ancestor(exp.Select) is select:
            return True
        computed = _aggregated_in(node, holds)
        if computed is select:
            return True
        unknown = unknown or computed is None
    return None if unknown else False


def _resolved_holds(
    resolver: "Optional[_ColumnTypes]",
) -> "Callable[[exp.Expression, str], Optional[bool]]":
    """:func:`_source_holds`, by the resolver's columns."""

    def holds(scope: exp.Expression, name: str) -> Optional[bool]:
        types = [resolver.table_types(item) if resolver is not None else None for item in _select_sources(scope)]
        if any(columns is not None and name in columns for columns in types):
            return True
        return None if any(columns is None for columns in types) else False

    return holds


def _ordered_by_name(item: exp.Expression) -> bool:
    """Whether an ORDER BY item is a name alone, which both engines read as an output first --
    after BINARY too, which :func:`_rewrite_mysql_calls` reads itself."""
    key = item.this.unnest() if isinstance(item.this, exp.Expression) else None
    if isinstance(key, exp.Cast) and _cast_charset(key.args.get("to")) == "binary":
        key = key.this.unnest()
    return isinstance(key, exp.Column)


def _inline_order_aliases(tree: exp.Expression, resolver: "Optional[_ColumnTypes]", *, stored: bool) -> None:
    """Write a select-list alias in an ORDER BY expression (ORDER BY n IS NULL, n) as the value it
    names, in place: PostgreSQL reads an output name there only alone, else a column (42703). In
    an expression MySQL reads a FROM column of the name first -- a view (``stored``) has that one
    qualified. In a table not known the name is the alias, unless the alias's own value reads a
    column of that name (ABS(qty) AS qty)."""
    holds = _resolved_holds(resolver)
    for select in list(tree.find_all(exp.Select)):
        order = select.args.get("order")
        items = [item for item in order.expressions if not _ordered_by_name(item)] if order is not None else []
        aliases = {p.alias.lower(): p.this for p in select.expressions if isinstance(p, exp.Alias)} if items else {}
        for item in items if aliases else ():
            for column in list(item.walk(prune=lambda node: isinstance(node, exp.Query))):
                name = column.name.lower() if isinstance(column, exp.Column) and not column.table else ""
                if name not in aliases:
                    continue
                held = False if stored else holds(select, name)
                if held is None:
                    held = any(read.name.lower() == name for read in aliases[name].find_all(exp.Column))
                if not held:
                    _put(column, aliases[name].copy())


class _OneColumn(NamedTuple):
    """What PostgreSQL reads the one column of a USING or NATURAL join from."""

    sources: "tuple[int, ...]"  # the source -- each it may be, where a type is not known
    # Whether it is that source's column converted to the type of the other's, which is then no
    # column of the source to a GROUP BY. None: not known.
    converted: Optional[bool]


# Types PostgreSQL converts to one another in a join, the one it converts to last.
_JOINED_TYPES = (
    ("smallint", "int", "bigint", "decimal", "real", "double precision"),
    ("date", "timestamp", "timestamptz"),
)
_TEXT_TYPES = ("varchar", "char", "text")


def _joined_type(left: str, right: str) -> Optional[str]:
    """The type PostgreSQL gives the one column of a USING join of two types (measured on Aurora
    DSQL): of two lengths, the type without one; of two texts, the left one's; else the wider."""
    if left == right:
        return left
    bases = (left.split("(", 1)[0], right.split("(", 1)[0])
    if bases[0] == bases[1] or all(base in _TEXT_TYPES for base in bases):
        return bases[0]
    for types in _JOINED_TYPES:
        if all(base in types for base in bases):
            return max(bases, key=types.index)
    return None


def _source_named(item: exp.Expression, column: exp.Column) -> bool:
    """Whether a column's qualifier names a FROM source: its alias or its table -- `db`.`t`.`col`
    no alias, derived table or table of another database."""
    if item.alias_or_name.lower() != column.table.lower():
        return False
    db = column.args.get("db")
    if db is None:
        return True
    own = item.args.get("db") if isinstance(item, exp.Table) and item.args.get("alias") is None else None
    return isinstance(item, exp.Table) and item.args.get("alias") is None and (
        own is None or own.name.lower() == db.name.lower()
    )


class _QuerySources:
    """The FROM sources of one SELECT, by ``id``, and the columns of each where they are known."""

    def __init__(self, select: exp.Select, resolver: "Optional[_ColumnTypes]") -> None:
        self.select = select
        self._resolver = resolver
        self.items = {id(item): item for item in _select_sources(select)}
        self.places = {key: place for place, key in enumerate(self.items)}
        self.names = {
            key: resolver.column_names(item) if resolver is not None else None
            for key, item in self.items.items()
        }
        self.untyped = any(names is None for names in self.names.values())
        # What the select list calls each output with a name: an alias, or a column's own.
        self.outputs: "dict[str, exp.Expression]" = {}
        for output in select.expressions:
            if isinstance(output, exp.Alias) or isinstance(output, exp.Column) and not output.is_star:
                self.outputs.setdefault(output.alias_or_name.lower(), output.unalias())
        self._one_columns: "dict[str, Optional[_OneColumn]]" = {}

    def has(self, column: exp.Column) -> Optional[bool]:
        """Whether a source has ``column``: ``None`` when it cannot be told."""
        if column.table:
            return any(_source_named(item, column) for item in self.items.values())
        name = column.name.lower()
        if any(names is not None and name in names for names in self.names.values()):
            return True
        return None if self.untyped else False

    def read(self, column: exp.Column) -> "list[int]":
        """The sources a column may be one of: any, for a bare name only an untyped one can have
        (MySQL refuses a name two of them have), or that a USING or NATURAL join shares."""
        if column.table:
            return [key for key, item in self.items.items() if _source_named(item, column)]
        name = column.name.lower()
        held = self._holders(name)
        if self.untyped:
            return held if held and not self._shared(name) else list(self.items)
        one = self.one_column(name) if len(held) > 1 else None
        return held if one is None else list(one.sources)

    def cast_to_own_type(self, node: exp.Expression) -> Optional[bool]:
        """Whether a cast of a column is to the type the column has on Aurora DSQL, which
        PostgreSQL reads as the column. ``None`` when its type is not known."""
        column = _without_parens(node.this)
        if not isinstance(column, exp.Column) or self._resolver is None:
            return False
        held = self.read(column)
        own = {self._resolver.target_type(self.items[source], column.name.lower()) for source in held}
        if len(own) != 1 or None in own:
            return None
        return own == {node.args["to"].sql(dialect=_POSTGRES).lower()}

    def _holders(self, name: str) -> "list[int]":
        return [key for key, names in self.names.items() if names is not None and name in names]

    def _shared(self, name: str) -> bool:
        """Whether a USING or NATURAL join makes ``name`` one column."""
        return self._resolver is not None and self._resolver._coalesced(
            self.select, list(self.items.values()), name
        )

    def one_column(self, name: str) -> Optional[_OneColumn]:
        """The one column ``name`` (lower-case) of a USING or NATURAL join. ``None`` when there is
        none, or it cannot be told: a join in parentheses, a source not known."""
        if name not in self._one_columns:
            self._one_columns[name] = self._joined_column(name)
        return self._one_columns[name]

    def _joined_column(self, name: str) -> Optional[_OneColumn]:
        from_ = self.select.args.get("from") or self.select.args.get("from_")
        joins = self.select.args.get("joins") or []
        entries = [(from_.this, None), *((join.this, join) for join in joins)] if from_ is not None else []
        if len(entries) != len(self.items) or self.untyped or self._resolver is None:
            return None
        one: Optional[_OneColumn] = None
        kept: Optional[str] = None  # its type
        for item, join in entries:
            names = self.names.get(id(item))
            if names is None:
                return None
            if name not in names:
                continue
            own = self._resolver.target_type(item, name)
            if one is None:
                one, kept = _OneColumn((id(item),), False), own
                continue
            using = {part.name.lower() for part in join.args.get("using") or () if isinstance(part, exp.Expression)}
            if (join.args.get("method") or "").upper() != "NATURAL" and name not in using:
                return None
            joined = _joined_type(kept, own) if kept is not None and own is not None else None
            left, right = kept == joined, own == joined  # whether each keeps its type
            side = (join.args.get("side") or "").upper()
            if side == "RIGHT":
                one = _OneColumn((id(item),), None if joined is None else not right)
            elif side == "LEFT":
                one = one._replace(converted=None if joined is None else one.converted if left else True)
            elif joined is None:
                one = _OneColumn((*one.sources, id(item)), None)
            elif not left:
                one = _OneColumn((id(item),), False) if right else one._replace(converted=True)
            kept = joined
        return one


def _output_name(node: exp.Expression) -> str:
    """The name (lower-case) PostgreSQL gives an item of a select list, which a name alone in its
    ORDER BY reads first: CAST(ts AS date) is ts, CAST(n + 1 AS date) date, (SELECT name FROM t)
    name, MAX(x) max."""
    otherwise = ""
    while True:
        if isinstance(node, (exp.Alias, exp.Column)):
            return node.alias_or_name.lower()
        if isinstance(node, exp.Case):
            otherwise = otherwise or "case"
            node = node.args.get("default")
        elif isinstance(node, exp.Cast):
            otherwise = otherwise or node.args["to"].sql(dialect=_POSTGRES).split("(", 1)[0].lower()
            node = node.this
        elif isinstance(node, exp.Subquery) and node.selects:
            node = node.selects[0]
        elif isinstance(node, (exp.Paren, exp.Collate)):
            node = node.this
        elif isinstance(node, exp.Func) and not isinstance(node, exp.Connector):
            return node.sql(dialect=_POSTGRES).split("(", 1)[0].lower()
        else:
            return otherwise


# Why Aurora DSQL refuses a column outside an aggregate (:meth:`_GroupedQuery.refusal`), first
# in the tuple its note is written from.
_ONE_ROW = "one row"  # an aggregate and no GROUP BY
_NO_COLUMN = "no column"  # no column of its table is in the GROUP BY
_NOT_THE_KEY = "not the key"  # not the whole primary key, which follows, with what is missing
_NO_KEY = "no key"  # its source has no primary key
_ROLLED_UP = "rolled up"  # a ROLLUP's subtotals have no primary key


class _GroupedQuery(_QuerySources):
    """A query with a GROUP BY, or one an aggregate makes one row: what PostgreSQL lets it read
    outside an aggregate (else 42803)."""

    def __init__(
        self,
        select: exp.Select,
        resolver: "Optional[_ColumnTypes]",
        number: "Callable[[exp.Expression], Optional[int]]",
    ) -> None:
        super().__init__(select, resolver)
        self._number = number
        group = select.args.get("group")
        self.grouped = group is not None
        self.keys = {
            key: resolver.primary_key(item) if resolver is not None else None
            for key, item in self.items.items()
        }
        # A bare name of a table not known may be the enclosing query's, but for a derived table's.
        holder = select.parent
        self.correlated = select.find_ancestor(exp.Select, exp.Update, exp.Delete) is not None and not (
            isinstance(holder, (exp.Subquery, exp.CTE)) and isinstance(holder.parent, (exp.From, exp.Join, exp.With))
        )
        order = select.args.get("order")
        having = select.args.get("having")
        # The outputs a bare name may be, by the clause: alone in ORDER BY, and in a HAVING left
        # as written.
        self.named: "dict[int, Collection[str]]" = {id(having): self.outputs} if having is not None else {}
        alone = [item for item in (order.expressions if order is not None else ()) if _ordered_by_name(item)]
        if alone:
            self.named.update(dict.fromkeys(map(id, alone), {_output_name(item) for item in select.expressions}))
        self._selected: "Optional[tuple[list[exp.Expression], Optional[list[int]]]]" = None
        self.touched: set[int] = set()  # the sources a key reads
        self.columns: "set[tuple[int, str]]" = set()  # the keys that are a column
        self.converted: set[str] = set()  # the keys that are a join's one column, converted
        self.expressions: "set[Optional[int]]" = set()  # the others, by number
        self.rolled_up = False
        self.unread: set[int] = set()  # the sources a key reads by a position, no more told
        every: "set[tuple[int, Optional[str]]]" = self._group(group) if group is not None else set()
        # The sources a key reads, and those whose whole primary key is, in every grouping set.
        self.steady = {source for source, _column in every}
        self.missing = {
            key: tuple(column for column in columns or () if (key, column.lower()) not in every)
            for key, columns in self.keys.items()
        }
        self.whole = {key for key, columns in self.keys.items() if columns and not self.missing[key]}

    def _group(self, group: exp.Group) -> "set[tuple[int, Optional[str]]]":
        """Take the GROUP BY's keys; return the columns every grouping set has, and a source with
        no column (None) where a key only reads it."""
        every = self._take(group.expressions)
        for sets in group.args.get("grouping_sets") or ():
            taken = [self._take([one]) for one in sets.expressions]
            every |= set.intersection(*taken) if taken else set()
        for rolled in (*(group.args.get("rollup") or ()), *(group.args.get("cube") or ())):
            self.rolled_up = True
            if rolled.expressions:
                self._take(rolled.expressions)
            else:  # MySQL's WITH ROLLUP, of the keys before it
                every = set()
        return every

    def _take(self, keys: "Iterable[exp.Expression]") -> "set[tuple[int, Optional[str]]]":
        taken: "set[tuple[int, Optional[str]]]" = set()
        pending = list(keys)
        while pending:
            key = pending.pop()
            if isinstance(key, exp.Tuple):
                pending += key.expressions
                continue
            for meant in self._meant(_without_parens(key)):
                column, same = self._cast_column(meant)
                if same is not False:
                    held = self.read(column)
                    one = None if column.table or len(self._holders(column.name.lower())) < 2 else (
                        self.one_column(column.name.lower())
                    )
                    if one is not None and one.converted:
                        self.converted.add(column.name.lower())
                    else:
                        taken.update((source, column.name.lower()) for source in held)
                    touched = self.items if self.untyped and not column.table else held
                    taken.update((source, None) for source in touched)
                if same is not True:
                    self.expressions.add(self._number(meant))
                    taken.update(
                        (source, None) for read in meant.find_all(exp.Column) for source in self.read(read)
                    )
        self.touched.update(source for source, _column in taken)
        self.columns.update((source, column) for source, column in taken if column is not None)
        return taken

    def _cast_column(self, node: exp.Expression) -> "tuple[exp.Expression, Optional[bool]]":
        """``(column, same)`` of a key: whether it is that column to PostgreSQL -- one alone, or
        cast to the type it has (``None``: its type is not known)."""
        value = node
        while isinstance(value, exp.Cast):
            value = _without_parens(value.this)
        if not isinstance(value, exp.Column):
            return node, False
        return value, True if value is node else self.cast_to_own_type(node)

    def _meant(self, key: exp.Expression) -> "list[exp.Expression]":
        """What a key is: the select-list item of its position, a bare name's column, else the
        value of the output -- either, where the column cannot be told."""
        position = _integer_literal(key)
        if position is not None and 0 < position:
            if self._selected is None:
                self._selected = self._listing()
            selected, following = self._selected
            if position <= len(selected):
                return [selected[position - 1]]
            if following and position == len(selected) + 1 and not self.rolled_up:
                self.unread.update(following)
            elif following is not None:
                # Not told which column: read as if each * were one.
                for output in self.select.expressions[position - 1:position]:
                    self.unread.update(source for read in output.find_all(exp.Column) for source in self.read(read))
            return []
        output = self.outputs.get(key.name.lower()) if isinstance(key, exp.Column) and not key.table else None
        if output is None:
            return [key]
        value, has = _without_parens(output), self.has(key)
        if has is False:
            return [value]
        # A column two sources have, MySQL reads as the output; so does Aurora DSQL "Name", where
        # the column is name.
        certain = has and not self.untyped and len(self._holders(key.name.lower())) == 1 or (
            self._shared(key.name.lower())
        )
        folded = not key.this.args.get("quoted") or key.name == key.name.lower()
        return [key] if certain and folded else [key, value]

    def _listing(self) -> "tuple[list[exp.Expression], Optional[list[int]]]":
        """``(selected, following)``: what each position of the select list is, a ``*`` by the
        columns it lists -- up to one whose columns are not told, with the source of the first of
        those, where that is. ``None``: every position is told."""
        joins = self.select.args.get("joins") or []
        # The one columns of a USING or NATURAL join come before every other.
        in_order = len(joins) + 1 == len(self.items) and not any(
            join.args.get("using") or (join.args.get("method") or "").upper() == "NATURAL" for join in joins
        )
        selected: "list[exp.Expression]" = []
        for output in self.select.expressions:
            if not output.is_star:
                selected.append(_without_parens(output.unalias()))
                continue
            of_one = isinstance(output, exp.Column)  # t.*
            if not of_one and not in_order:
                return selected, []
            for source in self.read(output) if of_one else self.items:
                names = self._listed_names(source)
                if names is None:
                    return selected, [source]
                selected += [exp.column(name, table=self.items[source].alias_or_name) for name in names]
        return selected, None

    def _listed_names(self, source: int) -> "Optional[Collection[str]]":
        """The columns of a source as a ``*`` lists them. ``None`` when not known: also of a
        derived table or a CTE that selects a ``*`` itself, whose joins may put them in another
        order."""
        item, names = self.items[source], self.names[source]
        if names is None or self._resolver is None:
            return None
        body = item if isinstance(item, exp.DerivedTable) else self._resolver._cte(item)
        return None if body is not None and any(output.is_star for output in body.selects) else names

    def _reason(self, source: int) -> tuple:
        if not self.grouped:
            return (_ONE_ROW,)
        columns = self.keys[source]
        if self.rolled_up and (columns is not None or source in self.touched):
            return (_ROLLED_UP,)
        if source not in self.touched:
            return (_NO_COLUMN,)
        if not columns:
            return (_NO_KEY,)
        missing = self.missing[source]
        return (_NOT_THE_KEY, columns, missing if len(missing) < len(columns) else ())

    def _accepts(self, source: int, name: str) -> bool:
        """Whether the GROUP BY lets the query read a column -- also one of a source whose
        primary key is not known, when a key of every grouping set reads that source: it may be
        the whole key."""
        return (source, name) in self.columns or source in self.whole or source in self.unread or (
            self.keys[source] is None and source in self.steady
        )

    def refusal(self, column: exp.Column) -> "Optional[tuple]":
        """Why Aurora DSQL refuses ``column``, else ``None``."""
        held, name = self.read(column), column.name.lower()
        if not held or not column.table and name in self.converted:
            return None
        if any(self._accepts(source, name) for source in held):
            return None
        if self.correlated and self.has(column) is None and self.touched.intersection(held):
            return None
        # Each source it may be one of refuses it: named by one the GROUP BY reads, if any.
        return self._reason(next((source for source in held if source in self.touched), held[0]))

    def refused_stars(self, star: exp.Expression) -> "list[tuple[int, tuple]]":
        """``(source, why)`` of each source a ``*`` reads an ungrouped column of."""
        found: "list[tuple[int, tuple]]" = []
        for source in self.read(star) if isinstance(star, exp.Column) else self.items:
            names = self.names[source]
            if names is None:
                refused = source not in self.touched and source not in self.unread
            else:
                refused = any(
                    not self._accepts(source, name) for name in names
                    if isinstance(star, exp.Column) or self._listed_from(source, name)
                )
            if refused:
                found.append((source, self._reason(source)))
        return found

    def _listed_from(self, source: int, name: str) -> bool:
        """Whether a bare ``*`` reads the source's column: the one column of a USING or NATURAL
        join is listed once, from its own source."""
        if len(self._holders(name)) < 2 or not self._shared(name):
            return True
        one = self.one_column(name)
        return one is not None and one.sources == (source,) and name not in self.converted


def _without_parens(node: exp.Expression) -> exp.Expression:
    """A node without its parentheses, a subquery's second pair included."""
    while isinstance(node, exp.Paren) or isinstance(node, exp.Subquery) and isinstance(node.this, exp.Subquery) and (
        node.args.get("alias") is None
    ):
        node = node.this
    return node


class _Bound(NamedTuple):
    """The query a column is read in, for :func:`_expression_numbers`."""

    query: exp.Select
    outer: "Optional[_Bound]"


def _expression_numbers(
    tree: exp.Expression, sources: "Callable[[exp.Select], _QuerySources]"
) -> "dict[int, int]":
    """``{id(node): number}``: two expressions of one query of ``tree`` have one number when
    PostgreSQL reads them as the same (a GROUP BY's and the one the query selects) -- without
    their parentheses and a cast to the type a column has, a name in any case, a column by the
    query and the FROM source it reads. A bare name no source can be told for makes its query's
    columns of that name one."""
    nodes: "list[exp.Expression]" = []
    # Each column's query by how many levels up it is, and its source by its place there.
    bound: "dict[int, tuple]" = {}
    unknown: "set[tuple[int, str]]" = set()
    pending: "list[tuple[exp.Expression, Optional[_Bound]]]" = [(tree, None)]
    while pending:
        node, scope = pending.pop()
        nodes.append(node)
        if isinstance(node, exp.Column):
            level, name = 0, node.name.lower()
            while scope is not None:
                query = sources(scope.query)
                has = query.has(node)
                if has is not False:
                    held = query.read(node)
                    one = query.one_column(name) if not node.table and len(held) == 1 else None
                    told = len(held) == 1 and not (one is not None and one.converted is not False) and (
                        has or scope.outer is None
                    )
                    if not told and not isinstance(node.parent, exp.Ordered):
                        unknown.add((id(scope.query), name))
                    bound[id(node)] = (id(scope.query), name, level, query.places[held[0]] if told else None)
                    break
                level, scope = level + 1, scope.outer
            continue
        if isinstance(node, exp.Select):
            scope = _Bound(node, scope)
        pending += [(child, scope) for child in node.iter_expressions()]

    numbers: dict[int, int] = {}
    known: dict[tuple, int] = {}

    def written(node: exp.Expression, value: object) -> object:
        if isinstance(value, exp.Expression):
            return ("node", numbers.get(id(value)))
        if isinstance(value, list):
            return tuple(written(node, item) for item in value)
        if isinstance(value, str):
            return value.lower() if isinstance(node, (exp.Identifier, exp.Anonymous, exp.Var)) else value
        return repr(value)

    def number(node_type: type, **values: object) -> int:
        return known.setdefault((node_type, *sorted(values.items())), len(known))

    for node in reversed(nodes):
        inner = _without_parens(node)
        if inner is not node:
            numbers[id(node)] = numbers.get(id(inner), -1)
            continue
        if isinstance(node, exp.Column):
            query, name, level, place = bound.get(id(node), (None, node.name.lower(), -1, node.table.lower()))
            numbers[id(node)] = known.setdefault(
                (exp.Column, name, level, None if (query, name) in unknown else place), len(known)
            )
            continue
        if isinstance(node, exp.Cast) and _own_cast(node, sources):
            numbers[id(node)] = numbers.get(id(_without_parens(node.this)), -1)
            continue
        values = {
            key: written(node, value) for key, value in node.args.items()
            if value is not None and value is not False and value != [] and key != "quoted"
        }
        if isinstance(node, exp.Between) and set(values) == {"this", "low", "high"}:
            # PostgreSQL reads x BETWEEN a AND b as x >= a AND x <= b.
            low = number(exp.GTE, this=values["this"], expression=values["low"])
            high = number(exp.LTE, this=values["this"], expression=values["high"])
            numbers[id(node)] = number(exp.And, this=("node", low), expression=("node", high))
            continue
        numbers[id(node)] = number(type(node), **values)
    return numbers


def _own_cast(node: exp.Cast, sources: "Callable[[exp.Select], _QuerySources]") -> bool:
    """Whether a cast of a column of its own query is to the type the column has."""
    if not isinstance(_without_parens(node.this), exp.Column):
        return False
    select = node.find_ancestor(exp.Select)
    query = sources(select) if select is not None else None
    return query is not None and query.has(_without_parens(node.this)) is True and (
        query.cast_to_own_type(node) is True
    )


class _Place(NamedTuple):
    """Where a node of a statement stands in the queries around it."""

    query: exp.Expression
    clause: Optional[exp.Expression]  # the output, WINDOW, HAVING or ORDER BY item it is in
    aggregates: "tuple[exp.Expression, ...]"  # those of the query around it
    settled: bool  # in one of those, or in an expression the query groups by
    outer: "Optional[_Place]"  # where the query itself stands


class _Ungrouped(NamedTuple):
    """A column Aurora DSQL refuses outside an aggregate."""

    shown: str
    reason: tuple


class _WrittenDialect(Postgres):
    """PostgreSQL, to read back what the conversion wrote: ``%`` binds as ``*`` does (sqlglot reads
    it as ``+``), and an IS test after a comparison tests it."""

    class Parser(_IsAfterComparison, Postgres.Parser):
        TERM = {token: node for token, node in Postgres.Parser.TERM.items() if token != TokenType.MOD}
        FACTOR = {**Postgres.Parser.FACTOR, TokenType.MOD: exp.Mod}


def _read_back(query: exp.Expression) -> exp.Expression:
    """A query of the converted statement, read back from the PostgreSQL it is written as: what
    PostgreSQL compares a GROUP BY by -- a CAST and a DATE() of one value may be written alike, or
    CONCAT('a', CONCAT(b, c)) in another order. In the place of the query, which is kept; the query
    itself when its text does not read back."""
    copied = query.copy()
    parenthesize_mysql_operators(copied)
    rewrite_with_rollup(copied)
    for parameter in list(copied.find_all(exp.Placeholder, exp.Parameter)):
        name = parameter.name if isinstance(parameter.args.get("this"), (str, exp.Expression)) else ""
        parameter.replace(exp.Placeholder(this=re.sub(r"\W", "_", name) or "p"))
    quoted = {node.name for node in query.find_all(exp.Identifier) if node.args.get("quoted")}
    try:
        # Every name PostgreSQL reads as its lower case is quoted: `user` is a column, not a call.
        read = sqlglot.parse_one(copied.sql(dialect=_POSTGRES, identify="safe"), read=_WrittenDialect)
    except (sqlglot.errors.SqlglotError, RecursionError):
        return query
    for name in read.find_all(exp.Identifier):
        if name.args.get("quoted") and name.name not in quoted:
            name.set("quoted", False)  # as a note shows it
    read.parent, read.arg_key, read.index = query.parent, query.arg_key, query.index
    return read


def _outer_queries(tree: exp.Expression) -> "list[exp.Expression]":
    """The queries of a statement that no other query holds."""
    return [
        node for node in tree.walk(prune=lambda node: isinstance(node, (exp.Select, exp.SetOperation)))
        if isinstance(node, (exp.Select, exp.SetOperation))
    ]


def _ungrouped_columns(tree: exp.Expression, resolver: "Optional[_ColumnTypes]") -> "list[_Ungrouped]":
    """The columns PostgreSQL refuses (42803) in the queries of a converted statement with a GROUP
    BY, and in those an aggregate makes one row without one: read outside an aggregate where a
    query selects, sorts by or tests them in HAVING -- also by a subquery there -- and neither
    grouped, part of an expression that is, nor of a table whose whole primary key is. A
    source with a grouped column whose primary key is not known is not judged."""
    found: "list[_Ungrouped]" = []
    for query in _outer_queries(tree):
        if any(
            isinstance(node, exp.Group) or _is_aggregate(node) for node in query.find_all(exp.Group, exp.Func)
        ):
            found += _ungrouped_in(_read_back(query), resolver)
    return found


def _ungrouped_in(tree: exp.Expression, resolver: "Optional[_ColumnTypes]") -> "list[_Ungrouped]":
    """:func:`_ungrouped_columns` of one query as Aurora DSQL reads it."""
    holds = _resolved_holds(resolver)
    one_row = {
        id(_aggregated_in(node, holds)) for node in tree.find_all(exp.AggFunc, exp.Anonymous)
        if _is_aggregate(node) and not _is_window_function(node)
    }
    numbered: "list[dict[int, int]]" = []
    queries: "dict[int, _QuerySources]" = {}

    def sources(select: exp.Select) -> _QuerySources:
        if id(select) not in queries:
            queries[id(select)] = _QuerySources(select, resolver)
        return queries[id(select)]

    def number(node: exp.Expression) -> Optional[int]:
        if not numbered:
            numbered.append(_expression_numbers(tree, sources))
        return numbered[0].get(id(node))

    judged = {
        id(select): _GroupedQuery(select, resolver, number) for select in list(tree.find_all(exp.Select))
        if select.args.get("group") is not None or id(select) in one_row
    }
    if not judged:
        return []
    queries.update(judged)

    # One walk, down: each column with where it stands.
    reads: "list[tuple[exp.Expression, _Place]]" = []
    pending: "list[tuple[exp.Expression, Optional[_Place]]]" = [(tree, None)]
    while pending:
        node, place = pending.pop()
        if place is not None and not place.settled:
            query = judged.get(id(place.query))
            if query is not None and query.expressions and not _in_a_chain(node) and (
                number(node) in query.expressions
            ):
                place = place._replace(settled=True)
        if place is not None and _over_a_group(node):
            place = place._replace(settled=True, aggregates=(*place.aggregates, node))
        if isinstance(node, (exp.Column, exp.Star)):
            if place is not None and isinstance(place.query, exp.Select):  # not a UNION's ORDER BY
                reads.append((node, place))
            continue
        children: "list[tuple[exp.Expression, Optional[_Place]]]" = []
        if isinstance(node, exp.Query):
            place = _Place(node, None, (), False, place)
        if isinstance(node, exp.Select):
            order = node.args.get("order")
            clauses = [
                *node.expressions, *(node.args.get("windows") or ()), node.args.get("having"),
                *(order.expressions if order is not None else ()),
            ]
            children = [(clause, place._replace(clause=clause)) for clause in clauses if clause is not None]
            children += [
                (child, place) for child in node.iter_expressions()
                if child.arg_key not in ("expressions", "windows", "having", "order")
            ]
        else:
            children = [(child, place) for child in node.iter_expressions()]
        pending += reversed(children)

    # The aggregates computed in the query they are written in: they read a column of it.
    computed_there = {
        id(aggregate) for column, place in reads if place.aggregates and isinstance(column, exp.Column)
        and sources(place.query).has(column) for aggregate in place.aggregates
    }
    found: "list[_Ungrouped]" = []
    for column, place in reads:
        if isinstance(column, exp.Star) or column.is_star:
            query = judged.get(id(place.query))
            if query is not None and place.clause is not None and not place.settled and not isinstance(
                column.parent, exp.Count
            ):
                found += [
                    _Ungrouped(f"{query.items[source].alias_or_name}.*", reason)
                    for source, reason in query.refused_stars(column)
                ]
            continue
        if _utc_clock_kind(column) is not None:
            continue  # UTC_DATE, a bare word
        name = column.name.lower()
        # The query whose FROM the column reads: its own, or the nearest around it that has it.
        at: Optional[_Place] = place
        has: Optional[bool] = None
        while at is not None:
            if isinstance(at.query, exp.Select):
                has = sources(at.query).has(column)
                if has is not False:
                    break
                selected = at.clause is not None and at.clause.parent is at.query and at.clause.arg_key == "expressions"
                if not column.table and name in sources(at.query).outputs and not selected:
                    at = None  # the name of an output, where MySQL may read one
                    break
            at = at.outer
        query = judged.get(id(at.query)) if at is not None else None
        if at is None or query is None or at.clause is None or at.settled:
            continue
        if at is place:
            if not column.table and (
                name in query.named.get(id(at.clause), ())
                or not query.grouped and query.correlated and has is None
            ):
                continue
        else:
            # In a subquery: not a name that may be another query's, nor one in an aggregate
            # that is this query's own (it reads no column of the subquery).
            between, inner = [], place
            while inner is not at:
                between += inner.aggregates
                inner = inner.outer
            if has is None or any(id(aggregate) not in computed_there for aggregate in between):
                continue
        reason = query.refusal(column)
        if reason is not None:
            found.append(_Ungrouped(_shown_value(column), reason))
    return found


def _in_a_chain(node: exp.Expression) -> bool:
    """Whether ``node`` is no expression of its own to PostgreSQL: parentheses, or the left part of
    a longer AND or OR, which it reads as one (``(a AND b) AND c``)."""
    if isinstance(node, exp.Paren):
        return True
    if not isinstance(node, (exp.And, exp.Or)):
        return False
    child, parent = node, node.parent
    while isinstance(parent, exp.Paren):
        child, parent = parent, parent.parent
    return type(parent) is type(node) and child.arg_key == "this"


def _over_a_group(node: exp.Expression) -> bool:
    """Whether PostgreSQL computes ``node`` over a group's rows: an aggregate, any_value among
    them, with its FILTER and its WITHIN GROUP -- not a window's own function."""
    called = node
    while isinstance(called, (exp.Filter, exp.WithinGroup)):
        called = called.this
    return (isinstance(called, exp.AnyValue) or _is_aggregate(called)) and not _is_window_function(node)


def _grouping_notes(columns: "Sequence[_Ungrouped]") -> "list[str]":
    """One note per reason Aurora DSQL refuses ``columns`` for."""
    named: "dict[tuple, dict[str, None]]" = {}
    for column in columns:
        named.setdefault(column.reason, {})[column.shown] = None
    notes = []
    for (why, *keys), found in sorted(named.items(), key=lambda entry: entry[0][0] == _ONE_ROW):
        names = list(found)
        if why == _ONE_ROW:
            notes.append(_one_row_note(names))
        elif why == _NO_COLUMN:
            notes.append(_ungrouped_note(names))
        else:
            notes.append(_partly_grouped_note(names, why, *keys))
    return notes


def _unselected_order(select: exp.Select) -> "list[str]":
    """The ORDER BY items of a SELECT DISTINCT that are not in its select list, as
    PostgreSQL matches them: by an output's name or position, else by the expression."""
    order = select.args.get("order")
    if order is None:
        return []

    def spelled(value: exp.Expression) -> "tuple[str, list[str]]":
        """The expression without its columns' qualifiers, and those."""
        value = value.unnest().copy()
        columns = list(value.find_all(exp.Column))
        qualifiers = [column.table.lower() for column in columns]
        for column in columns:
            column.set("table", None)
            column.set("db", None)
        return value.sql(dialect=_POSTGRES).lower(), qualifiers

    outputs = {projection.alias_or_name.lower() for projection in select.expressions}
    starred = [
        p.table.lower() if isinstance(p, exp.Column) else "" for p in select.expressions if p.is_star
    ]  # "" for a bare *
    listed: "Optional[list[tuple[str, list[str]]]]" = None
    found: list[str] = []
    for ordered in order.expressions:
        key = (ordered.this if isinstance(ordered, exp.Ordered) else ordered).unnest()
        if isinstance(key, (exp.Literal, exp.Null, exp.Placeholder)):
            continue
        if isinstance(key, exp.Column) and (
            not key.table and (key.name.lower() in outputs or starred)
            or key.table and ("" in starred or key.table.lower() in starred)
        ):
            continue
        if listed is None:
            listed = [spelled(projection.unalias()) for projection in select.expressions]
        text, qualifiers = spelled(key)
        if not any(
            text == other and all(mine == its or not mine or not its for mine, its in zip(qualifiers, theirs))
            for other, theirs in listed
        ):
            found.append(_shown_value(key))
    return found


def _any_value_as_value(
    tree: exp.Expression, holds: "Callable[[exp.Select, str], Optional[bool]]"
) -> None:
    """MySQL's ANY_VALUE(x) as x where nothing groups -- no GROUP BY and no aggregate
    computed in the query PostgreSQL computes its any_value in: there it is no aggregate on
    MySQL, and as one it made the query one group (one row for every row)."""
    flat: dict[int, bool] = {}
    for node in list(tree.find_all(exp.AnyValue)):
        query = _aggregated_in(node, holds)
        if query is None:
            continue
        if id(query) not in flat:
            flat[id(query)] = query.args.get("group") is None and _one_group(query, holds) is False
        if flat[id(query)]:
            _put(node, node.this)


def inline_having_aliases(
    tree: exp.Expression,
    *,
    case_insensitive: bool = True,
    stored: bool = True,
    column_types: "Sequence[tuple[str, Sequence[tuple[str, str]]]]" = (),
) -> "list[str]":
    """Write a MySQL ``HAVING`` as PostgreSQL / Aurora DSQL read it -- a view's as MySQL
    stores it (``stored``: every column qualified, a bare GROUP BY name the alias it
    resolved to), a Query Converter statement's as written, its tables' columns read from
    ``column_types`` (the Evaluation inventory): they never read an output name in HAVING
    (``column "total" does not exist``). Returns what a HAVING reads that cannot be written
    faithfully (one sentence each).

    A HAVING name is what MySQL makes it -- a GROUP BY column, else a select-list item:
    MySQL reads no other name of the query there. In a subquery it reads any other from the
    enclosing query, as Aurora DSQL does only when no source of the subquery has the name:
    else the HAVING is left as written, and named (t.* beside other sources lists t's
    columns where they can be told; named as either reading where not). A view stores such
    a name qualified, and an enclosing select-list alias bare: that alias's value is written
    in, a correlated reference to Aurora DSQL -- named where it cannot be (an aggregate, a
    shadowed table). A GROUP BY column of that name wins (its documented preference): a
    qualified one -- also the column GROUP BY 1 or a GROUP BY alias points to -- is written
    in the HAVING as that column, qualified (bare, it is ambiguous on PostgreSQL when a
    joined table has the name too). A bare GROUP BY name that is an alias is a FROM column
    when the alias is an aggregate or a window at its own level (MySQL refuses to GROUP BY
    either); stored, when the alias reads a column of its own name at its own level;
    written, when a FROM source of its query has the column (MySQL reads FROM first,
    warning 1052) -- told by the inventory or a derived table's outputs, else by the alias
    being or reading the query's column of that name (``o.status AS status``, an enclosing
    query's too: bare, it reads what MySQL reads either way). Untold, the alias is the group
    when it reads another column of the query outside an aggregate (grouped by the FROM
    column, ONLY_FULL_GROUP_BY refuses it) -- unless a column of its name is in it too: the
    name may be the FROM's key that column depends on, so it stays the column, as 5d955cc
    had it, and both readings are named. An alias of an enclosing query's column in a
    subquery stays the column where it names it, is inlined where not, and is named. Else
    the name is guessed the FROM column, in a subquery (one that can read an enclosing query:
    not a top-level CTE or derived table) written with its one source (bare, a wrong guess
    reads the enclosing query's column of the name on Aurora DSQL) and named beside others.
    Else an alias is inlined, and a select-list column (``o.customer_id``, also behind an
    alias or in parentheses) is written as that column. A qualified HAVING name, one inside
    an aggregate's argument (MySQL reads that from FROM) or in a nested query, is never an
    alias.

    Without GROUP BY or an aggregate computed in the query (:func:`_one_group`), MySQL's
    HAVING filters rows (before windows, DISTINCT and LIMIT), where PostgreSQL makes the
    query one group (``column "t.id" must appear in the GROUP BY clause``): it is written
    as a WHERE, ANDed with the query's own. ANY_VALUE is no aggregate on MySQL: where
    nothing groups, ANY_VALUE(x) is x (:func:`_any_value_as_value`). An alias is its own
    value, every digit (a quotient's output is rounded only to be shown)."""
    holds = _source_holds(column_types)
    notes: list[str] = []

    def key(identifier: object) -> str:
        # MySQL resolves a column alias whatever its case; PostgreSQL folds an unquoted
        # name and keeps a quoted one as written.
        name = getattr(identifier, "name", "") or ""
        if case_insensitive or not getattr(identifier, "quoted", False):
            return name.translate(_ASCII_FOLD_TABLE)
        return name

    def own(root: exp.Expression) -> "Iterable[exp.Expression]":
        # The nodes of root's own query level: a subquery, derived table or CTE in it has
        # aggregates and columns of its own.
        return root.walk(prune=lambda node: node is not root and isinstance(node, exp.Query))

    def read_in(column: exp.Column) -> Optional[exp.Expression]:
        # The aggregate or query a HAVING name is read in (MySQL reads one inside ANY_VALUE
        # as a HAVING name).
        scope = column.find_ancestor(exp.AggFunc, exp.Query, exp.Anonymous)
        while isinstance(scope, (exp.Anonymous, exp.AnyValue)) and not _is_aggregate(scope):
            scope = scope.find_ancestor(exp.AggFunc, exp.Query, exp.Anonymous)
        return scope

    # Per query, the query enclosing it and its GROUP BY's column names: walked once however
    # many aliases and columns ask (rebuilt per alias, 3,000 GROUP BY aliases took seconds).
    enclosing_queries: dict[int, tuple] = {}
    group_names: dict[int, tuple] = {}

    def outward(scope: exp.Select) -> Optional[exp.Select]:
        cached = enclosing_queries.get(id(scope))
        if cached is None or cached[0] is not scope:
            cached = enclosing_queries[id(scope)] = (scope, scope.find_ancestor(exp.Select))
        return cached[1]

    def grouped_names(select: exp.Select) -> "set[str]":
        # The names of the columns a GROUP BY lists (GROUP BY 1: that select-list item's).
        cached = group_names.get(id(select))
        if cached is None or cached[0] is not select:
            names = set()
            count = len(select.expressions)
            for item in select.args["group"].expressions:
                if isinstance(item, exp.Literal) and item.is_int and 0 < int(item.name) <= count:
                    item = select.expressions[int(item.name) - 1].unalias()
                if isinstance(item, exp.Column):
                    names.add(key(item.args.get("this")))
            cached = group_names[id(select)] = (select, names)
        return cached[1]

    def columns_read(select: exp.Select, expression: exp.Expression) -> "list[tuple]":
        # Each column of an alias of ``select`` as (column, its own query, the query whose FROM
        # it reads, whether an aggregate ``select`` computes holds it -- SELECT MAX(o.qty) FROM
        # p: no row's), in one walk of the alias that carries each node's query and aggregates
        # down: walked up per column, a long sum or GREATEST made the analysis quadratic, and
        # cubic inside an aggregate.
        found: list = []
        # Per aggregate, the queries its columns read (None when one cannot be told) and the
        # query it is written in -- :func:`_aggregated_in`'s, from the walk.
        read: dict[int, Optional[set]] = {}
        written: dict[int, Optional[exp.Select]] = {}
        stack: list = [(expression, expression.find_ancestor(exp.Select), ())]
        while stack:
            node, scope, aggregates = stack.pop()
            if isinstance(node, exp.Select):
                scope = node
            elif isinstance(node, exp.Column):
                query = _reading_query(node, holds, scope, outward)
                found.append((node, scope, query, aggregates))
                for aggregate in aggregates:
                    seen = read[id(aggregate)]
                    if seen is not None and query is None:
                        read[id(aggregate)] = None
                    elif seen is not None:
                        seen.add(id(query))
            if _is_aggregate(node) and not _is_window_function(node):
                written[id(node)] = scope
                read[id(node)] = set()
                aggregates = (*aggregates, node)
            for child in node.iter_expressions():
                stack.append((child, scope, aggregates))
        computed: dict[int, Optional[exp.Select]] = {}

        def computed_in(aggregate: exp.Expression) -> Optional[exp.Select]:
            if id(aggregate) not in computed:
                seen = read[id(aggregate)]
                scope = written[id(aggregate)]
                while seen is not None and scope is not None and id(scope) not in seen:
                    scope = outward(scope)
                computed[id(aggregate)] = (
                    None if seen is None else scope if scope is not None else written[id(aggregate)]
                )
            return computed[id(aggregate)]

        return [
            (column, scope, query, any(computed_in(a) is select for a in aggregates))
            for column, scope, query, aggregates in found
        ]

    def from_column(
        select: exp.Select, name: str, expression: exp.Expression, nested: bool
    ) -> "tuple[Optional[bool], str]":
        # Whether MySQL reads a bare GROUP BY name that is also an alias as a FROM column --
        # in a statement None when no source can be told to have it and the alias reads none
        # of the query's columns to tell it by: a guess -- and why MySQL may read it the other
        # way, where it cannot be told ("key", "column", "alias": the HAVING's note names
        # both). ``nested``: the query can read an enclosing one (in_subquery).
        if any(_is_aggregate(node) or isinstance(node, exp.Window) for node in own(expression)):
            return True, ""
        if stored:
            return any(
                isinstance(node, exp.Column) and key(node.args.get("this")) == name
                for node in own(expression)
            ), ""
        found = holds(select, name.lower())
        if found is not None:
            return found, ""
        value = expression
        while isinstance(value, exp.Paren):
            value = value.this
        if isinstance(value, exp.Column) and key(value.args.get("this")) == name:
            # o.status AS status, the enclosing query's o too: bare, the name reads the FROM's
            # column if it has one, as MySQL does, else that column itself.
            return True, ""
        grouped = grouped_names(select)
        others = len(grouped) > (name in grouped)  # another GROUP BY column beside the alias
        enclosing = set()
        scope = outward(select)
        while scope is not None:
            enclosing.add(id(scope))
            scope = outward(scope)
        ungrouped = named = outer = False
        for column, scope, query, aggregated in columns_read(select, expression):
            read = key(column.args.get("this"))
            named = named or read == name
            if query is not select:
                # A nested query's own column, or an enclosing query's: the alias reads one.
                outer = outer or query is not None and id(query) in enclosing
                continue
            if read == name and column.table:
                return True, ""  # o.status AS status: o has the column
            if read == name and nested and scope is select:
                outer = True  # COALESCE(status, 'none') AS status in a subquery: either's
            if read != name and read not in grouped and not aggregated:
                ungrouped = True
        if not ungrouped:
            # An alias of an enclosing query's column (UPPER(o.status) AS status, o.total * 2 AS
            # dbl in a subquery): MySQL reads the FROM's column of the name if it has one, else
            # the alias -- kept as 5d955cc had it (the column when the alias names it), reported.
            # Else -- a constant, an uncorrelated subquery -- a guess.
            if outer:
                return (True, "column") if named else (False, "alias")
            return None, ""
        # Grouped by the FROM column, MySQL (ONLY_FULL_GROUP_BY) refuses an alias that reads
        # another column of the query outside an aggregate: it groups by the alias -- unless
        # that column depends on the FROM column, its key, or on another GROUP BY column, a
        # key (GROUP BY amount, o.id), which cannot be told: then a column of the name
        # anywhere in the alias keeps it the column, as 5d955cc had it -- reported, MySQL
        # may read either (beside another GROUP BY column, a guess).
        if named:
            return (None, "") if others else (True, "key")
        return False, ""

    def in_subquery(select: exp.Select) -> bool:
        # Whether a query can read an enclosing query's columns: a subquery in an expression
        # (an ON's too) or a LATERAL can; a derived table or a CTE's body only when the query
        # it is in can -- at the top level neither has an enclosing query.
        node: exp.Expression = select
        through = False
        while node.parent is not None:
            parent = node.parent
            through = through or isinstance(parent, exp.Lateral) or node.arg_key == "on"
            if isinstance(parent, (exp.Select, exp.Update, exp.Delete)) and (
                through or node.arg_key not in _SOURCE_ARGS
            ):
                return True
            node = parent
        return False

    def read_outside(select: exp.Select, column: exp.Column) -> bool:
        # A name no source of its query has, Aurora DSQL reads from the enclosing query as
        # MySQL does -- unless an enclosing select list aliases it (MySQL may read that).
        if holds(select, column.name.lower()) is not False:
            return False
        name = key(column.args.get("this"))
        scope = select.find_ancestor(exp.Select)
        while scope is not None:
            if any(
                isinstance(p, exp.Alias) and key(p.args.get("alias")) == name
                for p in scope.expressions
            ):
                return False
            scope = scope.find_ancestor(exp.Select)
        return True

    def writable(value: exp.Expression, shadowed: set) -> bool:
        # An enclosing alias's value Aurora DSQL reads the same in a subquery: no aggregate or
        # window of its own (its level would move), every column qualified with a table no
        # source in between shadows.
        if any(_is_aggregate(node) or isinstance(node, exp.Window) for node in own(value)):
            return False
        inner = {id(query) for query in value.find_all(exp.Select)}
        return all(
            column.table
            and (id(_reading_query(column, holds)) in inner or column.table not in shadowed)
            for column in value.find_all(exp.Column)
        )

    def enclosing(select: exp.Select, name: str) -> "tuple[bool, Optional[exp.Expression]]":
        # Whether a view's subquery HAVING name is an enclosing select-list alias (MySQL stores
        # a column it read from a FROM qualified) -- of the nearest query that holds the
        # subquery in its select list, HAVING or ORDER BY, MySQL reads no other's -- and its
        # value where it can be written in.
        shadowed = {item.alias_or_name for item in _select_sources(select)}
        node: exp.Expression = select
        while node.parent is not None:
            parent = node.parent
            if isinstance(parent, exp.Select):
                if node.arg_key in ("expressions", "having", "order"):
                    for projection in parent.expressions:
                        if isinstance(projection, exp.Alias) and key(projection.args.get("alias")) == name:
                            value = _unshown(projection.this)
                            return True, value if writable(value, shadowed) else None
                shadowed |= {item.alias_or_name for item in _select_sources(parent)}
            node = parent
        return False, None

    def label(source: exp.Expression) -> Optional[exp.Identifier]:
        # The name a FROM source's columns are qualified with: its alias, else a table's own.
        alias = source.args.get("alias")
        if isinstance(alias, exp.TableAlias) and isinstance(alias.this, exp.Identifier):
            return alias.this
        if isinstance(source, exp.Table) and isinstance(source.this, exp.Identifier):
            return source.this
        return None

    def note(text: str) -> None:
        if text not in notes:
            notes.append(text)

    # A HAVING that filters rows becomes a WHERE once every query is read: until then a
    # subquery in it is still where MySQL read an enclosing alias from.
    filters: list = []
    for select in tree.find_all(exp.Select):
        having = select.args.get("having")
        if having is None:
            continue
        nested = in_subquery(select)
        sources = _select_sources(select)
        aliases = {
            key(projection.args.get("alias")): _unshown(projection.this)
            for projection in select.expressions
            if isinstance(projection, exp.Alias)
        }
        # A select-list column by its name, parenthesised too: an unaliased one, else one
        # behind an alias (MySQL reads that only when no other item has the name).
        listed: dict[str, exp.Column] = {}
        for projection in sorted(select.expressions, key=lambda p: isinstance(p, exp.Alias)):
            value = projection.unalias()
            while isinstance(value, exp.Paren):
                value = value.this
            if isinstance(value, exp.Column):
                listed.setdefault(key(value.args.get("this")), value)
        group = select.args.get("group")
        grouped: set = set()
        qualified: dict[str, exp.Column] = {}
        # A GROUP BY name kept the FROM column though MySQL may read the alias, and why.
        unsure: dict[str, str] = {}
        for item in group.expressions if group is not None else []:
            if isinstance(item, exp.Literal) and item.is_int:
                # GROUP BY 1 groups by that select-list item.
                if 0 < int(item.name) <= len(select.expressions):
                    item = select.expressions[int(item.name) - 1].unalias()
            elif isinstance(item, exp.Column) and not item.table:
                name = key(item.args.get("this"))
                expression = aliases.get(name)
                reading, why = (
                    (True, "") if expression is None else from_column(select, name, expression, nested)
                )
                if why:
                    unsure[name] = why
                if reading is False:
                    # GROUP BY the alias: the group is what it names (o.customer_id AS cid).
                    item = expression
                elif reading is None and nested:
                    # A guessed FROM column in a subquery: bare in HAVING, Aurora DSQL reads the
                    # enclosing query's column of the name when no source has it. With the one
                    # source a wrong guess fails; beside others it is named. (Its GROUP BY
                    # reads the name as MySQL does, a FROM column first.)
                    table = label(sources[0]) if len(sources) == 1 else None
                    if table is not None:
                        item = exp.Column(this=item.this.copy(), table=table.copy())
                    else:
                        unsure[name] = "guess"
            if not isinstance(item, exp.Column):
                continue
            name = key(item.args.get("this"))
            if item.table:
                qualified.setdefault(name, item)
            else:
                grouped.add(name)
        # SELECT * (or t.* of its one source) lists every FROM column: MySQL reads a name
        # there, else in the enclosing query -- where Aurora DSQL reads it too. t.* beside
        # other sources lists t's, as the inventory or a derived table's outputs tell them.
        stars = [
            p for p in select.expressions
            if isinstance(p, exp.Star) or isinstance(p, exp.Column) and isinstance(p.this, exp.Star)
        ]
        every_column = any(isinstance(p, exp.Star) for p in stars) or (
            bool(stars) and len(sources) == 1
        )
        starred = [
            (item, star) for star in stars if isinstance(star, exp.Column)
            for item in sources if item.alias_or_name == star.table
        ]
        outer: list[str] = []
        through: list[tuple] = []
        unread: list[str] = []
        guessed: list[tuple] = []
        for column in list(having.find_all(exp.Column)):
            if column.table or read_in(column) is not select:
                continue
            name = key(column.args.get("this"))
            if name in qualified:
                column.replace(qualified[name].copy())
            elif name in grouped or name in aliases:
                if name in unsure and (column.name, unsure[name]) not in guessed:
                    guessed.append((column.name, unsure[name]))
                if name not in grouped:
                    _put(column, aliases[name].copy())
            elif name in listed:
                column.replace(listed[name].copy())
            else:
                aliased, value = enclosing(select, name) if stored else (False, None)
                if value is not None:
                    _put(column, value.copy())
                elif aliased:
                    if column.name not in unread:
                        unread.append(column.name)
                elif not every_column:
                    lowered = column.name.lower()
                    held = [(item, star) for item, star in starred if holds(item, lowered) is not False]
                    lister = next((star for item, star in held if holds(item, lowered)), None)
                    if lister is not None:
                        column.set("table", lister.args["table"].copy())
                    elif held:
                        # Every starred source that may have it: MySQL reads the one that does.
                        entry = (column.name, tuple(dict.fromkeys(star.table for _item, star in held)))
                        if entry not in through:
                            through.append(entry)
                    elif column.name not in outer and not read_outside(select, column):
                        outer.append(column.name)
        if nested and (outer or through or unread):
            # MySQL reads it from the enclosing query, where Aurora DSQL reads the subquery's
            # own column first; a view stores it qualified, and an alias bare.
            if outer and not stored:
                note(
                    f"MySQL reads {', '.join(outer)} in a subquery's HAVING from the enclosing "
                    "query (a HAVING reads only its own select list and GROUP BY), where Aurora "
                    "DSQL reads the subquery's own column of that name if it has one and makes a "
                    "subquery with HAVING but no GROUP BY one group: it is left as written -- "
                    "qualify the name with the enclosing query's table, in the subquery's WHERE "
                    "when it has neither GROUP BY nor an aggregate."
                )
            for name, stars in through:
                held_by = (
                    f"{stars[0]}.* if {stars[0]} has a column {name}"
                    if len(stars) == 1
                    else f"{' or '.join(f'{star}.*' for star in stars)}, whichever has a column {name}"
                )
                written = " or ".join(f"{star}.{name}" for star in stars)
                note(
                    f"MySQL reads {name} in a subquery's HAVING through {held_by}, else from the "
                    "enclosing query (a HAVING reads only its own select list and GROUP BY), where "
                    "Aurora DSQL makes a subquery with HAVING but no GROUP BY one group: it is left "
                    f"as written -- write it {written}"
                    f"{'' if len(stars) == 1 else ' (the one that has it)'}, or qualified with the "
                    "enclosing query's table, as the tables' columns have it, in the subquery's "
                    "WHERE when it has neither GROUP BY nor an aggregate."
                )
            if unread:
                note(
                    f"MySQL reads {', '.join(unread)} in a subquery's HAVING as the enclosing "
                    "query's select-list alias, which Aurora DSQL cannot read there, and its "
                    "expression cannot be written in as it is (an aggregate or a window, or a "
                    "table a nearer source's name shadows): it is left as written, and fails -- "
                    "write the expression there by hand."
                )
        elif group is None and _one_group(select, holds) is False:
            # A row filter on MySQL: a WHERE, now that it names no output alias.
            filters.append((select, having))
        for name, why in guessed:
            # MySQL's reading untold: a guess beside several sources, a key the alias's columns
            # may depend on, an alias of an enclosing query's column (kept the column when it
            # names it, else its expression).
            tables = " or ".join(item.alias_or_name for item in sources)
            key_of = (
                " when it is a key the alias's own columns depend on (or ONLY_FULL_GROUP_BY is off)"
                if why == "key" else ""
            )
            if why == "alias":
                outcome = (
                    "where the alias reads only the enclosing query: its expression is written in "
                    "the HAVING -- qualify the name with its table instead if one of them has the "
                    "column"
                )
            elif nested:
                outcome = (
                    "where Aurora DSQL's HAVING in a subquery reads a name none of them has from "
                    "the enclosing query: it is left as written -- qualify it with its table, or "
                    "write the alias's expression in the HAVING"
                )
            else:
                outcome = (
                    f"where Aurora DSQL fails when none of them has it ('column \"{name}\" does not "
                    "exist'): it is left as written -- write the alias's expression in the HAVING "
                    "if none has such a column"
                )
            note(
                f"MySQL groups by {name} as the column of {tables} that has it{key_of} (warning "
                f"1052), else by the select-list alias {name}, and its HAVING reads {name} the "
                f"same way, {outcome}, as the tables' columns have it."
            )
    for select, having in filters:
        select.set("having", None)
        select.where(having.this, copy=False)
    _any_value_as_value(tree, holds)
    return notes


def _regexp_match_type(node: exp.RegexpLike) -> Optional[str]:
    """MySQL's ``REGEXP_LIKE(s, pattern, match_type)`` written with its match type, in place,
    and the note on what it cannot keep, or None: sqlglot keeps the match type but writes ``s
    ~ pattern``, case-sensitive, without it. A literal made of ``c`` and ``i`` letters is its
    last letter's (MySQL 8.0): ``i`` is ``s ~* pattern``, ``c`` ``s ~ pattern``; ``''`` is no
    match type. Any other -- ``m``, ``n``, ``u``, a letter MySQL refuses, NULL, one read at
    run time -- is written without it, and noted. A kept ``i`` is noted where the pattern is
    not a string of ASCII characters: Aurora DSQL's ``~*`` folds the case of A-Z only (its C
    collation: PostgreSQL 16, 'École' COLLATE "C" ~* '^é' is false), MySQL's every letter's
    (8.0: REGEXP_LIKE('École', '^é', 'i') is 1)."""
    flag = node.args.get("flag")
    if flag is None:
        return None
    node.set("flag", None)  # the tree holds what is written, as the row locks read it
    letters = flag.name if isinstance(flag, exp.Literal) and flag.is_string else None
    match_type = flag.sql(dialect="mysql")
    if letters is None or not set(letters) <= {"c", "i"}:
        return (
            f"REGEXP_LIKE() is given the match type {match_type}, which the conversion cannot "
            "keep: it is written as ~ (case-sensitive) without it, so the match can find other "
            "rows on Aurora DSQL. Only a literal match type of 'c' (case-sensitive, ~) or 'i' "
            "(case-insensitive, ~*) is converted: rewrite this match."
        )
    if not letters.endswith("i"):
        return None
    pattern = node.expression
    node.replace(exp.RegexpILike(this=node.this, expression=pattern))
    if isinstance(pattern, exp.Literal) and pattern.is_string and pattern.name.isascii():
        return None
    shown = pattern.sql(dialect="mysql")
    shown = shown if len(shown) <= 60 else shown[:57] + "..."
    return (
        f"REGEXP_LIKE() with the match type {match_type} is written as ~* (case-insensitive), "
        "which on Aurora DSQL folds the case of A-Z only (its C collation): MySQL folds every "
        f"letter's ('é' matches 'É'), so with the pattern {shown} -- letters outside A-Z, or "
        "one read at run time -- the match can find other rows. Write both cases of such a "
        "letter into the pattern ('[éÉ]')."
    )


def _bare_operator(node: Optional[exp.Expression]) -> bool:
    """Whether ``node`` is written as an operator, not in parentheses: a binary or unary
    operator or a predicate, or a CONCAT written with ``||``."""
    return (
        isinstance(node, (exp.Binary, exp.Unary, exp.Predicate)) and not isinstance(node, (exp.Paren, exp.Dot))
    ) or (type(node) is exp.Concat and not node.args.get("coalesce"))


def parenthesize_regexp_match(node: exp.Expression) -> None:
    """``node``, a REGEXP_LIKE written as PostgreSQL's ``~`` / ``~*``, in place: each operand
    that is an operator in parentheses, and ``node`` itself where it is the operand of an
    operator other than a comparison, IS, NOT, AND or OR. PostgreSQL binds ``~`` on the level
    of ``||``, left to right, and ``+`` more tightly: ``s ~ '^' || p`` is ``(s ~ '^') || p``,
    text, and ``s ~ 'a' + 0`` is ``s ~ ('a' + 0)``. MySQL's REGEXP_LIKE is a call, and its
    REGEXP an operator that binds as a comparison does."""
    for key in ("this", "expression"):
        operand = node.args.get(key)
        if _bare_operator(operand):
            paren = exp.Paren()
            operand.replace(paren)
            paren.set("this", operand)
    parent = node.parent
    if (
        isinstance(parent, (exp.Binary, exp.Unary))
        and not isinstance(parent, (exp.Predicate, exp.Connector, exp.Not, exp.Paren))
    ) or (type(parent) is exp.Concat and not parent.args.get("coalesce")):
        paren = exp.Paren()
        node.replace(paren)
        paren.set("this", node)


_ASCII_FOLD_TABLE = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")


def _rewrite_mysql_calls(
    select: exp.Expression,
    column_type: "Optional[Callable[[exp.Expression], Optional[str]]]" = None,
    *,
    view: bool = False,
    materialized: bool = False,
    zone: "Optional[SourceZone]" = None,
    on_typed: "Optional[Callable[[], None]]" = None,
    inline_having: "Optional[Callable[[], None]]" = None,
    rounds_conditions: bool = False,
) -> "tuple[list[str], list[str], list[str]]":
    """Rewrite in place the MySQL calls sqlglot writes wrongly for PostgreSQL, and return
    ``(untranslated, misformatted, issues)`` -- the calls left that fail on Aurora DSQL,
    the date formats with a specifier it has no pattern for (the result is different
    text), and what else cannot be written faithfully (one sentence each). ``view``: the
    body of a view, whose outputs MySQL shows at their scale only where it materializes
    the view -- else they are computed in the query that reads it; ``materialized``: one
    MySQL materializes whatever its body (ALGORITHM=TEMPTABLE); ``zone``: the source's time
    zone, known and not UTC, which a view's clock is written in (G149) -- NOW() and its
    synonyms and SYSDATE() its wall clock, CURDATE() its date, CURTIME() its time of day,
    where the session's are written otherwise (Aurora DSQL's session zone is UTC unless the
    session sets another) -- and which the view reads the other session-zone values in
    (G157): FROM_UNIXTIME(), a TIMESTAMP read as a wall clock (its date, time, fields,
    text), and that zone's wall clock where it meets a TIMESTAMP (compared as the instant it
    names there). A Query Converter statement gets none: the application's own session runs
    it. ``on_typed`` is called once the statement's columns can be typed and before anything
    is rewritten (a view's own column types are read there, G188); ``inline_having`` once
    every value is rewritten and before the conditions are read -- it writes a HAVING's
    output names in (:func:`inline_having_aliases`), so a HAVING name is tested as what
    Aurora DSQL reads there (HAVING c over COUNT(*) AS c as COUNT(*) <> 0).
    ``rounds_conditions``: the source is MySQL 5.7 (:func:`mysql_rounds_conditions`), which
    rounds a fraction it tests as a condition (noted; written as MySQL 8.0 reads it).

    A rewrite that depends on what a value holds reads it from the value's static kind
    (:func:`_mysql_kind`): a column's type where ``column_type`` knows it (a view over the
    inventory's tables, a Query Converter statement over the Evaluation inventory), else
    what the expression computes (a cast, a date function, date arithmetic, an aggregate,
    a JSON call, a CASE / COALESCE of them) -- a derived table's or CTE's column by what its
    body selects. Unknown, a value's LENGTH counts the text of ``x || ''`` (right for any
    type but a few, noted), a column in a string function, LIKE or compared as BINARY is
    left as it is (right for text; PostgreSQL refuses a number there) -- in LPAD / RPAD
    and a CONCAT with no text it is ``x || ''`` -- a column's BINARY is ``CAST(x AS
    BYTEA)`` (noted: right for bytes only), ordered by the bytes of its text, grouped as
    itself. Rewritten, faithfully (each checked against MySQL 8.4 and PostgreSQL 17):

    * YEAR/MONTH/DAY/DAYOFMONTH/DAYOFYEAR/QUARTER/HOUR/MINUTE/WEEKOFYEAR / WEEK(x, 3)(x) ->
      EXTRACT as an integer, SECOND(x) its whole seconds, DAYOFWEEK(x) EXTRACT(DOW) + 1,
      DAYNAME(x) TO_CHAR of its date, TO_DAYS from 0001-01-01;
    * DATEDIFF(a, b) -> the day difference of their dates; TIME(x) / TIMESTAMP(x) ->
      casts; NOW() / CURRENT_TIMESTAMP / LOCALTIME / LOCALTIMESTAMP [fsp], CURTIME [fsp]
      and UTC_DATE / UTC_TIME / UTC_TIMESTAMP [fsp] -> the session's / UTC wall clock,
      TRUNCATED to fsp (0 by default) as MySQL does;
    * CAST / CONVERT to CHAR (MySQL stores it with its CHARSET) -> text, or varchar(n)
      with a length (MySQL's CHAR(n) cast truncates and never pads) -- a binary operand's
      bytes decoded (CONVERT_FROM, in the charset's encoding); to BINARY / CHARSET binary
      -> its bytes: compared, x's text (Aurora DSQL compares bytes already); grouped by, x
      itself; ordered by, x itself where its text orders as it does, else the bytes of its
      text -- an output name's by the expression it names, a UNION's or a SELECT
      DISTINCT's x itself (reported); to UNSIGNED -> numeric(20), rounded then a negative
      number wrapped as MySQL does (a string by its leading integer); a recursive CTE's
      recursive values -> cast to its first SELECT's type where that has a modifier (a
      CHAR(n) cast, a VARCHAR(n) or DECIMAL(p,s) column), as MySQL types the column by it;
    * MySQL's exact division (integers and decimals) -> numeric with the digits MySQL
      keeps, truncated, shown at its scale (the dividend's plus 4) where MySQL shows it --
      a statement's output, a text, a view or derived table MySQL materializes -- AVG of
      an exact value as the same division of its SUM by its COUNT, and % / MOD / DIV by 0
      NULL as MySQL's; a FLOAT in double precision (its SUM, real * real); ROUND /
      TRUNCATE(x, d) of a FLOAT / DOUBLE in double precision as MySQL computes it, of an
      integer the integer; a TINYINT(1) or a comparison read as a number as its integer, a
      number assigned to a TINYINT(1) as a boolean, a number tested as a condition (WHERE
      n, NOT n, n AND ..., IF(n, ...), CASE WHEN n, n IS TRUE, HAVING an output name)
      as (n <> 0) -- TRUE / FALSE for an integer literal; arithmetic, a numeric function
      or aggregate of a value of unknown type too -- a string, a date, JSON or bytes there
      reported (a Query Converter statement's column of unknown type too); INTERVAL x unit
      + d as d + INTERVAL x unit;
    * GROUP_CONCAT(x) -> STRING_AGG over text (a TINYINT(1) or a comparison as its digit),
      and with DISTINCT x ORDER BY x ->
      ARRAY_TO_STRING(ARRAY_AGG(DISTINCT x ORDER BY x) FILTER (WHERE x IS NOT NULL));
    * CONCAT_WS skipping NULLs as MySQL does, GREATEST/LEAST returning NULL for a NULL
      argument as MySQL does (once per nest, through every NULL-strict node in it), LENGTH
      as bytes and CHAR_LENGTH as characters of the value's text, a number, a date, a
      boolean or a comparison made MySQL's text of it where MySQL wants a string (CONCAT /
      CONCAT_WS -- bytes beside text decoded -- LPAD / RPAD, LEFT / RIGHT, SUBSTRING,
      REPLACE, UPPER / LOWER, TRIM, REVERSE, REPEAT, MD5, ASCII, LOCATE, LIKE, REGEXP,
      GREATEST / LEAST beside a string but a number string below 2, a UNION column beside a
      text or a string PostgreSQL would not read as its values), a COALESCE / CASE /
      IF MySQL makes a string as MySQL reads it where it stands (chosen_as_mysql), a CHAR(n)
      column's padding left out where MySQL leaves it out, a DATE plus days/months a DATE
      (an amount in whole units, as MySQL counts it -- a string by its leading integer, a
      composite unit by its parts; a date string or a two-digit year as MySQL reads it),
      CONVERT_TZ with a UTC offset as an ISO offset -- a literal one, or one read at run
      time -- and a literal zone name tzdata defines as a link as the zone it links to
      (G192, :func:`~dsql_migrator.core.source_time_zone.written_zone_name`);
    * JSON_ARRAY / JSON_ARRAYAGG -> JSON_BUILD_ARRAY / JSON_AGG, which keep NULLs, and
      every JSON value written as MySQL writes it (a DATETIME 'YYYY-MM-DD HH:MM:SS.ffffff',
      a TIME with microseconds, a TINYINT(1) as its number, a comparison as true / false, a
      CHAR(n) without padding, a date beside a date string MySQL's string of them);
      JSON_EXTRACT / -> and
      JSON_UNQUOTE(JSON_EXTRACT(...)) -- MySQL's ->> -- over a path of member names and
      indexes -> the value MySQL's path finds (a member in an object, an index in an array,
      [0] of a value that is no array the value itself), ->> a JSON null as 'null' (NULL
      where a date function reads it; a grouped one as its GROUP BY key), its text -- or a
      JSON value -- meeting a number as the double MySQL reads (noted); another path, and a
      JSON value compared, ordered or grouped, is reported;
    * DATE_FORMAT / FROM_UNIXTIME(x, fmt) -> TO_CHAR, STR_TO_DATE -> TO_DATE / a TIME / a
      TIMESTAMP as MySQL's own rule types it (an empty string NULL, as in MySQL; a
      DATETIME read in the session's time zone), every format written by
      :func:`_mysql_format_to_pg`; a TIME operand of a date format on the current date and
      an integer yyyymmdd one as that date, as MySQL reads them;
    * REGEXP_LIKE(s, p, match_type) -> s ~* p / s ~ p for a match type of 'i' / 'c' letters
      (:func:`_regexp_match_type`);
    * SUBSTRING from a negative position -> the end of the string, '' where it is past the
      start, from 0 -> ''; a computed position that can be below 1 is reported;
    * a string's character set (_utf8mb4'x', N'x') and a COLLATE left out, one that changes
      the text or the comparison reported; a bit-value or hexadecimal literal -> the number
      or the bytea its place says it is, else left;
    * a JOIN (or INNER JOIN) with no ON -> a CROSS JOIN, which binds as JOIN does (a comma
      stays one), CROSS JOIN ... ON and STRAIGHT_JOIN -> JOIN;
    * CAST(text AS SIGNED / UNSIGNED / DECIMAL / DOUBLE) -> its leading number, 0 without one.
    Left as written, and reported: MATCH ... AGAINST; a text, or an ENUM / SET column, read as
    a number elsewhere (compared with one, in arithmetic, SUM, stored in a number column); a
    zero date an INSERT stores; a column outside an aggregate that the GROUP BY, or an aggregate
    with none, does not let the query read; a SELECT DISTINCT's ORDER BY item it does not select;
    LEFT, RIGHT, REPLACE ... of bytes, their MIN / MAX, and bytes, a date or a time read as a
    number.
    The statistics are read right by :class:`_MySqlViewDialect` (VAR_SAMP, STDDEV ...)."""
    untranslated: list[str] = []
    issues: list[str] = []
    misformatted: list[str] = []

    def note(name: str) -> None:
        if name.lower() not in {n.lower() for n in untranslated}:
            untranslated.append(name)

    def issue(text: str) -> None:
        if text not in issues:
            issues.append(text)

    def misformat(word: str, tokens: "list[str]") -> None:
        for token in tokens:
            entry = f"{word} ({token})"
            if entry not in misformatted:
                misformatted.append(entry)

    def written(node: exp.Expression) -> exp.Expression:
        """``node``, marked as a call this rewrite writes (:data:`_PG_WRITTEN`)."""
        node.meta[_PG_WRITTEN] = True
        return node

    def pg_call(name: str, *arguments: exp.Expression) -> exp.Expression:
        return written(exp.Anonymous(this=name, expressions=list(arguments)))

    def interval_of(node: exp.Expression) -> Optional[exp.Expression]:
        """What date arithmetic adds -- the INTERVAL of ``d + INTERVAL ...`` or of ``d + n *
        INTERVAL '1 DAY'``, a DATE_ADD / DATE_SUB itself (it holds the unit) -- else None."""
        if isinstance(node, (exp.DateAdd, exp.DateSub)):
            return node
        if not isinstance(node, (exp.Add, exp.Sub)):
            return None
        added = node.expression
        while isinstance(added, exp.Paren):
            added = added.this
        if isinstance(added, exp.Mul):
            added = next((side for side in (added.this, added.expression) if isinstance(side, exp.Interval)), None)
        return added if isinstance(added, exp.Interval) else None

    def interval_unit(node: exp.Expression) -> str:
        interval = interval_of(node)
        unit = interval.args.get("unit") if interval is not None else None
        return (unit.name if isinstance(unit, exp.Expression) else str(unit or "")).upper()

    # The resolver itself (before the cache below wraps it): the rewrite types a derived
    # table's computed columns for it, and _drop_alias_db reads its base tables.
    resolver = column_type if isinstance(column_type, _ColumnTypes) else None
    if column_type is not None:
        # Each column resolved once, however many passes ask: by the node, which the cache
        # keeps alive (so its id is never another node's). Resolution starts after
        # _drop_alias_db below, and no pass moves a column into another query.
        resolve_type, resolved = column_type, {}

        def column_type(node: exp.Expression) -> Optional[str]:  # noqa: F811
            hit = resolved.get(id(node))
            if hit is None or hit[0] is not node:
                hit = resolved[id(node)] = (node, resolve_type(node))
            return hit[1]

    # How deep the typing reads below are nested (a Python frame or two each), and whether
    # one gave up (reported).
    reading = [0]
    too_deep = [False]

    def bounded(read: "Callable[[Any], Any]") -> "Callable[[Any], Any]":
        """``read`` -- a typing read, recursive over an expression -- of unknown result
        (None) past _MAX_TYPED_DEPTH nested reads: a value nested that deep is of unknown
        type, not a RecursionError -- and reported, MySQL's exact arithmetic not applied to
        it. (A chain of operators is walked in a loop: :func:`chain`.)"""

        def guarded(node: Any) -> Any:
            if reading[0] >= _MAX_TYPED_DEPTH:
                too_deep[0] = True
                return None
            reading[0] += 1
            try:
                return read(node)
            finally:
                reading[0] -= 1

        return guarded

    def chain(node: exp.Expression, types: "tuple[type, ...]") -> "tuple[list[exp.Expression], exp.Expression]":
        """The operators of ``types`` down the left of a chain from ``node`` (a + b + c is
        ((a + b) + c)), outermost first, and the operand it starts from -- a chain of
        thousands of operators is read in a loop. A quotient or a day count already written
        and date arithmetic end it."""
        operators: list = []
        while True:
            while isinstance(node, exp.Paren):
                node = node.this
            if (
                not isinstance(node, types)
                or _QUOTIENT_SCALE in node.meta
                or _DAY_COUNT in node.meta
                or interval_of(node) is not None
            ):
                return operators, node
            operators.append(node)
            node = node.this

    # The kinds of the choices a pass has written (each its own once, however deep they
    # nest), while that pass runs.
    known_kinds: dict = {}

    @bounded
    def kind_of(node: Optional[exp.Expression]) -> Optional[str]:
        """The static kind of a value (see :func:`_mysql_kind`), or None."""
        if node is None or isinstance(node, exp.Null):
            return None
        known = known_kinds.get(id(node))
        if known is not None and known[0] is node:
            return known[1]
        if _QUOTIENT_SCALE in node.meta:
            return "decimal"  # MySQL's exact division, or an AVG, as written below
        if _DAY_COUNT in node.meta:
            return "integer"  # DATEDIFF / TO_DAYS, as written below
        if isinstance(node, exp.Paren):
            return kind_of(node.this)
        if isinstance(node, exp.Column):
            return _mysql_kind(column_type(node)) if column_type is not None else None
        if isinstance(node, exp.Literal):
            if node.is_string:
                return "text"
            if re.fullmatch(r"-?\d+", node.name):
                return "integer"
            return "float8" if "e" in node.name.lower() else "decimal"  # 2.5e0 is a DOUBLE
        if isinstance(node, (exp.Cast, exp.TryCast)):
            return _pg_type_kind(node.args.get("to"))
        clock = _utc_clock_kind(node)
        if clock is not None:
            return {"timestamp": "datetime"}.get(clock, clock)
        if isinstance(node, exp.AtTimeZone):
            # PostgreSQL's: an instant (CURRENT_TIMESTAMP, TO_TIMESTAMP(x) -- MySQL's
            # FROM_UNIXTIME, a DATETIME, read there as the instant it is -- a timestamptz) at a
            # zone is that zone's wall clock, and a wall clock at a zone an instant.
            inner = (
                "timestamp"
                if isinstance(node.this, (exp.CurrentTimestamp, exp.UnixToTime))
                else kind_of(node.this)
            )
            return {"timestamp": "datetime", "datetime": "timestamp"}.get(inner or "")
        if isinstance(node, exp.ConvertTimezone):
            return "datetime"
        if isinstance(node, (exp.TsOrDsToDate, exp.CurrentDate, exp.LastDay, exp.StrToDate)):
            return "date"
        if isinstance(node, (exp.TsOrDsToTimestamp, exp.CurrentTimestamp, exp.UnixToTime, exp.StrToTime, *_NOW_SYNONYMS)):
            return "datetime"
        if isinstance(node, (exp.CurrentTime, exp.Time)):
            return "time"
        if isinstance(node, exp.Anonymous):
            name = (node.name or "").upper()
            return {
                "TO_DATE": "date", "NOW": "datetime", "DATE_TRUNC": "datetime",
                "TO_CHAR": "text", "CONVERT_FROM": "text", "ARRAY_TO_STRING": "text",
                "CONVERT_TO": "binary", "JSON_BUILD_ARRAY": "json", "JSON_AGG": "json",
                "JSON_ARRAY": "json", "JSON_ARRAYAGG": "json", "LOCALTIMESTAMP": "datetime",
                "TO_DAYS": "integer", "LENGTH": "integer", "OCTET_LENGTH": "integer", "ORD": "integer",
                "CRC32": "integer",
            }.get(name)
        if isinstance(node, (exp.JSONExtract, exp.JSONObject)):
            return "json"
        if isinstance(node, (exp.JSONExtractScalar, exp.JSONBExtractScalar)):
            return "text"
        if isinstance(node, (exp.Add, exp.Sub, exp.DateAdd, exp.DateSub)) and interval_of(node) is not None:
            base = kind_of(node.this)
            if base == "date" or (base == "text" and _is_date_literal(node.this)):
                return "date" if interval_unit(node) in _DATE_UNITS else "datetime"
            if base == "text" and isinstance(node.this, exp.Literal):
                return "datetime"
            return base if base in ("datetime", "timestamp") else None
        if isinstance(node, _CHAINED):
            operators, start = chain(node, _CHAINED)
            kind = kind_of(start)
            for operator in reversed(operators):
                right = kind_of(operator.expression)
                if not isinstance(operator, exp.Div):
                    kind = combine(kind, right)
                    continue
                # A DOUBLE when an operand is one; of exact operands MySQL's exact division
                # (a pass below writes it, and marks it -- a derived table's column may be
                # typed before); of operands not typed it may well be exact in MySQL
                # (rounded, truncated or made UNSIGNED in numeric, as one).
                kinds = {kind, right}
                kind = "float8" if kinds & _FLOAT_KINDS else "decimal" if kinds <= _EXACT_KINDS else None
            return kind
        if isinstance(node, exp.Neg):
            return kind_of(node.this)
        if isinstance(node, (
            exp.Count, exp.Length, exp.DateDiff, exp.Extract, exp.IntDiv, exp.Sign, exp.StrPosition,
            exp.Ascii, exp.BitwiseCount, *_INTEGER_NODES,
        )):
            return "integer"
        if isinstance(node, _VALUE_WINDOW_FUNCTIONS):
            return kind_of(node.this)  # LAG(x) / FIRST_VALUE(x) ... OVER: an x
        if isinstance(node, exp.Sum):
            kind = kind_of(_aggregated(node))  # a REAL's is summed in double precision, as MySQL's (below)
            return "float8" if kind == "float4" else kind if kind in _NUMERIC_KINDS else None
        if isinstance(node, exp.Abs):
            kind = kind_of(node.this)  # PostgreSQL keeps a REAL's ABS a real
            return kind if kind in _NUMERIC_KINDS else None
        if isinstance(node, (exp.Floor, exp.Ceil)):
            kind = kind_of(node.this)
            return "integer" if kind in _EXACT_KINDS else "float8" if kind in _FLOAT_KINDS else None
        if isinstance(node, exp.Subquery):
            return kind_of(_scalar_projection(node))
        if isinstance(node, exp.Window):
            return kind_of(node.this)
        if isinstance(node, exp.Avg):
            kind = kind_of(_aggregated(node))
            return "decimal" if kind in _EXACT_KINDS else "float8" if kind in _FLOAT_KINDS else None
        if isinstance(node, (exp.Min, exp.Max, exp.AnyValue)):
            return kind_of(_aggregated(node))
        if isinstance(node, (exp.Round, exp.Trunc)):
            kind = kind_of(node.this)
            return "float8" if kind in _FLOAT_KINDS else kind if kind in _EXACT_KINDS else None
        if isinstance(node, (exp.Coalesce, exp.Nullif, exp.Greatest, exp.Least)):
            return common([node.this, *node.expressions] if not isinstance(node, exp.Nullif) else [node.this])
        if isinstance(node, exp.If):
            return common([node.args.get("true"), node.args.get("false")])
        if isinstance(node, exp.Case):
            return common([b.args.get("true") for b in node.args.get("ifs") or ()] + [node.args.get("default")])
        if isinstance(node, (exp.Substring, exp.Concat)):  # of bytes, bytes on Aurora DSQL too
            parts = node.expressions if isinstance(node, exp.Concat) else [node.this]
            return "binary" if parts and all(kind_of(part) == "binary" for part in parts) else "text"
        if isinstance(node, (exp.ConcatWs, exp.GroupConcat, exp.Upper, exp.Lower, exp.Trim)):
            return "text"
        if isinstance(node, _TEXT_CALLS):
            return "text" if kind_of(node.this) != "binary" else None
        if isinstance(node, _PREDICATES):
            return "boolean"  # MySQL's 0 / 1, as a TINYINT(1) is
        return None

    def combine(left: Optional[str], right: Optional[str]) -> Optional[str]:
        """The kind of arithmetic over two kinds, as PostgreSQL computes it (a REAL with a
        REAL stays real, with anything else it is double precision)."""
        if left not in _NUMERIC_KINDS or right not in _NUMERIC_KINDS:
            return None
        if left == right == "float4":
            return "float4"
        if {left, right} & _FLOAT_KINDS:
            return "float8"
        return "decimal" if "decimal" in (left, right) else "integer"

    def common(nodes: "list") -> Optional[str]:
        """The kind of a COALESCE / CASE / IF over these values, as PostgreSQL resolves it:
        numbers fold (any double precision -> double, else a REAL -> real), a date string
        beside dates or datetimes is read as one and a time string beside times as one, a
        DATETIME beside a TIMESTAMP is a timestamptz, and a TIME beside a date is MySQL's
        DATETIME (the time on the current date, as chosen_as_mysql writes it)."""
        values = [n for n in nodes if n is not None and not isinstance(n, exp.Null)]
        strings = [n for n in values if isinstance(n, exp.Literal) and n.is_string]
        kinds = {kind_of(n) for n in values if not (isinstance(n, exp.Literal) and n.is_string)}
        if strings and not (
            (kinds and kinds <= {"date", "datetime", "timestamp"} and all(_is_datetime_literal(s) for s in strings))
            or (kinds == {"time"} and all(_is_time_literal(s) for s in strings))
            or kinds == {"binary"}
        ):
            kinds.add("text")  # else the strings are read as the others' type
        if len(kinds) > 1 and kinds <= _TEMPORAL_KINDS:
            return "timestamp" if "timestamp" in kinds else "datetime"
        if len(kinds) > 1 and kinds <= _NUMERIC_KINDS:
            return next(k for k in ("float8", "float4", "decimal") if k in kinds)
        return kinds.pop() if len(kinds) == 1 else None

    # Each bit operator (and BIT_AND / BIT_OR / BIT_XOR) already written, by id: the node, the
    # type Aurora DSQL computes it in, and whether its top bit is set (:func:`top_bit`).
    bits: dict = {}
    # The type of a derived table's or CTE's computed values, by id, each typed once.
    held_types: dict = {}

    def int_shift(node: exp.Expression) -> bool:
        """Whether a shift is of two literals, its result an integer Aurora DSQL computes too."""
        left, count = _integer_literal(node.this), _integer_literal(node.expression)
        if left is None or count is None or not (0 <= left < 1 << 31 and 0 <= count < 32):
            return False
        return isinstance(node, exp.BitwiseRightShift) or left << count < 1 << 31

    def column_bits(declared: Optional[str]) -> Optional[str]:
        """The :func:`bit_type` of a column of a MySQL type."""
        kind = _mysql_kind(declared)
        if kind == "decimal":
            return "numeric"
        if kind != "integer":
            return "double" if kind in _FLOAT_KINDS else "other" if kind not in ("boolean", None) else None
        declared = (declared or "").strip().lower()
        size = re.match(r"bit\s*\(\s*(\d+)", declared)
        if size is not None:
            return "int" if int(size.group(1)) <= 31 else "bigint" if int(size.group(1)) <= 63 else "numeric"
        unsigned = "unsigned" in declared
        if declared.startswith(("bigint", "serial")):
            return "numeric" if unsigned or declared.startswith("serial") else "bigint"
        return "bigint" if unsigned and declared.startswith("int") else "int"

    @bounded
    def bit_type(node: Optional[exp.Expression]) -> Optional[str]:
        """The type Aurora DSQL computes a value in, as its bit operators tell them apart:
        ``int`` (a smallint too), ``bigint``, ``numeric`` -- a BIGINT UNSIGNED column, a DIV, a
        SUM of a bigint, FLOOR of a fraction (a whole double precision too) -- ``double``,
        ``other`` (a string, a date, JSON, bytes), ``wide`` -- a bigint beside a value not
        known, so no int -- or None: not known."""

        def widest(values: "list") -> Optional[str]:
            return widest_of({bit_type(v) for v in values if v is not None and not isinstance(v, exp.Null)})

        def widest_of(types: "set[Optional[str]]") -> Optional[str]:
            if None in types:
                return "wide" if types & {"bigint", "wide"} else None
            return next((t for t in ("other", "double", "numeric", "wide", "bigint", "int") if t in types), None)

        def held(value: object) -> Optional[str]:
            """The type of one value a derived table's column holds."""
            if not isinstance(value, exp.Expression):
                return column_bits(value) if isinstance(value, str) else None
            cached = held_types.get(id(value))
            if cached is None or cached[0] is not value:
                held_types[id(value)] = (value, None)  # one that reads itself tells nothing
                cached = held_types[id(value)] = (value, bit_type(value))
            return cached[1]

        while isinstance(node, (exp.Paren, exp.Neg, exp.Abs, exp.Min, exp.Max, exp.AnyValue, exp.Window,
                                exp.Distinct, *_VALUE_WINDOW_FUNCTIONS)) and _DAY_COUNT not in node.meta:
            node = node.expressions[0] if isinstance(node, exp.Distinct) else node.this
        if node is None:
            return None
        known = bits.get(id(node))
        if known is not None and known[0] is node:
            return known[1]
        value = _integer_literal(node.unnest()) if isinstance(node, exp.Literal) else None
        if value is not None:
            return "int" if value < 1 << 31 else "bigint" if value < 1 << 63 else "numeric"
        if isinstance(node, exp.Literal) and node.is_string and re.fullmatch(r"-?\d{1,9}", node.name):
            return "int"  # '5' & 1: Aurora DSQL reads the literal as the integer
        if isinstance(node, _BITWISE):  # as it will be written
            if isinstance(node, _SHIFTS):
                return "int" if int_shift(node) else "bigint"
            computed = widest([node.this] if isinstance(node, exp.BitwiseNot) else [node.this, node.expression])
            return "bigint" if computed in ("numeric", "wide") else computed
        kind = kind_of(node)
        if kind == "decimal":
            return "numeric"
        if isinstance(node, (exp.Floor, exp.Ceil)) or isinstance(node, (exp.Round, exp.Trunc)) and (
            node.args.get("decimals") is None
        ):
            return "numeric" if kind in _NUMERIC_KINDS else None  # whole, in a type without bits
        if kind in _FLOAT_KINDS or isinstance(node, (exp.Div, exp.Pow, exp.Sqrt, exp.Exp, exp.Ln, exp.Log)):
            return "double"
        if kind not in ("integer", None):
            return "other" if kind != "boolean" else None
        if isinstance(node, exp.Column):
            declared = column_type(node) if column_type is not None else None
            if declared is None and resolver is not None:  # computed, or a UNION's
                values = resolver.values_of(node)
                return widest_of({held(v) for v in values if not isinstance(v, exp.Null)}) if values else None
            return column_bits(declared)
        if isinstance(node, (exp.Cast, exp.TryCast)):
            return "bigint" if node.args["to"].this == exp.DataType.Type.BIGINT else "int"
        if isinstance(node, exp.IntDiv):
            return "numeric"
        if isinstance(node, (exp.Count, exp.BitwiseCount, *_node_names(RowNumber="", Rank="", DenseRank=""))):
            return "bigint"
        if isinstance(node, exp.Sum):
            return {"int": "bigint", None: None}.get(bit_type(_aggregated(node)), "numeric")
        if isinstance(node, _CHAINED) and _DAY_COUNT not in node.meta:
            operators, start = chain(node, _CHAINED)
            return widest([start, *(operator.expression for operator in operators)])
        if isinstance(node, exp.Subquery):
            branches = _output_queries(node.this) if isinstance(node.this, exp.Query) else []
            if not branches or any(len(branch.expressions) != 1 for branch in branches):
                return None
            return widest([branch.expressions[0].unalias() for branch in branches])
        if isinstance(node, (exp.Coalesce, exp.Greatest, exp.Least)):
            return widest([node.this, *node.expressions])
        if isinstance(node, exp.Nullif):
            return bit_type(node.this)
        if isinstance(node, exp.If):
            return widest([node.args.get("true"), node.args.get("false")])
        if isinstance(node, exp.Case):
            return widest([b.args.get("true") for b in node.args.get("ifs") or ()] + [node.args.get("default")])
        return "int" if kind == "integer" else None

    def null_checked(node: exp.Expression) -> exp.Expression:
        """The GREATEST / LEAST inside the NULL check written for it (CASE WHEN a IS NULL OR
        ... THEN NULL ELSE GREATEST(a, ...) END), else ``node`` itself."""
        while isinstance(node, exp.Paren):
            node = node.this
        ifs = node.args.get("ifs") if isinstance(node, exp.Case) else None
        if ifs and len(ifs) == 1 and isinstance(ifs[0].args.get("true"), exp.Null) and isinstance(
            node.args.get("default"), (exp.Greatest, exp.Least)
        ):
            return node.args["default"]
        return node

    def string_typed(node: exp.Expression) -> bool:
        """A GREATEST or LEAST mixing a date or a time with a string literal -- seen through
        the NULL check written for it: a STRING in MySQL, a date or a timestamp here (a
        COALESCE / CASE / IF beside a string is written as MySQL's string: chosen_as_mysql)."""
        values = [v for v in choices(null_checked(node)) if v is not None and not isinstance(v, exp.Null)]
        return any(isinstance(v, exp.Literal) and v.is_string for v in values) and any(
            kind_of(v) in _TEMPORAL_KINDS for v in values if not isinstance(v, exp.Literal)
        )

    def each_choice(node: exp.Expression, write: "Callable[[exp.Expression], exp.Expression]") -> None:
        """Each value a COALESCE / CASE / IF / GREATEST / LEAST chooses, as ``write`` gives
        it (each typed while still in the tree)."""
        if isinstance(node, (exp.Coalesce, exp.Greatest, exp.Least)):
            node.set("this", write(node.this))
            node.set("expressions", [write(e) for e in node.expressions])
            return
        branches = (node.args.get("ifs") or ()) if isinstance(node, exp.Case) else [node]
        for branch in branches:
            if branch.args.get("true") is not None:
                branch.set("true", write(branch.args["true"]))
        key = "default" if isinstance(node, exp.Case) else "false"
        if node.args.get(key) is not None:
            node.set(key, write(node.args[key]))

    @bounded
    def scales(node: exp.Expression) -> "Optional[tuple[int, int]]":
        """``(shown, kept)`` for an exact (integer or decimal) value: the scale MySQL gives it
        -- what it shows and writes as text: a column's, a literal's, a quotient's or an
        AVG's that of its dividend plus div_precision_increment (4), a product's the sum --
        and the fraction digits it computes with, more for a quotient or an AVG (2 / 3
        shows 0.6667 and keeps 0.666666666: :func:`_mysql_quotient_digits`). None: not
        exact, or not known. Read off the expression's own shape, in one pass."""
        while isinstance(node, exp.Paren):
            node = node.this
        if node is None:
            return None
        if _QUOTIENT_SCALE in node.meta:
            return node.meta[_QUOTIENT_SCALE]
        if _DAY_COUNT in node.meta:
            return 0, 0  # DATEDIFF / TO_DAYS, an integer
        if isinstance(node, exp.Column):
            scale = _mysql_decimal_scale(column_type(node)) if column_type is not None else None
            return None if scale is None else (scale, scale)
        if isinstance(node, exp.Literal):
            if node.is_string or "e" in node.name.lower():
                return None
            scale = len(node.name.split(".", 1)[1]) if "." in node.name else 0
            return scale, scale
        if isinstance(node, exp.Cast):
            to = node.args.get("to")
            if _pg_type_kind(to) == "integer" or (isinstance(to, exp.DataType) and to.this == exp.DataType.Type.UBIGINT):
                return 0, 0
            if not (isinstance(to, exp.DataType) and to.this == exp.DataType.Type.DECIMAL):
                return None
            params = to.expressions
            scale = int(params[1].name) if len(params) > 1 and params[1].name.isdigit() else 0
            return scale, scale
        if isinstance(node, _ARGUMENT_SCALED):
            return scales(_aggregated(node))
        if isinstance(node, exp.Subquery):
            projection = _scalar_projection(node)
            return scales(projection) if projection is not None else None
        if isinstance(node, exp.Avg):
            dividend = scales(_aggregated(node))
            return None if dividend is None else (min(dividend[0] + 4, 30), _mysql_quotient_digits(dividend[1], 0))
        if isinstance(node, (exp.Add, exp.Sub)) and interval_of(node) is not None:
            return None  # a date
        if isinstance(node, _CHAINED):
            operators, start = chain(node, _CHAINED)
            # A NULL operand (x + NULL) is left out of a sum or a product: () here.
            value = () if isinstance(start, exp.Null) else scales(start)
            for operator in reversed(operators):
                right = () if isinstance(operator.expression, exp.Null) else scales(operator.expression)
                if isinstance(operator, exp.Div):
                    if not value or not right:
                        return None
                    value = min(value[0] + 4, 30), _mysql_quotient_digits(value[1], right[1])
                    continue
                found = [s for s in (value, right) if s != ()]
                if not found or None in found:
                    return None
                if isinstance(operator, exp.Mul):
                    value = min(sum(s[0] for s in found), 30), min(sum(s[1] for s in found), 30)
                else:
                    value = max(s[0] for s in found), max(s[1] for s in found)
            return value or None
        if isinstance(node, (exp.Round, exp.Trunc)):
            decimals = node.args.get("decimals")
            inner = scales(node.this)
            if inner is None:
                return None
            places = 0 if decimals is None else _integer_literal(decimals)
            # MySQL rounds to no more places than the value shows: ROUND(2 / 3, 9) is 0.6667.
            return None if places is None else (max(0, min(places, inner[0])),) * 2
        branches: "list[Optional[exp.Expression]]" = []
        if isinstance(node, (exp.Coalesce, exp.Greatest, exp.Least)):
            branches = [node.this, *node.expressions]
        elif isinstance(node, exp.If):
            branches = [node.args.get("true"), node.args.get("false")]
        elif isinstance(node, exp.Case):
            branches = [b.args.get("true") for b in node.args.get("ifs") or ()] + [node.args.get("default")]
        elif kind_of(node) == "integer":
            return 0, 0  # COUNT, LENGTH, DATEDIFF, a date part, FLOOR of an exact value
        found = [scales(b) for b in branches if b is not None and not isinstance(b, exp.Null)]
        if not found or None in found:
            return None
        return max(s[0] for s in found), max(s[1] for s in found)  # type: ignore[index]

    def decimal_scale(node: exp.Expression) -> Optional[int]:
        """The scale MySQL shows an exact value at (:func:`scales`), or None."""
        found = scales(node)
        return found[0] if found is not None else None

    @bounded
    def carries_quotient(node: Optional[exp.Expression]) -> bool:
        """Whether an exact value holds more digits than MySQL shows: a quotient or an AVG
        not rounded since -- also one read out of a derived table or a CTE, typed as such
        (:class:`_QuotientType`, which only their columns are given -- a name written bare
        too), which MySQL merges into the query that reads it."""
        while isinstance(node, exp.Paren):
            node = node.this
        if node is None:
            return False
        if _QUOTIENT_SCALE in node.meta or isinstance(node, (exp.Div, exp.Avg)):
            return True
        if _DAY_COUNT in node.meta:
            return False  # DATEDIFF / TO_DAYS, an integer
        if isinstance(node, exp.Column):
            # An unqualified one is the one source of its query that has it, as the resolver
            # bound it: a _QuotientType is only ever a derived table's or a CTE's column.
            mysql_type = column_type(node) if column_type is not None else None
            return isinstance(mysql_type, _QuotientType)
        if isinstance(node, _ARGUMENT_SCALED):
            return carries_quotient(_aggregated(node))
        if isinstance(node, exp.Subquery):
            return carries_quotient(_scalar_projection(node))
        if isinstance(node, (exp.Add, exp.Sub)) and interval_of(node) is not None:
            return carries_quotient(node.this)  # a date
        if isinstance(node, (exp.Add, exp.Sub, exp.Mul, exp.Mod)):
            operators, start = chain(node, (exp.Add, exp.Sub, exp.Mul, exp.Mod))
            return carries_quotient(start) or any(carries_quotient(o.expression) for o in operators)
        if isinstance(node, (exp.Coalesce, exp.Greatest, exp.Least)):
            return any(carries_quotient(n) for n in [node.this, *node.expressions])
        if isinstance(node, exp.If):
            return carries_quotient(node.args.get("true")) or carries_quotient(node.args.get("false"))
        if isinstance(node, exp.Case):
            return any(carries_quotient(b.args.get("true")) for b in node.args.get("ifs") or ()) or carries_quotient(
                node.args.get("default")
            )
        return False

    def shown(node: exp.Expression, *, stored: bool = False) -> exp.Expression:
        """An exact value as MySQL shows it, and makes it text: a quotient (an AVG) at its
        scale -- 10 / 3 is 3.3333 -- where Aurora DSQL's numeric shows every digit. MySQL
        computes with the digits it does not show (2 / 3 * 100 is 66.6667, 10 / 3 = 3.3333
        is false), so only an output or a text is rounded. A CASE / IF shows the branch it
        takes as itself (CASE WHEN c THEN 1 / 3 ELSE 0 END is 0), unless its rows are
        ``stored`` in a temporary table first (a materialized view, DISTINCT, a UNION):
        then every value is at the column's scale (0.0000), as COALESCE's always is."""
        value = node
        while isinstance(value, exp.Paren):
            value = value.this
        if isinstance(value, (exp.If, exp.Case)) and not stored and carries_quotient(value):
            if isinstance(value, exp.If):
                holders = [(value, "true"), (value, "false")]
            else:
                holders = [(branch, "true") for branch in value.args.get("ifs") or ()] + [(value, "default")]
            for holder, key in holders:
                branch = holder.args.get(key)
                if branch is not None:
                    holder.set(key, shown(branch))
            value.meta[_SHOWN] = "branches"
            return node
        scale = decimal_scale(node)
        if scale is None or not carries_quotient(node):
            return node
        rounded = exp.Round(this=node, decimals=exp.Literal.number(scale))
        rounded.meta[_SHOWN] = True
        return rounded

    def float_text(kind: Optional[str]) -> None:
        """Note a FLOAT made text: MySQL's text of it has 6 significant digits."""
        if kind == "float4":
            issue(
                "A FLOAT (REAL) value is made text or written in JSON: MySQL writes a FLOAT with "
                "6 significant digits (1234.57), Aurora DSQL with the digits that read back as "
                "the same REAL (1234.5677) -- the text differs (a DOUBLE's is the same). Where "
                "the text matters, round it (ROUND(x, 2)) or cast it (CAST(x AS DECIMAL(10,2)))."
            )

    def bytes_text(node: exp.Expression) -> None:
        """Note the text of a column of bytes changed to another type (``other binary``)."""
        for column in node.find_all(exp.Column) if kind_of(node) == "other" else ():
            if column_type is not None and (column_type(column) or "").endswith(" binary"):
                issue(_bytes_as_text_note(_shown_value(column)))

    def as_text(node: exp.Expression, *, kept: bool = False) -> exp.Expression:
        """A value as MySQL makes it text: a CHAR(n) column without its padding, a
        TINYINT(1) (boolean here) or a comparison as its digit, a number or a date as its
        digits -- a quotient as many as MySQL shows (``kept``: the digits it keeps, as a
        UNION's string column stores it), a DATETIME / TIME every fractional digit of its
        precision (PostgreSQL's text drops trailing zeros), a TIMESTAMP without a zone (a
        FLOAT's, which MySQL writes with 6 digits, noted)."""
        kind = kind_of(node)
        float_text(kind)
        bytes_text(node)
        if kind == "text":
            return node
        if kind == "boolean":
            node = exp.Cast(this=node, to=exp.DataType.build("INT"))
        elif kind in _EXACT_KINDS and not kept:
            node = shown(node)
        elif kind in ("datetime", "timestamp", "time"):
            digits = fraction_digits(node)
            if digits or kind == "timestamp":
                pattern = "HH24:MI:SS" if kind == "time" else "YYYY-MM-DD HH24:MI:SS"
                pattern += f".FF{digits}" if digits else ""
                return time_text(node, pattern) if kind == "time" else pg_call(
                    "TO_CHAR", node, exp.Literal.string(pattern)
                )
        return exp.Cast(this=node, to=exp.DataType.build("TEXT"))

    def interval_valued(node: Optional[exp.Expression]) -> bool:
        """A TIME column Schema Conversion changed to an interval, or a value chosen from one."""
        node = node.unnest() if node is not None else None
        if isinstance(node, exp.Column):
            declared = column_type(node) if column_type is not None else None
            return re.search(r"\binterval\b", declared or "") is not None
        if isinstance(node, (exp.Min, exp.Max, exp.AnyValue)):
            return interval_valued(node.this)
        return any(interval_valued(value) for value in choices(node))

    def time_text(node: exp.Expression, pattern: str) -> exp.Expression:
        """A TIME as TO_CHAR writes it by ``pattern``: a time of day on a day of its own, as
        TO_CHAR reads no time. An interval as itself, which keeps the hours past 24, and one
        below 0 as its opposite after a '-': TO_CHAR writes the sign in every field."""
        written_as = exp.Literal.string(pattern)
        if not interval_valued(node):
            return pg_call("TO_CHAR", exp.Paren(this=exp.Add(
                this=exp.Cast(this=exp.Literal.string("2000-01-01"), to=exp.DataType.build("DATE")),
                expression=node,
            )), written_as)
        zero = exp.Cast(this=exp.Literal.string("0"), to=exp.DataType.build("INTERVAL", dialect=_POSTGRES))
        return exp.Case(
            ifs=[exp.If(
                this=exp.LT(this=node.copy(), expression=zero),
                true=exp.DPipe(
                    this=exp.Literal.string("-"),
                    expression=pg_call("TO_CHAR", exp.Neg(this=node.copy()), written_as.copy()),
                ),
            )],
            default=pg_call("TO_CHAR", node, written_as),
        )

    def unpadded(node: exp.Expression) -> exp.Expression:
        """A CHAR(n) value as MySQL reads it, without its padding."""
        return exp.Cast(this=node, to=exp.DataType.build("TEXT")) if kind_of(node) == "char" else node

    def leading_number(node: exp.Expression, to: str, *, fraction: bool = False) -> exp.Expression:
        """A string as MySQL reads it as a number: its leading digits after spaces and a
        sign ('1.5' is 1, ' -2x' -2, 'AB' and '' 0) -- with a ``fraction`` and an exponent
        ('1.5abc' is 1.5, '2e1' 20, as an INTERVAL ... SECOND reads it) -- NULL for NULL."""
        pattern = _LEADING_NUMBER if fraction else _LEADING_INTEGER
        digits = exp.Cast(
            this=pg_call("SUBSTRING", node.copy(), exp.Literal.string(pattern)), to=exp.DataType.build(to)
        )
        return exp.Case(ifs=[exp.If(
            this=exp.Not(this=exp.Is(this=node, expression=exp.Null())),
            true=exp.Coalesce(this=digits, expressions=[exp.Literal.number(0)]),
        )])

    def text_value(node: Optional[exp.Expression]) -> bool:
        """Whether a value is text on Aurora DSQL too -- not a string literal, which takes the
        type of what it stands beside."""
        node = node.unnest() if node is not None else None
        if node is None or isinstance(node, (exp.Literal, *_NUMBER_OPERATIONS, *_PREDICATES)):
            return False
        return kind_of(node) in ("text", "char")

    # Whether a derived table's or CTE's computed values are bytes, by id, each read once.
    held_bytes: dict = {}

    @bounded
    def bytes_value(node: Optional[exp.Expression]) -> bool:
        """Bytes on Aurora DSQL too, also a part of them, the least or greatest of them, one of
        the values chosen between, or what a branch of a UNION a column is read from selects."""

        def held(value: object) -> bool:
            if not isinstance(value, exp.Expression):
                return _mysql_kind(value) == "binary" if isinstance(value, str) else False
            cached = held_bytes.get(id(value))
            if cached is None or cached[0] is not value:
                held_bytes[id(value)] = (value, False)  # one that reads itself tells nothing
                cached = held_bytes[id(value)] = (value, bytes_value(value))
            return cached[1]

        kind = kind_of(node)
        if kind is not None or node is None:
            return kind == "binary"
        node = node.unnest()
        if isinstance(node, exp.Column):
            return resolver is not None and any(map(held, resolver.values_of(node)))
        if isinstance(node, (exp.Substring, exp.Min, exp.Max, exp.AnyValue)):
            return bytes_value(_aggregated(node))
        return any(map(bytes_value, choices(node)))

    def member(node: exp.Expression) -> bool:
        """An ENUM or SET column, whose number is not its text's -- nor the number's Schema
        Conversion changed it to."""
        node = node.unnest()
        declared = column_type(node) if column_type is not None and isinstance(node, exp.Column) else None
        return _MEMBER_TYPE.search(declared or "") is not None

    # What MySQL reads as a number and Aurora DSQL does not: texts, ENUM / SET columns, and those
    # changed to another type. And the numbers stored in an ENUM or SET column.
    number_texts: list[str] = []
    number_members: list[str] = []
    changed_members: list[str] = []
    member_numbers: list[str] = []

    def text_as_number(value: exp.Expression, found: "Optional[list[str]]" = None) -> None:
        if found is None:
            found = number_texts if not member(value) else (
                number_members if kind_of(value) in ("text", "char") else changed_members
            )
        name = _shown_value(value if isinstance(value, exp.Subquery) else value.unnest())
        if name not in found:
            found.append(name)

    def as_temporal(node: exp.Expression) -> exp.Expression:
        """A date function's operand as MySQL reads it: a TIME on the current date, an
        integer yyyymmdd as that date."""
        kind = kind_of(node)
        if kind == "time":
            return exp.Paren(this=exp.Add(this=exp.CurrentDate(), expression=node))
        if kind in ("integer", "decimal"):
            return pg_call(
                "TO_DATE", exp.Cast(this=node, to=exp.DataType.build("TEXT")), exp.Literal.string("YYYYMMDD")
            )
        return node

    def truncated_clock(clock: exp.Expression, precision: int) -> exp.Expression:
        """``clock`` (a timestamp) truncated to ``precision`` fractional digits, as MySQL
        truncates NOW(fsp) -- a cast to timestamp(p) would round, half the time into the
        next second (or the next day, at midnight)."""
        if precision >= 6:
            return clock
        if precision == 0:
            return pg_call("DATE_TRUNC", exp.Literal.string("second"), clock)
        if precision == 3:
            return pg_call("DATE_TRUNC", exp.Literal.string("milliseconds"), clock)
        unit = 10 ** (6 - precision)
        micros = exp.Mod(
            this=exp.Extract(this=exp.var("MICROSECONDS"), expression=clock.copy()),
            expression=exp.Literal.number(1000000),
        )
        kept = exp.Mul(
            this=exp.Floor(this=exp.Div(this=micros, expression=exp.Literal.number(unit))),
            expression=exp.Literal.number(unit),
        )
        return exp.Add(
            this=pg_call("DATE_TRUNC", exp.Literal.string("second"), clock),
            expression=exp.Mul(this=kept, expression=exp.Interval(this=exp.Literal.string("1 microsecond"))),
        )

    def fraction_digits(node: Optional[exp.Expression]) -> int:
        """The fractional digits MySQL writes a temporal value with: a column's or a cast's
        precision, date arithmetic's its date's, a choice's widest -- else 0."""
        while isinstance(node, exp.Paren):
            node = node.this
        if isinstance(node, exp.Column):
            declared = (column_type(node) if column_type is not None else None) or ""
            match = re.match(r"^\w+\s*\(\s*(\d+)\s*\)", declared)
            return int(match.group(1)) if match else 0
        if isinstance(node, (exp.Cast, exp.TryCast)):
            to = node.args.get("to")
            params = to.expressions if isinstance(to, exp.DataType) else []
            return int(params[0].name) if params and params[0].name.isdigit() else 0
        if isinstance(node, (exp.Add, exp.Sub, exp.DateAdd, exp.DateSub)) and interval_of(node) is not None:
            return fraction_digits(node.this)
        if isinstance(node, (exp.Min, exp.Max, exp.AnyValue)):
            return fraction_digits(node.this)
        branches = choices(node)
        return max((fraction_digits(b) for b in branches if b is not None), default=0)

    def choices(node: Optional[exp.Expression]) -> "list[Optional[exp.Expression]]":
        """The values a COALESCE / IFNULL, GREATEST / LEAST, IF or CASE chooses between."""
        if isinstance(node, (exp.Coalesce, exp.Greatest, exp.Least)):
            return [node.this, *node.expressions]
        if isinstance(node, exp.If):
            return [node.args.get("true"), node.args.get("false")]
        if isinstance(node, exp.Case):
            return [b.args.get("true") for b in node.args.get("ifs") or ()] + [node.args.get("default")]
        return []

    def mysql_type(node: exp.Expression) -> Optional[str]:
        """The MySQL type a derived table's or CTE's computed column has, by what its
        expression computes (:attr:`_ColumnTypes.typed_by`): a quotient a decimal of its
        scale, a DATETIME(6) its precision."""
        kind = kind_of(node)
        if kind == "decimal":
            scale = decimal_scale(node)
            if scale is None:
                return None
            # A body MySQL materializes stores the column at that scale -- and so does the
            # conversion (its outputs are shown): no digit is left to show or to key on.
            body = node.find_ancestor(exp.Select)
            while body is not None and isinstance(body.parent, exp.SetOperation):
                body = body.parent
            holder = body.parent if body is not None else None
            stored = body is not None and (
                isinstance(holder, exp.CTE)
                or (isinstance(holder, exp.Subquery) and holder.args.get("alias") is not None)
            ) and _mysql_materializes(body)
            return (_QuotientType if carries_quotient(node) and not stored else str)(f"decimal(65,{scale})")
        if kind in ("datetime", "timestamp", "time"):
            precision = fraction_digits(node)
            return (f"{kind}({precision})" if precision else kind) + (" interval" if interval_valued(node) else "")
        if kind == "integer":  # of the width Aurora DSQL computes it with
            return {"int": "int", "numeric": "bigint unsigned"}.get(bit_type(node) or "", "bigint")
        if kind is None and bit_type(node) in ("int", "bigint"):  # of a bit operator's result
            return bit_type(node)
        return _KIND_TYPES.get(kind or "")

    def zero_steps(document: exp.Expression) -> int:
        """How many [0] steps of a nest of followed JSON paths ``document`` holds (each type
        test written for one is marked with the count so far)."""
        return max((node.meta.get(_ZERO_STEPS, 0) for node in document.walk()), default=0)

    def json_at(document: exp.Expression, steps: "list") -> exp.Expression:
        """The JSON value at ``steps`` (:func:`_json_path_steps`) of ``document``, as MySQL's
        path finds it: a member name only in an object, an index only in an array -- and [0]
        of a value that is no array the value itself (MySQL reads it as an array of one)."""
        if all(isinstance(step, str) and not re.fullmatch(r"\s*[+-]?\d+\s*", step) for step in steps):
            return exp.JSONExtract(this=document, expression=_json_path(steps))
        # The operators: JSON_EXTRACT_PATH reads a name that is a number as an index too.
        value = document
        run: list = []
        zeros = zero_steps(document)
        for step in [*steps, None]:
            if step is not None and not (type(step) is int and step == 0):
                run.append(step)
                continue
            if run:
                value = exp.Paren(this=exp.JSONExtract(this=value, expression=_json_path(run), only_json_types=True))
                run = []
            if step is not None:
                bare = value.this if isinstance(value, exp.Paren) else value
                zeros += 1
                typed = pg_call("JSON_TYPEOF", bare.copy())
                typed.meta[_ZERO_STEPS] = zeros
                value = exp.Case(
                    ifs=[exp.If(
                        this=exp.EQ(this=typed, expression=exp.Literal.string("array")),
                        true=exp.JSONExtract(this=value.copy(), expression=_json_path([0]), only_json_types=True),
                    )],
                    default=bare,
                )
        return value

    def json_text_at(document: exp.Expression, steps: "list") -> exp.Expression:
        """The text of the JSON value at ``steps`` -- a string unquoted -- NULL for a JSON
        null."""
        found = json_at(document, steps)
        if isinstance(found, exp.JSONExtract):
            return exp.JSONExtractScalar(this=found.this, expression=found.expression)
        bare = found.this if isinstance(found, exp.Paren) else found
        return exp.Paren(this=exp.JSONBExtractScalar(this=bare, expression=exp.Literal.string("{}")))

    def standing(node: exp.Expression) -> "tuple[exp.Expression, Optional[exp.Expression]]":
        """``(held, parent)``: ``node`` with the parentheses around it, and what holds them."""
        held, parent = node, node.parent
        while isinstance(parent, exp.Paren):
            held, parent = parent, parent.parent
        return held, parent

    def compared_with(held: exp.Expression, parent: Optional[exp.Expression]) -> "Optional[list]":
        """The values ``held`` is compared with -- =, <, IN, BETWEEN, a simple CASE's WHEN
        values (an IN subquery's: none told) -- or None where it is not compared."""
        if isinstance(parent, exp.Between):
            return [parent.args.get("low"), parent.args.get("high")] if parent.this is held else [parent.this]
        if isinstance(parent, exp.In):
            if parent.args.get("query") is not None:
                return []
            return list(parent.expressions) if parent.this is held else [parent.this]
        if isinstance(parent, (exp.EQ, exp.NEQ, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.NullSafeEQ, exp.NullSafeNEQ)):
            return [parent.expression if parent.this is held else parent.this]
        if isinstance(parent, exp.Case) and parent.this is held:
            return [branch.this for branch in parent.args.get("ifs") or ()]
        return None

    def read_as_date(held: exp.Expression, parent: Optional[exp.Expression]) -> bool:
        """Whether a value is read as a date or a time where it stands (the date functions
        written above): DATE / YEAR / DAYOFWEEK / DATE_FORMAT ... of it, EXTRACT, LAST_DAY,
        CONVERT_TZ, a cast to a date or a time, a TIME put on the current date, the date of
        date arithmetic."""
        if isinstance(parent, (exp.TsOrDsToDate, exp.TsOrDsToTimestamp, exp.LastDay, exp.ConvertTimezone)):
            return True
        if isinstance(parent, exp.Extract):
            return held is parent.expression
        if isinstance(parent, (exp.Cast, exp.TryCast)):
            return _pg_type_kind(parent.args.get("to")) in _TEMPORAL_KINDS
        if isinstance(parent, exp.Add) and isinstance(parent.this, exp.CurrentDate):
            return held is parent.expression  # as_temporal's TIME on the current date
        return isinstance(parent, (exp.Add, exp.Sub, exp.DateAdd, exp.DateSub)) and (
            interval_of(parent) is not None and held is parent.this
        )

    def text_context(node: exp.Expression) -> Optional[str]:
        """How MySQL reads a string -- the text of a JSON value (->>), a choice MySQL makes a
        string -- or a JSON value where it stands: 'number' -- compared, IN or BETWEEN with
        numbers, the operand of a simple CASE with number WHENs, in arithmetic, SUM / AVG,
        ROUND / TRUNCATE or a numeric function (ABS, CEIL, SQRT ...); 'remainder' -- MOD /
        DIV, which take a decimal's remainder; 'cast' -- cast to a number; 'plain' -- cast
        to another type, or read by a date function or parsed by STR_TO_DATE (which read a
        JSON null as NULL); 'other' -- compared with a value known not to be text (a date,
        a time, a boolean, json, bytes), or an INTERVAL amount or the date of date
        arithmetic; else None -- shown, made text, compared with text or with a value
        whose type cannot be told (PostgreSQL compares text with text, and reads a
        placeholder's type from it)."""
        held, parent = standing(node)
        if isinstance(parent, exp.Distinct) and isinstance(parent.parent, (exp.Sum, exp.Avg)):
            held, parent = parent, parent.parent  # SUM(DISTINCT x) reads x as SUM(x) does
        if isinstance(parent, exp.Interval) or (
            isinstance(parent, (exp.Add, exp.Sub, exp.DateAdd, exp.DateSub)) and interval_of(parent) is not None
        ):
            return "other"
        if read_as_date(held, parent):
            return "plain"
        if isinstance(parent, (exp.Mod, exp.IntDiv)):
            return "remainder"
        if isinstance(parent, (exp.Add, exp.Sub, exp.Mul, exp.Div, exp.Neg, *_NUMERIC_FUNCTIONS)):
            return "number"
        if isinstance(parent, (exp.Sum, exp.Avg, exp.Round, exp.Trunc)) and parent.this is held:
            return "number"
        if isinstance(parent, (exp.Cast, exp.TryCast)):
            kind = _pg_type_kind(parent.args.get("to"))
            return "cast" if kind in _NUMERIC_KINDS else None if kind in (None, "text", "json") else "plain"
        if isinstance(parent, exp.Nullif) and isinstance(parent.parent, exp.Anonymous) and (
            parent.parent.meta.get(_PG_WRITTEN) and (parent.parent.name or "").upper() in ("TO_DATE", "TO_TIMESTAMP")
        ):
            return "plain"  # STR_TO_DATE's value: MySQL parses 'null' as no date, NULL
        others = compared_with(held, parent)
        if others is None:
            return None
        kinds = {kind_of(o) for o in others if o is not None and not isinstance(o, exp.Null)}
        if kinds and kinds <= _NUMERIC_KINDS:
            return "number"
        return "other" if kinds & _UNTEXTED_KINDS else None

    # A string's character set (_utf8mb4'x', N'x') says how its bytes read: Aurora DSQL's are
    # UTF-8, as the statement's text is. Another set's string is the same where it is ASCII.
    # Before the walk, so every pass reads the plain string.
    for node in list(select.find_all(exp.Introducer, exp.National)):
        if isinstance(node, exp.National):
            node.replace(exp.Literal.string(node.name))
            continue
        value, charset = node.args["expression"], str(node.this).lower()
        plain = charset in _UTF8_INTRODUCERS or (
            charset != "_binary" and charset not in _WIDE_INTRODUCERS and value.sql().isascii()
        )
        if not plain or not isinstance(value, (exp.Literal, exp.Concat)):
            continue  # _binary, and what is reported: below
        path = isinstance(node.parent, (exp.JSONExtract, exp.JSONExtractScalar)) and node.arg_key == "expression"
        node.replace(_MySqlViewDialect().to_json_path(value) if path else value)
    # A COLLATE: Aurora DSQL has none of MySQL's collations and compares as a _bin one does. An
    # index key's is CREATE INDEX's own.
    collations: list[str] = []
    for node in list(select.find_all(exp.Collate)):
        if node.find_ancestor(exp.Index) is not None:
            continue
        name = node.expression.name
        # Imported here: the converter imports this module.
        from dsql_migrator.core.converter import collation_name_changes_behaviour

        if collation_name_changes_behaviour(name, is_postgres=False) and name not in collations:
            collations.append(name)
        # MySQL stores (x collate c): x, without the parentheses.
        held = isinstance(node.this, (exp.Column, exp.Literal)) and isinstance(node.parent, exp.Paren)
        (node.parent if held else node).replace(node.this)
    if collations:
        issue(_collate_note(collations))

    if select.find(exp.Order) is not None:
        _inline_order_aliases(select, resolver, stored=view)
        if resolver is not None:
            resolver.forget()  # read before their columns could be typed
    # The node classes the statement holds, read in one walk: a pass over a construct it
    # does not hold is skipped -- each pass walks the whole tree, and Evaluation converts
    # thousands of views. No pass needs a class that only an earlier pass writes.
    walked = list(select.walk())
    present = {type(node) for node in walked}

    def nodes(*types: type, innermost: bool = False) -> "list[exp.Expression]":
        if not any(issubclass(cls, types) for cls in present):
            return []
        return _innermost_first(select, *types) if innermost else list(select.find_all(*types))

    if resolver is not None:
        resolver.typed_by = mysql_type
    _drop_alias_db(select, resolver.base_columns if resolver is not None else None)
    if on_typed is not None:
        on_typed()
    unquote_json_extracts(select)
    ungrouped_at = len(issues)  # what a GROUP BY refuses is read once the statement is written
    # The statement's own casts to a number, not those the rewrite writes; one of a JSON
    # value is the JSON pass's below.
    number_casts = {
        id(node) for node in walked
        if isinstance(node, exp.Cast) and _pg_type_kind(node.args.get("to")) in _NUMERIC_KINDS
        and not isinstance(node.this.unnest(), (exp.JSONExtract, exp.JSONExtractScalar))
    }
    def value_columns(node: exp.Expression) -> "list[exp.Column]":
        """The columns whose own size an exact value has -- not one a condition, a subquery's WHERE
        or a division reads."""
        found: "list[exp.Column]" = []
        pending: "list[Optional[exp.Expression]]" = [node]
        while pending:
            value = pending.pop()
            value = value.unnest() if value is not None else None
            if isinstance(value, exp.Column):
                found.append(value)
            elif isinstance(value, (exp.Add, exp.Sub, exp.Mul)):
                pending += [value.expression, value.this]
            elif isinstance(value, exp.Query):  # a scalar subquery's
                pending += [query.expressions[0].unalias() for query in _output_queries(value) if query.expressions]
            elif isinstance(value, (exp.Avg, exp.Round, exp.Trunc, exp.Floor, exp.Ceil, exp.Cast, *_ARGUMENT_SCALED)):
                pending.append(_aggregated(value))
            else:
                pending += reversed(choices(value))
        return found

    # MySQL's CAST(x AS DECIMAL) is DECIMAL(10,0): it rounds to a whole number. Aurora DSQL's keeps
    # the fraction. A value with none is the same there.
    wide: list[str] = []
    for node in walked:
        to = node.args.get("to") if isinstance(node, exp.Cast) else None
        if not isinstance(to, exp.DataType) or to.this != exp.DataType.Type.DECIMAL or to.expressions:
            continue
        value = node.this.unnest()
        if kind_of(value) == "boolean" or (scales(value) or (0, 1))[1] == 0 or (
            isinstance(value, exp.Literal) and re.fullmatch(r"[+-]?\d{1,10}", value.name)
        ):
            continue
        to.set("expressions", [exp.DataTypeParam(this=exp.Literal.number(digits)) for digits in (10, 0)])
        wide += [
            _shown_value(column) for column in value_columns(value)
            if column_type is not None and _mysql_whole_digits(column_type(column)) > 10
        ]
    if wide:
        issue(_decimal_cast_note(list(dict.fromkeys(wide))))
    for join in nodes(exp.Join):
        # A JOIN without ON is MySQL's CROSS JOIN -- MySQL stores JOIN ... CROSS JOIN c as
        # ((a join b on(...)) join c), and a LATERAL join with no ON -- which sqlglot writes
        # as a comma: that binds looser than JOIN (a JOIN b JOIN c ON <a's column> is a, (b
        # JOIN c ...) to PostgreSQL, which cannot see a there), and PostgreSQL refuses it
        # inside parentheses. A comma stays one outside them. MySQL's INNER JOIN without ON
        # is a CROSS JOIN too, and its CROSS JOIN ... ON an inner JOIN. STRAIGHT_JOIN is
        # MySQL's.
        kind = (join.args.get("kind") or "").upper()
        if kind == "STRAIGHT_JOIN" or (kind == "CROSS" and join.args.get("on") is not None):
            join.set("kind", None)
        holder = join.parent
        container = holder.parent if holder is not None else None
        nested = (
            isinstance(container, exp.Subquery)
            and container.this is holder
            and container.args.get("alias") is None
        )
        if (
            (nested or not join.meta.get(_COMMA_JOIN))
            and join.args.get("on") is None
            and not join.args.get("using")
            and (join.args.get("kind") or "").upper() in ("", "INNER")
            and not join.args.get("side")
            and not join.args.get("method")
        ):
            join.set("kind", "CROSS")

    # MySQL adds an interval on either side (INTERVAL 1 DAY + d), and stores a view's as d +
    # INTERVAL 1 DAY: the date first, as the passes below read it.
    for node in [n for n in walked if isinstance(n, exp.Add)]:
        if isinstance(node.this, exp.Interval) and not isinstance(node.expression, exp.Interval):
            interval = node.this
            node.set("this", node.expression)
            node.set("expression", interval)

    def assigned(node: exp.Expression) -> bool:
        """An UPDATE's SET item, or an upsert's (ON DUPLICATE KEY UPDATE, ON CONFLICT)."""
        return isinstance(node, exp.EQ) and node.arg_key == "expressions" and isinstance(
            node.parent, (exp.Update, exp.OnConflict)
        )

    def read_as_number(held: exp.Expression) -> bool:
        """Whether MySQL reads the value ``held`` (with its parentheses) as a number where it
        stands: in arithmetic, a bitwise operator, a numeric function, cast or aggregate, or
        beside a number -- compared (<=> too), IN, BETWEEN, IFNULL / COALESCE / NULLIF /
        GREATEST, a branch of a CASE / IF, a simple CASE's operand or WHEN value."""
        parent = held.parent
        if isinstance(parent, exp.Distinct) and isinstance(parent.parent, _NUMERIC_AGGREGATES):
            parent = parent.parent
        if isinstance(parent, _NUMERIC_OPERATIONS):
            return interval_of(parent) is None  # not date arithmetic
        if isinstance(parent, exp.Cast):
            return _pg_type_kind(parent.args.get("to")) in _NUMERIC_KINDS
        beside: "list" = []
        if isinstance(parent, (exp.Coalesce, exp.Greatest, exp.Least, exp.In)):
            beside = [parent.this, *parent.expressions]
            # IN (SELECT ...): beside the subquery's output.
            query = parent.args.get("query") if isinstance(parent, exp.In) else None
            query = query.unnest() if isinstance(query, exp.Subquery) else query
            if isinstance(query, exp.Select) and len(query.expressions) == 1:
                beside.append(query.expressions[0].unalias())
        elif isinstance(
            parent, (exp.EQ, exp.NEQ, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.NullSafeEQ, exp.NullSafeNEQ, exp.Nullif)
        ):
            beside = [parent.this, parent.expression]
            for value in list(beside):
                # Compared with ANY / SOME / ALL (SELECT ...): with the subquery's output.
                query = value.this if isinstance(value, (exp.Any, exp.All)) else None
                query = query.unnest() if isinstance(query, exp.Subquery) else query
                if isinstance(query, exp.Select) and len(query.expressions) == 1:
                    beside.append(query.expressions[0].unalias())
        elif isinstance(parent, exp.Between):
            beside = [parent.this, parent.args.get("low"), parent.args.get("high")]
        elif isinstance(parent, exp.Case) and held.arg_key == "this":
            beside = [branch.this for branch in parent.args.get("ifs") or ()]  # CASE x WHEN 1
        # A CASE's WHEN branch is an If in its ifs; MySQL's IF() -- an If too -- that is the
        # CASE's ELSE or operand chooses by its own condition, a boolean.
        elif isinstance(parent, exp.If) and held.arg_key == "this" and parent.arg_key == "ifs" and isinstance(
            parent.parent, exp.Case
        ):
            beside = [parent.parent.this]  # a simple CASE's WHEN value, beside its operand
        elif isinstance(parent, (exp.If, exp.Case)) and held.arg_key in ("true", "false", "default"):
            branch = isinstance(parent.parent, exp.Case) and parent.arg_key == "ifs" and held.arg_key == "true"
            case = parent.parent if branch else parent
            beside = (
                [case.args.get("true"), case.args.get("false")] if isinstance(case, exp.If)
                else [b.args.get("true") for b in case.args.get("ifs") or ()] + [case.args.get("default")]
            )
        return any(kind_of(value) in _NUMERIC_KINDS for value in beside if value is not None and value is not held)

    def inserted() -> "Iterable[tuple[list[exp.Expression], list[Optional[str]]]]":
        """An INSERT's values as they stand, with the MySQL types of the columns they go to:
        those it names, else the table's own in the inventory's order (nothing for a table it
        cannot type) -- each VALUES row, and each output of its SELECT (of each UNION branch)."""
        for insert in nodes(exp.Insert):
            target = insert.this
            table = target.this if isinstance(target, exp.Schema) else target
            columns = (resolver.base_columns(table) if resolver is not None else None) or {}
            names = [c.name.lower() for c in target.expressions] if isinstance(target, exp.Schema) else list(columns)
            types = [columns.get(name) for name in names]
            source = insert.expression
            if not any(types) or not isinstance(source, exp.Expression):
                continue
            rows = (
                [row for row in source.expressions if isinstance(row, exp.Tuple)] if isinstance(source, exp.Values)
                else _output_queries(source)
            )
            for row in rows:
                items = [item.unalias() for item in row.expressions]
                if len(items) == len(types):
                    yield items, types

    # A bit-value or hexadecimal literal (b'1', 0x41; MySQL 8 stores a view's b'1' as 0x01) is
    # a number beside a number and bytes beside bytes, and so is _binary'x' bytes: written as
    # what it is compared with, or stored in. Elsewhere it is left, and reported.
    stores = {
        id(item): (item, declared) for items, types in inserted()
        for item, declared in zip(items, types)
    }

    def stored_type(node: exp.Expression) -> Optional[str]:
        """The type of the column an INSERT or UPDATE stores ``node`` in, if it does."""
        held, parent = standing(node)
        if assigned(parent) and parent.expression is held:
            return column_type(parent.this) if column_type is not None else None
        return stores.get(id(node), (None, None))[1]

    # A BINARY or BLOB column changed to uuid holds the 16 bytes in their order: the function
    # that shows them as a UUID is its text, and the UUID or the bytes it is compared with, or
    # stored from, are a uuid. What is left of such bytes is reported.
    def uuid_bytes(value: Optional[exp.Expression]) -> bool:
        value = value.unnest() if value is not None else None
        if isinstance(value, _FIRST_KNOWN):
            return any(uuid_bytes(item) for item in chosen_from(value))
        return isinstance(value, exp.Column) and column_type is not None and (
            (column_type(value) or "").endswith(UUID_BYTES)
        )

    def chosen_from(choice: exp.Expression) -> "list[Optional[exp.Expression]]":
        return [choice.this, choice.args.get("expression"), *choice.expressions]

    def meets_uuid_bytes(node: exp.Expression) -> bool:
        declared = stored_type(node)
        if declared is not None:
            return declared.endswith(UUID_BYTES)
        held, parent = standing(node)
        if isinstance(parent, exp.If) and isinstance(parent.parent, exp.Case) and held.arg_key == "this":
            return uuid_bytes(parent.parent.this)  # CASE id WHEN 0x...
        if isinstance(parent, _FIRST_KNOWN):  # COALESCE(id, 0x...)
            return uuid_bytes(parent)
        if isinstance(parent, exp.Tuple):  # (id, n) = (0x..., 1): the value at its place
            place = next(at for at, item in enumerate(parent.expressions) if item is held)
            rows = [other.unnest() for other in compared_with(*standing(parent)) or () if other is not None]
            return any(
                uuid_bytes(seq_get(row.expressions, place)) for row in rows if isinstance(row, exp.Tuple)
            )
        return any(uuid_bytes(other) for other in compared_with(held, parent) or ())

    for node in nodes(exp.Anonymous, exp.Hex, exp.Unhex, exp.BitString, exp.HexString, exp.Introducer):
        name = (node.name or "").upper() if isinstance(node, exp.Anonymous) else ""
        first, second = seq_get(node.expressions, 0), seq_get(node.expressions, 1)
        if name == "BIN_TO_UUID" or isinstance(node, exp.Hex):
            read = first if name else node.this
            # The least and the greatest of its texts are those of its bytes (written below).
            concerned = uuid_bytes(read.this if name and isinstance(read, (exp.Min, exp.Max)) else read)
        else:
            concerned = (name == "UUID_TO_BIN" or not isinstance(node, exp.Anonymous)) and meets_uuid_bytes(node)
        if not concerned:
            continue
        swapped = second is not None and _integer_literal(second) != 0 and second != exp.false()
        value = _literal_bytes(node)
        if name == "BIN_TO_UUID" and not swapped:
            for other in compared_with(*standing(node)) or ():
                if isinstance(other, exp.Literal) and other.is_string:
                    other.replace(exp.Literal.string(other.name.lower()))  # MySQL ignores the case
            node.replace(written(exp.Cast(this=first, to=exp.DataType.build("TEXT"))))
        elif name == "UUID_TO_BIN" and first is not None and not swapped:
            node.replace(
                first if isinstance(first, exp.Uuid)
                else written(exp.Cast(this=first, to=exp.DataType.build("UUID")))
            )
        elif value is not None and len(value) == 16:
            node.replace(written(exp.Cast(
                this=exp.Literal.string(str(uuid.UUID(bytes=value))), to=exp.DataType.build("UUID")
            )))
        else:
            issue(_uuid_bytes_note(node.sql(dialect=_MySqlViewDialect), swapped=swapped))
    left = [node for node in nodes(exp.BitString, exp.HexString) if len(_literal_bytes(node) or b"") == 16]
    if left and any(uuid_bytes(column) for column in nodes(exp.Column)):
        for node in left:
            node.meta[_MAY_BE_UUID] = True

    def meets(literal: exp.Expression) -> "tuple[set[Optional[str]], Optional[str]]":
        """The kinds of the values a literal is computed with, compared with or stored beside,
        and the type of the column it is stored in, if it is."""
        held, parent = standing(literal)
        stored_in = stored_type(literal)
        if isinstance(parent, exp.DefaultColumnConstraint):
            declared = parent.find_ancestor(exp.ColumnDef).args.get("kind")
            stored_in = declared.sql(dialect=_MySqlViewDialect) if declared is not None else None
        if stored_in is not None:
            return {_mysql_kind(stored_in)}, stored_in
        if isinstance(parent, (exp.Add, exp.Sub, exp.Mul, exp.Div, exp.Mod, exp.IntDiv)):
            return ({"integer"} if interval_of(parent) is None else set()), None
        if isinstance(parent, exp.Cast) and _pg_type_kind(parent.args.get("to")) in _NUMERIC_KINDS:
            return {"integer"}, None
        if isinstance(parent, (*_BITWISE, exp.Nullif)):
            others: "Optional[list]" = [parent.expression if parent.this is held else parent.this]
        elif isinstance(parent, exp.If) and isinstance(parent.parent, exp.Case) and held.arg_key == "this":
            others = [parent.parent.this]  # CASE active WHEN b'1'
        else:
            others = compared_with(held, parent)
        return {
            kind_of(other) for other in others or ()
            if other is not None and not isinstance(other.unnest(), (exp.Null, exp.BitString, exp.HexString))
        }, None

    byte_literals = nodes(exp.BitString, exp.HexString, exp.Introducer)
    for node in byte_literals:
        value = _literal_bytes(node)
        introduced = isinstance(node, exp.Introducer)
        if isinstance(node.parent, exp.Introducer):
            continue
        kinds, stored_in = meets(node) if value is not None else (set(), None)
        if kinds == {"binary"}:
            size = re.match(r"binary\s*\((\d+)\)", stored_in or "", re.IGNORECASE)
            if size is not None:
                value = value.ljust(int(size.group(1)), b"\0")  # as MySQL stores it
            node.replace(written(exp.Cast(
                this=exp.Literal.string(f"\\x{value.hex().upper()}"), to=exp.DataType.build("BYTEA")
            )))
        elif not introduced and kinds and kinds <= {"boolean", *_NUMERIC_KINDS} and len(value) <= 8:
            node.replace(exp.Literal.number(int.from_bytes(value, "big")))
        elif introduced and kinds and kinds <= {"text", "char"} and isinstance(node.args["expression"], exp.Literal):
            node.replace(node.args["expression"])
        elif introduced:
            issue(_introducer_note(node.sql(dialect=_POSTGRES)))

    def compared_set(query: Optional[exp.Expression]) -> "list[exp.Expression]":
        """The output of a subquery a value is compared with (IN, ANY / ALL)."""
        query = query.unnest() if query is not None else None
        single = isinstance(query, exp.Select) and len(query.expressions) == 1
        return [query.expressions[0].unalias()] if single else []

    def numeric(value: Optional[exp.Expression]) -> bool:
        return value is not None and kind_of(value) in _NUMERIC_KINDS

    def number_operands(node: exp.Expression) -> "list[Optional[exp.Expression]]":
        """The values an operation, a numeric function or an aggregate reads as numbers -- none for
        a bit operator, which is reported on its own, and for date arithmetic."""
        if not isinstance(node, _NUMBER_OPERATIONS) or isinstance(node, _BITWISE) or interval_of(node) is not None:
            return []
        return [_aggregated(node), node.args.get("expression")]

    def compared_values(node: exp.Expression) -> "tuple[Optional[exp.Expression], list[Optional[exp.Expression]]]":
        """The first value a comparison, NULLIF or simple CASE compares, and those it is compared
        with."""
        if isinstance(node, exp.In):
            return node.this, [*node.expressions, *compared_set(node.args.get("query"))]
        if isinstance(node, exp.Between):
            return node.this, [node.args.get("low"), node.args.get("high")]
        if isinstance(node, exp.Case):
            branches = node.args.get("ifs") or () if node.this is not None else ()
            return node.this, [branch.this for branch in branches]
        other = node.expression
        return node.this, compared_set(other.this) if isinstance(other, (exp.Any, exp.All)) else [other]

    # Bytes, dates and times where MySQL reads a number, a number it stores as a date, and the
    # MIN or MAX of bytes: Aurora DSQL has none of them. Before the passes below write date
    # arithmetic of their own.
    number_bytes: list[str] = []
    number_dates: list[str] = []
    dated: "list[tuple[str, str]]" = []  # the first date or time among them, and its kind
    extremes: list[str] = []

    def not_a_number(value: Optional[exp.Expression]) -> None:
        """Report ``value``, which MySQL reads as a number, where Aurora DSQL cannot."""
        # What an operation computes is a number: a chain of thousands is not typed at each of them.
        if value is None or isinstance(value.unnest(), _NUMBER_OPERATIONS) and interval_of(value.unnest()) is None:
            return
        kind = kind_of(value) or _utc_clock_kind(value)
        if bytes_value(value):
            text_as_number(value, number_bytes)
        elif kind in _TEMPORAL_KINDS:
            text_as_number(value, number_dates)
            if not dated:
                dated.append(("x" if number_dates[-1].endswith("...") else number_dates[-1], kind))

    def zero_date(value: Optional[exp.Expression]) -> bool:
        """The number 0, MySQL's zero date beside a date: reported on its own below."""
        return _integer_literal(value) == 0

    for node in walked:
        for value in number_operands(node):
            not_a_number(value)
        if isinstance(node, exp.Cast) and _pg_type_kind(node.args.get("to")) in _NUMERIC_KINDS:
            not_a_number(node.this)
        elif isinstance(node, _COMPARED):
            first, others = compared_values(node)
            numbers = [other for other in others if numeric(other)]
            if numbers and kind_of(first) in ("date", "datetime", "timestamp"):
                numbers = [number for number in numbers if not zero_date(number)]
            if numbers and (not assigned(node) or kind_of(first) in _TEMPORAL_KINDS):
                not_a_number(first)
            if numeric(first):
                for other in others:
                    not_a_number(other)
        elif isinstance(node, (exp.Min, exp.Max)) and bytes_value(_aggregated(node)):
            text_as_number(node, extremes)
    for items, types in inserted():
        for item, declared in zip(items, types):
            if _mysql_kind(declared) in _NUMERIC_KINDS:
                not_a_number(item)
            elif _mysql_kind(declared) in _TEMPORAL_KINDS and numeric(item) and not zero_date(item):
                text_as_number(item, number_dates)
    if number_dates:
        issue(_date_as_number_note(number_dates, *(dated[0] if dated else ("x", "datetime"))))
    if number_bytes:
        issue(_bytes_as_number_note(number_bytes))
    if extremes:
        issue(_bytes_extreme_note(extremes))

    # An ENUM or SET column changed to a number or a boolean, where MySQL reads its position in
    # the list, and a number stored in one: before the passes below write it as the number it is
    # on Aurora DSQL. MIN / MAX and a choice (IFNULL, IF) read its value, as another one's does.
    def plain_number(value: exp.Expression) -> bool:
        return not member(value) and (
            isinstance(value.unnest(), exp.Boolean) or kind_of(value) in (*_NUMERIC_KINDS, "boolean")
        )

    for node in walked:
        if not isinstance(node, exp.Column) or not member(node):
            continue
        held, parent = standing(node)
        others = compared_with(held, parent)
        if assigned(parent) and parent.this is held:
            if plain_number(parent.expression):
                text_as_number(parent.expression, member_numbers)
        elif kind_of(node) in ("text", "char"):
            continue  # below, with the other texts
        elif others is None:
            chosen = isinstance(parent, (exp.Min, exp.Max, exp.Coalesce, exp.Greatest, exp.Least))
            if isinstance(parent, _BIT_AGGREGATES) or not chosen and (
                held.arg_key not in ("true", "false", "default") and read_as_number(held)
            ):
                text_as_number(node)
        elif any(
            plain_number(value)
            for other in others or compared_set(parent.args.get("query"))
            for value in (compared_set(other.this) if isinstance(other, (exp.Any, exp.All)) else [other])
        ):
            text_as_number(node)
    for items, types in inserted():
        for item, declared in zip(items, types):
            if _MEMBER_TYPE.search(declared or ""):
                if plain_number(item):
                    text_as_number(item, member_numbers)
            elif member(item) and _mysql_kind(declared) in (*_NUMERIC_KINDS, "boolean"):
                text_as_number(item)

    # A TINYINT(1) -- a boolean on Aurora DSQL -- is MySQL's integer 0 / 1, and so is a
    # comparison or a condition (SUM(qty > 2) counts rows): where MySQL reads one as a number
    # (read_as_number) it is written as that integer -- boolean + integer has no operator
    # there, sum(boolean) no function. Elsewhere it stays a boolean: a condition, AND / OR /
    # NOT, IS TRUE, a comparison with another boolean, an output -- and an assignment's
    # target (SET paid = 1), a number assigned to one written as a boolean. Innermost first,
    # each wrapped where it stands.
    holders = (
        exp.Column, exp.If, exp.Case, exp.Coalesce, exp.Nullif, exp.Greatest, exp.Least, exp.Subquery, exp.Window,
    )
    for node in reversed(walked):
        # ANY / SOME / ALL quantify a comparison over a subquery's rows -- no value of their
        # own -- and an IN's subquery is the set it reads (EXISTS (...) is a value: + 0 adds).
        predicate = isinstance(
            node, (exp.Predicate, exp.Connector, exp.Not, exp.Boolean, exp.RegexpLike)
        ) and not isinstance(node, (exp.Any, exp.All))
        if not predicate and not (isinstance(node, holders) and kind_of(node) == "boolean"):
            continue
        held = node
        while isinstance(held.parent, exp.Paren):
            held = held.parent
        if (assigned(held.parent) and held is held.parent.this) or (
            isinstance(held.parent, exp.In) and held.arg_key == "query"
        ):
            continue
        if read_as_number(held):
            cast = _as_integer(exp.Null())
            node.replace(cast)
            cast.set("this", node)

    def as_flag(value: exp.Expression) -> exp.Expression:
        """A number stored in a TINYINT(1) -- a boolean on Aurora DSQL, which has no cast from
        an integer to one -- or tested as a condition, written where it stands: TRUE / FALSE
        for an integer literal, else (v <> 0), an operator in parentheses (POWER(n, 2) is a
        call). Returns what it wrote."""
        literal = _integer_literal(value)
        if literal is not None:
            flag: exp.Expression = exp.Boolean(this=literal != 0)
            value.replace(flag)
            return flag
        flag = exp.NEQ(this=exp.Null(), expression=exp.Literal.number(0))
        value.replace(flag)
        operator = isinstance(value, exp.Binary) and not isinstance(value, exp.Pow)
        flag.set("this", exp.Paren(this=value) if operator else value)
        return flag

    def boolean_valued(item: exp.Expression) -> bool:
        """TRUE / FALSE, a condition, or a boolean (a TINYINT(1)), or an IF / CASE /
        COALESCE / NULLIF that chooses only such values (and NULL)."""
        item = item.unnest()
        if isinstance(item, (exp.If, exp.Case, exp.Coalesce, exp.Nullif)):
            if isinstance(item, exp.If):
                choices = [item.args.get("true"), item.args.get("false")]
            elif isinstance(item, exp.Case):
                choices = [b.args.get("true") for b in item.args.get("ifs") or ()] + [item.args.get("default")]
            else:
                choices = [item.this, *(item.expressions if isinstance(item, exp.Coalesce) else ())]
            values = [c for c in choices if c is not None and not isinstance(c.unnest(), exp.Null)]
            return bool(values) and all(boolean_valued(c) for c in values)
        return isinstance(item, (exp.Predicate, exp.Connector, exp.Not, exp.Boolean)) or (
            kind_of(item) == "boolean"
        )

    def stored(item: exp.Expression, kind: Optional[str]) -> None:
        """A boolean stored in a column of ``kind`` written as MySQL stores it, in place: in a
        number column its 1 / 0 (Aurora DSQL has no assignment cast from a boolean), in a
        string one the text of that digit (Aurora DSQL's assignment cast stores 'true' /
        'false')."""
        if kind not in (*_NUMERIC_KINDS, "text", "char") or not boolean_valued(item):
            return
        cast = _as_integer(exp.Null())
        item.replace(cast)
        cast.set("this", item)
        if kind in ("text", "char"):
            text = exp.Cast(this=exp.Null(), to=exp.DataType.build("TEXT"))
            cast.replace(text)
            text.set("this", cast)

    # An UPDATE's or an upsert's SET items: a number stored in a TINYINT(1) as a boolean, and
    # a boolean stored in a number or string column as MySQL stores it (a comparison beside
    # a number column is cast above).
    for node in [n for n in walked if assigned(n)]:
        if kind_of(node.this) == "boolean" and kind_of(node.expression) == "integer":
            as_flag(node.expression)
        else:
            stored(node.expression, kind_of(node.this))
    # An INSERT's values the same way; a table it cannot type is left as written.
    for items, types in inserted():
        kinds = [_mysql_kind(declared) for declared in types]
        # Each typed while all are still in the tree.
        flagged = [item for item, kind in zip(items, kinds) if kind == "boolean" and kind_of(item) == "integer"]
        counted = [(item, kind) for item, kind in zip(items, kinds) if kind != "boolean" and boolean_valued(item)]
        for item in flagged:
            as_flag(item)
        for item, kind in counted:
            stored(item, kind)

    # MySQL computes a FLOAT in double precision: PostgreSQL computes real op real in real
    # (with any other operand in double precision) -- and its sum(real) adds in real, losing
    # the cents of 100000.25 + 23456.53 before any later cast. MOD of a FLOAT / DOUBLE is C's
    # fmod in MySQL, which Aurora DSQL has no operator for, nor an exact form of: reported.
    # Innermost first, each operator's kind read once (a chain of thousands stays linear):
    # (f * f) * f is double precision once f * f is.
    arithmetic: dict = {}

    def operand_kind(node: exp.Expression) -> Optional[str]:
        while isinstance(node, exp.Paren):
            node = node.this
        known = arithmetic.get(id(node))
        return known[1] if known is not None and known[0] is node else kind_of(node)

    for node in reversed(walked):
        if not isinstance(node, (exp.Add, exp.Sub, exp.Mul, exp.Mod)) or interval_of(node) is not None:
            continue
        kinds = [operand_kind(node.this), operand_kind(node.expression)]
        if kinds == ["float4", "float4"] and not isinstance(node, exp.Mod):
            for key in ("this", "expression"):
                node.set(key, exp.Cast(this=node.args[key], to=exp.DataType.build("DOUBLE PRECISION")))
            kinds = ["float8", "float8"]
        if isinstance(node, exp.Mod) and set(kinds) & _FLOAT_KINDS:
            issue(
                "MOD() / % of a FLOAT or DOUBLE is C's fmod in MySQL, which Aurora DSQL has no "
                "operator for (the statement fails there) and no exact form of: x - TRUNC(x / y) "
                "* y in double precision gives fmod's value except where x / y rounds to a whole "
                "number (MOD(1, 0.1e0) is 0.09999999999999995 in MySQL, 0 that way). Rewrite it "
                "-- in numeric (CAST(x AS NUMERIC) % y) where the values are decimals at heart."
            )
        arithmetic[id(node)] = (node, combine(*kinds))
    for node in [n for n in walked if isinstance(n, exp.Sum)]:
        value = _aggregated(node)
        if value is not None and kind_of(value) == "float4":
            # Wrapped where it stands, not copied: the passes below read the nodes as walked
            # (a % b in it divides by NULLIF(b, 0) too).
            cast = exp.Cast(this=exp.Null(), to=exp.DataType.build("DOUBLE PRECISION"))
            value.replace(cast)
            cast.set("this", value)

    # MySQL's a % b, MOD(a, b) and a DIV b are NULL for a 0 divisor, as its division is;
    # Aurora DSQL raises division by zero.
    for node in [n for n in walked if isinstance(n, (exp.Mod, exp.IntDiv))]:
        divisor = node.expression
        bare = divisor.unnest() if isinstance(divisor, exp.Expression) else None
        if not (
            (isinstance(bare, exp.Literal) and bare.is_number and float(bare.name) != 0)
            or (isinstance(divisor, exp.Nullif) and _integer_literal(divisor.expression) == 0)
        ):
            node.set("expression", exp.Nullif(this=divisor, expression=exp.Literal.number(0)))
    # MySQL's SIGN is an integer; PostgreSQL's sign(integer) a double precision.
    for node in [n for n in walked if isinstance(n, exp.Sign)]:
        cast = _as_integer(exp.Null())
        node.replace(cast)
        cast.set("this", node)

    def windowed(node: exp.Expression) -> Optional[exp.Window]:
        """The window ``node`` is the function of (under FILTER / RESPECT NULLS), or None."""
        while isinstance(node.parent, (exp.Filter, exp.RespectNulls, exp.IgnoreNulls)) and node.arg_key == "this":
            node = node.parent
        return node.parent if isinstance(node.parent, exp.Window) and node.arg_key == "this" else None

    def stored_argument(function: exp.Expression) -> None:
        """MySQL keeps a window function's row values in the window's buffer, each at its
        scale: SUM(a / b) OVER () adds 0.3333, not 0.333333333 (a constant is not kept
        there)."""
        value = _aggregated(function)
        if value is not None and value.find(exp.Column) is not None and carries_quotient(value):
            value.replace(shown(value.copy(), stored=True))

    def exact_quotient(
        dividend: exp.Expression, divisor: exp.Expression, found: "tuple[int, int]"
    ) -> exp.Expression:
        """MySQL's exact division as written for Aurora DSQL: DIV(x * 10^k, NULLIF(y, 0)) *
        10^-k, k the digits MySQL keeps (``found``: :func:`scales`)."""
        if kind_of(dividend) == "integer":  # an integer times 10^k overflows int4 / int8
            dividend = exp.Cast(this=dividend, to=exp.DataType.build("NUMERIC"))
        if not (isinstance(divisor, exp.Nullif) and _integer_literal(divisor.expression) == 0):
            divisor = exp.Nullif(this=divisor, expression=exp.Literal.number(0))  # a / NULLIF(b, 0) already is
        shifted = exp.Mul(this=dividend, expression=exp.Literal.number(10 ** found[1]))
        quotient = exp.Mul(
            this=exp.IntDiv(this=shifted, expression=divisor),
            expression=exp.Literal.number(f"{decimal.Decimal(1).scaleb(-found[1]):f}"),
        )
        quotient.meta[_QUOTIENT_SCALE] = found
        return quotient

    # MySQL's exact division: integers and decimals divide to a DECIMAL shown at the
    # dividend's scale plus div_precision_increment (4) -- 10 / 3 is 3.3333 -- never a
    # double, and x / 0 is NULL. It computes with more digits, truncated
    # (_mysql_quotient_digits: 2 / 3 is 0.666666666, so 2 / 3 * 1000000 is 666666.6660): so
    # is it written, exactly, as DIV(x * 10^k, y) * 10^-k -- PostgreSQL's numeric division
    # keeps 16 significant digits, rounded, fewer than MySQL's from a quotient of 10^8 on.
    # shown() gives an output MySQL's scale. An AVG of an exact value is MySQL's division of
    # its SUM by its COUNT (of the DISTINCT values, over the same window), the same exact
    # division -- PostgreSQL's avg is the rounded one. Innermost first: a quotient divided is
    # one too.
    for node in nodes(exp.Div, exp.Avg, innermost=True):
        if node.args.get("typed"):
            continue
        if isinstance(node, exp.Avg):
            if windowed(node) is not None:
                stored_argument(node)
            found = scales(node) if kind_of(_aggregated(node)) in _EXACT_KINDS else None
            if found is None:
                continue
            target = node
            while isinstance(target.parent, (exp.Window, exp.Filter)) and target.arg_key == "this":
                target = target.parent  # the window, never AVG(x) inside it

            def over(function: exp.Expression) -> exp.Expression:
                """``function`` in place of the AVG, under its window."""
                if target is node:
                    return function
                copy = target.copy()
                inner = copy
                while not isinstance(inner, exp.Avg):
                    inner = inner.this
                inner.replace(function)
                return copy

            total = over(exp.Sum(this=node.this.copy()))
            if kind_of(_aggregated(node)) == "integer":  # typed in place: the copy is no column of the tree
                total = exp.Cast(this=total, to=exp.DataType.build("NUMERIC"))
            quotient = exact_quotient(total, over(exp.Count(this=node.this.copy())), found)
            if target is not node:
                # A window's result is kept at its scale before what computes with it:
                # AVG(x) OVER (...) * 1000000000 multiplies 1.3333, not 1.333333333.
                quotient = shown(quotient, stored=True)
            elif isinstance(target.parent, (exp.Div, exp.Mod, exp.IntDiv)) and target.arg_key == "expression":
                quotient = exp.Paren(this=quotient)
            target.replace(quotient)
            continue
        kinds = {kind_of(node.this), kind_of(node.expression)}
        found = scales(node) if kinds <= _EXACT_KINDS else None
        if found is None:
            continue
        quotient = exact_quotient(node.this, node.expression, found)
        if isinstance(node.parent, (exp.Div, exp.Mod, exp.IntDiv)) and node.arg_key == "expression":
            quotient = exp.Paren(this=quotient)
        node.replace(quotient)

    # A window function's result is kept at its scale too, before what computes with it:
    # SUM(1 / 3) OVER () * 1000000000 multiplies 0.3333 (an AVG's is kept above).
    for window in nodes(exp.Window):
        function = window.this
        while isinstance(function, (exp.Filter, exp.RespectNulls, exp.IgnoreNulls)):
            function = function.this
        if not isinstance(function, exp.Func):
            continue  # a WINDOW clause's own definition (WINDOW w AS (...)): a name, no function
        if not isinstance(function, exp.Avg):  # an AVG's argument is kept above
            stored_argument(function)
        if carries_quotient(window):
            window.replace(shown(window.copy(), stored=True))

    # MySQL keys a GROUP BY, a window's PARTITION BY / ORDER BY and a COUNT(DISTINCT ...) on
    # a quotient at its shown scale -- 1 / 3 and 3333 / 10000 are one key, 0.3333 -- where
    # Aurora DSQL keys on the digits it keeps; rewriting the key would change what the
    # select list may read, so it is reported. GROUP BY 1 or an alias keys on the output,
    # shown at that scale on both.
    keys: list = []
    for group in nodes(exp.Group):
        keys += group.expressions
    for window in nodes(exp.Window):
        order = window.args.get("order")
        keys += [*(window.args.get("partition_by") or ()), *(o.this for o in (order.expressions if order else ()))]
    for count in nodes(exp.Count):
        if isinstance(count.this, exp.Distinct):
            keys += count.this.expressions
    if any(carries_quotient(key) and decimal_scale(key) is not None for key in keys):
        issue(
            "A quotient (an AVG) is a GROUP BY, PARTITION BY, window ORDER BY or COUNT(DISTINCT "
            "...) key: MySQL keys it at the scale it shows -- 1 / 3 and 3333 / 10000 are one "
            "key, 0.3333 -- where Aurora DSQL keys it by every digit it keeps, so groups, ranks "
            "or counts can differ. Key it by ROUND(q, 4) (the scale MySQL shows the quotient "
            "at) where that matters."
        )

    # Dates written with a format: from the format MySQL wrote (innermost first, so a
    # STR_TO_DATE inside a DATE_FORMAT is written too).
    for node in nodes(exp.Anonymous, innermost=True):
        name = (node.name or "").upper()
        if name not in ("DATE_FORMAT", "STR_TO_DATE", "FROM_UNIXTIME") or len(node.expressions) != 2:
            continue
        value = node.expressions[0]
        parsing = name == "STR_TO_DATE"
        kinds: set = set()
        dynamic = False
        leaves = _format_leaves(node.expressions[1])
        for leaf in leaves:
            if isinstance(leaf, exp.Literal) and leaf.is_string:
                specifiers = set(_mysql_format_specifiers(leaf.name))
                timed = bool(specifiers & _MYSQL_TIME_SPECIFIERS)
                dated = bool(specifiers & _MYSQL_DATE_SPECIFIERS)
                kinds.add("datetime" if timed and dated else "time" if timed else "date")
                pattern, unmapped = _mysql_format_to_pg(leaf.name, parsing=parsing)
                misformat(name, unmapped)
                leaf.replace(exp.Literal.string(pattern))
            elif not isinstance(leaf, exp.Null):
                dynamic = True
        if dynamic:
            issue(
                f"{name}() is given a format read at run time (a column or an expression), "
                "which Aurora DSQL reads in its own pattern language, not MySQL's: write the "
                "format as a literal."
            )
        fmt = node.expressions[1]
        if name == "DATE_FORMAT":
            node.replace(pg_call("TO_CHAR", exp.TsOrDsToTimestamp(this=as_temporal(value)), fmt))
        elif name == "FROM_UNIXTIME":
            # Under a source zone (G157) the zone's wall clock of the instant, as MySQL
            # formats it there; else the session's (TO_CHAR of a timestamptz).
            instant = exp.UnixToTime(this=value)
            node.replace(pg_call(
                "TO_CHAR", _zone_clock(zone, instant) if zone is not None else instant, fmt
            ))
        else:
            # Typed as MySQL types it: a format chosen at run time is a DATETIME(6). An
            # empty string is NULL to MySQL for a format with a date (TO_DATE reads it as
            # 0001-01-01 BC), midnight for a time-only one -- as TO_TIMESTAMP reads it.
            # Input left over after the format is ignored by both, and a value shorter than
            # it read as far as it goes.
            kind = kinds.pop() if len(kinds) == 1 and len(leaves) == 1 else "datetime"
            text = value if kind_of(value) in ("text", "char", None) else exp.Cast(
                this=value, to=exp.DataType.build("TEXT")
            )
            if kind != "time":
                text = exp.Nullif(this=text, expression=exp.Literal.string(""))
            if not (isinstance(value, exp.Literal) and value.is_string):
                issue(
                    "STR_TO_DATE() returns NULL for a value it cannot read with its format "
                    "(input left over after the format is ignored); Aurora DSQL's TO_DATE / "
                    "TO_TIMESTAMP raise an error for one they cannot read (or an impossible "
                    "date such as 31/02) -- failing every query that reads it -- and read one "
                    "whose separators differ as a date. If every value matches the format "
                    "nothing changes; otherwise guard the call (CASE WHEN value ~ '<pattern>' "
                    "THEN ... END). A date and time is read in the session's time zone, which "
                    "is UTC unless the session sets another: in a zone with daylight saving "
                    "time, a time in the hour the clocks skip comes back an hour later."
                )
            if kind == "date":
                node.replace(pg_call("TO_DATE", text, fmt))
            elif kind == "time":
                node.replace(exp.Cast(this=pg_call("TO_TIMESTAMP", text, fmt), to=exp.DataType.build("TIME")))
            else:
                # TO_TIMESTAMP reads the wall clock in the session's time zone, and the cast
                # gives it back -- the same, but for a time in a daylight-saving gap (noted).
                node.replace(exp.Cast(this=pg_call("TO_TIMESTAMP", text, fmt), to=exp.DataType.build("TIMESTAMP")))
    for node in nodes(exp.Anonymous):
        if (node.name or "").upper() == "TO_DAYS" and len(node.expressions) == 1:
            # Days since MySQL's year 0, of which 0001-01-01 is day 366.
            days = exp.Add(
                this=exp.Sub(
                    this=exp.Cast(this=as_temporal(node.expressions[0]), to=exp.DataType.build("DATE")),
                    expression=exp.Cast(
                        this=exp.Literal.string("0001-01-01"), to=exp.DataType.build("DATE")
                    ),
                ),
                expression=exp.Literal.number(366),
            )
            days.meta[_DAY_COUNT] = True
            node.replace(exp.Paren(this=days))
    for node in nodes(*_EXTRACT_FIELDS):
        node.replace(
            _as_integer(exp.Extract(this=exp.var(_EXTRACT_FIELDS[type(node)]), expression=node.this))
        )
    for node in nodes(exp.Week):
        # MySQL stores WEEKOFYEAR(x) as week(x, 3): the ISO week, EXTRACT's. Its other
        # modes have no Aurora DSQL counterpart and are reported.
        mode = node.args.get("mode")
        if isinstance(mode, exp.Literal) and mode.name == "3":
            node.replace(_as_integer(exp.Extract(this=exp.var("WEEK"), expression=node.this)))
    for node in nodes(exp.Second):
        node.replace(
            _as_integer(exp.Floor(this=exp.Extract(this=exp.var("SECOND"), expression=node.this)))
        )
    for node in nodes(exp.DayOfWeek):
        node.replace(
            exp.Paren(this=exp.Add(
                this=_as_integer(exp.Extract(this=exp.var("DOW"), expression=node.this)),
                expression=exp.Literal.number(1),
            ))
        )
    for node in nodes(exp.DateDiff):
        if node.args.get("unit") is None and node.expression is not None:
            days = exp.Sub(
                this=exp.Cast(this=node.this, to=exp.DataType.build("DATE")),
                expression=exp.Cast(this=node.expression, to=exp.DataType.build("DATE")),
            )
            days.meta[_DAY_COUNT] = True
            node.replace(exp.Paren(this=days))
    for node in nodes(exp.Time):
        node.replace(exp.Cast(this=node.this, to=exp.DataType.build("TIME")))
    for node in nodes(exp.Timestamp):
        if node.args.get("zone") is None:
            node.replace(exp.Cast(this=node.this, to=exp.DataType.build("TIMESTAMP")))
        else:
            note("TIMESTAMP")  # the two-argument form, which adds a time
    for node in nodes(exp.Dayname):
        # Of its date, as MONTHNAME is: a string or a number is a date to MySQL too.
        node.replace(written(exp.func(
            "TO_CHAR", exp.TsOrDsToDate(this=as_temporal(node.this)), exp.Literal.string("FMDay")
        )))

    def precision_of(node: exp.Expression) -> int:
        fsp = node.this if isinstance(node.this, exp.Literal) else (
            node.expressions[0] if isinstance(node, exp.Anonymous) and node.expressions else None
        )
        try:
            return int(fsp.name) if isinstance(fsp, exp.Literal) else 0
        except ValueError:
            return 0

    # The session's / UTC wall clock, truncated to its fsp as MySQL does (NOW() and its
    # synonyms, CURTIME, UTC_*). Each built from a fresh LOCALTIMESTAMP / CURRENT_TIMESTAMP
    # made after this pass, so no rewrite takes it again. Under a source zone (G149) the
    # session's clock becomes that zone's at the end, SYSDATE() with it: it is the time it
    # runs, NOW() the time its statement began, one value in a view's query either way.
    clocks: list = []
    for node in nodes(exp.CurrentTimestamp, exp.CurrentTime, *_NOW_SYNONYMS, *_UTC_CLOCKS):
        clocks.append(node)
    clock_names = ("now", "sysdate") if zone is not None else ("now",)
    clocks += [
        n for n in nodes(exp.Anonymous)
        if (n.name or "").lower() in clock_names and len(n.expressions) <= 1
    ]
    clocks += [n for n in nodes(exp.Column) if _utc_clock_kind(n) is not None]
    for node in clocks:
        precision = precision_of(node)
        utc_kind = _utc_clock_kind(node)
        if utc_kind is not None:
            clock = exp.AtTimeZone(this=exp.CurrentTimestamp(), zone=exp.Literal.string("UTC"))
            if utc_kind == "date":
                node.replace(exp.Cast(this=clock, to=exp.DataType.build("DATE")))
                continue
            truncated = truncated_clock(clock, precision)
            node.replace(
                exp.Cast(this=truncated, to=exp.DataType.build("TIME")) if utc_kind == "time" else truncated
            )
            continue
        truncated = truncated_clock(exp.Localtimestamp(), precision)
        if isinstance(node, exp.CurrentTime):
            node.replace(exp.Cast(this=truncated, to=exp.DataType.build("TIME")))
        else:
            node.replace(truncated)

    def json_keyed(held: exp.Expression, parent: Optional[exp.Expression]) -> bool:
        """Whether a value is compared, ordered, grouped or made distinct where it stands."""
        if compared_with(held, parent) is not None or isinstance(parent, (*_COMPARISONS, exp.Ordered, exp.Group)):
            return True
        if isinstance(parent, (exp.Min, exp.Max, exp.Distinct)):
            return True
        if isinstance(parent, exp.Window):
            return any(key is held for key in parent.args.get("partition_by") or ())
        query = parent.parent if isinstance(parent, exp.Alias) else parent
        listed = held if parent is query else parent
        return isinstance(query, exp.Select) and bool(query.args.get("distinct")) and any(
            projection is listed for projection in query.expressions
        )

    def json_number_note() -> None:
        issue(
            "MySQL reads a JSON value (JSON_EXTRACT / ->) or its text (->>, "
            "JSON_UNQUOTE(JSON_EXTRACT(...))) as a number where it meets one -- compared with a "
            "number, in arithmetic, SUM / AVG, ROUND / TRUNCATE, a numeric function, a cast -- "
            "and it is written so here (CAST(... AS DOUBLE PRECISION), NUMERIC in MOD / DIV). A "
            "text that is not a number reads as its leading digits in MySQL (0 when it has none, "
            "a JSON true 1) and fails the cast on Aurora DSQL; a JSON null, 0 in MySQL, is NULL "
            "here. If the values can be other than numbers, guard the cast."
        )

    def json_null_text(document: exp.Expression, steps: "list") -> exp.Expression:
        """MySQL's ->> as Aurora DSQL computes it: the text of the value, and of a JSON null
        the text 'null' (Aurora DSQL's is NULL)."""
        return exp.Coalesce(
            this=json_text_at(document, steps),
            expressions=[exp.Case(ifs=[exp.If(
                this=exp.Not(this=exp.Is(this=json_at(document.copy(), steps), expression=exp.Null())),
                true=exp.Literal.string("null"),
            )])],
        )

    # MySQL's JSON paths -- JSON_EXTRACT / -> and ->> (JSON_UNQUOTE(JSON_EXTRACT(...))) --
    # as Aurora DSQL follows them; one it cannot follow is reported.
    unfollowed: list = []
    # A ->> a query groups by is written as that GROUP BY key wherever the query reads it
    # (by its text as written): PostgreSQL computes a grouped query's outputs from its keys,
    # and a cast of the bare text is not one of them.
    grouped = {
        (id(group.parent), key.unnest().sql())
        for group in nodes(exp.Group)
        for key in group.expressions
        if isinstance(key.unnest(), exp.JSONExtractScalar)
    }
    # (A ->> a view stores as json_unquote(json_extract(...)) is one only since the walk.)
    as_written = {id(n): (n, n.sql()) for n in select.find_all(exp.JSONExtractScalar)} if grouped else {}
    for node in nodes(exp.JSONExtract, exp.JSONExtractScalar, innermost=True):
        steps = _json_path_steps(node.expression)
        # A [0] step holds its value three times, and a nested call's document is the inner
        # call's value: the steps are counted through the nest (27 copies a level, else).
        zeros = sum(1 for step in steps or () if type(step) is int and step == 0)
        if zeros:
            zeros += zero_steps(node.this)
        if steps is None or node.expressions or zeros > _MAX_ZERO_STEPS:
            # Left as MySQL's own call, which Aurora DSQL refuses -- JSON_EXTRACT_PATH would
            # read such a path as a key, NULL on every row (and sqlglot writes no wildcard) --
            # and reported below, not as a call left untranslated.
            holder = node.parent
            call = written(exp.Anonymous(this="JSON_EXTRACT", expressions=[
                node.this, *(_json_path_text(p) for p in [node.expression, *node.expressions])
            ]))
            node.replace(call)
            if isinstance(holder, exp.Anonymous) and (holder.name or "").upper() == "JSON_UNQUOTE":
                written(holder)
            unfollowed.append(call.sql(dialect=_MySqlViewDialect))
            continue
        document = node.this
        if kind_of(document) != "json":
            # MySQL reads a JSON document from a string too -- and a document whose type
            # cannot be told (another view's column) may be one: the cast leaves a json as it is.
            document = exp.Cast(this=document, to=exp.DataType.build("JSON"))
        held, parent = standing(node)
        context = text_context(node)
        if isinstance(node, exp.JSONExtract):
            if json_keyed(held, parent):
                issue(
                    "A JSON value (JSON_EXTRACT / ->) is compared, ordered, grouped or made "
                    "distinct: MySQL compares JSON values by their JSON type and value (the JSON "
                    "number 5 equals 5, the string \"5\" does not), and Aurora DSQL has no "
                    "comparison of json values -- the statement fails there. Compare, order or "
                    "group by its text instead: x ->> 'k' = 'v', or CAST(x ->> 'k' AS NUMERIC) "
                    "= 5 for a number."
                )
            elif context in ("number", "remainder", "cast"):
                # MySQL reads a JSON number as itself, a string by its text: the double of
                # its unquoted text.
                json_number_note()
                unquoted = json_text_at(document, steps)
                node.replace(unquoted if context == "cast" else exp.Cast(
                    this=unquoted, to=exp.DataType.build("NUMERIC" if context == "remainder" else "DOUBLE PRECISION")
                ))
                continue
            node.replace(json_at(document, steps))
            continue
        query = node.find_ancestor(exp.Select)
        known = as_written.get(id(node))
        text: Optional[exp.Expression] = None
        if context not in (None, "other") and query is not None and known is not None and (
            known[0] is node and (id(query), known[1]) in grouped
        ):
            # Its query groups by it: the GROUP BY key's own form under the reading, a JSON
            # null's 'null' read as the NULL the plain text is.
            text = exp.Nullif(this=json_null_text(document, steps), expression=exp.Literal.string("null"))
        elif context in ("number", "remainder", "cast", "plain"):
            text = json_text_at(document, steps)
        if context in ("number", "remainder", "cast"):
            json_number_note()
            node.replace(text if context == "cast" else exp.Cast(
                this=text, to=exp.DataType.build("NUMERIC" if context == "remainder" else "DOUBLE PRECISION")
            ))
            continue
        if context == "plain":
            node.replace(text)
            continue
        if context == "other":
            issue(
                "The text of a JSON value (->>, JSON_UNQUOTE(JSON_EXTRACT(...))) is compared "
                "with a value that is not text -- a date, a time, a boolean, a json value, bytes "
                "-- or is the date of date arithmetic or an INTERVAL amount: MySQL converts the "
                "text to the type it needs there (a date; an amount by its leading integer), "
                "Aurora DSQL does not and the statement fails. Cast it to that type."
            )
        # MySQL's ->> of a JSON null is the text 'null'; Aurora DSQL's is NULL.
        node.replace(json_null_text(document, steps))

    for column in nodes(exp.Column):
        held, parent = standing(column)
        kind = kind_of(column)
        if kind == "json" and not assigned(parent) and json_keyed(held, parent):
            issue(
                "A JSON column is compared, ordered, grouped, made distinct or read by MIN / MAX: "
                "Aurora DSQL has no comparison of json values, and the statement fails there. Use "
                "the text of the value you need instead, for example x ->> 'k', or change the "
                "column to jsonb in Schema Conversion to compare, order or group whole documents."
            )
        elif kind == "other":
            # A column changed to uuid or jsonb: Aurora DSQL has no MIN / MAX of either, and
            # MySQL's was of the text.
            single = isinstance(parent, exp.Distinct) and len(parent.expressions) == 1
            if isinstance(parent.parent if single else parent, (exp.Min, exp.Max)):
                held.replace(as_text(held.copy()))

    if unfollowed:
        issue(
            f"MySQL's {', '.join(dict.fromkeys(unfollowed))} (JSON_EXTRACT, -> or ->>) reads "
            "the whole document ('$'), a wildcard (* / **), last, a range (m to n), a negative "
            "index, a path computed at run time or more than three [0] steps, counted through "
            "the calls nested in its document (each one tests the value's type, which MySQL "
            "reads as an array of one when it is none) -- or several paths, whose values MySQL "
            "returns as an array: Aurora DSQL's JSON functions follow one fixed path of member "
            "names and array indexes, and the call is left as MySQL's (which Aurora DSQL "
            "refuses). Rewrite it."
        )

    def textual(node: exp.Expression) -> exp.Expression:
        """``node`` as MySQL makes it text where it wants a string (as_text) -- text, bytes
        and a value of a type that cannot be told stay as they are."""
        return as_text(node) if kind_of(node) in _TEXTED_KINDS else node

    def as_number(value: exp.Expression, to: str) -> exp.Expression:
        """A value of a choice MySQL makes a string, as the number MySQL reads from that
        string where a number is wanted (in double precision): a string literal its leading
        number ('' and 'n/a' are 0, '1.5x' 1.5), a text or a date its leading digits, a
        number itself (a quotient at the scale MySQL writes it, a FLOAT -- 6 digits -- noted)."""
        if isinstance(value, exp.Literal) and value.is_string:
            leading = re.match(r"\s*([+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?)", value.name)
            return exp.Literal.number(f"{decimal.Decimal(leading.group(1) if leading else 0):f}")
        kind = kind_of(value)
        if kind in ("text", "char"):
            return leading_number(value, to, fraction=True)
        if kind in _TEMPORAL_KINDS or kind in ("json", "other"):
            return leading_number(as_text(value), to, fraction=True)
        if kind == "boolean":
            value = _as_integer(value)
        elif kind in _EXACT_KINDS:
            value = shown(value)
        float_text(kind)
        return exp.Cast(this=value, to=exp.DataType.build(to))

    def widened(node: exp.Coalesce) -> None:
        """A COALESCE of exact numbers as MySQL shows it: each value at the widest scale
        (IFNULL(price, 0) is 0.00 -- MySQL's IF / CASE show the value taken as it is) --
        marked, so JSON writes each value as itself, as MySQL does."""
        scale = decimal_scale(node)
        if not scale or carries_quotient(node):
            return  # a quotient's is shown at its scale already

        def at_widest(value: exp.Expression) -> exp.Expression:
            if isinstance(value, exp.Null) or decimal_scale(value) == scale:
                return value
            rounded = exp.Round(this=value, decimals=exp.Literal.number(scale))
            rounded.meta[_SHOWN] = rounded.meta[_WIDENED] = True
            return rounded
        each_choice(node, at_widest)

    def compared_with_date(held: exp.Expression, parent: Optional[exp.Expression]) -> bool:
        """Whether a value is compared with a date (not a string): MySQL compares a string
        with a DATE, DATETIME or TIMESTAMP as a date -- with a TIME as a string."""
        others = compared_with(held, parent) or []
        return any(
            kind_of(o) in ("date", "datetime", "timestamp") and not (isinstance(o, exp.Literal) and o.is_string)
            for o in others if o is not None
        )

    def read_alike(literals: "list[exp.Expression]", values: "list[exp.Expression]") -> bool:
        """Whether PostgreSQL reads every string literal beside ``values`` as their type
        with the literal's own text, so that MySQL's string of each value is Aurora DSQL's
        text of it: a number literal beside numbers ('0' beside an INT, '2.50' beside a
        DECIMAL, an integer beside a FLOAT / DOUBLE), an ISO date beside DATEs, an ISO date
        and time beside DATETIMEs without fractional digits, each a real date (MySQL's
        '0000-00-00' is none to PostgreSQL). (A TINYINT(1)'s text differs, as do a
        TIMESTAMP's -- its zone -- a fraction's and a quotient's, shown at its scale.)"""
        kinds = {kind_of(value) for value in values}
        if not literals or not kinds or None in kinds:
            return False
        if kinds <= _NUMERIC_KINDS:
            if any(carries_quotient(value) for value in values):
                return False
            # A fraction beside a DECIMAL; beside a FLOAT / DOUBLE an integer of at most 15
            # digits (a double's text of a longer one has an exponent).
            fraction = r"(?:\.[0-9]+)?" if kinds <= _EXACT_KINDS and "decimal" in kinds else ""
            digits = r"[0-9]*" if kinds <= _EXACT_KINDS else r"[0-9]{0,14}"
            pattern = rf"-?(?:0|[1-9]{digits}){fraction}"
            return all(re.fullmatch(pattern, s.name) and not re.fullmatch(r"-0(?:\.0+)?", s.name) for s in literals)
        timed = kinds == {"datetime"} and not any(fraction_digits(value) for value in values)
        if kinds != {"date"} and not timed:
            return False
        pattern = r"[0-9]{4}-[0-9]{2}-[0-9]{2}" + (" [0-9]{2}:[0-9]{2}:[0-9]{2}" if timed else "")
        for literal in literals:
            try:
                (datetime.datetime if timed else datetime.date).fromisoformat(literal.name)
            except ValueError:
                return False
            if not re.fullmatch(pattern, literal.name):
                return False
        return True

    # Each query's ORDER BY expressions as written, read before the choices below are
    # rewritten (innermost first, an ORDER BY copy of a choice may be texted before the
    # select item it repeats): MySQL stores a view's ORDER BY 1 as the expression.
    ordered_as_written: dict = {}
    for query in nodes(exp.Select):
        order = query.args.get("order")
        if order is not None:
            ordered_as_written[id(query)] = (query, {o.this.unnest().sql() for o in order.expressions})

    def listed_unordered(held: exp.Expression, parent: Optional[exp.Expression]) -> bool:
        """Whether a value is an item of its query's select list -- what a derived table, a
        CTE, a view or an INSERT ... SELECT hands on -- that the query does not order by (nor
        a UNION branch, whose column PostgreSQL types by every branch), or a GROUP BY key of
        such an item: one decision per item, so the select list, the key and an ORDER BY
        copy of it are written alike (PostgreSQL matches them by expression)."""
        item = parent if isinstance(parent, (exp.Alias, exp.Group)) else held
        query = item.parent
        if not isinstance(query, exp.Select) or isinstance(query.parent, exp.SetOperation):
            return False
        written = held.unnest().sql()
        known = ordered_as_written.get(id(query))
        ordered_exprs = known[1] if known is not None and known[0] is query else set()
        if isinstance(parent, exp.Group):
            # A key takes the decision of the select item it repeats.
            for position, projection in enumerate(query.expressions):
                if projection.unalias().unnest().sql() == written:
                    return not ordered(query, position, projection, ordered_exprs, written)
            return written not in ordered_exprs
        position = next((i for i, p in enumerate(query.expressions) if p is item), None)
        if position is None:
            return False
        return not ordered(query, position, item, ordered_exprs, written)

    def ordered(query: exp.Select, position: int, item: exp.Expression, ordered_exprs: set, written: str) -> bool:
        """Whether ``query`` orders by its select item ``item`` at ``position``: by its
        position or its alias -- or, grouped or DISTINCT, by the expression it holds, which
        PostgreSQL then matches to the item (elsewhere an ORDER BY copy is MySQL's string
        on its own, and the item stays the number readers compute with)."""
        alias = item.alias.lower() if isinstance(item, exp.Alias) else ""
        order = query.args.get("order")
        matched = query.args.get("group") is not None or bool(query.args.get("distinct"))
        return (matched and written in ordered_exprs) or any(
            _integer_literal(o.this) == position + 1 or (
                isinstance(o.this, exp.Column) and not o.this.table and alias and o.this.name.lower() == alias
            )
            for o in (order.expressions if order is not None else ())
        )

    # A choice MySQL makes a STRING -- a COALESCE / CASE / IF of a date or a time beside a
    # string (a literal or a text column), of a number beside a string or a date, of a JSON
    # value beside either -- which PostgreSQL types by its other values (IFNULL(d, '') fails
    # there: '' read as a date). Beside strings PostgreSQL reads as its own values with their
    # text (read_alike: IFNULL(end_date, '9999-12-31'), IFNULL(qty, '0')) a date stays a date
    # and a number a number where the choice is shown -- what reads a derived table's, a
    # CTE's, a view's or an INSERT ... SELECT's output then computes with it as MySQL
    # computes with the string. Otherwise it is written as MySQL reads that string where it
    # stands: read as a date (a date function, date arithmetic, compared with a date) it
    # stays one when its strings are dates or times of its sort -- a DATE beside one with a
    # time a timestamp, which keeps it; a string with no digit, which MySQL reads as no date,
    # NULL in a date function and the zero date, below every date, compared ('-infinity');
    # read as a number (arithmetic, SUM / AVG, a numeric function, compared with a number)
    # it is the double MySQL reads from it (as_number). Anywhere else -- shown, made text,
    # in JSON, ordered, compared with text -- it is text: each value as MySQL's text of it,
    # a literal as written. A TIME beside a date is MySQL's DATETIME (the time on the current
    # date), and a COALESCE of exact numbers is shown at its widest scale. GREATEST / LEAST
    # compare a date and a string as dates in MySQL, a number and a string as strings
    # (GREATEST(10, '5') is '5') -- left as PostgreSQL's numbers beside a number string below
    # 2, whose string order is the numbers' (the clamp GREATEST(x, '0')).
    def chosen_as_mysql(node: exp.Expression) -> None:
        values = [v for v in choices(node) if v is not None and not isinstance(v, exp.Null)]
        literals = [v for v in values if isinstance(v, exp.Literal) and v.is_string]
        kinds = {kind_of(v) for v in values if not (isinstance(v, exp.Literal) and v.is_string)}
        dated, numbers = kinds & _TEMPORAL_KINDS, kinds & (_NUMERIC_KINDS | {"boolean"})
        strings = bool(literals or kinds & {"text", "char"})
        alike = read_alike(literals, [v for v in values if not (isinstance(v, exp.Literal) and v.is_string)])
        if isinstance(node, (exp.Greatest, exp.Least)):
            # Compared as strings, a number and a number string below 2 ('0', '1', '0.5') order
            # as the numbers do (checked on 8.4): PostgreSQL's numbers are MySQL's choice there.
            clamped = alike and all(re.fullmatch(r"[01](?:\.[0-9]+)?", s.name) for s in literals)
            if numbers and strings and not dated and not clamped:
                each_choice(node, textual)
            return
        if "time" in dated and len(dated) > 1 and not (strings or numbers):
            each_choice(node, lambda value: exp.Cast(
                this=as_temporal(value), to=exp.DataType.build("TIMESTAMP")
            ) if kind_of(value) == "time" else value)
            return
        if isinstance(node, exp.Coalesce) and kinds and kinds <= _EXACT_KINDS and not literals:
            widened(node)
            return
        json = bool(kinds & {"json", "other"})
        if not (
            (strings and (dated or numbers or json)) or (numbers and (dated or json)) or kinds >= {"json", "other"}
        ):
            return
        held, parent = standing(node)
        column = kind_of(parent.this) if assigned(parent) else _mysql_kind(stores.get(id(node), (None, None))[1])
        if column in ("time", "json", "other") and kinds == {column}:
            return  # SET doc = IFNULL(doc, '{}'): stored in a column of that type, which reads the string
        if dated and alike and text_context(node) not in ("number", "remainder"):
            return  # a date beside dates of its sort: its text is MySQL's string, and a date wherever MySQL reads one
        if dated and not (numbers or json) and (read_as_date(held, parent) or compared_with_date(held, parent)):
            dates = [literal for literal in literals if re.search(r"\d", literal.name)]
            if not kinds & {"text", "char"} and (
                (dated <= {"date", "datetime", "timestamp"} and all(_is_datetime_literal(s) for s in dates))
                or (dated == {"time"} and all(_is_time_literal(s) for s in dates))
            ):
                timed = {
                    kind_of(v) != "date" for v in values if not (isinstance(v, exp.Literal) and v.is_string)
                } | {not _is_date_literal(s) for s in dates}
                if len(timed) > 1 and interval_of(parent) is not None:
                    issue(
                        "A COALESCE / IFNULL / CASE / IF of a date and a date string with a time "
                        "(or of a DATETIME and a date string without one) goes into date "
                        "arithmetic: MySQL makes the choice a string and the arithmetic a string "
                        "whose form follows each row's value ('2024-03-06' for a date row, "
                        "'2024-06-02 10:00:00' for the string with a time); Aurora DSQL computes "
                        "a timestamp, every row with a time ('2024-03-06 00:00:00'). Cast or "
                        "format the result where its text matters."
                    )
                stamped = dated == {"date"} and not all(_is_date_literal(s) for s in dates)
                # A string with no digit is MySQL's zero date compared with a date -- below
                # every date ('' < NOW() holds) -- and no date (NULL) in a date function.
                zero = exp.Cast(this=exp.Literal.string("-infinity"), to=exp.DataType.build(
                    "DATE" if dated == {"date"} and not stamped else "TIMESTAMP"
                )) if dated != {"time"} and compared_with_date(held, parent) else exp.Null()

                def as_date(value: exp.Expression) -> exp.Expression:
                    if any(value is s for s in literals):
                        return value if any(value is s for s in dates) else zero.copy()
                    if stamped and kind_of(value) == "date":
                        return exp.Cast(this=value, to=exp.DataType.build("TIMESTAMP"))
                    return value

                each_choice(node, as_date)
                return
        context = text_context(node)
        if numbers and context in ("number", "remainder"):
            to = "NUMERIC" if context == "remainder" else "DOUBLE PRECISION"
            each_choice(node, lambda value: as_number(value, to))
            return
        if alike and listed_unordered(held, parent):
            return  # shown, as PostgreSQL's numbers: MySQL's text, and numbers to what reads them
        each_choice(node, textual)

    for node in nodes(exp.Coalesce, exp.Case, exp.If, exp.Greatest, exp.Least, innermost=True):
        chosen_as_mysql(node)
        known_kinds[id(node)] = (node, kind_of(node))  # read again by the choice it nests in
    known_kinds.clear()

    def compared_as_date(held: exp.Expression, parent: Optional[exp.Expression]) -> bool:
        """:func:`compared_with_date`, and also a simple CASE's WHEN value (compared with the
        CASE operand) and an argument of NULLIF, GREATEST or LEAST beside a date."""
        if compared_with_date(held, parent):
            return True
        case = parent.parent if isinstance(parent, exp.If) else None
        if isinstance(case, exp.Case) and parent.this is held and any(
            parent is branch for branch in case.args.get("ifs") or ()
        ):
            others = [case.this]  # None for a searched CASE
        elif isinstance(parent, exp.Nullif):
            others = [parent.expression if parent.this is held else parent.this]
        elif isinstance(parent, (exp.Greatest, exp.Least)):
            others = [o for o in (parent.this, *parent.expressions) if o is not held]
        else:
            return False
        return any(
            kind_of(o) in ("date", "datetime", "timestamp") and not (isinstance(o, exp.Literal) and o.is_string)
            for o in others if o is not None
        )

    def stored_date_note(literal: exp.Expression) -> None:
        value, code = (f"'{literal.name}'", "22008") if literal.is_string else ("0, the zero date,", "42804")
        issue(
            f"The statement stores {value} in a date column. MySQL can store a zero date, a zero month or "
            f"day, or a day the month does not have. Aurora DSQL refuses it ({code}). Store what Full Load "
            "wrote for such a date: NULL, the column's DEFAULT or 1970-01-01 (see Limitations, zero and "
            "invalid MySQL dates)."
        )

    # A date MySQL stores and Aurora DSQL has no value for -- the zero date, a zero month or
    # day, a day the month does not have -- compared with a date (the soft-delete idiom
    # deleted_at = '0000-00-00 00:00:00', G156; NULLIF(d, '0000-00-00'), a simple CASE's WHEN
    # value, GREATEST / LEAST, a DATE '...' or TIMESTAMP '...' literal, the number 0, G180):
    # Aurora DSQL refuses the literal (22008) -- or a date compared with a number (42883) --
    # and the rows it meant hold what Full Load wrote for such a date.
    for literal in nodes(exp.Literal):
        if not literal.is_string:
            # MySQL reads the number 0 compared with a date as the zero date.
            held, parent = standing(literal)
            if not re.fullmatch(r"0+", literal.name) or not compared_as_date(held, parent):
                continue
            if assigned(parent):
                stored_date_note(literal)
            else:
                issue(
                    "A date is compared with 0, MySQL's number for the zero date: Aurora DSQL "
                    "compares no date with a number (SQLSTATE 42883), and the rows it meant hold "
                    "what Full Load wrote for a zero date -- NULL, the column's DEFAULT or "
                    "1970-01-01 (see Limitations, zero and invalid MySQL dates). Compare with IS "
                    "NULL or that value instead."
                )
            continue
        if dateless_kind(literal.name) is None:
            continue
        held, parent = standing(literal)
        # DATE '...' / TIMESTAMP '...' (or a CAST to one): Aurora DSQL rejects the cast itself.
        typed = isinstance(parent, (exp.Cast, exp.TryCast)) and _pg_type_kind(
            parent.args.get("to")
        ) in ("date", "datetime", "timestamp")
        if typed:
            held, parent = standing(parent)
        if assigned(parent) and compared_as_date(held, parent):
            stored_date_note(literal)
        elif compared_as_date(held, parent):
            issue(
                f"A date is compared with '{literal.name}', a date MySQL stores and Aurora DSQL "
                "has no value for (a zero date, a zero month or day, or a day the month does not "
                "have): Aurora DSQL rejects that literal (SQLSTATE 22008), and the rows it meant "
                "hold what Full Load wrote for such a date -- NULL, the column's DEFAULT or "
                "1970-01-01 (see Limitations, zero and invalid MySQL dates). Compare with IS NULL "
                "or that value instead."
            )
        elif typed:
            issue(
                f"'{literal.name}' is read as a date, one MySQL stores and Aurora DSQL has no "
                "value for (a zero date, a zero month or day, or a day the month does not have): "
                "Aurora DSQL rejects it (SQLSTATE 22008), and the rows such a date meant hold "
                "what Full Load wrote for it -- NULL, the column's DEFAULT or 1970-01-01 (see "
                "Limitations, zero and invalid MySQL dates). Write NULL or that value instead."
            )

    for items, types in inserted() if exp.Literal in present else ():
        for item, declared in zip(items, types):
            bare = item.unnest()
            if isinstance(bare, exp.Literal) and _mysql_kind(declared) in ("date", "datetime", "timestamp") and (
                dateless_kind(bare.name) if bare.is_string else re.fullmatch(r"0+", bare.name)
            ):
                stored_date_note(bare)

    # A UNION column whose branches mix numbers, dates or booleans with strings is MySQL's
    # string, which PostgreSQL types by its branches (integer beside varchar refused, 'N/A'
    # read as a date): each branch's value is MySQL's text of it -- unless every string
    # branch is a literal PostgreSQL reads as the others' type with its own text ('5' beside
    # integers, '2024-01-01' beside DATEs: read_alike), where the column is PostgreSQL's,
    # which what reads it computes with as MySQL computes with the string. (A recursive
    # CTE's column is its first SELECT's type, below.)
    for union in nodes(exp.SetOperation):
        if isinstance(union.parent, exp.SetOperation) or (
            isinstance(union.parent, exp.CTE) and isinstance(union.parent.parent, exp.With)
            and union.parent.parent.args.get("recursive")
        ):
            continue
        branches = _output_queries(union)
        if any(
            isinstance(p.unalias(), exp.Star) or isinstance(p.unalias().this, exp.Star)
            for branch in branches for p in branch.expressions
        ):
            continue  # its columns cannot be lined up
        for position in range(min((len(b.expressions) for b in branches), default=0)):
            kinds = {kind_of(b.expressions[position].unalias()) for b in branches}
            if not (kinds & {"text", "char"} and kinds & (_NUMERIC_KINDS | _TEMPORAL_KINDS | {"boolean", "other"})):
                continue
            values = [b.expressions[position].unalias() for b in branches]
            values = [value for value in values if not isinstance(value.unnest(), exp.Null)]
            literals = [value for value in values if isinstance(value, exp.Literal) and value.is_string]
            if read_alike(literals, [value for value in values if not any(value is s for s in literals)]):
                continue
            for branch in branches:
                projection = branch.expressions[position]
                if kind_of(projection.unalias()) not in _TEXTED_KINDS:
                    continue
                if isinstance(projection, exp.Alias):
                    projection.set("this", as_text(projection.this, kept=True))
                    continue
                outputs = list(branch.expressions)
                texted = as_text(projection, kept=True)
                # Named as it was: CAST(t.d AS TEXT) is "d", a TO_CHAR "to_char".
                if isinstance(projection, exp.Column):
                    texted = exp.Alias(this=texted, alias=projection.this.copy())
                outputs[position] = texted
                branch.set("expressions", outputs)

    # A SELECT DISTINCT's ORDER BY must be an expression of its select list (PostgreSQL
    # refuses it otherwise): a BINARY key is written as the select list writes it -- as the
    # list's BINARY x, or as the x the list holds (reported where x's bytes order otherwise).
    listed_binary: set = set()
    for query in nodes(exp.Select) if exp.Distinct in present else ():
        order = query.args.get("order")
        if not query.args.get("distinct") or order is None:
            continue
        listed = [projection.unalias() for projection in query.expressions]
        for ordered in order.expressions:
            key = ordered.this
            while isinstance(key, exp.Paren):
                key = key.this
            if isinstance(key, exp.Cast) and key in listed:
                listed_binary.add(id(key))

    def ordered_by_bytes(
        node: exp.Expression, operand: exp.Expression, kind: Optional[str], ordered: exp.Ordered
    ) -> None:
        """MySQL's ORDER BY BINARY x: by the bytes of x's text. A text, a date, bytes order as
        themselves on Aurora DSQL (C collation); a number's digits do not (12 before 3) --
        ordered by CONVERT_TO(CAST(x AS TEXT), 'UTF8'), an output name by the expression it
        names (PostgreSQL reads a name there only bare). In a statement MySQL reads a name
        inside BINARY as a column of the query's FROM first -- one the resolver types -- and
        as an output name only when no column has it: a column an output name shadows is
        ordered by the expression, which PostgreSQL reads as the column too (a view stores
        such a column qualified). A UNION's, or a SELECT DISTINCT's that selects x, can be
        ordered only by what it selects: there x itself, reported."""
        owner = ordered.parent.parent if isinstance(ordered.parent, exp.Order) else None
        named = operand.name.lower() if isinstance(operand, exp.Column) and not operand.table else None
        aliased = next((
            p.this for p in (owner.expressions if isinstance(owner, exp.Select) and named else ())
            if isinstance(p, exp.Alias) and p.alias.lower() == named
        ), None)
        shadowed = aliased is not None and kind is not None and not view and not (
            isinstance(aliased, exp.Column) and aliased.name.lower() == named  # s AS s: the column itself
        )
        if shadowed:
            aliased = None
        if isinstance(owner, exp.SetOperation):
            branches = _output_queries(owner)
            names = [p.alias_or_name.lower() for p in branches[0].expressions] if branches else []
            position = names.index(named) if named in names else None
            kinds = {
                kind_of(b.expressions[position].unalias()) if position < len(b.expressions) else None
                for b in branches
            } if position is not None else {None}
        else:
            kinds = {kind_of(aliased) if aliased is not None else kind}
        if kinds <= _BYTE_ORDERED_KINDS and not shadowed:
            node.replace(operand)
            return
        if isinstance(owner, exp.SetOperation) or (isinstance(owner, exp.Select) and owner.args.get("distinct")):
            issue(
                "ORDER BY BINARY x of a UNION, or of a SELECT DISTINCT that selects x, orders by the "
                "bytes of x's text in MySQL -- a number's digits, 12 before 3 -- and Aurora DSQL "
                "orders such a query only by what it selects: it is written ORDER BY x, in x's own "
                "order. For the text's order, select the key as text (CONVERT_TO(CAST(x AS TEXT), "
                "'UTF8') AS k) and order by k, or order an outer query: SELECT * FROM (...) d ORDER "
                "BY CONVERT_TO(CAST(d.x AS TEXT), 'UTF8')."
            )
            node.replace(operand)
            return
        if aliased is not None:
            aliased_keys.append((node, aliased))  # copied once this pass has written the casts in it
            return
        text = exp.Cast(this=operand, to=exp.DataType.build("TEXT")) if kind is None else as_text(operand)
        node.replace(pg_call("CONVERT_TO", text, exp.Literal.string("UTF8")))

    aliased_keys: list = []
    # Casts to text, with a length, from bytes; casts to bytes.
    for node in nodes(exp.Cast, innermost=True):
        to = node.args.get("to")
        if not isinstance(to, exp.DataType) or node.meta.get(_PG_WRITTEN):
            continue
        charset = _cast_charset(to)
        binary = charset == "binary"
        operand = node.this
        if binary:
            length = [e for e in to.expressions]
            if length:
                issue(
                    "CAST(x AS BINARY(n)) pads the bytes with 0x00 to n (or cuts them to n) in "
                    "MySQL; the conversion writes the bytes without that length: fix the "
                    "length if it matters."
                )
            held = node.parent if isinstance(node.parent, exp.Paren) else node
            parent = held.parent
            kind = kind_of(operand)
            if isinstance(parent, _COMPARISONS):
                if isinstance(parent, exp.In):
                    expressions = parent.expressions
                    other = expressions[0] if expressions and parent.this is held else parent.this
                else:
                    other = parent.expression if parent.this is held else parent.this
                other_kind = kind_of(other)
                if other_kind != "binary":
                    # MySQL's BINARY x compared: x's text, byte-wise -- which every comparison
                    # on Aurora DSQL already is (C collation): a text as itself, a number, a
                    # date or a boolean as MySQL's text of it ('010' is not 10); beside a
                    # number, as numbers, as MySQL compares a string with one. A value of a
                    # type that cannot be told is compared as itself -- right for text, a
                    # date, a boolean, beside a number, and its index serves the comparison
                    # (x || '' would refuse x = number and read a boolean as 'true'). A
                    # BINARY(n)'s length, noted, is lost either way.
                    if kind in (None, "text", "char", "binary") or other_kind in _NUMERIC_KINDS:
                        node.replace(operand)
                    else:
                        node.replace(as_text(operand))
                    continue
            grouped = isinstance(parent, exp.Group) or (
                isinstance(parent, exp.Window) and any(key is held for key in parent.args.get("partition_by") or ())
            ) or (isinstance(parent, exp.Distinct) and isinstance(parent.parent, exp.AggFunc))
            if grouped:
                # Grouped by its bytes, as Aurora DSQL groups the value itself (C collation): a
                # value groups as its text does -- a json, which has no equality there, by it.
                node.replace(operand if kind != "json" else pg_call(
                    "CONVERT_TO", as_text(operand), exp.Literal.string("UTF8")
                ))
                continue
            if isinstance(parent, exp.Ordered) and id(node) not in listed_binary:
                ordered_by_bytes(node, operand, kind, parent)
                continue
            if kind == "binary":
                node.replace(operand)
            elif kind is None and isinstance(operand, exp.Column):
                # A column of unknown type: no form gives MySQL's bytes for every type.
                issue(
                    "BINARY x / CAST(x AS BINARY) reads a column whose type cannot be told here "
                    "-- one of another view, of a derived table or CTE that computes it, or (in "
                    "the Query Converter) of a table Step 1 has not read: it is written "
                    "CAST(x AS BYTEA), right for a binary column. For a text column write "
                    "CONVERT_TO(x, 'UTF8'), for a number or a date CONVERT_TO(CAST(x AS TEXT), "
                    "'UTF8')."
                )
                node.replace(exp.Cast(this=operand, to=exp.DataType.build("BYTEA")))
            else:
                node.replace(pg_call("CONVERT_TO", as_text(operand), exp.Literal.string("UTF8")))
            continue
        if to.this in (exp.DataType.Type.CHARACTER_SET, exp.DataType.Type.CHAR):
            length = [e.copy() for e in to.expressions]
            target = exp.DataType.build("TEXT") if not length else exp.DataType(
                this=exp.DataType.Type.VARCHAR, expressions=length
            )
            kind = kind_of(operand)
            if kind == "binary":
                # The bytes, read in the cast's character set (MySQL reinterprets them):
                # bytea's own text is its hex escape.
                encoding = _PG_ENCODINGS.get(charset or "utf8mb4")
                if encoding is None:
                    issue(
                        f"CONVERT(... USING {charset}) decodes bytes in a character set Aurora "
                        "DSQL has no encoding for here: rewrite it."
                    )
                    encoding = "UTF8"
                issue(
                    "CONVERT(bytes USING charset) / CAST(bytes AS CHAR) returns NULL in MySQL "
                    "for bytes that are not valid in the charset; Aurora DSQL's CONVERT_FROM "
                    "raises an error instead (a NUL byte included), failing every query that "
                    "reads such a value."
                )
                node.set("this", pg_call("CONVERT_FROM", operand, exp.Literal.string(encoding)))
            elif kind == "boolean":
                node.set("this", exp.Cast(this=operand, to=exp.DataType.build("INT")))
            elif kind in _EXACT_KINDS:
                node.set("this", shown(operand))
            float_text(kind)
            bytes_text(operand)
            node.set("to", target)
        elif to.this == exp.DataType.Type.YEAR:
            # MySQL's CAST(x AS YEAR): Aurora DSQL has no YEAR type (42704), so the year is a
            # number, as Schema Conversion writes a YEAR column (smallint).
            if kind_of(operand) in ("date", "datetime", "timestamp"):
                node.set("this", exp.Extract(this=exp.var("YEAR"), expression=operand.copy()))
            else:
                issue(
                    "CAST(x AS YEAR) is written CAST(x AS SMALLINT), the year as a number: Aurora "
                    "DSQL has no YEAR type. MySQL reads a 1- or 2-digit year as 2001-2069 / "
                    "1970-1999 and gives NULL outside 1901-2155, which SMALLINT does not; for a "
                    "date or datetime x, write EXTRACT(YEAR FROM x)."
                )
            node.set("to", exp.DataType.build("SMALLINT"))
        elif to.this == exp.DataType.Type.UBIGINT:
            node.set("to", exp.DataType.build("NUMERIC(20)"))
            kind = kind_of(operand)
            if kind is None and operand.find(exp.Div) is not None:
                kind = "decimal"  # over a quotient of operands not typed: exact in MySQL, as like as not
            if text_value(operand):
                kind = "text"
            if member(operand):
                text_as_number(operand)
            elif kind in _NUMERIC_KINDS or kind in ("text", "char"):
                # MySQL rounds first -- a FLOAT / DOUBLE half to even (rint, as PostgreSQL's
                # round(double precision)), a decimal half away from zero; a string is its
                # leading integer ('1.5' is 1) -- and wraps a negative result modulo 2^64:
                # CAST(1 - 2 AS UNSIGNED) is 18446744073709551615, CAST(-0.4 AS UNSIGNED) 0,
                # CAST('-2' AS UNSIGNED) 18446744073709551614. In numeric, which holds 2^64
                # exactly.
                if kind == "integer":
                    rounded = operand
                elif kind in ("text", "char"):
                    rounded = leading_number(operand, "NUMERIC")
                elif kind in _FLOAT_KINDS:
                    rounded = exp.Cast(
                        this=exp.Round(this=exp.Cast(this=operand, to=exp.DataType.build("DOUBLE PRECISION"))),
                        to=exp.DataType.build("NUMERIC"),
                    )
                else:
                    rounded = exp.Round(this=exp.Cast(this=operand, to=exp.DataType.build("NUMERIC")))
                node.set("this", exp.Case(
                    ifs=[exp.If(
                        this=exp.LT(this=rounded.copy(), expression=exp.Literal.number(0)),
                        true=exp.Add(
                            this=rounded.copy(),
                            expression=exp.Literal.number("18446744073709551616"),
                        ),
                    )],
                    default=rounded,
                ))
        elif id(node) in number_casts:
            # CAST(x AS SIGNED) of a text is its leading integer in MySQL ('1.5' is 1, '' 0),
            # AS DECIMAL / DOUBLE / FLOAT its leading number: PostgreSQL's cast fails there.
            whole, text = _pg_type_kind(to) == "integer", operand.unnest()
            if member(operand):
                text_as_number(operand)
            elif isinstance(text, exp.Literal) and re.fullmatch(
                r"\s*[+-]?\d+\s*" if whole else r"\s*[+-]?\d+(?:\.\d+)?\s*", text.name
            ) or isinstance(text, exp.Anonymous) and text.name == "TO_CHAR" and re.fullmatch(
                '(?:YYYY|YY|MM|DDD|DD|HH24|MI|SS|"")+', text.expressions[-1].name
            ):
                pass  # a number as it stands; a DATE_FORMAT's digits
            elif text_value(operand) or isinstance(text, exp.Literal) and text.is_string:
                number = "BIGINT" if whole else "NUMERIC" if _pg_type_kind(to) == "decimal" else "DOUBLE PRECISION"
                node.set("this", leading_number(operand, number, fraction=not whole))
    for key, aliased in aliased_keys:
        named = aliased.copy() if isinstance(aliased, (exp.Paren, exp.Column, exp.Literal)) else exp.Paren(
            this=aliased.copy()
        )
        key.replace(pg_call(
            "CONVERT_TO", exp.Cast(this=named, to=exp.DataType.build("TEXT")), exp.Literal.string("UTF8")
        ))

    def declared_type(value: exp.Expression) -> Optional[exp.DataType]:
        """The type a recursive CTE's first SELECT gives a column, when it has a modifier
        (VARCHAR(n), NUMERIC(p,s), NUMERIC(20), TIMESTAMP(n), TIME(n)): a cast's, or a
        column's as Schema Conversion writes its table's."""
        if isinstance(value, (exp.Cast, exp.TryCast)):
            to = value.args.get("to")
            return to if isinstance(to, exp.DataType) and to.expressions else None
        mysql = column_type(value) if isinstance(value, exp.Column) and column_type is not None else None
        # The schema converter's type map, imported here: the converter imports this module.
        from dsql_migrator.core.converter import map_mysql_type

        try:
            target = map_mysql_type(mysql)[0] if mysql else ""
        except ValueError:
            return None
        return exp.DataType.build(target, dialect=_POSTGRES) if "(" in target else None

    # MySQL types a recursive CTE's columns by its non-recursive SELECTs -- CAST(x AS
    # CHAR(n)) there is its way to make a column wide enough -- and converts each recursive
    # row's values to those types; PostgreSQL types a column by both terms and refuses a
    # VARCHAR(n), a NUMERIC(p,s), a TIMESTAMP(n) ... beside the recursive term's plain type:
    # there each recursive SELECT's value is cast to the first SELECT's type (a value too
    # long is cut to n, where strict MySQL refuses it). An integer beside a recursive
    # fraction, which MySQL rounds into the integer, is reported.
    for with_ in nodes(exp.With):
        for cte in with_.expressions:
            anchors, recursive = _recursive_branches(cte)
            if not anchors or not recursive:
                continue
            for position in range(min(len(branch.expressions) for branch in (*anchors, *recursive))):
                values = [branch.expressions[position].unalias() for branch in anchors]
                declared = [declared_type(value) for value in values]
                kinds = {kind_of(value) for value in values}
                if kinds == {"integer"} and any(
                    kind_of(branch.expressions[position].unalias()) in ("decimal", "float4", "float8")
                    for branch in recursive
                ):
                    issue(
                        "A recursive CTE's column is an integer in its first SELECT and a fraction "
                        "in its recursive one (n + 0.5): MySQL types the column by the first SELECT "
                        "and rounds each recursive value into it, and Aurora DSQL refuses the "
                        "mismatch -- the statement fails there. Cast the recursive value "
                        "(CAST(... AS SIGNED)) to keep MySQL's rows, or the first SELECT's to a "
                        "DECIMAL to keep the fractions."
                    )
                    continue
                if declared[0] is None or any(d is None or d != declared[0] for d in declared):
                    continue
                for branch in recursive:
                    projection = branch.expressions[position]
                    value = projection.unalias()
                    if isinstance(value, exp.Cast) and value.args.get("to") == declared[0]:
                        continue
                    if isinstance(projection, exp.Alias):
                        projection.set("this", exp.Cast(this=value, to=declared[0].copy()))
                    else:
                        outputs = list(branch.expressions)
                        outputs[position] = exp.Cast(this=projection, to=declared[0].copy())
                        branch.set("expressions", outputs)
    def decoded(value: exp.Expression, joins: str) -> exp.Expression:
        """Bytes as the text they hold, reported: as text Aurora DSQL writes their hex."""
        issue(_decoded_note(joins))
        return pg_call("CONVERT_FROM", value, exp.Literal.string("UTF8"))

    def concatenated(value: exp.Expression) -> exp.Expression:
        """A GROUP_CONCAT value as text: a TINYINT(1) or a comparison as MySQL's digit
        (as_text) -- Aurora DSQL's text of a boolean is 'true' -- bytes decoded, else as
        written. Of several values (GROUP_CONCAT(a, b)), each."""
        if isinstance(value, exp.Concat):
            value.set("expressions", [concatenated(part) for part in value.expressions])
            return value
        if bytes_value(value):
            return decoded(value, _GROUPED_BYTES)
        return as_text(value) if kind_of(value) == "boolean" else _texted(shown(value))

    for node in nodes(exp.GroupConcat):
        separator = node.args.get("separator") or exp.Literal.string(",")
        holder, key, value = node, "this", node.this
        ordered = isinstance(value, exp.Order)
        if ordered:
            holder, key, value = value, "this", value.this
        if isinstance(value, exp.Distinct) and ordered:
            # A DISTINCT aggregate's ORDER BY must be its argument: as an array, sorted
            # by the value itself and without NULLs, it is the same list for any type (a
            # CHAR(n) column without its padding, as MySQL reads it; a TINYINT(1) as its
            # integer, which orders as the boolean does).
            orders = [o.this for o in holder.expressions]
            if len(value.expressions) == 1 and len(orders) == 1 and orders[0] == value.expressions[0]:
                first = value.expressions[0]  # typed while still in the tree
                if bytes_value(first):  # sorted as text, UTF-8 orders as its bytes do
                    item = decoded(first.copy(), _GROUPED_BYTES)
                else:
                    item = _as_integer(first.copy()) if kind_of(first) == "boolean" else unpadded(first).copy()
                ordered_by = holder.expressions[0].copy()
                ordered_by.set("this", item.copy())
                aggregated = exp.ArrayAgg(
                    this=exp.Order(this=exp.Distinct(expressions=[item.copy()]), expressions=[ordered_by])
                )
                node.replace(written(exp.func(
                    "ARRAY_TO_STRING",
                    exp.Filter(this=aggregated, expression=exp.Where(
                        this=exp.Not(this=exp.Is(this=item.copy(), expression=exp.Null()))
                    )),
                    separator.copy(),
                )))
            else:
                issue(
                    "GROUP_CONCAT(DISTINCT x ORDER BY y) orders the distinct values by "
                    "another expression, which a PostgreSQL DISTINCT aggregate cannot do (its "
                    "ORDER BY must be its argument): rewrite it -- for example STRING_AGG over "
                    "a DISTINCT subquery ordered by MIN(y)."
                )
        elif isinstance(value, exp.Distinct):
            value.set("expressions", [concatenated(e) for e in value.expressions])
        elif value is not None:
            holder.set(key, concatenated(value))
    # MySQL makes a number, a date ... text where it wants a string (textual): PostgreSQL
    # has no integer || integer, lpad(integer, ...), btrim(integer), md5(integer) or
    # integer LIKE / ~, and writes a boolean, a comparison, a DATETIME(6) or a TIMESTAMP as
    # text of its own. A column whose type cannot be told (another view's, or a Query
    # Converter statement's before Step 1) is as often a date or a number as text there:
    # inside a string function, where it gets no index use anyway, it is x || ''
    # (untyped_text: text for every type, bytes kept bytes -- LEFT(created_at, 7) is the
    # month); under LIKE / REGEXP CAST(x AS TEXT), which a text column's index still serves
    # for LIKE 'prefix%'; under UPPER / LOWER it stays as written. Bytes beside text in a
    # CONCAT are decoded: as text Aurora DSQL writes their hex.
    def untyped_text(node: exp.Expression) -> exp.Expression:
        """A bare column whose type cannot be told, padded or joined only with values like it:
        x || '', text for every type (bytes kept bytes) -- LPAD(id, 6, '0'), CONCAT(a, b)
        are as often over numbers as over text (a boolean's text, PostgreSQL's 'true', is
        what x || text gave already)."""
        return _any_text(node) if isinstance(node, exp.Column) and kind_of(node) is None else node

    def joined(parts: "list[exp.Expression]") -> "list[exp.Expression]":
        parts = [textual(part) for part in parts]
        if not any(kind_of(part) in ("text", "char") for part in parts):
            parts = [untyped_text(part) for part in parts]
        if any(map(bytes_value, parts)) and not all(map(bytes_value, parts)):
            parts = [decoded(part, _JOINED_BYTES) if bytes_value(part) else part for part in parts]
        return parts

    for node in nodes(exp.ConcatWs):
        node.set("coalesce", True)  # MySQL's CONCAT_WS skips a NULL argument, as PG's does
        node.set("expressions", joined(node.expressions))
    for node in nodes(exp.Concat):
        node.set("expressions", joined(node.expressions))

    def text_only(node: exp.Expression) -> "list[Optional[exp.Expression]]":
        """The arguments of a :data:`_NO_BYTES_CALLS` call that must be text."""
        if isinstance(node, exp.Anonymous):
            return node.expressions[:2] if node.name.upper() == "REGEXP_SUBSTR" else []
        if isinstance(node, exp.Trim) and node.args.get("expression") is not None:
            return []
        return [node.args.get(key) for key in ("this", "expression", "replacement")]

    bytes_calls = [
        _shown_value(node) for node in nodes(*_NO_BYTES_CALLS) if any(map(bytes_value, text_only(node)))
    ]
    if bytes_calls:
        issue(_bytes_call_note(list(dict.fromkeys(bytes_calls))))
    for node in nodes(
        exp.Pad, exp.Left, exp.Right, exp.Substring, exp.Replace, exp.Upper, exp.Lower, exp.Like, exp.Trim,
        exp.Reverse, exp.Repeat, exp.MD5, exp.Ascii, exp.StrPosition, exp.RegexpLike,
    ):
        keys = {exp.Pad: ("this", "fill_pattern"), exp.Replace: ("this", "expression", "replacement"),
                exp.Like: ("this", "expression"), exp.Trim: ("this", "expression"),
                exp.StrPosition: ("this", "substr"), exp.RegexpLike: ("this", "expression")}.get(type(node), ("this",))
        for key in keys:
            if node.args.get(key) is not None:
                value = textual(node.args[key])
                if key == "this" and isinstance(node, (exp.Like, exp.RegexpLike)):
                    if isinstance(value, exp.Column) and kind_of(value) is None:
                        value = exp.Cast(this=value, to=exp.DataType.build("TEXT"))
                elif key == "this" and not isinstance(node, (exp.Upper, exp.Lower)):
                    value = untyped_text(value)
                node.set(key, value)
    # GREATEST / LEAST are NULL when an argument is NULL in MySQL; Aurora DSQL's skip a NULL
    # argument. One NULL test per nest, at its outermost call, over the nest's leaves --
    # through every node NULL exactly when an operand is (_null_strict: arithmetic, ABS,
    # ROUND, a cast, CONCAT ...), a division also when its divisor is 0 -- so the test grows
    # with the nest, never doubles; a literal that is not NULL never is, nor a COALESCE that
    # ends in one. A nest behind another node (IFNULL, IF, CASE, a function) is its own,
    # and the outer test copies it: past _NEST_COPY_LIMIT such levels, each doubling the
    # one inside it, the outer calls are left as Aurora DSQL's -- and reported.
    def operands(node: exp.Expression) -> "list[exp.Expression]":
        """The values a NULL-strict node (or a GREATEST / LEAST) reads."""
        if isinstance(node, (exp.Greatest, exp.Least, exp.Concat)):
            found = [node.this, *node.expressions]
        elif isinstance(node, (exp.Round, exp.Trunc)):
            found = [node.this, node.args.get("decimals")]
        elif isinstance(node, exp.Binary) and not isinstance(node, exp.Nullif):
            found = [node.this, node.expression]
        else:
            found = [node.this]  # NULLIF(x, literal): NULL when x is, or equals it (below)
        return [operand for operand in found if isinstance(operand, exp.Expression)]

    def null_when(node: exp.Expression) -> Optional[exp.Expression]:
        """What else makes a NULL-strict node NULL: a 0 divisor (x / 0 is NULL in MySQL, and
        the division is written x / NULLIF(y, 0)), NULLIF(x, v)'s x = v."""
        if isinstance(node, exp.Nullif):
            return exp.EQ(this=node.this.copy(), expression=node.expression.copy())
        if isinstance(node, (exp.Div, exp.Mod, exp.IntDiv)) and not isinstance(node.expression, exp.Nullif):
            divisor = node.expression.unnest()
            if not (isinstance(divisor, exp.Literal) and divisor.is_number and float(divisor.name) != 0):
                return exp.EQ(this=node.expression.copy(), expression=exp.Literal.number(0))
        return None

    for node in nodes(exp.Greatest, exp.Least, innermost=True):
        if node.args.get("ignore_nulls"):
            continue
        above = node.parent
        while above is not None and _null_strict(above):
            above = above.parent
        if isinstance(above, (exp.Greatest, exp.Least)) and not above.args.get("ignore_nulls"):
            continue  # its outermost call tests this one's leaves
        # The nodes between this call and the nests in it, each marked once.
        holders: set = set()
        for inner in node.find_all(exp.Greatest, exp.Least):
            while inner is not None and inner is not node and id(inner) not in holders:
                holders.add(id(inner))
                inner = inner.parent
        tests: list = []
        pending: list = [node]
        while pending:
            current = pending.pop()
            extra = null_when(current)
            if extra is not None:
                tests.append(extra)
            for argument in operands(current):
                nested = isinstance(argument, (exp.Greatest, exp.Least)) and not argument.args.get("ignore_nulls")
                if nested or (id(argument) in holders and _null_strict(argument)):
                    pending.append(argument)
                elif not _never_null(argument):
                    tests.append(argument.copy().is_(exp.Null()))
        if not tests:
            continue
        copies = 1 + max(
            (inner.meta.get(_NEST_COPIES, 0) for test in tests for inner in test.find_all(exp.Case)), default=0
        )
        if copies > _NEST_COPY_LIMIT:
            issue(
                "GREATEST() / LEAST() is nested more than three levels deep behind IFNULL, IF, "
                "CASE or another function: MySQL returns NULL when an argument is NULL, Aurora "
                "DSQL's GREATEST / LEAST skip it, and testing every level would double the "
                "expression per level -- the outer calls are left as Aurora DSQL's. Check their "
                "arguments for NULLs, or rewrite the nest."
            )
            continue
        any_null = tests[0]
        for test in tests[1:]:
            any_null = exp.or_(any_null, test)
        case = exp.Case(ifs=[exp.If(this=any_null, true=exp.Null())])
        case.meta[_NEST_COPIES] = copies
        node.replace(case)
        case.set("default", node)
    for node in nodes(exp.Round, exp.Trunc, exp.Floor, exp.Ceil):
        # MySQL's ROUND / TRUNCATE(x, d) on the number's own value, which PostgreSQL rounds
        # or truncates to d places only as a numeric (round(double precision, integer) does
        # not exist); an integer stays one -- PostgreSQL's round / floor of an integer is a
        # double precision.
        if node.meta.get(_SHOWN) or _QUOTIENT_SCALE in node.meta:
            continue
        decimals = node.args.get("decimals")
        value = node.this
        kind = kind_of(value)
        if decimals is None or isinstance(node, (exp.Floor, exp.Ceil)):
            if kind == "integer":
                node.replace(value)
            elif kind is None and isinstance(node, exp.Round) and value.find(exp.Div) is not None:
                # Over a quotient of operands not typed: exact in MySQL as like as not, so
                # ROUND(5 / 2) is 3 -- half away from zero, as numeric rounds.
                node.set("this", exp.Cast(this=value, to=exp.DataType.build("NUMERIC")))
            continue
        places = _integer_literal(decimals)
        if kind == "integer":
            if places is not None and places >= 0:
                node.replace(value)
            else:
                node.set("this", exp.Cast(this=value, to=exp.DataType.build("NUMERIC")))
                node.replace(exp.Cast(this=node.copy(), to=exp.DataType.build("BIGINT")))
            continue
        if kind == "decimal":
            # Asked for more places than the value has, MySQL keeps its own scale:
            # ROUND(1.5, 3) is 1.5, ROUND(10 / 3, 6) 3.3333.
            scale = decimal_scale(value)
            if places is not None and scale is not None and places > scale:
                node.set("decimals", exp.Literal.number(scale))
            continue
        if kind in _FLOAT_KINDS:
            # MySQL computes it in double precision -- rint(x * 10^d) / 10^d, half to even
            # on the binary product (ROUND(0.125e0, 2) is 0.12, ROUND(2.675e0, 2) 2.68),
            # TRUNCATE toward zero (TRUNCATE(0.29e0, 2) is 0.28) -- to a DOUBLE (2.5, never
            # 2.50): PostgreSQL's round / trunc of a double precision are the same
            # operations. In numeric it would round half away from zero (and a REAL keep 6
            # digits). With d negative: rint(x / 10^-d) * 10^-d.
            value = exp.Cast(this=value, to=exp.DataType.build("DOUBLE PRECISION"))
            whole = exp.Trunc if isinstance(node, exp.Trunc) else exp.Round
            if places is None:
                # Read at run time: the same computation, 10^d in double precision (d the
                # integer MySQL reads it as).
                exponent = decimals if kind_of(decimals) == "integer" else _as_integer(decimals)
                if not isinstance(exponent, (exp.Paren, exp.Column, exp.Literal, exp.Cast)):
                    exponent = exp.Paren(this=exponent)
                ten = exp.Cast(this=exp.Literal.number(10), to=exp.DataType.build("DOUBLE PRECISION"))
                up = exp.Pow(this=ten, expression=exponent.copy())
                down = exp.Pow(this=ten.copy(), expression=exp.Neg(this=exponent.copy()))
                scaled_up = whole(this=exp.Mul(this=value.copy(), expression=up.copy()))
                scaled_down = whole(this=exp.Div(this=value, expression=down.copy(), typed=True))
                node.replace(exp.Case(
                    ifs=[exp.If(
                        this=exp.GTE(this=exponent, expression=exp.Literal.number(0)),
                        true=exp.Div(this=scaled_up, expression=up, typed=True),
                    )],
                    default=exp.Mul(this=scaled_down, expression=down),
                ))
                continue
            power = exp.Literal.number(10 ** abs(places))
            if places == 0:
                node.replace(whole(this=value))
            elif places > 0:
                node.replace(exp.Paren(this=exp.Div(
                    this=whole(this=exp.Mul(this=value, expression=power)), expression=power.copy(), typed=True
                )))
            else:
                node.replace(exp.Paren(this=exp.Mul(
                    this=whole(this=exp.Div(this=value, expression=power, typed=True)), expression=power.copy()
                )))
            continue
        # Of a kind not known (a quotient of operands not typed too): in numeric.
        node.set("this", exp.Cast(this=value, to=exp.DataType.build("NUMERIC")))

    def mysql_amount(amount: exp.Literal, unit: str) -> exp.Literal:
        """A literal interval amount as MySQL counts it: a number to whole units -- half
        away from zero, a DOUBLE half to even (INTERVAL 1.5 DAY is 2 days) -- a string by
        its leading integer (INTERVAL '1.5' DAY and '3 days' DAY are 1 and 3 days, 'AB' 0);
        SECOND keeps its fraction ('1.5abc' SECOND is 1.5 seconds)."""
        if not unit:
            return amount
        text = amount.name.strip()
        number = amount.meta.get(_MYSQL_NUMBER)
        if number is None:
            pattern = r"[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?" if unit == "SECOND" else r"[+-]?\d+"
            leading = re.match(pattern, text)
            return exp.Literal.string(f"{decimal.Decimal(leading.group()):f}" if leading else "0")
        if unit == "SECOND":
            return amount
        value = decimal.Decimal(text)
        if value == value.to_integral_value():
            return amount
        whole = round(float(value)) if number == "double" else value.to_integral_value(rounding=decimal.ROUND_HALF_UP)
        return exp.Literal.string(str(int(whole)))

    for node in nodes(exp.Add, exp.Sub, exp.DateAdd, exp.DateSub, innermost=True):
        # Date arithmetic, innermost first: an outer one is replaced by a copy holding the
        # inner one, which is then already written.
        interval = interval_of(node)
        if interval is None:
            continue
        unit = interval_unit(node)
        holder, key = (node, "expression") if interval is node else (interval, "this")
        amount = holder.args.get(key)
        literal = amount
        while isinstance(literal, exp.Paren):
            literal = literal.this
        if isinstance(literal, exp.Neg) and isinstance(literal.this, exp.Paren) and literal.this.this.is_number:
            # MySQL stores INTERVAL -1 DAY as interval -(1) day, which sqlglot loses.
            number = literal.this.this
            literal = exp.Literal.string(f"-{number.name}")
            literal.meta[_MYSQL_NUMBER] = _number_kind(number)
        if isinstance(literal, exp.Literal) and unit in _COMPOSITE_UNITS:
            # INTERVAL '1 2' DAY_HOUR: its parts, as MySQL reads them (a number is read as
            # its text, 1.5 DAY_HOUR is 1 day 5 hours), written as Aurora DSQL's '1 day 2
            # hour' -- YEAR_MONTH as its months, which keeps a DATE plus it a DATE.
            parts = None if literal.meta.get(_MYSQL_NUMBER) == "double" else _mysql_interval_parts(literal.name, unit)
            if parts is None:
                issue(
                    f"INTERVAL '{literal.name}' {unit} is not read as MySQL reads it (more parts "
                    f"than {unit} has, which MySQL reads as NULL, or a number with an exponent): "
                    "rewrite the amount."
                )
                continue
            holder.set(key, exp.Literal.string(parts))
            (node if interval is node else interval).set("unit", exp.var("MONTH") if unit == "YEAR_MONTH" else None)
        elif isinstance(literal, exp.Literal):
            holder.set(key, mysql_amount(literal, unit))
        elif amount is not None:
            # A column or an expression: n * INTERVAL '1 DAY' (sqlglot wrote INTERVAL 'n
            # DAY', which PostgreSQL refuses), in whole units as MySQL counts all but SECOND:
            # a number rounded (half away from zero, a DOUBLE half to even), a string read
            # by its leading integer ('1.5' is 1 day, 'AB' 0) -- a SECOND's with its fraction.
            kind = kind_of(amount)
            if unit in _COMPOSITE_UNITS:
                issue(
                    f"INTERVAL ... {unit} is given an amount read at run time: MySQL reads the "
                    f"string's parts ('1 2' DAY_HOUR is 1 day 2 hours), which Aurora DSQL's "
                    "interval arithmetic cannot -- the statement fails there. Rewrite it, for "
                    "example as separate DAY and HOUR intervals."
                )
                continue
            if kind in ("text", "char"):
                amount = leading_number(amount, "NUMERIC" if unit == "SECOND" else "BIGINT", fraction=unit == "SECOND")
            elif unit not in ("SECOND", "") and kind != "integer":
                if kind is None and amount.find(exp.Div) is not None:
                    # Over a quotient of operands not typed: exact in MySQL, as like as not.
                    amount = exp.Cast(this=amount, to=exp.DataType.build("NUMERIC"))
                amount = exp.Round(this=amount)
            if interval is node:
                node.set("expression", amount)
            else:
                if not isinstance(amount, (exp.Column, exp.Paren, exp.Round)):
                    amount = exp.Paren(this=amount)
                interval.replace(exp.Mul(
                    this=amount,
                    expression=exp.Interval(this=exp.Literal.string("1"), unit=interval.args.get("unit")),
                ))
        base = node.this
        if isinstance(base, exp.Literal) and base.is_string:
            # A string MySQL reads as a DATE (or a DATETIME, with a time part), a two-digit
            # year as MySQL reads it.
            node.set("this", exp.Cast(
                this=_four_digit_year(base),
                to=exp.DataType.build("DATE" if _is_date_literal(base) else "TIMESTAMP"),
            ))
        # A DATE plus days, weeks, months or years is a DATE to MySQL, a timestamp to
        # PostgreSQL (``date + interval``) -- whatever computes the date.
        if kind_of(node) == "date" and not (
            isinstance(node.parent, exp.Cast) and _pg_type_kind(node.parent.args.get("to")) == "date"
        ):
            node.replace(exp.Cast(this=node.copy(), to=exp.DataType.build("DATE")))
    for node in nodes(exp.Length):
        # MySQL counts the value's text -- LENGTH its bytes, CHAR_LENGTH its characters: a
        # CHAR(n) column's without its padding, a number's digits, a json's text; a binary
        # value its own bytes.
        operand = node.this
        kind = kind_of(operand)
        characters = not node.args.get("binary")
        if kind in ("binary", "text") or (kind == "char" and characters):  # LENGTH(char) skips the padding
            counted = operand
        elif kind is None:
            # A value of unknown type: x || '' is the text of any type, bytes kept bytes.
            issue(_UNTYPED_TEXT_NOTE)
            counted = _any_text(operand)
        else:
            counted = as_text(operand)
        node.replace(pg_call("LENGTH" if characters else "OCTET_LENGTH", counted))
    for node in nodes(exp.ConvertTimezone):
        for part in ("source_tz", "target_tz"):
            # (Not ``zone``: that is the source's, which the passes below still read.)
            given = node.args.get(part)
            if given is None:
                continue
            if isinstance(given, exp.Literal) and given.is_string:
                if _UTC_OFFSET_RE.match(given.name):
                    node.set(part, exp.Interval(this=exp.Literal.string(given.name)))
                elif written_zone_name(given.name) != given.name:
                    # G192: a tzdata link ('US/Eastern') as the zone it links to, which a
                    # build without the link still has.
                    node.set(part, exp.Literal.string(written_zone_name(given.name)))
                continue
            # Read at run time: an offset turned into the POSIX zone PostgreSQL reads (its
            # sign the other way round), a zone name kept.
            node.set(part, exp.Case(
                ifs=[exp.If(
                    this=exp.RegexpLike(
                        this=given.copy(), expression=exp.Literal.string(r"^[+-][0-9]{1,2}:[0-9]{2}$")
                    ),
                    true=written(
                        exp.func("TRANSLATE", given.copy(), exp.Literal.string("+-"), exp.Literal.string("-+"))
                    ),
                )],
                default=given.copy(),
            ))
    for node in nodes(exp.UnixToTime):
        if zone is not None and node.args.get("format") is None:
            # Under a source zone (G157) the zone's wall clock of the instant, as the clock
            # beside it is (a DATETIME: compared with a TIMESTAMP as the instant again,
            # below), formatted or cast as MySQL formats and casts it there -- once: the
            # one FROM_UNIXTIME(x, fmt) became is at the zone already.
            if not isinstance(node.parent, exp.AtTimeZone):
                node.replace(_zone_clock(zone, node.copy()))
            continue
        if isinstance(node.parent, exp.Anonymous) and (node.parent.name or "").upper() == "TO_CHAR":
            continue
        # FROM_UNIXTIME(x): the session's wall clock, as a DATETIME.
        if node.args.get("format") is None and not isinstance(node.parent, exp.Cast):
            node.replace(exp.Cast(this=node.copy(), to=exp.DataType.build("TIMESTAMP")))
    # A format sqlglot made itself (MONTHNAME's).
    for node in nodes(exp.TimeToStr, exp.StrToTime, exp.StrToDate):
        fmt = node.args.get("format")
        if not (isinstance(fmt, exp.Literal) and fmt.is_string):
            continue
        pattern, unmapped = _pg_format(fmt.name)
        function = (
            "TO_CHAR" if isinstance(node, exp.TimeToStr)
            else "TO_DATE" if isinstance(node, exp.StrToDate) else "TO_TIMESTAMP"
        )
        operand = node.this
        if isinstance(operand, (exp.TsOrDsToDate, exp.TsOrDsToTimestamp)):
            operand.set("this", as_temporal(operand.this))
        node.replace(written(exp.func(function, operand, exp.Literal.string(pattern))))
        misformat("MONTHNAME" if isinstance(node, exp.TimeToStr) else "STR_TO_DATE", unmapped)

    def json_value(node: exp.Expression) -> exp.Expression:
        """A value as MySQL writes it in JSON: a DATETIME as 'YYYY-MM-DD HH:MM:SS.ffffff', a
        TIME with its microseconds, a TINYINT(1) (a boolean on Aurora DSQL) or a choice of
        comparisons as its number -- a comparison standing in the JSON itself as true /
        false, as both write it -- a CHAR(n) without its padding, each value of a COALESCE
        of exact numbers as itself (not at the widest scale it is shown at), through the
        COALESCE / IF / CASE it is chosen by -- but one its query groups by, which must be
        written as its GROUP BY key. A GREATEST / LEAST of a date and a date string is a
        STRING in MySQL: the text of the date it compares as -- and a COALESCE / CASE / IF
        kept a date beside dates of its sort each value's own text (one beside other
        strings is text already: chosen_as_mysql)."""
        kind = kind_of(node)
        float_text(kind)
        if kind in _TEMPORAL_KINDS and string_typed(node):
            chosen = null_checked(node)
            if isinstance(chosen, (exp.Greatest, exp.Least)):
                return as_text(node)
            each_choice(chosen, lambda value: as_text(value) if kind_of(value) in _TEMPORAL_KINDS else value)
            return node
        query = node.find_ancestor(exp.Select)
        group = query.args.get("group") if query is not None else None
        keys = [key.unnest() for key in group.expressions] if group is not None else []
        pending = [node]
        while pending:
            value = pending.pop().unnest()
            if not isinstance(value, (exp.Coalesce, exp.If, exp.Case)):
                continue
            if isinstance(value, exp.Coalesce) and not any(value == key for key in keys):
                each_choice(value, lambda chosen: chosen.this if chosen.meta.get(_WIDENED) else chosen)
            pending.extend(chosen for chosen in choices(value) if chosen is not None)
        if kind in ("datetime", "timestamp"):
            return pg_call("TO_CHAR", node, exp.Literal.string("YYYY-MM-DD HH24:MI:SS.US"))
        if kind == "time":
            return time_text(node, "HH24:MI:SS.US")
        if kind == "boolean":
            # MySQL writes a comparison or a condition standing in the JSON as true / false,
            # as Aurora DSQL writes a boolean; a TINYINT(1) -- a column, a derived table's
            # comparison column, an IF / CASE / COALESCE of comparisons -- as 1 / 0.
            if isinstance(node.unnest(), _PREDICATES):
                return node
            return exp.Cast(this=node, to=exp.DataType.build("INT"))
        return unpadded(node)

    for node in nodes(exp.Anonymous, innermost=True):
        name = (node.name or "").lower()
        if name == "json_array":
            node.replace(written(exp.func("JSON_BUILD_ARRAY", *[json_value(e) for e in node.expressions], copy=False)))
        elif name == "json_arrayagg" and len(node.expressions) == 1:
            node.replace(written(exp.func("JSON_AGG", json_value(node.expressions[0]), copy=False)))
    for node in nodes(exp.JSONKeyValue):
        value = node.args.get("expression")
        if value is not None:
            node.set("expression", json_value(value))

    # What the statement returns, as MySQL shows it (a quotient at its scale) -- a view's
    # only where MySQL materializes it (_mysql_materializes, or ALGORITHM=TEMPTABLE): a
    # view it merges into the query that reads it is computed there, with every digit a
    # quotient keeps, so it is left unrounded (its own SELECT * shows those digits). And
    # what a derived table or a CTE MySQL materializes holds: each output stored at its
    # scale.
    def show_outputs(query: exp.Select, show: "Callable[[int, exp.Expression], exp.Expression]") -> None:
        outputs = []
        for position, projection in enumerate(list(query.expressions)):
            if isinstance(projection, exp.Alias):
                projection.set("this", show(position, projection.this))
                outputs.append(projection)
                continue
            value = show(position, projection)
            if value is not projection and isinstance(projection, exp.Column) and isinstance(
                projection.this, exp.Identifier
            ):
                # Named as MySQL names it: x.q is q (ROUND(x.q, 4) is round).
                value = exp.Alias(this=value, alias=projection.this.copy())
            outputs.append(value)
        query.set("expressions", outputs)

    def at_scale(value: exp.Expression, scale: int) -> exp.Expression:
        if decimal_scale(value) == scale and not carries_quotient(value):
            return value
        rounded = exp.Round(this=value, decimals=exp.Literal.number(scale))
        rounded.meta[_SHOWN] = True
        return rounded

    def group_key(query: exp.Select, position: int) -> bool:
        """Whether the select list's item at ``position`` is a key of its query's GROUP BY --
        by its position, its alias (a name no FROM column has) or as the same expression:
        MySQL keeps it in the grouping's temporary table, at its column's scale, and Aurora
        DSQL matches the GROUP BY expression only with the whole item. WITH ROLLUP groups by
        sorting, each row's value shown as itself: there only the same expression is one,
        which Aurora DSQL must still match whole."""
        group = query.args.get("group")
        if group is None:
            return False
        rolled_up = bool(group.args.get("rollup"))
        projection = query.expressions[position]
        alias = projection.alias.lower() if isinstance(projection, exp.Alias) else ""
        value = projection.unalias().unnest()
        for key in group.expressions:
            if key.unnest() == value:
                return True
            if rolled_up:
                continue
            if isinstance(key, exp.Literal) and _integer_literal(key) == position + 1:
                return True
            if (
                isinstance(key, exp.Column) and not key.table and alias and key.name.lower() == alias
                and (column_type is None or column_type(key) is None)
            ):
                return True
        return False

    def union_doubles(values: "list[exp.Expression]") -> bool:
        """Whether MySQL types a UNION column with a FLOAT branch a DOUBLE -- Aurora DSQL types
        it real -- by its branches in order: beside a DOUBLE, a DECIMAL (a quotient, an exact
        SUM) or an INT (or BIT) column -- its MIN / MAX too -- wherever they stand; after any
        other integer (a literal, a BIGINT, COUNT(*), arithmetic: a BIGINT in MySQL) that comes
        before the first FLOAT. A TINYINT / SMALLINT / MEDIUMINT / YEAR column, and a BIGINT
        after the FLOAT, keep it a FLOAT."""
        float_seen = False
        for value in values:
            kind = kind_of(value)
            if kind == "float4":
                float_seen = True
                continue
            bare = value.unnest()
            while isinstance(bare, (exp.Window, exp.Min, exp.Max, exp.AnyValue)):
                bare = _aggregated(bare)  # MIN / MAX are their argument's type
            if kind in ("float8", "decimal") or isinstance(bare, exp.Sum):
                return True
            declared = column_type(bare) if column_type is not None and isinstance(bare, exp.Column) else None
            declared = (declared or "").strip().lower()
            if re.match(r"^(?:int|integer|bit)\b", declared) or (
                not float_seen and not re.match(r"^(?:tiny|small|medium)int\b|^year\b", declared)
            ):
                return True
        return False

    top = select.this if isinstance(select, exp.Subquery) else select
    units: "list[tuple[exp.Expression, bool]]" = []
    if not view or materialized or _mysql_materializes(top):
        # A statement's own rows are shown value by value -- through a temporary table
        # (DISTINCT, a UNION, a materialized view) every value is stored at its column's.
        units.append((top, view or isinstance(top, exp.SetOperation) or bool(top.args.get("distinct"))))
    for found in nodes(exp.CTE, exp.Subquery):
        body = found.this
        while isinstance(body, exp.Subquery):
            body = body.this
        derived = isinstance(found, exp.CTE) or found.args.get("alias") is not None
        if derived and isinstance(body, (exp.Select, exp.SetOperation)) and _mysql_materializes(body):
            units.append((body, True))
    for query, stored in units:
        branches = _output_queries(query)  # none for an INSERT, UPDATE or DELETE
        if len(branches) < 2:
            for branch in branches:
                # A CASE / IF the query groups by is stored whole, padded (0.0000).
                show_outputs(branch, lambda position, value: shown(value, stored=stored or (
                    isinstance(value.unnest(), (exp.If, exp.Case)) and group_key(branch, position)
                )))
            continue
        # A UNION column has one type, its branches' largest scale: each branch is stored at
        # it, an integer one too (SELECT 1 / 3 UNION SELECT 1 is 0.3333 and 1.0000) -- a NULL
        # branch has none. With a FLOAT / DOUBLE branch its quotients keep every digit -- a
        # REAL branch is cast to double precision where MySQL types the column a DOUBLE
        # (union_doubles; Aurora DSQL types it real); with a string one it is a string
        # (written by the typing of choices), its quotient left unrounded.
        targets: "dict[int, int]" = {}
        unrounded: set = set()
        doubled: set = set()
        for position in range(min(len(branch.expressions) for branch in branches)):
            values = [branch.expressions[position].unalias() for branch in branches]
            values = [value for value in values if not isinstance(value.unnest(), exp.Null)]
            kinds = {kind_of(value) for value in values}
            if kinds & (_FLOAT_KINDS | {"text", "char"}):
                unrounded.add(position)
                if "float4" in kinds and kinds <= _NUMERIC_KINDS and union_doubles(values):
                    doubled.add(position)
                continue
            found_scales = [decimal_scale(value) for value in values]
            if found_scales and None not in found_scales and any(carries_quotient(value) for value in values):
                targets[position] = max(found_scales)  # type: ignore[type-var]

        def union_value(position: int, value: exp.Expression) -> exp.Expression:
            if position in doubled and kind_of(value) == "float4":
                return exp.Cast(this=value, to=exp.DataType.build("DOUBLE PRECISION"))
            if position in unrounded or isinstance(value.unnest(), exp.Null):
                return value
            return at_scale(value, targets[position]) if position in targets else shown(value, stored=True)

        for branch in branches:
            show_outputs(branch, union_value)

    if zone is not None:
        # G149: the session's clock the passes above read -- the LOCALTIMESTAMP the clock
        # pass wrote, and CURRENT_DATE (CURDATE(), and the date MySQL puts a TIME on) -- as
        # the source zone's, last, so every pass above read the clock it always did.
        for node in list(select.find_all(exp.Localtimestamp)):
            node.replace(_zone_clock(zone))
        for node in list(select.find_all(exp.CurrentDate)):
            node.replace(exp.Cast(this=_zone_clock(zone), to=exp.DataType.build("DATE")))
        # G157: MySQL reads a TIMESTAMP in the session's zone wherever it reads it as a wall
        # clock -- its date, time of day, fields or text -- and compares a wall clock with it
        # there; PostgreSQL makes both conversions in the session's TimeZone (UTC on Aurora
        # DSQL unless the session sets another). Beside the source zone's clock above, a
        # TIMESTAMP compared with NOW() - INTERVAL 1 DAY (a timestamptz with a timestamp) was
        # an offset off, and DATE(ts) = CURDATE() compared a UTC date with the zone's. So a
        # TIMESTAMP read as a wall clock is read at the zone (and marked, as the clock is), and
        # a wall clock of the zone this rewrite wrote that meets a TIMESTAMP -- compared,
        # BETWEEN, IN, a COALESCE / GREATEST / LEAST / NULLIF / IF / CASE of both -- is the
        # instant it names there (the column side untouched, so its index still serves the
        # comparison); in a UNION column the TIMESTAMP is read at the zone instead (below).
        # What the view computes no longer depends on the session's zone. A TIMESTAMP compared
        # with a DATETIME column or a date string, which holds no clock, is compared in the
        # session's zone as before.

        def read_at_zone(value: Optional[exp.Expression]) -> None:
            if value is not None and value.parent is not None and kind_of(value) == "timestamp":
                value.replace(_zone_clock(zone, value.copy()))

        for node in list(select.find_all(exp.Cast, exp.TryCast)):
            if _pg_type_kind(node.args.get("to")) in ("date", "time", "datetime", "text"):
                read_at_zone(node.this)
        for node in list(select.find_all(exp.TsOrDsToDate, exp.TsOrDsToTimestamp, exp.TimeToStr, exp.LastDay)):
            read_at_zone(node.this)
        for node in list(select.find_all(exp.ConvertTimezone)):
            read_at_zone(node.args.get("timestamp"))  # CONVERT_TZ converts the wall clock
        for node in list(select.find_all(exp.Extract)):
            if node.this.name.upper() not in ("EPOCH", "TIMEZONE", "TIMEZONE_HOUR", "TIMEZONE_MINUTE"):
                read_at_zone(node.expression)
        for node in list(select.find_all(exp.Anonymous)):
            if not node.meta.get(_PG_WRITTEN):
                continue
            name = (node.name or "").upper()
            if name == "TO_CHAR" and node.expressions:
                read_at_zone(node.expressions[0])
            elif name == "DATE_TRUNC" and len(node.expressions) == 2:
                read_at_zone(node.expressions[1])

        def met(node: exp.Expression) -> "list[list[Optional[exp.Expression]]]":
            """The values ``node`` compares, or chooses between: each group one type."""
            if isinstance(node, exp.Between):
                return [[node.this, node.args.get("low"), node.args.get("high")]]
            if isinstance(node, exp.In):
                return [] if node.args.get("query") is not None else [[node.this, *node.expressions]]
            if isinstance(node, (exp.Coalesce, exp.Greatest, exp.Least)):
                return [[node.this, *node.expressions]]
            if isinstance(node, exp.Nullif):
                return [[node.this, node.expression]]
            if isinstance(node, exp.If):
                return [[node.args.get("true"), node.args.get("false")]]
            if isinstance(node, exp.Case):
                ifs = node.args.get("ifs") or ()
                results = [*(branch.args.get("true") for branch in ifs), node.args.get("default")]
                if node.this is not None:  # a simple CASE compares its operand with each WHEN
                    return [[node.this, *(branch.this for branch in ifs)], results]
                return [results]
            return [[node.this, node.expression]]

        def zone_wall_clock(value: exp.Expression) -> bool:
            """A DATETIME / DATE value made of a wall clock of the zone this rewrite wrote."""
            return kind_of(value) in ("datetime", "date") and any(n.meta.get(_ZONE_CLOCK) for n in value.walk())

        # A UNION column is a DATETIME to MySQL where a TIMESTAMP meets a DATETIME there (the
        # TIMESTAMP read as its wall clock), a timestamptz to PostgreSQL (the wall clock read
        # in the session's zone): beside the zone's wall clock the TIMESTAMP is read at the
        # zone, so the column is that wall clock, as in MySQL -- compared outside, too.
        for node in _innermost_first(select, exp.SetOperation):
            branches = _output_queries(node)
            for position in range(min((len(branch.expressions) for branch in branches), default=0)):
                values = [branch.expressions[position].unalias() for branch in branches]
                if any(zone_wall_clock(value) for value in values):
                    for value in values:
                        read_at_zone(value)
        for node in _innermost_first(
            select, exp.EQ, exp.NEQ, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.NullSafeEQ,
            exp.NullSafeNEQ, exp.Between, exp.In, exp.Coalesce, exp.Greatest, exp.Least,
            exp.Nullif, exp.If, exp.Case,
        ):
            for group in met(node):
                values = [value for value in group if value is not None]
                if not any(kind_of(value) == "timestamp" for value in values):
                    continue
                for value in values:
                    if zone_wall_clock(value):
                        value.replace(_zone_instant(zone, value.copy(), kind_of(value)))

    # MySQL tests a number as a condition -- WHERE qty, NOT qty, qty AND ..., HAVING COUNT(*),
    # IF(qty, ...), CASE WHEN qty, qty IS TRUE -- true where it is not 0; Aurora DSQL needs a
    # boolean there (42804). Last, over the values the passes above wrote, and over a HAVING
    # with its output names written in: a number is written (v <> 0) -- TRUE / FALSE for an
    # integer literal -- true, false and NULL exactly where MySQL's test is; a boolean (a
    # TINYINT(1), a predicate) is one already. So is arithmetic, a numeric function or
    # aggregate of a value of unknown type (unknown_number) -- MIN / MAX only of a number,
    # being of their argument's type. A string, a date, JSON or bytes, which MySQL reads as
    # a number there, is reported, and so is a Query Converter statement's column of unknown
    # type, or its MIN / MAX (before Evaluation, or of a table it does not list); a view's
    # (another view's column) is left as written. A simple CASE's WHEN values are compared
    # with its operand, no condition.
    def conditions(slot: exp.Expression) -> "list[Optional[exp.Expression]]":
        if isinstance(slot, exp.Join):
            return [slot.args.get("on")]
        if isinstance(slot, exp.Connector):
            return [slot.this, slot.expression]
        if isinstance(slot, exp.Is):
            return [slot.this] if isinstance(slot.expression, exp.Boolean) else []
        if isinstance(slot, exp.If) and slot.arg_key == "ifs" and isinstance(slot.parent, exp.Case):
            return [] if slot.parent.this is not None else [slot.this]
        return [slot.this]  # WHERE, HAVING, NOT, MySQL's IF()

    def extreme_argument(node: Optional[exp.Expression]) -> Optional[exp.Expression]:
        """``node`` through parentheses and MIN / MAX (a DISTINCT one too), which are of
        their argument's type: the value whose type they have."""
        while True:
            while isinstance(node, exp.Paren):
                node = node.this
            if not isinstance(node, (exp.Min, exp.Max)) or node.expressions:
                return node
            node = node.this
            if isinstance(node, exp.Distinct) and len(node.expressions) == 1:
                node = node.expressions[0]

    def unknown_number(value: exp.Expression) -> bool:
        """Whether ``value`` -- of no kind :func:`kind_of` can tell -- is arithmetic, a bit
        operator, a numeric function or aggregate (:data:`_NUMBER_OPERATIONS`), of operands
        none of which is known to be anything but a number (a bit operator's: an integer):
        never a boolean on Aurora DSQL, where (v <> 0) is MySQL's test wherever it computes
        the value -- a column of unknown type as a number -- and only a boolean runs as
        written. MIN / MAX are read as their argument: MAX(qty + 1) is a number, MAX(name) of
        unknown type not (a string or a date as often), and MAX(qty) + 1 arithmetic of a value
        of unknown type. Not date arithmetic (MySQL's dt - 1 is a number, Aurora DSQL's a
        date)."""
        pending = [extreme_argument(value)]
        while pending:
            node = pending.pop()
            if not isinstance(node, _NUMBER_OPERATIONS) or interval_of(node) is not None:
                return False
            if isinstance(node, _CHAINED):
                operators, start = chain(node, _CHAINED)
                operands = [start, *(operator.expression for operator in operators)]
            else:
                operands = list(node.iter_expressions())
            allowed = {"integer"} if isinstance(node, _BITWISE) else _NUMERIC_KINDS
            for operand in operands:
                operand = extreme_argument(operand)
                kind = kind_of(operand)
                if kind is None and isinstance(operand, _NUMBER_OPERATIONS):
                    pending.append(operand)
                elif kind is not None and kind not in allowed:
                    return False
        return True

    # MySQL's bit operators read their operands as 64 unsigned bits and answer in them; Aurora
    # DSQL's compute in the operands' own type, int, bigint or smallint (1 << 40 is 256 there),
    # and have no numeric or double precision form. Each is written over a bigint, which holds
    # the same 64 bits:
    # * a shift's left operand cast to one, but for two literals whose result an int holds; its
    #   count, which Aurora DSQL takes as an int, cast to that, and a literal count outside 0 to
    #   63 -- MySQL shifts every bit out -- (x & 0), NULL where x is;
    # * a numeric operand (a BIGINT UNSIGNED, a DECIMAL, a DIV) cast to one, rounded as MySQL
    #   rounds it, and a literal of 2^63 or more as the bigint of its bits. A double precision
    #   one, a string, a date is reported;
    # * the result cast to an int where Aurora DSQL takes only that (LEFT(s, 1 << n)).
    # The one difference left is the sign: where the top bit is set, MySQL's number is 2^63 or
    # more and the bigint of the same bits negative. A >> of one fills with ones there, which
    # are masked off; another result whose top bit is visibly set (~x, x | -1; not a column,
    # whose values are not known) is reported where its number shows.
    def top_bit(node: Optional[exp.Expression]) -> Optional[bool]:
        """Whether a value's 64th bit is set, by its form alone: True, False -- a column's
        too -- or None, either."""
        while isinstance(node, exp.Paren) or (
            isinstance(node, exp.Cast) and _pg_type_kind(node.args.get("to")) == "integer"
        ):
            node = node.this
        known = bits.get(id(node))
        if known is not None and known[0] is node:
            return known[2]
        value = _integer_literal(node)
        if value is not None:
            return bool(value >> 63 & 1)
        return None if isinstance(node, exp.Neg) else False

    def as_type(value: exp.Expression, to: str) -> exp.Expression:
        """``value`` cast where it stands, without the parentheses it stood in."""
        cast = exp.Cast(this=exp.Null(), to=exp.DataType.build(to))
        value.replace(cast)
        cast.set("this", value.this if isinstance(value, exp.Paren) else value)
        return cast

    def bit_operand(value: exp.Expression, *, widened: bool = False) -> None:
        """An operand as a bit operator takes it: a numeric one -- ``widened``, any but a
        bigint -- cast to a bigint."""
        kind = bit_type(value)
        if isinstance(value, exp.Literal) and value.is_string and value.name.isdigit() and kind == "int":
            number = exp.Literal.number(int(value.name))  # '5': the number MySQL makes of it
            value.replace(number)
            value = number
        literal = _integer_literal(value)
        if literal is not None and 1 << 63 <= literal < 1 << 64:
            signed: exp.Expression = exp.Neg(this=exp.Literal.number((1 << 64) - literal))
            value.replace(signed)
            if widened or literal == 1 << 63:
                as_type(signed, "BIGINT")
        elif kind in ("double", "other"):
            issue(_bit_operand_note(_shown_value(value.unnest()), kind))
        elif kind == "numeric" or widened and kind != "bigint":
            as_type(value, "BIGINT")

    def put_operator(node: exp.Expression, new: exp.Expression) -> None:
        """``new``, a bit operator, in the place of ``node``."""
        nested = isinstance(node.parent, (exp.Binary, exp.Unary, exp.Predicate, exp.Concat)) and not isinstance(
            node.parent, exp.Paren
        )
        node.replace(exp.Paren(this=new) if nested else new)

    def shifted(node: exp.Expression) -> "tuple[exp.Expression, Optional[str], Optional[bool]]":
        """A shift as Aurora DSQL computes MySQL's, with its type and its :func:`top_bit`."""
        left, count = _integer_literal(node.this), _integer_literal(node.expression)
        moves_left = isinstance(node, exp.BitwiseLeftShift)
        if count is not None and not 0 <= count <= 63:
            bit_operand(node.this, widened=True)
            cleared = exp.BitwiseAnd(this=node.this.copy(), expression=exp.Literal.number(0))
            put_operator(node, cleared)
            return cleared, "bigint", False
        if int_shift(node):
            return node, "int", False
        sign = top_bit(node.this)
        bit_operand(node.this, widened=True)
        if count is None:
            kind = bit_type(node.expression)
            if kind in ("double", "other"):
                issue(_bit_operand_note(_shown_value(node.expression.unnest()), kind))
            else:
                negated = node.expression
                while isinstance(negated, (exp.Paren, exp.Cast)):
                    negated = negated.this
                shown_count = _shown_value(node.expression.unnest())
                if kind != "int":
                    as_type(node.expression, "INT")
                if isinstance(negated, exp.Neg):
                    issue(_negative_count_note(_shown_value(node), shown_count))
        if moves_left and left is not None and count is not None:
            return node, "bigint", bool(left << count >> 63 & 1)
        if moves_left and count == 63:
            return node, "bigint", None
        if sign is False or count == 0:
            return node, "bigint", sign
        if moves_left or count is None:
            return node, "bigint", None
        masked = exp.BitwiseAnd(this=exp.Null(), expression=exp.Literal.number((1 << 64 - count) - 1))
        put_operator(node, masked)
        masked.set("this", exp.Paren(this=node))
        return masked, "bigint", False

    def boolean_value(value: exp.Expression) -> bool:
        """Whether Aurora DSQL computes a boolean: a TINYINT(1), a comparison, TRUE, or a
        choice (IF, CASE, IFNULL) between such values only."""
        pending, found = [value], False
        while pending:
            node = pending.pop()
            if node is None or isinstance(node, exp.Null):
                continue
            if isinstance(node, exp.Paren):
                pending.append(node.this)
            elif isinstance(node, exp.Boolean) or kind_of(node) == "boolean":
                found = True
            elif choices(node):
                pending += choices(node)
            else:
                return False
        return found

    def written_bits(node: exp.Expression) -> "tuple[exp.Expression, Optional[str], Optional[bool]]":
        """A bit operator or aggregate as :func:`shifted` returns a shift."""
        if isinstance(node, _SHIFTS):
            return shifted(node)
        if isinstance(node, _BIT_AGGREGATES):
            value = _aggregated(node)
            if value is None:
                return node, None, False
            if boolean_value(value):
                as_type(value, "INT")
                return node, "int", False
            sign = top_bit(value)
            bit_operand(value)
            return node, bit_type(_aggregated(node)), sign
        if isinstance(node, exp.BitwiseNot):
            sign = top_bit(node.this)
            bit_operand(node.this)
            return node, bit_type(node), None if sign is None else not sign
        signs = [top_bit(node.this), top_bit(node.expression)]
        for key in ("this", "expression"):
            bit_operand(node.args[key])
        if isinstance(node, exp.BitwiseAnd):
            sign = False if False in signs else None if None in signs else True
        elif isinstance(node, exp.BitwiseOr):
            sign = True if True in signs else None if None in signs else False
        else:
            sign = None if None in signs else signs[0] != signs[1]
        return node, bit_type(node), sign

    def number_shows(node: exp.Expression) -> bool:
        """Whether the number of a bit operator's result, not only its bits, matters where it
        stands: not to another bit operator, CAST(... AS SIGNED), an IS NULL, a COUNT, a GROUP
        BY, a condition, or an = with a literal that is not negative or another one's."""
        held, parent = standing(node)
        if isinstance(parent, _SHIFTS) and held is parent.expression:
            return True
        if isinstance(parent, (*_BITWISE, *_BIT_AGGREGATES, exp.Count, exp.Group)) or id(held) in tested:
            return False
        if isinstance(parent, exp.Cast):
            return _pg_type_kind(parent.args.get("to")) != "integer"
        if isinstance(parent, exp.Is):
            return not isinstance(parent.expression, exp.Null)
        if isinstance(parent, _EQUALITIES) and not assigned(parent):
            other = parent.expression if parent.this is held else parent.this
            return (_integer_literal(other) or 0) < 0 or (
                _integer_literal(other) is None and not isinstance(other.unnest(), _BITWISE)
            )
        return True

    bit_nodes = nodes(*_BITWISE, *_BIT_AGGREGATES, innermost=True)
    if bit_nodes:
        tested = {
            id(value)
            for slot in nodes(exp.Where, exp.Having, exp.Join, exp.Connector, exp.Not, exp.If, exp.Is)
            for value in conditions(slot) if value is not None
        }
        done = []
        for node in bit_nodes:
            outcome = written_bits(node)
            if id(node) in tested:
                tested.add(id(outcome[0]))
            bits[id(outcome[0])] = outcome
            if outcome[0] is not node:
                bits[id(node)] = (node, "bigint", None)
            done.append(outcome)
        for node, kind, sign in done:
            if sign is not False and number_shows(node):
                issue(_unsigned_bits_note(_shown_value(node)))
        # PostgreSQL refuses a recursive CTE whose recursive SELECT gives a column a wider type
        # than its first one: the recursive value is cast to an INT or a SMALLINT first one's
        # type. A first one of a type not known has a bigint 0 added: a bigint of any integer,
        # and a DECIMAL keeps its fraction. That may widen a value another column of the CTE adds
        # to, so they are read until none changes.
        steps = [
            (anchors, recursive, position)
            for cte in nodes(exp.CTE)
            for anchors, recursive in [_recursive_branches(cte)]
            if anchors and recursive and not any(branch.is_star for branch in (*anchors, *recursive))
            for position in range(min(len(branch.expressions) for branch in (*anchors, *recursive)))
        ]
        widened = bool(steps)
        while widened:
            widened = False
            for anchors, recursive, position in steps:
                firsts = [branch.expressions[position].unalias() for branch in anchors]
                wide = [
                    value for branch in recursive for value in [branch.expressions[position].unalias()]
                    if bit_type(value) in ("bigint", "wide")
                ]
                types = [bit_type(first) for first in firsts]
                if not wide or not set(types) <= {"int", None}:
                    continue
                if None not in types:
                    small = all(
                        isinstance(first, exp.Column) and column_type is not None
                        and re.match(r"\s*(tinyint|smallint|year)", column_type(first) or "", re.IGNORECASE)
                        for first in firsts
                    )
                    for value in wide:
                        as_type(value, "SMALLINT" if small else "INT")
                    continue
                for first, kind in zip(firsts, types):
                    if kind is None and not isinstance(first, exp.Null):
                        total = exp.Add(this=exp.Null(), expression=exp.cast(exp.Literal.number(0), "BIGINT"))
                        named = isinstance(first, exp.Column) and not isinstance(first.parent, exp.Alias)
                        first.replace(exp.Alias(this=total, alias=first.this.copy()) if named else total)
                        operator = isinstance(first, (exp.Binary, exp.Unary, exp.Predicate))
                        total.set("this", exp.Paren(this=first) if operator else first)
                        widened = True
                if widened:
                    held_types.clear()
                    if resolver is not None:
                        resolver.forget()
    # A bigint where Aurora DSQL takes only an integer -- a function's argument, the days added
    # to a date: the whole value is cast, so that what is in it stays as a GROUP BY has it.
    integers = [value for call in nodes(*_INTEGER_ARGUMENTS, exp.Anonymous) for value in _integer_arguments(call)]
    integers += [
        node.expression for node in nodes(exp.Add, exp.Sub)
        if not isinstance(node.this, _CHAINED) and interval_of(node) is None and kind_of(node.this) == "date"
    ]
    for value in integers:
        if not isinstance(value, exp.Literal) and bit_type(value) in ("bigint", "wide", "numeric"):
            as_type(value, "INT")

    def rounded_as(slot: exp.Expression, value: exp.Expression) -> Optional[str]:
        """Where MySQL 5.7 rounds a fraction tested in ``slot``: ``"whole"`` -- alone as a
        WHERE, a HAVING or an ON, under NOT NOT there, an operand of XOR -- ``"arm"``, one of
        the conditions its AND joins, rounded only where the optimizer leaves it alone, or
        None: not rounded (a NOT, an OR, IS TRUE, IF, CASE), or too large to be read as 0."""
        if isinstance(value, exp.Literal) and not 0 < float(value.name) < 0.5:
            return None
        if isinstance(slot, exp.Xor):
            return None if isinstance(standing(slot)[1], exp.Not) else "whole"
        reading, holder = "whole", slot
        if isinstance(holder, exp.Not):
            holder = standing(holder)[1]
            if not isinstance(holder, exp.Not):
                return None
            holder = standing(holder)[1]
        while isinstance(holder, exp.And):
            reading, holder = "arm", standing(holder)[1]
        return reading if isinstance(holder, (exp.Where, exp.Having, exp.Join)) else None

    if inline_having is not None:
        # HAVING c over COUNT(*) AS c is read as the COUNT(*) -- or as the GROUP BY column of
        # the name, which MySQL prefers -- as Aurora DSQL will read it.
        inline_having()
    untyped: list[str] = []
    untyped_extremes: list[str] = []
    for slot in nodes(exp.Where, exp.Having, exp.Join, exp.Connector, exp.Not, exp.If, exp.Is):
        for value in conditions(slot):
            while isinstance(value, exp.Paren):
                value = value.this
            if value is None or isinstance(value, (exp.Boolean, exp.Null, exp.Placeholder)):
                continue
            kind = kind_of(value)
            declared = column_type(value) if column_type is not None and isinstance(value, exp.Column) else None
            if kind in (*_NUMERIC_KINDS, "boolean") and member(value):
                issue(_condition_value_note(_shown_value(value), kind, declared))
            if kind in _NUMERIC_KINDS or kind is None and unknown_number(value):
                rounded = rounded_as(slot, value) if rounds_conditions and kind != "integer" and kind else None
                if rounded is not None:
                    issue(_rounded_condition_note(_shown_value(value), whole=rounded == "whole"))
                # An operator in parentheses already (WHERE (n + 1), DATEDIFF's day count) is
                # tested with them: (n + 1) <> 0.
                inside = isinstance(value, exp.Binary) and isinstance(value.parent, exp.Paren)
                flag = as_flag(value.parent if inside else value)
                if isinstance(flag, exp.NEQ) and flag.parent is slot and isinstance(
                    slot, (exp.Not, exp.Connector, exp.Is)
                ):
                    paren = exp.Paren(this=exp.Null())
                    flag.replace(paren)
                    paren.set("this", flag)
            elif kind is not None and kind != "boolean":
                issue(_condition_value_note(_shown_value(value), kind, declared))
            elif kind is None and isinstance(extreme_argument(value), exp.Column) and not view:
                # A column of unknown type, or its MIN / MAX (named in a note of their own).
                found = untyped if isinstance(value, exp.Column) else untyped_extremes
                name = _shown_value(value)
                if name not in found:
                    found.append(name)
    if untyped:
        issue(_untyped_condition_note(untyped))
    if untyped_extremes:
        issue(_untyped_extreme_note(untyped_extremes))
    # A comparison (or IN, LIKE, IS NULL ...) compared with a value of unknown type, in a Query
    # Converter statement: beside a number it is cast to an integer above (read_as_number), but
    # x = y = z before Evaluation is (x = y) = z, which Aurora DSQL refuses where z is a number.
    if not view:
        uncast: list[str] = []
        for node in nodes(exp.Predicate, exp.Connector, exp.Not, exp.RegexpLike):
            # A NOT of a value of unknown type is named by the note above.
            if isinstance(node, (exp.Any, exp.All, exp.Boolean)) or kind_of(node) != "boolean" or (
                isinstance(node, exp.Not) and kind_of(node.this) is None
            ):
                continue
            held, parent = standing(node)
            if parent is None or assigned(parent) or isinstance(parent.parent, exp.SetItem):
                continue
            beside = compared_with(held, parent) or ()
            if isinstance(parent, exp.In) and parent.args.get("query") is not None:
                beside = [parent.args["query"]]
            beside = [value.this if isinstance(value, (exp.Any, exp.All)) else value for value in beside]
            if any(
                value is not None and kind_of(value) is None
                and not isinstance(value.unnest(), (exp.Null, exp.Boolean, exp.Placeholder))
                for value in beside
            ):
                name = _shown_value(node)
                if name not in uncast:
                    uncast.append(name)
        if uncast:
            issue(_untyped_comparison_note(uncast))
    # MySQL counts a SUBSTRING's negative position from the end, '' where it is past the
    # start, and returns '' for position 0; Aurora DSQL starts before the string (FROM -4 is
    # the whole string). NULL stays NULL. After the passes above, which write the string.
    def lowest(position: exp.Expression) -> float:
        """The lowest value a computed position may well have: a column or a function counts
        as a position, 1 or more; LOCATE is 0 where it finds nothing."""
        while isinstance(position, (exp.Paren, exp.Cast)):  # CAST(id - 5 AS INT), as cast above
            position = position.this
        value = _integer_literal(position)
        if value is not None:
            return value
        if isinstance(position, exp.StrPosition):
            return 0
        if isinstance(position, (exp.Add, exp.Mul)):
            left, right = lowest(position.this), lowest(position.expression)
            return left + right if isinstance(position, exp.Add) else left * right if min(left, right) >= 0 else -1
        if isinstance(position, exp.Sub):
            taken = _integer_literal(position.expression)
            if taken is not None:
                return lowest(position.this) - taken
            # LENGTH(x) - LOCATE('.', REVERSE(x)) is never below 0.
            counted = isinstance(position.expression.unnest(), exp.StrPosition) and (
                (position.this.unnest().name or "").upper() in ("LENGTH", "OCTET_LENGTH")
            )
            return 0 if counted else -1
        return -1 if isinstance(position, exp.Neg) else 1

    low: list[str] = []
    for node in nodes(exp.Substring, innermost=True):
        start = node.args.get("start")
        if start is None:
            continue
        position = _integer_literal(start)
        if position is None:
            if lowest(start) < 1:
                low.append((start.this if isinstance(start, exp.Cast) else start).sql(dialect=_POSTGRES))
            continue
        if position > 0:
            continue
        text, length = node.this, node.args.get("length")
        if position == 0:  # '', or NULL
            node.set("start", exp.Literal.number(1))
            node.set("length", exp.Literal.number(0))
            continue
        binary = kind_of(text) == "binary"
        size = pg_call("OCTET_LENGTH" if binary else "LENGTH", text.copy())
        if length is None and not binary:
            tail: exp.Expression = exp.Right(this=text, expression=exp.Literal.number(-position))
        else:
            first = size.copy() if position == -1 else exp.Sub(
                this=size.copy(), expression=exp.Literal.number(-position - 1)
            )
            tail = exp.Substring(this=text, start=first, length=length)
        node.replace(exp.Case(
            ifs=[exp.If(
                this=exp.LT(this=size, expression=exp.Literal.number(-position)), true=exp.Literal.string("")
            )],
            default=tail,
        ))
    if low:
        issue(_position_note(list(dict.fromkeys(reversed(low)))))

    # A text MySQL reads as a number, where PostgreSQL has no operator or function for one: left
    # as written and reported (a cast would keep an index from the comparison). A bit operator's
    # is reported above; a string literal takes its type from the number.
    for node in nodes(*_NUMBER_OPERATIONS):
        for value in number_operands(node):
            if isinstance(value, exp.Nullif) and isinstance(node, (exp.Mod, exp.IntDiv)):
                value = value.this  # the divisor's own check for 0
            if text_value(value):
                text_as_number(value)
    for node in nodes(*_COMPARED):
        first, others = compared_values(node)
        if assigned(node):
            if text_value(node.expression) and kind_of(first) in (*_NUMERIC_KINDS, "boolean"):
                text_as_number(node.expression)
            continue
        if text_value(first):
            if any(numeric(other) for other in others):
                text_as_number(first)
        elif numeric(first):
            for other in others:
                if text_value(other) or member(other) and not member(first):
                    text_as_number(other)
    for items, types in inserted():
        for item, declared in zip(items, types):
            if text_value(item) and _mysql_kind(declared) in (*_NUMERIC_KINDS, "boolean"):
                text_as_number(item)
    if number_texts:
        issue(_text_as_number_note(number_texts))
    if number_members:
        issue(_member_as_number_note(number_members))
    if changed_members:
        issue(_member_as_number_note(changed_members, changed=True))
    if member_numbers:
        issue(_number_in_member_note(member_numbers))

    # A SELECT DISTINCT sorts by what it selects (PostgreSQL's 42P10), as converted: a
    # quotient is selected at MySQL's scale, and sorted by its digits.
    unlisted = [
        name for query in nodes(exp.Select) if query.args.get("distinct") for name in _unselected_order(query)
    ]
    if unlisted:
        issue(_distinct_order_note(list(dict.fromkeys(unlisted))))

    # REGEXP_LIKE's match type, after every pass above has read the REGEXP_LIKE as one of
    # MySQL's predicates.
    matches = nodes(exp.RegexpLike)
    for node in matches:
        text = _regexp_match_type(node)
        if text is not None:
            issue(text)
    if matches:
        for node in list(select.find_all(exp.RegexpLike, exp.RegexpILike)):
            parenthesize_regexp_match(node)

    # A call sqlglot does not know stays an Anonymous function and is emitted as written:
    # a MySQL-only function (FIND_IN_SET, UNIX_TIMESTAMP) or a user one -- unless
    # PostgreSQL has it by that name, or this rewrite wrote it (by the node: a user
    # function named date_trunc is still the source's). A stored function, written with
    # its schema, is always the source's.
    for node in select.find_all(exp.Anonymous):
        name = node.name or ""
        if not isinstance(node.parent, exp.Dot):
            if node.meta.get(_PG_WRITTEN):
                continue
            arity = _PG_BUILTIN_ANONYMOUS.get(name.lower(), -1)
            if arity is None or arity == len(node.expressions):
                continue
        if name:
            note(name)
    for node in nodes(*_UNTRANSLATED_MYSQL_NODES):
        note(_node_name(node, _UNTRANSLATED_MYSQL_NODES))
    for node in nodes(*_PG_ONLY_NODES):
        if not node.meta.get(_PG_WRITTEN):
            note(_node_name(node, _PG_ONLY_NODES))
    for node in nodes(exp.MatchAgainst):
        # Left as MySQL's own text, MATCH(a, b) AGAINST('x' IN BOOLEAN MODE): sqlglot writes
        # a @@ 'x', another search. An Introducer writes its two parts side by side.
        issue(_FULL_TEXT_NOTE)
        against, modifier = node.this, node.args.get("modifier")
        if modifier:
            against = exp.Introducer(this=against, expression=exp.var(modifier))
        node.replace(exp.Introducer(
            this=pg_call("MATCH", *node.expressions), expression=pg_call("AGAINST", against)
        ))
    _parenthesize_calls(select)
    if exp.Group in present or any(map(_is_aggregate, walked)):
        if resolver is not None:
            resolver.forget()
        issues[ungrouped_at:ungrouped_at] = _grouping_notes(_ungrouped_columns(select, resolver))
    if too_deep[0]:
        issue(
            f"An expression is nested more than {_MAX_TYPED_DEPTH} levels deep, past what the "
            "conversion types: what depends on its type -- MySQL's exact division and the scale "
            "it shows, ROUND / TRUNCATE, a TINYINT(1) read as a number -- is not written as MySQL "
            "computes it there. Split or simplify the expression."
        )
    return untranslated, misformatted, issues


def _recursive_branches(cte: exp.Expression) -> "tuple[list[exp.Select], list[exp.Select]]":
    """The SELECTs of a recursive CTE that come before the first one reading it, and the rest
    (none for a CTE that is not recursive)."""
    recursive = isinstance(cte.parent, exp.With) and cte.parent.args.get("recursive")
    if not recursive or not isinstance(cte.this, exp.SetOperation):
        return [], []
    branches = _output_queries(cte.this)
    first = next((
        i for i, branch in enumerate(branches)
        if any(_cte_named(table) is cte for table in branch.find_all(exp.Table))
    ), len(branches))
    return branches[:first], branches[first:]


def _output_queries(tree: exp.Expression) -> "list[exp.Select]":
    """The SELECTs whose rows a statement returns: itself, or each branch of a UNION (a
    chain of thousands, walked without recursion)."""
    found: list = []
    pending = [tree]
    while pending:
        node = pending.pop()
        if isinstance(node, exp.Subquery):
            pending.append(node.this)
        elif isinstance(node, exp.Select):
            found.append(node)
        elif isinstance(node, exp.SetOperation):
            pending += [node.expression, node.this]
    return found


def unquote_json_extracts(tree: exp.Expression) -> None:
    """MySQL's ``->>`` -- which MySQL stores in a view as json_unquote(json_extract(...)) --
    as PostgreSQL's scalar extraction (:class:`exp.JSONExtractScalar`, written out by
    :func:`_rewrite_mysql_calls`): JSON_UNQUOTE(JSON_EXTRACT(col, '$.k')) means the value as
    unquoted text. Only over one path Aurora DSQL can follow as MySQL does
    (:func:`_json_path_steps`): with more, JSON_EXTRACT returns an array of them, and the
    JSON_UNQUOTE is left (and reported) -- as is a ``->>`` a statement writes over any other
    path, written back as JSON_UNQUOTE(JSON_EXTRACT(...))."""
    for node in list(tree.find_all(exp.Anonymous, exp.JSONExtractScalar)):
        if isinstance(node, exp.JSONExtractScalar):
            if not _json_path_steps(node.expression):
                node.replace(exp.Anonymous(
                    this="JSON_UNQUOTE",
                    expressions=[exp.JSONExtract(this=node.this, expression=_json_path_text(node.expression))],
                ))
            continue
        if (node.name or "").upper() != "JSON_UNQUOTE" or len(node.expressions) != 1:
            continue
        inner = node.expressions[0]
        if isinstance(inner, exp.JSONExtract) and not inner.expressions and _json_path_steps(inner.expression):
            node.replace(exp.JSONExtractScalar(this=inner.this, expression=inner.expression))


# How many [0] steps a followed JSON path may hold: each tests the value's type, holding the
# value three times, so the expression grows 3^n with them.
_MAX_ZERO_STEPS = 3


def _json_path_steps(path: Optional[exp.Expression]) -> "Optional[list]":
    """The steps of a literal MySQL JSON path of member names and array indexes -- '$.a',
    '$.a[0]', '$."k y"' -- as names (str) and indexes (int), else None: the whole document
    ('$'), a wildcard, last, a range, a negative index, a path read at run time, or more
    than three [0] steps (each written with a test of the value's type, which holds the
    value three times: three copies per [0])."""
    if not isinstance(path, exp.JSONPath):
        return None
    parts = path.expressions
    if len(parts) < 2 or not isinstance(parts[0], exp.JSONPathRoot):
        return None
    steps: list = []
    for part in parts[1:]:
        step = part.this
        if isinstance(part, exp.JSONPathKey) and isinstance(step, str):
            steps.append(step)
        elif isinstance(part, exp.JSONPathSubscript) and type(step) is int and step >= 0:
            steps.append(step)
        else:
            return None
    return steps if sum(1 for step in steps if step == 0 and type(step) is int) <= _MAX_ZERO_STEPS else None


def _json_path_text(path: exp.Expression) -> exp.Expression:
    """A JSON path as MySQL's own text (a literal, which any engine can render), when sqlglot
    parsed it; any other path as it is."""
    if isinstance(path, exp.JSONPath):
        return exp.Literal.string(path.sql(dialect=_MySqlViewDialect)[1:-1].replace("''", "'"))
    return path


def _json_path(steps: "Sequence[Any]") -> exp.JSONPath:
    """The :class:`exp.JSONPath` of member names and array indexes."""
    return exp.JSONPath(expressions=[exp.JSONPathRoot()] + [
        exp.JSONPathKey(this=step) if isinstance(step, str) else exp.JSONPathSubscript(this=step)
        for step in steps
    ])


def _zone_clock(zone: SourceZone, instant: Optional[exp.Expression] = None) -> exp.Expression:
    """The source zone's wall clock as a node, :meth:`SourceZone.clock_sql`'s expression: an
    instant (the current one, CURRENT_TIMESTAMP, by default) at the zone's name -- or, for a
    fixed offset, its UTC wall clock plus the offset (a zone NAME '+09:00' reads with the
    POSIX sign, UTC-9). Parenthesized, so it stands where a LOCALTIMESTAMP stood whatever
    binds around it, and marked (:data:`_ZONE_CLOCK`)."""
    instant = instant if instant is not None else exp.CurrentTimestamp()
    if zone.kind == "offset":
        clock = exp.Paren(this=exp.Add(
            this=exp.Paren(this=exp.AtTimeZone(this=instant, zone=exp.Literal.string("UTC"))),
            expression=exp.Interval(this=exp.Literal.string(zone.zone)),
        ))
    else:
        clock = exp.Paren(this=exp.AtTimeZone(this=instant, zone=exp.Literal.string(zone.zone)))
    clock.meta[_ZONE_CLOCK] = True
    return clock


def _zone_instant(zone: SourceZone, wall: exp.Expression, kind: str) -> exp.Expression:
    """The instant a wall clock of the source zone names (G157), the inverse of
    :func:`_zone_clock`: ``(wall) AT TIME ZONE 'zone'``, or for a fixed offset ``((wall) -
    INTERVAL 'offset') AT TIME ZONE 'UTC'`` -- a date (``kind`` 'date') at its midnight.
    PostgreSQL makes that conversion in the session's TimeZone where a timestamp meets a
    timestamptz; this makes it in the zone MySQL compared them in, whatever the session's."""
    if kind == "date":
        wall = exp.Cast(this=wall, to=exp.DataType.build("TIMESTAMP"))
    held = wall if isinstance(wall, exp.Paren) else exp.Paren(this=wall)
    if zone.kind == "offset":
        held = exp.Paren(this=exp.Sub(
            this=held, expression=exp.Interval(this=exp.Literal.string(zone.zone))
        ))
        return exp.Paren(this=exp.AtTimeZone(this=held, zone=exp.Literal.string("UTC")))
    return exp.Paren(this=exp.AtTimeZone(this=held, zone=exp.Literal.string(zone.zone)))


def _utc_clock_kind(node: exp.Expression) -> Optional[str]:
    """'date' / 'time' / 'timestamp' for MySQL's UTC_DATE / UTC_TIME / UTC_TIMESTAMP -- a
    call, or the bare word a statement may write (sqlglot reads that as a column)."""
    for name, kind in (("UtcDate", "date"), ("UtcTime", "time"), ("UtcTimestamp", "timestamp")):
        cls = getattr(exp, name, None)
        if cls is not None and isinstance(node, cls):
            return kind
    if (
        isinstance(node, exp.Column)
        and not node.table
        and isinstance(node.this, exp.Identifier)
        and not node.this.quoted
    ):
        return {"utc_date": "date", "utc_time": "time", "utc_timestamp": "timestamp"}.get(node.name.lower())
    return None


def _is_date_literal(node: exp.Expression) -> bool:
    """A string literal MySQL reads as a DATE (no time part): with separators
    ('2024-01-31', '24/1/31'), or MySQL's compact 'YYYYMMDD' (which PostgreSQL reads as
    that date too)."""
    return isinstance(node, exp.Literal) and node.is_string and bool(
        re.fullmatch(
            r"\s*(?:\d{2,4}[-/.]\d{1,2}[-/.]\d{1,2}|\d{4}(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01]))\s*", node.name
        )
    )


def _is_datetime_literal(node: exp.Expression) -> bool:
    """A string literal MySQL reads as a DATE or a DATETIME."""
    return _is_date_literal(node) or isinstance(node, exp.Literal) and node.is_string and bool(
        re.fullmatch(
            r"\s*\d{2,4}[-/.]\d{1,2}[-/.]\d{1,2}(?:[ T]\d{1,2}:\d{1,2}(?::\d{1,2}(?:\.\d{1,6})?)?)?\s*",
            node.name,
        )
    )


def _is_time_literal(node: exp.Expression) -> bool:
    """A string literal MySQL reads as a TIME of the day: 'hh:mm[:ss[.ffffff]]'."""
    return isinstance(node, exp.Literal) and node.is_string and bool(
        re.fullmatch(r"\s*\d{1,2}:\d{1,2}(?::\d{1,2}(?:\.\d{1,6})?)?\s*", node.name)
    )


def _four_digit_year(node: exp.Literal) -> exp.Literal:
    """A date string with a two-digit year written with four, as MySQL reads it (00-69 are
    2000-2069, 70-99 1970-1999): PostgreSQL refuses '24-01-31'."""
    match = re.fullmatch(r"(\s*)(\d{2})([-/.].*)", node.name, flags=re.DOTALL)
    if match is None:
        return node
    year = int(match.group(2))
    return exp.Literal.string(f"{match.group(1)}{year + (2000 if year < 70 else 1900)}{match.group(3)}")


def rewrite_mysql_expressions(
    tree: exp.Expression,
    column_types: "Sequence[tuple[str, Sequence[tuple[str, str]]]]" = (),
    *,
    inline_having: "Optional[Callable[[], None]]" = None,
    rounds_conditions: bool = False,
    primary_keys: "Sequence[TableKey]" = (),
) -> "tuple[list[str], list[str], list[str]]":
    """:func:`_rewrite_mysql_calls` over a statement the Query Converter read (with
    :data:`MYSQL_EXPRESSION_DIALECT`): the same MySQL semantics a view gets, with
    ``column_types`` (:func:`table_type_index` entries of the Evaluation inventory) typing
    its columns -- a table it writes without a schema by its name alone. ``inline_having``
    writes the HAVING's output names in, before the conditions are read;
    ``rounds_conditions``: :func:`mysql_rounds_conditions`; ``primary_keys``: the entries of
    :func:`primary_key_index`, which tell what a GROUP BY lets the query read."""
    return _rewrite_mysql_calls(
        tree,
        _column_type_resolver(column_types, bare_names=True, primary_keys=primary_keys),
        inline_having=inline_having,
        rounds_conditions=rounds_conditions,
    )


MYSQL_EXPRESSION_DIALECT = _MySqlViewDialect


def _mysql_select_options(select: exp.Expression) -> "list[str]":
    """MySQL's SELECT options a view stores (select straight_join high_priority ..., FROM
    `t` PARTITION (`p0`)), which Aurora DSQL has no syntax for: the modifiers left out, in
    place -- they steer MySQL's optimizer and result buffering, not the rows -- and what is
    not the same reported: SQL_CALC_FOUND_ROWS left out, a PARTITION selection left as
    written. A view only: a Query Converter statement loses its modifiers before it is
    parsed, and what sqlglot reads as one there is a backquoted column (SELECT
    `high_priority` FROM t), which must stay."""
    notes: list[str] = []
    found_rows = False
    for node in select.find_all(exp.Select):
        modifiers = node.args.get("operation_modifiers") or []
        found_rows = found_rows or any(m.name.upper() == "SQL_CALC_FOUND_ROWS" for m in modifiers)
        node.set("operation_modifiers", None)
    if found_rows:
        notes.append(
            "SQL_CALC_FOUND_ROWS is MySQL-only and left out: the view returns the same rows. The "
            "FOUND_ROWS() an application reads after it -- how many rows there would be without "
            "the LIMIT -- has no Aurora DSQL form: count them with a separate SELECT COUNT(*) "
            "instead."
        )
    named = ", ".join(dict.fromkeys(
        f"{t.name} {t.args['partition'].sql(dialect=_MySqlViewDialect)}"
        for t in select.find_all(exp.Table)
        if t.args.get("partition")
    ))
    if named:
        notes.append(
            f"{named} is MySQL-only and left as written, so the CREATE VIEW fails on Aurora "
            "DSQL, which has no partitions. MySQL reads only the rows of the partitions named, "
            "so leaving it out takes in the whole table: put the partitions' bounds -- what the "
            "table is partitioned by -- in the view's WHERE instead."
        )
    return notes


# A MySQL view's trailing WITH [CASCADED | LOCAL] CHECK OPTION (SHOW CREATE VIEW writes
# one of the two; a bare WITH CHECK OPTION is CASCADED). sqlglot cannot read it: the whole
# definition fell back to a raw command, which was emitted inside a CREATE VIEW and graded
# AUTO, and failed at Apply. It is taken off before the body is parsed.
_MYSQL_CHECK_OPTION_RE = re.compile(
    r"\s+WITH\s+(?:(CASCADED|LOCAL)\s+)?CHECK\s+OPTION\s*;?\s*$", re.IGNORECASE
)


def view_check_option_note(kind: str, *, over_view: bool = False) -> str:
    """The view note for a MySQL ``WITH {kind} CHECK OPTION`` left out because Aurora DSQL
    cannot write through the converted view (:func:`_mysql_view_writable_through`) --
    ``over_view``: its own body is one it can write through, but the view that body reads is
    not (:func:`mysql_view_index`)."""
    why = (
        "Aurora DSQL writes through a view over another view only where it can write "
        "through that view too, and the view this one reads is not one it can write through "
        "(a join, DISTINCT, GROUP BY, an aggregate, no column read straight from a table, or "
        "a view over one of those)"
        if over_view
        else "Aurora DSQL accepts a check option only on a view it can write through -- one "
        "table in FROM, at least one column read straight from it, and no join, DISTINCT, "
        "GROUP BY, HAVING, LIMIT, set operation, aggregate or window function -- and this "
        "view is not one"
    )
    return (
        "MySQL checks each INSERT and UPDATE through this view against its WHERE clause "
        f"(WITH {kind} CHECK OPTION). {why}, so the clause is left out and on Aurora DSQL "
        "the view is read-only: write to its tables instead, and check the rule in the "
        "application where it matters."
    )


def _view_column_collision_note(names: "Sequence[str]") -> Optional[str]:
    """The view note for a MySQL view column list with names that agree in their first 63
    bytes, or ``None``. Aurora DSQL stores each name cut to 63 bytes (on a character
    boundary, :func:`~dsql_migrator.core.pg_names.pg_stored_name`), as it does a table's
    columns (the converter's ``_identifier_length_warning``), so two such names become one
    and the CREATE VIEW is refused (42701). Unlike a table's columns, which the load writes
    by their source names, a view's are renamed in its target DDL."""
    first: dict[str, str] = {}
    collisions: list[str] = []
    for name in names:
        stored = pg_stored_name(name)
        if stored in first and first[stored] != name:
            collisions.append(f"{first[stored]} / {name}")
        else:
            first.setdefault(stored, name)
    if not collisions:
        return None
    return (
        "PostgreSQL/Aurora DSQL limit identifiers to 63 bytes (MySQL allows 64 characters, "
        "and UTF-8 uses more bytes). This view's column list has names that collide after "
        f"truncation to 63 bytes ({'; '.join(collisions)}), so the CREATE VIEW is refused "
        '("column specified more than once"). Rename them in the view\'s target DDL so they '
        "differ within their first 63 bytes, and read the view by the new names."
    )


def _mysql_view_writable_through(select: exp.Expression) -> bool:
    """Whether Aurora DSQL can write through the converted view, so that it takes a check
    option: Aurora DSQL refuses one on any other view (0A000 "WITH CHECK OPTION is supported
    only on automatically updatable views", live-probed on a join and on a view with no
    plain column). A top-level SELECT with no WITH, one table in FROM and no join, nothing
    MySQL would materialize (:func:`_mysql_materializes`: DISTINCT, GROUP BY, HAVING, LIMIT,
    an aggregate or window of its own), and at least one output read straight from a
    column. Judged on the converted body, as it is created; a view over a view is writable
    through only where that view is too (:func:`mysql_view_index`), which PostgreSQL does
    not check at the CREATE."""
    if not isinstance(select, exp.Select):
        return False
    if select.args.get("with_") or select.args.get("with") or select.args.get("joins"):
        return False
    source = select.args.get("from_") or select.args.get("from")
    table = source.this if source is not None else None
    if not isinstance(table, exp.Table) or not isinstance(table.this, exp.Identifier):
        return False
    if _mysql_materializes(select):
        return False
    return any(
        isinstance(item, (exp.Column, exp.Star))
        or (isinstance(item, exp.Alias) and isinstance(item.this, exp.Column))
        for item in select.expressions
    )


def _mysql_view_from_name(select: exp.Select) -> str:
    """The inventory name (`db`.`name`) of the one table a view
    :func:`_mysql_view_writable_through` reads, which may be another view."""
    table = (select.args.get("from_") or select.args.get("from")).this
    return f"{table.db}.{table.name}" if table.db else table.name


def rewrite_unsupported_lock_strength(lock: exp.Lock) -> Optional[str]:
    """A row lock Aurora DSQL does not support written ``FOR UPDATE``, in place: ``FOR
    SHARE`` (MySQL's ``LOCK IN SHARE MODE``) and ``FOR NO KEY UPDATE``, which it refuses
    (0A000), where ``FOR UPDATE`` checks the same rows and more. The clause it was --
    ``"FOR SHARE"`` / ``"FOR NO KEY UPDATE"`` -- or ``None`` for ``FOR UPDATE`` and ``FOR
    KEY SHARE``, which Aurora DSQL runs and which are kept. Its ``OF`` list, ``NOWAIT`` and
    ``SKIP LOCKED`` are kept. The Query Converter uses it."""
    update, key = bool(lock.args.get("update")), bool(lock.args.get("key"))
    if update != key:  # FOR UPDATE (update, no key) and FOR KEY SHARE (key, no update)
        return None
    was = "FOR NO KEY UPDATE" if update else "FOR SHARE"
    lock.set("update", True)
    lock.set("key", None)
    return was


# --- Row locks PostgreSQL, and so Aurora DSQL, refuses as written ------------------------
# MySQL takes each lock below; PostgreSQL's locking rules, which Aurora DSQL follows, refuse
# it (0A000). The Query Converter's ROW_LOCK_REFUSED note reads this check.


def _locked_query(lock: exp.Lock) -> exp.Expression:
    """The query a lock clause is on: its parent, a parenthesized query's inner one."""
    query = lock.parent
    while isinstance(query, exp.Subquery):
        query = query.this
    return query


def _in_set_operation(lock: exp.Lock) -> bool:
    """Whether ``lock`` is on a set operation, or on an arm of one -- sqlglot hangs the
    FOR UPDATE that ends ``... UNION SELECT ... FOR UPDATE`` on the last arm, and an arm may
    be parenthesized (``(SELECT ... FOR UPDATE) UNION ...``)."""
    if isinstance(_locked_query(lock), exp.SetOperation):
        return True
    node = lock.parent
    while isinstance(node.parent, exp.Subquery) and not node.parent.alias:
        node = node.parent
    return isinstance(node.parent, exp.SetOperation)


def _aggregates_rows(select: exp.Select) -> bool:
    """Whether PostgreSQL refuses a row lock on ``select`` for what its own level computes:
    GROUP BY, HAVING, DISTINCT, an aggregate (in its output, HAVING or ORDER BY) or a window
    function -- not one in a nested query, which PostgreSQL allows."""
    if any(select.args.get(key) for key in ("group", "having", "distinct")):
        return True
    for node in select.walk(prune=lambda n: n is not select and isinstance(n, exp.Query)):
        if isinstance(node, (exp.AggFunc, exp.Window)) or (
            isinstance(node, exp.Anonymous) and (node.name or "").upper() in _ANONYMOUS_AGGREGATES
        ):
            return True
    return False


class _FromItem(NamedTuple):
    """One entry of a FROM clause as PostgreSQL's join tree has it: a leaf (``node``: a
    table, a derived table, a LATERAL) or a join (``head``: its first item; ``joins``: each
    JOIN with the item it joins) -- a parenthesized one, or a SELECT's own FROM and JOINs."""

    node: Optional[exp.Expression]
    head: Optional["_FromItem"]
    joins: "tuple[tuple[exp.Join, _FromItem], ...]"


def _joined(joins: "Iterable[exp.Join]") -> "tuple[tuple[exp.Join, _FromItem], ...]":
    return tuple((join, _from_item(join.this)) for join in joins)


def _from_item(node: exp.Expression, *, bare: bool = False) -> _FromItem:
    """``node`` (a FROM or JOIN target) as a :class:`_FromItem`. sqlglot hangs a
    parenthesized join's JOINs on its first table (``(b JOIN c ON ...)``: the table b, with
    joins), or, when that first item is a parenthesized join itself, on the unaliased
    Subquery around it (``((a JOIN b ON ...) LEFT JOIN c ON ...)``, as MySQL writes a view's
    joins); each further pair of parentheses is an unaliased Subquery with none. ``bare``:
    ``node`` is such a first table, read without the JOINs hung on it."""
    while not bare:
        if isinstance(node, exp.Subquery) and not node.alias:
            joins = node.args.get("joins") or []
            if joins:
                return _FromItem(None, _from_item(node.this), _joined(joins))
            if isinstance(node.this, (exp.Table, exp.Subquery)):
                node = node.this
                continue
        elif isinstance(node, exp.Table) and node.args.get("joins"):
            return _FromItem(None, _from_item(node, bare=True), _joined(node.args["joins"]))
        break
    return _FromItem(node, None, ())


def _select_from(select: exp.Select) -> Optional[_FromItem]:
    """``select``'s FROM and JOINs as one join (:class:`_FromItem`), or ``None``."""
    source = select.args.get("from_") or select.args.get("from")
    if source is None:
        return None
    return _FromItem(None, _from_item(source.this), _joined(select.args.get("joins") or []))


def _leaves(item: _FromItem) -> "list[exp.Expression]":
    """The tables, derived tables and LATERALs of ``item``, in FROM order, at any depth."""
    if item.head is None:
        return [item.node]
    found = _leaves(item.head)
    for _join, joined in item.joins:
        found.extend(_leaves(joined))
    return found


def _item_names(item: _FromItem) -> "list[str]":
    """The names ``item``'s leaves are referred to by: a table's or a derived table's alias,
    else the table's name."""
    return [leaf.alias_or_name for leaf in _leaves(item) if leaf.alias_or_name]


def _of_names(item: Optional[_FromItem]) -> "dict[str, str]":
    """How an OF list writes each name :func:`_item_names` gives ``item``'s leaves, for
    PostgreSQL to read the name the converted SQL gives it: unquoted as written (both fold
    it), quoted only where bare would read another name (``"end"``, ``"End"``)."""
    found: dict[str, str] = {}
    for leaf in _leaves(item) if item is not None else ():
        alias = leaf.args.get("alias")
        if isinstance(alias, exp.TableAlias) and alias.name:
            ident = alias.this
        else:
            ident = leaf.this if isinstance(leaf, exp.Table) else None
        name = leaf.alias_or_name
        if name:
            quoted = isinstance(ident, exp.Identifier) and ident.quoted
            found.setdefault(name, pg_quote_if_needed(name) if quoted else name)
    return found


def _derived_query(source: exp.Expression) -> Optional[exp.Expression]:
    """The query of a derived table in FROM -- an aliased subquery, or ``LATERAL`` over a
    subquery (``JOIN LATERAL (SELECT ...) AS s``, which sqlglot parses as an
    :class:`~sqlglot.exp.Lateral` that carries the alias) -- else ``None``."""
    if isinstance(source, exp.Lateral) and isinstance(source.this, exp.Subquery):
        inner = source.this
    elif isinstance(source, exp.Subquery) and source.alias:
        inner = source.this
    else:
        return None
    while isinstance(inner, exp.Subquery):
        inner = inner.this
    return inner


def _cte_names(select: exp.Select, item: _FromItem) -> "set[str]":
    """The names (lowercased) of ``item``'s leaves that read a WITH query -- ``select``'s own
    or an enclosing query's. PostgreSQL locks none without an OF list, and refuses an OF list
    that names one (0A000 "cannot be applied to a WITH query"), so none is a table to lock."""
    visible: set[str] = set()
    node: Optional[exp.Expression] = select
    while node is not None:
        if isinstance(node, exp.Query):
            with_ = node.args.get("with_") or node.args.get("with")
            for cte in getattr(with_, "expressions", None) or ():
                if cte.alias:
                    visible.add(cte.alias.lower())
        node = node.parent
    return {
        leaf.alias_or_name.lower()
        for leaf in _leaves(item)
        if isinstance(leaf, exp.Table)
        and not leaf.args.get("db")
        and leaf.name.lower() in visible
        and leaf.alias_or_name
    }


def _refused_derived(select: exp.Select, locked: "frozenset[str]") -> "list[str]":
    """The aliases of the derived tables in ``select``'s FROM -- in a parenthesized join too,
    at any depth -- that PostgreSQL would lock (every one without an OF list, else those the
    OF list names, ``locked``) and refuses to: a set operation, one that aggregates its rows,
    one with a table on the nullable side of an outer join, or one over such a derived table
    itself (a lock pushed down into a derived table locks all its FROM)."""
    item = _select_from(select)
    refused: list[str] = []
    for leaf in _leaves(item) if item is not None else ():
        inner = _derived_query(leaf)
        if inner is None:
            continue
        if locked and leaf.alias.lower() not in locked:
            continue
        if isinstance(inner, exp.SetOperation) or (
            isinstance(inner, exp.Select)
            and (
                _aggregates_rows(inner)
                or _refused_derived(inner, frozenset())
                or _nullable_sources(inner)[0]
            )
        ):
            refused.append(leaf.alias)
    return refused


# The values that are NULL when any value they are made of is (PostgreSQL's strict operators
# and functions), as the converted tree holds them: the probe-verified + - * / %, unary -,
# ||, CAST, LOWER, UPPER, ABS, LENGTH, SUBSTRING, EXTRACT, ROUND, the comparisons, LIKE and
# ILIKE (live, Aurora DSQL, 2026-12-19), and what the converter writes for them: TsOrDsToDate
# and TsOrDsToTimestamp are written CAST(...), and MySQL's / over a DECIMAL or two literals
# (DIV(x * 1000000000, NULLIF(y, 0)) * 0.000000001) and its DIV (DIV(x, y)) are written with
# PostgreSQL's div(numeric, numeric), strict like every built-in numeric function. A NOT
# inside a value (MySQL's !x = 0, written CAST(NOT (x <> 0) AS INT) = 0) and the bit
# operators & | # << >> ~ are strict as the arithmetic is (PostgreSQL 16, 2026-12-22). So are
# TRIM / LTRIM / RTRIM, the regular expression match ~ / ~* (REGEXP, REGEXP_LIKE) and DATE_ADD /
# DATE_SUB, written x + / - INTERVAL ... (live, Aurora DSQL, 2026-12-20 and 2026-12-22: a lock
# through each was accepted, and through TRIM(NULL) = b.s refused). A function neither probe
# list names is taken as not strict: a wrong "accepted" fails with 0A000, a wrong "refused"
# only adds a rewrite to SQL that is kept as written. Not COALESCE, NULLIF, CASE, GREATEST,
# LEAST, CONCAT_WS, IS [NOT] DISTINCT FROM (MySQL's <=>) or LOCATE with a start (written as a
# CASE): each can be non-NULL over a NULL.
_STRICT_VALUES = (
    exp.Paren, exp.Cast, exp.TsOrDsToDate, exp.TsOrDsToTimestamp, exp.Add, exp.Sub, exp.Mul,
    exp.Div, exp.IntDiv, exp.Mod, exp.Neg, exp.DPipe, exp.Lower, exp.Upper, exp.Abs,
    exp.Not, exp.BitwiseAnd, exp.BitwiseOr, exp.BitwiseXor, exp.BitwiseLeftShift,
    exp.BitwiseRightShift, exp.BitwiseNot,
    exp.Length, exp.Substring, exp.Extract, exp.Round, exp.EQ, exp.NEQ, exp.GT, exp.GTE,
    exp.LT, exp.LTE, exp.Like, exp.ILike,
    exp.Trim, exp.RegexpLike, exp.RegexpILike, exp.DateAdd, exp.DateSub,
)
# The converter writes MySQL's LENGTH as OCTET_LENGTH(...) and CHAR_LENGTH as LENGTH(...).
_STRICT_ANONYMOUS = frozenset({"LENGTH", "OCTET_LENGTH"})


def _quantified(node: exp.Expression) -> "Optional[exp.Expression]":
    """The ``ANY`` / ``SOME`` or ``ALL`` over a subquery that the comparison ``node``
    compares with (``x = ANY (SELECT ...)``), else ``None``."""
    if isinstance(node, _COMPARISONS):
        for operand in (node.this, node.expression):
            if isinstance(operand, (exp.Any, exp.All)) and isinstance(operand.this, exp.Query):
                return operand
    return None


def _strict_node(node: Optional[exp.Expression]) -> bool:
    """Whether ``node`` is a strict operator or function: :data:`_STRICT_VALUES`, a CONCAT
    written ``||`` (one that does not coalesce its NULLs; CONCAT_WS, a subclass, is not
    strict), and the LENGTH and OCTET_LENGTH the converter writes."""
    return (
        isinstance(node, _STRICT_VALUES)
        or (type(node) is exp.Concat and not node.args.get("coalesce"))
        or (isinstance(node, exp.Anonymous) and node.name.upper() in _STRICT_ANONYMOUS)
    )


def _number(node: Optional[exp.Expression]) -> "Optional[decimal.Decimal]":
    """The value of a number written as a literal (in parentheses too), else ``None``."""
    while isinstance(node, exp.Paren):
        node = node.this
    if isinstance(node, exp.Literal) and not node.is_string:
        try:
            return decimal.Decimal(node.this)
        except decimal.InvalidOperation:
            return None
    return None


def _null_constant(node: Optional[exp.Expression]) -> bool:
    """Whether PostgreSQL folds the value ``node`` to a NULL constant before it looks at the
    joins (eval_const_expressions runs before reduce_outer_joins): NULL, NULLIF of two equal
    numbers or of a NULL constant and a number (MySQL's modulo or DIV by 0 or NULL is
    written NULLIF(0, 0) or NULLIF(NULL, 0)), MySQL's division by 0 or NULL (written
    / NULLIF(divisor, 0), or DIV(..., NULLIF(divisor, 0)) over a DECIMAL or two literals), and
    a strict operator or function over one of them, whatever its other arguments are. Such a
    value is NULL for every row, so it needs no table's row to be non-NULL:
    ``b.x + NULL = 1`` and ``b.x = 10 / 0`` leave an outer join outer."""
    if isinstance(node, exp.Null):
        return True
    if isinstance(node, exp.Nullif):
        # PostgreSQL folds NULLIF(NULL, y) to NULL whatever y is, and NULLIF(x, NULL) to x
        # ("if either argument is NULL they can't be equal"; live: b.x = NULLIF(NULL, a.y)
        # leaves the join outer).
        if _null_constant(node.this):
            return True
        value = _number(node.this)
        return value is not None and value == _number(node.expression)
    if isinstance(node, exp.Div) and node.args.get("safe"):
        divisor = node.expression
        return _number(divisor) == 0 or _null_constant(divisor) or _null_constant(node.this)
    return _strict_node(node) and any(_null_constant(arg) for arg in node.iter_expressions())


def _strict_value_rels(node: Optional[exp.Expression]) -> "set[str]":
    """The tables (lowercased qualifiers) whose NULL row makes the value ``node`` NULL: a
    qualified column's table (an unqualified column could be any table's), and over a strict
    operator or function (:func:`_strict_node`) the union over its arguments -- the List
    branch of PostgreSQL's find_nonnullable_rels_walker. Anything else counts for no table:
    another function, a subquery, an AND or OR inside a value, a comparison with ``ANY`` or
    ``ALL (SELECT ...)``, and a value PostgreSQL folds to NULL (:func:`_null_constant`). A
    division's divisor counts only when the division is not MySQL's NULL-on-zero one, whose
    divisor is written NULLIF(divisor, 0), which PostgreSQL does not count."""
    if isinstance(node, exp.Column):
        return {node.table.lower()} if node.table else set()
    if _null_constant(node) or _quantified(node) is not None:
        return set()
    if isinstance(node, exp.Div) and node.args.get("safe"):
        return _strict_value_rels(node.this)
    if isinstance(node, exp.Nullif) and _null_constant(node.expression):
        return _strict_value_rels(node.this)  # NULLIF(x, NULL) is folded to x
    if _strict_node(node):
        return set().union(*(_strict_value_rels(arg) for arg in node.iter_expressions()))
    return set()


def _in_list_arms(condition: exp.In) -> "list[tuple[bool, set[str]]]":
    """The comparisons PostgreSQL's transformAExprIn writes for ``x IN (list)``, OR'ed (AND'ed
    for NOT IN), as ``(folds_to_null, tables)``. Items that hold no column become one
    ``x = ANY (ARRAY[...])`` when there are more than one of them, strict on x; every other
    item gets its own comparison, NULL when the item (or x) is a NULL constant: ``x IN (NULL)``
    is ``x = NULL``, ``x IN (y, NULL)`` is ``x = y OR x = NULL``."""
    value = condition.this
    value_null = _null_constant(value)
    rels = set() if value_null else _strict_value_rels(value)
    items = condition.expressions
    constants = [item for item in items if item.find(exp.Column) is None]
    arms = []
    if len(constants) > 1:
        arms.append((value_null, rels))
        items = [item for item in items if item.find(exp.Column) is not None]
    for item in items:
        null = value_null or _null_constant(item)
        arms.append((null, set() if null else rels))
    return arms


def _false_in_where(condition: Optional[exp.Expression], negated: bool = False) -> bool:
    """Whether PostgreSQL reduces the WHERE or ON ``condition`` to a FALSE or NULL constant
    before it looks at the joins. eval_const_expressions folds a strict operator over a NULL
    constant to NULL (:func:`_null_constant`), and canonicalize_qual then treats a NULL in a
    WHERE or ON clause's AND / OR tree as FALSE: an OR drops it and an AND becomes FALSE. A
    constant needs no table's row, so ``b.x BETWEEN NULL AND 2`` (``b.x >= NULL AND b.x <=
    2``) leaves an outer join outer, while ``b.x NOT BETWEEN NULL AND 2`` (``b.x < NULL OR
    b.x > 2``) is ``b.x > 2`` (live, Aurora DSQL, 2026-12-20)."""
    if isinstance(condition, exp.Paren):
        return _false_in_where(condition.this, negated)
    if isinstance(condition, exp.Not):
        return _false_in_where(condition.this, not negated)
    if isinstance(condition, exp.Null):
        return True
    if isinstance(condition, exp.Boolean):
        return condition.this == negated  # FALSE, or NOT TRUE
    if isinstance(condition, (exp.And, exp.Or)):
        sides = (_false_in_where(condition.left, negated), _false_in_where(condition.right, negated))
        return any(sides) if isinstance(condition, exp.And) != negated else all(sides)
    if isinstance(condition, exp.Between):
        sides = [
            _null_constant(condition.this) or _null_constant(condition.args.get(bound))
            for bound in ("low", "high")
        ]
        return all(sides) if negated else any(sides)
    if isinstance(condition, exp.In) and condition.args.get("query") is None:
        nulls = [null for null, _rels in _in_list_arms(condition)]
        return bool(nulls) and (any(nulls) if negated else all(nulls))
    return _null_constant(condition)


def _strict_rels(
    condition: Optional[exp.Expression],
    top: bool = True,
    negated: bool = False,
    sublinks: bool = False,
) -> "set[str]":
    """The tables (lowercased qualifiers) a WHERE or ON ``condition`` is never true for when
    their row is NULL -- PostgreSQL's find_nonnullable_rels, narrowed to what is cheap to
    tell. It runs after PostgreSQL has pushed each NOT down (eval_const_expressions'
    negate_clause), which this mirrors with ``negated`` (an odd number of NOTs above):
    NOT (x AND y) is NOT x OR NOT y, NOT (x OR y) is NOT x AND NOT y, NOT (x IS NULL) is
    x IS NOT NULL, and a negated comparison is its negator, as strict. A test is never true
    for the NULL row of a table that a value it tests needs (:func:`_strict_value_rels`: a
    qualified column, through arithmetic and the strict functions of :data:`_STRICT_VALUES`
    too), so it counts for that table: a comparison, LIKE, ILIKE, BETWEEN, a qualified
    column itself, IN on its left operand (unless PostgreSQL writes the list as one
    comparison per item and an item is a NULL constant: ``x IN (NULL)`` is ``x = NULL``),
    and IS NOT NULL, IS TRUE, IS FALSE, IN (SELECT ...) and ANY (SELECT ...) only at the
    top level and not negated. The union over an AND at the top level, else the
    intersection (an OR, or an AND below the top, is NULL only when every arm is). With
    ``sublinks`` (a WHERE, or an ON of a join written inner), an EXISTS in the top-level AND,
    not negated, is the semi-join PostgreSQL's pull_up_sublinks makes of it, which counts
    for the tables its condition needs (:func:`_exists_rels`). Anything else (COALESCE,
    NULLIF, CASE, IS NULL, IS NOT TRUE, ALL (SELECT ...), another EXISTS, an unqualified
    column, a value PostgreSQL folds to NULL) counts for no table, so an outer join it reads
    stays outer."""
    if isinstance(condition, exp.Paren):
        return _strict_rels(condition.this, top, negated, sublinks)
    if isinstance(condition, exp.Not):
        return _strict_rels(condition.this, top, not negated)  # NOT EXISTS: an anti-join
    if isinstance(condition, exp.Exists):
        return _exists_rels(condition) if sublinks and top and not negated else set()
    if isinstance(condition, (exp.And, exp.Or)):
        conjunction = isinstance(condition, exp.And) != negated
        sides = [condition.left, condition.right]
        if top:
            # A FALSE or NULL arm makes an AND FALSE and drops out of an OR
            # (:func:`_false_in_where`).
            kept = [side for side in sides if not _false_in_where(side, negated)]
            if (conjunction and len(kept) < 2) or not kept:
                return set()
            sides = kept
        keep = sublinks and conjunction and not negated  # an EXISTS under an OR stays put
        rels = [_strict_rels(side, top, negated, keep) for side in sides]
        return set().union(*rels) if conjunction and top else set.intersection(*rels)
    if isinstance(condition, exp.Is) and isinstance(condition.expression, exp.Null):
        return _strict_value_rels(condition.this) if negated and top else set()  # IS NOT NULL
    if isinstance(condition, exp.Is) and isinstance(condition.expression, exp.Boolean):
        # x IS TRUE / IS FALSE is false for a NULL x; negated (IS NOT TRUE), it is true.
        return _strict_value_rels(condition.this) if top and not negated else set()
    if isinstance(condition, exp.Column):
        return _strict_value_rels(condition)
    if isinstance(condition, exp.In):
        if condition.args.get("query") is not None:
            # x IN (SELECT ...) is a semi-join on x; NOT x IN (SELECT ...) is true for a NULL
            # x when the subquery returns no row.
            return _strict_value_rels(condition.this) if top and not negated else set()
        # x IN (list) is an OR of comparisons (NOT IN: an AND), one x = ANY (ARRAY[...]) for
        # the items that hold no column when there are several (:func:`_in_list_arms`). A
        # NULL arm drops out of the OR and makes the AND FALSE (:func:`_false_in_where`).
        arms = _in_list_arms(condition)
        if not top:
            return set.intersection(*(rels for _null, rels in arms)) if arms else set()
        if negated:
            if not arms or any(null for null, _rels in arms):
                return set()
            return set().union(*(rels for _null, rels in arms))
        kept = [rels for null, rels in arms if not null]
        return set.intersection(*kept) if kept else set()
    if isinstance(condition, exp.Between):
        # x BETWEEN lo AND hi is x >= lo AND x <= hi; negated, x < lo OR x > hi. An arm with
        # a NULL constant (x >= NULL) is NULL, which makes the AND FALSE and drops out of the
        # OR (:func:`_false_in_where`): x BETWEEN NULL AND 2 needs no row of x's table, and
        # NOT x BETWEEN NULL AND 2 is x > 2.
        value = condition.this
        arms = []
        for bound in (condition.args.get("low"), condition.args.get("high")):
            null = _null_constant(value) or _null_constant(bound)
            arms.append(
                (null, set() if null else _strict_value_rels(value) | _strict_value_rels(bound))
            )
        if not top:
            return arms[0][1] & arms[1][1]
        if not negated:
            return set() if any(null for null, _rels in arms) else arms[0][1] | arms[1][1]
        kept = [rels for null, rels in arms if not null]
        return set.intersection(*kept) if kept else set()
    quantified = _quantified(condition)
    if quantified is not None:
        # x = ANY (SELECT ...) is x IN (SELECT ...); x = ALL (SELECT ...) is true for a NULL
        # x when the subquery returns no row.
        if isinstance(quantified, exp.All) or not top or negated:
            return set()
        other = condition.expression if quantified is condition.this else condition.this
        return _strict_value_rels(other)
    return _strict_value_rels(condition)  # a comparison, LIKE, ILIKE


def _exists_rels(node: exp.Exists) -> "set[str]":
    """The outer tables (lowercased qualifiers) the semi-join PostgreSQL makes of ``EXISTS
    (subquery)`` needs non-NULL: those its WHERE is never true for the NULL row of, less the
    subquery's own (:func:`_strict_rels`). Only for a subquery PostgreSQL 16 pulls up
    (simplify_EXISTS_query, convert_EXISTS_sublink_to_join), narrowed to what is cheap to
    tell: one SELECT over named tables with a WHERE, and no WITH, aggregate, GROUP BY,
    DISTINCT, HAVING, window, OFFSET or row lock, a LIMIT only of a positive number, every
    column of a JOIN's ON qualified by the subquery's own tables, and nothing volatile (RAND,
    UUID) in its WHERE. Its select list and ORDER BY are dropped there, so an outer column in
    them does not matter. Not a table function (JSON_TABLE(b.j, ...), which sqlglot holds as a
    table): one that reads the outer row outside the WHERE keeps the EXISTS where it is
    (PostgreSQL 18, 0A000). Else no table (live, Aurora DSQL, 2026-12-22: three shapes
    PostgreSQL also pulls up -- GROUP BY without an aggregate, DISTINCT, a derived table --
    count for none here, a needless rewrite only)."""
    query = node.this
    if isinstance(query, exp.Subquery):
        query = query.this
    if not isinstance(query, exp.Select) or query.args.get("with_"):
        return set()
    if _aggregates_rows(query) or query.args.get("offset") or query.args.get("locks"):
        return set()
    limit = query.args.get("limit")
    if limit is not None:
        amount = _number(limit.expression)
        if amount is None or amount <= 0:
            return set()
    source = query.args.get("from_")
    where = query.args.get("where")
    joins = query.args.get("joins") or []
    if source is None or where is None:
        return set()
    items = [source.this, *(join.this for join in joins)]
    if not all(isinstance(item, exp.Table) and isinstance(item.this, exp.Identifier) for item in items):
        return set()
    own = {(item.alias_or_name or "").lower() for item in items}
    for join in joins:
        if any(column.table.lower() not in own for column in join.find_all(exp.Column)):
            return set()  # an outer (or unqualified) column in its ON: not pulled up
    if where.find(exp.Rand, exp.Uuid) is not None:
        return set()
    return _strict_rels(where.this) - own


def _nullable_names(group: _FromItem, upper: "set[str]") -> "set[str]":
    """The names (lowercased) on the nullable side of an outer join in ``group`` (a join:
    its first item, then each JOIN's), and in a parenthesized join inside it, at any depth.
    As PostgreSQL's reduce_outer_joins does before it checks a lock, an outer join whose
    nullable side a condition above it needs non-null (``upper``, from :func:`_strict_rels`:
    the WHERE, an inner join's ON) is an inner join: PostgreSQL accepts ``LEFT JOIN u b ...
    WHERE b.x = 1 FOR UPDATE``. Walked from the last join down, each join passing on what
    its children may use."""
    parts = [group.head, *(joined for _join, joined in group.joins)]
    own = [{name.lower() for name in _item_names(part)} for part in parts]
    nullable: set[str] = set()
    for index in range(len(parts) - 1, 0, -1):
        join = group.joins[index - 1][0]
        left = set().union(*own[:index])
        right = own[index]
        side = join.side
        if side == "FULL":
            side = {(True, True): "", (True, False): "LEFT", (False, True): "RIGHT"}.get(
                (bool(upper & left), bool(upper & right)), "FULL"
            )
        elif (side == "LEFT" and upper & right) or (side == "RIGHT" and upper & left):
            side = ""
        # PostgreSQL pulls an EXISTS up from the ON of a join written inner only (it pulls
        # up sublinks before it makes an outer join inner).
        on = _strict_rels(join.args.get("on"), sublinks=not join.side)
        if side == "LEFT":
            nullable |= right
            upper, below = upper, on
        elif side == "RIGHT":
            nullable |= left
            upper, below = on, upper
        elif side == "FULL":
            nullable |= left | right
            upper, below = set(), set()
        else:
            upper = below = upper | on
        if parts[index].head is not None:
            nullable |= _nullable_names(parts[index], below)
    if parts[0].head is not None:
        nullable |= _nullable_names(parts[0], upper)
    return nullable


def _nullable_sources(select: exp.Select) -> "tuple[list[str], list[str]]":
    """``(nullable, preserved)``: the names of the tables and derived tables in ``select``'s
    FROM, in FROM order, on the nullable side of an outer join -- ``LEFT JOIN x``'s x,
    everything before a ``RIGHT JOIN``, both sides of a ``FULL JOIN``, in a parenthesized
    join too, unless a condition makes PostgreSQL plan it as an inner join
    (:func:`_nullable_names`) -- and the others. A WITH query is in neither: PostgreSQL does
    not lock it (:func:`_cte_names`)."""
    item = _select_from(select)
    if item is None:
        return [], []
    names = _item_names(item)
    where = select.args.get("where")
    nullable = _nullable_names(item, _strict_rels(where.this if where else None, sublinks=True))
    ctes = _cte_names(select, item)
    names = [name for name in names if name.lower() not in ctes]
    return (
        [name for name in names if name.lower() in nullable],
        [name for name in names if name.lower() not in nullable],
    )


def row_lock_refusal(lock: exp.Lock) -> Optional[str]:
    """Why PostgreSQL, and so Aurora DSQL, refuses ``lock`` as written -- the text that says
    so and the rewrite to use -- or ``None``. Live-probed: each case below is refused with
    0A000, while a lock inside a subquery (an aggregate over it included) and an OF list that
    leaves out a derived table or the nullable side are accepted. An outer join that a WHERE,
    or an inner join's ON, needing its nullable side's row turns into an inner one is
    accepted too -- live-probed 2026-12-19, including through arithmetic and the strict
    functions listed at :data:`_STRICT_VALUES` (:func:`_strict_rels`), and through a correlated
    EXISTS (2026-12-22, :func:`_exists_rels`). The nullable side of a
    parenthesized join (at any depth), a derived table inside one, a LATERAL derived table
    and a derived table with an outer join follow PostgreSQL 16's planner (checked against
    it, not probed live). MySQL takes every one of these; a
    PostgreSQL source's query already obeys them. A WITH query the locked query reads is not
    locked without an OF list, and is never offered as one (:func:`_cte_names`). The Query
    Converter uses it on a MySQL source's statement."""
    if _in_set_operation(lock):
        return (
            "PostgreSQL, and so Aurora DSQL, does not allow FOR UPDATE in a UNION, INTERSECT "
            "or EXCEPT, so this query is refused as written: lock each part's rows in a "
            "subquery in its FROM (SELECT ... FROM (SELECT ... FOR UPDATE) AS s) or in a "
            "separate SELECT ... FOR UPDATE, and combine the results outside it."
        )
    select = _locked_query(lock)
    if not isinstance(select, exp.Select):
        return None
    if _aggregates_rows(select):
        return (
            "PostgreSQL, and so Aurora DSQL, does not allow FOR UPDATE in a query with an "
            "aggregate, GROUP BY, HAVING, DISTINCT or a window function, so this query is "
            "refused as written: select and lock the rows in a subquery (SELECT ... FROM "
            "(SELECT ... FOR UPDATE) AS s) or in a separate SELECT ... FOR UPDATE, and "
            "aggregate outside it."
        )
    locked = frozenset(table.name.lower() for table in lock.expressions if table.name)
    derived = _refused_derived(select, locked)
    nullable, preserved = _nullable_sources(select)
    if derived:
        # The tables an OF list can name: not a derived table, and not the nullable side of
        # an outer join, which PostgreSQL refuses to lock too.
        item = _select_from(select)
        subqueries = {
            leaf.alias.lower()
            for leaf in (_leaves(item) if item is not None else ())
            if _derived_query(leaf) is not None
        }
        tables = [name for name in preserved if name.lower() not in subqueries]
        outer = [name for name in nullable if name.lower() not in subqueries]
        written = _of_names(item)
        lead = (
            "An OF list that names a subquery in FROM makes PostgreSQL, and so Aurora DSQL, "
            "lock the rows it reads"
            if locked
            else "Without an OF list, PostgreSQL, and so Aurora DSQL, also locks the rows that "
            "each subquery in FROM reads"
        )
        if not tables:
            remedy = "select the rows the transaction relies on FOR UPDATE in a separate query"
        else:
            remedy = (
                "write FOR UPDATE OF and name the tables whose rows the transaction relies on "
                f"({', '.join(written.get(name, name) for name in tables)})"
            )
            if outer:
                remedy += (
                    f", and if it relies on the joined rows of {', '.join(outer)}, which are on "
                    "the nullable side of an outer join, select them FOR UPDATE in a separate "
                    "query"
                )
        return (
            f"{lead}, and it refuses that for a subquery with an aggregate, GROUP BY, HAVING, "
            f"DISTINCT, a window function, a UNION or an outer join ({', '.join(derived)}), so "
            f"this query is refused as written: {remedy}."
        )
    if nullable and (not locked or any(name.lower() in locked for name in nullable)):
        shown = ", ".join(nullable)
        # Not a derived table PostgreSQL refuses to lock (an OF list may leave it out).
        refused = {alias.lower() for alias in _refused_derived(select, frozenset())}
        lockable = [name for name in preserved if name.lower() not in refused]
        written = _of_names(_select_from(select))
        remedy = (
            f"write FOR UPDATE OF {', '.join(written.get(name, name) for name in lockable)}, "
            "and if the transaction relies on the "
            f"joined rows of {shown}, select them FOR UPDATE in a separate query"
            if lockable
            else "select the rows the transaction relies on FOR UPDATE in a separate query"
        )
        return (
            "PostgreSQL, and so Aurora DSQL, cannot lock the rows on the nullable side of an "
            f"outer join ({shown}), so FOR UPDATE without an OF list, or with one that names "
            f"that side, is refused as written: {remedy}."
        )
    return None


def view_column_types(
    definition: str, type_index: "Mapping[str, tuple]", *, schema: Optional[str] = None
) -> "tuple":
    """The column types of the tables a MySQL view body names (MySQL writes each as
    `db`.`table`, and SHOW CREATE VIEW one of the session's database -- the view's own
    ``schema`` in single-database mode -- as `table`): the :func:`table_type_index` entries
    themselves, shared by every view that reads the table -- the key a conversion of the
    view is cached by, beside its body."""
    return _view_entries(definition, type_index, schema)


def view_primary_keys(
    definition: str, primary_keys: "Mapping[str, TableKey]", *, schema: Optional[str] = None
) -> "tuple[TableKey, ...]":
    """The :func:`primary_key_index` entries of the tables and views a MySQL view body names,
    as :func:`view_column_types` finds them."""
    return _view_entries(definition, primary_keys, schema)


def _view_entries(definition: str, index: "Mapping[str, tuple]", schema: Optional[str]) -> "tuple":
    found: dict[str, tuple] = {}
    for db, name in re.findall(r"`((?:[^`]|``)+)`\s*\.\s*`((?:[^`]|``)+)`", definition or ""):
        entry = index.get(f"{db.replace('``', '`')}.{name.replace('``', '`')}")
        if entry is not None:
            found[entry[0]] = entry
    if schema is not None:
        for name in re.findall(r"`((?:[^`]|``)+)`", definition or ""):
            entry = index.get(f"{schema}.{name.replace('``', '`')}")
            if entry is not None:
                found[entry[0]] = entry
    return tuple(found[key] for key in sorted(found))


def _converted_mysql_view(
    name: str,
    definition: str,
    column_types: "tuple" = (),
    zone: "Optional[SourceZone]" = None,
    read_only: "tuple[str, ...]" = (),
    rounds_conditions: bool = False,
    primary_keys: "tuple" = (),
) -> "Optional[tuple[str, tuple[str, ...], tuple[str, ...], tuple[str, ...]]]":
    """``(target CREATE VIEW, calls left untranslated, date formats left with a MySQL
    token, what else is not faithful)`` for a MySQL view, or ``None`` when its body does
    not parse or render. Cached (:func:`_mysql_view_conversion`) by name, body, the column
    types of what it reads, the source's time zone its clock is written in (``None``: the
    session's; G149), the views it reads that Aurora DSQL cannot write through
    (``read_only``, sorted: :func:`mysql_view_index`), whether the source rounds a
    fraction it tests (``rounds_conditions``: :func:`mysql_rounds_conditions`) and the primary
    keys of what it reads (``primary_keys``: :func:`view_primary_keys`): Schema Conversion and
    Evaluation (VIEW_NOT_CONVERTED) convert the same views."""
    converted = _mysql_view_conversion(
        name, definition, column_types, zone, read_only, rounds_conditions, primary_keys
    )
    return None if converted is None else converted[:4]


@functools.lru_cache(maxsize=8192)
def _mysql_view_conversion(
    name: str,
    definition: str,
    column_types: "tuple" = (),
    zone: "Optional[SourceZone]" = None,
    read_only: "tuple[str, ...]" = (),
    rounds_conditions: bool = False,
    primary_keys: "tuple" = (),
) -> "Optional[tuple[str, tuple[str, ...], tuple[str, ...], tuple[str, ...], Optional[tuple], bool]]":
    """:func:`_converted_mysql_view`, the view's columns' types -- the
    :meth:`_ColumnTypes.outputs` a view over this one is typed by (:func:`mysql_type_index`,
    G188), None when they cannot be told -- and whether Aurora DSQL can write through the
    converted view (:func:`mysql_view_index`)."""
    try:
        check = _MYSQL_CHECK_OPTION_RE.search(definition)
        check_kind = (check.group(1) or "CASCADED").upper() if check else None
        parsed = sqlglot.parse_one(
            definition[: check.start()] if check else definition, read=_MySqlViewDialect
        )
        # What sqlglot cannot read falls back to a raw command, which is no view body:
        # wrapped in a CREATE VIEW it was graded AUTO and failed at Apply.
        if isinstance(parsed, exp.Command):
            raise ValueError("the view definition parsed only as a raw command")
        select = parsed.expression if isinstance(parsed, exp.Create) else parsed
        if not isinstance(select, exp.Query):
            raise ValueError("no SELECT body parsed from the view definition")
        # SHOW CREATE VIEW's text (what the introspector reads) keeps the view's ALGORITHM:
        # MySQL materializes an ALGORITHM=TEMPTABLE view whatever its body.
        properties = parsed.args.get("properties") if isinstance(parsed, exp.Create) else None
        temptable = any(
            isinstance(prop, exp.AlgorithmProperty) and prop.name.upper() == "TEMPTABLE"
            for prop in (properties.expressions if properties is not None else ())
        )
        # SQL SECURITY INVOKER: the view reads its tables with the privileges of the user
        # who queries it. DEFINER (MySQL's default) needs nothing -- an Aurora DSQL view
        # reads them with its owner's -- but INVOKER left out would widen what the view
        # lets a user read.
        invoker = any(
            isinstance(prop, exp.SqlSecurityProperty) and prop.name.upper() == "INVOKER"
            for prop in (properties.expressions if properties is not None else ())
        )
        # SHOW CREATE VIEW writes a table of the session's database bare (`from `t``) -- in
        # single-database mode the view's own, where MySQL resolves it: qualified with it, the
        # body is typed by the inventory and reads that schema's table on Aurora DSQL (bare,
        # the search path's). A CTE's name is no table.
        view_schema, view_name = _split_qualified(name)
        if view_schema:
            for table in list(select.find_all(exp.Table)):
                if table.args.get("db") is None and table.name and _cte_named(table) is None:
                    table.set("db", exp.to_identifier(view_schema, quoted=True))
        resolver = _column_type_resolver(column_types, primary_keys=primary_keys)
        listed = (
            [column.name for column in parsed.this.expressions]
            if isinstance(parsed, exp.Create) and isinstance(parsed.this, exp.Schema)
            else []
        )
        outputs: list = []

        def read_outputs() -> None:
            try:
                typed = resolver.outputs(select, listed)
                # A view MySQL materializes stores each output at its type's scale: what it
                # holds is no longer a quotient where another view reads it.
                if typed is not None and (temptable or _mysql_materializes(select)):
                    typed = tuple((column, str(kind)) for column, kind in typed)
                outputs.append(typed)
            except Exception:  # noqa: BLE001 - the view is then read untyped, not unconverted
                outputs.append(None)

        # MySQL stores a HAVING name by its alias (having (`total` > 1000)), which Aurora
        # DSQL never resolves there: written in before the rewrite reads the conditions.
        having_notes: list[str] = []
        untranslated, misformatted, issues = _rewrite_mysql_calls(
            select,
            resolver,
            view=True,
            materialized=temptable,
            zone=zone,
            on_typed=read_outputs,
            inline_having=lambda: having_notes.extend(inline_having_aliases(select)),
            rounds_conditions=rounds_conditions,
        )
        issues = [*issues, *_mysql_select_options(select)]
        bits = mysql_bit_string_note(select)
        if bits is not None:
            issues.append(bits)
        # No row lock to convert: MySQL 5.7, 8.0 and 8.4 store a view without its locking
        # clause, at any depth (a derived table, a subquery, a WITH query; live).
        issues.extend(having_notes)
        if rewrite_with_rollup(select):
            issues.append(ROLLUP_NOTE)
        # Both as Aurora DSQL's view options (WITH (security_invoker=TRUE,
        # check_option=cascaded), live-probed). The check option only where Aurora DSQL can
        # write through the converted view; elsewhere it refuses the CREATE VIEW -- or, over
        # a view it cannot write through, creates it and refuses every write through it
        # (PostgreSQL judges only the view it creates).
        writable = _mysql_view_writable_through(select)
        over_read_only = writable and _mysql_view_from_name(select) in read_only
        writable = writable and not over_read_only
        options: list[exp.Expression] = []
        if invoker:
            options.append(exp.Property(this=exp.var("security_invoker"), value=exp.true()))
        if check_kind is not None:
            if writable:
                options.append(
                    exp.Property(this=exp.var("check_option"), value=exp.var(check_kind.lower()))
                )
            else:
                issues.append(view_check_option_note(check_kind, over_view=over_read_only))
        # The name is QUOTED, like every table and index name the converter emits:
        # unquoted, Aurora DSQL folded it (``V_Orders`` became ``v_orders``, and a
        # view in schema ``MyApp`` landed in a different schema, ``myapp``), so it
        # could collide with a relation whose name differs only in case.
        target: exp.Expression = exp.Table(
            this=exp.to_identifier(view_name, quoted=True),
            db=(exp.to_identifier(view_schema, quoted=True) if view_schema else None),
        )
        # The view's own column list (SHOW CREATE VIEW's `v` (`a`,`b`)) names what it puts
        # out, whatever the select list's aliases: left out, the view's columns were the
        # aliases, and a query or a view reading it by the declared names failed (42703).
        # Each name quoted as spelled, like every column the converter creates.
        if listed:
            collision = _view_column_collision_note(listed)
            if collision is not None:
                issues.append(collision)
            target = exp.Schema(
                this=target, expressions=[exp.to_identifier(n, quoted=True) for n in listed]
            )
        create = exp.Create(
            this=target,
            kind="VIEW",
            expression=select,
            properties=exp.Properties(expressions=options) if options else None,
        )
        return (
            create.sql(dialect=_POSTGRES, pretty=True),
            tuple(untranslated),
            tuple(misformatted),
            tuple(issues),
            outputs[0] if outputs else None,
            writable,
        )
    except Exception:  # noqa: BLE001 - any parse/generation failure -> manual
        return None
