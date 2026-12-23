# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Which column of a refused row cannot hold its value: the column a 22003 or 22001 never names.

Aurora DSQL refuses a number outside its column's range with ``22003`` "numeric field
overflow" (live: DETAIL "A field with precision 18, scale 6 must round to an absolute value
less than 10^12.") or "integer out of range", and a string longer than its ``varchar(n)`` /
``char(n)`` with ``22001`` "value too long for type character varying(n)". Neither names the
column, so a quarantined row's reason could not say which column to widen or exclude, and
"Exclude column & reload" could not pre-fill a rule. The Full Load still holds the refused
row's values and can read the table's column types once, so the column is found on the
client -- only for a row that already failed, never on the load's hot path.

Pure: the rules, the note a quarantine reason carries (``[column: "amount" numeric(18,6)]``)
and its parser. Names and types only, never a value (Property 7).
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Context, Decimal, InvalidOperation
from typing import Mapping, Optional, Sequence

from dsql_migrator.core.pg_names import pg_stored_name

OUT_OF_RANGE_SQLSTATE = "22003"
TOO_LONG_SQLSTATE = "22001"
UNFIT_VALUE_SQLSTATES = frozenset({OUT_OF_RANGE_SQLSTATE, TOO_LONG_SQLSTATE})

# Aurora DSQL stores a numeric declared without precision and scale as numeric(18,6) (the
# documented default; live 2026-12-23: information_schema.columns reports it as precision 18,
# scale 6, and 1e100 into it reads "precision 18, scale 6"). NULL is kept as the same default.
_DEFAULT_NUMERIC = (18, 6)
_DSQL_MAX_SCALE = 1000
_INTEGRAL_RANGES = {
    "smallint": (-(2**15), 2**15 - 1),
    "integer": (-(2**31), 2**31 - 1),
    "bigint": (-(2**63), 2**63 - 1),
}
# Every |value| >= 10^20 is outside bigint (|bigint| < 9.3 * 10^18), whatever its rounding.
_INTEGRAL_MAX_DIGITS = 19
_CHARACTER_TYPES = ("character varying", "character")


@dataclass(frozen=True)
class ColumnRange:
    """What one Aurora DSQL column can hold, for telling which value it refused.

    ``kind`` is ``numeric`` (``precision``/``scale``), ``integral`` (``low``..``high``) or
    ``characters`` (``length``); ``type_sql`` is the type as the reason names it.
    """

    kind: str
    type_sql: str
    precision: int = 0
    scale: int = 0
    low: int = 0
    high: int = 0
    length: int = 0


def column_range(
    data_type: object,
    character_length: object = None,
    numeric_precision: object = None,
    numeric_scale: object = None,
) -> Optional[ColumnRange]:
    """The range of one ``information_schema.columns`` row, or ``None`` for any other type.

    A numeric with no precision is Aurora DSQL's default numeric(18,6). A scale outside
    0..1000 (how ``information_schema`` may render a negative one) is unknown, and so is an
    unbounded ``varchar``/``bpchar``: neither is judged.
    """
    base = str(data_type or "").strip().lower()
    if base in _INTEGRAL_RANGES:
        low, high = _INTEGRAL_RANGES[base]
        return ColumnRange("integral", base, low=low, high=high)
    if base == "numeric":
        if numeric_precision is None:
            precision, scale = _DEFAULT_NUMERIC
        else:
            try:
                precision = int(numeric_precision)  # type: ignore[arg-type]
                scale = int(numeric_scale or 0)  # type: ignore[arg-type]
            except (TypeError, ValueError):
                return None
            if precision < 1 or not 0 <= scale <= _DSQL_MAX_SCALE:
                return None
        return ColumnRange(
            "numeric", f"numeric({precision},{scale})", precision=precision, scale=scale
        )
    if base in _CHARACTER_TYPES and character_length is not None:
        try:
            length = int(character_length)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            return None
        if length < 1:
            return None
        return ColumnRange("characters", f"{base}({length})", length=length)
    return None


# A value fits its column or does not.
_FITS, _OUT = "fits", "out"


def _as_decimal(value: object) -> Optional[Decimal]:
    """``value`` as the number Aurora DSQL receives, or ``None`` when it is not one.

    A ``float`` is bound as float8, which PostgreSQL turns into a numeric with 15
    significant digits (``float8_numeric``); a ``str`` is parsed as the server parses
    unknown-typed text.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        return value
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float):
        if math.isnan(value):
            return Decimal("NaN")
        if math.isinf(value):
            return Decimal("Infinity") if value > 0 else Decimal("-Infinity")
        return Decimal(format(value, ".15g"))
    if isinstance(value, str):
        try:
            return Decimal(value.strip())
        except (InvalidOperation, ValueError):
            return None
    return None


def _numeric_fit(value: Decimal, precision: int, scale: int) -> str:
    """PostgreSQL's numeric(p,s) check, which Aurora DSQL's DETAIL quotes: rounded half away
    from zero to ``scale`` places, the value must be under 10^(p-s) in absolute value.

    NaN fits any numeric, and +/-Infinity fits none: Aurora DSQL stores 'NaN' in a
    numeric(18,6) (and in an unconstrained numeric, which it keeps as numeric(18,6)) and
    refuses 'Infinity' and '-Infinity' there with 22003 "numeric field overflow" (measured
    live, 2026-12-23), as PostgreSQL does for a numeric with a precision.
    """
    if value.is_nan():
        return _FITS
    if value.is_infinite():
        return _OUT
    if value.is_zero():
        return _FITS
    limit = precision - scale
    if value.adjusted() >= limit:
        return _OUT
    try:
        rounded = value.quantize(
            Decimal(1).scaleb(-scale),
            rounding=ROUND_HALF_UP,
            context=Context(prec=precision + 5),
        )
    except InvalidOperation:
        return _FITS  # cannot be judged here: never blame a value without proof
    return _OUT if not rounded.is_zero() and rounded.adjusted() >= limit else _FITS


def _integral_fit(value: object, low: int, high: int) -> str:
    """An integer column's range check, as PostgreSQL casts each bound type. A ``float`` is
    rounded half to even (``rint``), and a NaN or infinite one is out of range ("integer
    out of range"); a ``Decimal`` is rounded half away from zero, and a non-finite one is
    refused with 0A000 ("cannot convert NaN to integer"), never 22003; a ``str`` is read as
    ``int4in`` reads it -- an integer literal, anything else is 22P02."""
    if isinstance(value, bool):
        return _FITS
    if isinstance(value, int):
        return _FITS if low <= value <= high else _OUT
    if isinstance(value, float):
        if not math.isfinite(value):
            return _OUT
        return _FITS if low <= round(value) <= high else _OUT
    if isinstance(value, str):
        return _integer_text_fit(value.strip(), low, high)
    if not isinstance(value, Decimal) or not value.is_finite():
        return _FITS
    number = value
    if number.is_zero():
        return _FITS
    if number.adjusted() > _INTEGRAL_MAX_DIGITS:
        return _OUT  # never build the integer of a huge exponent (1E+999999999)
    try:
        whole = int(number.to_integral_value(rounding=ROUND_HALF_UP))
    except (InvalidOperation, OverflowError, ValueError):
        return _FITS
    return _FITS if low <= whole <= high else _OUT


def _integer_text_fit(text: str, low: int, high: int) -> str:
    """An integer literal (decimal, or PostgreSQL 16's ``0x``/``0o``/``0b`` and ``_``
    spellings) out of range; anything that is not one cannot be this 22003."""
    if not text.isascii():
        return _FITS  # int4in reads ASCII digits only; Python's int() takes any script's
    if len(text) > 64:
        return _OUT if text.lstrip("+-").isdigit() else _FITS
    for base in (10, 0):
        try:
            number = int(text, base)
        except ValueError:
            continue
        return _FITS if low <= number <= high else _OUT
    return _FITS


def _characters_fit(value: object, length: int) -> str:
    """``varchar(n)``/``char(n)``: a string over ``n`` characters is refused unless every
    character beyond ``n`` is a space (PostgreSQL then truncates it silently)."""
    if not isinstance(value, str) or len(value) <= length:
        return _FITS
    return _FITS if value[length:].strip(" ") == "" else _OUT


def _fit(value: object, spec: ColumnRange) -> str:
    if spec.kind == "characters":
        return _characters_fit(value, spec.length)
    if spec.kind == "integral":
        return _integral_fit(value, spec.low, spec.high)
    number = _as_decimal(value)
    if number is None:
        return _FITS
    return _numeric_fit(number, spec.precision, spec.scale)


def unfit_columns(
    row: Mapping[str, object],
    ranges: Mapping[str, ColumnRange],
    sqlstate: object,
    columns: Optional[Sequence[str]] = None,
) -> "tuple[tuple[str, str], ...]":
    """``(column, type)`` of each value of ``row`` its Aurora DSQL column cannot hold. Pure.

    ``sqlstate`` picks the columns judged: ``22003`` the numeric and integer ones, ``22001``
    the character ones; any other code names none. ``ranges`` is keyed by the name the
    catalog stores (63 bytes at most); ``columns`` gives the order (the row's by default).
    """
    code = str(sqlstate or "").strip().upper()
    if code == OUT_OF_RANGE_SQLSTATE:
        kinds = ("numeric", "integral")
    elif code == TOO_LONG_SQLSTATE:
        kinds = ("characters",)
    else:
        return ()
    out: list[tuple[str, str]] = []
    for name in columns if columns is not None else tuple(row):
        value = row.get(name)
        if value is None:
            continue
        spec = ranges.get(pg_stored_name(name))
        if spec is None or spec.kind not in kinds:
            continue
        verdict = _fit(value, spec)
        if verdict == _OUT:
            out.append((name, spec.type_sql))
    return tuple(out)


# ---------------------------------------------------------------------------
# The note a quarantine reason carries, and its parser
# ---------------------------------------------------------------------------

# " [column: "amount" numeric(18,6)]" / " [columns: "a" integer, "b" numeric(10,2)]": the
# column quoted as PostgreSQL quotes an identifier (a '"' doubled), so a name holding
# quotes, commas or brackets still parses back exactly. The note ENDS its reason (the
# importer appends it last); the Full Load card joins a table's reasons with "; ".
_NOTE_MARKER = re.compile(r" ?\[columns?: ")
_NOTE_ITEM = re.compile(r'"((?:[^"]|"")+)" ([a-z][a-z ]*[a-z](?:\(-?\d+(?:,-?\d+)?\))?)')
_REASON_SEPARATOR = "; "
# The marker as the server's words may hold it: the text of a refused row can echo a
# source VALUE (22P02 'invalid input syntax for type integer: "<value>"'), shaped like one.
_SERVER_MARKER = re.compile(r"\[(columns?): ")


def unfit_column_note(columns: "Sequence[tuple[str, str]]") -> str:
    """The suffix naming ``(column, type)`` pairs in a quarantine reason; ``""`` for none."""
    if not columns:
        return ""
    items = ", ".join(
        '"' + name.replace('"', '""') + '" ' + type_sql for name, type_sql in columns
    )
    return f" [{'column' if len(columns) == 1 else 'columns'}: {items}]"


def defuse_column_notes(text: object) -> str:
    """``text`` -- the server's words for a refused row -- with every ``[column: `` /
    ``[columns: `` spelled ``(column: ``, so a source value the server echoes never reads
    as a note this module wrote (a rule pre-filled for a column the DATA picked). The
    importer applies it before it appends its own note. Pure."""
    return _SERVER_MARKER.sub(r"(\1: ", str(text or ""))


def _column_notes(text: str) -> "list[tuple[int, int, list[tuple[str, str]]]]":
    """``(start, end, (name, type) pairs)`` of each well-formed note in ``text`` that ends its
    reason -- the text, or one of its ``"; "``-joined parts -- as the importer writes it."""
    notes: list[tuple[int, int, list[tuple[str, str]]]] = []
    at = 0
    while (marker := _NOTE_MARKER.search(text, at)) is not None:
        pos, names = marker.end(), []
        while (item := _NOTE_ITEM.match(text, pos)) is not None:
            names.append((item.group(1).replace('""', '"'), item.group(2)))
            pos = item.end()
            if not text.startswith(", ", pos):
                break
            pos += 2
        end = pos + 1
        if (
            names
            and text.startswith("]", pos)
            and (end == len(text) or text.startswith(_REASON_SEPARATOR, end))
        ):
            notes.append((marker.start(), end, names))
            at = end
        else:
            at = marker.end()
    return notes


def columns_from_reason(text: object) -> "tuple[str, ...]":
    """The columns a quarantine reason names as unable to hold their value, in order. Pure.

    ``()`` when it names none (the server's own words, or an older record), so the caller
    falls back to making the operator choose.
    """
    names: list[str] = []
    for _start, _end, found in _column_notes(str(text or "")):
        names.extend(name for name, _type in found if name not in names)
    return tuple(names)


def unfit_columns_from_reason(text: object) -> "tuple[tuple[str, str], ...]":
    """``(column, type)`` of each column a reason's notes name, in order, each column once.
    Pure. ``()`` when it names none.

    The CDC sink (plugin v59) writes the same note after Aurora DSQL's own 22001 / 22003
    message, so the CDC dead-letter reader takes the type from it as well.
    """
    pairs: list[tuple[str, str]] = []
    for _start, _end, found in _column_notes(str(text or "")):
        for name, type_sql in found:
            if all(name != seen for seen, _type in pairs):
                pairs.append((name, type_sql))
    return tuple(pairs)


def without_column_notes(text: object) -> str:
    """``text`` without its column notes: the server's own words, for a type-token match
    that must not read a column's NAME as a type (a column called ``json_blob``)."""
    raw = str(text or "")
    parts, last = [], 0
    for start, end, _names in _column_notes(raw):
        parts.append(raw[last:start])
        last = end
    parts.append(raw[last:])
    return "".join(parts)


__all__ = [
    "OUT_OF_RANGE_SQLSTATE",
    "TOO_LONG_SQLSTATE",
    "UNFIT_VALUE_SQLSTATES",
    "ColumnRange",
    "column_range",
    "columns_from_reason",
    "defuse_column_notes",
    "unfit_column_note",
    "unfit_columns",
    "unfit_columns_from_reason",
    "without_column_notes",
]
