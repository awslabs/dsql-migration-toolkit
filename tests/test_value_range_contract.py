# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""One verdict table for both write paths: which value of a row Aurora DSQL refused with 22003 /
22001 its column cannot hold.

The Full Load names the column from core/value_range.py; the CDC sink (plugin v59) from its Java
port, ValueRange, whose ValueRangeTest reads the byte-identical copy of the same table. A row
the two disagree on would name a different column on each path. Pure: no database.
"""

from __future__ import annotations

import re
from decimal import Decimal
from pathlib import Path

from dsql_migrator.core.value_range import column_range, unfit_columns

_ROOT = Path(__file__).resolve().parents[1]
_CONTRACT = _ROOT / "tests" / "fixtures" / "value_range_contract.tsv"
_JAVA_COPY = (
    _ROOT / "connectors" / "dsql-sink" / "src" / "test" / "resources" / "value_range_contract.tsv"
)
# \uXXXX and \UXXXXXXXX stand for one character (ValueRangeTest decodes them the same way).
_ESCAPE = re.compile(r"\\u([0-9A-Fa-f]{4})|\\U([0-9A-Fa-f]{8})")


def _unescape(text: str) -> str:
    return _ESCAPE.sub(lambda m: chr(int(m.group(1) or m.group(2), 16)), text)


def _null_or_int(field: str):
    return None if field == "-" else int(field)


def _rows() -> "list[list[str]]":
    lines = [
        line for line in _CONTRACT.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.startswith("#")
    ]
    header = lines[0].split("\t")
    assert header == [
        "data_type", "character_maximum_length", "numeric_precision", "numeric_scale",
        "sqlstate", "value_kind", "value", "expected",
    ]
    return [line.split("\t") for line in lines[1:]]


def test_the_two_copies_of_the_contract_are_byte_identical() -> None:
    assert _CONTRACT.read_bytes() == _JAVA_COPY.read_bytes(), (
        "tests/fixtures/value_range_contract.tsv and the sink's test-resource copy differ"
    )
    # ASCII only: a trailing space or an emoji is written as an escape no editor strips.
    assert _CONTRACT.read_bytes().isascii()


def test_value_range_matches_the_shared_contract() -> None:
    rows = _rows()
    assert len(rows) >= 60
    for row in rows:
        assert len(row) == 8, row
        data_type, length, precision, scale, sqlstate, kind, value, expected = row
        spec = column_range(
            data_type, _null_or_int(length), _null_or_int(precision), _null_or_int(scale)
        )
        typed = {
            "int": int, "decimal": Decimal, "double": float, "string": _unescape,
        }[kind](value)
        named = unfit_columns({"v": typed}, {} if spec is None else {"v": spec}, sqlstate)
        assert [column for column, _type in named] in ([], ["v"]), row
        verdict = f"out {named[0][1]}" if named else "fit"
        assert verdict == expected, row


def test_the_contract_covers_every_rule_both_paths_share() -> None:
    # The live facts the Java port must match: numeric half away from zero, a float8 rendered
    # to 15 digits, rint for a float8 into an integer, NaN and Infinity, code points, trailing
    # spaces, and either SQLSTATE judging every kind (the server reports only its first refusal).
    rows = {tuple(r[:7]): r[7] for r in _rows()}
    n186, n102, int4 = ("numeric", "-", "18", "6"), ("numeric", "-", "10", "2"), (
        "integer", "-", "32", "0")
    vc5 = ("character varying", "5", "-", "-")
    assert rows[(*n186, "22003", "decimal", "999999999999.9999995")] == "out numeric(18,6)"
    assert rows[(*n102, "22003", "double", "99999999.995")] == "out numeric(10,2)"
    assert rows[(*int4, "22003", "double", "2147483646.5")] == "fit"
    assert rows[(*int4, "22003", "double", "NaN")] == "out integer"
    assert rows[(*n102, "22003", "double", "NaN")] == "fit"
    assert rows[(*n102, "22003", "double", "Infinity")] == "out numeric(10,2)"
    assert rows[(*vc5, "22001", "string", "\\U0001F600" * 5)] == "fit"
    assert rows[(*vc5, "22001", "string", "\\U0001F600" * 6)] == "out character varying(5)"
    assert rows[(*vc5, "22001", "string", "abcde\\u0020\\u0020\\u0020")] == "fit"
    assert rows[(*n186, "22001", "decimal", "1E+100")] == "out numeric(18,6)"
    assert rows[(*vc5, "22003", "string", "abcdef")] == "out character varying(5)"
