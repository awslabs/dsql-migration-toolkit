# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.607: MySQL (and PostgreSQL) SQL that failed or returned other rows on Aurora DSQL
while it was graded Automatic.

* A negative or zero SUBSTRING position returned the whole string.
* A character set before a string (``_utf8mb4'x'``) and a COLLATE of a collation Aurora DSQL
  does not have failed (42704).
* ``MATCH ... AGAINST`` became ``@@``, another search.
* A bit-value or hexadecimal literal was always left for the user, also beside a column whose
  type tells what it is.
* A view's WITH ROLLUP stayed in MySQL's words, which Aurora DSQL refuses."""

from __future__ import annotations

import pytest

from dsql_migrator.core.assessor import CompatibilityAssessor
from dsql_migrator.core.converter import SchemaConverter, pg_view_collations, table_type_index
from dsql_migrator.core.models import (
    Classification,
    ColumnDef,
    SourceInventory,
    SourceType,
    TableDef,
    ViewDef,
)
from dsql_migrator.core.query_converter import QueryConverter

_USERS = TableDef(
    name="shop.users",
    columns=[
        ColumnDef(name=name, mysql_type=declared)
        for name, declared in {
            "id": "bigint", "phone": "varchar(20)", "email": "varchar(100)", "active": "bit(1)",
            "paid": "tinyint(1)", "flags": "int", "photo": "blob", "uuid": "binary(16)", "vb": "varbinary(20)",
        }.items()
    ],
    primary_key=["id"],
)


def _mysql(sql: str, *, typed: bool = True):
    types = {"column_types": tuple(table_type_index([_USERS]).values())} if typed else {}
    result = QueryConverter(source_type=SourceType.MYSQL, **types).convert(sql)
    return result.converted_sql, [(w.code, w.message) for w in result.warnings]


def _postgres(sql: str):
    result = QueryConverter(source_type=SourceType.POSTGRES).convert(sql)
    return result.converted_sql, [(w.code, w.message) for w in result.warnings]


# ---------------------------------------------------------------------------
# SUBSTRING's position
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("call", "expected"),
    [
        # NULL stays NULL: LENGTH(NULL) < 4 is not true.
        ("SUBSTRING(phone, -4)", "CASE WHEN LENGTH(phone) < 4 THEN '' ELSE RIGHT(phone, 4) END"),
        ("SUBSTR(phone, (-4))", "CASE WHEN LENGTH(phone) < 4 THEN '' ELSE RIGHT(phone, 4) END"),
        ("SUBSTRING(phone FROM -4 FOR 2)",
         "CASE WHEN LENGTH(phone) < 4 THEN '' ELSE SUBSTRING(phone FROM LENGTH(phone) - 3 FOR 2) END"),
        ("SUBSTRING(phone, -1, 1)",
         "CASE WHEN LENGTH(phone) < 1 THEN '' ELSE SUBSTRING(phone FROM LENGTH(phone) FOR 1) END"),
        # bytea has no RIGHT(), and its LENGTH counts bytes.
        ("SUBSTRING(photo, -4)",
         "CASE WHEN OCTET_LENGTH(photo) < 4 THEN '' ELSE SUBSTRING(photo FROM OCTET_LENGTH(photo) - 3) END"),
        ("SUBSTRING(phone, 0)", "SUBSTRING(phone FROM 1 FOR 0)"),
        ("SUBSTRING(phone, 0, 3)", "SUBSTRING(phone FROM 1 FOR 0)"),
        ("SUBSTRING(phone, 2, 3)", "SUBSTRING(phone FROM 2 FOR 3)"),
    ],
)
def test_a_substring_position_counts_as_on_mysql(call: str, expected: str) -> None:
    assert _mysql(f"SELECT {call} FROM users") == (f"SELECT {expected} FROM users", [])


@pytest.mark.parametrize("position", ["id - 5", "-id", "LOCATE('@', email)", "LENGTH(phone) - 3"])
def test_a_computed_position_that_can_be_below_1_is_flagged(position: str) -> None:
    _, notes = _mysql(f"SELECT SUBSTRING(phone, {position}) FROM users")
    assert [code for code, _ in notes] == ["MYSQL_SEMANTICS"]
    assert "can be 0 or negative" in notes[0][1]


@pytest.mark.parametrize(
    "call",
    [
        "SUBSTRING(email, LOCATE('@', email) + 1)",
        "SUBSTRING(email, 1, LOCATE('@', email) - 1)",
        "SUBSTRING(email, LENGTH(email) - LOCATE('.', REVERSE(email)) + 2)",
        "SUBSTRING(email, LENGTH(email) - LOCATE('.', REVERSE(email)) + 1)",  # at least 1
        "SUBSTRING(phone, (flags - 1) * 10 + 1, 10)",
        "SUBSTRING(phone, flags)",
        "SUBSTRING(phone, ?)",
    ],
)
def test_the_usual_computed_positions_stay_automatic(call: str) -> None:
    assert _mysql(f"SELECT {call} FROM users")[1] == []


# ---------------------------------------------------------------------------
# Character sets and collations
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("written", ["_utf8mb4'x'", "_utf8 'x'", "_utf8mb3'x'", "_latin1'x'", "N'x'", "_utf8mb4'' 'x'"])
def test_a_strings_character_set_is_left_out(written: str) -> None:
    assert _mysql(f"SELECT id FROM users WHERE email = {written}") == (
        "SELECT id FROM users WHERE email = 'x'", []
    )


@pytest.mark.parametrize("written", ["_latin1'é'", "_binary'x'", "_utf16'x'", "_utf8mb4 0x41"])
def test_a_character_set_that_changes_the_text_is_flagged(written: str) -> None:
    converted, notes = _mysql(f"SELECT {written}", typed=False)
    assert converted.startswith("SELECT _") and len(notes) == 1
    assert "names the character set of its literal" in notes[0][1]


@pytest.mark.parametrize("name", ["utf8mb4_bin", "utf8mb4_0900_as_cs", "utf8mb4_0900_bin"])
def test_a_case_sensitive_collate_is_left_out(name: str) -> None:
    assert _mysql(f"SELECT id FROM users WHERE email = 'x' COLLATE {name}") == (
        "SELECT id FROM users WHERE email = 'x'", []
    )


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        # COLLATE binds more tightly than any operator: only the collation is left out.
        ("(flags + 1) COLLATE utf8mb4_bin * 2", "(flags + 1) * 2"),
        ("flags * id COLLATE utf8mb4_bin * 2", "flags * id * 2"),
        ("2 + flags COLLATE utf8mb4_bin * 3", "2 + flags * 3"),
        ("flags COLLATE `utf8mb4_bin` + 1", "flags + 1"),
        ("-flags COLLATE 'utf8mb4_bin' * 2", "-flags * 2"),
        ("email COLLATE utf8mb4_bin COLLATE utf8mb4_0900_bin", "email"),
        ("CONCAT(email, 'x') COLLATE utf8mb4_bin LIKE 'a%'", "email || 'x' LIKE 'a%'"),
    ],
)
def test_what_follows_a_collate_is_kept(value: str, expected: str) -> None:
    assert _mysql(f"SELECT {value} FROM users") == (f"SELECT {expected} FROM users", [])


def test_a_collate_with_no_name_is_not_read() -> None:
    assert [code for code, _ in _mysql("SELECT email COLLATE FROM users")[1]] == ["PARSE_ERROR"]


def test_a_case_insensitive_collate_is_left_out_and_flagged_once() -> None:
    converted, notes = _mysql(
        "SELECT id FROM users WHERE email = 'x' COLLATE utf8mb4_unicode_ci ORDER BY phone COLLATE utf8mb4_unicode_ci"
    )
    assert converted == "SELECT id FROM users WHERE email = 'x' ORDER BY phone NULLS FIRST"
    assert len(notes) == 1 and "use LOWER(...) on both sides" in notes[0][1]


def test_a_postgresql_collate_aurora_dsql_lacks_is_flagged_as_written() -> None:
    sql = """SELECT a COLLATE "en_US", b COLLATE app."ci" FROM t"""
    converted, notes = _postgres(sql)
    assert converted == sql
    assert [code for code, _ in notes] == ["COLLATION_REFUSED"]
    assert 'COLLATE "en_US", app."ci" names collations' in notes[0][1]


@pytest.mark.parametrize("name", ['"C"', '"POSIX"', '"default"', 'pg_catalog."C"'])
def test_a_postgresql_collate_aurora_dsql_has_stays_automatic(name: str) -> None:
    sql = f"SELECT a FROM t ORDER BY a COLLATE {name}"
    assert _postgres(sql) == (sql, [])


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ('CREATE TABLE t (id BIGINT PRIMARY KEY, a TEXT COLLATE "en_US", b TEXT COLLATE "C")',
         'CREATE TABLE t (id BIGINT PRIMARY KEY, a TEXT, b TEXT COLLATE "C")'),
        ('ALTER TABLE t ADD COLUMN a TEXT COLLATE "en_US"', "ALTER TABLE t ADD COLUMN a TEXT"),
    ],
)
def test_a_postgresql_columns_collate_is_dropped_as_schema_conversion_drops_it(sql: str, expected: str) -> None:
    converted, notes = _postgres(sql)
    assert converted == expected
    assert [code for code, _ in notes] == ["COLUMN_TYPE"]
    assert "Column a: PostgreSQL collation 'en_US' is dropped" in notes[0][1]


@pytest.mark.parametrize(
    ("body", "names"),
    [
        ('SELECT t.a COLLATE "en_US" AS a, t.b COLLATE app.ci AS b FROM t', ('"en_US"', "app.ci")),
        ('SELECT t.a FROM t ORDER BY t.a COLLATE "C"', ()),
        ("SELECT 'x COLLATE \"en_US\"'::text AS a, t.\"COLLATE\" FROM t", ()),
        ("SELECT COLLATION FOR (t.a) AS a FROM t", ()),
    ],
)
def test_a_postgresql_views_collate_is_flagged_in_both_steps(body: str, names: "tuple[str, ...]") -> None:
    view = ViewDef(name="public.v", definition=f"{body};")
    assert pg_view_collations(view.definition) == names
    converted = SchemaConverter(source_type=SourceType.POSTGRES).convert_view(view)
    report = CompatibilityAssessor(source_type=SourceType.POSTGRES).assess(SourceInventory(views=[view]))
    noted = [w for w in converted.warnings if "does not have: it accepts only C" in w.message]
    found = [f for f in report.items if f.kind == "VIEW"]
    assert body in converted.target_ddl  # carried as PostgreSQL wrote it
    assert len(noted) == bool(names)
    assert [f.classification for f in found] == [Classification.MANUAL if names else Classification.AUTO]


# ---------------------------------------------------------------------------
# Full-text search
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "search",
    [
        "MATCH(title, body) AGAINST('db' IN BOOLEAN MODE)",
        "MATCH(title) AGAINST(? WITH QUERY EXPANSION)",
        "MATCH(p.title) AGAINST('db')",
    ],
)
def test_full_text_search_is_left_as_written_and_flagged(search: str) -> None:
    sql = f"SELECT id FROM posts AS p WHERE {search}"
    converted, notes = _mysql(sql)
    assert converted == sql
    assert [code for code, _ in notes] == ["MYSQL_SEMANTICS"] and "full-text search" in notes[0][1]


def test_a_column_named_match_still_reads() -> None:
    assert _mysql("SELECT t.match FROM t")[1] == []


# ---------------------------------------------------------------------------
# Bit-value and hexadecimal literals
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT id FROM users WHERE active = b'1'", "SELECT id FROM users WHERE active = 1"),
        ("SELECT id FROM users WHERE active IN (b'0', 0x01)", "SELECT id FROM users WHERE active IN (0, 1)"),
        ("SELECT id FROM users WHERE paid = 0x01", "SELECT id FROM users WHERE CAST(paid AS INT) = 1"),
        ("SELECT CASE active WHEN b'1' THEN 'y' END FROM users", "SELECT CASE active WHEN 1 THEN 'y' END FROM users"),
        ("SELECT flags & 0x04, 0x1F + 1 FROM users", "SELECT flags & 4, 31 + 1 FROM users"),
        ("UPDATE users SET active = b'0' WHERE id = 1", "UPDATE users SET active = 0 WHERE id = 1"),
        ("INSERT INTO users (id, active) VALUES (1, b'1'), (2, b'0')",
         "INSERT INTO users (id, active) VALUES (1, 1), (2, 0)"),
        # Bytes beside bytes; a BINARY(n) stores its value filled with zero bytes.
        ("SELECT id FROM users WHERE vb = x'4142'",
         r"SELECT id FROM users WHERE vb = CAST('\x4142' AS BYTEA)"),
        ("SELECT id FROM users WHERE vb = _binary'ab'",
         r"SELECT id FROM users WHERE vb = CAST('\x6162' AS BYTEA)"),
        ("INSERT INTO users (id, uuid, vb) VALUES (1, 0x4142, 0x4142)",
         rf"INSERT INTO users (id, uuid, vb) VALUES (1, CAST('\x4142{'00' * 14}' AS BYTEA), CAST('\x4142' AS BYTEA))"),
        ("SELECT id FROM users WHERE email = _binary'ab'", "SELECT id FROM users WHERE email = 'ab'"),
    ],
)
def test_a_bit_or_hex_literal_is_written_as_what_it_meets(sql: str, expected: str) -> None:
    assert _mysql(sql) == (expected, [])


def test_a_bit_default_is_the_columns_number() -> None:
    converted, _ = _mysql("CREATE TABLE t (id INT PRIMARY KEY, active BIT(1) DEFAULT b'1')")
    assert converted == "CREATE TABLE t (id INT PRIMARY KEY, active SMALLINT DEFAULT 1)"


@pytest.mark.parametrize(
    ("sql", "typed"),
    [
        ("SELECT id FROM users WHERE active = b'1'", False),  # no Evaluation: BIT or BINARY
        ("SELECT id FROM users WHERE email = 0x41", True),
        ("SELECT IFNULL(active, b'0') FROM users", True),
        ("SELECT b'101'", True),
        ("SELECT id FROM users WHERE flags = 0x010000000000000001", True),  # MySQL's numbers have 64 bits
    ],
)
def test_a_bit_or_hex_literal_of_unknown_meaning_is_flagged(sql: str, typed: bool) -> None:
    _, notes = _mysql(sql, typed=typed)
    assert [code for code, _ in notes] == ["BIT_STRING"]


# ---------------------------------------------------------------------------
# WITH ROLLUP in a view
# ---------------------------------------------------------------------------


def test_a_views_with_rollup_is_converted_and_reviewed() -> None:
    view = ViewDef(
        name="shop.v",
        definition="CREATE VIEW `shop`.`v` AS select `u`.`flags` AS `flags`,count(0) AS `n` from `shop`.`users` `u` "
        "group by `u`.`flags` with rollup",
    )
    converted = SchemaConverter(source_type=SourceType.MYSQL).convert_view(view, tables=[_USERS])
    assert 'GROUP BY ROLLUP ( "u"."flags" )' in " ".join(converted.target_ddl.split())
    assert ["check the result" in w.message for w in converted.warnings] == [True]
    report = CompatibilityAssessor(source_type=SourceType.MYSQL).assess(SourceInventory(tables=[_USERS], views=[view]))
    advice = [f for f in report.items if f.kind == "VIEW"]
    assert [f.classification for f in advice] == [Classification.MANUAL]
    assert "compare its rows with the source's" in advice[0].recommendation
