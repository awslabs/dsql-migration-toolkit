# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The Query Converter's CREATE TABLE / ALTER TABLE column types, as Schema Conversion
writes them.

MySQL: sqlglot wrote an unsigned or 3-byte type under its own name (BIGINT UNSIGNED as
UBIGINT, INT UNSIGNED as UINT, MEDIUMINT, YEAR, ENUM, ...), which Aurora DSQL refuses (42704),
and the statement was graded "Converted cleanly". PostgreSQL: an array column (``int[]``),
which Aurora DSQL has no column type for (0A000), was graded clean too.
"""

from __future__ import annotations

import re

import pytest
import sqlglot
from sqlglot import exp

from dsql_migrator.core.models import Classification, SourceType, TableDef, ViewDef
from dsql_migrator.core.models import ColumnDef as SourceColumn
from dsql_migrator.core.query_converter import QueryConverter, StatementKind

AUTO, MANUAL = Classification.AUTO, Classification.MANUAL


def _mysql(sql: str):
    return QueryConverter().convert(sql)


def _pg(sql: str):
    return QueryConverter(source_type=SourceType.POSTGRES).convert(sql)


def _codes(result) -> list[str]:
    return [w.code for w in result.warnings]


def _column_type(converted_sql: str, column: str) -> str:
    """The type the converted CREATE TABLE / ALTER TABLE gives ``column``, as written."""
    tree = sqlglot.parse_one(converted_sql, read="postgres")
    column_def = next(c for c in tree.find_all(exp.ColumnDef) if c.name == column)
    return column_def.args["kind"].sql(dialect="postgres")


# sqlglot's own type names, which no PostgreSQL / Aurora DSQL type is called.
_SQLGLOT_TYPE_NAME = re.compile(
    r"\b(UBIGINT|UINT|USMALLINT|UTINYINT|UMEDIUMINT|UDOUBLE|UDECIMAL|UFLOAT|MEDIUMINT|YEAR|"
    r"ENUM|SET|GEOMETRY|BLOB|TINYBLOB|MEDIUMBLOB|LONGBLOB|TINYTEXT|MEDIUMTEXT|LONGTEXT|"
    r"DATETIME|SERIAL|ZEROFILL|UNSIGNED)\b"
)


# --- MySQL: the reported statement ------------------------------------------------------------


def test_the_reported_unsigned_columns_are_written_as_schema_conversion_writes_them() -> None:
    # Was CREATE TABLE p.x (id INT PRIMARY KEY, u UBIGINT, i UINT, s USMALLINT, d UDOUBLE),
    # "Converted cleanly": Aurora DSQL refuses each type (42704).
    result = _mysql(
        "CREATE TABLE p.x (id INT PRIMARY KEY, u BIGINT UNSIGNED, i INT UNSIGNED, "
        "s SMALLINT UNSIGNED, d DOUBLE UNSIGNED)"
    )
    assert result.converted_sql == (
        "CREATE TABLE p.x (id INT PRIMARY KEY, u DECIMAL(20, 0), i BIGINT, s INT, "
        "d DOUBLE PRECISION)"
    )
    # Each widening keeps every value (Schema Conversion notes none): Automatic is right.
    assert result.classification is AUTO
    assert result.statement_kind is StatementKind.DDL


# Every MySQL column type, against Schema Conversion's own map of it.
_MYSQL_TYPES = [
    "TINYINT", "TINYINT(1)", "TINYINT(4)", "TINYINT UNSIGNED", "TINYINT(1) UNSIGNED",
    "SMALLINT UNSIGNED", "MEDIUMINT", "MEDIUMINT UNSIGNED", "INT(11)", "INT UNSIGNED",
    "INTEGER UNSIGNED", "BIGINT(20)", "BIGINT UNSIGNED", "FLOAT", "FLOAT UNSIGNED",
    "FLOAT(7,4)", "DOUBLE", "DOUBLE UNSIGNED", "DOUBLE(10,2)", "DECIMAL(10,2)",
    "DECIMAL(10,2) UNSIGNED", "BIT(1)", "BIT(8)", "BIT(64)", "YEAR", "DATE", "TIME", "TIME(3)",
    "DATETIME", "DATETIME(6)", "TIMESTAMP", "TIMESTAMP(3)", "CHAR(3)", "VARCHAR(10)",
    "BINARY(4)", "VARBINARY(10)", "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT", "TINYBLOB",
    "BLOB", "MEDIUMBLOB", "LONGBLOB", "ENUM('a','b')", "SET('a','b')", "JSON", "GEOMETRY",
]


@pytest.mark.parametrize("mysql_type", _MYSQL_TYPES)
def test_a_mysql_column_type_is_schema_conversions(mysql_type: str) -> None:
    from dsql_migrator.core.converter import map_mysql_type, mysql_spatial_note

    target, note = map_mysql_type(mysql_type)
    # A spatial column's note is the table conversion's (the type map's is a short one).
    message = mysql_spatial_note(mysql_type) if mysql_type == "GEOMETRY" else (
        note.message if note is not None else None
    )
    result = _mysql(f"CREATE TABLE p.x (id INT PRIMARY KEY, c {mysql_type})")
    assert result.converted_sql is not None
    written = _column_type(result.converted_sql, "c")
    expected = exp.DataType.build(target, dialect="postgres").sql(dialect="postgres")
    assert written == expected
    assert not _SQLGLOT_TYPE_NAME.search(written)
    # The step's MANUAL note, word for word, where it gives one; none where it gives none.
    type_notes = [w for w in result.warnings if w.code == "COLUMN_TYPE"]
    if message is None:
        assert result.classification is AUTO and result.warnings == []
    else:
        assert [w.message for w in type_notes] == [f"Column c: {message}"]
        assert result.classification is MANUAL


def test_no_converted_mysql_ddl_names_a_sqlglot_type() -> None:
    columns = ", ".join(f"c{i} {t}" for i, t in enumerate(_MYSQL_TYPES))
    for sql in (
        f"CREATE TABLE p.x (id INT PRIMARY KEY, {columns})",
        "ALTER TABLE p.x ADD COLUMN a BIGINT UNSIGNED, ADD COLUMN b MEDIUMINT, ADD COLUMN c YEAR",
        "CREATE TABLE p.x (id SERIAL, z INT ZEROFILL, m INT3, n MIDDLEINT, r REAL, l LONG)",
    ):
        result = _mysql(sql)
        assert result.converted_sql is not None, sql
        # Only the type names: a CHECK's literal ('a', 'b') is not one.
        types = [
            c.args["kind"].sql(dialect="postgres")
            for c in sqlglot.parse_one(result.converted_sql, read="postgres").find_all(
                exp.ColumnDef
            )
        ]
        assert not [t for t in types if _SQLGLOT_TYPE_NAME.search(t)], (sql, types)


@pytest.mark.parametrize(
    ("mysql_type", "written"),
    [
        # MySQL's own words, which sqlglot read as another type: INT8 is a BIGINT (sqlglot: a
        # TINYINT), REAL a DOUBLE (a FLOAT), LONG a MEDIUMTEXT (a BIGINT); INT3 / MIDDLEINT a
        # MEDIUMINT (refused); FLOAT UNSIGNED a FLOAT (refused).
        ("INT8", "BIGINT"),
        ("REAL", "DOUBLE PRECISION"),
        ("REAL UNSIGNED", "DOUBLE PRECISION"),
        ("LONG", "TEXT"),
        ("INT3", "INT"),
        ("MIDDLEINT", "INT"),
        ("FLOAT UNSIGNED", "REAL"),
        ("FLOAT(7,4) UNSIGNED", "REAL"),
        # ZEROFILL makes a number UNSIGNED, which the map then widens.
        ("INT ZEROFILL", "BIGINT"),
        ("INT(5) UNSIGNED ZEROFILL", "BIGINT"),
        ("SMALLINT ZEROFILL", "INT"),
        # A bare DECIMAL is MySQL's DECIMAL(10, 0), not Aurora DSQL's numeric default.
        ("DECIMAL", "DECIMAL(10, 0)"),
        ("DECIMAL UNSIGNED", "DECIMAL(10, 0)"),
        # TEXT(n) is the smallest TEXT that holds n; PostgreSQL's text takes no length.
        ("TEXT(100)", "TEXT"),
        ("VARCHAR(10) CHARACTER SET utf8mb4", "VARCHAR(10)"),
    ],
)
def test_a_mysql_type_word_is_read_as_mysql_reads_it(mysql_type: str, written: str) -> None:
    result = _mysql(f"CREATE TABLE p.x (id INT PRIMARY KEY, c {mysql_type})")
    assert result.converted_sql is not None
    assert _column_type(result.converted_sql, "c") == written
    assert result.classification is AUTO


def test_a_mysql_type_outside_a_column_is_schema_conversions_too() -> None:
    # A function's RETURNS and a JSON_TABLE column were written UINT / UBIGINT / YEAR.
    result = _mysql(
        "CREATE FUNCTION f(a MEDIUMINT) RETURNS BIGINT UNSIGNED DETERMINISTIC RETURN a"
    )
    assert result.converted_sql == (
        "CREATE FUNCTION f(a INT) RETURNS DECIMAL(20, 0) IMMUTABLE AS RETURN a"
    )
    result = _mysql(
        "SELECT * FROM JSON_TABLE('[1]', '$[*]' COLUMNS (id INT UNSIGNED PATH '$', "
        "y YEAR PATH '$')) jt"
    )
    assert "COLUMNS(id BIGINT PATH '$', y SMALLINT PATH '$')" in result.converted_sql
    assert _codes(result) == ["COLUMN_TYPE"]
    assert result.warnings[0].message.startswith("Column y: MySQL YEAR")


def test_a_real_cast_is_a_double_as_in_mysql() -> None:
    # MySQL's CAST(x AS REAL) is a DOUBLE; sqlglot wrote a 4-byte REAL, losing digits.
    assert _mysql("SELECT CAST(x AS REAL) FROM t").converted_sql == (
        "SELECT CAST(x AS DOUBLE PRECISION) FROM t"
    )


def test_an_enum_column_gets_schema_conversions_check() -> None:
    result = _mysql("CREATE TABLE p.x (id INT PRIMARY KEY, e ENUM('a','b') NOT NULL)")
    assert result.converted_sql == (
        "CREATE TABLE p.x (id INT PRIMARY KEY, e TEXT NOT NULL CHECK (e IN ('a', 'b')))"
    )
    assert _codes(result) == ["COLUMN_TYPE"]
    assert "the SAME allowed values" in result.warnings[0].message


def test_a_tinyint_1_default_is_written_as_a_boolean() -> None:
    # Aurora DSQL refuses DEFAULT 1 on a boolean column (42804).
    result = _mysql(
        "CREATE TABLE p.x (id INT PRIMARY KEY, a TINYINT(1) DEFAULT 1, b BOOL DEFAULT '0', "
        "c BOOLEAN NOT NULL DEFAULT 0)"
    )
    assert result.converted_sql == (
        "CREATE TABLE p.x (id INT PRIMARY KEY, a BOOLEAN DEFAULT TRUE, b BOOLEAN DEFAULT FALSE, "
        "c BOOLEAN NOT NULL DEFAULT FALSE)"
    )
    (note,) = result.warnings
    assert note.code == "COLUMN_TYPE" and note.message.startswith("Columns a, b, c: TINYINT(1)")


def test_auto_increment_is_an_identity_where_a_bigint_holds_the_column() -> None:
    from dsql_migrator.core.converter import _IDENTITY_CACHE_SIZE

    identity = f"BIGINT GENERATED BY DEFAULT AS IDENTITY (CACHE {_IDENTITY_CACHE_SIZE})"
    for column in ("INT", "INT UNSIGNED", "MEDIUMINT UNSIGNED", "BIGINT", "TINYINT"):
        result = _mysql(f"CREATE TABLE p.x (id {column} NOT NULL AUTO_INCREMENT PRIMARY KEY)")
        assert result.converted_sql == f"CREATE TABLE p.x (id {identity} NOT NULL PRIMARY KEY)"
        assert _codes(result) == ["MYSQL_ONLY_DDL"], column
        assert result.classification is MANUAL
    # A BIGINT UNSIGNED one (numeric(20,0)) cannot be an identity: its AUTO_INCREMENT was
    # dropped without a word.
    result = _mysql("CREATE TABLE p.x (id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY)")
    assert result.converted_sql == "CREATE TABLE p.x (id DECIMAL(20, 0) PRIMARY KEY)"
    (note,) = result.warnings
    assert note.message.startswith("Column id: AUTO_INCREMENT is left out")
    assert identity in note.message


def test_serial_is_mysqls_bigint_unsigned_not_null_unique() -> None:
    # sqlglot wrote SERIAL as an INT identity, not MySQL's BIGINT UNSIGNED range.
    result = _mysql("CREATE TABLE p.x (id SERIAL PRIMARY KEY)")
    assert result.converted_sql == (
        "CREATE TABLE p.x (id DECIMAL(20, 0) PRIMARY KEY NOT NULL UNIQUE)"
    )
    assert _codes(result) == ["MYSQL_ONLY_DDL"]


def test_mysql_table_options_with_no_meaning_on_aurora_dsql_are_left_out() -> None:
    result = _mysql(
        "CREATE TABLE p.x (id INT, PRIMARY KEY (id) USING BTREE) ENGINE=InnoDB "
        "DEFAULT CHARSET=utf8mb4 ROW_FORMAT=DYNAMIC KEY_BLOCK_SIZE=8 STATS_PERSISTENT=1"
    )
    # KEY_BLOCK_SIZE / STATS_PERSISTENT were written WITH (...), storage parameters Aurora
    # DSQL refuses, and USING BTREE stayed in the key.
    assert result.converted_sql == "CREATE TABLE p.x (id INT, PRIMARY KEY (id))"
    assert result.classification is AUTO


def test_mysql_table_options_aurora_dsql_reads_otherwise_are_noted() -> None:
    result = _mysql(
        "CREATE TABLE p.x (id INT PRIMARY KEY) AUTO_INCREMENT=100 COLLATE=utf8mb4_bin"
    )
    assert result.converted_sql == "CREATE TABLE p.x (id INT PRIMARY KEY)"
    assert _codes(result) == ["MYSQL_ONLY_DDL", "MYSQL_ONLY_DDL"]
    messages = " ".join(w.message for w in result.warnings)
    assert "RESTART WITH 100" in messages and "utf8mb4_bin" in messages


@pytest.mark.parametrize(
    ("sql", "says"),
    [
        ("CREATE TABLE p.x (id INT PRIMARY KEY, k INT, KEY ix (k))", "CREATE INDEX ASYNC"),
        (
            "CREATE TABLE p.x (id INT PRIMARY KEY, k INT, UNIQUE KEY uk (k))",
            "CREATE UNIQUE INDEX ASYNC",
        ),
        ("ALTER TABLE p.x ADD INDEX ix (a)", "CREATE INDEX ASYNC"),
        (
            "CREATE TABLE p.x (id INT PRIMARY KEY, u TIMESTAMP DEFAULT CURRENT_TIMESTAMP "
            "ON UPDATE CURRENT_TIMESTAMP)",
            "Column u: ON UPDATE is MySQL-only",
        ),
        ("CREATE TABLE p.x (id INT PRIMARY KEY, v INT INVISIBLE)", "Column v: INVISIBLE"),
        ("CREATE TABLE p.x (id INT PRIMARY KEY, c VARCHAR(3) COLLATE utf8mb4_bin)", "Column c: "),
        # sqlglot could only read these as written (a Command): they passed as Automatic.
        ("CREATE TABLE p.x (id INT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 4", "by hand"),
        ("ALTER TABLE p.x ENGINE=InnoDB", "by hand"),
        ("ALTER TABLE p.x AUTO_INCREMENT=5", "RESTART WITH 5"),
    ],
)
def test_a_mysql_only_ddl_clause_is_flagged(sql: str, says: str) -> None:
    result = _mysql(sql)
    assert result.classification is MANUAL, result.converted_sql
    assert "MYSQL_ONLY_DDL" in _codes(result)
    assert any(says in w.message for w in result.warnings), [w.message for w in result.warnings]


def test_an_add_column_position_is_left_out_with_a_note() -> None:
    result = _mysql(
        "ALTER TABLE p.x ADD COLUMN b INT UNSIGNED AFTER a, ADD COLUMN c INT FIRST, "
        "ALGORITHM=INPLACE, LOCK=NONE"
    )
    # Aurora DSQL has no FIRST / AFTER, ALGORITHM or LOCK (42601).
    assert result.converted_sql == "ALTER TABLE p.x ADD COLUMN b BIGINT, ADD COLUMN c INT"
    (note,) = result.warnings
    assert note.message.startswith("Columns b, c: The position (FIRST / AFTER) is left out")


@pytest.mark.parametrize(
    ("sql", "converted"),
    [
        (
            "ALTER TABLE p.x MODIFY COLUMN u INT UNSIGNED NOT NULL",
            "ALTER TABLE p.x MODIFY COLUMN u BIGINT NOT NULL",
        ),
        (
            "ALTER TABLE p.x CHANGE COLUMN u v SMALLINT UNSIGNED",
            "ALTER TABLE p.x CHANGE COLUMN u v INT",
        ),
    ],
)
def test_modify_and_change_column_are_flagged(sql: str, converted: str) -> None:
    # Both passed as Automatic, with a sqlglot type name (UINT, USMALLINT) in them.
    result = _mysql(sql)
    assert result.converted_sql == converted
    assert _codes(result) == ["ALTER_COLUMN"]
    assert "cannot change a column's type" in result.warnings[0].message
    assert "3,000 rows" in result.warnings[0].message


def test_an_added_unsigned_column_is_converted() -> None:
    result = _mysql("ALTER TABLE p.x ADD COLUMN u BIGINT UNSIGNED")
    assert result.converted_sql == "ALTER TABLE p.x ADD COLUMN u DECIMAL(20, 0)"
    assert result.classification is AUTO


def test_a_plain_mysql_ddl_is_unchanged() -> None:
    for sql in (
        "CREATE TABLE p.x (id INT PRIMARY KEY, a VARCHAR(10) NOT NULL, b DATE)",
        "ALTER TABLE p.x DROP COLUMN b",
        "ALTER TABLE p.x RENAME COLUMN a TO b",
    ):
        result = _mysql(sql)
        assert result.converted_sql == sql
        assert result.classification is AUTO and result.warnings == []


# --- MySQL: CAST(x AS YEAR) -------------------------------------------------------------------


def test_a_year_cast_is_a_smallint_in_the_query_converter() -> None:
    # CAST(x AS YEAR) passed through, Automatic: Aurora DSQL has no YEAR type (42704).
    result = _mysql("SELECT CAST(x AS YEAR), CONVERT(y, YEAR) FROM t")
    assert result.converted_sql == "SELECT CAST(x AS SMALLINT), CAST(y AS SMALLINT) FROM t"
    assert _codes(result) == ["MYSQL_SEMANTICS"]
    assert "2001-2069 / 1970-1999" in result.warnings[0].message
    # A date's year is its EXTRACT, exact.
    typed = QueryConverter(column_types=[("t", [("d", "date")])]).convert(
        "SELECT CAST(d AS YEAR) FROM t"
    )
    assert typed.converted_sql == "SELECT CAST(EXTRACT(YEAR FROM d) AS SMALLINT) FROM t"
    assert typed.classification is AUTO


def test_a_year_cast_is_a_smallint_in_a_converted_view() -> None:
    # Schema Conversion's view converter wrote it the same way: graded Automatic.
    from dsql_migrator.core.converter import SchemaConverter

    table = TableDef(
        name="shop.t",
        columns=[
            SourceColumn(name="id", mysql_type="int", nullable=False),
            SourceColumn(name="d", mysql_type="date"),
            SourceColumn(name="n", mysql_type="int"),
        ],
        primary_key=["id"],
    )
    view = SchemaConverter().convert_view(
        ViewDef(
            name="shop.v",
            definition="select cast(`t`.`d` as year) AS `y`, cast(`t`.`n` as year) AS `z` "
            "from `shop`.`t` `t`",
        ),
        tables=[table],
    )
    ddl = " ".join(view.target_ddl.split())
    assert "AS YEAR" not in ddl
    assert 'CAST(EXTRACT(YEAR FROM "t"."d") AS SMALLINT)' in ddl
    assert 'CAST("t"."n" AS SMALLINT)' in ddl
    assert any(
        "CAST(x AS YEAR)" in w.message and w.classification is MANUAL for w in view.warnings
    )


# --- PostgreSQL: a column type Aurora DSQL has no form of -------------------------------------


@pytest.mark.parametrize(
    ("column", "written"),
    [
        ("a int[]", "int[]"),
        ("a text[]", "text[]"),
        ("a integer ARRAY", "int[]"),
        ("a int[3]", "int[]"),
        ("a varchar(3)[]", "varchar(3)[]"),
        ("a int[][]", "int[][]"),
        ("a double precision[]", "double precision[]"),
    ],
)
def test_a_postgresql_array_column_is_jsonb_as_schema_conversion_writes_it(
    column: str, written: str
) -> None:
    from dsql_migrator.core.converter_postgres import substitute_pg_unsupported_type

    # Graded clean, while Aurora DSQL refuses an array column (0A000).
    result = _pg(f"CREATE TABLE p.x (id int PRIMARY KEY, {column})")
    assert result.converted_sql == "CREATE TABLE p.x (id INT PRIMARY KEY, a JSONB)"
    assert result.classification is MANUAL
    target, note = substitute_pg_unsupported_type(written)
    assert target == "jsonb"
    assert [w.message for w in result.warnings] == [f"Column a: {note}"]
    assert _codes(result) == ["COLUMN_TYPE"]


def test_an_added_postgresql_array_column_is_flagged() -> None:
    result = _pg("ALTER TABLE p.x ADD COLUMN a int[]")
    assert result.converted_sql == "ALTER TABLE p.x ADD COLUMN a JSONB"
    assert _codes(result) == ["COLUMN_TYPE"]


def test_an_array_columns_default_is_left_for_the_user_to_rewrite() -> None:
    result = _pg("CREATE TABLE p.x (a int PRIMARY KEY, b int[] DEFAULT '{}')")
    assert result.converted_sql == "CREATE TABLE p.x (a INT PRIMARY KEY, b JSONB DEFAULT '{}')"
    assert result.warnings[0].message.endswith(
        "Its DEFAULT is left as written: write it as a jsonb value (an empty array is "
        "'[]'::jsonb)."
    )


@pytest.mark.parametrize(
    "sql",
    [
        # An array is a value Aurora DSQL supports in an expression, a cast, a function's
        # output: only an array COLUMN is refused.
        "SELECT CAST(x AS INT[]) FROM t",
        "SELECT x::int[] FROM t",
        "SELECT ARRAY[1, 2]",
        "SELECT '{1,2}'::int[] @> ARRAY[1]",
        "SELECT * FROM t WHERE id = ANY(ARRAY[1, 2])",
        "SELECT array_agg(a) FROM t",
        "UPDATE t SET tags = ARRAY['a'] WHERE id = 1",
    ],
)
def test_an_array_in_an_expression_is_not_flagged(sql: str) -> None:
    result = _pg(sql)
    assert result.converted_sql is not None
    assert "COLUMN_TYPE" not in _codes(result)
    assert result.classification is AUTO


def test_other_postgresql_types_aurora_dsql_lacks_are_schema_conversions() -> None:
    from dsql_migrator.core.converter_postgres import substitute_pg_unsupported_type

    result = _pg(
        "CREATE TABLE p.x (a money, b xml, c int4range, g bit(3), i tsvector, f my_domain)"
    )
    assert result.converted_sql == (
        "CREATE TABLE p.x (a DECIMAL(23, 4), b TEXT, c TEXT, g TEXT, i TEXT, f my_domain)"
    )
    # A domain (CREATE DOMAIN is supported on Aurora DSQL) is left as written.
    notes = [w.message for w in result.warnings]
    for column, written in (("a", "money"), ("b", "xml"), ("c", "int4range"), ("g", "bit(3)")):
        _target, note = substitute_pg_unsupported_type(written)
        assert f"Column {column}: {note}" in notes


def test_a_postgresql_alter_column_type_is_flagged() -> None:
    # Aurora DSQL's ALTER TABLE has no ALTER COLUMN ... TYPE.
    result = _pg("ALTER TABLE p.x ALTER COLUMN a TYPE bigint")
    assert result.classification is MANUAL
    assert _codes(result) == ["ALTER_COLUMN"]
    assert "cannot change a column's type" in result.warnings[0].message


def test_a_plain_postgresql_ddl_is_unchanged() -> None:
    for sql in (
        "CREATE TABLE p.x (id INT PRIMARY KEY, a TEXT NOT NULL, b JSONB, c TIMESTAMPTZ)",
        "ALTER TABLE p.x ADD COLUMN d BIGINT",
    ):
        result = _pg(sql)
        assert result.converted_sql == sql
        assert result.classification is AUTO and result.warnings == []


# --- Only a table's column: a function's parameter or a SELECT's column list keeps its type ----


@pytest.mark.parametrize(
    "sql",
    [
        # Arrays are values Aurora DSQL supports in an expression, a function's parameter and
        # its result (a CREATE FUNCTION argtype can be an array type): each was rewritten to
        # jsonb and graded Manual, as a table's column is.
        "SELECT * FROM JSONB_TO_RECORDSET('[{\"id\":1,\"tags\":[\"a\"]}]') AS x(id INT, "
        "tags TEXT[])",
        "SELECT * FROM JSON_TO_RECORD('{\"a\":1}') AS x(a INT, b MONEY, c INT[])",
        "CREATE FUNCTION f(a INT[]) RETURNS INT[] LANGUAGE sql AS $$ SELECT a $$",
        # A VARIADIC parameter must be an array: jsonb made the CREATE FUNCTION invalid.
        "CREATE FUNCTION f(VARIADIC a INT[]) RETURNS INT LANGUAGE sql AS $$ SELECT 1 $$",
        "CREATE PROCEDURE p(ids BIGINT[]) LANGUAGE sql AS $$ DELETE FROM t WHERE id = ANY(ids) $$",
        "CREATE FUNCTION f() RETURNS TABLE (x INT[], y TEXT) LANGUAGE sql AS "
        "$$ SELECT ARRAY[1], 'a' $$",
    ],
)
def test_a_postgresql_array_outside_a_table_column_is_left_alone(sql: str) -> None:
    result = _pg(sql)
    assert result.converted_sql == sql
    assert result.classification is AUTO and result.warnings == []


def test_a_mysql_parameter_is_mapped_but_takes_no_check() -> None:
    from dsql_migrator.core.query_converter import _ENUM_OUTSIDE_A_TABLE

    # A CHECK on a parameter is no PostgreSQL: f(e TEXT CHECK (e IN ('x', 'y'))) was written.
    result = _mysql(
        "CREATE FUNCTION f(a INT UNSIGNED, e ENUM('x','y')) RETURNS INT DETERMINISTIC RETURN a"
    )
    assert result.converted_sql == (
        "CREATE FUNCTION f(a BIGINT, e TEXT) RETURNS INT IMMUTABLE AS RETURN a"
    )
    routine, parameter = result.warnings
    assert routine.code == "STORED_PROGRAM"
    assert parameter.message == f"Column e: {_ENUM_OUTSIDE_A_TABLE}"


# --- ALTER TABLE ... ADD COLUMN: Aurora DSQL's takes a name and a type only --------------------


def test_an_added_enum_column_gets_no_check() -> None:
    from dsql_migrator.core.cdc_schema_evolve import _ADDED_ENUM_WARNING

    # Was ADD COLUMN c TEXT CHECK (c IN ('a', 'b')), with Schema Conversion's note that the
    # CHECK keeps the values: Aurora DSQL's ADD COLUMN takes no constraint.
    result = _mysql("ALTER TABLE p.x ADD COLUMN c ENUM('a','b')")
    assert result.converted_sql == "ALTER TABLE p.x ADD COLUMN c TEXT"
    assert [w.message for w in result.warnings] == [f"Column c: {_ADDED_ENUM_WARNING}"]
    assert result.classification is MANUAL


def test_an_added_auto_increment_column_gets_no_identity() -> None:
    # Was ADD COLUMN id BIGINT GENERATED BY DEFAULT AS IDENTITY (CACHE 65536): Aurora DSQL's
    # ADD COLUMN takes no identity.
    result = _mysql("ALTER TABLE p.x ADD COLUMN id INT AUTO_INCREMENT")
    assert result.converted_sql == "ALTER TABLE p.x ADD COLUMN id INT"
    (note,) = result.warnings
    assert note.code == "MYSQL_ONLY_DDL"
    assert note.message.startswith("Column id: AUTO_INCREMENT is left out")
    assert "ADD COLUMN does not take" in note.message and "CREATE TABLE" in note.message


@pytest.mark.parametrize(
    ("source", "sql", "converted"),
    [
        (
            "mysql",
            "ALTER TABLE p.x ADD COLUMN u INT UNSIGNED NOT NULL DEFAULT 0",
            "ALTER TABLE p.x ADD COLUMN u BIGINT NOT NULL DEFAULT 0",
        ),
        ("mysql", "ALTER TABLE p.x ADD COLUMN u INT UNIQUE", None),
        ("postgresql", "ALTER TABLE p.x ADD COLUMN u int NOT NULL", None),
        ("postgresql", "ALTER TABLE p.x ADD COLUMN u int DEFAULT 0", None),
        ("postgresql", "ALTER TABLE p.x ADD COLUMN u int CHECK (u > 0)", None),
        ("postgresql", "ALTER TABLE p.x ADD COLUMN u int PRIMARY KEY", None),
        ("postgresql", "ALTER TABLE p.x ADD COLUMN u int REFERENCES p.y (id)", None),
        ("postgresql", "ALTER TABLE p.x ADD COLUMN u int GENERATED ALWAYS AS (a + 1) STORED",
         None),
        ("postgresql", "ALTER TABLE p.x ADD COLUMN u bigint GENERATED BY DEFAULT AS IDENTITY",
         None),
    ],
)
def test_an_add_column_constraint_is_flagged(
    source: str, sql: str, converted: "str | None"
) -> None:
    from dsql_migrator.core.query_converter import _ADD_COLUMN_CONSTRAINT

    # Each was "Converted cleanly"; Aurora DSQL's ADD COLUMN takes no constraint.
    result = _mysql(sql) if source == "mysql" else _pg(sql)
    assert result.converted_sql == (converted or sql.replace(" int", " INT").replace(
        " bigint", " BIGINT"
    ))
    assert result.classification is MANUAL
    assert [(w.code, w.message) for w in result.warnings] == [
        ("ALTER_COLUMN", f"Column u: {_ADD_COLUMN_CONSTRAINT}")
    ]


def test_an_add_columns_null_and_default_null_are_left_out() -> None:
    # A new column is NULL without either; MySQL's SHOW CREATE TABLE writes DEFAULT NULL on
    # every nullable column.
    result = _mysql("ALTER TABLE p.x ADD COLUMN c VARCHAR(10) DEFAULT NULL, ADD COLUMN d INT NULL")
    assert result.converted_sql == "ALTER TABLE p.x ADD COLUMN c VARCHAR(10), ADD COLUMN d INT"
    assert result.classification is AUTO
    result = _pg("ALTER TABLE p.x ADD COLUMN c int NULL DEFAULT NULL")
    assert result.converted_sql == "ALTER TABLE p.x ADD COLUMN c INT"
    assert result.classification is AUTO
    # In CREATE TABLE they stand.
    sql = "CREATE TABLE p.x (id INT PRIMARY KEY, c INT NULL DEFAULT NULL)"
    assert _pg(sql).converted_sql == sql


def test_an_added_array_columns_default_is_set_after_the_add() -> None:
    from dsql_migrator.core.query_converter import _ADD_COLUMN_CONSTRAINT

    result = _pg("ALTER TABLE p.x ADD COLUMN a int[] DEFAULT '{}'")
    assert result.converted_sql == "ALTER TABLE p.x ADD COLUMN a JSONB DEFAULT '{}'"
    type_note, add_note = result.warnings
    # Not "write it as a jsonb value", a DEFAULT ADD COLUMN refuses too.
    assert type_note.message.endswith(
        "Its DEFAULT is left as written, and ADD COLUMN takes none: once the column is added, "
        "set it with ALTER TABLE ... ALTER COLUMN a SET DEFAULT ..., as a jsonb value (an "
        "empty array is '[]'::jsonb)."
    )
    assert add_note.message == f"Column a: {_ADD_COLUMN_CONSTRAINT}"


def test_an_array_columns_default_null_needs_no_rewrite() -> None:
    result = _pg("CREATE TABLE p.x (a int PRIMARY KEY, b int[] DEFAULT NULL)")
    assert result.converted_sql == "CREATE TABLE p.x (a INT PRIMARY KEY, b JSONB DEFAULT NULL)"
    assert "DEFAULT" not in result.warnings[0].message


# --- ALTER TABLE ... ADD CONSTRAINT: as Aurora DSQL takes it -----------------------------------


@pytest.mark.parametrize("source", ["mysql", "postgresql"])
@pytest.mark.parametrize(
    ("sql", "name"),
    [
        ("ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY (pid) REFERENCES p (id)", "fk"),
        ("ALTER TABLE t ADD CONSTRAINT ck CHECK (a > 0)", "ck"),
        ("ALTER TABLE t ADD FOREIGN KEY (pid) REFERENCES p (id)", "<its name>"),
    ],
)
def test_an_added_check_or_foreign_key_is_written_not_valid(
    source: str, sql: str, name: str
) -> None:
    # "Converted cleanly", and Aurora DSQL refuses it (FeatureNotSupported): it adds a CHECK
    # or FOREIGN KEY only NOT VALID.
    result = _mysql(sql) if source == "mysql" else _pg(sql)
    assert result.converted_sql == f"{sql} NOT VALID"
    assert result.classification is MANUAL
    (note,) = result.warnings
    assert note.code == "ADD_CONSTRAINT"
    assert note.message.startswith("NOT VALID is added")
    assert f"ALTER TABLE ASYNC t VALIDATE CONSTRAINT {name}" in note.message


def test_a_pg_dump_foreign_key_is_written_not_valid() -> None:
    result = _pg(
        "ALTER TABLE ONLY public.c ADD CONSTRAINT c_pid_fkey FOREIGN KEY (pid) "
        "REFERENCES public.p(id)"
    )
    assert result.converted_sql == (
        "ALTER TABLE ONLY public.c ADD CONSTRAINT c_pid_fkey FOREIGN KEY (pid) "
        "REFERENCES public.p (id) NOT VALID"
    )
    assert "VALIDATE CONSTRAINT c_pid_fkey" in result.warnings[0].message


def test_a_not_valid_constraint_is_unchanged() -> None:
    sql = "ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY (pid) REFERENCES p (id) NOT VALID"
    result = _pg(sql)
    assert result.converted_sql == sql
    assert result.classification is AUTO and result.warnings == []


@pytest.mark.parametrize(
    ("source", "sql"),
    [
        # sqlglot reads one NOT VALID, at the end: each needs its own. (A MySQL one sqlglot
        # reads only as written, flagged whole.)
        (
            "postgresql",
            "ALTER TABLE t ADD CONSTRAINT a CHECK (x > 0), ADD CONSTRAINT b CHECK (y > 0)",
        ),
        (
            "postgresql",
            "ALTER TABLE t ADD COLUMN c int, ADD CONSTRAINT a CHECK (x > 0), "
            "ADD CONSTRAINT b FOREIGN KEY (c) REFERENCES p (id) NOT VALID",
        ),
        # sqlglot reads these PostgreSQL ones only as written: told from the tokens.
        ("postgresql", "ALTER TABLE t ADD CHECK (a > 0)"),
        (
            "postgresql",
            "ALTER TABLE t ADD CONSTRAINT a CHECK (x > 0) NOT VALID, "
            "ADD CONSTRAINT b CHECK (y > 0)",
        ),
    ],
)
def test_several_added_checks_are_flagged_each_to_be_not_valid(source: str, sql: str) -> None:
    from dsql_migrator.core.query_converter import _NOT_VALID_EACH

    result = _mysql(sql) if source == "mysql" else _pg(sql)
    assert result.classification is MANUAL
    assert _NOT_VALID_EACH in [w.message for w in result.warnings]
    assert "NOT VALID is added" not in " ".join(w.message for w in result.warnings)


def test_an_unread_pg_alter_with_each_constraint_not_valid_is_unflagged() -> None:
    sql = (
        "ALTER TABLE t ADD CONSTRAINT a CHECK (x > 0) NOT VALID, "
        "ADD CONSTRAINT b CHECK (y > 0) NOT VALID"
    )
    result = _pg(sql)
    assert result.converted_sql == sql
    assert "ADD_CONSTRAINT" not in _codes(result)
    # A UNIQUE over a built index is Aurora DSQL's own form.
    result = _pg("ALTER TABLE t ADD CONSTRAINT uq UNIQUE USING INDEX ix")
    assert "ADD_CONSTRAINT" not in _codes(result)


@pytest.mark.parametrize(
    ("source", "sql", "says"),
    [
        ("mysql", "ALTER TABLE t ADD PRIMARY KEY (id)", "cannot add a PRIMARY KEY"),
        ("postgresql", "ALTER TABLE t ADD PRIMARY KEY (id)", "cannot add a PRIMARY KEY"),
        (
            "postgresql",
            "ALTER TABLE ONLY public.t ADD CONSTRAINT t_pkey PRIMARY KEY (id)",
            "cannot add a PRIMARY KEY",
        ),
        ("mysql", "ALTER TABLE t ADD UNIQUE (a)", "UNIQUE USING INDEX"),
        ("postgresql", "ALTER TABLE t ADD CONSTRAINT uq UNIQUE (a)", "UNIQUE USING INDEX"),
        (
            "postgresql",
            "ALTER TABLE t ADD CONSTRAINT p PRIMARY KEY (id), ADD CHECK (a > 0)",
            "cannot add a PRIMARY KEY",
        ),
        ("postgresql", "ALTER TABLE t ADD UNIQUE (a), ADD CHECK (a > 0)", "UNIQUE USING INDEX"),
    ],
)
def test_an_added_primary_key_or_unique_is_flagged(source: str, sql: str, says: str) -> None:
    # Both were "Converted cleanly"; Aurora DSQL's ALTER TABLE has neither form.
    result = _mysql(sql) if source == "mysql" else _pg(sql)
    assert result.classification is MANUAL
    notes = [w for w in result.warnings if w.code == "ADD_CONSTRAINT"]
    assert any(says in w.message for w in notes), [w.message for w in result.warnings]
    assert "NOT VALID" not in (result.converted_sql or "")


def test_a_mysql_named_unique_key_has_the_index_note_only() -> None:
    # ADD UNIQUE KEY uk (a) is an index MySQL names: the index note says what to do.
    result = _mysql("ALTER TABLE t ADD UNIQUE KEY uk (a)")
    assert _codes(result) == ["MYSQL_ONLY_DDL"]


# --- AUTO_INCREMENT: an identity told from the source type -------------------------------------


@pytest.mark.parametrize(
    ("column", "information_schema"),
    [
        ("TINYINT(1)", "tinyint(1)"),
        ("TINYINT(1) UNSIGNED", "tinyint(1) unsigned"),
        ("BOOL", "tinyint(1)"),
        ("TINYINT UNSIGNED", "tinyint unsigned"),
        ("INT ZEROFILL", "int unsigned zerofill"),
    ],
)
def test_an_auto_increment_key_is_an_identity_whatever_the_map_makes_of_its_type(
    column: str, information_schema: str
) -> None:
    from dsql_migrator.core.converter import _IDENTITY_CACHE_SIZE, SchemaConverter

    # A TINYINT(1) key was BOOLEAN with its AUTO_INCREMENT left out ("cannot hold this
    # column's range"); Schema Conversion makes it a bigint identity.
    result = _mysql(f"CREATE TABLE p.x (id {column} AUTO_INCREMENT PRIMARY KEY)")
    identity = f"BIGINT GENERATED BY DEFAULT AS IDENTITY (CACHE {_IDENTITY_CACHE_SIZE})"
    assert result.converted_sql == f"CREATE TABLE p.x (id {identity} PRIMARY KEY)"
    (note,) = result.warnings  # no TINYINT(1)-is-boolean note: the column is a bigint
    assert note.message.startswith("Column id: AUTO_INCREMENT is written BIGINT")
    schema = SchemaConverter().convert_table(
        TableDef(
            name="p.x",
            columns=[SourceColumn(name="id", mysql_type=information_schema, nullable=False)],
            primary_key=["id"],
            auto_increment_column="id",
        )
    )
    # Schema Conversion's, as the source reports the column.
    assert '"id" BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY' in schema.target_ddl


# --- A MySQL COMMENT: left out with Schema Conversion's note ------------------------------------


@pytest.mark.parametrize(
    ("sql", "converted", "label"),
    [
        (
            "CREATE TABLE p.x (id INT PRIMARY KEY COMMENT 'key', c INT COMMENT 'x') "
            "ENGINE=InnoDB COMMENT='orders'",
            "CREATE TABLE p.x (id INT PRIMARY KEY, c INT)",
            "Columns id, c: ",
        ),
        (
            "CREATE TABLE p.x (id INT PRIMARY KEY) COMMENT 'orders'",
            "CREATE TABLE p.x (id INT PRIMARY KEY)",
            "",
        ),
        (
            "ALTER TABLE p.x ADD COLUMN c INT COMMENT 'x'",
            "ALTER TABLE p.x ADD COLUMN c INT",
            "Column c: ",
        ),
    ],
)
def test_a_mysql_comment_is_left_out_with_a_note(sql: str, converted: str, label: str) -> None:
    from dsql_migrator.core.query_converter import _MYSQL_COMMENT_LEFT_OUT

    # sqlglot dropped it without a word ("Converted cleanly"); Schema Conversion notes it.
    result = _mysql(sql)
    assert result.converted_sql == converted
    assert result.classification is MANUAL
    assert [(w.code, w.message) for w in result.warnings] == [
        ("MYSQL_ONLY_DDL", f"{label}{_MYSQL_COMMENT_LEFT_OUT}")
    ]
