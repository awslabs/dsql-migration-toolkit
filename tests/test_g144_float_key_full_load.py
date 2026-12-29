# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The Full Load reader loads a single-precision float key, every row once.

The page guard stops a read whose page returns the row it was read after. A float key
the cursor does not name exactly meets it at every boundary below the stored float:

- a PostgreSQL ``real`` key: psycopg reads it as the float of its shortest decimal and bound
  that float as a float8, below the stored float4 for about half the values. Its cursor now
  goes back as text, which the server parses as the float4 it is. (Above the stored value, a
  ``real`` followed by another key column passed the rest of that value's rows by, silently.)
- a MySQL ``FLOAT``: MySQL returns the column rounded to 6 significant digits, and no binding
  of that names the stored value. The reader selects it as a DOUBLE expression, which MySQL
  returns exactly.

The doubles below compare as the servers do; no database is reached.
"""

from __future__ import annotations

import re
import struct
from typing import Optional

import pytest

from dsql_migrator.core.exporter import ExportError, keyset_stream
from dsql_migrator.core.models import ColumnDef, TableDef
from dsql_migrator.core.source_dialect import MySQLSourceDialect, PostgresSourceDialect

_MY = MySQLSourceDialect()
_PG = PostgresSourceDialect()


def _f32(value: float) -> float:
    """``value`` rounded to the nearest float4 (a Python float holding it exactly)."""
    return struct.unpack("<f", struct.pack("<f", value))[0]


def _shortest(value: float) -> str:
    """A float4 as PostgreSQL prints it (``extra_float_digits`` > 0): its shortest decimal."""
    for digits in range(1, 10):
        text = f"{value:.{digits}g}"
        if _f32(float(text)) == value:
            return text
    raise AssertionError(value)


class _Result:
    def __init__(self, rows: list[dict]) -> None:
        self._rows = rows

    def mappings(self) -> list[dict]:
        return self._rows


class _FloatSource:
    """A source whose float key column ``f`` holds float4 values, read and compared the way
    ``engine`` and its driver do:

    - ``mysql``: the column is returned rounded to 6 significant digits, ``f * 1e0`` exactly;
      a bound float is a DOUBLE, to which the stored FLOAT widens exactly.
    - ``postgresql``: returned as the float psycopg parses from its shortest decimal; a bound
      float is a float8 (as above), a bound text is parsed into a float4.
    """

    def __init__(self, engine: str, key: tuple[str, ...], rows: list[dict]) -> None:
        self.engine, self.key = engine, key
        self.rows = sorted(rows, key=lambda r: tuple(r[c] for c in key))
        self.executed: list[tuple[str, dict]] = []

    def _out(self, row: dict, sql: str) -> dict:
        f = row["f"]
        if self.engine == "postgresql":
            return {**row, "f": float(_shortest(f))}
        return {**row, "f": f if "`f` * 1e0 AS `f`" in sql else float(f"{f:.6g}")}

    def _bound(self, column: str, value: object) -> object:
        if column != "f" or not isinstance(value, str):
            return value
        # MySQL compares a string with a FLOAT column as a DOUBLE; PostgreSQL parses an
        # untyped parameter in the column's own type, a float4.
        return float(value) if self.engine == "mysql" else _f32(float(value))

    def execute(self, statement: object, parameters: Optional[dict] = None) -> _Result:
        sql, params = str(statement), dict(parameters or {})
        self.executed.append((sql, params))
        assert len(self.executed) <= 4 * len(self.rows) + 10, "the read never ended"
        rows = self.rows
        where = re.search(r" WHERE (.*) ORDER BY ", sql)
        if where:
            q = "`" if self.engine == "mysql" else '"'
            expr = where[1]
            row_value = re.fullmatch(r"\((.*)\) > \((.*)\)", expr)
            if row_value:  # PostgreSQL's ("n", "f") > (:last_0, :last_1)
                columns = [c.strip().strip('"') for c in row_value[1].split(",")]
                names = [n.strip()[1:] for n in row_value[2].split(",")]
                rows = [r for r in rows if tuple(r[c] for c in columns)
                        > tuple(self._bound(c, params[n]) for c, n in zip(columns, names))]
            else:
                expr = re.sub(rf"{q}(\w+){q} > :(\w+)", r"_gt(row, '\1', '\2')", expr)
                expr = re.sub(rf"{q}(\w+){q} = :(\w+)", r"_eq(row, '\1', '\2')", expr)
                expr = expr.replace(" AND ", " and ").replace(" OR ", " or ")
                env = {
                    "_gt": lambda row, c, n: row[c] > self._bound(c, params[n]),
                    "_eq": lambda row, c, n: row[c] == self._bound(c, params[n]),
                }
                rows = [r for r in rows if eval(expr, env, {"row": r})]  # noqa: S307
        return _Result([self._out(r, sql) for r in rows[: params["batch_size"]]])


def _tabledef(engine: str, key: tuple[str, ...]) -> TableDef:
    float_type = "float" if engine == "mysql" else "real"
    types = {"f": float_type, "n": "int" if engine == "mysql" else "integer", "v": "int"}
    return TableDef(
        name="app.prices",
        columns=[ColumnDef(name=c, mysql_type=types[c]) for c in (*key, "v")],
        primary_key=list(key),
    )


def _prices(key: tuple[str, ...], n: int = 300) -> list[dict]:
    """``n`` price-like float4 keys (0.01 + 0.03 k), or for a composite key ten of them under
    each ``n`` (ten ``n`` under each of them when they lead): many hold a value whose decimal
    is below the stored float4."""
    if key == ("f",):
        return [{"f": _f32(0.01 + 0.03 * k), "v": k} for k in range(n)]
    if key == ("f", "n"):
        return [{"f": _f32(0.01 + 0.03 * (k // 10)), "n": k % 10, "v": k} for k in range(n)]
    return [{"n": k // 10, "f": _f32(0.01 + 0.03 * (k % 10)), "v": k} for k in range(n)]


def _read(source: _FloatSource, key: tuple[str, ...], batch: int, dialect) -> list[int]:
    out = []
    for row in keyset_stream(source, _tabledef(source.engine, key), batch_size=batch, dialect=dialect):
        out.append(row["v"])
        assert len(out) <= 2 * len(source.rows), "the read never ended"
    return out


_CASES = [("mysql", _MY), ("postgresql", _PG)]


@pytest.mark.parametrize("engine, dialect", _CASES)
@pytest.mark.parametrize("key", [("f",), ("n", "f"), ("f", "n")])
@pytest.mark.parametrize("batch", [3, 7, 100])
def test_a_float_key_reads_every_row_once(engine, dialect, key, batch) -> None:
    rows = _prices(key)
    source = _FloatSource(engine, key, rows)
    assert _read(source, key, batch, dialect) == [r["v"] for r in source.rows]


def test_the_doubles_meet_the_boundaries_the_fix_is_for(monkeypatch) -> None:
    # With the column as the driver returns it, each engine's read stops at the first boundary
    # below the stored float.
    monkeypatch.setattr(MySQLSourceDialect, "select_column_sql",
                        lambda self, column, target_type=None: f"`{column.name}`")
    for engine, dialect in _CASES:
        if engine == "postgresql":
            monkeypatch.setattr(PostgresSourceDialect, "keyset_after_sql", _native_pg_cursor)
        with pytest.raises(ExportError, match="returned the row the page was read after"):
            _read(_FloatSource(engine, ("f",), _prices(("f",))), ("f",), 100, dialect)


def _native_pg_cursor(self, table, last_key, members):
    """The PostgreSQL cursor before G144: every value bound as psycopg returned it."""
    if len(last_key) == 1:
        return f'"{table.primary_key[0]}" > :last', {"last": last_key[0]}
    names = [f"last_{i}" for i in range(len(last_key))]
    columns = ", ".join(f'"{c}"' for c in table.primary_key)
    return f"({columns}) > ({', '.join(':' + n for n in names)})", dict(zip(names, last_key))


def _above() -> list[float]:
    """30 float4 values whose shortest decimal -- psycopg's float of it -- is ABOVE them."""
    values = (_f32(0.01 + 0.03 * k) for k in range(1000))
    return [v for v in values if float(_shortest(v)) > v][:30]


@pytest.mark.parametrize("batch", [3, 7, 97])  # each splits a value's ten rows
def test_a_real_followed_by_another_key_column_reads_every_row(batch, monkeypatch) -> None:
    # A real-led key with ten rows per value: bound as psycopg's float, a value above the
    # stored float4 passed the rest of that value's rows by, with no error -- the read
    # ended normally with rows missing.
    rows = [{"f": f, "n": n, "v": 10 * i + n} for i, f in enumerate(_above()) for n in range(10)]
    source = _FloatSource("postgresql", ("f", "n"), rows)
    assert _read(source, ("f", "n"), batch, _PG) == [r["v"] for r in source.rows]
    monkeypatch.setattr(PostgresSourceDialect, "keyset_after_sql", _native_pg_cursor)
    before = _read(_FloatSource("postgresql", ("f", "n"), rows), ("f", "n"), batch, _PG)
    assert len(before) < len(rows) and len(set(before)) == len(before)


def test_a_postgresql_real_key_cursor_goes_back_as_text() -> None:
    def table(*columns: tuple[str, str], base: Optional[str] = None) -> TableDef:
        return TableDef(
            name="public.t",
            columns=[ColumnDef(name=c, mysql_type=t, base_type=base if t == "price" else None)
                     for c, t in columns],
            primary_key=[c for c, _ in columns],
        )

    assert _PG.keyset_after_sql(table(("f", "real")), (0.3,), {}) == ('"f" > :last', {"last": "0.3"})
    assert _PG.keyset_after_sql(table(("n", "integer"), ("f", "real")), (4, 1e-07), {}) == (
        '("n", "f") > (:last_0, :last_1)', {"last_0": 4, "last_1": "1e-07"})
    # A domain over real binds as its storage type does.
    assert _PG.keyset_after_sql(table(("f", "price"), base="real"), (0.3,), {})[1] == {"last": "0.3"}
    # A double precision key binds exactly as the float it is; a text-read value is text.
    assert _PG.keyset_after_sql(table(("f", "double precision")), (0.3,), {})[1] == {"last": 0.3}
    assert _PG.keyset_after_sql(table(("t", "timestamp")), ("2026-01-01",), {})[1] == {
        "last": "2026-01-01"}


@pytest.mark.parametrize("column_type, selected", [
    ("float", "`f` * 1e0 AS `f`"),
    ("float unsigned", "`f` * 1e0 AS `f`"),
    ("FLOAT(7,3)", "`f` * 1e0 AS `f`"),
    ("double(12,4)", "`f` * 1e0 AS `f`"),  # printed with 4 decimals, held with all its digits
    ("double(12,4) unsigned", "`f` * 1e0 AS `f`"),
    ("double", "`f`"),
    ("decimal(7,3)", "`f`"),
])
def test_only_a_float_that_mysql_prints_inexactly_is_selected_as_a_double(column_type, selected) -> None:
    assert _MY.select_column_sql(ColumnDef(name="f", mysql_type=column_type)) == selected


def test_a_page_that_returns_its_cursors_row_still_stops() -> None:
    # Members the collation calls equal re-read the cursor's row, with a FLOAT after them too.
    from tests.test_g125_keyset_review import _MySqlModel, _table

    table = _table("trail", [("u", "int"), ("k", "enum('a','A','b')"), ("f", "float")],
                   ["u", "k", "f"])
    rows = [{"u": u, "k": k, "f": 1.0} for u in (1, 2, 3) for k in ("a", "A", "b")]
    with pytest.raises(ExportError, match="returned the row the page was read after"):
        list(keyset_stream(_MySqlModel(table, rows, ci=True), table, batch_size=2))

    class _RereadsItsCursor:
        pages = iter([[{"f": 0.5, "v": 0}, {"f": 1.0, "v": 1}],
                      [{"f": 1.0, "v": 2}, {"f": 2.0, "v": 3}]])

        def execute(self, statement: object, parameters: Optional[dict] = None) -> _Result:
            return _Result(next(self.pages))

    with pytest.raises(ExportError, match="returned the row the page was read after"):
        list(keyset_stream(_RereadsItsCursor(), _tabledef("mysql", ("f",)), batch_size=2, dialect=_MY))


def test_neighbouring_floats_that_print_alike_all_load() -> None:
    # MySQL prints each of these as 1; they are different keys, on Aurora DSQL too.
    crowded = [_f32(1.0 + k * 2**-23) for k in range(8)]
    stored = [0.5, *crowded, 2.0]
    source = _FloatSource("mysql", ("f",), [{"f": f, "v": i} for i, f in enumerate(stored)])
    table = _tabledef("mysql", ("f",))
    assert [row["f"] for row in keyset_stream(source, table, batch_size=3, dialect=_MY)] == stored
