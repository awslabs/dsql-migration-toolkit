# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A quarantined row Aurora DSQL refused with 22003 / 22001 names the column that cannot hold
its value, and "Exclude column & reload" pre-fills that column's rule.

The reported case: a PostgreSQL source's unconstrained ``numeric`` converts to
``numeric(18,6)`` (Evaluation warns, by design), and a row holding ``1e100`` or
``123456789012345678901234567890.123456789`` is quarantined with "NumericValueOutOfRange:
numeric field overflow". Aurora DSQL's message never names the column (live: DETAIL "A field
with precision 18, scale 6 must round to an absolute value less than 10^12."), so the reason
named none and the recovery button said "The database did not name the column". A string too
long for its ``varchar(n)`` (22001 "value too long for type character varying(n)") had the same
gap.

The loader now finds the column on the client, from the refused row it already holds and the
table's column types read once from the target catalog -- only for a row that already failed.

Doubles only: no source, no Aurora DSQL, no AWS.
"""

from __future__ import annotations

import threading
from decimal import Decimal
from types import SimpleNamespace

import pytest

from dsql_migrator.core.batched_import import BatchedImporter, BatchedImportOptions
from dsql_migrator.core.models import ColumnDef, TableDef
from dsql_migrator.core.value_range import (
    ColumnRange,
    column_range,
    columns_from_reason,
    unfit_column_note,
    unfit_columns,
    without_column_notes,
)

_OVERFLOW = (
    "numeric field overflow\nDETAIL:  A field with precision 18, scale 6 must round to an "
    "absolute value less than 10^12."
)


class _Err(Exception):
    def __init__(self, message: str, sqlstate: str) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate


class NumericValueOutOfRange(_Err):
    """Named as psycopg names the 22003 class, so the reason reads as it does live."""


class StringDataRightTruncation(_Err):
    """psycopg's 22001 class name."""


# information_schema.columns rows: (column_name, data_type, character_maximum_length,
# numeric_precision, numeric_scale). ``amount`` is a bare numeric (Aurora DSQL: numeric(18,6)).
_CATALOG = [
    ("id", "bigint", None, 64, 0),
    ("amount", "numeric", None, None, None),
    ("qty", "integer", None, 32, 0),
    ("code", "character varying", 5, None, None),
    ("note", "text", None, None, None),
]


class _Dsql:
    """An Aurora DSQL double: refuses a batch holding a value its column cannot hold, with the
    server's own words (no column name), and answers the catalog read."""

    def __init__(self, columns, catalog=_CATALOG, catalog_fails: bool = False) -> None:
        self.columns = list(columns)
        self.catalog = list(catalog)
        self.catalog_fails = catalog_fails
        self.catalog_reads = 0
        self.catalog_params: list = []
        self.stored: dict = {}
        self.lock = threading.Lock()

    def connect(self):
        return _Conn(self)

    def refuse(self, row) -> None:
        amount = row.get("amount")
        if amount is not None and abs(Decimal(amount)) >= Decimal("1e12"):
            raise NumericValueOutOfRange(_OVERFLOW, "22003")
        qty = row.get("qty")
        if qty is not None and not -(2**31) <= qty < 2**31:
            raise NumericValueOutOfRange("integer out of range", "22003")
        code = row.get("code")
        if code is not None and len(code.rstrip(" ")) > 5:
            raise StringDataRightTruncation(
                "value too long for type character varying(5)", "22001"
            )


class _Conn:
    autocommit = True
    closed = False

    def __init__(self, db: _Dsql) -> None:
        self.db = db

    def cursor(self):
        return _Cursor(self.db)

    def close(self) -> None:
        self.closed = True


class _Cursor:
    def __init__(self, db: _Dsql) -> None:
        self.db = db
        self.rowcount = -1
        self._rows: list = []

    def execute(self, query, params=None) -> None:
        text = query if isinstance(query, str) else query.as_string(None)
        if isinstance(text, bytes):
            text = text.decode()
        if "information_schema.columns" in text:
            with self.db.lock:
                self.db.catalog_reads += 1
                self.db.catalog_params.append(params)
            if self.db.catalog_fails:
                raise _Err("permission denied for table columns", "42501")
            self._rows = list(self.db.catalog)
            return
        values = list(params or [])
        width = len(self.db.columns)
        rows = [dict(zip(self.db.columns, values[i:i + width]))
                for i in range(0, len(values), width)]
        for row in rows:
            self.db.refuse(row)
        with self.db.lock:
            for row in rows:
                self.db.stored[row["id"]] = row
        self.rowcount = len(rows)

    def fetchall(self):
        return self._rows

    def close(self) -> None:
        pass


def _table(columns) -> TableDef:
    return TableDef(
        name="app.prices",
        columns=[ColumnDef(name=c, mysql_type="numeric" if c == "amount" else "text")
                 for c in columns],
        primary_key=["id"],
    )


def _load(rows, *, catalog_fails: bool = False):
    columns = list(rows[0])
    db = _Dsql(columns, catalog_fails=catalog_fails)
    importer = BatchedImporter(
        BatchedImportOptions(batch_size=10, parallelism=1),
        connection_factory=db.connect, occ_base_delay=0.0, sleep=lambda _s: None,
        jitter=lambda: 0.0,
    )
    return db, importer.import_rows(iter(rows), _table(columns))


# ---------------------------------------------------------------------------
# The bug, end to end through the loader
# ---------------------------------------------------------------------------


def test_a_numeric_overflow_quarantine_names_the_column() -> None:
    rows = [
        {"id": 1, "amount": Decimal("12.5"), "qty": 1, "code": "ab"},
        {"id": 2, "amount": Decimal("1E+100"), "qty": 2, "code": "ab"},
        {"id": 3, "amount": Decimal("123456789012345678901234567890.123456789"), "qty": 3,
         "code": "ab"},
        {"id": 4, "amount": Decimal("7"), "qty": 4, "code": "ab"},
    ]
    db, result = _load(rows)
    assert sorted(db.stored) == [1, 4] and result.quarantined == 2
    for record in result.quarantine_records:
        assert record.error_code == "22003"
        assert record.message == (
            'NumericValueOutOfRange: numeric field overflow [column: "amount" numeric(18,6)]'
        )
        assert "1E+100" not in record.message and "1234567890123" not in record.message
    # The table's column types are read ONCE (not per row), keyed by the relation.
    assert db.catalog_reads == 1
    assert db.catalog_params == [{"schema": "app", "table": "prices"}]


def test_an_integer_out_of_range_and_a_too_long_string_name_their_columns() -> None:
    rows = [
        {"id": 1, "amount": Decimal("1"), "qty": 2**31, "code": "ab"},
        {"id": 2, "amount": Decimal("1"), "qty": 1, "code": "abcdef"},
        # Trailing spaces beyond the length are truncated by the server, not refused.
        {"id": 3, "amount": Decimal("1"), "qty": 1, "code": "abc     "},
    ]
    db, result = _load(rows)
    assert sorted(db.stored) == [3]
    by_code = {r.error_code: r.message for r in result.quarantine_records}
    assert by_code["22003"] == (
        'NumericValueOutOfRange: integer out of range [column: "qty" integer]'
    )
    assert by_code["22001"] == (
        "StringDataRightTruncation: value too long for type character varying(5) "
        '[column: "code" character varying(5)]'
    )


def test_an_unreadable_catalog_keeps_the_servers_words_and_is_read_once() -> None:
    rows = [{"id": i, "amount": Decimal("1E+20"), "qty": 1, "code": "a"} for i in range(3)]
    db, result = _load(rows, catalog_fails=True)
    assert result.quarantined == 3
    assert {r.message for r in result.quarantine_records} == {
        "NumericValueOutOfRange: numeric field overflow"
    }
    assert db.catalog_reads == 1  # a failed read is not retried per row


def test_other_rejections_never_read_the_catalog() -> None:
    class _Check(_Err):
        pass

    columns = ["id", "amount", "qty", "code"]
    db = _Dsql(columns)

    def refuse(row):
        raise _Check('new row violates check constraint "c"', "23514")

    db.refuse = refuse
    importer = BatchedImporter(
        BatchedImportOptions(batch_size=10, parallelism=1), connection_factory=db.connect,
        occ_base_delay=0.0, sleep=lambda _s: None, jitter=lambda: 0.0,
    )
    result = importer.import_rows(
        iter([{"id": 1, "amount": Decimal("1E+100"), "qty": 1, "code": "a"}]),
        _table(columns),
    )
    assert result.quarantined == 1 and db.catalog_reads == 0
    assert "[column" not in result.quarantine_records[0].message


# ---------------------------------------------------------------------------
# The rules (pure)
# ---------------------------------------------------------------------------

_N186 = column_range("numeric", None, None, None)


def test_the_catalog_row_maps_to_a_range() -> None:
    assert _N186 == ColumnRange("numeric", "numeric(18,6)", precision=18, scale=6)
    assert column_range("numeric", None, 10, 2).type_sql == "numeric(10,2)"
    assert column_range("smallint", None, 16, 0).high == 32767
    assert column_range("bigint", None, 64, 0).low == -(2**63)
    assert column_range("character varying", 50).type_sql == "character varying(50)"
    assert column_range("character", 3).type_sql == "character(3)"
    # Not judged: unbounded strings, other types, a scale information_schema cannot render.
    assert column_range("character varying", None) is None
    assert column_range("text") is None and column_range("real") is None
    assert column_range("numeric", None, 10, 65534) is None


@pytest.mark.parametrize(
    "value, out",
    [
        (Decimal("999999999999.999999"), False),
        (Decimal("-999999999999.999999"), False),
        # Rounded half away from zero to 6 places first: reaches 10^12.
        (Decimal("999999999999.9999995"), True),
        (Decimal("999999999999.9999994"), False),
        (Decimal("1000000000000"), True),
        (Decimal("1E+100"), True),
        (Decimal("-1E+100"), True),
        (Decimal("123456789012345678901234567890.123456789"), True),
        (Decimal("0.0000001"), False),
        (Decimal("1E-999999"), False),
        (Decimal("0"), False),
        (Decimal("NaN"), False),  # NaN fits any numeric
        (10**12, True),
        (10**12 - 1, False),
        (1e100, True),
        (999999999999.0, False),
        ("1e13", True),
        (" 12.5 ", False),
        ("not a number", False),
        (float("nan"), False),
    ],
)
def test_the_numeric_rule(value, out) -> None:
    named = unfit_columns({"v": value}, {"v": _N186}, "22003")
    assert named == ((("v", "numeric(18,6)"),) if out else ())


def test_a_scale_wider_than_the_precision_and_a_whole_numeric() -> None:
    tiny = column_range("numeric", None, 3, 5)  # holds |v| < 0.01
    assert unfit_columns({"v": Decimal("0.00999")}, {"v": tiny}, "22003") == ()
    assert unfit_columns({"v": Decimal("0.01")}, {"v": tiny}, "22003") != ()
    whole = column_range("numeric", None, 3, 0)
    assert unfit_columns({"v": Decimal("999.4")}, {"v": whole}, "22003") == ()
    assert unfit_columns({"v": Decimal("999.5")}, {"v": whole}, "22003") != ()


@pytest.mark.parametrize(
    "type_name, value, out",
    [
        ("smallint", 32767, False), ("smallint", 32768, True), ("smallint", -32769, True),
        ("integer", 2**31 - 1, False), ("integer", 2**31, True),
        ("bigint", 2**63 - 1, False), ("bigint", -(2**63), False), ("bigint", 2**63, True),
        # numeric -> integer rounds half away from zero; float8 -> integer half to even.
        ("integer", Decimal("2147483647.4"), False), ("integer", Decimal("2147483647.5"), True),
        ("smallint", 32767.5, True), ("smallint", 32766.5, False),
        ("integer", float("nan"), True), ("integer", float("inf"), True),
        ("bigint", Decimal("1E+999999999"), True),
        ("integer", True, False),
        # Text is read as int4in reads it: an integer literal, else 22P02 (not this error).
        ("integer", "2147483648", True), ("integer", " 0x7fffffff ", False),
        ("smallint", "1_000_000", True), ("integer", "1e20", False), ("integer", "1.5", False),
        ("bigint", "9" * 5000, True), ("smallint", "\u0669" * 6, False),
    ],
)
def test_the_integer_rule(type_name, value, out) -> None:
    spec = column_range(type_name)
    named = unfit_columns({"v": value}, {"v": spec}, "22003")
    assert named == ((("v", type_name),) if out else ())


def test_an_infinity_never_fits_a_numeric_and_a_nan_always_does() -> None:
    # Measured live on Aurora DSQL (2026-12-23): a numeric(18,6) -- and an unconstrained
    # numeric, kept as numeric(18,6) -- stores 'NaN' and refuses 'Infinity' / '-Infinity'
    # with 22003 "numeric field overflow".
    specs = {"a": _N186, "b": _N186, "i": column_range("integer")}
    inf = Decimal("Infinity")
    assert unfit_columns({"a": inf, "b": Decimal("1")}, specs, "22003") == (
        ("a", "numeric(18,6)"),)
    assert unfit_columns({"a": -inf, "b": Decimal("1E+20")}, specs, "22003") == (
        ("a", "numeric(18,6)"), ("b", "numeric(18,6)"))
    assert unfit_columns({"a": float("-inf")}, specs, "22003") == (("a", "numeric(18,6)"),)
    assert unfit_columns({"a": Decimal("NaN"), "b": float("nan")}, specs, "22003") == ()
    # A numeric NaN or infinity for an integer column is 0A000, never this 22003.
    assert unfit_columns({"i": Decimal("NaN"), "b": Decimal("1")}, specs, "22003") == ()
    assert unfit_columns({"i": Decimal("-Infinity")}, specs, "22003") == ()


def test_the_character_rule_and_a_row_with_a_number_and_a_string_names_both() -> None:
    specs = {"c": column_range("character varying", 3), "n": _N186,
             "f": column_range("character", 2)}
    row = {"c": "abcd", "n": Decimal("1E+20"), "f": "xy  "}
    # Aurora DSQL reports only the first value it refuses, a number or a string: both columns
    # are named whichever it was, so the second is not found out on the next load.
    both = (("c", "character varying(3)"), ("n", "numeric(18,6)"))
    assert unfit_columns(row, specs, "22001") == both
    assert unfit_columns(row, specs, "22003") == both
    assert unfit_columns({**row, "n": Decimal("1")}, specs, "22003") == both[:1]
    assert unfit_columns({**row, "c": "abc"}, specs, "22001") == both[1:]
    assert unfit_columns(row, specs, "54000") == ()
    assert unfit_columns({"c": "ab\u00e9"}, specs, "22001") == ()  # characters, not bytes
    assert unfit_columns({"c": "abc \t"}, specs, "22001") == (("c", "character varying(3)"),)
    assert unfit_columns({"c": b"abcdef"}, specs, "22001") == ()


def test_a_long_column_name_matches_its_stored_form() -> None:
    long_name = "x" * 70
    specs = {"x" * 63: _N186}
    assert unfit_columns({long_name: Decimal("1E+20")}, specs, "22003") == (
        (long_name, "numeric(18,6)"),)


# ---------------------------------------------------------------------------
# The note and its parser
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "names",
    [
        ("amount",),
        ("a", "b"),
        ('we"ird', "x], y", "comma, then", "Mixed Case"),
    ],
)
def test_the_note_round_trips(names) -> None:
    note = unfit_column_note([(n, "numeric(18,6)") for n in names])
    reason = f"NumericValueOutOfRange: numeric field overflow{note}"
    assert columns_from_reason(reason) == names
    assert without_column_notes(reason) == "NumericValueOutOfRange: numeric field overflow"


def test_the_parser_reads_every_note_of_a_joined_reason_and_ignores_other_brackets() -> None:
    joined = (
        'NumericValueOutOfRange: numeric field overflow [column: "a" numeric(18,6)]; '
        "UniqueViolation: duplicate key [unique index: u]; "
        'StringDataRightTruncation: value too long [columns: "b" character varying(5), '
        '"a" integer]'
    )
    assert columns_from_reason(joined) == ("a", "b")
    assert "[unique index: u]" in without_column_notes(joined)
    assert columns_from_reason("datatype limit greater than 1048576 bytes for text") == ()
    assert columns_from_reason('[column: "unterminated numeric(18,6)') == ()
    assert columns_from_reason(None) == ()
    assert unfit_column_note(()) == ""


# ---------------------------------------------------------------------------
# The recovery route pre-fills the named column
# ---------------------------------------------------------------------------

_REASON = 'NumericValueOutOfRange: numeric field overflow [column: "amount" numeric(18,6)]'


def test_the_route_suggests_the_named_column_rule() -> None:
    from dsql_migrator.ui.data_migration._exclusion_models import quarantine_rule_suggestion

    cands = (("note", "text"), ("amount", "numeric"))
    s = quarantine_rule_suggestion("app.prices", _REASON, cands,
                                   open_excluded=set(), saved_excluded=set())
    assert s.outcome == "A"
    assert s.lines == ("exclude app.prices.amount  # from the Full Load quarantine",)
    # A name in the note is never read as a type token (a column called "text_blob").
    odd = _REASON.replace('"amount"', '"text_blob"')
    s = quarantine_rule_suggestion("app.prices", odd, (("note", "text"), ("text_blob", "numeric")),
                                   open_excluded=set(), saved_excluded=set())
    assert s.lines == ("exclude app.prices.text_blob  # from the Full Load quarantine",)


def test_a_named_column_the_route_cannot_offer_says_so() -> None:
    from dsql_migrator.ui.data_migration import _exclusion_dialog as dlg
    from dsql_migrator.ui.data_migration._exclusion_models import quarantine_rule_suggestion

    # The candidates (filtered by the rule's refusals) leave "amount" out: a key column.
    s = quarantine_rule_suggestion("app.prices", _REASON, (("note", "text"),),
                                   open_excluded=set(), saved_excluded=set())
    assert (s.outcome, s.lines, s.blocked) == ("A", (), ("amount",))
    tone, text, *_ = dlg._route_hint(s, "app.prices", "", True, "after the Delete")
    assert "did not name the column" not in text
    assert text.startswith("app.prices.amount holds the value Aurora DSQL refused")
    assert "Schema Conversion (Step 2)" in text


def test_the_candidate_lookup_offers_a_named_non_lob_column() -> None:
    from dsql_migrator.core.models import SourceInventory
    from dsql_migrator.ui.data_migration._exclusion_models import (
        make_lob_candidates_for,
        quarantine_candidates,
    )

    table = TableDef(name="app.prices", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="bigint", nullable=False),
        ColumnDef(name="amount", mysql_type="numeric"),
    ])
    inventory = SourceInventory(tables=[table])
    session = SimpleNamespace(source_type=None, source_engine=None)
    lookup = make_lob_candidates_for(inventory, session)
    assert tuple(lookup("app.prices")) == ()  # no LOB column: nothing was offered before
    assert quarantine_candidates(lookup, "app.prices", _REASON) == (("amount", "numeric"),)
    # The primary key is never offered, whatever the reason names.
    key_reason = _REASON.replace('"amount"', '"id"')
    assert quarantine_candidates(lookup, "app.prices", key_reason) == ()
    # A reason naming no column keeps the one-argument call (the LOB candidates only).
    calls = []
    assert quarantine_candidates(lambda t: calls.append(t) or (), "app.prices", "x") == ()
    assert calls == ["app.prices"]


def test_the_full_load_card_offers_the_button_for_a_named_column() -> None:
    # A table with no LOB column got no "Exclude column & reload" at all: the card hid it as
    # a dead button. When the reason names a column the route can exclude, it is offered,
    # and the click hands the route the reason that names it.
    from dsql_migrator.core.models import ChunkState, MigrationJob
    from dsql_migrator.ui.data_migration import (
        _render_full_load_progress,
        build_full_load_table_rows,
    )
    from tests.test_ui_data_migration import _quar_render_ui

    _Ui, _job, _bytea = _quar_render_ui()

    def job():
        j = MigrationJob(job_id="j1")
        j.status, j.progress_pct = "DONE", 100.0
        j.chunks = [ChunkState(chunk_id="app.prices", status="DONE", rows_loaded=2,
                               rows_quarantined=1, attempts=1)]
        return j

    message = f"quarantined row pk[id=2]: {_REASON}"
    rows = build_full_load_table_rows(job(), None, {"app.prices": message})
    asked, routed = [], []

    def lookup(table, named=()):
        asked.append((table, tuple(named)))
        return (("amount", "numeric"),) if "amount" in named else ()

    ui = _Ui()
    _render_full_load_progress(
        ui, job(), rows, quarantine_only=True, quarantine_records=[("app.prices", message)],
        connections_ready=True, lob_candidates_for=lookup,
        exclusion_route=lambda table, reason: routed.append((table, reason)),
    )
    assert ("app.prices", ("amount",)) in asked
    (button,) = [b for b in ui.buttons if b[0] == "Exclude column & reload"]
    assert "disable" not in button[1]
    ui.handlers["Exclude column & reload"]()
    assert routed == [("app.prices", _REASON)]
    # The same table, its reason naming no column: still no dead button.
    plain = "quarantined row pk[id=2]: NumericValueOutOfRange: numeric field overflow"
    ui2 = _Ui()
    _render_full_load_progress(
        ui2, job(), build_full_load_table_rows(job(), None, {"app.prices": plain}),
        quarantine_only=True, quarantine_records=[("app.prices", plain)],
        connections_ready=True, lob_candidates_for=lookup, exclusion_route=lambda *_a: None,
    )
    assert not [b for b in ui2.buttons if b[0] == "Exclude column & reload"]


_TOO_LONG = ('StringDataRightTruncation: value too long for type character varying(5) '
             '[column: "b" character varying(5)]')


def _named_lookup(table, named=()):
    return (("a", "longtext"),) + tuple((n, "varchar(5)") for n in named if n != "id")


def test_the_route_opens_change_and_reload_with_the_named_columns_line() -> None:
    from dsql_migrator.ui.data_migration._exclusion_dialog import open_exclusion_route
    from tests.test_exclusion_dialog import _reload_ctx, _Ui

    ctx, state, _jobs, submitted = _reload_ctx()
    state._excluded_lob_columns.clear()
    state.restore_exclusion_rules("", ())
    ui = _Ui()
    open_exclusion_route(ui, ctx, "shop.t", _TOO_LONG, lob_candidates_for=_named_lookup)
    # The reason's type token names no LOB type: the line comes from the column it names.
    assert ui.editors[-1].value == "exclude shop.t.b  # from the Full Load quarantine"
    assert not any("did not name the column" in t for t in ui.texts)
    ui.click("Drop & reload shop.t")
    (tables, _choice), = submitted
    assert tables == ["shop.t"] and state.lob_exclusions() == {"shop.t": {"b"}}


def test_with_a_stack_the_named_column_is_recorded_as_a_pending_line() -> None:
    from dsql_migrator.ui.data_migration._exclusion_dialog import open_exclusion_route
    from tests.test_exclusion_dialog import _reload_ctx, _Ui

    ctx, state, _jobs, submitted = _reload_ctx()
    state._excluded_lob_columns.clear()
    state.restore_exclusion_rules("", ())
    state.set_cdc_stack_phase("infra", status="CREATE_COMPLETE")
    ui = _Ui()
    open_exclusion_route(ui, ctx, "shop.t", _TOO_LONG, lob_candidates_for=_named_lookup)
    assert any("(read only)" in t for t in ui.texts)
    assert state.pending_rules() == ["exclude shop.t.b  # from the Full Load quarantine"]
    assert submitted == []
    # The key column named: nothing recorded, and the popup says what helps instead.
    ui = _Ui()
    key = _TOO_LONG.replace('"b"', '"id"')
    open_exclusion_route(ui, ctx, "shop.t", key, lob_candidates_for=_named_lookup)
    assert state.pending_rules() == ["exclude shop.t.b  # from the Full Load quarantine"]
    assert any(t.startswith("shop.t.id holds the value Aurora DSQL refused") for t in ui.texts)


def test_the_catalog_read_is_one_bound_statement_per_relation() -> None:
    from dsql_migrator.core.target_introspector import read_column_value_limits

    class _Cursor:
        def __init__(self, rows):
            self.rows, self.seen, self.closed = rows, [], False

        def execute(self, statement, params=None):
            self.seen.append((statement, params))

        def fetchall(self):
            return self.rows

        def close(self):
            self.closed = True

    cursor = _Cursor([("amount", "numeric", None, None, None), ("code", "character varying",
                                                                 5, None, None), (None, "x")])
    limits = read_column_value_limits(SimpleNamespace(cursor=lambda: cursor), "app.prices")
    assert limits == {"amount": ("numeric", None, None, None),
                      "code": ("character varying", 5, None, None)}
    ((statement, params),) = cursor.seen
    assert "information_schema.columns" in statement and "app" not in statement
    assert params == {"schema": "app", "table": "prices"} and cursor.closed
    bare = _Cursor([])
    assert read_column_value_limits(SimpleNamespace(cursor=lambda: bare), "prices") == {}
    ((statement, params),) = bare.seen
    assert "current_schema()" in statement and params == {"table": "prices"}


def test_the_named_column_passes_the_rules_refusals_with_a_session_state() -> None:
    from dsql_migrator.core.models import SourceInventory, SourceType
    from dsql_migrator.ui.data_migration import DataMigrationState
    from dsql_migrator.ui.data_migration._models import make_lob_candidates_for

    table = TableDef(name="app.prices", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="bigint", nullable=False),
        ColumnDef(name="amount", mysql_type="numeric"),
        ColumnDef(name="total", mysql_type="numeric", generated=True,
                  generated_kind="STORED", generated_expression="amount * 2"),
    ])
    state = DataMigrationState()
    state._session = SimpleNamespace(
        source_config=SimpleNamespace(source_type=SourceType.POSTGRES))
    lookup = make_lob_candidates_for(SourceInventory(tables=[table]), state._session, state)
    # A column Aurora DSQL computes is refused by the rule, so it is not offered either.
    assert lookup("app.prices", ("amount", "total", "id")) == (("amount", "numeric"),)


# ---------------------------------------------------------------------------
# A named column the saved rules already exclude
# ---------------------------------------------------------------------------


def test_a_named_column_the_saved_rules_exclude_is_never_called_unnamed() -> None:
    # The column was in the load that refused its value, so a saved rule that excludes it
    # came after that load (a table CDC does not capture yet keeps its rows until its next
    # load). B ("the database did not name the column") and C ("the value is in another
    # column") would both contradict the [column: ...] note shown beside them.
    from dsql_migrator.ui.data_migration._exclusion_models import quarantine_rule_suggestion

    excluded = {"open_excluded": {"amount"}, "saved_excluded": {"amount"}}
    for cands in ((("note", "text"), ("amount", "numeric")), (("amount", "numeric"),)):
        s = quarantine_rule_suggestion("app.prices", _REASON, cands, **excluded)
        assert (s.outcome, s.lines, s.blocked, s.already_excluded) == (
            "A", (), (), ("amount",))
    # Only an unsaved line excludes it: still "Save it".
    s = quarantine_rule_suggestion("app.prices", _REASON, (("amount", "numeric"),),
                                   open_excluded={"amount"}, saved_excluded=set(),
                                   open_excluded_by={"amount": (3,)})
    assert (s.outcome, s.not_saved_lines, s.already_excluded) == ("NOT_SAVED", (3,), ())
    # The open text no longer excludes it (its saved line was deleted in the editor): the
    # line is inserted again, and nothing claims a saved rule applies.
    s = quarantine_rule_suggestion("app.prices", _REASON, (("amount", "numeric"),),
                                   open_excluded=set(), saved_excluded={"amount"})
    assert s.lines == ("exclude app.prices.amount  # from the Full Load quarantine",)
    assert s.already_excluded == ()


def test_the_route_says_the_saved_rule_applies_at_the_tables_next_load() -> None:
    from dsql_migrator.ui.data_migration._exclusion_dialog import open_exclusion_route
    from tests.test_exclusion_dialog import _reload_ctx, _Ui

    ctx, state, _jobs, submitted = _reload_ctx()
    state._excluded_lob_columns.clear()
    state.restore_lob_exclusion("shop.t", "b")
    state.restore_exclusion_rules("exclude shop.t.b", ())

    def named_only(table, named=()):
        return tuple((n, "varchar(5)") for n in named if n != "id")

    # With another candidate (was B) and with none (was C).
    for lookup in (_named_lookup, named_only):
        ui = _Ui()
        open_exclusion_route(ui, ctx, "shop.t", _TOO_LONG, lob_candidates_for=lookup)
        assert not any("did not name the column" in t or "in another column" in t
                       for t in ui.texts)
        (hint,) = [t for t in ui.texts
                   if t.startswith("shop.t.b is already excluded by your saved rules")]
        assert "Retry unfinished tables" in hint
        assert "# from the Full Load quarantine" not in ui.editors[-1].value
    assert submitted == [] and state.pending_rules() == []


# ---------------------------------------------------------------------------
# A named column no rule can exclude: the card says what helps
# ---------------------------------------------------------------------------


def _card(lookup, reason, *, status="DONE", route=lambda *_a: None):
    from dsql_migrator.core.models import ChunkState, MigrationJob
    from dsql_migrator.ui.data_migration import (
        _render_full_load_progress,
        build_full_load_table_rows,
    )
    from tests.test_ui_data_migration import _quar_render_ui

    _Ui, _job, _bytea = _quar_render_ui()

    def job():
        j = MigrationJob(job_id="j1")
        j.status, j.progress_pct = status, 100.0 if status == "DONE" else 50.0
        j.chunks = [ChunkState(chunk_id="app.prices", status="DONE", rows_loaded=2,
                               rows_quarantined=1, attempts=1)]
        return j

    message = f"quarantined row pk[id=<withheld>]: {reason}"
    ui = _Ui()
    _render_full_load_progress(
        ui, job(), build_full_load_table_rows(job(), None, {"app.prices": message}),
        quarantine_only=True, quarantine_records=[("app.prices", message)],
        connections_ready=True, lob_candidates_for=lookup, exclusion_route=route,
    )
    buttons = [b for b in ui.buttons if b[0] == "Exclude column & reload"]
    hints = [t for t in ui.texts if " holds the value Aurora DSQL refused" in t]
    return buttons, hints


def test_the_card_gives_the_remedy_for_a_named_key_column() -> None:
    # The overflowing column is the primary key and the table has no LOB column: no
    # "Exclude column & reload" is offered, so the popup's hint could never be seen.
    from dsql_migrator.core.models import SourceInventory
    from dsql_migrator.ui.data_migration._exclusion_models import make_lob_candidates_for

    table = TableDef(name="app.prices", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="numeric", nullable=False),
        ColumnDef(name="qty", mysql_type="integer"),
        ColumnDef(name="amount", mysql_type="numeric"),
    ])
    lookup = make_lob_candidates_for(SourceInventory(tables=[table]),
                                     SimpleNamespace(source_type=None, source_engine=None))
    key = 'NumericValueOutOfRange: numeric field overflow [column: "id" numeric(18,6)]'
    buttons, hints = _card(lookup, key)
    assert buttons == []
    assert hints == ["app.prices.id holds the value Aurora DSQL refused and cannot be "
                     "excluded: give it a type that holds the value in this table's Schema "
                     "Conversion (Step 2), or correct the value at the source, then reload "
                     "this table."]
    # Also without a recovery route on this screen.
    assert _card(lookup, key, route=None)[1] == hints
    # A column the route offers gets the button, and no such line.
    buttons, hints = _card(lookup, _REASON)
    assert len(buttons) == 1 and hints == []
    # While the load runs nothing is offered yet; without a lookup nothing is known; and a
    # reason that names no column says nothing.
    assert _card(lookup, key, status="RUNNING")[1] == []
    assert _card(None, key)[1] == []
    assert _card(lookup, "NumericValueOutOfRange: numeric field overflow")[1] == []


# ---------------------------------------------------------------------------
# Only the tool's own note names a column
# ---------------------------------------------------------------------------


def test_a_note_counts_only_where_the_importer_writes_it() -> None:
    from dsql_migrator.core.value_range import defuse_column_notes

    # The server's 22P02 text quotes the source value; one shaped like a note is not one.
    echoed = ('InvalidTextRepresentation: invalid input syntax for type integer: '
              '"[column: "email" integer]"')
    assert columns_from_reason(echoed) == ()
    assert without_column_notes(echoed) == echoed
    assert columns_from_reason(f"{echoed}; {_REASON}") == ("amount",)
    assert columns_from_reason(f"{_REASON}; {echoed}") == ("amount",)
    # A value holding the card's own separator would pass that check, so the importer
    # spells the server's marker another way before it appends its note.
    planted = 'x"; [column: "email" integer]; "y'
    assert columns_from_reason(planted) == ("email",)
    assert columns_from_reason(defuse_column_notes(planted)) == ()
    assert defuse_column_notes(planted) == 'x"; (column: "email" integer]; "y'
    assert defuse_column_notes("plain [unique index: u]") == "plain [unique index: u]"
    assert defuse_column_notes(None) == ""


def test_a_refused_value_shaped_like_a_note_never_names_a_column() -> None:
    class InvalidTextRepresentation(_Err):
        pass

    columns = ["id", "amount", "qty", "code"]
    db = _Dsql(columns)

    def refuse(row):
        raise InvalidTextRepresentation(
            f'invalid input syntax for type integer: "{row["code"]}"', "22P02")

    db.refuse = refuse
    importer = BatchedImporter(
        BatchedImportOptions(batch_size=10, parallelism=1), connection_factory=db.connect,
        occ_base_delay=0.0, sleep=lambda _s: None, jitter=lambda: 0.0,
    )
    planted = 'a; [column: "email" integer]; [columns: "id" integer]'
    result = importer.import_rows(
        iter([{"id": 1, "amount": Decimal("1"), "qty": 1, "code": planted}]),
        _table(columns),
    )
    (record,) = result.quarantine_records
    assert record.error_code == "22P02" and db.catalog_reads == 0
    assert columns_from_reason(record.message) == ()
    # Joined with another table reason on the card, only the tool's note counts.
    assert columns_from_reason(f"{record.message}; {_REASON}") == ("amount",)


def test_a_22003_note_still_parses_after_the_defuse() -> None:
    rows = [{"id": 1, "amount": Decimal("1E+100"), "qty": 1, "code": "ab"}]
    _db, result = _load(rows)
    (record,) = result.quarantine_records
    assert columns_from_reason(record.message) == ("amount",)
