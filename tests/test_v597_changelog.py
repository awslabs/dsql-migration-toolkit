# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.597 changelog entries (en, ko, ja) say what the code does.

Each pin on the entry's text sits next to a test of the fact it states, so a later change to
the code fails here rather than leaving the entry wrong.

* The entry sits directly below v0.1.598's (it was the top one, and pyproject's version,
  until v0.1.598 was released), it has its five headings in order,
  its summary is one sentence that says the release fixes known issues of v0.1.595 and
  v0.1.596, each bullet is one line with a bold headline, and the English entry stays within
  520 words.
* Changed: on a migration type with a Full Load step the page header's Start migration /
  Re-run migration opens the Full Load step's Start dialog, and a Drop & reload counts only
  for the run whose dialog confirmed it (CDC only still runs with no dialog, and refuses while
  column exclusions are in play or a table read in parts awaits CDC's replay); Deploy CDC
  infrastructure (before any AWS call), Start CDC and Retry CDC refuse a MySQL table with a
  database, table or sent column name over 63 bytes.
* Fixed: such a table passes the Full Load checks and loads (a GENERATED column so named
  included); the Full Load job's trigger line names as dropped the trigger of an empty table
  recreated for its new key, and Validation names the triggers on a table whose CHECKSUM
  differs while its row counts match (v0.1.596's known issues), and for such a Full load only
  table How to recover gives Reload specific tables with Drop & reload, not the backfill (an
  append cannot repair a changed row), in the same bullet; the Query Converter's MySQL
  rewrites (and its MySQL bit-value and hexadecimal literals, now Review needed),
  PostgreSQL-source grading (PostgreSQL 16's 0x, 0o and underscore numbers included) and
  outer-join row locks, the PostgreSQL CDC check's array of a domain and the KMS denial
  (v0.1.595's known issues, with the facts its pins held moved here from
  tests/test_v595_changelog.py and tests/test_v596_changelog.py).
* Known issues: the lines this release fixes are gone; a long column in a changed key or a
  referenced key, MySQL's unsigned bit results, a case-insensitive REGEXP_LIKE over an A-Z
  pattern (Automatic, while MySQL also matches the letters it folds onto A-Z) and every item
  the Still line names still hold in the code (but the view triggers a Replace or a Drop &
  reload drops, fixed in v0.1.601: that pin asserts the fix).
* Documentation: each manual section the bullet names holds its change.
* Upgrade notes: a MySQL SET of several settings converts to several statements, and a single
  EC2 host runs the release only when launched from it (that the page header's run opens the
  dialog is the Changed bullet's, not repeated here).
"""

from __future__ import annotations

import dataclasses
import re
import tomllib
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from dsql_migrator.core.converter import TableConversion, table_type_index
from dsql_migrator.core.models import (
    Classification,
    ColumnDef,
    MigrationMode,
    PrerequisiteCheckRequest,
    SourceInventory,
    SourceType,
    TableDef,
)
from dsql_migrator.core.pg_names import pg_stored_name
from dsql_migrator.core.prerequisites import PrerequisiteChecker
from dsql_migrator.core.query_converter import QueryConverter
from dsql_migrator.ui.data_migration import MigrationType
from dsql_migrator.ui.data_migration import _full_load_engine as engine_mod

from tests import test_rr_fl4_load_columns as _load_columns
from tests import test_v597_cdc_long_names as _cdc_long
from tests import test_v597_header_opens_start_dialog as _header
from tests import test_v597_long_names_stored_form as _long
from tests import test_v597_validation_checksum_triggers as _checksum
from tests.test_v596_changelog import _full_load_line
from tests.test_v596_changelog import _inputs as _job_inputs
from tests.test_v596_changelog import _trigger as _job_trigger

LANGUAGES = ("en", "ko", "ja")
_ROOT = Path(__file__).resolve().parents[1]
_CHANGELOG = {"en": "CHANGELOG.md", "ko": "CHANGELOG.ko.md", "ja": "CHANGELOG.ja.md"}

_HEADINGS = {
    "en": ("Changed", "Fixed", "Known issues", "Documentation", "Upgrade notes"),
    "ko": ("변경", "수정", "알려진 문제", "문서", "업그레이드 참고"),
    "ja": ("変更", "修正", "既知の問題", "ドキュメント", "アップグレードの注意"),
}
_CHANGED, _FIXED, _KNOWN, _DOCS, _UPGRADE = range(5)


def _text(language: str) -> str:
    return (_ROOT / _CHANGELOG[language]).read_text(encoding="utf-8")


def _entry(language: str) -> str:
    return _text(language).split("## v0.1.597\n", 1)[1].split("## v0.1.596\n", 1)[0]


def _section(language: str, index: int) -> str:
    heading = _HEADINGS[language][index]
    return _entry(language).split(f"### {heading}\n", 1)[1].split("\n### ", 1)[0]


def _bullet(text: str, marker: str) -> str:
    """The one line (a bullet) of ``text`` that holds ``marker``."""
    (line,) = [line for line in text.splitlines() if marker in line]
    return line


def _convert(sql: str, source: SourceType = SourceType.MYSQL, **kwargs):
    return QueryConverter(source_type=source, **kwargs).convert(sql)


def _typed(*columns: "tuple[str, str]") -> tuple:
    table = TableDef(
        name="shop.t",
        columns=[ColumnDef(name="id", mysql_type="int")]
        + [ColumnDef(name=name, mysql_type=kind) for name, kind in columns],
        primary_key=["id"],
    )
    return tuple(table_type_index([table]).values())


def _lock_codes(where: str) -> list:
    sql = f"SELECT a.id FROM a LEFT JOIN b ON a.b_id = b.id WHERE {where} FOR UPDATE"
    return [warning.code for warning in _convert(sql).warnings]


# -- 0. The entry ---------------------------------------------------------------------------


def _versions(language: str) -> "list[str]":
    return re.findall(r"^## (v\d+\.\d+\.\d+)$", _text(language), re.MULTILINE)


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_entry_sits_directly_below_v0_1_598_with_its_sections_in_order(
    language: str,
) -> None:
    versions = _versions(language)
    assert versions.index("v0.1.597") == versions.index("v0.1.598") + 1, language
    headings = re.findall(r"^### (.+)$", _entry(language), re.MULTILINE)
    assert headings == list(_HEADINGS[language]), language


def test_the_entry_is_released_and_sits_directly_below_v0_1_598() -> None:
    # pyproject has moved past it, and the entry above it is v0.1.598's.
    project = tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert project["project"]["version"] != "0.1.597"
    assert _versions("en").index("v0.1.597") == _versions("en").index("v0.1.598") + 1


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_summary_is_one_sentence_naming_the_releases_whose_known_issues_it_fixes(
    language: str,
) -> None:
    summary = _entry(language).split("\n### ", 1)[0].strip()
    stop = "。" if language == "ja" else ". "
    assert "\n" not in summary and summary.endswith(stop.strip()), language
    assert f"{summary} ".count(stop) == 1, language
    assert "v0.1.595" in summary and "v0.1.596" in summary, language


@pytest.mark.parametrize("language", LANGUAGES)
def test_each_bullet_is_one_line_with_a_bold_headline(language: str) -> None:
    for index in range(5):
        lines = [line for line in _section(language, index).splitlines() if line.strip()]
        assert lines, (language, index)
        for line in lines:
            assert line.startswith("- **") and line.count("**") >= 2, (language, line)


def test_the_english_entry_stays_within_its_word_budget() -> None:
    assert len(_entry("en").split()) <= 520


# -- 1. Changed: the page header's run opens the Full Load dialog --------------------------


def test_the_header_opens_the_dialog_and_no_earlier_drop_carries_over(monkeypatch) -> None:
    # Full load + CDC: the click asks for the Full Load step's Start dialog and runs nothing.
    s = _header._screen_of(monkeypatch, MigrationType.FULL_LOAD_AND_CDC)
    runs = _header._record_new_start_point_runs(monkeypatch)
    s.header_run()
    assert s.state.pending_full_load_confirm is True and runs == []
    # A Drop & reload picked in that dialog, which is then cancelled, drops nothing later:
    # here CDC only's header run, which still runs with no dialog.
    ui = _header._open_header_dialog(monkeypatch, s, rows=(_header.A,))
    assert ui.opened == 1
    ui.radios[0].pick("drop")
    ui.dialogs[-1].close()
    s.state.migration_type = MigrationType.CDC_ONLY
    s.header_run()
    assert s.state.pending_full_load_confirm is False
    assert [tables for tables, _kw in runs] == [_header.NAMES]
    assert _header._replace_tables(runs) == frozenset()


def test_a_drop_and_reload_counts_for_the_run_its_dialog_confirmed_and_only_that() -> None:
    from dsql_migrator.ui.data_migration import DataMigrationState

    state = DataMigrationState()
    state.set_tables_with_data(frozenset({"a"}))
    state.set_reload_mode("drop")
    assert state.take_run_choice() == (frozenset(), None)  # no confirm: nothing dropped
    state.set_reload_mode("drop")
    state.confirm_exclusion_forced_replace()
    assert state.take_run_choice()[0] == frozenset({"a"})
    assert state.take_run_choice()[0] == frozenset()


def test_in_cdc_only_the_header_refuses_over_exclusions_or_a_table_read_in_parts(
    monkeypatch,
) -> None:
    # The facts: test_a_cdc_only_header_click_refuses_a_run_over_a_table_read_in_parts and
    # test_a_cdc_only_header_click_with_column_exclusions_in_play_refuses (v0.1.596 ran over
    # the first and did nothing for the second).
    from dsql_migrator.core.models import StepStatus
    from dsql_migrator.ui.data_migration import (
        CDC_ONLY_HEADER_OVERLAY_REFUSAL,
        cdc_only_header_split_refusal,
    )

    from tests.test_g12_table_set_after_load import _loaded
    from tests.test_g137_mysql_reader_shards import _split_record

    for record, refusal in (
        (_split_record(_header.NAMES, split=_header.B), cdc_only_header_split_refusal([_header.B])),
        (_loaded(), CDC_ONLY_HEADER_OVERLAY_REFUSAL),
    ):
        s = _header._screen_of(monkeypatch, MigrationType.CDC_ONLY, job=record,
                               status=StepStatus.DONE)
        if refusal == CDC_ONLY_HEADER_OVERLAY_REFUSAL:
            s.state.mark_overlay_ledger_in_use()  # an earlier run excluded a column
        runs = _header._record_new_start_point_runs(monkeypatch)
        s.header_run()
        assert runs == [] and s.jobs.submitted == []
        assert [text for text, _kw in s.ui.notified] == [refusal]


_HEADER_REFUSAL = {
    "en": ("over column exclusions", "a table read in parts awaiting CDC's replay"),
    "ko": ("컬럼 제외가 관련되어", "나누어 읽은 테이블이 아직 CDC의 재생을 기다리는"),
    "ja": ("列の除外が関わる間", "分割して読んだテーブルがまだ CDC の再生を待つ間"),
}
# The headline's exception (CDC only runs with no dialog) and the cancelled dialog's Drop &
# reload, which carries over no more than a confirmed one.
_HEADER_NOT_CDC_ONLY = {"en": "(not in CDC only)", "ko": "(CDC only 제외)", "ja": "(CDC only を除く)"}
_HEADER_CANCELLED = {"en": "even a cancelled one", "ko": "취소한 것이라도",
                     "ja": "キャンセルしたものでも"}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_header_bullet(language: str) -> None:
    # The facts: test_the_header_opens_the_dialog_and_no_earlier_drop_carries_over (so a Drop &
    # reload is chosen in that dialog each time; no Upgrade note repeats it) and
    # test_a_cdc_only_header_click_runs_directly_and_never_asks_for_the_dialog.
    bullet = _bullet(_section(language, _CHANGED), "Re-run migration")
    for marker in ("Start migration", "Full Load", "Drop & reload", "CDC only",
                   _HEADER_CANCELLED[language], *_HEADER_REFUSAL[language]):
        assert marker in bullet, (language, marker)
    assert _HEADER_NOT_CDC_ONLY[language] in bullet.split("**")[1], language
    assert "Re-run migration" not in _section(language, _UPGRADE), language


# -- 2. Changed: Deploy CDC infrastructure and Start CDC refuse a name over 63 bytes --------


@pytest.mark.parametrize("retry", [False, True], ids=["start", "retry"])
def test_start_cdc_and_retry_cdc_refuse_a_long_named_table(monkeypatch, retry) -> None:
    from tests.test_cdc_topic_names import _counts, _loaded_state
    from tests.test_g12_table_set_after_load import _Jobs
    from tests.test_g131_table_list_warning import _loaded

    jobs = _Jobs({"job-1": _loaded(_cdc_long._LONG, _counts(_cdc_long._LONG))})
    state = _loaded_state(_cdc_long._LONG)
    hits, submitted = _cdc_long._start_click(
        monkeypatch, state, jobs, _cdc_long._LONG_INVENTORY, retry=retry
    )
    assert [hit["tone"] for hit in hits] == ["error"] and submitted == []
    body = hits[0]["body"]
    assert "would be stored changed instead of dead-lettered" in body
    assert "Shorten the name on the source to 63 bytes or fewer" in body
    assert "migrate them with Full load only" in body


@pytest.mark.parametrize("kind", ["table", "column", "hangul_column"])
def test_deploy_cdc_infrastructure_refuses_a_long_named_table_before_any_aws_call(
    monkeypatch, kind
) -> None:
    table, fact = _cdc_long._DEPLOY_LONG[kind]
    inventory = SourceInventory(tables=[table])
    for state in _cdc_long._deploy_states([table.name]):
        toasts, aws, jobs = _cdc_long._deploy_click(monkeypatch, state, inventory)
        assert [tone for _text, tone in toasts] == ["negative"], toasts
        # CDC only: "... migrate it with Full load only"; before a Full load + CDC load: "...
        # copy it again in a Full load only migration once its writes stop".
        text = toasts[0][0]
        assert text.startswith(fact), text
        assert "with Full load only" in text or "in a Full load only migration" in text, text
        assert aws == [] and jobs.submitted == []


def test_only_names_cdc_sends_count_and_63_bytes_pass() -> None:
    from dsql_migrator.ui.data_migration._models import cdc_long_names

    table = _cdc_long._table("app.orders", _cdc_long.LC)
    assert cdc_long_names([table]) == [("app.orders", [_cdc_long.LC])]
    assert cdc_long_names([table], {"app.orders": frozenset({_cdc_long.LC})}) == []
    s63 = _cdc_long.S63
    assert cdc_long_names([_cdc_long._table(f"{s63}.{s63}", s63)]) == []


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_start_cdc_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _CHANGED), "Start CDC")
    assert "63" in bullet and "MySQL" in bullet and "Full load only" in bullet, language
    assert "Deploy CDC infrastructure" in bullet, language


# -- 3. Fixed: a MySQL table named over 63 bytes loads --------------------------------------


def test_a_long_named_mysql_table_passes_the_full_load_checks_and_loads() -> None:
    # The Full Load gate: Aurora DSQL holds the table and its NOT NULL column cut to 63 bytes.
    report = PrerequisiteChecker(
        source_probe=_long._Source(), target_probe=_long._session_probe(_long._catalog())
    ).check(
        PrerequisiteCheckRequest(mode=MigrationMode.FULL_LOAD, tables=[f"app.{_long.LT}"]),
        tables=[_long._long_table()],
    )
    assert report.can_proceed is True
    # A GENERATED column so named, which the live catalog names cut, is left out of the load.
    stored = pg_stored_name(_load_columns.LONG_GENERATED)
    loaded = engine_mod._load_columns(
        _load_columns._inputs(_load_columns.LONG_GEN), _load_columns.LONG_GEN, {stored}
    )
    assert [column.name for column in loaded.columns] == ["id", "qty"]


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_long_name_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "63")
    assert "MySQL" in bullet and "Full Load" in bullet, language


# -- 4. Fixed: v0.1.596's known issues ------------------------------------------------------


def test_the_job_line_names_as_dropped_the_trigger_of_a_table_recreated_for_its_key(
    monkeypatch,
) -> None:
    # v0.1.596's known issue: the line named such a trigger as firing. The job's line now reads
    # the table's rows and live key first, as the Start dialog does.
    from tests.test_v597_full_load_trigger_key_recreate import _fake_probes

    orders = TableDef(name="app.orders", primary_key=["id"], columns=[
        ColumnDef(name="tenant_id", mysql_type="bigint"), ColumnDef(name="id", mysql_type="bigint"),
    ])
    inputs = dataclasses.replace(
        _job_inputs(table_conversions={"app.orders": TableConversion(
            table="app.orders",
            target_ddl=("CREATE TABLE app.orders (tenant_id bigint NOT NULL, id bigint NOT "
                        "NULL, PRIMARY KEY (tenant_id, id))"),
        )}),
        inventory=SourceInventory(tables=[orders]),
    )
    _fake_probes(monkeypatch)  # empty, and still keyed (id)
    ((_action, logged),) = _full_load_line(monkeypatch, inputs, [_job_trigger()])
    assert logged["detail"].startswith(
        "1 trigger on a table this load drops and recreates is dropped with it, and nothing "
        "re-creates it: audit on app.orders."
    )


_LOG_WARNING = {
    "en": "activity-log warning", "ko": "활동 로그 경고", "ja": "アクティビティログの警告",
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_job_line_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), _LOG_WARNING[language])
    assert bullet.startswith("- **Full Load"), language


def test_validation_names_the_triggers_on_a_table_whose_checksum_differs(monkeypatch) -> None:
    # v0.1.596's known issue: Validation read no trigger.
    s = _checksum._screen(
        monkeypatch,
        items=[_checksum._checksum_differs(_checksum.ORDERS), _checksum._match(_checksum.ITEMS),
               _checksum._match(_checksum.USERS)],
        triggers={_checksum.ORDERS: [_checksum._trigger("audit"),
                                     _checksum._trigger("legacy", enabled="D")]},
    )
    s.run()
    assert s.block(_checksum.ORDERS) == [_checksum._CHECKSUM_REASON, _checksum._FULL_LOAD_LINE]
    ((names, _connector),) = s.reads
    assert names == [_checksum.ORDERS]
    # Only while its row counts match: a table whose counts differ (its CHECKSUM differs too)
    # names no trigger, as test_no_checksum_mismatch_makes_no_read holds.
    s = _checksum._screen(
        monkeypatch,
        items=[_checksum._count_differs(_checksum.ORDERS), _checksum._match(_checksum.ITEMS),
               _checksum._match(_checksum.USERS)],
        triggers={_checksum.ORDERS: [_checksum._trigger("audit")]},
    )
    s.run()
    assert s.reads == []


_ROW_COUNTS_MATCH = {"en": "row counts match", "ko": "행 수는 같고", "ja": "行数が同じで"}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_validation_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "- **Validation")
    assert "Validation" in bullet and "Aurora DSQL" in bullet, language
    assert _ROW_COUNTS_MATCH[language] in bullet, language


def test_how_to_recover_gives_drop_and_reload_for_a_full_load_only_checksum_only_table() -> None:
    # Full load only: a table whose CHECKSUM alone differs (its row counts match) got the
    # backfill, an append that keeps every row already on the target.
    from tests.test_v597_recovery_checksum_only import (
        _BACKFILL_HEADER,
        _BACKFILL_STEP,
        _CHECKSUM_ONLY,
        _HEADER,
        _MISSING_ONLY,
        _card,
        _steps,
    )

    ui = _card(_CHECKSUM_ONLY, migration_type=MigrationType.FULL_LOAD_ONLY)
    assert _HEADER in ui.body() and _BACKFILL_HEADER not in ui.body()
    assert "'Reload specific tables…'" in _steps(ui)[1]
    assert "choose 'Drop & reload'" in _steps(ui)[1]
    # Missing rows alone keep the backfill; a CDC type's card is a Drop & reload already.
    missing = _card(_MISSING_ONLY, migration_type=MigrationType.FULL_LOAD_ONLY)
    assert _BACKFILL_STEP in " ".join(_steps(missing))
    cdc = _card(_CHECKSUM_ONLY, migration_type=MigrationType.FULL_LOAD_AND_CDC)
    assert _HEADER not in cdc.body() and "choose 'Drop & reload'" in " ".join(_steps(cdc))


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_how_to_recover_clause_is_in_the_validation_bullet(language: str) -> None:
    # The same table state as the Validation bullet's: its row counts match, its CHECKSUM
    # differs.
    bullet = _bullet(_section(language, _FIXED), "How to recover")
    assert bullet.startswith("- **Validation"), language
    assert _ROW_COUNTS_MATCH[language] in bullet, language
    assert bullet.index("Aurora DSQL") < bullet.index("How to recover"), language
    assert "Full load only" in bullet and "Drop & reload" in bullet, language
    assert "backfill" in bullet, language


# -- 5. Fixed: the Query Converter (v0.1.595's known issues) --------------------------------


def test_mysql_rewrites_keep_mysqls_reading() -> None:
    # !, the bit operators and comparison chains (v0.1.595 wrote them as Aurora DSQL reads
    # them, returning other rows): (!x) = y, Review needed before Evaluation.
    untyped = _convert("SELECT !x = y FROM t")
    assert untyped.converted_sql == "SELECT (NOT x) = y FROM t"
    assert untyped.classification is Classification.MANUAL
    typed = _convert("SELECT !x = y FROM t", column_types=_typed(("x", "int"), ("y", "int")))
    assert typed.converted_sql == "SELECT CAST(NOT (x <> 0) AS INT) = y FROM t"
    assert _convert("SELECT x <=> y = z FROM t").converted_sql == (
        "SELECT (x IS NOT DISTINCT FROM y) = z FROM t"
    )
    assert _convert(
        "SELECT !y IS NULL FROM t", column_types=_typed(("y", "int"))
    ).converted_sql == "SELECT (NOT (y <> 0)) IS NULL FROM t"
    assert _convert("SELECT 2 * 3 ^ 1 FROM t").converted_sql == "SELECT 2 * (3 # 1) FROM t"
    chain = _convert(
        "SELECT x = y < z FROM t", column_types=_typed(("x", "int"), ("y", "int"), ("z", "int"))
    )
    assert chain.converted_sql == "SELECT CAST(x = y AS INT) < z FROM t"
    # A SET of several settings is one SET per setting (it was flagged, not split).
    split = _convert("SET NAMES utf8mb4, time_zone = '+00:00'")
    assert split.converted_sql == "SET client_encoding = 'UTF8'; SET TIME ZONE 'UTC'"
    assert split.classification is Classification.AUTO
    # REGEXP_LIKE keeps its match type (it was dropped), and a pattern that is an operator is
    # its operand (s ~ '^' || p was (s ~ '^') || p, text).
    assert _convert("SELECT id FROM t WHERE REGEXP_LIKE(s, '^a', 'i')").converted_sql == (
        "SELECT id FROM t WHERE CAST(s AS TEXT) ~* '^a'"
    )
    assert _convert(
        "SELECT id FROM t WHERE REGEXP_LIKE(s, CONCAT('^', p))",
        column_types=_typed(("s", "varchar(9)"), ("p", "varchar(9)")),
    ).converted_sql == "SELECT id FROM t WHERE s ~ ('^' || p)"
    # A boolean stored in a string column is MySQL's '1' / '0' (Aurora DSQL stored 'true').
    assert _convert(
        "INSERT INTO t (id, s) VALUES (1, TRUE)", column_types=_typed(("s", "varchar(9)"))
    ).converted_sql == "INSERT INTO t (id, s) VALUES (1, CAST(CAST(TRUE AS INT) AS TEXT))"
    # A string after a JSON path is the alias, as with AS (it joined the path).
    for kwargs in ({}, {"column_types": _typed(("attrs", "json"))}):
        aliased = _convert("SELECT id, attrs->>'$.a' 'a' FROM t", **kwargs)
        assert aliased.converted_sql == _convert(
            "SELECT id, attrs->>'$.a' AS 'a' FROM t", **kwargs
        ).converted_sql
        assert aliased.classification is Classification.AUTO and aliased.warnings == []
    # A bit-value or hexadecimal literal is written as a bit string, which Aurora DSQL refuses:
    # Review needed (it was Automatic).
    for sql in ("SELECT id FROM t WHERE uuid = x'1F'", "SELECT 0x1F", "SELECT b'101'"):
        literal = _convert(sql)
        assert literal.classification is Classification.MANUAL, sql
        assert [w.code for w in literal.warnings] == ["BIT_STRING"], sql


def test_a_tinyint_1_changed_in_schema_conversion_is_read_as_its_new_type() -> None:
    from tests.test_v597_tinyint_edit import _SMALLINT_EDIT, _sql

    assert _sql("SELECT id FROM t", None) == "SELECT id FROM t"
    assert _sql("SELECT id FROM t WHERE flag", {"shop.t": _SMALLINT_EDIT}) == (
        "SELECT id FROM t WHERE flag <> 0"
    )
    assert _sql("SELECT id FROM t WHERE flag", None) == "SELECT id FROM t WHERE flag"


_MYSQL_BULLET = {
    "en": "Query Converter, MySQL", "ko": "Query Converter, MySQL", "ja": "Query Converter、MySQL",
}
_BOOLEAN_AS_TEXT = {"en": "a boolean stored as text", "ko": "텍스트로 저장하는 불리언", "ja": "テキストとして格納するブール値"}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_mysql_query_converter_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), _MYSQL_BULLET[language])
    for marker in ("`!`", "`SET`", "`TINYINT(1)`", "`REGEXP_LIKE`", "JSON", "`b'...'`",
                   "`x'...'`", "`0x`", "Review needed", _BOOLEAN_AS_TEXT[language]):
        assert marker in bullet, (language, marker)


def test_postgresql_source_sets_begins_and_bit_strings_are_review_needed() -> None:
    # Aurora DSQL runs every transaction at REPEATABLE READ and refuses another level; it
    # refuses session_replication_role (v0.1.595 graded both Automatic).
    for sql in ("BEGIN ISOLATION LEVEL READ COMMITTED",
                "BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED"):
        result = _convert(sql, SourceType.POSTGRES)
        assert result.converted_sql == "BEGIN ISOLATION LEVEL READ COMMITTED", sql
        assert result.classification is Classification.MANUAL, sql
        assert [w.code for w in result.warnings] == ["SESSION_SETTING"], sql
    pg_set = _convert("SET session_replication_role = replica", SourceType.POSTGRES)
    assert pg_set.converted_sql == "SET session_replication_role = replica"
    assert [w.code for w in pg_set.warnings] == ["SESSION_SETTING"]
    # A bit string: Aurora DSQL has no bit type.
    bits = _convert("SELECT B'101'", SourceType.POSTGRES)
    assert bits.classification is Classification.MANUAL
    assert [w.code for w in bits.warnings] == ["BIT_STRING"]
    # A continued N'' string is joined (it was a parse error), and so is a B'' one.
    joined = _convert("SELECT N'a'\n'b'", SourceType.POSTGRES)
    assert (joined.converted_sql, joined.classification) == ("SELECT N'ab'", Classification.AUTO)
    assert _convert("SELECT B'10'\n'1'", SourceType.POSTGRES).converted_sql == "SELECT b'101'"
    # PostgreSQL 16's 0x, 0o and underscore numbers: Review needed (v0.1.596 read 1_000 as 1
    # AS _000, Automatic).
    for sql in ("SELECT 0x1F", "SELECT 0o17", "SELECT 1_000"):
        number = _convert(sql, SourceType.POSTGRES)
        assert number.classification is Classification.MANUAL, sql
        # Aurora DSQL reads PostgreSQL 16's number, so Test on target sends it as written.
        assert [w.code for w in number.warnings] == ["PARSE_ERROR", "TEST_AS_WRITTEN"], sql


_POSTGRES_BULLET = {
    "en": "Query Converter, PostgreSQL",
    "ko": "Query Converter, PostgreSQL",
    "ja": "Query Converter、PostgreSQL",
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_postgresql_query_converter_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), _POSTGRES_BULLET[language])
    for marker in ("`SET`", "`BEGIN`", "Review needed", "`N'...'`", "`B'...'`", "`X'...'`",
                   "`0x1F`", "`0o17`", "`1_000`"):
        assert marker in bullet, (language, marker)


def test_an_outer_join_lock_through_a_strict_function_or_exists_is_occ() -> None:
    # v0.1.595 gave these a false ROW_LOCK_REFUSED.
    for where in ("TRIM(b.s) = 'a'", "b.s REGEXP '^a'", "DATE_ADD(b.d, INTERVAL 1 DAY) > NOW()",
                  "EXISTS (SELECT 1 FROM c WHERE c.id = b.id)"):
        assert _lock_codes(where) == ["ROW_LOCK_OCC"], where
    # One Aurora DSQL refuses is still refused.
    assert _lock_codes("TRIM(NULL) = b.s") == ["ROW_LOCK_REFUSED"]


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_row_lock_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`TRIM`")
    for marker in ("`REGEXP`", "`DATE_ADD`", "`EXISTS`", "MySQL"):
        assert marker in bullet, (language, marker)


# -- 6. Fixed: the PostgreSQL CDC check and the KMS denial ----------------------------------


def test_the_cdc_check_names_an_array_of_a_domain() -> None:
    from tests.test_g153_extension_types_cdc import _probe
    from tests.test_v597_cdc_array_of_domain import _ARRAYS_OF_A_DOMAIN

    from dsql_migrator.core.prerequisites_postgres import UNCARRYABLE_COLUMN_ARRIVES_NULL

    _conn, facts = _probe(_ARRAYS_OF_A_DOMAIN)
    found = {c.column: c for c in (facts.cdc_uncarryable_columns or {})["app.items"]}
    assert found["a"].declared_type == "app.tdom[]"  # an array of a domain over text
    assert all(c.reason == UNCARRYABLE_COLUMN_ARRIVES_NULL for c in found.values())


_ARRAY_OF_A_DOMAIN = {"en": "array of a domain", "ko": "domain 배열", "ja": "domain の配列"}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_array_of_a_domain_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), _ARRAY_OF_A_DOMAIN[language])
    assert "PostgreSQL" in bullet and "CDC" in bullet, language


def test_a_kms_denial_on_the_source_secret_says_what_the_key_needs() -> None:
    from dsql_migrator.core.secrets import SecretProvisionError

    from tests.test_secrets import _ensure, _FakeProvisionClient, _kms_denied_create

    client = _FakeProvisionClient(exists=False)
    _kms_denied_create(client)
    with pytest.raises(SecretProvisionError) as excinfo:
        _ensure(client, kms_key_id="alias/my-cmk")
    message = str(excinfo.value)
    assert "the key must be enabled" in message
    assert "kms:GenerateDataKey" in message and "kms:Decrypt" in message
    # And when the secret already exists (test_a_kms_denial_on_update_says_what_the_secrets_own_key_needs).
    from tests.test_secrets import _client_error

    client = _FakeProvisionClient(exists=True)
    client.put_secret_value = lambda **_kw: (_ for _ in ()).throw(  # type: ignore[assignment]
        _client_error("AccessDeniedException", "Access to KMS is not allowed")
    )
    with pytest.raises(SecretProvisionError) as excinfo:
        _ensure(client, kms_key_id="alias/my-cmk")
    message = str(excinfo.value)
    assert "that key must be enabled" in message
    assert "kms:GenerateDataKey" in message and "kms:Decrypt" in message


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_kms_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "KMS")
    assert "CDC" in bullet, language


# -- 7. Known issues -------------------------------------------------------------------------


def _previous_known(version: str, following: str, language: str) -> str:
    heading = _HEADINGS[language][_KNOWN]
    entry = _text(language).split(f"## {version}\n", 1)[1].split(f"## {following}\n", 1)[0]
    return entry.split(f"### {heading}\n", 1)[1].split("\n### ", 1)[0]


# The v0.1.596 and v0.1.595 known issues this release fixes, by a phrase only their lines
# hold (tests/test_v596_changelog.py and tests/test_v595_changelog.py pin those entries).
_FIXED_HERE = {
    "v0.1.596": {"en": ("activity-log warning", "does not name the triggers"),
                 "ko": ("활동 로그 경고", "트리거를 밝히지 않습니다"),
                 "ja": ("アクティビティログの警告", "トリガーを示しません")},
    "v0.1.595": {lang: ("`TRIM`", "`session_replication_role`", "`!y IS NULL`", "`smallint`",
                        "`attrs->>'$.a' 'a'`", "`B'...'`", "`DSQL_MIGRATOR_CDC_SECRET_KMS_KEY_ID`",
                        "`SET`")
                 for lang in LANGUAGES},
}
_FOLLOWING = {"v0.1.596": "v0.1.595", "v0.1.595": "v0.1.594"}


@pytest.mark.parametrize("language", LANGUAGES)
def test_known_issues_drop_what_this_release_fixes(language: str) -> None:
    known = _section(language, _KNOWN)
    for version, phrases in _FIXED_HERE.items():
        previous = _previous_known(version, _FOLLOWING[version], language)
        for phrase in phrases[language]:
            assert phrase in previous, (language, version, phrase)
            assert phrase not in known, (language, version, phrase)


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_known_issues_are_four_lines_the_still_line_last(language: str) -> None:
    lines = [line for line in _section(language, _KNOWN).splitlines() if line.strip()]
    assert len(lines) == 4, language
    assert lines[-1].startswith(_STILL[language]), language


# A column over 63 bytes in a changed key, or a referenced one: v0.1.597 compared the full name
# with the catalog's (its Known issues line). DELIBERATE v0.1.602 update: both are fixed, so
# these assert the fix (tests/test_v602_long_names.py); the released line stays pinned below.
_LONG_KEY = "tenant_" + "k" * 57


def test_an_append_with_a_long_column_in_a_changed_key_loads() -> None:
    from tests.test_ui_data_migration import (
        _FakeExporter,
        _FakeImporter,
        _FakeWatermarkCapturer,
        _watermark,
    )
    from tests.test_ui_data_migration import _inputs as _migration_inputs

    assert len(_LONG_KEY.encode()) == 64
    orders = TableDef(name="orders", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="int", nullable=False),
        ColumnDef(name=_LONG_KEY, mysql_type="int", nullable=False),
    ])
    applied = TableConversion(table="orders", target_ddl=(
        f'CREATE TABLE "orders" ("id" bigint NOT NULL, "{_LONG_KEY}" bigint NOT NULL, '
        f'PRIMARY KEY ("{_LONG_KEY}", "id"))'
    ))
    migrator = engine_mod.BatchedTableMigrator(
        dataclasses.replace(
            _migration_inputs(), replace_tables=frozenset(),
            table_conversions={"orders": applied},
        ),
        exporter=_FakeExporter(),  # type: ignore[arg-type]
        watermark_capturer=_FakeWatermarkCapturer(_watermark()),  # type: ignore[arg-type]
        importer_factory=lambda _i: _FakeImporter(),  # type: ignore[arg-type,return-value]
        table_recreator=lambda _t: [],
        target_counter=lambda _t: 500,  # the table holds rows
        # Aurora DSQL holds the applied key, its long column cut to 63 bytes.
        target_pk_reader=lambda _t: [pg_stored_name(_LONG_KEY), "id"],
    )
    migrator.migrate_table(orders)


def test_a_long_referenced_column_is_matched_by_its_stored_name() -> None:
    from dsql_migrator.core.target_introspector import unique_index_state

    from tests.test_target_introspector import _IdxConnection

    # A valid unique index on the column, named as Aurora DSQL stores it.
    ready = _IdxConnection(rows=[("ux", True, [pg_stored_name(_LONG_KEY)])])
    assert unique_index_state(
        "app.parent", [_LONG_KEY], connection_factory=lambda: ready
    ) == "valid"


_FOREIGN_KEY = {"en": "foreign-key pass", "ko": "외래 키 단계", "ja": "外部キーの段階"}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_long_key_line(language: str) -> None:
    line = _bullet(_section(language, _KNOWN), "63")
    assert _FOREIGN_KEY[language] in line, language


def test_mysql_bit_operators_are_written_over_64_bits_since() -> None:
    # This release left MySQL's unsigned 64-bit reading a known issue; it is fixed since: a
    # shift is computed over a bigint, and a result whose top bit is set is flagged.
    shifted = _convert("SELECT 1 << 40 FROM t")
    assert shifted.converted_sql == "SELECT CAST(1 AS BIGINT) << 40 FROM t"
    assert shifted.classification is Classification.AUTO
    complement = _convert("SELECT ~0 FROM t")
    assert complement.converted_sql == "SELECT ~0 FROM t"
    assert complement.classification is Classification.MANUAL
    assert _convert("SELECT -2 ^ 1 FROM t").converted_sql == "SELECT -2 # 1 FROM t"


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_unsigned_bit_line(language: str) -> None:
    line = _bullet(_section(language, _KNOWN), "`~`")
    assert "MySQL" in line and "64" in line and "Aurora DSQL" in line, language


def test_a_case_insensitive_regexp_like_over_an_a_z_pattern_is_automatic() -> None:
    # MySQL's 'i' folds the case of every letter, so REGEXP_LIKE('Straße', 'STRASSE', 'i') is
    # 1; Aurora DSQL's ~* (its C collation) folds A-Z only. A pattern of A-Z letters is written
    # ~* and graded Automatic with no note; one with other letters is noted.
    plain = _convert("SELECT id FROM t WHERE REGEXP_LIKE(s, 'STRASSE', 'i')")
    assert plain.converted_sql == "SELECT id FROM t WHERE CAST(s AS TEXT) ~* 'STRASSE'"
    assert plain.classification is Classification.AUTO and plain.warnings == []
    assert _convert("SELECT id FROM t WHERE REGEXP_LIKE(s, '^é', 'i')").warnings


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_regexp_like_line(language: str) -> None:
    line = _bullet(_section(language, _KNOWN), "`REGEXP_LIKE`")
    for marker in ("MySQL", "`ß`", "`ss`", "`k`"):
        assert marker in line, (language, marker)


_STILL = {"en": "- **Still:**", "ko": "- **여전히:**", "ja": "- **引き続き:**"}


def test_what_the_still_line_names_still_holds(monkeypatch) -> None:
    """Each item the v0.1.597 Still line names, as it behaves now: the CDC check's
    inner-domain NOT NULL was fixed in v0.1.601 (the check follows the applied target DDL),
    so that item asserts the fix."""
    from dsql_migrator.core.converter_postgres import build_pg_source_ddl, pg_value_limit_type
    from dsql_migrator.core.models import ObjectRef
    from dsql_migrator.core.source_dialect.postgres import (
        _PG_CDC_UNCARRYABLE_COLUMNS_SQL,
        PostgresSourceDialect,
        _pg_collect_triggers,
    )
    from dsql_migrator.ui import cutover as uic
    from dsql_migrator.ui.cutover_objects import (
        STATUS_ENABLED,
        STATUS_MISSING,
        classify_target_objects,
    )
    from dsql_migrator.ui.schema_conversion_apply import ApplyObject, replace_view_names

    from tests.test_cutover_objects import _aggregate_group, _group, _t

    # A Replace reads no trigger of a view: fixed in v0.1.601 (deliberate update; this pin
    # held it here), so a Replace now reads its views too.
    view = ApplyObject("app.v", ("CREATE VIEW app.v AS SELECT id FROM app.t",))
    assert replace_view_names([view]) == ["app.v"]
    # Check Aurora DSQL: an aggregate is not checked, and a trigger matches by name only.
    assert not _aggregate_group("app.agg(integer)").checked
    check = classify_target_objects(
        [_group("TRIGGER", "shop.trg_bi", "shop.renamed")],
        [_t("shop", "another_table", "TRG_BI")], [], is_postgres=False,
        now=datetime(2026, 12, 22, tzinfo=timezone.utc),
    )
    assert check.status == {
        ("TRIGGER", "shop.trg_bi"): STATUS_ENABLED, ("TRIGGER", "shop.renamed"): STATUS_MISSING,
    }
    assert uic._OBJECT_STATUS_SUFFIX[STATUS_MISSING] == "not found under this name"
    # The PostgreSQL collector read no trigger state: fixed in v0.1.602 (deliberate update;
    # this pin held the limit here), in the same one query.
    asked: list = []

    class _Connection:
        def execute(self, statement, _params):
            asked.append(str(statement))
            return SimpleNamespace(mappings=lambda: [{"name": "orders.audit", "on_truncate": False}])

    _pg_collect_triggers(_Connection(), "app")
    assert len(asked) == 1 and "t.tgenabled::text AS state" in asked[0]
    assert ObjectRef.model_fields["source_state"].default is None
    # Aurora DSQL's trigger state is read, so the line names the source's.
    from dsql_migrator.core.target_introspector import TARGET_TRIGGERS_QUERY

    assert "t.tgenabled" in TARGET_TRIGGERS_QUERY
    # An inet column loaded into text is read through CAST(... AS text) (`/32` kept).
    ip = SimpleNamespace(name="ip", mysql_type="inet", base_type=None)
    assert PostgresSourceDialect().select_column_sql(ip, target_type="text") == (
        'CAST("ip" AS text) AS "ip"'
    )
    # Before Evaluation, an upper-case reserved word is quoted in lower case.
    assert _convert("SELECT User FROM accounts").converted_sql == 'SELECT "user" FROM accounts'
    # A domain over a bare varchar keeps its type, and the size checks varchar's limit.
    body = ColumnDef(name="body", mysql_type="app.longstr", type_kind="domain",
                     base_type="character varying")
    assert pg_value_limit_type(body) == "character varying"
    assert '"body" app.longstr' in build_pg_source_ddl(TableDef(
        name="app.docs", primary_key=["id"],
        columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False), body],
    ))
    # A decimal tested as a condition is written d <> 0, as MySQL 8.0 reads it, not 5.7.
    assert _convert(
        "SELECT id FROM t WHERE d", column_types=_typed(("d", "decimal(5,2)"))
    ).converted_sql == "SELECT id FROM t WHERE d <> 0"
    # An E'' string continued with \' is read since v0.1.602 (deliberate update).
    escaped = _convert("SELECT E'a'\n'it\\'s'", SourceType.POSTGRES)
    assert escaped.converted_sql == "SELECT E'a'\n'it\\'s'" and escaped.warnings == []
    # The CDC check's inner-domain NOT NULL: FIXED in v0.1.601, so this now asserts the new
    # behaviour. The probe still folds a domain's NOT NULL one level deep (the field Debezium
    # marks required), but the check judges the target by the applied target DDL: a column
    # whose type there is still a domain over a NOT NULL domain is refused (23502), not landed
    # NULL. With no applied DDL it lands NULL, as before: Aurora DSQL cannot create a domain
    # over tsvector, so its type changes, and Schema Conversion writes no NOT NULL for an
    # inner domain's (tests/test_v601_k18_inner_domain_not_null.py).
    assert "(a.attnotnull OR (t.typtype = 'd' AND t.typnotnull)) AS not_null" in (
        " ".join(_PG_CDC_UNCARRYABLE_COLUMNS_SQL.split())
    )
    from dsql_migrator.core.prerequisites_postgres import (
        UNCARRYABLE_COLUMN_ARRIVES_NULL,
        UncarryableCdcColumn,
        check_columns_replicable,
    )
    from tests.test_g153_extension_types_cdc import _facts

    chain = ColumnDef(name="e_nn2", mysql_type="app.nn2", type_kind="domain",
                      base_type="tsvector", inner_domains=("app.nn1",), domain_not_null=True)
    probed = UncarryableCdcColumn("e_nn2", "app.nn2", UNCARRYABLE_COLUMN_ARRIVES_NULL,
                                  nullable=True, in_event=False)
    table = TableDef(name="app.t", primary_key=["id"],
                     columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False), chain])
    facts = _facts(cdc_uncarryable_columns={"app.t": (probed,)})
    kept = 'CREATE TABLE "app"."t" ("id" BIGINT NOT NULL, "e_nn2" app.nn2, PRIMARY KEY ("id"))'
    row = check_columns_replicable(table, facts, applied_ddl=kept)
    assert "`e_nn2` (app.nn2) is dropped from the change event but NOT NULL" in row.detail
    retyped = check_columns_replicable(table, facts, applied_ddl=kept.replace("app.nn2", "TEXT"))
    assert "so a row CDC inserts gets NULL" in check_columns_replicable(table, facts).detail
    assert "so a row CDC inserts gets NULL" in retyped.detail


# The trigger state left unread is the PostgreSQL source's: Aurora DSQL's is read (tgenabled).
_SOURCE_TRIGGER_STATE = {"en": "PostgreSQL source trigger state", "ko": "PostgreSQL 소스 트리거의 상태",
                         "ja": "PostgreSQL のソースのトリガーの状態"}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_still_line_names_them(language: str) -> None:
    line = _bullet(_section(language, _KNOWN), _STILL[language])
    for marker in ("Replace", "Drop & reload", "Check Aurora DSQL", "§10.3",
                   _SOURCE_TRIGGER_STATE[language], "`inet`", "`text`", "Evaluation",
                   "`varchar`", "MySQL 5.7", "`E'...'`", "`\\'`", "`NOT NULL`"):
        assert marker in line, (language, marker)


# -- 8. Documentation -------------------------------------------------------------------------

_CHAPTER_2 = {"en": "chapter 2", "ko": "2장", "ja": "第 2 章"}
_SECTIONS = ("§3.4", "§3.5", "§3.8", "§5.4", "§6.2", "§9.1", "§13.6", "FAQ")


def _manual(name: str) -> str:
    text = (_ROOT / "docs" / "manual" / "en" / name).read_text(encoding="utf-8")
    return " ".join(text.split())


def _manual_section(name: str, number: str) -> str:
    return _manual(name).split(f" ## {number} ", 1)[1].split(" ## ", 1)[0]


def test_each_section_the_bullet_names_holds_its_change() -> None:
    chapter_2 = _manual("02-evaluation-and-schema-conversion.md")
    assert "and so does an array of a domain, whatever the domain is built on" in chapter_2
    assert "needs `flag <> 0`, which the Query Converter writes for you" in chapter_2
    assert (
        "the page header's **Start migration** (**Re-run migration** after the first run) "
        "opens the same dialog on the Full Load step"
    ) in _manual_section("03-full-load.md", "3.4")
    assert "**Re-run migration** (it opens the same dialog)" in _manual_section(
        "03-full-load.md", "3.5"
    )
    assert "**The page header's Start migration / Re-run migration in CDC only**" in (
        _manual_section("03-full-load.md", "3.8")
    )
    assert "When the table's row counts match, Validation names the triggers Aurora DSQL has" in (
        _manual_section("05-validation.md", "5.4")
    )
    assert "**CDC does not stream a MySQL table with a name over 63 bytes.**" in (
        _manual_section("06-limitations.md", "6.2")
    )
    section_9_1 = _manual_section("09-query-validation.md", "9.1")
    for change in ("becomes one `SET` per setting", "Bit operators are computed over 64 bits", "A bit string (`B'...'`, `X'...'`) is"):
        assert change in section_9_1, change
    assert "in CDC only, which has none, it refuses to run while exclusions are in play" in (
        _manual_section("13-excluding-tables-and-columns.md", "13.6")
    )
    faq = _manual("11-customer-faq.md")
    assert "DSQL_MIGRATOR_CDC_SECRET_KMS_KEY_ID" in faq
    assert "Not tested on a live deployment." not in faq


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_manual_bullet_names_the_sections(language: str) -> None:
    bullet = _bullet(_section(language, _DOCS), "§13.6")
    for marker in (_CHAPTER_2[language], *_SECTIONS):
        assert marker in bullet, (language, marker)


# -- 9. Upgrade notes -------------------------------------------------------------------------

_EC2_HOST = {
    "en": "a single EC2 host runs it only when launched from it",
    "ko": "단일 EC2 호스트는 이 릴리스로 시작했을 때만 이 릴리스를 실행합니다",
    "ja": "単一 EC2 ホストでこのリリースが動くのは、このリリースで起動したときだけです",
}


def test_an_ec2_host_clones_its_code_at_first_boot_only() -> None:
    template = yaml.safe_load(
        (_ROOT / "deploy" / "cloudformation-ec2.yaml").read_text(encoding="utf-8")
    )
    host = template["Resources"]["AppHost"]["Properties"]
    assert "git clone --depth 1 --branch ${SourceRepoRef}" in (
        host["UserData"]["Fn::Base64"]["Fn::Sub"]
    )


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_app_stack_note(language: str) -> None:
    note = _bullet(_section(language, _UPGRADE), "IAM")
    assert _EC2_HOST[language] in note and "CDC" in note, language


def test_a_mysql_set_of_several_settings_converts_to_several_statements() -> None:
    result = _convert("SET NAMES utf8mb4, sql_mode = ''")
    assert result.converted_sql.count(";") == 1  # two statements


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_programs_importing_note(language: str) -> None:
    note = _bullet(_section(language, _UPGRADE), "`dsql_migrator`")
    assert "MySQL" in note and "`SET`" in note, language


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_rollback_note_names_v0_1_596(language: str) -> None:
    assert "v0.1.596" in _bullet(_section(language, _UPGRADE), "v0.1.596"), language
