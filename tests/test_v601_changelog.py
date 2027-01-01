# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.601 changelog entries (en, ko, ja) say what the code does.

Each pin on the entry's text sits next to a test of the fact it states, so a later change to
the code fails here rather than leaving the entry wrong.

* The entry sits directly below v0.1.602's and is released; it has its four headings in order, its
  summary is one sentence, each bullet is one line with a bold headline, and the English
  entry stays within its word budget.
* Fixed: view triggers listed by a Replace / Drop & reload, the retry's trigger line, the
  PostgreSQL CDC check following the applied target DDL, the Query Converter around stored
  program bodies and BEGIN ATOMIC, the Validation copy; then the Tested-live line.
* Known issues: the four new ones, of which the three of the Query Converter are fixed since
  (deliberate updates: those pins assert the fix), and one Still line naming v0.1.600.
* Documentation: the manual sections it names say what the entry says.
* Upgrade notes: image-only app stack update, no sink plugin change, the library additions,
  and the way back to v0.1.600.
"""

from __future__ import annotations

import dataclasses
import inspect
import re
from pathlib import Path

import pytest

from dsql_migrator.core import s3_provision
from dsql_migrator.core.models import Classification, SourceType, TableValidationResult
from dsql_migrator.core.prerequisites import PrerequisiteChecker
from dsql_migrator.core.prerequisites_postgres import (
    UncarryableCdcColumn,
    check_columns_replicable,
)
from dsql_migrator.core.query_converter import QueryConverter
from dsql_migrator.core.target_introspector import TargetTrigger
from dsql_migrator.ui.data_migration import _full_load_engine as engine
from dsql_migrator.ui.trigger_notices import dropped_notice, trigger_log_detail
from dsql_migrator.ui.validation import _failure_reasons

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.10
    import tomli as tomllib

LANGUAGES = ("en", "ko", "ja")
_ROOT = Path(__file__).resolve().parents[1]
_CHANGELOG = {"en": "CHANGELOG.md", "ko": "CHANGELOG.ko.md", "ja": "CHANGELOG.ja.md"}

_HEADINGS = {
    "en": ("Fixed", "Known issues", "Documentation", "Upgrade notes"),
    "ko": ("수정", "알려진 문제", "문서", "업그레이드 참고"),
    "ja": ("修正", "既知の問題", "ドキュメント", "アップグレードの注意"),
}
_FIXED, _KNOWN, _DOCS, _UPGRADE = range(4)
_TESTED_LIVE = {"en": "**Tested live:**", "ko": "**실환경 테스트:**", "ja": "**実環境でのテスト:**"}

AUTO, MANUAL = Classification.AUTO, Classification.MANUAL


def _text(language: str) -> str:
    return (_ROOT / _CHANGELOG[language]).read_text(encoding="utf-8")


def _entry(language: str) -> str:
    return _text(language).split("## v0.1.601\n", 1)[1].split("## v0.1.600\n", 1)[0]


def _section(language: str, index: int) -> str:
    heading = _HEADINGS[language][index]
    return _entry(language).split(f"### {heading}\n", 1)[1].split("\n### ", 1)[0]


def _lines(language: str, index: int) -> "list[str]":
    return [line for line in _section(language, index).splitlines() if line.strip()]


def _versions(language: str) -> "list[str]":
    return re.findall(r"^## (v\d+\.\d+\.\d+)$", _text(language), re.MULTILINE)


def _manual(language: str, chapter: str) -> str:
    return (_ROOT / "docs" / "manual" / language / chapter).read_text(encoding="utf-8")


def _flat(text: str) -> str:
    return " ".join(text.split())


def _mysql(sql: str):
    return QueryConverter(source_type=SourceType.MYSQL).convert(sql)


def _postgres(sql: str):
    return QueryConverter(source_type=SourceType.POSTGRES).convert(sql)


def _codes(result) -> "list[str]":
    return [warning.code for warning in result.warnings]


# -- 0. The entry ---------------------------------------------------------------------------


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_entry_sits_directly_below_v0_1_602_with_its_sections_in_order(
    language: str,
) -> None:
    versions = _versions(language)
    assert versions.index("v0.1.601") == versions.index("v0.1.602") + 1, language
    assert versions.index("v0.1.600") == versions.index("v0.1.601") + 1, language
    headings = re.findall(r"^### (.+)$", _entry(language), re.MULTILINE)
    assert headings == list(_HEADINGS[language]), language


def test_the_entry_is_released() -> None:
    # pyproject has moved past it, and the entry above it is v0.1.602's.
    pyproject = tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["version"] != "0.1.601"


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_summary_is_one_sentence(language: str) -> None:
    summary = _entry(language).split("\n### ", 1)[0].strip()
    stop = "。" if language == "ja" else ". "
    assert "\n" not in summary and summary.endswith(stop.strip()), language
    assert f"{summary} ".count(stop) == 1, language


@pytest.mark.parametrize("language", LANGUAGES)
def test_every_bullet_is_one_line_with_a_bold_headline(language: str) -> None:
    for index in range(4):
        for line in _lines(language, index):
            assert line.startswith("- **") and line.count("**") >= 2, (language, line)


def test_the_english_entry_stays_within_its_word_budget() -> None:
    assert len(_entry("en").split()) <= 540


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_fixed_section_has_its_eight_fixes_then_the_tested_live_line(language: str) -> None:
    lines = _lines(language, _FIXED)
    assert len(lines) == 9, language
    assert lines[-1].startswith(f"- {_TESTED_LIVE[language]}"), language
    assert all(_TESTED_LIVE[language] not in line for line in lines[:-1]), language


# -- 1. Fixed -------------------------------------------------------------------------------


def _view_trigger() -> TargetTrigger:
    return TargetTrigger(
        schema="app", table="v_orders", name="v_ii", enabled="O", tgtype=69,
        definition="CREATE TRIGGER v_ii INSTEAD OF INSERT ON app.v_orders FOR EACH ROW "
        "EXECUTE FUNCTION app.v_fn()",
    )


@pytest.mark.parametrize("language", LANGUAGES)
def test_a_dropped_views_trigger_is_listed_with_its_create_trigger(language: str) -> None:
    line = _lines(language, _FIXED)[0]
    assert "Replace" in line and "Drop & reload" in line and "CREATE TRIGGER" in line, language
    _header, body, definitions = dropped_notice((), cdc_migration=False, on_views=[_view_trigger()])
    assert "v_ii on app.v_orders" in body
    assert definitions.startswith("CREATE TRIGGER v_ii INSTEAD OF INSERT ON app.v_orders")
    detail = trigger_log_detail(
        [], writer="load", cdc_migration=False, dropped=[], dropped_on_views=[_view_trigger()]
    )
    assert "v_ii on app.v_orders" in detail


@pytest.mark.parametrize("language", LANGUAGES)
def test_a_retry_names_the_triggers_in_the_activity_log_too(language: str) -> None:
    line = _lines(language, _FIXED)[1]
    assert "Reload" in line and "Change & reload" in line and "activity log" in line, language
    assert "_log_full_load_triggers(" in inspect.getsource(engine.run_full_load_retry)


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_postgresql_cdc_check_reads_the_applied_target_ddl(language: str) -> None:
    line = _lines(language, _FIXED)[2]
    assert "Every column's type can be carried by CDC" in line and "`23502`" in line, language
    assert "applied_ddl" in inspect.signature(check_columns_replicable).parameters
    assert "applied_ddls" in inspect.signature(PrerequisiteChecker.check).parameters
    assert "domain_not_null" in {f.name for f in dataclasses.fields(UncarryableCdcColumn)}


@pytest.mark.parametrize("language", LANGUAGES)
def test_statements_after_a_mysql_body_convert_as_they_do_alone(language: str) -> None:
    line = _lines(language, _FIXED)[4]
    assert "`COMMIT; BEGIN`" in line and "`SET TIME ZONE`" in line, language
    program = "CREATE PROCEDURE p() BEGIN SELECT 1; END; "
    for tail, alone in (
        ("SET NAMES utf8mb4, time_zone = '+00:00'", "SET client_encoding = 'UTF8'; SET TIME ZONE 'UTC'"),
        ("COMMIT AND CHAIN", "COMMIT; BEGIN"),
    ):
        assert _mysql(tail).converted_sql == alone
        assert _mysql(program + tail).converted_sql.endswith(alone)
    noted = _mysql(program + "START TRANSACTION; SET time_zone = '+09:00'; COMMIT")
    assert "TIME_ZONE" in _codes(noted) and noted.classification is MANUAL


@pytest.mark.parametrize("language", LANGUAGES)
def test_a_body_keeps_its_statements_and_its_transaction_is_read(language: str) -> None:
    line = _lines(language, _FIXED)[5]
    assert "`SET`" in line and "`ROLLBACK`" in line, language
    trigger = (
        "CREATE TRIGGER trg BEFORE INSERT ON t FOR EACH ROW BEGIN SET NEW.id = NEW.id; "
        "SET NAMES utf8mb4, time_zone = '+00:00'; END"
    )
    assert _mysql(trigger).converted_sql == trigger
    event = (
        "CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO BEGIN SELECT 1; START TRANSACTION; "
        "SET time_zone = '+00:00'; COMMIT; END"
    )
    assert "TIME_ZONE" in _codes(_mysql(event))


@pytest.mark.parametrize("language", LANGUAGES)
def test_a_begin_atomic_procedure_keeps_its_first_statement(language: str) -> None:
    assert "`BEGIN ATOMIC`" in _lines(language, _FIXED)[6], language
    sql = (
        "CREATE PROCEDURE app.insert_data(a INT, b INT) LANGUAGE SQL BEGIN ATOMIC "
        "INSERT INTO app.tbl VALUES (a); INSERT INTO app.tbl VALUES (b); END"
    )
    result = _postgres(sql)
    assert result.converted_sql == sql and result.classification is AUTO


@pytest.mark.parametrize("language", LANGUAGES)
def test_a_count_mismatch_no_longer_says_its_counts_are_equal(language: str) -> None:
    assert "Validation" in _lines(language, _FIXED)[7], language
    item = TableValidationResult(
        table="app.items", source_row_count=4, target_row_count=3,
        row_count_match=False, checksum_match=False, matched=False,
    )
    assert _failure_reasons(item) == ["Row count differs — source 4, target 3."]


# -- 2. Known issues ------------------------------------------------------------------------


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_new_query_converter_known_issues_are_fixed_since(language: str) -> None:
    lines = _lines(language, _KNOWN)
    assert len(lines) == 5, language
    assert "`CREATE PROCEDURE`" in lines[0] and "`AS BEGIN … END`" in lines[0], language
    procedure = _mysql("CREATE PROCEDURE p() BEGIN SELECT 1; END")
    assert "AS BEGIN" in procedure.converted_sql and procedure.classification is MANUAL
    function = _mysql("CREATE FUNCTION f(x INT) RETURNS INT DETERMINISTIC RETURN x + 1")
    assert "AS RETURN" in function.converted_sql and function.classification is MANUAL
    assert "`SET`" in lines[1] and "`CREATE FUNCTION`" in lines[1], language
    sql = "CREATE FUNCTION f() RETURNS int LANGUAGE sql SET search_path = public AS $$ SELECT 1 $$"
    header_set = _postgres(sql)
    assert header_set.converted_sql == sql and header_set.classification is AUTO
    assert "`START TRANSACTION`" in lines[2], language
    first = _mysql(
        "CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO BEGIN START TRANSACTION; "
        "SET time_zone = '+00:00'; COMMIT; END"
    )
    assert "TIME_ZONE" in _codes(first)


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_still_line_names_v0_1_600(language: str) -> None:
    line = _lines(language, _KNOWN)[-1]
    assert "v0.1.600" in line and "`NOT NULL`" in line, language


# -- 3. Documentation -----------------------------------------------------------------------


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_manual_sections_named_say_what_the_entry_says(language: str) -> None:
    (line,) = _lines(language, _DOCS)
    for section in ("§2.2", "§2.3", "§3.4", "§5.4", "§9.1"):
        assert section in line, (language, section)
    assert "`bit(n)[]`" in _manual(language, "02-evaluation-and-schema-conversion.md")
    chapter9 = _flat(_manual(language, "09-query-validation.md"))
    assert "`COMMIT`" in chapter9 and "`ROLLBACK`" in chapter9


# -- 4. Upgrade notes -----------------------------------------------------------------------


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_upgrade_notes_say_image_only_and_no_plugin_change(language: str) -> None:
    lines = _lines(language, _UPGRADE)
    assert len(lines) == 4, language
    assert "IAM" in lines[0], language
    assert "sink plugin" in lines[1], language
    # v0.1.601 bundled v59, as v0.1.600 did; v0.1.602 moved past it (v60).
    assert int(s3_provision.PLUGIN_VERSION[1:]) >= 59
    for name in ("applied_ddls", "applied_ddl", "domain_not_null"):
        assert f"`{name}`" in lines[2], (language, name)
    assert "v0.1.600" in lines[3], language
