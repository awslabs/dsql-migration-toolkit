# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.600 changelog entries (en, ko, ja) say what the code does.

Each pin on the entry's text sits next to a test of the fact it states, so a later change to
the code fails here rather than leaving the entry wrong.

* The entry sits directly below v0.1.601's and is released; it has its four headings in order, its
  summary is one sentence, each bullet is one line with a bold headline, and the English
  entry stays within its word budget.
* Fixed: the Query Converter writes CREATE INDEX ASYNC, leaves out the parts Aurora DSQL
  refuses and the index does not need, and grades Review needed an index Aurora DSQL builds
  another way or refuses; a 22001 / 22003 dead letter names its column (sink plugin v59);
  then the Tested-live line.
* Known issues: the one-error-at-a-time line and one Still line naming v0.1.599.
* Documentation: the two manual sections it names say what the entry says.
* Upgrade notes: image-only app stack update, the optional sink plugin v59, the library
  additions, and the way back to v0.1.599.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from dsql_migrator.core import cdc, query_converter, s3_provision
from dsql_migrator.core.cdc_dlq import value_fit_columns_from_reason
from dsql_migrator.core.models import Classification, SourceType
from dsql_migrator.core.query_converter import QueryConverter
from dsql_migrator.core.value_range import unfit_column_note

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
    return _text(language).split("## v0.1.600\n", 1)[1].split("## v0.1.599\n", 1)[0]


def _section(language: str, index: int) -> str:
    heading = _HEADINGS[language][index]
    return _entry(language).split(f"### {heading}\n", 1)[1].split("\n### ", 1)[0]


def _lines(language: str, index: int) -> "list[str]":
    return [line for line in _section(language, index).splitlines() if line.strip()]


def _bullet(text: str, *markers: str) -> str:
    """The one line (a bullet) of ``text`` that holds every one of ``markers``."""
    (line,) = [line for line in text.splitlines() if all(m in line for m in markers)]
    return line


def _versions(language: str) -> "list[str]":
    return re.findall(r"^## (v\d+\.\d+\.\d+)$", _text(language), re.MULTILINE)


def _pg(sql: str, column_types=()):
    return QueryConverter(source_type=SourceType.POSTGRES, column_types=column_types).convert(sql)


def _mysql(sql: str):
    return QueryConverter().convert(sql)


def _codes(result) -> "list[str]":
    return [warning.code for warning in result.warnings]


# -- 0. The entry ---------------------------------------------------------------------------


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_entry_sits_directly_below_v0_1_601_with_its_sections_in_order(
    language: str,
) -> None:
    versions = _versions(language)
    assert versions.index("v0.1.600") == versions.index("v0.1.601") + 1, language
    assert versions.index("v0.1.599") == versions.index("v0.1.600") + 1, language
    headings = re.findall(r"^### (.+)$", _entry(language), re.MULTILINE)
    assert headings == list(_HEADINGS[language]), language


def test_the_entry_is_released() -> None:
    # pyproject has moved past it, and the entry above it is v0.1.601's.
    pyproject = tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["version"] != "0.1.600"
    assert _versions("en").index("v0.1.600") == _versions("en").index("v0.1.601") + 1


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_summary_is_one_sentence(language: str) -> None:
    summary = _entry(language).split("\n### ", 1)[0].strip()
    stop = "。" if language == "ja" else ". "
    assert "\n" not in summary and summary.endswith(stop.strip()), language
    assert f"{summary} ".count(stop) == 1, language
    assert "Query Converter" in summary and "CREATE INDEX" in summary and "CDC" in summary


@pytest.mark.parametrize("language", LANGUAGES)
def test_each_bullet_is_one_line_with_a_bold_headline(language: str) -> None:
    for index in range(4):
        lines = _lines(language, index)
        assert lines, (language, index)
        for line in lines:
            assert line.startswith("- **") and line.count("**") >= 2, (language, line)


def test_the_english_entry_stays_within_its_word_budget() -> None:
    assert len(_entry("en").split()) <= 540


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_fixed_section_has_its_four_fixes_then_the_tested_live_line(language: str) -> None:
    lines = _lines(language, _FIXED)
    assert len(lines) == 5, language
    assert lines[-1].startswith(f"- {_TESTED_LIVE[language]} "), language


# -- 1. CREATE INDEX ASYNC ------------------------------------------------------------------


@pytest.mark.parametrize("convert", [_mysql, _pg])
def test_a_plain_create_index_is_written_async_and_stays_automatic(convert) -> None:
    result = convert("CREATE INDEX ix ON t (a)")
    assert result.converted_sql.startswith("CREATE INDEX ASYNC ix ON t(")
    assert result.classification is AUTO
    assert _codes(result) == [query_converter.CODE_INDEX_ASYNC]
    assert "sys.wait_for_job" in result.warnings[0].message


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_async_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`CREATE INDEX ASYNC`")
    assert bullet.startswith("- **Query Converter"), language


# -- 2. Parts left out ----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("convert", "sql", "converted"),
    [
        (_pg, "CREATE INDEX ix ON t USING btree (a)", "CREATE INDEX ASYNC ix ON t(a)"),
        (_pg, "CREATE INDEX CONCURRENTLY ix ON t (a)", "CREATE INDEX ASYNC ix ON t(a)"),
        (_pg, 'CREATE INDEX ix ON t (c COLLATE "C")', "CREATE INDEX ASYNC ix ON t(c)"),
        (_pg, "CREATE INDEX ix ON t (c text_pattern_ops)", "CREATE INDEX ASYNC ix ON t(c)"),
        (_pg, "CREATE INDEX ix ON t (a) WITH (fillfactor=70)", "CREATE INDEX ASYNC ix ON t(a)"),
        (_pg, "CREATE INDEX ix ON t (a) TABLESPACE pg_default", "CREATE INDEX ASYNC ix ON t(a)"),
        (_pg, "CREATE INDEX ix ON ONLY t (a)", "CREATE INDEX ASYNC ix ON t(a)"),
        (_pg, "CREATE INDEX ix ON t (a DESC NULLS LAST)", "CREATE INDEX ASYNC ix ON t(a NULLS FIRST)"),
    ],
)
def test_the_parts_aurora_dsql_refuses_and_the_index_does_not_need_are_left_out(
    convert, sql: str, converted: str
) -> None:
    result = convert(sql)
    assert result.converted_sql == converted
    assert result.classification is AUTO


def test_mysqls_using_btree_algorithm_and_lock_are_left_out() -> None:
    result = _mysql("CREATE INDEX ix USING BTREE ON t (a) ALGORITHM=INPLACE LOCK=NONE")
    assert result.converted_sql.startswith("CREATE INDEX ASYNC ix ON t(a")
    assert "BTREE" not in result.converted_sql.upper().replace("BTREE_INDEX", "")
    assert "ALGORITHM" not in result.converted_sql and "LOCK" not in result.converted_sql
    assert result.classification is AUTO


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_left_out_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`ON ONLY`")
    for part in ("`USING btree`", "`ASC` / `DESC`", "`CONCURRENTLY`", '`COLLATE "C"`',
                 "`WITH (...)`", "`TABLESPACE`", "`USING BTREE`", "`ALGORITHM`", "`LOCK`"):
        assert part in bullet, (language, part)


# -- 3. Review needed -----------------------------------------------------------------------

_DOC = (("public.t", (("id", "integer"), ("doc", "jsonb"))),)


@pytest.mark.parametrize(
    ("convert", "sql"),
    [
        (_pg, "CREATE INDEX ix ON t USING gin (c)"),
        (_pg, "CREATE INDEX ix ON t (a1, a2, a3, a4, a5, a6, a7, a8, a9)"),
        (_mysql, "CREATE INDEX ix ON t (name(10))"),
        (_mysql, "CREATE FULLTEXT INDEX ix ON t (body)"),
        (_pg, 'CREATE INDEX ix ON t (c COLLATE "en_US")'),
    ],
)
def test_an_index_aurora_dsql_builds_another_way_or_refuses_is_review_needed(
    convert, sql: str
) -> None:
    result = convert(sql)
    assert result.classification is MANUAL
    assert query_converter.CODE_INDEX_FORM in _codes(result)


def test_a_key_of_a_type_aurora_dsql_cannot_index_is_review_needed_once_evaluation_has_run() -> None:
    sql = "CREATE INDEX ix ON public.t (doc)"
    assert _pg(sql).classification is AUTO  # no column types: Test on target tells
    result = _pg(sql, _DOC)
    assert result.classification is MANUAL
    assert query_converter.CODE_INDEX_FORM in _codes(result)


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_review_needed_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`FULLTEXT` / `SPATIAL`")
    assert "Evaluation" in bullet and ("8" in bullet or "9" in bullet), language


# -- 4. CDC dead letter names the column ----------------------------------------------------


def test_a_value_fit_dead_letter_names_its_column_and_the_banner_reads_it() -> None:
    # v59 shipped it; the bundled plugin (v60 since v0.1.602) keeps it.
    assert int(s3_provision.PLUGIN_VERSION[1:]) >= 59
    note = unfit_column_note([("amount", "numeric(18,6)")])
    assert note == ' [column: "amount" numeric(18,6)]'
    reason = f"sqlstate=22003 numeric field overflow{note} | pk: id=2 | op: c/r"
    assert value_fit_columns_from_reason(reason) == ("amount numeric(18,6)",)


def test_a_v58_stack_streams_as_before() -> None:
    # v59 changed only dead-letter text (v61, later, changed what the sink writes).
    assert cdc.dead_letter_changes_since("v58", "v59")


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_dead_letter_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`22003` / `22001`")
    assert "sink plugin v59" in bullet, language


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_tested_live_line_names_both_sources_and_the_sink(language: str) -> None:
    line = _lines(language, _FIXED)[-1]
    for name in ("Aurora DSQL", "MySQL", "PostgreSQL", "`CREATE INDEX`", "v59"):
        assert name in line, (language, name)


# -- Known issues, documentation, upgrade notes ---------------------------------------------


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_known_issues_end_with_one_still_line_naming_v0_1_599(language: str) -> None:
    lines = _lines(language, _KNOWN)
    assert len(lines) == 2, language
    assert "v0.1.599" in lines[-1], language


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_manual_sections_say_what_the_entry_says(language: str) -> None:
    line = _lines(language, _DOCS)[0]
    assert "§4.2" in line and "§9.1" in line, language
    manual = _ROOT / "docs" / "manual" / language
    chapter4 = (manual / "04-cdc-and-dsql-constraints.md").read_text(encoding="utf-8")
    assert "0.1.600" in chapter4 and "v59" in chapter4, language
    chapter9 = (manual / "09-query-validation.md").read_text(encoding="utf-8")
    assert "`CREATE INDEX ASYNC`" in chapter9 and "sys.wait_for_job" in chapter9, language


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_upgrade_notes(language: str) -> None:
    text = _section(language, _UPGRADE)
    assert len(_lines(language, _UPGRADE)) == 4, language
    assert "IAM" in _bullet(text, "IAM"), language
    plugin = _bullet(text, "v59")
    assert "Delete CDC infrastructure" in plugin and "Deploy CDC infrastructure" in plugin
    assert "v58" in plugin, language
    library = _bullet(text, "`dsql_migrator`")
    for name in ("`INDEX_ASYNC`", "`INDEX_FORM`", "`edited_column_types`"):
        assert name in library, (language, name)
    assert "v0.1.599" in _lines(language, _UPGRADE)[-1], language


def test_the_library_additions_exist() -> None:
    assert query_converter.CODE_INDEX_ASYNC == "INDEX_ASYNC"
    assert query_converter.CODE_INDEX_FORM == "INDEX_FORM"
    assert {"CODE_INDEX_ASYNC", "CODE_INDEX_FORM"} <= set(query_converter.__all__)
    QueryConverter(edited_column_types=())
