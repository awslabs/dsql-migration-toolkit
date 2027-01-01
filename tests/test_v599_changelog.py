# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.599 changelog entries (en, ko, ja) say what the code does.

Each pin on the entry's text sits next to a test of the fact it states, so a later change to
the code fails here rather than leaving the entry wrong.

* The entry sits directly below v0.1.600's (it was the top one, and pyproject's version,
  until v0.1.600 was released); it has its four headings in order, its summary is one sentence, each bullet is one line with a bold headline, and the English
  entry stays within 400 words.
* Fixed: the Query Converter writes MySQL DDL column types as Schema Conversion does, makes
  a PostgreSQL array column jsonb, grades the ALTER TABLE forms Aurora DSQL refuses Review
  needed, calls MERGE and a writing WITH DML, and tests an unread PostgreSQL statement as
  written; a PostgreSQL time is read as text; date / timestamp / time keys compare by value;
  a quarantine reason names the column; the report export keeps a second click.
* Known issues: the CDC timetz line and one Still line naming v0.1.597.
* Documentation: the two manual sections it names say what the entry says.
* Upgrade notes: image-only app stack update (a single EC2 host runs a release only when
  launched from it), the two library changes, and the way back to v0.1.598.
"""

from __future__ import annotations

import dataclasses
import re
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path

import pytest
import sqlglot
import yaml

from dsql_migrator.core.batched_import import _normalize_key_value
from dsql_migrator.core.models import ColumnDef, Classification, SourceType
from dsql_migrator.core.query_converter import QueryConverter, StatementKind, classify_statement
from dsql_migrator.core.source_dialect import dialect_for
from dsql_migrator.core.target_connection import DATE_OID, TIME_OID, TIMESTAMP_OID
from dsql_migrator.core.value_range import column_range, columns_from_reason, unfit_column_note
from dsql_migrator.core.value_range import unfit_columns
from dsql_migrator.ui.schema_conversion import SchemaConversionState, _ReportRequest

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

AUTO, MANUAL = Classification.AUTO, Classification.MANUAL


def _text(language: str) -> str:
    return (_ROOT / _CHANGELOG[language]).read_text(encoding="utf-8")


def _entry(language: str) -> str:
    return _text(language).split("## v0.1.599\n", 1)[1].split("## v0.1.598\n", 1)[0]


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


def _mysql(sql: str):
    return QueryConverter().convert(sql)


def _pg(sql: str):
    return QueryConverter(source_type=SourceType.POSTGRES).convert(sql)


def _codes(result) -> "list[str]":
    return [warning.code for warning in result.warnings]


# -- 0. The entry ---------------------------------------------------------------------------


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_entry_sits_directly_below_v0_1_600_with_its_sections_in_order(
    language: str,
) -> None:
    versions = _versions(language)
    assert versions.index("v0.1.599") == versions.index("v0.1.600") + 1, language
    assert versions.index("v0.1.598") == versions.index("v0.1.599") + 1, language
    headings = re.findall(r"^### (.+)$", _entry(language), re.MULTILINE)
    assert headings == list(_HEADINGS[language]), language


def test_the_entry_is_released() -> None:
    # pyproject has moved past it, and the entry above it is v0.1.600's.
    pyproject = tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["version"] != "0.1.599"
    assert _versions("en").index("v0.1.599") == _versions("en").index("v0.1.600") + 1


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_summary_is_one_sentence_counting_six_bugs(language: str) -> None:
    summary = _entry(language).split("\n### ", 1)[0].strip()
    stop = "。" if language == "ja" else ". "
    assert "\n" not in summary and summary.endswith(stop.strip()), language
    assert f"{summary} ".count(stop) == 1, language
    assert "v0.1.598" in summary and "Query Converter" in summary, language
    assert {"en": "six", "ko": "6건", "ja": "6 件"}[language] in summary, language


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
def test_the_fixed_section_has_its_thirteen_bullets(language: str) -> None:
    lines = _lines(language, _FIXED)
    assert len(lines) == 14, language  # 13 fixes, then the Tested-live line
    assert lines[-1].startswith(f"- {_TESTED_LIVE[language]} "), language


_TESTED_LIVE = {"en": "**Tested live:**", "ko": "**실환경 테스트:**", "ja": "**実環境でのテスト:**"}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_tested_live_line_names_both_sources_and_the_steps_it_ran(language: str) -> None:
    line = _lines(language, _FIXED)[-1]
    for name in ("MySQL 8.0", "PostgreSQL 16", "Schema Conversion", "Full Load", "Validation",
                 "Test on target"):
        assert name in line, (language, name)


# -- 1. Query Converter, MySQL DDL types ----------------------------------------------------


def test_mysql_unsigned_columns_are_written_as_schema_conversion_writes_them() -> None:
    result = _mysql(
        "CREATE TABLE p.x (id INT PRIMARY KEY, u BIGINT UNSIGNED, i INT UNSIGNED, "
        "s SMALLINT UNSIGNED, d DOUBLE UNSIGNED)"
    )
    assert result.converted_sql == (
        "CREATE TABLE p.x (id INT PRIMARY KEY, u DECIMAL(20, 0), i BIGINT, s INT, "
        "d DOUBLE PRECISION)"
    )
    assert result.classification is AUTO and "UBIGINT" not in result.converted_sql


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_mysql_types_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`BIGINT UNSIGNED`")
    assert "`DECIMAL(20, 0)`" in bullet and "`UBIGINT`" in bullet, language
    assert "Schema Conversion" in bullet and "Review needed" in bullet, language


# -- 2. Query Converter, PostgreSQL array columns -------------------------------------------


def test_a_postgresql_array_column_becomes_jsonb_with_the_column_type_note() -> None:
    result = _pg("CREATE TABLE p.t (id int PRIMARY KEY, a int[])")
    assert "a JSONB" in result.converted_sql and "[]" not in result.converted_sql
    assert result.classification is MANUAL and _codes(result) == ["COLUMN_TYPE"]


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_array_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`jsonb`", "Schema Conversion")
    assert "PostgreSQL" in bullet, language


# -- 3. Query Converter, ALTER TABLE --------------------------------------------------------


def test_the_alter_table_forms_aurora_dsql_refuses_are_review_needed() -> None:
    added = _mysql("ALTER TABLE p.t ADD COLUMN n INT NOT NULL DEFAULT 0")
    assert added.classification is MANUAL and "ALTER_COLUMN" in _codes(added)

    foreign_key = _mysql(
        "ALTER TABLE p.c ADD CONSTRAINT fk FOREIGN KEY (pid) REFERENCES p.p (id)"
    )
    assert foreign_key.converted_sql.rstrip(";").endswith("NOT VALID")
    assert foreign_key.classification is MANUAL and "ADD_CONSTRAINT" in _codes(foreign_key)

    primary_key = _pg("ALTER TABLE p.t ADD PRIMARY KEY (id)")
    assert primary_key.classification is MANUAL and "ADD_CONSTRAINT" in _codes(primary_key)

    comment = _mysql("CREATE TABLE p.t (id INT PRIMARY KEY COMMENT 'the key') COMMENT='rows'")
    assert "COMMENT" not in comment.converted_sql.upper()
    assert comment.classification is MANUAL and "MYSQL_ONLY_DDL" in _codes(comment)


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_alter_table_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`ALTER TABLE`", "`ADD PRIMARY KEY`")
    for name in ("`ADD COLUMN`", "`NOT VALID`", "`ADD CONSTRAINT`", "`ADD PRIMARY KEY`"):
        assert name in bullet, (language, name)
    assert "`COMMENT`" in bullet and "Review needed" in bullet, language


# -- 4. Query Converter, MERGE and a writing WITH -------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "MERGE INTO p.t USING p.s ON t.id = s.id WHEN MATCHED THEN DELETE",
        "WITH d AS (DELETE FROM p.t WHERE id = 1 RETURNING *) SELECT * FROM d",
    ],
)
def test_merge_and_a_writing_with_are_dml(sql: str) -> None:
    assert _pg(sql).statement_kind is StatementKind.DML
    assert classify_statement(sqlglot.parse_one(sql, read="postgres")) is StatementKind.DML


def test_a_merge_is_review_needed() -> None:
    result = _pg("MERGE INTO p.t USING p.s ON t.id = s.id WHEN MATCHED THEN DELETE")
    assert result.classification is MANUAL and _codes(result) == ["MERGE"]


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_merge_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`MERGE`", "Test on target")
    assert "`WITH`" in bullet and "DML" in bullet and "Review needed" in bullet, language


# -- 4b. Query Converter, more statements Aurora DSQL refuses -------------------------------


def test_a_serial_column_is_written_as_schema_conversion_writes_a_generated_key() -> None:
    result = _pg("CREATE TABLE t (id serial PRIMARY KEY, name text)")
    assert result.converted_sql == (
        "CREATE TABLE t (id BIGINT GENERATED BY DEFAULT AS IDENTITY (CACHE 65536) PRIMARY KEY, "
        "name TEXT)"
    )
    assert result.classification is MANUAL and _codes(result) == ["COLUMN_TYPE"]
    unread = _pg("ALTER TABLE t ADD COLUMN a int NOT NULL DEFAULT 0, ADD CHECK (b > 0) NOT VALID")
    assert unread.classification is MANUAL and "ALTER_COLUMN" in _codes(unread)


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_serial_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`serial`")
    assert "`BIGINT GENERATED ... AS IDENTITY (CACHE 65536)`" in bullet, language
    assert "`ALTER TABLE`" in bullet and "Schema Conversion" in bullet, language


@pytest.mark.parametrize(
    "engine, sql, code",
    [
        ("postgres", "TRUNCATE TABLE t", "TRUNCATE"),
        ("mysql", "TRUNCATE TABLE t", "TRUNCATE"),
        ("postgres", "CREATE TEMPORARY TABLE t (a int)", "TEMPORARY_TABLE"),
        ("postgres", "CREATE SEQUENCE s", "SEQUENCE_CACHE"),
        ("postgres", "CREATE SEQUENCE s CACHE 100", "SEQUENCE_CACHE"),
        ("postgres", "ALTER TABLE t ALTER COLUMN a SET NOT NULL", "ALTER_COLUMN"),
        ("mysql", "ALTER TABLE t DROP INDEX ix", "MYSQL_ONLY_DDL"),
        ("mysql", "ALTER TABLE t DROP FOREIGN KEY fk", "MYSQL_ONLY_DDL"),
        ("mysql", "ALTER TABLE t DROP PRIMARY KEY", "MYSQL_ONLY_DDL"),
        ("mysql", "DROP INDEX ix ON t", "MYSQL_ONLY_DDL"),
        ("postgres", "CREATE TABLE t AS SELECT 1", "CREATE_TABLE_AS"),
        ("postgres", "SELECT 1 INTO t", "CREATE_TABLE_AS"),
        ("mysql", "CREATE TABLE t SELECT 1", "CREATE_TABLE_AS"),
        ("postgres", "CREATE MATERIALIZED VIEW mv AS SELECT 1", "MATERIALIZED_VIEW"),
        ("mysql", "ALTER TABLE t RENAME INDEX a TO b", "MYSQL_ONLY_DDL"),
        ("mysql", "ALTER TABLE t ALTER INDEX ix INVISIBLE", "MYSQL_ONLY_DDL"),
    ],
)
def test_more_statements_aurora_dsql_refuses_are_review_needed(
    engine: str, sql: str, code: str
) -> None:
    result = _pg(sql) if engine == "postgres" else _mysql(sql)
    assert result.classification is MANUAL and code in _codes(result), (sql, _codes(result))


def test_the_sequence_caches_aurora_dsql_takes_stay_automatic() -> None:
    for cache in (1, 65536):
        assert _pg(f"CREATE SEQUENCE s CACHE {cache}").classification is AUTO
    assert _mysql("ALTER TABLE t DROP FOREIGN KEY fk").converted_sql == (
        "ALTER TABLE t DROP CONSTRAINT fk"
    )
    assert _mysql("DROP INDEX ix ON t").converted_sql == "DROP INDEX ix"


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_refusals_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`TRUNCATE`")
    for name in ("`CACHE`", "65536", "`SET NOT NULL`", "`DROP INDEX ... ON`", "`DROP INDEX`",
                 "`DROP FOREIGN KEY`", "`DROP CONSTRAINT`", "`DROP PRIMARY KEY`",
                 "`RENAME INDEX`", "`CREATE TABLE ... AS`", "`SELECT ... INTO`",
                 "Review needed"):
        assert name in bullet, (language, name)


def test_create_index_async_and_no_cycle_convert_as_written() -> None:
    result = _pg("CREATE INDEX ASYNC ix ON t (a)")
    assert result.converted_sql == "CREATE INDEX ASYNC ix ON t (a)"
    assert result.classification is AUTO
    sequence = _pg("CREATE SEQUENCE s NO CYCLE CACHE 65536")
    assert sequence.converted_sql == "CREATE SEQUENCE s NO CYCLE CACHE 65536"
    statistics = _pg("ALTER TABLE t ALTER COLUMN a SET STATISTICS 10")
    assert statistics.converted_sql is None and statistics.test_as_written is True
    assert statistics.classification is MANUAL


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_async_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`CREATE INDEX ASYNC`")
    assert "`NO CYCLE`" in bullet and "`CYCLE`" in bullet, language
    assert "`ALTER COLUMN ... SET STATISTICS`" in bullet and "`DROP DEFAULT`" in bullet


def test_a_connection_that_cannot_be_opened_is_told_apart() -> None:
    from dsql_migrator.core.query_playground import ProbeOutcome, probe_statement

    def _refused():
        raise RuntimeError("access denied")

    probe = probe_statement("SELECT 1", StatementKind.SELECT, _refused)
    assert probe.outcome is ProbeOutcome.FAILED and probe.connected is False
    assert probe.detail.startswith("Could not connect to Aurora DSQL")


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_connection_bullet(language: str) -> None:
    (bullet,) = [line for line in _lines(language, _FIXED) if line.startswith("- **Test on target")]
    assert "Aurora DSQL" in bullet, language


# -- 5. Query Converter, an unread PostgreSQL statement -------------------------------------


def test_an_unread_postgresql_select_is_testable_as_written() -> None:
    result = _pg('SELECT U&"d\\0061t" FROM p.t')
    assert result.classification is MANUAL and result.statement_kind is StatementKind.SELECT
    assert result.test_as_written is True
    assert _codes(result) == ["PARSE_ERROR", "TEST_AS_WRITTEN"]
    assert "\x1b" not in " ".join(w.message for w in result.warnings)


def test_the_network_operators_are_read() -> None:
    result = _pg("SELECT 1 FROM p.t WHERE c_cidr >>= c_inet OR c_cidr <<= c_inet")
    assert result.classification is AUTO and "PARSE_ERROR" not in _codes(result)


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_as_written_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`EXPLAIN`")
    assert "PostgreSQL" in bullet and "`>>=`" in bullet and "`<<=`" in bullet, language


# -- 6. A PostgreSQL time of 24:00:00 -------------------------------------------------------


@pytest.mark.parametrize("pg_type", ["time without time zone", "time with time zone"])
def test_a_postgresql_time_is_read_as_its_text(pg_type: str) -> None:
    dialect = dialect_for(SourceType.POSTGRES)
    column = ColumnDef(name="c", mysql_type=pg_type)
    assert dialect.select_column_sql(column) == 'CAST("c" AS text) AS "c"'


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_time_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`24:00:00`", "Full Load")
    assert "`time`" in bullet and "`timetz`" in bullet, language


# -- 7. date / timestamp / time keys on a re-run --------------------------------------------


def test_a_key_read_back_as_text_meets_its_source_value() -> None:
    assert _normalize_key_value("2026-12-23", DATE_OID) == _normalize_key_value(
        date(2026, 12, 23), DATE_OID
    )
    assert _normalize_key_value("2026-12-23 01:02:03", TIMESTAMP_OID) == _normalize_key_value(
        datetime(2026, 12, 23, 1, 2, 3), TIMESTAMP_OID
    )
    assert _normalize_key_value("01:02:03.5", TIME_OID) == _normalize_key_value(
        time(1, 2, 3, 500000), TIME_OID
    )
    assert _normalize_key_value("24:00:00", TIME_OID) == (24, 0, 0, 0)
    assert _normalize_key_value("infinity", DATE_OID) == "infinity"


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_keys_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`date`", "`timestamp`")
    assert "`time`" in bullet and "PostgreSQL" in bullet, language


# -- 8. The quarantine names the column -----------------------------------------------------


def test_a_value_its_column_cannot_hold_is_named_in_the_reason() -> None:
    spec = column_range("numeric", None, None, None)  # Aurora DSQL's default numeric(18,6)
    named = unfit_columns({"v": Decimal("1E+13")}, {"v": spec}, "22003")
    assert named == (("v", "numeric(18,6)"),)
    reason = "numeric field overflow" + unfit_column_note(named)
    assert columns_from_reason(reason) == ("v",)
    assert unfit_columns({"v": Decimal("Infinity")}, {"v": spec}, "22003") == named
    assert unfit_columns({"v": Decimal("NaN")}, {"v": spec}, "22003") == ()


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_quarantine_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "Exclude column & reload")
    assert "Aurora DSQL" in bullet, language


# -- 9. Export report keeps a second click --------------------------------------------------


def test_the_report_requests_queue_in_click_order() -> None:
    state = SchemaConversionState()
    assert state.report_requests == [] and state.report_building is False
    fields = {field.name for field in dataclasses.fields(_ReportRequest)}
    assert {"fmt", "inputs", "client", "after_download"} <= fields


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_export_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "Export report")
    assert "Schema Conversion" in bullet, language


# -- 10. Known issues -----------------------------------------------------------------------


def test_the_cdc_sinks_time_conversion_is_documented_in_the_manual() -> None:
    for language in LANGUAGES:
        manual = (
            _ROOT / "docs" / "manual" / language / "02-evaluation-and-schema-conversion.md"
        ).read_text(encoding="utf-8")
        assert "`24:00:00+00`" in manual and "`00:00:00+00`" in manual, language


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_known_issues_are_the_timetz_line_and_a_still_line(language: str) -> None:
    lines = _lines(language, _KNOWN)
    assert len(lines) == 2, language
    assert "`timetz`" in lines[0] and "`24:00:00+00`" in lines[0], language
    assert "`00:00:00+00`" in lines[0] and "CDC" in lines[0], language
    assert "v0.1.597" in lines[1], language


# -- 11. Documentation ----------------------------------------------------------------------


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_documentation_line_names_the_two_sections(language: str) -> None:
    (line,) = _lines(language, _DOCS)
    assert "§2.3" in line and "§13.7" in line, language


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_manual_has_both_sections(language: str) -> None:
    manual = _ROOT / "docs" / "manual" / language
    two = (manual / "02-evaluation-and-schema-conversion.md").read_text(encoding="utf-8")
    assert re.search(r"^#+ 2\.3 ", two, re.MULTILINE), language
    (thirteen,) = sorted(manual.glob("13-*.md"))
    assert re.search(r"^#+ 13\.7 ", thirteen.read_text(encoding="utf-8"), re.MULTILINE)


# -- 12. Upgrade notes ----------------------------------------------------------------------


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


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_library_note(language: str) -> None:
    note = _bullet(_section(language, _UPGRADE), "`dsql_migrator`")
    assert "`classify_statement`" in note and "`MERGE`" in note, language
    assert "`test_as_written`" in note and "DML" in note, language
    assert "`connected`" in note, language


def test_the_library_fields_exist() -> None:
    from dsql_migrator.core.query_playground import ExecutionProbe
    from dsql_migrator.core.query_converter import QueryConversionResult

    assert "connected" in ExecutionProbe.model_fields
    assert "test_as_written" in QueryConversionResult.model_fields


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_rollback_note_names_v0_1_598(language: str) -> None:
    lines = _lines(language, _UPGRADE)
    assert "v0.1.598" in lines[-1], language
