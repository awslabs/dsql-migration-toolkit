# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.595 changelog entries (en, ko, ja) say what the code does.

Each pin on the entry's text sits next to a test of the fact it states, so a later change to
the code fails here rather than leaving the entry wrong.

* The entry sits directly below v0.1.596's (it was the top one, and pyproject's version,
  until v0.1.596 was released), and it has v0.1.594's headings in order.
* Changed: ``deploy/teardown.sh`` has no default stack name (the Upgrade notes name the old
  one, ``mysql-dsql-migrator``), and the lockfile's ``lxml-html-clean`` is 0.4.7 or later
  (the bullet names both advisories).
* Fixed: each bullet that says it was v0.1.594's known issue (a chained COMMIT / ROLLBACK,
  MySQL session SETs, a comparison before IS, the PostgreSQL CDC domain chain) names the
  code or form the converter now gives, and so do the RELEASE and number-as-condition
  bullets.
* Known issues: v0.1.594's bullets this release fixes are gone; the ones it keeps are still
  there; the new ones (a PostgreSQL-source SET or BEGIN isolation level, MySQL's ``!`` and
  an untyped ``<=>`` precedence, a decimal on MySQL 5.7, a string alias after a JSON path,
  a continued ``B'...'`` string) still hold in the code, and each says only what holds: the
  ``<=>`` line is limited to columns of unknown type, and the JSON-path alias is not a
  parse error.
* Documentation: the manual bullet names what PostgreSQL CDC changes on the source, which
  10.4 lists.
* Final review follow-up: the ``!`` line names ``!`` before a comparison, the continued-string
  bullet says a plain string, the two carried-over known issues keep what to do, and the
  guide bullet names the EC2 host's teardown check.
"""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

import pytest

from dsql_migrator.core.models import Classification, ColumnDef, SourceType, TableDef
from dsql_migrator.core.query_converter import QueryConverter

LANGUAGES = ("en", "ko", "ja")
_ROOT = Path(__file__).resolve().parents[1]
_CHANGELOG = {"en": "CHANGELOG.md", "ko": "CHANGELOG.ko.md", "ja": "CHANGELOG.ja.md"}

_HEADINGS = {
    "en": ("Changed", "Fixed", "Known issues", "Documentation", "Upgrade notes"),
    "ko": ("변경", "수정", "알려진 문제", "문서", "업그레이드 참고"),
    "ja": ("変更", "修正", "既知の問題", "ドキュメント", "アップグレードの注意"),
}
_CHANGED, _FIXED, _KNOWN, _DOCS, _UPGRADE = range(5)

# How each language names "v0.1.594's known issue".
_V594_KNOWN_ISSUE = {
    "en": "v0.1.594's known issue",
    "ko": "v0.1.594의 알려진 문제",
    "ja": "v0.1.594 の既知の問題",
}


def _text(language: str) -> str:
    return (_ROOT / _CHANGELOG[language]).read_text(encoding="utf-8")


def _entry(language: str) -> str:
    return _text(language).split("## v0.1.595\n", 1)[1].split("## v0.1.594\n", 1)[0]


def _section(language: str, index: int) -> str:
    heading = _HEADINGS[language][index]
    return _entry(language).split(f"### {heading}\n", 1)[1].split("\n### ", 1)[0]


def _bullet(text: str, marker: str) -> str:
    """The one line (a bullet) of ``text`` that holds ``marker``."""
    (line,) = [line for line in text.splitlines() if marker in line]
    return line


def _convert(sql: str, source: SourceType = SourceType.MYSQL, **kwargs):
    return QueryConverter(source_type=source, **kwargs).convert(sql)


# -- 0. The entry ---------------------------------------------------------------------------


def _versions(language: str) -> "list[str]":
    return re.findall(r"^## (v\d+\.\d+\.\d+)$", _text(language), re.MULTILINE)


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_entry_sits_directly_below_v0_1_596_with_its_sections_in_order(
    language: str,
) -> None:
    versions = _versions(language)
    assert versions.index("v0.1.595") == versions.index("v0.1.596") + 1, language
    entry = _entry(language)
    positions = [entry.index(f"\n### {heading}\n") for heading in _HEADINGS[language]]
    assert positions == sorted(positions), language


def test_the_entry_is_released_and_sits_directly_below_v0_1_596() -> None:
    # pyproject has moved past it, and the entry above it is v0.1.596's.
    project = tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    shipped = tuple(int(part) for part in project["project"]["version"].split("."))
    assert shipped > (0, 1, 595)
    versions = _versions("en")
    assert versions[versions.index("v0.1.595") - 1] == "v0.1.596"


# -- 1. Changed: teardown.sh and lxml-html-clean ------------------------------------------


def test_teardown_has_no_default_stack_name() -> None:
    script = (_ROOT / "deploy" / "teardown.sh").read_text(encoding="utf-8")
    assert 'STACK_NAME="${1:-${STACK_NAME:-}}"' in script
    assert "${STACK_NAME:-mysql-dsql-migrator}" not in script


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_teardown_bullets_name_the_script_and_the_old_stack_name(language: str) -> None:
    changed = _bullet(_section(language, _CHANGED), "`deploy/teardown.sh`")
    assert "`DELETE_ECR=true`" in changed, language
    upgrade = _bullet(_section(language, _UPGRADE), "`deploy/teardown.sh`")
    assert "`mysql-dsql-migrator`" in upgrade, language


def _locked_version(package: str) -> tuple[int, ...]:
    lock = tomllib.loads((_ROOT / "uv.lock").read_text(encoding="utf-8"))
    (version,) = [p["version"] for p in lock["package"] if p["name"] == package]
    return tuple(int(part) for part in version.split("."))


def test_the_lockfile_ships_a_fixed_lxml_html_clean() -> None:
    # Both advisories are fixed in 0.4.7.
    assert _locked_version("lxml-html-clean") >= (0, 4, 7)


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_dependency_bullet_names_both_advisories(language: str) -> None:
    bullet = _bullet(_section(language, _CHANGED), "`lxml-html-clean`")
    assert "`GHSA-5gvf-7wqf-r4cv`" in bullet and "`GHSA-vfhw-gfwp-vxfj`" in bullet, language
    assert "0.4.8" in bullet, language


# -- 2. Fixed -------------------------------------------------------------------------------


def test_the_chain_and_release_forms_the_bullet_states() -> None:
    assert _convert("COMMIT AND CHAIN").converted_sql == "COMMIT; BEGIN"
    assert _convert("ROLLBACK AND CHAIN").converted_sql == "ROLLBACK; BEGIN"
    assert _convert("END AND CHAIN", SourceType.POSTGRES).converted_sql == "COMMIT; BEGIN"
    assert _convert("ABORT WORK", SourceType.POSTGRES).converted_sql == "ROLLBACK"
    assert _convert("START TRANSACTION", SourceType.POSTGRES).converted_sql == "BEGIN"
    release = _convert("COMMIT RELEASE")
    assert release.converted_sql == "COMMIT"
    assert [w.code for w in release.warnings] == ["CONNECTION_RELEASE"]
    assert release.classification is Classification.MANUAL


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_chain_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`COMMIT AND CHAIN`")
    assert f"({_V594_KNOWN_ISSUE[language]})" in bullet, language
    assert "`COMMIT; BEGIN`" in bullet and "`ROLLBACK; BEGIN`" in bullet, language
    assert "`CONNECTION_RELEASE`" in bullet and "Review needed" in bullet, language


def test_the_session_set_forms_the_bullet_states() -> None:
    assert _convert("SET NAMES utf8mb4").converted_sql == "SET client_encoding = 'UTF8'"
    result = _convert("SET sql_mode = 'ANSI_QUOTES'")
    assert result.classification is Classification.MANUAL
    assert [w.code for w in result.warnings] == ["SESSION_SETTING"]


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_session_set_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`SET NAMES utf8mb4`")
    assert _V594_KNOWN_ISSUE[language] in bullet, language
    assert "`SET client_encoding = 'UTF8'`" in bullet and "`SESSION_SETTING`" in bullet, language


def test_the_comparison_before_is_forms_the_bullet_states() -> None:
    assert _convert("SELECT x = y IS NOT NULL FROM t").converted_sql == (
        "SELECT NOT (x = y) IS NULL FROM t"
    )
    lock = _convert(
        "SELECT a.id FROM a LEFT JOIN b ON a.b_id = b.id WHERE b.x = 1 IS NOT NULL FOR UPDATE"
    )
    assert [w.code for w in lock.warnings] == ["ROW_LOCK_OCC"]


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_comparison_before_is_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`NOT (x = y) IS NULL`")
    assert _V594_KNOWN_ISSUE[language] in bullet, language
    assert "`ROW_LOCK_OCC`" in bullet and "`ROW_LOCK_REFUSED`" in bullet, language


def test_a_number_condition_is_written_or_flagged_as_the_bullet_states() -> None:
    from dsql_migrator.core.converter import table_type_index

    table = TableDef(
        name="shop.t",
        columns=[ColumnDef(name="id", mysql_type="int"), ColumnDef(name="qty", mysql_type="int")],
        primary_key=["id"],
    )
    typed = _convert(
        "SELECT id FROM t WHERE qty", column_types=tuple(table_type_index([table]).values())
    )
    assert typed.converted_sql == "SELECT id FROM t WHERE qty <> 0"
    assert typed.classification is Classification.AUTO
    unknown = _convert("SELECT id FROM t WHERE qty")
    assert [w.code for w in unknown.warnings] == ["MYSQL_SEMANTICS"]
    assert unknown.classification is Classification.MANUAL


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_number_condition_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`qty <> 0`")
    assert "`MYSQL_SEMANTICS`" in bullet and "42804" in bullet, language


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_cdc_domain_chain_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "*Every column's type can be carried by CDC*")
    assert _V594_KNOWN_ISSUE[language] in bullet and "`tsvector`" in bullet, language


def test_the_cdc_probe_reads_the_shared_domain_chain() -> None:
    from dsql_migrator.core.source_dialect import postgres

    assert postgres._PG_DOMAIN_CHAIN_LATERAL in postgres._PG_CDC_UNCARRYABLE_COLUMNS_SQL


# -- 3. Known issues --------------------------------------------------------------------------

# v0.1.594's known issues this release fixes, by a phrase only their bullets hold
# (tests/test_v594_changelog.py pins that entry).
_FIXED_HERE = {
    "en": ("Still graded Automatic by the Query Converter", "reads only one domain level",
           "still cannot read `LIKE"),
    "ko": ("Query Converter가 여전히 Automatic으로 평가하는 것", "domain 한 단계까지만",
           "`LIKE … ESCAPE E'\\\\'`와 여러 줄에"),
    "ja": ("Query Converter が引き続き Automatic と判定するもの", "domain の 1 段階まで",
           "`LIKE … ESCAPE E'\\\\'` と、複数行"),
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_known_issues_drop_what_this_release_fixes(language: str) -> None:
    previous = _text(language).split("## v0.1.594\n", 1)[1].split("## v0.1.593\n", 1)[0]
    known = _section(language, _KNOWN)
    for phrase in _FIXED_HERE[language]:
        assert phrase in previous, (language, phrase)
        assert phrase not in known, (language, phrase)
    # Carried over: they still hold.
    for kept in ("`inet`", "`TRIM`", "65,535"):
        assert kept in known, (language, kept)


def test_the_new_known_issues_still_hold() -> None:
    # (A PostgreSQL-source SET Aurora DSQL refuses is Review needed since v0.1.597, pinned
    # below; MySQL's ! keeping NOT's precedence is fixed in v0.1.597, pinned below too.)
    # An E'' string continued with \' is still a parse error (the B'' continuation is
    # fixed in v0.1.597: tests/test_v597_continued_strings.py).
    escaped = _convert("SELECT E'a'\n'it\\'s'", SourceType.POSTGRES)
    assert [w.code for w in escaped.warnings] == ["PARSE_ERROR"]


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_new_known_issues_are_listed(language: str) -> None:
    known = _section(language, _KNOWN)
    for marker in ("`session_replication_role`", "`!y IS NULL`", "`B'...'`",
                   "`smallint`", "MySQL 5.7", "`DSQL_MIGRATOR_CDC_SECRET_KMS_KEY_ID`"):
        assert marker in known, (language, marker)


def test_a_postgresql_set_or_begin_aurora_dsql_refuses_is_review_needed_since_v0_1_597() -> None:
    # Aurora DSQL runs every transaction at REPEATABLE READ and refuses another level; it
    # refuses session_replication_role (tests/test_v597_postgresql_session_settings.py).
    for sql in ("BEGIN ISOLATION LEVEL READ COMMITTED",
                "BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED"):
        result = _convert(sql, SourceType.POSTGRES)
        assert result.converted_sql == "BEGIN ISOLATION LEVEL READ COMMITTED", sql
        assert result.classification is Classification.MANUAL, sql
        assert [w.code for w in result.warnings] == ["SESSION_SETTING"], sql
    pg_set = _convert("SET session_replication_role = replica", SourceType.POSTGRES)
    assert pg_set.converted_sql == "SET session_replication_role = replica"
    assert [w.code for w in pg_set.warnings] == ["SESSION_SETTING"]


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_postgresql_set_line_names_begin_too(language: str) -> None:
    line = _bullet(_section(language, _KNOWN), "`session_replication_role`")
    assert "`SET`" in line and "`BEGIN`" in line and "`READ COMMITTED`" in line, language


def _typed(*columns: tuple[str, str]) -> tuple:
    from dsql_migrator.core.converter import table_type_index

    table = TableDef(
        name="shop.t",
        columns=[ColumnDef(name="id", mysql_type="int")]
        + [ColumnDef(name=name, mysql_type=kind) for name, kind in columns],
        primary_key=["id"],
    )
    return tuple(table_type_index([table]).values())


def test_null_safe_equal_before_a_comparison_keeps_its_reading_since_v0_1_597() -> None:
    """The facts the known issue was pinned to, fixed in v0.1.597: MySQL's (x <=> y) = z is
    written in parentheses before Evaluation too (it was x IS NOT DISTINCT FROM y = z, which
    Aurora DSQL reads as x IS NOT DISTINCT FROM (y = z)), and !y IS NULL is (!y) IS NULL (it
    was NOT y IS NULL). The v0.1.595 entry stays as released; its known-issue text is pinned
    below."""
    untyped = _convert("SELECT x <=> y = z FROM t")
    assert untyped.converted_sql == "SELECT (x IS NOT DISTINCT FROM y) = z FROM t"
    assert untyped.classification is Classification.AUTO
    typed = _convert(
        "SELECT x <=> y = z FROM t", column_types=_typed(("x", "int"), ("y", "int"), ("z", "int"))
    )
    assert typed.converted_sql == "SELECT CAST(x IS NOT DISTINCT FROM y AS INT) = z FROM t"
    assert typed.classification is Classification.AUTO
    assert _convert(
        "SELECT !y IS NULL FROM t", column_types=_typed(("y", "int"))
    ).converted_sql == "SELECT (NOT (y <> 0)) IS NULL FROM t"


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_precedence_line_limits_null_safe_equal_to_before_evaluation(language: str) -> None:
    line = _bullet(_section(language, _KNOWN), "`!y IS NULL`")
    assert "`x <=> y = z`" in line and "Evaluation" in line, language


def test_a_decimal_or_double_condition_is_written_v_not_equal_zero() -> None:
    # MySQL 8.0 reads it so; MySQL 5.7's bare WHERE rounds a value within 0.5 to 0 first.
    types = _typed(("d", "decimal(5,2)"), ("r", "double"))
    for column in ("d", "r"):
        result = _convert(f"SELECT id FROM t WHERE {column}", column_types=types)
        assert result.converted_sql == f"SELECT id FROM t WHERE {column} <> 0"
        assert result.classification is Classification.AUTO


# How each language says "nonzero" in the MySQL 5.7 line.
_NONZERO = {"en": "nonzero", "ko": "0이 아닌", "ja": "0 でない"}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_mysql_57_line_names_the_nonzero_range(language: str) -> None:
    # A bare WHERE on 5.7 differs only for a nonzero value within 0.5 (0 is false either
    # way, -1 true); WHERE NOT d agrees on both versions, so the line names only WHERE.
    line = _bullet(_section(language, _KNOWN), "MySQL 5.7")
    assert _NONZERO[language] in line and "-0.5" in line and "±0.5" in line, language
    assert "`WHERE`" in line and "`v <> 0`" in line and "NOT" not in line, language


def test_a_string_alias_after_a_json_path_is_an_alias_since_v0_1_597() -> None:
    """The fact the known issue was pinned to, fixed in v0.1.597: the string after the path
    is the alias, as with AS, Automatic (it joined the path, '$.a' || 'a', Review needed). The
    same with Evaluation's types. The v0.1.595 entry stays as released (history); its
    known-issue text is pinned below."""
    for kwargs in ({}, {"column_types": _typed(("attrs", "json"))}):
        result = _convert("SELECT id, attrs->>'$.a' 'a' FROM t", **kwargs)
        with_as = _convert("SELECT id, attrs->>'$.a' AS 'a' FROM t", **kwargs)
        assert "||" not in result.converted_sql
        assert result.converted_sql == with_as.converted_sql
        assert result.classification is Classification.AUTO
        assert result.warnings == []


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_json_path_alias_is_its_own_line_not_a_parse_error(language: str) -> None:
    known = _section(language, _KNOWN)
    line = _bullet(known, "`attrs->>'$.a' 'a'`")
    assert "Review needed" in line and "`AS`" in line, language
    assert "JSON" not in _bullet(known, "`B'...'`"), language


# -- 4. Documentation -------------------------------------------------------------------------

# How each language says "what PostgreSQL CDC changes on the source".
_SOURCE_WRITES = {
    "en": "names what PostgreSQL CDC changes on the source",
    "ko": "PostgreSQL CDC가 소스에서 바꾸는 것을 밝히고",
    "ja": "PostgreSQL の CDC がソースで変更するものを示し",
}


def test_the_manual_names_what_postgresql_cdc_changes_on_the_source() -> None:
    chapter = (_ROOT / "docs" / "manual" / "en" / "10-conclusion.md").read_text(encoding="utf-8")
    principle = chapter.split("- **Source is read-only.**", 1)[1].split("\n- **", 1)[0]
    for change in ("replication slot", "publication", "`REPLICA IDENTITY FULL`"):
        assert change in principle, change


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_manual_bullet_names_the_source_changes(language: str) -> None:
    docs = _section(language, _DOCS)
    assert _SOURCE_WRITES[language] in docs, language


# -- 5. Final review follow-up ---------------------------------------------------------------


def test_mysql_not_before_a_comparison_is_read_first_since_v0_1_597() -> None:
    """The fact the known issue was pinned to, fixed in v0.1.597: MySQL reads !x = y as (!x) =
    y (live, P-5: !2 = 1 is 0, NOT 2 = 1 is 1), and the converter wrote NOT x = y, Automatic,
    typed or not. Now (!x) = y: Review needed before Evaluation, written for a number
    after."""
    untyped = _convert("SELECT !x = y FROM t")
    assert untyped.converted_sql == "SELECT (NOT x) = y FROM t"
    assert untyped.classification is Classification.MANUAL
    typed = _convert("SELECT !x = y FROM t", column_types=_typed(("x", "int"), ("y", "int")))
    assert typed.converted_sql == "SELECT CAST(NOT (x <> 0) AS INT) = y FROM t"
    assert typed.classification is Classification.AUTO


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_precedence_line_names_not_before_a_comparison(language: str) -> None:
    # FAILS WITHOUT THE FIX (final review, finding 7): only `!y IS NULL` was named.
    line = _bullet(_section(language, _KNOWN), "`!y IS NULL`")
    assert "`!x = y`" in line and "`IS`" in line, language


# How each language says "a plain string" in the continued-string bullet.
_PLAIN_STRING = {
    "en": "a plain string continued", "ko": "이어지는 일반 문자열", "ja": "続く通常の文字列",
}


def test_a_continued_escape_string_keeps_its_line_break() -> None:
    # Only a plain string becomes one; an E'' / U&'' one is copied with its line break.
    assert _convert("SELECT 'a'\n'b'", SourceType.POSTGRES).converted_sql == "SELECT 'ab'"
    for sql in ("SELECT E'a'\n'b'", "SELECT U&'a'\n'b'"):
        result = _convert(sql, SourceType.POSTGRES)
        assert result.converted_sql == sql
        assert result.classification is Classification.AUTO


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_continued_string_bullet_says_a_plain_string(language: str) -> None:
    # FAILS WITHOUT THE FIX (final review, finding 8): "a string continued on the next line".
    bullet = _bullet(_section(language, _FIXED), "`'2024-01-' '01'`")
    assert _PLAIN_STRING[language] in bullet, language


# The action each carried-over known issue ends with, as v0.1.594 gave it.
_KEPT_ACTIONS = {
    "en": (
        ("65,535", "create it over `text`"),
        ("`TRIM`", "ignore it if the condition needs a non-NULL value"),
    ),
    "ko": (("65,535", "`text`를 기반으로 만드세요"), ("`TRIM`", "NULL이 아닌 값이 필요하다면 무시하세요")),
    "ja": (
        ("65,535", "`text` を基にして作成してください"),
        ("`TRIM`", "NULL でない値が必要なら、無視してください"),
    ),
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_carried_over_known_issues_keep_what_to_do(language: str) -> None:
    # FAILS WITHOUT THE FIX (final review, finding 9): the trim dropped both actions.
    known = _section(language, _KNOWN)
    for marker, action in _KEPT_ACTIONS[language]:
        assert action in _bullet(known, marker), (language, marker)


# How each language says the EC2 host's teardown first checks that the stack exists.
_EC2_TEARDOWN = {
    "en": "the EC2 host's teardown first checks that the stack exists",
    "ko": "EC2 호스트의 정리(teardown)는 먼저 스택이 있는지 확인합니다",
    "ja": "EC2 ホストの解体は、まずスタックがあることを確認します",
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_guide_bullet_names_the_ec2_teardown_check(language: str) -> None:
    # The fact: tests/test_docs_stack_names.py runs the guide's block against a stub aws.
    bullet = _bullet(_section(language, _DOCS), "`dsql-migration-toolkit`")
    assert _EC2_TEARDOWN[language] in bullet, language
