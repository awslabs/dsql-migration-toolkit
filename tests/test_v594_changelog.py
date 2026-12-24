# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.594 changelog entries (en, ko, ja) say what the code does.

Each pin on the entry's text sits next to a test of the fact it states, so a later change to
the code fails here rather than leaving the entry wrong.

* The Fixed bullet on a MySQL row lock over an outer join that arithmetic or a common
  function makes inner says it was v0.1.593's known issue and that such a query now gets
  ``ROW_LOCK_OCC``, and that a lock v0.1.593 called runnable though Aurora DSQL refuses it
  (``WHERE b.x = NULL``) now gets ``ROW_LOCK_REFUSED``; the Known-issue bullet that replaces
  v0.1.593's is narrowed to the functions the tool does not count (``TRIM``, ...).
* The Fixed bullet on a PostgreSQL view's ``FOR SHARE`` / ``FOR NO KEY UPDATE`` names
  ``VIEW_ROW_LOCK_REWRITTEN`` and says it was v0.1.593's known issue.
* The Upgrade notes name v0.1.593's ``VIEW_LOCK_REWRITTEN_NOTE`` and
  ``view_lock_refused_note`` as removed.
* The Known issues no longer carry v0.1.593's PostgreSQL view lock bullet or its arithmetic
  outer-join bullet, and have no bullet on excluding a NOT NULL-domain column (the exclusion
  is refused, so there is nothing left to warn about, and the Fixed bullet says so); the entry
  has no numeric(18,6) domain text (that item was not shipped).
* A trigger that fires on TRUNCATE is Review needed at effort Medium, not Unsupported, and
  its logic moves to a statement-level DELETE trigger; a routine in another language is
  Unsupported at effort Significant. The other PostgreSQL triggers' bullet says PostgreSQL's
  built-in trigger functions exist on Aurora DSQL.
* The bare-varchar Upgrade note says to recreate a table an earlier version created with a
  no-length varchar before relying on the size check; the downgrade note says going back to
  v0.1.593 is possible and to run Evaluation again there (until then it grades a domain over
  a domain Review needed with only its own domain's ``CREATE DOMAIN``).
* The domain size-check bullet says a NOT NULL-domain column cannot be excluded unless its
  target DDL uses the base type (the refusal follows the applied DDL). Schema Conversion's
  oversized-LOB note giving each column its own limit is pinned by a code test only.
"""

from __future__ import annotations

from pathlib import Path

import pytest

LANGUAGES = ("en", "ko", "ja")
_ROOT = Path(__file__).resolve().parents[1]
_CHANGELOG = {"en": "CHANGELOG.md", "ko": "CHANGELOG.ko.md", "ja": "CHANGELOG.ja.md"}

_HEADINGS = {
    "en": ("Changed", "Fixed", "Known issues", "Documentation", "Upgrade notes"),
    "ko": ("변경", "수정", "알려진 문제", "문서", "업그레이드 참고"),
    "ja": ("変更", "修正", "既知の問題", "ドキュメント", "アップグレードの注意"),
}
_CHANGED, _FIXED, _KNOWN, _DOCS, _UPGRADE = range(5)

# How each language names "v0.1.593's known issue".
_V593_KNOWN_ISSUE = {
    "en": "v0.1.593's known issue",
    "ko": "v0.1.593의 알려진 문제",
    "ja": "v0.1.593 の既知の問題",
}


def _entry(language: str) -> str:
    text = (_ROOT / _CHANGELOG[language]).read_text(encoding="utf-8")
    return text.split("## v0.1.594\n", 1)[1].split("## v0.1.593\n", 1)[0]


def _section(language: str, index: int) -> str:
    heading = _HEADINGS[language][index]
    return _entry(language).split(f"### {heading}\n", 1)[1].split("\n### ", 1)[0]


def _bullet(text: str, marker: str) -> str:
    """The one line (a bullet) of ``text`` that holds ``marker``."""
    (line,) = [line for line in text.splitlines() if marker in line]
    return line


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_entry_has_its_sections_in_order(language: str) -> None:
    text = (_ROOT / _CHANGELOG[language]).read_text(encoding="utf-8")
    assert text.index("## v0.1.594\n") < text.index("## v0.1.593\n"), language
    entry = _entry(language)
    positions = [entry.index(f"\n### {heading}\n") for heading in _HEADINGS[language]]
    assert positions == sorted(positions), language


# -- 1. A row lock over an outer join made inner through arithmetic or a function --------


def _lock_codes(where: str) -> list[str]:
    from dsql_migrator.core.query_converter import QueryConverter

    sql = f"SELECT a.id FROM a LEFT JOIN b ON a.b_id = b.id WHERE {where} FOR UPDATE"
    return [warning.code for warning in QueryConverter().convert(sql).warnings]


def test_the_outer_join_lock_verdicts_the_bullets_state() -> None:
    from dsql_migrator.core.query_converter import CODE_ROW_LOCK_OCC, CODE_ROW_LOCK_REFUSED

    # Fixed: arithmetic and common functions make the join inner.
    for where in (
        "b.x + 1 = 2", "ABS(b.x) = 1", "LOWER(b.s) = 'a'", "(b.x = 1) IS TRUE", "b.x DIV 2 = 1",
    ):
        assert _lock_codes(where) == [CODE_ROW_LOCK_OCC], where
    # Fixed (sub-bullet): these were called runnable and are now refused.
    for where in (
        "b.x = ALL (SELECT 1)", "b.x = 1 IS NULL", "b.x = NULL", "b.x IN (NULL)",
        "b.x BETWEEN NULL AND 2", "b.x NOT IN (a.y, NULL)", "b.x = 10 / 0",
    ):
        assert _lock_codes(where) == [CODE_ROW_LOCK_REFUSED], where
    # Known issue: the null-tolerant ones. (The functions the tool did not count, TRIM ...,
    # are counted since v0.1.597: tests/test_v597_row_lock_exists_and_regexp_like.py.)
    for where in ("COALESCE(b.x, 0) = 0",):
        assert _lock_codes(where) == [CODE_ROW_LOCK_REFUSED], where


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_outer_join_bullet_names_the_known_issue_and_row_lock_occ(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`ROW_LOCK_OCC`")
    assert f"({_V593_KNOWN_ISSUE[language]})" in bullet, language
    assert "`ROW_LOCK_OCC`" in bullet and "`ROW_LOCK_REFUSED`" in bullet, language
    # A lock v0.1.593 called runnable is now refused: the example
    # test_the_outer_join_lock_verdicts_the_bullets_state checks.
    assert "`WHERE b.x = NULL`" in bullet, language


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_narrowed_known_issue_names_trim(language: str) -> None:
    known = _section(language, _KNOWN)
    bullet = _bullet(known, "`TRIM`")
    assert "`ROW_LOCK_REFUSED`" in bullet and "`EXISTS`" in bullet, language
    # v0.1.593's bullet (arithmetic, `WHERE b.x + 1 = 2`) is gone: that case is fixed.
    assert "b.x + 1" not in known, language


# -- 2. A PostgreSQL view's FOR SHARE / FOR NO KEY UPDATE ---------------------------------


def test_a_postgresql_view_lock_is_written_for_update_and_flagged() -> None:
    from dsql_migrator.core.assessor_postgres import PgViewRowLockRule
    from dsql_migrator.core.converter import SchemaConverter, pg_view_lock_rewrite
    from dsql_migrator.core.models import Classification, SourceType, ViewDef

    assert PgViewRowLockRule.rule_id == "VIEW_ROW_LOCK_REWRITTEN"
    text, clauses = pg_view_lock_rewrite(" SELECT t.id FROM t FOR SHARE OF t NOWAIT")
    assert text == " SELECT t.id FROM t FOR UPDATE OF t NOWAIT" and clauses
    converter = SchemaConverter(source_type=SourceType.POSTGRES)
    result = converter.convert_view(
        ViewDef(name="v", definition=" SELECT t.id FROM public.t t FOR NO KEY UPDATE")
    )
    assert result.target_ddl.endswith("FOR UPDATE"), result.target_ddl
    (warning,) = result.warnings
    assert warning.classification is Classification.MANUAL


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_postgresql_view_bullet_names_view_row_lock_rewritten(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`VIEW_ROW_LOCK_REWRITTEN`")
    assert _V593_KNOWN_ISSUE[language] in bullet, language
    assert "`FOR UPDATE`" in bullet and "Review needed" in bullet, language


# -- 3. Upgrade notes: the removed MySQL view lock names ----------------------------------


def test_the_mysql_view_lock_names_are_removed() -> None:
    from dsql_migrator.core import converter, mysql_view_sql

    for module in (mysql_view_sql, converter):
        for gone in ("VIEW_LOCK_REWRITTEN_NOTE", "view_lock_refused_note"):
            assert not hasattr(module, gone), (module.__name__, gone)
        for kept in ("rewrite_unsupported_lock_strength", "row_lock_refusal"):
            assert callable(getattr(module, kept)), (module.__name__, kept)


_REMOVED = {"en": "are removed", "ko": "없어졌습니다", "ja": "削除されました"}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_upgrade_notes_name_the_removed_view_lock_names(language: str) -> None:
    bullet = _bullet(_section(language, _UPGRADE), "`VIEW_LOCK_REWRITTEN_NOTE`")
    assert "`view_lock_refused_note`" in bullet, language
    assert _REMOVED[language] in bullet, language


# -- 4. What the Known issues no longer carry ---------------------------------------------

# v0.1.593's PostgreSQL view lock known issue, by its subject (tests/test_v593_changelog_
# followup.py pins it in that entry).
_V593_VIEW_LOCK_SUBJECT = {
    "en": "A PostgreSQL view whose definition holds `FOR SHARE` or `FOR NO KEY UPDATE`",
    "ko": "`FOR SHARE`나 `FOR NO KEY UPDATE`가 있는 PostgreSQL 뷰",
    "ja": "`FOR SHARE` や `FOR NO KEY UPDATE` がある PostgreSQL のビュー",
}
# A column whose domain is NOT NULL (the exclusion of one is refused, B5).
_NOT_NULL_DOMAIN = {
    "en": "whose domain is `NOT NULL`",
    "ko": "domain이 `NOT NULL`인",
    "ja": "domain が `NOT NULL` の",
}


def test_a_not_null_domain_column_cannot_be_excluded() -> None:
    from dsql_migrator.core.column_exclusion import _MESSAGES, B5
    from dsql_migrator.core.exclusion_rules import _BLOCKED_LABELS

    assert _BLOCKED_LABELS[B5] == "NOT NULL domain"
    assert "every row would fail" in _MESSAGES[B5]


@pytest.mark.parametrize("language", LANGUAGES)
def test_known_issues_drop_what_this_release_fixes(language: str) -> None:
    known = _section(language, _KNOWN)
    assert _V593_VIEW_LOCK_SUBJECT[language] not in known, language
    assert "`VIEW_ROW_LOCK_REWRITTEN`" not in known, language
    assert _NOT_NULL_DOMAIN[language] not in known and "23502" not in known, language
    # The refusal is described where it was fixed.
    fixed = _bullet(_section(language, _FIXED), "(*NOT NULL domain*)")
    assert _NOT_NULL_DOMAIN[language] in fixed, language
    # The item that was not shipped (a domain over bare numeric) has no text.
    assert "numeric(18,6)" not in _entry(language), language


_FOLLOWS_THE_APPLIED_DDL = {
    "en": "unless its target DDL uses the base type",
    "ko": "타깃 DDL이 기본 타입을 쓰지 않는 한 제외할 수 없으며",
    "ja": "ターゲット DDL が基本型を使わない限り除外できず",
}


def test_a_not_null_domain_column_given_its_base_type_can_be_excluded() -> None:
    from types import SimpleNamespace

    from dsql_migrator.core.column_exclusion import (
        build_exclusion_context,
        column_exclusion_verdict,
    )
    from dsql_migrator.core.models import ColumnDef, SourceInventory, TableDef

    table = TableDef(
        name="app.docs",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="doc", mysql_type="app.req_doc", type_kind="domain",
                      base_type="jsonb", domain_not_null=True),
        ],
        primary_key=["id"],
    )
    inventory = SourceInventory(tables=[table])
    ddl = 'CREATE TABLE "app"."docs" ("id" BIGINT NOT NULL, "doc" JSONB, PRIMARY KEY ("id"))'
    ctx = build_exclusion_context(inventory, {"app.docs": SimpleNamespace(target_ddl=ddl)})
    assert not column_exclusion_verdict("app.docs", "doc", ctx).blocked
    assert column_exclusion_verdict("app.docs", "doc", build_exclusion_context(inventory)).blocked


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_domain_bullet_says_the_refusal_follows_the_applied_ddl(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "(*NOT NULL domain*)")
    assert _FOLLOWS_THE_APPLIED_DDL[language] in bullet, language


# -- 5. TRUNCATE triggers and routines in other languages ---------------------------------


def test_the_grades_of_a_truncate_trigger_and_an_other_language_routine() -> None:
    from dsql_migrator.core.assessor import routine_finding_parts, trigger_finding_parts
    from dsql_migrator.core.models import Classification, ObjectRef, ObjectType

    trigger = ObjectRef(
        name="t.x", object_type=ObjectType.TRIGGER, unsupported_kind="TRUNCATE trigger"
    )
    classification, _risk, recommendation = trigger_finding_parts(trigger, is_postgres=True)
    assert classification is Classification.MANUAL
    assert "statement-level DELETE trigger" in recommendation
    routine = ObjectRef(
        name="f()", object_type=ObjectType.FUNCTION, unsupported_kind="LANGUAGE plperl function"
    )
    classification, risk, _recommendation = routine_finding_parts(routine, is_postgres=True)
    assert classification is Classification.UNSUPPORTED
    assert risk.startswith("This LANGUAGE plperl function has no Aurora DSQL form")


_EFFORT = {
    "en": ("effort Medium", "effort Significant"),
    "ko": ("작업량 Medium", "작업량 Significant"),
    "ja": ("作業量は Medium", "作業量は Significant"),
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_truncate_trigger_is_review_needed_and_the_routine_unsupported(
    language: str,
) -> None:
    fixed = _section(language, _FIXED)
    medium, significant = _EFFORT[language]
    trigger = _bullet(fixed, "`TRIGGER_UNSUPPORTED`")
    assert "Review needed" in trigger and medium in trigger, language
    assert "Unsupported" not in trigger, language
    assert "`DELETE`" in trigger, language
    routine = _bullet(fixed, "`PROC_PLPGSQL`")
    assert "Unsupported" in routine and significant in routine, language


_BUILT_IN_TRIGGER_FUNCTIONS = {
    "en": "PostgreSQL's built-in trigger functions (such as "
          "`suppress_redundant_updates_trigger()`) exist on Aurora DSQL",
    "ko": "PostgreSQL의 기본 제공 트리거 함수(`suppress_redundant_updates_trigger()` 등)가 "
          "Aurora DSQL에 있다고",
    "ja": "PostgreSQL の組み込みのトリガー関数 (`suppress_redundant_updates_trigger()` など) が "
          "Aurora DSQL にあると",
}


def test_a_plain_pg_trigger_is_told_built_in_trigger_functions_exist() -> None:
    from dsql_migrator.core.assessor import trigger_finding_texts

    _risk, recommendation = trigger_finding_texts(is_postgres=True)
    assert "built-in trigger functions, such as suppress_redundant_updates_trigger(), " \
        "exist on Aurora DSQL" in recommendation
    assert "Any other that is not listed" in recommendation


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_trigger_function_bullet_says_built_in_ones_exist(language: str) -> None:
    bullet = _bullet(_section(language, _FIXED), "`suppress_redundant_updates_trigger()`")
    assert _BUILT_IN_TRIGGER_FUNCTIONS[language] in bullet, language


# -- 6. Upgrade notes: a bare varchar, and going back to v0.1.593 -------------------------


def test_a_bare_varchar_is_measured_as_text_once_the_ddl_says_text() -> None:
    from dsql_migrator.core.converter_postgres import pg_value_limit_type
    from dsql_migrator.core.models import ColumnDef
    from dsql_migrator.core.prerequisites import value_limit_type

    column = ColumnDef(name="body", mysql_type="character varying", nullable=True)
    assert pg_value_limit_type(column) == "text"
    assert value_limit_type(column, applied="text") == "text"
    domain = ColumnDef(
        name="body", mysql_type="app.note", nullable=True,
        type_kind="domain", base_type="character varying",
    )
    assert pg_value_limit_type(domain) == "character varying"  # keeps 65,535 bytes


_VARCHAR_UNTIL_RECREATED = {
    "en": "a no-length `varchar` before relying on the size check",
    "ko": "길이 없는 `varchar`로 만든 테이블은 크기 검사에 의지하기 전에 다시 만드세요",
    "ja": "長さのない `varchar` で作成したテーブルは、サイズの確認に頼る前に作り直してください",
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_reapply_note_says_to_recreate_a_varchar_table(language: str) -> None:
    bullet = _bullet(_section(language, _UPGRADE), "**Drop & reload**")
    assert _VARCHAR_UNTIL_RECREATED[language] in bullet, language
    assert "**Replace existing objects**" in bullet, language


def test_the_new_column_fields_are_left_out_of_a_payload_while_empty() -> None:
    from dsql_migrator.core.models import ColumnDef

    fields = {"inner_domains", "domain_not_null"}
    plain = ColumnDef(name="c", mysql_type="app.work_email", nullable=True)
    assert not fields & plain.model_dump().keys()
    chain = ColumnDef(
        name="c", mysql_type="app.work_email", nullable=True, type_kind="domain",
        base_type="text", inner_domains=("app.email",), domain_not_null=True,
    )
    dumped = chain.model_dump()
    assert fields <= dumped.keys()
    # base_type holds the type the chain is finally built on, which is what a reader that
    # drops inner_domains grades the column by.
    assert dumped["base_type"] == "text"


_GOING_BACK = {
    "en": ("going back to v0.1.593 is possible", "run Evaluation again there"),
    "ko": ("v0.1.593으로 되돌릴 수 있습니다", "그곳에서 Evaluation을 다시 실행하세요"),
    "ja": ("v0.1.593 に戻すこともできます", "戻したら Evaluation をもう一度実行してください"),
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_downgrade_note_says_to_run_evaluation_again(language: str) -> None:
    # v0.1.593 restores a session this version saved without inner_domains and
    # domain_not_null (test_the_new_column_fields_are_left_out_of_a_payload_while_empty).
    going_back, rerun = _GOING_BACK[language]
    bullet = _bullet(_section(language, _UPGRADE), going_back)
    assert rerun in bullet, language
    assert "`CREATE DOMAIN`" in bullet and "Review needed" in bullet, language


# -- 6. Schema Conversion's oversized-LOB note gives each column its limit -----------------


def test_the_schema_conversion_lob_note_gives_each_column_its_limit() -> None:
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.models import ColumnDef, SourceType, TableDef

    table = TableDef(
        name="app.docs",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="code", mysql_type="bpchar"),
            ColumnDef(name="note", mysql_type="app.note", type_kind="domain",
                      base_type="character varying"),
        ],
        primary_key=["id"],
    )
    result = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    (warning,) = [w for w in result.warnings if "have no length limit" in w.message]
    assert "code (bpchar, limit 4,096 bytes)" in warning.message, warning.message
    assert ("note (app.note, a domain over character varying, limit 65,535 bytes, or 1 MiB if you "
            "create the domain over text)") \
        in warning.message, warning.message
    # The only 1 MiB is the domain's other limit (v0.1.602), not a flat figure for all.
    assert warning.message.split(" (For json/jsonb", 1)[0].count("1 MiB") == 1, warning.message
