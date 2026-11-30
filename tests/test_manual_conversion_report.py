# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The manual tells the conversion report Schema Conversion downloads, in every language
(2026-11-30, conversion-report step 8).

Chapter 2 §2.2 gains "Download the conversion report" (placed before "The end state"), a
bullet in "Review, edit and apply" that links to it, and a pointer from §2.1's Export bullet.
Fact pins, not sentence pins: each quoted UI string is one the REAL Schema Conversion screen
draws (rendered with the NiceGUI double of tests/test_ui_schema_conversion.py) or the report
renderer writes, the file name is the one a click downloads, the formats are the ones the
report is offered in, the apply states are the renderer's own and the JSON's top-level keys
the renderer's. UI strings are quoted in English in every manual. A ko or ja page fails here
until it carries the same facts as the English one.
"""

from __future__ import annotations

import asyncio
import json
import re

import pytest

from tests.test_docs_links_and_deploy_reference import _anchors
from tests.test_g25_docs import LANGS, MANUAL, _flat, _has

_PAGE = "02-evaluation-and-schema-conversion.md"
_REVIEW = {"en": "### Review, edit and apply", "ko": "### 검토, 편집, 적용", "ja": "### 確認・編集・適用"}
_END_STATE = {"en": "### The end state", "ko": "### 최종 상태", "ja": "### 最終状態"}
# The subsection opens with when the report is available: after Generate (answer-first).
_AFTER_GENERATE = {"en": "After **{}**,", "ko": "**{}** 후에는", "ja": "**{}** の後"}
# The report's promise, as its own HTML footer makes it.
_NO_AI = {
    "en": "holds no AI output, credentials or row data",
    "ko": "AI 출력, 자격증명, 행 데이터를 담지 않습니다",
    "ja": "AI の出力、認証情報、行データを含みません",
}
# The JSON's omission rule, and the one key whose absence means "unknown".
_ABSENT = {
    "en": "A key that is absent means null, false or empty",
    "ko": "없는 키는 null, false 또는 빈 값을 뜻합니다",
    "ja": "存在しないキーは null、false または空を意味します",
}
# The header line the report gives each apply state (its HTML; the JSON's apply.state).
_APPLY_LABELS = {
    "NOT_APPLIED": "Not applied yet",
    "APPLIED": "Applied in this session",
    "APPLIED_BEFORE_RESTART": "Applied before the app restarted",
    "STEP_SKIPPED": "Schema Conversion was skipped",
}


def _raw(lang: str) -> str:
    return (MANUAL / lang / _PAGE).read_text(encoding="utf-8")


def _subsection(lang: str) -> "tuple[str, str]":
    """The one ``###`` heading between "Review, edit and apply" and "The end state", and
    the raw body under it."""
    raw = _raw(lang)
    review = raw.index(_REVIEW[lang] + "\n") + len(_REVIEW[lang])
    end = raw.index(_END_STATE[lang] + "\n")
    (heading,) = re.findall(r"(?m)^### .+$", raw[review:end])
    return heading, raw[raw.index(heading + "\n", review) + len(heading) : end]


def _anchor(lang: str) -> str:
    heading, _ = _subsection(lang)
    (slug,) = _anchors(heading + "\n")
    assert f"{slug}-1" not in _anchors(_raw(lang)), (lang, "the heading is not unique")
    return slug


def _bullet(block: str, opening: str) -> str:
    """The one top-level ``- `` bullet of ``block`` that contains ``opening``, continuation
    lines included."""
    bullets, current = [], None
    for line in block.splitlines():
        if line.startswith("- "):
            current = [line]
            bullets.append(current)
        elif current is not None and line.startswith("  "):
            current.append(line)
        else:
            current = None
    (bullet,) = ["\n".join(b) for b in bullets if opening in "\n".join(b)]
    return bullet


def _screen(monkeypatch):
    """The REAL Schema Conversion screen after Generate (tests/test_ui_schema_conversion.py's
    double), with the apply-mode select's options recorded too."""
    from tests import test_ui_schema_conversion as screens

    def _select(self, options=None, *_a, **kwargs):
        self.texts.extend(str(v) for v in (options or {}).values())
        if kwargs.get("label"):
            self.texts.append(str(kwargs["label"]))
        return self._El()

    monkeypatch.setattr(screens._ReportUi, "select", _select, raising=False)
    return screens._report_screen(monkeypatch)


@pytest.mark.parametrize("lang", LANGS)
def test_the_subsection_sits_before_the_end_state_and_both_pointers_reach_it(
    lang: str,
) -> None:
    slug = _anchor(lang)
    review_raw = _raw(lang).split(_REVIEW[lang] + "\n", 1)[1].split(_subsection(lang)[0], 1)[0]
    bullet = _bullet(review_raw, "**Export report:**")
    assert f"](#{slug})" in bullet, lang
    for name in ("**HTML**", "**JSON**", "**Expand all**"):
        assert name in bullet, (lang, name)
    evaluation = _raw(lang).split("## 2.1 ", 1)[1].split("## 2.2 ", 1)[0]
    assert f"](#{slug})" in _bullet(evaluation, "**Export:**"), lang


@pytest.mark.parametrize("lang", LANGS)
def test_the_ui_strings_it_quotes_are_the_screens(lang: str, monkeypatch) -> None:
    # The code first: the Generated DDL row, after Generate, holds Export report: HTML JSON
    # left of Expand all, in the formats the report is offered in (no Text form).
    from dsql_migrator.ui.schema_conversion_report import REPORT_FORMATS

    screen = _screen(monkeypatch)
    texts = screen.ui.texts
    (row,) = [t for t in texts if t.startswith("Generated DDL (")]
    order = [texts.index(t) for t in (row, "Export report:", "HTML", "JSON", "Expand all")]
    assert order == sorted(order)
    buttons = [b.text for b in screen.ui.export_buttons()]
    assert buttons == [fmt.upper() for fmt in REPORT_FORMATS] == ["HTML", "JSON"]
    quoted = {
        "Generate DDL for selected", "Export report:", "Expand all",
        "Skip if the object already exists", "Skip conversion & continue to Data Migration",
    }
    assert quoted <= set(texts), quoted - set(texts)
    # Before Generate the row, and so the report, does not exist.
    screen.conv_state.generated_node_ids = None
    screen.refresh()
    assert screen.ui.export_buttons() == []

    _, body = _subsection(lang)
    text = _flat(lang, body)
    assert text.lstrip().startswith(
        _flat(lang, _AFTER_GENERATE[lang].format("Generate DDL for selected"))
    ), lang
    for name in (*sorted(quoted - {"Expand all"}), *buttons, "Generated DDL"):
        assert _has(lang, text, f"**{name}**"), (lang, name)
    assert "**Text**" not in text, lang


@pytest.mark.parametrize("lang", LANGS)
def test_the_file_name_is_the_downloads(lang: str, monkeypatch) -> None:
    screen = _screen(monkeypatch)
    for button in screen.ui.export_buttons():
        asyncio.run(button.click_cb())
    names = [name for _body, name, _type in screen.ui.downloads]
    # The screen's source is the shop database; the stamp is the export's.
    shown = [
        re.sub(r"_shop_\d{8}-\d{6}\.", "_<database>_<YYYYMMDD-HHMMSS>.", name) for name in names
    ]
    assert shown == [
        "schema_conversion_report_<database>_<YYYYMMDD-HHMMSS>.html",
        "schema_conversion_report_<database>_<YYYYMMDD-HHMMSS>.json",
    ], names
    text = _flat(lang, _subsection(lang)[1])
    assert _has(lang, text, f"`{shown[0]}`"), lang
    assert "`.json`" in text, lang


@pytest.mark.parametrize("lang", LANGS)
def test_the_apply_states_and_report_labels_are_the_renderers(lang: str) -> None:
    from dsql_migrator.core import conversion_report as cr
    from dsql_migrator.core.models import SourceType
    from tests.test_conversion_report import _mysql_report

    assert set(_APPLY_LABELS) == {state.value for state in cr.ApplyState}
    for state in cr.ApplyState:
        html = cr.render_report_html(cr.ReportHeader(SourceType.MYSQL, apply_state=state), [])
        assert _APPLY_LABELS[state.value] in html, state
    report = _mysql_report("html")
    for label in ("Conversion warnings", "Recommendations", "changed since applied",
                  "chosen in Data Migration", "No AI output, credentials or row data"):
        assert label in report, label

    text = _flat(lang, _subsection(lang)[1])
    for state, label in _APPLY_LABELS.items():
        assert _has(lang, text, f"**{label}** (`{state}`)"), (lang, state)
    for label in ("Conversion warnings", "Recommendations", "changed since applied"):
        assert _has(lang, text, f"**{label}**"), (lang, label)
    # The exclusions are Data Migration's (chapter 13); the promise is the footer's.
    assert "(13-excluding-tables-and-columns.md)" in text, lang
    assert _has(lang, text, _NO_AI[lang]), lang


@pytest.mark.parametrize("lang", LANGS)
def test_the_json_keys_it_lists_are_the_renderers(lang: str) -> None:
    from dsql_migrator.core import conversion_report as cr
    from dsql_migrator.core.models import SourceType
    from tests.test_conversion_report import _mysql_report, _postgres_report

    reports = [json.loads(_mysql_report("json")), json.loads(_postgres_report("json"))]
    reports.append(json.loads(cr.render_report_json(
        cr.ReportHeader(SourceType.MYSQL), [], additional_views=[cr.AdditionalView("v", "")]
    )))
    keys = {key for report in reports for key in report}
    assert {"format_version", "metadata", "tables", "additional_views"} <= keys
    # exists_on_target: false is written (known absent), so a missing one means unknown.
    exists = [t.get("exists_on_target", "absent") for t in reports[0]["tables"]]
    assert False in exists and "absent" in exists, exists

    _, body = _subsection(lang)
    (paragraph,) = [p for p in body.split("\n\n") if "`format_version`" in p]
    named = set(re.findall(r"`([a-z_]+)`", paragraph))
    assert named - keys == {"exists_on_target"}, (lang, named - keys)
    assert keys <= named, (lang, keys - named)
    assert _has(lang, _flat(lang, paragraph), _ABSENT[lang]), lang


# What the manual says a skipped object is: both causes Apply reports SKIPPED for, and the
# edited object its own Apply to target replaces (review follow-up, 2026-11-30).
_SKIPPED_PARAGRAPH = {
    "en": "A **skipped** object", "ko": "**건너뜀**(skipped)", "ja": "**スキップ** (skipped)",
}
_SKIPPED_CAUSES = {
    "en": ("already existed on the target", "a table the tool does not create",
           "a Replace you did not confirm", "the report gives the reason"),
    "ko": ("타깃에 이미 있어서", "도구가 만들지 않는 테이블", "확인하지 않은 Replace",
           "리포트가 그 이유를 알려 줍니다"),
    "ja": ("ターゲットにすでに存在し", "ツールが作成しないテーブル", "確認しなかった Replace",
           "レポートがその理由を示します"),
}
_EDITED_REPLACES = {
    "en": "unless you edited its DDL: its own **Apply to target** replaces it",
    "ko": "DDL을 편집한 객체는 그 객체의 **Apply to target**이 확인을 받은 뒤 교체합니다",
    "ja": (
        "DDL を編集したオブジェクトは、そのオブジェクトの **Apply to target** が確認の後に"
        "置き換えます"
    ),
}
_OTHER_TABLES_COUNTED = {
    "en": "those on other tables are counted",
    "ko": "다른 테이블의 것은 개수로 나옵니다",
    "ja": "ほかのテーブルのものは件数で示されます",
}


def _skipped_paragraph(lang: str) -> str:
    _, body = _subsection(lang)
    (paragraph,) = [p for p in body.split("\n\n") if p.startswith(_SKIPPED_PARAGRAPH[lang])]
    return _flat(lang, paragraph)


def test_skipped_names_every_reason_apply_skips_an_object() -> None:
    """The code first: Apply reports SKIPPED for an object that already exists (Skip mode),
    for a table it does not create (no CREATE DDL: the reason is the result's detail, which
    the report prints after "Apply:") and for a Replace not confirmed."""
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.models import ColumnDef, SourceInventory, TableDef
    from dsql_migrator.ui.schema_conversion_apply import (
        ApplyMode,
        ApplyOutcome,
        ObjectApplyStatus,
        build_apply_objects,
        run_schema_apply,
    )

    class _Applier:
        def __init__(self, outcome) -> None:
            self.outcome = outcome

        def apply_object(self, object_name, ddls, on_conflict):
            return self.outcome

    key = ColumnDef(name="id", mysql_type="int", nullable=False)
    inventory = SourceInventory(tables=[
        TableDef(name="shop.ok", columns=[key], primary_key=["id"]),
        # A type the converter cannot parse: a placeholder with no CREATE DDL.
        TableDef(name="shop.bad", columns=[key, ColumnDef(name="x", mysql_type="int(((")],
                 primary_key=["id"]),
    ])
    units = {u.object_name: u for u in build_apply_objects(SchemaConverter().convert(inventory))}
    (exists,) = run_schema_apply([units["shop.ok"]], applier=_Applier(ApplyOutcome.SKIPPED),
                                 mode=ApplyMode.SKIP_IF_EXISTS, confirmed=False)
    created = _Applier(ApplyOutcome.CREATED)
    (not_created,) = run_schema_apply([units["shop.bad"]], applier=created,
                                      mode=ApplyMode.SKIP_IF_EXISTS, confirmed=False)
    (unconfirmed,) = run_schema_apply([units["shop.ok"]], applier=created,
                                      mode=ApplyMode.REPLACE, confirmed=False)
    for result in (exists, not_created, unconfirmed):
        assert result.status is ObjectApplyStatus.SKIPPED and result.detail, result
    assert "could not be auto-converted" in not_created.detail
    assert "not confirmed" in unconfirmed.detail


@pytest.mark.parametrize("lang", LANGS)
def test_the_manual_tells_both_causes_of_skipped(lang: str) -> None:
    text = _skipped_paragraph(lang)
    for phrase in _SKIPPED_CAUSES[lang]:
        assert _has(lang, text, phrase), (lang, phrase)


@pytest.mark.parametrize("lang", LANGS)
def test_the_manual_tells_an_edited_objects_apply_replaces_it(lang: str) -> None:
    """The code first: under Skip mode, an edited object's own Apply to target replaces it
    (an edit forces Replace) and the report's note before Apply says so."""
    from dsql_migrator.core import conversion_report as cr
    from dsql_migrator.ui.schema_conversion_apply import ApplyMode, _apply_should_replace

    assert _apply_should_replace(apply_mode=ApplyMode.SKIP_IF_EXISTS, edited=True)
    assert "Apply to target replaces it" in cr.SKIP_MODE_EXISTING_EDITED_NOTE
    text = _skipped_paragraph(lang)
    assert _has(lang, text, "**Skip if the object already exists**"), lang
    assert _has(lang, text, _EDITED_REPLACES[lang]), lang


@pytest.mark.parametrize("lang", LANGS)
def test_the_manual_tells_exclusions_on_other_tables_are_counted(lang: str) -> None:
    import dataclasses

    from dsql_migrator.core import conversion_report as cr

    # The report counts them (ColumnExclusions.outside_scope) rather than listing them.
    assert "outside_scope" in {f.name for f in dataclasses.fields(cr.ColumnExclusions)}
    assert _has(lang, _skipped_paragraph(lang), _OTHER_TABLES_COUNTED[lang]), lang
