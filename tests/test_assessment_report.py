# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""core/assessment_report.py, the assessment report's export forms, imports on its own (A8).

It was split out of core/assessor.py, which imports it back to re-export every name,
private ones too -- so it must not import the assessor at import time: that would be a
cycle, and importing the report module before the assessor would fail on a partly
initialised module. The HTML chart's kind label is the assessor's, imported inside the
function that draws it. The import check runs in a fresh interpreter, because this test
session has already imported the assessor.
"""

import ast
import pathlib
import subprocess
import sys

from dsql_migrator.core import assessment_report as report_mod
from dsql_migrator.core import assessor

_SRC = pathlib.Path(__file__).resolve().parents[1] / "src" / "dsql_migrator"
_PATH = _SRC / "core" / "assessment_report.py"
_TREE = ast.parse(_PATH.read_text(encoding="utf-8"))


def _defined(tree: ast.Module) -> "list[str]":
    names: list[str] = []
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            names.append(node.name)
        elif isinstance(node, ast.Assign):
            names.extend(target.id for target in node.targets if isinstance(target, ast.Name))
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            names.append(node.target.id)
    return names


_NAMES = _defined(_TREE)


def test_imports_without_loading_the_assessor() -> None:
    code = (
        "import sys, dsql_migrator.core.assessment_report; "
        "print('dsql_migrator.core.assessor' in sys.modules)"
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == "False", out.stdout


def test_it_imports_nothing_of_the_assessor_at_module_level() -> None:
    for node in _TREE.body:
        if isinstance(node, ast.ImportFrom):
            assert node.module != "dsql_migrator.core.assessor", node.lineno
            assert not (
                node.module == "dsql_migrator.core"
                and any(alias.name == "assessor" for alias in node.names)
            ), node.lineno


def test_the_assessor_re_exports_every_name() -> None:
    assert len(_NAMES) == 14
    for name in _NAMES:
        assert getattr(assessor, name) is getattr(report_mod, name), name


def test_the_rule_engine_stays_in_the_assessor() -> None:
    for name in ("CompatibilityAssessor", "default_rules", "kind_label", "KIND_LABELS"):
        assert hasattr(assessor, name), name
        assert not hasattr(report_mod, name), name


def _representative_html() -> str:
    """The assessment HTML for the regression corpus, with every optional section drawn: a
    metadata table, the chart, the filter bar and the target section."""
    from dsql_migrator.core.models import TargetInventory
    from tests.test_regression_corpus import _load_inventory

    report = assessor.CompatibilityAssessor().assess(_load_inventory())
    return report_mod.render_html_report(
        report,
        target=TargetInventory(),
        conflicts=["shop.orders"],
        blocked=[("shop.events", "an existing view selects from it")],
        target_endpoint="abc.dsql.us-east-1.on.aws",
        metadata=(("Source", "mysql://source"), ("Exported", "2026-11-30 09:12:03 UTC")),
    )


def test_the_html_report_is_unchanged_byte_for_byte() -> None:
    """The stylesheet moved into REPORT_BASE_CSS, which the conversion report shares; the
    assessment's own HTML stays exactly what v0.1.590 wrote (the snapshot was taken from
    it before the move). The one deliberate change since: v0.1.592 grades the fixture's
    trigger and routine Review needed (MANUAL) with their new texts, which moves their rows
    and the summary counts."""
    from tests.test_regression_corpus import _assert_matches_snapshot

    _assert_matches_snapshot("assessment_report.html", _representative_html())


def test_the_html_report_opens_its_style_with_the_shared_stylesheet() -> None:
    """Another report reuses the stylesheet by name, so it must be the one this report
    draws with, whole and in place: the type scale, tables, metadata table and filter bar a
    second report needs are all in it."""
    markup = _representative_html()
    assert f"<style>\n{report_mod.REPORT_BASE_CSS}</style>\n" in markup
    for rule in ("body{", "th,td{", "table.meta{", ".filters{", ".f-count{", ".chip i{"):
        assert rule in report_mod.REPORT_BASE_CSS, rule
    assert report_mod.REPORT_BASE_CSS.endswith("}\n")
