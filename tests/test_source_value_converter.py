# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Plugin v63: the source connectors can send a value in the source database's own text, and the
sink writes it as Full Load does. Here: the bump, its history note, and what a stack on an older
plugin is told. Doubles only: no AWS, no source, no Aurora DSQL.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from dsql_migrator.core import s3_provision
from dsql_migrator.core.cdc import (
    SINK_PLUGIN_BUMPS,
    plugin_value_tier,
    plugin_writes_as_bundled,
    plugin_writes_source_text,
)
from dsql_migrator.core.models import SourceType
from tests.test_sink_plugin_v60 import _advisories


def test_the_v63_history_note() -> None:
    source = Path(s3_provision.__file__).read_text("utf-8")
    note = source.split("\n# v63 (", 1)[1].split("\nPLUGIN_VERSION", 1)[0]
    note = " ".join(line.lstrip("# ") for line in note.splitlines())
    for fact in ("SourceValueConverter", "needs Delete + Deploy CDC infrastructure"):
        assert fact in note, fact
    assert s3_provision.PLUGIN_VERSION == "v63" and SINK_PLUGIN_BUMPS[-1] == ("v63", None)


@pytest.mark.parametrize("deployed, tier", [
    ("v63", "v63"), ("v64", "v63"), ("v100", "v63"), ("v62", "v62"), ("v61", ""), ("v7", ""),
    (None, ""), ("", ""), ("latest", ""), ("63", ""),
])
def test_the_tier_of_a_plugin_version(deployed, tier) -> None:
    assert plugin_value_tier(deployed) == tier
    assert plugin_writes_source_text(deployed) is (tier == "v63")
    assert plugin_writes_as_bundled(deployed) is (tier == "v63")


@pytest.mark.parametrize("source_type, cases", [
    (SourceType.MYSQL, ("a JSON column that SQL built",)),
    (SourceType.POSTGRES, ("a bit varying column stored as text",
                           "a numeric column without a precision stored as text",
                           "a column of a domain over bit(1), char(n) or inet stored as text")),
])
def test_a_v62_stack_is_told_what_a_redeploy_changes(monkeypatch, source_type, cases) -> None:
    (hit,) = _advisories(monkeypatch, "v62", source_type)
    assert hit["tone"] == "warning"
    assert hit["header"] == "This CDC infrastructure runs older CDC plugins"
    body = hit["body"]
    assert "deployed with CDC plugins v62" in body and "registers v63" in body
    for case in (*cases, "a key column changed to a type that keeps less of its value"):
        assert case in body, case
    # What v62 already writes as Full Load does.
    for older in ("ENUM", "hstore", "ASCII", "held as jsonb", "FLOAT"):
        assert older not in body, older
    assert _advisories(monkeypatch, "v63", source_type) == []
