# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Sink plugin v62: CDC writes a value the way Full Load does, and a driver failure costs one row.

The Java tests cover what the sink writes. Here: the bump, its history note, and what a stack on an
older plugin is told.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from dsql_migrator.core import cdc, s3_provision
from dsql_migrator.core.models import SourceType
from tests.test_sink_plugin_v60 import _advisories


# ---------------------------------------------------------------------------
# 1. The bump, and what a stack on an older plugin is told
# ---------------------------------------------------------------------------


def test_the_bundled_sink_plugin_is_v62_with_its_history_note() -> None:
    assert s3_provision.PLUGIN_VERSION == "v62"
    source = Path(s3_provision.__file__).read_text("utf-8")
    note = source.split("\n# v62 (", 1)[1].split('PLUGIN_VERSION = "v62"', 1)[0]
    note = " ".join(line.lstrip("# ") for line in note.splitlines())
    for fact in ("Connection.isValid", "not valid bytea input", "an ENUM or SET label",
                 "MySQL's own text", "shortest decimal", "hstore's own text", "has no padding",
                 "datatype.propagate.source.type", "the number its bits mean",
                 "A v61 sink ignores the source types", "altered_columns_of",
                 "needs Delete + Deploy CDC infrastructure", "restarts the stream"):
        assert fact in note, fact


def test_an_older_plugin_does_not_write_as_v62_does() -> None:
    assert cdc.SINK_PLUGIN_BUMPS[-1] == ("v62", None)
    assert cdc.BUNDLED_WRITES_MIN_PLUGIN_VERSION == "v62"
    for deployed in ("v58", "v61", None, "", "latest"):
        assert not cdc.plugin_writes_full_load_forms(deployed), deployed
        assert not cdc.plugin_writes_as_bundled(deployed), deployed
    assert cdc.plugin_writes_full_load_forms("v62") and cdc.plugin_writes_as_bundled("v62")
    assert cdc.plugin_writes_full_load_forms(s3_provision.PLUGIN_VERSION)
    assert cdc.dead_letter_changes_since("v61", "v62") == ()


_BYTEA_STOP = "one value that is not valid there stops CDC for every table"


@pytest.mark.parametrize("deployed, bytea", [("v60", False), ("v61", True)])
def test_a_mysql_stack_is_told_when_the_redeploy_matters(monkeypatch, deployed, bytea) -> None:
    (hit,) = _advisories(monkeypatch, deployed, SourceType.MYSQL)
    assert hit["tone"] == "warning"
    body = hit["body"]
    assert "registers v62" in body
    for case in ("an ENUM or SET label with a comma, a backslash or a line break",
                 "a JSON number with a fraction", "a FLOAT, DOUBLE or BIT(1) column changed"):
        assert case in body, case
    # An older sink than v61 sent the text of such a column as varchar, which Aurora DSQL refused.
    assert (_BYTEA_STOP in body) is bytea
    for other_engine in ("inet", "hstore", "char(n)", "array"):
        assert other_engine not in body


def test_a_postgresql_stack_is_told_its_own_cases(monkeypatch) -> None:
    (hit,) = _advisories(monkeypatch, "v61", SourceType.POSTGRES)
    assert hit["tone"] == "warning"
    for case in ("a bit(1) column, or an hstore or char(n) column stored as text",
                 "a real, double precision, bit or boolean column changed to a number type",
                 "an array inside an array", _BYTEA_STOP):
        assert case in hit["body"], case
    for other in ("ENUM", "JSON number", "whose type you changed in Schema Conversion"):
        assert other not in hit["body"]
    assert _advisories(monkeypatch, "v62", SourceType.POSTGRES) == []
    assert _advisories(monkeypatch, "v62", SourceType.MYSQL) == []


def test_the_stack_sends_the_source_types_the_sink_reads() -> None:
    root = Path(__file__).resolve().parents[1]
    template = (root / "deploy/cdc-stack/cdc-stack.yaml").read_text("utf-8")
    (line,) = [text for text in template.splitlines() if "datatype.propagate.source.type:" in text]
    for name in ("inet", "hstore", "bit", "bpchar"):
        assert name in line, name
    readme = (root / "connectors/dsql-sink/README.md").read_text("utf-8")
    assert "also of `hstore`, `bit` and `char(n)` columns" in " ".join(readme.split())
