"""Sink plugin v60 (v0.1.602): its history note, and what an older stack is told.

v60 changes what the sink writes from PostgreSQL only (an inet value held as text gets its
netmask); for MySQL it changes only the text of a dead letter. A redeploy also restarts the
stream from its start point, so while v60 was the bundled plugin a MySQL stack on v58 or v59
was not warned into one. v61 changed what the sink writes from both
(tests/test_sink_plugin_v61.py), so the notices of a tool that bundles v60 are checked with the
bundled version set back (``_bundled_v60``).
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from dsql_migrator.core import cdc, s3_provision
from dsql_migrator.core.models import SourceType

_HEADER = "This CDC infrastructure runs older CDC plugins"


def _advisories(monkeypatch, deployed, source_type) -> list:
    from dsql_migrator.ui.data_migration import DataMigrationState, _cdc_ui
    from tests.test_ui_data_migration import _RecordingUi

    state = DataMigrationState()
    state.set_cdc_stack_phase("infra", status="CREATE_COMPLETE")
    state.set_cdc_deployed_plugin_version(deployed)
    notices: list = []
    monkeypatch.setattr(_cdc_ui, "render_notice", lambda _ui, **kw: notices.append(kw))
    _cdc_ui._render_cdc_plugin_advisory(
        _RecordingUi(), state,
        SimpleNamespace(source_config=SimpleNamespace(source_type=source_type)),
    )
    return notices


@pytest.fixture
def _bundled_v60(monkeypatch):
    """This tool as it bundled v60: the constants its older-plugin notice is told from."""
    monkeypatch.setattr(s3_provision, "PLUGIN_VERSION", "v60")
    monkeypatch.setattr(cdc, "SINK_PLUGIN_BUMPS", cdc.SINK_PLUGIN_BUMPS[:3])
    monkeypatch.setattr(cdc, "POSTGRES_WRITE_BUMPS", cdc.POSTGRES_WRITE_BUMPS - {"v64"})
    monkeypatch.setattr(cdc, "BUNDLED_WRITES_MIN_PLUGIN_VERSION", "v58")


def test_the_v60_history_note() -> None:
    source = Path(s3_provision.__file__).read_text("utf-8")
    note = source.split("\n# v60 (", 1)[1].split("\n# v61 (", 1)[0]
    note = " ".join(line.lstrip("# ") for line in note.splitlines())
    for fact in ("datatype.propagate.source.type", "1.2.3.4/32", "of either kind",
                 "over 63 bytes", "Start CDC still refuses such a table",
                 "needs Delete + Deploy CDC infrastructure", "restarts the stream",
                 "POSTGRES_WRITE_BUMPS"):
        assert fact in note, fact


@pytest.mark.parametrize("deployed", ["v58", "v59"])
def test_a_mysql_stack_keeps_the_info_notice(monkeypatch, _bundled_v60, deployed) -> None:
    (hit,) = _advisories(monkeypatch, deployed, SourceType.MYSQL)
    assert (hit["tone"], hit["header"]) == ("info", _HEADER)
    assert "No action is needed" in hit["body"]
    assert "names the columns of both" in hit["body"] and "inet" not in hit["body"]


@pytest.mark.parametrize("deployed", ["v58", "v59"])
def test_a_postgresql_stack_is_warned_and_told_about_inet(monkeypatch, _bundled_v60, deployed) -> None:
    (hit,) = _advisories(monkeypatch, deployed, SourceType.POSTGRES)
    assert (hit["tone"], hit["header"]) == ("warning", _HEADER)
    body = hit["body"]
    assert "No action is needed" not in body and "registers v60" in body
    assert "an inet column stored as text" in body
    assert "1.2.3.4/32" in body and "every other change the same way" in body


def test_an_older_postgresql_stack_is_not_told_only_these_matter(monkeypatch, _bundled_v60) -> None:
    (hit,) = _advisories(monkeypatch, "v57", SourceType.POSTGRES)
    assert hit["tone"] == "warning"
    assert "It matters if" not in hit["body"]
    assert _advisories(monkeypatch, "v60", SourceType.POSTGRES) == []


def test_which_plugins_write_as_the_bundled_one_does(_bundled_v60) -> None:
    assert cdc.POSTGRES_WRITE_BUMPS == {"v60"}
    # A write change of one source only still has the words the other source's stack is told.
    assert all(dict(cdc.SINK_PLUGIN_BUMPS)[v] for v in cdc.POSTGRES_WRITE_BUMPS)
    for deployed, mysql, postgres in (("v57", False, False), ("v58", True, False),
                                      ("v59", True, False), ("v60", True, True),
                                      (None, False, False)):
        assert cdc.plugin_writes_as_bundled(deployed) is mysql, deployed
        assert cdc.plugin_writes_as_bundled(deployed, postgres=True) is postgres, deployed
    assert cdc.dead_letter_changes_since("v59", "v60")
    assert cdc.plugin_writes_inet_netmask(s3_provision.PLUGIN_VERSION)
