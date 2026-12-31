"""The PostgreSQL driver in the bundled source plugin (plugin v64).

The driver is named in connectors/source-converters/pom.xml and shipped in
connectors/plugins/debezium-postgres-plugin.zip, and Debezium 2.7.4 needs changes for it: without
them CDC can lose a committed row, or not start
(connectors/source-converters/patch_postgres_plugin.py). The same script repairs faults of Debezium
that stop CDC for every table.
"""

from __future__ import annotations

import hashlib
import importlib.util
import io
import re
import zipfile
from pathlib import Path

import pytest

from dsql_migrator.core import cdc, s3_provision
from dsql_migrator.core.models import SourceType
from tests.test_sink_plugin_v60 import _advisories

_ROOT = Path(__file__).resolve().parents[1]
_FOLDER = "debezium-connector-postgres"
# Debezium's jar as patch_postgres_plugin.py makes it. This jar ran in Kafka Connect.
_DEBEZIUM_SHA256 = "88ae2359c23c8ee2e3c75101bf70bae212055bfc94276b60d97333efaea91831"


@pytest.fixture(scope="module")
def script():
    folder = _ROOT / "connectors/source-converters"
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(folder))
        spec = importlib.util.spec_from_file_location(
            "patch_postgres_plugin", folder / "patch_postgres_plugin.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def plugin() -> "dict[str, bytes]":
    path = _ROOT / "connectors/plugins/debezium-postgres-plugin.zip"
    with zipfile.ZipFile(path) as bundle:
        assert bundle.testzip() is None
        return {name: bundle.read(name) for name in bundle.namelist()}


def test_the_plugin_holds_the_driver_that_the_pom_names(script, plugin) -> None:
    """A new version in the pom alone would close an alert about the driver and ship the old one."""
    drivers = [name for name in plugin if re.search(r"/postgresql-[^/]+\.jar$", name)]
    assert drivers == [f"{_FOLDER}/{script.driver()}"], (
        "run connectors/source-converters/patch_postgres_plugin.py and raise PLUGIN_VERSION")
    assert hashlib.sha256(plugin[drivers[0]]).hexdigest() == script.SHA256[script.driver()]


def test_debezium_is_changed_for_that_driver(script, plugin) -> None:
    """One change left out loses rows, or stops every start with snapshot.mode=initial, and no other
    test shows it."""
    data = plugin[f"{_FOLDER}/{script.DEBEZIUM}.jar"]
    assert hashlib.sha256(data).hexdigest() == _DEBEZIUM_SHA256, (
        "run this plugin in Kafka Connect (connectors/source-converters/README.md), then pin it")
    jar = zipfile.ZipFile(io.BytesIO(data))
    # The jar says what was changed (Apache License 2.0, section 4 b).
    notice = jar.read(script.NOTICE).decode()
    assert notice == script.NOTICE_TEXT
    assert {name: len(changes) for name, changes in script.CHANGES.items()} == {
        "connection/PostgresReplicationConnection": 1, "connection/PostgresConnection": 3,
        "connection/DateTimeFormat": 1, "PostgresValueConverter": 2, "TypeRegistry": 1}
    for name in script.CHANGES:
        assert f"- {script.PACKAGE}/{name}:".replace("/", ".") in notice, name


def test_only_the_replaced_entries_of_a_zip_change(script) -> None:
    old = io.BytesIO()
    with zipfile.ZipFile(old, "w", zipfile.ZIP_DEFLATED) as bundle:
        for name in ("a.jar", "driver-1.jar", "b.txt", "last.jar"):
            bundle.writestr(name, name.encode() * 50)
    new = script.rewrite(
        old.getvalue(), {"driver-1.jar": ("driver-2.jar", b"new"), "more": ("more", b"added")})
    with zipfile.ZipFile(old) as before, zipfile.ZipFile(io.BytesIO(new)) as after:
        assert after.testzip() is None
        assert after.namelist() == ["a.jar", "driver-2.jar", "b.txt", "last.jar", "more"]
        assert (after.read("driver-2.jar"), after.read("more")) == (b"new", b"added")
        for name in ("a.jar", "b.txt", "last.jar"):
            assert after.read(name) == before.read(name)
            assert after.getinfo(name).compress_size == before.getinfo(name).compress_size
            assert after.getinfo(name).date_time == before.getinfo(name).date_time


def test_the_notices_name_the_driver(script) -> None:
    version = script.driver().removeprefix("postgresql-").removesuffix(".jar")
    notices = (_ROOT / "THIRD-PARTY-NOTICES.md").read_text(encoding="utf-8")
    section = notices.split("(`debezium-postgres-plugin.zip`)", 1)[1].split("\n### ", 1)[0]
    assert f"| PostgreSQL JDBC Driver (pgjdbc) | {version} |" in section
    assert script.NOTICE in section
    notice = (_ROOT / "NOTICE").read_text(encoding="utf-8")
    assert f"PostgreSQL JDBC Driver (pgjdbc), version {version}\n" in notice


# ---------------------------------------------------------------------------
# What a stack on an older plugin is told
# ---------------------------------------------------------------------------


def test_the_v64_history_note() -> None:
    source = Path(s3_provision.__file__).read_text("utf-8")
    note = source.split("\n# v64 (", 1)[1].split("\n# v65 (", 1)[0]
    note = " ".join(line.lstrip("# ") for line in note.splitlines())
    for fact in ("42.6.1 -> 42.7.15", "could lose a committed row", "The MySQL ZIP, the sink ZIP",
                 "INCLUDE columns of a primary key", "bytea_output=escape",
                 "(t_1 and t11)", "offset has seconds", "a domain over an enum", "a NULL in an array of an enum",
                 "needs Delete + Deploy CDC infrastructure"):
        assert fact in note, fact
    assert cdc.INCLUDE_KEY_MIN_PLUGIN_VERSION == "v64"
    assert ("v64", "") in cdc.SINK_PLUGIN_BUMPS and "v64" in cdc.POSTGRES_WRITE_BUMPS


def test_a_v63_postgresql_stack_is_told_which_tables_need_v64(monkeypatch) -> None:
    """42.6.1 put the INCLUDE columns of a primary key into the record key: v63 writes no change
    of such a table."""
    (hit,) = _advisories(monkeypatch, "v63", SourceType.POSTGRES)
    assert hit["tone"] == "warning"
    assert (
        f"registers {s3_provision.PLUGIN_VERSION}. It matters if a table has a primary key "
        "with INCLUDE columns (every change); a bytea column, when bytea_output is escape on the source: v63 sets such a "
        "change aside, writes another value or does not find the row. It writes every other "
        "change the same way. v63 also stops CDC for every table when the source has a domain "
        "over an enum type, a time with time zone value whose offset has seconds, or two tables "
        "with names such as t_1 and t11. And v63 writes NULL for an array of an enum that holds "
        "a NULL, or stops when the column is NOT NULL."
    ) in hit["body"]


def test_a_v63_mysql_stack_misses_nothing_and_is_told_nothing(monkeypatch) -> None:
    assert cdc.dead_letter_changes_since("v63", s3_provision.PLUGIN_VERSION) == ()
    assert cdc.plugin_writes_as_bundled("v63")
    assert not cdc.plugin_writes_as_bundled("v63", postgres=True)
    assert _advisories(monkeypatch, "v63", SourceType.MYSQL) == []


@pytest.mark.parametrize("source_type", [SourceType.MYSQL, SourceType.POSTGRES])
def test_an_older_stack_is_still_warned(monkeypatch, source_type) -> None:
    for deployed in ("v57", "v62"):
        (hit,) = _advisories(monkeypatch, deployed, source_type)
        assert hit["tone"] == "warning", deployed
        assert ("INCLUDE" in hit["body"]) is (
            source_type is SourceType.POSTGRES and deployed == "v62"), deployed
    assert _advisories(monkeypatch, "v64", source_type) == []
