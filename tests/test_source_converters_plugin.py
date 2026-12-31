"""The value converters in the two bundled source plugins (connectors/source-converters)."""

from __future__ import annotations

import importlib.util
import io
import re
import zipfile
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[1]
_PLUGINS = {
    "debezium-mysql-plugin.zip": "debezium-connector-mysql",
    "debezium-postgres-plugin.zip": "debezium-connector-postgres",
}


def _script():
    path = _ROOT / "connectors/source-converters/add_to_plugins.py"
    spec = importlib.util.spec_from_file_location("add_to_plugins", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _jar(plugin: str) -> bytes:
    with zipfile.ZipFile(_ROOT / "connectors/plugins" / plugin) as bundle:
        return bundle.read(f"{_PLUGINS[plugin]}/dsql-source-converters.jar")


def test_both_source_plugins_hold_the_same_converters_as_their_last_entry() -> None:
    for plugin, folder in _PLUGINS.items():
        with zipfile.ZipFile(_ROOT / "connectors/plugins" / plugin) as bundle:
            last = bundle.infolist()[-1]
            # Beside Debezium's own jars: Kafka Connect loads one folder as one plugin.
            assert last.filename == f"{folder}/dsql-source-converters.jar"
            assert last.compress_type == zipfile.ZIP_STORED
            assert f"{folder}/debezium-api-2.7.4.Final.jar" in bundle.namelist()
    assert _jar("debezium-mysql-plugin.zip") == _jar("debezium-postgres-plugin.zip")


def test_the_bundled_converters_are_built_from_the_committed_sources() -> None:
    script = _script()
    with zipfile.ZipFile(io.BytesIO(_jar("debezium-mysql-plugin.zip"))) as jar:
        assert jar.read(script.SOURCES_HASH).decode().strip() == script.sources_sha256(), (
            "the source plugins hold converters of other sources: run "
            "`python3 connectors/source-converters/add_to_plugins.py` and raise PLUGIN_VERSION "
            "in core/s3_provision.py"
        )


@pytest.mark.parametrize(
    "name, setting",
    [("MySqlValueConverter", b"server.version"), ("PostgresValueConverter", b"text.columns")],
)
def test_each_converter_is_in_the_jar_with_its_setting(name: str, setting: bytes) -> None:
    with zipfile.ZipFile(io.BytesIO(_jar("debezium-mysql-plugin.zip"))) as jar:
        assert setting in jar.read(f"dev/dsqlmigrator/source/{name}.class")


def test_the_jar_holds_every_class_the_stack_template_names() -> None:
    template = (_ROOT / "deploy/cdc-stack/cdc-stack.yaml").read_text(encoding="utf-8")
    named = set(re.findall(r"\bdev\.dsqlmigrator\.source\.\w+", template))
    assert {name.rpartition(".")[2] for name in named} == {
        "MySqlSourceConnector", "MySqlValueConverter", "PostgresSourceConnector",
        "PostgresValueConverter", "ReselectTextColumns"}
    with zipfile.ZipFile(io.BytesIO(_jar("debezium-postgres-plugin.zip"))) as jar:
        assert {f"{name.replace('.', '/')}.class" for name in named} <= set(jar.namelist())


def test_the_jar_is_added_and_replaced_without_a_change_of_the_other_entries(
    tmp_path: Path,
) -> None:
    script = _script()
    plugin = tmp_path / "plugin.zip"
    with zipfile.ZipFile(plugin, "w", zipfile.ZIP_DEFLATED) as bundle:
        bundle.writestr("connector/debezium-api-1.jar", b"api" * 100)
        bundle.writestr("connector/LICENSE.txt", b"text" * 100)
        before = bundle.start_dir
    earlier = plugin.read_bytes()[:before]

    script.put(plugin, b"first, longer")
    script.put(plugin, b"second")
    replaced = plugin.read_bytes()
    assert replaced[:before] == earlier
    with zipfile.ZipFile(plugin) as bundle:
        assert bundle.namelist() == [
            "connector/debezium-api-1.jar", "connector/LICENSE.txt",
            "connector/dsql-source-converters.jar",
        ]
        assert bundle.testzip() is None
        assert bundle.read("connector/dsql-source-converters.jar") == b"second"
    script.put(plugin, b"second")
    assert plugin.read_bytes() == replaced
