# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The cdc-stack invariants the sink's tombstone skip relies on (sink plugin v57).

From v57 the sink skips every Debezium tombstone: the op=d record before it carries the same
record key and is the delete (a re-keyed table already skipped its tombstones, G15). That loses
nothing only while

- both source connectors emit every op=d: ``skipped.operations`` is ``none``. A value naming
  ``d`` would drop the delete and leave only its tombstone, which the sink now skips, so the
  row would stay on Aurora DSQL;
- no data topic is compacted. Compaction keeps only the latest record of a key, so it could
  drop the op=d and keep the tombstone (and later drop that too). The template sets no
  ``cleanup.policy``, and the connectors create each data topic and the DLQ topic with the
  message size and the settings the template names, which are the two retention settings.

The invariant tests are guards: they pass before and after v57, and fail when a later change
breaks an invariant. The last test pins the template's comments to the v57 sink. Doubles only:
no AWS, no Kafka.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

_TEMPLATE = Path(__file__).resolve().parents[1] / "deploy" / "cdc-stack" / "cdc-stack.yaml"
_SOURCES = ("DebeziumSourceConnector", "PostgresSourceConnector")
_CONNECTORS = _TEMPLATE.parents[2] / "connectors"


@pytest.fixture(scope="module")
def template_text() -> str:
    return _TEMPLATE.read_text(encoding="utf-8")


def _connector_configs(text: str) -> dict:
    resources = yaml.safe_load(text)["Resources"]
    return {
        name: resource["Properties"]["ConnectorConfiguration"]
        for name, resource in resources.items()
        if resource.get("Type") == "AWS::KafkaConnect::Connector"
    }


def test_both_source_connectors_emit_every_delete(template_text: str) -> None:
    configs = _connector_configs(template_text)
    for name in _SOURCES:
        assert configs[name]["skipped.operations"] == "none", name


def test_the_template_compacts_no_topic(template_text: str) -> None:
    assert "cleanup.policy" not in template_text
    for name, config in _connector_configs(template_text).items():
        assert not [key for key in config if "cleanup" in key], name


def test_the_connectors_set_only_the_size_and_the_retention_of_a_topic(template_text: str) -> None:
    for module in ("source-converters", "dsql-sink"):
        text = (
            _CONNECTORS / module / "src/main/java/dev/dsqlmigrator/topics/TopicPrep.java"
        ).read_text(encoding="utf-8")
        assert text.count(".configs(") == 1, module
        assert text.count("settings.put(") == 2, module
        assert 'settings.put("max.message.bytes", maxBytes)' in text, module
        assert "withPrefix(config, SETTINGS_PREFIX).forEach(" in text, module
    for name, config in _connector_configs(template_text).items():
        prefix = "prepare.topics.config."
        assert {key[len(prefix):] for key in config if key.startswith(prefix)} == {
            "retention.ms", "retention.bytes",
        }, name


def test_the_template_comments_describe_the_v57_sink(template_text: str) -> None:
    # FAILS WITHOUT THE FIX: the table.include.list comment said Start CDC refuses a name with
    # a second '.', and the sink connector's comment that delete.enabled toggles tombstone
    # apply; from v57 a '.' inside a table name streams (its entry escaped) and every tombstone
    # is skipped.
    flat = " ".join(template_text.replace("#", " ").split())
    assert "or with a second '.' (topic_name_refusal)" not in flat
    assert "delete.enabled toggles DELETE/tombstone apply" not in flat
    assert (
        "A name whose table name holds a '.' has every '.' escaped (table_include_entry: "
        "shop\\.orders\\.v2 for table orders.v2 of database shop), so it matches only itself."
    ) in flat
    assert flat.count(
        "delete.enabled toggles applying a Debezium delete (op=d) as a DELETE; a tombstone is "
        "always skipped (the op=d before it is the delete)."
    ) == 1
