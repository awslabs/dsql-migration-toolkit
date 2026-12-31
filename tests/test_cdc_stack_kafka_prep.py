# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""deploy/cdc-stack/cdc-stack.yaml: the connectors prepare Kafka themselves.

The property names are read from the connectors' Java sources, so the template cannot set one
that no connector reads under that name."""

from __future__ import annotations

import pathlib
import re

import pytest

yaml = pytest.importorskip("yaml")

_ROOT = pathlib.Path(__file__).resolve().parents[1]
_TEMPLATE = _ROOT / "deploy" / "cdc-stack" / "cdc-stack.yaml"
_JAVA = {
    "source": _ROOT / "connectors/source-converters/src/main/java",
    "sink": _ROOT / "connectors/dsql-sink/src/main/java",
}
_CONNECTORS = {
    "DebeziumSourceConnector": ("source", "dev.dsqlmigrator.source.MySqlSourceConnector"),
    "PostgresSourceConnector": ("source", "dev.dsqlmigrator.source.PostgresSourceConnector"),
    "DsqlSinkConnector": ("sink", "dev.dsqlmigrator.connect.DsqlSinkConnector"),
}
_NO_VALUE = {"Ref": "AWS::NoValue"}
_POSITION = {
    "start.position.file": ("HasStartPosition", "WatermarkBinlogFile"),
    "start.position.pos": ("HasStartPosition", "WatermarkBinlogPos"),
    "start.position.gtids": ("HasStartGtids", "WatermarkGtids"),
}


@pytest.fixture(scope="module")
def template() -> dict:
    return yaml.safe_load(_TEMPLATE.read_text(encoding="utf-8"))


def _config(template: dict, resource: str) -> dict:
    return template["Resources"][resource]["Properties"]["ConnectorConfiguration"]


def _prepare(config: dict) -> dict:
    return {k: v for k, v in config.items() if k.startswith("prepare.topics")}


def _java_constants(module: str, source: str) -> dict[str, str]:
    text = (_JAVA[module] / source).read_text(encoding="utf-8")
    return dict(re.findall(r'static final String (\w+) = "([^"]+)";', text))


@pytest.mark.parametrize("resource", sorted(_CONNECTORS))
def test_each_connector_runs_a_class_of_its_plugin(template, resource) -> None:
    module, name = _CONNECTORS[resource]
    assert _config(template, resource)["connector.class"] == name
    assert (_JAVA[module] / (name.replace(".", "/") + ".java")).is_file()


def test_the_three_connectors_prepare_the_same_topics(template) -> None:
    blocks = {name: _prepare(_config(template, name)) for name in _CONNECTORS}
    assert blocks["DebeziumSourceConnector"] == {
        "prepare.topics": {"Ref": "SinkTopics"},
        "prepare.topics.default.partitions": {"Fn::Sub": "${TopicDefaultPartitions}"},
        "prepare.topics.partitions": {
            "Fn::If": ["HasSinkTopicPartitions", {"Ref": "SinkTopicPartitions"}, _NO_VALUE]
        },
        "prepare.topics.max.message.bytes": {"Fn::Sub": "${MaxMessageBytes}"},
        "prepare.topics.config.retention.ms": "2592000000",
        "prepare.topics.config.retention.bytes": "-1",
        "prepare.topics.dlq": {"Ref": "DlqTopicName"},
        "prepare.topics.admin.bootstrap.servers": {"Ref": "MskBootstrapServers"},
        "prepare.topics.admin.security.protocol": "SASL_SSL",
        "prepare.topics.admin.sasl.mechanism": "AWS_MSK_IAM",
        "prepare.topics.admin.sasl.jaas.config": (
            "software.amazon.msk.auth.iam.IAMLoginModule required;"
        ),
        "prepare.topics.admin.sasl.client.callback.handler.class": (
            "software.amazon.msk.auth.iam.IAMClientCallbackHandler"
        ),
    }
    assert blocks["PostgresSourceConnector"] == blocks["DebeziumSourceConnector"]
    assert blocks["DsqlSinkConnector"] == blocks["DebeziumSourceConnector"]


def test_the_connectors_read_every_prepare_property(template) -> None:
    for module in ("source", "sink"):
        names = _java_constants(module, "dev/dsqlmigrator/topics/TopicPrep.java")
        prefixes = (names.pop("ADMIN_PREFIX"), names.pop("SETTINGS_PREFIX"))
        used = _prepare(_config(template, "DsqlSinkConnector"))
        assert {k for k in used if not k.startswith(prefixes)} == set(names.values()), module


def test_both_plugins_have_the_same_topic_creation() -> None:
    name = "src/main/java/dev/dsqlmigrator/topics/TopicPrep.java"
    root = pathlib.Path(__file__).resolve().parents[1] / "connectors"
    sink = (root / "dsql-sink" / name).read_bytes()
    assert (root / "source-converters" / name).read_bytes() == sink


def test_the_dead_letter_topic_is_the_one_the_sink_writes_to(template) -> None:
    config = _config(template, "DsqlSinkConnector")
    assert config["prepare.topics.dlq"] == config["errors.deadletterqueue.topic.name"]


def test_the_topics_are_the_ones_the_sink_reads(template) -> None:
    config = _config(template, "DsqlSinkConnector")
    assert config["prepare.topics"] == config["topics"]


def test_only_the_mysql_source_gets_a_start_position_and_only_a_set_one(template) -> None:
    config = _config(template, "DebeziumSourceConnector")
    for key, (condition, parameter) in _POSITION.items():
        assert config[key] == {"Fn::If": [condition, {"Ref": parameter}, _NO_VALUE]}, key
        assert template["Parameters"][parameter]["Default"] == ""
    names = _java_constants("source", "dev/dsqlmigrator/source/MySqlStartPosition.java")
    assert set(names.values()) == set(_POSITION)
    for name in ("PostgresSourceConnector", "DsqlSinkConnector"):
        assert not [k for k in _config(template, name) if k.startswith("start.position")], name


def test_the_start_position_conditions(template) -> None:
    conditions = template["Conditions"]
    assert conditions["HasStartPosition"] == {
        "Fn::Not": [{"Fn::Equals": [{"Ref": "WatermarkBinlogFile"}, ""]}]
    }
    assert conditions["HasStartGtids"] == {
        "Fn::And": [
            {"Condition": "HasStartPosition"},
            {"Fn::Not": [{"Fn::Equals": [{"Ref": "WatermarkGtids"}, ""]}]},
        ]
    }


def test_the_source_offsets_survive_a_stop(template) -> None:
    """Stop deletes the connector, and Start continues from the offsets topic by its name."""
    worker = template["Resources"]["WorkerConfiguration"]["Properties"]["PropertiesFileContent"]
    assert "offset.storage.topic=${AWS::StackName}-debezium-source-offsets" in (
        worker["Fn::Base64"]["Fn::Sub"].splitlines()
    )


def test_the_connector_role_may_create_and_read_the_topics(template) -> None:
    policies = template["Resources"]["ConnectorExecutionRole"]["Properties"]["Policies"]
    by_sid = {
        statement["Sid"]: statement
        for policy in policies
        for statement in policy["PolicyDocument"]["Statement"]
    }
    assert "kafka-cluster:Connect" in str(by_sid)
    topics = by_sid["MskTopics"]
    assert {
        "kafka-cluster:CreateTopic",
        "kafka-cluster:DescribeTopic",
        "kafka-cluster:DescribeTopicDynamicConfiguration",
        "kafka-cluster:AlterTopicDynamicConfiguration",
    } <= set(topics["Action"])
    # Every topic of the stack's cluster: one per table, the dead letters and the offsets.
    assert topics["Resource"]["Fn::Sub"].endswith(":topic/${AWS::StackName}-msk/*")


def test_nothing_else_prepares_kafka(template) -> None:
    kinds = {resource["Type"] for resource in template["Resources"].values()}
    assert not [k for k in kinds if "Lambda" in k or "Custom" in k and k != "AWS::KafkaConnect::CustomPlugin"]
    text = _TEMPLATE.read_text(encoding="utf-8")
    for word in ("seeder", "SeedMode", "HostSubnetCidr", "lambda", "CdcStartPrepResource"):
        assert word.lower() not in text.lower(), word
    connectors = [
        name for name, resource in template["Resources"].items()
        if resource["Type"] == "AWS::KafkaConnect::Connector"
    ]
    assert sorted(connectors) == sorted(_CONNECTORS)


def test_the_connectors_wait_for_the_network_path_to_kafka(template) -> None:
    for name in _CONNECTORS:
        assert set(template["Resources"][name]["DependsOn"]) == {
            "MskCluster", "ConnectorSelfIngress",
        }, name


def test_msk_admits_only_the_connectors_security_group(template) -> None:
    rules = []
    for name, resource in template["Resources"].items():
        properties = resource.get("Properties") or {}
        if resource["Type"] == "AWS::EC2::SecurityGroupIngress":
            rules.append((name, properties))
        elif resource["Type"] == "AWS::EC2::SecurityGroup":
            rules += [(name, rule) for rule in properties.get("SecurityGroupIngress") or []]
    assert [name for name, _ in rules] == ["ConnectorSelfIngress"]
    rule = rules[0][1]
    group = {"Fn::GetAtt": ["ConnectorSecurityGroup", "GroupId"]}
    assert (rule["FromPort"], rule["ToPort"]) == (9098, 9098)
    assert rule["GroupId"] == rule["SourceSecurityGroupId"] == group
    assert "CidrIp" not in rule


def test_the_sink_reads_target_key_columns(template) -> None:
    # G15: the re-keyed tables the sink writes by their composite key, from records keyed on
    # the source primary key. Omitted (AWS::NoValue) when SinkKeyColumns is empty.
    param = template["Parameters"]["SinkKeyColumns"]
    assert param["Type"] == "String" and param["Default"] == ""
    assert template["Conditions"]["HasSinkKeyColumns"] == {
        "Fn::Not": [{"Fn::Equals": [{"Ref": "SinkKeyColumns"}, ""]}]
    }
    assert _config(template, "DsqlSinkConnector")["target.key.columns"] == {
        "Fn::If": ["HasSinkKeyColumns", {"Ref": "SinkKeyColumns"}, _NO_VALUE]
    }
    names = _java_constants("sink", "dev/dsqlmigrator/connect/DsqlSinkConnectorConfig.java")
    assert names["TARGET_KEY_COLUMNS"] == "target.key.columns"
    # Neither SOURCE connector is touched: Debezium keys a routed table on its source key
    # because the table is left out of MessageKeyColumns, not by a new source property.
    for name in ("DebeziumSourceConnector", "PostgresSourceConnector"):
        assert "SinkKeyColumns" not in repr(template["Resources"][name]), name
        assert "target.key.columns" not in repr(template["Resources"][name]), name


def test_no_yaml_anchors_or_aliases_in_cfn_templates() -> None:
    # CloudFormation REJECTS templates that use YAML anchors/aliases ("Template error: YAML
    # aliases are not allowed in CloudFormation templates"), even though PyYAML resolves them
    # fine -- so a structural (parsed) test cannot catch it.
    anchor_def = re.compile(r":\s+&[A-Za-z0-9_]+\s*$")
    alias_use = re.compile(r":\s+\*[A-Za-z0-9_]+\s*$")
    for name in ("cdc-stack/cdc-stack.yaml", "cloudformation.yaml", "cloudformation-ec2.yaml"):
        lines = (_ROOT / "deploy" / name).read_text(encoding="utf-8").splitlines()
        for i, line in enumerate(lines, 1):
            code = line.split("#", 1)[0]  # strip trailing comment
            assert not anchor_def.search(code), f"{name}:{i} YAML anchor: {line}"
            assert not alias_use.search(code), f"{name}:{i} YAML alias: {line}"
