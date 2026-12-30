# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for best-effort source RDS/Aurora metadata (overview diagram).

Covers endpoint parsing (identifier, cluster detection, region) and the
``DescribeDBInstances`` lookup for instance and Aurora cluster endpoints,
including the best-effort fallbacks (non-RDS host, not found, API error), and
whether an endpoint is one of the account's.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError
from botocore.stub import Stubber

from _fake_rds import FakeRds

from dsql_migrator.core.aws_session import build_session
from dsql_migrator.core.rds_metadata import (
    SourceInstanceInfo,
    account_has_endpoint,
    describe_source_instance,
    fetch_source_security_group_id,
    is_cluster_endpoint,
    parse_db_identifier,
    parse_rds_region,
)

_INSTANCE = "myinstance.abc123.us-east-1.rds.amazonaws.com"
_CLUSTER = "mycluster.cluster-abc123.us-east-1.rds.amazonaws.com"


def test_parse_db_identifier() -> None:
    assert parse_db_identifier(_INSTANCE) == "myinstance"
    assert parse_db_identifier(_CLUSTER) == "mycluster"
    assert parse_db_identifier("localhost") is None
    assert parse_db_identifier("") is None


def test_is_cluster_endpoint() -> None:
    assert is_cluster_endpoint(_CLUSTER) is True
    assert is_cluster_endpoint(_INSTANCE) is False
    assert is_cluster_endpoint("host.cluster-ro-x.eu-west-1.rds.amazonaws.com") is True


def test_parse_rds_region() -> None:
    assert parse_rds_region(_INSTANCE) == "us-east-1"
    assert parse_rds_region(_CLUSTER) == "us-east-1"
    assert parse_rds_region("db.internal.example.com") is None
    assert parse_rds_region("rds.amazonaws.com") is None
    # The two forms of the China Regions.
    assert parse_rds_region("shop.abc123.rds.cn-north-1.amazonaws.com.cn") == "cn-north-1"
    assert parse_rds_region("shop.abc123.cn-northwest-1.rds.amazonaws.com.cn") == (
        "cn-northwest-1"
    )
    # DNS names have no case, and a database can be called "rds".
    assert parse_rds_region(_INSTANCE.upper()) == "us-east-1"
    assert parse_rds_region("rds.abc123.us-east-1.rds.amazonaws.com") == "us-east-1"


_WRITER = "shop.cluster-abc123.us-east-1.rds.amazonaws.com"
_READER = "shop.cluster-ro-abc123.us-east-1.rds.amazonaws.com"
_CUSTOM = "reports.cluster-custom-abc123.us-east-1.rds.amazonaws.com"
_FIRST = ("first.cluster-abc123.us-east-1.rds.amazonaws.com", None)


def _has(endpoint: str, **account) -> bool:  # noqa: ANN003
    rds = FakeRds(**{"instances": [_INSTANCE], "clusters": [_FIRST, (_WRITER, _READER, _CUSTOM)],
                     **account})
    return account_has_endpoint(
        rds.session().client("rds", region_name="us-east-1"), endpoint)


@pytest.mark.parametrize("endpoint", [
    _INSTANCE, _WRITER, _READER, _CUSTOM, f"{_WRITER}.", _INSTANCE.upper(), _CUSTOM.upper(),
])
def test_an_endpoint_of_the_account_is_found(endpoint) -> None:
    assert _has(endpoint)


@pytest.mark.parametrize("endpoint", [
    # The same identifiers in another account, or another Region.
    "myinstance.xyz789.us-east-1.rds.amazonaws.com",
    "shop.cluster-xyz789.us-east-1.rds.amazonaws.com",
    "shop.cluster-ro-xyz789.us-east-1.rds.amazonaws.com",
    "reports.cluster-custom-xyz789.us-east-1.rds.amazonaws.com",
    "myinstance.abc123.eu-west-1.rds.amazonaws.com",
    # No such identifier.
    "other.abc123.us-east-1.rds.amazonaws.com",
    "other.cluster-abc123.us-east-1.rds.amazonaws.com",
    # Neither an instance nor a cluster, also with the name of one.
    "myinstance.proxy-abc123.us-east-1.rds.amazonaws.com",
    "myinstance.endpoint.proxy-abc123.us-east-1.rds.amazonaws.com",
    "shop.global-abc123.global.rds.amazonaws.com",
    "shop.shardgrp-abc123.us-east-1.rds.amazonaws.com",
])
def test_any_other_endpoint_is_not_found(endpoint) -> None:
    assert not _has(endpoint)


@pytest.mark.parametrize("engine, found", [
    ("mysql", True), ("mariadb", True), ("postgres", True), ("aurora-postgresql", True),
    ("custom-oracle-ee", False), ("custom-sqlserver-ee", False), ("custom-mysql", False),
    ("oracle-ee", False), (None, False),
])
def test_only_an_engine_that_can_be_a_source_counts(engine, found) -> None:
    assert _has(_INSTANCE, instances=[(_INSTANCE, engine)]) is found


@pytest.mark.parametrize("operation, code, endpoint", [
    ("describe_db_instances", "DBInstanceNotFound", _INSTANCE),
    ("describe_db_clusters", "DBClusterNotFoundFault", _WRITER),
])
def test_only_not_found_is_an_answer(operation, code, endpoint) -> None:
    # A real client on botocore's stub, which checks the arguments against the API.
    rds = build_session(None).client("rds", region_name="us-east-1")
    with Stubber(rds) as stub:
        stub.add_client_error(operation, code)
        assert account_has_endpoint(rds, endpoint) is False
        stub.add_client_error(operation, "AccessDenied")
        with pytest.raises(ClientError, match="AccessDenied"):
            account_has_endpoint(rds, endpoint)


def test_a_custom_endpoint_is_looked_for_on_every_page() -> None:
    rds = build_session(None).client("rds", region_name="us-east-1")
    with Stubber(rds) as stub:
        stub.add_response(
            "describe_db_clusters", {"DBClusters": [{"Engine": "aurora-mysql"}], "Marker": "m"}, {})
        stub.add_response(
            "describe_db_clusters",
            {"DBClusters": [{"Engine": "aurora-mysql", "CustomEndpoints": [_CUSTOM]}]},
            {"Marker": "m"},
        )
        assert account_has_endpoint(rds, _CUSTOM)
        stub.assert_no_pending_responses()


def test_an_instance_without_an_endpoint_yet_is_not_found() -> None:
    rds = build_session(None).client("rds", region_name="us-east-1")
    with Stubber(rds) as stub:
        stub.add_response(
            "describe_db_instances", {"DBInstances": [{"Engine": "mysql"}]},
            {"DBInstanceIdentifier": "myinstance"},
        )
        assert not account_has_endpoint(rds, _INSTANCE)


class _FakeRds:
    def __init__(
        self, *, by_id=None, by_cluster=None, cluster_members=None, raises=False
    ) -> None:  # noqa: ANN001
        self._by_id = by_id or {}
        self._by_cluster = by_cluster or {}
        self._cluster_members = cluster_members or {}
        self._raises = raises
        self.calls: list[dict] = []

    def describe_db_instances(self, **kwargs):  # noqa: ANN003, ANN201
        self.calls.append(kwargs)
        if self._raises:
            raise RuntimeError("AccessDenied: rds:DescribeDBInstances")
        if "DBInstanceIdentifier" in kwargs:
            instances = self._by_id.get(kwargs["DBInstanceIdentifier"], [])
        else:  # cluster filter
            cluster = kwargs["Filters"][0]["Values"][0]
            instances = self._by_cluster.get(cluster, [])
        return {"DBInstances": instances}

    def describe_db_clusters(self, **kwargs):  # noqa: ANN003, ANN201
        self.calls.append(kwargs)
        members = self._cluster_members.get(kwargs.get("DBClusterIdentifier"), [])
        return {"DBClusters": [{"DBClusterMembers": members}]}


def test_describe_source_instance_prefers_cluster_writer() -> None:
    # An Aurora cluster reports all members with no writer flag on
    # DescribeDBInstances; the writer is resolved via DescribeDBClusters so an
    # asymmetric writer/reader topology reports the WRITER's class, not a reader's.
    rds = _FakeRds(
        by_cluster={
            "mycluster": [
                {"DBInstanceIdentifier": "reader-1", "DBInstanceClass": "db.r6g.large"},
                {"DBInstanceIdentifier": "writer-1", "DBInstanceClass": "db.r6g.4xlarge"},
            ]
        },
        cluster_members={
            "mycluster": [
                {"DBInstanceIdentifier": "reader-1", "IsClusterWriter": False},
                {"DBInstanceIdentifier": "writer-1", "IsClusterWriter": True},
            ]
        },
    )
    info = describe_source_instance(rds, _CLUSTER)
    assert info is not None
    assert info.instance_class == "db.r6g.4xlarge"


def test_describe_source_instance_cluster_falls_back_to_first_member() -> None:
    # No writer info (or missing rds:DescribeDBClusters) -> first member, safely.
    rds = _FakeRds(
        by_cluster={
            "mycluster": [
                {"DBInstanceIdentifier": "only-1", "DBInstanceClass": "db.r6g.large"},
            ]
        }
    )
    info = describe_source_instance(rds, _CLUSTER)
    assert info is not None
    assert info.instance_class == "db.r6g.large"


def test_describe_source_instance_for_instance_endpoint() -> None:
    rds = _FakeRds(
        by_id={
            "myinstance": [
                {
                    "DBInstanceClass": "db.r6g.large",
                    "Engine": "mysql",
                    "EngineVersion": "8.0.35",
                }
            ]
        }
    )
    info = describe_source_instance(rds, _INSTANCE)
    assert info == SourceInstanceInfo(
        instance_class="db.r6g.large", engine="mysql", engine_version="8.0.35",
        # The identifier the lookup resolved, kept so the CDC screen can show the
        # PROVENANCE of a derived VpcId rather than silently substituting a value.
        db_identifier="myinstance",
    )


def test_describe_source_instance_for_cluster_endpoint() -> None:
    rds = _FakeRds(
        by_cluster={
            "mycluster": [
                {"DBInstanceClass": "db.r6g.xlarge", "Engine": "aurora-mysql"}
            ]
        }
    )
    info = describe_source_instance(rds, _CLUSTER)
    assert info is not None
    assert info.instance_class == "db.r6g.xlarge"
    # Looked up via the db-cluster-id filter, not a direct instance id.
    assert rds.calls[0]["Filters"][0]["Name"] == "db-cluster-id"


def test_describe_source_instance_best_effort_returns_none() -> None:
    assert describe_source_instance(_FakeRds(), "localhost") is None  # non-RDS host
    assert describe_source_instance(_FakeRds(), _INSTANCE) is None  # not found
    assert describe_source_instance(_FakeRds(raises=True), _INSTANCE) is None  # error


def test_describe_source_instance_reads_active_security_groups() -> None:
    rds = _FakeRds(
        by_id={
            "myinstance": [
                {
                    "DBInstanceClass": "db.r6g.large",
                    "VpcSecurityGroups": [
                        {"VpcSecurityGroupId": "sg-active", "Status": "active"},
                        {"VpcSecurityGroupId": "sg-removing", "Status": "removing"},
                    ],
                }
            ]
        }
    )
    info = describe_source_instance(rds, _INSTANCE)
    assert info is not None
    # Only the active membership is kept; the removing one is dropped.
    assert info.security_group_ids == ("sg-active",)


def test_fetch_source_security_group_id_returns_first_active() -> None:
    rds = _FakeRds(
        by_id={
            "myinstance": [
                {
                    "VpcSecurityGroups": [
                        {"VpcSecurityGroupId": "sg-one", "Status": "active"},
                        {"VpcSecurityGroupId": "sg-two", "Status": "active"},
                    ]
                }
            ]
        }
    )
    assert fetch_source_security_group_id(rds, _INSTANCE) == "sg-one"


def test_fetch_source_security_group_id_best_effort_none() -> None:
    # Non-RDS host, not found, and API error all yield None (open-egress fallback).
    assert fetch_source_security_group_id(_FakeRds(), "localhost") is None
    assert fetch_source_security_group_id(_FakeRds(), _INSTANCE) is None
    assert fetch_source_security_group_id(_FakeRds(raises=True), _INSTANCE) is None
    # An instance with no security groups also yields None (not an empty string).
    rds = _FakeRds(by_id={"myinstance": [{"DBInstanceClass": "db.t3.medium"}]})
    assert fetch_source_security_group_id(rds, _INSTANCE) is None


def test_source_network_comes_from_the_response_the_tool_already_reads() -> None:
    """VpcId/subnets are more fields off the SAME DescribeDBInstances response.

    The tool already calls it to scope the CDC connector's egress rule to the source DB's
    security group, so deriving the network placement needs no extra API call and no extra
    IAM -- which is why the comment claiming "VpcId is the one input the tool cannot infer"
    was wrong.
    """
    from dsql_migrator.core.rds_metadata import fetch_source_network

    rds = _FakeRds(
        by_id={
            "myinstance": [{
                "DBInstanceClass": "db.r6g.large",
                "Engine": "postgres",
                "VpcSecurityGroups": [
                    {"VpcSecurityGroupId": "sg-0a2f", "Status": "active"}
                ],
                "DBSubnetGroup": {
                    "DBSubnetGroupName": "workshop-base-dbsubnetgroup",
                    "VpcId": "vpc-0ea46c134d00458bc",
                    "Subnets": [
                        {"SubnetIdentifier": "subnet-0fbf", "SubnetStatus": "Available"},
                        {"SubnetIdentifier": "subnet-0dfe", "SubnetStatus": "Available"},
                        # Mid-modification subnets are poor placement targets.
                        {"SubnetIdentifier": "subnet-bad", "SubnetStatus": "Modifying"},
                    ],
                },
            }],
        }
    )
    info = fetch_source_network(rds, _INSTANCE)
    assert info is not None
    assert info.vpc_id == "vpc-0ea46c134d00458bc"
    assert info.subnet_ids == ("subnet-0fbf", "subnet-0dfe")
    assert info.db_subnet_group == "workshop-base-dbsubnetgroup"
    assert info.db_identifier == "myinstance"
    # The security group the tool already used is untouched.
    assert info.security_group_ids == ("sg-0a2f",)

    # Best effort: a DB with no subnet group (non-VPC / unresolvable) yields None, so the
    # caller falls back to the manual field rather than inventing a value.
    bare = _FakeRds(by_id={"myinstance": [{"Engine": "postgres"}]})
    assert fetch_source_network(bare, _INSTANCE) is None


def test_a_vpc_that_is_not_the_sources_warns_but_never_blocks() -> None:
    """A mismatch is the shape of a typo, and today it costs ~20 minutes to discover.

    The MSK cluster is created first, so a VpcId that cannot reach the source fails only
    after the deploy is well under way, leaving a failed stack to tear down. It must warn
    BEFORE Deploy -- and only warn, because peering / Transit Gateway / PrivateLink make a
    different VPC legitimate.
    """
    from dsql_migrator.core.rds_metadata import (
        SourceInstanceInfo,
        source_vpc_mismatch_warning,
    )

    source = SourceInstanceInfo(
        vpc_id="vpc-source", db_identifier="pgtest-ecommerce"
    )

    warning = source_vpc_mismatch_warning("vpc-elsewhere", source)
    assert warning is not None
    assert "vpc-elsewhere" in warning and "vpc-source" in warning
    assert "pgtest-ecommerce" in warning, "the operator needs to know which source"
    # It must name what to verify, not just object.
    assert "peering" in warning.lower()

    # Matching -> silent.
    assert source_vpc_mismatch_warning("vpc-source", source) is None
    # Unknowable -> silent. Absence of information must never manufacture a warning:
    # a non-RDS host, a cross-account endpoint or a missing permission all land here.
    assert source_vpc_mismatch_warning("vpc-elsewhere", None) is None
    assert source_vpc_mismatch_warning(
        "vpc-elsewhere", SourceInstanceInfo(vpc_id=None)
    ) is None
    assert source_vpc_mismatch_warning("", source) is None
    assert source_vpc_mismatch_warning(None, source) is None


def test_the_source_inbound_rule_is_stated_because_the_stack_cannot_open_it() -> None:
    """The cdc-stack opens only its OWN egress, so the reciprocal ingress is the operator's.

    Nothing said so before Deploy. When it is missing, both connectors are created and
    billed and then simply never reach RUNNING -- the single most expensive way to learn
    about a firewall rule. The tool cannot open it (a customer, assume-production resource)
    and will not probe it (new IAM for a result it could not fully trust, and a false block
    is the worse defect), so it STATES it, with the source's own security-group ids filled
    in from the DescribeDBInstances response the deploy dialog already makes.
    """
    from dsql_migrator.core.rds_metadata import (
        SourceInstanceInfo,
        source_inbound_rule_hint,
    )

    source = SourceInstanceInfo(
        security_group_ids=("sg-abc123", "sg-def456"),
        db_identifier="pgtest-ecommerce",
    )
    hint = source_inbound_rule_hint(source, port=5432)
    assert hint is not None
    # The three facts the operator needs to act in one look: which SGs, which port, which DB.
    assert "sg-abc123" in hint and "sg-def456" in hint
    assert "5432" in hint
    assert "pgtest-ecommerce" in hint
    assert "groups" in hint, "two ids -> plural"
    # It must say why the tool is asking rather than doing, and name the cheap rule.
    assert "own OUTBOUND" in hint
    assert "VPC's CIDR" in hint
    # ...and must not imply the operator is currently broken -- it is often already open.
    assert "nothing to do" in hint

    assert "group (" in (source_inbound_rule_hint(
        SourceInstanceInfo(security_group_ids=("sg-only",)), port=3306
    ) or ""), "one id -> singular"

    # Unknowable -> silent, the module's standing contract. A non-RDS host, a cross-account
    # endpoint or a missing rds:DescribeDBInstances must not manufacture advice.
    assert source_inbound_rule_hint(None, port=5432) is None
    assert source_inbound_rule_hint(SourceInstanceInfo(), port=5432) is None
    assert source_inbound_rule_hint(
        SourceInstanceInfo(security_group_ids=("",)), port=5432
    ) is None
    assert source_inbound_rule_hint(source, port=None) is None
    assert source_inbound_rule_hint(source, port=0) is None
