# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for connector-subnet auto-selection (read-only EC2, fake client).

Drives ``select_connector_subnets`` with a fake EC2 client returning scripted
DescribeSubnets / DescribeRouteTables responses. No AWS.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.ec2_metadata import (
    Ec2MetadataError,
    select_connector_subnets,
)


class _FakeEc2:
    def __init__(self, subnets, route_tables, *, raise_on=None):
        self._subnets = subnets
        self._rts = route_tables
        self._raise_on = raise_on or set()

    def describe_subnets(self, **kw):
        if "describe_subnets" in self._raise_on:
            raise RuntimeError("denied")
        named = kw.get("SubnetIds")
        return {
            "Subnets": [s for s in self._subnets if named is None or s["SubnetId"] in named]
        }

    def describe_route_tables(self, **kw):
        if "describe_route_tables" in self._raise_on:
            raise RuntimeError("denied")
        return {"RouteTables": self._rts}


def _subnet(sid, az):
    return {"SubnetId": sid, "AvailabilityZone": az}


def _nat_route():
    return {"DestinationCidrBlock": "0.0.0.0/0", "NatGatewayId": "nat-1"}


def _igw_route():
    return {"DestinationCidrBlock": "0.0.0.0/0", "GatewayId": "igw-1"}


def test_happy_two_nat_subnets_two_az() -> None:
    subnets = [_subnet("subnet-a", "us-east-1a"), _subnet("subnet-b", "us-east-1b")]
    rts = [
        {
            "Associations": [{"SubnetId": "subnet-a"}, {"SubnetId": "subnet-b"}],
            "Routes": [_nat_route()],
        }
    ]
    sel = select_connector_subnets(_FakeEc2(subnets, rts), "vpc-1")
    assert sel.can_auto_select is True
    assert sel.subnet_ids == "subnet-a,subnet-b"
    assert sel.az_count == 2


def test_only_igw_cannot_auto_select() -> None:
    subnets = [_subnet("subnet-a", "us-east-1a"), _subnet("subnet-b", "us-east-1b")]
    rts = [{"Associations": [{"Main": True}], "Routes": [_igw_route()]}]
    sel = select_connector_subnets(_FakeEc2(subnets, rts), "vpc-1")
    assert sel.can_auto_select is False
    assert sel.subnet_ids is None
    assert "NAT" in sel.reason


def test_single_az_nat_cannot_auto_select() -> None:
    subnets = [_subnet("subnet-a", "us-east-1a"), _subnet("subnet-a2", "us-east-1a")]
    rts = [
        {
            "Associations": [{"SubnetId": "subnet-a"}, {"SubnetId": "subnet-a2"}],
            "Routes": [_nat_route()],
        }
    ]
    sel = select_connector_subnets(_FakeEc2(subnets, rts), "vpc-1")
    assert sel.can_auto_select is False
    assert sel.az_count == 1
    assert "1 availability zone" in sel.reason


def test_unassociated_subnets_use_main_route_table() -> None:
    # Subnets with no explicit RT association fall back to the VPC main RT (NAT).
    subnets = [_subnet("subnet-a", "us-east-1a"), _subnet("subnet-b", "us-east-1b")]
    rts = [{"Associations": [{"Main": True}], "Routes": [_nat_route()]}]
    sel = select_connector_subnets(_FakeEc2(subnets, rts), "vpc-1")
    assert sel.can_auto_select is True
    assert sel.subnet_ids == "subnet-a,subnet-b"


def test_explicit_association_overrides_main() -> None:
    # subnet-a explicitly on an IGW RT, subnet-b on main NAT RT → only 1 AZ NAT.
    subnets = [_subnet("subnet-a", "us-east-1a"), _subnet("subnet-b", "us-east-1b")]
    rts = [
        {"Associations": [{"SubnetId": "subnet-a"}], "Routes": [_igw_route()]},
        {"Associations": [{"Main": True}], "Routes": [_nat_route()]},
    ]
    sel = select_connector_subnets(_FakeEc2(subnets, rts), "vpc-1")
    # subnet-a is IGW (explicit), subnet-b is NAT (main) → only 1 NAT AZ.
    assert sel.can_auto_select is False
    assert sel.az_count == 1


def test_no_subnets_in_vpc() -> None:
    sel = select_connector_subnets(_FakeEc2([], []), "vpc-x")
    assert sel.can_auto_select is False
    assert "No subnets" in sel.reason
    assert "same region" in sel.reason


def test_empty_vpc_id() -> None:
    sel = select_connector_subnets(_FakeEc2([], []), "")
    assert sel.can_auto_select is False
    assert sel.subnet_ids is None


def test_api_error_raises() -> None:
    client = _FakeEc2([], [], raise_on={"describe_subnets"})
    with pytest.raises(Ec2MetadataError):
        select_connector_subnets(client, "vpc-1")


def test_three_az_picks_one_per_az() -> None:
    subnets = [
        _subnet("subnet-a", "us-east-1a"),
        _subnet("subnet-a2", "us-east-1a"),
        _subnet("subnet-b", "us-east-1b"),
        _subnet("subnet-c", "us-east-1c"),
    ]
    rts = [
        {
            "Associations": [{"SubnetId": s} for s in
                             ("subnet-a", "subnet-a2", "subnet-b", "subnet-c")],
            "Routes": [_nat_route()],
        }
    ]
    sel = select_connector_subnets(_FakeEc2(subnets, rts), "vpc-1")
    assert sel.can_auto_select is True
    assert sel.az_count == 3
    # One per AZ (the first by sort order within each AZ).
    assert sel.subnet_ids == "subnet-a,subnet-b,subnet-c"


def test_excluded_az_dropped_still_two_az() -> None:
    # Three NAT AZs; excluding the MSK-unsupported one leaves two → still selects.
    subnets = [
        _subnet("subnet-a", "us-east-1a"),
        _subnet("subnet-b", "us-east-1b"),
        _subnet("subnet-d", "us-east-1d"),
    ]
    rts = [
        {
            "Associations": [{"SubnetId": s} for s in
                             ("subnet-a", "subnet-b", "subnet-d")],
            "Routes": [_nat_route()],
        }
    ]
    sel = select_connector_subnets(
        _FakeEc2(subnets, rts), "vpc-1", excluded_azs={"us-east-1d"}
    )
    assert sel.can_auto_select is True
    assert sel.subnet_ids == "subnet-a,subnet-b"
    assert sel.az_count == 2
    assert "us-east-1d" in sel.reason


def test_excluded_az_leaves_too_few_azs() -> None:
    # Two NAT AZs; excluding one leaves a single AZ → cannot auto-select, and the
    # reason names the excluded AZ so the retry's give-up is explained.
    subnets = [_subnet("subnet-a", "us-east-1a"), _subnet("subnet-d", "us-east-1d")]
    rts = [
        {
            "Associations": [{"SubnetId": "subnet-a"}, {"SubnetId": "subnet-d"}],
            "Routes": [_nat_route()],
        }
    ]
    sel = select_connector_subnets(
        _FakeEc2(subnets, rts), "vpc-1", excluded_azs={"us-east-1d"}
    )
    assert sel.can_auto_select is False
    assert sel.subnet_ids is None
    assert "us-east-1d" in sel.reason


# ---------------------------------------------------------------------------
# diagnose_cdc_network — discovered / create / blocked
# ---------------------------------------------------------------------------

from dsql_migrator.core.ec2_metadata import diagnose_cdc_network  # noqa: E402


class _FakeEc2Vpc(_FakeEc2):
    """_FakeEc2 + describe_vpcs (for the CIDR-carving in diagnose_cdc_network)."""

    def __init__(self, subnets, route_tables, vpcs, *, raise_on=None):
        super().__init__(subnets, route_tables, raise_on=raise_on)
        self._vpcs = vpcs

    def describe_vpcs(self, **kw):
        if "describe_vpcs" in self._raise_on:
            raise RuntimeError("denied")
        return {"Vpcs": self._vpcs}


def _csubnet(sid, az, cidr):
    return {"SubnetId": sid, "AvailabilityZone": az, "CidrBlock": cidr}


def _vpc(cidr):
    return {
        "VpcId": "vpc-1",
        "CidrBlock": cidr,
        "CidrBlockAssociationSet": [
            {"CidrBlock": cidr, "CidrBlockState": {"State": "associated"}}
        ],
    }


def test_diagnose_discovered_reuses_existing_nat_subnets() -> None:
    subnets = [_csubnet("subnet-a", "us-east-1a", "10.0.0.0/24"),
               _csubnet("subnet-b", "us-east-1b", "10.0.1.0/24")]
    rts = [{"Associations": [{"SubnetId": "subnet-a"}, {"SubnetId": "subnet-b"}],
            "Routes": [_nat_route()]}]
    d = diagnose_cdc_network(_FakeEc2Vpc(subnets, rts, [_vpc("10.0.0.0/16")]), "vpc-1")
    assert d.mode == "discovered"
    assert d.connector_subnet_ids == "subnet-a,subnet-b"


def test_diagnose_create_when_igw_and_free_cidrs() -> None:
    subnets = [_csubnet("subnet-a", "us-east-1a", "10.0.0.0/24"),
               _csubnet("subnet-b", "us-east-1b", "10.0.1.0/24")]
    rts = [{"Associations": [{"Main": True}], "Routes": [_igw_route()]}]
    d = diagnose_cdc_network(_FakeEc2Vpc(subnets, rts, [_vpc("10.0.0.0/16")]), "vpc-1")
    assert d.mode == "create"
    assert d.nat_public_subnet_id == "subnet-a"
    assert d.private_subnet_cidrs == ["10.0.2.0/24", "10.0.3.0/24"]
    assert d.availability_zones == ["us-east-1a", "us-east-1b"]


def test_diagnose_blocked_no_public_subnet() -> None:
    subnets = [_csubnet("subnet-a", "us-east-1a", "10.0.0.0/24"),
               _csubnet("subnet-b", "us-east-1b", "10.0.1.0/24")]
    rts = [{"Associations": [{"Main": True}], "Routes": []}]  # no egress at all
    d = diagnose_cdc_network(_FakeEc2Vpc(subnets, rts, [_vpc("10.0.0.0/16")]), "vpc-1")
    assert d.mode == "blocked"
    assert "public" in d.reason


def test_diagnose_blocked_single_az() -> None:
    subnets = [_csubnet("subnet-a", "us-east-1a", "10.0.0.0/24")]
    rts = [{"Associations": [{"Main": True}], "Routes": [_igw_route()]}]
    d = diagnose_cdc_network(_FakeEc2Vpc(subnets, rts, [_vpc("10.0.0.0/16")]), "vpc-1")
    assert d.mode == "blocked"
    assert "AZ" in d.reason


def test_diagnose_blocked_no_free_cidr() -> None:
    # A /23 VPC splits into exactly two /24s, both already used → no free space.
    subnets = [_csubnet("subnet-a", "us-east-1a", "10.0.0.0/24"),
               _csubnet("subnet-b", "us-east-1b", "10.0.1.0/24")]
    rts = [{"Associations": [{"Main": True}], "Routes": [_igw_route()]}]
    d = diagnose_cdc_network(_FakeEc2Vpc(subnets, rts, [_vpc("10.0.0.0/23")]), "vpc-1")
    assert d.mode == "blocked"
    assert "free /24" in d.reason


def test_diagnose_create_uses_secondary_cidr_when_primary_full() -> None:
    subnets = [_csubnet("subnet-a", "us-east-1a", "10.0.0.0/24"),
               _csubnet("subnet-b", "us-east-1b", "10.0.1.0/24")]
    rts = [{"Associations": [{"Main": True}], "Routes": [_igw_route()]}]
    vpc = {
        "VpcId": "vpc-1",
        "CidrBlock": "10.0.0.0/23",  # primary fully used
        "CidrBlockAssociationSet": [
            {"CidrBlock": "10.0.0.0/23", "CidrBlockState": {"State": "associated"}},
            {"CidrBlock": "10.1.0.0/16", "CidrBlockState": {"State": "associated"}},
        ],
    }
    d = diagnose_cdc_network(_FakeEc2Vpc(subnets, rts, [vpc]), "vpc-1")
    assert d.mode == "create"
    assert d.private_subnet_cidrs[0].startswith("10.1.")


def test_diagnose_nonexistent_vpc_says_not_found() -> None:
    # No subnets AND describe_vpcs returns no VPC -> the typical wrong-VpcId typo.
    # The message must point at the VPC ID, not misdirect toward "wrong region".
    d = diagnose_cdc_network(_FakeEc2Vpc([], [], []), "vpc-typo")
    assert d.mode == "blocked"
    assert "was not found" in d.reason
    assert "check the VPC ID" in d.reason
    assert "vpc-typo" in d.reason


def test_diagnose_real_vpc_with_no_subnets_says_add_subnets() -> None:
    # No subnets BUT the VPC exists -> a real-but-empty VPC; distinct guidance.
    d = diagnose_cdc_network(_FakeEc2Vpc([], [], [_vpc("10.0.0.0/16")]), "vpc-1")
    assert d.mode == "blocked"
    assert "exists but has no subnets" in d.reason
    assert "not found" not in d.reason


def test_vpc_exists_treats_api_uncertainty_as_exists() -> None:
    # A permissions/throttle error on describe_vpcs must NOT masquerade as "not found"
    # (that would send a user with a correct VpcId to fix a non-problem). Uncertain =>
    # assume it exists, so the diagnosis falls through to the real-VPC message.
    from dsql_migrator.core.ec2_metadata import _vpc_exists

    client = _FakeEc2Vpc([], [], [], raise_on={"describe_vpcs"})  # raises RuntimeError
    assert _vpc_exists(client, "vpc-1") is True


def test_diagnose_api_error_raises() -> None:
    client = _FakeEc2Vpc([], [], [], raise_on={"describe_subnets"})
    with pytest.raises(Ec2MetadataError):
        diagnose_cdc_network(client, "vpc-1")


# ---------------------------------------------------------------------------
# Off-VPC routing awareness (TGW / peering / VPN) for "create" mode
# ---------------------------------------------------------------------------

from dsql_migrator.core.ec2_metadata import _extract_routed_cidrs  # noqa: E402


def test_extract_routed_cidrs_picks_tgw_peering_vgw_only() -> None:
    rts = [{"Routes": [
        {"DestinationCidrBlock": "0.0.0.0/0", "GatewayId": "igw-1"},   # egress, skip
        {"DestinationCidrBlock": "10.0.0.0/16", "GatewayId": "local"},  # local, skip
        {"DestinationCidrBlock": "10.99.0.0/16", "VpcPeeringConnectionId": "pcx-1"},
        {"DestinationCidrBlock": "172.16.0.0/12", "TransitGatewayId": "tgw-1"},
        {"DestinationCidrBlock": "192.168.0.0/16", "GatewayId": "vgw-1"},
    ]}]
    assert _extract_routed_cidrs(rts) == [
        "10.99.0.0/16", "172.16.0.0/12", "192.168.0.0/16"
    ]


def test_extract_routed_cidrs_empty_when_no_off_vpc_routes() -> None:
    rts = [{"Routes": [
        {"DestinationCidrBlock": "0.0.0.0/0", "NatGatewayId": "nat-1"},
        {"DestinationCidrBlock": "10.0.0.0/16", "GatewayId": "local"},
    ]}]
    assert _extract_routed_cidrs(rts) == []


def test_diagnose_create_warns_when_vpc_routes_off_vpc() -> None:
    subnets = [_csubnet("subnet-a", "us-east-1a", "10.0.0.0/24"),
               _csubnet("subnet-b", "us-east-1b", "10.0.1.0/24")]
    rts = [{"Associations": [{"Main": True}], "Routes": [
        _igw_route(),
        {"DestinationCidrBlock": "192.168.0.0/16", "GatewayId": "vgw-1"},
    ]}]
    d = diagnose_cdc_network(_FakeEc2Vpc(subnets, rts, [_vpc("10.0.0.0/16")]), "vpc-1")
    assert d.mode == "create"
    assert d.routed_cidr_warning is not None
    assert "VPN" in d.routed_cidr_warning or "peering" in d.routed_cidr_warning
    assert "192.168.0.0/16" in d.routed_cidr_warning


def test_diagnose_create_no_warning_without_off_vpc_routes() -> None:
    subnets = [_csubnet("subnet-a", "us-east-1a", "10.0.0.0/24"),
               _csubnet("subnet-b", "us-east-1b", "10.0.1.0/24")]
    rts = [{"Associations": [{"Main": True}], "Routes": [_igw_route()]}]
    d = diagnose_cdc_network(_FakeEc2Vpc(subnets, rts, [_vpc("10.0.0.0/16")]), "vpc-1")
    assert d.mode == "create"
    assert d.routed_cidr_warning is None


def test_diagnose_create_avoids_carving_over_peered_range() -> None:
    # A peered range inside the VPC's own CIDR must be avoided by the carve.
    subnets = [_csubnet("subnet-a", "us-east-1a", "10.0.0.0/24"),
               _csubnet("subnet-b", "us-east-1b", "10.0.1.0/24")]
    rts = [{"Associations": [{"Main": True}], "Routes": [
        _igw_route(),
        # Route the next two /24s to a peering connection -> carve must skip them.
        {"DestinationCidrBlock": "10.0.2.0/24", "VpcPeeringConnectionId": "pcx-1"},
        {"DestinationCidrBlock": "10.0.3.0/24", "VpcPeeringConnectionId": "pcx-1"},
    ]}]
    d = diagnose_cdc_network(_FakeEc2Vpc(subnets, rts, [_vpc("10.0.0.0/16")]), "vpc-1")
    assert d.mode == "create"
    # The first two free /24s (.2 and .3) are routed to peering, so the carve
    # skips them and picks .4 / .5.
    assert d.private_subnet_cidrs == ["10.0.4.0/24", "10.0.5.0/24"]


# --- verify_subnet_egress tests ---------------------------------------------------

from dsql_migrator.core.ec2_metadata import verify_subnet_egress  # noqa: E402


class _FakeEc2Verify:
    """Minimal EC2 client for verify_subnet_egress tests."""

    def __init__(self, subnets, route_tables):
        self._subnets = subnets
        self._rts = route_tables

    def describe_subnets(self, **kw):
        ids = set(kw.get("SubnetIds", []))
        return {"Subnets": [s for s in self._subnets if s["SubnetId"] in ids]}

    def describe_route_tables(self, **kw):
        return {"RouteTables": self._rts}


def test_verify_subnet_egress_nat_passes() -> None:
    subnets = [
        {"SubnetId": "subnet-a", "VpcId": "vpc-1"},
        {"SubnetId": "subnet-b", "VpcId": "vpc-1"},
    ]
    rts = [{
        "VpcId": "vpc-1",
        "Associations": [{"SubnetId": "subnet-a"}, {"SubnetId": "subnet-b"}],
        "Routes": [_nat_route()],
    }]
    ok, reason = verify_subnet_egress(_FakeEc2Verify(subnets, rts), ["subnet-a", "subnet-b"])
    assert ok is True
    assert reason == ""


def test_verify_subnet_egress_igw_fails() -> None:
    subnets = [
        {"SubnetId": "subnet-a", "VpcId": "vpc-1"},
        {"SubnetId": "subnet-b", "VpcId": "vpc-1"},
    ]
    rts = [{
        "VpcId": "vpc-1",
        "Associations": [{"Main": True}],
        "Routes": [_igw_route()],
    }]
    ok, reason = verify_subnet_egress(_FakeEc2Verify(subnets, rts), ["subnet-a", "subnet-b"])
    assert ok is False
    assert "NAT gateway" in reason
    assert "subnet-a" in reason


def test_verify_subnet_egress_mixed_nat_and_igw_fails() -> None:
    subnets = [
        {"SubnetId": "subnet-nat", "VpcId": "vpc-1"},
        {"SubnetId": "subnet-igw", "VpcId": "vpc-1"},
    ]
    rts = [
        {
            "VpcId": "vpc-1",
            "Associations": [{"SubnetId": "subnet-nat"}],
            "Routes": [_nat_route()],
        },
        {
            "VpcId": "vpc-1",
            "Associations": [{"Main": True}],
            "Routes": [_igw_route()],
        },
    ]
    ok, reason = verify_subnet_egress(_FakeEc2Verify(subnets, rts), ["subnet-nat", "subnet-igw"])
    assert ok is False
    assert "subnet-igw" in reason
    assert "subnet-nat" not in reason


def test_verify_subnet_egress_empty_ids() -> None:
    ok, reason = verify_subnet_egress(_FakeEc2Verify([], []), [])
    assert ok is False
    assert "No subnet" in reason


# ---------------------------------------------------------------------------
# A way out that is not a NAT gateway
# ---------------------------------------------------------------------------


def _default(**target):
    return {"DestinationCidrBlock": "0.0.0.0/0", **target}


_OTHER_WAYS_OUT = [
    ({"TransitGatewayId": "tgw-1"}, "a transit gateway"),
    ({"GatewayId": "vpce-1"}, "a firewall endpoint"),
    ({"GatewayId": "vgw-1"}, "a virtual private gateway"),
    ({"NetworkInterfaceId": "eni-1", "InstanceId": "i-1"}, "a network appliance"),
]


def _two_zones(*routes_per_subnet):
    """One subnet per AZ, each behind a route table with the given default route."""
    subnets = [
        {**_csubnet(f"subnet-{z}", f"us-east-1{z}", f"10.0.{n}.0/24"), "VpcId": "vpc-1"}
        for n, z in zip(range(9), "abcdef")
    ][: len(routes_per_subnet)]
    tables = [
        {"VpcId": "vpc-1", "Associations": [{"SubnetId": s["SubnetId"]}], "Routes": [route]}
        for s, route in zip(subnets, routes_per_subnet)
    ]
    return subnets, tables, [_vpc("10.0.0.0/16")]


@pytest.mark.parametrize("target, name", _OTHER_WAYS_OUT)
def test_another_outbound_route_is_used_and_named(target, name) -> None:
    client = _FakeEc2Vpc(*_two_zones(_default(**target), _default(**target)))

    diagnosis = diagnose_cdc_network(client, "vpc-1")
    selection = select_connector_subnets(client, "vpc-1")
    entered = verify_subnet_egress(client, ["subnet-a", "subnet-b"])

    assert (diagnosis.mode, diagnosis.connector_subnet_ids) == ("discovered", "subnet-a,subnet-b")
    assert (selection.can_auto_select, selection.subnet_ids) == (True, "subnet-a,subnet-b")
    assert entered == (True, "")
    for reason in (diagnosis.reason, selection.reason):
        assert name in reason and "443" in reason and "5432" in reason


def test_nat_gateways_come_first_when_they_cover_two_zones() -> None:
    subnets, tables, vpcs = _two_zones(
        _default(TransitGatewayId="tgw-1"), _nat_route(), _nat_route()
    )
    diagnosis = diagnose_cdc_network(_FakeEc2Vpc(subnets, tables, vpcs), "vpc-1")

    assert diagnosis.connector_subnet_ids == "subnet-b,subnet-c"
    assert "transit" not in diagnosis.reason and "443" not in diagnosis.reason


def test_a_nat_gateway_in_one_zone_is_completed_with_another_way_out() -> None:
    subnets, tables, vpcs = _two_zones(_nat_route(), _default(TransitGatewayId="tgw-1"))
    subnets.append({**_csubnet("subnet-0", "us-east-1a", "10.0.9.0/24"), "VpcId": "vpc-1"})
    tables[1]["Associations"].append({"SubnetId": "subnet-0"})

    diagnosis = diagnose_cdc_network(_FakeEc2Vpc(subnets, tables, vpcs), "vpc-1")

    assert diagnosis.connector_subnet_ids == "subnet-a,subnet-b"
    assert "a transit gateway" in diagnosis.reason


@pytest.mark.parametrize(
    "route",
    [
        _default(NatGatewayId="nat-1", State="blackhole"),
        _default(TransitGatewayId="tgw-1", State="blackhole"),
        _default(VpcPeeringConnectionId="pcx-1"),
        {"DestinationCidrBlock": "10.8.0.0/16", "TransitGatewayId": "tgw-1"},
    ],
)
def test_a_route_that_leads_nowhere_is_no_way_out(route) -> None:
    client = _FakeEc2Vpc(*_two_zones(route, route))

    assert diagnose_cdc_network(client, "vpc-1").mode == "blocked"
    assert select_connector_subnets(client, "vpc-1").can_auto_select is False
    ok, reason = verify_subnet_egress(client, ["subnet-a", "subnet-b"])
    assert not ok and "subnet-a, subnet-b" in reason


def test_no_text_sends_the_operator_to_the_manual_entry_for_a_route_it_refuses() -> None:
    # The texts named the manual subnet entry as the way for a transit gateway or VPC
    # peering, and the entry then refused both.
    for routes in ((), (_nat_route(),), (_igw_route(),)):
        client = _FakeEc2Vpc(*_two_zones(*(routes * 1), *([{}] if not routes else [])))
        for text in (
            diagnose_cdc_network(client, "vpc-1").reason,
            select_connector_subnets(client, "vpc-1").reason,
        ):
            assert "manually" not in text and "peering" not in text, text


def _with_public_subnet(*routes_per_subnet, edge_routes=()):
    """:func:`_two_zones` plus a public subnet, and a route table on the internet gateway."""
    subnets, tables, vpcs = _two_zones(*routes_per_subnet)
    subnets.append({**_csubnet("subnet-pub", "us-east-1a", "10.0.100.0/24"), "VpcId": "vpc-1"})
    tables.append(
        {"VpcId": "vpc-1", "Associations": [{"SubnetId": "subnet-pub"}], "Routes": [_igw_route()]}
    )
    if edge_routes:
        tables.append(
            {
                "VpcId": "vpc-1",
                "Associations": [{"GatewayId": "igw-1"}],
                "Routes": [
                    {"DestinationCidrBlock": "10.0.0.0/16", "GatewayId": "local"}, *edge_routes
                ],
            }
        )
    return subnets, tables, vpcs


@pytest.mark.parametrize("target, name", _OTHER_WAYS_OUT)
def test_the_stack_makes_its_own_nat_gateway_before_it_trusts_another_way_out(target, name) -> None:
    client = _FakeEc2Vpc(*_with_public_subnet(_default(**target), _default(**target)))

    diagnosis = diagnose_cdc_network(client, "vpc-1")

    assert (diagnosis.mode, diagnosis.nat_public_subnet_id) == ("create", "subnet-pub")
    # ...and says how to take the other way: the manual entry accepts these subnets.
    assert name in diagnosis.reason and "subnet-a, subnet-b" in diagnosis.reason
    assert verify_subnet_egress(client, ["subnet-a", "subnet-b"]) == (True, "")


def test_nat_gateways_in_two_zones_are_used_beside_a_public_subnet() -> None:
    client = _FakeEc2Vpc(*_with_public_subnet(_nat_route(), _nat_route()))

    diagnosis = diagnose_cdc_network(client, "vpc-1")

    assert (diagnosis.mode, diagnosis.connector_subnet_ids) == ("discovered", "subnet-a,subnet-b")


@pytest.mark.parametrize("public_subnet", [True, False])
def test_a_public_subnet_behind_a_firewall_is_not_one_for_the_connectors(public_subnet) -> None:
    # The internet gateway's own route table sends the subnets' ranges to the firewall: their
    # hosts get out with a public address, which a connector does not have.
    firewall = _default(GatewayId="vpce-1")
    subnets, tables, vpcs = _with_public_subnet(
        firewall,
        firewall,
        edge_routes=[
            {"DestinationCidrBlock": f"10.0.{n}.0/24", "GatewayId": "vpce-1"} for n in (0, 1)
        ],
    )
    if not public_subnet:
        subnets = [s for s in subnets if s["SubnetId"] != "subnet-pub"]
    client = _FakeEc2Vpc(subnets, tables, vpcs)

    assert diagnose_cdc_network(client, "vpc-1").mode == ("create" if public_subnet else "blocked")
    assert select_connector_subnets(client, "vpc-1").can_auto_select is False
    ok, reason = verify_subnet_egress(client, ["subnet-a", "subnet-b"])
    assert not ok and "subnet-a, subnet-b" in reason and "firewall" in reason


def test_a_carrier_gateway_is_not_a_way_out_for_a_connector() -> None:
    route = _default(CarrierGatewayId="cagw-1")
    client = _FakeEc2Vpc(*_two_zones(route, route))

    assert diagnose_cdc_network(client, "vpc-1").mode == "blocked"
    assert verify_subnet_egress(client, ["subnet-a"])[0] is False
