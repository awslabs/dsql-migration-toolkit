# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Auto-select MSK Connect subnets for a VPC (read-only EC2 discovery).

The CDC connectors run as MSK Connect tasks on ENIs that have NO public IP, so
they reach Aurora DSQL, Secrets Manager, STS, and CloudWatch only from a private
subnet with an outbound route. This module inspects a VPC's subnets + route
tables and picks such subnets, one per Availability Zone (MSK Serverless wants
>=2 AZs). This lets the deploy form ask the customer for only a VpcId instead of
a list of subnet ids.

The outbound route is a NAT gateway in most VPCs. A transit gateway, a firewall
endpoint, a virtual private gateway or a NAT instance can do the same job. The
tool cannot see whether it lets the traffic through, so it is used when the NAT
gateways do not cover two AZs and the stack cannot make a NAT gateway of its own,
or when the operator enters the subnets.

Everything is read-only (``ec2:DescribeSubnets`` + ``ec2:DescribeRouteTables``)
and shares the single profile-aware boto3 session, mirroring
:mod:`dsql_migrator.core.dsql_metadata`. The boto3 client is injectable for
tests via the same ``BotoSessionLike`` seam used elsewhere.
"""

from __future__ import annotations

import ipaddress
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any, Optional

from dsql_migrator.core.aws_session import BotoSessionLike, build_session


class Ec2MetadataError(RuntimeError):
    """An EC2 describe call failed during subnet discovery."""


#: What a route table gives the subnets it serves.
PUBLIC, PRIVATE, NO_EGRESS = "public", "private", "none"
VIA_INTERNET_GATEWAY = "an internet gateway"
VIA_NAT_GATEWAY = "a NAT gateway"
VIA_FIREWALL = "a firewall endpoint"


def classify_route_table(routes: Sequence[Mapping[str, Any]]) -> tuple[str, str]:
    """``(kind, via)`` of the subnets a route table serves, from its 0.0.0.0/0 route."""
    for route in routes:
        if route.get("DestinationCidrBlock") != "0.0.0.0/0" or route.get("State") == "blackhole":
            continue
        gateway = str(route.get("GatewayId") or "")
        if gateway.startswith("igw-"):
            return PUBLIC, VIA_INTERNET_GATEWAY
        if route.get("CarrierGatewayId"):
            return PUBLIC, "a carrier gateway"
        if route.get("NatGatewayId"):
            return PRIVATE, VIA_NAT_GATEWAY
        if route.get("TransitGatewayId"):
            return PRIVATE, "a transit gateway"
        if gateway.startswith("vpce-"):
            return PRIVATE, VIA_FIREWALL
        if gateway.startswith("vgw-"):
            return PRIVATE, "a virtual private gateway"
        if route.get("VpcPeeringConnectionId"):
            continue  # a peered VPC does not forward to the internet
        return PRIVATE, "a network appliance"
    return NO_EGRESS, ""


@dataclass(frozen=True)
class SubnetInfo:
    """One subnet's id, AZ, and way out (:func:`classify_route_table`)."""

    subnet_id: str
    az: str
    kind: str
    via: str = ""


@dataclass(frozen=True)
class SubnetSelection:
    """The result of auto-selecting connector subnets for a VPC.

    ``subnet_ids`` is a comma-separated string of the chosen subnets (one per AZ,
    with an outbound route) when :attr:`can_auto_select` is True, else ``None``.
    ``subnets`` lists the subnets found, one per AZ. ``reason`` always carries a
    human-readable explanation (success summary or why auto-select was not
    possible) so the UI can show it verbatim.
    """

    subnet_ids: Optional[str]
    subnets: list[SubnetInfo] = field(default_factory=list)
    az_count: int = 0
    can_auto_select: bool = False
    reason: str = ""


def build_ec2_client(
    aws_profile: Optional[str], region: Optional[str]
) -> BotoSessionLike:
    """Build an EC2 client from the shared session (honoring the global profile)."""
    return build_session(aws_profile).client("ec2", region_name=region)


def _egress_of(
    route_tables: Sequence[Mapping[str, Any]],
) -> Callable[[Mapping[str, Any]], tuple[str, str]]:
    """``subnet -> (kind, via)``: from the route table the subnet is associated with, else
    from its VPC's main one.

    A subnet that the internet gateway sends traffic to through a firewall (a route table
    associated with the gateway names its range) is a public one: its hosts need a public
    address to get out, and a connector has none.
    """
    explicit: dict[str, tuple[str, str]] = {}
    main: dict[str, tuple[str, str]] = {}
    from_internet: list[ipaddress.IPv4Network | ipaddress.IPv6Network] = []
    for table in route_tables:
        egress = classify_route_table(table.get("Routes") or [])
        for association in table.get("Associations") or []:
            if association.get("Main"):
                main[table.get("VpcId", "")] = egress
            if association.get("SubnetId"):
                explicit[association["SubnetId"]] = egress
            if str(association.get("GatewayId") or "").startswith("igw-"):
                from_internet += [
                    network
                    for route in table.get("Routes") or []
                    if route.get("GatewayId") != "local"
                    and (network := _network(route.get("DestinationCidrBlock"))) is not None
                ]

    def egress_of(subnet: Mapping[str, Any]) -> tuple[str, str]:
        kind, via = explicit.get(
            subnet.get("SubnetId", ""), main.get(subnet.get("VpcId", ""), (NO_EGRESS, ""))
        )
        own = _network(subnet.get("CidrBlock"))
        if kind == PRIVATE and via != VIA_NAT_GATEWAY and own is not None:
            if any(own.version == n.version and own.subnet_of(n) for n in from_internet):
                return PUBLIC, via
        return kind, via

    return egress_of


def _network(cidr: Any) -> Optional[ipaddress.IPv4Network | ipaddress.IPv6Network]:
    try:
        return ipaddress.ip_network(str(cidr or ""), strict=False)
    except ValueError:
        return None


def _connector_subnets(
    subnets: Sequence[SubnetInfo], excluded_azs: Collection[str] = ()
) -> list[SubnetInfo]:
    """The subnets for the connectors, one per AZ (fewer than two: not enough).

    Behind NAT gateways when those cover two AZs, else whatever private subnet has a way
    out, a NAT gateway first.
    """
    usable = sorted(
        (s for s in subnets if s.kind == PRIVATE and s.az not in excluded_azs),
        key=lambda s: (s.az, s.via != VIA_NAT_GATEWAY, s.subnet_id),
    )
    by_az: dict[str, SubnetInfo] = {}
    for candidates in ([s for s in usable if s.via == VIA_NAT_GATEWAY], usable):
        by_az = {}
        for subnet in candidates:
            by_az.setdefault(subnet.az, subnet)
        if len(by_az) >= 2:
            break
    return list(by_az.values())


def _outbound_note(subnets: Sequence[SubnetInfo]) -> str:
    """What the operator must know about a way out that is not a NAT gateway ("" if all are):
    the route shows where the traffic goes, not whether it is let through."""
    others = sorted({s.via for s in subnets} - {VIA_NAT_GATEWAY})
    if not others:
        return ""
    return (
        f" Their outbound route is {' and '.join(others)}. It must let the connectors reach "
        "the internet on ports 443 and 5432."
    )


def verify_subnet_egress(
    ec2_client: BotoSessionLike, subnet_ids: list[str]
) -> tuple[bool, str]:
    """Verify that user-supplied subnets have an outbound route (pre-flight check).

    MSK Connect assigns private IPs only — connectors in IGW-only (public)
    subnets cannot reach Secrets Manager, STS, or any HTTPS AWS endpoint. This
    read-only check prevents a 10-minute deploy that silently fails with
    "Network is unreachable".

    Returns ``(True, "")`` when all subnets have one, or
    ``(False, reason)`` with a user-facing explanation when any don't.
    """
    subnet_ids = [s.strip() for s in subnet_ids if s.strip()]
    if not subnet_ids:
        return False, "No subnet IDs provided."

    try:
        sub_resp = ec2_client.describe_subnets(SubnetIds=subnet_ids)
    except Exception as exc:
        raise Ec2MetadataError(f"describe_subnets failed: {exc}") from exc

    subnets = sub_resp.get("Subnets", []) or []
    if not subnets:
        return False, f"Subnets not found: {', '.join(subnet_ids)}"

    vpc_ids = {s["VpcId"] for s in subnets}
    rt_filters = [{"Name": "vpc-id", "Values": list(vpc_ids)}]
    try:
        rt_resp = ec2_client.describe_route_tables(Filters=rt_filters)
    except Exception as exc:
        raise Ec2MetadataError(f"describe_route_tables failed: {exc}") from exc

    egress_of = _egress_of(rt_resp.get("RouteTables", []) or [])
    bad_subnets = [
        s["SubnetId"] for s in subnets if egress_of(s)[0] != PRIVATE
    ]
    if bad_subnets:
        return False, (
            f"Subnet(s) {', '.join(bad_subnets)} have no outbound route that the connectors "
            "can use. MSK Connect gives a connector no public IP address, so a route to an "
            "internet gateway does not work for it, not even through a firewall. Either leave the subnet field blank (the "
            "stack will create its own private subnets with NAT), or provide subnets that "
            "route 0.0.0.0/0 to a NAT gateway, a transit gateway, a firewall endpoint or a "
            "virtual private gateway."
        )
    return True, ""


def select_connector_subnets(
    ec2_client: BotoSessionLike,
    vpc_id: str,
    *,
    excluded_azs: Optional[set[str]] = None,
) -> SubnetSelection:
    """Auto-select connector subnets with an outbound route for ``vpc_id`` (one per AZ, >=2).

    Reads the VPC's subnets and route tables, classifies each subnet's egress via
    its associated route table (explicit subnet association first, otherwise the
    VPC's main route table), and picks one private subnet with a way out per distinct
    AZ (:func:`_connector_subnets`). Auto-selects only when >=2 AZs are covered; otherwise returns
    ``can_auto_select=False`` with a reason so the caller can ask for manual
    subnet ids. Read-only; raises :class:`Ec2MetadataError` only on an API error.

    ``excluded_azs`` drops subnets in those AZs from consideration. MSK Serverless
    supports only a subset of a region's AZs and there is no API to list them, so
    when a deploy fails with "unsupported availability zones: [X]" the deployer
    re-selects with X excluded (a reactive retry) — this keeps deployment
    convenient without asking the user which AZs MSK happens to support.
    """
    excluded = {az for az in (excluded_azs or set()) if az}
    vpc_id = (vpc_id or "").strip()
    if not vpc_id:
        return SubnetSelection(subnet_ids=None, reason="No VPC id provided.")
    classified, _cidrs, _routed = _classify_vpc_subnets(ec2_client, vpc_id)
    if not classified:
        return SubnetSelection(
            subnet_ids=None,
            reason=(
                f"No subnets found in VPC '{vpc_id}'. Ensure the VPC is in the "
                "same region as your Aurora DSQL cluster."
            ),
        )
    # Without the AZs a prior deploy proved MSK Serverless does not support here.
    chosen = _connector_subnets(classified, excluded)
    az_count = len(chosen)
    excluded_note = (
        f" (excluding {', '.join(sorted(excluded))})" if excluded else ""
    )

    if az_count >= 2:
        return SubnetSelection(
            subnet_ids=",".join(s.subnet_id for s in chosen),
            subnets=chosen,
            az_count=az_count,
            can_auto_select=True,
            reason=(
                f"Auto-selected {az_count} private subnets with an outbound route across "
                f"{az_count} availability zones{excluded_note}.{_outbound_note(chosen)}"
            ),
        )

    if excluded:
        # Excluding the MSK-unsupported AZ(s) left too few AZs to place the
        # cluster. Surface this distinctly so the user knows the retry gave up
        # (rather than the VPC never having had egress).
        reason = (
            "After excluding availability zones MSK Serverless does not "
            f"support ({', '.join(sorted(excluded))}), only {az_count} "
            "AZ(s) with an outbound route remain; MSK Connect needs >=2. Add a "
            "NAT-routed private subnet in another supported AZ."
        )
    elif az_count == 1:
        reason = (
            "Found private subnets with an outbound route in only 1 availability zone; MSK "
            "Connect needs >=2. Add a NAT-routed private subnet in another AZ."
        )
    else:
        reason = (
            f"No private subnet with an outbound route found in VPC '{vpc_id}'. The "
            "connectors need one to reach DSQL, Secrets Manager, STS and CloudWatch. Add "
            "NAT-routed private subnets in >=2 AZs."
        )
    return SubnetSelection(
        subnet_ids=None,
        subnets=chosen,
        az_count=az_count,
        can_auto_select=False,
        reason=reason,
    )


# ---------------------------------------------------------------------------
# Unified VPC egress diagnosis (VpcId-only deploy: discover / create / blocked)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CdcNetworkDiagnosis:
    """Outcome of diagnosing a VPC's egress for the CDC connectors.

    ``mode`` is the recommended action:
      * ``"discovered"`` -- the VPC already has private subnets with an outbound route in
        >=2 AZs; ``connector_subnet_ids`` is the comma-separated set to reuse as-is
        (no new resources).
      * ``"create"`` -- no such subnets, but an IGW-routed public subnet and
        free /24 space exist, so the cdc-stack can create its OWN private subnets +
        NAT in this VPC. ``nat_public_subnet_id`` / ``private_subnet_cidrs`` /
        ``availability_zones`` carry the computed inputs.
      * ``"blocked"`` -- neither path is possible; ``reason`` explains why and the
        UI should offer the manual subnet override instead.
    """

    mode: str  # "discovered" | "create" | "blocked"
    reason: str
    connector_subnet_ids: Optional[str] = None
    nat_public_subnet_id: Optional[str] = None
    nat_public_subnet_az: Optional[str] = None
    private_subnet_cidrs: list[str] = field(default_factory=list)
    availability_zones: list[str] = field(default_factory=list)
    # In "create" mode, a non-fatal caution when the VPC forwards traffic off-VPC
    # via a transit gateway / peering / VPN (routes the tool can see) -- because
    # ranges it CANNOT see (e.g. a summarized on-prem supernet) might overlap the
    # auto-carved /24s. Empty when no such routing exists. The UI shows it so the
    # operator can choose the manual subnet override for a complex VPC.
    routed_cidr_warning: Optional[str] = None


def _extract_routed_cidrs(route_tables: list[dict]) -> list[str]:
    """Return non-local destination CIDRs routed off-VPC via TGW / peering / VGW.

    These are ranges the VPC forwards somewhere the tool cannot enumerate (a
    transit gateway's other attachments, a peered VPC, or on-premises networks
    reached over a VPN/Direct-Connect virtual gateway). A connector subnet carved
    to overlap one of them would create a routing ambiguity, so the caller both
    (a) avoids overlapping these *known* ranges when carving and (b) warns that
    *unknown* ranges (e.g. a summarized on-prem supernet) might still collide.

    Skips the default route (``0.0.0.0/0`` -- that is the egress path, handled by
    :func:`classify_route_table`) and local routes (NAT/IGW/local, which stay in-VPC).
    """
    routed: list[str] = []
    for rt in route_tables:
        for route in rt.get("Routes", []) or []:
            dest = route.get("DestinationCidrBlock")
            if not dest or dest == "0.0.0.0/0":
                continue
            gw = route.get("GatewayId") or ""
            off_vpc = (
                route.get("TransitGatewayId")
                or route.get("VpcPeeringConnectionId")
                or gw.startswith("vgw-")
                or gw.startswith("tgw-")
            )
            if off_vpc and dest not in routed:
                routed.append(dest)
    return routed


def _classify_vpc_subnets(
    ec2_client: BotoSessionLike, vpc_id: str
) -> tuple[list[SubnetInfo], dict[str, str], list[str]]:
    """Return ``(classified_subnets, subnet_cidrs, routed_cidrs)`` for a VPC.

    Shared by :func:`select_connector_subnets` and :func:`diagnose_cdc_network`: reads
    subnets + route tables once,
    classifies each subnet's egress (explicit association first, else the VPC main
    route table). ``subnet_cidrs`` maps subnet id -> CIDR block (for free-range
    carving). ``routed_cidrs`` are off-VPC destinations (TGW/peering/VGW) the carve
    must avoid + warn about (see :func:`_extract_routed_cidrs`). Raises
    :class:`Ec2MetadataError` on an API error; returns ``([], {}, [])`` for an
    empty VPC (the caller decides how to report it).
    """
    try:
        subnets_resp = ec2_client.describe_subnets(  # type: ignore[attr-defined]
            Filters=[{"Name": "vpc-id", "Values": [vpc_id]}]
        )
        rt_resp = ec2_client.describe_route_tables(  # type: ignore[attr-defined]
            Filters=[{"Name": "vpc-id", "Values": [vpc_id]}]
        )
    except Exception as exc:  # noqa: BLE001 - surface as a typed error
        raise Ec2MetadataError(
            f"Could not read subnets/route tables for VPC '{vpc_id}': "
            f"{str(exc).splitlines()[0]}"
        ) from exc

    subnets = subnets_resp.get("Subnets", []) or []
    route_tables = rt_resp.get("RouteTables", []) or []
    egress_of = _egress_of(route_tables)
    classified: list[SubnetInfo] = []
    cidrs: dict[str, str] = {}
    for s in subnets:
        sid = s.get("SubnetId")
        if not sid:
            continue
        classified.append(
            SubnetInfo(sid, s.get("AvailabilityZone", ""), *egress_of(s))
        )
        cidr = s.get("CidrBlock")
        if cidr:
            cidrs[sid] = cidr
    return classified, cidrs, _extract_routed_cidrs(route_tables)


def _vpc_exists(ec2_client: BotoSessionLike, vpc_id: str) -> bool:
    """Return whether ``vpc_id`` resolves to a VPC in this account/region.

    Used only to sharpen the "no subnets" diagnosis: a nonexistent id (the typical
    wrong-VpcId typo) vs a real VPC with no subnets. AWS signals "not found" two ways
    for ``describe_vpcs`` -- an ``InvalidVpcID.NotFound`` error for a well-formed id
    that isn't there, or an empty ``Vpcs`` list -- and both mean "does not exist" here,
    so both return ``False``. A genuinely uncertain answer (a permissions error, a
    throttle) is treated as "exists" (returns ``True``) so this NEVER turns an
    unrelated API failure into a misleading "VPC not found" -- the caller then falls
    through to the real-VPC message, and the blocking submit path surfaces the API
    error on its own. Read-only.
    """
    try:
        resp = ec2_client.describe_vpcs(VpcIds=[vpc_id])  # type: ignore[attr-defined]
    except Exception as exc:  # noqa: BLE001
        # "Not found" for a well-formed-but-absent id is the one error that means
        # "does not exist"; anything else is uncertainty -> assume it exists.
        return "NotFound" not in f"{type(exc).__name__}{exc}"
    return bool(resp.get("Vpcs") or [])


def _vpc_cidr_blocks(ec2_client: BotoSessionLike, vpc_id: str) -> list[str]:
    """Return a VPC's associated IPv4 CIDR blocks (primary + secondary)."""
    try:
        resp = ec2_client.describe_vpcs(VpcIds=[vpc_id])  # type: ignore[attr-defined]
    except Exception as exc:  # noqa: BLE001
        raise Ec2MetadataError(
            f"Could not read VPC '{vpc_id}': {str(exc).splitlines()[0]}"
        ) from exc
    vpcs = resp.get("Vpcs", []) or []
    if not vpcs:
        return []
    vpc = vpcs[0]
    blocks: list[str] = []
    primary = vpc.get("CidrBlock")
    if primary:
        blocks.append(primary)
    for assoc in vpc.get("CidrBlockAssociationSet", []) or []:
        state = (assoc.get("CidrBlockState") or {}).get("State")
        cidr = assoc.get("CidrBlock")
        if cidr and cidr not in blocks and (state is None or state == "associated"):
            blocks.append(cidr)
    return blocks


def _find_free_subnet_cidrs(
    vpc_cidrs: list[str], used_cidrs: list[str], *, count: int = 2, new_prefix: int = 24
) -> list[str]:
    """Find ``count`` free /``new_prefix`` blocks within the VPC CIDRs.

    Iterates each VPC CIDR's /new_prefix subnets in order, skipping any that
    overlap an existing (used) subnet CIDR, and returns the first ``count`` free
    ranges as strings. Returns fewer than ``count`` (possibly empty) when space is
    exhausted -- the caller treats that as "blocked". Pure (stdlib ipaddress).
    """
    used_nets = []
    for c in used_cidrs:
        try:
            used_nets.append(ipaddress.ip_network(c, strict=False))
        except ValueError:
            continue
    free: list[str] = []
    for vpc_cidr in vpc_cidrs:
        try:
            vpc_net = ipaddress.ip_network(vpc_cidr, strict=False)
        except ValueError:
            continue
        if vpc_net.version != 4 or vpc_net.prefixlen > new_prefix:
            continue  # cannot carve a /new_prefix out of this block
        for candidate in vpc_net.subnets(new_prefix=new_prefix):
            if any(candidate.overlaps(u) for u in used_nets):
                continue
            free.append(str(candidate))
            if len(free) >= count:
                return free
    return free


def diagnose_cdc_network(
    ec2_client: BotoSessionLike, vpc_id: str
) -> CdcNetworkDiagnosis:
    """Diagnose a VPC's egress and recommend discover / create / blocked.

    The "VpcId only" deploy path: given just a VPC, decide whether the connectors
    can use existing subnets with an outbound route (discovered), whether the cdc-stack should
    create its own private subnets + NAT (create), or whether neither is possible
    (blocked -> the UI offers the manual subnet override). Read-only; raises
    :class:`Ec2MetadataError` only on an API error.
    """
    vpc_id = (vpc_id or "").strip()
    if not vpc_id:
        return CdcNetworkDiagnosis(mode="blocked", reason="No VPC id provided.")

    classified, cidrs, routed_cidrs = _classify_vpc_subnets(ec2_client, vpc_id)
    if not classified:
        # No subnets can mean two very different things, and conflating them
        # misdirects the fix. The most common cause is a mistyped/pasted-wrong VpcId
        # (the VPC simply does not exist in this account/region) -- telling that user
        # to "check the region" sends them the wrong way. So distinguish: a VPC that
        # cannot be found gets a "check the VPC ID" message; a real VPC that genuinely
        # has no subnets gets the "add subnets / check region" message.
        if not _vpc_exists(ec2_client, vpc_id):
            return CdcNetworkDiagnosis(
                mode="blocked",
                reason=(
                    f"VPC '{vpc_id}' was not found in this account and region — "
                    "check the VPC ID (a typo is the usual cause), and confirm it is "
                    "in the same region as your Aurora DSQL cluster."
                ),
            )
        return CdcNetworkDiagnosis(
            mode="blocked",
            reason=(
                f"VPC '{vpc_id}' exists but has no subnets. Add subnets (in >=2 AZs "
                "for MSK Serverless), or enter connector subnet ids manually."
            ),
        )

    # --- A. discovered: private subnets behind NAT gateways in >=2 AZs ----------
    found = _connector_subnets(classified)
    if len(found) >= 2 and all(s.via == VIA_NAT_GATEWAY for s in found):
        return _discovered(found)

    # --- B. create, when the VPC allows it: that way out is known to work. Else C. the
    # private subnets with another way out, which only the operator can vouch for.
    created = _diagnose_own_network(ec2_client, vpc_id, classified, cidrs, routed_cidrs)
    if len(found) < 2:
        return created
    if created.mode == "blocked":
        return _discovered(found)
    return replace(
        created,
        reason=(
            f"{created.reason} To use your own subnets behind "
            f"{' and '.join(sorted({s.via for s in found}))} instead, enter their IDs: "
            f"{', '.join(s.subnet_id for s in found)}."
        ),
    )


def _discovered(found: Sequence[SubnetInfo]) -> CdcNetworkDiagnosis:
    """The connectors use the VPC's own subnets."""
    return CdcNetworkDiagnosis(
        mode="discovered",
        connector_subnet_ids=",".join(s.subnet_id for s in found),
        availability_zones=[s.az for s in found],
        reason=(
            f"Found private subnets with an outbound route in {len(found)} AZs; "
            f"the connectors will use them (no new resources).{_outbound_note(found)}"
        ),
    )


def _diagnose_own_network(
    ec2_client: BotoSessionLike,
    vpc_id: str,
    classified: Sequence[SubnetInfo],
    cidrs: Mapping[str, str],
    routed_cidrs: Sequence[str],
) -> CdcNetworkDiagnosis:
    """Whether the stack can make its own NAT gateway and subnets: "create" (a public subnet,
    two AZs and free /24 ranges) or "blocked"."""
    igw_subnets = sorted(
        (x for x in classified if x.kind == PUBLIC and x.via == VIA_INTERNET_GATEWAY),
        key=lambda x: (x.az, x.subnet_id),
    )
    all_azs = sorted({x.az for x in classified if x.az})
    if not igw_subnets:
        return CdcNetworkDiagnosis(
            mode="blocked",
            reason=(
                f"VPC '{vpc_id}' has no private subnets with an outbound route in >=2 AZs, "
                "and no public (internet-gateway-routed) subnet to place a NAT gateway in. "
                "Add a public subnet with an internet gateway, or route 0.0.0.0/0 of two "
                "private subnets in different AZs to a NAT gateway or a transit gateway."
            ),
        )
    if len(all_azs) < 2:
        return CdcNetworkDiagnosis(
            mode="blocked",
            reason=(
                f"VPC '{vpc_id}' has subnets in only {len(all_azs)} AZ; MSK "
                "Serverless needs >=2. Add a subnet in a second AZ."
            ),
        )
    vpc_cidrs = _vpc_cidr_blocks(ec2_client, vpc_id)
    # Avoid carving over existing subnets AND over ranges the VPC routes off-VPC
    # (TGW/peering/VPN) -- those would create a routing ambiguity for the new subnet.
    free = _find_free_subnet_cidrs(
        vpc_cidrs, [*cidrs.values(), *routed_cidrs], count=2
    )
    if len(free) < 2:
        return CdcNetworkDiagnosis(
            mode="blocked",
            reason=(
                f"VPC '{vpc_id}' has no two free /24 CIDR blocks to create private "
                "connector subnets in (the address space looks fully allocated, or "
                "the free ranges overlap routes to a transit gateway / peering / "
                "VPN). Free up space, or enter connector subnet ids manually."
            ),
        )
    nat_subnet = igw_subnets[0]
    azs = all_azs[:2]
    # Non-fatal caution: the tool can avoid the off-VPC ranges it can SEE, but a
    # summarized on-prem supernet advertised over VPN/DX may not appear as an
    # explicit route. For a VPC with such connectivity, recommend the override.
    routed_warning = None
    if routed_cidrs:
        routed_warning = (
            "This VPC routes traffic off-VPC (transit gateway / VPC peering / VPN: "
            f"{', '.join(routed_cidrs[:4])}{'…' if len(routed_cidrs) > 4 else ''}). "
            "The auto-carved subnets avoid those ranges, but if your network "
            "advertises a broader on-premises range that is not an explicit route "
            "here, the new /24s could overlap it. If unsure, use the Advanced "
            "subnet override with subnets your network team confirms are free."
        )
    return CdcNetworkDiagnosis(
        mode="create",
        connector_subnet_ids=None,
        nat_public_subnet_id=nat_subnet.subnet_id,
        nat_public_subnet_az=nat_subnet.az,
        private_subnet_cidrs=free[:2],
        availability_zones=azs,
        routed_cidr_warning=routed_warning,
        reason=(
            "No NAT gateway for the connectors in two AZs; the stack will create a NAT "
            f"gateway in {nat_subnet.az} ({nat_subnet.subnet_id}) and two private subnets "
            f"{free[0]} ({azs[0]}) / {free[1]} ({azs[1]}). A NAT gateway bills "
            "hourly and is removed when you delete the CDC infrastructure."
        ),
    )


__all__ = [
    "PUBLIC",
    "PRIVATE",
    "NO_EGRESS",
    "VIA_FIREWALL",
    "Ec2MetadataError",
    "SubnetInfo",
    "classify_route_table",
    "SubnetSelection",
    "CdcNetworkDiagnosis",
    "build_ec2_client",
    "select_connector_subnets",
    "diagnose_cdc_network",
]
